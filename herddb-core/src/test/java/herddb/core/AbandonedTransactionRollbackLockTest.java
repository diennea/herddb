/*
 Licensed to Diennea S.r.l. under one
 or more contributor license agreements. See the NOTICE file
 distributed with this work for additional information
 regarding copyright ownership. Diennea S.r.l. licenses this file
 to you under the Apache License, Version 2.0 (the
 "License"); you may not use this file except in compliance
 with the License.  You may obtain a copy of the License at

 http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing,
 software distributed under the License is distributed on an
 "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 KIND, either express or implied.  See the License for the
 specific language governing permissions and limitations
 under the License.

 */

package herddb.core;

import static herddb.core.TestUtils.beginTransaction;
import static herddb.core.TestUtils.execute;
import static herddb.core.TestUtils.executeUpdate;
import static herddb.core.TestUtils.roolbackTransaction;
import static herddb.core.TestUtils.scan;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import herddb.file.FileCommitLogManager;
import herddb.file.FileDataStorageManager;
import herddb.file.FileMetadataStorageManager;
import herddb.log.LogSequenceNumber;
import herddb.model.DataScanner;
import herddb.model.StatementEvaluationContext;
import herddb.model.StatementExecutionException;
import herddb.model.Transaction;
import herddb.model.TransactionContext;
import herddb.model.commands.CreateTableSpaceStatement;
import herddb.server.ServerConfiguration;
import herddb.utils.DataAccessor;
import herddb.utils.SystemInstrumentation;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * The rollback of an abandoned transaction is forced by the activator, a single thread for the whole
 * node that also runs checkpoints, leadership changes and failovers of every tablespace: it must
 * never wait for the tablespace lock without a bound.
 * <p>
 * The rollback of a transaction that created tables or indexes disposes of them, under the
 * tablespace write lock. A statement of another transaction waiting for a row lock of the abandoned
 * transaction holds the read lock until that row lock is released: the activator used to wait behind
 * it until the row-lock wait timed out. Now it gives up after a short wait, and decides the rollback
 * all the same, releasing the locks of the abandoned transaction without writing anything: the
 * waiting statement goes on, and the next pass rolls the transaction back. Meanwhile the transaction
 * accepts only a ROLLBACK. A rollback that disposes of nothing (the transaction created nothing) runs
 * under the read lock and releases the waiting statement at once.
 */
public class AbandonedTransactionRollbackLockTest {

    private static final int ROW_LOCK_TIMEOUT_SECONDS = 10;

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private final ExecutorService statementExecutor = Executors.newSingleThreadExecutor();
    private final ExecutorService activatorExecutor = Executors.newSingleThreadExecutor();

    private Path metadataPath;
    private Path dataPath;
    private Path logsPath;
    private Path tmpPath;

    @After
    public void cleanup() {
        SystemInstrumentation.clear();
        statementExecutor.shutdownNow();
        activatorExecutor.shutdownNow();
    }

    private DBManager startManager() throws Exception {
        ServerConfiguration configuration = new ServerConfiguration();
        configuration.set(ServerConfiguration.PROPERTY_WRITELOCK_TIMEOUT, ROW_LOCK_TIMEOUT_SECONDS);
        DBManager manager = new DBManager("localhost",
                new FileMetadataStorageManager(metadataPath),
                new FileDataStorageManager(dataPath),
                new FileCommitLogManager(logsPath),
                tmpPath, null, configuration, null);
        manager.start();
        return manager;
    }

    private DBManager startNewTableSpace() throws Exception {
        metadataPath = folder.newFolder("metadata").toPath();
        dataPath = folder.newFolder("data").toPath();
        logsPath = folder.newFolder("logs").toPath();
        tmpPath = folder.newFolder("tmp").toPath();
        DBManager manager = startManager();
        manager.executeStatement(new CreateTableSpaceStatement("tblspace1", Collections.singleton("localhost"), "localhost", 1, 0, 0),
                StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
        assertTrue(manager.waitForTablespace("tblspace1", 10000));
        execute(manager, "CREATE TABLE tblspace1.t (k int primary key, v int)", Collections.emptyList());
        executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(1,1)", Collections.emptyList());
        pauseActivator(manager);
        return manager;
    }

    private DBManager restart() throws Exception {
        DBManager manager = startManager();
        assertTrue("the tablespace did not boot after replaying the log", manager.waitForTablespace("tblspace1", 20000));
        return manager;
    }

    /**
     * Pauses the activator thread of the node and waits until it is paused, so that the test is the
     * only caller of processAbandonedTransactions.
     */
    static void pauseActivator(DBManager manager) throws Exception {
        manager.setActivatorPauseStatus(true);
        manager.triggerActivator(ActivatorRunRequest.FULL);
        Thread activator = null;
        for (Thread thread : Thread.getAllStackTraces().keySet()) {
            if (thread.getName().equals("hdb-localhost-activator")) {
                activator = thread;
            }
        }
        assertNotNull("activator thread not found", activator);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!isPaused(activator)) {
            assertTrue("the activator did not pause", System.nanoTime() < deadline);
            Thread.sleep(10);
        }
    }

    private static boolean isPaused(Thread activator) {
        for (StackTraceElement frame : activator.getStackTrace()) {
            if (frame.getMethodName().equals("awaitUninterruptibly")) {
                return true;
            }
        }
        return false;
    }

    private static int valueOfK1(DBManager manager) throws Exception {
        try (DataScanner scan = scan(manager, "SELECT v FROM tblspace1.t WHERE k=1", Collections.emptyList())) {
            List<DataAccessor> rows = scan.consume();
            assertEquals(1, rows.size());
            return ((Number) rows.get(0).get("v")).intValue();
        }
    }

    /**
     * Starts, in transaction tx2, an UPDATE of the row k=1, locked by another transaction, and returns
     * once the UPDATE holds the tablespace read lock and waits for the row lock.
     */
    private Future<?> startUpdateWaitingForTheRowLock(DBManager manager, long tx2) throws Exception {
        AtomicReference<Thread> statementThread = new AtomicReference<>();
        CountDownLatch locked = new CountDownLatch(1);
        SystemInstrumentation.addListener((id, args) -> {
            if ("tableAwareStatementLocked".equals(id) && Thread.currentThread() == statementThread.get()) {
                locked.countDown();
            }
        });
        Future<?> update = statementExecutor.submit(() -> {
            statementThread.set(Thread.currentThread());
            return executeUpdate(manager, "UPDATE tblspace1.t SET v=3 WHERE k=1", Collections.emptyList(), new TransactionContext(tx2));
        });
        assertTrue(locked.await(30, TimeUnit.SECONDS));
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (statementThread.get().getState() != Thread.State.TIMED_WAITING) {
            assertTrue("the UPDATE does not wait for the row lock", System.nanoTime() < deadline);
            Thread.sleep(10);
        }
        SystemInstrumentation.clear();
        return update;
    }

    /**
     * Runs a pass of the activator over the abandoned transactions, in which only the given
     * transaction is abandoned.
     *
     * @return how long the pass took, in milliseconds
     */
    private static long processAbandonedTransactions(DBManager manager, long tx) {
        TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
        tableSpaceManager.getTransaction(tx).lastActivityTs = 0;
        manager.setAbandonedTransactionsTimeout(TimeUnit.HOURS.toMillis(1));
        long start = System.nanoTime();
        tableSpaceManager.processAbandonedTransactions();
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
    }

    /**
     * T updates k=1 and creates a table, T2 waits for the row k=1 while holding the tablespace read
     * lock: the activator cannot get the write lock, so it decides the rollback of T, releasing its
     * row locks, and T2 goes on. T then refuses its statements and a COMMIT, without writing anything,
     * and the next pass of the activator rolls it back, whether or not it still looks abandoned.
     */
    @Test
    public void rollbackOfAnAbandonedTransactionThatCreatedATableDoesNotBlockTheActivator() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "UPDATE tblspace1.t SET v=2 WHERE k=1", Collections.emptyList(), new TransactionContext(tx));
            execute(manager, "CREATE TABLE tblspace1.x (k int primary key)", Collections.emptyList(), new TransactionContext(tx));
            long tx2 = beginTransaction(manager, "tblspace1");
            Future<?> update = startUpdateWaitingForTheRowLock(manager, tx2);
            LogSequenceNumber logPosition = tableSpaceManager.getLog().getLastSequenceNumber();

            long elapsed = processAbandonedTransactions(manager, tx);
            assertTrue("the activator waited " + elapsed + " ms", elapsed < ROW_LOCK_TIMEOUT_SECONDS * 1000 / 2);
            // the rollback is decided, nothing written for T, the claim given back
            Transaction transaction = tableSpaceManager.getTransaction(tx);
            assertNotNull(transaction);
            assertTrue(transaction.isRollbackDecided());
            assertFalse(transaction.isCompletionClaimed());
            assertTrue(transaction.getLocksOnTable("t").isEmpty());
            assertNotNull(tableSpaceManager.getTableManager("x"));

            // T2 got the row lock of T, it did not have to wait for its row-lock wait to time out
            update.get(ROW_LOCK_TIMEOUT_SECONDS / 2, TimeUnit.SECONDS);
            LogSequenceNumber afterUpdate = tableSpaceManager.getLog().getLastSequenceNumber();
            assertTrue(afterUpdate.after(logPosition));

            // T accepts neither statements nor a COMMIT, and nothing is written to the log
            assertRefused(() -> executeUpdate(manager, "UPDATE tblspace1.t SET v=4 WHERE k=1", Collections.emptyList(),
                    new TransactionContext(tx)));
            assertRefused(() -> scan(manager, "SELECT * FROM tblspace1.t", Collections.emptyList(), new TransactionContext(tx)).close());
            assertRefused(() -> TestUtils.commitTransaction(manager, "tblspace1", tx));
            assertEquals(afterUpdate, tableSpaceManager.getLog().getLastSequenceNumber());
            assertSame(transaction, tableSpaceManager.getTransaction(tx));
            assertFalse(transaction.isCompletionClaimed());

            // the next pass rolls T back, although the refused statements made it look active again
            assertFalse(transaction.isAbandoned(System.currentTimeMillis() - TimeUnit.HOURS.toMillis(1)));
            tableSpaceManager.processAbandonedTransactions();
            assertNull(tableSpaceManager.getTransaction(tx));
            assertNull(tableSpaceManager.getTableManager("x"));
            TestUtils.commitTransaction(manager, "tblspace1", tx2);
            assertEquals(3, valueOfK1(manager));
        }
        try (DBManager manager = restart()) {
            assertNull(manager.getTableSpaceManager("tblspace1").getTableManager("x"));
            assertTrue(manager.getTableSpaceManager("tblspace1").getTransactions().isEmpty());
            assertEquals(3, valueOfK1(manager));
        }
    }

    private interface Action {

        void run() throws Exception;
    }

    private static void assertRefused(Action action) throws Exception {
        try {
            action.run();
            fail("accepted by a transaction being rolled back");
        } catch (StatementExecutionException expected) {
            assertTrue(expected.getMessage(), expected.getMessage().contains("only a ROLLBACK is accepted"));
        }
    }

    /**
     * An interrupt while the activator waits for the tablespace lock ends the pass, with the
     * interrupt status set again: nothing has been claimed nor written, and the transaction is left
     * as it was, for the next pass.
     */
    @Test
    public void interruptWhileWaitingForTheLockLeavesTheTransactionUntouched() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "UPDATE tblspace1.t SET v=2 WHERE k=1", Collections.emptyList(), new TransactionContext(tx));
            LogSequenceNumber logPosition = tableSpaceManager.getLog().getLastSequenceNumber();
            // interrupted right before it tries the lock: a timed StampedLock acquisition then throws
            // InterruptedException at once
            AtomicReference<Thread> passThread = new AtomicReference<>();
            SystemInstrumentation.addListener((id, args) -> {
                if ("abandonedTransactionRollbackLockChosen".equals(id) && Thread.currentThread() == passThread.get()) {
                    Thread.currentThread().interrupt();
                }
            });
            Future<Boolean> pass = activatorExecutor.submit(() -> {
                passThread.set(Thread.currentThread());
                processAbandonedTransactions(manager, tx);
                return Thread.interrupted();
            });
            assertTrue("the interrupt status was not set again", pass.get(10, TimeUnit.SECONDS));
            Transaction transaction = tableSpaceManager.getTransaction(tx);
            assertNotNull(transaction);
            assertFalse(transaction.isCompletionClaimed());
            assertFalse(transaction.isRollbackDecided());
            assertEquals(1, transaction.getLocksOnTable("t").size());
            assertEquals(logPosition, tableSpaceManager.getLog().getLastSequenceNumber());

            SystemInstrumentation.clear();
            processAbandonedTransactions(manager, tx);
            assertNull(tableSpaceManager.getTransaction(tx));
            assertEquals(1, valueOfK1(manager));
        }
    }

    /**
     * The activator gives the claim back when it cannot get the lock, having decided the rollback: a
     * ROLLBACK of the client can then complete the transaction.
     */
    @Test
    public void claimGivenBackByTheActivatorLetsTheClientRollBack() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
            long tx = beginTransaction(manager, "tblspace1");
            execute(manager, "CREATE BRIN INDEX iv ON tblspace1.t(v)", Collections.emptyList(), new TransactionContext(tx));

            // a statement pauses while holding the tablespace read lock
            AtomicReference<Thread> statementThread = new AtomicReference<>();
            CountDownLatch paused = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            SystemInstrumentation.addListener((id, args) -> {
                if ("tableAwareStatementLocked".equals(id) && Thread.currentThread() == statementThread.get()) {
                    paused.countDown();
                    release.await();
                }
            });
            Future<?> insert = statementExecutor.submit(() -> {
                statementThread.set(Thread.currentThread());
                return executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(2,2)", Collections.emptyList());
            });
            try {
                assertTrue(paused.await(30, TimeUnit.SECONDS));
                LogSequenceNumber logPosition = tableSpaceManager.getLog().getLastSequenceNumber();
                // on another thread: an activator waiting for the lock would wait until the end of the test
                Future<Long> pass = activatorExecutor.submit(() -> processAbandonedTransactions(manager, tx));
                long elapsed = pass.get(10, TimeUnit.SECONDS);
                assertTrue("the activator waited " + elapsed + " ms", elapsed < 5000);
                assertNotNull(tableSpaceManager.getTransaction(tx));
                assertFalse(tableSpaceManager.getTransaction(tx).isCompletionClaimed());
                assertTrue(tableSpaceManager.getTransaction(tx).isRollbackDecided());
                assertEquals(logPosition, tableSpaceManager.getLog().getLastSequenceNumber());
                assertNotNull(tableSpaceManager.getIndexesOnTable("t").get("iv"));
            } finally {
                release.countDown();
            }
            insert.get(30, TimeUnit.SECONDS);
            SystemInstrumentation.clear();

            roolbackTransaction(manager, "tblspace1", tx);
            assertNull(tableSpaceManager.getTransaction(tx));
            assertTrue(tableSpaceManager.getIndexesOnTable("t") == null || !tableSpaceManager.getIndexesOnTable("t").containsKey("iv"));
        }
        try (DBManager manager = restart()) {
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
            assertTrue(tableSpaceManager.getIndexesOnTable("t") == null || !tableSpaceManager.getIndexesOnTable("t").containsKey("iv"));
            assertTrue(tableSpaceManager.getTransactions().isEmpty());
        }
    }

    /**
     * The rollback of a transaction that only dropped an existing table disposes of nothing: it runs
     * under the read lock, and releases at once the statement waiting for its row lock.
     */
    @Test
    public void rollbackOfAnAbandonedTransactionThatOnlyDroppedATableReleasesTheWaitingStatement() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            execute(manager, "CREATE TABLE tblspace1.x (k int primary key)", Collections.emptyList());
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "UPDATE tblspace1.t SET v=2 WHERE k=1", Collections.emptyList(), new TransactionContext(tx));
            execute(manager, "DROP TABLE tblspace1.x", Collections.emptyList(), new TransactionContext(tx));
            long tx2 = beginTransaction(manager, "tblspace1");
            Future<?> update = startUpdateWaitingForTheRowLock(manager, tx2);

            long elapsed = processAbandonedTransactions(manager, tx);
            assertTrue("the activator waited " + elapsed + " ms", elapsed < ROW_LOCK_TIMEOUT_SECONDS * 1000 / 2);
            assertNull(tableSpaceManager.getTransaction(tx));
            update.get(ROW_LOCK_TIMEOUT_SECONDS / 2, TimeUnit.SECONDS);
            TestUtils.commitTransaction(manager, "tblspace1", tx2);
            assertNotNull(tableSpaceManager.getTableManager("x"));
            assertEquals(3, valueOfK1(manager));
        }
        try (DBManager manager = restart()) {
            assertNotNull(manager.getTableSpaceManager("tblspace1").getTableManager("x"));
            assertEquals(3, valueOfK1(manager));
        }
    }
}
