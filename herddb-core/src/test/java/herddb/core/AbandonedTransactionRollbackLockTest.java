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
import herddb.utils.ILocalLockManager;
import herddb.utils.SystemInstrumentation;
import java.lang.reflect.Field;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.StampedLock;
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
    private final ExecutorService completionExecutor = Executors.newSingleThreadExecutor();

    private Path metadataPath;
    private Path dataPath;
    private Path logsPath;
    private Path tmpPath;

    @After
    public void cleanup() {
        SystemInstrumentation.clear();
        statementExecutor.shutdownNow();
        activatorExecutor.shutdownNow();
        completionExecutor.shutdownNow();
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
     * Starts, in transaction tx2, an UPDATE of the row k=1, locked by transaction tx, and returns
     * once the UPDATE holds the tablespace read lock and waits for that row lock.
     */
    private Future<?> startUpdateWaitingForTheRowLock(DBManager manager, long tx, long tx2) throws Exception {
        StampedLock rowLock = RollbackReleasesRowLocksTest.rowLockOfK1(manager.getTableSpaceManager("tblspace1"), tx);
        AtomicReference<Thread> statementThread = new AtomicReference<>();
        Future<?> update = statementExecutor.submit(() -> {
            statementThread.set(Thread.currentThread());
            return executeUpdate(manager, "UPDATE tblspace1.t SET v=3 WHERE k=1", Collections.emptyList(), new TransactionContext(tx2));
        });
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (true) {
            Thread thread = statementThread.get();
            if (thread != null && LockSupport.getBlocker(thread) == rowLock) {
                return update;
            }
            if (update.isDone()) {
                update.get();
                throw new AssertionError("the UPDATE completed instead of waiting for the row lock");
            }
            assertTrue("the UPDATE does not wait for the row lock", System.nanoTime() < deadline);
            Thread.yield();
        }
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
            Future<?> update = startUpdateWaitingForTheRowLock(manager, tx, tx2);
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
            Future<?> update = startUpdateWaitingForTheRowLock(manager, tx, tx2);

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

    /**
     * An autocommit INSERT paused while it holds the tablespace read lock, until released.
     */
    private final class PausedStatement {

        private final CountDownLatch release = new CountDownLatch(1);
        private final Future<?> insert;

        private PausedStatement(DBManager manager) throws Exception {
            AtomicReference<Thread> statementThread = new AtomicReference<>();
            CountDownLatch paused = new CountDownLatch(1);
            SystemInstrumentation.addListener((id, args) -> {
                if ("tableAwareStatementLocked".equals(id) && Thread.currentThread() == statementThread.get()) {
                    paused.countDown();
                    release.await();
                }
            });
            insert = statementExecutor.submit(() -> {
                statementThread.set(Thread.currentThread());
                return executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(2,2)", Collections.emptyList());
            });
            assertTrue(paused.await(30, TimeUnit.SECONDS));
        }

        private void releaseAndAwait() throws Exception {
            release.countDown();
            insert.get(30, TimeUnit.SECONDS);
        }
    }

    /**
     * Makes the client use transaction tx, with an UPDATE of k=1, right after the activator has
     * chosen the tablespace lock to roll it back, that is before it waits for the lock, and after it
     * found the transaction abandoned.
     */
    private static AtomicReference<Object> useTheTransactionWhenTheLockIsChosen(DBManager manager, long tx) {
        AtomicReference<Object> outcome = new AtomicReference<>();
        SystemInstrumentation.addListener((id, args) -> {
            if ("abandonedTransactionRollbackLockChosen".equals(id) && outcome.get() == null) {
                try {
                    outcome.set(executeUpdate(manager, "UPDATE tblspace1.t SET v=5 WHERE k=1", Collections.emptyList(),
                            new TransactionContext(tx)).getUpdateCount());
                } catch (Exception err) {
                    outcome.set(err);
                }
            }
        });
        return outcome;
    }

    /**
     * T is abandoned and its rollback needs the write lock, which the activator cannot get in time;
     * meanwhile the client comes back and runs a statement of T, which succeeds since T is not
     * claimed. The activator must not decide the rollback of T: it is no longer abandoned.
     */
    @Test
    public void clientUsingTheTransactionWhileTheActivatorWaitsKeepsItFromBeingDoomed() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "UPDATE tblspace1.t SET v=2 WHERE k=1", Collections.emptyList(), new TransactionContext(tx));
            execute(manager, "CREATE BRIN INDEX iv ON tblspace1.t(v)", Collections.emptyList(), new TransactionContext(tx));
            PausedStatement statement = new PausedStatement(manager);
            AtomicReference<Object> outcome;
            try {
                outcome = useTheTransactionWhenTheLockIsChosen(manager, tx);
                // on another thread: an activator waiting for the lock would wait until the end of the test
                long elapsed = activatorExecutor.submit(() -> processAbandonedTransactions(manager, tx)).get(10, TimeUnit.SECONDS);
                assertTrue("the activator waited " + elapsed + " ms", elapsed < 5000);
                assertEquals(1, outcome.get());
                Transaction transaction = tableSpaceManager.getTransaction(tx);
                assertNotNull(transaction);
                assertFalse("the rollback of a transaction in use has been decided", transaction.isRollbackDecided());
                assertFalse(transaction.isCompletionClaimed());
                assertEquals(1, transaction.getLocksOnTable("t").size());
            } finally {
                statement.releaseAndAwait();
            }
            SystemInstrumentation.clear();
            TestUtils.commitTransaction(manager, "tblspace1", tx);
            assertNotNull(tableSpaceManager.getIndexesOnTable("t").get("iv"));
            assertEquals(5, valueOfK1(manager));
        }
        try (DBManager manager = restart()) {
            assertNotNull(manager.getTableSpaceManager("tblspace1").getIndexesOnTable("t").get("iv"));
            assertEquals(5, valueOfK1(manager));
        }
    }

    /**
     * T is abandoned and the activator gets the lock its rollback needs at once; the client runs a
     * statement of T after the activator found it abandoned and before it claimed it. The activator
     * must give the claim back instead of rolling back a transaction in use.
     */
    @Test
    public void clientUsingTheTransactionBeforeTheActivatorClaimsItKeepsItFromBeingRolledBack() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "UPDATE tblspace1.t SET v=2 WHERE k=1", Collections.emptyList(), new TransactionContext(tx));
            LogSequenceNumber logPosition = tableSpaceManager.getLog().getLastSequenceNumber();
            AtomicReference<Object> outcome = useTheTransactionWhenTheLockIsChosen(manager, tx);
            processAbandonedTransactions(manager, tx);
            assertEquals(1, outcome.get());
            Transaction transaction = tableSpaceManager.getTransaction(tx);
            assertNotNull("a transaction in use has been rolled back", transaction);
            assertFalse(transaction.isRollbackDecided());
            assertFalse(transaction.isCompletionClaimed());
            // only the UPDATE of the client has been written
            LogSequenceNumber afterUpdate = tableSpaceManager.getLog().getLastSequenceNumber();
            assertTrue(afterUpdate.after(logPosition));
            SystemInstrumentation.clear();
            TestUtils.commitTransaction(manager, "tblspace1", tx);
            assertEquals(5, valueOfK1(manager));
        }
        try (DBManager manager = restart()) {
            assertEquals(5, valueOfK1(manager));
        }
    }

    /**
     * The activator cannot get the lock in time, decides the rollback of T and releases its locks
     * without holding the completion claim: a ROLLBACK of the client arriving meanwhile is accepted,
     * instead of being refused as "already being committed or rolled back", and the locks the two
     * release concurrently are released once each.
     */
    @Test
    public void clientRollbackWhileTheActivatorReleasesTheLocksIsAccepted() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "UPDATE tblspace1.t SET v=2 WHERE k=1", Collections.emptyList(), new TransactionContext(tx));
            execute(manager, "CREATE BRIN INDEX iv ON tblspace1.t(v)", Collections.emptyList(), new TransactionContext(tx));
            Transaction transaction = tableSpaceManager.getTransaction(tx);
            PausedStatement statement = new PausedStatement(manager);
            AtomicReference<Thread> passThread = new AtomicReference<>();
            AtomicReference<Boolean> claimedWhileReleasing = new AtomicReference<>();
            AtomicReference<Future<?>> rollback = new AtomicReference<>();
            Future<?> pass;
            try {
                // the ROLLBACK of the client runs once the activator is about to release the locks of T,
                // and the activator goes on only once the ROLLBACK has claimed T, or failed
                SystemInstrumentation.addListener((id, args) -> {
                    if ("transactionReleaseAllLocks".equals(id) && Thread.currentThread() == passThread.get()
                            && rollback.get() == null) {
                        claimedWhileReleasing.set(transaction.isCompletionClaimed());
                        Future<?> clientRollback = completionExecutor.submit(() -> {
                            roolbackTransaction(manager, "tblspace1", tx);
                            return null;
                        });
                        rollback.set(clientRollback);
                        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
                        while (!transaction.isCompletionClaimed() && !clientRollback.isDone()) {
                            assertTrue("the ROLLBACK of the client neither claimed nor failed", System.nanoTime() < deadline);
                            Thread.yield();
                        }
                    }
                });
                pass = activatorExecutor.submit(() -> {
                    passThread.set(Thread.currentThread());
                    return processAbandonedTransactions(manager, tx);
                });
                pass.get(30, TimeUnit.SECONDS);
                assertEquals("the activator held the claim while releasing the locks", Boolean.FALSE, claimedWhileReleasing.get());
                assertTrue(transaction.isRollbackDecided());
            } finally {
                statement.releaseAndAwait();
            }
            // the ROLLBACK of the client waited for the write lock, held off by the paused statement
            rollback.get().get(30, TimeUnit.SECONDS);
            SystemInstrumentation.clear();
            assertNull(tableSpaceManager.getTransaction(tx));
            assertTrue(tableSpaceManager.getIndexesOnTable("t") == null || !tableSpaceManager.getIndexesOnTable("t").containsKey("iv"));
            // every row lock released exactly once: no key left in the lock manager of the table
            assertEquals(0, numKeysLocked(tableSpaceManager, "t"));
            assertEquals(1, executeUpdate(manager, "UPDATE tblspace1.t SET v=6 WHERE k=1", Collections.emptyList()).getUpdateCount());
            assertEquals(6, valueOfK1(manager));
        }
        try (DBManager manager = restart()) {
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
            assertTrue(tableSpaceManager.getIndexesOnTable("t") == null || !tableSpaceManager.getIndexesOnTable("t").containsKey("iv"));
            assertTrue(tableSpaceManager.getTransactions().isEmpty());
            assertEquals(6, valueOfK1(manager));
        }
    }

    private static int numKeysLocked(TableSpaceManager tableSpaceManager, String table) throws Exception {
        Field field = TableManager.class.getDeclaredField("locksManager");
        field.setAccessible(true);
        return ((ILocalLockManager) field.get(tableSpaceManager.getTableManager(table))).getNumKeys();
    }
}
