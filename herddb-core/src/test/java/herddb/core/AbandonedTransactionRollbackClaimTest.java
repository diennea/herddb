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
import static herddb.core.TestUtils.commitTransaction;
import static herddb.core.TestUtils.execute;
import static herddb.core.TestUtils.executeUpdate;
import static herddb.core.TestUtils.scan;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import herddb.file.FileCommitLogManager;
import herddb.file.FileDataStorageManager;
import herddb.file.FileMetadataStorageManager;
import herddb.model.DataScanner;
import herddb.model.StatementEvaluationContext;
import herddb.model.Transaction;
import herddb.model.TransactionContext;
import herddb.model.commands.CreateTableSpaceStatement;
import herddb.utils.SystemInstrumentation;
import java.lang.reflect.Field;
import java.nio.file.Path;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.StampedLock;
import org.junit.After;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * The activator claims the completion of an abandoned transaction only once it holds the tablespace
 * lock its rollback needs: while it waits for the lock, the transaction is still usable and its
 * client can still complete it. It used to claim first, so that for the whole wait the statements of
 * the transaction and its COMMIT or ROLLBACK were refused, although the transaction survived if the
 * activator then gave up.
 * <p>
 * The wait of the activator is made long here (herddb.tablespace.abandonedtransactions.locktimeout,
 * read once when TableSpaceManager is loaded: every test class runs in its own JVM, and the tests are
 * skipped if the class was loaded before with another value).
 */
public class AbandonedTransactionRollbackClaimTest {

    private static final long LOCK_TIMEOUT_MS = 60000;

    static {
        System.setProperty("herddb.tablespace.abandonedtransactions.locktimeout", String.valueOf(LOCK_TIMEOUT_MS));
    }

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private final ExecutorService statementExecutor = Executors.newSingleThreadExecutor();
    private final ExecutorService activatorExecutor = Executors.newSingleThreadExecutor();
    private final ExecutorService completionExecutor = Executors.newSingleThreadExecutor();

    private Path metadataPath;
    private Path dataPath;
    private Path logsPath;
    private Path tmpPath;

    @Before
    public void checkThePropertyIsInEffect() throws Exception {
        Field field = TableSpaceManager.class.getDeclaredField("ABANDONED_TRANSACTION_ROLLBACK_LOCK_TIMEOUT_MS");
        field.setAccessible(true);
        Assume.assumeTrue("TableSpaceManager was loaded with another lock timeout", field.getLong(null) == LOCK_TIMEOUT_MS);
    }

    @After
    public void cleanup() {
        SystemInstrumentation.clear();
        statementExecutor.shutdownNow();
        activatorExecutor.shutdownNow();
        completionExecutor.shutdownNow();
    }

    private DBManager startManager() throws Exception {
        DBManager manager = new DBManager("localhost",
                new FileMetadataStorageManager(metadataPath),
                new FileDataStorageManager(dataPath),
                new FileCommitLogManager(logsPath),
                tmpPath, null);
        manager.start();
        return manager;
    }

    private static StampedLock tableSpaceLock(TableSpaceManager tableSpaceManager) throws Exception {
        Field field = TableSpaceManager.class.getDeclaredField("generalLock");
        field.setAccessible(true);
        return (StampedLock) field.get(tableSpaceManager);
    }

    private static boolean indexExists(TableSpaceManager tableSpaceManager, String table, String index) {
        Map<String, AbstractIndexManager> indexes = tableSpaceManager.getIndexesOnTable(table);
        return indexes != null && indexes.containsKey(index);
    }

    private static void awaitBlockedOn(AtomicReference<Thread> thread, StampedLock lock, Future<?> done, String what) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (true) {
            Thread t = thread.get();
            if (t != null && LockSupport.getBlocker(t) == lock) {
                return;
            }
            if (done.isDone()) {
                done.get();
                throw new AssertionError(what + ": completed instead of waiting");
            }
            assertTrue(what, System.nanoTime() < deadline);
            Thread.yield();
        }
    }

    /**
     * T created an index, so its rollback needs the write lock, and a statement holds the read lock:
     * the activator waits for the write lock. Meanwhile T still runs a query, and its COMMIT, claimed
     * while the activator waits, wins: the activator finds the completion claimed once it gets the
     * lock, and leaves T to the COMMIT.
     */
    @Test
    public void clientCompletesTheTransactionWhileTheActivatorWaitsForTheLock() throws Exception {
        metadataPath = folder.newFolder("metadata").toPath();
        dataPath = folder.newFolder("data").toPath();
        logsPath = folder.newFolder("logs").toPath();
        tmpPath = folder.newFolder("tmp").toPath();
        try (DBManager manager = startManager()) {
            manager.executeStatement(new CreateTableSpaceStatement("tblspace1", Collections.singleton("localhost"), "localhost", 1, 0, 0),
                    StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
            assertTrue(manager.waitForTablespace("tblspace1", 10000));
            execute(manager, "CREATE TABLE tblspace1.t (k int primary key, v int)", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(1,1)", Collections.emptyList());
            AbandonedTransactionRollbackLockTest.pauseActivator(manager);
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
            StampedLock lock = tableSpaceLock(tableSpaceManager);
            long tx = beginTransaction(manager, "tblspace1");
            execute(manager, "CREATE BRIN INDEX iv ON tblspace1.t(v)", Collections.emptyList(), new TransactionContext(tx));
            Transaction transaction = tableSpaceManager.getTransaction(tx);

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
            Future<?> pass;
            Future<?> commit;
            try {
                assertTrue(paused.await(30, TimeUnit.SECONDS));
                manager.setAbandonedTransactionsTimeout(TimeUnit.HOURS.toMillis(1));
                transaction.lastActivityTs = 0;
                AtomicReference<Thread> passThread = new AtomicReference<>();
                pass = activatorExecutor.submit(() -> {
                    passThread.set(Thread.currentThread());
                    tableSpaceManager.processAbandonedTransactions();
                    return null;
                });
                awaitBlockedOn(passThread, lock, pass, "the activator does not wait for the tablespace lock");

                // the transaction is not claimed while the activator waits, and it still works
                assertFalse(transaction.isCompletionClaimed());
                assertFalse(transaction.isRollbackDecided());
                try (DataScanner scan = scan(manager, "SELECT * FROM tblspace1.t", Collections.emptyList(), new TransactionContext(tx))) {
                    assertEquals(1, scan.consume().size());
                }
                // the COMMIT claims the transaction, then waits for the read lock behind the activator
                AtomicReference<Thread> commitThread = new AtomicReference<>();
                commit = completionExecutor.submit(() -> {
                    commitThread.set(Thread.currentThread());
                    commitTransaction(manager, "tblspace1", tx);
                    return null;
                });
                awaitBlockedOn(commitThread, lock, commit, "the COMMIT does not wait for the tablespace lock");
                assertTrue(transaction.isCompletionClaimed());
            } finally {
                release.countDown();
            }
            insert.get(30, TimeUnit.SECONDS);
            pass.get(30, TimeUnit.SECONDS);
            commit.get(30, TimeUnit.SECONDS);
            assertNull(tableSpaceManager.getTransaction(tx));
            assertTrue("the activator rolled back a transaction being committed", indexExists(tableSpaceManager, "t", "iv"));
        }
        try (DBManager manager = startManager()) {
            assertTrue(manager.waitForTablespace("tblspace1", 20000));
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
            assertTrue(indexExists(tableSpaceManager, "t", "iv"));
            assertTrue(tableSpaceManager.getTransactions().isEmpty());
        }
    }
}
