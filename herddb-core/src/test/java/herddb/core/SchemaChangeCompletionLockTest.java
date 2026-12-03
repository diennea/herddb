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
import static herddb.core.TestUtils.roolbackTransaction;
import static herddb.core.TestUtils.scan;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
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
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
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
 * The COMMIT of a transaction that dropped tables or indexes, and the ROLLBACK of a transaction that
 * created tables or indexes, dispose of them. Statements working on a table run under the tablespace
 * read lock and update every index registered on it, so such a completion must wait for them, under
 * the write lock: disposed of under the read lock, an index could be closed under a running
 * statement after the statement had written its entry to the log (a BRIN index then fails with a
 * NullPointerException, a HASH index silently takes the write), and a table could lose its pages
 * under a running UPDATE. The other completions dispose of nothing and keep the read lock: they do
 * not wait for running statements.
 * <p>
 * Each test pauses a statement while it holds the tablespace read lock, then completes the
 * transaction from another thread; the completion must either wait for the tablespace lock, and
 * finish once the statement has finished, or complete while the statement is paused. The outcome is
 * checked again after a restart, which replays the log.
 */
public class SchemaChangeCompletionLockTest {

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private final ExecutorService statementExecutor = Executors.newSingleThreadExecutor();
    private final ExecutorService completionExecutor = Executors.newSingleThreadExecutor();

    private Path metadataPath;
    private Path dataPath;
    private Path logsPath;
    private Path tmpPath;

    @After
    public void cleanup() {
        SystemInstrumentation.clear();
        statementExecutor.shutdownNow();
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
        return manager;
    }

    private DBManager restart() throws Exception {
        DBManager manager = startManager();
        assertTrue("the tablespace did not boot after replaying the log", manager.waitForTablespace("tblspace1", 20000));
        return manager;
    }

    private static int countRows(DBManager manager, String table) throws Exception {
        try (DataScanner scan = scan(manager, "SELECT * FROM tblspace1." + table, Collections.emptyList())) {
            return scan.consume().size();
        }
    }

    private static boolean indexExists(DBManager manager, String table, String index) {
        Map<String, AbstractIndexManager> indexes = manager.getTableSpaceManager("tblspace1").getIndexesOnTable(table);
        return indexes != null && indexes.containsKey(index);
    }

    /**
     * Runs the given non-transactional statement and pauses it while it holds the tablespace read
     * lock, then runs the completion of the transaction on another thread: the thread that claims the
     * completion must wait for the tablespace lock instead of completing the transaction while the
     * statement is running. Then lets both finish.
     */
    private void assertCompletionWaitsForRunningStatement(DBManager manager, long tx, String sql, List<Object> parameters,
            Callable<?> completion) throws Exception {
        assertCompletionWhileStatementRunning(manager, tx, sql, parameters, completion, "waiting for the tablespace lock");
    }

    /**
     * As {@link #assertCompletionWaitsForRunningStatement}, but the completion must complete while
     * the statement is paused: it runs under the read lock, as the statement.
     */
    private void assertCompletionDoesNotWaitForRunningStatement(DBManager manager, long tx, String sql, List<Object> parameters,
            Callable<?> completion) throws Exception {
        assertCompletionWhileStatementRunning(manager, tx, sql, parameters, completion, "completed");
    }

    private void assertCompletionWhileStatementRunning(DBManager manager, long tx, String sql, List<Object> parameters,
            Callable<?> completion, String expectedState) throws Exception {
        TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
        AtomicReference<Thread> statementThread = new AtomicReference<>();
        AtomicReference<Thread> completionThread = new AtomicReference<>();
        CountDownLatch statementPaused = new CountDownLatch(1);
        CountDownLatch releaseStatement = new CountDownLatch(1);
        SystemInstrumentation.addListener((id, args) -> {
            if ("tableAwareStatementLocked".equals(id) && Thread.currentThread() == statementThread.get()) {
                statementPaused.countDown();
                releaseStatement.await();
            } else if ("transactionCompletionClaimed".equals(id)) {
                completionThread.compareAndSet(null, Thread.currentThread());
            }
        });
        String stateWhileStatementRunning;
        Future<?> statement = statementExecutor.submit(() -> {
            statementThread.set(Thread.currentThread());
            return executeUpdate(manager, sql, parameters);
        });
        Future<?> completed;
        try {
            assertTrue(statementPaused.await(30, TimeUnit.SECONDS));
            completed = completionExecutor.submit(completion);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (true) {
                if (tableSpaceManager.getTransaction(tx) == null) {
                    stateWhileStatementRunning = "completed";
                    break;
                }
                Thread thread = completionThread.get();
                if (thread != null && LockSupport.getBlocker(thread) instanceof StampedLock) {
                    stateWhileStatementRunning = "waiting for the tablespace lock";
                    break;
                }
                assertTrue("the completion neither completed nor waited for the tablespace lock", System.nanoTime() < deadline);
                Thread.yield();
            }
        } finally {
            releaseStatement.countDown();
        }
        assertEquals(expectedState, stateWhileStatementRunning);
        statement.get(30, TimeUnit.SECONDS);
        completed.get(30, TimeUnit.SECONDS);
        SystemInstrumentation.clear();
        assertNull(tableSpaceManager.getTransaction(tx));
    }

    @Test
    public void rollbackOfCreateBrinIndex() throws Exception {
        rollbackOfCreateIndex("BRIN");
    }

    @Test
    public void rollbackOfCreateHashIndex() throws Exception {
        rollbackOfCreateIndex("HASH");
    }

    private void rollbackOfCreateIndex(String type) throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            long tx = beginTransaction(manager, "tblspace1");
            execute(manager, "CREATE " + type + " INDEX iv ON tblspace1.t(v)", Collections.emptyList(), new TransactionContext(tx));
            assertCompletionWaitsForRunningStatement(manager, tx, "INSERT INTO tblspace1.t (k,v) values(2,2)", Collections.emptyList(),
                    () -> {
                        roolbackTransaction(manager, "tblspace1", tx);
                        return null;
                    });
            assertFalse(indexExists(manager, "t", "iv"));
            assertEquals(2, countRows(manager, "t"));
        }
        try (DBManager manager = restart()) {
            assertFalse(indexExists(manager, "t", "iv"));
            assertEquals(2, countRows(manager, "t"));
        }
    }

    /**
     * The COMMIT of a transaction that created an index disposes of nothing: it runs under the read
     * lock. The statements of other transactions already update the new index.
     */
    @Test
    public void commitOfCreateIndex() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            long tx = beginTransaction(manager, "tblspace1");
            execute(manager, "CREATE BRIN INDEX iv ON tblspace1.t(v)", Collections.emptyList(), new TransactionContext(tx));
            assertCompletionDoesNotWaitForRunningStatement(manager, tx, "INSERT INTO tblspace1.t (k,v) values(2,2)", Collections.emptyList(),
                    () -> {
                        commitTransaction(manager, "tblspace1", tx);
                        return null;
                    });
            assertTrue(indexExists(manager, "t", "iv"));
            assertEquals(2, countRows(manager, "t"));
            try (DataScanner scan = scan(manager, "SELECT k FROM tblspace1.t WHERE v=2", Collections.emptyList())) {
                assertEquals(1, scan.consume().size());
            }
        }
        try (DBManager manager = restart()) {
            assertTrue(indexExists(manager, "t", "iv"));
            assertEquals(2, countRows(manager, "t"));
        }
    }

    /**
     * The COMMIT of a transaction that created a table and loaded it disposes of nothing: it runs
     * under the read lock, so a large load is not applied while every statement of the tablespace
     * waits.
     */
    @Test
    public void commitOfCreateTable() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            long tx = beginTransaction(manager, "tblspace1");
            execute(manager, "CREATE TABLE tblspace1.x (k int primary key, v int)", Collections.emptyList(), new TransactionContext(tx));
            execute(manager, "CREATE INDEX xv ON tblspace1.x(v)", Collections.emptyList(), new TransactionContext(tx));
            for (int i = 0; i < 100; i++) {
                executeUpdate(manager, "INSERT INTO tblspace1.x (k,v) values(?,?)", Arrays.asList(i, i), new TransactionContext(tx));
            }
            assertCompletionDoesNotWaitForRunningStatement(manager, tx, "INSERT INTO tblspace1.t (k,v) values(2,2)", Collections.emptyList(),
                    () -> {
                        commitTransaction(manager, "tblspace1", tx);
                        return null;
                    });
            assertEquals(100, countRows(manager, "x"));
            assertTrue(indexExists(manager, "x", "xv"));
            assertEquals(2, countRows(manager, "t"));
        }
        try (DBManager manager = restart()) {
            assertEquals(100, countRows(manager, "x"));
            assertTrue(indexExists(manager, "x", "xv"));
            assertEquals(2, countRows(manager, "t"));
        }
    }

    /**
     * A transaction that created a table and then dropped it: its COMMIT disposes of the table, so it
     * runs under the write lock.
     */
    @Test
    public void commitOfCreateAndDropTable() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            long tx = beginTransaction(manager, "tblspace1");
            execute(manager, "CREATE TABLE tblspace1.x (k int primary key, v int)", Collections.emptyList(), new TransactionContext(tx));
            executeUpdate(manager, "INSERT INTO tblspace1.x (k,v) values(1,1)", Collections.emptyList(), new TransactionContext(tx));
            execute(manager, "DROP TABLE tblspace1.x", Collections.emptyList(), new TransactionContext(tx));
            assertCompletionWaitsForRunningStatement(manager, tx, "INSERT INTO tblspace1.t (k,v) values(2,2)", Collections.emptyList(),
                    () -> {
                        commitTransaction(manager, "tblspace1", tx);
                        return null;
                    });
            assertNull(manager.getTableSpaceManager("tblspace1").getTableManager("x"));
            assertEquals(2, countRows(manager, "t"));
        }
        try (DBManager manager = restart()) {
            assertNull(manager.getTableSpaceManager("tblspace1").getTableManager("x"));
            assertEquals(2, countRows(manager, "t"));
        }
    }

    /**
     * The ROLLBACK of a transaction that only dropped an existing index disposes of nothing: it runs
     * under the read lock, and the index stays.
     */
    @Test
    public void rollbackOfDropIndex() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            execute(manager, "CREATE BRIN INDEX iv ON tblspace1.t(v)", Collections.emptyList());
            long tx = beginTransaction(manager, "tblspace1");
            execute(manager, "DROP INDEX tblspace1.iv", Collections.emptyList(), new TransactionContext(tx));
            assertCompletionDoesNotWaitForRunningStatement(manager, tx, "INSERT INTO tblspace1.t (k,v) values(2,2)", Collections.emptyList(),
                    () -> {
                        roolbackTransaction(manager, "tblspace1", tx);
                        return null;
                    });
            assertTrue(indexExists(manager, "t", "iv"));
            assertEquals(2, countRows(manager, "t"));
        }
        try (DBManager manager = restart()) {
            assertTrue(indexExists(manager, "t", "iv"));
            assertEquals(2, countRows(manager, "t"));
        }
    }

    @Test
    public void commitOfDropIndex() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            execute(manager, "CREATE BRIN INDEX iv ON tblspace1.t(v)", Collections.emptyList());
            long tx = beginTransaction(manager, "tblspace1");
            execute(manager, "DROP INDEX tblspace1.iv", Collections.emptyList(), new TransactionContext(tx));
            assertCompletionWaitsForRunningStatement(manager, tx, "UPDATE tblspace1.t SET v=? WHERE k=?", Arrays.asList(5, 1),
                    () -> {
                        commitTransaction(manager, "tblspace1", tx);
                        return null;
                    });
            assertFalse(indexExists(manager, "t", "iv"));
            assertEquals(1, countRows(manager, "t"));
        }
        try (DBManager manager = restart()) {
            assertFalse(indexExists(manager, "t", "iv"));
            assertEquals(1, countRows(manager, "t"));
        }
    }

    @Test
    public void commitOfDropTable() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            execute(manager, "CREATE TABLE tblspace1.x (k int primary key, v int)", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO tblspace1.x (k,v) values(1,1)", Collections.emptyList());
            long tx = beginTransaction(manager, "tblspace1");
            execute(manager, "DROP TABLE tblspace1.x", Collections.emptyList(), new TransactionContext(tx));
            assertCompletionWaitsForRunningStatement(manager, tx, "UPDATE tblspace1.x SET v=? WHERE k=?", Arrays.asList(5, 1),
                    () -> {
                        commitTransaction(manager, "tblspace1", tx);
                        return null;
                    });
            assertNull(manager.getTableSpaceManager("tblspace1").getTableManager("x"));
        }
        try (DBManager manager = restart()) {
            assertNull(manager.getTableSpaceManager("tblspace1").getTableManager("x"));
            assertEquals(1, countRows(manager, "t"));
        }
    }

    @Test
    public void rollbackOfCreateTable() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            long tx = beginTransaction(manager, "tblspace1");
            execute(manager, "CREATE TABLE tblspace1.x (k int primary key, v int)", Collections.emptyList(), new TransactionContext(tx));
            assertCompletionWaitsForRunningStatement(manager, tx, "INSERT INTO tblspace1.t (k,v) values(2,2)", Collections.emptyList(),
                    () -> {
                        roolbackTransaction(manager, "tblspace1", tx);
                        return null;
                    });
            assertNull(manager.getTableSpaceManager("tblspace1").getTableManager("x"));
            assertEquals(2, countRows(manager, "t"));
        }
        try (DBManager manager = restart()) {
            assertNull(manager.getTableSpaceManager("tblspace1").getTableManager("x"));
            assertEquals(2, countRows(manager, "t"));
        }
    }

    /**
     * The rollback of an abandoned transaction forced by the activator, which must not wait for a
     * running statement without a bound (see AbandonedTransactionRollbackLockTest): it gives up while
     * the statement runs, leaving the transaction as it was, and rolls it back on a later pass.
     */
    @Test
    public void forcedRollbackOfAbandonedTransaction() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            long tx = beginTransaction(manager, "tblspace1");
            execute(manager, "CREATE BRIN INDEX iv ON tblspace1.t(v)", Collections.emptyList(), new TransactionContext(tx));
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
            AtomicReference<Thread> statementThread = new AtomicReference<>();
            CountDownLatch statementPaused = new CountDownLatch(1);
            CountDownLatch releaseStatement = new CountDownLatch(1);
            SystemInstrumentation.addListener((id, args) -> {
                if ("tableAwareStatementLocked".equals(id) && Thread.currentThread() == statementThread.get()) {
                    statementPaused.countDown();
                    releaseStatement.await();
                }
            });
            Future<?> statement = statementExecutor.submit(() -> {
                statementThread.set(Thread.currentThread());
                return executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(2,2)", Collections.emptyList());
            });
            try {
                assertTrue(statementPaused.await(30, TimeUnit.SECONDS));
                // a long abandon timeout, so that only this transaction is abandoned
                manager.setAbandonedTransactionsTimeout(TimeUnit.HOURS.toMillis(1));
                tableSpaceManager.getTransaction(tx).lastActivityTs = 0;
                Future<?> pass = completionExecutor.submit(() -> {
                    tableSpaceManager.processAbandonedTransactions();
                    return null;
                });
                pass.get(10, TimeUnit.SECONDS);
                assertNotNull("rolled back while a statement was running", tableSpaceManager.getTransaction(tx));
                assertTrue(indexExists(manager, "t", "iv"));
            } finally {
                releaseStatement.countDown();
            }
            statement.get(30, TimeUnit.SECONDS);
            SystemInstrumentation.clear();
            Transaction transaction = tableSpaceManager.getTransaction(tx);
            if (transaction != null) {
                // otherwise the activator of the node has done it in the meantime
                transaction.lastActivityTs = 0;
                tableSpaceManager.processAbandonedTransactions();
            }
            assertNull(tableSpaceManager.getTransaction(tx));
            assertFalse(indexExists(manager, "t", "iv"));
            assertEquals(2, countRows(manager, "t"));
        }
        try (DBManager manager = restart()) {
            assertFalse(indexExists(manager, "t", "iv"));
            assertEquals(2, countRows(manager, "t"));
        }
    }

    /**
     * ALTER TABLE in a transaction commits it under the write lock it already holds: the COMMIT of a
     * transaction that created an index must use that lock, not wait for it.
     */
    @Test
    public void alterTableCommitsATransactionThatCreatedAnIndex() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            long tx = beginTransaction(manager, "tblspace1");
            execute(manager, "CREATE BRIN INDEX iv ON tblspace1.t(v)", Collections.emptyList(), new TransactionContext(tx));
            Future<?> alter = completionExecutor.submit(() -> {
                execute(manager, "ALTER TABLE tblspace1.t ADD COLUMN c int", Collections.emptyList(), new TransactionContext(tx));
                return null;
            });
            alter.get(30, TimeUnit.SECONDS);
            assertNull(manager.getTableSpaceManager("tblspace1").getTransaction(tx));
            assertTrue(indexExists(manager, "t", "iv"));
        }
        try (DBManager manager = restart()) {
            assertTrue(indexExists(manager, "t", "iv"));
            assertEquals(1, countRows(manager, "t"));
        }
    }
}
