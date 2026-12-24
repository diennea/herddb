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
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import herddb.file.FileCommitLogManager;
import herddb.file.FileDataStorageManager;
import herddb.file.FileMetadataStorageManager;
import herddb.log.CommitLog;
import herddb.log.CommitLogManager;
import herddb.log.CommitLogResult;
import herddb.log.LogEntry;
import herddb.log.LogEntryType;
import herddb.log.LogNotAvailableException;
import herddb.log.LogSequenceNumber;
import herddb.model.DataScanner;
import herddb.model.NotLeaderException;
import herddb.model.OutcomeUnknownException;
import herddb.model.StatementEvaluationContext;
import herddb.model.StatementExecutionException;
import herddb.model.TableSpaceFailedException;
import herddb.model.TransactionContext;
import herddb.model.commands.CreateTableSpaceStatement;
import herddb.server.ServerConfiguration;
import herddb.utils.DataAccessor;
import herddb.utils.SystemInstrumentation;
import java.lang.reflect.Field;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.StampedLock;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Predicate;
import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * A ROLLBACK whose write to the log fails asynchronously must still roll the transaction back in
 * memory: otherwise the transaction keeps its row locks, while the completion claim it holds refuses
 * any further COMMIT or ROLLBACK, so the locks are never released until a restart.
 * <p>
 * The simulated failure does not write the ROLLBACK at all, so after a restart the transaction is
 * found pending in the log and rolled back when the tablespace starts as leader. Unlike a real log,
 * the simulated one does not fail after the failed write: the tablespace must then mark itself as
 * failed, so that the activator restarts it from the log instead of letting it go on with a memory
 * that the log does not reflect.
 */
public class RollbackLogFailureTest {

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private Path metadataPath;
    private Path dataPath;
    private Path logsPath;
    private Path tmpPath;

    /**
     * Can make the write of some entries fail asynchronously, without writing them.
     */
    private static final class InjectingCommitLogManager extends CommitLogManager {

        private final CommitLogManager delegate;
        volatile Predicate<LogEntry> failAsyncOn = (entry) -> false;
        /**
         * Entries written to the log, and then reported as failed.
         */
        volatile Predicate<LogEntry> writeAndFailOn = (entry) -> false;
        /**
         * Called after each entry has been written.
         */
        volatile Consumer<LogEntry> afterWrite = (entry) -> {
        };

        InjectingCommitLogManager(CommitLogManager delegate) {
            this.delegate = delegate;
        }

        @Override
        public void start() throws LogNotAvailableException {
            delegate.start();
        }

        @Override
        public void close() {
            delegate.close();
        }

        @Override
        public CommitLog createCommitLog(String tableSpaceUUID, String tablespaceName, String localNodeId) throws LogNotAvailableException {
            CommitLog log = delegate.createCommitLog(tableSpaceUUID, tablespaceName, localNodeId);
            return new CommitLog() {
                @Override
                public CommitLogResult log(LogEntry entry, boolean synch) throws LogNotAvailableException {
                    if (failAsyncOn.test(entry)) {
                        CompletableFuture<LogSequenceNumber> failed = new CompletableFuture<>();
                        failed.completeExceptionally(new LogNotAvailableException(new Exception("simulated asynchronous failure of the log")));
                        return new CommitLogResult(failed, false, true);
                    }
                    if (writeAndFailOn.test(entry)) {
                        log.log(entry, true).getLogSequenceNumber();
                        CompletableFuture<LogSequenceNumber> failed = new CompletableFuture<>();
                        failed.completeExceptionally(new LogNotAvailableException(new Exception("simulated failure of the log after the write")));
                        return new CommitLogResult(failed, false, true);
                    }
                    CommitLogResult result = log.log(entry, synch);
                    afterWrite.accept(entry);
                    return result;
                }

                @Override
                public void recovery(LogSequenceNumber snapshotSequenceNumber, BiConsumer<LogSequenceNumber, LogEntry> consumer, boolean fencing) throws LogNotAvailableException {
                    log.recovery(snapshotSequenceNumber, consumer, fencing);
                }

                @Override
                public LogSequenceNumber getLastSequenceNumber() {
                    return log.getLastSequenceNumber();
                }

                @Override
                public void startWriting(int expectedReplicaCount) throws LogNotAvailableException {
                    log.startWriting(expectedReplicaCount);
                }

                @Override
                public void clear() throws LogNotAvailableException {
                    log.clear();
                }

                @Override
                public void close() throws LogNotAvailableException {
                    log.close();
                }

                @Override
                public boolean isFailed() {
                    return log.isFailed();
                }

                @Override
                public boolean isClosed() {
                    return log.isClosed();
                }

                @Override
                public void dropOldLedgers(LogSequenceNumber lastCheckPointSequenceNumber) throws LogNotAvailableException {
                    log.dropOldLedgers(lastCheckPointSequenceNumber);
                }
            };
        }
    }

    private InjectingCommitLogManager commitLogManager;

    @After
    public void clearInstrumentation() {
        SystemInstrumentation.clear();
    }

    private DBManager startManager() throws Exception {
        ServerConfiguration configuration = new ServerConfiguration();
        // a lock left behind shows up as a timeout instead of a hang
        configuration.set(ServerConfiguration.PROPERTY_WRITELOCK_TIMEOUT, 2);
        configuration.set(ServerConfiguration.PROPERTY_READLOCK_TIMEOUT, 2);
        commitLogManager = new InjectingCommitLogManager(new FileCommitLogManager(logsPath));
        DBManager manager = new DBManager("localhost",
                new FileMetadataStorageManager(metadataPath),
                new FileDataStorageManager(dataPath),
                commitLogManager,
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
        return manager;
    }

    private DBManager restart() throws Exception {
        DBManager manager = startManager();
        assertTrue("the tablespace did not boot after replaying the log", manager.waitForTablespace("tblspace1", 20000));
        return manager;
    }

    /**
     * The log used by these tests keeps working after the simulated failure, so the tablespace marks
     * itself as failed and the activator restarts it from the log: waits for the new instance.
     */
    private static TableSpaceManager awaitRestartedFromTheLog(DBManager manager, TableSpaceManager failed) throws Exception {
        assertTrue("the tablespace must be marked as failed", failed.isFailed());
        for (int i = 0; i < 300; i++) {
            TableSpaceManager current = manager.getTableSpaceManager("tblspace1");
            if (current != null && current != failed && !current.isFailed() && manager.waitForTablespace("tblspace1", 1000)) {
                return current;
            }
            Thread.sleep(100);
        }
        throw new AssertionError("the failed tablespace has not been restarted");
    }

    private static List<String> rows(DBManager manager) throws Exception {
        try (DataScanner scan = scan(manager, "SELECT k, v FROM tblspace1.t ORDER BY k", Collections.emptyList())) {
            List<String> result = new ArrayList<>();
            for (DataAccessor row : scan.consume()) {
                result.add(row.get("k") + "=" + row.get("v"));
            }
            return result;
        }
    }

    @Test
    public void clientRollbackFailingInTheLogReleasesTheTransaction() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            // taken before the failure: the activator may stop the failed instance as soon as the log fails
            TableSpaceManager failed = manager.getTableSpaceManager("tblspace1");
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "UPDATE tblspace1.t set v=2 where k=1", Collections.emptyList(), new TransactionContext(tx));

            commitLogManager.failAsyncOn = (entry) -> entry.type == LogEntryType.ROLLBACKTRANSACTION;
            try {
                roolbackTransaction(manager, "tblspace1", tx);
                fail("the ROLLBACK must report the failure of the log");
            } catch (StatementExecutionException expected) {
                assertTrue(expected.toString(), expected.toString().contains("simulated asynchronous failure of the log"));
            }
            commitLogManager.failAsyncOn = (entry) -> false;

            assertNull("the transaction must be gone", failed.getTransaction(tx));
            awaitRestartedFromTheLog(manager, failed);
            try {
                roolbackTransaction(manager, "tblspace1", tx);
                fail("the transaction does not exist anymore");
            } catch (StatementExecutionException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains("no such transaction"));
            }
            // the change of the transaction has been discarded and its lock released
            assertEquals(Arrays.asList("1=1"), rows(manager));
            executeUpdate(manager, "UPDATE tblspace1.t set v=3 where k=1", Collections.emptyList());
            assertEquals(Arrays.asList("1=3"), rows(manager));
        }
        try (DBManager manager = restart()) {
            assertEquals(Arrays.asList("1=3"), rows(manager));
            assertTrue(manager.getTableSpaceManager("tblspace1").getTransactions().isEmpty());
        }
    }

    /**
     * Tells whether the tablespace write lock is held, as seen by the log when an entry is written.
     */
    private static boolean isTableSpaceWriteLocked(TableSpaceManager tableSpaceManager) {
        try {
            Field field = TableSpaceManager.class.getDeclaredField("generalLock");
            field.setAccessible(true);
            return ((StampedLock) field.get(tableSpaceManager)).isWriteLocked();
        } catch (ReflectiveOperationException err) {
            throw new IllegalStateException(err);
        }
    }

    private static boolean hasIndex(TableSpaceManager tableSpaceManager, String table, String index) {
        return tableSpaceManager.getIndexesOnTable(table) != null && tableSpaceManager.getIndexesOnTable(table).containsKey(index);
    }

    /**
     * The ROLLBACK of a transaction that created an index disposes of it, so it is written and applied
     * under the tablespace write lock, on the calling thread: when the log fails the ROLLBACK, the
     * transaction is rolled back in memory under that same lock, which disposes of the index, and the
     * write lock is released (the tablespace restarts, which needs it). Without the write lock, the
     * disposal could close the index under a statement of another transaction updating it.
     */
    @Test
    public void clientRollbackOfACreatedIndexFailingInTheLogDisposesOfTheIndexUnderTheWriteLock() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            TableSpaceManager failed = manager.getTableSpaceManager("tblspace1");
            long tx = beginTransaction(manager, "tblspace1");
            execute(manager, "CREATE BRIN INDEX iv ON tblspace1.t(v)", Collections.emptyList(), new TransactionContext(tx));

            AtomicReference<Boolean> writeLocked = new AtomicReference<>();
            commitLogManager.failAsyncOn = (entry) -> {
                if (entry.type != LogEntryType.ROLLBACKTRANSACTION) {
                    return false;
                }
                writeLocked.set(isTableSpaceWriteLocked(failed));
                return true;
            };
            try {
                roolbackTransaction(manager, "tblspace1", tx);
                fail("the ROLLBACK must report the failure of the log");
            } catch (StatementExecutionException expected) {
                assertTrue(expected.toString(), expected.toString().contains("simulated asynchronous failure of the log"));
            }
            commitLogManager.failAsyncOn = (entry) -> false;

            assertEquals("the ROLLBACK must be written under the tablespace write lock", Boolean.TRUE, writeLocked.get());
            assertNull("the transaction must be gone", failed.getTransaction(tx));
            assertFalse("the index must be gone", hasIndex(failed, "t", "iv"));
            TableSpaceManager restarted = awaitRestartedFromTheLog(manager, failed);
            assertFalse(hasIndex(restarted, "t", "iv"));
            executeUpdate(manager, "UPDATE tblspace1.t set v=3 where k=1", Collections.emptyList());
            assertEquals(Arrays.asList("1=3"), rows(manager));
        }
        try (DBManager manager = restart()) {
            assertEquals(Arrays.asList("1=3"), rows(manager));
            assertFalse(hasIndex(manager.getTableSpaceManager("tblspace1"), "t", "iv"));
            assertTrue(manager.getTableSpaceManager("tblspace1").getTransactions().isEmpty());
        }
    }

    /**
     * The COMMIT of a transaction that dropped an index disposes of it, so it is written and applied
     * under the tablespace write lock, on the calling thread: when the log fails the COMMIT, the
     * transaction is rolled back in memory, which keeps the index, and the write lock is released.
     */
    @Test
    public void clientCommitOfADroppedIndexFailingInTheLogKeepsTheIndexUnderTheWriteLock() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            execute(manager, "CREATE BRIN INDEX iv ON tblspace1.t(v)", Collections.emptyList());
            TableSpaceManager failed = manager.getTableSpaceManager("tblspace1");
            long tx = beginTransaction(manager, "tblspace1");
            execute(manager, "DROP INDEX tblspace1.iv", Collections.emptyList(), new TransactionContext(tx));

            AtomicReference<Boolean> writeLocked = new AtomicReference<>();
            commitLogManager.failAsyncOn = (entry) -> {
                if (entry.type != LogEntryType.COMMITTRANSACTION) {
                    return false;
                }
                writeLocked.set(isTableSpaceWriteLocked(failed));
                return true;
            };
            try {
                commitTransaction(manager, "tblspace1", tx);
                fail("the COMMIT must report the failure of the log");
            } catch (StatementExecutionException expected) {
                assertTrue(expected.toString(), expected.toString().contains("simulated asynchronous failure of the log"));
            }
            commitLogManager.failAsyncOn = (entry) -> false;

            assertEquals("the COMMIT must be written under the tablespace write lock", Boolean.TRUE, writeLocked.get());
            assertNull("the transaction must be gone", failed.getTransaction(tx));
            assertTrue("the index must still be there", hasIndex(failed, "t", "iv"));
            TableSpaceManager restarted = awaitRestartedFromTheLog(manager, failed);
            assertTrue(hasIndex(restarted, "t", "iv"));
            executeUpdate(manager, "UPDATE tblspace1.t set v=3 where k=1", Collections.emptyList());
            assertEquals(Arrays.asList("1=3"), rows(manager));
        }
        try (DBManager manager = restart()) {
            assertEquals(Arrays.asList("1=3"), rows(manager));
            assertTrue(hasIndex(manager.getTableSpaceManager("tblspace1"), "t", "iv"));
            assertTrue(manager.getTableSpaceManager("tblspace1").getTransactions().isEmpty());
        }
    }

    /**
     * The COMMIT of a transaction that only created an index disposes of nothing and runs under the
     * read lock; when the log fails it, the transaction is rolled back in memory, which disposes of the
     * index, and the tablespace restarts from the log.
     */
    @Test
    public void clientCommitOfACreatedIndexFailingInTheLogDisposesOfTheIndex() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            // taken before the failure: the activator may stop the failed instance as soon as the log fails
            TableSpaceManager failed = manager.getTableSpaceManager("tblspace1");
            long tx = beginTransaction(manager, "tblspace1");
            execute(manager, "CREATE BRIN INDEX iv ON tblspace1.t(v)", Collections.emptyList(), new TransactionContext(tx));

            commitLogManager.failAsyncOn = (entry) -> entry.type == LogEntryType.COMMITTRANSACTION;
            try {
                commitTransaction(manager, "tblspace1", tx);
                fail("the COMMIT must report the failure of the log");
            } catch (StatementExecutionException expected) {
                assertTrue(expected.toString(), expected.toString().contains("simulated asynchronous failure of the log"));
            }
            commitLogManager.failAsyncOn = (entry) -> false;

            assertNull("the transaction must be gone", failed.getTransaction(tx));
            assertFalse("the index must be gone", hasIndex(failed, "t", "iv"));
            TableSpaceManager restarted = awaitRestartedFromTheLog(manager, failed);
            assertFalse(hasIndex(restarted, "t", "iv"));
            executeUpdate(manager, "UPDATE tblspace1.t set v=3 where k=1", Collections.emptyList());
            assertEquals(Arrays.asList("1=3"), rows(manager));
        }
        try (DBManager manager = restart()) {
            assertEquals(Arrays.asList("1=3"), rows(manager));
            assertTrue(manager.getTableSpaceManager("tblspace1").getTransactions().isEmpty());
        }
    }

    @Test
    public void forcedRollbackFailingInTheLogReleasesTheTransaction() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "UPDATE tblspace1.t set v=2 where k=1", Collections.emptyList(), new TransactionContext(tx));

            commitLogManager.failAsyncOn = (entry) -> entry.type == LogEntryType.ROLLBACKTRANSACTION;
            manager.setAbandonedTransactionsTimeout(1);
            Thread.sleep(10);
            // the activator may run it concurrently, call it until the transaction has been processed
            for (int i = 0; i < 50 && tableSpaceManager.getTransaction(tx) != null; i++) {
                try {
                    tableSpaceManager.processAbandonedTransactions();
                } catch (LogNotAvailableException expected) {
                    // the failure of the log is reported to the activator, which logs it
                }
                Thread.sleep(100);
            }
            manager.setAbandonedTransactionsTimeout(0);
            commitLogManager.failAsyncOn = (entry) -> false;

            assertNull("the transaction must be gone", tableSpaceManager.getTransaction(tx));
            awaitRestartedFromTheLog(manager, tableSpaceManager);
            assertTrue(manager.getTableSpaceManager("tblspace1").getTransactions().isEmpty());
            assertEquals(Arrays.asList("1=1"), rows(manager));
            executeUpdate(manager, "UPDATE tblspace1.t set v=3 where k=1", Collections.emptyList());
            assertEquals(Arrays.asList("1=3"), rows(manager));
        }
        try (DBManager manager = restart()) {
            assertEquals(Arrays.asList("1=3"), rows(manager));
            assertTrue(manager.getTableSpaceManager("tblspace1").getTransactions().isEmpty());
        }
    }

    private static LogSequenceNumber actualLogSequenceNumber(TableSpaceManager tableSpaceManager) throws Exception {
        Field field = TableSpaceManager.class.getDeclaredField("actualLogSequenceNumber");
        field.setAccessible(true);
        return (LogSequenceNumber) field.get(tableSpaceManager);
    }

    /**
     * The in-memory rollback applied when the COMMIT fails in the log must not touch the position of
     * the log recorded by the tablespace: there is no position to record.
     */
    @Test
    public void commitFailingInTheLogKeepsTheLogPosition() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "UPDATE tblspace1.t set v=2 where k=1", Collections.emptyList(), new TransactionContext(tx));
            LogSequenceNumber before = actualLogSequenceNumber(tableSpaceManager);
            assertTrue(before + "", !before.isStartOfTime());

            commitLogManager.failAsyncOn = (entry) -> entry.type == LogEntryType.COMMITTRANSACTION;
            try {
                commitTransaction(manager, "tblspace1", tx);
                fail("the COMMIT must report the failure of the log");
            } catch (StatementExecutionException expected) {
                assertTrue(expected.toString(), expected.toString().contains("simulated asynchronous failure of the log"));
            }
            commitLogManager.failAsyncOn = (entry) -> false;

            assertNull("the transaction must be gone", tableSpaceManager.getTransaction(tx));
            assertEquals(before, actualLogSequenceNumber(tableSpaceManager));
            awaitRestartedFromTheLog(manager, tableSpaceManager);
            assertEquals(Arrays.asList("1=1"), rows(manager));
        }
        try (DBManager manager = restart()) {
            assertEquals(Arrays.asList("1=1"), rows(manager));
            assertTrue(manager.getTableSpaceManager("tblspace1").getTransactions().isEmpty());
        }
    }

    /**
     * Records whether the tablespace has been marked as failed when the in-memory rollback of the
     * given transaction starts, before it releases the locks of the transaction.
     */
    private static AtomicReference<Boolean> failedAtInMemoryRollback(TableSpaceManager tableSpaceManager, long tx) {
        AtomicReference<Boolean> failedAtRollback = new AtomicReference<>();
        SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener("tableSpaceApplyEntry") {
            @Override
            public void acceptSingle(Object... args) {
                LogEntry entry = (LogEntry) args[1];
                if (args[0] == tableSpaceManager && entry.type == LogEntryType.ROLLBACKTRANSACTION && entry.transactionId == tx) {
                    failedAtRollback.compareAndSet(null, tableSpaceManager.isFailed());
                }
            }
        });
        return failedAtRollback;
    }

    /**
     * A COMMIT reported as failed by the log may still be in it: the tablespace must be marked as
     * failed before the in-memory rollback releases the locks of the transaction, otherwise another
     * statement could validate against the rolled back memory and reach the log, and a replay would
     * apply both. This COMMIT, of a transaction changing only records, is applied on callbacksExecutor.
     */
    @Test
    public void commitWrittenButReportedAsFailedFailsTheTableSpaceBeforeReleasingTheLocks() throws Exception {
        commitWrittenButReportedAsFailed(false);
    }

    /**
     * As above, for a COMMIT of a transaction that created a table, completed on the calling thread
     * under the tablespace write lock.
     */
    @Test
    public void commitUnderTheWriteLockWrittenButReportedAsFailedFailsTheTableSpaceBeforeReleasingTheLocks() throws Exception {
        commitWrittenButReportedAsFailed(true);
    }

    private void commitWrittenButReportedAsFailed(boolean createTable) throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "UPDATE tblspace1.t set v=2 where k=1", Collections.emptyList(), new TransactionContext(tx));
            if (createTable) {
                execute(manager, "CREATE TABLE tblspace1.t2 (k int primary key)", Collections.emptyList(), new TransactionContext(tx));
            }
            AtomicReference<Boolean> failedAtRollback = failedAtInMemoryRollback(tableSpaceManager, tx);

            commitLogManager.writeAndFailOn = (entry) -> entry.type == LogEntryType.COMMITTRANSACTION;
            try {
                commitTransaction(manager, "tblspace1", tx);
                fail("the COMMIT must report the failure of the log");
            } catch (OutcomeUnknownException expected) {
                assertTrue(expected.toString(), expected.toString().contains("simulated failure of the log after the write"));
            }
            commitLogManager.writeAndFailOn = (entry) -> false;

            assertEquals("the tablespace must be failed before the locks are released", Boolean.TRUE, failedAtRollback.get());
            assertNull("the transaction must be gone", tableSpaceManager.getTransaction(tx));
            TableSpaceManager restarted = awaitRestartedFromTheLog(manager, tableSpaceManager);
            // the COMMIT is in the log: the restart applies it
            assertEquals(Arrays.asList("1=2"), rows(manager));
            assertEquals(createTable, restarted.getTableManager("t2") != null);
            executeUpdate(manager, "UPDATE tblspace1.t set v=3 where k=1", Collections.emptyList());
        }
        try (DBManager manager = restart()) {
            assertEquals(Arrays.asList("1=3"), rows(manager));
            assertEquals(createTable, manager.getTableSpaceManager("tblspace1").getTableManager("t2") != null);
            assertTrue(manager.getTableSpaceManager("tblspace1").getTransactions().isEmpty());
        }
    }

    /**
     * The same for a COMMIT that never reached the log: its outcome is unknown to the engine all the
     * same.
     */
    @Test
    public void commitFailingInTheLogFailsTheTableSpaceBeforeReleasingTheLocks() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "UPDATE tblspace1.t set v=2 where k=1", Collections.emptyList(), new TransactionContext(tx));
            AtomicReference<Boolean> failedAtRollback = failedAtInMemoryRollback(tableSpaceManager, tx);

            commitLogManager.failAsyncOn = (entry) -> entry.type == LogEntryType.COMMITTRANSACTION;
            try {
                commitTransaction(manager, "tblspace1", tx);
                fail("the COMMIT must report the failure of the log");
            } catch (OutcomeUnknownException expected) {
                assertTrue(expected.toString(), expected.toString().contains("simulated asynchronous failure of the log"));
            }
            commitLogManager.failAsyncOn = (entry) -> false;

            assertEquals("the tablespace must be failed before the locks are released", Boolean.TRUE, failedAtRollback.get());
            awaitRestartedFromTheLog(manager, tableSpaceManager);
            assertEquals(Arrays.asList("1=1"), rows(manager));
        }
        try (DBManager manager = restart()) {
            assertEquals(Arrays.asList("1=1"), rows(manager));
            assertTrue(manager.getTableSpaceManager("tblspace1").getTransactions().isEmpty());
        }
    }

    /**
     * The outcome of a BEGIN reported as failed by the log is unknown: it may be in the log. The
     * transaction is not registered, and the tablespace is restarted from the log.
     */
    @Test
    public void beginFailingInTheLogFailsTheTableSpace() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
            commitLogManager.failAsyncOn = (entry) -> entry.type == LogEntryType.BEGINTRANSACTION;
            try {
                beginTransaction(manager, "tblspace1");
                fail("the BEGIN must report the failure of the log");
            } catch (OutcomeUnknownException expected) {
                assertTrue(expected.toString(), expected.toString().contains("simulated asynchronous failure of the log"));
            }
            commitLogManager.failAsyncOn = (entry) -> false;

            assertTrue(tableSpaceManager.getTransactions().isEmpty());
            awaitRestartedFromTheLog(manager, tableSpaceManager);
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "UPDATE tblspace1.t set v=2 where k=1", Collections.emptyList(), new TransactionContext(tx));
            commitTransaction(manager, "tblspace1", tx);
            assertEquals(Arrays.asList("1=2"), rows(manager));
        }
        try (DBManager manager = restart()) {
            assertEquals(Arrays.asList("1=2"), rows(manager));
        }
    }

    /**
     * An UPDATE of several records outside of a transaction is written as an internal transaction:
     * when the tablespace fails after its changes are written, its COMMIT is refused, so the statement
     * has no effect and can be retried once the tablespace is back.
     */
    @Test
    public void internalTransactionCommitRefusedByAFailedTableSpace() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(2,2)", Collections.emptyList());
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
            AtomicInteger changes = new AtomicInteger();
            commitLogManager.afterWrite = (entry) -> {
                if (entry.type == LogEntryType.UPDATE && entry.transactionId > 0 && changes.incrementAndGet() == 2) {
                    tableSpaceManager.setFailed("simulated failure after the last change of an internal transaction", null);
                }
            };
            try {
                executeUpdate(manager, "UPDATE tblspace1.t set v=v+10", Collections.emptyList());
                fail("the COMMIT must be refused");
            } catch (TableSpaceFailedException expected) {
                // retried by every client, as for a change of leader
                assertTrue(expected instanceof NotLeaderException);
            }
            commitLogManager.afterWrite = (entry) -> {
            };
            assertEquals(2, changes.get());

            awaitRestartedFromTheLog(manager, tableSpaceManager);
            assertEquals(Arrays.asList("1=1", "2=2"), rows(manager));
            executeUpdate(manager, "UPDATE tblspace1.t set v=v+10", Collections.emptyList());
            assertEquals(Arrays.asList("1=11", "2=12"), rows(manager));
        }
        try (DBManager manager = restart()) {
            assertEquals(Arrays.asList("1=11", "2=12"), rows(manager));
            assertTrue(manager.getTableSpaceManager("tblspace1").getTransactions().isEmpty());
        }
    }
}
