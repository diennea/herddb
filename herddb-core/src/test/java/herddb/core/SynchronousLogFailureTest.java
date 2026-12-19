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
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import herddb.codec.RecordSerializer;
import herddb.log.CommitLog;
import herddb.log.CommitLogManager;
import herddb.log.CommitLogResult;
import herddb.log.LogEntry;
import herddb.log.LogEntryType;
import herddb.log.LogNotAvailableException;
import herddb.log.LogSequenceNumber;
import herddb.mem.MemoryCommitLogManager;
import herddb.mem.MemoryDataStorageManager;
import herddb.mem.MemoryMetadataStorageManager;
import herddb.model.DataScanner;
import herddb.model.Projection;
import herddb.model.StatementEvaluationContext;
import herddb.model.Table;
import herddb.model.TransactionContext;
import herddb.model.commands.CreateTableSpaceStatement;
import herddb.model.commands.InsertStatement;
import herddb.model.commands.ScanStatement;
import herddb.server.ServerConfiguration;
import herddb.utils.DataAccessor;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BiConsumer;
import java.util.function.Predicate;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * A commit log can refuse an entry by throwing from {@link CommitLog#log(LogEntry, boolean)}
 * instead of returning a failed result: the file commit log does it once it has failed, and on
 * interrupt. Every lock taken before the write must still be released, otherwise the first
 * checkpoint, and the close of the tablespace, block forever on the tablespace lock, and the
 * statements touching the same records time out on the row locks.
 */
public class SynchronousLogFailureTest {

    private static final String SIMULATED_FAILURE = "the log refuses the entry (simulated)";

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    /**
     * Throws synchronously from log() for the entries matching a predicate.
     */
    private static final class RefusingCommitLogManager extends CommitLogManager {

        private final CommitLogManager delegate = new MemoryCommitLogManager();
        volatile Predicate<LogEntry> refuse = (entry) -> false;

        @Override
        public CommitLog createCommitLog(String tableSpaceUUID, String tablespaceName, String localNodeId) throws LogNotAvailableException {
            CommitLog log = delegate.createCommitLog(tableSpaceUUID, tablespaceName, localNodeId);
            return new CommitLog() {
                @Override
                public CommitLogResult log(LogEntry entry, boolean synch) throws LogNotAvailableException {
                    if (refuse.test(entry)) {
                        throw new LogNotAvailableException(SIMULATED_FAILURE);
                    }
                    return log.log(entry, synch);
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

    private RefusingCommitLogManager commitLogManager;

    private DBManager startManager() throws Exception {
        ServerConfiguration configuration = new ServerConfiguration();
        // a row lock left behind shows up as a timeout instead of a hang
        configuration.set(ServerConfiguration.PROPERTY_WRITELOCK_TIMEOUT, 2);
        configuration.set(ServerConfiguration.PROPERTY_READLOCK_TIMEOUT, 2);
        commitLogManager = new RefusingCommitLogManager();
        DBManager manager = new DBManager("localhost",
                new MemoryMetadataStorageManager(),
                new MemoryDataStorageManager(),
                commitLogManager,
                folder.newFolder("tmp").toPath(), null, configuration, null);
        manager.start();
        manager.executeStatement(new CreateTableSpaceStatement("tblspace1", Collections.singleton("localhost"), "localhost", 1, 0, 0),
                StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
        assertTrue(manager.waitForTablespace("tblspace1", 10000));
        execute(manager, "CREATE TABLE tblspace1.t (k int primary key, v int)", Collections.emptyList());
        execute(manager, "CREATE UNIQUE INDEX t_v ON tblspace1.t(v)", Collections.emptyList());
        return manager;
    }

    /**
     * Runs a checkpoint, which needs the tablespace write lock. If the checkpoint does not complete
     * the lock has been leaked.
     */
    private static void assertCheckpointCompletes(DBManager manager) throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor(r -> {
            Thread thread = new Thread(r, "checkpoint");
            thread.setDaemon(true);
            return thread;
        });
        try {
            Future<?> checkpoint = executor.submit(() -> {
                manager.checkpoint();
                return null;
            });
            try {
                checkpoint.get(10, TimeUnit.SECONDS);
            } catch (TimeoutException leaked) {
                fail("the checkpoint is blocked: the tablespace lock has been leaked");
            }
        } finally {
            executor.shutdown();
        }
    }

    private static void assertSimulatedFailure(Throwable error) {
        assertTrue("unexpected error " + error, String.valueOf(error).contains(SIMULATED_FAILURE)
                || (error.getCause() != null && String.valueOf(error.getCause()).contains(SIMULATED_FAILURE)));
    }

    private static List<String> rows(DBManager manager) throws Exception {
        try (DataScanner scan = TestUtils.scan(manager, "SELECT k, v FROM tblspace1.t ORDER BY k", Collections.emptyList())) {
            List<String> result = new ArrayList<>();
            for (DataAccessor row : scan.consume()) {
                result.add(row.get("k") + "=" + row.get("v"));
            }
            return result;
        }
    }

    private interface ManagerTest {

        void run(DBManager manager) throws Exception;
    }

    /**
     * Runs a test and closes the manager only if the test passes: after a failure the tablespace
     * lock may have been leaked, and closing the manager would block forever.
     */
    private void runAndClose(ManagerTest test) throws Exception {
        DBManager manager = startManager();
        test.run(manager);
        manager.close();
    }

    @Test
    public void refusedBeginOfAnImplicitTransactionReleasesTheTableSpaceLock() throws Exception {
        runAndClose(manager -> {
            Table table = manager.getTableSpaceManager("tblspace1").getTableManager("t").getTable();
            commitLogManager.refuse = (entry) -> entry.type == LogEntryType.BEGINTRANSACTION;
            try {
                manager.executeUpdate(new InsertStatement("tblspace1", "t", RecordSerializer.makeRecord(table, "k", 1, "v", 1)),
                        StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.AUTOTRANSACTION_TRANSACTION);
                fail("the BEGIN must be refused");
            } catch (Exception expected) {
                assertSimulatedFailure(expected);
            }
            commitLogManager.refuse = (entry) -> false;

            assertCheckpointCompletes(manager);
            assertTrue(manager.getTableSpaceManager("tblspace1").getTransactions().isEmpty());
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(1,1)", Collections.emptyList());
            assertEquals(Arrays.asList("1=1"), rows(manager));
        });
    }

    @Test
    public void refusedExplicitBeginReleasesTheTableSpaceLock() throws Exception {
        runAndClose(manager -> {
            commitLogManager.refuse = (entry) -> entry.type == LogEntryType.BEGINTRANSACTION;
            try {
                beginTransaction(manager, "tblspace1");
                fail("the BEGIN must be refused");
            } catch (Exception expected) {
                assertSimulatedFailure(expected);
            }
            commitLogManager.refuse = (entry) -> false;

            assertCheckpointCompletes(manager);
            assertTrue(manager.getTableSpaceManager("tblspace1").getTransactions().isEmpty());
        });
    }

    @Test
    public void refusedBeginOfTheImplicitTransactionOfAScanReleasesTheTableSpaceLock() throws Exception {
        runAndClose(manager -> {
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(1,1)", Collections.emptyList());
            Table table = manager.getTableSpaceManager("tblspace1").getTableManager("t").getTable();
            commitLogManager.refuse = (entry) -> entry.type == LogEntryType.BEGINTRANSACTION;
            // keeping the read locks requires a transaction, so the scan starts an implicit one
            try (DataScanner scan = manager.scan(new ScanStatement("tblspace1", "t",
                            Projection.IDENTITY(table.columnNames, table.getColumns()), null, null, null),
                    StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT_KEEP_READ_LOCKS(), TransactionContext.AUTOTRANSACTION_TRANSACTION)) {
                fail("the BEGIN must be refused");
            } catch (Exception expected) {
                // the error of the log reaches the client, its message included
                assertSimulatedFailure(expected);
            }
            commitLogManager.refuse = (entry) -> false;

            assertCheckpointCompletes(manager);
            assertTrue(manager.getTableSpaceManager("tblspace1").getTransactions().isEmpty());
        });
    }

    @Test
    public void refusedInsertReleasesItsRowAndIndexLocks() throws Exception {
        runAndClose(manager -> {
            commitLogManager.refuse = (entry) -> entry.type == LogEntryType.INSERT;
            try {
                executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(1,1)", Collections.emptyList());
                fail("the INSERT must be refused");
            } catch (Exception expected) {
                assertSimulatedFailure(expected);
            }
            commitLogManager.refuse = (entry) -> false;

            assertCheckpointCompletes(manager);
            // the lock of the record and the lock of the unique index value are free: without them
            // released this INSERT would time out
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(1,1)", Collections.emptyList());
            assertEquals(Arrays.asList("1=1"), rows(manager));
        });
    }
}
