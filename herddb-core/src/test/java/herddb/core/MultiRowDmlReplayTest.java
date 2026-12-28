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
import static org.junit.Assert.assertNotNull;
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
import herddb.model.DMLStatement;
import herddb.model.DataScanner;
import herddb.model.ForeignKeyViolationException;
import herddb.model.Record;
import herddb.model.RecordFunction;
import herddb.model.StatementEvaluationContext;
import herddb.model.StatementExecutionException;
import herddb.model.TableContext;
import herddb.model.TransactionContext;
import herddb.model.UniqueIndexContraintViolationException;
import herddb.model.commands.CreateTableSpaceStatement;
import herddb.model.commands.DeleteStatement;
import herddb.model.commands.UpdateStatement;
import herddb.server.ServerConfiguration;
import herddb.utils.Bytes;
import herddb.utils.DataAccessor;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.function.Predicate;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * An UPDATE or a DELETE that touches several records must reach the log as a whole or not at all:
 * when one record fails validation, or the scan fails, or the log fails, nothing of the statement
 * may be applied, neither by the leader nor by a later replay of the log.
 * <p>
 * Every test restarts the server without a checkpoint, so that the state after the restart is
 * rebuilt by replaying the log, and checks both the outcome seen by the client and the data after
 * the restart.
 */
public class MultiRowDmlReplayTest {

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private Path metadataPath;
    private Path dataPath;
    private Path logsPath;
    private Path tmpPath;

    /**
     * Records the entries written to the log and can refuse one of them, synchronously, as a log
     * that is not able to write would do.
     */
    private static final class InjectingCommitLogManager extends CommitLogManager {

        private final CommitLogManager delegate;
        final List<LogEntry> written = new CopyOnWriteArrayList<>();
        volatile Predicate<LogEntry> failOn = (entry) -> false;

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
                    if (failOn.test(entry)) {
                        throw new LogNotAvailableException(new Exception("simulated failure of the log"));
                    }
                    written.add(entry);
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

    private InjectingCommitLogManager commitLogManager;

    private DBManager startManager() throws Exception {
        ServerConfiguration configuration = new ServerConfiguration();
        // a lock left behind by a failed statement shows up as a timeout instead of a hang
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
        return manager;
    }

    private DBManager restart() throws Exception {
        DBManager manager = startManager();
        assertTrue("the tablespace did not boot after replaying the log", manager.waitForTablespace("tblspace1", 20000));
        return manager;
    }

    private static List<String> rows(DBManager manager, String table) throws Exception {
        try (DataScanner scan = scan(manager, "SELECT * FROM tblspace1." + table + " ORDER BY k", Collections.emptyList())) {
            List<String> result = new ArrayList<>();
            for (DataAccessor row : scan.consume()) {
                result.add(row.toMap().toString());
            }
            return result;
        }
    }

    private static Exception executeExpectingFailure(DBManager manager, String sql, TransactionContext transactionContext) {
        try {
            executeUpdate(manager, sql, Collections.emptyList(), transactionContext);
        } catch (StatementExecutionException failure) {
            return failure;
        }
        fail("the statement must fail: " + sql);
        return null;
    }

    private static void createUniqueTable(DBManager manager) throws Exception {
        execute(manager, "CREATE TABLE tblspace1.t (k int primary key, u int)", Collections.emptyList());
        execute(manager, "CREATE UNIQUE INDEX ux ON tblspace1.t(u)", Collections.emptyList());
        executeUpdate(manager, "INSERT INTO tblspace1.t (k,u) values(1,10)", Collections.emptyList());
        executeUpdate(manager, "INSERT INTO tblspace1.t (k,u) values(2,20)", Collections.emptyList());
        executeUpdate(manager, "INSERT INTO tblspace1.t (k,u) values(3,21)", Collections.emptyList());
    }

    private static final List<String> UNIQUE_TABLE_ROWS = Arrays.asList("{k=1, u=10}", "{k=2, u=20}", "{k=3, u=21}");

    @Test
    public void autocommitUpdateFailingOnALaterRecordLeavesNoTrace() throws Exception {
        Exception failure;
        try (DBManager manager = startNewTableSpace()) {
            createUniqueTable(manager);
            // k=1 -> 11 is valid, k=2 -> 21 collides with k=3
            failure = executeExpectingFailure(manager, "UPDATE tblspace1.t set u=u+1 where k<=2", TransactionContext.NO_TRANSACTION);
            assertEquals(UNIQUE_TABLE_ROWS, rows(manager, "t"));
        }
        try (DBManager manager = restart()) {
            assertEquals(UNIQUE_TABLE_ROWS, rows(manager, "t"));
        }
        assertTrue(failure.toString(), failure instanceof UniqueIndexContraintViolationException);
    }

    @Test
    public void autocommitDeleteFailingOnALaterRecordLeavesNoTrace() throws Exception {
        Exception failure;
        List<String> parents = Arrays.asList("{k=1, v=1}", "{k=2, v=2}");
        try (DBManager manager = startNewTableSpace()) {
            execute(manager, "CREATE TABLE tblspace1.p (k int primary key, v int)", Collections.emptyList());
            execute(manager, "CREATE TABLE tblspace1.c (k int primary key, pk int,"
                    + " CONSTRAINT fk1 FOREIGN KEY (pk) REFERENCES p(k))", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO tblspace1.p (k,v) values(1,1)", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO tblspace1.p (k,v) values(2,2)", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO tblspace1.c (k,pk) values(100,2)", Collections.emptyList());

            // k=1 can be deleted, k=2 is referenced by the child table
            failure = executeExpectingFailure(manager, "DELETE FROM tblspace1.p", TransactionContext.NO_TRANSACTION);
            assertEquals(parents, rows(manager, "p"));
            executeUpdate(manager, "UPDATE tblspace1.p set v=1 where k=1", Collections.emptyList());
        }
        try (DBManager manager = restart()) {
            assertEquals(parents, rows(manager, "p"));
        }
        assertTrue(failure.toString(), failure instanceof ForeignKeyViolationException);
    }

    @Test
    public void autocommitUpdateFailingDuringTheScanLeavesNoTrace() throws Exception {
        List<String> initial = Arrays.asList("{k=1, v=1}", "{k=2, v=2}", "{k=3, v=3}");
        try (DBManager manager = startNewTableSpace()) {
            execute(manager, "CREATE TABLE tblspace1.t (k int primary key, v int)", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(1,1)", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(2,2)", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(3,3)", Collections.emptyList());
            // another transaction holds the lock of the last record: the scan times out on it
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "UPDATE tblspace1.t set v=30 where k=3", Collections.emptyList(), new TransactionContext(tx));

            Exception failure = executeExpectingFailure(manager, "UPDATE tblspace1.t set v=v+1", TransactionContext.NO_TRANSACTION);
            assertTrue(failure.toString(), failure.toString().contains("timed out"));

            roolbackTransaction(manager, "tblspace1", tx);
            assertEquals(initial, rows(manager, "t"));
            // the locks of the records validated before the failure have been released
            executeUpdate(manager, "UPDATE tblspace1.t set v=1 where k=1", Collections.emptyList());
            executeUpdate(manager, "UPDATE tblspace1.t set v=2 where k=2", Collections.emptyList());
        }
        try (DBManager manager = restart()) {
            assertEquals(initial, rows(manager, "t"));
        }
    }

    /**
     * A predicate failing with an unexpected exception, not a StatementExecutionException, on the
     * third record it evaluates, after the statement has already collected the first two.
     */
    private static herddb.model.Predicate failingOnTheThirdRecord() {
        AtomicInteger evaluated = new AtomicInteger();
        return new herddb.model.Predicate() {
            @Override
            public boolean evaluate(Record record, StatementEvaluationContext context) {
                if (evaluated.incrementAndGet() == 3) {
                    throw new NullPointerException("simulated unexpected failure");
                }
                return true;
            }
        };
    }

    @Test
    public void unexpectedExceptionDuringTheScanReleasesTheLocks() throws Exception {
        List<String> initial = Arrays.asList("{k=1, v=1}", "{k=2, v=2}", "{k=3, v=3}");
        RecordFunction unchanged = new RecordFunction() {
            @Override
            public byte[] computeNewValue(Record previous, StatementEvaluationContext context, TableContext tableContext) {
                return previous.value.to_array();
            }
        };
        try (DBManager manager = startNewTableSpace()) {
            execute(manager, "CREATE TABLE tblspace1.t (k int primary key, v int)", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(1,1)", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(2,2)", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(3,3)", Collections.emptyList());

            DMLStatement[] statements = {
                new UpdateStatement("tblspace1", "t", null, unchanged, failingOnTheThirdRecord()),
                new DeleteStatement("tblspace1", "t", null, failingOnTheThirdRecord())
            };
            for (DMLStatement statement : statements) {
                try {
                    manager.executeUpdate(statement, StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
                    fail("the statement must fail: " + statement);
                } catch (StatementExecutionException expected) {
                    assertTrue(expected.toString(), expected.toString().contains("simulated unexpected failure"));
                }
                assertEquals(initial, rows(manager, "t"));
                // the locks of the records collected before the failure have been released
                executeUpdate(manager, "UPDATE tblspace1.t set v=1 where k=1", Collections.emptyList());
                executeUpdate(manager, "UPDATE tblspace1.t set v=2 where k=2", Collections.emptyList());
                executeUpdate(manager, "UPDATE tblspace1.t set v=3 where k=3", Collections.emptyList());
            }
        }
        try (DBManager manager = restart()) {
            assertEquals(initial, rows(manager, "t"));
        }
    }

    @Test
    public void failedStatementInsideATransactionLeavesNoTraceAtCommit() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            createUniqueTable(manager);
            long tx = beginTransaction(manager, "tblspace1");
            Exception failure = executeExpectingFailure(manager, "UPDATE tblspace1.t set u=u+1 where k<=2", new TransactionContext(tx));
            assertTrue(failure.toString(), failure instanceof UniqueIndexContraintViolationException);
            // the transaction survives the failed statement and can still be committed
            executeUpdate(manager, "UPDATE tblspace1.t set u=30 where k=3", Collections.emptyList(), new TransactionContext(tx));
            commitTransaction(manager, "tblspace1", tx);
            assertEquals(Arrays.asList("{k=1, u=10}", "{k=2, u=20}", "{k=3, u=30}"), rows(manager, "t"));
        }
        try (DBManager manager = restart()) {
            assertEquals(Arrays.asList("{k=1, u=10}", "{k=2, u=20}", "{k=3, u=30}"), rows(manager, "t"));
        }
    }

    @Test
    public void logFailureInTheMiddleOfAStatementLeavesNoTrace() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            createUniqueTable(manager);
            // the log refuses the second record of the statement
            commitLogManager.failOn = (entry) -> entry.type == LogEntryType.UPDATE && Bytes.from_int(2).equals(entry.key);
            executeExpectingFailure(manager, "UPDATE tblspace1.t set u=u+100", TransactionContext.NO_TRANSACTION);
            commitLogManager.failOn = (entry) -> false;
            assertEquals(UNIQUE_TABLE_ROWS, rows(manager, "t"));
        }
        try (DBManager manager = restart()) {
            assertEquals(UNIQUE_TABLE_ROWS, rows(manager, "t"));
            // the server keeps working on the records of the failed statement
            executeUpdate(manager, "UPDATE tblspace1.t set u=u+100", Collections.emptyList());
            assertEquals(Arrays.asList("{k=1, u=110}", "{k=2, u=120}", "{k=3, u=121}"), rows(manager, "t"));
        }
    }

    @Test
    public void logFailureOnTheCompletionOfAStatementLeavesNoTrace() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            createUniqueTable(manager);
            // every record reaches the log, the end of the statement does not
            commitLogManager.failOn = (entry) -> entry.type == LogEntryType.COMMITTRANSACTION;
            executeExpectingFailure(manager, "DELETE FROM tblspace1.t", TransactionContext.NO_TRANSACTION);
            commitLogManager.failOn = (entry) -> false;
            assertEquals(UNIQUE_TABLE_ROWS, rows(manager, "t"));
        }
        try (DBManager manager = restart()) {
            assertEquals(UNIQUE_TABLE_ROWS, rows(manager, "t"));
        }
    }

    @Test
    public void multiRowStatementsAreReplayed() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            createUniqueTable(manager);
            assertEquals(3, executeUpdate(manager, "UPDATE tblspace1.t set u=u+100", Collections.emptyList()).getUpdateCount());
            assertEquals(2, executeUpdate(manager, "DELETE FROM tblspace1.t where k>=2", Collections.emptyList()).getUpdateCount());
            assertEquals(Arrays.asList("{k=1, u=110}"), rows(manager, "t"));
        }
        try (DBManager manager = restart()) {
            assertEquals(Arrays.asList("{k=1, u=110}"), rows(manager, "t"));
            // the unique index has been rebuilt consistently
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,u) values(2,20)", Collections.emptyList());
            assertNotNull(executeExpectingFailure(manager, "INSERT INTO tblspace1.t (k,u) values(3,110)", TransactionContext.NO_TRANSACTION));
        }
    }

    private List<Short> loggedTypes(Runnable statement) {
        commitLogManager.written.clear();
        statement.run();
        List<Short> types = new ArrayList<>();
        for (LogEntry entry : commitLogManager.written) {
            types.add(entry.type);
        }
        return types;
    }

    @Test
    public void onlyStatementsChangingSeveralRecordsAreEnclosedInATransaction() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            execute(manager, "CREATE TABLE tblspace1.t (k int primary key, v int)", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(1,1)", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(2,2)", Collections.emptyList());

            // by primary key
            assertEquals(Arrays.asList(LogEntryType.UPDATE),
                    loggedTypes(() -> executeUpdate(manager, "UPDATE tblspace1.t set v=10 where k=1", Collections.emptyList())));
            // a scan matching one record
            assertEquals(Arrays.asList(LogEntryType.UPDATE),
                    loggedTypes(() -> executeUpdate(manager, "UPDATE tblspace1.t set v=1 where v=10", Collections.emptyList())));
            // a scan matching no record
            assertEquals(Collections.emptyList(),
                    loggedTypes(() -> executeUpdate(manager, "DELETE FROM tblspace1.t where v=1000", Collections.emptyList())));
            // a scan matching two records
            assertEquals(Arrays.asList(LogEntryType.BEGINTRANSACTION, LogEntryType.UPDATE, LogEntryType.UPDATE, LogEntryType.COMMITTRANSACTION),
                    loggedTypes(() -> executeUpdate(manager, "UPDATE tblspace1.t set v=v+1", Collections.emptyList())));
            // inside a transaction nothing changes
            long tx = beginTransaction(manager, "tblspace1");
            assertEquals(Arrays.asList(LogEntryType.DELETE, LogEntryType.DELETE),
                    loggedTypes(() -> executeUpdate(manager, "DELETE FROM tblspace1.t", Collections.emptyList(), new TransactionContext(tx))));
            commitTransaction(manager, "tblspace1", tx);
            assertEquals(Collections.emptyList(), rows(manager, "t"));
        }
        try (DBManager manager = restart()) {
            assertEquals(Collections.emptyList(), rows(manager, "t"));
        }
    }
}
