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
import static herddb.utils.TestUtils.expectThrows;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import herddb.log.LogEntry;
import herddb.log.LogEntryType;
import herddb.mem.MemoryCommitLogManager;
import herddb.mem.MemoryDataStorageManager;
import herddb.mem.MemoryMetadataStorageManager;
import herddb.model.DMLStatementExecutionResult;
import herddb.model.DataScanner;
import herddb.model.DuplicatePrimaryKeyException;
import herddb.model.ForeignKeyViolationException;
import herddb.model.StatementEvaluationContext;
import herddb.model.TransactionContext;
import herddb.model.UniqueIndexContraintViolationException;
import herddb.model.commands.CreateTableSpaceStatement;
import herddb.model.commands.SQLPlannedOperationStatement;
import herddb.model.planner.DeleteOp;
import herddb.model.planner.InsertOp;
import herddb.model.planner.PlannerOp;
import herddb.model.planner.ReplaceOp;
import herddb.model.planner.UpdateOp;
import herddb.server.ServerConfiguration;
import herddb.utils.DataAccessor;
import herddb.utils.SystemInstrumentation;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import org.junit.After;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

/**
 * A planned INSERT, UPDATE, DELETE or REPLACE that changes several records outside of any
 * transaction takes effect as a whole or not at all: its statements, one or two per record, run in
 * an internal transaction. A single record is still changed by a single entry in the log.
 */
@RunWith(Parameterized.class)
public class MultiRowStatementAtomicityTest {

    private static final String TABLESPACE = "tblspace1";

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> planners() {
        return Arrays.asList(new Object[]{ServerConfiguration.PLANNER_TYPE_CALCITE}, new Object[]{ServerConfiguration.PLANNER_TYPE_JSQLPARSER});
    }

    private final String planner;
    private DBManager manager;
    /**
     * The entries applied by the leader, as "type/transaction": BEGIN, COMMIT, ROLLBACK, INSERT,
     * UPDATE and DELETE.
     */
    private final List<String> appliedEntries = Collections.synchronizedList(new ArrayList<>());

    public MultiRowStatementAtomicityTest(String planner) {
        this.planner = planner;
    }

    @Before
    public void start() throws Exception {
        ServerConfiguration configuration = new ServerConfiguration();
        configuration.set(ServerConfiguration.PROPERTY_PLANNER_TYPE, planner);
        manager = new DBManager("localhost", new MemoryMetadataStorageManager(), new MemoryDataStorageManager(),
                new MemoryCommitLogManager(), null, null, configuration, null);
        manager.start();
        manager.executeStatement(new CreateTableSpaceStatement(TABLESPACE, Collections.singleton("localhost"), "localhost", 1, 0, 0),
                StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
        assertTrue(manager.waitForTablespace(TABLESPACE, 10000));
        execute(manager, "CREATE TABLE tblspace1.t (k int primary key, u int, v int)", Collections.emptyList());
        execute(manager, "CREATE UNIQUE INDEX t_u ON tblspace1.t(u)", Collections.emptyList());
        for (int i = 1; i <= 3; i++) {
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,u,v) values(?,?,?)", Arrays.asList(i, i, i));
        }
        SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener("tableSpaceApplyEntry") {
            @Override
            public void acceptSingle(Object... args) {
                record((LogEntry) args[1]);
            }
        });
        SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener("tableApplyEntry") {
            @Override
            public void acceptSingle(Object... args) {
                record((LogEntry) args[1]);
            }
        });
    }

    private void record(LogEntry entry) {
        String type;
        switch (entry.type) {
            case LogEntryType.BEGINTRANSACTION:
                type = "BEGIN";
                break;
            case LogEntryType.COMMITTRANSACTION:
                type = "COMMIT";
                break;
            case LogEntryType.ROLLBACKTRANSACTION:
                type = "ROLLBACK";
                break;
            case LogEntryType.INSERT:
                type = "INSERT";
                break;
            case LogEntryType.UPDATE:
                type = "UPDATE";
                break;
            case LogEntryType.DELETE:
                type = "DELETE";
                break;
            default:
                return;
        }
        appliedEntries.add(type + "/" + entry.transactionId);
    }

    @After
    public void stop() throws Exception {
        SystemInstrumentation.clear();
        if (manager != null) {
            manager.close();
        }
    }

    private List<String> rows() throws Exception {
        try (DataScanner scan = scan(manager, "SELECT k, u, v FROM tblspace1.t ORDER BY k", Collections.emptyList())) {
            List<String> result = new ArrayList<>();
            for (DataAccessor row : scan.consume()) {
                result.add(row.get("k") + ":" + row.get("u") + ":" + row.get("v"));
            }
            return result;
        }
    }

    private static final List<String> INITIAL_ROWS = Arrays.asList("1:1:1", "2:2:2", "3:3:3");

    /**
     * Skips the test unless the planner turns the statement into the given operation, the one the
     * test is about.
     */
    private void assumePlannedAs(String sql, Class<? extends PlannerOp> type) {
        PlannerOp root;
        try {
            SQLPlannedOperationStatement statement = manager.getPlanner()
                    .translate(TABLESPACE, sql, Collections.emptyList(), false, false, false, -1)
                    .plan.mainStatement.unwrap(SQLPlannedOperationStatement.class);
            root = statement != null ? statement.getRootOp() : null;
        } catch (RuntimeException notSupported) {
            root = null;
        }
        Assume.assumeTrue(planner + " does not plan " + sql + " as " + type.getSimpleName(), type.isInstance(root));
    }

    private void assertNoTransactionLeft() {
        assertTrue(manager.getTableSpaceManager(TABLESPACE).getOpenTransactions().isEmpty());
    }

    /**
     * The changes are enclosed between the BEGIN and the COMMIT of an internal transaction, and the
     * client gets no transaction back.
     */
    private void assertInternalTransaction(String... changes) {
        assertEquals(appliedEntries.toString(), changes.length + 2, appliedEntries.size());
        String begin = appliedEntries.get(0);
        assertTrue(appliedEntries.toString(), begin.startsWith("BEGIN/"));
        String transactionId = begin.substring("BEGIN/".length());
        assertTrue(Long.parseLong(transactionId) > 0);
        for (int i = 0; i < changes.length; i++) {
            assertEquals(changes[i] + "/" + transactionId, appliedEntries.get(i + 1));
        }
        assertEquals("COMMIT/" + transactionId, appliedEntries.get(changes.length + 1));
        assertNoTransactionLeft();
    }

    @Test
    public void multiRowInsertIsOneTransaction() throws Exception {
        String sql = "INSERT INTO tblspace1.t (k,u,v) values (4,4,4),(5,5,5)";
        assumePlannedAs(sql, InsertOp.class);
        DMLStatementExecutionResult result = executeUpdate(manager, sql, Collections.emptyList());
        assertEquals(2, result.getUpdateCount());
        assertEquals(0, result.transactionId);
        assertInternalTransaction("INSERT", "INSERT");
        assertEquals(Arrays.asList("1:1:1", "2:2:2", "3:3:3", "4:4:4", "5:5:5"), rows());
    }

    @Test
    public void singleRowStatementsWriteOneEntry() throws Exception {
        executeUpdate(manager, "INSERT INTO tblspace1.t (k,u,v) values (4,4,4)", Collections.emptyList());
        executeUpdate(manager, "UPDATE tblspace1.t SET v=40 WHERE k=4", Collections.emptyList());
        executeUpdate(manager, "DELETE FROM tblspace1.t WHERE k=4", Collections.emptyList());
        assertEquals(Arrays.asList("INSERT/0", "UPDATE/0", "DELETE/0"), appliedEntries);
        assertNoTransactionLeft();
    }

    @Test
    public void duplicateKeyRollsBackTheRecordsBefore() throws Exception {
        String sql = "INSERT INTO tblspace1.t (k,u,v) values (4,4,4),(1,9,9)";
        assumePlannedAs(sql, InsertOp.class);
        expectThrows(DuplicatePrimaryKeyException.class, () -> executeUpdate(manager, sql, Collections.emptyList()));
        assertEquals(INITIAL_ROWS, rows());
        assertNoTransactionLeft();
        assertTrue(appliedEntries.toString(), appliedEntries.get(appliedEntries.size() - 1).startsWith("ROLLBACK/"));
    }

    @Test
    public void duplicateKeyWithinTheStatement() throws Exception {
        String sql = "INSERT INTO tblspace1.t (k,u,v) values (4,4,4),(4,5,5)";
        assumePlannedAs(sql, InsertOp.class);
        expectThrows(DuplicatePrimaryKeyException.class, () -> executeUpdate(manager, sql, Collections.emptyList()));
        assertEquals(INITIAL_ROWS, rows());
        assertNoTransactionLeft();
    }

    @Test
    public void uniqueIndexViolationRollsBackTheRecordsBefore() throws Exception {
        String sql = "INSERT INTO tblspace1.t (k,u,v) values (4,4,4),(5,1,5)";
        assumePlannedAs(sql, InsertOp.class);
        expectThrows(UniqueIndexContraintViolationException.class, () -> executeUpdate(manager, sql, Collections.emptyList()));
        assertEquals(INITIAL_ROWS, rows());
        assertNoTransactionLeft();
    }

    /**
     * Two records of the same statement with the same value of a unique index: the first one is
     * not in the index yet when the second one is checked, since the transaction has not committed.
     */
    @Test
    public void uniqueIndexViolationWithinTheStatement() throws Exception {
        String sql = "INSERT INTO tblspace1.t (k,u,v) values (4,7,4),(5,7,5)";
        assumePlannedAs(sql, InsertOp.class);
        expectThrows(UniqueIndexContraintViolationException.class, () -> executeUpdate(manager, sql, Collections.emptyList()));
        assertEquals(INITIAL_ROWS, rows());
        assertNoTransactionLeft();
    }

    @Test
    public void foreignKeyViolationRollsBackTheRecordsBefore() throws Exception {
        execute(manager, "CREATE TABLE tblspace1.child (c int primary key, k int,"
                + " CONSTRAINT child_k FOREIGN KEY (k) REFERENCES t(k))", Collections.emptyList());
        String sql = "INSERT INTO tblspace1.child (c,k) values (1,1),(2,99)";
        assumePlannedAs(sql, InsertOp.class);
        expectThrows(ForeignKeyViolationException.class, () -> executeUpdate(manager, sql, Collections.emptyList()));
        try (DataScanner scan = scan(manager, "SELECT * FROM tblspace1.child", Collections.emptyList())) {
            assertEquals(0, scan.consume().size());
        }
        assertNoTransactionLeft();
    }

    @Test
    public void upsertOfTheSameKeyTwice() throws Exception {
        String sql = "UPSERT INTO tblspace1.t (k,u,v) values (4,4,4),(4,5,5)";
        assumePlannedAs(sql, InsertOp.class);
        assertEquals(2, executeUpdate(manager, sql, Collections.emptyList()).getUpdateCount());
        assertEquals(Arrays.asList("1:1:1", "2:2:2", "3:3:3", "4:5:5"), rows());
        assertNoTransactionLeft();
    }

    /**
     * An UPDATE of the primary key deletes the record and inserts it again with the new key, in one
     * internal transaction: the value of the unique index is free again for the new record, since
     * the transaction deleted the old one.
     */
    @Test
    public void updateOfThePrimaryKey() throws Exception {
        String sql = "UPDATE tblspace1.t SET k=10 WHERE k=1";
        assumePlannedAs(sql, ReplaceOp.class);
        // as before: one record deleted and one inserted
        assertEquals(2, executeUpdate(manager, sql, Collections.emptyList()).getUpdateCount());
        assertInternalTransaction("DELETE", "INSERT");
        assertEquals(Arrays.asList("2:2:2", "3:3:3", "10:1:1"), rows());
    }

    @Test
    public void updateOfThePrimaryKeyOfSeveralRecords() throws Exception {
        String sql = "UPDATE tblspace1.t SET k=k+10";
        assumePlannedAs(sql, ReplaceOp.class);
        assertEquals(6, executeUpdate(manager, sql, Collections.emptyList()).getUpdateCount());
        assertEquals(Arrays.asList("11:1:1", "12:2:2", "13:3:3"), rows());
        assertNoTransactionLeft();
    }

    /**
     * A lower key: the INSERT of the new key would come first in the order of the keys, before the
     * DELETE of the record that holds its value of the unique index, so the statements on a table
     * with a unique index keep their order.
     */
    @Test
    public void updateOfThePrimaryKeyToALowerKey() throws Exception {
        String sql = "UPDATE tblspace1.t SET k=0 WHERE k=1";
        assumePlannedAs(sql, ReplaceOp.class);
        assertEquals(2, executeUpdate(manager, sql, Collections.emptyList()).getUpdateCount());
        assertInternalTransaction("DELETE", "INSERT");
        assertEquals(Arrays.asList("0:1:1", "2:2:2", "3:3:3"), rows());
    }

    @Test
    public void updateOfThePrimaryKeyOfSeveralRecordsToLowerKeys() throws Exception {
        // no new key is the old key of another record, whatever the order in which they are found
        String sql = "UPDATE tblspace1.t SET k=k-10";
        assumePlannedAs(sql, ReplaceOp.class);
        executeUpdate(manager, "UPDATE tblspace1.t SET k=k+10", Collections.emptyList());
        assertEquals(6, executeUpdate(manager, sql, Collections.emptyList()).getUpdateCount());
        assertEquals(INITIAL_ROWS, rows());
        assertNoTransactionLeft();
    }

    /**
     * The first record of the statement gives up a value of the unique index that the second one
     * takes: they run in the order of the statement, not in the order of their keys.
     */
    @Test
    public void upsertGivingAValueToTheNextRecord() throws Exception {
        String sql = "UPSERT INTO tblspace1.t (k,u,v) values (2,5,5),(1,2,1)";
        assumePlannedAs(sql, InsertOp.class);
        assertEquals(2, executeUpdate(manager, sql, Collections.emptyList()).getUpdateCount());
        assertEquals(Arrays.asList("1:2:1", "2:5:5", "3:3:3"), rows());
        assertNoTransactionLeft();
    }

    /**
     * The new key of the second record is the key of a record that is not changed: the first record
     * keeps its old key.
     */
    @Test
    public void updateOfThePrimaryKeyRollsBackTheRecordsBefore() throws Exception {
        executeUpdate(manager, "INSERT INTO tblspace1.t (k,u,v) values (12,12,12)", Collections.emptyList());
        String sql = "UPDATE tblspace1.t SET k=k+10 WHERE k<=2";
        assumePlannedAs(sql, ReplaceOp.class);
        expectThrows(DuplicatePrimaryKeyException.class, () -> executeUpdate(manager, sql, Collections.emptyList()));
        assertEquals(Arrays.asList("1:1:1", "2:2:2", "3:3:3", "12:12:12"), rows());
        assertNoTransactionLeft();
    }

    @Test
    public void multiRowUpdateRollsBackTheRecordsBefore() throws Exception {
        String sql = "UPDATE tblspace1.t SET u=u+1 WHERE k IN (SELECT k FROM tblspace1.t WHERE v<=2)";
        assumePlannedAs(sql, UpdateOp.class);
        executeUpdate(manager, "UPDATE tblspace1.t SET u=4 WHERE k=3", Collections.emptyList());
        executeUpdate(manager, "UPDATE tblspace1.t SET u=3 WHERE k=2", Collections.emptyList());
        // now 1:1, 2:3, 3:4: record 1 can take 2, record 2 cannot take 4, whichever comes first
        expectThrows(UniqueIndexContraintViolationException.class, () -> executeUpdate(manager, sql, Collections.emptyList()));
        assertEquals(Arrays.asList("1:1:1", "2:3:2", "3:4:3"), rows());
        assertNoTransactionLeft();
    }

    @Test
    public void multiRowUpdate() throws Exception {
        String sql = "UPDATE tblspace1.t SET v=v+10 WHERE k IN (SELECT k FROM tblspace1.t WHERE v<=2)";
        assumePlannedAs(sql, UpdateOp.class);
        assertEquals(2, executeUpdate(manager, sql, Collections.emptyList()).getUpdateCount());
        assertInternalTransaction("UPDATE", "UPDATE");
        assertEquals(Arrays.asList("1:1:11", "2:2:12", "3:3:3"), rows());
    }

    @Test
    public void multiRowDelete() throws Exception {
        String sql = "DELETE FROM tblspace1.t WHERE k IN (SELECT k FROM tblspace1.t WHERE v<=2)";
        assumePlannedAs(sql, DeleteOp.class);
        assertEquals(2, executeUpdate(manager, sql, Collections.emptyList()).getUpdateCount());
        assertInternalTransaction("DELETE", "DELETE");
        assertEquals(Arrays.asList("3:3:3"), rows());
    }

    @Test
    public void multiRowDeleteRollsBackTheRecordsBefore() throws Exception {
        execute(manager, "CREATE TABLE tblspace1.child (c int primary key, k int,"
                + " CONSTRAINT child_k FOREIGN KEY (k) REFERENCES t(k))", Collections.emptyList());
        executeUpdate(manager, "INSERT INTO tblspace1.child (c,k) values (1,2)", Collections.emptyList());
        String sql = "DELETE FROM tblspace1.t WHERE k IN (SELECT k FROM tblspace1.t WHERE v<=2)";
        assumePlannedAs(sql, DeleteOp.class);
        // record 2 is referenced by the child table
        expectThrows(ForeignKeyViolationException.class, () -> executeUpdate(manager, sql, Collections.emptyList()));
        assertEquals(INITIAL_ROWS, rows());
        assertNoTransactionLeft();
    }

    @Test
    public void insertFromSelect() throws Exception {
        execute(manager, "CREATE TABLE tblspace1.copy (k int primary key, u int, v int)", Collections.emptyList());
        String sql = "INSERT INTO tblspace1.copy (k,u,v) SELECT k,u,v FROM tblspace1.t";
        assumePlannedAs(sql, InsertOp.class);
        assertEquals(3, executeUpdate(manager, sql, Collections.emptyList()).getUpdateCount());
        assertInternalTransaction("INSERT", "INSERT", "INSERT");
    }

    /**
     * Inside a transaction of the client the statements join it: no internal transaction.
     */
    @Test
    public void multiRowInsertInsideATransaction() throws Exception {
        String sql = "INSERT INTO tblspace1.t (k,u,v) values (4,4,4),(5,5,5)";
        assumePlannedAs(sql, InsertOp.class);
        long tx = beginTransaction(manager, TABLESPACE);
        DMLStatementExecutionResult result = executeUpdate(manager, sql, Collections.emptyList(), new TransactionContext(tx));
        assertEquals(2, result.getUpdateCount());
        assertEquals(tx, result.transactionId);
        assertEquals(Arrays.asList("BEGIN/" + tx, "INSERT/" + tx, "INSERT/" + tx), appliedEntries);
        // a failure leaves the transaction to its client
        expectThrows(DuplicatePrimaryKeyException.class, () -> executeUpdate(manager,
                "INSERT INTO tblspace1.t (k,u,v) values (6,6,6),(1,9,9)", Collections.emptyList(), new TransactionContext(tx)));
        assertEquals(1, manager.getTableSpaceManager(TABLESPACE).getOpenTransactions().size());
        roolbackTransaction(manager, TABLESPACE, tx);
        assertEquals(INITIAL_ROWS, rows());
    }

    /**
     * With an implicit transaction the first statement starts the transaction, which is left to the
     * client.
     */
    @Test
    public void multiRowInsertStartingATransaction() throws Exception {
        String sql = "INSERT INTO tblspace1.t (k,u,v) values (4,4,4),(5,5,5)";
        assumePlannedAs(sql, InsertOp.class);
        DMLStatementExecutionResult result = executeUpdate(manager, sql, Collections.emptyList(),
                TransactionContext.AUTOTRANSACTION_TRANSACTION);
        assertTrue(result.transactionId > 0);
        assertEquals(1, manager.getTableSpaceManager(TABLESPACE).getOpenTransactions().size());
        roolbackTransaction(manager, TABLESPACE, result.transactionId);
        assertEquals(INITIAL_ROWS, rows());
    }
}
