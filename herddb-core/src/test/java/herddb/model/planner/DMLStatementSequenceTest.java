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

package herddb.model.planner;

import static herddb.core.TestUtils.beginTransaction;
import static herddb.core.TestUtils.closeWithin;
import static herddb.core.TestUtils.commitTransaction;
import static herddb.core.TestUtils.execute;
import static herddb.core.TestUtils.executeUpdate;
import static herddb.core.TestUtils.roolbackTransaction;
import static herddb.core.TestUtils.scan;
import static herddb.utils.TestUtils.expectThrows;
import static herddb.utils.TestUtils.getExceptionIfPresentInChain;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import herddb.codec.RecordSerializer;
import herddb.core.DBManager;
import herddb.core.TableSpaceManager;
import herddb.log.LogEntry;
import herddb.log.LogEntryType;
import herddb.mem.MemoryCommitLogManager;
import herddb.mem.MemoryDataStorageManager;
import herddb.mem.MemoryMetadataStorageManager;
import herddb.model.ConstValueRecordFunction;
import herddb.model.DMLStatement;
import herddb.model.DMLStatementExecutionResult;
import herddb.model.DataScanner;
import herddb.model.DuplicatePrimaryKeyException;
import herddb.model.ForeignKeyViolationException;
import herddb.model.OutcomeUnknownException;
import herddb.model.Record;
import herddb.model.RecordFunction;
import herddb.model.StatementEvaluationContext;
import herddb.model.StatementExecutionException;
import herddb.model.Table;
import herddb.model.TableContext;
import herddb.model.TransactionContext;
import herddb.model.commands.CreateTableSpaceStatement;
import herddb.model.commands.DeleteStatement;
import herddb.model.commands.InsertStatement;
import herddb.model.commands.UpdateStatement;
import herddb.model.predicates.RawKeyEquals;
import herddb.server.ServerConfiguration;
import herddb.utils.Bytes;
import herddb.utils.DataAccessor;
import herddb.utils.SystemInstrumentation;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntFunction;
import org.junit.After;
import org.junit.Test;

/**
 * The statements into which a planned statement splits, run by {@link DMLStatementSequence}: the
 * order in which an internal transaction locks the records, the depth of the stack, and unexpected
 * failures while running them.
 */
public class DMLStatementSequenceTest {

    private static final String TABLESPACE = "tblspace1";
    private static final int ROWS = 8;
    private static final int ROUNDS = 20;

    private DBManager manager;

    @After
    public void stop() throws Exception {
        SystemInstrumentation.clear();
        if (manager != null) {
            // bounded: a statement that never completed keeps the tablespace locked
            closeWithin(manager, 30);
        }
    }

    private DBManager start(ServerConfiguration configuration) throws Exception {
        manager = new DBManager("localhost", new MemoryMetadataStorageManager(), new MemoryDataStorageManager(),
                new MemoryCommitLogManager(), null, null, configuration, null);
        manager.start();
        manager.executeStatement(new CreateTableSpaceStatement(TABLESPACE, Collections.singleton("localhost"), "localhost", 1, 0, 0),
                StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
        assertTrue(manager.waitForTablespace(TABLESPACE, 10000));
        execute(manager, "CREATE TABLE tblspace1.t (k int primary key, u int, v int)", Collections.emptyList());
        return manager;
    }

    /**
     * A lock timeout short enough to tell a deadlock quickly.
     */
    private DBManager startWithShortLockTimeout() throws Exception {
        ServerConfiguration configuration = new ServerConfiguration();
        configuration.set(ServerConfiguration.PROPERTY_WRITELOCK_TIMEOUT, 2);
        return start(configuration);
    }

    private TableSpaceManager tableSpaceManager() {
        return manager.getTableSpaceManager(TABLESPACE);
    }

    private Table table() {
        return tableSpaceManager().getTableManager("t").getTable();
    }

    private Bytes key(int k) {
        return Bytes.from_array(RecordSerializer.serializePrimaryKeyRaw(Collections.singletonMap("k", k), table(), new String[]{"k"}));
    }

    private UpdateStatement incrementV(int k) {
        Table table = table();
        RecordFunction increment = new RecordFunction() {
            @Override
            public byte[] computeNewValue(Record previous, StatementEvaluationContext context, TableContext tableContext) {
                Map<String, Object> values = new HashMap<>(previous.toBean(table));
                values.put("v", (Integer) values.get("v") + 1);
                return RecordSerializer.serializeValueRaw(values, table, -1);
            }
        };
        return new UpdateStatement(TABLESPACE, "t", new ConstValueRecordFunction(key(k)), increment, null);
    }

    private DeleteStatement delete(int k) {
        // as built by DeleteOp
        return new DeleteStatement(TABLESPACE, "t", null, new RawKeyEquals(key(k)));
    }

    private InsertStatement insert(int k, int v) {
        Map<String, Object> values = new HashMap<>();
        values.put("k", k);
        values.put("u", k);
        values.put("v", v);
        return new InsertStatement(TABLESPACE, "t", new Record(key(k), Bytes.from_array(RecordSerializer.serializeValueRaw(values, table(), -1))));
    }

    private DMLStatementExecutionResult run(List<DMLStatement> statements, TransactionContext transactionContext, boolean returnValues) throws Exception {
        return (DMLStatementExecutionResult) DMLStatementSequence.execute(tableSpaceManager(), statements, transactionContext,
                StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), returnValues).get(2, TimeUnit.MINUTES);
    }

    private static List<DMLStatement> statements(IntFunction<DMLStatement> statement, boolean ascending) {
        List<DMLStatement> result = new ArrayList<>();
        for (int i = 1; i <= ROWS; i++) {
            result.add(statement.apply(ascending ? i : ROWS + 1 - i));
        }
        return result;
    }

    private void insertRows() throws Exception {
        for (int k = 1; k <= ROWS; k++) {
            executeUpdate(manager, "UPSERT INTO tblspace1.t (k,u,v) values (?,?,0)", Arrays.asList(k, k));
        }
    }

    private List<String> rows(String table) throws Exception {
        try (DataScanner scan = scan(manager, "SELECT * FROM tblspace1." + table + " ORDER BY k", Collections.emptyList())) {
            List<String> result = new ArrayList<>();
            for (DataAccessor row : scan.consume()) {
                List<String> values = new ArrayList<>();
                for (String column : row.getFieldNames()) {
                    values.add(String.valueOf(row.get(column)));
                }
                result.add(String.join(":", values));
            }
            return result;
        }
    }

    private interface Round {

        void run(boolean ascending) throws Exception;
    }

    /**
     * Runs two statements concurrently, one changing the records in ascending order of their primary
     * key and the other in descending order, and returns how many of them failed.
     */
    private static int runReversed(Round before, Round statement) throws Exception {
        AtomicInteger failures = new AtomicInteger();
        for (int round = 0; round < ROUNDS; round++) {
            before.run(true);
            CountDownLatch start = new CountDownLatch(1);
            List<Thread> threads = new ArrayList<>();
            for (boolean ascending : new boolean[]{true, false}) {
                Thread thread = new Thread(() -> {
                    try {
                        start.await();
                        statement.run(ascending);
                    } catch (Throwable error) {
                        error.printStackTrace();
                        failures.incrementAndGet();
                    }
                });
                thread.start();
                threads.add(thread);
            }
            start.countDown();
            for (Thread thread : threads) {
                thread.join();
            }
        }
        return failures.get();
    }

    /**
     * On a table without unique indexes, see {@link #uniqueIndexKeepsTheOrder} for the others.
     */
    @Test
    public void reversedMultiRowUpsertsDoNotDeadlock() throws Exception {
        startWithShortLockTimeout();
        String ascending = "UPSERT INTO tblspace1.t (k,u,v) values (1,1,1),(2,2,1),(3,3,1),(4,4,1),(5,5,1),(6,6,1),(7,7,1),(8,8,1)";
        String descending = "UPSERT INTO tblspace1.t (k,u,v) values (8,8,2),(7,7,2),(6,6,2),(5,5,2),(4,4,2),(3,3,2),(2,2,2),(1,1,2)";
        int failures = runReversed((ignored) -> {
        }, (order) -> assertEquals(ROWS, executeUpdate(manager, order ? ascending : descending, Collections.emptyList()).getUpdateCount()));
        assertEquals("lock timeouts", 0, failures);
    }

    @Test
    public void reversedMultiRowUpdatesDoNotDeadlock() throws Exception {
        startWithShortLockTimeout();
        insertRows();
        int failures = runReversed((ignored) -> {
        }, (order) -> assertEquals(ROWS, run(statements(this::incrementV, order), TransactionContext.NO_TRANSACTION, false).getUpdateCount()));
        assertEquals("lock timeouts", 0, failures);
        for (String row : rows("t")) {
            assertTrue(row, row.endsWith(":" + (2 * ROUNDS)));
        }
    }

    @Test
    public void reversedMultiRowDeletesDoNotDeadlock() throws Exception {
        startWithShortLockTimeout();
        int failures = runReversed((ignored) -> insertRows(),
                (order) -> run(statements(this::delete, order), TransactionContext.NO_TRANSACTION, false));
        assertEquals("lock timeouts", 0, failures);
        assertEquals(Collections.emptyList(), rows("t"));
    }

    @Test
    public void statementsOnTheSameRecordKeepTheirOrder() throws Exception {
        start(new ServerConfiguration());
        DMLStatementExecutionResult result = executeUpdate(manager,
                "UPSERT INTO tblspace1.t (k,u,v) values (2,20,1),(1,10,1),(2,21,2),(1,11,2)", Collections.emptyList());
        assertEquals(4, result.getUpdateCount());
        assertEquals(TransactionContext.NOTRANSACTION_ID, result.transactionId);
        assertEquals(Arrays.asList("1:11:2", "2:21:2"), rows("t"));

        // a DELETE and an INSERT of the same key, then an INSERT of a key sorted before it
        List<DMLStatement> statements = Arrays.asList(delete(2), insert(2, 5), insert(0, 5));
        assertEquals(3, run(statements, TransactionContext.NO_TRANSACTION, false).getUpdateCount());
        assertEquals(Arrays.asList("0:0:5", "1:11:2", "2:2:5"), rows("t"));

        // an UPDATE of the primary key: a DELETE and an INSERT for each record
        executeUpdate(manager, "UPDATE tblspace1.t SET k=k+10", Collections.emptyList());
        assertEquals(Arrays.asList("10:0:5", "11:11:2", "12:2:5"), rows("t"));
        // in the order of the keys, the INSERT of a new key comes before the DELETE of the key below
        // it: on a table without unique indexes nothing else depends on the order
        // (no new key is the old key of another record, whatever the order in which they are found)
        assertEquals(6, executeUpdate(manager, "UPDATE tblspace1.t SET k=k-5", Collections.emptyList()).getUpdateCount());
        assertEquals(Arrays.asList("5:0:5", "6:11:2", "7:2:5"), rows("t"));
        assertEquals(2, executeUpdate(manager, "UPDATE tblspace1.t SET k=1 WHERE k=7", Collections.emptyList()).getUpdateCount());
        assertEquals(Arrays.asList("1:2:5", "5:0:5", "6:11:2"), rows("t"));
    }

    /**
     * Records the primary keys of the records inserted in a table, in the order in which the
     * statements run.
     */
    private List<Bytes> recordInsertedKeys(String tableName) {
        List<Bytes> keys = Collections.synchronizedList(new ArrayList<>());
        SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener("tableApplyEntry") {
            @Override
            public void acceptSingle(Object... args) {
                LogEntry entry = (LogEntry) args[1];
                if (entry.type == LogEntryType.INSERT && entry.tableName.equals(tableName)) {
                    keys.add(entry.key);
                }
            }
        });
        return keys;
    }

    @Test
    public void tablesWithoutUniqueIndexesAreSorted() throws Exception {
        start(new ServerConfiguration());
        List<Bytes> inserted = recordInsertedKeys("t");
        executeUpdate(manager, "INSERT INTO tblspace1.t (k,u,v) values (3,3,0),(1,1,0),(2,2,0)", Collections.emptyList());
        assertEquals(Arrays.asList(key(1), key(2), key(3)), inserted);
    }

    /**
     * The checks of a unique index look at the other records holding a value, so the statements on
     * a table with a unique index keep their order: in the order of the keys, the INSERT of the new
     * key of an UPDATE of the primary key would come before the DELETE of the record holding its
     * values, and a record could take a value before another one gives it up.
     */
    @Test
    public void uniqueIndexKeepsTheOrder() throws Exception {
        start(new ServerConfiguration());
        execute(manager, "CREATE UNIQUE INDEX t_u ON tblspace1.t(u)", Collections.emptyList());
        List<Bytes> inserted = recordInsertedKeys("t");
        executeUpdate(manager, "INSERT INTO tblspace1.t (k,u,v) values (13,3,0),(11,1,0),(12,2,0)", Collections.emptyList());
        assertEquals(Arrays.asList(key(13), key(11), key(12)), inserted);

        assertEquals(2, executeUpdate(manager, "UPDATE tblspace1.t SET k=5 WHERE k=11", Collections.emptyList()).getUpdateCount());
        assertEquals(Arrays.asList("5:1:0", "12:2:0", "13:3:0"), rows("t"));
        // (no new key is the old key of another record, whatever the order in which they are found)
        assertEquals(6, executeUpdate(manager, "UPDATE tblspace1.t SET k=k-4", Collections.emptyList()).getUpdateCount());
        assertEquals(Arrays.asList("1:1:0", "8:2:0", "9:3:0"), rows("t"));
        // the first record gives up the value that the second one takes
        assertEquals(2, executeUpdate(manager, "UPSERT INTO tblspace1.t (k,u,v) values (8,20,1),(1,2,1)", Collections.emptyList()).getUpdateCount());
        assertEquals(Arrays.asList("1:2:1", "8:20:1", "9:3:0"), rows("t"));
    }

    /**
     * A chain of foreign keys leading from a table back to itself: the actions of the foreign keys
     * can change other records of the same table, so the statements keep their order.
     */
    @Test
    public void foreignKeyCycleKeepsTheOrder() throws Exception {
        start(new ServerConfiguration());
        execute(manager, "CREATE TABLE tblspace1.a (k int primary key, p int)", Collections.emptyList());
        execute(manager, "CREATE TABLE tblspace1.b (k int primary key, p int)", Collections.emptyList());
        execute(manager, "ALTER TABLE tblspace1.a ADD CONSTRAINT a_b FOREIGN KEY (p) REFERENCES b(k) ON DELETE CASCADE", Collections.emptyList());
        execute(manager, "ALTER TABLE tblspace1.b ADD CONSTRAINT b_a FOREIGN KEY (p) REFERENCES a(k) ON DELETE CASCADE", Collections.emptyList());
        List<Bytes> insertedInA = recordInsertedKeys("a");
        executeUpdate(manager, "INSERT INTO tblspace1.a (k,p) values (3,null),(1,null),(2,null)", Collections.emptyList());
        Table a = tableSpaceManager().getTableManager("a").getTable();
        List<Bytes> expected = new ArrayList<>();
        for (int k : new int[]{3, 1, 2}) {
            expected.add(Bytes.from_array(RecordSerializer.serializePrimaryKeyRaw(Collections.singletonMap("k", k), a, new String[]{"k"})));
        }
        assertEquals(expected, insertedInA);
        // the table referencing a cycle, outside of it, is sorted
        execute(manager, "CREATE TABLE tblspace1.c (k int primary key, p int)", Collections.emptyList());
        execute(manager, "ALTER TABLE tblspace1.c ADD CONSTRAINT c_a FOREIGN KEY (p) REFERENCES a(k) ON DELETE CASCADE", Collections.emptyList());
        List<Bytes> insertedInC = recordInsertedKeys("c");
        executeUpdate(manager, "INSERT INTO tblspace1.c (k,p) values (3,3),(1,1),(2,2)", Collections.emptyList());
        Table c = tableSpaceManager().getTableManager("c").getTable();
        expected.clear();
        for (int k = 1; k <= 3; k++) {
            expected.add(Bytes.from_array(RecordSerializer.serializePrimaryKeyRaw(Collections.singletonMap("k", k), c, new String[]{"k"})));
        }
        assertEquals(expected, insertedInC);
    }

    private DeleteStatement delete(String tableName, int k) {
        Table table = tableSpaceManager().getTableManager(tableName).getTable();
        return new DeleteStatement(TABLESPACE, tableName, null,
                new RawKeyEquals(Bytes.from_array(RecordSerializer.serializePrimaryKeyRaw(Collections.singletonMap("k", k), table, new String[]{"k"}))));
    }

    /**
     * A child record referencing two records of the table, one through a foreign key ON DELETE
     * CASCADE and the other through one with no action: deleting the second record first fails,
     * deleting the first one first deletes the child and then the second record can go. The
     * statements keep their order, as in a transaction of the client.
     */
    @Test
    public void foreignKeyWithAnActionKeepsTheOrder() throws Exception {
        start(new ServerConfiguration());
        execute(manager, "CREATE TABLE tblspace1.c (k int primary key, a int, b int)", Collections.emptyList());
        execute(manager, "ALTER TABLE tblspace1.c ADD CONSTRAINT c_a FOREIGN KEY (a) REFERENCES t(k) ON DELETE CASCADE", Collections.emptyList());
        execute(manager, "ALTER TABLE tblspace1.c ADD CONSTRAINT c_b FOREIGN KEY (b) REFERENCES t(k)", Collections.emptyList());
        executeUpdate(manager, "INSERT INTO tblspace1.t (k,u,v) values (1,1,1)", Collections.emptyList());
        executeUpdate(manager, "INSERT INTO tblspace1.t (k,u,v) values (2,2,2)", Collections.emptyList());
        executeUpdate(manager, "INSERT INTO tblspace1.c (k,a,b) values (1,1,2)", Collections.emptyList());

        // in a transaction of the client
        long tx = beginTransaction(manager, TABLESPACE);
        ExecutionException inTransaction = expectThrows(ExecutionException.class,
                () -> run(Arrays.asList(delete("t", 2), delete("t", 1)), new TransactionContext(tx), false));
        assertTrue(String.valueOf(inTransaction.getCause()),
                getExceptionIfPresentInChain(inTransaction, ForeignKeyViolationException.class) != null);
        roolbackTransaction(manager, TABLESPACE, tx);
        // in an internal transaction: the same outcome
        ExecutionException internal = expectThrows(ExecutionException.class,
                () -> run(Arrays.asList(delete("t", 2), delete("t", 1)), TransactionContext.NO_TRANSACTION, false));
        assertTrue(String.valueOf(internal.getCause()), getExceptionIfPresentInChain(internal, ForeignKeyViolationException.class) != null);
        assertEquals(Arrays.asList("1:1:1", "2:2:2"), rows("t"));
        assertEquals(Arrays.asList("1:1:2"), rows("c"));

        assertEquals(2, run(Arrays.asList(delete("t", 1), delete("t", 2)), TransactionContext.NO_TRANSACTION, false).getUpdateCount());
        assertEquals(Collections.emptyList(), rows("t"));
        assertEquals(Collections.emptyList(), rows("c"));
    }

    /**
     * A table c1 referencing the table ON DELETE CASCADE, and a table c2 referencing both c1, with no
     * action, and the table, ON DELETE CASCADE: deleting the record of the table referenced by c2
     * first deletes the record of c2, and then the record of c1 can be deleted by the cascade of the
     * other DELETE; in the other order the record of c2 prevents it.
     */
    @Test
    public void foreignKeysWithActionsThroughAnotherTableKeepTheOrder() throws Exception {
        start(new ServerConfiguration());
        execute(manager, "CREATE TABLE tblspace1.c1 (k int primary key, p int)", Collections.emptyList());
        execute(manager, "CREATE TABLE tblspace1.c2 (k int primary key, c int, p int)", Collections.emptyList());
        execute(manager, "ALTER TABLE tblspace1.c1 ADD CONSTRAINT c1_t FOREIGN KEY (p) REFERENCES t(k) ON DELETE CASCADE", Collections.emptyList());
        execute(manager, "ALTER TABLE tblspace1.c2 ADD CONSTRAINT c2_c1 FOREIGN KEY (c) REFERENCES c1(k)", Collections.emptyList());
        execute(manager, "ALTER TABLE tblspace1.c2 ADD CONSTRAINT c2_t FOREIGN KEY (p) REFERENCES t(k) ON DELETE CASCADE", Collections.emptyList());
        executeUpdate(manager, "INSERT INTO tblspace1.t (k,u,v) values (1,1,1)", Collections.emptyList());
        executeUpdate(manager, "INSERT INTO tblspace1.t (k,u,v) values (2,2,2)", Collections.emptyList());
        executeUpdate(manager, "INSERT INTO tblspace1.c1 (k,p) values (1,1)", Collections.emptyList());
        executeUpdate(manager, "INSERT INTO tblspace1.c2 (k,c,p) values (1,1,2)", Collections.emptyList());

        // in the order of the keys the DELETE of 1 would come first and fail
        assertEquals(2, run(Arrays.asList(delete("t", 2), delete("t", 1)), TransactionContext.NO_TRANSACTION, false).getUpdateCount());
        assertEquals(Collections.emptyList(), rows("t"));
        assertEquals(Collections.emptyList(), rows("c1"));
        assertEquals(Collections.emptyList(), rows("c2"));
    }

    /**
     * Runs a multi-row INSERT whose internal transaction fails unexpectedly at an instrumentation
     * point, and checks that the statement completes with that failure.
     */
    private Throwable assertUnexpectedFailureCompletesTheStatement(String instrumentationPoint, int failAt, Throwable failure) throws Exception {
        AtomicInteger reached = new AtomicInteger();
        SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener(instrumentationPoint) {
            @Override
            public void acceptSingle(Object... args) throws Exception {
                if (reached.incrementAndGet() == failAt) {
                    if (failure instanceof Error) {
                        throw (Error) failure;
                    }
                    throw (Exception) failure;
                }
            }
        });
        Throwable error = null;
        try {
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,u,v) values (1,1,1),(2,2,2),(3,3,3)", Collections.emptyList());
        } catch (Throwable expected) {
            error = expected;
        }
        assertTrue("the statement did not fail", error != null);
        boolean found = false;
        for (Throwable t = error; t != null && !found; t = t.getCause()) {
            found = t == failure;
        }
        assertTrue("unexpected error " + error, found);
        SystemInstrumentation.clear();
        return error;
    }

    /**
     * Counts the ROLLBACKs of internal transactions that complete from now on, until the
     * instrumentation is cleared.
     */
    private static AtomicInteger countRollbacks() {
        AtomicInteger rollbacks = new AtomicInteger();
        SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener(
                DMLStatementSequence.ROLLBACK_INSTRUMENTATION_POINT) {
            @Override
            public void acceptSingle(Object... args) {
                rollbacks.incrementAndGet();
            }
        });
        return rollbacks;
    }

    /**
     * After an unexpected failure the internal transaction has been rolled back, and the
     * tablespace read lock of the statement released.
     */
    private void assertRolledBackAndUnlocked() throws Exception {
        assertTrue(tableSpaceManager().getOpenTransactions().isEmpty());
        assertEquals(Collections.emptyList(), rows("t"));
        // takes the tablespace write lock
        execute(manager, "CREATE TABLE tblspace1.t2 (k int primary key)", Collections.emptyList());
        manager.checkpoint();
        assertEquals(3, executeUpdate(manager, "INSERT INTO tblspace1.t (k,u,v) values (1,1,1),(2,2,2),(3,3,3)",
                Collections.emptyList()).getUpdateCount());
        assertFalse(manager.isFatal());
    }

    @Test(timeout = 60000)
    public void unexpectedFailureBetweenTwoStatements() throws Exception {
        start(new ServerConfiguration());
        assertUnexpectedFailureCompletesTheStatement(DMLStatementSequence.BEFORE_STATEMENT_INSTRUMENTATION_POINT, 2,
                new IllegalStateException("unexpected failure"));
        assertRolledBackAndUnlocked();
    }

    @Test(timeout = 60000)
    public void unexpectedFailureAfterTheBegin() throws Exception {
        start(new ServerConfiguration());
        assertUnexpectedFailureCompletesTheStatement(DMLStatementSequence.BEGIN_INSTRUMENTATION_POINT, 1,
                new IllegalStateException("unexpected failure"));
        assertRolledBackAndUnlocked();
    }

    @Test(timeout = 60000)
    public void fatalErrorStopsTheNode() throws Exception {
        start(new ServerConfiguration());
        OutOfMemoryError fatal = new OutOfMemoryError("injected");
        assertUnexpectedFailureCompletesTheStatement(DMLStatementSequence.BEFORE_STATEMENT_INSTRUMENTATION_POINT, 2, fatal);
        assertTrue(manager.isFatal());
        assertTrue(manager.getFatalError() == fatal || manager.getFatalError().getCause() == fatal);
    }

    /**
     * The tablespace read lock of the statement has been released, and the node is still running.
     */
    private void assertUnlocked() throws Exception {
        // takes the tablespace write lock
        execute(manager, "CREATE TABLE tblspace1.t3 (k int primary key)", Collections.emptyList());
        manager.checkpoint();
        assertFalse(manager.isFatal());
    }

    /**
     * Once committed the statement has taken effect: nothing is rolled back, and the failure is
     * reported as an outcome unknown, so that the client does not run the statement again.
     */
    @Test(timeout = 60000)
    public void unexpectedFailureAfterTheCommit() throws Exception {
        start(new ServerConfiguration());
        AtomicInteger rollbacks = countRollbacks();
        Throwable error = assertUnexpectedFailureCompletesTheStatement(DMLStatementSequence.COMMIT_INSTRUMENTATION_POINT, 1,
                new IllegalStateException("unexpected failure"));
        assertEquals(0, rollbacks.get());
        assertTrue("unexpected error " + error, getExceptionIfPresentInChain(error, OutcomeUnknownException.class) != null);
        assertFalse(tableSpaceManager().isFailed());
        assertTrue(tableSpaceManager().getOpenTransactions().isEmpty());
        assertEquals(Arrays.asList("1:1:1", "2:2:2", "3:3:3"), rows("t"));
        assertUnlocked();
    }

    @Test(timeout = 60000)
    public void fatalErrorAfterTheCommitStopsTheNode() throws Exception {
        start(new ServerConfiguration());
        OutOfMemoryError fatal = new OutOfMemoryError("injected");
        assertUnexpectedFailureCompletesTheStatement(DMLStatementSequence.COMMIT_INSTRUMENTATION_POINT, 1, fatal);
        assertTrue(manager.isFatal());
        assertTrue(manager.getFatalError() == fatal || manager.getFatalError().getCause() == fatal);
    }

    /**
     * A failure after the ROLLBACK of a statement that failed: the statement still fails with its
     * own error.
     */
    @Test(timeout = 60000)
    public void unexpectedFailureAfterTheRollback() throws Exception {
        start(new ServerConfiguration());
        executeUpdate(manager, "INSERT INTO tblspace1.t (k,u,v) values (1,1,1)", Collections.emptyList());
        IllegalStateException failure = new IllegalStateException("unexpected failure");
        SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener(
                DMLStatementSequence.ROLLBACK_INSTRUMENTATION_POINT) {
            @Override
            public void acceptSingle(Object... args) {
                throw failure;
            }
        });
        // the second record has the key of an existing one
        StatementExecutionException error = expectThrows(StatementExecutionException.class,
                () -> executeUpdate(manager, "INSERT INTO tblspace1.t (k,u,v) values (2,2,2),(1,1,1)", Collections.emptyList()));
        SystemInstrumentation.clear();
        DuplicatePrimaryKeyException duplicate = getExceptionIfPresentInChain(error, DuplicatePrimaryKeyException.class);
        assertTrue("unexpected error " + error, duplicate != null);
        assertTrue(Arrays.asList(duplicate.getSuppressed()).contains(failure));
        assertTrue(tableSpaceManager().getOpenTransactions().isEmpty());
        assertEquals(Arrays.asList("1:1:1"), rows("t"));
        assertUnlocked();
    }

    /**
     * A failure after a BEGIN that failed: there is no transaction to roll back.
     */
    @Test(timeout = 60000)
    public void unexpectedFailureAfterAFailedBegin() throws Exception {
        start(new ServerConfiguration());
        TableSpaceManager failed = tableSpaceManager();
        AtomicInteger begins = new AtomicInteger();
        AtomicInteger rollbacks = countRollbacks();
        SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener("tableSpaceApplyEntry") {
            @Override
            public void acceptSingle(Object... args) {
                if (((LogEntry) args[1]).type == LogEntryType.BEGINTRANSACTION && begins.incrementAndGet() == 1) {
                    // the BEGIN fails after being written to the log, which fails the tablespace
                    throw new IllegalStateException("cannot apply the BEGIN");
                }
            }
        });
        assertUnexpectedFailureCompletesTheStatement(DMLStatementSequence.BEGIN_INSTRUMENTATION_POINT, 1,
                new IllegalStateException("unexpected failure"));
        assertEquals(0, rollbacks.get());
        assertTrue(failed.isFailed());
        assertFalse(manager.isFatal());
        // the memory log cannot be replayed, so the tablespace stays failed; closing it takes its
        // write lock, which the statement must have released
        closeWithin(manager, 30);
        manager = null;
    }

    /**
     * A failure after a COMMIT refused before being written: the transaction is rolled back, and
     * the statement has had no effect.
     */
    @Test(timeout = 60000)
    public void unexpectedFailureAfterARefusedCommit() throws Exception {
        start(new ServerConfiguration());
        TableSpaceManager failed = tableSpaceManager();
        AtomicInteger rollbacks = countRollbacks();
        AtomicInteger completions = new AtomicInteger();
        SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener("transactionCompletionClaimed") {
            @Override
            public void acceptSingle(Object... args) {
                if (completions.incrementAndGet() == 1) {
                    // the COMMIT has been claimed, and is refused by the log: the memory log cannot
                    // be replayed, so the tablespace fails for good, and still writes the ROLLBACK
                    failed.setFailed("the COMMIT must be refused", null);
                }
            }
        });
        IllegalStateException failure = new IllegalStateException("unexpected failure");
        Throwable error = assertUnexpectedFailureCompletesTheStatement(DMLStatementSequence.COMMIT_INSTRUMENTATION_POINT, 1, failure);
        assertEquals(1, rollbacks.get());
        assertTrue("unexpected error " + error, getExceptionIfPresentInChain(error, OutcomeUnknownException.class) == null);
        assertTrue(failed.isFailedForGood());
        assertTrue(failed.getOpenTransactions().isEmpty());
        assertEquals(Collections.emptyList(), rows("t"));
        assertFalse(manager.isFatal());
        // closing the tablespace takes its write lock, which the statement must have released
        closeWithin(manager, 30);
        manager = null;
    }

    /**
     * A failure after a COMMIT whose outcome is unknown: nothing is rolled back, and the statement
     * fails with the outcome unknown, to which the failure is added.
     */
    @Test(timeout = 60000)
    public void unexpectedFailureAfterACommitWithAnUnknownOutcome() throws Exception {
        start(new ServerConfiguration());
        TableSpaceManager failed = tableSpaceManager();
        AtomicInteger rollbacks = countRollbacks();
        AtomicInteger commits = new AtomicInteger();
        SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener("tableApplyCommit") {
            @Override
            public void acceptSingle(Object... args) {
                if (commits.incrementAndGet() == 1) {
                    // the COMMIT fails after being written to the log, which fails the tablespace
                    throw new IllegalStateException("cannot apply the COMMIT");
                }
            }
        });
        IllegalStateException failure = new IllegalStateException("unexpected failure");
        AtomicInteger reached = new AtomicInteger();
        SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener(
                DMLStatementSequence.COMMIT_INSTRUMENTATION_POINT) {
            @Override
            public void acceptSingle(Object... args) {
                if (reached.incrementAndGet() == 1) {
                    throw failure;
                }
            }
        });
        StatementExecutionException error = expectThrows(StatementExecutionException.class,
                () -> executeUpdate(manager, "INSERT INTO tblspace1.t (k,u,v) values (1,1,1),(2,2,2),(3,3,3)", Collections.emptyList()));
        SystemInstrumentation.clear();
        assertEquals(1, reached.get());
        assertEquals(0, rollbacks.get());
        OutcomeUnknownException outcomeUnknown = getExceptionIfPresentInChain(error, OutcomeUnknownException.class);
        assertTrue("unexpected error " + error, outcomeUnknown != null);
        assertTrue(Arrays.asList(outcomeUnknown.getSuppressed()).contains(failure));
        assertTrue(failed.isFailed());
        assertFalse(manager.isFatal());
        closeWithin(manager, 30);
        manager = null;
    }

    @Test
    public void returnsTheKeyOfTheLastStatementOfTheList() throws Exception {
        start(new ServerConfiguration());
        insertRows();
        List<DMLStatement> statements = new ArrayList<>();
        for (DMLStatement statement : statements(this::incrementV, false)) {
            statements.add(statement.setReturnValues(true));
        }
        DMLStatementExecutionResult result = run(statements, TransactionContext.NO_TRANSACTION, true);
        assertEquals(ROWS, result.getUpdateCount());
        // the last of the list, not the last one run
        assertEquals(key(1), result.getKey());
        assertEquals(Bytes.from_array(RecordSerializer.serializeValueRaw(new HashMap<String, Object>() {
            {
                put("k", 1);
                put("u", 1);
                put("v", 1);
            }
        }, table(), -1)), result.getNewvalue());
    }

    @Test
    public void autoIncrementKeysKeepTheOrder() throws Exception {
        start(new ServerConfiguration());
        execute(manager, "CREATE TABLE tblspace1.a (k int primary key auto_increment, v int)", Collections.emptyList());
        assertEquals(3, executeUpdate(manager, "INSERT INTO tblspace1.a (v) values (1),(2),(3)", Collections.emptyList()).getUpdateCount());
        assertEquals(Arrays.asList("1:1", "2:2", "3:3"), rows("a"));
    }

    @Test
    public void selfReferencingForeignKeyKeepsTheOrder() throws Exception {
        start(new ServerConfiguration());
        execute(manager, "CREATE TABLE tblspace1.tree (k int primary key, p int)", Collections.emptyList());
        execute(manager, "ALTER TABLE tblspace1.tree ADD CONSTRAINT fk1 FOREIGN KEY (p) REFERENCES tree(k)", Collections.emptyList());
        // each record references the one before it in the statement, not in the order of the keys
        assertEquals(3, executeUpdate(manager, "INSERT INTO tblspace1.tree (k,p) values (3,null),(2,3),(1,2)",
                Collections.emptyList()).getUpdateCount());
        assertEquals(Arrays.asList("1:2", "2:3", "3:null"), rows("tree"));

        execute(manager, "CREATE TABLE tblspace1.tree2 (k int primary key, p int)", Collections.emptyList());
        execute(manager, "ALTER TABLE tblspace1.tree2 ADD CONSTRAINT fk2 FOREIGN KEY (p) REFERENCES tree2(k)", Collections.emptyList());
        executeUpdate(manager, "INSERT INTO tblspace1.tree2 (k,p) values (1,null),(2,1),(3,2)", Collections.emptyList());
        // the children first, in descending order of the keys
        Table tree = tableSpaceManager().getTableManager("tree2").getTable();
        List<DMLStatement> statements = new ArrayList<>();
        for (int k = 3; k >= 1; k--) {
            statements.add(new DeleteStatement(TABLESPACE, "tree2", null,
                    new RawKeyEquals(Bytes.from_array(RecordSerializer.serializePrimaryKeyRaw(Collections.singletonMap("k", k), tree, new String[]{"k"})))));
        }
        assertEquals(3, run(statements, TransactionContext.NO_TRANSACTION, false).getUpdateCount());
        assertEquals(Collections.emptyList(), rows("tree2"));
    }

    /**
     * Every statement completes before its future is returned when the tablespace runs them on the
     * calling thread, as for HerdDB Collections: a statement changing many records must not nest a
     * call for each of them.
     */
    @Test
    public void manyRecordsOnTheCallingThread() throws Exception {
        ServerConfiguration configuration = new ServerConfiguration();
        configuration.set(ServerConfiguration.PROPERTY_ASYNC_WORKER_THREADS, 0);
        start(configuration);
        int records = 50000;
        List<DMLStatement> inserts = new ArrayList<>(records);
        for (int k = 0; k < records; k++) {
            inserts.add(insert(k, k));
        }
        // an internal transaction
        assertEquals(records, run(inserts, TransactionContext.NO_TRANSACTION, false).getUpdateCount());

        execute(manager, "CREATE TABLE tblspace1.t2 (k int primary key, v int)", Collections.emptyList());
        long tx = beginTransaction(manager, TABLESPACE);
        // in a transaction of the client
        assertEquals(records, executeUpdate(manager, "INSERT INTO tblspace1.t2 (k,v) SELECT k, v FROM tblspace1.t",
                Collections.emptyList(), new TransactionContext(tx)).getUpdateCount());
        commitTransaction(manager, TABLESPACE, tx);
        assertEquals(records, executeUpdate(manager, "DELETE FROM tblspace1.t WHERE k IN (SELECT k FROM tblspace1.t2)",
                Collections.emptyList()).getUpdateCount());
        assertEquals(Collections.emptyList(), rows("t"));
    }
}
