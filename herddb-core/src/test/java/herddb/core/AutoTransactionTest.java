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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import herddb.codec.RecordSerializer;
import herddb.model.DMLStatementExecutionResult;
import herddb.model.DataScanner;
import herddb.model.DuplicatePrimaryKeyException;
import herddb.model.GetResult;
import herddb.model.Predicate;
import herddb.model.Projection;
import herddb.model.Record;
import herddb.model.StatementEvaluationContext;
import herddb.model.TableDoesNotExistException;
import herddb.model.TransactionContext;
import herddb.model.commands.GetStatement;
import herddb.model.commands.InsertStatement;
import herddb.model.commands.ScanStatement;
import herddb.utils.Bytes;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.Test;

/**
 * @author enrico.olivelli
 */
public class AutoTransactionTest extends BaseTestcase {

    @Test
    public void testAutoTransactionOnInsert() throws Exception {

        int i = 1;
        Map<String, Object> data = new HashMap<>();
        data.put("id", "key_" + i);
        data.put("number", i);
        Record record = RecordSerializer.toRecord(data, table);
        InsertStatement st = new InsertStatement(tableSpace, tableName, record);
        DMLStatementExecutionResult executeUpdate = manager.executeUpdate(st, StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.AUTOTRANSACTION_TRANSACTION);
        long tx = executeUpdate.transactionId;
        TestUtils.commitTransaction(manager, tableSpace, tx);

    }

    @Test
    public void testAutoTransactionOnFailedInsert() throws Exception {

        int i = 1;
        {
            Map<String, Object> data = new HashMap<>();
            data.put("number", i);
            data.put("id", i);
            Record record = RecordSerializer.toRecord(data, table);
            InsertStatement st = new InsertStatement(tableSpace, tableName, record);
            manager.executeUpdate(st, StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
        }
        try {
            Map<String, Object> data = new HashMap<>();
            data.put("number", i);
            data.put("id", i);
            Record record = RecordSerializer.toRecord(data, table);
            InsertStatement st = new InsertStatement(tableSpace, tableName, record);
            manager.executeUpdate(st, StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.AUTOTRANSACTION_TRANSACTION);
            fail();
        } catch (DuplicatePrimaryKeyException ok) {
        }
        assertTrue(manager.getTableSpaceManager(tableSpace).getOpenTransactions().isEmpty());

    }

    @Test
    public void testFailedAutoTransactionIsRolledBackOnce() throws Exception {
        Map<String, Object> data = new HashMap<>();
        data.put("number", 1);
        data.put("id", 1);
        Record record = RecordSerializer.toRecord(data, table);
        manager.executeUpdate(new InsertStatement(tableSpace, tableName, record),
                StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
        // a second rollback of the implicit transaction finds no transaction and reports it
        List<String> rollbackFailures = new CopyOnWriteArrayList<>();
        Handler handler = new Handler() {
            @Override
            public void publish(LogRecord logRecord) {
                if (logRecord.getMessage() != null && logRecord.getMessage().contains("Cannot rollback")) {
                    rollbackFailures.add(logRecord.getMessage() + ": " + logRecord.getThrown());
                }
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };
        Logger logger = Logger.getLogger(TableSpaceManager.class.getName());
        logger.addHandler(handler);
        try {
            try {
                manager.executeUpdate(new InsertStatement(tableSpace, tableName, record),
                        StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.AUTOTRANSACTION_TRANSACTION);
                fail();
            } catch (DuplicatePrimaryKeyException expected) {
            }
            // the implicit transaction is gone as soon as the failure is reported
            assertTrue(manager.getTableSpaceManager(tableSpace).getOpenTransactions().isEmpty());
            // give a late second rollback the time to run
            Thread.sleep(500);
            assertEquals(Collections.emptyList(), rollbackFailures);
        } finally {
            logger.removeHandler(handler);
        }
    }

    @Test
    public void testAutoTransactionOnGet() throws Exception {

        int i = 1;
        Map<String, Object> data = new HashMap<>();
        Bytes key = Bytes.from_string("key_" + i);
        data.put("id", "key_" + i);
        data.put("number", i);
        Record record = RecordSerializer.toRecord(data, table);
        InsertStatement st = new InsertStatement(tableSpace, tableName, record);
        manager.executeUpdate(st, StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);

        GetResult get = manager.get(new GetStatement(tableSpace, tableName, key, null, false), StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.AUTOTRANSACTION_TRANSACTION);
        long tx = get.transactionId;
        assertTrue(get.found());
        TestUtils.commitTransaction(manager, tableSpace, tx);

    }

    @Test
    public void testAutoTransactionOnGetWithError() throws Exception {

        int i = 1;
        Map<String, Object> data = new HashMap<>();
        Bytes key = Bytes.from_string("key_" + i);
        data.put("id", "key_" + i);
        data.put("number", i);
        Record record = RecordSerializer.toRecord(data, table);
        InsertStatement st = new InsertStatement(tableSpace, tableName, record);
        manager.executeUpdate(st, StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
        try {
            GetResult get = manager.get(new GetStatement(tableSpace, "no_table_exists", key, null, false), StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.AUTOTRANSACTION_TRANSACTION);
            fail();
        } catch (TableDoesNotExistException ok) {
        }

        assertTrue(manager.getTableSpaceManager(tableSpace).getOpenTransactions().isEmpty());

    }

    @Test
    public void testAutoTransactionOnFailedGet() throws Exception {
        int i = 1;
        Map<String, Object> data = new HashMap<>();
        Bytes key_bad = Bytes.from_string("key_bad_" + i);
        data.put("id", "key_" + i);
        data.put("number", i);
        Record record = RecordSerializer.toRecord(data, table);
        InsertStatement st = new InsertStatement(tableSpace, tableName, record);
        manager.executeUpdate(st, StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);

        GetResult get = manager.get(new GetStatement(tableSpace, tableName, key_bad, null, false), StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.AUTOTRANSACTION_TRANSACTION);
        long tx = get.transactionId;
        assertTrue(!get.found());
        TestUtils.commitTransaction(manager, tableSpace, tx);
    }

    @Test
    public void testAutoTransactionOnScan() throws Exception {

        int i = 1;
        Map<String, Object> data = new HashMap<>();
        Bytes key = Bytes.from_string("key_" + i);
        data.put("id", "key_" + i);
        data.put("number", i);
        Record record = RecordSerializer.toRecord(data, table);
        InsertStatement st = new InsertStatement(tableSpace, tableName, record);
        DMLStatementExecutionResult executeUpdate = manager.executeUpdate(st, StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);

        long tx;
        try (DataScanner scan = manager.scan(new ScanStatement(tableSpace, tableName, Projection.IDENTITY(table.columnNames, table.getColumns()), null, null, null), StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.AUTOTRANSACTION_TRANSACTION)) {
            tx = scan.getTransactionId();
            assertEquals(1, scan.consume().size());
            assertEquals(0, tx);
        }

        try (DataScanner scan = manager.scan(new ScanStatement(tableSpace, tableName, Projection.IDENTITY(table.columnNames, table.getColumns()), null, null, null), StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT_KEEP_READ_LOCKS(), TransactionContext.AUTOTRANSACTION_TRANSACTION)) {
            tx = scan.getTransactionId();
            assertEquals(1, scan.consume().size());
        }

        TestUtils.commitTransaction(manager, tableSpace, tx);
    }

    @Test
    public void testAutoTransactionOnErrorScan() throws Exception {

        int i = 1;
        Map<String, Object> data = new HashMap<>();
        Bytes key = Bytes.from_string("key_" + i);
        data.put("id", "key_" + i);
        data.put("number", i);
        Record record = RecordSerializer.toRecord(data, table);
        InsertStatement st = new InsertStatement(tableSpace, tableName, record);
        DMLStatementExecutionResult executeUpdate = manager.executeUpdate(st, StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);

        long tx;
        try (DataScanner scan = manager.scan(new ScanStatement(tableSpace, "no_table", Projection.IDENTITY(table.columnNames, table.getColumns()), null, null, null), StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.AUTOTRANSACTION_TRANSACTION)) {
            fail();
        } catch (TableDoesNotExistException ok) {
        }

        assertTrue(manager.getTableSpaceManager(tableSpace).getOpenTransactions().isEmpty());

    }

    /**
     * A scan that starts an implicit transaction to take its row locks and then fails with an
     * unexpected runtime exception, not a StatementExecutionException, must roll that transaction
     * back: otherwise it keeps its locks until the abandoned transaction timeout.
     */
    @Test
    public void testImplicitTransactionOfAScanFailingUnexpectedlyIsRolledBack() throws Exception {
        Map<String, Object> data = new HashMap<>();
        data.put("id", "key_1");
        data.put("number", 1);
        manager.executeUpdate(new InsertStatement(tableSpace, tableName, RecordSerializer.toRecord(data, table)),
                StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
        Predicate failing = new Predicate() {
            @Override
            public boolean evaluate(Record record, StatementEvaluationContext context) {
                throw new IllegalStateException("simulated unexpected failure");
            }
        };
        try (DataScanner scan = manager.scan(new ScanStatement(tableSpace, tableName, Projection.IDENTITY(table.columnNames, table.getColumns()), failing, null, null),
                StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT_KEEP_READ_LOCKS(), TransactionContext.AUTOTRANSACTION_TRANSACTION)) {
            fail("the scan must fail");
        } catch (IllegalStateException expected) {
            assertEquals("simulated unexpected failure", expected.getMessage());
        }
        assertTrue(manager.getTableSpaceManager(tableSpace).getOpenTransactions().isEmpty());
    }
}
