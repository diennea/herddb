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
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import herddb.mem.MemoryCommitLogManager;
import herddb.mem.MemoryDataStorageManager;
import herddb.mem.MemoryMetadataStorageManager;
import herddb.model.DataScanner;
import herddb.model.NotLeaderException;
import herddb.model.OutcomeUnknownException;
import herddb.model.StatementEvaluationContext;
import herddb.model.StatementExecutionException;
import herddb.model.TransactionContext;
import herddb.model.commands.CreateTableSpaceStatement;
import herddb.server.ServerConfiguration;
import herddb.utils.DataAccessor;
import herddb.utils.SystemInstrumentation;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.Test;

/**
 * The memory commit log, used in local mode and by herddb-collections, keeps nothing that a restart
 * could replay: a failed tablespace using it must not be restarted, which would silently lose every
 * change since the last checkpoint. It stays failed, readable, refusing writes.
 */
public class NonReplayableLogFailureTest {

    private static List<Integer> keys(DBManager manager) throws Exception {
        try (DataScanner scan = scan(manager, "SELECT k FROM tblspace1.t ORDER BY k", Collections.emptyList())) {
            List<Integer> result = new ArrayList<>();
            for (DataAccessor row : scan.consume()) {
                result.add((Integer) row.get("k"));
            }
            return result;
        }
    }

    private static void assertWriteRefused(DBManager manager, String sql) throws Exception {
        try {
            executeUpdate(manager, sql, Collections.emptyList());
            fail("a write must be refused: " + sql);
        } catch (StatementExecutionException expected) {
            assertFalse("the refusal must not be retriable", expected instanceof NotLeaderException);
            assertTrue(expected.getMessage(), expected.getMessage().contains("accepts no more writes"));
        }
    }

    @Test
    public void failedTableSpaceWithAMemoryLogIsNotRestarted() throws Exception {
        try (DBManager manager = new DBManager("localhost", new MemoryMetadataStorageManager(), new MemoryDataStorageManager(),
                new MemoryCommitLogManager(), null, null, new ServerConfiguration(), null)) {
            manager.start();
            manager.executeStatement(new CreateTableSpaceStatement("tblspace1", Collections.singleton("localhost"), "localhost", 1, 0, 0),
                    StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
            assertTrue(manager.waitForTablespace("tblspace1", 10000));
            execute(manager, "CREATE TABLE tblspace1.t (k int primary key, v int)", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(1,1)", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(2,2)", Collections.emptyList());
            TableSpaceManager failed = manager.getTableSpaceManager("tblspace1");

            failed.setFailed("simulated failure", null);
            // a few passes of the activator, which runs at least once a second
            long end = System.currentTimeMillis() + 3000;
            while (System.currentTimeMillis() < end) {
                assertSame("a tablespace whose log cannot be replayed must not be restarted",
                        failed, manager.getTableSpaceManager("tblspace1"));
                Thread.sleep(100);
            }
            assertTrue(failed.isFailedForGood());
            assertFalse(failed.isClosed());

            assertEquals(Arrays.asList(1, 2), keys(manager));
            assertWriteRefused(manager, "INSERT INTO tblspace1.t (k,v) values(3,3)");
            assertWriteRefused(manager, "UPDATE tblspace1.t SET v=5 WHERE k=1");
            assertWriteRefused(manager, "DELETE FROM tblspace1.t WHERE k=1");
            try {
                beginTransaction(manager, "tblspace1");
                fail("a transaction must not start");
            } catch (StatementExecutionException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains("accepts no more writes"));
            }
            // skipped, not reported
            manager.checkpoint();
            assertEquals(Arrays.asList(1, 2), keys(manager));
        }
    }

    private static DBManager startManager(long abandonedTransactionsTimeout) throws Exception {
        DBManager manager = new DBManager("localhost", new MemoryMetadataStorageManager(), new MemoryDataStorageManager(),
                new MemoryCommitLogManager(), null, null, new ServerConfiguration(), null);
        manager.setAbandonedTransactionsTimeout(abandonedTransactionsTimeout);
        manager.start();
        manager.executeStatement(new CreateTableSpaceStatement("tblspace1", Collections.singleton("localhost"), "localhost", 1, 0, 0),
                StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
        assertTrue(manager.waitForTablespace("tblspace1", 10000));
        execute(manager, "CREATE TABLE tblspace1.t (k int primary key, v int)", Collections.emptyList());
        executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(1,1)", Collections.emptyList());
        return manager;
    }

    /**
     * A transaction open when the tablespace fails for good can still be rolled back by its client:
     * otherwise it would stay open, holding its locks, forever.
     */
    @Test
    public void transactionOfAFailedTableSpaceCanBeRolledBack() throws Exception {
        try (DBManager manager = startManager(0)) {
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "UPDATE tblspace1.t SET v=2 WHERE k=1", Collections.emptyList(), new TransactionContext(tx));
            TableSpaceManager failed = manager.getTableSpaceManager("tblspace1");
            failed.setFailed("simulated failure", null);
            assertTrue(failed.isFailedForGood());

            roolbackTransaction(manager, "tblspace1", tx);
            assertTrue(failed.getOpenTransactions().isEmpty());
            try (DataScanner scan = scan(manager, "SELECT v FROM tblspace1.t WHERE k=1", Collections.emptyList())) {
                assertEquals(1, scan.consume().get(0).get("v"));
            }
            assertSame(failed, manager.getTableSpaceManager("tblspace1"));
        }
    }

    /**
     * The activator still rolls back the abandoned transactions of a tablespace that has failed for
     * good, since it is never restarted.
     */
    @Test
    public void abandonedTransactionOfAFailedTableSpaceIsRolledBack() throws Exception {
        try (DBManager manager = startManager(0)) {
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "UPDATE tblspace1.t SET v=2 WHERE k=1", Collections.emptyList(), new TransactionContext(tx));
            TableSpaceManager failed = manager.getTableSpaceManager("tblspace1");
            failed.setFailed("simulated failure", null);
            assertTrue(failed.isFailedForGood());
            // only now: with the timeout set from the start the transaction could be rolled back
            // before the UPDATE, on a slow run
            manager.setAbandonedTransactionsTimeout(500);

            long end = System.currentTimeMillis() + 10_000;
            while (!failed.getOpenTransactions().isEmpty() && System.currentTimeMillis() < end) {
                Thread.sleep(100);
            }
            assertTrue("the abandoned transaction must be rolled back", failed.getOpenTransactions().isEmpty());
            assertSame(failed, manager.getTableSpaceManager("tblspace1"));
        }
    }

    /**
     * A statement whose outcome is unknown tells that the tablespace, whose log cannot be replayed,
     * will not be restarted.
     */
    @Test
    public void outcomeUnknownTellsThatTheTableSpaceIsNotRestarted() throws Exception {
        try (DBManager manager = startManager(0)) {
            AtomicBoolean armed = new AtomicBoolean(true);
            SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener("tableSpaceApplyAfterAppend") {
                @Override
                public void acceptSingle(Object... args) {
                    if (args[1].toString().startsWith("INSERT") && armed.compareAndSet(true, false)) {
                        throw new IllegalStateException("simulated apply failure");
                    }
                }
            });
            OutcomeUnknownException error = expectThrows(OutcomeUnknownException.class,
                    () -> executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(2,2)", Collections.emptyList()));
            assertTrue(error.getMessage(), error.getMessage().contains("as its log cannot be replayed, accepts no more writes"));
            assertTrue(manager.getTableSpaceManager("tblspace1").isFailedForGood());
        } finally {
            SystemInstrumentation.clear();
        }
    }
}
