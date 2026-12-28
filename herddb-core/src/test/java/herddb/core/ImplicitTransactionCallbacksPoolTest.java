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

import static herddb.core.TestUtils.execute;
import static herddb.core.TestUtils.executeUpdate;
import static herddb.core.TestUtils.scan;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import herddb.file.FileCommitLogManager;
import herddb.file.FileDataStorageManager;
import herddb.file.FileMetadataStorageManager;
import herddb.model.DataScanner;
import herddb.model.DuplicatePrimaryKeyException;
import herddb.model.StatementEvaluationContext;
import herddb.model.StatementExecutionException;
import herddb.model.StatementExecutionResult;
import herddb.model.TableSpace;
import herddb.model.TransactionContext;
import herddb.model.commands.CreateTableSpaceStatement;
import herddb.server.ServerConfiguration;
import herddb.sql.TranslatedQuery;
import herddb.utils.DataAccessor;
import herddb.utils.SystemInstrumentation;
import java.lang.reflect.Field;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.StampedLock;
import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Statements that start an implicit transaction must never hold the tablespace lock while waiting
 * for a task on the callbacks executor, a fixed pool whose threads can all be blocked waiting for
 * that same lock (for instance running the next statement of a batch). The pool has a single thread
 * here, so that one blocked thread is enough to show a deadlock.
 */
public class ImplicitTransactionCallbacksPoolTest {

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private final ExecutorService executor = Executors.newSingleThreadExecutor();

    @After
    public void cleanup() {
        SystemInstrumentation.clear();
        executor.shutdownNow();
    }

    private DBManager startNewTableSpace() throws Exception {
        ServerConfiguration configuration = new ServerConfiguration();
        configuration.set(ServerConfiguration.PROPERTY_ASYNC_WORKER_THREADS, 1);
        DBManager manager = new DBManager("localhost",
                new FileMetadataStorageManager(folder.newFolder("metadata").toPath()),
                new FileDataStorageManager(folder.newFolder("data").toPath()),
                new FileCommitLogManager(folder.newFolder("logs").toPath()),
                folder.newFolder("tmp").toPath(), null, configuration, null);
        manager.start();
        manager.executeStatement(new CreateTableSpaceStatement("tblspace1", Collections.singleton("localhost"), "localhost", 1, 0, 0),
                StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
        assertTrue(manager.waitForTablespace("tblspace1", 10000));
        execute(manager, "CREATE TABLE tblspace1.t (k int primary key, v int)", Collections.emptyList());
        execute(manager, "CREATE TABLE tblspace1.other (k int primary key, v int)", Collections.emptyList());
        executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(1,1)", Collections.emptyList());
        return manager;
    }

    private static boolean isTableSpaceWriteLocked(TableSpaceManager tableSpaceManager) throws Exception {
        Field field = TableSpaceManager.class.getDeclaredField("generalLock");
        field.setAccessible(true);
        return ((StampedLock) field.get(tableSpaceManager)).isWriteLocked();
    }

    /**
     * A DROP TABLE starting an implicit transaction takes the tablespace write lock; meanwhile the
     * only thread of the callbacks executor runs a statement that waits for the tablespace lock. The
     * DROP TABLE must complete without that thread.
     */
    @Test
    public void ddlStartingAnImplicitTransactionDoesNotNeedTheCallbacksExecutor() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
            CountDownLatch poolThreadBusy = new CountDownLatch(1);
            CountDownLatch runStatementOnPoolThread = new CountDownLatch(1);
            TranslatedQuery insert = manager.getPlanner().translate(TableSpace.DEFAULT, "INSERT INTO tblspace1.other (k,v) values(1,1)",
                    Collections.emptyList(), true, true, false, -1);
            // like the next statement of a batch run from the completion of the previous one: the call
            // blocks the pool thread until it gets the tablespace read lock
            Future<CompletableFuture<StatementExecutionResult>> poolThreadStatement = manager.getCallbacksExecutor().submit(() -> {
                poolThreadBusy.countDown();
                assertTrue(runStatementOnPoolThread.await(30, TimeUnit.SECONDS));
                return manager.executePlanAsync(insert.plan, insert.context, TransactionContext.NO_TRANSACTION);
            });
            assertTrue(poolThreadBusy.await(30, TimeUnit.SECONDS));

            // keeps the DROP TABLE inside the write lock, when it gets there
            CountDownLatch completeDrop = new CountDownLatch(1);
            SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener("dropTableValidated") {
                @Override
                public void acceptSingle(Object... args) throws Exception {
                    assertTrue(completeDrop.await(30, TimeUnit.SECONDS));
                }
            });
            Future<StatementExecutionResult> drop = executor.submit(() ->
                    execute(manager, "DROP TABLE tblspace1.t", Collections.emptyList(), TransactionContext.AUTOTRANSACTION_TRANSACTION));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (!isTableSpaceWriteLocked(tableSpaceManager)) {
                assertTrue("the DROP TABLE did not take the tablespace write lock", System.nanoTime() < deadline);
                Thread.yield();
            }
            // the pool thread now blocks waiting for the tablespace lock
            runStatementOnPoolThread.countDown();
            completeDrop.countDown();

            StatementExecutionResult result = drop.get(20, TimeUnit.SECONDS);
            assertTrue(result.transactionId > 0);
            poolThreadStatement.get(20, TimeUnit.SECONDS).get(20, TimeUnit.SECONDS);
            TestUtils.commitTransaction(manager, "tblspace1", result.transactionId);
            assertTrue(tableSpaceManager.getTableManager("t") == null);
            assertTrue(tableSpaceManager.getTransactions().isEmpty());
        }
    }

    /**
     * ALTER TABLE inside an explicit transaction commits the transaction under the tablespace write
     * lock; meanwhile the only thread of the callbacks executor runs a statement that waits for the
     * tablespace lock. The commit must not need that thread.
     */
    @Test(timeout = 60000)
    public void alterTableInTransactionCommitsWithoutTheCallbacksExecutor() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
            long tx = TestUtils.beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "UPDATE tblspace1.t SET v=5 WHERE k=1", Collections.emptyList(), new TransactionContext(tx));

            CountDownLatch poolThreadBusy = new CountDownLatch(1);
            CountDownLatch runStatementOnPoolThread = new CountDownLatch(1);
            TranslatedQuery insert = manager.getPlanner().translate(TableSpace.DEFAULT, "INSERT INTO tblspace1.other (k,v) values(1,1)",
                    Collections.emptyList(), true, true, false, -1);
            Future<CompletableFuture<StatementExecutionResult>> poolThreadStatement = manager.getCallbacksExecutor().submit(() -> {
                poolThreadBusy.countDown();
                assertTrue(runStatementOnPoolThread.await(30, TimeUnit.SECONDS));
                return manager.executePlanAsync(insert.plan, insert.context, TransactionContext.NO_TRANSACTION);
            });
            assertTrue(poolThreadBusy.await(30, TimeUnit.SECONDS));

            // the ALTER TABLE holds the write lock when it claims the completion of the transaction:
            // from now on the pool thread blocks waiting for the tablespace lock
            SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener("transactionCompletionClaimed") {
                @Override
                public void acceptSingle(Object... args) throws Exception {
                    assertTrue(isTableSpaceWriteLocked(tableSpaceManager));
                    runStatementOnPoolThread.countDown();
                }
            });
            Future<StatementExecutionResult> alter = executor.submit(() ->
                    execute(manager, "ALTER TABLE tblspace1.t ADD COLUMN c int", Collections.emptyList(), new TransactionContext(tx)));

            StatementExecutionResult result = alter.get(20, TimeUnit.SECONDS);
            assertEquals(0, result.transactionId);
            poolThreadStatement.get(20, TimeUnit.SECONDS).get(20, TimeUnit.SECONDS);
            assertTrue(tableSpaceManager.getTransactions().isEmpty());
            try (DataScanner scanner = scan(manager, "SELECT k, v, c FROM tblspace1.t", Collections.emptyList())) {
                List<DataAccessor> rows = scanner.consume();
                assertEquals(1, rows.size());
                assertEquals(5, rows.get(0).get("v"));
            }
            try (DataScanner scanner = scan(manager, "SELECT * FROM tblspace1.other", Collections.emptyList())) {
                assertEquals(1, scanner.consume().size());
            }
        }
    }

    /**
     * A statement starting an implicit transaction that fails runs on the thread of the callbacks
     * executor that applied the BEGIN; the rollback of the implicit transaction completes on that
     * executor too, so it must not be waited for on that thread.
     */
    @Test
    public void failedStatementRollsBackItsImplicitTransactionWithoutBlockingTheCallbacksExecutor() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
            Future<?> insert = executor.submit(() -> {
                try {
                    executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(1,2)", Collections.emptyList(),
                            TransactionContext.AUTOTRANSACTION_TRANSACTION);
                    fail("duplicate key");
                } catch (StatementExecutionException expected) {
                    assertTrue(expected.toString(), expected instanceof DuplicatePrimaryKeyException
                            || expected.getCause() instanceof DuplicatePrimaryKeyException);
                }
                return null;
            });
            insert.get(20, TimeUnit.SECONDS);
            assertTrue(tableSpaceManager.getTransactions().isEmpty());
            // the tablespace lock has been released
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(2,2)", Collections.emptyList());
            execute(manager, "DROP TABLE tblspace1.other", Collections.emptyList());
            try (DataScanner scanner = scan(manager, "SELECT * FROM tblspace1.t", Collections.emptyList())) {
                assertEquals(2, scanner.consume().size());
            }
        }
    }
}
