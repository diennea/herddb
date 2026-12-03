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
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import herddb.file.FileCommitLogManager;
import herddb.file.FileDataStorageManager;
import herddb.file.FileMetadataStorageManager;
import herddb.log.LogEntry;
import herddb.log.LogEntryFactory;
import herddb.log.LogSequenceNumber;
import herddb.model.Index;
import herddb.model.StatementEvaluationContext;
import herddb.model.Table;
import herddb.model.Transaction;
import herddb.model.TransactionContext;
import herddb.model.commands.CreateTableSpaceStatement;
import herddb.storage.DataStorageManagerException;
import herddb.utils.SystemInstrumentation;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.file.Path;
import java.util.Collection;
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
import org.junit.Assume;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Without the check of the pending activities (herddb.tablespace.checkpendingtransactions=false) a
 * COMMIT or ROLLBACK is claimed while a DDL statement of the same transaction may still be running.
 * The tablespace lock the completion needs is chosen when it is claimed, so it must be checked again
 * once the lock is held: the DDL statement may have added objects to dispose of while the completion
 * was waiting for the read lock, and the completion must then switch to the write lock.
 * <p>
 * The activator chooses the lock for the rollback of an abandoned transaction before claiming it,
 * whatever the property, so it checks the choice again once it holds the lock and the claim.
 * <p>
 * The property is read once, when TableSpaceManager is loaded: every test class runs in its own JVM,
 * and the tests are skipped if the class was loaded before with the check enabled.
 */
public class StaleCompletionLockDecisionTest {

    static {
        System.setProperty("herddb.tablespace.checkpendingtransactions", "false");
    }

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private final ExecutorService ddlExecutor = Executors.newSingleThreadExecutor();
    private final ExecutorService completionExecutor = Executors.newSingleThreadExecutor();

    /**
     * Remembers whether the tablespace write lock was held when the metadata of a tablespace was last
     * written.
     */
    private static final class RecordingDataStorageManager extends FileDataStorageManager {

        volatile TableSpaceManager observed;
        final AtomicReference<Boolean> writeLockedAtLastWrite = new AtomicReference<>();

        RecordingDataStorageManager(Path baseDirectory) {
            super(baseDirectory);
        }

        @Override
        public Collection<PostCheckpointAction> writeTables(String tableSpace, LogSequenceNumber sequenceNumber, List<Table> tables,
                List<Index> indexlist, boolean prepareActions) throws DataStorageManagerException {
            TableSpaceManager tableSpaceManager = observed;
            if (tableSpaceManager != null && tableSpaceManager.getTableSpaceUUID().equals(tableSpace)) {
                writeLockedAtLastWrite.set(isWriteLocked(tableSpaceManager));
            }
            return super.writeTables(tableSpace, sequenceNumber, tables, indexlist, prepareActions);
        }
    }

    private RecordingDataStorageManager dataStorageManager;

    @Before
    public void checkThePropertyIsInEffect() throws Exception {
        Field field = TableSpaceManager.class.getDeclaredField("ENABLE_PENDING_TRANSACTION_CHECK");
        field.setAccessible(true);
        Assume.assumeFalse("TableSpaceManager was loaded with the check of the pending activities enabled", field.getBoolean(null));
    }

    @After
    public void cleanup() {
        SystemInstrumentation.clear();
        ddlExecutor.shutdownNow();
        completionExecutor.shutdownNow();
    }

    private static boolean isWriteLocked(TableSpaceManager tableSpaceManager) {
        try {
            Field field = TableSpaceManager.class.getDeclaredField("generalLock");
            field.setAccessible(true);
            return ((StampedLock) field.get(tableSpaceManager)).isWriteLocked();
        } catch (ReflectiveOperationException err) {
            throw new IllegalStateException(err);
        }
    }

    private DBManager startNewTableSpace() throws Exception {
        dataStorageManager = new RecordingDataStorageManager(folder.newFolder("data").toPath());
        DBManager manager = new DBManager("localhost",
                new FileMetadataStorageManager(folder.newFolder("metadata").toPath()),
                dataStorageManager,
                new FileCommitLogManager(folder.newFolder("logs").toPath()),
                folder.newFolder("tmp").toPath(), null);
        manager.start();
        manager.executeStatement(new CreateTableSpaceStatement("tblspace1", Collections.singleton("localhost"), "localhost", 1, 0, 0),
                StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
        assertTrue(manager.waitForTablespace("tblspace1", 10000));
        execute(manager, "CREATE TABLE tblspace1.t (k int primary key, v int)", Collections.emptyList());
        executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(1,1)", Collections.emptyList());
        dataStorageManager.observed = manager.getTableSpaceManager("tblspace1");
        return manager;
    }

    /**
     * Runs the given DDL statement and pauses it at the given instrumentation point, while it holds
     * the tablespace write lock; then runs the completion, which must claim the transaction and wait
     * for the tablespace lock; then lets both finish.
     */
    private void completeWhileDdlRunning(String pausePoint, Callable<?> ddl, Callable<?> completion) throws Exception {
        AtomicReference<Thread> ddlThread = new AtomicReference<>();
        AtomicReference<Thread> completionThread = new AtomicReference<>();
        CountDownLatch ddlPaused = new CountDownLatch(1);
        CountDownLatch releaseDdl = new CountDownLatch(1);
        SystemInstrumentation.addListener((id, args) -> {
            if (pausePoint.equals(id) && Thread.currentThread() == ddlThread.get()) {
                ddlPaused.countDown();
                releaseDdl.await();
            } else if ("transactionCompletionClaimed".equals(id)) {
                completionThread.compareAndSet(null, Thread.currentThread());
            }
        });
        Future<?> ddlDone = ddlExecutor.submit(() -> {
            ddlThread.set(Thread.currentThread());
            return ddl.call();
        });
        Future<?> completed;
        try {
            assertTrue(ddlPaused.await(30, TimeUnit.SECONDS));
            completed = completionExecutor.submit(completion);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (true) {
                Thread thread = completionThread.get();
                if (thread != null && LockSupport.getBlocker(thread) instanceof StampedLock) {
                    break;
                }
                assertTrue("the completion did not wait for the tablespace lock", System.nanoTime() < deadline);
                Thread.yield();
            }
        } finally {
            releaseDdl.countDown();
        }
        ddlDone.get(30, TimeUnit.SECONDS);
        completed.get(30, TimeUnit.SECONDS);
        SystemInstrumentation.clear();
    }

    /**
     * The COMMIT is claimed while DROP TABLE runs in the transaction: when claimed the transaction
     * had dropped nothing, but the COMMIT disposes of the table, under the write lock.
     */
    @Test
    public void commitClaimedWhileDropTableRuns() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            execute(manager, "CREATE TABLE tblspace1.x (k int primary key)", Collections.emptyList());
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(2,2)", Collections.emptyList(), new TransactionContext(tx));
            dataStorageManager.writeLockedAtLastWrite.set(null);
            completeWhileDdlRunning("dropTableValidated",
                    () -> execute(manager, "DROP TABLE tblspace1.x", Collections.emptyList(), new TransactionContext(tx)),
                    () -> {
                        commitTransaction(manager, "tblspace1", tx);
                        return null;
                    });
            assertNull(tableSpaceManager.getTransaction(tx));
            assertNull(tableSpaceManager.getTableManager("x"));
            assertEquals("the COMMIT disposed of the table without the write lock", Boolean.TRUE,
                    dataStorageManager.writeLockedAtLastWrite.get());
        }
    }

    /**
     * The ROLLBACK is claimed while CREATE INDEX runs in the transaction: when claimed the transaction
     * had created nothing, but the ROLLBACK disposes of the index, under the write lock.
     */
    @Test
    public void rollbackClaimedWhileCreateIndexRuns() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
            long tx = beginTransaction(manager, "tblspace1");
            dataStorageManager.writeLockedAtLastWrite.set(null);
            completeWhileDdlRunning("scanForIndexRebuild",
                    () -> execute(manager, "CREATE BRIN INDEX iv ON tblspace1.t(v)", Collections.emptyList(), new TransactionContext(tx)),
                    () -> {
                        roolbackTransaction(manager, "tblspace1", tx);
                        return null;
                    });
            assertNull(tableSpaceManager.getTransaction(tx));
            Map<String, AbstractIndexManager> indexes = tableSpaceManager.getIndexesOnTable("t");
            assertFalse(indexes != null && indexes.containsKey("iv"));
            assertEquals("the ROLLBACK disposed of the index without the write lock", Boolean.TRUE,
                    dataStorageManager.writeLockedAtLastWrite.get());
        }
    }

    /**
     * The synchronous completion checks the lock again once it holds the read lock: claimed while
     * DROP TABLE runs in the transaction, a COMMIT completed this way disposes of the table under the
     * write lock. Its callers never reach that check today (a COMMIT or ROLLBACK statement that needs
     * the write lock chooses it before calling it, the other callers never hold schema changes), so
     * the claim is taken and the method called directly.
     */
    @Test
    public void synchronousCommitClaimedWhileDropTableRuns() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            execute(manager, "CREATE TABLE tblspace1.x (k int primary key)", Collections.emptyList());
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(2,2)", Collections.emptyList(), new TransactionContext(tx));
            Method completeClaimedTransactionSync = TableSpaceManager.class.getDeclaredMethod("completeClaimedTransactionSync",
                    long.class, LogEntry.class, StatementEvaluationContext.class, Object.class);
            completeClaimedTransactionSync.setAccessible(true);
            dataStorageManager.writeLockedAtLastWrite.set(null);
            completeWhileDdlRunning("dropTableValidated",
                    () -> execute(manager, "DROP TABLE tblspace1.x", Collections.emptyList(), new TransactionContext(tx)),
                    () -> {
                        assertTrue(tableSpaceManager.getTransaction(tx).claimCompletion());
                        SystemInstrumentation.instrumentationPoint("transactionCompletionClaimed");
                        try {
                            completeClaimedTransactionSync.invoke(tableSpaceManager, tx, LogEntryFactory.commitTransaction(tx),
                                    StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), "test commit");
                        } catch (InvocationTargetException err) {
                            throw (Exception) err.getCause();
                        }
                        return null;
                    });
            assertNull(tableSpaceManager.getTransaction(tx));
            assertNull(tableSpaceManager.getTableManager("x"));
            assertEquals("the COMMIT disposed of the table without the write lock", Boolean.TRUE,
                    dataStorageManager.writeLockedAtLastWrite.get());
        }
    }

    /**
     * The activator chooses the lock for the rollback of an abandoned transaction before claiming it:
     * if the transaction creates an index in between, the read lock it acquired is no longer enough.
     * It then gives everything back, and the next pass rolls the transaction back under the write
     * lock.
     */
    @Test
    public void activatorRollbackOfTransactionThatCreatesAnIndexAfterTheLockWasChosen() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            AbandonedTransactionRollbackLockTest.pauseActivator(manager);
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
            long tx = beginTransaction(manager, "tblspace1");
            AtomicReference<Thread> passThread = new AtomicReference<>();
            SystemInstrumentation.addListener((id, args) -> {
                if ("abandonedTransactionRollbackLockChosen".equals(id) && Thread.currentThread() == passThread.get()
                        && Boolean.FALSE.equals(args[1])) {
                    // the read lock was chosen: now the transaction creates an index
                    passThread.set(null);
                    execute(manager, "CREATE BRIN INDEX iv ON tblspace1.t(v)", Collections.emptyList(), new TransactionContext(tx));
                }
            });
            manager.setAbandonedTransactionsTimeout(TimeUnit.HOURS.toMillis(1));
            Transaction transaction = tableSpaceManager.getTransaction(tx);
            transaction.lastActivityTs = 0;
            passThread.set(Thread.currentThread());
            tableSpaceManager.processAbandonedTransactions();
            assertNull("the listener did not run", passThread.get());
            // given up: still pending, the claim given back, the index still there
            assertNotNull(tableSpaceManager.getTransaction(tx));
            assertFalse(transaction.isCompletionClaimed());
            assertTrue(indexExists(tableSpaceManager, "t", "iv"));
            SystemInstrumentation.clear();

            dataStorageManager.writeLockedAtLastWrite.set(null);
            transaction.lastActivityTs = 0;
            tableSpaceManager.processAbandonedTransactions();
            assertNull(tableSpaceManager.getTransaction(tx));
            assertFalse(indexExists(tableSpaceManager, "t", "iv"));
            assertEquals("the activator disposed of the index without the write lock", Boolean.TRUE,
                    dataStorageManager.writeLockedAtLastWrite.get());
        }
    }

    private static boolean indexExists(TableSpaceManager tableSpaceManager, String table, String index) {
        Map<String, AbstractIndexManager> indexes = tableSpaceManager.getIndexesOnTable(table);
        return indexes != null && indexes.containsKey(index);
    }
}
