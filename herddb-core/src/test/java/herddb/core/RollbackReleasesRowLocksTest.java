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
import herddb.server.ServerConfiguration;
import herddb.utils.Bytes;
import herddb.utils.DataAccessor;
import herddb.utils.LockHandle;
import java.lang.reflect.Field;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.Map;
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
 * A ROLLBACK releases the row locks of the transaction before it waits for the tablespace lock.
 * <p>
 * A statement of another transaction T2 waiting for a row lock of the transaction T holds the
 * tablespace read lock while it waits. A ROLLBACK of T that has to wait for the tablespace lock (the
 * write lock, to dispose of the tables or indexes T created, or the read lock while a writer such as
 * a checkpoint is queued, since readers queue behind a waiting writer) used to wait for T2, which
 * waited for the ROLLBACK to release its row lock: both waited until the row-lock wait of T2 timed
 * out (server.tablemanager.writelocktimeout), T2 then failed, and meanwhile every new statement of the
 * tablespace was queued behind the waiting writer. Once a ROLLBACK is claimed its outcome cannot
 * change, and the changes of T live only in its own buffers, so its row locks can be released at
 * once: T2 goes on, releases the read lock, and the ROLLBACK gets the tablespace lock.
 */
public class RollbackReleasesRowLocksTest {

    private static final int ROW_LOCK_TIMEOUT_SECONDS = 10;
    /**
     * Well below the row-lock timeout: waiting for the row-lock wait of T2 to time out takes longer.
     */
    private static final long BOUND_MS = ROW_LOCK_TIMEOUT_SECONDS * 1000 / 2;

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private final ExecutorService executor = Executors.newCachedThreadPool();

    private Path metadataPath;
    private Path dataPath;
    private Path logsPath;
    private Path tmpPath;

    @After
    public void cleanup() {
        executor.shutdownNow();
    }

    private DBManager startManager() throws Exception {
        ServerConfiguration configuration = new ServerConfiguration();
        configuration.set(ServerConfiguration.PROPERTY_WRITELOCK_TIMEOUT, ROW_LOCK_TIMEOUT_SECONDS);
        DBManager manager = new DBManager("localhost",
                new FileMetadataStorageManager(metadataPath),
                new FileDataStorageManager(dataPath),
                new FileCommitLogManager(logsPath),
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
        execute(manager, "CREATE TABLE tblspace1.other (k int primary key, v int)", Collections.emptyList());
        executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(1,1)", Collections.emptyList());
        return manager;
    }

    private DBManager restart() throws Exception {
        DBManager manager = startManager();
        assertTrue("the tablespace did not boot after replaying the log", manager.waitForTablespace("tblspace1", 20000));
        return manager;
    }

    private static StampedLock tableSpaceLock(DBManager manager) throws Exception {
        Field field = TableSpaceManager.class.getDeclaredField("generalLock");
        field.setAccessible(true);
        return (StampedLock) field.get(manager.getTableSpaceManager("tblspace1"));
    }

    private static int valueOfK1(DBManager manager) throws Exception {
        try (DataScanner scan = scan(manager, "SELECT v FROM tblspace1.t WHERE k=1", Collections.emptyList())) {
            List<DataAccessor> rows = scan.consume();
            assertEquals(1, rows.size());
            return ((Number) rows.get(0).get("v")).intValue();
        }
    }

    private static boolean indexExists(DBManager manager, String table, String index) {
        Map<String, AbstractIndexManager> indexes = manager.getTableSpaceManager("tblspace1").getIndexesOnTable(table);
        return indexes != null && indexes.containsKey(index);
    }

    /**
     * Waits until the given thread is parked on the given lock.
     */
    private static void awaitBlockedOn(AtomicReference<Thread> thread, StampedLock lock, Future<?> done, String what)
            throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (true) {
            Thread t = thread.get();
            if (t != null && LockSupport.getBlocker(t) == lock) {
                return;
            }
            if (done != null && done.isDone()) {
                done.get();
                throw new AssertionError(what + ": completed instead of waiting");
            }
            assertTrue(what, System.nanoTime() < deadline);
            Thread.yield();
        }
    }

    /**
     * Returns the StampedLock behind the row lock that the given transaction holds on the row k=1 of
     * table t: a thread waiting for that row lock is parked on it, and on no other lock (the
     * tablespace lock and the checkpoint lock of the table are StampedLocks too).
     */
    static StampedLock rowLockOfK1(TableSpaceManager tableSpaceManager, long tx) throws Exception {
        Transaction transaction = tableSpaceManager.getTransaction(tx);
        assertNotNull("no transaction " + tx, transaction);
        Map<Bytes, LockHandle> locks = transaction.getLocksOnTable("t");
        assertNotNull("transaction " + tx + " holds no lock on table t", locks);
        LockHandle handle = locks.get(Bytes.from_int(1));
        assertNotNull("transaction " + tx + " holds no lock on the row k=1", handle);
        assertTrue("transaction " + tx + " holds only a read lock on the row k=1", handle.write);
        // the lock instance of LocalLockManager, private to it
        Field field = handle.handle.getClass().getDeclaredField("lock");
        field.setAccessible(true);
        return (StampedLock) field.get(handle.handle);
    }

    /**
     * Starts, in transaction tx2, an UPDATE of the row k=1, locked by transaction tx, and returns
     * once the UPDATE waits for that row lock (it holds the tablespace read lock meanwhile).
     */
    private Future<?> startUpdateWaitingForTheRowLock(DBManager manager, long tx, long tx2) throws Exception {
        StampedLock rowLock = rowLockOfK1(manager.getTableSpaceManager("tblspace1"), tx);
        AtomicReference<Thread> statementThread = new AtomicReference<>();
        Future<?> update = executor.submit(() -> {
            statementThread.set(Thread.currentThread());
            return executeUpdate(manager, "UPDATE tblspace1.t SET v=3 WHERE k=1", Collections.emptyList(), new TransactionContext(tx2));
        });
        awaitBlockedOn(statementThread, rowLock, update, "the UPDATE does not wait for the row lock");
        return update;
    }

    /**
     * T updates k=1 and runs the given DDL statement, T2 waits for the row k=1, then the client rolls
     * T back: the ROLLBACK needs the write lock, and must not wait for T2.
     */
    private void rollbackOfTransactionThatCreatedAnObject(String ddl) throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
            StampedLock lock = tableSpaceLock(manager);
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "UPDATE tblspace1.t SET v=2 WHERE k=1", Collections.emptyList(), new TransactionContext(tx));
            execute(manager, ddl, Collections.emptyList(), new TransactionContext(tx));
            long tx2 = beginTransaction(manager, "tblspace1");
            Future<?> update = startUpdateWaitingForTheRowLock(manager, tx, tx2);

            AtomicReference<Thread> rollbackThread = new AtomicReference<>();
            long start = System.nanoTime();
            Future<?> rollback = executor.submit(() -> {
                rollbackThread.set(Thread.currentThread());
                roolbackTransaction(manager, "tblspace1", tx);
                return null;
            });
            // an unrelated statement, once the ROLLBACK is either done or queued for the write lock
            while (!rollback.isDone() && !(rollbackThread.get() != null && LockSupport.getBlocker(rollbackThread.get()) == lock)) {
                assertTrue("the ROLLBACK neither completed nor waited for the tablespace lock",
                        System.nanoTime() - start < TimeUnit.SECONDS.toNanos(30));
                Thread.yield();
            }
            long insertStart = System.nanoTime();
            Future<?> insert = executor.submit(() -> executeUpdate(manager, "INSERT INTO tblspace1.other (k,v) values(1,1)",
                    Collections.emptyList()));

            rollback.get(BOUND_MS, TimeUnit.MILLISECONDS);
            insert.get(BOUND_MS - TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - insertStart), TimeUnit.MILLISECONDS);
            // T2 got the row lock, it did not time out
            update.get(BOUND_MS, TimeUnit.MILLISECONDS);
            commitTransaction(manager, "tblspace1", tx2);

            assertNull(tableSpaceManager.getTransaction(tx));
            assertNull(tableSpaceManager.getTableManager("x"));
            assertFalse(indexExists(manager, "t", "iv"));
            assertEquals(3, valueOfK1(manager));
        }
        try (DBManager manager = restart()) {
            assertNull(manager.getTableSpaceManager("tblspace1").getTableManager("x"));
            assertFalse(indexExists(manager, "t", "iv"));
            assertTrue(manager.getTableSpaceManager("tblspace1").getTransactions().isEmpty());
            assertEquals(3, valueOfK1(manager));
            assertEquals(1, executeUpdate(manager, "UPDATE tblspace1.other SET v=2 WHERE k=1", Collections.emptyList()).getUpdateCount());
        }
    }

    @Test
    public void rollbackOfTransactionThatCreatedATable() throws Exception {
        rollbackOfTransactionThatCreatedAnObject("CREATE TABLE tblspace1.x (k int primary key)");
    }

    @Test
    public void rollbackOfTransactionThatCreatedAnIndex() throws Exception {
        rollbackOfTransactionThatCreatedAnObject("CREATE BRIN INDEX iv ON tblspace1.t(v)");
    }

    /**
     * T only updates k=1, T2 waits for that row, and a checkpoint queues for the write lock: the
     * ROLLBACK of T needs only the read lock, but it queues behind the checkpoint, which waits for T2.
     */
    @Test
    public void rollbackQueuedBehindACheckpoint() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
            StampedLock lock = tableSpaceLock(manager);
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "UPDATE tblspace1.t SET v=2 WHERE k=1", Collections.emptyList(), new TransactionContext(tx));
            long tx2 = beginTransaction(manager, "tblspace1");
            Future<?> update = startUpdateWaitingForTheRowLock(manager, tx, tx2);

            AtomicReference<Thread> checkpointThread = new AtomicReference<>();
            Future<?> checkpoint = executor.submit(() -> {
                checkpointThread.set(Thread.currentThread());
                tableSpaceManager.checkpoint(false, false, false);
                return null;
            });
            awaitBlockedOn(checkpointThread, lock, checkpoint, "the checkpoint does not wait for the write lock");

            Future<?> rollback = executor.submit(() -> {
                roolbackTransaction(manager, "tblspace1", tx);
                return null;
            });
            rollback.get(BOUND_MS, TimeUnit.MILLISECONDS);
            update.get(BOUND_MS, TimeUnit.MILLISECONDS);
            checkpoint.get(BOUND_MS, TimeUnit.MILLISECONDS);
            commitTransaction(manager, "tblspace1", tx2);
            assertNull(tableSpaceManager.getTransaction(tx));
            assertEquals(3, valueOfK1(manager));
        }
        try (DBManager manager = restart()) {
            assertEquals(3, valueOfK1(manager));
        }
    }
}
