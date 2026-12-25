/*
 * Licensed to Diennea S.r.l. under one
 * or more contributor license agreements. See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership. Diennea S.r.l. licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */

package herddb.core;

import static herddb.core.TestUtils.beginTransaction;
import static herddb.core.TestUtils.commitTransaction;
import static herddb.core.TestUtils.execute;
import static herddb.core.TestUtils.executeUpdate;
import static herddb.core.TestUtils.scan;
import static herddb.utils.TestUtils.expectThrows;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import herddb.backup.DumpedLogEntry;
import herddb.file.FileCommitLogManager;
import herddb.file.FileDataStorageManager;
import herddb.file.FileMetadataStorageManager;
import herddb.log.CommitLog;
import herddb.log.CommitLogResult;
import herddb.log.LogEntry;
import herddb.log.LogEntryFactory;
import herddb.log.LogSequenceNumber;
import herddb.mem.MemoryCommitLogManager;
import herddb.mem.MemoryDataStorageManager;
import herddb.mem.MemoryMetadataStorageManager;
import herddb.model.DataScanner;
import herddb.model.StatementExecutionException;
import herddb.model.TableSpace;
import herddb.model.Transaction;
import herddb.model.TransactionContext;
import herddb.utils.DataAccessor;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.apache.commons.io.FileUtils;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Transaction ids must never be issued twice for the same tablespace, not even across restarts
 * and leader changes, because clients keep using a transaction id after reconnecting.
 */
public class TransactionIdUniquenessTest {

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private Path dataPath;
    private Path logsPath;
    private Path metadataPath;
    private Path tmpDir;

    @Before
    public void init() throws Exception {
        dataPath = folder.newFolder("data").toPath();
        logsPath = folder.newFolder("logs").toPath();
        metadataPath = folder.newFolder("metadata").toPath();
        tmpDir = folder.newFolder("tmpDir").toPath();
    }

    private DBManager newFileManager() {
        return new DBManager("localhost",
                new FileMetadataStorageManager(metadataPath),
                new FileDataStorageManager(dataPath),
                new FileCommitLogManager(logsPath),
                tmpDir, null);
    }

    private DBManager boot() throws Exception {
        DBManager manager = newFileManager();
        manager.start();
        assertTrue(manager.waitForBootOfLocalTablespaces(10000));
        return manager;
    }

    private static void insert(DBManager manager, long transactionId, String key) throws Exception {
        executeUpdate(manager, "INSERT INTO t1 (k,n) VALUES(?, 1)", Arrays.asList(key), new TransactionContext(transactionId));
    }

    private static List<String> rows(DBManager manager) throws Exception {
        List<String> res = new ArrayList<>();
        try (DataScanner scan = scan(manager, "SELECT k FROM t1 ORDER BY k", Collections.emptyList())) {
            for (DataAccessor da : scan.consume()) {
                res.add(da.get("k").toString());
            }
        }
        return res;
    }

    private static List<Long> pendingTransactions(DBManager manager) {
        List<Long> res = new ArrayList<>();
        for (Transaction t : manager.getTableSpaceManager(TableSpace.DEFAULT).getTransactions()) {
            res.add(t.transactionId);
        }
        Collections.sort(res);
        return res;
    }

    /**
     * Writes a BEGIN with a chosen id straight to the log, bypassing the id generator, as a
     * transaction issued by a previous leader would appear.
     */
    private static void logBegin(DBManager manager, long transactionId, boolean applyToMemory) throws Exception {
        TableSpaceManager tableSpaceManager = manager.getTableSpaceManager(TableSpace.DEFAULT);
        CommitLog log = tableSpaceManager.getLog();
        LogEntry entry = LogEntryFactory.beginTransaction(transactionId);
        CommitLogResult pos = log.log(entry, true);
        pos.getLogSequenceNumber();
        if (applyToMemory) {
            tableSpaceManager.apply(pos, entry, false);
        }
    }

    /**
     * Client A holds a transaction across a restart, which rolls it back. Client B begins a new
     * transaction after the restart. A's stale id must not resolve to B's transaction.
     */
    @Test
    public void staleTransactionIdAfterRestartDoesNotJoinAnotherTransaction() throws Exception {
        final long txA;
        try (DBManager manager = boot()) {
            execute(manager, "CREATE TABLE t1 (k string primary key, n int)", Collections.emptyList());
            txA = beginTransaction(manager, TableSpace.DEFAULT);
            insert(manager, txA, "A-1");
        }
        try (DBManager manager = boot()) {
            assertEquals(Collections.emptyList(), pendingTransactions(manager));
            long txB = beginTransaction(manager, TableSpace.DEFAULT);
            assertTrue("new id " + txB + " must be greater than the id of the previous boot " + txA, txB > txA);
            insert(manager, txB, "B-1");

            // client A goes on with its stale id
            StatementExecutionException insertError = expectThrows(StatementExecutionException.class,
                    () -> insert(manager, txA, "A-2"));
            assertTrue(insertError.getMessage(), insertError.getMessage().contains(Long.toString(txA)));
            StatementExecutionException commitError = expectThrows(StatementExecutionException.class,
                    () -> commitTransaction(manager, TableSpace.DEFAULT, txA));
            assertTrue(commitError.getMessage(), commitError.getMessage().contains("no such transaction " + txA));

            // B is untouched and commits only its own work
            assertEquals(Collections.singletonList(txB), pendingTransactions(manager));
            insert(manager, txB, "B-2");
            commitTransaction(manager, TableSpace.DEFAULT, txB);
            assertEquals(Arrays.asList("B-1", "B-2"), rows(manager));
        }
    }

    /**
     * Transactions pending at shutdown, one restored from a checkpoint and one replayed from the
     * log after it, are rolled back at boot, and their ids are not issued again. A further restart
     * replays a log holding both the rollback of the old transactions and the new ones.
     */
    @Test
    public void pendingTransactionsAtRestartAreRolledBackAndTheirIdsAreNotReused() throws Exception {
        long oldTx1;
        long oldTx2;
        try (DBManager manager = boot()) {
            execute(manager, "CREATE TABLE t1 (k string primary key, n int)", Collections.emptyList());
            oldTx1 = beginTransaction(manager, TableSpace.DEFAULT);
            insert(manager, oldTx1, "old-tx1");
            // oldTx1 is saved in the checkpoint as a pending transaction
            manager.checkpoint();
            oldTx2 = beginTransaction(manager, TableSpace.DEFAULT);
            insert(manager, oldTx2, "old-tx2");
        }

        long newTx1;
        long newTx2;
        try (DBManager manager = boot()) {
            assertEquals(Collections.emptyList(), pendingTransactions(manager));
            assertEquals(Collections.emptyList(), rows(manager));
            newTx1 = beginTransaction(manager, TableSpace.DEFAULT);
            newTx2 = beginTransaction(manager, TableSpace.DEFAULT);
            assertTrue(newTx1 > Math.max(oldTx1, oldTx2));
            assertTrue(newTx2 > newTx1);
            insert(manager, newTx1, "new-tx1");
            insert(manager, newTx2, "new-tx2");
            commitTransaction(manager, TableSpace.DEFAULT, newTx1);
            // newTx2 stays pending at shutdown
        }

        try (DBManager manager = boot()) {
            assertEquals(Arrays.asList("new-tx1"), rows(manager));
            assertEquals(Collections.emptyList(), pendingTransactions(manager));
            long t = beginTransaction(manager, TableSpace.DEFAULT);
            assertTrue(t > newTx2);
        }
    }

    /**
     * The id of a transaction that exists only in the log replayed at boot (written by a previous
     * leader, never checkpointed) is not issued again, even when it is above the range of the new
     * epoch.
     */
    @Test
    public void idsAfterRestartAreGreaterThanIdsFoundOnlyInTheReplayedLog() throws Exception {
        // far above the id range of the next few epochs of the file commit log
        long foreignTx = (1000L << 32) + 7;
        long lastTx;
        try (DBManager manager = boot()) {
            execute(manager, "CREATE TABLE t1 (k string primary key, n int)", Collections.emptyList());
            lastTx = beginTransaction(manager, TableSpace.DEFAULT);
            commitTransaction(manager, TableSpace.DEFAULT, lastTx);
            logBegin(manager, foreignTx, false);
            assertNull(manager.getTableSpaceManager(TableSpace.DEFAULT).getTransaction(foreignTx));
        }
        try (DBManager manager = boot()) {
            // replayed and then rolled back by the new leader
            assertEquals(Collections.emptyList(), pendingTransactions(manager));
            long tx = beginTransaction(manager, TableSpace.DEFAULT);
            assertTrue(tx + " must be greater than " + foreignTx, tx > foreignTx);
            commitTransaction(manager, TableSpace.DEFAULT, tx);
        }
    }

    /**
     * The id of a transaction that is pending in the checkpoint, and does not appear in the log
     * after it, is not issued again.
     */
    @Test
    public void idsAfterRestartAreGreaterThanIdsFoundInTheCheckpoint() throws Exception {
        long foreignTx = (1000L << 32) + 7;
        try (DBManager manager = boot()) {
            execute(manager, "CREATE TABLE t1 (k string primary key, n int)", Collections.emptyList());
            logBegin(manager, foreignTx, true);
            manager.checkpoint();
            assertEquals(Collections.singletonList(foreignTx), pendingTransactions(manager));
        }
        try (DBManager manager = boot()) {
            assertEquals(Collections.emptyList(), pendingTransactions(manager));
            long tx = beginTransaction(manager, TableSpace.DEFAULT);
            assertTrue(tx + " must be greater than " + foreignTx, tx > foreignTx);
        }
    }

    /**
     * Ids grow at every restart even when no transaction is pending, thanks to the epoch.
     */
    @Test
    public void idsGrowAtEveryRestart() throws Exception {
        long previous = 0;
        for (int i = 0; i < 3; i++) {
            try (DBManager manager = boot()) {
                long tx = beginTransaction(manager, TableSpace.DEFAULT);
                assertTrue(tx + " must be greater than " + previous, tx > previous);
                commitTransaction(manager, TableSpace.DEFAULT, tx);
                // the log is trimmed: the ids of this boot are no longer in the log
                manager.checkpoint();
                previous = tx;
            }
        }
    }

    /**
     * A log holding two BEGINs of the same transaction id without an end in between, where the
     * first transaction already holds changes, can be written by versions that reused ids. The
     * replay replaces the first transaction, as those versions did, and the boot succeeds: the
     * changes of the first transaction are discarded, only the entries logged after the second
     * BEGIN belong to the transaction that is committed.
     */
    @Test
    public void duplicateBeginOverATransactionWithChangesReplacesIt() throws Exception {
        long tx;
        try (DBManager manager = boot()) {
            execute(manager, "CREATE TABLE t1 (k string primary key, n int)", Collections.emptyList());
            tx = beginTransaction(manager, TableSpace.DEFAULT);
            insert(manager, tx, "a");
            // a second BEGIN with the same id, as an id reused by a previous version would produce;
            // it is not applied here, so this manager keeps the first transaction in memory
            logBegin(manager, tx, false);
            insert(manager, tx, "b");
            commitTransaction(manager, TableSpace.DEFAULT, tx);
        }
        try (DBManager manager = boot()) {
            // the replay of the log: 'a' belonged to the replaced transaction
            assertEquals(Arrays.asList("b"), rows(manager));
            assertEquals(Collections.emptyList(), pendingTransactions(manager));
            assertTrue(beginTransaction(manager, TableSpace.DEFAULT) > tx);
        }
    }

    /**
     * Versions that reused ids could log a second BEGIN for an id whose first transaction was
     * lost by a follower that became leader. The replay replaces the first transaction, which
     * holds no changes, so nothing is lost, and the boot succeeds.
     */
    @Test
    public void duplicateBeginOverAnEmptyTransactionReplays() throws Exception {
        long tx;
        try (DBManager manager = boot()) {
            execute(manager, "CREATE TABLE t1 (k string primary key, n int)", Collections.emptyList());
            tx = beginTransaction(manager, TableSpace.DEFAULT);
            logBegin(manager, tx, false);
            insert(manager, tx, "a");
            commitTransaction(manager, TableSpace.DEFAULT, tx);
            assertEquals(Arrays.asList("a"), rows(manager));
        }
        try (DBManager manager = boot()) {
            assertEquals(Arrays.asList("a"), rows(manager));
            assertEquals(Collections.emptyList(), pendingTransactions(manager));
            assertTrue(beginTransaction(manager, TableSpace.DEFAULT) > tx);
        }
    }

    /**
     * If the transaction log directory is lost while the data checkpoint survives, the next
     * ledger must still be above the ledger of the checkpoint, otherwise the epoch, and with it
     * the transaction ids, of an earlier boot would be issued again.
     */
    @Test
    public void idsGrowWhenTheLogDirectoryIsLost() throws Exception {
        long previous = 0;
        for (int i = 0; i < 3; i++) {
            try (DBManager manager = boot()) {
                if (i == 0) {
                    execute(manager, "CREATE TABLE t1 (k string primary key, n int)", Collections.emptyList());
                }
                TableSpaceManager tableSpaceManager = manager.getTableSpaceManager(TableSpace.DEFAULT);
                LogSequenceNumber checkpoint = manager.getDataStorageManager()
                        .getLastcheckpointSequenceNumber(tableSpaceManager.getTableSpaceUUID());
                long tx = beginTransaction(manager, TableSpace.DEFAULT);
                // the epoch, in the high bits of the id, is above the ledger of the checkpoint
                assertTrue(tx + " must be in an epoch above ledger " + checkpoint.ledgerId,
                        (tx >>> TransactionIdAllocator.EPOCH_SHIFT) > checkpoint.ledgerId);
                assertTrue(tx + " must be greater than " + previous, tx > previous);
                insert(manager, tx, "k" + i);
                commitTransaction(manager, TableSpace.DEFAULT, tx);
                manager.checkpoint();
                previous = tx;
            }
            if (i == 1) {
                FileUtils.cleanDirectory(logsPath.toFile());
            }
        }
        try (DBManager manager = boot()) {
            assertEquals(Arrays.asList("k0", "k1", "k2"), rows(manager));
        }
    }

    /**
     * Transactions and log entries restored from a dump come from another cluster, with ids from
     * its own epochs. They are discarded when the restore finishes, so they must not move the id
     * counter of this tablespace.
     * <p>
     * This also passed before transaction ids were made unique across restarts and leader
     * changes, it guards against observing the ids of restored transactions.
     */
    @Test
    public void restoredTransactionIdsAreNotObserved() throws Exception {
        try (DBManager manager = new DBManager("localhost", new MemoryMetadataStorageManager(), new MemoryDataStorageManager(),
                new MemoryCommitLogManager(), tmpDir, null)) {
            manager.start();
            assertTrue(manager.waitForBootOfLocalTablespaces(10000));
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager(TableSpace.DEFAULT);
            long foreignTx1 = (1000L << 32) + 1;
            long foreignTx2 = (1000L << 32) + 2;
            tableSpaceManager.restoreRawDumpedTransactions(Collections.singletonList(
                    new Transaction(foreignTx1, TableSpace.DEFAULT, new CommitLogResult(new LogSequenceNumber(1000, 1), false, false))));
            tableSpaceManager.restoreRawDumpedEntryLogs(Collections.singletonList(
                    new DumpedLogEntry(new LogSequenceNumber(1000, 2), LogEntryFactory.beginTransaction(foreignTx2).serialize())));
            assertEquals(Arrays.asList(foreignTx1, foreignTx2), pendingTransactions(manager));
            tableSpaceManager.restoreFinished();
            assertEquals(Collections.emptyList(), pendingTransactions(manager));
            long tx = beginTransaction(manager, TableSpace.DEFAULT);
            assertTrue(tx + " must be below the restored ids", tx < foreignTx1);
            commitTransaction(manager, TableSpace.DEFAULT, tx);
        }
    }

    /**
     * A restore puts the ids of the source cluster in the pending transactions without observing
     * them, so the next local id can belong to a restored transaction. The BEGIN must be refused
     * before it is logged, and the following one must get the next id.
     */
    @Test
    public void beginOfAnIdPendingFromARestoreIsRefused() throws Exception {
        try (DBManager manager = new DBManager("localhost", new MemoryMetadataStorageManager(), new MemoryDataStorageManager(),
                new MemoryCommitLogManager(), tmpDir, null)) {
            manager.start();
            assertTrue(manager.waitForBootOfLocalTablespaces(10000));
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager(TableSpace.DEFAULT);
            long tx = beginTransaction(manager, TableSpace.DEFAULT);
            commitTransaction(manager, TableSpace.DEFAULT, tx);

            long restoredTx = tx + 1;
            tableSpaceManager.restoreRawDumpedTransactions(Collections.singletonList(
                    new Transaction(restoredTx, TableSpace.DEFAULT, new CommitLogResult(new LogSequenceNumber(1000, 1), false, false))));
            LogSequenceNumber before = tableSpaceManager.getLog().getLastSequenceNumber();
            StatementExecutionException error = expectThrows(StatementExecutionException.class,
                    () -> beginTransaction(manager, TableSpace.DEFAULT));
            assertTrue(error.getMessage(), error.getMessage().contains("cannot begin transaction " + restoredTx));
            assertTrue(error.getMessage(), error.getMessage().contains("already pending"));
            assertEquals(before, tableSpaceManager.getLog().getLastSequenceNumber());
            assertEquals(Collections.singletonList(restoredTx), pendingTransactions(manager));

            long next = beginTransaction(manager, TableSpace.DEFAULT);
            assertEquals(restoredTx + 1, next);
            commitTransaction(manager, TableSpace.DEFAULT, next);

            tableSpaceManager.restoreFinished();
            assertEquals(Collections.emptyList(), pendingTransactions(manager));
        }
    }

    /**
     * A corrupt entry can only push the id counter up to Long.MAX_VALUE: once recovery has seen
     * it, every BEGIN must be refused, before it is logged, instead of issuing an id that is zero
     * or negative.
     */
    @Test
    public void transactionIdCounterOverflowIsRefused() throws Exception {
        try (DBManager manager = boot()) {
            execute(manager, "CREATE TABLE t1 (k string primary key, n int)", Collections.emptyList());
            logBegin(manager, Long.MAX_VALUE, false);
        }
        try (DBManager manager = boot()) {
            // replayed and then rolled back by the new leader
            assertEquals(Collections.emptyList(), pendingTransactions(manager));
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager(TableSpace.DEFAULT);
            LogSequenceNumber before = tableSpaceManager.getLog().getLastSequenceNumber();
            for (int i = 0; i < 2; i++) {
                assertBeginIsRefused(manager);
            }
            assertEquals(Collections.emptyList(), pendingTransactions(manager));
            assertEquals(before, tableSpaceManager.getLog().getLastSequenceNumber());
        }
    }

    private static void assertBeginIsRefused(DBManager manager) {
        StatementExecutionException error = expectThrows(StatementExecutionException.class,
                () -> beginTransaction(manager, TableSpace.DEFAULT));
        assertTrue(error.getMessage(), error.getMessage().contains("transaction ids are exhausted"));
    }

    /**
     * A rollback followed by a BEGIN with the same id is consistent, as written by logs of
     * versions that reused ids, and it must still replay.
     * <p>
     * This also passed before transaction ids were made unique across restarts and leader
     * changes, it guards the replay of logs written by those versions.
     */
    @Test
    public void rollbackThenBeginWithTheSameIdReplays() throws Exception {
        long tx;
        try (DBManager manager = boot()) {
            execute(manager, "CREATE TABLE t1 (k string primary key, n int)", Collections.emptyList());
            tx = beginTransaction(manager, TableSpace.DEFAULT);
            insert(manager, tx, "a");
            TestUtils.roolbackTransaction(manager, TableSpace.DEFAULT, tx);
            logBegin(manager, tx, true);
            insert(manager, tx, "b");
            commitTransaction(manager, TableSpace.DEFAULT, tx);
            assertEquals(Arrays.asList("b"), rows(manager));
        }
        try (DBManager manager = boot()) {
            assertEquals(Arrays.asList("b"), rows(manager));
        }
    }
}
