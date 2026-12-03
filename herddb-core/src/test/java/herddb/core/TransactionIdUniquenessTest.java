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
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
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

    private void init() throws Exception {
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

    @Test
    public void transactionIdFloorForEpoch() {
        assertEquals(0, TableSpaceManager.transactionIdFloorForEpoch(0));
        assertEquals(1L << 32, TableSpaceManager.transactionIdFloorForEpoch(1));
        assertEquals(12345L << 32, TableSpaceManager.transactionIdFloorForEpoch(12345));
        long maxFloor = TableSpaceManager.transactionIdFloorForEpoch(Integer.MAX_VALUE);
        assertEquals((long) Integer.MAX_VALUE << 32, maxFloor);
        assertTrue(maxFloor > 0);
        // there is still room for 2^32 - 1 ids above the floor of the largest epoch
        assertTrue(maxFloor + 0xFFFFFFFFL > 0);
        assertEquals(Integer.MAX_VALUE, TableSpaceManager.MAX_EPOCH_FOR_TRANSACTION_ID_FLOOR);
        // 63 bit ledger ids cannot be shifted, no floor
        assertEquals(0, TableSpaceManager.transactionIdFloorForEpoch((long) Integer.MAX_VALUE + 1));
        assertEquals(0, TableSpaceManager.transactionIdFloorForEpoch(Long.MAX_VALUE));
        assertEquals(0, TableSpaceManager.transactionIdFloorForEpoch(-1));
    }

    /**
     * Client A holds a transaction across a restart, which rolls it back. Client B begins a new
     * transaction after the restart. A's stale id must not resolve to B's transaction.
     */
    @Test
    public void staleTransactionIdAfterRestartDoesNotJoinAnotherTransaction() throws Exception {
        init();
        long txA;
        try (DBManager manager = boot()) {
            execute(manager, "CREATE TABLE t1 (k string primary key, n int)", Collections.emptyList());
            txA = beginTransaction(manager, TableSpace.DEFAULT);
            executeUpdate(manager, "INSERT INTO t1 (k,n) VALUES('A-1', 1)", Collections.emptyList(), new TransactionContext(txA));
        }
        try (DBManager manager = boot()) {
            assertEquals(Collections.emptyList(), pendingTransactions(manager));
            long txB = beginTransaction(manager, TableSpace.DEFAULT);
            assertTrue("new id " + txB + " must be greater than the id of the previous boot " + txA, txB > txA);
            executeUpdate(manager, "INSERT INTO t1 (k,n) VALUES('B-1', 1)", Collections.emptyList(), new TransactionContext(txB));

            // client A goes on with its stale id
            try {
                executeUpdate(manager, "INSERT INTO t1 (k,n) VALUES('A-2', 2)", Collections.emptyList(), new TransactionContext(txA));
                fail("statement in a transaction lost at restart must fail");
            } catch (StatementExecutionException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains(Long.toString(txA)));
            }
            try {
                commitTransaction(manager, TableSpace.DEFAULT, txA);
                fail("commit of a transaction lost at restart must fail");
            } catch (StatementExecutionException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains("no such transaction " + txA));
            }

            // B is untouched and commits only its own work
            assertEquals(Collections.singletonList(txB), pendingTransactions(manager));
            executeUpdate(manager, "INSERT INTO t1 (k,n) VALUES('B-2', 2)", Collections.emptyList(), new TransactionContext(txB));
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
        init();
        long oldTx1;
        long oldTx2;
        try (DBManager manager = boot()) {
            execute(manager, "CREATE TABLE t1 (k string primary key, n int)", Collections.emptyList());
            oldTx1 = beginTransaction(manager, TableSpace.DEFAULT);
            executeUpdate(manager, "INSERT INTO t1 (k,n) VALUES('old-tx1', 1)", Collections.emptyList(), new TransactionContext(oldTx1));
            // oldTx1 is saved in the checkpoint as a pending transaction
            manager.checkpoint();
            oldTx2 = beginTransaction(manager, TableSpace.DEFAULT);
            executeUpdate(manager, "INSERT INTO t1 (k,n) VALUES('old-tx2', 2)", Collections.emptyList(), new TransactionContext(oldTx2));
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
            executeUpdate(manager, "INSERT INTO t1 (k,n) VALUES('new-tx1', 1)", Collections.emptyList(), new TransactionContext(newTx1));
            executeUpdate(manager, "INSERT INTO t1 (k,n) VALUES('new-tx2', 2)", Collections.emptyList(), new TransactionContext(newTx2));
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
        init();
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
        init();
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
        init();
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
     * The memory commit log, used in tests, also gives a greater epoch to every leadership of a
     * tablespace, when the same manager is used for the next boot.
     */
    @Test
    public void memoryCommitLogEpochGrows() throws Exception {
        MemoryCommitLogManager logManager = new MemoryCommitLogManager();
        long previous = -1;
        for (int i = 0; i < 3; i++) {
            try (CommitLog log = logManager.createCommitLog("uuid1", "ts1", "node1")) {
                log.startWriting(1);
                long epoch = log.getCurrentLedgerId();
                assertTrue(epoch + " must be greater than " + previous, epoch > previous);
                previous = epoch;
            }
        }
        assertEquals(2, previous);
        try (CommitLog log = logManager.createCommitLog("uuid2", "ts2", "node1")) {
            log.startWriting(1);
            assertEquals(0, log.getCurrentLedgerId());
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
        init();
        long tx;
        try (DBManager manager = boot()) {
            execute(manager, "CREATE TABLE t1 (k string primary key, n int)", Collections.emptyList());
            tx = beginTransaction(manager, TableSpace.DEFAULT);
            executeUpdate(manager, "INSERT INTO t1 (k,n) VALUES('a', 1)", Collections.emptyList(), new TransactionContext(tx));
            // a second BEGIN with the same id, as an id reused by a previous version would produce;
            // it is not applied here, so this manager keeps the first transaction in memory
            logBegin(manager, tx, false);
            executeUpdate(manager, "INSERT INTO t1 (k,n) VALUES('b', 1)", Collections.emptyList(), new TransactionContext(tx));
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
        init();
        long tx;
        try (DBManager manager = boot()) {
            execute(manager, "CREATE TABLE t1 (k string primary key, n int)", Collections.emptyList());
            tx = beginTransaction(manager, TableSpace.DEFAULT);
            logBegin(manager, tx, false);
            executeUpdate(manager, "INSERT INTO t1 (k,n) VALUES('a', 1)", Collections.emptyList(), new TransactionContext(tx));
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
        init();
        long previous = 0;
        for (int i = 0; i < 3; i++) {
            try (DBManager manager = boot()) {
                if (i == 0) {
                    execute(manager, "CREATE TABLE t1 (k string primary key, n int)", Collections.emptyList());
                }
                TableSpaceManager tableSpaceManager = manager.getTableSpaceManager(TableSpace.DEFAULT);
                LogSequenceNumber checkpoint = manager.getDataStorageManager()
                        .getLastcheckpointSequenceNumber(tableSpaceManager.getTableSpaceUUID());
                assertTrue(tableSpaceManager.getLog().getCurrentLedgerId() > checkpoint.ledgerId);
                long tx = beginTransaction(manager, TableSpace.DEFAULT);
                assertTrue(tx + " must be greater than " + previous, tx > previous);
                executeUpdate(manager, "INSERT INTO t1 (k,n) VALUES('k" + i + "', 1)", Collections.emptyList(), new TransactionContext(tx));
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
     */
    @Test
    public void restoredTransactionIdsAreNotObserved() throws Exception {
        try (DBManager manager = new DBManager("localhost", new MemoryMetadataStorageManager(), new MemoryDataStorageManager(),
                new MemoryCommitLogManager(), folder.newFolder("tmp").toPath(), null)) {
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
     * A corrupt entry can only push the id counter up to Long.MAX_VALUE: the next BEGIN must be
     * refused, before it is logged, instead of issuing an id that is zero or negative. The
     * counter must stay exhausted afterwards: entries of transactions begun earlier, still
     * running, must not bring it back down to ids that were already issued.
     */
    @Test
    public void transactionIdCounterOverflowIsRefused() throws Exception {
        init();
        try (DBManager manager = boot()) {
            execute(manager, "CREATE TABLE t1 (k string primary key, n int)", Collections.emptyList());
            long pending = beginTransaction(manager, TableSpace.DEFAULT);
            long committed = beginTransaction(manager, TableSpace.DEFAULT);
            commitTransaction(manager, TableSpace.DEFAULT, committed);
            logBegin(manager, Long.MAX_VALUE, true);
            TestUtils.roolbackTransaction(manager, TableSpace.DEFAULT, Long.MAX_VALUE);
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager(TableSpace.DEFAULT);
            LogSequenceNumber before = tableSpaceManager.getLog().getLastSequenceNumber();
            for (int i = 0; i < 2; i++) {
                assertBeginIsRefused(manager);
            }
            assertEquals(Arrays.asList(pending), pendingTransactions(manager));
            assertEquals(before, tableSpaceManager.getLog().getLastSequenceNumber());

            // entries of the transaction that is still running carry an id that was issued before
            // the counter was exhausted, applying them must not lower the counter
            executeUpdate(manager, "INSERT INTO t1 (k,n) VALUES('a', 1)", Collections.emptyList(), new TransactionContext(pending));
            commitTransaction(manager, TableSpace.DEFAULT, pending);
            assertEquals(Arrays.asList("a"), rows(manager));
            before = tableSpaceManager.getLog().getLastSequenceNumber();
            for (int i = 0; i < 2; i++) {
                assertBeginIsRefused(manager);
            }
            assertEquals(Collections.emptyList(), pendingTransactions(manager));
            assertEquals(before, tableSpaceManager.getLog().getLastSequenceNumber());
        }
    }

    private static void assertBeginIsRefused(DBManager manager) throws Exception {
        try {
            long tx = beginTransaction(manager, TableSpace.DEFAULT);
            fail("transaction ids are exhausted, the begin must be refused, issued " + tx);
        } catch (StatementExecutionException expected) {
            assertTrue(expected.getMessage(), expected.getMessage().contains("transaction ids are exhausted"));
        }
    }

    /**
     * A rollback followed by a BEGIN with the same id is consistent, as written by logs of
     * versions that reused ids, and it must still replay.
     */
    @Test
    public void rollbackThenBeginWithTheSameIdReplays() throws Exception {
        init();
        long tx;
        try (DBManager manager = boot()) {
            execute(manager, "CREATE TABLE t1 (k string primary key, n int)", Collections.emptyList());
            tx = beginTransaction(manager, TableSpace.DEFAULT);
            executeUpdate(manager, "INSERT INTO t1 (k,n) VALUES('a', 1)", Collections.emptyList(), new TransactionContext(tx));
            TestUtils.roolbackTransaction(manager, TableSpace.DEFAULT, tx);
            logBegin(manager, tx, true);
            executeUpdate(manager, "INSERT INTO t1 (k,n) VALUES('b', 1)", Collections.emptyList(), new TransactionContext(tx));
            commitTransaction(manager, TableSpace.DEFAULT, tx);
            assertEquals(Arrays.asList("b"), rows(manager));
        }
        try (DBManager manager = boot()) {
            assertEquals(Arrays.asList("b"), rows(manager));
            assertNotNull(manager.getTableSpaceManager(TableSpace.DEFAULT));
        }
    }
}
