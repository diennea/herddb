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
import static herddb.core.TestUtils.scan;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import herddb.log.CommitLog;
import herddb.log.CommitLogManager;
import herddb.log.CommitLogResult;
import herddb.log.LogEntry;
import herddb.log.LogEntryType;
import herddb.log.LogNotAvailableException;
import herddb.log.LogSequenceNumber;
import herddb.mem.MemoryCommitLogManager;
import herddb.mem.MemoryDataStorageManager;
import herddb.mem.MemoryMetadataStorageManager;
import herddb.model.DataScanner;
import herddb.model.StatementEvaluationContext;
import herddb.model.Transaction;
import herddb.model.TransactionContext;
import herddb.model.commands.CreateTableSpaceStatement;
import herddb.utils.DataAccessor;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;
import java.util.function.Predicate;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * A failure rolling back one abandoned transaction, such as the log refusing its ROLLBACK, must not
 * keep the activator from rolling back the other ones: it used to escape the pass, which ended for
 * that tablespace and for every tablespace after it, on every pass for as long as the failure lasted.
 */
public class AbandonedTransactionRollbackLogFailureTest {

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    /**
     * Throws synchronously from log() for the entries matching a predicate, without writing them.
     */
    private static final class RefusingCommitLogManager extends CommitLogManager {

        private final CommitLogManager delegate = new MemoryCommitLogManager();
        volatile Predicate<LogEntry> refuse = (entry) -> false;

        @Override
        public CommitLog createCommitLog(String tableSpaceUUID, String tablespaceName, String localNodeId) throws LogNotAvailableException {
            CommitLog log = delegate.createCommitLog(tableSpaceUUID, tablespaceName, localNodeId);
            return new CommitLog() {
                @Override
                public CommitLogResult log(LogEntry entry, boolean synch) throws LogNotAvailableException {
                    if (refuse.test(entry)) {
                        throw new LogNotAvailableException("the log refuses the entry (simulated)");
                    }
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

    private static int valueOf(DBManager manager, int k) throws Exception {
        try (DataScanner scan = scan(manager, "SELECT v FROM tblspace1.t WHERE k=?", Collections.singletonList(k))) {
            List<DataAccessor> rows = scan.consume();
            assertEquals(1, rows.size());
            return ((Number) rows.get(0).get("v")).intValue();
        }
    }

    /**
     * Two abandoned transactions, and the log refuses the first ROLLBACK the activator writes: the
     * other transaction is rolled back all the same, in the same pass, and the refused one, left as
     * it was, is rolled back by the next pass once the log accepts the entry.
     */
    @Test
    public void refusedRollbackDoesNotStopThePass() throws Exception {
        RefusingCommitLogManager commitLogManager = new RefusingCommitLogManager();
        try (DBManager manager = new DBManager("localhost",
                new MemoryMetadataStorageManager(),
                new MemoryDataStorageManager(),
                commitLogManager,
                folder.newFolder("tmp").toPath(), null)) {
            manager.start();
            manager.executeStatement(new CreateTableSpaceStatement("tblspace1", Collections.singleton("localhost"), "localhost", 1, 0, 0),
                    StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
            assertTrue(manager.waitForTablespace("tblspace1", 10000));
            execute(manager, "CREATE TABLE tblspace1.t (k int primary key, v int)", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(1,1)", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(2,2)", Collections.emptyList());
            AbandonedTransactionRollbackLockTest.pauseActivator(manager);
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
            long tx1 = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "UPDATE tblspace1.t SET v=10 WHERE k=1", Collections.emptyList(), new TransactionContext(tx1));
            long tx2 = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "UPDATE tblspace1.t SET v=20 WHERE k=2", Collections.emptyList(), new TransactionContext(tx2));

            AtomicLong refused = new AtomicLong();
            commitLogManager.refuse = (entry) -> entry.type == LogEntryType.ROLLBACKTRANSACTION
                    && refused.compareAndSet(0, entry.transactionId);
            manager.setAbandonedTransactionsTimeout(TimeUnit.HOURS.toMillis(1));
            tableSpaceManager.getTransaction(tx1).lastActivityTs = 0;
            tableSpaceManager.getTransaction(tx2).lastActivityTs = 0;
            tableSpaceManager.processAbandonedTransactions();

            assertNotEquals("no ROLLBACK refused", 0, refused.get());
            long other = refused.get() == tx1 ? tx2 : tx1;
            assertNull("the pass stopped at the refused ROLLBACK", tableSpaceManager.getTransaction(other));
            Transaction transaction = tableSpaceManager.getTransaction(refused.get());
            assertNotNull(transaction);
            assertFalse("the claim of the refused ROLLBACK has not been given back", transaction.isCompletionClaimed());
            assertEquals(1, transaction.getLocksOnTable("t").size());

            // the log has not failed, the tablespace goes on
            assertFalse(tableSpaceManager.isFailed());
            tableSpaceManager.processAbandonedTransactions();
            assertNull(tableSpaceManager.getTransaction(refused.get()));
            assertEquals(1, valueOf(manager, 1));
            assertEquals(2, valueOf(manager, 2));
        }
    }
}
