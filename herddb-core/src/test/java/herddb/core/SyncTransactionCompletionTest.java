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
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import herddb.file.FileCommitLogManager;
import herddb.file.FileDataStorageManager;
import herddb.file.FileMetadataStorageManager;
import herddb.log.CommitLog;
import herddb.log.CommitLogManager;
import herddb.log.CommitLogResult;
import herddb.log.LogEntry;
import herddb.log.LogEntryType;
import herddb.log.LogNotAvailableException;
import herddb.log.LogSequenceNumber;
import herddb.model.DataScanner;
import herddb.model.StatementEvaluationContext;
import herddb.model.StatementExecutionException;
import herddb.model.TransactionContext;
import herddb.model.commands.CreateTableSpaceStatement;
import herddb.server.ServerConfiguration;
import java.nio.file.Path;
import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BiConsumer;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * COMMIT, ROLLBACK and BEGIN completed on the calling thread (by ALTER TABLE in a transaction, by
 * DDL statements and scans with an implicit transaction): an interrupt while waiting for the log
 * write must not be lost, and a transaction with activities still pending must be refused at once
 * when the caller holds the tablespace write lock, instead of being waited for.
 */
public class SyncTransactionCompletionTest {

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private final ExecutorService executor = Executors.newSingleThreadExecutor();

    /**
     * When set, the write of entries of this type never completes, until the test completes it.
     */
    private volatile Integer blockEntryType;
    private final CountDownLatch blockedEntryWritten = new CountDownLatch(1);
    private final CompletableFuture<LogSequenceNumber> blockedWrite = new CompletableFuture<>();

    @After
    public void cleanup() {
        blockedWrite.completeExceptionally(new Exception("test finished"));
        executor.shutdownNow();
    }

    private final class BlockingCommitLogManager extends CommitLogManager {

        private final CommitLogManager delegate;

        BlockingCommitLogManager(CommitLogManager delegate) {
            this.delegate = delegate;
        }

        @Override
        public void start() throws LogNotAvailableException {
            delegate.start();
        }

        @Override
        public void close() {
            delegate.close();
        }

        @Override
        public CommitLog createCommitLog(String tableSpaceUUID, String tablespaceName, String localNodeId) throws LogNotAvailableException {
            CommitLog log = delegate.createCommitLog(tableSpaceUUID, tablespaceName, localNodeId);
            return new CommitLog() {
                @Override
                public CommitLogResult log(LogEntry entry, boolean synch) throws LogNotAvailableException {
                    Integer type = blockEntryType;
                    if (type != null && entry.type == type) {
                        blockedEntryWritten.countDown();
                        return new CommitLogResult(blockedWrite, false, true);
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

    private DBManager startNewTableSpace() throws Exception {
        Path metadataPath = folder.newFolder().toPath();
        Path dataPath = folder.newFolder().toPath();
        Path logsPath = folder.newFolder().toPath();
        Path tmpPath = folder.newFolder().toPath();
        DBManager manager = new DBManager("localhost",
                new FileMetadataStorageManager(metadataPath),
                new FileDataStorageManager(dataPath),
                new BlockingCommitLogManager(new FileCommitLogManager(logsPath)),
                tmpPath, null, new ServerConfiguration(), null);
        manager.start();
        manager.executeStatement(new CreateTableSpaceStatement("tblspace1", Collections.singleton("localhost"), "localhost", 1, 0, 0),
                StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
        assertTrue(manager.waitForTablespace("tblspace1", 10000));
        execute(manager, "CREATE TABLE tblspace1.t (k int primary key, v int)", Collections.emptyList());
        executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(1,1)", Collections.emptyList());
        return manager;
    }

    /**
     * ALTER TABLE in a transaction commits it on its own thread: an interrupt while waiting for the
     * write of the COMMIT fails the statement, rolls the transaction back in memory, fails the
     * tablespace (the outcome of the write is unknown) and leaves the interrupt status set.
     */
    @Test
    public void interruptWhileWaitingForTheCommitIsKept() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "UPDATE tblspace1.t SET v=2 WHERE k=1", Collections.emptyList(), new TransactionContext(tx));
            blockEntryType = (int) LogEntryType.COMMITTRANSACTION;
            Thread[] alterThread = new Thread[1];
            Future<Boolean> interrupted = executor.submit(() -> {
                alterThread[0] = Thread.currentThread();
                try {
                    execute(manager, "ALTER TABLE tblspace1.t ADD COLUMN c int", Collections.emptyList(), new TransactionContext(tx));
                    fail("the ALTER TABLE was expected to fail");
                } catch (StatementExecutionException expected) {
                }
                return Thread.interrupted();
            });
            assertTrue(blockedEntryWritten.await(30, TimeUnit.SECONDS));
            alterThread[0].interrupt();
            assertTrue("the interrupt status was lost", interrupted.get(30, TimeUnit.SECONDS));
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
            assertNull(tableSpaceManager.getTransaction(tx));
            assertTrue(tableSpaceManager.isFailed());
        }
    }

    /**
     * The same for the BEGIN of the implicit transaction of a scan taking locks.
     * <p>
     * DBManager logs the failure of the scan on the same thread; under surefire, whose capture of the
     * console clears the interrupt status of the thread writing to it, that log would hide the
     * result, so it is silenced here.
     */
    @Test
    public void interruptWhileWaitingForTheBeginIsKept() throws Exception {
        Logger dbManagerLogger = Logger.getLogger(DBManager.class.getName());
        Level level = dbManagerLogger.getLevel();
        dbManagerLogger.setLevel(Level.OFF);
        try (DBManager manager = startNewTableSpace()) {
            blockEntryType = (int) LogEntryType.BEGINTRANSACTION;
            Thread[] scanThread = new Thread[1];
            Future<Boolean> interrupted = executor.submit(() -> {
                scanThread[0] = Thread.currentThread();
                try (DataScanner scanner = scan(manager, "SELECT * FROM tblspace1.t WHERE k=1 FOR UPDATE", Collections.emptyList(),
                        TransactionContext.AUTOTRANSACTION_TRANSACTION)) {
                    fail("the scan was expected to fail");
                } catch (StatementExecutionException | LogNotAvailableException expected) {
                }
                return Thread.interrupted();
            });
            assertTrue(blockedEntryWritten.await(30, TimeUnit.SECONDS));
            scanThread[0].interrupt();
            assertTrue("the interrupt status was lost", interrupted.get(30, TimeUnit.SECONDS));
        } finally {
            dbManagerLogger.setLevel(level);
        }
    }

    /**
     * An open scanner holds the transaction until it is closed. ALTER TABLE in that transaction holds
     * the tablespace write lock while it commits the transaction: waiting for the scanner would block
     * the whole tablespace, and forever if the scanner belongs to the same client, so the statement
     * is refused at once and the transaction stays usable.
     */
    @Test
    public void alterTableRefusedWhileTheTransactionHasAnOpenScanner() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "UPDATE tblspace1.t SET v=2 WHERE k=1", Collections.emptyList(), new TransactionContext(tx));
            try (DataScanner scanner = scan(manager, "SELECT * FROM tblspace1.t", Collections.emptyList(), new TransactionContext(tx))) {
                Future<?> alter = executor.submit(() -> {
                    execute(manager, "ALTER TABLE tblspace1.t ADD COLUMN c int", Collections.emptyList(), new TransactionContext(tx));
                    return null;
                });
                try {
                    alter.get(30, TimeUnit.SECONDS);
                    fail("the ALTER TABLE was expected to be refused");
                } catch (java.util.concurrent.ExecutionException expected) {
                    assertTrue(String.valueOf(expected.getCause()), expected.getCause() instanceof StatementExecutionException);
                    assertTrue(expected.getCause().getMessage(), expected.getCause().getMessage().contains("pending activities"));
                } catch (TimeoutException hung) {
                    // let the ALTER TABLE complete before failing
                    scanner.close();
                    alter.get(30, TimeUnit.SECONDS);
                    fail("the ALTER TABLE waited for the open scanner holding the tablespace write lock");
                }
            }
            // the transaction is still there, with its change, and can now be completed by ALTER TABLE
            execute(manager, "ALTER TABLE tblspace1.t ADD COLUMN c int", Collections.emptyList(), new TransactionContext(tx));
            assertNull(manager.getTableSpaceManager("tblspace1").getTransaction(tx));
            try (DataScanner scanner = scan(manager, "SELECT v FROM tblspace1.t WHERE k=1", Collections.emptyList())) {
                assertEquals(2, scanner.consume().get(0).get("v"));
            }
        }
    }
}
