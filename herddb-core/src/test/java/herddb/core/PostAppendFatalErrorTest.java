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
import static herddb.core.TestUtils.scan;
import static herddb.utils.TestUtils.expectThrows;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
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
import herddb.model.TransactionContext;
import herddb.model.commands.CreateTableSpaceStatement;
import herddb.server.ServerConfiguration;
import herddb.storage.DataStorageManagerException;
import herddb.utils.DataAccessor;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Function;
import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * A fatal error thrown after an entry has been written to the log, but before the stage that
 * applies it has been chained to the write, must stop the node and fail the tablespace: it must
 * never end up as a plain failure of the statement, which would release the locks of the statement
 * with the entry in the log and not in memory, let a checkpoint record a log position past the
 * entry, and let a retry write the entry twice.
 * <p>
 * The error is thrown by the future returned by the log, when the engine chains the apply to it: on
 * JDK 8 an Error thrown by the executor, "unable to create new native thread" for instance, escapes
 * that call; any allocation there can also fail when the heap is exhausted.
 * </p>
 */
public class PostAppendFatalErrorTest {

    private static final String TABLESPACE = "tblspace1";

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    /**
     * The type of the next entry whose future throws, or -1.
     */
    private static volatile short armedType = -1;

    /**
     * True if the armed entry is written but its write is reported as failed by a fatal error,
     * false if the future of the write throws when a stage is chained to it.
     */
    private static volatile boolean armedWriteFailure;

    private DBManager current;

    @After
    public void closeNode() throws Exception {
        armedType = -1;
        armedWriteFailure = false;
        if (current != null) {
            current.close();
        }
    }

    /**
     * Throws, when the engine chains a stage to it, the error the executor throws on JDK 8.
     */
    private static final class ThrowingFuture extends CompletableFuture<LogSequenceNumber> {

        @Override
        public <U> CompletableFuture<U> thenApplyAsync(Function<? super LogSequenceNumber, ? extends U> fn, Executor executor) {
            throw new OutOfMemoryError("unable to create new native thread (simulated)");
        }

        @Override
        public <U> CompletableFuture<U> handleAsync(BiFunction<? super LogSequenceNumber, Throwable, ? extends U> fn, Executor executor) {
            throw new OutOfMemoryError("unable to create new native thread (simulated)");
        }
    }

    private static final class InjectingCommitLogManager extends CommitLogManager {

        private final CommitLogManager delegate;

        InjectingCommitLogManager(CommitLogManager delegate) {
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
        public CommitLog createCommitLog(String uuid, String name, String node) throws LogNotAvailableException {
            CommitLog log = delegate.createCommitLog(uuid, name, node);
            return new CommitLog() {
                @Override
                public CommitLogResult log(LogEntry entry, boolean synch) throws LogNotAvailableException {
                    CommitLogResult res = log.log(entry, synch);
                    if (entry.type == armedType) {
                        armedType = -1;
                        // the entry is in the log
                        LogSequenceNumber lsn = res.getLogSequenceNumber();
                        if (armedWriteFailure) {
                            CompletableFuture<LogSequenceNumber> written = new CompletableFuture<>();
                            written.completeExceptionally(new OutOfMemoryError("Java heap space (simulated)"));
                            return new CommitLogResult(written, false, synch);
                        }
                        ThrowingFuture written = new ThrowingFuture();
                        written.complete(lsn);
                        return new CommitLogResult(written, false, synch);
                    }
                    return res;
                }

                @Override
                public void recovery(LogSequenceNumber from, BiConsumer<LogSequenceNumber, LogEntry> consumer, boolean fencing) throws LogNotAvailableException {
                    log.recovery(from, consumer, fencing);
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
                public boolean isReplayable() {
                    return log.isReplayable();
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

    private DBManager startManager(Path base) throws Exception {
        DBManager manager = new DBManager("localhost",
                new FileMetadataStorageManager(base.resolve("metadata")),
                new FileDataStorageManager(base.resolve("data")),
                new InjectingCommitLogManager(new FileCommitLogManager(base.resolve("logs"))),
                base.resolve("tmp"), null, new ServerConfiguration(), null);
        current = manager;
        manager.start();
        assertTrue(manager.waitForBootOfLocalTablespaces(10000));
        return manager;
    }

    private DBManager startNewTableSpace(Path base) throws Exception {
        DBManager manager = startManager(base);
        manager.executeStatement(new CreateTableSpaceStatement(TABLESPACE, Collections.singleton("localhost"), "localhost", 1, 0, 0),
                StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
        assertTrue(manager.waitForTablespace(TABLESPACE, 10000));
        execute(manager, "CREATE TABLE tblspace1.t (k int primary key)", Collections.emptyList());
        executeUpdate(manager, "INSERT INTO tblspace1.t (k) values(1)", Collections.emptyList());
        // a restarted tablespace replays the log from here
        manager.checkpoint();
        return manager;
    }

    /**
     * Restarts the node, as the process is meant to be restarted after a fatal error.
     */
    private DBManager restartNode(DBManager manager, Path base) throws Exception {
        current = null;
        manager.close();
        DBManager restarted = startManager(base);
        assertTrue("the tablespace must boot again from its log", restarted.waitForTablespace(TABLESPACE, 10000));
        return restarted;
    }

    private static List<Integer> rows(DBManager manager) throws Exception {
        try (DataScanner scan = scan(manager, "SELECT k FROM tblspace1.t ORDER BY k", Collections.emptyList())) {
            List<Integer> result = new ArrayList<>();
            for (DataAccessor row : scan.consume()) {
                result.add((Integer) row.get("k"));
            }
            return result;
        }
    }

    private static void assertStoppedAndFailed(DBManager manager, TableSpaceManager tableSpace) {
        assertTrue("the node must be stopped by the fatal error", manager.isFatal());
        assertTrue(manager.getFatalError() instanceof OutOfMemoryError);
        assertTrue("the tablespace must be failed", tableSpace.isFailed());
        // no checkpoint can record a log position past the entry
        expectThrows(DataStorageManagerException.class, manager::checkpoint);
    }

    @Test
    public void insert() throws Exception {
        Path base = folder.newFolder().toPath();
        DBManager manager = startNewTableSpace(base);
        TableSpaceManager tableSpace = manager.getTableSpaceManager(TABLESPACE);
        armedType = LogEntryType.INSERT;
        expectThrows(Throwable.class, () -> executeUpdate(manager, "INSERT INTO tblspace1.t (k) values(5)", Collections.emptyList()));
        assertStoppedAndFailed(manager, tableSpace);
        // a retry is refused, nothing more is written to the log
        expectThrows(Throwable.class, () -> executeUpdate(manager, "INSERT INTO tblspace1.t (k) values(5)", Collections.emptyList()));

        DBManager restarted = restartNode(manager, base);
        assertEquals(Arrays.asList(1, 5), rows(restarted));
    }

    @Test
    public void commit() throws Exception {
        Path base = folder.newFolder().toPath();
        DBManager manager = startNewTableSpace(base);
        TableSpaceManager tableSpace = manager.getTableSpaceManager(TABLESPACE);
        long tx = beginTransaction(manager, TABLESPACE);
        executeUpdate(manager, "INSERT INTO tblspace1.t (k) values(7)", Collections.emptyList(), new TransactionContext(tx));
        armedType = LogEntryType.COMMITTRANSACTION;
        expectThrows(Throwable.class, () -> commitTransaction(manager, TABLESPACE, tx));
        assertStoppedAndFailed(manager, tableSpace);
        expectThrows(Throwable.class, () -> executeUpdate(manager, "INSERT INTO tblspace1.t (k) values(7)", Collections.emptyList()));

        DBManager restarted = restartNode(manager, base);
        assertEquals(Arrays.asList(1, 7), rows(restarted));
    }

    /**
     * The write of a COMMIT is reported as failed by a fatal error: the transaction must still be
     * rolled back in memory, releasing its locks, after the node has been stopped.
     */
    @Test
    public void commitWriteFailedByFatalError() throws Exception {
        Path base = folder.newFolder().toPath();
        DBManager manager = startNewTableSpace(base);
        TableSpaceManager tableSpace = manager.getTableSpaceManager(TABLESPACE);
        long tx = beginTransaction(manager, TABLESPACE);
        executeUpdate(manager, "INSERT INTO tblspace1.t (k) values(7)", Collections.emptyList(), new TransactionContext(tx));
        armedWriteFailure = true;
        armedType = LogEntryType.COMMITTRANSACTION;
        expectThrows(Throwable.class, () -> commitTransaction(manager, TABLESPACE, tx));
        assertStoppedAndFailed(manager, tableSpace);
        assertNull("the transaction must be rolled back in memory", tableSpace.getTransaction(tx));

        DBManager restarted = restartNode(manager, base);
        // the COMMIT reached the log before its write was reported as failed
        assertEquals(Arrays.asList(1, 7), rows(restarted));
    }
}
