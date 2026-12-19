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
import static herddb.utils.TestUtils.expectThrows;
import static herddb.utils.TestUtils.isExceptionPresentInChain;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import herddb.file.FileCommitLogManager;
import herddb.file.FileMetadataStorageManager;
import herddb.log.LogEntry;
import herddb.log.LogEntryType;
import herddb.model.DataScanner;
import herddb.model.NotLeaderException;
import herddb.model.OutcomeUnknownException;
import herddb.model.StatementEvaluationContext;
import herddb.model.TableSpaceFailedException;
import herddb.model.TransactionContext;
import herddb.model.commands.CreateTableSpaceStatement;
import herddb.server.ServerConfiguration;
import herddb.storage.DataStorageManagerException;
import herddb.utils.DataAccessor;
import herddb.utils.SystemInstrumentation;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * A failure that happens after an entry has been written to the log (the log is written first, the
 * memory changed afterwards) must fail the tablespace, so that it is restarted and rebuilds its
 * memory from the log, and must be reported as an {@link OutcomeUnknownException}. Until the restart
 * the tablespace writes nothing more to its log, refusing every statement with a
 * {@link TableSpaceFailedException}.
 * <p>
 * The activator, which restarts a failed tablespace, is paused while each failure is observed.
 * </p>
 */
public class PostAppendFailureTest {

    private static final String TABLESPACE = "tblspace1";

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private Path metadataPath;
    private Path dataPath;
    private Path logsPath;
    private Path tmpPath;
    private FailureInjectingDataStorageManager dataStorageManager;
    private boolean requireFsync;
    /**
     * The running node, closed at the end of each test.
     */
    private DBManager current;

    @After
    public void closeNode() throws Exception {
        SystemInstrumentation.clear();
        if (current != null) {
            current.close();
        }
    }

    private DBManager startManager() throws Exception {
        ServerConfiguration configuration = new ServerConfiguration();
        configuration.set(ServerConfiguration.PROPERTY_WRITELOCK_TIMEOUT, 2);
        configuration.set(ServerConfiguration.PROPERTY_READLOCK_TIMEOUT, 2);
        dataStorageManager = new FailureInjectingDataStorageManager(dataPath);
        FileCommitLogManager logManager = new FileCommitLogManager(logsPath,
                ServerConfiguration.PROPERTY_MAX_LOG_FILE_SIZE_DEFAULT,
                ServerConfiguration.PROPERTY_MAX_UNSYNCHED_BATCH_DEFAULT,
                ServerConfiguration.PROPERTY_MAX_UNSYNCHED_BATCH_BYTES_DEFAULT,
                ServerConfiguration.PROPERTY_MAX_SYNC_TIME_DEFAULT,
                requireFsync,
                false,
                ServerConfiguration.PROPERTY_DEFERRED_SYNC_PERIOD_DEFAULT,
                NullStatsLogger.INSTANCE);
        DBManager manager = new DBManager("localhost",
                new FileMetadataStorageManager(metadataPath),
                dataStorageManager,
                logManager,
                tmpPath, null, configuration, null);
        current = manager;
        manager.start();
        assertTrue(manager.waitForBootOfLocalTablespaces(10000));
        return manager;
    }

    private DBManager startNewTableSpace() throws Exception {
        metadataPath = folder.newFolder("metadata").toPath();
        dataPath = folder.newFolder("data").toPath();
        logsPath = folder.newFolder("logs").toPath();
        tmpPath = folder.newFolder("tmp").toPath();
        DBManager manager = startManager();
        manager.executeStatement(new CreateTableSpaceStatement(TABLESPACE, Collections.singleton("localhost"), "localhost", 1, 0, 0),
                StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
        assertTrue(manager.waitForTablespace(TABLESPACE, 10000));
        execute(manager, "CREATE TABLE tblspace1.t (k int primary key, v int)", Collections.emptyList());
        for (int i = 1; i <= 3; i++) {
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(?,?)", Arrays.asList(i, i));
        }
        // a restarted tablespace replays the log from here
        manager.checkpoint();
        return manager;
    }

    private DBManager restartNode(DBManager manager) throws Exception {
        current = null;
        manager.close();
        DBManager restarted = startManager();
        assertTrue("the tablespace must boot again from its log", restarted.waitForTablespace(TABLESPACE, 10000));
        return restarted;
    }

    private static List<String> rows(DBManager manager) throws Exception {
        try (DataScanner scan = scan(manager, "SELECT k, v FROM tblspace1.t ORDER BY k", Collections.emptyList())) {
            List<String> result = new ArrayList<>();
            for (DataAccessor row : scan.consume()) {
                result.add(row.get("k") + "=" + row.get("v"));
            }
            return result;
        }
    }

    /**
     * Makes the given instrumentation point throw, once, the first time its arguments match.
     */
    private static void failOnce(String point, Predicate<Object[]> when) {
        AtomicBoolean armed = new AtomicBoolean(true);
        SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener(point) {
            @Override
            public void acceptSingle(Object... args) {
                if (when.test(args) && armed.compareAndSet(true, false)) {
                    throw new IllegalStateException("simulated failure at " + point);
                }
            }
        });
    }

    private static Predicate<Object[]> entryOfType(short type) {
        return args -> ((LogEntry) args[1]).type == type;
    }

    /**
     * Pauses the activator, and waits for it to be parked: a pause takes effect only once the pass
     * the activator may be waiting for has run.
     */
    private static void pauseActivator(DBManager manager) throws Exception {
        manager.setActivatorPauseStatus(true);
        manager.triggerActivator(ActivatorRunRequest.NOOP);
        String name = "hdb-" + manager.getNodeId() + "-activator";
        herddb.utils.TestUtils.waitForCondition(() -> {
            for (Map.Entry<Thread, StackTraceElement[]> thread : Thread.getAllStackTraces().entrySet()) {
                if (thread.getKey().getName().equals(name)
                        && Arrays.stream(thread.getValue()).anyMatch(frame -> frame.getMethodName().equals("awaitUninterruptibly"))) {
                    return true;
                }
            }
            return false;
        }, herddb.utils.TestUtils.NOOP, 30);
    }

    /**
     * Resumes the activator and waits for it to restart the failed tablespace.
     */
    private static TableSpaceManager awaitRestart(DBManager manager, TableSpaceManager failed) throws Exception {
        assertTrue(failed.isFailed());
        manager.setActivatorPauseStatus(false);
        herddb.utils.TestUtils.waitForCondition(() -> {
            TableSpaceManager current = manager.getTableSpaceManager(TABLESPACE);
            return current != null && current != failed && !current.isFailed() && current.isLeader();
        }, herddb.utils.TestUtils.NOOP, 30);
        return manager.getTableSpaceManager(TABLESPACE);
    }

    private static void assertRefusedUntilRestart(DBManager manager, String statement) {
        TableSpaceFailedException refused = expectThrows(TableSpaceFailedException.class,
                () -> executeUpdate(manager, statement, Collections.emptyList()));
        // retried by every client, as for a change of leader
        assertTrue(refused instanceof NotLeaderException);
    }

    /**
     * A failed tablespace refuses every write before validating it against its memory, which may
     * differ from its log: the client gets a refusal, retried once the tablespace is back, instead
     * of an error, or a result, that the log may not justify. Reads still work.
     */
    @Test
    public void failedTableSpaceRefusesWritesBeforeValidatingThem() throws Exception {
        DBManager manager = startNewTableSpace();
        pauseActivator(manager);
        TableSpaceManager tsm = manager.getTableSpaceManager(TABLESPACE);
        tsm.setFailed("simulated failure", null);
        // a duplicate key, by the memory
        assertRefusedUntilRestart(manager, "INSERT INTO tblspace1.t (k,v) values(1,1)");
        // no record to change, by the memory
        assertRefusedUntilRestart(manager, "UPDATE tblspace1.t SET v=10 WHERE k=10");
        assertRefusedUntilRestart(manager, "DELETE FROM tblspace1.t WHERE k=10");
        assertRefusedUntilRestart(manager, "INSERT INTO tblspace1.t (k,v) values (1,1),(5,5)");
        assertRefusedUntilRestart(manager, "UPDATE tblspace1.t SET k=k+10 WHERE k=10");
        expectThrows(TableSpaceFailedException.class, () -> beginTransaction(manager, TABLESPACE));
        assertEquals(Arrays.asList("1=1", "2=2", "3=3"), rows(manager));

        awaitRestart(manager, tsm);
        assertEquals(0, executeUpdate(manager, "UPDATE tblspace1.t SET v=10 WHERE k=10", Collections.emptyList()).getUpdateCount());
        executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(5,5)", Collections.emptyList());
        assertEquals(Arrays.asList("1=1", "2=2", "3=3", "5=5"), rows(manager));
    }

    @Test
    public void insertApplyFailure() throws Exception {
        DBManager manager = startNewTableSpace();
        pauseActivator(manager);
        TableSpaceManager tsm = manager.getTableSpaceManager(TABLESPACE);
        failOnce("tableSpaceApplyAfterAppend", args -> args[1].toString().startsWith("INSERT"));
        OutcomeUnknownException error = expectThrows(OutcomeUnknownException.class,
                () -> executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(5,5)", Collections.emptyList()));
        assertTrue(error.getMessage(), error.getMessage().contains("will be restarted from its log"));
        assertTrue(tsm.isFailed());
        // a retry is refused, nothing is written: the log holds the INSERT only once
        assertRefusedUntilRestart(manager, "INSERT INTO tblspace1.t (k,v) values(5,5)");

        awaitRestart(manager, tsm);
        assertEquals(Arrays.asList("1=1", "2=2", "3=3", "5=5"), rows(manager));
        executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(6,6)", Collections.emptyList());
        DBManager restarted = restartNode(manager);
        assertEquals(Arrays.asList("1=1", "2=2", "3=3", "5=5", "6=6"), rows(restarted));
    }

    @Test
    public void updateApplyFailure() throws Exception {
        DBManager manager = startNewTableSpace();
        pauseActivator(manager);
        TableSpaceManager tsm = manager.getTableSpaceManager(TABLESPACE);
        failOnce("tableApplyEntry", entryOfType(LogEntryType.UPDATE));
        expectThrows(OutcomeUnknownException.class,
                () -> executeUpdate(manager, "UPDATE tblspace1.t SET v=20 WHERE k=2", Collections.emptyList()));
        assertTrue(tsm.isFailed());
        assertRefusedUntilRestart(manager, "UPDATE tblspace1.t SET v=30 WHERE k=3");

        awaitRestart(manager, tsm);
        assertEquals(Arrays.asList("1=1", "2=20", "3=3"), rows(manager));
        DBManager restarted = restartNode(manager);
        assertEquals(Arrays.asList("1=1", "2=20", "3=3"), rows(restarted));
    }

    @Test
    public void deleteApplyFailure() throws Exception {
        DBManager manager = startNewTableSpace();
        pauseActivator(manager);
        TableSpaceManager tsm = manager.getTableSpaceManager(TABLESPACE);
        failOnce("tableApplyEntry", entryOfType(LogEntryType.DELETE));
        expectThrows(OutcomeUnknownException.class,
                () -> executeUpdate(manager, "DELETE FROM tblspace1.t WHERE k=3", Collections.emptyList()));
        assertTrue(tsm.isFailed());
        assertRefusedUntilRestart(manager, "DELETE FROM tblspace1.t WHERE k=3");

        awaitRestart(manager, tsm);
        assertEquals(Arrays.asList("1=1", "2=2"), rows(manager));
    }

    /**
     * An UPDATE of several records outside of a transaction, written as an internal transaction.
     */
    @Test
    public void multiRowApplyFailure() throws Exception {
        DBManager manager = startNewTableSpace();
        pauseActivator(manager);
        TableSpaceManager tsm = manager.getTableSpaceManager(TABLESPACE);
        failOnce("tableSpaceApplyAfterAppend", args -> args[1].toString().contains("internal transaction"));
        expectThrows(OutcomeUnknownException.class,
                () -> executeUpdate(manager, "UPDATE tblspace1.t SET v=v+10", Collections.emptyList()));
        assertTrue(tsm.isFailed());

        awaitRestart(manager, tsm);
        assertEquals(Arrays.asList("1=11", "2=12", "3=13"), rows(manager));
    }

    /**
     * An UPDATE of several records inside a transaction: the second change fails to apply, after the
     * first one has been applied, and all of them are in the log.
     */
    @Test
    public void multiRowInTransactionApplyFailure() throws Exception {
        DBManager manager = startNewTableSpace();
        pauseActivator(manager);
        TableSpaceManager tsm = manager.getTableSpaceManager(TABLESPACE);
        long tx = beginTransaction(manager, TABLESPACE);
        AtomicInteger updates = new AtomicInteger();
        failOnce("tableApplyEntry", args -> ((LogEntry) args[1]).type == LogEntryType.UPDATE && updates.incrementAndGet() == 2);
        expectThrows(OutcomeUnknownException.class,
                () -> executeUpdate(manager, "UPDATE tblspace1.t SET v=v+10", Collections.emptyList(), new TransactionContext(tx)));
        assertTrue(tsm.isFailed());
        // the COMMIT would make a replay apply every change: it is refused
        TableSpaceFailedException refused = expectThrows(TableSpaceFailedException.class, () -> commitTransaction(manager, TABLESPACE, tx));
        assertTrue(refused instanceof NotLeaderException);

        TableSpaceManager restarted = awaitRestart(manager, tsm);
        // never committed: rolled back when the tablespace starts again
        assertNull(restarted.getTransaction(tx));
        assertEquals(Arrays.asList("1=1", "2=2", "3=3"), rows(manager));
        executeUpdate(manager, "UPDATE tblspace1.t SET v=v+100", Collections.emptyList());
        assertEquals(Arrays.asList("1=101", "2=102", "3=103"), rows(manager));
    }

    @Test
    public void truncateApplyFailure() throws Exception {
        DBManager manager = startNewTableSpace();
        pauseActivator(manager);
        TableSpaceManager tsm = manager.getTableSpaceManager(TABLESPACE);
        failOnce("tableApplyEntry", entryOfType(LogEntryType.TRUNCATE_TABLE));
        expectThrows(OutcomeUnknownException.class,
                () -> executeUpdate(manager, "TRUNCATE TABLE tblspace1.t", Collections.emptyList()));
        assertTrue(tsm.isFailed());

        awaitRestart(manager, tsm);
        assertEquals(Collections.emptyList(), rows(manager));
        DBManager restarted = restartNode(manager);
        assertEquals(Collections.emptyList(), rows(restarted));
    }

    /**
     * Writing the metadata of the tablespace fails in the apply of a CREATE TABLE.
     */
    @Test
    public void createTableApplyFailure() throws Exception {
        DBManager manager = startNewTableSpace();
        pauseActivator(manager);
        TableSpaceManager tsm = manager.getTableSpaceManager(TABLESPACE);
        dataStorageManager.failWriteTables = true;
        try {
            expectThrows(OutcomeUnknownException.class,
                    () -> execute(manager, "CREATE TABLE tblspace1.t2 (k int primary key)", Collections.emptyList()));
        } finally {
            dataStorageManager.failWriteTables = false;
        }
        assertTrue(tsm.isFailed());
        assertRefusedUntilRestart(manager, "CREATE TABLE tblspace1.t5 (k int primary key)");

        TableSpaceManager restarted = awaitRestart(manager, tsm);
        assertNotNull(restarted.getTableManager("t2"));
        executeUpdate(manager, "INSERT INTO tblspace1.t2 (k) values(1)", Collections.emptyList());
        DBManager node = restartNode(manager);
        assertNotNull(node.getTableSpaceManager(TABLESPACE).getTableManager("t2"));
    }

    /**
     * A CREATE TABLE with an index writes two entries: the apply of the second one fails.
     */
    @Test
    public void createTableWithIndexApplyFailure() throws Exception {
        DBManager manager = startNewTableSpace();
        pauseActivator(manager);
        TableSpaceManager tsm = manager.getTableSpaceManager(TABLESPACE);
        failOnce("tableSpaceApplyEntry", entryOfType(LogEntryType.CREATE_INDEX));
        expectThrows(OutcomeUnknownException.class,
                () -> execute(manager, "CREATE TABLE tblspace1.t4 (k int primary key, v int, INDEX iv(v))", Collections.emptyList()));
        assertTrue(tsm.isFailed());

        TableSpaceManager restarted = awaitRestart(manager, tsm);
        assertNotNull(restarted.getTableManager("t4"));
        assertNotNull(restarted.getIndexesOnTable("t4").get("iv"));
    }

    /**
     * Writing the metadata of the tablespace fails in the apply of the COMMIT of a transaction that
     * changed records and created a table, after the changes of the records have been applied.
     */
    @Test
    public void commitApplyFailure() throws Exception {
        DBManager manager = startNewTableSpace();
        pauseActivator(manager);
        TableSpaceManager tsm = manager.getTableSpaceManager(TABLESPACE);
        long tx = beginTransaction(manager, TABLESPACE);
        executeUpdate(manager, "UPDATE tblspace1.t SET v=10 WHERE k=1", Collections.emptyList(), new TransactionContext(tx));
        execute(manager, "CREATE TABLE tblspace1.t3 (k int primary key)", Collections.emptyList(), new TransactionContext(tx));
        dataStorageManager.failWriteTables = true;
        try {
            expectThrows(OutcomeUnknownException.class, () -> commitTransaction(manager, TABLESPACE, tx));
        } finally {
            dataStorageManager.failWriteTables = false;
        }
        assertTrue(tsm.isFailed());
        assertRefusedUntilRestart(manager, "UPDATE tblspace1.t SET v=20 WHERE k=2");

        TableSpaceManager restarted = awaitRestart(manager, tsm);
        // the COMMIT is in the log: the restart applies it as a whole, and forgets the transaction
        assertNull(restarted.getTransaction(tx));
        assertNotNull(restarted.getTableManager("t3"));
        assertEquals(Arrays.asList("1=10", "2=2", "3=3"), rows(manager));
        // the locks of the transaction are gone
        executeUpdate(manager, "UPDATE tblspace1.t SET v=11 WHERE k=1", Collections.emptyList());
        assertEquals(Arrays.asList("1=11", "2=2", "3=3"), rows(manager));
    }

    /**
     * The COMMIT of a transaction that changed two tables fails while applying the changes of one of
     * them.
     */
    @Test
    public void commitTableApplyFailure() throws Exception {
        DBManager manager = startNewTableSpace();
        execute(manager, "CREATE TABLE tblspace1.t2 (k int primary key, v int)", Collections.emptyList());
        pauseActivator(manager);
        TableSpaceManager tsm = manager.getTableSpaceManager(TABLESPACE);
        long tx = beginTransaction(manager, TABLESPACE);
        executeUpdate(manager, "UPDATE tblspace1.t SET v=10 WHERE k=1", Collections.emptyList(), new TransactionContext(tx));
        executeUpdate(manager, "INSERT INTO tblspace1.t2 (k,v) values(1,1)", Collections.emptyList(), new TransactionContext(tx));
        AtomicInteger tables = new AtomicInteger();
        AtomicReference<Throwable> checkpointOutcome = new AtomicReference<>();
        Thread[] checkpoint = new Thread[1];
        SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener("tableApplyCommit") {
            @Override
            public void acceptSingle(Object... args) throws Exception {
                // the second table: the first one has been committed already
                if (tables.incrementAndGet() == 2) {
                    // a checkpoint of the table, waiting for the checkpoint lock held by the COMMIT,
                    // must find the tablespace failed once it gets the lock
                    AbstractTableManager table = tsm.getTableManager((String) args[1]);
                    checkpoint[0] = new Thread(() -> {
                        try {
                            table.checkpoint(false);
                            checkpointOutcome.set(new AssertionError("checkpoint written"));
                        } catch (Throwable t) {
                            checkpointOutcome.set(t);
                        }
                    });
                    checkpoint[0].start();
                    herddb.utils.TestUtils.waitForCondition(() -> checkpoint[0].getState() == Thread.State.TIMED_WAITING
                            || checkpoint[0].getState() == Thread.State.WAITING, herddb.utils.TestUtils.NOOP, 30);
                    throw new IllegalStateException("simulated failure committing " + args[1]);
                }
            }
        });
        expectThrows(OutcomeUnknownException.class, () -> commitTransaction(manager, TABLESPACE, tx));
        assertTrue(tsm.isFailed());
        checkpoint[0].join();
        assertTrue("the checkpoint must be refused: " + checkpointOutcome.get(),
                checkpointOutcome.get() instanceof DataStorageManagerException
                        && checkpointOutcome.get().getMessage().contains("refused"));

        awaitRestart(manager, tsm);
        assertEquals(Arrays.asList("1=10", "2=2", "3=3"), rows(manager));
        try (DataScanner scan = scan(manager, "SELECT k FROM tblspace1.t2", Collections.emptyList())) {
            assertEquals(1, scan.consume().size());
        }
    }

    @Test
    public void beginApplyFailure() throws Exception {
        DBManager manager = startNewTableSpace();
        pauseActivator(manager);
        TableSpaceManager tsm = manager.getTableSpaceManager(TABLESPACE);
        failOnce("tableSpaceApplyEntry", entryOfType(LogEntryType.BEGINTRANSACTION));
        expectThrows(OutcomeUnknownException.class, () -> beginTransaction(manager, TABLESPACE));
        assertTrue(tsm.isFailed());
        expectThrows(TableSpaceFailedException.class, () -> beginTransaction(manager, TABLESPACE));

        awaitRestart(manager, tsm);
        long tx = beginTransaction(manager, TABLESPACE);
        executeUpdate(manager, "UPDATE tblspace1.t SET v=10 WHERE k=1", Collections.emptyList(), new TransactionContext(tx));
        commitTransaction(manager, TABLESPACE, tx);
        assertEquals(Arrays.asList("1=10", "2=2", "3=3"), rows(manager));
    }

    /**
     * The ROLLBACK of a transaction without schema changes is applied on callbacksExecutor.
     */
    @Test
    public void rollbackApplyFailure() throws Exception {
        DBManager manager = startNewTableSpace();
        pauseActivator(manager);
        TableSpaceManager tsm = manager.getTableSpaceManager(TABLESPACE);
        long tx = beginTransaction(manager, TABLESPACE);
        executeUpdate(manager, "UPDATE tblspace1.t SET v=10 WHERE k=1", Collections.emptyList(), new TransactionContext(tx));
        failOnce("tableSpaceApplyEntry", entryOfType(LogEntryType.ROLLBACKTRANSACTION));
        expectThrows(OutcomeUnknownException.class, () -> roolbackTransaction(manager, TABLESPACE, tx));
        assertTrue(tsm.isFailed());

        TableSpaceManager restarted = awaitRestart(manager, tsm);
        assertNull(restarted.getTransaction(tx));
        executeUpdate(manager, "UPDATE tblspace1.t SET v=11 WHERE k=1", Collections.emptyList());
        assertEquals(Arrays.asList("1=11", "2=2", "3=3"), rows(manager));
    }

    /**
     * The apply of an INSERT never runs: the executor refuses it once the entry is in the log.
     */
    @Test
    public void applyRefusedByTheExecutor() throws Exception {
        DBManager manager = startNewTableSpace();
        pauseActivator(manager);
        TableSpaceManager tsm = manager.getTableSpaceManager(TABLESPACE);
        ((ExecutorService) manager.getCallbacksExecutor()).shutdown();
        OutcomeUnknownException error = expectThrows(OutcomeUnknownException.class,
                () -> executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(5,5)", Collections.emptyList()));
        assertTrue(isExceptionPresentInChain(error, RejectedExecutionException.class));
        assertTrue(tsm.isFailed());
        assertRefusedUntilRestart(manager, "INSERT INTO tblspace1.t (k,v) values(5,5)");

        // the executor cannot be restarted: the node is
        DBManager restarted = restartNode(manager);
        assertEquals(Arrays.asList("1=1", "2=2", "3=3", "5=5"), rows(restarted));
    }

    /**
     * The log reports the write of an INSERT as failed, after writing it: the fsync fails.
     */
    @Test
    public void failedSyncWriteIsOutcomeUnknown() throws Exception {
        requireFsync = true;
        DBManager manager = startNewTableSpace();
        pauseActivator(manager);
        TableSpaceManager tsm = manager.getTableSpaceManager(TABLESPACE);
        AtomicBoolean armed = new AtomicBoolean(true);
        SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener("fileCommitLogFsync") {
            @Override
            public void acceptSingle(Object... args) throws Exception {
                if (armed.compareAndSet(true, false)) {
                    throw new IOException("simulated fsync failure");
                }
            }
        });
        expectThrows(OutcomeUnknownException.class,
                () -> executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(5,5)", Collections.emptyList()));
        assertTrue(tsm.isFailed());
        assertRefusedUntilRestart(manager, "INSERT INTO tblspace1.t (k,v) values(6,6)");

        awaitRestart(manager, tsm);
        // the INSERT reached the file before the fsync failed
        assertEquals(Arrays.asList("1=1", "2=2", "3=3", "5=5"), rows(manager));
    }

    /**
     * The apply of the COMMIT of a transaction changing only records never runs: the executor refuses
     * it once the entry is in the log. The transaction is still registered, with its locks and its
     * completion claim.
     */
    @Test
    public void commitRefusedByTheExecutor() throws Exception {
        DBManager manager = startNewTableSpace();
        pauseActivator(manager);
        TableSpaceManager tsm = manager.getTableSpaceManager(TABLESPACE);
        long tx = beginTransaction(manager, TABLESPACE);
        executeUpdate(manager, "UPDATE tblspace1.t SET v=10 WHERE k=1", Collections.emptyList(), new TransactionContext(tx));
        ((ExecutorService) manager.getCallbacksExecutor()).shutdown();
        OutcomeUnknownException error = expectThrows(OutcomeUnknownException.class, () -> commitTransaction(manager, TABLESPACE, tx));
        assertTrue(isExceptionPresentInChain(error, RejectedExecutionException.class));
        assertTrue(tsm.isFailed());

        // the executor cannot be restarted: the node is
        DBManager restarted = restartNode(manager);
        assertNull(restarted.getTableSpaceManager(TABLESPACE).getTransaction(tx));
        assertEquals(Arrays.asList("1=10", "2=2", "3=3"), rows(restarted));
    }

    /**
     * A DROP TABLE of a table with an index writes two entries: the apply of the second one fails,
     * after the index has been dropped.
     */
    @Test
    public void dropTableHalfDone() throws Exception {
        DBManager manager = startNewTableSpace();
        execute(manager, "CREATE INDEX iv ON tblspace1.t(v)", Collections.emptyList());
        pauseActivator(manager);
        TableSpaceManager tsm = manager.getTableSpaceManager(TABLESPACE);
        failOnce("tableSpaceApplyEntry", entryOfType(LogEntryType.DROP_TABLE));
        expectThrows(OutcomeUnknownException.class, () -> execute(manager, "DROP TABLE tblspace1.t", Collections.emptyList()));
        assertTrue(tsm.isFailed());
        assertRefusedUntilRestart(manager, "INSERT INTO tblspace1.t (k,v) values(5,5)");

        TableSpaceManager restarted = awaitRestart(manager, tsm);
        assertNull(restarted.getTableManager("t"));
        assertNull(restarted.getIndexesOnTable("t"));
        DBManager node = restartNode(manager);
        assertNull(node.getTableSpaceManager(TABLESPACE).getTableManager("t"));
        execute(node, "CREATE TABLE tblspace1.t (k int primary key, v int)", Collections.emptyList());
        assertEquals(Collections.emptyList(), rows(node));
    }

    /**
     * The apply of an INSERT fails half way: the record is in a page, but not in the primary key
     * index. The memory left half changed is never checkpointed, and the restart rebuilds it from the
     * log.
     */
    @Test
    public void insertHalfApplied() throws Exception {
        DBManager manager = startNewTableSpace();
        pauseActivator(manager);
        TableSpaceManager tsm = manager.getTableSpaceManager(TABLESPACE);
        failOnce("tableApplyInsertBeforeKeyToPage", args -> true);
        expectThrows(OutcomeUnknownException.class,
                () -> executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(5,5)", Collections.emptyList()));
        assertTrue(tsm.isFailed());
        DataStorageManagerException refused = expectThrows(DataStorageManagerException.class, () -> tsm.checkpoint(false, false, false));
        assertTrue(refused.getMessage(), refused.getMessage().contains("refused"));

        awaitRestart(manager, tsm);
        assertEquals(Arrays.asList("1=1", "2=2", "3=3", "5=5"), rows(manager));
        manager.checkpoint();
        DBManager restarted = restartNode(manager);
        assertEquals(Arrays.asList("1=1", "2=2", "3=3", "5=5"), rows(restarted));
        executeUpdate(restarted, "UPDATE tblspace1.t SET v=50 WHERE k=5", Collections.emptyList());
        assertEquals(Arrays.asList("1=1", "2=2", "3=3", "5=50"), rows(restarted));
    }

    /**
     * An INSERT of several records outside of a transaction runs in an internal transaction: the
     * tablespace fails after the first record has been written, the second one is refused, and the
     * statement has had no effect, so it can be retried.
     */
    @Test
    public void multiRowInsertRefusedAfterTheFirstRecord() throws Exception {
        DBManager manager = startNewTableSpace();
        pauseActivator(manager);
        TableSpaceManager tsm = manager.getTableSpaceManager(TABLESPACE);
        AtomicInteger statements = new AtomicInteger();
        SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener("tableAwareStatementLocked") {
            @Override
            public void acceptSingle(Object... args) {
                if (statements.incrementAndGet() == 2) {
                    tsm.setFailed("simulated failure", null);
                }
            }
        });
        expectThrows(TableSpaceFailedException.class,
                () -> executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values (5,5),(6,6)", Collections.emptyList()));
        assertEquals(2, statements.get());
        assertEquals(Arrays.asList("1=1", "2=2", "3=3"), rows(manager));

        awaitRestart(manager, tsm);
        assertEquals(Arrays.asList("1=1", "2=2", "3=3"), rows(manager));
        assertEquals(2, executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values (5,5),(6,6)", Collections.emptyList()).getUpdateCount());
        DBManager restarted = restartNode(manager);
        assertEquals(Arrays.asList("1=1", "2=2", "3=3", "5=5", "6=6"), rows(restarted));
    }

    /**
     * The apply of the second record of an INSERT of several records fails, after it has been
     * written to the log: the outcome of that record is unknown, but the internal transaction is
     * never committed, so the statement has had no effect, and it is reported as a refusal.
     */
    @Test
    public void multiRowInsertApplyFailureBeforeTheCommit() throws Exception {
        DBManager manager = startNewTableSpace();
        pauseActivator(manager);
        TableSpaceManager tsm = manager.getTableSpaceManager(TABLESPACE);
        AtomicInteger inserts = new AtomicInteger();
        failOnce("tableApplyEntry", args -> ((LogEntry) args[1]).type == LogEntryType.INSERT && inserts.incrementAndGet() == 2);
        TableSpaceFailedException refused = expectThrows(TableSpaceFailedException.class,
                () -> executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values (5,5),(6,6)", Collections.emptyList()));
        assertTrue(refused.getMessage(), refused.getMessage().contains("no effect"));
        assertTrue(tsm.isFailed());

        TableSpaceManager restarted = awaitRestart(manager, tsm);
        // never committed: rolled back when the tablespace starts again
        assertTrue(restarted.getOpenTransactions().isEmpty());
        assertEquals(Arrays.asList("1=1", "2=2", "3=3"), rows(manager));
        DBManager restartedNode = restartNode(manager);
        assertEquals(Arrays.asList("1=1", "2=2", "3=3"), rows(restartedNode));
    }

    /**
     * The COMMIT of the internal transaction of an INSERT of several records fails after being
     * written to the log: the outcome is unknown, and the restart applies every record, once.
     */
    @Test
    public void multiRowInsertCommitApplyFailure() throws Exception {
        DBManager manager = startNewTableSpace();
        pauseActivator(manager);
        TableSpaceManager tsm = manager.getTableSpaceManager(TABLESPACE);
        failOnce("tableSpaceApplyEntry", entryOfType(LogEntryType.COMMITTRANSACTION));
        expectThrows(OutcomeUnknownException.class,
                () -> executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values (5,5),(6,6)", Collections.emptyList()));
        assertTrue(tsm.isFailed());
        assertRefusedUntilRestart(manager, "INSERT INTO tblspace1.t (k,v) values (5,5),(6,6)");

        awaitRestart(manager, tsm);
        assertEquals(Arrays.asList("1=1", "2=2", "3=3", "5=5", "6=6"), rows(manager));
        DBManager restarted = restartNode(manager);
        assertEquals(Arrays.asList("1=1", "2=2", "3=3", "5=5", "6=6"), rows(restarted));
    }
}
