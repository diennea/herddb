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

package herddb.client;

import static herddb.core.TestUtils.newServerConfigurationWithAutoPort;
import static herddb.utils.TestUtils.expectThrows;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import herddb.client.impl.OutcomeUnknownException;
import herddb.client.impl.RetryRequestException;
import herddb.core.ActivatorRunRequest;
import herddb.core.DBManager;
import herddb.core.TableSpaceManager;
import herddb.log.LogEntry;
import herddb.log.LogEntryType;
import herddb.model.TableSpace;
import herddb.model.TransactionContext;
import herddb.server.Server;
import herddb.server.ServerConfiguration;
import herddb.server.StaticClientSideMetadataProvider;
import herddb.utils.SystemInstrumentation;
import herddb.utils.TestUtils;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.After;
import org.junit.Assume;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

/**
 * How a client sees the failure of a tablespace: a statement refused because the tablespace has
 * failed is retried until the tablespace has been restarted, while a statement whose outcome is
 * unknown, since it failed after being written to the log, is never retried.
 * <p>
 * Every test runs both through a real socket, which exercises the error flags of the protocol, and
 * in local mode, where the client calls the server directly, without marshalling anything.
 * </p>
 */
@RunWith(Parameterized.class)
public class TableSpaceFailureClientTest {

    private static final String TABLESPACE = TableSpace.DEFAULT;

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> modes() {
        return Arrays.asList(new Object[]{"network"}, new Object[]{"local"});
    }

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private final boolean localMode;
    private Server server;
    private HDBClient client;
    private HDBConnection connection;
    private final ExecutorService executor = Executors.newSingleThreadExecutor();

    public TableSpaceFailureClientTest(String mode) {
        this.localMode = "local".equals(mode);
    }

    @After
    public void close() throws Exception {
        SystemInstrumentation.clear();
        executor.shutdownNow();
        if (connection != null) {
            connection.close();
        }
        if (client != null) {
            client.close();
        }
        if (server != null) {
            server.close();
        }
    }

    private DBManager start() throws Exception {
        // a file commit log: a failed tablespace is restarted from it
        server = new Server(newServerConfigurationWithAutoPort(folder.newFolder().toPath())
                .set(ServerConfiguration.PROPERTY_MODE, ServerConfiguration.PROPERTY_MODE_STANDALONE)
                // how long the planner waits for a tablespace that is not there
                .set(ServerConfiguration.PROPERTY_PLANNER_WAITFORTABLESPACE_TIMEOUT, 5000));
        server.start();
        server.waitForStandaloneBoot();
        ClientConfiguration clientConfiguration = new ClientConfiguration(folder.newFolder().toPath())
                .set(ClientConfiguration.PROPERTY_OPERATION_RETRY_DELAY, 100);
        if (localMode) {
            clientConfiguration.set(ClientConfiguration.PROPERTY_MODE, ClientConfiguration.PROPERTY_MODE_LOCAL);
        } else {
            clientConfiguration.set(ClientConfiguration.PROPERTY_MODE, ClientConfiguration.PROPERTY_MODE_STANDALONE);
            // never the in-JVM transport: through a socket
            clientConfiguration.set(ClientConfiguration.PROPERTY_CLIENT_CONNECT_LOCALVM_SERVER, false);
        }
        client = new HDBClient(clientConfiguration);
        client.setClientSideMetadataProvider(new StaticClientSideMetadataProvider(server));
        connection = client.openConnection();
        assertTrue(connection.waitForTableSpace(TABLESPACE, 30000));
        update("CREATE TABLE t (k int primary key, v int)");
        for (int i = 1; i <= 3; i++) {
            update("INSERT INTO t (k,v) values(" + i + "," + i + ")");
        }
        DBManager manager = server.getManager();
        // a restarted tablespace replays the log from here
        manager.checkpoint();
        return manager;
    }

    private DMLResult update(String sql) throws Exception {
        return connection.executeUpdate(TABLESPACE, sql, TransactionContext.NOTRANSACTION_ID, false, false, Collections.emptyList());
    }

    private List<String> rows() throws Exception {
        try (ScanResultSet scan = connection.executeScan(TABLESPACE, "SELECT k, v FROM t ORDER BY k", false, Collections.emptyList(),
                TransactionContext.NOTRANSACTION_ID, -1, 100, false)) {
            List<String> result = new ArrayList<>();
            for (Map<String, Object> row : scan.consume()) {
                result.add(row.get("k") + "=" + row.get("v"));
            }
            return result;
        }
    }

    /**
     * Counts the DML statements that reach the tablespace, retries included.
     */
    private static AtomicInteger countStatements() {
        AtomicInteger count = new AtomicInteger();
        SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener("tableAwareStatementLocked") {
            @Override
            public void acceptSingle(Object... args) {
                count.incrementAndGet();
            }
        });
        return count;
    }

    /**
     * Pauses the activator, so that a failed tablespace is not restarted, and waits for it to be
     * parked: a pause takes effect only once the pass the activator may be waiting for has run.
     */
    private static void pauseActivator(DBManager manager) throws Exception {
        manager.setActivatorPauseStatus(true);
        manager.triggerActivator(ActivatorRunRequest.NOOP);
        String name = "hdb-" + manager.getNodeId() + "-activator";
        TestUtils.waitForCondition(() -> {
            for (Map.Entry<Thread, StackTraceElement[]> thread : Thread.getAllStackTraces().entrySet()) {
                if (thread.getKey().getName().equals(name)
                        && Arrays.stream(thread.getValue()).anyMatch(frame -> frame.getMethodName().equals("awaitUninterruptibly"))) {
                    return true;
                }
            }
            return false;
        }, TestUtils.NOOP, 30);
    }

    /**
     * Resumes the activator and waits for it to restart the failed tablespace.
     */
    private static void awaitRestart(DBManager manager, TableSpaceManager failed) throws Exception {
        assertTrue(failed.isFailed());
        manager.setActivatorPauseStatus(false);
        TestUtils.waitForCondition(() -> {
            TableSpaceManager current = manager.getTableSpaceManager(TABLESPACE);
            return current != null && current != failed && !current.isFailed() && current.isLeader();
        }, TestUtils.NOOP, 30);
    }

    /**
     * Fails the tablespace, and keeps it failed until {@link #awaitRestart}.
     */
    private static TableSpaceManager failTableSpace(DBManager manager) throws Exception {
        pauseActivator(manager);
        TableSpaceManager tableSpaceManager = manager.getTableSpaceManager(TABLESPACE);
        tableSpaceManager.setFailed("simulated failure", null);
        return tableSpaceManager;
    }

    /**
     * Gives a refused request the time to be retried a few times, and checks that it is still
     * waiting: had it not been retried, it would have failed at once.
     */
    private static void assertStillRetrying(Future<?> request) throws Exception {
        Thread.sleep(1000);
        assertFalse("the request must be retried until the tablespace is back", request.isDone());
    }

    @Test
    public void dmlRefusedByFailedTableSpaceIsRetried() throws Exception {
        DBManager manager = start();
        TableSpaceManager failed = failTableSpace(manager);
        Future<DMLResult> insert = executor.submit(() -> update("INSERT INTO t (k,v) values(4,4)"));
        assertStillRetrying(insert);

        awaitRestart(manager, failed);
        assertEquals(1, insert.get(30, TimeUnit.SECONDS).updateCount);
        assertEquals(Arrays.asList("1=1", "2=2", "3=3", "4=4"), rows());
    }

    @Test
    public void beginRefusedByFailedTableSpaceIsRetried() throws Exception {
        DBManager manager = start();
        TableSpaceManager failed = failTableSpace(manager);
        Future<Long> begin = executor.submit(() -> connection.beginTransaction(TABLESPACE));
        assertStillRetrying(begin);

        awaitRestart(manager, failed);
        long tx = begin.get(30, TimeUnit.SECONDS);
        assertTrue(tx > 0);
        connection.executeUpdate(TABLESPACE, "UPDATE t SET v=10 WHERE k=1", tx, false, false, Collections.emptyList());
        connection.commitTransaction(TABLESPACE, tx);
        assertEquals(Arrays.asList("1=10", "2=2", "3=3"), rows());
    }

    @Test
    public void batchRefusedAtFirstStatementIsRetried() throws Exception {
        DBManager manager = start();
        TableSpaceManager failed = failTableSpace(manager);
        Future<List<DMLResult>> batch = executor.submit(() -> connection.executeUpdates(TABLESPACE, "UPDATE t SET v=v+10 WHERE k=?",
                TransactionContext.NOTRANSACTION_ID, false, false, Arrays.asList(Arrays.asList(1), Arrays.asList(2))));
        assertStillRetrying(batch);

        awaitRestart(manager, failed);
        assertEquals(2, batch.get(30, TimeUnit.SECONDS).size());
        assertEquals(Arrays.asList("1=11", "2=12", "3=3"), rows());
    }

    /**
     * A batch refused once its first statement has been executed is not retried: the retry would
     * execute that statement twice.
     */
    @Test
    public void batchRefusedAfterFirstStatementIsNotRetried() throws Exception {
        DBManager manager = start();
        pauseActivator(manager);
        TableSpaceManager tableSpaceManager = manager.getTableSpaceManager(TABLESPACE);
        AtomicInteger statements = new AtomicInteger();
        SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener("tableAwareStatementLocked") {
            @Override
            public void acceptSingle(Object... args) {
                if (statements.incrementAndGet() == 2) {
                    tableSpaceManager.setFailed("simulated failure", null);
                }
            }
        });
        Future<List<DMLResult>> batch = executor.submit(() -> connection.executeUpdates(TABLESPACE, "UPDATE t SET v=v+10 WHERE k=?",
                TransactionContext.NOTRANSACTION_ID, false, false, Arrays.asList(Arrays.asList(1), Arrays.asList(2))));
        // a retried batch would wait for the restart of the tablespace, which is paused
        ExecutionException failure = expectThrows(ExecutionException.class, () -> batch.get(30, TimeUnit.SECONDS));
        assertTrue(failure.getCause().toString(), failure.getCause() instanceof HDBException);
        HDBException error = (HDBException) failure.getCause();
        assertFalse(error.toString(), error instanceof RetryRequestException);
        assertFalse(error.toString(), error instanceof OutcomeUnknownException);
        assertTrue(error.toString(), error.getMessage().contains("TableSpaceFailedException"));
        assertEquals(2, statements.get());

        awaitRestart(manager, tableSpaceManager);
        assertEquals(Arrays.asList("1=11", "2=2", "3=3"), rows());
    }

    @Test
    public void applyFailureGivesOutcomeUnknownAndIsNotRetried() throws Exception {
        DBManager manager = start();
        pauseActivator(manager);
        TableSpaceManager tableSpaceManager = manager.getTableSpaceManager(TABLESPACE);
        AtomicInteger statements = countStatements();
        AtomicBoolean armed = new AtomicBoolean(true);
        SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener("tableApplyEntry") {
            @Override
            public void acceptSingle(Object... args) {
                if (((LogEntry) args[1]).type == LogEntryType.UPDATE && armed.compareAndSet(true, false)) {
                    throw new IllegalStateException("simulated apply failure");
                }
            }
        });
        OutcomeUnknownException error = expectThrows(OutcomeUnknownException.class, () -> update("UPDATE t SET v=v+10 WHERE k=1"));
        assertNotNull(error.getMessage());
        assertEquals("never retried", 1, statements.get());
        assertTrue(tableSpaceManager.isFailed());

        // the change is in the log: the restarted tablespace has it, once
        awaitRestart(manager, tableSpaceManager);
        assertEquals(1, statements.get());
        assertEquals(Arrays.asList("1=11", "2=2", "3=3"), rows());
    }

    /**
     * An INSERT of several records refused once its first record has been written: the records run
     * in an internal transaction, never committed, so the statement has had no effect, and it is
     * retried as a whole once the tablespace is back, applying every record once.
     */
    @Test
    public void multiRowInsertRefusedAfterFirstRecordIsRetried() throws Exception {
        DBManager manager = start();
        pauseActivator(manager);
        TableSpaceManager tableSpaceManager = manager.getTableSpaceManager(TABLESPACE);
        AtomicInteger statements = new AtomicInteger();
        SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener("tableAwareStatementLocked") {
            @Override
            public void acceptSingle(Object... args) {
                if (statements.incrementAndGet() == 2) {
                    tableSpaceManager.setFailed("simulated failure", null);
                }
            }
        });
        Future<DMLResult> insert = executor.submit(() -> update("INSERT INTO t (k,v) values (4,4),(5,5)"));
        TestUtils.waitForCondition(() -> statements.get() >= 2 || insert.isDone(), TestUtils.NOOP, 30);
        assertStillRetrying(insert);

        awaitRestart(manager, tableSpaceManager);
        assertEquals(2, insert.get(30, TimeUnit.SECONDS).updateCount);
        assertEquals(Arrays.asList("1=1", "2=2", "3=3", "4=4", "5=5"), rows());
    }

    /**
     * The COMMIT of the internal transaction of an INSERT of several records fails after being
     * written to the log: the outcome is unknown, the statement is not retried, and the restarted
     * tablespace holds every record once.
     */
    @Test
    public void multiRowInsertFailedAfterCommitIsNotRetried() throws Exception {
        DBManager manager = start();
        pauseActivator(manager);
        TableSpaceManager tableSpaceManager = manager.getTableSpaceManager(TABLESPACE);
        AtomicInteger statements = countStatements();
        AtomicBoolean armed = new AtomicBoolean(true);
        SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener("tableSpaceApplyEntry") {
            @Override
            public void acceptSingle(Object... args) {
                if (((LogEntry) args[1]).type == LogEntryType.COMMITTRANSACTION && armed.compareAndSet(true, false)) {
                    throw new IllegalStateException("simulated apply failure");
                }
            }
        });
        expectThrows(OutcomeUnknownException.class, () -> update("INSERT INTO t (k,v) values (4,4),(5,5)"));
        assertEquals("never retried", 2, statements.get());
        assertTrue(tableSpaceManager.isFailed());

        awaitRestart(manager, tableSpaceManager);
        assertEquals(2, statements.get());
        assertEquals(Arrays.asList("1=1", "2=2", "3=3", "4=4", "5=5"), rows());
    }

    /**
     * In local mode a client can only ask the same node again: a tablespace that this node does not
     * know gives an error at once, instead of being retried forever.
     */
    @Test
    public void unknownTableSpaceIsNotRetriedInLocalMode() throws Exception {
        Assume.assumeTrue("through the network the client retries it, as it always did", localMode);
        start();
        long start = System.currentTimeMillis();
        HDBException error = expectThrows(HDBException.class, () -> connection.executeUpdate("nosuchtablespace",
                "INSERT INTO t (k,v) values(4,4)", TransactionContext.NOTRANSACTION_ID, false, false, Collections.emptyList()));
        assertFalse(error.toString(), error instanceof RetryRequestException);
        assertTrue(error.toString(), error.getMessage().contains("not available here"));
        assertTrue(System.currentTimeMillis() - start < 20_000);
    }
}
