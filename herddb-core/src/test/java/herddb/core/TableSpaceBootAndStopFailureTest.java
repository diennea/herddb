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
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertTrue;
import herddb.cluster.BookkeeperCommitLogManager;
import herddb.cluster.ZookeeperMetadataStorageManager;
import herddb.file.FileCommitLogManager;
import herddb.file.FileMetadataStorageManager;
import herddb.log.CommitLog;
import herddb.log.CommitLogManager;
import herddb.log.LogNotAvailableException;
import herddb.metadata.MetadataStorageManager;
import herddb.model.DataScanner;
import herddb.model.StatementEvaluationContext;
import herddb.model.TransactionContext;
import herddb.model.commands.CreateTableSpaceStatement;
import herddb.server.ServerConfiguration;
import herddb.utils.DataAccessor;
import herddb.utils.ZKTestEnv;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * A tablespace whose boot or whose stop fails must not leak its commit log, and must not stay
 * registered forever: the activator must be able to start it again.
 */
public class TableSpaceBootAndStopFailureTest {

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private FailureInjectingDataStorageManager dataStorageManager;
    private TrackingCommitLogManager commitLogManager;

    /**
     * Records every commit log created for the tablespace under test, to check that each one is
     * closed.
     */
    private static final class TrackingCommitLogManager extends CommitLogManager {

        private final CommitLogManager delegate;
        private final List<CommitLog> created = new CopyOnWriteArrayList<>();

        TrackingCommitLogManager(CommitLogManager delegate) {
            this.delegate = delegate;
        }

        @Override
        public CommitLog createCommitLog(String tableSpace, String tablespaceName, String localNodeId) throws LogNotAvailableException {
            CommitLog log = delegate.createCommitLog(tableSpace, tablespaceName, localNodeId);
            if (tablespaceName.equals("tblspace1")) {
                created.add(log);
            }
            return log;
        }

        @Override
        public void start() throws LogNotAvailableException {
            delegate.start();
        }

        @Override
        public void close() {
            delegate.close();
        }
    }

    private DBManager startManager() throws Exception {
        Path baseDir = folder.newFolder().toPath();
        return startManager(new FileMetadataStorageManager(baseDir.resolve("metadata")),
                new FileCommitLogManager(baseDir.resolve("logs")));
    }

    private DBManager startManager(MetadataStorageManager metadataStorageManager, CommitLogManager logManager) throws Exception {
        Path baseDir = folder.newFolder().toPath();
        dataStorageManager = new FailureInjectingDataStorageManager(baseDir.resolve("data"));
        commitLogManager = new TrackingCommitLogManager(logManager);
        DBManager manager = new DBManager("localhost",
                metadataStorageManager,
                dataStorageManager,
                commitLogManager,
                baseDir.resolve("tmp"), null, new ServerConfiguration(), null);
        manager.start();
        manager.executeStatement(new CreateTableSpaceStatement("tblspace1", Collections.singleton("localhost"), "localhost", 1, 0, 0),
                StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
        assertTrue(manager.waitForTablespace("tblspace1", 10000));
        execute(manager, "CREATE TABLE tblspace1.t (k int primary key, v int)", Collections.emptyList());
        executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(1,1)", Collections.emptyList());
        executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(2,2)", Collections.emptyList());
        return manager;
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

    private static void waitFor(String what, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 20_000;
        while (!condition.getAsBoolean()) {
            if (System.currentTimeMillis() > deadline) {
                throw new AssertionError("timed out waiting for " + what);
            }
            Thread.sleep(50);
        }
    }

    /**
     * A boot failing with an unchecked exception is attempted again at every pass of the activator:
     * the commit log created for each attempt must be closed.
     */
    @Test
    public void uncheckedBootFailureClosesTheCommitLog() throws Exception {
        try (DBManager manager = startManager()) {
            checkUncheckedBootFailureClosesTheCommitLog(manager);
        }
    }

    @Test
    public void uncheckedBootFailureClosesTheBookKeeperCommitLog() throws Exception {
        try (ZKTestEnv testEnv = new ZKTestEnv(folder.newFolder().toPath())) {
            testEnv.startBookieAndInitCluster();
            ZookeeperMetadataStorageManager metadataStorageManager = new ZookeeperMetadataStorageManager(testEnv.getAddress(),
                    testEnv.getTimeout(), testEnv.getPath());
            BookkeeperCommitLogManager logManager = new BookkeeperCommitLogManager(metadataStorageManager,
                    TestUtils.newServerConfigurationWithAutoPort(), new NullStatsLogger());
            try (DBManager manager = startManager(metadataStorageManager, logManager)) {
                checkUncheckedBootFailureClosesTheCommitLog(manager);
            }
        }
    }

    private void checkUncheckedBootFailureClosesTheCommitLog(DBManager manager) throws Exception {
        TableSpaceManager failed = manager.getTableSpaceManager("tblspace1");
        dataStorageManager.failLoadTables = true;
        failed.setFailed("simulated failure", null);
        manager.triggerActivator(ActivatorRunRequest.FULL);
        waitFor("three failed boots", () -> dataStorageManager.loadTablesFailures.get() >= 3);
        dataStorageManager.failLoadTables = false;

        waitFor("the tablespace to boot again", () -> {
            TableSpaceManager current = manager.getTableSpaceManager("tblspace1");
            return current != null && current != failed;
        });
        TableSpaceManager current = manager.getTableSpaceManager("tblspace1");
        int leftOpen = 0;
        for (CommitLog log : commitLogManager.created) {
            if (log != current.getLog() && !log.isClosed()) {
                leftOpen++;
            }
        }
        assertEquals("every commit log of a failed boot must be closed", 0, leftOpen);
        assertEquals(Arrays.asList("1=1", "2=2"), rows(manager));
    }

    /**
     * A table failing to close must not stop the close of the other parts of the tablespace, its log
     * included, nor leave the failed tablespace registered: it must be started again.
     */
    @Test
    public void failingTableCloseStillClosesTheLogAndTheTableSpaceRestarts() throws Exception {
        try (DBManager manager = startManager()) {
            TableSpaceManager failed = manager.getTableSpaceManager("tblspace1");
            dataStorageManager.failReleaseKeyToPageMap = true;
            try {
                failed.setFailed("simulated failure", null);
                manager.triggerActivator(ActivatorRunRequest.FULL);
                waitFor("the failed tablespace to be replaced", () -> {
                    TableSpaceManager current = manager.getTableSpaceManager("tblspace1");
                    return current != null && current != failed;
                });
            } finally {
                dataStorageManager.failReleaseKeyToPageMap = false;
            }
            assertTrue("the log of a stopped tablespace must be closed", failed.getLog().isClosed());
            TableSpaceManager current = manager.getTableSpaceManager("tblspace1");
            assertNotNull(current);
            assertNotSame(failed, current);
            assertTrue(current.isLeader());
            assertEquals(Arrays.asList("1=1", "2=2"), rows(manager));
        }
    }
}
