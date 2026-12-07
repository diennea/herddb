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

package herddb.cluster;

import static herddb.core.TestUtils.newServerConfigurationWithAutoPort;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import herddb.client.ClientConfiguration;
import herddb.client.ClientSideMetadataProvider;
import herddb.client.ClientSideMetadataProviderException;
import herddb.client.HDBClient;
import herddb.client.HDBConnection;
import herddb.client.ScanResultSet;
import herddb.client.ZookeeperClientSideMetadataProvider;
import herddb.core.TableSpaceManager;
import herddb.core.TestUtils;
import herddb.metadata.MetadataStorageManager;
import herddb.model.ColumnTypes;
import herddb.model.NotLeaderException;
import herddb.model.StatementEvaluationContext;
import herddb.model.Table;
import herddb.model.TableSpace;
import herddb.model.TransactionContext;
import herddb.model.commands.AlterTableSpaceStatement;
import herddb.model.commands.CreateTableStatement;
import herddb.network.ServerHostData;
import herddb.server.Server;
import herddb.server.ServerConfiguration;
import herddb.utils.SystemInstrumentation;
import herddb.utils.ZKTestEnv;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * In diskless-cluster mode a follower must not take the ownership of the shared storage away from
 * the leader: the leader can still checkpoint and run DDL, and the follower writes nothing. A client
 * that still sends its requests to a follower is told to go to the leader.
 */
public class DisklessFollowerBootTest {

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();
    private ZKTestEnv testEnv;

    @Before
    public void beforeSetup() throws Exception {
        testEnv = new ZKTestEnv(folder.newFolder().toPath());
        testEnv.startBookieAndInitCluster();
    }

    @After
    public void afterTeardown() throws Exception {
        SystemInstrumentation.clear();
        if (testEnv != null) {
            testEnv.close();
        }
    }

    private ServerConfiguration newServerConfiguration(String nodeId) throws Exception {
        ServerConfiguration serverconfig = newServerConfigurationWithAutoPort(folder.newFolder().toPath());
        serverconfig.set(ServerConfiguration.PROPERTY_NODEID, nodeId);
        serverconfig.set(ServerConfiguration.PROPERTY_MODE, ServerConfiguration.PROPERTY_MODE_DISKLESSCLUSTER);
        serverconfig.set(ServerConfiguration.PROPERTY_ZOOKEEPER_ADDRESS, testEnv.getAddress());
        serverconfig.set(ServerConfiguration.PROPERTY_ZOOKEEPER_PATH, testEnv.getPath());
        serverconfig.set(ServerConfiguration.PROPERTY_ZOOKEEPER_SESSIONTIMEOUT, testEnv.getTimeout());
        return serverconfig;
    }

    private static TableSpaceManager waitForRole(Server s, boolean leader) throws Exception {
        for (int i = 0; i < 600; i++) {
            TableSpaceManager m = s.getManager().getTableSpaceManager(TableSpace.DEFAULT);
            if (m != null && m.isLeader() == leader) {
                return m;
            }
            Thread.sleep(100);
        }
        throw new AssertionError("tablespace not booted on " + s.getNodeId() + " with leader=" + leader);
    }

    @Test
    public void testSecondNodeDoesNotFenceTheLeader() throws Exception {
        ServerConfiguration serverconfig_1 = newServerConfiguration("server1");
        ServerConfiguration serverconfig_2 = newServerConfiguration("server2");

        try (Server server_1 = new Server(serverconfig_1)) {
            server_1.start();
            server_1.waitForStandaloneBoot();
            TestUtils.execute(server_1.getManager(), "CREATE TABLE t1 (c int primary key)", Collections.emptyList());
            TestUtils.executeUpdate(server_1.getManager(), "INSERT INTO t1 (c) values (1)", Collections.emptyList());

            // the default tablespace is replicated on every node ('*'): server2 boots it as a follower
            try (Server server_2 = new Server(serverconfig_2)) {
                server_2.start();
                TableSpaceManager follower = waitForRole(server_2, false);

                TableSpaceManager leader = server_1.getManager().getTableSpaceManager(TableSpace.DEFAULT);
                assertTrue(leader.isLeader());
                assertNotNull(leader.checkpoint(true, false, false));
                TestUtils.execute(server_1.getManager(), "CREATE TABLE t2 (c int primary key)", Collections.emptyList());
                TestUtils.executeUpdate(server_1.getManager(), "INSERT INTO t2 (c) values (1)", Collections.emptyList());
                assertNotNull(leader.checkpoint(true, false, false));
                assertNotNull(leader.getTableManager("t2"));

                assertTrue(follower.isDisklessFollower());
                assertNull(follower.checkpoint(true, false, false));
            }
            assertEquals(1, TestUtils.scan(server_1.getManager(), "SELECT * FROM t2", Collections.emptyList()).consumeAndClose().size());
        }
    }

    @Test
    public void testFollowerBootedAfterTheLeaderDoesNotFenceIt() throws Exception {
        ServerConfiguration serverconfig_1 = newServerConfiguration("server1");
        serverconfig_1.set(ServerConfiguration.PROPERTY_ENFORCE_LEADERSHIP, false);

        ServerConfiguration serverconfig_2 = serverconfig_1
                .copy()
                .set(ServerConfiguration.PROPERTY_NODEID, "server2")
                .set(ServerConfiguration.PROPERTY_BASEDIR, folder.newFolder().toPath().toAbsolutePath());

        try (Server server_2 = new Server(serverconfig_2)) {
            try (Server server_1 = new Server(serverconfig_1)) {
                server_1.start();
                server_1.waitForStandaloneBoot();
                Table table = Table.builder().name("t1").column("c", ColumnTypes.INTEGER).primaryKey("c").build();
                server_1.getManager().executeStatement(new CreateTableStatement(table), StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
                server_2.start();
                // make server2 the leader, server1 a follower
                server_1.getManager().executeStatement(new AlterTableSpaceStatement(TableSpace.DEFAULT,
                        new HashSet<>(Arrays.asList("server1", "server2")), "server2", 1, 0), StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
                server_2.waitForTableSpaceBoot(TableSpace.DEFAULT, true);
                waitForRole(server_1, false);
            }
            // force the interleaving: the follower (server1) boots strictly after the leader (server2)
            try (Server server_1 = new Server(serverconfig_1)) {
                server_1.start();
                TableSpaceManager follower = waitForRole(server_1, false);

                TableSpaceManager leader = server_2.getManager().getTableSpaceManager(TableSpace.DEFAULT);
                assertNotNull(leader);
                assertTrue(leader.isLeader());
                assertNotNull(leader.checkpoint(true, false, false));
                Table table2 = Table.builder().name("t2").column("c", ColumnTypes.INTEGER).primaryKey("c").build();
                server_2.getManager().executeStatement(new CreateTableStatement(table2), StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
                assertNotNull(leader.getTableManager("t2"));
                assertNotNull(leader.checkpoint(true, false, false));

                assertTrue(follower.isDisklessFollower());
                assertNull(follower.checkpoint(true, false, false));
            }
        }
    }

    /**
     * Sends every request to a given node until the client asks for fresh metadata, as a client does
     * when it cached the leader before a leadership change.
     */
    private static final class StaleLeaderMetadataProvider implements ClientSideMetadataProvider {

        private final ClientSideMetadataProvider delegate;
        private volatile String staleLeader;

        StaleLeaderMetadataProvider(ClientSideMetadataProvider delegate) {
            this.delegate = delegate;
        }

        void routeTo(String nodeId) {
            staleLeader = nodeId;
        }

        boolean wasRefreshed() {
            return staleLeader == null;
        }

        @Override
        public String getTableSpaceLeader(String tableSpace) throws ClientSideMetadataProviderException {
            String node = staleLeader;
            return node != null ? node : delegate.getTableSpaceLeader(tableSpace);
        }

        @Override
        public ServerHostData getServerHostData(String nodeId) throws ClientSideMetadataProviderException {
            return delegate.getServerHostData(nodeId);
        }

        @Override
        public void requestMetadataRefresh(Exception err) throws ClientSideMetadataProviderException {
            staleLeader = null;
            delegate.requestMetadataRefresh(err);
        }

        @Override
        public void close() {
            delegate.close();
        }
    }

    @Test
    public void testClientRoutedToAFollowerIsSentToTheLeader() throws Exception {
        ServerConfiguration serverconfig_1 = newServerConfiguration("server1");
        ServerConfiguration serverconfig_2 = newServerConfiguration("server2");

        try (Server server_1 = new Server(serverconfig_1)) {
            server_1.start();
            server_1.waitForStandaloneBoot();
            TestUtils.execute(server_1.getManager(), "CREATE TABLE t1 (c int primary key, d int)", Collections.emptyList());
            TestUtils.executeUpdate(server_1.getManager(), "INSERT INTO t1 (c, d) values (1, 1)", Collections.emptyList());
            try (Server server_2 = new Server(serverconfig_2)) {
                server_2.start();
                waitForRole(server_2, false);

                // move the leadership to server2: server1 boots again as a follower
                server_1.getManager().executeStatement(new AlterTableSpaceStatement(TableSpace.DEFAULT,
                        new HashSet<>(Arrays.asList("server1", "server2")), "server2", 1, 0), StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
                waitForRole(server_2, true);
                assertTrue(waitForRole(server_1, false).isDisklessFollower());

                ClientConfiguration clientConfiguration = new ClientConfiguration(folder.newFolder().toPath());
                StaleLeaderMetadataProvider metadataProvider = new StaleLeaderMetadataProvider(
                        new ZookeeperClientSideMetadataProvider(testEnv.getAddress(), testEnv.getTimeout(), testEnv.getPath()));
                try (HDBClient client = new HDBClient(clientConfiguration)) {
                    client.setClientSideMetadataProvider(metadataProvider);
                    try (HDBConnection connection = client.openConnection()) {
                        // statements that are not prepared are planned on the node that receives them
                        metadataProvider.routeTo("server1");
                        try (ScanResultSet scan = connection.executeScan(TableSpace.DEFAULT, "SELECT * FROM t1", false, Collections.emptyList(), 0, 0, 10, true)) {
                            assertEquals(1, scan.consume().size());
                        }
                        assertTrue(metadataProvider.wasRefreshed());

                        metadataProvider.routeTo("server1");
                        assertEquals(1, connection.executeUpdate(TableSpace.DEFAULT, "UPDATE t1 SET d=2 WHERE c=1", 0, false, false, Collections.emptyList()).updateCount);
                        assertTrue(metadataProvider.wasRefreshed());

                        metadataProvider.routeTo("server1");
                        connection.executeUpdate(TableSpace.DEFAULT, "CREATE INDEX ix1 ON t1(d)", 0, false, false, Collections.emptyList());
                        assertTrue(metadataProvider.wasRefreshed());

                        try (ScanResultSet scan = connection.executeScan(TableSpace.DEFAULT, "SELECT * FROM t1 WHERE d=2", true, Collections.emptyList(), 0, 0, 10, true)) {
                            assertEquals(1, scan.consume().size());
                        }
                    }
                }
                assertNotNull(server_2.getManager().getTableSpaceManager(TableSpace.DEFAULT).getIndexesOnTable("t1"));
            }
        }
    }

    @Test
    public void testTableSpaceStatementsThroughAFollower() throws Exception {
        ServerConfiguration serverconfig_1 = newServerConfiguration("server1");
        ServerConfiguration serverconfig_2 = newServerConfiguration("server2");

        try (Server server_1 = new Server(serverconfig_1);
             Server server_2 = new Server(serverconfig_2)) {
            server_1.start();
            server_1.waitForStandaloneBoot();
            TestUtils.execute(server_1.getManager(), "CREATE TABLE t1 (c int primary key)", Collections.emptyList());
            server_2.start();
            assertTrue(waitForRole(server_2, false).isDisklessFollower());

            // the statements about tablespaces are executed by any node, a follower too: this is what
            // a client connected to server2 only, as with a jdbc:herddb:server: URL, gets
            TestUtils.execute(server_2.getManager(), "CREATE TABLESPACE 'ts2','leader:server2','wait:60000'", Collections.emptyList());
            assertNotNull(server_2.getManager().getTableSpaceManager("ts2"));
            TestUtils.execute(server_2.getManager(), "ALTER TABLESPACE 'herd','leader:server2'", Collections.emptyList());
            TableSpaceManager leader = waitForRole(server_2, true);
            assertNotNull(leader.getTableManager("t1"));

            // the statements on tables are refused by the new follower, server1
            assertTrue(waitForRole(server_1, false).isDisklessFollower());
            herddb.utils.TestUtils.expectThrows(NotLeaderException.class,
                    () -> TestUtils.executeUpdate(server_1.getManager(), "INSERT INTO t1 (c) values (1)", Collections.emptyList()));
            TestUtils.executeUpdate(server_2.getManager(), "INSERT INTO t1 (c) values (1)", Collections.emptyList());
        }
    }

    @Test
    public void testNodeThatLosesTheLeadershipWhileBootingIsBootedAgainWithoutData() throws Exception {
        ServerConfiguration serverconfig_1 = newServerConfiguration("server1");
        ServerConfiguration serverconfig_2 = newServerConfiguration("server2");

        try (Server server_2 = new Server(serverconfig_2)) {
            try (Server server_1 = new Server(serverconfig_1)) {
                server_1.start();
                server_1.waitForStandaloneBoot();
                TestUtils.execute(server_1.getManager(), "CREATE TABLE t1 (c int primary key)", Collections.emptyList());
                TestUtils.executeUpdate(server_1.getManager(), "INSERT INTO t1 (c) values (1)", Collections.emptyList());
                server_2.start();
                waitForRole(server_2, false);
            }

            // server1 boots the tablespace again as its leader, and the leadership moves to server2
            // while server1 is recovering the data
            AtomicBoolean leadershipMoved = new AtomicBoolean();
            try (Server server_1 = new Server(serverconfig_1)) {
                SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener("tableSpaceRecoveredAtBoot") {
                    @Override
                    public void acceptSingle(Object... args) throws Exception {
                        if ("server1".equals(args[0]) && TableSpace.DEFAULT.equals(args[1]) && leadershipMoved.compareAndSet(false, true)) {
                            MetadataStorageManager metadata = server_1.getManager().getMetadataStorageManager();
                            TableSpace previous = metadata.describeTableSpace(TableSpace.DEFAULT);
                            assertTrue(metadata.updateTableSpace(TableSpace.builder().cloning(previous).leader("server2").build(), previous));
                        }
                    }
                });
                server_1.start();
                TableSpaceManager leader = waitForRole(server_2, true);

                // server1 does not keep the data it loaded: it boots the tablespace again, as a follower
                TableSpaceManager follower = null;
                for (int i = 0; i < 600 && follower == null; i++) {
                    TableSpaceManager m = server_1.getManager().getTableSpaceManager(TableSpace.DEFAULT);
                    if (m != null && !m.isFailed() && m.isDisklessFollower() && m.getTableManager("t1") == null) {
                        follower = m;
                    } else {
                        Thread.sleep(100);
                    }
                }
                assertTrue(leadershipMoved.get());
                assertNotNull("server1 still holds the data of the tablespace", follower);
                assertNull(follower.checkpoint(true, false, false));
                // and it is not booted again and again
                Thread.sleep(2000);
                assertSame(follower, server_1.getManager().getTableSpaceManager(TableSpace.DEFAULT));

                assertNotNull(leader.getTableManager("t1"));
                assertEquals(1, TestUtils.scan(server_2.getManager(), "SELECT * FROM t1", Collections.emptyList()).consumeAndClose().size());
            }
        }
    }
}
