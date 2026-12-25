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

package herddb.server;

import static herddb.utils.TestUtils.NOOP;
import static herddb.utils.TestUtils.waitForCondition;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import herddb.client.ClientConfiguration;
import herddb.client.HDBClient;
import herddb.client.HDBConnection;
import herddb.client.HDBException;
import herddb.core.TableSpaceManager;
import herddb.model.StatementEvaluationContext;
import herddb.model.TableSpace;
import herddb.model.TransactionContext;
import herddb.model.commands.AlterTableSpaceStatement;
import herddb.network.netty.NetworkUtils;
import herddb.utils.ZKTestEnv;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * A client keeps using its transaction id after a server restart or a leader change (it
 * reconnects, or it is redirected to the new leader). The id must not resolve to a transaction
 * begun by another client in the meantime.
 */
public class TransactionIdReuseAfterReconnectTest {

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private static List<String> rows(HDBConnection connection) throws Exception {
        List<String> res = new ArrayList<>();
        for (Map<String, Object> m : connection.executeScan(TableSpace.DEFAULT, "SELECT k FROM t1 ORDER BY k", true,
                Collections.emptyList(), 0, 0, 100, true).consume()) {
            res.add(m.get("k").toString());
        }
        return res;
    }

    private static void assertTransactionNotFound(HDBException error, long transactionId) {
        String message = error.getMessage();
        assertTrue(message, message.contains("transaction " + transactionId + " not found")
                || message.contains("no such transaction " + transactionId));
    }

    /**
     * Client A's transaction is lost by the restart, client B begins a transaction after it,
     * then A goes on with its old id.
     */
    private static void verifyStaleTransactionIsRejected(HDBConnection connA, long txA, HDBConnection connB) throws Exception {
        long txB = connB.beginTransaction(TableSpace.DEFAULT);
        assertTrue("new id " + txB + " must be greater than the old id " + txA, txB > txA);
        connB.executeUpdate(TableSpace.DEFAULT, "INSERT INTO t1 (k,n) VALUES('B-1', 1)", txB, false, true, Collections.emptyList());

        try {
            connA.executeUpdate(TableSpace.DEFAULT, "INSERT INTO t1 (k,n) VALUES('A-2', 2)", txA, false, true, Collections.emptyList());
            fail("statement in a transaction lost by the server must fail");
        } catch (HDBException expected) {
            assertTransactionNotFound(expected, txA);
        }
        try {
            connA.commitTransaction(TableSpace.DEFAULT, txA);
            fail("commit of a transaction lost by the server must fail");
        } catch (HDBException expected) {
            assertTransactionNotFound(expected, txA);
        }

        connB.executeUpdate(TableSpace.DEFAULT, "INSERT INTO t1 (k,n) VALUES('B-2', 2)", txB, false, true, Collections.emptyList());
        connB.commitTransaction(TableSpace.DEFAULT, txB);
        assertEquals(Arrays.asList("B-1", "B-2"), rows(connA));
    }

    @Test
    public void standaloneRestart() throws Exception {
        Path baseDir = folder.newFolder("server").toPath();
        // the client reconnects to the same address after the restart
        int port = NetworkUtils.assignFirstFreePort();
        ServerConfiguration config = new ServerConfiguration(baseDir)
                .set(ServerConfiguration.PROPERTY_PORT, port)
                .set(ServerConfiguration.PROPERTY_HOST, "localhost")
                .set(ServerConfiguration.PROPERTY_MODE, ServerConfiguration.PROPERTY_MODE_STANDALONE);
        ClientConfiguration clientConfig = new ClientConfiguration(folder.newFolder().toPath());
        clientConfig.set(ClientConfiguration.PROPERTY_OPERATION_RETRY_DELAY, 200);

        try (HDBClient clientA = new HDBClient(clientConfig);
             HDBClient clientB = new HDBClient(clientConfig)) {
            clientA.setClientSideMetadataProvider(new StaticClientSideMetadataProvider("localhost", port, false));
            clientB.setClientSideMetadataProvider(new StaticClientSideMetadataProvider("localhost", port, false));
            try (HDBConnection connA = clientA.openConnection();
                 HDBConnection connB = clientB.openConnection()) {
                long txA;
                try (Server server = new Server(config)) {
                    server.start();
                    server.waitForStandaloneBoot();
                    connA.executeUpdate(TableSpace.DEFAULT, "CREATE TABLE t1 (k string primary key, n int)", 0, false, true, Collections.emptyList());
                    txA = connA.beginTransaction(TableSpace.DEFAULT);
                    connA.executeUpdate(TableSpace.DEFAULT, "INSERT INTO t1 (k,n) VALUES('A-1', 1)", txA, false, true, Collections.emptyList());
                }
                try (Server server = new Server(config)) {
                    server.start();
                    server.waitForStandaloneBoot();
                    verifyStaleTransactionIsRejected(connA, txA, connB);
                }
            }
        }
    }

    private static ServerConfiguration clusterServerConfiguration(ZKTestEnv testEnv, String nodeId, Path baseDir) {
        return new ServerConfiguration(baseDir)
                .set(ServerConfiguration.PROPERTY_PORT, ServerConfiguration.PROPERTY_PORT_AUTODISCOVERY)
                .set(ServerConfiguration.PROPERTY_NODEID, nodeId)
                .set(ServerConfiguration.PROPERTY_MODE, ServerConfiguration.PROPERTY_MODE_CLUSTER)
                .set(ServerConfiguration.PROPERTY_ZOOKEEPER_ADDRESS, testEnv.getAddress())
                .set(ServerConfiguration.PROPERTY_ZOOKEEPER_PATH, testEnv.getPath())
                .set(ServerConfiguration.PROPERTY_ZOOKEEPER_SESSIONTIMEOUT, testEnv.getTimeout())
                .set(ServerConfiguration.PROPERTY_PLANNER_WAITFORTABLESPACE_TIMEOUT, 1000);
    }

    private ClientConfiguration clusterClientConfiguration(ZKTestEnv testEnv) throws Exception {
        ClientConfiguration clientConfig = new ClientConfiguration(folder.newFolder().toPath());
        clientConfig.set(ClientConfiguration.PROPERTY_MODE, ServerConfiguration.PROPERTY_MODE_CLUSTER);
        clientConfig.set(ClientConfiguration.PROPERTY_ZOOKEEPER_ADDRESS, testEnv.getAddress());
        clientConfig.set(ClientConfiguration.PROPERTY_ZOOKEEPER_PATH, testEnv.getPath());
        clientConfig.set(ClientConfiguration.PROPERTY_ZOOKEEPER_SESSIONTIMEOUT, testEnv.getTimeout());
        clientConfig.set(ClientConfiguration.PROPERTY_OPERATION_RETRY_DELAY, 200);
        return clientConfig;
    }

    private static void setReplicas(Server server, String leader) throws Exception {
        server.getManager().executeStatement(new AlterTableSpaceStatement(TableSpace.DEFAULT,
                new HashSet<>(Arrays.asList("server1", "server2")), leader, 1, 0),
                StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
    }

    /**
     * Moves the leadership to server2, server1 becomes a follower.
     */
    private static void moveLeadershipToServer2(Server server1, Server server2) throws Exception {
        setReplicas(server2, "server2");
        waitForCondition(() -> {
            TableSpaceManager m1 = server1.getManager().getTableSpaceManager(TableSpace.DEFAULT);
            TableSpaceManager m2 = server2.getManager().getTableSpaceManager(TableSpace.DEFAULT);
            return m1 != null && !m1.isLeader() && m2 != null && m2.isLeader();
        }, NOOP, 30, "server2 to become leader");
    }

    /**
     * server2 follows the log from before client A begins its transaction, so it has seen the
     * id of A's transaction when it becomes leader.
     */
    @Test
    public void leaderChange() throws Exception {
        ZKTestEnv testEnv = new ZKTestEnv(folder.newFolder("zkdata").toPath());
        try {
            testEnv.startBookieAndInitCluster();
            ServerConfiguration serverconfig1 = clusterServerConfiguration(testEnv, "server1", folder.newFolder("server1").toPath());
            ServerConfiguration serverconfig2 = clusterServerConfiguration(testEnv, "server2", folder.newFolder("server2").toPath());
            ClientConfiguration clientConfig = clusterClientConfiguration(testEnv);

            try (Server server1 = new Server(serverconfig1)) {
                server1.start();
                server1.waitForStandaloneBoot();
                try (Server server2 = new Server(serverconfig2)) {
                    server2.start();
                    setReplicas(server1, "server1");
                    assertTrue(server2.getManager().waitForTablespace(TableSpace.DEFAULT, 60000, false));

                    try (HDBClient clientA = new HDBClient(clientConfig);
                         HDBClient clientB = new HDBClient(clientConfig);
                         HDBConnection connA = clientA.openConnection();
                         HDBConnection connB = clientB.openConnection()) {
                        connA.executeUpdate(TableSpace.DEFAULT, "CREATE TABLE t1 (k string primary key, n int)", 0, false, true, Collections.emptyList());
                        long txA = connA.beginTransaction(TableSpace.DEFAULT);
                        connA.executeUpdate(TableSpace.DEFAULT, "INSERT INTO t1 (k,n) VALUES('A-1', 1)", txA, false, true, Collections.emptyList());

                        moveLeadershipToServer2(server1, server2);

                        // A's route still points to server1, which answers NOT_LEADER: the client
                        // retries on server2 with the same transaction id
                        verifyStaleTransactionIsRejected(connA, txA, connB);
                    }
                }
            }
        } finally {
            testEnv.close();
        }
    }

    /**
     * server2 joins after client A has begun its transaction and boots from a dump of the data
     * of server1, so it never sees the id of A's transaction: only the epoch of its first ledger
     * keeps it from issuing that id again when it becomes leader.
     */
    @Test
    public void leaderChangeToAFollowerBootedFromADump() throws Exception {
        ZKTestEnv testEnv = new ZKTestEnv(folder.newFolder("zkdata").toPath());
        try {
            testEnv.startBookieAndInitCluster();
            ServerConfiguration serverconfig1 = clusterServerConfiguration(testEnv, "server1", folder.newFolder("server1").toPath());
            ServerConfiguration serverconfig2 = clusterServerConfiguration(testEnv, "server2", folder.newFolder("server2").toPath())
                    .set(ServerConfiguration.PROPERTY_BOOT_FORCE_DOWNLOAD_SNAPSHOT, true);
            ClientConfiguration clientConfig = clusterClientConfiguration(testEnv);

            try (Server server1 = new Server(serverconfig1)) {
                server1.start();
                server1.waitForStandaloneBoot();
                try (HDBClient clientA = new HDBClient(clientConfig);
                     HDBClient clientB = new HDBClient(clientConfig);
                     HDBConnection connA = clientA.openConnection();
                     HDBConnection connB = clientB.openConnection()) {
                    connA.executeUpdate(TableSpace.DEFAULT, "CREATE TABLE t1 (k string primary key, n int)", 0, false, true, Collections.emptyList());
                    long txA = connA.beginTransaction(TableSpace.DEFAULT);
                    connA.executeUpdate(TableSpace.DEFAULT, "INSERT INTO t1 (k,n) VALUES('A-1', 1)", txA, false, true, Collections.emptyList());

                    try (Server server2 = new Server(serverconfig2)) {
                        server2.start();
                        setReplicas(server1, "server1");
                        assertTrue(server2.getManager().waitForTablespace(TableSpace.DEFAULT, 60000, false));
                        // the dump does not carry pending transactions, and nothing transactional
                        // is logged after it
                        assertEquals(Collections.emptySet(),
                                server2.getManager().getTableSpaceManager(TableSpace.DEFAULT).getOpenTransactions());

                        moveLeadershipToServer2(server1, server2);

                        verifyStaleTransactionIsRejected(connA, txA, connB);
                    }
                }
            }
        } finally {
            testEnv.close();
        }
    }
}
