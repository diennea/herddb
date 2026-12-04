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
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import herddb.core.TableSpaceManager;
import herddb.core.TestUtils;
import herddb.model.StatementExecutionException;
import herddb.model.TableSpace;
import herddb.server.Server;
import herddb.server.ServerConfiguration;
import herddb.storage.DataStorageManagerException;
import herddb.storage.TableSpaceOwnershipLostException;
import herddb.utils.ZKTestEnv;
import java.util.Collections;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * In diskless-cluster mode, a leader whose shared storage has been taken over by another node cannot
 * persist anything: the tablespace fails and is booted again, which gives the ownership back to the
 * leader, and nothing written to the commit log is lost.
 */
public class DisklessFencedLeaderRestartTest {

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

    private static TableSpaceManager waitForRestartAsLeader(Server s, TableSpaceManager failed) throws Exception {
        for (int i = 0; i < 600; i++) {
            TableSpaceManager m = s.getManager().getTableSpaceManager(TableSpace.DEFAULT);
            if (m != null && m != failed && m.isLeader() && !m.isFailed()) {
                return m;
            }
            Thread.sleep(100);
        }
        throw new AssertionError("tablespace not restarted on " + s.getNodeId());
    }

    private static boolean causedByOwnershipLoss(Throwable error) {
        for (Throwable t = error; t != null; t = t.getCause()) {
            if (t instanceof TableSpaceOwnershipLostException) {
                return true;
            }
        }
        return false;
    }

    /**
     * Does what a node booting the tablespace with a full recovery does to the shared storage: it
     * becomes the only node allowed to write it.
     */
    private static void takeOverStorage(Server thief, TableSpaceManager leader) throws Exception {
        thief.getManager().getDataStorageManager().initTablespace(leader.getTableSpaceUUID());
    }

    @Test
    public void testFencedLeaderRestartsAndTakesBackTheStorage() throws Exception {
        try (Server server_1 = new Server(newServerConfiguration("server1"));
             Server server_2 = new Server(newServerConfiguration("server2"))) {
            server_1.start();
            server_1.waitForStandaloneBoot();
            TestUtils.execute(server_1.getManager(), "CREATE TABLE t1 (c int primary key)", Collections.emptyList());
            TestUtils.executeUpdate(server_1.getManager(), "INSERT INTO t1 (c) values (1)", Collections.emptyList());
            TableSpaceManager leader = server_1.getManager().getTableSpaceManager(TableSpace.DEFAULT);
            assertNotNull(leader.checkpoint(true, false, false));
            // only in the commit log
            TestUtils.executeUpdate(server_1.getManager(), "INSERT INTO t1 (c) values (2)", Collections.emptyList());

            server_2.start();
            waitForRole(server_2, false);

            // the checkpoint of a fenced leader fails, and the tablespace is restarted
            takeOverStorage(server_2, leader);
            DataStorageManagerException checkpointError = herddb.utils.TestUtils.expectThrows(DataStorageManagerException.class,
                    () -> leader.checkpoint(true, false, false));
            assertTrue(causedByOwnershipLoss(checkpointError));
            assertTrue(leader.isFailed());

            TableSpaceManager restarted = waitForRestartAsLeader(server_1, leader);
            assertEquals(2, TestUtils.scan(server_1.getManager(), "SELECT * FROM t1", Collections.emptyList()).consumeAndClose().size());
            TestUtils.execute(server_1.getManager(), "CREATE TABLE t2 (c int primary key)", Collections.emptyList());
            assertNotNull(restarted.checkpoint(true, false, false));

            // a DDL statement of a fenced leader fails, and the tablespace is restarted. The statement
            // was already in the commit log, so after the restart it has taken effect: like any
            // statement that fails after reaching the log, its outcome is unknown to the client
            takeOverStorage(server_2, restarted);
            StatementExecutionException ddlError = herddb.utils.TestUtils.expectThrows(StatementExecutionException.class,
                    () -> TestUtils.execute(server_1.getManager(), "CREATE TABLE t3 (c int primary key)", Collections.emptyList()));
            assertTrue(causedByOwnershipLoss(ddlError));
            assertTrue(restarted.isFailed());

            TableSpaceManager restartedAgain = waitForRestartAsLeader(server_1, restarted);
            assertNotNull(restartedAgain.getTableManager("t3"));
            TestUtils.executeUpdate(server_1.getManager(), "INSERT INTO t3 (c) values (1)", Collections.emptyList());
            assertNotNull(restartedAgain.checkpoint(true, false, false));
            assertEquals(2, TestUtils.scan(server_1.getManager(), "SELECT * FROM t1", Collections.emptyList()).consumeAndClose().size());
            assertEquals(1, TestUtils.scan(server_1.getManager(), "SELECT * FROM t3", Collections.emptyList()).consumeAndClose().size());

            // the follower never took part
            assertFalse(server_2.getManager().getTableSpaceManager(TableSpace.DEFAULT).isLeader());
        }
    }
}
