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
import static org.junit.Assert.assertTrue;
import herddb.core.TableSpaceManager;
import herddb.core.TestUtils;
import herddb.model.DataConsistencyStatementResult;
import herddb.model.NotLeaderException;
import herddb.model.TableSpace;
import herddb.server.Server;
import herddb.server.ServerConfiguration;
import herddb.utils.ZKTestEnv;
import java.util.Collections;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * A follower in diskless-cluster mode does not load the data of the tablespace, so it must not run
 * a consistency check of it: it would check nothing and report success.
 */
public class DisklessConsistencyCheckTest {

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

    private static TableSpaceManager waitForFollower(Server s) throws Exception {
        for (int i = 0; i < 600; i++) {
            TableSpaceManager m = s.getManager().getTableSpaceManager(TableSpace.DEFAULT);
            if (m != null && !m.isLeader()) {
                return m;
            }
            Thread.sleep(100);
        }
        throw new AssertionError("tablespace not booted on " + s.getNodeId() + " as a follower");
    }

    private static DataConsistencyStatementResult checkTableSpace(Server s, String tableSpace) throws Exception {
        return (DataConsistencyStatementResult) TestUtils.execute(s.getManager(),
                "tablespaceconsistencycheck '" + tableSpace + "'", Collections.emptyList());
    }

    @Test
    public void testConsistencyCheckIsRefusedByAFollower() throws Exception {
        try (Server server_1 = new Server(newServerConfiguration("server1"));
             Server server_2 = new Server(newServerConfiguration("server2"))) {
            server_1.start();
            server_1.waitForStandaloneBoot();
            TestUtils.execute(server_1.getManager(), "CREATE TABLE t1 (c int primary key)", Collections.emptyList());
            TestUtils.executeUpdate(server_1.getManager(), "INSERT INTO t1 (c) values (1)", Collections.emptyList());
            server_2.start();
            assertTrue(waitForFollower(server_2).isDisklessFollower());

            // the follower knows no user table: the client is sent to the leader
            herddb.utils.TestUtils.expectThrows(NotLeaderException.class, () -> checkTableSpace(server_2, TableSpace.DEFAULT));

            // a tablespace that is not booted on the node is reported as such, instead of failing with a
            // NullPointerException
            herddb.utils.TestUtils.expectThrows(NotLeaderException.class, () -> checkTableSpace(server_2, "nosuchtablespace"));

            // the leader still checks the tablespace
            assertTrue(checkTableSpace(server_1, TableSpace.DEFAULT).getOk());
        }
    }
}
