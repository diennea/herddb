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

import static herddb.core.CreateIndexBuildBeforeLogTest.assertIndexMatchesTable;
import static herddb.core.TestUtils.beginTransaction;
import static herddb.core.TestUtils.commitTransaction;
import static herddb.core.TestUtils.execute;
import static herddb.core.TestUtils.executeUpdate;
import static herddb.core.TestUtils.newServerConfigurationWithAutoPort;
import static herddb.core.TestUtils.roolbackTransaction;
import static org.junit.Assert.assertFalse;
import herddb.model.GetResult;
import herddb.model.StatementEvaluationContext;
import herddb.model.TransactionContext;
import herddb.model.commands.CreateTableSpaceStatement;
import herddb.model.commands.GetStatement;
import herddb.server.Server;
import herddb.server.ServerConfiguration;
import herddb.utils.Bytes;
import herddb.utils.ZKTestEnv;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Map;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * A follower builds the indexes while applying the CREATE INDEX entries of the log, to the content
 * of the index the leader built before writing them; and it disposes of an index created by a
 * transaction that rolls back.
 */
public class CreateIndexFollowerTest {

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private ZKTestEnv testEnv;

    @Before
    public void startZooKeeper() throws Exception {
        testEnv = new ZKTestEnv(folder.newFolder().toPath());
        testEnv.startBookieAndInitCluster();
    }

    @After
    public void stopZooKeeper() throws Exception {
        if (testEnv != null) {
            testEnv.close();
        }
    }

    private static boolean found(DBManager manager, int key) throws Exception {
        GetResult result = manager.get(new GetStatement("tblspace1", "t", Bytes.from_int(key), null, false),
                StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
        return result.found();
    }

    @Test
    public void followerBuildsTheSameIndexes() throws Exception {
        ServerConfiguration serverconfig1 = newServerConfigurationWithAutoPort(folder.newFolder().toPath());
        serverconfig1.set(ServerConfiguration.PROPERTY_NODEID, "server1");
        serverconfig1.set(ServerConfiguration.PROPERTY_MODE, ServerConfiguration.PROPERTY_MODE_CLUSTER);
        serverconfig1.set(ServerConfiguration.PROPERTY_ZOOKEEPER_ADDRESS, testEnv.getAddress());
        serverconfig1.set(ServerConfiguration.PROPERTY_ZOOKEEPER_PATH, testEnv.getPath());
        serverconfig1.set(ServerConfiguration.PROPERTY_ZOOKEEPER_SESSIONTIMEOUT, testEnv.getTimeout());
        serverconfig1.set(ServerConfiguration.PROPERTY_ENFORCE_LEADERSHIP, false);
        serverconfig1.set(ServerConfiguration.PROPERTY_BOOKKEEPER_MAX_IDLE_TIME, 0);
        ServerConfiguration serverconfig2 = serverconfig1.copy()
                .set(ServerConfiguration.PROPERTY_NODEID, "server2")
                .set(ServerConfiguration.PROPERTY_BASEDIR, folder.newFolder().toPath().toAbsolutePath());

        String[] indexes = {"iu", "ib", "ih", "iut"};
        try (Server server1 = new Server(serverconfig1);
                Server server2 = new Server(serverconfig2)) {
            server1.start();
            server1.waitForStandaloneBoot();
            server2.start();
            DBManager leader = server1.getManager();
            DBManager follower = server2.getManager();
            leader.executeStatement(new CreateTableSpaceStatement("tblspace1", new HashSet<>(Arrays.asList("server1", "server2")), "server1", 1, 0, 0),
                    StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
            server1.waitForTableSpaceBoot("tblspace1", 30000, true);
            server2.waitForTableSpaceBoot("tblspace1", 30000, false);

            execute(leader, "CREATE TABLE tblspace1.t (k int primary key, v int, w int)", Collections.emptyList());
            for (int i = 1; i <= 200; i++) {
                executeUpdate(leader, "INSERT INTO tblspace1.t (k,v,w) values(?,?,?)", Arrays.asList(i, i, i % 10));
            }
            execute(leader, "CREATE UNIQUE INDEX iu ON tblspace1.t(v)", Collections.emptyList());
            execute(leader, "CREATE INDEX ib ON tblspace1.t(w)", Collections.emptyList());
            execute(leader, "CREATE HASH INDEX ih ON tblspace1.t(w)", Collections.emptyList());
            long tx = beginTransaction(leader, "tblspace1");
            execute(leader, "CREATE UNIQUE INDEX iut ON tblspace1.t(v,w)", Collections.emptyList(), new TransactionContext(tx));
            commitTransaction(leader, "tblspace1", tx);
            long tx2 = beginTransaction(leader, "tblspace1");
            execute(leader, "CREATE HASH INDEX iz ON tblspace1.t(w)", Collections.emptyList(), new TransactionContext(tx2));
            roolbackTransaction(leader, "tblspace1", tx2);
            executeUpdate(leader, "UPDATE tblspace1.t SET v=1000 WHERE k=8", Collections.emptyList());
            executeUpdate(leader, "INSERT INTO tblspace1.t (k,v,w) values(1001,1001,1)", Collections.emptyList());
            // a follower reads an entry once the last add confirmed of the ledger has moved past it:
            // the DELETE of k=1 becomes readable with the DELETE of k=2, which stays unread, so once
            // k=1 is gone the follower has nothing more to apply
            executeUpdate(leader, "DELETE FROM tblspace1.t WHERE k=1", Collections.emptyList());
            executeUpdate(leader, "DELETE FROM tblspace1.t WHERE k=2", Collections.emptyList());

            herddb.utils.TestUtils.waitForCondition(() -> !found(follower, 1), herddb.utils.TestUtils.NOOP, 100);

            for (DBManager manager : new DBManager[]{leader, follower}) {
                TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
                for (String index : indexes) {
                    assertIndexMatchesTable(tableSpaceManager, "t", index);
                }
                Map<String, AbstractIndexManager> onTable = tableSpaceManager.getIndexesOnTable("t");
                assertFalse(manager.getNodeId(), onTable.containsKey("iz"));
            }
        }
    }
}
