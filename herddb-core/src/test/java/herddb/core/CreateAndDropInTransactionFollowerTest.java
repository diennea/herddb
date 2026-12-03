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
import static herddb.core.TestUtils.newServerConfigurationWithAutoPort;
import static herddb.core.TestUtils.roolbackTransaction;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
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
 * A follower removes the tables and indexes created and then dropped by a transaction, whatever the
 * outcome of the transaction, also when it restarted from a checkpoint of its own taken while the
 * transaction was pending: the objects then boot from that checkpoint as committed ones, and the
 * ROLLBACK or COMMIT read from the log applies to the transaction restored from it.
 */
public class CreateAndDropInTransactionFollowerTest {

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private ZKTestEnv testEnv;
    private ServerConfiguration serverconfig1;
    private ServerConfiguration serverconfig2;
    private int nextKey = 100;

    @Before
    public void startZooKeeper() throws Exception {
        testEnv = new ZKTestEnv(folder.newFolder().toPath());
        testEnv.startBookieAndInitCluster();
        serverconfig1 = newServerConfigurationWithAutoPort(folder.newFolder().toPath());
        serverconfig1.set(ServerConfiguration.PROPERTY_NODEID, "server1");
        serverconfig1.set(ServerConfiguration.PROPERTY_MODE, ServerConfiguration.PROPERTY_MODE_CLUSTER);
        serverconfig1.set(ServerConfiguration.PROPERTY_ZOOKEEPER_ADDRESS, testEnv.getAddress());
        serverconfig1.set(ServerConfiguration.PROPERTY_ZOOKEEPER_PATH, testEnv.getPath());
        serverconfig1.set(ServerConfiguration.PROPERTY_ZOOKEEPER_SESSIONTIMEOUT, testEnv.getTimeout());
        serverconfig1.set(ServerConfiguration.PROPERTY_ENFORCE_LEADERSHIP, false);
        serverconfig1.set(ServerConfiguration.PROPERTY_BOOKKEEPER_MAX_IDLE_TIME, 0);
        serverconfig2 = serverconfig1.copy()
                .set(ServerConfiguration.PROPERTY_NODEID, "server2")
                .set(ServerConfiguration.PROPERTY_BASEDIR, folder.newFolder().toPath().toAbsolutePath());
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

    /**
     * Waits until the follower has applied every entry written so far by the leader. A follower
     * reads an entry once the last add confirmed of the ledger has moved past it, so two records are
     * inserted and the follower is waited for the first one.
     */
    private void waitForFollower(DBManager leader, DBManager follower) throws Exception {
        int key = nextKey;
        nextKey += 2;
        executeUpdate(leader, "INSERT INTO tblspace1.t (k,v) values(?,?)", Arrays.asList(key, key));
        executeUpdate(leader, "INSERT INTO tblspace1.t (k,v) values(?,?)", Arrays.asList(key + 1, key + 1));
        herddb.utils.TestUtils.waitForCondition(() -> found(follower, key), herddb.utils.TestUtils.NOOP, 100);
    }

    /**
     * In one transaction: a table with an index, dropped with DROP TABLE, and a HASH and a BRIN
     * index on an existing table, each dropped with DROP INDEX.
     */
    private static long createAndDrop(DBManager leader) throws Exception {
        long tx = beginTransaction(leader, "tblspace1");
        TransactionContext context = new TransactionContext(tx);
        execute(leader, "CREATE TABLE tblspace1.x (k int primary key, v int)", Collections.emptyList(), context);
        executeUpdate(leader, "INSERT INTO tblspace1.x (k,v) values(1,1)", Collections.emptyList(), context);
        execute(leader, "CREATE HASH INDEX ix ON tblspace1.x(v)", Collections.emptyList(), context);
        execute(leader, "DROP TABLE tblspace1.x", Collections.emptyList(), context);
        execute(leader, "CREATE HASH INDEX ih ON tblspace1.t(v)", Collections.emptyList(), context);
        execute(leader, "DROP INDEX tblspace1.ih", Collections.emptyList(), context);
        execute(leader, "CREATE BRIN INDEX ib ON tblspace1.t(v)", Collections.emptyList(), context);
        execute(leader, "DROP INDEX tblspace1.ib", Collections.emptyList(), context);
        return tx;
    }

    private static void assertGone(DBManager manager, long tx) {
        TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
        String node = manager.getNodeId();
        assertNull(node, tableSpaceManager.getTransaction(tx));
        assertNull(node, tableSpaceManager.getTableManager("x"));
        assertNull(node, tableSpaceManager.getIndexesOnTable("x"));
        Map<String, AbstractIndexManager> indexes = tableSpaceManager.getIndexesOnTable("t");
        assertEquals(node, Collections.singleton("iv"), indexes.keySet());
    }

    private void runScenario(boolean commit) throws Exception {
        try (Server server1 = new Server(serverconfig1)) {
            server1.start();
            server1.waitForStandaloneBoot();
            DBManager leader = server1.getManager();
            long tx;
            try (Server server2 = new Server(serverconfig2)) {
                server2.start();
                leader.executeStatement(new CreateTableSpaceStatement("tblspace1", new HashSet<>(Arrays.asList("server1", "server2")), "server1", 1, 0, 0),
                        StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
                server1.waitForTableSpaceBoot("tblspace1", 30000, true);
                server2.waitForTableSpaceBoot("tblspace1", 30000, false);
                DBManager follower = server2.getManager();
                execute(leader, "CREATE TABLE tblspace1.t (k int primary key, v int)", Collections.emptyList());
                execute(leader, "CREATE HASH INDEX iv ON tblspace1.t(v)", Collections.emptyList());
                executeUpdate(leader, "INSERT INTO tblspace1.t (k,v) values(1,1)", Collections.emptyList());

                // completed while the follower is running
                long first = createAndDrop(leader);
                if (commit) {
                    commitTransaction(leader, "tblspace1", first);
                } else {
                    roolbackTransaction(leader, "tblspace1", first);
                }
                waitForFollower(leader, follower);
                assertGone(leader, first);
                assertGone(follower, first);

                // pending when the follower takes a checkpoint and stops
                tx = createAndDrop(leader);
                waitForFollower(leader, follower);
                assertNotNull(follower.getTableSpaceManager("tblspace1").getTransaction(tx));
                follower.checkpoint();
            }
            if (commit) {
                commitTransaction(leader, "tblspace1", tx);
            } else {
                roolbackTransaction(leader, "tblspace1", tx);
            }
            assertGone(leader, tx);
            try (Server server2 = new Server(serverconfig2)) {
                server2.start();
                server2.waitForTableSpaceBoot("tblspace1", 30000, false);
                DBManager follower = server2.getManager();
                waitForFollower(leader, follower);
                assertGone(follower, tx);
                follower.checkpoint();
            }
            // and from the checkpoint written after the completion
            try (Server server2 = new Server(serverconfig2)) {
                server2.start();
                server2.waitForTableSpaceBoot("tblspace1", 30000, false);
                DBManager follower = server2.getManager();
                waitForFollower(leader, follower);
                assertGone(follower, tx);
            }
        }
    }

    @Test
    public void rollback() throws Exception {
        runScenario(false);
    }

    @Test
    public void commit() throws Exception {
        runScenario(true);
    }
}
