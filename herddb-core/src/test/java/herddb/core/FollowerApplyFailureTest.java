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
import static herddb.core.TestUtils.newServerConfigurationWithAutoPort;
import static org.junit.Assert.assertTrue;
import herddb.log.LogEntry;
import herddb.log.LogEntryType;
import herddb.model.GetResult;
import herddb.model.StatementEvaluationContext;
import herddb.model.TransactionContext;
import herddb.model.commands.CreateTableSpaceStatement;
import herddb.model.commands.GetStatement;
import herddb.server.Server;
import herddb.server.ServerConfiguration;
import herddb.utils.Bytes;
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
 * A follower that fails to apply an entry of the log marks its tablespace as failed, so that it is
 * restarted and applies the entry again, from its last checkpoint and the log.
 */
public class FollowerApplyFailureTest {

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
        SystemInstrumentation.clear();
        if (testEnv != null) {
            testEnv.close();
        }
    }

    /**
     * Whether the follower has the record. False also when the read fails: it may reach a tablespace
     * that is being closed.
     */
    private static boolean found(DBManager manager, int key) {
        if (manager.getTableSpaceManager("tblspace1") == null) {
            return false;
        }
        try {
            GetResult result = manager.get(new GetStatement("tblspace1", "t", Bytes.from_int(key), null, false),
                    StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
            return result.found();
        } catch (RuntimeException err) {
            return false;
        }
    }

    @Test
    public void followerApplyFailure() throws Exception {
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

            execute(leader, "CREATE TABLE tblspace1.t (k int primary key, v int)", Collections.emptyList());
            executeUpdate(leader, "INSERT INTO tblspace1.t (k,v) values(1,1)", Collections.emptyList());
            executeUpdate(leader, "INSERT INTO tblspace1.t (k,v) values(2,2)", Collections.emptyList());
            herddb.utils.TestUtils.waitForCondition(() -> found(follower, 1), herddb.utils.TestUtils.NOOP, 100);
            TableSpaceManager following = follower.getTableSpaceManager("tblspace1");

            AtomicBoolean armed = new AtomicBoolean(true);
            SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener("tableSpaceApplyEntry") {
                @Override
                public void acceptSingle(Object... args) {
                    TableSpaceManager tableSpaceManager = (TableSpaceManager) args[0];
                    LogEntry entry = (LogEntry) args[1];
                    if (tableSpaceManager.getDbmanager() == follower && entry.type == LogEntryType.INSERT
                            && armed.compareAndSet(true, false)) {
                        throw new IllegalStateException("simulated failure applying " + entry + " on the follower");
                    }
                }
            });
            executeUpdate(leader, "INSERT INTO tblspace1.t (k,v) values(3,3)", Collections.emptyList());
            executeUpdate(leader, "INSERT INTO tblspace1.t (k,v) values(4,4)", Collections.emptyList());
            executeUpdate(leader, "INSERT INTO tblspace1.t (k,v) values(5,5)", Collections.emptyList());

            herddb.utils.TestUtils.waitForCondition(following::isFailed, herddb.utils.TestUtils.NOOP, 100);
            // wait for the restart: the failed instance is being closed, a read could reach it
            herddb.utils.TestUtils.waitForCondition(() -> {
                TableSpaceManager current = follower.getTableSpaceManager("tblspace1");
                return current != null && current != following;
            }, herddb.utils.TestUtils.NOOP, 100);
            // restarted, it applies the entries again from the log
            herddb.utils.TestUtils.waitForCondition(() -> found(follower, 4), herddb.utils.TestUtils.NOOP, 100);
            assertTrue(found(follower, 2));
            assertTrue(found(follower, 3));
            assertTrue(follower.getTableSpaceManager("tblspace1") != following);
        }
    }
}
