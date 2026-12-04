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
import static org.junit.Assert.assertTrue;
import herddb.client.ClientConfiguration;
import herddb.client.HDBClient;
import herddb.client.HDBConnection;
import herddb.client.TableSpaceDumpReceiver;
import herddb.client.impl.LeaderChangedException;
import herddb.core.TableSpaceManager;
import herddb.core.TestUtils;
import herddb.log.LogSequenceNumber;
import herddb.model.Record;
import herddb.model.StatementEvaluationContext;
import herddb.model.TableSpace;
import herddb.model.TransactionContext;
import herddb.model.commands.AlterTableSpaceStatement;
import herddb.server.Server;
import herddb.server.ServerConfiguration;
import herddb.server.StaticClientSideMetadataProvider;
import herddb.storage.DataStorageManagerException;
import herddb.utils.ZKTestEnv;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * A dump of a tablespace in diskless-cluster mode is served only by the leader, and a dump that
 * cannot start leaves the tablespace usable: a follower can still become the leader, and a leader
 * that lost the shared storage is still restarted.
 */
public class DisklessDumpTableSpaceTest {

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

    /**
     * Counts the dumped records and completes when the dump finishes or fails.
     */
    private static final class RecordingDumpReceiver extends TableSpaceDumpReceiver {

        private final CompletableFuture<Integer> outcome = new CompletableFuture<>();
        private final AtomicInteger records = new AtomicInteger();

        @Override
        public void receiveTableDataChunk(List<Record> chunk) throws DataStorageManagerException {
            records.addAndGet(chunk.size());
        }

        @Override
        public void finish(LogSequenceNumber logSequenceNumber) throws DataStorageManagerException {
            outcome.complete(records.get());
        }

        @Override
        public void onError(Throwable error) throws DataStorageManagerException {
            outcome.completeExceptionally(error);
        }

        int waitForRecords() throws Exception {
            return outcome.get(1, TimeUnit.MINUTES);
        }
    }

    /**
     * Starts a dump of the default tablespace on the given node, whatever the leader is.
     */
    private RecordingDumpReceiver dump(Server server) throws Exception {
        try (HDBClient client = new HDBClient(new ClientConfiguration(folder.newFolder().toPath()))) {
            client.setClientSideMetadataProvider(new StaticClientSideMetadataProvider(server));
            try (HDBConnection connection = client.openConnection()) {
                RecordingDumpReceiver receiver = new RecordingDumpReceiver();
                connection.dumpTableSpace(TableSpace.DEFAULT, receiver, 10, false);
                // the dump goes on asynchronously, the connection must stay open until it ends
                try {
                    receiver.outcome.get(1, TimeUnit.MINUTES);
                } catch (ExecutionException ignore) {
                    // reported by waitForRecords
                }
                return receiver;
            }
        }
    }

    @Test
    public void testDumpIsRefusedByAFollower() throws Exception {
        try (Server server_1 = new Server(newServerConfiguration("server1"));
             Server server_2 = new Server(newServerConfiguration("server2"))) {
            server_1.start();
            server_1.waitForStandaloneBoot();
            TestUtils.execute(server_1.getManager(), "CREATE TABLE t1 (c int primary key)", Collections.emptyList());
            TestUtils.executeUpdate(server_1.getManager(), "INSERT INTO t1 (c) values (1)", Collections.emptyList());
            server_2.start();
            assertTrue(waitForRole(server_2, false).isDisklessFollower());

            // a follower in diskless-cluster mode has no data to dump, the client is sent to the leader
            herddb.utils.TestUtils.expectThrows(LeaderChangedException.class, () -> dump(server_2));

            // nothing is left locked on the follower: it can still become the leader
            server_1.getManager().executeStatement(new AlterTableSpaceStatement(TableSpace.DEFAULT,
                    new HashSet<>(Arrays.asList("server1", "server2")), "server2", 1, 0),
                    StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
            waitForRole(server_2, true);
            assertEquals(1, dump(server_2).waitForRecords());
        }
    }

    @Test
    public void testFailedDumpDoesNotBlockTheRestartOfAFencedLeader() throws Exception {
        try (Server server_1 = new Server(newServerConfiguration("server1"));
             Server server_2 = new Server(newServerConfiguration("server2"))) {
            server_1.start();
            server_1.waitForStandaloneBoot();
            TestUtils.execute(server_1.getManager(), "CREATE TABLE t1 (c int primary key)", Collections.emptyList());
            TestUtils.executeUpdate(server_1.getManager(), "INSERT INTO t1 (c) values (1)", Collections.emptyList());
            TableSpaceManager leader = server_1.getManager().getTableSpaceManager(TableSpace.DEFAULT);
            server_2.start();
            waitForRole(server_2, false);

            // another node takes the shared storage, as a full boot of the tablespace does: the
            // checkpoint at the beginning of the dump fails, and so does the dump
            server_2.getManager().getDataStorageManager().initTablespace(leader.getTableSpaceUUID());
            RecordingDumpReceiver failedDump = dump(server_1);
            herddb.utils.TestUtils.expectThrows(ExecutionException.class, failedDump::waitForRecords);
            assertTrue(leader.isFailed());

            // the failed tablespace is restarted, and takes the storage back
            waitForRestartAsLeader(server_1, leader);
            assertEquals(1, dump(server_1).waitForRecords());
        }
    }
}
