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
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import herddb.client.ClientConfiguration;
import herddb.client.HDBClient;
import herddb.client.HDBConnection;
import herddb.client.TableSpaceDumpReceiver;
import herddb.core.AbstractTableManager;
import herddb.core.TableSpaceManager;
import herddb.core.TestUtils;
import herddb.log.LogSequenceNumber;
import herddb.model.Record;
import herddb.model.StatementEvaluationContext;
import herddb.model.TransactionContext;
import herddb.model.commands.CreateTableSpaceStatement;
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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * In cluster mode a follower keeps its own copy of the data of the tablespace, so it can serve a
 * dump, for instance a backup pointed at it, even when leadership is enforced.
 */
public class ClusterFollowerDumpTableSpaceTest {

    private static final String TABLESPACE = "tblspace1";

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
        serverconfig.set(ServerConfiguration.PROPERTY_MODE, ServerConfiguration.PROPERTY_MODE_CLUSTER);
        serverconfig.set(ServerConfiguration.PROPERTY_ZOOKEEPER_ADDRESS, testEnv.getAddress());
        serverconfig.set(ServerConfiguration.PROPERTY_ZOOKEEPER_PATH, testEnv.getPath());
        serverconfig.set(ServerConfiguration.PROPERTY_ZOOKEEPER_SESSIONTIMEOUT, testEnv.getTimeout());
        // leadership is enforced, as by default
        serverconfig.set(ServerConfiguration.PROPERTY_ENFORCE_LEADERSHIP, true);
        return serverconfig;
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
    }

    /**
     * Dumps the tablespace from the given node, whatever the leader is, and returns the number of
     * dumped records.
     */
    private int dump(Server server) throws Exception {
        try (HDBClient client = new HDBClient(new ClientConfiguration(folder.newFolder().toPath()))) {
            client.setClientSideMetadataProvider(new StaticClientSideMetadataProvider(server));
            try (HDBConnection connection = client.openConnection()) {
                RecordingDumpReceiver receiver = new RecordingDumpReceiver();
                connection.dumpTableSpace(TABLESPACE, receiver, 10, false);
                // the dump goes on asynchronously, the connection must stay open until it ends
                return receiver.outcome.get(1, TimeUnit.MINUTES);
            }
        }
    }

    @Test
    public void testFollowerServesADump() throws Exception {
        try (Server server_1 = new Server(newServerConfiguration("server1"));
             Server server_2 = new Server(newServerConfiguration("server2"))) {
            server_1.start();
            server_1.waitForStandaloneBoot();
            server_2.start();

            server_1.getManager().executeStatement(new CreateTableSpaceStatement(TABLESPACE,
                    new HashSet<>(Arrays.asList("server1", "server2")), "server1", 1, 0, 0),
                    StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
            server_1.waitForTableSpaceBoot(TABLESPACE, 30000, true);
            server_2.waitForTableSpaceBoot(TABLESPACE, 30000, false);

            TestUtils.execute(server_1.getManager(), "CREATE TABLE " + TABLESPACE + ".t1 (c int primary key)", Collections.emptyList());
            for (int i = 1; i <= 4; i++) {
                TestUtils.executeUpdate(server_1.getManager(), "INSERT INTO " + TABLESPACE + ".t1 (c) values (?)", Collections.singletonList(i));
            }
            // one more write, so that the follower can read the previous ones (last add confirmed)
            TestUtils.executeUpdate(server_1.getManager(), "INSERT INTO " + TABLESPACE + ".t1 (c) values (?)", Collections.singletonList(5));

            TableSpaceManager follower = server_2.getManager().getTableSpaceManager(TABLESPACE);
            assertFalse(follower.isLeader());
            assertFalse(follower.isDisklessFollower());
            long replicated = 0;
            // the last record may not be readable yet by the follower
            for (int i = 0; i < 300 && replicated < 4; i++) {
                AbstractTableManager table = follower.getTableManager("t1");
                try {
                    replicated = table == null ? 0 : table.getStats().getTablesize();
                } catch (DataStorageManagerException notStartedYet) {
                    // the follower is still creating the table
                    replicated = 0;
                }
                Thread.sleep(100);
            }
            assertTrue(replicated >= 4);

            // the follower dumps its own copy of the data
            int dumped = dump(server_2);
            assertTrue("dumped " + dumped + " records", dumped >= 4 && dumped <= 5);
        }
    }
}
