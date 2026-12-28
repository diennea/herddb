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

package herddb.cluster.bookkeeper;

import static herddb.core.TestUtils.newServerConfigurationWithAutoPort;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import herddb.cluster.BookKeeperDataStorageManager;
import herddb.cluster.BookkeeperCommitLogManager;
import herddb.cluster.ZookeeperMetadataStorageManager;
import herddb.model.Record;
import herddb.server.ServerConfiguration;
import herddb.storage.DataStorageManagerException;
import herddb.utils.Bytes;
import herddb.utils.ZKTestEnv;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import org.apache.bookkeeper.client.api.ListLedgersResult;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * A page write that does not complete must not leave its ledger behind: nothing references it, and
 * it would never be deleted.
 */
public class BookKeeperDataStorageManagerWriteFailureTest {

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private ZKTestEnv testEnv;

    @Before
    public void setup() throws Exception {
        testEnv = new ZKTestEnv(folder.newFolder("zk").toPath());
        testEnv.startBookieAndInitCluster();
    }

    @After
    public void stop() throws Exception {
        if (testEnv != null) {
            testEnv.close();
        }
        testEnv = null;
    }

    private BookkeeperCommitLogManager newLogManager(ZookeeperMetadataStorageManager metadata) {
        ServerConfiguration configuration = newServerConfigurationWithAutoPort();
        // an append to a paused bookie fails quickly
        configuration.set("bookkeeper.addEntryTimeoutSec", 1);
        return new BookkeeperCommitLogManager(metadata, configuration, NullStatsLogger.INSTANCE);
    }

    /**
     * A page write whose append fails, the ledger already created: the ledger must be deleted.
     */
    @Test
    public void ledgerOfAFailedWriteIsDeleted() throws Exception {
        try (ZookeeperMetadataStorageManager metadata = new ZookeeperMetadataStorageManager(testEnv.getAddress(),
                testEnv.getTimeout(), testEnv.getPath());
             BookkeeperCommitLogManager logManager = newLogManager(metadata)) {
            metadata.start();
            logManager.start();
            try (BookKeeperDataStorageManager dataManager = new BookKeeperDataStorageManager("node",
                    folder.newFolder("tmp").toPath(), metadata, logManager)) {
                dataManager.start();
                String tableSpace = UUID.randomUUID().toString();
                List<Record> page = Collections.singletonList(new Record(Bytes.from_int(1), Bytes.from_int(1)));
                assertEquals(Collections.emptyList(), listLedgers(logManager));

                testEnv.pauseBookie();
                try {
                    dataManager.writePage(tableSpace, "t", 1, page);
                    fail("the write must fail, the bookie is paused");
                } catch (DataStorageManagerException expected) {
                } finally {
                    testEnv.resumeBookie();
                }

                long deadline = System.currentTimeMillis() + 10_000;
                List<Long> ledgers = listLedgers(logManager);
                while (!ledgers.isEmpty() && System.currentTimeMillis() < deadline) {
                    Thread.sleep(50);
                    ledgers = listLedgers(logManager);
                }
                assertEquals("the ledger of the failed write must be deleted", Collections.emptyList(), ledgers);

                dataManager.writePage(tableSpace, "t", 1, page);
                assertEquals(1, listLedgers(logManager).size());
            }
        }
    }

    /**
     * A page write failing because the thread has been interrupted keeps the interrupt status of the
     * thread: the table then attempts the write again (see TableManager), instead of failing the
     * tablespace for an interrupt meant for the work of that thread.
     */
    @Test
    public void interruptedWriteKeepsTheInterruptStatus() throws Exception {
        try (ZookeeperMetadataStorageManager metadata = new ZookeeperMetadataStorageManager(testEnv.getAddress(),
                testEnv.getTimeout(), testEnv.getPath());
             BookkeeperCommitLogManager logManager = newLogManager(metadata)) {
            metadata.start();
            logManager.start();
            try (BookKeeperDataStorageManager dataManager = new BookKeeperDataStorageManager("node",
                    folder.newFolder("tmp").toPath(), metadata, logManager)) {
                dataManager.start();
                String tableSpace = UUID.randomUUID().toString();
                List<Record> page = Collections.singletonList(new Record(Bytes.from_int(1), Bytes.from_int(1)));

                Thread.currentThread().interrupt();
                try {
                    dataManager.writePage(tableSpace, "t", 1, page);
                    fail("the write must fail, the thread is interrupted");
                } catch (DataStorageManagerException expected) {
                } finally {
                    assertTrue("the interrupt status must be kept", Thread.interrupted());
                }

                dataManager.writePage(tableSpace, "t", 1, page);
                // nothing left by the interrupted attempt, whether it got to create its ledger or not
                long deadline = System.currentTimeMillis() + 10_000;
                List<Long> ledgers = listLedgers(logManager);
                while (ledgers.size() != 1 && System.currentTimeMillis() < deadline) {
                    Thread.sleep(50);
                    ledgers = listLedgers(logManager);
                }
                assertEquals("only the ledger of the completed write must be left, found " + ledgers, 1, ledgers.size());
            }
        } finally {
            Thread.interrupted();
        }
    }

    private static List<Long> listLedgers(BookkeeperCommitLogManager logManager) throws Exception {
        List<Long> ledgers = new ArrayList<>();
        try (ListLedgersResult result = logManager.getBookKeeper().newListLedgersOp().execute().get()) {
            for (Long ledger : result.toIterable()) {
                ledgers.add(ledger);
            }
        }
        return ledgers;
    }
}
