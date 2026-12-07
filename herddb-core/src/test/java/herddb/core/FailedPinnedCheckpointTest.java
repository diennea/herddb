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

import static herddb.utils.TestUtils.expectThrows;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import herddb.file.FileCommitLogManager;
import herddb.file.FileDataStorageManager;
import herddb.file.FileMetadataStorageManager;
import herddb.index.blink.BLinkKeyToPageIndex;
import herddb.log.LogSequenceNumber;
import herddb.model.StatementEvaluationContext;
import herddb.model.TransactionContext;
import herddb.model.commands.CreateTableSpaceStatement;
import herddb.storage.IndexStatus;
import herddb.storage.TableStatus;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * A pinned checkpoint, as the one taken at the beginning of a dump, that fails after some tables
 * were checkpointed must not leave their pins in the data storage manager, which outlives the
 * tablespace manager: nobody would ever release them.
 */
public class FailedPinnedCheckpointTest {

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    /**
     * Exposes the pins held by the data storage manager.
     */
    private static final class PinInspectingDataStorageManager extends FileDataStorageManager {

        PinInspectingDataStorageManager(Path baseDirectory) {
            super(baseDirectory);
        }

        boolean hasTablePins(String tableSpaceUUID, String tableUUID) {
            // with pin=false these methods only return the current pins
            TableStatus probe = new TableStatus(tableUUID, LogSequenceNumber.START_OF_TIME, null, 0, Collections.emptyMap());
            return !pinTableAndGetPages(tableSpaceUUID, tableUUID, probe, false).isEmpty()
                    || !pinTableAndGetCheckpoints(tableSpaceUUID, tableUUID, probe, false).isEmpty();
        }

        boolean hasIndexPins(String tableSpaceUUID, String indexName) {
            IndexStatus probe = new IndexStatus(indexName, LogSequenceNumber.START_OF_TIME, 0, null, null);
            return !pinIndexAndGetPages(tableSpaceUUID, indexName, probe, false).isEmpty()
                    || !pinIndexAndGetCheckpoints(tableSpaceUUID, indexName, probe, false).isEmpty();
        }
    }

    /**
     * Lists, for each pin owner of the user tables of the tablespace (the table, its primary key and
     * its secondary indexes), whether it holds any pin.
     */
    private static List<String> pinnedObjects(PinInspectingDataStorageManager dataStorageManager, TableSpaceManager tableSpaceManager) {
        String tableSpaceUUID = tableSpaceManager.getTableSpaceUUID();
        List<String> pinned = new ArrayList<>();
        for (String tableName : new String[]{"t1", "t2"}) {
            String tableUUID = tableSpaceManager.getTableManager(tableName).getTable().uuid;
            if (dataStorageManager.hasTablePins(tableSpaceUUID, tableUUID)) {
                pinned.add("table " + tableName);
            }
            if (dataStorageManager.hasIndexPins(tableSpaceUUID, BLinkKeyToPageIndex.deriveIndexName(tableUUID))) {
                pinned.add("primary key of " + tableName);
            }
            Map<String, AbstractIndexManager> indexes = tableSpaceManager.getIndexesOnTable(tableName);
            if (indexes != null) {
                for (AbstractIndexManager index : indexes.values()) {
                    if (dataStorageManager.hasIndexPins(tableSpaceUUID, index.getIndex().uuid)) {
                        pinned.add("index " + index.getIndexName());
                    }
                }
            }
        }
        return pinned;
    }

    @Test
    public void testFailedPinnedCheckpointReleasesThePins() throws Exception {
        Path dataPath = folder.newFolder("data").toPath();
        Path logsPath = folder.newFolder("logs").toPath();
        Path metadataPath = folder.newFolder("metadata").toPath();
        Path tmpDir = folder.newFolder("tmpDir").toPath();
        PinInspectingDataStorageManager dataStorageManager = new PinInspectingDataStorageManager(dataPath);
        String nodeId = "localhost";
        try (DBManager manager = new DBManager(nodeId,
                new FileMetadataStorageManager(metadataPath),
                dataStorageManager,
                new FileCommitLogManager(logsPath),
                tmpDir, null)) {
            manager.start();
            CreateTableSpaceStatement st1 = new CreateTableSpaceStatement("tblspace1", Collections.singleton(nodeId), nodeId, 1, 0, 0);
            manager.executeStatement(st1, StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
            assertTrue(manager.waitForTablespace("tblspace1", 10000));

            for (String tableName : new String[]{"t1", "t2"}) {
                TestUtils.execute(manager, "CREATE TABLE tblspace1." + tableName + " (id string primary key, name string)", Collections.emptyList());
                TestUtils.execute(manager, "CREATE HASH INDEX " + tableName + "_name ON tblspace1." + tableName + "(name)", Collections.emptyList());
                for (int i = 0; i < 10; i++) {
                    TestUtils.executeUpdate(manager, "INSERT INTO tblspace1." + tableName + " (id, name) values (?, ?)", Arrays.asList("k" + i, "n" + i));
                }
            }
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");

            // a pinned checkpoint that succeeds pins every table, its primary key and its indexes, until
            // the caller releases them
            assertNotNull(tableSpaceManager.checkpoint(true, true, false));
            assertEquals(6, pinnedObjects(dataStorageManager, tableSpaceManager).size());
            // every table is checkpointed at the position of the checkpoint of the tablespace
            LogSequenceNumber checkpointPosition = dataStorageManager.getLastcheckpointSequenceNumber(tableSpaceManager.getTableSpaceUUID());
            for (String tableName : new String[]{"t1", "t2"}) {
                tableSpaceManager.getTableManager(tableName).unpinCheckpoint(checkpointPosition);
            }
            assertEquals(Collections.emptyList(), pinnedObjects(dataStorageManager, tableSpaceManager));

            // a pinned checkpoint that fails after the first table returns nothing that the caller could
            // unpin: it releases the pins itself
            TestUtils.executeUpdate(manager, "INSERT INTO tblspace1.t1 (id, name) values ('k100', 'n100')", Collections.emptyList());
            TestUtils.executeUpdate(manager, "INSERT INTO tblspace1.t2 (id, name) values ('k100', 'n100')", Collections.emptyList());
            tableSpaceManager.setAfterTableCheckPointAction(() -> {
                throw new IllegalStateException("simulated failure after the checkpoint of a table");
            });
            expectThrows(IllegalStateException.class, () -> tableSpaceManager.checkpoint(true, true, false));
            assertEquals(Collections.emptyList(), pinnedObjects(dataStorageManager, tableSpaceManager));

            // the tablespace is still usable, and a later checkpoint works
            tableSpaceManager.setAfterTableCheckPointAction(null);
            assertFalse(tableSpaceManager.isFailed());
            TestUtils.executeUpdate(manager, "INSERT INTO tblspace1.t1 (id, name) values ('k101', 'n101')", Collections.emptyList());
            tableSpaceManager.checkpoint(true, false, false);
            assertEquals(Collections.emptyList(), pinnedObjects(dataStorageManager, tableSpaceManager));
        }
    }
}
