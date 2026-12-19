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
import static herddb.core.TestUtils.execute;
import static herddb.core.TestUtils.executeUpdate;
import static herddb.core.TestUtils.roolbackTransaction;
import static herddb.core.TestUtils.scan;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import herddb.file.FileCommitLogManager;
import herddb.file.FileDataStorageManager;
import herddb.file.FileMetadataStorageManager;
import herddb.log.LogSequenceNumber;
import herddb.model.DataScanner;
import herddb.model.Index;
import herddb.model.StatementEvaluationContext;
import herddb.model.Table;
import herddb.model.TransactionContext;
import herddb.model.commands.CreateTableSpaceStatement;
import herddb.storage.DataStorageManagerException;
import java.nio.file.Path;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * The ROLLBACK of a transaction that created tables or indexes disposes of them, and then, as the
 * COMMIT of a transaction that dropped tables or indexes does, writes the tablespace metadata and
 * clears the plans cache: the plans cached so far may refer to the disposed objects.
 */
public class TransactionalCreateRollbackTest {

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private Path metadataPath;
    private Path dataPath;
    private Path logsPath;
    private Path tmpPath;

    /**
     * Remembers the last metadata written for each tablespace.
     */
    private static final class RecordingDataStorageManager extends FileDataStorageManager {

        final Map<String, List<String>> lastWrittenTables = new ConcurrentHashMap<>();
        final Map<String, List<String>> lastWrittenIndexes = new ConcurrentHashMap<>();

        RecordingDataStorageManager(Path baseDirectory) {
            super(baseDirectory);
        }

        @Override
        public Collection<PostCheckpointAction> writeTables(String tableSpace, LogSequenceNumber sequenceNumber, List<Table> tables,
                List<Index> indexlist, boolean prepareActions) throws DataStorageManagerException {
            lastWrittenTables.put(tableSpace, tables.stream().map(t -> t.name).collect(Collectors.toList()));
            lastWrittenIndexes.put(tableSpace, indexlist.stream().map(i -> i.name).collect(Collectors.toList()));
            return super.writeTables(tableSpace, sequenceNumber, tables, indexlist, prepareActions);
        }
    }

    private RecordingDataStorageManager dataStorageManager;

    private DBManager startManager() throws Exception {
        dataStorageManager = new RecordingDataStorageManager(dataPath);
        DBManager manager = new DBManager("localhost",
                new FileMetadataStorageManager(metadataPath),
                dataStorageManager,
                new FileCommitLogManager(logsPath),
                tmpPath, null);
        manager.start();
        return manager;
    }

    private DBManager startNewTableSpace() throws Exception {
        metadataPath = folder.newFolder("metadata").toPath();
        dataPath = folder.newFolder("data").toPath();
        logsPath = folder.newFolder("logs").toPath();
        tmpPath = folder.newFolder("tmp").toPath();
        DBManager manager = startManager();
        manager.executeStatement(new CreateTableSpaceStatement("tblspace1", Collections.singleton("localhost"), "localhost", 1, 0, 0),
                StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
        assertTrue(manager.waitForTablespace("tblspace1", 10000));
        execute(manager, "CREATE TABLE tblspace1.t (k int primary key, v int)", Collections.emptyList());
        executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(1,1)", Collections.emptyList());
        return manager;
    }

    private DBManager restart() throws Exception {
        DBManager manager = startManager();
        assertTrue("the tablespace did not boot after replaying the log", manager.waitForTablespace("tblspace1", 20000));
        return manager;
    }

    private List<String> lastWrittenTables(DBManager manager) {
        return dataStorageManager.lastWrittenTables.get(manager.getTableSpaceManager("tblspace1").getTableSpaceUUID());
    }

    private List<String> lastWrittenIndexes(DBManager manager) {
        return dataStorageManager.lastWrittenIndexes.get(manager.getTableSpaceManager("tblspace1").getTableSpaceUUID());
    }

    private static boolean indexExists(DBManager manager, String table, String index) {
        Map<String, AbstractIndexManager> indexes = manager.getTableSpaceManager("tblspace1").getIndexesOnTable(table);
        return indexes != null && indexes.containsKey(index);
    }

    private static void populatePlansCache(DBManager manager, String sql, TransactionContext transactionContext) throws Exception {
        try (DataScanner scan = scan(manager, sql, Collections.emptyList(), transactionContext)) {
            scan.consume();
        }
        assertTrue(manager.getPlanner().getCacheSize() > 0);
    }

    @Test
    public void rollbackOfCreateTableClearsThePlansCache() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            long tx = beginTransaction(manager, "tblspace1");
            execute(manager, "CREATE TABLE tblspace1.x (k int primary key)", Collections.emptyList(), new TransactionContext(tx));
            populatePlansCache(manager, "SELECT * FROM tblspace1.x", new TransactionContext(tx));
            roolbackTransaction(manager, "tblspace1", tx);
            assertEquals(0, manager.getPlanner().getCacheSize());
        }
    }

    @Test
    public void rollbackOfCreateIndexClearsThePlansCache() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            long tx = beginTransaction(manager, "tblspace1");
            execute(manager, "CREATE BRIN INDEX iv ON tblspace1.t(v)", Collections.emptyList(), new TransactionContext(tx));
            populatePlansCache(manager, "SELECT * FROM tblspace1.t WHERE v=1", TransactionContext.NO_TRANSACTION);
            roolbackTransaction(manager, "tblspace1", tx);
            assertEquals(0, manager.getPlanner().getCacheSize());
        }
    }

    /**
     * A checkpoint taken while the transaction is pending writes the new index into the metadata;
     * the ROLLBACK writes the metadata again, without it.
     */
    @Test
    public void rollbackOfCreateIndexWritesTheMetadata() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            long tx = beginTransaction(manager, "tblspace1");
            execute(manager, "CREATE BRIN INDEX iv ON tblspace1.t(v)", Collections.emptyList(), new TransactionContext(tx));
            manager.checkpoint();
            assertTrue(lastWrittenIndexes(manager).contains("iv"));
            roolbackTransaction(manager, "tblspace1", tx);
            assertFalse(indexExists(manager, "t", "iv"));
            assertFalse("the metadata still lists the index", lastWrittenIndexes(manager).contains("iv"));
        }
        try (DBManager manager = restart()) {
            assertFalse(indexExists(manager, "t", "iv"));
            manager.checkpoint();
            assertFalse(lastWrittenIndexes(manager).contains("iv"));
        }
        try (DBManager manager = restart()) {
            assertFalse(indexExists(manager, "t", "iv"));
        }
    }

    @Test
    public void rollbackOfCreateTableWritesTheMetadata() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            long tx = beginTransaction(manager, "tblspace1");
            execute(manager, "CREATE TABLE tblspace1.x (k int primary key, v int)", Collections.emptyList(), new TransactionContext(tx));
            execute(manager, "CREATE INDEX xv ON tblspace1.x(v)", Collections.emptyList(), new TransactionContext(tx));
            manager.checkpoint();
            assertTrue(lastWrittenTables(manager).contains("x"));
            assertTrue(lastWrittenIndexes(manager).contains("xv"));
            roolbackTransaction(manager, "tblspace1", tx);
            assertNull(manager.getTableSpaceManager("tblspace1").getTableManager("x"));
            assertFalse("the metadata still lists the table", lastWrittenTables(manager).contains("x"));
            assertFalse("the metadata still lists the index", lastWrittenIndexes(manager).contains("xv"));
        }
        try (DBManager manager = restart()) {
            assertNull(manager.getTableSpaceManager("tblspace1").getTableManager("x"));
            assertTrue(manager.getTableSpaceManager("tblspace1").getTransactions().isEmpty());
        }
    }
}
