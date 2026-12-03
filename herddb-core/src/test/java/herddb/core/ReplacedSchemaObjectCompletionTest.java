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
import static herddb.core.TestUtils.roolbackTransaction;
import static herddb.core.TestUtils.scan;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import herddb.file.FileCommitLogManager;
import herddb.file.FileDataStorageManager;
import herddb.file.FileMetadataStorageManager;
import herddb.log.CommitLogResult;
import herddb.log.LogEntry;
import herddb.log.LogEntryFactory;
import herddb.model.ColumnTypes;
import herddb.model.DataScanner;
import herddb.model.Index;
import herddb.model.StatementEvaluationContext;
import herddb.model.Table;
import herddb.model.TransactionContext;
import herddb.model.commands.CreateTableSpaceStatement;
import java.nio.file.Path;
import java.util.Collections;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Logs written by older releases may hold, while a transaction that created or dropped a table or an
 * index is pending, a non-transactional DROP of that object followed by a CREATE of another object
 * with the same name: those releases did not validate DDL statements against the pending
 * transactions. The COMMIT or ROLLBACK of the transaction must then leave the new object alone, both
 * when applied by the leader and when the log is replayed (after an upgrade, or on a follower behind
 * a leader running an older release).
 * <p>
 * The entries refused by this release are written to the log and applied directly, as an older
 * release would have done. Every test checks the outcome, then restarts the server and checks it
 * again after the replay of the log.
 */
public class ReplacedSchemaObjectCompletionTest {

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private Path metadataPath;
    private Path dataPath;
    private Path logsPath;
    private Path tmpPath;

    private DBManager startManager() throws Exception {
        DBManager manager = new DBManager("localhost",
                new FileMetadataStorageManager(metadataPath),
                new FileDataStorageManager(dataPath),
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

    /**
     * Writes an entry to the log and applies it, as an older release accepting it would have done.
     */
    private static void logAndApply(DBManager manager, LogEntry entry) throws Exception {
        TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
        CommitLogResult pos = tableSpaceManager.getLog().log(entry, true);
        tableSpaceManager.apply(pos, entry, false);
    }

    private static Index newIndexIv() {
        return Index.builder().name("iv").type(Index.TYPE_HASH).table("t").tablespace("tblspace1")
                .column("v", ColumnTypes.INTEGER).build();
    }

    private static Table newTableX() {
        return Table.builder().name("x").tablespace("tblspace1")
                .column("k", ColumnTypes.INTEGER).column("v", ColumnTypes.INTEGER).primaryKey("k").build();
    }

    private static String indexUuid(DBManager manager, String name) {
        AbstractIndexManager index = manager.getTableSpaceManager("tblspace1").getIndexesOnTable("t") == null
                ? null : manager.getTableSpaceManager("tblspace1").getIndexesOnTable("t").get(name);
        assertNotNull("index " + name + " has been disposed of", index);
        return index.getIndex().uuid;
    }

    private static String tableUuid(DBManager manager, String name) {
        AbstractTableManager table = manager.getTableSpaceManager("tblspace1").getTableManager(name);
        assertNotNull("table " + name + " has been disposed of", table);
        return table.getTable().uuid;
    }

    private static int countRows(DBManager manager, String table) throws Exception {
        try (DataScanner scan = scan(manager, "SELECT * FROM tblspace1." + table, Collections.emptyList())) {
            return scan.consume().size();
        }
    }

    /**
     * ROLLBACK of a transaction that created an index, after a non-transactional DROP INDEX of that
     * index and a committed CREATE INDEX with the same name.
     */
    @Test
    public void rollbackKeepsAnIndexReplacingTheIndexCreatedByTheTransaction() throws Exception {
        rollbackKeepsAnIndexReplacingTheIndexCreatedByTheTransaction(false);
    }

    /**
     * The same, with a checkpoint taken while the transaction is pending: the transaction restored
     * from the checkpoint lists the index it created, with its uuid, and the leader rolls it back when
     * it boots.
     */
    @Test
    public void rollbackAtBootKeepsAnIndexReplacingTheIndexCreatedByTheTransaction() throws Exception {
        rollbackKeepsAnIndexReplacingTheIndexCreatedByTheTransaction(true);
    }

    private void rollbackKeepsAnIndexReplacingTheIndexCreatedByTheTransaction(boolean checkpointAndRestart) throws Exception {
        String uuid;
        try (DBManager manager = startNewTableSpace()) {
            long tx = beginTransaction(manager, "tblspace1");
            execute(manager, "CREATE HASH INDEX iv ON tblspace1.t(v)", Collections.emptyList(), new TransactionContext(tx));
            String createdByTransaction = indexUuid(manager, "iv");
            logAndApply(manager, LogEntryFactory.dropIndex("iv", null));
            logAndApply(manager, LogEntryFactory.createIndex(newIndexIv(), null));
            uuid = indexUuid(manager, "iv");
            assertNotEquals(createdByTransaction, uuid);
            if (checkpointAndRestart) {
                manager.checkpoint();
            } else {
                roolbackTransaction(manager, "tblspace1", tx);
                assertEquals(uuid, indexUuid(manager, "iv"));
            }
        }
        try (DBManager manager = restart()) {
            assertTrue(manager.getTableSpaceManager("tblspace1").getTransactions().isEmpty());
            assertEquals(uuid, indexUuid(manager, "iv"));
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(2,2)", Collections.emptyList());
            assertEquals(2, countRows(manager, "t"));
        }
    }

    /**
     * ROLLBACK of a transaction that created a table, after a non-transactional DROP TABLE of that
     * table and a committed CREATE TABLE with the same name.
     */
    @Test
    public void rollbackKeepsATableReplacingTheTableCreatedByTheTransaction() throws Exception {
        rollbackKeepsATableReplacingTheTableCreatedByTheTransaction(false);
    }

    /**
     * The same, with a checkpoint taken while the transaction is pending, see
     * {@link #rollbackAtBootKeepsAnIndexReplacingTheIndexCreatedByTheTransaction()}.
     */
    @Test
    public void rollbackAtBootKeepsATableReplacingTheTableCreatedByTheTransaction() throws Exception {
        rollbackKeepsATableReplacingTheTableCreatedByTheTransaction(true);
    }

    private void rollbackKeepsATableReplacingTheTableCreatedByTheTransaction(boolean checkpointAndRestart) throws Exception {
        String uuid;
        try (DBManager manager = startNewTableSpace()) {
            long tx = beginTransaction(manager, "tblspace1");
            execute(manager, "CREATE TABLE tblspace1.x (k int primary key, v int)", Collections.emptyList(), new TransactionContext(tx));
            String createdByTransaction = tableUuid(manager, "x");
            logAndApply(manager, LogEntryFactory.dropTable("x", null));
            logAndApply(manager, LogEntryFactory.createTable(newTableX(), null));
            uuid = tableUuid(manager, "x");
            assertNotEquals(createdByTransaction, uuid);
            executeUpdate(manager, "INSERT INTO tblspace1.x (k,v) values(1,1)", Collections.emptyList());
            if (checkpointAndRestart) {
                manager.checkpoint();
            } else {
                roolbackTransaction(manager, "tblspace1", tx);
                assertEquals(uuid, tableUuid(manager, "x"));
            }
        }
        try (DBManager manager = restart()) {
            assertTrue(manager.getTableSpaceManager("tblspace1").getTransactions().isEmpty());
            assertEquals(uuid, tableUuid(manager, "x"));
            assertEquals(1, countRows(manager, "x"));
        }
    }

    /**
     * The same, with a checkpoint taken after the non-transactional DROP TABLE and before the CREATE
     * TABLE. The transaction written by the checkpoint must not list the table it created, which no
     * longer exists: restored from the checkpoint, it would boot that table again, and the replay of
     * the CREATE TABLE would then find its name already taken.
     */
    @Test
    public void tableCreatedByTheTransactionAndDisposedOfIsNotRestoredFromACheckpoint() throws Exception {
        String uuid;
        try (DBManager manager = startNewTableSpace()) {
            long tx = beginTransaction(manager, "tblspace1");
            execute(manager, "CREATE TABLE tblspace1.x (k int primary key, v int)", Collections.emptyList(), new TransactionContext(tx));
            logAndApply(manager, LogEntryFactory.dropTable("x", null));
            manager.checkpoint();
            logAndApply(manager, LogEntryFactory.createTable(newTableX(), null));
            uuid = tableUuid(manager, "x");
            executeUpdate(manager, "INSERT INTO tblspace1.x (k,v) values(1,1)", Collections.emptyList());
        }
        try (DBManager manager = restart()) {
            assertTrue(manager.getTableSpaceManager("tblspace1").getTransactions().isEmpty());
            assertEquals(uuid, tableUuid(manager, "x"));
            assertEquals(1, countRows(manager, "x"));
        }
    }

    /**
     * COMMIT of a transaction that dropped an index, after a non-transactional DROP INDEX of that index
     * and a committed CREATE INDEX with the same name. The transaction lists the dropped index by name
     * only, so the drop is forgotten when the index it named is disposed of.
     */
    @Test
    public void commitKeepsAnIndexReplacingTheIndexDroppedByTheTransaction() throws Exception {
        String uuid;
        try (DBManager manager = startNewTableSpace()) {
            execute(manager, "CREATE HASH INDEX iv ON tblspace1.t(v)", Collections.emptyList());
            long tx = beginTransaction(manager, "tblspace1");
            execute(manager, "DROP INDEX tblspace1.iv", Collections.emptyList(), new TransactionContext(tx));
            logAndApply(manager, LogEntryFactory.dropIndex("iv", null));
            logAndApply(manager, LogEntryFactory.createIndex(newIndexIv(), null));
            uuid = indexUuid(manager, "iv");
            commitTransaction(manager, "tblspace1", tx);
            assertEquals(uuid, indexUuid(manager, "iv"));
        }
        try (DBManager manager = restart()) {
            assertTrue(manager.getTableSpaceManager("tblspace1").getTransactions().isEmpty());
            assertEquals(uuid, indexUuid(manager, "iv"));
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(2,2)", Collections.emptyList());
            assertEquals(2, countRows(manager, "t"));
        }
    }

    /**
     * COMMIT of a transaction that dropped a table, after a non-transactional DROP TABLE of that table
     * and a committed CREATE TABLE with the same name.
     */
    @Test
    public void commitKeepsATableReplacingTheTableDroppedByTheTransaction() throws Exception {
        String uuid;
        try (DBManager manager = startNewTableSpace()) {
            execute(manager, "CREATE TABLE tblspace1.x (k int primary key, v int)", Collections.emptyList());
            long tx = beginTransaction(manager, "tblspace1");
            execute(manager, "DROP TABLE tblspace1.x", Collections.emptyList(), new TransactionContext(tx));
            logAndApply(manager, LogEntryFactory.dropTable("x", null));
            logAndApply(manager, LogEntryFactory.createTable(newTableX(), null));
            uuid = tableUuid(manager, "x");
            executeUpdate(manager, "INSERT INTO tblspace1.x (k,v) values(1,1)", Collections.emptyList());
            commitTransaction(manager, "tblspace1", tx);
            assertEquals(uuid, tableUuid(manager, "x"));
        }
        try (DBManager manager = restart()) {
            assertTrue(manager.getTableSpaceManager("tblspace1").getTransactions().isEmpty());
            assertEquals(uuid, tableUuid(manager, "x"));
            assertEquals(1, countRows(manager, "x"));
        }
    }
}
