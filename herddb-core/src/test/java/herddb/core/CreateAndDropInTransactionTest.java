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
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import herddb.file.FileCommitLogManager;
import herddb.file.FileDataStorageManager;
import herddb.file.FileMetadataStorageManager;
import herddb.model.DataScanner;
import herddb.model.StatementEvaluationContext;
import herddb.model.TransactionContext;
import herddb.model.commands.CreateTableSpaceStatement;
import herddb.server.ServerConfiguration;
import herddb.utils.DataAccessor;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * A table or an index created and then dropped by the same transaction belongs to that transaction
 * until it completes. Whatever the outcome, nothing of it may survive: a ROLLBACK removes it because
 * the transaction created it, a COMMIT because the transaction dropped it. This must hold on the
 * leader, on the replay of the log and when the transaction was pending at a checkpoint, so that
 * after a restart the object boots from the checkpoint as a committed one and the transaction is
 * restored from it.
 */
public class CreateAndDropInTransactionTest {

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private Path metadataPath;
    private Path dataPath;
    private Path logsPath;
    private Path tmpPath;

    /**
     * A table or an index that a transaction creates and then drops.
     */
    private abstract static class SchemaObject {

        final String description;
        /**
         * uuids of the tables and indexes created by the transaction, whose files must not survive
         */
        final List<String> uuids = new ArrayList<>();

        SchemaObject(String description) {
            this.description = description;
        }

        abstract void createAndDrop(DBManager manager, long tx) throws Exception;

        abstract void assertGone(DBManager manager) throws Exception;

        /**
         * Creates the object again, outside any transaction, and uses it.
         */
        abstract void createAgainAndUse(DBManager manager) throws Exception;

        @Override
        public String toString() {
            return description;
        }
    }

    /**
     * A table, with some records and an index, created and dropped by the transaction. DROP TABLE
     * also drops the index.
     */
    private static SchemaObject table() {
        return new SchemaObject("table") {
            @Override
            void createAndDrop(DBManager manager, long tx) throws Exception {
                TransactionContext context = new TransactionContext(tx);
                execute(manager, "CREATE TABLE tblspace1.x (k int primary key, v int)", Collections.emptyList(), context);
                executeUpdate(manager, "INSERT INTO tblspace1.x (k,v) values(1,1)", Collections.emptyList(), context);
                execute(manager, "CREATE HASH INDEX ix ON tblspace1.x(v)", Collections.emptyList(), context);
                TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
                uuids.add(tableSpaceManager.getTableManager("x").getTable().uuid);
                uuids.add(tableSpaceManager.getIndexesOnTable("x").get("ix").getIndex().uuid);
                execute(manager, "DROP TABLE tblspace1.x", Collections.emptyList(), context);
            }

            @Override
            void assertGone(DBManager manager) throws Exception {
                TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
                assertNull(tableSpaceManager.getTableManager("x"));
                assertNull(tableSpaceManager.getIndexesOnTable("x"));
                assertFalse(inSystemTable(manager, "SELECT table_name FROM tblspace1.systables WHERE table_name=?", "x"));
                assertFalse(inSystemTable(manager, "SELECT index_name FROM tblspace1.sysindexes WHERE index_name=?", "ix"));
            }

            @Override
            void createAgainAndUse(DBManager manager) throws Exception {
                execute(manager, "CREATE TABLE tblspace1.x (k int primary key, v int)", Collections.emptyList());
                execute(manager, "CREATE HASH INDEX ix ON tblspace1.x(v)", Collections.emptyList());
                executeUpdate(manager, "INSERT INTO tblspace1.x (k,v) values(2,2)", Collections.emptyList());
                assertEquals(Arrays.asList("2"), keys(manager, "SELECT k FROM tblspace1.x ORDER BY k"));
                assertEquals(Arrays.asList("2"), keys(manager, "SELECT k FROM tblspace1.x WHERE v=2"));
            }
        };
    }

    /**
     * An index of the given type, on a table that existed before the transaction, created and
     * dropped by the transaction.
     */
    private static SchemaObject index(String type) {
        return new SchemaObject(type + " index") {
            @Override
            void createAndDrop(DBManager manager, long tx) throws Exception {
                TransactionContext context = new TransactionContext(tx);
                execute(manager, "CREATE " + type + " INDEX iv ON tblspace1.t(v)", Collections.emptyList(), context);
                uuids.add(manager.getTableSpaceManager("tblspace1").getIndexesOnTable("t").get("iv").getIndex().uuid);
                execute(manager, "DROP INDEX tblspace1.iv", Collections.emptyList(), context);
            }

            @Override
            void assertGone(DBManager manager) throws Exception {
                Map<String, AbstractIndexManager> indexes = manager.getTableSpaceManager("tblspace1").getIndexesOnTable("t");
                assertTrue("iv still registered", indexes == null || !indexes.containsKey("iv"));
                assertFalse("iv still in SYSINDEXES", inSystemTable(manager, "SELECT index_name FROM tblspace1.sysindexes WHERE index_name=?", "iv"));
            }

            @Override
            void createAgainAndUse(DBManager manager) throws Exception {
                execute(manager, "CREATE " + type + " INDEX iv ON tblspace1.t(v)", Collections.emptyList());
                executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(3,3)", Collections.emptyList());
                assertEquals(Arrays.asList("3"), keys(manager, "SELECT k FROM tblspace1.t WHERE v=3"));
            }
        };
    }

    private interface Scenario {
        void run(SchemaObject object) throws Exception;
    }

    /**
     * Runs the scenario for a table and for each type of index, each one on a new tablespace, and
     * reports the failures of all of them.
     */
    private static void forEachSchemaObject(Scenario scenario) throws Exception {
        List<String> failures = new ArrayList<>();
        for (SchemaObject object : Arrays.asList(table(), index("HASH"), index("BRIN"))) {
            try {
                scenario.run(object);
            } catch (AssertionError failure) {
                failures.add(object.description + ": " + failure);
            }
        }
        assertEquals(Collections.emptyList(), failures);
    }

    private static boolean inSystemTable(DBManager manager, String query, String name) throws Exception {
        try (DataScanner scan = scan(manager, query, Arrays.asList(name))) {
            return !scan.consume().isEmpty();
        }
    }

    private static List<String> keys(DBManager manager, String query) throws Exception {
        try (DataScanner scan = scan(manager, query, Collections.emptyList())) {
            List<String> result = new ArrayList<>();
            for (DataAccessor row : scan.consume()) {
                result.add(String.valueOf(row.get("k")));
            }
            return result;
        }
    }

    private DBManager startManager() throws Exception {
        DBManager manager = new DBManager("localhost",
                new FileMetadataStorageManager(metadataPath),
                new FileDataStorageManager(dataPath),
                new FileCommitLogManager(logsPath),
                tmpPath, null, new ServerConfiguration(), null);
        manager.start();
        return manager;
    }

    private DBManager startNewTableSpace() throws Exception {
        metadataPath = folder.newFolder().toPath();
        dataPath = folder.newFolder().toPath();
        logsPath = folder.newFolder().toPath();
        tmpPath = folder.newFolder().toPath();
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
        assertTrue("the tablespace did not boot", manager.waitForTablespace("tblspace1", 20000));
        return manager;
    }

    /**
     * Checks that nothing of the object is left: neither in the tablespace nor in the data
     * directory, and that the transaction is gone.
     */
    private void assertGone(DBManager manager, SchemaObject object, long tx) throws Exception {
        assertNull(object.description, manager.getTableSpaceManager("tblspace1").getTransaction(tx));
        object.assertGone(manager);
        List<String> files;
        try (Stream<Path> walk = Files.walk(dataPath)) {
            files = walk
                    .map(path -> path.getFileName().toString())
                    .filter(name -> object.uuids.stream().anyMatch(name::startsWith))
                    .collect(Collectors.toList());
        }
        assertEquals(object.description + ": files left in the data directory", Collections.emptyList(), files);
    }

    @Test
    public void rollbackOnTheLeader() throws Exception {
        forEachSchemaObject(object -> {
            long tx;
            try (DBManager manager = startNewTableSpace()) {
                tx = beginTransaction(manager, "tblspace1");
                object.createAndDrop(manager, tx);
                roolbackTransaction(manager, "tblspace1", tx);
                assertGone(manager, object, tx);
                manager.checkpoint();
            }
            try (DBManager manager = restart()) {
                assertGone(manager, object, tx);
                object.createAgainAndUse(manager);
            }
        });
    }

    /**
     * The replay of the log, from a checkpoint taken before the transaction began, applies the same
     * ROLLBACK.
     */
    @Test
    public void rollbackReplayedWithoutCheckpoint() throws Exception {
        forEachSchemaObject(object -> {
            long tx;
            try (DBManager manager = startNewTableSpace()) {
                manager.checkpoint();
                tx = beginTransaction(manager, "tblspace1");
                object.createAndDrop(manager, tx);
                roolbackTransaction(manager, "tblspace1", tx);
            }
            try (DBManager manager = restart()) {
                assertGone(manager, object, tx);
                manager.checkpoint();
            }
            try (DBManager manager = restart()) {
                assertGone(manager, object, tx);
                object.createAgainAndUse(manager);
            }
        });
    }

    /**
     * A checkpoint taken while the transaction is pending stores the object among the committed ones
     * and the transaction among the pending ones. After the restart the leader rolls back the restored
     * transaction when it starts, and that ROLLBACK must remove the object.
     */
    @Test
    public void pendingAtCheckpointRolledBackWhenTheLeaderStarts() throws Exception {
        forEachSchemaObject(object -> {
            long tx;
            try (DBManager manager = startNewTableSpace()) {
                tx = beginTransaction(manager, "tblspace1");
                object.createAndDrop(manager, tx);
                manager.checkpoint();
            }
            try (DBManager manager = restart()) {
                assertGone(manager, object, tx);
            }
            // again, without any checkpoint after the ROLLBACK
            try (DBManager manager = restart()) {
                assertGone(manager, object, tx);
                manager.checkpoint();
            }
            try (DBManager manager = restart()) {
                assertGone(manager, object, tx);
                object.createAgainAndUse(manager);
            }
        });
    }

    /**
     * Same as {@link #pendingAtCheckpointRolledBackWhenTheLeaderStarts()}, but the ROLLBACK is
     * written to the log before the restart: the replay applies it to the transaction restored from
     * the checkpoint.
     */
    @Test
    public void pendingAtCheckpointRollbackReplayed() throws Exception {
        forEachSchemaObject(object -> {
            long tx;
            try (DBManager manager = startNewTableSpace()) {
                tx = beginTransaction(manager, "tblspace1");
                object.createAndDrop(manager, tx);
                manager.checkpoint();
                roolbackTransaction(manager, "tblspace1", tx);
                assertGone(manager, object, tx);
            }
            try (DBManager manager = restart()) {
                assertGone(manager, object, tx);
                manager.checkpoint();
            }
            try (DBManager manager = restart()) {
                assertGone(manager, object, tx);
                object.createAgainAndUse(manager);
            }
        });
    }

    @Test
    public void commitOnTheLeader() throws Exception {
        forEachSchemaObject(object -> {
            long tx;
            try (DBManager manager = startNewTableSpace()) {
                tx = beginTransaction(manager, "tblspace1");
                object.createAndDrop(manager, tx);
                commitTransaction(manager, "tblspace1", tx);
                assertGone(manager, object, tx);
                manager.checkpoint();
            }
            try (DBManager manager = restart()) {
                assertGone(manager, object, tx);
                object.createAgainAndUse(manager);
            }
        });
    }

    @Test
    public void commitReplayedWithoutCheckpoint() throws Exception {
        forEachSchemaObject(object -> {
            long tx;
            try (DBManager manager = startNewTableSpace()) {
                manager.checkpoint();
                tx = beginTransaction(manager, "tblspace1");
                object.createAndDrop(manager, tx);
                commitTransaction(manager, "tblspace1", tx);
            }
            try (DBManager manager = restart()) {
                assertGone(manager, object, tx);
                object.createAgainAndUse(manager);
            }
        });
    }

    @Test
    public void pendingAtCheckpointCommitReplayed() throws Exception {
        forEachSchemaObject(object -> {
            long tx;
            try (DBManager manager = startNewTableSpace()) {
                tx = beginTransaction(manager, "tblspace1");
                object.createAndDrop(manager, tx);
                manager.checkpoint();
                commitTransaction(manager, "tblspace1", tx);
                assertGone(manager, object, tx);
            }
            try (DBManager manager = restart()) {
                assertGone(manager, object, tx);
                manager.checkpoint();
            }
            try (DBManager manager = restart()) {
                assertGone(manager, object, tx);
                object.createAgainAndUse(manager);
            }
        });
    }
}
