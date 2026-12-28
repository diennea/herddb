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
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import herddb.file.FileCommitLogManager;
import herddb.file.FileDataStorageManager;
import herddb.file.FileMetadataStorageManager;
import herddb.model.DataScanner;
import herddb.model.StatementEvaluationContext;
import herddb.model.TransactionContext;
import herddb.model.UniqueIndexContraintViolationException;
import herddb.model.commands.CreateTableSpaceStatement;
import herddb.server.ServerConfiguration;
import herddb.utils.DataAccessor;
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
 * An index created inside a transaction belongs to that transaction: a ROLLBACK must dispose of it,
 * also when its table existed before the transaction, on the leader, on the replay of the log and
 * after a restart from a checkpoint taken while the transaction was pending.
 */
public class CreateIndexRollbackTest {

    private static final String[] INDEX_TYPES = {"HASH", "BRIN"};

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
        executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(2,2)", Collections.emptyList());
        return manager;
    }

    private DBManager restart() throws Exception {
        DBManager manager = startManager();
        assertTrue("the tablespace did not boot", manager.waitForTablespace("tblspace1", 20000));
        return manager;
    }

    private static boolean indexExists(DBManager manager, String index) {
        TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
        Map<String, AbstractIndexManager> indexes = tableSpaceManager.getIndexesOnTable("t");
        boolean onTable = indexes != null && indexes.containsKey(index);
        boolean inSysIndexes;
        try (DataScanner scan = scan(manager, "SELECT index_name FROM tblspace1.sysindexes WHERE index_name=?", Arrays.asList(index))) {
            inSysIndexes = !scan.consume().isEmpty();
        } catch (Exception err) {
            throw new RuntimeException(err);
        }
        assertEquals("the index registry and SYSINDEXES disagree about " + index, onTable, inSysIndexes);
        return onTable;
    }

    private static List<String> keysWithValue(DBManager manager, int value) throws Exception {
        try (DataScanner scan = scan(manager, "SELECT k FROM tblspace1.t WHERE v=? ORDER BY k", Arrays.asList((Object) value))) {
            List<String> result = new ArrayList<>();
            for (DataAccessor row : scan.consume()) {
                result.add(String.valueOf(row.get("k")));
            }
            return result;
        }
    }

    @Test
    public void indexCreatedInTransactionIsDisposedOnRollback() throws Exception {
        for (String type : INDEX_TYPES) {
            try (DBManager manager = startNewTableSpace()) {
                long tx = beginTransaction(manager, "tblspace1");
                execute(manager, "CREATE " + type + " INDEX iv ON tblspace1.t(v)", Collections.emptyList(), new TransactionContext(tx));
                assertTrue(indexExists(manager, "iv"));
                roolbackTransaction(manager, "tblspace1", tx);
                assertFalse(type, indexExists(manager, "iv"));
                // the DML keeps working, and the index can be created again
                executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(3,3)", Collections.emptyList());
                manager.checkpoint();
            }
            try (DBManager manager = restart()) {
                assertFalse(type, indexExists(manager, "iv"));
                execute(manager, "CREATE " + type + " INDEX iv ON tblspace1.t(v)", Collections.emptyList());
                assertEquals(Arrays.asList("3"), keysWithValue(manager, 3));
            }
        }
    }

    /**
     * The replay of the log applies the same ROLLBACK.
     */
    @Test
    public void rollbackOfIndexReplayedWithoutCheckpoint() throws Exception {
        for (String type : INDEX_TYPES) {
            try (DBManager manager = startNewTableSpace()) {
                manager.checkpoint();
                long tx = beginTransaction(manager, "tblspace1");
                execute(manager, "CREATE " + type + " INDEX iv ON tblspace1.t(v)", Collections.emptyList(), new TransactionContext(tx));
                roolbackTransaction(manager, "tblspace1", tx);
                executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(3,3)", Collections.emptyList());
            }
            try (DBManager manager = restart()) {
                assertFalse(type, indexExists(manager, "iv"));
                manager.checkpoint();
            }
            try (DBManager manager = restart()) {
                assertFalse(type, indexExists(manager, "iv"));
                assertEquals(Arrays.asList("3"), keysWithValue(manager, 3));
            }
        }
    }

    /**
     * A checkpoint taken while the transaction is pending stores the index among the indexes of the
     * tablespace, and the transaction among the pending ones: after the restart the index boots as
     * a committed one, and the ROLLBACK of the restored transaction must still dispose of it.
     */
    @Test
    public void rollbackOfIndexAfterRestartFromCheckpointWithPendingTransaction() throws Exception {
        for (String type : INDEX_TYPES) {
            long tx;
            try (DBManager manager = startNewTableSpace()) {
                tx = beginTransaction(manager, "tblspace1");
                execute(manager, "CREATE " + type + " INDEX iv ON tblspace1.t(v)", Collections.emptyList(), new TransactionContext(tx));
                manager.checkpoint();
            }
            try (DBManager manager = restart()) {
                // the transaction is restored from the checkpoint, and the leader rolls back every
                // pending transaction when it starts
                assertEquals(type, null, manager.getTableSpaceManager("tblspace1").getTransaction(tx));
                assertFalse(type, indexExists(manager, "iv"));
                manager.checkpoint();
            }
            try (DBManager manager = restart()) {
                assertFalse(type, indexExists(manager, "iv"));
            }
        }
    }

    /**
     * The duplicate check of CREATE UNIQUE INDEX must not rely on a pending DELETE of the creating
     * transaction, which may be rolled back.
     */
    @Test
    public void uniqueIndexRefusedOverValueDeletedByTheCreatingTransaction() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            executeUpdate(manager, "UPDATE tblspace1.t SET v=2 WHERE k=1", Collections.emptyList());
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "DELETE FROM tblspace1.t WHERE k=2", Collections.emptyList(), new TransactionContext(tx));
            try {
                execute(manager, "CREATE UNIQUE INDEX iv ON tblspace1.t(v)", Collections.emptyList(), new TransactionContext(tx));
                fail("CREATE UNIQUE INDEX should have been refused");
            } catch (UniqueIndexContraintViolationException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains("more than one record has v=2"));
            }
            roolbackTransaction(manager, "tblspace1", tx);
            assertFalse(indexExists(manager, "iv"));
            manager.checkpoint();
        }
        try (DBManager manager = restart()) {
            assertFalse(indexExists(manager, "iv"));
            assertEquals(Arrays.asList("1", "2"), keysWithValue(manager, 2));
        }
    }
}
