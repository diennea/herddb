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
import static herddb.core.TestUtils.scan;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import herddb.file.FileCommitLogManager;
import herddb.file.FileDataStorageManager;
import herddb.file.FileMetadataStorageManager;
import herddb.model.ColumnTypes;
import herddb.model.DataScanner;
import herddb.model.Index;
import herddb.model.StatementEvaluationContext;
import herddb.model.StatementExecutionException;
import herddb.model.TableDoesNotExistException;
import herddb.model.TransactionContext;
import herddb.model.commands.CreateIndexStatement;
import herddb.model.commands.CreateTableSpaceStatement;
import herddb.utils.DataAccessor;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * A CREATE INDEX refused by the leader must not reach the log, otherwise its replay fails and the
 * tablespace never boots again.
 * <p>
 * The index statements are built directly, as the planner would do just before a concurrent DROP
 * TABLE: the planner validates the table outside of the tablespace lock. Every test restarts the
 * server without a checkpoint, so that the state after the restart is rebuilt by replaying the log.
 */
public class CreateIndexReplayTest {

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

    private static List<String> rows(DBManager manager) throws Exception {
        try (DataScanner scan = scan(manager, "SELECT k, v FROM tblspace1.t ORDER BY k", Collections.emptyList())) {
            List<String> result = new ArrayList<>();
            for (DataAccessor row : scan.consume()) {
                result.add(row.get("k") + "=" + row.get("v"));
            }
            return result;
        }
    }

    private static Index index(String name, String table, String column) {
        return Index.builder().name(name).table(table).tablespace("tblspace1")
                .type(Index.TYPE_HASH).column(column, ColumnTypes.INTEGER).build();
    }

    private static void createIndex(DBManager manager, Index index, TransactionContext transactionContext) {
        manager.executeStatement(new CreateIndexStatement(index), StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), transactionContext);
    }

    private static Exception createIndexExpectingRefusal(DBManager manager, Index index) {
        try {
            createIndex(manager, index, TransactionContext.NO_TRANSACTION);
        } catch (Exception refusal) {
            return refusal;
        }
        fail("the index must be refused");
        return null;
    }

    @Test
    public void indexOnMissingTableIsRefusedBeforeLogging() throws Exception {
        Exception refusal;
        try (DBManager manager = startNewTableSpace()) {
            refusal = createIndexExpectingRefusal(manager, index("ix", "nosuchtable", "v"));
            assertNull(manager.getTableSpaceManager("tblspace1").getIndexesOnTable("nosuchtable"));
        }
        try (DBManager manager = restart()) {
            assertEquals(Arrays.asList("1=1"), rows(manager));
        }
        assertTrue(refusal.toString(), refusal instanceof TableDoesNotExistException);
    }

    @Test
    public void indexOnMissingColumnIsRefusedBeforeLogging() throws Exception {
        Exception refusal;
        try (DBManager manager = startNewTableSpace()) {
            refusal = createIndexExpectingRefusal(manager, index("ix", "t", "nosuchcolumn"));
            assertNull(manager.getTableSpaceManager("tblspace1").getIndexesOnTable("t"));
        }
        try (DBManager manager = restart()) {
            assertEquals(Arrays.asList("1=1"), rows(manager));
            assertNull(manager.getTableSpaceManager("tblspace1").getIndexesOnTable("t"));
        }
        assertTrue(refusal.toString(), refusal instanceof StatementExecutionException);
        assertTrue(refusal.getMessage(), refusal.getMessage().contains("no such column nosuchcolumn"));
    }

    @Test
    public void indexOnTableOfAnotherTransactionIsRefused() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            long tx = beginTransaction(manager, "tblspace1");
            execute(manager, "CREATE TABLE tblspace1.t2 (k int primary key, v int)", Collections.emptyList(), new TransactionContext(tx));
            try {
                // the table is not visible outside of the transaction which created it
                createIndex(manager, index("ix", "t2", "v"), TransactionContext.NO_TRANSACTION);
                fail("the index must be refused");
            } catch (TableDoesNotExistException expected) {
            }
            // inside the transaction the table is visible
            createIndex(manager, index("ix2", "t2", "v"), new TransactionContext(tx));
            commitTransaction(manager, "tblspace1", tx);
            assertEquals(Collections.singleton("ix2"), manager.getTableSpaceManager("tblspace1").getIndexesOnTable("t2").keySet());
        }
        try (DBManager manager = restart()) {
            assertEquals(Arrays.asList("1=1"), rows(manager));
            assertEquals(Collections.singleton("ix2"), manager.getTableSpaceManager("tblspace1").getIndexesOnTable("t2").keySet());
        }
    }

    @Test
    public void validIndexIsReplayed() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            createIndex(manager, index("ix", "t", "v"), TransactionContext.NO_TRANSACTION);
            assertNotNull(manager.getTableSpaceManager("tblspace1").getIndexesOnTable("t").get("ix"));
        }
        try (DBManager manager = restart()) {
            assertNotNull(manager.getTableSpaceManager("tblspace1").getIndexesOnTable("t").get("ix"));
            try (DataScanner scan = scan(manager, "SELECT k FROM tblspace1.t WHERE v=1", Collections.emptyList())) {
                assertEquals(1, scan.consume().size());
            }
        }
    }
}
