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
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import herddb.file.FileCommitLogManager;
import herddb.file.FileDataStorageManager;
import herddb.file.FileMetadataStorageManager;
import herddb.model.DataScanner;
import herddb.model.StatementEvaluationContext;
import herddb.model.StatementExecutionException;
import herddb.model.TransactionContext;
import herddb.model.commands.CreateTableSpaceStatement;
import herddb.model.commands.RollbackTransactionStatement;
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
 * A DDL statement must not make an index or a foreign key depend on a table that a pending
 * transaction is dropping, or that is not visible to the statement: once the drop is committed the
 * index stays registered under a table that does not exist anymore (and is used by any table later
 * created with the same name, although its data has been dropped), and the foreign key refers to a
 * parent table that does not exist.
 * <p>
 * Every test restarts the server without a checkpoint, so that the state after the restart is
 * rebuilt by replaying the log.
 */
public class DdlOnTableDroppedByPendingTransactionTest {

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

    private static List<String> rows(DBManager manager, String table) throws Exception {
        try (DataScanner scan = scan(manager, "SELECT k, v FROM tblspace1." + table + " ORDER BY k", Collections.emptyList())) {
            List<String> result = new ArrayList<>();
            for (DataAccessor row : scan.consume()) {
                result.add(row.get("k") + "=" + row.get("v"));
            }
            return result;
        }
    }

    private static void rollbackTransaction(DBManager manager, String tableSpace, long tx) throws Exception {
        manager.executeStatement(new RollbackTransactionStatement(tableSpace, tx), StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(),
                TransactionContext.NO_TRANSACTION);
    }

    private static void assertRefused(DBManager manager, String sql, TransactionContext transactionContext, String expectedMessage) throws Exception {
        try {
            execute(manager, sql, Collections.emptyList(), transactionContext);
            fail(sql + " must be refused");
        } catch (StatementExecutionException expected) {
            assertTrue(expected.getMessage(), expected.getMessage().contains(expectedMessage));
        }
    }

    @Test
    public void indexOnATableDroppedByAnotherTransactionIsRefused() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            long dropping = beginTransaction(manager, "tblspace1");
            execute(manager, "DROP TABLE tblspace1.t", Collections.emptyList(), new TransactionContext(dropping));

            String message = "table tblspace1.t is being dropped by transaction " + dropping;
            assertRefused(manager, "CREATE INDEX iv ON tblspace1.t(v)", TransactionContext.NO_TRANSACTION, message);
            long other = beginTransaction(manager, "tblspace1");
            assertRefused(manager, "CREATE INDEX iv ON tblspace1.t(v)", new TransactionContext(other), message);
            rollbackTransaction(manager, "tblspace1", other);

            commitTransaction(manager, "tblspace1", dropping);
            assertNull(manager.getTableSpaceManager("tblspace1").getIndexesOnTable("t"));
            execute(manager, "CREATE TABLE tblspace1.t (k int primary key, v int)", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(2,2)", Collections.emptyList());
            assertNull(manager.getTableSpaceManager("tblspace1").getIndexesOnTable("t"));
            assertEquals(Arrays.asList("2=2"), rows(manager, "t"));
        }
        try (DBManager manager = restart()) {
            assertNull(manager.getTableSpaceManager("tblspace1").getIndexesOnTable("t"));
            assertEquals(Arrays.asList("2=2"), rows(manager, "t"));
        }
    }

    @Test
    public void indexOnATableDroppedByTheSameTransactionIsRefused() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            long dropping = beginTransaction(manager, "tblspace1");
            execute(manager, "DROP TABLE tblspace1.t", Collections.emptyList(), new TransactionContext(dropping));
            assertRefused(manager, "CREATE INDEX iv ON tblspace1.t(v)", new TransactionContext(dropping), "no table t in tablespace tblspace1");

            commitTransaction(manager, "tblspace1", dropping);
            assertNull(manager.getTableSpaceManager("tblspace1").getIndexesOnTable("t"));
            execute(manager, "CREATE TABLE tblspace1.t (k int primary key, v int)", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(2,2)", Collections.emptyList());
            assertEquals(Arrays.asList("2=2"), rows(manager, "t"));
        }
        try (DBManager manager = restart()) {
            assertNull(manager.getTableSpaceManager("tblspace1").getIndexesOnTable("t"));
            assertEquals(Arrays.asList("2=2"), rows(manager, "t"));
        }
    }

    static final String CREATE_CHILD_SQL = "CREATE TABLE tblspace1.child (k int primary key, p int,"
            + " CONSTRAINT fk1 FOREIGN KEY (p) REFERENCES t(k) ON DELETE NO ACTION ON UPDATE NO ACTION)";

    @Test
    public void foreignKeyToATableDroppedByAnotherTransactionIsRefused() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            long dropping = beginTransaction(manager, "tblspace1");
            execute(manager, "DROP TABLE tblspace1.t", Collections.emptyList(), new TransactionContext(dropping));

            String message = "table tblspace1.t is being dropped by transaction " + dropping;
            assertRefused(manager, CREATE_CHILD_SQL, TransactionContext.NO_TRANSACTION, message);
            long other = beginTransaction(manager, "tblspace1");
            assertRefused(manager, CREATE_CHILD_SQL, new TransactionContext(other), message);
            rollbackTransaction(manager, "tblspace1", other);

            commitTransaction(manager, "tblspace1", dropping);
            assertNull(manager.getTableSpaceManager("tblspace1").getTableManager("child"));
        }
        try (DBManager manager = restart()) {
            assertNull(manager.getTableSpaceManager("tblspace1").getTableManager("child"));
            assertNull(manager.getTableSpaceManager("tblspace1").getTableManager("t"));
        }
    }

    @Test
    public void foreignKeyAddedToATableDroppedByAnotherTransactionIsRefused() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            execute(manager, "CREATE TABLE tblspace1.child (k int primary key, p int)", Collections.emptyList());
            long dropping = beginTransaction(manager, "tblspace1");
            execute(manager, "DROP TABLE tblspace1.t", Collections.emptyList(), new TransactionContext(dropping));

            assertRefused(manager, "ALTER TABLE tblspace1.child ADD CONSTRAINT fk1 FOREIGN KEY (p) REFERENCES t(k)",
                    TransactionContext.NO_TRANSACTION, "table tblspace1.t is being dropped by transaction " + dropping);

            commitTransaction(manager, "tblspace1", dropping);
            executeUpdate(manager, "INSERT INTO tblspace1.child (k,p) values(1,1)", Collections.emptyList());
            assertEquals(Arrays.asList("1=1"), rowsOfChild(manager));
        }
        try (DBManager manager = restart()) {
            executeUpdate(manager, "INSERT INTO tblspace1.child (k,p) values(2,2)", Collections.emptyList());
            assertEquals(Arrays.asList("1=1", "2=2"), rowsOfChild(manager));
        }
    }

    @Test
    public void foreignKeyToATableCreatedByAnotherTransactionIsRefused() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            long creating = beginTransaction(manager, "tblspace1");
            execute(manager, "CREATE TABLE tblspace1.parent (k int primary key)", Collections.emptyList(), new TransactionContext(creating));

            assertRefused(manager, "CREATE TABLE tblspace1.child (k int primary key, p int,"
                    + " CONSTRAINT fk1 FOREIGN KEY (p) REFERENCES parent(k))", TransactionContext.NO_TRANSACTION, "parent");

            rollbackTransaction(manager, "tblspace1", creating);
            assertNull(manager.getTableSpaceManager("tblspace1").getTableManager("child"));
        }
        try (DBManager manager = restart()) {
            assertNull(manager.getTableSpaceManager("tblspace1").getTableManager("child"));
        }
    }

    @Test
    public void parentCannotBeDroppedWhileAChildIsCreatedByAnotherTransaction() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            long creating = beginTransaction(manager, "tblspace1");
            execute(manager, CREATE_CHILD_SQL, Collections.emptyList(), new TransactionContext(creating));

            assertRefused(manager, "DROP TABLE tblspace1.t", TransactionContext.NO_TRANSACTION, "because it has children tables: child");
            long other = beginTransaction(manager, "tblspace1");
            assertRefused(manager, "DROP TABLE tblspace1.t", new TransactionContext(other), "because it has children tables: child");
            rollbackTransaction(manager, "tblspace1", other);

            commitTransaction(manager, "tblspace1", creating);
        }
        try (DBManager manager = restart()) {
            executeUpdate(manager, "INSERT INTO tblspace1.child (k,p) values(1,1)", Collections.emptyList());
            assertEquals(Arrays.asList("1=1"), rows(manager, "t"));
        }
    }

    private static List<String> rowsOfChild(DBManager manager) throws Exception {
        try (DataScanner scan = scan(manager, "SELECT k, p FROM tblspace1.child ORDER BY k", Collections.emptyList())) {
            List<String> result = new ArrayList<>();
            for (DataAccessor row : scan.consume()) {
                result.add(row.get("k") + "=" + row.get("p"));
            }
            return result;
        }
    }
}
