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
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import herddb.file.FileCommitLogManager;
import herddb.file.FileDataStorageManager;
import herddb.file.FileMetadataStorageManager;
import herddb.model.DataScanner;
import herddb.model.IndexAlreadyExistsException;
import herddb.model.StatementEvaluationContext;
import herddb.model.StatementExecutionException;
import herddb.model.TransactionContext;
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
 * DROP INDEX must not leave a pending transaction holding locks on the values of the dropped unique
 * index: when that transaction commits after an index with the same name has been created, releasing
 * those locks on the lock manager of the new index fails the COMMIT after it has been written to the
 * log, leaving the transaction registered forever.
 * <p>
 * Every test restarts the server without a checkpoint, so that the state after the restart is
 * rebuilt by replaying the log.
 */
public class DropIndexReplayTest {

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
        execute(manager, "CREATE TABLE tblspace1.t (k int primary key, v int, n int)", Collections.emptyList());
        execute(manager, "CREATE UNIQUE INDEX iv ON tblspace1.t(v)", Collections.emptyList());
        executeUpdate(manager, "INSERT INTO tblspace1.t (k,v,n) values(1,1,1)", Collections.emptyList());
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

    private static boolean indexExists(DBManager manager, String name) {
        return manager.getTableSpaceManager("tblspace1").getIndexesOnTable("t") != null
                && manager.getTableSpaceManager("tblspace1").getIndexesOnTable("t").containsKey(name);
    }

    @Test
    public void dropIndexRefusedWhileATransactionHoldsLocksOnTheIndex() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v,n) values(2,2,2)", Collections.emptyList(), new TransactionContext(tx));

            try {
                execute(manager, "DROP INDEX tblspace1.iv", Collections.emptyList());
                fail("DROP INDEX must be refused while another transaction holds locks on the index");
            } catch (StatementExecutionException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains(
                        "DROP INDEX cannot be executed on index iv in tablespace tblspace1: transaction " + tx + " is pending on it"));
            }

            commitTransaction(manager, "tblspace1", tx);
            assertTrue(manager.getTableSpaceManager("tblspace1").getTransactions().isEmpty());
            // with the transaction gone the index can be dropped and created again
            execute(manager, "DROP INDEX tblspace1.iv", Collections.emptyList());
            execute(manager, "CREATE UNIQUE INDEX iv ON tblspace1.t(v)", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v,n) values(3,3,3)", Collections.emptyList());
            assertEquals(Arrays.asList("1=1", "2=2", "3=3"), rows(manager));
        }
        try (DBManager manager = restart()) {
            assertEquals(Arrays.asList("1=1", "2=2", "3=3"), rows(manager));
            assertTrue(indexExists(manager, "iv"));
        }
    }

    @Test
    public void transactionCannotUseATableWhoseIndexIsDroppedByAnotherPendingTransaction() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            long dropping = beginTransaction(manager, "tblspace1");
            execute(manager, "DROP INDEX tblspace1.iv", Collections.emptyList(), new TransactionContext(dropping));

            long tx = beginTransaction(manager, "tblspace1");
            try {
                executeUpdate(manager, "INSERT INTO tblspace1.t (k,v,n) values(2,2,2)", Collections.emptyList(), new TransactionContext(tx));
                fail("the INSERT must be refused");
            } catch (StatementExecutionException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains("index iv of table tblspace1.t is being dropped by transaction "
                        + dropping + ", the table cannot be used in transaction " + tx));
            }

            commitTransaction(manager, "tblspace1", dropping);
            assertTrue(!indexExists(manager, "iv"));
            execute(manager, "CREATE UNIQUE INDEX iv ON tblspace1.t(v)", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v,n) values(2,2,2)", Collections.emptyList(), new TransactionContext(tx));
            commitTransaction(manager, "tblspace1", tx);
            assertTrue(manager.getTableSpaceManager("tblspace1").getTransactions().isEmpty());
            assertEquals(Arrays.asList("1=1", "2=2"), rows(manager));
        }
        try (DBManager manager = restart()) {
            assertEquals(Arrays.asList("1=1", "2=2"), rows(manager));
            assertTrue(indexExists(manager, "iv"));
        }
    }

    @Test
    public void droppingTransactionMayHoldLocksOnTheIndex() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v,n) values(2,2,2)", Collections.emptyList(), new TransactionContext(tx));
            execute(manager, "DROP INDEX tblspace1.iv", Collections.emptyList(), new TransactionContext(tx));
            commitTransaction(manager, "tblspace1", tx);
            assertTrue(!indexExists(manager, "iv"));
            assertTrue(manager.getTableSpaceManager("tblspace1").getTransactions().isEmpty());
            assertEquals(Arrays.asList("1=1", "2=2"), rows(manager));
        }
        try (DBManager manager = restart()) {
            assertEquals(Arrays.asList("1=1", "2=2"), rows(manager));
            assertTrue(!indexExists(manager, "iv"));
        }
    }

    @Test
    public void transactionWithoutLocksOnTheIndexDoesNotPreventTheDrop() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            execute(manager, "CREATE INDEX ino ON tblspace1.t(n)", Collections.emptyList());
            long tx = beginTransaction(manager, "tblspace1");
            // the UPDATE does not change the unique column: it takes no lock on the values of iv, and a
            // non unique index takes no lock at all
            executeUpdate(manager, "UPDATE tblspace1.t set n=5 where k=1", Collections.emptyList(), new TransactionContext(tx));

            execute(manager, "DROP INDEX tblspace1.ino", Collections.emptyList());

            commitTransaction(manager, "tblspace1", tx);
            assertTrue(manager.getTableSpaceManager("tblspace1").getTransactions().isEmpty());
            // created after the COMMIT: building an index waits for the row locks of the pending transactions
            execute(manager, "CREATE INDEX ino ON tblspace1.t(n)", Collections.emptyList());
            try (DataScanner scan = scan(manager, "SELECT k FROM tblspace1.t WHERE n=5", Collections.emptyList())) {
                assertEquals(1, scan.consume().size());
            }
        }
        try (DBManager manager = restart()) {
            try (DataScanner scan = scan(manager, "SELECT k FROM tblspace1.t WHERE n=5", Collections.emptyList())) {
                assertEquals(1, scan.consume().size());
            }
        }
    }

    /**
     * Dropping a table drops its indexes: it must be refused while another transaction has a pending
     * DROP INDEX on one of them, otherwise that transaction, committing after an index with the same
     * name has been created on another table, disposes the new index (indexes are disposed by name).
     */
    @Test
    public void dropTableRefusedWhileAnotherTransactionDropsOneOfItsIndexes() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            long dropping = beginTransaction(manager, "tblspace1");
            execute(manager, "DROP INDEX tblspace1.iv", Collections.emptyList(), new TransactionContext(dropping));

            try {
                execute(manager, "DROP TABLE tblspace1.t", Collections.emptyList());
                fail("DROP TABLE must be refused while another transaction is dropping one of its indexes");
            } catch (StatementExecutionException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains(
                        "DROP TABLE cannot be executed on table tblspace1.t: transaction " + dropping + " is pending on its index iv"));
            }
            long other = beginTransaction(manager, "tblspace1");
            try {
                execute(manager, "DROP TABLE tblspace1.t", Collections.emptyList(), new TransactionContext(other));
                fail("DROP TABLE must be refused while another transaction is dropping one of its indexes");
            } catch (StatementExecutionException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains(
                        "DROP TABLE cannot be executed on table tblspace1.t: transaction " + dropping + " is pending on its index iv"));
            }
            commitTransaction(manager, "tblspace1", other);

            commitTransaction(manager, "tblspace1", dropping);
            assertTrue(!indexExists(manager, "iv"));
            // with the transaction gone the table can be dropped, and an index with the same name lives on
            execute(manager, "DROP TABLE tblspace1.t", Collections.emptyList());
            execute(manager, "CREATE TABLE tblspace1.u (k int primary key, v int)", Collections.emptyList());
            execute(manager, "CREATE UNIQUE INDEX iv ON tblspace1.u(v)", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO tblspace1.u (k,v) values(1,1)", Collections.emptyList());
            assertTrue(manager.getTableSpaceManager("tblspace1").getTransactions().isEmpty());
            assertTrue(manager.getTableSpaceManager("tblspace1").getIndexesOnTable("u").containsKey("iv"));
        }
        try (DBManager manager = restart()) {
            assertTrue(manager.getTableSpaceManager("tblspace1").getTableManager("t") == null);
            assertTrue(manager.getTableSpaceManager("tblspace1").getIndexesOnTable("u").containsKey("iv"));
            try (DataScanner scan = scan(manager, "SELECT k FROM tblspace1.u WHERE v=1", Collections.emptyList())) {
                assertEquals(1, scan.consume().size());
            }
        }
    }

    /**
     * The other way round: an index of a table that another transaction is dropping cannot be dropped,
     * nor can an index be created with the name of an index that another transaction is dropping.
     */
    @Test
    public void indexOfATableBeingDroppedCannotBeDroppedOrReplaced() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            long dropping = beginTransaction(manager, "tblspace1");
            execute(manager, "DROP TABLE tblspace1.t", Collections.emptyList(), new TransactionContext(dropping));

            try {
                execute(manager, "DROP INDEX tblspace1.iv", Collections.emptyList());
                fail("DROP INDEX must be refused while another transaction is dropping its table");
            } catch (StatementExecutionException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains(
                        "DROP INDEX cannot be executed on index iv in tablespace tblspace1: transaction " + dropping + " is pending on it"));
            }
            long other = beginTransaction(manager, "tblspace1");
            try {
                execute(manager, "DROP INDEX tblspace1.iv", Collections.emptyList(), new TransactionContext(other));
                fail("DROP INDEX must be refused while another transaction is dropping its table");
            } catch (StatementExecutionException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains(
                        "DROP INDEX cannot be executed on index iv in tablespace tblspace1: transaction " + dropping + " is pending on it"));
            }
            commitTransaction(manager, "tblspace1", other);
            execute(manager, "CREATE TABLE tblspace1.u (k int primary key, v int)", Collections.emptyList());
            try {
                execute(manager, "CREATE UNIQUE INDEX iv ON tblspace1.u(v)", Collections.emptyList());
                fail("an index cannot be created with the name of an index another transaction is dropping");
            } catch (IndexAlreadyExistsException expected) {
            }

            commitTransaction(manager, "tblspace1", dropping);
            assertTrue(manager.getTableSpaceManager("tblspace1").getTableManager("t") == null);
            execute(manager, "CREATE UNIQUE INDEX iv ON tblspace1.u(v)", Collections.emptyList());
            assertTrue(manager.getTableSpaceManager("tblspace1").getTransactions().isEmpty());
        }
        try (DBManager manager = restart()) {
            assertTrue(manager.getTableSpaceManager("tblspace1").getTableManager("t") == null);
            assertTrue(manager.getTableSpaceManager("tblspace1").getIndexesOnTable("u").containsKey("iv"));
        }
    }
}
