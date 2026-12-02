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
import herddb.model.StatementEvaluationContext;
import herddb.model.StatementExecutionException;
import herddb.model.StatementExecutionResult;
import herddb.model.TransactionContext;
import herddb.model.commands.CreateTableSpaceStatement;
import herddb.utils.DataAccessor;
import herddb.utils.SystemInstrumentation;
import java.lang.reflect.Field;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.StampedLock;
import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * DROP TABLE must not leave a pending transaction holding changes or locks on the dropped table: when
 * that transaction commits after a table with the same name has been created, its changes are
 * applied to the new table and releasing its locks on the lock manager of the new table fails the
 * COMMIT after it has been written to the log, leaving the transaction registered forever.
 * <p>
 * Every test restarts the server without a checkpoint, so that the state after the restart is
 * rebuilt by replaying the log.
 */
public class DropTableReplayTest {

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private Path metadataPath;
    private Path dataPath;
    private Path logsPath;
    private Path tmpPath;

    @After
    public void clearInstrumentation() {
        SystemInstrumentation.clear();
    }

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

    private static boolean tableExists(DBManager manager) {
        return manager.getTableSpaceManager("tblspace1").getTableManager("t") != null;
    }

    private static void assertDropRefused(DBManager manager, TransactionContext transactionContext, long pendingTransaction) {
        try {
            execute(manager, "DROP TABLE tblspace1.t", Collections.emptyList(), transactionContext);
            fail("DROP TABLE must be refused while another transaction is pending on the table");
        } catch (StatementExecutionException expected) {
            assertTrue(expected.getMessage(), expected.getMessage().contains(
                    "DROP TABLE cannot be executed on table tblspace1.t: transaction " + pendingTransaction + " is pending on it"));
        }
    }

    private static void consumeForUpdate(DBManager manager, long tx) throws Exception {
        try (DataScanner scanner = scan(manager, "SELECT * FROM tblspace1.t WHERE k=1 FOR UPDATE", Collections.emptyList(),
                new TransactionContext(tx))) {
            assertEquals(1, scanner.consume().size());
        }
    }

    @Test
    public void dropRefusedWhileATransactionHasChangesOnTheTable() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "UPDATE tblspace1.t set v=2 where k=1", Collections.emptyList(), new TransactionContext(tx));
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(2,2)", Collections.emptyList(), new TransactionContext(tx));

            assertDropRefused(manager, TransactionContext.NO_TRANSACTION, tx);
            // inside another transaction as well
            long other = beginTransaction(manager, "tblspace1");
            assertDropRefused(manager, new TransactionContext(other), tx);
            commitTransaction(manager, "tblspace1", other);

            commitTransaction(manager, "tblspace1", tx);
            assertTrue(manager.getTableSpaceManager("tblspace1").getTransactions().isEmpty());
            assertEquals(Arrays.asList("1=2", "2=2"), rows(manager));
        }
        try (DBManager manager = restart()) {
            assertEquals(Arrays.asList("1=2", "2=2"), rows(manager));
        }
    }

    @Test
    public void dropRefusedWhileATransactionHoldsALockOnTheTable() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            long tx = beginTransaction(manager, "tblspace1");
            consumeForUpdate(manager, tx);

            assertDropRefused(manager, TransactionContext.NO_TRANSACTION, tx);

            commitTransaction(manager, "tblspace1", tx);
            assertTrue(manager.getTableSpaceManager("tblspace1").getTransactions().isEmpty());
            // with the transaction gone the table can be dropped and created again
            execute(manager, "DROP TABLE tblspace1.t", Collections.emptyList());
            execute(manager, "CREATE TABLE tblspace1.t (k int primary key, v int)", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(1,100)", Collections.emptyList());
            assertEquals(Arrays.asList("1=100"), rows(manager));
        }
        try (DBManager manager = restart()) {
            assertEquals(Arrays.asList("1=100"), rows(manager));
        }
    }

    @Test
    public void transactionCannotUseATableDroppedByAnotherPendingTransaction() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            long dropping = beginTransaction(manager, "tblspace1");
            execute(manager, "DROP TABLE tblspace1.t", Collections.emptyList(), new TransactionContext(dropping));

            long tx = beginTransaction(manager, "tblspace1");
            String expectedError = "table tblspace1.t is being dropped by transaction " + dropping
                    + ", it cannot be used in transaction " + tx;
            try {
                executeUpdate(manager, "UPDATE tblspace1.t set v=2 where k=1", Collections.emptyList(), new TransactionContext(tx));
                fail("the UPDATE must be refused");
            } catch (StatementExecutionException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains(expectedError));
            }
            try {
                consumeForUpdate(manager, tx);
                fail("the SELECT ... FOR UPDATE must be refused");
            } catch (StatementExecutionException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains(expectedError));
            }
            // a statement outside of any transaction keeps nothing once it has completed
            executeUpdate(manager, "UPDATE tblspace1.t set v=3 where k=1", Collections.emptyList());

            commitTransaction(manager, "tblspace1", dropping);
            assertTrue(!tableExists(manager));
            execute(manager, "CREATE TABLE tblspace1.t (k int primary key, v int)", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(1,100)", Collections.emptyList());

            commitTransaction(manager, "tblspace1", tx);
            assertTrue(manager.getTableSpaceManager("tblspace1").getTransactions().isEmpty());
            assertEquals(Arrays.asList("1=100"), rows(manager));
        }
        try (DBManager manager = restart()) {
            assertEquals(Arrays.asList("1=100"), rows(manager));
        }
    }

    @Test
    public void droppingTransactionMayHaveWorkedOnTheTable() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "UPDATE tblspace1.t set v=2 where k=1", Collections.emptyList(), new TransactionContext(tx));
            consumeForUpdate(manager, tx);
            execute(manager, "DROP TABLE tblspace1.t", Collections.emptyList(), new TransactionContext(tx));
            commitTransaction(manager, "tblspace1", tx);
            assertTrue(!tableExists(manager));
            assertTrue(manager.getTableSpaceManager("tblspace1").getTransactions().isEmpty());
        }
        try (DBManager manager = restart()) {
            assertTrue(!tableExists(manager));
        }
    }

    @Test
    public void transactionThatOnlyReadTheTableDoesNotPreventTheDrop() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            execute(manager, "CREATE TABLE tblspace1.other (k int primary key, v int)", Collections.emptyList());
            long tx = beginTransaction(manager, "tblspace1");
            // the read lock taken on the record is released once it has been read
            try (DataScanner scanner = scan(manager, "SELECT * FROM tblspace1.t WHERE k=1", Collections.emptyList(),
                    new TransactionContext(tx))) {
                assertEquals(1, scanner.consume().size());
            }
            // nor does a transaction working on another table
            executeUpdate(manager, "INSERT INTO tblspace1.other (k,v) values(1,1)", Collections.emptyList(), new TransactionContext(tx));

            execute(manager, "DROP TABLE tblspace1.t", Collections.emptyList());
            execute(manager, "CREATE TABLE tblspace1.t (k int primary key, v int)", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(1,100)", Collections.emptyList());

            commitTransaction(manager, "tblspace1", tx);
            assertTrue(manager.getTableSpaceManager("tblspace1").getTransactions().isEmpty());
            assertEquals(Arrays.asList("1=100"), rows(manager));
        }
        try (DBManager manager = restart()) {
            assertEquals(Arrays.asList("1=100"), rows(manager));
        }
    }

    private static boolean isTableSpaceWriteLocked(TableSpaceManager tableSpaceManager) throws Exception {
        Field field = TableSpaceManager.class.getDeclaredField("generalLock");
        field.setAccessible(true);
        return ((StampedLock) field.get(tableSpaceManager)).isWriteLocked();
    }

    /**
     * A DROP TABLE that starts an implicit transaction must run under the tablespace write lock like
     * any other DROP TABLE, otherwise a statement of another transaction can start working on the
     * table between the validation and the apply of the drop.
     */
    @Test
    public void dropTableStartingAnImplicitTransactionRunsUnderTheTableSpaceWriteLock() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
            AtomicReference<Boolean> writeLocked = new AtomicReference<>();
            SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener("dropTableValidated") {
                @Override
                public void acceptSingle(Object... args) throws Exception {
                    writeLocked.set(isTableSpaceWriteLocked(tableSpaceManager));
                }
            });
            StatementExecutionResult result = execute(manager, "DROP TABLE tblspace1.t", Collections.emptyList(),
                    TransactionContext.AUTOTRANSACTION_TRANSACTION);
            SystemInstrumentation.clear();
            assertEquals("the DROP TABLE has not been validated under the tablespace write lock", Boolean.TRUE, writeLocked.get());
            assertTrue(result.transactionId > 0);
            assertTrue(!isTableSpaceWriteLocked(tableSpaceManager));

            commitTransaction(manager, "tblspace1", result.transactionId);
            assertTrue(!tableExists(manager));
            manager.checkpoint();
        }
        try (DBManager manager = restart()) {
            assertTrue(!tableExists(manager));
        }
    }
}
