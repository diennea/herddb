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
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import herddb.file.FileCommitLogManager;
import herddb.file.FileDataStorageManager;
import herddb.file.FileMetadataStorageManager;
import herddb.model.DataScanner;
import herddb.model.StatementEvaluationContext;
import herddb.model.StatementExecutionException;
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
 * CREATE UNIQUE INDEX must be refused, before its entry is written to the log, when the index could
 * not guarantee the uniqueness of its values: the index is built from the committed records, and
 * only the statements that run after it exists check and lock the values they write.
 */
public class CreateUniqueIndexValidationTest {

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private Path metadataPath;
    private Path dataPath;
    private Path logsPath;
    private Path tmpPath;

    private DBManager startManager() throws Exception {
        ServerConfiguration configuration = new ServerConfiguration();
        configuration.set(ServerConfiguration.PROPERTY_WRITELOCK_TIMEOUT, 2);
        configuration.set(ServerConfiguration.PROPERTY_READLOCK_TIMEOUT, 2);
        DBManager manager = new DBManager("localhost",
                new FileMetadataStorageManager(metadataPath),
                new FileDataStorageManager(dataPath),
                new FileCommitLogManager(logsPath),
                tmpPath, null, configuration, null);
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
        executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(2,2)", Collections.emptyList());
        executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(3,3)", Collections.emptyList());
        return manager;
    }

    private DBManager restart() throws Exception {
        DBManager manager = startManager();
        assertTrue("the tablespace did not boot after replaying the log", manager.waitForTablespace("tblspace1", 20000));
        return manager;
    }

    private static List<String> keysWithValue(DBManager manager, int value) throws Exception {
        try (DataScanner scan = scan(manager, "SELECT k FROM tblspace1.t WHERE v=? ORDER BY k", Collections.singletonList(value))) {
            List<String> result = new ArrayList<>();
            for (DataAccessor row : scan.consume()) {
                result.add(String.valueOf(row.get("k")));
            }
            return result;
        }
    }

    private static boolean indexExists(DBManager manager, String index) {
        Map<String, AbstractIndexManager> indexes = manager.getTableSpaceManager("tblspace1").getIndexesOnTable("t");
        return indexes != null && indexes.containsKey(index);
    }

    private static void assertCreateIndexRefused(DBManager manager, String sql, TransactionContext transactionContext, String expectedMessage) {
        try {
            execute(manager, sql, Collections.emptyList(), transactionContext);
            fail("CREATE UNIQUE INDEX should have been refused");
        } catch (StatementExecutionException expected) {
            assertTrue(expected.getMessage(), expected.getMessage().contains(expectedMessage));
        }
    }

    /**
     * A pending UPDATE writes a value the index does not know and nobody locks: with the index in
     * place, another statement could write the same value, and the COMMIT would then apply the pending
     * one unchecked.
     */
    @Test
    public void refusedWhileAnotherTransactionHasPendingUpdate() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "UPDATE tblspace1.t SET v=5 WHERE k=2", Collections.emptyList(), new TransactionContext(tx));

            assertCreateIndexRefused(manager, "CREATE UNIQUE INDEX iv ON tblspace1.t(v)", TransactionContext.NO_TRANSACTION,
                    "transaction " + tx + " is pending on it");
            assertFalse(indexExists(manager, "iv"));

            commitTransaction(manager, "tblspace1", tx);
            execute(manager, "CREATE UNIQUE INDEX iv ON tblspace1.t(v)", Collections.emptyList());
            try {
                executeUpdate(manager, "UPDATE tblspace1.t SET v=5 WHERE k=3", Collections.emptyList());
                fail("the UNIQUE index must refuse a second record with v=5");
            } catch (UniqueIndexContraintViolationException expected) {
            }
            assertEquals(Arrays.asList("2"), keysWithValue(manager, 5));
        }
        // the refused CREATE INDEX never reached the log
        try (DBManager manager = restart()) {
            assertTrue(indexExists(manager, "iv"));
            assertEquals(Arrays.asList("2"), keysWithValue(manager, 5));
        }
    }

    @Test
    public void refusedWhileAnotherTransactionHasPendingInsert() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(4,3)", Collections.emptyList(), new TransactionContext(tx));

            // also with AUTOTRANSACTION, and inside another explicit transaction
            assertCreateIndexRefused(manager, "CREATE UNIQUE INDEX iv ON tblspace1.t(v)", TransactionContext.NO_TRANSACTION,
                    "transaction " + tx + " is pending on it");
            assertCreateIndexRefused(manager, "CREATE UNIQUE INDEX iv ON tblspace1.t(v)", TransactionContext.AUTOTRANSACTION_TRANSACTION,
                    "transaction " + tx + " is pending on it");
            long other = beginTransaction(manager, "tblspace1");
            assertCreateIndexRefused(manager, "CREATE UNIQUE INDEX iv ON tblspace1.t(v)", new TransactionContext(other),
                    "transaction " + tx + " is pending on it");
            commitTransaction(manager, "tblspace1", other);
            assertFalse(indexExists(manager, "iv"));

            commitTransaction(manager, "tblspace1", tx);
            assertEquals(Arrays.asList("3", "4"), keysWithValue(manager, 3));
        }
        try (DBManager manager = restart()) {
            assertFalse(indexExists(manager, "iv"));
            assertEquals(Arrays.asList("3", "4"), keysWithValue(manager, 3));
        }
    }

    /**
     * The non-unique indexes keep being built while transactions are pending on the table.
     */
    @Test
    public void nonUniqueIndexAcceptedWhileAnotherTransactionIsPending() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "UPDATE tblspace1.t SET v=5 WHERE k=2", Collections.emptyList(), new TransactionContext(tx));
            execute(manager, "CREATE INDEX iv ON tblspace1.t(v)", Collections.emptyList());
            commitTransaction(manager, "tblspace1", tx);
            assertTrue(indexExists(manager, "iv"));
            assertEquals(Arrays.asList("2"), keysWithValue(manager, 5));
        }
    }

    /**
     * The values inserted or updated by the transaction creating the index are not locked on the
     * index either, so other statements could write them once the index exists.
     */
    @Test
    public void refusedInTransactionWithItsOwnPendingUpdate() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "UPDATE tblspace1.t SET v=5 WHERE k=2", Collections.emptyList(), new TransactionContext(tx));
            assertCreateIndexRefused(manager, "CREATE UNIQUE INDEX iv ON tblspace1.t(v)", new TransactionContext(tx),
                    "which has inserted or updated records of the table");
            assertFalse(indexExists(manager, "iv"));

            long tx2 = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(4,4)", Collections.emptyList(), new TransactionContext(tx2));
            commitTransaction(manager, "tblspace1", tx);
            assertCreateIndexRefused(manager, "CREATE UNIQUE INDEX iv ON tblspace1.t(v)", new TransactionContext(tx2),
                    "which has inserted or updated records of the table");
            commitTransaction(manager, "tblspace1", tx2);
            assertFalse(indexExists(manager, "iv"));
            assertEquals(Arrays.asList("2"), keysWithValue(manager, 5));
            assertEquals(Arrays.asList("4"), keysWithValue(manager, 4));
        }
    }

    /**
     * A pending DELETE of the transaction creating the index is harmless: the index keeps the deleted
     * value until the transaction commits.
     */
    @Test
    public void acceptedInTransactionWithItsOwnPendingDelete() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "DELETE FROM tblspace1.t WHERE k=2", Collections.emptyList(), new TransactionContext(tx));
            execute(manager, "CREATE UNIQUE INDEX iv ON tblspace1.t(v)", Collections.emptyList(), new TransactionContext(tx));
            commitTransaction(manager, "tblspace1", tx);
            assertTrue(indexExists(manager, "iv"));
            assertEquals(Collections.emptyList(), keysWithValue(manager, 2));
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(4,2)", Collections.emptyList());
            try {
                executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(5,2)", Collections.emptyList());
                fail("the UNIQUE index must refuse a second record with v=2");
            } catch (UniqueIndexContraintViolationException expected) {
            }
            assertEquals(Arrays.asList("4"), keysWithValue(manager, 2));
        }
        try (DBManager manager = restart()) {
            assertTrue(indexExists(manager, "iv"));
            assertEquals(Arrays.asList("4"), keysWithValue(manager, 2));
        }
    }

    /**
     * A table created in the same transaction is invisible to the other transactions, so the values
     * that transaction wrote cannot be written by anybody else.
     */
    @Test
    public void acceptedOnTableCreatedInTheSameTransaction() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            long tx = beginTransaction(manager, "tblspace1");
            TransactionContext transactionContext = new TransactionContext(tx);
            execute(manager, "CREATE TABLE tblspace1.t2 (k int primary key, v int)", Collections.emptyList(), transactionContext);
            executeUpdate(manager, "INSERT INTO tblspace1.t2 (k,v) values(1,1)", Collections.emptyList(), transactionContext);
            executeUpdate(manager, "INSERT INTO tblspace1.t2 (k,v) values(2,2)", Collections.emptyList(), transactionContext);
            execute(manager, "CREATE UNIQUE INDEX iv2 ON tblspace1.t2(v)", Collections.emptyList(), transactionContext);
            commitTransaction(manager, "tblspace1", tx);
            try {
                executeUpdate(manager, "INSERT INTO tblspace1.t2 (k,v) values(3,2)", Collections.emptyList());
                fail("the UNIQUE index must refuse a second record with v=2");
            } catch (UniqueIndexContraintViolationException expected) {
            }
        }
    }

    /**
     * The build of the index never checks uniqueness, so duplicates already in the table must be
     * found before the CREATE INDEX entry is written to the log.
     */
    @Test
    public void refusedOnDuplicateCommittedValues() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(4,2)", Collections.emptyList());
            try {
                execute(manager, "CREATE UNIQUE INDEX iv ON tblspace1.t(v)", Collections.emptyList());
                fail("CREATE UNIQUE INDEX should have been refused");
            } catch (UniqueIndexContraintViolationException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains("more than one record has v=2"));
            }
            assertFalse(indexExists(manager, "iv"));
            // also with AUTOTRANSACTION and in an explicit transaction
            try {
                execute(manager, "CREATE UNIQUE INDEX iv ON tblspace1.t(v)", Collections.emptyList(), TransactionContext.AUTOTRANSACTION_TRANSACTION);
                fail("CREATE UNIQUE INDEX should have been refused");
            } catch (UniqueIndexContraintViolationException expected) {
            }
            long tx = beginTransaction(manager, "tblspace1");
            try {
                execute(manager, "CREATE UNIQUE INDEX iv ON tblspace1.t(v)", Collections.emptyList(), new TransactionContext(tx));
                fail("CREATE UNIQUE INDEX should have been refused");
            } catch (UniqueIndexContraintViolationException expected) {
            }
            commitTransaction(manager, "tblspace1", tx);
            assertFalse(indexExists(manager, "iv"));
            assertEquals(Arrays.asList("2", "4"), keysWithValue(manager, 2));
            // a non-unique index is still accepted
            execute(manager, "CREATE INDEX iv2 ON tblspace1.t(v)", Collections.emptyList());
        }
        // nothing about the refused index reached the log
        try (DBManager manager = restart()) {
            assertFalse(indexExists(manager, "iv"));
            assertEquals(Arrays.asList("2", "4"), keysWithValue(manager, 2));
            executeUpdate(manager, "DELETE FROM tblspace1.t WHERE k=4", Collections.emptyList());
            execute(manager, "CREATE UNIQUE INDEX iv ON tblspace1.t(v)", Collections.emptyList());
            assertTrue(indexExists(manager, "iv"));
        }
    }

    /**
     * The values are compared as the index stores them: a record whose first indexed column is NULL
     * is not indexed and never clashes, a NULL in a following column truncates the value to the
     * columns before it, as for the statements that check a UNIQUE index.
     */
    @Test
    public void nullValuesAreComparedAsTheIndexStoresThem() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            execute(manager, "CREATE TABLE tblspace1.s (k int primary key, a int)", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO tblspace1.s (k,a) values(1,null)", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO tblspace1.s (k,a) values(2,null)", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO tblspace1.s (k,a) values(3,3)", Collections.emptyList());
            execute(manager, "CREATE UNIQUE INDEX isa ON tblspace1.s(a)", Collections.emptyList());

            execute(manager, "CREATE TABLE tblspace1.n (k int primary key, a int, b int)", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO tblspace1.n (k,a,b) values(1,null,1)", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO tblspace1.n (k,a,b) values(2,null,1)", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO tblspace1.n (k,a,b) values(3,1,null)", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO tblspace1.n (k,a,b) values(4,1,2)", Collections.emptyList());
            execute(manager, "CREATE UNIQUE INDEX iab ON tblspace1.n(a,b)", Collections.emptyList());
            // as the statements do, (1,NULL) clashes with (1,NULL) but not with (1,2)
            try {
                executeUpdate(manager, "INSERT INTO tblspace1.n (k,a,b) values(5,1,null)", Collections.emptyList());
                fail("the UNIQUE index must refuse a second record with a=1, b=NULL");
            } catch (UniqueIndexContraintViolationException expected) {
            }

            execute(manager, "CREATE TABLE tblspace1.n2 (k int primary key, a int, b int)", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO tblspace1.n2 (k,a,b) values(1,1,null)", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO tblspace1.n2 (k,a,b) values(2,1,null)", Collections.emptyList());
            try {
                execute(manager, "CREATE UNIQUE INDEX iab2 ON tblspace1.n2(a,b)", Collections.emptyList());
                fail("CREATE UNIQUE INDEX should have been refused");
            } catch (UniqueIndexContraintViolationException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains("more than one record has a=1, b=null"));
            }
        }
    }

    /**
     * Inside a transaction the records are checked as the index is built from them: the pending
     * deletes of the transaction do not remove a duplicate, while on a table created by the same
     * transaction its pending records are checked.
     */
    @Test
    public void duplicatesCheckedAsSeenByTheCreatingTransaction() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(4,2)", Collections.emptyList());
            // the transaction deletes one of the duplicates: the delete is only pending, the record
            // is still in the table and would be in the index, so the duplicate still counts
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "DELETE FROM tblspace1.t WHERE k=4", Collections.emptyList(), new TransactionContext(tx));
            try {
                execute(manager, "CREATE UNIQUE INDEX iv ON tblspace1.t(v)", Collections.emptyList(), new TransactionContext(tx));
                fail("CREATE UNIQUE INDEX should have been refused");
            } catch (UniqueIndexContraintViolationException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains("more than one record has v=2"));
            }
            commitTransaction(manager, "tblspace1", tx);
            // once the delete is committed the index is accepted
            execute(manager, "CREATE UNIQUE INDEX iv ON tblspace1.t(v)", Collections.emptyList());
            assertTrue(indexExists(manager, "iv"));
            assertEquals(Arrays.asList("2"), keysWithValue(manager, 2));

            // a table created in the transaction holds only pending records
            long tx2 = beginTransaction(manager, "tblspace1");
            TransactionContext transactionContext = new TransactionContext(tx2);
            execute(manager, "CREATE TABLE tblspace1.t2 (k int primary key, v int)", Collections.emptyList(), transactionContext);
            executeUpdate(manager, "INSERT INTO tblspace1.t2 (k,v) values(1,1)", Collections.emptyList(), transactionContext);
            executeUpdate(manager, "INSERT INTO tblspace1.t2 (k,v) values(2,2)", Collections.emptyList(), transactionContext);
            executeUpdate(manager, "UPDATE tblspace1.t2 SET v=1 WHERE k=2", Collections.emptyList(), transactionContext);
            try {
                execute(manager, "CREATE UNIQUE INDEX iv2 ON tblspace1.t2(v)", Collections.emptyList(), transactionContext);
                fail("CREATE UNIQUE INDEX should have been refused");
            } catch (UniqueIndexContraintViolationException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains("more than one record has v=1"));
            }
            executeUpdate(manager, "UPDATE tblspace1.t2 SET v=3 WHERE k=2", Collections.emptyList(), transactionContext);
            execute(manager, "CREATE UNIQUE INDEX iv2 ON tblspace1.t2(v)", Collections.emptyList(), transactionContext);
            commitTransaction(manager, "tblspace1", tx2);
        }
        try (DBManager manager = restart()) {
            assertTrue(indexExists(manager, "iv"));
            assertEquals(Arrays.asList("2"), keysWithValue(manager, 2));
            assertTrue(manager.getTableSpaceManager("tblspace1").getIndexesOnTable("t2").containsKey("iv2"));
        }
    }
}
