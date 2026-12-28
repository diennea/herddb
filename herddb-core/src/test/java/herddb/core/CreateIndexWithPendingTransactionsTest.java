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
import herddb.file.FileCommitLogManager;
import herddb.file.FileDataStorageManager;
import herddb.file.FileMetadataStorageManager;
import herddb.model.DataScanner;
import herddb.model.StatementEvaluationContext;
import herddb.model.TransactionContext;
import herddb.model.commands.CreateTableSpaceStatement;
import herddb.model.commands.RollbackTransactionStatement;
import herddb.server.ServerConfiguration;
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
 * CREATE INDEX runs under the tablespace write lock, so it must not wait for the row locks of
 * pending transactions while building the index: those transactions cannot COMMIT or ROLLBACK
 * without the tablespace lock, so everything would wait until the lock timeout. The index must
 * still end up with the right content once the pending transactions complete, on the leader and
 * when the log is replayed.
 */
public class CreateIndexWithPendingTransactionsTest {

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private Path metadataPath;
    private Path dataPath;
    private Path logsPath;
    private Path tmpPath;

    private DBManager startManager() throws Exception {
        ServerConfiguration configuration = new ServerConfiguration();
        // a wait for a row lock shows up as a failure after two seconds instead of thirty minutes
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

    private static void checkIndexContent(DBManager manager) throws Exception {
        assertTrue(manager.getTableSpaceManager("tblspace1").getIndexesOnTable("t").containsKey("iv"));
        // committed UPDATE, committed INSERT, rolled back DELETE, record locked FOR UPDATE
        assertEquals(Arrays.asList("1"), keysWithValue(manager, 10));
        assertEquals(Collections.emptyList(), keysWithValue(manager, 1));
        assertEquals(Arrays.asList("4"), keysWithValue(manager, 4));
        assertEquals(Arrays.asList("2"), keysWithValue(manager, 2));
        assertEquals(Arrays.asList("3"), keysWithValue(manager, 3));
    }

    @Test
    public void createIndexDoesNotWaitForTheRowLocksOfPendingTransactions() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            long updating = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "UPDATE tblspace1.t set v=10 where k=1", Collections.emptyList(), new TransactionContext(updating));
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(4,4)", Collections.emptyList(), new TransactionContext(updating));
            long deleting = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "DELETE FROM tblspace1.t where k=2", Collections.emptyList(), new TransactionContext(deleting));
            long locking = beginTransaction(manager, "tblspace1");
            try (DataScanner scanner = scan(manager, "SELECT * FROM tblspace1.t WHERE k=3 FOR UPDATE", Collections.emptyList(),
                    new TransactionContext(locking))) {
                assertEquals(1, scanner.consume().size());
            }

            long start = System.nanoTime();
            execute(manager, "CREATE INDEX iv ON tblspace1.t(v)", Collections.emptyList());
            commitTransaction(manager, "tblspace1", updating);
            manager.executeStatement(new RollbackTransactionStatement("tblspace1", deleting), StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(),
                    TransactionContext.NO_TRANSACTION);
            commitTransaction(manager, "tblspace1", locking);
            long elapsedMillis = (System.nanoTime() - start) / 1_000_000;
            // a wait for a row lock would last the lock timeout, two seconds
            assertTrue("CREATE INDEX waited for the row locks of the pending transactions: " + elapsedMillis + " ms", elapsedMillis < 1500);
            assertTrue(manager.getTableSpaceManager("tblspace1").getTransactions().isEmpty());
            checkIndexContent(manager);
        }
        try (DBManager manager = restart()) {
            checkIndexContent(manager);
        }
    }

    /**
     * ALTER TABLE ... ADD FOREIGN KEY also runs under the tablespace write lock and validates the
     * existing records with a query on the child and the parent table: that query must not wait for
     * the row locks of pending transactions either.
     */
    @Test
    public void addForeignKeyDoesNotWaitForTheRowLocksOfPendingTransactions() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            execute(manager, "CREATE TABLE tblspace1.child (k int primary key, p int)", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO tblspace1.child (k,p) values(1,1)", Collections.emptyList());
            long onParent = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "UPDATE tblspace1.t set v=10 where k=1", Collections.emptyList(), new TransactionContext(onParent));
            long onChild = beginTransaction(manager, "tblspace1");
            try (DataScanner scanner = scan(manager, "SELECT * FROM tblspace1.child WHERE k=1 FOR UPDATE", Collections.emptyList(),
                    new TransactionContext(onChild))) {
                assertEquals(1, scanner.consume().size());
            }

            long start = System.nanoTime();
            execute(manager, "ALTER TABLE tblspace1.child ADD CONSTRAINT fk1 FOREIGN KEY (p) REFERENCES t(k)", Collections.emptyList());
            commitTransaction(manager, "tblspace1", onParent);
            commitTransaction(manager, "tblspace1", onChild);
            long elapsedMillis = (System.nanoTime() - start) / 1_000_000;
            assertTrue("ALTER TABLE waited for the row locks of the pending transactions: " + elapsedMillis + " ms", elapsedMillis < 1500);
            assertTrue(manager.getTableSpaceManager("tblspace1").getTransactions().isEmpty());
        }
        try (DBManager manager = restart()) {
            assertEquals(1, manager.getTableSpaceManager("tblspace1").getTableManager("child").getTable().foreignKeys.length);
        }
    }
}
