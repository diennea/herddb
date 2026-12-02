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
import herddb.model.TransactionContext;
import herddb.model.commands.CreateTableSpaceStatement;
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
 * Renaming a table must not leave a pending transaction holding changes or locks on it: the
 * transaction keeps them under the old name, so when it commits its changes are lost and its row
 * locks are never released.
 * <p>
 * Every test restarts the server without a checkpoint, so that the state after the restart is
 * rebuilt by replaying the log.
 */
public class RenameTableReplayTest {

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private Path metadataPath;
    private Path dataPath;
    private Path logsPath;
    private Path tmpPath;

    private DBManager startManager() throws Exception {
        ServerConfiguration configuration = new ServerConfiguration();
        // a row lock left behind shows up as a timeout instead of a hang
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

    private static void rename(DBManager manager, TransactionContext transactionContext) {
        execute(manager, "EXECUTE RENAMETABLE 'tblspace1','t','t2'", Collections.emptyList(), transactionContext);
    }

    @Test
    public void renameRefusedWhileATransactionIsPendingOnTheTable() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "UPDATE tblspace1.t set v=2 where k=1", Collections.emptyList(), new TransactionContext(tx));
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(2,2)", Collections.emptyList(), new TransactionContext(tx));

            try {
                rename(manager, TransactionContext.NO_TRANSACTION);
                fail("the rename must be refused while another transaction is pending on the table");
            } catch (StatementExecutionException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains(
                        "cannot rename table tblspace1.t: transaction " + tx + " is pending on it"));
            }

            commitTransaction(manager, "tblspace1", tx);
            assertTrue(manager.getTableSpaceManager("tblspace1").getTransactions().isEmpty());
            rename(manager, TransactionContext.NO_TRANSACTION);
            // the changes of the transaction are there and its locks have been released
            assertEquals(Arrays.asList("1=2", "2=2"), rows(manager, "t2"));
            executeUpdate(manager, "UPDATE tblspace1.t2 set v=3 where k=1", Collections.emptyList());
            assertEquals(Arrays.asList("1=3", "2=2"), rows(manager, "t2"));
        }
        try (DBManager manager = restart()) {
            assertEquals(Arrays.asList("1=3", "2=2"), rows(manager, "t2"));
        }
    }

    @Test
    public void renameInsideTheTransactionWorkingOnTheTable() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "UPDATE tblspace1.t set v=2 where k=1", Collections.emptyList(), new TransactionContext(tx));
            // ALTER TABLE commits the transaction it runs in before renaming the table
            rename(manager, new TransactionContext(tx));
            assertTrue(manager.getTableSpaceManager("tblspace1").getTransactions().isEmpty());
            assertEquals(Arrays.asList("1=2"), rows(manager, "t2"));
            executeUpdate(manager, "UPDATE tblspace1.t2 set v=3 where k=1", Collections.emptyList());
            assertEquals(Arrays.asList("1=3"), rows(manager, "t2"));
        }
        try (DBManager manager = restart()) {
            assertEquals(Arrays.asList("1=3"), rows(manager, "t2"));
        }
    }
}
