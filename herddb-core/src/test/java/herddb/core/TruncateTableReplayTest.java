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
 * A TRUNCATE TABLE refused by the leader must not be applied when the log is replayed, and a
 * TRUNCATE TABLE that the leader accepted must not prevent the tablespace from booting.
 * <p>
 * Every test restarts the server without a checkpoint, so that the state after the restart is
 * rebuilt by replaying the log.
 */
public class TruncateTableReplayTest {

    private static final String PENDING_TRANSACTION_ERROR =
            "TRUNCATE TABLE cannot be executed table tblspace1.t: at least one transaction is pending on it";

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

    private static void assertTruncateRefused(DBManager manager) {
        try {
            executeUpdate(manager, "TRUNCATE TABLE tblspace1.t", Collections.emptyList());
            fail("TRUNCATE TABLE must be refused while a transaction is pending on the table");
        } catch (StatementExecutionException expected) {
            assertTrue(expected.getMessage(), expected.getMessage().contains(PENDING_TRANSACTION_ERROR));
        }
    }

    @Test
    public void truncateRefusedWithPendingInsertIsNotReplayed() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(1,1)", Collections.emptyList());
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(2,2)", Collections.emptyList(), new TransactionContext(tx));

            assertTruncateRefused(manager);

            commitTransaction(manager, "tblspace1", tx);
            assertEquals(Arrays.asList("1=1", "2=2"), rows(manager));
        }
        try (DBManager manager = restart()) {
            assertEquals(Arrays.asList("1=1", "2=2"), rows(manager));
        }
    }

    @Test
    public void truncateRefusedWithPendingUpdateIsNotReplayed() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(1,1)", Collections.emptyList());
            long tx = beginTransaction(manager, "tblspace1");
            // the transaction only updates an existing record: on replay it holds no lock on the table
            executeUpdate(manager, "UPDATE tblspace1.t set v=5 where k=1", Collections.emptyList(), new TransactionContext(tx));

            assertTruncateRefused(manager);

            commitTransaction(manager, "tblspace1", tx);
            assertEquals(Arrays.asList("1=5"), rows(manager));
        }
        try (DBManager manager = restart()) {
            assertEquals(Arrays.asList("1=5"), rows(manager));
        }
    }

    @Test
    public void truncateRefusedWithPendingDeleteIsNotReplayed() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(1,1)", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(2,2)", Collections.emptyList());
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "DELETE FROM tblspace1.t where k=1", Collections.emptyList(), new TransactionContext(tx));

            assertTruncateRefused(manager);

            commitTransaction(manager, "tblspace1", tx);
            assertEquals(Arrays.asList("2=2"), rows(manager));
        }
        try (DBManager manager = restart()) {
            assertEquals(Arrays.asList("2=2"), rows(manager));
        }
    }

    @Test
    public void acceptedTruncateIsReplayed() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            execute(manager, "CREATE TABLE tblspace1.other (k int primary key, v int)", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(1,1)", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(2,2)", Collections.emptyList());
            // a transaction working on another table does not prevent the TRUNCATE
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "INSERT INTO tblspace1.other (k,v) values(1,1)", Collections.emptyList(), new TransactionContext(tx));

            executeUpdate(manager, "TRUNCATE TABLE tblspace1.t", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(3,3)", Collections.emptyList());

            commitTransaction(manager, "tblspace1", tx);
            assertEquals(Arrays.asList("3=3"), rows(manager));
        }
        try (DBManager manager = restart()) {
            assertEquals(Arrays.asList("3=3"), rows(manager));
        }
    }
}
