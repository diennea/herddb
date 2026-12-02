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
import herddb.server.ServerConfiguration;
import herddb.utils.DataAccessor;
import herddb.utils.SystemInstrumentation;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * A lock taken by a transaction must be released through the lock manager that granted it: a table
 * dropped and created again with the same name, or a unique index named like a table, has another
 * lock manager, and releasing a lock on the wrong one fails the COMMIT after it has been written to
 * the log, leaving the transaction registered forever.
 */
public class LockOwnershipTest {

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private Path metadataPath;
    private Path dataPath;
    private Path logsPath;
    private Path tmpPath;

    private final ExecutorService executor = Executors.newSingleThreadExecutor();

    @After
    public void cleanup() {
        SystemInstrumentation.clear();
        executor.shutdownNow();
    }

    private DBManager startManager() throws Exception {
        ServerConfiguration configuration = new ServerConfiguration();
        // a lock left behind shows up as a timeout instead of a hang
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

    /**
     * Holds the first thread reaching the given instrumentation point until {@code release} is opened.
     */
    private static void holdFirst(String instrumentationPoint, CountDownLatch reached, CountDownLatch release) {
        AtomicBoolean first = new AtomicBoolean(true);
        SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener(instrumentationPoint) {
            @Override
            public void acceptSingle(Object... args) throws Exception {
                if (first.compareAndSet(true, false)) {
                    reached.countDown();
                    assertTrue(release.await(30, TimeUnit.SECONDS));
                }
            }
        });
    }

    /**
     * Scans that take row locks do not take the tablespace lock, so a SELECT ... FOR UPDATE can lock a
     * record of a table whose DROP TABLE has been validated (no transaction was on the table) and not
     * yet applied. That lock belongs to the lock manager of the dropped table: the COMMIT of the
     * transaction, after the table has been created again, must not release it on the lock manager
     * of the new table.
     */
    @Test
    public void scanLockTakenDuringDropTableIsReleasedAfterTheTableIsCreatedAgain() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            long tx = beginTransaction(manager, "tblspace1");

            CountDownLatch reached = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            holdFirst("dropTableValidated", reached, release);
            Future<?> drop = executor.submit(() -> {
                execute(manager, "DROP TABLE tblspace1.t", Collections.emptyList());
                return null;
            });
            try {
                assertTrue(reached.await(30, TimeUnit.SECONDS));
                // the DROP TABLE has been validated, no transaction was working on the table
                try (DataScanner scanner = scan(manager, "SELECT * FROM tblspace1.t WHERE k=1 FOR UPDATE", Collections.emptyList(),
                        new TransactionContext(tx))) {
                    assertEquals(1, scanner.consume().size());
                }
            } finally {
                release.countDown();
            }
            drop.get(30, TimeUnit.SECONDS);
            execute(manager, "CREATE TABLE tblspace1.t (k int primary key, v int)", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(1,100)", Collections.emptyList());

            // the transaction can still work on the new table, taking its locks from the new lock manager
            executeUpdate(manager, "UPDATE tblspace1.t set v=101 where k=1", Collections.emptyList(), new TransactionContext(tx));
            commitTransaction(manager, "tblspace1", tx);
            assertTrue(manager.getTableSpaceManager("tblspace1").getTransactions().isEmpty());
            // no lock is left on the record of the new table
            executeUpdate(manager, "UPDATE tblspace1.t set v=102 where k=1", Collections.emptyList());
            assertEquals(Arrays.asList("1=102"), rows(manager, "t"));
        }
        try (DBManager manager = restart()) {
            assertEquals(Arrays.asList("1=102"), rows(manager, "t"));
        }
    }

    /**
     * Tables and indexes have separate namespaces, so a unique index may have the name of a table.
     * The locks a transaction takes on the values of the index must not be mistaken for row locks of
     * the table, neither when the transaction looks up a lock it already holds nor when the COMMIT
     * releases them.
     */
    @Test
    public void uniqueIndexNamedLikeATable() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            execute(manager, "CREATE TABLE tblspace1.u (k int primary key, v int)", Collections.emptyList());
            execute(manager, "CREATE UNIQUE INDEX t ON tblspace1.u(v)", Collections.emptyList());

            long tx = beginTransaction(manager, "tblspace1");
            // takes a lock on the value 1 of the index t, and a row lock on the key 5 of the table u
            executeUpdate(manager, "INSERT INTO tblspace1.u (k,v) values(5,1)", Collections.emptyList(), new TransactionContext(tx));
            // the key 1 of the table t: the transaction holds no row lock on it yet
            executeUpdate(manager, "UPDATE tblspace1.t set v=10 where k=1", Collections.emptyList(), new TransactionContext(tx));
            long other = beginTransaction(manager, "tblspace1");
            try {
                // must wait for the row lock of the first transaction, and time out
                executeUpdate(manager, "UPDATE tblspace1.t set v=20 where k=1", Collections.emptyList(), new TransactionContext(other));
                org.junit.Assert.fail("the record is locked by another transaction");
            } catch (herddb.model.StatementExecutionException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains("timed out acquiring lock for write"));
            }
            commitTransaction(manager, "tblspace1", other);

            commitTransaction(manager, "tblspace1", tx);
            assertTrue(manager.getTableSpaceManager("tblspace1").getTransactions().isEmpty());
            // no lock is left behind
            executeUpdate(manager, "UPDATE tblspace1.t set v=11 where k=1", Collections.emptyList());
            executeUpdate(manager, "UPDATE tblspace1.u set v=2 where k=5", Collections.emptyList());
            assertEquals(Arrays.asList("1=11"), rows(manager, "t"));
            assertEquals(Arrays.asList("5=2"), rows(manager, "u"));
        }
        try (DBManager manager = restart()) {
            assertEquals(Arrays.asList("1=11"), rows(manager, "t"));
            assertEquals(Arrays.asList("5=2"), rows(manager, "u"));
        }
    }
}
