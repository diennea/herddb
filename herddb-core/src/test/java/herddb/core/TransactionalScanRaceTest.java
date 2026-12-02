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
import static org.junit.Assert.assertTrue;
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
 * A scan inside a transaction takes row locks on behalf of the transaction. It must not join a
 * transaction whose COMMIT or ROLLBACK has started, or the locks it takes after the completion has
 * released the others are never released; and a TRUNCATE running at the same time must not make the
 * release of those locks fail.
 */
public class TransactionalScanRaceTest {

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
        executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(2,2)", Collections.emptyList());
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

    @Test
    public void scanOnCompletingTransactionIsRefused() throws Exception {
        StatementExecutionException refusal = null;
        try (DBManager manager = startNewTableSpace()) {
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "UPDATE tblspace1.t set v=10 where k=1", Collections.emptyList(), new TransactionContext(tx));

            CountDownLatch reached = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            holdFirst("transactionCompletionClaimed", reached, release);
            Future<?> commit = executor.submit(() -> {
                commitTransaction(manager, "tblspace1", tx);
                return null;
            });
            DataScanner scanner = null;
            try {
                assertTrue(reached.await(30, TimeUnit.SECONDS));
                // the COMMIT has been validated and is about to be logged; the streaming scanner locks
                // the first record now and the others while it is consumed
                scanner = scan(manager, "SELECT * FROM tblspace1.t FOR UPDATE", Collections.emptyList(), new TransactionContext(tx));
            } catch (StatementExecutionException expected) {
                refusal = expected;
            } finally {
                release.countDown();
            }
            commit.get(30, TimeUnit.SECONDS);
            if (scanner != null) {
                // the COMMIT has released the locks of the transaction: the locks taken from now on
                // belong to a transaction that does not exist anymore
                scanner.consumeAndClose();
            }
            // no lock may be left on the records
            executeUpdate(manager, "UPDATE tblspace1.t set v=11 where k=1", Collections.emptyList());
            executeUpdate(manager, "UPDATE tblspace1.t set v=22 where k=2", Collections.emptyList());
            assertEquals(Arrays.asList("1=11", "2=22"), rows(manager));
        }
        try (DBManager manager = restart()) {
            assertEquals(Arrays.asList("1=11", "2=22"), rows(manager));
        }
        assertNotNull("a scan must not join a transaction whose COMMIT has started", refusal);
        assertTrue(refusal.getMessage(), refusal.getMessage().contains("is being committed or rolled back"));
    }

    @Test
    public void scanLockTakenDuringTruncateCanBeReleased() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            long tx = beginTransaction(manager, "tblspace1");

            CountDownLatch reached = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            holdFirst("truncateTableValidated", reached, release);
            Future<?> truncate = executor.submit(() -> {
                execute(manager, "TRUNCATE TABLE tblspace1.t", Collections.emptyList());
                return null;
            });
            try {
                assertTrue(reached.await(30, TimeUnit.SECONDS));
                // the TRUNCATE has been validated, no transaction was working on the table
                try (DataScanner scanner = scan(manager, "SELECT * FROM tblspace1.t WHERE k=1 FOR UPDATE", Collections.emptyList(),
                        new TransactionContext(tx))) {
                    assertEquals(1, scanner.consume().size());
                }
            } finally {
                release.countDown();
            }
            truncate.get(30, TimeUnit.SECONDS);
            // the COMMIT releases the lock taken by the scan
            commitTransaction(manager, "tblspace1", tx);
            assertEquals(Collections.emptyList(), rows(manager));
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(1,100)", Collections.emptyList());
            assertEquals(Arrays.asList("1=100"), rows(manager));
        }
        try (DBManager manager = restart()) {
            assertEquals(Arrays.asList("1=100"), rows(manager));
        }
    }
}
