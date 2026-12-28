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
import static herddb.core.TestUtils.roolbackTransaction;
import static herddb.core.TestUtils.scan;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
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
import herddb.utils.DataAccessor;
import herddb.utils.SystemInstrumentation;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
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
 * Only one completion (COMMIT or ROLLBACK) of a transaction may reach the log, and no statement may
 * join a transaction whose completion has started. Otherwise the replay of the log finds an entry for
 * a transaction that does not exist anymore and the tablespace never boots again.
 * <p>
 * The race is made deterministic by holding the first completion right after its validation, before
 * it writes to the log. Every test restarts the server without a checkpoint, so that the state after
 * the restart is rebuilt by replaying the log.
 */
public class TransactionCompletionRaceTest {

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

    /**
     * Holds the first completion that passes validation until {@code release} is opened; any later
     * completion passes through.
     */
    private static void holdFirstCompletion(CountDownLatch reached, CountDownLatch release) {
        AtomicBoolean first = new AtomicBoolean(true);
        SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener("transactionCompletionClaimed") {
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
    public void rollbackRacingWithCommitIsRefused() throws Exception {
        Throwable rollbackRefusal = null;
        Throwable commitError = null;
        try (DBManager manager = startNewTableSpace()) {
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(1,1)", Collections.emptyList(), new TransactionContext(tx));

            CountDownLatch reached = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            holdFirstCompletion(reached, release);
            Future<?> commit = executor.submit(() -> {
                commitTransaction(manager, "tblspace1", tx);
                return null;
            });
            try {
                assertTrue(reached.await(30, TimeUnit.SECONDS));
                // the COMMIT has been validated and is about to be logged: as the activator does with an
                // abandoned transaction, try to roll it back
                roolbackTransaction(manager, "tblspace1", tx);
            } catch (StatementExecutionException refusal) {
                rollbackRefusal = refusal;
            } finally {
                release.countDown();
            }
            try {
                commit.get(30, TimeUnit.SECONDS);
            } catch (ExecutionException err) {
                commitError = err.getCause();
            }
        }
        // whatever the clients saw, the log must be replayable: check it first
        try (DBManager manager = restart()) {
            assertEquals(Arrays.asList("1=1"), rows(manager));
        }
        assertNull("the COMMIT must succeed", commitError);
        assertNotNull("the ROLLBACK must be refused, the COMMIT owns the completion of the transaction", rollbackRefusal);
        assertTrue(rollbackRefusal.getMessage(), rollbackRefusal.getMessage().contains("is already being committed or rolled back"));
    }

    @Test
    public void statementOnCompletingTransactionIsRefused() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(1,1)", Collections.emptyList(), new TransactionContext(tx));

            CountDownLatch reached = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            holdFirstCompletion(reached, release);
            Future<?> commit = executor.submit(() -> {
                commitTransaction(manager, "tblspace1", tx);
                return null;
            });
            try {
                assertTrue(reached.await(30, TimeUnit.SECONDS));
                try {
                    executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(2,2)", Collections.emptyList(), new TransactionContext(tx));
                    fail("a statement must not join a transaction whose COMMIT has started");
                } catch (StatementExecutionException expected) {
                    assertTrue(expected.getMessage(), expected.getMessage().contains("is being committed or rolled back"));
                }
            } finally {
                release.countDown();
            }
            commit.get(30, TimeUnit.SECONDS);
            assertEquals(Arrays.asList("1=1"), rows(manager));
        }
        try (DBManager manager = restart()) {
            assertEquals(Arrays.asList("1=1"), rows(manager));
        }
    }

    @Test
    public void completionOfACompletedTransactionIsRefused() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(1,1)", Collections.emptyList(), new TransactionContext(tx));
            // a second completion of a completed transaction is refused before reaching the log
            commitTransaction(manager, "tblspace1", tx);
            try {
                roolbackTransaction(manager, "tblspace1", tx);
                fail("the transaction does not exist anymore");
            } catch (StatementExecutionException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains("no such transaction"));
            }
            assertEquals(Arrays.asList("1=1"), rows(manager));
        }
        try (DBManager manager = restart()) {
            assertEquals(Arrays.asList("1=1"), rows(manager));
        }
    }
}
