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

import static herddb.core.TestUtils.execute;
import static herddb.core.TestUtils.executeUpdate;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import herddb.file.FileCommitLogManager;
import herddb.file.FileMetadataStorageManager;
import herddb.log.LogSequenceNumber;
import herddb.model.StatementEvaluationContext;
import herddb.model.StatementExecutionException;
import herddb.model.TransactionContext;
import herddb.model.commands.CreateTableSpaceStatement;
import herddb.model.commands.DeleteStatement;
import herddb.server.ServerConfiguration;
import herddb.storage.DataStorageManagerException;
import herddb.utils.Bytes;
import herddb.utils.SystemInstrumentation;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * A checkpoint must never be written for a failed tablespace, and a tablespace failing to checkpoint
 * must not stop the checkpoint of the others.
 */
public class CheckpointFailureTest {

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private FailureInjectingDataStorageManager dataStorageManager;

    @After
    public void clearInstrumentation() {
        SystemInstrumentation.clear();
    }

    /**
     * Starts a manager with the given tablespaces, each with a table holding a row, and pauses the
     * activator, so that a failed tablespace is neither restarted nor checkpointed by it.
     */
    private DBManager startManager(String... tableSpaces) throws Exception {
        Path baseDir = folder.newFolder().toPath();
        dataStorageManager = new FailureInjectingDataStorageManager(baseDir.resolve("data"));
        DBManager manager = new DBManager("localhost",
                new FileMetadataStorageManager(baseDir.resolve("metadata")),
                dataStorageManager,
                new FileCommitLogManager(baseDir.resolve("logs")),
                baseDir.resolve("tmp"), null, new ServerConfiguration(), null);
        manager.start();
        for (String tableSpace : tableSpaces) {
            manager.executeStatement(new CreateTableSpaceStatement(tableSpace, Collections.singleton("localhost"), "localhost", 1, 0, 0),
                    StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
            assertTrue(manager.waitForTablespace(tableSpace, 10000));
        }
        pauseActivator(manager);
        for (String tableSpace : tableSpaces) {
            execute(manager, "CREATE TABLE " + tableSpace + ".t (k int primary key, v int)", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO " + tableSpace + ".t (k,v) values(1,1)", Collections.emptyList());
        }
        return manager;
    }

    /**
     * Pauses the activator and waits until it is actually parked: a pass already waiting for a
     * request would otherwise still run once.
     */
    static void pauseActivator(DBManager manager) throws InterruptedException {
        manager.setActivatorPauseStatus(true);
        manager.triggerActivator(ActivatorRunRequest.NOOP);
        String name = "hdb-" + manager.getNodeId() + "-activator";
        long deadline = System.currentTimeMillis() + 10_000;
        while (true) {
            boolean parked = false;
            for (Thread thread : Thread.getAllStackTraces().keySet()) {
                if (thread.getName().equals(name) && thread.isAlive() && thread.getState() == Thread.State.WAITING) {
                    parked = true;
                }
            }
            if (parked) {
                return;
            }
            assertTrue("the activator must pause", System.currentTimeMillis() < deadline);
            Thread.sleep(10);
        }
    }

    private LogSequenceNumber lastCheckpoint(DBManager manager, String tableSpace) throws Exception {
        return dataStorageManager.getLastcheckpointSequenceNumber(manager.getTableSpaceManager(tableSpace).getTableSpaceUUID());
    }

    @Test
    public void failedCheckpointOfOneTableSpaceDoesNotStopTheOthers() throws Exception {
        try (DBManager manager = startManager("tblspace1", "tblspace2")) {
            // the iteration order of the checkpoint: make the first one fail
            List<String> order = new ArrayList<>(manager.getLocalTableSpaces());
            order.removeIf(name -> !name.startsWith("tblspace"));
            String first = order.get(0);
            String second = order.get(1);
            executeUpdate(manager, "INSERT INTO " + second + ".t (k,v) values(2,2)", Collections.emptyList());
            LogSequenceNumber secondBefore = lastCheckpoint(manager, second);

            dataStorageManager.failCheckpointOf = manager.getTableSpaceManager(first).getTableSpaceUUID();
            try {
                manager.checkpoint();
                fail("the failure of the checkpoint of " + first + " must be reported");
            } catch (DataStorageManagerException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains("simulated failure"));
            } finally {
                dataStorageManager.failCheckpointOf = null;
            }
            assertTrue("the other tablespace must still be checkpointed", lastCheckpoint(manager, second).after(secondBefore));
        }
    }

    @Test
    public void checkpointOfAFailedTableSpaceIsRefused() throws Exception {
        try (DBManager manager = startManager("tblspace1")) {
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
            AbstractTableManager tableManager = tableSpaceManager.getTableManager("t");
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(2,2)", Collections.emptyList());
            LogSequenceNumber before = lastCheckpoint(manager, "tblspace1");
            LogSequenceNumber tableBefore = dataStorageManager.getLatestTableStatus(tableSpaceManager.getTableSpaceUUID(),
                    tableManager.getTable().uuid).sequenceNumber;

            tableSpaceManager.setFailed("simulated failure", null);

            try {
                tableSpaceManager.checkpoint(false, false, false);
                fail("the checkpoint of a failed tablespace must be refused");
            } catch (DataStorageManagerException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains("is failed"));
            }
            try {
                tableManager.checkpoint(false);
                fail("the checkpoint of a table of a failed tablespace must be refused");
            } catch (DataStorageManagerException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains("is failed"));
            }
            // skipped, not reported: the activator restarts the failed tablespace
            manager.checkpoint();

            assertEquals(before, lastCheckpoint(manager, "tblspace1"));
            assertEquals(tableBefore, dataStorageManager.getLatestTableStatus(tableSpaceManager.getTableSpaceUUID(),
                    tableManager.getTable().uuid).sequenceNumber);
        }
    }

    /**
     * A checkpoint waiting for the tablespace lock held by a statement that fails the tablespace must
     * be refused once it gets the lock.
     */
    @Test
    public void checkpointIsRefusedIfTheTableSpaceFailsWhileWaitingForTheLock() throws Exception {
        try (DBManager manager = startManager("tblspace1")) {
            assertCheckpointRefusedIfFailedWhileWaitingForTheLock(manager,
                    () -> executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(2,2)", Collections.emptyList()));
        }
    }

    /**
     * The same, for a tablespace without user tables: no table checkpoint can notice the failure, only
     * the tablespace itself.
     */
    @Test
    public void checkpointOfATableSpaceWithoutTablesIsRefusedIfTheTableSpaceFailsWhileWaitingForTheLock() throws Exception {
        try (DBManager manager = startManager("tblspace1")) {
            execute(manager, "DROP TABLE tblspace1.t", Collections.emptyList());
            // the statement holds the tablespace lock before finding that the table does not exist
            assertCheckpointRefusedIfFailedWhileWaitingForTheLock(manager,
                    () -> manager.executeStatement(new DeleteStatement("tblspace1", "t", Bytes.from_int(1), null),
                            StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION));
        }
    }

    /**
     * Runs the statement and, while it holds the tablespace lock, starts a checkpoint, waits for it to
     * wait for that lock, and fails the tablespace; the checkpoint must be refused.
     */
    private void assertCheckpointRefusedIfFailedWhileWaitingForTheLock(DBManager manager, Callable<?> statement) throws Exception {
        TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
        LogSequenceNumber before = lastCheckpoint(manager, "tblspace1");

        Thread statementThread = Thread.currentThread();
        AtomicReference<Thread> checkpointThread = new AtomicReference<>();
        CompletableFuture<Object> checkpoint = new CompletableFuture<>();
        SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener("tableAwareStatementLocked") {
            @Override
            public void acceptSingle(Object... args) throws Exception {
                if (Thread.currentThread() != statementThread || checkpointThread.get() != null) {
                    return;
                }
                Thread thread = new Thread(() -> {
                    try {
                        checkpoint.complete(tableSpaceManager.checkpoint(false, false, false));
                    } catch (Throwable t) {
                        checkpoint.completeExceptionally(t);
                    }
                }, "checkpoint");
                checkpointThread.set(thread);
                thread.start();
                // the checkpoint passes the first check and waits for the lock held by this statement
                long deadline = System.currentTimeMillis() + 10_000;
                while (thread.getState() != Thread.State.WAITING) {
                    assertTrue("the checkpoint must wait for the tablespace lock", System.currentTimeMillis() < deadline);
                    Thread.sleep(10);
                }
                tableSpaceManager.setFailed("simulated failure of a statement", null);
            }
        });
        try {
            statement.call();
        } catch (StatementExecutionException ignore) {
            // the table may not exist
        }
        assertTrue("the statement must have taken the tablespace lock", checkpointThread.get() != null);

        try {
            checkpoint.get(10, TimeUnit.SECONDS);
            fail("the checkpoint must be refused");
        } catch (ExecutionException expected) {
            assertTrue(expected.getCause() + "", expected.getCause() instanceof DataStorageManagerException);
            assertTrue(expected.getCause().getMessage(), expected.getCause().getMessage().contains("is failed"));
        }
        assertEquals(before, lastCheckpoint(manager, "tblspace1"));
    }

    /**
     * The checkpoint taken by a dump runs under the tablespace lock taken by the dump itself: when it
     * fails, the lock must be given back.
     */
    @Test
    public void failedCheckpointOfADumpReleasesTheTableSpaceLock() throws Exception {
        DBManager manager = startManager("tblspace1");
        TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
        dataStorageManager.failCheckpointOf = tableSpaceManager.getTableSpaceUUID();
        try {
            tableSpaceManager.dumpTableSpace("dump1", null, 10, true);
            fail("the dump must fail");
        } catch (DataStorageManagerException expected) {
            assertTrue(expected.getMessage(), expected.getMessage().contains("simulated failure"));
        } finally {
            dataStorageManager.failCheckpointOf = null;
        }
        // a checkpoint needs the tablespace lock; if the lock is held forever the manager cannot be
        // closed either, so it is closed only once the lock is known to be free
        CompletableFuture<Void> checkpoint = CompletableFuture.runAsync(() -> tableSpaceManager.checkpoint(false, false, false));
        try {
            checkpoint.get(10, TimeUnit.SECONDS);
        } catch (TimeoutException err) {
            fail("the tablespace lock has not been released by the failed dump");
        }
        manager.close();
    }
}
