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
import static herddb.core.TestUtils.scan;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import herddb.file.FileCommitLogManager;
import herddb.file.FileMetadataStorageManager;
import herddb.model.DataScanner;
import herddb.model.StatementEvaluationContext;
import herddb.model.StatementExecutionException;
import herddb.model.TableSpace;
import herddb.model.TransactionContext;
import herddb.model.commands.CreateTableSpaceStatement;
import herddb.model.commands.ScanStatement;
import herddb.model.commands.TruncateTableStatement;
import herddb.server.ServerConfiguration;
import herddb.storage.DataStorageManagerException;
import herddb.utils.DataAccessor;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.StampedLock;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * A VirtualMachineError caught by the engine stops the whole node, which refuses every statement
 * and does no more work, and tells the fatal error handler; any other Error is handled as an
 * exception, and never ends the activator.
 */
public class FatalErrorTest {

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private Path baseDir;
    private FailureInjectingDataStorageManager dataStorageManager;
    private final AtomicInteger fatalErrors = new AtomicInteger();
    private final AtomicReference<Throwable> fatalError = new AtomicReference<>();

    @Before
    public void setup() throws Exception {
        baseDir = folder.newFolder().toPath();
    }

    private DBManager newManager() {
        dataStorageManager = new FailureInjectingDataStorageManager(baseDir.resolve("data"));
        DBManager manager = new DBManager("localhost",
                new FileMetadataStorageManager(baseDir.resolve("metadata")),
                dataStorageManager,
                new FileCommitLogManager(baseDir.resolve("logs")),
                baseDir.resolve("tmp"), null, new ServerConfiguration(), null);
        manager.setFatalErrorHandler(error -> {
            fatalErrors.incrementAndGet();
            fatalError.set(error);
        });
        return manager;
    }

    private DBManager startManagerWithData() throws Exception {
        DBManager manager = newManager();
        manager.start();
        manager.executeStatement(new CreateTableSpaceStatement("tblspace1", Collections.singleton("localhost"), "localhost", 1, 0, 0),
                StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
        assertTrue(manager.waitForTablespace("tblspace1", 10000));
        execute(manager, "CREATE TABLE tblspace1.t (k int primary key, v int)", Collections.emptyList());
        executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(1,1)", Collections.emptyList());
        executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(2,2)", Collections.emptyList());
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

    private static Thread activatorThread(DBManager manager) {
        String name = "hdb-" + manager.getNodeId() + "-activator";
        for (Thread thread : Thread.getAllStackTraces().keySet()) {
            if (thread.getName().equals(name)) {
                return thread;
            }
        }
        return null;
    }

    private void assertStatementsRefused(DBManager manager) throws Exception {
        try {
            // reaches the node without planning, which needs the metadata of booted tablespaces
            manager.executeStatement(new CreateTableSpaceStatement("tblspace2", Collections.singleton("localhost"), "localhost", 1, 0, 0),
                    StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
            fail("a node stopped by a fatal error must refuse every statement");
        } catch (StatementExecutionException expected) {
            assertTrue(expected.getMessage(), expected.getMessage().contains("fatal error"));
        }
        try {
            manager.checkpoint();
            fail("a node stopped by a fatal error must refuse to checkpoint");
        } catch (DataStorageManagerException expected) {
        }
    }

    private void assertPlannedStatementsRefused(DBManager manager) throws Exception {
        try {
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(3,3)", Collections.emptyList());
            fail("a node stopped by a fatal error must refuse every statement");
        } catch (StatementExecutionException expected) {
            assertTrue(expected.getMessage(), expected.getMessage().contains("fatal error"));
        }
        try {
            rows(manager);
            fail("a node stopped by a fatal error must refuse every statement");
        } catch (StatementExecutionException expected) {
            assertTrue(expected.getMessage(), expected.getMessage().contains("fatal error"));
        }
    }

    /**
     * The entry points of a tablespace reached without going through DBManager, by
     * herddb-collections (statements and scans) and by a restore, refuse to work too.
     */
    private static void assertTableSpaceEntryPointsRefused(TableSpaceManager tableSpace) throws Exception {
        try {
            tableSpace.executeStatement(new TruncateTableStatement("tblspace1", "t"),
                    StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
            fail("a node stopped by a fatal error must refuse every statement");
        } catch (StatementExecutionException expected) {
            assertTrue(expected.getMessage(), expected.getMessage().contains("fatal error"));
        }
        int transactions = tableSpace.getTransactions().size();
        for (TransactionContext transactionContext : Arrays.asList(TransactionContext.NO_TRANSACTION,
                TransactionContext.AUTOTRANSACTION_TRANSACTION)) {
            ScanStatement scan = new ScanStatement("tblspace1", "t", null, null, null, null);
            try {
                // locking, so that an implicit transaction would write a BEGIN to the log
                tableSpace.scan(scan, StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), transactionContext, true, true);
                fail("a node stopped by a fatal error must refuse every scan");
            } catch (StatementExecutionException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains("fatal error"));
            }
        }
        assertEquals("a refused scan must not begin a transaction", transactions, tableSpace.getTransactions().size());
        try {
            tableSpace.restoreTableData("t", Collections.emptyList());
            fail("a node stopped by a fatal error must refuse a restore");
        } catch (StatementExecutionException expected) {
            assertTrue(expected.getMessage(), expected.getMessage().contains("fatal error"));
        }
        try {
            tableSpace.restoreFinished();
            fail("a node stopped by a fatal error must refuse a restore");
        } catch (StatementExecutionException expected) {
            assertTrue(expected.getMessage(), expected.getMessage().contains("fatal error"));
        }
    }

    /**
     * Closing the node stopped by a fatal error must still work: the activator, alive, releases
     * every resource.
     */
    private static void closeAndCheckTheActivator(DBManager manager) throws Exception {
        Thread activator = activatorThread(manager);
        assertNotNull("the activator must not die", activator);
        assertTrue("the activator must not die", activator.isAlive());
        CompletableFuture.runAsync(manager::close).get(20, TimeUnit.SECONDS);
        activator.join(20_000);
        assertFalse(activator.isAlive());
    }

    @Test
    public void outOfMemoryDuringACheckpointStopsTheNode() throws Exception {
        DBManager manager = startManagerWithData();
        try {
            TableSpaceManager tableSpace = manager.getTableSpaceManager("tblspace1");
            OutOfMemoryError oom = new OutOfMemoryError("simulated");
            AtomicBoolean armed = new AtomicBoolean(true);
            dataStorageManager.writePageHook = (uuid, pageId, records) -> {
                if (uuid.equals(tableSpace.getTableSpaceUUID()) && armed.compareAndSet(true, false)) {
                    throw oom;
                }
            };
            try {
                manager.checkpoint();
                fail("the error must be rethrown");
            } catch (OutOfMemoryError expected) {
                assertSame(oom, expected);
            }
            assertTrue(manager.isFatal());
            assertSame(oom, manager.getFatalError());
            assertEquals(1, fatalErrors.get());
            assertSame(oom, fatalError.get());
            assertTrue(tableSpace.isFailed());

            assertStatementsRefused(manager);
            assertPlannedStatementsRefused(manager);
            assertTableSpaceEntryPointsRefused(tableSpace);

            // the failed tablespace is not restarted
            manager.triggerActivator(ActivatorRunRequest.FULL);
            Thread.sleep(2000);
            assertSame(tableSpace, manager.getTableSpaceManager("tblspace1"));
            assertEquals("the handler is told once", 1, fatalErrors.get());
        } finally {
            closeAndCheckTheActivator(manager);
        }
        try (DBManager reopened = newManager()) {
            reopened.start();
            assertTrue(reopened.waitForTablespace("tblspace1", 10000));
            assertEquals(Arrays.asList("1=1", "2=2"), rows(reopened));
            assertFalse(reopened.isFatal());
        }
    }

    /**
     * A fatal error applying a TRUNCATE TABLE, which runs under the tablespace write lock, written to
     * the log already: the node stops, the statement fails, and the write lock is released, so that
     * the node can be closed.
     */
    @Test(timeout = 120_000)
    public void outOfMemoryApplyingATruncateStopsTheNodeAndReleasesTheLock() throws Exception {
        DBManager manager = startManagerWithData();
        try {
            TableSpaceManager tableSpace = manager.getTableSpaceManager("tblspace1");
            OutOfMemoryError oom = new OutOfMemoryError("simulated");
            dataStorageManager.truncateKeyToPageError.set(oom);
            try {
                executeUpdate(manager, "TRUNCATE TABLE tblspace1.t", Collections.emptyList());
                fail("the statement must fail");
            } catch (StatementExecutionException expected) {
                assertSame(oom, expected.getCause());
            }
            assertTrue(manager.isFatal());
            assertSame(oom, manager.getFatalError());
            assertEquals(1, fatalErrors.get());
            assertTrue(tableSpace.isFailed());
            assertFalse("the tablespace write lock must be released", isTableSpaceWriteLocked(tableSpace));
            assertStatementsRefused(manager);
        } finally {
            closeAndCheckTheActivator(manager);
        }
        try (DBManager reopened = newManager()) {
            reopened.start();
            assertTrue(reopened.waitForTablespace("tblspace1", 10000));
            // the TRUNCATE is in the log
            assertEquals(Collections.emptyList(), rows(reopened));
        }
    }

    private static boolean isTableSpaceWriteLocked(TableSpaceManager tableSpaceManager) throws Exception {
        Field field = TableSpaceManager.class.getDeclaredField("generalLock");
        field.setAccessible(true);
        return ((StampedLock) field.get(tableSpaceManager)).isWriteLocked();
    }

    @Test
    public void outOfMemoryBootingATableSpaceStopsTheNode() throws Exception {
        startManagerWithData().close();

        DBManager manager = newManager();
        try {
            OutOfMemoryError oom = new OutOfMemoryError("simulated");
            dataStorageManager.loadTablesError.set(oom);
            manager.start();
            long deadline = System.currentTimeMillis() + 20_000;
            while (!manager.isFatal()) {
                assertTrue("the node must enter the fatal state", System.currentTimeMillis() < deadline);
                Thread.sleep(50);
            }
            assertSame(oom, manager.getFatalError());
            assertEquals(1, fatalErrors.get());
            assertSame(oom, fatalError.get());

            assertStatementsRefused(manager);

            // no boot is attempted again
            manager.triggerActivator(ActivatorRunRequest.FULL);
            Thread.sleep(2000);
            // the pass that got the error stopped at once
            assertNull(manager.getTableSpaceManager("tblspace1"));
            assertNull(manager.getTableSpaceManager(TableSpace.DEFAULT));
        } finally {
            closeAndCheckTheActivator(manager);
        }
        try (DBManager reopened = newManager()) {
            reopened.start();
            assertTrue(reopened.waitForTablespace("tblspace1", 10000));
            assertEquals(Arrays.asList("1=1", "2=2"), rows(reopened));
        }
    }

    /**
     * An Error that is not a VirtualMachineError, thrown booting a tablespace, is handled as an
     * exception: the activator survives and boots the tablespace at its next pass.
     */
    @Test
    public void nonFatalErrorBootingATableSpaceDoesNotStopTheActivator() throws Exception {
        startManagerWithData().close();

        try (DBManager manager = newManager()) {
            dataStorageManager.loadTablesError.set(new AssertionError("simulated"));
            manager.start();
            assertTrue(manager.waitForTablespace("tblspace1", 20000));
            assertTrue(manager.waitForTablespace(TableSpace.DEFAULT, 20000));
            assertNull(dataStorageManager.loadTablesError.get());
            assertFalse(manager.isFatal());
            assertEquals(0, fatalErrors.get());
            assertEquals(Arrays.asList("1=1", "2=2"), rows(manager));
            assertTrue(activatorThread(manager).isAlive());
        }
    }

    /**
     * An Error that is not a VirtualMachineError, thrown writing a page during a checkpoint, fails
     * the tablespace only, which is restarted.
     */
    @Test
    public void nonFatalErrorDuringACheckpointRestartsTheTableSpace() throws Exception {
        assertCheckpointErrorRestartsTheTableSpace(new AssertionError("simulated"));
    }

    /**
     * An OutOfMemoryError for direct memory, from the JDK or from Netty, is not fatal: it fails the
     * tablespace only, which is restarted.
     */
    @Test
    public void directMemoryErrorDuringACheckpointRestartsTheTableSpace() throws Exception {
        for (Error error : directMemoryErrors()) {
            baseDir = folder.newFolder().toPath();
            assertCheckpointErrorRestartsTheTableSpace(error);
        }
    }

    private static List<Error> directMemoryErrors() throws Exception {
        // JDK 8 to 11, and JDK 16 onwards
        List<Error> errors = new ArrayList<>(Arrays.asList(
                new OutOfMemoryError("Direct buffer memory"),
                new OutOfMemoryError("Cannot reserve 8192 bytes of direct buffer memory (allocated: 1048576, limit: 1048576)")));
        Constructor<?> nettyError = Class.forName("io.netty.util.internal.OutOfDirectMemoryError").getDeclaredConstructor(String.class);
        nettyError.setAccessible(true);
        errors.add((Error) nettyError.newInstance("failed to allocate 16777216 byte(s) of direct memory (used: 1, max: 1)"));
        return errors;
    }

    @Test
    public void onlyDirectMemoryErrorsAreNotFatal() throws Exception {
        for (Error error : directMemoryErrors()) {
            assertFalse(error.toString(), DBManager.isFatalError(error));
            assertFalse(error.toString(), DBManager.isFatalError(new RuntimeException(new DataStorageManagerException(error))));
            OutOfMemoryError heap = new OutOfMemoryError("Java heap space");
            error.initCause(heap);
            assertTrue("a fatal cause is fatal: " + error, DBManager.isFatalError(error));
        }
        assertTrue(DBManager.isFatalError(new OutOfMemoryError("Java heap space")));
        assertTrue(DBManager.isFatalError(new OutOfMemoryError()));
        assertTrue(DBManager.isFatalError(new OutOfMemoryError("Metaspace")));
        assertTrue(DBManager.isFatalError(new RuntimeException(new OutOfMemoryError("GC overhead limit exceeded"))));
        assertTrue(DBManager.isFatalError(new StackOverflowError()));
        assertFalse(DBManager.isFatalError(new AssertionError("Direct buffer memory")));
    }

    private void assertCheckpointErrorRestartsTheTableSpace(Error error) throws Exception {
        try (DBManager manager = startManagerWithData()) {
            TableSpaceManager tableSpace = manager.getTableSpaceManager("tblspace1");
            AtomicBoolean armed = new AtomicBoolean(true);
            dataStorageManager.writePageHook = (uuid, pageId, records) -> {
                if (uuid.equals(tableSpace.getTableSpaceUUID()) && armed.compareAndSet(true, false)) {
                    throw error;
                }
            };
            try {
                manager.checkpoint();
                fail("the error must be rethrown");
            } catch (Error expected) {
                assertSame(error, expected);
            }
            assertTrue(tableSpace.isFailed());
            assertFalse(manager.isFatal());

            long deadline = System.currentTimeMillis() + 20_000;
            while (manager.getTableSpaceManager("tblspace1") == tableSpace
                    || manager.getTableSpaceManager("tblspace1") == null
                    || !manager.getTableSpaceManager("tblspace1").isLeader()) {
                assertTrue("the failed tablespace must be restarted", System.currentTimeMillis() < deadline);
                Thread.sleep(50);
            }
            assertEquals(Arrays.asList("1=1", "2=2"), rows(manager));
            manager.checkpoint();
            assertEquals(0, fatalErrors.get());
        }
    }
}
