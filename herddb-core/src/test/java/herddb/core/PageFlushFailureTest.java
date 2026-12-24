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

import static herddb.core.CheckpointFailureTest.pauseActivator;
import static herddb.core.TestUtils.execute;
import static herddb.core.TestUtils.executeUpdate;
import static herddb.core.TestUtils.scan;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import herddb.file.FileCommitLogManager;
import herddb.file.FileMetadataStorageManager;
import herddb.model.DataScanner;
import herddb.model.StatementEvaluationContext;
import herddb.model.TransactionContext;
import herddb.model.commands.CreateTableSpaceStatement;
import herddb.server.ServerConfiguration;
import herddb.storage.DataStorageManagerException;
import herddb.utils.DataAccessor;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * A page that cannot be written must fail the tablespace owning it, which is restarted from the log,
 * and must never be referenced by a checkpoint: otherwise the next checkpoint persists a table that
 * references a page which does not exist, and the log that could rebuild it is trimmed.
 */
public class PageFlushFailureTest {

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private Path baseDir;
    private FailureInjectingDataStorageManager dataStorageManager;

    @Before
    public void setup() throws Exception {
        baseDir = folder.newFolder().toPath();
    }

    private DBManager startManager(ServerConfiguration configuration) throws Exception {
        dataStorageManager = new FailureInjectingDataStorageManager(baseDir.resolve("data"));
        DBManager manager = new DBManager("localhost",
                new FileMetadataStorageManager(baseDir.resolve("metadata")),
                dataStorageManager,
                new FileCommitLogManager(baseDir.resolve("logs")),
                baseDir.resolve("tmp"), null, configuration, null);
        manager.start();
        return manager;
    }

    private static void createTableSpace(DBManager manager, String tableSpace) throws Exception {
        manager.executeStatement(new CreateTableSpaceStatement(tableSpace, Collections.singleton("localhost"), "localhost", 1, 0, 0),
                StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
        assertTrue(manager.waitForTablespace(tableSpace, 10000));
        execute(manager, "CREATE TABLE " + tableSpace + ".t (k int primary key, v string)", Collections.emptyList());
    }

    private static void insert(DBManager manager, String tableSpace, int from, int to, String value) throws Exception {
        for (int k = from; k <= to; k++) {
            executeUpdate(manager, "INSERT INTO " + tableSpace + ".t (k,v) values(?,?)", Arrays.asList(k, value));
        }
    }

    private static List<Integer> keys(DBManager manager, String tableSpace) throws Exception {
        try (DataScanner scan = scan(manager, "SELECT k FROM " + tableSpace + ".t ORDER BY k", Collections.emptyList())) {
            List<Integer> result = new ArrayList<>();
            for (DataAccessor row : scan.consume()) {
                result.add((Integer) row.get("k"));
            }
            return result;
        }
    }

    private static List<Integer> range(int from, int to) {
        List<Integer> result = new ArrayList<>();
        for (int k = from; k <= to; k++) {
            result.add(k);
        }
        return result;
    }

    private static TableSpaceManager waitForRestart(DBManager manager, String tableSpace, TableSpaceManager failed) throws Exception {
        long deadline = System.currentTimeMillis() + 20_000;
        while (true) {
            TableSpaceManager current = manager.getTableSpaceManager(tableSpace);
            if (current != null && current != failed && current.isLeader()) {
                return current;
            }
            assertTrue("the failed tablespace must be restarted", System.currentTimeMillis() < deadline);
            Thread.sleep(50);
        }
    }

    /**
     * Lets the activator restart the failed tablespace, then checks its rows and that it can checkpoint.
     */
    private void checkRestarts(DBManager manager, String tableSpace, TableSpaceManager failed, List<Integer> expected) throws Exception {
        manager.setActivatorPauseStatus(false);
        waitForRestart(manager, tableSpace, failed);
        assertEquals(expected, keys(manager, tableSpace));
        manager.checkpoint();
    }

    @Test
    public void newPageWriteFailureDuringCheckpoint() throws Exception {
        List<Integer> expected = range(1, 10);
        try (DBManager manager = startManager(new ServerConfiguration())) {
            createTableSpace(manager, "tblspace1");
            insert(manager, "tblspace1", 1, 10, "a");
            pauseActivator(manager);
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");

            dataStorageManager.failWritePages.set(1);
            try {
                manager.checkpoint();
                fail("the checkpoint must fail");
            } catch (DataStorageManagerException expectedError) {
                assertTrue(expectedError.getMessage(), expectedError.getMessage().contains("simulated failure"));
            }
            assertEquals(1, dataStorageManager.writePageFailures.get());
            assertTrue("a page that cannot be written must fail the tablespace", tableSpaceManager.isFailed());
            assertEquals("the rows of the page not written must still be readable", expected, keys(manager, "tblspace1"));

            checkRestarts(manager, "tblspace1", tableSpaceManager, expected);
        }
        try (DBManager manager = startManager(new ServerConfiguration())) {
            assertTrue(manager.waitForTablespace("tblspace1", 10000));
            assertEquals(expected, keys(manager, "tblspace1"));
        }
    }

    @Test
    public void rebuiltPageWriteFailureDuringCheckpoint() throws Exception {
        List<Integer> expected = range(1, 2);
        try (DBManager manager = startManager(new ServerConfiguration())) {
            createTableSpace(manager, "tblspace1");
            insert(manager, "tblspace1", 1, 10, "a");
            manager.checkpoint();
            // the page written above becomes small and dirty: the next checkpoint moves its two live
            // records to a new page, rebuilt in memory and then written
            executeUpdate(manager, "DELETE FROM tblspace1.t WHERE k > 2", Collections.emptyList());
            pauseActivator(manager);
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");

            dataStorageManager.failWritePages.set(1);
            try {
                manager.checkpoint();
                fail("the checkpoint must fail");
            } catch (DataStorageManagerException expectedError) {
                assertTrue(expectedError.getMessage(), expectedError.getMessage().contains("simulated failure"));
            }
            assertEquals(1, dataStorageManager.writePageFailures.get());
            assertTrue("a page that cannot be written must fail the tablespace", tableSpaceManager.isFailed());
            assertEquals("the rows moved to the page not written must still be readable", expected, keys(manager, "tblspace1"));

            checkRestarts(manager, "tblspace1", tableSpaceManager, expected);
        }
        try (DBManager manager = startManager(new ServerConfiguration())) {
            assertTrue(manager.waitForTablespace("tblspace1", 10000));
            assertEquals(expected, keys(manager, "tblspace1"));
        }
    }

    /**
     * Pages are unloaded through the page replacement policy shared by every tablespace, by whichever
     * thread needs a new page: a page that cannot be written while unloading it must fail the
     * tablespace owning it, not the statement, possibly of another tablespace, that caused the unload.
     */
    @Test
    public void pageWriteFailureWhileUnloading() throws Exception {
        pageWriteFailureWhileUnloading(owner -> dataStorageManager.failWritePagesOf = owner);
    }

    /**
     * The same with an Error that is not fatal for the node (a VirtualMachineError would stop it,
     * see FatalErrorTest): the page must not be left as flushed, otherwise the next checkpoint skips
     * it, trims the log and its rows are lost.
     */
    @Test
    public void pageWriteErrorWhileUnloading() throws Exception {
        pageWriteFailureWhileUnloading(owner -> dataStorageManager.writePageHook = owner == null ? null
                : (tableSpace, pageId, records) -> {
                    if (tableSpace.equals(owner)) {
                        dataStorageManager.writePageFailures.incrementAndGet();
                        throw new AssertionError("simulated");
                    }
                });
    }

    /**
     * A new page whose write fails with an Error, not fatal for the node, during a checkpoint must
     * stay a new, writable page, as for any other failure.
     */
    @Test
    public void newPageWriteErrorDuringCheckpoint() throws Exception {
        List<Integer> expected = range(1, 10);
        try (DBManager manager = startManager(new ServerConfiguration())) {
            createTableSpace(manager, "tblspace1");
            insert(manager, "tblspace1", 1, 10, "a");
            pauseActivator(manager);
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");

            AtomicBoolean armed = new AtomicBoolean(true);
            dataStorageManager.writePageHook = (tableSpace, pageId, records) -> {
                if (armed.compareAndSet(true, false)) {
                    throw new AssertionError("simulated");
                }
            };
            try {
                tableSpaceManager.checkpoint(false, false, false);
                fail("the checkpoint must fail");
            } catch (AssertionError expectedError) {
                // not the AssertionError of fail()
                assertEquals("simulated", expectedError.getMessage());
            }
            dataStorageManager.writePageHook = null;
            assertTrue("a page that cannot be written must fail the tablespace", tableSpaceManager.isFailed());
            TableManager tableManager = (TableManager) tableSpaceManager.getTableManager("t");
            for (DataPage page : tableManager.getLoadedPages()) {
                if (!page.immutable) {
                    assertTrue("the page not written must stay writable", page.writable);
                }
            }
            assertEquals("the rows of the page not written must still be readable", expected, keys(manager, "tblspace1"));

            checkRestarts(manager, "tblspace1", tableSpaceManager, expected);
        }
        try (DBManager manager = startManager(new ServerConfiguration())) {
            assertTrue(manager.waitForTablespace("tblspace1", 10000));
            assertEquals(expected, keys(manager, "tblspace1"));
        }
    }

    /**
     * Runs the unload scenario, making the page writes of the owner fail with {@code failWritesOf},
     * called with the uuid of the owner, and then with null to stop the failures.
     */
    private void pageWriteFailureWhileUnloading(Consumer<String> failWritesOf) throws Exception {
        ServerConfiguration configuration = new ServerConfiguration();
        configuration.set(ServerConfiguration.PROPERTY_MAX_LOGICAL_PAGE_SIZE, 10 * 1024);
        configuration.set(ServerConfiguration.PROPERTY_MAX_DATA_MEMORY, 3 * 10 * 1024);
        char[] chars = new char[1000];
        Arrays.fill(chars, 'x');
        String value = new String(chars);
        List<Integer> expected = range(1, 40);
        try (DBManager manager = startManager(configuration)) {
            createTableSpace(manager, "owner");
            createTableSpace(manager, "other");
            pauseActivator(manager);
            insert(manager, "owner", 1, 40, value);
            TableSpaceManager owner = manager.getTableSpaceManager("owner");
            TableSpaceManager other = manager.getTableSpaceManager("other");

            failWritesOf.accept(owner.getTableSpaceUUID());
            // every insert must succeed, even those whose new page makes a page of the owner unload
            insert(manager, "other", 1, 60, value);
            failWritesOf.accept(null);

            assertTrue("no page of the owner has been unloaded", dataStorageManager.writePageFailures.get() > 0);
            assertTrue("a page that cannot be written must fail the tablespace owning it", owner.isFailed());
            assertFalse(other.isFailed());
            assertEquals("the rows of the pages not written must still be readable", expected, keys(manager, "owner"));
            assertEquals(range(1, 60), keys(manager, "other"));

            checkRestarts(manager, "owner", owner, expected);
        }
        try (DBManager manager = startManager(configuration)) {
            assertTrue(manager.waitForTablespace("owner", 10000));
            assertTrue(manager.waitForTablespace("other", 10000));
            assertEquals(expected, keys(manager, "owner"));
            assertEquals(range(1, 60), keys(manager, "other"));
        }
    }
}
