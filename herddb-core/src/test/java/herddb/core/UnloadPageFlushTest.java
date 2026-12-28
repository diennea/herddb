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
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import herddb.file.FileCommitLogManager;
import herddb.file.FileMetadataStorageManager;
import herddb.log.LogSequenceNumber;
import herddb.model.DataScanner;
import herddb.model.Record;
import herddb.model.StatementEvaluationContext;
import herddb.model.TransactionContext;
import herddb.model.commands.CreateTableSpaceStatement;
import herddb.server.ServerConfiguration;
import herddb.storage.DataStorageManagerException;
import herddb.utils.DataAccessor;
import herddb.utils.SystemInstrumentation;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * A new page unloaded through the page replacement policy is written without holding its page lock:
 * statements changing its records must not wait for the write, and a checkpoint running meanwhile
 * must neither miss the page nor reference it before it is on disk.
 */
public class UnloadPageFlushTest {

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private Path baseDir;
    private FailureInjectingDataStorageManager dataStorageManager;
    private ExecutorService executor;

    /**
     * Released at the end of every test, so that no thread stays blocked in a page write.
     */
    private final CountDownLatch releaseWrite = new CountDownLatch(1);

    private static final String VALUE;

    static {
        char[] chars = new char[1000];
        Arrays.fill(chars, 'x');
        VALUE = new String(chars);
    }

    @Before
    public void setup() throws Exception {
        baseDir = folder.newFolder().toPath();
        executor = Executors.newCachedThreadPool();
    }

    @After
    public void cleanup() {
        SystemInstrumentation.clear();
        releaseWrite.countDown();
        executor.shutdownNow();
    }

    private static ServerConfiguration configuration() {
        ServerConfiguration configuration = new ServerConfiguration();
        configuration.set(ServerConfiguration.PROPERTY_MAX_LOGICAL_PAGE_SIZE, 10 * 1024);
        configuration.set(ServerConfiguration.PROPERTY_MAX_DATA_MEMORY, 3 * 10 * 1024);
        return configuration;
    }

    private DBManager startManager() throws Exception {
        dataStorageManager = new FailureInjectingDataStorageManager(baseDir.resolve("data"));
        DBManager manager = new DBManager("localhost",
                new FileMetadataStorageManager(baseDir.resolve("metadata")),
                dataStorageManager,
                new FileCommitLogManager(baseDir.resolve("logs")),
                baseDir.resolve("tmp"), null, configuration(), null);
        manager.start();
        return manager;
    }

    private static void createTableSpace(DBManager manager, String tableSpace) throws Exception {
        manager.executeStatement(new CreateTableSpaceStatement(tableSpace, Collections.singleton("localhost"), "localhost", 1, 0, 0),
                StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
        assertTrue(manager.waitForTablespace(tableSpace, 10000));
        execute(manager, "CREATE TABLE " + tableSpace + ".t (k int primary key, v string)", Collections.emptyList());
    }

    private static void insert(DBManager manager, String tableSpace, int from, int to) throws Exception {
        for (int k = from; k <= to; k++) {
            executeUpdate(manager, "INSERT INTO " + tableSpace + ".t (k,v) values(?,?)", Arrays.asList(k, VALUE));
        }
    }

    private static Map<Integer, String> rows(DBManager manager, String tableSpace) throws Exception {
        try (DataScanner scan = scan(manager, "SELECT k, v FROM " + tableSpace + ".t", Collections.emptyList())) {
            Map<Integer, String> result = new TreeMap<>();
            for (DataAccessor row : scan.consume()) {
                result.put((Integer) row.get("k"), row.get("v").toString());
            }
            return result;
        }
    }

    private static Map<Integer, String> expectedRows(int from, int to, List<Integer> updated) {
        Map<Integer, String> result = new TreeMap<>();
        for (int k = from; k <= to; k++) {
            result.put(k, updated.contains(k) ? "updated" + k : VALUE);
        }
        return result;
    }

    /**
     * The page whose write is blocked, and its keys.
     */
    private static final class BlockedWrite {

        final CountDownLatch entered = new CountDownLatch(1);
        volatile long pageId;
        final List<Integer> keys = Collections.synchronizedList(new ArrayList<>());
    }

    /**
     * Blocks the first page write of the given tablespace until {@link #releaseWrite} is released, then
     * lets it go on or, if {@code fail} is true, makes it fail.
     */
    private BlockedWrite blockFirstWriteOf(String tableSpaceUuid, boolean fail) {
        BlockedWrite blocked = new BlockedWrite();
        AtomicBoolean armed = new AtomicBoolean(true);
        dataStorageManager.writePageHook = (tableSpace, pageId, records) -> {
            if (!tableSpace.equals(tableSpaceUuid) || !armed.compareAndSet(true, false)) {
                return;
            }
            blocked.pageId = pageId;
            for (Record record : records) {
                blocked.keys.add(record.key.to_int());
            }
            blocked.entered.countDown();
            try {
                releaseWrite.await();
            } catch (InterruptedException err) {
                Thread.currentThread().interrupt();
            }
            if (fail) {
                throw new DataStorageManagerException("simulated failure writing page " + pageId);
            }
        };
        return blocked;
    }

    /**
     * Fills the memory with the pages of the owner, then inserts in another tablespace on another
     * thread until a page of the owner is unloaded, and its write blocked.
     */
    private Future<?> unloadAPageOfTheOwner(DBManager manager, BlockedWrite blocked) throws Exception {
        Future<?> inserts = executor.submit(() -> {
            insert(manager, "other", 1, 60);
            return null;
        });
        assertTrue("no page of the owner has been unloaded", blocked.entered.await(20, TimeUnit.SECONDS));
        assertFalse(blocked.keys.isEmpty());
        return inserts;
    }

    @Test
    public void statementIsNotBlockedByTheWriteOfAPageBeingUnloaded() throws Exception {
        List<Integer> updated;
        DBManager manager = startManager();
        try {
            createTableSpace(manager, "owner");
            createTableSpace(manager, "other");
            pauseActivator(manager);
            insert(manager, "owner", 1, 40);
            TableSpaceManager owner = manager.getTableSpaceManager("owner");

            BlockedWrite blocked = blockFirstWriteOf(owner.getTableSpaceUUID(), false);
            Future<?> inserts = unloadAPageOfTheOwner(manager, blocked);
            updated = new ArrayList<>(blocked.keys);

            // the records of the page being written can be changed while the write is blocked
            Future<?> updates = executor.submit(() -> {
                for (int k : updated) {
                    executeUpdate(manager, "UPDATE owner.t SET v=? WHERE k=?", Arrays.asList("updated" + k, k));
                }
                executeUpdate(manager, "DELETE FROM owner.t WHERE k=?", Arrays.asList(updated.get(0)));
                return null;
            });
            try {
                updates.get(20, TimeUnit.SECONDS);
            } catch (TimeoutException blockedStatement) {
                fail("a statement on a page being unloaded must not wait for its write");
            }
            assertFalse("the write must still be blocked", inserts.isDone());

            releaseWrite.countDown();
            inserts.get(20, TimeUnit.SECONDS);
            assertFalse(owner.isFailed());

            Map<Integer, String> expected = expectedRows(1, 40, updated);
            expected.remove(updated.get(0));
            assertEquals(expected, rows(manager, "owner"));
            manager.checkpoint();
            assertEquals(expected, rows(manager, "owner"));
        } finally {
            // a write still blocked would keep the close waiting forever
            releaseWrite.countDown();
            manager.close();
        }
        try (DBManager reopened = startManager()) {
            assertTrue(reopened.waitForTablespace("owner", 10000));
            Map<Integer, String> expected = expectedRows(1, 40, updated);
            expected.remove(updated.get(0));
            assertEquals(expected, rows(reopened, "owner"));
            assertEquals(expectedRows(1, 60, Collections.emptyList()), rows(reopened, "other"));
        }
    }

    /**
     * A checkpoint of the owner started while an unloaded page is being written waits for the write,
     * and then finds the page among the active pages.
     */
    @Test
    public void checkpointWaitsForThePageBeingUnloaded() throws Exception {
        DBManager manager = startManager();
        try {
            createTableSpace(manager, "owner");
            createTableSpace(manager, "other");
            pauseActivator(manager);
            insert(manager, "owner", 1, 40);
            TableSpaceManager owner = manager.getTableSpaceManager("owner");

            BlockedWrite blocked = blockFirstWriteOf(owner.getTableSpaceUUID(), false);
            Future<?> inserts = unloadAPageOfTheOwner(manager, blocked);

            CompletableFuture<?> checkpoint = CompletableFuture.runAsync(() -> owner.checkpoint(false, false, false), executor);
            try {
                checkpoint.get(500, TimeUnit.MILLISECONDS);
                fail("the checkpoint must wait for the write of the page being unloaded");
            } catch (TimeoutException expected) {
            }

            releaseWrite.countDown();
            inserts.get(20, TimeUnit.SECONDS);
            checkpoint.get(20, TimeUnit.SECONDS);
            assertFalse(owner.isFailed());
            assertEquals(expectedRows(1, 40, Collections.emptyList()), rows(manager, "owner"));
        } finally {
            // a write still blocked would keep the close waiting forever
            releaseWrite.countDown();
            manager.close();
        }
        // the checkpoint must reference the page written by the unload: the log before it is gone
        try (DBManager reopened = startManager()) {
            assertTrue(reopened.waitForTablespace("owner", 10000));
            assertEquals(expectedRows(1, 40, Collections.emptyList()), rows(reopened, "owner"));
        }
    }

    /**
     * A checkpoint of the owner waiting for the write of an unloaded page that fails must be refused:
     * the page, never written, must not be referenced by a checkpoint.
     */
    @Test
    public void checkpointWaitingForAFailedUnloadIsRefused() throws Exception {
        DBManager manager = startManager();
        try {
            createTableSpace(manager, "owner");
            createTableSpace(manager, "other");
            pauseActivator(manager);
            insert(manager, "owner", 1, 40);
            TableSpaceManager owner = manager.getTableSpaceManager("owner");
            LogSequenceNumber before = dataStorageManager.getLastcheckpointSequenceNumber(owner.getTableSpaceUUID());

            BlockedWrite blocked = blockFirstWriteOf(owner.getTableSpaceUUID(), true);
            Future<?> inserts = unloadAPageOfTheOwner(manager, blocked);

            CompletableFuture<?> checkpoint = CompletableFuture.runAsync(() -> owner.checkpoint(false, false, false), executor);
            try {
                checkpoint.get(500, TimeUnit.MILLISECONDS);
                fail("the checkpoint must wait for the write of the page being unloaded");
            } catch (TimeoutException expected) {
            }

            releaseWrite.countDown();
            // the failure belongs to the owner, not to the statement that caused the unload
            inserts.get(20, TimeUnit.SECONDS);
            try {
                checkpoint.get(20, TimeUnit.SECONDS);
                fail("the checkpoint must be refused");
            } catch (ExecutionException expected) {
                assertTrue(expected.getCause() + "", expected.getCause() instanceof DataStorageManagerException);
            }
            assertTrue(owner.isFailed());
            assertEquals(before, dataStorageManager.getLastcheckpointSequenceNumber(owner.getTableSpaceUUID()));
            assertEquals("the rows of the page not written must still be readable",
                    expectedRows(1, 40, Collections.emptyList()), rows(manager, "owner"));

            manager.setActivatorPauseStatus(false);
            long deadline = System.currentTimeMillis() + 20_000;
            while (manager.getTableSpaceManager("owner") == owner || manager.getTableSpaceManager("owner") == null
                    || !manager.getTableSpaceManager("owner").isLeader()) {
                assertTrue("the failed tablespace must be restarted", System.currentTimeMillis() < deadline);
                Thread.sleep(50);
            }
            assertNotEquals(owner, manager.getTableSpaceManager("owner"));
            assertEquals(expectedRows(1, 40, Collections.emptyList()), rows(manager, "owner"));
            manager.checkpoint();
        } finally {
            // a write still blocked would keep the close waiting forever
            releaseWrite.countDown();
            manager.close();
        }
        try (DBManager reopened = startManager()) {
            assertTrue(reopened.waitForTablespace("owner", 10000));
            assertEquals(expectedRows(1, 40, Collections.emptyList()), rows(reopened, "owner"));
        }
    }

    /**
     * DROP TABLE while a page of the table is being written by an unload, on the thread of another
     * tablespace: the drop waits for the write before removing the files of the table, and the owner
     * does not fail.
     */
    @Test
    public void dropTableWaitsForThePageBeingUnloaded() throws Exception {
        DBManager manager = startManager();
        try {
            createTableSpace(manager, "owner");
            createTableSpace(manager, "other");
            execute(manager, "CREATE TABLE owner.t2 (k int primary key, v string)", Collections.emptyList());
            pauseActivator(manager);
            insert(manager, "owner", 1, 40);
            TableSpaceManager owner = manager.getTableSpaceManager("owner");

            BlockedWrite blocked = blockFirstWriteOf(owner.getTableSpaceUUID(), false);
            Future<?> inserts = unloadAPageOfTheOwner(manager, blocked);

            Future<?> drop = executor.submit(() -> execute(manager, "DROP TABLE owner.t", Collections.emptyList()));
            try {
                drop.get(500, TimeUnit.MILLISECONDS);
                fail("DROP TABLE must wait for the write of the page being unloaded");
            } catch (TimeoutException expected) {
            }

            releaseWrite.countDown();
            inserts.get(20, TimeUnit.SECONDS);
            drop.get(20, TimeUnit.SECONDS);
            assertFalse("the owner must not fail", owner.isFailed());

            executeUpdate(manager, "INSERT INTO owner.t2 (k,v) values(?,?)", Arrays.asList(1, "a"));
            manager.checkpoint();
            assertFalse(owner.isFailed());
        } finally {
            // a write still blocked would keep the close waiting forever
            releaseWrite.countDown();
            manager.close();
        }
        try (DBManager reopened = startManager()) {
            assertTrue(reopened.waitForTablespace("owner", 10000));
            assertEquals(expectedRows(1, 60, Collections.emptyList()), rows(reopened, "other"));
            assertEquals(1, scan(reopened, "SELECT * FROM owner.t2", Collections.emptyList()).consume().size());
        }
    }

    /**
     * TRUNCATE TABLE while a page of the table is being unloaded, on the thread of another
     * tablespace, which holds the checkpoint read lock of the table and has not registered the page
     * as an active page yet: the TRUNCATE waits for the unload, instead of clearing the page set
     * under it, which would keep the page as a stale active page referenced by the next checkpoint.
     * The table stays live afterwards, its pages written again by later unloads and checkpoints.
     */
    @Test
    public void truncateWaitsForThePageBeingUnloaded() throws Exception {
        DBManager manager = startManager();
        try {
            createTableSpace(manager, "owner");
            createTableSpace(manager, "other");
            pauseActivator(manager);
            insert(manager, "owner", 1, 40);
            TableSpaceManager owner = manager.getTableSpaceManager("owner");
            String tableUuid = owner.getTableManager("t").getTable().uuid;

            CountDownLatch unloading = new CountDownLatch(1);
            AtomicBoolean armed = new AtomicBoolean(true);
            SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener("unloadPageCheckpointLocked") {
                @Override
                public void acceptSingle(Object... args) throws Exception {
                    if ("owner".equals(args[0]) && armed.compareAndSet(true, false)) {
                        unloading.countDown();
                        releaseWrite.await();
                    }
                }
            });
            Future<?> inserts = executor.submit(() -> {
                insert(manager, "other", 1, 60);
                return null;
            });
            assertTrue("no page of the owner has been unloaded", unloading.await(20, TimeUnit.SECONDS));

            Future<?> truncate = executor.submit(() -> execute(manager, "TRUNCATE TABLE owner.t", Collections.emptyList()));
            try {
                truncate.get(500, TimeUnit.MILLISECONDS);
                fail("TRUNCATE TABLE must wait for the page being unloaded");
            } catch (TimeoutException expected) {
            }

            releaseWrite.countDown();
            inserts.get(20, TimeUnit.SECONDS);
            truncate.get(20, TimeUnit.SECONDS);
            assertFalse("the owner must not fail", owner.isFailed());
            assertEquals(Collections.emptyMap(), rows(manager, "owner"));
            manager.checkpoint();
            assertEquals("no page of the truncated table may be referenced by a checkpoint", Collections.emptyMap(),
                    dataStorageManager.getLatestTableStatus(owner.getTableSpaceUUID(), tableUuid).activePages);

            // the table is still live: its pages are written by unloads and checkpoints
            insert(manager, "owner", 101, 140);
            insert(manager, "other", 61, 120);
            manager.checkpoint();
            assertFalse(owner.isFailed());
            assertEquals(expectedRows(101, 140, Collections.emptyList()), rows(manager, "owner"));
        } finally {
            // an unload still blocked would keep the close waiting forever
            releaseWrite.countDown();
            manager.close();
        }
        try (DBManager reopened = startManager()) {
            assertTrue(reopened.waitForTablespace("owner", 10000));
            assertEquals(expectedRows(101, 140, Collections.emptyList()), rows(reopened, "owner"));
            assertEquals(expectedRows(1, 120, Collections.emptyList()), rows(reopened, "other"));
        }
    }

    /**
     * A tablespace restarted while a page of one of its tables is being written by an unload: the
     * restart waits for the write, which would otherwise overwrite a page of the new table manager,
     * allocating page ids again from the last checkpoint.
     */
    @Test
    public void restartWaitsForThePageBeingUnloaded() throws Exception {
        List<Integer> updated;
        boolean restartedBeforeTheWrite;
        DBManager manager = startManager();
        try {
            createTableSpace(manager, "owner");
            createTableSpace(manager, "other");
            pauseActivator(manager);
            insert(manager, "owner", 1, 40);
            TableSpaceManager owner = manager.getTableSpaceManager("owner");

            BlockedWrite blocked = blockFirstWriteOf(owner.getTableSpaceUUID(), false);
            Future<?> inserts = unloadAPageOfTheOwner(manager, blocked);
            // the page being written keeps the old values: once restarted, the page with its id holds
            // the new ones
            updated = new ArrayList<>(blocked.keys);
            for (int k : updated) {
                executeUpdate(manager, "UPDATE owner.t SET v=? WHERE k=?", Arrays.asList("updated" + k, k));
            }

            owner.setFailed("restart requested by the test", null);
            manager.setActivatorPauseStatus(false);
            TableSpaceManager restarted = waitForRestart(manager, owner, 2_000);
            restartedBeforeTheWrite = restarted != null;
            if (restartedBeforeTheWrite) {
                // the new table manager writes its pages, the old write then overwrites one of them;
                // only the owner: the other tablespace is held by the statement doing the unload
                restarted.checkpoint(false, false, false);
            }

            releaseWrite.countDown();
            inserts.get(20, TimeUnit.SECONDS);
            restarted = waitForRestart(manager, owner, 20_000);
            assertNotNull("the failed tablespace must be restarted", restarted);
            assertEquals(expectedRows(1, 40, updated), rows(manager, "owner"));
            manager.checkpoint();
        } finally {
            // a write still blocked would keep the close waiting forever
            releaseWrite.countDown();
            manager.close();
        }
        try (DBManager reopened = startManager()) {
            assertTrue(reopened.waitForTablespace("owner", 10000));
            assertEquals(expectedRows(1, 40, updated), rows(reopened, "owner"));
        }
        assertFalse("the restart must wait for the write of the old table manager", restartedBeforeTheWrite);
    }

    private static TableSpaceManager waitForRestart(DBManager manager, TableSpaceManager failed, long timeout) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeout;
        while (System.currentTimeMillis() < deadline) {
            TableSpaceManager current = manager.getTableSpaceManager("owner");
            if (current != null && current != failed && current.isLeader()) {
                return current;
            }
            Thread.sleep(50);
        }
        return null;
    }

    /**
     * A thread interrupted while it writes a page being unloaded, a page of another tablespace for
     * instance, does not fail the owner of the page: the write is attempted again, and the interrupt
     * status of the thread is restored.
     */
    @Test
    public void interruptedUnloadWriteIsRetried() throws Exception {
        DBManager manager = startManager();
        try {
            createTableSpace(manager, "owner");
            pauseActivator(manager);
            insert(manager, "owner", 1, 40);
            TableSpaceManager owner = manager.getTableSpaceManager("owner");
            TableManager table = (TableManager) owner.getTableManager("t");
            // the oldest new page: the newest one is the page receiving the inserts, never unloaded
            List<DataPage> newPages = new ArrayList<>();
            for (DataPage page : table.getLoadedPages()) {
                if (!page.immutable) {
                    newPages.add(page);
                }
            }
            assertTrue("two new pages in memory are needed, found " + newPages.size(), newPages.size() >= 2);
            DataPage page = newPages.stream().min((a, b) -> Long.compare(a.pageId, b.pageId)).get();

            AtomicInteger writes = new AtomicInteger();
            dataStorageManager.writePageHook = (tableSpace, pageId, records) -> {
                if (pageId == page.pageId && writes.incrementAndGet() == 1) {
                    // the file channel of the write is closed by the interrupt
                    Thread.currentThread().interrupt();
                }
            };
            // what the page replacement policy does when it chooses the page
            manager.getMemoryManager().getDataPageReplacementPolicy().remove(page);
            table.unload(page.pageId);

            assertTrue("the interrupt status must be restored", Thread.interrupted());
            assertEquals("the write must be attempted again", 2, writes.get());
            assertFalse("the owner must not fail", owner.isFailed());
            assertFalse(table.getLoadedPages().contains(page));
            assertEquals(expectedRows(1, 40, Collections.emptyList()), rows(manager, "owner"));
            manager.checkpoint();
        } finally {
            Thread.interrupted();
            manager.close();
        }
        try (DBManager reopened = startManager()) {
            assertTrue(reopened.waitForTablespace("owner", 10000));
            assertEquals(expectedRows(1, 40, Collections.emptyList()), rows(reopened, "owner"));
        }
    }

    /**
     * A tablespace closed while a caller still holds a reference to its manager, a dump or a restore
     * waiting for the tablespace lock while the activator stops it for instance: a checkpoint must be
     * refused. Its tables, closed, cannot checkpoint; recording the log position of the tablespace
     * anyway would skip, at the next boot, the entries written after the last checkpoint of each
     * table.
     */
    @Test
    public void checkpointOfAClosedTableSpaceIsRefused() throws Exception {
        DBManager manager = startManager();
        try {
            createTableSpace(manager, "owner");
            pauseActivator(manager);
            TableSpaceManager owner = manager.getTableSpaceManager("owner");
            insert(manager, "owner", 1, 1);
            owner.checkpoint(false, false, false);
            insert(manager, "owner", 2, 2);
            LogSequenceNumber before = dataStorageManager.getLastcheckpointSequenceNumber(owner.getTableSpaceUUID());

            owner.close();
            try {
                owner.checkpoint(false, false, false);
                fail("the checkpoint of a closed tablespace must be refused");
            } catch (DataStorageManagerException expected) {
            }
            assertEquals(before, dataStorageManager.getLastcheckpointSequenceNumber(owner.getTableSpaceUUID()));

            // the closed table refuses too, instead of reporting that there is nothing to do
            try {
                owner.getTableManager("t").checkpoint(false);
                fail("the checkpoint of a closed table must be refused");
            } catch (DataStorageManagerException expected) {
            }
        } finally {
            manager.close();
        }
        try (DBManager reopened = startManager()) {
            assertTrue(reopened.waitForTablespace("owner", 10000));
            assertEquals(expectedRows(1, 2, Collections.emptyList()), rows(reopened, "owner"));
        }
    }
}
