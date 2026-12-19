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
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import herddb.log.CommitLog;
import herddb.log.CommitLogManager;
import herddb.log.CommitLogResult;
import herddb.log.LogEntry;
import herddb.log.LogEntryType;
import herddb.log.LogNotAvailableException;
import herddb.log.LogSequenceNumber;
import herddb.mem.MemoryCommitLogManager;
import herddb.mem.MemoryDataStorageManager;
import herddb.mem.MemoryMetadataStorageManager;
import herddb.model.DataScanner;
import herddb.model.StatementEvaluationContext;
import herddb.model.StatementExecutionException;
import herddb.model.TransactionContext;
import herddb.model.commands.CreateTableSpaceStatement;
import herddb.utils.DataAccessor;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.BiConsumer;
import java.util.stream.Collectors;
import org.junit.Test;

/**
 * A new page unloaded while a TRUNCATE is being applied is neither written nor dropped from memory:
 * should the TRUNCATE fail, at the write to the log, the records of the page must stay readable.
 */
public class TruncateLogFailureTest {

    /**
     * Unloads, as the page replacement policy would, every new page of the table while the TRUNCATE
     * is writing to the log, and then fails the write when asked to, without failing the log (as an
     * interrupted wait for a synchronous write does).
     */
    private static final class UnloadingCommitLogManager extends CommitLogManager {

        private final MemoryCommitLogManager delegate = new MemoryCommitLogManager();
        private volatile DBManager manager;
        private volatile boolean armed;
        private volatile boolean failTruncate;
        private final List<Long> unloadedPages = Collections.synchronizedList(new ArrayList<>());

        @Override
        public CommitLog createCommitLog(String tableSpaceUUID, String tableSpaceName, String localNodeId) throws LogNotAvailableException {
            CommitLog log = delegate.createCommitLog(tableSpaceUUID, tableSpaceName, localNodeId);
            return new CommitLog() {
                @Override
                public CommitLogResult log(LogEntry entry, boolean synch) throws LogNotAvailableException {
                    if (armed && entry.type == LogEntryType.TRUNCATE_TABLE) {
                        armed = false;
                        TableManager table = (TableManager) manager.getTableSpaceManager("ts").getTableManager("t");
                        for (DataPage page : new ArrayList<>(table.getLoadedPages())) {
                            if (!page.immutable && !page.isEmpty()) {
                                // chosen as victim: the policy forgets the page before unloading it
                                manager.getMemoryManager().getDataPageReplacementPolicy().remove(page);
                                table.unload(page.pageId);
                                unloadedPages.add(page.pageId);
                            }
                        }
                        if (failTruncate) {
                            throw new LogNotAvailableException(new InterruptedException("simulated interrupted wait"));
                        }
                    }
                    return log.log(entry, synch);
                }

                @Override
                public void recovery(LogSequenceNumber snapshotSequenceNumber, BiConsumer<LogSequenceNumber, LogEntry> consumer,
                                     boolean fencing) throws LogNotAvailableException {
                    log.recovery(snapshotSequenceNumber, consumer, fencing);
                }

                @Override
                public LogSequenceNumber getLastSequenceNumber() {
                    return log.getLastSequenceNumber();
                }

                @Override
                public void startWriting(int expectedReplicaCount) throws LogNotAvailableException {
                    log.startWriting(expectedReplicaCount);
                }

                @Override
                public void clear() throws LogNotAvailableException {
                    log.clear();
                }

                @Override
                public void close() throws LogNotAvailableException {
                    log.close();
                }

                @Override
                public boolean isFailed() {
                    return log.isFailed();
                }

                @Override
                public boolean isClosed() {
                    return log.isClosed();
                }

                @Override
                public void dropOldLedgers(LogSequenceNumber lastCheckPointSequenceNumber) throws LogNotAvailableException {
                    log.dropOldLedgers(lastCheckPointSequenceNumber);
                }
            };
        }
    }

    private static DBManager start(UnloadingCommitLogManager logManager) throws Exception {
        return start(logManager, 0);
    }

    private static DBManager start(UnloadingCommitLogManager logManager, long maxLogicalPageSize) throws Exception {
        DBManager manager = new DBManager("localhost", new MemoryMetadataStorageManager(), new MemoryDataStorageManager(),
                logManager, null, null);
        logManager.manager = manager;
        if (maxLogicalPageSize > 0) {
            manager.setMaxLogicalPageSize(maxLogicalPageSize);
        }
        manager.start();
        manager.executeStatement(new CreateTableSpaceStatement("ts", Collections.singleton("localhost"), "localhost", 1, 0, 0),
                StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
        assertTrue(manager.waitForTablespace("ts", 10000));
        execute(manager, "CREATE TABLE ts.t (k int primary key, v string)", Collections.emptyList());
        return manager;
    }

    private static void insert(DBManager manager, int from, int to) throws Exception {
        for (int i = from; i <= to; i++) {
            executeUpdate(manager, "INSERT INTO ts.t (k,v) values(?,?)", Arrays.asList(i, "v" + i));
        }
    }

    /**
     * Inserts records of about 300 bytes, so that a few of them fill a small page.
     */
    private static void insertLarge(DBManager manager, int from, int to) throws Exception {
        for (int i = from; i <= to; i++) {
            executeUpdate(manager, "INSERT INTO ts.t (k,v) values(?,?)", Arrays.asList(i, String.format("%0300d", i)));
        }
    }

    private static Set<Integer> keys(DBManager manager) throws Exception {
        try (DataScanner scan = scan(manager, "SELECT k FROM ts.t", Collections.emptyList())) {
            Set<Integer> keys = new TreeSet<>();
            for (DataAccessor row : scan.consume()) {
                keys.add((Integer) row.get("k"));
            }
            return keys;
        }
    }

    private static Set<Integer> range(int from, int to) {
        Set<Integer> keys = new TreeSet<>();
        for (int i = from; i <= to; i++) {
            keys.add(i);
        }
        return keys;
    }

    private static Set<Long> loadedPageIds(DBManager manager) {
        TableManager table = (TableManager) manager.getTableSpaceManager("ts").getTableManager("t");
        return table.getLoadedPages().stream().map(p -> p.pageId).collect(Collectors.toSet());
    }

    @Test
    public void failedTruncateKeepsTheRecordsOfAPageUnloadedMeanwhile() throws Exception {
        UnloadingCommitLogManager logManager = new UnloadingCommitLogManager();
        try (DBManager manager = start(logManager)) {
            insert(manager, 1, 10);

            logManager.failTruncate = true;
            logManager.armed = true;
            try {
                execute(manager, "TRUNCATE TABLE ts.t", Collections.emptyList());
                fail("the TRUNCATE must fail");
            } catch (StatementExecutionException expected) {
            }
            assertFalse("no page has been unloaded", logManager.unloadedPages.isEmpty());
            assertTrue("a page unloaded during the TRUNCATE must stay in memory",
                    loadedPageIds(manager).containsAll(logManager.unloadedPages));
            assertFalse(manager.getTableSpaceManager("ts").isFailed());
            assertEquals(range(1, 10), keys(manager));

            // the table is still fully working
            insert(manager, 11, 20);
            executeUpdate(manager, "UPDATE ts.t set v='x' WHERE k=1", Collections.emptyList());
            manager.checkpoint();
            assertFalse(manager.getTableSpaceManager("ts").isFailed());
            assertEquals(range(1, 20), keys(manager));

            // a TRUNCATE succeeding later drops the page kept in memory
            execute(manager, "TRUNCATE TABLE ts.t", Collections.emptyList());
            assertEquals(Collections.emptySet(), keys(manager));
            for (Long pageId : logManager.unloadedPages) {
                assertFalse("page " + pageId + " is still in memory", loadedPageIds(manager).contains(pageId));
            }
            insert(manager, 21, 30);
            manager.checkpoint();
            assertEquals(range(21, 30), keys(manager));
        }
    }

    /**
     * Every page of the table in memory but the one being filled, which is never known to the page
     * replacement policy, must be known to it: a page it does not know is never unloaded, and its
     * memory is not accounted.
     */
    private static void assertEveryPageKnownToThePolicy(DBManager manager, String when) {
        PageReplacementPolicy policy = manager.getMemoryManager().getDataPageReplacementPolicy();
        assertEquals("pages in memory " + when + ": " + loadedPageIds(manager)
                        + ", every one but the page being filled must be known to the page replacement policy",
                loadedPageIds(manager).size() - 1, policy.size());
    }

    @Test
    public void failedTruncateGivesBackToThePolicyThePagesUnloadedMeanwhile() throws Exception {
        UnloadingCommitLogManager logManager = new UnloadingCommitLogManager();
        try (DBManager manager = start(logManager, 4096)) {
            insertLarge(manager, 1, 10);
            manager.checkpoint();
            insertLarge(manager, 11, 60);
            assertEveryPageKnownToThePolicy(manager, "before the TRUNCATE");

            logManager.failTruncate = true;
            logManager.armed = true;
            try {
                execute(manager, "TRUNCATE TABLE ts.t", Collections.emptyList());
                fail("the TRUNCATE must fail");
            } catch (StatementExecutionException expected) {
            }
            assertFalse(manager.getTableSpaceManager("ts").isFailed());
            assertTrue("more than the page being filled must have been unloaded: " + logManager.unloadedPages,
                    logManager.unloadedPages.size() > 1);
            assertTrue("a page unloaded during the TRUNCATE must stay in memory",
                    loadedPageIds(manager).containsAll(logManager.unloadedPages));
            assertEveryPageKnownToThePolicy(manager, "after the failed TRUNCATE");
            assertEquals(range(1, 60), keys(manager));

            // a checkpoint replaces each page it writes with an immutable copy, still known to the policy
            manager.checkpoint();
            assertEveryPageKnownToThePolicy(manager, "after a checkpoint");
            insertLarge(manager, 61, 65);
            manager.checkpoint();
            assertEveryPageKnownToThePolicy(manager, "after a second checkpoint");
            assertFalse(manager.getTableSpaceManager("ts").isFailed());
            assertEquals(range(1, 65), keys(manager));

            execute(manager, "TRUNCATE TABLE ts.t", Collections.emptyList());
            assertEquals(Collections.emptySet(), keys(manager));
        }
    }

    @Test
    public void truncateDropsAPageUnloadedMeanwhile() throws Exception {
        UnloadingCommitLogManager logManager = new UnloadingCommitLogManager();
        try (DBManager manager = start(logManager)) {
            insert(manager, 1, 10);

            logManager.armed = true;
            execute(manager, "TRUNCATE TABLE ts.t", Collections.emptyList());
            assertFalse("no page has been unloaded", logManager.unloadedPages.isEmpty());
            assertFalse(manager.getTableSpaceManager("ts").isFailed());
            assertEquals(Collections.emptySet(), keys(manager));
            for (Long pageId : logManager.unloadedPages) {
                assertFalse("page " + pageId + " is still in memory", loadedPageIds(manager).contains(pageId));
            }

            insert(manager, 11, 20);
            manager.checkpoint();
            assertFalse(manager.getTableSpaceManager("ts").isFailed());
            assertEquals(range(11, 20), keys(manager));
        }
    }
}
