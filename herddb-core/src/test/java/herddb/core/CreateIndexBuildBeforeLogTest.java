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
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import herddb.codec.RecordSerializer;
import herddb.file.FileCommitLogManager;
import herddb.file.FileDataStorageManager;
import herddb.file.FileMetadataStorageManager;
import herddb.index.SecondaryIndexRangeScan;
import herddb.index.brin.BRINIndexManager;
import herddb.log.CommitLog;
import herddb.log.CommitLogManager;
import herddb.log.CommitLogResult;
import herddb.log.LogEntry;
import herddb.log.LogEntryType;
import herddb.log.LogNotAvailableException;
import herddb.log.LogSequenceNumber;
import herddb.model.ColumnTypes;
import herddb.model.Index;
import herddb.model.Record;
import herddb.model.StatementEvaluationContext;
import herddb.model.StatementExecutionException;
import herddb.model.Table;
import herddb.model.TableContext;
import herddb.model.TransactionContext;
import herddb.model.UniqueIndexContraintViolationException;
import herddb.model.commands.CreateIndexStatement;
import herddb.model.commands.CreateTableSpaceStatement;
import herddb.server.ServerConfiguration;
import herddb.sql.SQLRecordKeyFunction;
import herddb.utils.Bytes;
import herddb.utils.DataAccessor;
import herddb.utils.SystemInstrumentation;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * CREATE INDEX builds the index on the leader before writing its entry to the log, scanning the
 * table once, and refuses a UNIQUE index over duplicate values found by that same build, leaving
 * nothing behind. The apply installs the index built there; the replay of the log and followers
 * keep building it from the same records, to the same content.
 */
public class CreateIndexBuildBeforeLogTest {

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private Path metadataPath;
    private Path dataPath;
    private Path logsPath;
    private Path tmpPath;
    private ServerConfiguration configuration = new ServerConfiguration();
    private final AtomicInteger scansOfT = new AtomicInteger();

    @After
    public void clearInstrumentation() {
        SystemInstrumentation.clear();
    }

    private void countScansOfT() {
        SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener("scanForIndexRebuild") {
            @Override
            public void acceptSingle(Object... args) {
                if ("t".equals(args[1])) {
                    scansOfT.incrementAndGet();
                }
            }
        });
    }

    /**
     * Makes the write of CREATE_INDEX entries fail, synchronously or asynchronously, without writing
     * them, when set.
     */
    private volatile Boolean failCreateIndexAsync;

    private final class FailingCommitLogManager extends CommitLogManager {

        private final CommitLogManager delegate;

        FailingCommitLogManager(CommitLogManager delegate) {
            this.delegate = delegate;
        }

        @Override
        public void start() throws LogNotAvailableException {
            delegate.start();
        }

        @Override
        public void close() {
            delegate.close();
        }

        @Override
        public CommitLog createCommitLog(String tableSpaceUUID, String tablespaceName, String localNodeId) throws LogNotAvailableException {
            CommitLog log = delegate.createCommitLog(tableSpaceUUID, tablespaceName, localNodeId);
            return new CommitLog() {
                @Override
                public CommitLogResult log(LogEntry entry, boolean synch) throws LogNotAvailableException {
                    Boolean async = failCreateIndexAsync;
                    if (async != null && entry.type == LogEntryType.CREATE_INDEX) {
                        LogNotAvailableException error = new LogNotAvailableException(new Exception("simulated failure of the log"));
                        if (!async) {
                            throw error;
                        }
                        CompletableFuture<LogSequenceNumber> failed = new CompletableFuture<>();
                        failed.completeExceptionally(error);
                        return new CommitLogResult(failed, false, true);
                    }
                    return log.log(entry, synch);
                }

                @Override
                public void recovery(LogSequenceNumber snapshotSequenceNumber, BiConsumer<LogSequenceNumber, LogEntry> consumer, boolean fencing) throws LogNotAvailableException {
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

    private DBManager startManager() throws Exception {
        DBManager manager = new DBManager("localhost",
                new FileMetadataStorageManager(metadataPath),
                new FileDataStorageManager(dataPath),
                new FailingCommitLogManager(new FileCommitLogManager(logsPath)),
                tmpPath, null, configuration, null);
        manager.start();
        return manager;
    }

    private DBManager startNewTableSpace(int records) throws Exception {
        metadataPath = folder.newFolder().toPath();
        dataPath = folder.newFolder().toPath();
        logsPath = folder.newFolder().toPath();
        tmpPath = folder.newFolder().toPath();
        DBManager manager = startManager();
        manager.executeStatement(new CreateTableSpaceStatement("tblspace1", Collections.singleton("localhost"), "localhost", 1, 0, 0),
                StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
        assertTrue(manager.waitForTablespace("tblspace1", 10000));
        execute(manager, "CREATE TABLE tblspace1.t (k int primary key, v int, w int)", Collections.emptyList());
        for (int i = 1; i <= records; i++) {
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v,w) values(?,?,?)", java.util.Arrays.asList(i, i, i % 10));
        }
        return manager;
    }

    private static TableSpaceManager awaitRestart(DBManager manager, TableSpaceManager failed) throws Exception {
        herddb.utils.TestUtils.waitForCondition(() -> {
            TableSpaceManager current = manager.getTableSpaceManager("tblspace1");
            return current != null && current != failed && !current.isFailed() && current.isLeader();
        }, herddb.utils.TestUtils.NOOP, 30);
        return manager.getTableSpaceManager("tblspace1");
    }

    private DBManager restart() throws Exception {
        DBManager manager = startManager();
        assertTrue("the tablespace did not boot", manager.waitForTablespace("tblspace1", 20000));
        return manager;
    }

    private static void createUniqueHashIndex(DBManager manager, String name, String column) throws Exception {
        Index index = Index.builder()
                .name(name)
                .uuid(UUID.randomUUID().toString())
                .type(Index.TYPE_HASH)
                .unique(true)
                .table("t")
                .tablespace("tblspace1")
                .column(column, ColumnTypes.INTEGER)
                .build();
        manager.executeStatement(new CreateIndexStatement(index), StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
    }

    private List<Path> indexDirectories() throws IOException {
        try (Stream<Path> files = Files.walk(dataPath)) {
            // the primary key index of a table has a directory of its own
            return files.filter(p -> Files.isDirectory(p) && p.getFileName().toString().endsWith(".index")
                    && !p.getFileName().toString().endsWith("_primary.index")).collect(Collectors.toList());
        }
    }

    private static long filesIn(Path directory) throws IOException {
        try (Stream<Path> files = Files.list(directory)) {
            return files.count();
        }
    }

    /**
     * Checks that an index holds exactly one entry for each record of its table with a non-NULL
     * indexed value, mapping that value to the primary key of the record: every value is found
     * mapped to its record, and the whole index contains exactly the primary keys of those records.
     */
    static void assertIndexMatchesTable(TableSpaceManager tableSpaceManager, String tableName, String indexName) throws Exception {
        AbstractTableManager tableManager = tableSpaceManager.getTableManager(tableName);
        AbstractIndexManager indexManager = tableSpaceManager.getIndexesOnTable(tableName).get(indexName);
        assertNotNull("no index " + indexName + " on " + tableName, indexManager);
        Table table = tableManager.getTable();
        Index index = indexManager.getIndex();
        List<Bytes> expectedKeys = new ArrayList<>();
        List<Bytes[]> entries = new ArrayList<>();
        tableManager.scanForIndexRebuild(record -> {
            DataAccessor values = record.getDataAccessor(table);
            Bytes indexKey = RecordSerializer.serializeIndexKey(values, index, index.columnNames);
            if (indexKey != null) {
                Bytes key = RecordSerializer.serializeIndexKey(values, table, table.primaryKey);
                expectedKeys.add(key);
                entries.add(new Bytes[]{indexKey, key});
            }
        });
        // every value is greater than or equal to the empty one
        SQLRecordKeyFunction smallestValue = new SQLRecordKeyFunction(Collections.emptyList(), Collections.emptyList(), table) {
            @Override
            public byte[] computeNewValue(Record previous, StatementEvaluationContext context, TableContext tableContext) {
                return new byte[0];
            }
        };
        List<Bytes> actualKeys;
        try (Stream<Bytes> scan = indexManager.scanner(new SecondaryIndexRangeScan(indexName, index.columnNames, smallestValue, null),
                StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), null)) {
            actualKeys = scan.collect(Collectors.toList());
        }
        Collections.sort(expectedKeys);
        Collections.sort(actualKeys);
        assertEquals("primary keys in index " + indexName, expectedKeys, actualKeys);
        for (Bytes[] entry : entries) {
            assertTrue("value of " + entry[1] + " missing in " + indexName, indexManager.valueAlreadyMapped(entry[0], null));
            assertFalse("value of " + entry[1] + " mapped to another record in " + indexName, indexManager.valueAlreadyMapped(entry[0], entry[1]));
        }
    }

    @Test
    public void createIndexScansTheTableOnce() throws Exception {
        try (DBManager manager = startNewTableSpace(100)) {
            countScansOfT();
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");

            execute(manager, "CREATE UNIQUE INDEX iu ON tblspace1.t(v)", Collections.emptyList());
            assertEquals("UNIQUE BRIN", 1, scansOfT.getAndSet(0));
            execute(manager, "CREATE INDEX ib ON tblspace1.t(w)", Collections.emptyList());
            assertEquals("BRIN", 1, scansOfT.getAndSet(0));
            execute(manager, "CREATE HASH INDEX ih ON tblspace1.t(w)", Collections.emptyList());
            assertEquals("HASH", 1, scansOfT.getAndSet(0));
            createUniqueHashIndex(manager, "ihu", "v");
            assertEquals("UNIQUE HASH", 1, scansOfT.getAndSet(0));
            long tx = beginTransaction(manager, "tblspace1");
            execute(manager, "CREATE UNIQUE INDEX iut ON tblspace1.t(v,w)", Collections.emptyList(), new TransactionContext(tx));
            assertEquals("UNIQUE BRIN in a transaction", 1, scansOfT.getAndSet(0));
            commitTransaction(manager, "tblspace1", tx);
            for (String index : new String[]{"iu", "ib", "ih", "ihu", "iut"}) {
                assertIndexMatchesTable(tableSpaceManager, "t", index);
            }
            manager.checkpoint();
        }
        // a table booted from a checkpoint
        try (DBManager manager = restart()) {
            scansOfT.set(0);
            execute(manager, "CREATE UNIQUE INDEX iu2 ON tblspace1.t(v)", Collections.emptyList());
            assertEquals("UNIQUE BRIN on a table booted from a checkpoint", 1, scansOfT.getAndSet(0));
            execute(manager, "CREATE HASH INDEX ih2 ON tblspace1.t(w)", Collections.emptyList());
            assertEquals("HASH on a table booted from a checkpoint", 1, scansOfT.getAndSet(0));
            assertIndexMatchesTable(manager.getTableSpaceManager("tblspace1"), "t", "iu2");
            assertIndexMatchesTable(manager.getTableSpaceManager("tblspace1"), "t", "ih2");
        }
    }

    /**
     * A refused UNIQUE index leaves no entry in the log, no index registered and no file in the data
     * storage, also when its build has already written pages.
     */
    @Test
    public void duplicateRefusedLeavingNothingBehind() throws Exception {
        configuration.set(ServerConfiguration.PROPERTY_MAX_LOGICAL_PAGE_SIZE, 1024L);
        configuration.set(ServerConfiguration.PROPERTY_MAX_DATA_MEMORY, 8 * 1024L);
        configuration.set(ServerConfiguration.PROPERTY_MAX_PK_MEMORY, 1024 * 1024L);
        int records = 2000;
        try (DBManager manager = startNewTableSpace(records)) {
            // the duplicate has the highest primary key
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v,w) values(?,?,?)", java.util.Arrays.asList(records + 1, 1, 1));
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
            assertEquals(Collections.emptyList(), indexDirectories());
            LogSequenceNumber before = tableSpaceManager.getLog().getLastSequenceNumber();
            try {
                execute(manager, "CREATE UNIQUE INDEX iv ON tblspace1.t(v)", Collections.emptyList());
                fail("CREATE UNIQUE INDEX should have been refused");
            } catch (UniqueIndexContraintViolationException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains("more than one record has v=1"));
            }
            try {
                createUniqueHashIndex(manager, "ivh", "v");
                fail("CREATE UNIQUE INDEX should have been refused");
            } catch (UniqueIndexContraintViolationException expected) {
            }
            assertEquals(before, tableSpaceManager.getLog().getLastSequenceNumber());
            assertEquals(Collections.emptyList(), indexDirectories());
            assertTrue(tableSpaceManager.getIndexesOnTable("t") == null || tableSpaceManager.getIndexesOnTable("t").isEmpty());

            // the same build without the duplicate writes pages before any checkpoint
            executeUpdate(manager, "DELETE FROM tblspace1.t WHERE k=?", java.util.Arrays.asList(records + 1));
            execute(manager, "CREATE UNIQUE INDEX iv ON tblspace1.t(v)", Collections.emptyList());
            List<Path> directories = indexDirectories();
            assertEquals(1, directories.size());
            assertTrue("the build was expected to write pages", filesIn(directories.get(0)) > 0);
            assertIndexMatchesTable(tableSpaceManager, "t", "iv");
        }
        try (DBManager manager = restart()) {
            assertIndexMatchesTable(manager.getTableSpaceManager("tblspace1"), "t", "iv");
            assertFalse(manager.getTableSpaceManager("tblspace1").getIndexesOnTable("t").containsKey("ivh"));
        }
    }

    /**
     * The index built before the log write is disposed of when the log refuses the entry, either
     * when it is written or when the apply waits for it.
     */
    @Test
    public void builtIndexDisposedWhenTheLogFails() throws Exception {
        configuration.set(ServerConfiguration.PROPERTY_MAX_LOGICAL_PAGE_SIZE, 1024L);
        configuration.set(ServerConfiguration.PROPERTY_MAX_DATA_MEMORY, 8 * 1024L);
        configuration.set(ServerConfiguration.PROPERTY_MAX_PK_MEMORY, 1024 * 1024L);
        try (DBManager manager = startNewTableSpace(2000)) {
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
            for (boolean async : new boolean[]{false, true}) {
                failCreateIndexAsync = async;
                for (String createIndex : new String[]{"CREATE UNIQUE INDEX iv ON tblspace1.t(v)", "CREATE HASH INDEX ih ON tblspace1.t(w)"}) {
                    try {
                        execute(manager, createIndex, Collections.emptyList());
                        fail("the log write was expected to fail");
                    } catch (StatementExecutionException expected) {
                    }
                    assertTrue(tableSpaceManager.getIndexesOnTable("t") == null || tableSpaceManager.getIndexesOnTable("t").isEmpty());
                    if (async) {
                        // a write reported as failed may still be in the log: the tablespace is restarted
                        assertTrue(tableSpaceManager.isFailed());
                        tableSpaceManager = awaitRestart(manager, tableSpaceManager);
                    }
                }
                assertEquals("async " + async, Collections.emptyList(), indexDirectories());
            }
            failCreateIndexAsync = null;
            execute(manager, "CREATE UNIQUE INDEX iv ON tblspace1.t(v)", Collections.emptyList());
            assertIndexMatchesTable(tableSpaceManager, "t", "iv");
        }
    }

    /**
     * A BRIN index larger than the memory given to pages is built through the page replacement
     * policy: the values are not held all together in memory, neither by the index nor by the
     * duplicate check.
     */
    @Test
    public void uniqueBrinIndexLargerThanMemory() throws Exception {
        configuration.set(ServerConfiguration.PROPERTY_MAX_LOGICAL_PAGE_SIZE, 1024L);
        configuration.set(ServerConfiguration.PROPERTY_MAX_DATA_MEMORY, 8 * 1024L);
        configuration.set(ServerConfiguration.PROPERTY_MAX_PK_MEMORY, 1024 * 1024L);
        try (DBManager manager = startNewTableSpace(5000)) {
            execute(manager, "CREATE UNIQUE INDEX iv ON tblspace1.t(v)", Collections.emptyList());
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");
            BRINIndexManager index = (BRINIndexManager) tableSpaceManager.getIndexesOnTable("t").get("iv");
            int capacity = manager.getMemoryManager().getIndexPageReplacementPolicy().capacity();
            assertTrue(index.getNumBlocks() + " blocks, " + capacity + " pages in memory", index.getNumBlocks() > 4 * capacity);
            assertTrue(manager.getMemoryManager().getIndexPageReplacementPolicy().size() <= capacity);
            assertTrue(filesIn(indexDirectories().get(0)) > 0);
            assertIndexMatchesTable(tableSpaceManager, "t", "iv");
        }
    }

    /**
     * The index installed by the leader has the content that the replay of the log builds.
     */
    @Test
    public void replayBuildsTheSameContent() throws Exception {
        String[] indexes = {"iu", "ib", "ih", "ihu", "iut"};
        try (DBManager manager = startNewTableSpace(200)) {
            manager.checkpoint();
            execute(manager, "CREATE UNIQUE INDEX iu ON tblspace1.t(v)", Collections.emptyList());
            execute(manager, "CREATE INDEX ib ON tblspace1.t(w)", Collections.emptyList());
            execute(manager, "CREATE HASH INDEX ih ON tblspace1.t(w)", Collections.emptyList());
            createUniqueHashIndex(manager, "ihu", "v");
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "DELETE FROM tblspace1.t WHERE k=7", Collections.emptyList(), new TransactionContext(tx));
            execute(manager, "CREATE UNIQUE INDEX iut ON tblspace1.t(v,w)", Collections.emptyList(), new TransactionContext(tx));
            commitTransaction(manager, "tblspace1", tx);
            executeUpdate(manager, "UPDATE tblspace1.t SET v=1000, w=null WHERE k=8", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,v,w) values(1001,1001,null)", Collections.emptyList());
            for (String index : indexes) {
                assertIndexMatchesTable(manager.getTableSpaceManager("tblspace1"), "t", index);
            }
        }
        // no checkpoint since the indexes were created: the replay builds them again
        try (DBManager manager = restart()) {
            for (String index : indexes) {
                assertIndexMatchesTable(manager.getTableSpaceManager("tblspace1"), "t", index);
            }
        }
    }
}
