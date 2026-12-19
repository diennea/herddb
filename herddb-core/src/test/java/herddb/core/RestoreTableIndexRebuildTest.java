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

import static herddb.core.TestUtils.executeUpdate;
import static herddb.core.TestUtils.scan;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import herddb.codec.RecordSerializer;
import herddb.file.FileCommitLogManager;
import herddb.file.FileDataStorageManager;
import herddb.file.FileMetadataStorageManager;
import herddb.log.LogSequenceNumber;
import herddb.model.ColumnTypes;
import herddb.model.DataScanner;
import herddb.model.Index;
import herddb.model.StatementEvaluationContext;
import herddb.model.Table;
import herddb.model.TransactionContext;
import herddb.model.commands.CreateTableSpaceStatement;
import herddb.server.ServerConfiguration;
import herddb.utils.SystemInstrumentation;
import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.StampedLock;
import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * The indexes of a restored table are built, without row locks, when the restore of the table
 * finishes, while the table is already visible: no statement may change the table until they are
 * complete.
 */
public class RestoreTableIndexRebuildTest {

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private final ExecutorService executor = Executors.newSingleThreadExecutor();

    @After
    public void cleanup() {
        SystemInstrumentation.clear();
        executor.shutdownNow();
    }

    @Test(timeout = 120000)
    public void statementsWaitForTheIndexesOfARestoredTable() throws Exception {
        ServerConfiguration configuration = new ServerConfiguration();
        try (DBManager manager = new DBManager("localhost",
                new FileMetadataStorageManager(folder.newFolder("metadata").toPath()),
                new FileDataStorageManager(folder.newFolder("data").toPath()),
                new FileCommitLogManager(folder.newFolder("logs").toPath()),
                folder.newFolder("tmp").toPath(), null, configuration, null)) {
            manager.start();
            manager.executeStatement(new CreateTableSpaceStatement("tblspace1", Collections.singleton("localhost"), "localhost", 1, 0, 0),
                    StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
            assertTrue(manager.waitForTablespace("tblspace1", 10000));
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");

            Table table = Table.builder()
                    .tablespace("tblspace1")
                    .name("r")
                    .column("k", ColumnTypes.INTEGER)
                    .column("v", ColumnTypes.INTEGER)
                    .primaryKey("k")
                    .build();
            Index index = Index.builder()
                    .onTable(table)
                    .name("rv")
                    .type(Index.TYPE_HASH)
                    .column("v", ColumnTypes.INTEGER)
                    .build();
            tableSpaceManager.beginRestoreTable(table.serialize(), LogSequenceNumber.START_OF_TIME);
            TableManager tableManager = (TableManager) tableSpaceManager.getTableManager("r");
            tableManager.writeFromDump(Arrays.asList(
                    RecordSerializer.makeRecord(table, "k", 1, "v", 1),
                    RecordSerializer.makeRecord(table, "k", 2, "v", 2)));

            // while the indexes are about to be built, a statement on the restored table starts: it must
            // wait for the restore to finish
            AtomicReference<Thread> statementThread = new AtomicReference<>();
            AtomicReference<Future<?>> statement = new AtomicReference<>();
            AtomicReference<String> statementStateDuringRestore = new AtomicReference<>();
            SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener("restoreTableFinishedLocked") {
                @Override
                public void acceptSingle(Object... args) throws Exception {
                    statement.set(executor.submit(() -> {
                        statementThread.set(Thread.currentThread());
                        return executeUpdate(manager, "INSERT INTO tblspace1.r (k,v) values(3,3)", Collections.emptyList());
                    }));
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
                    while (true) {
                        Thread thread = statementThread.get();
                        if (statement.get().isDone()) {
                            statementStateDuringRestore.set("completed");
                            return;
                        }
                        if (thread != null && LockSupport.getBlocker(thread) instanceof StampedLock) {
                            statementStateDuringRestore.set("waiting for the tablespace lock");
                            return;
                        }
                        assertTrue("the statement neither completed nor waited for the tablespace lock", System.nanoTime() < deadline);
                        Thread.yield();
                    }
                }
            });
            tableSpaceManager.restoreTableFinished("r", Collections.singletonList(index));

            assertEquals("waiting for the tablespace lock", statementStateDuringRestore.get());
            assertNotNull(statement.get());
            statement.get().get(20, TimeUnit.SECONDS);
            assertFalse(tableSpaceManager.getIndexesOnTable("r").isEmpty());
            for (int v = 1; v <= 3; v++) {
                try (DataScanner scanner = scan(manager, "SELECT k FROM tblspace1.r WHERE v=?", Collections.singletonList(v))) {
                    assertEquals(1, scanner.consume().size());
                }
            }
        }
    }
}
