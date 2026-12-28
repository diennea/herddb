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
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import herddb.codec.RecordSerializer;
import herddb.file.FileCommitLogManager;
import herddb.file.FileDataStorageManager;
import herddb.file.FileMetadataStorageManager;
import herddb.log.LogSequenceNumber;
import herddb.model.ColumnTypes;
import herddb.model.DataScanner;
import herddb.model.DuplicatePrimaryKeyException;
import herddb.model.StatementEvaluationContext;
import herddb.model.Table;
import herddb.model.TransactionContext;
import herddb.model.commands.CreateTableSpaceStatement;
import herddb.server.ServerConfiguration;
import herddb.utils.SystemInstrumentation;
import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.ExecutionException;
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
 * The records of a restored table are loaded, chunk by chunk, while the table is already visible: no
 * statement may change the table while a chunk is being written.
 */
public class RestoreTableDataLockTest {

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private final ExecutorService executor = Executors.newSingleThreadExecutor();

    @After
    public void cleanup() {
        SystemInstrumentation.clear();
        executor.shutdownNow();
    }

    @Test(timeout = 120000)
    public void statementsWaitForTheChunkOfARestoredTable() throws Exception {
        try (DBManager manager = new DBManager("localhost",
                new FileMetadataStorageManager(folder.newFolder("metadata").toPath()),
                new FileDataStorageManager(folder.newFolder("data").toPath()),
                new FileCommitLogManager(folder.newFolder("logs").toPath()),
                folder.newFolder("tmp").toPath(), null, new ServerConfiguration(), null)) {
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
            tableSpaceManager.beginRestoreTable(table.serialize(), LogSequenceNumber.START_OF_TIME);

            // while a chunk is being loaded, a statement writing one of its keys starts: it must wait
            // for the chunk, and then find the key already there
            AtomicReference<Thread> statementThread = new AtomicReference<>();
            AtomicReference<Future<?>> statement = new AtomicReference<>();
            AtomicReference<String> statementStateDuringLoad = new AtomicReference<>();
            SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener("restoreTableDataLocked") {
                @Override
                public void acceptSingle(Object... args) throws Exception {
                    statement.set(executor.submit(() -> {
                        statementThread.set(Thread.currentThread());
                        return executeUpdate(manager, "INSERT INTO tblspace1.r (k,v) values(1,100)", Collections.emptyList());
                    }));
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
                    while (true) {
                        Thread thread = statementThread.get();
                        if (statement.get().isDone()) {
                            statementStateDuringLoad.set("completed");
                            return;
                        }
                        if (thread != null && LockSupport.getBlocker(thread) instanceof StampedLock) {
                            statementStateDuringLoad.set("waiting for the tablespace lock");
                            return;
                        }
                        assertTrue("the statement neither completed nor waited for the tablespace lock", System.nanoTime() < deadline);
                        Thread.yield();
                    }
                }
            });
            tableSpaceManager.restoreTableData("r", Arrays.asList(
                    RecordSerializer.makeRecord(table, "k", 1, "v", 1),
                    RecordSerializer.makeRecord(table, "k", 2, "v", 2)));
            SystemInstrumentation.clear();

            assertEquals("waiting for the tablespace lock", statementStateDuringLoad.get());
            assertNotNull(statement.get());
            try {
                statement.get().get(20, TimeUnit.SECONDS);
                fail("the INSERT must find the restored record");
            } catch (ExecutionException expected) {
                assertTrue(String.valueOf(expected.getCause()), expected.getCause() instanceof DuplicatePrimaryKeyException);
            }
            tableSpaceManager.restoreTableFinished("r", Collections.emptyList());
            try (DataScanner scanner = scan(manager, "SELECT v FROM tblspace1.r WHERE k=1", Collections.emptyList())) {
                assertEquals(1, scanner.consume().get(0).get("v"));
            }
        }
    }
}
