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
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import herddb.mem.MemoryCommitLogManager;
import herddb.mem.MemoryDataStorageManager;
import herddb.mem.MemoryMetadataStorageManager;
import herddb.model.DataScanner;
import herddb.model.Record;
import herddb.model.RecordFunction;
import herddb.model.StatementEvaluationContext;
import herddb.model.StatementExecutionException;
import herddb.model.TableContext;
import herddb.model.TransactionContext;
import herddb.model.commands.CreateTableSpaceStatement;
import herddb.model.commands.UpdateStatement;
import herddb.utils.SystemInstrumentation;
import java.util.Collections;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.junit.After;
import org.junit.Test;

/**
 * A statement failing with an unexpected runtime exception (not a StatementExecutionException) must
 * fail like any other statement: the client gets the error and every lock taken for the statement,
 * the tablespace lock and the table checkpoint lock, is released. A lock left behind blocks the
 * checkpoints, and every later statement once a checkpoint is waiting.
 */
public class UnexpectedStatementFailureTest {

    private final ExecutorService executor = Executors.newSingleThreadExecutor();

    private DBManager manager;

    @After
    public void cleanup() throws Exception {
        SystemInstrumentation.clear();
        executor.shutdownNow();
        if (manager != null) {
            // a leaked tablespace lock would make the close hang forever: do not let it hang the test run
            Thread closer = new Thread(manager::close, "close-dbmanager");
            closer.setDaemon(true);
            closer.start();
            closer.join(10000);
        }
    }

    private void startManager() throws Exception {
        manager = new DBManager("localhost", new MemoryMetadataStorageManager(), new MemoryDataStorageManager(),
                new MemoryCommitLogManager(), null, null);
        manager.start();
        manager.executeStatement(new CreateTableSpaceStatement("tblspace1", Collections.singleton("localhost"), "localhost", 1, 0, 0),
                StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
        assertTrue(manager.waitForTablespace("tblspace1", 10000));
        execute(manager, "CREATE TABLE tblspace1.t (k int primary key, v int)", Collections.emptyList());
        executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(1,1)", Collections.emptyList());
        executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(2,2)", Collections.emptyList());
    }

    /**
     * Checks that the tablespace is not left locked: a checkpoint needs the tablespace write lock and
     * the checkpoint lock of every table, and statements must be able to run after it.
     */
    private void assertNotLocked() throws Exception {
        Future<?> checkpoint = executor.submit(() -> {
            manager.checkpoint();
            executeUpdate(manager, "UPDATE tblspace1.t set v=10 where k=1", Collections.emptyList());
            try (DataScanner scan = scan(manager, "SELECT * FROM tblspace1.t", Collections.emptyList())) {
                assertEquals(2, scan.consume().size());
            }
            return null;
        });
        try {
            checkpoint.get(10, TimeUnit.SECONDS);
        } catch (TimeoutException err) {
            fail("a lock taken by the failed statement has not been released");
        }
    }

    @Test
    public void truncateFailingWithRuntimeExceptionReleasesTheTableSpaceLock() throws Exception {
        startManager();
        SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener("truncateTableValidated") {
            @Override
            public void acceptSingle(Object... args) throws Exception {
                throw new IllegalStateException("simulated unexpected failure");
            }
        });
        try {
            execute(manager, "TRUNCATE TABLE tblspace1.t", Collections.emptyList());
            fail("the TRUNCATE must fail");
        } catch (StatementExecutionException expected) {
            assertTrue(expected.toString(), expected.toString().contains("simulated unexpected failure"));
        }
        SystemInstrumentation.clear();

        assertNotLocked();
        execute(manager, "TRUNCATE TABLE tblspace1.t", Collections.emptyList());
        try (DataScanner scan = scan(manager, "SELECT * FROM tblspace1.t", Collections.emptyList())) {
            assertEquals(0, scan.consume().size());
        }
    }

    @Test
    public void dmlFailingWithRuntimeExceptionReleasesTheTableSpaceLock() throws Exception {
        startManager();
        RecordFunction failing = new RecordFunction() {
            @Override
            public byte[] computeNewValue(Record previous, StatementEvaluationContext context, TableContext tableContext) {
                throw new NullPointerException("simulated unexpected failure");
            }
        };
        try {
            manager.executeUpdate(new UpdateStatement("tblspace1", "t", null, failing, null),
                    StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
            fail("the UPDATE must fail");
        } catch (StatementExecutionException expected) {
            assertTrue(expected.toString(), expected.toString().contains("simulated unexpected failure"));
        }

        assertNotLocked();
    }
}
