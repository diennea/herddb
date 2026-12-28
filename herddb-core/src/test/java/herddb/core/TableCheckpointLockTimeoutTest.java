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
import herddb.model.StatementEvaluationContext;
import herddb.model.TransactionContext;
import herddb.model.commands.CreateTableSpaceStatement;
import herddb.storage.DataStorageManagerException;
import herddb.utils.SystemInstrumentation;
import java.util.Collections;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.After;
import org.junit.Test;

/**
 * A table checkpoint giving up on the checkpoint lock, held by a statement, must leave the lock as it
 * found it: the statements of the table must not be blocked afterwards.
 */
public class TableCheckpointLockTimeoutTest {

    static {
        // read once, when TableManager is loaded: every test class runs in its own JVM
        System.setProperty("herddb.tablemanager.checkpoint.lock.write.timeout", "1");
    }

    @After
    public void cleanup() {
        SystemInstrumentation.clear();
    }

    // a lock left held would block the close of the node too
    @Test(timeout = 60_000)
    public void timedOutCheckpointDoesNotBlockTheTable() throws Exception {
        ExecutorService executor = Executors.newCachedThreadPool();
        CountDownLatch release = new CountDownLatch(1);
        try (DBManager manager = new DBManager("localhost", new MemoryMetadataStorageManager(), new MemoryDataStorageManager(),
                new MemoryCommitLogManager(), null, null)) {
            manager.start();
            manager.executeStatement(new CreateTableSpaceStatement("ts", Collections.singleton("localhost"), "localhost", 1, 0, 0),
                    StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
            assertTrue(manager.waitForTablespace("ts", 10000));
            execute(manager, "CREATE TABLE ts.t (k int primary key, v string)", Collections.emptyList());
            executeUpdate(manager, "INSERT INTO ts.t (k,v) values(1,'a')", Collections.emptyList());
            TableManager table = (TableManager) manager.getTableSpaceManager("ts").getTableManager("t");

            CountDownLatch holding = new CountDownLatch(1);
            AtomicBoolean armed = new AtomicBoolean(true);
            SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener("tableStatementCheckpointLocked") {
                @Override
                public void acceptSingle(Object... args) throws Exception {
                    if (armed.compareAndSet(true, false)) {
                        holding.countDown();
                        release.await();
                    }
                }
            });
            Future<?> blocked = executor.submit(() -> executeUpdate(manager, "INSERT INTO ts.t (k,v) values(2,'b')", Collections.emptyList()));
            assertTrue(holding.await(10, TimeUnit.SECONDS));

            Future<?> checkpoint = executor.submit(() -> table.checkpoint(false));
            try {
                checkpoint.get(20, TimeUnit.SECONDS);
                fail("the checkpoint must time out");
            } catch (ExecutionException expected) {
                assertTrue(expected.getCause().toString(), expected.getCause() instanceof DataStorageManagerException);
                assertTrue(expected.getCause().getMessage(), expected.getCause().getMessage().contains("timed out"));
            }

            release.countDown();
            blocked.get(10, TimeUnit.SECONDS);
            executor.submit(() -> executeUpdate(manager, "INSERT INTO ts.t (k,v) values(3,'c')", Collections.emptyList()))
                    .get(10, TimeUnit.SECONDS);
            executor.submit(() -> table.checkpoint(false)).get(10, TimeUnit.SECONDS);
            try (DataScanner scan = scan(manager, "SELECT k FROM ts.t", Collections.emptyList())) {
                assertEquals(3, scan.consume().size());
            }
        } finally {
            release.countDown();
            executor.shutdownNow();
        }
    }
}
