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

package herddb.cluster.bookkeeper;

import static herddb.core.TestUtils.newServerConfigurationWithAutoPort;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import herddb.cluster.BookkeeperCommitLog;
import herddb.cluster.BookkeeperCommitLogManager;
import herddb.cluster.ZookeeperMetadataStorageManager;
import herddb.log.LogEntryFactory;
import herddb.log.LogEntryType;
import herddb.log.LogSequenceNumber;
import herddb.model.TableSpace;
import herddb.server.ServerConfiguration;
import herddb.utils.SystemInstrumentation;
import herddb.utils.ZKTestEnv;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * A ledger rollover must never make a write fail or disappear: an entry handed to the log while a
 * rollover is closing the current ledger must land either on that ledger, before it is closed, or on
 * the new one.
 */
public class BookKeeperCommitLogRolloverTest {

    private static final String HELD_THREAD_NAME = "held-append";

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private ZKTestEnv testEnv;
    private final ExecutorService appendExecutor = Executors.newSingleThreadExecutor(r -> new Thread(r, HELD_THREAD_NAME));
    private final ExecutorService rolloverExecutor = Executors.newSingleThreadExecutor();

    @Before
    public void beforeSetup() throws Exception {
        testEnv = new ZKTestEnv(folder.newFolder().toPath());
        testEnv.startBookieAndInitCluster();
    }

    @After
    public void afterTeardown() throws Exception {
        SystemInstrumentation.clear();
        appendExecutor.shutdownNow();
        rolloverExecutor.shutdownNow();
        if (testEnv != null) {
            testEnv.close();
        }
    }

    private static ReentrantReadWriteLock logLock(BookkeeperCommitLog log) throws Exception {
        Field field = BookkeeperCommitLog.class.getDeclaredField("lock");
        field.setAccessible(true);
        return (ReentrantReadWriteLock) field.get(log);
    }

    @Test
    public void rolloverDoesNotLoseAConcurrentAppend() throws Exception {
        final String tableSpaceUUID = UUID.randomUUID().toString();
        final String name = TableSpace.DEFAULT;
        final String nodeid = "nodeid";
        ServerConfiguration serverConfiguration = newServerConfigurationWithAutoPort();
        boolean rolledOverWhileAppending;
        try (ZookeeperMetadataStorageManager man = new ZookeeperMetadataStorageManager(testEnv.getAddress(),
                testEnv.getTimeout(), testEnv.getPath());
                BookkeeperCommitLogManager logManager = new BookkeeperCommitLogManager(man, serverConfiguration, NullStatsLogger.INSTANCE)) {
            man.start();
            logManager.start();
            try (BookkeeperCommitLog writer = logManager.createCommitLog(tableSpaceUUID, name, nodeid)) {
                writer.startWriting(1);
                long firstLedger = writer.getLastLedgerId();

                // hold the append of the first entry after the log has chosen the writer and before the
                // append is issued
                CountDownLatch reached = new CountDownLatch(1);
                CountDownLatch release = new CountDownLatch(1);
                SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener("bookkeeperCommitLogBeforeAppend") {
                    @Override
                    public void acceptSingle(Object... args) throws Exception {
                        if (Thread.currentThread().getName().equals(HELD_THREAD_NAME)) {
                            reached.countDown();
                            assertTrue(release.await(30, TimeUnit.SECONDS));
                        }
                    }
                });
                // a non-sync write, as the entries of a transaction before its COMMIT: the caller does
                // not wait for it, so a lost write goes unnoticed
                Future<?> append = appendExecutor.submit(() -> writer.log(LogEntryFactory.beginTransaction(1), false));
                assertTrue(reached.await(30, TimeUnit.SECONDS));

                AtomicReference<Thread> rolloverThread = new AtomicReference<>();
                Future<?> rollover = rolloverExecutor.submit(() -> {
                    rolloverThread.set(Thread.currentThread());
                    writer.rollNewLedger();
                });
                // wait, however slow the machine, until the rollover has either completed while the
                // append is held (the entry is then lost), or queued for the write lock of the log
                // behind the held append
                ReentrantReadWriteLock logLock = logLock(writer);
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
                while (!rollover.isDone()
                        && (rolloverThread.get() == null || !logLock.hasQueuedThread(rolloverThread.get()))) {
                    assertTrue("the rollover neither completed nor waited for the append", System.nanoTime() < deadline);
                    Thread.sleep(10);
                }
                rolledOverWhileAppending = rollover.isDone();
                release.countDown();
                append.get(30, TimeUnit.SECONDS);
                rollover.get(30, TimeUnit.SECONDS);

                writer.log(LogEntryFactory.beginTransaction(2), true).getLogSequenceNumber();
                assertTrue("a new ledger must have been opened", writer.getLastLedgerId() != firstLedger);
                assertFalse(writer.isFailed());
            }

            try (BookkeeperCommitLog reader = logManager.createCommitLog(tableSpaceUUID, name, nodeid)) {
                List<Long> transactions = new ArrayList<>();
                reader.recovery(LogSequenceNumber.START_OF_TIME, (lsn, entry) -> {
                    if (entry.type == LogEntryType.BEGINTRANSACTION) {
                        transactions.add(entry.transactionId);
                    }
                }, false);
                assertEquals("an entry written during the rollover has been lost", Arrays.asList(1L, 2L), transactions);
            }
        }
        assertFalse("the rollover must wait for the append to be issued", rolledOverWhileAppending);
    }

    /**
     * A rollover with an append in flight waits for its completion, and must go on as soon as it
     * completes: the rollover holds the write lock of the log, so every writer waits with it.
     */
    @Test
    public void rolloverGoesOnAsSoonAsTheInFlightAppendCompletes() throws Exception {
        final String tableSpaceUUID = UUID.randomUUID().toString();
        final String name = TableSpace.DEFAULT;
        final String nodeid = "nodeid";
        ServerConfiguration serverConfiguration = newServerConfigurationWithAutoPort();
        try (ZookeeperMetadataStorageManager man = new ZookeeperMetadataStorageManager(testEnv.getAddress(),
                testEnv.getTimeout(), testEnv.getPath());
                BookkeeperCommitLogManager logManager = new BookkeeperCommitLogManager(man, serverConfiguration, NullStatsLogger.INSTANCE)) {
            man.start();
            logManager.start();
            try (BookkeeperCommitLog writer = logManager.createCommitLog(tableSpaceUUID, name, nodeid)) {
                writer.startWriting(1);
                long firstLedger = writer.getLastLedgerId();
                AtomicLong pendingWritesCompleted = new AtomicLong();
                SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener("bookkeeperCommitLogPendingWritesCompleted") {
                    @Override
                    public void acceptSingle(Object... args) throws Exception {
                        pendingWritesCompleted.set(System.nanoTime());
                    }
                });

                // the bookie does not acknowledge the append until it is resumed
                testEnv.pauseBookie();
                AtomicLong appendCompleted = new AtomicLong();
                CompletableFuture<LogSequenceNumber> append = writer.log(LogEntryFactory.beginTransaction(1), true).logSequenceNumber
                        .whenComplete((lsn, error) -> appendCompleted.set(System.nanoTime()));
                Future<?> rollover = rolloverExecutor.submit(writer::rollNewLedger);
                // the rollover holds the write lock while it waits for the append
                ReentrantReadWriteLock logLock = logLock(writer);
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
                while (!logLock.isWriteLocked()) {
                    assertTrue("the rollover did not start", System.nanoTime() < deadline);
                    Thread.sleep(10);
                }
                assertFalse(append.isDone());
                testEnv.resumeBookie();
                append.get(30, TimeUnit.SECONDS);
                rollover.get(30, TimeUnit.SECONDS);

                assertTrue("a new ledger must have been opened", writer.getLastLedgerId() != firstLedger);
                assertFalse(writer.isFailed());
                long waitedAfterTheAppendMs = TimeUnit.NANOSECONDS.toMillis(pendingWritesCompleted.get() - appendCompleted.get());
                // waiting by polling once per second took about a second here
                assertTrue("the rollover went on " + waitedAfterTheAppendMs + " ms after the append completed",
                        waitedAfterTheAppendMs < 500);
            }
        }
    }
}
