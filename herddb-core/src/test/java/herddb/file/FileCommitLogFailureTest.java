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

package herddb.file;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import herddb.log.CommitLogResult;
import herddb.log.LogEntry;
import herddb.log.LogEntryFactory;
import herddb.log.LogEntryType;
import herddb.log.LogNotAvailableException;
import herddb.log.LogSequenceNumber;
import herddb.server.ServerConfiguration;
import herddb.utils.Bytes;
import herddb.utils.SystemInstrumentation;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * A file commit log must fail for good at the first failed write or fsync, write nothing after it, and
 * complete every waiting write, so that no writer waits forever.
 */
public class FileCommitLogFailureTest {

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    @After
    public void clearInstrumentation() {
        SystemInstrumentation.clear();
    }

    private static FileCommitLogManager newManager(Path directory, boolean requireSync) {
        return new FileCommitLogManager(directory,
                ServerConfiguration.PROPERTY_MAX_LOG_FILE_SIZE_DEFAULT,
                ServerConfiguration.PROPERTY_MAX_UNSYNCHED_BATCH_DEFAULT,
                ServerConfiguration.PROPERTY_MAX_UNSYNCHED_BATCH_BYTES_DEFAULT,
                ServerConfiguration.PROPERTY_MAX_SYNC_TIME_DEFAULT,
                requireSync, false, 0, NullStatsLogger.INSTANCE);
    }

    /**
     * Larger than the buffer of the writer: writing it reaches the file channel.
     */
    private static LogEntry bigEntry() {
        return new LogEntry(System.currentTimeMillis(), LogEntryType.INSERT, 1, "t",
                Bytes.from_int(1), Bytes.from_array(new byte[200 * 1024]));
    }

    /**
     * An entry whose serialization throws a RuntimeException half way, after part of it has been
     * written.
     */
    private static LogEntry unserializableEntry() {
        // a null table name makes writeUTF throw a NullPointerException
        return new LogEntry(System.currentTimeMillis(), LogEntryType.INSERT, 1, null, Bytes.from_int(1), Bytes.from_int(1));
    }

    private static Throwable awaitFailure(CommitLogResult result) throws Exception {
        try {
            result.logSequenceNumber.get(10, TimeUnit.SECONDS);
        } catch (ExecutionException expected) {
            return expected.getCause();
        } catch (TimeoutException hang) {
            throw new AssertionError("the write must complete", hang);
        }
        throw new AssertionError("the write must fail");
    }

    private static void assertRefused(FileCommitLog log) {
        try {
            log.log(LogEntryFactory.beginTransaction(100), true);
            fail("a failed log must refuse every write");
        } catch (LogNotAvailableException expected) {
        }
    }

    private static List<LogEntry> recover(Path directory) throws Exception {
        List<LogEntry> entries = new ArrayList<>();
        try (FileCommitLogManager manager = newManager(directory, false)) {
            manager.start();
            try (FileCommitLog log = manager.createCommitLog("tt", "aa", "nodeid")) {
                log.recovery(LogSequenceNumber.START_OF_TIME, (lsn, entry) -> entries.add(entry), false);
            }
        }
        return entries;
    }

    @Test
    public void writeErrorFailsTheLogForGood() throws Exception {
        Path directory = folder.newFolder().toPath();
        try (FileCommitLogManager manager = newManager(directory, false)) {
            manager.start();
            try (FileCommitLog log = manager.createCommitLog("tt", "aa", "nodeid")) {
                log.startWriting(1);
                log.log(LogEntryFactory.beginTransaction(1), true).getLogSequenceNumber();
                // the next write reaches a closed channel: an I/O error
                log.getWriter().channel.close();
                awaitFailure(log.log(bigEntry(), false));
                assertTrue("a write error must fail the log for good", log.isFailed());
                assertRefused(log);
            }
        }
        assertEquals(1, recover(directory).size());
    }

    @Test
    public void serializationErrorFailsTheLogAndCompletesEveryWrite() throws Exception {
        Path directory = folder.newFolder().toPath();
        try (FileCommitLogManager manager = newManager(directory, false)) {
            manager.start();
            try (FileCommitLog log = manager.createCommitLog("tt", "aa", "nodeid")) {
                log.startWriting(1);
                log.log(LogEntryFactory.beginTransaction(1), true).getLogSequenceNumber();
                List<CommitLogResult> results = new ArrayList<>();
                results.add(log.log(unserializableEntry(), false));
                // enqueued behind the failing entry, or refused once the log has failed
                for (int i = 0; i < 100; i++) {
                    try {
                        results.add(log.log(LogEntryFactory.beginTransaction(2 + i), i % 2 == 0));
                    } catch (LogNotAvailableException refused) {
                        break;
                    }
                }
                for (CommitLogResult result : results) {
                    awaitFailure(result);
                }
                assertTrue(log.isFailed());
                assertRefused(log);
            }
        }
        // the partial entry is the last thing in the file: recovery stops there
        assertEquals(1, recover(directory).size());
    }

    @Test
    public void fsyncFailureCompletesTheWaitingWrites() throws Exception {
        Path directory = folder.newFolder().toPath();
        try (FileCommitLogManager manager = newManager(directory, true)) {
            manager.start();
            try (FileCommitLog log = manager.createCommitLog("tt", "aa", "nodeid")) {
                log.startWriting(1);
                log.log(LogEntryFactory.beginTransaction(1), true).getLogSequenceNumber();
                AtomicBoolean armed = new AtomicBoolean(true);
                SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener("fileCommitLogFsync") {
                    @Override
                    public void acceptSingle(Object... args) throws Exception {
                        if (armed.compareAndSet(true, false)) {
                            // the data has been flushed, the fsync reaches a closed channel
                            log.getWriter().channel.close();
                        }
                    }
                });
                awaitFailure(log.log(LogEntryFactory.commitTransaction(1), true));
                assertTrue(log.isFailed());
                assertRefused(log);
            }
        }
    }

    @Test
    public void flushFailureCompletesTheWaitingSynchronousWrite() throws Exception {
        try (FileCommitLogManager manager = newManager(folder.newFolder().toPath(), false)) {
            manager.start();
            try (FileCommitLog log = manager.createCommitLog("tt", "aa", "nodeid")) {
                log.startWriting(1);
                log.log(LogEntryFactory.beginTransaction(1), true).getLogSequenceNumber();
                log.getWriter().channel.close();
                awaitFailure(log.log(LogEntryFactory.commitTransaction(1), true));
                assertTrue(log.isFailed());
                assertRefused(log);
            }
        }
    }

    @Test
    public void backgroundFsyncFailureFailsTheLog() throws Exception {
        try (FileCommitLogManager manager = newManager(folder.newFolder().toPath(), false)) {
            manager.start();
            try (FileCommitLog log = manager.createCommitLog("tt", "aa", "nodeid")) {
                log.startWriting(1);
                // acknowledged once in the buffer, then flushed by the writer thread, never fsync'd
                log.log(LogEntryFactory.beginTransaction(1), false).getLogSequenceNumber();
                Thread.sleep(500);
                log.getWriter().channel.close();
                log.backgroundSync();
                assertTrue("an acknowledged entry may be lost: the log must fail", log.isFailed());
                assertRefused(log);
            }
        }
    }

    /**
     * The pool running the fsyncs of a log, counting the fsyncs submitted to it.
     */
    private static final class FsyncPool extends ThreadPoolExecutor {

        final Semaphore submitted = new Semaphore(0);
        final List<Thread> threads = new CopyOnWriteArrayList<>();

        FsyncPool(int size) {
            super(size, size, 0, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>());
            setThreadFactory(task -> {
                Thread thread = new Thread(task, "test-fsync-" + threads.size());
                thread.setDaemon(true);
                threads.add(thread);
                return thread;
            });
        }

        @Override
        public void execute(Runnable command) {
            super.execute(command);
            submitted.release();
        }

        boolean isAnyThreadBlocked() {
            for (Thread thread : threads) {
                if (thread.getState() == Thread.State.BLOCKED) {
                    return true;
                }
            }
            return false;
        }
    }

    private static FileCommitLog newLog(Path directory, ExecutorService fsyncs) throws IOException {
        Files.createDirectories(directory);
        return new FileCommitLog(directory, "aa", ServerConfiguration.PROPERTY_MAX_LOG_FILE_SIZE_DEFAULT, fsyncs,
                NullStatsLogger.INSTANCE, log -> {
                },
                ServerConfiguration.PROPERTY_MAX_UNSYNCHED_BATCH_DEFAULT,
                ServerConfiguration.PROPERTY_MAX_UNSYNCHED_BATCH_BYTES_DEFAULT,
                ServerConfiguration.PROPERTY_MAX_SYNC_TIME_DEFAULT,
                true, false);
    }

    /**
     * Makes the first fsync from now on wait for {@code release}, then fail; the following ones
     * succeed.
     */
    private static void failFirstFsync(CountDownLatch entered, CountDownLatch release, AtomicInteger calls) {
        SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener("fileCommitLogFsync") {
            @Override
            public void acceptSingle(Object... args) throws Exception {
                if (calls.incrementAndGet() == 1) {
                    entered.countDown();
                    release.await();
                    throw new IOException("simulated fsync error");
                }
            }
        });
    }

    /**
     * A batch whose fsync is queued behind a failing one must not be acknowledged: the operating system
     * reports an fsync error only once, so its own fsync may succeed although its data is lost.
     */
    @Test
    public void batchWaitingBehindAFailedFsyncIsNotAcknowledged() throws Exception {
        FsyncPool fsyncs = new FsyncPool(1);
        try (FileCommitLog log = newLog(folder.newFolder().toPath().resolve("log"), fsyncs)) {
            log.startWriting(1);
            log.log(LogEntryFactory.beginTransaction(1), true).getLogSequenceNumber();
            CountDownLatch firstFsyncEntered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            AtomicInteger calls = new AtomicInteger();
            failFirstFsync(firstFsyncEntered, release, calls);
            fsyncs.submitted.drainPermits();
            CommitLogResult first = log.log(LogEntryFactory.commitTransaction(1), true);
            assertTrue(firstFsyncEntered.await(10, TimeUnit.SECONDS));
            // written and flushed while the first fsync is running: its fsync is queued behind it
            CommitLogResult second = log.log(LogEntryFactory.beginTransaction(2), true);
            assertTrue("the fsync of the second batch must be submitted", fsyncs.submitted.tryAcquire(2, 10, TimeUnit.SECONDS));
            release.countDown();
            awaitFailure(first);
            awaitFailure(second);
            assertTrue(log.isFailed());
            assertTrue("the second batch must have been fsync'd after the failure", calls.get() >= 2);
        } finally {
            fsyncs.shutdownNow();
        }
    }

    /**
     * With several fsync threads the fsyncs of two batches of the same log may run at the same time:
     * the later one must not be acknowledged before the earlier one has completed, since a failure of
     * the earlier one may be reported to it alone.
     */
    @Test
    public void concurrentFsyncsOfALogAreSerialized() throws Exception {
        FsyncPool fsyncs = new FsyncPool(2);
        try (FileCommitLog log = newLog(folder.newFolder().toPath().resolve("log"), fsyncs)) {
            log.startWriting(1);
            log.log(LogEntryFactory.beginTransaction(1), true).getLogSequenceNumber();
            CountDownLatch firstFsyncEntered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            AtomicInteger calls = new AtomicInteger();
            failFirstFsync(firstFsyncEntered, release, calls);
            fsyncs.submitted.drainPermits();
            CommitLogResult first = log.log(LogEntryFactory.commitTransaction(1), true);
            assertTrue(firstFsyncEntered.await(10, TimeUnit.SECONDS));
            CommitLogResult second = log.log(LogEntryFactory.beginTransaction(2), true);
            assertTrue("the fsync of the second batch must be submitted", fsyncs.submitted.tryAcquire(2, 10, TimeUnit.SECONDS));
            // the second fsync, on the other thread, either waits for the first one or has run
            long deadline = System.currentTimeMillis() + 10_000;
            while (calls.get() < 2 && !second.logSequenceNumber.isDone() && !fsyncs.isAnyThreadBlocked()) {
                assertTrue("the second fsync must start", System.currentTimeMillis() < deadline);
                Thread.sleep(10);
            }
            release.countDown();
            awaitFailure(first);
            awaitFailure(second);
            assertTrue(log.isFailed());
        } finally {
            fsyncs.shutdownNow();
        }
    }

    /**
     * Closing a failed log closes its file without an fsync: an fsync still pending must fail, not be
     * taken as the fsync of a cleanly closed file.
     */
    @Test
    public void fsyncPendingWhenAFailedLogIsClosedIsNotAcknowledged() throws Exception {
        CommitLogResult pending;
        CountDownLatch release = new CountDownLatch(1);
        try (FileCommitLogManager manager = newManager(folder.newFolder().toPath(), true)) {
            manager.start();
            try (FileCommitLog log = manager.createCommitLog("tt", "aa", "nodeid")) {
                log.startWriting(1);
                log.log(LogEntryFactory.beginTransaction(1), true).getLogSequenceNumber();
                CountDownLatch fsyncEntered = new CountDownLatch(1);
                AtomicBoolean armed = new AtomicBoolean(true);
                SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener("fileCommitLogFsync") {
                    @Override
                    public void acceptSingle(Object... args) throws Exception {
                        if (armed.compareAndSet(true, false)) {
                            fsyncEntered.countDown();
                            // returns normally once the file has been closed
                            release.await();
                        }
                    }
                });
                pending = log.log(LogEntryFactory.commitTransaction(1), true);
                assertTrue(fsyncEntered.await(10, TimeUnit.SECONDS));
                // fails the log while the fsync is running
                awaitFailure(log.log(unserializableEntry(), false));
                assertTrue(log.isFailed());
            }
            // the failed log has been closed, its file aborted
            release.countDown();
            awaitFailure(pending);
        }
    }
}
