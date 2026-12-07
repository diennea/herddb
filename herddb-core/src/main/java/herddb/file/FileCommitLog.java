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

import herddb.log.CommitLog;
import herddb.log.CommitLogResult;
import herddb.log.LogEntry;
import herddb.log.LogNotAvailableException;
import herddb.log.LogSequenceNumber;
import herddb.utils.ExtendedDataInputStream;
import herddb.utils.ExtendedDataOutputStream;
import herddb.utils.FileUtils;
import herddb.utils.ODirectFileOutputStream;
import herddb.utils.OpenFileUtils;
import herddb.utils.SimpleBufferedOutputStream;
import herddb.utils.SystemInstrumentation;
import herddb.utils.SystemProperties;
import java.io.BufferedInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.channels.Channels;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.FileChannel;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.apache.bookkeeper.stats.Counter;
import org.apache.bookkeeper.stats.Gauge;
import org.apache.bookkeeper.stats.OpStatsLogger;
import org.apache.bookkeeper.stats.StatsLogger;

/**
 * Commit log on file
 *
 * @author enrico.olivelli
 */
public class FileCommitLog extends CommitLog {

    private static final Logger LOGGER = Logger.getLogger(FileCommitLog.class.getName());

    private Path logDirectory;
    private final String tableSpaceName;

    private long currentLedgerId = 0;

    private LogSequenceNumber recoveredLogSequence;

    private long maxLogFileSize = 1024 * 1024;
    private long writtenBytes = 0;

    private volatile CommitFileWriter writer;
    private Thread spool;
    private final OpStatsLogger statsFsyncTime;
    private final AtomicInteger queueSize = new AtomicInteger();
    private final AtomicInteger pendingEntries = new AtomicInteger();
    private final OpStatsLogger statsEntryLatency;
    private final OpStatsLogger statsEntrySyncLatency;
    private final OpStatsLogger syncSize;
    private final OpStatsLogger syncBytes;
    private final Counter deferredSyncs;
    private final Counter newfiles;
    private final ExecutorService fsyncThreadPool;
    private final Consumer<FileCommitLog> onClose;

    private static final int WRITE_QUEUE_SIZE = SystemProperties.getIntSystemProperty(
            "herddb.file.writequeuesize", 10_000_000);

    private final BlockingQueue<LogEntryHolderFuture> writeQueue = new LinkedBlockingQueue<>(WRITE_QUEUE_SIZE);

    private final int maxUnsyncedBatchSize;
    private final int maxUnsyncedBatchBytes;
    private final long maxSyncTime;
    private final boolean requireSync;
    // CHECKSTYLE.OFF: MemberName
    private final boolean enableO_DIRECT;
    // CHECKSTYLE.ON: MemberName

    public static final String LOGFILEEXTENSION = ".txlog";

    private volatile boolean closed = false;
    private volatile boolean failed = false;
    private volatile boolean needsSync = false;
    /**
     * Serializes the fsyncs of this log, whatever thread runs them: the fsync of a batch, run by the
     * fsync thread pool (several threads with herddb.file.maxconcurrentfsyncs greater than 1), the
     * background fsync and the fsync of a file being closed. A failed fsync marks the log as failed
     * before releasing it: the operating system reports a write-back error only once, so an fsync
     * running after a failed one may succeed although data written before it has been lost, and the
     * batch it was run for must not be acknowledged (see SyncTask). Were two fsyncs to overlap, the
     * later could succeed, and its batch be acknowledged, before the earlier one had failed the log.
     */
    private final Object fsyncLock = new Object();
    /**
     * Set when the writer thread has exited: an entry enqueued afterwards would never be written.
     */
    private volatile boolean spoolExited = false;

    static final byte ZERO_PADDING = 0;
    static final byte ENTRY_START = 13;
    static final byte ENTRY_END = 25;

    void backgroundSync() {
        if (needsSync) {
            try {
                getWriter().sync(true);
                deferredSyncs.inc();
                needsSync = false;
            } catch (Throwable t) {
                // the entries written since the last fsync may be lost: they have already been
                // acknowledged, the log cannot go on as if nothing happened
                markFailed("error background fsync", t);
            }
        }
    }

    /**
     * Fails this log for good: no entry is written after a failure, since the failed write may have
     * left a partial entry in the file, and every waiting write is completed exceptionally. Recovery
     * reads the entries up to the failure, and the tablespace restarts from there.
     */
    private void markFailed(String reason, Throwable cause) {
        if (!failed) {
            failed = true;
            LOGGER.log(Level.SEVERE, "commit log on " + logDirectory + " failed for good: " + reason, cause);
        }
    }

    private LogNotAvailableException failedLogError() {
        return new LogNotAvailableException("file commit log is failed");
    }

    class CommitFileWriter implements AutoCloseable {

        final long ledgerId;
        long sequenceNumber;

        final Path filename;
        final FileChannel channel;
        final ExtendedDataOutputStream out;
        /**
         * The stream under {@link #out} in O_DIRECT mode, null otherwise: its direct buffer must be
         * released even when the file is closed without writing what is buffered.
         */
        private final ODirectFileOutputStream odirect;
        /**
         * Set once every write to this file has been flushed and fsync'd and the file has been closed:
         * an fsync still pending in another thread then finds the channel closed and can ignore it.
         * Never set when the file is closed without a successful fsync.
         */
        volatile boolean writerClosed;

        private CommitFileWriter(long ledgerId, long sequenceNumber) throws IOException {
            this.ledgerId = ledgerId;
            this.sequenceNumber = sequenceNumber;

            filename = logDirectory.resolve(String.format("%016x", ledgerId) + LOGFILEEXTENSION).toAbsolutePath();
            // in case of IOException the stream is not opened, not need to close it
            if (enableO_DIRECT) {
                Files.createFile(filename);
                LOGGER.log(Level.FINE, "opening (O_DIRECT) new file {0} for tablespace {1}", new Object[]{filename, tableSpaceName});
                // in O_DIRECT mode we have to call flush() and this will
                // eventually write all data to disks, adding some padding of zeroes
                // because in O_DIRECT mode you can only write fixed length blocks
                // of data
                // fsync is quite redudant, but having separated code paths
                // will make code tricker to understand.
                // so in O_DIRECT mode flush() ~ fsync()
                ODirectFileOutputStream oo = new ODirectFileOutputStream(filename);
                this.odirect = oo;
                this.channel = oo.getFc();
                this.out = new ExtendedDataOutputStream(oo);
            } else {
                LOGGER.log(Level.FINE, "opening (no O_DIRECT) new file {0} for tablespace {1}", new Object[]{filename, tableSpaceName});
                this.odirect = null;
                this.channel = FileChannel.open(filename,
                        StandardOpenOption.WRITE, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);

                this.out = new ExtendedDataOutputStream(new SimpleBufferedOutputStream(Channels.newOutputStream(this.channel)));
            }
            writtenBytes = 0;
        }

        private int writeEntry(long seqnumber, LogEntry entry) throws IOException {
            this.out.writeByte(ENTRY_START);
            this.out.writeLong(seqnumber);
            int written = entry.serialize(out);
            this.out.writeByte(ENTRY_END);
            int entrySize = (1 + 8 + written + 1);
            writtenBytes += entrySize;

            if (!requireSync) {
                needsSync = true;
            }

            return entrySize;
        }

        public void flush() throws IOException {
            this.out.flush();
        }

        public void sync() throws IOException {
            sync(false);
        }

        public void sync(boolean force) throws IOException {

            if (!force && !requireSync) {
                return;
            }
            synchronized (fsyncLock) {
                long now = System.nanoTime();
                try {
                    SystemInstrumentation.instrumentationPoint("fileCommitLogFsync");
                    /* We don't need to flush file metadatas, flush just data! */
                    this.channel.force(false);
                } catch (ClosedChannelException closed) {
                    if (!writerClosed) {
                        markFailed("fsync failed", closed);
                        throw closed;
                    }
                } catch (IOException | RuntimeException | Error err) {
                    // marked before releasing the lock, see fsyncLock
                    markFailed("fsync failed", err);
                    throw err;
                }
                final long time = System.nanoTime() - now;
                statsFsyncTime.registerSuccessfulEvent(time, TimeUnit.NANOSECONDS);
            }
        }

        /**
         * Closes the file without writing what is still buffered: after a failure the buffer may hold
         * a partial entry, or data already partially written.
         */
        void abort() throws LogNotAvailableException {
            // writerClosed stays false: a pending fsync finding the channel closed must fail, since
            // nothing guarantees that its entries reached the disk
            try {
                release();
            } catch (IOException err) {
                throw new LogNotAvailableException(err);
            }
        }

        /**
         * Closes the file and releases the buffers of the writer without writing anything.
         */
        private void release() throws IOException {
            if (odirect != null) {
                // closes the channel too
                odirect.abort();
            } else {
                channel.close();
            }
        }

        @Override
        public void close() throws LogNotAvailableException {
            boolean synced = false;
            try {
                out.flush();
                sync();
                synced = true;
            } catch (IOException | RuntimeException err) {
                // the entries waiting for an fsync of this file may not be on disk
                markFailed("cannot flush the log file " + filename + " while closing it", err);
                throw new LogNotAvailableException(err);
            } finally {
                try {
                    if (synced) {
                        // every write has been fsync'd: fsyncs still pending in another thread may
                        // ignore the closed channel
                        writerClosed = true;
                        out.close();
                        channel.close();
                    } else {
                        release();
                    }
                } catch (IOException err) {
                    throw new LogNotAvailableException(err);
                }
            }
        }
    }

    public static final class LogEntryWithSequenceNumber {

        public final LogSequenceNumber logSequenceNumber;
        public final LogEntry entry;

        public LogEntryWithSequenceNumber(LogSequenceNumber logSequenceNumber, LogEntry entry) {
            this.logSequenceNumber = logSequenceNumber;
            this.entry = entry;
        }

        @Override
        public String toString() {
            StringBuilder builder = new StringBuilder();
            builder.append("LogEntryWithSequenceNumber [logSequenceNumber=").append(logSequenceNumber)
                    .append(", entry=").append(entry).append("]");
            return builder.toString();
        }

    }

    public static class CommitFileReader implements AutoCloseable {

        final ExtendedDataInputStream in;
        final long ledgerId;

        private CommitFileReader(ExtendedDataInputStream in, long ledgerId) {
            this.in = in;
            this.ledgerId = ledgerId;
        }

        public static CommitFileReader openForDescribeRawfile(Path filename) throws IOException {
            ExtendedDataInputStream in = new ExtendedDataInputStream(
                    new BufferedInputStream(Files.newInputStream(filename, StandardOpenOption.READ), 64 * 1024));
            String lastPath = (filename.getFileName() + "").replace(LOGFILEEXTENSION, "");
            long ledgerId;
            try {
                ledgerId = Long.valueOf(lastPath, 16);
            } catch (NumberFormatException err) {
                ledgerId = 0;
            }
            return new CommitFileReader(in, ledgerId);
        }

        private CommitFileReader(Path logDirectory, long ledgerId) throws IOException {
            this.ledgerId = ledgerId;
            Path filename = logDirectory.resolve(String.format("%016x", ledgerId) + LOGFILEEXTENSION);
            // in case of IOException the stream is not opened, not need to close it
            this.in = new ExtendedDataInputStream(new BufferedInputStream(Files.newInputStream(filename, StandardOpenOption.READ), 64 * 1024));
        }

        public LogEntryWithSequenceNumber nextEntry() throws IOException {
            byte entryStart;
            try {
                try {
                    entryStart = in.readByte();
                } catch (EOFException completeFileFinished) {
                    return null;
                }
                // skip zeros due to padding if using pre-allocation or O_DIRECT
                while (entryStart == ZERO_PADDING) {
                    try {
                        entryStart = in.readByte();
                    } catch (EOFException completeFileFinished) {
                        return null;
                    }
                }
                if (entryStart != ENTRY_START) {
                    throw new IOException("corrupted txlog file");
                }
                long seqNumber = this.in.readLong();
                LogEntry edit = LogEntry.deserialize(this.in);
                int entryEnd = this.in.readByte();
                if (entryEnd != ENTRY_END) {
                    throw new IOException("corrupted txlog file, found a " + entryEnd + " instead of magic '" + ENTRY_END + "'");
                }
                return new LogEntryWithSequenceNumber(new LogSequenceNumber(ledgerId, seqNumber), edit);
            } catch (EOFException truncatedLog) {
                // if we hit EOF the entry has not been written, and so not acked, we can ignore it and say that the file is finished
                // it is important that this is the last file in the set
                LOGGER.log(Level.SEVERE, "found unfinished entry in file " + this.ledgerId + ". entry was not acked. ignoring " + truncatedLog);
                return null;
            }
        }

        @Override
        public void close() throws IOException {
            in.close();
        }
    }

    private void openNewLedger() throws LogNotAvailableException {

        try {
            if (writer != null) {
                LOGGER.log(Level.FINEST, "closing actual file {0}", writer.filename);
                writer.close();
            }

            writer = new CommitFileWriter(++currentLedgerId, -1);
            newfiles.inc();

        } catch (IOException err) {
            throw new LogNotAvailableException(err);
        }
    }

    public FileCommitLog(
            Path logDirectory, String tableSpaceName,
            long maxLogFileSize, ExecutorService fsyncThreadPool, StatsLogger statslogger,
            Consumer<FileCommitLog> onClose,
            int maxUnsynchedBatchSize,
            int maxUnsynchedBatchBytes,
            int maxSyncTime,
            boolean requireSync,
            boolean enableO_DIRECT
    ) {
        this.maxUnsyncedBatchSize = maxUnsynchedBatchSize;
        this.maxUnsyncedBatchBytes = maxUnsynchedBatchBytes;
        this.maxSyncTime = TimeUnit.MILLISECONDS.toNanos(maxSyncTime);
        this.requireSync = requireSync;
        this.enableO_DIRECT = enableO_DIRECT && OpenFileUtils.isO_DIRECT_Supported();
        this.onClose = onClose;
        this.maxLogFileSize = maxLogFileSize;
        this.tableSpaceName = tableSpaceName;
        this.logDirectory = logDirectory.toAbsolutePath();
        this.spool = new Thread(new SpoolTask(), "commitlog-" + tableSpaceName);
        this.spool.setDaemon(true);
        this.statsFsyncTime = statslogger.getOpStatsLogger("fsync");
        this.statsEntryLatency = statslogger.getOpStatsLogger("entryLatency");
        this.statsEntrySyncLatency = statslogger.getOpStatsLogger("entrySyncLatency");
        this.syncSize = statslogger.getOpStatsLogger("syncBatchSize");
        this.syncBytes = statslogger.getOpStatsLogger("syncBatchBytes");
        this.deferredSyncs = statslogger.getCounter("deferredSyncs");
        this.newfiles = statslogger.getCounter("newfiles");
        statslogger.registerGauge("queuesize", new Gauge<Integer>() {
            @Override
            public Integer getDefaultValue() {
                return 0;
            }

            @Override
            public Integer getSample() {
                return queueSize.get();
            }

        });
        statslogger.registerGauge("pendingentries", new Gauge<Integer>() {
            @Override
            public Integer getDefaultValue() {
                return 0;
            }

            @Override
            public Integer getSample() {
                return pendingEntries.get();
            }

        });

        this.fsyncThreadPool = fsyncThreadPool;
        LOGGER.log(Level.FINE, "tablespace {2}, logdirectory: {0}, maxLogFileSize {1} bytes", new Object[]{logDirectory, maxLogFileSize, tableSpaceName});
    }

    private class SyncTask implements Runnable {

        private List<LogEntryHolderFuture> syncNeeded;

        private final int unsyncedCount;
        private final long unsyncedBytes;

        public SyncTask(List<LogEntryHolderFuture> syncNeeded, int unsyncedCount, long unsyncedBytes) {
            super();
            this.syncNeeded = syncNeeded;
            this.unsyncedBytes = unsyncedBytes;
            this.unsyncedCount = unsyncedCount;
        }

        @Override
        public void run() {
            long now = System.currentTimeMillis();
            try {
                synch();
                if (failed) {
                    // the log failed before this fsync completed: an fsync, or a write, issued earlier
                    // failed, and the operating system reports an fsync error only once, so the success
                    // of this one proves nothing about the entries of this batch. The fsyncs of a log
                    // never overlap and a failed one marks the log as failed before the next one
                    // starts, whichever thread runs it, see fsyncLock
                    throw failedLogError();
                }

                syncSize.registerSuccessfulValue(unsyncedCount);
                syncBytes.registerSuccessfulValue(unsyncedBytes);

                for (LogEntryHolderFuture e : syncNeeded) {
                    statsEntrySyncLatency.registerSuccessfulEvent(now - e.timestamp, TimeUnit.MILLISECONDS);
                    e.syncDone();
                }
                syncNeeded = null;
            } catch (Throwable t) {
                markFailed("fsync failed", t);

                for (LogEntryHolderFuture e : syncNeeded) {
                    statsEntrySyncLatency.registerFailedEvent(now - e.timestamp, TimeUnit.MILLISECONDS);
                    // whether these entries reached the disk is unknown
                    e.fail(new LogNotAvailableException(t));
                }
            }
        }

    }

    private class SpoolTask implements Runnable {

        @Override
        public void run() {
            // entries written but waiting for the fsync of their batch
            List<LogEntryHolderFuture> syncNeeded = new ArrayList<>();
            try {
                openNewLedger();
                long unsyncedBytes = 0;
                int unsyncedCount = 0;
                while (!closed || !writeQueue.isEmpty()) {
                    LogEntryHolderFuture entry = writeQueue.poll(maxSyncTime, TimeUnit.NANOSECONDS);
                    if (entry != null && entry.entry == null) {
                        // force close placeholder
                        break;
                    }
                    if (entry != null) {
                        queueSize.decrementAndGet();
                    }
                    if (failed) {
                        // failed by another thread (fsync, background fsync): nothing more is written
                        if (entry != null) {
                            entry.fail(failedLogError());
                        }
                        throw failedLogError();
                    }
                    boolean timedOut = false;
                    if (entry != null) {
                        int size = writeEntry(entry);

                        ++unsyncedCount;
                        unsyncedBytes += size;

                        if (entry.sync) {
                            syncNeeded.add(entry);
                        }

                    } else {
                        timedOut = true;
                    }
                    if (timedOut || unsyncedCount >= maxUnsyncedBatchSize || unsyncedBytes >= maxUnsyncedBatchBytes) {

                        /* Don't flush if there is nothing */
                        if (unsyncedCount > 0) {

                            flush();

                            if (!syncNeeded.isEmpty()) {
                                SyncTask syncTask = new SyncTask(syncNeeded, unsyncedCount, unsyncedBytes);
                                syncNeeded = new ArrayList<>();
                                fsyncThreadPool.submit(syncTask);
                            }

                            unsyncedCount = 0;
                            unsyncedBytes = 0L;
                        }

                    }
                }

                /* Don't flush if there is nothing */
                if (unsyncedCount > 0) {
                    LOGGER.log(Level.INFO, "flushing last {0} entries", unsyncedCount);

                    flush();

                    /* Don't synch if there is nothing */
                    if (!syncNeeded.isEmpty()) {
                        LOGGER.log(Level.INFO, "synching last {0} entries", unsyncedCount);
                        SyncTask syncTask = new SyncTask(syncNeeded, unsyncedCount, unsyncedBytes);
                        syncNeeded = new ArrayList<>();
                        syncTask.run();
                    }

                }

            } catch (Throwable t) {
                // a RuntimeException too (serializing an entry): this thread must never die silently,
                // leaving every later write waiting forever
                markFailed("general commit log failure", t);
                for (LogEntryHolderFuture e : syncNeeded) {
                    e.fail(new LogNotAvailableException(t));
                }
            } finally {
                spoolExited = true;
                // the entries still queued will never be written: those enqueued from now on are
                // completed by log() itself
                LogEntryHolderFuture e;
                while ((e = writeQueue.poll()) != null) {
                    if (e.entry != null) {
                        queueSize.decrementAndGet();
                        e.fail(failed ? failedLogError() : new LogNotAvailableException("file commit log is closed"));
                    }
                }
            }
        }
    }

    private class LogEntryHolderFuture {

        final CompletableFuture<LogSequenceNumber> ack = new CompletableFuture<>();
        final LogEntry entry;
        final long timestamp;
        volatile LogSequenceNumber sequenceNumber;
        volatile Throwable error;
        final boolean sync;
        private final AtomicBoolean completed = new AtomicBoolean();

        public LogEntryHolderFuture(LogEntry entry, boolean synch) {
            if (entry == null) {
                // handle force close
                this.entry = null;
                this.timestamp = System.currentTimeMillis();
            } else {
                this.entry = entry;
                this.timestamp = entry.timestamp;
            }
            this.sync = synch;

        }

        /**
         * Completes the write exceptionally, whether or not it was written; it has no effect if the
         * write has already been completed.
         */
        public void fail(Throwable error) {
            if (this.error == null) {
                this.error = error;
            }
            complete();
        }

        public void done(LogSequenceNumber sequenceNumber) {
            this.sequenceNumber = sequenceNumber;
            if (!sync) {
                complete();
            }
        }

        private void syncDone() {
            complete();
        }

        private void complete() {
            if (!completed.compareAndSet(false, true)) {
                return;
            }
            pendingEntries.decrementAndGet();
            Throwable error = this.error;
            LogSequenceNumber sequenceNumber = this.sequenceNumber;
            if (error != null) {
                ack.completeExceptionally(error);
            } else if (sequenceNumber == null) {
                ack.completeExceptionally(new IllegalStateException("entry completed without being written"));
            } else {
                ack.complete(sequenceNumber);
            }
        }

    }

    /**
     * Writes an entry. On any failure, a RuntimeException serializing the entry included, the entry is
     * completed exceptionally and the log is failed for good: the entry may have been written
     * partially, and nothing must follow it in the file.
     */
    private int writeEntry(LogEntryHolderFuture entry) throws LogNotAvailableException {
        try {
            CommitFileWriter writer = this.writer;

            if (writer == null) {
                throw new IOException("not yet writable");
            }

            long newSequenceNumber = ++writer.sequenceNumber;
            int written = writer.writeEntry(newSequenceNumber, entry.entry);

            if (writtenBytes > maxLogFileSize) {
                openNewLedger();
            }

            entry.done(new LogSequenceNumber(writer.ledgerId, newSequenceNumber));
            statsEntryLatency.registerSuccessfulEvent(System.currentTimeMillis() - entry.timestamp, TimeUnit.MILLISECONDS);

            return written;
        } catch (Throwable err) {
            markFailed("cannot write an entry", err);
            entry.fail(err);

            statsEntryLatency.registerFailedEvent(System.currentTimeMillis() - entry.timestamp, TimeUnit.MILLISECONDS);
            throw new LogNotAvailableException(err);
        }
    }

    private void flush() throws IOException {
        CommitFileWriter _writer = writer;
        if (_writer == null) {
            return;
        }
        _writer.flush();
    }

    private void synch() throws IOException {
        CommitFileWriter _writer = writer;
        if (_writer == null) {
            return;
        }
        _writer.sync();
    }

    public int getQueueSize() {
        return queueSize.get();
    }

    @Override
    public CommitLogResult log(LogEntry edit, boolean sync) throws LogNotAvailableException {
        if (failed) {
            throw new LogNotAvailableException("file commit log is failed");
        }
        boolean hasListeners = isHasListeners();
        if (hasListeners) {
            sync = true;
        }
        if (LOGGER.isLoggable(Level.FINEST)) {
            LOGGER.log(Level.FINEST, "log {0}", edit);
        }
        LogEntryHolderFuture future = new LogEntryHolderFuture(edit, sync);
        try {
            queueSize.incrementAndGet();
            pendingEntries.incrementAndGet();
            writeQueue.put(future);
            // the writer thread may have failed, or exited, after the check above: an entry it will
            // never take must be completed here, otherwise its writer would wait forever
            if ((failed || spoolExited) && writeQueue.remove(future)) {
                queueSize.decrementAndGet();
                future.fail(failed ? failedLogError() : new LogNotAvailableException("file commit log is closed"));
            }
            if (!sync) {
                return new CommitLogResult(future.ack, false /* deferred */, false);
            } else {
                if (hasListeners) {
                    future.ack.thenAccept((pos) -> {
                        notifyListeners(pos, edit);
                    });
                }
                return new CommitLogResult(future.ack, false /* deferred */, true);
            }
        } catch (InterruptedException err) {
            Thread.currentThread().interrupt();
            throw new LogNotAvailableException(err);
        }

    }

    @Override
    public void recovery(LogSequenceNumber snapshotSequenceNumber, BiConsumer<LogSequenceNumber, LogEntry> consumer, boolean fencing) throws LogNotAvailableException {
        LOGGER.log(Level.INFO, "recovery {1}, snapshotSequenceNumber: {0}", new Object[]{snapshotSequenceNumber, tableSpaceName});
        // no lock is needed, we are at boot time
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(logDirectory)) {
            List<Path> names = new ArrayList<>();
            for (Path path : stream) {
                if (Files.isRegularFile(path)
                        && (path.getFileName() + "").endsWith(LOGFILEEXTENSION)) {
                    names.add(path);
                }
            }
            names.sort(Comparator.comparing(Path::toString));

            long offset = -1;
            for (Path p : names) {
                LOGGER.log(Level.INFO, "tablespace {1}, logfile is {0}", new Object[]{p.toAbsolutePath(), tableSpaceName});

                String name = (p.getFileName() + "").replace(LOGFILEEXTENSION, "");
                long ledgerId = Long.parseLong(name, 16);

                currentLedgerId = Math.max(currentLedgerId, ledgerId);
                offset = -1;

                try (CommitFileReader reader = new CommitFileReader(logDirectory, ledgerId)) {
                    LogEntryWithSequenceNumber n = reader.nextEntry();
                    while (n != null) {
                        offset = n.logSequenceNumber.offset;
                        if (n.logSequenceNumber.after(snapshotSequenceNumber)) {
                            LOGGER.log(Level.FINE, "RECOVER ENTRY {0}, {1}", new Object[]{n.logSequenceNumber, n.entry});
                            consumer.accept(n.logSequenceNumber, n.entry);
                        } else {
                            LOGGER.log(Level.FINE, "SKIP ENTRY {0}, {1}", new Object[]{n.logSequenceNumber, n.entry});
                        }
                        n = reader.nextEntry();
                    }
                }
            }

            recoveredLogSequence = new LogSequenceNumber(currentLedgerId, offset);

            LOGGER.log(Level.INFO, "Tablespace {1}, max ledgerId is {0}", new Object[]{currentLedgerId, tableSpaceName});
        } catch (IOException | RuntimeException err) {
            failed = true;
            throw new LogNotAvailableException(err);
        }

    }

    @Override
    public void dropOldLedgers(LogSequenceNumber lastCheckPointSequenceNumber) throws LogNotAvailableException {
        LOGGER.log(Level.SEVERE, "dropOldLedgers {2} lastCheckPointSequenceNumber: {0}, currentLedgerId: {1}",
                new Object[]{lastCheckPointSequenceNumber, currentLedgerId, tableSpaceName});

        try (DirectoryStream<Path> stream = Files.newDirectoryStream(logDirectory)) {
            List<Path> names = new ArrayList<>();
            for (Path path : stream) {
                if (Files.isRegularFile(path)
                        && (path.getFileName() + "").endsWith(LOGFILEEXTENSION)) {
                    names.add(path);
                }
            }

            names.sort(Comparator.comparing(Path::toString));

            final Path last = names.isEmpty() ? null : names.get(names.size() - 1);

            int count = 0;

            long ledgerLimit = Math.min(lastCheckPointSequenceNumber.ledgerId, currentLedgerId);

            for (Path path : names) {
                boolean lastFile = path.equals(last);

                String name = (path.getFileName() + "").replace(LOGFILEEXTENSION, "");
                try {
                    long ledgerId = Long.parseLong(name, 16);

                    if (!lastFile && ledgerId < ledgerLimit) {
                        LOGGER.log(Level.SEVERE, "deleting logfile {0} for ledger {1}", new Object[]{path.toAbsolutePath(), ledgerId});
                        try {
                            Files.delete(path);
                        } catch (IOException errorDelete) {
                            LOGGER.log(Level.SEVERE, "fatal error while deleting file " + path, errorDelete);
                            throw new LogNotAvailableException(errorDelete);
                        }
                        ++count;
                    }
                } catch (NumberFormatException notValid) {
                }
            }

            LOGGER.log(Level.SEVERE, "Deleted logfiles: {0}", count);
        } catch (IOException err) {
            failed = true;
            throw new LogNotAvailableException(err);
        }
    }

    @Override
    public void startWriting(int expectedReplicaCount) throws LogNotAvailableException {
        ensureDirectories();
        this.spool.start();
    }

    private void ensureDirectories() throws LogNotAvailableException {
        try {
            if (!Files.isDirectory(logDirectory)) {
                LOGGER.log(Level.INFO, "directory {0} does not exist. creating", logDirectory);
                Files.createDirectories(logDirectory);
            }
        } catch (IOException err) {
            failed = true;
            throw new LogNotAvailableException(err);
        }
    }

    @Override
    public void close() throws LogNotAvailableException {
        closed = true;
        onClose.accept(this);

        try {
            if (writeQueue.isEmpty()) {
                writeQueue.add(new LogEntryHolderFuture(null, false));
            }
            spool.join();
        } catch (InterruptedException err) {
            Thread.currentThread().interrupt();
            throw new LogNotAvailableException(err);
        }
        if (writer != null) {
            if (failed) {
                writer.abort();
            } else {
                writer.close();
            }
        }
    }

    @Override
    public boolean isClosed() {
        return closed;
    }

    @Override
    public boolean isFailed() {
        return failed;
    }

    @Override
    public void clear() throws LogNotAvailableException {
        try {
            FileUtils.cleanDirectory(logDirectory);
        } catch (IOException err) {
            throw new LogNotAvailableException(err);
        }
    }

    CommitFileWriter getWriter() {
        return writer;
    }

    @Override
    public LogSequenceNumber getLastSequenceNumber() {
        final CommitFileWriter _writer = this.writer;
        if (_writer == null) {
            return (recoveredLogSequence == null) ? new LogSequenceNumber(currentLedgerId, -1) : recoveredLogSequence;
        } else {
            return new LogSequenceNumber(_writer.ledgerId, _writer.sequenceNumber);
        }
    }

}
