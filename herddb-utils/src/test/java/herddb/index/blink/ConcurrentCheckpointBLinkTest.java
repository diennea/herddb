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

package herddb.index.blink;

import herddb.core.ClockProPolicy;
import herddb.core.Page;
import herddb.core.PageReplacementPolicy;
import herddb.index.blink.BLink.SizeEvaluator;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.StampedLock;
import org.junit.Assert;
import org.junit.Test;

/**
 * Tests on concurcurrent checkpoint
 */
public class ConcurrentCheckpointBLinkTest {

    static final class LongSizeEvaluator implements SizeEvaluator<Long, Long> {

        public static final SizeEvaluator<Long, Long> INSTANCE = new LongSizeEvaluator();

        @Override
        public long evaluateKey(Long key) {
            return Long.BYTES;
        }

        @Override
        public long evaluateValue(Long value) {
            return Long.BYTES;
        }

        @Override
        public long evaluateAll(Long key, Long value) {
            return evaluateKey(key) + evaluateValue(value);
        }

        private static final Long INFINITY = Long.MAX_VALUE;

        @Override
        public Long getPosiviveInfinityKey() {
            return INFINITY;
        }

    }

    private static class Reporter {

        private final long intervalMS;

        private long start = -1L;
        private long nextReport = -1L;

        public Reporter(long interval, TimeUnit unit) {
            super();
            this.intervalMS = unit.toMillis(interval);
        }

        public void start() {
            start = System.currentTimeMillis();
            nextReport = start + intervalMS;
        }

        public Timings report() {

            long now = System.currentTimeMillis();

            if (now >= nextReport) {
                long elapsed = now - (nextReport - intervalMS);
                nextReport = now + intervalMS;

                return new Timings(now - start, elapsed);
            }

            return null;

        }

    }

    public static final class Timings {

        private final long totalTime;
        private final long reportTime;

        public Timings(long totalTime, long reportTime) {
            super();
            this.totalTime = totalTime;
            this.reportTime = reportTime;
        }

        public long getTotalTime() {
            return totalTime;
        }

        public long getReportTime() {
            return reportTime;
        }

    }

    /**
     * Insert new data booking "blocks"
     */
    private static class Writer implements Callable<Long> {

        private final BLink<Long, Long> blink;
        private final boolean debug;
        private final AtomicLong nextKeyBlock;
        private final long keyBlocks;
        private final long keyBlockSize;
        private final long startKey;
        private final BlockingQueue<Long> insertedBlocks;
        private final StampedLock checkpointLock;
        private final CyclicBarrier startBarrier;

        private final Reporter reporter;

        public Writer(
                BLink<Long, Long> blink, boolean debug, AtomicLong nextKeyBlock, long keyBlocks, long keyBlockSize,
                long startKey, BlockingQueue<Long> insertedBlocks, StampedLock checkpointLock,
                CyclicBarrier startBarrier
        ) {
            super();
            this.blink = blink;
            this.debug = debug;
            this.nextKeyBlock = nextKeyBlock;
            this.keyBlocks = keyBlocks;
            this.keyBlockSize = keyBlockSize;
            this.startKey = startKey;
            this.insertedBlocks = insertedBlocks;
            this.checkpointLock = checkpointLock;
            this.startBarrier = startBarrier;
            this.reporter = new Reporter(1, TimeUnit.SECONDS);
        }

        @Override
        public Long call() throws Exception {

            /* Await other thread startup */
            startBarrier.await(10, TimeUnit.SECONDS);

            long tid = Thread.currentThread().getId();

            long inserted = 0;
            long keyBlock;

            reporter.start();

            try {
                while ((keyBlock = nextKeyBlock.getAndIncrement()) < keyBlocks) {

                    long startBlockKey = keyBlock * keyBlockSize + startKey;
                    long maxBlockKey = startBlockKey + keyBlockSize;

                    if (debug) {
                        System.out.printf("[TID %3d] Write   from %3d to %3d block %3d\n", tid, startBlockKey, maxBlockKey, keyBlock);
                    }

                    for (long key = startBlockKey; key < maxBlockKey; ++key) {

                        long stamp = checkpointLock.readLockInterruptibly();
                        try {

                            Long lkey = key;
                            blink.insert(lkey, lkey);

                            ++inserted;

                            Timings timings = reporter.report();
                            if (timings != null) {
                                System.out.printf("[TID %3d] Inserted     %8d in %7d ms (%4d ms)\n", tid, inserted, timings.getTotalTime(), timings.getReportTime());
                            }

                            if (Thread.interrupted()) {
                                throw new InterruptedException();
                            }

                        } finally {
                            checkpointLock.unlockRead(stamp);
                        }
                    }

                    insertedBlocks.add(keyBlock);

                }

            } catch (InterruptedException e) {

                return inserted;

            } catch (Exception e) {

                /*
                 * Fast print exception (still show the exception even if the future.get won't be invoked due to
                 * some deadlock)
                 */
                e.printStackTrace();
                throw e;

            }

            return inserted;
        }

    }

    /**
     * Delete data "blocks"
     */
    private static class Deleter implements Callable<Long> {

        private final BLink<Long, Long> blink;
        private final boolean debug;
        private final AtomicLong deletingBlocks;
        private final AtomicLong deletedBlocks;
        private final long keyBlocks;
        private final long keyBlockSize;
        private final long startKey;
        private final BlockingQueue<Long> insertedBlocks;
        private final StampedLock checkpointLock;
        private final CyclicBarrier startBarrier;

        private final Reporter reporter;

        public Deleter(
                BLink<Long, Long> blink, boolean debug, AtomicLong deletingBlocks, AtomicLong deletedBlocks, long keyBlocks,
                long keyBlockSize, long startKey, BlockingQueue<Long> insertedBlocks, StampedLock checkpointLock,
                CyclicBarrier startBarrier
        ) {
            super();
            this.blink = blink;
            this.debug = debug;
            this.deletingBlocks = deletingBlocks;
            this.deletedBlocks = deletedBlocks;
            this.keyBlocks = keyBlocks;
            this.keyBlockSize = keyBlockSize;
            this.startKey = startKey;
            this.insertedBlocks = insertedBlocks;
            this.checkpointLock = checkpointLock;
            this.startBarrier = startBarrier;
            this.reporter = new Reporter(1, TimeUnit.SECONDS);
        }

        @Override
        public Long call() throws Exception {

            /* Await other thread startup */
            startBarrier.await(10, TimeUnit.SECONDS);

            long tid = Thread.currentThread().getId();

            long deleted = 0;

            reporter.start();

            try {

                while (deletingBlocks.getAndIncrement() < keyBlocks) {

                    Long keyBlock = insertedBlocks.take();

                    long startBlockKey = keyBlock * keyBlockSize + startKey;
                    long maxBlockKey = startBlockKey + keyBlockSize;

                    if (debug) {
                        System.out.printf("[TID %3d] Delete  from %3d to %3d block %3d\n", tid, startBlockKey, maxBlockKey, keyBlock);
                    }

                    for (long key = startBlockKey; key < maxBlockKey; ++key) {

                        long stamp = checkpointLock.readLockInterruptibly();
                        try {

                            blink.delete(key);

                            ++deleted;

                            Timings timings = reporter.report();
                            if (timings != null) {
                                System.out.printf("[TID %3d] Deleted      %8d in %7d ms (%4d ms)\n", tid, deleted, timings.getTotalTime(), timings.getReportTime());
                            }

                            if (Thread.interrupted()) {
                                throw new InterruptedException();
                            }

                        } finally {
                            checkpointLock.unlockRead(stamp);
                        }
                    }

                    deletedBlocks.incrementAndGet();
                }

            } catch (InterruptedException e) {

                return deleted;

            } catch (Exception e) {

                /*
                 * Fast print exception (still show the exception even if the future.get won't be invoked due to
                 * some deadlock)
                 */
                e.printStackTrace();
                throw e;

            }


            return deleted;
        }

    }

    /**
     * Read data
     */
    private static class Reader implements Callable<Long> {

        private final BLink<Long, Long> blink;
        private final boolean debug;
        private final AtomicBoolean stop;
        private final AtomicLong insertedBlocks;
        private final AtomicLong deletedBlocks;
        private final long keyBlockSize;
        private final long startKey;
        private final CyclicBarrier startBarrier;

        private final Reporter reporter;

        public Reader(BLink<Long, Long> blink, boolean debug, AtomicBoolean stop, AtomicLong insertedBlocks, AtomicLong deletedBlocks, long keyBlockSize, long startKey, CyclicBarrier startBarrier) {
            super();
            this.blink = blink;
            this.debug = debug;
            this.stop = stop;
            this.insertedBlocks = insertedBlocks;
            this.deletedBlocks = deletedBlocks;
            this.keyBlockSize = keyBlockSize;
            this.startKey = startKey;
            this.startBarrier = startBarrier;
            this.reporter = new Reporter(1, TimeUnit.SECONDS);
        }

        @Override
        public Long call() throws Exception {

            /* Await other thread startup */
            startBarrier.await(10, TimeUnit.SECONDS);

            long tid = Thread.currentThread().getId();

            long searches = 0;

            reporter.start();

            try {

                while (!stop.get()) {

                    long maxInsertedBlock = insertedBlocks.get();
                    long countDeletedBlock = deletedBlocks.get();

                    long endSearchKey = maxInsertedBlock * keyBlockSize + startKey;
                    long startSearchKey = countDeletedBlock * keyBlockSize + startKey;


                    if (endSearchKey != startSearchKey) {

                        if (debug) {
                            System.out.printf("[TID %3d] Read    from %3d to %3d max inserted block %3d deleted blocks %3d\n", tid, startSearchKey, endSearchKey, maxInsertedBlock, countDeletedBlock);
                        }

                        if (Thread.interrupted()) {
                            throw new InterruptedException();
                        }

                        for (long key = endSearchKey - 1L; key >= startSearchKey; --key) {

                            Long lkey = key;
                            Long found = blink.search(lkey);

                            if (found != null) {
                                Assert.assertEquals(lkey, found);
                            }

                            ++searches;

                            Timings timings = reporter.report();
                            if (timings != null) {
                                System.out.printf("[TID %3d] Read         %8d in %7d ms (%4d ms)\n", tid, searches, timings.getTotalTime(), timings.getReportTime());
                            }

                        }
                    }

                    if (Thread.interrupted()) {
                        return searches;
                    }

                }

            } catch (Exception e) {

                /*
                 * Fast print exception (still show the exception even if the future.get won't be invoked due to
                 * some deadlock)
                 */
                e.printStackTrace();
                throw e;

            }

            return searches;
        }

    }

    /**
     * Checkpoint BLink
     */
    private static class Checkpointer implements Callable<Long> {

        private final BLink<Long, Long> blink;
        private final boolean debug;
        private final AtomicBoolean stop;
        private final StampedLock checkpointLock;
        private final CyclicBarrier startBarrier;

        private final Reporter reporter;

        public Checkpointer(BLink<Long, Long> blink, boolean debug, AtomicBoolean stop, StampedLock checkpointLock, CyclicBarrier startBarrier) {
            super();
            this.blink = blink;
            this.debug = debug;
            this.stop = stop;
            this.checkpointLock = checkpointLock;
            this.startBarrier = startBarrier;
            this.reporter = new Reporter(1, TimeUnit.SECONDS);
        }

        @Override
        public Long call() throws Exception {

            /* Await other thread startup */
            startBarrier.await(10, TimeUnit.SECONDS);

            long tid = Thread.currentThread().getId();

            long checkpoints = 0;
            long checkStart;

            reporter.start();

            while (!stop.get()) {

                try {

                    long stamp = checkpointLock.writeLockInterruptibly();
                    try {

                        if (debug) {
                            System.out.printf("[TID %3d] Checkpoint   %3d\n", tid, checkpoints);
                        }
                        checkStart = System.currentTimeMillis();

                        blink.checkpoint();
                        ++checkpoints;

                        if (debug) {
                            System.out.printf("[TID %3d] Checkpoint   %3d in %3d ms\n", tid, checkpoints, System.currentTimeMillis() - checkStart);
                        }

                        Timings timings = reporter.report();
                        if (timings != null) {
                            System.out.printf("[TID %3d] Checkpointed %8d in %7d ms (%4d ms)\n", tid, checkpoints, timings.getTotalTime(), timings.getReportTime());
                        }

                        if (Thread.interrupted()) {
                            throw new InterruptedException();
                        }

                    } finally {
                        checkpointLock.unlockWrite(stamp);
                    }

                    Thread.yield();

                } catch (InterruptedException e) {

                    return checkpoints;

                } catch (Exception e) {

                    /*
                     * Fast print exception (still show the exception even if the future.get won't be invoked due to
                     * some deadlock)
                     */
                    e.printStackTrace();
                    throw e;

                }
            }

            return checkpoints;
        }

    }

    /**
     * A page replacement policy that lets a test simulate evictions whose unload has been decided but not yet
     * performed: {@link #evictAll()} removes every known page from the policy, exactly as the policy does when it
     * picks a victim, and keeps the victims' metadata instead of unloading them. The test then performs those
     * unloads later, the same way a thread that received the victims would, or hands a victim to the next page
     * added with {@link #victimOnNextAdd(Page.Metadata)}, as the policy does when it picks a victim to make room for
     * a page being loaded.
     */
    private static final class DeferredEvictionPolicy implements PageReplacementPolicy {

        private final PageReplacementPolicy delegate;
        private final Map<Long, Page<?>> pages = new LinkedHashMap<>();
        private Page.Metadata nextVictim;

        DeferredEvictionPolicy(PageReplacementPolicy delegate) {
            this.delegate = delegate;
        }

        /**
         * Removes the given page from the policy, as when the policy picks it as a victim, without unloading it.
         *
         * @return the victim metadata, to unload it later
         */
        Page.Metadata evict(long pageId) {
            Page<?> page = pages.get(pageId);
            Assert.assertTrue("page " + pageId + " not known to the policy", delegate.remove(page));
            return new Page.Metadata(page.owner, page.pageId);
        }

        List<Page.Metadata> evictAll() {
            List<Page.Metadata> victims = new ArrayList<>();
            for (Page<?> page : pages.values()) {
                if (delegate.remove(page)) {
                    victims.add(new Page.Metadata(page.owner, page.pageId));
                }
            }
            return victims;
        }

        @Override
        public void pageHit(Page<?> page) {
            delegate.pageHit(page);
        }

        /**
         * Makes the next {@link #add(Page)} return the given victim, whose unload is then left to the thread adding
         * the page.
         */
        void victimOnNextAdd(Page.Metadata victim) {
            nextVictim = victim;
        }

        @Override
        public Page.Metadata add(Page<?> page) {
            pages.put(page.pageId, page);
            Page.Metadata victim = delegate.add(page);
            if (nextVictim != null) {
                Assert.assertNull("the policy picked a victim of its own", victim);
                victim = nextVictim;
                nextVictim = null;
            }
            return victim;
        }

        @Override
        public boolean remove(Page<?> page) {
            return delegate.remove(page);
        }

        @Override
        public <P extends Page<?>> void remove(Collection<P> toRemove) {
            delegate.remove(toRemove);
        }

        @Override
        public int size() {
            return delegate.size();
        }

        @Override
        public int capacity() {
            return delegate.capacity();
        }

        @Override
        public void clear() {
            delegate.clear();
        }
    }

    /**
     * A deferred unload of a node that a checkpoint has already dropped, received as an eviction victim before the
     * node became empty, is ignored by {@link BLink#unload(long)}, which no longer finds the node; once the tree is
     * closed no memory is left accounted.
     */
    @Test
    public void unloadOfEvictedNodeDroppedByCheckpoint() throws Exception {

        /* Once the tree is closed no memory must remain accounted, with or without the late unloads */
        Assert.assertEquals(0, runDeleteAndCheckpoint(false));
        Assert.assertEquals(0, runDeleteAndCheckpoint(true));
    }

    /**
     * Fills a tree, deletes most of its keys so that leaves merge leaving empty nodes behind, checkpoints and
     * closes it.
     *
     * @param pendingUnloads if {@code true} every node is turned into an eviction victim right after the
     *                       inserts, and the victims are unloaded only after the checkpoint
     * @return the memory still accounted as used once the tree is closed
     */
    private static long runDeleteAndCheckpoint(boolean pendingUnloads) throws Exception {

        BLinkTest.DummyBLinkIndexDataStorage<Long, Long> storage = new BLinkTest.DummyBLinkIndexDataStorage<>();
        DeferredEvictionPolicy policy = new DeferredEvictionPolicy(new ClockProPolicy(10_000));

        BLink<Long, Long> blink = new BLink<>(2048L, LongSizeEvaluator.INSTANCE, policy, storage);
        try {

            long keys = 2000;
            long kept = 100;
            for (long key = 0; key < keys; ++key) {
                blink.insert(key, key);
            }

            /* Every node becomes an eviction victim whose unload has not been performed yet */
            List<Page.Metadata> victims = pendingUnloads ? policy.evictAll() : Collections.emptyList();
            Assert.assertEquals(pendingUnloads, !victims.isEmpty());

            for (long key = 0; key < keys - kept; ++key) {
                Assert.assertEquals(Long.valueOf(key), blink.delete(key));
            }

            /* The checkpoint drops the empty nodes */
            int nodesBeforeCheckpoint = blink.nodes();
            blink.checkpoint();
            Assert.assertTrue(blink.nodes() < nodesBeforeCheckpoint);

            /* The threads that received the victims finally unload them */
            for (Page.Metadata victim : victims) {
                victim.owner.unload(victim.pageId);
            }

            for (long key = 0; key < keys; ++key) {
                Long expected = key < keys - kept ? null : key;
                Assert.assertEquals(expected, blink.search(key));
            }

        } finally {
            blink.close();
        }

        return blink.getUsedMemory();
    }

    /**
     * A load of a node can receive from the policy, as the victim to unload in its place, a node that a checkpoint
     * has already dropped: the policy had picked it before it became empty, but the deferred eviction is handed out
     * only now. The load must ignore it, as the node has already been unloaded when it was emptied, instead of
     * failing on a node no longer known to the tree.
     * <p>
     * Every entry takes 58 bytes and a node 408 bytes more: with 1024 bytes pages the root leaf splits when it gets
     * its eleventh entry, keeping six of them, and merges with its right sibling when it is left with just one.
     * </p>
     */
    @Test
    public void loadReceivingAVictimDroppedByCheckpoint() throws Exception {

        BLinkTest.DummyBLinkIndexDataStorage<Long, Long> storage = new BLinkTest.DummyBLinkIndexDataStorage<>();
        DeferredEvictionPolicy policy = new DeferredEvictionPolicy(new ClockProPolicy(10_000));

        /*
         * Not closed in a finally block: a load failing on the victim would leave its node load lock held, and close
         * would then wait for it forever instead of letting the test fail.
         */
        BLink<Long, Long> blink = new BLink<>(1024L, LongSizeEvaluator.INSTANCE, policy, storage);

        /* The root leaf is node 1, its split allocates node 2 as its right sibling: 1..6 and 7..11 */
        for (long key = 1; key <= 11; ++key) {
            blink.insert(key, key);
        }
        final long leftNodeId = 1L;
        final long rightNodeId = 2L;

        Page.Metadata victim = policy.evict(rightNodeId);

        /* The left leaf, left with 6 only, absorbs its right sibling */
        for (long key = 1; key <= 5; ++key) {
            Assert.assertEquals(Long.valueOf(key), blink.delete(key));
        }

        /* The checkpoint drops the emptied right sibling */
        int nodesBeforeCheckpoint = blink.nodes();
        BLinkMetadata<Long> metadata = blink.checkpoint();
        Assert.assertEquals(nodesBeforeCheckpoint - 1, blink.nodes());

        /* The victim must be the dropped node, or the load below would not exercise a victim unknown to the tree */
        Assert.assertTrue("the left leaf is still in the tree", metadata.nodes.stream().anyMatch(n -> n.id == leftNodeId));
        Assert.assertTrue("the victim is no longer in the tree", metadata.nodes.stream().noneMatch(n -> n.id == victim.pageId));

        /* The left leaf is evicted and unloaded, so that the next search loads it again */
        Page.Metadata left = policy.evict(leftNodeId);
        left.owner.unload(left.pageId);

        /* Loading the left leaf, the policy hands out the old victim to unload in its place */
        policy.victimOnNextAdd(victim);
        for (long key = 1; key <= 11; ++key) {
            Assert.assertEquals(key <= 5 ? null : Long.valueOf(key), blink.search(key));
        }
        Assert.assertNull("no load received the victim", policy.nextVictim);

        blink.close();
        Assert.assertEquals("memory accounted once the tree is closed", 0, blink.getUsedMemory());
    }

    /**
     * A node emptied by a merge must be unloaded by the merge itself, even if the policy has already chosen it as an
     * eviction victim and the thread that received it has not unloaded it yet: otherwise it stays loaded and
     * accounted as used memory until that late unload, which then flushes the empty node to a new page for nothing.
     * <p>
     * Every entry takes 58 bytes and a node 408 bytes more: with 1024 bytes pages the root leaf splits when it gets
     * its eleventh entry, keeping six of them, and merges with its right sibling when it is left with just one.
     * </p>
     */
    @Test
    public void unloadOfEvictedNodeEmptiedByMerge() throws Exception {

        /* Same run without any pending eviction, as a reference */
        long[] reference = runMergeOfEvictedNode(false);
        long[] pending = runMergeOfEvictedNode(true);

        Assert.assertEquals("memory accounted after the merge", reference[0], pending[0]);
        Assert.assertEquals("memory released by the late unload of the emptied node", 0, pending[1]);
        Assert.assertEquals("pages written by the late unload of the emptied node", 0, pending[2]);
        Assert.assertEquals("memory accounted once the tree is closed", 0, pending[3]);
    }

    /**
     * Splits the root leaf, then deletes keys from the left leaf until it merges with its right sibling.
     *
     * @param pendingUnload if {@code true} the right sibling is turned into an eviction victim before the merge, and
     *                      unloaded only after it
     * @return the memory accounted after the merge, the memory released and the pages written by the late unload,
     * and the memory still accounted once the tree is closed
     */
    private static long[] runMergeOfEvictedNode(boolean pendingUnload) throws Exception {

        BLinkTest.DummyBLinkIndexDataStorage<Long, Long> storage = new BLinkTest.DummyBLinkIndexDataStorage<>();
        DeferredEvictionPolicy policy = new DeferredEvictionPolicy(new ClockProPolicy(10_000));

        long[] result = new long[4];
        BLink<Long, Long> blink = new BLink<>(1024L, LongSizeEvaluator.INSTANCE, policy, storage);
        try {

            /* The root leaf is node 1, its split allocates node 2 as its right sibling: 1..6 and 7..11 */
            for (long key = 1; key <= 11; ++key) {
                blink.insert(key, key);
            }
            final long rightNodeId = 2L;

            Page.Metadata victim = pendingUnload ? policy.evict(rightNodeId) : null;

            /* The left leaf, left with 6 only, absorbs its right sibling */
            for (long key = 1; key <= 5; ++key) {
                Assert.assertEquals(Long.valueOf(key), blink.delete(key));
            }

            /* Measured before any checkpoint, which would unload the emptied node anyway while dropping it */
            result[0] = blink.getUsedMemory();

            /* The thread that received the victim finally unloads it */
            if (victim != null) {
                long pages = storage.newPageId.get();
                victim.owner.unload(victim.pageId);
                result[1] = result[0] - blink.getUsedMemory();
                result[2] = storage.newPageId.get() - pages;
            }

            /* The merge did happen: a single leaf is left */
            Assert.assertEquals(1, blink.checkpoint().nodes.stream().filter(n -> n.leaf).count());

            for (long key = 1; key <= 11; ++key) {
                Assert.assertEquals(key <= 5 ? null : Long.valueOf(key), blink.search(key));
            }

        } finally {
            blink.close();
        }

        result[3] = blink.getUsedMemory();
        return result;
    }

    /**
     * Execute a checkpoint on an index with many empty nodes
     */
    @Test
    public void concurrentReadWithManyEmptyNodes() throws Exception {

        int concurrentReaders = 4;
        int concurrentWriters = 1;
        int concurrentDeleters = 2;

        boolean debugCheckpointers = false;
        boolean debugReaders = false;
        boolean debugWriters = false;
        boolean debugDeleters = false;

        long minKey = 0;
        long maxKey = 25000;

        long blockKeySize = 100;


        Assert.assertTrue(minKey < maxKey);
        Assert.assertTrue(maxKey < LongSizeEvaluator.INSTANCE.getPosiviveInfinityKey());

        long insertableKeys = maxKey - minKey;

        /* Check that all blocks have equal size */
        Assert.assertEquals(0, insertableKeys % blockKeySize);

        long keyBlocks = insertableKeys / blockKeySize;

        /* Check there are enough blocks  */
        Assert.assertTrue(keyBlocks >= concurrentWriters);
        Assert.assertTrue(keyBlocks >= concurrentDeleters);


        ExecutorService executor = null;
        BLinkTest.DummyBLinkIndexDataStorage<Long, Long> storage = new BLinkTest.DummyBLinkIndexDataStorage<>();
        try (BLink<Long, Long> blink = new BLink<>(2048L, LongSizeEvaluator.INSTANCE, new ClockProPolicy(30), storage)) {

            AtomicLong nextKeyBlock = new AtomicLong(0);
            AtomicLong deletingKeyBlock = new AtomicLong(0);
            AtomicLong deletedKeyBlock = new AtomicLong(0);
            AtomicBoolean stop = new AtomicBoolean(false);

            int threads = concurrentReaders + concurrentWriters + concurrentDeleters + 1 /* checkpoint */;

            executor = Executors.newFixedThreadPool(threads);

            StampedLock checkpointLock = new StampedLock();
            CyclicBarrier startBarrier = new CyclicBarrier(threads + 1);
            BlockingQueue<Long> insertedBlocks = new LinkedBlockingQueue<>();

            Future<Long> checkpoint = executor.submit(new Checkpointer(blink, debugCheckpointers, stop, checkpointLock, startBarrier));

            List<Future<Long>> writes = new ArrayList<>();
            for (int i = 0; i < concurrentWriters; ++i) {
                writes.add(executor.submit(new Writer(blink, debugWriters, nextKeyBlock, keyBlocks, blockKeySize, minKey,
                        insertedBlocks, checkpointLock, startBarrier)));
            }

            List<Future<Long>> deletes = new ArrayList<>();
            for (int i = 0; i < concurrentDeleters; ++i) {
                deletes.add(executor.submit(new Deleter(blink, debugDeleters, deletingKeyBlock, deletedKeyBlock, keyBlocks,
                        blockKeySize, minKey, insertedBlocks, checkpointLock, startBarrier)));
            }

            List<Future<Long>> reads = new ArrayList<>();
            for (int i = 0; i < concurrentReaders; ++i) {
                reads.add(executor.submit(
                        new Reader(blink, debugReaders, stop, nextKeyBlock, deletedKeyBlock, blockKeySize, minKey, startBarrier)));
            }

            int nwrites = 0;
            int ndeletes = 0;
            int nreads = 0;

            try {

                /* Await other thread startup */
                startBarrier.await(10, TimeUnit.SECONDS);

                for (Future<Long> f : writes) {
                    nwrites += f.get();
                }

                for (Future<Long> f : deletes) {
                    ndeletes += f.get();
                }

            } finally {
                stop.set(true);
            }


            for (Future<Long> f : reads) {
                nreads += f.get();
            }

            long nckeckpoints = checkpoint.get();

            System.out.println("Swapins:     " + storage.swapIn);
            System.out.println("Inserts:     " + nwrites);
            System.out.println("Reads:       " + nreads);
            System.out.println("Deletes:     " + ndeletes);
            System.out.println("Checkpoints: " + nckeckpoints);

        } finally {

            if (executor != null) {
                executor.shutdownNow();
            }

        }

    }
}
