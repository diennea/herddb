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

import static herddb.index.blink.BLinkTest.range;
import static herddb.utils.TestUtils.NOOP;
import static herddb.utils.TestUtils.waitForCondition;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import herddb.core.RandomPageReplacementPolicy;
import herddb.index.blink.BLinkMetadata.BLinkNodeMetadata;
import herddb.utils.Sized;
import herddb.utils.SystemInstrumentation;
import java.io.IOException;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.stream.Collectors;
import org.junit.After;
import org.junit.Test;

/**
 * Deterministic interleavings of the maintenance tasks that complete splits and merges in the level above (Lanin and
 * Shasha's add-link and remove-link), run by separate threads.
 * <p>
 * A thread is held right before it runs its first maintenance task, when it holds no lock, through the
 * {@link BLink#MAINTENANCE_TASK_INSTRUMENTATION_POINT}, while other threads change the tree. Every worker is a daemon
 * thread that must finish within a timeout: a livelocked maintenance task makes the test fail instead of hanging it.
 * At the end the whole tree is walked to check its structure.
 * </p>
 * <p>
 * The critic, the maintenance task that moves the anchor fast pointer, is checked here too.
 * </p>
 * <p>
 * Every entry takes 74 bytes and a node 408 bytes more: with 1024 bytes pages a leaf splits when it gets a ninth
 * entry, keeping five of them, and merges with its right sibling when it is left with just one entry. An inner node
 * splits when it gets a thirteenth child, keeping seven of them.
 * </p>
 */
public class BLinkConcurrentMaintenanceTest {

    private static final long TIMEOUT_SECONDS = 30;

    /**
     * Gates installed by the running test, released at its end even when it fails, so that no held thread is left
     * waiting.
     */
    private final List<MaintenanceGate> gates = new CopyOnWriteArrayList<>();

    @After
    public void clearInstrumentation() {
        gates.forEach(gate -> gate.release.countDown());
        SystemInstrumentation.clear();
    }

    private void install(MaintenanceGate gate) {
        gates.add(gate);
        SystemInstrumentation.addListener(gate);
    }

    /**
     * Holds a given thread right before its n-th maintenance task until released, and signals when another observed
     * thread reaches its first maintenance task.
     */
    private static final class MaintenanceGate extends SystemInstrumentation.SingleInstrumentationPointListener {

        private final Thread held;
        private final int heldTask;
        private final Thread observed;

        private final AtomicInteger heldTasks = new AtomicInteger();
        private final AtomicBoolean observedDone = new AtomicBoolean();

        final CountDownLatch heldReached = new CountDownLatch(1);
        final CountDownLatch observedReached = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);

        MaintenanceGate(Thread held, int heldTask, Thread observed) {
            super(BLink.MAINTENANCE_TASK_INSTRUMENTATION_POINT);
            this.held = held;
            this.heldTask = heldTask;
            this.observed = observed;
        }

        @Override
        public void acceptSingle(Object... args) throws Exception {
            Thread current = Thread.currentThread();
            if (current == observed && observedDone.compareAndSet(false, true)) {
                observedReached.countDown();
            }
            if (current == held && heldTasks.incrementAndGet() == heldTask) {
                heldReached.countDown();
                if (!release.await(TIMEOUT_SECONDS * 4, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("held thread never released");
                }
            }
        }
    }

    private interface Work {
        void run() throws Exception;
    }

    /**
     * Creates, without starting it, a daemon worker that records its failure.
     */
    private static Thread worker(String name, AtomicReference<Throwable> error, Work work) {
        Thread thread = new Thread(() -> {
            try {
                work.run();
            } catch (Throwable t) {
                error.compareAndSet(null, t);
            }
        }, name);
        thread.setDaemon(true);
        return thread;
    }

    private static void await(CountDownLatch latch, String what) throws InterruptedException {
        if (!latch.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
            fail("timed out waiting until " + what);
        }
    }

    private static void join(Thread thread) throws InterruptedException {
        thread.join(TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS));
        if (thread.isAlive()) {
            AssertionError error = new AssertionError(thread.getName() + " did not finish: its maintenance never completes");
            error.setStackTrace(thread.getStackTrace());
            throw error;
        }
    }

    /**
     * Signals when a given thread is about to retry adding or removing a link in the level above, never blocking it.
     */
    private static final class RetryWatch extends SystemInstrumentation.SingleInstrumentationPointListener {

        private final Thread watched;

        final CountDownLatch retrying = new CountDownLatch(1);

        RetryWatch(Thread watched) {
            super(BLink.ASCEND_RETRY_INSTRUMENTATION_POINT);
            this.watched = watched;
        }

        @Override
        public void acceptSingle(Object... args) {
            if (Thread.currentThread() == watched) {
                retrying.countDown();
            }
        }
    }

    private static BLink<Sized<Long>, Long> newTree() {
        /* A policy large enough to keep every node loaded, so that the structure can be walked */
        return new BLink<>(1024L, new BLinkTest.LongSizeEvaluator(), new RandomPageReplacementPolicy(10_000),
                new BLinkTest.DummyBLinkIndexDataStorage<>());
    }

    private static void insert(BLink<Sized<Long>, Long> blink, long key) {
        assertNull(blink.insert(Sized.valueOf(key), key));
    }

    private static void delete(BLink<Sized<Long>, Long> blink, long key) {
        assertEquals(Long.valueOf(key), blink.delete(Sized.valueOf(key)));
    }

    /**
     * Checks that the tree holds exactly the given keys, through searches and through a full scan, and that its
     * structure is valid.
     */
    private static void assertTree(BLink<Sized<Long>, Long> blink, TreeSet<Long> expected) throws Exception {
        assertNull(checkStructure(blink));
        assertEquals(expected.size(), blink.size());
        assertEquals(new ArrayList<>(expected),
                blink.scan(null, null).map(e -> e.getKey().dummy).collect(Collectors.toList()));
        for (long key : expected) {
            assertEquals(Long.valueOf(key), blink.search(Sized.valueOf(key)));
        }
    }

    /**
     * Inner nodes with the given right separator, from checkpoint metadata.
     */
    private static long innerNodesWithRightsep(BLinkMetadata<Sized<Long>> metadata, long rightsep) {
        return metadata.nodes.stream()
                .filter(n -> !n.leaf && n.rightsep != null && n.rightsep.dummy == rightsep)
                .count();
    }

    private static List<BLinkNodeMetadata<Sized<Long>>> leavesInOrder(BLinkMetadata<Sized<Long>> metadata) {
        Map<Long, BLinkNodeMetadata<Sized<Long>>> byId = new HashMap<>();
        metadata.nodes.forEach(n -> byId.put(n.id, n));
        List<BLinkNodeMetadata<Sized<Long>>> leaves = new ArrayList<>();
        for (BLinkNodeMetadata<Sized<Long>> leaf = byId.get(metadata.first); leaf != null; leaf = byId.get(leaf.rightlink)) {
            leaves.add(leaf);
        }
        return leaves;
    }

    /**
     * Lanin and Shasha's locate-internal (p. 19) must start a new descent from the top when the separator to add is
     * not greater than the upper bound on the left separator of the node recorded during the descent ("if v <=
     * ubleftsep"), equality included. Otherwise a separator equal to the left separator of a node is added in that
     * node, while it belongs in its left neighbor, which already ends with it: separators on the level are no longer
     * strictly ascending (LS2, p. 9), and a later merge of the two nodes overwrites a downlink, after which a
     * remove-link never succeeds.
     * <p>
     * Leaves of five keys: 10..50, 60..100 and so on up to 700, under two inner nodes: P1 with the first seven leaves
     * (right separator 350) and P2 with the others. L is the last leaf of P1 (310..350), R the first leaf of P2
     * (360..400).
     * </p>
     * <ol>
     * <li>R is left with 360..380 and L with 340 and 350.</li>
     * <li>Thread A deletes 340, so L absorbs R, and is held before removing the link to R from the level above.</li>
     * <li>311..314 are inserted in L, through P1: L holds 311..314, 350, 360..380.</li>
     * <li>Thread B inserts 365, descending through P2 (whose left separator is 350), its downlink to R and the outlink
     * of R: L splits at 350 again, and the link to its new right sibling has to be added with separator 350, recorded
     * on the descent as the upper bound on the left separator of P2. The correct parent is P1, which still has the
     * downlink to L with separator 350: the add-link waits for A.</li>
     * <li>A is released: its remove-link merges P1 with P2 (350 is the right separator of P1) and removes the link to R,
     * then B adds its link in P1.</li>
     * </ol>
     */
    @Test
    public void testAddLinkWithSeparatorEqualToTheParentUpperBoundDescendsAgain() throws Exception {

        try (BLink<Sized<Long>, Long> blink = newTree()) {

            TreeSet<Long> expected = new TreeSet<>(range(10, 700, 10));
            expected.forEach(k -> insert(blink, k));

            BLinkMetadata<Sized<Long>> metadata = blink.checkpoint();
            assertEquals(3, metadata.topheight);
            assertEquals(3, metadata.fastheight);
            assertEquals(1, innerNodesWithRightsep(metadata, 350));
            List<Long> leafRightseps = leavesInOrder(metadata).stream().map(n -> n.rightsep.dummy).collect(Collectors.toList());
            assertEquals(range(50, 400, 50), leafRightseps.subList(0, 8));
            assertNull(checkStructure(blink));

            for (long key : Arrays.asList(390L, 400L, 310L, 320L, 330L)) {
                delete(blink, key);
                expected.remove(key);
            }

            AtomicReference<Throwable> error = new AtomicReference<>();
            Thread a = worker("A", error, () -> delete(blink, 340));
            Thread b = worker("B", error, () -> insert(blink, 365));
            MaintenanceGate gate = new MaintenanceGate(a, 1, null);
            install(gate);
            RetryWatch bRetry = new RetryWatch(b);
            SystemInstrumentation.addListener(bRetry);

            a.start();
            await(gate.heldReached, "A merged L and R");
            expected.remove(340L);

            for (long key = 311; key <= 314; ++key) {
                insert(blink, key);
                expected.add(key);
            }

            b.start();
            try {
                waitForCondition(() -> bRetry.retrying.getCount() == 0 || !b.isAlive(), NOOP, (int) TIMEOUT_SECONDS,
                        "B finished or retrying its add-link");
            } catch (AssertionError timeout) {
                /* Show where B is stuck */
                AssertionError stuck = new AssertionError(b.getName() + " neither finished nor retrying its add-link, " + b.getState(), timeout);
                stuck.setStackTrace(b.getStackTrace());
                throw stuck;
            }
            final boolean bWaitedForA = bRetry.retrying.getCount() == 0;
            expected.add(365L);

            gate.release.countDown();
            join(a);
            join(b);
            assertNull(error.get());

            assertTree(blink, expected);

            /* The link with separator 350 could be added only in P1, once A had removed the link to R */
            assertTrue("B did not wait for A", bWaitedForA);

            /* L split at 350 again */
            List<Long> leafRightsepsAfter = leavesInOrder(blink.checkpoint()).stream().map(n -> n.rightsep.dummy).collect(Collectors.toList());
            assertEquals(range(50, 400, 50), leafRightsepsAfter.subList(0, 8));
        }
    }

    /**
     * A node created by a split and merged back before its link has been added in the level above must not leave
     * its add-link and remove-link retrying forever. Lanin and Shasha (footnote 4, p. 7) hold that an add-link finds
     * its separator already present only while the remove-link of an older node with the same separator is late; but
     * here the separator is present because the same node split again at the same separator, and the remove-link
     * waits for the very add-link that waits for it.
     * <p>
     * Leaves of five keys: 10..50, 60..100, 110..150 and 160..200, under the root. L is the leaf 60..100.
     * </p>
     * <ol>
     * <li>61..63 are inserted in L, then thread T1 inserts 64: L splits at 64 creating N1 (70..100), and T1 is held
     * before adding the link to N1.</li>
     * <li>60..62 are deleted, then thread T2 deletes 63: L, left with 64 only, absorbs N1. N1 was never linked, so no
     * removal of its link is queued, and T2 finishes.</li>
     * <li>60..63 are inserted again: L splits at 64 again creating N2, and its link is added at once.</li>
     * <li>T1 is released: the link to N1, merged away, is not added.</li>
     * </ol>
     */
    @Test
    public void testLinkOfASplitMergedBackIsNotAdded() throws Exception {

        try (BLink<Sized<Long>, Long> blink = newTree()) {

            TreeSet<Long> expected = new TreeSet<>(range(10, 200, 10));
            expected.forEach(k -> insert(blink, k));
            assertEquals(Arrays.asList(50L, 100L, 150L), leavesInOrder(blink.checkpoint()).stream()
                    .map(n -> n.rightsep.dummy).collect(Collectors.toList()).subList(0, 3));

            for (long key = 61; key <= 63; ++key) {
                insert(blink, key);
            }

            AtomicReference<Throwable> error = new AtomicReference<>();
            Thread t1 = worker("T1", error, () -> insert(blink, 64));
            Thread t2 = worker("T2", error, () -> delete(blink, 63));
            MaintenanceGate gate = new MaintenanceGate(t1, 1, t2);
            install(gate);

            t1.start();
            await(gate.heldReached, "T1 split L");

            for (long key = 60; key <= 62; ++key) {
                delete(blink, key);
            }

            /* T2 has merged when it reaches its maintenance (or has finished) */
            t2.start();
            await(gate.observedReached, "T2 merged L and N1");

            for (long key = 60; key <= 63; ++key) {
                insert(blink, key);
            }
            expected.addAll(Arrays.asList(60L, 61L, 62L, 63L, 64L));

            gate.release.countDown();
            join(t1);
            join(t2);
            assertNull(error.get());

            assertTree(blink, expected);

            /* L split at 64 again */
            assertEquals(Arrays.asList(50L, 64L, 100L, 150L), leavesInOrder(blink.checkpoint()).stream()
                    .map(n -> n.rightsep.dummy).collect(Collectors.toList()).subList(0, 4));
        }
    }

    /**
     * The same holds for an inner node merged back, while its link is still to be added, by the merge a remove-link
     * performs first when its separator is the right separator of the node it found (footnote 4, p. 7): no removal of
     * the link to the inner node must be queued, otherwise the remove-link that queued it waits for the add-link.
     * <p>
     * Leaves of five keys: 10..50, 60..100 and so on up to 600, under the root, which then has twelve children.
     * </p>
     * <ol>
     * <li>Thread H inserts 610..640: the last leaf splits and its link makes the root split at 350 into P (seven
     * leaves) and Q, and H is held before adding the link to Q in a new root.</li>
     * <li>310..330 are deleted, then thread D deletes 340: the leaf 310..350, left with 350 only, absorbs its right
     * sibling 360..400, the first child of Q. The removal of its link finds 350 as the right separator of P, so P
     * absorbs Q first. Q was never linked: D finishes without waiting for H.</li>
     * <li>H is released: the link to Q, merged away, is not added.</li>
     * </ol>
     */
    @Test
    public void testLinkOfAnInnerNodeMergedBackByARemoveLinkIsNotAdded() throws Exception {

        try (BLink<Sized<Long>, Long> blink = newTree()) {

            TreeSet<Long> expected = new TreeSet<>(range(10, 600, 10));
            expected.forEach(k -> insert(blink, k));
            BLinkMetadata<Sized<Long>> metadata = blink.checkpoint();
            assertEquals(2, metadata.topheight);
            assertEquals(12, leavesInOrder(metadata).size());

            for (long key = 610; key <= 630; key += 10) {
                insert(blink, key);
                expected.add(key);
            }

            AtomicReference<Throwable> error = new AtomicReference<>();
            Thread h = worker("H", error, () -> insert(blink, 640));
            Thread d = worker("D", error, () -> delete(blink, 340));
            /* The first task adds the link to the new leaf and splits the root, the second adds the link to Q */
            MaintenanceGate gate = new MaintenanceGate(h, 2, null);
            install(gate);

            h.start();
            await(gate.heldReached, "H split the root");
            expected.add(640L);
            assertEquals(2, innerNodes(blink));

            for (long key = 310; key <= 330; key += 10) {
                delete(blink, key);
                expected.remove(key);
            }

            d.start();
            join(d);
            expected.remove(340L);
            /* D completed while H, still held, had not added the link to Q */
            assertNull(error.get());
            assertTrue("H is no longer held", h.isAlive());

            gate.release.countDown();
            join(h);
            assertNull(error.get());

            assertTree(blink, expected);
        }
    }

    /**
     * A checkpoint must find every split linked, as it requires that no update is running: if it finds a node still
     * waiting for its link it logs a warning, since once restored the node would be believed linked.
     */
    @Test
    public void testCheckpointWarnsAboutSplitsWaitingForTheirLink() throws Exception {

        Logger logger = Logger.getLogger(BLink.class.getName());
        List<LogRecord> warnings = new CopyOnWriteArrayList<>();
        Handler handler = new Handler() {
            @Override
            public void publish(LogRecord record) {
                if (record.getLevel() == Level.WARNING) {
                    warnings.add(record);
                }
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };
        logger.addHandler(handler);

        try (BLink<Sized<Long>, Long> blink = newTree()) {

            range(10, 200, 10).forEach(k -> insert(blink, k));
            blink.checkpoint();
            assertEquals(0, warnings.size());

            AtomicReference<Throwable> error = new AtomicReference<>();
            Thread t = worker("T", error, () -> {
                for (long key = 61; key <= 64; ++key) {
                    insert(blink, key);
                }
            });
            MaintenanceGate gate = new MaintenanceGate(t, 1, null);
            install(gate);

            t.start();
            await(gate.heldReached, "T split a leaf");

            /* Breaks the checkpoint requirement on purpose: T has not completed its insert */
            blink.checkpoint();
            assertEquals(1, warnings.size());
            assertEquals(1, warnings.get(0).getParameters()[0]);

            gate.release.countDown();
            join(t);
            assertNull(error.get());

            blink.checkpoint();
            assertEquals(1, warnings.size());
        } finally {
            logger.removeHandler(handler);
        }
    }

    /**
     * The critic keeps the anchor fast pointer on the highest level with more than one downlink, and only one critic
     * runs at a time. A critic that fails must not prevent later ones from running: otherwise the fast pointer is
     * never moved again and every search keeps entering the tree from a stale level.
     * <p>
     * Leaves 1..5 and 6..9 under a root: deleting 1..4 merges them, the root is left with a single downlink and the
     * critic moves the fast pointer down to the leaf, failing the first time.
     * </p>
     */
    @Test
    public void testCriticRunsAgainAfterAFailure() throws Exception {

        RuntimeException injected = new RuntimeException("injected critic failure");
        AtomicInteger descents = new AtomicInteger();
        SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener(BLink.CRITIC_DESCENT_INSTRUMENTATION_POINT) {
            @Override
            public void acceptSingle(Object... args) {
                if (descents.incrementAndGet() == 1) {
                    throw injected;
                }
            }
        });

        try (BLink<Sized<Long>, Long> blink = newTree()) {

            TreeSet<Long> expected = new TreeSet<>(range(1, 9, 1));
            expected.forEach(k -> insert(blink, k));

            BLinkMetadata<Sized<Long>> metadata = blink.checkpoint();
            assertEquals(2, metadata.topheight);
            assertEquals(2, metadata.fastheight);

            for (long key = 1; key <= 3; ++key) {
                delete(blink, key);
                expected.remove(key);
            }
            assertEquals(0, descents.get());

            /* The merge leaves the root with a single downlink, the critic fails descending from it */
            try {
                blink.delete(Sized.valueOf(4L));
                fail("the critic did not fail");
            } catch (RuntimeException e) {
                assertSame(injected, e);
            }
            expected.remove(4L);
            assertEquals(1, descents.get());

            metadata = blink.checkpoint();
            assertEquals(2, metadata.fastheight);
            assertTree(blink, expected);

            /* Split the leaf again (5..9 and 10..13), then merge it back: a new critic runs */
            for (long key = 10; key <= 13; ++key) {
                insert(blink, key);
                expected.add(key);
            }
            for (long key = 5; key <= 8; ++key) {
                delete(blink, key);
                expected.remove(key);
            }
            assertEquals("the critic did not run again", 2, descents.get());

            metadata = blink.checkpoint();
            assertEquals(1, metadata.fastheight);
            assertEquals(metadata.first, metadata.fast);
            assertTree(blink, expected);
        }
    }

    /**
     * Storage whose node pages cannot be loaded while {@link #failNodeLoads} is set.
     */
    private static final class FailingNodeLoadStorage implements BLinkIndexDataStorage<Sized<Long>, Long> {

        private final BLinkTest.DummyBLinkIndexDataStorage<Sized<Long>, Long> delegate = new BLinkTest.DummyBLinkIndexDataStorage<>();
        private final AtomicBoolean failNodeLoads = new AtomicBoolean();
        private final AtomicInteger failedNodeLoads = new AtomicInteger();

        @Override
        public void loadNodePage(long pageId, Map<Sized<Long>, Long> data) throws IOException {
            if (failNodeLoads.get()) {
                failedNodeLoads.incrementAndGet();
                throw new IOException("injected load failure of node page " + pageId);
            }
            delegate.loadNodePage(pageId, data);
        }

        @Override
        public void loadLeafPage(long pageId, Map<Sized<Long>, Long> data) throws IOException {
            delegate.loadLeafPage(pageId, data);
        }

        @Override
        public long createNodePage(Map<Sized<Long>, Long> data) throws IOException {
            return delegate.createNodePage(data);
        }

        @Override
        public long createLeafPage(Map<Sized<Long>, Long> data) throws IOException {
            return delegate.createLeafPage(data);
        }

        @Override
        public void overwriteNodePage(long pageId, Map<Sized<Long>, Long> data) throws IOException {
            delegate.overwriteNodePage(pageId, data);
        }

        @Override
        public void overwriteLeafPage(long pageId, Map<Sized<Long>, Long> data) throws IOException {
            delegate.overwriteLeafPage(pageId, data);
        }
    }

    /**
     * A critic that cannot load a node does not fail the operation that ran it: the delete returns normally, the fast
     * pointer stays where it was and the tree stays consistent.
     * <p>
     * Leaves 1..5 and 6..9 under a root: deleting 1..4 merges them and queues the removal of the link to the emptied
     * leaf, then the critic. Right before the critic the root is unloaded and can no longer be loaded.
     * </p>
     */
    @Test
    public void testACriticThatCannotLoadANodeDoesNotFailTheOperation() throws Exception {

        FailingNodeLoadStorage storage = new FailingNodeLoadStorage();
        BLink<Sized<Long>, Long> blink = new BLink<>(1024L, new BLinkTest.LongSizeEvaluator(),
                new RandomPageReplacementPolicy(10_000), storage);
        try {

            TreeSet<Long> expected = new TreeSet<>(range(1, 9, 1));
            expected.forEach(k -> insert(blink, k));
            for (long key = 1; key <= 3; ++key) {
                delete(blink, key);
                expected.remove(key);
            }

            BLinkMetadata<Sized<Long>> metadata = blink.checkpoint();
            assertEquals(2, metadata.topheight);
            assertEquals(2, metadata.fastheight);
            final long root = metadata.top;

            /* The critic is the second maintenance task of the merge, after the removal of the link */
            AtomicInteger tasks = new AtomicInteger();
            SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener(BLink.MAINTENANCE_TASK_INSTRUMENTATION_POINT) {
                @Override
                public void acceptSingle(Object... args) {
                    if (tasks.incrementAndGet() == 2) {
                        blink.unload(root);
                        storage.failNodeLoads.set(true);
                    }
                }
            });

            delete(blink, 4);
            expected.remove(4L);
            assertEquals(2, tasks.get());
            storage.failNodeLoads.set(false);
            assertEquals("the critic did not try to load the root", 1, storage.failedNodeLoads.get());

            metadata = blink.checkpoint();
            assertEquals("the fast pointer has been moved", 2, metadata.fastheight);
            assertNull(blink.search(Sized.valueOf(4L)));
            assertTree(blink, expected);

        } finally {
            blink.close();
        }

        assertEquals(0, blink.getUsedMemory());
    }

    private static long innerNodes(BLink<?, ?> blink) throws ReflectiveOperationException {
        @SuppressWarnings("unchecked")
        Map<Long, Object> nodes = (Map<Long, Object>) field(blink, "nodes");
        long inner = 0;
        for (Object node : nodes.values()) {
            if (!(Boolean) field(node, "leaf") && field(node, "outlink") == null) {
                ++inner;
            }
        }
        return inner;
    }

    /* ************************* */
    /* *** STRUCTURE CHECKER *** */
    /* ************************* */

    private static Object field(Object o, String name) throws ReflectiveOperationException {
        Class<?> c = o.getClass();
        while (c != null) {
            try {
                Field f = c.getDeclaredField(name);
                f.setAccessible(true);
                return f.get(o);
            } catch (NoSuchFieldException e) {
                c = c.getSuperclass();
            }
        }
        throw new NoSuchFieldException(name);
    }

    /**
     * Walks every level of a quiescent tree (no operation running and every maintenance task completed) left to
     * right through the rightlinks, as Lanin and Shasha's legal state requires (LS1, LS2 and LS3, p. 9), plus what
     * the completion of every split and merge implies.
     * <ul>
     * <li>The non empty nodes of each level form a list through the rightlinks, the leftmost leaf is the first one in
     * the anchor and the number of levels is the anchor top height.</li>
     * <li>Separators along each level are strictly ascending and the rightmost one in each node is its right
     * separator; leaf keys are within their leaf coverset.</li>
     * <li>Every downlink points to a non empty node of the level below known to the tree, whose right separator is the
     * separator on the right of the downlink, and the downlinks of a level point, in order, to exactly the nodes of
     * the level below: no node is left without a downlink, none has two.</li>
     * <li>The number of keys is the tree size.</li>
     * </ul>
     * Every node must be loaded.
     *
     * @return a description of the first violation found, {@code null} if none
     */
    @SuppressWarnings("unchecked")
    static String checkStructure(BLink<?, ?> blink) throws ReflectiveOperationException {

        Object anchor = field(blink, "anchor");
        Object positiveInfinity = field(blink, "positiveInfinity");
        Map<Long, Object> nodes = (Map<Long, Object>) field(blink, "nodes");

        Object levelStart = field(anchor, "top");
        int topheight = (Integer) field(anchor, "topheight");
        long keys = 0;
        List<Object> previousDownlinks = null;
        Set<Object> walked = Collections.newSetFromMap(new IdentityHashMap<>());

        for (int height = topheight; height >= 1; --height) {

            if (levelStart == null) {
                return "no node at height " + height;
            }

            boolean leafLevel = height == 1;
            List<Object> downlinks = new ArrayList<>();
            List<Object> levelNodes = new ArrayList<>();
            Comparable<Object> leftsep = null;

            for (Object node = levelStart; node != null; node = field(node, "rightlink")) {

                String id = "h" + height + " node " + field(node, "pageId");
                levelNodes.add(node);
                walked.add(node);

                if (field(node, "outlink") != null) {
                    return id + " is empty but reachable through rightlinks";
                }
                if (nodes.get(field(node, "pageId")) != node) {
                    return id + " is not known to the tree";
                }
                if ((Boolean) field(node, "leaf") != leafLevel) {
                    return id + " leaf flag does not match its height";
                }

                Object rightsep = field(node, "rightsep");
                NavigableMap<Object, Object> map = (NavigableMap<Object, Object>) field(node, "map");
                if (map == null) {
                    return id + " is not loaded";
                }
                if ((Integer) field(node, "keys") != map.size()) {
                    return id + " counts " + field(node, "keys") + " keys but holds " + map.size();
                }
                if (field(node, "rightlink") == null && rightsep != positiveInfinity) {
                    return id + " is the last of its level but its right separator is " + rightsep;
                }
                if (field(node, "rightlink") != null && rightsep == positiveInfinity) {
                    return id + " has a right sibling but its right separator is +inf";
                }

                if (leafLevel) {
                    keys += map.size();
                }

                for (Map.Entry<Object, Object> entry : map.entrySet()) {
                    Object key = entry.getKey();
                    if (key != positiveInfinity) {
                        Comparable<Object> separator = (Comparable<Object>) key;
                        if (leftsep != null && separator.compareTo(leftsep) <= 0) {
                            return id + " has " + key + " not greater than its left separator " + leftsep;
                        }
                        if (rightsep != positiveInfinity && separator.compareTo(rightsep) > 0) {
                            return id + " has " + key + " greater than its right separator " + rightsep;
                        }
                    } else if (leafLevel) {
                        return id + " holds the +inf key";
                    }

                    if (!leafLevel) {
                        Object child = entry.getValue();
                        String childId = "h" + (height - 1) + " node " + field(child, "pageId");
                        if (field(child, "outlink") != null) {
                            return id + " links down to empty " + childId + " under " + key;
                        }
                        if (nodes.get(field(child, "pageId")) != child) {
                            return id + " links down to " + childId + " unknown to the tree";
                        }
                        Object childRightsep = field(child, "rightsep");
                        if (childRightsep != key && (key == positiveInfinity || childRightsep == positiveInfinity
                                || ((Comparable<Object>) childRightsep).compareTo(key) != 0)) {
                            return id + " links down under " + key + " to " + childId + " whose right separator is " + childRightsep;
                        }
                        downlinks.add(child);
                    }
                }

                if (!leafLevel) {
                    Object last = map.isEmpty() ? null : map.lastKey();
                    if (last != rightsep && (last == null || last == positiveInfinity || rightsep == positiveInfinity
                            || ((Comparable<Object>) last).compareTo(rightsep) != 0)) {
                        return id + " ends with separator " + last + " but its right separator is " + rightsep;
                    }
                }

                leftsep = rightsep == positiveInfinity ? null : (Comparable<Object>) rightsep;
            }

            if (height < topheight) {
                /* The downlinks of the level above, in order */
                if (!levelNodes.equals(previousDownlinks)) {
                    return "downlinks to h" + height + " nodes " + ids(previousDownlinks) + " do not match its nodes " + ids(levelNodes);
                }
            }

            previousDownlinks = downlinks;
            levelStart = leafLevel ? null : (downlinks.isEmpty() ? null : downlinks.get(0));

            if (leafLevel && levelNodes.get(0) != field(anchor, "first")) {
                return "the first leaf is not the anchor first leaf";
            }
        }

        if (keys != blink.size()) {
            return "leaves hold " + keys + " keys but the tree size is " + blink.size();
        }

        /* Every split has had its link added (a node emptied before it was linked is cancelled instead) */
        Integer linked = linkState("LINKED");
        for (Object node : nodes.values()) {
            if (field(node, "outlink") == null) {
                if (!walked.contains(node)) {
                    return "node " + field(node, "pageId") + " is not empty but not reachable on its level";
                }
                if (!linked.equals(field(node, "linkState"))) {
                    return "node " + field(node, "pageId") + " has link state " + field(node, "linkState");
                }
            }
        }

        return null;
    }

    /**
     * A link state constant of the tree nodes.
     */
    private static Integer linkState(String name) throws ReflectiveOperationException {
        for (Class<?> c : BLink.class.getDeclaredClasses()) {
            if (c.getSimpleName().equals("Node")) {
                try {
                    Field f = c.getDeclaredField(name);
                    f.setAccessible(true);
                    return (Integer) f.get(null);
                } catch (NoSuchFieldException e) {
                    throw new AssertionError("Node has no field " + name, e);
                }
            }
        }
        throw new IllegalStateException("no Node class");
    }

    private static List<Object> ids(List<Object> nodes) throws ReflectiveOperationException {
        List<Object> ids = new ArrayList<>();
        for (Object node : nodes) {
            ids.add(field(node, "pageId"));
        }
        return ids;
    }
}
