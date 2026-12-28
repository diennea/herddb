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
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import herddb.core.RandomPageReplacementPolicy;
import herddb.index.blink.BLinkMetadata.BLinkNodeMetadata;
import herddb.utils.Sized;
import herddb.utils.SystemInstrumentation;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameters;

/**
 * A scan moving right from a leaf whose entries in range it has all read releases the leaf lock before locking its
 * right sibling. Meanwhile the leaf can absorb that sibling in a merge, emptying it, and then lose every entry it got
 * from the merge: the scan finds the sibling empty and follows its outlink back to the leaf, whose right separator
 * has grown, but which holds only keys the scan has already read. The scan must go on to the leaves at its right
 * instead of ending there, silently missing every following entry in range.
 * <p>
 * The tree is changed by the scan thread itself, at the point where the scan holds no lock at all.
 * </p>
 * <p>
 * After the change the leaf holds 61, 62 and 100 and its right separator has grown from 100 to 150, while the leaves
 * at its right still hold 160..400. Each range end is checked with and without lower bound, every time on a fresh
 * tree, since the scenario changes it.
 * </p>
 */
@RunWith(Parameterized.class)
public class BLinkScanBackToMergedLeafTest {

    @Parameters(name = "{0}")
    public static Collection<Object[]> data() {
        List<Object[]> data = new ArrayList<>();
        for (boolean lowerBound : new boolean[] {true, false}) {
            /* No upper bound, as a full primary key scan */
            data.add(variant(lowerBound, null, false, concat(range(10, 100, 10), range(160, 400, 10))));
            data.add(variant(lowerBound, 400L, true, concat(range(10, 100, 10), range(160, 400, 10))));
            data.add(variant(lowerBound, 400L, false, concat(range(10, 100, 10), range(160, 390, 10))));
            /* Just past the grown right separator: only the first key of the next leaf */
            data.add(variant(lowerBound, 160L, true, concat(range(10, 100, 10), range(160, 160, 10))));
            /* Up to the grown right separator: nothing in range at its right, the scan ends on the merged leaf */
            data.add(variant(lowerBound, 150L, true, range(10, 100, 10)));
            data.add(variant(lowerBound, 150L, false, range(10, 100, 10)));
        }
        return data;
    }

    private static Object[] variant(boolean lowerBound, Long end, boolean inclusive, List<Long> expected) {
        String name = "scan from " + (lowerBound ? "0" : "null")
                + (end == null ? " with no end" : " to " + end + (inclusive ? " inclusive" : " exclusive"));
        return new Object[] {name, lowerBound, end, inclusive, expected};
    }

    private final String variant;
    private final boolean lowerBound;
    private final Long end;
    private final boolean inclusive;
    private final List<Long> expected;

    public BLinkScanBackToMergedLeafTest(String variant, boolean lowerBound, Long end, boolean inclusive, List<Long> expected) {
        this.variant = variant;
        this.lowerBound = lowerBound;
        this.end = end;
        this.inclusive = inclusive;
        this.expected = expected;
    }

    @Test
    public void testScanGoesOnAfterJumpingBackToAMergedLeafWithNothingLeftInRange() throws Exception {

        BLinkIndexDataStorage<Sized<Long>, Long> storage = new BLinkTest.DummyBLinkIndexDataStorage<>();

        /*
         * Every entry takes 74 bytes and a node 408 bytes more: with 1024 bytes pages a leaf splits when it gets a
         * ninth entry, keeping five of them, and merges with its right sibling when it is left with just one entry.
         */
        try (BLink<Sized<Long>, Long> blink = new BLink<>(1024L, new BLinkTest.LongSizeEvaluator(), new RandomPageReplacementPolicy(10_000), storage)) {

            /* Leaves of five keys each: 10..50, 60..100, 110..150, 160..200 and so on up to 400 */
            final long lastKey = 400;
            for (long l = 10; l <= lastKey; l += 10) {
                blink.insert(Sized.valueOf(l), l);
            }
            assertEquals(Arrays.asList(50L, 100L, 150L), leafRightseps(blink.checkpoint()).subList(0, 3));

            AtomicLong changes = new AtomicLong();
            AtomicReference<Throwable> changeError = new AtomicReference<>();
            AtomicLong armed = new AtomicLong();
            SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener(
                    BLink.JUMP_RIGHT_UNLOCKED_INSTRUMENTATION_POINT) {
                @Override
                public void acceptSingle(Object... args) {
                    if (armed.getAndSet(0) == 0) {
                        return;
                    }
                    try {
                        /* The leaf 60..100, left with 100 only, absorbs its right sibling 110..150 */
                        for (long l = 60; l <= 90; l += 10) {
                            assertEquals(l, (long) blink.delete(Sized.valueOf(l)));
                        }
                        /* Keys lower than the last key read, so they are not part of the scan */
                        blink.insert(Sized.valueOf(61L), 61L);
                        blink.insert(Sized.valueOf(62L), 62L);
                        /* Every key the merge has brought in is deleted */
                        for (long l = 110; l <= 150; l += 10) {
                            assertEquals(l, (long) blink.delete(Sized.valueOf(l)));
                        }
                        changes.incrementAndGet();
                    } catch (Throwable t) {
                        changeError.set(t);
                    }
                }
            });

            List<Long> values = new ArrayList<>();
            try {
                Iterator<Entry<Sized<Long>, Long>> scan = blink.scan(
                        lowerBound ? Sized.valueOf(0L) : null, end == null ? null : Sized.valueOf(end), inclusive).iterator();

                /* Read every entry up to the end of the leaf 60..100 */
                for (long l = 10; l <= 100; l += 10) {
                    values.add(scan.next().getValue());
                }

                /* Change the tree as soon as the scan has released the leaf lock to move right */
                armed.set(1);
                scan.forEachRemaining(e -> values.add(e.getValue()));
            } finally {
                SystemInstrumentation.clear();
            }

            assertNull(variant, changeError.get());
            assertEquals(variant + ": the tree was not changed while the scan was moving right", 1, changes.get());

            /* The leaf 60..100 has absorbed its right sibling and has been left with keys up to 100 only */
            BLinkMetadata<Sized<Long>> metadata = blink.checkpoint();
            assertEquals(variant, Arrays.asList(50L, 150L, 200L), leafRightseps(metadata).subList(0, 3));
            assertEquals(variant, 3, leafKeys(metadata).get(1).intValue());

            assertEquals(variant, expected, values);

            /*
             * The scan left nothing locked: neither the merged leaf, nor the leaf where the scan ended, whichever it
             * is, up to the last one (a key in each leaf from the merged one, 50..150, to the last one, 350..)
             */
            try {
                CompletableFuture.runAsync(() -> {
                    blink.insert(Sized.valueOf(101L), 101L);
                    for (long l = 151; l <= lastKey + 1; l += 50) {
                        blink.insert(Sized.valueOf(l), l);
                    }
                }).get(30, TimeUnit.SECONDS);
            } catch (TimeoutException e) {
                throw new AssertionError(variant + ": the scan left a leaf locked", e);
            }
        }
    }

    private static List<Long> concat(List<Long> first, List<Long> second) {
        List<Long> result = new ArrayList<>(first);
        result.addAll(second);
        return result;
    }

    /**
     * Right separators of the leaves in key order.
     */
    private static List<Long> leafRightseps(BLinkMetadata<Sized<Long>> metadata) {
        return leavesInOrder(metadata).stream().map(n -> n.rightsep.dummy).collect(Collectors.toList());
    }

    /**
     * Number of keys of the leaves in key order.
     */
    private static List<Integer> leafKeys(BLinkMetadata<Sized<Long>> metadata) {
        return leavesInOrder(metadata).stream().map(n -> n.keys).collect(Collectors.toList());
    }

    private static <K> List<BLinkNodeMetadata<K>> leavesInOrder(BLinkMetadata<K> metadata) {
        Map<Long, BLinkNodeMetadata<K>> byId = new HashMap<>();
        metadata.nodes.forEach(n -> byId.put(n.id, n));
        List<BLinkNodeMetadata<K>> leaves = new ArrayList<>();
        for (BLinkNodeMetadata<K> leaf = byId.get(metadata.first); leaf != null; leaf = byId.get(leaf.rightlink)) {
            leaves.add(leaf);
        }
        return leaves;
    }

}
