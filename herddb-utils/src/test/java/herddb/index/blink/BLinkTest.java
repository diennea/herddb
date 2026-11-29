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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import herddb.core.Page;
import herddb.core.PageReplacementPolicy;
import herddb.core.RandomPageReplacementPolicy;
import herddb.index.blink.BLink.SizeEvaluator;
import herddb.index.blink.BLinkMetadata.BLinkNodeMetadata;
import herddb.utils.Holder;
import herddb.utils.Sized;
import herddb.utils.SystemInstrumentation;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import java.util.stream.Stream;
import org.junit.Assert;
import org.junit.Test;

/**
 * Simpler tests for {@link BLink}
 *
 * @author diego.salvi
 */
public class BLinkTest {

    static final class DummyBLinkIndexDataStorage<K extends Comparable<K>, V> implements BLinkIndexDataStorage<K, V> {

        AtomicLong newPageId = new AtomicLong();
        AtomicLong swapIn = new AtomicLong();
        private ConcurrentHashMap<Long, Object> datas = new ConcurrentHashMap<>();

        @Override
        public void loadNodePage(long pageId, Map<K, Long> data) throws IOException {
            swapIn.incrementAndGet();
            @SuppressWarnings("unchecked")
            Map<K, Long> res = (Map<K, Long>) datas.get(pageId);
            if (res != null) {
                data.putAll(res);
            }
        }

        @Override
        public void loadLeafPage(long pageId, Map<K, V> data) throws IOException {
            swapIn.incrementAndGet();
            @SuppressWarnings("unchecked")
            Map<K, V> res = (Map<K, V>) datas.get(pageId);
            if (res != null) {
                data.putAll(res);
            }
        }

        @Override
        public long createNodePage(Map<K, Long> data) throws IOException {
            long id = newPageId.incrementAndGet();
            datas.put(id, new HashMap<>(data));
            return id;
        }

        @Override
        public long createLeafPage(Map<K, V> data) throws IOException {
            long id = newPageId.incrementAndGet();
            datas.put(id, new HashMap<>(data));
            return id;
        }

        @Override
        public void overwriteNodePage(long pageId, Map<K, Long> data) throws IOException {
            datas.put(pageId, new HashMap<>(data));
        }

        @Override
        public void overwriteLeafPage(long pageId, Map<K, V> data) throws IOException {
            datas.put(pageId, new HashMap<>(data));
        }
    }

    static final class StringSizeEvaluator implements SizeEvaluator<Sized<String>, Long> {

        @Override
        public long evaluateKey(Sized<String> key) {
            return key.getEstimatedSize();
        }

        @Override
        public long evaluateValue(Long value) {
            return 24L;
        }

        @Override
        public long evaluateAll(Sized<String> key, Long value) {
            return evaluateKey(key) + evaluateValue(value);
        }

        private static final Sized<String> THE_BIGGEST_STRING = Sized.valueOf("{{{{{{{{{{{{{{{{{");

        @Override
        public Sized<String> getPosiviveInfinityKey() {
            return THE_BIGGEST_STRING;
        }

    }

    static final class LongSizeEvaluator implements SizeEvaluator<Sized<Long>, Long> {

        @Override
        public long evaluateKey(Sized<Long> key) {
            return key.getEstimatedSize();
        }

        @Override
        public long evaluateValue(Long value) {
            return 24L;
        }

        @Override
        public long evaluateAll(Sized<Long> key, Long value) {
            return evaluateKey(key) + evaluateValue(value);
        }

        private static final Sized<Long> THE_BIGGEST_LONG = Sized.valueOf(Long.MAX_VALUE);

        @Override
        public Sized<Long> getPosiviveInfinityKey() {
            return THE_BIGGEST_LONG;
        }

    }

    @Test
    public void testCheckpointAndRestore() throws Exception {

        String[] data = new String[]{
                "a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l", "m", "n", "o", "p", "q", "r", "s", "t", "u", "v", "w", "x", "y", "z",
                "A", "B", "C", "D", "E", "F", "G", "H", "I", "J", "K", "L", "M", "N", "O", "P", "Q", "R", "S", "T", "U", "V", "W", "X", "Y", "Z"
        };

        BLinkIndexDataStorage<Sized<String>, Long> storage = new DummyBLinkIndexDataStorage<>();

        BLinkMetadata<Sized<String>> metadata;
        try (BLink<Sized<String>, Long> blink = new BLink<>(2048L, new StringSizeEvaluator(), new RandomPageReplacementPolicy(3), storage)) {

            for (int i = 0; i < data.length; ++i) {
                blink.insert(Sized.valueOf(data[i]), i + 1L);
            }

            assertEquals(data.length, blink.size());

            metadata = blink.checkpoint();
        }

        try (BLink<Sized<String>, Long> blinkFromMeta = new BLink<>(2048L, new StringSizeEvaluator(), new RandomPageReplacementPolicy(3), storage, metadata)) {

            /* Require at least two nodes! */
            assertNotEquals(1, metadata.nodes.size());

            for (int i = 0; i < data.length; ++i) {
                assertEquals(i + 1L, (long) blinkFromMeta.search(Sized.valueOf(data[i])));
            }

            assertEquals(data.length, blinkFromMeta.size());
        }

    }

    @Test
    public void testUnknownSizeAndRestore() throws Exception {

        String[] data = new String[]{
                "a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l", "m", "n", "o", "p", "q", "r", "s", "t", "u", "v", "w", "x", "y", "z",
                "A", "B", "C", "D", "E", "F", "G", "H", "I", "J", "K", "L", "M", "N", "O", "P", "Q", "R", "S", "T", "U", "V", "W", "X", "Y", "Z"
        };
        StringSizeEvaluator evaluator = new StringSizeEvaluator();
        for (String d : data) {
            assertTrue(Sized.valueOf(d).compareTo(evaluator.getPosiviveInfinityKey()) < 0);
        }

        BLinkIndexDataStorage<Sized<String>, Long> storage = new DummyBLinkIndexDataStorage<>();

        BLinkMetadata<Sized<String>> metadata;
        try (BLink<Sized<String>, Long> blink = new BLink<>(2048L, new StringSizeEvaluator(), new RandomPageReplacementPolicy(3), storage)) {

            for (int i = 0; i < data.length; ++i) {
                blink.insert(Sized.valueOf(data[i]), i + 1L);
            }

            assertEquals(data.length, blink.size());

            metadata = blink.checkpoint();
        }

        /* Reset each node size to unknown */
        List<BLinkNodeMetadata<Sized<String>>> unknownSizeNodes = new ArrayList<>(metadata.nodes.size());
        for (BLinkNodeMetadata<Sized<String>> node : metadata.nodes) {
            unknownSizeNodes.add(new BLinkNodeMetadata<>(
                    node.leaf,
                    node.id,
                    node.storeId,
                    node.keys,
                    BLink.UNKNOWN_SIZE,
                    node.outlink,
                    node.rightlink,
                    node.rightsep));

        }

        BLinkMetadata<Sized<String>> unknownSizeMetadata = new BLinkMetadata<>(
                metadata.nextID,
                metadata.fast,
                metadata.fastheight,
                metadata.top,
                metadata.topheight,
                metadata.first,
                metadata.values,
                unknownSizeNodes);

        /* Checks that node size has been changed for each node */
        for (int i = 0; i < metadata.nodes.size(); ++i) {
            BLinkNodeMetadata<Sized<String>> node = metadata.nodes.get(i);
            BLinkNodeMetadata<Sized<String>> unknownSizeNode = unknownSizeMetadata.nodes.get(i);

            assertNotNull(unknownSizeNode);
            assertNotEquals(node.bytes, unknownSizeNode.bytes);
        }

        BLinkMetadata<Sized<String>> rebuildMetadata;
        try (BLink<Sized<String>, Long> blinkFromMeta = new BLink<>(2048L, new StringSizeEvaluator(), new RandomPageReplacementPolicy(3), storage, unknownSizeMetadata)) {

            /* Require at least two nodes! */
            assertNotEquals(1, metadata.nodes.size());

            for (int i = 0; i < data.length; ++i) {
                assertEquals(i + 1L, (long) blinkFromMeta.search(Sized.valueOf(data[i])));
            }

            assertEquals(data.length, blinkFromMeta.size());

            rebuildMetadata = blinkFromMeta.checkpoint();
        }

        /* Checks that node size has been restored for each node */
        for (int i = 0; i < metadata.nodes.size(); ++i) {
            BLinkNodeMetadata<Sized<String>> node = metadata.nodes.get(i);
            BLinkNodeMetadata<Sized<String>> rebuildNode = rebuildMetadata.nodes.get(i);

            assertNotNull(rebuildNode);
            assertEquals(node.bytes, rebuildNode.bytes);
        }

    }

    @Test
    public void testSearch() throws Exception {
        List<Long> l = new ArrayList<>();
        for (long i = 0; i < 50; i++) {
            l.add(i);
        }
        testDataSet(l);
    }

    @Test
    public void testSearchInsertReverse() throws Exception {
        List<Long> l = new ArrayList<>();
        for (long i = 50 - 1; i >= 0; i--) {
            l.add(i);
        }
        testDataSet(l);
    }

    @Test
    public void testConstants() throws Exception {
        List<Long> l = new ArrayList<>();
        for (long i = 100 - 1; i >= 0; i--) {
            l.add(19L);
        }
        testDataSet(l);
    }

    private void testDataSet(List<Long> data) throws Exception {
        int[] maxSizes = {1024, 2048};
        for (int i : maxSizes) {
            testDataSet(data, i);
        }
    }

    private void testDataSet(List<Long> data, int maxSize) throws Exception {
        System.out.println("testDataSet " + data.size() + " maxSize:" + maxSize + ": " + data);
        BLinkIndexDataStorage<Sized<Long>, Long> storage = new DummyBLinkIndexDataStorage<>();
        BLinkMetadata<Sized<Long>> metadata;
        try (BLink<Sized<Long>, Long> blink = new BLink<>(maxSize, new LongSizeEvaluator(), new RandomPageReplacementPolicy(10), storage)) {

            for (long l : data) {
                blink.insert(Sized.valueOf(l), l);
            }

            for (long l : data) {
                assertEquals(l, (long) blink.search(Sized.valueOf(l)));
            }
            metadata = blink.checkpoint();
            System.out.println("metadata:" + metadata);
            metadata.nodes.forEach(n -> {
                System.out.println("node:" + n + " rightsep:" + n.rightsep);
            });
        }
        // reboot
        try (BLink<Sized<Long>, Long> blink = new BLink<>(maxSize, new LongSizeEvaluator(), new RandomPageReplacementPolicy(10), storage, metadata)) {
            for (long l : data) {
                assertEquals(l, (long) blink.search(Sized.valueOf(l)));
            }
        }
    }

    @Test
    public void testConstructTree() throws Exception {
        testDataSet(Arrays.asList(1L), 512);
        testDataSet(Arrays.asList(1L, 2L, 3L), 512);
        testDataSet(Arrays.asList(1L, 2L, 3L, 4L), 512);
        testDataSet(Arrays.asList(4L, 3L, 2L, 1L), 512);
        testDataSet(Arrays.asList(4L, 3L, 2L, 2L, 1L), 512);
        testDataSet(Arrays.asList(3L, 2L, 4L, 2L, 1L), 512);
    }

    @Test
    public void testDelete() throws Exception {

        final long inserts = 100000;

        BLinkIndexDataStorage<Sized<Long>, Long> storage = new DummyBLinkIndexDataStorage<>();

        try (BLink<Sized<Long>, Long> blink = new BLink<>(2048L, new LongSizeEvaluator(), new RandomPageReplacementPolicy(10), storage)) {

            for (long l = 0; l < inserts; l++) {
                blink.insert(Sized.valueOf(l), l);
            }

            BLinkMetadata<Sized<Long>> metadata = blink.checkpoint();

            /* Require at least two nodes! */
            assertNotEquals(1, metadata.nodes.size());

            for (long l = 0; l < inserts; l++) {
                assertEquals(l, (long) blink.delete(Sized.valueOf(l)));
            }

            for (long l = 0; l < inserts; l++) {
                assertEquals(null, blink.search(Sized.valueOf(l)));
            }
        }
    }

    @Test
    public void testScan() throws Exception {

        BLinkIndexDataStorage<Sized<Long>, Long> storage = new DummyBLinkIndexDataStorage<>();

        try (BLink<Sized<Long>, Long> blink = new BLink<>(2048L, new LongSizeEvaluator(), new RandomPageReplacementPolicy(10), storage)) {

            final long inserts = 100;

            for (long l = 0; l < inserts; l++) {
                blink.insert(Sized.valueOf(l), l);
            }

            BLinkMetadata<Sized<Long>> metadata = blink.checkpoint();

            /* Require at least two nodes! */
            assertNotEquals(1, metadata.nodes.size());

            long offset = 10;

            for (long l = 0; l < inserts - offset; l++) {

                Stream<Entry<Sized<Long>, Long>> stream = blink.scan(Sized.valueOf(l), Sized.valueOf(l + offset));

                Holder<Long> h = new Holder<>(l);
                Holder<Long> count = new Holder<>(0L);

                StringBuilder builder = new StringBuilder();

                /* Check each value */
                stream.forEach(entry -> {
                    assertEquals(h.value, entry.getValue());
                    h.value++;
                    count.value++;

                    builder.append(entry.getValue()).append(", ");
                });

                builder.setLength(builder.length() - 2);
                System.out.println("start " + l + " end " + (l + offset) + " -> " + builder);

                assertEquals(offset, (long) count.value);

            }
        }
    }

    @Test
    public void testScanHeadNotExistent() throws Exception {

        BLinkIndexDataStorage<Sized<Long>, Long> storage = new DummyBLinkIndexDataStorage<>();

        try (BLink<Sized<Long>, Long> blink = new BLink<>(2048L, new LongSizeEvaluator(), new RandomPageReplacementPolicy(10), storage)) {

            final long headNonExistent = 100;
            final long inserts = 100;

            for (long l = headNonExistent; l < inserts + headNonExistent; l++) {
                blink.insert(Sized.valueOf(l), l);
            }

            BLinkMetadata<Sized<Long>> metadata = blink.checkpoint();

            /* Require at least two nodes! */
            assertNotEquals(1, metadata.nodes.size());

            long offset = 10;

            for (long l = 0; l < headNonExistent - offset; l++) {

                Stream<Entry<Sized<Long>, Long>> stream = blink.scan(Sized.valueOf(l), Sized.valueOf(l + offset));

                Holder<Long> h = new Holder<>(l);
                Holder<Long> count = new Holder<>(0L);

                StringBuilder builder = new StringBuilder();

                /* Check each value */
                stream.forEach(entry -> {
                    assertEquals(h.value, entry.getValue());
                    h.value++;
                    count.value++;

                    builder.append(entry.getValue()).append(", ");
                });

                assertEquals(0, (long) count.value);

            }
        }
    }

    @Test
    public void testScanTailNotExistent() throws Exception {

        BLinkIndexDataStorage<Sized<Long>, Long> storage = new DummyBLinkIndexDataStorage<>();

        try (BLink<Sized<Long>, Long> blink = new BLink<>(2048L, new LongSizeEvaluator(), new RandomPageReplacementPolicy(10), storage)) {

            final long inserts = 100;
            final long tailNonExistent = 100;

            for (long l = 0; l < inserts; l++) {
                blink.insert(Sized.valueOf(l), l);
            }

            BLinkMetadata<Sized<Long>> metadata = blink.checkpoint();

            /* Require at least two nodes! */
            assertNotEquals(1, metadata.nodes.size());

            long offset = 10;

            for (long l = inserts; l < tailNonExistent - offset; l++) {

                Stream<Entry<Sized<Long>, Long>> stream = blink.scan(Sized.valueOf(l), Sized.valueOf(l + offset));

                Holder<Long> h = new Holder<>(l);
                Holder<Long> count = new Holder<>(0L);

                StringBuilder builder = new StringBuilder();

                /* Check each value */
                stream.forEach(entry -> {
                    assertEquals(h.value, entry.getValue());
                    h.value++;
                    count.value++;

                    builder.append(entry.getValue()).append(", ");
                });

                assertEquals(0, (long) count.value);

            }
        }
    }

    @Test
    public void testScanMiddleNotExistent() throws Exception {

        BLinkIndexDataStorage<Sized<Long>, Long> storage = new DummyBLinkIndexDataStorage<>();

        try (BLink<Sized<Long>, Long> blink = new BLink<>(2048L, new LongSizeEvaluator(), new RandomPageReplacementPolicy(10), storage)) {

            final long headInserts = 100;
            final long nonExistents = 100;
            final long tailInserts = 100;

            for (long l = 0; l < headInserts; l++) {
                blink.insert(Sized.valueOf(l), l);
            }

            for (long l = headInserts + nonExistents; l < headInserts + nonExistents + tailInserts; l++) {
                blink.insert(Sized.valueOf(l), l);
            }

            BLinkMetadata<Sized<Long>> metadata = blink.checkpoint();

            /* Require at least two nodes! */
            assertNotEquals(1, metadata.nodes.size());

            long offset = 10;

            for (long l = headInserts; l < headInserts + nonExistents - offset; l++) {

                Stream<Entry<Sized<Long>, Long>> stream = blink.scan(Sized.valueOf(l), Sized.valueOf(l + offset));

                Holder<Long> h = new Holder<>(l);
                Holder<Long> count = new Holder<>(0L);

                StringBuilder builder = new StringBuilder();

                /* Check each value */
                stream.forEach(entry -> {
                    assertEquals(h.value, entry.getValue());
                    h.value++;
                    count.value++;

                    builder.append(entry.getValue()).append(", ");
                });

                assertEquals(0, (long) count.value);

            }
        }
    }

    @Test
    public void testScanDotNotExistent() throws Exception {

        BLinkIndexDataStorage<Sized<Long>, Long> storage = new DummyBLinkIndexDataStorage<>();

        try (BLink<Sized<Long>, Long> blink = new BLink<>(2048L, new LongSizeEvaluator(), new RandomPageReplacementPolicy(10), storage)) {

            final long headInserts = 100;
            final long nonExistents = 10;
            final long tailInserts = 100;

            for (long l = 0; l < headInserts; l++) {
                blink.insert(Sized.valueOf(l), l);
            }

            for (long l = headInserts + nonExistents; l < headInserts + nonExistents + tailInserts; l++) {
                blink.insert(Sized.valueOf(l), l);
            }

            BLinkMetadata<Sized<Long>> metadata = blink.checkpoint();

            /* Require at least two nodes! */
            assertNotEquals(1, metadata.nodes.size());

            long offset = 100;

            for (long l = nonExistents; l < headInserts + nonExistents - offset; l++) {

                Stream<Entry<Sized<Long>, Long>> stream = blink.scan(Sized.valueOf(l), Sized.valueOf(l + offset));

                Holder<Long> h = new Holder<>(l);
                Holder<Long> count = new Holder<>(0L);

                StringBuilder builder = new StringBuilder();

                /* Check each value */
                stream.forEach(entry -> {
                    assertEquals(h.value, entry.getValue());
                    h.value++;
                    count.value++;

                    builder.append(entry.getValue()).append(", ");
                });

                builder.setLength(builder.length() - 2);
                System.out.println("start " + l + " end " + (l + offset) + " -> " + builder);

                assertEquals(offset - nonExistents, (long) count.value);

            }
        }
    }

    @Test
    public void testUnload() throws Exception {

        final int pages = 5;
        final int inserts = 100;
        BLinkIndexDataStorage<Sized<Long>, Long> storage = new DummyBLinkIndexDataStorage<>();

        PageReplacementPolicy policy = new RandomPageReplacementPolicy(pages);

        try (BLink<Sized<Long>, Long> blink = new BLink<>(2048L, new LongSizeEvaluator(), policy, storage)) {

            for (long l = 0; l < inserts; l++) {
                blink.insert(Sized.valueOf(l), l);
            }

            /* Must fill the polocy */
            assertEquals(pages, policy.size());

            assertEquals(inserts, blink.size());

            blink.close();

            /* No pages should remain in memory after unload!! */
            assertEquals(0, policy.size());

            assertEquals(0, blink.size());

        }

    }

    @Test
    public void testScanAndSplit() throws Exception {

        long splitAt;

        try (BLink<Sized<Long>, Long> blink = new BLink<>(1024L, new LongSizeEvaluator(),
                new RandomPageReplacementPolicy(10), new DummyBLinkIndexDataStorage<>())) {

            long l = 0;
            while (blink.nodes() < 2) {
                blink.insert(Sized.valueOf(l), l);
                l++;
            }

            splitAt = l - 1;

        }

        try (BLink<Sized<Long>, Long> blink = new BLink<>(1024L, new LongSizeEvaluator(),
                new RandomPageReplacementPolicy(10), new DummyBLinkIndexDataStorage<>())) {

            long l = 0;
            while (l < splitAt) {
                System.out.println("insert " + l);
                blink.insert(Sized.valueOf(l), l);
                l++;
            }

            Stream<Entry<Sized<Long>, Long>> s = blink.scan(Sized.valueOf(0L), null);

            long keyStream;
            Iterator<Entry<Sized<Long>, Long>> i = s.iterator();
            do {
                keyStream = i.next().getValue();
                System.out.println("read " + keyStream);
            } while (keyStream < splitAt - 4);


            System.out.println("insert " + splitAt);
            blink.insert(Sized.valueOf(splitAt), splitAt);

            while (i.hasNext()) {

                long nowStream = i.next().getValue();
                if (nowStream < keyStream) {
                    Assert.fail("Unordered!");
                }
                keyStream = nowStream;
                System.out.println("read " + keyStream);
            }

        }

    }

    /**
     * Sums the size of every node in given checkpoint metadata. When every node of the tree is loaded it must be
     * equal to the memory accounted as used by the tree.
     */
    private static long sumNodeBytes(BLinkMetadata<?> metadata) {
        return metadata.nodes.stream().mapToLong(n -> n.bytes).sum();
    }

    @Test
    public void testUsedMemoryOfEmptyTree() throws Exception {

        BLinkIndexDataStorage<Sized<Long>, Long> storage = new DummyBLinkIndexDataStorage<>();

        BLink<Sized<Long>, Long> blink = new BLink<>(1024L, new LongSizeEvaluator(), new RandomPageReplacementPolicy(100), storage);
        try {

            /* Just the root node */
            BLinkMetadata<Sized<Long>> metadata = blink.checkpoint();
            assertEquals(1, metadata.nodes.size());
            assertTrue(blink.getUsedMemory() > 0);
            assertEquals(sumNodeBytes(metadata), blink.getUsedMemory());

        } finally {
            blink.close();
        }

        assertEquals(0, blink.getUsedMemory());
    }

    @Test
    public void testUsedMemoryAfterRootSplits() throws Exception {

        BLinkIndexDataStorage<Sized<Long>, Long> storage = new DummyBLinkIndexDataStorage<>();

        BLink<Sized<Long>, Long> blink = new BLink<>(1024L, new LongSizeEvaluator(), new RandomPageReplacementPolicy(10_000), storage);
        try {

            for (long l = 0; l < 2000; l++) {
                blink.insert(Sized.valueOf(l), l);
            }

            /* The root split more than once, and with a policy big enough no node was ever unloaded */
            BLinkMetadata<Sized<Long>> metadata = blink.checkpoint();
            assertTrue(metadata.topheight >= 3);
            assertEquals(sumNodeBytes(metadata), blink.getUsedMemory());

        } finally {
            blink.close();
        }

        assertEquals(0, blink.getUsedMemory());
    }

    @Test
    public void testUsedMemoryAfterRootSplitsWithUnloads() throws Exception {

        BLinkIndexDataStorage<Sized<Long>, Long> storage = new DummyBLinkIndexDataStorage<>();

        /* A tiny policy keeps unloading nodes, roots included */
        BLink<Sized<Long>, Long> blink = new BLink<>(1024L, new LongSizeEvaluator(), new RandomPageReplacementPolicy(3), storage);
        try {

            for (long l = 0; l < 2000; l++) {
                blink.insert(Sized.valueOf(l), l);
            }

            for (long l = 0; l < 2000; l++) {
                assertEquals(l, (long) blink.search(Sized.valueOf(l)));
            }

            assertTrue(blink.checkpoint().topheight >= 3);

        } finally {
            blink.close();
        }

        assertEquals(0, blink.getUsedMemory());
    }

    @Test
    public void testUsedMemoryAfterTruncate() throws Exception {

        BLinkIndexDataStorage<Sized<Long>, Long> storage = new DummyBLinkIndexDataStorage<>();

        BLink<Sized<Long>, Long> blink = new BLink<>(1024L, new LongSizeEvaluator(), new RandomPageReplacementPolicy(10_000), storage);
        try {

            for (long l = 0; l < 2000; l++) {
                blink.insert(Sized.valueOf(l), l);
            }

            blink.truncate();

            /* Just the new root node */
            BLinkMetadata<Sized<Long>> metadata = blink.checkpoint();
            assertEquals(1, metadata.nodes.size());
            assertTrue(blink.getUsedMemory() > 0);
            assertEquals(sumNodeBytes(metadata), blink.getUsedMemory());

            for (long l = 0; l < 2000; l++) {
                blink.insert(Sized.valueOf(l), l);
            }

            metadata = blink.checkpoint();
            assertEquals(sumNodeBytes(metadata), blink.getUsedMemory());

        } finally {
            blink.close();
        }

        assertEquals(0, blink.getUsedMemory());
    }

    @Test
    public void testUsedMemoryAfterRestore() throws Exception {

        BLinkIndexDataStorage<Sized<Long>, Long> storage = new DummyBLinkIndexDataStorage<>();

        BLinkMetadata<Sized<Long>> metadata;
        try (BLink<Sized<Long>, Long> blink = new BLink<>(1024L, new LongSizeEvaluator(), new RandomPageReplacementPolicy(10_000), storage)) {
            for (long l = 0; l < 1000; l++) {
                blink.insert(Sized.valueOf(l), l);
            }
            metadata = blink.checkpoint();
        }

        BLink<Sized<Long>, Long> blink = new BLink<>(1024L, new LongSizeEvaluator(), new RandomPageReplacementPolicy(10_000), storage, metadata);
        try {

            /* Restored nodes are loaded only on demand */
            assertEquals(0, blink.getUsedMemory());

            for (long l = 0; l < 1000; l++) {
                assertEquals(l, (long) blink.search(Sized.valueOf(l)));
            }

            /* Every node is loaded now */
            assertEquals(sumNodeBytes(metadata), blink.getUsedMemory());

            /* Grow the restored tree until its root splits again */
            long l = 1000;
            while (blink.checkpoint().topheight == metadata.topheight) {
                for (long end = l + 1000; l < end; l++) {
                    blink.insert(Sized.valueOf(l), l);
                }
            }

            assertEquals(sumNodeBytes(blink.checkpoint()), blink.getUsedMemory());

        } finally {
            blink.close();
        }

        assertEquals(0, blink.getUsedMemory());
    }

    /**
     * A policy that keeps nothing in memory: every page it is given is immediately handed back as the page to
     * unload. Since the thread that loads a page still holds its load lock it can't unload it at once, and defers
     * the unload until the lock has been released, while the operation that loaded the page is still running.
     * This is what a concurrent eviction does in the worst possible moment, made deterministic.
     */
    private static final class EvictOnLoadPolicy implements PageReplacementPolicy {

        @Override
        public void pageHit(Page<?> page) {
        }

        @Override
        public Page.Metadata add(Page<?> page) {
            return new Page.Metadata(page.owner, page.pageId);
        }

        @Override
        public boolean remove(Page<?> page) {
            return false;
        }

        @Override
        public <P extends Page<?>> void remove(Collection<P> pages) {
        }

        @Override
        public int size() {
            return 0;
        }

        @Override
        public int capacity() {
            return 1;
        }

        @Override
        public void clear() {
        }
    }

    /**
     * Values of different sizes, so that replacing a value changes the size of the node holding it.
     */
    private static final class VariableValueSizeEvaluator implements SizeEvaluator<Sized<Long>, Long> {

        private static final Sized<Long> THE_BIGGEST_LONG = Sized.valueOf(Long.MAX_VALUE);

        @Override
        public long evaluateKey(Sized<Long> key) {
            return key.getEstimatedSize();
        }

        @Override
        public long evaluateValue(Long value) {
            return 8L + (value % 4) * 8L;
        }

        @Override
        public long evaluateAll(Sized<Long> key, Long value) {
            return evaluateKey(key) + evaluateValue(value);
        }

        @Override
        public Sized<Long> getPosiviveInfinityKey() {
            return THE_BIGGEST_LONG;
        }
    }

    /**
     * Nodes unloaded while an insert, update, delete, split or merge is changing them must still release exactly
     * the memory they account: with a policy that unloads every node as soon as possible no node stays loaded
     * after an operation, so no memory may remain accounted as used.
     */
    @Test
    public void testUsedMemoryWhenNodesAreUnloadedDuringUpdates() throws Exception {

        BLinkIndexDataStorage<Sized<Long>, Long> storage = new DummyBLinkIndexDataStorage<>();

        long keys = 2000;

        BLink<Sized<Long>, Long> blink = new BLink<>(1024L, new VariableValueSizeEvaluator(), new EvictOnLoadPolicy(), storage);
        try {

            assertEquals(0, blink.getUsedMemory());

            /* Inserts split leaves and internal nodes, and grow the root */
            for (long l = 0; l < keys; l++) {
                blink.insert(Sized.valueOf(l), l);
                assertEquals("after inserting " + l, 0, blink.getUsedMemory());
            }

            /* Updates replace values with values of a different size */
            for (long l = 0; l < keys; l++) {
                assertEquals(l, (long) blink.insert(Sized.valueOf(l), l + 1));
                assertEquals("after updating " + l, 0, blink.getUsedMemory());
            }

            /* Conditional updates too */
            for (long l = 0; l < keys; l++) {
                assertTrue(blink.insert(Sized.valueOf(l), l + 2, l + 1));
                assertEquals("after conditionally updating " + l, 0, blink.getUsedMemory());
            }

            assertTrue(blink.checkpoint().topheight >= 3);
            assertEquals(0, blink.getUsedMemory());

            /* Deletes merge nodes and remove their links from parents */
            for (long l = 0; l < keys - 10; l++) {
                assertEquals(l + 2, (long) blink.delete(Sized.valueOf(l)));
                assertEquals("after deleting " + l, 0, blink.getUsedMemory());
            }

            for (long l = 0; l < keys; l++) {
                Long expected = l < keys - 10 ? null : l + 2;
                assertEquals(expected, blink.search(Sized.valueOf(l)));
            }
            assertEquals(0, blink.getUsedMemory());

            blink.checkpoint();
            assertEquals(0, blink.getUsedMemory());

        } finally {
            blink.close();
        }

        assertEquals(0, blink.getUsedMemory());
    }

    /**
     * Hands every size evaluation to a callback before evaluating it, to run code at a precise point of a tree
     * operation.
     */
    private static final class HookedSizeEvaluator implements SizeEvaluator<Sized<Long>, Long> {

        private final LongSizeEvaluator delegate = new LongSizeEvaluator();

        private volatile Runnable hook = () -> {
        };

        @Override
        public long evaluateKey(Sized<Long> key) {
            hook.run();
            return delegate.evaluateKey(key);
        }

        @Override
        public long evaluateValue(Long value) {
            hook.run();
            return delegate.evaluateValue(value);
        }

        @Override
        public long evaluateAll(Sized<Long> key, Long value) {
            hook.run();
            return delegate.evaluateAll(key, value);
        }

        @Override
        public Sized<Long> getPosiviveInfinityKey() {
            return delegate.getPosiviveInfinityKey();
        }
    }

    /**
     * The new right node of a split is already among the tree nodes while the split moves entries into it, so it
     * can be asked to unload (the tree is the owner of its pages and any page id can be unloaded at any time). That
     * unload must wait until the split is over: otherwise it would drop the node map while the split is still
     * filling it, and release a size the split has not set yet.
     * <p>
     * The size evaluator runs inside the split, while it holds the load lock of the node being split, so the first
     * evaluation done after the right node has been allocated is used to request the unload of the right node from
     * another thread and to wait until that thread either parks waiting for the right node load lock or completes
     * the unload.
     * </p>
     */
    @Test
    public void testNewRightNodeIsNotUnloadedWhileSplitFillsIt() throws Exception {

        /* The root leaf is node 1, its first split allocates node 2 as its right sibling */
        final long rightNodeId = 2L;

        BLinkIndexDataStorage<Sized<Long>, Long> storage = new DummyBLinkIndexDataStorage<>();
        HookedSizeEvaluator evaluator = new HookedSizeEvaluator();

        AtomicReference<Thread> unloader = new AtomicReference<>();
        AtomicReference<Throwable> unloaderError = new AtomicReference<>();
        AtomicReference<Thread.State> unloaderStateDuringSplit = new AtomicReference<>();
        AtomicReference<Object> unloaderBlockerDuringSplit = new AtomicReference<>();

        /* Plenty of room in the policy: no node gets unloaded but the one the test asks for */
        BLink<Sized<Long>, Long> blink = new BLink<>(1024L, evaluator, new RandomPageReplacementPolicy(10_000), storage);
        try {

            evaluator.hook = () -> {

                /* Just nodes 1 and 2: the first split has allocated its right node and is moving entries */
                if (blink.nodes() != 2 || unloader.get() != null) {
                    return;
                }

                Thread thread = new Thread(() -> {
                    try {
                        blink.unload(rightNodeId);
                    } catch (Throwable t) {
                        unloaderError.set(t);
                    }
                }, "right-node-unloader");
                unloader.set(thread);
                thread.start();

                /*
                 * State and blocker are read together at every round: a parked thread can wake up spuriously and
                 * park again, and in between it is not waiting and has no blocker.
                 */
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
                Thread.State state = thread.getState();
                Object blocker = LockSupport.getBlocker(thread);
                while (!(state == Thread.State.WAITING && blocker != null) && state != Thread.State.TERMINATED
                        && System.nanoTime() < deadline) {
                    Thread.yield();
                    state = thread.getState();
                    blocker = LockSupport.getBlocker(thread);
                }
                unloaderStateDuringSplit.set(state);
                unloaderBlockerDuringSplit.set(blocker);
            };

            long keys = 0;
            Throwable splitError = null;
            try {
                while (unloader.get() == null) {
                    blink.insert(Sized.valueOf(keys), keys);
                    ++keys;
                }
            } catch (Throwable t) {
                splitError = t;
            }

            assertNotNull("no split happened", unloader.get());
            unloader.get().join(TimeUnit.SECONDS.toMillis(30));
            assertFalse("the unload of the right node never completed", unloader.get().isAlive());

            assertEquals("the right node must not be unloaded while the split fills it",
                    Thread.State.WAITING, unloaderStateDuringSplit.get());

            /*
             * The unloader must have been parked on a load lock, not waiting for anything else: unload(2) takes no
             * lock but the load lock of node 2, so a ReentrantReadWriteLock synchronizer as blocker can only be
             * that one. The node and its lock are private to the tree, hence the check on the synchronizer class
             * rather than on the lock instance.
             */
            Object blocker = unloaderBlockerDuringSplit.get();
            assertNotNull("the unloader was not parked on a lock", blocker);
            assertEquals("the unloader was not parked on the right node load lock",
                    ReentrantReadWriteLock.class, blocker.getClass().getEnclosingClass());
            assertNull(splitError);
            assertNull(unloaderError.get());

            evaluator.hook = () -> {
            };

            /*
             * Once the split is over, normalize adds node 2 to the page replacement policy although the test has
             * already unloaded it. That cannot happen in production, where nothing can unload the new right node
             * before normalize hands it to the policy: evictions only pick nodes the policy knows, and checkpoint,
             * close and truncate never run together with updates. It is harmless here: the policy has room for
             * every node, so it never picks node 2 as a victim (and unloading a node no longer loaded does nothing
             * anyway); the searches below load node 2 again, which just adds it to the policy once more, and close
             * unloads every node the tree knows.
             */
            for (long l = 0; l < keys; l++) {
                assertEquals(l, (long) blink.search(Sized.valueOf(l)));
            }

        } finally {
            blink.close();
        }

        /* The unloaded right node released exactly the size the split gave it */
        assertEquals(0, blink.getUsedMemory());
    }

    /**
     * A scan that has read every entry of a leaf in range goes on checking whether the leaf got more entries in
     * range from a merge with its right sibling, done while the scan wasn't looking: here the range ends before
     * the merged entries, so there is nothing more to read in the leaf and the scan has to move on from it to its
     * right, or stop when nothing is left at its right.
     */
    @Test
    public void testScanAfterMergeAddsNoEntriesInRange() throws Exception {
        /* After the merge the leaf has a right sibling... */
        scanAfterMergeAddsNoEntriesInRange(3);
        /* ... or is the last leaf */
        scanAfterMergeAddsNoEntriesInRange(2);
    }

    private static void scanAfterMergeAddsNoEntriesInRange(int leaves) throws Exception {

        BLinkIndexDataStorage<Sized<Long>, Long> storage = new DummyBLinkIndexDataStorage<>();

        try (BLink<Sized<Long>, Long> blink = new BLink<>(4096L, new LongSizeEvaluator(), new RandomPageReplacementPolicy(10_000), storage)) {

            long keys = 0;
            while (leaves(blink.checkpoint()) < leaves) {
                blink.insert(Sized.valueOf(keys), keys);
                ++keys;
            }

            final Sized<Long> firstLeafRightsep = firstLeaf(blink.checkpoint()).rightsep;
            final long firstLeafLastKey = firstLeafRightsep.dummy;

            /* Read every entry of the range, all of them in the first leaf */
            final long rangeEnd = 3L;
            assertTrue(firstLeafLastKey > rangeEnd);
            Iterator<Entry<Sized<Long>, Long>> scan = blink.scan(Sized.valueOf(0L), Sized.valueOf(rangeEnd)).iterator();
            for (long l = 0; l < rangeEnd; l++) {
                assertEquals(l, (long) scan.next().getValue());
            }

            /* Delete entries of the first leaf out of range until it merges with its right sibling */
            long delete = firstLeafLastKey;
            while (firstLeaf(blink.checkpoint()).rightsep.compareTo(firstLeafRightsep) == 0) {
                assertTrue("first leaf never merged", delete >= rangeEnd);
                assertEquals(delete, (long) blink.delete(Sized.valueOf(delete)));
                --delete;
            }
            assertEquals(leaves - 1, leaves(blink.checkpoint()));
            assertEquals(leaves == 2, firstLeaf(blink.checkpoint()).rightsep.dummy == Long.MAX_VALUE);

            /* The merge brought in entries, but none of them in range */
            assertFalse(scan.hasNext());

            /* The scan left nothing locked: another thread can still update the leaf */
            CompletableFuture.runAsync(() -> blink.insert(Sized.valueOf(1L), 2L)).get(30, TimeUnit.SECONDS);
            assertEquals(2L, (long) blink.search(Sized.valueOf(1L)));
        }
    }

    /**
     * A scan with no lower bound starts from the first leaf. When that leaf has no entries in range and is not the
     * last leaf, the scan has to look at its right before finding out that nothing is left in range, having read
     * nothing yet: it must neither fail nor leave the first leaf locked.
     */
    @Test
    public void testScanWithoutLowerBoundBelowEveryKey() throws Exception {

        BLinkIndexDataStorage<Sized<Long>, Long> storage = new DummyBLinkIndexDataStorage<>();

        try (BLink<Sized<Long>, Long> blink = new BLink<>(2048L, new LongSizeEvaluator(), new RandomPageReplacementPolicy(10_000), storage)) {

            final long firstKey = 100;
            final long lastKey = 400;
            for (long l = firstKey; l < lastKey; l++) {
                blink.insert(Sized.valueOf(l), l);
            }

            /* Several leaves: the first one has a right sibling */
            assertTrue(leaves(blink.checkpoint()) > 2);

            final Sized<Long> below = Sized.valueOf(firstKey / 2);
            final Sized<Long> first = Sized.valueOf(firstKey);

            assertScanLeavesNothingLocked(blink, () -> blink.scan(null, below), Collections.emptyList());
            assertScanLeavesNothingLocked(blink, () -> blink.scan(null, below, false), Collections.emptyList());
            assertScanLeavesNothingLocked(blink, () -> blink.scan(null, below, true), Collections.emptyList());
            /* The upper bound is the first key, excluded */
            assertScanLeavesNothingLocked(blink, () -> blink.scan(null, first), Collections.emptyList());
            assertScanLeavesNothingLocked(blink, () -> blink.scan(null, first, false), Collections.emptyList());
            /* The upper bound is the first key, included */
            assertScanLeavesNothingLocked(blink, () -> blink.scan(null, first, true), Collections.singletonList(firstKey));
        }
    }

    /**
     * A scan with no lower bound whose range spans several leaves returns every entry in range exactly once, in
     * order.
     */
    @Test
    public void testScanWithoutLowerBoundSpanningSeveralLeaves() throws Exception {

        BLinkIndexDataStorage<Sized<Long>, Long> storage = new DummyBLinkIndexDataStorage<>();

        try (BLink<Sized<Long>, Long> blink = new BLink<>(2048L, new LongSizeEvaluator(), new RandomPageReplacementPolicy(10_000), storage)) {

            final long firstKey = 100;
            final long lastKey = 400;
            for (long l = firstKey; l < lastKey; l++) {
                blink.insert(Sized.valueOf(l), l);
            }

            BLinkMetadata<Sized<Long>> metadata = blink.checkpoint();
            assertTrue(leaves(metadata) > 2);

            /* Beyond the end of the first leaf */
            final long end = 300;
            assertTrue(firstLeaf(metadata).rightsep.dummy < end);

            assertScanLeavesNothingLocked(blink, () -> blink.scan(null, Sized.valueOf(end)), range(firstKey, end));
            assertScanLeavesNothingLocked(blink, () -> blink.scan(null, Sized.valueOf(end), false), range(firstKey, end));
            assertScanLeavesNothingLocked(blink, () -> blink.scan(null, Sized.valueOf(end), true), range(firstKey, end + 1));
            assertScanLeavesNothingLocked(blink, () -> blink.scan(null, null), range(firstKey, lastKey));
            assertScanLeavesNothingLocked(blink, () -> blink.scan(null, Sized.valueOf(lastKey)), range(firstKey, lastKey));
        }
    }

    /**
     * A scan with no lower bound that found nothing in range in the first leaf finds out later that the leaf has
     * merged with its right sibling meanwhile: it must look again into the leaf, having read nothing yet, and go
     * on to its right.
     */
    @Test
    public void testScanWithoutLowerBoundAfterMerge() throws Exception {

        BLinkIndexDataStorage<Sized<Long>, Long> storage = new DummyBLinkIndexDataStorage<>();

        try (BLink<Sized<Long>, Long> blink = new BLink<>(4096L, new LongSizeEvaluator(), new RandomPageReplacementPolicy(10_000), storage)) {

            final long firstKey = 100;
            long keys = firstKey;
            while (leaves(blink.checkpoint()) < 3) {
                blink.insert(Sized.valueOf(keys), keys);
                ++keys;
            }

            final Sized<Long> firstLeafRightsep = firstLeaf(blink.checkpoint()).rightsep;

            /* The scan reads the first leaf as soon as it is created, finding nothing in range */
            final long end = firstKey / 2;
            Iterator<Entry<Sized<Long>, Long>> scan = blink.scan(null, Sized.valueOf(end)).iterator();

            /* Delete entries of the first leaf until it merges with its right sibling */
            long delete = firstLeafRightsep.dummy;
            while (firstLeaf(blink.checkpoint()).rightsep.compareTo(firstLeafRightsep) == 0) {
                assertTrue("first leaf never merged", delete >= firstKey);
                assertEquals(delete, (long) blink.delete(Sized.valueOf(delete)));
                --delete;
            }
            assertEquals(2, leaves(blink.checkpoint()));

            assertFalse(scan.hasNext());

            /* The scan left nothing locked: another thread can still update the first leaf */
            CompletableFuture.runAsync(() -> blink.insert(Sized.valueOf(0L), 0L)).get(30, TimeUnit.SECONDS);
            assertEquals(0L, (long) blink.search(Sized.valueOf(0L)));
        }
    }

    /**
     * Runs the scan to its end and checks the values it returns, then checks that the scan left nothing locked
     * by inserting and deleting a key lower than every other key, which lands in the first leaf, from another
     * thread: a lock left on the first leaf would make it wait forever, so it fails after a timeout instead.
     */
    private static void assertScanLeavesNothingLocked(BLink<Sized<Long>, Long> blink,
            Supplier<Stream<Entry<Sized<Long>, Long>>> scan, List<Long> expected) throws Exception {

        List<Long> values = null;
        Throwable scanError = null;
        try {
            values = scan.get().map(Entry::getValue).collect(Collectors.toList());
        } catch (Throwable t) {
            scanError = t;
        }

        final Sized<Long> lowest = Sized.valueOf(-1L);
        try {
            CompletableFuture.runAsync(() -> {
                blink.insert(lowest, -1L);
                blink.delete(lowest);
            }).get(30, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            AssertionError error = new AssertionError("the scan left the first leaf locked", e);
            if (scanError != null) {
                error.addSuppressed(scanError);
            }
            throw error;
        }

        if (scanError != null) {
            throw new AssertionError("the scan failed", scanError);
        }

        assertEquals(expected, values);
    }

    private static List<Long> range(long from, long to) {
        return LongStream.range(from, to).boxed().collect(Collectors.toList());
    }

    /**
     * A scan moving right from a leaf whose entries in range it has all read releases the leaf lock before locking
     * its right sibling. Meanwhile the leaf can absorb that sibling in a merge, emptying it, and then lose every
     * entry it got from the merge: the scan finds the sibling empty and follows its outlink back to the leaf, whose
     * right separator has grown, but which holds only keys the scan has already read. The scan must go on to the
     * leaves at its right instead of ending there, silently missing every following entry in range.
     * <p>
     * The tree is changed by the scan thread itself, at the point where the scan holds no lock at all.
     * </p>
     * <p>
     * After the change the leaf holds 61, 62 and 100 and its right separator has grown from 100 to 150, while the
     * leaves at its right still hold 160..400. Each range end is checked with and without lower bound, every time on
     * a fresh tree, since the scenario changes it.
     * </p>
     */
    @Test
    public void testScanGoesOnAfterJumpingBackToAMergedLeafWithNothingLeftInRange() throws Exception {
        for (boolean lowerBound : new boolean[] {true, false}) {
            /* No upper bound, as a full primary key scan */
            scanGoesOnAfterJumpingBackToAMergedLeafWithNothingLeftInRange(lowerBound, null, false,
                    concat(tens(10, 100), tens(160, 400)));
            scanGoesOnAfterJumpingBackToAMergedLeafWithNothingLeftInRange(lowerBound, 400L, true,
                    concat(tens(10, 100), tens(160, 400)));
            scanGoesOnAfterJumpingBackToAMergedLeafWithNothingLeftInRange(lowerBound, 400L, false,
                    concat(tens(10, 100), tens(160, 390)));
            /* Just past the grown right separator: only the first key of the next leaf */
            scanGoesOnAfterJumpingBackToAMergedLeafWithNothingLeftInRange(lowerBound, 160L, true,
                    concat(tens(10, 100), tens(160, 160)));
            /* Up to the grown right separator: nothing in range at its right, the scan ends on the merged leaf */
            scanGoesOnAfterJumpingBackToAMergedLeafWithNothingLeftInRange(lowerBound, 150L, true,
                    tens(10, 100));
            scanGoesOnAfterJumpingBackToAMergedLeafWithNothingLeftInRange(lowerBound, 150L, false,
                    tens(10, 100));
        }
    }

    /**
     * Keys from {@code from} to {@code to}, both inclusive, ten apart.
     */
    private static List<Long> tens(long from, long to) {
        return LongStream.rangeClosed(0, (to - from) / 10).map(i -> from + 10 * i).boxed().collect(Collectors.toList());
    }

    private static List<Long> concat(List<Long> first, List<Long> second) {
        List<Long> result = new ArrayList<>(first);
        result.addAll(second);
        return result;
    }

    private static void scanGoesOnAfterJumpingBackToAMergedLeafWithNothingLeftInRange(
            boolean lowerBound, Long end, boolean inclusive, List<Long> expected) throws Exception {

        String variant = "scan from " + (lowerBound ? "0" : "null") + " to " + end + (inclusive ? " inclusive" : " exclusive");

        BLinkIndexDataStorage<Sized<Long>, Long> storage = new DummyBLinkIndexDataStorage<>();

        /*
         * Every entry takes 74 bytes and a node 408 bytes more: with 1024 bytes pages a leaf splits when it gets a
         * ninth entry, keeping five of them, and merges with its right sibling when it is left with just one entry.
         */
        try (BLink<Sized<Long>, Long> blink = new BLink<>(1024L, new LongSizeEvaluator(), new RandomPageReplacementPolicy(10_000), storage)) {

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
            CompletableFuture.runAsync(() -> {
                blink.insert(Sized.valueOf(101L), 101L);
                for (long l = 151; l <= lastKey + 1; l += 50) {
                    blink.insert(Sized.valueOf(l), l);
                }
            }).get(30, TimeUnit.SECONDS);
        }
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

    private static long leaves(BLinkMetadata<?> metadata) {
        return metadata.nodes.stream().filter(n -> n.leaf).count();
    }

    private static <K> BLinkNodeMetadata<K> firstLeaf(BLinkMetadata<K> metadata) {
        return metadata.nodes.stream().filter(n -> n.id == metadata.first).findFirst().get();
    }

}
