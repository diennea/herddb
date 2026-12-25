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

import static herddb.utils.TestUtils.expectThrows;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import herddb.model.StatementExecutionException;
import org.junit.Test;

public class TransactionIdAllocatorTest {

    private static void assertExhausted(TransactionIdAllocator allocator) {
        StatementExecutionException error = expectThrows(StatementExecutionException.class, allocator::next);
        assertTrue(error.getMessage(), error.getMessage().contains("transaction ids are exhausted"));
    }

    @Test
    public void floorForEpoch() {
        assertEquals(32, TransactionIdAllocator.EPOCH_SHIFT);
        assertEquals(Integer.MAX_VALUE, TransactionIdAllocator.MAX_EPOCH);
        assertEquals(0, TransactionIdAllocator.floorForEpoch(0));
        assertEquals(1L << 32, TransactionIdAllocator.floorForEpoch(1));
        assertEquals(12345L << 32, TransactionIdAllocator.floorForEpoch(12345));
        long maxFloor = TransactionIdAllocator.floorForEpoch(TransactionIdAllocator.MAX_EPOCH);
        assertEquals((long) Integer.MAX_VALUE << 32, maxFloor);
        assertTrue(maxFloor > 0);
        // the range of the largest epoch ends exactly at Long.MAX_VALUE
        assertEquals(Long.MAX_VALUE, maxFloor + 0xFFFFFFFFL);
        // 63 bit ledger ids cannot be shifted, no floor
        assertEquals(0, TransactionIdAllocator.floorForEpoch(TransactionIdAllocator.MAX_EPOCH + 1));
        assertEquals(0, TransactionIdAllocator.floorForEpoch(Long.MAX_VALUE));
        assertEquals(0, TransactionIdAllocator.floorForEpoch(-1));
    }

    @Test
    public void idsStartFromOneAndGrow() throws Exception {
        TransactionIdAllocator allocator = new TransactionIdAllocator("ts");
        assertEquals(1, allocator.next());
        assertEquals(2, allocator.next());
        assertEquals(3, allocator.next());
    }

    @Test
    public void observeOnlyRaises() throws Exception {
        TransactionIdAllocator allocator = new TransactionIdAllocator("ts");
        allocator.observe(10);
        assertEquals(11, allocator.next());
        // lower, zero and negative ids are ignored
        allocator.observe(5);
        allocator.observe(0);
        allocator.observe(-1);
        allocator.observe(Long.MIN_VALUE);
        assertEquals(12, allocator.next());
        allocator.observe(12);
        assertEquals(13, allocator.next());
    }

    @Test
    public void seedForEpoch() throws Exception {
        TransactionIdAllocator allocator = new TransactionIdAllocator("ts");
        // epoch 0 has no floor
        allocator.seedForEpoch(0);
        assertEquals(1, allocator.next());

        allocator.seedForEpoch(3);
        assertEquals((3L << 32), allocator.next());
        assertEquals((3L << 32) + 1, allocator.next());

        // ids already observed above the floor win
        allocator.observe((5L << 32) + 100);
        allocator.seedForEpoch(4);
        assertEquals((5L << 32) + 101, allocator.next());

        // an epoch too large to be shifted leaves the ids as they are
        allocator.seedForEpoch(TransactionIdAllocator.MAX_EPOCH + 1);
        assertEquals((5L << 32) + 102, allocator.next());
        allocator.seedForEpoch(-1);
        assertEquals((5L << 32) + 103, allocator.next());
    }

    @Test
    public void seedForTheLargestEpoch() throws Exception {
        TransactionIdAllocator allocator = new TransactionIdAllocator("ts");
        allocator.seedForEpoch(TransactionIdAllocator.MAX_EPOCH);
        assertEquals(TransactionIdAllocator.MAX_EPOCH << 32, allocator.next());
    }

    /**
     * The counter saturates at Long.MAX_VALUE, which is never issued: once exhausted it stays
     * exhausted, and observing ids issued earlier, of transactions still running, must not bring
     * it back down to ids that were already issued.
     */
    @Test
    public void exhaustedIdsStayExhausted() throws Exception {
        TransactionIdAllocator allocator = new TransactionIdAllocator("ts");
        long running = allocator.next();
        allocator.observe(Long.MAX_VALUE - 2);
        assertEquals(Long.MAX_VALUE - 1, allocator.next());
        for (int i = 0; i < 3; i++) {
            assertExhausted(allocator);
        }
        allocator.observe(running);
        allocator.observe(-1);
        allocator.seedForEpoch(1);
        assertExhausted(allocator);
    }

    @Test
    public void observingLongMaxValueExhaustsIds() throws Exception {
        TransactionIdAllocator allocator = new TransactionIdAllocator("ts");
        allocator.observe(Long.MAX_VALUE);
        assertExhausted(allocator);
        assertExhausted(allocator);
    }
}
