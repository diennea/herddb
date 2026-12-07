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

package herddb.collections;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import herddb.core.TableSpaceManager;
import herddb.model.TableSpace;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * The maps keep nothing that could be replayed: a failure (for instance a full disk while spilling)
 * is final, and the maps must refuse every write instead of silently losing their data, while still
 * reading what they hold.
 */
public class CollectionsManagerFailureTest {

    @Rule
    public TemporaryFolder tmpDir = new TemporaryFolder();

    @Test
    public void failedManagerIsNotRestartedRefusesWritesAndAllowsReads() throws Exception {
        try (CollectionsManager manager = CollectionsManager.builder()
                .maxMemory(10 * 1024 * 1024)
                .tmpDirectory(tmpDir.newFolder().toPath())
                .build()) {
            manager.start();
            assertFalse(manager.isFailed());
            try (TmpMap<Integer, String> map = manager.<String>newMap().withIntKeys().build()) {
                for (int i = 0; i < 100; i++) {
                    map.put(i, "v" + i);
                }
                assertEquals("v5", map.get(5));

                TableSpaceManager failed = manager.getServer().getTableSpaceManager(TableSpace.DEFAULT);
                failed.setFailed("simulated failure", null);
                // a few passes of the activator, which runs at least once a second
                long end = System.currentTimeMillis() + 3000;
                while (System.currentTimeMillis() < end) {
                    assertSame("the tablespace of the maps must not be restarted",
                            failed, manager.getServer().getTableSpaceManager(TableSpace.DEFAULT));
                    Thread.sleep(100);
                }
                assertTrue(manager.isFailed());

                // reads still work, and see every value written before the failure
                assertEquals("v5", map.get(5));
                assertTrue(map.containsKey(99));
                assertFalse(map.containsKey(1000));
                AtomicInteger values = new AtomicInteger();
                map.forEach((k, v) -> {
                    assertEquals("v" + k, v);
                    values.incrementAndGet();
                    return true;
                });
                assertEquals(100, values.get());
                AtomicInteger keys = new AtomicInteger();
                map.forEachKey(k -> {
                    keys.incrementAndGet();
                    return true;
                });
                assertEquals(100, keys.get());

                // writes are refused
                try {
                    map.put(1000, "x");
                    fail();
                } catch (CollectionsException expected) {
                }
                try {
                    map.remove(1);
                    fail();
                } catch (CollectionsException expected) {
                }
                try {
                    map.clear();
                    fail();
                } catch (CollectionsException expected) {
                }
                assertEquals("v1", map.get(1));
                assertEquals(100, map.size());
                try {
                    manager.newMap();
                    fail();
                } catch (IllegalStateException expected) {
                }
            }
        }
    }
}
