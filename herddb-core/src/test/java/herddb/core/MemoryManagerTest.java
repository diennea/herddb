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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.Test;

/**
 * Checks how {@link MemoryManager} sizes the data, index and primary key page pools, on every page replacement
 * policy implementation, and how it resolves the policy name.
 *
 * @author diego.salvi
 */
public class MemoryManagerTest {

    private static final long PAGE_SIZE = 1024 * 1024L;

    /**
     * Every accepted policy name, with the implementation it must build.
     */
    private static final Map<String, Class<? extends PageReplacementPolicy>> POLICIES = new LinkedHashMap<>();

    static {
        POLICIES.put("cp", ClockProPolicy.class);
        POLICIES.put("car", ClockAdaptiveReplacement.class);
        POLICIES.put("random", RandomPageReplacementPolicy.class);
    }

    /**
     * A dedicated index pool must be sized on index memory even when index memory is smaller than data memory.
     */
    @Test
    public void indexPoolSmallerThanDataPool() {
        for (Map.Entry<String, Class<? extends PageReplacementPolicy>> policy : POLICIES.entrySet()) {
            MemoryManager manager = new MemoryManager(64 * PAGE_SIZE, 8 * PAGE_SIZE, 16 * PAGE_SIZE, PAGE_SIZE,
                    MemoryManager.policyFactory(policy.getKey()));

            assertImplementations(policy.getValue(), manager);

            assertNotSame(policy.getKey() + ": index pages must not share the data pool when index memory is configured",
                    manager.getDataPageReplacementPolicy(), manager.getIndexPageReplacementPolicy());

            assertEquals(policy.getKey() + ": data pool capacity", 64, manager.getDataPageReplacementPolicy().capacity());
            assertEquals(policy.getKey() + ": index pool capacity", 8, manager.getIndexPageReplacementPolicy().capacity());
            assertEquals(policy.getKey() + ": primary key pool capacity", 16, manager.getPKPageReplacementPolicy().capacity());
        }
    }

    /**
     * A dedicated index pool must be sized on index memory even when index memory is larger than data memory.
     */
    @Test
    public void indexPoolLargerThanDataPool() {
        for (Map.Entry<String, Class<? extends PageReplacementPolicy>> policy : POLICIES.entrySet()) {
            MemoryManager manager = new MemoryManager(8 * PAGE_SIZE, 64 * PAGE_SIZE, 16 * PAGE_SIZE, PAGE_SIZE,
                    MemoryManager.policyFactory(policy.getKey()));

            assertImplementations(policy.getValue(), manager);

            assertNotSame(policy.getKey() + ": index pages must not share the data pool when index memory is configured",
                    manager.getDataPageReplacementPolicy(), manager.getIndexPageReplacementPolicy());

            assertEquals(policy.getKey() + ": data pool capacity", 8, manager.getDataPageReplacementPolicy().capacity());
            assertEquals(policy.getKey() + ": index pool capacity", 64, manager.getIndexPageReplacementPolicy().capacity());
            assertEquals(policy.getKey() + ": primary key pool capacity", 16, manager.getPKPageReplacementPolicy().capacity());
        }
    }

    /**
     * Without index memory there is no dedicated index pool: index pages are handled by the very same policy
     * instance used for data pages, sharing its capacity.
     */
    @Test
    public void indexPoolDisabledSharesTheDataPool() {
        for (Map.Entry<String, Class<? extends PageReplacementPolicy>> policy : POLICIES.entrySet()) {
            MemoryManager manager = new MemoryManager(64 * PAGE_SIZE, 0, 16 * PAGE_SIZE, PAGE_SIZE,
                    MemoryManager.policyFactory(policy.getKey()));

            assertImplementations(policy.getValue(), manager);

            assertSame(policy.getKey() + ": index pages must share the data pool when no index memory is configured",
                    manager.getDataPageReplacementPolicy(), manager.getIndexPageReplacementPolicy());

            assertEquals(policy.getKey() + ": data pool capacity", 64, manager.getDataPageReplacementPolicy().capacity());
            assertEquals(policy.getKey() + ": primary key pool capacity", 16, manager.getPKPageReplacementPolicy().capacity());
        }
    }

    /**
     * Without the system property the public constructor builds CLOCK-Pro policies.
     */
    @Test
    public void defaultPolicyIsClockPro() {
        assumeTrue("the page replacement policy system property is set",
                System.getProperty(MemoryManager.PAGE_REPLACEMENT_POLICY_PROPERTY) == null);

        MemoryManager manager = new MemoryManager(64 * PAGE_SIZE, 8 * PAGE_SIZE, 16 * PAGE_SIZE, PAGE_SIZE);

        assertImplementations(ClockProPolicy.class, manager);
    }

    /**
     * Policy names are case insensitive.
     */
    @Test
    public void policyNameIsCaseInsensitive() {
        assertSame(ClockProPolicy.class, MemoryManager.policyFactory("CP").apply(4).getClass());
        assertSame(ClockAdaptiveReplacement.class, MemoryManager.policyFactory("Car").apply(4).getClass());
        assertSame(RandomPageReplacementPolicy.class, MemoryManager.policyFactory("RANDOM").apply(4).getClass());
    }

    /**
     * An unknown policy name must be rejected, naming the system property, the invalid value and the accepted
     * values, instead of silently falling back to some other policy.
     */
    @Test
    public void unknownPolicyNameIsRejected() {
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> MemoryManager.policyFactory("clockpro"));

        String message = error.getMessage();
        assertTrue(message, message.contains(MemoryManager.PAGE_REPLACEMENT_POLICY_PROPERTY));
        assertTrue(message, message.contains("'clockpro'"));
        for (String accepted : POLICIES.keySet()) {
            assertTrue(message, message.contains(accepted));
        }
    }

    private static void assertImplementations(Class<? extends PageReplacementPolicy> expected, MemoryManager manager) {
        assertSame("data page replacement policy implementation", expected,
                manager.getDataPageReplacementPolicy().getClass());
        assertSame("index page replacement policy implementation", expected,
                manager.getIndexPageReplacementPolicy().getClass());
        assertSame("primary key page replacement policy implementation", expected,
                manager.getPKPageReplacementPolicy().getClass());
    }

}
