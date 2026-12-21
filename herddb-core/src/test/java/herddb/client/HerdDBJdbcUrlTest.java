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

package herddb.client;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import org.junit.Test;

/**
 * Tests {@link HerdDBJdbcUrl}, the parser shared by the client and the server configuration.
 *
 * @author diego.salvi
 */
public class HerdDBJdbcUrlTest {

    @Test
    public void testLocal() {
        HerdDBJdbcUrl bare = HerdDBJdbcUrl.parse("jdbc:herddb:local");
        assertEquals(HerdDBJdbcUrl.Mode.LOCAL, bare.getMode());
        assertNull(bare.getLocalDatabaseId());

        assertNull(HerdDBJdbcUrl.parse("jdbc:herddb:local?autoClose=true").getLocalDatabaseId());

        HerdDBJdbcUrl named = HerdDBJdbcUrl.parse("jdbc:herddb:local:db1");
        assertEquals(HerdDBJdbcUrl.Mode.LOCAL, named.getMode());
        assertEquals("db1", named.getLocalDatabaseId());

        assertEquals("x", HerdDBJdbcUrl.parse("jdbc:herddb:local:x").getLocalDatabaseId());
        assertEquals("mydb", HerdDBJdbcUrl.parse("jdbc:herddb:local: MyDb ?a=b").getLocalDatabaseId());
    }

    @Test
    public void testLocalWithEmptyDatabaseIdIsRejected() {
        assertThrows(IllegalArgumentException.class, () -> HerdDBJdbcUrl.parse("jdbc:herddb:local:"));
        assertThrows(IllegalArgumentException.class, () -> HerdDBJdbcUrl.parse("jdbc:herddb:local:   "));
        assertThrows(IllegalArgumentException.class, () -> HerdDBJdbcUrl.parse("jdbc:herddb:local:?a=b"));
    }

    @Test
    public void testLocalPrefixOfAnotherWordIsRejected() {
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> HerdDBJdbcUrl.parse("jdbc:herddb:localhost:7000"));
        assertTrue(error.getMessage(), error.getMessage().contains("jdbc:herddb:server:"));

        assertThrows(IllegalArgumentException.class, () -> HerdDBJdbcUrl.parse("jdbc:herddb:localdb"));
    }

    @Test
    public void testServer() {
        HerdDBJdbcUrl withPort = HerdDBJdbcUrl.parse("jdbc:herddb:server:myhost:1234?a=b");
        assertEquals(HerdDBJdbcUrl.Mode.SERVER, withPort.getMode());
        assertEquals("myhost", withPort.getHost());
        assertEquals(Integer.valueOf(1234), withPort.getPort());

        HerdDBJdbcUrl withoutPort = HerdDBJdbcUrl.parse("jdbc:herddb:server:myhost");
        assertEquals("myhost", withoutPort.getHost());
        assertNull(withoutPort.getPort());

        assertThrows(NumberFormatException.class, () -> HerdDBJdbcUrl.parse("jdbc:herddb:server:myhost:abc"));
    }

    @Test
    public void testZookeeper() {
        HerdDBJdbcUrl withPath = HerdDBJdbcUrl.parse("jdbc:herddb:zookeeper:myhost:2181/herdtest?a=b");
        assertEquals(HerdDBJdbcUrl.Mode.ZOOKEEPER, withPath.getMode());
        assertEquals("myhost:2181", withPath.getZookeeperAddress());
        assertEquals("/herdtest", withPath.getZookeeperPath());

        HerdDBJdbcUrl withoutPath = HerdDBJdbcUrl.parse("jdbc:herddb:zookeeper:h1:2181,h2:2181");
        assertEquals("h1:2181,h2:2181", withoutPath.getZookeeperAddress());
        assertNull(withoutPath.getZookeeperPath());
    }

    @Test
    public void testUnknownFormIsRejected() {
        assertThrows(IllegalArgumentException.class, () -> HerdDBJdbcUrl.parse("jdbc:mysql://localhost/db"));
        assertThrows(IllegalArgumentException.class, () -> HerdDBJdbcUrl.parse("jdbc:herddb:"));
        assertThrows(IllegalArgumentException.class, () -> HerdDBJdbcUrl.parse("jdbc:herddb:server"));
        assertThrows(IllegalArgumentException.class, () -> HerdDBJdbcUrl.parse("jdbc:herddb:zookeeper"));
        assertThrows(IllegalArgumentException.class, () -> HerdDBJdbcUrl.parse("jdbc:herddb:standalone:myhost:7000"));
    }
}
