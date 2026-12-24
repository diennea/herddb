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
import static org.junit.Assert.assertFalse;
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
    }

    @Test
    public void testLocalDatabaseIdsDifferingOnlyInTheFirstCharacterStayDistinct() {
        assertEquals("ab", HerdDBJdbcUrl.parse("jdbc:herddb:local:ab").getLocalDatabaseId());
        assertEquals("cb", HerdDBJdbcUrl.parse("jdbc:herddb:local:cb").getLocalDatabaseId());
    }

    @Test
    public void testLocalDatabaseIdIsTrimmedAndLowerCased() {
        assertEquals("mydb", HerdDBJdbcUrl.parse("jdbc:herddb:local:MyDb ").getLocalDatabaseId());
        assertEquals("mydb", HerdDBJdbcUrl.parse("jdbc:herddb:local: mydb ").getLocalDatabaseId());
        assertEquals("mydb", HerdDBJdbcUrl.parse("jdbc:herddb:local:MYDB").getLocalDatabaseId());
        assertEquals("mydb", HerdDBJdbcUrl.parse("jdbc:herddb:local: MyDb ?a=b").getLocalDatabaseId());
    }

    @Test
    public void testLocalWithEmptyDatabaseIdIsRejected() {
        assertThrows(IllegalArgumentException.class, () -> HerdDBJdbcUrl.parse("jdbc:herddb:local:"));
        assertThrows(IllegalArgumentException.class, () -> HerdDBJdbcUrl.parse("jdbc:herddb:local:   "));
        assertThrows(IllegalArgumentException.class, () -> HerdDBJdbcUrl.parse("jdbc:herddb:local:?a=b"));
        assertThrows(IllegalArgumentException.class, () -> HerdDBJdbcUrl.parse("jdbc:herddb:local:  ?a=b"));
    }

    @Test
    public void testLocalPrefixOfAnotherWordIsRejected() {
        String serverHint = "to connect to a server use jdbc:herddb:server:";

        IllegalArgumentException localhost = assertThrows(IllegalArgumentException.class,
                () -> HerdDBJdbcUrl.parse("jdbc:herddb:localhost:7000"));
        assertTrue(localhost.getMessage(), localhost.getMessage().contains(serverHint));

        IllegalArgumentException localdb = assertThrows(IllegalArgumentException.class,
                () -> HerdDBJdbcUrl.parse("jdbc:herddb:localdb"));
        assertFalse(localdb.getMessage(), localdb.getMessage().contains(serverHint));

        IllegalArgumentException localSpace = assertThrows(IllegalArgumentException.class,
                () -> HerdDBJdbcUrl.parse("jdbc:herddb:local :x"));
        assertFalse(localSpace.getMessage(), localSpace.getMessage().contains(serverHint));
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

        IllegalArgumentException badPort = assertThrows(IllegalArgumentException.class,
                () -> HerdDBJdbcUrl.parse("jdbc:herddb:server:myhost:abc"));
        assertTrue(badPort.getMessage(), badPort.getMessage().contains("invalid url jdbc:herddb:server:myhost:abc"));
        assertThrows(IllegalArgumentException.class, () -> HerdDBJdbcUrl.parse("jdbc:herddb:server:myhost:"));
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
        assertThrows(IllegalArgumentException.class, () -> HerdDBJdbcUrl.parse("jdbc:herddb:foo:bar?a=b"));
    }

    @Test
    public void testErrorMessageLeavesOutTheQueryString() {
        // the query string can carry credentials
        String[] urls = {
            "jdbc:mysql://localhost/db?user=u&password=secret",
            "jdbc:herddb:foo:bar?user=u&password=secret",
            "jdbc:herddb:localhost:7000?user=u&password=secret",
            "jdbc:herddb:local:?user=u&password=secret",
            "jdbc:herddb:server:myhost:abc?user=u&password=secret",
            "?user=u&password=secret"
        };
        for (String url : urls) {
            IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> HerdDBJdbcUrl.parse(url));
            assertTrue(error.getMessage(), error.getMessage().contains(url.substring(0, url.indexOf('?'))));
            assertFalse(error.getMessage(), error.getMessage().contains("secret"));
        }
    }
}
