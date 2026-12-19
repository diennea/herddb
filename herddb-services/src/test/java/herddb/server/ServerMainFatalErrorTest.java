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

package herddb.server;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import java.io.InputStream;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * The fatal error handler of the server process reaches the database before it boots.
 */
public class ServerMainFatalErrorTest {

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    @Test
    public void fatalErrorHandlerIsRegistered() throws Exception {
        Properties props = new Properties();
        try (InputStream in = ServerMainFatalErrorTest.class.getResourceAsStream("/conf/test.server.properties")) {
            props.load(in);
        }
        props.put(ServerConfiguration.PROPERTY_BASEDIR, folder.newFolder().getAbsolutePath());
        props.put("http.enable", "false");

        AtomicInteger calls = new AtomicInteger();
        AtomicReference<Throwable> received = new AtomicReference<>();
        try (ServerMain serverMain = new ServerMain(props)) {
            serverMain.setFatalErrorHandler(error -> {
                calls.incrementAndGet();
                received.set(error);
            });
            serverMain.start();
            serverMain.getServer().waitForStandaloneBoot();

            OutOfMemoryError error = new OutOfMemoryError("simulated");
            assertTrue(serverMain.getServer().getManager().handleFatalError("test", error));
            assertTrue(serverMain.getServer().getManager().isFatal());
            assertEquals(1, calls.get());
            assertSame(error, received.get());
        }
    }
}
