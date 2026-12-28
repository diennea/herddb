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

package herddb.jdbc;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import herddb.log.LogEntry;
import herddb.log.LogEntryType;
import herddb.server.Server;
import herddb.server.ServerConfiguration;
import herddb.utils.SystemInstrumentation;
import herddb.utils.TestUtils;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * A statement that fails after its change has been written to the log may or may not have taken
 * effect: JDBC reports it with SQLState 08007 (transaction resolution unknown).
 */
public class OutcomeUnknownSqlStateTest {

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private Driver driver;

    @Before
    public void registerDriver() throws Exception {
        driver = new Driver();
        DriverManager.registerDriver(driver);
    }

    @After
    public void destroy() throws Exception {
        SystemInstrumentation.clear();
        DriverManager.deregisterDriver(driver);
        driver.close();
    }

    /**
     * Makes the apply of the next UPDATE written to the log fail.
     */
    private static void failNextUpdateApply() {
        AtomicBoolean armed = new AtomicBoolean(true);
        SystemInstrumentation.addListener(new SystemInstrumentation.SingleInstrumentationPointListener("tableApplyEntry") {
            @Override
            public void acceptSingle(Object... args) {
                if (((LogEntry) args[1]).type == LogEntryType.UPDATE && armed.compareAndSet(true, false)) {
                    throw new IllegalStateException("simulated apply failure");
                }
            }
        });
    }

    private static void assertOutcomeUnknown(Connection connection) throws Exception {
        try (Statement statement = connection.createStatement()) {
            statement.executeUpdate("CREATE TABLE t (k int primary key, v int)");
            statement.executeUpdate("INSERT INTO t (k,v) values(1,1)");
            failNextUpdateApply();
            SQLException error = TestUtils.expectThrows(SQLException.class,
                    () -> statement.executeUpdate("UPDATE t SET v=v+10 WHERE k=1"));
            assertEquals(error.toString(), "08007", error.getSQLState());
            assertTrue(error.toString(), error.getMessage().contains("OutcomeUnknownException"));
            // the change is in memory or not, but it has been applied at most once
            try (ResultSet rs = statement.executeQuery("SELECT v FROM t WHERE k=1")) {
                assertTrue(rs.next());
                int v = rs.getInt(1);
                assertTrue("v=" + v, v == 1 || v == 11);
            }
        }
    }

    /**
     * Through the protocol, which carries the outcome unknown flag of the error.
     */
    @Test
    public void server() throws Exception {
        ServerConfiguration serverConfiguration = herddb.jdbc.TestUtils.newServerConfigurationWithAutoPort(folder.newFolder().toPath())
                .set(ServerConfiguration.PROPERTY_MODE, ServerConfiguration.PROPERTY_MODE_STANDALONE);
        try (Server server = new Server(serverConfiguration)) {
            server.start();
            server.waitForStandaloneBoot();
            try (Connection connection = DriverManager.getConnection(server.getJdbcUrl())) {
                assertOutcomeUnknown(connection);
            }
        }
    }

    /**
     * In local mode, where the client calls the server without marshalling anything.
     */
    @Test
    public void local() throws Exception {
        Properties props = new Properties();
        props.put(ServerConfiguration.PROPERTY_BASEDIR, folder.newFolder().toPath().toString());
        try (Connection connection = DriverManager.getConnection("jdbc:herddb:local:outcomeunknown", props)) {
            assertOutcomeUnknown(connection);
        }
    }
}
