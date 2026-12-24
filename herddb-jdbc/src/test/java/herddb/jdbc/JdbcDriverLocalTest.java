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
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import herddb.server.ServerConfiguration;
import herddb.utils.TestUtils;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Enumeration;
import java.util.Properties;
import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.rules.TestRule;
import org.junit.runner.Description;

/**
 * Tests for connections using jdbc driver
 *
 * @author enrico.olivelli
 */
public class JdbcDriverLocalTest {
    @Rule
    public final TestRule autoDriverRule = new AutoDriverRule();

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    @Test
    public void testNoAutoClose() throws Exception {
        Properties props = new Properties();
        props.put(ServerConfiguration.PROPERTY_BASEDIR, folder.newFolder().toPath().toString());
        try (Connection connection = DriverManager.getConnection("jdbc:herddb:local?autoClose=false", props);
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SELECT * FROM SYSTABLES")) {
            int count = 0;
            while (rs.next()) {
                System.out.println("table: " + rs.getString(1));
                count++;
            }
            assertTrue(count > 0);
            statement.execute("CREATE TABLE tt(k1 string primary key)");
            statement.execute("INSERT INTO tt values('aa')");
        }

        try (Connection connection = DriverManager.getConnection("jdbc:herddb:local?autoClose=false", props);
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SELECT * FROM tt")) {
            int count = 0;
            while (rs.next()) {
                count++;
            }
            assertEquals(1, count);
        }

    }

    @Test
    public void testAutoClose() throws Exception {
        Properties props = new Properties();
        props.put(ServerConfiguration.PROPERTY_BASEDIR, folder.newFolder().toPath().toString());
        try (Connection connection = DriverManager.getConnection("jdbc:herddb:local?autoClose=false", props);
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SELECT * FROM SYSTABLES")) {
            int count = 0;
            while (rs.next()) {
                System.out.println("table: " + rs.getString(1));
                count++;
            }
            assertTrue(count > 0);
            statement.execute("CREATE TABLE tt(k1 string primary key)");
            statement.execute("INSERT INTO tt values('aa')");
        }

        try (Connection connection = DriverManager.getConnection("jdbc:herddb:local?autoClose=false", props);
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SELECT * FROM tt")) {
            int count = 0;
            while (rs.next()) {
                count++;
            }
            assertEquals(1, count);
        }

    }


    @Test
    public void testNamedMemoryDB() throws Exception {
        Properties props = new Properties();
        props.put(ServerConfiguration.PROPERTY_BASEDIR, folder.newFolder().toPath().toString());

        // single character ids, so that a parser losing the id would make both urls address
        // the same default database and the second CREATE TABLE would fail
        try (Connection connection = DriverManager.getConnection("jdbc:herddb:local:x", props);
                Connection connection2 = DriverManager.getConnection("jdbc:herddb:local:y", props);
             Statement statement1 = connection.createStatement();
                Statement statement2 = connection2.createStatement();) {
            // databases are totally independent from each other
            statement1.execute("CREATE TABLE tt(k1 string primary key)");
            statement2.execute("CREATE TABLE tt(k1 string primary key)");
        }

    }

    @Test
    public void testMalformedUrlLeavesNoDatasource() throws Exception {
        String url = "jdbc:herddb:localhost:7000";
        Properties props = new Properties();
        props.put(ServerConfiguration.PROPERTY_BASEDIR, folder.newFolder().toPath().toString());

        SQLException error = TestUtils.expectThrows(SQLException.class, () -> DriverManager.getConnection(url, props));
        assertTrue(error.getMessage(), error.getMessage().contains("invalid url " + url));
        assertFalse(Driver.hasDatasource(url));
    }

    @After
    public void destroy() throws Exception {
        for (Enumeration<java.sql.Driver> drivers = DriverManager.getDrivers(); drivers.hasMoreElements(); ) {
            DriverManager.deregisterDriver(drivers.nextElement());
        }
    }

    private static class AutoDriverRule implements TestRule {

        @Override
        public org.junit.runners.model.Statement apply(org.junit.runners.model.Statement statement, Description description) {
            return new org.junit.runners.model.Statement() {
                @Override
                public void evaluate() throws Throwable {
                    final Driver driver = new Driver();
                    DriverManager.registerDriver(driver);
                    try {
                        statement.evaluate();
                    } finally {
                        DriverManager.deregisterDriver(driver);
                    }
                }
            };
        }
    }
}
