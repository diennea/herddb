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

import herddb.utils.QueryParser;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Properties;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Client configuration
 *
 * @author enrico.olivelli
 */
public class ClientConfiguration {

    private static final Logger LOG = Logger.getLogger(ClientConfiguration.class.getName());
    private final Properties properties;

    /**
     * Username to use to connect to the cluster. The value of this property is
     * exactly "user" which is the name of the property used by
     * DriverManager.getConnection(username/password)
     */
    public static final String PROPERTY_CLIENT_USERNAME = "user";
    public static final String PROPERTY_CLIENT_USERNAME_DEFAULT = "sa";
    /**
     * Password to use to connect to the cluster. The value of this property is
     * exactly "password" which is the name of the property used by
     * DriverManager.getConnection(username/password)
     */
    public static final String PROPERTY_CLIENT_PASSWORD = "password";
    public static final String PROPERTY_CLIENT_PASSWORD_DEFAULT = "hdb";

    public static final String PROPERTY_BASEDIR = "client.base.dir";
    public static final String PROPERTY_TIMEOUT = "client.timeout";
    public static final String PROPERTY_NETWORK_TIMEOUT = "client.network.timeout";
    public static final String PROPERTY_CLIENTID = "client.client.id";
    public static final int PROPERTY_TIMEOUT_DEFAULT = 1000 * 60 * 5;
    public static final int PROPERTY_NETWORK_TIMEOUT_DEFAULT = 0;
    public static final String PROPERTY_CLIENTID_DEFAULT = "localhost";

    public static final String PROPERTY_MODE = "client.mode";

    public static final String PROPERTY_AUTH_MECH = "client.auth.mech";

    public static final String PROPERTY_MODE_LOCAL = "local";
    public static final String PROPERTY_MODE_STANDALONE = "standalone";
    public static final String PROPERTY_MODE_CLUSTER = "cluster";

    public static final String PROPERTY_SERVER_ADDRESS = "client.server.address";
    public static final String PROPERTY_SERVER_PORT = "client.server.port";
    public static final String PROPERTY_SERVER_SSL = "client.server.ssl";

    public static final String PROPERTY_MAX_CONNECTIONS_PER_SERVER = "client.maxconnections.perserver";
    public static final int PROPERTY_MAX_CONNECTIONS_PER_SERVER_DEFAULT = 10;

    public static final String PROPERTY_MAX_OPERATION_RETRY_COUNT = "client.max.operation.retry.count";
    public static final int PROPERTY_MAX_OPERATION_RETRY_COUNT_DEFAULT = 100;

    public static final String PROPERTY_OPERATION_RETRY_DELAY = "client.operation.retry.delay";
    public static final int PROPERTY_OPERATION_RETRY_DELAY_DEFAULT = 1000;

    public static final String PROPERTY_ZOOKEEPER_ADDRESS = "client.zookeeper.address";
    public static final String PROPERTY_ZOOKEEPER_SESSIONTIMEOUT = "client.zookeeper.session.timeout";
    public static final String PROPERTY_ZOOKEEPER_PATH = "client.zookeeper.path";

    public static final String PROPERTY_ZOOKEEPER_ADDRESS_DEFAULT = "localhost:1281";
    public static final String PROPERTY_ZOOKEEPER_PATH_DEFAULT = "/herd";
    public static final int PROPERTY_SERVER_PORT_DEFAULT = 7000;
    public static final String PROPERTY_SERVER_ADDRESS_DEFAULT = "localhost";
    public static final boolean PROPERTY_SERVER_SSL_DEFAULT = false;
    public static final int PROPERTY_ZOOKEEPER_SESSIONTIMEOUT_DEFAULT = 40000;

    public static final int PROPERTY_CLIENT_CALLBACKS_DEFAULT = 64;
    public static final String PROPERTY_CLIENT_CALLBACKS = "client.network.thread.callback";

    public static final String PROPERTY_CLIENT_CONNECT_REMOTE_SERVER = "client.network.connect.remote";
    public static final boolean PROPERTY_CLIENT_CONNECT_REMOTE_SERVER_DEFAULT = true;

    public static final String PROPERTY_CLIENT_CONNECT_LOCALVM_SERVER = "client.network.connect.localvm";
    public static final boolean PROPERTY_CLIENT_CONNECT_LOCALVM_SERVER_DEFAULT = true;

    public static final String PROPERTY_CLIENT_INITIALIZED = "client.initialized";
    public static final boolean PROPERTY_CLIENT_INITIALIZED_DEFAULT = false;


    public ClientConfiguration(Properties properties) {
        this.properties = new Properties();
        this.properties.putAll(properties);
    }

    public ClientConfiguration(Path baseDir) {
        this();
        set(PROPERTY_BASEDIR, baseDir.toAbsolutePath());
    }

    public ClientConfiguration() {
        this.properties = new Properties();
        set(PROPERTY_BASEDIR, Paths.get(System.getProperty("java.io.tmpdir")).toAbsolutePath());
    }

    public int getInt(String key, int defaultValue) {
        final String value = this.properties.getProperty(key);

        if (value == null || value.isEmpty()) {
            return defaultValue;
        }

        return Integer.parseInt(value);
    }

    public boolean getBoolean(String key, boolean defaultValue) {
        final String value = this.properties.getProperty(key);

        if (value == null || value.isEmpty()) {
            return defaultValue;
        }

        return Boolean.parseBoolean(value);
    }

    public long getLong(String key, long defaultValue) {
        final String value = this.properties.getProperty(key);

        if (value == null || value.isEmpty()) {
            return defaultValue;
        }

        return Long.parseLong(value);
    }

    public String getString(String key, String defaultValue) {
        return this.properties.getProperty(key, defaultValue);
    }

    public final ClientConfiguration set(String key, Object value) {
        if (value == null) {
            this.properties.remove(key);
        } else {
            this.properties.setProperty(key, value + "");
        }
        return this;
    }

    public void readJdbcUrl(String url) {
        if (url == null || url.isEmpty()) {
            return;
        }
        HerdDBJdbcUrl parsed = HerdDBJdbcUrl.parse(url);
        switch (parsed.getMode()) {
            case ZOOKEEPER:
                set(PROPERTY_MODE, PROPERTY_MODE_CLUSTER);
                set(PROPERTY_ZOOKEEPER_ADDRESS, parsed.getZookeeperAddress());
                if (parsed.getZookeeperPath() != null) {
                    set(PROPERTY_ZOOKEEPER_PATH, parsed.getZookeeperPath());
                }
                break;
            case SERVER:
                set(PROPERTY_MODE, PROPERTY_MODE_STANDALONE);
                set(PROPERTY_SERVER_ADDRESS, parsed.getHost());
                set(PROPERTY_SERVER_PORT, parsed.getPort() != null ? parsed.getPort() : PROPERTY_SERVER_PORT_DEFAULT);
                break;
            case LOCAL:
                set(PROPERTY_MODE, PROPERTY_MODE_LOCAL);
                if (parsed.getLocalDatabaseId() != null) {
                    set(PROPERTY_SERVER_ADDRESS, parsed.getLocalDatabaseId());
                    set(PROPERTY_SERVER_PORT, 0);
                }
                set(PROPERTY_CLIENT_CALLBACKS, 0);
                set(PROPERTY_MAX_CONNECTIONS_PER_SERVER, 1);
                set(PROPERTY_CLIENT_CONNECT_REMOTE_SERVER, false);
                break;
            default:
                throw new IllegalStateException("unexpected mode " + parsed.getMode());
        }
        if (!getBoolean(ClientConfiguration.PROPERTY_CLIENT_INITIALIZED, PROPERTY_CLIENT_INITIALIZED_DEFAULT)) {
            QueryParser.parseQueryKeyPairs(url).forEach(kv -> set(kv[0], kv[1]));
        }
        readAdditionalProperties();

    }

    private void readAdditionalProperties() {
        String configFile = getString("configFile", "");
        if (!configFile.isEmpty()) {
            File file = new File(configFile);
            LOG.log(Level.INFO, "Reading additional configuration file configFile={0}", file.getAbsolutePath());
            Properties additionalProperties = new Properties();
            try (InputStreamReader reader = new InputStreamReader(new FileInputStream(file), StandardCharsets.UTF_8)) {
                additionalProperties.load(reader);
            } catch (IOException err) {
                throw new RuntimeException(err);
            }
            additionalProperties.forEach((k, v) -> {
                set(k.toString(), v);
            });
        }
    }

    @Override
    public String toString() {
        Properties propsNoPassword = new Properties();
        propsNoPassword.putAll(properties);
        propsNoPassword.setProperty("password", "---");
        return "ClientConfiguration{" + propsNoPassword + '}';
    }

}
