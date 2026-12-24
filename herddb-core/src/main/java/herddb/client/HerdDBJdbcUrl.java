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

/**
 * The part of a HerdDB JDBC url that comes before the query string, parsed once for both
 * {@link ClientConfiguration#readJdbcUrl(String)} and
 * {@link herddb.server.ServerConfiguration#readJdbcUrl(String)}. Each of them maps the parsed
 * fields onto its own properties and handles the query string by itself.
 * <p>
 * Accepted forms:
 * <ul>
 * <li>{@code jdbc:herddb:local} and {@code jdbc:herddb:local:<databaseId>}: an in-JVM database. The
 * id is trimmed and lower-cased and must not be empty.</li>
 * <li>{@code jdbc:herddb:server:<host>[:<port>]}: a single server.</li>
 * <li>{@code jdbc:herddb:zookeeper:<address>[/<path>]}: a cluster discovered through ZooKeeper.</li>
 * </ul>
 * Any other url starting with {@code jdbc:herddb:} is rejected with an
 * {@link IllegalArgumentException}, instead of silently falling back to a default configuration.
 *
 * @author diego.salvi
 */
public final class HerdDBJdbcUrl {

    /**
     * The form of the url.
     */
    public enum Mode {
        LOCAL,
        SERVER,
        ZOOKEEPER
    }

    private static final String PREFIX = "jdbc:herddb:";
    private static final String LOCAL_PREFIX = PREFIX + "local";
    private static final String SERVER_PREFIX = PREFIX + "server:";
    private static final String ZOOKEEPER_PREFIX = PREFIX + "zookeeper:";

    private static final String ACCEPTED_FORMS = "expected jdbc:herddb:local, jdbc:herddb:local:<databaseId>, "
            + "jdbc:herddb:server:<host>[:<port>] or jdbc:herddb:zookeeper:<address>[/<path>]";

    private final Mode mode;
    private final String localDatabaseId;
    private final String host;
    private final Integer port;
    private final String zookeeperAddress;
    private final String zookeeperPath;

    private HerdDBJdbcUrl(Mode mode, String localDatabaseId, String host, Integer port,
                          String zookeeperAddress, String zookeeperPath) {
        this.mode = mode;
        this.localDatabaseId = localDatabaseId;
        this.host = host;
        this.port = port;
        this.zookeeperAddress = zookeeperAddress;
        this.zookeeperPath = zookeeperPath;
    }

    /**
     * Parses the part of the url that comes before the query string, if any.
     *
     * @param url a non empty jdbc url
     * @return the parsed url
     * @throws IllegalArgumentException if the url is not one of the accepted forms, or if the port
     *                                  of a server url is not a number
     */
    public static HerdDBJdbcUrl parse(String url) {
        int questionMark = url.indexOf('?');
        if (questionMark < 0) {
            questionMark = url.length();
        }
        String before = url.substring(0, questionMark);
        if (!before.startsWith(PREFIX)) {
            throw new IllegalArgumentException("invalid url " + before);
        }
        if (before.startsWith(ZOOKEEPER_PREFIX)) {
            String address = before.substring(ZOOKEEPER_PREFIX.length());
            int slash = address.indexOf('/');
            if (slash <= 0) {
                return zookeeper(address, null);
            }
            return zookeeper(address.substring(0, slash), address.substring(slash));
        }
        if (before.startsWith(SERVER_PREFIX)) {
            String hostAndPort = before.substring(SERVER_PREFIX.length());
            int colon = hostAndPort.indexOf(':');
            if (colon <= 0) {
                return server(hostAndPort, null);
            }
            int port;
            try {
                port = Integer.parseInt(hostAndPort.substring(colon + 1));
            } catch (NumberFormatException err) {
                throw new IllegalArgumentException("invalid url " + before + ": the port is not a number", err);
            }
            return server(hostAndPort.substring(0, colon), port);
        }
        if (before.startsWith(LOCAL_PREFIX)) {
            String rest = before.substring(LOCAL_PREFIX.length());
            if (rest.trim().isEmpty()) {
                return local(null);
            }
            if (rest.charAt(0) != ':') {
                String message = "invalid url " + before + ": " + ACCEPTED_FORMS;
                if (rest.startsWith("host")) {
                    // jdbc:herddb:localhost:7000 would otherwise open an empty in-memory database
                    // instead of connecting to the server the user meant
                    message += "; to connect to a server use jdbc:herddb:server:<host>:<port>";
                }
                throw new IllegalArgumentException(message);
            }
            String databaseId = rest.substring(1).trim().toLowerCase();
            if (databaseId.isEmpty()) {
                throw new IllegalArgumentException("invalid url " + before + ": the database id is empty; "
                        + "use jdbc:herddb:local for the default database or jdbc:herddb:local:<databaseId>");
            }
            return local(databaseId);
        }
        throw new IllegalArgumentException("invalid url " + before + ": " + ACCEPTED_FORMS);
    }

    private static HerdDBJdbcUrl local(String databaseId) {
        return new HerdDBJdbcUrl(Mode.LOCAL, databaseId, null, null, null, null);
    }

    private static HerdDBJdbcUrl server(String host, Integer port) {
        return new HerdDBJdbcUrl(Mode.SERVER, null, host, port, null, null);
    }

    private static HerdDBJdbcUrl zookeeper(String address, String path) {
        return new HerdDBJdbcUrl(Mode.ZOOKEEPER, null, null, null, address, path);
    }

    public Mode getMode() {
        return mode;
    }

    /**
     * @return the database id of a {@link Mode#LOCAL} url, or null for the bare
     * {@code jdbc:herddb:local} form, which uses the default database
     */
    public String getLocalDatabaseId() {
        return localDatabaseId;
    }

    /**
     * @return the host of a {@link Mode#SERVER} url, possibly empty
     */
    public String getHost() {
        return host;
    }

    /**
     * @return the port of a {@link Mode#SERVER} url, or null if the url does not carry one
     */
    public Integer getPort() {
        return port;
    }

    /**
     * @return the ZooKeeper address of a {@link Mode#ZOOKEEPER} url, possibly empty
     */
    public String getZookeeperAddress() {
        return zookeeperAddress;
    }

    /**
     * @return the ZooKeeper path of a {@link Mode#ZOOKEEPER} url, including its leading slash, or
     * null if the url does not carry one
     */
    public String getZookeeperPath() {
        return zookeeperPath;
    }
}
