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

import herddb.client.impl.UnreachableServerException;
import herddb.model.NodeMetadata;
import herddb.model.TableSpace;
import herddb.network.ServerHostData;
import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.stream.Collectors;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.WatchedEvent;
import org.apache.zookeeper.Watcher;
import org.apache.zookeeper.ZooKeeper;
import org.apache.zookeeper.data.Stat;

/**
 * Clients side lookup of metadata using ZooKeeper
 *
 * @author enrico.olivelli
 */
public final class ZookeeperClientSideMetadataProvider implements ClientSideMetadataProvider {

    private static final Logger LOG = Logger.getLogger(ZookeeperClientSideMetadataProvider.class.getName());

    private final String basePath;
    private final ZookKeeperHolder zookeeperSupplier;
    private static final int MAX_TRIALS = 20;

    private static class ZookKeeperHolder {

        private final AtomicReference<ZooKeeper> zk = new AtomicReference<>();
        private final String zkAddress;
        private final int zkSessionTimeout;
        private final ReentrantLock makeLock = new ReentrantLock();
        private volatile boolean closed;

        private ZooKeeper makeZooKeeper() {
            ZooKeeper z = null;
            try {
                CountDownLatch waitForConnection = new CountDownLatch(1);
                z = new ZooKeeper(zkAddress, zkSessionTimeout, new WatcherImpl(waitForConnection), true);
                boolean waitResult = waitForConnection.await(zkSessionTimeout * 2L, TimeUnit.MILLISECONDS);
                if (!waitResult) {
                    LOG.log(Level.SEVERE, "ZK session to ZK " + zkAddress + " did not establish within "
                            + (zkSessionTimeout * 2L) + " ms");
                }
                return z;
            } catch (IOException err) {
                LOG.log(Level.SEVERE, "zk client error " + err, err);
            } catch (InterruptedException err) {
                LOG.log(Level.SEVERE, "zk client error " + err, err);
                // nobody else holds the handle created above, so it must be closed here or it leaks
                closeAfterInterrupt(z);
                Thread.currentThread().interrupt();
            }
            return null;
        }

        private static void closeAfterInterrupt(ZooKeeper handle) {
            if (handle == null) {
                return;
            }
            try {
                handle.close(1000);
            } catch (InterruptedException err) {
                // close() stops the client threads even when it is interrupted, the caller
                // restores the interrupt flag
                LOG.log(Level.FINE, "interrupted while closing a ZooKeeper handle", err);
            }
        }

        private ZookKeeperHolder(String zkAddress, int zkSessionTimeout) {
            this.zkAddress = zkAddress;
            this.zkSessionTimeout = zkSessionTimeout;
            // a null value is legal here, get() creates a new handle on demand
            this.zk.set(makeZooKeeper());
        }

        private ZooKeeper get() throws InterruptedException {
            makeLock.lockInterruptibly(); // we don't want to race creating ZK handles
            try {
                if (closed) {
                    // a closed provider must not open a session that nobody would ever close
                    return null;
                }
                ZooKeeper current = zk.get();
                if (current != null
                        && current.getState() != ZooKeeper.States.CLOSED) {
                    return current;
                }

                ZooKeeper newHandle = makeZooKeeper();
                zk.set(newHandle);
                if (closed) {
                    // close() ran while the new session was connecting and may not have seen it
                    close();
                    return null;
                }
                return newHandle;
            } finally {
                makeLock.unlock();
            }
        }

        private boolean isClosed() {
            return closed;
        }

        /**
         * Does not take {@code makeLock}: a concurrent {@link #get()} may hold it for as long as
         * a connection attempt lasts, and get() itself closes the handle it publishes after this
         * method has run.
         */
        private void close() {
            closed = true;
            ZooKeeper current = zk.getAndSet(null);
            if (current != null) {
                try {
                    current.close(1000);
                } catch (InterruptedException err) {
                    Thread.currentThread().interrupt();
                }
            }
        }

        static class WatcherImpl implements Watcher {

            private final CountDownLatch waitForConnection;

            public WatcherImpl(CountDownLatch waitForConnection) {
                this.waitForConnection = waitForConnection;
            }

            @Override
            public void process(WatchedEvent event) {
                switch (event.getState()) {
                    case SyncConnected:
                    case SaslAuthenticated:
                    case ConnectedReadOnly:
                        LOG.log(Level.FINE, "zk client event {0}", event);
                        waitForConnection.countDown();
                        break;
                    case Expired:
                        LOG.log(Level.INFO, "zk client event {0}", event);
                        break;
                    default:
                        LOG.log(Level.INFO, "zk client event {0}", event);
                        break;
                }
            }
        }
    }

    public ZookeeperClientSideMetadataProvider(String zkAddress, int zkSessionTimeout, String basePath) {
        this.zookeeperSupplier = new ZookKeeperHolder(zkAddress, zkSessionTimeout);
        this.basePath = basePath;
    }

    private final Map<String, String> tableSpaceLeaders = new ConcurrentHashMap<>();
    private final Map<String, ServerHostData> servers = new ConcurrentHashMap<>();

    @Override
    public void requestMetadataRefresh(Exception error) {
        if (error instanceof UnreachableServerException) {
            UnreachableServerException u = (UnreachableServerException) error;
            servers.remove(u.getNodeId());
            List<String> tablespaces =
                    tableSpaceLeaders
                            .entrySet()
                            .stream()
                            .filter(entry -> entry.getValue().equalsIgnoreCase(u.getNodeId()))
                            .map(entry -> entry.getKey())
                            .collect(Collectors.toList());
            tablespaces.forEach(tableSpaceLeaders::remove);
        } else {
            tableSpaceLeaders.clear();
            servers.clear();
        }
    }

    @Override
    public String getTableSpaceLeader(String tableSpace) throws ClientSideMetadataProviderException {
        tableSpace = tableSpace.toLowerCase();
        String cached = tableSpaceLeaders.get(tableSpace);
        if (cached != null) {
            return cached;
        }

        for (int i = 0; i < MAX_TRIALS; i++) {
            ZooKeeper zooKeeper = getZooKeeper();
            try {
                try {
                    return readAsTableSpace(zooKeeper, tableSpace);
                } catch (KeeperException.NoNodeException ex) {
                    try {
                        // use the nodeid as tablespace
                        return readAsNode(zooKeeper, tableSpace);
                    } catch (KeeperException.NoNodeException ex2) {
                        return null;
                    }
                }
            } catch (KeeperException.ConnectionLossException ex) {
                LOG.log(Level.SEVERE, "tmp error getTableSpaceLeader for " + tableSpace + ": " + ex);
                try {
                    Thread.sleep(i * 500 + 1000);
                } catch (InterruptedException exit) {
                    throw new ClientSideMetadataProviderException(exit);
                }
            } catch (KeeperException | InterruptedException | IOException ex) {
                throw new ClientSideMetadataProviderException(ex);
            }
        }

        throw new ClientSideMetadataProviderException(
                "Could not find a leader for tablespace " + tableSpace + " in time");
    }

    private String readAsTableSpace(ZooKeeper zooKeeper, String tableSpace) throws IOException, InterruptedException, KeeperException {
        tableSpace = tableSpace.toLowerCase();
        Stat stat = new Stat();
        byte[] result = zooKeeper.getData(basePath + "/tableSpaces/" + tableSpace, false, stat);
        String leader = TableSpace.deserialize(result, stat.getVersion(), stat.getCtime()).leaderId;
        tableSpaceLeaders.put(tableSpace, leader);
        return leader;
    }

    private String readAsNode(ZooKeeper zooKeeper, String tableSpace) throws IOException, InterruptedException, KeeperException {
        tableSpace = tableSpace.toLowerCase();
        Stat stat = new Stat();
        byte[] result = zooKeeper.getData(basePath + "/nodes/" + tableSpace, false, stat);
        NodeMetadata md = NodeMetadata.deserialize(result, stat.getVersion());
        String leader = md.nodeId;
        tableSpaceLeaders.put(tableSpace, leader);
        return leader;
    }

    @Override
    public ServerHostData getServerHostData(String nodeId) throws ClientSideMetadataProviderException {
        ServerHostData cached = servers.get(nodeId);
        if (cached != null) {
            return cached;
        }
        for (int i = 0; i < MAX_TRIALS; i++) {
            ZooKeeper zooKeeper = getZooKeeper();

            try {
                Stat stat = new Stat();
                byte[] node = zooKeeper.getData(basePath + "/nodes/" + nodeId, null, stat);
                NodeMetadata nodeMetadata = NodeMetadata.deserialize(node, stat.getVersion());
                ServerHostData result = new ServerHostData(nodeMetadata.host, nodeMetadata.port, "?", nodeMetadata.ssl, new HashMap<>());
                servers.put(nodeId, result);
                return result;
            } catch (KeeperException.NoNodeException ex) {
                return null;
            } catch (KeeperException.ConnectionLossException ex) {
                LOG.log(Level.SEVERE, "tmp error getServerHostData for " + nodeId + ": " + ex);
                try {
                    Thread.sleep(i * 500 + 1000);
                } catch (InterruptedException exit) {
                    throw new ClientSideMetadataProviderException(exit);
                }
            } catch (KeeperException | InterruptedException | IOException ex) {
                throw new ClientSideMetadataProviderException(ex);
            }

        }
        throw new ClientSideMetadataProviderException("Could not find a server info for node " + nodeId + " in time");
    }

    // visible for testing
    protected ZooKeeper getZooKeeper() throws ClientSideMetadataProviderException {
        try {
            ZooKeeper zooKeeper = zookeeperSupplier.get();
            if (zooKeeper == null) {
                String reason = zookeeperSupplier.isClosed()
                        ? "the metadata provider is closed"
                        : "ZooKeeper client is not available";
                throw new ClientSideMetadataProviderException(new Exception(reason));
            }
            return zooKeeper;
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new ClientSideMetadataProviderException(ex);
        }
    }

    @Override
    public void close() {
        zookeeperSupplier.close();
    }


}
