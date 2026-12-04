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

import static herddb.core.TestUtils.newServerConfigurationWithAutoPort;
import static org.junit.Assert.assertTrue;
import herddb.client.ClientConfiguration;
import herddb.client.HDBClient;
import herddb.client.HDBConnection;
import herddb.client.TableSpaceDumpReceiver;
import herddb.core.TableSpaceManager;
import herddb.core.TestUtils;
import herddb.file.FileDataStorageManager;
import herddb.log.LogSequenceNumber;
import herddb.model.TableSpace;
import herddb.storage.DataStorageManagerException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * A dump that fails while sending a table tells the client and releases the tablespace at once,
 * instead of holding its read lock until a reply that never comes times out.
 */
public class DumpTableSpaceFailureTest {

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    @Test
    public void testFailedTableDumpReleasesTheTableSpace() throws Exception {
        Path baseDir = folder.newFolder().toPath();
        ServerConfiguration serverConfiguration = newServerConfigurationWithAutoPort(baseDir);
        serverConfiguration.set(ServerConfiguration.PROPERTY_MODE, ServerConfiguration.PROPERTY_MODE_STANDALONE);
        try (Server server = new Server(serverConfiguration)) {
            server.start();
            server.waitForStandaloneBoot();
            TestUtils.execute(server.getManager(), "CREATE TABLE t1 (c int primary key)", Collections.emptyList());
            TestUtils.executeUpdate(server.getManager(), "INSERT INTO t1 (c) values (1)", Collections.emptyList());
            TableSpaceManager tableSpaceManager = server.getManager().getTableSpaceManager(TableSpace.DEFAULT);
            String tableDirectoryName = tableSpaceManager.getTableManager("t1").getTable().uuid + ".table";

            CompletableFuture<Throwable> failure = new CompletableFuture<>();
            TableSpaceDumpReceiver receiver = new TableSpaceDumpReceiver() {
                @Override
                public void start(LogSequenceNumber logSequenceNumber) throws DataStorageManagerException {
                    // the server waits for the acknowledgement of this message before dumping the tables:
                    // deleting the checkpoint of the table now makes its dump fail
                    try (Stream<Path> files = Files.walk(baseDir)) {
                        List<Path> checkpoints = files
                                .filter(p -> p.getParent() != null && p.getParent().getFileName().toString().equals(tableDirectoryName))
                                .filter(p -> p.getFileName().toString().endsWith(FileDataStorageManager.EXTENSION_TABLEORINDExCHECKPOINTINFOFILE))
                                .collect(Collectors.toList());
                        assertTrue(!checkpoints.isEmpty());
                        for (Path checkpoint : checkpoints) {
                            Files.delete(checkpoint);
                        }
                    } catch (IOException err) {
                        throw new UncheckedIOException(err);
                    }
                }

                @Override
                public void finish(LogSequenceNumber logSequenceNumber) throws DataStorageManagerException {
                    failure.complete(null);
                }

                @Override
                public void onError(Throwable error) throws DataStorageManagerException {
                    failure.complete(error);
                }
            };

            // the server waits 60 seconds for the reply to a dump message: a dump that waited for a reply
            // that never comes would hold the read lock of the tablespace that long
            long start = System.nanoTime();
            try (HDBClient client = new HDBClient(new ClientConfiguration(folder.newFolder().toPath()))) {
                client.setClientSideMetadataProvider(new StaticClientSideMetadataProvider(server));
                try (HDBConnection connection = client.openConnection()) {
                    connection.dumpTableSpace(TableSpace.DEFAULT, receiver, 10, false);
                    Throwable error = failure.get(1, TimeUnit.MINUTES);
                    assertTrue("the dump was expected to fail", error != null);
                }
            }

            // the server got the reply to its error message and released the read lock of the
            // tablespace: an operation that needs the write lock does not wait for the reply timeout.
            // With the in-JVM transport the dump runs in the thread of the client, with a real socket
            // in a thread of the server: the elapsed time covers both
            CompletableFuture<Void> checkpoint = CompletableFuture.runAsync(() -> tableSpaceManager.checkpoint(false, false, false));
            try {
                checkpoint.get(1, TimeUnit.MINUTES);
            } catch (ExecutionException ignore) {
                // the outcome of the checkpoint does not matter, only that it could take the lock
            }
            long elapsedSeconds = TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - start);
            assertTrue("the tablespace was released after " + elapsedSeconds + " s", elapsedSeconds < 30);
        }
    }
}
