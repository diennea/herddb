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

import herddb.file.FileDataStorageManager;
import herddb.index.KeyToPageIndex;
import herddb.log.LogSequenceNumber;
import herddb.model.Index;
import herddb.model.Record;
import herddb.model.Table;
import herddb.storage.DataStorageManagerException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * A file data storage manager whose operations can be made to fail on demand, to test how the
 * engine reacts to storage failures.
 */
public class FailureInjectingDataStorageManager extends FileDataStorageManager {

    /**
     * While true, loading the tables of a tablespace throws an unchecked exception, so that its boot
     * fails.
     */
    public volatile boolean failLoadTables;
    public final AtomicInteger loadTablesFailures = new AtomicInteger();

    /**
     * An error thrown by the next load of the tables of a tablespace, once, or null.
     */
    public final AtomicReference<Error> loadTablesError = new AtomicReference<>();

    /**
     * While true, releasing the primary key index of a table throws, so that closing the table fails.
     */
    public volatile boolean failReleaseKeyToPageMap;

    /**
     * The uuid of the tablespace whose checkpoint sequence number cannot be written, or null.
     */
    public volatile String failCheckpointOf;

    /**
     * The number of page writes still to fail, whatever the tablespace.
     */
    public final AtomicInteger failWritePages = new AtomicInteger();

    /**
     * The uuid of the tablespace whose page writes fail, or null.
     */
    public volatile String failWritePagesOf;
    public final AtomicInteger writePageFailures = new AtomicInteger();

    /**
     * Called before every page write, by the writing thread: it can block the write, or make it fail
     * with any Throwable.
     */
    public interface WritePageHook {

        void beforeWritePage(String tableSpace, long pageId, Collection<Record> records);
    }

    public volatile WritePageHook writePageHook;

    /**
     * While true, writing the metadata of the tables and indexes of a tablespace outside of a
     * checkpoint fails: that is what the apply of a DDL entry, or of the COMMIT of a transaction
     * that changed the schema, does.
     */
    public volatile boolean failWriteTables;

    /**
     * An error thrown, as it is, by the next truncate of the primary key index of a table, once, or
     * null.
     */
    public final AtomicReference<Error> truncateKeyToPageError = new AtomicReference<>();

    public FailureInjectingDataStorageManager(Path baseDirectory) {
        super(baseDirectory);
    }

    @Override
    public KeyToPageIndex createKeyToPageMap(String tablespace, String name, MemoryManager memoryManager) throws DataStorageManagerException {
        KeyToPageIndex index = super.createKeyToPageMap(tablespace, name, memoryManager);
        return (KeyToPageIndex) Proxy.newProxyInstance(KeyToPageIndex.class.getClassLoader(), new Class<?>[]{KeyToPageIndex.class},
                (proxy, method, args) -> {
                    if (method.getName().equals("truncate")) {
                        Error error = truncateKeyToPageError.getAndSet(null);
                        if (error != null) {
                            throw error;
                        }
                    }
                    try {
                        return method.invoke(index, args);
                    } catch (InvocationTargetException err) {
                        throw err.getCause();
                    }
                });
    }

    @Override
    public List<Table> loadTables(LogSequenceNumber sequenceNumber, String tableSpace) throws DataStorageManagerException {
        Error error = loadTablesError.getAndSet(null);
        if (error != null) {
            throw error;
        }
        if (failLoadTables) {
            loadTablesFailures.incrementAndGet();
            throw new IllegalStateException("simulated unchecked failure while loading the tables of " + tableSpace);
        }
        return super.loadTables(sequenceNumber, tableSpace);
    }

    @Override
    public Collection<PostCheckpointAction> writeTables(String tableSpace, LogSequenceNumber sequenceNumber, List<Table> tables,
            List<Index> indexlist, boolean prepareActions) throws DataStorageManagerException {
        if (failWriteTables && !prepareActions) {
            throw new DataStorageManagerException("simulated failure writing the tables of " + tableSpace);
        }
        return super.writeTables(tableSpace, sequenceNumber, tables, indexlist, prepareActions);
    }

    @Override
    public void writePage(String tableSpace, String tableName, long pageId, Collection<Record> newPage) throws DataStorageManagerException {
        WritePageHook hook = writePageHook;
        if (hook != null) {
            hook.beforeWritePage(tableSpace, pageId, newPage);
        }
        if (tableSpace.equals(failWritePagesOf) || failWritePages.getAndUpdate(n -> n > 0 ? n - 1 : 0) > 0) {
            writePageFailures.incrementAndGet();
            throw new DataStorageManagerException("simulated failure writing page " + pageId + " of " + tableName);
        }
        super.writePage(tableSpace, tableName, pageId, newPage);
    }

    @Override
    public Collection<PostCheckpointAction> writeCheckpointSequenceNumber(String tableSpace, LogSequenceNumber sequenceNumber) throws DataStorageManagerException {
        if (tableSpace.equals(failCheckpointOf)) {
            throw new DataStorageManagerException("simulated failure writing the checkpoint of " + tableSpace);
        }
        return super.writeCheckpointSequenceNumber(tableSpace, sequenceNumber);
    }

    @Override
    public void releaseKeyToPageMap(String tablespace, String name, KeyToPageIndex keyToPage) {
        if (failReleaseKeyToPageMap) {
            throw new IllegalStateException("simulated failure releasing the primary key index of " + name);
        }
        super.releaseKeyToPageMap(tablespace, name, keyToPage);
    }
}
