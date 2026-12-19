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

import com.fasterxml.jackson.databind.ObjectMapper;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import herddb.backup.DumpedLogEntry;
import herddb.client.ClientConfiguration;
import herddb.client.ClientSideMetadataProvider;
import herddb.client.ClientSideMetadataProviderException;
import herddb.client.HDBClient;
import herddb.client.HDBConnection;
import herddb.client.HDBException;
import herddb.codec.RecordSerializer;
import herddb.core.AbstractTableManager.TableCheckpoint;
import herddb.core.stats.TableManagerStats;
import herddb.core.stats.TableSpaceManagerStats;
import herddb.core.system.SysclientsTableManager;
import herddb.core.system.SyscolumnsTableManager;
import herddb.core.system.SysconfigTableManager;
import herddb.core.system.SysdualTableManager;
import herddb.core.system.SysforeignkeysTableManager;
import herddb.core.system.SysindexcolumnsTableManager;
import herddb.core.system.SysindexesTableManager;
import herddb.core.system.SyslogstatusManager;
import herddb.core.system.SysnodesTableManager;
import herddb.core.system.SysstatementsTableManager;
import herddb.core.system.SystablesTableManager;
import herddb.core.system.SystablespacereplicastateTableManager;
import herddb.core.system.SystablespacesTableManager;
import herddb.core.system.SystablestatsTableManager;
import herddb.core.system.SystransactionsTableManager;
import herddb.data.consistency.TableChecksum;
import herddb.data.consistency.TableDataChecksum;
import herddb.index.MemoryHashIndexManager;
import herddb.index.brin.BRINIndexManager;
import herddb.jmx.JMXUtils;
import herddb.log.CommitLog;
import herddb.log.CommitLogListener;
import herddb.log.CommitLogResult;
import herddb.log.FullRecoveryNeededException;
import herddb.log.LogEntry;
import herddb.log.LogEntryFactory;
import herddb.log.LogEntryType;
import herddb.log.LogNotAvailableException;
import herddb.log.LogSequenceNumber;
import herddb.metadata.MetadataStorageManager;
import herddb.metadata.MetadataStorageManagerException;
import herddb.model.Column;
import herddb.model.ColumnTypes;
import herddb.model.DDLException;
import herddb.model.DDLStatementExecutionResult;
import herddb.model.DataScanner;
import herddb.model.DataScannerException;
import herddb.model.ForeignKeyDef;
import herddb.model.Index;
import herddb.model.IndexAlreadyExistsException;
import herddb.model.IndexDoesNotExistException;
import herddb.model.NodeMetadata;
import herddb.model.OutcomeUnknownException;
import herddb.model.Record;
import herddb.model.Statement;
import herddb.model.StatementEvaluationContext;
import herddb.model.StatementExecutionException;
import herddb.model.StatementExecutionResult;
import herddb.model.Table;
import herddb.model.TableAlreadyExistsException;
import herddb.model.TableAwareStatement;
import herddb.model.TableDoesNotExistException;
import herddb.model.TableSpace;
import herddb.model.TableSpaceDoesNotExistException;
import herddb.model.TableSpaceFailedException;
import herddb.model.Transaction;
import herddb.model.TransactionContext;
import herddb.model.TransactionResult;
import herddb.model.UniqueIndexContraintViolationException;
import herddb.model.commands.AlterTableStatement;
import herddb.model.commands.BeginTransactionStatement;
import herddb.model.commands.CommitTransactionStatement;
import herddb.model.commands.CreateIndexStatement;
import herddb.model.commands.CreateTableStatement;
import herddb.model.commands.DropIndexStatement;
import herddb.model.commands.DropTableStatement;
import herddb.model.commands.GetStatement;
import herddb.model.commands.RollbackTransactionStatement;
import herddb.model.commands.SQLPlannedOperationStatement;
import herddb.model.commands.ScanStatement;
import herddb.model.commands.TruncateTableStatement;
import herddb.model.planner.DeleteOp;
import herddb.model.planner.InsertOp;
import herddb.model.planner.PlannerOp;
import herddb.model.planner.ReplaceOp;
import herddb.model.planner.UpdateOp;
import herddb.network.Channel;
import herddb.network.ServerHostData;
import herddb.proto.Pdu;
import herddb.proto.PduCodec;
import herddb.server.ServerConfiguration;
import herddb.sql.TranslatedQuery;
import herddb.storage.DataStorageManager;
import herddb.storage.DataStorageManagerException;
import herddb.storage.FullTableScanConsumer;
import herddb.utils.Bytes;
import herddb.utils.DataAccessor;
import herddb.utils.Futures;
import herddb.utils.KeyValue;
import herddb.utils.SystemInstrumentation;
import herddb.utils.SystemProperties;
import java.io.EOFException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.StampedLock;
import java.util.function.BiConsumer;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.bookkeeper.stats.OpStatsLogger;
import org.apache.bookkeeper.stats.StatsLogger;

/**
 * Manages a TableSet in memory
 *
 * @author enrico.olivelli
 */
public class TableSpaceManager {
    private static final boolean ENABLE_PENDING_TRANSACTION_CHECK = SystemProperties.getBooleanSystemProperty("herddb.tablespace.checkpendingtransactions", true);

    /**
     * How long the activator waits for the tablespace lock to roll back an abandoned transaction,
     * in milliseconds, before giving up until its next pass, see
     * {@link #processAbandonedTransactions()}.
     */
    private static final long ABANDONED_TRANSACTION_ROLLBACK_LOCK_TIMEOUT_MS =
            SystemProperties.getLongSystemProperty("herddb.tablespace.abandonedtransactions.locktimeout", 100);

    /**
     * The position given to the apply of a ROLLBACK that was never written to the log, see
     * {@link #applyRollbackAfterLogFailure}: a deferred position, with no position in the log to wait
     * for or to record. Compared by identity.
     */
    private static final CommitLogResult NOT_IN_THE_LOG = new CommitLogResult(LogSequenceNumber.START_OF_TIME, true, false);

    private static final Logger LOGGER = Logger.getLogger(TableSpaceManager.class.getName());
    private static final ObjectMapper MAPPER = new ObjectMapper();

    final StatsLogger tablespaceStasLogger;
    final OpStatsLogger checkpointTimeStats;

    private final MetadataStorageManager metadataStorageManager;
    private final DataStorageManager dataStorageManager;
    private final CommitLog log;
    private final String tableSpaceName;
    private final String tableSpaceUUID;
    private final String nodeId;
    private final ConcurrentSkipListSet<String> tablesNeedingCheckPoint = new ConcurrentSkipListSet<>();
    private final ConcurrentHashMap<String, AbstractTableManager> tables = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AbstractIndexManager> indexes = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Map<String, AbstractIndexManager>> indexesByTable = new ConcurrentHashMap<>();
    private final StampedLock generalLock = new StampedLock();
    private final AtomicLong newTransactionId = new AtomicLong();
    private final DBManager dbmanager;
    private volatile FollowerThread followerThread;
    private final ExecutorService callbacksExecutor;
    private final boolean virtual;

    private volatile boolean recoveryInProgress;
    private volatile boolean leader;
    private volatile boolean closed;
    private final AtomicBoolean failed = new AtomicBoolean();
    private LogSequenceNumber actualLogSequenceNumber;

    // only for tests
    private Runnable afterTableCheckPointAction;

    public Runnable getAfterTableCheckPointAction() {
        return afterTableCheckPointAction;
    }

    public void setAfterTableCheckPointAction(Runnable afterTableCheckPointAction) {
        this.afterTableCheckPointAction = afterTableCheckPointAction;
    }

    public String getTableSpaceName() {
        return tableSpaceName;
    }

    public String getTableSpaceUUID() {
        return tableSpaceUUID;
    }

    public TableSpaceManager(String nodeId, String tableSpaceName,
                             String tableSpaceUUID,
                             int expectedReplicaCount,
                             MetadataStorageManager metadataStorageManager,
                             DataStorageManager dataStorageManager,
                             CommitLog log, DBManager manager, boolean virtual) {
        this.nodeId = nodeId;
        this.dbmanager = manager;
        this.callbacksExecutor = dbmanager.getCallbacksExecutor();
        this.metadataStorageManager = metadataStorageManager;
        this.dataStorageManager = dataStorageManager;
        this.log = log;
        this.tableSpaceName = tableSpaceName;
        this.tableSpaceUUID = tableSpaceUUID;
        this.virtual = virtual;
        this.tablespaceStasLogger = this.dbmanager.getStatsLogger().scope(this.tableSpaceName);
        this.checkpointTimeStats = this.tablespaceStasLogger.getOpStatsLogger("checkpointTime");
        this.dataStorageManager.tableSpaceMetadataUpdated(tableSpaceUUID, expectedReplicaCount);
    }

    private void bootSystemTables() {
        if (virtual) {
            registerSystemTableManager(new SysconfigTableManager(this));
            registerSystemTableManager(new SysclientsTableManager(this));
        } else {
            registerSystemTableManager(new SystablesTableManager(this));
            registerSystemTableManager(new SystablestatsTableManager(this));
            registerSystemTableManager(new SysindexesTableManager(this));
            registerSystemTableManager(new SysindexcolumnsTableManager(this));
            registerSystemTableManager(new SyscolumnsTableManager(this));
            registerSystemTableManager(new SystransactionsTableManager(this));
            registerSystemTableManager(new SyslogstatusManager(this));
            registerSystemTableManager(new SysdualTableManager(this));
            registerSystemTableManager(new SysforeignkeysTableManager(this));
        }
        registerSystemTableManager(new SystablespacesTableManager(this));
        registerSystemTableManager(new SystablespacereplicastateTableManager(this));
        registerSystemTableManager(new SysnodesTableManager(this));
        registerSystemTableManager(new SysstatementsTableManager(this));

    }

    private void registerSystemTableManager(AbstractTableManager tableManager) {
        tables.put(tableManager.getTable().name, tableManager);
    }

    void start() throws DataStorageManagerException, LogNotAvailableException, MetadataStorageManagerException, DDLException {

        TableSpace tableSpaceInfo = metadataStorageManager.describeTableSpace(tableSpaceName);

        bootSystemTables();
        if (virtual) {
            startAsLeader(1);
        } else {
            dataStorageManager.initTablespace(tableSpaceUUID);
            recover(tableSpaceInfo);

            LOGGER.log(Level.INFO, " after recovery of tableSpace {0}, actualLogSequenceNumber:{1}", new Object[]{tableSpaceName, actualLogSequenceNumber});

            tableSpaceInfo = metadataStorageManager.describeTableSpace(tableSpaceName);
            if (tableSpaceInfo.leaderId.equals(nodeId)) {
                startAsLeader(tableSpaceInfo.expectedReplicaCount);
            } else {
                startAsFollower();
            }
        }
    }

    void recover(TableSpace tableSpaceInfo) throws DataStorageManagerException, LogNotAvailableException, MetadataStorageManagerException {
        if (recoveryInProgress) {
            throw new HerdDBInternalException("Cannot run recovery twice");
        }
        recoveryInProgress = true;
        try {
            recoverFromCheckpoint();
        } finally {
            // a failed recovery leaves this manager unusable, it is closed and never published (see
            // DBManager.handleTableSpace): there is nothing left for the flag to protect
            recoveryInProgress = false;
        }
        if (!LogSequenceNumber.START_OF_TIME.equals(actualLogSequenceNumber)) {
            LOGGER.log(Level.INFO, "Recovery finished for {0} seqNum {1}", new Object[]{tableSpaceName, actualLogSequenceNumber});
            checkpoint(false, false, false);
        }
    }

    private void recoverFromCheckpoint() throws DataStorageManagerException, LogNotAvailableException, MetadataStorageManagerException {
        LogSequenceNumber logSequenceNumber = dataStorageManager.getLastcheckpointSequenceNumber(tableSpaceUUID);
        actualLogSequenceNumber = logSequenceNumber;
        LOGGER.log(Level.INFO, "{0} recover {1}, logSequenceNumber from DataStorage: {2}", new Object[]{nodeId, tableSpaceName, logSequenceNumber});
        List<Table> tablesAtBoot = dataStorageManager.loadTables(logSequenceNumber, tableSpaceUUID);
        List<Index> indexesAtBoot = dataStorageManager.loadIndexes(logSequenceNumber, tableSpaceUUID);
        String tableNames = tablesAtBoot.stream().map(t -> {
            return t.name;
        }).collect(Collectors.joining(","));

        String indexNames = indexesAtBoot.stream().map(t -> {
            return t.name + " on table " + t.table;
        }).collect(Collectors.joining(","));

        if (!tableNames.isEmpty()) {
            LOGGER.log(Level.INFO, "{0} {1} tablesAtBoot: {2}, indexesAtBoot: {3}", new Object[]{nodeId, tableSpaceName, tableNames, indexNames});
        }

        for (Table table : tablesAtBoot) {
            TableManager tableManager = bootTable(table, 0, null, false);
            for (Index index : indexesAtBoot) {
                if (index.table.equals(table.name)) {
                    bootIndex(index, tableManager, false, 0, false, false);
                }
            }
        }
        dataStorageManager.loadTransactions(logSequenceNumber, tableSpaceUUID, t -> {
            transactions.put(t.transactionId, t);
            LOGGER.log(Level.FINER, "{0} {1} tx {2} at boot lsn {3}", new Object[]{nodeId, tableSpaceName, t.transactionId, t.lastSequenceNumber});
            try {
                if (t.newTables != null) {
                    for (Table table : t.newTables.values()) {
                        if (!tables.containsKey(table.name)) {
                            bootTable(table, t.transactionId, null, false);
                        }
                    }
                }
                if (t.newIndexes != null) {
                    for (Index index : t.newIndexes.values()) {
                        if (!indexes.containsKey(index.name)) {
                            AbstractTableManager tableManager = tables.get(index.table);
                            bootIndex(index, tableManager, false, t.transactionId, false, false);
                        }
                    }
                }
            } catch (Exception err) {
                LOGGER.log(Level.SEVERE, "error while booting tmp tables " + err, err);
                throw new RuntimeException(err);
            }
        });

        if (LogSequenceNumber.START_OF_TIME.equals(logSequenceNumber)
                && dbmanager.getServerConfiguration().getBoolean(ServerConfiguration.PROPERTY_BOOT_FORCE_DOWNLOAD_SNAPSHOT, ServerConfiguration.PROPERTY_BOOT_FORCE_DOWNLOAD_SNAPSHOT_DEFAULT)) {
            LOGGER.log(Level.SEVERE, nodeId + " full recovery of data is forced (" + ServerConfiguration.PROPERTY_BOOT_FORCE_DOWNLOAD_SNAPSHOT + "=true) for tableSpace " + tableSpaceName);
            downloadTableSpaceData();
            log.recovery(actualLogSequenceNumber, new ApplyEntryOnRecovery(), false);
        } else {
            try {
                log.recovery(logSequenceNumber, new ApplyEntryOnRecovery(), false);
            } catch (FullRecoveryNeededException fullRecoveryNeeded) {
                LOGGER.log(Level.SEVERE, nodeId + " full recovery of data is needed for tableSpace " + tableSpaceName, fullRecoveryNeeded);
                downloadTableSpaceData();
                log.recovery(actualLogSequenceNumber, new ApplyEntryOnRecovery(), false);
            }
        }
    }

    void recoverForLeadership() throws DataStorageManagerException, LogNotAvailableException {
        if (recoveryInProgress) {
            throw new HerdDBInternalException("Cannot run recovery twice");
        }
        recoveryInProgress = true;
        try {
            actualLogSequenceNumber = log.getLastSequenceNumber();
            LOGGER.log(Level.INFO, "recovering tablespace {0} log from sequence number {1}, with fencing", new Object[]{tableSpaceName, actualLogSequenceNumber});
            log.recovery(actualLogSequenceNumber, new ApplyEntryOnRecovery(), true);
            LOGGER.log(Level.INFO, "Recovery (with fencing) finished for {0}", tableSpaceName);
        } finally {
            // see recover()
            recoveryInProgress = false;
        }
    }

    void apply(CommitLogResult position, LogEntry entry, boolean recovery) throws DataStorageManagerException, DDLException {
        apply(position, entry, recovery, null);
    }

    /**
     * Applies an entry written to the log.
     *
     * @param builtIndex for a CREATE_INDEX entry written by this node as leader, the index already
     * built by {@link #buildNewIndex}, registered instead of building it again; null otherwise
     */
    private void apply(CommitLogResult position, LogEntry entry, boolean recovery, AbstractIndexManager builtIndex) throws DataStorageManagerException, DDLException {
        if (!position.deferred || position.sync) {
            // this will wait for the write to be acknowledged by the log
            // it can throw LogNotAvailableException
            LogSequenceNumber writtenAt;
            try {
                writtenAt = position.getLogSequenceNumber();
            } catch (LogNotAvailableException err) {
                if (recovery) {
                    throw err;
                }
                // the entry may be in the log even if its write is reported as failed
                OutcomeUnknownException outcomeUnknown = failAfterAppend(() -> "the write of " + describe(entry) + " to the log failed", err);
                // restored only now: logging the failure may clear it
                restoreInterruptStatus(err);
                throw outcomeUnknown;
            }
            this.actualLogSequenceNumber = writtenAt;
            if (LOGGER.isLoggable(Level.FINEST)) {
                LOGGER.log(Level.FINEST, "apply {0} {1}", new Object[]{writtenAt, entry});
            }
        } else {
            if (LOGGER.isLoggable(Level.FINEST)) {
                LOGGER.log(Level.FINEST, "apply {0} {1}", new Object[]{position, entry});
            }
        }
        if (recovery) {
            // a failure here fails the boot, or the restore, of the tablespace
            applyEntry(position, entry, true, builtIndex);
            return;
        }
        try {
            applyEntry(position, entry, false, builtIndex);
        } catch (Throwable error) {
            throw failAfterAppend(() -> "cannot apply " + describe(entry) + " written to the log", error);
        }
    }

    private void applyEntry(CommitLogResult position, LogEntry entry, boolean recovery, AbstractIndexManager builtIndex) throws DataStorageManagerException, DDLException {
        // a test can make the apply of an entry fail here, on the leader or on a follower
        SystemInstrumentation.instrumentationPoint("tableSpaceApplyEntry", this, entry);
        switch (entry.type) {
            case LogEntryType.NOOP: {
                // NOOP
            }
            break;
            case LogEntryType.BEGINTRANSACTION: {
                long id = entry.transactionId;
                Transaction transaction = new Transaction(id, tableSpaceName, position);
                transactions.put(id, transaction);
            }
            break;
            case LogEntryType.ROLLBACKTRANSACTION: {
                long id = entry.transactionId;
                Transaction transaction = transactions.get(id);
                if (transaction == null) {
                    throw new DataStorageManagerException("invalid transaction id " + id + ", only " + transactions.keySet());
                }
                List<AbstractIndexManager> indexManagers = new ArrayList<>(indexes.values());
                boolean disposed = false;
                for (AbstractIndexManager indexManager : indexManagers) {
                    if (indexManager.getCreatedInTransaction() == 0 || indexManager.getCreatedInTransaction() == id) {
                        indexManager.onTransactionRollback(transaction);
                    }
                    // An index created by the transaction disappears with it, also when its table
                    // existed before, and also when the transaction dropped it afterwards. The check
                    // on the new indexes of the transaction covers an index booted as committed from
                    // a checkpoint taken while the transaction was pending, or received with the
                    // snapshot of a follower. It compares the uuid: another index with the same name
                    // may have replaced the one created by the transaction.
                    if (indexManager.getCreatedInTransaction() == id || transaction.isNewIndex(indexManager.getIndex())) {
                        LOGGER.log(Level.INFO, "rollback CREATE INDEX " + tableSpaceName + "." + indexManager.getIndexName());
                        disposeIndexManager(indexManager);
                        disposed = true;
                    }
                }
                List<AbstractTableManager> managers = new ArrayList<>(tables.values());
                for (AbstractTableManager manager : managers) {
                    if (manager.getCreatedInTransaction() == 0 || manager.getCreatedInTransaction() == id) {
                        Table table = manager.getTable();
                        // as for the indexes above, including a table the transaction dropped
                        if (manager.getCreatedInTransaction() == id || transaction.isNewTable(table)) {
                            LOGGER.log(Level.INFO, "rollback CREATE TABLE " + table.tablespace + "." + table.name);
                            disposeTable(manager);
                            Map<String, AbstractIndexManager> indexes = indexesByTable.remove(manager.getTable().name);
                            if (indexes != null) {
                                for (AbstractIndexManager indexManager : indexes.values()) {
                                    disposeIndexManager(indexManager);
                                }
                            }
                            disposed = true;
                        } else {
                            manager.onTransactionRollback(transaction);
                        }
                    }
                }
                if (disposed) {
                    // as the COMMIT does for the objects it disposes of; a ROLLBACK that is not in the
                    // log has no position to write the metadata at, and the tablespace is going to be
                    // restarted from the log anyway, see applyRollbackAfterLogFailure
                    if (position != NOT_IN_THE_LOG) {
                        writeTablesOnDataStorageManager(position, false);
                    }
                    dbmanager.getPlanner().clearCache();
                }
                // locks granted by the lock managers of tables and indexes disposed in the meantime
                transaction.releaseAllLocks();
                transactions.remove(transaction.transactionId);
            }
            break;
            case LogEntryType.COMMITTRANSACTION: {
                long id = entry.transactionId;
                Transaction transaction = transactions.get(id);
                if (transaction == null) {
                    throw new DataStorageManagerException("invalid transaction id " + id);
                }
                LogSequenceNumber commit = position.getLogSequenceNumber();
                transaction.sync(commit);
                List<AbstractTableManager> managers = new ArrayList<>(tables.values());
                for (AbstractTableManager manager : managers) {
                    if (manager.getCreatedInTransaction() == 0 || manager.getCreatedInTransaction() == id) {
                        manager.onTransactionCommit(transaction, recovery);
                    }
                }
                List<AbstractIndexManager> indexManagers = new ArrayList<>(indexes.values());
                for (AbstractIndexManager indexManager : indexManagers) {
                    if (indexManager.getCreatedInTransaction() == 0 || indexManager.getCreatedInTransaction() == id) {
                        indexManager.onTransactionCommit(transaction, recovery);
                    }
                }
                // read before the disposals below, which remove the dropped names from the transaction
                boolean schemaChanges = transaction.hasSchemaChanges();
                if ((transaction.droppedTables != null && !transaction.droppedTables.isEmpty()) || (transaction.droppedIndexes != null && !transaction.droppedIndexes.isEmpty())) {

                    // copies: disposing of a table or an index removes its name from the drops of
                    // every pending transaction, see forgetDisposedTable and forgetDisposedIndex
                    if (transaction.droppedTables != null) {
                        for (String dropped : new ArrayList<>(transaction.droppedTables)) {
                            for (AbstractTableManager manager : managers) {
                                if (manager.getTable().name.equals(dropped)) {
                                    disposeTable(manager);
                                }
                            }
                        }
                    }
                    if (transaction.droppedIndexes != null) {
                        for (String dropped : new ArrayList<>(transaction.droppedIndexes)) {
                            for (AbstractIndexManager manager : indexManagers) {
                                if (manager.getIndex().name.equals(dropped)) {
                                    disposeIndexManager(manager);
                                }
                            }
                        }
                    }

                }
                if (schemaChanges) {
                    writeTablesOnDataStorageManager(position, false);
                    dbmanager.getPlanner().clearCache();
                }
                // locks granted by the lock managers of tables and indexes disposed in the meantime
                transaction.releaseAllLocks();
                transactions.remove(transaction.transactionId);
            }
            break;
            case LogEntryType.CREATE_TABLE: {
                Table table = Table.deserialize(entry.value.to_array());
                if (entry.transactionId > 0) {
                    long id = entry.transactionId;
                    Transaction transaction = transactions.get(id);
                    transaction.registerNewTable(table, position);
                }

                bootTable(table, entry.transactionId, null, true);
                if (entry.transactionId <= 0) {
                    writeTablesOnDataStorageManager(position, false);
                }
            }
            break;
            case LogEntryType.CREATE_INDEX: {
                Index index = Index.deserialize(entry.value.to_array());
                if (entry.transactionId > 0) {
                    long id = entry.transactionId;
                    Transaction transaction = transactions.get(id);
                    transaction.registerNewIndex(index, position);
                }
                AbstractTableManager tableManager = tables.get(index.table);
                if (tableManager == null) {
                    throw new RuntimeException("table " + index.table + " does not exists");
                }
                if (builtIndex != null) {
                    if (!builtIndex.getIndex().uuid.equals(index.uuid) || builtIndex.getCreatedInTransaction() != entry.transactionId) {
                        throw new DataStorageManagerException("index " + builtIndex.getIndexName() + " built for another CREATE INDEX than " + index.name);
                    }
                    registerIndexManager(builtIndex);
                    dbmanager.getPlanner().clearCache();
                } else {
                    bootIndex(index, tableManager, true, entry.transactionId, true, false);
                }
                if (entry.transactionId <= 0) {
                    writeTablesOnDataStorageManager(position, false);
                }
            }
            break;
            case LogEntryType.DROP_TABLE: {
                String tableName = entry.tableName;
                if (entry.transactionId > 0) {
                    long id = entry.transactionId;
                    Transaction transaction = transactions.get(id);
                    transaction.registerDropTable(tableName, position);
                } else {
                    AbstractTableManager manager = tables.get(tableName);
                    if (manager != null) {
                        disposeTable(manager);
                        Map<String, AbstractIndexManager> indexes = indexesByTable.get(tableName);
                        if (indexes != null && !indexes.isEmpty()) {
                            LOGGER.log(Level.SEVERE, "It looks like we are dropping a table " + tableName + " with these indexes " + indexes);
                        }
                    }
                }

                if (entry.transactionId <= 0) {
                    writeTablesOnDataStorageManager(position, false);
                }
            }
            break;
            case LogEntryType.DROP_INDEX: {
                String indexName = entry.value.to_string();
                if (entry.transactionId > 0) {
                    long id = entry.transactionId;
                    Transaction transaction = transactions.get(id);
                    transaction.registerDropIndex(indexName, position);
                } else {
                    AbstractIndexManager manager = indexes.get(indexName);
                    if (manager != null) {
                        disposeIndexManager(manager);
                    }
                }

                if (entry.transactionId <= 0) {
                    writeTablesOnDataStorageManager(position, false);
                    dbmanager.getPlanner().clearCache();
                }
            }
            break;
            case LogEntryType.ALTER_TABLE: {
                Table table = Table.deserialize(entry.value.to_array());
                alterTable(table, null);
                writeTablesOnDataStorageManager(position, false);
            }
            break;
            case LogEntryType.TABLE_CONSISTENCY_CHECK: {
                /*
                    In recovery mode, we need to skip the consistency check.
                    The tablespace may not be avaible yet and therefore calcite will not able to performed the select query.
                */
                if (recovery) {
                   LOGGER.log(Level.INFO, "skip {0} consistency check LogEntry {1}", new Object[]{tableSpaceName, entry});
                   break;
                }
                try {
                    TableChecksum check = MAPPER.readValue(entry.value.to_array(), TableChecksum.class);
                    String tableSpace = check.getTableSpaceName();
                    String query = check.getQuery();
                    String tableName = entry.tableName;
                    //In the entry type = 14, the follower will have to run the query on the transaction log
                    if (!isLeader()) {
                        AbstractTableManager tablemanager = this.getTableManager(tableName);
                        DBManager manager = this.getDbmanager();

                        if (tablemanager == null || tablemanager.getCreatedInTransaction() > 0) {
                            throw new TableDoesNotExistException(String.format("Table %s does not exist.", tablemanager));
                        }
                        /*
                            scan = true
                            allowCache = false
                            returnValues = false
                            maxRows = -1
                        */
                        TranslatedQuery translated = manager.getPlanner().translate(tableSpace, query, Collections.emptyList(), true, false, false, -1);
                        TableChecksum scanResult = TableDataChecksum.createChecksum(manager, translated, this, tableSpace, tableName);
                        long followerDigest = scanResult.getDigest();
                        long leaderDigest = check.getDigest();
                        long leaderNumRecords = check.getNumRecords();
                        long followerNumRecords = scanResult.getNumRecords();
                        //the necessary condition to pass the check is to have exactly the same digest and the number of records processed
                        if (followerDigest == leaderDigest && leaderNumRecords == followerNumRecords) {
                            LOGGER.log(Level.INFO, "Data consistency check PASS for table {0}  tablespace {1} with  Checksum {2}", new Object[]{tableName, tableSpace, followerDigest});
                        } else {
                            LOGGER.log(Level.SEVERE, "Data consistency check FAILED for table {0} in tablespace {1} with Checksum {2}", new Object[]{tableName, tableSpace, followerDigest});
                        }
                    } else {
                        long digest = check.getDigest();
                        LOGGER.log(Level.INFO, "Created checksum {0}  for table {1} in tablespace {2} on node {3}", new Object[]{digest, entry.tableName, tableSpace, this.getDbmanager().getNodeId()});
                    }
                } catch (IOException | DataScannerException ex) {
                    LOGGER.log(Level.SEVERE, "Error during table consistency check ", ex);
                }
            }
            break;
            default:
                // other entry types are not important for the tablespacemanager
                break;
        }

        if (entry.tableName != null
                && entry.type != LogEntryType.CREATE_TABLE
                && entry.type != LogEntryType.CREATE_INDEX
                && entry.type != LogEntryType.ALTER_TABLE
                && entry.type != LogEntryType.DROP_TABLE
                && entry.type != LogEntryType.TABLE_CONSISTENCY_CHECK) {
            AbstractTableManager tableManager = tables.get(entry.tableName);
            tableManager.apply(position, entry, recovery);
        }

    }

    private void disposeTable(AbstractTableManager manager) throws DataStorageManagerException {
        manager.dropTableData();
        manager.close();
        tables.remove(manager.getTable().name);
        // A pending transaction that dropped this table must not dispose, at its COMMIT, a table
        // created later with the same name. The statements of this release refuse such sequences
        // before logging them, but a log written by an older release may hold them.
        for (Transaction transaction : transactions.values()) {
            transaction.forgetDisposedTable(manager.getTable());
        }
    }

    private void disposeIndexManager(AbstractIndexManager indexManager) throws DataStorageManagerException {
        indexManager.dropIndexData();
        indexManager.close();
        indexes.remove(indexManager.getIndex().name);
        Map<String, AbstractIndexManager> indexesForTable =
                indexesByTable.get(indexManager.getIndex().table);
        if (indexesForTable != null) {
            indexesForTable.remove(indexManager.getIndex().name);
        }
        // see disposeTable
        for (Transaction transaction : transactions.values()) {
            transaction.forgetDisposedIndex(indexManager.getIndex());
        }
    }

    private Collection<PostCheckpointAction> writeTablesOnDataStorageManager(CommitLogResult writeLog, boolean prepareActions) throws DataStorageManagerException,
            LogNotAvailableException {
        LogSequenceNumber logSequenceNumber = writeLog.getLogSequenceNumber();
        List<Table> tablelist = new ArrayList<>();
        List<Index> indexlist = new ArrayList<>();
        for (AbstractTableManager tableManager : tables.values()) {
            if (!tableManager.isSystemTable()) {
                tablelist.add(tableManager.getTable());
            }
        }
        for (AbstractIndexManager indexManager : indexes.values()) {
            indexlist.add(indexManager.getIndex());
        }
        return dataStorageManager.writeTables(tableSpaceUUID, logSequenceNumber, tablelist, indexlist, prepareActions);
    }

    public DataScanner scan(
            ScanStatement statement, StatementEvaluationContext context,
            TransactionContext transactionContext, boolean lockRequired, boolean forWrite
    ) throws StatementExecutionException {
        // reached directly too, by herddb-collections for instance, not only through DBManager; with
        // an implicit transaction the scan would write a BEGIN to the log
        checkNodeNotFatal();
        boolean rollbackOnError = false;
        if (transactionContext.transactionId == TransactionContext.AUTOTRANSACTION_ID
                && (lockRequired || forWrite || context.isForceAcquireWriteLock() || context.isForceRetainReadLock())) {
            // on the calling thread, see beginTransactionSync
            long lockStamp = context.getTableSpaceLock() == 0 ? acquireReadLock("begin transaction") : 0;
            try {
                transactionContext = new TransactionContext(beginTransactionSync());
                rollbackOnError = true;
            } finally {
                if (lockStamp != 0) {
                    releaseReadLock(lockStamp, "begin transaction");
                }
            }
        }
        Transaction transaction = transactions.get(transactionContext.transactionId);
        if (transactionContext.transactionId > 0 && transaction == null) {
            throw new StatementExecutionException("transaction " + transactionContext.transactionId + " does not exist on tablespace " + tableSpaceName);
        }
        if (transaction != null && !transaction.tableSpace.equals(tableSpaceName)) {
            throw new StatementExecutionException("transaction " + transaction.transactionId + " is for tablespace " + transaction.tableSpace + ", not for " + tableSpaceName);
        }
        if (transaction != null) {
            transaction.touch();
            // as for statements, see executeStatementAsyncInternal: a scan takes row locks on behalf of
            // the transaction, and locks taken after its COMMIT or ROLLBACK has released them would
            // never be released. The refcount is held until the scanner is created; a scanner that
            // takes locks while it is consumed holds its own refcount until it is closed.
            transaction.increaseRefcount();
            // checked after increasing the refcount, see Transaction.claimCompletion
            String refusal = refusalOfNewActivity(transaction);
            if (refusal != null) {
                transaction.decreaseRefCount();
                throw new StatementExecutionException(refusal);
            }
        }
        try {
            try {
                String table = statement.getTable();
                AbstractTableManager tableManager = tables.get(table);
                if (tableManager == null) {
                    throw new TableDoesNotExistException("no table " + table + " in tablespace " + tableSpaceName);
                }
                if (tableManager.getCreatedInTransaction() > 0) {
                    if (transaction == null || transaction.transactionId != tableManager.getCreatedInTransaction()) {
                        throw new TableDoesNotExistException("no table " + table + " in tablespace " + tableSpaceName + ". created temporary in transaction " + tableManager.getCreatedInTransaction());
                    }
                }
                if (lockRequired || forWrite || context.isForceAcquireWriteLock() || context.isForceRetainReadLock()) {
                    // the scan takes row locks on behalf of the transaction; scans do not take the
                    // tablespace lock, so unlike for statements this check is not atomic with DROP TABLE
                    checkTableNotDroppedByOtherTransaction(table, transaction);
                }
                return tableManager.scan(statement, context, transaction, lockRequired, forWrite);
            } finally {
                // given back before the implicit transaction is rolled back below, which waits for it
                if (transaction != null) {
                    transaction.decreaseRefCount();
                }
            }
        } catch (RuntimeException error) {
            // any failure, not only a StatementExecutionException (a DataStorageManagerException is
            // rethrown as it is, for instance): the implicit transaction holds the row locks taken so
            // far, and nobody else knows about it
            if (rollbackOnError) {
                LOGGER.log(Level.FINE, tableSpaceName + " forcing rollback of implicit tx " + transactionContext.transactionId, error);
                try {
                    rollbackTransactionSync(transactionContext.transactionId, context);
                } catch (RuntimeException err) {
                    LOGGER.log(Level.SEVERE, tableSpaceName + " Cannot rollback implicit tx " + transactionContext.transactionId, err);
                    error.addSuppressed(err);
                }
            }
            throw error;
        }
    }

    private void downloadTableSpaceData() throws MetadataStorageManagerException, DataStorageManagerException, LogNotAvailableException {
        TableSpace tableSpaceData = metadataStorageManager.describeTableSpace(tableSpaceName);
        String leaderId = tableSpaceData.leaderId;
        if (this.nodeId.equals(leaderId)) {
            throw new DataStorageManagerException("cannot download data of tableSpace " + tableSpaceName + " from myself");
        }
        Optional<NodeMetadata> leaderAddress = metadataStorageManager.listNodes().stream().filter(n -> n.nodeId.equals(leaderId)).findAny();
        if (!leaderAddress.isPresent()) {
            throw new DataStorageManagerException("cannot download data of tableSpace " + tableSpaceName + " from leader " + leaderId + ", no metadata found");
        }

        // ensure we do not have any data on disk and in memory

        actualLogSequenceNumber = LogSequenceNumber.START_OF_TIME;
        newTransactionId.set(0);
        LOGGER.log(Level.INFO, "tablespace " + tableSpaceName + " at downloadTableSpaceData " + tables + ", " + indexes + ", " + transactions);
        for (AbstractTableManager manager : tables.values()) {
            // this is like a truncate table, and it releases all pages
            // and all indexes
            if (!manager.isSystemTable()) {
                manager.dropTableData();
            }
            manager.close();
        }
        tables.clear();

        // this map should be empty
        for (AbstractIndexManager manager : indexes.values()) {
            manager.dropIndexData();
            manager.close();
        }
        indexes.clear();
        transactions.clear();

        dataStorageManager.eraseTablespaceData(tableSpaceUUID);

        NodeMetadata nodeData = leaderAddress.get();
        ClientConfiguration clientConfiguration = new ClientConfiguration(dbmanager.getTmpDirectory());
        clientConfiguration.set(ClientConfiguration.PROPERTY_CLIENT_USERNAME, dbmanager.getServerToServerUsername());
        clientConfiguration.set(ClientConfiguration.PROPERTY_CLIENT_PASSWORD, dbmanager.getServerToServerPassword());
        // always use network, we want to run tests with this case
        clientConfiguration.set(ClientConfiguration.PROPERTY_CLIENT_CONNECT_LOCALVM_SERVER, false);
        try (HDBClient client = new HDBClient(clientConfiguration)) {
            client.setClientSideMetadataProvider(new ClientSideMetadataProvider() {
                @Override
                public String getTableSpaceLeader(String tableSpace) throws ClientSideMetadataProviderException {
                    return leaderId;
                }

                @Override
                public ServerHostData getServerHostData(String nodeId) throws ClientSideMetadataProviderException {
                    return new ServerHostData(nodeData.host, nodeData.port, "?", nodeData.ssl, Collections.emptyMap());
                }
            });
            try (HDBConnection con = client.openConnection()) {
                ReplicaFullTableDataDumpReceiver receiver = new ReplicaFullTableDataDumpReceiver(this);
                int fetchSize = 10000;
                con.dumpTableSpace(tableSpaceName, receiver, fetchSize, false);
                receiver.getLatch().get(1, TimeUnit.HOURS);
                this.actualLogSequenceNumber = receiver.logSequenceNumber;
                LOGGER.log(Level.INFO, tableSpaceName + " After download local actualLogSequenceNumber is " + actualLogSequenceNumber);

            } catch (ClientSideMetadataProviderException | HDBException | InterruptedException | ExecutionException | TimeoutException internalError) {
                LOGGER.log(Level.SEVERE, tableSpaceName + " error downloading snapshot", internalError);
                throw new DataStorageManagerException(internalError);
            }

        }

    }

    public MetadataStorageManager getMetadataStorageManager() {
        return metadataStorageManager;
    }

    public List<Table> getAllVisibleTables(Transaction t) {
        return tables
                .values()
                .stream()
                .filter(s -> s.getCreatedInTransaction() == 0 || (t != null && t.transactionId == s.getCreatedInTransaction()))
                .map(AbstractTableManager::getTable)
                .collect(Collectors.toList());
    }

    public List<Table> getAllCommittedTables() {
        // No LOCK is necessary, since tables is a concurrent map and this function is only for
        // system monitoring
        return tables.values().stream().filter(s -> s.getCreatedInTransaction() == 0).map(AbstractTableManager::getTable).collect(Collectors.toList());

    }

    public List<Table> getAllTablesForPlanner() {
        // No LOCK is necessary, since tables is a concurrent map
        return tables.values().stream().map(AbstractTableManager::getTable).collect(Collectors.toList());

    }

    private void releaseWriteLock(long lockStamp, Object description) {
        generalLock.unlockWrite(lockStamp);
        if (LOGGER.isLoggable(Level.FINEST)) {
            LOGGER.log(Level.FINEST, "{0} ts {2} relwlock {1}", new Object[]{tableSpaceName, description, lockStamp});
        }
//        LOGGER.log(Level.SEVERE, "RELEASE TS WRITELOCK for " + description + " -> " + lockStamp + " " + generalLock);
    }

    public Map<String, AbstractIndexManager> getIndexesOnTable(String name) {
        Map<String, AbstractIndexManager> result = indexesByTable.get(name);
        if (result == null || result.isEmpty()) {
            return null;
        }
        return result;
    }

    boolean isTransactionRunningOnTable(String name) {
        return transactions
                .values()
                .stream()
                .anyMatch((t) -> (t.isOnTable(name)));
    }

    /**
     * Returns a pending transaction, other than the given one, that holds changes or locks on the
     * table (see {@link Transaction#isOnTable(String)}), or null if there is none.
     */
    private Transaction findOtherTransactionOnTable(String tableName, Transaction self) {
        for (Transaction t : transactions.values()) {
            if (t != self && t.isOnTable(tableName)) {
                return t;
            }
        }
        return null;
    }

    /**
     * Refuses a statement that would make a transaction start working on a table dropped by another
     * pending transaction, or whose indexes have been dropped by another pending transaction. The
     * changes of a transaction are kept by table name: once the drop of the table is committed they
     * would be applied to any table later created with the same name. An index dropped by another
     * transaction is refused for the same reason DROP INDEX refuses an index another transaction is
     * working on, see dropIndex. The locks of a transaction are not the issue: they are kept by the
     * lock manager that granted them, and always released through it (see {@link Transaction}).
     */
    private void checkTableNotDroppedByOtherTransaction(String tableName, Transaction transaction) throws StatementExecutionException {
        if (transaction == null) {
            return;
        }
        Map<String, AbstractIndexManager> tableIndexes = indexesByTable.get(tableName);
        for (Transaction t : transactions.values()) {
            if (t == transaction) {
                continue;
            }
            if (t.isTableDropped(tableName)) {
                throw new StatementExecutionException("table " + tableSpaceName + "." + tableName + " is being dropped by transaction "
                        + t.transactionId + ", it cannot be used in transaction " + transaction.transactionId);
            }
            if (tableIndexes != null && t.hasDroppedIndexes()) {
                for (String index : tableIndexes.keySet()) {
                    if (t.isIndexDropped(index)) {
                        throw new StatementExecutionException("index " + index + " of table " + tableSpaceName + "." + tableName
                                + " is being dropped by transaction " + t.transactionId + ", the table cannot be used in transaction "
                                + transaction.transactionId);
                    }
                }
            }
        }
    }

    /**
     * Returns a pending transaction, other than the given one, that holds changes or locks on the
     * index (see {@link Transaction#isOnIndex(String)}), or null if there is none.
     */
    private Transaction findOtherTransactionOnIndex(String indexName, Transaction self) {
        for (Transaction t : transactions.values()) {
            if (t != self && t.isOnIndex(indexName)) {
                return t;
            }
        }
        return null;
    }

    long handleLocalMemoryUsage() {
        long result = 0;
        for (AbstractTableManager tableManager : tables.values()) {
            TableManagerStats stats = tableManager.getStats();
            result += stats.getBuffersUsedMemory();
            result += stats.getKeysUsedMemory();
            result += stats.getDirtyUsedMemory();
        }
        return result;
    }

    void metadataUpdated(TableSpace tableSpace) {
        if (!tableSpace.uuid.equals(this.tableSpaceUUID)) {
            throw new IllegalArgumentException();
        }
        log.metadataUpdated(tableSpace.expectedReplicaCount);
        dataStorageManager.tableSpaceMetadataUpdated(tableSpace.uuid, tableSpace.expectedReplicaCount);
    }

    AbstractTableManager getTableManagerByUUID(String uuid) {
        //TODO: make this method more efficient
        for (AbstractTableManager manager : tables.values()) {
            if (manager.getTable().uuid.equals(uuid)) {
                return manager;
            }
        }
        throw new HerdDBInternalException("Cannot find tablemanager for " + uuid);
    }

    public Table[] collectChildrenTables(Table parentTable) {
        List<Table> list = new ArrayList<>();
        for (AbstractTableManager manager : tables.values()) {
            Table table = manager.getTable();
            if (table.isChildOfTable(parentTable.uuid)) {
                list.add(table);
            }
        }
        // selft reference
        if (parentTable.isChildOfTable(parentTable.uuid)) {
            list.add(parentTable);
        }
        return list.isEmpty() ? null : list.toArray(new Table[0]);
    }

    void rebuildForeignKeyReferences(Table table) {
        for (AbstractTableManager manager : tables.values()) {
            manager.rebuildForeignKeyReferences(table);
        }
    }

    private static class CheckpointFuture extends CompletableFuture {

        private final String tableName;

        public CheckpointFuture(String tableName) {
            this.tableName = tableName;
        }

        @Override
        public int hashCode() {
            int hash = 5;
            hash = 31 * hash + Objects.hashCode(this.tableName);
            return hash;
        }

        @Override
        public boolean equals(Object obj) {
            if (this == obj) {
                return true;
            }
            if (obj == null) {
                return false;
            }
            if (getClass() != obj.getClass()) {
                return false;
            }
            final CheckpointFuture other = (CheckpointFuture) obj;
            return Objects.equals(this.tableName, other.tableName);
        }

    }

    /**
     * Rolls back, on the activator thread, the transactions abandoned by their clients and those
     * whose rollback has been decided but not completed yet (see {@link Transaction#decideRollback()}).
     * <p>
     * The activator is a single thread for the whole node, so it never waits for anything without a
     * bound. The tablespace lock the rollback needs is chosen first, without claiming the completion,
     * then acquired with a bounded wait (see {@link #tryAcquireLockForAbandonedTransactionRollback});
     * only while holding it the completion is claimed, without waiting for pending activities. The
     * claim is therefore held only for the time of the rollback itself: a COMMIT or ROLLBACK of the
     * client, or a statement of the transaction, is never refused because the activator is merely
     * trying to get the lock. Once claimed, both the choice of the lock and the reason to roll back
     * are checked again, since both were evaluated before the claim: a DDL statement of the
     * transaction may have created a table or an index meanwhile, so that the read lock is no longer
     * enough, or the client may have used the transaction again while the activator waited for the
     * lock, so that it is no longer abandoned. In both cases the claim and the lock are given back:
     * the next pass tries again, if there is still a reason to.
     * <p>
     * If the lock cannot be acquired in time the rollback is decided all the same: the completion is
     * claimed for a moment, the transaction is marked as being rolled back, the claim is given back,
     * and then the transaction releases its locks, without writing anything. The usual reason is a
     * statement of another transaction holding the read lock while waiting for a row lock of the
     * abandoned transaction, which the write lock needed to dispose of what the transaction created
     * could otherwise never be granted until that wait timed out: now the statement goes on, releases
     * the read lock, and the next pass completes the rollback. Meanwhile the transaction cannot be
     * used, nor committed, since its changes are no longer protected by its locks; a ROLLBACK of the
     * client is accepted.
     * <p>
     * A failure rolling back one transaction, for instance the log refusing the ROLLBACK, is reported
     * and the pass goes on with the other transactions: the failed rollback is attempted again on the
     * next pass.
     */
    void processAbandonedTransactions() {
        if (!leader) {
            return;
        }
        long now = System.currentTimeMillis();
        long timeout = dbmanager.getAbandonedTransactionsTimeout();
        long abandonedTransactionTimeout = now - timeout;
        // forget the failures of the transactions that are gone
        abandonedTransactionRollbackFailures.retainAll(transactions.keySet());
        for (Transaction t : transactions.values()) {
            if (!isToRollBackByActivator(t, timeout, abandonedTransactionTimeout)) {
                continue;
            }
            try {
                if (!rollbackAbandonedTransaction(t, timeout, abandonedTransactionTimeout)) {
                    return;
                }
            } catch (RuntimeException err) {
                reportAbandonedTransactionRollbackFailure(t, err);
            }
        }
    }

    /**
     * Tells whether the activator has to roll back the given transaction: its rollback has been
     * decided, or it has been abandoned by its client, that is it has seen no activity since
     * {@code abandonedTransactionTimeout} (only if abandoned transactions are to be rolled back at
     * all, which a non-positive {@code timeout} disables).
     */
    private static boolean isToRollBackByActivator(Transaction t, long timeout, long abandonedTransactionTimeout) {
        return t.isRollbackDecided() || (timeout > 0 && t.isAbandoned(abandonedTransactionTimeout));
    }

    /**
     * Tries to roll back a transaction for the activator, see {@link #processAbandonedTransactions()}.
     *
     * @return false if the activator thread has been interrupted, and the pass must end
     */
    private boolean rollbackAbandonedTransaction(Transaction t, long timeout, long abandonedTransactionTimeout) {
        if (t.isCompletionClaimed()) {
            // somebody else is completing it
            LOGGER.log(Level.FINE, "tablespace {0}: transaction {1} to roll back is already being completed",
                    new Object[]{tableSpaceName, t.transactionId});
            return true;
        }
        if (t.isRollbackDecided() || abandonedTransactionRollbackFailures.contains(t.transactionId)) {
            // reported when the rollback was decided, or when it first failed
            LOGGER.log(Level.FINE, "tablespace {0}: trying again to roll back transaction {1}",
                    new Object[]{tableSpaceName, t.transactionId});
        } else {
            LOGGER.log(Level.SEVERE, "forcing rollback of abandoned transaction {0},"
                            + " created locally at {1},"
                            + " last activity locally at {2}",
                    new Object[]{t.transactionId,
                            new java.sql.Timestamp(t.localCreationTimestamp),
                            new java.sql.Timestamp(t.lastActivityTs)});
        }
        String description = "forceRollback" + t.transactionId;
        boolean exclusive = completionNeedsWriteLock(t, false);
        SystemInstrumentation.instrumentationPoint("abandonedTransactionRollbackLockChosen", t.transactionId, exclusive);
        long lockStamp;
        try {
            lockStamp = tryAcquireLockForAbandonedTransactionRollback(exclusive, description);
        } catch (InterruptedException err) {
            // DBManager.close() stops the activator through its stopped flag and joins it, it does
            // not interrupt it. The interrupt status is set again all the same, for whoever
            // interrupted this thread, and that stops the activator: its next wait for a request
            // throws InterruptedException, and the activator then leaves its loop and closes every
            // tablespace manager of the node. Nothing has been claimed nor written yet.
            Thread.currentThread().interrupt();
            return false;
        }
        if (lockStamp == 0) {
            decideRollbackOfAbandonedTransaction(t, exclusive, timeout, abandonedTransactionTimeout);
            return true;
        }
        try {
            if (!claimAbandonedTransactionCompletion(t)) {
                return true;
            }
            if (!isToRollBackByActivator(t, timeout, abandonedTransactionTimeout)) {
                // the client used the transaction while the activator waited for the lock
                t.releaseCompletionClaim();
                LOGGER.log(Level.INFO, "tablespace {0}: transaction {1} is no longer abandoned, its rollback has been canceled",
                        new Object[]{tableSpaceName, t.transactionId});
                return true;
            }
            if (!exclusive && completionNeedsWriteLock(t, false)) {
                // the transaction created a table or an index after the lock was chosen
                t.releaseCompletionClaim();
                LOGGER.log(Level.FINE, "tablespace {0}: the rollback of transaction {1} now needs the tablespace write lock,"
                        + " will retry later", new Object[]{tableSpaceName, t.transactionId});
                return true;
            }
            // if the log refuses the ROLLBACK before writing it the claim is given back, and the next
            // pass tries again; once the write has been issued the transaction is rolled back, at
            // least in memory, also if the write fails, see completeTransactionSync
            forceTransactionRollback(t.transactionId);
            return true;
        } finally {
            if (exclusive) {
                releaseWriteLock(lockStamp, description);
            } else {
                releaseReadLock(lockStamp, description);
            }
        }
    }

    /**
     * The transactions whose rollback by the activator has failed, so that the failure is reported in
     * full only the first time, and not again on every pass while the cause lasts. Touched only by the
     * activator, see {@link #processAbandonedTransactions()}.
     */
    private final Set<Long> abandonedTransactionRollbackFailures = ConcurrentHashMap.newKeySet();

    private void reportAbandonedTransactionRollbackFailure(Transaction t, RuntimeException err) {
        if (abandonedTransactionRollbackFailures.add(t.transactionId)) {
            LOGGER.log(Level.SEVERE, "tablespace " + tableSpaceName + ": cannot roll back transaction " + t.transactionId
                    + ", it will be retried on the next passes of the activator", err);
        } else {
            LOGGER.log(Level.FINE, "tablespace {0}: cannot roll back transaction {1} yet: {2}",
                    new Object[]{tableSpaceName, t.transactionId, err.toString()});
        }
    }

    /**
     * Claims, for the activator, the completion of a transaction to roll back, without waiting for its
     * pending activities.
     *
     * @return true if the activator now owns the completion, false if it must leave the transaction
     * alone for now (pending activities, or completed by somebody else meanwhile)
     */
    private boolean claimAbandonedTransactionCompletion(Transaction t) {
        try {
            return validateTransactionBeforeTxCommand(t.transactionId, PendingActivities.GIVE_UP);
        } catch (StatementExecutionException e) {
            // completed, or being completed, by somebody else since it was looked at
            LOGGER.log(Level.FINE, "tablespace {0}: cannot roll back transaction {1}: {2}",
                    new Object[]{tableSpaceName, t.transactionId, e.getMessage()});
            return false;
        } catch (RuntimeException e) {
            LOGGER.log(Level.SEVERE, "Failed to validate transaction " + t.transactionId, e);
            return false;
        }
    }

    /**
     * Decides the rollback of a transaction the activator could not lock the tablespace for, see
     * {@link #processAbandonedTransactions()}: claims the completion for a moment, checks that the
     * transaction is still abandoned (the client may have used it while the activator waited for the
     * lock), marks it as being rolled back, gives the claim back, and only then releases the locks of
     * the transaction, which may be many: holding the claim meanwhile would make a COMMIT, a ROLLBACK
     * or a statement of the client fail as "already being committed or rolled back". Nothing is
     * written to the log; the next pass of the activator, or a ROLLBACK of the client, completes it.
     * <p>
     * The claim keeps a COMMIT of the client from running while the decision is taken: a COMMIT
     * already holding it makes this give up, and a COMMIT claiming afterwards finds the decision and
     * is refused. The decision is recorded before the claim is given back, so whoever claims next, or
     * finds the claim given back, sees it. A ROLLBACK of the client claiming as soon as the claim is
     * given back releases the same locks concurrently: each lock is released only by whoever removes
     * it from the transaction, see {@link Transaction#releaseAllLocks()}.
     */
    private void decideRollbackOfAbandonedTransaction(Transaction t, boolean exclusive, long timeout, long abandonedTransactionTimeout) {
        if (t.isRollbackDecided()) {
            LOGGER.log(Level.FINE, "tablespace {0}: could not acquire the tablespace {1} lock within {2} ms to roll back"
                    + " transaction {3}, will retry later", new Object[]{tableSpaceName, exclusive ? "write" : "read",
                    ABANDONED_TRANSACTION_ROLLBACK_LOCK_TIMEOUT_MS, t.transactionId});
            return;
        }
        if (!claimAbandonedTransactionCompletion(t)) {
            return;
        }
        try {
            if (!isToRollBackByActivator(t, timeout, abandonedTransactionTimeout)) {
                // the client used the transaction while the activator waited for the lock
                LOGGER.log(Level.INFO, "tablespace {0}: transaction {1} is no longer abandoned, its rollback has been canceled",
                        new Object[]{tableSpaceName, t.transactionId});
                return;
            }
            t.markRollbackDecided();
        } finally {
            t.releaseCompletionClaim();
        }
        t.releaseAllLocks();
        // the rollback has just been reported at SEVERE level, this only tells why it is not complete
        LOGGER.log(Level.INFO, "tablespace {0}: could not acquire the tablespace {1} lock within {2} ms to roll back"
                + " abandoned transaction {3}: its locks have been released, it accepts only a ROLLBACK from now on,"
                + " and its rollback will be retried later", new Object[]{tableSpaceName, exclusive ? "write" : "read",
                ABANDONED_TRANSACTION_ROLLBACK_LOCK_TIMEOUT_MS, t.transactionId});
    }

    /**
     * Tries to acquire the tablespace lock the rollback of an abandoned transaction needs, waiting at
     * most {@link #ABANDONED_TRANSACTION_ROLLBACK_LOCK_TIMEOUT_MS}. The activator is a single thread
     * for the whole node (checkpoints, leadership, failover of every tablespace), so it must never
     * wait for the tablespace lock without a bound: a statement holding the read lock may be waiting
     * for a row lock of the very transaction to roll back, and every reader queues behind a writer
     * waiting for the lock.
     *
     * @return the stamp of the lock, or 0 if it could not be acquired in time
     */
    private long tryAcquireLockForAbandonedTransactionRollback(boolean exclusive, Object description) throws InterruptedException {
        if (LOGGER.isLoggable(Level.FINEST)) {
            LOGGER.log(Level.FINEST, "{0} try {1} {2}", new Object[]{tableSpaceName, exclusive ? "wlock" : "rlock", description});
        }
        return exclusive
                ? generalLock.tryWriteLock(ABANDONED_TRANSACTION_ROLLBACK_LOCK_TIMEOUT_MS, TimeUnit.MILLISECONDS)
                : generalLock.tryReadLock(ABANDONED_TRANSACTION_ROLLBACK_LOCK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
    }

    void runLocalTableCheckPoints() {
        if (dbmanager.isFatal()) {
            return;
        }
        if (isFailed()) {
            // FINE: this runs at every pass of the activator while the tablespace stays failed
            LOGGER.log(Level.FINE, "Local table checkpoints of tablespace {0} skipped: the tablespace is failed", tableSpaceName);
            return;
        }
        Set<String> tablesToDo = new HashSet<>(tablesNeedingCheckPoint);
        tablesNeedingCheckPoint.clear();
        for (String table : tablesToDo) {
            LOGGER.log(Level.INFO, "Forcing local checkpoint table " + this.tableSpaceName + "." + table);
            AbstractTableManager tableManager = tables.get(table);
            if (tableManager != null) {
                try {
                    tableManager.checkpoint(false);
                } catch (ThreadDeath ex) {
                    throw ex;
                } catch (Throwable ex) {
                    // an Error too: it belongs to this table, it must not end the activator
                    if (dbmanager.handleFatalError("checkpoint of table " + tableSpaceName + "." + table, ex)) {
                        return;
                    }
                    if (closed) {
                        // stopped meanwhile: its tables, closed, refuse to checkpoint
                        LOGGER.log(Level.FINE, "checkpoint of table {0}.{1} refused, the tablespace has been closed",
                                new Object[]{tableSpaceName, table});
                    } else if (isFailed()) {
                        // failed by this checkpoint, or meanwhile: the failure has already been
                        // reported, when the tablespace was marked as failed
                        LOGGER.log(Level.WARNING, "checkpoint of table {0}.{1} failed, the tablespace is failed: {2}",
                                new Object[]{tableSpaceName, table, ex.toString()});
                    } else {
                        LOGGER.log(Level.SEVERE, "Bad error on table checkpoint", ex);
                    }
                }
            }
        }
    }

    /**
     * Refuses a scan or a step of a restore once the node has been stopped by a fatal error, see
     * {@link DBManager#handleFatalError}: as a statement, it would read or change a memory that may
     * have been left half changed.
     */
    private void checkNodeNotFatal() throws StatementExecutionException {
        if (dbmanager.isFatal()) {
            throw dbmanager.fatalStateError();
        }
    }

    public void restoreRawDumpedEntryLogs(List<DumpedLogEntry> entries) throws DataStorageManagerException, DDLException, EOFException {
        checkNodeNotFatal();
        long lockStamp = acquireWriteLock("restoreRawDumpedEntryLogs");
        try {
            for (DumpedLogEntry ld : entries) {
                apply(new CommitLogResult(ld.logSequenceNumber, false, false),
                        LogEntry.deserialize(ld.entryData), true);
            }
        } finally {
            releaseWriteLock(lockStamp, "restoreRawDumpedEntryLogs");
        }
    }

    public void beginRestoreTable(byte[] tableDef, LogSequenceNumber dumpLogSequenceNumber) {
        checkNodeNotFatal();
        Table table = Table.deserialize(tableDef);
        long lockStamp = acquireWriteLock("beginRestoreTable " + table.name);
        try {
            if (tables.containsKey(table.name)) {
                throw new TableAlreadyExistsException(table.name);
            }
            bootTable(table, 0, dumpLogSequenceNumber, true);
        } finally {
            releaseWriteLock(lockStamp, "beginRestoreTable " + table.name);
        }
    }

    /**
     * Loads a chunk of the records of a table being restored (see {@link #beginRestoreTable}). The
     * table is visible to statements since beginRestoreTable, and the load takes no row lock, so the
     * tablespace write lock keeps every statement, COMMIT and ROLLBACK out while the chunk is
     * written, as for the other steps of the restore. The lock is taken for each chunk, not for the
     * whole restore of the table, which can be long: statements can run between two chunks. Nothing
     * here waits for callbacksExecutor.
     */
    public void restoreTableData(String table, List<Record> records) throws DataStorageManagerException {
        checkNodeNotFatal();
        long lockStamp = acquireWriteLock("restoreTableData " + table);
        try {
            AbstractTableManager tableManager = tables.get(table);
            if (!(tableManager instanceof TableManager)) {
                throw new TableDoesNotExistException("no table " + table + " being restored in tablespace " + tableSpaceName);
            }
            SystemInstrumentation.instrumentationPoint("restoreTableDataLocked", tableSpaceName, table);
            ((TableManager) tableManager).writeFromDump(records);
        } finally {
            releaseWriteLock(lockStamp, "restoreTableData " + table);
        }
    }

    /**
     * Completes the restore of a table and builds its indexes. The table is visible since
     * beginRestoreTable, so statements could change it while the indexes are built from its records:
     * the build takes no row lock, so the tablespace write lock keeps every statement, COMMIT and
     * ROLLBACK out until the indexes are complete. Nothing here waits for callbacksExecutor.
     */
    public void restoreTableFinished(String table, List<Index> indexes) {
        checkNodeNotFatal();
        long lockStamp = acquireWriteLock("restoreTableFinished " + table);
        try {
            TableManager tableManager = (TableManager) tables.get(table);
            tableManager.restoreFinished();
            SystemInstrumentation.instrumentationPoint("restoreTableFinishedLocked", tableSpaceName, table);

            for (Index index : indexes) {
                bootIndex(index, tableManager, false, 0, true, true);
            }
        } finally {
            releaseWriteLock(lockStamp, "restoreTableFinished " + table);
        }
    }

    public void restoreRawDumpedTransactions(List<Transaction> entries) {
        checkNodeNotFatal();
        for (Transaction ld : entries) {
            LOGGER.log(Level.INFO, "restore transaction " + ld);
            transactions.put(ld.transactionId, ld);
        }
    }

    @SuppressFBWarnings("RCN_REDUNDANT_NULLCHECK_OF_NULL_VALUE")
    void dumpTableSpace(String dumpId, Channel channel, int fetchSize, boolean includeLog) throws DataStorageManagerException, LogNotAvailableException {

        LOGGER.log(Level.INFO, "dumpTableSpace dumpId:{0} channel {1} fetchSize:{2}, includeLog:{3}", new Object[]{dumpId, channel, fetchSize, includeLog});

        TableSpaceCheckpoint checkpoint;

        List<DumpedLogEntry> txlogentries = new CopyOnWriteArrayList<>();
        CommitLogListener logDumpReceiver = new CommitLogListener() {
            @Override
            public void logEntry(LogSequenceNumber logPos, LogEntry data) {
                // we are going to capture all the changes to the tablespace during the dump, in order to replay
                // eventually 'missed' changes during the dump
                txlogentries.add(new DumpedLogEntry(logPos, data.serialize()));
                //LOGGER.log(Level.SEVERE, "dumping entry " + logPos + ", " + data + " nentries: " + txlogentries.size());
            }
        };

        long lockStamp = acquireWriteLock(null);

        if (includeLog) {
            log.attachCommitLogListener(logDumpReceiver);
        }

        try {
            checkpoint = checkpoint(true /* compact records*/, true, true /* already locked */);
            LOGGER.log(Level.INFO, "Created checkpoint at {}", checkpoint);
            if (checkpoint == null) {
                throw new DataStorageManagerException("failed to create a checkpoint, check logs for the reason");
            }
        } catch (RuntimeException err) {
            // DataStorageManagerException and LogNotAvailableException included: nothing has been sent
            // yet, give back what has been taken above
            if (includeLog) {
                log.removeCommitLogListener(logDumpReceiver);
            }
            releaseWriteLock(lockStamp, "senddump");
            throw err;
        }

        /* Downgrade lock */
//        System.err.println("DOWNGRADING LOCK " + lockStamp + " TO READ");
        lockStamp = generalLock.tryConvertToReadLock(lockStamp);
        if (lockStamp == 0) {
            throw new DataStorageManagerException("unable to downgrade lock");
        }
        try {
            final int timeout = 60000;
            LogSequenceNumber checkpointSequenceNumber = checkpoint.sequenceNumber;

            long id = channel.generateRequestId();
            LOGGER.log(Level.INFO, "start sending dump, dumpId: {0} to client {1}", new Object[]{dumpId, channel});
            try (Pdu response_to_start = channel.sendMessageWithPduReply(id, PduCodec.TablespaceDumpData.write(
                    id, tableSpaceName, dumpId, "start", null, stats.getTablesize(), checkpointSequenceNumber.ledgerId, checkpointSequenceNumber.offset, null, null), timeout)) {
                if (response_to_start.type != Pdu.TYPE_ACK) {
                    LOGGER.log(Level.SEVERE, "error response at start command");
                    return;
                }
            }

            if (includeLog) {
                List<Transaction> transactionsSnapshot = new ArrayList<>();
                dataStorageManager.loadTransactions(checkpointSequenceNumber, tableSpaceUUID, transactionsSnapshot::add);
                List<Transaction> batch = new ArrayList<>();
                for (Transaction t : transactionsSnapshot) {
                    batch.add(t);
                    if (batch.size() == 10) {
                        sendTransactionsDump(batch, channel, dumpId, timeout);
                    }
                }
                sendTransactionsDump(batch, channel, dumpId, timeout);
            }

            for (Entry<String, LogSequenceNumber> entry : checkpoint.tablesCheckpoints.entrySet()) {
                final AbstractTableManager tableManager = tables.get(entry.getKey());
                final LogSequenceNumber sequenceNumber = entry.getValue();
                if (tableManager.isSystemTable()) {
                    continue;
                }
                try {
                    LOGGER.log(Level.INFO, "Sending table checkpoint for {} took at sequence number {}", new Object[]{tableManager.getTable().name, sequenceNumber});
                    FullTableScanConsumer sink = new SingleTableDumper(tableSpaceName, tableManager, channel, dumpId, timeout, fetchSize);
                    tableManager.dump(sequenceNumber, sink);
                } catch (DataStorageManagerException err) {
                    LOGGER.log(Level.SEVERE, "error sending dump id " + dumpId, err);
                    long errorid = channel.generateRequestId();
                    try (Pdu response = channel.sendMessageWithPduReply(errorid, PduCodec.TablespaceDumpData.write(
                            id, tableSpaceName, dumpId, "error", null, 0,
                            0, 0,
                            null, null),
                            timeout)) {
                    }
                    return;
                }
            }

            if (!txlogentries.isEmpty()) {
                txlogentries.sort(Comparator.naturalOrder());
                sendDumpedCommitLog(txlogentries, channel, dumpId, timeout);
            }

            LogSequenceNumber finishLogSequenceNumber = log.getLastSequenceNumber();
            channel.sendOneWayMessage(PduCodec.TablespaceDumpData.write(
                    id, tableSpaceName, dumpId, "finish", null, 0,
                    finishLogSequenceNumber.ledgerId, finishLogSequenceNumber.offset,
                    null, null), (Throwable error) -> {
                        if (error != null) {
                            LOGGER.log(Level.SEVERE, "Cannot send last dump msg for " + dumpId, error);
                        } else {
                            LOGGER.log(Level.INFO, "Sent last dump msg for " + dumpId);
                        }
            });
        } catch (InterruptedException | TimeoutException error) {
            LOGGER.log(Level.SEVERE, "error sending dump id " + dumpId, error);
        } finally {
            releaseReadLock(lockStamp, "senddump");

            if (includeLog) {
                log.removeCommitLogListener(logDumpReceiver);
            }

            for (Entry<String, LogSequenceNumber> entry : checkpoint.tablesCheckpoints.entrySet()) {
                String tableName = entry.getKey();
                AbstractTableManager tableManager = tables.get(tableName);
                String tableUUID = tableManager.getTable().uuid;
                LogSequenceNumber seqNumber = entry.getValue();
                LOGGER.log(Level.INFO, "unPinTableCheckpoint {0}.{1} ({2}) {3}", new Object[]{tableSpaceUUID, tableName, tableUUID, seqNumber});
                dataStorageManager.unPinTableCheckpoint(tableSpaceUUID, tableUUID, seqNumber);
            }
        }

    }

    private void sendTransactionsDump(List<Transaction> batch, Channel channel, String dumpId, final int timeout) throws TimeoutException, InterruptedException {
        if (batch.isEmpty()) {
            return;
        }
        List<KeyValue> encodedTransactions = batch
                .stream()
                .map(tr -> {
                    return new KeyValue(Bytes.from_long(tr.transactionId), Bytes.from_array(tr.serialize()));
                })
                .collect(Collectors.toList());
        long id = channel.generateRequestId();
        try (Pdu response_to_transactionsData = channel.sendMessageWithPduReply(id, PduCodec.TablespaceDumpData.write(
                id, tableSpaceName, dumpId, "transactions", null, 0,
                0, 0,
                null, encodedTransactions), timeout)) {
            if (response_to_transactionsData.type != Pdu.TYPE_ACK) {
                LOGGER.log(Level.SEVERE, "error response at transactionsData command");
            }
        }
        batch.clear();
    }

    private void sendDumpedCommitLog(List<DumpedLogEntry> txlogentries, Channel channel, String dumpId, final int timeout) throws TimeoutException, InterruptedException {
        List<KeyValue> batch = new ArrayList<>();
        for (DumpedLogEntry e : txlogentries) {
            batch.add(new KeyValue(Bytes.from_array(e.logSequenceNumber.serialize()),
                    Bytes.from_array(e.entryData)));
        }
        long id = channel.generateRequestId();
        try (Pdu response_to_txlog = channel.sendMessageWithPduReply(id, PduCodec.TablespaceDumpData.write(
                id, tableSpaceName, dumpId, "txlog", null, 0,
                0, 0,
                null, batch), timeout)) {

            if (response_to_txlog.type != Pdu.TYPE_ACK) {
                LOGGER.log(Level.SEVERE, "error response at txlog command");
            }
        }

    }

    public void restoreFinished() throws DataStorageManagerException {
        checkNodeNotFatal();
        LOGGER.log(Level.INFO, "restore finished of tableSpace " + tableSpaceName + ". requesting checkpoint");
        transactions.clear();
        checkpoint(false, false, false);
    }

    public boolean isVirtual() {
        return virtual;
    }

    private class FollowerThread implements Runnable {

        private volatile CountDownLatch running = new CountDownLatch(1);

        @Override
        public String toString() {
            return "FollowerThread{" + tableSpaceName + '}';
        }

        @Override
        public void run() {
            try (CommitLog.FollowerContext context = log.startFollowing(actualLogSequenceNumber)) {
                while (!isLeader() && !closed) {
                    long readLock = acquireReadLock("follow");
                    try {
                        log.followTheLeader(actualLogSequenceNumber, (LogSequenceNumber num, LogEntry u) -> {
                            try {
                                apply(new CommitLogResult(num, false, true), u, false);
                            } catch (Throwable t) {
                                // marked as failed before the read lock is released: a checkpoint
                                // waiting for the write lock must find this tablespace failed, it
                                // would persist a state that lacks the entry
                                setFailed("the follower cannot apply the entry at " + num, t);
                                throw new RuntimeException(t);
                            }
                            return !isLeader() && !closed;
                        }, context);
                    } finally {
                        releaseReadLock(readLock, "follow");
                    }
                }
            } catch (Throwable t) {
                setFailed("follower error", t);
            } finally {
                running.countDown();
            }
        }

        void waitForStop() throws InterruptedException {
            LOGGER.log(Level.INFO, "Waiting for FollowerThread of {0} to stop", tableSpaceName);
            running.await();
            LOGGER.log(Level.INFO, "FollowerThread of {0} stopped", tableSpaceName);
        }
    }

    /**
     * Marks this tablespace as failed: its memory can no longer be trusted to match the log and the
     * data storage. The activator is woken up to stop it and, if its log can be replayed, to start it
     * again from the last checkpoint and the log. Once failed, a tablespace never writes a
     * checkpoint. Every failure goes through here, or through {@link #failAfterAppend}, which
     * reports it the same way; the reason is logged once, at the first failure. The tablespace is
     * marked as failed before any message is built, which can fail when the heap is exhausted.
     *
     * <p>
     * A fatal cause (see {@link DBManager#isFatalError}) stops the whole node too, see
     * {@link DBManager#handleFatalError}: the tablespace is then not restarted.
     * </p>
     *
     * @param reason what failed, for the log
     * @param cause the error, or null
     */
    public void setFailed(String reason, Throwable cause) {
        // marked before anything else is done: building a message can fail when the heap is exhausted
        boolean first = failed.compareAndSet(false, true);
        reportFailure(first, reason, cause);
    }

    /**
     * Reports the failure of this tablespace, already marked as failed: a fatal cause stops the node,
     * the reason is logged if this is the first failure, and the activator is woken up. Building a
     * message can fail when the heap is exhausted: the node is stopped, and the activator woken up,
     * anyway.
     *
     * @param first true if this is the failure that marked the tablespace as failed
     */
    private void reportFailure(boolean first, String reason, Throwable cause) {
        try {
            if (cause != null) {
                String where;
                try {
                    where = "tablespace " + tableSpaceName + ": " + reason;
                } catch (Throwable messageError) {
                    where = reason;
                }
                dbmanager.handleFatalError(where, cause);
            }
            if (first) {
                try {
                    if (isExpectedWhileClosing(cause)) {
                        // a statement still running when the tablespace is stopped, on a normal close
                        // or when this node stops leading it: the log, or the executor applying its
                        // changes, has just been closed. The tablespace boots again from its log anyway.
                        LOGGER.log(Level.INFO, "tablespace " + tableSpaceName + " on " + nodeId + " is being closed: " + reason
                                + " (" + cause + ")");
                    } else {
                        LOGGER.log(Level.SEVERE, "tablespace " + tableSpaceName + " on " + nodeId + " marked as failed: " + reason, cause);
                    }
                } catch (Throwable logError) {
                    // the tablespace is marked as failed anyway
                    dbmanager.handleFatalError("failure of a tablespace", logError);
                }
            }
        } finally {
            dbmanager.triggerActivator(ActivatorRunRequest.FULL);
        }
    }

    /**
     * Tells whether a failure is the expected one of a statement still running while this tablespace
     * is being closed: the log has been closed, or the cause is the refusal of the closed executor or
     * of the closed log. Any other failure in that window is a genuine one.
     */
    private boolean isExpectedWhileClosing(Throwable cause) {
        if (!closed || cause == null || DBManager.isFatalError(cause)) {
            return false;
        }
        if (log.isClosed()) {
            return true;
        }
        int depth = 0;
        for (Throwable t = cause; t != null && depth < 32; t = t.getCause(), depth++) {
            if (t instanceof RejectedExecutionException || t instanceof LogNotAvailableException) {
                return true;
            }
        }
        return false;
    }

    /**
     * Writes an entry to the log, unless this tablespace or its log has failed: in that case nothing
     * is written and the statement is refused. Every entry written by this node as leader goes
     * through here.
     * <p>
     * Once failed, the memory of the tablespace may differ from its log, and anything validated
     * against that memory must not reach the log: the tablespace is going to be restarted from its
     * log anyway. The refusal is a {@link TableSpaceFailedException}, which clients retry, as for a
     * change of leader, once the tablespace is back. A tablespace failed for good (see
     * {@link #isFailedForGood()}) is never restarted: its refusal is a plain error, and it still
     * writes the ROLLBACK of a transaction, see {@link #isAcceptedWhenFailed}; its log is never
     * replayed, and a ROLLBACK only discards changes kept by the transaction itself.
     * </p>
     * <p>
     * Reading the flags without any lock is enough: a statement that fails the tablespace after
     * writing an entry does it while still holding every lock it took, see {@link #failAfterAppend},
     * so a statement depending on what that one changed cannot have passed its own validation yet.
     * </p>
     */
    CommitLogResult appendToLog(LogEntry entry, boolean sync) throws LogNotAvailableException, StatementExecutionException {
        if (isFailed()) {
            if (isFailedForGood()) {
                if (entry.type != LogEntryType.ROLLBACKTRANSACTION || log.isFailed()) {
                    throw new StatementExecutionException("tablespace " + tableSpaceName
                            + " has failed and its log cannot be replayed: it accepts no more writes");
                }
            } else {
                throw new TableSpaceFailedException("tablespace " + tableSpaceName + " on " + nodeId
                        + " has failed and is being restarted from its log: nothing has been written, retry later");
            }
        }
        return log.log(entry, sync);
    }

    /**
     * Handles any failure that happens after an entry has been written to the log, or after its
     * write has been issued: the apply of the entry, the wait for the write, or the write of a
     * further entry of the same statement. The log may hold the entry while the memory does not
     * reflect it, and the log is the only source of truth, so the tablespace is marked as failed (see
     * {@link #setFailed}): it is restarted, rebuilding its memory from the last checkpoint and the
     * log, and meanwhile it writes nothing more to the log, see {@link #appendToLog}.
     * <p>
     * The caller must call this while it still holds every lock taken for the statement: the locks
     * of the records and of the unique index values, the tablespace lock and the checkpoint lock of
     * the table. A checkpoint, which needs the tablespace write lock, then finds the tablespace
     * failed and refuses to run, instead of persisting a memory that may lack the entry while
     * recording a log position past it; and no other statement can validate against what this one
     * left half changed and reach the log.
     * </p>
     * <p>
     * An error already handled here, by an inner call, is returned as it is. A fatal error (see
     * {@link DBManager#isFatalError}) is rethrown, after the node has been stopped.
     * </p>
     * <p>
     * The tablespace is marked as failed, and a fatal error stops the node, before any message is
     * built: building one can fail when the heap is exhausted, and the description of what failed
     * is then replaced by a fixed one.
     * </p>
     *
     * @param what describes what failed, for the log and for the client; called only here
     * @param error the failure, possibly wrapped in a CompletionException
     * @return the error to report to the client
     */
    OutcomeUnknownException failAfterAppend(Supplier<String> what, Throwable error) {
        Throwable cause = error;
        while (cause instanceof CompletionException && cause.getCause() != null) {
            cause = cause.getCause();
        }
        if (cause instanceof OutcomeUnknownException) {
            return (OutcomeUnknownException) cause;
        }
        // marked before any message is built, which can fail when the heap is exhausted
        boolean first = failed.compareAndSet(false, true);
        String description;
        String reason;
        try {
            description = what.get();
            reason = description + "; the outcome of the statement is unknown";
        } catch (Throwable messageError) {
            dbmanager.handleFatalError("failure of a tablespace", messageError);
            description = "a statement failed after writing to the log";
            reason = description;
        }
        reportFailure(first, reason, cause);
        if (cause instanceof VirtualMachineError && DBManager.isFatalError(cause)) {
            throw (VirtualMachineError) cause;
        }
        try {
            String consequence = log.isReplayable()
                    ? "the tablespace has failed and will be restarted from its log"
                    : "the tablespace has failed and, as its log cannot be replayed, accepts no more writes";
            return new OutcomeUnknownException("tablespace " + tableSpaceName + ": " + description + "; the change may or may not have"
                    + " been applied: " + consequence + " (" + cause + ")", cause);
        } catch (VirtualMachineError messageError) {
            dbmanager.handleFatalError("failure of a tablespace", messageError);
            throw messageError;
        }
    }

    /**
     * As {@link #failAfterAppend}, for a caller that completes a future with the failure instead of
     * throwing it: a fatal error is returned too, once the node has been stopped.
     *
     * @return the error to complete the future of the statement with
     */
    Throwable failureAfterAppend(Supplier<String> what, Throwable error) {
        try {
            return failAfterAppend(what, error);
        } catch (VirtualMachineError fatal) {
            return fatal;
        }
    }

    /**
     * Stops the node if an error caught where a statement turns it into the failure of its future is
     * fatal (see {@link DBManager#handleFatalError}): a fatal error must never be swallowed, reaching
     * only the client.
     */
    void stopNodeIfFatal(Throwable error) {
        dbmanager.handleFatalError("statement on a tablespace", error);
    }

    /**
     * Applies, on callbacksExecutor, the changes of a statement whose entries have been written to
     * the log, once the writes complete. Any failure from there on, including a failed write and an
     * apply that never runs because the executor refuses it, is handled by {@link #failAfterAppend}
     * before the returned future completes, hence before any stage the caller chains to it to
     * release its locks.
     *
     * @param written completes when the entries have been written
     * @param change applies the entries and returns the result of the statement
     */
    <T> CompletableFuture<T> applyAfterAppend(CompletableFuture<?> written, AppendedChange<T> change) {
        try {
            CompletableFuture<T> applied = written.thenApplyAsync((ignored) -> {
                // a test can make the apply fail here
                SystemInstrumentation.instrumentationPoint("tableSpaceApplyAfterAppend", this, change);
                return change.apply();
            }, callbacksExecutor);
            return applied.handle((result, error) -> {
                if (error != null) {
                    throw failAfterAppend(change, error);
                }
                return result;
            });
        } catch (Throwable err) {
            // the RejectedExecutionException of an executor refusing the apply when the write is
            // already complete; on JDK 8, any Error thrown by the executor, as "unable to create new
            // native thread"; or a failed allocation. This method must never throw: the caller
            // releases the locks of the statement when the returned future completes
            return Futures.exception(failureAfterAppend(change, err));
        }
    }

    /**
     * The apply of the entries of a statement already written to the log, see
     * {@link #applyAfterAppend}. It describes the statement only when asked, on a failure, so that
     * nothing is allocated for the description when the apply succeeds.
     */
    abstract static class AppendedChange<T> implements Supplier<String> {

        /**
         * Applies the entries and returns the result of the statement.
         */
        abstract T apply();

        /**
         * Describes the statement, for the log and for the client.
         */
        abstract String describe();

        @Override
        public final String get() {
            return describe();
        }

        @Override
        public final String toString() {
            return describe();
        }
    }

    /**
     * Describes a log entry for the log and for a client, without its data.
     */
    static String describe(LogEntry entry) {
        String type;
        switch (entry.type) {
            case LogEntryType.CREATE_TABLE:
                type = "CREATE TABLE";
                break;
            case LogEntryType.INSERT:
                type = "INSERT";
                break;
            case LogEntryType.UPDATE:
                type = "UPDATE";
                break;
            case LogEntryType.DELETE:
                type = "DELETE";
                break;
            case LogEntryType.BEGINTRANSACTION:
                type = "BEGIN";
                break;
            case LogEntryType.COMMITTRANSACTION:
                type = "COMMIT";
                break;
            case LogEntryType.ROLLBACKTRANSACTION:
                type = "ROLLBACK";
                break;
            case LogEntryType.ALTER_TABLE:
                type = "ALTER TABLE";
                break;
            case LogEntryType.DROP_TABLE:
                type = "DROP TABLE";
                break;
            case LogEntryType.CREATE_INDEX:
                type = "CREATE INDEX";
                break;
            case LogEntryType.DROP_INDEX:
                type = "DROP INDEX";
                break;
            case LogEntryType.TRUNCATE_TABLE:
                type = "TRUNCATE TABLE";
                break;
            case LogEntryType.TABLE_CONSISTENCY_CHECK:
                type = "consistency check";
                break;
            default:
                type = "entry of type " + entry.type;
                break;
        }
        return type + (entry.tableName != null ? " on table " + entry.tableName : "")
                + (entry.transactionId > 0 ? " in transaction " + entry.transactionId : "");
    }

    public boolean isFailed() {
        if (virtual) {
            return false;
        }
        return failed.get() || log.isFailed();
    }

    /**
     * Tells whether this tablespace has failed and cannot be restarted, because its log cannot be
     * replayed (see {@link CommitLog#isReplayable()}): it stays failed, it can still be read but it
     * refuses every write, except the ROLLBACK of the transactions still open, see
     * {@link #isAcceptedWhenFailed}.
     */
    public boolean isFailedForGood() {
        return isFailed() && !log.isReplayable();
    }

    /**
     * Tells whether a statement is executed by a failed tablespace, see {@link #isFailed()}: the
     * reads, and the ROLLBACK of a transaction. Every other statement writes to the log, or would
     * start a transaction, and is refused at once, before it is validated: the memory of a failed
     * tablespace may differ from its log, and a statement validated against it could fail with an
     * error that the log does not justify, as a duplicate key, instead of being refused. The refusal
     * of the log (see {@link #appendToLog}) remains the guard for a statement that passes this check
     * while the tablespace fails.
     * <p>
     * The ROLLBACK goes on as for a tablespace that has not failed: it releases the locks of the
     * transaction, then a tablespace that is going to be restarted refuses to write it, like any other
     * entry, while a tablespace failed for good (see {@link #isFailedForGood()}) writes it, since it
     * only discards changes kept by the transaction itself; refusing it would keep the transaction,
     * and its locks, forever.
     * </p>
     */
    private static boolean isAcceptedWhenFailed(Statement statement, TransactionContext transactionContext) {
        if (statement instanceof RollbackTransactionStatement) {
            return true;
        }
        if (transactionContext.transactionId == TransactionContext.AUTOTRANSACTION_ID
                && statement.supportsTransactionAutoCreate()) {
            // it would start a transaction
            return false;
        }
        if (statement instanceof SQLPlannedOperationStatement) {
            // a planned operation that changes data runs its changes as statements of their own,
            // after reading the records to change
            PlannerOp rootOp = ((SQLPlannedOperationStatement) statement).getRootOp();
            return !(rootOp instanceof InsertOp
                    || rootOp instanceof UpdateOp
                    || rootOp instanceof DeleteOp
                    || rootOp instanceof ReplaceOp);
        }
        return statement instanceof ScanStatement
                || statement instanceof GetStatement;
    }

    private void startAsFollower() throws DataStorageManagerException, LogNotAvailableException {
        if (dbmanager.getMode().equals(ServerConfiguration.PROPERTY_MODE_DISKLESSCLUSTER)) {
            // in diskless cluster mode there is no need to really 'follow' the leader
        } else {
            followerThread = new FollowerThread();
            dbmanager.submit(followerThread);
        }
    }

    private void startAsLeader(int expectedReplicaCount) throws DataStorageManagerException, DDLException, LogNotAvailableException {
        if (virtual) {

        } else {

            LOGGER.log(Level.INFO, "startAsLeader {0} tablespace {1}", new Object[]{nodeId, tableSpaceName});
            recoverForLeadership();

            // every pending transaction MUST be rollback back
            List<Long> pending_transactions = new ArrayList<>(this.transactions.keySet());
            log.startWriting(expectedReplicaCount);
            LOGGER.log(Level.INFO, "startAsLeader {0} tablespace {1} log, there were {2} pending transactions to be rolledback", new Object[]{nodeId, tableSpaceName, pending_transactions.size()});
            // No tablespace lock is needed, also for transactions that created or dropped tables and
            // indexes (see completionNeedsWriteLock): DBManager publishes this tablespace only once
            // it has started, so no statement, scan or checkpoint can run concurrently.
            for (long tx : pending_transactions) {
                Transaction transaction = transactions.get(tx);
                if (transaction == null || !transaction.claimCompletion()) {
                    LOGGER.log(Level.INFO, "startAsLeader {0} tablespace {1}, transaction {2} is already being completed",
                            new Object[]{nodeId, tableSpaceName, tx});
                    continue;
                }
                forceTransactionRollback(tx);
            }
        }
        leader = true;
    }

    /**
     * Writes and applies the ROLLBACK of a transaction. The caller must own the completion of the
     * transaction (see {@link Transaction#claimCompletion()}).
     */
    private void forceTransactionRollback(long tx) throws LogNotAvailableException, DataStorageManagerException, DDLException {
        LOGGER.log(Level.FINER, "rolling back transaction {0}", tx);
        // let followers see the rollback on the log
        completeTransactionSync(tx, LogEntryFactory.rollbackTransaction(tx));
    }

    /**
     * Writes the COMMIT or the ROLLBACK of a transaction whose completion the caller owns (see
     * {@link #validateTransactionBeforeTxCommand}) and applies it on the calling thread, waiting for
     * the log write here instead of continuing on callbacksExecutor: a caller holding the tablespace
     * lock must never wait for a thread of that pool. If the log reports the write as failed the
     * transaction is rolled back in memory and the failure is rethrown, see
     * {@link #applyTransactionCompletion}.
     * <p>
     * An interrupt while waiting cannot cancel the write, which may still reach the log: its outcome
     * is unknown, exactly as for a write reported as failed, and it is handled the same way, with the
     * transaction rolled back in memory and, since the log itself has not failed, the tablespace
     * marked as failed so that it is restarted from the log (see
     * {@link #failIfLogStillWritable}). The interrupt status is restored afterwards, for the caller.
     */
    private void completeTransactionSync(long txId, LogEntry entry) throws LogNotAvailableException, DataStorageManagerException, DDLException {
        CommitLogResult pos = logTransactionCompletion(txId, entry);
        LogNotAvailableException logError = null;
        try {
            pos.getLogSequenceNumber();
        } catch (LogNotAvailableException err) {
            logError = err;
        }
        RuntimeException error;
        try {
            error = applyTransactionCompletion(txId, pos, entry, logError);
        } finally {
            // restored only now, so that the in-memory rollback, and logging the failure, do not
            // disturb it
            restoreInterruptStatus(logError);
        }
        if (error != null) {
            throw error;
        }
    }

    /**
     * The error to report for a COMMIT or a ROLLBACK whose write the log reported as failed, computed
     * before the transaction is rolled back in memory. The outcome of a COMMIT is unknown: it may be
     * in the log, and a replay would then apply it, so the tablespace is marked as failed here, see
     * {@link #failAfterAppend}. A ROLLBACK has taken effect anyway: a transaction that never
     * completes in the log is rolled back when a leader starts.
     */
    private RuntimeException completionLogError(long txId, LogEntry entry, Throwable logError) {
        if (isCommit(entry)) {
            return failAfterAppend(() -> "the write of the COMMIT of transaction " + txId + " to the log failed", logError);
        }
        return logError instanceof RuntimeException ? (RuntimeException) logError : new CompletionException(logError);
    }

    /**
     * Sets again the interrupt status of the current thread if the given failure of a wait for the
     * log comes from an interrupt: {@link CommitLogResult#getLogSequenceNumber()} reports it as a
     * LogNotAvailableException, and the status was cleared when the InterruptedException was thrown.
     */
    private static void restoreInterruptStatus(LogNotAvailableException logError) {
        if (logError != null && logError.getCause() instanceof InterruptedException) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Writes the COMMIT or the ROLLBACK of a transaction whose completion the caller owns and applies
     * it on callbacksExecutor once the log write completes, see {@link #applyTransactionCompletion}.
     * The returned future fails with the error of the log if the write failed.
     */
    private CompletableFuture<StatementExecutionResult> completeTransactionAsync(long txId, LogEntry entry, TransactionResult.OutcomeType outcome)
            throws LogNotAvailableException {
        CommitLogResult pos = logTransactionCompletion(txId, entry);
        try {
            AtomicBoolean completed = new AtomicBoolean();
            CompletableFuture<StatementExecutionResult> result = pos.logSequenceNumber.handleAsync((lsn, error) -> {
                completed.set(true);
                RuntimeException logError = applyTransactionCompletion(txId, pos, entry, error);
                if (logError != null) {
                    throw logError;
                }
                return new TransactionResult(txId, outcome);
            }, callbacksExecutor);
            return result.handle((r, error) -> {
                if (error != null && !completed.get()) {
                    // the executor refused to run the completion
                    throw failAfterAppend(describeNotCompleted(txId, entry), error);
                }
                if (error != null) {
                    throw error instanceof CompletionException ? (CompletionException) error : new CompletionException(error);
                }
                return r;
            });
        } catch (Throwable err) {
            // the RejectedExecutionException of an executor refusing the completion when the write is
            // already complete; on JDK 8, any Error thrown by the executor, as "unable to create new
            // native thread"; or a failed allocation
            return Futures.exception(failureAfterAppend(describeNotCompleted(txId, entry), err));
        }
    }

    /**
     * Describes a COMMIT or a ROLLBACK whose completion never ran: the transaction is still
     * registered, with its locks and the completion claim, while the entry may be in the log.
     */
    private static Supplier<String> describeNotCompleted(long txId, LogEntry entry) {
        return () -> "cannot complete transaction " + txId + " after writing its " + describe(entry) + " to the log";
    }

    /**
     * Completes in memory a COMMIT or a ROLLBACK whose log write has ended: the entry is applied if it
     * was written; if the log reported the write as failed the transaction is rolled back in memory
     * instead (see {@link #applyRollbackAfterLogFailure}), since it must not survive a completion
     * that may or may not be in the log.
     * <p>
     * For a failed COMMIT the tablespace is marked as failed before the rollback releases the locks
     * of the transaction (see {@link #completionLogError}): the COMMIT may be in the log, and no other
     * statement may reach the log after validating against the rolled back memory, see
     * {@link #failAfterAppend}.
     * </p>
     *
     * @param logError the failure reported by the log, or null if the entry was written
     * @return the error to report for a failed write, or null if the entry was written
     */
    private RuntimeException applyTransactionCompletion(long txId, CommitLogResult pos, LogEntry entry, Throwable logError) {
        if (logError == null) {
            apply(pos, entry, false);
            return null;
        }
        RuntimeException error;
        try {
            error = completionLogError(txId, entry, logError);
        } catch (Throwable fatal) {
            // a fatal error, rethrown by failAfterAppend once the tablespace has been marked as failed
            // and the node stopped: the transaction must still be rolled back, releasing its locks
            try {
                applyRollbackAfterLogFailure(txId);
            } catch (Throwable rollbackError) {
                fatal.addSuppressed(rollbackError);
            }
            throw fatal;
        }
        applyRollbackAfterLogFailure(txId);
        return error;
    }

    /**
     * Rolls back in memory a transaction whose ROLLBACK, or COMMIT, was issued to the log but reported
     * as failed. The transaction must not survive: it would keep its locks, and the completion claim
     * would refuse any further COMMIT or ROLLBACK.
     * <p>
     * We cannot know whether the entry reached the log, so after this rollback the memory of this
     * node may differ from what a replay of the log rebuilds: the log may still hold the transaction
     * pending (rolled back only when a leader starts, see startAsLeader), or even committed. This is
     * harmless only if nothing else is written to the log by this instance of the tablespace, which
     * validates new statements against its memory (for instance TRUNCATE TABLE and DROP TABLE check
     * the pending transactions): the invariant this relies on is that a write reported as failed
     * fails the log for good, so that the log refuses every later entry and the tablespace, seen as
     * failed by the activator, is restarted and rebuilds its memory from the log. See
     * {@link #failIfLogStillWritable(long)} for the logs that do not keep it.
     */
    private void applyRollbackAfterLogFailure(long txId) {
        LogEntry rollback = LogEntryFactory.rollbackTransaction(txId);
        apply(NOT_IN_THE_LOG, rollback, false);
        failIfLogStillWritable(txId);
    }

    /**
     * Enforces the invariant described in {@link #applyRollbackAfterLogFailure(long)} when the log
     * does not: the BookKeeper log fails itself on every failed append and the file log on every
     * failed write or fsync, but other logs may report a failed write without failing, and a write
     * can also be reported as failed without the log failing when the wait for it is interrupted.
     * <p>
     * The log offers no way to be failed from outside, so the tablespace is marked as failed and the
     * activator is woken up: it stops the tablespace and starts it again, recovering from the last
     * checkpoint and the log, which is the only source of truth. Statements may still be accepted
     * until the tablespace is stopped (the stop waits for those holding the tablespace lock); that
     * window is the cost of not failing the log itself. Leaving the tablespace running instead would
     * keep this node validating statements against a state that the log, and the followers, do not
     * share.
     */
    private void failIfLogStillWritable(long txId) {
        if (closed || isFailed() || log.isClosed() || log.isFailed()) {
            return;
        }
        setFailed("the completion of transaction " + txId + " failed in the log but the log has not failed;"
                + " the transaction has been rolled back in memory, the tablespace must be restarted from the log", null);
    }

    /**
     * Writes the COMMIT or the ROLLBACK of a transaction whose completion the caller owns. If the log
     * refuses the entry before writing it the claim is given back, so that the completion can be
     * attempted again; once the write has been issued the claim is kept, because the entry may be in
     * the log even if the write is later reported as failed.
     */
    private CommitLogResult logTransactionCompletion(long txId, LogEntry entry) throws LogNotAvailableException {
        try {
            return appendToLog(entry, true);
        } catch (RuntimeException err) {
            Transaction transaction = transactions.get(txId);
            if (transaction != null) {
                transaction.releaseCompletionClaim();
            }
            throw err;
        }
    }

    private final ConcurrentHashMap<Long, Transaction> transactions = new ConcurrentHashMap<>();

    public StatementExecutionResult executeStatement(Statement statement, StatementEvaluationContext context, TransactionContext transactionContext) throws StatementExecutionException {
        CompletableFuture<StatementExecutionResult> res = executeStatementAsync(statement, context, transactionContext);
        try {
            return res.get();
        } catch (InterruptedException err) {
            Thread.currentThread().interrupt();
            throw new StatementExecutionException(err);
        } catch (ExecutionException err) {
            Throwable cause = err.getCause();
            if (cause instanceof StatementExecutionException) {
                throw (StatementExecutionException) cause;
            } else {
                throw new StatementExecutionException(cause);
            }
        } catch (Throwable t) {
            throw new StatementExecutionException(t);
        }
    }

    public CompletableFuture<StatementExecutionResult> executeStatementAsync(
            Statement statement, StatementEvaluationContext context,
            TransactionContext transactionContext
    ) throws StatementExecutionException {

        if (dbmanager.isFatal()) {
            // reached directly too, by herddb-collections for instance, not only through DBManager
            return Futures.exception(dbmanager.fatalStateError());
        }

        if (isFailed() && !isAcceptedWhenFailed(statement, transactionContext)) {
            if (isFailedForGood()) {
                // not a retriable error: this tablespace will never accept a write again
                return Futures.exception(new StatementExecutionException("tablespace " + tableSpaceName
                        + " has failed and its log cannot be replayed: it accepts no more writes"));
            }
            return Futures.exception(new TableSpaceFailedException("tablespace " + tableSpaceName + " on " + nodeId
                    + " has failed and is being restarted from its log: nothing has been done, retry later"));
        }

        if (transactionContext.transactionId == TransactionContext.AUTOTRANSACTION_ID
                && statement.supportsTransactionAutoCreate() // Do not autostart transaction on alter table statements
        ) {
            if (statement instanceof CreateTableStatement
                    || statement instanceof CreateIndexStatement
                    || statement instanceof DropTableStatement
                    || statement instanceof DropIndexStatement) {
                return executeDDLInImplicitTransaction(statement, context);
            }
            AtomicLong capturedTx = new AtomicLong();
            boolean wasHoldingTableSpaceLock = context.getTableSpaceLock() != 0;
            CompletableFuture<StatementExecutionResult> newTransaction = beginTransactionAsync(context, false);
            CompletableFuture<StatementExecutionResult> statementResult = newTransaction
                    .thenCompose((StatementExecutionResult begineTransactionResult) -> {
                        TransactionContext newtransactionContext = new TransactionContext(begineTransactionResult.transactionId);
                        capturedTx.set(newtransactionContext.transactionId);
                        return executeStatementAsyncInternal(statement, context, newtransactionContext);
                    });
            // the implicit transaction is rolled back here, exactly once, while the tablespace lock
            // taken by the BEGIN is still held, and the caller sees the outcome only after the rollback.
            // The rollback is chained, not waited for: it completes on callbacksExecutor, and this
            // callback may itself run on a thread of that pool.
            CompletableFuture<StatementExecutionResult> finalResult = new CompletableFuture<>();
            statementResult.whenComplete((result, error) -> {
                long txId = capturedTx.get();
                if (error == null || txId <= 0) {
                    releaseImplicitTransactionLock(context, wasHoldingTableSpaceLock);
                    if (error == null) {
                        finalResult.complete(result);
                    } else {
                        finalResult.completeExceptionally(error);
                    }
                    return;
                }
                LOGGER.log(Level.FINE, tableSpaceName + " force rollback of implicit transaction " + txId, error);
                CompletableFuture<StatementExecutionResult> rollback;
                try {
                    rollback = rollbackTransaction(new RollbackTransactionStatement(tableSpaceName, txId), context);
                } catch (Throwable t) {
                    rollback = Futures.exception(t);
                }
                rollback.whenComplete((rollbackResult, rollbackError) -> {
                    if (rollbackError != null) {
                        Throwable cause = rollbackError instanceof CompletionException && rollbackError.getCause() != null
                                ? rollbackError.getCause() : rollbackError;
                        LOGGER.log(Level.SEVERE, tableSpaceName + " Cannot rollback implicit tx " + txId, cause);
                        error.addSuppressed(cause);
                    }
                    releaseImplicitTransactionLock(context, wasHoldingTableSpaceLock);
                    finalResult.completeExceptionally(error);
                });
            });
            return finalResult;
        } else {
            return executeStatementAsyncInternal(statement, context, transactionContext);
        }
    }

    private void releaseImplicitTransactionLock(StatementEvaluationContext context, boolean wasHoldingTableSpaceLock) {
        if (!wasHoldingTableSpaceLock) {
            releaseReadLock(context.getTableSpaceLock(), "begin implicit transaction");
            context.setTableSpaceLock(0);
        }
    }

    /**
     * Runs a DDL statement that starts an implicit transaction: BEGIN, the statement and, if it fails,
     * the ROLLBACK of the transaction, all on the calling thread and under the tablespace write lock.
     * <p>
     * DDL statements validate what they do against the state of the tablespace (for instance the
     * pending transactions) and rely on the write lock to keep it stable until their entries are
     * applied, so the lock taken for the implicit transaction must already be the write lock. Nothing
     * here waits for a task on callbacksExecutor: holding the write lock, that would deadlock as soon
     * as the threads of the pool are all blocked waiting for the tablespace lock (for instance running
     * the next statement of a batch). The log writes are awaited on the calling thread, as the DDL
     * statements already do for their own entries.
     */
    private CompletableFuture<StatementExecutionResult> executeDDLInImplicitTransaction(Statement statement, StatementEvaluationContext context) {
        boolean lockAcquired = false;
        if (context.getTableSpaceLock() == 0) {
            context.setTableSpaceLock(acquireWriteLock(statement));
            lockAcquired = true;
        }
        long txId = 0;
        try {
            txId = beginTransactionSync();
            // the DDL statements complete synchronously
            return CompletableFuture.completedFuture(Futures.result(
                    executeStatementAsyncInternal(statement, context, new TransactionContext(txId))));
        } catch (Throwable error) {
            stopNodeIfFatal(error);
            if (txId > 0) {
                LOGGER.log(Level.FINE, tableSpaceName + " force rollback of implicit transaction " + txId, error);
                try {
                    rollbackTransactionSync(txId, context);
                } catch (Throwable t) {
                    stopNodeIfFatal(t);
                    LOGGER.log(Level.SEVERE, tableSpaceName + " Cannot rollback implicit tx " + txId, t);
                    error.addSuppressed(t);
                }
            }
            return Futures.exception(error);
        } finally {
            if (lockAcquired) {
                releaseWriteLock(context.getTableSpaceLock(), statement);
                context.setTableSpaceLock(0);
            }
        }
    }

    private CompletableFuture<StatementExecutionResult> executeStatementAsyncInternal(
            Statement statement, StatementEvaluationContext context,
            TransactionContext transactionContext
    ) throws StatementExecutionException {
        Transaction transaction = transactions.get(transactionContext.transactionId);
        if (transaction != null
                && !transaction.tableSpace.equals(tableSpaceName)) {
            return Futures.exception(
                    new StatementExecutionException("transaction " + transaction.transactionId + " is for tablespace " + transaction.tableSpace + ", not for " + tableSpaceName));
        }
        if (transactionContext.transactionId > 0
                && transaction == null) {
            return Futures.exception(
                    new StatementExecutionException("transaction " + transactionContext.transactionId + " not found on tablespace " + tableSpaceName));
        }
        boolean isTransactionCommand = statement instanceof CommitTransactionStatement
                || statement instanceof RollbackTransactionStatement
                || statement instanceof AlterTableStatement; // AlterTable implictly commits the transaction
        if (transaction != null) {
            transaction.touch();
            if (!isTransactionCommand) {
                transaction.increaseRefcount();
                // checked after increasing the refcount, see Transaction.claimCompletion
                String refusal = refusalOfNewActivity(transaction);
                if (refusal != null) {
                    transaction.decreaseRefCount();
                    return Futures.exception(new StatementExecutionException(refusal));
                }
            }
        }
        CompletableFuture<StatementExecutionResult> res;
        try {
            if (statement instanceof TableAwareStatement) {
                res = executeTableAwareStatement(statement, transaction, context);
            } else if (statement instanceof SQLPlannedOperationStatement) {
                res = executePlannedOperationStatement(statement, transactionContext, context);
            } else if (statement instanceof BeginTransactionStatement) {
                if (transaction != null) {
                    res = Futures.exception(new StatementExecutionException("transaction already started"));
                } else {
                    res = beginTransactionAsync(context, true);
                }
            } else if (statement instanceof CommitTransactionStatement) {
                res = commitTransaction((CommitTransactionStatement) statement, context);
            } else if (statement instanceof RollbackTransactionStatement) {
                res = rollbackTransaction((RollbackTransactionStatement) statement, context);
            } else if (statement instanceof CreateTableStatement) {
                res = CompletableFuture.completedFuture(createTable((CreateTableStatement) statement, transaction, context));
            } else if (statement instanceof CreateIndexStatement) {
                res = CompletableFuture.completedFuture(createIndex((CreateIndexStatement) statement, transaction, context));
            } else if (statement instanceof DropTableStatement) {
                res = CompletableFuture.completedFuture(dropTable((DropTableStatement) statement, transaction, context));
            } else if (statement instanceof DropIndexStatement) {
                res = CompletableFuture.completedFuture(dropIndex((DropIndexStatement) statement, transaction, context));
            } else if (statement instanceof AlterTableStatement) {
                res = CompletableFuture.completedFuture(alterTable((AlterTableStatement) statement, transactionContext, context));
            } else {
                res = Futures.exception(new StatementExecutionException("unsupported statement " + statement)
                        .fillInStackTrace());
            }
        } catch (Throwable error) {
            // not only StatementExecutionException, a fatal error too: the refcount taken above is
            // given back, and an implicit transaction rolled back, only when the returned future
            // completes
            stopNodeIfFatal(error);
            res = Futures.exception(error);
        }
        if (transaction != null && !isTransactionCommand) {
            res = res.whenComplete((a, b) -> {
                transaction.decreaseRefCount();
            });
        }
        return res;
    }

    private CompletableFuture<StatementExecutionResult> executePlannedOperationStatement(
            Statement statement,
            TransactionContext transactionContext, StatementEvaluationContext context
    ) {
        long lockStamp = context.getTableSpaceLock();
        boolean lockAcquired = false;
        if (lockStamp == 0) {
            lockStamp = acquireReadLock(statement);
            context.setTableSpaceLock(lockStamp);
            lockAcquired = true;
        }

        SQLPlannedOperationStatement planned = (SQLPlannedOperationStatement) statement;
        CompletableFuture<StatementExecutionResult> res;
        try {
            res = planned.getRootOp().executeAsync(this, transactionContext, context, false, false);
        } catch (Throwable err) {
            // ensure we are able to release locks correctly
            stopNodeIfFatal(err);
            LOGGER.log(Level.SEVERE, "Internal error", err);
            res = Futures.exception(err);
        }
//        res.whenComplete((ee, err) -> {
//            LOGGER.log(Level.SEVERE, "COMPLETED " + statement + ": " + ee, err);
//        });
        if (lockAcquired) {
            res = releaseReadLock(res, lockStamp, statement)
                    .thenApply(s -> {
                        context.setTableSpaceLock(0);
                        return s;
                    });
        }
        return res;
    }

    private CompletableFuture<StatementExecutionResult> executeTableAwareStatement(Statement statement, Transaction transaction, StatementEvaluationContext context) throws StatementExecutionException {
        long lockStamp = context.getTableSpaceLock();
        boolean lockAcquired = false;
        // TRUNCATE TABLE refuses to run while a transaction holds changes on the table, and that check
        // must happen before the entry is written to the log. Every statement that can add changes to a
        // transaction (DML, BEGIN, COMMIT, ROLLBACK) runs under the tablespace read lock, so the
        // exclusive lock keeps the set of pending transactions stable from the check to the apply.
        boolean exclusive = statement instanceof TruncateTableStatement;
        if (lockStamp == 0) {
            lockStamp = exclusive ? acquireWriteLock(statement) : acquireReadLock(statement);
            context.setTableSpaceLock(lockStamp);
            lockAcquired = true;
        }
        CompletableFuture<StatementExecutionResult> res;
        // from here on every exception must end up in the returned future, which releases the
        // tablespace lock when it completes: an exception thrown from here would leave the lock held
        try {
            SystemInstrumentation.instrumentationPoint("tableAwareStatementLocked");
            TableAwareStatement st = (TableAwareStatement) statement;
            String table = st.getTable();
            AbstractTableManager manager = tables.get(table);
            if (manager == null) {
                res = Futures.exception(new TableDoesNotExistException("no table " + table + " in tablespace " + tableSpaceName));
            } else if (manager.getCreatedInTransaction() > 0
                    && (transaction == null || transaction.transactionId != manager.getCreatedInTransaction())) {
                res = Futures.exception(new TableDoesNotExistException("no table " + table + " in tablespace " + tableSpaceName + ". created temporary in transaction " + manager.getCreatedInTransaction()));
            } else {
                // stable until the statement completes: DROP TABLE runs under the tablespace write lock
                checkTableNotDroppedByOtherTransaction(table, transaction);
                res = manager.executeStatementAsync(statement, transaction, context);
            }
        } catch (Throwable err) {
            // a fatal error too, which stops the node
            stopNodeIfFatal(err);
            res = Futures.exception(err);
        }
        if (lockAcquired) {
            if (exclusive) {
                final long writeLockStamp = lockStamp;
                res = res.whenComplete((s, err) -> {
                    releaseWriteLock(writeLockStamp, statement);
                    context.setTableSpaceLock(0);
                });
            } else {
                res = releaseReadLock(res, lockStamp, statement)
                        .whenComplete((s, err) -> {
                            context.setTableSpaceLock(0);
                        });
            }
        }
        return res;

    }

    private long acquireReadLock(Object statement) {
        if (LOGGER.isLoggable(Level.FINEST)) {
            LOGGER.log(Level.FINEST, "{0} rlock {1}", new Object[]{tableSpaceName, statement});
        }
        long lockStamp = generalLock.readLock();
//        LOGGER.log(Level.SEVERE, "ACQUIRED READLOCK for " + statement + ", " + generalLock);
        return lockStamp;
    }

    private long acquireWriteLock(Object statement) {
        if (LOGGER.isLoggable(Level.FINEST)) {
            LOGGER.log(Level.FINEST, "{0} wlock {1}", new Object[]{tableSpaceName, statement});
        }
//        LOGGER.log(Level.SEVERE, "ACQUIRINGTS WRITELOCK for " + statement + ", " + generalLock);

        long lockStamp = generalLock.writeLock();
//        LOGGER.log(Level.SEVERE, "ACQUIRED WRITELOCK for " + statement + " -> " + lockStamp + ", " + generalLock);
        return lockStamp;
    }

    private StatementExecutionResult alterTable(AlterTableStatement statement, TransactionContext transactionContext, StatementEvaluationContext context) throws StatementExecutionException {
        boolean lockAcquired = false;
        if (context.getTableSpaceLock() == 0) {
            long lockStamp = acquireWriteLock(statement);
            context.setTableSpaceLock(lockStamp);
            lockAcquired = true;
        }
        try {
            if (transactionContext.transactionId > 0) {
                Transaction transaction = transactions.get(transactionContext.transactionId);
                if (transactionContext.transactionId > 0 && transaction == null) {
                    throw new StatementExecutionException("transaction " + transactionContext.transactionId + " does not exist on tablespace " + tableSpaceName);
                }
                if (transaction != null && !transaction.tableSpace.equals(tableSpaceName)) {
                    throw new StatementExecutionException("transaction " + transaction.transactionId + " is for tablespace " + transaction.tableSpace + ", not for " + tableSpaceName);
                }
                LOGGER.log(Level.INFO, "Implicitly committing transaction " + transactionContext.transactionId + " due to an ALTER TABLE statement in tablespace " + tableSpaceName);
                // committed on this thread: the write lock is held, so waiting for a COMMIT applied on
                // callbacksExecutor would deadlock as soon as the threads of that pool are all blocked
                // waiting for the tablespace lock
                try {
                    commitTransactionSync(transactionContext.transactionId, context);
                } catch (LogNotAvailableException | DataStorageManagerException err) {
                    throw new StatementExecutionException(err);
                }
                transactionContext = TransactionContext.NO_TRANSACTION;
            }
            AbstractTableManager tableManager = tables.get(statement.getTable());
            if (tableManager == null) {
                throw new TableDoesNotExistException("no table " + statement.getTable() + " in tablespace " + tableSpaceName + ","
                        + " only " + tables.keySet());
            }

            Table oldTable = tableManager.getTable();
            Table[] childrenTables = collectChildrenTables(oldTable);
            if (childrenTables != null) {
                for (Table child : childrenTables) {
                    for (String col : statement.getDropColumns()) {
                        for (ForeignKeyDef fk : child.foreignKeys) {
                            if (fk.parentTableId.equals(oldTable.uuid)) {
                                if (Stream
                                        .of(fk.parentTableColumns)
                                        .anyMatch(c -> c.equalsIgnoreCase(col))) {
                                    throw new StatementExecutionException(
                                            "Cannot drop column " + oldTable.name + "." + col + " because of foreign key constraint " + fk.name + " on table " + child.name);
                                }
                            }
                        }
                    }
                }
            }


            Table newTable;
            try {
                newTable = tableManager.getTable().applyAlterTable(statement);
            } catch (IllegalArgumentException error) {
                throw new StatementExecutionException(error);
            }
            checkNewForeignKeysCanBeAdded(oldTable, newTable);
            validateAlterTable(newTable, context);
            if (!oldTable.name.equalsIgnoreCase(newTable.name)) {
                // Checked before the entry reaches the log. A pending transaction keeps its changes on
                // the table by name: after a rename its COMMIT would look for them under the new name,
                // so its changes would be lost (its row locks are kept by the lock manager of the
                // table, which the rename does not replace). The transaction of this statement, if any,
                // has already been committed above, and the tablespace write lock keeps any other
                // transaction from starting to work on the table before the rename is applied.
                Transaction pending = findOtherTransactionOnTable(oldTable.name, null);
                if (pending != null) {
                    throw new StatementExecutionException("cannot rename table " + oldTable.tablespace + "." + oldTable.name
                            + ": transaction " + pending.transactionId + " is pending on it");
                }
            }
            LogEntry entry = LogEntryFactory.alterTable(newTable, null);
            try {
                CommitLogResult pos = appendToLog(entry, entry.transactionId <= 0);
                apply(pos, entry, false);
            } catch (StatementExecutionException err) {
                // in particular a refusal of the log, or a failure after the write (see failAfterAppend)
                throw err;
            } catch (Exception err) {
                throw new StatementExecutionException(err);
            }
            // Here transactionId is always 0, because transaction is implicitly committed
            return new DDLStatementExecutionResult(transactionContext.transactionId);
        } finally {
            if (lockAcquired) {
                releaseWriteLock(context.getTableSpaceLock(), statement);
                context.setTableSpaceLock(0);
            }
        }

    }

    /**
     * Checks the parent tables of the foreign keys that an ALTER TABLE adds, see
     * {@link #checkTableCanBeReferenced(String, Transaction)}. ALTER TABLE never runs in a transaction.
     */
    private void checkNewForeignKeysCanBeAdded(Table oldTable, Table newTable) throws StatementExecutionException {
        if (newTable.foreignKeys == null) {
            return;
        }
        for (ForeignKeyDef fk : newTable.foreignKeys) {
            boolean existing = oldTable.foreignKeys != null
                    && Stream.of(oldTable.foreignKeys).anyMatch(old -> old.name.equalsIgnoreCase(fk.name));
            if (existing) {
                continue;
            }
            AbstractTableManager parentTableManager = null;
            for (AbstractTableManager ab : tables.values()) {
                if (ab.getTable().uuid.equals(fk.parentTableId)) {
                    parentTableManager = ab;
                    break;
                }
            }
            if (parentTableManager == null) {
                throw new StatementExecutionException("Table " + fk.parentTableId + " does not exist in tablespace " + tableSpaceName);
            }
            checkTableCanBeReferenced(parentTableManager.getTable().name, null);
        }
    }

    private StatementExecutionResult createTable(CreateTableStatement statement, Transaction transaction, StatementEvaluationContext context) throws StatementExecutionException {
        boolean lockAcquired = false;
        if (context.getTableSpaceLock() == 0) {
            long lockStamp = acquireWriteLock(statement);
            context.setTableSpaceLock(lockStamp);
            lockAcquired = true;
        }
        try {
            if (tables.containsKey(statement.getTableDefinition().name)) {
                if (statement.isIfExistsClause()) {
                    return new DDLStatementExecutionResult(
                            transaction != null ? transaction.transactionId : 0);
                }
                throw new TableAlreadyExistsException(statement.getTableDefinition().name);
            }
            for (Index additionalIndex : statement.getAdditionalIndexes()) {
                AbstractIndexManager exists = indexes.get(additionalIndex.name);
                if (exists != null) {
                    LOGGER.log(Level.INFO, "Error while creating index " + additionalIndex.name + ", there is already an index " + exists.getIndex().name + " on table " + exists.getIndex().table);
                    throw new IndexAlreadyExistsException(additionalIndex.name);
                }
            }
            Table table = statement.getTableDefinition();
            // validate foreign keys
            if (table.foreignKeys != null) {
                for (ForeignKeyDef def: table.foreignKeys) {
                    AbstractTableManager parentTableManager = null;
                    for (AbstractTableManager ab : tables.values()) {
                        if (ab.getTable().uuid.equals(def.parentTableId)) {
                            parentTableManager = ab;
                            break;
                        }
                    }
                    if (parentTableManager == null) {
                        throw new StatementExecutionException("Table " + def.parentTableId + " does not exist in tablespace " + tableSpaceName);
                    }
                    checkTableCanBeReferenced(parentTableManager.getTable().name, transaction);
                    Table parentTable = parentTableManager.getTable();
                    int i = 0;
                    for (String col : def.columns) {
                        Column column = table.getColumn(col);
                        Column parentColumn = parentTable.getColumn(def.parentTableColumns[i]);
                        if (column == null) {
                            throw new StatementExecutionException("Cannot find column " + col);
                        }
                        if (parentColumn == null) {
                            throw new StatementExecutionException("Cannot find column " + def.parentTableColumns[i]);
                        }
                        if (!ColumnTypes.sameRawDataType(column.type, parentColumn.type)) {
                            throw new StatementExecutionException("Column " + table.name + "." + column.name + " is not the same tyepe of column " + parentTable.name + "." + parentColumn.name);
                        }
                        i++;
                    }
                }
            }
            LogEntry entry = LogEntryFactory.createTable(statement.getTableDefinition(), transaction);
            CommitLogResult pos = appendToLog(entry, entry.transactionId <= 0);
            // from here on the table is in the log: any failure, a refusal of the log for an index
            // included, leaves the statement half done, see failAfterAppend
            try {
                apply(pos, entry, false);

                for (Index additionalIndex : statement.getAdditionalIndexes()) {
                    LogEntry index_entry = LogEntryFactory.createIndex(additionalIndex, transaction);
                    CommitLogResult index_pos = appendToLog(index_entry, index_entry.transactionId <= 0);
                    apply(index_pos, index_entry, false);
                }
            } catch (Throwable error) {
                throw failAfterAppend(() -> "CREATE TABLE " + table.name + " failed after its first entry was written to the log", error);
            }

            return new DDLStatementExecutionResult(entry.transactionId);
        } catch (DataStorageManagerException | LogNotAvailableException err) {
            throw new StatementExecutionException(err);
        } finally {
            if (lockAcquired) {
                releaseWriteLock(context.getTableSpaceLock(), statement);
                context.setTableSpaceLock(0);
            }
        }
    }

    private StatementExecutionResult createIndex(CreateIndexStatement statement, Transaction transaction, StatementEvaluationContext context) throws StatementExecutionException {
        boolean lockAcquired = false;
        if (context.getTableSpaceLock() == 0) {
            long lockStamp = acquireWriteLock(statement);
            context.setTableSpaceLock(lockStamp);
            lockAcquired = true;
        }
        try {
            Index index = statement.getIndexDefinition();
            AbstractIndexManager exists = indexes.get(index.name);
            if (exists != null) {
                LOGGER.log(Level.INFO, "Error while creating index " + index.name
                        + ", there is already an index " + exists.getIndex().name + " on table " + exists.getIndex().table);
                throw new IndexAlreadyExistsException(index.name);
            }
            AbstractTableManager tableManager = validateNewIndex(index, transaction);
            AbstractIndexManager newIndex = buildNewIndex(index, tableManager, transaction);
            try {
                LogEntry entry = LogEntryFactory.createIndex(index, transaction);
                CommitLogResult pos;
                try {
                    pos = appendToLog(entry, entry.transactionId <= 0);
                } catch (LogNotAvailableException ex) {
                    throw new StatementExecutionException(ex);
                }

                apply(pos, entry, false, newIndex);

                return new DDLStatementExecutionResult(entry.transactionId);
            } finally {
                // not installed by the apply: the log refused the entry, or the apply failed before
                // reaching the index (for instance waiting for the log write)
                if (indexes.get(index.name) != newIndex) {
                    disposeUnregisteredIndexManager(newIndex);
                }
            }
        } catch (DataStorageManagerException err) {
            throw new StatementExecutionException(err);
        } finally {
            if (lockAcquired) {
                releaseWriteLock(context.getTableSpaceLock(), statement);
                context.setTableSpaceLock(0);
            }
        }
    }

    /**
     * Checks that an index can be created, before its entry is written to the log: the apply of a
     * CREATE INDEX entry cannot fail without making the log impossible to replay. The caller holds
     * the tablespace write lock, so the table cannot disappear before the entry is applied.
     *
     * @return the manager of the table of the index
     */
    private AbstractTableManager validateNewIndex(Index index, Transaction transaction) throws StatementExecutionException {
        AbstractTableManager tableManager = checkTableCanBeReferenced(index.table, transaction);
        Table table = tableManager.getTable();
        for (String columnName : index.columnNames) {
            if (table.getColumn(columnName) == null) {
                throw new StatementExecutionException("no such column " + columnName + " on table " + index.table
                        + " in tablespace " + tableSpaceName);
            }
        }
        if (index.unique) {
            checkNoPendingValuesForUniqueIndex(index, tableManager, transaction);
        }
        return tableManager;
    }

    /**
     * Builds the index of a CREATE INDEX statement before its entry is written to the log, so that
     * the leader scans the table once and the apply of the entry has nothing left that can fail: it
     * only registers the index built here (see {@link #apply(CommitLogResult, LogEntry, boolean,
     * AbstractIndexManager)}). Followers, the recovery and the restore keep building the index while
     * applying the entry ({@link #bootIndex}), from the same records: the caller holds the tablespace
     * write lock, so the committed records cannot change before the entry is applied, and the build
     * reads only committed records, exactly as the apply does.
     * <p>
     * A UNIQUE index cannot be built over duplicate values, and the refusal must come before the entry
     * is written to the log, since the replay of an entry rebuilds the index without checking
     * uniqueness. The build therefore stops adding values at the
     * first value already mapped to another record ({@link AbstractIndexManager#build(boolean)}),
     * comparing the values exactly as the index stores them, and the statement is refused. A record
     * deleted by the transaction creating the index still counts, because it is still in the table:
     * the delete is only pending, it is applied by the COMMIT, and if the transaction rolls back
     * the record stays. {@link #checkNoPendingValuesForUniqueIndex} has ruled out the pending changes
     * of other transactions, and inserted or updated records of the creating transaction except on a
     * table created by that same transaction: those records, which the COMMIT adds to the index
     * without checking them, are checked here too.
     * <p>
     * On any failure the index is disposed of, data written to the data storage included (a paged
     * index can write pages while it is built), and nothing has reached the log. A crash after the
     * build and before the log write leaves at most index files that no metadata refers to, and that
     * the boot therefore never reads.
     */
    private AbstractIndexManager buildNewIndex(Index index, AbstractTableManager tableManager, Transaction transaction)
            throws StatementExecutionException {
        Table table = tableManager.getTable();
        AbstractIndexManager indexManager = newIndexManager(index, tableManager, transaction != null ? transaction.transactionId : 0);
        boolean built = false;
        try {
            Record duplicate = indexManager.build(index.unique);
            if (duplicate == null && index.unique && transaction != null) {
                duplicate = findDuplicateAmongPendingRecords(indexManager, table, transaction);
            }
            if (duplicate != null) {
                DataAccessor record = duplicate.getDataAccessor(table);
                StringBuilder value = new StringBuilder();
                for (String column : index.columnNames) {
                    if (value.length() > 0) {
                        value.append(", ");
                    }
                    value.append(column).append('=').append(record.get(column));
                }
                throw new UniqueIndexContraintViolationException(index.name, duplicate.key, "cannot create UNIQUE index " + index.name
                        + " on table " + tableSpaceName + "." + table.name + ": more than one record has " + value
                        + " (one of them has primary key " + RecordSerializer.deserializePrimaryKey(duplicate.key, table) + ")");
            }
            built = true;
            return indexManager;
        } catch (DataStorageManagerException | IllegalArgumentException err) {
            throw new StatementExecutionException("cannot create index " + index.name + " on table " + tableSpaceName + "." + table.name
                    + ": " + err.getMessage(), err);
        } finally {
            if (!built) {
                disposeUnregisteredIndexManager(indexManager);
            }
        }
    }

    /**
     * Looks for a value of the pending inserts and updates of the transaction creating a UNIQUE index
     * that clashes with the index built from the committed records, or with another of those pending
     * records. Only a table created by the transaction can hold such records (see
     * {@link #checkNoPendingValuesForUniqueIndex}); they are already held in memory by the
     * transaction, so the set of their values is bounded by them.
     * <p>
     * If there is no clash, the transaction is told which of those records holds each value (see
     * {@link Transaction#registerUniqueIndexValue}): they reach the index only when the transaction
     * commits, and the later statements of the transaction find the records holding a value only
     * there. Should the index not be created in the end, what the transaction remembers is a hint,
     * checked against the index of the same name in force when it is used.
     * </p>
     */
    private Record findDuplicateAmongPendingRecords(AbstractIndexManager indexManager, Table table, Transaction transaction)
            throws DataStorageManagerException {
        List<Record> pending = new ArrayList<>();
        Collection<Record> inserted = transaction.getNewRecordsForTable(table.name);
        if (inserted != null) {
            pending.addAll(inserted);
        }
        Map<Bytes, Record> updated = transaction.changedRecords.get(table.name);
        if (updated != null) {
            pending.addAll(updated.values());
        }
        Map<Bytes, Bytes> holders = new HashMap<>();
        Index index = indexManager.getIndex();
        for (Record record : pending) {
            Bytes indexKey = RecordSerializer.serializeIndexKey(record.getDataAccessor(table), index, index.columnNames);
            if (indexKey == null) {
                continue;
            }
            // a value mapped to this same record is the committed version of an updated record
            if (indexManager.valueAlreadyMapped(indexKey, record.key) || holders.putIfAbsent(indexKey, record.key) != null) {
                return record;
            }
        }
        for (Map.Entry<Bytes, Bytes> holder : holders.entrySet()) {
            transaction.registerUniqueIndexValue(index.name, holder.getKey(), holder.getValue());
        }
        return null;
    }

    /**
     * Disposes of an index manager that was never registered in this tablespace: its in-memory
     * structures and whatever it wrote to the data storage. Called on a failure path, so its own
     * failure is only logged, not to hide the original one.
     */
    private void disposeUnregisteredIndexManager(AbstractIndexManager indexManager) {
        try {
            indexManager.close();
        } catch (RuntimeException err) {
            LOGGER.log(Level.SEVERE, "cannot release index " + indexManager.getIndexName() + " in tablespace " + tableSpaceName, err);
        }
        try {
            indexManager.dropIndexData();
        } catch (RuntimeException err) {
            LOGGER.log(Level.SEVERE, "cannot drop the data of index " + indexManager.getIndexName() + " in tablespace " + tableSpaceName, err);
        }
    }

    /**
     * Refuses a UNIQUE index on a table with pending changes that the index could not check.
     * <p>
     * The index is built from the committed records, while the uniqueness of a value is enforced
     * only by the statements that run after the index exists: they look for the value in the index
     * and take a lock on it. The values written by a transaction pending before the index was created
     * are neither in the index nor locked, so another statement could write the same value, and both
     * would end up in the table once the transaction commits. Therefore no other transaction may be
     * pending on the table, and the transaction creating the index, if any, may not have inserted or
     * updated records of the table: its deletes and its locks are harmless, the index simply keeps
     * the deleted values until the transaction commits. The only exception is a table created by the
     * same transaction, which no other transaction can see. The caller holds the tablespace write
     * lock, so no transaction can start working on the table before the index is applied.
     */
    private void checkNoPendingValuesForUniqueIndex(Index index, AbstractTableManager tableManager, Transaction transaction) throws StatementExecutionException {
        Transaction pending = findOtherTransactionOnTable(index.table, transaction);
        if (pending != null) {
            throw new StatementExecutionException("cannot create UNIQUE index " + index.name + " on table " + tableSpaceName + "." + index.table
                    + ": transaction " + pending.transactionId + " is pending on it");
        }
        if (transaction != null
                && tableManager.getCreatedInTransaction() != transaction.transactionId
                && transaction.hasNewOrChangedRecords(index.table)) {
            throw new StatementExecutionException("cannot create UNIQUE index " + index.name + " on table " + tableSpaceName + "." + index.table
                    + " in transaction " + transaction.transactionId + ", which has inserted or updated records of the table");
        }
    }

    /**
     * Checks that a DDL statement can make a new object depend on a table: an index on it, or a
     * foreign key referencing it. The table must exist and be visible to the transaction of the
     * statement, and no pending transaction may be dropping it: once the drop is committed an index
     * would stay registered under a table that does not exist anymore (the COMMIT disposes only the
     * indexes the dropping transaction knew about), and a foreign key would refer to a missing parent,
     * making every INSERT into the child table fail. The caller holds the tablespace write lock, so
     * nothing checked here can change before the entries of the statement are applied.
     *
     * @return the manager of the table
     */
    private AbstractTableManager checkTableCanBeReferenced(String tableName, Transaction transaction) throws StatementExecutionException {
        AbstractTableManager tableManager = tables.get(tableName);
        if (tableManager == null) {
            throw new TableDoesNotExistException("no table " + tableName + " in tablespace " + tableSpaceName);
        }
        long createdInTransaction = tableManager.getCreatedInTransaction();
        if (createdInTransaction > 0
                && (transaction == null || transaction.transactionId != createdInTransaction)) {
            throw new TableDoesNotExistException("no table " + tableName + " in tablespace " + tableSpaceName
                    + ". created temporary in transaction " + createdInTransaction);
        }
        if (transaction != null && transaction.isTableDropped(tableName)) {
            throw new TableDoesNotExistException("no table " + tableName + " in tablespace " + tableSpaceName
                    + ", it has been dropped in transaction " + transaction.transactionId);
        }
        for (Transaction t : transactions.values()) {
            if (t != transaction && t.isTableDropped(tableName)) {
                throw new StatementExecutionException("table " + tableSpaceName + "." + tableName + " is being dropped by transaction "
                        + t.transactionId);
            }
        }
        return tableManager;
    }

    private StatementExecutionResult dropTable(DropTableStatement statement, Transaction transaction, StatementEvaluationContext context) throws StatementExecutionException {
        boolean lockAcquired = false;
        if (context.getTableSpaceLock() == 0) {
            long lockStamp = acquireWriteLock(statement);
            context.setTableSpaceLock(lockStamp);
            lockAcquired = true;
        }
        try {
            String tableNameUpperCase = statement.getTable().toUpperCase();
            String tableNameNormalized = tables.keySet()
                    .stream()
                    .filter(t -> t.toUpperCase().equals(tableNameUpperCase))
                    .findFirst()
                    .orElse(statement.getTable());
            AbstractTableManager tableManager = tables.get(tableNameNormalized);
            if (tableManager == null) {
                if (statement.isIfExists()) {
                    return new DDLStatementExecutionResult(transaction != null ? transaction.transactionId : 0);
                }
                throw new TableDoesNotExistException("table does not exist " + tableNameNormalized + " on tableSpace " + statement.getTableSpace());
            }
            if (transaction != null && transaction.isTableDropped(tableNameNormalized)) {
                if (statement.isIfExists()) {
                    return new DDLStatementExecutionResult(transaction.transactionId);
                }
                throw new TableDoesNotExistException("table does not exist " + tableNameNormalized + " on tableSpace " + statement.getTableSpace());
            }
            Table table = tableManager.getTable();
            Table[] childrenTables = collectChildrenTables(table);
            if (childrenTables != null) {
                String errorMsg = "Cannot drop table " + table.tablespace + "." + table.name
                        + " because it has children tables: "
                        + Stream.of(childrenTables).map(t -> t.name).collect(Collectors.joining(","));
                throw new StatementExecutionException(errorMsg);
            }
            // Checked before the entries reach the log. A pending transaction keeps its changes on the
            // table by name: when it commits after the table has been dropped, they would be applied
            // to any table created in the meantime with the same name (its row locks are kept by the
            // lock manager of the dropped table, and released through it, see Transaction).
            // The caller holds the tablespace write lock, so no transaction can start working on the
            // table before the drop is applied; once a transactional drop is applied the other
            // transactions are kept away from the table by checkTableNotDroppedByOtherTransaction.
            // The dropping transaction itself may have worked on the table: its changes are applied
            // before the table is disposed, when it commits.
            Transaction pending = findOtherTransactionOnTable(tableNameNormalized, transaction);
            if (pending != null) {
                throw new StatementExecutionException("DROP TABLE cannot be executed on table " + table.tablespace + "." + table.name
                        + ": transaction " + pending.transactionId + " is pending on it");
            }
            // Dropping the table drops its indexes too, so the checks of DROP INDEX apply to each of
            // them. In particular another pending transaction may have dropped one of them: when it
            // commits it disposes the indexes by name, which after this drop would be any index created
            // in the meantime with the same name, on another table.
            Map<String, AbstractIndexManager> indexesOnTable = indexesByTable.get(tableNameNormalized);
            if (indexesOnTable != null) {
                for (String index : indexesOnTable.keySet()) {
                    Transaction pendingOnIndex = findOtherTransactionOnIndex(index, transaction);
                    if (pendingOnIndex != null) {
                        throw new StatementExecutionException("DROP TABLE cannot be executed on table " + table.tablespace + "." + table.name
                                + ": transaction " + pendingOnIndex.transactionId + " is pending on its index " + index);
                    }
                }
            }
            SystemInstrumentation.instrumentationPoint("dropTableValidated", table.tablespace, table.name);
            // one entry for each index, then one for the table: once the first one is in the log any
            // failure, a refusal of the log included, leaves the statement half done, see
            // failAfterAppend
            boolean appended = false;
            try {
                if (indexesOnTable != null) {
                    for (String index : new ArrayList<>(indexesOnTable.keySet())) {
                        LogEntry entry = LogEntryFactory.dropIndex(index, transaction);
                        CommitLogResult pos = appendToLog(entry, entry.transactionId <= 0);
                        appended = true;
                        apply(pos, entry, false);
                    }
                }

                LogEntry entry = LogEntryFactory.dropTable(tableNameNormalized, transaction);
                CommitLogResult pos = appendToLog(entry, entry.transactionId <= 0);
                appended = true;
                apply(pos, entry, false);

                return new DDLStatementExecutionResult(entry.transactionId);
            } catch (Throwable error) {
                if (appended) {
                    throw failAfterAppend(() -> "DROP TABLE " + table.name + " failed after its first entry was written to the log", error);
                }
                throw error;
            }
        } catch (DataStorageManagerException | LogNotAvailableException err) {
            throw new StatementExecutionException(err);
        } finally {
            if (lockAcquired) {
                releaseWriteLock(context.getTableSpaceLock(), statement);
                context.setTableSpaceLock(0);
            }
        }
    }

    private StatementExecutionResult dropIndex(DropIndexStatement statement, Transaction transaction, StatementEvaluationContext context) throws StatementExecutionException {
        boolean lockAcquired = false;
        if (context.getTableSpaceLock() == 0) {
            long lockStamp = acquireWriteLock(statement);
            context.setTableSpaceLock(lockStamp);
            lockAcquired = true;
        }
        try {
            if (!indexes.containsKey(statement.getIndexName())) {
                if (statement.isIfExists()) {
                    return new DDLStatementExecutionResult(transaction != null ? transaction.transactionId : 0);
                }
                throw new IndexDoesNotExistException("index " + statement.getIndexName() + " does not exist " + statement.getIndexName() + " on tableSpace " + statement.getTableSpace());
            }
            if (transaction != null && transaction.isIndexDropped(statement.getIndexName())) {
                if (statement.isIfExists()) {
                    return new DDLStatementExecutionResult(transaction.transactionId);
                }
                throw new IndexDoesNotExistException("index does not exist " + statement.getIndexName() + " on tableSpace " + statement.getTableSpace());
            }
            // Checked before the entry reaches the log, see dropTable: no other pending transaction may
            // hold locks on the values of the index, or have created or dropped it. Such locks are kept
            // by the lock manager of this index and would still be released through it when the
            // transaction completes (see Transaction), but they guarantee the uniqueness of values the
            // transaction has not committed yet, and the drop would discard the index they belong to.
            // Once a transactional drop is applied the other transactions are kept away from the table
            // of the index by checkTableNotDroppedByOtherTransaction.
            Transaction pending = findOtherTransactionOnIndex(statement.getIndexName(), transaction);
            if (pending != null) {
                throw new StatementExecutionException("DROP INDEX cannot be executed on index " + statement.getIndexName()
                        + " in tablespace " + tableSpaceName + ": transaction " + pending.transactionId + " is pending on it");
            }
            LogEntry entry = LogEntryFactory.dropIndex(statement.getIndexName(), transaction);
            CommitLogResult pos;
            try {
                pos = appendToLog(entry, entry.transactionId <= 0);
            } catch (LogNotAvailableException ex) {
                throw new StatementExecutionException(ex);
            }

            apply(pos, entry, false);

            return new DDLStatementExecutionResult(entry.transactionId);
        } catch (DataStorageManagerException err) {
            throw new StatementExecutionException(err);
        } finally {
            if (lockAcquired) {
                releaseWriteLock(context.getTableSpaceLock(), statement);
                context.setTableSpaceLock(0);
            }
        }
    }

    TableManager bootTable(Table table, long transaction, LogSequenceNumber dumpLogSequenceNumber, boolean freshNew) throws DataStorageManagerException {
        long _start = System.currentTimeMillis();
        if (!freshNew) {
            LOGGER.log(Level.INFO, "bootTable {0} {1}.{2}", new Object[]{nodeId, tableSpaceName, table.name});
        }
        AbstractTableManager prevTableManager = tables.remove(table.name);
        if (prevTableManager != null) {
            if (dumpLogSequenceNumber != null) {
                // restoring a table already booted in a previous life
                LOGGER.log(Level.INFO, "bootTable {0} {1}.{2} already exists on this tablespace. It will be truncated", new Object[]{nodeId, tableSpaceName, table.name});
                prevTableManager.dropTableData();
            } else {
                LOGGER.log(Level.INFO, "bootTable {0} {1}.{2} already exists on this tablespace", new Object[]{nodeId, tableSpaceName, table.name});
                throw new DataStorageManagerException("Table " + table.name + " already present in tableSpace " + tableSpaceName);
            }
        }
        TableManager tableManager = new TableManager(
                table, log, dbmanager.getMemoryManager(), dataStorageManager, this, tableSpaceUUID, transaction);
        if (dbmanager.getServerConfiguration().getBoolean(
                ServerConfiguration.PROPERTY_JMX_ENABLE, ServerConfiguration.PROPERTY_JMX_ENABLE_DEFAULT)) {
            JMXUtils.registerTableManagerStatsMXBean(tableSpaceName, table.name, tableManager.getStats());
        }

        if (dumpLogSequenceNumber != null) {
            tableManager.prepareForRestore(dumpLogSequenceNumber);
        }
        tables.put(table.name, tableManager);
        tableManager.start(freshNew);
        if (!freshNew) {
            LOGGER.log(Level.INFO, "bootTable {0} {1}.{2} time {3} ms", new Object[]{nodeId, tableSpaceName, table.name, (System.currentTimeMillis() - _start) + ""});
        }
        dbmanager.getPlanner().clearCache();
        return tableManager;
    }

    private AbstractIndexManager newIndexManager(Index index, AbstractTableManager tableManager, long transaction) throws DataStorageManagerException {
        final int writeLockTimeout = dbmanager.getServerConfiguration().getInt(
                ServerConfiguration.PROPERTY_WRITELOCK_TIMEOUT,
                ServerConfiguration.PROPERTY_WRITELOCK_TIMEOUT_DEFAULT
        );
        final int readLockTimeout = dbmanager.getServerConfiguration().getInt(
                ServerConfiguration.PROPERTY_READLOCK_TIMEOUT,
                ServerConfiguration.PROPERTY_READLOCK_TIMEOUT_DEFAULT
        );
        switch (index.type) {
            case Index.TYPE_HASH:
                return new MemoryHashIndexManager(index, tableManager, log, dataStorageManager, this, tableSpaceUUID, transaction,
                        writeLockTimeout, readLockTimeout);
            case Index.TYPE_BRIN:
                return new BRINIndexManager(index, dbmanager.getMemoryManager(), tableManager, log, dataStorageManager, this, tableSpaceUUID, transaction,
                        writeLockTimeout, readLockTimeout);
            default:
                throw new DataStorageManagerException("invalid NON-UNIQUE index type " + index.type);
        }
    }

    private void registerIndexManager(AbstractIndexManager indexManager) {
        Index index = indexManager.getIndex();
        indexes.put(index.name, indexManager);

        // mutable, see disposeIndexManager, and concurrent: it is read without the tablespace lock (by
        // scans) or under the read lock, while a COMMIT, under the read lock too, can remove from it
        Map<String, AbstractIndexManager> newMap = new ConcurrentHashMap<>();
        newMap.put(index.name, indexManager);

        indexesByTable.merge(index.table, newMap, (a, b) -> {
            Map<String, AbstractIndexManager> map = new ConcurrentHashMap<>(a);
            map.putAll(b);
            return map;
        });
    }

    AbstractIndexManager bootIndex(Index index, AbstractTableManager tableManager, boolean created, long transaction, boolean rebuild, boolean restore) throws DataStorageManagerException {
        long _start = System.currentTimeMillis();
        if (!created) {
            LOGGER.log(Level.INFO, "bootIndex {0} {1}.{2}.{3} uuid {4} - {5}",
                new Object[] { nodeId, tableSpaceName, index.table, index.name, index.uuid, index.type });
        }
        AbstractIndexManager prevIndexManager = indexes.remove(index.name);
        if (prevIndexManager != null) {
            if (restore) {
                // restoring an index already booted in a previous life
                LOGGER.log(Level.INFO,
                        "bootIndex {0} {1}.{2}.{3} uuid {4} - {5} already exists on this tablespace. It will be truncated",
                        new Object[] { nodeId, tableSpaceName, index.table, index.name, index.uuid, index.type });
                prevIndexManager.dropIndexData();
            } else {
                LOGGER.log(Level.INFO, "bootIndex {0} {1}.{2}.{3} uuid {4} - {5}",
                        new Object[] { nodeId, tableSpaceName, index.table, index.name, index.uuid, index.type });
                if (indexes.containsKey(index.name)) {
                    throw new DataStorageManagerException(
                            "Index" + index.name + " already present in tableSpace " + tableSpaceName);
                }
            }
        }
        AbstractIndexManager indexManager = newIndexManager(index, tableManager, transaction);
        registerIndexManager(indexManager);
        indexManager.start(tableManager.getBootSequenceNumber());
        if (!created) {
            long _stop = System.currentTimeMillis();
            LOGGER.log(Level.INFO, "bootIndex {0} {1}.{2} time {3} ms", new Object[]{nodeId, tableSpaceName, index.name, (_stop - _start) + ""});
        }
        if (rebuild) {
            indexManager.rebuild();
        }
        dbmanager.getPlanner().clearCache();
        return indexManager;
    }

    private void validateAlterTable(Table table, StatementEvaluationContext context) {
        AbstractTableManager tableManager = null;
        String oldTableName = null;
        for (AbstractTableManager tm : tables.values()) {
            if (tm.getTable().uuid.equals(table.uuid)) {
                tableManager = tm;
                oldTableName = tm.getTable().name;
            }
        }
        if (tableManager == null || oldTableName == null) {
            throw new TableDoesNotExistException("Cannot find table " + table.name + " with uuid " + table.uuid);
        }
        tableManager.validateAlterTable(table, context);
    }

    private AbstractTableManager alterTable(Table table, Transaction transaction) throws DDLException {
        LOGGER.log(Level.INFO, "alterTable {0} {1}.{2} uuid {3}", new Object[]{nodeId, tableSpaceName, table.name,
                table.uuid});
        AbstractTableManager tableManager = null;
        String oldTableName = null;
        for (AbstractTableManager tm : tables.values()) {
            if (tm.getTable().uuid.equals(table.uuid)) {
                tableManager = tm;
                oldTableName = tm.getTable().name;
            }
        }
        if (tableManager == null || oldTableName == null) {
            throw new TableDoesNotExistException("Cannot find table " + table.name + " with uuid " + table.uuid);
        }
        tableManager.tableAltered(table, transaction);
        if (!oldTableName.equalsIgnoreCase(table.name)) {
            tables.remove(oldTableName);
            tables.put(table.name, tableManager);
            Map<String, AbstractIndexManager> removed = indexesByTable.remove(oldTableName);
            if (removed != null && !removed.isEmpty()) {
                indexesByTable.put(table.name, removed);
            }
        }
        rebuildForeignKeyReferences(table);
        return tableManager;
    }

    public void close() throws LogNotAvailableException {
        boolean useJmx = dbmanager.getServerConfiguration().getBoolean(ServerConfiguration.PROPERTY_JMX_ENABLE, ServerConfiguration.PROPERTY_JMX_ENABLE_DEFAULT);
        closed = true;

        if (followerThread != null) {
            try {
                followerThread.waitForStop();
            } catch (InterruptedException err) {
                Thread.currentThread().interrupt();
                LOGGER.log(Level.SEVERE, "Cannot wait for FollowerThread to stop", err);
            }
        }
        // every step is independent: one table or index failing to close must neither leave the
        // others open nor skip the close of the log
        Throwable error = null;
        if (!virtual) {
            long lockStamp = acquireWriteLock("closeTablespace");
            try {
                for (Map.Entry<String, AbstractTableManager> table : tables.entrySet()) {
                    try {
                        if (useJmx) {
                            JMXUtils.unregisterTableManagerStatsMXBean(tableSpaceName, table.getKey());
                        }
                        table.getValue().close();
                    } catch (Throwable t) {
                        LOGGER.log(Level.SEVERE, "tablespace " + tableSpaceName + ": cannot close table " + table.getKey(), t);
                        error = addCloseError(error, t);
                    }
                }
                for (AbstractIndexManager index : indexes.values()) {
                    try {
                        index.close();
                    } catch (Throwable t) {
                        LOGGER.log(Level.SEVERE, "tablespace " + tableSpaceName + ": cannot close index " + index.getIndexName(), t);
                        error = addCloseError(error, t);
                    }
                }
                try {
                    log.close();
                } catch (Throwable t) {
                    LOGGER.log(Level.SEVERE, "tablespace " + tableSpaceName + ": cannot close the log", t);
                    error = addCloseError(error, t);
                }
            } finally {
                releaseWriteLock(lockStamp, "closeTablespace");
            }
        }
        if (useJmx) {
            try {
                JMXUtils.unregisterTableSpaceManagerStatsMXBean(tableSpaceName);
            } catch (Throwable t) {
                LOGGER.log(Level.SEVERE, "tablespace " + tableSpaceName + ": cannot unregister its JMX bean", t);
                error = addCloseError(error, t);
            }
        }
        if (error instanceof RuntimeException) {
            // LogNotAvailableException included
            throw (RuntimeException) error;
        } else if (error instanceof Error) {
            throw (Error) error;
        } else if (error != null) {
            throw new LogNotAvailableException(error);
        }
    }

    private static Throwable addCloseError(Throwable first, Throwable next) {
        if (first == null) {
            return next;
        }
        first.addSuppressed(next);
        return first;
    }

    public boolean isClosed() {
        return closed;
    }

    private static class TableSpaceCheckpoint {

        private final LogSequenceNumber sequenceNumber;
        private final Map<String, LogSequenceNumber> tablesCheckpoints;

        public TableSpaceCheckpoint(
                LogSequenceNumber sequenceNumber,
                Map<String, LogSequenceNumber> tablesCheckpoints
        ) {
            super();
            this.sequenceNumber = sequenceNumber;
            this.tablesCheckpoints = tablesCheckpoints;
        }
    }

    //this method return a tableCheckSum object contain scan values (record numbers , table digest,digestType, next autoincrement value, table name, tablespacename, query used for table scan )
    public TableChecksum createAndWriteTableCheksum(TableSpaceManager tableSpaceManager, String tableSpaceName, String tableName, StatementEvaluationContext context) throws IOException, DataScannerException {
        CommitLogResult pos;
        boolean lockAcquired = false;
        if (context == null) {
           context = StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT();
        }
        long lockStamp = context.getTableSpaceLock();
        LOGGER.log(Level.INFO, "Create and write table {0} checksum in tablespace " , new Object[]{tableName, tableSpaceName});
        if (lockStamp == 0) {
            lockStamp = acquireWriteLock("checkDataConsistency_" + tableName);
            context.setTableSpaceLock(lockStamp);
            lockAcquired = true;
        }
        try {
            AbstractTableManager tablemanager = tableSpaceManager.getTableManager(tableName);
            if (tableSpaceManager == null) {
                throw new TableSpaceDoesNotExistException(String.format("Tablespace %s does not exist.", tableSpaceName));
            }
            if (tablemanager == null || tablemanager.getCreatedInTransaction() > 0) {
                throw new TableDoesNotExistException(String.format("Table %s does not exist.", tablemanager));
            }
            TableChecksum scanResult = TableDataChecksum.createChecksum(tableSpaceManager.getDbmanager(), null, tableSpaceManager, tableSpaceName, tableName);
            byte[] serialize = MAPPER.writeValueAsBytes(scanResult);

            Bytes value = Bytes.from_array(serialize);
            LogEntry entry = LogEntryFactory.dataConsistency(tableName, value);
            pos = appendToLog(entry, false);
            apply(pos, entry, false);
            return scanResult;

        } finally {
            if (lockAcquired) {
                releaseWriteLock(context.getTableSpaceLock(), "checkDataConsistency");
                context.setTableSpaceLock(0);
            }
        }
    }

    // visible for testing
    public TableSpaceCheckpoint checkpoint(boolean full, boolean pin, boolean alreadLocked) throws DataStorageManagerException, LogNotAvailableException {
        if (virtual) {
            return null;
        }

        if (recoveryInProgress) {
            LOGGER.log(Level.INFO, "Checkpoint for tablespace {0} skipped. Recovery is still in progress", tableSpaceName);
            return null;
        }
        // a failed tablespace must never write a checkpoint: its memory may lack entries that are in
        // the log, and the checkpoint would let the log be trimmed
        refuseCheckpointIfFailed();
        refuseCheckpointIfClosed();

        long _start = System.currentTimeMillis();
        LogSequenceNumber logSequenceNumber = null;
        LogSequenceNumber _logSequenceNumber = null;
        Map<String, LogSequenceNumber> checkpointsTableNameSequenceNumber = new HashMap<>();

        try {
            List<PostCheckpointAction> actions = new ArrayList<>();

            long lockStamp = 0;
            if (!alreadLocked) {
                lockStamp = acquireWriteLock("checkpoint");
            }
            try {
                // checked again under the lock: a statement holding the read lock may have failed the
                // tablespace while this checkpoint was waiting, and close() may have closed it
                refuseCheckpointIfFailed();
                refuseCheckpointIfClosed();
                logSequenceNumber = log.getLastSequenceNumber();

                if (logSequenceNumber.isStartOfTime()) {
                    LOGGER.log(Level.INFO, "{0} checkpoint {1} at {2}. skipped (no write ever issued to log)", new Object[]{nodeId, tableSpaceName, logSequenceNumber});
                    return new TableSpaceCheckpoint(logSequenceNumber, checkpointsTableNameSequenceNumber);
                }
                LOGGER.log(Level.INFO, "{0} checkpoint start {1} at {2}", new Object[]{nodeId, tableSpaceName, logSequenceNumber});
                if (actualLogSequenceNumber == null) {
                    throw new DataStorageManagerException("actualLogSequenceNumber cannot be null");
                }
                // TODO: transactions checkpoint is not atomic
                Collection<Transaction> currentTransactions = new ArrayList<>(transactions.values());
                for (Transaction t : currentTransactions) {
                    LogSequenceNumber txLsn = t.lastSequenceNumber;
                    if (txLsn != null && txLsn.after(logSequenceNumber)) {
                        LOGGER.log(Level.SEVERE, "Found transaction {0} with LSN {1} in the future", new Object[]{t.transactionId, txLsn});
                    }
                }
                actions.addAll(dataStorageManager.writeTransactionsAtCheckpoint(tableSpaceUUID, logSequenceNumber, currentTransactions));
                actions.addAll(writeTablesOnDataStorageManager(new CommitLogResult(logSequenceNumber, false, true), true));

                // we checkpoint all data to disk and save the actual log sequence number
                for (AbstractTableManager tableManager : tables.values()) {
                    // each TableManager will save its own checkpoint sequence number (on TableStatus) and upon recovery will replay only actions with log position after the actual table-local checkpoint
                    // remember that the checkpoint for a table can last "minutes" and we do not want to stop the world

                    if (!tableManager.isSystemTable()) {
                        TableCheckpoint checkpoint = full ? tableManager.fullCheckpoint(pin) : tableManager.checkpoint(pin);

                        if (checkpoint != null) {
                            LOGGER.log(Level.INFO, "checkpoint done for table {0}.{1} (pin: {2})", new Object[]{tableSpaceName, tableManager.getTable().name, pin});
                            actions.addAll(checkpoint.actions);
                            checkpointsTableNameSequenceNumber.put(checkpoint.tableName, checkpoint.sequenceNumber);
                            if (afterTableCheckPointAction != null) {
                                afterTableCheckPointAction.run();
                            }
                        }
                    }
                }

                // a page flushed by another thread may have failed meanwhile
                refuseCheckpointIfFailed();

                // we are sure that all data as been flushed. upon recovery we will replay the log starting from this position
                actions.addAll(dataStorageManager.writeCheckpointSequenceNumber(tableSpaceUUID, logSequenceNumber));

                /* Indexes checkpoint is handled by TableManagers */
                if (leader) {
                    log.dropOldLedgers(logSequenceNumber);
                }

                _logSequenceNumber = log.getLastSequenceNumber();
            } finally {
                if (!alreadLocked) {
                    releaseWriteLock(lockStamp, "checkpoint");
                }
            }

            for (PostCheckpointAction action : actions) {
                try {
                    action.run();
                } catch (Exception error) {
                    LOGGER.log(Level.SEVERE, "postcheckpoint error:" + error, error);
                }
            }
            return new TableSpaceCheckpoint(logSequenceNumber, checkpointsTableNameSequenceNumber);
        } finally {
            long _stop = System.currentTimeMillis();
            LOGGER.log(Level.INFO, "{0} checkpoint finish {1} started ad {2}, finished at {3}, total time {4} ms",
                    new Object[]{nodeId, tableSpaceName, logSequenceNumber, _logSequenceNumber, Long.toString(_stop - _start)});
            checkpointTimeStats.registerSuccessfulEvent(_stop, TimeUnit.MILLISECONDS);
        }
    }

    /**
     * A closed tablespace must never write a checkpoint: its tables are closed and skip their own
     * checkpoint, so the checkpoint would record a log position beyond the last checkpoint of each
     * table, and the entries in between would never be replayed. A caller may still hold a reference
     * to a manager closed meanwhile (a dump or a restore waiting for the write lock while the
     * activator stops the tablespace). close() sets the flag before taking the write lock and closes
     * the tables under it, so the check made holding the write lock is reliable.
     */
    private void refuseCheckpointIfClosed() throws DataStorageManagerException {
        if (closed) {
            throw new DataStorageManagerException("tablespace " + tableSpaceName + " is closed, checkpoint refused");
        }
    }

    private void refuseCheckpointIfFailed() throws DataStorageManagerException {
        if (isFailed()) {
            throw new DataStorageManagerException("tablespace " + tableSpaceName + " is failed, checkpoint refused");
        }
        if (dbmanager.isFatal()) {
            // the memory of any tablespace may have been left half changed by the fatal error
            throw new DataStorageManagerException("node " + nodeId + " has been stopped by a fatal error, checkpoint of tablespace "
                    + tableSpaceName + " refused");
        }
    }

    /**
     * Allocates the id of a transaction that a statement writes to the log in one go, BEGIN, changes
     * and COMMIT, without registering it in this tablespace (see TableManager): the id must not clash
     * with the ids of the other transactions.
     */
    long newInternalTransactionId() {
        return newTransactionId.incrementAndGet();
    }

    /**
     * Writes and applies the BEGIN of a new transaction. When the context holds no tablespace lock
     * the read lock is taken; it is released when the BEGIN completes if releaseLock is true,
     * otherwise it is left in the context for the caller to release.
     */
    private CompletableFuture<StatementExecutionResult> beginTransactionAsync(StatementEvaluationContext context, boolean releaseLock) throws StatementExecutionException {

        long id = newTransactionId.incrementAndGet();

        LogEntry entry = LogEntryFactory.beginTransaction(id);
        boolean lockAcquired = false;
        if (context.getTableSpaceLock() == 0) {
            long lockStamp = acquireReadLock("begin transaction");
            context.setTableSpaceLock(lockStamp);
            lockAcquired = true;
        }

        CompletableFuture<StatementExecutionResult> res;
        // the log can refuse the entry by throwing (the file commit log does once it has failed): the
        // error must end up in the returned future, which releases the lock taken above, or which the
        // caller that keeps the lock waits for before releasing it
        CommitLogResult written = null;
        try {
            CommitLogResult pos = appendToLog(entry, false);
            written = pos;
            res = applyAfterAppend(pos.logSequenceNumber, new AppendedChange<StatementExecutionResult>() {
                @Override
                StatementExecutionResult apply() {
                    TableSpaceManager.this.apply(pos, entry, false);
                    return new TransactionResult(id, TransactionResult.OutcomeType.BEGIN);
                }

                @Override
                String describe() {
                    return "BEGIN of transaction " + id;
                }
            });
        } catch (Throwable err) {
            if (written != null) {
                // the BEGIN may be in the log
                res = Futures.exception(failureAfterAppend(() -> "BEGIN of transaction " + id, err));
            } else {
                stopNodeIfFatal(err);
                res = Futures.exception(err);
            }
        }
        if (lockAcquired && releaseLock) {
            long lockStamp = context.getTableSpaceLock();
            res = res.whenComplete((r, error) -> {
                releaseReadLock(lockStamp, "begin transaction");
                // the lock is not held anymore: a statement reusing this context must take it again
                context.setTableSpaceLock(0);
            });
        }
        return res;

    }

    /**
     * Writes and applies the BEGIN of a new transaction on the calling thread, which must hold the
     * tablespace lock: the write to the log is awaited here instead of continuing on
     * callbacksExecutor, so that a caller holding the tablespace lock never waits for a thread of that
     * pool.
     *
     * @return the id of the new transaction
     */
    private long beginTransactionSync() throws LogNotAvailableException, DataStorageManagerException {
        long id = newTransactionId.incrementAndGet();
        LogEntry entry = LogEntryFactory.beginTransaction(id);
        CommitLogResult pos = appendToLog(entry, false);
        try {
            pos.getLogSequenceNumber();
        } catch (LogNotAvailableException err) {
            // the transaction is not registered; the BEGIN may still reach the log, as for any entry
            // whose write is reported as failed
            OutcomeUnknownException outcomeUnknown = failAfterAppend(() -> "the write of the BEGIN of transaction " + id + " to the log failed", err);
            // restored only now: logging the failure may clear it
            restoreInterruptStatus(err);
            throw outcomeUnknown;
        }
        apply(pos, entry, false);
        return id;
    }

    /**
     * Rolls back a transaction on the calling thread, with the same steps as
     * {@link #rollbackTransaction(RollbackTransactionStatement, StatementEvaluationContext)} but
     * without any task on callbacksExecutor, see {@link #beginTransactionSync()}. If the context holds
     * no lock, the tablespace lock the completion needs is taken once the completion is claimed, see
     * {@link #completeClaimedTransactionSync}.
     */
    private void rollbackTransactionSync(long txId, StatementEvaluationContext context) throws StatementExecutionException {
        validateTransactionBeforeTxCommand(txId, pendingActivitiesPolicy(context));
        completeClaimedTransactionSync(txId, LogEntryFactory.rollbackTransaction(txId), context, "rollback transaction");
    }

    /**
     * Commits a transaction on the calling thread, which must hold the tablespace lock in the given
     * context, with the same steps as
     * {@link #commitTransaction(CommitTransactionStatement, StatementEvaluationContext)} but without
     * any task on callbacksExecutor, see {@link #beginTransactionSync()}.
     */
    private void commitTransactionSync(long txId, StatementEvaluationContext context) throws StatementExecutionException, LogNotAvailableException, DataStorageManagerException {
        validateTransactionBeforeTxCommand(txId, pendingActivitiesPolicy(context));
        completeClaimedTransactionSync(txId, LogEntryFactory.commitTransaction(txId), context, "commit transaction");
    }

    /**
     * Tells whether the COMMIT or ROLLBACK of a transaction must run under the tablespace write lock:
     * when its apply disposes of tables or indexes. That is the COMMIT of a transaction that dropped
     * tables or indexes, which disposes of them, and the ROLLBACK of a transaction that created
     * tables or indexes, which disposes of them (also of those it created and then dropped, which
     * stay among its new ones). Every statement working on a table runs under the read lock and
     * updates every index registered on it, without looking at who created the index, so a disposal
     * under the read lock could close an index or a table under a running statement, after that
     * statement had written its entry to the log. Both completions also write the tablespace
     * metadata and clear the plans cache when they dispose of something.
     * <p>
     * Every other completion keeps the read lock, as any COMMIT or ROLLBACK without schema changes:
     * <ul>
     * <li>the COMMIT of a transaction that only created tables or indexes disposes of nothing: it
     * makes them visible to everybody (the statements of other transactions already update the
     * indexes it created on existing tables) and writes the tablespace metadata, at its own position
     * in the log, which no reader of the metadata depends on (a boot reads the metadata written by
     * its checkpoint, and checkpoints run under the write lock);</li>
     * <li>the ROLLBACK of a transaction that only dropped existing tables or indexes disposes of
     * nothing: they stay registered as they were.</li>
     * </ul>
     * A COMMIT under the read lock that fails in the log is rolled back in memory (see
     * {@link #applyRollbackAfterLogFailure}), which disposes of what the transaction created while
     * only the read lock is held. That rollback happens only after a failure of the log, after which
     * the tablespace is restarted from the log anyway: a statement updating an index created by that
     * transaction on an existing table at that very moment may fail while applying an entry already
     * written to the log, and the restart rebuilds its effect from the log.
     * <p>
     * The answer is stable once the caller owns the completion: no statement of the transaction can
     * start after the claim, and none is still running once the claim is granted. Without the check
     * of the pending activities (herddb.tablespace.checkpendingtransactions=false) the claim does not
     * wait for the running statements, so a DDL statement of the transaction may still be adding
     * schema changes: the callers check again once they hold the read lock, see
     * {@link #completeClaimedTransactionSync}.
     *
     * @param commit true for a COMMIT, false for a ROLLBACK
     */
    private static boolean completionNeedsWriteLock(Transaction transaction, boolean commit) {
        return commit ? transaction.hasDroppedTablesOrIndexes() : transaction.hasNewTablesOrIndexes();
    }

    private static boolean isCommit(LogEntry entry) {
        return entry.type == LogEntryType.COMMITTRANSACTION;
    }

    /**
     * Writes and applies, on the calling thread, the COMMIT or the ROLLBACK of a transaction whose
     * completion the caller owns, see {@link #completeTransactionSync}. If the context holds no lock,
     * the write lock is taken when {@link #completionNeedsWriteLock} says so, the read lock otherwise,
     * and released before returning. If the context already holds the write lock it is used as it is.
     * A ROLLBACK releases the locks of the transaction before waiting for the tablespace lock, a COMMIT
     * of a transaction whose rollback has been decided is refused, see {@link #onCompletionClaimed}.
     * <p>
     * When this method takes the read lock it checks {@link #completionNeedsWriteLock} again: the
     * answer can change only without the check of the pending activities, when a DDL statement of the
     * transaction still running when the completion was claimed has added schema changes while this
     * thread was waiting for the lock. The read lock is then released and the write lock taken; the
     * claim is kept meanwhile, and the thread holds no other tablespace lock, so this cannot deadlock.
     * Under the write lock no statement can change the transaction anymore. A context that already
     * held a lock before the claim excludes any DDL statement, so its answer cannot change.
     * <p>
     * A read lock held by the context cannot be upgraded (StampedLock offers that only to its single
     * holder, and waiting for the other readers while holding a read lock would deadlock with any
     * writer waiting too): such a completion of a transaction that needs the write lock is refused,
     * the claim is given back and nothing is logged. No caller does that: the contexts holding the
     * read lock are those of the implicit transactions of DML statements and scans, which never hold
     * schema changes, while DDL statements always run under the write lock.
     */
    private void completeClaimedTransactionSync(long txId, LogEntry entry, StatementEvaluationContext context, Object description)
            throws StatementExecutionException {
        Transaction transaction = transactions.get(txId);
        boolean commit = isCommit(entry);
        onCompletionClaimed(transaction, commit);
        boolean exclusive = completionNeedsWriteLock(transaction, commit);
        long lockStamp = 0;
        if (context.getTableSpaceLock() == 0) {
            if (exclusive) {
                lockStamp = acquireWriteLock(description);
            } else {
                lockStamp = acquireReadLock(description);
                if (completionNeedsWriteLock(transaction, commit)) {
                    releaseReadLock(lockStamp, description);
                    exclusive = true;
                    lockStamp = acquireWriteLock(description);
                }
            }
        } else if (exclusive && !generalLock.isWriteLocked()) {
            transaction.releaseCompletionClaim();
            throw new StatementExecutionException("transaction " + txId + " in tablespace " + tableSpaceName + " created or dropped"
                    + " tables or indexes: it must be " + (commit ? "committed" : "rolled back")
                    + " under the tablespace write lock, not under the read lock");
        }
        try {
            completeTransactionSync(txId, entry);
        } finally {
            if (lockStamp != 0) {
                if (exclusive) {
                    releaseWriteLock(lockStamp, description);
                } else {
                    releaseReadLock(lockStamp, description);
                }
            }
        }
    }

    private CompletableFuture<StatementExecutionResult> rollbackTransaction(RollbackTransactionStatement statement, StatementEvaluationContext context) throws StatementExecutionException {
        long txId = statement.getTransactionId();
        return completeTransaction(txId, LogEntryFactory.rollbackTransaction(txId), TransactionResult.OutcomeType.ROLLBACK, statement, context);
    }

    private CompletableFuture<StatementExecutionResult> commitTransaction(CommitTransactionStatement statement, StatementEvaluationContext context) throws StatementExecutionException {
        long txId = statement.getTransactionId();
        return completeTransaction(txId, LogEntryFactory.commitTransaction(txId), TransactionResult.OutcomeType.COMMIT, statement, context);
    }

    /**
     * Executes a COMMIT or ROLLBACK statement: claims the completion of the transaction, takes the
     * tablespace read lock if the context holds no lock (released when the returned future
     * completes), writes the entry and applies it on callbacksExecutor, see
     * {@link #completeTransactionAsync}.
     * <p>
     * A completion that disposes of tables or indexes (see {@link #completionNeedsWriteLock}) is
     * instead run under the write lock, on the calling thread, see
     * {@link #completeClaimedTransactionSync}: the write lock must not be held while waiting for a
     * thread of callbacksExecutor. Its pending activities are waited for, as for any transaction,
     * before the lock is taken, so an open scanner of the transaction delays its COMMIT or ROLLBACK
     * but never blocks the tablespace. If the read lock taken here turns out not to be enough (see
     * {@link #completeClaimedTransactionSync} for when that can happen) it is released and the
     * completion goes the same synchronous way.
     * <p>
     * Once claimed, a ROLLBACK releases the locks of the transaction before waiting for any tablespace
     * lock, and a COMMIT of a transaction whose rollback has been decided is refused, see
     * {@link #onCompletionClaimed}.
     */
    private CompletableFuture<StatementExecutionResult> completeTransaction(long txId, LogEntry entry, TransactionResult.OutcomeType outcome,
            Statement statement, StatementEvaluationContext context) throws StatementExecutionException {
        validateTransactionBeforeTxCommand(txId);
        Transaction transaction = transactions.get(txId);
        boolean commit = isCommit(entry);
        onCompletionClaimed(transaction, commit);
        if (completionNeedsWriteLock(transaction, commit)) {
            return completeClaimedTransactionSyncAsFuture(txId, entry, outcome, statement, context);
        }
        long lockStamp = context.getTableSpaceLock();
        boolean lockAcquired = false;
        if (lockStamp == 0) {
            lockStamp = acquireReadLock(statement);
            if (completionNeedsWriteLock(transaction, commit)) {
                releaseReadLock(lockStamp, statement);
                return completeClaimedTransactionSyncAsFuture(txId, entry, outcome, statement, context);
            }
            context.setTableSpaceLock(lockStamp);
            lockAcquired = true;
        }
        CompletableFuture<StatementExecutionResult> res;
        try {
            res = completeTransactionAsync(txId, entry, outcome);
        } catch (RuntimeException | Error err) {
            if (lockAcquired) {
                releaseReadLock(lockStamp, statement);
                context.setTableSpaceLock(0);
            }
            throw err;
        }
        if (lockAcquired) {
            res = releaseReadLock(res, lockStamp, statement)
                    .thenApply(s -> {
                        context.setTableSpaceLock(0);
                        return s;
                    });
        }
        return res;
    }

    private CompletableFuture<StatementExecutionResult> completeClaimedTransactionSyncAsFuture(long txId, LogEntry entry,
            TransactionResult.OutcomeType outcome, Statement statement, StatementEvaluationContext context) {
        try {
            completeClaimedTransactionSync(txId, entry, context, statement);
        } catch (Throwable err) {
            stopNodeIfFatal(err);
            return Futures.exception(err);
        }
        return CompletableFuture.completedFuture(new TransactionResult(txId, outcome));
    }

    private void validateTransactionBeforeTxCommand(long txId) throws StatementExecutionException {
        validateTransactionBeforeTxCommand(txId, PendingActivities.WAIT);
    }

    /**
     * Tells why a new statement or scan of the given transaction must be refused, or returns null if
     * it can run. To be called after increasing the refcount of the transaction, see
     * {@link Transaction#claimCompletion()}. The claim is read before the decision of the rollback:
     * the decision is taken while holding the claim, so a statement that finds the claim given back
     * also finds the decision.
     */
    private String refusalOfNewActivity(Transaction transaction) {
        if (transaction.isCompletionClaimed()) {
            return "transaction " + transaction.transactionId + " is being committed or rolled back in tablespace " + tableSpaceName;
        }
        if (transaction.isRollbackDecided()) {
            return "transaction " + transaction.transactionId + " is being rolled back in tablespace " + tableSpaceName
                    + " (abandoned, or its ROLLBACK could not be completed): only a ROLLBACK is accepted";
        }
        return null;
    }

    /**
     * To be called once the completion of a transaction has been claimed, before taking any
     * tablespace lock for it.
     * <p>
     * A ROLLBACK decides the rollback of the transaction and releases at once every lock it holds,
     * see {@link Transaction#decideRollback()}. The ROLLBACK may have to wait for the tablespace lock,
     * and a statement of another transaction may hold the read lock while waiting for one of those
     * locks: with the locks still held the two would wait for each other until the row-lock wait
     * timed out (server.tablemanager.writelocktimeout), with every new statement of the tablespace
     * queued behind the ROLLBACK when it waits for the write lock, or behind a checkpoint waiting for
     * it. A claimed ROLLBACK always ends with the transaction rolled back, in memory at least, even
     * when the log fails (see {@link #applyRollbackAfterLogFailure}); when the log refuses it before
     * writing anything the claim is given back, and the decision keeps the transaction from being
     * used, or committed, without its locks.
     * <p>
     * A COMMIT keeps the locks until it is applied: its outcome is uncertain until it is in the log,
     * and its changes reach the tables only when it is applied, so releasing them earlier would let
     * other transactions change the same records in the meantime, changes the COMMIT would then
     * overwrite. Hence a COMMIT that waits for the write lock (it disposes of dropped tables or
     * indexes) still waits for a statement holding the read lock while waiting for one of its row
     * locks, until that wait times out: the root cause, waiting for a row lock while holding the
     * tablespace read lock, is not addressed here. A COMMIT of a transaction whose rollback has been
     * decided is refused, the claim given back and nothing logged.
     */
    private void onCompletionClaimed(Transaction transaction, boolean commit) throws StatementExecutionException {
        if (!commit) {
            transaction.decideRollback();
        } else if (transaction.isRollbackDecided()) {
            transaction.releaseCompletionClaim();
            throw new StatementExecutionException("transaction " + transaction.transactionId + " in tablespace " + tableSpaceName
                    + " cannot be committed: it is being rolled back (abandoned, or its ROLLBACK could not be completed),"
                    + " only a ROLLBACK is accepted");
        }
    }

    /**
     * What to do when a transaction to be committed or rolled back still has pending activities:
     * statements running in it, or scanners opened in it and not closed yet.
     */
    private enum PendingActivities {
        /**
         * Wait for them to end.
         */
        WAIT,
        /**
         * Give up the completion, without error.
         */
        GIVE_UP,
        /**
         * Refuse the completion with an error. Used when the caller holds the tablespace write lock:
         * a pending statement waits for the tablespace lock, so it would never end, and a scanner
         * may belong to the very client waiting for the completion, which then never closes it; in
         * both cases waiting would block the whole tablespace for good.
         */
        REFUSE
    }

    /**
     * Chooses how a completion run with the tablespace lock held in the given context treats the
     * pending activities of the transaction: refused at once if the lock is the write lock, waited
     * for otherwise. A context holding a lock holds the write lock if and only if the write lock is
     * taken, since a write lock excludes every other holder; StampedLock offers no portable way to
     * inspect the stamp itself.
     */
    private PendingActivities pendingActivitiesPolicy(StatementEvaluationContext context) {
        return context.getTableSpaceLock() != 0 && generalLock.isWriteLocked() ? PendingActivities.REFUSE : PendingActivities.WAIT;
    }

    /**
     * Validates a COMMIT or a ROLLBACK and claims the completion of the transaction, so that no other
     * COMMIT or ROLLBACK of the same transaction can be written to the log. When it returns true the
     * caller owns the completion and must write it.
     *
     * @param txId the transaction
     * @param pendingActivities what to do if statements are still running in the transaction, or
     * scanners opened in it are not closed yet; the claim is not kept unless they are waited for
     * @return true if the caller now owns the completion of the transaction, false if it gave up
     */
    private boolean validateTransactionBeforeTxCommand(long txId, PendingActivities pendingActivities) throws StatementExecutionException {
        Transaction tc = transactions.get(txId);
        if (tc == null) {
            throw new StatementExecutionException("no such transaction " + txId + " in tablespace " + tableSpaceName);
        }
        if (!tc.claimCompletion()) {
            throw new StatementExecutionException("transaction " + txId + " is already being committed or rolled back"
                    + " in tablespace " + tableSpaceName);
        }
        boolean claimed = false;
        try {
            while (tc.hasPendingActivities() && !closed) {
                LOGGER.log(Level.INFO, "Transaction {0} ({1}) has {2} pending activities",
                        new Object[]{txId, tableSpaceName, tc.getRefCount()});
                if (!ENABLE_PENDING_TRANSACTION_CHECK) {
                    break;
                }
                if (pendingActivities == PendingActivities.GIVE_UP) {
                    return false;
                }
                if (pendingActivities == PendingActivities.REFUSE) {
                    throw new StatementExecutionException("transaction " + txId + " in tablespace " + tableSpaceName + " has "
                            + tc.getRefCount() + " pending activities (statements still running, or scanners not closed yet):"
                            + " it cannot be committed or rolled back while the tablespace write lock is held");
                }
                try {
                    Thread.sleep(1000);
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    throw new StatementExecutionException("Error while waiting for pending activities of transaction " + txId + " in " + tableSpaceName,
                            ex);
                }
            }
            if (closed) {
                throw new StatementExecutionException("tablespace closed during commit of transaction " + txId + " in tablespace " + tableSpaceName);
            }
            claimed = true;
        } finally {
            if (!claimed) {
                tc.releaseCompletionClaim();
            }
        }
        SystemInstrumentation.instrumentationPoint("transactionCompletionClaimed");
        return true;
    }

    private CompletableFuture<StatementExecutionResult> releaseReadLock(
            CompletableFuture<StatementExecutionResult> promise, long lockStamp, Object description
    ) {
        return promise.whenComplete((r, error) -> {
            releaseReadLock(lockStamp, description);
        });
    }

    private void releaseReadLock(long lockStamp, Object description) {
        if (LOGGER.isLoggable(Level.FINEST)) {
            LOGGER.log(Level.FINEST, "{0} ts {2} relrlock {1}", new Object[]{tableSpaceName, description, lockStamp});
        }
//        LOGGER.log(Level.SEVERE, "RELEASED READLOCK for " + description + ", " + generalLock);
        generalLock.unlockRead(lockStamp);
    }

    public boolean isLeader() {
        return leader;
    }

    public Transaction getTransaction(long transactionId) {
        if (transactionId <= 0) {
            return null;
        }
        return transactions.get(transactionId);
    }

    public AbstractTableManager getTableManager(String tableName) {
        return tables.get(tableName);
    }

    public Collection<Long> getOpenTransactions() {
        return new HashSet<>(this.transactions.keySet());
    }

    public List<Transaction> getTransactions() {
        return new ArrayList<>(this.transactions.values());
    }

    private class ApplyEntryOnRecovery implements BiConsumer<LogSequenceNumber, LogEntry> {

        public ApplyEntryOnRecovery() {
        }

        @Override
        public void accept(LogSequenceNumber t, LogEntry u) {
            if (dbmanager.isStopped()) {
                throw new RuntimeException("System was requested to stop, aborting recovery at " + t);
            }
            try {
                apply(new CommitLogResult(t, false, true), u, true);
            } catch (DDLException | DataStorageManagerException err) {
                throw new RuntimeException(err);
            }
        }
    }

    public DBManager getDbmanager() {
        return dbmanager;
    }

    private final TableSpaceManagerStats stats = new TableSpaceManagerStats() {

        @Override
        public int getLoadedpages() {
            return tables.values()
                    .stream()
                    .map(AbstractTableManager::getStats)
                    .mapToInt(TableManagerStats::getLoadedpages)
                    .sum();

        }

        @Override
        public long getLoadedPagesCount() {
            return tables.values()
                    .stream()
                    .map(AbstractTableManager::getStats)
                    .mapToLong(TableManagerStats::getLoadedPagesCount)
                    .sum();
        }

        @Override
        public long getUnloadedPagesCount() {
            return tables.values()
                    .stream()
                    .map(AbstractTableManager::getStats)
                    .mapToLong(TableManagerStats::getUnloadedPagesCount)
                    .sum();
        }

        @Override
        public long getTablesize() {
            return tables.values()
                    .stream()
                    .map(AbstractTableManager::getStats)
                    .mapToLong(TableManagerStats::getTablesize)
                    .sum();
        }

        @Override
        public int getDirtypages() {
            return tables.values()
                    .stream()
                    .map(AbstractTableManager::getStats)
                    .mapToInt(TableManagerStats::getDirtypages)
                    .sum();
        }

        @Override
        public int getDirtyrecords() {
            return tables.values()
                    .stream()
                    .map(AbstractTableManager::getStats)
                    .mapToInt(TableManagerStats::getDirtyrecords)
                    .sum();
        }

        @Override
        public long getDirtyUsedMemory() {
            return tables.values()
                    .stream()
                    .map(AbstractTableManager::getStats)
                    .mapToLong(TableManagerStats::getDirtyUsedMemory)
                    .sum();
        }

        @Override
        public long getMaxLogicalPageSize() {
            return tables.values()
                    .stream()
                    .map(AbstractTableManager::getStats)
                    .mapToLong(TableManagerStats::getMaxLogicalPageSize)
                    .findFirst()
                    .orElse(0);
        }

        @Override
        public long getBuffersUsedMemory() {
            return tables.values()
                    .stream()
                    .map(AbstractTableManager::getStats)
                    .mapToLong(TableManagerStats::getBuffersUsedMemory)
                    .sum();
        }

        @Override
        public long getKeysUsedMemory() {
            return tables.values()
                    .stream()
                    .map(AbstractTableManager::getStats)
                    .mapToLong(TableManagerStats::getKeysUsedMemory)
                    .sum();
        }
    };

    public TableSpaceManagerStats getStats() {
        return stats;
    }

    public CommitLog getLog() {
        return log;
    }

    public ExecutorService getCallbacksExecutor() {
        return callbacksExecutor;
    }

    @Override
    public String toString() {
        return "TableSpaceManager [nodeId=" + nodeId
                + ", tableSpaceName=" + tableSpaceName
                + ", tableSpaceUUID=" + tableSpaceUUID + "]";
    }
}
