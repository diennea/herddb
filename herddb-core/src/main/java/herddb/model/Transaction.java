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

package herddb.model;

import herddb.core.HerdDBInternalException;
import herddb.log.CommitLogResult;
import herddb.log.LogNotAvailableException;
import herddb.log.LogSequenceNumber;
import herddb.utils.Bytes;
import herddb.utils.ExtendedDataInputStream;
import herddb.utils.ExtendedDataOutputStream;
import herddb.utils.ILocalLockManager;
import herddb.utils.LockHandle;
import herddb.utils.SimpleByteArrayInputStream;
import herddb.utils.SystemInstrumentation;
import herddb.utils.VisibleByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * A Transaction, that is a series of Statement which must be executed with ACID
 * semantics on a set of tables of the same TableSet
 *
 * @author enrico.olivelli
 */
public class Transaction {

    public final long transactionId;
    public final String tableSpace;
    /**
     * The locks held by this transaction, grouped by the lock manager that granted them: the lock
     * manager of a table for row locks, the lock manager of a unique index for the locks on its
     * values. Lock managers are compared by identity, so a table dropped and created again with the
     * same name, or an index with the name of a table, never shares an entry with another lock
     * manager, and every lock is released through the lock manager that granted it. Concurrent maps:
     * the validations of DDL statements read them while scans of the transaction add locks.
     */
    private final Map<ILocalLockManager, HeldLocks> locks = new ConcurrentHashMap<>();
    public final Map<String, Map<Bytes, Record>> changedRecords;
    public final Map<String, Map<Bytes, Record>> newRecords;
    public final Map<String, Set<Bytes>> deletedRecords;
    /**
     * The values of unique indexes that the statements of this transaction gave to records, by index
     * name, see {@link #registerUniqueIndexValue}. Guarded by this object.
     */
    private final Map<String, UniqueIndexValues> uniqueIndexValues = new HashMap<>();
    /**
     * The tables created by this transaction, with their full definition (uuid included), and the
     * names of the tables it dropped. A table created and then dropped by the transaction stays among
     * the new tables and is also among the dropped ones: its ROLLBACK must still find it, by uuid,
     * to dispose of it, and its COMMIT disposes of it as a dropped table. The same holds for the
     * indexes. The statements refuse to create an object whose name is still registered, so a name
     * can be both new and dropped only in this way.
     */
    public Map<String, Table> newTables;
    public Map<String, Index> newIndexes;
    public Set<String> droppedTables;
    public Set<String> droppedIndexes;
    public LogSequenceNumber lastSequenceNumber;
    public final long localCreationTimestamp;
    private final List<CommitLogResult> deferredWrites = new ArrayList<>();
    public volatile long lastActivityTs = System.currentTimeMillis();

    private final AtomicInteger refCount = new AtomicInteger();
    private final AtomicBoolean completionClaimed = new AtomicBoolean();
    private volatile boolean rollbackDecided;

    public Transaction(long transactionId, String tableSpace, CommitLogResult lastSequenceNumber) {
        this.transactionId = transactionId;
        this.tableSpace = tableSpace;
        this.changedRecords = new HashMap<>();
        this.newRecords = new HashMap<>();
        this.deletedRecords = new HashMap<>();
        this.lastSequenceNumber = lastSequenceNumber.deferred ? null : lastSequenceNumber.getLogSequenceNumber();
        this.localCreationTimestamp = System.currentTimeMillis();
    }

    /**
     * Each time an operation works on the tranaction we register it, this way
     * we are able to wait for every pending operation before completing the
     * transaction with a rollback or commit.
     */
    public void increaseRefcount() {
        refCount.incrementAndGet();
        // new Exception("START tx "+transactionId+" now "+refCount).printStackTrace();
    }

    public void decreaseRefCount() {
        // new Exception("END tx "+transactionId+" now "+refCount).printStackTrace();
        int res = refCount.decrementAndGet();
        if (res < 0) {
            LOG.log(Level.SEVERE, "transaction {0} "
                            + "on tablespace {1} "
                            + "has {2} pending activities",
                    new Object[]{transactionId, tableSpace, res});
            throw new IllegalStateException(String.format("transaction {0} "
                            + "on tablespace {1} "
                            + "has {2} pending activities", transactionId, tableSpace, res));

        }
//         new Exception("END tsx "+transactionId+" now "+res).printStackTrace();
    }

    public boolean hasPendingActivities() {
        return refCount.get() > 0;
    }

    public int getRefCount() {
        return refCount.get();
    }

    /**
     * Claims the right to complete this transaction, that is to write its COMMIT or its ROLLBACK to
     * the log. Only one completion can be written: a second one would be found by the replay of the
     * log after the transaction has already gone, and the replay would fail.
     * <p>
     * The claim is taken before checking {@link #hasPendingActivities()}, and a new statement checks
     * {@link #isCompletionClaimed()} after {@link #increaseRefcount()}: since both sides write their
     * own flag before reading the other one, at least one of them sees the other, so a statement
     * cannot slip in between the check and the completion.
     *
     * @return true if the caller now owns the completion, false if somebody else already owns it
     */
    public boolean claimCompletion() {
        return completionClaimed.compareAndSet(false, true);
    }

    /**
     * Gives back a claim taken with {@link #claimCompletion()}, to be used only when nothing has been
     * written to the log.
     */
    public void releaseCompletionClaim() {
        completionClaimed.set(false);
    }

    public boolean isCompletionClaimed() {
        return completionClaimed.get();
    }

    /**
     * Decides, irrevocably, that this transaction is going to be rolled back, and releases at once
     * every lock it holds, so that the transactions waiting for them can go on before the ROLLBACK
     * has been written. The caller must own the completion claim (see {@link #claimCompletion()}).
     * <p>
     * Releasing the locks before the ROLLBACK is written is safe only because the outcome can no
     * longer change: the changes of the transaction live only in its own buffers, never in the
     * tables, until its COMMIT is applied, so other transactions working on the records it had
     * locked see the committed data, which is exactly what they see once the ROLLBACK is applied.
     * From now on:
     * <ul>
     * <li>no statement of the transaction is accepted anymore;</li>
     * <li>a COMMIT is refused, since its changes are no longer protected by the locks (a COMMIT could
     * overwrite the changes that other transactions made in the meantime);</li>
     * <li>a ROLLBACK is accepted, also when the claim was given back without writing anything (for
     * instance when the activator could not get the tablespace lock in time), and the activator keeps
     * trying to roll the transaction back until it is gone.</li>
     * </ul>
     * Never applied to a COMMIT: the outcome of a COMMIT is uncertain until it is in the log (a
     * failure rolls it back), and its changes are applied to the tables only afterwards, so they must
     * stay protected by the locks until then.
     */
    public void decideRollback() {
        markRollbackDecided();
        releaseAllLocks();
    }

    /**
     * Records the decision of {@link #decideRollback()} without releasing the locks yet, for a caller
     * that gives the completion claim back before releasing them with {@link #releaseAllLocks()}, so
     * that the claim is not held while many locks are released. The caller must own the claim.
     * <p>
     * The decision must be recorded before the locks are released and before the claim is given
     * back, so that whoever sees the locks released or the claim given back also sees the decision.
     */
    public void markRollbackDecided() {
        rollbackDecided = true;
    }

    /**
     * Tells whether the rollback of this transaction has been decided, see {@link #decideRollback()}.
     */
    public boolean isRollbackDecided() {
        return rollbackDecided;
    }

    public void touch() {
        lastActivityTs = System.currentTimeMillis();
    }

    /**
     * The locks granted to this transaction by one lock manager.
     */
    private static final class HeldLocks {

        private final String name;
        private final boolean index;
        private final Map<Bytes, LockHandle> handles = new ConcurrentHashMap<>();

        private HeldLocks(String name, boolean index) {
            this.name = name;
            this.index = index;
        }
    }

    public LockHandle lookupLock(ILocalLockManager lockManager, Bytes key) {
        HeldLocks held = locks.get(lockManager);
        if (held == null) {
            return null;
        }
        return held.handles.get(key);
    }

    /**
     * Registers a lock granted to this transaction.
     *
     * @param lockManager the lock manager that granted the lock, the only one it can be released on
     * @param name the name of the table, or of the index, the lock manager belongs to
     * @param index true if the lock manager belongs to an index, false if it belongs to a table
     * @param key the locked key
     * @param handle the lock
     */
    public void registerLock(ILocalLockManager lockManager, String name, boolean index, Bytes key, LockHandle handle) {
        locks.computeIfAbsent(lockManager, m -> new HeldLocks(name, index)).handles.put(key, handle);
    }

    /**
     * Forgets a lock that the caller is about to release, for instance a read lock upgraded to a
     * write lock. The caller must release the lock only if this method returns true: otherwise
     * somebody else has already taken it out of this transaction to release it.
     */
    public boolean unregisterLock(ILocalLockManager lockManager, Bytes key, LockHandle handle) {
        HeldLocks held = locks.get(lockManager);
        return held != null && held.handles.remove(key, handle);
    }

    public synchronized void registerNewTable(Table table, CommitLogResult writeResult) {
        if (updateLastSequenceNumber(writeResult)) {
            return;
        }
        if (newTables == null){
            newTables = new HashMap<>();
        }

        newTables.put(table.name, table);
        if (droppedTables == null){
            droppedTables = new HashSet<>();
        }

        droppedTables.remove(table.name);
    }

    private boolean updateLastSequenceNumber(CommitLogResult writeResult) throws LogNotAvailableException {
        touch();
        if (writeResult.deferred) {
            deferredWrites.add(writeResult);
            return false;
        }
        LogSequenceNumber sequenceNumber = writeResult.getLogSequenceNumber();
        if (lastSequenceNumber != null && lastSequenceNumber.after(sequenceNumber)) {
            return true;
        }
        this.lastSequenceNumber = sequenceNumber;
        return false;
    }

    public synchronized void registerNewIndex(Index index, CommitLogResult writeResult) {
        if (updateLastSequenceNumber(writeResult)) {
            return;
        }
        if (newIndexes == null) {
            newIndexes = new HashMap<>();
        }
        newIndexes.put(index.name, index);
        if (droppedIndexes == null) {
            droppedIndexes = new HashSet<>();
        }
        droppedIndexes.remove(index.name);
    }

    public synchronized void registerInsertOnTable(String tableName, Bytes key, Bytes value, CommitLogResult writeResult) {
        if (updateLastSequenceNumber(writeResult)) {
            return;
        }

        Set<Bytes> deleted = deletedRecords.get(tableName);
        if (deleted != null) {
            boolean removed = deleted.remove(key);
            if (removed) {
                // special pattern:
                // DELETE - INSERT
                // it can be converted to an UPDATE in memory
                registerRecordUpdate(tableName, key, value, writeResult);
                return;
            }
        }

        Map<Bytes, Record> ll = newRecords.get(tableName);
        if (ll == null) {
            ll = new HashMap<>();
            newRecords.put(tableName, ll);
        }
        ll.put(key, new Record(key, value));

    }

    /**
     * Releases the locks granted to this transaction by the given lock manager.
     */
    public void releaseLocks(ILocalLockManager lockManager) {
        HeldLocks held = locks.remove(lockManager);
        if (held != null) {
            for (Map.Entry<Bytes, LockHandle> lock : held.handles.entrySet()) {
                // a lock is released only by whoever takes it out of the map, see releaseAllLocks
                if (held.handles.remove(lock.getKey(), lock.getValue())) {
                    lockManager.releaseLock(lock.getValue());
                }
            }
        }
    }

    /**
     * Releases every lock still held by this transaction, whatever lock manager granted it. Called
     * when the rollback of the transaction is decided (see {@link #decideRollback()}), and again once
     * its COMMIT or ROLLBACK has been applied: every table and index releases the locks of its own
     * lock manager first, so what is left then belongs to the lock manager of a table or an index
     * that has been disposed in the meantime (a scan can lock a record of a table whose DROP TABLE
     * has been validated but not yet applied, see TableSpaceManager.scan). Nobody can use such a lock
     * manager anymore except the statements still running on the disposed table, which are better
     * woken up than left waiting.
     * <p>
     * It can be called any number of times, also concurrently with the other methods releasing locks:
     * each lock is released only by the caller that removes it from the map, so a lock is never
     * released twice (LocalLockManager would throw IllegalMonitorStateException, and would decrement
     * the count of the holders of the key twice). The rollback is decided, or the completion already
     * in the log, so a failure here is only reported.
     */
    public void releaseAllLocks() {
        SystemInstrumentation.instrumentationPoint("transactionReleaseAllLocks");
        for (Map.Entry<ILocalLockManager, HeldLocks> entry : locks.entrySet()) {
            ILocalLockManager lockManager = entry.getKey();
            HeldLocks held = entry.getValue();
            for (Map.Entry<Bytes, LockHandle> lock : held.handles.entrySet()) {
                if (!held.handles.remove(lock.getKey(), lock.getValue())) {
                    continue;
                }
                try {
                    lockManager.releaseLock(lock.getValue());
                } catch (RuntimeException err) {
                    LOG.log(Level.SEVERE, "transaction " + transactionId + " on tablespace " + tableSpace
                            + ": cannot release a lock of " + (held.index ? "index " : "table ") + held.name, err);
                }
            }
        }
    }

    /**
     * Returns the locks held on the records of the table with the given name, or null if the
     * transaction has never locked any of them. For monitoring and tests only.
     */
    public Map<Bytes, LockHandle> getLocksOnTable(String tableName) {
        return getLocks(tableName, false);
    }

    /**
     * Returns the locks held on the values of the index with the given name, or null if the
     * transaction has never locked any of them. For monitoring and tests only.
     */
    public Map<Bytes, LockHandle> getLocksOnIndex(String indexName) {
        return getLocks(indexName, true);
    }

    private Map<Bytes, LockHandle> getLocks(String name, boolean index) {
        Map<Bytes, LockHandle> result = null;
        for (HeldLocks held : locks.values()) {
            if (held.index == index && held.name.equals(name)) {
                if (result == null) {
                    result = new HashMap<>();
                }
                result.putAll(held.handles);
            }
        }
        return result;
    }

    private boolean holdsLocks(String name, boolean index) {
        for (HeldLocks held : locks.values()) {
            // a read lock is released as soon as the record has been read, leaving the map empty
            if (held.index == index && held.name.equals(name) && !held.handles.isEmpty()) {
                return true;
            }
        }
        return false;
    }

    private static final Logger LOG = Logger.getLogger(Transaction.class.getName());

    /**
     * @param tableName
     * @param key
     * @param value     if null this is a DELETE
     */
    public synchronized boolean registerRecordUpdate(String tableName, Bytes key, Bytes value, CommitLogResult writeResult) {
        if (updateLastSequenceNumber(writeResult)) {
            // this return value is not important
            return false;
        }
        Map<Bytes, Record> newRecordsForTable = newRecords.get(tableName);
        if (newRecordsForTable != null && newRecordsForTable.containsKey(key)) {
            if (value == null) {
                newRecordsForTable.remove(key);
            } else {
                newRecordsForTable.put(key, new Record(key, value));
            }
            return true;
        } else {
            Map<Bytes, Record> ll = changedRecords.get(tableName);
            if (ll == null) {
                ll = new HashMap<>();
                changedRecords.put(tableName, ll);
            }
            if (value == null) {
                ll.remove(key);
            } else {
                ll.put(key, new Record(key, value));
            }
            return false;
        }
    }

    public synchronized void registerDeleteOnTable(String tableName, Bytes key, CommitLogResult writeResult) {
        if (!writeResult.deferred
                && lastSequenceNumber != null && lastSequenceNumber.after(writeResult.getLogSequenceNumber())) {
            return;
        }
        boolean wasANewRecord = registerRecordUpdate(tableName, key, null, writeResult);
        if (wasANewRecord) {
            // the record was never written to the table, no need to track the deletion
            return;
        }

        Set<Bytes> ll = deletedRecords.get(tableName);
        if (ll == null) {
            ll = new HashSet<>();
            deletedRecords.put(tableName, ll);
        }
        ll.add(key);
    }

    public boolean recordDeleted(String tableName, Bytes key) {
        Set<Bytes> deleted = deletedRecords.get(tableName);
        return deleted != null && deleted.contains(key);

    }

    public Record recordInserted(String tableName, Bytes key) {
        Map<Bytes, Record> inserted = newRecords.get(tableName);
        if (inserted == null) {
            return null;
        }
        return inserted.get(key);

    }

    public Record recordUpdated(String tableName, Bytes key) {
        Map<Bytes, Record> updated = changedRecords.get(tableName);
        if (updated == null) {
            return null;
        }
        return updated.get(key);

    }

    /**
     * Tells whether this transaction has inserted or updated records of the given table, changes that
     * are applied to the table, and to its indexes, only when the transaction commits.
     *
     * @param tableName the name of the table
     * @return true if the transaction holds pending inserts or updates on the table
     */
    public synchronized boolean hasNewOrChangedRecords(String tableName) {
        Map<Bytes, Record> inserted = newRecords.get(tableName);
        Map<Bytes, Record> updated = changedRecords.get(tableName);
        return (inserted != null && !inserted.isEmpty()) || (updated != null && !updated.isEmpty());
    }

    /**
     * Returns the version of a record that this transaction has inserted or changed, or null if the
     * transaction has not inserted it, nor changed it, or if it has deleted it.
     */
    public synchronized Record getNewOrChangedRecord(String tableName, Bytes key) {
        Map<Bytes, Record> inserted = newRecords.get(tableName);
        Record record = inserted != null ? inserted.get(key) : null;
        if (record != null) {
            return record;
        }
        Map<Bytes, Record> updated = changedRecords.get(tableName);
        return updated != null ? updated.get(key) : null;
    }

    /**
     * The values of a unique index that the statements of this transaction gave to records, in both
     * directions.
     */
    private static final class UniqueIndexValues {

        final Map<Bytes, Set<Bytes>> recordsByValue = new HashMap<>();
        final Map<Bytes, Set<Bytes>> valuesByRecord = new HashMap<>();
    }

    /**
     * Remembers that a statement of this transaction gives a record a value of a unique index. The
     * records of a transaction reach the indexes only when it commits, so the check of a unique index
     * inside the transaction looks up here the records of the transaction that may hold the value
     * (see {@link #getRecordsGivenUniqueIndexValue}), instead of looking at every record that the
     * transaction has inserted or changed.
     * <p>
     * It is a hint, to be checked against the version of the record in the transaction: it is
     * registered before the record is written, and it stays if the statement then fails, or if the
     * record is later changed again or deleted. Whoever finds that the record does not hold the value
     * forgets it (see {@link #forgetUniqueIndexValue}), so that what is remembered is bounded by the
     * values that the statements of the transaction tried to give: a statement that failed may leave
     * the hint of a value for a record that it never wrote, which is harmless, since every hint is
     * checked.
     * </p>
     */
    public synchronized void registerUniqueIndexValue(String indexName, Bytes indexKey, Bytes primaryKey) {
        UniqueIndexValues values = uniqueIndexValues.computeIfAbsent(indexName, (name) -> new UniqueIndexValues());
        values.recordsByValue.computeIfAbsent(indexKey, (k) -> new HashSet<>(1)).add(primaryKey);
        values.valuesByRecord.computeIfAbsent(primaryKey, (k) -> new HashSet<>(1)).add(indexKey);
    }

    /**
     * Forgets that a record was given a value of a unique index, once it is known that it does not
     * hold it, see {@link #registerUniqueIndexValue}.
     */
    public synchronized void forgetUniqueIndexValue(String indexName, Bytes indexKey, Bytes primaryKey) {
        UniqueIndexValues values = uniqueIndexValues.get(indexName);
        if (values == null) {
            return;
        }
        Set<Bytes> records = values.recordsByValue.get(indexKey);
        if (records != null && records.remove(primaryKey) && records.isEmpty()) {
            values.recordsByValue.remove(indexKey);
        }
        Set<Bytes> given = values.valuesByRecord.get(primaryKey);
        if (given != null && given.remove(indexKey) && given.isEmpty()) {
            values.valuesByRecord.remove(primaryKey);
        }
    }

    /**
     * Returns the records to which the statements of this transaction gave the value of a unique
     * index, and which may still hold it, see {@link #registerUniqueIndexValue}.
     */
    public synchronized List<Bytes> getRecordsGivenUniqueIndexValue(String indexName, Bytes indexKey) {
        UniqueIndexValues values = uniqueIndexValues.get(indexName);
        Set<Bytes> records = values != null ? values.recordsByValue.get(indexKey) : null;
        return records != null ? new ArrayList<>(records) : Collections.emptyList();
    }

    /**
     * Returns the values of a unique index that the statements of this transaction gave to a record,
     * and which it may still hold, see {@link #registerUniqueIndexValue}.
     */
    public synchronized List<Bytes> getUniqueIndexValuesGivenTo(String indexName, Bytes primaryKey) {
        UniqueIndexValues values = uniqueIndexValues.get(indexName);
        Set<Bytes> given = values != null ? values.valuesByRecord.get(primaryKey) : null;
        return given != null ? new ArrayList<>(given) : Collections.emptyList();
    }

    public Collection<Record> getNewRecordsForTable(String tableName) {
        Map<Bytes, Record> inserted = newRecords.get(tableName);
        if (inserted == null || inserted.isEmpty()) {
            return null;
        } else {
            return inserted.values();
        }
    }

    @Override
    public String toString() {
        return "Transaction{" + "transactionId=" + transactionId + ", tableSpace=" + tableSpace
                + ", refcount " + refCount + ", locks=" + locks.size() + ", changedRecords=" + changedRecords.size()
                + ", newRecords=" + newRecords.size()
                + ", deletedRecords=" + deletedRecords.size()
                + ", newTables=" + newTables
                + ", newIndexes=" + newIndexes + '}';
    }

    public synchronized void registerDropTable(String tableName, CommitLogResult writeResult) {
        if (updateLastSequenceNumber(writeResult)) {
            return;
        }
        // a table created by this transaction stays among the new tables, see newTables
        if (droppedTables == null) {
            droppedTables = new HashSet<>();
        }
        droppedTables.add(tableName);
    }

    public synchronized void registerDropIndex(String indexName, CommitLogResult writeResult) {
        if (updateLastSequenceNumber(writeResult)) {
            return;
        }
        // an index created by this transaction stays among the new indexes, see newTables
        if (droppedIndexes == null) {
            droppedIndexes = new HashSet<>();
        }
        droppedIndexes.add(indexName);
    }

    // The readers below are synchronized like the writers: the validations of the statements of other
    // transactions call them, sometimes without the tablespace lock (scans), while this transaction
    // registers its changes.

    /**
     * Tells whether this transaction has dropped the table with the given name, including a table it
     * had created.
     */
    public synchronized boolean isTableDropped(String tableName) {
        return droppedTables != null && droppedTables.contains(tableName);
    }

    /**
     * Tells whether this transaction has dropped at least one index (an index dropped and then created
     * again by the transaction still counts).
     */
    public synchronized boolean hasDroppedIndexes() {
        return droppedIndexes != null && !droppedIndexes.isEmpty();
    }

    /**
     * Tells whether this transaction has dropped the index with the given name, including an index
     * it had created.
     */
    public synchronized boolean isIndexDropped(String indexName) {
        return droppedIndexes != null && droppedIndexes.contains(indexName);
    }

    public byte[] serialize() {
        VisibleByteArrayOutputStream oo = new VisibleByteArrayOutputStream(1024);
        try (ExtendedDataOutputStream ooo = new ExtendedDataOutputStream(oo)) {
            serialize(ooo);
        } catch (IOException impossible) {
            throw new HerdDBInternalException(impossible);
        }
        return oo.toByteArray();
    }

    public synchronized void serialize(ExtendedDataOutputStream out) throws IOException {
        out.writeVLong(1); // version
        out.writeVLong(0); // flags for future implementations
        out.writeZLong(transactionId);
        if (lastSequenceNumber != null) {
            out.writeZLong(lastSequenceNumber.ledgerId);
            out.writeZLong(lastSequenceNumber.offset);
        } else {
            out.writeZLong(0);
            out.writeZLong(0);
        }
        out.writeVInt(changedRecords.size());
        for (Map.Entry<String, Map<Bytes, Record>> table : changedRecords.entrySet()) {
            out.writeUTF(table.getKey());
            out.writeVInt(table.getValue().size());
            for (Record r : table.getValue().values()) {
                out.writeArray(r.key);
                out.writeArray(r.value);
            }
        }
        out.writeVInt(newRecords.size());
        for (Map.Entry<String, Map<Bytes, Record>> table : newRecords.entrySet()) {
            out.writeUTF(table.getKey());
            out.writeVInt(table.getValue().size());
            for (Record r : table.getValue().values()) {
                out.writeArray(r.key);
                out.writeArray(r.value);
            }
        }
        out.writeVInt(deletedRecords.size());
        for (Map.Entry<String, Set<Bytes>> table : deletedRecords.entrySet()) {
            out.writeUTF(table.getKey());
            out.writeVInt(table.getValue().size());
            for (Bytes key : table.getValue()) {
                out.writeArray(key);
            }
        }
        if (newTables == null) {
            out.writeVInt(0);
        } else {
            out.writeVInt(newTables.size());
            for (Table table : newTables.values()) {
                out.writeArray(table.serialize());
            }
        }
        if (droppedTables == null) {
            out.writeVInt(0);
        } else {
            out.writeVInt(droppedTables.size());
            for (String table : droppedTables) {
                out.writeUTF(table);
            }
        }
        if (newIndexes == null) {
            out.writeVInt(0);
        } else {
            out.writeVInt(newIndexes.size());
            for (Index index : newIndexes.values()) {
                out.writeArray(index.serialize());
            }
        }
        if (droppedIndexes == null) {
            out.writeVInt(0);
        } else {
            out.writeVInt(droppedIndexes.size());
            for (String index : droppedIndexes) {
                out.writeUTF(index);
            }
        }

    }

    public static Transaction deserialize(String tableSpace, byte[] buf) {
        try {
            return deserialize(tableSpace, new ExtendedDataInputStream(new SimpleByteArrayInputStream(buf)));
        } catch (IOException err) {
            throw new HerdDBInternalException(err);
        }
    }

    public static Transaction deserialize(String tableSpace, ExtendedDataInputStream in) throws IOException {
        long version = in.readVLong(); // version
        long flags = in.readVLong(); // flags for future implementations
        if (version != 1 || flags != 0) {
            throw new IOException("corrupted transaction file");
        }
        long id = in.readZLong();
        long ledgerId = in.readZLong();
        long offset = in.readZLong();
        LogSequenceNumber lastSequenceNumber = new LogSequenceNumber(ledgerId, offset);
        Transaction t = new Transaction(id, tableSpace, new CommitLogResult(lastSequenceNumber, false, true));
        int size = in.readVInt();
        for (int i = 0; i < size; i++) {
            String table = in.readUTF();
            int numRecords = in.readVInt();
            Map<Bytes, Record> records = new HashMap<>();
            for (int k = 0; k < numRecords; k++) {
                byte[] key = in.readArray();
                byte[] value = in.readArray();
                Bytes bKey = Bytes.from_array(key);
                Record record = new Record(bKey, Bytes.from_array(value));
                records.put(bKey, record);
            }
            t.changedRecords.put(table, records);
        }
        size = in.readVInt();
        for (int i = 0; i < size; i++) {
            String table = in.readUTF();
            int numRecords = in.readVInt();
            Map<Bytes, Record> records = new HashMap<>();
            for (int k = 0; k < numRecords; k++) {
                byte[] key = in.readArray();
                byte[] value = in.readArray();
                Bytes bKey = Bytes.from_array(key);
                Record record = new Record(bKey, Bytes.from_array(value));
                records.put(bKey, record);
            }
            t.newRecords.put(table, records);
        }
        size = in.readVInt();
        for (int i = 0; i < size; i++) {
            String table = in.readUTF();
            int numRecords = in.readVInt();
            Set<Bytes> records = new HashSet<>();
            for (int k = 0; k < numRecords; k++) {
                byte[] key = in.readArray();
                records.add(Bytes.from_array(key));
            }
            t.deletedRecords.put(table, records);
        }

        size = in.readVInt();
        if (size > 0) {
            t.newTables = new HashMap<>();
            for (int i = 0; i < size; i++) {
                byte[] data = in.readArray();
                Table table = Table.deserialize(data);
                t.newTables.put(table.name, table);
            }
        }

        size = in.readVInt();
        if (size > 0) {
            t.droppedTables = new HashSet<>();
            for (int i = 0; i < size; i++) {
                t.droppedTables.add(in.readUTF());
            }
        }
        size = in.readVInt();
        if (size > 0) {
            t.newIndexes = new HashMap<>();
            for (int i = 0; i < size; i++) {
                byte[] data = in.readArray();
                Index index = Index.deserialize(data);
                t.newIndexes.put(index.name, index);
            }
        }

        size = in.readVInt();
        if (size > 0) {
            t.droppedIndexes = new HashSet<>();
            for (int i = 0; i < size; i++) {
                t.droppedIndexes.add(in.readUTF());
            }
        }
        return t;

    }

    public void releaseLockOnKey(ILocalLockManager lockManager, Bytes key) {
        HeldLocks held = locks.get(lockManager);
        if (held != null) {
            LockHandle lock = held.handles.remove(key);
            if (lock != null) {
                lockManager.releaseLock(lock);
            }
        }
    }

    /**
     * Tells whether this transaction has created the given table, whether or not it dropped it
     * afterwards. The table is compared by uuid, not only by name: a log written by an older release
     * may hold, while the transaction is pending, a non-transactional DROP TABLE of the table it
     * created followed by another CREATE TABLE with the same name, which is a different table.
     */
    public synchronized boolean isNewTable(Table table) {
        Table created = newTables != null ? newTables.get(table.name) : null;
        return created != null && created.uuid.equals(table.uuid);
    }

    /**
     * Tells whether this transaction has created the given index, whether or not it dropped it
     * afterwards. The index is compared by uuid, not only by name: a log written by an older release
     * may hold, while the transaction is pending, a non-transactional DROP INDEX of the index it
     * created followed by another CREATE INDEX with the same name, which is a different index.
     */
    public synchronized boolean isNewIndex(Index index) {
        Index created = newIndexes != null ? newIndexes.get(index.name) : null;
        return created != null && created.uuid.equals(index.uuid);
    }

    /**
     * Tells whether this transaction has created or dropped any table or index. The apply of its
     * COMMIT or ROLLBACK may then dispose of tables and indexes and writes the tablespace metadata.
     */
    public synchronized boolean hasSchemaChanges() {
        return (newTables != null && !newTables.isEmpty())
                || (newIndexes != null && !newIndexes.isEmpty())
                || (droppedTables != null && !droppedTables.isEmpty())
                || (droppedIndexes != null && !droppedIndexes.isEmpty());
    }

    /**
     * Tells whether this transaction has created any table or index, including those it created and
     * then dropped, which stay among its new ones. The apply of its ROLLBACK disposes of them.
     */
    public synchronized boolean hasNewTablesOrIndexes() {
        return (newTables != null && !newTables.isEmpty())
                || (newIndexes != null && !newIndexes.isEmpty());
    }

    /**
     * Tells whether this transaction has dropped any table or index. The apply of its COMMIT
     * disposes of them.
     */
    public synchronized boolean hasDroppedTablesOrIndexes() {
        return (droppedTables != null && !droppedTables.isEmpty())
                || (droppedIndexes != null && !droppedIndexes.isEmpty());
    }

    /**
     * Forgets a table that has been disposed of. The drop of a table by this transaction names the
     * table only, so once the table is gone a COMMIT would otherwise dispose of whatever table is
     * later created with the same name. If this transaction created the table (same uuid) it forgets
     * that too: a checkpoint would otherwise store the table among the new ones of this transaction,
     * and the transaction restored from it would boot again a table that no longer exists.
     */
    public synchronized void forgetDisposedTable(Table table) {
        if (droppedTables != null) {
            droppedTables.remove(table.name);
        }
        if (isNewTable(table)) {
            newTables.remove(table.name);
        }
    }

    /**
     * Forgets an index that has been disposed of, see {@link #forgetDisposedTable(Table)}.
     */
    public synchronized void forgetDisposedIndex(Index index) {
        if (droppedIndexes != null) {
            droppedIndexes.remove(index.name);
        }
        if (isNewIndex(index)) {
            newIndexes.remove(index.name);
        }
    }

    /**
     * Tells whether this transaction holds any change, or any lock, on the given table.
     * <p>
     * Every kind of change is considered, not only the locks: the locks of a transaction are not
     * rebuilt when the log is replayed, so a check that relied on them would not see a transaction
     * that only updated records of the table.
     *
     * @param name the name of the table
     * @return true if the transaction is working on the table
     */
    public synchronized boolean isOnTable(String name) {
        return holdsLocks(name, false)
                || newRecords.containsKey(name)
                || changedRecords.containsKey(name)
                || deletedRecords.containsKey(name)
                || (newIndexes != null && newIndexes.values().stream().anyMatch(index -> index.table.equals(name)))
                || (droppedTables != null && droppedTables.contains(name))
                || (newTables != null && newTables.containsKey(name));
    }

    /**
     * Tells whether this transaction holds any lock on the values of the given index, or has created
     * or dropped it.
     *
     * @param indexName the name of the index
     * @return true if the transaction is working on the index
     */
    public synchronized boolean isOnIndex(String indexName) {
        return holdsLocks(indexName, true)
                || (newIndexes != null && newIndexes.containsKey(indexName))
                || (droppedIndexes != null && droppedIndexes.contains(indexName));
    }

    /* Visible for testing */
    public void sync() throws LogNotAvailableException {
        touch();
        // wait for all writes to be synch to log
        for (CommitLogResult result : deferredWrites) {
            LogSequenceNumber number = result.getLogSequenceNumber();
            if (lastSequenceNumber == null || number.after(lastSequenceNumber)) {
                lastSequenceNumber = number;
            }
        }
    }

    public void sync(LogSequenceNumber sequenceNumber) throws LogNotAvailableException {
        sync();
        /* Check that given transaction position isn't smaller than last seen sequence number */
        if (lastSequenceNumber != null && !sequenceNumber.after(lastSequenceNumber)) {
            throw new IllegalStateException("Corrupted transaction, syncing on a position smaller ("
                    + sequenceNumber + ") than transaction last sequence number (" + lastSequenceNumber + ")");
        }
        lastSequenceNumber = sequenceNumber;
    }

    public boolean isAbandoned(long timestamp) {
        return lastActivityTs < timestamp;
    }

}
