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

package herddb.model.planner;

import herddb.core.AbstractIndexManager;
import herddb.core.AbstractTableManager;
import herddb.core.TableManager;
import herddb.core.TableSpaceManager;
import herddb.index.PrimaryIndexSeek;
import herddb.model.ConstValueRecordFunction;
import herddb.model.DMLStatement;
import herddb.model.DMLStatementExecutionResult;
import herddb.model.ForeignKeyDef;
import herddb.model.OutcomeUnknownException;
import herddb.model.Predicate;
import herddb.model.RecordFunction;
import herddb.model.Statement;
import herddb.model.StatementEvaluationContext;
import herddb.model.StatementExecutionException;
import herddb.model.StatementExecutionResult;
import herddb.model.Table;
import herddb.model.TableSpaceFailedException;
import herddb.model.TransactionContext;
import herddb.model.commands.BeginTransactionStatement;
import herddb.model.commands.CommitTransactionStatement;
import herddb.model.commands.DeleteStatement;
import herddb.model.commands.InsertStatement;
import herddb.model.commands.RollbackTransactionStatement;
import herddb.model.commands.UpdateStatement;
import herddb.sql.SQLRecordKeyFunction;
import herddb.utils.Bytes;
import herddb.utils.Futures;
import herddb.utils.SystemInstrumentation;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Runs the statements into which a planned INSERT, UPDATE, DELETE or REPLACE splits, one or two for
 * each record, one after the other.
 * <p>
 * Outside of any transaction, several statements run inside an internal transaction, BEGIN, the
 * statements, COMMIT, so that the planned statement takes effect as a whole or not at all. Run one
 * by one, each would be committed to the log by itself: a failure in the middle, a constraint
 * violation or a tablespace refusing writes, would leave the first ones applied, and a client that
 * retries a refused statement would apply them twice.
 * <ul>
 * <li>A failure before the COMMIT has been written rolls the transaction back, and the planned
 * statement has had no effect: an error that tells that the tablespace has failed is a refusal (see
 * {@link TableSpaceFailedException}), which clients retry, even if the tablespace failed after
 * writing some of the statements to the log, since the transaction is never committed. If the
 * ROLLBACK cannot be written, the transaction never completes in the log and it is rolled back when
 * a leader starts.</li>
 * <li>A COMMIT whose outcome is unknown (see {@link OutcomeUnknownException}) is reported as it
 * is.</li>
 * <li>An unexpected failure after a COMMIT that succeeded is reported as an
 * {@link OutcomeUnknownException} too: the statement has taken effect, and must not be run
 * again.</li>
 * </ul>
 * The transaction is an ordinary one: its records stay locked until it completes, the checks of
 * unique indexes and foreign keys see its earlier changes, and followers and the change data
 * capture see an ordinary transaction in the log.
 * <p>
 * Since the records stay locked until the COMMIT, two such statements changing the same records
 * in a different order (an UPSERT of the keys 1 to 8 and one of the keys 8 to 1) would each wait
 * for a record locked by the other until the lock timed out. The statements of an internal
 * transaction are therefore run in the order of the table and of the primary key of the record each
 * one changes, as serialized, which is how the locks on records are keyed: two internal
 * transactions then take the locks on the records that they both change in the same order. The
 * order is stable, so the statements changing the same record keep their relative order (an UPSERT
 * of the same key twice), and each of them sees the record as it would have in the original order;
 * the update count, and the key and the new value returned are those of the original order. When
 * several of the statements would fail, the failure reported may be that of another statement than
 * in the original order.
 * <p>
 * The order matters when whether a statement succeeds, or what it does, depends on records other
 * than its own. In the cases known to depend on it the statements keep their own order (see
 * {@link #lockOrder}):
 * <ul>
 * <li>when the key of one of them is not known before it runs, as a key given by an auto
 * increment;</li>
 * <li>when the table has a unique index, whose checks look at the other records holding a value:
 * an UPDATE of the primary key, a DELETE of the old key and an INSERT of the new one for each
 * record, would insert a record before deleting the one that holds its values, and a statement
 * taking a value away from a record and giving it to another one could fail;</li>
 * <li>when a foreign key referencing the table, from any table, the table itself included, has an
 * action (ON DELETE or ON UPDATE CASCADE or SET NULL): the action changes the records that reference
 * the record, and the checks of the other foreign keys see those changes; a record referencing two
 * records of the table, one through a foreign key ON DELETE CASCADE and the other through one with
 * no action, prevents the DELETE of the second record only until the DELETE of the first one
 * deletes it;</li>
 * <li>when a chain of foreign keys leads from the table back to itself, where a record may have to
 * be written before the one that references it.</li>
 * </ul>
 * On those tables two such statements changing the same records in a different order can still
 * wait for each other until the lock wait times out. The sort orders only the locks on the records
 * that the statements change: the checks of foreign keys take read locks, kept until the COMMIT, on
 * the records that a record references and, for a foreign key with no action, on the records
 * referencing a record being deleted or changed, and those are not ordered. A statement changing
 * child records and one changing their parent records (an INSERT of children referencing the
 * parents 2 and 1, and an UPSERT of the parents 1 and 2) can still wait for each other until the
 * lock wait times out.
 * </p>
 * <p>
 * A known limit of the checks of unique indexes inside a transaction, internal or of a client: the
 * lock on a value of a unique index is re-entrant within a transaction, so two statements of the
 * same transaction running concurrently can both give the same value, each to a different record,
 * each of them not seeing the record of the other one, which is not written yet.
 * </p>
 * <p>
 * A single statement runs as it is, atomic by itself, with no further entry in the log and no
 * further lock. Inside a transaction of the client the statements join that transaction.
 * </p>
 */
final class DMLStatementSequence {

    private static final Logger LOG = Logger.getLogger(DMLStatementSequence.class.getName());

    /**
     * Reached before each statement is run, for the tests.
     */
    static final String BEFORE_STATEMENT_INSTRUMENTATION_POINT = "DMLStatementSequence.beforeStatement";
    /**
     * Reached once the BEGIN of the internal transaction has completed, whether it succeeded or
     * failed, before its statements are run, for the tests.
     */
    static final String BEGIN_INSTRUMENTATION_POINT = "DMLStatementSequence.begun";
    /**
     * Reached once the COMMIT of the internal transaction has completed, whether it succeeded or
     * failed, for the tests.
     */
    static final String COMMIT_INSTRUMENTATION_POINT = "DMLStatementSequence.committed";
    /**
     * Reached once the ROLLBACK of the internal transaction has completed, whether it succeeded or
     * failed, for the tests.
     */
    static final String ROLLBACK_INSTRUMENTATION_POINT = "DMLStatementSequence.rolledBack";

    private DMLStatementSequence() {
    }

    /**
     * Runs the statements.
     *
     * @param transactionContext the transaction of the client, or no transaction, or
     * {@link TransactionContext#AUTOTRANSACTION_ID} to start one with the first statement
     * @return the result of the planned statement: the sum of the update counts, and the key and the
     * new value given by the last statement if returnValues is set
     */
    static CompletableFuture<StatementExecutionResult> execute(TableSpaceManager tableSpaceManager, List<DMLStatement> statements,
            TransactionContext transactionContext, StatementEvaluationContext context, boolean returnValues) {
        if (statements.isEmpty()) {
            return CompletableFuture.completedFuture(new DMLStatementExecutionResult(transactionContext.transactionId, 0, null, null));
        }
        if (statements.size() == 1) {
            return executeStatement(tableSpaceManager, statements.get(0), context, transactionContext);
        }
        if (transactionContext.transactionId == TransactionContext.NOTRANSACTION_ID) {
            return executeInInternalTransaction(tableSpaceManager, statements, lockOrder(tableSpaceManager, statements, context),
                    context, returnValues);
        }
        return executeInSequence(tableSpaceManager, statements, null, transactionContext.transactionId, context, returnValues);
    }

    /**
     * Returns the order in which to run the statements of an internal transaction so that it locks
     * records in the order of their table and primary key, or null to run them in their own order.
     * <p>
     * Every statement must change a single record whose primary key is known before it runs: an
     * INSERT with a constant key, as built by {@link InsertOp} and {@link ReplaceOp}, or an UPDATE or
     * DELETE seeking a constant primary key, as built by {@link UpdateOp}, {@link DeleteOp} and
     * {@link ReplaceOp}. The sort orders the locks on the records that the statements change, one
     * record each; the read locks that the checks of foreign keys take on other records are not
     * ordered. Whether a statement succeeds, as an INSERT of a key that exists already, depends on
     * the statements changing the same record, which keep their order. Otherwise the statements keep
     * their order: a key given by an auto increment, a statement of another kind, a key whose
     * evaluation fails, which then fails the statement in its turn as before.
     * </p>
     * <p>
     * The statements also keep their order when a table has a unique index, is referenced by a
     * foreign key with an action, or is in a chain of foreign keys leading back to itself (see
     * {@link #canSortByPrimaryKey}): the checks of a unique index and of a foreign key, and the
     * actions of foreign keys, look at or change other records, so a statement that succeeds in its
     * own order could fail in another one. An UPDATE of the primary key, for instance, becomes a
     * DELETE of the old key and an INSERT of the new one, which in the order of the keys could be
     * inserted before the record holding its values of a unique index is deleted.
     * </p>
     */
    private static int[] lockOrder(TableSpaceManager tableSpaceManager, List<DMLStatement> statements, StatementEvaluationContext context) {
        int size = statements.size();
        String[] tables = new String[size];
        Bytes[] keys = new Bytes[size];
        Map<String, Boolean> sortable = new HashMap<>();
        for (int i = 0; i < size; i++) {
            DMLStatement statement = statements.get(i);
            String tableName = statement.getTable();
            boolean ordered = sortable.computeIfAbsent(tableName, (name) -> canSortByPrimaryKey(tableSpaceManager, name));
            if (!ordered) {
                return null;
            }
            Bytes key = primaryKeyOf(statement, context);
            if (key == null) {
                return null;
            }
            tables[i] = tableName;
            keys[i] = key;
        }
        Integer[] order = new Integer[size];
        for (int i = 0; i < size; i++) {
            order[i] = i;
        }
        // stable: the statements on the same record keep their order
        Arrays.sort(order, (a, b) -> {
            int byTable = tables[a].compareTo(tables[b]);
            return byTable != 0 ? byTable : keys[a].compareTo(keys[b]);
        });
        int[] result = new int[size];
        for (int i = 0; i < size; i++) {
            result[i] = order[i];
        }
        return result;
    }

    /**
     * Tells whether the statements on a table can be run in the order of their primary key: the
     * table has no unique index, no foreign key referencing it has an action (CASCADE or SET NULL,
     * on DELETE or on UPDATE), and no chain of foreign keys leads from the table back to itself.
     * <p>
     * It runs for every statement changing several records outside of a transaction, so it looks
     * only at the tables that reference the table, as the table manager keeps them for the checks of
     * foreign keys: none in a tablespace without foreign keys. The caller holds the tablespace read
     * lock, so no DDL statement changes them meanwhile.
     * </p>
     */
    private static boolean canSortByPrimaryKey(TableSpaceManager tableSpaceManager, String tableName) {
        AbstractTableManager tableManager = tableSpaceManager.getTableManager(tableName);
        if (!(tableManager instanceof TableManager)) {
            return false;
        }
        Map<String, AbstractIndexManager> indexes = tableSpaceManager.getIndexesOnTable(tableName);
        if (indexes != null) {
            for (AbstractIndexManager index : indexes.values()) {
                if (index.isUnique()) {
                    return false;
                }
            }
        }
        Table table = tableManager.getTable();
        Table[] children = ((TableManager) tableManager).getChildrenTables();
        if (children == null) {
            // nothing references the table: no foreign key acts on it, and no chain leads back to it
            return true;
        }
        for (Table child : children) {
            if (child.foreignKeys == null) {
                continue;
            }
            for (ForeignKeyDef foreignKey : child.foreignKeys) {
                if (foreignKey.parentTableId.equals(table.uuid)
                        && (foreignKey.onDeleteAction != ForeignKeyDef.ACTION_NO_ACTION
                        || foreignKey.onUpdateAction != ForeignKeyDef.ACTION_NO_ACTION)) {
                    return false;
                }
            }
        }
        if (table.foreignKeys == null || table.foreignKeys.length == 0) {
            // the table references no table, so no chain of foreign keys leads back to it
            return true;
        }
        return !isInForeignKeyCycle(tableSpaceManager, table, children);
    }

    /**
     * Tells whether a table references itself through foreign keys, directly or through other
     * tables: following the tables that reference it, then the tables that reference those, and so
     * on, leads back to it. If a table found on the way cannot be told for sure, it answers true,
     * which only keeps the order of the statements.
     *
     * @param children the tables that reference the table
     */
    private static boolean isInForeignKeyCycle(TableSpaceManager tableSpaceManager, Table table, Table[] children) {
        Set<String> visited = new HashSet<>();
        Deque<Table[]> pending = new ArrayDeque<>();
        pending.add(children);
        while (!pending.isEmpty()) {
            for (Table child : pending.poll()) {
                if (child.uuid.equals(table.uuid)) {
                    return true;
                }
                if (!visited.add(child.uuid)) {
                    continue;
                }
                AbstractTableManager childManager = tableSpaceManager.getTableManager(child.name);
                if (childManager == null) {
                    // dropped since the list was built
                    continue;
                }
                if (!(childManager instanceof TableManager) || !childManager.getTable().uuid.equals(child.uuid)) {
                    return true;
                }
                Table[] grandChildren = ((TableManager) childManager).getChildrenTables();
                if (grandChildren != null) {
                    pending.add(grandChildren);
                }
            }
        }
        return false;
    }

    /**
     * Returns the primary key of the only record that a statement can change, or null if it is not
     * known before the statement runs.
     */
    private static Bytes primaryKeyOf(DMLStatement statement, StatementEvaluationContext context) {
        RecordFunction keyFunction;
        if (statement instanceof InsertStatement) {
            keyFunction = ((InsertStatement) statement).getKeyFunction();
            if (keyFunction instanceof SQLRecordKeyFunction && ((SQLRecordKeyFunction) keyFunction).isFullPrimaryKey()) {
                try {
                    // the key of a new record, computed again when the statement runs
                    return Bytes.from_array(keyFunction.computeNewValue(null, context, null));
                } catch (RuntimeException error) {
                    return null;
                }
            }
        } else if (statement instanceof UpdateStatement || statement instanceof DeleteStatement) {
            Predicate predicate = statement instanceof UpdateStatement
                    ? ((UpdateStatement) statement).getPredicate()
                    : ((DeleteStatement) statement).getPredicate();
            if (!(predicate.getIndexOperation() instanceof PrimaryIndexSeek)) {
                return null;
            }
            keyFunction = ((PrimaryIndexSeek) predicate.getIndexOperation()).value;
        } else {
            return null;
        }
        if (keyFunction instanceof ConstValueRecordFunction) {
            return Bytes.from_array(keyFunction.computeNewValue(null, context, null));
        }
        return null;
    }

    /**
     * Runs the statements one after the other, each in the transaction returned by the previous
     * one, and stops at the first failure.
     * <p>
     * A statement may complete before its future is returned, as it always does when the
     * tablespace runs statements on the calling thread: the next one is then run by the same loop,
     * not from the completion of the previous one, which would nest one call for each statement and
     * exhaust the stack on a statement changing many records.
     * </p>
     *
     * @param order the order in which to run the statements, see {@link #lockOrder}, or null for
     * their own order; the key and the new value returned are those of the last statement of the
     * list in any case
     */
    private static CompletableFuture<StatementExecutionResult> executeInSequence(TableSpaceManager tableSpaceManager,
            List<DMLStatement> statements, int[] order, long transactionId, StatementEvaluationContext context, boolean returnValues) {
        CompletableFuture<StatementExecutionResult> finalResult = new CompletableFuture<>();
        int last = statements.size() - 1;
        class Sequence {
            private int updateCount;
            private Bytes lastKey;
            private Bytes lastNewValue;

            /**
             * Runs the statements from the given one on. Never throws: an unexpected failure, which
             * a callback of a future would swallow, completes the planned statement, so that its
             * internal transaction is rolled back and its locks released.
             */
            void run(int first, long firstTransactionId) {
                try {
                    int current = first;
                    long currentTransactionId = firstTransactionId;
                    while (true) {
                        int index = order == null ? current : order[current];
                        SystemInstrumentation.instrumentationPoint(BEFORE_STATEMENT_INSTRUMENTATION_POINT);
                        CompletableFuture<StatementExecutionResult> future = executeStatement(tableSpaceManager, statements.get(index),
                                context, new TransactionContext(currentTransactionId));
                        if (!future.isDone()) {
                            int next = current + 1;
                            future.whenComplete((result, error) -> {
                                if (accept(index, next, result, error)) {
                                    run(next, result.transactionId);
                                }
                            });
                            return;
                        }
                        StatementExecutionResult result;
                        Throwable error;
                        try {
                            result = future.join();
                            error = null;
                        } catch (Throwable failure) {
                            result = null;
                            error = failure;
                        }
                        if (!accept(index, current + 1, result, error)) {
                            return;
                        }
                        current++;
                        currentTransactionId = result.transactionId;
                    }
                } catch (Throwable unexpected) {
                    stopNodeIfFatal(tableSpaceManager, unexpected);
                    finalResult.completeExceptionally(unexpected);
                }
            }

            /**
             * Accounts for the result of a statement.
             *
             * @return true if the next statement is to be run, false if the sequence has completed
             */
            boolean accept(int index, int next, StatementExecutionResult result, Throwable error) {
                try {
                    if (error != null) {
                        finalResult.completeExceptionally(unwrap(error));
                        return false;
                    }
                    DMLStatementExecutionResult dml = (DMLStatementExecutionResult) result;
                    updateCount += dml.getUpdateCount();
                    if (returnValues && index == last) {
                        lastKey = dml.getKey();
                        lastNewValue = dml.getNewvalue();
                    }
                    if (next == statements.size()) {
                        finalResult.complete(new DMLStatementExecutionResult(result.transactionId, updateCount,
                                lastKey, lastNewValue));
                        return false;
                    }
                    return true;
                } catch (Throwable unexpected) {
                    // the planned statement must complete, which releases its locks
                    stopNodeIfFatal(tableSpaceManager, unexpected);
                    finalResult.completeExceptionally(unexpected);
                    return false;
                }
            }
        }
        new Sequence().run(0, transactionId);
        return finalResult;
    }

    private static CompletableFuture<StatementExecutionResult> executeInInternalTransaction(TableSpaceManager tableSpaceManager,
            List<DMLStatement> statements, int[] order, StatementEvaluationContext context, boolean returnValues) {
        String tableSpace = tableSpaceManager.getTableSpaceName();
        CompletableFuture<StatementExecutionResult> finalResult = new CompletableFuture<>();
        executeStatement(tableSpaceManager, new BeginTransactionStatement(tableSpace), context, TransactionContext.NO_TRANSACTION)
                .whenComplete((begin, beginError) -> {
                    try {
                        SystemInstrumentation.instrumentationPoint(BEGIN_INSTRUMENTATION_POINT);
                        if (beginError != null) {
                            // nothing to roll back: the BEGIN alone has no effect, even if it is in the log
                            finalResult.completeExceptionally(noEffectError(tableSpaceManager, unwrap(beginError)));
                            return;
                        }
                        long transactionId = begin.transactionId;
                        executeInSequence(tableSpaceManager, statements, order, transactionId, context, returnValues)
                                .whenComplete((result, error) -> {
                                    try {
                                        if (error != null) {
                                            rollback(tableSpaceManager, transactionId, context, noEffectError(tableSpaceManager, unwrap(error)), finalResult);
                                            return;
                                        }
                                        commit(tableSpaceManager, transactionId, context, (DMLStatementExecutionResult) result, finalResult);
                                    } catch (Throwable unexpected) {
                                        failUnexpectedly(tableSpaceManager, transactionId, context, unexpected, finalResult);
                                    }
                                });
                    } catch (Throwable unexpected) {
                        if (beginError != null || begin == null) {
                            // no transaction to roll back
                            fail(tableSpaceManager, unexpected, finalResult);
                        } else {
                            failUnexpectedly(tableSpaceManager, begin.transactionId, context, unexpected, finalResult);
                        }
                    }
                });
        return finalResult;
    }

    /**
     * Completes the planned statement after an unexpected failure in the callbacks that drive its
     * internal transaction, which the futures calling them would otherwise swallow, leaving the
     * statement pending forever with its locks held: stops the node if the failure is fatal, then
     * rolls the transaction back and fails the statement. Never used once the transaction is
     * committed, or from the completion of its ROLLBACK.
     */
    private static void failUnexpectedly(TableSpaceManager tableSpaceManager, long transactionId, StatementEvaluationContext context,
            Throwable error, CompletableFuture<StatementExecutionResult> finalResult) {
        stopNodeIfFatal(tableSpaceManager, error);
        try {
            rollback(tableSpaceManager, transactionId, context, error, finalResult);
        } catch (Throwable rollbackError) {
            failWith(tableSpaceManager, error, rollbackError, finalResult);
        }
    }

    /**
     * Fails the planned statement with the error it already has, after an unexpected failure while
     * reporting it: stops the node if that failure is fatal, and adds it to the error.
     */
    private static void failWith(TableSpaceManager tableSpaceManager, Throwable error, Throwable unexpected,
            CompletableFuture<StatementExecutionResult> finalResult) {
        stopNodeIfFatal(tableSpaceManager, unexpected);
        try {
            error.addSuppressed(unexpected);
        } finally {
            finalResult.completeExceptionally(error);
        }
    }

    /**
     * Completes the planned statement after an unexpected failure when there is no transaction to
     * roll back: stops the node if the failure is fatal, then fails the statement.
     */
    private static void fail(TableSpaceManager tableSpaceManager, Throwable error, CompletableFuture<StatementExecutionResult> finalResult) {
        stopNodeIfFatal(tableSpaceManager, error);
        finalResult.completeExceptionally(error);
    }

    private static void stopNodeIfFatal(TableSpaceManager tableSpaceManager, Throwable error) {
        try {
            tableSpaceManager.getDbmanager().handleFatalError("statement on tablespace " + tableSpaceManager.getTableSpaceName(), error);
        } catch (Throwable handlerError) {
            // nothing more can be done: the caller fails the statement anyway
        }
    }

    private static void commit(TableSpaceManager tableSpaceManager, long transactionId, StatementEvaluationContext context,
            DMLStatementExecutionResult result, CompletableFuture<StatementExecutionResult> finalResult) {
        executeStatement(tableSpaceManager, new CommitTransactionStatement(tableSpaceManager.getTableSpaceName(), transactionId),
                context, new TransactionContext(transactionId))
                .whenComplete((committed, commitError) -> {
                    try {
                        SystemInstrumentation.instrumentationPoint(COMMIT_INSTRUMENTATION_POINT);
                        if (commitError == null) {
                            // no transaction is left to the client
                            finalResult.complete(new DMLStatementExecutionResult(TransactionContext.NOTRANSACTION_ID,
                                    result.getUpdateCount(), result.getKey(), result.getNewvalue()));
                            return;
                        }
                        Throwable error = unwrap(commitError);
                        if (hasCause(error, OutcomeUnknownException.class)) {
                            // the COMMIT may be in the log; the transaction has already been rolled back in
                            // memory, and the tablespace marked as failed, see TableSpaceManager
                            finalResult.completeExceptionally(error);
                            return;
                        }
                        // refused before being written: the transaction has had no effect
                        rollback(tableSpaceManager, transactionId, context, error, finalResult);
                    } catch (Throwable unexpected) {
                        if (commitError == null) {
                            // committed: nothing to roll back, and the client must be told that the
                            // statement has taken effect, so that it does not run it again
                            failCommitted(tableSpaceManager, transactionId, unexpected, finalResult);
                        } else if (hasCause(commitError, OutcomeUnknownException.class)) {
                            // nothing to roll back, and the client must still be told that the
                            // statement may have taken effect
                            failWith(tableSpaceManager, unwrap(commitError), unexpected, finalResult);
                        } else {
                            failUnexpectedly(tableSpaceManager, transactionId, context, unexpected, finalResult);
                        }
                    }
                });
    }

    /**
     * Completes the planned statement after an unexpected failure once its internal transaction has
     * been committed: stops the node if the failure is fatal, then fails the statement with an
     * {@link OutcomeUnknownException}, the error that tells the client that the statement may have
     * taken effect and must not be run again. The transaction has been written to the log and
     * applied, so the tablespace has not failed.
     */
    private static void failCommitted(TableSpaceManager tableSpaceManager, long transactionId, Throwable unexpected,
            CompletableFuture<StatementExecutionResult> finalResult) {
        stopNodeIfFatal(tableSpaceManager, unexpected);
        // the failure itself if the message cannot be built, which can happen when the heap is
        // exhausted
        Throwable error = unexpected;
        try {
            error = new OutcomeUnknownException("tablespace " + tableSpaceManager.getTableSpaceName() + ": the internal transaction "
                    + transactionId + " of the statement has been committed, but completing the statement failed: the change has"
                    + " been applied (" + unexpected + ")", unexpected);
        } finally {
            finalResult.completeExceptionally(error);
        }
    }

    /**
     * Rolls back the internal transaction after a failure, then fails the planned statement with
     * the given error, whatever the outcome of the ROLLBACK: the transaction is never committed, and
     * if its ROLLBACK cannot be written it never completes in the log, so it is rolled back when a
     * leader starts.
     */
    private static void rollback(TableSpaceManager tableSpaceManager, long transactionId, StatementEvaluationContext context,
            Throwable error, CompletableFuture<StatementExecutionResult> finalResult) {
        executeStatement(tableSpaceManager, new RollbackTransactionStatement(tableSpaceManager.getTableSpaceName(), transactionId),
                context, new TransactionContext(transactionId))
                .whenComplete((rolledBack, rollbackError) -> {
                    try {
                        SystemInstrumentation.instrumentationPoint(ROLLBACK_INSTRUMENTATION_POINT);
                        if (rollbackError != null) {
                            Throwable cause = unwrap(rollbackError);
                            // expected when the tablespace has failed, which refuses every write
                            LOG.log(tableSpaceManager.isFailed() ? Level.FINE : Level.SEVERE, "tablespace "
                                    + tableSpaceManager.getTableSpaceName() + ": cannot roll back the internal transaction "
                                    + transactionId + " of a statement that failed with " + error, cause);
                            error.addSuppressed(cause);
                        }
                        finalResult.completeExceptionally(error);
                    } catch (Throwable unexpected) {
                        // no further rollback: the statement fails with its own error
                        failWith(tableSpaceManager, error, unexpected, finalResult);
                    }
                });
    }

    /**
     * The error to report for a failure that happened before the COMMIT of the internal transaction
     * was written, when the statement has had no effect. A failure after an entry of the transaction
     * was written to the log reports that the outcome is unknown, and the tablespace has failed (see
     * {@link OutcomeUnknownException}): the transaction is never committed, so the planned statement
     * has had no effect, and it is reported as a refusal of the failed tablespace.
     */
    private static Throwable noEffectError(TableSpaceManager tableSpaceManager, Throwable error) {
        if (!hasCause(error, OutcomeUnknownException.class) || !tableSpaceManager.isFailed()) {
            return error;
        }
        String tableSpace = tableSpaceManager.getTableSpaceName();
        StatementExecutionException refusal = tableSpaceManager.isFailedForGood()
                ? new StatementExecutionException("tablespace " + tableSpace + " has failed and its log cannot be replayed:"
                        + " it accepts no more writes; the statement has had no effect")
                : new TableSpaceFailedException("tablespace " + tableSpace + " has failed and is being restarted from its log:"
                        + " the statement has had no effect, retry later");
        // not as the cause: an outcome unknown among the causes would tell the client that the
        // statement may have taken effect
        refusal.addSuppressed(error);
        return refusal;
    }

    private static CompletableFuture<StatementExecutionResult> executeStatement(TableSpaceManager tableSpaceManager, Statement statement,
            StatementEvaluationContext context, TransactionContext transactionContext) {
        try {
            return tableSpaceManager.executeStatementAsync(statement, context, transactionContext);
        } catch (Throwable error) {
            return Futures.exception(error);
        }
    }

    private static Throwable unwrap(Throwable error) {
        while (error instanceof CompletionException && error.getCause() != null) {
            error = error.getCause();
        }
        return error;
    }

    private static boolean hasCause(Throwable error, Class<? extends Throwable> type) {
        // bounded, as a chain of causes may loop
        int depth = 0;
        for (Throwable t = error; t != null && depth < 32; t = t.getCause(), depth++) {
            if (type.isInstance(t)) {
                return true;
            }
        }
        return false;
    }
}
