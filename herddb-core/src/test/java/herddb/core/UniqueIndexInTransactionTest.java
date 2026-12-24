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

import static herddb.core.TestUtils.beginTransaction;
import static herddb.core.TestUtils.closeWithin;
import static herddb.core.TestUtils.commitTransaction;
import static herddb.core.TestUtils.execute;
import static herddb.core.TestUtils.executeUpdate;
import static herddb.core.TestUtils.scan;
import static herddb.utils.TestUtils.expectThrows;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import herddb.mem.MemoryCommitLogManager;
import herddb.mem.MemoryDataStorageManager;
import herddb.mem.MemoryMetadataStorageManager;
import herddb.model.ColumnTypes;
import herddb.model.DataScanner;
import herddb.model.DuplicatePrimaryKeyException;
import herddb.model.Index;
import herddb.model.StatementEvaluationContext;
import herddb.model.Transaction;
import herddb.model.TransactionContext;
import herddb.model.UniqueIndexContraintViolationException;
import herddb.model.commands.CreateIndexStatement;
import herddb.model.commands.CreateTableSpaceStatement;
import herddb.utils.Bytes;
import herddb.utils.DataAccessor;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

/**
 * The records written by a transaction reach the indexes only when it commits: the check of a
 * unique index inside a transaction must see them, and must not count the records that the
 * transaction has deleted or changed. The same holds for an UPSERT of a record inserted by the same
 * transaction.
 */
@RunWith(Parameterized.class)
public class UniqueIndexInTransactionTest {

    private static final String TABLESPACE = "tblspace1";

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> indexTypes() {
        return Arrays.asList(new Object[]{Index.TYPE_HASH}, new Object[]{Index.TYPE_BRIN});
    }

    private final String indexType;
    private DBManager manager;
    private long tx;

    public UniqueIndexInTransactionTest(String indexType) {
        this.indexType = indexType;
    }

    @Before
    public void start() throws Exception {
        manager = new DBManager("localhost", new MemoryMetadataStorageManager(), new MemoryDataStorageManager(),
                new MemoryCommitLogManager(), null, null);
        manager.start();
        manager.executeStatement(new CreateTableSpaceStatement(TABLESPACE, Collections.singleton("localhost"), "localhost", 1, 0, 0),
                StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
        assertTrue(manager.waitForTablespace(TABLESPACE, 10000));
        execute(manager, "CREATE TABLE tblspace1.t (k int primary key, u int, v int)", Collections.emptyList());
        Index index = Index.builder()
                .name("t_u")
                .uuid(UUID.randomUUID().toString())
                .type(indexType)
                .unique(true)
                .table("t")
                .tablespace(TABLESPACE)
                .column("u", ColumnTypes.INTEGER)
                .build();
        manager.executeStatement(new CreateIndexStatement(index), StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(),
                TransactionContext.NO_TRANSACTION);
        for (int i = 1; i <= 3; i++) {
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,u,v) values(?,?,?)", Arrays.asList(i, i, i));
        }
        tx = beginTransaction(manager, TABLESPACE);
    }

    @After
    public void stop() throws Exception {
        if (manager != null) {
            // bounded: a test that timed out may have left the tablespace locked
            closeWithin(manager, 30);
        }
    }

    private void inTransaction(String sql) throws Exception {
        executeUpdate(manager, sql, Collections.emptyList(), new TransactionContext(tx));
    }

    private void assertViolation(String sql) {
        expectThrows(UniqueIndexContraintViolationException.class, () -> inTransaction(sql));
    }

    private List<String> committedRows() throws Exception {
        commitTransaction(manager, TABLESPACE, tx);
        try (DataScanner scan = scan(manager, "SELECT k, u, v FROM tblspace1.t ORDER BY k", Collections.emptyList())) {
            List<String> result = new ArrayList<>();
            for (DataAccessor row : scan.consume()) {
                result.add(row.get("k") + ":" + row.get("u") + ":" + row.get("v"));
            }
            return result;
        }
    }

    @Test
    public void twoInsertsWithTheSameValue() throws Exception {
        inTransaction("INSERT INTO tblspace1.t (k,u,v) values (4,7,4)");
        assertViolation("INSERT INTO tblspace1.t (k,u,v) values (5,7,5)");
        assertEquals(Arrays.asList("1:1:1", "2:2:2", "3:3:3", "4:7:4"), committedRows());
    }

    @Test
    public void updateToTheValueOfAnInsertedRecord() throws Exception {
        inTransaction("INSERT INTO tblspace1.t (k,u,v) values (4,7,4)");
        assertViolation("UPDATE tblspace1.t SET u=7 WHERE k=1");
        assertEquals(Arrays.asList("1:1:1", "2:2:2", "3:3:3", "4:7:4"), committedRows());
    }

    @Test
    public void insertWithTheValueOfAnUpdatedRecord() throws Exception {
        inTransaction("UPDATE tblspace1.t SET u=7 WHERE k=1");
        assertViolation("INSERT INTO tblspace1.t (k,u,v) values (4,7,4)");
        assertEquals(Arrays.asList("1:7:1", "2:2:2", "3:3:3"), committedRows());
    }

    @Test
    public void valueOfADeletedRecord() throws Exception {
        inTransaction("DELETE FROM tblspace1.t WHERE k=1");
        inTransaction("INSERT INTO tblspace1.t (k,u,v) values (4,1,4)");
        assertEquals(Arrays.asList("2:2:2", "3:3:3", "4:1:4"), committedRows());
    }

    @Test
    public void valueGivenUpByAnUpdatedRecord() throws Exception {
        inTransaction("UPDATE tblspace1.t SET u=7 WHERE k=1");
        inTransaction("UPDATE tblspace1.t SET u=1 WHERE k=2");
        inTransaction("INSERT INTO tblspace1.t (k,u,v) values (4,2,4)");
        assertEquals(Arrays.asList("1:7:1", "2:1:2", "3:3:3", "4:2:4"), committedRows());
    }

    @Test
    public void valueTakenBackByTheSameRecord() throws Exception {
        inTransaction("UPDATE tblspace1.t SET u=7 WHERE k=1");
        inTransaction("UPDATE tblspace1.t SET u=1 WHERE k=1");
        assertViolation("INSERT INTO tblspace1.t (k,u,v) values (4,1,4)");
        // given up again
        inTransaction("INSERT INTO tblspace1.t (k,u,v) values (5,7,5)");
        assertEquals(Arrays.asList("1:1:1", "2:2:2", "3:3:3", "5:7:5"), committedRows());
    }

    @Test
    public void updateOfThePrimaryKey() throws Exception {
        inTransaction("UPDATE tblspace1.t SET k=10 WHERE k=1");
        assertViolation("INSERT INTO tblspace1.t (k,u,v) values (4,1,4)");
        assertEquals(Arrays.asList("2:2:2", "3:3:3", "10:1:1"), committedRows());
    }

    @Test
    public void upsertOfAnInsertedRecord() throws Exception {
        inTransaction("INSERT INTO tblspace1.t (k,u,v) values (4,4,4)");
        inTransaction("UPSERT INTO tblspace1.t (k,u,v) values (4,5,5)");
        assertViolation("INSERT INTO tblspace1.t (k,u,v) values (6,5,6)");
        assertEquals(Arrays.asList("1:1:1", "2:2:2", "3:3:3", "4:5:5"), committedRows());
    }

    @Test
    public void upsertKeepingTheValueOfACommittedRecord() throws Exception {
        executeUpdate(manager, "UPSERT INTO tblspace1.t (k,u,v) values (2,2,20)", Collections.emptyList());
        inTransaction("UPSERT INTO tblspace1.t (k,u,v) values (1,1,10)");
        assertEquals(Arrays.asList("1:1:10", "2:2:20", "3:3:3"), committedRows());
    }

    @Test
    public void upsertKeepingTheValueOfAnInsertedRecord() throws Exception {
        inTransaction("INSERT INTO tblspace1.t (k,u,v) values (4,4,1)");
        inTransaction("UPSERT INTO tblspace1.t (k,u,v) values (4,4,2)");
        assertViolation("INSERT INTO tblspace1.t (k,u,v) values (5,4,5)");
        assertEquals(Arrays.asList("1:1:1", "2:2:2", "3:3:3", "4:4:2"), committedRows());
    }

    @Test
    public void upsertOfTheSameRecordTwiceInOneStatement() throws Exception {
        executeUpdate(manager, "UPSERT INTO tblspace1.t (k,u,v) values (4,4,1),(4,4,2)", Collections.emptyList());
        inTransaction("UPSERT INTO tblspace1.t (k,u,v) values (5,5,1),(5,5,2)");
        assertEquals(Arrays.asList("1:1:1", "2:2:2", "3:3:3", "4:4:2", "5:5:2"), committedRows());
    }

    @Test
    public void insertOfAnExistingRecordIsADuplicateKey() throws Exception {
        expectThrows(DuplicatePrimaryKeyException.class, () -> executeUpdate(manager,
                "INSERT INTO tblspace1.t (k,u,v) values (2,2,20)", Collections.emptyList()));
        expectThrows(DuplicatePrimaryKeyException.class, () -> inTransaction("INSERT INTO tblspace1.t (k,u,v) values (1,1,10)"));
        assertEquals(Arrays.asList("1:1:1", "2:2:2", "3:3:3"), committedRows());
    }

    @Test(timeout = 60000)
    public void oneStatementGivingTheSameValueToTwoRecords() throws Exception {
        // outside of a transaction, where the statement would wait for its own lock on the value
        expectThrows(UniqueIndexContraintViolationException.class, () -> executeUpdate(manager,
                "UPDATE tblspace1.t SET u=8 WHERE k>=2", Collections.emptyList()));
        assertViolation("UPDATE tblspace1.t SET u=7 WHERE k<=2");
        assertEquals(Arrays.asList("1:1:1", "2:2:2", "3:3:3"), committedRows());
    }

    /**
     * A unique index created by the transaction on a table created by the same transaction: the
     * records written before the index existed reach it only at the COMMIT, so the transaction must
     * know that they hold their values.
     */
    @Test
    public void indexCreatedOnATableCreatedByTheTransaction() throws Exception {
        execute(manager, "CREATE TABLE tblspace1.t2 (k int primary key, u int)", Collections.emptyList(), new TransactionContext(tx));
        inTransaction("INSERT INTO tblspace1.t2 (k,u) values (1,7)");
        inTransaction("INSERT INTO tblspace1.t2 (k,u) values (3,8)");
        Index index = Index.builder()
                .name("t2_u")
                .uuid(UUID.randomUUID().toString())
                .type(indexType)
                .unique(true)
                .table("t2")
                .tablespace(TABLESPACE)
                .column("u", ColumnTypes.INTEGER)
                .build();
        manager.executeStatement(new CreateIndexStatement(index), StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(),
                new TransactionContext(tx));
        assertViolation("INSERT INTO tblspace1.t2 (k,u) values (2,7)");
        assertViolation("UPDATE tblspace1.t2 SET u=7 WHERE k=3");
        assertViolation("UPSERT INTO tblspace1.t2 (k,u) values (4,8)");
        // the record keeps its own value, and gives up the other one
        inTransaction("UPSERT INTO tblspace1.t2 (k,u) values (1,7)");
        inTransaction("UPDATE tblspace1.t2 SET u=9 WHERE k=3");
        inTransaction("INSERT INTO tblspace1.t2 (k,u) values (5,8)");
        commitTransaction(manager, TABLESPACE, tx);
        try (DataScanner scan = scan(manager, "SELECT k, u FROM tblspace1.t2 ORDER BY k", Collections.emptyList())) {
            List<String> result = new ArrayList<>();
            for (DataAccessor row : scan.consume()) {
                result.add(row.get("k") + ":" + row.get("u"));
            }
            assertEquals(Arrays.asList("1:7", "3:9", "5:8"), result);
        }
    }

    @Test
    public void valuesGivenUpAreForgotten() throws Exception {
        for (int u = 100; u < 200; u++) {
            inTransaction("UPDATE tblspace1.t SET u=" + u + " WHERE k=1");
        }
        Transaction transaction = manager.getTableSpaceManager(TABLESPACE).getTransaction(tx);
        Bytes key = Bytes.from_int(1);
        assertTrue(transaction.getUniqueIndexValuesGivenTo("t_u", key).toString(),
                transaction.getUniqueIndexValuesGivenTo("t_u", key).size() <= 2);
        inTransaction("INSERT INTO tblspace1.t (k,u,v) values (4,150,4)");
        inTransaction("INSERT INTO tblspace1.t (k,u,v) values (5,1,5)");
        assertViolation("INSERT INTO tblspace1.t (k,u,v) values (6,199,6)");
        assertEquals(Arrays.asList("1:199:1", "2:2:2", "3:3:3", "4:150:4", "5:1:5"), committedRows());
    }

    /**
     * The check of a unique index looks only at the records of the transaction that may hold the
     * value: updating every record of a large table twice in a transaction takes a few seconds, while
     * looking at every record that the transaction has written, for each record, takes minutes.
     */
    @Test(timeout = 60000)
    public void manyRecordsChangedTwiceInATransaction() throws Exception {
        commitTransaction(manager, TABLESPACE, tx);
        int records = 40000;
        for (int k = 4; k <= records; k++) {
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,u,v) values(?,?,?)", Arrays.asList(k, k, k));
        }
        tx = beginTransaction(manager, TABLESPACE);
        assertEquals(records, executeUpdate(manager, "UPDATE tblspace1.t SET v=v+1", Collections.emptyList(),
                new TransactionContext(tx)).getUpdateCount());
        assertEquals(records, executeUpdate(manager, "UPDATE tblspace1.t SET v=v+1", Collections.emptyList(),
                new TransactionContext(tx)).getUpdateCount());
        assertViolation("INSERT INTO tblspace1.t (k,u,v) values (" + (records + 1) + ",1,0)");
        commitTransaction(manager, TABLESPACE, tx);
    }
}
