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
import static herddb.core.TestUtils.commitTransaction;
import static herddb.core.TestUtils.execute;
import static herddb.core.TestUtils.executeUpdate;
import static herddb.core.TestUtils.scan;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import herddb.mem.MemoryCommitLogManager;
import herddb.mem.MemoryDataStorageManager;
import herddb.mem.MemoryMetadataStorageManager;
import herddb.model.DataScanner;
import herddb.model.StatementEvaluationContext;
import herddb.model.TransactionContext;
import herddb.model.commands.CreateTableSpaceStatement;
import java.util.Collections;
import org.junit.Test;

/**
 * The COMMIT of a transaction that dropped a table or an index clears the plans cache (and writes
 * the tablespace metadata): the plans cached so far may refer to the dropped objects.
 */
public class TransactionalDropCommitTest {

    private static DBManager startNewTableSpace() throws Exception {
        DBManager manager = new DBManager("localhost", new MemoryMetadataStorageManager(), new MemoryDataStorageManager(),
                new MemoryCommitLogManager(), null, null);
        manager.start();
        manager.executeStatement(new CreateTableSpaceStatement("tblspace1", Collections.singleton("localhost"), "localhost", 1, 0, 0),
                StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
        assertTrue(manager.waitForTablespace("tblspace1", 10000));
        execute(manager, "CREATE TABLE tblspace1.t (k int primary key, v int)", Collections.emptyList());
        executeUpdate(manager, "INSERT INTO tblspace1.t (k,v) values(1,1)", Collections.emptyList());
        return manager;
    }

    private static void populatePlansCache(DBManager manager) throws Exception {
        try (DataScanner scan = scan(manager, "SELECT * FROM tblspace1.t WHERE v=1", Collections.emptyList())) {
            scan.consume();
        }
        assertTrue(manager.getPlanner().getCacheSize() > 0);
    }

    @Test
    public void commitOfDropIndexClearsThePlansCache() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            execute(manager, "CREATE BRIN INDEX iv ON tblspace1.t(v)", Collections.emptyList());
            long tx = beginTransaction(manager, "tblspace1");
            execute(manager, "DROP INDEX tblspace1.iv", Collections.emptyList(), new TransactionContext(tx));
            populatePlansCache(manager);
            commitTransaction(manager, "tblspace1", tx);
            assertEquals(0, manager.getPlanner().getCacheSize());
        }
    }

    @Test
    public void commitOfDropTableClearsThePlansCache() throws Exception {
        try (DBManager manager = startNewTableSpace()) {
            execute(manager, "CREATE TABLE tblspace1.x (k int primary key)", Collections.emptyList());
            long tx = beginTransaction(manager, "tblspace1");
            execute(manager, "DROP TABLE tblspace1.x", Collections.emptyList(), new TransactionContext(tx));
            populatePlansCache(manager);
            commitTransaction(manager, "tblspace1", tx);
            assertEquals(0, manager.getPlanner().getCacheSize());
        }
    }
}
