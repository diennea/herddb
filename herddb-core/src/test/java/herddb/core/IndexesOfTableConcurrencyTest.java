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
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import herddb.mem.MemoryCommitLogManager;
import herddb.mem.MemoryDataStorageManager;
import herddb.mem.MemoryMetadataStorageManager;
import herddb.model.StatementEvaluationContext;
import herddb.model.StatementExecutionException;
import herddb.model.TransactionContext;
import herddb.model.commands.CreateTableSpaceStatement;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;
import org.junit.Test;

/**
 * The map of the indexes of a table is read without the tablespace lock (by scans, and by the check
 * that keeps the transactions of a scan away from a table whose index is being dropped) or under
 * the read lock, while a COMMIT, also under the read lock, can dispose one of its indexes.
 */
public class IndexesOfTableConcurrencyTest {

    @Test
    public void indexesOfATableCanBeReadWhileAnIndexIsDisposed() throws Exception {
        try (DBManager manager = new DBManager("localhost", new MemoryMetadataStorageManager(), new MemoryDataStorageManager(),
                new MemoryCommitLogManager(), null, null)) {
            manager.start();
            manager.executeStatement(new CreateTableSpaceStatement("tblspace1", Collections.singleton("localhost"), "localhost", 1, 0, 0),
                    StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
            assertTrue(manager.waitForTablespace("tblspace1", 10000));
            execute(manager, "CREATE TABLE tblspace1.t (k int primary key, a int, b int, c int)", Collections.emptyList());
            execute(manager, "CREATE INDEX ia ON tblspace1.t(a)", Collections.emptyList());
            execute(manager, "CREATE INDEX ib ON tblspace1.t(b)", Collections.emptyList());
            execute(manager, "CREATE INDEX ic ON tblspace1.t(c)", Collections.emptyList());
            TableSpaceManager tableSpaceManager = manager.getTableSpaceManager("tblspace1");

            long dropping = beginTransaction(manager, "tblspace1");
            execute(manager, "DROP INDEX tblspace1.ib", Collections.emptyList(), new TransactionContext(dropping));

            // a reader is in the middle of the indexes of the table when the COMMIT disposes ib
            Map<String, AbstractIndexManager> indexes = tableSpaceManager.getIndexesOnTable("t");
            Iterator<String> reader = indexes.keySet().iterator();
            Set<String> seen = new HashSet<>();
            seen.add(reader.next());
            commitTransaction(manager, "tblspace1", dropping);
            while (reader.hasNext()) {
                seen.add(reader.next());
            }
            assertTrue(seen.toString(), seen.contains("ia") || seen.contains("ic"));
            assertEquals(new HashSet<>(Arrays.asList("ia", "ic")), tableSpaceManager.getIndexesOnTable("t").keySet());

            // the same check, run by a statement of another transaction, still works once the index is gone
            long tx = beginTransaction(manager, "tblspace1");
            executeUpdate(manager, "INSERT INTO tblspace1.t (k,a,b,c) values(1,1,1,1)", Collections.emptyList(), new TransactionContext(tx));
            commitTransaction(manager, "tblspace1", tx);
            long other = beginTransaction(manager, "tblspace1");
            execute(manager, "DROP INDEX tblspace1.ia", Collections.emptyList(), new TransactionContext(other));
            long third = beginTransaction(manager, "tblspace1");
            try {
                executeUpdate(manager, "INSERT INTO tblspace1.t (k,a,b,c) values(2,2,2,2)", Collections.emptyList(), new TransactionContext(third));
                fail("the INSERT must be refused");
            } catch (StatementExecutionException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains("index ia of table tblspace1.t is being dropped by transaction " + other));
            }
            commitTransaction(manager, "tblspace1", other);
            commitTransaction(manager, "tblspace1", third);
        }
    }
}
