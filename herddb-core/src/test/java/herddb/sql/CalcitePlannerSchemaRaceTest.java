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

package herddb.sql;

import static herddb.core.TestUtils.execute;
import static herddb.core.TestUtils.scan;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;
import herddb.core.DBManager;
import herddb.core.TableSpaceManager;
import herddb.mem.MemoryCommitLogManager;
import herddb.mem.MemoryDataStorageManager;
import herddb.mem.MemoryMetadataStorageManager;
import herddb.model.DataScanner;
import herddb.model.TableSpace;
import herddb.utils.DataAccessor;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.Test;

/**
 * The Calcite schema is built from the tablespaces of the node while the activator may be stopping and
 * starting them.
 */
public class CalcitePlannerSchemaRaceTest {

    /**
     * A tablespace is listed among the local ones, but its manager is gone by the time the schema asks
     * for it, as when the activator stops it concurrently (for instance because its leader moved to
     * another node). Planning must not fail, and the schema built without that tablespace must not be
     * cached, otherwise the tablespace would stay invisible to the planner once it is running again.
     */
    @Test
    public void tableSpaceStoppedWhileBuildingTheSchema() throws Exception {
        AtomicReference<String> stoppedTableSpace = new AtomicReference<>();
        try (DBManager manager = new DBManager("localhost", new MemoryMetadataStorageManager(), new MemoryDataStorageManager(),
                new MemoryCommitLogManager(), null, null) {
            @Override
            public TableSpaceManager getTableSpaceManager(String tableSpace) {
                if (tableSpace.equals(stoppedTableSpace.get())) {
                    return null;
                }
                return super.getTableSpaceManager(tableSpace);
            }
        }) {
            assumeTrue(manager.getPlanner() instanceof CalcitePlanner);
            manager.start();
            assertTrue(manager.waitForTablespace(TableSpace.DEFAULT, 10000));
            execute(manager, "CREATE TABLESPACE 'tblspace2'", Collections.emptyList());
            assertTrue(manager.waitForTablespace("tblspace2", 10000));
            execute(manager, "CREATE TABLE t1 (k1 string primary key, n1 int)", Collections.emptyList());
            execute(manager, "CREATE TABLE tblspace2.t2 (k2 string primary key, n2 int)", Collections.emptyList());
            execute(manager, "INSERT INTO t1 (k1, n1) values ('a', 1)", Collections.emptyList());
            execute(manager, "INSERT INTO tblspace2.t2 (k2, n2) values ('b', 2)", Collections.emptyList());

            assertTrue(manager.getLocalTableSpaces().contains("tblspace2"));
            stoppedTableSpace.set("tblspace2");
            // as after any DDL: the next statement builds the schema again
            manager.getPlanner().clearCache();
            try (DataScanner scan = scan(manager, "SELECT k1, n1 FROM t1", Collections.emptyList())) {
                List<DataAccessor> rows = scan.consume();
                assertEquals(1, rows.size());
                assertEquals("a", rows.get(0).get("k1").toString());
            }

            // the tablespace is running again and no DDL ran in between: it must be found
            stoppedTableSpace.set(null);
            try (DataScanner scan = scan(manager, "SELECT k2, n2 FROM tblspace2.t2", Collections.emptyList())) {
                List<DataAccessor> rows = scan.consume();
                assertEquals(1, rows.size());
                assertEquals(Arrays.asList("b", 2), Arrays.asList(rows.get(0).get("k2").toString(), rows.get(0).get("n2")));
            }
        }
    }
}
