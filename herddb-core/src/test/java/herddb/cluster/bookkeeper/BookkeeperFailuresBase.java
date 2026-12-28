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

package herddb.cluster.bookkeeper;

import static org.junit.Assert.assertTrue;
import herddb.codec.RecordSerializer;
import herddb.core.TableSpaceManager;
import herddb.model.NotLeaderException;
import herddb.model.StatementEvaluationContext;
import herddb.model.StatementExecutionException;
import herddb.model.Table;
import herddb.model.TableSpace;
import herddb.model.TableSpaceFailedException;
import herddb.model.TransactionContext;
import herddb.model.commands.InsertStatement;
import herddb.server.Server;
import herddb.server.ServerConfiguration;
import herddb.utils.ZKTestEnv;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.conf.ClientConfiguration;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.rules.TemporaryFolder;

/**
 * Test about BookKeeper failures
 *
 * @author enrico.olivelli
 */
public abstract class BookkeeperFailuresBase {

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    protected ZKTestEnv testEnv;

    @Before
    public void beforeSetup() throws Exception {
        testEnv = new ZKTestEnv(folder.newFolder().toPath());
        testEnv.startBookieAndInitCluster();
    }

    @After
    public void afterTeardown() throws Exception {
        if (testEnv != null) {
            testEnv.close();
        }
    }

    protected BookKeeper createBookKeeper() throws Exception {
        ClientConfiguration clientConfiguration = new ClientConfiguration();
        clientConfiguration.setZkServers(testEnv.getAddress());
        clientConfiguration.setZkLedgersRootPath(ServerConfiguration.PROPERTY_BOOKKEEPER_LEDGERS_PATH_DEFAULT);
        return BookKeeper.forConfig(clientConfiguration).build();
    }

    /**
     * Inserts a record in a transaction after its log has become unusable, by fencing or by losing
     * the bookies. Transactional entries are not waited for, so the failure of the log is seen at
     * different times, and three outcomes are possible. The insert may still be accepted (the
     * transaction then fails at COMMIT). It may be refused with a {@link TableSpaceFailedException}
     * because an earlier append of the transaction has already failed the log, and with it the
     * tablespace. Or it may be refused with a plain {@link NotLeaderException} because the activator
     * has already stopped the failed tablespace: pausing the activator does not stop it at once,
     * since the pause is only checked at the top of its loop, so it may run one more pass. A refusal
     * must therefore be checked as an instance of {@link NotLeaderException}, which clients retry,
     * and a {@link TableSpaceFailedException} must come from a tablespace that has actually failed.
     */
    protected static void insertInTransactionAfterLogFailure(Server server, TableSpaceManager tableSpaceManager,
                                                                Table table, int value, long transactionId) {
        try {
            server.getManager().executeUpdate(new InsertStatement(TableSpace.DEFAULT, table.name,
                    RecordSerializer.makeRecord(table, "c", value)), StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(),
                    new TransactionContext(transactionId));
            System.out.println("Insert of c," + value + " OK");
        } catch (StatementExecutionException refused) {
            System.out.println("Insert of c," + value + " failed " + refused);
            if (!(refused instanceof NotLeaderException)) {
                throw new AssertionError("unexpected error " + refused, refused);
            }
            if (refused instanceof TableSpaceFailedException) {
                assertTrue(tableSpaceManager.isFailed());
            }
        }
    }

}
