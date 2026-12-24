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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import herddb.log.CommitLogResult;
import herddb.log.LogEntry;
import herddb.log.LogEntryFactory;
import herddb.log.LogSequenceNumber;
import herddb.log.RestoredFromSnapshot;
import herddb.mem.MemoryCommitLogManager;
import herddb.mem.MemoryDataStorageManager;
import herddb.mem.MemoryMetadataStorageManager;
import herddb.model.StatementEvaluationContext;
import herddb.model.TransactionContext;
import herddb.model.commands.CreateTableSpaceStatement;
import herddb.utils.SystemInstrumentation;
import java.util.Arrays;
import java.util.HashSet;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.After;
import org.junit.Test;

/**
 * A follower applies the marker that closes a restore under the read lock of the tablespace, and applying it first
 * closes the restore and then fails the tablespace manager, so that the activator boots it again and the new boot
 * downloads the restored content. A checkpoint that checked the state of the tablespace in between, and then waited
 * for the follower to release the lock, must not record the obsolete content this node holds at a position above the
 * markers of the restore.
 */
public class CheckpointWhileAFollowerClosesARestoreTest {

    private static final String THIS_NODE = "localhost";

    private static final String LEADER = "someothernode";

    private static final String TABLESPACE = "restoredts";

    private static final int BOOT_TIMEOUT = 60000;

    @After
    public void clearInstrumentation() {
        SystemInstrumentation.clear();
    }

    @Test
    public void testCheckpointThatWaitedForTheLockWhileTheRestoreWasClosedIsSkipped() throws Exception {
        MemoryDataStorageManager dataStorageManager = new MemoryDataStorageManager();
        try (DBManager manager = new DBManager(THIS_NODE, new MemoryMetadataStorageManager(), dataStorageManager,
                new MemoryCommitLogManager(), null, null)) {
            manager.start();
            manager.waitForBootOfLocalTablespaces(BOOT_TIMEOUT);
            manager.executeStatement(
                    new CreateTableSpaceStatement(TABLESPACE, new HashSet<>(Arrays.asList(THIS_NODE, LEADER)),
                            LEADER, 2, 0, 0),
                    StatementEvaluationContext.DEFAULT_EVALUATION_CONTEXT(), TransactionContext.NO_TRANSACTION);
            assertTrue("this node never booted the tablespace it replicates",
                    manager.waitForTablespace(TABLESPACE, BOOT_TIMEOUT, false));
            // the activator would replace the failed tablespace manager, and the point of the test is what that
            // manager does before it gets there
            manager.setActivatorPauseStatus(true);
            try {
                TableSpaceManager follower = manager.getTableSpaceManager(TABLESPACE);
                assertFalse("this node was expected to follow the tablespace", follower.isLeader());
                String uuid = follower.getTableSpaceUUID();
                LogSequenceNumber checkpointBefore = dataStorageManager.getLastcheckpointSequenceNumber(uuid);

                // the marker that closes a restore, as the follower reads it from the log of the leader
                LogEntry marker = LogEntryFactory.restoredFromSnapshot(new RestoredFromSnapshot(
                        RestoredFromSnapshot.Phase.FINISHED, TABLESPACE, uuid, LogSequenceNumber.START_OF_TIME));
                LogSequenceNumber markerPosition = follower.getLog().log(marker, true).getLogSequenceNumber();

                // the follower applies it after the checkpoint has looked at the state of the tablespace and before
                // the checkpoint gets the lock, which is where a checkpoint waits while the follower is applying
                AtomicBoolean applied = new AtomicBoolean();
                SystemInstrumentation.addListener(
                        new SystemInstrumentation.SingleInstrumentationPointListener("checkpointBeforeWriteLock") {
                            @Override
                            public void acceptSingle(Object... args) throws Exception {
                                if (args[0] == follower && applied.compareAndSet(false, true)) {
                                    follower.apply(new CommitLogResult(markerPosition, false, true), marker, false);
                                }
                            }
                        });

                assertNull("a checkpoint was taken after the follower read the marker that closes a restore: it"
                        + " records the content the restore replaced as the state of the tablespace, at a position"
                        + " above the markers, so the next boot never meets them and never downloads the restored"
                        + " content", follower.checkpoint(false, false, false));
                assertTrue("the marker was never applied, so the test did not reach the case it is about",
                        applied.get());
                assertTrue("the follower did not take itself out of service at the marker that closes a restore",
                        follower.isFailed());
                assertEquals("the position the local data of the tablespace is aligned to moved",
                        checkpointBefore, dataStorageManager.getLastcheckpointSequenceNumber(uuid));
            } finally {
                manager.setActivatorPauseStatus(false);
            }
        }
    }
}
