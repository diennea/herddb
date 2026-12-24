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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import herddb.log.CommitLogResult;
import herddb.log.LogSequenceNumber;
import herddb.utils.Bytes;
import herddb.utils.LocalLockManager;
import herddb.utils.LockHandle;
import org.junit.Test;

/**
 * The locks of a transaction are released when its rollback is decided, before the ROLLBACK is
 * written, and again by the apply of the ROLLBACK: every lock must be released exactly once, whatever
 * path releases it first (a second release of the same lock would throw IllegalMonitorStateException
 * and corrupt the count of the holders of the key in LocalLockManager).
 */
public class TransactionLockReleaseTest {

    private static Transaction newTransaction() {
        return new Transaction(1, "tblspace1", new CommitLogResult(LogSequenceNumber.START_OF_TIME, false, false));
    }

    @Test
    public void everyLockIsReleasedOnceWhateverPathReleasesItFirst() {
        LocalLockManager table = new LocalLockManager();
        LocalLockManager index = new LocalLockManager();
        Transaction transaction = newTransaction();
        Bytes k1 = Bytes.from_int(1);
        Bytes k2 = Bytes.from_int(2);
        LockHandle l1 = table.acquireWriteLockForKey(k1);
        transaction.registerLock(table, "t", false, k1, l1);
        transaction.registerLock(table, "t", false, k2, table.acquireReadLockForKey(k2));
        transaction.registerLock(index, "iv", true, k1, index.acquireWriteLockForKey(k1));

        transaction.decideRollback();
        assertTrue(transaction.isRollbackDecided());
        assertEquals(0, table.getNumKeys());
        assertEquals(0, index.getNumKeys());
        assertTrue(transaction.getLocksOnTable("t").isEmpty());
        assertTrue(transaction.getLocksOnIndex("iv").isEmpty());
        assertFalse(transaction.isOnTable("t"));

        // what the apply of the ROLLBACK does afterwards: nothing is left to release
        transaction.releaseLocks(table);
        transaction.releaseLocks(index);
        transaction.releaseLockOnKey(table, k1);
        transaction.releaseAllLocks();
        assertFalse(transaction.unregisterLock(table, k1, l1));
        assertEquals(0, table.getNumKeys());
        assertEquals(0, index.getNumKeys());

        // the keys can be locked again by others
        LockHandle other = table.acquireWriteLockForKey(k1);
        table.releaseLock(other);
        assertEquals(0, table.getNumKeys());
    }

    @Test
    public void lockTakenAfterTheDecisionIsReleasedByTheApply() {
        LocalLockManager table = new LocalLockManager();
        Transaction transaction = newTransaction();
        transaction.decideRollback();
        // a statement already running when the completion was claimed, possible only without the
        // check of the pending activities, may still take a lock afterwards
        Bytes k1 = Bytes.from_int(1);
        transaction.registerLock(table, "t", false, k1, table.acquireWriteLockForKey(k1));
        assertEquals(1, table.getNumKeys());
        transaction.releaseAllLocks();
        assertEquals(0, table.getNumKeys());
    }
}
