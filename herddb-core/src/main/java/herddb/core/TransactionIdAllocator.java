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

import herddb.model.StatementExecutionException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Issues the transaction ids of a tablespace.
 * <p>
 * Clients keep transaction ids across a server restart or a leader change (the client
 * reconnects, or retries on the new leader after a LeaderChangedException), and the server does
 * not know which client owns a transaction. If a new leader issued an id that was pending on a
 * previous leader, a client still holding it would silently write into, and commit, the
 * transaction of another client. Ids are therefore never issued twice for the same tablespace,
 * not even across restarts and leader changes:
 * <ul>
 * <li>every id found in the checkpoint and in the log replayed at boot, or applied by a follower,
 * is passed to {@link #observe(long)};</li>
 * <li>a new leader calls {@link #seedForEpoch(long)}, see there.</li>
 * </ul>
 * The last id issued or observed only grows and it never wraps around: it saturates at
 * Long.MAX_VALUE, which is never issued and means that ids are exhausted.
 * <p>
 * All the methods are thread safe.
 */
final class TransactionIdAllocator {

    private static final Logger LOGGER = Logger.getLogger(TransactionIdAllocator.class.getName());

    /**
     * Number of low bits of a transaction id left to the ids of a single epoch.
     */
    static final int EPOCH_SHIFT = 32;

    /**
     * Largest epoch that can be shifted left by {@link #EPOCH_SHIFT} bits without overflowing into
     * the sign bit.
     */
    static final long MAX_EPOCH = Long.MAX_VALUE >>> EPOCH_SHIFT;

    private final String tableSpaceName;

    /**
     * Last transaction id issued or observed.
     */
    private final AtomicLong lastId = new AtomicLong();

    TransactionIdAllocator(String tableSpaceName) {
        this.tableSpaceName = tableSpaceName;
    }

    /**
     * Issues a new transaction id.
     *
     * @return an id greater than every id issued or observed before
     * @throws StatementExecutionException if ids are exhausted, which only a corrupt log entry or
     * checkpoint can cause; once exhausted, ids stay exhausted
     */
    long next() throws StatementExecutionException {
        // saturate instead of wrapping around: from a wrapped, negative counter observe() would
        // move back to the id of any transaction still running, and the ids issued after it would
        // then be issued again
        long id = lastId.updateAndGet(current -> current == Long.MAX_VALUE ? current : current + 1);
        if (id == Long.MAX_VALUE) {
            throw new StatementExecutionException("cannot begin a transaction on tablespace " + tableSpaceName
                    + ", transaction ids are exhausted (the transaction id counter reached its maximum value)");
        }
        return id;
    }

    /**
     * Records that a transaction id is in use, so that it is never issued. Ids that are not
     * positive are ignored. The last id is only ever raised, never lowered.
     */
    void observe(long id) {
        if (id <= lastId.get()) {
            return;
        }
        lastId.accumulateAndGet(id, Math::max);
    }

    /**
     * Lowest transaction id that the leader of the given epoch may issue.
     * <p>
     * Tracking the largest id found in the checkpoint and in the replayed log is not enough on its
     * own, because ids of transactions that ended before the last checkpoint are no longer in the
     * log. So the epoch, which is the id of the first ledger written by the new leader, is put in
     * the high bits: the leader of epoch E issues ids from E * 2^32 upwards.
     * <p>
     * A leader keeps issuing ids from its own range when its log rolls over to new ledgers, and
     * the epoch of the next leader is above every ledger written so far, including those. So the
     * ids of a leader that wrote k ledgers can only reach the range of the next leader if it
     * issued at least k * 2^32 ids: on average 2^32 (about 4.3 billion) BEGINs in each of its
     * ledgers. A BEGIN takes 30 bytes in a file log, so that would be a single ledger of about 120
     * GiB of BEGINs alone, while by default a file log rolls over at 64 MiB (txlog.maxfilesize)
     * and a BookKeeper log at 1 GiB (server.bookkeeper.ledgers.max.size). With BookKeeper the
     * margin is wider still, because ledger ids are shared by all the tablespaces of the cluster.
     * <p>
     * File ledger ids are small sequential numbers. BookKeeper ledger ids, with the
     * hierarchical ledger manager that HerdDB configures, are 31 bit ZooKeeper sequence numbers
     * until 2^31 ledgers have been created in the cluster; after that BookKeeper switches to 63 bit
     * ids, and other ledger managers may hand out 63 bit ids from the start. For an epoch above
     * {@link #MAX_EPOCH} the shift would overflow, so no floor is applied and uniqueness relies
     * only on the ids observed in the checkpoint and in the log: ids of transactions that ended
     * before the last checkpoint can then be issued again.
     * <p>
     * See also {@link herddb.log.CommitLog#startWriting(int)} for the case of a lost log, in which
     * an epoch can be reused.
     *
     * @param epoch the id of the first ledger the new leader is writing to
     * @return the lowest transaction id for this epoch, 0 if no floor can be derived
     */
    static long floorForEpoch(long epoch) {
        if (epoch < 0 || epoch > MAX_EPOCH) {
            return 0;
        }
        return epoch << EPOCH_SHIFT;
    }

    /**
     * Makes the next id issued at least the floor of the given epoch, see
     * {@link #floorForEpoch(long)}. The next id is then
     * max(last id issued or observed + 1, floor of the epoch).
     * <p>
     * Must be called by a new leader after recovery, which observes the ids in the checkpoint and
     * in the log, and before issuing any id.
     *
     * @param epoch the id of the first ledger the new leader is writing to
     */
    void seedForEpoch(long epoch) {
        long floor = floorForEpoch(epoch);
        if (epoch < 0 || epoch > MAX_EPOCH) {
            LOGGER.log(Level.WARNING, "tablespace {0}: ledger id {1} cannot be turned into a transaction id range, "
                    + "transaction ids will only be kept greater than the ids found during recovery",
                    new Object[]{tableSpaceName, Long.toString(epoch)});
        }
        // a floor of 0 observes -1, which changes nothing
        observe(floor - 1);
        long last = lastId.get();
        LOGGER.log(Level.INFO, "tablespace {0}: leader epoch (ledger id) {1}, next transaction id {2}",
                new Object[]{tableSpaceName, Long.toString(epoch),
                        last >= Long.MAX_VALUE - 1 ? "none, ids are exhausted" : Long.toString(last + 1)});
    }
}
