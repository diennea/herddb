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

package herddb.server;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import herddb.client.HDBException;
import herddb.client.impl.LeaderChangedException;
import herddb.client.impl.RetryRequestException;
import herddb.model.NotLeaderException;
import herddb.model.OutcomeUnknownException;
import herddb.model.StatementExecutionException;
import herddb.model.TableSpaceFailedException;
import herddb.proto.Pdu;
import herddb.proto.PduCodec;
import java.sql.SQLException;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import org.junit.Test;

/**
 * How the error of a statement is reported to a client, through the network and in local mode: a
 * refusal is retried only when it is the error itself, once the wrappers of the transport are
 * stripped, while an outcome unknown anywhere among the causes is never retried.
 */
public class ErrorToClientTest {

    private static final TableSpaceFailedException REFUSAL = new TableSpaceFailedException("tablespace has failed");

    private static boolean[] networkFlags(Throwable error, boolean retriable) throws Exception {
        try (Pdu pdu = PduCodec.decodePdu(ServerSideConnectionPeer.composeErrorResponse(1, error, retriable))) {
            return new boolean[]{PduCodec.ErrorResponse.readIsNotLeader(pdu), PduCodec.ErrorResponse.readIsOutcomeUnknown(pdu)};
        }
    }

    private static void assertNetworkRetried(Throwable error) throws Exception {
        boolean[] flags = networkFlags(error, true);
        assertTrue(error.toString(), flags[0]);
        assertFalse(error.toString(), flags[1]);
    }

    private static void assertNetworkNotRetried(Throwable error) throws Exception {
        boolean[] flags = networkFlags(error, true);
        assertFalse(error.toString(), flags[0]);
        assertFalse(error.toString(), flags[1]);
    }

    private static void assertNetworkOutcomeUnknown(Throwable error) throws Exception {
        boolean[] flags = networkFlags(error, true);
        assertFalse(error.toString(), flags[0]);
        assertTrue(error.toString(), flags[1]);
    }

    @Test
    public void refusalThroughTheNetwork() throws Exception {
        assertNetworkRetried(REFUSAL);
        assertNetworkRetried(new CompletionException(REFUSAL));
        assertNetworkRetried(new ExecutionException(new CompletionException(REFUSAL)));
        assertNetworkRetried(new NotLeaderException("not leader"));
        // a request that may have changed something before the refusal
        assertFalse(networkFlags(REFUSAL, false)[0]);
    }

    /**
     * An error that keeps a refusal as its cause is an error of its own, possibly raised because the
     * statement had already done something.
     */
    @Test
    public void wrappedRefusalThroughTheNetwork() throws Exception {
        assertNetworkNotRetried(new StatementExecutionException("failed after a change", REFUSAL));
        assertNetworkNotRetried(new CompletionException(new StatementExecutionException("failed after a change", REFUSAL)));
        assertNetworkNotRetried(new IllegalStateException(REFUSAL));
    }

    @Test
    public void outcomeUnknownThroughTheNetwork() throws Exception {
        OutcomeUnknownException outcomeUnknown = new OutcomeUnknownException("written, then failed", null);
        assertNetworkOutcomeUnknown(outcomeUnknown);
        assertNetworkOutcomeUnknown(new CompletionException(outcomeUnknown));
        // searched among every cause, to stay on the safe side
        assertNetworkOutcomeUnknown(new StatementExecutionException("wrapper", outcomeUnknown));
        TableSpaceFailedException refusal = new TableSpaceFailedException("refused");
        refusal.initCause(outcomeUnknown);
        assertNetworkOutcomeUnknown(refusal);
    }

    private static HDBException local(Throwable error, boolean knownTableSpace) {
        return ServerSideConnectionPeer.toClientException(error, true, () -> knownTableSpace);
    }

    @Test
    public void refusalInLocalMode() {
        assertTrue(local(REFUSAL, false) instanceof LeaderChangedException);
        // the plain SQLException that the local mode methods put around the error
        assertTrue(local(new ExecutionException(new SQLException(REFUSAL)), false) instanceof LeaderChangedException);
        assertTrue(local(new CompletionException(REFUSAL), false) instanceof LeaderChangedException);
        // a request that may have changed something before the refusal
        assertFalse(ServerSideConnectionPeer.toClientException(REFUSAL, false, () -> true) instanceof RetryRequestException);
    }

    /**
     * A client in local mode can only ask the same node again, without any limit: a node that is
     * not the leader of a tablespace refuses with a retriable error only if it knows the tablespace.
     */
    @Test
    public void notLeaderInLocalMode() {
        NotLeaderException notLeader = new NotLeaderException("tablespace x not available here");
        assertTrue(local(notLeader, true) instanceof LeaderChangedException);
        HDBException unknown = local(new SQLException(notLeader), false);
        assertFalse(unknown instanceof RetryRequestException);
        assertEquals(HDBException.class, unknown.getClass());
    }

    @Test
    public void wrappedRefusalInLocalMode() {
        HDBException error = local(new SQLException(new StatementExecutionException("failed after a change", REFUSAL)), true);
        assertEquals(HDBException.class, error.getClass());
        // only a plain SQLException is stripped
        assertEquals(HDBException.class, local(new java.sql.SQLTransientException(REFUSAL), true).getClass());
    }

    @Test
    public void outcomeUnknownInLocalMode() {
        OutcomeUnknownException outcomeUnknown = new OutcomeUnknownException("written, then failed", null);
        assertTrue(local(new ExecutionException(new SQLException(new StatementExecutionException("wrapper", outcomeUnknown))), true)
                instanceof herddb.client.impl.OutcomeUnknownException);
    }
}
