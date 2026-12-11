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

/**
 * The statement may or may not have taken effect. Its entry, or one of its entries, has been
 * written to the log, or its write has been issued, but then something failed: applying the entry
 * to the memory of the tablespace, waiting for the write, or writing the next entry of the same
 * statement. The log is the only source of truth, and it may hold the change while the memory does
 * not, so the tablespace has been marked as failed: it is restarted from its last checkpoint and its
 * log, and once it is back reading the data tells whether the change is there. A tablespace whose
 * log cannot be replayed is never restarted: it stays failed and accepts no more writes.
 * <p>
 * It is also the error of a planned statement changing several records whose internal transaction
 * has been committed, written to the log and applied, when completing the statement then fails
 * unexpectedly: the change has taken effect, and the tablespace has not failed.
 * </p>
 * <p>
 * Retrying the statement blindly is not safe: it may apply the change twice.
 * </p>
 */
public class OutcomeUnknownException extends StatementExecutionException {

    private static final long serialVersionUID = 1L;

    public OutcomeUnknownException(String message, Throwable cause) {
        super(message, cause);
    }

}
