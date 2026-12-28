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

package herddb.client.impl;

import herddb.client.HDBException;

/**
 * The statement may or may not have taken effect on the server: it failed after its change had
 * been written to the log, and the server marked the tablespace as failed, to rebuild it from that
 * log, or, if that log cannot be replayed, to accept no more writes on it; or, for a statement
 * changing several records, its change was committed but completing the statement then failed
 * unexpectedly. It is never retried automatically, since running the statement again could apply
 * it twice: the application has to check the data to find out whether the change happened.
 */
public class OutcomeUnknownException extends HDBException {

    private static final long serialVersionUID = 1L;

    public OutcomeUnknownException(String message) {
        super(message);
    }

    public OutcomeUnknownException(String message, Throwable cause) {
        super(message, cause);
    }

}
