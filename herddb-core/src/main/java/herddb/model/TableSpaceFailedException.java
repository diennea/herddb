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
 * The tablespace has failed (see herddb.core.TableSpaceManager#setFailed), or its log has, and it
 * refuses to write anything more to its log: nothing has been written for the statement. The
 * tablespace is being restarted from its last checkpoint and its log.
 * <p>
 * It is a {@link NotLeaderException}, so that a client retries the statement, once the tablespace is
 * back, exactly as when the leader of the tablespace changes.
 * </p>
 */
public class TableSpaceFailedException extends NotLeaderException {

    private static final long serialVersionUID = 1L;

    public TableSpaceFailedException(String message) {
        super(message);
    }

}
