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

import herddb.storage.DataStorageManagerException;

/**
 * This node cannot serve a tablespace for a reason that a restart would not change, and booting it again on every
 * pass of the activator would only repeat the same refusal.
 * <p>
 * A tablespace refused this way does not stop the node, whatever {@code server.halt.on.tablespace.boot.error} says:
 * that setting is meant for a tablespace whose state is unknown, and a refusal is a known state. The boots of a refused
 * tablespace are spaced out instead, and every one of them asks the question again.
 * </p>
 */
public class TableSpaceCannotBeServedHereException extends DataStorageManagerException {

    private final String tableSpaceName;

    private final String reasonInBrief;

    /**
     * @param reasonInBrief why the tablespace is not served and what can be done about it, in a sentence or two, for
     * the reports that repeat the refusal after the first one has been told in full
     */
    public TableSpaceCannotBeServedHereException(
            String message, String tableSpaceName, String reasonInBrief, Throwable cause
    ) {
        super(message, cause);
        this.tableSpaceName = tableSpaceName;
        this.reasonInBrief = reasonInBrief;
    }

    public String getTableSpaceName() {
        return tableSpaceName;
    }

    public String getReasonInBrief() {
        return reasonInBrief;
    }

}
