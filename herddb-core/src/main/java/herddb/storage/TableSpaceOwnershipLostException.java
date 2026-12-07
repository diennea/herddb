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

package herddb.storage;

/**
 * A write to the data of a tablespace was refused because another node took the ownership of that
 * data. Only storage shared among nodes reports it (diskless-cluster mode): there every node that
 * initializes a tablespace becomes the only node allowed to write it, fencing out the previous one.
 * <p>
 * The node that receives this error can no longer persist anything for the tablespace, so the whole
 * tablespace must be restarted, see {@code TableSpaceManager}.
 */
public class TableSpaceOwnershipLostException extends DataStorageManagerException {

    private static final long serialVersionUID = 1L;

    public TableSpaceOwnershipLostException(String message, Throwable cause) {
        super(message, cause);
    }

}
