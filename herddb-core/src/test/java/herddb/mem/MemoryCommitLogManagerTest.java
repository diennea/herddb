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

package herddb.mem;

import static org.junit.Assert.assertEquals;
import herddb.log.CommitLog;
import org.junit.Test;

public class MemoryCommitLogManagerTest {

    /**
     * The memory commit log gives a greater epoch to every leadership of a tablespace, when the
     * same manager is used for the next boot, and counts epochs separately for each tablespace.
     */
    @Test
    public void epochGrowsAtEveryStartWriting() throws Exception {
        MemoryCommitLogManager logManager = new MemoryCommitLogManager();
        for (int i = 0; i < 3; i++) {
            try (CommitLog log = logManager.createCommitLog("uuid1", "ts1", "node1")) {
                assertEquals(i, log.startWriting(1));
            }
        }
        try (CommitLog log = logManager.createCommitLog("uuid2", "ts2", "node1")) {
            assertEquals(0, log.startWriting(1));
        }
        try (CommitLog log = logManager.createCommitLog("uuid1", "ts1", "node1")) {
            assertEquals(3, log.startWriting(1));
        }
    }
}
