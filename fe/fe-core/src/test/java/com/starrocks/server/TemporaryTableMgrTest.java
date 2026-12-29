// Copyright 2021-present StarRocks, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package com.starrocks.server;


import com.google.common.collect.Table;
import com.starrocks.common.util.UUIDUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

public class TemporaryTableMgrTest {

    @Test
    public void testBasicOperations() throws Exception {
        TemporaryTableMgr temporaryTableMgr = new TemporaryTableMgr();
        UUID sessionId1 = UUIDUtil.genUUID();
        UUID sessionId2 = UUIDUtil.genUUID();

        temporaryTableMgr.addTemporaryTable(sessionId1, 1L, "table1", 1L);
        temporaryTableMgr.addTemporaryTable(sessionId1, 2L, "table2", 2L);
        temporaryTableMgr.addTemporaryTable(sessionId2, 1L, "table1", 3L);
        temporaryTableMgr.addTemporaryTable(sessionId2, 1L, "table2", 4L);

        Assertions.assertTrue(temporaryTableMgr.tableExists(sessionId1, 1L, "table1"));
        long tableId = temporaryTableMgr.getTable(sessionId1, 1L, "table1");
        Assertions.assertEquals(tableId, 1L);

        Assertions.assertFalse(temporaryTableMgr.tableExists(sessionId1, 1L, "table2"));
        Assertions.assertEquals(temporaryTableMgr.getTable(sessionId1, 1L, "table2"), null);

        {
            List<String> tables = temporaryTableMgr.listTemporaryTables(sessionId1, 1L);
            List<String> expected = Arrays.asList("table1");
            Assertions.assertTrue(tables.size() == expected.size() && tables.containsAll(expected));

            tables = temporaryTableMgr.listTemporaryTables(UUIDUtil.genUUID(), 1L);
            Assertions.assertTrue(tables.isEmpty());
        }

        {
            List<String> tables = temporaryTableMgr.listTemporaryTables(sessionId1, 3L);
            Assertions.assertTrue(tables.isEmpty());
        }

        {
            Set<Long> dbIds = new HashSet<>(Arrays.asList(1L));
            Table<Long, Long, UUID> actual = temporaryTableMgr.getAllTemporaryTables(dbIds);

            Assertions.assertEquals(actual.size(), 3);
            Assertions.assertTrue(actual.containsRow(1L));
            Assertions.assertTrue(actual.row(1L).size() == 3);
            Assertions.assertTrue(actual.row(1L).get(1L) == sessionId1);
            Assertions.assertTrue(actual.row(1L).get(3L) == sessionId2);
            Assertions.assertTrue(actual.row(1L).get(4L) == sessionId2);
        }

        Assertions.assertEquals(temporaryTableMgr.listSessions().size(), 2);

        temporaryTableMgr.dropTemporaryTable(sessionId1, 1L, "table1");
        Assertions.assertFalse(temporaryTableMgr.tableExists(sessionId1, 1L, "table1"));

        temporaryTableMgr.dropTemporaryTable(UUIDUtil.genUUID(), 1L, "table1");

        temporaryTableMgr.removeTemporaryTables(sessionId1);

        Assertions.assertEquals(temporaryTableMgr.listSessions().size(), 1);

        temporaryTableMgr.clear();
    }

    @Test
    public void testAddLoadedTemporaryTable() {
        TemporaryTableMgr temporaryTableMgr = new TemporaryTableMgr();
        UUID sessionId = UUIDUtil.genUUID();

        temporaryTableMgr.addLoadedTemporaryTable(sessionId, 1L, "t", 10L);
        Assertions.assertEquals(Long.valueOf(10L), temporaryTableMgr.getTable(sessionId, 1L, "t"));
        // Loading the same table again changes nothing.
        temporaryTableMgr.addLoadedTemporaryTable(sessionId, 1L, "t", 10L);
        Assertions.assertEquals(Map.of(10L, sessionId), temporaryTableMgr.getAllTemporaryTables(Set.of(1L)).row(1L));
    }

    // A journal or an image of a version that registered the tables of an image under random sessions can hold two
    // tables of one name in a session. Whichever comes first, the session keeps the newer one, and the older one goes
    // under a session of its own, which no FE reports as alive, for the cleaner to drop.
    @Test
    public void testAddLoadedTemporaryTableOfANameTheSessionHas() {
        for (List<Long> loadOrder : List.of(List.of(10L, 20L), List.of(20L, 10L))) {
            TemporaryTableMgr temporaryTableMgr = new TemporaryTableMgr();
            UUID sessionId = UUIDUtil.genUUID();
            for (long tableId : loadOrder) {
                temporaryTableMgr.addLoadedTemporaryTable(sessionId, 1L, "t", tableId);
            }

            Assertions.assertEquals(Long.valueOf(20L), temporaryTableMgr.getTable(sessionId, 1L, "t"));
            Map<Long, UUID> sessionOfTable = temporaryTableMgr.getAllTemporaryTables(Set.of(1L)).row(1L);
            Assertions.assertEquals(Set.of(10L, 20L), sessionOfTable.keySet());
            Assertions.assertNotNull(sessionOfTable.get(10L));
            Assertions.assertNotEquals(sessionId, sessionOfTable.get(10L));
            Assertions.assertEquals(2, temporaryTableMgr.listSessions().size());
        }
    }

    @Test
    public void testDropTemporaryTableById() {
        TemporaryTableMgr temporaryTableMgr = new TemporaryTableMgr();
        UUID sessionId = UUIDUtil.genUUID();
        temporaryTableMgr.addLoadedTemporaryTable(sessionId, 1L, "t", 10L);
        temporaryTableMgr.addLoadedTemporaryTable(sessionId, 1L, "t", 20L);

        // The session registers the newer table under the name, so dropping the older one leaves it.
        temporaryTableMgr.dropTemporaryTable(sessionId, 1L, "t", 10L);
        Assertions.assertEquals(Long.valueOf(20L), temporaryTableMgr.getTable(sessionId, 1L, "t"));

        temporaryTableMgr.dropTemporaryTable(sessionId, 1L, "t", 20L);
        Assertions.assertNull(temporaryTableMgr.getTable(sessionId, 1L, "t"));
        // A session that has no tables.
        temporaryTableMgr.dropTemporaryTable(UUIDUtil.genUUID(), 1L, "t", 20L);
    }
}
