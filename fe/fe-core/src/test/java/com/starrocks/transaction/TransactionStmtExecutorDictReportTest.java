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

package com.starrocks.transaction;

import com.starrocks.catalog.ColumnId;
import com.starrocks.catalog.TabletInvertedIndex;
import com.starrocks.catalog.TabletMeta;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.thrift.TStorageMedium;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

// An explicit transaction merges its statements' tablet reports at COMMIT, so a column counts as checked against a
// dict only if no other statement wrote to the same table.
public class TransactionStmtExecutorDictReportTest {
    private static final long DB_ID = 30301L;
    private static final long TABLE_A = 30302L;
    private static final long TABLE_B = 30303L;
    private static final long[] TABLETS = {30311L, 30312L, 30313L};
    private static final ColumnId C1 = ColumnId.create("c1");
    private static final ColumnId C2 = ColumnId.create("c2");

    private TabletInvertedIndex invertedIndex;

    @BeforeEach
    public void setUp() {
        invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
        addTablet(TABLETS[0], TABLE_A);
        addTablet(TABLETS[1], TABLE_A);
        addTablet(TABLETS[2], TABLE_B);
    }

    @AfterEach
    public void tearDown() {
        for (long tabletId : TABLETS) {
            invertedIndex.deleteTablet(tabletId);
        }
    }

    private void addTablet(long tabletId, long tableId) {
        invertedIndex.addTablet(tabletId, new TabletMeta(DB_ID, tableId, tableId + 100, 0, TStorageMedium.HDD, true));
    }

    private static TabletCommitInfo report(long tabletId, List<ColumnId> invalid, List<ColumnId> valid) {
        List<Long> collectedVersions = new ArrayList<>();
        valid.forEach(column -> collectedVersions.add(1000L));
        return new TabletCommitInfo(tabletId, 1L, new ArrayList<>(invalid), new ArrayList<>(valid), collectedVersions);
    }

    private static ExplicitTxnState.ExplicitTxnStateItem statement(TabletCommitInfo... reports) {
        ExplicitTxnState.ExplicitTxnStateItem item = new ExplicitTxnState.ExplicitTxnStateItem();
        item.setTabletCommitInfos(new ArrayList<>(List.of(reports)));
        return item;
    }

    @Test
    public void testATableWrittenByTwoStatementsReportsNoValidColumns() {
        // INSERT 1 is a partial update that leaves c1 and c2 out, so it reports nothing for them; INSERT 2 was
        // planned with the dict of c1 and found c2's dict missing one of its values.
        TabletCommitInfo insert1 = report(TABLETS[0], List.of(), List.of());
        TabletCommitInfo insert2 = report(TABLETS[1], List.of(C2), List.of(C1));
        // Another table, written by one statement only.
        TabletCommitInfo otherTable = report(TABLETS[2], List.of(), List.of(C1));

        TransactionStmtExecutor.ignoreValidDictReportsOfTablesWrittenMoreThanOnce(
                List.of(statement(insert1), statement(insert2, otherTable)));

        Assertions.assertTrue(insert2.getValidDictCacheColumns().isEmpty());
        Assertions.assertTrue(insert2.getValidDictCollectedVersions().isEmpty());
        Assertions.assertEquals(List.of(C2), insert2.getInvalidDictCacheColumns());
        Assertions.assertEquals(List.of(C1), otherTable.getValidDictCacheColumns());
        Assertions.assertEquals(List.of(1000L), otherTable.getValidDictCollectedVersions());
    }

    @Test
    public void testOneStatementPerTableKeepsItsReports() {
        TabletCommitInfo onlyStatement = report(TABLETS[0], List.of(), List.of(C1));
        TabletCommitInfo sameStatement = report(TABLETS[1], List.of(), List.of(C1));
        TabletCommitInfo otherTable = report(TABLETS[2], List.of(), List.of(C1));

        TransactionStmtExecutor.ignoreValidDictReportsOfTablesWrittenMoreThanOnce(
                List.of(statement(onlyStatement, sameStatement), statement(otherTable)));

        Assertions.assertEquals(List.of(C1), onlyStatement.getValidDictCacheColumns());
        Assertions.assertEquals(List.of(C1), sameStatement.getValidDictCacheColumns());
        Assertions.assertEquals(List.of(C1), otherTable.getValidDictCacheColumns());
    }
}
