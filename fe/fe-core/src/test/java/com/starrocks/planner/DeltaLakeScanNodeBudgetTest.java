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

package com.starrocks.planner;

import com.starrocks.catalog.DeltaLakeTable;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.connector.GetRemoteFilesParams;
import com.starrocks.epack.connector.lakeformation.QueryScopedCredentials;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.List;

// The Delta Lake scan node carries the statistics-scan caps only on a statistics connection, so an ordinary
// SELECT can never be truncated.
public class DeltaLakeScanNodeBudgetTest {
    private static DeltaLakeScanNode newScanNode() {
        DeltaLakeTable table = Mockito.mock(DeltaLakeTable.class);
        Mockito.when(table.getCatalogName()).thenReturn(null);
        TupleDescriptor desc = new TupleDescriptor(new TupleId(0));
        desc.setTable(table);
        return new DeltaLakeScanNode(new PlanNodeId(1), desc, "DeltaLakeScanNode", null, List.of("c1"),
                PartitionIdGenerator.of());
    }

    private static ConnectContext context(boolean statisticsConnection, long bytesCap, long filesCap, long rowsCap) {
        ConnectContext context = Mockito.mock(ConnectContext.class);
        SessionVariable sessionVariable = Mockito.mock(SessionVariable.class);
        Mockito.when(context.getSessionVariable()).thenReturn(sessionVariable);
        Mockito.when(context.isStatisticsConnection()).thenReturn(statisticsConnection);
        Mockito.when(sessionVariable.getExternalStatsScanBytesCap()).thenReturn(bytesCap);
        Mockito.when(sessionVariable.getExternalStatsScanFilesCap()).thenReturn(filesCap);
        Mockito.when(sessionVariable.getExternalStatsScanRowsCap()).thenReturn(rowsCap);
        return context;
    }

    @Test
    public void testCapsCarriedOnlyOnStatisticsConnection() {
        DeltaLakeScanNode node = newScanNode();

        GetRemoteFilesParams plain = node.buildGetRemoteFilesParams(7, context(false, 11, 22, 33));
        Assertions.assertFalse(plain.hasScanBudget());
        Assertions.assertEquals(-1, plain.getScanBytesCap());
        Assertions.assertEquals(-1, plain.getScanFilesCap());
        Assertions.assertEquals(-1, plain.getScanRowsCap());
        Assertions.assertEquals(7L, plain.getTableVersionRange().end().orElseThrow());
        Assertions.assertEquals(List.of("c1"), plain.getFieldNames());

        GetRemoteFilesParams statistics = node.buildGetRemoteFilesParams(7, context(true, 11, 22, 33));
        Assertions.assertTrue(statistics.hasScanBudget());
        Assertions.assertEquals(11, statistics.getScanBytesCap());
        Assertions.assertEquals(22, statistics.getScanFilesCap());
        Assertions.assertEquals(33, statistics.getScanRowsCap());
    }

    // A governed table cannot read its transaction log for extrapolation outside the attempt, so its statistics
    // scans stay uncapped (exact full scan) instead of storing a truncated sample without a total.
    @Test
    public void testGovernedScanDoesNotCarryCaps() {
        DeltaLakeScanNode node = newScanNode();
        QueryScopedCredentials credentials = Mockito.mock(QueryScopedCredentials.class);
        Deencapsulation.setField(node, "queryScopedCredentials", credentials);

        GetRemoteFilesParams params = node.buildGetRemoteFilesParams(7, context(true, 11, 22, 33));
        Assertions.assertFalse(params.hasScanBudget());
        Assertions.assertSame(credentials, params.getQueryScopedCredentials());
    }
}
