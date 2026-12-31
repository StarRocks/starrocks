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

package com.starrocks.sql.optimizer.rule.transformation.materialization.compensation;

import com.google.common.collect.Lists;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.PaimonTable;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.common.tvr.TvrTableDelta;
import com.starrocks.common.tvr.TvrTableSnapshot;
import com.starrocks.common.tvr.TvrVersionRange;
import com.starrocks.connector.MockedMetadataMgr;
import com.starrocks.connector.paimon.PaimonMetadata;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.MetadataMgr;
import com.starrocks.sql.ast.PartitionValue;
import com.starrocks.sql.common.PRangeCell;
import com.starrocks.sql.optimizer.operator.logical.LogicalPaimonScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalScanOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.plan.PlanTestBase;
import com.starrocks.type.DateType;
import com.starrocks.type.VarcharType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class ExternalTableCompensationTest extends PlanTestBase {
    private MetadataMgr originalMetadataMgr;
    private PaimonMetadata paimonMetadata;
    private PaimonTable staleTable;
    private PaimonTable currentTable;
    private Column pk;
    private Column pt;

    @BeforeEach
    public void installMockedMetadataMgr() throws Exception {
        originalMetadataMgr = GlobalStateMgr.getCurrentState().getMetadataMgr();

        pk = new Column("pk", VarcharType.VARCHAR);
        pt = new Column("pt", DateType.DATE);

        org.apache.paimon.table.Table nativeTable = mock(org.apache.paimon.table.Table.class);
        RowType rowType = mock(RowType.class);
        when(rowType.getFields()).thenReturn(List.of(
                new DataField(0, "pk", DataTypes.STRING()),
                new DataField(1, "pt", DataTypes.DATE())));
        when(nativeTable.rowType()).thenReturn(rowType);
        when(nativeTable.partitionKeys()).thenReturn(List.of("pt"));
        when(nativeTable.uuid()).thenReturn("uuid-1");

        staleTable = new PaimonTable("paimon0", "db", "tbl", List.of(pk, pt), nativeTable);
        currentTable = new PaimonTable("paimon0", "db", "tbl", List.of(pk, pt), nativeTable);

        paimonMetadata = mock(PaimonMetadata.class);
        when(paimonMetadata.getTable(any(ConnectContext.class), eq("db"), eq("tbl"))).thenReturn(currentTable);
        when(paimonMetadata.getTableVersionRange(eq("db"), eq(currentTable), eq(Optional.empty()), eq(Optional.empty())))
                .thenReturn(TvrTableSnapshot.of(2L));

        MockedMetadataMgr mockedMetadataMgr = new MockedMetadataMgr(
                GlobalStateMgr.getCurrentState().getLocalMetastore(),
                GlobalStateMgr.getCurrentState().getConnectorMgr());
        mockedMetadataMgr.registerMockedMetadata("paimon0", paimonMetadata);
        GlobalStateMgr.getCurrentState().setMetadataMgr(mockedMetadataMgr);
    }

    @AfterEach
    public void restoreMetadataMgr() {
        GlobalStateMgr.getCurrentState().setMetadataMgr(originalMetadataMgr);
    }

    @Test
    public void testPaimonCompensationRebindsLatestSnapshot() throws Exception {
        LogicalPaimonScanOperator scanOperator =
                newPaimonScanOperator(TvrTableSnapshot.of(1L));

        LogicalScanOperator compensated = newCompensation().compensateImpl(null, newMv(), scanOperator);

        Assertions.assertNotNull(compensated);
        // The table object is kept so the plan's column maps and slot types stay consistent with it.
        Assertions.assertSame(staleTable, compensated.getTable());
        Assertions.assertEquals(TvrTableSnapshot.of(2L), compensated.getTvrVersionRange());
        verify(paimonMetadata).invalidateCachedTable("db", "tbl");
    }

    @Test
    public void testPaimonCompensationResolvesSnapshotOnceForEveryScan() throws Exception {
        MaterializedView mv = newMv();
        ExternalTableCompensation compensation = newCompensation();

        LogicalScanOperator first =
                compensation.compensateImpl(null, mv, newPaimonScanOperator(TvrTableSnapshot.of(1L)));
        LogicalScanOperator second =
                compensation.compensateImpl(null, mv, newPaimonScanOperator(TvrTableSnapshot.of(1L)));

        Assertions.assertSame(staleTable, first.getTable());
        Assertions.assertSame(staleTable, second.getTable());
        Assertions.assertEquals(TvrTableSnapshot.of(2L), first.getTvrVersionRange());
        Assertions.assertEquals(TvrTableSnapshot.of(2L), second.getTvrVersionRange());
        verify(paimonMetadata).invalidateCachedTable("db", "tbl");
        verify(paimonMetadata).getTableVersionRange("db", currentTable, Optional.empty(), Optional.empty());
    }

    @Test
    public void testPaimonCompensationKeepsExplicitTimeTravelRange() throws Exception {
        TvrVersionRange timeTravelRange = TvrTableDelta.of(Optional.of(1L), Optional.of(1L));
        LogicalPaimonScanOperator scanOperator = newPaimonScanOperator(timeTravelRange);

        LogicalScanOperator compensated = newCompensation().compensateImpl(null, newMv(), scanOperator);

        Assertions.assertNotNull(compensated);
        Assertions.assertSame(staleTable, compensated.getTable());
        Assertions.assertEquals(timeTravelRange, compensated.getTvrVersionRange());
        verify(paimonMetadata, never()).invalidateCachedTable("db", "tbl");
    }

    private LogicalPaimonScanOperator newPaimonScanOperator(TvrVersionRange versionRange) {
        ColumnRefOperator pkRef = new ColumnRefOperator(1, VarcharType.VARCHAR, "pk", true);
        ColumnRefOperator ptRef = new ColumnRefOperator(2, DateType.DATE, "pt", true);
        return new LogicalPaimonScanOperator(
                staleTable,
                Map.of(pkRef, pk, ptRef, pt),
                Map.of(pk, pkRef, pt, ptRef),
                -1,
                null,
                versionRange);
    }

    private MaterializedView newMv() {
        MaterializedView mv = mock(MaterializedView.class);
        when(mv.getRefBaseTablePartitionColumns()).thenReturn(Map.of(staleTable, List.of(pt)));
        return mv;
    }

    private ExternalTableCompensation newCompensation() throws Exception {
        PartitionKey partitionKey = PartitionKey.createPartitionKey(
                List.of(new PartitionValue("2024-01-01")), List.of(pt));
        return new ExternalTableCompensation(staleTable, Lists.newArrayList(PRangeCell.of(partitionKey)));
    }
}