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

package com.starrocks.connector.odps;

import com.aliyun.odps.OdpsException;
import com.aliyun.odps.table.read.TableBatchReadSession;
import com.aliyun.odps.table.read.split.InputSplit;
import com.aliyun.odps.table.read.split.impl.IndexedInputSplit;
import com.aliyun.odps.table.read.split.impl.RowRangeInputSplit;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Maps;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.OdpsTable;
import com.starrocks.planner.OdpsScanNode;
import com.starrocks.planner.PlanNodeId;
import com.starrocks.planner.TupleDescriptor;
import com.starrocks.planner.TupleId;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.base.ColumnRefSet;
import com.starrocks.sql.optimizer.operator.ScanOperatorPredicates;
import com.starrocks.sql.optimizer.operator.logical.LogicalOdpsScanOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalOdpsScanOperator;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.rule.implementation.OdpsScanImplementationRule;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.sql.plan.PlanFragmentBuilder;
import com.starrocks.thrift.THdfsScanRange;
import com.starrocks.thrift.TResultSinkType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.StringType;
import mockit.Mocked;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.mockito.Mockito.when;

public class OdpsScanTest extends MockedBase {

    static ColumnRefOperator intColumnOperator = new ColumnRefOperator(1, IntegerType.INT, "id", true);
    static ColumnRefOperator strColumnOperator = new ColumnRefOperator(2, StringType.STRING, "name", true);

    static Map<ColumnRefOperator, Column> scanColumnMap = new HashMap<>() {
        {
            put(intColumnOperator, new Column("id", IntegerType.INT));
            put(strColumnOperator, new Column("name", StringType.STRING));
        }
    };

    static OdpsTable odpsTable;
    static LogicalOdpsScanOperator logicalOdpsScanOperator;
    static PhysicalOdpsScanOperator physicalOdpsScanOperator;
    static OdpsScanImplementationRule odpsRule = new OdpsScanImplementationRule();

    @Mocked
    static OptimizerContext optimizerContext;

    @BeforeAll
    public static void setUp() throws OdpsException, IOException {
        initMock();
        odpsTable = new OdpsTable("catalog", table);
        logicalOdpsScanOperator = new LogicalOdpsScanOperator(odpsTable,
                scanColumnMap, Maps.newHashMap(), -1,
                new BinaryPredicateOperator(BinaryType.EQ,
                        new ColumnRefOperator(1, IntegerType.INT, "id", true),
                        ConstantOperator.createInt(1)));
        OptExpression scan = new OptExpression(logicalOdpsScanOperator);
        List<OptExpression> transform = odpsRule.transform(scan, optimizerContext);
        physicalOdpsScanOperator = (PhysicalOdpsScanOperator) transform.get(0).getOp();
    }

    @Test
    public void testPhysicalOdpsScanOperator() {
        ScanOperatorPredicates scanOperatorPredicates = physicalOdpsScanOperator.getScanOperatorPredicates();
        Assertions.assertNotNull(scanOperatorPredicates);
        ColumnRefSet usedColumns = physicalOdpsScanOperator.getUsedColumns();
        Assertions.assertNotNull(usedColumns);
        Assertions.assertEquals(2, usedColumns.size());
    }

    @Test
    public void testPlanFragmentBuilder(@Mocked com.starrocks.qe.ConnectContext connectContext,
                                        @Mocked ColumnRefFactory columnRefFactory) {
        when(odpsSplitsInfo.getSplits()).thenReturn(ImmutableList.of(new RowRangeInputSplit("sessionId", 0, 2)));
        when(odpsSplitsInfo.getSplitPolicy()).thenReturn(OdpsSplitsInfo.SplitPolicy.ROW_OFFSET);
        OptExpression phys = new OptExpression(physicalOdpsScanOperator);
        ExecPlan plan = PlanFragmentBuilder.createPhysicalPlan(phys, connectContext,
                physicalOdpsScanOperator.getOutputColumns(), columnRefFactory,
                ImmutableList.of("id"), TResultSinkType.FILE, true);
        Assertions.assertNotNull(plan);
        Assertions.assertEquals("id", plan.getColNames().get(0));
    }

    @Test
    public void testLogicalOdpsScanOperatorBuilder() {
        LogicalOdpsScanOperator.Builder builder = new LogicalOdpsScanOperator.Builder();
        LogicalOdpsScanOperator cloneOperator = builder.withOperator(logicalOdpsScanOperator).build();
        Assertions.assertEquals(logicalOdpsScanOperator, cloneOperator);
    }

    @Test
    public void testOdpsSplitsInfo(@Mocked TableBatchReadSession session) {
        OdpsSplitsInfo splitsInfo =
                new OdpsSplitsInfo(ImmutableList.of(new IndexedInputSplit("sessionId", 1)), session,
                        OdpsSplitsInfo.SplitPolicy.SIZE, Map.of(), false);
        OdpsSplitsInfo.SplitPolicy splitPolicy = splitsInfo.getSplitPolicy();
        String serializeSession = splitsInfo.getSerializeSession();
        List<InputSplit> splits = splitsInfo.getSplits();
        Assertions.assertEquals(OdpsSplitsInfo.SplitPolicy.SIZE, splitPolicy);
        Assertions.assertFalse(splitsInfo.useNativeReader());
        Assertions.assertEquals(1, splits.size());
        Assertions.assertNotNull(serializeSession);
    }

    @Test
    public void testReaderSelectionIsIndependentOfTableDataResource() {
        OdpsSplitsInfo jni = new OdpsSplitsInfo(List.of(), tableBatchReadSession, OdpsSplitsInfo.SplitPolicy.SIZE,
                Map.of("table_data_resource", "/api/storage/v1/test"), false);
        OdpsSplitsInfo nativeScan = new OdpsSplitsInfo(List.of(), tableBatchReadSession, OdpsSplitsInfo.SplitPolicy.SIZE,
                Map.of(), true);
        Assertions.assertFalse(jni.useNativeReader());
        Assertions.assertTrue(nativeScan.useNativeReader());
    }

    @Test
    public void testPlannedReaderIsUsedForBothSplitPolicies() {
        TupleDescriptor tuple = new TupleDescriptor(new TupleId(0));
        tuple.setTable(odpsTable);
        when(odpsSplitsInfo.getSerializeSession()).thenReturn("serialized");
        for (boolean nativeReader : new boolean[] {true, false}) {
            when(odpsSplitsInfo.useNativeReader()).thenReturn(nativeReader);
            when(odpsSplitsInfo.getProperties()).thenReturn(
                    nativeReader ? Map.of("table_data_resource", "/api/storage/v1/test") : Map.of());
            for (OdpsSplitsInfo.SplitPolicy policy : OdpsSplitsInfo.SplitPolicy.values()) {
                boolean size = policy == OdpsSplitsInfo.SplitPolicy.SIZE;
                InputSplit split = size ? new IndexedInputSplit("id", 7) : new RowRangeInputSplit("id", 7, 13);
                when(odpsSplitsInfo.getSplits()).thenReturn(List.of(split));
                when(odpsSplitsInfo.getSplitPolicy()).thenReturn(policy);
                OdpsScanNode node = new OdpsScanNode(new PlanNodeId(1), tuple, "ODPS");
                node.setupScanRangeLocations(tuple, null, List.of());
                THdfsScanRange range = node.getScanRangeLocations(0).get(0).getScan_range().getHdfs_scan_range();
                Assertions.assertEquals(nativeReader, node.getExplainString().contains("ODPS READER: NATIVE"));
                Assertions.assertEquals(!nativeReader, range.isUse_odps_jni_reader());
                Map<String, String> params = range.getOdps_split_infos();
                Assertions.assertEquals(nativeReader, params.containsKey("table_data_resource"));
                Assertions.assertEquals(!nativeReader, params.containsKey("read_session"));
                Assertions.assertEquals("id", params.get("session_id"));
                Assertions.assertEquals("7", params.get(size ? "split_index" : "start_index"));
                Assertions.assertEquals(size ? null : "13", params.get("num_record"));
            }
        }
    }
}
