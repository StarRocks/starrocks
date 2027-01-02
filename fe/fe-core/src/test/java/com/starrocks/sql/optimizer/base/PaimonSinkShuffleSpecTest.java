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

package com.starrocks.sql.optimizer.base;

import com.google.gson.JsonParser;
import com.starrocks.catalog.PaimonTable;
import com.starrocks.connector.ConnectorSinkShuffleMode;
import com.starrocks.planner.DataPartition;
import com.starrocks.planner.DescriptorTable;
import com.starrocks.planner.EmptySetNode;
import com.starrocks.planner.ExchangeNode;
import com.starrocks.planner.PlanFragment;
import com.starrocks.planner.PlanNode;
import com.starrocks.planner.ProjectNode;
import com.starrocks.planner.SlotDescriptor;
import com.starrocks.planner.SlotId;
import com.starrocks.planner.TupleDescriptor;
import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.thrift.TCloudConfiguration;
import com.starrocks.thrift.TPaimonTableSink;
import com.starrocks.thrift.TPartitionType;
import com.starrocks.thrift.TPlanNode;
import com.starrocks.thrift.TPlanNodeType;
import com.starrocks.type.IntegerType;
import org.apache.paimon.table.FileStoreTable;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class PaimonSinkShuffleSpecTest {
    @Test
    public void testEveryFixedLayoutForcesRoutingEvenNeverAndUnpartitioned() {
        SessionVariable never = mock(SessionVariable.class);
        when(never.getConnectorSinkShuffleMode()).thenReturn(ConnectorSinkShuffleMode.NEVER);
        for (Map<String, String> options : List.of(Map.of("bucket", "1"),
                Map.of("bucket", "17", "bucket-key", "id"))) {
            FileStoreTable nativeTable = mock(FileStoreTable.class);
            when(nativeTable.options()).thenReturn(options);
            PaimonTable table = mock(PaimonTable.class);
            when(table.getNativeTable()).thenReturn(nativeTable);
            Assertions.assertInstanceOf(PaimonSinkShuffleSpec.class, ConnectorSinkShuffleSpec.forTable(table).orElseThrow());
            Assertions.assertTrue(new PaimonSinkShuffleSpec(table).shouldShuffle(null, never));
        }
        FileStoreTable unaware = mock(FileStoreTable.class);
        when(unaware.options()).thenReturn(Map.of("bucket", "-1"));
        PaimonTable table = mock(PaimonTable.class);
        when(table.getNativeTable()).thenReturn(unaware);
        Assertions.assertFalse(new PaimonSinkShuffleSpec(table).shouldShuffle(null, never));
    }

    @Test
    public void testFinalExchangeRoutesNativeBucketNotRawBucketKey() throws Exception {
        for (DataPartition sourcePartition : List.of(DataPartition.RANDOM, DataPartition.UNPARTITIONED)) {
            ExecPlan plan = inputPlan(sourcePartition);
            PlanNode oldRoot = plan.getTopFragment().getPlanRoot();
            List<Expr> sourceExprs = List.copyOf(plan.getOutputExprs());
            oldRoot.setLimit(5); // Existing LIMIT/gather remains BELOW the mandatory native calculation.
            TPaimonTableSink sink = sink(7);
            int bucket = PaimonSinkShuffleSpec.installBucketRouting(plan, sink);
            PlanFragment output = plan.getTopFragment();
            Assertions.assertInstanceOf(ExchangeNode.class, output.getPlanRoot());
            Assertions.assertEquals(TPartitionType.HASH_PARTITIONED, output.getDataPartition().getType());
            List<Expr> keys = output.getDataPartition().getPartitionExprs();
            Assertions.assertEquals(2, keys.size());
            Assertions.assertEquals(new SlotId(bucket), ((SlotRef) keys.get(1)).getSlotId());
            // Native bucket key 'id' is schema index 1, while the only other route key is partition 'p'.
            Assertions.assertEquals(((SlotRef) plan.getOutputExprs().get(0)).getSlotId(),
                    ((SlotRef) keys.get(0)).getSlotId());
            Assertions.assertNotEquals(((SlotRef) plan.getOutputExprs().get(1)).getSlotId(),
                    ((SlotRef) keys.get(0)).getSlotId());
            Assertions.assertEquals(2, plan.getOutputExprs().size()); // No route column in native RecordBatch.
            PlanFragment sender = plan.getFragments().get(1);
            Assertions.assertEquals(3, sender.getOutputExprs().size());
            ProjectNode routing = (ProjectNode) sender.getPlanRoot();
            Assertions.assertSame(oldRoot, routing.getChild(0));
            for (int i = 0; i < sourceExprs.size(); ++i) {
                SlotRef outputSlot = (SlotRef) plan.getOutputExprs().get(i);
                SlotRef input = (SlotRef) routing.getSlotMap().get(outputSlot.getSlotId());
                Assertions.assertEquals(((SlotRef) sourceExprs.get(i)).getSlotId(), input.getSlotId());
            }
            Assertions.assertEquals(5, oldRoot.getLimit());
            FunctionCallExpr function = (FunctionCallExpr) routing.getSlotMap().get(new SlotId(bucket));
            Assertions.assertEquals("__paimon_bucket", function.getFunctionName());
            Assertions.assertFalse(function.isNullable());
            FunctionCallExpr row = (FunctionCallExpr) function.getChild(1);
            Assertions.assertEquals(((SlotRef) sourceExprs.get(1)).getSlotId(),
                    ((SlotRef) row.getChild(0)).getSlotId());
            var config = JsonParser.parseString(((StringLiteral) function.getChild(0)).getStringValue()).getAsJsonObject();
            Assertions.assertEquals("default", config.get("algorithm").getAsString());
            Assertions.assertEquals(1, config.getAsJsonArray("fields").size());
            Assertions.assertEquals("id", config.getAsJsonArray("fields").get(0).getAsJsonObject().get("name").getAsString());
            Assertions.assertFalse(config.has("location"));
            Assertions.assertFalse(config.has("cloud_configuration"));
            TPlanNode wire = routing.treeToThrift().getNodes().get(0);
            Assertions.assertEquals(TPlanNodeType.PROJECT_NODE, wire.getNode_type());
            var functionNodes = wire.getProject_node().getSlot_map().get(bucket).getNodes();
            Assertions.assertEquals(10360, functionNodes.get(0).getFn().getFid());
            Assertions.assertEquals(170500, functionNodes.get(2).getFn().getFid());
            Assertions.assertFalse(sink.isSetBucket_routed()); // No premature promise to the writer.
        }
    }

    @Test
    public void testRoutingPreservesExistingProjectAndNullableInputSlots() {
        ExecPlan plan = inputPlan(DataPartition.RANDOM);
        PlanFragment source = plan.getTopFragment();
        List<Expr> inputExprs = List.copyOf(plan.getOutputExprs());
        TupleDescriptor tuple = plan.getDescTbl().createTupleDescriptor();
        Map<SlotId, Expr> projection = new LinkedHashMap<>();
        plan.getOutputExprs().clear();
        for (int i = 0; i < inputExprs.size(); ++i) {
            SlotDescriptor slot = plan.getDescTbl().addSlotDescriptor(tuple, new SlotId(200 + i));
            slot.setType(IntegerType.INT);
            slot.setIsNullable(i == 0);
            slot.setIsMaterialized(true);
            projection.put(slot.getId(), inputExprs.get(i));
            plan.getOutputExprs().add(new SlotRef(slot));
        }
        tuple.computeMemLayout();
        ProjectNode upstream = new ProjectNode(plan.getNextNodeId(), tuple, source.getPlanRoot(), projection, Map.of());
        upstream.setLimit(3);
        source.setPlanRoot(upstream);
        source.setOutputExprs(plan.getOutputExprs());

        int bucket = PaimonSinkShuffleSpec.installBucketRouting(plan, sink(7));
        ProjectNode routing = (ProjectNode) source.getPlanRoot();
        Assertions.assertSame(upstream, routing.getChild(0));
        Assertions.assertEquals(3, upstream.getLimit());
        SlotRef partition = (SlotRef) plan.getOutputExprs().get(0);
        Assertions.assertTrue(partition.isNullable());
        Assertions.assertEquals(new SlotId(200), ((SlotRef) routing.getSlotMap().get(partition.getSlotId())).getSlotId());
        FunctionCallExpr fn = (FunctionCallExpr) routing.getSlotMap().get(new SlotId(bucket));
        FunctionCallExpr row = (FunctionCallExpr) fn.getChild(1);
        Assertions.assertEquals(new SlotId(201), ((SlotRef) row.getChild(0)).getSlotId());
    }

    @Test
    public void testBucketRoutingUsesPaimonBucketFunctionType() {
        for (String algorithm : List.of("mod", "hive")) {
            ExecPlan plan = inputPlan(DataPartition.RANDOM);
            TPaimonTableSink sink = sink(17);
            sink.setOptions(Map.of("bucket", "17", "bucket-function.type", algorithm));
            int bucket = PaimonSinkShuffleSpec.installBucketRouting(plan, sink);
            ProjectNode routing = (ProjectNode) plan.getFragments().get(1).getPlanRoot();
            FunctionCallExpr fn = (FunctionCallExpr) routing.getSlotMap().get(new SlotId(bucket));
            String json = ((StringLiteral) fn.getChild(0)).getStringValue();
            var config = JsonParser.parseString(json).getAsJsonObject();
            Assertions.assertEquals(algorithm, config.get("algorithm").getAsString());
        }
    }

    @Test
    public void testCompositeAndEmptyBucketKeysUseOnlyKeyExpressions() {
        for (List<String> names : List.of(List.of("p", "id"), List.<String>of())) {
            ExecPlan plan = inputPlan(DataPartition.RANDOM);
            TPaimonTableSink sink = sink(17);
            sink.setBucket_columns(names);
            sink.setOptions(Map.of("bucket", "17", "access_key", "must-not-enter-the-function"));
            int bucket = PaimonSinkShuffleSpec.installBucketRouting(plan, sink);
            ProjectNode routing = (ProjectNode) plan.getFragments().get(1).getPlanRoot();
            FunctionCallExpr fn = (FunctionCallExpr) routing.getSlotMap().get(new SlotId(bucket));
            String json = ((StringLiteral) fn.getChild(0)).getStringValue();
            Assertions.assertFalse(json.contains("must-not-enter-the-function"));
            var config = JsonParser.parseString(json).getAsJsonObject();
            Assertions.assertEquals(names.size(), config.getAsJsonArray("fields").size());
            FunctionCallExpr row = (FunctionCallExpr) fn.getChild(1);
            if (names.isEmpty()) {
                Assertions.assertTrue(row.getChild(0).isConstant());
            } else {
                Assertions.assertEquals(2, row.getChildren().size());
                Assertions.assertTrue(row.getChildren().stream().allMatch(SlotRef.class::isInstance));
            }
        }
    }

    @Test
    public void testUnpartitionedFixedLayoutStillUsesNativeBucketAndKeepsParallelWriters() {
        ExecPlan plan = inputPlan(DataPartition.RANDOM);
        TPaimonTableSink sink = sink(13);
        sink.setPartition_columns(List.of());
        int bucket = PaimonSinkShuffleSpec.installBucketRouting(plan, sink);
        PlanFragment output = plan.getTopFragment();
        output.setPipelineDop(8);
        Assertions.assertEquals(8, output.getPipelineDop());
        Assertions.assertEquals(1, output.getDataPartition().getPartitionExprs().size());
        Assertions.assertEquals(new SlotId(bucket),
                ((SlotRef) output.getDataPartition().getPartitionExprs().get(0)).getSlotId());
        Assertions.assertFalse(output.isUseRuntimeAdaptiveDop());
        Assertions.assertTrue(bucket > 101); // Does not collide with explicit optimizer slot IDs.
    }

    @Test
    public void testAppendUnawareIsUnchangedAndInvalidContractsFailClosed() {
        ExecPlan plan = inputPlan(DataPartition.RANDOM);
        PlanFragment original = plan.getTopFragment();
        TPaimonTableSink unaware = sink(-1);
        Assertions.assertEquals(-1, PaimonSinkShuffleSpec.installBucketRouting(plan, unaware));
        Assertions.assertSame(original, plan.getTopFragment());
        unaware.setPrimary_key_columns(List.of("id"));
        Assertions.assertThrows(SemanticException.class, () -> PaimonSinkShuffleSpec.installBucketRouting(plan, unaware));
        TPaimonTableSink incomplete = sink(3);
        incomplete.setColumn_names(List.of("p"));
        Assertions.assertThrows(SemanticException.class,
                () -> PaimonSinkShuffleSpec.installBucketRouting(plan, incomplete));
        TPaimonTableSink oversized = sink(3);
        oversized.setSchema_json("x".repeat(1024 * 1024));
        Assertions.assertThrows(SemanticException.class,
                () -> PaimonSinkShuffleSpec.installBucketRouting(plan, oversized));
    }

    private static ExecPlan inputPlan(DataPartition partition) {
        ExecPlan plan = new ExecPlan();
        plan.getConnectContext().getSessionVariable().setEnablePipelineEngine(true);
        DescriptorTable descriptors = plan.getDescTbl();
        TupleDescriptor tuple = descriptors.createTupleDescriptor();
        // Explicit optimizer IDs deliberately leave the automatic allocator behind.
        for (int i = 0; i < 2; ++i) {
            SlotDescriptor slot = descriptors.addSlotDescriptor(tuple, new SlotId(100 + i));
            slot.setType(IntegerType.INT);
            slot.setIsNullable(false);
            slot.setIsMaterialized(true);
            plan.getOutputExprs().add(new SlotRef(slot));
        }
        tuple.computeMemLayout();
        EmptySetNode source = new EmptySetNode(plan.getNextNodeId(), new ArrayList<>(tuple.getId().asList()));
        PlanFragment fragment = new PlanFragment(plan.getNextFragmentId(), source, partition);
        fragment.setOutputExprs(plan.getOutputExprs());
        plan.getFragments().add(fragment);
        return plan;
    }

    private static TPaimonTableSink sink(int buckets) {
        TPaimonTableSink sink = new TPaimonTableSink();
        sink.setBucket_count(buckets);
        sink.setColumn_names(List.of("p", "id"));
        sink.setPartition_columns(List.of("p"));
        sink.setBucket_columns(List.of("id"));
        sink.setPrimary_key_columns(List.of());
        sink.setWriter_protocol_version(1);
        sink.setLocation("file:///unused");
        sink.setTable_identity("routing-test");
        sink.setSchema_id(9);
        sink.setSchema_json("{\"fields\":[{\"name\":\"p\",\"type\":\"INT\"},{\"name\":\"id\",\"type\":\"INT\"}]}");
        sink.setTime_zone("UTC");
        sink.setOptions(Map.of("bucket", Integer.toString(buckets), "bucket-key", "id"));
        sink.setCloud_configuration(new TCloudConfiguration());
        return sink;
    }
}
