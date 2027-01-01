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

package com.starrocks.sql.plan;

import com.starrocks.catalog.AggregateFunction;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.common.FeConstants;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.sql.RankingWindowUtils;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.common.ErrorType;
import com.starrocks.sql.common.StarRocksPlannerException;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.RowOutputInfo;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.base.LogicalProperty;
import com.starrocks.sql.optimizer.base.OrderSpec;
import com.starrocks.sql.optimizer.base.Ordering;
import com.starrocks.sql.optimizer.base.PhysicalPropertySet;
import com.starrocks.sql.optimizer.operator.SortPhase;
import com.starrocks.sql.optimizer.operator.TopNType;
import com.starrocks.sql.optimizer.operator.UKFKConstraints;
import com.starrocks.sql.optimizer.operator.logical.LogicalWindowOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalTopNOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalValuesOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalWindowOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.property.DomainProperty;
import com.starrocks.sql.optimizer.rewrite.AggregateDistinctUtils;
import com.starrocks.sql.optimizer.rule.tree.RewriteDistinctAggregateRule;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.sql.optimizer.validate.DistinctAggregateValidator;
import com.starrocks.type.ArrayType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.StructType;
import com.starrocks.type.Type;
import com.starrocks.utframe.StarRocksAssert;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class WindowDistinctLoweringTest extends PlanTestBase {
    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        new StarRocksAssert(connectContext).withTable("create table window_distinct (" +
                "id int, g int, x int, s varchar(12), d date, ts datetime, a array<int>, " +
                "m map<int,int>, st struct<x int>, j json, b varbinary, dec decimal(18,2)) " +
                "duplicate key(id) distributed by hash(id) buckets 3 properties('replication_num'='1')");
    }

    private List<PhysicalWindowOperator> windows(String sql) throws Exception {
        List<PhysicalWindowOperator> result = new ArrayList<>();
        Utils.extractOperator(getExecPlan(sql).getPhysicalPlan(), result, op -> op instanceof PhysicalWindowOperator);
        return result;
    }

    @Test
    public void testUnsplitBindingsAndNativeFallback() throws Exception {
        for (String column : List.of("x", "s", "d", "ts", "dec", "a", "m", "st", "j", "b")) {
            List<PhysicalWindowOperator> result = windows("select array_agg(distinct " + column + ") over() " +
                    "from window_distinct");
            assertEquals(1, result.size(), column);
            CallOperator call = result.get(0).getAnalyticCall().values().iterator().next();
            assertFalse(call.isDistinct(), column);
            AggregateFunction function = (AggregateFunction) call.getFunction();
            assertEquals(call.getType(), function.getReturnType(), column);
            if (List.of("a", "m", "st", "j", "b").contains(column)) {
                assertEquals(FunctionSet.ARRAY_AGG, call.getFnName(), column);
                assertTrue(function.isDistinct(), column);
            } else {
                assertEquals(FunctionSet.ARRAY_AGG_DISTINCT, call.getFnName(), column);
            }
        }
    }

    @Test
    public void testOrderedAndFramedWindows() throws Exception {
        for (String clause : List.of("over()", "over(partition by g order by id)",
                "over(partition by g order by id range between 1 preceding and current row)")) {
            CallOperator call = windows("select array_agg(distinct d order by id) " + clause +
                    " from window_distinct").get(0).getAnalyticCall().values().iterator().next();
            assertEquals(FunctionSet.ARRAY_AGG, call.getFnName());
            assertFalse(call.isDistinct());
            AggregateFunction function = (AggregateFunction) call.getFunction();
            assertTrue(function.isDistinct());
            assertEquals(List.of(true), function.getIsAscOrder());
        }
    }

    @Test
    public void testAlreadyDedicatedDistinctBinding() {
        Type type = new ArrayType(IntegerType.INT);
        ColumnRefOperator input = new ColumnRefOperator(1, IntegerType.INT, "x", true);
        ColumnRefOperator output = new ColumnRefOperator(2, type, "a", true);
        var function = ExprUtils.getArrayAggDistinctFunction(new Type[] {IntegerType.INT});
        CallOperator call = new CallOperator(FunctionSet.ARRAY_AGG_DISTINCT, type, List.of(input), function, true);
        PhysicalWindowOperator window = new PhysicalWindowOperator(Map.of(output, call), List.of(), List.of(),
                null, List.of(), false, false, null, List.of(), false, false, -1, null, null);
        CallOperator rewritten = AggregateDistinctUtils.rewriteForExecution(call, window);
        assertEquals(FunctionSet.ARRAY_AGG_DISTINCT, rewritten.getFnName());
        assertFalse(rewritten.isDistinct());
        assertSame(function, rewritten.getFunction());
        assertTrue(call.isDistinct());
    }

    @Test
    public void testMixedDistinctResolvedBeforeRankSplitting() throws Exception {
        String inner = "select g, row_number() over(partition by g order by id) rn, " +
                "array_agg(distinct x) over(partition by g) a, count(distinct x) over(partition by g) c, " +
                "sum(distinct x) over(partition by g) s, avg(distinct x) over(partition by g) av, " +
                "count(*) over(partition by g) ordinary from window_distinct";
        for (String suffix : List.of("where rn <= 1", "order by rn limit 1")) {
            String sql = "select * from (" + inner + ") q " + suffix;
            String plan = getFragmentPlan(sql);
            assertContains(plan, "JOIN", "AGGREGATE");
            for (PhysicalWindowOperator window : windows(sql)) {
                assertFalse(window.isInputIsBinary());
                assertTrue(window.getAnalyticCall().values().stream().noneMatch(CallOperator::isDistinct));
            }
        }
    }

    @Test
    public void testOrdinaryRankPreAggregationAndPruning() throws Exception {
        for (String extra : List.of("", ", array_agg(x order by id) over(partition by g) unused")) {
            String sql = "select g, rn, c from (select g, row_number() over(partition by g order by id) rn, " +
                    "count(x) over(partition by g) c" + extra + " from window_distinct) q where rn <= 1";
            assertContains(getFragmentPlan(sql), "pre agg functions:", "count(");
        }
    }

    @Test
    public void testProjectedWindowsKeepRankPushdown() throws Exception {
        String inner = "select g, x, row_number() over(partition by g order by id) rn, " +
                "count(x) over(partition by g) c, sum(x) over(partition by g) s from window_distinct";
        for (int limit : new int[] {1, 2}) {
            for (String sql : List.of("select g, rn, c, s from (" + inner + ") q where rn <= " + limit,
                    "select g, rn, c, s, y from (select g, rn, c, s, x+1 y from (" + inner +
                            ") q) p where rn <= " + limit)) {
                assertContains(getFragmentPlan(sql), "PARTITION-TOP-N", "pre agg functions:", "count(", "sum(");
            }
        }
    }

    @Test
    public void testArrayRankPreservesNativeStateForBothRules() throws Exception {
        for (String suffix : List.of("where rn <= 1", "order by rn limit 1")) {
            String sql = "select * from (select g, row_number() over(partition by g order by id) rn, " +
                    "array_agg(distinct x) over(partition by g) a from window_distinct) q " + suffix;
            OptExpression root = getExecPlan(sql).getPhysicalPlan();
            List<PhysicalTopNOperator> topNs = new ArrayList<>();
            Utils.extractOperator(root, topNs, op -> op instanceof PhysicalTopNOperator);
            PhysicalTopNOperator topN = topNs.stream().filter(op -> op.getPreAggCall() != null &&
                    !op.getPreAggCall().isEmpty()).findFirst().orElseThrow();
            CallOperator local = topN.getPreAggCall().values().iterator().next();
            PhysicalWindowOperator merge = windows(sql).stream().filter(PhysicalWindowOperator::isInputIsBinary)
                    .findFirst().orElseThrow();
            CallOperator global = merge.getAnalyticCall().values().iterator().next();
            for (CallOperator call : List.of(local, global)) {
                assertEquals(FunctionSet.ARRAY_AGG, call.getFnName());
                assertFalse(call.isDistinct());
                assertTrue(((AggregateFunction) call.getFunction()).isDistinct());
            }
            assertEquals(local.getType(), global.getChild(0).getType());
            assertEquals(local.getType(), ((AggregateFunction) global.getFunction()).getIntermediateType());
            DistinctAggregateValidator.getInstance().validate(root, null);
        }
    }

    @Test
    public void testDictionaryEncodedArrayRank() throws Exception {
        boolean mock = FeConstants.USE_MOCK_DICT_MANAGER;
        boolean unitTest = FeConstants.runningUnitTest;
        boolean lowCardinality = connectContext.getSessionVariable().isEnableLowCardinalityOptimize();
        try {
            FeConstants.USE_MOCK_DICT_MANAGER = true;
            FeConstants.runningUnitTest = true;
            connectContext.getSessionVariable().setEnableLowCardinalityOptimize(true);
            String sql = "select * from (select s, row_number() over(partition by s order by id) rn, " +
                    "array_agg(distinct cast(x as varchar(12))) over(partition by s) a " +
                    "from window_distinct) q where rn <= 1";
            String plan = getFragmentPlan(sql);
            assertContains(plan, "Decode", "pre agg functions:");
            OptExpression root = getExecPlan(sql).getPhysicalPlan();
            DistinctAggregateValidator.getInstance().validate(root, null);
        } finally {
            FeConstants.USE_MOCK_DICT_MANAGER = mock;
            FeConstants.runningUnitTest = unitTest;
            connectContext.getSessionVariable().setEnableLowCardinalityOptimize(lowCardinality);
        }
    }

    @Test
    public void testDisabledDistinctRewriteErrorsIndependentlyOfRankAndValidation() throws Exception {
        var session = connectContext.getSessionVariable();
        boolean distinct = session.isEnableDistinctAggOverWindow();
        boolean preAgg = session.getEnablePushDownPreAggWithRank();
        boolean validation = session.getEnablePlanValidation();
        try {
            session.setEnableDistinctAggOverWindow(false);
            for (boolean enabled : List.of(false, true)) {
                Deencapsulation.setField(session, "enablePushDownPreAggWithRank", enabled);
                for (boolean validate : List.of(false, true)) {
                    session.setEnablePlanValidation(validate);
                    for (String fn : List.of("count", "sum", "avg")) {
                        String inner = "select g, row_number() over(partition by g order by id) rn, " + fn +
                                "(distinct x) over(partition by g) v from window_distinct";
                        for (String suffix : List.of("", "where rn <= 1", "order by rn limit 1")) {
                            StarRocksPlannerException error = assertThrows(StarRocksPlannerException.class,
                                    () -> getFragmentPlan("select * from (" + inner + ") q " + suffix));
                            assertEquals(ErrorType.USER_ERROR, error.getType());
                            assertTrue(error.getMessage().contains("Unsupported DISTINCT window aggregate"));
                        }
                    }
                    windows("select array_agg(distinct a) over() from window_distinct");
                }
            }
        } finally {
            session.setEnableDistinctAggOverWindow(distinct);
            Deencapsulation.setField(session, "enablePushDownPreAggWithRank", preAgg);
            session.setEnablePlanValidation(validation);
        }
    }

    @Test
    public void testSplittingPreservesMetadataAndRejectsUnresolvedCount() {
        ColumnRefOperator input = new ColumnRefOperator(1, IntegerType.INT, "x", true);
        Type result = new ArrayType(IntegerType.INT);
        Type state = new StructType(List.of(result));
        AggregateFunction function = AggregateFunction.createBuiltin(FunctionSet.ARRAY_AGG, List.of(IntegerType.INT),
                result, state, false, true, false);
        CallOperator call = new CallOperator(FunctionSet.ARRAY_AGG, result, List.of(input), function, true, true);
        call.setIgnoreNulls(true);
        ColumnRefOperator output = new ColumnRefOperator(2, result, "a", true);
        var stages = RankingWindowUtils.splitWindowCall(Map.of(output, call), new ColumnRefFactory());
        for (var calls : List.of(stages.first, stages.second)) {
            CallOperator split = calls.values().iterator().next();
            assertTrue(split.isDistinct());
            assertTrue(split.isRemovedDistinct());
            assertTrue(split.getIgnoreNulls());
        }
        CallOperator count = new CallOperator(FunctionSet.COUNT, IntegerType.BIGINT, List.of(input),
                AggregateFunction.createBuiltin(FunctionSet.COUNT, List.of(IntegerType.INT), IntegerType.BIGINT,
                        IntegerType.BIGINT, false, true, false), true);
        assertFalse(AggregateDistinctUtils.canSplitWindowAggregate(count));
        assertThrows(IllegalStateException.class, () ->
                RankingWindowUtils.splitWindowCall(Map.of(output, count), new ColumnRefFactory()));
        LogicalWindowOperator binary = LogicalWindowOperator.builder().setInputIsBinary(true).build();
        assertFalse(RankingWindowUtils.satisfyRankingPreAggOptimization(binary, binary));
    }

    @Test
    public void testValidatorRejectsUnsupportedBackendFlagsOnWindowsAndTopN() {
        ColumnRefOperator input = new ColumnRefOperator(1, IntegerType.INT, "x", true);
        ColumnRefOperator output = new ColumnRefOperator(2, IntegerType.BIGINT, "count", false);
        AggregateFunction function = AggregateFunction.createBuiltin(FunctionSet.COUNT, List.of(IntegerType.INT),
                IntegerType.BIGINT, IntegerType.BIGINT, false, true, false);
        function.setIsDistinct(true);
        CallOperator call = new CallOperator(FunctionSet.COUNT, IntegerType.BIGINT, List.of(input), function);
        PhysicalWindowOperator window = new PhysicalWindowOperator(Map.of(output, call), List.of(), List.of(),
                null, List.of(), false, false, null, List.of(), false, false, -1, null, null);
        PhysicalTopNOperator topN = new PhysicalTopNOperator(OrderSpec.createEmpty(), -1, 0, List.of(input),
                1, SortPhase.PARTIAL, TopNType.ROW_NUMBER, false, false, false, null, null, Map.of(output, call));
        for (OptExpression expression : List.of(OptExpression.create(window), OptExpression.create(topN))) {
            StarRocksPlannerException error = assertThrows(StarRocksPlannerException.class,
                    () -> DistinctAggregateValidator.getInstance().validate(expression, null));
            assertTrue(error.getMessage().contains("backend DISTINCT is unsupported"));
        }
    }

    @Test
    public void testCopyingSharedWindowAndTopNBindingsIsIdempotent() {
        ColumnRefOperator input = new ColumnRefOperator(1, IntegerType.INT, "x", true);
        Type result = new ArrayType(IntegerType.INT);
        Type state = new StructType(List.of(result));
        AggregateFunction function = AggregateFunction.createBuiltin(FunctionSet.ARRAY_AGG, List.of(IntegerType.INT),
                result, state, false, true, false);
        ColumnRefOperator output = new ColumnRefOperator(2, result, "a", true);
        ColumnRefOperator stateOutput = new ColumnRefOperator(3, state, "state", true);
        CallOperator local = new CallOperator(FunctionSet.ARRAY_AGG, state, List.of(input), function, true);
        CallOperator global = new CallOperator(FunctionSet.ARRAY_AGG, result, List.of(stateOutput), function, true);
        PhysicalTopNOperator topN = new PhysicalTopNOperator(new OrderSpec(List.of(new Ordering(input, true, true))),
                -1, 0, List.of(input), 1, SortPhase.PARTIAL, TopNType.ROW_NUMBER, false, false, false,
                null, null, Map.of(stateOutput, local));
        PhysicalWindowOperator window = new PhysicalWindowOperator(Map.of(output, global), List.of(input), List.of(),
                null, List.of(), true, true, input, List.of(input), true, true, 7, null, null);
        PhysicalValuesOperator values = new PhysicalValuesOperator(List.of(input), List.of(), -1, null, null);
        OptExpression root = OptExpression.create(window, OptExpression.create(topN, OptExpression.create(values)));
        RowOutputInfo originalRowOutput = root.getRowOutputInfo();
        DomainProperty originalDomain = root.getDomainProperty();
        root.setCost(42);
        root.setPlanCount(3);
        root.setLogicalProperty(new LogicalProperty());
        root.setStatistics(Statistics.builder().setOutputRowCount(10).build());
        root.setConstraints(new UKFKConstraints());
        root.setExistRequiredDistribution(false);
        root.setOutputProperty(new PhysicalPropertySet());
        root.setRequiredProperties(List.of(new PhysicalPropertySet()));
        window.setOpRuleBit(3);
        window.setOpAppliedMV(10);
        RewriteDistinctAggregateRule rule = new RewriteDistinctAggregateRule();
        OptExpression lowered = rule.rewrite(root, null);
        PhysicalWindowOperator replacement = lowered.getOp().cast();
        assertNotSame(window, replacement);
        assertSame(global, window.getAnalyticCall().get(output));
        assertTrue(global.isDistinct());
        assertFalse(function.isDistinct());
        assertSame(local, topN.getPreAggCall().get(stateOutput));
        assertTrue(replacement.isInputIsBinary());
        assertTrue(replacement.isUseHashBasedPartition());
        assertTrue(replacement.isForceMergeSort());
        assertTrue(replacement.isSkewed());
        assertEquals(7, replacement.getLimit());
        assertTrue(replacement.isOpRuleBitSet(3));
        replacement.resetOpRuleBit(3);
        assertTrue(window.isOpRuleBitSet(3));
        assertEquals(42, lowered.getCost());
        assertEquals(root.getPlanCount(), lowered.getPlanCount());
        assertSame(root.getLogicalProperty(), lowered.getLogicalProperty());
        assertSame(root.getStatistics(), lowered.getStatistics());
        assertSame(root.getConstraints(), lowered.getConstraints());
        assertFalse(lowered.isExistRequiredDistribution());
        assertSame(root.getOutputProperty(), lowered.getOutputProperty());
        assertSame(root.getRequiredProperties(), lowered.getRequiredProperties());
        assertNotSame(originalRowOutput, lowered.getRowOutputInfo());
        CallOperator outputCall = (CallOperator) lowered.getRowOutputInfo().getColumnRefMap().get(output);
        assertFalse(outputCall.isDistinct());
        assertTrue(((AggregateFunction) outputCall.getFunction()).isDistinct());
        assertSame(global, originalRowOutput.getColumnRefMap().get(output));
        assertNotSame(originalDomain, lowered.getDomainProperty());
        assertEquals(originalDomain.getDomainMap(), lowered.getDomainProperty().getDomainMap());
        assertThrows(IllegalArgumentException.class,
                () -> AggregateDistinctUtils.rewriteForExecution(output, topN));
        assertSame(lowered, rule.rewrite(lowered, null));
        DistinctAggregateValidator.getInstance().validate(lowered, null);
        OptExpression other = rule.rewrite(OptExpression.create(window), null);
        assertNotSame(replacement, other.getOp());
    }
}
