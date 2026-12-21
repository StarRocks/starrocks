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

import com.starrocks.common.FeConstants;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.operator.AggType;
import com.starrocks.sql.optimizer.operator.physical.PhysicalDistributionOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalHashAggregateOperator;
import com.starrocks.sql.optimizer.rule.tree.PruneAggregateNodeRule;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

// The physical tree rewrites that rebuild a node must keep its output property. The low-cardinality rewrite
// reads the output property of the children of a set operation, and failed with a NullPointerException on the
// aggregation PruneAggregateNodeRule merged from a split local and global one.
public class PhysicalRewriteOutputPropertyTest extends PlanTestBase {

    private static OptExpression findAggregate(OptExpression expr, AggType type) {
        if (expr.getOp() instanceof PhysicalHashAggregateOperator agg && agg.getType() == type) {
            return expr;
        }
        for (OptExpression child : expr.getInputs()) {
            OptExpression found = findAggregate(child, type);
            if (found != null) {
                return found;
            }
        }
        return null;
    }

    @Test
    public void testMergedTwoPhaseAggregateKeepsOutputProperty() throws Exception {
        String sql = "select v1, count(v2) from t0 group by v1";
        int aggStage = connectContext.getSessionVariable().getNewPlannerAggStage();
        OptExpression plan;
        try {
            // a split local and global aggregation
            connectContext.getSessionVariable().setNewPlanerAggStage(2);
            plan = UtFrameUtils.getPlanAndFragment(connectContext, sql).second.getPhysicalPlan();
        } finally {
            connectContext.getSessionVariable().setNewPlanerAggStage(aggStage);
        }
        OptExpression global = findAggregate(plan, AggType.GLOBAL);
        Assertions.assertNotNull(global, sql);
        Assertions.assertNotNull(global.getOutputProperty(), sql);
        // Drop the shuffle between the two phases, as when the input is already distributed by the grouping keys or
        // in the plans that cbo_use_nth_exec_plan enumerates
        Assertions.assertInstanceOf(PhysicalDistributionOperator.class, global.inputAt(0).getOp(), sql);
        global.setChild(0, global.inputAt(0).inputAt(0));
        Assertions.assertNotNull(findAggregate(global, AggType.LOCAL), sql);

        // with cost-based multi-stage aggregation (the default AUTO stage) the rule merges the two into one node
        plan = new PruneAggregateNodeRule().rewrite(plan, null);
        OptExpression merged = findAggregate(plan, AggType.GLOBAL);
        Assertions.assertNotNull(merged, sql);
        Assertions.assertNull(findAggregate(plan, AggType.LOCAL), sql);
        Assertions.assertEquals(global.getOutputProperty(), merged.getOutputProperty(), sql);
    }
    private static void assertEveryNodeHasOutputProperty(OptExpression expr, String sql) {
        Assertions.assertNotNull(expr.getOutputProperty(), expr.getOp() + " has no output property: " + sql);
        for (OptExpression child : expr.getInputs()) {
            assertEveryNodeHasOutputProperty(child, sql);
        }
    }

    @Test
    public void testSkewJoinRewriteKeepsOutputProperty() throws Exception {
        // The skew join rewrite replaces a shuffle join with a union of a shuffle join and a broadcast join over
        // split producers and consumers; none of the nodes it built had an output property.
        String sql = "select v2, v5 from t0 join[skew|t0.v1(1,2)] t1 on v1 = v4";
        boolean old = connectContext.getSessionVariable().isEnableOptimizerSkewJoinOptimizeV2();
        try {
            connectContext.getSessionVariable().setEnableOptimizerSkewJoinOptimizeV2(true);
            OptExpression plan = UtFrameUtils.getPlanAndFragment(connectContext, sql).second.getPhysicalPlan();
            assertEveryNodeHasOutputProperty(plan, sql);
        } finally {
            connectContext.getSessionVariable().setEnableOptimizerSkewJoinOptimizeV2(old);
        }
    }

    @Test
    public void testDictStringRewriteKeepsOutputProperty() throws Exception {
        // The first low-cardinality rewrite rebuilds the scan, aggregation, exchange and top-n it moves to dict
        // codes, and adds decode nodes, without an output property.
        String sql = "select S_ADDRESS, count(*) from supplier group by S_ADDRESS order by S_ADDRESS limit 10";
        boolean oldMockDictManager = FeConstants.USE_MOCK_DICT_MANAGER;
        boolean oldLowCardinality = connectContext.getSessionVariable().isEnableLowCardinalityOptimize();
        boolean oldV2 = connectContext.getSessionVariable().isUseLowCardinalityOptimizeV2();
        try {
            FeConstants.USE_MOCK_DICT_MANAGER = true;
            connectContext.getSessionVariable().setEnableLowCardinalityOptimize(true);
            connectContext.getSessionVariable().setUseLowCardinalityOptimizeV2(false);
            var execPlan = UtFrameUtils.getPlanAndFragment(connectContext, sql).second;
            Assertions.assertTrue(execPlan.getExplainString(com.starrocks.thrift.TExplainLevel.NORMAL)
                    .contains("Decode"), sql);
            assertEveryNodeHasOutputProperty(execPlan.getPhysicalPlan(), sql);
        } finally {
            FeConstants.USE_MOCK_DICT_MANAGER = oldMockDictManager;
            connectContext.getSessionVariable().setEnableLowCardinalityOptimize(oldLowCardinality);
            connectContext.getSessionVariable().setUseLowCardinalityOptimizeV2(oldV2);
        }
    }
}
