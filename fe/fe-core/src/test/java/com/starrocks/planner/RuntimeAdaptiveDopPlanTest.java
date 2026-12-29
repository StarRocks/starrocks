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

import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.sql.plan.PlanTestBase;
import com.starrocks.thrift.TExplainLevel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

/**
 * A build side that runs behind a CollectStats operator must not be paired with a probe side that does not:
 * the BE would create the probe operators before the build operators they look up.
 */
public class RuntimeAdaptiveDopPlanTest extends PlanTestBase {
    private static final String CONSTANT_PROBE_JOIN =
            "select * from (select 1 as x union all select 2 union all select 3) c " +
                    "join [broadcast] t0 on c.x = t0.v1";

    private boolean oldAdaptiveDop;
    private boolean oldSpill;

    @BeforeEach
    public void enableAdaptiveDop() {
        SessionVariable sv = connectContext.getSessionVariable();
        oldAdaptiveDop = sv.isEnableRuntimeAdaptiveDop();
        oldSpill = sv.isEnableSpill();
        sv.setEnableRuntimeAdaptiveDop(true);
        sv.setEnableSpill(false);
    }

    @AfterEach
    public void restore() {
        SessionVariable sv = connectContext.getSessionVariable();
        sv.setEnableRuntimeAdaptiveDop(oldAdaptiveDop);
        sv.setEnableSpill(oldSpill);
    }

    @Test
    public void testConstantProbeWithExchangeBuild() throws Exception {
        PlanFragment fragment = fragmentOf(getExecPlan(CONSTANT_PROBE_JOIN), HashJoinNode.class);
        PlanNode join = collect(fragment.getPlanRoot(), HashJoinNode.class).get(0);
        String explain = fragment.getExplainString(TExplainLevel.NORMAL);
        Assertions.assertTrue(join.getChild(1) instanceof ExchangeNode, explain);
        Assertions.assertTrue(hasNoDeferredSource(join.getChild(0)), explain);

        Assertions.assertFalse(fragment.isUseRuntimeAdaptiveDop(), explain);
    }

    @Test
    public void testScanProbeWithExchangeBuild() throws Exception {
        String sql = "select t0.v1 from t0 join [broadcast] t1 on t0.v1 = t1.v4";
        PlanFragment fragment = fragmentOf(getExecPlan(sql), HashJoinNode.class);
        Assertions.assertTrue(fragment.isUseRuntimeAdaptiveDop());
    }

    @Test
    public void testExceptScanProbe() throws Exception {
        String sql = "select v1 from t0 except select v4 from t1";
        PlanFragment fragment = fragmentOf(getExecPlan(sql), ExceptNode.class);
        Assertions.assertTrue(fragment.isUseRuntimeAdaptiveDop());
    }

    // The planner puts a constant build side behind an exchange, so these orders are checked on the nodes.
    @Test
    public void testStartGroupOrder() throws Exception {
        PlanFragment fragment = fragmentOf(getExecPlan(CONSTANT_PROBE_JOIN), HashJoinNode.class);
        PlanNode join = collect(fragment.getPlanRoot(), HashJoinNode.class).get(0);
        PlanNode constant = join.getChild(0);
        PlanNode exchange = join.getChild(1);
        PlanNode scan = collect(getExecPlan("select v1 from t0").getTopFragment().getPlanRoot(),
                OlapScanNode.class).get(0);

        Assertions.assertEquals(AdaptiveDopStartGroup.Start.IMMEDIATE, AdaptiveDopStartGroup.of(constant));
        Assertions.assertEquals(AdaptiveDopStartGroup.Start.DEFERRED, AdaptiveDopStartGroup.of(exchange));
        Assertions.assertEquals(AdaptiveDopStartGroup.Start.DEFERRED, AdaptiveDopStartGroup.of(scan));

        Assertions.assertFalse(AdaptiveDopStartGroup.buildCreatedBeforeProbe(exchange, constant));
        Assertions.assertTrue(AdaptiveDopStartGroup.buildCreatedBeforeProbe(exchange, scan));
        Assertions.assertTrue(AdaptiveDopStartGroup.buildCreatedBeforeProbe(constant, scan));
        Assertions.assertTrue(AdaptiveDopStartGroup.buildCreatedBeforeProbe(constant, constant));
    }

    private static PlanFragment fragmentOf(ExecPlan plan, Class<? extends PlanNode> nodeClass) {
        List<PlanFragment> fragments = plan.getFragments().stream()
                .filter(f -> !collect(f.getPlanRoot(), nodeClass).isEmpty())
                .toList();
        Assertions.assertEquals(1, fragments.size(), plan.getExplainString(TExplainLevel.NORMAL));
        return fragments.get(0);
    }

    private static boolean hasNoDeferredSource(PlanNode node) {
        return collect(node, ScanNode.class).isEmpty() && collect(node, ExchangeNode.class).isEmpty();
    }

    // Nodes of the fragment that holds root: stops at exchanges.
    private static List<PlanNode> collect(PlanNode root, Class<? extends PlanNode> nodeClass) {
        List<PlanNode> result = new ArrayList<>();
        collect(root, nodeClass, result);
        return result;
    }

    private static void collect(PlanNode node, Class<? extends PlanNode> nodeClass, List<PlanNode> result) {
        if (nodeClass.isInstance(node)) {
            result.add(node);
        }
        if (node instanceof ExchangeNode) {
            return;
        }
        for (PlanNode child : node.getChildren()) {
            collect(child, nodeClass, result);
        }
    }
}
