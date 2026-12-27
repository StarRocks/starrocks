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

import com.starrocks.planner.PlanFragment;
import com.starrocks.thrift.TPlanNode;
import com.starrocks.thrift.TRuntimeFilterDescription;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * A probe node reads only its own target expr of a runtime filter, so it is sent only that one; the build side still
 * knows every target.
 */
public class RuntimeFilterProbeThriftTest extends PlanTestBase {

    @Test
    public void testProbeNodeGetsOnlyItsOwnTarget() throws Exception {
        String sql = "select u.v1 from (select v1 from t0 union all select v4 from t1 union all select v7 from t2) u " +
                "join [broadcast] t3 on u.v1 = t3.v10 where t3.v11 = 1";
        ExecPlan plan = getExecPlan(sql);

        Map<Integer, Set<Integer>> buildTargets = new HashMap<>();
        Map<Integer, Integer> probedNodes = new HashMap<>();
        for (PlanFragment fragment : plan.getFragments()) {
            for (TPlanNode node : fragment.toThrift().getPlan().getNodes()) {
                if (node.isSetHash_join_node() && node.getHash_join_node().isSetBuild_runtime_filters()) {
                    for (TRuntimeFilterDescription rf : node.getHash_join_node().getBuild_runtime_filters()) {
                        buildTargets.put(rf.getFilter_id(), new HashSet<>(rf.getPlan_node_id_to_target_expr().keySet()));
                    }
                }
                if (node.isSetProbe_runtime_filters()) {
                    for (TRuntimeFilterDescription rf : node.getProbe_runtime_filters()) {
                        Assertions.assertEquals(Set.of(node.getNode_id()), rf.getPlan_node_id_to_target_expr().keySet(),
                                "probe node " + node.getNode_id() + " of filter " + rf.getFilter_id());
                        if (rf.isSetPlan_node_id_to_partition_by_exprs()) {
                            Assertions.assertTrue(Set.of(node.getNode_id()).containsAll(
                                    rf.getPlan_node_id_to_partition_by_exprs().keySet()));
                        }
                        probedNodes.merge(rf.getFilter_id(), 1, Integer::sum);
                    }
                }
            }
        }

        // the filter of the join reaches the three scans under the union, and its build side lists all of them
        boolean found = false;
        for (Map.Entry<Integer, Set<Integer>> e : buildTargets.entrySet()) {
            if (e.getValue().size() >= 3) {
                found = true;
                Assertions.assertEquals(e.getValue().size(), probedNodes.getOrDefault(e.getKey(), 0),
                        "every target of filter " + e.getKey() + " probes it");
            }
        }
        Assertions.assertTrue(found, "no filter targets the three scans: " + buildTargets);
    }
}
