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

package com.starrocks.qe.scheduler;

import com.starrocks.qe.DefaultCoordinator;
import com.starrocks.qe.scheduler.dag.FragmentInstanceExecState;
import com.starrocks.qe.scheduler.slot.DeployState;
import com.starrocks.thrift.TExecPlanFragmentParams;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

/**
 * The exec stats node ids cover the whole query and a BE takes them once per query, so they travel with the query's
 * descriptor table, not with every fragment instance request.
 */
public class ExecStatsNodeIdsDeployTest extends SchedulerTestBase {

    private boolean enablePlanAdvisor;

    @BeforeEach
    public void before() {
        enablePlanAdvisor = connectContext.getSessionVariable().isEnablePlanAdvisor();
        connectContext.getSessionVariable().setEnablePlanAdvisor(true);
    }

    @AfterEach
    public void after() {
        connectContext.getSessionVariable().setEnablePlanAdvisor(enablePlanAdvisor);
    }

    private static boolean carriesDescTable(TExecPlanFragmentParams request) {
        return request.isSetDesc_tbl() && request.getDesc_tbl().isSetTupleDescriptors()
                && !request.getDesc_tbl().getTupleDescriptors().isEmpty();
    }

    @Test
    public void testIdsOnlyWithDescTable() throws Exception {
        List<TExecPlanFragmentParams> requests = new ArrayList<>();
        new MockUp<Deployer>() {
            @Mock
            public void deployFragments(DeployState deployState) {
                for (List<FragmentInstanceExecState> execStates : deployState.getThreeStageExecutionsToDeploy()) {
                    for (FragmentInstanceExecState execState : execStates) {
                        requests.add(execState.getRequestToDeploy().deepCopy());
                    }
                }
            }
        };

        String sql = "select o.o_orderdate, count(*) from lineitem l join orders o on l.l_orderkey = o.o_orderkey " +
                "join customer c on o.o_custkey = c.c_custkey group by o.o_orderdate";
        DefaultCoordinator coordinator = startScheduling(sql);
        List<Integer> queryIds = coordinator.getExecutionDAG().getFragmentsInPreorder().get(0)
                .getPlanFragment().getCollectExecStatsIds();
        Assertions.assertFalse(queryIds == null || queryIds.isEmpty(), "the plan collects no exec stats");

        int withDesc = 0;
        int withoutDesc = 0;
        for (TExecPlanFragmentParams request : requests) {
            // the mock also sees the deploys of other queries planned along the way
            if (!request.getParams().getQuery_id().equals(coordinator.getQueryId())) {
                continue;
            }
            if (carriesDescTable(request)) {
                Assertions.assertEquals(queryIds, request.getExec_stats_node_ids());
                withDesc++;
            } else {
                withoutDesc++;
                Assertions.assertFalse(request.isSetExec_stats_node_ids(), request.toString());
            }
        }
        Assertions.assertTrue(withoutDesc > 0, "every request carried the desc table, the test checks nothing");
        Assertions.assertTrue(withDesc > 0, "no request carried the desc table");
    }
}
