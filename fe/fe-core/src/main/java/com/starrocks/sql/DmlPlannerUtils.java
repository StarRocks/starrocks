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

package com.starrocks.sql;

import com.starrocks.planner.PlanFragment;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.plan.ExecPlan;

import java.util.function.Consumer;

/**
 * Shared sink pipeline configuration utilities across DML planners (DeletePlanner, UpdatePlanner,
 * MergeIntoPlanner, IcebergPlannerUtils, PaimonPlannerUtils).
 */
public final class DmlPlannerUtils {
    private DmlPlannerUtils() {
    }

    public static void configureSinkPipeline(ExecPlan execPlan, ConnectContext session, boolean canUsePipeline,
                                             Consumer<PlanFragment> setSinkTypeFlag,
                                             boolean forceAssignScanRangesPerDriverSeq) {
        if (!canUsePipeline) {
            execPlan.getFragments().get(0).setPipelineDop(1);
            return;
        }
        PlanFragment sinkFragment = execPlan.getFragments().get(0);
        sinkFragment.setPipelineDop(getSinkFragmentDop(session));
        if (setSinkTypeFlag != null) {
            setSinkTypeFlag.accept(sinkFragment);
        }
        sinkFragment.disableRuntimeAdaptiveDop();
        sinkFragment.setForceSetTableSinkDop();
        if (forceAssignScanRangesPerDriverSeq) {
            sinkFragment.setForceAssignScanRangesPerDriverSeq();
        }
    }

    // The DOP that configureSinkPipeline gives the fragment of the sink
    public static int getSinkFragmentDop(ConnectContext session) {
        SessionVariable sv = session.getSessionVariable();
        return sv.getEnableAdaptiveSinkDop()
                ? sv.getSinkDegreeOfParallelism(session.getCurrentComputeResource().getWarehouseId())
                : sv.getParallelExecInstanceNum();
    }
}
