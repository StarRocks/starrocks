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

package com.starrocks.qe.feedback;

import com.starrocks.common.Pair;
import com.starrocks.qe.StmtExecutor;
import com.starrocks.qe.feedback.guide.StreamingAggTuningGuide;
import com.starrocks.qe.feedback.skeleton.SkeletonBuilder;
import com.starrocks.qe.feedback.skeleton.SkeletonNode;
import com.starrocks.qe.feedback.skeleton.StreamingAggNode;
import com.starrocks.sql.plan.DistributedEnvPlanTestBase;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.Map;
import java.util.UUID;

class PlanTuningAdvisorTest extends DistributedEnvPlanTestBase {
    private static final String SQL = "select count(*) from lineitem group by l_shipmode";
    private static final long ORIGINAL_TIME_MS = 100;

    private final PlanTuningAdvisor advisor = PlanTuningAdvisor.getInstance();
    private boolean originalEnableAdvisor;
    private boolean originalEnableBlacklist;
    private int originalAggStage;
    private StmtExecutor originalExecutor;
    private UUID originalQueryId;
    private TUniqueId originalExecutionId;
    private Pair<SkeletonNode, Map<Integer, SkeletonNode>> skeleton;

    @BeforeEach
    void prepareAdvisor() throws Exception {
        originalEnableAdvisor = connectContext.getSessionVariable().isEnablePlanAdvisor();
        originalEnableBlacklist = connectContext.getSessionVariable().isEnablePlanAdvisorBlacklist();
        originalAggStage = connectContext.getSessionVariable().getNewPlannerAggStage();
        originalExecutor = connectContext.getExecutor();
        originalQueryId = connectContext.getQueryId();
        originalExecutionId = connectContext.getExecutionId();
        advisor.clearAllAdvisor();

        connectContext.getSessionVariable().setEnablePlanAdvisor(true);
        connectContext.getSessionVariable().setNewPlanerAggStage(2);
        ExecPlan originalPlan = getExecPlan(SQL);
        skeleton = new SkeletonBuilder().buildSkeleton(originalPlan.getPhysicalPlan());

        connectContext.setExecutor(new StmtExecutor(connectContext, UtFrameUtils.parseStmtWithNewParser(SQL, connectContext)));
    }

    @AfterEach
    void restoreAdvisor() {
        advisor.clearAllAdvisor();
        connectContext.getSessionVariable().setEnablePlanAdvisor(originalEnableAdvisor);
        connectContext.getSessionVariable().setEnablePlanAdvisorBlacklist(originalEnableBlacklist);
        connectContext.getSessionVariable().setNewPlanerAggStage(originalAggStage);
        connectContext.setExecutor(originalExecutor);
        connectContext.setQueryId(originalQueryId);
        connectContext.setExecutionId(originalExecutionId);
    }

    private OperatorTuningGuides newGuides() {
        OperatorTuningGuides guides = new OperatorTuningGuides(UUID.randomUUID(), ORIGINAL_TIME_MS);
        StreamingAggNode streamingAgg = skeleton.second.values().stream()
                .filter(StreamingAggNode.class::isInstance)
                .map(StreamingAggNode.class::cast)
                .findFirst().orElseThrow();
        guides.addTuningGuide(streamingAgg.getNodeId(), streamingAgg.getOperatorId(),
                new StreamingAggTuningGuide(streamingAgg));
        return guides;
    }

    private void assertApplied(OperatorTuningGuides guides) throws Exception {
        getExecPlan(SQL);
        Assertions.assertSame(guides, advisor.getTuningGuides(SQL, skeleton.first));
        Assertions.assertSame(guides, advisor.getOperatorTuningGuides(connectContext.getQueryId()));
    }

    @ParameterizedTest
    @CsvSource({"false, 0", "true, 50"})
    void testUsefulGuidesAreRetained(boolean hasOptimizedRecord, long timeCost) throws Exception {
        connectContext.getSessionVariable().setEnablePlanAdvisorBlacklist(true);
        OperatorTuningGuides guides = newGuides();
        advisor.putTuningGuides(SQL, skeleton.first, guides);
        assertApplied(guides);
        if (hasOptimizedRecord) {
            guides.addOptimizedRecord(UUID.randomUUID(), timeCost);
        }

        // Neither an unmeasured guide nor an effective guide should be removed by the next planning pass.
        assertApplied(guides);
    }

    @ParameterizedTest
    @CsvSource({"100, false", "200, false", "100, true", "200, true"})
    void testIneffectiveGuidesAreEvicted(long timeCost, boolean enableBlacklist) throws Exception {
        connectContext.getSessionVariable().setEnablePlanAdvisorBlacklist(enableBlacklist);
        OperatorTuningGuides guides = newGuides();
        advisor.putTuningGuides(SQL, skeleton.first, guides);
        assertApplied(guides);
        guides.addOptimizedRecord(UUID.randomUUID(), timeCost);

        // Planning must evict ineffective guides even when blacklisting is disabled.
        getExecPlan(SQL);
        Assertions.assertNull(advisor.getTuningGuides(SQL, skeleton.first));
        Assertions.assertNull(advisor.getOperatorTuningGuides(connectContext.getQueryId()));

        OperatorTuningGuides replacement = newGuides();
        advisor.putTuningGuides(SQL, skeleton.first, replacement);
        if (enableBlacklist) {
            Assertions.assertNull(advisor.getTuningGuides(SQL, skeleton.first));
            getExecPlan(SQL);
            Assertions.assertNull(advisor.getOperatorTuningGuides(connectContext.getQueryId()));
        } else {
            assertApplied(replacement);
        }

        // TRUNCATE PLAN ADVISOR clears the blacklist as well as the current guides.
        advisor.clearAllAdvisor();
        OperatorTuningGuides afterClear = newGuides();
        advisor.putTuningGuides(SQL, skeleton.first, afterClear);
        assertApplied(afterClear);
    }
}
