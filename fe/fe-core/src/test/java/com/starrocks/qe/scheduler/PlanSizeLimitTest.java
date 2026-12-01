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
import com.starrocks.qe.SessionVariable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class PlanSizeLimitTest extends SchedulerConnectorTestBase {
    private static final String SQL = "select * from hive0.file_split_db.file_split_tbl";

    private int savedFragmentNumLimit;

    @BeforeEach
    public void saveVariables() {
        savedFragmentNumLimit = connectContext.getSessionVariable().getPlanFragmentNumLimit();
    }

    @AfterEach
    public void restoreVariables() {
        connectContext.getSessionVariable().setPlanFragmentNumLimit(savedFragmentNumLimit);
    }

    @Test
    public void testFragmentNumLimit() throws Exception {
        SessionVariable sv = connectContext.getSessionVariable();
        sv.setPlanFragmentNumLimit(0);
        int fragmentNum = getSchedulerWithQueryId(SQL).getFragments().size();
        Assertions.assertTrue(fragmentNum >= 2, "fragments: " + fragmentNum);

        sv.setPlanFragmentNumLimit(fragmentNum - 1);
        DefaultCoordinator rejected = getSchedulerWithQueryId(SQL);
        PlanSizeLimit.ExceededException e =
                Assertions.assertThrows(PlanSizeLimit.ExceededException.class, rejected::prepareExec);
        Assertions.assertTrue(e.getMessage().contains(SessionVariable.PLAN_FRAGMENT_NUM_LIMIT), e.getMessage());
        Assertions.assertTrue(e.getMessage().contains("number of fragments in the plan: " + fragmentNum),
                e.getMessage());

        sv.setPlanFragmentNumLimit(fragmentNum);
        getSchedulerWithQueryId(SQL).prepareExec();
    }

    @Test
    public void testNoLimitOrNoContext() throws Exception {
        SessionVariable sv = connectContext.getSessionVariable();
        sv.setPlanFragmentNumLimit(0);
        PlanSizeLimit.checkFragmentNum(connectContext, null, Integer.MAX_VALUE);

        sv.setPlanFragmentNumLimit(1);
        PlanSizeLimit.checkFragmentNum(null, null, Integer.MAX_VALUE);
        PlanSizeLimit.checkFragmentNum(connectContext, null, 1);
        Assertions.assertThrows(PlanSizeLimit.ExceededException.class,
                () -> PlanSizeLimit.checkFragmentNum(connectContext, null, 2));
    }
}
