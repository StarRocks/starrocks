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
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * hll_sketch_agg is not a low-cardinality aggregate, so the global-dictionary rewrite (which runs after the
 * hll_union -> hll_sketch_agg rewrite) must decode its argument: it is fed strings, never dictionary ids.
 */
public class HllSketchAggLowCardinalityTest extends PlanTestBase {
    private static final Pattern SKETCH_ARG = Pattern.compile("hll_sketch_agg\\[\\(\\[\\d+: (\\w+), (\\w+),");

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        FeConstants.USE_MOCK_DICT_MANAGER = true;
        connectContext.getSessionVariable().setSqlMode(2);
        connectContext.getSessionVariable().setEnableLowCardinalityOptimize(true);
        connectContext.getSessionVariable().setCboCteReuse(false);
        connectContext.getSessionVariable().setEnableEliminateAgg(false);
    }

    @AfterAll
    public static void afterClass() {
        connectContext.getSessionVariable().setSqlMode(0);
        connectContext.getSessionVariable().setEnableLowCardinalityOptimize(false);
        FeConstants.USE_MOCK_DICT_MANAGER = false;
    }

    // the tests expect the rewrite on: set it explicitly, so they do not depend on the switch's default
    @BeforeEach
    @AfterEach
    public void reset() {
        connectContext.getSessionVariable().setEnableRewriteHllUnionToHllSketchAgg(true);
        connectContext.getSessionVariable().setNewPlanerAggStage(0);
    }

    private static void assertSketchArgIsString(String plan, String column) {
        Matcher m = SKETCH_ARG.matcher(plan);
        Assertions.assertTrue(m.find(), plan);
        Assertions.assertEquals(column, m.group(1), plan);
        Assertions.assertEquals("VARCHAR", m.group(2), plan);
    }

    @Test
    public void testDictColumnIsDecodedForSketch() throws Exception {
        // the dictionary column is the argument only; the group key is another dictionary column
        String sql = "select S_COMMENT, hll_union(hll_hash(S_ADDRESS)) from supplier group by S_COMMENT";
        String plan = getVerboseExplain(sql);
        assertSketchArgIsString(plan, "S_ADDRESS");
        assertNotContains(plan, "hll_hash");
        // the group key keeps its dictionary
        assertContains(plan, "Decode");

        connectContext.getSessionVariable().setEnableRewriteHllUnionToHllSketchAgg(false);
        String off = getVerboseExplain(sql);
        assertContains(off, "hll_hash");
        assertNotContains(off, "hll_sketch_agg");
    }

    @Test
    public void testDictColumnAsKeyAndArgument() throws Exception {
        for (int stage : new int[] {1, 2}) {
            connectContext.getSessionVariable().setNewPlanerAggStage(stage);
            String sql = "select S_ADDRESS, hll_union(hll_hash(S_ADDRESS)) from supplier group by S_ADDRESS";
            assertSketchArgIsString(getVerboseExplain(sql), "S_ADDRESS");
        }
    }
}
