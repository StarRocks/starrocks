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

import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.parser.ParsingException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.regex.Pattern;

public class HllSketchAggRewriteTest extends PlanTestBase {

    @AfterEach
    public void reset() {
        connectContext.getSessionVariable().setEnableRewriteHllUnionToHllSketchAgg(true);
        connectContext.getSessionVariable().setNewPlanerAggStage(0);
    }

    private String plan(String sql, boolean enabled) throws Exception {
        connectContext.getSessionVariable().setEnableRewriteHllUnionToHllSketchAgg(enabled);
        return getFragmentPlan(sql);
    }

    @Test
    public void testStringColumn() throws Exception {
        String sql = "select t1b, hll_union(hll_hash(t1a)) from test_all_type group by t1b";
        String on = plan(sql, true);
        assertContains(on, "hll_sketch_agg(1: t1a)");
        assertNotContains(on, "hll_hash");
        String off = plan(sql, false);
        assertContains(off, "hll_union(");
        assertContains(off, "hll_hash(1: t1a)");
        assertNotContains(off, "hll_sketch_agg");
    }

    @Test
    public void testRawAggAndNonStringKeepsCast() throws Exception {
        String on = plan("select hll_raw_agg(hll_hash(v1)) from t0", true);
        assertContains(on, "hll_sketch_agg(");
        assertContains(on, "CAST(1: v1 AS VARCHAR");
        assertNotContains(on, "hll_hash");
    }

    @Test
    public void testSharedCastProjectedOnce() throws Exception {
        String on = plan("select hll_union(hll_hash(v1)), hll_raw_agg(hll_hash(v1)) from t0", true);
        assertContains(on, "hll_sketch_agg(");
        Assertions.assertEquals(1, on.split("CAST\\(1: v1 AS VARCHAR", -1).length - 1, on);
    }

    @Test
    public void testTwoPhaseKeepsHllUnionInMerge() throws Exception {
        connectContext.getSessionVariable().setNewPlanerAggStage(2);
        String on = plan("select t1b, hll_union(hll_hash(t1a)) from test_all_type group by t1b", true);
        assertContains(on, "update serialize");
        assertContains(on, "hll_sketch_agg(1: t1a)");
        assertContains(on, "merge finalize");
        assertContains(on, "hll_union(");
    }

    @Test
    public void testOnePhaseOverShuffle() throws Exception {
        connectContext.getSessionVariable().setNewPlanerAggStage(1);
        String sql = "select t1b, hll_union(hll_hash(t1a)) from test_all_type group by t1b";
        String on = plan(sql, true);
        assertContains(on, "update finalize");
        assertContains(on, "hll_sketch_agg(1: t1a)");
        assertNotContains(on, "hll_hash");
        String off = plan(sql, false);
        assertContains(off, "hll_hash(1: t1a)");
        assertNotContains(off, "hll_sketch_agg");
    }

    @Test
    public void testProjectOperatorChild() throws Exception {
        // the aggregate's input is computed by a Project operator (above the gather of the LIMIT), not by a projection
        String sql = "select hll_union(hll_hash(concat(a, 'x'))) from (select t1a a from test_all_type limit 10) t";
        String on = plan(sql, true);
        assertContains(on, ":Project");
        assertContains(on, "hll_sketch_agg(");
        assertNotContains(on, "hll_hash");
        String off = plan(sql, false);
        assertContains(off, "hll_hash(");
    }

    @Test
    public void testUnrelatedAggregatesUntouched() throws Exception {
        String sql = "select hll_union_agg(hll_hash(t1a)), approx_count_distinct(t1a) from test_all_type";
        Assertions.assertEquals(plan(sql, false), plan(sql, true));
    }

    // Aggregate-key tables: an HLL ignores duplicate values, so hll_sketch_agg on a key column may read rows that
    // the storage layer has not merged yet (pre-aggregation on); on a value column or an expression it may not.
    @Test
    public void testPreAggregationOnKeyColumn() throws Exception {
        String sql = "select k1, hll_union(hll_hash(k2)), sum(v) from db1.tbl1 group by k1";
        String on = plan(sql, true);
        assertContains(on, "hll_sketch_agg(2: k2)");
        assertContains(on, "PREAGGREGATION: ON");
        String off = plan(sql, false);
        assertContains(off, "hll_hash(2: k2)");
        assertContains(off, "PREAGGREGATION: OFF");
    }

    @Test
    public void testPreAggregationDirectCallAndTwoPhase() throws Exception {
        assertContains(plan("select k1, hll_sketch_agg(k2) from db1.tbl1 group by k1", false), "PREAGGREGATION: ON");
        connectContext.getSessionVariable().setNewPlanerAggStage(2);
        String on = plan("select k1, hll_union(hll_hash(k2)) from db1.tbl1 group by k1", true);
        assertContains(on, "update serialize");
        assertContains(on, "hll_sketch_agg(2: k2)");
        assertContains(on, "PREAGGREGATION: ON");
    }

    @Test
    public void testPreAggregationStaysOff() throws Exception {
        // a value column (REPLACE): rows not merged yet carry values a merge would drop
        String on = plan("select k1, hll_union(hll_hash(v4)) from test_agg group by k1", true);
        assertContains(on, "hll_sketch_agg(");
        assertContains(on, "PREAGGREGATION: OFF");
        assertContains(on, "HLL_SKETCH_AGG just work on key column");
        // an expression of a key column
        on = plan("select k1, hll_union(hll_hash(concat(k2, 'x'))) from db1.tbl1 group by k1", true);
        assertContains(on, "hll_sketch_agg(");
        assertContains(on, "PREAGGREGATION: OFF");
        // a non-string key column: the rewrite keeps the cast to VARCHAR
        on = plan("select k2, hll_union(hll_hash(k1)) from db1.tbl1 group by k2", true);
        assertContains(on, "hll_sketch_agg(");
        assertContains(on, "PREAGGREGATION: OFF");
        // a value column next to the key column turns it off for the whole scan
        on = plan("select k1, hll_union(hll_hash(k2)), max(v) from db1.tbl1 group by k1", true);
        assertContains(on, "hll_sketch_agg(2: k2)");
        assertContains(on, "PREAGGREGATION: OFF");
    }

    // A LIMIT or a TOP-N between the aggregation and the scan picks rows: rows not merged yet would take places in it
    @Test
    public void testPreAggregationOffBelowLimit() throws Exception {
        String limitOff = "PREAGGREGATION: OFF. Reason: Has limit between aggregation and scan";
        for (String sql : new String[] {
                "select hll_union(hll_hash(k2)) from (select k2 from db1.tbl1 limit 2) t",
                "select hll_union(hll_hash(k2)) from (select k2 from db1.tbl1 order by k2 limit 2) t"}) {
            String on = plan(sql, true);
            assertContains(on, "hll_sketch_agg(");
            assertContains(on, limitOff);
        }
        assertContains(plan("select hll_sketch_agg(k2) from (select k2 from db1.tbl1 limit 2) t", false), limitOff);
        assertContains(plan("select hll_union(hll_hash(k2)) from db1.tbl1", true), "PREAGGREGATION: ON");
    }

    @Test
    public void testSharedHashColumn() throws Exception {
        String on = plan("select hll_union(hll_hash(t1a)), hll_union_agg(hll_hash(t1a)) from test_all_type", true);
        assertContains(on, "hll_sketch_agg(");
        // hll_union_agg still needs the hash
        assertContains(on, "hll_hash(1: t1a)");
    }

    private static int count(String plan, String text) {
        return plan.split(Pattern.quote(text), -1).length - 1;
    }

    // hll_union takes neither DISTINCT nor a window, with the switch on or off, so the rule never sees those forms.
    @Test
    public void testDistinctAndWindowRejected() {
        for (boolean enabled : new boolean[] {true, false}) {
            Assertions.assertThrows(ParsingException.class,
                    () -> plan("select hll_union(distinct hll_hash(t1a)) from test_all_type", enabled));
            Assertions.assertThrows(SemanticException.class,
                    () -> plan("select hll_union(hll_hash(t1a)) over (partition by t1b) from test_all_type", enabled));
        }
    }

    // Distinct aggregation in three or four stages: only the stage that reads the rows is rewritten; the stages above
    // merge the HLL intermediate or, after the distinct is removed, update from it.
    @Test
    public void testThreeAndFourStageDistinct() throws Exception {
        connectContext.getSessionVariable().setNewPlanerAggStage(3);
        String sql = "select t1b, count(distinct t1c), hll_union(hll_hash(t1a)) from test_all_type group by t1b";
        String on = plan(sql, true);
        Assertions.assertEquals(1, count(on, "hll_sketch_agg("), on);
        assertContains(on, "output: hll_sketch_agg(1: t1a)\n  |  group by: 2: t1b, 3: t1c");
        assertContains(on, "merge serialize");
        assertNotContains(on, "hll_hash");
        assertNotContains(plan(sql, false), "hll_sketch_agg");

        connectContext.getSessionVariable().setNewPlanerAggStage(4);
        sql = "select count(distinct t1c), hll_union(hll_hash(t1a)) from test_all_type";
        on = plan(sql, true);
        Assertions.assertEquals(1, count(on, "hll_sketch_agg("), on);
        assertContains(on, "output: hll_sketch_agg(1: t1a)\n  |  group by: 3: t1c");
        assertNotContains(on, "hll_hash");
        assertNotContains(plan(sql, false), "hll_sketch_agg");
    }

    @Test
    public void testCharArgument() throws Exception {
        String sql = "select tb, hll_union(hll_hash(tt)) from tall group by tb";
        String on = plan(sql, true);
        assertContains(on, "hll_sketch_agg(10: tt)");
        assertNotContains(on, "hll_hash");
        String off = plan(sql, false);
        assertContains(off, "hll_hash(10: tt)");
        assertNotContains(off, "hll_sketch_agg");
    }

    @Test
    public void testUnionAndRepeat() throws Exception {
        // above a union, the input is projected by a Project operator
        String on = plan("select hll_union(hll_hash(a)) from "
                + "(select t1a a from test_all_type union all select ta from tall) u", true);
        assertContains(on, "hll_sketch_agg(");
        assertNotContains(on, "hll_hash");
        // above a repeat node (rollup), the hash is computed below the repeat: left as it is
        String sql = "select t1b, t1c, hll_union(hll_hash(t1a)) from test_all_type group by rollup(t1b, t1c)";
        Assertions.assertEquals(plan(sql, false), plan(sql, true));
    }

    @Test
    public void testCteReuse() throws Exception {
        boolean reuse = connectContext.getSessionVariable().isCboCteReuse();
        double ratio = connectContext.getSessionVariable().getCboCTERuseRatio();
        try {
            connectContext.getSessionVariable().setCboCteReuse(true);
            connectContext.getSessionVariable().setCboCTERuseRatio(0);
            String sql = "with c as (select t1b, hll_union(hll_hash(t1a)) h from test_all_type group by t1b) "
                    + "select x.t1b, hll_cardinality(x.h), hll_cardinality(y.h) from c x join c y on x.t1b = y.t1b";
            String on = plan(sql, true);
            assertContains(on, "MultiCastDataSinks");
            Assertions.assertEquals(1, count(on, "hll_sketch_agg(1: t1a)"), on);
            assertNotContains(on, "hll_hash");
            assertNotContains(plan(sql, false), "hll_sketch_agg");
        } finally {
            connectContext.getSessionVariable().setCboCteReuse(reuse);
            connectContext.getSessionVariable().setCboCTERuseRatio(ratio);
        }
    }

    // Pre-aggregation is decided again after the rewrite: the rewritten scan may turn it on, every other scan keeps
    // the decision it had.
    @Test
    public void testPreAggregationOfOtherScansUnchanged() throws Exception {
        String hashOff = "PREAGGREGATION: OFF. Reason: The parameter of aggregate function isn't value column";
        String maxOff = "PREAGGREGATION: OFF. Reason: Aggregate Operator not match: MAX <--> SUM";
        String sql = "select a.k1, hll_cardinality(a.h), b.s from "
                + "(select k1, hll_union(hll_hash(k2)) h from db1.tbl1 group by k1) a "
                + "join (select k1, sum(v) s from db1.tbl1 group by k1) b on a.k1 = b.k1";
        String on = plan(sql, true);
        String off = plan(sql, false);
        assertContains(on, "hll_sketch_agg(2: k2)");
        Assertions.assertEquals(2, count(on, "PREAGGREGATION: ON"), on);
        Assertions.assertEquals(1, count(off, "PREAGGREGATION: ON"), off);
        assertContains(off, hashOff);

        for (String other : new String[] {
                "select a.k1, hll_cardinality(a.h), b.m from "
                        + "(select k1, hll_union(hll_hash(k2)) h from db1.tbl1 group by k1) a "
                        + "join (select k1, max(v) m from db1.tbl1 group by k1) b on a.k1 = b.k1",
                "select k1, hll_cardinality(hll_union(hll_hash(k2))) from db1.tbl1 group by k1 "
                        + "union all select k1, max(v) from db1.tbl1 group by k1"}) {
            on = plan(other, true);
            off = plan(other, false);
            assertContains(on, "hll_sketch_agg(2: k2)");
            Assertions.assertEquals(1, count(on, "PREAGGREGATION: ON"), on);
            Assertions.assertEquals(1, count(on, maxOff), on);
            Assertions.assertEquals(0, count(off, "PREAGGREGATION: ON"), off);
            Assertions.assertEquals(1, count(off, maxOff), off);
            assertContains(off, hashOff);
        }

        // three-stage distinct over the key columns
        connectContext.getSessionVariable().setNewPlanerAggStage(3);
        sql = "select k1, count(distinct k2), hll_union(hll_hash(k2)) from db1.tbl1 group by k1";
        assertContains(plan(sql, true), "PREAGGREGATION: ON");
        assertContains(plan(sql, false), hashOff);
    }
}
