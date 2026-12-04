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

import com.starrocks.qe.SessionVariable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class UnionChildSubfieldPushdownTest extends PlanTestNoneDBBase {
    private SessionVariable originalSession;

    @BeforeAll
    public static void createFixture() throws Exception {
        starRocksAssert.withDatabase("union_child_subfield_test").useDatabase("union_child_subfield_test");
        starRocksAssert.withTable("CREATE TABLE union_subfield (id INT NOT NULL, j JSON, k JSON, "
                + "s STRUCT<a INT, b INT>) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 "
                + "PROPERTIES('replication_num'='1')");
    }

    @BeforeEach
    public void configurePruning() {
        originalSession = (SessionVariable) connectContext.getSessionVariable().clone();
        SessionVariable session = connectContext.getSessionVariable();
        session.setCboPruneSubfield(true);
        session.setCboPruneJsonSubfield(true);
        session.setEnableLowCardinalityOptimize(false);
        session.setUseLowCardinalityOptimizeV2(false);
        session.setOptimizerExecuteTimeout(-1);
        // Keep the default aggregate-pushdown mode, as in a normal session.
        session.setCboPushDownAggregateMode(new SessionVariable().getCboPushDownAggregateMode());
    }

    @AfterEach
    public void restoreSession() {
        connectContext.setSessionVariable(originalSession);
    }

    private static String branch(String expression) {
        return "SELECT " + expression + " FROM union_subfield t "
                + "JOIN union_subfield x ON t.id=x.id";
    }

    private static List<String> accessPaths(String plan) {
        return plan.lines().filter(line -> line.contains("ColumnAccessPath:"))
                .map(UnionChildSubfieldPushdownTest::withoutTypeAnnotations)
                .collect(Collectors.toList());
    }

    private static String withoutTypeAnnotations(String path) {
        String previous;
        do {
            previous = path;
            path = path.replaceAll("\\([^()]*\\)", "");
        } while (!path.equals(previous));
        return path;
    }

    private static String logicalPaths(String plan) {
        return String.join("\n", accessPaths(plan));
    }

    @ParameterizedTest
    @CsvSource({"false, false", "false, true", "true, false", "true, true"})
    public void testBranchLocalJsonExpressionAndNoUnionControl(boolean v2, boolean enabled) throws Exception {
        SessionVariable session = connectContext.getSessionVariable();
        session.setEnableJSONV2Rewrite(v2);
        session.setEnableUnionChildSubfieldPushdown(enabled);
        String localBranch = branch("get_json_int(t.j, '$.a') v");
        String control = getVerboseExplain("SELECT count(v) FROM (" + localBranch + ") q");
        String union = getVerboseExplain("SELECT count(v) FROM (" + localBranch
                + " UNION ALL SELECT id FROM union_subfield) q");
        assertContains(logicalPaths(control), "/j/a");
        assertEquals(enabled, logicalPaths(union).contains("/j/a"), union);
        assertEquals(enabled && v2, union.contains("ExtendedColumnAccessPath:"), union);
        assertContains(union, "HASH JOIN");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testIndependentBranchesAndOutputMappings(boolean v2) throws Exception {
        connectContext.getSessionVariable().setEnableJSONV2Rewrite(v2);
        connectContext.getSessionVariable().setEnableUnionChildSubfieldPushdown(true);
        String sql = "SELECT count(v), count(w) FROM ("
                + branch("get_json_int(t.j, '$.a') v, get_json_int(t.k, '$.x') w")
                + " UNION ALL " + branch("get_json_int(t.k, '$.b') v, get_json_int(t.j, '$.y') w")
                + " UNION ALL SELECT id, id FROM union_subfield) q";
        String plan = getVerboseExplain(sql);
        List<String> paths = accessPaths(plan);
        assertEquals(2, paths.size(), plan);
        assertTrue(paths.stream().anyMatch(path -> path.contains("/j/a") && path.contains("/k/x")), plan);
        assertTrue(paths.stream().anyMatch(path -> path.contains("/k/b") && path.contains("/j/y")), plan);
        assertFalse(paths.stream().anyMatch(path -> path.contains("/j/a") && path.contains("/j/y")), plan);
    }

    @ParameterizedTest
    @CsvSource({"false, false", "false, true", "true, false", "true, true"})
    public void testExistingParentExpressionPushdownUnaffected(boolean v2, boolean enabled) throws Exception {
        connectContext.getSessionVariable().setEnableJSONV2Rewrite(v2);
        connectContext.getSessionVariable().setEnableUnionChildSubfieldPushdown(enabled);
        String sql = "SELECT count(get_json_int(j, '$.a')) FROM (" + branch("t.j")
                + " UNION ALL SELECT k FROM union_subfield UNION ALL SELECT CAST(NULL AS JSON)) q";
        String plan = getVerboseExplain(sql);
        assertContains(logicalPaths(plan), "/j/a", "/k/a");
    }

    @ParameterizedTest
    @CsvSource({"false, false", "false, true", "true, false", "true, true"})
    public void testNestedUnionAndDistinct(boolean v2, boolean distinct) throws Exception {
        connectContext.getSessionVariable().setEnableJSONV2Rewrite(v2);
        connectContext.getSessionVariable().setEnableUnionChildSubfieldPushdown(true);
        String union = distinct ? " UNION " : " UNION ALL ";
        // The LIMIT prevents the nested UNION from being flattened into its parent.
        String sql = "SELECT count(v) FROM ((SELECT v FROM (" + branch("get_json_int(t.j, '$.a') v")
                + union + "SELECT id FROM union_subfield) inner_q LIMIT 10) UNION ALL "
                + branch("get_json_int(t.k, '$.b') v") + ") q";
        String plan = getVerboseExplain(sql);
        assertContains(logicalPaths(plan), "/j/a", "/k/b");
        assertEquals(2, plan.lines().filter(line -> line.contains(":UNION")).count(), plan);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testBranchLocalStructExpression(boolean enabled) throws Exception {
        // Isolate the legacy subfield-pushdown rule from the separate complex-type pruning rule.
        connectContext.getSessionVariable().setEnablePruneComplexTypes(false);
        connectContext.getSessionVariable().setEnableUnionChildSubfieldPushdown(enabled);
        String sql = "SELECT count(v) FROM (" + branch("t.s.a v")
                + " UNION ALL SELECT id FROM union_subfield) q";
        String plan = getVerboseExplain(sql);
        assertEquals(enabled, plan.contains("/s/a"), plan);
    }
}
