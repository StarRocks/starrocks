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
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.SqlModeHelper;
import com.starrocks.thrift.TExpr;
import com.starrocks.thrift.TExprNode;
import com.starrocks.thrift.TExprNodeType;
import com.starrocks.thrift.TPlanNode;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

public class DecimalCastPlanTest extends PlanTestNoneDBBase {
    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestNoneDBBase.beforeClass();
        starRocksAssert.withDatabase("decimal_cast_test").useDatabase("decimal_cast_test");
        starRocksAssert.withTable("CREATE TABLE decimal_target (id INT, d DECIMAL(5, 2)) PRIMARY KEY(id) " +
                "DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num'='1')");
        starRocksAssert.withTable("CREATE TABLE decimal_source (id INT, n BIGINT, d DECIMAL(18, 3)) " +
                "DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num'='1')");
        starRocksAssert.withTable("CREATE TABLE decimal_json (id INT, j JSON) " +
                "DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num'='1')");
        starRocksAssert.withTable("CREATE TABLE decimal_struct (id INT, s STRUCT<a DECIMAL(3, 0), b DECIMAL(5, 0)>) " +
                "DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num'='1')");
        starRocksAssert.withTable("CREATE TABLE decimal_struct_target (id INT, " +
                "s STRUCT<b DECIMAL(3, 0), a DECIMAL(5, 0)>) " +
                "DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num'='1')");
        starRocksAssert.withTable("CREATE TABLE decimal_list (id INT, k BIGINT) DUPLICATE KEY(id) " +
                "PARTITION BY LIST(k) (PARTITION p9999 VALUES IN ('9999'), PARTITION p999 VALUES IN ('999'), " +
                "PARTITION p5 VALUES IN ('5')) " +
                "DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num'='1')");
    }

    private List<TExprNode> projectCasts(String sql) throws Exception {
        List<TExprNode> casts = new ArrayList<>();
        for (PlanFragment fragment : getExecPlan(sql).getFragments()) {
            for (TPlanNode node : fragment.getPlanRoot().treeToThrift().getNodes()) {
                if (node.isSetProject_node()) {
                    for (TExpr expr : node.getProject_node().getSlot_map().values()) {
                        expr.getNodes().stream().filter(n -> n.getNode_type() == TExprNodeType.CAST_EXPR)
                                .forEach(casts::add);
                    }
                }
            }
        }
        return casts;
    }

    @Test
    public void testInsertSelectKeepsValuesPastPrecisionForTheSink() throws Exception {
        // An INSERT adapts a value to the type of its column with an implicit cast, which keeps one with more digits
        // than the column's precision for the sink to report or filter
        for (String sql : List.of("INSERT INTO decimal_target SELECT id, n FROM decimal_source",
                "INSERT INTO decimal_target SELECT id, d FROM decimal_source")) {
            List<TExprNode> casts = projectCasts(sql);
            Assertions.assertFalse(casts.isEmpty(), sql);
            Assertions.assertTrue(casts.stream().noneMatch(TExprNode::isCast_decimal_check_precision), sql);
        }
        for (String sql : List.of("INSERT INTO decimal_target SELECT id, CAST(n AS DECIMAL(5, 2)) FROM decimal_source",
                "INSERT INTO decimal_target SELECT id, CAST(d AS DECIMAL(5, 2)) FROM decimal_source")) {
            List<TExprNode> casts = projectCasts(sql);
            Assertions.assertTrue(casts.stream().anyMatch(TExprNode::isCast_decimal_check_precision), sql);
        }
    }

    @Test
    public void testJsonSubfieldCastKeepsItsImplicitness() throws Exception {
        // The prune-subfield rule rewrites CAST(json_query(...) AS DECIMAL) to a cast of get_json_double (without
        // the JSON path rewrite, which reads j.a as a column instead)
        SessionVariable sv = connectContext.getSessionVariable();
        boolean pruneSubfield = sv.isCboPruneSubfield();
        boolean pruneJsonSubfield = sv.isCboPruneJsonSubfield();
        boolean pruneComplexTypes = sv.getEnablePruneComplexTypes();
        boolean jsonV2Rewrite = sv.isEnableJSONV2Rewrite();
        try {
            sv.setCboPruneSubfield(true);
            sv.setCboPruneJsonSubfield(true);
            sv.setEnablePruneComplexTypes(false);
            sv.setEnableJSONV2Rewrite(false);
            String implicit = "INSERT INTO decimal_target SELECT id, j->'a' FROM decimal_json";
            assertContains(getFragmentPlan(implicit), "get_json_double");
            List<TExprNode> casts = projectCasts(implicit);
            Assertions.assertFalse(casts.isEmpty(), implicit);
            Assertions.assertTrue(casts.stream().noneMatch(TExprNode::isCast_decimal_check_precision), implicit);

            String explicit = "INSERT INTO decimal_target SELECT id, CAST(j->'a' AS DECIMAL(5, 2)) FROM decimal_json";
            assertContains(getFragmentPlan(explicit), "get_json_double");
            Assertions.assertTrue(projectCasts(explicit).stream().anyMatch(TExprNode::isCast_decimal_check_precision),
                    explicit);
        } finally {
            sv.setCboPruneSubfield(pruneSubfield);
            sv.setCboPruneJsonSubfield(pruneJsonSubfield);
            sv.setEnablePruneComplexTypes(pruneComplexTypes);
            sv.setEnableJSONV2Rewrite(jsonV2Rewrite);
        }
    }

    @Test
    public void testStructCastByNameChecksPrecision() throws Exception {
        // By position the fields fit (DECIMAL(3, 0) to DECIMAL(3, 0), DECIMAL(5, 0) to DECIMAL(5, 0)), but by name
        // b goes from DECIMAL(5, 0) to DECIMAL(3, 0)
        String sql = "INSERT INTO decimal_struct_target SELECT id, " +
                "CAST(s AS STRUCT<b DECIMAL(3, 0), a DECIMAL(5, 0)>) FROM decimal_struct";
        SessionVariable sv = connectContext.getSessionVariable();
        long sqlMode = sv.getSqlMode();
        try {
            sv.setSqlMode(sqlMode | SqlModeHelper.MODE_STRUCT_CAST_BY_NAME);
            List<TExprNode> casts = projectCasts(sql);
            Assertions.assertTrue(casts.stream().anyMatch(n -> n.isCast_struct_by_name()
                    && n.isCast_decimal_check_precision()), sql);

            sv.setSqlMode(sqlMode & ~SqlModeHelper.MODE_STRUCT_CAST_BY_NAME);
            casts = projectCasts(sql);
            Assertions.assertFalse(casts.isEmpty(), sql);
            Assertions.assertTrue(casts.stream().noneMatch(TExprNode::isCast_decimal_check_precision), sql);
        } finally {
            sv.setSqlMode(sqlMode);
        }
    }

    @Test
    public void testPastPrecisionConstantIsLeftToTheBeWithErrorIfOverflow() throws Exception {
        String sql = "SELECT CAST('9999' AS DECIMAL(3, 0))";
        assertNotContains(getFragmentPlan(sql), "CAST('9999' AS DECIMAL");
        // With ERROR_IF_OVERFLOW the BE raises an error for 9999, so the FE doesn't fold the cast to NULL
        SessionVariable sv = connectContext.getSessionVariable();
        long sqlMode = sv.getSqlMode();
        try {
            sv.setSqlMode(sqlMode | SqlModeHelper.MODE_ERROR_IF_OVERFLOW);
            assertContains(getFragmentPlan(sql), "CAST('9999' AS DECIMAL");
        } finally {
            sv.setSqlMode(sqlMode);
        }
    }

    @Test
    public void testPrecisionCheckCanBeTurnedOff() throws Exception {
        SessionVariable sv = connectContext.getSessionVariable();
        boolean check = sv.isEnableDecimalCastPrecisionCheck();
        try {
            sv.setEnableDecimalCastPrecisionCheck(false);
            // The explicit cast checks only the range of the storage type again
            String insert = "INSERT INTO decimal_target SELECT id, CAST(n AS DECIMAL(5, 2)) FROM decimal_source";
            List<TExprNode> casts = projectCasts(insert);
            Assertions.assertFalse(casts.isEmpty(), insert);
            Assertions.assertTrue(casts.stream().noneMatch(TExprNode::isCast_decimal_check_precision), insert);
            // and a constant keeps its value
            assertContains(getFragmentPlan("SELECT CAST('9999' AS DECIMAL(3, 0))"), "9999");
        } finally {
            sv.setEnableDecimalCastPrecisionCheck(check);
        }
    }

    @Test
    public void testArrayFunctionOfCastLeftToTheBeIsNotFolded() throws Exception {
        // With ERROR_IF_OVERFLOW the cast of 9999 to DECIMAL(3, 0) is left for the BE to raise its error, so
        // array_min doesn't fold the elements under it either
        String sql = "SELECT array_min(CAST([9999] AS ARRAY<DECIMAL(3, 0)>))";
        SessionVariable sv = connectContext.getSessionVariable();
        long sqlMode = sv.getSqlMode();
        try {
            sv.setSqlMode(sqlMode | SqlModeHelper.MODE_ERROR_IF_OVERFLOW);
            assertContains(getFragmentPlan(sql), "array_min");
        } finally {
            sv.setSqlMode(sqlMode);
        }
    }

    @Test
    public void testListPartitionPruningFollowsThePrecisionCheck() throws Exception {
        // CAST(9999 AS DECIMAL(3, 0)) is NULL, so partition p9999 is pruned
        assertContains(getFragmentPlan("SELECT * FROM decimal_list WHERE CAST(k AS DECIMAL(3, 0)) > 0"),
                "partitions=2/3");
        assertContains(getFragmentPlan("SELECT * FROM decimal_list WHERE CAST(k AS DECIMAL(3, 0)) = 999"),
                "partitions=1/3");
        SessionVariable sv = connectContext.getSessionVariable();
        long sqlMode = sv.getSqlMode();
        try {
            // where the BE raises an error for it instead
            sv.setSqlMode(sqlMode | SqlModeHelper.MODE_ERROR_IF_OVERFLOW);
            assertContains(getFragmentPlan("SELECT * FROM decimal_list WHERE CAST(k AS DECIMAL(3, 0)) > 0"),
                    "partitions=3/3");
        } finally {
            sv.setSqlMode(sqlMode);
        }
    }
}
