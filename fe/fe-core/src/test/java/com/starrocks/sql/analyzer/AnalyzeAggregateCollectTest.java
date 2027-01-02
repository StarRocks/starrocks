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

package com.starrocks.sql.analyzer;

import com.starrocks.sql.ast.OrderByElement;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.TreeNode;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeFail;
import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeSuccess;

// The aggregate functions SelectAnalyzer collects from the select list, HAVING and ORDER BY.
public class AnalyzeAggregateCollectTest {
    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        AnalyzeTestUtil.init();
    }

    private static SelectRelation analyzeSelect(String sql) {
        return (SelectRelation) ((QueryStatement) analyzeSuccess(sql)).getQueryRelation();
    }

    private static void assertSameNodes(List<? extends Expr> expected, List<? extends Expr> actual) {
        Assertions.assertEquals(expected.size(), actual.size());
        for (int i = 0; i < expected.size(); i++) {
            Assertions.assertSame(expected.get(i), actual.get(i), "at " + i);
        }
    }

    // What TreeNode.collect, which collected the aggregates before, finds in the same expressions.
    private static List<FunctionCallExpr> treeNodeCollectAggregates(List<Expr> roots) {
        List<FunctionCallExpr> aggregates = new ArrayList<>();
        TreeNode.collect(roots, ExprUtils.isAggregatePredicate(), aggregates);
        return aggregates;
    }

    @Test
    public void testEqualAggregatesAreCollectedOnce() {
        SelectRelation select = analyzeSelect("select sum(v1), max(v2), sum(v1), sum(V1), count(distinct v1), " +
                "count(v1), sum(v1 + 1), sum(v1 + 2), sum(V1 + 1) from t0");
        List<Expr> output = select.getOutputExpression();
        assertSameNodes(List.of(output.get(0), output.get(1), output.get(4), output.get(5), output.get(6),
                output.get(7)), select.getAggregate());
        assertSameNodes(treeNodeCollectAggregates(output), select.getAggregate());
    }

    @Test
    public void testAggregatesInHavingAndOrderBy() {
        SelectRelation select = analyzeSelect("select v1, sum(v2) from t0 group by v1 " +
                "having sum(v2) > 1 and max(v3) > 0 order by sum(v2), min(v3), max(v3)");
        List<Expr> orderBy = select.getOrderBy().stream().map(OrderByElement::getExpr).collect(Collectors.toList());
        List<Expr> roots = new ArrayList<>(select.getOutputExpression());
        roots.add(select.getHaving());
        roots.addAll(orderBy);
        // sum(v2) of the select list, max(v3) of HAVING, min(v3) of ORDER BY.
        Assertions.assertEquals(List.of("sum", "max", "min"),
                select.getAggregate().stream().map(FunctionCallExpr::getFunctionName).collect(Collectors.toList()));
        assertSameNodes(treeNodeCollectAggregates(roots), select.getAggregate());

        // The ORDER BY scope resolves against the aggregates of ORDER BY, then the GROUP BY keys.
        List<Expr> orderSource = select.getOrderSourceExpressions();
        Assertions.assertEquals(4, orderSource.size());
        assertSameNodes(treeNodeCollectAggregates(orderBy), orderSource.subList(0, 3));
        Assertions.assertSame(select.getGroupBy().get(0), orderSource.get(3));
    }

    @Test
    public void testOrderByAggregateNeedsAnAggregateQuery() {
        analyzeSuccess("select max(v1) from t0 order by sum(v2)");
        analyzeSuccess("select v1 from t0 group by v1 order by sum(v2)");
        // An aggregate in HAVING makes it an aggregate query too.
        analyzeSuccess("select 1 from t0 having sum(v2) > 0 order by sum(v2)");
        analyzeFail("select 1 from t0 order by sum(v2)",
                "ORDER BY contains aggregate function and applies to the result of a non-aggregated query");
    }

    @Test
    public void testManyAggregates() {
        // The shape of a wide INSERT, which had 6,000 aggregates whose collection took N * N / 2 equals calls.
        String[] functions = {"sum", "max", "avg", "count"};
        int keys = 500;
        StringBuilder sql = new StringBuilder("select ta");
        for (int round = 0; round < 2; round++) {
            // The second round repeats every aggregate of the first.
            for (int i = 0; i < keys; i++) {
                for (String function : functions) {
                    sql.append(", ").append(function).append("(get_json_double(ta, '$.k").append(i).append("'))");
                }
            }
        }
        SelectRelation select = analyzeSelect(sql + " from tall group by ta");
        List<Expr> output = select.getOutputExpression();
        assertSameNodes(output.subList(1, 1 + keys * functions.length), select.getAggregate());
    }
}
