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

import com.starrocks.sql.ast.JoinRelation;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.TableFunctionRelation;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;

import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeFail;
import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeSuccess;

public class AnalyzeArrayJoinTest {

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        AnalyzeTestUtil.init();
    }

    private static SelectRelation select(String sql) {
        return (SelectRelation) ((QueryStatement) analyzeSuccess(sql)).getQueryRelation();
    }

    private static List<Expr> outputs(String sql) {
        return select(sql).getOutputExpression();
    }

    private static TableFunctionRelation arrayJoinOf(SelectRelation select) {
        JoinRelation join = (JoinRelation) select.getRelation();
        return (TableFunctionRelation) join.getRight();
    }

    @Test
    public void testOutputShadowsColumnOfSameName() {
        // As in ClickHouse, the expanded element replaces the array for an unqualified reference.
        Assertions.assertTrue(outputs("select v1, v3 from tarray array join v3").get(1).getType().isBigint());
        Assertions.assertTrue(outputs("select v3 from tarray array join v3 as v3").get(0).getType().isBigint());
        Assertions.assertTrue(outputs("select v3 from tarray array join tarray.v3").get(0).getType().isBigint());
        analyzeSuccess("select v1 from tarray array join v3 where v3 > 1 group by v1, v3 having max(v3) > 0 order by v3");

        // A qualified reference still reaches the original array, and so does any other name for it.
        Assertions.assertTrue(outputs("select tarray.v3 from tarray array join v3").get(0).getType().isArrayType());
        List<Expr> aliased = outputs("select v3, x from tarray array join v3 as x");
        Assertions.assertTrue(aliased.get(0).getType().isArrayType());
        Assertions.assertTrue(aliased.get(1).getType().isBigint());
    }

    @Test
    public void testStar() {
        SelectRelation star = select("select * from tarray array join v3");
        Assertions.assertEquals("[v1, v2, v4, v5, v3]", star.getColumnOutputNames().toString());
        Assertions.assertTrue(star.getOutputExpression().get(4).getType().isBigint());

        SelectRelation qualified = select("select tarray.* from tarray array join v3");
        Assertions.assertEquals("[v1, v2, v3, v4, v5]", qualified.getColumnOutputNames().toString());
        Assertions.assertTrue(qualified.getOutputExpression().get(2).getType().isArrayType());

        Assertions.assertEquals("[v1, v2, v3, v4, v5, x]",
                select("select * from tarray array join v3 as x").getColumnOutputNames().toString());
    }

    @Test
    public void testOutputNames() {
        Assertions.assertEquals("[v3]", arrayJoinOf(select("select 1 from tarray array join tarray.v3"))
                .getColumnOutputNames().toString());
        Assertions.assertEquals("[v3]", arrayJoinOf(select("select 1 from tarray array join `v3`"))
                .getColumnOutputNames().toString());
        Assertions.assertEquals("[split('a,b',',')]",
                arrayJoinOf(select("select 1 from tarray array join split('a,b', ',')"))
                        .getColumnOutputNames().toString());
        analyzeFail("select x from tarray array join v3 as x, v4 as x", "Column 'x' is ambiguous");
    }

    @Test
    public void testFlagsReachTheTableFunction() {
        TableFunctionRelation inner = arrayJoinOf(select("select x from tarray array join v3 as x"));
        Assertions.assertTrue(inner.getIsArrayJoin());
        Assertions.assertTrue(inner.getTableFunction().isArrayJoin());
        Assertions.assertFalse(inner.getTableFunction().isLeftJoin());

        TableFunctionRelation left = arrayJoinOf(select("select x from tarray left array join v3 as x, v4 as y"));
        Assertions.assertTrue(left.getTableFunction().isArrayJoin());
        Assertions.assertTrue(left.getTableFunction().isLeftJoin());

        // The flags are set on a copy: the builtin unnest stays a plain UNNEST for other queries.
        TableFunctionRelation plain = arrayJoinOf(select("select * from tarray, unnest(v3, v4) t(a, b)"));
        Assertions.assertFalse(plain.getTableFunction().isArrayJoin());
        Assertions.assertNotSame(inner.getTableFunction(), plain.getTableFunction());
    }

    @Test
    public void testPrintsBackAsArrayJoin() {
        String[] queries = {
                "select v1, x from tarray array join v3 as x",
                "select v1, v3, y from tarray left array join v3, v4 as y",
                "select * from tarray array join split('a,b', ',')",
                "select x from tarray t join t0 on t.v1 = t0.v1 array join t.v3 as x where x > 1",
        };
        for (String sql : queries) {
            SelectRelation original = select(sql);
            String printed = AstToSQLBuilder.toSQL(original);
            Assertions.assertTrue(printed.contains("ARRAY JOIN"), printed);
            Assertions.assertFalse(printed.contains("LATERAL"), printed);

            SelectRelation reparsed = select(printed);
            Assertions.assertEquals(original.getColumnOutputNames(), reparsed.getColumnOutputNames(), printed);
            TableFunctionRelation arrayJoin = arrayJoinOf(reparsed);
            Assertions.assertTrue(arrayJoin.getTableFunction().isArrayJoin(), printed);
            Assertions.assertEquals(arrayJoinOf(original).getTableFunction().isLeftJoin(),
                    arrayJoin.getTableFunction().isLeftJoin(), printed);
        }
    }
}
