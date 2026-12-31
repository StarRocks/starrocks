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

import com.starrocks.sql.ast.QueryRelation;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.expression.ExistsPredicate;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprNegateFunction;
import com.starrocks.sql.ast.expression.Subquery;
import com.starrocks.type.ArrayType;
import com.starrocks.type.BooleanType;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeFail;
import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeSuccess;

public class AnalyzeSubqueryTest {

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        AnalyzeTestUtil.init();
    }

    @Test
    public void testSimple() {
        analyzeSuccess("select k from (select v1 as k from t0) a");
        analyzeSuccess("select k from (select v1 + 1 as k from t0) a");
        analyzeSuccess("select k1, k2 from (select v1 as k1, v2 as k2 from t0) a");
        analyzeSuccess("select * from (select 1 from t0) a");
        analyzeSuccess("select * from (select k1, k2 from (select v1 as k1, v2 as k2 from t0) a) b");
        analyzeSuccess("select k1 from (select k1, k2 from (select v1 as k1, v2 as k2 from t0) a) b");
        analyzeSuccess("select b.k1 from (select k1, k2 from (select v1 as k1, v2 as k2 from t0) a) b");

        analyzeFail("select k_error from (select v1 + 1 as k from t0) a");
        analyzeFail("select a.k1 from (select k1, k2 from (select v1 as k1, v2 as k2 from t0) a) b");

        analyzeSuccess("select * from (select count(v1) from t0) a");
        analyzeFail("select * from (select count(v1) from t0)");

        analyzeSuccess(
                "select v1 from t0 where v2 in (select v4 from t1 where v3 = v5) or v2 = (select v4 from t1 where v3 = v5)");
        analyzeFail("select v1 from t0 order by (select v4 from t1)", "ORDER BY clause cannot contain subquery");

        analyzeSuccess("(((select * from t0)))");
        analyzeSuccess("(select * from t0) limit 1");
        analyzeSuccess("(select v1 from t0) order by v1 desc limit 1");
        analyzeSuccess("((select v1 from t0) order by v1 desc limit 1) order by v1");
        analyzeSuccess("((select v1 from t0) order by v1 desc limit 1) limit 2");
        analyzeFail("(select v1 from t0) order by err desc limit 1", "Column 'err' cannot be resolved");
    }

    @Test
    public void testInPredicate() {
        analyzeSuccess("select v1 from t0 where v2 in (select v3 from t1)");
        analyzeSuccess("select v1 from t0 where v2 in (select v4 from t1 where v3 = v5)");
        analyzeSuccess("select v1 from t0 where v2 in ((select v4 from t1 where v3 = v5))");
        analyzeSuccess("select v1 from t0 where v2 in (((select v4 from t1 where v3 = v5)))");

        analyzeSuccess("select v1 from t0 where v2 in (1, 2)");
        analyzeFail("select v1 from t0 where v2 in ((select v4 from t1 where v3 = v5), 2)",
                "In Predicate only support literal expression list");
        analyzeFail("select v1 from t0 where v2 in ((select v4 from t1 where v3 = v5), (select v4 from t1 where v3 = v5))",
                "In Predicate only support literal expression list");

        analyzeFail("SELECT * FROM T WHERE A IN 1, 2", "Getting syntax error at line 1, column 24." +
                " Detail message: Unexpected input 'IN', the most similar input is {<EOF>, ';'}.");
        analyzeFail("SELECT * FROM T WHERE A IN 1", "Getting syntax error at line 1, column 24." +
                " Detail message: Unexpected input 'IN', the most similar input is {<EOF>, ';'}.");
    }

    @Test
    public void testExistsSubquery() {
        analyzeSuccess("select v1 from t0 where exists (select v3 from t1)");
        analyzeSuccess("select v1 from t0 where exists (select v4 from t1 where v3 = v5)");
        analyzeSuccess("select v1 from t0 where exists ((select v4 from t1 where v3 = v5))");
        analyzeSuccess("select v1 from t0 where exists (((select v4 from t1 where v3 = v5)))");
    }

    @Test
    public void testExistsSubqueryOverComplexOrMetricColumn() {
        // EXISTS reads no value from its subquery, so the type of the first select item does not matter.
        analyzeSuccess("select v1 from t0 where exists (select v3 from tarray)");
        analyzeSuccess("select v1 from t0 where not exists (select v3 from tarray where tarray.v1 = t0.v1)");
        analyzeSuccess("select v1 from t0 where exists (select b1 from test_object where test_object.v1 = t0.v1)");
        analyzeSuccess("select v1, count(*) from t0 group by v1 having exists (select v3 from tarray)");
        analyzeSuccess("select exists (select v3 from tarray) or v1 > 1 from t0");
    }

    @Test
    public void testExistsSubqueryIsTypedByRowExistence() {
        SelectRelation select = (SelectRelation) ((QueryStatement) analyzeSuccess(
                "select v1 from t0 where exists (select v3 from tarray)")).getQueryRelation();
        ExistsPredicate exists = (ExistsPredicate) select.getWhereClause();
        Subquery subquery = (Subquery) exists.getChild(0);
        Assertions.assertTrue(subquery.isExistential());
        Assertions.assertEquals(BooleanType.BOOLEAN, subquery.getType());

        // EXISTS takes an existential copy of a plain subquery and leaves the plain one as it is.
        Subquery plain = new Subquery(subquery.getQueryStatement());
        ExistsPredicate built = new ExistsPredicate(plain, false);
        Assertions.assertFalse(plain.isExistential());
        Assertions.assertNotSame(plain, built.getChild(0));
        Assertions.assertTrue(((Subquery) built.getChild(0)).isExistential());
        Assertions.assertSame(subquery, subquery.asExistential());

        // A copy of the predicate, or its negation, still owns an existential subquery.
        Assertions.assertTrue(((Subquery) exists.clone().getChild(0)).isExistential());
        Expr negated = ExprNegateFunction.negate(exists);
        Assertions.assertTrue(((ExistsPredicate) negated).isNotExists());
        Assertions.assertTrue(((Subquery) negated.getChild(0)).isExistential());

        // A scalar subquery still yields its select item.
        select = (SelectRelation) ((QueryStatement) analyzeSuccess(
                "select (select v3 from tarray limit 1) from t0")).getQueryRelation();
        Subquery scalar = (Subquery) select.getOutputExpression().get(0);
        Assertions.assertFalse(scalar.isExistential());
        Assertions.assertTrue(scalar.getType() instanceof ArrayType);
    }

    @Test
    public void testScalarSubquery() {
        analyzeSuccess("select v1 from t0 where v2 = (select v3 from t1)");
        analyzeSuccess("select v1 from t0 where v2 = (select v4 from t1 where v3 = v5)");

        QueryRelation query = ((QueryStatement) analyzeSuccess(
                "select t0.*, v1+5 from t0 left join (select v4 from t1) a on v1 = a.v4")).getQueryRelation();
        Assertions.assertEquals("v1,v2,v3,v1 + 5", String.join(",", query.getColumnOutputNames()));
    }
}
