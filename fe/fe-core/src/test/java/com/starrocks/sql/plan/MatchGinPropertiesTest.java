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
import com.starrocks.sql.ast.expression.MatchExpr;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.operator.Projection;
import com.starrocks.sql.optimizer.operator.physical.PhysicalOlapScanOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalUnionOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.MatchExprOperator;
import com.starrocks.sql.optimizer.rule.tree.BindMatchGinPropertiesRule;
import com.starrocks.type.BooleanType;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;

/**
 * A MATCH carries the GIN index properties of its column to the BE, so a MATCH the scan cannot answer from
 * the index (above a join, in a projection, ...) is evaluated row by row there instead of failing.
 */
public class MatchGinPropertiesTest extends PlanTestBase {
    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        starRocksAssert.withTable("CREATE TABLE gin_docs (k INT, content VARCHAR(200), plain VARCHAR(200), " +
                "INDEX gin_content(content) USING GIN(\"parser\"=\"english\",\"imp_lib\"=\"builtin\")) " +
                "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES(\"replication_num\"=\"1\")");
        starRocksAssert.withTable("CREATE TABLE gin_untokenized (k INT, content VARCHAR(200), " +
                "INDEX gin_content(content) USING GIN(\"parser\"=\"none\",\"imp_lib\"=\"builtin\")) " +
                "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES(\"replication_num\"=\"1\")");
        starRocksAssert.withTable("CREATE TABLE gin_docs_std (k INT, content VARCHAR(200), " +
                "INDEX gin_content(content) USING GIN(\"parser\"=\"standard\",\"imp_lib\"=\"clucene\")) " +
                "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES(\"replication_num\"=\"1\")");
        starRocksAssert.withTable("CREATE TABLE gin_docs2 (k INT, content VARCHAR(200), " +
                "INDEX gin_content(content) USING GIN(\"parser\"=\"english\",\"imp_lib\"=\"builtin\")) " +
                "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES(\"replication_num\"=\"1\")");
        starRocksAssert.withTable("CREATE TABLE gin_tags (k INT, tag INT) " +
                "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES(\"replication_num\"=\"1\")");
    }

    private static int count(String haystack, String needle) {
        int n = 0;
        for (int i = haystack.indexOf(needle); i >= 0; i = haystack.indexOf(needle, i + 1)) {
            n++;
        }
        return n;
    }

    @Test
    public void testMatchInProjectionCarriesGinProperties() throws Exception {
        String plan = getThriftPlan("SELECT k, content MATCH 'fox', " +
                "CASE WHEN content MATCH_ANY 'fox dog' THEN 1 ELSE 0 END FROM gin_docs");
        Assertions.assertTrue(count(plan, "match_gin_properties:") >= 2, plan);
        Assertions.assertTrue(plan.contains("parser=english"), plan);
        Assertions.assertTrue(plan.contains("imp_lib=builtin"), plan);
    }

    @Test
    public void testMatchAboveJoinCarriesGinProperties() throws Exception {
        String sql = "SELECT d.k FROM gin_docs d JOIN gin_tags t ON d.k = t.k " +
                "WHERE d.content MATCH 'fox' OR t.tag = 20";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "MATCH 'fox'");
        String thrift = getThriftPlan(sql);
        Assertions.assertTrue(count(thrift, "match_gin_properties:") >= 1, thrift);
    }

    @Test
    public void testMatchPushedToScanCarriesGinProperties() throws Exception {
        String thrift = getThriftPlan("SELECT k FROM gin_docs WHERE content MATCH_ALL 'quick fox'");
        Assertions.assertTrue(thrift.contains("match_gin_properties:"), thrift);
    }

    @Test
    public void testMatchOnColumnWithoutGinIsRejected() {
        SemanticException e = Assertions.assertThrows(SemanticException.class,
                () -> getFragmentPlan("SELECT k FROM gin_docs WHERE plain MATCH 'fox'"));
        Assertions.assertTrue(e.getMessage().contains("MATCH requires a GIN index on column 'plain'"), e.getMessage());

        e = Assertions.assertThrows(SemanticException.class,
                () -> getFragmentPlan("SELECT k, plain MATCH_ANY 'fox' FROM gin_docs"));
        Assertions.assertTrue(e.getMessage().contains("MATCH requires a GIN index on column 'plain'"), e.getMessage());
    }

    @Test
    public void testMatchPhrase() throws Exception {
        String sql = "SELECT k FROM gin_docs WHERE content MATCH_PHRASE 'quick brown fox'";
        assertContains(getFragmentPlan(sql), "MATCH_PHRASE 'quick brown fox'");
        String thrift = getThriftPlan(sql);
        Assertions.assertTrue(thrift.contains("opcode:MATCH_PHRASE"), thrift);
        Assertions.assertTrue(thrift.contains("match_gin_properties:"), thrift);

        thrift = getThriftPlan("SELECT k, NOT (content MATCH_PHRASE 'brown fox') FROM gin_docs");
        Assertions.assertTrue(thrift.contains("opcode:MATCH_PHRASE"), thrift);
        Assertions.assertTrue(thrift.contains("match_gin_properties:"), thrift);
    }

    @Test
    public void testMatchPhraseOnUntokenizedIndexIsRejected() throws Exception {
        SemanticException e = Assertions.assertThrows(SemanticException.class,
                () -> getFragmentPlan("SELECT k FROM gin_untokenized WHERE content MATCH_PHRASE 'quick fox'"));
        Assertions.assertTrue(
                e.getMessage().contains("MATCH_PHRASE requires a GIN index with a parser on column 'content'"),
                e.getMessage());
        // The other MATCH operators still apply to an untokenized index.
        assertContains(getFragmentPlan("SELECT k FROM gin_untokenized WHERE content MATCH 'quick fox'"),
                "MATCH 'quick fox'");
    }

    @Test
    public void testMatchPhraseSlopIsReserved() throws Exception {
        for (String query : new String[] {"quick brown ~1", "quick brown ~12 ", "quick\t~0"}) {
            SemanticException e = Assertions.assertThrows(SemanticException.class,
                    () -> getFragmentPlan("SELECT k FROM gin_docs WHERE content MATCH_PHRASE '" + query + "'"));
            Assertions.assertTrue(e.getMessage().contains("MATCH_PHRASE does not support slop ('~N') yet"),
                    e.getMessage());
        }
        // Only a trailing ' ~N' is the slop syntax.
        for (String query : new String[] {"quick~1", "quick ~ 1", "~1 quick", "quick ~x"}) {
            assertContains(getFragmentPlan("SELECT k FROM gin_docs WHERE content MATCH_PHRASE '" + query + "'"),
                    "MATCH_PHRASE");
        }
        // The other MATCH operators keep their meaning.
        assertContains(getFragmentPlan("SELECT k FROM gin_docs WHERE content MATCH_ALL 'quick brown ~1'"),
                "MATCH_ALL");
    }

    @Test
    public void testMatchPhraseIsNotReserved() throws Exception {
        assertContains(getFragmentPlan("SELECT k AS match_phrase FROM gin_docs"), "OUTPUT EXPRS");
    }

    @Test
    public void testMatchPushedThroughUnionGetsEachBranchGinProperties() throws Exception {
        // The UNION output is not a base column; pushed down to each scan, the MATCH gets that scan's index.
        String sql = "SELECT * FROM (SELECT content FROM gin_docs UNION ALL SELECT content FROM gin_docs_std) u " +
                "WHERE content MATCH_PHRASE 'quick brown'";
        String thrift = getThriftPlan(sql);
        Assertions.assertEquals(2, count(thrift, "match_gin_properties:"), thrift);
        Assertions.assertTrue(thrift.contains("parser=english"), thrift);
        Assertions.assertTrue(thrift.contains("parser=standard"), thrift);

        thrift = getThriftPlan("SELECT * FROM (SELECT content FROM gin_docs UNION ALL " +
                "SELECT content FROM gin_docs_std) u WHERE NOT (content MATCH_ALL 'quick brown')");
        Assertions.assertEquals(2, count(thrift, "match_gin_properties:"), thrift);
    }

    @Test
    public void testMatchPushedThroughUnionChecksEachBranchIndex() {
        SemanticException e = Assertions.assertThrows(SemanticException.class,
                () -> getThriftPlan("SELECT * FROM (SELECT content FROM gin_docs UNION ALL " +
                        "SELECT content FROM gin_untokenized) u WHERE content MATCH_PHRASE 'quick brown'"));
        Assertions.assertTrue(e.getMessage().contains("MATCH_PHRASE requires a GIN index with a parser"),
                e.getMessage());

        e = Assertions.assertThrows(SemanticException.class,
                () -> getThriftPlan("SELECT * FROM (SELECT content FROM gin_docs UNION ALL " +
                        "SELECT plain FROM gin_docs) u WHERE content MATCH 'fox'"));
        Assertions.assertTrue(e.getMessage().contains("MATCH requires a GIN index on column 'plain'"), e.getMessage());
    }

    @Test
    public void testMatchOnDerivedColumnIsLeftToTheIndex() throws Exception {
        // An aggregate output is not a base column: no properties are attached and nothing is rejected here.
        String thrift = getThriftPlan("SELECT * FROM (SELECT k, max(content) AS c FROM gin_docs GROUP BY k) t " +
                "WHERE c MATCH 'fox'");
        Assertions.assertFalse(thrift.contains("match_gin_properties:"), thrift);
    }

    @Test
    public void testMatchInProjectionOverUnionGetsTheBranchesGinProperties() throws Exception {
        for (String union : new String[] {"UNION ALL", "UNION"}) {
            String thrift = getThriftPlan("SELECT k, content MATCH_PHRASE 'quick fox' FROM (SELECT k, content " +
                    "FROM gin_docs " + union + " SELECT k, content FROM gin_docs2) u");
            Assertions.assertEquals(1, count(thrift, "match_gin_properties:"), thrift);
            Assertions.assertTrue(thrift.contains("parser=english"), thrift);
        }
    }

    @Test
    public void testMatchAboveJoinOverUnionGetsTheBranchesGinProperties() throws Exception {
        String sql = "SELECT u.k FROM (SELECT k, content FROM gin_docs UNION ALL SELECT k, content FROM gin_docs2) u " +
                "JOIN gin_tags t ON u.k = t.k WHERE u.content MATCH 'fox' OR t.tag = 20";
        String thrift = getThriftPlan(sql);
        Assertions.assertEquals(1, count(thrift, "match_gin_properties:"), thrift);
        Assertions.assertTrue(thrift.contains("parser=english"), thrift);
    }

    @Test
    public void testMatchInProjectionOverReusedCteGetsGinProperties() throws Exception {
        double reuseRatio = connectContext.getSessionVariable().getCboCTERuseRatio();
        connectContext.getSessionVariable().setCboCTERuseRatio(0);
        try {
            String sql = "WITH c AS (SELECT k, content FROM gin_docs) " +
                    "SELECT a.k, a.content MATCH_ANY 'fox dog' FROM c a JOIN c b ON a.k = b.k";
            assertContains(getFragmentPlan(sql), "MultiCastDataSinks");
            String thrift = getThriftPlan(sql);
            Assertions.assertEquals(1, count(thrift, "match_gin_properties:"), thrift);
            Assertions.assertTrue(thrift.contains("parser=english"), thrift);
        } finally {
            connectContext.getSessionVariable().setCboCTERuseRatio(reuseRatio);
        }
    }

    @Test
    public void testMatchOverUnionOfDifferentIndexesIsRejected() {
        // Pushed down to the scans, each branch uses its own index; above the UNION one tokenizer must fit all rows.
        SemanticException e = Assertions.assertThrows(SemanticException.class,
                () -> getThriftPlan("SELECT content MATCH 'fox' FROM (SELECT content FROM gin_docs UNION ALL " +
                        "SELECT content FROM gin_docs_std) u"));
        Assertions.assertTrue(e.getMessage().contains("MATCH on 'content' reads columns whose GIN indexes " +
                "tokenize differently"), e.getMessage());

        e = Assertions.assertThrows(SemanticException.class,
                () -> getThriftPlan("SELECT content MATCH 'fox' FROM (SELECT content FROM gin_docs UNION ALL " +
                        "SELECT plain FROM gin_docs) u"));
        Assertions.assertTrue(e.getMessage().contains("MATCH requires a GIN index on column 'plain'"), e.getMessage());
    }

    @Test
    public void testMatchOverUnionWithComputedBranchIsLeftAsIs() throws Exception {
        // A branch that does not read a column: the MATCH is not traced to scans alone and gets no properties.
        String thrift = getThriftPlan("SELECT content MATCH 'fox' FROM (SELECT content FROM gin_docs UNION ALL " +
                "SELECT 'quick fox') u");
        Assertions.assertFalse(thrift.contains("match_gin_properties:"), thrift);
    }

    @Test
    public void testLineageOfSharedSubtreesIsTracedOnce() throws Exception {
        // A plan reaches the same subtree on many paths when CTE producers are reused, e.g. nested CTEs that each
        // UNION two references to the previous one. Build that shape directly: `depth` UNIONs whose two inputs are
        // the same subtree, over a scan. The MATCH column has 2^depth paths to the scan; each subtree is traced once.
        OptExpression scan = UtFrameUtils.getPlanAndFragment(connectContext, "SELECT content FROM gin_docs")
                .second.getPhysicalPlan();
        while (!(scan.getOp() instanceof PhysicalOlapScanOperator)) {
            scan = scan.inputAt(0);
        }
        Assertions.assertNull(scan.getOp().getProjection());
        ColumnRefOperator column = ((PhysicalOlapScanOperator) scan.getOp()).getColRefToColumnMetaMap().keySet()
                .stream().filter(ref -> ref.getName().equals("content")).findFirst().orElseThrow();
        int depth = 40;
        OptExpression plan = scan;
        for (int i = 0; i < depth; i++) {
            ColumnRefOperator output = new ColumnRefOperator(100000 + i, column.getType(), "content", true);
            plan = OptExpression.create(new PhysicalUnionOperator(List.of(output), List.of(List.of(column),
                    List.of(column)), true, -1, null, null), plan, plan);
            column = output;
        }
        ColumnRefOperator matched = new ColumnRefOperator(200000, BooleanType.BOOLEAN, "matched", true);
        plan.getOp().setProjection(new Projection(Map.of(matched, new MatchExprOperator(MatchExpr.MatchOperator.MATCH,
                column, ConstantOperator.createVarchar("fox")))));

        OptExpression root = plan;
        Assertions.assertTimeoutPreemptively(Duration.ofSeconds(30),
                () -> new BindMatchGinPropertiesRule().rewrite(root, null));
        MatchExprOperator bound = (MatchExprOperator) root.getOp().getProjection().getColumnRefMap().get(matched);
        Assertions.assertNotNull(bound.getGinProperties());
        Assertions.assertEquals("english", bound.getGinProperties().get("parser"));
    }
}
