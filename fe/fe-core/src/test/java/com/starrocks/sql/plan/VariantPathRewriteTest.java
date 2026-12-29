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

import com.starrocks.catalog.Column;
import com.starrocks.catalog.ColumnAccessPath;
import com.starrocks.catalog.Table;
import com.starrocks.qe.SqlModeHelper;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.rule.tree.VariantPathRewriteRule;
import com.starrocks.type.IntegerType;
import com.starrocks.type.TypeFactory;
import com.starrocks.type.VariantType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

public class VariantPathRewriteTest extends ConnectorPlanTestBase {
    private static final int MAX_LEN = TypeFactory.getOlapMaxVarcharLength();

    private static final String VARIANT_TABLE = "iceberg0.unpartitioned_db.variant_t0";
    private static final String DOTTED_VARIANT_TABLE = "iceberg0.unpartitioned_db.variant_dotted_t0";

    @Test
    public void testProjectionRewrite() throws Exception {
        connectContext.getSessionVariable().setEnableVariantPathRewrite(true);
        String sql = "select get_variant_int(v, '$.a.b') from " + VARIANT_TABLE;
        String plan = getFragmentPlan(sql);
        assertContains(plan, "IcebergScanNode");
        assertContains(plan, "v.a.b");

        String verbose = getVerboseExplain(sql);
        assertContains(verbose, "ExtendedColumnAccessPath: [/v(bigint(20))/a(bigint(20))/b(bigint(20))]");
    }

    @Test
    public void testIsVariantNull() throws Exception {
        String plan = getFragmentPlan("select is_variant_null(variant_query(v, '$.a')) from " + VARIANT_TABLE);
        assertContains(plan, "is_variant_null");
        // is_variant_null returns false for SQL NULL, so a NULL argument must not be folded into a NULL result.
        plan = getFragmentPlan("select is_variant_null(NULL) from " + VARIANT_TABLE);
        assertContains(plan, "is_variant_null");
    }

    @Test
    public void testRewriteDisabled() throws Exception {
        connectContext.getSessionVariable().setEnableVariantPathRewrite(false);
        String sql = "select get_variant_int(v, '$.a.b') from " + VARIANT_TABLE;
        String plan = getFragmentPlan(sql);
        assertContains(plan, "get_variant_int");

        String verbose = getVerboseExplain(sql);
        assertNotContains(verbose, "ExtendedColumnAccessPath");
    }

    @Test
    public void testPredicateRewrite() throws Exception {
        connectContext.getSessionVariable().setEnableVariantPathRewrite(true);
        String sql = "select * from " + VARIANT_TABLE + " where get_variant_int(v, '$.a.b') > 10";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "PREDICATES:");
        assertContains(plan, "v.a.b > 10");

        String verbose = getVerboseExplain(sql);
        assertContains(verbose, "ExtendedColumnAccessPath: [/v(bigint(20))/a(bigint(20))/b(bigint(20))]");
    }

    @Test
    public void testUnsupportedArrayPathNotRewrite() throws Exception {
        connectContext.getSessionVariable().setEnableVariantPathRewrite(true);
        String sql = "select get_variant_int(v, '$.a[0]') from " + VARIANT_TABLE;
        String plan = getFragmentPlan(sql);
        assertContains(plan, "get_variant_int");

        String verbose = getVerboseExplain(sql);
        assertNotContains(verbose, "ExtendedColumnAccessPath");
    }

    @Test
    public void testMixedTypeSamePathPartialRewrite() throws Exception {
        connectContext.getSessionVariable().setEnableVariantPathRewrite(true);
        String sql = "select get_variant_int(v, '$.a.b'), get_variant_double(v, '$.a.b') from " + VARIANT_TABLE;
        String plan = getFragmentPlan(sql);
        assertContains(plan, "v.a.b");
        assertContains(plan, "get_variant_double");

        String verbose = getVerboseExplain(sql);
        assertContains(verbose, "ExtendedColumnAccessPath: [/v(bigint(20))/a(bigint(20))/b(bigint(20))]");
    }

    @Test
    public void testCastVariantQueryRewrite() throws Exception {
        connectContext.getSessionVariable().setEnableVariantPathRewrite(true);
        String sql = "select cast(variant_query(v, '$.profile.rank') as bigint) from " + VARIANT_TABLE;
        String plan = getFragmentPlan(sql);
        assertContains(plan, "v.profile.rank");

        String verbose = getVerboseExplain(sql);
        assertContains(verbose, "ExtendedColumnAccessPath: [/v(bigint(20))/profile(bigint(20))/rank(bigint(20))]");
    }

    @Test
    public void testCastVariantQueryNotRewrittenWhenAllowThrowException() throws Exception {
        connectContext.getSessionVariable().setEnableVariantPathRewrite(true);
        long prevSqlMode = connectContext.getSessionVariable().getSqlMode();
        connectContext.getSessionVariable().setSqlMode(prevSqlMode | SqlModeHelper.MODE_ALLOW_THROW_EXCEPTION);
        try {
            // A virtual column converts leniently, so a strict CAST stays an expression that can raise.
            String sql = "select cast(variant_query(v, '$.profile.rank') as int) from " + VARIANT_TABLE;
            String verbose = getVerboseExplain(sql);
            assertContains(verbose, "variant_query");
            assertNotContains(verbose, "ExtendedColumnAccessPath");

            // get_variant_* returns NULL on a failed conversion in either mode, so it is still rewritten.
            verbose = getVerboseExplain("select get_variant_int(v, '$.a.b') from " + VARIANT_TABLE);
            assertContains(verbose, "ExtendedColumnAccessPath: [/v(bigint(20))/a(bigint(20))/b(bigint(20))]");
        } finally {
            connectContext.getSessionVariable().setSqlMode(prevSqlMode);
        }
    }

    @Test
    public void testCastVariantQueryRewriteToTime() throws Exception {
        connectContext.getSessionVariable().setEnableVariantPathRewrite(true);
        String sql = "select cast(variant_query(v, '$.profile.rank') as time) from " + VARIANT_TABLE;
        String plan = getFragmentPlan(sql);
        assertContains(plan, "v.profile.rank");

        String verbose = getVerboseExplain(sql);
        assertContains(verbose, "ExtendedColumnAccessPath");
        assertContains(verbose, "/v(TIME)/profile(TIME)/rank(TIME)");
    }

    @Test
    public void testCastVariantQueryRewriteToDecimal() throws Exception {
        connectContext.getSessionVariable().setEnableVariantPathRewrite(true);
        String sql = "select cast(variant_query(v, '$.profile.rank') as decimal(10, 2)) from " + VARIANT_TABLE;
        String plan = getFragmentPlan(sql);
        assertContains(plan, "v.profile.rank");

        String verbose = getVerboseExplain(sql);
        assertContains(verbose, "ExtendedColumnAccessPath");
        assertContains(verbose,
                "/v(decimal(10, 2))/profile(decimal(10, 2))/rank(decimal(10, 2))");
    }

    @Test
    public void testAggregateRewrite() throws Exception {
        connectContext.getSessionVariable().setEnableVariantPathRewrite(true);
        String sql = "select sum(get_variant_int(v, '$.metrics.views')) from " + VARIANT_TABLE;
        String plan = getFragmentPlan(sql);
        assertContains(plan, "sum");
        assertContains(plan, "v.metrics.views");

        String verbose = getVerboseExplain(sql);
        assertContains(verbose, "ExtendedColumnAccessPath: [/v(bigint(20))/metrics(bigint(20))/views(bigint(20))]");
    }

    @Test
    public void testPrefixAndDescendantPathBothRewrite() throws Exception {
        connectContext.getSessionVariable().setEnableVariantPathRewrite(true);
        String sql = "select cast(variant_query(v, '$.a.b') as bigint), get_variant_int(v, '$.a.b.c') from "
                + VARIANT_TABLE;
        String plan = getFragmentPlan(sql);
        // Both paths are rewritten as virtual columns
        assertContains(plan, "v.a.b");
        assertContains(plan, "v.a.b.c");

        String verbose = getVerboseExplain(sql);
        // Both virtual columns appear in the extended access path list
        assertContains(verbose, "/v(bigint(20))/a(bigint(20))/b(bigint(20))/c(bigint(20))");
        assertContains(verbose, "/v(bigint(20))/a(bigint(20))/b(bigint(20))");
    }

    @Test
    public void testSiblingLeafPathsRewriteIndependently() throws Exception {
        connectContext.getSessionVariable().setEnableVariantPathRewrite(true);
        String sql = "select get_variant_int(v, '$.metrics.views'), get_variant_string(v, '$.profile.department') from "
                + VARIANT_TABLE;

        String plan = getFragmentPlan(sql);
        assertContains(plan, "v.metrics.views");
        assertContains(plan, "v.profile.department");

        String verbose = getVerboseExplain(sql);
        assertContains(verbose, "ColumnAccessPath:");
        assertContains(verbose, "/v(bigint(20))/metrics(bigint(20))/views(bigint(20))");
        assertContains(verbose, "/v(varchar(" + MAX_LEN
                + "))/profile(varchar(" + MAX_LEN + "))/department(varchar(" + MAX_LEN + "))");
    }

    @Test
    public void testRootVariantAndVirtualColumnCoexist() throws Exception {
        connectContext.getSessionVariable().setEnableVariantPathRewrite(true);
        String sql = "select v, get_variant_int(v, '$.id') from " + VARIANT_TABLE;

        String plan = getFragmentPlan(sql);
        assertContains(plan, "v.id");

        String verbose = getVerboseExplain(sql);
        assertContains(verbose, "ExtendedColumnAccessPath: [/v(bigint(20))/id(bigint(20))]");
    }

    @Test
    public void testRootVariantAndVirtualPredicateCoexist() throws Exception {
        connectContext.getSessionVariable().setEnableVariantPathRewrite(true);
        String sql = "select v from " + VARIANT_TABLE + " where get_variant_int(v, '$.id') = 1000";

        String plan = getFragmentPlan(sql);
        assertContains(plan, "PREDICATES:");
        assertContains(plan, "v.id = 1000");

        String verbose = getVerboseExplain(sql);
        assertContains(verbose, "ExtendedColumnAccessPath: [/v(bigint(20))/id(bigint(20))]");
    }

    @Test
    public void testCastRewriteRequiresDirectVariantQueryChild() throws Exception {
        connectContext.getSessionVariable().setEnableVariantPathRewrite(true);
        String sql = "select cast(ifnull(variant_query(v, '$.a'), variant_query(v, '$.b')) as bigint) from "
                + VARIANT_TABLE;

        String plan = getFragmentPlan(sql);
        assertContains(plan, "CAST(ifnull");
        assertNotContains(plan, "v.a");
        assertNotContains(plan, "v.b");

        String verbose = getVerboseExplain(sql);
        assertNotContains(verbose, "ExtendedColumnAccessPath:");
    }

    @Test
    public void testNonRewritableCastDoesNotBlockSiblingLeafRewrite() throws Exception {
        connectContext.getSessionVariable().setEnableVariantPathRewrite(true);
        String sql = "select cast(ifnull(variant_query(v, '$.a.b.c'), variant_query(v, '$.x')) as bigint), "
                + "get_variant_int(v, '$.a.b') from " + VARIANT_TABLE;

        String plan = getFragmentPlan(sql);
        assertContains(plan, "CAST(ifnull");
        assertContains(plan, "v.a.b");
        assertNotContains(plan, "v.a.b.c");

        String verbose = getVerboseExplain(sql);
        assertContains(verbose, "ExtendedColumnAccessPath: [/v(bigint(20))/a(bigint(20))/b(bigint(20))]");
        assertNotContains(verbose,
                "ExtendedColumnAccessPath: [/v(bigint(20))/a(bigint(20))/b(bigint(20))/c(bigint(20))]");
    }

    @Test
    public void testVariantSubfieldPruning() throws Exception {
        // Generic subfield pruning (variant path rewrite disabled): the prune-subfield rule populates
        // ColumnAccessPath on the scan node. It is scan-agnostic and is exposed for Iceberg variant
        // columns the same way it was for the (now DDL-rejected) OLAP variant column.
        connectContext.getSessionVariable().setEnableVariantPathRewrite(false);
        int prevDepth = connectContext.getSessionVariable().getCboPruneJsonSubfieldDepth();
        try {
            String sql = "select get_variant_int(v, '$.a.b'), get_variant_string(v, '$.c') from " + VARIANT_TABLE;
            String plan = getVerboseExplain(sql);
            assertContains(plan, "ColumnAccessPath: [/v/a/b(bigint(20)), /v/c(varchar(" + MAX_LEN + "))]");

            sql = "select get_variant_int(v, '$.a'), get_variant_string(v, '$.a') from " + VARIANT_TABLE;
            plan = getVerboseExplain(sql);
            assertContains(plan, "ColumnAccessPath: [/v/a(variant)]");

            sql = "select variant_query(v, '$.profile.rank') from " + VARIANT_TABLE;
            plan = getVerboseExplain(sql);
            assertContains(plan, "ColumnAccessPath: [/v/profile/rank(variant)]");

            connectContext.getSessionVariable().setCboPruneJsonSubfieldDepth(1);

            sql = "select get_variant_int(v, '$.a.b') from " + VARIANT_TABLE;
            plan = getVerboseExplain(sql);
            assertContains(plan, "ColumnAccessPath: [/v/a(variant)]");

            sql = "select get_variant_int(v, '$.a[0]') from " + VARIANT_TABLE;
            plan = getVerboseExplain(sql);
            assertContains(plan, "ColumnAccessPath: [/v/a(variant)]");

            connectContext.getSessionVariable().setCboPruneJsonSubfieldDepth(20);

            sql = "select get_variant_int(v, 'a.b'), get_variant_string(v, '$.\"profile.name\".first') from "
                    + VARIANT_TABLE;
            plan = getVerboseExplain(sql);
            assertContains(plan, "ColumnAccessPath: [/v/\"profile.name\"/first(varchar(" + MAX_LEN + ")), /v/a/b(bigint(20))]");

            sql = "select variant_query(v, '$.a.b'), get_variant_string(v, '$.a.b') from " + VARIANT_TABLE;
            plan = getVerboseExplain(sql);
            assertContains(plan, "ColumnAccessPath: [/v/a/b(variant)]");

            sql = "select get_variant_int(v, '$.a.b'), get_variant_double(v, '$.a.b') from " + VARIANT_TABLE;
            plan = getVerboseExplain(sql);
            assertContains(plan, "ColumnAccessPath: [/v/a/b(variant)]");
        } finally {
            connectContext.getSessionVariable().setCboPruneJsonSubfieldDepth(prevDepth);
        }
    }

    @Test
    public void testExtendedColumnInheritsSourcePhysicalName() {
        ColumnRefFactory columnRefFactory = new ColumnRefFactory();
        VariantPathRewriteRule.VariantPathRewriteContext context =
                new VariantPathRewriteRule.VariantPathRewriteContext(columnRefFactory);

        Table table = Mockito.mock(Table.class);
        Column sourceColumn = new Column("v_new", VariantType.VARIANT, false, null, null,
                true, null, "", Column.COLUMN_UNIQUE_ID_INIT_VALUE, "v");
        Mockito.when(table.getId()).thenReturn(1L);
        Mockito.when(table.getColumn("v_new")).thenReturn(sourceColumn);
        Mockito.when(table.containColumn("v_new.a")).thenReturn(false);

        ColumnRefOperator sourceColumnRef = columnRefFactory.create("v_new", VariantType.VARIANT, true);
        columnRefFactory.updateColumnRefToColumns(sourceColumnRef, sourceColumn, table);

        ColumnAccessPath accessPath =
                ColumnAccessPath.createLinearPath(java.util.List.of("v_new", "a"), IntegerType.BIGINT);
        accessPath.setExtended(true);

        ColumnRefOperator extendedColumnRef = context.getOrCreateColumn(sourceColumnRef, accessPath).second;
        Column extendedColumn = context.getExtendedColumns().get(extendedColumnRef);

        Assertions.assertNotNull(extendedColumn);
        Assertions.assertEquals("v_new.a", extendedColumn.getName());
        Assertions.assertEquals("v", extendedColumn.getPhysicalName());
    }

    /**
     * The extended column's identity is the flat string columnId + "." + fields, and it is split apart
     * again on "." -- by pathFromColumn, and independently by the backend, which rebuilds it with
     * ColumnAccessPath::linear_path(). A column name carrying a "." is cut in the wrong place, so the
     * access path names whatever column the first segment happens to be. On the JSON side the same
     * defect was measured on a cluster as a silent read of a sibling column.
     *
     * Both entry points have to decline: visitCall reaches createColumnAccessExpression through
     * rewriteVariantFunction, and visitCastOperator reaches it directly. The guard lives in that shared
     * method for exactly that reason.
     */
    @Test
    public void testSkipRewriteWhenTheVariantColumnNameCannotSurviveTheLinearPath() throws Exception {
        connectContext.getSessionVariable().setEnableVariantPathRewrite(true);

        // visitCall -> rewriteVariantFunction -> createColumnAccessExpression
        String plan = getVerboseExplain("select get_variant_int(`v.a`, '$.b') from " + DOTTED_VARIANT_TABLE);
        Assertions.assertFalse(plan.contains("ExtendedColumnAccessPath"), plan);

        // visitCastOperator -> createColumnAccessExpression, bypassing rewriteVariantFunction
        plan = getVerboseExplain("select cast(variant_query(`v.a`, '$.b') as bigint) from " + DOTTED_VARIANT_TABLE);
        Assertions.assertFalse(plan.contains("ExtendedColumnAccessPath"), plan);

        // A name that round trips still gets the rewrite through both entries.
        plan = getVerboseExplain("select get_variant_int(v, '$.a.b') from " + VARIANT_TABLE);
        Assertions.assertTrue(plan.contains("ExtendedColumnAccessPath"), plan);
        plan = getVerboseExplain("select cast(variant_query(v, '$.profile.rank') as bigint) from " + VARIANT_TABLE);
        Assertions.assertTrue(plan.contains("ExtendedColumnAccessPath"), plan);
    }

}
