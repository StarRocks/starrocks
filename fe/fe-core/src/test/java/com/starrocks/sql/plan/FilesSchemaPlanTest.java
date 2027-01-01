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
import com.starrocks.catalog.TableFunctionTable;
import com.starrocks.sql.ast.CreateTableAsSelectStmt;
import com.starrocks.sql.ast.FileTableFunctionRelation;
import com.starrocks.sql.ast.InsertStmt;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.operator.physical.PhysicalScanOperator;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.sql.optimizer.transformer.LogicalPlan;
import com.starrocks.type.PrimitiveType;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

public class FilesSchemaPlanTest extends PlanTestBase {

    @BeforeAll
    public static void beforeAll() throws Exception {
        PlanTestBase.beforeClass();
        starRocksAssert.withTable(
                "CREATE TABLE t_sink (x BIGINT, y VARCHAR(64)) " +
                "DISTRIBUTED BY HASH(x) BUCKETS 1 PROPERTIES('replication_num'='1')");
    }

    private static TableFunctionTable parseAndExtractFilesTable(String sql) throws Exception {
        StatementBase stmt = UtFrameUtils.parseStmtWithNewParser(sql, starRocksAssert.getCtx());
        FileTableFunctionRelation rel = findFileRelation(stmt);
        assertNotNull(rel, "FileTableFunctionRelation not found in parsed statement");
        return (TableFunctionTable) rel.getTable();
    }

    // Walk the statement to find the first FileTableFunctionRelation.
    private static FileTableFunctionRelation findFileRelation(StatementBase stmt) {
        QueryStatement qs;
        if (stmt instanceof InsertStmt) {
            qs = ((InsertStmt) stmt).getQueryStatement();
        } else if (stmt instanceof CreateTableAsSelectStmt) {
            qs = ((CreateTableAsSelectStmt) stmt).getInsertStmt().getQueryStatement();
        } else if (stmt instanceof QueryStatement) {
            qs = (QueryStatement) stmt;
        } else {
            return null;
        }
        if (qs.getQueryRelation() instanceof SelectRelation) {
            SelectRelation sr = (SelectRelation) qs.getQueryRelation();
            if (sr.getRelation() instanceof FileTableFunctionRelation) {
                return (FileTableFunctionRelation) sr.getRelation();
            }
        }
        return null;
    }

    @Test
    public void testSelectFromFilesWithExplicitSchema() throws Exception {
        String sql = "SELECT * FROM FILES(" +
                "  'path' = 'fake://bucket/dir/'," +
                "  'format' = 'parquet'," +
                "  'schema' = 'x BIGINT, y VARCHAR(64)')";
        TableFunctionTable t = parseAndExtractFilesTable(sql);
        assertEquals(2, t.getFullSchema().size());
        Column x = t.getColumn("x");
        Column y = t.getColumn("y");
        assertNotNull(x);
        assertNotNull(y);
        assertEquals(PrimitiveType.BIGINT, x.getType().getPrimitiveType());
        assertEquals(PrimitiveType.VARCHAR, y.getType().getPrimitiveType());
    }

    @Test
    public void testInsertFromFilesWithExplicitSchema() throws Exception {
        String sql = "INSERT INTO t_sink SELECT x, y FROM FILES(" +
                "  'path' = 'fake://bucket/dir/'," +
                "  'format' = 'parquet'," +
                "  'schema' = 'x BIGINT, y VARCHAR(64)')";
        TableFunctionTable t = parseAndExtractFilesTable(sql);
        assertEquals(2, t.getFullSchema().size());
        assertNotNull(t.getColumn("x"));
        assertEquals(PrimitiveType.BIGINT, t.getColumn("x").getType().getPrimitiveType());
        assertNotNull(t.getColumn("y"));
        assertEquals(PrimitiveType.VARCHAR, t.getColumn("y").getType().getPrimitiveType());
    }

    /**
     * Verifies that FILES() row count is estimated from file sizes rather than hardcoded to 1.
     *
     * fake:// produces two files: 1024 + 2048 = 3072 bytes total.
     * With explicit 'schema' property present, RowCountEstimator falls back to
     * connector_row_size_estimate_bytes (default 256), giving 3072 / 256 = 12 rows.
     *
     * Uses the optimizer layer directly (no fragment build) to avoid Hadoop FS init for fake://.
     */
    @Test
    public void testFilesRowCountEstimation() throws Exception {
        String sql = "SELECT * FROM FILES(" +
                "  'path' = 'fake://bucket/dir/'," +
                "  'format' = 'parquet'," +
                "  'schema' = 'x BIGINT, y VARCHAR(64)')";
        Statistics stats = optimizerStatsForQuery(sql);
        // fake:// files: 1024 + 2048 = 3072 bytes; connector_row_size_estimate_bytes=256 → 12 rows
        assertEquals(12L, (long) stats.getOutputRowCount(),
                "Row count should be file-size-based, not hardcoded to 1");
    }

    /** Runs the query through the CBO optimizer and returns the root node's statistics. */
    private static Statistics optimizerStatsForQuery(String sql) throws Exception {
        return optimizeQuery(sql).getStatistics();
    }

    private static OptExpression optimizeQuery(String sql) throws Exception {
        StatementBase stmt = UtFrameUtils.parseStmtWithNewParser(sql, connectContext);
        ColumnRefFactory columnRefFactory = new ColumnRefFactory();
        LogicalPlan logicalPlan =
                UtFrameUtils.getQueryLogicalPlan(connectContext, columnRefFactory, (QueryStatement) stmt);
        return UtFrameUtils.getQueryOptExpression(connectContext, columnRefFactory, logicalPlan);
    }

    // The path columns are filled per row of the file columns, so the scan has to keep one file column.
    @Test
    public void testFilesScanKeepsFileColumnForPathColumns() throws Exception {
        String files = " FROM FILES(" +
                "  'path' = 'fake://bucket/dir/'," +
                "  'format' = 'parquet'," +
                "  'columns_from_path' = 'dt,region'," +
                "  'schema' = 'x BIGINT, y VARCHAR(64), z TINYINT')";
        assertEquals(Set.of("dt", "z"), scanColumnsForQuery("SELECT dt" + files));
        assertEquals(Set.of("dt", "region", "z"),
                scanColumnsForQuery("SELECT dt, region, count(*)" + files + " GROUP BY dt, region"));
        assertEquals(Set.of("dt", "z"), scanColumnsForQuery("SELECT count(*)" + files + " WHERE dt = 'a'"));
        assertEquals(Set.of("z"), scanColumnsForQuery("SELECT count(*)" + files));
        // A file column is read anyway, nothing to add.
        assertEquals(Set.of("dt", "x"), scanColumnsForQuery("SELECT dt, x" + files));
    }

    private static Set<String> scanColumnsForQuery(String sql) throws Exception {
        OptExpression expr = optimizeQuery(sql);
        while (!expr.getInputs().isEmpty()) {
            expr = expr.inputAt(0);
        }
        PhysicalScanOperator scan = (PhysicalScanOperator) expr.getOp();
        return scan.getColRefToColumnMetaMap().values().stream().map(Column::getName).collect(Collectors.toSet());
    }

    @Test
    public void testCtasFromFilesWithExplicitSchema() throws Exception {
        String sql = "CREATE TABLE ctas_target " +
                "PROPERTIES('replication_num'='1') " +
                "AS SELECT * FROM FILES(" +
                "  'path' = 'fake://bucket/dir/'," +
                "  'format' = 'parquet'," +
                "  'schema' = 'a BIGINT, b VARCHAR(32)')";
        TableFunctionTable t = parseAndExtractFilesTable(sql);
        assertEquals(2, t.getFullSchema().size());
        assertEquals("a", t.getFullSchema().get(0).getName());
        assertEquals("b", t.getFullSchema().get(1).getName());
        assertEquals(PrimitiveType.BIGINT, t.getColumn("a").getType().getPrimitiveType());
        assertEquals(PrimitiveType.VARCHAR, t.getColumn("b").getType().getPrimitiveType());
    }
}
