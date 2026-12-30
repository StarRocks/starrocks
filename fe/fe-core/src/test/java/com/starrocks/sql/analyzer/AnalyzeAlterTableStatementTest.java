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

import com.google.common.collect.Lists;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.QueryState;
import com.starrocks.qe.StmtExecutor;
import com.starrocks.server.RunMode;
import com.starrocks.sql.ast.AddColumnClause;
import com.starrocks.sql.ast.AddColumnsClause;
import com.starrocks.sql.ast.AlterClause;
import com.starrocks.sql.ast.AlterTableStmt;
import com.starrocks.sql.ast.ColumnDef;
import com.starrocks.sql.ast.CompactionClause;
import com.starrocks.sql.ast.QualifiedName;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.TableRef;
import com.starrocks.sql.ast.TableRenameClause;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.ScalarType;
import com.starrocks.type.TypeFactory;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;

import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeFail;
import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeSuccess;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class AnalyzeAlterTableStatementTest {
    private static ConnectContext connectContext;
    private static AlterTableClauseAnalyzer clauseAnalyzerVisitor;

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        AnalyzeTestUtil.init();
        UtFrameUtils.addMockBackend(10002);
        UtFrameUtils.addMockBackend(10003);
        connectContext = AnalyzeTestUtil.getConnectContext();
        clauseAnalyzerVisitor = new AlterTableClauseAnalyzer(null);
    }

    @Test
    public void testTableRename() {
        AlterTableStmt alterTableStmt = (AlterTableStmt) analyzeSuccess("alter table t0 rename test1");
        Assertions.assertEquals(alterTableStmt.getAlterClauseList().size(), 1);
        Assertions.assertTrue(alterTableStmt.getAlterClauseList().get(0) instanceof TableRenameClause);
        analyzeFail("alter table test rename");
    }

    @Test
    public void testEmptyNewTableName() {
        assertThrows(SemanticException.class, () -> {
            TableRenameClause clause = new TableRenameClause("");
            clauseAnalyzerVisitor.analyze(connectContext, clause);
        });
    }

    @Test
    public void testNoClause() {
        assertThrows(SemanticException.class, () -> {
            List<AlterClause> ops = Lists.newArrayList();
            AlterTableStmt alterTableStmt = new AlterTableStmt(
                    new TableRef(QualifiedName.of(Lists.newArrayList("testDb", "testTbl")),
                            null, NodePosition.ZERO), ops);
            AlterTableStatementAnalyzer.analyze(alterTableStmt, AnalyzeTestUtil.getConnectContext());
        });
    }

    @Test
    public void testCompactionClause() {
        assertThrows(SemanticException.class, () -> {
            new MockUp<RunMode>() {
                @Mock
                public RunMode getCurrentRunMode() {
                    return RunMode.SHARED_DATA;
                }
            };

            List<AlterClause> ops = Lists.newArrayList();
            NodePosition pos = new NodePosition(1, 23, 1, 48);
            ops.add(new CompactionClause(true, pos));
            AlterTableStmt alterTableStmt = new AlterTableStmt(
                    new TableRef(QualifiedName.of(Lists.newArrayList("testDb", "testTbl")),
                            null, NodePosition.ZERO), ops);
            AlterTableStatementAnalyzer.analyze(alterTableStmt, AnalyzeTestUtil.getConnectContext());
        });
    }

    @Test
    public void testCreateIndex() throws Exception {
        String sql = "CREATE INDEX index1 ON `test`.`t0` (`v1`) USING BITMAP COMMENT 'balabala'";
        analyzeSuccess(sql);

        sql = "alter table t0 add index index1 (v2)";
        analyzeSuccess(sql);

        AnalyzeTestUtil.getStarRocksAssert().withTable("CREATE TABLE test.bitmapTable\n" +
                "(\n" +
                "    k1 date,\n" +
                "    k2 int,\n" +
                "    v1 int sum\n" +
                ") AGGREGATE KEY (k1, k2)\n" +
                "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                "PROPERTIES('replication_num' = '1');");
        // create bitmap index on v1
        sql = "CREATE INDEX index1 ON `test`.`bitmapTable` (`v1`) USING BITMAP COMMENT 'balabala'";
        StatementBase statement = SqlParser.parseSingleStatement(sql, connectContext.getSessionVariable().getSqlMode());
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, statement);
        stmtExecutor.execute();
        Assertions.assertEquals(connectContext.getState().getErrType(), QueryState.ErrType.INTERNAL_ERR);
        connectContext.getState().getErrorMessage()
                .contains(
                        "BITMAP index only used in columns of " +
                                "DUP_KEYS/PRIMARY_KEYS table or key columns of UNIQUE_KEYS/AGG_KEYS table");
    }

    @Test
    public void testAlterTableSetTableQueryTimeoutAnalyze() {
        // Cover AlterTableClauseAnalyzer's table_query_timeout branch (AlterTableClauseAnalyzer.java:465-472).
        analyzeSuccess("alter table test.t0 set (\"table_query_timeout\" = \"120\")");
        // -1 is accepted and means reset to default behavior.
        analyzeSuccess("alter table test.t0 set (\"table_query_timeout\" = \"-1\")");

        // Invalid value should be rejected by analyzer (it catches AnalysisException and reports SemanticException).
        analyzeFail("alter table test.t0 set (\"table_query_timeout\" = \"0\")");
        analyzeFail("alter table test.t0 set (\"table_query_timeout\" = \"abc\")");
    }

    @Test
    public void testDropIndex() {
        String sql = "DROP INDEX index1 ON test.t0";
        analyzeSuccess(sql);

        sql = "alter table t0 drop index index1";
        analyzeSuccess(sql);
    }

    @Test
    public void testModifyTableProperties() {
        analyzeSuccess("ALTER TABLE test.t0 SET (\"default.replication_num\" = \"2\");");
        analyzeSuccess("ALTER TABLE test.t0 SET (\"datacache.partition_duration\" = \"10 days\");");
        analyzeFail("ALTER TABLE test.t0 SET (\"datacache.partition_duration\" = \"abcd\");", "Cannot parse text to Duration");
        analyzeSuccess("ALTER TABLE test.t0 SET (\"datacache.enable\" = \"true\");");
        analyzeSuccess("ALTER TABLE test.t0 SET (\"datacache.enable\" = \"false\");");
        analyzeFail("ALTER TABLE test.t0 SET (\"datacache.enable\" = \"abcd\");", "must be bool type(false/true)");
        analyzeFail("ALTER TABLE test.t0 SET (\"default.replication_num\" = \"2\", \"dynamic_partition.enable\" = \"true\");",
                "Can only set one table property at a time");
        analyzeFail("ALTER TABLE test.t0 SET (\"abc\" = \"2\");",
                "Unknown properties: {abc=2}");
        analyzeFail("ALTER TABLE test.t0 SET (\"send_clear_alter_tasks\" = \"FALSE\");",
                "Property send_clear_alter_tasks should be set to true");
        analyzeFail("ALTER TABLE test.t0 SET (\"tablet_type\" = \"V1\");",
                "Alter tablet type not supported");
    }

    @Test
    public void testRenameMaterializedViewPartition() throws Exception {
        AnalyzeTestUtil.getStarRocksAssert().withTable("CREATE TABLE test.table_to_create_mv\n" +
                "(\n" +
                "    k1 date,\n" +
                "    k2 int,\n" +
                "    v1 int sum\n" +
                ")\n" +
                "PARTITION BY RANGE(k1)\n" +
                "(\n" +
                "    PARTITION p1 values less than('2020-02-01'),\n" +
                "    PARTITION p2 values less than('2020-03-01')\n" +
                ")\n" +
                "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                "PROPERTIES('replication_num' = '1');");
        AnalyzeTestUtil.getStarRocksAssert().withMaterializedView("CREATE MATERIALIZED VIEW mv1_partition_by_column \n" +
                "PARTITION BY k1 \n" +
                "distributed by hash(k2) \n" +
                "refresh async START('2122-12-31') EVERY(INTERVAL 1 HOUR) \n" +
                "PROPERTIES('replication_num' = '1') \n" +
                "as select k1, k2 from table_to_create_mv;");
        String renamePartition = "alter table mv1_partition_by_column rename partition p00000101_20200201 pbase;";
        StatementBase statement = SqlParser.parseSingleStatement(renamePartition,
                connectContext.getSessionVariable().getSqlMode());
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, statement);
        stmtExecutor.execute();
        Assertions.assertEquals(connectContext.getState().getErrType(), QueryState.ErrType.ANALYSIS_ERR);
        connectContext.getState().getErrorMessage()
                .contains("cannot be alter by 'ALTER TABLE', because 'mv1_partition_by_column' is a materialized view");

    }

    @Test
    public void testRollup() {
        analyzeSuccess("alter table t0 drop rollup test1");
        analyzeSuccess("alter table t0 drop rollup test1, test2");
    }

    @Test
    public void testAlterTableComment() {
        analyzeSuccess("alter table t0 comment = \"new comment\"");
    }

    @Test
    public void testAlterWithTimeType() {
        analyzeFail("alter table t0 add column testcol TIME");
        analyzeFail("alter table t0 modify column v0 TIME");
    }

    @Test
    public void testAlterAddVarbinaryWithoutLengthMaterializesDefaultLength() {
        AlterTableStmt alterTableStmt = (AlterTableStmt) analyzeSuccess("alter table t0 add column testcol varbinary");
        Assertions.assertEquals(1, alterTableStmt.getAlterClauseList().size());
        Assertions.assertTrue(alterTableStmt.getAlterClauseList().get(0) instanceof AddColumnClause);

        AddColumnClause clause = (AddColumnClause) alterTableStmt.getAlterClauseList().get(0);
        ScalarType type = (ScalarType) clause.getColumnDef().getType();
        Assertions.assertEquals(PrimitiveType.VARBINARY, type.getPrimitiveType());
        Assertions.assertEquals(TypeFactory.getOlapMaxVarcharLength(), type.getLength());
    }

    @Test
    public void testAddColumnIfNotExistsAnalyzesAllDefinitions() {
        // Existence is checked under the execution lock. Even existing columns must be analyzed here.
        for (String columnName : List.of("v1", "new_column")) {
            AlterTableStmt single = (AlterTableStmt) analyzeSuccess(
                    "alter table t0 add column if not exists " + columnName + " varbinary");
            AddColumnClause singleClause = (AddColumnClause) single.getAlterClauseList().get(0);
            Assertions.assertTrue(singleClause.isIfNotExists());
            Assertions.assertEquals(TypeFactory.getOlapMaxVarcharLength(),
                    ((ScalarType) singleClause.getColumnDef().getType()).getLength());

            AlterTableStmt multiple = (AlterTableStmt) analyzeSuccess(
                    "alter table t0 add column if not exists (" + columnName + " varbinary, another_column int)");
            AddColumnsClause multipleClause = (AddColumnsClause) multiple.getAlterClauseList().get(0);
            Assertions.assertTrue(multipleClause.isIfNotExists());
            Assertions.assertEquals(2, multipleClause.getColumnDefs().size());
            Assertions.assertEquals(TypeFactory.getOlapMaxVarcharLength(),
                    ((ScalarType) multipleClause.getColumnDefs().get(0).getType()).getLength());
        }

        AlterTableStmt statement = (AlterTableStmt) analyzeSuccess(
                "alter table t0 add column if not exists v1 int default '7' after v2, " +
                        "add column if not exists new_column int default '9'");
        Assertions.assertEquals(2, statement.getAlterClauseList().size());
        AddColumnClause clause = (AddColumnClause) statement.getAlterClauseList().get(0);
        Assertions.assertEquals("v2", clause.getColPos().getLastCol());
        Assertions.assertEquals("7", clause.getColumnDef().getDefaultValue());
    }

    @Test
    public void testAddColumnIfNotExistsPreservesDefinitionErrors() {
        for (String columnName : List.of("v1", "new_column")) {
            for (boolean multiple : List.of(false, true)) {
                String prefix = "alter table t0 add column if not exists " + (multiple ? "(" : "");
                String suffix = multiple ? ", another_column int)" : "";
                analyzeFail(prefix + columnName + " int not null" + suffix, "have a default value");
                analyzeFail(prefix + columnName + " int default 'not-a-number'" + suffix, "Invalid default value");
                analyzeFail(prefix + columnName + " bigint as (sum(v2))" +
                                (multiple ? ")" : ""),
                        "Generated Column don't support aggregation function");
            }
            analyzeFail("alter table t0 add column if not exists " + columnName + " TIME",
                    "Unsupported data type: TIME");
        }
        // A no-op clause must not hide an invalid sibling clause.
        analyzeFail("alter table t0 add column if not exists v1 int, add column new_column int not null",
                "have a default value");
    }

    @Test
    public void testAddColumnIfNotExistsPreservesTableLookupErrors() {
        analyzeFail("alter table missing_add_column_db.t0 add column if not exists v1 int",
                "Database default_catalog.missing_add_column_db is not found");
        analyzeFail("alter table test.missing_add_column_table add column if not exists (v1 int)",
                "Table missing_add_column_table is not found");
    }

    @Test
    public void testAddBitmapColumnWithoutDefault() throws Exception {
        AnalyzeTestUtil.getStarRocksAssert().withTable("CREATE TABLE test.pk_bitmap_base (\n" +
                "  k1 INT NOT NULL,\n" +
                "  k2 DATETIME NOT NULL,\n" +
                "  v1 BIGINT\n" +
                ") ENGINE=OLAP\n" +
                "PRIMARY KEY(k1)\n" +
                "DISTRIBUTED BY HASH(k1) BUCKETS 3\n" +
                "PROPERTIES (\n" +
                "  \"replication_num\" = \"1\"\n" +
                ");");

        try {
            AlterTableStmt alter = (AlterTableStmt) AnalyzeTestUtil.analyzeSuccess(
                    "ALTER TABLE test.pk_bitmap_base ADD COLUMN (v_bitmap BITMAP NOT NULL, v_bitmap_nullable BITMAP)");
            Assertions.assertEquals(1, alter.getAlterClauseList().size());
            AlterClause clause = alter.getAlterClauseList().get(0);
            Assertions.assertTrue(clause instanceof AddColumnsClause);
            AddColumnsClause addColumnsClause = (AddColumnsClause) clause;
            Assertions.assertEquals(2, addColumnsClause.getColumnDefs().size());

            ColumnDef nonNullColumn = addColumnsClause.getColumnDefs().get(0);
            Assertions.assertFalse(nonNullColumn.isAllowNull());
            Assertions.assertNotNull(nonNullColumn.getDefaultValueDef());
            Assertions.assertNotNull(addColumnsClause.getColumnDefs().get(1).getDefaultValueDef());
        } finally {
            AnalyzeTestUtil.getStarRocksAssert().dropTable("test.pk_bitmap_base");
        }
    }

    @Test
    public void testColumnWithRowUpdate() {
        String sql = "alter table tmcwr add column testcol int";
        analyzeSuccess(sql);
        sql = "alter table tmcwr drop column name";
        analyzeSuccess(sql);
    }

}
