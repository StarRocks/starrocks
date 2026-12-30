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

import com.starrocks.alter.SchemaChangeHandler;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.DefaultExpr;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.OlapTable;
import com.starrocks.common.Config;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.iceberg.IcebergMetadata;
import com.starrocks.connector.iceberg.IcebergRowDeltaSalt;
import com.starrocks.connector.iceberg.MockIcebergMetadata;
import com.starrocks.planner.DescriptorTable;
import com.starrocks.planner.IcebergRowDeltaSink;
import com.starrocks.planner.IcebergScanNode;
import com.starrocks.planner.OlapTableSink;
import com.starrocks.planner.PlanFragment;
import com.starrocks.planner.PlanNode;
import com.starrocks.planner.ProjectNode;
import com.starrocks.planner.SlotDescriptor;
import com.starrocks.planner.TupleDescriptor;
import com.starrocks.qe.QueryState;
import com.starrocks.qe.StmtExecutor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.IcebergPlannerUtils;
import com.starrocks.sql.StatementPlanner;
import com.starrocks.sql.UpdatePlanner;
import com.starrocks.sql.analyzer.Analyzer;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.UpdateStmt;
<<<<<<< HEAD
=======
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.NullLiteral;
import com.starrocks.sql.ast.expression.SlotRef;
>>>>>>> f6c998e35f7 ([Enhancement][RB-3341] Spread an Iceberg V2 UPDATE or MERGE INTO of few partitions over more sink drivers (#75929))
import com.starrocks.sql.common.StarRocksPlannerException;
import com.starrocks.sql.optimizer.dump.QueryDumpInfo;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.system.BackendResourceStat;
import com.starrocks.thrift.TDataSink;
import com.starrocks.thrift.TDataSinkType;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.thrift.TIcebergTableSink;
import com.starrocks.thrift.TIcebergWriteMode;
import com.starrocks.thrift.TPartialUpdateMode;
import com.starrocks.thrift.TPartitionType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.ScalarType;
import com.starrocks.type.TypeFactory;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.DoubleSupplier;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

<<<<<<< HEAD
=======
import static com.starrocks.sql.plan.DeletePlanTest.createFragmentInstance;
import static com.starrocks.sql.plan.MergeIntoPlanTest.findNodes;
import static com.starrocks.sql.plan.MergeIntoPlanTest.mockScannedFiles;
import static com.starrocks.sql.plan.MergeIntoPlanTest.mockSnapshotSpecs;
import static com.starrocks.sql.plan.MergeIntoPlanTest.sinkColumnNames;
import static com.starrocks.sql.plan.MergeIntoPlanTest.sinkShuffleColumnNames;
import static com.starrocks.sql.plan.MergeIntoPlanTest.sinkShuffleExprs;
import static com.starrocks.sql.plan.MergeIntoPlanTest.withoutSlotIds;
>>>>>>> f6c998e35f7 ([Enhancement][RB-3341] Spread an Iceberg V2 UPDATE or MERGE INTO of few partitions over more sink drivers (#75929))
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class UpdatePlanTest extends PlanTestBase {
    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        ConnectorPlanTestBase.mockCatalog(connectContext, MockIcebergMetadata.MOCKED_ICEBERG_CATALOG_NAME);
        starRocksAssert.withTable("CREATE TABLE update_shadow_generated_column (\n" +
                "  pk bigint NOT NULL,\n" +
                "  v int NOT NULL,\n" +
                "  g bigint NULL AS (v + 1)\n" +
                ") ENGINE=OLAP\n" +
                "PRIMARY KEY (pk)\n" +
                "DISTRIBUTED BY HASH (pk) BUCKETS 1\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");
        starRocksAssert.withTable("CREATE TABLE update_where_generated (\n" +
                "  pk bigint NOT NULL,\n" +
                "  a int NOT NULL,\n" +
                "  b int NOT NULL,\n" +
                "  g bigint NULL AS (b + 1)\n" +
                ") ENGINE=OLAP\n" +
                "PRIMARY KEY (pk)\n" +
                "DISTRIBUTED BY HASH (pk) BUCKETS 1\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");
        starRocksAssert.withTable("CREATE TABLE update_where_sort_key (\n" +
                "  pk bigint NOT NULL,\n" +
                "  s int NOT NULL,\n" +
                "  v int NOT NULL,\n" +
                "  w int NOT NULL\n" +
                ") ENGINE=OLAP\n" +
                "PRIMARY KEY (pk)\n" +
                "DISTRIBUTED BY HASH (pk) BUCKETS 1\n" +
                "ORDER BY (s)\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");
        starRocksAssert.withTable("CREATE TABLE update_where_generated_inputs (\n" +
                "  pk bigint NOT NULL,\n" +
                "  a int NOT NULL,\n" +
                "  b int NOT NULL,\n" +
                "  c int NOT NULL,\n" +
                "  d int NOT NULL,\n" +
                "  g0 bigint NULL AS (pk * 2),\n" +
                "  g1 bigint NULL AS (a + b),\n" +
                "  g2 bigint NULL AS (b + c)\n" +
                ") ENGINE=OLAP\n" +
                "PRIMARY KEY (pk)\n" +
                "DISTRIBUTED BY HASH (pk) BUCKETS 1\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");
        starRocksAssert.withTable("CREATE TABLE update_where_auto_increment (\n" +
                "  pk bigint NOT NULL,\n" +
                "  v int NOT NULL,\n" +
                "  id bigint NOT NULL AUTO_INCREMENT,\n" +
                "  w int NOT NULL\n" +
                ") ENGINE=OLAP\n" +
                "PRIMARY KEY (pk)\n" +
                "DISTRIBUTED BY HASH (pk) BUCKETS 1\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");
        // A column_with_row primary key table can only be created with the experimental row store enabled.
        boolean oldEnableRowStore = Config.enable_experimental_rowstore;
        Config.enable_experimental_rowstore = true;
        try {
            starRocksAssert.withTable("CREATE TABLE update_where_row_store (\n" +
                    "  pk bigint NOT NULL,\n" +
                    "  v1 int NOT NULL,\n" +
                    "  v2 int NOT NULL\n" +
                    ") ENGINE=OLAP\n" +
                    "PRIMARY KEY (pk)\n" +
                    "DISTRIBUTED BY HASH (pk) BUCKETS 1\n" +
                    "PROPERTIES (\"replication_num\" = \"1\", \"storage_type\" = \"column_with_row\");");
        } finally {
            Config.enable_experimental_rowstore = oldEnableRowStore;
        }
    }

    // StarRocksTest#12779: an auto-mode UPDATE with a WHERE clause wrote whole rows, taking every column it did not
    // set from its read snapshot, so its publish reverted what other transactions had committed to those columns
    // since. It now writes the keys and the set columns as a row mode partial update, whose publish takes the other
    // columns from the rows as they are then.
    @Test
    public void testAutoModeWhereUpdateWritesOnlyTheSetColumns() throws Exception {
        String oldMode = connectContext.getSessionVariable().getPartialUpdateMode();
        connectContext.getSessionVariable().setPartialUpdateMode("auto");
        try {
            assertUpdateSink("update tprimary set v1 = 'aaa' where pk = 1",
                    TPartialUpdateMode.ROW_MODE, List.of("pk", "v1"));
            assertUpdateSink("update tprimary set v2 = v2 + 1 where v1 = 'aaa'",
                    TPartialUpdateMode.ROW_MODE, List.of("pk", "v2"));
            assertUpdateSink("update tprimary set v2 = tprimary1.v4 from tprimary1 where tprimary.pk = tprimary1.pk1",
                    TPartialUpdateMode.ROW_MODE, List.of("pk", "v2"));
            // A generated column that reads only set columns is recomputed and written with them.
            assertUpdateSink("update update_where_generated set b = 2 where pk = 1",
                    TPartialUpdateMode.ROW_MODE, List.of("pk", "b", "g"));
            // A generated column that reads an unwritten non-key column is filled from the row, like that column.
            // g0 reads only the key, so it is recomputed and written: publish would leave it NULL for a key that no
            // longer exists.
            assertUpdateSink("update update_where_generated set a = 2 where pk = 1",
                    TPartialUpdateMode.ROW_MODE, List.of("pk", "a"));
            assertUpdateSink("update update_where_generated_inputs set d = 2 where pk = 1",
                    TPartialUpdateMode.ROW_MODE, List.of("pk", "d", "g0"));
            // The statement sets every sort key column, which a row mode partial update must carry.
            assertUpdateSink("update update_where_sort_key set s = 2 where pk = 1",
                    TPartialUpdateMode.ROW_MODE, List.of("pk", "s"));
        } finally {
            connectContext.getSessionVariable().setPartialUpdateMode(oldMode);
        }
    }

    // The unset columns that a row mode partial update must write with the set ones, which take the values the
    // statement read: the sort key columns, the generated columns that read a written column with every column they
    // read, and the auto-increment columns. The columns left are filled from the rows at publish.
    @Test
    public void testAutoModeWhereUpdateWritesTheColumnsThatGoWithTheSetOnes() throws Exception {
        String oldMode = connectContext.getSessionVariable().getPartialUpdateMode();
        connectContext.getSessionVariable().setPartialUpdateMode("auto");
        try {
            // A row mode partial update orders its rows by the sort key column s.
            assertUpdateSink("update update_where_sort_key set v = 2 where pk = 1",
                    TPartialUpdateMode.ROW_MODE, List.of("pk", "s", "v"));
            // g1 reads the set column a and b; b brings in g2, which reads c too. Only d is filled at publish.
            assertUpdateSink("update update_where_generated_inputs set a = 2 where pk = 1",
                    TPartialUpdateMode.ROW_MODE, List.of("pk", "a", "b", "c", "g0", "g1", "g2"));
            assertUpdateSink("update update_where_generated_inputs set c = 2 where pk = 1",
                    TPartialUpdateMode.ROW_MODE, List.of("pk", "a", "b", "c", "g0", "g1", "g2"));
            // For a key that no longer exists, publish would write 0 into an unset auto-increment column.
            assertUpdateSink("update update_where_auto_increment set v = 2 where pk = 1",
                    TPartialUpdateMode.ROW_MODE, List.of("pk", "v", "id"));
        } finally {
            connectContext.getSessionVariable().setPartialUpdateMode(oldMode);
        }
    }

    @Test
    public void testAutoModeWhereUpdateKeepsWholeRowsWhereAPartialUpdateDoesNotFit() throws Exception {
        String oldMode = connectContext.getSessionVariable().getPartialUpdateMode();
        connectContext.getSessionVariable().setPartialUpdateMode("auto");
        try {
            // Every value column is set: publish would have nothing to fill.
            assertUpdateSink("update tprimary set v1 = 'aaa', v2 = 1 where pk = 1",
                    TPartialUpdateMode.UNKNOWN_MODE, List.of("pk", "v1", "v2"));
            // Every value column is set or must go with the set ones, here the auto-increment column v2.
            assertUpdateSink("update tprimary_auto_increment set v1 = 1 where pk = 1",
                    TPartialUpdateMode.UNKNOWN_MODE, List.of("pk", "v1", "v2"));
            // A shared-nothing row mode partial update rebuilds the row column of a column_with_row table from
            // positions that a dropped column shifts.
            assertUpdateSink("update update_where_row_store set v1 = 2 where pk = 1",
                    TPartialUpdateMode.UNKNOWN_MODE, List.of("pk", "v1", "v2"));

            connectContext.getSessionVariable().setPartialUpdateMode("row");
            assertUpdateSink("update tprimary set v1 = 'aaa' where pk = 1",
                    TPartialUpdateMode.UNKNOWN_MODE, List.of("pk", "v1", "v2"));

            connectContext.getSessionVariable().setPartialUpdateMode("column");
            assertUpdateSink("update tprimary set v1 = 'aaa' where pk = 1",
                    TPartialUpdateMode.COLUMN_UPDATE_MODE, List.of("pk", "v1"));
        } finally {
            connectContext.getSessionVariable().setPartialUpdateMode(oldMode);
        }
    }

    // For a key that no longer exists, publish writes the row with the type's default value in a column whose default
    // is a variable expression, such as uuid(): an UPDATE that does not set such a column writes it with the value it
    // read. FE passes the value of a CURRENT_TIMESTAMP default along, so that column is filled at publish.
    @Test
    public void testAutoModeWhereUpdateWithDefaultExpressions() throws Exception {
        starRocksAssert.withTable("CREATE TABLE IF NOT EXISTS update_where_default_expr (\n" +
                "  pk bigint NOT NULL,\n" +
                "  v int NOT NULL,\n" +
                "  u varchar(36) NOT NULL DEFAULT (uuid()),\n" +
                "  ts datetime NOT NULL DEFAULT CURRENT_TIMESTAMP\n" +
                ") ENGINE=OLAP\n" +
                "PRIMARY KEY (pk)\n" +
                "DISTRIBUTED BY HASH (pk) BUCKETS 1\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");
        String oldMode = connectContext.getSessionVariable().getPartialUpdateMode();
        connectContext.getSessionVariable().setPartialUpdateMode("auto");
        try {
            assertUpdateSink("update update_where_default_expr set v = 2 where pk = 1",
                    TPartialUpdateMode.ROW_MODE, List.of("pk", "v", "u"));
            assertUpdateSink("update update_where_default_expr set v = 2, u = 'x' where pk = 1",
                    TPartialUpdateMode.ROW_MODE, List.of("pk", "v", "u"));
        } finally {
            connectContext.getSessionVariable().setPartialUpdateMode(oldMode);
        }
    }

    // A time function default with a precision is a variable default however it is written. On the FE that ran the DDL,
    // DEFAULT now(6) and DEFAULT (current_timestamp(6)) are constant defaults until it reads the metadata back, as a
    // restart does: the UPDATE goes by their text, so it writes the same columns before and after.
    @Test
    public void testAutoModeWhereUpdateWithTimeDefaultsWrittenAsExpressions() throws Exception {
        starRocksAssert.withTable("CREATE TABLE IF NOT EXISTS update_where_time_default (\n" +
                "  pk bigint NOT NULL,\n" +
                "  v int NOT NULL,\n" +
                "  t1 datetime NOT NULL DEFAULT now(6),\n" +
                "  t2 datetime NOT NULL DEFAULT (current_timestamp(6)),\n" +
                "  t3 datetime NOT NULL DEFAULT CURRENT_TIMESTAMP(6),\n" +
                "  t4 datetime NOT NULL DEFAULT now()\n" +
                ") ENGINE=OLAP\n" +
                "PRIMARY KEY (pk)\n" +
                "DISTRIBUTED BY HASH (pk) BUCKETS 1\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getDb(connectContext.getDatabase()).getTable("update_where_time_default");
        String sql = "update update_where_time_default set v = 2 where pk = 1";
        List<String> written = List.of("pk", "v", "t1", "t2", "t3");
        String oldMode = connectContext.getSessionVariable().getPartialUpdateMode();
        connectContext.getSessionVariable().setPartialUpdateMode("auto");
        try {
            assertUpdateSink(sql, TPartialUpdateMode.ROW_MODE, written);
            // The defaults as gsonPostProcess reads them back.
            for (String name : List.of("t1", "t2")) {
                Column column = table.getColumn(name);
                Deencapsulation.setField(column, "defaultExpr", new DefaultExpr(column.getDefaultExpr().getExpr(), true));
                assertEquals(Column.DefaultValueType.VARY, column.getDefaultValueType(), name);
            }
            assertUpdateSink(sql, TPartialUpdateMode.ROW_MODE, written);
        } finally {
            connectContext.getSessionVariable().setPartialUpdateMode(oldMode);
        }
    }

    // During a schema change the sink also writes the shadow index, whose renamed columns and sort key a partial update
    // of the base columns does not cover.
    @Test
    public void testAutoModeWhereUpdateKeepsWholeRowsDuringSchemaChange() throws Exception {
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getDb(connectContext.getDatabase()).getTable("update_where_generated");
        OlapTable.OlapTableState originalState = table.getState();
        String oldMode = connectContext.getSessionVariable().getPartialUpdateMode();
        connectContext.getSessionVariable().setPartialUpdateMode("auto");
        table.setState(OlapTable.OlapTableState.SCHEMA_CHANGE);
        try {
            assertUpdateSink("update update_where_generated set b = 2 where pk = 1",
                    TPartialUpdateMode.UNKNOWN_MODE, List.of("pk", "a", "b", "g"));
        } finally {
            table.setState(originalState);
            connectContext.getSessionVariable().setPartialUpdateMode(oldMode);
        }
    }

    // A plan retry analyzes the same statement again (StatementPlanner#reAnalyzeStmt) against the metadata as it is
    // then: the partial update chosen by the first analysis must not stay when the second one does not choose it.
    @Test
    public void testReanalysisDecidesThePartialUpdateAgain() throws Exception {
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getDb(connectContext.getDatabase()).getTable("tprimary");
        OlapTable.OlapTableState originalState = table.getState();
        String oldMode = connectContext.getSessionVariable().getPartialUpdateMode();
        connectContext.getSessionVariable().setPartialUpdateMode("auto");
        try {
            String sql = "update tprimary set v1 = 'aaa' where pk = 1";
            connectContext.setQueryId(UUIDUtil.genUUID());
            connectContext.setExecutionId(UUIDUtil.toTUniqueId(connectContext.getQueryId()));
            connectContext.setDumpInfo(new QueryDumpInfo(connectContext));
            connectContext.getDumpInfo().setOriginStmt(sql);
            UpdateStmt updateStmt = (UpdateStmt) com.starrocks.sql.parser.SqlParser
                    .parse(sql, connectContext.getSessionVariable().getSqlMode()).get(0);
            Analyzer.analyze(updateStmt, connectContext);
            assertTrue(updateStmt.usePartialUpdate(), sql);

            table.setState(OlapTable.OlapTableState.SCHEMA_CHANGE);
            Analyzer.analyze(updateStmt, connectContext);
            assertFalse(updateStmt.usePartialUpdate(), sql);
            OlapTableSink sink = (OlapTableSink) new UpdatePlanner().plan(updateStmt, connectContext)
                    .getFragments().get(0).getSink();
            assertEquals(TPartialUpdateMode.UNKNOWN_MODE, sink.getPartialUpdateMode(), sql);
            assertEquals(3, sink.getTupleDescriptor().getSlots().size(), sql);
        } finally {
            table.setState(originalState);
            connectContext.getSessionVariable().setPartialUpdateMode(oldMode);
        }
    }

    // StatementPlanner can plan off a copy of the table that it took after releasing the lock and taking it again: a
    // schema change started in between leaves the copy in SCHEMA_CHANGE while the analysis chose a partial update for
    // a NORMAL table. The statement fails, to be analyzed again, rather than leave the shadow index out of the sink.
    @Test
    public void testPlanningRejectsAPartialUpdateOfATableThatLeftNormal() throws Exception {
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getDb(connectContext.getDatabase()).getTable("tprimary");
        OlapTable.OlapTableState originalState = table.getState();
        String oldMode = connectContext.getSessionVariable().getPartialUpdateMode();
        connectContext.getSessionVariable().setPartialUpdateMode("auto");
        try {
            String sql = "update tprimary set v1 = 'aaa' where pk = 1";
            connectContext.setQueryId(UUIDUtil.genUUID());
            connectContext.setExecutionId(UUIDUtil.toTUniqueId(connectContext.getQueryId()));
            connectContext.setDumpInfo(new QueryDumpInfo(connectContext));
            connectContext.getDumpInfo().setOriginStmt(sql);
            UpdateStmt updateStmt = (UpdateStmt) com.starrocks.sql.parser.SqlParser
                    .parse(sql, connectContext.getSessionVariable().getSqlMode()).get(0);
            Analyzer.analyze(updateStmt, connectContext);
            assertTrue(updateStmt.usePartialUpdate(), sql);

            table.setState(OlapTable.OlapTableState.SCHEMA_CHANGE);
            StarRocksPlannerException e = assertThrows(StarRocksPlannerException.class,
                    () -> new UpdatePlanner().plan(updateStmt, connectContext));
            assertTrue(e.getMessage().contains("please retry"), e.getMessage());
        } finally {
            table.setState(originalState);
            connectContext.getSessionVariable().setPartialUpdateMode(oldMode);
        }
    }

    private static void assertUpdateSink(String sql, TPartialUpdateMode expectedMode, List<String> expectedColumns)
            throws Exception {
        OlapTableSink sink = (OlapTableSink) getUpdateExecPlanObject(sql).getFragments().get(0).getSink();
        assertEquals(expectedMode, sink.getPartialUpdateMode(), sql);
        List<String> columns = new ArrayList<>();
        for (SlotDescriptor slot : sink.getTupleDescriptor().getSlots()) {
            columns.add(slot.getColumn().getName());
        }
        assertEquals(expectedColumns, columns, sql);
    }

    @Test
    public void testUpdate() throws Exception {
        String explainString = getUpdateExecPlan("update tprimary set v1 = 'aaa' where pk = 1");
        Assertions.assertTrue(explainString.contains("PREDICATES: 1: pk = 1"));
        Assertions.assertTrue(explainString.contains("<slot 4> : 'aaa'"));

        explainString = getUpdateExecPlan("update tprimary set v2 = v2 + 1 where v1 = 'aaa'");
        Assertions.assertTrue(explainString.contains("v1 = 'aaa'"));
        Assertions.assertTrue(explainString.contains("CAST(CAST(3: v2 AS BIGINT) + 1 AS INT)"));

        testExplain("explain update tprimary set v2 = v2 + 1 where v1 = 'aaa'");
        testExplain("explain update tprimary set v2 = DEFAULT where v1 = 'aaa'");
        testExplain("explain update tprimary_auto_increment set v2 = DEFAULT where v1 = '123'");
        testExplain("explain verbose update tprimary set v2 = v2 + 1 where v1 = 'aaa'");
        testExplain("explain costs update tprimary set v2 = v2 + 1 where v1 = 'aaa'");
    }

    @Test
    public void testColumnPartialUpdate() throws Exception {
        String oldVal = connectContext.getSessionVariable().getPartialUpdateMode();
        connectContext.getSessionVariable().setPartialUpdateMode("column");
        testExplain("explain update tprimary set v2 = v2 + 1 where v1 = 'aaa'");
        testExplain("explain update tprimary set v2 = DEFAULT where v1 = 'aaa'");
        testExplain("explain update tprimary_auto_increment set v2 = DEFAULT where v1 = '123'");
        testExplain("explain verbose update tprimary set v2 = v2 + 1 where v1 = 'aaa'");
        testExplain("explain costs update tprimary set v2 = v2 + 1 where v1 = 'aaa'");
        connectContext.getSessionVariable().setPartialUpdateMode(oldVal);
    }

    @Test
    public void testUpdateSinkExcludesStaleGeneratedColumnsOutsideSchemaChange() throws Exception {
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getDb(connectContext.getDatabase()).getTable("update_shadow_generated_column");
        List<Column> originalFullSchema = table.getFullSchema();
        OlapTable.OlapTableState originalState = table.getState();
        List<Column> schemaWithStaleGeneratedColumns = new ArrayList<>(originalFullSchema);
        for (Column column : table.getBaseSchema()) {
            if (column.isGeneratedColumn()) {
                schemaWithStaleGeneratedColumns.add(column.deepCopy());
            }
        }
        try {
            for (OlapTable.OlapTableState state :
                    List.of(OlapTable.OlapTableState.OPTIMIZE, OlapTable.OlapTableState.NORMAL)) {
                table.setState(state);
                table.setNewFullSchema(originalFullSchema);
                String sql = "update update_shadow_generated_column set v = 2 where pk = 1";
                connectContext.setQueryId(UUIDUtil.genUUID());
                connectContext.setExecutionId(UUIDUtil.toTUniqueId(connectContext.getQueryId()));
                connectContext.setDumpInfo(new QueryDumpInfo(connectContext));
                connectContext.getDumpInfo().setOriginStmt(sql);
                UpdateStmt updateStmt = (UpdateStmt) com.starrocks.sql.parser.SqlParser
                        .parse(sql, connectContext.getSessionVariable().getSqlMode()).get(0);
                Analyzer.analyze(updateStmt, connectContext);

                // Simulate a stale fullSchema becoming visible between analysis and sink planning.
                table.setNewFullSchema(schemaWithStaleGeneratedColumns);
                ExecPlan execPlan = new UpdatePlanner().plan(updateStmt, connectContext);
                OlapTableSink sink = (OlapTableSink) execPlan.getFragments().get(0).getSink();
                assertEquals(execPlan.getOutputExprs().size(), sink.getTupleDescriptor().getSlots().size());
            }
        } finally {
            table.setState(originalState);
            table.setNewFullSchema(originalFullSchema);
        }
    }

    @Test
    public void testUpdateSinkPreservesShadowColumnsDuringSchemaChange() throws Exception {
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getDb(connectContext.getDatabase()).getTable("update_shadow_generated_column");
        List<Column> originalFullSchema = table.getFullSchema();
        OlapTable.OlapTableState originalState = table.getState();
        List<Column> schemaWithShadowGeneratedColumns = new ArrayList<>(originalFullSchema);
        for (Column column : table.getBaseSchema()) {
            if (column.isGeneratedColumn()) {
                Column shadowColumn = column.deepCopy();
                shadowColumn.setName(SchemaChangeHandler.SHADOW_NAME_PREFIX + column.getName());
                schemaWithShadowGeneratedColumns.add(shadowColumn);
            }
        }
        table.setNewFullSchema(schemaWithShadowGeneratedColumns);
        table.setState(OlapTable.OlapTableState.SCHEMA_CHANGE);

        try {
            ExecPlan execPlan = getUpdateExecPlanObject(
                    "update update_shadow_generated_column set v = 2 where pk = 1");
            OlapTableSink sink = (OlapTableSink) execPlan.getFragments().get(0).getSink();
            assertEquals(schemaWithShadowGeneratedColumns.size(), sink.getTupleDescriptor().getSlots().size());
            Assertions.assertTrue(sink.getTupleDescriptor().getSlots().stream()
                    .anyMatch(slot -> slot.getColumn().isShadowColumn()));
        } finally {
            table.setState(originalState);
            table.setNewFullSchema(originalFullSchema);
        }
    }

    @Test
    public void testIcebergUpdateExplainContainsRowDeltaSink() throws Exception {
        String sql = "UPDATE iceberg0.unpartitioned_db.t0_v2 SET data = 'new' WHERE id = 1";
        String explainString = getIcebergUpdateExecPlanString(sql);
        assertTrue(explainString.contains("ICEBERG ROW DELTA SINK"),
                "Explain plan should contain ICEBERG ROW DELTA SINK");
    }

    @Test
    public void testIcebergUpdateExplainContainsIcebergScan() throws Exception {
        String sql = "UPDATE iceberg0.unpartitioned_db.t0_v2 SET data = 'new' WHERE id = 1";
        String explainString = getIcebergUpdateExecPlanString(sql);
        assertTrue(explainString.contains("IcebergScanNode"),
                "Explain plan should contain IcebergScanNode");
    }

    @Test
    public void testPartitionedIcebergUpdateHasHashShuffle() throws Exception {
        String sql = "UPDATE iceberg0.partitioned_db.t1_v2 SET data = 'new' WHERE id = 1";
        ExecPlan execPlan = getIcebergUpdateExecPlan(sql);

        assertNotNull(execPlan);
        assertNotNull(execPlan.getFragments());
        assertSame(TPartitionType.HASH_PARTITIONED,
                execPlan.getFragments().get(1).getOutputPartition().getType());
    }

<<<<<<< HEAD
=======
    // A partitioned V3 UPDATE shuffles by the file's spec id, partition values and old
    // partition key, plus a salt of _file when iceberg_row_delta_salt_buckets is above 1; an unpartitioned one by
    // _file alone. The sink gets the data columns and the row lineage, then the hash columns
    // again, as file shuffle columns, last since UPDATE has no op_code. An encrypted table is refused.
    @Test
    public void testIcebergV3UpdateShufflesByDataFile() throws Exception {
        String sql = "UPDATE iceberg0.partitioned_db.t1 SET data = 'new' WHERE id = 1";
        List<String> key = List.of("$file_spec_id", "$file_partition_value_0", "$file_old_partition_key");

        ExecPlan execPlan = planUnderV3RowDelta(sql, 1);
        assertEquals(key, sinkShuffleColumnNames(execPlan));
        assertEquals(List.of(IcebergTable.FILE_PATH, IcebergTable.ROW_POSITION, "id", "data", "date",
                IcebergTable.ROW_ID, IcebergTable.LAST_UPDATED_SEQUENCE_NUMBER,
                "$file_shuffle_0", "$file_shuffle_1", "$file_shuffle_2"), sinkColumnNames(execPlan));
        // the sequence number is written NULL, which inherits the sequence number of this commit
        SlotId sequenceNumber = ((SlotRef) execPlan.getOutputExprs().get(6)).getSlotId();
        assertTrue(findNodes(execPlan, ProjectNode.class).stream()
                .map(project -> project.getSlotMap().get(sequenceNumber))
                .anyMatch(expr -> expr instanceof NullLiteral));

        execPlan = planUnderV3RowDelta(sql, 4);
        List<String> keyAndSalt = new ArrayList<>(key);
        keyAndSalt.add("iceberg_file_shuffle");
        assertEquals(keyAndSalt, sinkShuffleColumnNames(execPlan));
        assertTrue(sinkShuffleExprs(execPlan).get(3).getType().isBigint());
        assertEquals(11, execPlan.getOutputExprs().size());
        // a data file has a single deletion vector, so it is not cut into segments
        connectContext.getSessionVariable().setIcebergRowDeltaSegmentRows(5000);
        try {
            String explain = planUnderV3RowDelta(sql, 4).getExplainString(TExplainLevel.NORMAL);
            assertFalse(explain.contains(" DIV "), explain);
        } finally {
            connectContext.getSessionVariable().setIcebergRowDeltaSegmentRows(0);
        }

        execPlan = planUnderV3RowDelta("UPDATE iceberg0.unpartitioned_db.t0 SET data = 'new' WHERE id = 1", 4);
        assertEquals(List.of(IcebergTable.FILE_PATH), sinkShuffleColumnNames(execPlan));
        // _file again, as the one file shuffle column
        assertEquals(8, execPlan.getOutputExprs().size());
        // the sink tells the BE the table is V3, so it writes the deletes as deletion vectors
        TIcebergTableSink tIcebergTableSink = execPlan.getFragments().get(0).sinkToThrift().getIceberg_table_sink();
        assertEquals(3, tIcebergTableSink.getFormat_version());
        assertEquals(1, tIcebergTableSink.getRow_delta_file_shuffle_column_count());

        // the row delta writes its files unencrypted, so an encrypted table fails before any is written, as for DELETE
        DeletePlanTest.mockEncryptedIcebergTables();
        SemanticException e = assertThrows(SemanticException.class, () -> planUnderV3RowDelta(sql, 1));
        assertTrue(e.getMessage().contains("UPDATE on encrypted Iceberg table"), e.getMessage());
    }

    // A partitioned V2 UPDATE shuffles by partition, one sink driver per partition. With iceberg_row_delta_salt_buckets
    // above 1 it shuffles as a V3 one does, by the file's key and a salt of _file, which spreads a partition over
    // several drivers but keeps a data file, or with iceberg_row_delta_segment_rows a segment of it, on one. An
    // unpartitioned one never has the key.
    @Test
    public void testIcebergV2UpdateShufflesByDataFileWithSaltBuckets() throws Exception {
        String sql = "UPDATE iceberg0.partitioned_db.t1_v2 SET data = 'new' WHERE id = 1";
        List<String> dataColumns = List.of(IcebergTable.FILE_PATH, IcebergTable.ROW_POSITION, "id", "data", "date");

        ExecPlan execPlan = planUnderV3RowDelta(sql, 1);
        assertEquals(List.of("date"), sinkShuffleColumnNames(execPlan));
        assertEquals(dataColumns, sinkColumnNames(execPlan));
        assertFalse(execPlan.getExplainString(TExplainLevel.VERBOSE).contains("$file_"));
        TIcebergTableSink sink = execPlan.getFragments().get(0).sinkToThrift().getIceberg_table_sink();
        assertFalse(sink.isSetRow_delta_file_shuffle_column_count());

        execPlan = planUnderV3RowDelta(sql, 4);
        assertEquals(List.of("$file_spec_id", "$file_partition_value_0", "$file_old_partition_key",
                "iceberg_file_shuffle"), sinkShuffleColumnNames(execPlan));
        String explain = execPlan.getExplainString(TExplainLevel.NORMAL);
        assertTrue(Pattern.compile("pmod\\(CAST\\(murmur_hash3_32\\(\\d+: _file\\) AS BIGINT\\), 4\\)")
                .matcher(explain).find(), explain);
        List<String> sinkColumns = new ArrayList<>(dataColumns);
        sinkColumns.addAll(List.of("$file_shuffle_0", "$file_shuffle_1", "$file_shuffle_2", "$file_shuffle_3"));
        assertEquals(sinkColumns, sinkColumnNames(execPlan));
        // the BE hashes the same values between its drivers as the exchange does between the nodes
        List<Expr> shuffle = sinkShuffleExprs(execPlan);
        for (int i = 0; i < shuffle.size(); i++) {
            assertEquals(((SlotRef) shuffle.get(i)).getSlotId(),
                    ((SlotRef) execPlan.getOutputExprs().get(dataColumns.size() + i)).getSlotId());
        }
        // still a V2 sink, which writes position deletes
        sink = execPlan.getFragments().get(0).sinkToThrift().getIceberg_table_sink();
        assertEquals(2, sink.getFormat_version());
        assertEquals(4, sink.getRow_delta_file_shuffle_column_count());

        connectContext.getSessionVariable().setIcebergRowDeltaSegmentRows(5000);
        try {
            explain = planUnderV3RowDelta(sql, 4).getExplainString(TExplainLevel.NORMAL);
        } finally {
            connectContext.getSessionVariable().setIcebergRowDeltaSegmentRows(0);
        }
        assertTrue(explain.contains(" DIV 5000 AS "), explain);

        execPlan = planUnderV3RowDelta("UPDATE iceberg0.unpartitioned_db.t0_v2 SET data = 'new' WHERE id = 1", 4);
        assertFalse(execPlan.getExplainString(TExplainLevel.VERBOSE).contains("$file_"));
    }

    // iceberg_row_delta_salt_buckets = 0, the default: the planner decides the buckets of a V2 table from the conjuncts
    // on the target table. If it decides 1 the plan is the one of the variable set to 1; a V3 table is never asked for.
    @Test
    public void testIcebergV2UpdateWithSaltBucketsThePlannerDecides() throws Exception {
        assertEquals(0, new SessionVariable().getIcebergRowDeltaSaltBuckets());
        int[] buckets = {1};
        List<String> asked = new ArrayList<>();
        List<Boolean> joined = new ArrayList<>();
        List<Set<String>> columns = new ArrayList<>();
        List<Double> estimates = new ArrayList<>();
        List<Integer> drivers = new ArrayList<>();
        new MockUp<IcebergRowDeltaSalt>() {
            @Mock
            public IcebergRowDeltaSalt.Salt decide(IcebergTable table, List<ScalarOperator> conjuncts,
                                                   boolean isJoined, Set<String> filterColumns, int nodes,
                                                   int driversPerNode, DoubleSupplier estimatedRows) {
                estimates.add(estimatedRows.getAsDouble());
                joined.add(isJoined);
                columns.add(filterColumns);
                drivers.add(driversPerNode);
                assertTrue(nodes > 0);
                asked.add(conjuncts.stream().map(conjunct -> conjunct.toString().replaceAll("\\d+: ", ""))
                        .collect(Collectors.joining(", ")));
                return new IcebergRowDeltaSalt.Salt(buckets[0], buckets[0] == 1 ? 0 : 2000000);
            }
        };
        String sql = "UPDATE iceberg0.partitioned_db.t1_v2 SET data = 'new' "
                + "WHERE date BETWEEN '2024-01-01' AND '2024-01-02' AND id = 1";
        String partitionShuffle = planUnderV3RowDelta(sql, 1).getExplainString(TExplainLevel.NORMAL);
        assertEquals(List.of(), asked);
        ExecPlan execPlan = planUnderV3RowDelta(sql, 0);
        assertEquals(1, asked.size());
        assertTrue(asked.get(0).contains("date >= 2024-01-01, date <= 2024-01-02"), asked.get(0));
        assertTrue(asked.get(0).contains("id = 1"), asked.get(0));
        assertEquals(withoutSlotIds(partitionShuffle), withoutSlotIds(execPlan.getExplainString(TExplainLevel.NORMAL)));
        assertFalse(execPlan.getFragments().get(0).sinkToThrift().getIceberg_table_sink()
                .isSetRow_delta_file_shuffle_column_count());

        buckets[0] = 7;
        execPlan = planUnderV3RowDelta(sql, 0);
        assertEquals(4, sinkShuffleExprs(execPlan).size());
        String explain = execPlan.getExplainString(TExplainLevel.NORMAL);
        assertTrue(Pattern.compile("pmod\\(CAST\\(murmur_hash3_32\\(.* DIV 2000000 AS .*, 7\\)")
                .matcher(explain).find(), explain);

        // the drivers of the sink: one per core up to 64, as in the BE, or pipeline_sink_dop
        int[] cores = {BackendResourceStat.getInstance().getAvgNumCoresOfBe(WarehouseManager.DEFAULT_WAREHOUSE_ID)};
        int defaultCores = cores[0];
        new MockUp<BackendResourceStat>() {
            @Mock
            public int getAvgNumCoresOfBe(long warehouseId) {
                return cores[0];
            }
        };
        int previousSinkDop = connectContext.getSessionVariable().getPipelineSinkDop();
        int previousPipelineDop = connectContext.getSessionVariable().getPipelineDop();
        drivers.clear();
        try {
            for (int c : new int[] {defaultCores, 128}) {
                cores[0] = c;
                for (int sinkDop : new int[] {0, 2, 100}) {
                    // planning replaces the session variable by a copy
                    connectContext.getSessionVariable().setPipelineDop(3);
                    connectContext.getSessionVariable().setPipelineSinkDop(sinkDop);
                    planUnderV3RowDelta(sql, 0);
                }
            }
        } finally {
            cores[0] = defaultCores;
            connectContext.getSessionVariable().setPipelineSinkDop(previousSinkDop);
            connectContext.getSessionVariable().setPipelineDop(previousPipelineDop);
        }
        assertEquals(List.of(defaultCores, 2, 100, 64, 2, 100), drivers);

        // a condition of a subquery is not one on the target
        asked.clear();
        planUnderV3RowDelta("UPDATE iceberg0.partitioned_db.t1_v2 SET data = 'new' WHERE date = '2024-01-01' AND id NOT IN "
                + "(SELECT id FROM iceberg0.partitioned_db.t1_v2 WHERE date = '2024-01-02' AND id IS NOT NULL)", 0);
        assertEquals(List.of("date = 2024-01-01"), asked);

        // only what the statement reads when it runs tells which rows of the target it writes
        joined.clear();
        columns.clear();
        String update = "UPDATE iceberg0.partitioned_db.t1_v2 SET data = 'new' WHERE ";
        String dates = "(SELECT date FROM iceberg0.partitioned_db.t1 WHERE id = 1)";
        planUnderV3RowDelta(update + "id = 1 AND date IN " + dates, 0);
        planUnderV3RowDelta(update + "date = " + dates, 0);
        planUnderV3RowDelta(update + "date NOT IN " + dates, 0);
        planUnderV3RowDelta(update + "id = 1 OR date IN " + dates, 0);
        planUnderV3RowDelta(update + "date > " + dates, 0);
        planUnderV3RowDelta(update + "EXISTS (SELECT 1 FROM iceberg0.partitioned_db.t1 s WHERE s.id = t1_v2.id)", 0);
        assertEquals(List.of(true, true, true, true, true, true), joined);
        assertEquals(List.of(Set.of("id", "date"), Set.of("date"), Set.of("date"), Set.of("id", "date"), Set.of("date"),
                Set.of("id")), columns);
        columns.clear();
        // an expression of a column, on either side of the subquery
        planUnderV3RowDelta(update + "concat(data, 'x') IN " + dates, 0);
        planUnderV3RowDelta(update + "date IN (SELECT s.date FROM iceberg0.partitioned_db.t1 s WHERE s.id = t1_v2.id + 1)", 0);
        planUnderV3RowDelta(update + "(date, id) IN (SELECT date, id FROM iceberg0.partitioned_db.t1)", 0);
        planUnderV3RowDelta(update + "true", 0);
        assertEquals(List.of(Set.of("data"), Set.of("date", "id"), Set.of("date", "id"), Set.of()), columns);
        joined.clear();
        planUnderV3RowDelta(update + "id = 1", 0);
        // a subquery that only gives a new value
        planUnderV3RowDelta("UPDATE iceberg0.partitioned_db.t1_v2 SET data = " + dates + " WHERE id = 1", 0);
        assertEquals(List.of(false, false), joined);

        // the rows of the final plan, but not if a join has no statistics to tell them
        estimates.clear();
        String source = "(SELECT id FROM iceberg0.unpartitioned_db.t0 s WHERE s.id = t1_v2.id AND s.data = 'a')";
        List<String> wheres = List.of("EXISTS " + source, "date IN " + dates, "id < 10", "true");
        List<Double> planned = new ArrayList<>();
        for (String where : wheres) {
            planned.add(planUnderV3RowDelta(update + where, 0).getPhysicalPlan().getStatistics().getOutputRowCount());
        }
        assertEquals(List.of(Double.POSITIVE_INFINITY, Double.POSITIVE_INFINITY, planned.get(2), planned.get(3)),
                estimates);
        planned.clear();
        estimates.clear();
        try (AutoCloseable ignored = MergeIntoPlanTest.analyzeColumns()) {
            for (String where : wheres) {
                planned.add(planUnderV3RowDelta(update + where, 0).getPhysicalPlan().getStatistics()
                        .getOutputRowCount());
            }
        }
        assertEquals(planned, estimates);

        asked.clear();
        planUnderV3RowDelta("UPDATE iceberg0.partitioned_db.t1 SET data = 'new' WHERE date = '2024-01-01'", 0);
        planUnderV3RowDelta("UPDATE iceberg0.unpartitioned_db.t0_v2 SET data = 'new' WHERE id = 1", 0);
        assertEquals(List.of(), asked);
    }

    private static ExecPlan planUnderV3RowDelta(String sql, int saltBuckets) throws Exception {
        SessionVariable sessionVariable = connectContext.getSessionVariable();
        int previousSaltBuckets = sessionVariable.getIcebergRowDeltaSaltBuckets();
        sessionVariable.setIcebergRowDeltaSaltBuckets(saltBuckets);
        try {
            return getIcebergUpdateExecPlan(sql);
        } finally {
            sessionVariable.setIcebergRowDeltaSaltBuckets(previousSaltBuckets);
        }
    }

>>>>>>> f6c998e35f7 ([Enhancement][RB-3341] Spread an Iceberg V2 UPDATE or MERGE INTO of few partitions over more sink drivers (#75929))
    @Test
    public void testUnpartitionedIcebergUpdateHasRowDeltaSink() throws Exception {
        String sql = "UPDATE iceberg0.unpartitioned_db.t0_v2 SET data = 'new' WHERE id = 1";
        ExecPlan execPlan = getIcebergUpdateExecPlan(sql);
        String explainString = execPlan.getExplainString(TExplainLevel.NORMAL);
        assertTrue(explainString.contains("ROW DELTA"),
                "Explain plan should contain ROW DELTA");
    }

    @Test
    public void testIcebergUpdateScanNodeUsedForDelete() throws Exception {
        String sql = "UPDATE iceberg0.unpartitioned_db.t0_v2 SET data = 'new' WHERE id = 1";
        ExecPlan execPlan = getIcebergUpdateExecPlan(sql);
        assertNotNull(execPlan);

        List<PlanFragment> fragments = execPlan.getFragments();
        boolean hasDeleteScanNode = false;
        for (PlanFragment fragment : fragments) {
            PlanNode root = fragment.getPlanRoot();
            if (root instanceof IcebergScanNode) {
                IcebergScanNode icebergScanNode = (IcebergScanNode) root;
                if (icebergScanNode.isUsedForDelete()) {
                    hasDeleteScanNode = true;
                    break;
                }
            } else if (root instanceof ProjectNode) {
                PlanNode child = root.getChild(0);
                if (child instanceof IcebergScanNode) {
                    IcebergScanNode icebergScanNode = (IcebergScanNode) child;
                    if (icebergScanNode.isUsedForDelete()) {
                        hasDeleteScanNode = true;
                        break;
                    }
                }
            }
        }
        assertTrue(hasDeleteScanNode,
                "UPDATE plan should have IcebergScanNode with usedForDelete=true");
    }

    @Test
    public void testIcebergUpdateExplain() throws Exception {
        String explainStmt = "explain UPDATE iceberg0.unpartitioned_db.t0_v2 SET data = 'new' WHERE id = 1";
        connectContext.setQueryId(UUIDUtil.genUUID());
        connectContext.setExecutionId(UUIDUtil.toTUniqueId(connectContext.getQueryId()));
        connectContext.getState().reset();
        List<StatementBase> statements =
                com.starrocks.sql.parser.SqlParser.parse(explainStmt, connectContext.getSessionVariable().getSqlMode());
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, statements.get(0));
        stmtExecutor.execute();
        Assertions.assertEquals(QueryState.MysqlStateType.EOF, connectContext.getState().getStateType());
    }

    private void testExplain(String explainStmt) throws Exception {
        connectContext.setQueryId(UUIDUtil.genUUID());
        connectContext.setExecutionId(UUIDUtil.toTUniqueId(connectContext.getQueryId()));
        connectContext.getState().reset();
        List<StatementBase> statements =
                com.starrocks.sql.parser.SqlParser.parse(explainStmt, connectContext.getSessionVariable().getSqlMode());
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, statements.get(0));
        stmtExecutor.execute();
        Assertions.assertEquals(connectContext.getState().getStateType(), QueryState.MysqlStateType.EOF);
    }

    private static String getUpdateExecPlan(String originStmt) throws Exception {
        return getUpdateExecPlanObject(originStmt).getExplainString(TExplainLevel.NORMAL);
    }

    private static ExecPlan getUpdateExecPlanObject(String originStmt) throws Exception {
        connectContext.setQueryId(UUIDUtil.genUUID());
        connectContext.setExecutionId(UUIDUtil.toTUniqueId(connectContext.getQueryId()));
        connectContext.setDumpInfo(new QueryDumpInfo(connectContext));
        StatementBase statementBase =
                com.starrocks.sql.parser.SqlParser.parse(originStmt, connectContext.getSessionVariable().getSqlMode())
                        .get(0);
        connectContext.getDumpInfo().setOriginStmt(originStmt);
        return new StatementPlanner().plan(statementBase, connectContext);
    }

    private static ExecPlan getIcebergUpdateExecPlan(String originStmt) throws Exception {
        connectContext.setQueryId(UUIDUtil.genUUID());
        connectContext.setExecutionId(UUIDUtil.toTUniqueId(connectContext.getQueryId()));
        connectContext.setDumpInfo(new QueryDumpInfo(connectContext));
        StatementBase statementBase =
                com.starrocks.sql.parser.SqlParser.parse(originStmt, connectContext.getSessionVariable().getSqlMode())
                        .get(0);
        connectContext.getDumpInfo().setOriginStmt(originStmt);
        return StatementPlanner.plan(statementBase, connectContext);
    }

    private static String getIcebergUpdateExecPlanString(String originStmt) throws Exception {
        ExecPlan execPlan = getIcebergUpdateExecPlan(originStmt);
        return execPlan.getExplainString(TExplainLevel.NORMAL);
    }

    @Test
    public void testIcebergUpdateMultipleColumns() throws Exception {
        String sql = "UPDATE iceberg0.unpartitioned_db.t0_v2 SET data = 'new', date = '2024-06-01' WHERE id = 1";
        ExecPlan execPlan = getIcebergUpdateExecPlan(sql);
        assertNotNull(execPlan);
        String explainString = execPlan.getExplainString(TExplainLevel.NORMAL);
        assertTrue(explainString.contains("ICEBERG ROW DELTA SINK"),
                "Multi-column update should produce ICEBERG ROW DELTA SINK");
    }

    @Test
    public void testIcebergUpdatePartitionedTablePlan() throws Exception {
        String sql = "UPDATE iceberg0.partitioned_db.t1_v2 SET data = 'new' WHERE id = 1";
        ExecPlan execPlan = getIcebergUpdateExecPlan(sql);
        assertNotNull(execPlan);
        String explainString = execPlan.getExplainString(TExplainLevel.NORMAL);
        assertTrue(explainString.contains("ICEBERG ROW DELTA SINK"),
                "Partitioned update should produce ICEBERG ROW DELTA SINK");
    }

    @Test
    public void testIcebergUpdateVerboseExplain() throws Exception {
        String explainStmt = "explain verbose UPDATE iceberg0.unpartitioned_db.t0_v2 SET data = 'new' WHERE id = 1";
        connectContext.setQueryId(UUIDUtil.genUUID());
        connectContext.setExecutionId(UUIDUtil.toTUniqueId(connectContext.getQueryId()));
        connectContext.getState().reset();
        List<StatementBase> statements =
                com.starrocks.sql.parser.SqlParser.parse(explainStmt, connectContext.getSessionVariable().getSqlMode());
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, statements.get(0));
        stmtExecutor.execute();
        Assertions.assertEquals(QueryState.MysqlStateType.EOF, connectContext.getState().getStateType());
    }

    @Test
    public void testIcebergUpdateCostsExplain() throws Exception {
        String explainStmt = "explain costs UPDATE iceberg0.unpartitioned_db.t0_v2 SET data = 'new' WHERE id = 1";
        connectContext.setQueryId(UUIDUtil.genUUID());
        connectContext.setExecutionId(UUIDUtil.toTUniqueId(connectContext.getQueryId()));
        connectContext.getState().reset();
        List<StatementBase> statements =
                com.starrocks.sql.parser.SqlParser.parse(explainStmt, connectContext.getSessionVariable().getSqlMode());
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, statements.get(0));
        stmtExecutor.execute();
        Assertions.assertEquals(QueryState.MysqlStateType.EOF, connectContext.getState().getStateType());
    }

    @Test
    public void testIcebergUpdateFragmentSinkType() throws Exception {
        String sql = "UPDATE iceberg0.unpartitioned_db.t0_v2 SET data = 'new' WHERE id = 1";
        ExecPlan execPlan = getIcebergUpdateExecPlan(sql);
        assertNotNull(execPlan);
        PlanFragment sinkFragment = execPlan.getFragments().get(0);
        assertNotNull(sinkFragment.getSink());
        assertTrue(sinkFragment.getSink() instanceof com.starrocks.planner.IcebergRowDeltaSink,
                "Sink should be IcebergRowDeltaSink");
    }

    @Test
    public void testIcebergUpdatePartitionedMultiColumnPlan() throws Exception {
        // Partitioned table + multi-column SET exercises the partition-shuffle property,
        // multi-expr cast path, and the shared RowDelta sink construction together.
        String sql = "UPDATE iceberg0.partitioned_db.t1_v2 SET data = 'new' WHERE id < 10";
        ExecPlan execPlan = getIcebergUpdateExecPlan(sql);
        assertNotNull(execPlan);

        String explainString = execPlan.getExplainString(TExplainLevel.NORMAL);
        assertTrue(explainString.contains("ICEBERG ROW DELTA SINK"));
        assertTrue(explainString.contains("IcebergScanNode"));

        PlanFragment sinkFragment = execPlan.getFragments().get(0);
        assertTrue(sinkFragment.getSink() instanceof com.starrocks.planner.IcebergRowDeltaSink);
    }

    @Test
    public void testIcebergUpdateSessionVariableRestoredAfterPlan() throws Exception {
        // UpdatePlanner flips enable_local_shuffle_agg off while planning, then
        // restores it in the finally block. Confirm we return to the caller's value.
        boolean prev = connectContext.getSessionVariable().isEnableLocalShuffleAgg();
        try {
            connectContext.getSessionVariable().setEnableLocalShuffleAgg(true);
            String sql = "UPDATE iceberg0.unpartitioned_db.t0_v2 SET data = 'x' WHERE id = 1";
            ExecPlan execPlan = getIcebergUpdateExecPlan(sql);
            assertNotNull(execPlan);
            Assertions.assertTrue(connectContext.getSessionVariable().isEnableLocalShuffleAgg(),
                    "enable_local_shuffle_agg should be restored to true");
        } finally {
            connectContext.getSessionVariable().setEnableLocalShuffleAgg(prev);
        }
    }

    @Test
    public void testIcebergUpdateSinkFragmentHasIcebergTableSink() throws Exception {
        // The sink fragment should be flagged as having an Iceberg table sink
        // so pipeline scheduling picks the right execution strategy.
        String sql = "UPDATE iceberg0.unpartitioned_db.t0_v2 SET data = 'x' WHERE id = 1";
        ExecPlan execPlan = getIcebergUpdateExecPlan(sql);
        assertNotNull(execPlan);
        PlanFragment sinkFragment = execPlan.getFragments().get(0);
        assertTrue(sinkFragment.hasIcebergTableSink(),
                "Sink fragment should be marked with hasIcebergTableSink");
    }

    @Test
    public void testIcebergUpdateWithComplexPredicate() throws Exception {
        // Non-trivial WHERE (AND + comparison) exercises conflict-detection filter
        // synthesis inside setupIcebergRowDeltaSink.
        String sql = "UPDATE iceberg0.unpartitioned_db.t0_v2 SET data = 'x' WHERE id > 5 AND id < 100";
        ExecPlan execPlan = getIcebergUpdateExecPlan(sql);
        assertNotNull(execPlan);
        String explainString = execPlan.getExplainString(TExplainLevel.NORMAL);
        assertTrue(explainString.contains("ICEBERG ROW DELTA SINK"));
    }

    @Test
    public void testIcebergUpdatePipelineDopIsSet() throws Exception {
        // The Iceberg sink pipeline configurer must set a concrete pipeline DOP
        // on the sink fragment (>= 1) regardless of adaptive sink DOP setting.
        String sql = "UPDATE iceberg0.unpartitioned_db.t0_v2 SET data = 'x' WHERE id = 1";
        ExecPlan execPlan = getIcebergUpdateExecPlan(sql);
        PlanFragment sinkFragment = execPlan.getFragments().get(0);
        Assertions.assertTrue(sinkFragment.getPipelineDop() >= 1,
                "Sink fragment pipeline DOP must be >= 1");
    }

    @Test
    public void testIcebergUpdateOutputExprsMatchSchema() throws Exception {
        // The sink tuple slots are built from execPlan.getOutputExprs() — verify
        // the planner produces the expected 5 output exprs for a V2 unpartitioned
        // update: [_file, _pos, id, data, date].
        String sql = "UPDATE iceberg0.unpartitioned_db.t0_v2 SET data = 'x' WHERE id = 1";
        ExecPlan execPlan = getIcebergUpdateExecPlan(sql);
        assertNotNull(execPlan.getOutputExprs());
        Assertions.assertEquals(5, execPlan.getOutputExprs().size());
    }

    @Test
    public void testIcebergRowDeltaSinkToThriftRoundtrip() throws Exception {
        // Drive toThrift() and assert the produced TDataSink encodes the row-delta
        // contract: type, write_mode, tuple_id, target table id, and a non-null
        // cloud configuration block. toThrift() is protected on DataSink, so we
        // reach it via reflection rather than widening access for testing.
        String sql = "UPDATE iceberg0.unpartitioned_db.t0_v2 SET data = 'x' WHERE id = 1";
        ExecPlan execPlan = getIcebergUpdateExecPlan(sql);
        IcebergRowDeltaSink sink = (IcebergRowDeltaSink) execPlan.getFragments().get(0).getSink();
        java.lang.reflect.Method toThrift = IcebergRowDeltaSink.class.getDeclaredMethod("toThrift");
        toThrift.setAccessible(true);
        TDataSink tDataSink = (TDataSink) toThrift.invoke(sink);
        assertNotNull(tDataSink);
        assertSame(TDataSinkType.ICEBERG_ROW_DELTA_SINK, tDataSink.getType());
        TIcebergTableSink tIcebergTableSink = tDataSink.getIceberg_table_sink();
        assertNotNull(tIcebergTableSink);
        assertSame(TIcebergWriteMode.ROW_DELTA_UPDATE, tIcebergTableSink.getWrite_mode());
        assertFalse(tIcebergTableSink.is_static_partition_sink);
        assertNotNull(tIcebergTableSink.getCloud_configuration());
        assertTrue(tIcebergTableSink.getTarget_max_file_size() > 0);
        // Both codecs must be populated: data files use compression_type, position-delete
        // files use delete_compression_type. The mock table has no codec properties, so
        // both fall back to the session default — they should be equal but both set.
        assertTrue(tIcebergTableSink.isSetCompression_type(),
                "data-file compression codec must be set");
        assertTrue(tIcebergTableSink.isSetDelete_compression_type(),
                "delete-file compression codec must be set");
        // Tuple id from sink must match what the planner attached to the fragment.
        assertTrue(sink.getExplainString("", TExplainLevel.NORMAL).contains("TUPLE ID:"));
    }

    @Test
    public void testIcebergRowDeltaSinkToThriftSetsMixedWriteModeWhenConfigured() throws Exception {
        ScalarType varchar = TypeFactory.createVarcharType(1024);
        TupleDescriptor tuple = buildTupleDescriptor(
                new String[] {IcebergTable.FILE_PATH, IcebergTable.ROW_POSITION, "data", "op_code"},
                new com.starrocks.type.Type[] {varchar, IntegerType.BIGINT, varchar, IntegerType.TINYINT});
        IcebergRowDeltaSink sink = new IcebergRowDeltaSink(
                lookupV2IcebergTable(), tuple, connectContext.getSessionVariable(), TIcebergWriteMode.ROW_DELTA_MIXED);
        sink.init();

        java.lang.reflect.Method toThrift = IcebergRowDeltaSink.class.getDeclaredMethod("toThrift");
        toThrift.setAccessible(true);
        TDataSink tDataSink = (TDataSink) toThrift.invoke(sink);
        TIcebergTableSink tIcebergTableSink = tDataSink.getIceberg_table_sink();
        assertSame(TIcebergWriteMode.ROW_DELTA_MIXED, tIcebergTableSink.getWrite_mode());
    }

    @Test
    public void testIcebergRowDeltaSinkRejectsInvalidWriteMode() throws Exception {
        ScalarType varchar = TypeFactory.createVarcharType(1024);
        TupleDescriptor tuple = buildTupleDescriptor(
                new String[] {IcebergTable.FILE_PATH, IcebergTable.ROW_POSITION, "data"},
                new com.starrocks.type.Type[] {varchar, IntegerType.BIGINT, varchar});

        IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                () -> new IcebergRowDeltaSink(
                        lookupV2IcebergTable(), tuple, connectContext.getSessionVariable(), TIcebergWriteMode.APPEND));
        assertTrue(ex.getMessage().contains("must be ROW_DELTA_UPDATE or ROW_DELTA_MIXED"));
    }

    @Test
    public void testIcebergRowDeltaSinkAccessors() throws Exception {
        // Cover the small accessor surface that downstream code relies on.
        String sql = "UPDATE iceberg0.unpartitioned_db.t0_v2 SET data = 'x' WHERE id = 1";
        ExecPlan execPlan = getIcebergUpdateExecPlan(sql);
        IcebergRowDeltaSink sink = (IcebergRowDeltaSink) execPlan.getFragments().get(0).getSink();
        // No exchange node id for a sink-only fragment, no output partition.
        assertNull(sink.getExchNodeId());
        assertNull(sink.getOutputPartition());
        // Row-delta sinks must allow runtime adaptive DOP.
        assertTrue(sink.canUseRuntimeAdaptiveDop());
        // Sink extra info is populated by setupIcebergRowDeltaSink (filter expr).
        IcebergMetadata.IcebergSinkExtra extra = sink.getSinkExtraInfo();
        assertNotNull(extra);
        // t0_v2 is unpartitioned.
        assertTrue(sink.isUnpartitionedTable());
    }

    @Test
    public void testIcebergRowDeltaSinkPartitionedFlag() throws Exception {
        // Partitioned table must report isUnpartitionedTable() == false.
        String sql = "UPDATE iceberg0.partitioned_db.t1_v2 SET data = 'x' WHERE id = 1";
        ExecPlan execPlan = getIcebergUpdateExecPlan(sql);
        IcebergRowDeltaSink sink = (IcebergRowDeltaSink) execPlan.getFragments().get(0).getSink();
        assertFalse(sink.isUnpartitionedTable());
    }

<<<<<<< HEAD
=======
    @Test
    public void testIcebergRowDeltaSinkDop() throws Exception {
        int previousPipelineDop = connectContext.getSessionVariable().getPipelineDop();
        String partitioned = "UPDATE iceberg0.partitioned_db.t1_v2 SET data = 'x' WHERE id = 1";
        String unpartitioned = "UPDATE iceberg0.unpartitioned_db.t0_v2 SET data = 'x' WHERE id = 1";
        try {
            connectContext.getSessionVariable().setPipelineDop(3);
            // 0: the BE takes one per core, as for an INSERT
            assertEquals(0, rowDeltaSinkDop(partitioned, 0));
            assertEquals(3, rowDeltaSinkDop(unpartitioned, 0));
            assertEquals(7, rowDeltaSinkDop(partitioned, 7));
            assertEquals(7, rowDeltaSinkDop(unpartitioned, 7));
            // the Deployer refuses a negative DOP
            assertEquals(0, rowDeltaSinkDop(partitioned, -1));
            assertEquals(3, rowDeltaSinkDop(unpartitioned, -1));
            // a V3 table shuffles by the file's partition values, so a partition stays on one driver too
            assertEquals(0, rowDeltaSinkDop("UPDATE iceberg0.partitioned_db.t1 SET data = 'x' WHERE id = 1", 0));

            // the DOP of the fragment, whatever that is
            connectContext.getSessionVariable().setEnableAdaptiveSinkDop(false);
            connectContext.getSessionVariable().setParallelExecInstanceNum(2);
            assertEquals(2, rowDeltaSinkDop(unpartitioned, 0));
        } finally {
            connectContext.getSessionVariable().setPipelineDop(previousPipelineDop);
            connectContext.getSessionVariable().setEnableAdaptiveSinkDop(true);
            connectContext.getSessionVariable().setParallelExecInstanceNum(1);
        }
    }

    // The rows of a data file of an older partition spec shuffle by its old partition, or by its path if that spec was
    // unpartitioned, so every sink driver may write files of every current partition: the sink keeps the DOP of the
    // fragment.
    @Test
    public void testIcebergV3OlderSpecFileSinkDop() throws Exception {
        int previousPipelineDop = connectContext.getSessionVariable().getPipelineDop();
        String sql = "UPDATE iceberg0.partitioned_db.t1 SET data = 'x' WHERE id = 1";
        try {
            connectContext.getSessionVariable().setPipelineDop(3);
            mockScannedFiles(0);
            assertEquals(0, rowDeltaSinkDop(sql, 0));
            mockScannedFiles(0, 1);
            assertEquals(3, rowDeltaSinkDop(sql, 0));
            assertEquals(7, rowDeltaSinkDop(sql, 7));
        } finally {
            connectContext.getSessionVariable().setPipelineDop(previousPipelineDop);
        }
    }

    // So do those of a V2 table with a salt. Then its fragment gets no more drivers for them either. The planner only
    // decides on a salt if no such file is in the partitions the statement writes.
    @Test
    public void testIcebergV2OlderSpecFileSinkDop() throws Exception {
        new MockUp<BackendResourceStat>() {
            @Mock
            public int getAvgNumCoresOfBe(long warehouseId) {
                return 32;
            }
        };
        new MockUp<IcebergRowDeltaSalt>() {
            @Mock
            public IcebergRowDeltaSalt.Salt decide(IcebergTable table, List<ScalarOperator> conjuncts, boolean joined,
                                                   Set<String> filterColumns, int nodes, int driversPerNode,
                                                   DoubleSupplier estimatedRows) {
                return new IcebergRowDeltaSalt.Salt(4, 0);
            }
        };
        BiFunction<String, Integer, List<Integer>> sinkAndFragmentDop = (sql, saltBuckets) -> {
            try {
                PlanFragment fragment = planUnderV3RowDelta(sql, saltBuckets).getTopFragment();
                return List.of(createFragmentInstance(fragment).getTableSinkDop(), fragment.getPipelineDop());
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        };
        for (String sql : List.of("UPDATE iceberg0.partitioned_db.t1_v2 SET data = 'x' WHERE id = 1",
                "MERGE INTO iceberg0.partitioned_db.t1_v2 AS t USING (SELECT id FROM iceberg0.partitioned_db.t1) AS s " +
                        "ON t.id = s.id WHEN MATCHED THEN UPDATE SET data = 'x'")) {
            mockSnapshotSpecs(0);
            assertEquals(List.of(0, 32), sinkAndFragmentDop.apply(sql, 4), sql);
            mockSnapshotSpecs(0, 1);
            assertEquals(List.of(8, 8), sinkAndFragmentDop.apply(sql, 4), sql);
            assertEquals(List.of(0, 32), sinkAndFragmentDop.apply(sql, 0), sql);
            // by partition
            assertEquals(List.of(0, 8), sinkAndFragmentDop.apply(sql, 1), sql);
        }
    }

    // Only the exchange that feeds the sink is in its fragment, so it gets a driver per core, up to 32, if a salt spreads
    // the partitions of a V2 table over the drivers of the sink. The variables that set a DOP win.
    @Test
    public void testIcebergRowDeltaSinkFragmentDop() throws Exception {
        String merge = "MERGE INTO iceberg0.partitioned_db.t1_v2 AS t USING (%s) AS s ON t.id = s.id " +
                "WHEN MATCHED THEN UPDATE SET data = 'x'";
        // the join of a constant source is in the fragment of the sink
        String[] sql = {String.format(merge, "SELECT 1 AS id")};
        int[] cores = {32};
        new MockUp<BackendResourceStat>() {
            @Mock
            public int getAvgNumCoresOfBe(long warehouseId) {
                return cores[0];
            }
        };
        SessionVariable previous = connectContext.getSessionVariable();
        try {
            // planning replaces the session variable by a copy
            BiFunction<Integer, Consumer<SessionVariable>, Integer> dop = (saltBuckets, set) -> {
                SessionVariable sessionVariable = (SessionVariable) previous.clone();
                set.accept(sessionVariable);
                connectContext.setSessionVariable(sessionVariable);
                try {
                    return planUnderV3RowDelta(sql[0], saltBuckets).getTopFragment().getPipelineDop();
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
            };
            assertEquals(8, dop.apply(4, sv -> { }));
            sql[0] = String.format(merge, "SELECT id FROM iceberg0.partitioned_db.t1");
            assertEquals(8, dop.apply(1, sv -> { }));
            assertEquals(32, dop.apply(4, sv -> { }));
            // with the inserted rows of a partition on all sink drivers, more of them write more files
            sql[0] += " WHEN NOT MATCHED THEN INSERT (id, data, date) VALUES (s.id, 'x', '2024-01-01')";
            assertEquals(32, dop.apply(4, sv -> { }));
            assertEquals(8, dop.apply(4, sv -> sv.setEnableIcebergMergeInsertSpread(true)));
            sql[0] = "UPDATE iceberg0.partitioned_db.t1_v2 SET data = 'x' WHERE id = 1";
            assertEquals(8, dop.apply(1, sv -> { }));
            assertEquals(32, dop.apply(4, sv -> { }));
            assertEquals(10, dop.apply(4, sv -> sv.setMaxPipelineDop(10)));
            assertEquals(3, dop.apply(4, sv -> sv.setPipelineDop(3)));
            assertEquals(8, dop.apply(4, sv -> sv.setPipelineSinkDop(16)));
            assertEquals(1, dop.apply(4, sv -> sv.setEnableAdaptiveSinkDop(false)));
            cores[0] = 64;
            assertEquals(16, dop.apply(1, sv -> { }));
            assertEquals(32, dop.apply(4, sv -> { }));
            cores[0] = 6;
            assertEquals(2, dop.apply(1, sv -> { }));
            assertEquals(6, dop.apply(4, sv -> { }));
            // no heartbeat yet
            cores[0] = 0;
            assertEquals(1, dop.apply(4, sv -> { }));
            // a V3 table
            cores[0] = 32;
            sql[0] = sql[0].replace("t1_v2", "t1");
            assertEquals(8, dop.apply(4, sv -> { }));
        } finally {
            connectContext.setSessionVariable(previous);
        }
    }

    private static int rowDeltaSinkDop(String sql, int pipelineSinkDop) throws Exception {
        int previousSinkDop = connectContext.getSessionVariable().getPipelineSinkDop();
        connectContext.getSessionVariable().setPipelineSinkDop(pipelineSinkDop);
        try {
            return createFragmentInstance(getIcebergUpdateExecPlan(sql).getTopFragment()).getTableSinkDop();
        } finally {
            // planning replaces the session variable by a copy
            connectContext.getSessionVariable().setPipelineSinkDop(previousSinkDop);
        }
    }

>>>>>>> f6c998e35f7 ([Enhancement][RB-3341] Spread an Iceberg V2 UPDATE or MERGE INTO of few partitions over more sink drivers (#75929))
    private static IcebergTable lookupV2IcebergTable() {
        return (IcebergTable) GlobalStateMgr.getCurrentState().getMetadataMgr()
                .getTable(connectContext, "iceberg0", "unpartitioned_db", "t0_v2");
    }

    /**
     * Build a TupleDescriptor whose slots match the given (name, type) pairs. A null
     * column name means "skip setColumn so the slot has a null column"; this is used
     * to exercise the slot-with-null-column path inside validateTuple.
     */
    private static TupleDescriptor buildTupleDescriptor(String[] names, com.starrocks.type.Type[] types) {
        DescriptorTable descTbl = new DescriptorTable();
        TupleDescriptor tuple = descTbl.createTupleDescriptor();
        for (int i = 0; i < names.length; i++) {
            SlotDescriptor slot = descTbl.addSlotDescriptor(tuple);
            slot.setIsMaterialized(true);
            slot.setIsNullable(true);
            slot.setType(types[i]);
            if (names[i] != null) {
                slot.setColumn(new Column(names[i], types[i]));
            }
        }
        tuple.computeMemLayout();
        return tuple;
    }

    @Test
    public void testIcebergRowDeltaSinkValidateMissingFilePath() {
        // No _file column → validateTuple must reject with "requires _file and _pos".
        ScalarType varchar = TypeFactory.createVarcharType(1024);
        TupleDescriptor tuple = buildTupleDescriptor(
                new String[] {IcebergTable.ROW_POSITION, "data"},
                new com.starrocks.type.Type[] {IntegerType.BIGINT, varchar});
        IcebergRowDeltaSink sink = new IcebergRowDeltaSink(
                lookupV2IcebergTable(), tuple, connectContext.getSessionVariable(), TIcebergWriteMode.ROW_DELTA_UPDATE);
        StarRocksConnectorException ex = assertThrows(StarRocksConnectorException.class, sink::init);
        assertTrue(ex.getMessage().contains("requires _file and _pos"));
    }

    @Test
    public void testIcebergRowDeltaSinkValidateMissingPos() {
        // No _pos column → same rejection.
        ScalarType varchar = TypeFactory.createVarcharType(1024);
        TupleDescriptor tuple = buildTupleDescriptor(
                new String[] {IcebergTable.FILE_PATH, "data"},
                new com.starrocks.type.Type[] {varchar, varchar});
        IcebergRowDeltaSink sink = new IcebergRowDeltaSink(
                lookupV2IcebergTable(), tuple, connectContext.getSessionVariable(), TIcebergWriteMode.ROW_DELTA_UPDATE);
        StarRocksConnectorException ex = assertThrows(StarRocksConnectorException.class, sink::init);
        assertTrue(ex.getMessage().contains("requires _file and _pos"));
    }

    @Test
    public void testIcebergRowDeltaSinkValidateFilePathWrongType() {
        // _file is required to be VARCHAR; passing INT must be rejected explicitly.
        TupleDescriptor tuple = buildTupleDescriptor(
                new String[] {IcebergTable.FILE_PATH, IcebergTable.ROW_POSITION},
                new com.starrocks.type.Type[] {IntegerType.INT, IntegerType.BIGINT});
        IcebergRowDeltaSink sink = new IcebergRowDeltaSink(
                lookupV2IcebergTable(), tuple, connectContext.getSessionVariable(), TIcebergWriteMode.ROW_DELTA_UPDATE);
        StarRocksConnectorException ex = assertThrows(StarRocksConnectorException.class, sink::init);
        assertTrue(ex.getMessage().contains("_file column must be type of VARCHAR"));
    }

    @Test
    public void testIcebergRowDeltaSinkValidatePosWrongType() {
        // _pos is required to be BIGINT; passing INT must be rejected explicitly.
        ScalarType varchar = TypeFactory.createVarcharType(1024);
        TupleDescriptor tuple = buildTupleDescriptor(
                new String[] {IcebergTable.FILE_PATH, IcebergTable.ROW_POSITION},
                new com.starrocks.type.Type[] {varchar, IntegerType.INT});
        IcebergRowDeltaSink sink = new IcebergRowDeltaSink(
                lookupV2IcebergTable(), tuple, connectContext.getSessionVariable(), TIcebergWriteMode.ROW_DELTA_UPDATE);
        StarRocksConnectorException ex = assertThrows(StarRocksConnectorException.class, sink::init);
        assertTrue(ex.getMessage().contains("_pos column must be type of BIGINT"));
    }

    @Test
    public void testIcebergPlannerUtilsConstructor() {
        // Trivial coverage for the implicit default constructor — the class is a
        // bag of static helpers but JaCoCo still tracks the synthesized <init>.
        assertNotNull(new IcebergPlannerUtils());
    }

    @Test
    public void testIcebergPlannerUtilsCreateShufflePropertyMissingPartitionCol() {
        // Partitioned table whose partition column is absent from outputColumns:
        // partitionColumnIds ends up empty and the helper must fall back to an
        // empty PhysicalPropertySet rather than building a HashDistributionDesc.
        IcebergTable partitioned = (IcebergTable) GlobalStateMgr.getCurrentState().getMetadataMgr()
                .getTable(connectContext, "iceberg0", "partitioned_db", "t1_v2");
        assertTrue(partitioned.isPartitioned());
        com.starrocks.sql.optimizer.base.ColumnRefFactory cf =
                new com.starrocks.sql.optimizer.base.ColumnRefFactory();
        // Output columns intentionally do NOT include the partition column ("date").
        List<com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator> outputs = List.of(
                cf.create("id", IntegerType.INT, true),
                cf.create("data", TypeFactory.createVarcharType(64), true));
        com.starrocks.sql.optimizer.base.PhysicalPropertySet props =
                IcebergPlannerUtils.createShuffleProperty(partitioned, outputs);
        // Default property uses EmptyDistributionProperty — no shuffle requirement.
        assertSame(com.starrocks.sql.optimizer.base.EmptyDistributionProperty.INSTANCE,
                props.getDistributionProperty());
    }

    @Test
    public void testIcebergPlannerUtilsBuildIcebergFilterExprNullPlan() {
        // Null exec plan returns null without NPE. Target table is irrelevant — the
        // null-plan guard short-circuits before the target filter ever runs.
        assertNull(IcebergPlannerUtils.buildIcebergFilterExpr(null, null));
    }

    @Test
    public void testIcebergPlannerUtilsBuildIcebergFilterExprNoIcebergScan() throws Exception {
        // OLAP update plan has no IcebergScanNode, so the helper finds no scan over the
        // target and short-circuits to null. Passing null target also hits the null-target
        // guard — either way the result is null for a non-Iceberg plan.
        String sql = "update tprimary set v2 = v2 + 1 where v1 = 'aaa'";
        connectContext.setQueryId(UUIDUtil.genUUID());
        connectContext.setExecutionId(UUIDUtil.toTUniqueId(connectContext.getQueryId()));
        connectContext.setDumpInfo(new QueryDumpInfo(connectContext));
        StatementBase stmt = com.starrocks.sql.parser.SqlParser.parse(
                sql, connectContext.getSessionVariable().getSqlMode()).get(0);
        connectContext.getDumpInfo().setOriginStmt(sql);
        ExecPlan execPlan = new StatementPlanner().plan(stmt, connectContext);
        assertNull(IcebergPlannerUtils.buildIcebergFilterExpr(execPlan, null));
    }

    @Test
    public void testIcebergPlannerUtilsConfigurePipelineDisabled() throws Exception {
        // When canUsePipeline is false the helper must pin DOP to 1 and return
        // before touching adaptive-DOP / spill settings.
        String sql = "UPDATE iceberg0.unpartitioned_db.t0_v2 SET data = 'x' WHERE id = 1";
        ExecPlan execPlan = getIcebergUpdateExecPlan(sql);
        IcebergPlannerUtils.configureIcebergSinkPipeline(execPlan, connectContext, false);
        assertEquals(1, execPlan.getFragments().get(0).getPipelineDop());
    }

    @Test
    public void testIcebergPlannerUtilsConfigurePipelineNonAdaptiveDop() throws Exception {
        // canUsePipeline=true with enable_adaptive_sink_dop=false hits the
        // parallel_exec_instance_num branch instead of getSinkDegreeOfParallelism.
        boolean prevAdaptive = connectContext.getSessionVariable().getEnableAdaptiveSinkDop();
        try {
            connectContext.getSessionVariable().setEnableAdaptiveSinkDop(false);
            String sql = "UPDATE iceberg0.unpartitioned_db.t0_v2 SET data = 'x' WHERE id = 1";
            ExecPlan execPlan = getIcebergUpdateExecPlan(sql);
            IcebergPlannerUtils.configureIcebergSinkPipeline(execPlan, connectContext, true);
            // parallel_exec_instance_num is always >= 1.
            assertTrue(execPlan.getFragments().get(0).getPipelineDop() >= 1);
        } finally {
            connectContext.getSessionVariable().setEnableAdaptiveSinkDop(prevAdaptive);
        }
    }

    @Test
    public void testOlapUpdateInsideMultiStatementTxnSurfacesInitFailure() throws Exception {
        // Two paths in setupOlapTableSink that depend on a non-zero txn id:
        //   1) txnId != 0  → setIsMultiStatementsTxn(true) on the OlapTableSink.
        //   2) olapTableSink.init() rejects an unknown txn → caught and rethrown
        //      as SemanticException.
        // Setting a synthetic txn id forces both paths in one shot.
        long prevTxn = connectContext.getTxnId();
        try {
            connectContext.setTxnId(424242L);
            com.starrocks.sql.analyzer.SemanticException ex = assertThrows(
                    com.starrocks.sql.analyzer.SemanticException.class,
                    () -> getUpdateExecPlan("update tprimary set v1 = 'aaa' where pk = 1"));
            assertTrue(ex.getMessage().contains("Transaction"),
                    "Expected SemanticException about the unknown txn, got: " + ex.getMessage());
        } finally {
            connectContext.setTxnId(prevTxn);
        }
    }

    @Test
    public void testIcebergRowDeltaSinkValidateSkipsNullColumnSlot() {
        // A slot with a null column is a benign shape (e.g. unmaterialized helper) —
        // validateTuple must skip it instead of NPE'ing. Required _file/_pos must
        // still be present, otherwise we fail on the same missing-column path.
        ScalarType varchar = TypeFactory.createVarcharType(1024);
        TupleDescriptor tuple = buildTupleDescriptor(
                new String[] {IcebergTable.FILE_PATH, IcebergTable.ROW_POSITION, null},
                new com.starrocks.type.Type[] {varchar, IntegerType.BIGINT, IntegerType.INT});
        IcebergRowDeltaSink sink = new IcebergRowDeltaSink(
                lookupV2IcebergTable(), tuple, connectContext.getSessionVariable(), TIcebergWriteMode.ROW_DELTA_UPDATE);
        sink.init(); // must not throw
    }

    @Test
    public void testIcebergUpdatePartitionedShuffleUsesPartitionColumn() throws Exception {
        // The partition shuffle property must hash on the partition column id.
        // The upstream fragment (fragment[1]) is the one that feeds the sink with
        // a HASH_PARTITIONED output partition for partitioned tables.
        String sql = "UPDATE iceberg0.partitioned_db.t1_v2 SET data = 'x' WHERE id = 1";
        ExecPlan execPlan = getIcebergUpdateExecPlan(sql);
        assertNotNull(execPlan);
        assertSame(TPartitionType.HASH_PARTITIONED,
                execPlan.getFragments().get(1).getOutputPartition().getType());
    }
}
