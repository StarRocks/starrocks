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

import com.google.common.collect.Lists;
import com.starrocks.alter.SchemaChangeHandler;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.Function;
import com.starrocks.catalog.HiveTable;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.TableName;
import com.starrocks.common.Config;
import com.starrocks.common.FeConstants;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.connector.ConnectorSinkShuffleMode;
import com.starrocks.planner.DataSink;
import com.starrocks.planner.OlapTableSink;
import com.starrocks.planner.PlanFragment;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.MetadataMgr;
import com.starrocks.sql.InsertPlanner;
import com.starrocks.sql.StatementPlanner;
import com.starrocks.sql.analyzer.Analyzer;
import com.starrocks.sql.analyzer.AnalyzerUtils;
import com.starrocks.sql.analyzer.AstToSQLBuilder;
import com.starrocks.sql.analyzer.PlannerMetaLocker;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.IcebergRewriteStmt;
import com.starrocks.sql.ast.InsertStmt;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.txn.BeginStmt;
import com.starrocks.sql.ast.txn.RollbackStmt;
import com.starrocks.sql.common.MetaUtils;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.dump.QueryDumpInfo;
import com.starrocks.sql.optimizer.operator.Projection;
import com.starrocks.sql.optimizer.operator.physical.PhysicalProjectOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalValuesOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.operator.scalar.SubfieldOperator;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.thrift.TDataSink;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.thrift.TPartialUpdateMode;
import com.starrocks.transaction.TransactionStmtExecutor;
import com.starrocks.type.DateType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.StringType;
import com.starrocks.type.Type;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Expectations;
import mockit.Mock;
import mockit.MockUp;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.encryption.PlaintextEncryptionManager;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static com.starrocks.sql.ast.LoadStmt.MERGE_CONDITION;

public class InsertPlanTest extends PlanTestBase {
    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        starRocksAssert.withTable("CREATE TABLE iceberg_shuffle_src (\n" +
                "  id INT,\n" +
                "  dt DATE,\n" +
                "  ts DATETIME,\n" +
                "  data VARCHAR(20)\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(id)\n" +
                "DISTRIBUTED BY HASH(id) BUCKETS 1\n" +
                "PROPERTIES ('replication_num' = '1');");
        starRocksAssert.withTable("CREATE TABLE insert_online_optimize_shadow_generated_column (\n" +
                "  pk bigint NOT NULL,\n" +
                "  v int NOT NULL,\n" +
                "  tags json NULL,\n" +
                "  g varchar(32) NULL AS get_json_string(tags, '$.vendorId')\n" +
                ") ENGINE=OLAP\n" +
                "PRIMARY KEY (pk)\n" +
                "DISTRIBUTED BY HASH (pk) BUCKETS 1\n" +
                "PROPERTIES ('replication_num' = '1');");
    }

    @Test
    public void testOnlineOptimizeRewriteExcludesStaleGeneratedColumns() throws Exception {
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getDb(connectContext.getDatabase()).getTable("insert_online_optimize_shadow_generated_column");
        List<Column> originalFullSchema = table.getFullSchema();
        List<Column> schemaWithStaleGeneratedColumns = new ArrayList<>(originalFullSchema);
        for (Column column : table.getBaseSchema()) {
            if (column.isGeneratedColumn()) {
                schemaWithStaleGeneratedColumns.add(column.deepCopy());
                Column shadowColumn = column.deepCopy();
                shadowColumn.setName(SchemaChangeHandler.SHADOW_NAME_PREFIX + column.getName());
                schemaWithStaleGeneratedColumns.add(shadowColumn);
            }
        }

        String sql = "insert into insert_online_optimize_shadow_generated_column (pk, v, tags) " +
                "select pk, v, tags from insert_online_optimize_shadow_generated_column";
        InsertStmt insertStmt = (InsertStmt) SqlParser.parse(sql, connectContext.getSessionVariable().getSqlMode())
                .get(0);
        boolean originalOptimizeRewrite = connectContext.isOptimizeRewrite();
        connectContext.setOptimizeRewrite(true);
        try {
            connectContext.setQueryId(UUIDUtil.genUUID());
            connectContext.setExecutionId(UUIDUtil.toTUniqueId(connectContext.getQueryId()));
            connectContext.setDumpInfo(new QueryDumpInfo(connectContext));
            connectContext.getDumpInfo().setOriginStmt(sql);
            Analyzer.analyze(insertStmt, connectContext);
            AnalyzerUtils.collectAllDatabase(connectContext, insertStmt);

            // Simulate fullSchema changing after analysis but before sink planning, as can happen when
            // an online optimize job publishes or cleans up a shadow schema concurrently with DML.
            table.setNewFullSchema(schemaWithStaleGeneratedColumns);
            PlannerMetaLocker locker = new PlannerMetaLocker(connectContext, insertStmt);
            StatementPlanner.lock(locker);
            try {
                ExecPlan execPlan = new InsertPlanner(locker, true).plan(insertStmt, connectContext);
                OlapTableSink sink = (OlapTableSink) execPlan.getFragments().get(0).getSink();
                Assertions.assertEquals(originalFullSchema.size(), sink.getTupleDescriptor().getSlots().size());
                Assertions.assertEquals(execPlan.getOutputExprs().size(), sink.getTupleDescriptor().getSlots().size());
                Assertions.assertTrue(sink.getTupleDescriptor().getSlots().stream()
                        .noneMatch(slot -> slot.getColumn().isShadowColumn()));
            } finally {
                StatementPlanner.unLock(locker);
            }
        } finally {
            connectContext.setOptimizeRewrite(originalOptimizeRewrite);
            table.setNewFullSchema(originalFullSchema);
        }
    }

    @Test
    public void testInsert() throws Exception {
        String explainString = getInsertExecPlan("insert into t0 values(1,2,3)");
        Assertions.assertTrue(explainString.contains("PLAN FRAGMENT 0\n" +
                " OUTPUT EXPRS:1: column_0 | 2: column_1 | 3: column_2\n" +
                "  PARTITION: UNPARTITIONED\n" +
                "\n" +
                "  OLAP TABLE SINK\n" +
                "    TABLE: t0\n" +
                "    TUPLE ID: 1\n" +
                "    RANDOM\n" +
                "\n" +
                "  0:UNION\n" +
                "     constant exprs: \n" +
                "         1 | 2 | 3"));

        explainString = getInsertExecPlan("insert into t0(v1) values(1),(2)");
        Assertions.assertTrue(explainString.contains("PLAN FRAGMENT 0\n" +
                " OUTPUT EXPRS:1: column_0 | 2: expr | 3: expr\n" +
                "  PARTITION: UNPARTITIONED\n" +
                "\n" +
                "  OLAP TABLE SINK\n" +
                "    TABLE: t0\n" +
                "    TUPLE ID: 2\n" +
                "    RANDOM\n" +
                "\n" +
                "  1:Project\n" +
                "  |  <slot 1> : 1: column_0\n" +
                "  |  <slot 2> : NULL\n" +
                "  |  <slot 3> : NULL\n" +
                "  |  \n" +
                "  0:UNION\n" +
                "     constant exprs: \n" +
                "         1\n" +
                "         2"));

        explainString = getInsertExecPlan("insert into t0(v1) select v5 from t1");
        Assertions.assertTrue(explainString.contains("PLAN FRAGMENT 0\n" +
                " OUTPUT EXPRS:2: v5 | 4: expr | 5: expr\n" +
                "  PARTITION: RANDOM\n" +
                "\n" +
                "  OLAP TABLE SINK\n" +
                "    TABLE: t0\n" +
                "    TUPLE ID: 2\n" +
                "    RANDOM\n" +
                "\n" +
                "  1:Project\n" +
                "  |  <slot 2> : 2: v5\n" +
                "  |  <slot 4> : NULL\n" +
                "  |  <slot 5> : NULL\n" +
                "  |  \n" +
                "  0:OlapScanNode\n" +
                "     TABLE: t1\n" +
                "     PREAGGREGATION: ON\n" +
                "     partitions=0/1\n" +
                "     rollup: t1\n" +
                "     tabletRatio=0/0\n" +
                "     tabletList=\n" +
                "     cardinality=1\n" +
                "     avgRowSize=17.0\n"));
    }

    @Test
    public void testInsertMvSum() throws Exception {
        starRocksAssert.withTable("CREATE TABLE `test_insert_mv_sum` (\n" +
                "  `v1` bigint NULL COMMENT \"\",\n" +
                "  `v2` bigint NULL COMMENT \"\",\n" +
                "  `v3` bigint NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`v1`, `v2`, v3)\n" +
                "DISTRIBUTED BY HASH(`v1`) BUCKETS 3\n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\",\n" +
                "\"in_memory\" = \"false\"\n" +
                ");");

        String createMVSQL = "create materialized view mvs as select v1,sum(v2) from test_insert_mv_sum group by v1";
        starRocksAssert.withMaterializedView(createMVSQL);

        String explainString = getInsertExecPlan("insert into test_insert_mv_sum values(1,2,3)");

        Assertions.assertTrue(explainString.contains("OUTPUT EXPRS:1: column_0 | 2: column_1 | 3: column_2"));

        explainString = getInsertExecPlan("insert into test_insert_mv_sum(v1) values(1)");
        Assertions.assertTrue(explainString.contains("OUTPUT EXPRS:1: column_0 | 2: expr | 3: expr"));
        Assertions.assertTrue(explainString.contains(
                "  |  <slot 1> : 1: column_0\n" +
                        "  |  <slot 2> : NULL\n" +
                        "  |  <slot 3> : NULL"));

        explainString = getInsertExecPlan("insert into test_insert_mv_sum(v3,v1) values(3,1)");
        Assertions.assertTrue(explainString.contains("OUTPUT EXPRS:2: column_1 | 3: expr | 1: column_0"));
        Assertions.assertTrue(explainString.contains(
                "  |  <slot 1> : 1: column_0\n" +
                        "  |  <slot 2> : 2: column_1\n" +
                        "  |  <slot 3> : NULL"));

        starRocksAssert.dropTable("test_insert_mv_sum");
    }

    @Test
    public void testInsertMvCount() throws Exception {
        starRocksAssert.withTable("CREATE TABLE `test_insert_mv_count` (\n" +
                "  `v1` bigint NULL COMMENT \"\",\n" +
                "  `v2` bigint NULL COMMENT \"\",\n" +
                "  `v3` bigint NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`v1`, `v2`, v3)\n" +
                "DISTRIBUTED BY HASH(`v1`) BUCKETS 3\n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\",\n" +
                "\"in_memory\" = \"false\"\n" +
                ");");

        String createMVSQL =
                "create materialized view mvc as select v1,count(v2) from test_insert_mv_count group by v1";
        starRocksAssert.withMaterializedView(createMVSQL);

        String explainString = getInsertExecPlan("insert into test_insert_mv_count values(1,2,3)");
        Assertions.assertTrue(explainString.contains("OUTPUT EXPRS:1: column_0 | 2: column_1 | 3: column_2 | 4: if\n"));
        Assertions.assertTrue(explainString.contains(
                "  |  <slot 1> : 1: column_0\n" +
                        "  |  <slot 2> : 2: column_1\n" +
                        "  |  <slot 3> : 3: column_2\n" +
                        "  |  <slot 4> : if(2: column_1 IS NULL, 0, 1)"));

        explainString = getInsertExecPlan("insert into test_insert_mv_count(v1) values(1)");
        Assertions.assertTrue(explainString.contains("OUTPUT EXPRS:1: column_0 | 2: expr | 3: expr | 4: if"));
        Assertions.assertTrue(explainString.contains(
                "  |  <slot 1> : 1: column_0\n" +
                        "  |  <slot 2> : NULL\n" +
                        "  |  <slot 3> : NULL\n" +
                        "  |  <slot 4> : 0"), explainString);

        explainString = getInsertExecPlan("insert into test_insert_mv_count(v3,v1) values(3,1)");

        Assertions.assertTrue(explainString.contains("OUTPUT EXPRS:2: column_1 | 3: expr | 1: column_0 | 4: if"));
        Assertions.assertTrue(explainString.contains(
                "  |  <slot 1> : 1: column_0\n" +
                        "  |  <slot 2> : 2: column_1\n" +
                        "  |  <slot 3> : NULL\n" +
                        "  |  <slot 4> : 0"));

        explainString = getInsertExecPlan("insert into test_insert_mv_count select 1,2,3");
        Assertions.assertTrue(explainString.contains("OUTPUT EXPRS:6: v1 | 7: v2 | 8: v3 | 5: if"));
        Assertions.assertTrue(explainString.contains(
                "1:Project\n" +
                        "  |  <slot 5> : 1\n" +
                        "  |  <slot 6> : 1\n" +
                        "  |  <slot 7> : 2\n" +
                        "  |  <slot 8> : 3"));

        starRocksAssert.dropTable("test_insert_mv_count");
    }

    @Test
    public void testInsertFromTable() throws Exception {
        starRocksAssert.withTable("CREATE TABLE `ti1` (\n" +
                "  `v1` bigint NULL COMMENT \"\",\n" +
                "  `v2` bigint NULL COMMENT \"\",\n" +
                "  `v3` bigint NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`v1`, `v2`, v3)\n" +
                "DISTRIBUTED BY HASH(`v1`) BUCKETS 3\n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\",\n" +
                "\"in_memory\" = \"false\"\n" +
                ");");

        starRocksAssert.withTable("CREATE TABLE `ti2` (\n" +
                "  `v1` bigint NULL COMMENT \"\",\n" +
                "  `v2` bigint NULL COMMENT \"\",\n" +
                "  `v3` bigint NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`v1`, `v2`, v3)\n" +
                "DISTRIBUTED BY HASH(`v1`) BUCKETS 3\n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\",\n" +
                "\"in_memory\" = \"false\"\n" +
                ");");

        String explainString = getInsertExecPlan("insert into ti1 select * from ti2");
        Assertions.assertTrue(explainString.contains("OUTPUT EXPRS:1: v1 | 2: v2 | 3: v3"));

        explainString = getInsertExecPlan("insert into ti1(v1,v3) select v2,v1 from ti2");
        Assertions.assertTrue(explainString.contains("OUTPUT EXPRS:2: v2 | 4: expr | 1: v1"));
        Assertions.assertTrue(explainString.contains(
                "  |  <slot 1> : 1: v1\n" +
                        "  |  <slot 2> : 2: v2\n" +
                        "  |  <slot 4> : NULL\n"));

        String createMVSQL =
                "create materialized view mvb as select v1,bitmap_union(to_bitmap(v2)) from ti2 group by v1";
        starRocksAssert.withMaterializedView(createMVSQL);

        explainString = getInsertExecPlan("insert into ti2(v2,v1,v3) select v1,2,NULL from ti1");
        Assertions.assertTrue(explainString.contains("OUTPUT EXPRS:7: v1 | 1: v1 | 8: v3 | 6: to_bitmap"));
        Assertions.assertTrue(explainString.contains(
                "  1:Project\n" +
                        "  |  <slot 1> : 1: v1\n" +
                        "  |  <slot 6> : to_bitmap(1: v1)\n" +
                        "  |  <slot 7> : 2\n" +
                        "  |  <slot 8> : NULL\n"));

        explainString = getInsertExecPlan("insert into ti2 select * from ti2");
        Assertions.assertTrue(explainString.contains("1:Project\n" +
                "  |  <slot 1> : 1: v1\n" +
                "  |  <slot 2> : 2: v2\n" +
                "  |  <slot 3> : 3: v3\n" +
                "  |  <slot 5> : to_bitmap(2: v2)"));
    }

    @Test
    public void testInsertIntoMysqlTable() throws Exception {
        String sql = "insert into test.mysql_table select v1,v2 from t0";
        String explainString = getInsertExecPlan(sql);
        Assertions.assertTrue(explainString.contains("PLAN FRAGMENT 0\n" +
                " OUTPUT EXPRS:4: k1 | 5: k2\n" +
                "  PARTITION: RANDOM\n" +
                "\n" +
                "  MYSQL TABLE SINK\n" +
                "    UNPARTITIONED\n" +
                "\n" +
                "  1:Project\n" +
                "  |  <slot 4> : CAST(1: v1 AS INT)\n" +
                "  |  <slot 5> : CAST(2: v2 AS INT)\n" +
                "  |  \n" +
                "  0:OlapScanNode\n" +
                "     TABLE: t0\n" +
                "     PREAGGREGATION: ON\n" +
                "     partitions=0/1\n" +
                "     rollup: t0\n" +
                "     tabletRatio=0/0\n" +
                "     tabletList=\n" +
                "     cardinality=1\n" +
                "     avgRowSize=4.0\n"));

        sql = "insert into test.mysql_table(k1) select v1 from t0";
        explainString = getInsertExecPlan(sql);
        Assertions.assertTrue(explainString.contains("PLAN FRAGMENT 0\n" +
                " OUTPUT EXPRS:5: k1 | 4: expr\n" +
                "  PARTITION: RANDOM\n" +
                "\n" +
                "  MYSQL TABLE SINK\n" +
                "    UNPARTITIONED\n" +
                "\n" +
                "  1:Project\n" +
                "  |  <slot 4> : NULL\n" +
                "  |  <slot 5> : CAST(1: v1 AS INT)\n" +
                "  |  \n" +
                "  0:OlapScanNode\n" +
                "     TABLE: t0\n" +
                "     PREAGGREGATION: ON\n" +
                "     partitions=0/1\n" +
                "     rollup: t0\n" +
                "     tabletRatio=0/0\n" +
                "     tabletList=\n" +
                "     cardinality=1\n" +
                "     avgRowSize=6.0\n"));
    }

    @Test
    public void testInsertDefaultValue() throws Exception {
        starRocksAssert.withTable(" CREATE TABLE `duplicate_table_with_default` ( " +
                "`k1`  date default \"1970-01-01\", " +
                "`k2`  datetime default \"1970-01-01 00:00:00\", " +
                "`k3`  char(20) default \"\", " +
                "`k4`  varchar(20) default \"\", " +
                "`k5`  boolean , " +
                "`k6`  tinyint default \"0\", " +
                "`k7`  smallint default \"0\", " +
                "`k8`  int default \"0\", " +
                "`k9`  bigint default \"0\", " +
                "`k10` largeint default \"12345678901234567890\", " +
                "`k11` float default \"-1\", " +
                "`k12` double default \"0\", " +
                "`k13` decimal(27,9) default \"0\" " +
                ") ENGINE=OLAP DUPLICATE KEY(`k1`, `k2`, `k3`, `k4`, `k5`) " +
                "COMMENT \"OLAP\" DISTRIBUTED BY HASH(`k1`, `k2`, `k3`, `k4`, `k5`) " +
                "BUCKETS 3 " +
                "PROPERTIES ( \"replication_num\" = \"1\" );");
        String sql = "insert into duplicate_table_with_default values " +
                "('2020-06-25', '2020-06-25 00:16:23', 'beijing', 'haidian', 0, 87, -31785, " +
                "default, default, -18446744073709550633, default, default, -2.18);";
        String explainString = getInsertExecPlan(sql);
        Assertions.assertTrue(explainString.contains("constant exprs: \n" +
                "         '2020-06-25' | '2020-06-25 00:16:23' | 'beijing' | 'haidian' | FALSE | " +
                "87 | -31785 | 0 | 0 | -18446744073709550633 | -1.0 | 0.0 | -2.18"));

        // check multi rows value
        sql = "insert into duplicate_table_with_default values " +
                "('2020-06-25', '2020-06-25 00:16:23', 'beijing', 'haidian', 0, 87, -31785, " +
                "default, default, -18446744073709550633, default, default, -2.18), " +
                "(default, '2020-06-25 00:16:23', 'beijing', 'haidian', 0, 87, -31785, " +
                "default, default, -18446744073709550633, default, default, -2.18)";
        explainString = getInsertExecPlan(sql);
        Assertions.assertTrue(explainString.contains("constant exprs: \n" +
                "         '2020-06-25' | '2020-06-25 00:16:23' | 'beijing' | 'haidian' | FALSE " +
                "| 87 | -31785 | 0 | 0 | -18446744073709550633 | -1.0 | 0.0 | -2.18\n" +
                "         '1970-01-01' | '2020-06-25 00:16:23' | 'beijing' | 'haidian' | FALSE " +
                "| 87 | -31785 | 0 | 0 | -18446744073709550633 | -1.0 | 0.0 | -2.18"));

        sql = "insert into duplicate_table_with_default values " +
                "('2020-06-25', '2020-06-25 00:16:23', 'beijing', 'haidian', default, 87, -31785, " +
                "default, default, -18446744073709550633, default, default, -2.18);";
        explainString = getInsertExecPlan(sql);
        assertContains(explainString, "constant exprs: \n" +
                "         '2020-06-25' | '2020-06-25 00:16:23' | 'beijing' | 'haidian' | NULL | " +
                "87 | -31785 | 0 | 0 | -18446744073709550633 | -1.0 | 0.0 | -2.18");

        sql = "insert into duplicate_table_with_default(K1,k2,k3) " +
                "values('2020-06-25', '2020-06-25 00:16:23', 'beijing')";
        explainString = getInsertExecPlan(sql);
        Assertions.assertTrue(explainString.contains("<slot 1> : 1: column_0"));
    }

    @Test
    public void testInsertNullableDefaults() throws Exception {
        starRocksAssert.withTable("""
                CREATE TABLE insert_nullable_defaults (
                    id INT NOT NULL, a INT NULL DEFAULT NULL, b VARCHAR(100) NULL,
                    c BOOLEAN NULL, d DATE NULL, e DECIMAL(10,2) NULL,
                    f INT NULL DEFAULT '100', g INT NOT NULL DEFAULT '200'
                ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
                PROPERTIES ("replication_num" = "1")
                """);
        String sql = "insert into insert_nullable_defaults values (1, default, default, default, default, default, " +
                "default, default)";
        InsertStmt stmt = (InsertStmt) SqlParser.parse(sql, connectContext.getSessionVariable().getSqlMode()).get(0);
        ExecPlan plan = getInsertExecPlanObject(stmt, sql);
        assertContains(plan.getExplainString(TExplainLevel.NORMAL),
                "1 | NULL | NULL | NULL | NULL | NULL | 100 | 200");

        PhysicalValuesOperator values =
                Assertions.assertInstanceOf(PhysicalValuesOperator.class, plan.getPhysicalPlan().getOp());
        List<ScalarOperator> row = values.getRows().get(0);
        List<Column> columns = stmt.getTargetTable().getBaseSchema();
        for (int i = 1; i <= 5; i++) {
            Assertions.assertTrue(row.get(i).isConstantNull(), columns.get(i).getName());
            Assertions.assertEquals(columns.get(i).getType(), row.get(i).getType());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testInsertMixedArrayDefault(boolean defaultFirst) throws Exception {
        starRocksAssert.withTable("""
                CREATE TABLE insert_mixed_array_default (
                    id INT NOT NULL, v ARRAY<INT> NULL DEFAULT NULL
                ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
                PROPERTIES ("replication_num" = "1")
                """);
        try {
            String sql = "INSERT INTO insert_mixed_array_default VALUES " +
                    (defaultFirst ? "(1, DEFAULT), (2, [7, 8])" : "(2, [7, 8]), (1, DEFAULT)");
            InsertStmt stmt = (InsertStmt) SqlParser.parse(sql, connectContext.getSessionVariable().getSqlMode()).get(0);
            ExecPlan plan = getInsertExecPlanObject(stmt, sql);
            PhysicalValuesOperator values =
                    Assertions.assertInstanceOf(PhysicalValuesOperator.class, plan.getPhysicalPlan().getOp());
            Type targetType = stmt.getTargetTable().getBaseSchema().get(1).getType();
            Assertions.assertEquals(targetType, values.getRows().get(0).get(1).getType());
            Assertions.assertEquals(targetType, values.getRows().get(1).get(1).getType());
            Assertions.assertTrue(values.getRows().get(defaultFirst ? 0 : 1).get(1).isConstantNull());
            assertContains(plan.getExplainString(TExplainLevel.NORMAL), "2 | [7,8]");
        } finally {
            starRocksAssert.dropTable("insert_mixed_array_default");
        }
    }

    @Test
    public void testInsertNotNullWithoutDefault() throws Exception {
        starRocksAssert.withTable("""
                CREATE TABLE insert_not_null_without_default (id INT NOT NULL, required_v INT NOT NULL)
                DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
                PROPERTIES ("replication_num" = "1")
                """);
        SemanticException error = Assertions.assertThrows(SemanticException.class,
                () -> getInsertExecPlan("insert into insert_not_null_without_default values (1, default)"));
        Assertions.assertEquals("Getting analyzing error. Detail message: " +
                "Column has no default value, column=required_v.", error.getMessage());
    }

    public static DataSink getDataSink(String originStmt) throws Exception {
        connectContext.setQueryId(UUIDUtil.genUUID());
        connectContext.setExecutionId(UUIDUtil.toTUniqueId(connectContext.getQueryId()));
        connectContext.setDumpInfo(new QueryDumpInfo(connectContext));
        StatementBase statementBase =
                com.starrocks.sql.parser.SqlParser.parse(originStmt, connectContext.getSessionVariable().getSqlMode())
                        .get(0);
        connectContext.getDumpInfo().setOriginStmt(originStmt);
        ExecPlan execPlan = new StatementPlanner().plan(statementBase, connectContext);
        PlanFragment sinkFragment = execPlan.getFragments().get(0);
        return sinkFragment.getSink();
    }

    public static String getInsertExecPlan(String originStmt) throws Exception {
        connectContext.setQueryId(UUIDUtil.genUUID());
        connectContext.setExecutionId(UUIDUtil.toTUniqueId(connectContext.getQueryId()));
        connectContext.setDumpInfo(new QueryDumpInfo(connectContext));
        StatementBase statementBase =
                com.starrocks.sql.parser.SqlParser.parse(originStmt, connectContext.getSessionVariable().getSqlMode())
                        .get(0);
        connectContext.getDumpInfo().setOriginStmt(originStmt);
        ExecPlan execPlan = new StatementPlanner().plan(statementBase, connectContext);

        String ret = execPlan.getExplainString(TExplainLevel.NORMAL);
        return ret;
    }

    private static String getInsertExecPlan(StatementBase statementBase, String originStmt) throws Exception {
        return getInsertExecPlanObject(statementBase, originStmt).getExplainString(TExplainLevel.NORMAL);
    }

    private static ExecPlan getInsertExecPlanObject(StatementBase statementBase, String originStmt) throws Exception {
        connectContext.setQueryId(UUIDUtil.genUUID());
        connectContext.setExecutionId(UUIDUtil.toTUniqueId(connectContext.getQueryId()));
        connectContext.setDumpInfo(new QueryDumpInfo(connectContext));
        connectContext.getDumpInfo().setOriginStmt(originStmt);
        return new StatementPlanner().plan(statementBase, connectContext);
    }

    public static void containsKeywords(String plan, String... keywords) throws Exception {
        Assertions.assertTrue(Stream.of(keywords).allMatch(plan::contains));
    }

    @Test
    public void testBitmapInsertInto() throws Exception {
        String sql = "INSERT INTO test.bitmap_table (id, id2) VALUES (1001, to_bitmap(1000)), (1001, to_bitmap(2000));";
        String plan = getInsertExecPlan(sql);
        containsKeywords(plan, "constant exprs: \n" +
                "         1001 | to_bitmap(1000)\n" +
                "         1001 | to_bitmap(2000)");

        sql = "insert into test.bitmap_table select id, bitmap_union(id2) from test.bitmap_table_2 group by id;";
        plan = getInsertExecPlan(sql);
        containsKeywords(plan, "OUTPUT EXPRS:1: id | 3: bitmap_union",
                "OLAP TABLE SINK", "1:AGGREGATE (update finalize)", "output: bitmap_union(2: id2)", "0:OlapScanNode");

        sql = "insert into test.bitmap_table select id, id2 from test.bitmap_table_2;";
        plan = getInsertExecPlan(sql);
        containsKeywords(plan, "OUTPUT EXPRS:1: id | 2: id2", "OLAP TABLE SINK", "0:OlapScanNode");

        Assertions.assertThrows(SemanticException.class,
                () -> getInsertExecPlan(
                        "insert into test.bitmap_table select id, to_bitmap(id2) from test.bitmap_table_2;"),
                "No matching function with signature: to_bitmap(bitmap).");

        Assertions.assertThrows(SemanticException.class,
                () -> getInsertExecPlan(
                        "insert into test.bitmap_table select id, bitmap_hash(id2) from test.bitmap_table_2;"),
                "No matching function with signature: bitmap_hash(bitmap).");

        sql = "insert into test.bitmap_table select id, id from test.bitmap_table_2;";
        plan = getInsertExecPlan(sql);
        containsKeywords(plan, "OUTPUT EXPRS:1: id | 3: id2", "OLAP TABLE SINK",
                "1:Project", "<slot 1> : 1: id", "<slot 3> : CAST(1: id AS BITMAP)");
    }

    @Test
    public void testInsertWithColocate() throws Exception {
        FeConstants.runningUnitTest = true;
        starRocksAssert.withTable("CREATE TABLE `user_profile` (\n" +
                "  `distinct_id` bigint(20) NULL ,\n" +
                "  `user_id` varchar(128) NULL ,\n" +
                "  `device_id_list` varchar(512) NULL ,\n" +
                "  `first_browser_charset` varchar(512) NULL ,\n" +
                "  `first_browser_language` varchar(512) NULL ,\n" +
                "  `first_referrer` varchar(512) NULL ,\n" +
                "  `first_referrer_host` varchar(512) NULL ,\n" +
                "  `first_search_keyword` varchar(512) NULL ,\n" +
                "  `first_traffic_source_type` varchar(512) NULL ,\n" +
                "  `name` varchar(512) NULL ,\n" +
                "  `utm_campaign` varchar(512) NULL ,\n" +
                "  `utm_content` varchar(512) NULL ,\n" +
                "  `utm_matching_type` varchar(512) NULL ,\n" +
                "  `utm_medium` varchar(512) NULL ,\n" +
                "  `utm_source` varchar(512) NULL ,\n" +
                "  `utm_term` varchar(512) NULL ,\n" +
                "  `Email` varchar(512) NULL ,\n" +
                "  `child_age` int(11) NULL ,\n" +
                "  `child_gender` varchar(8) NULL ,\n" +
                "  `child_learning_age` int(11) NULL ,\n" +
                "  `first_pay_succeed_time` datetime NULL ,\n" +
                "  `first_visit_source` varchar(512) NULL ,\n" +
                "  `is_vip` boolean NULL ,\n" +
                "  `learn_purpose` varchar(512) NULL ,\n" +
                "  `level` varchar(12) NULL ,\n" +
                "  `parent_gender` varchar(8) NULL ,\n" +
                "  `parent_id` varchar(32) NULL ,\n" +
                "  `phone_number` varchar(11) NULL ,\n" +
                "  `push_id` varchar(512) NULL ,\n" +
                "  `register_channel` varchar(512) NULL ,\n" +
                "  `register_time` datetime NULL ,\n" +
                "  `relative` varchar(12) NULL ,\n" +
                "  `teacher_number` varchar(11) NULL ,\n" +
                "  `user_type` varchar(12) NULL ,\n" +
                "  `vip_duetime` datetime NULL ,\n" +
                "  `vip_type` varchar(12) NULL ,\n" +
                "  `year_of_birth` varchar(4) NULL ,\n" +
                "  `user_tag_bq002` varchar(128) NULL \n" +
                ") ENGINE=OLAP \n" +
                "DUPLICATE KEY(`distinct_id`)\n" +
                "DISTRIBUTED BY HASH(`distinct_id`) BUCKETS 1 \n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\",\n" +
                "\"colocate_with\" = \"edu\",\n" +
                "\"in_memory\" = \"false\"\n" +
                ");");
        starRocksAssert.withTable("CREATE TABLE `user_info` (\n" +
                "  `distinct_id` bigint(20) NULL ,\n" +
                "  `distinct_sid` varchar(128) NULL ,\n" +
                "  `user_id` varchar(128) NULL ,\n" +
                "  `device_id_list` varchar(512) NULL ,\n" +
                "  `first_browser_charset` varchar(512) NULL ,\n" +
                "  `first_browser_language` varchar(512) NULL ,\n" +
                "  `first_referrer` varchar(512) NULL ,\n" +
                "  `first_referrer_host` varchar(512) NULL ,\n" +
                "  `first_search_keyword` varchar(512) NULL ,\n" +
                "  `first_traffic_source_type` varchar(512) NULL ,\n" +
                "  `name` varchar(512) NULL ,\n" +
                "  `utm_campaign` varchar(512) NULL ,\n" +
                "  `utm_content` varchar(512) NULL ,\n" +
                "  `utm_matching_type` varchar(512) NULL ,\n" +
                "  `utm_medium` varchar(512) NULL ,\n" +
                "  `utm_source` varchar(512) NULL ,\n" +
                "  `utm_term` varchar(512) NULL ,\n" +
                "  `Email` varchar(512) NULL ,\n" +
                "  `child_age` int(11) NULL ,\n" +
                "  `child_gender` varchar(8) NULL ,\n" +
                "  `child_learning_age` int(11) NULL ,\n" +
                "  `first_pay_succeed_time` datetime NULL ,\n" +
                "  `first_visit_source` varchar(512) NULL ,\n" +
                "  `is_vip` boolean NULL ,\n" +
                "  `learn_purpose` varchar(512) NULL ,\n" +
                "  `level` varchar(12) NULL ,\n" +
                "  `parent_gender` varchar(8) NULL ,\n" +
                "  `parent_id` varchar(32) NULL ,\n" +
                "  `phone_number` varchar(11) NULL ,\n" +
                "  `push_id` varchar(512) NULL ,\n" +
                "  `register_channel` varchar(512) NULL ,\n" +
                "  `register_time` datetime NULL ,\n" +
                "  `relative` varchar(12) NULL ,\n" +
                "  `teacher_number` varchar(11) NULL ,\n" +
                "  `user_type` varchar(12) NULL ,\n" +
                "  `vip_duetime` datetime NULL ,\n" +
                "  `vip_type` varchar(12) NULL ,\n" +
                "  `year_of_birth` varchar(4) NULL ,\n" +
                "  `create_date` datetime NULL \n" +
                ") ENGINE=OLAP \n" +
                "DUPLICATE KEY(`distinct_id`)\n" +
                "DISTRIBUTED BY HASH(`distinct_id`) BUCKETS 1\n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\",\n" +
                "\"colocate_with\" = \"edu\",\n" +
                "\"in_memory\" = \"false\"\n" +
                ");");
        starRocksAssert.withTable("CREATE TABLE `user_tag_bq002` (\n" +
                "  `base_time` date NULL ,\n" +
                "  `distinct_id` bigint(20) NULL ,\n" +
                "  `tag_value` varchar(128) NULL ,\n" +
                "  `user_id` varchar(128) NULL \n" +
                ") ENGINE=OLAP \n" +
                "DUPLICATE KEY(`base_time`, `distinct_id`, `tag_value`)\n" +
                "DISTRIBUTED BY HASH(`distinct_id`) BUCKETS 1\n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\",\n" +
                "\"colocate_with\" = \"edu\",\n" +
                "\"in_memory\" = \"false\"\n" +
                ");");
        starRocksAssert.withTable("CREATE TABLE `user_tag_bq003` (\n" +
                "  `base_time` date NULL ,\n" +
                "  `distinct_id` bigint(20) NULL ,\n" +
                "  `tag_value` varchar(128) NULL ,\n" +
                "  `user_id` varchar(128) NULL \n" +
                ") ENGINE=OLAP \n" +
                "DUPLICATE KEY(`base_time`, `distinct_id`, `tag_value`)\n" +
                "DISTRIBUTED BY HASH(`distinct_id`) BUCKETS 1 \n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\",\n" +
                "\"colocate_with\" = \"edu\",\n" +
                "\"in_memory\" = \"false\"\n" +
                ");");
        starRocksAssert.withTable("\n" +
                "CREATE TABLE `user_tag_bq004` (\n" +
                "  `base_time` date NULL ,\n" +
                "  `distinct_id` bigint(20) NULL ,\n" +
                "  `tag_value` varchar(128) NULL ,\n" +
                "  `user_id` varchar(128) NULL \n" +
                ") ENGINE=OLAP \n" +
                "DUPLICATE KEY(`base_time`, `distinct_id`, `tag_value`)\n" +
                "DISTRIBUTED BY HASH(`distinct_id`) BUCKETS 1 \n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\",\n" +
                "\"colocate_with\" = \"edu\",\n" +
                "\"in_memory\" = \"false\"\n" +
                ");\n");
        String sql = "INSERT INTO user_profile(   distinct_id,  device_id_list,first_browser_charset," +
                "first_browser_language,first_referrer,first_referrer_host,first_search_keyword," +
                "first_traffic_source_type,name,utm_campaign,utm_content,utm_matching_type," +
                "utm_medium,utm_source,utm_term,email,child_age,child_gender,user_id," +
                "child_learning_age,first_pay_succeed_time,first_visit_source,is_vip,learn_purpose,level," +
                "parent_gender,parent_id,phone_number,push_id,register_channel,register_time,relative," +
                "teacher_number,user_type,vip_duetime,vip_type,year_of_birth , user_tag_bq002  )   " +
                "SELECT a.distinct_id,a.device_id_list,a.first_browser_charset,a.first_browser_language," +
                "a.first_referrer,a.first_referrer_host,a.first_search_keyword,a.first_traffic_source_type,a.name," +
                "a.utm_campaign,a.utm_content,a.utm_matching_type,a.utm_medium,a.utm_source,a.utm_term," +
                "a.email,a.child_age,a.child_gender,a.user_id,a.child_learning_age,a.first_pay_succeed_time," +
                "a.first_visit_source,a.is_vip,a.learn_purpose,a.level,a.parent_gender,a.parent_id,a.phone_number," +
                "a.push_id,a.register_channel,a.register_time,a.relative,a.teacher_number,a.user_type," +
                "a.vip_duetime,a.vip_type,a.year_of_birth  , a1.tag_value as user_tag_bq002    " +
                "FROM user_info a    " +
                "LEFT JOIN  (SELECT  distinct_id,tag_value  FROM user_tag_bq002 WHERE base_time ='2021-06-23' )  a1   " +
                "ON a.distinct_id =  a1.distinct_id  " +
                "LEFT JOIN  (SELECT  distinct_id,tag_value  FROM user_tag_bq003 WHERE base_time ='2021-06-23' )  a2   " +
                "ON a.distinct_id =  a2.distinct_id   " +
                "LEFT JOIN  (SELECT  distinct_id,tag_value  FROM user_tag_bq004 WHERE base_time ='2021-06-23' )  a3   " +
                "ON a.distinct_id =  a3.distinct_id;";
        String plan = getInsertExecPlan(sql);
        Assertions.assertTrue(plan.contains("  11:HASH JOIN\n" +
                "  |  join op: LEFT OUTER JOIN (COLOCATE)\n" +
                "  |  colocate: true\n" +
                "  |  equal join conjunct: 1: distinct_id = 41: distinct_id"));
        Assertions.assertTrue(plan.contains("  7:HASH JOIN\n" +
                "  |  join op: LEFT OUTER JOIN (COLOCATE)\n" +
                "  |  colocate: true\n" +
                "  |  equal join conjunct: 1: distinct_id = 49: distinct_id"));
        Assertions.assertTrue(plan.contains("  3:HASH JOIN\n" +
                "  |  join op: LEFT OUTER JOIN (COLOCATE)\n" +
                "  |  colocate: true\n" +
                "  |  equal join conjunct: 1: distinct_id = 45: distinct_id"));
        FeConstants.runningUnitTest = false;
    }

    @Test
    public void testExplainInsert() throws Exception {
        String sql = "explain insert into t0 select * from t0";
        StatementBase statementBase =
                com.starrocks.sql.parser.SqlParser.parse(sql, connectContext.getSessionVariable().getSqlMode()).get(0);
        new StatementPlanner().plan(statementBase, connectContext);
        Assertions.assertTrue(((InsertStmt) statementBase).getQueryStatement().isExplain());
    }

    @Test
    public void testInsertExchange() throws Exception {
        FeConstants.runningUnitTest = true;
        InsertPlanner.enableSingleReplicationShuffle = true;
        Config.eliminate_shuffle_load_by_replicated_storage = false;
        {
            // keysType is DUP_KEYS
            String sql = "explain insert into t0 select * from t0";
            String plan = getInsertExecPlan(sql);
            assertContains(plan, "  OLAP TABLE SINK\n" +
                    "    TABLE: t0\n" +
                    "    TUPLE ID: 1\n" +
                    "    RANDOM\n" +
                    "\n" +
                    "  0:OlapScanNode\n" +
                    "     TABLE: t0");

            // Specify only part of the columns
            sql = "explain insert into t0(v1, v2) select v1, v2 from t0;";
            plan = getInsertExecPlan(sql);
            assertContains(plan, "  OLAP TABLE SINK\n" +
                    "    TABLE: t0\n" +
                    "    TUPLE ID: 2\n" +
                    "    RANDOM\n" +
                    "\n" +
                    "  1:Project\n" +
                    "  |  <slot 1> : 1: v1\n" +
                    "  |  <slot 2> : 2: v2\n" +
                    "  |  <slot 4> : NULL\n" +
                    "  |  \n" +
                    "  0:OlapScanNode\n" +
                    "     TABLE: t0");
        }
        {
            // KesType is PRIMARY_KEYS
            String sql = "explain insert into tprimary select * from tprimary";
            String plan = getInsertExecPlan(sql);
            assertContains(plan, "  OLAP TABLE SINK\n" +
                    "    TABLE: tprimary\n" +
                    "    TUPLE ID: 1\n" +
                    "    RANDOM\n" +
                    "\n" +
                    "  0:OlapScanNode\n" +
                    "     TABLE: tprimary");

            // Group by columns is different from the key columns, so extra exchange is needed
            sql = "explain insert into tprimary select min(pk), v1, max(v2) from tprimary group by v1";
            plan = getInsertExecPlan(sql);
            assertContains(plan, "  STREAM DATA SINK\n" +
                    "    EXCHANGE ID: 04\n" +
                    "    HASH_PARTITIONED: 4: min\n" +
                    "\n" +
                    "  3:AGGREGATE (merge finalize)\n" +
                    "  |  output: min(4: min), max(5: max)\n" +
                    "  |  group by: 2: v1");

            // Group by columns are compatible with the key columns, so there is no need to add extra exchange node
            sql = "explain insert into tprimary select pk, min(v1), max(v2) from tprimary group by pk";
            plan = getInsertExecPlan(sql);
            assertContains(plan, "  OLAP TABLE SINK\n" +
                    "    TABLE: tprimary\n" +
                    "    TUPLE ID: 2\n" +
                    "    RANDOM\n" +
                    "\n" +
                    "  1:Project\n" +
                    "  |  <slot 1> : 1: pk\n" +
                    "  |  <slot 4> : CAST(2: v1 AS VARCHAR)\n" +
                    "  |  <slot 5> : 3: v2\n" +
                    "  |  \n" +
                    "  0:OlapScanNode");
        }
        {
            // KesType is AGG_KEYS
            String sql = "explain insert into baseall select * from baseall";
            String plan = getInsertExecPlan(sql);
            assertContains(plan, "  OLAP TABLE SINK\n" +
                    "    TABLE: baseall\n" +
                    "    TUPLE ID: 1\n" +
                    "    RANDOM\n" +
                    "\n" +
                    "  0:OlapScanNode\n" +
                    "     TABLE: baseall");

            // Group by columns is different from the key columns, so extra exchange is needed
            sql =
                    "explain insert into baseall select min(k1), max(k2), min(k3), max(k4), min(k5), max(k6), " +
                            "min(k10), max(k11), min(k7), k8, k9 from baseall group by k8, k9";
            plan = getInsertExecPlan(sql);
            assertContains(plan, "  STREAM DATA SINK\n" +
                    "    EXCHANGE ID: 04\n" +
                    "    HASH_PARTITIONED: 12: min, 13: max, 14: min, 15: max, 16: min, 17: max, 18: min, 19: max, 20: min\n" +
                    "\n" +
                    "  3:AGGREGATE (merge finalize)\n" +
                    "  |  output: max(17: max), min(18: min), max(19: max), min(20: min), " +
                    "min(12: min), max(13: max), min(14: min), max(15: max), min(16: min)\n" +
                    "  |  group by: 10: k8, 11: k9");

            // Group by columns are compatible with the key columns, so there is no need to add extra exchange node
            sql =
                    "explain insert into baseall select k1, k2, min(k3), max(k4), min(k5), max(k6), " +
                            "min(k10), max(k11), min(k7), min(k8), max(k9) from baseall group by k1, k2";
            plan = getInsertExecPlan(sql);
            assertContains(plan, "  OLAP TABLE SINK\n" +
                    "    TABLE: baseall\n" +
                    "    TUPLE ID: 2\n" +
                    "    RANDOM\n" +
                    "\n" +
                    "  1:AGGREGATE (update finalize)\n" +
                    "  |  output: max(8: k11), min(9: k7), min(10: k8), max(11: k9), min(3: k3), " +
                    "max(4: k4), min(5: k5), max(6: k6), min(7: k10)\n" +
                    "  |  group by: 1: k1, 2: k2");

            // Group by columns are compatible with the key columns, so there is no need to add extra exchange node
            sql =
                    "explain insert into baseall select k1, k2, k3, k4, k5, k6, k10, k11, k7, min(k8), " +
                            "max(k9) from baseall group by k1, k2, k3, k4, k5, k6, k10, k11, k7";
            plan = getInsertExecPlan(sql);
            assertContains(plan, " OLAP TABLE SINK\n" +
                    "    TABLE: baseall\n" +
                    "    TUPLE ID: 2\n" +
                    "    RANDOM\n" +
                    "\n" +
                    "  1:AGGREGATE (update finalize)\n" +
                    "  |  output: min(10: k8), max(11: k9)\n" +
                    "  |  group by: 1: k1, 2: k2, 3: k3, 4: k4, 5: k5, 6: k6, 7: k10, 8: k11, 9: k7");
        }
        InsertPlanner.enableSingleReplicationShuffle = false;
        FeConstants.runningUnitTest = false;
        Config.eliminate_shuffle_load_by_replicated_storage = true;
    }

    @Test
    public void testInsertSelectWithConstant() throws Exception {
        String explainString = getInsertExecPlan("insert into tarray select 1,null,null from tarray");
        Assertions.assertTrue(explainString.contains("PLAN FRAGMENT 0\n" +
                " OUTPUT EXPRS:7: v1 | 8: v2 | 9: v3\n" +
                "  PARTITION: RANDOM\n" +
                "\n" +
                "  OLAP TABLE SINK\n" +
                "    TABLE: tarray\n" +
                "    TUPLE ID: 2\n" +
                "    RANDOM\n" +
                "\n" +
                "  1:Project\n" +
                "  |  <slot 7> : 1\n" +
                "  |  <slot 8> : NULL\n" +
                "  |  <slot 9> : NULL"));
    }

    @Test
    public void testInsertMapColumn() throws Exception {
        String explainString = getInsertExecPlan("insert into tmap values (2,2,map())");
        Assertions.assertTrue(explainString.contains("2 | 2 | map{}"));

        explainString = getInsertExecPlan("insert into tmap values (2,2,null)");
        Assertions.assertTrue(explainString.contains("2 | 2 | NULL"));

        explainString = getInsertExecPlan("insert into tmap values (2,2,map(2,2))");
        Assertions.assertTrue(explainString.contains("2 | 2 | map{2:'2'}")); // implicit cast

        explainString = getInsertExecPlan("insert into tmap values (2,2,map{})");
        Assertions.assertTrue(explainString.contains("2 | 2 | map{}"));

        explainString = getInsertExecPlan("insert into tmap values (2,2,map{2:3, 2:4})");
        Assertions.assertTrue(explainString.contains("2 | 2 | map{2:'3',2:'4'}")); // will distinct in BE

        explainString = getInsertExecPlan("insert into tmap values (2,2,map{2:2})");
        Assertions.assertTrue(explainString.contains("2 | 2 | map{2:'2'}")); // implicit cast
    }

    @Test
    public void testInsertAggLimit() throws Exception {
        FeConstants.runningUnitTest = true;
        InsertPlanner.enableSingleReplicationShuffle = true;
        {
            // KesType is AGG_KEYS
            String sql = "explain insert into baseall select * from baseall limit 1";
            String plan = getInsertExecPlan(sql);
            assertContains(plan, "STREAM DATA SINK\n" +
                    "    EXCHANGE ID: 01\n" +
                    "    UNPARTITIONED");

            InsertPlanner.enableSingleReplicationShuffle = false;
            FeConstants.runningUnitTest = false;
        }
    }

    @Test
    public void testInsertIcebergTableSink() throws Exception {
        String createIcebergCatalogStmt = "create external catalog iceberg_catalog properties (\"type\"=\"iceberg\", " +
                "\"hive.metastore.uris\"=\"thrift://hms:9083\", \"iceberg.catalog.type\"=\"hive\")";
        starRocksAssert.withCatalog(createIcebergCatalogStmt);
        MetadataMgr metadata = starRocksAssert.getCtx().getGlobalStateMgr().getMetadataMgr();

        Table nativeTable = new BaseTable(null, null);

        Column k1 = new Column("k1", IntegerType.INT);
        Column k2 = new Column("k2", IntegerType.INT);
        IcebergTable.Builder builder = IcebergTable.builder();
        builder.setCatalogName("iceberg_catalog");
        builder.setCatalogDBName("iceberg_db");
        builder.setCatalogTableName("iceberg_table");
        builder.setSrTableName("iceberg_table");
        builder.setFullSchema(Lists.newArrayList(k1, k2));
        builder.setNativeTable(nativeTable);
        IcebergTable icebergTable = builder.build();

        new Expectations(icebergTable) {
            {
                icebergTable.getUUID();
                result = 12345566;
                minTimes = 0;

                icebergTable.isUnPartitioned();
                result = true;
                minTimes = 0;

                icebergTable.getPartitionColumnNames();
                result = new ArrayList<>();

                icebergTable.getPartitionColumns();
                result = new ArrayList<>();
            }
        };

        new Expectations(nativeTable) {
            {
                nativeTable.sortOrder();
                result = SortOrder.unsorted();
                minTimes = 0;

                nativeTable.location();
                result = "hdfs://fake_location";
                minTimes = 0;

                nativeTable.properties();
                result = new HashMap<String, String>();
                minTimes = 0;

                nativeTable.io();
                result = new HadoopFileIO();
                minTimes = 0;

                nativeTable.spec();
                result = PartitionSpec.unpartitioned();
                minTimes = 0;
                // IcebergTableSink's constructor calls nativeTable.encryption() to decide whether to
                // signal Parquet Modular Encryption to the BE. These fixtures build
                // `new BaseTable(null, null)`, and BaseTable.encryption() is exactly `ops.encryption()`,
                // so without this stub the real method NPEs on the null TableOperations before the
                // plan is ever produced. Table.encryption() is abstract in Iceberg (no default), and a
                // catalog-backed table always has operations, so plaintext is the faithful stub here.
                nativeTable.encryption();
                result = PlaintextEncryptionManager.instance();
                minTimes = 0;
            }
        };

        new Expectations(metadata) {
            {
                metadata.getDb((ConnectContext) any, "iceberg_catalog", "iceberg_db");
                result = new Database(12345566, "iceberg_db");
                minTimes = 0;

                metadata.getTable((ConnectContext) any, "iceberg_catalog", "iceberg_db", "iceberg_table");
                result = icebergTable;
                minTimes = 0;
            }
        };

        new MockUp<MetaUtils>() {
            @Mock
            public Database getDatabase(String catalogName, String tableName) {
                return new Database(12345566, "iceberg_db");
            }

            @Mock
            public com.starrocks.catalog.Table getSessionAwareTable(
                    ConnectContext context, Database database, TableName tableName) {
                return icebergTable;
            }
        };

        String actualRes = getInsertExecPlan("explain insert into iceberg_catalog.iceberg_db.iceberg_table select 1, 2");
        String expected = "PLAN FRAGMENT 0\n" +
                " OUTPUT EXPRS:4: k1 | 5: k2\n" +
                "  PARTITION: UNPARTITIONED\n" +
                "\n" +
                "  Iceberg TABLE SINK\n" +
                "    TABLE: 12345566\n" +
                "    TUPLE ID: 2\n" +
                "    RANDOM\n" +
                "\n" +
                "  1:Project\n" +
                "  |  <slot 4> : 1\n" +
                "  |  <slot 5> : 2\n" +
                "  |  \n" +
                "  0:UNION\n" +
                "     constant exprs: \n" +
                "         NULL\n";
        Assertions.assertEquals(expected, actualRes);
    }

    @Test
    public void testInsertIcebergRewritePreservesRowLineageColumns() throws Exception {
        String createIcebergCatalogStmt = "create external catalog iceberg_catalog_lineage properties " +
                "(\"type\"=\"iceberg\", " +
                "\"hive.metastore.uris\"=\"thrift://hms:9083\", \"iceberg.catalog.type\"=\"hive\")";
        starRocksAssert.withCatalog(createIcebergCatalogStmt);
        MetadataMgr metadata = starRocksAssert.getCtx().getGlobalStateMgr().getMetadataMgr();

        Table nativeTable = new BaseTable(null, null);

        Column k1 = new Column("k1", IntegerType.INT);
        Column k2 = new Column("k2", IntegerType.INT);
        Column rowId = new Column(IcebergTable.ROW_ID, IntegerType.BIGINT);
        Column lastUpdatedSequenceNumber =
                new Column(IcebergTable.LAST_UPDATED_SEQUENCE_NUMBER, IntegerType.BIGINT);
        Column filePath = new Column(IcebergTable.FILE_PATH, StringType.STRING, true);

        IcebergTable.Builder builder = IcebergTable.builder();
        builder.setCatalogName("iceberg_catalog_lineage");
        builder.setCatalogDBName("iceberg_db");
        builder.setCatalogTableName("iceberg_lineage_table");
        builder.setSrTableName("iceberg_lineage_table");
        builder.setFullSchema(Lists.newArrayList(k1, k2, rowId, lastUpdatedSequenceNumber, filePath));
        builder.setNativeTable(nativeTable);
        IcebergTable icebergTable = builder.build();

        new Expectations(icebergTable) {
            {
                icebergTable.getUUID();
                result = 12345578;
                minTimes = 0;

                icebergTable.isUnPartitioned();
                result = true;
                minTimes = 0;

                icebergTable.getPartitionColumnNames();
                result = new ArrayList<>();
                minTimes = 0;

                icebergTable.getPartitionColumns();
                result = new ArrayList<>();
                minTimes = 0;

                icebergTable.getFormatVersion();
                result = 3;
                minTimes = 0;
            }
        };

        new Expectations(nativeTable) {
            {
                nativeTable.sortOrder();
                result = SortOrder.unsorted();
                minTimes = 0;

                nativeTable.location();
                result = "hdfs://fake_location";
                minTimes = 0;

                nativeTable.properties();
                result = new HashMap<String, String>();
                minTimes = 0;

                nativeTable.io();
                result = new HadoopFileIO();
                minTimes = 0;

                nativeTable.spec();
                result = PartitionSpec.unpartitioned();
                minTimes = 0;
                // IcebergTableSink's constructor calls nativeTable.encryption() to decide whether to
                // signal Parquet Modular Encryption to the BE. These fixtures build
                // `new BaseTable(null, null)`, and BaseTable.encryption() is exactly `ops.encryption()`,
                // so without this stub the real method NPEs on the null TableOperations before the
                // plan is ever produced. Table.encryption() is abstract in Iceberg (no default), and a
                // catalog-backed table always has operations, so plaintext is the faithful stub here.
                nativeTable.encryption();
                result = PlaintextEncryptionManager.instance();
                minTimes = 0;
            }
        };

        new Expectations(metadata) {
            {
                metadata.getDb((ConnectContext) any, "iceberg_catalog_lineage", "iceberg_db");
                result = new Database(12345578, "iceberg_db");
                minTimes = 0;

                metadata.getTable((ConnectContext) any, "iceberg_catalog_lineage", "iceberg_db",
                        "iceberg_lineage_table");
                result = icebergTable;
                minTimes = 0;
            }
        };

        new MockUp<MetaUtils>() {
            @Mock
            public Database getDatabase(String catalogName, String tableName) {
                return new Database(12345578, "iceberg_db");
            }

            @Mock
            public com.starrocks.catalog.Table getSessionAwareTable(
                    ConnectContext context, Database database, TableName tableName) {
                return icebergTable;
            }
        };

        String sql = "insert into iceberg_catalog_lineage.iceberg_db.iceberg_lineage_table select 1, 2, 3, 4";
        InsertStmt insertStmt = (InsertStmt) SqlParser.parse(sql, connectContext.getSessionVariable().getSqlMode()).get(0);
        IcebergRewriteStmt rewriteStmt = new IcebergRewriteStmt(insertStmt, true, true, false);

        String actualRes = getInsertExecPlan(rewriteStmt, sql);
        Assertions.assertTrue(actualRes.contains(IcebergTable.ROW_ID), actualRes);
        Assertions.assertTrue(actualRes.contains(IcebergTable.LAST_UPDATED_SEQUENCE_NUMBER), actualRes);
        Assertions.assertFalse(actualRes.contains(IcebergTable.FILE_PATH), actualRes);
    }

    @Test
    public void testInsertIcebergStaticPartitionColumnInMiddle() throws Exception {
        Schema schema = new Schema(
                Types.NestedField.optional(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "dt", Types.DateType.get()),
                Types.NestedField.optional(3, "v", Types.LongType.get()));
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("dt").build();
        Column id = new Column("id", IntegerType.BIGINT);
        Column dt = new Column("dt", DateType.DATE);
        Column v = new Column("v", IntegerType.BIGINT);

        String plan = getIcebergStaticPartitionInsertExecPlan("iceberg_catalog_static_mid", "t_mid", 12345601L,
                schema, spec, Lists.newArrayList(id, dt, v), Lists.newArrayList(dt), Lists.newArrayList(1),
                "partition(dt='2026-07-02') values (101, 1001)");
        // The partition constant must land in the dt slot (middle of the schema), not be appended last.
        String expected = "PLAN FRAGMENT 0\n" +
                " OUTPUT EXPRS:1: column_0 | 3: expr | 2: column_1\n" +
                "  PARTITION: UNPARTITIONED\n" +
                "\n" +
                "  Iceberg TABLE SINK\n" +
                "    TABLE: 12345601\n" +
                "    TUPLE ID: 2\n" +
                "    RANDOM\n" +
                "\n" +
                "  1:Project\n" +
                "  |  <slot 1> : 1: column_0\n" +
                "  |  <slot 2> : 2: column_1\n" +
                "  |  <slot 3> : '2026-07-02'\n" +
                "  |  \n" +
                "  0:UNION\n" +
                "     constant exprs: \n" +
                "         101 | 1001\n";
        Assertions.assertEquals(expected, plan);
    }

    @Test
    public void testInsertIcebergStaticPartitionColumnInMiddleWithSelect() throws Exception {
        Schema schema = new Schema(
                Types.NestedField.optional(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "dt", Types.DateType.get()),
                Types.NestedField.optional(3, "v", Types.LongType.get()));
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("dt").build();
        Column id = new Column("id", IntegerType.BIGINT);
        Column dt = new Column("dt", DateType.DATE);
        Column v = new Column("v", IntegerType.BIGINT);

        String plan = getIcebergStaticPartitionInsertExecPlan("iceberg_catalog_static_mid_sel", "t_mid_sel",
                12345602L, schema, spec, Lists.newArrayList(id, dt, v), Lists.newArrayList(dt),
                Lists.newArrayList(1), "partition(dt='2026-07-02') select 101, 1001");
        // The partition constant must land in the dt slot (middle of the schema), not be appended last.
        String expected = "PLAN FRAGMENT 0\n" +
                " OUTPUT EXPRS:5: id | 4: expr | 6: v\n" +
                "  PARTITION: UNPARTITIONED\n" +
                "\n" +
                "  Iceberg TABLE SINK\n" +
                "    TABLE: 12345602\n" +
                "    TUPLE ID: 2\n" +
                "    RANDOM\n" +
                "\n" +
                "  1:Project\n" +
                "  |  <slot 4> : '2026-07-02'\n" +
                "  |  <slot 5> : 101\n" +
                "  |  <slot 6> : 1001\n" +
                "  |  \n" +
                "  0:UNION\n" +
                "     constant exprs: \n" +
                "         NULL\n";
        Assertions.assertEquals(expected, plan);
    }

    @Test
    public void testInsertIcebergStaticPartitionColumnAtLast() throws Exception {
        Schema schema = new Schema(
                Types.NestedField.optional(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "v", Types.LongType.get()),
                Types.NestedField.optional(3, "dt", Types.DateType.get()));
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("dt").build();
        Column id = new Column("id", IntegerType.BIGINT);
        Column v = new Column("v", IntegerType.BIGINT);
        Column dt = new Column("dt", DateType.DATE);

        String plan = getIcebergStaticPartitionInsertExecPlan("iceberg_catalog_static_last", "t_last",
                12345603L, schema, spec, Lists.newArrayList(id, v, dt), Lists.newArrayList(dt),
                Lists.newArrayList(2), "partition(dt='2026-07-02') values (101, 1001)");
        // Regression case: partition column at the last position keeps the constant appended last.
        String expected = "PLAN FRAGMENT 0\n" +
                " OUTPUT EXPRS:1: column_0 | 2: column_1 | 3: expr\n" +
                "  PARTITION: UNPARTITIONED\n" +
                "\n" +
                "  Iceberg TABLE SINK\n" +
                "    TABLE: 12345603\n" +
                "    TUPLE ID: 2\n" +
                "    RANDOM\n" +
                "\n" +
                "  1:Project\n" +
                "  |  <slot 1> : 1: column_0\n" +
                "  |  <slot 2> : 2: column_1\n" +
                "  |  <slot 3> : '2026-07-02'\n" +
                "  |  \n" +
                "  0:UNION\n" +
                "     constant exprs: \n" +
                "         101 | 1001\n";
        Assertions.assertEquals(expected, plan);
    }

    @Test
    public void testInsertIcebergWithGlobalShuffle() throws Exception {
        Schema icebergSchema = new Schema(
                Types.NestedField.required(1, "k1", Types.IntegerType.get()),
                Types.NestedField.required(2, "k2", Types.IntegerType.get())
        );
        PartitionSpec identitySpec = PartitionSpec.builderFor(icebergSchema).identity("k1").build();
        Column k1 = new Column("k1", IntegerType.INT);
        Column k2 = new Column("k2", IntegerType.INT);
        String actualRes = getIcebergInsertExecPlanWithGlobalShuffle(
                "iceberg_catalog_shuffle", "iceberg_table", 12345566, icebergSchema, identitySpec,
                Lists.newArrayList(k1, k2), Lists.newArrayList(k1), Arrays.asList(0), "select 1, 2 from t0");
        String expected = "PLAN FRAGMENT 0\n" +
                " OUTPUT EXPRS:6: k1 | 7: k2\n" +
                "  PARTITION: HASH_PARTITIONED: 6: k1\n" +
                "\n" +
                "  Iceberg TABLE SINK\n" +
                "    TABLE: 12345566\n" +
                "    TUPLE ID: 2\n" +
                "    RANDOM\n" +
                "\n" +
                "  2:EXCHANGE\n" +
                "\n" +
                "PLAN FRAGMENT 1\n" +
                " OUTPUT EXPRS:\n" +
                "  PARTITION: RANDOM\n" +
                "\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 02\n" +
                "    HASH_PARTITIONED: 6: k1\n" +
                "\n" +
                "  1:Project\n" +
                "  |  <slot 6> : 1\n" +
                "  |  <slot 7> : 2\n" +
                "  |  \n" +
                "  0:OlapScanNode\n" +
                "     TABLE: t0\n" +
                "     PREAGGREGATION: ON\n" +
                "     partitions=0/1\n" +
                "     rollup: t0\n" +
                "     tabletRatio=0/0\n" +
                "     tabletList=\n" +
                "     cardinality=1\n" +
                "     avgRowSize=9.0\n";
        Assertions.assertEquals(expected, actualRes);
        Assertions.assertFalse(actualRes.contains(FeConstants.ICEBERG_TRANSFORM_EXPRESSION_PREFIX),
                "Identity partition should shuffle on source column, but got:\n" + actualRes);
    }

    @Test
    public void testInsertIcebergWithGlobalShuffleTransformPartition() throws Exception {
        Schema icebergSchema = new Schema(
                Types.NestedField.required(1, "k1", Types.IntegerType.get()),
                Types.NestedField.required(2, "k2", Types.IntegerType.get())
        );
        PartitionSpec bucketSpec = PartitionSpec.builderFor(icebergSchema).bucket("k1", 10).build();
        Column k1 = new Column("k1", IntegerType.INT);
        Column k2 = new Column("k2", IntegerType.INT);
        String actualRes = getIcebergInsertExecPlanWithGlobalShuffle(
                "iceberg_catalog_transform", "iceberg_transform_table", 12345567, icebergSchema, bucketSpec,
                Lists.newArrayList(k1, k2), Lists.newArrayList(k1), Arrays.asList(0), "select v1, v2 from t0");
        assertHashPartitionedByExpression(actualRes, "__iceberg_transform_bucket");
    }

    @Test
    public void testInsertIcebergWithGlobalShuffleBucketTransformPartitionForTimestampWithZone() throws Exception {
        Schema icebergSchema = new Schema(
                Types.NestedField.required(1, "ts", Types.TimestampType.withZone()),
                Types.NestedField.required(2, "k2", Types.IntegerType.get())
        );
        PartitionSpec bucketSpec = PartitionSpec.builderFor(icebergSchema).bucket("ts", 10).build();
        Column ts = new Column("ts", DateType.DATETIME);
        Column k2 = new Column("k2", IntegerType.INT);
        String actualRes = getIcebergInsertExecPlanWithGlobalShuffle(
                "iceberg_catalog_transform_bucket_tz", "iceberg_bucket_tz_table", 12345577, icebergSchema, bucketSpec,
                Lists.newArrayList(ts, k2), Lists.newArrayList(ts), Arrays.asList(0),
                "select ts, id from iceberg_shuffle_src");
        assertHashPartitionedByExpression(actualRes, "__iceberg_transform_timestamptz_bucket");
        Assertions.assertFalse(actualRes.contains("__iceberg_transform_bucket("),
                "Timestamptz partition should not use NTZ bucket transform:\n" + actualRes);
    }

    @Test
    public void testInsertIcebergWithGlobalShuffleYearTransformPartition() throws Exception {
        Schema icebergSchema = new Schema(
                Types.NestedField.required(1, "ts", Types.DateType.get()),
                Types.NestedField.required(2, "k2", Types.IntegerType.get())
        );
        PartitionSpec yearSpec = PartitionSpec.builderFor(icebergSchema).year("ts").build();
        Column ts = new Column("ts", DateType.DATE);
        Column k2 = new Column("k2", IntegerType.INT);
        String actualRes = getIcebergInsertExecPlanWithGlobalShuffle(
                "iceberg_catalog_transform_year", "iceberg_year_table", 12345568, icebergSchema, yearSpec,
                Lists.newArrayList(ts, k2), Lists.newArrayList(ts), Arrays.asList(0),
                "select dt, id from iceberg_shuffle_src");
        assertHashPartitionedByExpression(actualRes, "__iceberg_transform_year");
    }

    @Test
    public void testInsertIcebergWithGlobalShuffleMonthTransformPartition() throws Exception {
        Schema icebergSchema = new Schema(
                Types.NestedField.required(1, "ts", Types.DateType.get()),
                Types.NestedField.required(2, "k2", Types.IntegerType.get())
        );
        PartitionSpec monthSpec = PartitionSpec.builderFor(icebergSchema).month("ts").build();
        Column ts = new Column("ts", DateType.DATE);
        Column k2 = new Column("k2", IntegerType.INT);
        String actualRes = getIcebergInsertExecPlanWithGlobalShuffle(
                "iceberg_catalog_transform_month", "iceberg_month_table", 12345569, icebergSchema, monthSpec,
                Lists.newArrayList(ts, k2), Lists.newArrayList(ts), Arrays.asList(0),
                "select dt, id from iceberg_shuffle_src");
        assertHashPartitionedByExpression(actualRes, "__iceberg_transform_month");
    }

    @Test
    public void testInsertIcebergWithGlobalShuffleDayTransformPartition() throws Exception {
        Schema icebergSchema = new Schema(
                Types.NestedField.required(1, "ts", Types.DateType.get()),
                Types.NestedField.required(2, "k2", Types.IntegerType.get())
        );
        PartitionSpec daySpec = PartitionSpec.builderFor(icebergSchema).day("ts").build();
        Column ts = new Column("ts", DateType.DATE);
        Column k2 = new Column("k2", IntegerType.INT);
        String actualRes = getIcebergInsertExecPlanWithGlobalShuffle(
                "iceberg_catalog_transform_day", "iceberg_day_table", 12345570, icebergSchema, daySpec,
                Lists.newArrayList(ts, k2), Lists.newArrayList(ts), Arrays.asList(0),
                "select dt, id from iceberg_shuffle_src");
        assertHashPartitionedByExpression(actualRes, "__iceberg_transform_day");
    }

    @Test
    public void testInsertIcebergWithGlobalShuffleHourTransformPartition() throws Exception {
        Schema icebergSchema = new Schema(
                Types.NestedField.required(1, "ts", Types.TimestampType.withoutZone()),
                Types.NestedField.required(2, "k2", Types.IntegerType.get())
        );
        PartitionSpec hourSpec = PartitionSpec.builderFor(icebergSchema).hour("ts").build();
        Column ts = new Column("ts", DateType.DATETIME);
        Column k2 = new Column("k2", IntegerType.INT);
        String actualRes = getIcebergInsertExecPlanWithGlobalShuffle(
                "iceberg_catalog_transform_hour", "iceberg_hour_table", 12345571, icebergSchema, hourSpec,
                Lists.newArrayList(ts, k2), Lists.newArrayList(ts), Arrays.asList(0),
                "select ts, id from iceberg_shuffle_src");
        assertHashPartitionedByExpression(actualRes, "__iceberg_transform_hour");
    }

    @Test
    public void testInsertIcebergWithGlobalShuffleYearTransformPartitionForTimestampWithZone() throws Exception {
        Schema icebergSchema = new Schema(
                Types.NestedField.required(1, "ts", Types.TimestampType.withZone()),
                Types.NestedField.required(2, "k2", Types.IntegerType.get())
        );
        PartitionSpec yearSpec = PartitionSpec.builderFor(icebergSchema).year("ts").build();
        Column ts = new Column("ts", DateType.DATETIME);
        Column k2 = new Column("k2", IntegerType.INT);
        String actualRes = getIcebergInsertExecPlanWithGlobalShuffle(
                "iceberg_catalog_transform_year_tz", "iceberg_year_tz_table", 12345573, icebergSchema, yearSpec,
                Lists.newArrayList(ts, k2), Lists.newArrayList(ts), Arrays.asList(0),
                "select ts, id from iceberg_shuffle_src");
        assertHashPartitionedByExpression(actualRes, "__iceberg_transform_timestamptz_year");
        Assertions.assertFalse(actualRes.contains("__iceberg_transform_year("),
                "Timestamptz partition should not use NTZ year transform:\n" + actualRes);
    }

    @Test
    public void testInsertIcebergWithGlobalShuffleMonthTransformPartitionForTimestampWithZone() throws Exception {
        Schema icebergSchema = new Schema(
                Types.NestedField.required(1, "ts", Types.TimestampType.withZone()),
                Types.NestedField.required(2, "k2", Types.IntegerType.get())
        );
        PartitionSpec monthSpec = PartitionSpec.builderFor(icebergSchema).month("ts").build();
        Column ts = new Column("ts", DateType.DATETIME);
        Column k2 = new Column("k2", IntegerType.INT);
        String actualRes = getIcebergInsertExecPlanWithGlobalShuffle(
                "iceberg_catalog_transform_month_tz", "iceberg_month_tz_table", 12345574, icebergSchema, monthSpec,
                Lists.newArrayList(ts, k2), Lists.newArrayList(ts), Arrays.asList(0),
                "select ts, id from iceberg_shuffle_src");
        assertHashPartitionedByExpression(actualRes, "__iceberg_transform_timestamptz_month");
        Assertions.assertFalse(actualRes.contains("__iceberg_transform_month("),
                "Timestamptz partition should not use NTZ month transform:\n" + actualRes);
    }

    @Test
    public void testInsertIcebergWithGlobalShuffleDayTransformPartitionForTimestampWithZone() throws Exception {
        Schema icebergSchema = new Schema(
                Types.NestedField.required(1, "ts", Types.TimestampType.withZone()),
                Types.NestedField.required(2, "k2", Types.IntegerType.get())
        );
        PartitionSpec daySpec = PartitionSpec.builderFor(icebergSchema).day("ts").build();
        Column ts = new Column("ts", DateType.DATETIME);
        Column k2 = new Column("k2", IntegerType.INT);
        String actualRes = getIcebergInsertExecPlanWithGlobalShuffle(
                "iceberg_catalog_transform_day_tz", "iceberg_day_tz_table", 12345575, icebergSchema, daySpec,
                Lists.newArrayList(ts, k2), Lists.newArrayList(ts), Arrays.asList(0),
                "select ts, id from iceberg_shuffle_src");
        assertHashPartitionedByExpression(actualRes, "__iceberg_transform_timestamptz_day");
        Assertions.assertFalse(actualRes.contains("__iceberg_transform_day("),
                "Timestamptz partition should not use NTZ day transform:\n" + actualRes);
    }

    @Test
    public void testInsertIcebergWithGlobalShuffleHourTransformPartitionForTimestampWithZone() throws Exception {
        Schema icebergSchema = new Schema(
                Types.NestedField.required(1, "ts", Types.TimestampType.withZone()),
                Types.NestedField.required(2, "k2", Types.IntegerType.get())
        );
        PartitionSpec hourSpec = PartitionSpec.builderFor(icebergSchema).hour("ts").build();
        Column ts = new Column("ts", DateType.DATETIME);
        Column k2 = new Column("k2", IntegerType.INT);
        String actualRes = getIcebergInsertExecPlanWithGlobalShuffle(
                "iceberg_catalog_transform_hour_tz", "iceberg_hour_tz_table", 12345576, icebergSchema, hourSpec,
                Lists.newArrayList(ts, k2), Lists.newArrayList(ts), Arrays.asList(0),
                "select ts, id from iceberg_shuffle_src");
        assertHashPartitionedByExpression(actualRes, "__iceberg_transform_timestamptz_hour");
        Assertions.assertFalse(actualRes.contains("__iceberg_transform_hour("),
                "Timestamptz partition should not use NTZ hour transform:\n" + actualRes);
    }

    @Test
    public void testInsertIcebergTimestamptzWriteDefaultUsesSessionTimezone() throws Exception {
        long utcMicros = ((Number) org.apache.iceberg.expressions.Literal.of("2026-01-01T10:00:00Z")
                .to(Types.TimestampType.withZone()).value()).longValue();
        Schema icebergSchema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional("ts_tz")
                        .withId(2)
                        .ofType(Types.TimestampType.withZone())
                        .withWriteDefault(org.apache.iceberg.expressions.Literal.of(utcMicros))
                        .build()
        );
        List<Column> fullSchema = com.starrocks.connector.iceberg.IcebergApiConverter.toFullSchemas(icebergSchema);
        Assertions.assertEquals("2026-01-01 10:00", fullSchema.get(1).getDefaultValue());

        String catalogName = "iceberg_catalog_tz_write_default";
        String tableName = "iceberg_tz_write_default_table";
        long tableId = 12345588L;
        String prevTz = connectContext.getSessionVariable().getTimeZone();
        connectContext.getSessionVariable().setTimeZone("Asia/Shanghai");
        try {
            String omittedPlan = getIcebergStaticPartitionInsertExecPlan(
                    catalogName, tableName, tableId, icebergSchema, PartitionSpec.unpartitioned(),
                    fullSchema, Lists.newArrayList(), Lists.newArrayList(), "(id) values (1)");
            Assertions.assertTrue(omittedPlan.contains("2026-01-01 18:00:00"),
                    "Omitted timestamptz write-default should be materialized in session timezone:\n" + omittedPlan);
            Assertions.assertFalse(omittedPlan.contains("2026-01-01 10:00"),
                    "Omitted timestamptz write-default must not stay in UTC wall clock:\n" + omittedPlan);

            String explicitDefaultPlan = getInsertExecPlan(String.format(
                    "explain insert into %s.iceberg_db.%s values (1, default)", catalogName, tableName));
            Assertions.assertTrue(explicitDefaultPlan.contains("2026-01-01 18:00:00"),
                    "Explicit DEFAULT on timestamptz should be materialized in session timezone:\n"
                            + explicitDefaultPlan);

            // Cached schema column default must stay session-independent (UTC string).
            Assertions.assertEquals("2026-01-01 10:00", fullSchema.get(1).getDefaultValue());
        } finally {
            connectContext.getSessionVariable().setTimeZone(prevTz);
        }
    }

    @Test
    public void testInsertIcebergWithGlobalShuffleTruncateTransformPartition() throws Exception {
        Schema icebergSchema = new Schema(
                Types.NestedField.required(1, "data", Types.StringType.get()),
                Types.NestedField.required(2, "k2", Types.IntegerType.get())
        );
        PartitionSpec truncateSpec = PartitionSpec.builderFor(icebergSchema).truncate("data", 5).build();
        Column data = new Column("data", StringType.STRING);
        Column k2 = new Column("k2", IntegerType.INT);
        String actualRes = getIcebergInsertExecPlanWithGlobalShuffle(
                "iceberg_catalog_transform_truncate", "iceberg_truncate_table", 12345572, icebergSchema, truncateSpec,
                Lists.newArrayList(data, k2), Lists.newArrayList(data), Arrays.asList(0),
                "select data, id from iceberg_shuffle_src");
        assertHashPartitionedByExpression(actualRes, "__iceberg_transform_truncate");
    }

    @Test
    public void testInsertHiveWithGlobalShuffle() throws Exception {
        Column c1 = new Column("c1", IntegerType.INT);
        Column p1 = new Column("p1", IntegerType.INT);
        String actualRes = getHiveInsertExecPlanWithGlobalShuffle(
                "hive_catalog_shuffle", "hive_table",
                Lists.newArrayList(c1, p1),
                Lists.newArrayList("p1"),
                "select 1, 2 from t0",
                ConnectorSinkShuffleMode.FORCE);
        // FORCE mode + partitioned hive ⇒ HASH_PARTITIONED by partition column p1
        Assertions.assertTrue(actualRes.contains("HASH_PARTITIONED:") && actualRes.contains("p1"),
                "Expected HASH_PARTITIONED by p1, got:\n" + actualRes);
        Assertions.assertTrue(actualRes.contains("Hive TABLE SINK"),
                "Expected Hive TABLE SINK, got:\n" + actualRes);
    }

    @Test
    public void testInsertHiveNeverModeNoShuffle() throws Exception {
        Column c1 = new Column("c1", IntegerType.INT);
        Column p1 = new Column("p1", IntegerType.INT);
        String actualRes = getHiveInsertExecPlanWithGlobalShuffle(
                "hive_catalog_never", "hive_table",
                Lists.newArrayList(c1, p1),
                Lists.newArrayList("p1"),
                "select 1, 2 from t0",
                ConnectorSinkShuffleMode.NEVER);
        // NEVER mode ⇒ no global shuffle, single fragment co-located with scan
        Assertions.assertFalse(actualRes.contains("HASH_PARTITIONED:"),
                "NEVER mode should not produce HASH_PARTITIONED, got:\n" + actualRes);
    }

    @Test
    public void testInsertHiveUnpartitionedNoShuffle() throws Exception {
        Column c1 = new Column("c1", IntegerType.INT);
        Column c2 = new Column("c2", IntegerType.INT);
        String actualRes = getHiveInsertExecPlanWithGlobalShuffle(
                "hive_catalog_unpart", "hive_table",
                Lists.newArrayList(c1, c2),
                Lists.newArrayList(),       // empty partition columns
                "select 1, 2 from t0",
                ConnectorSinkShuffleMode.FORCE);
        // Even with FORCE, no partition columns ⇒ no shuffle (hashing key would be empty)
        Assertions.assertFalse(actualRes.contains("HASH_PARTITIONED:"),
                "Unpartitioned hive should not produce HASH_PARTITIONED, got:\n" + actualRes);
    }

    @Test
    public void testInsertHiveAdaptiveHashSkewRebalanceToggleAndReusedAggGuard() throws Exception {
        Column c1 = new Column("c1", IntegerType.INT);
        Column c2 = new Column("c2", IntegerType.INT);
        boolean prevSkew = connectContext.getSessionVariable().isEnableConnectorSinkSkewRebalance();
        try {
            // 1) Default false -> keeps HASH_PARTITIONED.
            connectContext.getSessionVariable().setEnableConnectorSinkSkewRebalance(false);
            String disabledPlan = getHiveInsertExecPlanWithGlobalShuffle(
                    "hive_skew_disabled_cat", "hive_skew_tbl",
                    Lists.newArrayList(c1, c2), Lists.newArrayList("c2"),
                    "select v1, v2 from t0", ConnectorSinkShuffleMode.FORCE);
            Assertions.assertTrue(disabledPlan.contains("HASH_PARTITIONED:"), disabledPlan);
            Assertions.assertFalse(disabledPlan.contains("ADAPTIVE_HASH_PARTITIONED:"), disabledPlan);

            // 2) Enabled on dedicated sink shuffle -> rewrites to ADAPTIVE_HASH_PARTITIONED.
            connectContext.getSessionVariable().setEnableConnectorSinkSkewRebalance(true);
            String enabledPlan = getHiveInsertExecPlanWithGlobalShuffle(
                    "hive_skew_enabled_cat", "hive_skew_tbl",
                    Lists.newArrayList(c1, c2), Lists.newArrayList("c2"),
                    "select v1, v2 from t0", ConnectorSinkShuffleMode.FORCE);
            Assertions.assertTrue(enabledPlan.contains("ADAPTIVE_HASH_PARTITIONED:"), enabledPlan);
            Assertions.assertFalse(enabledPlan.contains("HASH_PARTITIONED: 6:"), enabledPlan);

            // 3) Reused Exchange feeding an upstream 2-phase GROUP BY on the partition column in the sink fragment
            //    MUST NOT be rewritten to ADAPTIVE_HASH_PARTITIONED.
            boolean prevRunningUt = FeConstants.runningUnitTest;
            FeConstants.runningUnitTest = true;
            try {
                String aggReusedPlan = getHiveInsertExecPlanWithGlobalShuffle(
                        "hive_skew_agg_cat", "hive_skew_tbl",
                        Lists.newArrayList(c1, c2), Lists.newArrayList("c2"),
                        "select cast(count(t1d) as int), t1c from test_all_type group by t1c",
                        ConnectorSinkShuffleMode.FORCE);
                Assertions.assertTrue(aggReusedPlan.contains("AGGREGATE (merge finalize)"),
                        "Expected 2-phase aggregation reusing sink exchange, got:\n" + aggReusedPlan);
                Assertions.assertTrue(aggReusedPlan.contains("HASH_PARTITIONED:"),
                        "Expected HASH_PARTITIONED for agg-reused exchange, got:\n" + aggReusedPlan);
                Assertions.assertFalse(aggReusedPlan.contains("ADAPTIVE_HASH_PARTITIONED:"),
                        "Exchange reused by AggregationNode must stay HASH_PARTITIONED, got:\n" + aggReusedPlan);
            } finally {
                FeConstants.runningUnitTest = prevRunningUt;
            }
        } finally {
            connectContext.getSessionVariable().setEnableConnectorSinkSkewRebalance(prevSkew);
        }
    }

    @Test
    public void testInsertIcebergAdaptiveHashSkewRebalanceIdentityAndTransform() throws Exception {
        boolean prevSkew = connectContext.getSessionVariable().isEnableConnectorSinkSkewRebalance();
        try {
            connectContext.getSessionVariable().setEnableConnectorSinkSkewRebalance(true);

            // 1) Identity partition -> ADAPTIVE_HASH_PARTITIONED on partition column.
            Schema idSchema = new Schema(
                    Types.NestedField.required(1, "k1", Types.IntegerType.get()),
                    Types.NestedField.required(2, "k2", Types.IntegerType.get()));
            PartitionSpec idSpec = PartitionSpec.builderFor(idSchema).identity("k1").build();
            Column k1 = new Column("k1", IntegerType.INT);
            Column k2 = new Column("k2", IntegerType.INT);
            String identityPlan = getIcebergInsertExecPlanWithGlobalShuffle(
                    "iceberg_skew_id_cat", "iceberg_skew_id_tbl", 12345611, idSchema, idSpec,
                    Lists.newArrayList(k1, k2), Lists.newArrayList(k1), Arrays.asList(0),
                    "select v1, v2 from t0");
            Assertions.assertTrue(identityPlan.contains("ADAPTIVE_HASH_PARTITIONED:"), identityPlan);

            // 2) Bucket transform partition (with ProjectNode wrapping ExchangeNode) -> ADAPTIVE_HASH_PARTITIONED.
            PartitionSpec bucketSpec = PartitionSpec.builderFor(idSchema).bucket("k1", 10).build();
            String transformPlan = getIcebergInsertExecPlanWithGlobalShuffle(
                    "iceberg_skew_bucket_cat", "iceberg_skew_bucket_tbl", 12345612, idSchema, bucketSpec,
                    Lists.newArrayList(k1, k2), Lists.newArrayList(k1), Arrays.asList(0),
                    "select v1, v2 from t0");
            Assertions.assertTrue(transformPlan.contains("ADAPTIVE_HASH_PARTITIONED:"), transformPlan);
        } finally {
            connectContext.getSessionVariable().setEnableConnectorSinkSkewRebalance(prevSkew);
        }
    }

    private String getHiveInsertExecPlanWithGlobalShuffle(String catalogName, String tableName,
                                                          List<Column> fullSchema,
                                                          List<String> partitionColumnNames,
                                                          String selectSql,
                                                          ConnectorSinkShuffleMode mode) throws Exception {
        String createHiveCatalogStmt = String.format(
                "create external catalog %s properties (\"type\"=\"hive\", " +
                        "\"hive.metastore.uris\"=\"thrift://hms:9083\")", catalogName);
        starRocksAssert.withCatalog(createHiveCatalogStmt);

        List<String> dataColumnNames = fullSchema.stream()
                .map(Column::getName)
                .filter(n -> !partitionColumnNames.contains(n))
                .collect(java.util.stream.Collectors.toList());

        HiveTable hiveTable = HiveTable.builder()
                .setId(com.starrocks.connector.ConnectorTableId.CONNECTOR_ID_GENERATOR.getNextId().asLong())
                .setTableName(tableName)
                .setCatalogName(catalogName)
                .setResourceName(com.starrocks.server.CatalogMgr.ResourceMappingCatalog
                        .toResourceName(catalogName, "hive"))
                .setHiveDbName("hive_db")
                .setHiveTableName(tableName)
                .setPartitionColumnNames(partitionColumnNames)
                .setDataColumnNames(dataColumnNames)
                .setFullSchema(fullSchema)
                .setTableLocation("hdfs://fake_location/" + tableName)
                .setProperties(new HashMap<>())
                .setStorageFormat(com.starrocks.connector.hive.HiveStorageFormat.PARQUET)
                .setCreateTime(System.currentTimeMillis())
                .build();

        MetadataMgr metadata = starRocksAssert.getCtx().getGlobalStateMgr().getMetadataMgr();
        long tableId = hiveTable.getId();
        new Expectations(metadata) {
            {
                metadata.getDb((ConnectContext) any, catalogName, "hive_db");
                result = new Database(tableId, "hive_db");
                minTimes = 0;

                metadata.getTable((ConnectContext) any, catalogName, "hive_db", tableName);
                result = hiveTable;
                minTimes = 0;
            }
        };

        new MockUp<SessionVariable>() {
            @Mock
            public ConnectorSinkShuffleMode getConnectorSinkShuffleMode() {
                return mode;
            }
        };

        new MockUp<MetaUtils>() {
            @Mock
            public Database getDatabase(String currentCatalogName, String dbName) {
                return new Database(tableId, "hive_db");
            }

            @Mock
            public com.starrocks.catalog.Table getSessionAwareTable(
                    ConnectContext context, Database database, TableName currentTableName) {
                return hiveTable;
            }
        };

        boolean enableMaterializedViewRewrite =
                connectContext.getSessionVariable().isEnableMaterializedViewRewrite();
        connectContext.getSessionVariable().setEnableMaterializedViewRewrite(false);
        try {
            return getInsertExecPlan(String.format(
                    "explain insert into %s.hive_db.%s %s", catalogName, tableName, selectSql));
        } finally {
            connectContext.getSessionVariable().setEnableMaterializedViewRewrite(enableMaterializedViewRewrite);
        }
    }

    private String getIcebergInsertExecPlanWithGlobalShuffle(String catalogName, String tableName, long tableId,
                                                             Schema icebergSchema, PartitionSpec partitionSpec,
                                                             List<Column> fullSchema, List<Column> partitionColumns,
                                                             List<Integer> partitionColumnIndexes, String selectSql)
            throws Exception {
        String createIcebergCatalogStmt = String.format(
                "create external catalog %s properties (\"type\"=\"iceberg\", " +
                        "\"hive.metastore.uris\"=\"thrift://hms:9083\", \"iceberg.catalog.type\"=\"hive\")",
                catalogName);
        starRocksAssert.withCatalog(createIcebergCatalogStmt);
        MetadataMgr metadata = starRocksAssert.getCtx().getGlobalStateMgr().getMetadataMgr();

        Table nativeTable = new BaseTable(null, null);
        IcebergTable.Builder builder = IcebergTable.builder();
        builder.setCatalogName(catalogName);
        builder.setCatalogDBName("iceberg_db");
        builder.setCatalogTableName(tableName);
        builder.setSrTableName(tableName);
        builder.setFullSchema(fullSchema);
        builder.setNativeTable(nativeTable);
        IcebergTable icebergTable = builder.build();

        new Expectations(icebergTable) {
            {
                icebergTable.getUUID();
                result = tableId;
                minTimes = 0;

                icebergTable.isUnPartitioned();
                result = false;
                minTimes = 0;

                icebergTable.getPartitionColumns();
                result = partitionColumns;
                minTimes = 0;

                icebergTable.partitionColumnIndexes();
                result = partitionColumnIndexes;
                minTimes = 0;
            }
        };

        new Expectations(nativeTable) {
            {
                nativeTable.sortOrder();
                result = SortOrder.unsorted();
                minTimes = 0;

                nativeTable.location();
                result = "hdfs://fake_location";
                minTimes = 0;

                nativeTable.properties();
                result = new HashMap<String, String>();
                minTimes = 0;

                nativeTable.io();
                result = new HadoopFileIO();
                minTimes = 0;

                nativeTable.spec();
                result = partitionSpec;
                minTimes = 0;

                nativeTable.schema();
                result = icebergSchema;
                minTimes = 0;
                // IcebergTableSink's constructor calls nativeTable.encryption() to decide whether to
                // signal Parquet Modular Encryption to the BE. These fixtures build
                // `new BaseTable(null, null)`, and BaseTable.encryption() is exactly `ops.encryption()`,
                // so without this stub the real method NPEs on the null TableOperations before the
                // plan is ever produced. Table.encryption() is abstract in Iceberg (no default), and a
                // catalog-backed table always has operations, so plaintext is the faithful stub here.
                nativeTable.encryption();
                result = PlaintextEncryptionManager.instance();
                minTimes = 0;
            }
        };

        new Expectations(metadata) {
            {
                metadata.getDb((ConnectContext) any, catalogName, "iceberg_db");
                result = new Database(tableId, "iceberg_db");
                minTimes = 0;

                metadata.getTable((ConnectContext) any, catalogName, "iceberg_db", tableName);
                result = icebergTable;
                minTimes = 0;
            }
        };

        new MockUp<SessionVariable>() {
            @Mock
            public ConnectorSinkShuffleMode getConnectorSinkShuffleMode() {
                return ConnectorSinkShuffleMode.FORCE;
            }
        };

        new MockUp<MetaUtils>() {
            @Mock
            public Database getDatabase(String currentCatalogName, String dbName) {
                return new Database(tableId, "iceberg_db");
            }

            @Mock
            public com.starrocks.catalog.Table getSessionAwareTable(
                    ConnectContext context, Database database, TableName currentTableName) {
                return icebergTable;
            }
        };

        boolean enableMaterializedViewRewrite =
                connectContext.getSessionVariable().isEnableMaterializedViewRewrite();
        connectContext.getSessionVariable().setEnableMaterializedViewRewrite(false);
        try {
            return getInsertExecPlan(String.format(
                    "explain insert into %s.iceberg_db.%s %s", catalogName, tableName, selectSql));
        } finally {
            connectContext.getSessionVariable().setEnableMaterializedViewRewrite(enableMaterializedViewRewrite);
        }
    }

    private String getIcebergStaticPartitionInsertExecPlan(String catalogName, String tableName, long tableId,
                                                           Schema icebergSchema, PartitionSpec partitionSpec,
                                                           List<Column> fullSchema, List<Column> partitionColumns,
                                                           List<Integer> partitionColumnIndexes, String insertSuffix)
            throws Exception {
        String createIcebergCatalogStmt = String.format(
                "create external catalog %s properties (\"type\"=\"iceberg\", " +
                        "\"hive.metastore.uris\"=\"thrift://hms:9083\", \"iceberg.catalog.type\"=\"hive\")",
                catalogName);
        starRocksAssert.withCatalog(createIcebergCatalogStmt);
        MetadataMgr metadata = starRocksAssert.getCtx().getGlobalStateMgr().getMetadataMgr();

        Table nativeTable = new BaseTable(null, null);
        IcebergTable.Builder builder = IcebergTable.builder();
        builder.setCatalogName(catalogName);
        builder.setCatalogDBName("iceberg_db");
        builder.setCatalogTableName(tableName);
        builder.setSrTableName(tableName);
        builder.setFullSchema(fullSchema);
        builder.setNativeTable(nativeTable);
        IcebergTable icebergTable = builder.build();

        new Expectations(icebergTable) {
            {
                icebergTable.getUUID();
                result = tableId;
                minTimes = 0;

                icebergTable.isUnPartitioned();
                result = false;
                minTimes = 0;

                icebergTable.getPartitionColumns();
                result = partitionColumns;
                minTimes = 0;

                icebergTable.partitionColumnIndexes();
                result = partitionColumnIndexes;
                minTimes = 0;
            }
        };

        new Expectations(nativeTable) {
            {
                nativeTable.sortOrder();
                result = SortOrder.unsorted();
                minTimes = 0;

                nativeTable.location();
                result = "hdfs://fake_location";
                minTimes = 0;

                nativeTable.properties();
                result = new HashMap<String, String>();
                minTimes = 0;

                nativeTable.io();
                result = new HadoopFileIO();
                minTimes = 0;

                nativeTable.spec();
                result = partitionSpec;
                minTimes = 0;

                nativeTable.schema();
                result = icebergSchema;
                minTimes = 0;

                // IcebergTableSink's constructor calls nativeTable.encryption(); BaseTable(null, null)
                // would NPE on its null TableOperations, so stub the plaintext manager.
                nativeTable.encryption();
                result = PlaintextEncryptionManager.instance();
                minTimes = 0;
            }
        };

        new Expectations(metadata) {
            {
                metadata.getDb((ConnectContext) any, catalogName, "iceberg_db");
                result = new Database(tableId, "iceberg_db");
                minTimes = 0;

                metadata.getTable((ConnectContext) any, catalogName, "iceberg_db", tableName);
                result = icebergTable;
                minTimes = 0;
            }
        };

        new MockUp<MetaUtils>() {
            @Mock
            public Database getDatabase(String currentCatalogName, String dbName) {
                return new Database(tableId, "iceberg_db");
            }

            @Mock
            public com.starrocks.catalog.Table getSessionAwareTable(
                    ConnectContext context, Database database, TableName currentTableName) {
                return icebergTable;
            }
        };

        return getInsertExecPlan(String.format(
                "explain insert into %s.iceberg_db.%s %s", catalogName, tableName, insertSuffix));
    }

    private void assertHashPartitionedByExpression(String actualRes, String expectedExpr) {
        Assertions.assertTrue(actualRes.contains(expectedExpr),
                "Expected shuffle expression " + expectedExpr + " but got:\n" + actualRes);
        Pattern distributionPattern = Pattern.compile(
                "HASH_PARTITIONED:[^\\n]*" + Pattern.quote(expectedExpr));
        Assertions.assertTrue(distributionPattern.matcher(actualRes).find(),
                "Expected HASH_PARTITIONED on " + expectedExpr + " but got:\n" + actualRes);
    }

    @Test
    public void insertToSql() {
        String sql = "insert into test_all_type_partition_by_date " +
                "partition(p1992) (t1a, id_date) SELECT `t1a`, `id_date` FROM `test_all_type_partition_by_date` ";
        var stmts = SqlParser.parse(sql, new SessionVariable());
        Assertions.assertEquals(1, stmts.size());

        // verify generated SQL
        String genSql = AstToSQLBuilder.toSQL(stmts.get(0));
        Assertions.assertEquals("INSERT INTO `test_all_type_partition_by_date` " +
                "PARTITION (p1992) (`t1a`,`id_date`) " +
                "SELECT `t1a`, `id_date`\n" +
                "FROM `test_all_type_partition_by_date`", genSql);

        // parse it again
        var stmts2 = SqlParser.parse(genSql, new SessionVariable());
        Assertions.assertEquals(genSql, AstToSQLBuilder.toSQL(stmts2.get(0)));
    }

    @Test
    public void testInsertNotExistTable() {
        try {
            getInsertExecPlan("insert into not_exist_table values (1)");
        } catch (Exception e) {
            Assertions.assertTrue(e.getMessage().contains("Table not_exist_table is not found"));
        }
    }

    @Test
    public void testInsertFiles() throws Exception {
        String actual = getInsertExecPlan("insert into files " +
                "(\"path\" = \"hdfs://127.0.0.1:9000/files/\", \"format\"=\"parquet\", \"compression\" = \"uncompressed\") " +
                "select 1 as k1");
        String expected = "PLAN FRAGMENT 0\n" +
                " OUTPUT EXPRS:2: expr\n" +
                "  PARTITION: RANDOM\n" +
                "\n" +
                "  TABLE FUNCTION TABLE SINK\n" +
                "    PATH: hdfs://127.0.0.1:9000/files/\n" +
                "    FORMAT: parquet\n" +
                "    PARTITION BY: []\n" +
                "    SINGLE: false\n" +
                "    RANDOM\n" +
                "\n" +
                "  2:EXCHANGE\n" +
                "\n" +
                "PLAN FRAGMENT 1\n" +
                " OUTPUT EXPRS:\n" +
                "  PARTITION: UNPARTITIONED\n" +
                "\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 02\n" +
                "    RANDOM\n" +
                "\n" +
                "  1:Project\n" +
                "  |  <slot 2> : 1\n" +
                "  |  \n" +
                "  0:UNION\n" +
                "     constant exprs: \n" +
                "         NULL\n";
        Assertions.assertEquals(expected, actual);
    }

    @Test
    public void testInsertFilesWithSingle() throws Exception {
        String actual = getInsertExecPlan("insert into files " +
                "(\"path\" = \"hdfs://127.0.0.1:9000/files/\", \"format\"=\"parquet\", \"compression\" = \"uncompressed\"," +
                " \"single\" = \"true\") " +
                "select 1 as k1, 2 as k2");
        String expected = "PLAN FRAGMENT 0\n" +
                " OUTPUT EXPRS:2: expr | 3: expr\n" +
                "  PARTITION: UNPARTITIONED\n" +
                "\n" +
                "  TABLE FUNCTION TABLE SINK\n" +
                "    PATH: hdfs://127.0.0.1:9000/files/\n" +
                "    FORMAT: parquet\n" +
                "    PARTITION BY: []\n" +
                "    SINGLE: true\n" +
                "    RANDOM\n" +
                "\n" +
                "  1:Project\n" +
                "  |  <slot 2> : 1\n" +
                "  |  <slot 3> : 2\n" +
                "  |  \n" +
                "  0:UNION\n" +
                "     constant exprs: \n" +
                "         NULL\n";
        Assertions.assertEquals(expected, actual);
    }

    @Test
    public void testInsertFilesCsvWithDuplicateColumnNames() throws Exception {
        String actual = getInsertExecPlan("insert into files " +
                "(\"path\" = \"hdfs://127.0.0.1:9000/files/\", \"format\" = \"csv\", \"partition_by\" = \"V2\") " +
                "select a.v1, a.v2, b.v1 from t0 a join t0 b on a.v1 = b.v1");
        Assertions.assertTrue(actual.contains(" OUTPUT EXPRS:1: v1 | 2: v2 | 4: v1\n"), actual);
        Assertions.assertTrue(actual.contains("    PARTITION BY: [v2]\n"), actual);
        Assertions.assertTrue(actual.contains("  PARTITION: HASH_PARTITIONED: 2: v2\n"), actual);
    }

    @Test
    public void testInsertFilesWithPartition() throws Exception {
        String actual = getInsertExecPlan("insert into files " +
                "(\"path\" = \"hdfs://127.0.0.1:9000/files/\", \"format\"=\"parquet\", \"compression\" = \"uncompressed\"," +
                " \"partition_by\" = \"v1\") " +
                "select v1, v2 from t0");
        String expected = "PLAN FRAGMENT 0\n" +
                " OUTPUT EXPRS:1: v1 | 2: v2\n" +
                "  PARTITION: HASH_PARTITIONED: 1: v1\n" +
                "\n" +
                "  TABLE FUNCTION TABLE SINK\n" +
                "    PATH: hdfs://127.0.0.1:9000/files/\n" +
                "    FORMAT: parquet\n" +
                "    PARTITION BY: [v1]\n" +
                "    SINGLE: false\n" +
                "    RANDOM\n" +
                "\n" +
                "  1:EXCHANGE\n" +
                "\n" +
                "PLAN FRAGMENT 1\n" +
                " OUTPUT EXPRS:\n" +
                "  PARTITION: RANDOM\n" +
                "\n" +
                "  STREAM DATA SINK\n" +
                "    EXCHANGE ID: 01\n" +
                "    HASH_PARTITIONED: 1: v1\n" +
                "\n" +
                "  0:OlapScanNode\n" +
                "     TABLE: t0\n" +
                "     PREAGGREGATION: ON\n" +
                "     partitions=0/1\n" +
                "     rollup: t0\n" +
                "     tabletRatio=0/0\n" +
                "     tabletList=\n" +
                "     cardinality=1\n" +
                "     avgRowSize=2.0\n";
        Assertions.assertEquals(expected, actual);
    }

    public static boolean hasUnixTimestamp(String plan) {
        Pattern pattern = Pattern.compile("<slot 3>\\s*:\\s*'\\d{4}-\\d{2}-\\d{2} \\d{2}:\\d{2}:\\d{2}\\'");
        Matcher matcher = pattern.matcher(plan);
        return matcher.find();
    }

    public static boolean hasMicroseconds(String plan) {
        Pattern pattern = Pattern.compile("<slot 2>\\s*:\\s*'\\d{4}-\\d{2}-\\d{2} \\d{2}:\\d{2}:\\d{2}\\.\\d{6}'");
        Matcher matcher = pattern.matcher(plan);
        return matcher.find();
    }

    @Test
    public void testInsertCurrentTimestamp_DefaultValue() throws Exception {
        String sql = "CREATE TABLE `test_create_default_current_timestamp` (\n" +
                "    k1 int,\n" +
                "    ts datetime NOT NULL DEFAULT CURRENT_TIMESTAMP\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`k1`)\n" +
                "COMMENT \"OLAP\"\n" +
                "DISTRIBUTED BY HASH(`k1`) BUCKETS 2\n" +
                "PROPERTIES (\n" +
                "    \"replication_num\" = \"1\",\n" +
                "    \"in_memory\" = \"false\"\n" +
                ");";
        starRocksAssert.withTable(sql);
        String explainString = getInsertExecPlan("insert into test_create_default_current_timestamp(k1) values(1)");
        Assertions.assertTrue(hasUnixTimestamp(explainString));
    }

    @Test
    public void testInsertCurrentTimestamp6_DefaultValue() throws Exception {
        String sql = "CREATE TABLE `test_create_default_current_timestamp_6` (\n" +
                "    k1 int,\n" +
                "    ts datetime NOT NULL DEFAULT CURRENT_TIMESTAMP(6)\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`k1`)\n" +
                "COMMENT \"OLAP\"\n" +
                "DISTRIBUTED BY HASH(`k1`) BUCKETS 2\n" +
                "PROPERTIES (\n" +
                "    \"replication_num\" = \"1\",\n" +
                "    \"in_memory\" = \"false\"\n" +
                ");";
        starRocksAssert.withTable(sql);
        String explainString = getInsertExecPlan("insert into test_create_default_current_timestamp_6(k1) values(1)");
        Assertions.assertTrue(hasMicroseconds(explainString));
    }

    @Test
    public void testInsertConditionalUpdate() throws Exception {
        starRocksAssert.withTable("CREATE TABLE `tc` (\n" +
                "  `v1` bigint COMMENT \"\",\n" +
                "  `v2` bigint COMMENT \"\",\n" +
                "  `v3` bigint NULL\n" +
                ") ENGINE=OLAP\n" +
                "PRIMARY KEY(`v1`, `v2`)\n" +
                "DISTRIBUTED BY HASH(`v1`) BUCKETS 3\n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\",\n" +
                "\"in_memory\" = \"false\"\n" +
                ");");
        DataSink sink = getDataSink("INSERT INTO tc properties(\"" + MERGE_CONDITION + "\" = \"v3\") select 1,2,3");
        Assertions.assertInstanceOf(OlapTableSink.class, sink);
        TDataSink tDataSink = ((OlapTableSink) sink).toThrift();
        String mergeCondition = tDataSink.getOlap_table_sink().getMerge_condition();
        Assertions.assertEquals("v3", mergeCondition);

        try {
            getDataSink("INSERT INTO tc properties (\"" + MERGE_CONDITION + "\" = \"v4\") select 1,2,3");
            Assertions.fail("Conditional update use nonexistent column.");
        } catch (SemanticException e) {
            // ignore.
        }
    }

    @Test
    public void testColumnSubsetInsertOnEmptyPartitionsIsPlainInsert() throws Exception {
        starRocksAssert.withTable("CREATE TABLE tpk_defaults (\n" +
                "  pk bigint NOT NULL,\n" +
                "  v1 int NOT NULL DEFAULT \"0\",\n" +
                "  v2 varchar(16) NULL\n" +
                ") PRIMARY KEY(pk) DISTRIBUTED BY HASH(pk) BUCKETS 1\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");
        starRocksAssert.withTable("CREATE TABLE tpk_strict (\n" +
                "  pk bigint NOT NULL,\n" +
                "  v1 int NOT NULL,\n" +
                "  v2 int NOT NULL\n" +
                ") PRIMARY KEY(pk) DISTRIBUTED BY HASH(pk) BUCKETS 1\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getDb(connectContext.getDatabase()).getTable("tpk_defaults");
        PhysicalPartition partition = table.getPartitions().iterator().next().getDefaultPhysicalPartition();
        Assertions.assertEquals(PhysicalPartition.PARTITION_INIT_VERSION + 1, partition.getNextVersion());
        String sql = "insert into tpk_defaults (pk, v1) values (1, 2)";

        // No transaction has ever committed to the partition: a plain insert, not a partial update.
        ExecPlan plan = getExecPlan(sql);
        Assertions.assertTrue(plan.isPlainInsertOnEmptyPartitions());
        Assertions.assertEquals(TPartialUpdateMode.UNKNOWN_MODE,
                ((OlapTableSink) plan.getFragments().get(0).getSink()).getPartialUpdateMode());

        // A missing NOT NULL column without a default cannot be filled: stays a partial update.
        plan = getExecPlan("insert into tpk_strict (pk, v1) values (1, 2)");
        Assertions.assertFalse(plan.isPlainInsertOnEmptyPartitions());
        Assertions.assertNotEquals(TPartialUpdateMode.UNKNOWN_MODE,
                ((OlapTableSink) plan.getFragments().get(0).getSink()).getPartialUpdateMode());

        // Once any transaction has committed to the partition, back to a partial update.
        partition.setNextVersion(PhysicalPartition.PARTITION_INIT_VERSION + 2);
        try {
            plan = getExecPlan(sql);
            Assertions.assertFalse(plan.isPlainInsertOnEmptyPartitions());
            Assertions.assertNotEquals(TPartialUpdateMode.UNKNOWN_MODE,
                    ((OlapTableSink) plan.getFragments().get(0).getSink()).getPartialUpdateMode());
        } finally {
            partition.setNextVersion(PhysicalPartition.PARTITION_INIT_VERSION + 1);
        }

        // Inside an explicit transaction the shortcut is off: an earlier statement of the same
        // transaction may already have written rows that the partition version cannot show yet.
        TransactionStmtExecutor.beginStmt(connectContext, new BeginStmt(NodePosition.ZERO));
        try {
            Assertions.assertNotEquals(0, connectContext.getTxnId());
            plan = getExecPlan(sql);
            Assertions.assertFalse(plan.isPlainInsertOnEmptyPartitions());
        } finally {
            TransactionStmtExecutor.rollbackStmt(connectContext, new RollbackStmt(NodePosition.ZERO));
        }
        Assertions.assertEquals(0, connectContext.getTxnId());

        // The decision belongs to the plan, not the statement: planning the same statement again after
        // the partition advanced must not inherit an earlier attempt's decision.
        plan = getExecPlan(sql);
        Assertions.assertTrue(plan.isPlainInsertOnEmptyPartitions());

        // INSERT OVERWRITE never takes the shortcut.
        plan = getExecPlan("insert overwrite tpk_defaults (pk, v1) values (1, 2)");
        Assertions.assertFalse(plan.isPlainInsertOnEmptyPartitions());
        // Nor the statement the overwrite job runs: InsertOverwriteJobRunner.prepareInsert clears the
        // overwrite flag and marks the statement as coming from an overwrite before planning it again
        // onto the temporary partitions it just created, which are at the initial version.
        InsertStmt fromOverwrite = (InsertStmt) SqlParser.parseSingleStatement(
                "insert overwrite tpk_defaults (pk, v1) values (1, 2)", connectContext.getSessionVariable().getSqlMode());
        fromOverwrite.setOverwrite(false);
        fromOverwrite.setIsFromOverwrite(true);
        connectContext.setQueryId(UUIDUtil.genUUID());
        connectContext.setExecutionId(UUIDUtil.toTUniqueId(connectContext.getQueryId()));
        plan = StatementPlanner.plan(fromOverwrite, connectContext);
        Assertions.assertFalse(plan.isPlainInsertOnEmptyPartitions());

        // A missing auto increment column is left to the partial update path.
        starRocksAssert.withTable("CREATE TABLE tpk_autoinc (\n" +
                "  pk bigint NOT NULL,\n" +
                "  id bigint AUTO_INCREMENT,\n" +
                "  v1 int NULL\n" +
                ") PRIMARY KEY(pk) DISTRIBUTED BY HASH(pk) BUCKETS 1\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");
        plan = getExecPlan("insert into tpk_autoinc (pk, v1) values (1, 2)");
        Assertions.assertFalse(plan.isPlainInsertOnEmptyPartitions());
        Assertions.assertNotEquals(TPartialUpdateMode.UNKNOWN_MODE,
                ((OlapTableSink) plan.getFragments().get(0).getSink()).getPartialUpdateMode());
        assertContains(getInsertExecPlan("insert into tpk_autoinc values (1, default, 2)"), "1 | NULL | 2");
        SemanticException nullError = Assertions.assertThrows(SemanticException.class,
                () -> getInsertExecPlan("insert into tpk_autoinc values (1, null, 2)"));
        assertContains(nullError.getMessage(),
                " `NULL` value is not supported for an AUTO_INCREMENT column: id You can use `default` for an" +
                        " AUTO INCREMENT column");

        // An automatic-partition table with no partition yet: nothing has ever been committed to it, the
        // partitions this load creates start at the initial version and the commit check covers them.
        starRocksAssert.withTable("CREATE TABLE tpk_autopart (\n" +
                "  pk bigint NOT NULL,\n" +
                "  dt date NOT NULL,\n" +
                "  v1 int NULL\n" +
                ") PRIMARY KEY(pk, dt) PARTITION BY date_trunc('day', dt)\n" +
                "DISTRIBUTED BY HASH(pk) BUCKETS 1\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");
        plan = getExecPlan("insert into tpk_autopart (pk, dt) values (1, '2026-10-15')");
        Assertions.assertTrue(plan.isPlainInsertOnEmptyPartitions());
    }

    @Test
    public void testConnectorSinkSpillDisablesRuntimeAdaptiveDop() throws Exception {
        String query = "select t0.v1, count(*) from t1 cross join t0 group by t0.v1";
        SessionVariable original = connectContext.getSessionVariable();
        SessionVariable sv = (SessionVariable) original.clone();
        connectContext.setSessionVariable(sv);
        try {
            sv.setEnableRuntimeAdaptiveDop(true);
            sv.setEnableSpill(false);
            // the query alone gets runtime adaptive DOP
            ExecPlan plan = getExecPlan(query);
            Assertions.assertTrue(plan.getFragments().stream().anyMatch(PlanFragment::isUseRuntimeAdaptiveDop));

            // a connector sink turns spill on (enable_connector_sink_spill, on by default) before planning, so none of
            // the fragments uses adaptive DOP
            plan = getExecPlan("insert into files (\"path\" = \"hdfs://127.0.0.1:9000/files/\", " +
                    "\"format\"=\"parquet\", \"compression\" = \"uncompressed\") " + query);
            Assertions.assertTrue(plan.getFragments().stream().noneMatch(PlanFragment::isUseRuntimeAdaptiveDop));
        } finally {
            connectContext.setSessionVariable(original);
        }
    }

    @Test
    public void testInsertTranslatesInDefinitionContext() throws Exception {
        starRocksAssert.withTable("CREATE TABLE insert_sync_mv_decimal (k INT, d DECIMAL(18,4)) DUPLICATE KEY(k) "
                + "DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW insert_sync_mv_decimal_mv AS "
                + "SELECT k, d * d * d * d AS x FROM insert_sync_mv_decimal WHERE d * d * d * d > 1");
        SessionVariable variables = connectContext.getSessionVariable();
        boolean decimalOverflowToDouble = variables.isDecimalOverflowToDouble();
        try {
            variables.setDecimalOverflowToDouble(true);
            ExecPlan plan = UtFrameUtils.getPlanAndFragment(connectContext,
                    "INSERT INTO insert_sync_mv_decimal SELECT k, d FROM insert_sync_mv_decimal").second;
            List<ScalarOperator> multiplies = new ArrayList<>();
            for (ScalarOperator operator : projectedOperators(plan.getPhysicalPlan())) {
                collectOperators(operator, call -> call instanceof CallOperator
                        && ((CallOperator) call).getFnName().equalsIgnoreCase("multiply"), multiplies);
            }
            Assertions.assertFalse(multiplies.isEmpty());
            for (ScalarOperator operator : multiplies) {
                Function fn = ((CallOperator) operator).getFunction();
                String signature = Arrays.toString(fn.getArgs()) + " -> " + fn.getReturnType();
                Assertions.assertTrue(fn.getReturnType().isDecimalV3(), signature);
                Assertions.assertTrue(Arrays.stream(fn.getArgs()).allMatch(Type::isDecimalV3), signature);
            }
        } finally {
            variables.setDecimalOverflowToDouble(decimalOverflowToDouble);
            starRocksAssert.dropTable("insert_sync_mv_decimal");
        }
    }

    @Test
    public void testInsertComputesStructProjection() throws Exception {
        starRocksAssert.withTable("CREATE TABLE insert_sync_mv_struct (k INT, st STRUCT<a INT, b VARCHAR(10)>) "
                + "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW insert_sync_mv_struct_mv AS "
                + "SELECT k, st.a AS sa FROM insert_sync_mv_struct");
        try {
            ExecPlan plan = UtFrameUtils.getPlanAndFragment(connectContext,
                    "INSERT INTO insert_sync_mv_struct SELECT k, st FROM insert_sync_mv_struct").second;
            List<ScalarOperator> subfields = new ArrayList<>();
            for (ScalarOperator operator : projectedOperators(plan.getPhysicalPlan())) {
                collectOperators(operator, SubfieldOperator.class::isInstance, subfields);
            }
            Assertions.assertEquals(1, subfields.size(), subfields.toString());
            Assertions.assertEquals(List.of("a"), ((SubfieldOperator) subfields.get(0)).getFieldNames());
            // Queries on the base table still read the field by its name.
            for (String query : List.of("SELECT st.a FROM insert_sync_mv_struct",
                    "SELECT k FROM insert_sync_mv_struct WHERE st.a > 0",
                    "SELECT st.a, count(*) FROM insert_sync_mv_struct GROUP BY st.a")) {
                Assertions.assertFalse(UtFrameUtils.getFragmentPlan(connectContext, query).isEmpty(), query);
            }
        } finally {
            starRocksAssert.dropTable("insert_sync_mv_struct");
        }
    }

    // Every scalar operator that a projection of the plan computes.
    private static List<ScalarOperator> projectedOperators(OptExpression expression) {
        List<ScalarOperator> operators = new ArrayList<>();
        Projection projection = expression.getOp().getProjection();
        if (projection != null) {
            operators.addAll(projection.getColumnRefMap().values());
        }
        if (expression.getOp() instanceof PhysicalProjectOperator project) {
            operators.addAll(project.getColumnRefMap().values());
        }
        for (OptExpression input : expression.getInputs()) {
            operators.addAll(projectedOperators(input));
        }
        return operators;
    }

    private static void collectOperators(ScalarOperator operator, Predicate<ScalarOperator> matcher,
                                         List<ScalarOperator> found) {
        if (matcher.test(operator)) {
            found.add(operator);
        }
        for (ScalarOperator child : operator.getChildren()) {
            collectOperators(child, matcher, found);
        }
    }
}
