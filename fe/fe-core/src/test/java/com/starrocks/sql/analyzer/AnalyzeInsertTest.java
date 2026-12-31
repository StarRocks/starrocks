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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.HiveTable;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.StmtExecutor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.MetadataMgr;
import com.starrocks.sql.ast.InsertStmt;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.ValuesRelation;
import com.starrocks.sql.ast.expression.DefaultValueExpr;
import com.starrocks.sql.common.MetaUtils;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.type.ArrayType;
import com.starrocks.type.DateType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.NullType;
import com.starrocks.type.VarcharType;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Delegate;
import mockit.Expectations;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.List;

import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeFail;
import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeSuccess;
import static com.starrocks.sql.analyzer.AnalyzeTestUtil.getConnectContext;
import static com.starrocks.sql.analyzer.AnalyzeTestUtil.getStarRocksAssert;
import static com.starrocks.sql.analyzer.AnalyzeTestUtil.parseSql;

public class AnalyzeInsertTest {

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        AnalyzeTestUtil.init();
        StarRocksAssert starRocksAssert = getStarRocksAssert();
        String createIcebergCatalogStmt = "create external catalog iceberg_catalog properties (\"type\"=\"iceberg\", " +
                "\"hive.metastore.uris\"=\"thrift://hms:9083\", \"iceberg.catalog.type\"=\"hive\")";
        starRocksAssert.withCatalog(createIcebergCatalogStmt);

        starRocksAssert.withCatalog("create external catalog hive_catalog properties (\"type\"=\"hive\", " +
                "\"hive.metastore.uris\"=\"thrift://hms:9083\")");
    }

    @Test
    public void testInsert() {
        analyzeFail("insert into t0 select v4,v5 from t1",
                "Inserted target column count: 3 doesn't match select/value column count: 2");
        analyzeFail("insert into t0 select 1,2", "Inserted target column count: 3 doesn't match select/value column count: 2");
        analyzeFail("insert into t0 values(1,2)", "Inserted target column count: 3 doesn't match select/value column count: 2");

        analyzeFail("insert into tnotnull(v1) values(1)",
                "must be explicitly mentioned in column permutation");
        analyzeFail("insert into tnotnull(v1,v3) values(1,3)",
                "must be explicitly mentioned in column permutation");

        analyzeSuccess("insert into tarray(v1,v4) values (1,[NULL,9223372036854775808])");

        analyzeFail("insert into t0 values (170141183460469231731687303715884105728)",
                "Numeric overflow 170141183460469231731687303715884105728.");

        analyzeFail("insert into tall(ta) values(min('x'))", "Values clause cannot contain aggregations");
        analyzeFail("insert into tall(ta) values(case min('x') when 'x' then 'x' end)",
                "Values clause cannot contain aggregations");
        analyzeFail("insert into tall(ta) values(min('x') over())", "Values clause cannot contain window function");

        analyzeSuccess("INSERT INTO tp  PARTITION(p1) VALUES(1,2,3)");

        analyzeSuccess("insert into t0 with label l1 select * from t0");
        analyzeSuccess("insert into t0 with label `l1` select * from t0");

        analyzeSuccess("insert into tmc values (1,2)");
        analyzeSuccess("insert into tmc (id,name) values (1,2)");
        analyzeFail("insert into tmc values (1,2,3)",
                "Inserted target column count: 2 doesn't match select/value column count: 3");
        analyzeFail("insert into tmc (id,name,mc) values (1,2,3)", "generated column 'mc' can not be specified.");
    }

    @Test
    public void testMixedValuesDefaultInference() throws Exception {
        getStarRocksAssert().withTable("""
                CREATE TABLE t_mixed_defaults (
                    id INT NOT NULL, a ARRAY<INT> NULL DEFAULT NULL, m MAP<INT,INT> NULL,
                    s STRUCT<a INT,b INT> NULL, d INT NULL DEFAULT '17', n INT NULL
                ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
                PROPERTIES ('replication_num' = '1')
                """);
        InsertStmt stmt = (InsertStmt) analyzeSuccess("""
                INSERT INTO t_mixed_defaults VALUES
                (1, DEFAULT, MAP<INT,INT>{1:2}, DEFAULT, DEFAULT, DEFAULT),
                (2, DEFAULT, DEFAULT, DEFAULT, DEFAULT, NULL),
                (3, ARRAY<INT>[7,8], DEFAULT, named_struct('a',1,'b',2), DEFAULT, DEFAULT),
                (4, DEFAULT, NULL, named_struct('a',3,'b',4), DEFAULT, DEFAULT)
                """);
        ValuesRelation values = (ValuesRelation) stmt.getQueryStatement().getQueryRelation();
        for (int i = 1; i <= 3; i++) {
            Field field = values.getRelationFields().getFieldByIndex(i);
            Assertions.assertEquals(values.getRow(i == 2 ? 0 : 2).get(i).getType(), field.getType());
            Assertions.assertSame(values.getRow(0).get(i), field.getOriginExpression());
            Assertions.assertTrue(field.isNullable());
        }
        DefaultValueExpr marker = Assertions.assertInstanceOf(DefaultValueExpr.class, values.getRow(0).get(1));
        Assertions.assertEquals(VarcharType.VARCHAR, marker.getType());
        Assertions.assertTrue(values.getRelationFields().getFieldByIndex(4).isNullable());
        Assertions.assertEquals(VarcharType.VARCHAR, values.getRelationFields().getFieldByIndex(4).getType());
        Assertions.assertTrue(values.getRelationFields().getFieldByIndex(5).isNullable());
        Assertions.assertEquals(NullType.NULL, values.getRelationFields().getFieldByIndex(5).getType());
    }

    @Test
    public void testMixedValuesDefaultDoesNotHideIncompatibleTypes() throws Exception {
        getStarRocksAssert().withTable("""
                CREATE TABLE t_mixed_coercion (id INT NOT NULL, v VARCHAR(100) DEFAULT 'x')
                DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num' = '1')
                """);
        String date = "DATE '2024-01-01'";
        String json = "parse_json('42')";
        for (int[] order : new int[][] { {0, 1, 2}, {0, 2, 1}, {1, 0, 2}, {1, 2, 0}, {2, 0, 1}, {2, 1, 0} }) {
            String template = "INSERT INTO t_mixed_coercion VALUES (1, %s), (2, %s), (3, %s)";
            String[] input = {"DEFAULT", date, json};
            String expected = (order[0] == 2 || order[0] == 0 && order[1] == 2)
                    ? "Incompatible return types 'JSON' and 'DATE'" : "Incompatible return types 'DATE' and 'JSON'";
            analyzeFail(template.formatted(input[order[0]], input[order[1]], input[order[2]]), expected);
            input[1] = "CAST(" + date + " AS VARCHAR(100))";
            input[2] = "CAST(" + json + " AS VARCHAR(100))";
            analyzeSuccess(template.formatted(input[order[0]], input[order[1]], input[order[2]]));
        }
    }

    /**
     * An internal shadow-rewrite INSERT writes only the target rollup index via a column-subset target
     * list, so a base required (NOT NULL, no-default) column that the rollup does not carry must NOT be
     * required in the column permutation. {@code insert into tnotnull(v1) ...} omits the NOT NULL,
     * no-default base column {@code v2}; as a plain INSERT this fails with "must be explicitly mentioned
     * in column permutation" (see {@link #testInsert()}), but with the shadow-rewrite flags set the
     * required-columns check is skipped and analysis succeeds. No user INSERT can set isShadowRewrite,
     * so this relaxation is reachable only by the internal rewrite job.
     */
    @Test
    public void testShadowRewriteSkipsRequiredColumnCheck() {
        // Sanity: as a plain INSERT this omission is rejected.
        analyzeFail("insert into tnotnull(v1) values(1)",
                "must be explicitly mentioned in column permutation");

        // Same statement, marked as an internal shadow rewrite with a target write index set: the
        // required-columns loop is skipped, so analysis must NOT throw the permutation error.
        StatementBase stmt = parseSql("insert into tnotnull(v1) values(1)");
        Assertions.assertTrue(stmt instanceof InsertStmt);
        InsertStmt insertStmt = (InsertStmt) stmt;
        insertStmt.setShadowRewrite(true);
        insertStmt.setTargetWriteIndexId(12345L);
        Analyzer.analyze(insertStmt, getConnectContext());
    }

    @ParameterizedTest
    @EnumSource(value = OlapTable.OlapTableState.class, names = {"SCHEMA_CHANGE", "ROLLUP", "TABLET_RESHARD"})
    public void testInsertOverwriteWhenSchemaChange(OlapTable.OlapTableState state) throws Exception {
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState()
                .getLocalMetastore().getDb("test").getTable("t0");
        table.setState(state);
        try {
            analyzeFail("insert overwrite t0 select * from t0;",
                    "table state is " + state + ", please wait to insert overwrite until table state is normal");
        } finally {
            table.setState(OlapTable.OlapTableState.NORMAL);
        }
    }

    @Test
    public void testInsertIcebergUnpartitionedTable(@Mocked IcebergTable icebergTable) {
        analyzeFail("insert into err_catalog.db.tbl values(1)",
                "Unknown catalog 'err_catalog'");

        MetadataMgr metadata = AnalyzeTestUtil.getConnectContext().getGlobalStateMgr().getMetadataMgr();

        new MockUp<MetadataMgr>() {
            @Mock
            public Database getDb(ConnectContext context, String catalogName, String dbName) {
                return new Database();
            }
        };

        new MockUp<MetaUtils>() {
            @Mock
            public Table getSessionAwareTable(ConnectContext context, Database database, TableName tableName) {
                return null;
            }
        };
        analyzeFail("insert into iceberg_catalog.db.err_tbl values (1)",
                "Table err_tbl is not found");

        new MockUp<MetaUtils>() {
            @Mock
            public Table getSessionAwareTable(ConnectContext context, Database database, TableName tableName) {
                return icebergTable;
            }
        };
        new Expectations(metadata) {
            {
                metadata.getDb((ConnectContext) any, anyString, anyString);
                minTimes = 0;
                result = new Database();

                icebergTable.supportInsert();
                result = true;
                minTimes = 0;
            }
        };
        analyzeFail("insert into iceberg_catalog.db.tbl values (1)",
                "Inserted target column count: 0 doesn't match select/value column count: 1");

        new Expectations(metadata) {
            {
                metadata.getDb((ConnectContext) any, anyString, anyString);
                minTimes = 0;
                result = new Database();

                icebergTable.getBaseSchema();
                result = ImmutableList.of(new Column("c1", IntegerType.INT, true));
                minTimes = 0;

                icebergTable.getFullSchema();
                result = ImmutableList.of(new Column("c1", IntegerType.INT, true));
                minTimes = 0;
            }
        };
        analyzeSuccess("insert into iceberg_catalog.db.iceberg_tbl values (1)");
        analyzeFail("insert into iceberg_catalog.db.iceberg_tbl values (default)",
                "Column has no default value, column=c1");
    }

    @Test
    public void testPartitionedIcebergTable(@Mocked IcebergTable icebergTable) {
        MetadataMgr metadata = AnalyzeTestUtil.getConnectContext().getGlobalStateMgr().getMetadataMgr();

        new MockUp<MetadataMgr>() {
            @Mock
            public Database getDb(String catalogName, String dbName) {
                return new Database();
            }
        };

        new MockUp<MetaUtils>() {
            @Mock
            public Table getSessionAwareTable(ConnectContext context, Database database, TableName tableName) {
                return icebergTable;
            }
        };

        new Expectations(metadata) {
            {
                metadata.getDb((ConnectContext) any, anyString, anyString);
                minTimes = 0;
                result = new Database();

                icebergTable.supportInsert();
                result = true;
                minTimes = 0;

                icebergTable.getPartitionColumnNames();
                result = Lists.newArrayList("p1", "p2");
                minTimes = 0;

                icebergTable.getColumn(anyString);
                result = ImmutableList.of(new Column("p1", ArrayType.ARRAY_DATE));
                minTimes = 0;

                icebergTable.isIcebergTable();
                result = true;
                minTimes = 0;

                icebergTable.getWriteTraits();
                result = IcebergTable.WRITE_TRAITS;
                minTimes = 0;
            }
        };

        analyzeFail("insert into iceberg_catalog.db.tbl partition(p1=1) values (1)",
                "Must include all 2 partition columns in the partition clause.");

        analyzeFail("insert into iceberg_catalog.db.tbl partition(p1=1, p2=\"aaffsssaa\") values (1)",
                "Type[array<date>] not supported.");

        new Expectations() {
            {
                icebergTable.getBaseSchema();
                result = ImmutableList.of(new Column("c1", IntegerType.INT),
                        new Column("p1", IntegerType.INT), new Column("p2", IntegerType.INT));
                minTimes = 0;

                icebergTable.getFullSchema();
                result = ImmutableList.of(new Column("c1", IntegerType.INT),
                        new Column("p1", IntegerType.INT), new Column("p2", IntegerType.INT));
                minTimes = 0;

                icebergTable.getColumn(anyString);
                result = ImmutableList.of(new Column("p1", IntegerType.INT), new Column("p2", IntegerType.INT));
                minTimes = 0;

                icebergTable.getPartitionColumnNames();
                result = Lists.newArrayList("p1", "p2");
                minTimes = 1;
            }
        };

        analyzeSuccess("insert into iceberg_catalog.db.tbl partition(p1=111, p2=NULL) values (1)");
        analyzeSuccess("insert into iceberg_catalog.db.tbl partition(p1=111, p2=222) values (1)");

        new Expectations() {
            {
                icebergTable.getBaseSchema();
                result = ImmutableList.of(new Column("c1", IntegerType.INT), new Column("p1", DateType.DATETIME),
                        new Column("p2", IntegerType.INT));
                minTimes = 0;

                icebergTable.getFullSchema();
                result = ImmutableList.of(new Column("c1", IntegerType.INT), new Column("p1", DateType.DATETIME),
                        new Column("p2", IntegerType.INT));
                minTimes = 0;

                icebergTable.getColumn(anyString);
                result = ImmutableList.of(new Column("p1", IntegerType.INT), new Column("p2", DateType.DATETIME));
                minTimes = 0;

                icebergTable.getPartitionColumnNames();
                result = Lists.newArrayList("p1", "p2");
                minTimes = 1;

                icebergTable.getType();
                result = Table.TableType.ICEBERG;
                minTimes = 0;
            }
        };

        analyzeSuccess("insert into iceberg_catalog.db.tbl select 1, 2, \"2023-01-01 12:34:45\"");
    }

    @Test
    public void testInsertIntoNonExistentIcebergPartitionColumn(@Mocked IcebergTable icebergTable) {
        MetadataMgr metadata = AnalyzeTestUtil.getConnectContext().getGlobalStateMgr().getMetadataMgr();

        new MockUp<MetadataMgr>() {
            @Mock
            public Database getDb(String catalogName, String dbName) {
                return new Database();
            }
        };

        new MockUp<MetaUtils>() {
            @Mock
            public Table getSessionAwareTable(ConnectContext context, Database database, TableName tableName) {
                return icebergTable;
            }
        };

        new Expectations(metadata) {
            {
                metadata.getDb((ConnectContext) any, anyString, anyString);
                minTimes = 0;
                result = new Database();

                icebergTable.supportInsert();
                result = true;
                minTimes = 0;

                icebergTable.isIcebergTable();
                result = true;
                minTimes = 0;

                icebergTable.getWriteTraits();
                result = IcebergTable.WRITE_TRAITS;
                minTimes = 0;

                // Non-partitioned table: no partition columns at all.
                icebergTable.getPartitionColumnNames();
                result = Lists.newArrayList();
                minTimes = 0;

                icebergTable.getBaseSchema();
                result = ImmutableList.of(new Column("c1", IntegerType.INT));
                minTimes = 0;

                icebergTable.getFullSchema();
                result = ImmutableList.of(new Column("c1", IntegerType.INT));
                minTimes = 0;

                icebergTable.getColumn(anyString);
                result = new Column("c1", IntegerType.INT);
                minTimes = 0;
            }
        };

        // A static partition clause naming a non-partition column must be rejected, not silently
        // ignored, even when a target column list is present (issue #11350).
        analyzeFail("insert into iceberg_catalog.db.tbl partition(nonexist_part_col='x') (c1) values (1)",
                "Only 0 partition columns can be included in the partition clause");
    }

    @Test
    public void testInsertIntoIcebergStaticPartitionWithColumnList(@Mocked IcebergTable icebergTable) {
        MetadataMgr metadata = AnalyzeTestUtil.getConnectContext().getGlobalStateMgr().getMetadataMgr();

        new MockUp<MetadataMgr>() {
            @Mock
            public Database getDb(String catalogName, String dbName) {
                return new Database();
            }
        };

        new MockUp<MetaUtils>() {
            @Mock
            public Table getSessionAwareTable(ConnectContext context, Database database, TableName tableName) {
                return icebergTable;
            }
        };

        Column c1 = new Column("c1", IntegerType.INT, true);
        Column p1 = new Column("p1", IntegerType.INT, true);
        new Expectations(metadata) {
            {
                metadata.getDb((ConnectContext) any, anyString, anyString);
                minTimes = 0;
                result = new Database();

                icebergTable.supportInsert();
                result = true;
                minTimes = 0;

                icebergTable.isIcebergTable();
                result = true;
                minTimes = 0;

                icebergTable.getWriteTraits();
                result = IcebergTable.WRITE_TRAITS;
                minTimes = 0;

                icebergTable.getPartitionColumnNames();
                result = Lists.newArrayList("p1");
                minTimes = 0;

                icebergTable.getBaseSchema();
                result = ImmutableList.of(c1, p1);
                minTimes = 0;

                icebergTable.getFullSchema();
                result = ImmutableList.of(c1, p1);
                minTimes = 0;

                icebergTable.getColumn(anyString);
                result = new Delegate<Column>() {
                    Column getColumn(String name) {
                        return "p1".equalsIgnoreCase(name) ? p1 : c1;
                    }
                };
                minTimes = 0;
            }
        };

        // The target-list invariant still applies to a static partition insert: a column list that
        // omits the partition column is rejected (partition columns must appear in the list).
        analyzeFail("insert into iceberg_catalog.db.tbl partition(p1=111) (c1) values (1)",
                "Must include partition column p1");

        // A column list that includes the partition column stays accepted (the partition value is
        // taken from the PARTITION clause; only the non-partition column is supplied by VALUES).
        analyzeSuccess("insert into iceberg_catalog.db.tbl partition(p1=111) (c1, p1) values (1)");
    }

    @Test
    public void testInsertHiveNonManagedTable(@Mocked HiveTable hiveTable) {
        new MockUp<MetadataMgr>() {
            @Mock
            public Database getDb(ConnectContext context, String catalogName, String dbName) {
                return new Database();
            }
        };

        new MockUp<MetaUtils>() {
            @Mock
            public Table getSessionAwareTable(ConnectContext conntext, Database database, TableName tableName) {
                return hiveTable;
            }
        };

        new Expectations(hiveTable) {
            {
                hiveTable.supportInsert();
                result = true;
                minTimes = 0;

                hiveTable.isHiveTable();
                result = true;
                minTimes = 0;

                hiveTable.getWriteTraits();
                result = HiveTable.WRITE_TRAITS;
                minTimes = 0;

                hiveTable.isUnPartitioned();
                result = false;
                minTimes = 0;

                hiveTable.getHiveTableType();
                result = HiveTable.HiveTableType.EXTERNAL_TABLE;
                minTimes = 0;
            }
        };

        analyzeFail("insert into hive_catalog.db.tbl select 1, 2, 3", 
                "Only support to write hive managed table");
    }

    @Test
    public void testTableFunctionTable() {
        analyzeSuccess("insert into files ( \n" +
                "\t\"path\" = \"s3://path/to/directory/\", \n" +
                "\t\"format\"=\"parquet\", \n" +
                "\t\"compression\" = \"uncompressed\" ) \n" +
                "select \"abc\" as k1");

        analyzeSuccess("insert into files ( \n" +
                "\t\"path\" = \"s3://path/to/directory/\", \n" +
                "\t\"format\"=\"parquet\" ) \n" +
                "select \"abc\" as k1");

        analyzeFail("insert into files ( \n" +
                "\t\"format\"=\"parquet\", \n" +
                "\t\"compression\" = \"uncompressed\" ) \n" +
                "select \"abc\" as k1",
                "path is a mandatory property. \"path\" = \"s3://path/to/your/location/\".");

        analyzeFail("insert into files ( \n" +
                        "\t\"path\" = \"s3://path/to/directory/\", \n" +
                        "\t\"compression\" = \"uncompressed\" ) \n" +
                        "select \"abc\" as k1",
                "format is a mandatory property. Use any of (parquet, orc, csv).");

        analyzeFail("insert into files ( \n" +
                "\t\"path\" = \"s3://path/to/directory/\", \n" +
                "\t\"format\"=\"unknown\", \n" +
                "\t\"compression\" = \"uncompressed\" ) \n" +
                "select \"abc\" as k1",
                "Unsupported format unknown. Use any of (parquet, orc, csv).");

        analyzeFail("insert into files ( \n" +
                        "\t\"path\" = \"s3://path/to/directory/\", \n" +
                        "\t\"format\"=\"parquet\", \n" +
                        "\t\"compression\" = \"unknown\" ) \n" +
                        "select \"abc\" as k1",
                "Unsupported compression codec unknown. Use any of (uncompressed, snappy, lz4, zstd, gzip).");

        analyzeFail("insert into files ( \n" +
                        "\t\"path\" = \"s3://path/to/directory/\", \n" +
                        "\t\"format\"=\"parquet\", \n" +
                        "\t\"compression\" = \"uncompressed\", \n" +
                        "\t\"partition_by\"=\"k1\",\n" +
                        "\t\"single\"=\"true\" ) \n" +
                        "select \"abc\" as k1",
                "cannot use partition_by and single simultaneously.");

        analyzeSuccess("insert into files ( \n" +
                        "\t\"path\" = \"s3://path/to/directory/\", \n" +
                        "\t\"format\"=\"parquet\", \n" +
                        "\t\"compression\" = \"uncompressed\", \n" +
                        "\t\"partition_by\"=\"k1\" ) \n" +
                        "select \"abc\" as k1");

        analyzeSuccess("insert into files ( \n" +
                "\t\"path\" = \"s3://path/to/directory/\", \n" +
                "\t\"format\"=\"parquet\", \n" +
                "\t\"compression\" = \"uncompressed\", \n" +
                "\t\"partition_by\"=\"k1, k2\" ) \n" +
                "select \"abc\" as k1, 123 as k2");

        analyzeFail("insert into files ( \n" +
                "\t\"path\" = \"s3://path/to/directory/\", \n" +
                "\t\"format\"=\"parquet\", \n" +
                "\t\"compression\" = \"uncompressed\", \n" +
                "\t\"partition_by\"=\"k3\" ) \n" +
                "select \"abc\" as k1, 123 as k2",
                "partition columns expected to be a subset of [k1, k2], but got extra columns: [k3]");

        analyzeSuccess("insert into files ( \n" +
                "\t\"path\" = \"s3://path/to/directory/\", \n" +
                "\t\"format\"=\"parquet\", \n" +
                "\t\"compression\" = \"uncompressed\", \n" +
                "\t\"single\"=\"true\" ) \n" +
                "select \"abc\" as k1, 123 as k2");

        analyzeFail("insert into files ( \n" +
                "\t\"path\" = \"s3://path/to/directory/\", \n" +
                "\t\"format\"=\"parquet\", \n" +
                "\t\"compression\" = \"uncompressed\", \n" +
                "\t\"single\"=\"false-false\" ) \n" +
                "select \"abc\" as k1, 123 as k2",
                "got invalid parameter \"single\" = \"false-false\", expect a boolean value (true or false).");

        analyzeFail("insert into files ( \n" +
                        "\t\"path\" = \"s3://path/to/directory/\", \n" +
                        "\t\"format\"=\"parquet\", \n" +
                        "\t\"compression\" = \"uncompressed\", \n" +
                        "\t\"parquet.use_legacy_encoding\"=\"f\" ) \n" +
                        "select \"abc\" as k1, 123 as k2",
                "got invalid parameter \"parquet.use_legacy_encoding\" = \"f\", expect a boolean value (true or false).");

        analyzeSuccess("insert into files ( \n" +
                        "\t\"path\" = \"s3://path/to/directory/\", \n" +
                        "\t\"format\"=\"parquet\", \n" +
                        "\t\"compression\" = \"uncompressed\", \n" +
                        "\t\"parquet.use_legacy_encoding\"=\"true\" ) \n" +
                        "select \"abc\" as k1, 123 as k2");

        analyzeFail("insert into files ( \n" +
                "\t\"path\" = \"s3://path/to/directory/\", \n" +
                "\t\"format\"=\"parquet\", \n" +
                "\t\"compression\" = \"uncompressed\", \n" +
                "\t\"partition_by\"=\"k1\" ) \n" +
                "select 1.23 as k1", "partition column does not support type of DECIMAL32(3,2).");

        analyzeFail("insert into files ( \n" +
                "\t\"path\" = \"s3://path/to/directory/\", \n" +
                "\t\"format\"=\"parquet\", \n" +
                "\t\"compression\" = \"uncompressed\" ) \n" +
                "select 1 as a, 2 as a",
                "expect column names to be distinct (case-insensitive) for parquet format, but got duplicate(s): [a]");
    }

    @Test
    public void testTableFunctionTableDuplicateColumnNames() {
        String join = "select l.*, r.* from (select 1 as id, 'x' as name) l join (select 1 as id, 'y' as name) r " +
                "on l.id = r.id";

        // csv writes columns by position, duplicate names only repeat in the header
        analyzeSuccess("insert into files (\"path\" = \"s3://path/to/directory/\", \"format\" = \"csv\", " +
                "\"csv.include_header\" = \"true\", \"single\" = \"true\") select * from (" + join + ") t");
        analyzeSuccess("insert into files (\"path\" = \"s3://path/to/directory/\", \"format\" = \"csv\") " +
                "select 1 as abc, 2 as ABC");

        // parquet and orc store names in the file schema
        analyzeFail("insert into files (\"path\" = \"s3://path/to/directory/\", \"format\" = \"parquet\") " + join,
                "expect column names to be distinct (case-insensitive) for parquet format, but got duplicate(s): [id, name]");
        analyzeFail("insert into files (\"path\" = \"s3://path/to/directory/\", \"format\" = \"orc\") " + join,
                "expect column names to be distinct (case-insensitive) for orc format, but got duplicate(s): [id, name]");
        analyzeSuccess("insert into files (\"path\" = \"s3://path/to/directory/\", \"format\" = \"CSV\") " + join);
        analyzeFail("insert into files (\"path\" = \"s3://path/to/directory/\", \"format\" = \"Parquet\") " + join,
                "expect column names to be distinct (case-insensitive) for Parquet format, but got duplicate(s): [id, name]");
        analyzeFail("insert into files (\"path\" = \"s3://path/to/directory/\", \"format\" = \"avro\") " + join,
                "expect column names to be distinct (case-insensitive) for avro format, but got duplicate(s): [id, name]");
        analyzeFail("insert into files (\"path\" = \"s3://path/to/directory/\", \"format\" = \"parquet\") " +
                "select 1 as abc, 2 as ABC",
                "expect column names to be distinct (case-insensitive) for parquet format, but got duplicate(s): [ABC]");

        // partition_by only rejects a name it cannot resolve to exactly one column
        analyzeFail("insert into files (\"path\" = \"s3://path/to/directory/\", \"format\" = \"csv\", " +
                "\"partition_by\" = \"ID\") " + join,
                "partition column(s) [ID] are ambiguous, more than one output column has the same name");
        analyzeSuccess("insert into files (\"path\" = \"s3://path/to/directory/\", \"format\" = \"csv\", " +
                "\"partition_by\" = \"k\") select l.*, r.*, 3 as k from (select 1 as id) l join (select 1 as id) r " +
                "on l.id = r.id");
        analyzeSuccess("insert into files (\"path\" = \"s3://path/to/directory/\", \"format\" = \"parquet\", " +
                "\"partition_by\" = \"K1\") select 1 as k1, 2 as k2");
    }

    @Test
    public void testInsertFailAbortTransaction() throws Exception {
        StarRocksAssert starRocksAssert = getStarRocksAssert();
        ConnectContext connectContext = getConnectContext();
        starRocksAssert.withDatabase("insert_fail").withTable("create table insert_fail.t1 (k1 int, k2 int) " +
                "distributed by hash(k1) buckets 1 properties ('replication_num' = '1')");

        String insertSql = "insert into insert_fail.t1 values (1)";
        connectContext.setQueryId(UUIDUtil.genUUID());
        StatementBase statement = SqlParser.parseSingleStatement(insertSql, connectContext.getSessionVariable().getSqlMode());
        try {
            new StmtExecutor(connectContext, statement).execute();
        } catch (Exception e) {
            Assertions.assertTrue(
                    e.getMessage().contains("Inserted target column count: 2 doesn't match select/value column count: 1"));
        }

        List<List<String>> results = starRocksAssert.show("show proc '/transactions/insert_fail'");
        Assertions.assertEquals(2, results.size());
        for (List<String> row : results) {
            Assertions.assertEquals(2, row.size());
            if (row.get(0).equals("running")) {
                Assertions.assertEquals("0", row.get(1));
            } else if (row.get(0).equals("finished")) {
                Assertions.assertEquals("1", row.get(1));
            }
        }
    }
    @Test
    public void testDeltaLakeTargetRefusedInExplicitTransaction() {
        ConnectContext session = new ConnectContext();
        session.setTxnId(1);
        SemanticException e = Assertions.assertThrows(SemanticException.class,
                () -> InsertAnalyzer.validateDeltaLakeTarget(null, null, session));
        Assertions.assertTrue(e.getMessage().contains("explicit transaction"), e.getMessage());
    }

    @Test
    public void testDeltaLakeSelfReadMatchesTheLocation() {
        Assertions.assertTrue(InsertAnalyzer.sameLocation("s3a://bucket/db/t/", "s3://bucket/db/t"));
        Assertions.assertFalse(InsertAnalyzer.sameLocation("s3://bucket/db/t", "s3://bucket/db/t2"));
        Assertions.assertFalse(InsertAnalyzer.sameLocation(null, null));
    }
}
