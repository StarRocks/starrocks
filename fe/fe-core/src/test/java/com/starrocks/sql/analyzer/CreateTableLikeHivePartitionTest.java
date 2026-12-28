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
import com.google.common.collect.Maps;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.HiveTable;
import com.starrocks.catalog.Table;
import com.starrocks.connector.ConnectorTableId;
import com.starrocks.connector.MockedMetadataMgr;
import com.starrocks.connector.hive.HiveStorageFormat;
import com.starrocks.connector.hive.MockedHiveMetadata;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.CreateTableLikeStmt;
import com.starrocks.sql.ast.DropCatalogStmt;
import com.starrocks.sql.ast.ListPartitionDesc;
import com.starrocks.sql.plan.ConnectorPlanTestBase;
import com.starrocks.type.IntegerType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.TypeFactory;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

/**
 * CREATE TABLE LIKE on a Hive source takes the source table's partition columns from the table it resolved,
 * in the source catalog, and clones them without the checks of a user-written PARTITION BY.
 */
public class CreateTableLikeHivePartitionTest extends ConnectorPlanTestBase {
    private static final String SRC_CATALOG = "hive_like_src";
    private static HiveTable decimalPartTable;
    private static HiveTable reorderedPartTable;

    @BeforeAll
    public static void registerSourceCatalog() throws Exception {
        decimalPartTable = hiveTable("decimal_part",
                Lists.newArrayList(new Column("c1", IntegerType.INT),
                        new Column("p_dec", TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL64, 10, 2))),
                Lists.newArrayList("p_dec"), Lists.newArrayList("c1"));
        // A legacy internal Hive mapping: the partition column is not the last column of the schema.
        reorderedPartTable = hiveTable("reordered_part",
                Lists.newArrayList(new Column("col1", IntegerType.INT), new Column("col2", IntegerType.INT)),
                Lists.newArrayList("col1"), Lists.newArrayList("col2"));

        Map<String, String> properties = Maps.newHashMap();
        properties.put("type", "hive");
        properties.put("hive.metastore.uris", "thrift://127.0.0.1:9083");
        GlobalStateMgr gsm = connectContext.getGlobalStateMgr();
        gsm.getCatalogMgr().createCatalog("hive", SRC_CATALOG, "", properties);
        ((MockedMetadataMgr) gsm.getMetadataMgr()).registerMockedMetadata(SRC_CATALOG, new MockedHiveMetadata() {
            @Override
            public Table getTable(ConnectContext context, String dbName, String tblName) {
                if (tblName.equalsIgnoreCase("decimal_part")) {
                    return decimalPartTable;
                }
                if (tblName.equalsIgnoreCase("reordered_part")) {
                    return reorderedPartTable;
                }
                return super.getTable(context, dbName, tblName);
            }
        });
    }

    @AfterAll
    public static void unregisterSourceCatalog() throws Exception {
        GlobalStateMgr gsm = connectContext.getGlobalStateMgr();
        ((MockedMetadataMgr) gsm.getMetadataMgr()).unregisterMockedMetadata(SRC_CATALOG);
        gsm.getCatalogMgr().dropCatalog(new DropCatalogStmt(SRC_CATALOG));
    }

    private static HiveTable hiveTable(String name, List<Column> fullSchema,
                                       List<String> partColumnNames, List<String> dataColumnNames) {
        return HiveTable.builder()
                .setId(ConnectorTableId.CONNECTOR_ID_GENERATOR.getNextId().asLong())
                .setTableName(name)
                .setCatalogName(SRC_CATALOG)
                .setResourceName(SRC_CATALOG + ".hive")
                .setHiveDbName("tpch")
                .setHiveTableName(name)
                .setTableLocation("hdfs://127.0.0.1:10000/hive/tpch.db/" + name)
                .setFullSchema(fullSchema)
                .setPartitionColumnNames(partColumnNames)
                .setDataColumnNames(dataColumnNames)
                .setProperties(Maps.newHashMap())
                .setSerdeProperties(Maps.newHashMap())
                .setStorageFormat(HiveStorageFormat.PARQUET)
                .setHiveTableType(HiveTable.HiveTableType.EXTERNAL_TABLE)
                .build();
    }

    private static CreateTableLikeStmt analyze(String sql) throws Exception {
        return (CreateTableLikeStmt) UtFrameUtils.parseStmtWithNewParser(sql, connectContext);
    }

    private static List<String> names(List<Column> columns) {
        return columns.stream().map(Column::getName).toList();
    }

    @Test
    public void testInheritedHivePartitionColumns() throws Exception {
        // Another catalog's Hive table with a DECIMAL partition key: the columns are inherited, not revalidated.
        CreateTableLikeStmt decimal = analyze(
                "CREATE EXTERNAL TABLE hive0.tpch.decimal_like LIKE hive_like_src.tpch.decimal_part");
        Assertions.assertNull(decimal.getCreateTableStmt().getPartitionDesc());
        Assertions.assertEquals(List.of("p_dec"), names(decimal.getInheritedPartitionColumns()));
        Assertions.assertEquals(2, decimal.getCreateTableStmt().getColumns().size());

        // A legacy Hive mapping whose partition column is not last can still be cloned.
        CreateTableLikeStmt reordered = analyze(
                "CREATE EXTERNAL TABLE hive0.tpch.reordered_like LIKE hive_like_src.tpch.reordered_part");
        Assertions.assertNull(reordered.getCreateTableStmt().getPartitionDesc());
        Assertions.assertEquals(List.of("col1"), names(reordered.getInheritedPartitionColumns()));

        // A PARTITION BY written in the statement stays a user-written clause: inherited stays empty.
        CreateTableLikeStmt override = analyze(
                "CREATE EXTERNAL TABLE hive0.tpch.override_like PARTITION BY (col2) "
                        + "LIKE hive_like_src.tpch.reordered_part");
        Assertions.assertTrue(override.getInheritedPartitionColumns().isEmpty());
        Assertions.assertNotNull(override.getCreateTableStmt().getPartitionDesc());
        Assertions.assertEquals(List.of("col2"),
                ((ListPartitionDesc) override.getCreateTableStmt().getPartitionDesc()).getPartitionColNames());
    }
}
