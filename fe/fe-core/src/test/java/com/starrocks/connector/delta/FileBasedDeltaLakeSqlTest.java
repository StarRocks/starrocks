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

package com.starrocks.connector.delta;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Runs SQL against a Delta Lake catalog with the filesystem metastore, over a warehouse on the local file system.
 */
public class FileBasedDeltaLakeSqlTest {
    @TempDir
    public static Path root;

    private static Path warehouse;
    private static ConnectContext connectContext;
    private static StarRocksAssert starRocksAssert;

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        connectContext = UtFrameUtils.createDefaultCtx();
        starRocksAssert = new StarRocksAssert(connectContext);

        warehouse = Files.createDirectories(root.resolve("warehouse"));
        writeDeltaTable(warehouse.resolve("sales/orders"), "orders-id");
        writeDeltaTable(warehouse.resolve("sales/to_delete"), "to-delete-id");
        writeDeltaTable(warehouse.resolve("sales.db/t1"), "spark-layout-id");
        // A Delta table directly under the warehouse is not a database, nor is a table under it a table.
        writeDeltaTable(warehouse.resolve("root_table"), "root-table-id");
        writeDeltaTable(warehouse.resolve("root_table/t2"), "nested-id");
        starRocksAssert.withCatalog("CREATE EXTERNAL CATALOG delta_fs PROPERTIES(\"type\" = \"deltalake\", "
                + "\"hive.metastore.type\" = \"filesystem\", "
                + "\"deltalake.catalog.warehouse\" = \"" + warehouse.toUri() + "\")");
    }

    private static void writeDeltaTable(Path tableDir, String tableId) throws IOException {
        Path log = Files.createDirectories(tableDir.resolve("_delta_log"));
        String schema = "{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"long\","
                + "\"nullable\":true,\"metadata\":{}}]}";
        Files.writeString(log.resolve("00000000000000000000.json"),
                "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}\n"
                        + "{\"metaData\":{\"id\":\"" + tableId + "\",\"format\":{\"provider\":\"parquet\",\"options\":{}},"
                        + "\"schemaString\":" + new ObjectMapper().writeValueAsString(schema)
                        + ",\"partitionColumns\":[],\"configuration\":{},\"createdTime\":1700000000000}}\n");
    }

    // `day_events` partitioned by three STRING columns, one file per partition; a null value is a NULL partition value.
    private static void writeStringPartitionedTable(Path tableDir, List<String[]> partitions) throws IOException {
        Path log = Files.createDirectories(tableDir.resolve("_delta_log"));
        ObjectMapper mapper = new ObjectMapper();
        String fields = Stream.of("year", "month", "day").map(name -> "{\"name\":\"" + name
                        + "\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}}").collect(Collectors.joining(","));
        String schema = "{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"long\","
                + "\"nullable\":true,\"metadata\":{}}," + fields + "]}";
        StringBuilder commit = new StringBuilder("{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}\n"
                + "{\"metaData\":{\"id\":\"day-events-id\",\"format\":{\"provider\":\"parquet\",\"options\":{}},"
                + "\"schemaString\":" + mapper.writeValueAsString(schema)
                + ",\"partitionColumns\":[\"year\",\"month\",\"day\"],\"configuration\":{},"
                + "\"createdTime\":1700000000000}}\n");
        for (int i = 0; i < partitions.size(); i++) {
            Map<String, String> values = new HashMap<>();
            values.put("year", partitions.get(i)[0]);
            values.put("month", partitions.get(i)[1]);
            values.put("day", partitions.get(i)[2]);
            commit.append("{\"add\":{\"path\":\"part-").append(i).append(".parquet\",\"partitionValues\":")
                    .append(mapper.writeValueAsString(values)).append(",\"size\":100,\"modificationTime\":1700000000000,"
                            + "\"dataChange\":true,\"stats\":\"{\\\"numRecords\\\":10}\"}}\n");
        }
        Files.writeString(log.resolve("00000000000000000000.json"), commit.toString());
    }

    private static int scannedFiles(String sql) throws Exception {
        ExecPlan plan = UtFrameUtils.getPlanAndFragment(connectContext, sql).second;
        return plan.getScanNodes().get(0).getScanRangeLocations(0).size();
    }

    @Test
    public void testExpressionOverSeveralStringPartitionColumns() throws Exception {
        writeStringPartitionedTable(warehouse.resolve("sales/day_events"), List.of(
                new String[] {"2026", "09", "01"}, new String[] {"2026", "09", "02"},
                new String[] {"2026", "10", "01"}, new String[] {"2026", "10", null}));
        String from = "select id from delta_fs.sales.day_events where ";
        Assertions.assertEquals(4, scannedFiles(from + "id > 0"));
        Assertions.assertEquals(1, scannedFiles(from + "concat(year, month, day) = '20260901'"));
        Assertions.assertEquals(1, scannedFiles(from + "cast(concat(year, month, day) as int) = 20261001"));
        // the NULL partition: concat is NULL, which only IS NULL selects
        Assertions.assertEquals(1, scannedFiles(from + "concat(year, month, day) is null"));
        Assertions.assertEquals(2, scannedFiles(from + "concat(year, month) = '202610'"));
    }

    private static List<String> firstColumn(String sql) throws Exception {
        return starRocksAssert.show(sql).stream().map(row -> row.get(0)).collect(Collectors.toList());
    }

    @Test
    public void testShowDatabasesAndTables() throws Exception {
        List<String> databases = firstColumn("SHOW DATABASES FROM delta_fs");
        Assertions.assertTrue(databases.contains("sales"), databases.toString());
        Assertions.assertTrue(databases.contains("sales.db"), databases.toString());
        Assertions.assertFalse(databases.contains("root_table"), databases.toString());
        Assertions.assertTrue(firstColumn("SHOW TABLES FROM delta_fs.`sales.db`").contains("t1"));
    }

    @Test
    public void testSelectFromSparkLayoutDatabase() throws Exception {
        String plan = UtFrameUtils.getFragmentPlan(connectContext, "SELECT id FROM delta_fs.`sales.db`.t1");
        Assertions.assertTrue(plan.contains("DeltaLakeScanNode"), plan);
    }

    @Test
    public void testSelectFromTableUnderTableIsRejected() throws Exception {
        Exception e = Assertions.assertThrows(Exception.class,
                () -> UtFrameUtils.getFragmentPlan(connectContext, "SELECT id FROM delta_fs.root_table.t2"));
        Assertions.assertTrue(e.getMessage().contains("root_table"), e.getMessage());
        String plan = UtFrameUtils.getFragmentPlan(connectContext, "SELECT id FROM delta_fs.sales.orders");
        Assertions.assertTrue(plan.contains("DeltaLakeScanNode"), plan);
    }

    @Test
    public void testRefreshDeletedTable() throws Exception {
        String plan = UtFrameUtils.getFragmentPlan(connectContext, "SELECT id FROM delta_fs.sales.to_delete");
        Assertions.assertTrue(plan.contains("DeltaLakeScanNode"), plan);
        Assertions.assertTrue(firstColumn("SHOW TABLES FROM delta_fs.sales").contains("to_delete"));

        try (Stream<Path> files = Files.walk(warehouse.resolve("sales/to_delete"))) {
            files.sorted(Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
        }
        // Served from the cache until refreshed.
        Assertions.assertTrue(firstColumn("SHOW TABLES FROM delta_fs.sales").contains("to_delete"));

        starRocksAssert.ddl("REFRESH EXTERNAL TABLE delta_fs.sales.to_delete");
        Assertions.assertFalse(firstColumn("SHOW TABLES FROM delta_fs.sales").contains("to_delete"));
        Assertions.assertThrows(Exception.class,
                () -> UtFrameUtils.getFragmentPlan(connectContext, "SELECT id FROM delta_fs.sales.to_delete"));
        // Refreshing it again, or a table that never existed, is not an error.
        starRocksAssert.ddl("REFRESH EXTERNAL TABLE delta_fs.sales.to_delete");
        starRocksAssert.ddl("REFRESH EXTERNAL TABLE delta_fs.sales.never_existed");
        // A table that exists is refreshed as before.
        starRocksAssert.ddl("REFRESH EXTERNAL TABLE delta_fs.sales.orders");
        Assertions.assertTrue(firstColumn("SHOW TABLES FROM delta_fs.sales").contains("orders"));
    }
}
