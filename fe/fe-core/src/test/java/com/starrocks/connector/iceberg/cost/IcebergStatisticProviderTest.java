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

package com.starrocks.connector.iceberg.cost;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.common.tvr.TvrTableSnapshot;
import com.starrocks.common.tvr.TvrVersionRange;
import com.starrocks.connector.GetRemoteFilesParams;
import com.starrocks.connector.PredicateSearchKey;
import com.starrocks.connector.iceberg.TableTestBase;
import com.starrocks.sql.analyzer.AnalyzeTestUtil;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.type.IntegerType;
import com.starrocks.type.StringType;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

import static com.starrocks.connector.iceberg.cost.IcebergFileStats.convertObjectToOptionalDouble;

public class IcebergStatisticProviderTest extends TableTestBase {
    private static StarRocksAssert starRocksAssert;

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        AnalyzeTestUtil.init();
        String createCatalog = "CREATE EXTERNAL CATALOG iceberg_catalog PROPERTIES(\"type\"=\"iceberg\", " +
                "\"iceberg.catalog.hive.metastore.uris\"=\"thrift://127.0.0.1:9083\", \"iceberg.catalog.type\"=\"hive\")";
        starRocksAssert = new StarRocksAssert();
        starRocksAssert.withCatalog(createCatalog);
    }

    @Test
    public void testUnknownTableStatistics() {
        IcebergStatisticProvider statisticProvider = new IcebergStatisticProvider();
        mockedNativeTableA.newFastAppend().appendFile(FILE_A).commit();
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", "iceberg_catalog", "resource_name", "db_name",
                "table_name", "", Lists.newArrayList(), mockedNativeTableA, Maps.newHashMap());
        Map<ColumnRefOperator, Column> colRefToColumnMetaMap = new HashMap<ColumnRefOperator, Column>();
        ColumnRefOperator columnRefOperator1 = new ColumnRefOperator(3, IntegerType.INT, "id", true);
        ColumnRefOperator columnRefOperator2 = new ColumnRefOperator(4, StringType.STRING, "data", true);
        colRefToColumnMetaMap.put(columnRefOperator1, new Column("id", IntegerType.INT));
        colRefToColumnMetaMap.put(columnRefOperator2, new Column("data", StringType.STRING));

        TvrVersionRange version = TvrTableSnapshot.of(Optional.of(
                mockedNativeTableA.currentSnapshot().snapshotId()));
        GetRemoteFilesParams params = GetRemoteFilesParams.newBuilder()
                .setTableVersionRange(version)
                .build();
        Statistics statistics = statisticProvider.getTableStatistics(icebergTable, colRefToColumnMetaMap, null, params);
        Assertions.assertEquals(1.0, statistics.getOutputRowCount(), 0.001);
    }

    @Test
    public void testMakeTableStatisticsWithStructField() {
        List<Types.NestedField> fields = new ArrayList<>();
        fields.add(Types.NestedField.of(1, false, "col1", new Types.LongType()));
        fields.add(Types.NestedField.of(2, false, "col2", new Types.DateType()));

        List<Types.NestedField> structFields = new ArrayList<>();
        structFields.add(Types.NestedField.of(4, false, "col4", new Types.LongType()));
        structFields.add(Types.NestedField.of(5, false, "col5", new Types.DoubleType()));
        fields.add(Types.NestedField.of(3, false, "col3", Types.StructType.of(structFields)));

        Map<Integer, org.apache.iceberg.types.Type.PrimitiveType> idToTypeMapping = fields.stream()
                .filter(column -> column.type().isPrimitiveType())
                .collect(Collectors.toMap(Types.NestedField::fieldId, column -> column.type().asPrimitiveType()));

        Map<Integer, ByteBuffer> bounds = Maps.newHashMap();
        bounds.put(1, ByteBuffer.allocate(8));
        bounds.put(2, ByteBuffer.allocate(8));
        bounds.put(4, ByteBuffer.allocate(8));
        bounds.put(5, ByteBuffer.allocate(8));

        Map<Integer, Object> result = IcebergFileStats.toMap(idToTypeMapping, bounds);
        Assertions.assertNotNull(result);
    }

    @Test
    public void testGetEmptyTableStatistics() {
        IcebergStatisticProvider statisticProvider = new IcebergStatisticProvider();
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", "iceberg_catalog", "resource_name", "db_name",
                "table_name", "", Lists.newArrayList(), mockedNativeTableA, Maps.newHashMap());
        Map<ColumnRefOperator, Column> colRefToColumnMetaMap = new HashMap<ColumnRefOperator, Column>();
        ColumnRefOperator columnRefOperator1 = new ColumnRefOperator(3, IntegerType.INT, "id", true);
        ColumnRefOperator columnRefOperator2 = new ColumnRefOperator(4, StringType.STRING, "data", true);
        colRefToColumnMetaMap.put(columnRefOperator1, new Column("id", IntegerType.INT));
        colRefToColumnMetaMap.put(columnRefOperator2, new Column("data", StringType.STRING));

        GetRemoteFilesParams params = GetRemoteFilesParams.newBuilder().
                setTableVersionRange(TvrTableSnapshot.empty()).build();
        Statistics statistics = statisticProvider.getTableStatistics(icebergTable, colRefToColumnMetaMap,
                null, params);
        Assertions.assertEquals(1.0, statistics.getOutputRowCount(), 0.001);
    }

    // --- NDV fallback estimation tests (改动 C) ---

    @Test
    public void testNdvFallback_noPuffinNoStats_usesTypeFraction() {
        // IcebergFileStats with only recordCount: no type mapping, no min/max, no column sizes.
        // Expects type-fraction fallback: max(2, 10000 * 0.3) = 3000
        IcebergFileStats fileStats = new IcebergFileStats(10000);

        IcebergStatisticProvider statisticProvider = new IcebergStatisticProvider();
        mockedNativeTableB.newFastAppend().appendFile(FILE_B_1).commit();

        IcebergTable icebergTable = new IcebergTable(1, "srTableName", "iceberg_catalog", "resource_name", "db_name",
                "table_name", "", Lists.newArrayList(), mockedNativeTableB, Maps.newHashMap());
        TvrVersionRange version = TvrTableSnapshot.of(Optional.of(mockedNativeTableB.currentSnapshot().snapshotId()));
        GetRemoteFilesParams params = GetRemoteFilesParams.newBuilder().setTableVersionRange(version).build();

        PredicateSearchKey key = PredicateSearchKey.of(icebergTable.getCatalogDBName(),
                icebergTable.getCatalogTableName(), params);
        statisticProvider.putIcebergFileStats(key, fileStats);

        Map<ColumnRefOperator, Column> colRefToColumnMetaMap = new HashMap<>();
        ColumnRefOperator k1Ref = new ColumnRefOperator(3, IntegerType.INT, "k1", true);
        colRefToColumnMetaMap.put(k1Ref, new Column("k1", IntegerType.INT));

        Statistics statistics = statisticProvider.getTableStatistics(icebergTable, colRefToColumnMetaMap, null, params);
        ColumnStatistic k1Stat = statistics.getColumnStatistic(k1Ref);

        Assertions.assertTrue(k1Stat.getDistinctValuesCount() > 1.0,
                "NDV must be > 1 even without Puffin or column stats");
        Assertions.assertEquals(ColumnStatistic.StatisticType.ESTIMATE, k1Stat.getType());
        // type-fraction for INT: max(1, min(10000, 10000 * 0.3)) = 3000
        Assertions.assertEquals(3000.0, k1Stat.getDistinctValuesCount(), 0.001);
    }

    @Test
    public void testNdvFallback_singleRowTable_ndvNotExceedsRowCount() {
        // rowCount=1: type-fraction gives max(1, min(1, 1*0.3))=1, not 2 (the old Math.max(2.0,...) bug)
        IcebergFileStats fileStats = new IcebergFileStats(1);

        IcebergStatisticProvider statisticProvider = new IcebergStatisticProvider();
        mockedNativeTableB.newFastAppend().appendFile(FILE_B_1).commit();

        IcebergTable icebergTable = new IcebergTable(1, "srTableName", "iceberg_catalog", "resource_name", "db_name",
                "table_name", "", Lists.newArrayList(), mockedNativeTableB, Maps.newHashMap());
        TvrVersionRange version = TvrTableSnapshot.of(Optional.of(mockedNativeTableB.currentSnapshot().snapshotId()));
        GetRemoteFilesParams params = GetRemoteFilesParams.newBuilder().setTableVersionRange(version).build();

        PredicateSearchKey key = PredicateSearchKey.of(icebergTable.getCatalogDBName(),
                icebergTable.getCatalogTableName(), params);
        statisticProvider.putIcebergFileStats(key, fileStats);

        Map<ColumnRefOperator, Column> colRefToColumnMetaMap = new HashMap<>();
        ColumnRefOperator k1Ref = new ColumnRefOperator(3, IntegerType.INT, "k1", true);
        colRefToColumnMetaMap.put(k1Ref, new Column("k1", IntegerType.INT));

        Statistics statistics = statisticProvider.getTableStatistics(icebergTable, colRefToColumnMetaMap, null, params);
        ColumnStatistic k1Stat = statistics.getColumnStatistic(k1Ref);

        Assertions.assertTrue(k1Stat.getDistinctValuesCount() <= 1.0,
                "NDV must not exceed rowCount=1");
    }

    @Test
    public void testNdvFallback_rangeBased_integerSmallRange() {
        // k1 (fieldId=1, INT): min=1, max=100 → range=100; columnSizes huge → sizeNdv >> 100.
        // Expects range-based NDV = min(rowCount=10000, range=100) = 100.
        Map<Integer, org.apache.iceberg.types.Type.PrimitiveType> idToTypeMapping = getIdToTypeMappingB();
        List<Types.NestedField> nonPartitionCols = getNonPartitionColumnsB();

        IcebergFileStats fileStats = buildFileStats(idToTypeMapping, nonPartitionCols,
                10000, 100000,
                ImmutableMap.of(1, 1, 2, 0),
                ImmutableMap.of(1, 100, 2, 999),
                ImmutableMap.of(1, 0L, 2, 0L),
                ImmutableMap.of(1, 10000000L, 2, 10000000L));

        IcebergStatisticProvider statisticProvider = new IcebergStatisticProvider();
        mockedNativeTableB.newFastAppend().appendFile(FILE_B_1).commit();

        IcebergTable icebergTable = new IcebergTable(1, "srTableName", "iceberg_catalog", "resource_name", "db_name",
                "table_name", "", Lists.newArrayList(), mockedNativeTableB, Maps.newHashMap());
        TvrVersionRange version = TvrTableSnapshot.of(Optional.of(mockedNativeTableB.currentSnapshot().snapshotId()));
        GetRemoteFilesParams params = GetRemoteFilesParams.newBuilder().setTableVersionRange(version).build();

        PredicateSearchKey key = PredicateSearchKey.of(icebergTable.getCatalogDBName(),
                icebergTable.getCatalogTableName(), params);
        statisticProvider.putIcebergFileStats(key, fileStats);

        Map<ColumnRefOperator, Column> colRefToColumnMetaMap = new HashMap<>();
        ColumnRefOperator k1Ref = new ColumnRefOperator(3, IntegerType.INT, "k1", true);
        colRefToColumnMetaMap.put(k1Ref, new Column("k1", IntegerType.INT));

        Statistics statistics = statisticProvider.getTableStatistics(icebergTable, colRefToColumnMetaMap, null, params);
        ColumnStatistic k1Stat = statistics.getColumnStatistic(k1Ref);

        // rangeNdv = min(10000, 100)=100; sizeNdv = min(10000, 10000000/4)=10000; result = min(100,10000) = 100
        Assertions.assertEquals(100.0, k1Stat.getDistinctValuesCount(), 0.001);
        Assertions.assertEquals(ColumnStatistic.StatisticType.ESTIMATE, k1Stat.getType());
    }

    @Test
    public void testNdvFallback_sizeBasedWinsWhenRangeLarge() {
        // k1 (fieldId=1, INT): min=1, max=1000000 (large range > rowCount); columnSizes small.
        // rangeNdv = min(10000, 1000000)=10000; sizeNdv = min(10000, 2000/4)=500 → size wins.
        Map<Integer, org.apache.iceberg.types.Type.PrimitiveType> idToTypeMapping = getIdToTypeMappingB();
        List<Types.NestedField> nonPartitionCols = getNonPartitionColumnsB();

        IcebergFileStats fileStats = buildFileStats(idToTypeMapping, nonPartitionCols,
                10000, 100000,
                ImmutableMap.of(1, 1, 2, 0),
                ImmutableMap.of(1, 1000000, 2, 999),
                ImmutableMap.of(1, 0L, 2, 0L),
                ImmutableMap.of(1, 2000L, 2, 2000L));

        IcebergStatisticProvider statisticProvider = new IcebergStatisticProvider();
        mockedNativeTableB.newFastAppend().appendFile(FILE_B_1).commit();

        IcebergTable icebergTable = new IcebergTable(1, "srTableName", "iceberg_catalog", "resource_name", "db_name",
                "table_name", "", Lists.newArrayList(), mockedNativeTableB, Maps.newHashMap());
        TvrVersionRange version = TvrTableSnapshot.of(Optional.of(mockedNativeTableB.currentSnapshot().snapshotId()));
        GetRemoteFilesParams params = GetRemoteFilesParams.newBuilder().setTableVersionRange(version).build();

        PredicateSearchKey key = PredicateSearchKey.of(icebergTable.getCatalogDBName(),
                icebergTable.getCatalogTableName(), params);
        statisticProvider.putIcebergFileStats(key, fileStats);

        Map<ColumnRefOperator, Column> colRefToColumnMetaMap = new HashMap<>();
        ColumnRefOperator k1Ref = new ColumnRefOperator(3, IntegerType.INT, "k1", true);
        colRefToColumnMetaMap.put(k1Ref, new Column("k1", IntegerType.INT));

        Statistics statistics = statisticProvider.getTableStatistics(icebergTable, colRefToColumnMetaMap, null, params);
        ColumnStatistic k1Stat = statistics.getColumnStatistic(k1Ref);

        // sizeNdv = 2000/4 = 500 < rangeNdv=10000 → result = 500
        Assertions.assertEquals(500.0, k1Stat.getDistinctValuesCount(), 0.001);
        Assertions.assertEquals(ColumnStatistic.StatisticType.ESTIMATE, k1Stat.getType());
    }

    @Test
    public void testDoubleValue() {
        Assertions.assertEquals(1.0, convertObjectToOptionalDouble(Types.BooleanType.get(), true).get(), 0.001);
        Assertions.assertEquals(1.0, convertObjectToOptionalDouble(Types.IntegerType.get(), 1).get(), 0.001);
        Assertions.assertEquals(1.0, convertObjectToOptionalDouble(Types.LongType.get(), 1L).get(), 0.001);
        Assertions.assertEquals(1.0, convertObjectToOptionalDouble(Types.FloatType.get(), Float.valueOf("1")).get(), 0.001);
        Assertions.assertEquals(1.0, convertObjectToOptionalDouble(Types.DoubleType.get(), 1.0).get(), 0.001);
        Assertions.assertEquals(121.0, convertObjectToOptionalDouble(Types.DecimalType.of(5, 2), new BigDecimal(121)).get(),
                0.001);
        Assertions.assertFalse(convertObjectToOptionalDouble(Types.BinaryType.get(), "11").isPresent());
    }

    /**
     * Helper to build an IcebergFileStats directly (bypassing DataFiles.builder which may not
     * preserve column-level metrics in newer Iceberg versions).
     */
    private IcebergFileStats buildFileStats(
            Map<Integer, org.apache.iceberg.types.Type.PrimitiveType> idToTypeMapping,
            List<Types.NestedField> nonPartitionPrimitiveColumns,
            long recordCount, long size,
            Map<Integer, Object> minValues,
            Map<Integer, Object> maxValues,
            Map<Integer, Long> nullCounts,
            Map<Integer, Long> columnSizes) {
        return new IcebergFileStats(idToTypeMapping, nonPartitionPrimitiveColumns,
                recordCount, size, minValues, maxValues, nullCounts, columnSizes);
    }

    private Map<Integer, org.apache.iceberg.types.Type.PrimitiveType> getIdToTypeMappingB() {
        return mockedNativeTableB.schema().columns().stream()
                .filter(c -> c.type().isPrimitiveType())
                .collect(Collectors.toMap(Types.NestedField::fieldId, c -> c.type().asPrimitiveType()));
    }

    private List<Types.NestedField> getNonPartitionColumnsB() {
        return mockedNativeTableB.schema().columns().stream()
                .filter(c -> c.fieldId() != 2 && c.type().isPrimitiveType())
                .collect(Collectors.toList());
    }

    @Test
    public void testAverageRowSizeWithColumnSizes() {
        Map<Integer, org.apache.iceberg.types.Type.PrimitiveType> idToTypeMapping = getIdToTypeMappingB();
        List<Types.NestedField> nonPartitionCols = getNonPartitionColumnsB();

        IcebergFileStats fileStats = buildFileStats(idToTypeMapping, nonPartitionCols,
                2, 20,
                ImmutableMap.of(1, 1, 2, 2),
                ImmutableMap.of(1, 2, 2, 2),
                ImmutableMap.of(1, 0L, 2, 0L),
                ImmutableMap.of(1, 50L, 2, 50L));

        IcebergStatisticProvider statisticProvider = new IcebergStatisticProvider();
        mockedNativeTableB.newFastAppend().appendFile(FILE_B_1).commit();

        IcebergTable icebergTable = new IcebergTable(1, "srTableName", "iceberg_catalog", "resource_name", "db_name",
                "table_name", "", Lists.newArrayList(), mockedNativeTableB, Maps.newHashMap());

        TvrVersionRange version = TvrTableSnapshot.of(Optional.of(
                mockedNativeTableB.currentSnapshot().snapshotId()));
        GetRemoteFilesParams params = GetRemoteFilesParams.newBuilder()
                .setTableVersionRange(version)
                .build();

        PredicateSearchKey key = PredicateSearchKey.of(icebergTable.getCatalogDBName(),
                icebergTable.getCatalogTableName(), params);
        statisticProvider.putIcebergFileStats(key, fileStats);

        Map<ColumnRefOperator, Column> colRefToColumnMetaMap = new HashMap<>();
        ColumnRefOperator k1Ref = new ColumnRefOperator(3, IntegerType.INT, "k1", true);
        ColumnRefOperator k2Ref = new ColumnRefOperator(4, IntegerType.INT, "k2", true);
        colRefToColumnMetaMap.put(k1Ref, new Column("k1", IntegerType.INT));
        colRefToColumnMetaMap.put(k2Ref, new Column("k2", IntegerType.INT));

        Statistics statistics = statisticProvider.getTableStatistics(icebergTable, colRefToColumnMetaMap, null, params);

        // k1 (fieldId=1): averageRowSize = max(50.0/2, 4) = 25.0
        ColumnStatistic k1Stat = statistics.getColumnStatistic(k1Ref);
        Assertions.assertEquals(25.0, k1Stat.getAverageRowSize(), 0.001);

        // k2 (fieldId=2): also has columnSizes
        ColumnStatistic k2Stat = statistics.getColumnStatistic(k2Ref);
        Assertions.assertEquals(25.0, k2Stat.getAverageRowSize(), 0.001);
    }

    @Test
    public void testAverageRowSizeWithPartialColumnSizes() {
        Map<Integer, org.apache.iceberg.types.Type.PrimitiveType> idToTypeMapping = getIdToTypeMappingB();
        List<Types.NestedField> nonPartitionCols = getNonPartitionColumnsB();

        // File 1: 1000 rows with columnSizes
        IcebergFileStats fileStats = buildFileStats(idToTypeMapping, nonPartitionCols,
                1000, 5000,
                ImmutableMap.of(1, 1, 2, 2),
                ImmutableMap.of(1, 100, 2, 200),
                ImmutableMap.of(1, 0L, 2, 0L),
                ImmutableMap.of(1, 25000L, 2, 25000L));

        // File 2: 2000 rows without columnSizes (simulates older Iceberg writer)
        fileStats.incrementRecordCount(2000);
        fileStats.incrementSize(10000);
        // updateColumnSizes with null should NOT increment columnSizeRecordCounts
        IcebergStatisticProvider statisticProvider = new IcebergStatisticProvider();
        statisticProvider.updateColumnSizes(fileStats, null, 2000);

        // File 3: 1500 rows with columnSizes
        fileStats.incrementRecordCount(1500);
        fileStats.incrementSize(7500);
        statisticProvider.updateColumnSizes(fileStats, ImmutableMap.of(1, 37500L, 2, 37500L), 1500);

        // Total: recordCount=4500, columnSizeRecordCount=2500 (File1+File3)
        // columnSizes[1] = 25000 + 37500 = 62500
        // averageRowSize = max(62500/2500, 4) = max(25.0, 4) = 25.0
        // Without fix: 62500/4500 = 13.89 (underestimated)

        mockedNativeTableB.newFastAppend().appendFile(FILE_B_1).commit();
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", "iceberg_catalog", "resource_name", "db_name",
                "table_name", "", Lists.newArrayList(), mockedNativeTableB, Maps.newHashMap());

        TvrVersionRange version = TvrTableSnapshot.of(Optional.of(
                mockedNativeTableB.currentSnapshot().snapshotId()));
        GetRemoteFilesParams params = GetRemoteFilesParams.newBuilder()
                .setTableVersionRange(version)
                .build();

        PredicateSearchKey key = PredicateSearchKey.of(icebergTable.getCatalogDBName(),
                icebergTable.getCatalogTableName(), params);
        statisticProvider.putIcebergFileStats(key, fileStats);

        Map<ColumnRefOperator, Column> colRefToColumnMetaMap = new HashMap<>();
        ColumnRefOperator k1Ref = new ColumnRefOperator(3, IntegerType.INT, "k1", true);
        colRefToColumnMetaMap.put(k1Ref, new Column("k1", IntegerType.INT));

        Statistics statistics = statisticProvider.getTableStatistics(icebergTable, colRefToColumnMetaMap, null, params);

        ColumnStatistic k1Stat = statistics.getColumnStatistic(k1Ref);
        Assertions.assertEquals(25.0, k1Stat.getAverageRowSize(), 0.001);
    }

    @Test
    public void testAverageRowSizeWithoutColumnSizes() {
        IcebergFileStats fileStats = new IcebergFileStats(4);

        IcebergStatisticProvider statisticProvider = new IcebergStatisticProvider();
        mockedNativeTableB.newFastAppend().appendFile(FILE_B_5).commit();

        IcebergTable icebergTable = new IcebergTable(1, "srTableName", "iceberg_catalog", "resource_name", "db_name",
                "table_name", "", Lists.newArrayList(), mockedNativeTableB, Maps.newHashMap());

        TvrVersionRange version = TvrTableSnapshot.of(Optional.of(
                mockedNativeTableB.currentSnapshot().snapshotId()));
        GetRemoteFilesParams params = GetRemoteFilesParams.newBuilder()
                .setTableVersionRange(version)
                .build();

        PredicateSearchKey key = PredicateSearchKey.of(icebergTable.getCatalogDBName(),
                icebergTable.getCatalogTableName(), params);
        statisticProvider.putIcebergFileStats(key, fileStats);

        Map<ColumnRefOperator, Column> colRefToColumnMetaMap = new HashMap<>();
        ColumnRefOperator k1Ref = new ColumnRefOperator(3, IntegerType.INT, "k1", true);
        colRefToColumnMetaMap.put(k1Ref, new Column("k1", IntegerType.INT));

        Statistics statistics = statisticProvider.getTableStatistics(icebergTable, colRefToColumnMetaMap, null, params);

        // No columnSizes → fallback to type size (INT = 4 bytes)
        ColumnStatistic k1Stat = statistics.getColumnStatistic(k1Ref);
        Assertions.assertEquals(4.0, k1Stat.getAverageRowSize(), 0.001);
    }

    @Test
    public void testPerFieldColumnSizeRecordCounts() {
        // Use unpartitioned table (mockedNativeTableH) to include all columns
        List<Types.NestedField> allColumns = Lists.newArrayList(
                Types.NestedField.required(1, "k1", Types.IntegerType.get()),
                Types.NestedField.required(2, "k2", Types.IntegerType.get())
        );
        Map<Integer, org.apache.iceberg.types.Type.PrimitiveType> idToTypeMapping = allColumns.stream()
                .collect(Collectors.toMap(Types.NestedField::fieldId, c -> c.type().asPrimitiveType()));

        // File 1: 100 rows, both fields have columnSizes
        IcebergFileStats fileStats = buildFileStats(idToTypeMapping, allColumns,
                100, 1000,
                ImmutableMap.of(1, 1, 2, 1),
                ImmutableMap.of(1, 100, 2, 100),
                ImmutableMap.of(1, 0L, 2, 0L),
                ImmutableMap.of(1, 2500L, 2, 5000L));  // k1: 2500 bytes, k2: 5000 bytes

        IcebergStatisticProvider statisticProvider = new IcebergStatisticProvider();

        // File 2: 200 rows, only field 1 has columnSize
        fileStats.incrementRecordCount(200);
        fileStats.incrementSize(2000);
        statisticProvider.updateColumnSizes(fileStats, ImmutableMap.of(1, 5000L), 200);  // only k1

        // File 3: 300 rows, only field 2 has columnSize
        fileStats.incrementRecordCount(300);
        fileStats.incrementSize(3000);
        statisticProvider.updateColumnSizes(fileStats, ImmutableMap.of(2, 15000L), 300);  // only k2

        // Expected per-field record counts:
        // field 1: 100 (File1) + 200 (File2) = 300
        // field 2: 100 (File1) + 300 (File3) = 400

        // Expected columnSizes:
        // field 1: 2500 + 5000 = 7500
        // field 2: 5000 + 15000 = 20000

        // Expected averageRowSize:
        // field 1: max(7500/300, 4) = max(25.0, 4) = 25.0
        // field 2: max(20000/400, 4) = max(50.0, 4) = 50.0

        Assertions.assertEquals(300, fileStats.getColumnSizeRecordCount(1));
        Assertions.assertEquals(400, fileStats.getColumnSizeRecordCount(2));

        mockedNativeTableG.newFastAppend().appendFile(FILE_B_5).commit();
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", "iceberg_catalog", "resource_name", "db_name",
                "table_name", "", Lists.newArrayList(), mockedNativeTableG, Maps.newHashMap());

        TvrVersionRange version = TvrTableSnapshot.of(Optional.of(
                mockedNativeTableG.currentSnapshot().snapshotId()));
        GetRemoteFilesParams params = GetRemoteFilesParams.newBuilder()
                .setTableVersionRange(version)
                .build();

        PredicateSearchKey key = PredicateSearchKey.of(icebergTable.getCatalogDBName(),
                icebergTable.getCatalogTableName(), params);
        statisticProvider.putIcebergFileStats(key, fileStats);

        Map<ColumnRefOperator, Column> colRefToColumnMetaMap = new HashMap<>();
        ColumnRefOperator k1Ref = new ColumnRefOperator(3, IntegerType.INT, "k1", true);
        ColumnRefOperator k2Ref = new ColumnRefOperator(4, IntegerType.INT, "k2", true);
        colRefToColumnMetaMap.put(k1Ref, new Column("k1", IntegerType.INT));
        colRefToColumnMetaMap.put(k2Ref, new Column("k2", IntegerType.INT));

        Statistics statistics = statisticProvider.getTableStatistics(icebergTable, colRefToColumnMetaMap, null, params);

        ColumnStatistic k1Stat = statistics.getColumnStatistic(k1Ref);
        ColumnStatistic k2Stat = statistics.getColumnStatistic(k2Ref);

        // Per-field averageRowSize calculation
        Assertions.assertEquals(25.0, k1Stat.getAverageRowSize(), 0.001);
        Assertions.assertEquals(50.0, k2Stat.getAverageRowSize(), 0.001);
    }

    @Test
    public void testDateBoundsUseTheOptimizerEncodingInTheFeTimeZone() {
        java.util.TimeZone saved = java.util.TimeZone.getDefault();
        try {
            java.util.TimeZone.setDefault(java.util.TimeZone.getTimeZone("Asia/Shanghai"));
            int epochDay = (int) java.time.LocalDate.of(2026, 1, 1).toEpochDay();
            double bound = convertObjectToOptionalDouble(Types.DateType.get(), epochDay).get();
            // the same value a DATE '2026-01-01' predicate is encoded to, so a point range overlaps the bound
            Assertions.assertEquals(
                    com.starrocks.sql.optimizer.Utils.getLongFromDateTime(
                            java.time.LocalDate.of(2026, 1, 1).atStartOfDay()), bound, 0.0);
            Assertions.assertNotEquals(epochDay * 86400.0, bound, 0.0);
        } finally {
            java.util.TimeZone.setDefault(saved);
        }
    }

    @Test
    public void testTimestampBoundsUseTheOptimizerEncoding() {
        java.util.TimeZone saved = java.util.TimeZone.getDefault();
        try {
            java.util.TimeZone.setDefault(java.util.TimeZone.getTimeZone("Asia/Shanghai"));
            java.time.LocalDateTime wall = java.time.LocalDateTime.of(2026, 1, 1, 0, 0, 0, 123456000);
            long micros = wall.toEpochSecond(java.time.ZoneOffset.UTC) * 1_000_000L + 123456;
            double expected = com.starrocks.sql.optimizer.Utils.getLongFromDateTime(wall.withNano(0));
            // a wall time: the epoch second of that wall time in the FE time zone, without the fraction, like a
            // DATETIME literal
            Assertions.assertEquals(expected,
                    convertObjectToOptionalDouble(Types.TimestampType.withoutZone(), micros).get(), 0.0);
            // a negative epoch rounds down to the second that holds it
            long negMicros = -1_500_000L;
            Assertions.assertEquals(com.starrocks.sql.optimizer.Utils.getLongFromDateTime(
                            java.time.LocalDateTime.ofEpochSecond(-2, 0, java.time.ZoneOffset.UTC)),
                    convertObjectToOptionalDouble(Types.TimestampType.withoutZone(), negMicros).get(), 0.0);
            // a UTC instant keeps its epoch second
            Assertions.assertEquals(micros / 1e6,
                    convertObjectToOptionalDouble(Types.TimestampType.withZone(), micros).get(), 1e-6);
        } finally {
            java.util.TimeZone.setDefault(saved);
        }
    }

    @Test
    public void testNdvFallbackIgnoresBoundsAfterFileWithoutColumnMetrics() {
        Map<Integer, org.apache.iceberg.types.Type.PrimitiveType> idToTypeMapping = ImmutableMap.of(
                1, Types.IntegerType.get());
        List<Types.NestedField> nonPartCols = Lists.newArrayList(
                Types.NestedField.required(1, "k1", Types.IntegerType.get()));
        // a file where k1 is always 1, then a file without metrics: the [1, 1] range no longer bounds k1
        IcebergFileStats fileStats = buildFileStats(idToTypeMapping, nonPartCols, 100, 1000,
                ImmutableMap.of(1, 1), ImmutableMap.of(1, 1), ImmutableMap.of(1, 0L), null);
        fileStats.incrementRecordCount(200);
        fileStats.updateStats(fileStats.getMinValues(), null, null, 200, i -> i < 0);
        Assertions.assertFalse(fileStats.getMinValue(1).isPresent());
        Assertions.assertFalse(fileStats.getMaxValue(1).isPresent());

        ColumnStatistic k1Stat = getStatsForK1(fileStats).getColumnStatistics().values().iterator().next();
        Assertions.assertTrue(k1Stat.getDistinctValuesCount() > 1.0, "ndv " + k1Stat.getDistinctValuesCount());
    }

    @Test
    public void testBoundsNotUsedAfterFileWithoutColumnMetrics() {
        List<Types.NestedField> allColumns = Lists.newArrayList(Types.NestedField.required(1, "k1", Types.IntegerType.get()));
        Map<Integer, org.apache.iceberg.types.Type.PrimitiveType> idToTypeMapping = allColumns.stream()
                .collect(Collectors.toMap(Types.NestedField::fieldId, c -> c.type().asPrimitiveType()));
        IcebergFileStats fileStats = buildFileStats(idToTypeMapping, allColumns, 100, 1000,
                ImmutableMap.of(1, 1), ImmutableMap.of(1, 100), ImmutableMap.of(1, 0L), ImmutableMap.of(1, 2500L));
        Assertions.assertTrue(fileStats.canUseStats(1, fileStats.getMinValues()));
        Assertions.assertTrue(fileStats.canUseStats(1, fileStats.getMaxValues()));

        // a second file carries no metrics: the bounds of the first file say nothing about its values
        fileStats.incrementRecordCount(200);
        fileStats.updateStats(fileStats.getMinValues(), null, null, 200, i -> i < 0);
        Assertions.assertFalse(fileStats.hasValidColumnMetrics());
        Assertions.assertFalse(fileStats.canUseStats(1, fileStats.getMinValues()));
        Assertions.assertFalse(fileStats.canUseStats(1, fileStats.getMaxValues()));
    }

    @Test
    public void testColumnSizeRecordCountNotInflatedWhenStatsInvalid() {
        // Use all columns (no partition filtering)
        List<Types.NestedField> allColumns = Lists.newArrayList(
                Types.NestedField.required(1, "k1", Types.IntegerType.get()),
                Types.NestedField.required(2, "k2", Types.IntegerType.get())
        );
        Map<Integer, org.apache.iceberg.types.Type.PrimitiveType> idToTypeMapping = allColumns.stream()
                .collect(Collectors.toMap(Types.NestedField::fieldId, c -> c.type().asPrimitiveType()));

        // File 1: 100 rows with valid stats and columnSizes
        IcebergFileStats fileStats = buildFileStats(idToTypeMapping, allColumns,
                100, 1000,
                ImmutableMap.of(1, 1, 2, 1),
                ImmutableMap.of(1, 100, 2, 100),
                ImmutableMap.of(1, 0L, 2, 0L),
                ImmutableMap.of(1, 2500L, 2, 2500L));

        Assertions.assertTrue(fileStats.hasValidColumnMetrics());
        Assertions.assertEquals(100, fileStats.getColumnSizeRecordCount(1));

        IcebergStatisticProvider statisticProvider = new IcebergStatisticProvider();

        // File 2: 200 rows with null min/max stats (invalidates hasValidColumnMetrics)
        // but still has columnSizes
        fileStats.incrementRecordCount(200);
        fileStats.incrementSize(2000);
        // Simulate updateStats with null bounds which sets hasValidColumnMetrics = false
        fileStats.updateStats(fileStats.getMinValues(), null, null, 200, i -> i < 0);

        Assertions.assertFalse(fileStats.hasValidColumnMetrics());

        // Now updateColumnSizes should NOT add to columnSizeRecordCounts because hasValidColumnMetrics is false
        statisticProvider.updateColumnSizes(fileStats, ImmutableMap.of(1, 5000L, 2, 5000L), 200);

        // columnSizeRecordCount should still be 100 (only from File 1)
        Assertions.assertEquals(100, fileStats.getColumnSizeRecordCount(1));
        Assertions.assertEquals(100, fileStats.getColumnSizeRecordCount(2));

        // columnSizes should also not be updated (still 2500)
        Assertions.assertEquals(2500L, fileStats.getColumnSizes().get(1).longValue());
    }

    @Test
    public void testMissingBoundDropsOnlyItsSide() {
        List<Types.NestedField> allColumns = Lists.newArrayList(
                Types.NestedField.required(1, "k1", Types.IntegerType.get()),
                Types.NestedField.required(2, "k2", Types.IntegerType.get()),
                Types.NestedField.required(3, "k3", Types.IntegerType.get())
        );
        Map<Integer, org.apache.iceberg.types.Type.PrimitiveType> idToTypeMapping = allColumns.stream()
                .collect(Collectors.toMap(Types.NestedField::fieldId, c -> c.type().asPrimitiveType()));

        IcebergFileStats fileStats = buildFileStats(idToTypeMapping, allColumns,
                100, 1000,
                ImmutableMap.of(1, 1, 2, 1, 3, 1),
                ImmutableMap.of(1, 100, 2, 100, 3, 100),
                ImmutableMap.of(1, 0L, 2, 0L, 3, 0L),
                null);

        // File 2: k1 has no bounds (metrics mode none), k2 only an upper bound, k3 both bounds.
        Map<Integer, Long> nullCounts = ImmutableMap.of(2, 0L, 3, 0L);
        fileStats.updateStats(fileStats.getMinValues(), ImmutableMap.of(3, 0), nullCounts, 200, i -> i > 0);
        fileStats.updateStats(fileStats.getMaxValues(), ImmutableMap.of(2, 500, 3, 200), nullCounts, 200,
                i -> i < 0);

        // k1: neither side is known, not a one-sided range taken from file 1.
        Assertions.assertFalse(fileStats.getMinValue(1).isPresent());
        Assertions.assertFalse(fileStats.getMaxValue(1).isPresent());
        // k2: the min is unknown, the max still covers file 2.
        Assertions.assertFalse(fileStats.getMinValue(2).isPresent());
        Assertions.assertEquals(500.0, fileStats.getMaxValue(2).get(), 0.001);
        Assertions.assertEquals(0.0, fileStats.getMinValue(3).get(), 0.001);
        Assertions.assertEquals(200.0, fileStats.getMaxValue(3).get(), 0.001);

        // File 3 brings a lower bound for k1/k2 back: a side once unknown stays unknown.
        Map<Integer, Long> nullCounts3 = ImmutableMap.of(1, 0L, 2, 0L, 3, 0L);
        fileStats.updateStats(fileStats.getMinValues(), ImmutableMap.of(1, -5, 2, -5, 3, 5), nullCounts3, 10,
                i -> i > 0);
        fileStats.updateStats(fileStats.getMaxValues(), ImmutableMap.of(1, 50, 2, 50, 3, 50), nullCounts3, 10,
                i -> i < 0);
        Assertions.assertFalse(fileStats.getMinValue(1).isPresent());
        Assertions.assertFalse(fileStats.getMaxValue(1).isPresent());
        Assertions.assertFalse(fileStats.getMinValue(2).isPresent());
        Assertions.assertEquals(500.0, fileStats.getMaxValue(2).get(), 0.001);
    }

    @Test
    public void testAverageRowSizeFirstNullThenPresent() {
        List<Types.NestedField> allColumns = Lists.newArrayList(
                Types.NestedField.required(1, "k1", Types.IntegerType.get()),
                Types.NestedField.required(2, "k2", Types.IntegerType.get())
        );
        Map<Integer, org.apache.iceberg.types.Type.PrimitiveType> idToTypeMapping = allColumns.stream()
                .collect(Collectors.toMap(Types.NestedField::fieldId, c -> c.type().asPrimitiveType()));

        // File 1: 100 rows, valid min/max/null stats but NO columnSizes
        IcebergFileStats fileStats = buildFileStats(idToTypeMapping, allColumns,
                100, 1000,
                ImmutableMap.of(1, 1, 2, 1),
                ImmutableMap.of(1, 100, 2, 100),
                ImmutableMap.of(1, 0L, 2, 0L),
                null);

        Assertions.assertTrue(fileStats.getColumnSizes().isEmpty());
        Assertions.assertTrue(fileStats.hasValidColumnMetrics());

        IcebergStatisticProvider statisticProvider = new IcebergStatisticProvider();

        // File 2: 200 rows WITH columnSizes
        fileStats.incrementRecordCount(200);
        fileStats.incrementSize(2000);
        statisticProvider.updateColumnSizes(fileStats, ImmutableMap.of(1, 5000L, 2, 10000L), 200);

        // columnSizes should now be lazy-initialized with File 2's data
        Assertions.assertNotNull(fileStats.getColumnSizes());
        Assertions.assertEquals(5000L, fileStats.getColumnSizes().get(1).longValue());
        Assertions.assertEquals(10000L, fileStats.getColumnSizes().get(2).longValue());

        // columnSizeRecordCount should be 200 (only File 2)
        Assertions.assertEquals(200, fileStats.getColumnSizeRecordCount(1));
        Assertions.assertEquals(200, fileStats.getColumnSizeRecordCount(2));

        // File 3: 300 rows WITH columnSizes
        fileStats.incrementRecordCount(300);
        fileStats.incrementSize(3000);
        statisticProvider.updateColumnSizes(fileStats, ImmutableMap.of(1, 7500L, 2, 15000L), 300);

        // columnSizeRecordCount = 200 + 300 = 500
        Assertions.assertEquals(500, fileStats.getColumnSizeRecordCount(1));
        Assertions.assertEquals(500, fileStats.getColumnSizeRecordCount(2));

        // Verify averageRowSize through getTableStatistics
        mockedNativeTableG.newFastAppend().appendFile(FILE_B_5).commit();
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", "iceberg_catalog", "resource_name", "db_name",
                "table_name", "", Lists.newArrayList(), mockedNativeTableG, Maps.newHashMap());

        TvrVersionRange version = TvrTableSnapshot.of(Optional.of(
                mockedNativeTableG.currentSnapshot().snapshotId()));
        GetRemoteFilesParams params = GetRemoteFilesParams.newBuilder()
                .setTableVersionRange(version)
                .build();

        PredicateSearchKey key = PredicateSearchKey.of(icebergTable.getCatalogDBName(),
                icebergTable.getCatalogTableName(), params);
        statisticProvider.putIcebergFileStats(key, fileStats);

        Map<ColumnRefOperator, Column> colRefToColumnMetaMap = new HashMap<>();
        ColumnRefOperator k1Ref = new ColumnRefOperator(3, IntegerType.INT, "k1", true);
        ColumnRefOperator k2Ref = new ColumnRefOperator(4, IntegerType.INT, "k2", true);
        colRefToColumnMetaMap.put(k1Ref, new Column("k1", IntegerType.INT));
        colRefToColumnMetaMap.put(k2Ref, new Column("k2", IntegerType.INT));

        Statistics statistics = statisticProvider.getTableStatistics(icebergTable, colRefToColumnMetaMap, null, params);

        // k1: columnSizes = 5000 + 7500 = 12500, recordCount = 500
        //     averageRowSize = max(12500/500, 4) = max(25.0, 4) = 25.0
        ColumnStatistic k1Stat = statistics.getColumnStatistic(k1Ref);
        Assertions.assertEquals(25.0, k1Stat.getAverageRowSize(), 0.001);

        // k2: columnSizes = 10000 + 15000 = 25000, recordCount = 500
        //     averageRowSize = max(25000/500, 4) = max(50.0, 4) = 50.0
        ColumnStatistic k2Stat = statistics.getColumnStatistic(k2Ref);
        Assertions.assertEquals(50.0, k2Stat.getAverageRowSize(), 0.001);
    }

    // Helper: build an IcebergTable using mockedNativeTableB and register fileStats for it.
    private Statistics getStatsForK1(IcebergFileStats fileStats) {
        return getStatsForK1(fileStats, com.starrocks.type.IntegerType.INT);
    }

    private Statistics getStatsForK1(IcebergFileStats fileStats, com.starrocks.type.Type k1StarRocksType) {
        IcebergStatisticProvider statisticProvider = new IcebergStatisticProvider();
        mockedNativeTableB.newFastAppend().appendFile(FILE_B_1).commit();
        IcebergTable icebergTable = new IcebergTable(1, "srTableName", "iceberg_catalog", "resource_name", "db_name",
                "table_name", "", Lists.newArrayList(), mockedNativeTableB, Maps.newHashMap());
        TvrVersionRange version = TvrTableSnapshot.of(Optional.of(mockedNativeTableB.currentSnapshot().snapshotId()));
        GetRemoteFilesParams params = GetRemoteFilesParams.newBuilder().setTableVersionRange(version).build();
        statisticProvider.putIcebergFileStats(
                PredicateSearchKey.of(icebergTable.getCatalogDBName(), icebergTable.getCatalogTableName(), params),
                fileStats);
        Map<ColumnRefOperator, Column> colMap = new HashMap<>();
        // "k1" matches fieldId=1 in SCHEMA_B — getColFieldId resolves correctly
        ColumnRefOperator k1Ref = new ColumnRefOperator(3, k1StarRocksType, "k1", true);
        colMap.put(k1Ref, new Column("k1", k1StarRocksType));
        return statisticProvider.getTableStatistics(icebergTable, colMap, null, params);
    }

    @Test
    public void testNdvFallback_typeWidthHint_longTypeUses8Bytes() {
        // Override fieldId=1 to LongType (8 bytes). No min/max → Tier2.
        // sizeNdv = min(1000, 8000/8) = 1000.
        Map<Integer, org.apache.iceberg.types.Type.PrimitiveType> idToTypeMapping = ImmutableMap.of(
                1, Types.LongType.get());
        List<Types.NestedField> nonPartCols = Lists.newArrayList(
                Types.NestedField.required(1, "k1", Types.LongType.get()));
        IcebergFileStats fileStats = buildFileStats(idToTypeMapping, nonPartCols,
                1000, 10000,
                new HashMap<>(), new HashMap<>(),
                ImmutableMap.of(1, 0L),
                ImmutableMap.of(1, 8000L));

        ColumnStatistic k1Stat = getStatsForK1(fileStats, com.starrocks.type.IntegerType.BIGINT)
                .getColumnStatistics().values().iterator().next();

        // sizeNdv = min(1000, 8000/8) = 1000
        Assertions.assertEquals(1000.0, k1Stat.getDistinctValuesCount(), 0.001);
        Assertions.assertEquals(ColumnStatistic.StatisticType.ESTIMATE, k1Stat.getType());
    }

    @Test
    public void testNdvFallback_typeWidthHint_booleanTypeUses1Byte() {
        // Override fieldId=1 to BooleanType (1 byte). No min/max → Tier2.
        // sizeNdv = min(10000, 100/1) = 100.
        Map<Integer, org.apache.iceberg.types.Type.PrimitiveType> idToTypeMapping = ImmutableMap.of(
                1, Types.BooleanType.get());
        List<Types.NestedField> nonPartCols = Lists.newArrayList(
                Types.NestedField.required(1, "k1", Types.BooleanType.get()));
        IcebergFileStats fileStats = buildFileStats(idToTypeMapping, nonPartCols,
                10000, 100000,
                new HashMap<>(), new HashMap<>(),
                ImmutableMap.of(1, 0L),
                ImmutableMap.of(1, 100L));

        ColumnStatistic k1Stat = getStatsForK1(fileStats, com.starrocks.type.BooleanType.BOOLEAN)
                .getColumnStatistics().values().iterator().next();

        // BOOLEAN isRangeEstimable=true but min/max are NaN → skip Tier1.
        // Tier2: sizeNdv = min(10000, 100/1) = 100
        Assertions.assertEquals(100.0, k1Stat.getDistinctValuesCount(), 0.001);
        Assertions.assertEquals(ColumnStatistic.StatisticType.ESTIMATE, k1Stat.getType());
    }

    @Test
    public void testNdvFallback_toTypeCategory_floatUsesTypeFraction() {
        // Override fieldId=1 to FloatType → FLOAT_LIKE. No min/max, no colSizes → Tier3.
        Map<Integer, org.apache.iceberg.types.Type.PrimitiveType> idToTypeMapping = ImmutableMap.of(
                1, Types.FloatType.get());
        List<Types.NestedField> nonPartCols = Lists.newArrayList(
                Types.NestedField.required(1, "k1", Types.FloatType.get()));
        IcebergFileStats fileStats = buildFileStats(idToTypeMapping, nonPartCols,
                100, 1000, new HashMap<>(), new HashMap<>(), new HashMap<>(), null);

        ColumnStatistic k1Stat = getStatsForK1(fileStats, com.starrocks.type.FloatType.FLOAT)
                .getColumnStatistics().values().iterator().next();

        // FLOAT_LIKE → Tier3: 0.3 * 100 = 30
        Assertions.assertEquals(30.0, k1Stat.getDistinctValuesCount(), 0.001);
    }

    @Test
    public void testNdvFallback_toTypeCategory_stringUsesTypeFractionAndWidthZero() {
        // Override fieldId=1 to StringType → STRING_LIKE, typeWidthHint=0 (line 375).
        // No colSizes → Tier3: 0.5 * 100 = 50.
        Map<Integer, org.apache.iceberg.types.Type.PrimitiveType> idToTypeMapping = ImmutableMap.of(
                1, Types.StringType.get());
        List<Types.NestedField> nonPartCols = Lists.newArrayList(
                Types.NestedField.required(1, "k1", Types.StringType.get()));
        IcebergFileStats fileStats = buildFileStats(idToTypeMapping, nonPartCols,
                100, 1000, new HashMap<>(), new HashMap<>(), new HashMap<>(), null);

        ColumnStatistic k1Stat = getStatsForK1(fileStats, com.starrocks.type.VarcharType.VARCHAR)
                .getColumnStatistics().values().iterator().next();

        // STRING_LIKE → Tier3: 0.5 * 100 = 50
        Assertions.assertEquals(50.0, k1Stat.getDistinctValuesCount(), 0.001);
    }

    @Test
    public void testNdvFallback_toTypeCategory_dateRangeBased() {
        // Override fieldId=1 to DateType → DATE_IN_EPOCH_SECONDS.
        // IcebergFileStats expects Integer epoch-days for Date bounds; it converts to epoch-seconds internally.
        // 18262 = 2020-01-01, 18627 = 2021-01-01 → 365 days in 2020 (leap: 366 distinct days).
        int minEpochDays = 18262; // 2020-01-01
        int maxEpochDays = 18627; // 2021-01-01  (366 days later)
        Map<Integer, org.apache.iceberg.types.Type.PrimitiveType> idToTypeMapping = ImmutableMap.of(
                1, Types.DateType.get());
        List<Types.NestedField> nonPartCols = Lists.newArrayList(
                Types.NestedField.required(1, "k1", Types.DateType.get()));
        IcebergFileStats fileStats = buildFileStats(idToTypeMapping, nonPartCols,
                10000, 100000,
                ImmutableMap.of(1, minEpochDays),
                ImmutableMap.of(1, maxEpochDays),
                ImmutableMap.of(1, 0L),
                null);

        ColumnStatistic k1Stat = getStatsForK1(fileStats, com.starrocks.type.DateType.DATE)
                .getColumnStatistics().values().iterator().next();

        // DATE_IN_EPOCH_SECONDS: diff = (18627-18262)*86400s; diffInNativeUnits ÷86400 = 365 days → NDV = 366
        Assertions.assertEquals(366.0, k1Stat.getDistinctValuesCount(), 0.001);
    }

    @Test
    public void testNdvFallback_toTypeCategory_timestampRangeBased() {
        // Override fieldId=1 to TimestampType → TIMESTAMP_IN_EPOCH_MICROS.
        // IcebergFileStats publishes whole epoch-seconds (converted from epoch-µs).
        // 3600 seconds range (1 hour) → diff * 1_000_000 = 3600_000_000 distinct µs, capped at rowCount=100.
        Map<Integer, org.apache.iceberg.types.Type.PrimitiveType> idToTypeMapping = ImmutableMap.of(
                1, Types.TimestampType.withoutZone());
        List<Types.NestedField> nonPartCols = Lists.newArrayList(
                Types.NestedField.required(1, "k1", Types.TimestampType.withoutZone()));
        IcebergFileStats fileStats = buildFileStats(idToTypeMapping, nonPartCols,
                100, 1000,
                ImmutableMap.of(1, 1_000_000L),        // epoch-micros min (1 s)
                ImmutableMap.of(1, 3_601_000_000L),    // epoch-micros max (3601 s, 3600 s later)
                ImmutableMap.of(1, 0L),
                null);

        ColumnStatistic k1Stat = getStatsForK1(fileStats, com.starrocks.type.DateType.DATETIME)
                .getColumnStatistics().values().iterator().next();

        // Tier1: diff=3600s * 1_000_000 µs = 3.6B >> rowCount=100 → capped at 100
        Assertions.assertEquals(100.0, k1Stat.getDistinctValuesCount(), 0.001);
    }

}
