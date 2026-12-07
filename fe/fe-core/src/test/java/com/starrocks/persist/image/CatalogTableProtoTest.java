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

package com.starrocks.persist.image;

import com.google.common.collect.Lists;
import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.gson.JsonPrimitive;
import com.google.protobuf.ByteString;
import com.staros.proto.FileCacheInfo;
import com.staros.proto.FilePathInfo;
import com.staros.proto.FileStoreInfo;
import com.staros.proto.FileStoreType;
import com.staros.proto.S3FileStoreInfo;
import com.starrocks.catalog.BaseTableInfo;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.ColumnId;
import com.starrocks.catalog.DataProperty;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.ExpressionRangePartitionInfo;
import com.starrocks.catalog.ExpressionRangePartitionInfoV2;
import com.starrocks.catalog.Index;
import com.starrocks.catalog.ListPartitionInfo;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.MaterializedIndexMeta;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.RandomDistributionInfo;
import com.starrocks.catalog.RangeDistributionInfo;
import com.starrocks.catalog.RangePartitionInfo;
import com.starrocks.catalog.SinglePartitionInfo;
import com.starrocks.catalog.SyncMaterializedViewDefinition;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TabletMeta;
import com.starrocks.common.Config;
import com.starrocks.common.Pair;
import com.starrocks.common.tvr.TvrTableDelta;
import com.starrocks.common.tvr.TvrTableSnapshot;
import com.starrocks.lake.DataCacheInfo;
import com.starrocks.lake.LakeMaterializedView;
import com.starrocks.lake.LakeTable;
import com.starrocks.lake.LakeTablet;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.persist.gson.SubtypeNotFoundException;
import com.starrocks.persist.metablock.SRMetaBlockID;
import com.starrocks.persist.metablock.SRMetaBlockReaderV2;
import com.starrocks.persist.metablock.SRMetaBlockWriter;
import com.starrocks.persist.proto.AsyncRefreshContextPB;
import com.starrocks.persist.proto.DataCacheInfoPB;
import com.starrocks.persist.proto.IndexPB;
import com.starrocks.persist.proto.MaterializedIndexMetaPB;
import com.starrocks.persist.proto.OlapTableCorePB;
import com.starrocks.persist.proto.TablePB;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.optimizer.statistics.IMinMaxStatsMgr;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.thrift.TPersistentIndexType;
import com.starrocks.thrift.TStorageMedium;
import com.starrocks.thrift.TStorageType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.VarcharType;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static com.starrocks.persist.image.ProtoInstanceAssertions.assertInstances;

/**
 * Compares table definitions from real V2 metadata blocks and V3 section entries. Physical partitions
 * are stored separately from the V3 table entry.
 */
public class CatalogTableProtoTest {
    private static final String DB = "image_v3_tables";
    private static final SectionId TABLES = new SectionId(9000, "TEST_TABLES");
    @TempDir
    private Path tempDir;
    private static final Set<String> UNORDERED_PATHS = Set.of(
            "^\\$\\.refreshScheme\\.asyncRefreshContext\\.(baseTableInfoVisibleVersionMap"
                    + "|baseTableInfoTvrVersionRangeMap|tempBaseTableInfoTvrVersionRangeMap)$");

    private static ConnectContext connectContext;
    private static StarRocksAssert starRocksAssert;

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        connectContext = UtFrameUtils.createDefaultCtx();
        starRocksAssert = new StarRocksAssert(connectContext);
        starRocksAssert.withDatabase(DB).useDatabase(DB);

        starRocksAssert.withTable("CREATE TABLE range_tbl (dt date, k1 int, k2 varchar(20), v1 bigint,"
                + " INDEX idx_k2 (k2) USING BITMAP COMMENT 'bitmap on k2')"
                + " DUPLICATE KEY(dt, k1)"
                + " PARTITION BY RANGE(dt) (PARTITION p1 VALUES LESS THAN ('2024-01-01'),"
                + " PARTITION p2 VALUES LESS THAN ('2025-01-01'))"
                + " DISTRIBUTED BY HASH(k1) BUCKETS 3"
                + " PROPERTIES ('replication_num' = '1', 'bloom_filter_columns' = 'k2',"
                + " 'colocate_with' = 'image_v3_group')");
        starRocksAssert.alterTable("ALTER TABLE range_tbl ADD TEMPORARY PARTITION tp1"
                + " VALUES [('2025-01-01'), ('2026-01-01'))");
        starRocksAssert.withTable("CREATE TABLE list_tbl (id bigint, city varchar(20), v1 int)"
                + " DUPLICATE KEY(id, city)"
                + " PARTITION BY LIST (city) (PARTITION p_bj VALUES IN ('beijing'),"
                + " PARTITION p_sh VALUES IN ('shanghai', 'suzhou'))"
                + " DISTRIBUTED BY HASH(id) BUCKETS 2 PROPERTIES ('replication_num' = '1')");
        starRocksAssert.withTable("CREATE TABLE expr_tbl (dt datetime, k1 int, v1 int)"
                + " DUPLICATE KEY(dt, k1)"
                + " PARTITION BY date_trunc('day', dt)"
                + " DISTRIBUTED BY HASH(k1) BUCKETS 2 PROPERTIES ('replication_num' = '1')");
        starRocksAssert.withTable("CREATE TABLE expr_v2_tbl (busness_date varchar(8), v1 int)"
                + " DUPLICATE KEY(busness_date)"
                + " PARTITION BY RANGE(str2date(busness_date, '%Y%m%d'))"
                + " (PARTITION p2025 VALUES [('0000-01-01'), ('2026-01-01')),"
                + " PARTITION p2026 VALUES [('2026-01-01'), ('2027-01-01')))"
                + " DISTRIBUTED BY RANDOM PROPERTIES ('replication_num' = '1')");
        starRocksAssert.withTable("CREATE TABLE pk_tbl (id bigint NOT NULL AUTO_INCREMENT, name varchar(32),"
                + " score int, created datetime NOT NULL DEFAULT current_timestamp, gen_col bigint AS score * 2)"
                + " PRIMARY KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 2 ORDER BY (name)"
                + " PROPERTIES ('replication_num' = '1', 'enable_persistent_index' = 'true')");
        starRocksAssert.withTable("CREATE TABLE agg_tbl (k1 int, k2 date, v_sum bigint SUM, v_hll hll HLL_UNION,"
                + " v_bitmap bitmap BITMAP_UNION, v_max decimal(18, 4) MAX)"
                + " AGGREGATE KEY(k1, k2) DISTRIBUTED BY HASH(k1) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        // DEFERRED MANUAL: an automatic refresh would add partitions to the view in the background while the test
        // takes its two snapshots.
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW mv1 PARTITION BY dt"
                + " DISTRIBUTED BY HASH(k1) BUCKETS 2 REFRESH DEFERRED MANUAL"
                + " PROPERTIES ('replication_num' = '1', 'partition_refresh_number' = '2')"
                + " AS SELECT dt, k1, sum(v1) AS total FROM range_tbl GROUP BY dt, k1");
        starRocksAssert.withView("CREATE VIEW v1 (a, b) COMMENT 'image v3 view' AS SELECT k1, k2 FROM range_tbl");
        starRocksAssert.withTable("CREATE EXTERNAL TABLE mysql_tbl (k1 int, k2 varchar(10)) ENGINE = mysql"
                + " PROPERTIES ('host' = '127.0.0.1', 'port' = '3306', 'user' = 'u', 'password' = 'p',"
                + " 'database' = 'd', 'table' = 't')");
    }

    private static Table getTable(String name) {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB);
        return GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), name);
    }

    private static Table viaV2(Table table) throws Exception {
        UtFrameUtils.PseudoImage image = new UtFrameUtils.PseudoImage();
        SRMetaBlockWriter writer = image.getImageWriter().getBlockWriter(SRMetaBlockID.LOCAL_META_STORE, 1);
        writer.writeJson(table);
        writer.close();
        SRMetaBlockReaderV2 reader = new SRMetaBlockReaderV2(image.getJsonReader());
        Table copy = reader.readJson(Table.class);
        reader.close();
        return copy;
    }

    private Table viaProto(Table table) throws Exception {
        Path file = LoadImageTestSupport.save(tempDir, writer -> {
            try (SectionWriter section = writer.beginSection(TABLES)) {
                section.writeEntry(assertInstances(table.toProto()));
            }
        });
        List<TablePB> entries = new ArrayList<>();
        LoadImageTestSupport.load(file, List.of(Pair.create(TABLES,
                section -> section.readEntries(TablePB.parser(), entries::add))));
        Assertions.assertEquals(1, entries.size());
        return Table.fromProto(entries.get(0));
    }

    private void assertTableEquivalent(Table table) throws Exception {
        Table actual = viaProto(table);
        Table expected = viaV2(table);
        Assertions.assertEquals(expected.getClass(), actual.getClass(), table.getName());
        if (expected instanceof OlapTable v2 && actual instanceof OlapTable v3) {
            Assertions.assertTrue(v3.getPartitions().isEmpty());
            Assertions.assertTrue(v3.getTempPartitions().isEmpty());
            // The V2 table includes partitions. Supply those separately to compare the complete table definition.
            for (Partition partition : v2.getPartitions()) {
                v3.addPartitionForImageLoad(partition);
                Assertions.assertSame(partition, v3.getPartition(partition.getName()));
                for (PhysicalPartition physical : partition.getSubPartitions()) {
                    Assertions.assertSame(physical, v3.getPhysicalPartition(physical.getId()));
                }
            }
            for (Partition partition : v2.getTempPartitions()) {
                v3.addTempPartition(partition);
            }
        }
        GsonEquivalence.assertEquivalent(expected, actual, Set.of(), UNORDERED_PATHS);
    }

    @Test
    public void testTableDefinitionWireNumbers() {
        Assertions.assertEquals(17, OlapTableCorePB.ZSTD_COMPRESSION_COLUMNS_FIELD_NUMBER);
        Assertions.assertEquals(18, OlapTableCorePB.ZSTD_COMPRESSION_PAGE_SIZES_FIELD_NUMBER);
        Assertions.assertEquals(15, MaterializedIndexMetaPB.SYNC_MV_DEFINITION_FIELD_NUMBER);
        Assertions.assertEquals(16, MaterializedIndexMetaPB.SYNC_MV_REQUIRED_TXN_ID_FIELD_NUMBER);
    }

    @Test
    public void testMissingAndExplicitSecondaryIndexId() throws Exception {
        Assertions.assertEquals(-1L, GsonUtils.GSON.fromJson("{}", Index.class).getIndexId());
        Assertions.assertEquals(-1L, Index.fromProto(IndexPB.parseFrom(new byte[0])).getIndexId());
        for (long id : List.of(-1L, 0L, 9L)) {
            Index source = new Index();
            source.setIndexId(id);
            IndexPB saved = IndexPB.parseFrom(source.toProto().toByteArray());
            Assertions.assertTrue(saved.hasIndexId());
            Assertions.assertEquals(id, Index.fromProto(saved).getIndexId());
        }
    }

    @Test
    public void testMultiColumnAndTemporaryListPartitionMetadata() throws Exception {
        starRocksAssert.withTable("CREATE TABLE multi_list_tbl (region VARCHAR(16), code INT, v BIGINT) "
                + "DUPLICATE KEY(region, code) PARTITION BY LIST(region, code) "
                + "(PARTITION p1 VALUES IN (('west','1'), ('east','2'))) "
                + "DISTRIBUTED BY HASH(region) BUCKETS 1 PROPERTIES ('replication_num'='1')");
        starRocksAssert.alterTable("ALTER TABLE multi_list_tbl ADD TEMPORARY PARTITION p_tmp "
                + "VALUES IN (('north','3'), ('south','4'))");
        OlapTable source = (OlapTable) getTable("multi_list_tbl");
        long formalId = source.getPartition("p1").getId();
        long tempId = source.getPartition("p_tmp", true).getId();
        Map<Long, List<List<String>>> values = Map.of(
                formalId, List.of(List.of("west", "1"), List.of("east", "2")),
                tempId, List.of(List.of("north", "3"), List.of("south", "4")));

        for (Table restored : List.of(viaProto(source), viaV2(source))) {
            ListPartitionInfo info = (ListPartitionInfo) ((OlapTable) restored).getPartitionInfo();
            Assertions.assertEquals(values, info.getIdToMultiValues());
            Assertions.assertEquals(List.of(formalId), info.getPartitionIds(false));
            Assertions.assertEquals(List.of(tempId), info.getPartitionIds(true));
        }
    }

    @Test
    public void testLakePartitionStorageCache() throws Exception {
        LakeTable source = newLakeTable(KeysType.DUP_KEYS);
        long partitionId = source.getPartitions().iterator().next().getId();
        DataCacheInfo expected = new DataCacheInfo(true, true);
        source.getPartitionInfo().addPartition(partitionId, new DataProperty(TStorageMedium.SSD), (short) 1, expected);

        for (Table restored : List.of(viaProto(source), viaV2(source))) {
            DataCacheInfo actual = ((LakeTable) restored).getPartitionInfo().getDataCacheInfo(partitionId);
            Assertions.assertNotNull(actual);
            Assertions.assertEquals(expected.getCacheInfo(), actual.getCacheInfo());
        }
    }

    @Test
    public void testColumnCompressionAndSessionId() throws Exception {
        LakeTable source = newLakeTable(KeysType.DUP_KEYS);
        ColumnId column = source.getBaseSchema().get(0).getColumnId();
        Set<ColumnId> columns = Set.of(column);
        Map<ColumnId, Integer> pageSizes = Map.of(column, 32768);
        UUID session = UUID.fromString("60a1de62-311b-4d39-9452-f02141dc6524");
        source.setZstdCompressionColumns(columns, pageSizes);
        source.setSessionId(session);

        for (Table restored : List.of(viaProto(source), viaV2(source))) {
            LakeTable table = (LakeTable) restored;
            Assertions.assertEquals(columns, table.getZstdCompressionColumnIds());
            Assertions.assertEquals(pageSizes, table.getZstdCompressionPageSizes());
            Assertions.assertEquals(session, table.getSessionId());
        }
    }

    @Test
    public void testSyncMvDefinitionAndRequiredTxnId() throws Exception {
        OlapTable source = newLakeTable(KeysType.DUP_KEYS);
        long rollupId = 700021L;
        Column key = new Column("c0", IntegerType.BIGINT);
        Column derived = new Column("derived", IntegerType.BIGINT);
        derived.setDefineExpr(SqlParser.parseSqlToExpr("c0 + 2", 0));
        source.setIndexMeta(rollupId, "rollup", List.of(key, derived), 0, 0, (short) 1,
                TStorageType.COLUMN, KeysType.DUP_KEYS);
        MaterializedIndexMeta meta = source.getIndexMetaByMetaId(rollupId);
        Expr where = SqlParser.parseSqlToExpr("c0 > 0", 0);
        SyncMaterializedViewDefinition definition = SyncMaterializedViewDefinition.capture(meta.getSchema(), where);
        meta.setSyncMvDefinition(definition);
        meta.setSyncMvRequiredTxnId(73001L);
        // The persisted predicate preserves the analyzed width of the literal.
        Expr expectedPredicate = SqlParser.parseSqlToExpr("c0 > CAST(0 AS TINYINT)", 0);

        for (Table restored : List.of(viaProto(source), viaV2(source))) {
            MaterializedIndexMeta rollup = ((OlapTable) restored).getIndexMetaByMetaId(rollupId);
            Assertions.assertEquals(73001L, rollup.getSyncMvRequiredTxnId());
            Assertions.assertNotNull(rollup.getSyncMvDefinition());
            Assertions.assertEquals(definition.projectionSql(derived), rollup.getSyncMvDefinition().projectionSql(derived));
            Assertions.assertEquals(expectedPredicate, rollup.getWhereClause());
        }
    }

    @Test
    public void testOlapTablesMatchGson() throws Exception {
        OlapTable rangeTable = (OlapTable) getTable("range_tbl");
        Assertions.assertTrue(rangeTable.getPartitionInfo() instanceof RangePartitionInfo);
        Assertions.assertEquals(1, rangeTable.getTempPartitions().size());
        assertTableEquivalent(rangeTable);

        OlapTable listTable = (OlapTable) getTable("list_tbl");
        Assertions.assertTrue(listTable.getPartitionInfo() instanceof ListPartitionInfo);
        assertTableEquivalent(listTable);

        OlapTable exprTable = (OlapTable) getTable("expr_tbl");
        Assertions.assertTrue(exprTable.getPartitionInfo() instanceof ExpressionRangePartitionInfo);
        assertTableEquivalent(exprTable);

        OlapTable exprV2Table = (OlapTable) getTable("expr_v2_tbl");
        Assertions.assertTrue(exprV2Table.getPartitionInfo() instanceof ExpressionRangePartitionInfoV2);
        assertTableEquivalent(exprV2Table);

        assertTableEquivalent(getTable("pk_tbl"));
        assertTableEquivalent(getTable("agg_tbl"));
    }

    @Test
    public void testMaterializedViewMatchesGson() throws Exception {
        Table mv = getTable("mv1");
        Assertions.assertTrue(mv instanceof MaterializedView);
        assertTableEquivalent(mv);
        // The transient state is rebuilt the way the GSON hook does it.
        MaterializedView actual = (MaterializedView) viaProto(mv);
        Assertions.assertFalse(actual.getPartitionExprMaps().isEmpty());
        Assertions.assertEquals(1, actual.getPartitionRefTableExprs().size());
    }

    @Test
    public void testRefreshHistoryAndPendingRefreshOwnerMatchV2() throws Exception {
        MaterializedView source = (MaterializedView) viaV2(getTable("mv1"));
        source.setQueryOutputIndices(List.of(2, 0, 1));
        source.setCurrentRefreshMode(MaterializedView.RefreshMode.INCREMENTAL);
        source.setInactiveAndReason("refresh paused");
        MaterializedView.MvRefreshScheme scheme = source.getRefreshScheme();
        scheme.setLastRefreshTime(117);
        scheme.setLastFreshnessConfirmedAt(103);
        MaterializedView.AsyncRefreshContext context = scheme.getAsyncRefreshContext();
        context.setStartTime(90);
        context.setStep(3);
        context.setTimeUnit("HOUR");
        BaseTableInfo external = new BaseTableInfo("iceberg", "db", "events", "events:123");
        MaterializedView.BasePartitionInfo version = new MaterializedView.BasePartitionInfo(7, 10, 83);
        version.setFileNumber(5);
        version.setExtLastFileModifiedTime(82);
        context.getBaseTableVisibleVersionMap().put(9L, Map.of("p1", version));
        context.getBaseTableInfoVisibleVersionMap().put(external, Map.of("p2", version));
        context.getMvPartitionNameRefBaseTablePartitionMap().put("mv_p", Set.of("p2"));
        context.getBaseTableInfoTvrVersionRangeMap().put(external, TvrTableSnapshot.of(17L));
        context.replaceTempBaseTableInfoTvrDeltaMap("refresh-owner", Map.of(external, TvrTableDelta.of(17, 23)));

        assertTableEquivalent(source);
        MaterializedView restored = (MaterializedView) viaProto(source);
        MaterializedView.AsyncRefreshContext actual = restored.getRefreshScheme().getAsyncRefreshContext();
        Assertions.assertEquals("refresh-owner", actual.getTempTvrOwnerStartTaskRunId());
        Assertions.assertEquals(TvrTableDelta.of(17, 23), actual.getTempBaseTableInfoTvrDeltaMap().get(external));
        Assertions.assertFalse(restored.isActive());
    }

    @Test
    public void testJdbcRefreshHistoryPreservesEmptyPartitionKey() throws Exception {
        MaterializedView source = (MaterializedView) viaV2(getTable("mv1"));
        BaseTableInfo base = new BaseTableInfo("jdbc_catalog", "db", "events", "events");
        source.getRefreshScheme().getAsyncRefreshContext().getBaseTableInfoVisibleVersionMap().put(base, Map.of(
                "", new MaterializedView.BasePartitionInfo(1, 10, 100),
                "MAXVALUE", new MaterializedView.BasePartitionInfo(2, 20, 200)));

        MaterializedView v2 = (MaterializedView) viaV2(source);
        MaterializedView v3 = (MaterializedView) viaProto(v2);
        for (MaterializedView restored : List.of(v2, v3)) {
            var versions = restored.getRefreshScheme().getAsyncRefreshContext()
                    .getBaseTableInfoVisibleVersionMap().get(base);
            Assertions.assertEquals(Set.of("", "MAXVALUE"), versions.keySet());
            Assertions.assertEquals(10, versions.get("").getVersion());
            Assertions.assertEquals(20, versions.get("MAXVALUE").getVersion());
        }
    }

    @Test
    public void testRefreshHistorySkipsIncompletePartitionVersions() {
        AsyncRefreshContextPB.Builder context = AsyncRefreshContextPB.newBuilder();
        var versions = context.addBaseTableVisibleVersionMapBuilder().setBaseTableId(9);
        versions.addPartitionsBuilder().getInfoBuilder().setVersion(10);
        versions.addPartitionsBuilder().setPartitionName("missing_info");

        var restored = MaterializedView.AsyncRefreshContext.fromProto(context.build());
        Assertions.assertTrue(restored.getBaseTableVisibleVersionMap().get(9L).isEmpty());
    }

    @Test
    public void testViewAndMysqlTableMatchGson() throws Exception {
        assertTableEquivalent(getTable("v1"));
        assertTableEquivalent(getTable("mysql_tbl"));
    }

    @Test
    public void testExternalTablesFromGsonDocumentsMatchGson() throws Exception {
        // The external table kinds whose DDL needs a live external system: start from the v2 (GSON) document of a
        // cluster table, keep the Table fields and swap in the class-specific ones.
        JsonObject base = GsonUtils.GSON.toJsonTree(getTable("v1"), Table.class).getAsJsonObject();
        for (String viewField : new String[] {"o", "i", "m", "s"}) {
            base.remove(viewField);
        }

        JsonObject es = base.deepCopy();
        es.addProperty("clazz", "EsTable");
        es.addProperty("type", "ELASTICSEARCH");
        JsonObject tableContext = new JsonObject();
        tableContext.addProperty("hosts", "http://127.0.0.1:9200,http://127.0.0.2:9200");
        tableContext.addProperty("userName", "u");
        tableContext.addProperty("passwd", "p");
        tableContext.addProperty("indexName", "idx1");
        tableContext.addProperty("mappingType", "_doc");
        tableContext.addProperty("transport", "http");
        tableContext.addProperty("majorVersion", "7.10.0");
        tableContext.addProperty("enableDocValueScan", "true");
        tableContext.addProperty("enableKeywordSniff", "false");
        tableContext.addProperty("maxDocValueFields", "30");
        tableContext.addProperty("es.nodes.wan.only", "true");
        es.add("tc", tableContext);
        es.add("p", GsonUtils.GSON.toJsonTree(new SinglePartitionInfo()));

        JsonObject hive = base.deepCopy();
        hive.addProperty("clazz", "HiveTable");
        hive.addProperty("type", "HIVE");
        hive.addProperty("dn", "hive_db");
        hive.addProperty("tn", "hive_tbl");
        hive.addProperty("rn", "hive_resource");
        hive.addProperty("tl", "hdfs://ns/warehouse/hive_tbl");
        hive.add("pcn", stringArray("dt"));
        hive.add("dcn", stringArray("k1", "k2"));
        JsonObject hiveProperties = new JsonObject();
        hiveProperties.addProperty("hive.metastore.uris", "thrift://127.0.0.1:9083");
        hive.add("prop", hiveProperties);
        hive.add("sp", new JsonObject());
        hive.addProperty("asj", "{\"type\":\"record\"}");

        JsonObject hudi = base.deepCopy();
        hudi.addProperty("clazz", "HudiTable");
        hudi.addProperty("type", "HUDI");
        hudi.addProperty("dn", "hudi_db");
        hudi.addProperty("tn", "hudi_tbl");
        hudi.addProperty("rn", "hudi_resource");
        hudi.add("pcn", stringArray());
        hudi.add("dcn", stringArray("k1", "k2"));
        JsonObject hudiProperties = new JsonObject();
        hudiProperties.addProperty("hudi.table.type", "COPY_ON_WRITE");
        hudi.add("prop", hudiProperties);

        JsonObject iceberg = base.deepCopy();
        iceberg.addProperty("clazz", "IcebergTable");
        iceberg.addProperty("type", "ICEBERG");
        iceberg.addProperty("dn", "ice_db");
        iceberg.addProperty("tn", "ice_tbl");
        iceberg.addProperty("rn", "ice_resource");
        JsonObject icebergProperties = new JsonObject();
        icebergProperties.addProperty("iceberg.catalog.type", "hive");
        iceberg.add("prop", icebergProperties);

        JsonObject jdbc = base.deepCopy();
        jdbc.addProperty("clazz", "JDBCTable");
        jdbc.addProperty("type", "JDBC");
        jdbc.addProperty("tn", "jdbc_tbl");
        jdbc.addProperty("rn", "jdbc_resource");
        jdbc.addProperty("qt", true);

        JsonObject file = base.deepCopy();
        file.addProperty("clazz", "FileTable");
        file.addProperty("type", "FILE");
        JsonObject fileProperties = new JsonObject();
        fileProperties.addProperty("path", "s3://bucket/dir/");
        fileProperties.addProperty("format", "parquet");
        file.add("fp", fileProperties);

        for (JsonObject document : List.of(es, hive, hudi, iceberg, jdbc, file)) {
            assertTableEquivalent(GsonUtils.GSON.fromJson(document, Table.class));
        }
    }

    @Test
    public void testExternalOlapTableFromGsonDocumentMatchesGson() throws Exception {
        // An OLAP_EXTERNAL table is an OlapTable plus the remote table info.
        JsonObject document = GsonUtils.GSON.toJsonTree(getTable("range_tbl"), Table.class).getAsJsonObject();
        document.addProperty("clazz", "ExternalOlapTable");
        document.addProperty("type", "OLAP_EXTERNAL");
        JsonObject externalInfo = new JsonObject();
        externalInfo.addProperty("ht", "10.0.0.1");
        externalInfo.addProperty("pt", 9020);
        externalInfo.addProperty("us", "root");
        externalInfo.addProperty("pw", "");
        externalInfo.addProperty("db", "remote_db");
        externalInfo.addProperty("tb", "remote_tbl");
        externalInfo.addProperty("dbi", 10001);
        externalInfo.addProperty("tbi", 10002);
        externalInfo.addProperty("tbt", "OLAP");
        document.add("ef", externalInfo);

        assertTableEquivalent(GsonUtils.GSON.fromJson(document, Table.class));
    }

    @Test
    public void testLakeTablesMatchGson() throws Exception {
        LakeTable lakeTable = newLakeTable(KeysType.DUP_KEYS);
        assertTableEquivalent(lakeTable);
        LakeTable actual = (LakeTable) viaProto(lakeTable);
        Assertions.assertTrue(actual.getDefaultDistributionInfo() instanceof RangeDistributionInfo);
        Assertions.assertNotNull(actual.getTableProperty().getStorageInfo().getFilePathInfo());

        LakeMaterializedView lakeMv = newLakeMaterializedView();
        assertTableEquivalent(lakeMv);
    }

    @Test
    public void testLakePrimaryKeyIndexRecoveryMatchesV2() throws Exception {
        LakeTable source = newLakeTable(KeysType.PRIMARY_KEYS);
        source.setEnablePersistentIndex(false);
        source.setPersistentIndexType(TPersistentIndexType.LOCAL);
        LakeTable v3 = (LakeTable) viaProto(source);
        LakeTable v2 = (LakeTable) viaV2(source);
        for (LakeTable copy : List.of(v3, v2)) {
            Assertions.assertTrue(copy.enablePersistentIndex());
            Assertions.assertEquals(TPersistentIndexType.CLOUD_NATIVE, copy.getPersistentIndexType());
        }
    }

    @Test
    public void testImagePartitionAttachmentDoesNotInvalidateServingStatistics() throws Exception {
        OlapTable source = (OlapTable) getTable("range_tbl");
        OlapTable restored = (OlapTable) viaProto(source);
        Partition partition = source.getPartitions().iterator().next();
        try (MockedStatic<IMinMaxStatsMgr> stats = Mockito.mockStatic(IMinMaxStatsMgr.class)) {
            restored.addPartitionForImageLoad(partition);
            stats.verifyNoInteractions();
            Assertions.assertSame(partition, restored.getPartition(partition.getName()));
            restored.addPartition(partition);
            stats.verify(() -> IMinMaxStatsMgr.invalidateTable(restored));
        }
    }

    @Test
    public void testUnknownNestedPartitionKindHonorsTheReaderPolicy() throws Exception {
        TablePB valid = getTable("range_tbl").toProto();
        TablePB.Builder future = valid.toBuilder();
        future.getOlapBuilder().getOlapBuilder().getPartitionInfoBuilder().setKindValue(999);
        Path path = LoadImageTestSupport.save(tempDir, writer -> {
            try (SectionWriter section = writer.beginSection(TABLES)) {
                section.writeEntry(valid);
                section.writeEntry(future.build());
                section.writeEntry(getTable("list_tbl").toProto());
            }
        });
        List<String> names = new ArrayList<>();
        List<Pair<SectionId, SectionLoader>> loaders = List.of(Pair.create(TABLES, section ->
                section.readEntries(TablePB.parser(), pb -> {
                    try {
                        names.add(Table.fromProto(pb).getName());
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                })));
        boolean previous = Config.metadata_ignore_unknown_subtype;
        try {
            Config.metadata_ignore_unknown_subtype = false;
            ImageFormatException failure = Assertions.assertThrows(ImageFormatException.class,
                    () -> LoadImageTestSupport.load(path, loaders));
            Assertions.assertInstanceOf(SubtypeNotFoundException.class, failure.getCause());
            Assertions.assertEquals(List.of("range_tbl"), names);
            names.clear();
            Config.metadata_ignore_unknown_subtype = true;
            LoadImageTestSupport.load(path, loaders);
            Assertions.assertEquals(List.of("range_tbl", "list_tbl"), names);
        } finally {
            Config.metadata_ignore_unknown_subtype = previous;
        }
    }

    @Test
    public void testDamagedPartitionBoundaryDoesNotBecomeAnUnboundedRange() throws Exception {
        TablePB.Builder table = getTable("range_tbl").toProto().toBuilder();
        var range = table.getOlapBuilder().getOlapBuilder().getPartitionInfoBuilder().getRangeBuilder().getRangeBuilder();
        long id = range.getIdToRangeMap().keySet().iterator().next();
        range.putIdToRange(id, ByteString.EMPTY);
        Assertions.assertThrows(InvalidImageRangeException.class, () -> Table.fromProto(table.build()));
    }

    private static LakeTable newLakeTable(KeysType keysType) {
        long tableId = 700001L;
        long partitionId = 700010L;
        long physicalPartitionId = 700011L;
        long indexId = 700020L;
        List<Column> columns = Lists.newArrayList(
                new Column("c0", IntegerType.BIGINT, true, null, null, false, null, "key", 1),
                new Column("c1", VarcharType.VARCHAR, false, null, null, true, null, "", 2));
        LakeTable lakeTable = new LakeTable(tableId, "lake_range_tbl", columns, keysType,
                new SinglePartitionInfo(), new RangeDistributionInfo(), null);
        MaterializedIndex baseIndex = new MaterializedIndex(indexId, indexId, MaterializedIndex.IndexState.NORMAL,
                PhysicalPartition.INVALID_SHARD_GROUP_ID);
        lakeTable.setBaseIndexMetaId(baseIndex.getMetaId());
        lakeTable.setIndexMeta(baseIndex.getMetaId(), "lake_range_tbl", columns, 0, 0, (short) 1,
                TStorageType.COLUMN, keysType);
        lakeTable.setStorageInfo(newFilePathInfo("lake_range_tbl"), new DataCacheInfo(true, false));
        Partition partition = new Partition(partitionId, physicalPartitionId, "p1", baseIndex,
                new RangeDistributionInfo());
        partition.getDefaultPhysicalPartition().setVisibleVersion(5, System.currentTimeMillis());
        partition.getDefaultPhysicalPartition().setNextVersion(6);
        lakeTable.addPartition(partition);
        return lakeTable;
    }

    private static LakeMaterializedView newLakeMaterializedView() {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB);
        long mvId = 700101L;
        long partitionId = 700110L;
        long physicalPartitionId = 700111L;
        long indexId = 700120L;
        List<Column> columns = Lists.newArrayList(
                new Column("k1", IntegerType.INT, true, null, null, false, null, "", 1),
                new Column("total", IntegerType.BIGINT, false, null, null, true, null, "", 2));
        MaterializedView.MvRefreshScheme refreshScheme = new MaterializedView.MvRefreshScheme();
        LakeMaterializedView lakeMv = new LakeMaterializedView(mvId, db.getId(), "lake_mv", columns,
                KeysType.DUP_KEYS, new SinglePartitionInfo(), new RandomDistributionInfo(2), refreshScheme);
        MaterializedIndex baseIndex = new MaterializedIndex(indexId, indexId, MaterializedIndex.IndexState.NORMAL,
                PhysicalPartition.INVALID_SHARD_GROUP_ID);
        TabletMeta tabletMeta = new TabletMeta(db.getId(), mvId, physicalPartitionId, indexId, TStorageMedium.HDD, true);
        baseIndex.addTablet(new LakeTablet(indexId + 1), tabletMeta);
        baseIndex.addTablet(new LakeTablet(indexId + 2), tabletMeta);
        lakeMv.setBaseIndexMetaId(baseIndex.getMetaId());
        lakeMv.setIndexMeta(baseIndex.getMetaId(), "lake_mv", columns, 0, 0, (short) 1, TStorageType.COLUMN,
                KeysType.DUP_KEYS);
        lakeMv.setStorageInfo(newFilePathInfo("lake_mv"), new DataCacheInfo(false, false));
        lakeMv.addPartition(new Partition(partitionId, physicalPartitionId, "lake_mv", baseIndex,
                new RandomDistributionInfo(2)));
        return lakeMv;
    }

    private static FilePathInfo newFilePathInfo(String tableName) {
        FilePathInfo.Builder builder = FilePathInfo.newBuilder();
        FileStoreInfo.Builder fsBuilder = builder.getFsInfoBuilder();
        S3FileStoreInfo.Builder s3FsBuilder = fsBuilder.getS3FsInfoBuilder();
        s3FsBuilder.setBucket("image-v3-bucket");
        s3FsBuilder.setRegion("cn-test-1");
        fsBuilder.setFsType(FileStoreType.S3);
        fsBuilder.setFsKey("image-v3-bucket");
        builder.setFullPath("s3://image-v3-bucket/" + tableName);
        return builder.build();
    }

    private static JsonArray stringArray(String... values) {
        JsonArray array = new JsonArray();
        for (String value : values) {
            array.add(new JsonPrimitive(value));
        }
        return array;
    }

    @Test
    public void testDataCacheInfoBytesRoundTrip() throws Exception {
        // The StarOS messages travel as bytes, exactly as in the GSON image.
        DataCacheInfo cacheInfo = new DataCacheInfo(true, true);
        DataCacheInfo expected = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(cacheInfo), DataCacheInfo.class);
        DataCacheInfo actual = DataCacheInfo.fromProto(DataCacheInfoPB.parseFrom(cacheInfo.toProto().toByteArray()));
        GsonEquivalence.assertEquivalent(expected, actual);
        FileCacheInfo fileCacheInfo = actual.getCacheInfo();
        Assertions.assertTrue(fileCacheInfo.getEnableCache());
        Assertions.assertTrue(fileCacheInfo.getAsyncWriteBack());
        Assertions.assertEquals(Base64.getEncoder().encodeToString(cacheInfo.getCacheInfo().toByteArray()),
                Base64.getEncoder().encodeToString(fileCacheInfo.toByteArray()));
    }
}
