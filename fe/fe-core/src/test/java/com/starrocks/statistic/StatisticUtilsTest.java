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

package com.starrocks.statistic;

import com.starrocks.catalog.Column;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.server.RunMode;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.plan.PlanTestBase;
import com.starrocks.summary.AuditLoaderMgr;
import com.starrocks.system.SystemInfoService;
import com.starrocks.thrift.TStatisticData;
import com.starrocks.type.BooleanType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.StructField;
import com.starrocks.type.StructType;
import com.starrocks.type.Type;
import com.starrocks.type.VarbinaryType;
import com.starrocks.type.VarcharType;
import com.starrocks.type.VariantType;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

class StatisticUtilsTest extends PlanTestBase {

    private static StructType namedStruct(StructField... fields) {
        return new StructType(Arrays.asList(fields), true);
    }

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        UtFrameUtils.createMinStarRocksCluster();
        if (!starRocksAssert.databaseExist("_statistics_")) {
            StatisticsMetaManager m = new StatisticsMetaManager();
            m.createStatisticsTablesForTest();
        }
        UtFrameUtils.addMockBackend(123);
        UtFrameUtils.addMockBackend(124);
    }

    @Test
    public void testSummarizeNamesForLogIsBounded() {
        Assertions.assertEquals("null", StatisticUtils.summarizeNamesForLog(null));
        Assertions.assertEquals("0 []", StatisticUtils.summarizeNamesForLog(List.of()));
        Assertions.assertEquals("2 [p0, p1]", StatisticUtils.summarizeNamesForLog(List.of("p0", "p1")));

        List<String> many = new ArrayList<>();
        for (int i = 0; i < 55_000; i++) {
            many.add("par_col=" + i);
        }
        String summary = StatisticUtils.summarizeNamesForLog(many);
        Assertions.assertTrue(summary.startsWith("55000 [par_col=0, par_col=1, "), summary);
        Assertions.assertTrue(summary.endsWith("par_col=9, ...]"), summary);
        Assertions.assertFalse(summary.contains("par_col=10"), summary);
        Assertions.assertTrue(summary.length() < 200, summary);
    }

    @Test
    public void testHistogramNeedsAGroupableColumn() {
        // the most common values are grouped by the column
        Assertions.assertTrue(StatisticUtils.isUnsupportedHistogramColumnType(VariantType.VARIANT));
        Assertions.assertFalse(StatisticUtils.isUnsupportedHistogramColumnType(IntegerType.BIGINT));
    }

    @Test
    void alterSystemTableReplicationNumIfNecessary() {
        // 1. Has sufficient backends
        new MockUp<SystemInfoService>() {
            @Mock
            public int getRetainedBackendNumber() {
                return 100;
            }
        };
        final String tableName = "column_statistics";
        Assertions.assertTrue(StatisticUtils.alterSystemTableReplicationNumIfNecessary(tableName));
        Assertions.assertFalse(StatisticUtils.alterSystemTableReplicationNumIfNecessary(tableName));
        Assertions.assertEquals("3",
                starRocksAssert.getTable(StatsConstants.STATISTICS_DB_NAME, tableName).getProperties().get(
                        "replication_num"));

        // 2. change default_replication_num
        Config.default_replication_num = 1;
        Assertions.assertTrue(StatisticUtils.alterSystemTableReplicationNumIfNecessary(tableName));
        Assertions.assertFalse(StatisticUtils.alterSystemTableReplicationNumIfNecessary(tableName));
        Assertions.assertEquals("1",
                starRocksAssert.getTable(StatsConstants.STATISTICS_DB_NAME, tableName).getProperties().get(
                        "replication_num"));
        Config.default_replication_num = 3;
        Assertions.assertTrue(StatisticUtils.alterSystemTableReplicationNumIfNecessary(tableName));

        // 3. Has no sufficient backends
        new MockUp<SystemInfoService>() {
            @Mock
            public int getRetainedBackendNumber() {
                return 1;
            }
        };
        Assertions.assertTrue(StatisticUtils.alterSystemTableReplicationNumIfNecessary(tableName));
        Assertions.assertFalse(StatisticUtils.alterSystemTableReplicationNumIfNecessary(tableName));
        Assertions.assertEquals("1",
                starRocksAssert.getTable(StatsConstants.STATISTICS_DB_NAME, tableName).getProperties().get(
                        "replication_num"));
    }

    @Test
    void buildConnectContextHonorsOverridesUnderGlobalEnableProfile() throws Exception {
        // Reproduces the bug where SET GLOBAL enable_profile=true leaked into background
        // syncer queries because StatisticUtils.buildConnectContext applied overrides BEFORE
        // setCurrentWarehouse() replaced the entire sessionVariable with a fresh clone of
        // defaultSessionVariable.
        SessionVariable globalDefault = com.starrocks.server.GlobalStateMgr.getCurrentState()
                .getVariableMgr().getDefaultSessionVariable();
        boolean savedEnableProfile = globalDefault.isEnableProfile();
        long savedBigQueryThresholdMs = globalDefault.getBigQueryProfileMilliSecondThreshold();
        try {
            globalDefault.setEnableProfile(true);
            globalDefault.setBigQueryProfileThreshold("30s");

            ConnectContext ctx = StatisticUtils.buildConnectContext();
            Assertions.assertFalse(ctx.getSessionVariable().isEnableProfile(),
                    "enable_profile must remain disabled for statistics-infrastructure context");
            Assertions.assertFalse(ctx.getSessionVariable().isEnableLoadProfile());
            Assertions.assertFalse(ctx.getSessionVariable().isEnableBigQueryProfile(),
                    "big_query_profile_threshold must be 0s for statistics-infrastructure context");
            // Other StatisticUtils overrides should also survive the warehouse switch.
            Assertions.assertEquals(1, ctx.getSessionVariable().getParallelExecInstanceNum());
            // isStatisticsContext is reflected through isStatisticsJob().
            Assertions.assertTrue(ctx.isStatisticsJob(),
                    "buildConnectContext must mark the context as statistics infrastructure");
            // MV rewrite is intentionally disabled for inner queries; this must survive
            // the warehouse switch that setCurrentWarehouse performs internally.
            Assertions.assertFalse(ctx.getSessionVariable().isEnableMaterializedViewRewrite());
        } finally {
            globalDefault.setEnableProfile(savedEnableProfile);
            globalDefault.setBigQueryProfileThreshold(savedBigQueryThresholdMs + "ms");
        }
    }

    @Test
    void buildConnectContextPreservesGlobalCollectParallelism() throws Exception {
        SessionVariable globalDefault = com.starrocks.server.GlobalStateMgr.getCurrentState()
                .getVariableMgr().getDefaultSessionVariable();
        int savedParallelism = globalDefault.getStatisticCollectParallelism();
        try {
            globalDefault.setStatisticCollectParallelism(8);

            ConnectContext ctx = StatisticUtils.buildConnectContext();
            Assertions.assertEquals(8, ctx.getSessionVariable().getStatisticCollectParallelism(),
                    "background statistics contexts must keep the effective configured parallelism");
        } finally {
            globalDefault.setStatisticCollectParallelism(savedParallelism);
        }
    }

    @Test
    void hashTableUuidForPkStorageIsDeterministicAndFixedLength() {
        String tableUuid = "iceberg.udp_abx_etl_db1_datawarehouse.tenant.account_buying_group." +
                "d6cfa1ed-0000-0000-0000-000000000000";
        String hash1 = StatisticUtils.hashTableUuidForPkStorage(tableUuid);
        String hash2 = StatisticUtils.hashTableUuidForPkStorage(tableUuid);
        Assertions.assertEquals(hash1, hash2, "hash must be deterministic for the same input");
        Assertions.assertEquals(32, hash1.length(), "murmur3_128 hex-encoded hash must be 32 chars");
        Assertions.assertTrue(hash1.length() < tableUuid.length(),
                "hash must be shorter than a realistic long Iceberg table_uuid");

        String otherTableUuid = "iceberg.udp_abx_etl_db1_datawarehouse.tenant.buying_group_member." +
                "d6cfa1ed-0000-0000-0000-000000000000";
        Assertions.assertNotEquals(hash1, StatisticUtils.hashTableUuidForPkStorage(otherTableUuid),
                "different table_uuid values must not collide for realistic inputs");
    }

    @Test
    void testGetQueryStatisticsColumnTypeSimple() {
        Table table = Mockito.mock(Table.class);
        Column col = Mockito.mock(Column.class);
        Mockito.when(col.getType()).thenReturn(IntegerType.INT);
        Mockito.when(table.getColumn("id")).thenReturn(col);

        Type result = StatisticUtils.getQueryStatisticsColumnType(table, "id");
        Assertions.assertEquals(IntegerType.INT, result);
    }

    @Test
    void testGetQueryStatisticsColumnTypeWithDotInName() {
        Table table = Mockito.mock(Table.class);
        Column col = Mockito.mock(Column.class);
        Mockito.when(col.getType()).thenReturn(BooleanType.BOOLEAN);
        Mockito.when(table.getColumn("customer.is_verified_email")).thenReturn(col);
        Mockito.when(table.getColumn("customer")).thenReturn(null);

        Type result = StatisticUtils.getQueryStatisticsColumnType(table, "customer.is_verified_email");
        Assertions.assertEquals(BooleanType.BOOLEAN, result);
    }

    @Test
    void testGetQueryStatisticsColumnTypeStructField() {
        Table table = Mockito.mock(Table.class);
        StructType structType = namedStruct(
                new StructField("city", VarcharType.VARCHAR)
        );
        Column structCol = Mockito.mock(Column.class);
        Mockito.when(structCol.getType()).thenReturn(structType);
        Mockito.when(table.getColumn("address.city")).thenReturn(null);
        Mockito.when(table.getColumn("address")).thenReturn(structCol);

        Type result = StatisticUtils.getQueryStatisticsColumnType(table, "address.city");
        Assertions.assertEquals(VarcharType.VARCHAR, result);
    }

    @Test
    void testGetQueryStatisticsColumnTypeLiteralWinsOverStruct() {
        Table table = Mockito.mock(Table.class);
        Column literalCol = Mockito.mock(Column.class);
        Mockito.when(literalCol.getType()).thenReturn(BooleanType.BOOLEAN);

        StructType structType = namedStruct(
                new StructField("b", VarcharType.VARCHAR)
        );
        Column structCol = Mockito.mock(Column.class);
        Mockito.when(structCol.getType()).thenReturn(structType);

        Mockito.when(table.getColumn("a.b")).thenReturn(literalCol);
        Mockito.when(table.getColumn("a")).thenReturn(structCol);

        Type result = StatisticUtils.getQueryStatisticsColumnType(table, "a.b");
        Assertions.assertEquals(BooleanType.BOOLEAN, result);
    }

    @Test
    void testGetQueryStatisticsColumnTypeDottedStructColumn() {
        Table table = Mockito.mock(Table.class);
        StructType structType = namedStruct(
                new StructField("city", VarcharType.VARCHAR)
        );
        Column structCol = Mockito.mock(Column.class);
        Mockito.when(structCol.getType()).thenReturn(structType);
        Mockito.when(table.getColumn("customer.profile.city")).thenReturn(null);
        Mockito.when(table.getColumn("customer")).thenReturn(null);
        Mockito.when(table.getColumn("customer.profile")).thenReturn(structCol);

        Type result = StatisticUtils.getQueryStatisticsColumnType(table, "customer.profile.city");
        Assertions.assertEquals(VarcharType.VARCHAR, result);
    }

    @Test
    void testGetQueryStatisticsColumnTypeDottedNestedStructColumn() {
        Table table = Mockito.mock(Table.class);
        StructType innerStruct = namedStruct(
                new StructField("zip", VarcharType.VARCHAR)
        );
        StructType outerStruct = namedStruct(
                new StructField("address", innerStruct)
        );
        Column structCol = Mockito.mock(Column.class);
        Mockito.when(structCol.getType()).thenReturn(outerStruct);
        Mockito.when(table.getColumn("customer.profile.address.zip")).thenReturn(null);
        Mockito.when(table.getColumn("customer")).thenReturn(null);
        Mockito.when(table.getColumn("customer.profile")).thenReturn(structCol);
        Mockito.when(table.getColumn("customer.profile.address")).thenReturn(null);

        Type result = StatisticUtils.getQueryStatisticsColumnType(table, "customer.profile.address.zip");
        Assertions.assertEquals(VarcharType.VARCHAR, result);
    }

    @Test
    void testGetQueryStatisticsColumnTypeAmbiguousPrefixLongestWins() {
        // Both "customer" and "customer.profile" exist as top-level columns and
        // both could resolve "customer.profile.city". The longest base column
        // ("customer.profile") must win so we return its field type, not the type
        // reached by traversing the shorter "customer" struct.
        Table table = Mockito.mock(Table.class);

        StructType shortBaseStruct = namedStruct(
                new StructField("profile", namedStruct(
                        new StructField("city", IntegerType.INT)
                ))
        );
        Column shortBaseCol = Mockito.mock(Column.class);
        Mockito.when(shortBaseCol.getType()).thenReturn(shortBaseStruct);

        StructType longBaseStruct = namedStruct(
                new StructField("city", VarcharType.VARCHAR)
        );
        Column longBaseCol = Mockito.mock(Column.class);
        Mockito.when(longBaseCol.getType()).thenReturn(longBaseStruct);

        Mockito.when(table.getColumn("customer.profile.city")).thenReturn(null);
        Mockito.when(table.getColumn("customer.profile")).thenReturn(longBaseCol);
        Mockito.when(table.getColumn("customer")).thenReturn(shortBaseCol);

        Type result = StatisticUtils.getQueryStatisticsColumnType(table, "customer.profile.city");
        Assertions.assertEquals(VarcharType.VARCHAR, result);
    }

    @Test
    void testGetQueryStatisticsColumnTypeFallbackToShorterPrefix() {
        // The longest prefix "customer.profile" exists but cannot resolve the
        // remaining "city" subfield, so resolution must fall back to the shorter
        // base column "customer" which does resolve "profile.city".
        Table table = Mockito.mock(Table.class);

        StructType customerStruct = namedStruct(
                new StructField("profile", namedStruct(
                        new StructField("city", VarcharType.VARCHAR)
                ))
        );
        Column customerCol = Mockito.mock(Column.class);
        Mockito.when(customerCol.getType()).thenReturn(customerStruct);

        // "customer.profile" exists but is a scalar, so "city" cannot resolve.
        Column scalarProfileCol = Mockito.mock(Column.class);
        Mockito.when(scalarProfileCol.getType()).thenReturn(IntegerType.INT);

        Mockito.when(table.getColumn("customer.profile.city")).thenReturn(null);
        Mockito.when(table.getColumn("customer.profile")).thenReturn(scalarProfileCol);
        Mockito.when(table.getColumn("customer")).thenReturn(customerCol);

        Type result = StatisticUtils.getQueryStatisticsColumnType(table, "customer.profile.city");
        Assertions.assertEquals(VarcharType.VARCHAR, result);
    }

    @Test
    void testGetQueryStatisticsColumnTypeMissingSubfieldThrows() {
        // Base column "address" resolves as a struct, but the requested subfield
        // "zipcode" does not exist. Should report a SemanticException rather than
        // throwing a NullPointerException.
        Table table = Mockito.mock(Table.class);
        StructType structType = namedStruct(
                new StructField("city", VarcharType.VARCHAR)
        );
        Column structCol = Mockito.mock(Column.class);
        Mockito.when(structCol.getType()).thenReturn(structType);
        Mockito.when(table.getColumn("address.zipcode")).thenReturn(null);
        Mockito.when(table.getColumn("address")).thenReturn(structCol);
        Mockito.when(table.getName()).thenReturn("test_table");

        Assertions.assertThrows(SemanticException.class,
                () -> StatisticUtils.getQueryStatisticsColumnType(table, "address.zipcode"));
    }

    @Test
    void testGetQueryStatisticsColumnTypeNotFound() {
        Table table = Mockito.mock(Table.class);
        Mockito.when(table.getColumn(Mockito.anyString())).thenReturn(null);
        Mockito.when(table.getName()).thenReturn("test_table");

        Assertions.assertThrows(SemanticException.class,
                () -> StatisticUtils.getQueryStatisticsColumnType(table, "nonexistent"));
    }

    @Test
    void testBooleanStatisticCastToVarchar() {
        // the most common values of a histogram are cast to VARCHAR: "1" / "0"
        Assertions.assertEquals(1D, StatisticUtils.convertStatisticsToDouble(BooleanType.BOOLEAN, "1").get());
        Assertions.assertEquals(0D, StatisticUtils.convertStatisticsToDouble(BooleanType.BOOLEAN, "0").get());
        Assertions.assertEquals(1D, StatisticUtils.convertStatisticsToDouble(BooleanType.BOOLEAN, "true").get());
    }

    @Test
    void systemWriterDatabasesAreExcludedFromAutoCollection() {
        // These databases are written by an FE-side daemon on a fixed interval, so their health
        // never settles and the collector would re-analyze them without end. The audit database is
        // the reason this test exists: unlike the history tables, which sit in _statistics_ and are
        // covered by it implicitly, it is a database of its own and only this list keeps it out.
        Assertions.assertTrue(
                StatisticUtils.statisticDatabaseBlackListCheck(AuditLoaderMgr.AUDIT_DB_NAME));
        Assertions.assertTrue(
                StatisticUtils.statisticDatabaseBlackListCheck(StatsConstants.STATISTICS_DB_NAME));
        Assertions.assertTrue(StatisticUtils.statisticDatabaseBlackListCheck("information_schema"));
        // Matching is case-insensitive, and an unknown database is still collected as usual.
        Assertions.assertTrue(
                StatisticUtils.statisticDatabaseBlackListCheck(AuditLoaderMgr.AUDIT_DB_NAME.toUpperCase()));
        Assertions.assertFalse(StatisticUtils.statisticDatabaseBlackListCheck("some_user_db"));
    }

    @Test
    void testFilterOnColumnWithoutStatisticType() throws Exception {
        Assertions.assertTrue(StatisticUtils.convertStatisticsToDouble(VarbinaryType.VARBINARY, "abc").isEmpty());

        // Planning an equality filter on a VARBINARY column used to fail with "Error statistic type : varbinary".
        starRocksAssert.withTable("CREATE TABLE test.varbinary_filter (id INT, bin VARBINARY) " +
                "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        try {
            String plan = getFragmentPlan("SELECT id FROM test.varbinary_filter WHERE bin = X'616263'");
            assertContains(plan, "PREDICATES: 2: bin = '616263'");
        } finally {
            starRocksAssert.dropTable("test.varbinary_filter");
        }
    }

    @Test
    void testToStoredColumnName() {
        int max = StatisticUtils.COLUMN_NAME_PK_MAX_BYTES;
        Assertions.assertEquals("c1", StatisticUtils.toStoredColumnName("c1"));
        Assertions.assertEquals("", StatisticUtils.toStoredColumnName(""));

        String atLimit = "c".repeat(max);
        Assertions.assertEquals(atLimit, StatisticUtils.toStoredColumnName(atLimit));

        String overLimit = "c".repeat(max + 1);
        String hashed = StatisticUtils.toStoredColumnName(overLimit);
        Assertions.assertNotEquals(overLimit, hashed);
        Assertions.assertTrue(hashed.startsWith(StatisticUtils.HASHED_COLUMN_NAME_PREFIX), hashed);
        Assertions.assertEquals(StatisticUtils.HASHED_COLUMN_NAME_PREFIX.length() + 32, hashed.length());
    }

    @Test
    void testToStoredHistogramColumnName() {
        int max = StatisticUtils.HISTOGRAM_COLUMN_NAME_PK_MAX_BYTES;
        Assertions.assertEquals("c1", StatisticUtils.toStoredHistogramColumnName("c1"));
        Assertions.assertEquals("", StatisticUtils.toStoredHistogramColumnName(""));

        String atLimit = "c".repeat(max);
        Assertions.assertEquals(atLimit, StatisticUtils.toStoredHistogramColumnName(atLimit));

        String overLimit = "c".repeat(max + 1);
        String hashed = StatisticUtils.toStoredHistogramColumnName(overLimit);
        Assertions.assertNotEquals(overLimit, hashed);
        Assertions.assertTrue(hashed.startsWith(StatisticUtils.HASHED_COLUMN_NAME_PREFIX), hashed);
        Assertions.assertEquals(StatisticUtils.HASHED_COLUMN_NAME_PREFIX.length() + 32, hashed.length());
    }

    @Test
    void testToStoredPartitionName() {
        int max = StatisticUtils.EXTERNAL_PARTITION_NAME_PK_MAX_BYTES;
        Assertions.assertEquals("p=1", StatisticUtils.toStoredPartitionName("p=1"));

        String atLimit = "p=" + "x".repeat(max - 2);
        Assertions.assertEquals(atLimit, StatisticUtils.toStoredPartitionName(atLimit));

        // a longer name is stored as its hash: 32 hex chars, no prefix
        String overLimit = atLimit + "x";
        String hashed = StatisticUtils.toStoredPartitionName(overLimit);
        Assertions.assertTrue(hashed.matches("[0-9a-f]{32}"), hashed);
        Assertions.assertEquals(hashed, StatisticUtils.toStoredPartitionName(overLimit));
        Assertions.assertNotEquals(hashed, StatisticUtils.toStoredPartitionName(atLimit + "y"));

        // counted in UTF-8 bytes, like the BE does
        String multiByte = "p=" + "é".repeat(24);
        Assertions.assertTrue(multiByte.length() <= max);
        Assertions.assertTrue(StatisticUtils.toStoredPartitionName(multiByte).matches("[0-9a-f]{32}"));
    }

    @Test
    void testToStoredExternalColumnName() {
        int max = StatisticUtils.EXTERNAL_COLUMN_NAME_PK_MAX_BYTES;
        Assertions.assertEquals("c1", StatisticUtils.toStoredExternalColumnName("c1"));

        // a name that fits beside the longest partition name stored as it is
        String atLimit = "c".repeat(max);
        Assertions.assertEquals(atLimit, StatisticUtils.toStoredExternalColumnName(atLimit));

        String overLimit = "c".repeat(max + 1);
        String hashed = StatisticUtils.toStoredExternalColumnName(overLimit);
        Assertions.assertTrue(hashed.startsWith(StatisticUtils.EXTERNAL_HASHED_COLUMN_NAME_PREFIX), hashed);
        // the hash fits beside the longest partition name stored as it is
        Assertions.assertTrue(hashed.length() <= max, hashed);
        Assertions.assertEquals(92, StatisticUtils.EXTERNAL_PARTITION_NAME_PK_MAX_BYTES + max);

        // a short name that looks like a hash does not share the long name's row
        Assertions.assertNotEquals(hashed, StatisticUtils.toStoredExternalColumnName(hashed));
        Assertions.assertEquals(StatisticUtils.EXTERNAL_HASHED_COLUMN_NAME_PREFIX.length() + 32, hashed.length());
        // a real name that only starts with the prefix is stored as it is
        String prefixed = StatisticUtils.EXTERNAL_HASHED_COLUMN_NAME_PREFIX + "c1";
        Assertions.assertEquals(prefixed, StatisticUtils.toStoredExternalColumnName(prefixed));

        TStatisticData row = new TStatisticData();
        row.setColumnName(hashed);
        TStatisticData other = new TStatisticData();
        other.setColumnName("c1");
        StatisticUtils.restoreExternalColumnNames(List.of(row, other), List.of(overLimit, "c1"));
        Assertions.assertEquals(overLimit, row.getColumnName());
        Assertions.assertEquals("c1", other.getColumnName());
        Assertions.assertEquals(List.of("c1", hashed),
                StatisticUtils.toStoredExternalColumnNames(List.of("c1", overLimit, overLimit)));
    }

    // A short name that looks like a stored hash must not share a row with the long name it was hashed from.
    @Test
    void testShortNameWithHashPrefixIsHashed() {
        String longName = "c".repeat(StatisticUtils.COLUMN_NAME_PK_MAX_BYTES + 1);
        String hashOfLong = StatisticUtils.toStoredColumnName(longName);

        String hashOfLookalike = StatisticUtils.toStoredColumnName(hashOfLong);
        Assertions.assertNotEquals(hashOfLong, hashOfLookalike);
        Assertions.assertTrue(hashOfLookalike.startsWith(StatisticUtils.HASHED_COLUMN_NAME_PREFIX), hashOfLookalike);
    }

    // Shared-data stats tables are UNIQUE_KEYS without a key size limit, and old rows hold raw long names.
    @Test
    void testSharedDataStoresRawNames() {
        // Reverted by JMockit when the test ends.
        new MockUp<RunMode>() {
            @Mock
            public RunMode getCurrentRunMode() {
                return RunMode.SHARED_DATA;
            }
        };
        String longName = "c".repeat(StatisticUtils.HISTOGRAM_COLUMN_NAME_PK_MAX_BYTES + 1);
        String prefixed = StatisticUtils.HASHED_COLUMN_NAME_PREFIX + "c1";
        Assertions.assertEquals(longName, StatisticUtils.toStoredColumnName(longName));
        Assertions.assertEquals(longName, StatisticUtils.toStoredHistogramColumnName(longName));
        Assertions.assertEquals(prefixed, StatisticUtils.toStoredColumnName(prefixed));
        String longPartition = "p=" + "x".repeat(StatisticUtils.EXTERNAL_PARTITION_NAME_PK_MAX_BYTES);
        Assertions.assertEquals(longPartition, StatisticUtils.toStoredPartitionName(longPartition));
        Assertions.assertEquals(longName, StatisticUtils.toStoredExternalColumnName(longName));
    }
    @Test
    public void testVariantPathStatisticsName() {
        Table table = Mockito.mock(Table.class);
        Column data = new Column("data", VariantType.VARIANT);
        Mockito.when(table.getColumn("data")).thenReturn(data);
        Mockito.when(table.getColumn("k")).thenReturn(new Column("k", IntegerType.INT));

        Assertions.assertSame(data, StatisticUtils.variantPathBase(table, "data.a.b-c_1"));
        Assertions.assertEquals(VarcharType.VARCHAR, StatisticUtils.resolveQueryStatisticsColumnType(table, "data.a"));
        Assertions.assertEquals("get_variant_string(`data`, '$.a.b')", StatisticUtils.quoting(table, "data.a.b"));
        // not a VARIANT column, a segment the path rewrite does not accept, an empty segment
        Assertions.assertNull(StatisticUtils.variantPathBase(table, "k.a"));
        Assertions.assertNull(StatisticUtils.variantPathBase(table, "data.a'b"));
        Assertions.assertNull(StatisticUtils.variantPathBase(table, "data.a..b"));
        Assertions.assertNull(StatisticUtils.resolveQueryStatisticsColumnType(table, "data.a'b"));
    }

    @Test
    public void testStructPathBeforeVariantPath() {
        Table table = Mockito.mock(Table.class);
        Column variant = new Column("v", VariantType.VARIANT);
        Column struct = new Column("v.a", new StructType(new ArrayList<>(List.of(new StructField("b", IntegerType.INT)))));
        Mockito.when(table.getColumn("v")).thenReturn(variant);
        Mockito.when(table.getColumn("v.a")).thenReturn(struct);

        // a STRUCT column named with dots takes precedence over a VARIANT path of the same name
        Assertions.assertEquals(IntegerType.INT, StatisticUtils.resolveQueryStatisticsColumnType(table, "v.a.b"));
        Assertions.assertEquals("`v.a`.`b`", StatisticUtils.quoting(table, "v.a.b"));
        // a path that is no struct path stays a VARIANT path, including a struct prefix with an unknown field
        Assertions.assertEquals(VarcharType.VARCHAR, StatisticUtils.resolveQueryStatisticsColumnType(table, "v.x.y"));
        Assertions.assertEquals("get_variant_string(`v`, '$.x.y')", StatisticUtils.quoting(table, "v.x.y"));
        Assertions.assertEquals(VarcharType.VARCHAR, StatisticUtils.resolveQueryStatisticsColumnType(table, "v.a.x"));
        Assertions.assertEquals("get_variant_string(`v`, '$.a.x')", StatisticUtils.quoting(table, "v.a.x"));
    }
}
