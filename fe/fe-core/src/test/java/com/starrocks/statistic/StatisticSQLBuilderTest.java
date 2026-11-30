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

import com.google.common.collect.ImmutableList;
import com.starrocks.server.RunMode;
import com.starrocks.thrift.TStatisticData;
import com.starrocks.type.IntegerType;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;

// external_column_statistics / external_histogram_statistics store table_uuid hashed
// (StatisticUtils.hashTableUuidForPkStorage) to stay within BE's primary_key_limit_size.
// These tests confirm every query/delete builder that filters by table_uuid matches both
// the hashed and the raw value, so historical rows written before hashing was introduced
// stay visible until they naturally age out.
class StatisticSQLBuilderTest {

    private static final String TABLE_UUID =
            "iceberg.udp_abx_etl_db1_datawarehouse.tenant.account_buying_group.d6cfa1ed-0000-0000-0000-000000000000";

    @Test
    void buildQueryExternalFullStatisticsSQLMatchesHashedAndRawUuid() {
        String hashed = StatisticUtils.hashTableUuidForPkStorage(TABLE_UUID);
        String sql = StatisticSQLBuilder.buildQueryExternalFullStatisticsSQL(
                TABLE_UUID, ImmutableList.of("col1"), ImmutableList.of(IntegerType.BIGINT));
        Assertions.assertTrue(sql.contains("table_uuid in (\"" + hashed + "\", \"" + TABLE_UUID + "\")"),
                "query predicate must match both hashed and raw table_uuid: " + sql);
    }

    @Test
    void buildDropExternalStatSQLByUuidMatchesHashedAndRawUuid() {
        String hashed = StatisticUtils.hashTableUuidForPkStorage(TABLE_UUID);
        String sql = StatisticSQLBuilder.buildDropExternalStatSQL(TABLE_UUID);
        Assertions.assertTrue(sql.contains("table_uuid in ('" + hashed + "', '" + TABLE_UUID + "')"),
                "delete predicate must match both hashed and raw table_uuid: " + sql);
    }

    @Test
    void buildQueryConnectorHistogramStatisticsSQLMatchesHashedAndRawUuid() {
        String hashed = StatisticUtils.hashTableUuidForPkStorage(TABLE_UUID);
        List<String> columnNames = ImmutableList.of("col1");
        String sql = StatisticSQLBuilder.buildQueryConnectorHistogramStatisticsSQL(TABLE_UUID, columnNames);
        Assertions.assertTrue(sql.contains("table_uuid in ('" + hashed + "', '" + TABLE_UUID + "')"),
                "query predicate must match both hashed and raw table_uuid: " + sql);
    }

    @Test
    void buildDropExternalHistogramSQLMatchesHashedAndRawUuid() {
        String hashed = StatisticUtils.hashTableUuidForPkStorage(TABLE_UUID);
        String sql = StatisticSQLBuilder.buildDropExternalHistogramSQL(TABLE_UUID, ImmutableList.of("col1"));
        Assertions.assertTrue(sql.contains("table_uuid in ('" + hashed + "', '" + TABLE_UUID + "')"),
                "delete predicate must match both hashed and raw table_uuid: " + sql);
    }

    @Test
    void buildQueryExternalFullStatisticsSQLGroupsByColumnNameOnly() {
        // Regression test: grouping by table_uuid too would split a table's rows into two groups
        // whenever both the hashed and raw representations are present, silently dropping one
        // group's aggregated data downstream (see the collect-vs-read consistency discussion).
        String sql = StatisticSQLBuilder.buildQueryExternalFullStatisticsSQL(
                TABLE_UUID, ImmutableList.of("col1"), ImmutableList.of(IntegerType.BIGINT));
        Assertions.assertTrue(sql.endsWith("GROUP BY column_name"), "must group by column_name only: " + sql);
        Assertions.assertFalse(sql.contains("GROUP BY table_uuid"), "must not group by table_uuid: " + sql);
    }

    @Test
    void buildDropExternalStatSQLForPartitionsOnlyMatchesRawUuid() {
        String hashed = StatisticUtils.hashTableUuidForPkStorage(TABLE_UUID);
        String sql = StatisticSQLBuilder.buildDropExternalStatSQLForPartitions(
                TABLE_UUID, ImmutableList.of("p1", "p2"), ImmutableList.of("col1", "col2"));
        Assertions.assertTrue(sql.contains("TABLE_UUID = '" + TABLE_UUID + "'"),
                "cleanup delete must target only the raw uuid: " + sql);
        Assertions.assertFalse(sql.contains(hashed),
                "cleanup delete must never also match the hashed uuid (it holds the fresh data): " + sql);
        Assertions.assertTrue(sql.contains("PARTITION_NAME IN ('p1', 'p2')"), sql);
        Assertions.assertTrue(sql.contains("COLUMN_NAME IN ('col1', 'col2')"), sql);
    }

    @Test
    void buildQueryExternalStatPartitionsNotUpdatedSinceMatchesBothUuidsAndGrace() {
        String hashed = StatisticUtils.hashTableUuidForPkStorage(TABLE_UUID);
        String sql = StatisticSQLBuilder.buildQueryExternalStatPartitionsNotUpdatedSinceSQL(TABLE_UUID,
                ImmutableList.of("c1", "c'2"), 86400);
        Assertions.assertTrue(sql.startsWith("SELECT partition_name FROM external_column_statistics"), sql);
        Assertions.assertTrue(sql.contains("table_uuid in ('" + hashed + "', '" + TABLE_UUID + "')"), sql);
        Assertions.assertTrue(sql.contains("AND COLUMN_NAME IN ('c1', 'c''2') GROUP BY partition_name"), sql);
        Assertions.assertTrue(sql.endsWith("HAVING max(update_time) < date_sub(now(), INTERVAL 86400 SECOND)"), sql);
    }

    @Test
    void buildDropExternalStatSQLForDroppedPartitionsMatchesBothUuidsAndEscapes() {
        String trickyUUID = "iceberg.db.o'brien\\table.uuid";
        String hashed = StatisticUtils.hashTableUuidForPkStorage(trickyUUID);
        String sql = StatisticSQLBuilder.buildDropExternalStatSQLForDroppedPartitions(
                trickyUUID, ImmutableList.of("p'1", "dt=2024-01-01"), ImmutableList.of("c1", "c\\2"));
        Assertions.assertTrue(sql.startsWith("DELETE FROM external_column_statistics WHERE "), sql);
        Assertions.assertTrue(sql.contains("table_uuid in ('" + hashed + "', 'iceberg.db.o''brien\\\\table.uuid')"),
                "dropped-partition delete must match both the hashed and the raw uuid: " + sql);
        Assertions.assertTrue(sql.contains("PARTITION_NAME IN ('p''1', 'dt=2024-01-01')"), sql);
        // Only the job's columns, whose cache the job refreshes.
        Assertions.assertTrue(sql.endsWith("COLUMN_NAME IN ('c1', 'c\\\\2')"), sql);
        // Key columns only: the shared-data statistics table is UNIQUE_KEYS, whose DELETE rejects anything else.
        Assertions.assertFalse(sql.contains("update_time"), sql);
    }

    @Test
    void buildDropExternalHistogramSQLForRawUuidOnlyMatchesRawUuid() {
        String hashed = StatisticUtils.hashTableUuidForPkStorage(TABLE_UUID);
        String sql = StatisticSQLBuilder.buildDropExternalHistogramSQLForRawUuid(TABLE_UUID, ImmutableList.of("col1"));
        Assertions.assertTrue(sql.contains("table_uuid = '" + TABLE_UUID + "'"),
                "cleanup delete must target only the raw uuid: " + sql);
        Assertions.assertFalse(sql.contains(hashed),
                "cleanup delete must never also match the hashed uuid (it holds the fresh data): " + sql);
    }

    // The existence checks must cover exactly the rows the raw-keyed cleanup DELETEs would remove: the raw uuid only
    // (never the hash), the same partitions and columns, filtering on key columns only.
    @Test
    void existsChecksMatchTheRawKeyedCleanupScope() {
        String hashed = StatisticUtils.hashTableUuidForPkStorage(TABLE_UUID);
        String sql = StatisticSQLBuilder.buildExistsExternalStatRawPartitionsSQL(
                TABLE_UUID, ImmutableList.of("p1", "p'2"), ImmutableList.of("col1", "col2"));
        Assertions.assertEquals("SELECT 1 FROM _statistics_.external_column_statistics WHERE TABLE_UUID = '" +
                TABLE_UUID + "' AND PARTITION_NAME IN ('p1', 'p''2') AND COLUMN_NAME IN ('col1', 'col2') LIMIT 1", sql);
        Assertions.assertFalse(sql.contains(hashed), sql);

        String histogramSql = StatisticSQLBuilder.buildExistsExternalHistogramRawColumnsSQL(
                TABLE_UUID, ImmutableList.of("c'1", "c2"));
        Assertions.assertEquals("SELECT 1 FROM _statistics_.external_histogram_statistics WHERE TABLE_UUID = '" +
                TABLE_UUID + "' AND COLUMN_NAME IN ('c''1', 'c2') LIMIT 1", histogramSql);
        Assertions.assertFalse(histogramSql.contains(hashed), histogramSql);
    }

    @Test
    void buildQueryExternalFullStatisticsSQLDedupsByLatestUpdateTime() {
        // Correctness must not depend on the write-side cleanup delete succeeding: if both a
        // raw-keyed and hashed-keyed row are briefly alive for the same partition/column, the
        // query must keep only the freshest one (by update_time) before aggregating, not double-
        // count both.
        String sql = StatisticSQLBuilder.buildQueryExternalFullStatisticsSQL(
                TABLE_UUID, ImmutableList.of("col1"), ImmutableList.of(IntegerType.BIGINT));
        Assertions.assertTrue(sql.contains(
                "row_number() over ( partition by partition_name, column_name order by update_time desc) as rn"), sql);
        Assertions.assertTrue(sql.contains(") dedup_t WHERE rn = 1 GROUP BY column_name"), sql);
    }

    @Test
    void buildQueryConnectorHistogramStatisticsSQLDedupsByLatestUpdateTime() {
        String sql = StatisticSQLBuilder.buildQueryConnectorHistogramStatisticsSQL(TABLE_UUID, ImmutableList.of("col1"));
        Assertions.assertTrue(sql.contains(
                "row_number() over ( partition by column_name order by update_time desc) as rn"), sql);
        Assertions.assertTrue(sql.contains(") dedup_t WHERE rn = 1"), sql);
    }

    @Test
    void tableUUIDPredicatesEscapeQuotesAndBackslashes() {
        // table_uuid is derived from catalog/db/table names (Table.getUUID()), so it must be
        // escaped like any other untrusted value before being embedded into a SQL string literal.
        // StarRocks decodes backslash escapes inside string literals, so doubling quotes alone
        // (the old StringEscapeUtils.escapeSql behavior) is not sufficient - see SqlUtils.escapeSqlString.
        String doubleQuoteTrickyUUID = "iceberg.db.o\"brien\\table.uuid"; // contains " and \
        String doubleQuoted = StatisticSQLBuilder.buildQueryExternalFullStatisticsSQL(
                doubleQuoteTrickyUUID, ImmutableList.of("col1"), ImmutableList.of(IntegerType.BIGINT));
        Assertions.assertTrue(doubleQuoted.contains("iceberg.db.o\\\"brien\\\\table.uuid\""), doubleQuoted);

        String singleQuoteTrickyUUID = "iceberg.db.o'brien\\table.uuid"; // contains ' and \
        String singleQuoted = StatisticSQLBuilder.buildDropExternalStatSQL(singleQuoteTrickyUUID);
        Assertions.assertTrue(singleQuoted.contains("iceberg.db.o''brien\\\\table.uuid'"), singleQuoted);
    }

    @Test
    void cleanupDeletesEscapeRawUuidAndNames() {
        String trickyUUID = "iceberg.db.o'brien\\table.uuid";
        String sql = StatisticSQLBuilder.buildDropExternalStatSQLForPartitions(
                trickyUUID, ImmutableList.of("p'1"), ImmutableList.of("c\\1"));
        Assertions.assertTrue(sql.contains("TABLE_UUID = 'iceberg.db.o''brien\\\\table.uuid'"), sql);
        Assertions.assertTrue(sql.contains("PARTITION_NAME IN ('p''1')"), sql);
        Assertions.assertTrue(sql.contains("COLUMN_NAME IN ('c\\\\1')"), sql);
    }

    @Test
    void nameBasedDeletesEscapeNames() {
        String sql = StatisticSQLBuilder.buildDropExternalStatSQL("ice'berg", "d'b", "o'brien\\table");
        Assertions.assertTrue(sql.contains("CATALOG_NAME = 'ice''berg'"), sql);
        Assertions.assertTrue(sql.contains("DB_NAME = 'd''b'"), sql);
        Assertions.assertTrue(sql.contains("TABLE_NAME = 'o''brien\\\\table'"), sql);

        String histogramSql = StatisticSQLBuilder.buildDropExternalHistogramSQL("ice'berg", "d'b", "o'brien",
                ImmutableList.of("c'1"));
        Assertions.assertTrue(histogramSql.contains("catalog_name = 'ice''berg'"), histogramSql);
        Assertions.assertTrue(histogramSql.contains("db_name = 'd''b'"), histogramSql);
        Assertions.assertTrue(histogramSql.contains("table_name = 'o''brien'"), histogramSql);
        Assertions.assertTrue(histogramSql.contains("column_name in ('c''1')"), histogramSql);
    }

    // The full and partition statistics queries for one column, both read column_statistics.
    private static List<String> columnStatsSqls(String name) {
        return ImmutableList.of(
                StatisticSQLBuilder.buildQueryFullStatisticsSQL(1L, ImmutableList.of(name),
                        ImmutableList.of(IntegerType.INT)),
                StatisticSQLBuilder.buildQueryPartitionStatisticsSQL(1L, ImmutableList.of(2L), ImmutableList.of(name)));
    }

    // The histogram query and drop for one column, both on histogram_statistics.
    private static List<String> histogramSqls(String name) {
        return ImmutableList.of(
                StatisticSQLBuilder.buildQueryHistogramStatisticsSQL(1L, ImmutableList.of(name)),
                StatisticSQLBuilder.buildDropHistogramSQL(1L, ImmutableList.of(name)));
    }

    @Test
    void shortColumnNamesArePlainInPredicates() {
        List<String> names = ImmutableList.of("c1", "c2");
        String full = StatisticSQLBuilder.buildQueryFullStatisticsSQL(1L, names,
                ImmutableList.of(IntegerType.INT, IntegerType.INT));
        Assertions.assertTrue(full.contains("table_id = 1 and column_name in (\"c1\", \"c2\")"), full);

        String partition = StatisticSQLBuilder.buildQueryPartitionStatisticsSQL(1L, ImmutableList.of(2L), names);
        Assertions.assertTrue(partition.contains("`column_name` in ('c1','c2')"), partition);

        String histogram = StatisticSQLBuilder.buildQueryHistogramStatisticsSQL(1L, names);
        Assertions.assertTrue(histogram.contains("table_id = 1 and column_name in ('c1', 'c2')"), histogram);

        Assertions.assertEquals("delete from histogram_statistics where table_id = 1 and column_name in ('c1', 'c2')",
                StatisticSQLBuilder.buildDropHistogramSQL(1L, names));
    }

    // Names are stored hashed above the PK limit of their table, so the read and drop predicates must match that.
    @Test
    void longColumnNamesAreHashedInPredicate() {
        String atColumnLimit = "c".repeat(StatisticUtils.COLUMN_NAME_PK_MAX_BYTES);
        String overColumnLimit = "c".repeat(StatisticUtils.COLUMN_NAME_PK_MAX_BYTES + 1);
        String overHistogramLimit = "c".repeat(StatisticUtils.HISTOGRAM_COLUMN_NAME_PK_MAX_BYTES + 1);

        columnStatsSqls(atColumnLimit).forEach(sql -> Assertions.assertTrue(sql.contains(atColumnLimit), sql));
        histogramSqls(atColumnLimit).forEach(sql -> Assertions.assertTrue(sql.contains(atColumnLimit), sql));

        String hash = StatisticUtils.toStoredColumnName(overColumnLimit);
        Assertions.assertNotEquals(overColumnLimit, hash);
        columnStatsSqls(overColumnLimit).forEach(sql -> Assertions.assertFalse(sql.contains(overColumnLimit), sql));
        columnStatsSqls(overColumnLimit).forEach(sql -> Assertions.assertTrue(sql.contains(hash), sql));
        // still within the limit of histogram_statistics
        histogramSqls(overColumnLimit).forEach(sql -> Assertions.assertTrue(sql.contains(overColumnLimit), sql));

        String histogramHash = StatisticUtils.toStoredHistogramColumnName(overHistogramLimit);
        Assertions.assertNotEquals(overHistogramLimit, histogramHash);
        histogramSqls(overHistogramLimit).forEach(sql -> Assertions.assertFalse(sql.contains(overHistogramLimit), sql));
        histogramSqls(overHistogramLimit).forEach(sql -> Assertions.assertTrue(sql.contains(histogramHash), sql));
    }

    @Test
    void emptyColumnListOmitsColumnPredicate() {
        List<String> none = ImmutableList.of();
        String partition = StatisticSQLBuilder.buildQueryPartitionStatisticsSQL(1L, ImmutableList.of(2L), none);
        Assertions.assertFalse(partition.contains("`column_name` in"), partition);

        String histogram = StatisticSQLBuilder.buildQueryHistogramStatisticsSQL(1L, none);
        Assertions.assertFalse(histogram.contains("`column_name` in"), histogram);
    }

    @Test
    void restoreColumnNamesMapsHashesBackToRequestedNames() {
        TStatisticData shortRow = row(StatisticUtils.toStoredColumnName("c1"));
        String longName = "c".repeat(StatisticUtils.COLUMN_NAME_PK_MAX_BYTES + 1);
        TStatisticData longRow = row(StatisticUtils.toStoredColumnName(longName));

        StatisticUtils.restoreColumnNames(ImmutableList.of(shortRow, longRow),
                ImmutableList.of("c1", longName), false);

        Assertions.assertEquals("c1", shortRow.getColumnName());
        Assertions.assertEquals(longName, longRow.getColumnName());
    }

    // In shared-data the stats tables have no key size limit and keep the raw names they always stored.
    @Test
    void sharedDataReadsRawLongColumnNames() {
        new MockUp<RunMode>() {
            @Mock
            public RunMode getCurrentRunMode() {
                return RunMode.SHARED_DATA;
            }
        };
        String longName = "c".repeat(StatisticUtils.HISTOGRAM_COLUMN_NAME_PK_MAX_BYTES + 1);
        columnStatsSqls(longName).forEach(sql -> Assertions.assertTrue(sql.contains(longName), sql));
        histogramSqls(longName).forEach(sql -> Assertions.assertTrue(sql.contains(longName), sql));
        columnStatsSqls(longName).forEach(sql ->
                Assertions.assertFalse(sql.contains(StatisticUtils.HASHED_COLUMN_NAME_PREFIX), sql));
        histogramSqls(longName).forEach(sql ->
                Assertions.assertFalse(sql.contains(StatisticUtils.HASHED_COLUMN_NAME_PREFIX), sql));
    }

    // A column whose name equals the stored hash of another column must not pick up that column's row.
    @Test
    void restoreColumnNamesSameHashNoCollision() {
        String longName = "c".repeat(StatisticUtils.COLUMN_NAME_PK_MAX_BYTES + 1);
        String hash = StatisticUtils.toStoredColumnName(longName);
        TStatisticData longRow = row(StatisticUtils.toStoredColumnName(longName));
        TStatisticData hashRow = row(StatisticUtils.toStoredColumnName(hash));
        Assertions.assertNotEquals(longRow.getColumnName(), hashRow.getColumnName());

        StatisticUtils.restoreColumnNames(ImmutableList.of(longRow, hashRow),
                ImmutableList.of(longName, hash), false);

        Assertions.assertEquals(longName, longRow.getColumnName());
        Assertions.assertEquals(hash, hashRow.getColumnName());
    }

    private static TStatisticData row(String columnName) {
        TStatisticData data = new TStatisticData();
        data.setColumnName(columnName);
        return data;
    }
}
