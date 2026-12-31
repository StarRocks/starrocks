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
package com.starrocks.server;

import com.starrocks.catalog.Column;
import com.starrocks.catalog.Table;
import com.starrocks.common.FeConstants;
import com.starrocks.connector.CatalogConnectorMetadata;
import com.starrocks.connector.ConnectorMetadata;
import com.starrocks.connector.informationschema.InformationSchemaMetadata;
import com.starrocks.connector.statistics.ConnectorTableColumnStats;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.rule.tree.VariantPathRewriteRule;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.StatisticStorage;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsPlan;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsRequest;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsWork;
import com.starrocks.type.IntegerType;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class MetadataScanStatsSourcesTest {
    @Test
    public void testParseUpdateTimeOfCachedStatistics() {
        assertEquals(LocalDateTime.of(2026, 12, 6, 16, 59, 20),
                MetadataScanStatsSources.parseUpdateTime("2026-12-06 16:59:20"));
        assertEquals(LocalDateTime.of(2026, 12, 6, 16, 59, 20, 500_000_000),
                MetadataScanStatsSources.parseUpdateTime("2026-12-06 16:59:20.5"));
        // statistics without a time, or one that is not a datetime, give no time to compare snapshots with
        assertNull(MetadataScanStatsSources.parseUpdateTime(null));
        assertNull(MetadataScanStatsSources.parseUpdateTime(""));
        assertNull(MetadataScanStatsSources.parseUpdateTime("not a time"));
    }
    @Test
    public void testAnalyzedColumnsSkipCountPlaceholder() {
        ColumnRefOperator c1 = new ColumnRefOperator(1, IntegerType.INT, "c1", true);
        ColumnRefOperator count = new ColumnRefOperator(2, IntegerType.BIGINT, "___count___", true);
        Map<ColumnRefOperator, Column> columns = new LinkedHashMap<>();
        columns.put(c1, new Column("c1", IntegerType.INT));
        columns.put(count, new Column("___count___", IntegerType.BIGINT));
        assertEquals(List.of(c1), MetadataScanStatsSources.analyzedColumnRefs(mock(Table.class), columns));
    }

    @Test
    public void testAnalyzedColumnsSkipIcebergFileShuffleKey() {
        Map<ColumnRefOperator, Column> columns = new LinkedHashMap<>();
        for (String name : List.of("k", "$file_spec_id", "$file_partition_value_0", "$file_old_partition_key")) {
            columns.put(new ColumnRefOperator(columns.size() + 1, IntegerType.INT, name, true),
                    new Column(name, IntegerType.INT));
        }
        assertEquals(List.of("k"), MetadataScanStatsSources.analyzedColumnRefs(mock(Table.class), columns).stream()
                .map(ColumnRefOperator::getName).toList());

        // a real column of that name has statistics like any other
        Table table = mock(Table.class);
        when(table.getColumn("$file_spec_id")).thenReturn(new Column("$file_spec_id", IntegerType.INT));
        assertEquals(List.of("k", "$file_spec_id"), MetadataScanStatsSources.analyzedColumnRefs(table, columns).stream()
                .map(ColumnRefOperator::getName).toList());
    }

    @Test
    public void testAnalyzedColumnsSkipVariantPathColumn() {
        ColumnRefOperator k = new ColumnRefOperator(1, IntegerType.INT, "k", true);
        ColumnRefOperator path = new ColumnRefOperator(2, IntegerType.BIGINT, "data.id", true);
        path.setHints(List.of(VariantPathRewriteRule.COLUMN_REF_HINT));
        Map<ColumnRefOperator, Column> columns = new LinkedHashMap<>();
        columns.put(k, new Column("k", IntegerType.INT));
        columns.put(path, new Column("data.id", IntegerType.BIGINT));
        assertEquals(List.of(k), MetadataScanStatsSources.analyzedColumnRefs(mock(Table.class), columns));
    }

    @Test
    public void testPartitionSourceThroughCatalogMetadata() {
        ConnectorMetadata connector = mock(ConnectorMetadata.class);
        MetadataMgr manager = mock(MetadataMgr.class);
        ScanStatsRequest request = mock(ScanStatsRequest.class);
        ScanStatsPlan plan = new ScanStatsPlan(null, new ScanStatsWork(0, 10, false), null, deadline -> null);
        when(request.catalogName()).thenReturn("catalog");
        when(connector.planFileStatistics(request)).thenReturn(plan);
        when(manager.getOptionalMetadata("catalog")).thenReturn(Optional.of(new CatalogConnectorMetadata(
                connector, new InformationSchemaMetadata("catalog"), null)));
        assertSame(plan, new MetadataScanStatsSources(manager).fileMetadata(request));
    }

    // The ANALYZE time of a column is when its cached statistics were written, in the statistics session's time zone;
    // a column without statistics, or with a time that does not parse, has none.
    @Test
    public void testAnalyzedAtMillisPerColumn() {
        ColumnRefOperator c1 = new ColumnRefOperator(1, IntegerType.INT, "c1", true);
        ColumnRefOperator c2 = new ColumnRefOperator(2, IntegerType.INT, "c2", true);
        ColumnRefOperator c3 = new ColumnRefOperator(3, IntegerType.INT, "c3", true);
        ColumnRefOperator count = new ColumnRefOperator(4, IntegerType.BIGINT, "___count___", true);
        Map<ColumnRefOperator, Column> columns = new LinkedHashMap<>();
        for (ColumnRefOperator ref : List.of(c1, c2, c3, count)) {
            columns.put(ref, new Column(ref.getName(), ref.getType()));
        }
        Table table = mock(Table.class);
        ScanStatsRequest request = mock(ScanStatsRequest.class);
        when(request.columns()).thenReturn(columns);
        when(request.table()).thenReturn(table);
        ColumnStatistic known = ColumnStatistic.builder().setMinValue(0).setMaxValue(10).setDistinctValuesCount(10)
                .setAverageRowSize(4).setNullsFraction(0).build();
        StatisticStorage storage = mock(StatisticStorage.class);
        // the placeholder column is not asked for
        when(storage.getConnectorTableStatistics(table, List.of("c1", "c2", "c3"), false)).thenReturn(List.of(
                new ConnectorTableColumnStats(known, 100, "2026-12-06 16:59:20"),
                ConnectorTableColumnStats.unknown(),
                new ConnectorTableColumnStats(known, 100, "not a time")));
        new MockUp<GlobalStateMgr>() {
            @Mock
            public StatisticStorage getStatisticStorage() {
                return storage;
            }
        };

        boolean unitTest = FeConstants.runningUnitTest;
        FeConstants.runningUnitTest = false;
        try {
            long written = LocalDateTime.of(2026, 12, 6, 16, 59, 20)
                    .atZone(MetadataScanStatsSources.statisticsTimeZone()).toInstant().toEpochMilli();
            assertEquals(Map.of(c1, written),
                    new MetadataScanStatsSources(mock(MetadataMgr.class)).analyzedAtMillis(request));
        } finally {
            FeConstants.runningUnitTest = unitTest;
        }
    }
}
