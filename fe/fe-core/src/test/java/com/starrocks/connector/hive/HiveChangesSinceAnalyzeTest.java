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

package com.starrocks.connector.hive;

import com.starrocks.catalog.HiveTable;
import com.starrocks.common.tvr.TvrTableSnapshot;
import com.starrocks.connector.ConnectorProperties;
import com.starrocks.connector.ConnectorType;
import com.starrocks.connector.HdfsEnvironment;
import com.starrocks.connector.statistics.ConnectorPartitionSummary;
import com.starrocks.connector.statistics.TableChangesSince;
import com.starrocks.statistic.StatisticUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

// Hive tells the partitions added since ANALYZE apart, and nothing else: writes to the partitions it saw cannot be
// told, so the table is never reported unchanged.
public class HiveChangesSinceAnalyzeTest {
    private static final long ANALYZED_AT = 1_000_000L;

    private HiveMetastoreOperations hmsOps;
    private HiveMetadata metadata;
    private HiveTable table;
    private final Map<String, Partition> partitions = new HashMap<>();

    @BeforeEach
    public void setUp() {
        hmsOps = Mockito.mock(HiveMetastoreOperations.class);
        metadata = new HiveMetadata("hive0", new HdfsEnvironment(), hmsOps, null, null, Optional.empty(), null,
                new ConnectorProperties(ConnectorType.HIVE));
        table = Mockito.mock(HiveTable.class);
        Mockito.when(table.getCatalogDBName()).thenReturn("db");
        Mockito.when(table.getCatalogTableName()).thenReturn("tbl");
        Mockito.when(table.getName()).thenReturn("tbl");
        Mockito.when(table.isUnPartitioned()).thenReturn(false);
        Mockito.when(table.getPartitionColumnNames()).thenReturn(List.of("dt"));
        Mockito.when(table.partitionNullValues()).thenCallRealMethod();
        Mockito.when(hmsOps.getPartitionByNames(Mockito.eq(table), Mockito.anyList())).thenReturn(partitions);
    }

    private void partition(String name, long createTimeSeconds, long rows) {
        partitions.put(name, Partition.builder().setParams(Map.of("numRows", String.valueOf(rows)))
                .setCreateTime(createTimeSeconds).build());
    }

    private TableChangesSince since(List<String> current, String... analyzed) {
        Mockito.when(hmsOps.getPartitionKeys("db", "tbl")).thenReturn(current);
        long[] hashes = new long[analyzed.length];
        for (int i = 0; i < analyzed.length; i++) {
            hashes[i] = ConnectorPartitionSummary.hashPartitionName(analyzed[i]);
        }
        return metadata.getChangesSinceAnalyze(table, TvrTableSnapshot.empty(), ANALYZED_AT, hashes);
    }

    @Test
    public void testNoNewPartitions() {
        Assertions.assertTrue(since(List.of("dt=1", "dt=2"), "dt=1", "dt=2").isUnknown());
        // nothing but the partition names is read
        Mockito.verify(hmsOps, Mockito.never()).getPartitionByNames(Mockito.any(), Mockito.anyList());
    }

    @Test
    public void testPartitionsCreatedAfterAnalyze() {
        // the row counts come from the partitions' parameters, not their column statistics
        partition("dt=3", ANALYZED_AT / 1000 + 10, 30);
        partition("dt=4", ANALYZED_AT / 1000 + 20, 40);
        Assertions.assertEquals(70, since(List.of("dt=1", "dt=2", "dt=3", "dt=4"), "dt=1", "dt=2").appendedRows());
        Mockito.verify(hmsOps).getPartitionByNames(table, List.of("dt=3", "dt=4"));
        Mockito.verify(hmsOps, Mockito.never()).getPartitionStatistics(Mockito.any(), Mockito.anyList());
    }

    // ANALYZE names a NULL partition value NULL, the metastore __HIVE_DEFAULT_PARTITION__
    @Test
    public void testNullPartition() {
        Mockito.when(table.getPartitionColumnNames()).thenReturn(List.of("dt"));
        partition("dt=3", ANALYZED_AT / 1000 + 10, 30);
        Assertions.assertEquals(30, since(List.of("dt=1", "dt=__HIVE_DEFAULT_PARTITION__", "dt=3"),
                "dt=1", "dt=NULL").appendedRows());
        Mockito.verify(hmsOps).getPartitionByNames(table, List.of("dt=3"));
    }

    // ANALYZE writes a long name hashed
    @Test
    public void testLongPartitionNames() {
        String longName = "dt=" + "x".repeat(60);
        partition("dt=3", ANALYZED_AT / 1000 + 10, 30);
        Assertions.assertEquals(30, since(List.of(longName, "dt=3"),
                StatisticUtils.toStoredPartitionName(longName)).appendedRows());
        Mockito.verify(hmsOps).getPartitionByNames(table, List.of("dt=3"));
    }

    // too many partitions added since ANALYZE are not read on the planning thread
    @Test
    public void testManyAddedPartitions() {
        List<String> names = new java.util.ArrayList<>(List.of("dt=0"));
        for (int i = 1; i <= HiveMetadata.MAX_PARTITIONS_ADDED_SINCE_ANALYZE + 1; i++) {
            names.add("dt=" + i);
        }
        Assertions.assertTrue(since(names, "dt=0").isUnknown());
        Mockito.verify(hmsOps, Mockito.never()).getPartitionByNames(Mockito.any(), Mockito.anyList());
    }

    // a table with many analyzed partitions does not list its partition names on the planning thread
    @Test
    public void testManyAnalyzedPartitions() {
        long[] hashes = new long[HiveMetadata.MAX_ANALYZED_PARTITIONS + 1];
        for (int i = 0; i < hashes.length; i++) {
            hashes[i] = ConnectorPartitionSummary.hashPartitionName("dt=" + i);
        }
        Assertions.assertTrue(metadata.getChangesSinceAnalyze(table, TvrTableSnapshot.empty(), ANALYZED_AT, hashes)
                .isUnknown());
        Mockito.verify(hmsOps, Mockito.never()).getPartitionKeys(Mockito.any(), Mockito.any());
    }

    @Test
    public void testUnknown() {
        // a partition ANALYZE saw was dropped
        Assertions.assertTrue(since(List.of("dt=1"), "dt=1", "dt=2").isUnknown());
        // a partition older than ANALYZE that it did not see
        partition("dt=3", ANALYZED_AT / 1000 - 10, 30);
        Assertions.assertTrue(since(List.of("dt=1", "dt=3"), "dt=1").isUnknown());
        // a new partition without a row count, or with none recorded
        partition("dt=3", ANALYZED_AT / 1000 + 10, -1);
        Assertions.assertTrue(since(List.of("dt=1", "dt=3"), "dt=1").isUnknown());
        partition("dt=3", ANALYZED_AT / 1000 + 10, 0);
        Assertions.assertTrue(since(List.of("dt=1", "dt=3"), "dt=1").isUnknown());
        // a partition whose creation time the metastore did not give
        partition("dt=3", 0, 30);
        Assertions.assertTrue(since(List.of("dt=1", "dt=3"), "dt=1").isUnknown());
        // the analyzed partitions are not known
        Assertions.assertTrue(metadata.getChangesSinceAnalyze(table, TvrTableSnapshot.empty(), ANALYZED_AT, null)
                .isUnknown());
    }
}
