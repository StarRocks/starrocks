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

package com.starrocks.sql.optimizer.statistics;

import com.github.benmanes.caffeine.cache.AsyncLoadingCache;
import com.google.common.collect.ImmutableMap;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.ColumnId;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.RandomDistributionInfo;
import com.starrocks.catalog.SinglePartitionInfo;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.metric.LongCounterMetric;
import com.starrocks.metric.MetricRepo;
import com.starrocks.metric.MetricWithLabelGroup;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.optimizer.base.ColumnIdentifier;
import com.starrocks.type.VarcharType;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

public class CacheDictManagerMetricsTest {
    private boolean savedInit;

    @BeforeEach
    public void setUp() {
        savedInit = MetricRepo.hasInit;
        MetricRepo.hasInit = true;
    }

    @AfterEach
    public void tearDown() {
        MetricRepo.hasInit = savedInit;
    }

    private static long count(MetricWithLabelGroup<LongCounterMetric> group, String label) {
        return group.getMetric(label).getValue();
    }

    private static AsyncLoadingCache<ColumnIdentifier, Optional<ColumnDict>> cacheOf(CacheDictManager manager) {
        return Deencapsulation.getField(manager, "dictStatistics");
    }

    private static ColumnDict dict(long version) {
        return new ColumnDict(ImmutableMap.of(ByteBuffer.wrap("a".getBytes(StandardCharsets.UTF_8)), 1), version);
    }

    @Test
    public void testCollectionIsCountedAndTimedByResult() {
        CacheDictManager manager = new CacheDictManager();
        // No database: queryDictSync returns no statistics row, so the collection ends as "empty".
        ColumnIdentifier column = new ColumnIdentifier(30101L, ColumnId.create("c1"));
        long empty = count(MetricRepo.COUNTER_LOW_CARDINALITY_DICT_COLLECT, CacheDictManager.COLLECT_EMPTY);
        long collected = count(MetricRepo.COUNTER_LOW_CARDINALITY_DICT_COLLECT, CacheDictManager.COLLECT_COLLECTED);
        long samples = MetricRepo.HISTO_LOW_CARDINALITY_DICT_COLLECT_LATENCY_MS.getCount();

        Assertions.assertFalse(cacheOf(manager).get(column).join().isPresent());

        Assertions.assertEquals(empty + 1,
                count(MetricRepo.COUNTER_LOW_CARDINALITY_DICT_COLLECT, CacheDictManager.COLLECT_EMPTY));
        Assertions.assertEquals(collected,
                count(MetricRepo.COUNTER_LOW_CARDINALITY_DICT_COLLECT, CacheDictManager.COLLECT_COLLECTED));
        Assertions.assertEquals(samples + 1, MetricRepo.HISTO_LOW_CARDINALITY_DICT_COLLECT_LATENCY_MS.getCount());
    }

    @Test
    public void testInvalidationsAreCountedByReason() throws Exception {
        UtFrameUtils.setUpForPersistTest();
        try {
            ConnectContext context = UtFrameUtils.createDefaultCtx();
            context.setThreadLocalInfo();
            Database db = new Database(30111L, "dict_metrics_db");
            GlobalStateMgr.getCurrentState().getLocalMetastore().unprotectCreateDb(db);
            Column c1 = new Column("c1", VarcharType.VARCHAR);
            RandomDistributionInfo distributionInfo = new RandomDistributionInfo(1);
            OlapTable table = new OlapTable(30112L, "dict_metrics_t", List.of(c1), KeysType.DUP_KEYS,
                    new SinglePartitionInfo(), distributionInfo);
            db.registerTableUnlocked(table);
            table.maySetDatabaseId(db.getId());
            Partition partition = new Partition(30113L, 30114L, "p1",
                    new MaterializedIndex(30115L, MaterializedIndex.IndexState.NORMAL), distributionInfo);
            partition.getDefaultPhysicalPartition().setVisibleVersion(PhysicalPartition.PARTITION_INIT_VERSION + 1, 1000L);
            table.addPartition(partition);

            CacheDictManager manager = new CacheDictManager();
            AsyncLoadingCache<ColumnIdentifier, Optional<ColumnDict>> cache = cacheOf(manager);
            ColumnIdentifier column = new ColumnIdentifier(table.getId(), c1.getColumnId());
            long outOfDate = count(MetricRepo.COUNTER_LOW_CARDINALITY_DICT_INVALIDATE,
                    CacheDictManager.INVALIDATE_OUT_OF_DATE);
            long removed = count(MetricRepo.COUNTER_LOW_CARDINALITY_DICT_INVALIDATE, CacheDictManager.INVALIDATE_REMOVED);
            long jsonSubfield = count(MetricRepo.COUNTER_LOW_CARDINALITY_DICT_INVALIDATE,
                    CacheDictManager.INVALIDATE_JSON_SUBFIELD);

            // A current dict is used and nothing is counted.
            cache.put(column, CompletableFuture.completedFuture(Optional.of(dict(1000L))));
            Assertions.assertTrue(manager.hasGlobalDict(table, c1.getColumnId(), 1000L));
            Assertions.assertEquals(outOfDate, count(MetricRepo.COUNTER_LOW_CARDINALITY_DICT_INVALIDATE,
                    CacheDictManager.INVALIDATE_OUT_OF_DATE));

            // The planner finds it older than the table: it is dropped and counted once.
            Assertions.assertFalse(manager.hasGlobalDict(table, c1.getColumnId(), 2000L));
            Assertions.assertEquals(outOfDate + 1, count(MetricRepo.COUNTER_LOW_CARDINALITY_DICT_INVALIDATE,
                    CacheDictManager.INVALIDATE_OUT_OF_DATE));

            // removeGlobalDict drops a cached dict and counts it; with nothing cached it does neither.
            cache.put(column, CompletableFuture.completedFuture(Optional.of(dict(1000L))));
            manager.removeGlobalDict(table, c1.getColumnId());
            Assertions.assertFalse(cache.asMap().containsKey(column));
            manager.removeGlobalDict(table, c1.getColumnId());
            Assertions.assertEquals(removed + 1,
                    count(MetricRepo.COUNTER_LOW_CARDINALITY_DICT_INVALIDATE, CacheDictManager.INVALIDATE_REMOVED));

            // A load drops the dicts of a JSON column's subfields, one count per dropped subfield dict.
            ColumnIdentifier subfield = new ColumnIdentifier(table.getId(), ColumnId.create("j.f1"));
            cache.put(subfield, CompletableFuture.completedFuture(Optional.of(dict(1000L))));
            manager.removeGlobalDictForJson(table.getId(), ColumnId.create("j"));
            Assertions.assertFalse(cache.asMap().containsKey(subfield));
            Assertions.assertEquals(jsonSubfield + 1, count(MetricRepo.COUNTER_LOW_CARDINALITY_DICT_INVALIDATE,
                    CacheDictManager.INVALIDATE_JSON_SUBFIELD));
        } finally {
            UtFrameUtils.tearDownForPersisTest();
        }
    }
}
