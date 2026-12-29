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
import com.starrocks.common.Pair;
import com.starrocks.common.Status;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.metric.LongCounterMetric;
import com.starrocks.metric.MetricRepo;
import com.starrocks.metric.MetricWithLabelGroup;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.optimizer.base.ColumnIdentifier;
import com.starrocks.statistic.StatisticExecutor;
import com.starrocks.thrift.TGlobalDict;
import com.starrocks.thrift.TStatisticData;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.type.VarcharType;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;
import java.util.Set;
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

    @SuppressWarnings("unchecked")
    private static Set<ColumnIdentifier> noDictColumns() throws ReflectiveOperationException {
        java.lang.reflect.Field field = CacheDictManager.class.getDeclaredField("NO_DICT_STRING_COLUMNS");
        field.setAccessible(true);
        return (Set<ColumnIdentifier>) field.get(null);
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

    // The BE's answer to the dict query: a dict with the given values, or a global dict error.
    private static void answerDictQueries(List<String> values, boolean globalDictError) {
        new MockUp<StatisticExecutor>() {
            @Mock
            public Pair<List<TStatisticData>, Status> queryDictSync(Long dbId, Long tableId, ColumnId columnId) {
                if (globalDictError) {
                    return Pair.create(List.of(), new Status(TStatusCode.GLOBAL_DICT_ERROR, "not low cardinality"));
                }
                TGlobalDict globalDict = new TGlobalDict();
                for (int i = 0; i < values.size(); i++) {
                    globalDict.addToIds(i + 1);
                    globalDict.addToStrings(ByteBuffer.wrap(values.get(i).getBytes(StandardCharsets.UTF_8)));
                }
                TStatisticData data = new TStatisticData();
                data.setDict(globalDict);
                data.setMeta_version(1000L);
                return Pair.create(List.of(data), Status.OK);
            }
        };
    }

    @Test
    public void testACollectedDictIsCountedAsCollected() {
        answerDictQueries(List.of("a", "b"), false);
        CacheDictManager manager = new CacheDictManager();
        ColumnIdentifier column = new ColumnIdentifier(30131L, ColumnId.create("c1"));
        long collected = count(MetricRepo.COUNTER_LOW_CARDINALITY_DICT_COLLECT, CacheDictManager.COLLECT_COLLECTED);

        Assertions.assertTrue(cacheOf(manager).get(column).join().isPresent());

        Assertions.assertEquals(collected + 1,
                count(MetricRepo.COUNTER_LOW_CARDINALITY_DICT_COLLECT, CacheDictManager.COLLECT_COLLECTED));
    }

    @Test
    public void testAColumnWithoutADictIsCountedAsNoDict() throws ReflectiveOperationException {
        answerDictQueries(List.of(), true);
        CacheDictManager manager = new CacheDictManager();
        ColumnIdentifier column = new ColumnIdentifier(30141L, ColumnId.create("c1"));
        long noDict = count(MetricRepo.COUNTER_LOW_CARDINALITY_DICT_COLLECT, CacheDictManager.COLLECT_NO_DICT);

        Assertions.assertFalse(cacheOf(manager).get(column).join().isPresent());

        Assertions.assertEquals(noDict + 1,
                count(MetricRepo.COUNTER_LOW_CARDINALITY_DICT_COLLECT, CacheDictManager.COLLECT_NO_DICT));
        // The column is now marked as having no dict, a static set shared with other tests.
        Assertions.assertTrue(noDictColumns().remove(column));
    }

    @Test
    public void testADictWithNoValuesIsCountedAsEmpty() throws ReflectiveOperationException {
        // The BE returns a dict without values, for example for an empty table. The column can still get a dict
        // later, so it is not marked as having none.
        answerDictQueries(List.of(), false);
        CacheDictManager manager = new CacheDictManager();
        ColumnIdentifier column = new ColumnIdentifier(30161L, ColumnId.create("c1"));
        long empty = count(MetricRepo.COUNTER_LOW_CARDINALITY_DICT_COLLECT, CacheDictManager.COLLECT_EMPTY);
        long noDict = count(MetricRepo.COUNTER_LOW_CARDINALITY_DICT_COLLECT, CacheDictManager.COLLECT_NO_DICT);

        Assertions.assertFalse(cacheOf(manager).get(column).join().isPresent());

        Assertions.assertEquals(empty + 1,
                count(MetricRepo.COUNTER_LOW_CARDINALITY_DICT_COLLECT, CacheDictManager.COLLECT_EMPTY));
        Assertions.assertEquals(noDict,
                count(MetricRepo.COUNTER_LOW_CARDINALITY_DICT_COLLECT, CacheDictManager.COLLECT_NO_DICT));
        Assertions.assertFalse(noDictColumns().contains(column));
    }

    @Test
    public void testATimedOutDictQueryIsCountedAsFailed() {
        // A timed-out dict query returns no rows with a non-OK status instead of throwing.
        new MockUp<StatisticExecutor>() {
            @Mock
            public Pair<List<TStatisticData>, Status> queryDictSync(Long dbId, Long tableId, ColumnId columnId) {
                return Pair.create(List.of(), new Status(TStatusCode.TIMEOUT, "query timeout"));
            }
        };
        CacheDictManager manager = new CacheDictManager();
        ColumnIdentifier column = new ColumnIdentifier(30151L, ColumnId.create("c1"));
        long failed = count(MetricRepo.COUNTER_LOW_CARDINALITY_DICT_COLLECT, CacheDictManager.COLLECT_FAILED);
        long empty = count(MetricRepo.COUNTER_LOW_CARDINALITY_DICT_COLLECT, CacheDictManager.COLLECT_EMPTY);

        Assertions.assertFalse(cacheOf(manager).get(column).join().isPresent());

        Assertions.assertEquals(failed + 1,
                count(MetricRepo.COUNTER_LOW_CARDINALITY_DICT_COLLECT, CacheDictManager.COLLECT_FAILED));
        Assertions.assertEquals(empty,
                count(MetricRepo.COUNTER_LOW_CARDINALITY_DICT_COLLECT, CacheDictManager.COLLECT_EMPTY));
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

            // A visible load that was not checked against the dict drops it; one that was checked keeps it.
            long notChecked = count(MetricRepo.COUNTER_LOW_CARDINALITY_DICT_INVALIDATE,
                    CacheDictManager.INVALIDATE_NOT_CHECKED_BY_LOAD);
            cache.put(column, CompletableFuture.completedFuture(Optional.of(dict(1000L))));
            manager.removeGlobalDictsNotValidatedBy(table, List.of(c1.getColumnId()));
            Assertions.assertTrue(cache.asMap().containsKey(column));
            manager.removeGlobalDictsNotValidatedBy(table, List.of());
            Assertions.assertFalse(cache.asMap().containsKey(column));
            Assertions.assertEquals(notChecked + 1, count(MetricRepo.COUNTER_LOW_CARDINALITY_DICT_INVALIDATE,
                    CacheDictManager.INVALIDATE_NOT_CHECKED_BY_LOAD));

            // A collection running while loads become visible is discarded and counted once, however many loads.
            long discarded = count(MetricRepo.COUNTER_LOW_CARDINALITY_DICT_INVALIDATE,
                    CacheDictManager.INVALIDATE_COLLECTION_DISCARDED);
            CompletableFuture<Optional<ColumnDict>> running = new CompletableFuture<>();
            cache.put(column, running);
            manager.removeGlobalDictsNotValidatedBy(table, List.of());
            CompletableFuture<Optional<ColumnDict>> entry = cache.asMap().get(column);
            manager.removeGlobalDictsNotValidatedBy(table, List.of());
            Assertions.assertSame(entry, cache.asMap().get(column));
            Assertions.assertEquals(discarded + 1, count(MetricRepo.COUNTER_LOW_CARDINALITY_DICT_INVALIDATE,
                    CacheDictManager.INVALIDATE_COLLECTION_DISCARDED));
            running.complete(Optional.of(dict(3000L)));
            Assertions.assertFalse(entry.join().isPresent());
        } finally {
            UtFrameUtils.tearDownForPersisTest();
        }
    }
}
