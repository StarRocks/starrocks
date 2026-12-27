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

import com.starrocks.catalog.Database;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.common.Config;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.statistic.StatisticExecutor;
import com.starrocks.thrift.TStatisticData;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

public class ScopedRowCountRefreshTest {
    private static ConnectContext connectContext;

    @BeforeAll
    public static void setUp() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        connectContext = UtFrameUtils.createDefaultCtx();
        StarRocksAssert starRocksAssert = new StarRocksAssert(connectContext);
        starRocksAssert.withDatabase("scoped_stats_test").useDatabase("scoped_stats_test");
        starRocksAssert.withTable("CREATE TABLE t (k BIGINT) ENGINE=OLAP " +
                "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 " +
                "PROPERTIES (\"replication_num\"=\"1\")");
    }

    @Test
    public void refreshOnlyRequestedPartitionsAndNeverIssueAnEmptyUnboundedRead() {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("scoped_stats_test");
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(db.getFullName(), "t");
        List<Partition> partitions = new ArrayList<>(table.getPartitions());
        long id = partitions.stream().mapToLong(Partition::getId).max().orElseThrow() + 1;
        while (partitions.size() < 1003) {
            Partition partition = new Partition(id, "p" + id, null);
            id++;
            table.addPartition(partition);
            partitions.add(partition);
        }
        Assertions.assertEquals(1003, table.getPartitions().size());
        Partition temporary = new Partition(id, "temporary", null);
        table.addTempPartition(temporary);

        List<List<Long>> requests = Collections.synchronizedList(new ArrayList<>());
        new MockUp<StatisticExecutor>() {
            @Mock
            public List<TStatisticData> queryTableStats(ConnectContext context, Long tableId, List<Long> partitionIds) {
                requests.add(new ArrayList<>(partitionIds));
                List<TStatisticData> rows = new ArrayList<>();
                for (Long partitionId : partitionIds) {
                    TStatisticData data = new TStatisticData();
                    data.setPartitionId(partitionId);
                    data.setRowCount(partitionId * 10);
                    rows.add(data);
                }
                return rows;
            }
        };

        CachedStatisticStorage storage = new CachedStatisticStorage();
        TableStatsCacheKey changed = new TableStatsCacheKey(table.getId(), partitions.get(0).getId());
        TableStatsCacheKey unchanged = new TableStatsCacheKey(table.getId(), partitions.get(1).getId());
        storage.tableStatsCache.synchronous().put(unchanged, Optional.of(123L));

        int originalLimit = Config.expr_children_limit;
        Config.expr_children_limit = 4096;
        try {
            storage.refreshTableStatistic(table, List.of(changed.getPartitionId()), true);
            Assertions.assertEquals(1, requests.size());
            Assertions.assertEquals(List.of(changed.getPartitionId()), requests.get(0));
            Assertions.assertEquals(Optional.of(changed.getPartitionId() * 10),
                    storage.tableStatsCache.synchronous().getIfPresent(changed));
            Assertions.assertEquals(Optional.of(123L), storage.tableStatsCache.synchronous().getIfPresent(unchanged));

            storage.refreshTableStatistic(table,
                    Arrays.asList(null, temporary.getId(), 999999L), true);
            storage.refreshTableStatistic(table, Collections.emptyList(), true);
            Assertions.assertEquals(1, requests.size(), "null, temp, missing, and empty scopes must not query");

            // A refresh without a scope (or with a null scope) still reloads all formal partitions.
            storage.refreshTableStatistic(table, true);
            Assertions.assertEquals(2, requests.size());
            Assertions.assertEquals(partitions.size(), requests.get(1).size());
            Assertions.assertFalse(requests.get(1).contains(temporary.getId()));

            storage.refreshTableStatistic(table, null, true);
            Assertions.assertEquals(3, requests.size());
            Assertions.assertEquals(partitions.size(), requests.get(2).size());
            Assertions.assertFalse(requests.get(2).contains(temporary.getId()));

            // Configured batching flushes as soon as the threshold is reached. The exact-boundary
            // case must not issue a second query with an empty ID list (which is an unbounded predicate).
            Config.expr_children_limit = 2;
            storage.refreshTableStatistic(table,
                    List.of(partitions.get(0).getId(), partitions.get(1).getId()), true);
            Assertions.assertEquals(4, requests.size());
            Assertions.assertEquals(List.of(partitions.get(0).getId(), partitions.get(1).getId()), requests.get(3));
        } finally {
            Config.expr_children_limit = originalLimit;
        }
    }
}
