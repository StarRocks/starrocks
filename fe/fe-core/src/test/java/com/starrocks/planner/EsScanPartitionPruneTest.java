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

package com.starrocks.planner;

import com.starrocks.catalog.EsTable;
import com.starrocks.connector.elasticsearch.EsMetaStateTracker;
import com.starrocks.connector.elasticsearch.EsShardPartitions;
import com.starrocks.connector.elasticsearch.EsShardRouting;
import com.starrocks.connector.elasticsearch.EsTablePartitions;
import com.starrocks.connector.elasticsearch.SearchContext;
import com.starrocks.sql.optimizer.operator.logical.LogicalEsScanOperator;
import com.starrocks.sql.optimizer.rewrite.OptExternalPartitionPruner;
import com.starrocks.thrift.TNetworkAddress;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

// The optimizer can prune the partitions of one scan several times, e.g. once more after the early mv rewrite stage.
// Each time must select the ES indices anew: an index selected twice is scanned twice and returns duplicate rows.
public class EsScanPartitionPruneTest extends MaterializedViewTestBase {
    private static final String ES_INDEX = "es_idx";

    @BeforeAll
    public static void beforeClass() throws Exception {
        MaterializedViewTestBase.beforeClass();
        starRocksAssert.useDatabase(MATERIALIZED_DB_NAME);
        // Mocked before the table is created, since the background sync picks the table up as soon as it exists.
        mockEsSync();
        starRocksAssert.withTable("CREATE EXTERNAL TABLE t_es (k bigint, name varchar(20)) ENGINE=ELASTICSEARCH " +
                "PROPERTIES('hosts'='http://127.0.0.1:9200', 'index'='" + ES_INDEX + "')");
        getEsTable().syncTableMetaData(null);
        starRocksAssert.withTable("CREATE TABLE t_es_join (k bigint, v int) DUPLICATE KEY(k) " +
                "DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')");
        createAndRefreshMV(MATERIALIZED_DB_NAME, "CREATE MATERIALIZED VIEW mv_es_join DISTRIBUTED BY HASH(k) " +
                "REFRESH DEFERRED MANUAL PROPERTIES('replication_num'='1') AS " +
                "SELECT k, sum(v) AS s FROM t_es_join GROUP BY k");
    }

    // One index with one shard.
    private static void mockEsSync() {
        EsShardRouting routing =
                new EsShardRouting(ES_INDEX, 0, true, new TNetworkAddress("127.0.0.1", 9300), "node1");
        routing.setHttpAddress(new TNetworkAddress("127.0.0.1", 9200));
        EsShardPartitions shards = new EsShardPartitions(ES_INDEX);
        shards.addShardRouting(0, List.of(routing));
        EsTablePartitions partitions = new EsTablePartitions();
        partitions.addIndexState(ES_INDEX, shards);

        new MockUp<EsMetaStateTracker>() {
            @Mock
            public SearchContext run(Invocation invocation) {
                return ((EsMetaStateTracker) invocation.getInvokedInstance()).searchContext();
            }
        };
        new MockUp<SearchContext>() {
            @Mock
            public EsTablePartitions tablePartitions() {
                return partitions;
            }
        };
    }

    private static EsTable getEsTable() {
        return (EsTable) getTable(MATERIALIZED_DB_NAME, "t_es");
    }

    private void assertScansEachShardOnce(String sql) throws Exception {
        List<ScanNode> esScans = getExecPlan(sql).getScanNodes().stream()
                .filter(node -> node instanceof EsScanNode).toList();
        Assertions.assertEquals(1, esScans.size());
        Assertions.assertEquals(1, esScans.get(0).getScanRangeLocations(0).size());
    }

    @Test
    public void testJoinWithTableThatHasCandidateMv() throws Exception {
        String sql = "SELECT e.k, e.name, t.v FROM t_es e JOIN t_es_join t ON e.k = t.k";
        boolean multiStages = connectContext.getSessionVariable().isEnableMaterializedViewMultiStagesRewrite();
        try {
            connectContext.getSessionVariable().setEnableMaterializedViewMultiStagesRewrite(true);
            assertScansEachShardOnce(sql);
            connectContext.getSessionVariable().setEnableMaterializedViewMultiStagesRewrite(false);
            assertScansEachShardOnce(sql);
        } finally {
            connectContext.getSessionVariable().setEnableMaterializedViewMultiStagesRewrite(multiStages);
        }
    }

    @Test
    public void testPruneAgainReplacesSelectedIndex() {
        LogicalEsScanOperator scan = new LogicalEsScanOperator(getEsTable(), Map.of(), Map.of(), -1, null, null);
        OptExternalPartitionPruner.prunePartitions(null, scan);
        List<EsShardPartitions> firstSelection = scan.getSelectedIndex();
        Assertions.assertEquals(1, firstSelection.size());

        // A copy starts with the selection of the original, and pruning it leaves the original alone.
        LogicalEsScanOperator copy = new LogicalEsScanOperator.Builder().withOperator(scan).build();
        Assertions.assertEquals(firstSelection, copy.getSelectedIndex());
        OptExternalPartitionPruner.prunePartitions(null, copy);
        Assertions.assertEquals(1, copy.getSelectedIndex().size());
        Assertions.assertEquals(1, scan.getSelectedIndex().size());

        OptExternalPartitionPruner.prunePartitions(null, scan);
        Assertions.assertEquals(firstSelection, scan.getSelectedIndex());
    }
}
