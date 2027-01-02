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

package com.starrocks.task;

import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.thrift.TTabletSchema;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import com.starrocks.warehouse.cngroup.WarehouseComputeResource;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class RollupTabletIndexesTest {
    private static StarRocksAssert starRocksAssert;

    @BeforeAll
    public static void beforeAll() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        starRocksAssert = new StarRocksAssert(UtFrameUtils.createDefaultCtx());
        starRocksAssert.withDatabase("rollup_indexes").useDatabase("rollup_indexes");
    }

    // BE rejects a tablet schema with an index on a column that the schema lacks, so a rollup must only get the
    // indexes on the columns it has.
    @Test
    public void testRollupTabletsOnlyGetTheirOwnIndexes() throws Exception {
        starRocksAssert.withTable("create table t (k int, v varchar(20), w varchar(20), "
                + "index idx_v (v) using ngrambf ('gram_num' = '4', 'bloom_filter_fpp' = '0.05'), "
                + "index idx_w (w) using ngrambf ('gram_num' = '4', 'bloom_filter_fpp' = '0.05')) "
                + "duplicate key(k) distributed by hash(k) buckets 1 "
                + "rollup (r_none (k), r_w (k, w)) properties ('replication_num' = '1')");
        OlapTable table = (OlapTable) starRocksAssert.getTable("rollup_indexes", "t");
        PhysicalPartition partition = table.getPhysicalPartitions().iterator().next();

        List<CreateReplicaTask> tasks = TabletTaskExecutor.buildCreateReplicaTasks(1L, table, partition,
                WarehouseComputeResource.DEFAULT, new TabletTaskExecutor.CreateTabletOption());

        Map<Long, Integer> numIndexes = new HashMap<>();
        for (CreateReplicaTask task : tasks) {
            TTabletSchema schema = task.toThrift().getTablet_schema();
            numIndexes.put(schema.getId(), schema.isSetIndexes() ? schema.getIndexes().size() : 0);
        }
        Assertions.assertEquals(Map.of(
                table.getIndexMetaByMetaId(table.getBaseIndexMetaId()).getSchemaId(), 2,
                table.getIndexMetaByMetaId(table.getIndexMetaIdByName("r_none")).getSchemaId(), 0,
                table.getIndexMetaByMetaId(table.getIndexMetaIdByName("r_w")).getSchemaId(), 1), numIndexes);
    }
}
