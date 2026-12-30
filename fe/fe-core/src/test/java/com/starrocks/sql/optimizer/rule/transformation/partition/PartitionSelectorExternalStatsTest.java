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

package com.starrocks.sql.optimizer.rule.transformation.partition;

import com.starrocks.catalog.Table;
import com.starrocks.common.Pair;
import com.starrocks.qe.SimpleExecutor;
import com.starrocks.sql.plan.ConnectorPlanTestBase;
import com.starrocks.sql.plan.PlanTestNoneDBBase;
import com.starrocks.statistic.StatisticUtils;
import com.starrocks.thrift.TResultBatch;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class PartitionSelectorExternalStatsTest extends PlanTestNoneDBBase {
    @TempDir
    public static File temp;

    private static Table hiveTable;

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestNoneDBBase.beforeClass();
        File folder = new File(temp, "junit");
        if (!folder.mkdirs()) {
            throw new IOException("Couldn't create folders " + folder);
        }
        ConnectorPlanTestBase.mockAllCatalogs(connectContext, folder.toURI().toString());
        hiveTable = connectContext.getGlobalStateMgr().getMetadataMgr().getTable(connectContext, "hive0",
                "partitioned_db", "t1");
    }

    // Each partition is a literal of its own, escaped, and so is the table uuid.
    @Test
    public void testSqlQuotesEveryPartition() {
        String sql = PartitionSelector.buildExternalTablePartitionStatsSQL("c.d.t'1", List.of("p=1", "p=it's"));
        Assertions.assertTrue(sql.contains("PARTITION_NAME in ('p=1', 'p=it''s')"), sql);
        Assertions.assertTrue(sql.contains("TABLE_UUID IN ('" + StatisticUtils.hashTableUuidForPkStorage("c.d.t'1")
                + "', 'c.d.t''1')"), sql);
    }

    private static TResultBatch batch(List<String[]> rows) {
        TResultBatch batch = new TResultBatch();
        List<ByteBuffer> buffers = new ArrayList<>();
        for (String[] row : rows) {
            String json = "{\"data\":[\"" + row[0] + "\",\"" + row[1] + "\",\"" + row[2] + "\"]}";
            buffers.add(ByteBuffer.wrap(json.getBytes(StandardCharsets.UTF_8)));
        }
        batch.setRows(buffers);
        return batch;
    }

    // Several partitions are looked up at once; each is reported under the name it was asked for: a long one found
    // hashed, and a NULL partition found under NULL.
    @Test
    public void testReportsEveryPartitionUnderItsName() {
        String longName = "par_col=" + "x".repeat(60);
        List<String> sqls = new ArrayList<>();
        new MockUp<SimpleExecutor>() {
            @Mock
            public List<TResultBatch> executeDQL(String sql) {
                sqls.add(sql);
                return List.of(batch(List.of(
                        new String[] {"par_col=0", "1", "10"},
                        new String[] {"par_col=NULL", "2", "20"},
                        new String[] {StatisticUtils.toStoredPartitionName(longName), "3", "30"})));
            }
        };
        Set<String> names = new LinkedHashSet<>(List.of("par_col=0", "par_col=__HIVE_DEFAULT_PARTITION__",
                longName, "par_col=5"));
        Map<String, Pair<Long, Long>> stats = PartitionSelector.getExternalTablePartitionStats(hiveTable, names);
        Assertions.assertEquals(1, sqls.size());
        Assertions.assertEquals(Pair.create(1L, 10L), stats.get("par_col=0"));
        Assertions.assertEquals(Pair.create(2L, 20L), stats.get("par_col=__HIVE_DEFAULT_PARTITION__"));
        Assertions.assertEquals(Pair.create(3L, 30L), stats.get(longName));
        Assertions.assertEquals(3, stats.size());
    }
}
