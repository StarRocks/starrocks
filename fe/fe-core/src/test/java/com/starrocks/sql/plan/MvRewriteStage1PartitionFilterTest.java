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

package com.starrocks.sql.plan;

import com.starrocks.connector.ConnectorMetadataRequestContext;
import com.starrocks.server.MetadataMgr;
import com.starrocks.sql.common.StarRocksPlannerException;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * The early stage of materialized view rewrite prunes partitions while join predicate push down is off, so the
 * partition-filter-required check has to wait for the prune that follows it.
 */
public class MvRewriteStage1PartitionFilterTest extends ConnectorPlanTestBase {

    private static final String ICEBERG_TABLE = "iceberg0.partitioned_db.t1";
    private static final String HIVE_TABLE = "hive0.partitioned_db.t1";
    private static final String MV = "mv_stage1_partition_filter";
    private boolean prevAllowLakeWithoutPartitionFilter;
    private boolean prevEnableMvMultiStagesRewrite;
    private int prevScanLakePartitionNumLimit;

    @BeforeAll
    public static void beforeClass() throws Exception {
        ConnectorPlanTestBase.beforeClass();
        UtFrameUtils.mockDML();
        // Makes every query on t0 a rewrite candidate.
        starRocksAssert.withRefreshedMaterializedView("create materialized view " + MV
                + " distributed by hash(v1) refresh manual as select v1, v2, v3 from t0");
    }

    @AfterAll
    public static void dropMaterializedView() throws Exception {
        starRocksAssert.dropMaterializedView(MV);
    }

    @BeforeEach
    public void requirePartitionFilters() {
        prevAllowLakeWithoutPartitionFilter = connectContext.getSessionVariable().isAllowLakeWithoutPartitionFilter();
        prevEnableMvMultiStagesRewrite =
                connectContext.getSessionVariable().isEnableMaterializedViewMultiStagesRewrite();
        prevScanLakePartitionNumLimit = connectContext.getSessionVariable().getScanLakePartitionNumLimit();
        connectContext.getSessionVariable().setAllowLakeWithoutPartitionFilter(false);
        connectContext.getSessionVariable().setEnableMaterializedViewMultiStagesRewrite(true);
    }

    @AfterEach
    public void restoreSessionVariables() {
        connectContext.getSessionVariable().setAllowLakeWithoutPartitionFilter(prevAllowLakeWithoutPartitionFilter);
        connectContext.getSessionVariable().setEnableMaterializedViewMultiStagesRewrite(prevEnableMvMultiStagesRewrite);
        connectContext.getSessionVariable().setScanLakePartitionNumLimit(prevScanLakePartitionNumLimit);
    }

    @Test
    public void testIcebergPartitionFilterInOnClause() throws Exception {
        String plan = getFragmentPlan("select t0.v1, i.id from t0 left join " + ICEBERG_TABLE
                + " i on i.id = t0.v1 and i.date = '2020-01-01'");
        assertContains(plan, "IcebergScanNode");
        assertContains(plan, MV);
    }

    @Test
    public void testIcebergPartitionFilterInWhereAboveOuterJoin() throws Exception {
        String plan = getFragmentPlan("select t0.v1, i.id from " + ICEBERG_TABLE
                + " i left join t0 on i.id = t0.v1 where i.date = '2020-01-01'");
        assertContains(plan, "IcebergScanNode");
        assertContains(plan, MV);
    }

    @Test
    public void testIcebergMissingPartitionFilterStillRejected() {
        StarRocksPlannerException e = Assertions.assertThrows(StarRocksPlannerException.class,
                () -> getFragmentPlan("select t0.v1, i.id from t0 left join " + ICEBERG_TABLE + " i on i.id = t0.v1"));
        Assertions.assertTrue(e.getMessage().contains("Partition pruning is invalid"), e.getMessage());
    }

    @Test
    public void testHiveMissingPartitionFilterSkipsPartitionListing() {
        AtomicInteger listPartitionCalls = new AtomicInteger();
        new MockUp<MetadataMgr>() {
            @Mock
            public List<String> listPartitionNames(Invocation invocation, String catalogName, String dbName,
                                                   String tableName, ConnectorMetadataRequestContext requestContext) {
                listPartitionCalls.incrementAndGet();
                return invocation.proceed(catalogName, dbName, tableName, requestContext);
            }

            @Mock
            public List<String> listPartitionNamesByValue(Invocation invocation, String catalogName, String dbName,
                                                          String tableName, List<Optional<String>> partitionValues) {
                listPartitionCalls.incrementAndGet();
                return invocation.proceed(catalogName, dbName, tableName, partitionValues);
            }
        };
        StarRocksPlannerException e = Assertions.assertThrows(StarRocksPlannerException.class,
                () -> getFragmentPlan(
                        "select t0.v1, h.c1 from t0 left join " + HIVE_TABLE + " h on h.c1 = t0.v1"));
        Assertions.assertTrue(e.getMessage().contains("Partition pruning is invalid"), e.getMessage());
        Assertions.assertEquals(0, listPartitionCalls.get());
    }

    @Test
    public void testHivePartitionFilterInOnClauseDefersEnumeration() throws Exception {
        connectContext.getSessionVariable().setScanLakePartitionNumLimit(1);
        AtomicInteger listPartitionCalls = new AtomicInteger();
        new MockUp<MetadataMgr>() {
            @Mock
            public List<String> listPartitionNames(Invocation invocation, String catalogName, String dbName,
                                                   String tableName, ConnectorMetadataRequestContext requestContext) {
                listPartitionCalls.incrementAndGet();
                return invocation.proceed(catalogName, dbName, tableName, requestContext);
            }
        };
        String plan = getFragmentPlan("select t0.v1, h.c1 from t0 left join " + HIVE_TABLE
                + " h on h.c1 = t0.v1 and h.par_col = 0");
        assertContains(plan, "HdfsScanNode");
        assertContains(plan, "partitions=1/3");
        assertContains(plan, MV);
        Assertions.assertEquals(1, listPartitionCalls.get());
    }
}
