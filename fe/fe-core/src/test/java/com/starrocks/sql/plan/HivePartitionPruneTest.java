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

import com.starrocks.catalog.Column;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.common.DdlException;
import com.starrocks.connector.ConnectorMetadata;
import com.starrocks.connector.MockedMetadataMgr;
import com.starrocks.connector.PartitionUtil;
import com.starrocks.connector.hive.MockedHiveMetadata;
import com.starrocks.datacache.DataCachePopulateMode;
import com.starrocks.planner.HdfsScanNode;
import com.starrocks.planner.ScanNode;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.StmtExecutor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.MetadataMgr;
import com.starrocks.sql.ast.QueryRelation;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.InPredicate;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.ScanOperatorPredicates;
import com.starrocks.sql.optimizer.operator.physical.PhysicalHiveScanOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.Statistics;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

public class HivePartitionPruneTest extends PlanTestBase {
    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        com.starrocks.common.FeConstants.runningUnitTest = true;
        ConnectorPlanTestBase.mockHiveCatalog(connectContext);
    }

    @BeforeEach
    public void setUp() {
        super.setUp();
        try {
            connectContext.changeCatalogDb("hive0.partitioned_db");
        } catch (DdlException e) {
            throw new RuntimeException(e);
        }
    }

    // The metastore statistics as HiveMetadata computes them: counted on the partition keys passed in (rowsPerKey each).
    private static void mockStatisticsPerPartitionKey(double rowsPerKey) {
        new MockUp<MetadataMgr>() {
            @Mock
            public Statistics getTableStatistics(OptimizerContext session, String catalogName,
                                                 com.starrocks.catalog.Table table,
                                                 Map<ColumnRefOperator, Column> columns,
                                                 List<PartitionKey> partitionKeys, ScalarOperator predicate) {
                Statistics.Builder builder = Statistics.builder()
                        .setOutputRowCount(rowsPerKey * partitionKeys.size())
                        .setStatsSource(Statistics.StatsSource.TABLE_METADATA);
                // the partition column's range is the table's, its NDV the keys'; every column is known, so a row count
                // estimate caps the NDV
                columns.keySet().forEach(column -> builder.addColumnStatistic(column,
                        column.getName().equals("o_orderdate")
                                ? new ColumnStatistic(DATE_MIN, DATE_MAX, 0, 4, partitionKeys.size())
                                : new ColumnStatistic(1, 1000000, 0, 8, 1000)));
                return builder.build();
            }
        };
    }

    private static final double DATE_MIN = Utils.getLongFromDateTime(LocalDateTime.of(1992, 1, 1, 0, 0));
    private static final double DATE_MAX = Utils.getLongFromDateTime(LocalDateTime.of(1998, 8, 2, 0, 0));

    private ColumnStatistic orderDateStatistic(String sql) throws Exception {
        OptExpression scan = hiveScanExpression(getExecPlan(sql).getPhysicalPlan());
        Assertions.assertNotNull(scan, sql);
        ColumnRefOperator orderDate = ((PhysicalHiveScanOperator) scan.getOp()).getColRefToColumnMetaMap().keySet()
                .stream().filter(ref -> ref.getName().equals("o_orderdate")).findFirst().orElseThrow();
        return scan.getStatistics().getColumnStatistic(orderDate);
    }

    private static OptExpression hiveScanExpression(OptExpression expression) {
        if (expression.getOp() instanceof PhysicalHiveScanOperator) {
            return expression;
        }
        for (OptExpression input : expression.getInputs()) {
            OptExpression scan = hiveScanExpression(input);
            if (scan != null) {
                return scan;
            }
        }
        return null;
    }

    private static PhysicalHiveScanOperator hiveScan(OptExpression expression, double[] rowCount) {
        if (expression.getOp() instanceof PhysicalHiveScanOperator scan) {
            rowCount[0] = expression.getStatistics().getOutputRowCount();
            return scan;
        }
        for (OptExpression input : expression.getInputs()) {
            PhysicalHiveScanOperator scan = hiveScan(input, rowCount);
            if (scan != null) {
                return scan;
            }
        }
        return null;
    }

    private double scanRowCount(String sql, int selectedPartitions) throws Exception {
        double[] rowCount = new double[1];
        PhysicalHiveScanOperator scan = hiveScan(getExecPlan(sql).getPhysicalPlan(), rowCount);
        Assertions.assertNotNull(scan, sql);
        Assertions.assertEquals(selectedPartitions, scan.getScanOperatorPredicates().getSelectedPartitionIds().size(),
                sql);
        return rowCount[0];
    }

    @Test
    public void testPreimageKeepsPartitionColumnStatistics() throws Exception {
        // one row per partition: an OR of two months estimated over the table's whole range of dates would keep about
        // 62 * 62 / 2400 rows and cap the NDV with that
        mockStatisticsPerPartitionKey(1);
        ColumnStatistic months = orderDateStatistic("select * from orders "
                + "where date_trunc('month', o_orderdate) in ('1992-01-01', '1993-03-01')");
        Assertions.assertEquals(62, months.getDistinctValuesCount(), 1e-6);
        // a single range narrows the column's min/max and keeps the NDV of the kept keys
        ColumnStatistic january = orderDateStatistic("select * from orders "
                + "where date_trunc('month', o_orderdate) = '1992-01-01'");
        Assertions.assertEquals(31, january.getDistinctValuesCount(), 1e-6);
        Assertions.assertTrue(january.getMaxValue() <= Utils.getLongFromDateTime(LocalDateTime.of(1992, 2, 1, 0, 0)),
                january.toString());
    }

    @Test
    public void testFunctionPredicatePrunedByPreimageIsNotEstimatedAgain() throws Exception {
        mockStatisticsPerPartitionKey(1000);
        // the OR of the two month ranges keeps their 62 days: the row count of those partitions is the scan's
        Assertions.assertEquals(62000, scanRowCount("select * from orders "
                + "where date_trunc('month', o_orderdate) in ('1992-01-01', '1993-03-01')", 62), 1e-6);
        // a single range, as an equality
        Assertions.assertEquals(31000, scanRowCount("select * from orders "
                + "where date_trunc('month', o_orderdate) = '1992-01-01'", 31), 1e-6);
        // a function the pruner also folds exactly on the partition values: applied once, not twice
        double year = scanRowCount("select * from orders where year(o_orderdate) = 1992", 366);
        Assertions.assertEquals(366000, year, 1e-6);
        // the rest of the predicate is still estimated
        Assertions.assertTrue(scanRowCount("select * from orders where date_trunc('month', o_orderdate) "
                + "in ('1992-01-01', '1993-03-01') and o_custkey = 1", 62) < 62000);

        // with function pruning off the preimage prunes nothing, and the function keeps its selectivity
        connectContext.getSessionVariable().setEnableHiveFunctionPredicatePruning(false);
        try {
            String sql = "select * from orders where date_trunc('month', o_orderdate) = '1992-01-01'";
            double[] rowCount = new double[1];
            PhysicalHiveScanOperator scan = hiveScan(getExecPlan(sql).getPhysicalPlan(), rowCount);
            Assertions.assertNotNull(scan);
            Assertions.assertTrue(rowCount[0] < 1000.0 * scan.getScanOperatorPredicates().getSelectedPartitionIds().size(),
                    String.valueOf(rowCount[0]));
        } finally {
            connectContext.getSessionVariable().setEnableHiveFunctionPredicatePruning(true);
        }
    }

    @Test
    public void testHivePartitionPrune() throws Exception {
        String sql = "select * from t1 where par_col = 0;";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "0:HdfsScanNode\n" +
                "     TABLE: t1\n" +
                "     PARTITION PREDICATES: 4: par_col = 0\n" +
                "     partitions=1/3");

        sql = "select * from t1 where par_col = 1 and c1 = 2";
        plan = getFragmentPlan(sql);
        assertContains(plan, "0:HdfsScanNode\n" +
                "     TABLE: t1\n" +
                "     PARTITION PREDICATES: 4: par_col = 1\n" +
                "     NON-PARTITION PREDICATES: 1: c1 = 2\n" +
                "     MIN/MAX PREDICATES: 1: c1 <= 2, 1: c1 >= 2\n" +
                "     partitions=1/3");

        sql = "select * from t1 where par_col = abs(-1) and c1 = 2";
        plan = getFragmentPlan(sql);
        assertContains(plan, "0:HdfsScanNode\n" +
                "     TABLE: t1\n" +
                "     PARTITION PREDICATES: 4: par_col = CAST(abs(-1) AS INT)\n" +
                "     NON-PARTITION PREDICATES: 1: c1 = 2\n" +
                "     NO EVAL-PARTITION PREDICATES: 4: par_col = CAST(abs(-1) AS INT)\n" +
                "     MIN/MAX PREDICATES: 1: c1 <= 2, 1: c1 >= 2\n" +
                "     partitions=3/3");

        sql = "select * from t1 where par_col = 1+1 and c1 = 2";
        plan = getFragmentPlan(sql);
        assertContains(plan, "0:HdfsScanNode\n" +
                "     TABLE: t1\n" +
                "     PARTITION PREDICATES: 4: par_col = 2\n" +
                "     NON-PARTITION PREDICATES: 1: c1 = 2\n" +
                "     MIN/MAX PREDICATES: 1: c1 <= 2, 1: c1 >= 2\n" +
                "     partitions=1/3");
    }

    @Test
    public void testHivePartitionFilterPushdownSafeSubsetAndFallback() throws Exception {
        AtomicReference<String> pushedFilter = new AtomicReference<>();
        boolean[] throwOnFilter = new boolean[] {false};
        boolean[] sawNullStatsPartitionKeys = new boolean[] {false};
        MockedMetadataMgr metadataMgr = (MockedMetadataMgr) GlobalStateMgr.getCurrentState().getMetadataMgr();
        ConnectorMetadata originalMetadata =
                metadataMgr.getOptionalMetadata(MockedHiveMetadata.MOCKED_HIVE_CATALOG_NAME).orElseThrow();
        new MockUp<MetadataMgr>() {
            @Mock
            public Statistics getTableStatistics(Invocation invocation, OptimizerContext session, String catalogName,
                                                 com.starrocks.catalog.Table table,
                                                 Map<ColumnRefOperator, Column> columns,
                                                 List<PartitionKey> partitionKeys, ScalarOperator predicate) {
                if (partitionKeys == null) {
                    sawNullStatsPartitionKeys[0] = true;
                }
                return invocation.proceed();
            }
        };
        metadataMgr.registerMockedMetadata(MockedHiveMetadata.MOCKED_HIVE_CATALOG_NAME, new MockedHiveMetadata() {
            @Override
            public Optional<List<String>> listPartitionNamesByFilter(
                    String dbName, String tableName, String filter) {
                pushedFilter.set(filter);
                if (throwOnFilter[0]) {
                    throw new RuntimeException("HMS filter RPC not supported");
                }
                if ("lineitem_mul_par3".equals(tableName)) {
                    if (filter.contains("1999-01-01")) {
                        return Optional.of(List.of());
                    }
                    if (filter.contains("__HIVE_DEFAULT_PARTITION__")) {
                        return Optional.of(List.of("l_shipdate=__HIVE_DEFAULT_PARTITION__/l_orderkey=1"));
                    }
                    return Optional.of(List.of(
                            "l_shipdate=1998-01-01/l_orderkey=1",
                            "l_shipdate=1998-01-01/l_orderkey=2",
                            "l_shipdate=1998-01-01/l_orderkey=3",
                            "l_shipdate=1998-01-02/l_orderkey=2",
                            "l_shipdate=1998-01-02/l_orderkey=10"));
                }
                return Optional.empty();
            }
        });

        try {
            // 1. Single STRING equality uses existing listPartitionNamesByValue fast path, not get_partitions_by_filter
            pushedFilter.set(null);
            String eqPlan = getFragmentPlan("select * from lineitem_mul_par3 where l_shipdate = '1998-01-01'");
            Assertions.assertNull(pushedFilter.get());
            assertContains(eqPlan, "partitions=3/3");

            // 2. STRING IN pushes down to get_partitions_by_filter and keeps exact statistics contract
            pushedFilter.set(null);
            sawNullStatsPartitionKeys[0] = false;
            String strInPlan = getFragmentPlan(
                    "select * from lineitem_mul_par3 where l_shipdate in ('1998-01-01', '1998-01-02')");
            Assertions.assertEquals("(l_shipdate = \"1998-01-01\" or l_shipdate = \"1998-01-02\")",
                    pushedFilter.get());
            assertContains(strInPlan, "partitions=5/5");
            Assertions.assertFalse(sawNullStatsPartitionKeys[0]);

            // 3. Partial AND: pushes STRING IN to HMS, while INT equality is pruned locally by FE ListPartitionPruner
            pushedFilter.set(null);
            String partialAndPlan = getFragmentPlan(
                    "select * from lineitem_mul_par3 " +
                            "where l_shipdate in ('1998-01-01', '1998-01-02') and l_orderkey = 2");
            Assertions.assertEquals("(l_shipdate = \"1998-01-01\" or l_shipdate = \"1998-01-02\")",
                    pushedFilter.get());
            assertContains(partialAndPlan, "partitions=2/5");

            // 4. OR with an unsupported (INT) branch or mixed non-partition AND inside OR is not pushed down
            // (including optimizer-derived range predicates), preserving ScanAppliedConjuncts#prunedPartitions
            pushedFilter.set(null);
            String mixedOrPlan = getFragmentPlan(
                    "select * from lineitem_mul_par3 where l_shipdate = '1998-01-03' or l_orderkey = 5");
            Assertions.assertNull(pushedFilter.get());
            assertContains(mixedOrPlan, "partitions=2/8");

            pushedFilter.set(null);
            String partialAndInOrPlan = getFragmentPlan(
                    "select * from lineitem_mul_par3 " +
                            "where (l_shipdate = '1998-01-01' and l_partkey > 1) or l_shipdate = '1998-01-02'");
            Assertions.assertNull(pushedFilter.get());
            assertContains(partialAndInOrPlan, "partitions=5/8");

            // 5. STRING range, STRING !=, INT predicates, and DATE predicates are not pushed down
            pushedFilter.set(null);
            String strRangePlan = getFragmentPlan(
                    "select * from lineitem_mul_par3 where l_shipdate >= '1998-01-01' and l_shipdate <= '1998-01-02'");
            Assertions.assertNull(pushedFilter.get());
            assertContains(strRangePlan, "partitions=5/8");

            pushedFilter.set(null);
            String strNePlan = getFragmentPlan("select * from lineitem_mul_par3 where l_shipdate != '1998-01-01'");
            Assertions.assertNull(pushedFilter.get());
            assertContains(strNePlan, "partitions=5/8");

            pushedFilter.set(null);
            String intInPlan = getFragmentPlan("select * from t1 where par_col in (1, 2)");
            Assertions.assertNull(pushedFilter.get());
            assertContains(intInPlan, "partitions=2/3");

            pushedFilter.set(null);
            String dateBetweenPlan = getFragmentPlan(
                    "select * from part_tbl1 where par_date between '2020-01-01' and '2020-01-03'");
            Assertions.assertNull(pushedFilter.get());
            assertContains(dateBetweenPlan, "partitions=3/4");

            // 6. A pushed conjunct on NULL partition values is evaluated exactly: NULL IN (...) is NULL, so the
            // partition is pruned and the conjunct is fully applied
            pushedFilter.set(null);
            sawNullStatsPartitionKeys[0] = false;
            ExecPlan nullPartPlan = getExecPlan(
                    "select * from lineitem_mul_par3 " +
                            "where l_shipdate in ('__HIVE_DEFAULT_PARTITION__', '1998-01-01')");
            Assertions.assertEquals(
                    "(l_shipdate = \"__HIVE_DEFAULT_PARTITION__\" or l_shipdate = \"1998-01-01\")",
                    pushedFilter.get());
            PhysicalHiveScanOperator nullPartScan = hiveScan(nullPartPlan.getPhysicalPlan(), new double[1]);
            Assertions.assertNotNull(nullPartScan);
            Assertions.assertTrue(nullPartScan.getScanOperatorPredicates().isPartitionsKeptByExactConjuncts());
            Assertions.assertTrue(
                    nullPartScan.getScanOperatorPredicates().getInexactPruningPartitionConjuncts().isEmpty());
            Assertions.assertTrue(nullPartScan.getScanOperatorPredicates().getSelectedPartitionIds().isEmpty());
            Assertions.assertFalse(sawNullStatsPartitionKeys[0]);

            // 7. DataCache auto populate stays enabled for selective pushed-down scans matching >= 2 partitions
            SessionVariable sv = connectContext.getSessionVariable();
            boolean prevScanCache = sv.isEnableScanDataCache();
            boolean prevPopulateCache = sv.isEnablePopulateDataCache();
            DataCachePopulateMode prevPopulateMode = sv.getDataCachePopulateMode();
            boolean prevStatsJob = connectContext.isStatisticsJob();
            StmtExecutor prevExecutor = connectContext.getExecutor();
            try {
                connectContext.setStatisticsContext(false);
                sv.setEnableScanDataCache(true);
                sv.setEnablePopulateDataCache(true);
                sv.setDataCachePopulateMode(DataCachePopulateMode.AUTO.modeName());
                connectContext.setExecutor(new StmtExecutor(connectContext, new QueryStatement(new QueryRelation() {
                    @Override
                    public List<Expr> getOutputExpression() {
                        return List.of();
                    }
                })));
                pushedFilter.set(null);
                ExecPlan selectiveCachePlan = getExecPlan(
                        "select l_partkey from lineitem_mul_par3 where l_shipdate in ('1998-01-01', '1998-01-02')");
                PhysicalHiveScanOperator selectiveScan = hiveScan(selectiveCachePlan.getPhysicalPlan(), new double[1]);
                Assertions.assertNotNull(selectiveScan);
                ScanOperatorPredicates preds = selectiveScan.getScanOperatorPredicates();
                Assertions.assertTrue(preds.isPartitionNamesPreFiltered());
                ScanOperatorPredicates clonedPreds = preds.clone();
                Assertions.assertEquals(preds, clonedPreds);
                Assertions.assertEquals(preds.hashCode(), clonedPreds.hashCode());
                clonedPreds.clear();
                Assertions.assertFalse(clonedPreds.isPartitionNamesPreFiltered());
                Assertions.assertNotEquals(preds, clonedPreds);
                assertVerbosePlanContains(
                        "select l_partkey from lineitem_mul_par3 where l_shipdate in ('1998-01-01', '1998-01-02')",
                        "dataCacheOptions={populate: true}");
                assertVerbosePlanContains(
                        "select l_partkey from lineitem_mul_par3",
                        "dataCacheOptions={populate: false}");
            } finally {
                connectContext.setStatisticsContext(prevStatsJob);
                sv.setEnableScanDataCache(prevScanCache);
                sv.setEnablePopulateDataCache(prevPopulateCache);
                sv.setDataCachePopulateMode(prevPopulateMode.modeName());
                connectContext.setExecutor(prevExecutor);
            }

            // 8. PartitionUtil#getFilteredPartitionKeys returns an empty list (instead of failing on
            // noEvalPartitionConjuncts) when HMS filter pushdown matches 0 partitions
            pushedFilter.set(null);
            com.starrocks.catalog.Table hiveTable = metadataMgr.getTable(
                    connectContext, MockedHiveMetadata.MOCKED_HIVE_CATALOG_NAME, "partitioned_db", "lineitem_mul_par3");
            Expr emptyInFilter = new InPredicate(
                    new SlotRef((com.starrocks.catalog.TableName) null, "l_shipdate"),
                    List.of(new StringLiteral("1999-01-01"), new StringLiteral("1999-01-02")),
                    false);
            List<PartitionKey> emptyFilteredKeys =
                    PartitionUtil.getFilteredPartitionKeys(connectContext, hiveTable, emptyInFilter);
            Assertions.assertTrue(emptyFilteredKeys.isEmpty());
            Assertions.assertEquals("(l_shipdate = \"1999-01-01\" or l_shipdate = \"1999-01-02\")",
                    pushedFilter.get());

            // 9. Exception during connector listPartitionNamesByFilter is caught by MetadataMgr and falls back cleanly
            pushedFilter.set(null);
            throwOnFilter[0] = true;
            String fallbackPlan = getFragmentPlan(
                    "select * from lineitem_mul_par3 where l_shipdate in ('1998-01-01', '1998-01-02')");
            Assertions.assertNotNull(pushedFilter.get());
            assertContains(fallbackPlan, "partitions=5/8");
        } finally {
            metadataMgr.registerMockedMetadata(MockedHiveMetadata.MOCKED_HIVE_CATALOG_NAME, originalMetadata);
        }
    }

    @Test
    public void testCompoundPartitionPrune() throws Exception {
        String sql = "select * from t1 where par_col = 0 and par_col = 5";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "0:EMPTYSET");

        sql = "select * from t1 where par_col = 0 and abs(par_col) = 3 or par_col = 5";
        plan = getFragmentPlan(sql);
        assertContains(plan, "PARTITION PREDICATES: ((4: par_col = 0) AND (abs(4: par_col) = 3)) " +
                "OR (4: par_col = 5), 4: par_col IN (0, 5)\n" +
                "     NO EVAL-PARTITION PREDICATES: ((4: par_col = 0) AND (abs(4: par_col) = 3)) " +
                "OR (4: par_col = 5)\n" +
                "     partitions=1/3");

        sql = "select * from t1 where abs(par_col) = 3 and par_col = 0 or par_col = 2";
        plan = getFragmentPlan(sql);
        assertContains(plan, "PARTITION PREDICATES: ((abs(4: par_col) = 3) AND (4: par_col = 0)) " +
                "OR (4: par_col = 2), 4: par_col IN (0, 2)\n" +
                "     NO EVAL-PARTITION PREDICATES: ((abs(4: par_col) = 3) AND (4: par_col = 0)) " +
                "OR (4: par_col = 2)\n" +
                "     partitions=2/3");

        sql = "select * from t1 where abs(par_col) = 3 and par_col = 10 or par_col = 2";
        plan = getFragmentPlan(sql);
        assertContains(plan, "PARTITION PREDICATES: ((abs(4: par_col) = 3) AND (4: par_col = 10)) " +
                "OR (4: par_col = 2), 4: par_col IN (10, 2)\n" +
                "     NO EVAL-PARTITION PREDICATES: ((abs(4: par_col) = 3) AND (4: par_col = 10)) " +
                "OR (4: par_col = 2)\n" +
                "     partitions=1/3");

        sql = "select * from t1 where abs(par_col) = 1 and abs(par_col) = 3 or par_col = 10";
        plan = getFragmentPlan(sql);
        assertContains(plan, "PARTITION PREDICATES: ((abs(4: par_col) = 1) AND " +
                "(abs(4: par_col) = 3)) OR (4: par_col = 10)\n" +
                "     NO EVAL-PARTITION PREDICATES: ((abs(4: par_col) = 1) AND (abs(4: par_col) = 3)) " +
                "OR (4: par_col = 10)\n" +
                "     partitions=3/3");

        sql = "select * from t1 where par_col = 1 or par_col = 2";
        plan = getFragmentPlan(sql);
        assertContains(plan, "PARTITION PREDICATES: 4: par_col IN (1, 2)\n" +
                "     partitions=2/3");

        sql = "select * from t1 where par_col = 1 or abs(par_col) = 2";
        plan = getFragmentPlan(sql);
        assertContains(plan, "PARTITION PREDICATES: (4: par_col = 1) OR (abs(4: par_col) = 2)\n" +
                "     NO EVAL-PARTITION PREDICATES: (4: par_col = 1) OR (abs(4: par_col) = 2)\n" +
                "     partitions=3/3");

        sql = "select * from t1 where par_col = 10 or abs(par_col) = 2";
        plan = getFragmentPlan(sql);
        assertContains(plan, "PARTITION PREDICATES: (4: par_col = 10) OR (abs(4: par_col) = 2)\n" +
                "     NO EVAL-PARTITION PREDICATES: (4: par_col = 10) OR (abs(4: par_col) = 2)\n" +
                "     partitions=3/3");

        sql = "select * from t1 where abs(par_col) = 1 or abs(par_col) = 2;";
        plan = getFragmentPlan(sql);
        assertContains(plan, "PARTITION PREDICATES: (abs(4: par_col) = 1) OR (abs(4: par_col) = 2)\n" +
                "     NO EVAL-PARTITION PREDICATES: (abs(4: par_col) = 1) OR (abs(4: par_col) = 2)\n" +
                "     partitions=3/3");

        sql = "select * from t1 where par_col = 0 or (par_col = 1 and abs(par_col) = 2);";
        plan = getFragmentPlan(sql);
        assertContains(plan, "PARTITION PREDICATES: (4: par_col = 0) OR ((4: par_col = 1) " +
                "AND (abs(4: par_col) = 2)), 4: par_col IN (0, 1)\n" +
                "     NO EVAL-PARTITION PREDICATES: (4: par_col = 0) OR ((4: par_col = 1) " +
                "AND (abs(4: par_col) = 2))\n" +
                "     partitions=2/3");
    }

    @Test
    public void testHivePartitionPredicatesPrune() throws Exception {
        String sql = "select a.l_orderkey,\n" +
                "    b.l_partkey\n" +
                "from (\n" +
                "        select l_orderkey,\n" +
                "            l_partkey\n" +
                "        from lineitem_mul_par2\n" +
                "        where l_shipdate = '1998-01-01'\n" +
                "            and l_returnflag = 'R'\n" +
                "        limit 10\n" +
                "    ) a\n" +
                "    join (\n" +
                "        select l_orderkey,\n" +
                "            l_partkey\n" +
                "        from lineitem_mul_par2\n" +
                "        where l_shipdate = '1998-01-01'\n" +
                "            and l_returnflag = 'A'\n" +
                "        limit 10\n" +
                "    ) b on a.l_orderkey = b.l_orderkey";
        ExecPlan plan = getExecPlan(sql);
        List<ScanNode> scanNodes = plan.getScanNodes();
        Assertions.assertEquals(scanNodes.size(), 2);
        HdfsScanNode node0 = (HdfsScanNode) scanNodes.get(0);
        HdfsScanNode node1 = (HdfsScanNode) scanNodes.get(1);
        Assertions.assertEquals(node0.getScanNodePredicates().getSelectedPartitionIds().size(), 1);
        Assertions.assertEquals(node1.getScanNodePredicates().getSelectedPartitionIds().size(), 1);
        Assertions.assertFalse(node0.getScanNodePredicates().getSelectedPartitionIds().equals(
                node1.getScanNodePredicates().getSelectedPartitionIds()));
    }

    @Test
    public void testLikeInPartitionColumn() throws Exception {
        String sql = "select * from hive0.datacache_db.single_partition_table where l_shipdate LIKE '1998-01-03'";
        assertPlanContains(sql, "partitions=1/1");
    }

    @Test
    public void testWithDuplicatePartition() throws Exception {
        assertPlanContains("select * from hive0.partitioned_db.duplicate_partition", "partitions=2/2");
        assertPlanContains("select * from hive0.partitioned_db.duplicate_partition where day='2012-01-01'",
                "partitions=2/2");
        assertPlanContains("select * from hive0.partitioned_db.duplicate_partition where day='2012-01-01' and hour=6",
                "partitions=2/2");
        assertPlanContains("select * from hive0.partitioned_db.duplicate_partition where day='2012-01-01' and hour>0",
                "partitions=2/2");
        assertPlanContains("select * from hive0.partitioned_db.duplicate_partition where day='2012-01-01' and hour=0",
                "partitions=0/2");
        assertPlanContains("select * from hive0.partitioned_db.duplicate_partition where day='2012-01-01' and hour > 10",
                "partitions=0/2");
        assertPlanContains("select * from hive0.partitioned_db.duplicate_partition where day='2012-01-01' and hour < 10",
                "partitions=2/2");
    }

    @Test
    public void testFunctionPredicatePrunesPartitions() throws Exception {
        // o_orderdate is a DATE partition column with one partition per day from 1991-01-01 to 1993-12-30 (1095 days)
        String sql = "select * from orders where year(o_orderdate) = 1992";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "9: o_orderdate >= '1992-01-01'", "9: o_orderdate < '1993-01-01'", "partitions=366/1095");

        sql = "select * from orders where date_trunc('month', o_orderdate) = '1992-02-01'";
        assertContains(getFragmentPlan(sql), "partitions=29/1095");

        connectContext.getSessionVariable().setEnableHiveFunctionPredicatePruning(false);
        try {
            plan = getFragmentPlan("select * from orders where year(o_orderdate) = 1992");
            assertNotContains(plan, "o_orderdate >= '1992-01-01'");
        } finally {
            connectContext.getSessionVariable().setEnableHiveFunctionPredicatePruning(true);
        }
    }

    @Test
    public void testFunctionPredicateOnDataColumn() throws Exception {
        // l_shipdate is not a partition column: the derived range goes to the BE and its min/max row group check
        String plan = getFragmentPlan("select * from hive0.tpch.lineitem where year(l_shipdate) = 1995");
        assertContains(plan, "NON-PARTITION PREDICATES: year(11: l_shipdate) = 1995, "
                + "11: l_shipdate >= '1995-01-01', 11: l_shipdate < '1996-01-01'");
        assertContains(plan, "MIN/MAX PREDICATES: 11: l_shipdate >= '1995-01-01', 11: l_shipdate < '1996-01-01'");
    }

    @Test
    public void testFunctionPredicateInList() throws Exception {
        // on a partition column the OR of the IN ranges prunes partitions (1992-01 and 1993-03: 31 + 31 days)
        String plan = getFragmentPlan("select * from orders "
                + "where date_trunc('month', o_orderdate) in ('1992-01-01', '1993-03-01')");
        assertContains(plan, "partitions=62/1095");
        // on a data column it would only be evaluated on every row next to the IN itself
        plan = getFragmentPlan("select * from hive0.tpch.lineitem where year(l_shipdate) in (1995, 1997)");
        assertNotContains(plan, "l_shipdate >= '1995-01-01'");
    }

    @Test
    public void testPartitionExpressionPrunesPartitions() throws Exception {
        // par_col is an INT partition column with values 0, 1, 2
        String plan = getFragmentPlan("select * from t1 where par_col % 2 = 0");
        assertContains(plan, "NO EVAL-PARTITION PREDICATES: 4: par_col % 2 = 0", "partitions=2/3");
        assertContains(getFragmentPlan("select * from t1 where par_col + 1 = 2"), "partitions=1/3");
        assertContains(getFragmentPlan("select * from t1 where par_col * 2 in (2, 4)"), "partitions=2/3");
        // abs has no FE folding: indeterminate, so every partition is kept
        assertContains(getFragmentPlan("select * from t1 where abs(par_col) = 1"), "partitions=3/3");

        // multi-column expressions over a DATE and a STRING partition column (6 of 9 partitions on 1998-01-01..04)
        plan = getFragmentPlan("select * from lineitem_mul_par2 "
                + "where concat(l_returnflag, '-', cast(l_shipdate as varchar)) = 'A-1998-01-02'");
        assertContains(plan, "partitions=1/");
        plan = getFragmentPlan("select * from lineitem_mul_par2 "
                + "where cast(concat(year(l_shipdate), month(l_shipdate), day(l_shipdate)) as int) = 199811");
        assertContains(plan, "partitions=3/");
        plan = getFragmentPlan("select * from lineitem_mul_par2 "
                + "where concat(l_returnflag, day(l_shipdate)) in ('A1', 'R2', 'X9')");
        assertContains(plan, "partitions=2/");

        connectContext.getSessionVariable().setEnableHiveFunctionPredicatePruning(false);
        try {
            assertContains(getFragmentPlan("select * from t1 where par_col % 2 = 0"), "partitions=3/3");
        } finally {
            connectContext.getSessionVariable().setEnableHiveFunctionPredicatePruning(true);
        }
    }
}
