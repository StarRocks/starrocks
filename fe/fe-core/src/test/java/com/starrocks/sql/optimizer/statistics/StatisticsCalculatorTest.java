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

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.analysis.BinaryType;
import com.starrocks.analysis.JoinOperator;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.Type;
import com.starrocks.common.FeConstants;
import com.starrocks.connector.TableVersionRange;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.MetadataMgr;
import com.starrocks.sql.common.StarRocksPlannerException;
import com.starrocks.sql.optimizer.ExpressionContext;
import com.starrocks.sql.optimizer.Group;
import com.starrocks.sql.optimizer.GroupExpression;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.OptimizerFactory;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.base.ColumnRefSet;
import com.starrocks.sql.optimizer.base.LogicalProperty;
import com.starrocks.sql.optimizer.operator.AggType;
import com.starrocks.sql.optimizer.operator.logical.LogicalAggregationOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalIcebergScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalJoinOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalOlapScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalUnionOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalWindowOperator;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.plan.ConnectorPlanTestBase;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.File;
import java.io.IOException;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public class StatisticsCalculatorTest {
    private static ConnectContext connectContext;
    private static OptimizerContext optimizerContext;
    private static ColumnRefFactory columnRefFactory;
    private static StarRocksAssert starRocksAssert;
    @TempDir
    public static File temp;

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        // create connect context
        connectContext = UtFrameUtils.createDefaultCtx();
        columnRefFactory = new ColumnRefFactory();
        optimizerContext = OptimizerFactory.mockContext(connectContext, columnRefFactory);

        starRocksAssert = new StarRocksAssert(connectContext);
        ConnectorPlanTestBase.mockAllCatalogs(connectContext, newFolder(temp, "junit").toURI().toString());

        String dbName = "statistics_test";
        starRocksAssert.withDatabase(dbName).useDatabase(dbName);
        FeConstants.runningUnitTest = false;
    }

    @BeforeEach
    public void before() throws Exception {
        starRocksAssert.withTable("CREATE TABLE `test_all_type` (\n" +
                    "  `t1a` varchar(20) NULL COMMENT \"\",\n" +
                    "  `t1b` smallint(6) NULL COMMENT \"\",\n" +
                    "  `t1c` int(11) NULL COMMENT \"\",\n" +
                    "  `t1d` bigint(20) NULL COMMENT \"\",\n" +
                    "  `t1e` float NULL COMMENT \"\",\n" +
                    "  `t1f` double NULL COMMENT \"\",\n" +
                    "  `t1g` bigint(20) NULL COMMENT \"\",\n" +
                    "  `id_datetime` datetime NULL COMMENT \"\",\n" +
                    "  `id_date` date NULL COMMENT \"\", \n" +
                    "  `id_decimal` decimal(10,2) NULL COMMENT \"\"\n" +
                    ") ENGINE=OLAP\n" +
                    "DUPLICATE KEY(`t1a`)\n" +
                    "PARTITION BY RANGE (id_date)\n" +
                    "(\n" +
                    "PARTITION p1 VALUES LESS THAN (\"2014-01-01\"),\n" +
                    "PARTITION p2 VALUES LESS THAN (\"2014-06-01\"), \n" +
                    "PARTITION p3 VALUES LESS THAN (\"2014-12-01\")  \n" +
                    ")\n" +
                    "DISTRIBUTED BY HASH(`t1a`) BUCKETS 3\n" +
                    "PROPERTIES (\n" +
                    "\"replication_num\" = \"1\",\n" +
                    "\"in_memory\" = \"false\"\n" +
                    ");");

        starRocksAssert.withTable("CREATE TABLE `test_all_type_day_partition` (\n" +
                    "  `t1a` varchar(20) NULL COMMENT \"\",\n" +
                    "  `t1b` smallint(6) NULL COMMENT \"\",\n" +
                    "  `t1c` int(11) NULL COMMENT \"\",\n" +
                    "  `t1d` bigint(20) NULL COMMENT \"\",\n" +
                    "  `t1e` float NULL COMMENT \"\",\n" +
                    "  `t1f` double NULL COMMENT \"\",\n" +
                    "  `t1g` bigint(20) NULL COMMENT \"\",\n" +
                    "  `id_datetime` datetime NULL COMMENT \"\",\n" +
                    "  `id_date` date NULL COMMENT \"\", \n" +
                    "  `id_decimal` decimal(10,2) NULL COMMENT \"\"\n" +
                    ") ENGINE=OLAP\n" +
                    "DUPLICATE KEY(`t1a`)\n" +
                    "PARTITION BY RANGE (id_date)\n" +
                    "(\n" +
                    "partition p1 values [('2020-04-23'), ('2020-04-24')),\n" +
                    "partition p2 values [('2020-04-24'), ('2020-04-25')),\n" +
                    "partition p3 values [('2020-04-25'), ('2020-04-26')) \n" +
                    ")\n" +
                    "DISTRIBUTED BY HASH(`t1a`) BUCKETS 3\n" +
                    "PROPERTIES (\n" +
                    "\"replication_num\" = \"1\",\n" +
                    "\"in_memory\" = \"false\"\n" +
                    ");");
    }

    @AfterEach
    public void after() throws Exception {
        starRocksAssert.dropTable("test_all_type");
        starRocksAssert.dropTable("test_all_type_day_partition");
    }

    @Test
    public void testLogicalAggregationRowCount() throws Exception {
        ColumnRefOperator v1 = columnRefFactory.create("v1", Type.INT, true);
        ColumnRefOperator v2 = columnRefFactory.create("v2", Type.INT, true);

        List<ColumnRefOperator> groupByColumns = Lists.newArrayList(v1);
        Map<ColumnRefOperator, CallOperator> aggCall = new HashMap<>();

        Statistics.Builder builder = Statistics.builder();
        builder.setOutputRowCount(10000);
        builder.addColumnStatistics(ImmutableMap.of(v1, new ColumnStatistic(0, 100, 0, 10, 50)));
        builder.addColumnStatistics(ImmutableMap.of(v2, new ColumnStatistic(0, 100, 0, 10, 50)));

        Group childGroup = new Group(0);
        childGroup.setStatistics(builder.build());

        LogicalAggregationOperator aggNode = new LogicalAggregationOperator(AggType.GLOBAL, groupByColumns, aggCall);
        GroupExpression groupExpression = new GroupExpression(aggNode, Lists.newArrayList(childGroup));
        groupExpression.setGroup(new Group(1));
        ExpressionContext expressionContext = new ExpressionContext(groupExpression);
        StatisticsCalculator statisticsCalculator = new StatisticsCalculator(expressionContext,
                    columnRefFactory, optimizerContext);
        statisticsCalculator.estimatorStats();
        Assertions.assertEquals(50, expressionContext.getStatistics().getOutputRowCount(), 0.001);

        groupByColumns = Lists.newArrayList(v1, v2);
        aggNode = new LogicalAggregationOperator(AggType.GLOBAL, groupByColumns, aggCall);
        groupExpression = new GroupExpression(aggNode, Lists.newArrayList(childGroup));
        groupExpression.setGroup(new Group(1));
        expressionContext = new ExpressionContext(groupExpression);
        statisticsCalculator = new StatisticsCalculator(expressionContext,
                    columnRefFactory, optimizerContext);
        statisticsCalculator.estimatorStats();
        Assertions.assertEquals(
                    50 * 50 * Math.pow(StatisticsEstimateCoefficient.UNKNOWN_GROUP_BY_CORRELATION_COEFFICIENT, 2),
                    expressionContext.getStatistics().getOutputRowCount(), 0.001);
    }

    @Test
    public void testLogicalUnion() throws Exception {
        // child 1 output column
        ColumnRefOperator v1 = columnRefFactory.create("v1", Type.INT, true);
        ColumnRefOperator v2 = columnRefFactory.create("v2", Type.INT, true);
        // child 2 output column
        ColumnRefOperator v3 = columnRefFactory.create("v3", Type.INT, true);
        ColumnRefOperator v4 = columnRefFactory.create("v4", Type.INT, true);
        // union node output column
        ColumnRefOperator v5 = columnRefFactory.create("v3", Type.INT, true);
        ColumnRefOperator v6 = columnRefFactory.create("v4", Type.INT, true);
        // child 1 statistics
        Statistics.Builder childBuilder1 = Statistics.builder();
        childBuilder1.setOutputRowCount(10000);
        childBuilder1.addColumnStatistics(ImmutableMap.of(v1, new ColumnStatistic(0, 100, 0, 10, 50)));
        childBuilder1.addColumnStatistics(ImmutableMap.of(v2, new ColumnStatistic(0, 50, 0, 10, 50)));
        Group childGroup1 = new Group(0);
        childGroup1.setStatistics(childBuilder1.build());
        // child 2 statistics
        Statistics.Builder childBuilder2 = Statistics.builder();
        childBuilder2.setOutputRowCount(20000);
        childBuilder2.addColumnStatistics(ImmutableMap.of(v3, new ColumnStatistic(100, 200, 0, 10, 50)));
        childBuilder2.addColumnStatistics(ImmutableMap.of(v4, new ColumnStatistic(0, 100, 0, 10, 100)));
        Group childGroup2 = new Group(1);
        childGroup2.setStatistics(childBuilder2.build());
        // construct group expression
        LogicalUnionOperator unionOperator = new LogicalUnionOperator(Lists.newArrayList(v5, v6),
                    Lists.newArrayList(Lists.newArrayList(v1, v2), Lists.newArrayList(v3, v4)), true);
        GroupExpression groupExpression =
                    new GroupExpression(unionOperator, Lists.newArrayList(childGroup1, childGroup2));
        groupExpression.setGroup(new Group(2));
        ExpressionContext expressionContext = new ExpressionContext(groupExpression);
        StatisticsCalculator statisticsCalculator = new StatisticsCalculator(expressionContext,
                    columnRefFactory, optimizerContext);
        statisticsCalculator.estimatorStats();

        ColumnStatistic columnStatisticV5 = expressionContext.getStatistics().getColumnStatistic(v5);
        ColumnStatistic columnStatisticV6 = expressionContext.getStatistics().getColumnStatistic(v6);
        Assertions.assertEquals(30000, expressionContext.getStatistics().getOutputRowCount(), 0.001);
        Assertions.assertEquals(new StatisticRangeValues(0, 200, 99), StatisticRangeValues.from(columnStatisticV5));
        Assertions.assertEquals(new StatisticRangeValues(0, 100, 100), StatisticRangeValues.from(columnStatisticV6));
    }

    @Test
    public void testLogicalOlapTableScan() throws Exception {
        GlobalStateMgr globalStateMgr = connectContext.getGlobalStateMgr();
        OlapTable table = (OlapTable) globalStateMgr.getLocalMetastore().getDb("statistics_test").getTable("test_all_type");
        Collection<Partition> partitions = table.getPartitions();
        List<Long> partitionIds =
                    partitions.stream().mapToLong(partition -> partition.getId()).boxed().collect(Collectors.toList());
        for (Partition partition : partitions) {
            partition.getDefaultPhysicalPartition().getBaseIndex().setRowCount(1000);
        }

        List<Column> columns = table.getColumns();
        for (int i = 0; i < columns.size(); i++) {
            Map<ColumnRefOperator, Column> refToColumn = Maps.newHashMap();
            Map<Column, ColumnRefOperator> columnToRef = Maps.newHashMap();
            Column column = columns.get(i);
            ColumnRefOperator ref = new ColumnRefOperator(i, column.getType(), column.getName(), true);
            refToColumn.put(ref, column);
            columnToRef.put(column, ref);

            LogicalOlapScanOperator olapScanOperator = new LogicalOlapScanOperator(table,
                        refToColumn, columnToRef,
                        null, -1, null,
                        ((OlapTable) table).getBaseIndexId(),
                        partitionIds,
                        null,
                        false,
                        Lists.newArrayList(),
                        Lists.newArrayList(),
                        Lists.newArrayList(),
                        false);

            GroupExpression groupExpression = new GroupExpression(olapScanOperator, Lists.newArrayList());
            groupExpression.setGroup(new Group(0));
            ExpressionContext expressionContext = new ExpressionContext(groupExpression);
            Statistics.Builder builder = Statistics.builder();
            olapScanOperator.getOutputColumns().forEach(col ->
                        builder.addColumnStatistic(col,
                                    new ColumnStatistic(-100, 100, 0.0, 5.0, 10))
            );
            expressionContext.setStatistics(builder.build());
            StatisticsCalculator statisticsCalculator = new StatisticsCalculator(expressionContext,
                        columnRefFactory, optimizerContext);
            statisticsCalculator.estimatorStats();
            Assertions.assertEquals(1000 * partitions.size(), expressionContext.getStatistics().getOutputRowCount(), 0.001);
            Assertions.assertEquals(ref.getType().getTypeSize() * 1000 * partitions.size(),
                        expressionContext.getStatistics().getComputeSize(), 0.001);
        }
    }

    @Test
    public void testLogicalIcebergTableScan() {
        GlobalStateMgr globalStateMgr = connectContext.getGlobalStateMgr();
        Table icebergTable = globalStateMgr.getMetadataMgr().getTable(connectContext, "iceberg0", "partitioned_db", "t1");
        List<Column> columns = icebergTable.getColumns();

        Map<ColumnRefOperator, Column> refToColumn = Maps.newHashMap();
        Map<Column, ColumnRefOperator> columnToRef = Maps.newHashMap();
        ColumnRefOperator partitionColumn = null;
        for (int i = 0; i < columns.size(); i++) {
            Column column = columns.get(i);
            ColumnRefOperator ref = new ColumnRefOperator(i, column.getType(), column.getName(), true);
            if (column.getName().equals("date")) {
                partitionColumn = ref;
            }
            refToColumn.put(ref, column);
            columnToRef.put(column, ref);
        }

        BinaryPredicateOperator predicateOperator = new BinaryPredicateOperator(BinaryType.LT,
                    partitionColumn, ConstantOperator.createInt(50));
        LogicalIcebergScanOperator icebergScanOperator = new LogicalIcebergScanOperator(icebergTable, refToColumn,
                    columnToRef, -1, predicateOperator, TableVersionRange.empty());

        GroupExpression groupExpression = new GroupExpression(icebergScanOperator, Lists.newArrayList());
        groupExpression.setGroup(new Group(0));
        ExpressionContext expressionContext = new ExpressionContext(groupExpression);

        new MockUp<MetadataMgr>() {
            @Mock
            public Statistics getTableStatisticsFromInternalStatistics(Table table, Map<ColumnRefOperator,
                        Column> columns) {
                Statistics.Builder builder = Statistics.builder();
                icebergScanOperator.getOutputColumns().forEach(col ->
                            builder.addColumnStatistic(col,
                                        new ColumnStatistic(0, 100, 0.0, 5.0, 100))
                );
                builder.setOutputRowCount(100);
                return builder.build();
            }
        };
        StatisticsCalculator statisticsCalculator = new StatisticsCalculator(expressionContext,
                    columnRefFactory, optimizerContext);
        statisticsCalculator.estimatorStats();
        Assertions.assertEquals(50, expressionContext.getStatistics().getOutputRowCount(), 0.001);
        Assertions.assertEquals(50, expressionContext.getStatistics().
                    getColumnStatistic(partitionColumn).getMaxValue(), 0.001);
        Assertions.assertTrue(optimizerContext.isObtainedFromInternalStatistics());
        optimizerContext.setObtainedFromInternalStatistics(false);
    }

    @Test
    public void testLogicalOlapTableEmptyPartition() {
        ColumnRefOperator idDate = columnRefFactory.create("id_date", Type.DATE, true);
        GlobalStateMgr globalStateMgr = connectContext.getGlobalStateMgr();
        Table table = globalStateMgr.getLocalMetastore().getDb("statistics_test").getTable("test_all_type");

        List<Partition> partitions = new ArrayList<>(table.getPartitions());

        Partition partition1 = partitions.get(0);
        Partition partition2 = partitions.get(1);
        Partition partition3 = partitions.get(2);
        // mock one empty partition
        partition1.getDefaultPhysicalPartition().setVisibleVersion(Partition.PARTITION_INIT_VERSION, System.currentTimeMillis());
        partition1.getDefaultPhysicalPartition().setDataVersion(Partition.PARTITION_INIT_VERSION);
        partition2.getDefaultPhysicalPartition().setVisibleVersion(2, System.currentTimeMillis());
        partition2.getDefaultPhysicalPartition().setDataVersion(2);
        partition3.getDefaultPhysicalPartition().setVisibleVersion(2, System.currentTimeMillis());
        partition3.getDefaultPhysicalPartition().setDataVersion(2);
        List<Long> partitionIds = partitions.stream().filter(partition -> !(partition.getName().equalsIgnoreCase("p1"))).
                    mapToLong(Partition::getId).boxed().collect(Collectors.toList());

        new MockUp<CachedStatisticStorage>() {
            @Mock
            public List<ColumnStatistic> getColumnStatistics(Table table, List<String> columns) {
                return List.of(new ColumnStatistic(0, Utils.getLongFromDateTime(
                        LocalDateTime.of(2014, 12, 01, 0, 0, 0)), 0, 0, 30));
            }
        };

        LogicalOlapScanOperator olapScanOperator =
                    new LogicalOlapScanOperator(table,
                                ImmutableMap.of(idDate, new Column("id_date", Type.DATE, true)),
                                ImmutableMap.of(new Column("id_date", Type.DATE, true), idDate),
                                null, -1, null,
                                ((OlapTable) table).getBaseIndexId(),
                                partitionIds,
                                null,
                                false,
                                Lists.newArrayList(),
                                Lists.newArrayList(),
                                Lists.newArrayList(),
                                false);

        GroupExpression groupExpression = new GroupExpression(olapScanOperator, Lists.newArrayList());
        groupExpression.setGroup(new Group(0));
        ExpressionContext expressionContext = new ExpressionContext(groupExpression);
        StatisticsCalculator statisticsCalculator = new StatisticsCalculator(expressionContext,
                    columnRefFactory, optimizerContext);
        statisticsCalculator.estimatorStats();
        ColumnStatistic columnStatistic = expressionContext.getStatistics().getColumnStatistic(idDate);
        Assertions.assertEquals(30, columnStatistic.getDistinctValuesCount(), 0.001);

    }

    @Test
    public void testLogicalOlapTableScanPartitionPrune1() {
        FeConstants.runningUnitTest = true;
        ColumnRefOperator idDate = columnRefFactory.create("id_date", Type.DATE, true);

        GlobalStateMgr globalStateMgr = connectContext.getGlobalStateMgr();
        Table table = globalStateMgr.getLocalMetastore().getDb("statistics_test").getTable("test_all_type");

        new MockUp<CachedStatisticStorage>() {
            @Mock
            public List<ColumnStatistic> getColumnStatistics(Table table, List<String> columns) {
                return List.of(new ColumnStatistic(0, Utils.getLongFromDateTime(
                        LocalDateTime.of(2014, 12, 01, 0, 0, 0)), 0, 0, 30));
            }

            @Mock
            public ColumnStatistic getColumnStatistic(Table table, String column) {
                return new ColumnStatistic(0, Utils.getLongFromDateTime(
                        LocalDateTime.of(2014, 12, 01, 0, 0, 0)), 0, 0, 30);
            }
        };

        Collection<Partition> partitions = ((OlapTable) table).getPartitions();
        // select partition p1
        List<Long> partitionIds = partitions.stream().filter(partition -> partition.getName().equalsIgnoreCase("p1")).
                    mapToLong(Partition::getId).boxed().collect(Collectors.toList());
        for (Partition partition : partitions) {
            partition.getDefaultPhysicalPartition().getBaseIndex().setRowCount(1000);
        }

        LogicalOlapScanOperator olapScanOperator =
                    new LogicalOlapScanOperator(table,
                                ImmutableMap.of(idDate, new Column("id_date", Type.DATE, true)),
                                ImmutableMap.of(new Column("id_date", Type.DATE, true), idDate),
                                null, -1,
                                new BinaryPredicateOperator(BinaryType.EQ,
                                            idDate, ConstantOperator.createDate(LocalDateTime.of(2013, 12, 30, 0, 0, 0))),
                                ((OlapTable) table).getBaseIndexId(),
                                partitionIds,
                                null,
                                false,
                                Lists.newArrayList(),
                                Lists.newArrayList(),
                                Lists.newArrayList(),
                                false);

        GroupExpression groupExpression = new GroupExpression(olapScanOperator, Lists.newArrayList());
        groupExpression.setGroup(new Group(0));
        ExpressionContext expressionContext = new ExpressionContext(groupExpression);
        StatisticsCalculator statisticsCalculator = new StatisticsCalculator(expressionContext,
                    columnRefFactory, optimizerContext);
        statisticsCalculator.estimatorStats();
        // partition column count distinct values is 30 in table level, after partition prune,
        // the column statistic distinct values is 10, so the estimate row count is 1000 * (1/10)
        Assertions.assertEquals(100, expressionContext.getStatistics().getOutputRowCount(), 0.001);
        ColumnStatistic columnStatistic = expressionContext.getStatistics().getColumnStatistic(idDate);
        Assertions.assertEquals(Utils.getLongFromDateTime(LocalDateTime.of(2013, 12, 30, 0, 0, 0)),
                    columnStatistic.getMaxValue(), 0.001);

        // select partition p2, p3
        partitionIds.clear();
        partitionIds = partitions.stream().filter(partition -> !(partition.getName().equalsIgnoreCase("p1"))).
                    mapToLong(Partition::getId).boxed().collect(Collectors.toList());
        olapScanOperator =
                    new LogicalOlapScanOperator(table,
                                ImmutableMap.of(idDate, new Column("id_date", Type.DATE, true)),
                                ImmutableMap.of(new Column("id_date", Type.DATE, true), idDate),
                                null, -1, null, ((OlapTable) table).getBaseIndexId(),
                                partitionIds,
                                null,
                                false,
                                Lists.newArrayList(),
                                Lists.newArrayList(),
                                Lists.newArrayList(),
                                false);
        olapScanOperator.setPredicate(new BinaryPredicateOperator(BinaryType.GE,
                    idDate, ConstantOperator.createDate(LocalDateTime.of(2014, 5, 1, 0, 0, 0))));

        groupExpression = new GroupExpression(olapScanOperator, Lists.newArrayList());
        groupExpression.setGroup(new Group(0));
        expressionContext = new ExpressionContext(groupExpression);
        statisticsCalculator = new StatisticsCalculator(expressionContext,
                    columnRefFactory, optimizerContext);
        statisticsCalculator.estimatorStats();
        columnStatistic = expressionContext.getStatistics().getColumnStatistic(idDate);

        Assertions.assertEquals(1281.4371, expressionContext.getStatistics().getOutputRowCount(), 0.001);
        Assertions.assertEquals(Utils.getLongFromDateTime(LocalDateTime.of(2014, 5, 1, 0, 0, 0)),
                    columnStatistic.getMinValue(), 0.001);
        Assertions.assertEquals(Utils.getLongFromDateTime(LocalDateTime.of(2014, 12, 1, 0, 0, 0)),
                    columnStatistic.getMaxValue(), 0.001);
        Assertions.assertEquals(20, columnStatistic.getDistinctValuesCount(), 0.001);
        FeConstants.runningUnitTest = false;
    }

    @Test
    public void testLogicalOlapTableScanPartitionPrune2() {
        FeConstants.runningUnitTest = true;
        ColumnRefOperator idDate = columnRefFactory.create("id_date", Type.DATE, true);

        GlobalStateMgr globalStateMgr = connectContext.getGlobalStateMgr();
        OlapTable table = (OlapTable) globalStateMgr.getLocalMetastore().getDb("statistics_test")
                    .getTable("test_all_type_day_partition");

        new MockUp<CachedStatisticStorage>() {
            @Mock
            public List<ColumnStatistic> getColumnStatistics(Table table, List<String> columns) {
                return List.of(new ColumnStatistic(Utils.getLongFromDateTime(LocalDateTime.of(2020, 4, 23, 0, 0, 0)),
                        Utils.getLongFromDateTime(LocalDateTime.of(2020, 4, 25, 0, 0, 0)), 0, 0, 3));
            }

            @Mock
            public ColumnStatistic getColumnStatistic(Table table, String column) {
                return new ColumnStatistic(Utils.getLongFromDateTime(LocalDateTime.of(2020, 4, 23, 0, 0, 0)),
                        Utils.getLongFromDateTime(LocalDateTime.of(2020, 4, 25, 0, 0, 0)), 0, 0, 3);
            }
        };

        Collection<Partition> partitions = table.getPartitions();
        // select partition p2
        List<Long> partitionIds = partitions.stream().filter(partition -> partition.getName().equalsIgnoreCase("p2")).
                    mapToLong(partition -> partition.getId()).boxed().collect(Collectors.toList());
        for (Partition partition : partitions) {
            partition.getDefaultPhysicalPartition().getBaseIndex().setRowCount(1000);
        }

        LogicalOlapScanOperator olapScanOperator =
                    new LogicalOlapScanOperator(table,
                                ImmutableMap.of(idDate, new Column("id_date", Type.DATE, true)),
                                ImmutableMap.of(new Column("id_date", Type.DATE, true), idDate), null, -1, null,
                                ((OlapTable) table).getBaseIndexId(),
                                partitionIds,
                                null,
                                false,
                                Lists.newArrayList(),
                                Lists.newArrayList(),
                                Lists.newArrayList(),
                                false);

        GroupExpression groupExpression = new GroupExpression(olapScanOperator, Lists.newArrayList());
        groupExpression.setGroup(new Group(0));
        ExpressionContext expressionContext = new ExpressionContext(groupExpression);
        StatisticsCalculator statisticsCalculator = new StatisticsCalculator(expressionContext,
                    columnRefFactory, optimizerContext);
        statisticsCalculator.estimatorStats();

        Assertions.assertEquals(1000, expressionContext.getStatistics().getOutputRowCount(), 0.001);
        ColumnStatistic columnStatistic = expressionContext.getStatistics().getColumnStatistic(idDate);
        Assertions.assertEquals(Utils.getLongFromDateTime(LocalDateTime.of(2020, 4, 24, 0, 0, 0)),
                    columnStatistic.getMinValue(), 0.001);
        Assertions.assertEquals(Utils.getLongFromDateTime(LocalDateTime.of(2020, 4, 25, 0, 0, 0)),
                    columnStatistic.getMaxValue(), 0.001);
        Assertions.assertEquals(1, columnStatistic.getDistinctValuesCount(), 0.001);

        // select partition p2, p3
        partitionIds.clear();
        partitionIds = partitions.stream().filter(partition -> !(partition.getName().equalsIgnoreCase("p1"))).
                    mapToLong(Partition::getId).boxed().collect(Collectors.toList());
        olapScanOperator =
                    new LogicalOlapScanOperator(table,
                                ImmutableMap.of(idDate, new Column("id_date", Type.DATE, true)),
                                ImmutableMap.of(new Column("id_date", Type.DATE, true), idDate), null, -1, null,
                                ((OlapTable) table).getBaseIndexId(),
                                partitionIds,
                                null,
                                false,
                                Lists.newArrayList(),
                                Lists.newArrayList(),
                                Lists.newArrayList(),
                                false);
        olapScanOperator.setPredicate(new BinaryPredicateOperator(BinaryType.GE,
                    idDate, ConstantOperator.createDate(LocalDateTime.of(2020, 04, 24, 0, 0, 0))));

        groupExpression = new GroupExpression(olapScanOperator, Lists.newArrayList());
        groupExpression.setGroup(new Group(0));
        expressionContext = new ExpressionContext(groupExpression);
        statisticsCalculator = new StatisticsCalculator(expressionContext, columnRefFactory, optimizerContext);
        statisticsCalculator.estimatorStats();
        columnStatistic = expressionContext.getStatistics().getColumnStatistic(idDate);
        // has two partitions
        Assertions.assertEquals(2000, expressionContext.getStatistics().getOutputRowCount(), 0.001);
        Assertions.assertEquals(Utils.getLongFromDateTime(LocalDateTime.of(2020, 4, 24, 0, 0, 0)),
                    columnStatistic.getMinValue(), 0.001);
        Assertions.assertEquals(Utils.getLongFromDateTime(LocalDateTime.of(2020, 4, 26, 0, 0, 0)),
                    columnStatistic.getMaxValue(), 0.001);
        Assertions.assertEquals(2, columnStatistic.getDistinctValuesCount(), 0.001);
        FeConstants.runningUnitTest = false;
    }

    @Test
    public void testJoinEstimateWithMultiColumns() {
        // child 1 output column
        ColumnRefOperator v1 = columnRefFactory.create("v1", Type.INT, true);
        ColumnRefOperator v2 = columnRefFactory.create("v2", Type.INT, true);
        ColumnRefOperator v5 = columnRefFactory.create("v5", Type.INT, true);
        // child 2 output column
        ColumnRefOperator v3 = columnRefFactory.create("v3", Type.INT, true);
        ColumnRefOperator v4 = columnRefFactory.create("v4", Type.INT, true);
        ColumnRefOperator v6 = columnRefFactory.create("v6", Type.INT, true);
        // child 1 statistics
        Statistics.Builder childBuilder1 = Statistics.builder();
        childBuilder1.setOutputRowCount(10000);
        childBuilder1.addColumnStatistics(ImmutableMap.of(v1, new ColumnStatistic(0, 100, 0, 10, 50)));
        childBuilder1.addColumnStatistics(ImmutableMap.of(v2, new ColumnStatistic(0, 50, 0, 10, 50)));
        childBuilder1.addColumnStatistics(ImmutableMap.of(v5, new ColumnStatistic(0, 50, 0, 10, 50)));
        Group childGroup1 = new Group(0);
        childGroup1.setStatistics(childBuilder1.build());
        childGroup1.setLogicalProperty(new LogicalProperty(new ColumnRefSet(Lists.newArrayList(v1, v2, v5))));
        // child 2 statistics
        Statistics.Builder childBuilder2 = Statistics.builder();
        childBuilder2.setOutputRowCount(20000);
        childBuilder2.addColumnStatistics(ImmutableMap.of(v3, new ColumnStatistic(100, 200, 0, 10, 50)));
        childBuilder2.addColumnStatistics(ImmutableMap.of(v4, new ColumnStatistic(0, 100, 0, 10, 100)));
        childBuilder2.addColumnStatistics(ImmutableMap.of(v6, new ColumnStatistic(0, 100, 0, 10, 100)));
        Group childGroup2 = new Group(1);
        childGroup2.setStatistics(childBuilder2.build());
        childGroup2.setLogicalProperty(new LogicalProperty(new ColumnRefSet(Lists.newArrayList(v3, v4, v6))));

        // record column id to relation id
        columnRefFactory.updateColumnToRelationIds(v1.getId(), 0);
        columnRefFactory.updateColumnToRelationIds(v2.getId(), 0);
        columnRefFactory.updateColumnToRelationIds(v3.getId(), 1);
        columnRefFactory.updateColumnToRelationIds(v4.getId(), 1);
        columnRefFactory.updateColumnToRelationIds(v5.getId(), 3);
        columnRefFactory.updateColumnToRelationIds(v6.getId(), 4);
        // on predicate : t0.v1 = t1.v3 and t0.v2 = t1.v4
        BinaryPredicateOperator eqOnPredicate1 =
                    new BinaryPredicateOperator(BinaryType.EQ, v1, v3);
        BinaryPredicateOperator eqOnPredicate2 =
                    new BinaryPredicateOperator(BinaryType.EQ, v2, v4);
        BinaryPredicateOperator eqOnPredicate3 =
                    new BinaryPredicateOperator(BinaryType.EQ, v5, v6);
        // construct group expression
        LogicalJoinOperator joinOperator =
                    new LogicalJoinOperator(JoinOperator.INNER_JOIN, new CompoundPredicateOperator(
                                CompoundPredicateOperator.CompoundType.AND, eqOnPredicate1, eqOnPredicate2));
        GroupExpression groupExpression =
                    new GroupExpression(joinOperator, Lists.newArrayList(childGroup1, childGroup2));
        groupExpression.setGroup(new Group(2));
        ExpressionContext expressionContext = new ExpressionContext(groupExpression);
        StatisticsCalculator statisticsCalculator = new StatisticsCalculator(expressionContext,
                    columnRefFactory, optimizerContext);
        // use middle ground method to estimate
        ConnectContext.get().getSessionVariable().setUseCorrelatedJoinEstimate(false);
        statisticsCalculator.estimatorStats();
        Assertions.assertEquals(400000.0, expressionContext.getStatistics().getOutputRowCount(), 0.0001);
        // use correlated method to estimate
        ConnectContext.get().getSessionVariable().setUseCorrelatedJoinEstimate(true);
        statisticsCalculator.estimatorStats();
        Assertions.assertEquals(1800000.0, expressionContext.getStatistics().getOutputRowCount(), 0.0001);

        // on predicate : t0.v1 = t1.v3 and t0.v2 = t2.v4
        columnRefFactory.updateColumnToRelationIds(v4.getId(), 2);
        // use middle ground method to estimate
        ConnectContext.get().getSessionVariable().setUseCorrelatedJoinEstimate(false);
        statisticsCalculator.estimatorStats();
        Assertions.assertEquals(40000.0, expressionContext.getStatistics().getOutputRowCount(), 0.0001);
        columnRefFactory.updateColumnToRelationIds(v4.getId(), 1);

        // on predicate : t0.v1 = t1.v3 and t0.v2 = t2.v4 and t3.v5 = t4.v6
        // construct group expression
        joinOperator = new LogicalJoinOperator(JoinOperator.INNER_JOIN, new CompoundPredicateOperator(
                    CompoundPredicateOperator.CompoundType.AND, eqOnPredicate1, new CompoundPredicateOperator(
                    CompoundPredicateOperator.CompoundType.AND, eqOnPredicate2, eqOnPredicate3)));
        groupExpression = new GroupExpression(joinOperator, Lists.newArrayList(childGroup1, childGroup2));
        groupExpression.setGroup(new Group(2));
        expressionContext = new ExpressionContext(groupExpression);
        statisticsCalculator = new StatisticsCalculator(expressionContext,
                    columnRefFactory, optimizerContext);
        // use middle ground method to estimate
        ConnectContext.get().getSessionVariable().setUseCorrelatedJoinEstimate(false);
        statisticsCalculator.estimatorStats();
        Assertions.assertEquals(4000.0, expressionContext.getStatistics().getOutputRowCount(), 0.0001);

        // on predicate : t0.v1 = t1.v3 + t1.v4 and t0.v2 = t1.v3 + t1.v4
        BinaryPredicateOperator eqOnPredicateWithAdd1 =
                    new BinaryPredicateOperator(BinaryType.EQ, v1,
                                new CallOperator("add", Type.BIGINT, Lists.newArrayList(v3, v4)));
        BinaryPredicateOperator eqOnPredicateWithAdd2 =
                    new BinaryPredicateOperator(BinaryType.EQ, v2,
                                new CallOperator("add", Type.BIGINT, Lists.newArrayList(v3, v4)));
        joinOperator = new LogicalJoinOperator(JoinOperator.INNER_JOIN, new CompoundPredicateOperator(
                    CompoundPredicateOperator.CompoundType.AND, eqOnPredicateWithAdd1, eqOnPredicateWithAdd2));
        groupExpression = new GroupExpression(joinOperator, Lists.newArrayList(childGroup1, childGroup2));
        groupExpression.setGroup(new Group(2));
        expressionContext = new ExpressionContext(groupExpression);
        statisticsCalculator = new StatisticsCalculator(expressionContext,
                    columnRefFactory, optimizerContext);
        // use middle ground method to estimate
        ConnectContext.get().getSessionVariable().setUseCorrelatedJoinEstimate(false);
        statisticsCalculator.estimatorStats();
        Assertions.assertEquals(200000.0, expressionContext.getStatistics().getOutputRowCount(), 0.0001);
    }

    @Test
    public void testNotFoundColumnStatistics() {
        ColumnRefOperator v1 = columnRefFactory.create("v1", Type.INT, true);
        ColumnRefOperator v2 = columnRefFactory.create("v2", Type.INT, true);

        ColumnRefOperator v3 = columnRefFactory.create("v3", Type.INT, true);
        Statistics.Builder builder = Statistics.builder();
        builder.setOutputRowCount(10000);
        builder.addColumnStatistics(ImmutableMap.of(v1, new ColumnStatistic(0, 100, 0, 10, 50)));
        builder.addColumnStatistics(ImmutableMap.of(v2, new ColumnStatistic(0, 100, 0, 10, 50)));
        Statistics statistics = builder.build();
        Assertions.assertThrows(StarRocksPlannerException.class, () -> statistics.getColumnStatistic(v3));
    }

    public enum OuterJoin {
        LEFT_OUTER_JOIN,
        RIGHT_OUTER_JOIN
    }

    @ParameterizedTest
    @EnumSource(value = OuterJoin.class)
    public void testOuterJoinPreservesOuterSideNullFraction(OuterJoin outerJoin) {
        // GIVEN
        ColumnRefOperator outerJoinKey = columnRefFactory.create("nullable_col", Type.INT, true);
        ColumnRefOperator outerOtherCol = columnRefFactory.create("other_col", Type.INT, true);

        final double outerNullFraction = 0.755;
        Statistics.Builder outerBuilder = Statistics.builder();
        outerBuilder.setOutputRowCount(1000000);
        outerBuilder.addColumnStatistics(ImmutableMap.of(
                outerJoinKey, new ColumnStatistic(1, 100000, outerNullFraction, 8, 50000)));
        outerBuilder.addColumnStatistics(ImmutableMap.of(
                outerOtherCol, new ColumnStatistic(0, 100, 0.1, 8, 50)));

        Group outerGroup = new Group(0);
        outerGroup.setStatistics(outerBuilder.build());
        outerGroup.setLogicalProperty(new LogicalProperty(
                new ColumnRefSet(Lists.newArrayList(outerJoinKey, outerOtherCol))));

        ColumnRefOperator innerKey = columnRefFactory.create("dim_id", Type.INT, true);
        ColumnRefOperator innerVal = columnRefFactory.create("dim_val", Type.INT, true);

        Statistics.Builder innerBuilder = Statistics.builder();
        innerBuilder.setOutputRowCount(200000);
        innerBuilder.addColumnStatistics(ImmutableMap.of(
                innerKey, new ColumnStatistic(1, 200000, 0, 8, 200000)));
        innerBuilder.addColumnStatistics(ImmutableMap.of(
                innerVal, new ColumnStatistic(0, 100, 0, 8, 50)));

        Group innerGroup = new Group(1);
        innerGroup.setStatistics(innerBuilder.build());
        innerGroup.setLogicalProperty(new LogicalProperty(new ColumnRefSet(Lists.newArrayList(innerKey, innerVal))));

        // LEFT JOIN: outer.nullable_col = inner.dim1_id
        // RIGHT JOIN: inner.dim1_id = outer.nullable_col
        JoinOperator joinType;
        if (outerJoin == OuterJoin.LEFT_OUTER_JOIN) {
            joinType = JoinOperator.LEFT_OUTER_JOIN;
        } else {
            joinType = JoinOperator.RIGHT_OUTER_JOIN;
        }

        BinaryPredicateOperator joinPred;
        GroupExpression groupExpr;
        if (joinType == JoinOperator.LEFT_OUTER_JOIN) {
            joinPred = new BinaryPredicateOperator(BinaryType.EQ, outerJoinKey, innerKey);
        } else {
            joinPred = new BinaryPredicateOperator(BinaryType.EQ, innerKey, outerJoinKey);
        }

        LogicalJoinOperator joinOp = new LogicalJoinOperator(joinType, joinPred);

        if (joinType == JoinOperator.LEFT_OUTER_JOIN) {
            groupExpr = new GroupExpression(joinOp, Lists.newArrayList(outerGroup, innerGroup));
        } else {
            groupExpr = new GroupExpression(joinOp, Lists.newArrayList(innerGroup, outerGroup));
        }

        Group joinGroup = new Group(2);
        groupExpr.setGroup(joinGroup);
        ExpressionContext exprCtx = new ExpressionContext(groupExpr);
        StatisticsCalculator calc = new StatisticsCalculator(exprCtx, columnRefFactory, optimizerContext);

        // WHEN
        // The outer side join key's null fraction should be preserved after LEFT JOIN
        calc.estimatorStats();
        Statistics joinStats = exprCtx.getStatistics();
        ColumnStatistic outerJoinKeyStatAfterJoin = joinStats.getColumnStatistic(outerJoinKey);

        // THEN
        Assertions.assertEquals(outerNullFraction, outerJoinKeyStatAfterJoin.getNullsFraction(), 0.001,
                "Outer join key null fraction should be preserved after " + outerJoin.name());
    }


    @ParameterizedTest
    @EnumSource(value = OuterJoin.class)
    public void testOuterJoinEqForNullDoesNotTreatNullKeysAsUnmatched(OuterJoin outerJoin) {
        // GIVEN
        final var outerJoinKey = columnRefFactory.create("outer_key", Type.INT, true);
        final var outerOtherCol = columnRefFactory.create("outer_other_col", Type.INT, true);

        final double outerNullFraction = 0.6;
        final var outerBuilder = Statistics.builder();
        outerBuilder.setOutputRowCount(100000);
        outerBuilder.addColumnStatistics(ImmutableMap.of(
                outerJoinKey, new ColumnStatistic(1, 1000, outerNullFraction, 8, 500)));
        outerBuilder.addColumnStatistics(ImmutableMap.of(
                outerOtherCol, new ColumnStatistic(0, 100, 0.1, 8, 50)));

        final var outerGroup = new Group(0);
        outerGroup.setStatistics(outerBuilder.build());
        outerGroup.setLogicalProperty(new LogicalProperty(
                new ColumnRefSet(Lists.newArrayList(outerJoinKey, outerOtherCol))));

        final var innerKey = columnRefFactory.create("inner_id", Type.INT, true);
        final var innerVal = columnRefFactory.create("inner_val", Type.INT, true);

        final var innerBuilder = Statistics.builder();
        innerBuilder.setOutputRowCount(80000);
        innerBuilder.addColumnStatistics(ImmutableMap.of(
                innerKey, new ColumnStatistic(1, 1000, 0.1, 8, 500)));
        innerBuilder.addColumnStatistics(ImmutableMap.of(
                innerVal, new ColumnStatistic(0, 100, 0, 8, 50)));

        final var innerGroup = new Group(1);
        innerGroup.setStatistics(innerBuilder.build());
        innerGroup.setLogicalProperty(new LogicalProperty(new ColumnRefSet(Lists.newArrayList(innerKey, innerVal))));

        JoinOperator joinType;
        if (outerJoin == OuterJoin.LEFT_OUTER_JOIN) {
            joinType = JoinOperator.LEFT_OUTER_JOIN;
        } else {
            joinType = JoinOperator.RIGHT_OUTER_JOIN;
        }

        BinaryPredicateOperator joinPred;
        GroupExpression groupExpr;
        if (joinType == JoinOperator.LEFT_OUTER_JOIN) {
            joinPred = new BinaryPredicateOperator(BinaryType.EQ_FOR_NULL, outerJoinKey, innerKey);
        } else {
            joinPred = new BinaryPredicateOperator(BinaryType.EQ_FOR_NULL, innerKey, outerJoinKey);
        }

        final var joinOp = new LogicalJoinOperator(joinType, joinPred);

        if (joinType == JoinOperator.LEFT_OUTER_JOIN) {
            groupExpr = new GroupExpression(joinOp, Lists.newArrayList(outerGroup, innerGroup));
        } else {
            groupExpr = new GroupExpression(joinOp, Lists.newArrayList(innerGroup, outerGroup));
        }

        final var joinGroup = new Group(2);
        groupExpr.setGroup(joinGroup);
        final var exprCtx = new ExpressionContext(groupExpr);
        final var calc = new StatisticsCalculator(exprCtx, columnRefFactory, optimizerContext);

        // WHEN
        calc.estimatorStats();
        final var joinStats = exprCtx.getStatistics();
        final var innerValStatAfterJoin = joinStats.getColumnStatistic(innerVal);

        // THEN
        Assertions.assertTrue(innerValStatAfterJoin.getNullsFraction() < outerNullFraction);
    }

    @ParameterizedTest
    @EnumSource(value = OuterJoin.class)
    public void testOuterJoinKeepsPreservedSideStats(OuterJoin outerJoin) {
        // GIVEN
        JoinOperator joinType = JoinOperator.RIGHT_OUTER_JOIN;
        if (outerJoin == OuterJoin.LEFT_OUTER_JOIN) {
            joinType = JoinOperator.LEFT_OUTER_JOIN;
        }

        final var leftKey = columnRefFactory.create("left_key", Type.DOUBLE, true);
        final var leftVal = columnRefFactory.create("left_val", Type.INT, true);
        final var rightKey = columnRefFactory.create("right_key", Type.DOUBLE, true);
        columnRefFactory.updateColumnToRelationIds(leftKey.getId(), 0);
        columnRefFactory.updateColumnToRelationIds(leftVal.getId(), 0);
        columnRefFactory.updateColumnToRelationIds(rightKey.getId(), 1);

        final var leftHistogram = new Histogram(
                Lists.newArrayList(new Bucket(0, 200, 400L, 1L)), Maps.newHashMap());
        // The join does not touch this histogram. The join estimate (200 rows) caps the NDV of left_val below its
        // input NDV, and the outer join restores it.
        final var leftValHistogram = new Histogram(
                Lists.newArrayList(new Bucket(0, 200, 400L, 1L)), Maps.newHashMap());
        final var leftGroup = new Group(0);
        leftGroup.setStatistics(Statistics.builder().setOutputRowCount(400)
                .addColumnStatistic(leftKey, new ColumnStatistic(0, 200, 0, 8, 200, leftHistogram,
                        ColumnStatistic.StatisticType.ESTIMATE))
                .addColumnStatistic(leftVal, new ColumnStatistic(0, 200, 0, 8, 300, leftValHistogram,
                        ColumnStatistic.StatisticType.ESTIMATE))
                .build());
        leftGroup.setLogicalProperty(new LogicalProperty(new ColumnRefSet(Lists.newArrayList(leftKey, leftVal))));

        final var rightHistogram = new Histogram(
                Lists.newArrayList(new Bucket(0, 100, 100L, 1L)), Maps.newHashMap());
        final var rightGroup = new Group(1);
        rightGroup.setStatistics(Statistics.builder().setOutputRowCount(100)
                .addColumnStatistic(rightKey, new ColumnStatistic(0, 100, 0, 8, 100, rightHistogram,
                        ColumnStatistic.StatisticType.ESTIMATE))
                .build());
        rightGroup.setLogicalProperty(new LogicalProperty(new ColumnRefSet(Lists.newArrayList(rightKey))));

        final var joinPred = new BinaryPredicateOperator(BinaryType.EQ, leftKey, rightKey);
        final var groupExpr = new GroupExpression(new LogicalJoinOperator(joinType, joinPred),
                Lists.newArrayList(leftGroup, rightGroup));
        groupExpr.setGroup(new Group(2));
        final var exprCtx = new ExpressionContext(groupExpr);
        final var calc = new StatisticsCalculator(exprCtx, columnRefFactory, optimizerContext);

        // WHEN
        calc.estimatorStats();
        final var joinStats = exprCtx.getStatistics();

        // THEN
        final var leftKeyStat = joinStats.getColumnStatistic(leftKey);
        final var rightKeyStat = joinStats.getColumnStatistic(rightKey);
        if (outerJoin == OuterJoin.LEFT_OUTER_JOIN) {
            Assertions.assertEquals(400, joinStats.getOutputRowCount(), 0.0001);
            Assertions.assertEquals(200, leftKeyStat.getDistinctValuesCount(), 0.0001);
            Assertions.assertEquals(0, leftKeyStat.getMinValue(), 0.0001);
            Assertions.assertEquals(200, leftKeyStat.getMaxValue(), 0.0001);
            // The preserved NDV is larger than the joined NDV so the joined histogram cannot be used
            Assertions.assertNull(leftKeyStat.getHistogram());
            // The restored NDV is larger than the capped one, but the join did not build this histogram, so it stays.
            final var leftValStat = joinStats.getColumnStatistic(leftVal);
            Assertions.assertEquals(300, leftValStat.getDistinctValuesCount(), 0.0001);
            Assertions.assertSame(leftValHistogram, leftValStat.getHistogram());
        } else {
            Assertions.assertEquals(200, joinStats.getOutputRowCount(), 0.0001);
            Assertions.assertEquals(100, rightKeyStat.getDistinctValuesCount(), 0.0001);
            Assertions.assertEquals(0, rightKeyStat.getMinValue(), 0.0001);
            Assertions.assertEquals(100, rightKeyStat.getMaxValue(), 0.0001);
            // The preserved NDV (100) equals the joined NDV, so the joined histogram is kept.
            final var buckets = rightKeyStat.getHistogram().getBuckets();
            Assertions.assertEquals(1, buckets.size());
            Assertions.assertEquals(0, buckets.get(0).getLower(), 0.0001);
            Assertions.assertEquals(100, buckets.get(0).getUpper(), 0.0001);
            Assertions.assertEquals(200L, buckets.get(0).getCount());
        }
    }

    @Test
    public void testLeftJoinInnerSideNullFractionReflectsResultNulls() {
        // GIVEN
        // LEFT JOIN where outer key has high null fraction and inner has UNKNOWN stats on one eq col,
        // triggering innerRowCount = outerRowCount. Inner-side null fraction should still reflect the high null fraction.
        final var outerKey = columnRefFactory.create("outer_key", Type.BIGINT, true);
        final var outerCol = columnRefFactory.create("outer_col", Type.BIGINT, true);
        final var innerKey = columnRefFactory.create("inner_key", Type.BIGINT, true);
        final var innerCol = columnRefFactory.create("inner_col", Type.BIGINT, true);
        final var innerVal = columnRefFactory.create("val", Type.VARCHAR, true);

        final double outerKeyNullFraction = 0.95;
        final var outerBuilder = Statistics.builder();
        outerBuilder.setOutputRowCount(1000);
        outerBuilder.addColumnStatistics(ImmutableMap.of(
                outerKey, new ColumnStatistic(1, 1000, outerKeyNullFraction, 8, 500),
                outerCol, new ColumnStatistic(0, 100, 0, 8, 1000)));
        final var outerGroup = new Group(0);
        outerGroup.setStatistics(outerBuilder.build());
        outerGroup.setLogicalProperty(new LogicalProperty(new ColumnRefSet(Lists.newArrayList(outerKey, outerCol))));

        final var innerBuilder = Statistics.builder();
        innerBuilder.setOutputRowCount(500);
        innerBuilder.addColumnStatistics(ImmutableMap.of(
                innerKey, new ColumnStatistic(1, 1000, 0, 8, 500),
                innerCol, ColumnStatistic.unknown(),
                innerVal, new ColumnStatistic(Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY, 0.001, 10, 100)));
        final var innerGroup = new Group(1);
        innerGroup.setStatistics(innerBuilder.build());
        innerGroup.setLogicalProperty(new LogicalProperty(new ColumnRefSet(Lists.newArrayList(innerKey, innerCol, innerVal))));

        final var joinPred = Utils.compoundAnd(
                new BinaryPredicateOperator(BinaryType.EQ, outerCol, innerCol),
                new BinaryPredicateOperator(BinaryType.EQ, outerKey, innerKey));
        final var joinOp = new LogicalJoinOperator(JoinOperator.LEFT_OUTER_JOIN, joinPred);
        final var groupExpr = new GroupExpression(joinOp, Lists.newArrayList(outerGroup, innerGroup));
        groupExpr.setGroup(new Group(2));

        final var ctx = new ExpressionContext(groupExpr);

        // WHEN
        new StatisticsCalculator(ctx, columnRefFactory, optimizerContext).estimatorStats();
        final var valStat = ctx.getStatistics().getColumnStatistic(innerVal);

        // THEN
        Assertions.assertTrue(valStat.getNullsFraction() >= outerKeyNullFraction - 0.01);
    }

    /**
     * LEFT OUTER JOIN with left=1M, right=950K, actual null frac on join key=5%, but
     * estimated null frac=15%. The null fraction for inner-side columns should reflect only the row-count gap (~5%) since
     * selectivity estimation should be preferred.
     */
    @ParameterizedTest
    @EnumSource(value = OuterJoin.class)
    public void testOuterJoinKnownStatsUsesSelectivityNotNullKeyFraction(OuterJoin outerJoin) {
        // GIVEN
        final var outerKey = columnRefFactory.create("outer_key", Type.BIGINT, true);
        final var innerKey = columnRefFactory.create("inner_key", Type.BIGINT, true);
        final var innerVal = columnRefFactory.create("inner_val", Type.BIGINT, true);

        // Outer side: 1M rows, join key has 15% null fraction (stale/overestimated)
        final double staleOuterKeyNullFraction = 0.15;
        final var outerBuilder = Statistics.builder();
        outerBuilder.setOutputRowCount(1_000_000);
        outerBuilder.addColumnStatistics(ImmutableMap.of(
                outerKey, new ColumnStatistic(1, 1_000_000, staleOuterKeyNullFraction, 8, 800_000)));
        final var outerGroup = new Group(0);
        outerGroup.setStatistics(outerBuilder.build());
        outerGroup.setLogicalProperty(new LogicalProperty(new ColumnRefSet(Lists.newArrayList(outerKey))));

        // Inner side: 950K rows, known stats on join key
        final var innerBuilder = Statistics.builder();
        innerBuilder.setOutputRowCount(950_000);
        innerBuilder.addColumnStatistics(ImmutableMap.of(
                innerKey, new ColumnStatistic(1, 1_000_000, 0.0, 8, 800_000),
                innerVal, new ColumnStatistic(0, 100, 0.02, 8, 50)));
        final var innerGroup = new Group(1);
        innerGroup.setStatistics(innerBuilder.build());
        innerGroup.setLogicalProperty(new LogicalProperty(new ColumnRefSet(Lists.newArrayList(innerKey, innerVal))));

        JoinOperator joinType;
        BinaryPredicateOperator joinPred;
        GroupExpression groupExpr;
        if (outerJoin == OuterJoin.LEFT_OUTER_JOIN) {
            joinType = JoinOperator.LEFT_OUTER_JOIN;
            joinPred = new BinaryPredicateOperator(BinaryType.EQ, outerKey, innerKey);
            groupExpr = new GroupExpression(
                    new LogicalJoinOperator(joinType, joinPred), Lists.newArrayList(outerGroup, innerGroup));
        } else {
            joinType = JoinOperator.RIGHT_OUTER_JOIN;
            joinPred = new BinaryPredicateOperator(BinaryType.EQ, innerKey, outerKey);
            groupExpr = new GroupExpression(
                    new LogicalJoinOperator(joinType, joinPred), Lists.newArrayList(innerGroup, outerGroup));
        }
        groupExpr.setGroup(new Group(2));

        final var ctx = new ExpressionContext(groupExpr);

        // WHEN
        new StatisticsCalculator(ctx, columnRefFactory, optimizerContext).estimatorStats();
        final var valStat = ctx.getStatistics().getColumnStatistic(innerVal);

        // THEN — null fraction should be modest (driven by selectivity, not by the 15% null fraction)
        Assertions.assertTrue(valStat.getNullsFraction() < staleOuterKeyNullFraction);
    }

    /**
     * Selectivity path: When outer has MORE rows than inner and all stats are known,
     * the inner-side null fraction should reflect the unmatched-row gap.
     */
    @Test
    public void testLeftJoinKnownStatsWithUnmatchedRows() {
        // GIVEN
        final var outerKey = columnRefFactory.create("outer_key", Type.BIGINT, true);
        final var innerKey = columnRefFactory.create("inner_key", Type.BIGINT, true);
        final var innerVal = columnRefFactory.create("inner_val", Type.BIGINT, true);

        final var outerBuilder = Statistics.builder();
        outerBuilder.setOutputRowCount(1000);
        outerBuilder.addColumnStatistics(ImmutableMap.of(
                outerKey, new ColumnStatistic(1, 1000, 0, 8, 500)));
        final var outerGroup = new Group(0);
        outerGroup.setStatistics(outerBuilder.build());
        outerGroup.setLogicalProperty(new LogicalProperty(new ColumnRefSet(Lists.newArrayList(outerKey))));

        final var innerBuilder = Statistics.builder();
        innerBuilder.setOutputRowCount(200);
        innerBuilder.addColumnStatistics(ImmutableMap.of(
                innerKey, new ColumnStatistic(1, 500, 0, 8, 200),
                innerVal, new ColumnStatistic(0, 100, 0.0, 8, 50)));
        final var innerGroup = new Group(1);
        innerGroup.setStatistics(innerBuilder.build());
        innerGroup.setLogicalProperty(new LogicalProperty(new ColumnRefSet(Lists.newArrayList(innerKey, innerVal))));

        final var joinPred = new BinaryPredicateOperator(BinaryType.EQ, outerKey, innerKey);
        final var joinOp = new LogicalJoinOperator(JoinOperator.LEFT_OUTER_JOIN, joinPred);
        final var groupExpr = new GroupExpression(joinOp, Lists.newArrayList(outerGroup, innerGroup));
        groupExpr.setGroup(new Group(2));

        final var ctx = new ExpressionContext(groupExpr);

        // WHEN
        new StatisticsCalculator(ctx, columnRefFactory, optimizerContext).estimatorStats();
        final var valStat = ctx.getStatistics().getColumnStatistic(innerVal);

        // THEN — inner-side null fraction should be positive (some outer rows unmatched)
        Assertions.assertTrue(valStat.getNullsFraction() > 0,
                "Inner-side column should have non-zero null fraction due to unmatched outer rows");
    }

    /**
     * Unknown stats fallback path: When inner-side join key has UNKNOWN stats,
     * innerRowCount defaults to max(left, right), making selectivity-based null count = 0.
     * The fallback should use the outer-side key null fraction instead.
     */
    @ParameterizedTest
    @EnumSource(value = OuterJoin.class)
    public void testOuterJoinUnknownStatsUsesNullKeyFallback(OuterJoin outerJoin) {
        // GIVEN
        final var outerKey = columnRefFactory.create("outer_key", Type.BIGINT, true);
        final var outerCol = columnRefFactory.create("outer_col", Type.BIGINT, true);
        final var innerKey = columnRefFactory.create("inner_key", Type.BIGINT, true);
        final var innerVal = columnRefFactory.create("inner_val", Type.BIGINT, true);

        // Outer side (preserved): 1000 rows, high null fraction on join key
        final double outerKeyNullFraction = 0.90;
        final var outerBuilder = Statistics.builder();
        outerBuilder.setOutputRowCount(1000);
        outerBuilder.addColumnStatistics(ImmutableMap.of(
                outerKey, new ColumnStatistic(1, 1000, outerKeyNullFraction, 8, 500),
                outerCol, new ColumnStatistic(0, 100, 0, 8, 100)));
        final var outerGroup = new Group(0);
        outerGroup.setStatistics(outerBuilder.build());
        outerGroup.setLogicalProperty(new LogicalProperty(
                new ColumnRefSet(Lists.newArrayList(outerKey, outerCol))));

        // Inner side: 500 rows, UNKNOWN stats on the join key
        final var innerBuilder = Statistics.builder();
        innerBuilder.setOutputRowCount(500);
        innerBuilder.addColumnStatistics(ImmutableMap.of(
                innerKey, ColumnStatistic.unknown(),
                innerVal, new ColumnStatistic(0, 100, 0.001, 8, 50)));
        final var innerGroup = new Group(1);
        innerGroup.setStatistics(innerBuilder.build());
        innerGroup.setLogicalProperty(new LogicalProperty(
                new ColumnRefSet(Lists.newArrayList(innerKey, innerVal))));

        JoinOperator joinType;
        BinaryPredicateOperator joinPred;
        GroupExpression groupExpr;
        if (outerJoin == OuterJoin.LEFT_OUTER_JOIN) {
            joinType = JoinOperator.LEFT_OUTER_JOIN;
            joinPred = new BinaryPredicateOperator(BinaryType.EQ, outerKey, innerKey);
            groupExpr = new GroupExpression(
                    new LogicalJoinOperator(joinType, joinPred), Lists.newArrayList(outerGroup, innerGroup));
        } else {
            joinType = JoinOperator.RIGHT_OUTER_JOIN;
            joinPred = new BinaryPredicateOperator(BinaryType.EQ, innerKey, outerKey);
            groupExpr = new GroupExpression(
                    new LogicalJoinOperator(joinType, joinPred), Lists.newArrayList(innerGroup, outerGroup));
        }
        groupExpr.setGroup(new Group(2));

        final var ctx = new ExpressionContext(groupExpr);

        // WHEN
        new StatisticsCalculator(ctx, columnRefFactory, optimizerContext).estimatorStats();
        final var innerValStat = ctx.getStatistics().getColumnStatistic(innerVal);

        // THEN — inner-side null fraction should reflect the outer key's null fraction
        Assertions.assertTrue(innerValStat.getNullsFraction() >= outerKeyNullFraction - 0.01,
                "With unknown stats, inner-side null fraction (" + innerValStat.getNullsFraction()
                        + ") should reflect outer key null fraction (" + outerKeyNullFraction
                        + ") for " + outerJoin);
    }

    /**
     * Unknown stats fallback path: FULL OUTER JOIN where one side has UNKNOWN key stats.
     * Both sides' non-join columns should get elevated null fractions.
     */
    @Test
    public void testFullOuterJoinUnknownStatsUsesNullKeyFallback() {
        // GIVEN
        final var leftKey = columnRefFactory.create("left_key", Type.BIGINT, true);
        final var leftVal = columnRefFactory.create("left_val", Type.BIGINT, true);
        final var rightKey = columnRefFactory.create("right_key", Type.BIGINT, true);
        final var rightVal = columnRefFactory.create("right_val", Type.BIGINT, true);

        // Left: 1000 rows, 80% null fraction on key
        final double leftKeyNullFraction = 0.80;
        final var leftBuilder = Statistics.builder();
        leftBuilder.setOutputRowCount(1000);
        leftBuilder.addColumnStatistics(ImmutableMap.of(
                leftKey, new ColumnStatistic(1, 1000, leftKeyNullFraction, 8, 200),
                leftVal, new ColumnStatistic(0, 100, 0.01, 8, 50)));
        final var leftGroup = new Group(0);
        leftGroup.setStatistics(leftBuilder.build());
        leftGroup.setLogicalProperty(new LogicalProperty(new ColumnRefSet(Lists.newArrayList(leftKey, leftVal))));

        // Right: 500 rows, UNKNOWN stats on key
        final var rightBuilder = Statistics.builder();
        rightBuilder.setOutputRowCount(500);
        rightBuilder.addColumnStatistics(ImmutableMap.of(
                rightKey, ColumnStatistic.unknown(),
                rightVal, new ColumnStatistic(0, 100, 0.02, 8, 30)));
        final var rightGroup = new Group(1);
        rightGroup.setStatistics(rightBuilder.build());
        rightGroup.setLogicalProperty(new LogicalProperty(new ColumnRefSet(Lists.newArrayList(rightKey, rightVal))));

        final var joinPred = new BinaryPredicateOperator(BinaryType.EQ, leftKey, rightKey);
        final var joinOp = new LogicalJoinOperator(JoinOperator.FULL_OUTER_JOIN, joinPred);
        final var groupExpr = new GroupExpression(joinOp, Lists.newArrayList(leftGroup, rightGroup));
        groupExpr.setGroup(new Group(2));

        final var ctx = new ExpressionContext(groupExpr);

        // WHEN
        new StatisticsCalculator(ctx, columnRefFactory, optimizerContext).estimatorStats();
        final var rightValStat = ctx.getStatistics().getColumnStatistic(rightVal);

        // THEN — right side is nullable from left's perspective, and left key has 80% nulls
        // With unknown stats fallback, the right-side null fraction should reflect the left key's null fraction
        Assertions.assertTrue(rightValStat.getNullsFraction() >= leftKeyNullFraction - 0.05);
    }

    @Test
    public void testUnpartitionedRowNumberStatistics() {
        ColumnRefOperator pk = columnRefFactory.create("pk", Type.BIGINT, false);
        ColumnRefOperator rn = columnRefFactory.create("rn", Type.BIGINT, false);
        CallOperator rowNumber = new CallOperator(FunctionSet.ROW_NUMBER, Type.BIGINT, Lists.newArrayList());

        Statistics.Builder childStats = Statistics.builder();
        childStats.setOutputRowCount(1000);
        childStats.addColumnStatistic(pk, ColumnStatistic.builder()
                .setMinValue(1).setMaxValue(100).setDistinctValuesCount(100).setNullsFraction(0).build());
        Group childGroup = new Group(0);
        childGroup.setStatistics(childStats.build());

        LogicalWindowOperator windowOperator = new LogicalWindowOperator.Builder()
                .setWindowCall(ImmutableMap.of(rn, rowNumber))
                .build();
        GroupExpression groupExpression = new GroupExpression(windowOperator, Lists.newArrayList(childGroup));
        groupExpression.setGroup(new Group(1));
        ExpressionContext expressionContext = new ExpressionContext(groupExpression);
        new StatisticsCalculator(expressionContext, columnRefFactory, optimizerContext).estimatorStats();

        ColumnStatistic rowNumberStatistic = expressionContext.getStatistics().getColumnStatistic(rn);
        Assertions.assertFalse(rowNumberStatistic.isUnknown());
        Assertions.assertEquals(1, rowNumberStatistic.getMinValue(), 0.001);
        Assertions.assertEquals(1000, rowNumberStatistic.getMaxValue(), 0.001);
        Assertions.assertEquals(1000, rowNumberStatistic.getDistinctValuesCount(), 0.001);
        Assertions.assertEquals(0, rowNumberStatistic.getNullsFraction(), 0.001);
    }

    @Test
    public void testPartitionedRowNumberStatistics() {
        ColumnRefOperator pk = columnRefFactory.create("pk", Type.BIGINT, false);
        ColumnRefOperator rn = columnRefFactory.create("rn", Type.BIGINT, false);
        CallOperator rowNumber = new CallOperator(FunctionSet.ROW_NUMBER, Type.BIGINT, Lists.newArrayList());

        Statistics.Builder childStats = Statistics.builder();
        childStats.setOutputRowCount(1000);
        childStats.addColumnStatistic(pk, ColumnStatistic.builder()
                .setMinValue(1).setMaxValue(100).setDistinctValuesCount(100).setNullsFraction(0).build());
        Group childGroup = new Group(0);
        childGroup.setStatistics(childStats.build());

        LogicalWindowOperator windowOperator = new LogicalWindowOperator.Builder()
                .setWindowCall(ImmutableMap.of(rn, rowNumber))
                .setPartitionExpressions(Lists.newArrayList(pk))
                .build();
        GroupExpression groupExpression = new GroupExpression(windowOperator, Lists.newArrayList(childGroup));
        groupExpression.setGroup(new Group(1));
        ExpressionContext expressionContext = new ExpressionContext(groupExpression);
        new StatisticsCalculator(expressionContext, columnRefFactory, optimizerContext).estimatorStats();

        ColumnStatistic rowNumberStatistic = expressionContext.getStatistics().getColumnStatistic(rn);
        Assertions.assertFalse(rowNumberStatistic.isUnknown());
        Assertions.assertEquals(1, rowNumberStatistic.getMinValue(), 0.001);
        Assertions.assertEquals(10, rowNumberStatistic.getMaxValue(), 0.001);
        Assertions.assertEquals(10, rowNumberStatistic.getDistinctValuesCount(), 0.001);
        Assertions.assertEquals(0, rowNumberStatistic.getNullsFraction(), 0.001);
    }

    @Test
    public void testPartitionedRowNumberStatisticsWithDuplicateKeys() {
        ColumnRefOperator pk = columnRefFactory.create("pk", Type.BIGINT, false);
        ColumnRefOperator rn = columnRefFactory.create("rn", Type.BIGINT, false);
        CallOperator rowNumber = new CallOperator(FunctionSet.ROW_NUMBER, Type.BIGINT, Lists.newArrayList());

        Statistics.Builder childStats = Statistics.builder();
        childStats.setOutputRowCount(1000);
        childStats.addColumnStatistic(pk, ColumnStatistic.builder()
                .setMinValue(1).setMaxValue(100).setDistinctValuesCount(100).setNullsFraction(0).build());
        Group childGroup = new Group(0);
        childGroup.setStatistics(childStats.build());

        // Duplicate partition keys (PARTITION BY pk, pk) must not create extra partitions, so the estimate
        // should match PARTITION BY pk instead of multiplying the group count.
        LogicalWindowOperator windowOperator = new LogicalWindowOperator.Builder()
                .setWindowCall(ImmutableMap.of(rn, rowNumber))
                .setPartitionExpressions(Lists.newArrayList(pk, pk))
                .build();
        GroupExpression groupExpression = new GroupExpression(windowOperator, Lists.newArrayList(childGroup));
        groupExpression.setGroup(new Group(1));
        ExpressionContext expressionContext = new ExpressionContext(groupExpression);
        new StatisticsCalculator(expressionContext, columnRefFactory, optimizerContext).estimatorStats();

        ColumnStatistic rowNumberStatistic = expressionContext.getStatistics().getColumnStatistic(rn);
        Assertions.assertFalse(rowNumberStatistic.isUnknown());
        Assertions.assertEquals(1, rowNumberStatistic.getMinValue(), 0.001);
        Assertions.assertEquals(10, rowNumberStatistic.getMaxValue(), 0.001);
        Assertions.assertEquals(10, rowNumberStatistic.getDistinctValuesCount(), 0.001);
        Assertions.assertEquals(0, rowNumberStatistic.getNullsFraction(), 0.001);
    }

    @Test
    public void testPartitionedRowNumberStatisticsWithUnknownPartitionStats() {
        ColumnRefOperator pk = columnRefFactory.create("pk", Type.BIGINT, false);
        ColumnRefOperator rn = columnRefFactory.create("rn", Type.BIGINT, false);
        CallOperator rowNumber = new CallOperator(FunctionSet.ROW_NUMBER, Type.BIGINT, Lists.newArrayList());

        // No statistics are provided for the partition column pk, so its ColumnStatistic is unknown.
        Statistics.Builder childStats = Statistics.builder();
        childStats.setOutputRowCount(1000);
        childStats.addColumnStatistic(pk, ColumnStatistic.unknown());
        Group childGroup = new Group(0);
        childGroup.setStatistics(childStats.build());

        LogicalWindowOperator windowOperator = new LogicalWindowOperator.Builder()
                .setWindowCall(ImmutableMap.of(rn, rowNumber))
                .setPartitionExpressions(Lists.newArrayList(pk))
                .build();
        GroupExpression groupExpression = new GroupExpression(windowOperator, Lists.newArrayList(childGroup));
        groupExpression.setGroup(new Group(1));
        ExpressionContext expressionContext = new ExpressionContext(groupExpression);
        new StatisticsCalculator(expressionContext, columnRefFactory, optimizerContext).estimatorStats();

        // Without partition statistics, the partition size and row-number NDV cannot be estimated reliably.
        ColumnStatistic rowNumberStatistic = expressionContext.getStatistics().getColumnStatistic(rn);
        Assertions.assertTrue(rowNumberStatistic.isUnknown());
    }

    @Test
    public void testPartitionedRowNumberStatisticsWithComputedPartitionExpression() {
        ColumnRefOperator pk = columnRefFactory.create("pk", Type.BIGINT, false);
        ColumnRefOperator rn = columnRefFactory.create("rn", Type.BIGINT, false);
        CallOperator rowNumber = new CallOperator(FunctionSet.ROW_NUMBER, Type.BIGINT, Lists.newArrayList());

        Statistics.Builder childStats = Statistics.builder();
        childStats.setOutputRowCount(1000);
        childStats.addColumnStatistic(pk, ColumnStatistic.builder()
                .setMinValue(1).setMaxValue(100).setDistinctValuesCount(100).setNullsFraction(0).build());
        Group childGroup = new Group(0);
        childGroup.setStatistics(childStats.build());

        LogicalWindowOperator windowOperator = new LogicalWindowOperator.Builder()
                .setWindowCall(ImmutableMap.of(rn, rowNumber))
                .setPartitionExpressions(Lists.newArrayList(new CastOperator(Type.BIGINT, pk)))
                .build();
        GroupExpression groupExpression = new GroupExpression(windowOperator, Lists.newArrayList(childGroup));
        groupExpression.setGroup(new Group(1));
        ExpressionContext expressionContext = new ExpressionContext(groupExpression);
        new StatisticsCalculator(expressionContext, columnRefFactory, optimizerContext).estimatorStats();

        ColumnStatistic rowNumberStatistic = expressionContext.getStatistics().getColumnStatistic(rn);
        Assertions.assertTrue(rowNumberStatistic.isUnknown());
    }

    @Test
    public void testPartitionedRowNumberStatisticsWithCombinedStats() {
        ColumnRefOperator pk1 = columnRefFactory.create("pk1", Type.BIGINT, false);
        ColumnRefOperator pk2 = columnRefFactory.create("pk2", Type.BIGINT, false);
        ColumnRefOperator rn = columnRefFactory.create("rn", Type.BIGINT, false);
        CallOperator rowNumber = new CallOperator(FunctionSet.ROW_NUMBER, Type.BIGINT, Lists.newArrayList());

        Statistics.Builder childStats = Statistics.builder();
        childStats.setOutputRowCount(1000);
        childStats.addColumnStatistic(pk1, ColumnStatistic.unknown());
        childStats.addColumnStatistic(pk2, ColumnStatistic.unknown());
        childStats.addMultiColumnStatistics(
                ImmutableSet.of(pk1, pk2), new MultiColumnCombinedStats(100));
        Group childGroup = new Group(0);
        childGroup.setStatistics(childStats.build());

        LogicalWindowOperator windowOperator = new LogicalWindowOperator.Builder()
                .setWindowCall(ImmutableMap.of(rn, rowNumber))
                .setPartitionExpressions(Lists.newArrayList(pk1, pk2))
                .build();
        GroupExpression groupExpression = new GroupExpression(windowOperator, Lists.newArrayList(childGroup));
        groupExpression.setGroup(new Group(1));
        ExpressionContext expressionContext = new ExpressionContext(groupExpression);
        new StatisticsCalculator(expressionContext, columnRefFactory, optimizerContext).estimatorStats();

        ColumnStatistic rowNumberStatistic = expressionContext.getStatistics().getColumnStatistic(rn);
        Assertions.assertFalse(rowNumberStatistic.isUnknown());
        Assertions.assertEquals(1, rowNumberStatistic.getMinValue(), 0.001);
        Assertions.assertEquals(10, rowNumberStatistic.getMaxValue(), 0.001);
        Assertions.assertEquals(10, rowNumberStatistic.getDistinctValuesCount(), 0.001);
        Assertions.assertEquals(0, rowNumberStatistic.getNullsFraction(), 0.001);
    }

    private static File newFolder(File root, String... subDirs) throws IOException {
        String subFolder = String.join("/", subDirs);
        File result = new File(root, subFolder);
        if (!result.mkdirs()) {
            throw new IOException("Couldn't create folders " + root);
        }
        return result;
    }
}
