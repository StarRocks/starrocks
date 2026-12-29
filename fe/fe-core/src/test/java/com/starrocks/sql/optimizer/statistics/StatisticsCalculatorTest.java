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
import com.starrocks.catalog.Column;
import com.starrocks.catalog.EsTable;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.HiveTable;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.JDBCTable;
import com.starrocks.catalog.KuduTable;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.common.FeConstants;
import com.starrocks.common.tvr.TvrTableSnapshot;
import com.starrocks.common.tvr.TvrVersionRange;
import com.starrocks.connector.CatalogConnectorMetadata;
import com.starrocks.connector.ConnectorMetadata;
import com.starrocks.connector.MockedMetadataMgr;
import com.starrocks.connector.hive.HiveMetadata;
import com.starrocks.connector.hive.HiveStorageFormat;
import com.starrocks.connector.iceberg.IcebergManifestConjuncts;
import com.starrocks.connector.informationschema.InformationSchemaMetadata;
<<<<<<< HEAD
import com.starrocks.connector.metadata.MetadataTable;
import com.starrocks.connector.metadata.MetadataTableType;
=======
import com.starrocks.connector.metadata.MetadataTableType;
import com.starrocks.connector.metadata.TableMetaMetadata;
import com.starrocks.connector.metadata.iceberg.IcebergFilesTable;
>>>>>>> 02f22cc13f3... [BugFix][RB-3279] Fix planning failure of a filtered Iceberg metadata table in unified catalog (#75767)
import com.starrocks.connector.statistics.ConnectorPartitionSummary;
import com.starrocks.connector.statistics.ConnectorTableColumnStats;
import com.starrocks.connector.unified.UnifiedMetadata;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.MetadataMgr;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.JoinOperator;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.common.StarRocksPlannerException;
import com.starrocks.sql.optimizer.ExpressionContext;
import com.starrocks.sql.optimizer.Group;
import com.starrocks.sql.optimizer.GroupExpression;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.OptimizerFactory;
import com.starrocks.sql.optimizer.UKFKConstraintsCollector;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.base.ColumnRefSet;
import com.starrocks.sql.optimizer.base.LogicalProperty;
import com.starrocks.sql.optimizer.dump.DumpInfo;
import com.starrocks.sql.optimizer.dump.MockDumpInfo;
import com.starrocks.sql.optimizer.dump.QueryDumpInfo;
import com.starrocks.sql.optimizer.operator.AggType;
import com.starrocks.sql.optimizer.operator.Operator;
import com.starrocks.sql.optimizer.operator.Projection;
import com.starrocks.sql.optimizer.operator.ScanOperatorPredicates;
import com.starrocks.sql.optimizer.operator.UKFKConstraints;
import com.starrocks.sql.optimizer.operator.logical.LogicalAggregationOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalEsScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalHiveScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalIcebergScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalJDBCScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalJoinOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalKuduScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalMetadataScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalOlapScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalProjectOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalRepeatOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalUnionOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalValuesOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalWindowOperator;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.CollectionElementOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.operator.scalar.SubfieldOperator;
import com.starrocks.sql.optimizer.rewrite.OptOlapPartitionPruner;
import com.starrocks.sql.optimizer.rule.transformation.DeriveRangeJoinPredicateRule;
import com.starrocks.sql.plan.ConnectorPlanTestBase;
import com.starrocks.statistic.StatisticUtils;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.type.ArrayType;
import com.starrocks.type.DateType;
import com.starrocks.type.FloatType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.StringType;
import com.starrocks.type.StructField;
import com.starrocks.type.StructType;
import com.starrocks.type.Type;
import com.starrocks.type.VarcharType;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.io.File;
import java.io.IOException;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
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
        ColumnRefOperator v1 = columnRefFactory.create("v1", IntegerType.INT, true);
        ColumnRefOperator v2 = columnRefFactory.create("v2", IntegerType.INT, true);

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

    // The columns of one scan form no more groups than the scan has rows, however many times a join repeats them
    @Test
    public void testGroupByCappedAtScanOutputRows() {
        ColumnRefOperator a1 = columnRefFactory.create("a1", IntegerType.INT, true);
        ColumnRefOperator a2 = columnRefFactory.create("a2", IntegerType.INT, true);
        ColumnRefOperator b1 = columnRefFactory.create("b1", IntegerType.INT, true);
        ColumnRefOperator b2 = columnRefFactory.create("b2", IntegerType.INT, true);
        ColumnRefOperator other = columnRefFactory.create("other", IntegerType.INT, true);
        ColumnRefOperator unknown = columnRefFactory.create("unknown", IntegerType.INT, true);
        ColumnStatistic ndv1000 = new ColumnStatistic(0, 10000, 0, 4, 1000);
        Statistics input = Statistics.builder()
                .setOutputRowCount(1e9)
                .addColumnStatistics(ImmutableMap.of(a1, ndv1000, a2, ndv1000, b1, ndv1000, b2, ndv1000))
                .addColumnStatistic(other, new ColumnStatistic(0, 1, 0, 4, 2))
                .addColumnStatistic(unknown, ColumnStatistic.unknown())
                .addScanOutputRows(Map.of(new ColumnRefSet(List.of(a1, a2)), 2000.0,
                        new ColumnRefSet(List.of(b1, b2)), 10.0))
                .build();

        // one more group than the scan has rows, for the NULLs an outer join adds
        Assertions.assertEquals(2001, groupByRows(input, a1, a2), 0.001);
        // scans are independent of each other, and so is a column no scan outputs
        Assertions.assertEquals(2001 * 11, groupByRows(input, a1, a2, b1, b2), 0.001);
        Assertions.assertEquals(2001 * 2, groupByRows(input, a1, a2, other), 0.001);
        // nothing to bound: a single column, or a column with unknown statistics no scan outputs
        Assertions.assertEquals(1000, groupByRows(input, a1), 0.001);

        SessionVariable sessionVariable = ConnectContext.get().getSessionVariable();
        double unknownRows = groupByRows(input, a1, a2, unknown);
        try {
            sessionVariable.setUseScanRowsGroupByEstimate(false);
            Assertions.assertEquals(unknownRows, groupByRows(input, a1, a2, unknown), 0.001);
            Assertions.assertTrue(groupByRows(input, a1, a2) > 100_000);
        } finally {
            sessionVariable.setUseScanRowsGroupByEstimate(true);
        }
    }

    // DISTINCT a, b above GROUP BY CUBE(a, b): each grouping set forms its own combinations out of the scan's rows
    @Test
    public void testScanOutputRowsAboveRepeat() {
        ColumnRefOperator a = columnRefFactory.create("a", IntegerType.INT, true);
        ColumnRefOperator b = columnRefFactory.create("b", IntegerType.INT, true);
        ColumnRefOperator groupingId = columnRefFactory.create("GROUPING_ID", IntegerType.BIGINT, false);
        ColumnStatistic unique = new ColumnStatistic(0, 1000, 0, 4, 1000);
        Group childGroup = new Group(0);
        childGroup.setStatistics(Statistics.builder().setOutputRowCount(1000)
                .addColumnStatistics(ImmutableMap.of(a, unique, b, unique))
                .addScanOutputRows(Map.of(new ColumnRefSet(List.of(a, b)), 1000.0))
                .build());

        LogicalRepeatOperator repeat = new LogicalRepeatOperator(List.of(groupingId),
                List.of(List.of(), List.of(a), List.of(b), List.of(a, b)), List.of(List.of(0L, 1L, 2L, 3L)), Map.of());
        GroupExpression groupExpression = new GroupExpression(repeat, Lists.newArrayList(childGroup));
        groupExpression.setGroup(new Group(1));
        ExpressionContext expressionContext = new ExpressionContext(groupExpression);
        new StatisticsCalculator(expressionContext, columnRefFactory, optimizerContext).estimatorStats();

        Assertions.assertEquals(4000, groupByRows(expressionContext.getStatistics(), a, b), 0.001);
    }

    // A connector without a row count reports the default one, which must not cap a GROUP BY above a join
    @Test
    public void testNoScanOutputRowsForDefaultRowCount() throws Exception {
        ColumnRefOperator ref = columnRefFactory.create("a", IntegerType.INT, true);
        JDBCTable defaultTable = jdbcTable("t_default");
        JDBCTable smallTable = jdbcTable("t_small");
        new MockUp<MetadataMgr>() {
            @Mock
            public Statistics getTableStatistics(OptimizerContext session, String catalogName, Table table,
                                                 Map<ColumnRefOperator, Column> columns, List<PartitionKey> partitionKeys,
                                                 ScalarOperator predicate) {
                long rows = "t_default".equals(table.getName()) ? Config.default_statistics_output_row_count : 100;
                return Statistics.builder().setOutputRowCount(rows)
                        .addColumnStatistic(ref, ColumnStatistic.unknown()).build();
            }
        };
        new MockUp<StatisticsCalcUtils>() {
            @Mock
            public Statistics.Builder estimateScanColumns(Table table,
                                                          Map<ColumnRefOperator, Column> colRefToColumnMetaMap,
                                                          OptimizerContext ctx) {
                return Statistics.builder();
            }
        };
        Assertions.assertTrue(scanOutputRows(defaultTable, ref).isEmpty());
        Assertions.assertEquals(List.of(100.0), List.copyOf(scanOutputRows(smallTable, ref).values()));
    }

    private Map<ColumnRefSet, Double> scanOutputRows(JDBCTable table, ColumnRefOperator ref) {
        Column column = new Column("a", IntegerType.INT);
        LogicalJDBCScanOperator scan = new LogicalJDBCScanOperator(table, Map.of(ref, column), Map.of(column, ref),
                Operator.DEFAULT_LIMIT, null, null);
        GroupExpression groupExpression = new GroupExpression(scan, Lists.newArrayList());
        groupExpression.setGroup(new Group(0));
        ExpressionContext expressionContext = new ExpressionContext(groupExpression);
        new StatisticsCalculator(expressionContext, columnRefFactory, optimizerContext).estimatorStats();
        return expressionContext.getStatistics().getScanOutputRows();
    }

    private static JDBCTable jdbcTable(String name) throws Exception {
        Column column = new Column("a", IntegerType.INT);
        return new JDBCTable(1, name, List.of(column), Map.of("user", "user", "password", "password",
                "jdbc_uri", "jdbc:mysql://localhost:3306/db", "driver_url", "driver_url", "checksum", "checksum",
                "driver_class", "driver_class"));
    }

    private static double groupByRows(Statistics input, ColumnRefOperator... groupBys) {
        return StatisticsCalculator.computeGroupByStatistics(Lists.newArrayList(groupBys), input, new HashMap<>());
    }

    @Test
    public void testLogicalUnion() throws Exception {
        // child 1 output column
        ColumnRefOperator v1 = columnRefFactory.create("v1", IntegerType.INT, true);
        ColumnRefOperator v2 = columnRefFactory.create("v2", IntegerType.INT, true);
        // child 2 output column
        ColumnRefOperator v3 = columnRefFactory.create("v3", IntegerType.INT, true);
        ColumnRefOperator v4 = columnRefFactory.create("v4", IntegerType.INT, true);
        // union node output column
        ColumnRefOperator v5 = columnRefFactory.create("v3", IntegerType.INT, true);
        ColumnRefOperator v6 = columnRefFactory.create("v4", IntegerType.INT, true);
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
            partition.getDefaultPhysicalPartition().getLatestBaseIndex().setRowCount(1000);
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
                    ((OlapTable) table).getBaseIndexMetaId(),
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

    /**
     * Operator level test for both call sites that ask the statistics storage for a subfield path: the projection of a
     * scan operator, and a LogicalProject on top of a scan. A query reaches the first one, see
     * {@link #testQueryWithSubfieldOfArrayElement()}, but not the second one, because the project is merged into the
     * scan projection before statistics are estimated. That branch is therefore covered by a hand built operator tree.
     */
    @Test
    public void testSkipStatisticsForSubfieldOfArrayElement() {
        GlobalStateMgr globalStateMgr = connectContext.getGlobalStateMgr();
        OlapTable table = (OlapTable) globalStateMgr.getLocalMetastore().getDb("statistics_test")
                .getTable("test_all_type");
        List<Long> partitionIds = table.getPartitions().stream()
                .mapToLong(Partition::getId).boxed().collect(Collectors.toList());

        Type structType = new StructType(
                new ArrayList<>(List.of(new StructField("bucket_id", IntegerType.INT))));
        Type arrayType = new ArrayType(structType);
        Column arrayColumn = new Column("bucket_array", arrayType, true);
        ColumnRefOperator arrayRef = columnRefFactory.create("bucket_array", arrayType, true);
        ColumnRefOperator outputRef = columnRefFactory.create("bucket_id", IntegerType.INT, true);
        CollectionElementOperator arrayElement = new CollectionElementOperator(
                structType, arrayRef, ConstantOperator.createInt(1), false);
        SubfieldOperator subfield = new SubfieldOperator(
                arrayElement, IntegerType.INT, List.of("bucket_id"));

        LogicalOlapScanOperator scanOperator = new LogicalOlapScanOperator(table,
                ImmutableMap.of(arrayRef, arrayColumn),
                ImmutableMap.of(arrayColumn, arrayRef),
                null, -1, null,
                table.getBaseIndexMetaId(),
                partitionIds,
                null,
                false,
                Lists.newArrayList(),
                Lists.newArrayList(),
                Lists.newArrayList(),
                false);
        scanOperator.setProjection(new Projection(ImmutableMap.of(outputRef, subfield)));

        List<String> requestedColumns = new ArrayList<>();
        StatisticStorage originalStorage = globalStateMgr.getStatisticStorage();
        globalStateMgr.setStatisticStorage(new EmptyStatisticStorage() {
            @Override
            public List<ColumnStatistic> getColumnStatistics(Table table, List<String> columns) {
                requestedColumns.addAll(columns);
                return super.getColumnStatistics(table, columns);
            }
        });
        try {
            GroupExpression groupExpression = new GroupExpression(scanOperator, Lists.newArrayList());
            groupExpression.setGroup(new Group(0));
            ExpressionContext expressionContext = new ExpressionContext(groupExpression);

            new StatisticsCalculator(expressionContext, columnRefFactory, optimizerContext).estimatorStats();

            // the array column itself has no collectable statistics, so only the subfield path could be requested,
            // and a path rooted at the array element must not be
            Assertions.assertFalse(requestedColumns.stream().anyMatch(column -> column.contains(",")),
                    requestedColumns.toString());
            Assertions.assertTrue(expressionContext.getStatistics().getColumnStatistic(outputRef).isUnknown());

            requestedColumns.clear();
            scanOperator.setProjection(null);
            OptExpression scanExpression = OptExpression.create(scanOperator);
            scanExpression.setStatistics(Statistics.builder()
                    .setOutputRowCount(100)
                    .addColumnStatistic(arrayRef, ColumnStatistic.unknown())
                    .build());
            OptExpression projectExpression = OptExpression.create(
                    new LogicalProjectOperator(ImmutableMap.of(outputRef, subfield)), scanExpression);
            ExpressionContext projectContext = new ExpressionContext(projectExpression);

            new StatisticsCalculator(projectContext, columnRefFactory, optimizerContext).estimatorStats();

            Assertions.assertTrue(requestedColumns.isEmpty());
            Assertions.assertTrue(projectContext.getStatistics().getColumnStatistic(outputRef).isUnknown());
        } finally {
            globalStateMgr.setStatisticStorage(originalStorage);
        }
    }

    @Test
    public void testStatisticsForDirectSubfield() {
        GlobalStateMgr globalStateMgr = connectContext.getGlobalStateMgr();
        OlapTable table = (OlapTable) globalStateMgr.getLocalMetastore().getDb("statistics_test")
                .getTable("test_all_type");
        List<Long> partitionIds = table.getPartitions().stream()
                .mapToLong(Partition::getId).boxed().collect(Collectors.toList());

        Type structType = new StructType(
                new ArrayList<>(List.of(new StructField("bucket_id", IntegerType.INT))));
        Column structColumn = new Column("bucket_struct", structType, true);
        ColumnRefOperator structRef = columnRefFactory.create("bucket_struct", structType, true);
        ColumnRefOperator outputRef = columnRefFactory.create("bucket_id", IntegerType.INT, true);
        SubfieldOperator subfield = new SubfieldOperator(
                structRef, IntegerType.INT, List.of("bucket_id"));

        LogicalOlapScanOperator scanOperator = new LogicalOlapScanOperator(table,
                ImmutableMap.of(structRef, structColumn),
                ImmutableMap.of(structColumn, structRef),
                null, -1, null,
                table.getBaseIndexMetaId(),
                partitionIds,
                null,
                false,
                Lists.newArrayList(),
                Lists.newArrayList(),
                Lists.newArrayList(),
                false);
        scanOperator.setProjection(new Projection(ImmutableMap.of(outputRef, subfield)));

        ColumnStatistic expected = new ColumnStatistic(1, 10, 0, 8, 5);
        StatisticStorage originalStorage = globalStateMgr.getStatisticStorage();
        globalStateMgr.setStatisticStorage(new EmptyStatisticStorage() {
            @Override
            public List<ColumnStatistic> getColumnStatistics(Table table, List<String> columns) {
                if (columns.equals(List.of("bucket_struct.bucket_id"))) {
                    return List.of(expected);
                }
                return super.getColumnStatistics(table, columns);
            }
        });
        try {
            GroupExpression groupExpression = new GroupExpression(scanOperator, Lists.newArrayList());
            groupExpression.setGroup(new Group(0));
            ExpressionContext expressionContext = new ExpressionContext(groupExpression);

            new StatisticsCalculator(expressionContext, columnRefFactory, optimizerContext).estimatorStats();

            ColumnStatistic actual = expressionContext.getStatistics().getColumnStatistic(outputRef);
            Assertions.assertFalse(actual.isUnknown());
            Assertions.assertEquals(expected.getMinValue(), actual.getMinValue());
            Assertions.assertEquals(expected.getMaxValue(), actual.getMaxValue());
            Assertions.assertEquals(expected.getDistinctValuesCount(), actual.getDistinctValuesCount());
        } finally {
            globalStateMgr.setStatisticStorage(originalStorage);
        }
    }

    // A unified catalog has no connector for a metadata table (t$history, t$partitions), so estimating its scan must
    // not ask the catalog whether ANALYZE statistics describe it.
    @Test
    public void testMetadataTableScanInUnifiedCatalog() {
        ConnectorMetadata unified = new CatalogConnectorMetadata(
                new UnifiedMetadata(ImmutableMap.of(Table.TableType.HIVE, Mockito.mock(HiveMetadata.class))),
                new InformationSchemaMetadata("unified_catalog"), null);
        ((MockedMetadataMgr) connectContext.getGlobalStateMgr().getMetadataMgr())
                .registerMockedMetadata("unified_catalog", unified);

        Type structType = new StructType(new ArrayList<>(List.of(new StructField("k1", IntegerType.INT))));
        Column idColumn = new Column("parent_id", IntegerType.BIGINT, true);
        Column structColumn = new Column("partition_value", structType, true);
        MetadataTable table = new MetadataTable("unified_catalog", 1, "metadata_table", Table.TableType.METADATA,
                List.of(idColumn, structColumn), "db", "t", MetadataTableType.PARTITIONS);
        ColumnRefOperator idRef = columnRefFactory.create("parent_id", IntegerType.BIGINT, true);
        ColumnRefOperator structRef = columnRefFactory.create("partition_value", structType, true);
        ColumnRefOperator outputRef = columnRefFactory.create("k1", IntegerType.INT, true);
        SubfieldOperator subfield = new SubfieldOperator(structRef, IntegerType.INT, List.of("k1"));

        List<ScalarOperator> predicates = List.of(
                new IsNullPredicateOperator(true, idRef),
                new BinaryPredicateOperator(BinaryType.EQ, subfield, ConstantOperator.createInt(1)));
        for (ScalarOperator predicate : predicates) {
            LogicalMetadataScanOperator scan = new LogicalMetadataScanOperator(table,
                    ImmutableMap.of(idRef, idColumn, structRef, structColumn),
                    ImmutableMap.of(idColumn, idRef, structColumn, structRef), -1, predicate);
            scan.setProjection(new Projection(ImmutableMap.of(outputRef, subfield)));
            GroupExpression groupExpression = new GroupExpression(scan, Lists.newArrayList());
            groupExpression.setGroup(new Group(0));
            ExpressionContext expressionContext = new ExpressionContext(groupExpression);

            new StatisticsCalculator(expressionContext, columnRefFactory, optimizerContext).estimatorStats();

            Assertions.assertTrue(expressionContext.getStatistics().getColumnStatistic(outputRef).isUnknown());
        }
    }

    /**
     * Query level regression test for the same bug. `ass[1].a` reaches the optimizer as a SubfieldOperator whose root
     * is an expression instead of a table column, so before the fix the scan asked the statistics storage for the path
     * `3: ass,1.a`, which no table column can ever match.
     * <p>
     * The statistics storage below reproduces what production then does with such a path: the loader behind
     * CachedStatisticStorage resolves every requested path with StatisticUtils#getQueryStatisticsColumnType, which
     * rejects an unknown root column, and CachedStatisticStorage falls back to unknown statistics for the whole
     * requested batch. Since one scan requests all of its subfield paths in a single batch, the unsupported path also
     * throws away the statistics of the valid `st1.s1` path selected by the same query. That is the user visible
     * impact: a repeated failing statistics lookup plus worse cost estimates for the other columns of the projection.
     */
    @Test
    public void testQueryWithSubfieldOfArrayElement() throws Exception {
        starRocksAssert.withTable("CREATE TABLE `test_subfield_statistics` (\n" +
                "  `v1` bigint NULL,\n" +
                "  `st1` struct<s1 int, s2 int> NULL,\n" +
                "  `ass` array<struct<a int, b int>> NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`v1`)\n" +
                "DISTRIBUTED BY HASH(`v1`) BUCKETS 3\n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\"\n" +
                ");");

        ColumnStatistic structSubfieldStatistic = new ColumnStatistic(1, 10, 0, 4, 5);
        List<String> requestedColumns = new ArrayList<>();
        List<String> rejectedRequests = new ArrayList<>();
        GlobalStateMgr globalStateMgr = connectContext.getGlobalStateMgr();
        StatisticStorage originalStorage = globalStateMgr.getStatisticStorage();
        // the test table has no data, keep the scan instead of letting PruneEmptyScanRule replace it with values
        boolean originalPruneEmptyOutputScan = FeConstants.enablePruneEmptyOutputScan;
        FeConstants.enablePruneEmptyOutputScan = false;
        globalStateMgr.setStatisticStorage(new EmptyStatisticStorage() {
            @Override
            public List<ColumnStatistic> getColumnStatistics(Table table, List<String> columns) {
                requestedColumns.addAll(columns);
                try {
                    columns.forEach(column -> StatisticUtils.getQueryStatisticsColumnType(table, column));
                } catch (SemanticException e) {
                    rejectedRequests.add(columns.toString());
                    return super.getColumnStatistics(table, columns);
                }
                return columns.stream()
                        .map(column -> "st1.s1".equals(column) ? structSubfieldStatistic : ColumnStatistic.unknown())
                        .collect(Collectors.toList());
            }
        });
        try {
            String plan = UtFrameUtils.getPlanAndFragment(connectContext,
                            "select ass[1].a, st1.s1, " +
                                    "cast(parse_json('{\"k\": 45}') as struct<k varchar>).k " +
                                    "from test_subfield_statistics")
                    .second.getExplainString(TExplainLevel.COSTS);

            Assertions.assertTrue(rejectedRequests.isEmpty(),
                    "unsupported statistics path requested: " + rejectedRequests);
            Assertions.assertTrue(requestedColumns.contains("st1.s1"),
                    "statistics of the supported subfield path were not requested: " + requestedColumns);
            Assertions.assertTrue(plan.contains("-->[1.0, 10.0, 0.0, 4.0, 5.0] ESTIMATE"), plan);
        } finally {
            FeConstants.enablePruneEmptyOutputScan = originalPruneEmptyOutputScan;
            globalStateMgr.setStatisticStorage(originalStorage);
            starRocksAssert.dropTable("test_subfield_statistics");
        }
    }

    private static HiveTable hiveStructTable() {
        List<Column> columns = new ArrayList<>();
        columns.add(new Column("s", new StructType(new ArrayList<>(List.of(new StructField("n", IntegerType.BIGINT)))),
                true));
        columns.add(new Column("id", IntegerType.INT, true));
        List<String> dataColumnNames = columns.stream().map(Column::getName).collect(Collectors.toList());
        return new HiveTable(91001L, "subfield_stats_t", columns, "test_resource", "subfield_stats_catalog",
                "test_db", "subfield_stats_t", "hdfs://path", "", 0L, new ArrayList<>(), dataColumnNames,
                new HashMap<>(), new HashMap<>(), HiveStorageFormat.PARQUET, HiveTable.HiveTableType.EXTERNAL_TABLE);
    }

    private static StatisticStorage installHiveStructStatsMock(ColumnStatistic pathStatistic) {
        new MockUp<MetadataMgr>() {
            @Mock
            public Statistics getTableStatistics(OptimizerContext session, String catalogName, Table table,
                                                 Map<ColumnRefOperator, Column> columns,
                                                 List<PartitionKey> partitionKeys, ScalarOperator predicate,
                                                 long limit, TvrVersionRange version) {
                Statistics.Builder builder = Statistics.builder().setOutputRowCount(1_000_000)
                        .setStatsSource(Statistics.StatsSource.ANALYZE);
                columns.forEach((ref, column) -> builder.addColumnStatistic(ref,
                        column.getName().equals("s")
                                ? new ColumnStatistic(0, 1_000_000, 0.5, 8, 1000)
                                : new ColumnStatistic(0, 1_000_000, 0.0, 4, 1_000_000)));
                return builder.build();
            }
        };
        GlobalStateMgr globalStateMgr = connectContext.getGlobalStateMgr();
        StatisticStorage originalStorage = globalStateMgr.getStatisticStorage();
        globalStateMgr.setStatisticStorage(new EmptyStatisticStorage() {
            @Override
            public List<ConnectorTableColumnStats> getConnectorTableStatistics(Table table, List<String> columns,
                                                                               boolean queryTriggerAnalyzeEnabled) {
                return columns.stream().map(column -> new ConnectorTableColumnStats(
                                "s.n".equals(column) ? pathStatistic : ColumnStatistic.unknown(), 1_000_000L, "t"))
                        .collect(Collectors.toList());
            }
        });
        return originalStorage;
    }

    private static LogicalHiveScanOperator hiveStructScan(HiveTable table, ColumnRefOperator structRef,
                                                          ScalarOperator predicate) {
        Map<ColumnRefOperator, Column> refToColumn = Maps.newHashMap();
        Map<Column, ColumnRefOperator> columnToRef = Maps.newHashMap();
        Column structColumn = table.getColumn("s");
        Column idColumn = table.getColumn("id");
        ColumnRefOperator idRef = new ColumnRefOperator(2, idColumn.getType(), "id", true);
        refToColumn.put(structRef, structColumn);
        refToColumn.put(idRef, idColumn);
        columnToRef.put(structColumn, structRef);
        columnToRef.put(idColumn, idRef);
        return new LogicalHiveScanOperator(table, refToColumn, columnToRef, -1, predicate);
    }

    private static Statistics estimateHiveStructScan(HiveTable table, ScalarOperator predicate,
                                                     ColumnStatistic pathStatistic) {
        ColumnRefOperator structRef = new ColumnRefOperator(1, table.getColumn("s").getType(), "s", true);
        LogicalHiveScanOperator scan = hiveStructScan(table, structRef, predicate);
        StatisticStorage originalStorage = installHiveStructStatsMock(pathStatistic);
        try {
            GroupExpression groupExpression = new GroupExpression(scan, Lists.newArrayList());
            groupExpression.setGroup(new Group(0));
            ExpressionContext expressionContext = new ExpressionContext(groupExpression);
            new StatisticsCalculator(expressionContext, columnRefFactory, optimizerContext).estimatorStats();
            return expressionContext.getStatistics();
        } finally {
            connectContext.getGlobalStateMgr().setStatisticStorage(originalStorage);
        }
    }

    @Test
    public void testPredicateOnMetadataTableOfUnifiedCatalog() {
        StructType partitionType = new StructType(Lists.newArrayList(new StructField("dt", IntegerType.INT)));
        Column content = new Column("content", IntegerType.INT);
        Column partition = new Column("partition", partitionType);
        Table table = new IcebergFilesTable("unified", 1, "t$files", Table.TableType.METADATA,
                List.of(content, partition), "db", "t", MetadataTableType.FILES);
        ColumnRefOperator contentRef = new ColumnRefOperator(1, IntegerType.INT, "content", true);
        ColumnRefOperator partitionRef = new ColumnRefOperator(2, partitionType, "partition", true);

        AtomicInteger asked = new AtomicInteger();
        ConnectorMetadata unified = new CatalogConnectorMetadata(
                new UnifiedMetadata(Map.of(Table.TableType.HIVE, Mockito.mock(HiveMetadata.class))) {
                    @Override
                    public boolean analyzedStatisticsDescribe(Table table, TvrVersionRange version) {
                        asked.incrementAndGet();
                        return super.analyzedStatisticsDescribe(table, version);
                    }
                }, new InformationSchemaMetadata("unified"), new TableMetaMetadata("unified", "unified"));
        new MockUp<MockedMetadataMgr>() {
            @Mock
            public Optional<ConnectorMetadata> getOptionalMetadata(String catalogName) {
                return Optional.of(unified);
            }
        };

        // the connector is not asked about a predicate without a subfield path
        ScalarOperator onColumn = new BinaryPredicateOperator(BinaryType.EQ, contentRef, ConstantOperator.createInt(0));
        // partition.dt = 1 asks it, and is estimated without ANALYZE statistics
        ScalarOperator onSubfield = new BinaryPredicateOperator(BinaryType.EQ,
                new SubfieldOperator(partitionRef, IntegerType.INT, List.of("dt")), ConstantOperator.createInt(1));
        int expectedAsked = 0;
        for (ScalarOperator predicate : List.of(onColumn, onSubfield)) {
            LogicalMetadataScanOperator scan = new LogicalMetadataScanOperator(table,
                    Map.of(contentRef, content, partitionRef, partition),
                    Map.of(content, contentRef, partition, partitionRef), -1, predicate);
            GroupExpression groupExpression = new GroupExpression(scan, Lists.newArrayList());
            groupExpression.setGroup(new Group(0));
            ExpressionContext expressionContext = new ExpressionContext(groupExpression);
            new StatisticsCalculator(expressionContext, columnRefFactory, optimizerContext).estimatorStats();
            Assertions.assertEquals(1, expressionContext.getStatistics().getOutputRowCount(), 0.001);
            Assertions.assertEquals(expectedAsked++, asked.get());
        }
    }

    @Test
    public void testExternalSubfieldRangeConjunctsRefineEachOther() {
        HiveTable table = hiveStructTable();
        ColumnRefOperator structRef = new ColumnRefOperator(1, table.getColumn("s").getType(), "s", true);
        SubfieldOperator n = new SubfieldOperator(structRef, IntegerType.BIGINT, List.of("n"));
        ScalarOperator predicate = Utils.compoundAnd(
                new BinaryPredicateOperator(BinaryType.GT, n, ConstantOperator.createBigint(499_000)),
                new BinaryPredicateOperator(BinaryType.LT, n, ConstantOperator.createBigint(501_000)));
        Statistics statistics = estimateHiveStructScan(table, predicate,
                new ColumnStatistic(0, 1_000_000, 0.0, 8, 1_000_000));

        Assertions.assertEquals(2_000, statistics.getOutputRowCount(), 2.0);
        Assertions.assertEquals(Set.of(1, 2),
                statistics.getColumnStatistics().keySet().stream().map(ColumnRefOperator::getId)
                        .collect(Collectors.toSet()));
    }

    @Test
    public void testExternalSubfieldIsNullUsesPathNullFraction() {
        HiveTable table = hiveStructTable();
        ColumnRefOperator structRef = new ColumnRefOperator(1, table.getColumn("s").getType(), "s", true);
        SubfieldOperator n = new SubfieldOperator(structRef, IntegerType.BIGINT, List.of("n"));
        Statistics statistics = estimateHiveStructScan(table, new IsNullPredicateOperator(false, n),
                new ColumnStatistic(0, 1_000_000, 0.1, 8, 100));

        Assertions.assertEquals(100_000, statistics.getOutputRowCount(), 1.0);
    }

    @Test
    public void testExternalSubfieldInListUsesPathNdv() {
        HiveTable table = hiveStructTable();
        ColumnRefOperator structRef = new ColumnRefOperator(1, table.getColumn("s").getType(), "s", true);
        SubfieldOperator n = new SubfieldOperator(structRef, IntegerType.BIGINT, List.of("n"));
        ScalarOperator predicate = new InPredicateOperator(false, n, ConstantOperator.createBigint(10),
                ConstantOperator.createBigint(20));
        Statistics statistics = estimateHiveStructScan(table, predicate,
                new ColumnStatistic(0, 1000, 0.0, 8, 100));

        Assertions.assertEquals(20_000, statistics.getOutputRowCount(), 1.0);
    }

    @Test
    public void testProjectedSubfieldNdvCappedAtFinalRows() {
        HiveTable table = hiveStructTable();
        ColumnRefOperator structRef = new ColumnRefOperator(1, table.getColumn("s").getType(), "s", true);
        ColumnRefOperator idRef = new ColumnRefOperator(2, table.getColumn("id").getType(), "id", true);
        SubfieldOperator n = new SubfieldOperator(structRef, IntegerType.BIGINT, List.of("n"));
        // the path predicate alone keeps half the table, the id filter leaves only about 500 rows
        ScalarOperator predicate = Utils.compoundAnd(
                new BinaryPredicateOperator(BinaryType.GT, n, ConstantOperator.createBigint(500_000)),
                new BinaryPredicateOperator(BinaryType.LT, idRef, ConstantOperator.createInt(1000)));
        LogicalHiveScanOperator scan = hiveStructScan(table, structRef, predicate);
        ColumnRefOperator outputRef = new ColumnRefOperator(3, IntegerType.BIGINT, "n", true);
        OptExpression scanExpression = OptExpression.create(scan);
        OptExpression projectExpression = OptExpression.create(
                new LogicalProjectOperator(ImmutableMap.of(outputRef, n)), scanExpression);

        StatisticStorage originalStorage = installHiveStructStatsMock(
                new ColumnStatistic(0, 1_000_000, 0.0, 8, 1_000_000));
        try {
            GroupExpression scanGroup = new GroupExpression(scan, Lists.newArrayList());
            scanGroup.setGroup(new Group(0));
            ExpressionContext scanContext = new ExpressionContext(scanGroup);
            new StatisticsCalculator(scanContext, columnRefFactory, optimizerContext).estimatorStats();
            double scanRows = scanContext.getStatistics().getOutputRowCount();
            Assertions.assertEquals(500, scanRows, 1.0);
            scanExpression.setStatistics(scanContext.getStatistics());

            ExpressionContext projectContext = new ExpressionContext(projectExpression);
            new StatisticsCalculator(projectContext, columnRefFactory, optimizerContext).estimatorStats();
            ColumnStatistic projected = projectContext.getStatistics().getColumnStatistic(outputRef);
            Assertions.assertTrue(projected.getDistinctValuesCount() <= scanRows,
                    "ndv " + projected.getDistinctValuesCount() + " over rows " + scanRows);
            Assertions.assertEquals(500, projected.getDistinctValuesCount(), 1.0);
        } finally {
            connectContext.getGlobalStateMgr().setStatisticStorage(originalStorage);
        }
    }

    @Test
    public void testProjectedSubfieldNarrowedWithPreFilterRows() {
        HiveTable table = hiveStructTable();
        ColumnRefOperator structRef = new ColumnRefOperator(1, table.getColumn("s").getType(), "s", true);
        SubfieldOperator n = new SubfieldOperator(structRef, IntegerType.BIGINT, List.of("n"));
        ScalarOperator predicate = new BinaryPredicateOperator(BinaryType.GT, n,
                ConstantOperator.createBigint(500_000));
        LogicalHiveScanOperator scan = hiveStructScan(table, structRef, predicate);
        ColumnRefOperator outputRef = new ColumnRefOperator(3, IntegerType.BIGINT, "n", true);
        OptExpression scanExpression = OptExpression.create(scan);
        OptExpression projectExpression = OptExpression.create(
                new LogicalProjectOperator(ImmutableMap.of(outputRef, n)), scanExpression);

        StatisticStorage originalStorage = installHiveStructStatsMock(
                new ColumnStatistic(0, 1_000_000, 0.0, 8, 1_000_000));
        try {
            GroupExpression scanGroup = new GroupExpression(scan, Lists.newArrayList());
            scanGroup.setGroup(new Group(0));
            ExpressionContext scanContext = new ExpressionContext(scanGroup);
            new StatisticsCalculator(scanContext, columnRefFactory, optimizerContext).estimatorStats();
            Assertions.assertEquals(500_000, scanContext.getStatistics().getOutputRowCount(), 1.0);
            scanExpression.setStatistics(scanContext.getStatistics());

            ExpressionContext projectContext = new ExpressionContext(projectExpression);
            new StatisticsCalculator(projectContext, columnRefFactory, optimizerContext).estimatorStats();
            Statistics statistics = projectContext.getStatistics();
            Assertions.assertEquals(500_000, statistics.getOutputRowCount(), 1.0);
            Assertions.assertEquals(500_000, statistics.getColumnStatistic(outputRef).getDistinctValuesCount(), 1.0);
        } finally {
            connectContext.getGlobalStateMgr().setStatisticStorage(originalStorage);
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
                columnToRef, -1, predicateOperator, TvrTableSnapshot.empty());

        GroupExpression groupExpression = new GroupExpression(icebergScanOperator, Lists.newArrayList());
        groupExpression.setGroup(new Group(0));
        ExpressionContext expressionContext = new ExpressionContext(groupExpression);

        new MockUp<MetadataMgr>() {
            @Mock
            public Statistics getTableStatisticsFromInternalStatistics(Table table, Map<ColumnRefOperator,
                    Column> columns, boolean queryTriggerAnalyzeEnabled) {
                Statistics.Builder builder = Statistics.builder();
                icebergScanOperator.getOutputColumns().forEach(col ->
                        builder.addColumnStatistic(col,
                                new ColumnStatistic(0, 100, 0.0, 5.0, 100))
                );
                builder.setOutputRowCount(100);
                // like the real method: internal statistics are full-table ANALYZE statistics
                return builder.setStatsSource(Statistics.StatsSource.ANALYZE).build();
            }
        };
        StatisticsCalculator statisticsCalculator = new StatisticsCalculator(expressionContext,
                columnRefFactory, optimizerContext);
        statisticsCalculator.estimatorStats();
        // ANALYZE statistics cover the whole table, so the partition predicate stays in the selectivity
        Assertions.assertEquals(50, expressionContext.getStatistics().getOutputRowCount(), 0.001);
        Assertions.assertEquals(50, expressionContext.getStatistics().
                getColumnStatistic(partitionColumn).getMaxValue(), 0.001);
    }

    @Test
    public void testRemoveIcebergPartitionPredicateFollowsScanStatsSource() {
        LogicalIcebergScanOperator scan = icebergScan("partitioned_db", "t1");
        ScalarOperator predicate = new BinaryPredicateOperator(BinaryType.LT, icebergColumn(scan, "date"),
                ConstantOperator.createVarchar("2020-01-03"));
        StatisticsCalculator calculator = new StatisticsCalculator();

        // row count from the pruned files: the partition predicate is already applied
        Assertions.assertEquals(ConstantOperator.TRUE,
                calculator.removePartitionPredicate(predicate, scan, icebergCounted(scan, predicate)));
        // full-table ANALYZE statistics and default statistics keep it in the selectivity
        Statistics analyzed = Statistics.builder().setStatsSource(Statistics.StatsSource.ANALYZE).build();
        Assertions.assertEquals(predicate, calculator.removePartitionPredicate(predicate, scan, analyzed));
        Assertions.assertEquals(predicate,
                calculator.removePartitionPredicate(predicate, scan, Statistics.builder().build()));
        Assertions.assertEquals(predicate, calculator.removePartitionPredicate(predicate, scan, null));
    }

    @Test
    public void testRemoveIcebergPartitionPredicateAfterAnalyzedPartitionRows() {
        LogicalIcebergScanOperator scan = icebergScan("partitioned_db", "t1");
        ColumnRefOperator date = icebergColumn(scan, "date");
        ScalarOperator equality = new BinaryPredicateOperator(BinaryType.EQ, date,
                ConstantOperator.createVarchar("2020-01-03"));
        // the per-partition estimate handles a string partition column's equality, not its range
        ScalarOperator range = new BinaryPredicateOperator(BinaryType.LT, date,
                ConstantOperator.createVarchar("2020-01-03"));
        ScalarOperator other = new BinaryPredicateOperator(BinaryType.GT, icebergColumn(scan, "id"),
                ConstantOperator.createInt(1));
        StatisticsCalculator calculator = new StatisticsCalculator();
        // the source reports the conjunct its per-partition rows applied
        Statistics partitionRows = Statistics.builder()
                .setStatsSource(Statistics.StatsSource.ANALYZE_PARTITIONS).setAppliedConjuncts(List.of(equality))
                .build();

        Assertions.assertEquals(ConstantOperator.TRUE,
                calculator.removePartitionPredicate(equality, scan, partitionRows));
        Assertions.assertEquals(Utils.compoundAnd(List.of(range, other)), calculator.removePartitionPredicate(
                Utils.compoundAnd(List.of(equality, range, other)), scan, partitionRows));
    }

    @Test
    public void testRemovedIcebergPartitionPredicateKeepsColumnStatistics() {
        LogicalIcebergScanOperator scan = icebergScan("partitioned_db", "t1");
        ColumnRefOperator date = icebergColumn(scan, "date");
        ColumnRefOperator id = icebergColumn(scan, "id");
        ScalarOperator predicate = new InPredicateOperator(false, date, ConstantOperator.createVarchar("2020-01-01"),
                ConstantOperator.createVarchar("2020-01-02"));
        scan = new LogicalIcebergScanOperator(scan.getTable(), scan.getColRefToColumnMetaMap(),
                scan.getColumnMetaToColRefMap(), -1, predicate, TvrTableSnapshot.empty());
        LogicalIcebergScanOperator finalScan = scan;
        new MockUp<MetadataMgr>() {
            @Mock
            public Statistics getTableStatistics(OptimizerContext session, String catalogName, Table table,
                                                 Map<ColumnRefOperator, Column> columns,
                                                 List<PartitionKey> partitionKeys, ScalarOperator predicate,
                                                 long limit, TvrVersionRange version) {
                // the row count of the files planned with the scan predicate
                Statistics.Builder builder = Statistics.builder().setOutputRowCount(100)
                        .setStatsSource(Statistics.StatsSource.TABLE_METADATA);
                finalScan.getOutputColumns().forEach(col -> builder.addColumnStatistic(col,
                        new ColumnStatistic(Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY, 0.0, 10.0, 50)));
                return icebergCounted(finalScan, predicate, builder.build());
            }
        };
        GroupExpression groupExpression = new GroupExpression(scan, Lists.newArrayList());
        groupExpression.setGroup(new Group(0));
        ExpressionContext expressionContext = new ExpressionContext(groupExpression);
        new StatisticsCalculator(expressionContext, columnRefFactory, optimizerContext).estimatorStats();

        Statistics statistics = expressionContext.getStatistics();
        // the IN list is not applied to the pruned row count again, but still caps the NDV of its column
        Assertions.assertEquals(100, statistics.getOutputRowCount(), 0.001);
        Assertions.assertEquals(2, statistics.getColumnStatistic(date).getDistinctValuesCount(), 0.001);
        Assertions.assertEquals(50, statistics.getColumnStatistic(id).getDistinctValuesCount(), 0.001);
    }

    @Test
    public void testRemovedRangePartitionPredicateKeepsNdv() {
        LogicalIcebergScanOperator scan = icebergScan("partitioned_transforms_db", "t0_day");
        ColumnRefOperator ts = icebergColumn(scan, "ts");
        ScalarOperator predicate = new BinaryPredicateOperator(BinaryType.GE, ts,
                ConstantOperator.createDatetime(LocalDateTime.of(2024, 1, 1, 0, 0)));
        scan = new LogicalIcebergScanOperator(scan.getTable(), scan.getColRefToColumnMetaMap(),
                scan.getColumnMetaToColRefMap(), -1, predicate, TvrTableSnapshot.empty());
        LogicalIcebergScanOperator finalScan = scan;
        // ts over a range much wider than the predicate keeps (ANALYZE's whole table, or a partly kept day)
        double min = 1.6e9;
        double max = 1.71e9;
        new MockUp<MetadataMgr>() {
            @Mock
            public Statistics getTableStatistics(OptimizerContext session, String catalogName, Table table,
                                                 Map<ColumnRefOperator, Column> columns,
                                                 List<PartitionKey> partitionKeys, ScalarOperator predicate,
                                                 long limit, TvrVersionRange version) {
                // the rows the predicate keeps, every column with a known statistic
                Statistics.Builder builder = Statistics.builder().setOutputRowCount(1000)
                        .setStatsSource(Statistics.StatsSource.TABLE_METADATA)
                        .setAppliedConjuncts(List.of(predicate));
                finalScan.getOutputColumns().forEach(col -> builder.addColumnStatistic(col,
                        new ColumnStatistic(min, max, 0.0, 8.0, 1000)));
                return builder.build();
            }
        };
        GroupExpression groupExpression = new GroupExpression(scan, Lists.newArrayList());
        groupExpression.setGroup(new Group(0));
        ExpressionContext expressionContext = new ExpressionContext(groupExpression);
        new StatisticsCalculator(expressionContext, columnRefFactory, optimizerContext).estimatorStats();

        Statistics statistics = expressionContext.getStatistics();
        ColumnStatistic tsStatistic = statistics.getColumnStatistic(ts);
        // the range is not applied to the row count again, narrows min/max, and does not shrink the NDV by the share
        // of the column's range it keeps a second time
        Assertions.assertEquals(1000, statistics.getOutputRowCount(), 0.001);
        Assertions.assertTrue(tsStatistic.getMinValue() > min, tsStatistic.toString());
        Assertions.assertEquals(1000, tsStatistic.getDistinctValuesCount(), 0.001);
    }

    @Test
    public void testRemovedRangePartitionPredicateToOneValue() {
        LogicalIcebergScanOperator scan = icebergScan("partitioned_transforms_db", "t0_day");
        ColumnRefOperator ts = icebergColumn(scan, "ts");
        LocalDateTime last = LocalDateTime.of(2024, 1, 1, 0, 0);
        double lastSeconds = Utils.getLongFromDateTime(last);
        // a range that keeps only the column's maximum
        ScalarOperator predicate = new BinaryPredicateOperator(BinaryType.GE, ts,
                ConstantOperator.createDatetime(last));
        scan = new LogicalIcebergScanOperator(scan.getTable(), scan.getColRefToColumnMetaMap(),
                scan.getColumnMetaToColRefMap(), -1, predicate, TvrTableSnapshot.empty());
        LogicalIcebergScanOperator finalScan = scan;
        new MockUp<MetadataMgr>() {
            @Mock
            public Statistics getTableStatistics(OptimizerContext session, String catalogName, Table table,
                                                 Map<ColumnRefOperator, Column> columns,
                                                 List<PartitionKey> partitionKeys, ScalarOperator predicate,
                                                 long limit, TvrVersionRange version) {
                Statistics.Builder builder = Statistics.builder().setOutputRowCount(1000)
                        .setStatsSource(Statistics.StatsSource.TABLE_METADATA)
                        .setAppliedConjuncts(List.of(predicate));
                finalScan.getOutputColumns().forEach(col -> builder.addColumnStatistic(col,
                        new ColumnStatistic(lastSeconds - 1e6, lastSeconds, 0.0, 8.0, 1000)));
                return builder.build();
            }
        };
        GroupExpression groupExpression = new GroupExpression(scan, Lists.newArrayList());
        groupExpression.setGroup(new Group(0));
        ExpressionContext expressionContext = new ExpressionContext(groupExpression);
        new StatisticsCalculator(expressionContext, columnRefFactory, optimizerContext).estimatorStats();

        // the range leaves a single value: one distinct value
        ColumnStatistic tsStatistic = expressionContext.getStatistics().getColumnStatistic(ts);
        Assertions.assertEquals(lastSeconds, tsStatistic.getMinValue(), 0.001);
        Assertions.assertEquals(1, tsStatistic.getDistinctValuesCount(), 0.001);
    }

    @Test
    public void testRemovedRangePartitionPredicateKeepsNdvOfKeptConjuncts() {
        LogicalIcebergScanOperator scan = icebergScan("partitioned_transforms_db", "t0_day");
        ColumnRefOperator ts = icebergColumn(scan, "ts");
        ScalarOperator range = new BinaryPredicateOperator(BinaryType.GE, ts,
                ConstantOperator.createDatetime(LocalDateTime.of(2024, 1, 1, 0, 0)));
        ScalarOperator in = new InPredicateOperator(false, ts,
                ConstantOperator.createDatetime(LocalDateTime.of(2024, 1, 2, 0, 0)),
                ConstantOperator.createDatetime(LocalDateTime.of(2024, 1, 3, 0, 0)),
                ConstantOperator.createDatetime(LocalDateTime.of(2024, 1, 4, 0, 0)));
        ScalarOperator predicate = Utils.compoundAnd(List.of(range, in));
        scan = new LogicalIcebergScanOperator(scan.getTable(), scan.getColRefToColumnMetaMap(),
                scan.getColumnMetaToColRefMap(), -1, predicate, TvrTableSnapshot.empty());
        LogicalIcebergScanOperator finalScan = scan;
        new MockUp<MetadataMgr>() {
            @Mock
            public Statistics getTableStatistics(OptimizerContext session, String catalogName, Table table,
                                                 Map<ColumnRefOperator, Column> columns,
                                                 List<PartitionKey> partitionKeys, ScalarOperator predicate,
                                                 long limit, TvrVersionRange version) {
                // the row count applies the range only: the IN list stays in the estimate
                Statistics.Builder builder = Statistics.builder().setOutputRowCount(100000)
                        .setStatsSource(Statistics.StatsSource.TABLE_METADATA)
                        .setAppliedConjuncts(List.of(range));
                finalScan.getOutputColumns().forEach(col -> builder.addColumnStatistic(col,
                        new ColumnStatistic(1.6e9, 1.71e9, 0.0, 8.0, 1000)));
                return builder.build();
            }
        };
        GroupExpression groupExpression = new GroupExpression(scan, Lists.newArrayList());
        groupExpression.setGroup(new Group(0));
        ExpressionContext expressionContext = new ExpressionContext(groupExpression);
        new StatisticsCalculator(expressionContext, columnRefFactory, optimizerContext).estimatorStats();

        // the IN list the estimate kept still caps the NDV the removed range leaves
        Assertions.assertEquals(3, expressionContext.getStatistics().getColumnStatistic(ts).getDistinctValuesCount(),
                0.001);
    }

    @Test
    public void testAnalyzedPartitionRowsDoNotFilterRemovedColumnsTwice() {
        LogicalIcebergScanOperator scan = icebergScan("partitioned_db", "t1");
        ColumnRefOperator date = icebergColumn(scan, "date");
        ScalarOperator predicate = new InPredicateOperator(false, date, ConstantOperator.createVarchar("2020-01-01"),
                ConstantOperator.createVarchar("2020-01-02"));
        scan = new LogicalIcebergScanOperator(scan.getTable(), scan.getColRefToColumnMetaMap(),
                scan.getColumnMetaToColRefMap(), -1, predicate, TvrTableSnapshot.empty());
        LogicalIcebergScanOperator finalScan = scan;
        new MockUp<MetadataMgr>() {
            @Mock
            public Statistics getTableStatistics(OptimizerContext session, String catalogName, Table table,
                                                 Map<ColumnRefOperator, Column> columns,
                                                 List<PartitionKey> partitionKeys, ScalarOperator predicate,
                                                 long limit, TvrVersionRange version) {
                // the per-partition ANALYZE rows of the two days, over the whole-table column statistics
                Statistics.Builder builder = Statistics.builder().setOutputRowCount(100)
                        .setStatsSource(Statistics.StatsSource.ANALYZE_PARTITIONS)
                        .setAppliedConjuncts(List.of(finalScan.getPredicate()));
                finalScan.getOutputColumns().forEach(col -> builder.addColumnStatistic(col,
                        new ColumnStatistic(Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY, 0.0, 10.0, 10000)));
                return builder.build();
            }
        };
        GroupExpression groupExpression = new GroupExpression(scan, Lists.newArrayList());
        groupExpression.setGroup(new Group(0));
        ExpressionContext expressionContext = new ExpressionContext(groupExpression);
        new StatisticsCalculator(expressionContext, columnRefFactory, optimizerContext).estimatorStats();

        Statistics statistics = expressionContext.getStatistics();
        // the IN list is not applied to the row count again, and its column keeps the two values it allows
        Assertions.assertEquals(100, statistics.getOutputRowCount(), 0.001);
        Assertions.assertEquals(2, statistics.getColumnStatistic(date).getDistinctValuesCount(), 0.001);
    }

    @Test
    public void testListPartitionEstimateDoesNotMarkSharedTrue() throws Exception {
        // A list partition scan whose predicate is only partition conjuncts leaves ConstantOperator.TRUE once they are
        // removed. Its per-partition estimate must not mark the shared TRUE as estimated: the mark would make a later
        // scan with an already-applied predicate skip its column refinement.
        starRocksAssert.withTable("CREATE TABLE `test_list_partition_true` (\n" +
                "  `k1` int NOT NULL,\n" +
                "  `v1` int NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`k1`)\n" +
                "PARTITION BY LIST (k1) (\n" +
                "PARTITION p1 VALUES IN (\"1\"),\n" +
                "PARTITION p2 VALUES IN (\"2\"),\n" +
                "PARTITION p3 VALUES IN (\"3\"),\n" +
                "PARTITION p4 VALUES IN (\"4\")\n" +
                ")\n" +
                "DISTRIBUTED BY HASH(`k1`) BUCKETS 1\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");
        OlapTable table = (OlapTable) connectContext.getGlobalStateMgr().getLocalMetastore()
                .getDb("statistics_test").getTable("test_list_partition_true");
        table.getPartitions().forEach(partition ->
                partition.getDefaultPhysicalPartition().getLatestBaseIndex().setRowCount(1000));
        Partition p1 = table.getPartition("p1");
        ColumnRefOperator k1 = columnRefFactory.create("k1", IntegerType.INT, false);
        Column k1Column = table.getColumn("k1");
        new MockUp<StatisticsCalcUtils>() {
            @Mock
            public Map<Long, Statistics> getPartitionStatistics(Operator node, OlapTable olapTable,
                                                                Map<ColumnRefOperator, Column> columns,
                                                                Statistics.Builder statistics) {
                return Map.of(p1.getId(), Statistics.builder().setOutputRowCount(100)
                        .addColumnStatistic(k1, new ColumnStatistic(1, 1, 0, 4, 1)).build());
            }
        };
        LogicalOlapScanOperator olapScan = new LogicalOlapScanOperator(table, ImmutableMap.of(k1, k1Column),
                ImmutableMap.of(k1Column, k1), null, -1,
                new BinaryPredicateOperator(BinaryType.EQ, k1, ConstantOperator.createInt(1)),
                table.getBaseIndexMetaId(), List.of(p1.getId()), null, false, Lists.newArrayList(),
                Lists.newArrayList(), Lists.newArrayList(), false);
        try {
            GroupExpression groupExpression = new GroupExpression(olapScan, Lists.newArrayList());
            groupExpression.setGroup(new Group(0));
            ExpressionContext expressionContext = new ExpressionContext(groupExpression);
            new StatisticsCalculator(expressionContext, columnRefFactory, optimizerContext).estimatorStats();

            Statistics statistics = expressionContext.getStatistics();
            Assertions.assertEquals(100, statistics.getOutputRowCount(), 0.001);
            Assertions.assertEquals(1, statistics.getColumnStatistic(k1).getDistinctValuesCount(), 0.001);
            Assertions.assertFalse(ConstantOperator.TRUE.isNotEvalEstimate());

            // a later scan whose predicate is TRUE once its applied conjuncts are removed still refines their columns
            testAnalyzedPartitionRowsDoNotFilterRemovedColumnsTwice();
        } finally {
            ConstantOperator.TRUE.setNotEvalEstimate(false);
        }
    }

    @Test
    public void testListPartitionCompoundPredicateIsNotAppliedTwice() throws Exception {
        starRocksAssert.withTable("CREATE TABLE `test_list_partition_or` (\n" +
                "  `k1` int NOT NULL,\n" +
                "  `v1` int NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`k1`)\n" +
                "PARTITION BY LIST (k1) (\n" +
                "PARTITION p1 VALUES IN (\"1\"),\n" +
                "PARTITION p2 VALUES IN (\"2\"),\n" +
                "PARTITION p3 VALUES IN (\"3\"),\n" +
                "PARTITION p4 VALUES IN (\"4\")\n" +
                ")\n" +
                "DISTRIBUTED BY HASH(`k1`) BUCKETS 1\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");
        OlapTable table = (OlapTable) connectContext.getGlobalStateMgr().getLocalMetastore()
                .getDb("statistics_test").getTable("test_list_partition_or");
        table.getPartitions().forEach(partition -> {
            partition.getDefaultPhysicalPartition().getLatestBaseIndex().setRowCount(1000);
            // has data
            partition.getDefaultPhysicalPartition().setVisibleVersion(2, System.currentTimeMillis());
            partition.getDefaultPhysicalPartition().setDataVersion(2);
        });
        ColumnRefOperator k1 = columnRefFactory.create("k1", IntegerType.INT, false);
        ColumnRefOperator v1 = columnRefFactory.create("v1", IntegerType.INT, true);
        ScalarOperator ends = Utils.compoundOr(
                new BinaryPredicateOperator(BinaryType.LT, k1, ConstantOperator.createInt(2)),
                new BinaryPredicateOperator(BinaryType.GT, k1, ConstantOperator.createInt(3)));
        ScalarOperator mixed = Utils.compoundOr(
                new BinaryPredicateOperator(BinaryType.LT, k1, ConstantOperator.createInt(2)),
                new BinaryPredicateOperator(BinaryType.GT, v1, ConstantOperator.createInt(3)));
        LogicalOlapScanOperator olapScan = new LogicalOlapScanOperator(table,
                ImmutableMap.of(k1, table.getColumn("k1"), v1, table.getColumn("v1")),
                ImmutableMap.of(table.getColumn("k1"), k1, table.getColumn("v1"), v1), null, -1, ends,
                table.getBaseIndexMetaId(), null, null, false, Lists.newArrayList(),
                Lists.newArrayList(), Lists.newArrayList(), false);
        LogicalOlapScanOperator pruned = OptOlapPartitionPruner.prunePartitions(olapScan);
        Assertions.assertEquals(Set.of(table.getPartition("p1").getId(), table.getPartition("p4").getId()),
                Set.copyOf(pruned.getSelectedPartitionId()));

        GroupExpression groupExpression = new GroupExpression(pruned, Lists.newArrayList());
        groupExpression.setGroup(new Group(0));
        ExpressionContext expressionContext = new ExpressionContext(groupExpression);
        StatisticStorage originalStorage = connectContext.getGlobalStateMgr().getStatisticStorage();
        connectContext.getGlobalStateMgr().setStatisticStorage(new EmptyStatisticStorage() {
            @Override
            public List<ColumnStatistic> getColumnStatistics(Table table, List<String> columns) {
                return columns.stream().map(column -> new ColumnStatistic(1, 4, 0, 4, 4)).collect(Collectors.toList());
            }
        });
        try {
            new StatisticsCalculator(expressionContext, columnRefFactory, optimizerContext).estimatorStats();
        } finally {
            connectContext.getGlobalStateMgr().setStatisticStorage(originalStorage);
        }
        // the two selected partitions hold exactly the rows of the OR
        Assertions.assertEquals(2000, expressionContext.getStatistics().getOutputRowCount(), 0.001);

        // an OR with a branch on another column prunes nothing and stays in the estimate
        StatisticsCalculator calculator = new StatisticsCalculator();
        Assertions.assertEquals(ConstantOperator.TRUE, calculator.removePartitionPredicate(ends, pruned, null));
        Assertions.assertEquals(mixed, calculator.removePartitionPredicate(mixed, pruned, null));
    }

    @Test
    public void testAnalyzedPartitionRowsAlreadyDropNulls() {
        LogicalIcebergScanOperator scan = icebergScan("partitioned_db", "t1");
        ColumnRefOperator date = icebergColumn(scan, "date");
        // the partition rows of `date = ...` hold no NULL: a kept `date IS NOT NULL` must not apply the
        // whole-table NULL fraction to them again
        ScalarOperator predicate = Utils.compoundAnd(
                new BinaryPredicateOperator(BinaryType.EQ, date, ConstantOperator.createVarchar("2020-01-01")),
                new IsNullPredicateOperator(true, date));
        scan = new LogicalIcebergScanOperator(scan.getTable(), scan.getColRefToColumnMetaMap(),
                scan.getColumnMetaToColRefMap(), -1, predicate, TvrTableSnapshot.empty());
        LogicalIcebergScanOperator finalScan = scan;
        new MockUp<MetadataMgr>() {
            @Mock
            public Statistics getTableStatistics(OptimizerContext session, String catalogName, Table table,
                                                 Map<ColumnRefOperator, Column> columns,
                                                 List<PartitionKey> partitionKeys, ScalarOperator predicate,
                                                 long limit, TvrVersionRange version) {
                // the equality is the conjunct the per-partition rows applied; IS NOT NULL is not one they handle
                Statistics.Builder builder = Statistics.builder().setOutputRowCount(100)
                        .setStatsSource(Statistics.StatsSource.ANALYZE_PARTITIONS)
                        .setAppliedConjuncts(List.of(Utils.extractConjuncts(finalScan.getPredicate()).get(0)));
                finalScan.getOutputColumns().forEach(col -> builder.addColumnStatistic(col,
                        new ColumnStatistic(Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY, 0.99, 10.0, 10000)));
                return builder.build();
            }
        };
        GroupExpression groupExpression = new GroupExpression(scan, Lists.newArrayList());
        groupExpression.setGroup(new Group(0));
        ExpressionContext expressionContext = new ExpressionContext(groupExpression);
        new StatisticsCalculator(expressionContext, columnRefFactory, optimizerContext).estimatorStats();

        Statistics statistics = expressionContext.getStatistics();
        Assertions.assertEquals(100, statistics.getOutputRowCount(), 0.001);
        Assertions.assertEquals(0, statistics.getColumnStatistic(date).getNullsFraction(), 0.001);
        Assertions.assertEquals(1, statistics.getColumnStatistic(date).getDistinctValuesCount(), 0.001);
    }

    @Test
    public void testRemoveIcebergPartitionPredicateOnlyForPrunedConjuncts() {
        StatisticsCalculator calculator = new StatisticsCalculator();

        // an equality on the identity string partition column is counted by the manifests, so it is removed
        LogicalIcebergScanOperator identity = icebergScan("partitioned_db", "t1");
        ScalarOperator dateEq = new BinaryPredicateOperator(BinaryType.EQ, icebergColumn(identity, "date"),
                ConstantOperator.createVarchar("2020-01-01"));
        Assertions.assertEquals(ConstantOperator.TRUE,
                calculator.removePartitionPredicate(dateEq, identity, icebergCounted(identity, dateEq)));
        // ... but not with statistics that do not come from the planned files
        Assertions.assertEquals(dateEq, calculator.removePartitionPredicate(dateEq, identity, null));
        // so is a comparison of it cast to a date, decided on the partition values
        ScalarOperator castEq = new BinaryPredicateOperator(BinaryType.EQ,
                new CastOperator(DateType.DATETIME, icebergColumn(identity, "date")),
                ConstantOperator.createDatetime(LocalDateTime.of(2020, 1, 1, 0, 0)));
        Assertions.assertEquals(ConstantOperator.TRUE,
                calculator.removePartitionPredicate(castEq, identity, icebergCounted(identity, castEq)));
        ScalarOperator castDateEq = new BinaryPredicateOperator(BinaryType.EQ,
                new CastOperator(DateType.DATE, icebergColumn(identity, "date")),
                ConstantOperator.createDate(LocalDateTime.of(2020, 1, 1, 0, 0)));
        Assertions.assertEquals(ConstantOperator.TRUE,
                calculator.removePartitionPredicate(castDateEq, identity, icebergCounted(identity, castDateEq)));
        // a shape the count does not decide (!=) keeps every manifest, so it stays
        ScalarOperator castNe = new BinaryPredicateOperator(BinaryType.NE,
                new CastOperator(DateType.DATETIME, icebergColumn(identity, "date")),
                ConstantOperator.createDatetime(LocalDateTime.of(2020, 1, 1, 0, 0)));
        Assertions.assertEquals(castNe, calculator.removePartitionPredicate(castNe, identity, icebergCounted(identity, castNe)));
        // a literal the converter cannot bind to the string column does not prune either
        ScalarOperator intLt = new BinaryPredicateOperator(BinaryType.LT, icebergColumn(identity, "date"),
                ConstantOperator.createInt(50));
        Assertions.assertEquals(intLt, calculator.removePartitionPredicate(intLt, identity, icebergCounted(identity, intLt)));

        // bucket / truncate transforms prune at most whole transformed partitions, a range on a bucket column
        // not at all
        List<String[]> transformed = List.of(new String[] {"t0_bucket", "ts"}, new String[] {"t0_truncate", "data"});
        for (String[] t : transformed) {
            LogicalIcebergScanOperator scan = icebergScan("partitioned_transforms_db", t[0]);
            ColumnRefOperator column = icebergColumn(scan, t[1]);
            ScalarOperator literal = column.getType().isStringType() ? ConstantOperator.createVarchar("abcde")
                    : ConstantOperator.createDatetime(LocalDateTime.of(2024, 1, 1, 0, 0));
            ScalarOperator ge = new BinaryPredicateOperator(BinaryType.GE, column, literal);
            Assertions.assertEquals(ge, calculator.removePartitionPredicate(ge, scan, icebergCounted(scan, ge)), t[0]);
        }

        // a comparison on the source column of a time transform is not accepted by the manifest count, so it stays
        LogicalIcebergScanOperator day = icebergScan("partitioned_transforms_db", "t0_day");
        ScalarOperator dayGe = new BinaryPredicateOperator(BinaryType.GE, icebergColumn(day, "ts"),
                ConstantOperator.createDatetime(LocalDateTime.of(2024, 1, 1, 0, 0)));
        Assertions.assertEquals(dayGe, calculator.removePartitionPredicate(dayGe, day, icebergCounted(day, dayGe)));
        // with a known column statistic of ts the range still narrows rows inside the kept days, so it stays
        Statistics dayWithColumnStats = Statistics.builder().setStatsSource(Statistics.StatsSource.TABLE_METADATA)
                .addColumnStatistic(icebergColumn(day, "ts"),
                        ColumnStatistic.builder().setMinValue(0).setMaxValue(1e9).setDistinctValuesCount(1000)
                                .setNullsFraction(0).setAverageRowSize(8).build())
                .build();
        Assertions.assertEquals(dayGe,
                calculator.removePartitionPredicate(dayGe, day, icebergCounted(day, dayGe, dayWithColumnStats)));
        // ... but not an equality (it selects much less than its day), a shape the extrapolation does not read (!=),
        // nor a cast of the column
        ScalarOperator dayEq = new BinaryPredicateOperator(BinaryType.EQ, icebergColumn(day, "ts"),
                ConstantOperator.createDatetime(LocalDateTime.of(2024, 1, 1, 10, 0)));
        Assertions.assertEquals(dayEq, calculator.removePartitionPredicate(dayEq, day, icebergCounted(day, dayEq)));
        ScalarOperator dayNe = new BinaryPredicateOperator(BinaryType.NE, icebergColumn(day, "ts"),
                ConstantOperator.createDatetime(LocalDateTime.of(2024, 1, 1, 0, 0)));
        Assertions.assertEquals(dayNe, calculator.removePartitionPredicate(dayNe, day, icebergCounted(day, dayNe)));
        ScalarOperator castDayGe = new BinaryPredicateOperator(BinaryType.GE,
                new CastOperator(DateType.DATE, icebergColumn(day, "ts")),
                ConstantOperator.createDate(LocalDateTime.of(2024, 1, 1, 0, 0)));
        Assertions.assertEquals(castDayGe,
                calculator.removePartitionPredicate(castDayGe, day, icebergCounted(day, castDayGe)));

        // identity partitioned in the current spec only: files of the older month(ts) spec are not pruned exactly,
        // and an identity field is not extrapolated
        LogicalIcebergScanOperator evolved = icebergScan("partitioned_transforms_db", "t0_date_month_identity_evolution");
        ScalarOperator tsEq = new BinaryPredicateOperator(BinaryType.EQ, icebergColumn(evolved, "ts"),
                ConstantOperator.createDatetime(LocalDateTime.of(2024, 1, 1, 0, 0)));
        Assertions.assertEquals(tsEq, calculator.removePartitionPredicate(tsEq, evolved, icebergCounted(evolved, tsEq)));
        ScalarOperator tsGe = new BinaryPredicateOperator(BinaryType.GE, icebergColumn(evolved, "ts"),
                ConstantOperator.createDatetime(LocalDateTime.of(2024, 1, 1, 0, 0)));
        Assertions.assertEquals(tsGe, calculator.removePartitionPredicate(tsGe, evolved, icebergCounted(evolved, tsGe)));

    }

    private static final Statistics ICEBERG_TABLE_METADATA =
            Statistics.builder().setStatsSource(Statistics.StatsSource.TABLE_METADATA).build();

    // The manifest statistics of the scan as the connector reports them: the conjuncts it accepts (when every
    // manifest's summary decides them; the count declines otherwise).
    private static Statistics icebergCounted(LogicalIcebergScanOperator scan, ScalarOperator predicate) {
        return icebergCounted(scan, predicate, ICEBERG_TABLE_METADATA);
    }

    private static Statistics icebergCounted(LogicalIcebergScanOperator scan, ScalarOperator predicate,
                                             Statistics counted) {
        return Statistics.buildFrom(counted).setAppliedConjuncts(IcebergManifestConjuncts.accepted(
                (IcebergTable) scan.getTable(), Utils.extractConjuncts(predicate))).build();
    }

    private LogicalIcebergScanOperator icebergScan(String db, String tableName) {
        Table icebergTable = connectContext.getGlobalStateMgr().getMetadataMgr()
                .getTable(connectContext, "iceberg0", db, tableName);
        Map<ColumnRefOperator, Column> refToColumn = Maps.newHashMap();
        Map<Column, ColumnRefOperator> columnToRef = Maps.newHashMap();
        List<Column> columns = icebergTable.getColumns();
        for (int i = 0; i < columns.size(); i++) {
            ColumnRefOperator ref = new ColumnRefOperator(i, columns.get(i).getType(), columns.get(i).getName(), true);
            refToColumn.put(ref, columns.get(i));
            columnToRef.put(columns.get(i), ref);
        }
        return new LogicalIcebergScanOperator(icebergTable, refToColumn, columnToRef, -1, null,
                TvrTableSnapshot.empty());
    }

    private static ColumnRefOperator icebergColumn(LogicalIcebergScanOperator scan, String name) {
        return scan.getColRefToColumnMetaMap().keySet().stream().filter(ref -> ref.getName().equals(name))
                .findFirst().orElseThrow();
    }

    @Test
    public void testLogicalIcebergTableScanCapturesAnalyzedStatsToDump() {
        // A query dump records the per-column ANALYZE row counts and the iceberg format version of an external table
        // planned from ANALYZE statistics, so replay can reproduce the scan row count and V3-only rewrites.
        Table icebergTable = connectContext.getGlobalStateMgr().getMetadataMgr()
                .getTable(connectContext, "iceberg0", "partitioned_db", "t1");
        Map<ColumnRefOperator, Column> refToColumn = Maps.newHashMap();
        Map<Column, ColumnRefOperator> columnToRef = Maps.newHashMap();
        List<Column> columns = icebergTable.getColumns();
        for (int i = 0; i < columns.size(); i++) {
            ColumnRefOperator ref = new ColumnRefOperator(i, columns.get(i).getType(), columns.get(i).getName(), true);
            refToColumn.put(ref, columns.get(i));
            columnToRef.put(columns.get(i), ref);
        }
        new MockUp<MetadataMgr>() {
            @Mock
            public Statistics getTableStatisticsFromInternalStatistics(Table table, Map<ColumnRefOperator,
                    Column> cols, boolean queryTriggerAnalyzeEnabled) {
                Statistics.Builder builder = Statistics.builder();
                cols.keySet().forEach(col -> builder.addColumnStatistic(col, new ColumnStatistic(0, 100, 0.0, 5.0, 100)));
                return builder.setOutputRowCount(100).build();
            }
        };
        String analyzed = columns.get(0).getName();
        new MockUp<CachedStatisticStorage>() {
            @Mock
            public List<ConnectorTableColumnStats> getConnectorTableStatistics(Table table, List<String> cols,
                                                                               boolean queryTriggerAnalyzeEnabled) {
                return cols.stream().map(c -> c.equals(analyzed)
                        ? new ConnectorTableColumnStats(new ColumnStatistic(0, 100, 0.0, 5.0, 100), 3612L, "")
                        : ConnectorTableColumnStats.unknown()).collect(Collectors.toList());
            }
        };

        DumpInfo previous = connectContext.getDumpInfo();
        try {
            QueryDumpInfo dumpInfo = new QueryDumpInfo(connectContext);
            // the analyzer registers every table of a dumped query
            dumpInfo.addTable("partitioned_db", icebergTable);
            connectContext.setDumpInfo(dumpInfo);
            estimateIcebergScan(icebergTable, refToColumn, columnToRef);
            Assertions.assertEquals(Map.of("partitioned_db.t1", Map.of(analyzed, 3612L)),
                    dumpInfo.getExternalColumnRowCountMap());
            Assertions.assertEquals(1, dumpInfo.getExternalTableFormatVersionMap().size());

            // a dump info that does not keep these sections, and no dump at all, plan the same way
            connectContext.setDumpInfo(new MockDumpInfo());
            estimateIcebergScan(icebergTable, refToColumn, columnToRef);
            connectContext.setDumpInfo(null);
            estimateIcebergScan(icebergTable, refToColumn, columnToRef);
        } finally {
            connectContext.setDumpInfo(previous);
        }
    }

    @Test
    public void testHiveScanFromAnalyzedPartitionRows() {
        // ANALYZE statistics of a Hive table partitioned by a DATE column, with its three partitions' rows: an equality
        // on the partition column is estimated as the rows of the partition it selects, not by the whole-table
        // selectivity of the value
        Table hiveTable = connectContext.getGlobalStateMgr().getMetadataMgr()
                .getTable(connectContext, "hive0", "partitioned_db", "lineitem_par");
        Map<ColumnRefOperator, Column> refToColumn = Maps.newHashMap();
        Map<Column, ColumnRefOperator> columnToRef = Maps.newHashMap();
        ColumnRefOperator shipDate = null;
        List<Column> columns = hiveTable.getColumns();
        for (int i = 0; i < columns.size(); i++) {
            ColumnRefOperator ref = new ColumnRefOperator(i, columns.get(i).getType(), columns.get(i).getName(), true);
            refToColumn.put(ref, columns.get(i));
            columnToRef.put(columns.get(i), ref);
            if (columns.get(i).getName().equals("l_shipdate")) {
                shipDate = ref;
            }
        }
        Assertions.assertEquals(Map.of("l_shipdate", 0.0), hiveTable.getPartitionColumnGranules());

        double[] days = new double[3];
        for (int i = 0; i < 3; i++) {
            days[i] = Utils.getLongFromDateTime(LocalDateTime.of(1998, 1, 1 + i, 0, 0));
        }
        ConnectorPartitionSummary summary = new ConnectorPartitionSummary(new long[] {100, 50, 150}, new long[3],
                new double[] {1, 1, 1}, days, days, null, null, 7);
        new MockUp<MetadataMgr>() {
            @Mock
            public Statistics getTableStatisticsFromInternalStatistics(Table table, Map<ColumnRefOperator,
                    Column> cols, boolean queryTriggerAnalyzeEnabled) {
                Statistics.Builder builder = Statistics.builder();
                cols.keySet().forEach(col -> builder.addColumnStatistic(col,
                        new ColumnStatistic(days[0], days[2], 0.0, 4.0, 3)));
                return builder.setOutputRowCount(300).setStatsSource(Statistics.StatsSource.ANALYZE).build();
            }
        };
        new MockUp<CachedStatisticStorage>() {
            @Mock
            public List<ConnectorTableColumnStats> getConnectorTableStatistics(Table table, List<String> cols,
                                                                               boolean queryTriggerAnalyzeEnabled) {
                return cols.stream().map(c -> c.equals("l_shipdate")
                        ? new ConnectorTableColumnStats(new ColumnStatistic(days[0], days[2], 0.0, 4.0, 3), 300L,
                        "2026-12-08 00:00:00").withPartitionSummary(summary)
                        : ConnectorTableColumnStats.unknown()).collect(Collectors.toList());
            }
        };

        ScalarOperator predicate = new BinaryPredicateOperator(BinaryType.EQ, shipDate,
                ConstantOperator.createDate(LocalDateTime.of(1998, 1, 2, 0, 0)));
        LogicalHiveScanOperator scan = new LogicalHiveScanOperator(hiveTable, refToColumn, columnToRef, -1,
                predicate);
        GroupExpression groupExpression = new GroupExpression(scan, Lists.newArrayList());
        groupExpression.setGroup(new Group(0));
        ExpressionContext expressionContext = new ExpressionContext(groupExpression);
        new StatisticsCalculator(expressionContext, columnRefFactory, optimizerContext).estimatorStats();
        Assertions.assertEquals(50, expressionContext.getStatistics().getOutputRowCount(), 0.001);
    }

    @Test
    public void testHiveMetadataCountsKeptPartitionsOnlyWhenExactlyApplied() {
        // The metadata statistics of a pruned Hive scan count the partitions whose keys they are given. They are given
        // the kept partitions only when those are exactly the partitions of the conjuncts reported as applied; a
        // conjunct that narrowed them only in part leaves them no keys, so they decline and the predicate is estimated.
        // They are requested with the statistics predicate, without the ranges derived only to prune.
        Table hiveTable = connectContext.getGlobalStateMgr().getMetadataMgr()
                .getTable(connectContext, "hive0", "partitioned_db", "lineitem_par");
        Map<ColumnRefOperator, Column> refToColumn = Maps.newHashMap();
        Map<Column, ColumnRefOperator> columnToRef = Maps.newHashMap();
        ColumnRefOperator shipDate = null;
        List<Column> columns = hiveTable.getColumns();
        for (int i = 0; i < columns.size(); i++) {
            ColumnRefOperator ref = new ColumnRefOperator(i, columns.get(i).getType(), columns.get(i).getName(), true);
            refToColumn.put(ref, columns.get(i));
            columnToRef.put(columns.get(i), ref);
            if (columns.get(i).getName().equals("l_shipdate")) {
                shipDate = ref;
            }
        }
        List<PartitionKey> allKeys = List.of(new PartitionKey(), new PartitionKey(), new PartitionKey());
        List<List<PartitionKey>> requestedKeys = new ArrayList<>();
        List<ScalarOperator> requestedPredicates = new ArrayList<>();
        ColumnRefOperator finalShipDate = shipDate;
        // TABLE_METADATA_WITH_ANALYZE (ANALYZE histograms over the metadata) counts the kept partitions the same way
        Statistics.StatsSource[] metadataSource = {Statistics.StatsSource.TABLE_METADATA};
        new MockUp<MetadataMgr>() {
            @Mock
            public Statistics getTableStatistics(OptimizerContext session, String catalogName, Table table,
                                                 Map<ColumnRefOperator, Column> cols,
                                                 List<PartitionKey> partitionKeys, ScalarOperator predicate) {
                requestedKeys.add(partitionKeys);
                requestedPredicates.add(predicate);
                double lo = Utils.getLongFromDateTime(LocalDateTime.of(1998, 1, 1, 0, 0));
                double hi = Utils.getLongFromDateTime(LocalDateTime.of(1998, 1, 10, 0, 0));
                // no keys: the connector declines and the policy plans with the default statistics
                Statistics.Builder builder = Statistics.builder()
                        .setOutputRowCount(partitionKeys == null ? 3000 : 100 * partitionKeys.size())
                        .setStatsSource(partitionKeys == null ? Statistics.StatsSource.NONE : metadataSource[0]);
                cols.keySet().forEach(col -> builder.addColumnStatistic(col, col.equals(finalShipDate)
                        ? new ColumnStatistic(lo, hi, 0.0, 4.0, 10) : ColumnStatistic.unknown()));
                return builder.build();
            }
        };

        ScalarOperator equality = new BinaryPredicateOperator(BinaryType.EQ, shipDate,
                ConstantOperator.createDate(LocalDateTime.of(1998, 1, 2, 0, 0)));
        ScalarOperator derived = new InPredicateOperator(false, shipDate,
                ConstantOperator.createDate(LocalDateTime.of(1998, 1, 2, 0, 0)),
                ConstantOperator.createDate(LocalDateTime.of(1998, 1, 3, 0, 0)));
        derived.setFromPredicateRangeDerive(true);
        ScalarOperator predicate = Utils.compoundAnd(equality, derived);
        for (Statistics.StatsSource source : List.of(Statistics.StatsSource.TABLE_METADATA,
                Statistics.StatsSource.TABLE_METADATA_WITH_ANALYZE)) {
            metadataSource[0] = source;
            for (boolean exact : List.of(true, false)) {
                LogicalHiveScanOperator scan = new LogicalHiveScanOperator(hiveTable, refToColumn, columnToRef, -1,
                        predicate);
                ScanOperatorPredicates predicates = scan.getScanOperatorPredicates();
                for (int i = 0; i < allKeys.size(); i++) {
                    predicates.getIdToPartitionKey().put((long) i, allKeys.get(i));
                }
                predicates.getPartitionConjuncts().add(equality);
                if (!exact) {
                    predicates.getNoEvalPartitionConjuncts().add(equality);
                    predicates.getInexactPruningPartitionConjuncts().add(equality);
                }
                predicates.setSelectedPartitionIds(List.of(1L));
                GroupExpression groupExpression = new GroupExpression(scan, Lists.newArrayList());
                groupExpression.setGroup(new Group(0));
                ExpressionContext expressionContext = new ExpressionContext(groupExpression);
                new StatisticsCalculator(expressionContext, columnRefFactory, optimizerContext).estimatorStats();
                Assertions.assertEquals(equality, requestedPredicates.get(requestedPredicates.size() - 1));
                List<PartitionKey> keys = requestedKeys.get(requestedKeys.size() - 1);
                if (exact) {
                    // the kept partition's rows, with the equality applied
                    Assertions.assertEquals(1, keys.size());
                    Assertions.assertEquals(100, expressionContext.getStatistics().getOutputRowCount(), 0.001);
                } else {
                    // no keys; the default rows, with the equality estimated
                    Assertions.assertNull(keys);
                    Assertions.assertEquals(300, expressionContext.getStatistics().getOutputRowCount(), 0.001);
                }
            }
        }
    }

    private void estimateIcebergScan(Table icebergTable, Map<ColumnRefOperator, Column> refToColumn,
                                     Map<Column, ColumnRefOperator> columnToRef) {
        LogicalIcebergScanOperator scan = new LogicalIcebergScanOperator(icebergTable, refToColumn, columnToRef, -1,
                null, TvrTableSnapshot.empty());
        GroupExpression groupExpression = new GroupExpression(scan, Lists.newArrayList());
        groupExpression.setGroup(new Group(0));
        ExpressionContext expressionContext = new ExpressionContext(groupExpression);
        new StatisticsCalculator(expressionContext, columnRefFactory, optimizerContext).estimatorStats();
        Assertions.assertEquals(100, expressionContext.getStatistics().getOutputRowCount(), 0.001);
    }

    @Test
    public void testLogicalOlapTableEmptyPartition() {
        ColumnRefOperator idDate = columnRefFactory.create("id_date", DateType.DATE, true);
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
                        ImmutableMap.of(idDate, new Column("id_date", DateType.DATE, true)),
                        ImmutableMap.of(new Column("id_date", DateType.DATE, true), idDate),
                        null, -1, null,
                        ((OlapTable) table).getBaseIndexMetaId(),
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
        ColumnRefOperator idDate = columnRefFactory.create("id_date", DateType.DATE, true);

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
            partition.getDefaultPhysicalPartition().getLatestBaseIndex().setRowCount(1000);
        }

        LogicalOlapScanOperator olapScanOperator =
                new LogicalOlapScanOperator(table,
                        ImmutableMap.of(idDate, new Column("id_date", DateType.DATE, true)),
                        ImmutableMap.of(new Column("id_date", DateType.DATE, true), idDate),
                        null, -1,
                        new BinaryPredicateOperator(BinaryType.EQ,
                                idDate, ConstantOperator.createDate(LocalDateTime.of(2013, 12, 30, 0, 0, 0))),
                        ((OlapTable) table).getBaseIndexMetaId(),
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
                        ImmutableMap.of(idDate, new Column("id_date", DateType.DATE, true)),
                        ImmutableMap.of(new Column("id_date", DateType.DATE, true), idDate),
                        null, -1, null, ((OlapTable) table).getBaseIndexMetaId(),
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
        // the range keeps its share of the distinct values
        Assertions.assertEquals(12.8144, columnStatistic.getDistinctValuesCount(), 0.001);
        FeConstants.runningUnitTest = false;
    }

    @Test
    public void testLogicalOlapTableScanPartitionPrune2() {
        FeConstants.runningUnitTest = true;
        ColumnRefOperator idDate = columnRefFactory.create("id_date", DateType.DATE, true);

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
            partition.getDefaultPhysicalPartition().getLatestBaseIndex().setRowCount(1000);
        }

        LogicalOlapScanOperator olapScanOperator =
                new LogicalOlapScanOperator(table,
                        ImmutableMap.of(idDate, new Column("id_date", DateType.DATE, true)),
                        ImmutableMap.of(new Column("id_date", DateType.DATE, true), idDate), null, -1, null,
                        ((OlapTable) table).getBaseIndexMetaId(),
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
                        ImmutableMap.of(idDate, new Column("id_date", DateType.DATE, true)),
                        ImmutableMap.of(new Column("id_date", DateType.DATE, true), idDate), null, -1, null,
                        ((OlapTable) table).getBaseIndexMetaId(),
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
    public void testPredicateOnColumnPinnedToSingleValue() {
        // `d_year = 2000` narrows the range to one value but keeps its NDV; the same filter applied again, e.g. on a
        // CTE consumer, must keep every row instead of dividing by that NDV a second time
        Statistics input = Statistics.builder().setOutputRowCount(1000).build();
        ColumnStatistic pinned = new ColumnStatistic(2000, 2000, 0, 4, 202);
        Assertions.assertEquals(1000, BinaryPredicateStatisticCalculator.estimatePredicateRange(Optional.empty(),
                pinned, new StatisticRangeValues(2000, 2000, 1), input).getOutputRowCount(), 1e-6);
        // `col < 2000` / `col > 2000` are encoded as ranges including 2000 (with NaN NDV, as the LT / GT estimators
        // build them); they must not keep the pinned rows
        Assertions.assertEquals(1000.0 / 202, BinaryPredicateStatisticCalculator.estimatePredicateRange(
                Optional.empty(), pinned, new StatisticRangeValues(Double.NEGATIVE_INFINITY, 2000, Double.NaN), input)
                .getOutputRowCount(), 1e-6);
        Assertions.assertEquals(1000.0 / 202, BinaryPredicateStatisticCalculator.estimatePredicateRange(
                Optional.empty(), pinned, new StatisticRangeValues(2000, Double.POSITIVE_INFINITY, Double.NaN), input)
                .getOutputRowCount(), 1e-6);
        // outside the pinned value: nothing is kept (the row count is floored at 1)
        Assertions.assertTrue(BinaryPredicateStatisticCalculator.estimatePredicateRange(Optional.empty(),
                pinned, new StatisticRangeValues(2001, 2001, 1), input).getOutputRowCount() <= 1);
        // a string constant has no finite bounds, and a string column's min = max is only a placeholder
        Assertions.assertEquals(1000.0 / 202, BinaryPredicateStatisticCalculator.estimatePredicateRange(
                Optional.empty(), pinned, new StatisticRangeValues(Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY,
                        1), input).getOutputRowCount(), 1e-6);
        // a real range still keeps 1 / NDV of its rows for a single value
        ColumnStatistic spread = new ColumnStatistic(1900, 2100, 0, 4, 202);
        Assertions.assertEquals(1000.0 / 202, BinaryPredicateStatisticCalculator.estimatePredicateRange(
                Optional.empty(), spread, new StatisticRangeValues(2000, 2000, 1), input).getOutputRowCount(), 1e-6);
    }

    @Test
    public void testJoinEstimateWithMultiColumns() {
        // child 1 output column
        ColumnRefOperator v1 = columnRefFactory.create("v1", IntegerType.INT, true);
        ColumnRefOperator v2 = columnRefFactory.create("v2", IntegerType.INT, true);
        ColumnRefOperator v5 = columnRefFactory.create("v5", IntegerType.INT, true);
        // child 2 output column
        ColumnRefOperator v3 = columnRefFactory.create("v3", IntegerType.INT, true);
        ColumnRefOperator v4 = columnRefFactory.create("v4", IntegerType.INT, true);
        ColumnRefOperator v6 = columnRefFactory.create("v6", IntegerType.INT, true);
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
        // v1 = v3 and v2 = v4 as one composite key: 10000 * 20000 / max(50 * 50, 50 * 100)
        Assertions.assertEquals(40000.0, expressionContext.getStatistics().getOutputRowCount(), 0.0001);
        ConnectContext.get().getSessionVariable().setUseCompositeNdvJoinEstimate(false);
        try {
            statisticsCalculator.estimatorStats();
            Assertions.assertEquals(1800000.0, expressionContext.getStatistics().getOutputRowCount(), 0.0001);
        } finally {
            ConnectContext.get().getSessionVariable().setUseCompositeNdvJoinEstimate(true);
        }

        // on predicate : t0.v2 = t1.v4 and t0.v1 = t1.v3, the same predicates in the other order: middle ground
        // applies the larger selectivity first whatever the order, so the estimate must not change
        GroupExpression swappedExpression = new GroupExpression(
                new LogicalJoinOperator(JoinOperator.INNER_JOIN, new CompoundPredicateOperator(
                        CompoundPredicateOperator.CompoundType.AND, eqOnPredicate2, eqOnPredicate1)),
                Lists.newArrayList(childGroup1, childGroup2));
        swappedExpression.setGroup(new Group(2));
        ExpressionContext swappedContext = new ExpressionContext(swappedExpression);
        ConnectContext.get().getSessionVariable().setUseCorrelatedJoinEstimate(false);
        new StatisticsCalculator(swappedContext, columnRefFactory, optimizerContext).estimatorStats();
        Assertions.assertEquals(400000.0, swappedContext.getStatistics().getOutputRowCount(), 0.0001);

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
                        new CallOperator("add", IntegerType.BIGINT, Lists.newArrayList(v3, v4)));
        BinaryPredicateOperator eqOnPredicateWithAdd2 =
                new BinaryPredicateOperator(BinaryType.EQ, v2,
                        new CallOperator("add", IntegerType.BIGINT, Lists.newArrayList(v3, v4)));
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
    public void testJoinEstimateAppliesAllResidualPredicates() {
        ColumnRefOperator l1 = columnRefFactory.create("l1", IntegerType.INT, true);
        ColumnRefOperator l2 = columnRefFactory.create("l2", IntegerType.INT, true);
        ColumnRefOperator r1 = columnRefFactory.create("r1", IntegerType.INT, true);
        ColumnRefOperator r2 = columnRefFactory.create("r2", IntegerType.INT, true);
        ColumnRefOperator r3 = columnRefFactory.create("r3", IntegerType.INT, true);
        columnRefFactory.updateColumnToRelationIds(l1.getId(), 0);
        columnRefFactory.updateColumnToRelationIds(l2.getId(), 0);
        columnRefFactory.updateColumnToRelationIds(r1.getId(), 1);
        columnRefFactory.updateColumnToRelationIds(r2.getId(), 1);
        columnRefFactory.updateColumnToRelationIds(r3.getId(), 1);

        Statistics.Builder leftBuilder = Statistics.builder();
        leftBuilder.setOutputRowCount(10000);
        leftBuilder.addColumnStatistics(ImmutableMap.of(l1, new ColumnStatistic(0, 100, 0, 10, 50)));
        leftBuilder.addColumnStatistics(ImmutableMap.of(l2, new ColumnStatistic(0, 50, 0, 10, 50)));
        Group leftGroup = new Group(0);
        leftGroup.setStatistics(leftBuilder.build());
        leftGroup.setLogicalProperty(new LogicalProperty(new ColumnRefSet(Lists.newArrayList(l1, l2))));

        Statistics.Builder rightBuilder = Statistics.builder();
        rightBuilder.setOutputRowCount(20000);
        rightBuilder.addColumnStatistics(ImmutableMap.of(r1, new ColumnStatistic(0, 100, 0, 10, 100)));
        rightBuilder.addColumnStatistics(ImmutableMap.of(r2, new ColumnStatistic(0, 50, 0, 10, 50)));
        rightBuilder.addColumnStatistics(ImmutableMap.of(r3, new ColumnStatistic(0, 50, 0, 10, 50)));
        Group rightGroup = new Group(1);
        rightGroup.setStatistics(rightBuilder.build());
        rightGroup.setLogicalProperty(new LogicalProperty(new ColumnRefSet(Lists.newArrayList(r1, r2, r3))));

        BinaryPredicateOperator eq = new BinaryPredicateOperator(BinaryType.EQ, l1, r1);
        BinaryPredicateOperator ge = new BinaryPredicateOperator(BinaryType.GE, l2, r2);
        BinaryPredicateOperator le = new BinaryPredicateOperator(BinaryType.LE, l2, r3);

        // ON l1 = r1
        double eqRows = estimateJoin(JoinOperator.INNER_JOIN, eq, leftGroup, rightGroup).getOutputRowCount();
        Assertions.assertTrue(eqRows > 1);

        // ON l1 = r1 AND l2 >= r2: one column-to-column residual, unknown coefficient 0.5
        Statistics oneResidual =
                estimateJoin(JoinOperator.INNER_JOIN, Utils.compoundAnd(eq, ge), leftGroup, rightGroup);
        Assertions.assertEquals(eqRows * 0.5, oneResidual.getOutputRowCount(), 0.0001);

        // ON l1 = r1 AND l2 >= r2 AND l2 <= r3: both residuals must apply, 0.5 * 0.5
        Statistics twoResiduals =
                estimateJoin(JoinOperator.INNER_JOIN, Utils.compoundAnd(eq, ge, le), leftGroup, rightGroup);
        Assertions.assertEquals(eqRows * 0.25, twoResiduals.getOutputRowCount(), 0.0001);

        // ON l1 = r1 AND l2 <= 25 AND l2 >= r2: the constant range residual is not the last conjunct,
        // its column statistics narrowing must survive the following residual
        BinaryPredicateOperator constRange =
                new BinaryPredicateOperator(BinaryType.LE, l2, ConstantOperator.createInt(25));
        Statistics withConstRange =
                estimateJoin(JoinOperator.INNER_JOIN, Utils.compoundAnd(eq, constRange, ge), leftGroup, rightGroup);
        Assertions.assertEquals(25, withConstRange.getColumnStatistic(l2).getMaxValue(), 0.0001);
        Assertions.assertTrue(withConstRange.getOutputRowCount() < oneResidual.getOutputRowCount());
    }

    @Test
    public void testNotFoundColumnStatistics() {
        ColumnRefOperator v1 = columnRefFactory.create("v1", IntegerType.INT, true);
        ColumnRefOperator v2 = columnRefFactory.create("v2", IntegerType.INT, true);

        ColumnRefOperator v3 = columnRefFactory.create("v3", IntegerType.INT, true);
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
        ColumnRefOperator outerJoinKey = columnRefFactory.create("nullable_col", IntegerType.INT, true);
        ColumnRefOperator outerOtherCol = columnRefFactory.create("other_col", IntegerType.INT, true);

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

        ColumnRefOperator innerKey = columnRefFactory.create("dim_id", IntegerType.INT, true);
        ColumnRefOperator innerVal = columnRefFactory.create("dim_val", IntegerType.INT, true);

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
    public void testOuterJoinKeepsPreservedKeyDomain(OuterJoin outerJoin) {
        // GIVEN
        // A big preserved side whose key spans a wide range, joined to a tiny side with 32 distinct keys,
        // like `member LEFT JOIN confirmation ON member.contact_id = confirmation.contact_id WHERE confirmation.x IS NULL`.
        ColumnRefOperator outerKey = columnRefFactory.create("contact_id", IntegerType.BIGINT, true);
        Statistics.Builder outerBuilder = Statistics.builder();
        outerBuilder.setOutputRowCount(106_421_169);
        outerBuilder.addColumnStatistics(ImmutableMap.of(
                outerKey, new ColumnStatistic(0, 771_126_758, 0.007, 8, 106_421_169)));
        Group outerGroup = new Group(0);
        outerGroup.setStatistics(outerBuilder.build());
        outerGroup.setLogicalProperty(new LogicalProperty(new ColumnRefSet(Lists.newArrayList(outerKey))));

        ColumnRefOperator innerKey = columnRefFactory.create("employment_id", IntegerType.BIGINT, true);
        Statistics.Builder innerBuilder = Statistics.builder();
        innerBuilder.setOutputRowCount(38);
        innerBuilder.addColumnStatistics(ImmutableMap.of(
                innerKey, new ColumnStatistic(2238, 747_550_773, 0, 8, 32)));
        Group innerGroup = new Group(1);
        innerGroup.setStatistics(innerBuilder.build());
        innerGroup.setLogicalProperty(new LogicalProperty(new ColumnRefSet(Lists.newArrayList(innerKey))));

        boolean left = outerJoin == OuterJoin.LEFT_OUTER_JOIN;
        LogicalJoinOperator joinOp = new LogicalJoinOperator(
                left ? JoinOperator.LEFT_OUTER_JOIN : JoinOperator.RIGHT_OUTER_JOIN,
                left ? new BinaryPredicateOperator(BinaryType.EQ, outerKey, innerKey)
                        : new BinaryPredicateOperator(BinaryType.EQ, innerKey, outerKey));
        GroupExpression groupExpr = new GroupExpression(joinOp,
                left ? Lists.newArrayList(outerGroup, innerGroup) : Lists.newArrayList(innerGroup, outerGroup));
        groupExpr.setGroup(new Group(2));
        ExpressionContext exprCtx = new ExpressionContext(groupExpr);
        StatisticsCalculator calc = new StatisticsCalculator(exprCtx, columnRefFactory, optimizerContext);

        // WHEN
        calc.estimatorStats();
        ColumnStatistic outerKeyAfterJoin = exprCtx.getStatistics().getColumnStatistic(outerKey);

        // THEN
        // Every preserved row survives, so the preserved key keeps its own range and ndv instead of the
        // 32 values of the other side; a GROUP BY on it must not be estimated at a few dozen rows.
        Assertions.assertEquals(106_421_169, outerKeyAfterJoin.getDistinctValuesCount(), 1);
        Assertions.assertEquals(0, outerKeyAfterJoin.getMinValue(), 0.001);
        Assertions.assertEquals(771_126_758, outerKeyAfterJoin.getMaxValue(), 0.001);
        Assertions.assertEquals(0.007, outerKeyAfterJoin.getNullsFraction(), 0.001);
    }

    @ParameterizedTest
    @EnumSource(value = OuterJoin.class)
    public void testOuterJoinEqForNullDoesNotTreatNullKeysAsUnmatched(OuterJoin outerJoin) {
        // GIVEN
        final var outerJoinKey = columnRefFactory.create("outer_key", IntegerType.INT, true);
        final var outerOtherCol = columnRefFactory.create("outer_other_col", IntegerType.INT, true);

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

        final var innerKey = columnRefFactory.create("inner_id", IntegerType.INT, true);
        final var innerVal = columnRefFactory.create("inner_val", IntegerType.INT, true);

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

        final var leftKey = columnRefFactory.create("left_key", FloatType.DOUBLE, true);
        final var leftVal = columnRefFactory.create("left_val", IntegerType.INT, true);
        final var rightKey = columnRefFactory.create("right_key", FloatType.DOUBLE, true);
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
            // restorePreservedKeys discards the histogram of a known preserved key, and restoring the other
            // preserved columns does not bring it back.
            Assertions.assertNull(rightKeyStat.getHistogram());
        }
    }

    @Test
    public void testLeftJoinInnerSideNullFractionReflectsResultNulls() {
        // GIVEN
        // LEFT JOIN where outer key has high null fraction and inner has UNKNOWN stats on one eq col,
        // triggering innerRowCount = outerRowCount. Inner-side null fraction should still reflect the high null fraction.
        final var outerKey = columnRefFactory.create("outer_key", IntegerType.BIGINT, true);
        final var outerCol = columnRefFactory.create("outer_col", IntegerType.BIGINT, true);
        final var innerKey = columnRefFactory.create("inner_key", IntegerType.BIGINT, true);
        final var innerCol = columnRefFactory.create("inner_col", IntegerType.BIGINT, true);
        final var innerVal = columnRefFactory.create("val", VarcharType.VARCHAR, true);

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
        final var outerKey = columnRefFactory.create("outer_key", IntegerType.BIGINT, true);
        final var innerKey = columnRefFactory.create("inner_key", IntegerType.BIGINT, true);
        final var innerVal = columnRefFactory.create("inner_val", IntegerType.BIGINT, true);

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
        final var outerKey = columnRefFactory.create("outer_key", IntegerType.BIGINT, true);
        final var innerKey = columnRefFactory.create("inner_key", IntegerType.BIGINT, true);
        final var innerVal = columnRefFactory.create("inner_val", IntegerType.BIGINT, true);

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
        final var outerKey = columnRefFactory.create("outer_key", IntegerType.BIGINT, true);
        final var outerCol = columnRefFactory.create("outer_col", IntegerType.BIGINT, true);
        final var innerKey = columnRefFactory.create("inner_key", IntegerType.BIGINT, true);
        final var innerVal = columnRefFactory.create("inner_val", IntegerType.BIGINT, true);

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
     * Statistics borrowed for an unknown key only price the join: the key of an outer join's preserved side keeps its
     * unknown statistics in the output, because unmatched rows keep values outside the lender's domain. Here l.k is
     * all 100 (unknown) and r.k is all 1 (NDV 1); the row count equals the full-statistics estimate L * R / 1.
     */
    @Test
    public void testOuterJoinPreservedKeyDoesNotKeepBorrowedStatistics() {
        final var lk = columnRefFactory.create("lk", IntegerType.BIGINT, true);
        final var rk = columnRefFactory.create("rk", IntegerType.BIGINT, true);
        final var unknownGroup = new Group(0);
        unknownGroup.setStatistics(Statistics.builder().setOutputRowCount(1000)
                .addColumnStatistics(ImmutableMap.of(lk, ColumnStatistic.unknown())).build());
        unknownGroup.setLogicalProperty(new LogicalProperty(new ColumnRefSet(Lists.newArrayList(lk))));
        final var knownGroup = new Group(1);
        knownGroup.setStatistics(Statistics.builder().setOutputRowCount(1000)
                .addColumnStatistics(ImmutableMap.of(rk, new ColumnStatistic(1, 1, 0, 8, 1))).build());
        knownGroup.setLogicalProperty(new LogicalProperty(new ColumnRefSet(Lists.newArrayList(rk))));

        // l LEFT JOIN r and r RIGHT JOIN l: l.k is preserved and stays unknown
        for (boolean unknownOnLeft : new boolean[] {true, false}) {
            JoinOperator joinType = unknownOnLeft ? JoinOperator.LEFT_OUTER_JOIN : JoinOperator.RIGHT_OUTER_JOIN;
            var groupExpr = new GroupExpression(new LogicalJoinOperator(joinType,
                    new BinaryPredicateOperator(BinaryType.EQ, lk, rk)), unknownOnLeft ?
                    Lists.newArrayList(unknownGroup, knownGroup) : Lists.newArrayList(knownGroup, unknownGroup));
            groupExpr.setGroup(new Group(2));
            var ctx = new ExpressionContext(groupExpr);
            new StatisticsCalculator(ctx, columnRefFactory, optimizerContext).estimatorStats();
            Assertions.assertEquals(1000000, ctx.getStatistics().getOutputRowCount(), 1, joinType.toString());
            Assertions.assertTrue(ctx.getStatistics().getColumnStatistic(lk).isUnknown(), joinType.toString());
        }

        // inner join: every output l.k matches an r.k, so the borrowed statistics stay
        var groupExpr = new GroupExpression(new LogicalJoinOperator(JoinOperator.INNER_JOIN,
                new BinaryPredicateOperator(BinaryType.EQ, lk, rk)), Lists.newArrayList(unknownGroup, knownGroup));
        groupExpr.setGroup(new Group(2));
        var ctx = new ExpressionContext(groupExpr);
        new StatisticsCalculator(ctx, columnRefFactory, optimizerContext).estimatorStats();
        ColumnStatistic innerKey = ctx.getStatistics().getColumnStatistic(lk);
        Assertions.assertFalse(innerKey.isUnknown());
        Assertions.assertEquals(1, innerKey.getMaxValue(), 0);
        Assertions.assertEquals(1, innerKey.getDistinctValuesCount(), 0);
    }

    /**
     * An equi-join key unknown on one side only borrows the known side's statistics, so a many-to-many join is
     * estimated as L * R / ndv(known) instead of max(L, R). Keys unknown on both sides keep the old fallback.
     */
    @Test
    public void testInnerJoinKeyUnknownOnOneSideBorrowsKnownSide() {
        final var leftKey = columnRefFactory.create("left_key", IntegerType.BIGINT, true);
        final var rightKey = columnRefFactory.create("right_key", IntegerType.BIGINT, true);
        final var rightKey2 = columnRefFactory.create("right_key2", IntegerType.BIGINT, true);

        final var leftGroup = new Group(0);
        leftGroup.setStatistics(Statistics.builder().setOutputRowCount(10000)
                .addColumnStatistics(ImmutableMap.of(leftKey, ColumnStatistic.unknown())).build());
        leftGroup.setLogicalProperty(new LogicalProperty(new ColumnRefSet(Lists.newArrayList(leftKey))));

        final var rightGroup = new Group(1);
        rightGroup.setStatistics(Statistics.builder().setOutputRowCount(5000)
                .addColumnStatistics(ImmutableMap.of(
                        rightKey, new ColumnStatistic(1, 100, 0, 8, 100),
                        rightKey2, ColumnStatistic.unknown())).build());
        rightGroup.setLogicalProperty(new LogicalProperty(new ColumnRefSet(Lists.newArrayList(rightKey, rightKey2))));

        // one side known: 10000 * 5000 / 100
        var groupExpr = new GroupExpression(new LogicalJoinOperator(JoinOperator.INNER_JOIN,
                new BinaryPredicateOperator(BinaryType.EQ, leftKey, rightKey)), Lists.newArrayList(leftGroup, rightGroup));
        groupExpr.setGroup(new Group(2));
        var ctx = new ExpressionContext(groupExpr);
        new StatisticsCalculator(ctx, columnRefFactory, optimizerContext).estimatorStats();
        Assertions.assertEquals(500000, ctx.getStatistics().getOutputRowCount(), 1);
        Assertions.assertFalse(ctx.getStatistics().getColumnStatistic(leftKey).isUnknown());

        // both sides unknown: max(L, R)
        groupExpr = new GroupExpression(new LogicalJoinOperator(JoinOperator.INNER_JOIN,
                new BinaryPredicateOperator(BinaryType.EQ, leftKey, rightKey2)), Lists.newArrayList(leftGroup, rightGroup));
        groupExpr.setGroup(new Group(2));
        ctx = new ExpressionContext(groupExpr);
        new StatisticsCalculator(ctx, columnRefFactory, optimizerContext).estimatorStats();
        Assertions.assertEquals(10000, ctx.getStatistics().getOutputRowCount(), 1);
    }

    @ParameterizedTest
    @EnumSource(value = OuterJoin.class)
    public void testOuterJoinRepeatedMatchesKeepPreservedKeyDomain(OuterJoin outerJoin) {
        ColumnRefOperator outerKey = columnRefFactory.create("outer_key", IntegerType.BIGINT, true);
        ColumnRefOperator innerKey = columnRefFactory.create("inner_key", IntegerType.BIGINT, true);
        Group outer = joinChild(0, 1000, ImmutableMap.of(outerKey,
                new ColumnStatistic(0, 1000, 0.1, 8, 800)));
        Group inner = joinChild(1, 100_000, ImmutableMap.of(innerKey,
                new ColumnStatistic(100, 200, 0, 8, 100)));
        boolean left = outerJoin == OuterJoin.LEFT_OUTER_JOIN;
        Statistics joined = estimateJoin(left ? JoinOperator.LEFT_OUTER_JOIN : JoinOperator.RIGHT_OUTER_JOIN,
                new BinaryPredicateOperator(BinaryType.EQ, outerKey, innerKey),
                left ? outer : inner, left ? inner : outer);

        Assertions.assertTrue(joined.getOutputRowCount() > 1000);
        ColumnStatistic key = joined.getColumnStatistic(outerKey);
        Assertions.assertEquals(800, key.getDistinctValuesCount(), 0.001);
        Assertions.assertEquals(0, key.getMinValue(), 0.001);
        Assertions.assertEquals(1000, key.getMaxValue(), 0.001);
        // Preserve main's existing scaling when matches multiply the output rows.
        Assertions.assertEquals(100.0 / joined.getOutputRowCount(), key.getNullsFraction(), 0.000001);
    }

    @ParameterizedTest
    @EnumSource(value = JoinOperator.class, names = {"LEFT_OUTER_JOIN", "RIGHT_OUTER_JOIN", "FULL_OUTER_JOIN"})
    public void testOuterJoinPreservesStringBoundsForRangeDerivation(JoinOperator joinType) {
        ColumnRefOperator leftKey = columnRefFactory.create("left_key", VarcharType.VARCHAR, true);
        ColumnRefOperator rightKey = columnRefFactory.create("right_key", VarcharType.VARCHAR, true);
        ColumnStatistic leftStatistic = ColumnStatistic.builder().setMinString("a").setMaxString("z")
                .setDistinctValuesCount(1000).setNullsFraction(0.1).setAverageRowSize(8).build();
        ColumnStatistic rightStatistic = ColumnStatistic.builder().setMinString("m").setMaxString("t")
                .setDistinctValuesCount(100).setNullsFraction(0.2).setAverageRowSize(8).build();
        Group left = joinChild(0, 10_000, ImmutableMap.of(leftKey, leftStatistic));
        Group right = joinChild(1, 10_000, ImmutableMap.of(rightKey, rightStatistic));
        BinaryPredicateOperator equality = new BinaryPredicateOperator(BinaryType.EQ, leftKey, rightKey);
        boolean correlatedEstimate = connectContext.getSessionVariable().isUseCorrelatedJoinEstimate();
        boolean deriveRange = connectContext.getSessionVariable().enableCboDeriveRangeJoinPredicate();
        try {
            connectContext.getSessionVariable().setUseCorrelatedJoinEstimate(true);
            connectContext.getSessionVariable().setCboDeriveRangeJoinPredicate(true);
            Statistics joined = estimateJoin(joinType, equality, left, right);
            // Repeated matches avoid input-statistic restoration by the nullable-side padding loop.
            Assertions.assertEquals(72_000, joined.getOutputRowCount(), 0.001);
            for (ColumnRefOperator key : List.of(leftKey, rightKey)) {
                ColumnStatistic original = key == leftKey ? leftStatistic : rightStatistic;
                ColumnStatistic actual = joined.getColumnStatistic(key);
                boolean preserved = joinType.isFullOuterJoin() ||
                        (joinType.isLeftOuterJoin() ? key == leftKey : key == rightKey);
                Assertions.assertEquals(preserved ? original.getMinString() : null, actual.getMinString());
                Assertions.assertEquals(preserved ? original.getMaxString() : null, actual.getMaxString());
                Assertions.assertEquals(preserved ? original.getNullsFraction() * 10_000 / 72_000 : 0,
                        actual.getNullsFraction(), 0.000001);
            }
            Statistics innerJoined = estimateJoin(JoinOperator.INNER_JOIN, equality, left, right);
            for (ColumnRefOperator key : List.of(leftKey, rightKey)) {
                Assertions.assertNull(innerJoined.getColumnStatistic(key).getMinString());
                Assertions.assertNull(innerJoined.getColumnStatistic(key).getMaxString());
            }

            ColumnRefOperator preservedKey = joinType.isRightOuterJoin() ? rightKey : leftKey;
            ColumnStatistic original = preservedKey == leftKey ? leftStatistic : rightStatistic;
            OptExpression outer = OptExpression.create(new LogicalJoinOperator(joinType, equality),
                    OptExpression.create(new LogicalValuesOperator(List.of(leftKey))),
                    OptExpression.create(new LogicalValuesOperator(List.of(rightKey))));
            outer.setLogicalProperty(new LogicalProperty(new ColumnRefSet(List.of(leftKey, rightKey))));
            outer.setStatistics(joined);
            ColumnRefOperator lower = columnRefFactory.create("lower", VarcharType.VARCHAR, true);
            ColumnRefOperator upper = columnRefFactory.create("upper", VarcharType.VARCHAR, true);
            OptExpression bounds = OptExpression.create(new LogicalValuesOperator(List.of(lower, upper)));
            bounds.deriveLogicalPropertyItself();
            bounds.setStatistics(Statistics.builder().setOutputRowCount(1)
                    .addColumnStatistic(lower, ColumnStatistic.unknown())
                    .addColumnStatistic(upper, ColumnStatistic.unknown()).build());
            ScalarOperator range = Utils.compoundAnd(
                    new BinaryPredicateOperator(BinaryType.GT, preservedKey, lower),
                    new BinaryPredicateOperator(BinaryType.LT, preservedKey, upper));
            OptExpression rangeJoin = OptExpression.create(new LogicalJoinOperator(JoinOperator.INNER_JOIN, range),
                    outer, bounds);
            DeriveRangeJoinPredicateRule rule = new DeriveRangeJoinPredicateRule();
            Assertions.assertTrue(rule.check(rangeJoin, optimizerContext));
            List<OptExpression> rewritten = rule.transform(rangeJoin, optimizerContext);
            Assertions.assertEquals(1, rewritten.size());
            Assertions.assertEquals(Utils.compoundAnd(
                    new BinaryPredicateOperator(BinaryType.LE, lower,
                            new ConstantOperator(original.getMaxString(), StringType.STRING)),
                    new BinaryPredicateOperator(BinaryType.GE, upper,
                            new ConstantOperator(original.getMinString(), StringType.STRING))),
                    rewritten.get(0).inputAt(1).getOp().getPredicate());
        } finally {
            connectContext.getSessionVariable().setUseCorrelatedJoinEstimate(correlatedEstimate);
            connectContext.getSessionVariable().setCboDeriveRangeJoinPredicate(deriveRange);
        }
    }

    @Test
    public void testFullOuterJoinKeepsBothKeyDomainsWithRepeatedMatches() {
        ColumnRefOperator leftKey = columnRefFactory.create("left_key", IntegerType.BIGINT, true);
        ColumnRefOperator rightKey = columnRefFactory.create("right_key", IntegerType.BIGINT, true);
        Group left = joinChild(0, 10_000, ImmutableMap.of(leftKey,
                new ColumnStatistic(0, 1000, 0.1, 8, 1000)));
        Group right = joinChild(1, 10_000, ImmutableMap.of(rightKey,
                new ColumnStatistic(500, 1500, 0.2, 8, 1000)));
        Statistics joined = estimateJoin(JoinOperator.FULL_OUTER_JOIN,
                new BinaryPredicateOperator(BinaryType.EQ, leftKey, rightKey), left, right);

        Assertions.assertTrue(joined.getOutputRowCount() > 10_000);
        ColumnStatistic leftStat = joined.getColumnStatistic(leftKey);
        ColumnStatistic rightStat = joined.getColumnStatistic(rightKey);
        Assertions.assertEquals(1000, leftStat.getDistinctValuesCount(), 0.001);
        Assertions.assertEquals(0, leftStat.getMinValue(), 0.001);
        Assertions.assertEquals(1000, leftStat.getMaxValue(), 0.001);
        Assertions.assertEquals(1000, rightStat.getDistinctValuesCount(), 0.001);
        Assertions.assertEquals(500, rightStat.getMinValue(), 0.001);
        Assertions.assertEquals(1500, rightStat.getMaxValue(), 0.001);
        Assertions.assertEquals(1000.0 / joined.getOutputRowCount(), leftStat.getNullsFraction(), 0.000001);
        Assertions.assertEquals(2000.0 / joined.getOutputRowCount(), rightStat.getNullsFraction(), 0.000001);
    }

    @ParameterizedTest
    @EnumSource(value = OuterJoin.class)
    public void testOuterJoinHistogramDoesNotDiscardUnmatchedKeyRange(OuterJoin outerJoin) {
        ColumnRefOperator outerKey = columnRefFactory.create("outer_key", IntegerType.BIGINT, true);
        ColumnRefOperator innerKey = columnRefFactory.create("inner_key", IntegerType.BIGINT, true);
        ColumnStatistic outerStatistic = uniformHistogramStatistic(0, 1000, 1000);
        ColumnStatistic innerStatistic = uniformHistogramStatistic(100, 200, 100);
        Group outer = joinChild(0, 1000, ImmutableMap.of(outerKey, outerStatistic));
        Group inner = joinChild(1, 100, ImmutableMap.of(innerKey, innerStatistic));
        boolean histogramEnabled = connectContext.getSessionVariable().isCboEnableHistogramJoinEstimation();
        boolean correlatedEstimate = connectContext.getSessionVariable().isUseCorrelatedJoinEstimate();
        try {
            connectContext.getSessionVariable().setCboEnableHistogramJoinEstimation(true);
            connectContext.getSessionVariable().setUseCorrelatedJoinEstimate(true);
            boolean left = outerJoin == OuterJoin.LEFT_OUTER_JOIN;
            Statistics joined = estimateJoin(left ? JoinOperator.LEFT_OUTER_JOIN : JoinOperator.RIGHT_OUTER_JOIN,
                    new BinaryPredicateOperator(BinaryType.EQ, outerKey, innerKey),
                    left ? outer : inner, left ? inner : outer);
            ColumnStatistic preserved = joined.getColumnStatistic(outerKey);
            Assertions.assertNull(preserved.getHistogram());
            Assertions.assertEquals(0, preserved.getMinValue(), 0.001);
            Assertions.assertEquals(1000, preserved.getMaxValue(), 0.001);
            Assertions.assertEquals(1000, preserved.getDistinctValuesCount(), 0.001);
            Statistics filtered = PredicateStatisticsCalculator.statisticsCalculate(
                    new BinaryPredicateOperator(BinaryType.LT, outerKey, ConstantOperator.createBigint(100)), joined);
            Assertions.assertEquals(100, filtered.getOutputRowCount(), 0.001,
                    "Unmatched keys below the inner range still retain their selectivity");

            // Preserve the nullable side's existing statistics and null-padding behavior.
            ColumnStatistic nullable = joined.getColumnStatistic(innerKey);
            Assertions.assertSame(innerStatistic.getHistogram(), nullable.getHistogram());
            Assertions.assertEquals(0.9, nullable.getNullsFraction(), 0.001);

            // Inner joins continue to carry the histogram of the matching key intersection.
            Statistics innerJoined = estimateJoin(JoinOperator.INNER_JOIN,
                    new BinaryPredicateOperator(BinaryType.EQ, outerKey, innerKey), outer, inner);
            for (ColumnRefOperator key : List.of(outerKey, innerKey)) {
                Histogram histogram = innerJoined.getColumnStatistic(key).getHistogram();
                Assertions.assertNotNull(histogram);
                Assertions.assertEquals(100, histogram.getBuckets().get(0).getLower(), 0.001);
                Assertions.assertEquals(200, histogram.getBuckets().get(0).getUpper(), 0.001);
            }
        } finally {
            connectContext.getSessionVariable().setCboEnableHistogramJoinEstimation(histogramEnabled);
            connectContext.getSessionVariable().setUseCorrelatedJoinEstimate(correlatedEstimate);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testFullOuterJoinRestoresHistogramsAfterBothNullPaddingPasses(boolean histogramEnabled) {
        ColumnRefOperator leftKey = columnRefFactory.create("left_key", IntegerType.BIGINT, true);
        ColumnRefOperator rightKey = columnRefFactory.create("right_key", IntegerType.BIGINT, true);
        Group left = joinChild(0, 1000, ImmutableMap.of(leftKey, uniformHistogramStatistic(0, 1000, 1000)));
        Group right = joinChild(1, 1000, ImmutableMap.of(rightKey, uniformHistogramStatistic(500, 1500, 1000)));
        boolean originalHistogramEnabled = connectContext.getSessionVariable().isCboEnableHistogramJoinEstimation();
        boolean correlatedEstimate = connectContext.getSessionVariable().isUseCorrelatedJoinEstimate();
        try {
            connectContext.getSessionVariable().setCboEnableHistogramJoinEstimation(histogramEnabled);
            connectContext.getSessionVariable().setUseCorrelatedJoinEstimate(true);
            Statistics joined = estimateJoin(JoinOperator.FULL_OUTER_JOIN,
                    new BinaryPredicateOperator(BinaryType.EQ, leftKey, rightKey), left, right);
            ColumnStatistic leftStatistic = joined.getColumnStatistic(leftKey);
            ColumnStatistic rightStatistic = joined.getColumnStatistic(rightKey);
            Assertions.assertNull(leftStatistic.getHistogram());
            Assertions.assertNull(rightStatistic.getHistogram());
            Assertions.assertEquals(0, leftStatistic.getMinValue(), 0.001);
            Assertions.assertEquals(1000, leftStatistic.getMaxValue(), 0.001);
            Assertions.assertEquals(500, rightStatistic.getMinValue(), 0.001);
            Assertions.assertEquals(1500, rightStatistic.getMaxValue(), 0.001);
            if (histogramEnabled) {
                // Both sides have unmatched rows, so the second null-padding pass must preserve the first fix.
                Assertions.assertTrue(leftStatistic.getNullsFraction() > 0);
                Assertions.assertTrue(rightStatistic.getNullsFraction() > 0);
            }
            Statistics leftFiltered = PredicateStatisticsCalculator.statisticsCalculate(
                    new BinaryPredicateOperator(BinaryType.LT, leftKey, ConstantOperator.createBigint(500)), joined);
            Statistics rightFiltered = PredicateStatisticsCalculator.statisticsCalculate(
                    new BinaryPredicateOperator(BinaryType.GT, rightKey, ConstantOperator.createBigint(1000)), joined);
            Assertions.assertEquals(500, leftFiltered.getOutputRowCount(), 0.001);
            Assertions.assertEquals(500, rightFiltered.getOutputRowCount(), 0.001);
        } finally {
            connectContext.getSessionVariable().setCboEnableHistogramJoinEstimation(originalHistogramEnabled);
            connectContext.getSessionVariable().setUseCorrelatedJoinEstimate(correlatedEstimate);
        }
    }

    private static ColumnStatistic uniformHistogramStatistic(double min, double max, long rows) {
        Histogram histogram = new Histogram(List.of(new Bucket(min, max, rows, 1L)), Map.of());
        return ColumnStatistic.builder().setMinValue(min).setMaxValue(max).setDistinctValuesCount(rows)
                .setNullsFraction(0).setAverageRowSize(8).setHistogram(histogram).build();
    }

    @Test
    public void testOuterJoinDomainRestorationRespectsDisabledHistograms() {
        ColumnRefOperator leftKey = columnRefFactory.create("left_key", IntegerType.BIGINT, true);
        ColumnRefOperator rightKey = columnRefFactory.create("right_key", IntegerType.BIGINT, true);
        Histogram histogram = new Histogram(List.of(new Bucket(0, 1000, 1000L, 1L)), Map.of());
        Group left = joinChild(0, 1000, ImmutableMap.of(leftKey,
                ColumnStatistic.builder().setMinValue(0).setMaxValue(1000).setDistinctValuesCount(1000)
                        .setHistogram(histogram).build()));
        Group right = joinChild(1, 10, ImmutableMap.of(rightKey,
                new ColumnStatistic(100, 110, 0, 8, 10)));
        boolean histogramEnabled = connectContext.getSessionVariable().isCboEnableHistogramJoinEstimation();
        try {
            connectContext.getSessionVariable().setCboEnableHistogramJoinEstimation(false);
            Statistics joined = estimateJoin(JoinOperator.LEFT_OUTER_JOIN,
                    new BinaryPredicateOperator(BinaryType.EQ, leftKey, rightKey), left, right);
            Assertions.assertNull(joined.getColumnStatistic(leftKey).getHistogram());
        } finally {
            connectContext.getSessionVariable().setCboEnableHistogramJoinEstimation(histogramEnabled);
        }
    }

    private Statistics estimateJoin(JoinOperator joinType, ScalarOperator onPredicate, Group leftGroup,
                                    Group rightGroup) {
        GroupExpression groupExpr = new GroupExpression(new LogicalJoinOperator(joinType, onPredicate),
                Lists.newArrayList(leftGroup, rightGroup));
        groupExpr.setGroup(new Group(2));
        ExpressionContext ctx = new ExpressionContext(groupExpr);
        new StatisticsCalculator(ctx, columnRefFactory, optimizerContext).estimatorStats();
        return ctx.getStatistics();
    }

    private static Group joinChild(int id, double rowCount, Map<ColumnRefOperator, ColumnStatistic> columns) {
        Group group = new Group(id);
        group.setStatistics(Statistics.builder().setOutputRowCount(rowCount).addColumnStatistics(columns).build());
        group.setLogicalProperty(new LogicalProperty(new ColumnRefSet(Lists.newArrayList(columns.keySet()))));
        return group;
    }

    // Multi-key equi join: the driving predicate estimate is capped by L * R / max(composite NDV of each side)
    @Test
    public void testMultiKeyJoinCappedByCompositeNdv() {
        SessionVariable sessionVariable = connectContext.getSessionVariable();
        boolean correlatedEstimate = sessionVariable.isUseCorrelatedJoinEstimate();
        final var leftKey1 = columnRefFactory.create("left_key1", IntegerType.BIGINT, true);
        final var leftKey2 = columnRefFactory.create("left_key2", IntegerType.BIGINT, true);
        final var rightKey1 = columnRefFactory.create("right_key1", IntegerType.BIGINT, true);
        final var rightKey2 = columnRefFactory.create("right_key2", IntegerType.BIGINT, true);
        ColumnStatistic ndv1000 = new ColumnStatistic(1, 1000, 0, 8, 1000);
        ColumnStatistic ndv500 = new ColumnStatistic(1, 1000, 0, 8, 500);
        // left: 1000 * 1000 is below its 1e7 rows; right: 500 * 500 exceeds its 1e5 rows, so its NDV is 1e5
        Group left = joinChild(0, 1e7, ImmutableMap.of(leftKey1, ndv1000, leftKey2, ndv1000));
        Group right = joinChild(1, 1e5, ImmutableMap.of(rightKey1, ndv500, rightKey2, ndv500));
        BinaryPredicateOperator eq1 = new BinaryPredicateOperator(BinaryType.EQ, leftKey1, rightKey1);
        // written with the sides swapped
        BinaryPredicateOperator eq2 = new BinaryPredicateOperator(BinaryType.EQ, rightKey2, leftKey2);
        ScalarOperator on = Utils.compoundAnd(eq1, eq2);
        double driving = 1e7 * 1e5 / 1000 * 0.9;
        try {
            sessionVariable.setUseCorrelatedJoinEstimate(true);
            Assertions.assertEquals(1e7 * 1e5 / 1e6,
                    estimateJoin(JoinOperator.INNER_JOIN, on, left, right).getOutputRowCount(), 1);
            // only one key: untouched
            Assertions.assertEquals(1e7 * 1e5 / 1000,
                    estimateJoin(JoinOperator.INNER_JOIN, eq1, left, right).getOutputRowCount(), 1);

            // both products exceed the rows of their side: the NDV is limited to the rows, 1e4 * 1e5 / 1e5
            Group smallLeft = joinChild(0, 1e4, ImmutableMap.of(leftKey1, ndv1000, leftKey2, ndv1000));
            Assertions.assertEquals(1e4,
                    estimateJoin(JoinOperator.INNER_JOIN, on, smallLeft, right).getOutputRowCount(), 1);
            // an anti join keeps the left rows not matched, a semi join emits no more than the matched ones
            Group tinyRight = joinChild(1, 1e3, ImmutableMap.of(rightKey1, ndv500, rightKey2, ndv500));
            Assertions.assertEquals(1e4 - 1e3,
                    estimateJoin(JoinOperator.LEFT_ANTI_JOIN, on, smallLeft, tinyRight).getOutputRowCount(), 1);
            Assertions.assertEquals(1e3,
                    estimateJoin(JoinOperator.LEFT_SEMI_JOIN, on, smallLeft, tinyRight).getOutputRowCount(), 1);
            Assertions.assertEquals(1e4,
                    estimateJoin(JoinOperator.LEFT_OUTER_JOIN, on, smallLeft, tinyRight).getOutputRowCount(), 1);

            // the same left column twice counts once: 1e7 * 1e5 / max(1000, 1e5)
            BinaryPredicateOperator sameLeft = new BinaryPredicateOperator(BinaryType.EQ, leftKey1, rightKey2);
            Assertions.assertEquals(1e7,
                    estimateJoin(JoinOperator.INNER_JOIN, Utils.compoundAnd(eq1, sameLeft), left, right)
                            .getOutputRowCount(), 1);

            // a key that is an expression: no cap
            CallOperator add = new CallOperator("add", IntegerType.BIGINT,
                    Lists.newArrayList(rightKey2, ConstantOperator.createBigint(1)));
            Assertions.assertTrue(estimateJoin(JoinOperator.INNER_JOIN,
                    Utils.compoundAnd(eq1, new BinaryPredicateOperator(BinaryType.EQ, leftKey2, add)), left, right)
                    .getOutputRowCount() >= driving - 1);

            // a null-safe key: NULLs match each other, no cap
            ScalarOperator nullSafe = Utils.compoundAnd(eq1,
                    new BinaryPredicateOperator(BinaryType.EQ_FOR_NULL, leftKey2, rightKey2));
            Assertions.assertTrue(estimateJoin(JoinOperator.INNER_JOIN, nullSafe, left, right)
                    .getOutputRowCount() >= driving - 1);

            // a key unknown on one side borrows the other side's statistics, but gets no cap
            Group unknownRight = joinChild(1, 1e5,
                    ImmutableMap.of(rightKey1, ndv500, rightKey2, ColumnStatistic.unknown()));
            Assertions.assertEquals(driving,
                    estimateJoin(JoinOperator.INNER_JOIN, on, left, unknownRight).getOutputRowCount(), 1);

            sessionVariable.setUseCompositeNdvJoinEstimate(false);
            Assertions.assertEquals(driving,
                    estimateJoin(JoinOperator.INNER_JOIN, on, left, right).getOutputRowCount(), 1);

            // the cap belongs to the correlated estimate, the other one stays as it was
            sessionVariable.setUseCorrelatedJoinEstimate(false);
            double middleGround = estimateJoin(JoinOperator.INNER_JOIN, on, left, right).getOutputRowCount();
            sessionVariable.setUseCompositeNdvJoinEstimate(true);
            Assertions.assertEquals(middleGround,
                    estimateJoin(JoinOperator.INNER_JOIN, on, left, right).getOutputRowCount(), 0);
        } finally {
            sessionVariable.setUseCompositeNdvJoinEstimate(true);
            sessionVariable.setUseCorrelatedJoinEstimate(correlatedEstimate);
        }
    }

    // The combined NDV collected for exactly the key columns of a side replaces the product of their NDVs
    @Test
    public void testCompositeNdvUsesCombinedStats() {
        SessionVariable sessionVariable = connectContext.getSessionVariable();
        boolean correlatedEstimate = sessionVariable.isUseCorrelatedJoinEstimate();
        final var leftTenant = columnRefFactory.create("left_tenant", IntegerType.BIGINT, true);
        final var leftStore = columnRefFactory.create("left_store", IntegerType.BIGINT, true);
        final var rightTenant = columnRefFactory.create("right_tenant", IntegerType.BIGINT, true);
        final var rightStore = columnRefFactory.create("right_store", IntegerType.BIGINT, true);
        ColumnStatistic ndv100 = new ColumnStatistic(1, 1000, 0, 8, 100);
        ColumnStatistic ndv1000 = new ColumnStatistic(1, 1000, 0, 8, 1000);
        Map<ColumnRefOperator, ColumnStatistic> leftColumns = ImmutableMap.of(leftTenant, ndv100, leftStore, ndv1000);
        Map<ColumnRefOperator, ColumnStatistic> rightColumns = ImmutableMap.of(rightTenant, ndv100, rightStore, ndv1000);
        Group left = joinChild(0, 1e6, leftColumns);
        Group right = joinChild(1, 1e6, rightColumns);
        ScalarOperator on = Utils.compoundAnd(
                new BinaryPredicateOperator(BinaryType.EQ, leftTenant, rightTenant),
                new BinaryPredicateOperator(BinaryType.EQ, leftStore, rightStore));
        try {
            sessionVariable.setUseCorrelatedJoinEstimate(true);
            // no combined statistics: 100 * 1000
            Assertions.assertEquals(1e6 * 1e6 / 1e5,
                    estimateJoin(JoinOperator.INNER_JOIN, on, left, right).getOutputRowCount(), 1);
            // the store decides the tenant: the cap (1e9) is above the driving predicate estimate, which stays
            Assertions.assertEquals(1e6 * 1e6 / 1000 * 0.9, estimateJoin(JoinOperator.INNER_JOIN, on,
                    withCombinedNdv(left, 1000), withCombinedNdv(right, 1000)).getOutputRowCount(), 1);
            // partly correlated keys
            Assertions.assertEquals(1e6 * 1e6 / 5e4, estimateJoin(JoinOperator.INNER_JOIN, on,
                    withCombinedNdv(left, 50000), withCombinedNdv(right, 50000)).getOutputRowCount(), 1);
            // collected before a filter reduced the NDV of the columns: the product is the tighter one
            Assertions.assertEquals(1e6 * 1e6 / 1e5, estimateJoin(JoinOperator.INNER_JOIN, on,
                    withCombinedNdv(left, 500000), withCombinedNdv(right, 500000)).getOutputRowCount(), 1);
        } finally {
            sessionVariable.setUseCorrelatedJoinEstimate(correlatedEstimate);
        }
    }

    private static Group withCombinedNdv(Group group, long ndv) {
        Group result = new Group(group.getId());
        result.setStatistics(Statistics.buildFrom(group.getStatistics())
                .addMultiColumnStatistics(ImmutableSet.copyOf(group.getStatistics().getColumnStatistics().keySet()),
                        new MultiColumnCombinedStats(ndv))
                .build());
        result.setLogicalProperty(group.getLogicalProperty());
        return result;
    }

    // A semi join is never estimated above its preserved side, also when a column statistic is unknown (here the
    // preserved key, like a REPLACE column of an aggregate table), and it outputs the preserved side's columns only.
    @Test
    public void testSemiJoinEstimateCappedAtPreservedSide() {
        final var preservedKey = columnRefFactory.create("preserved_key", IntegerType.BIGINT, true);
        final var otherKey = columnRefFactory.create("other_key", IntegerType.BIGINT, true);
        Group preserved = joinChild(0, 1, ImmutableMap.of(preservedKey, ColumnStatistic.unknown()));
        Group other = joinChild(1, 12, ImmutableMap.of(otherKey, ColumnStatistic.unknown()));

        Statistics leftSemi = estimateJoin(JoinOperator.LEFT_SEMI_JOIN,
                new BinaryPredicateOperator(BinaryType.EQ, preservedKey, otherKey), preserved, other);
        Assertions.assertEquals(1, leftSemi.getOutputRowCount(), 1e-6);
        Assertions.assertEquals(Set.of(preservedKey), leftSemi.getColumnStatistics().keySet());

        Statistics rightSemi = estimateJoin(JoinOperator.RIGHT_SEMI_JOIN,
                new BinaryPredicateOperator(BinaryType.EQ, otherKey, preservedKey), other, preserved);
        Assertions.assertEquals(1, rightSemi.getOutputRowCount(), 1e-6);
        Assertions.assertEquals(Set.of(preservedKey), rightSemi.getColumnStatistics().keySet());
    }

    // An unknown statistic of a column of the other side no longer keeps the preserved side's NDVs above the row count
    @Test
    public void testSemiJoinFitsPreservedNdvDespiteUnknownOtherColumn() {
        final var preservedKey = columnRefFactory.create("preserved_key", IntegerType.BIGINT, true);
        final var preservedValue = columnRefFactory.create("preserved_value", IntegerType.BIGINT, true);
        final var otherKey = columnRefFactory.create("other_key", IntegerType.BIGINT, true);
        final var otherValue = columnRefFactory.create("other_value", IntegerType.BIGINT, true);
        Group preserved = joinChild(0, 100, ImmutableMap.of(
                preservedKey, new ColumnStatistic(1, 100, 0, 8, 100),
                preservedValue, new ColumnStatistic(1, 100, 0, 8, 100)));
        Group other = joinChild(1, 10, ImmutableMap.of(
                otherKey, new ColumnStatistic(1, 10, 0, 8, 10),
                otherValue, ColumnStatistic.unknown()));

        Statistics leftSemi = estimateJoin(JoinOperator.LEFT_SEMI_JOIN,
                new BinaryPredicateOperator(BinaryType.EQ, preservedKey, otherKey), preserved, other);
        double rowCount = leftSemi.getOutputRowCount();
        Assertions.assertTrue(rowCount <= 100, leftSemi.toString());
        Assertions.assertEquals(Set.of(preservedKey, preservedValue), leftSemi.getColumnStatistics().keySet());
        Assertions.assertTrue(leftSemi.getColumnStatistic(preservedValue).getDistinctValuesCount() <= rowCount,
                leftSemi.toString());
    }

    /**
     * The unknown side's row count may itself be a guess (e.g. a dimension filtered on an unknown column with the
     * default selectivity). Borrowing the known side's NDV must then not push the estimate below the unknown-stats
     * fallback max(L, R): 1e6 * 1e4 / 1e5 = 1e5 would be lower, so the estimate stays at 1e6.
     */
    @Test
    public void testBorrowedJoinEstimateNeverBelowUnknownFallback() {
        final var factKey = columnRefFactory.create("fact_key", IntegerType.BIGINT, true);
        final var dimKey = columnRefFactory.create("dim_key", IntegerType.BIGINT, true);
        Group fact = joinChild(0, 1_000_000, ImmutableMap.of(factKey, new ColumnStatistic(1, 100000, 0, 8, 100000)));
        Group dim = joinChild(1, 10_000, ImmutableMap.of(dimKey, ColumnStatistic.unknown()));

        Statistics stats = estimateJoin(JoinOperator.INNER_JOIN,
                new BinaryPredicateOperator(BinaryType.EQ, factKey, dimKey), fact, dim);
        Assertions.assertEquals(1_000_000, stats.getOutputRowCount(), 1);
        // the column statistics are still the borrowed ones
        Assertions.assertFalse(stats.getColumnStatistic(dimKey).isUnknown());

        // dimension on the left side, same answer
        stats = estimateJoin(JoinOperator.INNER_JOIN,
                new BinaryPredicateOperator(BinaryType.EQ, dimKey, factKey), dim, fact);
        Assertions.assertEquals(1_000_000, stats.getOutputRowCount(), 1);
    }

    /**
     * One unknown column equated to two known columns borrows the smaller NDV (the larger estimate) whatever the
     * predicate order. With NDV 100 borrowed, the driving predicate is the one against NDV 1000:
     * 10000 * 5000 / 1000 = 50000, damped by 0.9 for the second predicate = 45000.
     */
    @Test
    public void testBorrowFromSeveralKnownColumnsIsOrderIndependent() {
        final var leftKey = columnRefFactory.create("left_key", IntegerType.BIGINT, true);
        final var rightNdv100 = columnRefFactory.create("right_ndv100", IntegerType.BIGINT, true);
        final var rightNdv1000 = columnRefFactory.create("right_ndv1000", IntegerType.BIGINT, true);
        Group left = joinChild(0, 10000, ImmutableMap.of(leftKey, ColumnStatistic.unknown()));
        Group right = joinChild(1, 5000, ImmutableMap.of(
                rightNdv100, new ColumnStatistic(1, 100, 0, 8, 100),
                rightNdv1000, new ColumnStatistic(1, 1000, 0, 8, 1000)));

        BinaryPredicateOperator eq100 = new BinaryPredicateOperator(BinaryType.EQ, leftKey, rightNdv100);
        BinaryPredicateOperator eq1000 = new BinaryPredicateOperator(BinaryType.EQ, leftKey, rightNdv1000);
        Statistics first = estimateJoin(JoinOperator.INNER_JOIN,
                new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.AND, eq100, eq1000), left, right);
        Statistics second = estimateJoin(JoinOperator.INNER_JOIN,
                new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.AND, eq1000, eq100), left, right);
        Assertions.assertEquals(first.getOutputRowCount(), second.getOutputRowCount(), 1e-6);
        Assertions.assertEquals(first.getColumnStatistic(leftKey).getDistinctValuesCount(),
                second.getColumnStatistic(leftKey).getDistinctValuesCount(), 1e-6);
        Assertions.assertEquals(45000, first.getOutputRowCount(), 1);
        Assertions.assertEquals(100, first.getColumnStatistic(leftKey).getDistinctValuesCount(), 0);
    }

    /**
     * LEFT JOIN whose left (preserved) key is unknown: the inner part is L * R / ndv(known) = 500000, the output
     * keeps it since it is above L. Every left row is expected to match and the left key's null fraction is unknown,
     * so the right side's columns get no null fraction.
     */
    @Test
    public void testLeftJoinUnknownLeftKeyBorrowsKnownSide() {
        final var leftKey = columnRefFactory.create("left_key", IntegerType.BIGINT, true);
        final var rightKey = columnRefFactory.create("right_key", IntegerType.BIGINT, true);
        final var rightVal = columnRefFactory.create("right_val", IntegerType.BIGINT, true);
        Group left = joinChild(0, 10000, ImmutableMap.of(leftKey, ColumnStatistic.unknown()));
        Group right = joinChild(1, 5000, ImmutableMap.of(
                rightKey, new ColumnStatistic(1, 100, 0, 8, 100),
                rightVal, new ColumnStatistic(1, 5000, 0, 8, 5000)));

        Statistics stats = estimateJoin(JoinOperator.LEFT_OUTER_JOIN,
                new BinaryPredicateOperator(BinaryType.EQ, leftKey, rightKey), left, right);
        Assertions.assertEquals(500000, stats.getOutputRowCount(), 1);
        Assertions.assertEquals(0, stats.getColumnStatistic(rightVal).getNullsFraction(), 0);
    }

    /**
     * When the UK/FK estimate wins, it must still carry the statistics the unknown FK key borrowed, or the joins above
     * see the key as unknown again. fact.fk (unknown, 10000 rows) = dim.uk (NDV 100, 1000 rows): the NDV estimate is
     * 10000 * 1000 / 100 = 100000, the UK/FK estimate 10000 wins, and fact.fk keeps the borrowed NDV 100.
     */
    @Test
    public void testUKFKEstimateKeepsBorrowedKeyStatistics() {
        final var fk = columnRefFactory.create("fk", IntegerType.BIGINT, true);
        final var uk = columnRefFactory.create("uk", IntegerType.BIGINT, true);
        OptExpression fact = new OptExpression(new LogicalValuesOperator(List.of(fk)));
        fact.setLogicalProperty(new LogicalProperty(new ColumnRefSet(List.of(fk))));
        fact.setStatistics(Statistics.builder().setOutputRowCount(10000)
                .addColumnStatistics(ImmutableMap.of(fk, ColumnStatistic.unknown())).build());
        OptExpression dim = new OptExpression(new LogicalValuesOperator(List.of(uk)));
        dim.setLogicalProperty(new LogicalProperty(new ColumnRefSet(List.of(uk))));
        dim.setStatistics(Statistics.builder().setOutputRowCount(1000)
                .addColumnStatistics(ImmutableMap.of(uk, new ColumnStatistic(1, 100, 0, 8, 100))).build());
        BinaryPredicateOperator predicate = new BinaryPredicateOperator(BinaryType.EQ, fk, uk);
        OptExpression join = OptExpression.create(new LogicalJoinOperator(JoinOperator.INNER_JOIN, predicate), fact, dim);
        UKFKConstraints constraints = new UKFKConstraints();
        constraints.setJoinProperty(new UKFKConstraints.JoinProperty(predicate, null, null, uk, fk, false));
        join.setConstraints(constraints);
        new MockUp<UKFKConstraintsCollector>() {
            @Mock
            public void collectColumnConstraints(OptExpression root) {
            }
        };

        boolean ukfk = connectContext.getSessionVariable().isEnableUKFKOpt();
        connectContext.getSessionVariable().setEnableUKFKOpt(true);
        try {
            ExpressionContext ctx = new ExpressionContext(join);
            new StatisticsCalculator(ctx, columnRefFactory, optimizerContext).estimatorStats();
            Assertions.assertEquals(10000, ctx.getStatistics().getOutputRowCount(), 1);
            ColumnStatistic fkStat = ctx.getStatistics().getColumnStatistic(fk);
            Assertions.assertFalse(fkStat.isUnknown());
            Assertions.assertEquals(100, fkStat.getDistinctValuesCount(), 0);
        } finally {
            connectContext.getSessionVariable().setEnableUKFKOpt(ukfk);
        }
    }

    /**
     * Two keys, one known on both sides (ndv 50) and one unknown on the left (borrows ndv 100 from the right): the
     * borrowed key now takes part in the estimate instead of the whole join falling back to max(L, R) = 10000. The
     * borrowed key drives: 10000 * 5000 / 100 = 500000, damped by 0.9 for the second key = 450000.
     */
    @Test
    public void testTwoKeysOneKnownOneUnknown() {
        final var leftUnknown = columnRefFactory.create("left_unknown", IntegerType.BIGINT, true);
        final var leftKnown = columnRefFactory.create("left_known", IntegerType.BIGINT, true);
        final var rightA = columnRefFactory.create("right_a", IntegerType.BIGINT, true);
        final var rightB = columnRefFactory.create("right_b", IntegerType.BIGINT, true);
        Group left = joinChild(0, 10000, ImmutableMap.of(
                leftUnknown, ColumnStatistic.unknown(),
                leftKnown, new ColumnStatistic(1, 50, 0, 8, 50)));
        Group right = joinChild(1, 5000, ImmutableMap.of(
                rightA, new ColumnStatistic(1, 100, 0, 8, 100),
                rightB, new ColumnStatistic(1, 50, 0, 8, 50)));

        Statistics stats = estimateJoin(JoinOperator.INNER_JOIN,
                new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.AND,
                        new BinaryPredicateOperator(BinaryType.EQ, leftUnknown, rightA),
                        new BinaryPredicateOperator(BinaryType.EQ, leftKnown, rightB)), left, right);
        Assertions.assertEquals(450000, stats.getOutputRowCount(), 1);
        Assertions.assertEquals(100, stats.getColumnStatistic(leftUnknown).getDistinctValuesCount(), 0);
    }

    /**
     * Unknown stats fallback path: FULL OUTER JOIN where one side has UNKNOWN key stats.
     * Both sides' non-join columns should get elevated null fractions.
     */
    @Test
    public void testFullOuterJoinUnknownStatsUsesNullKeyFallback() {
        // GIVEN
        final var leftKey = columnRefFactory.create("left_key", IntegerType.BIGINT, true);
        final var leftVal = columnRefFactory.create("left_val", IntegerType.BIGINT, true);
        final var rightKey = columnRefFactory.create("right_key", IntegerType.BIGINT, true);
        final var rightVal = columnRefFactory.create("right_val", IntegerType.BIGINT, true);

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

    private static File newFolder(File root, String... subDirs) throws IOException {
        String subFolder = String.join("/", subDirs);
        File result = new File(root, subFolder);
        if (!result.mkdirs()) {
            throw new IOException("Couldn't create folders " + root);
        }
        return result;
    }

    @Test
    public void testSkipPredicateColumnsCollectionScopeIsNestableAndRestores() {
        Assertions.assertFalse(StatisticsCalculator.isInSkipPredicateColumnsCollectionScope());

        try (var scope1 = StatisticsCalculator.skipPredicateColumnsCollectionScope()) {
            Assertions.assertTrue(StatisticsCalculator.isInSkipPredicateColumnsCollectionScope());

            try (var scope2 = StatisticsCalculator.skipPredicateColumnsCollectionScope()) {
                Assertions.assertTrue(StatisticsCalculator.isInSkipPredicateColumnsCollectionScope());
            }

            Assertions.assertTrue(StatisticsCalculator.isInSkipPredicateColumnsCollectionScope());
        }

        Assertions.assertFalse(StatisticsCalculator.isInSkipPredicateColumnsCollectionScope());
    }

    @Test
    public void testSkipPredicateColumnsCollectionScopeDoesNotLeakAcrossThreads() throws Exception {
        Assertions.assertFalse(StatisticsCalculator.isInSkipPredicateColumnsCollectionScope());

        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(1);
        AtomicReference<Throwable> err = new AtomicReference<>();

        Thread t = new Thread(() -> {
            try (var scope = StatisticsCalculator.skipPredicateColumnsCollectionScope()) {
                entered.countDown();
                Assertions.assertTrue(StatisticsCalculator.isInSkipPredicateColumnsCollectionScope());
            } catch (Throwable e) {
                err.set(e);
            } finally {
                done.countDown();
            }
        });
        t.start();

        Assertions.assertTrue(entered.await(5, TimeUnit.SECONDS));
        Assertions.assertFalse(StatisticsCalculator.isInSkipPredicateColumnsCollectionScope());

        Assertions.assertTrue(done.await(5, TimeUnit.SECONDS));
        if (err.get() != null) {
            throw new AssertionError(err.get());
        }
    }

    @Test
    public void testComputeEsScanNode(@Mocked EsTable esTable) {
        Map<ColumnRefOperator, Column> refToColumn = Maps.newHashMap();
        Map<Column, ColumnRefOperator> columnToRef = Maps.newHashMap();
        LogicalEsScanOperator scanOperator =
                new LogicalEsScanOperator(esTable, refToColumn, columnToRef, -1, null, null);
        GroupExpression groupExpression = new GroupExpression(scanOperator, Lists.newArrayList());
        groupExpression.setGroup(new Group(0));
        ExpressionContext expressionContext = new ExpressionContext(groupExpression);

        new MockUp<MetadataMgr>() {
            @Mock
            public Statistics getTableStatistics(OptimizerContext session, String catalogName, Table table,
                                                 Map<ColumnRefOperator, Column> columns, List<PartitionKey> partitionKeys,
                                                 ScalarOperator predicate) {
                return Statistics.builder().setOutputRowCount(999_000).build();
            }
        };
        new MockUp<StatisticsCalcUtils>() {
            @Mock
            public Statistics.Builder estimateScanColumns(Table table,
                                                          Map<ColumnRefOperator, Column> colRefToColumnMetaMap,
                                                          OptimizerContext ctx) {
                return Statistics.builder();
            }
        };

        StatisticsCalculator calculator = new StatisticsCalculator(expressionContext, columnRefFactory, optimizerContext);
        calculator.estimatorStats();
        Assertions.assertEquals(999_000D, expressionContext.getStatistics().getOutputRowCount(), 0.01);
    }

    @Test
    public void testComputeKuduScanNode(@Mocked KuduTable kuduTable) {
        Map<ColumnRefOperator, Column> refToColumn = Maps.newHashMap();
        Map<Column, ColumnRefOperator> columnToRef = Maps.newHashMap();
        LogicalKuduScanOperator scanOperator =
                new LogicalKuduScanOperator(kuduTable, refToColumn, columnToRef, -1, null);
        GroupExpression groupExpression = new GroupExpression(scanOperator, Lists.newArrayList());
        groupExpression.setGroup(new Group(0));
        ExpressionContext expressionContext = new ExpressionContext(groupExpression);

        new MockUp<MetadataMgr>() {
            @Mock
            public Statistics getTableStatistics(OptimizerContext session, String catalogName, Table table,
                                                 Map<ColumnRefOperator, Column> columns, List<PartitionKey> partitionKeys,
                                                 ScalarOperator predicate) {
                return Statistics.builder().setOutputRowCount(888_000).build();
            }
        };
        new MockUp<StatisticsCalcUtils>() {
            @Mock
            public Statistics.Builder estimateScanColumns(Table table,
                                                          Map<ColumnRefOperator, Column> colRefToColumnMetaMap,
                                                          OptimizerContext ctx) {
                return Statistics.builder();
            }
        };

        StatisticsCalculator calculator = new StatisticsCalculator(expressionContext, columnRefFactory, optimizerContext);
        calculator.estimatorStats();
        Assertions.assertEquals(888_000D, expressionContext.getStatistics().getOutputRowCount(), 0.01);
    }

    @Test
    public void testExternalScanPreservesConnectorForegroundSource(@Mocked KuduTable kuduTable) {
        Map<ColumnRefOperator, Column> refToColumn = Maps.newHashMap();
        Map<Column, ColumnRefOperator> columnToRef = Maps.newHashMap();
        LogicalKuduScanOperator scanOperator =
                new LogicalKuduScanOperator(kuduTable, refToColumn, columnToRef, -1, null);
        GroupExpression groupExpression = new GroupExpression(scanOperator, Lists.newArrayList());
        groupExpression.setGroup(new Group(0));
        ExpressionContext expressionContext = new ExpressionContext(groupExpression);

        new MockUp<MetadataMgr>() {
            @Mock
            public Statistics getTableStatistics(OptimizerContext session, String catalogName, Table table,
                                                 Map<ColumnRefOperator, Column> columns, List<PartitionKey> partitionKeys,
                                                 ScalarOperator predicate) {
                return Statistics.builder().setOutputRowCount(100)
                        .setStatsSource(Statistics.StatsSource.TABLE_METADATA).build();
            }
        };
        new MockUp<StatisticsCalcUtils>() {
            @Mock
            public Statistics.Builder estimateScanColumns(Table table,
                                                          Map<ColumnRefOperator, Column> colRefToColumnMetaMap,
                                                          OptimizerContext ctx) {
                return Statistics.builder();
            }
        };

        StatisticsCalculator calculator = new StatisticsCalculator(expressionContext, columnRefFactory, optimizerContext);
        calculator.estimatorStats();
        Assertions.assertEquals(Statistics.StatsSource.TABLE_METADATA,
                expressionContext.getStatistics().getStatsSource());
    }

    @Test
    public void testExternalScanDefaultUnknown(@Mocked KuduTable kuduTable) {
        Map<ColumnRefOperator, Column> refToColumn = Maps.newHashMap();
        Map<Column, ColumnRefOperator> columnToRef = Maps.newHashMap();
        LogicalKuduScanOperator scanOperator =
                new LogicalKuduScanOperator(kuduTable, refToColumn, columnToRef, -1, null);
        GroupExpression groupExpression = new GroupExpression(scanOperator, Lists.newArrayList());
        groupExpression.setGroup(new Group(0));
        ExpressionContext expressionContext = new ExpressionContext(groupExpression);

        // getTableStatistics returns null, triggering catch -> computeNormalExternalTableScanNode with UNKNOWN
        new MockUp<MetadataMgr>() {
            @Mock
            public Statistics getTableStatistics(OptimizerContext session, String catalogName, Table table,
                                                 Map<ColumnRefOperator, Column> columns, List<PartitionKey> partitionKeys,
                                                 ScalarOperator predicate) {
                return null;
            }
        };
        new MockUp<StatisticsCalcUtils>() {
            @Mock
            public Statistics.Builder estimateScanColumns(Table table,
                                                          Map<ColumnRefOperator, Column> colRefToColumnMetaMap,
                                                          OptimizerContext ctx) {
                return Statistics.builder();
            }
        };

        StatisticsCalculator calculator = new StatisticsCalculator(expressionContext, columnRefFactory, optimizerContext);
        calculator.estimatorStats();
        Assertions.assertEquals(Statistics.StatsSource.NONE,
                expressionContext.getStatistics().getStatsSource());
    }

    @Test
    public void testStatsSourceDefaults() {
        // Default Builder produces UNKNOWN
        Statistics stats = Statistics.builder().setOutputRowCount(100).build();
        Assertions.assertEquals(Statistics.StatsSource.NONE, stats.getStatsSource());

        // Explicit set works
        Statistics foreground = Statistics.builder().setOutputRowCount(100)
                .setStatsSource(Statistics.StatsSource.TABLE_METADATA).build();
        Assertions.assertEquals(Statistics.StatsSource.TABLE_METADATA, foreground.getStatsSource());

        Statistics background = Statistics.builder().setOutputRowCount(100)
                .setStatsSource(Statistics.StatsSource.ANALYZE).build();
        Assertions.assertEquals(Statistics.StatsSource.ANALYZE, background.getStatsSource());
    }

    @Test
    public void testStatsSourceBuildFromPreservesSource() {
        Statistics original = Statistics.builder().setOutputRowCount(100)
                .setStatsSource(Statistics.StatsSource.TABLE_METADATA).build();
        Statistics rebuilt = Statistics.buildFrom(original).setOutputRowCount(200).build();
        Assertions.assertEquals(Statistics.StatsSource.TABLE_METADATA, rebuilt.getStatsSource());
        Assertions.assertEquals(200, rebuilt.getOutputRowCount(), 0.001);
    }

    @Test
    public void testStatsSourceWithOutputRowCountPreservesSource() {
        Statistics original = Statistics.builder().setOutputRowCount(100)
                .setStatsSource(Statistics.StatsSource.ANALYZE).build();
        Statistics adjusted = original.withOutputRowCount(200);
        Assertions.assertEquals(Statistics.StatsSource.ANALYZE, adjusted.getStatsSource());
        Assertions.assertEquals(200, adjusted.getOutputRowCount(), 0.001);
    }

    @Test
    public void testOlapScanGetsBackground() {
        GlobalStateMgr globalStateMgr = connectContext.getGlobalStateMgr();
        OlapTable table = (OlapTable) globalStateMgr.getLocalMetastore().getDb("statistics_test")
                .getTable("test_all_type");
        Map<ColumnRefOperator, Column> colRefToColumnMetaMap = Maps.newHashMap();
        Map<Column, ColumnRefOperator> columnToRef = Maps.newHashMap();
        for (Column col : table.getBaseSchema()) {
            ColumnRefOperator ref = columnRefFactory.create(col.getName(), col.getType(), col.isAllowNull());
            colRefToColumnMetaMap.put(ref, col);
            columnToRef.put(col, ref);
        }
        List<Long> partitionIds = table.getPartitions().stream()
                .mapToLong(Partition::getId).boxed().collect(Collectors.toList());

        LogicalOlapScanOperator scanOperator = new LogicalOlapScanOperator(table, colRefToColumnMetaMap,
                columnToRef, null, -1, null, table.getBaseIndexMetaId(),
                partitionIds, null, false, Lists.newArrayList(),
                Lists.newArrayList(), Lists.newArrayList(), false);

        GroupExpression groupExpression = new GroupExpression(scanOperator, Lists.newArrayList());
        groupExpression.setGroup(new Group(0));
        ExpressionContext expressionContext = new ExpressionContext(groupExpression);

        StatisticsCalculator calculator = new StatisticsCalculator(expressionContext,
                columnRefFactory, optimizerContext);
        calculator.estimatorStats();
        Assertions.assertEquals(Statistics.StatsSource.ANALYZE, expressionContext.getStatistics().getStatsSource());
    }

    @Test
    public void testUnpartitionedRowNumberStatistics() {
        ColumnRefOperator pk = columnRefFactory.create("pk", IntegerType.BIGINT, false);
        ColumnRefOperator rn = columnRefFactory.create("rn", IntegerType.BIGINT, false);
        CallOperator rowNumber = new CallOperator(FunctionSet.ROW_NUMBER, IntegerType.BIGINT, Lists.newArrayList());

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
        ColumnRefOperator pk = columnRefFactory.create("pk", IntegerType.BIGINT, false);
        ColumnRefOperator rn = columnRefFactory.create("rn", IntegerType.BIGINT, false);
        CallOperator rowNumber = new CallOperator(FunctionSet.ROW_NUMBER, IntegerType.BIGINT, Lists.newArrayList());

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
        ColumnRefOperator pk = columnRefFactory.create("pk", IntegerType.BIGINT, false);
        ColumnRefOperator rn = columnRefFactory.create("rn", IntegerType.BIGINT, false);
        CallOperator rowNumber = new CallOperator(FunctionSet.ROW_NUMBER, IntegerType.BIGINT, Lists.newArrayList());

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
        ColumnRefOperator pk = columnRefFactory.create("pk", IntegerType.BIGINT, false);
        ColumnRefOperator rn = columnRefFactory.create("rn", IntegerType.BIGINT, false);
        CallOperator rowNumber = new CallOperator(FunctionSet.ROW_NUMBER, IntegerType.BIGINT, Lists.newArrayList());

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
        ColumnRefOperator pk = columnRefFactory.create("pk", IntegerType.BIGINT, false);
        ColumnRefOperator rn = columnRefFactory.create("rn", IntegerType.BIGINT, false);
        CallOperator rowNumber = new CallOperator(FunctionSet.ROW_NUMBER, IntegerType.BIGINT, Lists.newArrayList());

        Statistics.Builder childStats = Statistics.builder();
        childStats.setOutputRowCount(1000);
        childStats.addColumnStatistic(pk, ColumnStatistic.builder()
                .setMinValue(1).setMaxValue(100).setDistinctValuesCount(100).setNullsFraction(0).build());
        Group childGroup = new Group(0);
        childGroup.setStatistics(childStats.build());

        LogicalWindowOperator windowOperator = new LogicalWindowOperator.Builder()
                .setWindowCall(ImmutableMap.of(rn, rowNumber))
                .setPartitionExpressions(Lists.newArrayList(new CastOperator(IntegerType.BIGINT, pk)))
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
        ColumnRefOperator pk1 = columnRefFactory.create("pk1", IntegerType.BIGINT, false);
        ColumnRefOperator pk2 = columnRefFactory.create("pk2", IntegerType.BIGINT, false);
        ColumnRefOperator rn = columnRefFactory.create("rn", IntegerType.BIGINT, false);
        CallOperator rowNumber = new CallOperator(FunctionSet.ROW_NUMBER, IntegerType.BIGINT, Lists.newArrayList());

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
}
