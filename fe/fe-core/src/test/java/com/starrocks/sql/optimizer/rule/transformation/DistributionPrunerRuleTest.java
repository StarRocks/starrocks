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

package com.starrocks.sql.optimizer.rule.transformation;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.ColumnId;
import com.starrocks.catalog.DistributionInfo;
import com.starrocks.catalog.HashDistributionInfo;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.planner.PartitionColumnFilter;
import com.starrocks.planner.RangeDistributionPruner;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.InPredicate;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.common.MetaUtils;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptimizerFactory;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.operator.logical.LogicalOlapScanOperator;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.type.CharType;
import com.starrocks.type.DateType;
import mockit.Expectations;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class DistributionPrunerRuleTest {

    @Test
    public void transform(@Mocked OlapTable olapTable, @Mocked Partition partition, @Mocked PhysicalPartition physicalPartition,
                          @Mocked MaterializedIndex index,
                          @Mocked HashDistributionInfo distributionInfo) {
        List<Long> tabletIds = Lists.newArrayListWithExpectedSize(300);
        for (long i = 0; i < 300; i++) {
            tabletIds.add(i);
        }

        List<Column> columns = Lists.newArrayList(
                new Column("dealDate", DateType.DATE, false),
                new Column("main_brand_id", CharType.CHAR, false),
                new Column("item_third_cate_id", CharType.CHAR, false),
                new Column("channel", CharType.CHAR, false),
                new Column("shop_type", CharType.CHAR, false)
        );
        List<ColumnId> columnNames = columns.stream()
                .map(column -> ColumnId.create(column.getName()))
                .collect(Collectors.toList());
        Map<ColumnId, Column> idToColumn = Maps.newTreeMap(ColumnId.CASE_INSENSITIVE_ORDER);
        for (Column column : columns) {
            idToColumn.put(column.getColumnId(), column);
        }

        // filters
        PartitionColumnFilter dealDateFilter = new PartitionColumnFilter();
        dealDateFilter.setLowerBound(new StringLiteral("2019-08-22"), true);
        dealDateFilter.setUpperBound(new StringLiteral("2019-08-22"), true);

        PartitionColumnFilter mainBrandFilter = new PartitionColumnFilter();
        List<Expr> inList = Lists.newArrayList();
        inList.add(new StringLiteral("1323"));
        inList.add(new StringLiteral("2528"));
        inList.add(new StringLiteral("9610"));
        inList.add(new StringLiteral("3893"));
        inList.add(new StringLiteral("6121"));
        mainBrandFilter.setInPredicate(new InPredicate(new SlotRef(null, "main_brand_id"), inList, false));

        PartitionColumnFilter itemThirdFilter = new PartitionColumnFilter();
        List<Expr> inList2 = Lists.newArrayList();
        inList2.add(new StringLiteral("9719"));
        inList2.add(new StringLiteral("11163"));
        itemThirdFilter.setInPredicate(new InPredicate(new SlotRef(null, "item_third_cate_id"), inList2, false));

        PartitionColumnFilter channelFilter = new PartitionColumnFilter();
        List<Expr> inList3 = Lists.newArrayList();
        inList3.add(new StringLiteral("1"));
        inList3.add(new StringLiteral("3"));
        channelFilter.setInPredicate(new InPredicate(new SlotRef(null, "channel"), inList3, false));

        PartitionColumnFilter shopTypeFilter = new PartitionColumnFilter();
        List<Expr> inList4 = Lists.newArrayList();
        inList4.add(new StringLiteral("2"));
        shopTypeFilter.setInPredicate(new InPredicate(new SlotRef(null, "shop_type"), inList4, false));

        Map<String, PartitionColumnFilter> filters = Maps.newHashMap();
        filters.put("dealDate", dealDateFilter);
        filters.put("main_brand_id", mainBrandFilter);
        filters.put("item_third_cate_id", itemThirdFilter);
        filters.put("channel", channelFilter);
        filters.put("shop_type", shopTypeFilter);

        ColumnRefFactory columnRefFactory = new ColumnRefFactory();
        Map<ColumnRefOperator, Column> scanColumnMap = Maps.newHashMap();

        ColumnRefOperator column1 = columnRefFactory.create("dealDate", DateType.DATE, false);
        scanColumnMap.put(column1, new Column("dealDate", DateType.DATE, false));
        ColumnRefOperator column2 = columnRefFactory.create("main_brand_id", CharType.CHAR, false);
        scanColumnMap.put(column2, new Column("main_brand_id", CharType.CHAR, false));
        ColumnRefOperator column3 = columnRefFactory.create("item_third_cate_id", CharType.CHAR, false);
        scanColumnMap.put(column3, new Column("item_third_cate_id", CharType.CHAR, false));
        ColumnRefOperator column4 = columnRefFactory.create("channel", CharType.CHAR, false);
        scanColumnMap.put(column4, new Column("channel", CharType.CHAR, false));
        ColumnRefOperator column5 = columnRefFactory.create("shop_type", CharType.CHAR, false);
        scanColumnMap.put(column5, new Column("shop_type", CharType.CHAR, false));

        BinaryPredicateOperator binaryPredicateOperator1 =
                new BinaryPredicateOperator(BinaryType.GE, column1,
                        ConstantOperator.createDate(LocalDateTime.of(2019, 8, 22, 0, 0, 0)));
        BinaryPredicateOperator binaryPredicateOperator2 =
                new BinaryPredicateOperator(BinaryType.LE, column1,
                        ConstantOperator.createDate(LocalDateTime.of(2019, 8, 22, 0, 0, 0)));

        InPredicateOperator inPredicateOperator1 = new InPredicateOperator(column2,
                ConstantOperator.createChar("1323"), ConstantOperator.createChar("2528"),
                ConstantOperator.createChar("9610"), ConstantOperator.createChar("3893"),
                ConstantOperator.createChar("6121"));

        InPredicateOperator inPredicateOperator2 = new InPredicateOperator(column3,
                ConstantOperator.createChar("9719"), ConstantOperator.createChar("11163"));

        InPredicateOperator inPredicateOperator3 =
                new InPredicateOperator(column4, ConstantOperator.createChar("1"), ConstantOperator.createChar("3"));

        InPredicateOperator inPredicateOperator4 = new InPredicateOperator(column5, ConstantOperator.createChar("2"));

        ScalarOperator predicate =
                Utils.compoundAnd(binaryPredicateOperator1, binaryPredicateOperator2, inPredicateOperator1,
                        inPredicateOperator2, inPredicateOperator3, inPredicateOperator4);
        LogicalOlapScanOperator operator =
                new LogicalOlapScanOperator(olapTable, scanColumnMap, Maps.newHashMap(), null, -1, predicate,
                        1, Lists.newArrayList(1L), null, false, Lists.newArrayList(), Lists.newArrayList(), null,
                        false);
        operator.setPredicate(predicate);

        new Expectations() {
            {
                olapTable.getPartition(anyLong);
                result = partition;

                olapTable.getIdToColumn();
                result = idToColumn;

                partition.getSubPartitions();
                result = Arrays.asList(physicalPartition);

<<<<<<< HEAD
                physicalPartition.getLatestIndex(anyLong);
=======
                physicalPartition.hasStorageData();
                result = true;

                physicalPartition.getQueryableIndex(anyLong);
>>>>>>> 60331f5 ([Enhancement] Skip never-loaded sub-partitions when selecting scan tablets (#88006))
                result = index;

                partition.getDistributionInfo();
                result = distributionInfo;

                index.getTabletIdsInOrder();
                result = tabletIds;

                distributionInfo.getDistributionColumns();
                result = columnNames;

                distributionInfo.getType();
                result = DistributionInfo.DistributionInfoType.HASH;
            }
        };

        DistributionPruneRule rule = new DistributionPruneRule();

        assertEquals(0, operator.getSelectedTabletId().size());
        OptExpression optExpression =
                rule.transform(new OptExpression(operator), OptimizerFactory.mockContext(new ColumnRefFactory()))
                        .get(0);

        assertEquals(20, ((LogicalOlapScanOperator) optExpression.getOp()).getSelectedTabletId().size());

        LogicalOlapScanOperator olapScanOperator = (LogicalOlapScanOperator) optExpression.getOp();
        LogicalOlapScanOperator newScanOperator = new LogicalOlapScanOperator.Builder()
                .withOperator(olapScanOperator)
                .setSelectedTabletId(Lists.newArrayList(1L, 2L, 3L))
                .build();
        assertEquals(3, newScanOperator.getSelectedTabletId().size());
    }

    @Test
    public void transformRangeDistribution(@Mocked OlapTable olapTable, @Mocked Partition partition,
                                           @Mocked PhysicalPartition physicalPartition,
                                           @Mocked MaterializedIndex index,
                                           @Mocked DistributionInfo distributionInfo) {
        List<Long> tabletIds = Lists.newArrayList(1L, 2L, 3L);

        final List<Column> columns = Lists.newArrayList(
                new Column("dealDate", DateType.DATE, false));

        Map<ColumnId, Column> idToColumn = Maps.newTreeMap(ColumnId.CASE_INSENSITIVE_ORDER);
        for (Column column : columns) {
            idToColumn.put(column.getColumnId(), column);
        }

        // Simple filter on range distribution column
        PartitionColumnFilter dealDateFilter = new PartitionColumnFilter();
        dealDateFilter.setLowerBound(new StringLiteral("2019-08-22"), true);
        dealDateFilter.setUpperBound(new StringLiteral("2019-08-22"), true);

        Map<String, PartitionColumnFilter> filters = Maps.newHashMap();
        filters.put("dealDate", dealDateFilter);

        ColumnRefFactory columnRefFactory = new ColumnRefFactory();
        Map<ColumnRefOperator, Column> scanColumnMap = Maps.newHashMap();

        ColumnRefOperator column1 = columnRefFactory.create("dealDate", DateType.DATE, false);
        scanColumnMap.put(column1, new Column("dealDate", DateType.DATE, false));

        BinaryPredicateOperator binaryPredicateOperator1 =
                new BinaryPredicateOperator(BinaryType.GE, column1,
                        ConstantOperator.createDate(LocalDateTime.of(2019, 8, 22, 0, 0, 0)));
        BinaryPredicateOperator binaryPredicateOperator2 =
                new BinaryPredicateOperator(BinaryType.LE, column1,
                        ConstantOperator.createDate(LocalDateTime.of(2019, 8, 22, 0, 0, 0)));

        ScalarOperator predicate = Utils.compoundAnd(binaryPredicateOperator1, binaryPredicateOperator2);

        LogicalOlapScanOperator operator =
                new LogicalOlapScanOperator(olapTable, scanColumnMap, Maps.newHashMap(), null, -1, predicate,
                        1, Lists.newArrayList(1L), null, false, Lists.newArrayList(), Lists.newArrayList(), null,
                        false);
        operator.setPredicate(predicate);

        // Mock RangeDistributionPruner to ensure RANGE branch in OptDistributionPruner is exercised
        new MockUp<RangeDistributionPruner>() {
            @Mock
            public java.util.Collection<Long> prune() {
                return tabletIds;
            }
        };

        new MockUp<MetaUtils>() {
            @Mock
            public List<Column> getRangeDistributionColumns(OlapTable olapTable) {
                return columns;
            }
        };

        new Expectations() {
            {
                olapTable.getPartition(anyLong);
                result = partition;

                olapTable.getIdToColumn();
                result = idToColumn;

                partition.getSubPartitions();
                result = Arrays.asList(physicalPartition);

<<<<<<< HEAD
                physicalPartition.getLatestIndex(anyLong);
=======
                physicalPartition.hasStorageData();
                result = true;

                physicalPartition.getQueryableIndex(anyLong);
>>>>>>> 60331f5 ([Enhancement] Skip never-loaded sub-partitions when selecting scan tablets (#88006))
                result = index;

                partition.getDistributionInfo();
                result = distributionInfo;

                distributionInfo.getType();
                result = DistributionInfo.DistributionInfoType.RANGE;
            }
        };

        DistributionPruneRule rule = new DistributionPruneRule();

        assertEquals(0, operator.getSelectedTabletId().size());
        OptExpression optExpression =
                rule.transform(new OptExpression(operator), OptimizerFactory.mockContext(new ColumnRefFactory()))
                        .get(0);

        assertEquals(tabletIds, ((LogicalOlapScanOperator) optExpression.getOp()).getSelectedTabletId());
    }

    @Test
    public void transformSkipsNeverLoadedSubPartitions(@Mocked OlapTable olapTable, @Mocked Partition partition,
                                                       @Mocked PhysicalPartition neverLoaded,
                                                       @Mocked PhysicalPartition loaded,
                                                       @Mocked MaterializedIndex loadedIndex,
                                                       @Mocked DistributionInfo distributionInfo) {
        ColumnRefFactory columnRefFactory = new ColumnRefFactory();
        Map<ColumnRefOperator, Column> scanColumnMap = Maps.newHashMap();
        ColumnRefOperator column1 = columnRefFactory.create("dealDate", DateType.DATE, false);
        scanColumnMap.put(column1, new Column("dealDate", DateType.DATE, false));

        LogicalOlapScanOperator operator =
                new LogicalOlapScanOperator(olapTable, scanColumnMap, Maps.newHashMap(), null, -1, null,
                        1, Lists.newArrayList(1L), null, false, Lists.newArrayList(), Lists.newArrayList(), null,
                        false);

        new Expectations() {
            {
                olapTable.getPartition(anyLong);
                result = partition;

                partition.getSubPartitions();
                result = Arrays.asList(neverLoaded, loaded);

                neverLoaded.hasStorageData();
                result = false;

                neverLoaded.getQueryableIndex(anyLong);
                times = 0;

                loaded.hasStorageData();
                result = true;

                loaded.getQueryableIndex(anyLong);
                result = loadedIndex;

                partition.getDistributionInfo();
                result = distributionInfo;

                distributionInfo.getType();
                result = DistributionInfo.DistributionInfoType.RANDOM;

                loadedIndex.getTabletIdsInOrder();
                result = Lists.newArrayList(4L, 5L, 6L);
            }
        };

        DistributionPruneRule rule = new DistributionPruneRule();
        OptExpression optExpression =
                rule.transform(new OptExpression(operator), OptimizerFactory.mockContext(new ColumnRefFactory()))
                        .get(0);

        assertEquals(Lists.newArrayList(4L, 5L, 6L),
                ((LogicalOlapScanOperator) optExpression.getOp()).getSelectedTabletId());
    }
}
