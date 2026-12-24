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


package com.starrocks.sql.optimizer.rewrite;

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
import com.starrocks.catalog.Table;
import com.starrocks.planner.HashDistributionPruner;
import com.starrocks.planner.PartitionColumnFilter;
import com.starrocks.planner.RangeDistributionPruner;
import com.starrocks.sql.common.MetaUtils;
import com.starrocks.sql.optimizer.operator.ColumnFilterConverter;
import com.starrocks.sql.optimizer.operator.logical.LogicalOlapScanOperator;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Collection;
import java.util.List;
import java.util.Map;

public class OptDistributionPruner {
    private static final Logger LOG = LogManager.getLogger(OptDistributionPruner.class);

    public static List<Long> pruneTabletIds(LogicalOlapScanOperator olapScanOperator,
                                            List<Long> selectedPartitionIds) {
        OlapTable olapTable = (OlapTable) olapScanOperator.getTable();

        List<Long> result = Lists.newArrayList();
        for (Long partitionId : selectedPartitionIds) {
            Partition partition = olapTable.getPartition(partitionId);
            for (PhysicalPartition physicalPartition : partition.getSubPartitions()) {
<<<<<<< HEAD
                MaterializedIndex table = physicalPartition.getLatestIndex(olapScanOperator.getSelectedIndexMetaId());
                Collection<Long> tabletIds = distributionPrune(table, partition.getDistributionInfo(),
                        olapScanOperator, olapTable.getIdToColumn());
=======
                // A sub-partition that has never been loaded has no rows at any readable version.
                if (!physicalPartition.hasStorageData()) {
                    continue;
                }
                MaterializedIndex index = physicalPartition.getQueryableIndex(selectedIndexMetaId);
                Collection<Long> tabletIds = distributionPrune(index, partition.getDistributionInfo(),
                        scan, olapTable.getIdToColumn());
>>>>>>> 60331f5 ([Enhancement] Skip never-loaded sub-partitions when selecting scan tablets (#88006))
                result.addAll(tabletIds);
            }
        }
        return result;
    }

    private static Collection<Long> distributionPrune(MaterializedIndex index, DistributionInfo distributionInfo,
                                                      LogicalOlapScanOperator operator, Map<ColumnId, Column> idToColumn) {
        if (distributionInfo.getType() == DistributionInfo.DistributionInfoType.HASH ||
                distributionInfo.getType() == DistributionInfo.DistributionInfoType.RANGE) {
            Map<String, PartitionColumnFilter> filters = Maps.newHashMap();
            Table table = operator.getTable();
            if (table.isExprPartitionTable()) {
                // Bucketing needs to use the original predicate for hashing
                ColumnFilterConverter.convertColumnFilterWithoutExpr(operator.getPredicate(), filters, table);
            } else {
                filters = operator.getColumnFilters();
            }

            if (distributionInfo.getType() == DistributionInfo.DistributionInfoType.HASH) {
                HashDistributionInfo info = (HashDistributionInfo) distributionInfo;
                HashDistributionPruner pruner = new HashDistributionPruner(index.getTabletIdsInOrder(),
                        MetaUtils.getColumnsByColumnIds(idToColumn, info.getDistributionColumns()),
                        filters);
                return pruner.prune();
            } else {
                RangeDistributionPruner pruner = new RangeDistributionPruner(index.getTablets(),
                        MetaUtils.getRangeDistributionColumns((OlapTable) operator.getTable()),
                        filters);
                return pruner.prune();
            }
        }

        return index.getTabletIdsInOrder();
    }
}
