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

package com.starrocks.statistic;

import com.google.common.collect.Lists;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.Table;
import com.starrocks.connector.PartitionUtil;

import java.util.Collection;
import java.util.List;

/**
 * How ExternalFullStatisticsCollectJob collects one table format: the parts of the collection that depend on the
 * connector (snapshot pinning, the file unit of the sampled distinct-count estimate, partition batching, partition
 * predicates). The job keeps the SQL templates, the scan budget and the job flow, and asks this object for the rest.
 *
 * This class is the default, which fits a table whose partitions are plain column values (Hive, Hudi, Paimon...);
 * {@link IcebergStatsCollectTraits} and {@link DeltaLakeStatsCollectTraits} override what their format does
 * differently.
 */
class ExternalStatsCollectTraits {
    protected final Table table;

    ExternalStatsCollectTraits(Table table) {
        this.table = table;
    }

    static ExternalStatsCollectTraits build(Table table) {
        if (table.isIcebergTable()) {
            return new IcebergStatsCollectTraits((IcebergTable) table);
        }
        if (table.isDeltalakeTable()) {
            return new DeltaLakeStatsCollectTraits(table);
        }
        return new ExternalStatsCollectTraits(table);
    }

    // The snapshot version the job's partition row counts were read from, or null when the connector does not
    // check that the collection queries plan against the same snapshot.
    Long expectedSnapshotVersion() {
        return null;
    }

    // The snapshot version a fresh query on the table would plan against now; null when unavailable.
    Long currentSnapshotVersion(String catalogName) {
        return null;
    }

    // The column naming the data file a row comes from, which the distinct-count estimate of a truncated sample of
    // an unpartitioned table uses as its unit (see ExternalFullStatisticsCollectJob#estimateSampleNdv); null when
    // the table has none, and then no such estimate is made.
    String fileUnitColumn() {
        return null;
    }

    // Whether the collection query itself yields the file-unit counts (one scan for both), instead of a separate
    // query run only when the sample was truncated.
    boolean fileUnitsInCollectionQuery() {
        return false;
    }

    // Whether several partitions can be collected by one query that tells them apart row by row.
    boolean canBatchPartitions() {
        return false;
    }

    // Source columns of the partition keys when every partition of a batch is identity-partitioned on the same
    // columns (the batched query then groups by them), else null.
    List<String> identityKeyColumns(List<String> batchPartitions) {
        return null;
    }

    // Predicates selecting the rows of one partition, ANDed by the caller.
    List<String> partitionPredicates(String partitionName, Collection<String> nullValues) {
        List<String> partitionColumnNames = table.getPartitionColumnNames();
        List<String> partitionValues = PartitionUtil.toPartitionValues(partitionName);
        List<String> partitionPredicate = Lists.newArrayList();
        for (int i = 0; i < partitionColumnNames.size(); i++) {
            String partitionColumnName = partitionColumnNames.get(i);
            String partitionValue = partitionValues.get(i);
            if (nullValues.contains(partitionValue)) {
                partitionPredicate.add(StatisticUtils.quoting(partitionColumnName) + " IS NULL");
            } else {
                partitionPredicate.add(partitionEquals(partitionColumnName, partitionValue));
            }
        }
        return partitionPredicate;
    }

    // `col = value` for one partition column; see ExternalFullStatisticsCollectJob#partitionValueLiteral for why
    // an integer column gets an unquoted literal.
    protected String partitionEquals(String partitionColumnName, String partitionValue) {
        Column column = table.getColumn(partitionColumnName);
        return StatisticUtils.quoting(partitionColumnName) + " = "
                + ExternalFullStatisticsCollectJob.partitionValueLiteral(column == null ? null : column.getType(),
                partitionValue);
    }
}
