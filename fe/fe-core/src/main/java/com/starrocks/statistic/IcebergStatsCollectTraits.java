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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.connector.PartitionInfo;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.iceberg.IcebergApiConverter;
import com.starrocks.connector.iceberg.IcebergPartitionTransform;
import com.starrocks.connector.iceberg.IcebergPartitionUtils;
import com.starrocks.connector.iceberg.Partition;
import com.starrocks.connector.partitiontraits.IcebergPartitionTraits;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

// Iceberg: partitions come from partition transforms of possibly several specs, the hidden file-path column names
// a row's data file, and small partitions of one spec can be collected by one query.
class IcebergStatsCollectTraits extends ExternalStatsCollectTraits {
    private static final Logger LOG = LogManager.getLogger(IcebergStatsCollectTraits.class);

    private final IcebergTable icebergTable;

    IcebergStatsCollectTraits(IcebergTable table) {
        super(table);
        this.icebergTable = table;
    }

    @Override
    String fileUnitColumn() {
        return IcebergTable.FILE_PATH;
    }

    // An unpartitioned Iceberg table read under the scan budget may be truncated, and then its distinct counts are
    // estimated over file units: the collection query itself yields what that needs.
    @Override
    boolean fileUnitsInCollectionQuery() {
        return true;
    }

    @Override
    boolean canBatchPartitions() {
        return partitionsSafeToBatch(icebergTable);
    }

    // A batched query tells its partitions apart row by row in the backend (a CASE over the partitions'
    // predicates, first match wins), where a single-partition query reads each partition on its own. That only
    // gives the same rows per partition when no two partitions overlap, which holds within one partition spec;
    // after evolution a partition of an older spec can contain those of a newer one (year=2025 vs
    // month=2025-01).
    //
    // Trade-off: a table with more than one spec reads one partition per query, as before batching existed. We
    // give up the per-query saving there rather than split overlapping rows in the backend, since evolved tables
    // are a small share and a wrong attribution silently skews per-partition stats. Reading the overlapping
    // partitions one by one still counts their shared rows once per spec; that over-count predates batching and
    // is left as it is.
    @VisibleForTesting
    static boolean partitionsSafeToBatch(IcebergTable table) {
        return table.getNativeTable().specs().size() == 1;
    }

    @Override
    List<String> identityKeyColumns(List<String> batchPartitions) {
        List<String> keyColumns = null;
        List<PartitionInfo> infos = IcebergPartitionTraits.build(icebergTable).getPartitions(batchPartitions);
        for (PartitionInfo info : infos) {
            PartitionSpec spec = icebergTable.getNativeTable().specs().get(((Partition) info).getSpecId());
            if (spec == null) {
                return null;
            }
            List<String> columns = new ArrayList<>();
            for (PartitionField field : spec.fields()) {
                if (field.transform().isVoid()) {
                    continue;
                }
                if (!field.transform().isIdentity()) {
                    return null;
                }
                columns.add(spec.schema().findColumnName(field.sourceId()));
            }
            if (columns.isEmpty() || (keyColumns != null && !keyColumns.equals(columns))) {
                return null;
            }
            keyColumns = columns;
        }
        return keyColumns;
    }

    // Built from the partition's own spec and transforms; Iceberg marks a null partition value itself, so the
    // table's null values are not consulted.
    @Override
    List<String> partitionPredicates(String partitionName, Collection<String> nullValues) {
        List<PartitionInfo> partitionInfos = IcebergPartitionTraits.build(icebergTable).
                getPartitions(Lists.newArrayList(partitionName));
        Preconditions.checkArgument(partitionInfos.size() == 1,
                "Partition %s not found in table %s", partitionName, table.getName());
        Partition partition = (Partition) partitionInfos.get(0);
        PartitionSpec spec = icebergTable.getNativeTable().specs().get(partition.getSpecId());
        if (spec == null) {
            // Fallback to current spec when the provided specId is not found
            spec = icebergTable.getNativeTable().spec();
        }

        Schema schema = spec.schema();
        List<PartitionField> partitionFields = spec.fields();
        List<String> partitionValues = toIcebergPartitionValues(partitionName, partitionFields);
        if (partitionValues.size() != partitionFields.size()) {
            throw new StarRocksConnectorException("Partition values size %s not match spec fields size %s in %s",
                    partitionValues.size(), partitionFields.size(), partitionName);
        }

        List<String> partitionPredicate = Lists.newArrayList();
        for (int i = 0; i < partitionFields.size(); i++) {
            PartitionField field = partitionFields.get(i);
            String partitionColumnName = schema.findColumnName(field.sourceId());
            String partitionValue = partitionValues.get(i);
            if (partitionValue.equals(IcebergApiConverter.PARTITION_NULL_VALUE)) {
                partitionPredicate.add(StatisticUtils.quoting(partitionColumnName) + " IS NULL");
            } else if (isSupportedPartitionTransform(field)) {
                partitionPredicate.add(IcebergPartitionUtils.convertPartitionTransformToPredicate(icebergTable, field,
                        partitionColumnName, partitionValue));
            } else {
                partitionPredicate.add(partitionEquals(partitionColumnName, partitionValue));
            }
        }
        return partitionPredicate;
    }

    // Iceberg partition names are built from unescaped human-readable values (e.g. host=https://a.com/dt=2024-01-01),
    // so splitting on "/" is ambiguous. Use the spec field names as delimiters instead.
    static List<String> toIcebergPartitionValues(String partitionName, List<PartitionField> partitionFields) {
        List<String> partitionValues = Lists.newArrayList();
        int start = 0;
        for (int i = 0; i < partitionFields.size(); i++) {
            String prefix = partitionFields.get(i).name() + "=";
            if (!partitionName.startsWith(prefix, start)) {
                break;
            }
            start += prefix.length();
            int end = partitionName.length();
            if (i + 1 < partitionFields.size()) {
                end = partitionName.indexOf("/" + partitionFields.get(i + 1).name() + "=", start);
                if (end == -1) {
                    end = partitionName.length();
                }
            }
            partitionValues.add(partitionName.substring(start, end));
            start = end + 1;
        }
        return partitionValues;
    }

    // now only support identity/year/month/day/hour transform
    private boolean isSupportedPartitionTransform(PartitionField partitionField) {
        IcebergPartitionTransform transform = IcebergPartitionTransform.fromString(partitionField.transform().toString());
        if (!IcebergPartitionUtils.isSupportedConvertPartitionTransform(transform)) {
            LOG.warn("Partition transform {} not supported to analyze, table: {}", transform, table.getName());
            throw new StarRocksConnectorException("Partition transform " + transform + " not supported to analyze, " +
                    "table: " + table.getName());
        }
        return true;
    }
}
