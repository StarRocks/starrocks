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

package com.starrocks.sql.optimizer.operator.logical;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PartitionNames;
import com.starrocks.catalog.Table;
import com.starrocks.common.VectorSearchOptions;
import com.starrocks.sql.ast.TableSampleClause;
import com.starrocks.sql.optimizer.base.DistributionSpec;
import com.starrocks.sql.optimizer.operator.Operator;
import com.starrocks.sql.optimizer.operator.OperatorType;
import com.starrocks.sql.optimizer.operator.OperatorVisitor;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;

import java.util.List;
import java.util.Map;
import java.util.Objects;

public final class LogicalOlapScanOperator extends LogicalScanOperator {
    private DistributionSpec distributionSpec;
    private boolean parallelRangeScan;
    private boolean groupedRangeScan;
    private List<Integer> orderedPhysicalCUniqueIds = List.of();
    private long selectedIndexMetaId;
    private List<Long> selectedPartitionId;
    private PartitionNames partitionNames;
    private boolean hasTableHints;
    private List<Long> selectedTabletId;
    private List<Long> hintsTabletIds;
    private List<Long> hintsReplicaIds;

    private List<ScalarOperator> prunedPartitionPredicates;
<<<<<<< HEAD
=======
    // The partition expression conjuncts (e.g. concat(y, m) = '202609') the LIST partition pruner applied exactly: the
    // selected partitions hold exactly their rows. They stay in the predicate; the row count estimate leaves them out.
    private List<ScalarOperator> fullyAppliedPartitionConjuncts = List.of();
    // For EXPLAIN only: how the delta-based scan pruning of an incremental refresh pruned this scan. Like
    // prunedPartitionPredicates, it is not part of equals and hashCode.
    private Optional<IvmDeltaBasedPartitionPruning<ScalarOperator>> deltaBasedPartitionPruning = Optional.empty();
>>>>>>> 7f29cdca1b5... [BugFix][RB-1306] Fix Iceberg metadata DELETE with an OR of casts and prune LIST partitions by expressions (#75255)
    private boolean usePkIndex;
    private TableSampleClause sample;

    // record if this scan is derived from SplitScanORToUnionRule
    private boolean fromSplitOR;

    private long gtid = 0;

    private VectorSearchOptions vectorSearchOptions = new VectorSearchOptions();

    // Only for UT
    public LogicalOlapScanOperator(Table table) {
        this(table, Maps.newHashMap(), Maps.newHashMap(), null, Operator.DEFAULT_LIMIT, null);
    }

    public LogicalOlapScanOperator(
            Table table,
            Map<ColumnRefOperator, Column> colRefToColumnMetaMap,
            Map<Column, ColumnRefOperator> columnMetaToColRefMap,
            DistributionSpec distributionSpec,
            long limit,
            ScalarOperator predicate) {
        this(table, colRefToColumnMetaMap, columnMetaToColRefMap, distributionSpec, limit, predicate,
                ((OlapTable) table).getBaseIndexMetaId(),
                null,
                null,
                false,
                Lists.newArrayList(),
                Lists.newArrayList(),
                Lists.newArrayList(),
                false);
    }

    public LogicalOlapScanOperator(
            Table table,
            Map<ColumnRefOperator, Column> colRefToColumnMetaMap,
            Map<Column, ColumnRefOperator> columnMetaToColRefMap,
            DistributionSpec distributionSpec,
            long limit,
            ScalarOperator predicate,
            long selectedIndexMetaId,
            List<Long> selectedPartitionId,
            PartitionNames partitionNames,
            boolean hasTableHints,
            List<Long> selectedTabletId,
            List<Long> hintsTabletIds,
            List<Long> hintsReplicaIds,
            boolean usePkIndex) {
        super(OperatorType.LOGICAL_OLAP_SCAN, table, colRefToColumnMetaMap, columnMetaToColRefMap, limit, predicate,
                null);

        Preconditions.checkState(table instanceof OlapTable);
        this.distributionSpec = distributionSpec;
        this.selectedIndexMetaId = selectedIndexMetaId;
        this.selectedPartitionId = selectedPartitionId;
        this.partitionNames = partitionNames;
        this.hasTableHints = hasTableHints;
        this.selectedTabletId = selectedTabletId;
        this.hintsTabletIds = hintsTabletIds;
        this.hintsReplicaIds = hintsReplicaIds;
        this.prunedPartitionPredicates = Lists.newArrayList();
        this.usePkIndex = usePkIndex;
    }

    private LogicalOlapScanOperator() {
        super(OperatorType.LOGICAL_OLAP_SCAN);
        this.prunedPartitionPredicates = ImmutableList.of();
    }

    public boolean isGroupedRangeScan() {
        return groupedRangeScan;
    }

    public List<Integer> getOrderedPhysicalCUniqueIds() {
        return orderedPhysicalCUniqueIds;
    }

    public boolean isParallelRangeScan() {
        return parallelRangeScan;
    }

    public DistributionSpec getDistributionSpec() {
        return distributionSpec;
    }

    public long getSelectedIndexMetaId() {
        return selectedIndexMetaId;
    }

    public List<Long> getSelectedPartitionId() {
        return selectedPartitionId;
    }

    public PartitionNames getPartitionNames() {
        return partitionNames;
    }

    public List<Long> getSelectedTabletId() {
        return selectedTabletId;
    }

    public long getGtid() {
        return gtid;
    }

    @Override
    public boolean isEmptyOutputRows() {
        return selectedTabletId == null || selectedTabletId.isEmpty() ||
                selectedPartitionId == null || selectedPartitionId.isEmpty();
    }

    public List<Long> getHintsTabletIds() {
        return hintsTabletIds;
    }

    public List<Long> getHintsReplicaIds() {
        return hintsReplicaIds;
    }

    public boolean hasTableHints() {
        return hasTableHints;
    }

    public boolean isUsePkIndex() {
        return usePkIndex;
    }

    public List<ScalarOperator> getPrunedPartitionPredicates() {
        return prunedPartitionPredicates;
    }

<<<<<<< HEAD
=======
    public List<ScalarOperator> getFullyAppliedPartitionConjuncts() {
        return fullyAppliedPartitionConjuncts;
    }

    public Optional<IvmDeltaBasedPartitionPruning<ScalarOperator>> getDeltaBasedPartitionPruning() {
        return deltaBasedPartitionPruning;
    }

>>>>>>> 7f29cdca1b5... [BugFix][RB-1306] Fix Iceberg metadata DELETE with an OR of casts and prune LIST partitions by expressions (#75255)
    public boolean isFromSplitOR() {
        return fromSplitOR;
    }

    public VectorSearchOptions getVectorSearchOptions() {
        return vectorSearchOptions;
    }

    public void setVectorSearchOptions(VectorSearchOptions vectorSearchOptions) {
        this.vectorSearchOptions = vectorSearchOptions;
    }

    public TableSampleClause getSample() {
        return sample;
    }

    public void setSample(TableSampleClause sample) {
        this.sample = sample;
    }

    public boolean isSample() {
        return sample != null && sample.isUseSampling();
    }

    @Override
    public <R, C> R accept(OperatorVisitor<R, C> visitor, C context) {
        return visitor.visitLogicalOlapScan(this, context);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }

        if (!super.equals(o)) {
            return false;
        }

        LogicalOlapScanOperator that = (LogicalOlapScanOperator) o;
        return groupedRangeScan == that.groupedRangeScan
                && orderedPhysicalCUniqueIds.equals(that.orderedPhysicalCUniqueIds)
                && parallelRangeScan == that.parallelRangeScan &&
                selectedIndexMetaId == that.selectedIndexMetaId &&
                gtid == that.gtid &&
                Objects.equals(distributionSpec, that.distributionSpec) &&
                Objects.equals(selectedPartitionId, that.selectedPartitionId) &&
                Objects.equals(partitionNames, that.partitionNames) &&
                Objects.equals(selectedTabletId, that.selectedTabletId) &&
                Objects.equals(sample, that.sample) &&
                Objects.equals(hintsTabletIds, that.hintsTabletIds) &&
                Objects.equals(hintsReplicaIds, that.hintsReplicaIds);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), parallelRangeScan, groupedRangeScan, orderedPhysicalCUniqueIds,
                selectedIndexMetaId, gtid, selectedPartitionId,
                selectedTabletId, hintsTabletIds, hintsReplicaIds, sample);
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder
            extends LogicalScanOperator.Builder<LogicalOlapScanOperator, LogicalOlapScanOperator.Builder> {
        @Override
        protected LogicalOlapScanOperator newInstance() {
            return new LogicalOlapScanOperator();
        }

        @Override
        public Builder withOperator(LogicalOlapScanOperator scanOperator) {
            super.withOperator(scanOperator);

            builder.distributionSpec = scanOperator.distributionSpec;
            builder.parallelRangeScan = scanOperator.parallelRangeScan;
            builder.groupedRangeScan = scanOperator.groupedRangeScan;
            builder.orderedPhysicalCUniqueIds = scanOperator.orderedPhysicalCUniqueIds;
            builder.selectedIndexMetaId = scanOperator.selectedIndexMetaId;
            builder.gtid = scanOperator.gtid;
            builder.selectedPartitionId = scanOperator.selectedPartitionId;
            builder.partitionNames = scanOperator.partitionNames;
            builder.hasTableHints = scanOperator.hasTableHints;
            builder.selectedTabletId = scanOperator.selectedTabletId;
            builder.hintsTabletIds = scanOperator.hintsTabletIds;
            builder.hintsReplicaIds = scanOperator.hintsReplicaIds;
            builder.prunedPartitionPredicates = scanOperator.prunedPartitionPredicates;
<<<<<<< HEAD
=======
            builder.fullyAppliedPartitionConjuncts = scanOperator.fullyAppliedPartitionConjuncts;
            builder.deltaBasedPartitionPruning = scanOperator.deltaBasedPartitionPruning;
>>>>>>> 7f29cdca1b5... [BugFix][RB-1306] Fix Iceberg metadata DELETE with an OR of casts and prune LIST partitions by expressions (#75255)
            builder.usePkIndex = scanOperator.usePkIndex;
            builder.fromSplitOR = scanOperator.fromSplitOR;
            builder.vectorSearchOptions = scanOperator.vectorSearchOptions;
            builder.sample = scanOperator.getSample();
            return this;
        }

        public Builder setGroupedRangeScan(boolean groupedRangeScan) {
            builder.groupedRangeScan = groupedRangeScan;
            return this;
        }

        public Builder setOrderedPhysicalCUniqueIds(List<Integer> ids) {
            builder.orderedPhysicalCUniqueIds = List.copyOf(ids);
            return this;
        }

        public Builder setParallelRangeScan(boolean parallelRangeScan) {
            builder.parallelRangeScan = parallelRangeScan;
            return this;
        }

        public Builder setSelectedIndexId(long selectedIndexId) {
            builder.selectedIndexMetaId = selectedIndexId;
            return this;
        }

        public Builder setGtid(long gtid) {
            builder.gtid = gtid;
            return this;
        }

        public Builder setSelectedTabletId(List<Long> selectedTabletId) {
            builder.selectedTabletId = ImmutableList.copyOf(selectedTabletId);
            return this;
        }

        public Builder setSelectedPartitionId(List<Long> selectedPartitionId) {
            if (selectedPartitionId == null) {
                builder.selectedPartitionId = null;
            } else {
                builder.selectedPartitionId = ImmutableList.copyOf(selectedPartitionId);
            }
            return this;
        }

        public Builder setPrunedPartitionPredicates(List<ScalarOperator> prunedPartitionPredicates) {
            builder.prunedPartitionPredicates = ImmutableList.copyOf(prunedPartitionPredicates);
            return this;
        }

<<<<<<< HEAD
=======
        public Builder setFullyAppliedPartitionConjuncts(List<ScalarOperator> conjuncts) {
            builder.fullyAppliedPartitionConjuncts = ImmutableList.copyOf(conjuncts);
            return this;
        }

        public Builder setDeltaBasedPartitionPruning(IvmDeltaBasedPartitionPruning<ScalarOperator> partitionPruning) {
            builder.deltaBasedPartitionPruning = Optional.of(partitionPruning);
            return this;
        }

>>>>>>> 7f29cdca1b5... [BugFix][RB-1306] Fix Iceberg metadata DELETE with an OR of casts and prune LIST partitions by expressions (#75255)
        public Builder setDistributionSpec(DistributionSpec distributionSpec) {
            builder.distributionSpec = distributionSpec;
            return this;
        }

        public Builder setPartitionNames(PartitionNames partitionNames) {
            builder.partitionNames = partitionNames;
            return this;
        }

        public Builder setHintsTabletIds(List<Long> hintsTabletIds) {
            builder.hintsTabletIds = ImmutableList.copyOf(hintsTabletIds);
            return this;
        }

        public Builder setHintsReplicaIds(List<Long> hintsReplicaIds) {
            builder.hintsReplicaIds = ImmutableList.copyOf(hintsReplicaIds);
            return this;
        }

        public Builder setHasTableHints(boolean hasTableHints) {
            builder.hasTableHints = hasTableHints;
            return this;
        }

        public Builder setFromSplitOR(boolean fromSplitOR) {
            builder.fromSplitOR = fromSplitOR;
            return this;
        }

        public Builder setUsePkIndex(boolean usePkIndex) {
            builder.usePkIndex = usePkIndex;
            return this;
        }

        public Builder setSample(TableSampleClause sample) {
            builder.sample = sample;
            return this;
        }
    }
}
