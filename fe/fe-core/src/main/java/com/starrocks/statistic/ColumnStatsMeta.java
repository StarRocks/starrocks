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

import com.google.common.base.Preconditions;
import com.google.gson.annotations.SerializedName;
import com.starrocks.persist.image.ProtoDateTimes;
import com.starrocks.persist.image.ProtoEnums;
import com.starrocks.persist.image.ProtoLists;
import com.starrocks.persist.proto.AnalyzeTypePB;
import com.starrocks.persist.proto.ColumnStatsMetaMapPB;
import com.starrocks.persist.proto.ColumnStatsMetaPB;

import java.time.LocalDateTime;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Meta of column-level statistics
 */
public class ColumnStatsMeta {

    @SerializedName("columnName")
    private String columnName;

    @SerializedName("type")
    private StatsConstants.AnalyzeType type;

    @SerializedName("updateTime")
    private LocalDateTime updateTime;

    @SerializedName("sampledPartitions")
    private Set<Long> sampledPartitionsHashValue;

    @SerializedName("allPartitionSize")
    private int allPartitionSize;

    // How many partitions the collection that wrote this entry set out to read, against which
    // sampledPartitions is the number it managed to read. The two differ when a collection was cut short -
    // some queries were tolerated away, or the job failed outright after collecting part of the table - and
    // the gap is the only durable record that the column is not as covered as it was meant to be. Without
    // it a partial collection looks exactly like a complete one to the scheduler, which then skips the
    // column for as long as the table itself does not change (see
    // StatisticsCollectJobFactory#needCollectStatsColumns): on a table that is never written again, "never
    // again" is how long the missing partitions stay missing.
    //
    // 0 on entries written before this was recorded, and on entries that carry no partition set at all
    // (AnalyzeType.FULL): both mean "nothing here says the coverage is short", so they are left alone.
    // Deliberately a count and not, say, a format-specific version marker - every connector has partitions,
    // and nothing else about them needs to be understood to tell a partial collection from a whole one.
    @SerializedName("requestedPartitionCount")
    private int requestedPartitionCount;

    // Whole-table distinct count estimated at collection time, for a column whose rows come from a scan the
    // bounded-cost budget truncated inside an unpartitioned table (see
    // ExternalFullStatisticsCollectJob#estimateSampleNdv). The stored HLL only counts the sampled rows and
    // cannot be scaled, and with one partition there is nothing for the read-time partition extrapolation
    // to work with, so the estimate is recorded here and used in place of the sketch's count. 0 = none,
    // which is also what entries written before this existed read as.
    @SerializedName("sampleNdvEstimate")
    private double sampleNdvEstimate;

    // Whole-table row and null counts estimated by strata when the sample was collected (see
    // ExternalSampleStatisticsCollectJob#estimateStrata); 0 when none was made, and then the read path
    // extrapolates from the sampled partitions as before.
    @SerializedName("sampleRowCountEstimate")
    private double sampleRowCountEstimate;

    @SerializedName("sampleNullCountEstimate")
    private double sampleNullCountEstimate;

    // How many of the table's partitions still have no statistics rows for this column, written by the
    // query-triggered sample that accumulates partitions over several collections (see
    // ExternalSampleBatchPlanner). > 0: another collection can add partitions; 0: every partition has rows;
    // null: not written by such a collection, and the entry means what it did before.
    @SerializedName("remainingPartitionCount")
    private Integer remainingPartitionCount;

    public ColumnStatsMeta(String columnName, StatsConstants.AnalyzeType type, LocalDateTime updateTime) {
        this(columnName, type, updateTime, new HashSet<>(), -1);
    }

    public ColumnStatsMeta(String columnName, StatsConstants.AnalyzeType type, LocalDateTime updateTime,
                           Set<Long> sampledPartitionsHashValue, int allPartitionSize) {
        this(columnName, type, updateTime, sampledPartitionsHashValue, allPartitionSize, 0);
    }

    public ColumnStatsMeta(String columnName, StatsConstants.AnalyzeType type, LocalDateTime updateTime,
                           Set<Long> sampledPartitionsHashValue, int allPartitionSize,
                           int requestedPartitionCount) {
        this.columnName = columnName;
        this.type = type;
        this.updateTime = updateTime;
        this.sampledPartitionsHashValue = sampledPartitionsHashValue;
        this.allPartitionSize = allPartitionSize;
        this.requestedPartitionCount = requestedPartitionCount;
    }

    public String getColumnName() {
        return columnName;
    }

    public void setColumnName(String columnName) {
        this.columnName = columnName;
    }

    public StatsConstants.AnalyzeType getType() {
        return type;
    }

    public void setType(StatsConstants.AnalyzeType type) {
        this.type = type;
    }

    public LocalDateTime getUpdateTime() {
        return updateTime;
    }

    public void setUpdateTime(LocalDateTime updateTime) {
        this.updateTime = updateTime;
    }

    public Set<Long> getSampledPartitionsHashValue() {
        return sampledPartitionsHashValue;
    }

    public int getAllPartitionSize() {
        return allPartitionSize;
    }

    public int getRequestedPartitionCount() {
        return requestedPartitionCount;
    }

    public double getSampleNdvEstimate() {
        return sampleNdvEstimate;
    }

    public void setSampleNdvEstimate(double sampleNdvEstimate) {
        this.sampleNdvEstimate = sampleNdvEstimate;
    }

    public double getSampleRowCountEstimate() {
        return sampleRowCountEstimate;
    }

    public void setSampleRowCountEstimate(double sampleRowCountEstimate) {
        this.sampleRowCountEstimate = sampleRowCountEstimate;
    }

    public double getSampleNullCountEstimate() {
        return sampleNullCountEstimate;
    }

    public void setSampleNullCountEstimate(double sampleNullCountEstimate) {
        this.sampleNullCountEstimate = sampleNullCountEstimate;
    }

    public Integer getRemainingPartitionCount() {
        return remainingPartitionCount;
    }

    public void setRemainingPartitionCount(Integer remainingPartitionCount) {
        this.remainingPartitionCount = remainingPartitionCount;
    }

    /**
     * Whether another collection can still add partitions to this sampled column, given that at most
     * `maxPartitions` of them are to be covered (<= 0: no limit). An entry written before the remaining count
     * existed answers from the partitions it recorded.
     */
    public boolean isSampleExtendable(int maxPartitions) {
        if (type != StatsConstants.AnalyzeType.SAMPLE || allPartitionSize <= 0) {
            return false;
        }
        int covered;
        if (remainingPartitionCount != null) {
            covered = allPartitionSize - remainingPartitionCount;
        } else if (sampledPartitionsHashValue != null && !sampledPartitionsHashValue.isEmpty()) {
            covered = sampledPartitionsHashValue.size();
        } else {
            return false;
        }
        return covered < allPartitionSize && (maxPartitions <= 0 || covered < maxPartitions);
    }

    /**
     * Whether the collection that wrote this entry left partitions of its own request uncollected, so the
     * column should be collected again even if nothing about the table has changed since.
     *
     * <p>FULL entries are complete by definition - they describe the whole table and carry no partition
     * set - and entries written before requestedPartitionCount existed say nothing either way, so both
     * answer false and keep their previous scheduling behaviour.
     */
    public boolean isCoverageIncomplete() {
        return type != StatsConstants.AnalyzeType.FULL
                && requestedPartitionCount > 0
                && sampledPartitionsHashValue != null
                && sampledPartitionsHashValue.size() < requestedPartitionCount;
    }

    /**
     * Whether the column's rows are expected to cover the whole table, as a FULL entry's are, even though the
     * entry is SAMPLE: a FULL collection that refreshed only some partitions is committed as SAMPLE over the
     * table's partition count with no partition set and no requested count (see
     * StatisticExecutor#commitExternalStatistics), so the read path extrapolates by the partitions its rows
     * actually come from. Everything except the read path treats such a column like a FULL one - dropped
     * partition cleanup, and keeping it when a later run covers only part of it. A collected SAMPLE entry
     * always records the partitions it sampled, so an empty set with a known partition count tells the two
     * apart without a new field. The accumulating sample records no set either, and says itself how many
     * partitions it still misses.
     */
    public boolean isFullCoverageByRows() {
        return type == StatsConstants.AnalyzeType.FULL
                || (type == StatsConstants.AnalyzeType.SAMPLE && allPartitionSize > 0 && requestedPartitionCount == 0
                && (remainingPartitionCount == null || remainingPartitionCount == 0)
                && (sampledPartitionsHashValue == null || sampledPartitionsHashValue.isEmpty()));
    }

    public String simpleString(boolean isExternalTable) {
        if (isExternalTable && type == StatsConstants.AnalyzeType.SAMPLE && remainingPartitionCount != null) {
            return String.format("(%s,%s,sampled_partition_size=%d,all_partition_size=%d,remaining_partition_size=%d)",
                    columnName, type, allPartitionSize - remainingPartitionCount, allPartitionSize,
                    remainingPartitionCount);
        } else if (isExternalTable && type == StatsConstants.AnalyzeType.SAMPLE && sampledPartitionsHashValue != null) {
            // The requested count is only worth showing when it says the collection fell short of it -
            // that is the one case an operator has to act on, or at least understand.
            String incomplete = isCoverageIncomplete()
                    ? String.format(",incomplete_of=%d", requestedPartitionCount) : "";
            return String.format("(%s,%s,sampled_partition_size=%d,all_partition_size=%d%s)", columnName, type,
                    sampledPartitionsHashValue.size(), allPartitionSize, incomplete);
        } else if (isExternalTable && sampleRowCountEstimate > 0) {
            return String.format(Locale.ROOT, "(%s,%s,sample_rows_estimate=%.0f,sample_ndv_estimate=%.0f)", columnName,
                    type, sampleRowCountEstimate, sampleNdvEstimate);
        } else if (isExternalTable && sampleNdvEstimate > 0) {
            return String.format(Locale.ROOT, "(%s,%s,sample_ndv_estimate=%.0f)", columnName, type, sampleNdvEstimate);
        } else {
            return String.format("(%s,%s)", columnName, type.toString());
        }
    }

    @Override
    public String toString() {
        final StringBuffer sb = new StringBuffer("ColumnStatsMeta{");
        sb.append("columnName='").append(columnName).append('\'');
        sb.append(", type=").append(type);
        sb.append('}');
        return sb.toString();
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        ColumnStatsMeta that = (ColumnStatsMeta) o;
        return Objects.equals(columnName, that.columnName) && type == that.type;
    }

    @Override
    public int hashCode() {
        return Objects.hash(columnName, type);
    }

    public ColumnStatsMetaPB toProto() {
        ColumnStatsMetaPB.Builder builder = ColumnStatsMetaPB.newBuilder();
        if (columnName != null) {
            builder.setColumnName(columnName);
        }
        if (type != null) {
            builder.setType(ProtoEnums.toProto(type, AnalyzeTypePB.class, "ANALYZE_"));
        }
        if (updateTime != null) {
            builder.setUpdateTime(ProtoDateTimes.toEpochSecond(updateTime));
        }
        if (sampledPartitionsHashValue != null) {
            builder.setSampledPartitionsHashValue(ProtoLists.int64List(sampledPartitionsHashValue));
        }
        builder.setAllPartitionSize(allPartitionSize);
        builder.setRequestedPartitionCount(requestedPartitionCount);
        builder.setSampleNdvEstimate(sampleNdvEstimate);
        builder.setSampleRowCountEstimate(sampleRowCountEstimate);
        builder.setSampleNullCountEstimate(sampleNullCountEstimate);
        if (remainingPartitionCount != null) {
            builder.setRemainingPartitionCount(remainingPartitionCount);
        }
        return builder.build();
    }

    // A protobuf constructor leaves the existing GSON construction path unchanged.
    private ColumnStatsMeta(ColumnStatsMetaPB pb) {
        if (pb.hasRequestedPartitionCount()) {
            requestedPartitionCount = pb.getRequestedPartitionCount();
        }
        if (pb.hasSampleNdvEstimate()) {
            sampleNdvEstimate = pb.getSampleNdvEstimate();
        }
        if (pb.hasSampleRowCountEstimate()) {
            sampleRowCountEstimate = pb.getSampleRowCountEstimate();
        }
        if (pb.hasSampleNullCountEstimate()) {
            sampleNullCountEstimate = pb.getSampleNullCountEstimate();
        }
        if (pb.hasRemainingPartitionCount()) {
            remainingPartitionCount = pb.getRemainingPartitionCount();
        }
        if (pb.hasColumnName()) {
            columnName = pb.getColumnName();
        }
        if (pb.hasType()) {
            type = ProtoEnums.fromProto(pb.getType(), pb.getTypeValue(),
                    StatsConstants.AnalyzeType.class, "ANALYZE_", type);
        }
        if (pb.hasUpdateTime()) {
            updateTime = ProtoDateTimes.fromEpochSecond(pb.getUpdateTime());
        }
        if (pb.hasSampledPartitionsHashValue()) {
            sampledPartitionsHashValue = new HashSet<>(ProtoLists.toLongs(pb.getSampledPartitionsHashValue()));
        }
        if (pb.hasAllPartitionSize()) {
            allPartitionSize = pb.getAllPartitionSize();
        }
    }

    static Map<String, ColumnStatsMeta> fromMapProto(ColumnStatsMetaMapPB pb) {
        Map<String, ColumnStatsMeta> columns = new ConcurrentHashMap<>();
        pb.getValuesMap().forEach((name, value) -> {
            Preconditions.checkArgument(value.hasType(), "missing statistics type for column %s", name);
            ColumnStatsMeta column = fromProto(value);
            if (column.type != null) {
                columns.put(name, column);
            }
        });
        return columns;
    }

    public static ColumnStatsMeta fromProto(ColumnStatsMetaPB pb) {
        return new ColumnStatsMeta(pb);
    }
}
