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

package com.starrocks.connector.fluss;

import com.google.common.collect.Lists;
import com.starrocks.catalog.FlussTable;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.initializer.BucketOffsetsRetrieverImpl;
import org.apache.fluss.client.initializer.LatestOffsetsInitializer;
import org.apache.fluss.client.initializer.OffsetsInitializer;
import org.apache.fluss.config.TableConfig;
import org.apache.fluss.exception.LakeTableSnapshotNotExistException;
import org.apache.fluss.flink.lake.LakeSplitGenerator;
import org.apache.fluss.flink.source.split.KvBatchSplit;
import org.apache.fluss.flink.source.split.LogSplit;
import org.apache.fluss.flink.source.split.SourceSplitBase;
import org.apache.fluss.lake.source.LakeSource;
import org.apache.fluss.lake.source.LakeSplit;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.predicate.Predicate;
import org.apache.fluss.utils.ExceptionUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkState;
import static org.apache.fluss.flink.utils.LakeSourceUtils.createLakeSource;

/**
 * Plans the splits of one scan of a Fluss table, as Fluss's Flink batch source does:
 * <ul>
 *   <li>{@code $rt}: the Fluss log after the lake snapshot, or all of it when there is none.</li>
 *   <li>{@code $lake}: the lake snapshot only.</li>
 *   <li>the table itself: the lake snapshot plus the Fluss log after it, when the table has a Paimon
 *   lake with a snapshot. Otherwise Fluss alone: a scan of the live KV state of each bucket for a
 *   primary-key table, the retained log for a log table. A log table on another lake is read from Fluss
 *   alone only until that lake gets a snapshot, then rejected.</li>
 * </ul>
 */
final class FlussSplitGenerator {
    private static final Logger LOG = LogManager.getLogger(FlussSplitGenerator.class);

    private final Admin admin;
    private final FlussTable flussTable;
    private final TableInfo tableInfo;
    private final TablePath tablePath;
    // The selected partitions; ignored for an unpartitioned table.
    private final Collection<PartitionInfo> partitions;
    // Real earliest offsets: a split that starts before an expired log never ends.
    private final OffsetsInitializer.BucketOffsetsRetriever bucketOffsetsRetriever;

    FlussSplitGenerator(Admin admin, FlussTable flussTable, Collection<PartitionInfo> partitions) {
        this.admin = admin;
        this.flussTable = flussTable;
        this.tableInfo = flussTable.getTableInfo();
        this.tablePath = tableInfo.getTablePath();
        this.partitions = partitions;
        this.bucketOffsetsRetriever = new BucketOffsetsRetrieverImpl(admin, tablePath, true);
    }

    FlussSplitsInfo generate(ScalarOperator predicate) throws Exception {
        String suffix = flussTable.getTableNameSuffix();
        if (suffix.equals(FlussMetadata.RT_TABLE_SUFFIX)) {
            return new FlussSplitsInfo(List.of(), planLogSplits(readableLakeSnapshotOffsets()));
        }
        TableConfig tableConfig = tableInfo.getTableConfig();
        boolean paimonLake = tableConfig.isDataLakeEnabled()
                && tableConfig.getDataLakeFormat().orElse(null) == DataLakeFormat.PAIMON;
        if (tableConfig.isDataLakeEnabled() && !paimonLake && !tableInfo.hasPrimaryKey()
                && !readableLakeSnapshotOffsets().isEmpty()) {
            // Without Paimon there is no union read, and a Fluss-only read would miss what the lake holds.
            throw new StarRocksConnectorException("A plain or $lake read of log table %s.%s.%s is not supported " +
                    "because its lake storage is not Paimon and already holds a snapshot. " +
                    "Query %s$rt to read the Fluss log.",
                    flussTable.getCatalogName(), flussTable.getCatalogDBName(), flussTable.getCatalogTableName(),
                    flussTable.getCatalogTableName());
        }
        if (suffix.equals(FlussMetadata.LAKE_TABLE_SUFFIX)) {
            Optional<FlussSplitsInfo> lakeRead = paimonLake ? planLakeRead(predicate, true) : Optional.empty();
            return lakeRead.orElseThrow(() -> new StarRocksConnectorException(
                    "No readable Fluss lake snapshot exists for table %s.%s.%s. " +
                            "Query %s$rt to read the Fluss log.", flussTable.getCatalogName(),
                    flussTable.getCatalogDBName(), flussTable.getCatalogTableName(),
                    flussTable.getCatalogTableName()));
        }
        Optional<FlussSplitsInfo> lakeRead = paimonLake ? planLakeRead(predicate, false) : Optional.empty();
        if (lakeRead.isPresent()) {
            return lakeRead.get();
        }
        // StarRocks has no lake snapshot to union-read, so read Fluss alone, as FlinkSourceEnumerator does
        // (for a primary-key table, with its server-scan batch strategy).
        return new FlussSplitsInfo(List.of(), tableInfo.hasPrimaryKey()
                ? planKvBatchSplits() : planLogSplits(Map.of()));
    }

    /** The lake snapshot plus the Fluss log after it, or the lake snapshot only; empty without a snapshot. */
    private Optional<FlussSplitsInfo> planLakeRead(ScalarOperator predicate, boolean lakeOnly) throws Exception {
        LakeSource<LakeSplit> lakeSource = createLakeSource(tablePath, flussTable.buildRuntimeConf().toMap());
        List<Predicate> lakePredicates;
        try {
            lakePredicates = convertLakePredicates(predicate);
            if (!lakePredicates.isEmpty()) {
                lakeSource.withFilters(lakePredicates);
            }
        } catch (Exception e) {
            LOG.warn("Failed to push down predicates to lake source for table {}, " +
                    "falling back to scan without filter pushdown", tablePath, e);
            lakePredicates = Lists.newArrayList();
        }
        Set<PartitionInfo> selectedPartitions = flussTable.isUnPartitioned()
                ? Set.of() : new LinkedHashSet<>(partitions);
        List<SourceSplitBase> splits = new LakeSplitGenerator(tableInfo, admin, lakeSource,
                bucketOffsetsRetriever, new LatestOffsetsInitializer(),
                tableInfo.getNumBuckets(), () -> selectedPartitions).generateHybridLakeFlussSplits();
        if (splits == null) {
            // Fluss returns null when no readable lake snapshot exists.
            return Optional.empty();
        }
        if (lakeOnly) {
            splits = splits.stream().filter(SourceSplitBase::isLakeSplit).collect(Collectors.toList());
        }
        return Optional.of(new FlussSplitsInfo(lakePredicates, splits));
    }

    private List<Predicate> convertLakePredicates(ScalarOperator predicate) {
        List<Predicate> lakePredicates = new ArrayList<>();
        FlussPredicateConverter converter = new FlussPredicateConverter(tableInfo.getRowType(),
                ZoneId.of(TimeUtils.getSessionTimeZone()));
        for (ScalarOperator operator : Utils.extractConjuncts(predicate)) {
            Predicate lakePredicate = converter.convert(operator);
            if (lakePredicate != null) {
                lakePredicates.add(lakePredicate);
            }
        }
        return lakePredicates;
    }

    /**
     * One split per bucket of a primary-key table, which the BE reads by scanning the live KV state on the tablet
     * server (Fluss's {@code server-scan} batch strategy). Reading a KV snapshot instead would load RocksDB in the BE
     * process, which clashes with the RocksDB linked into the BE.
     */
    private List<SourceSplitBase> planKvBatchSplits() {
        List<SourceSplitBase> splits = new ArrayList<>();
        if (flussTable.isUnPartitioned()) {
            addKvBatchSplits(splits, null, null, tableInfo.getNumBuckets());
        } else {
            for (PartitionInfo partition : partitions) {
                addKvBatchSplits(splits, partition.getPartitionId(), partition.getPartitionName(),
                        partition.getBucketCount());
            }
        }
        return splits;
    }

    private void addKvBatchSplits(List<SourceSplitBase> splits, Long partitionId, String partitionName,
                                  int numBuckets) {
        for (int bucket = 0; bucket < numBuckets; bucket++) {
            splits.add(new KvBatchSplit(new TableBucket(tableInfo.getTableId(), partitionId, bucket), partitionName));
        }
    }

    private Map<TableBucket, Long> readableLakeSnapshotOffsets() throws Exception {
        try {
            return admin.getReadableLakeSnapshot(tablePath).get().getTableBucketsOffset();
        } catch (Exception e) {
            if (ExceptionUtils.stripExecutionException(e) instanceof LakeTableSnapshotNotExistException) {
                return Collections.emptyMap();
            }
            throw e;
        }
    }

    /** Bounded log splits, each starting at its bucket's lake snapshot offset, else at the earliest retained offset. */
    private List<SourceSplitBase> planLogSplits(Map<TableBucket, Long> lakeSnapshotOffsets) {
        List<SourceSplitBase> splits = new ArrayList<>();
        if (flussTable.isUnPartitioned()) {
            addLogSplits(splits, null, null, tableInfo.getNumBuckets(), lakeSnapshotOffsets);
        } else {
            for (PartitionInfo partition : partitions) {
                addLogSplits(splits, partition.getPartitionId(), partition.getPartitionName(),
                        partition.getBucketCount(), lakeSnapshotOffsets);
            }
        }
        return splits;
    }

    private void addLogSplits(List<SourceSplitBase> splits, Long partitionId, String partitionName, int numBuckets,
                              Map<TableBucket, Long> lakeSnapshotOffsets) {
        List<Integer> buckets = IntStream.range(0, numBuckets).boxed().collect(Collectors.toList());
        Map<Integer, Long> earliestOffsets = bucketOffsetsRetriever.earliestOffsets(partitionName, buckets);
        Map<Integer, Long> stoppingOffsets = bucketOffsetsRetriever.latestOffsets(partitionName, buckets);
        for (int bucket : buckets) {
            TableBucket tableBucket = new TableBucket(tableInfo.getTableId(), partitionId, bucket);
            long earliestOffset = offset(earliestOffsets, tableBucket, "earliest");
            Long lakeOffset = lakeSnapshotOffsets.get(tableBucket);
            if (lakeOffset != null && lakeOffset < earliestOffset) {
                // The log between the lake snapshot and the earliest retained offset has expired; fail fast instead
                // of clamping.
                throw new StarRocksConnectorException("Cannot read the Fluss log of %s.%s.%s for bucket %s from the " +
                        "lake snapshot offset %s, because Fluss no longer retains the log before offset %s.",
                        flussTable.getCatalogName(), flussTable.getCatalogDBName(), flussTable.getCatalogTableName(),
                        tableBucket, lakeOffset, earliestOffset);
            }
            long startingOffset = lakeOffset != null ? lakeOffset : earliestOffset;
            long stoppingOffset = offset(stoppingOffsets, tableBucket, "latest");
            // Skip buckets with nothing to read, as LakeSplitGenerator does for the log part of a union read.
            if (startingOffset < stoppingOffset) {
                splits.add(new LogSplit(tableBucket, partitionName, startingOffset, stoppingOffset));
            }
        }
    }

    private static long offset(Map<Integer, Long> offsets, TableBucket tableBucket, String kind) {
        Long offset = offsets.get(tableBucket.getBucket());
        checkState(offset != null, "Fluss returned no %s offset for %s", kind, tableBucket);
        return offset;
    }
}
