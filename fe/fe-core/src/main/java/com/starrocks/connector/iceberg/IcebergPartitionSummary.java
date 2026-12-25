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

package com.starrocks.connector.iceberg;

import com.google.common.collect.ImmutableList;
import com.starrocks.common.Config;
import com.starrocks.connector.statistics.ConnectorMetadataSummary;
import com.starrocks.connector.statistics.ConnectorMetadataSummaryStore;
import com.starrocks.memory.estimate.Estimator;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.types.Comparators;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.util.ContentFileUtil;
import org.apache.iceberg.util.StructLikeMap;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

/**
 * The partitions of one Iceberg snapshot, one row per partition with its live record count, its file count, the rows
 * its deletion vectors delete, and the value range of each source column a spec partitions by a non-identity
 * transform. It is built in the background from the snapshot's manifests ({@link ConnectorMetadataSummaryStore}) and
 * read by the planner to count the rows a partition predicate keeps ({@link IcebergMetadataCount}) without reading
 * any manifest entry.
 * <p>
 * Deletes: a deletion vector of a data file live in the snapshot is subtracted from that file, at most its rows. A
 * position delete (it may repeat a position or outlive its data file) and an equality delete (its overlap with the
 * data is unknown) are not subtracted: the count is an upper bound by their rows, as the file-level count is.
 */
final class IcebergPartitionSummary implements ConnectorMetadataSummary {
    // with the bounds of the columns a spec partitions by a non-identity transform, for interpolating a partition the
    // predicate keeps only in part
    private static final long MIN_COUNT_BYTES = 64L << 10;
    // the estimated heap of an entry of the deletion vector index, apart from the path
    private static final long DV_ENTRY_BYTES = 96;
    // the estimated heap of the two bounds of a range source, and of a partition's map entry, key object and
    // live array slots
    private static final long BOUND_BYTES = 64;
    private static final long PARTITION_ENTRY_BYTES = 112;
    // the headers of a string, a buffer or an array around the bytes of a variable-length value
    private static final long VARIABLE_VALUE_BYTES = 56;
    private static final long MAX_COUNT_BYTES = 4L << 20;
    private static final List<String> DATA_PROJECTION = ImmutableList.of("file_path", "partition", "record_count");
    private static final List<String> DATA_PROJECTION_WITH_BOUNDS = ImmutableList.of("file_path", "partition",
            "record_count", "lower_bounds", "upper_bounds", "null_value_counts");

    /** One partition: its rows, files and deleted rows, and the value range of each range-partitioned source column. */
    static final class Counts {
        long rows;
        long files;
        // the rows its live data files' deletion vectors delete, at most each file's rows
        long deletedRows;
        // by position in rangeSources(spec); a null bound: not known for some file
        final Object[] lo;
        final Object[] hi;
        final long[] nulls;
        boolean boundsMissing;

        Counts(int sources) {
            lo = new Object[sources];
            hi = new Object[sources];
            nulls = new long[sources];
        }

        Counts copy() {
            Counts copy = new Counts(lo.length);
            copy.rows = rows;
            copy.files = files;
            copy.deletedRows = deletedRows;
            System.arraycopy(lo, 0, copy.lo, 0, lo.length);
            System.arraycopy(hi, 0, copy.hi, 0, hi.length);
            System.arraycopy(nulls, 0, copy.nulls, 0, nulls.length);
            copy.boundsMissing = boundsMissing;
            return copy;
        }

        /** The live rows: the records less what the deletion vectors delete. */
        long liveRows() {
            return Math.max(rows - deletedRows, 0);
        }
    }

    final long snapshotId;
    // the data manifests the summary was built from, for an incremental build of a later append
    final Set<String> dataManifests;
    final boolean hasDeleteManifests;
    // position or equality deletes that were not subtracted: the count is an upper bound
    final long unsubtractedDeleteFiles;
    // by spec id
    final Map<Integer, StructLikeMap<Counts>> partitions;
    final long partitionCount;
    // the partitions with live rows, flattened once when built: the planner walks these arrays, not the maps
    final int[] liveSpecIds;
    final StructLike[] liveKeys;
    final Counts[] liveCounts;
    // the table metadata's last sequence number when built: a later build from a stale view of the table is dropped
    final long lastSequenceNumber;
    // the estimated heap size when built
    final long estimatedBytes;
    // the counts of the partition predicates asked so far, by IcebergMetadataCount#key, and their estimated heap size;
    // kept within maxCountBytes, which estimatedBytes includes up front, so the store needs no eviction as they grow
    final Map<String, IcebergMetadataCount.Count> counts = new ConcurrentHashMap<>();
    final AtomicLong countBytes = new AtomicLong();
    final long maxCountBytes;

    private IcebergPartitionSummary(long snapshotId, Set<String> dataManifests, boolean hasDeleteManifests,
                                    long unsubtractedDeleteFiles, Map<Integer, StructLikeMap<Counts>> partitions,
                                    long lastSequenceNumber) {
        this.snapshotId = snapshotId;
        this.dataManifests = dataManifests;
        this.hasDeleteManifests = hasDeleteManifests;
        this.unsubtractedDeleteFiles = unsubtractedDeleteFiles;
        this.partitions = partitions;
        this.partitionCount = partitions.values().stream().mapToLong(Map::size).sum();
        this.lastSequenceNumber = lastSequenceNumber;
        List<Integer> specIds = new ArrayList<>();
        List<StructLike> keys = new ArrayList<>();
        List<Counts> counts = new ArrayList<>();
        partitions.forEach((specId, map) -> map.forEach((key, value) -> {
            if (value.liveRows() > 0) {
                specIds.add(specId);
                keys.add(key);
                counts.add(value);
            }
        }));
        this.liveSpecIds = specIds.stream().mapToInt(Integer::intValue).toArray();
        this.liveKeys = keys.toArray(new StructLike[0]);
        this.liveCounts = counts.toArray(new Counts[0]);
        // keys and counts the live arrays share with the maps are counted once
        this.estimatedBytes = Estimator.estimateAll(Set.of(), this.partitions, this.dataManifests, this.liveSpecIds,
                this.liveKeys, this.liveCounts);
        this.maxCountBytes = maxCountBytes(this.estimatedBytes);
    }

    // The heap the counts of one summary may take: a quarter of the summary, within [64 KB, 4 MB].
    static long maxCountBytes(long summaryBytes) {
        return Math.max(MIN_COUNT_BYTES, Math.min(MAX_COUNT_BYTES, summaryBytes / 4));
    }

    // The last sequence number of the table metadata the view was loaded from; 0 when not known.
    private static long lastSequenceNumber(org.apache.iceberg.Table table) {
        if (table instanceof org.apache.iceberg.HasTableOperations hasOps && hasOps.operations() != null
                && hasOps.operations().current() != null) {
            return hasOps.operations().current().lastSequenceNumber();
        }
        return 0;
    }

    @Override
    public long version() {
        return snapshotId;
    }

    @Override
    public long partitionCount() {
        return partitionCount;
    }

    @Override
    public long estimatedBytes() {
        return estimatedBytes + maxCountBytes;
    }

    /** The key of the table in the {@link ConnectorMetadataSummaryStore}. */
    static String tableKey(String tableUuid) {
        return "iceberg:" + tableUuid;
    }

    /**
     * The build of the summary of {@code snapshot} for the store: nothing from a view of the table older than the one
     * the published summary was built from (a rollback to an earlier snapshot is newer metadata, and is built),
     * extended from the published one when the snapshot only appended data manifests to it.
     */
    static ConnectorMetadataSummaryStore.Builder builder(org.apache.iceberg.Table table, Snapshot snapshot) {
        return published -> {
            IcebergPartitionSummary previous = published instanceof IcebergPartitionSummary summary ? summary : null;
            if (previous != null && previous.snapshotId != snapshot.snapshotId()
                    && lastSequenceNumber(table) < previous.lastSequenceNumber) {
                return null;
            }
            return build(table, snapshot, previous, true, Config.connector_metadata_summary_max_partitions_per_table,
                    maxBuildBytes(), () -> false);
        };
    }

    // The heap one build may take: the share of one build thread in the store's budget, so the builds running at once
    // stay within it.
    static long maxBuildBytes() {
        long budget = Math.round(Runtime.getRuntime().maxMemory() * Config.connector_metadata_summary_memory_ratio);
        return Math.max(1, budget / Math.max(1, Config.connector_metadata_summary_build_threads));
    }

    // The distinct source columns a spec partitions by a non-identity transform, in field order.
    static List<Integer> rangeSources(PartitionSpec spec) {
        List<Integer> sources = new ArrayList<>();
        for (PartitionField field : spec.fields()) {
            if (!field.transform().isIdentity() && !field.transform().isVoid()
                    && !sources.contains(field.sourceId())) {
                sources.add(field.sourceId());
            }
        }
        return sources;
    }

    /**
     * Builds the summary of {@code snapshot}. With {@code previous} of a snapshot whose data manifests the new one
     * keeps all (an append), and no delete manifest in either, only the added manifests are read.
     *
     * @param maxPartitions the most partitions the summary may hold; past it the build stops with
     *                      {@link ConnectorMetadataSummary.TooLargeException}
     * @param maxBytes      the most heap the build may hold, estimated as it goes (partitions and the index of deletion
     *                      vectors); past it the build stops the same way
     * @param cancelled     checked between manifests: the build stops with null when true
     */
    static IcebergPartitionSummary build(org.apache.iceberg.Table table, Snapshot snapshot,
                                         IcebergPartitionSummary previous, boolean incremental, long maxPartitions,
                                         long maxBytes, BooleanSupplier cancelled) {
        // the estimated heap held so far
        long[] bytes = new long[1];
        List<ManifestFile> dataManifests = snapshot.dataManifests(table.io());
        List<ManifestFile> deleteManifests = snapshot.deleteManifests(table.io());
        Set<String> paths = new HashSet<>();
        for (ManifestFile manifest : dataManifests) {
            paths.add(manifest.path());
        }
        boolean extend = incremental && previous != null && deleteManifests.isEmpty() && !previous.hasDeleteManifests
                && paths.containsAll(previous.dataManifests);
        // the file entries to read, from the manifest list: a build over millions of files is not started. A manifest
        // list without the counts (v1) is bounded as the entries are read (filesRead).
        long[] filesRead = new long[1];
        long files = 0;
        for (ManifestFile manifest : deleteManifests) {
            files += fileEntries(manifest);
        }
        for (ManifestFile manifest : dataManifests) {
            if (!(extend && previous.dataManifests.contains(manifest.path()))) {
                files += fileEntries(manifest);
            }
        }
        ConnectorMetadataSummaryStore.checkFilesToRead(files);

        // deletion vectors first, by the data file they delete from
        Map<String, Long> deletionVectors = new HashMap<>();
        long unsubtracted = 0;
        for (ManifestFile manifest : deleteManifests) {
            if (cancelled.getAsBoolean()) {
                return null;
            }
            try (ManifestReader<DeleteFile> reader = ManifestFiles.readDeleteManifest(manifest, table.io(),
                    table.specs())) {
                for (DeleteFile deleteFile : reader) {
                    countRead(filesRead);
                    if (ContentFileUtil.isDV(deleteFile) && deleteFile.referencedDataFile() != null) {
                        if (deletionVectors.merge(deleteFile.referencedDataFile(), deleteFile.recordCount(),
                                Long::sum) == deleteFile.recordCount()) {
                            charge(bytes, DV_ENTRY_BYTES + deleteFile.referencedDataFile().length(), maxBytes);
                        }
                        // the index of the deleted files is held for the whole build: bounded like the partitions
                        if (deletionVectors.size() > maxPartitions) {
                            throw new ConnectorMetadataSummary.TooLargeException(
                                    "more than " + maxPartitions + " data files with deletion vectors");
                        }
                    } else {
                        unsubtracted++;
                    }
                }
            } catch (IOException e) {
                throw new UncheckedIOException("failed to read delete manifest " + manifest.path(), e);
            }
        }

        Map<Integer, StructLikeMap<Counts>> partitions = new HashMap<>();
        long[] partitionCount = new long[1];
        if (extend) {
            if (previous.partitionCount > maxPartitions) {
                throw new ConnectorMetadataSummary.TooLargeException("more than " + maxPartitions + " partitions");
            }
            // the previous summary's estimate covers the partitions copied from it
            charge(bytes, previous.estimatedBytes, maxBytes);
            previous.partitions.forEach((specId, map) -> {
                StructLikeMap<Counts> copy = StructLikeMap.create(table.specs().get(specId).partitionType());
                map.forEach((key, value) -> copy.put(key, value.copy()));
                partitions.put(specId, copy);
                partitionCount[0] += copy.size();
            });
        }
        for (ManifestFile manifest : dataManifests) {
            if (extend && previous.dataManifests.contains(manifest.path())) {
                continue;
            }
            if (cancelled.getAsBoolean()) {
                return null;
            }
            add(table, manifest, partitions, deletionVectors, partitionCount, maxPartitions, bytes, maxBytes,
                    filesRead);
        }
        return new IcebergPartitionSummary(snapshot.snapshotId(), paths, !deleteManifests.isEmpty(), unsubtracted,
                partitions, lastSequenceNumber(table));
    }

    private static void countRead(long[] filesRead) {
        long max = ConnectorMetadataSummaryStore.maxFilesToRead();
        if (++filesRead[0] > max) {
            throw new ConnectorMetadataSummary.TooLargeException("more than " + max + " files read", max);
        }
    }

    // The file entries a manifest lists, as the manifest list counts them; 0 for a count it does not carry (v1).
    private static long fileEntries(ManifestFile manifest) {
        return count(manifest.addedFilesCount()) + count(manifest.existingFilesCount())
                + count(manifest.deletedFilesCount());
    }

    private static long count(Integer count) {
        return count == null ? 0 : count;
    }

    private static void add(org.apache.iceberg.Table table, ManifestFile manifest,
                            Map<Integer, StructLikeMap<Counts>> partitions, Map<String, Long> deletionVectors,
                            long[] partitionCount, long maxPartitions, long[] bytes, long maxBytes,
                            long[] filesRead) {
        int specId = manifest.partitionSpecId();
        PartitionSpec spec = table.specs().get(specId);
        StructLikeMap<Counts> map = partitions.computeIfAbsent(specId,
                id -> StructLikeMap.create(spec.partitionType()));
        List<Integer> sources = rangeSources(spec);
        List<Type.PrimitiveType> types = new ArrayList<>();
        List<Comparator<Object>> comparators = new ArrayList<>();
        for (int source : sources) {
            Type.PrimitiveType type = spec.schema().findType(source).asPrimitiveType();
            types.add(type);
            comparators.add(Comparators.forType(type));
        }
        // the estimated heap of a new partition, past the values of its key: sampled from the first new one of the
        // manifest. The values are charged per partition, as variable-length ones differ from key to key.
        long partitionBytes = -1;
        long[] fixedValueBytes = null;
        try (ManifestReader<DataFile> reader = ManifestFiles.read(manifest, table.io(), table.specs())
                .select(sources.isEmpty() ? DATA_PROJECTION : DATA_PROJECTION_WITH_BOUNDS)) {
            for (DataFile file : reader) {
                countRead(filesRead);
                Counts counts = map.get(file.partition());
                if (counts == null) {
                    if (++partitionCount[0] > maxPartitions) {
                        throw new ConnectorMetadataSummary.TooLargeException(
                                "more than " + maxPartitions + " partitions");
                    }
                    // the reader may reuse the entry: keep a copy of the partition as the key
                    StructLike key = file.copyWithoutStats().partition();
                    counts = new Counts(sources.size());
                    if (partitionBytes < 0) {
                        // the array of the key's values and its counts, the bounds of each range source, the map
                        // entry and live arrays: its partition type is shared by every partition
                        partitionBytes = Estimator.estimate(new Object[key.size()]) + Estimator.estimate(counts)
                                + sources.size() * BOUND_BYTES + PARTITION_ENTRY_BYTES;
                        fixedValueBytes = new long[key.size()];
                        Arrays.fill(fixedValueBytes, -1);
                    }
                    charge(bytes, partitionBytes + valueBytes(key, fixedValueBytes), maxBytes);
                    map.put(key, counts);
                }
                counts.rows += file.recordCount();
                counts.files++;
                Long deleted = deletionVectors.get(file.location());
                long fileDeleted = deleted == null ? 0 : Math.min(deleted, file.recordCount());
                counts.deletedRows += fileDeleted;
                // a file its deletion vector deletes whole holds no row: its range is no range of the partition
                if (sources.isEmpty() || counts.boundsMissing || fileDeleted >= file.recordCount()) {
                    continue;
                }
                addBounds(file, counts, sources, types, comparators, bytes, maxBytes);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("failed to read manifest " + manifest.path(), e);
        }
    }

    // The heap of the values of a partition key: a string or binary value by its length, any other by a sample of its
    // field taken once
    static long valueBytes(StructLike key, long[] fixedValueBytes) {
        long total = 0;
        for (int i = 0; i < key.size(); i++) {
            Object value = key.get(i, Object.class);
            if (value == null) {
                continue;
            }
            long variable = variableBytes(value);
            if (variable > 0) {
                total += variable;
            } else if (value instanceof Number || value instanceof Character || value instanceof Boolean) {
                // boxed values: a cached box is a shared singleton with no heap of its own, an allocated one holds a
                // shell; the first key's value cannot stand for the others
                total += Estimator.estimate(value);
            } else {
                if (fixedValueBytes[i] < 0) {
                    fixedValueBytes[i] = Estimator.estimate(value);
                }
                total += fixedValueBytes[i];
            }
        }
        return total;
    }

    // The heap of a variable-length partition value or range bound: the object around its bytes and the bytes; 0
    // for a fixed-size value.
    private static long variableBytes(Object value) {
        if (value instanceof CharSequence chars) {
            return VARIABLE_VALUE_BYTES + 2L * chars.length();
        }
        if (value instanceof ByteBuffer buffer) {
            return VARIABLE_VALUE_BYTES + buffer.remaining();
        }
        if (value instanceof byte[] array) {
            return VARIABLE_VALUE_BYTES + array.length;
        }
        return 0;
    }

    private static void charge(long[] bytes, long more, long maxBytes) {
        bytes[0] += more;
        if (bytes[0] > maxBytes) {
            throw new ConnectorMetadataSummary.TooLargeException("more than " + maxBytes + " estimated bytes");
        }
    }

    private static void addBounds(DataFile file, Counts counts, List<Integer> sources, List<Type.PrimitiveType> types,
                                  List<Comparator<Object>> comparators, long[] bytes, long maxBytes) {
        Map<Integer, ByteBuffer> lower = file.lowerBounds();
        Map<Integer, ByteBuffer> upper = file.upperBounds();
        Map<Integer, Long> nulls = file.nullValueCounts();
        for (int i = 0; i < sources.size(); i++) {
            int source = sources.get(i);
            ByteBuffer lo = lower == null ? null : lower.get(source);
            ByteBuffer hi = upper == null ? null : upper.get(source);
            Long fileNulls = nulls == null ? null : nulls.get(source);
            if (fileNulls != null) {
                counts.nulls[i] += fileNulls;
            }
            if (lo == null || hi == null) {
                // a file of only NULLs has no bounds and adds no range; any other leaves the range unknown
                if (fileNulls == null || fileNulls < file.recordCount()) {
                    counts.boundsMissing = true;
                    return;
                }
                continue;
            }
            Object loValue = Conversions.fromByteBuffer(types.get(i), lo);
            Object hiValue = Conversions.fromByteBuffer(types.get(i), hi);
            if (counts.lo[i] == null || comparators.get(i).compare(loValue, counts.lo[i]) < 0) {
                charge(bytes, variableBytes(loValue) - variableBytes(counts.lo[i]), maxBytes);
                counts.lo[i] = loValue;
            }
            if (counts.hi[i] == null || comparators.get(i).compare(hiValue, counts.hi[i]) > 0) {
                charge(bytes, variableBytes(hiValue) - variableBytes(counts.hi[i]), maxBytes);
                counts.hi[i] = hiValue;
            }
        }
    }
}
