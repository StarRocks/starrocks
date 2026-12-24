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
package com.starrocks.connector.paimon;

import com.starrocks.catalog.PaimonTable;
import com.starrocks.connector.statistics.ConnectorMetadataSummaryStore;
import com.starrocks.connector.statistics.IdentityPartitionSummary;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.manifest.PartitionEntry;
import org.apache.paimon.operation.FileStoreScan;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.ScanMode;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.RowType;

import java.util.List;
import java.util.Map;

/**
 * The {@link IdentityPartitionSummary} of a Paimon snapshot, from the partition entries the SDK merges out of the
 * snapshot's manifests ({@code listPartitionEntries}): each partition's record count and file count. The counts are
 * before a primary-key merge, so {@code PaimonMetadata.metadataCount} leaves primary-key tables to their native
 * statistics, which report the merged row count.
 */
final class PaimonPartitionSummaries {
    private PaimonPartitionSummaries() {
    }

    /** The key of a table's summary in the store: the table's identity and the branch read. */
    static String tableKey(PaimonTable table, String branch) {
        return "paimon:" + table.getUUID() + "|" + branch;
    }

    /** Builds the summary of {@code snapshotId} from {@code pinned}, the table with that snapshot pinned. */
    static ConnectorMetadataSummaryStore.Builder builder(FileStoreTable pinned, long snapshotId) {
        return previous -> previous != null && previous.version() > snapshotId
                && !rolledBackBefore(pinned, previous.version()) ? null : build(pinned, snapshotId);
    }

    // A summary of a later snapshot, built meanwhile, is kept, unless the table was rolled back to before it: that
    // snapshot is gone, and its id is given again to another one.
    private static boolean rolledBackBefore(FileStoreTable pinned, long snapshotId) {
        Long latest = pinned.snapshotManager().latestSnapshotId();
        return latest != null && latest < snapshotId;
    }

    static IdentityPartitionSummary build(FileStoreTable pinned, long snapshotId) {
        List<String> partitionKeys = pinned.partitionKeys();
        RowType partitionType = pinned.rowType().project(partitionKeys);
        InternalRow.FieldGetter[] getters = new InternalRow.FieldGetter[partitionKeys.size()];
        for (int i = 0; i < getters.length; i++) {
            getters[i] = InternalRow.createFieldGetter(partitionType.getTypeAt(i), i);
        }
        IdentityPartitionSummary.Builder builder =
                new IdentityPartitionSummary.Builder(snapshotId, partitionKeys, () -> Thread.interrupted());
        ConnectorMetadataSummaryStore.checkFilesToRead(fileEntries(pinned, snapshotId));
        // read the manifests one at a time: the SDK reads them on a thread pool the scans of queries share
        Table reader = pinned.copy(Map.of(CoreOptions.SCAN_MANIFEST_PARALLELISM.key(), "1"));
        for (PartitionEntry entry : reader.newReadBuilder().newScan().listPartitionEntries()) {
            BinaryRow partition = entry.partition();
            ConstantOperator[] values = new ConstantOperator[getters.length];
            for (int i = 0; i < getters.length; i++) {
                if (partition.isNullAt(i)) {
                    continue;
                }
                DataType type = partitionType.getTypeAt(i);
                ConstantOperator value = PaimonPartitionPredicates.toConstant(type, getters[i].getFieldOrNull(partition));
                values[i] = value == null ? IdentityPartitionSummary.UNBOUND : value;
            }
            builder.add(values, entry.recordCount(), entry.fileCount());
        }
        return builder.build();
    }

    // The file entries the manifests the SDK reads list (added and removed), from the snapshot's manifest list: a bound
    // on what the SDK reads, taken before any manifest is read. The bucket a batch scan is set to (scan.bucket) is
    // applied as the SDK's batch scan applies it, so the manifests of other buckets do not count.
    private static long fileEntries(FileStoreTable pinned, long snapshotId) {
        Snapshot snapshot = pinned.snapshotManager().snapshot(snapshotId);
        FileStoreScan scan = pinned.store().newScan();
        Integer scanBucket = pinned.coreOptions().scanBucket();
        if (scanBucket != null) {
            scan.withBucket(scanBucket);
        }
        long files = 0;
        for (ManifestFileMeta manifest : scan.manifestsReader().read(snapshot, ScanMode.ALL).filteredManifests) {
            files += manifest.numAddedFiles() + manifest.numDeletedFiles();
        }
        return files;
    }
}
