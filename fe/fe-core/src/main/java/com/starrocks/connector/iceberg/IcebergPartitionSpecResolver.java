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

import com.starrocks.connector.exception.StarRocksConnectorException;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.ManifestContent;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Partitioning;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.PartitionUtil;
import org.apache.iceberg.util.StructLikeMap;
import org.apache.iceberg.util.StructLikeUtil;
import org.apache.iceberg.util.Tasks;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.stream.Collectors;

/**
 * Finds the partition spec of the PARTITIONS metadata table rows that do not carry a real one.
 *
 * <p>Iceberg fills in the spec id of such a row only from a file whose snapshot is still in the table metadata. When
 * all the snapshots that wrote the live files of a partition have expired, the row keeps the placeholder 0, whether or
 * not the table has a spec 0, and its last_updated_snapshot_id is null.
 *
 * <p>The spec is then taken from the manifests of the snapshot. They are read at most once, on the first such row, and
 * only when the snapshot has manifests of several specs.
 */
class IcebergPartitionSpecResolver {
    static final int PLACEHOLDER_SPEC_ID = 0;

    private final Table table;
    private final long snapshotId;
    private final ExecutorService executorService;

    private boolean initialized = false;
    // the only spec of the snapshot's manifests, or null when there are several
    private PartitionSpec onlySpec;
    private Types.StructType unifiedType;
    // partition, in the unified partition type of the table -> spec id
    private StructLikeMap<Integer> partitionToSpecId;

    IcebergPartitionSpecResolver(Table table, long snapshotId, ExecutorService executorService) {
        this.table = table;
        this.snapshotId = snapshotId;
        this.executorService = executorService;
    }

    /**
     * @param partition the partition of the row, in the unified partition type of the table
     * @return the spec of the partition, or null if it is unknown or the table has no spec 0 for an ambiguous partition
     */
    PartitionSpec resolve(StructLike partition) {
        Map<Integer, PartitionSpec> specs = table.specs();
        if (specs.size() == 1) {
            return specs.values().iterator().next();
        }
        if (!initialized) {
            initialize();
            initialized = true;
        }
        if (onlySpec != null) {
            return onlySpec;
        }
        Integer specId = partitionToSpecId.get(partition);
        return specId == null ? null : specs.get(specId);
    }

    private void initialize() {
        unifiedType = Partitioning.partitionType(table);
        partitionToSpecId = StructLikeMap.create(unifiedType);
        Snapshot snapshot = snapshotId == -1 ? table.currentSnapshot() : table.snapshot(snapshotId);
        if (snapshot == null) {
            return;
        }
        List<ManifestFile> manifests = snapshot.allManifests(table.io());
        Set<Integer> specIds = manifests.stream().map(ManifestFile::partitionSpecId).collect(Collectors.toSet());
        if (specIds.size() == 1) {
            onlySpec = table.specs().get(specIds.iterator().next());
            return;
        }
        Tasks.foreach(manifests)
                .stopOnFailure()
                .throwFailureWhenFinished()
                .executeWith(executorService)
                .run(this::readManifest);
    }

    private void readManifest(ManifestFile manifest) {
        int specId = manifest.partitionSpecId();
        PartitionSpec spec = table.specs().get(specId);
        if (spec == null) {
            return;
        }
        // most files of a manifest share a few partitions: collect them first, and lock once
        StructLikeMap<Integer> partitions = StructLikeMap.create(spec.partitionType());
        try (ManifestReader<? extends ContentFile<?>> reader = open(manifest)) {
            for (ContentFile<?> file : reader) {
                if (!partitions.containsKey(file.partition())) {
                    // the reader may reuse the entry: keep a copy of the partition as the key
                    partitions.put(StructLikeUtil.copy(file.partition()), specId);
                }
            }
        } catch (IOException e) {
            throw new StarRocksConnectorException("Failed to read manifest " + manifest.path(), e);
        }
        synchronized (this) {
            // Partitions of two specs can be equal in the unified type: a field that a spec does not have is null, too.
            // They have a row each, and nothing tells which one is which. Leave such a row with its placeholder, as a
            // guess could replace the row of the other partition.
            partitions.keySet().forEach(partition -> partitionToSpecId.merge(
                    PartitionUtil.coercePartition(unifiedType, spec, partition), specId,
                    (a, b) -> a.equals(b) ? a : PLACEHOLDER_SPEC_ID));
        }
    }

    private ManifestReader<? extends ContentFile<?>> open(ManifestFile manifest) {
        List<String> columns = List.of("partition");
        return manifest.content() == ManifestContent.DATA
                ? ManifestFiles.read(manifest, table.io(), table.specs()).select(columns)
                : ManifestFiles.readDeleteManifest(manifest, table.io(), table.specs()).select(columns);
    }
}
