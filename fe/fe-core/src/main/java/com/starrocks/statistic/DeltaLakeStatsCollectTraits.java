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

import com.starrocks.catalog.Column;
import com.starrocks.catalog.DeltaLakeTable;
import com.starrocks.catalog.Table;
import com.starrocks.connector.ConnectorMetadata;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Optional;

// Delta Lake: the collection queries must read the snapshot the partition row counts came from, and a hidden _file
// column names a row's data file.
class DeltaLakeStatsCollectTraits extends ExternalStatsCollectTraits {
    private static final Logger LOG = LogManager.getLogger(DeltaLakeStatsCollectTraits.class);

    DeltaLakeStatsCollectTraits(Table table) {
        super(table);
    }

    // A plain Delta Lake job holds the table object its partition row counts and snapshot checks are based on; a refresh
    // moved the cache to a newer snapshot, so read the refreshed table to keep them aligned. A table object of a
    // subclass (e.g. a governed catalog's authorized projection) is kept as it was resolved.
    @Override
    Table reloadAfterRefresh(String catalogName, String dbName) {
        if (table.getClass() != DeltaLakeTable.class) {
            return table;
        }
        try {
            Optional<ConnectorMetadata> metadata = GlobalStateMgr.getCurrentState().getMetadataMgr()
                    .getOptionalMetadata(Optional.empty(), catalogName);
            if (metadata.isPresent()) {
                Table refreshed = metadata.get().getTable(ConnectContext.get(), dbName, table.getName());
                if (refreshed != null && refreshed.getClass() == DeltaLakeTable.class) {
                    return refreshed;
                }
            }
        } catch (Exception e) {
            LOG.warn("Failed to reload Delta Lake table {}.{}.{} after refresh, using the passed table",
                    catalogName, dbName, table.getName(), e);
        }
        return table;
    }

    // The Delta snapshot the job's partition row counts were read from; null for a table without a loaded
    // snapshot (e.g. tests).
    @Override
    Long expectedSnapshotVersion() {
        if (!(table instanceof DeltaLakeTable deltaTable)) {
            return null;
        }
        try {
            return deltaTable.getDeltaSnapshot() == null ? null : deltaTable.getDeltaSnapshot().getVersion();
        } catch (RuntimeException e) {
            return null;
        }
    }

    // The Delta snapshot the collection SQL would plan against now, read through the catalog-level metadata (no
    // query-level cache) so it matches what a fresh internal query sees. Null when unavailable.
    @Override
    Long currentSnapshotVersion(String catalogName) {
        if (!(table instanceof DeltaLakeTable)) {
            return null;
        }
        try {
            Optional<ConnectorMetadata> metadata = GlobalStateMgr.getCurrentState().getMetadataMgr()
                    .getOptionalMetadata(Optional.empty(), catalogName);
            if (metadata.isEmpty()) {
                return null;
            }
            Table current = metadata.get().getTable(ConnectContext.get(), table.getCatalogDBName(),
                    table.getCatalogTableName());
            if (current instanceof DeltaLakeTable currentDelta && currentDelta.getDeltaSnapshot() != null) {
                return currentDelta.getDeltaSnapshot().getVersion();
            }
        } catch (Exception e) {
            LOG.warn("[ExternalStats] failed to read current Delta snapshot version | catalog={} db={} table={}",
                    catalogName, table.getCatalogDBName(), table.getName(), e);
        }
        return null;
    }

    // Delta Lake exposes the scanned file's path as a hidden _file column; a Delta view that narrows the schema
    // (e.g. a governed catalog's authorized projection) does not carry it, so the file-unit estimate is skipped
    // there rather than referring to a column the table does not have. The estimate runs as a separate query only
    // when the sample was actually truncated (the collection query stays a plain aggregation, avoiding the
    // file-bucket aggregation for tables that fit the budget).
    @Override
    String fileUnitColumn() {
        Column filePath = table.getColumn(DeltaLakeTable.FILE_PATH);
        return filePath != null && filePath.isHidden() ? DeltaLakeTable.FILE_PATH : null;
    }
}
