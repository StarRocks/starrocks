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


package com.starrocks.alter;

import com.starrocks.catalog.Column;
import com.starrocks.catalog.ColumnId;
import com.starrocks.catalog.Index;
import com.starrocks.catalog.SyncMvDefinitionRecord;
import com.starrocks.common.StarRocksException;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.ast.OriginStatement;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.warehouse.cngroup.ComputeResource;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;
import javax.validation.constraints.NotNull;

public abstract class AlterJobV2Builder {
    protected long jobId = 0;
    protected long dbId = 0;
    protected long startTime = 0;
    protected long timeoutMs = 0;
    protected boolean bloomFilterColumnsChanged = false;
    protected Set<ColumnId> bloomFilterColumns;
    protected double bloomFilterFpp;
    protected boolean zstdCompressionColumnsChanged = false;
    protected Set<ColumnId> zstdCompressionColumns;
    protected Map<ColumnId, Integer> zstdCompressionPageSizes;
    protected boolean hasIndexChanged = false;
    protected List<Index> indexes;
    protected Map<Long, List<Column>> newIndexMetaIdToSchema = new HashMap<>();
    protected Map<Long, Short> newIndexMetaIdToShortKeyCount = new HashMap<>();
    protected List<Integer> sortKeyIdxes;
    protected List<Integer> sortKeyUniqueIds;
    // origin index meta id -> sort key of a non-base index that keeps its own sort key
    protected Map<Long, List<Integer>> indexSortKeyIdxes = new HashMap<>();
    protected Map<Long, List<Integer>> indexSortKeyUniqueIds = new HashMap<>();
    protected ComputeResource computeResource = WarehouseManager.DEFAULT_RESOURCE;
    protected boolean disableReplicatedStorageForGIN = false;

    // -------- for roll up-----------------
    protected long baseIndexMetaId;
    protected String baseIndexName;
    protected long rollupIndexMetaId;
    protected String rollupIndexName;
    protected Expr whereClause;
    List<Column> rollupColumns;
    KeysType rollupKeysType;
    short rollupShortKeyColumnCount;
    protected OriginStatement origStmt;
    protected String viewDefineSql;
    protected SyncMvDefinitionRecord syncMvRecord;
    protected boolean isColocateMVIndex;


    public AlterJobV2Builder() {
    }

    public AlterJobV2Builder withBaseIndexMetaId(long baseIndexMetaId) {
        this.baseIndexMetaId = baseIndexMetaId;
        return this;
    }

    public AlterJobV2Builder withMvKeysType(KeysType rollupKeysType) {
        this.rollupKeysType = rollupKeysType;
        return this;
    }

    public AlterJobV2Builder withMvIndexMetaId(long rollupIndexMetaId) {
        this.rollupIndexMetaId = rollupIndexMetaId;
        return this;
    }

    public AlterJobV2Builder withBaseIndexName(String baseIndexName) {
        this.baseIndexName = baseIndexName;
        return this;
    }

    public AlterJobV2Builder withMvName(String rollupIndexName) {
        this.rollupIndexName = rollupIndexName;
        return this;
    }

    public AlterJobV2Builder withMvColumns(List<Column> rollupColumns) {
        this.rollupColumns = rollupColumns;
        return this;
    }

    public AlterJobV2Builder withWhereClause(Expr whereClause) {
        this.whereClause = whereClause;
        return this;
    }

    public AlterJobV2Builder withMvShortkeyColumnCoun(short rollupShortKeyColumnCount) {
        this.rollupShortKeyColumnCount = rollupShortKeyColumnCount;
        return this;
    }

    public AlterJobV2Builder withOriginStmt(OriginStatement origStmt) {
        this.origStmt = origStmt;
        return this;
    }

    public AlterJobV2Builder withViewDefineSql(String viewDefineSql) {
        this.viewDefineSql = viewDefineSql;
        return this;
    }

    public AlterJobV2Builder withSyncMvRecord(SyncMvDefinitionRecord syncMvRecord) {
        this.syncMvRecord = syncMvRecord;
        return this;
    }

    public AlterJobV2Builder withIsColocateMv(boolean isColocateMv) {
        this.isColocateMVIndex = isColocateMv;
        return this;
    }

    public AlterJobV2Builder withJobId(long jobId) {
        this.jobId = jobId;
        return this;
    }

    public AlterJobV2Builder withDbId(long dbId) {
        this.dbId = dbId;
        return this;
    }

    public AlterJobV2Builder withTimeoutSeconds(long timeout) {
        this.timeoutMs = timeout * 1000;
        return this;
    }

    public AlterJobV2Builder withStartTime(long startTime) {
        this.startTime = startTime;
        return this;
    }

    public AlterJobV2Builder withBloomFilterColumnsChanged(boolean changed) {
        this.bloomFilterColumnsChanged = changed;
        return this;
    }

    public AlterJobV2Builder withBloomFilterColumns(@Nullable Set<ColumnId> bfColumns, double bfFpp) {
        this.bloomFilterColumns = bfColumns;
        this.bloomFilterFpp = bfFpp;
        return this;
    }

    public AlterJobV2Builder withZstdCompressionColumnsChanged(boolean changed) {
        this.zstdCompressionColumnsChanged = changed;
        return this;
    }

    public AlterJobV2Builder withZstdCompressionPageSizes(@Nullable Map<ColumnId, Integer> zstdCompressionPageSizes) {
        this.zstdCompressionPageSizes = zstdCompressionPageSizes;
        return this;
    }

    public AlterJobV2Builder withZstdCompressionColumns(@Nullable Set<ColumnId> zstdCompressionColumns) {
        this.zstdCompressionColumns = zstdCompressionColumns;
        return this;
    }

    public AlterJobV2Builder withAlterIndexInfo(boolean hasIndexChanged, @NotNull List<Index> indexes) {
        this.hasIndexChanged = hasIndexChanged;
        this.indexes = indexes;
        return this;
    }

    public AlterJobV2Builder withNewIndexMetaIdToShortKeyCount(long indexMetaId, short shortKeyCount) {
        this.newIndexMetaIdToShortKeyCount.put(indexMetaId, shortKeyCount);
        return this;
    }

    public AlterJobV2Builder withNewIndexMetaIdToShortKeyCount(Map<Long, Short> shortKeyCount) {
        this.newIndexMetaIdToShortKeyCount.putAll(shortKeyCount);
        return this;
    }

    public AlterJobV2Builder withNewIndexMetaIdToSchema(long indexMetaId, @NotNull List<Column> indexSchema) {
        newIndexMetaIdToSchema.put(indexMetaId, indexSchema);
        return this;
    }

    public AlterJobV2Builder withNewIndexMetaIdToSchema(@NotNull Map<Long, List<Column>> indexSchema) {
        newIndexMetaIdToSchema.putAll(indexSchema);
        return this;
    }

    public AlterJobV2Builder withSortKeyIdxes(@Nullable List<Integer> sortKeyIdxes) {
        this.sortKeyIdxes = sortKeyIdxes;
        return this;
    }

    public AlterJobV2Builder withComputeResource(@NotNull ComputeResource computeResource) {
        this.computeResource = computeResource;
        return this;
    }

    public AlterJobV2Builder withSortKeyUniqueIds(@Nullable List<Integer> sortKeyUniqueIds) {
        this.sortKeyUniqueIds = sortKeyUniqueIds;
        return this;
    }

    public AlterJobV2Builder withIndexSortKeys(@NotNull Map<Long, List<Integer>> indexSortKeyIdxes,
                                               @NotNull Map<Long, List<Integer>> indexSortKeyUniqueIds) {
        this.indexSortKeyIdxes.putAll(indexSortKeyIdxes);
        this.indexSortKeyUniqueIds.putAll(indexSortKeyUniqueIds);
        return this;
    }

    public AlterJobV2Builder withDisableReplicatedStorageForGIN(boolean disableReplicatedStorageForGIN) {
        this.disableReplicatedStorageForGIN = disableReplicatedStorageForGIN;
        return this;
    }

    public abstract AlterJobV2 build() throws StarRocksException;
}
