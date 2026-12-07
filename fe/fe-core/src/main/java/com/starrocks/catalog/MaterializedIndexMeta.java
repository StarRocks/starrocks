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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/catalog/MaterializedIndexMeta.java

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package com.starrocks.catalog;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.gson.annotations.SerializedName;
import com.starrocks.common.io.Writable;
import com.starrocks.persist.OriginStatementInfo;
import com.starrocks.persist.gson.GsonPostProcessable;
import com.starrocks.persist.image.ProtoEnums;
import com.starrocks.persist.image.ProtoLists;
import com.starrocks.persist.proto.ColumnPB;
import com.starrocks.persist.proto.KeysTypePB;
import com.starrocks.persist.proto.MaterializedIndexMetaPB;
import com.starrocks.persist.proto.StorageTypePB;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.CreateSyncMVStmt;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.common.MetaUtils;
import com.starrocks.thrift.TStorageType;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

// MaterializedIndexMeta is used to store metadata of a materialized index.
// Previously, there was a one-to-one mapping between materialized index meta and materialized index,
// therefore, the materialized index id was directly used as the index meta id.
// To support multi-version materialized indexes for tablet split,
// a single index meta may correspond to multiple materialized indexes, so the index meta requires its own id.
// To maintain backward compatibility, the index meta id is initially set to be the same as the index id.
public class MaterializedIndexMeta implements Writable, GsonPostProcessable {
    private static final Logger LOG = LogManager.getLogger(MaterializedIndexMeta.class);

    // index meta id, not change the SerializedName for compatibility
    @SerializedName(value = "indexId")
    private long indexMetaId;
    @SerializedName(value = "schema")
    private List<Column> schema;
    @SerializedName(value = "sortKeyIdxes")
    public List<Integer> sortKeyIdxes;
    @SerializedName(value = "sortKeyUniqueIds")
    public List<Integer> sortKeyUniqueIds;
    @SerializedName(value = "schemaVersion")
    private int schemaVersion = 0;
    /**
     * Historically, after a schema change, a new schemaHash would be added under the tablet directory
     * instead of creating a new tablet. Currently, schema change creates a new set of tablets,
     * and only one schema hash may exist under the tablet directory.
     * For compatibility with historical data, schemaHash is now only used to construct the path
     * of data files on disk. It is only meaningful in the storage-compute integrated mode,
     * and has no significance in the shared-nothing mode.
     */
    @SerializedName(value = "schemaHash")
    private int schemaHash;
    @SerializedName(value = "schemaId")
    private long schemaId;
    @SerializedName(value = "shortKeyColumnCount")
    private short shortKeyColumnCount;
    @SerializedName(value = "storageType")
    private TStorageType storageType;
    @SerializedName(value = "keysType")
    private KeysType keysType;
    @SerializedName(value = "defineStmt")
    private OriginStatementInfo defineStmt;
    @SerializedName(value = "dbId")
    private long dbId;
    @SerializedName(value = "viewDefineSql")
    private String viewDefineSql;
    @SerializedName(value = "isColocateMVIndex")
    private boolean isColocateMVIndex = false;

    @SerializedName(value = "syncMvDefinition")
    private SyncMaterializedViewDefinition syncMvDefinition;
    @SerializedName(value = "syncMvRequiredTxnId")
    private long syncMvRequiredTxnId;

    private Expr whereClause;

    // Tracks backends that currently have an in-flight UPDATE_SCHEMA task. Accessed concurrently:
    // the BE-report send path (add) runs under a shared READ lock at the same time as task-finish
    // RPCs (remove), so this must be a thread-safe set. It carries no @SerializedName and is skipped
    // by Gson (see HiddenAnnotationExclusionStrategy), so it is transient runtime state only.
    private final Set<Long> updateSchemaBackendId = ConcurrentHashMap.newKeySet();

    public MaterializedIndexMeta() {
    }

    public MaterializedIndexMeta(long indexMetaId, List<Column> schema, int schemaVersion, int schemaHash,
                                 short shortKeyColumnCount, TStorageType storageType, KeysType keysType,
                                 OriginStatementInfo defineStmt, List<Integer> sortKeyIdxes, List<Integer> sortKeyUniqueIds) {
        this.indexMetaId = indexMetaId;
        Preconditions.checkState(schema != null);
        Preconditions.checkState(!schema.isEmpty());
        this.schema = schema;
        this.schemaVersion = schemaVersion;
        this.schemaHash = schemaHash;
        this.schemaId = indexMetaId;
        this.shortKeyColumnCount = shortKeyColumnCount;
        Preconditions.checkState(storageType != null);
        this.storageType = storageType;
        Preconditions.checkState(keysType != null);
        this.keysType = keysType;
        this.defineStmt = defineStmt;
        this.sortKeyIdxes = sortKeyIdxes;
        this.sortKeyUniqueIds = sortKeyUniqueIds;
    }

    public MaterializedIndexMeta(long indexMetaId, List<Column> schema, int schemaVersion, int schemaHash,
                                 short shortKeyColumnCount, TStorageType storageType, KeysType keysType,
                                 OriginStatementInfo defineStmt, List<Integer> sortKeyIdxes) {
        this(indexMetaId, schema, schemaVersion, schemaHash, shortKeyColumnCount, storageType, keysType, defineStmt,
                sortKeyIdxes, null);        
    }

    public MaterializedIndexMeta(long indexMetaId, List<Column> schema, int schemaVersion, int schemaHash,
                                 short shortKeyColumnCount, TStorageType storageType, KeysType keysType,
                                 OriginStatementInfo defineStmt) {
        this(indexMetaId, schema, schemaVersion, schemaHash, shortKeyColumnCount, storageType, keysType, defineStmt, null);
    }

    public long getIndexMetaId() {
        return indexMetaId;
    }

    public void setIndexMetaIdForRestore(long indexMetaId) {
        this.indexMetaId = indexMetaId;
    }

    public KeysType getKeysType() {
        return keysType;
    }

    public void setKeysType(KeysType keysType) {
        this.keysType = keysType;
    }

    public TStorageType getStorageType() {
        return storageType;
    }

    public List<Column> getSchema() {
        return schema;
    }

    public List<Integer> getSortKeyIdxes() {
        return sortKeyIdxes;
    }

    public void setSortKeyIdxes(List<Integer> sortKeyIdxes) {
        this.sortKeyIdxes = sortKeyIdxes;
    }

    public List<Integer> getSortKeyUniqueIds() {
        return sortKeyUniqueIds;
    }

    public void setSortKeyUniqueIds(List<Integer> sortKeyUniqueIds) {
        this.sortKeyUniqueIds = sortKeyUniqueIds;
    }

    public int getSchemaHash() {
        return schemaHash;
    }

    public short getShortKeyColumnCount() {
        return shortKeyColumnCount;
    }

    public void setShortKeyColumnCount(short shortKeyColumnCount) {
        this.shortKeyColumnCount = shortKeyColumnCount;
    }

    public int getSchemaVersion() {
        return schemaVersion;
    }

    public void setSchemaId(long schemaId) {
        this.schemaId = schemaId;
    }

    public long getSchemaId() {
        return schemaId;
    }

    public List<Column> getNonAggregatedColumns() {
        return schema.stream().filter(column -> !column.isAggregated())
                .collect(Collectors.toList());
    }

    public String getOriginStmt() {
        if (defineStmt == null) {
            return null;
        } else {
            return defineStmt.originStmt;
        }
    }

    public void setDefineStmt(OriginStatementInfo stmt) {
        this.defineStmt = stmt;
    }

    public OriginStatementInfo getDefineStmt() {
        return this.defineStmt;
    }

    public long getDbId() {
        return dbId;
    }

    public void setDbId(long dbId) {
        this.dbId = dbId;
    }

    public String getViewDefineSql() {
        return viewDefineSql;
    }

    public void setViewDefineSql(String viewDefineSql) {
        this.viewDefineSql = viewDefineSql;
    }

    public boolean isColocateMVIndex() {
        return isColocateMVIndex;
    }

    public void setColocateMVIndex(boolean colocateMVIndex) {
        isColocateMVIndex = colocateMVIndex;
    }

    public void setWhereClause(Expr whereClause) {
        this.whereClause = whereClause;
    }

    public SyncMaterializedViewDefinition getSyncMvDefinition() {
        return syncMvDefinition;
    }

    public void setSyncMvDefinition(SyncMaterializedViewDefinition definition) {
        this.syncMvDefinition = definition;
    }

    public long getSyncMvRequiredTxnId() {
        return syncMvRequiredTxnId;
    }

    public void setSyncMvRequiredTxnId(long txnId) {
        if (txnId < 0) {
            throw new SemanticException("Synchronous MV required transaction ID cannot be negative");
        }
        this.syncMvRequiredTxnId = txnId;
    }

    public Expr getWhereClause() {
        return whereClause;
    }

    /**
     * Atomically reserves an UPDATE_SCHEMA slot for {@code backendId}. Returns {@code true} if the
     * backend was newly reserved (the caller should send a task), or {@code false} if a task is
     * already in flight for this backend (the caller should skip to avoid sending duplicate tasks).
     *
     * <p>This collapses the former check-then-act (a membership probe followed by a separate add)
     * into a single atomic operation, so two senders running concurrently under the shared READ
     * lock cannot both observe "no task" and both enqueue a duplicate task.
     */
    public boolean addUpdateSchemaBackendIfAbsent(Long backendId) {
        return updateSchemaBackendId.add(backendId);
    }

    public void removeUpdateSchemaBackend(Long backendId) {
        updateSchemaBackendId.remove(backendId);
    }

    // The column names of the materialized view are all lowercase, but the column names may be uppercase
    @VisibleForTesting
    public void setColumnsDefineExpr(Map<String, Expr> columnNameToDefineExpr) {
        for (Map.Entry<String, Expr> entry : columnNameToDefineExpr.entrySet()) {
            for (Column column : schema) {
                if (column.getName().equalsIgnoreCase(entry.getKey())) {
                    column.setDefineExpr(entry.getValue());
                    break;
                }
            }
        }
    }

    @Override
    public int hashCode() {
        return Long.hashCode(indexMetaId);
    }

    public void setSchema(List<Column> newSchema) {
        if (syncMvDefinition != null) {
            syncMvDefinition = syncMvDefinition.withSchema(newSchema);
        }
        this.schema = newSchema;
    }

    public void setSchemaVersion(int newSchemaVersion) {
        this.schemaVersion = newSchemaVersion;
    }

    public MaterializedIndexMeta shallowCopy() {
        MaterializedIndexMeta indexMeta = new MaterializedIndexMeta();
        indexMeta.indexMetaId = this.indexMetaId;
        indexMeta.schema = schema == null ? null : Lists.newArrayList(schema);
        indexMeta.sortKeyIdxes = sortKeyIdxes == null ? null : Lists.newArrayList(sortKeyIdxes);
        indexMeta.sortKeyUniqueIds = sortKeyUniqueIds == null ? null : Lists.newArrayList(sortKeyUniqueIds);
        indexMeta.schemaVersion = this.schemaVersion;
        indexMeta.schemaHash = this.schemaHash;
        indexMeta.shortKeyColumnCount = this.shortKeyColumnCount;
        indexMeta.storageType = this.storageType;
        indexMeta.keysType = this.keysType;
        indexMeta.defineStmt = this.defineStmt;
        indexMeta.dbId = this.dbId;
        indexMeta.viewDefineSql = this.viewDefineSql;
        indexMeta.isColocateMVIndex = this.isColocateMVIndex;
        indexMeta.whereClause = this.whereClause;
        indexMeta.schemaId = this.schemaId;
        indexMeta.syncMvDefinition = this.syncMvDefinition;
        indexMeta.syncMvRequiredTxnId = this.syncMvRequiredTxnId;
        return indexMeta;
    }

    @Override
    public boolean equals(Object obj) {
        if (!(obj instanceof MaterializedIndexMeta)) {
            return false;
        }
        MaterializedIndexMeta indexMeta = (MaterializedIndexMeta) obj;
        if (indexMeta.indexMetaId != this.indexMetaId) {
            return false;
        }
        if (indexMeta.schema.size() != this.schema.size() || !indexMeta.schema.containsAll(this.schema)) {
            return false;
        }
        if (indexMeta.schemaId != this.schemaId) {
            return false;
        }
        if (indexMeta.schemaVersion != this.schemaVersion) {
            return false;
        }
        if (indexMeta.schemaHash != this.schemaHash) {
            return false;
        }
        if (indexMeta.shortKeyColumnCount != this.shortKeyColumnCount) {
            return false;
        }
        if (indexMeta.storageType != this.storageType) {
            return false;
        }
        if (indexMeta.keysType != this.keysType) {
            return false;
        }
        if (indexMeta.whereClause != null && this.whereClause == null) {
            return false;
        } else if (indexMeta.whereClause == null && this.whereClause != null) {
            return false;
        } else if (indexMeta.whereClause != null && this.whereClause != null &&
                !indexMeta.whereClause.equals(this.whereClause)) {
            return false;
        }
        return true;
    }

    @Override
    public void gsonPostProcess() throws IOException {
        rebuildDefineExprs();
    }

    public static MaterializedIndexMeta fromProto(MaterializedIndexMetaPB pb) {
        // The same constructor GSON uses.
        MaterializedIndexMeta meta = new MaterializedIndexMeta();
        meta.indexMetaId = pb.getIndexMetaId();
        meta.schema = new ArrayList<>(pb.getSchemaCount());
        for (ColumnPB column : pb.getSchemaList()) {
            meta.schema.add(Column.fromProto(column));
        }
        if (pb.hasSortKeyIdxes()) {
            meta.sortKeyIdxes = new ArrayList<>(pb.getSortKeyIdxes().getValuesList());
        }
        if (pb.hasSortKeyUniqueIds()) {
            meta.sortKeyUniqueIds = new ArrayList<>(pb.getSortKeyUniqueIds().getValuesList());
        }
        if (pb.hasSchemaVersion()) {
            meta.schemaVersion = pb.getSchemaVersion();
        }
        if (pb.hasSchemaHash()) {
            meta.schemaHash = pb.getSchemaHash();
        }
        if (pb.hasSchemaId()) {
            meta.schemaId = pb.getSchemaId();
        }
        if (pb.hasShortKeyColumnCount()) {
            int count = pb.getShortKeyColumnCount();
            if (count >= Short.MIN_VALUE && count <= Short.MAX_VALUE) {
                meta.shortKeyColumnCount = (short) count;
            } else {
                LOG.warn("Invalid image short key count {} for index {}", count, pb.getIndexMetaId());
            }
        }
        if (pb.hasStorageType()) {
            meta.storageType = ProtoEnums.fromProto(pb.getStorageType(), pb.getStorageTypeValue(),
                    TStorageType.class, "STORAGE_TYPE_", meta.storageType);
        }
        if (pb.hasKeysType()) {
            meta.keysType = ProtoEnums.fromProto(pb.getKeysType(), pb.getKeysTypeValue(),
                    KeysType.class, "KEYS_TYPE_", meta.keysType);
        }
        if (pb.hasDefineStmt()) {
            meta.defineStmt = OriginStatementInfo.fromProto(pb.getDefineStmt());
        }
        if (pb.hasDbId()) {
            meta.dbId = pb.getDbId();
        }
        if (pb.hasViewDefineSql()) {
            meta.viewDefineSql = pb.getViewDefineSql();
        }
        if (pb.hasIsColocateMvIndex()) {
            meta.isColocateMVIndex = pb.getIsColocateMvIndex();
        }
        if (pb.hasSyncMvDefinition()) {
            meta.syncMvDefinition = SyncMaterializedViewDefinition.fromProto(pb.getSyncMvDefinition());
        }
        if (pb.hasSyncMvRequiredTxnId()) {
            meta.syncMvRequiredTxnId = pb.getSyncMvRequiredTxnId();
        }
        meta.rebuildDefineExprs();
        return meta;
    }

    public MaterializedIndexMetaPB toProto() {
        MaterializedIndexMetaPB.Builder builder = MaterializedIndexMetaPB.newBuilder()
                .setIndexMetaId(indexMetaId)
                .setSchemaVersion(schemaVersion)
                .setSchemaHash(schemaHash)
                .setSchemaId(schemaId)
                .setShortKeyColumnCount(shortKeyColumnCount)
                .setDbId(dbId)
                .setIsColocateMvIndex(isColocateMVIndex);
        if (schema != null) {
            for (Column column : schema) {
                builder.addSchema(column.toProto());
            }
        }
        if (sortKeyIdxes != null) {
            builder.setSortKeyIdxes(ProtoLists.int32List(sortKeyIdxes));
        }
        if (sortKeyUniqueIds != null) {
            builder.setSortKeyUniqueIds(ProtoLists.int32List(sortKeyUniqueIds));
        }
        if (storageType != null) {
            builder.setStorageType(ProtoEnums.toProto(storageType, StorageTypePB.class, "STORAGE_TYPE_"));
        }
        if (keysType != null) {
            builder.setKeysType(ProtoEnums.toProto(keysType, KeysTypePB.class, "KEYS_TYPE_"));
        }
        if (defineStmt != null) {
            builder.setDefineStmt(defineStmt.toProto());
        }
        if (viewDefineSql != null) {
            builder.setViewDefineSql(viewDefineSql);
        }
        if (syncMvDefinition != null) {
            builder.setSyncMvDefinition(syncMvDefinition.toProto());
        }
        builder.setSyncMvRequiredTxnId(syncMvRequiredTxnId);
        return builder.build();
    }

    /**
     * Re-parses the define statement of a synchronous materialized view into the column define expressions.
     * Shared by the GSON hook and {@link #fromProto}.
     */
    private void rebuildDefineExprs() {
        if (schemaId <= 0) {
            schemaId = indexMetaId;
        }
        setSyncMvRequiredTxnId(syncMvRequiredTxnId);
        if (syncMvDefinition != null) {
            whereClause = syncMvDefinition.restore(schema);
            return;
        }
        // analyze define stmt
        if (defineStmt == null) {
            return;
        }
        Map<String, Expr> columnNameToDefineExpr = MetaUtils.parseColumnNameToDefineExpr(defineStmt);
        if (columnNameToDefineExpr.containsKey(CreateSyncMVStmt.WHERE_PREDICATE_COLUMN_NAME)) {
            whereClause = columnNameToDefineExpr.get(CreateSyncMVStmt.WHERE_PREDICATE_COLUMN_NAME);
        }
        setColumnsDefineExpr(columnNameToDefineExpr);
    }
}
