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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/catalog/CatalogRecycleBin.java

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
import com.google.common.collect.HashBasedTable;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Range;
import com.google.common.collect.Sets;
import com.google.common.reflect.TypeToken;
import com.google.gson.annotations.SerializedName;
import com.starrocks.catalog.MaterializedIndex.IndexExtState;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReport;
import com.starrocks.common.Pair;
import com.starrocks.common.ThreadPoolManager;
import com.starrocks.common.io.Writable;
import com.starrocks.common.util.LeaderDaemon;
import com.starrocks.memory.MemoryTrackable;
import com.starrocks.memory.estimate.Estimator;
import com.starrocks.persist.ImageWriter;
import com.starrocks.persist.RecoverInfo;
import com.starrocks.persist.image.ImageWriterV3;
import com.starrocks.persist.image.ProtoMaps;
import com.starrocks.persist.image.SectionId;
import com.starrocks.persist.image.SectionLoader;
import com.starrocks.persist.image.SectionReader;
import com.starrocks.persist.image.SectionWriter;
import com.starrocks.persist.metablock.SRMetaBlockEOFException;
import com.starrocks.persist.metablock.SRMetaBlockException;
import com.starrocks.persist.metablock.SRMetaBlockID;
import com.starrocks.persist.metablock.SRMetaBlockReader;
import com.starrocks.persist.metablock.SRMetaBlockWriter;
import com.starrocks.persist.proto.CatalogRecycleBinPB;
import com.starrocks.persist.proto.PartitionPB;
import com.starrocks.persist.proto.RecycleDatabaseInfoPB;
import com.starrocks.persist.proto.RecycleMaterializedIndexInfoPB;
import com.starrocks.persist.proto.RecyclePartitionInfoPB;
import com.starrocks.persist.proto.RecycleTableInfoPB;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.thrift.TStorageMedium;
import org.apache.commons.collections4.ListUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nullable;
import javax.validation.constraints.NotNull;

import static com.starrocks.server.GlobalStateMgr.isCheckpointThread;
import static java.lang.Math.max;

public class CatalogRecycleBin extends LeaderDaemon implements Writable, MemoryTrackable {
    private static final Logger LOG = LogManager.getLogger(CatalogRecycleBin.class);

    private final Map<Long, RecycleDatabaseInfo> idToDatabase;
    // The first Long type is DdId, the second Long is TableId
    private final com.google.common.collect.Table<Long, Long, RecycleTableInfo> idToTableInfo;
    // The first Long type is DdId, the second String is TableName
    private final com.google.common.collect.Table<Long, String, RecycleTableInfo> nameToTableInfo;
    private final Map<Long, RecyclePartitionInfo> idToPartition;
    private final Map<Long, Long> physicalPartitionIdToPartitionId;
    // Superseded materialized indexes parked here by a tablet reshard (issue #75993), keyed by the
    // index's own (globally unique) id. Never user-recoverable; erased strictly at the tablet level.
    private final Map<Long, RecycleMaterializedIndexInfo> idToIndex;

    private Map<RecyclePartitionInfo, CompletableFuture<Boolean>> asyncDeleteForPartitions;

    // Ids of the partitions picked by a batch-mode erasePartition() pass whose erase logs are being written
    // with the monitor released (see Config.enable_catalog_recycle_bin_batch_erase_partition). Their data is
    // already deleted and their erase logs are already queued, so they must not be recovered meanwhile.
    // Guarded by the monitor; always empty outside such a pass.
    private final Set<Long> erasingPartitionIds = new HashSet<>();

    // Track the relationship between Lake Table and its partitions for deletion
    // Key: tableId, Value: Set of partitionIds that belong to this table
    private final Map<Long, Set<Long>> lakeTableToPartitions;

    // Not final and instance-owned (was a static pool nothing ever stopped): leader demotion drains
    // it to termination in onStopped() and nulls it, and the getter lazily rebuilds it on the next
    // leader session - the same lifecycle as the other LeaderDaemon-owned pools, so the re-activation
    // cleanliness gate's "isRunning == false => owned pools terminated" invariant covers it.
    private volatile ExecutorService asyncRemovePartitionExecutor;

    protected Map<Long, Long> idToRecycleTime;

    // The real recycle time will extend by LATE_RECYCLE_INTERVAL_SECONDS when enable `eraseLater`.
    // It is only take effect on master when the tablet scheduler repairs a tablet that is about to expire.
    // Assume that the repair task will be done within LATE_RECYCLE_INTERVAL_SECONDS.
    // We should check DB/table/partition that was about to expire in LATE_RECYCLE_INTERVAL_SECONDS, and make sure
    // they stay longer until the asynchronous agent task finish.
    protected static int LATE_RECYCLE_INTERVAL_SECONDS = 60;
    protected Set<Long> enableEraseLater;

    public CatalogRecycleBin() {
        super("recycle-bin");
        idToDatabase = Maps.newHashMap();
        idToTableInfo = HashBasedTable.create();
        nameToTableInfo = HashBasedTable.create();
        idToPartition = Maps.newHashMap();
        physicalPartitionIdToPartitionId = Maps.newHashMap();
        idToIndex = Maps.newHashMap();
        idToRecycleTime = Maps.newHashMap();
        enableEraseLater = new HashSet<>();
        asyncDeleteForPartitions = Maps.newHashMap();
        lakeTableToPartitions = Maps.newHashMap();
    }

    private void removeRecycleMarkers(Long id) {
        idToRecycleTime.remove(id);
        enableEraseLater.remove(id);
    }

    private void addPhysicalPartitionIndex(RecyclePartitionInfo recyclePartitionInfo) {
        long partitionId = recyclePartitionInfo.getPartition().getId();
        for (PhysicalPartition physicalPartition : recyclePartitionInfo.getPartition().getSubPartitions()) {
            physicalPartitionIdToPartitionId.put(physicalPartition.getId(), partitionId);
        }
    }

    private void removePhysicalPartitionIndex(@Nullable RecyclePartitionInfo recyclePartitionInfo) {
        if (recyclePartitionInfo == null) {
            return;
        }
        for (PhysicalPartition physicalPartition : recyclePartitionInfo.getPartition().getSubPartitions()) {
            physicalPartitionIdToPartitionId.remove(physicalPartition.getId());
        }
    }

    private void putPartitionToRecycleBin(RecyclePartitionInfo recyclePartitionInfo) {
        RecyclePartitionInfo oldPartitionInfo =
                idToPartition.put(recyclePartitionInfo.getPartition().getId(), recyclePartitionInfo);
        removePhysicalPartitionIndex(oldPartitionInfo);
        addPhysicalPartitionIndex(recyclePartitionInfo);
    }

    @Nullable
    private RecyclePartitionInfo removePartitionFromRecycleBinInternal(long partitionId) {
        RecyclePartitionInfo partitionInfo = idToPartition.remove(partitionId);
        removePhysicalPartitionIndex(partitionInfo);
        return partitionInfo;
    }

    private void removePartitionFromRecycleBinInternal(Iterator<Map.Entry<Long, RecyclePartitionInfo>> iterator,
                                                       RecyclePartitionInfo partitionInfo) {
        removePhysicalPartitionIndex(partitionInfo);
        iterator.remove();
    }

    public synchronized void recycleDatabase(Database db, Set<String> tableNames, boolean recoverable) {
        Preconditions.checkState(!idToDatabase.containsKey(db.getId()));

        // db should be empty. all tables are recycled before
        Preconditions.checkState(db.getTables().isEmpty());

        // erase db with same name
        eraseDatabaseWithSameName(db.getFullName());

        // recycle db
        RecycleDatabaseInfo databaseInfo = new RecycleDatabaseInfo(db, tableNames, recoverable);
        idToDatabase.put(db.getId(), databaseInfo);
        idToRecycleTime.put(db.getId(), System.currentTimeMillis());
        LOG.info("recycle db[{}-{}]", db.getId(), db.getOriginName());
    }

    public synchronized Database getDatabase(long dbId) {
        RecycleDatabaseInfo databaseInfo = idToDatabase.get(dbId);
        if (databaseInfo != null) {
            return databaseInfo.getDb();
        }
        return null;
    }

    public synchronized void recycleTable(long dbId, Table table, boolean recoverable) {
        if (idToTableInfo.row(dbId).containsKey(table.getId())) {
            LOG.error("table[{}-{}] already in recycle bin.", table.getId(), table.getName());
            return;
        }
        if (table.isTemporaryTable()) {
            // A temporary table can never be recovered, and may have the name of a table of its database or of
            // another session's temporary table. It is kept by its id alone and as unrecoverable, out of the names
            // that RECOVER TABLE looks up and that the rule below renames: it neither displaces a dropped table of the
            // same name that RECOVER TABLE or RECOVER DATABASE can still bring back, nor is recovered in its place.
            idToRecycleTime.put(table.getId(), System.currentTimeMillis());
            idToTableInfo.put(dbId, table.getId(), new RecycleTableInfo(dbId, table, false));
            LOG.info("Finished put table '{}' to recycle bin. tableId: {}", table.getName(), table.getId());
            return;
        }
        String tableName = table.getName();
        RecycleTableInfo newTableInfo = new RecycleTableInfo(dbId, table, recoverable);
        RecycleTableInfo oldTableInfo = nameToTableInfo.get(dbId, tableName);

        // There's already a table with the same name in the recycle bin.
        if (oldTableInfo != null) {
            // A load rebuilds `nameToTableInfo` from the names of the tables in `idToTableInfo` other than the
            // temporary ones, so no two of those may share a name: here we rename the previous table.
            Table oldTable = oldTableInfo.getTable();
            oldTable.setName(uniqueIllegalTableName(tableName, oldTable.getId()));
            // Mark the renamed table as unrecoverable, as if it had been force dropped, to maintain a similar
            // behavior as older versions.
            oldTableInfo.setRecoverable(false);
            nameToTableInfo.remove(dbId, table.getName());
            nameToTableInfo.put(dbId, oldTable.getName(), oldTableInfo);
            // Speed up the deletion of this renamed table by modifying its recycle time to zero
            idToRecycleTime.put(oldTable.getId(), System.currentTimeMillis());
        }

        // If the table was force dropped, set recycle time to zero so that this table will be deleted immediately
        // in the next cleanup round.
        idToRecycleTime.put(table.getId(), System.currentTimeMillis());
        idToTableInfo.put(dbId, table.getId(), newTableInfo);
        nameToTableInfo.put(dbId, table.getName(), newTableInfo);

        LOG.info("Finished put table '{}' to recycle bin. tableId: {}", table.getName(), table.getId());
    }

    @Nullable
    public synchronized Table getTable(long dbId, long tableId) {
        RecycleTableInfo tableInfo = idToTableInfo.row(dbId).get(tableId);
        return tableInfo != null ? tableInfo.table : null;
    }

    boolean isTableRecoverable(long dbId, long tableId) {
        RecycleTableInfo tableInfo = idToTableInfo.row(dbId).get(tableId);
        return tableInfo != null  && tableInfo.isRecoverable();
    }

    /**
     * Returns a list of all tables in the recycle bin that belong to the database represented by dbId.
     *
     * @param dbId the id the database
     * @return a list of all recoverable tables in the recycle bin that belong to the database represented by dbId
     */
    @NotNull
    public synchronized List<Table> getTables(long dbId) {
        return idToTableInfo.row(dbId).values().stream()
                .map(RecycleTableInfo::getTable)
                .collect(Collectors.toList());
    }

    public synchronized void recyclePartition(RecyclePartitionInfo recyclePartitionInfo) {
        Preconditions.checkState(!idToPartition.containsKey(recyclePartitionInfo.getPartition().getId()));

        long dbId = recyclePartitionInfo.getDbId();
        long tableId = recyclePartitionInfo.getTableId();
        Partition partition = recyclePartitionInfo.getPartition();
        long partitionId = partition.getId();
        String partitionName = partition.getName();

        disableRecoverPartitionWithSameName(dbId, tableId, partitionName);

        idToRecycleTime.put(partitionId, System.currentTimeMillis());
        putPartitionToRecycleBin(recyclePartitionInfo);
        LOG.debug("Finished put partition '{}' to recycle bin. dbId: {} tableId: {} partitionId: {} recoverable: {}",
                partitionName, dbId, tableId, partitionId, recyclePartitionInfo.isRecoverable());
    }

    /**
     * Park a superseded materialized index (e.g. retired by a tablet reshard) in the recycle bin.
     * Idempotent: a re-run/replay of the reshard cleanup that re-invokes this is a no-op, so it can be
     * called unconditionally without a duplicate-id precondition. Keyed by the index's own id.
     */
    public synchronized void recycleMaterializedIndex(RecycleMaterializedIndexInfo info) {
        long indexId = info.getIndexId();
        if (idToIndex.containsKey(indexId)) {
            return;
        }
        idToIndex.put(indexId, info);
        idToRecycleTime.put(indexId, System.currentTimeMillis());
        LOG.info("Put materialized index {} to recycle bin. dbId: {} tableId: {} physicalPartitionId: {}",
                indexId, info.getDbId(), info.getTableId(), info.getPhysicalPartitionId());
    }

    // Whether the given materialized index is scheduled for removal (parked by a reshard and awaiting
    // its retention deadline). The index stays installed on its partition until then.
    public synchronized boolean isMaterializedIndexRecycled(long indexId) {
        return idToIndex.containsKey(indexId);
    }

    // Erase parked indexes whose retention (reusing partition_recycle_retention_period_secs, floored
    // to a positive value so an entry is never immediately erasable before its recycle is durable) has
    // elapsed. info.delete() detaches the index from its live partition and drops its tablets from the
    // inverted index; the now-unreferenced shards are then reclaimed per-shard by StarMgrMetaSyncer,
    // still gated by cluster-snapshot safety. The snapshot check here mirrors that gate so we don't
    // drop tablets a snapshot still needs.
    //
    // delete() takes the table write lock, and the established lock order is catalog-lock -> recycle-bin
    // monitor (e.g. recyclePartition / recycleMaterializedIndex run under a catalog lock). So we must
    // NOT hold the monitor while calling delete(): collect the erasable entries under the monitor, then
    // detach + journal outside it (the journal's WAL applier reacquires the monitor only for the map
    // bookkeeping, holding no table lock).
    protected void eraseMaterializedIndex(long currentTimeMs) {
        long expireMs = Math.max(Config.partition_recycle_retention_period_secs, 1L) * 1000L;
        List<RecycleMaterializedIndexInfo> erasable = new ArrayList<>();
        synchronized (this) {
            for (Map.Entry<Long, RecycleMaterializedIndexInfo> entry : idToIndex.entrySet()) {
                long indexId = entry.getKey();
                RecycleMaterializedIndexInfo info = entry.getValue();

                Long recycleTime = idToRecycleTime.get(indexId);
                if (recycleTime == null || currentTimeMs - recycleTime < expireMs) {
                    continue;
                }
                if (!GlobalStateMgr.getCurrentState().getClusterSnapshotMgr()
                        .isTableSafeToDeleteTablet(info.getTableId())) {
                    continue;
                }
                erasable.add(info);
                if (erasable.size() >= Config.catalog_recycle_bin_erase_max_operations_per_cycle) {
                    break;
                }
            }
        }

        for (RecycleMaterializedIndexInfo info : erasable) {
            long indexId = info.getIndexId();
            try {
                info.delete();
            } catch (Exception e) {
                // Leave the entry in place so the next cycle retries; do not journal a half-done erase.
                LOG.warn("Failed to erase materialized index {} (table {}); will retry next cycle: {}",
                        indexId, info.getTableId(), e.getMessage());
                continue;
            }
            GlobalStateMgr.getCurrentState().getEditLog().logEraseMaterializedIndex(info, wal -> {
                synchronized (this) {
                    idToIndex.remove(indexId);
                    idToRecycleTime.remove(indexId);
                }
            });
            LOG.info("Erased materialized index {} from recycle bin. dbId: {} tableId: {}", indexId,
                    info.getDbId(), info.getTableId());
        }
    }

    public void replayEraseMaterializedIndex(RecycleMaterializedIndexInfo info) {
        long indexId = info.getIndexId();
        synchronized (this) {
            idToIndex.remove(indexId);
            idToRecycleTime.remove(indexId);
        }
        // Detach outside the monitor (delete() takes the table write lock). Idempotent and null-safe:
        // tolerates replaying an erase for an index/partition/table no longer present.
        info.delete();
        LOG.info("Replayed erase materialized index {} from recycle bin", indexId);
    }

    public synchronized Partition getPartition(long partitionId) {
        RecyclePartitionInfo partitionInfo = idToPartition.get(partitionId);
        if (partitionInfo != null) {
            return partitionInfo.getPartition();
        }
        return null;
    }

    public synchronized PhysicalPartition getPhysicalPartition(long physicalPartitionId) {
        Long partitionId = physicalPartitionIdToPartitionId.get(physicalPartitionId);
        if (partitionId == null) {
            return null;
        }
        RecyclePartitionInfo partitionInfo = idToPartition.get(partitionId);
        return partitionInfo != null ? partitionInfo.getPartition().getSubPartition(physicalPartitionId) : null;
    }

    public synchronized short getPartitionReplicationNum(long partitionId) {
        RecyclePartitionInfo partitionInfo = idToPartition.get(partitionId);
        if (partitionInfo != null) {
            return partitionInfo.getReplicationNum();
        }
        return (short) -1;
    }

    public synchronized Range<PartitionKey> getPartitionRange(long partitionId) {
        RecyclePartitionInfo partitionInfo = idToPartition.get(partitionId);
        return partitionInfo != null ? partitionInfo.getRange() : null;
    }

    public synchronized DataProperty getPartitionDataProperty(long partitionId) {
        RecyclePartitionInfo partitionInfo = idToPartition.get(partitionId);
        if (partitionInfo != null) {
            return partitionInfo.getDataProperty();
        }
        return null;
    }

    public synchronized List<Partition> getPartitions(long tableId) {
        return idToPartition.values().stream()
                .filter(v -> (v.getTableId() == tableId))
                .map(RecyclePartitionInfo::getPartition)
                .collect(Collectors.toList());
    }

    public synchronized List<PhysicalPartition> getPhysicalPartitions(long tableId) {
        return idToPartition.values().stream()
                .filter(v -> (v.getTableId() == tableId))
                .map(RecyclePartitionInfo::getPartition)
                .flatMap(p -> p.getSubPartitions().stream())
                .collect(Collectors.toList());
    }

    private synchronized boolean checkValidDeletionByClusterSnapshot(long id) {
        if (RunMode.isSharedNothingMode()) {
            return true;
        }
        Long originalRecycleTime = idToRecycleTime.get(id);
        if (originalRecycleTime == null) {
            return true;
        }
        return GlobalStateMgr.getCurrentState().getClusterSnapshotMgr().isDeletionSafeToExecute(originalRecycleTime);
    }

    private synchronized long getAdjustedRecycleTimestamp(long dbId, long id) {
        RecycleTableInfo tableInfo = idToTableInfo.row(dbId).get(id);
        if (tableInfo != null && !tableInfo.isRecoverable()) {
            return 0;
        }

        RecyclePartitionInfo partitionInfo = idToPartition.get(id);
        if (partitionInfo != null && !partitionInfo.isRecoverable()) {
            if (partitionInfo.getRetentionPeriod() > 0) {
                // partition retention period is set, return the original recycle timestamp
                return idToRecycleTime.get(id);
            } else {
                return 0;
            }
        }

        RecycleDatabaseInfo databaseInfo = idToDatabase.get(id);
        if (databaseInfo != null && !databaseInfo.isRecoverable()) {
            return 0;
        }

        return idToRecycleTime.get(id);
    }

    /**
     * if we can erase this instance, we should check if anyone enable erase later.
     * Only used by main loop.
     */
    private synchronized boolean timeExpired(long dbId, long id, long currentTimeMs) {
        long latencyMs = currentTimeMs - getAdjustedRecycleTimestamp(dbId, id);
        long expireMs = max(Config.catalog_trash_expire_second * 1000L, Config.catalog_recycle_bin_erase_min_latency_ms);
        // customize expireMs for partition that need to be retained for a configurable period
        if (idToPartition.containsKey(id)) {
            RecyclePartitionInfo recyclePartitionInfo = idToPartition.get(id);
            if (recyclePartitionInfo.getRetentionPeriod() > 0) {
                // retain the partition alive for `tabletReservePeriod` seconds
                // while retention period is set, `catalog_trash_expire_second` will not take effect and the partition
                // is assumed to have been set un-recoverable (i.e. partition is not recoverable)
                expireMs = max(recyclePartitionInfo.getRetentionPeriod() * 1000, Config.catalog_recycle_bin_erase_min_latency_ms);
            }
        }
        if (enableEraseLater.contains(id)) {
            // if enableEraseLater is set, extend the timeout by LATE_RECYCLE_INTERVAL_SECONDS
            expireMs += LATE_RECYCLE_INTERVAL_SECONDS * 1000L;
        }
        return latencyMs > expireMs;
    }

    private synchronized boolean canEraseDatabase(RecycleDatabaseInfo databaseInfo, long currentTimeMs) {
        if (RunMode.isSharedDataMode() && GlobalStateMgr.getCurrentState().getClusterSnapshotMgr()
                            .isDbInClusterSnapshotInfo(databaseInfo.getDb().getId())) {
            return false;
        }
        if (!checkValidDeletionByClusterSnapshot(databaseInfo.getDb().getId())) {
            return false;
        }

        if (timeExpired(databaseInfo.getDb().getId(), databaseInfo.getDb().getId(), currentTimeMs)) {
            return true;
        }

        return false;
    }

    private synchronized boolean canEraseTable(RecycleTableInfo tableInfo, long currentTimeMs) {
        if (RunMode.isSharedDataMode() && GlobalStateMgr.getCurrentState().getClusterSnapshotMgr()
                            .isTableInClusterSnapshotInfo(tableInfo.getDbId(), tableInfo.getTable().getId())) {
            return false;
        }

        if (!checkValidDeletionByClusterSnapshot(tableInfo.getTable().getId())) {
            return false;
        }

        if (timeExpired(tableInfo.getDbId(), tableInfo.getTable().getId(), currentTimeMs)) {
            return true;
        }

        // database is force dropped, the table can not be recovered, erase it.
        if (GlobalStateMgr.getCurrentState().getLocalMetastore().getDbIncludeRecycleBin(tableInfo.getDbId()) == null) {
            return true;
        }
        return false;
    }

    private synchronized boolean canErasePartition(RecyclePartitionInfo partitionInfo, long currentTimeMs) {
        if (RunMode.isSharedDataMode() && GlobalStateMgr.getCurrentState().getClusterSnapshotMgr()
                            .isPartitionInClusterSnapshotInfo(partitionInfo.getDbId(),
                                    partitionInfo.getTableId(), partitionInfo.getPartition().getId())) {
            return false;
        }

        if (!checkValidDeletionByClusterSnapshot(partitionInfo.getPartition().getId())) {
            return false;
        }

        if (timeExpired(partitionInfo.getDbId(), partitionInfo.getPartition().getId(), currentTimeMs)) {
            return true;
        }

        // database is force dropped, the partition can not be recovered, erase it.
        Database database = GlobalStateMgr.getCurrentState().getLocalMetastore().getDbIncludeRecycleBin(partitionInfo.getDbId());
        if (database == null) {
            return true;
        }

        // table is force dropped, the partition can not be recovered, erase it.
        if (GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTableIncludeRecycleBin(database, partitionInfo.getTableId()) == null) {
            return true;
        }

        return false;
    }

    /**
     * make sure there are still some time before the subject is erased
     */
    public synchronized boolean ensureEraseLater(long dbId, long id, long currentTimeMs) {
        // 1. not in idToRecycleTime, maybe already erased, sorry it's too late!
        if (!idToRecycleTime.containsKey(id)) {
            return false;
        }
        // 2. will expire after quite a long time, don't worry
        long latency = currentTimeMs - getAdjustedRecycleTimestamp(dbId, id);
        if (latency < (Config.catalog_trash_expire_second - LATE_RECYCLE_INTERVAL_SECONDS) * 1000L) {
            return true;
        }
        // 3. check valid by cluster snapshot
        if (!checkValidDeletionByClusterSnapshot(id)) {
            return true;
        } 
        // 4. already expired, sorry.
        if (latency > Config.catalog_trash_expire_second * 1000L) {
            return false;
        }
        enableEraseLater.add(id);
        return true;
    }

    protected synchronized void eraseDatabase(long currentTimeMs) {
        Iterator<Map.Entry<Long, RecycleDatabaseInfo>> dbIter = idToDatabase.entrySet().iterator();
        int currentEraseOpCnt = 0;
        while (dbIter.hasNext()) {
            Map.Entry<Long, RecycleDatabaseInfo> entry = dbIter.next();
            RecycleDatabaseInfo dbInfo = entry.getValue();
            Database db = dbInfo.getDb();
            // db erase should be control by cluster snapshot backup if it is avaliable
            // to prevent the incorrect deletion by the StarMgrMetaSyncer
            if (canEraseDatabase(dbInfo, currentTimeMs)) {
                GlobalStateMgr.getCurrentState().getEditLog().logEraseDb(db.getId(), wal -> {
                    // erase db
                    dbIter.remove();
                    removeRecycleMarkers(entry.getKey());
                    GlobalStateMgr.getCurrentState().getLocalMetastore().onEraseDatabase(db.getId());
                });
                LOG.info("erase db[{}-{}] finished", db.getId(), db.getOriginName());
                currentEraseOpCnt++;
                if (currentEraseOpCnt >= Config.catalog_recycle_bin_erase_max_operations_per_cycle) {
                    break;
                }
            }
        }
    }

    private synchronized void eraseDatabaseWithSameName(String dbName) {
        Iterator<Map.Entry<Long, RecycleDatabaseInfo>> iterator = idToDatabase.entrySet().iterator();
        while (iterator.hasNext()) {
            Map.Entry<Long, RecycleDatabaseInfo> entry = iterator.next();
            RecycleDatabaseInfo dbInfo = entry.getValue();
            Database db = dbInfo.getDb();
            if (db.getFullName().equals(dbName)) {
                iterator.remove();
                removeRecycleMarkers(entry.getKey());

                GlobalStateMgr.getCurrentState().getLocalMetastore().onEraseDatabase(db.getId());
                LOG.info("erase database[{}-{}], because db with the same name db is recycled", db.getId(), dbName);
            }
        }
    }

    public synchronized void replayEraseDatabase(long dbId) {
        idToDatabase.remove(dbId);
        idToRecycleTime.remove(dbId);

        GlobalStateMgr.getCurrentState().getLocalMetastore().onEraseDatabase(dbId);
        LOG.info("replay erase db[{}] finished", dbId);
    }

    synchronized List<RecycleTableInfo> pickTablesToErase(long currentTimeMs) {
        List<RecycleTableInfo> l1 = Lists.newArrayList(); // Tables that support retry on delete failure
        List<RecycleTableInfo> l2 = Lists.newArrayList(); // Tables that don't support retry on delete failure
        outerLoop:
        for (Map<Long, RecycleTableInfo> tableEntry : idToTableInfo.rowMap().values()) {
            for (Map.Entry<Long, RecycleTableInfo> entry : tableEntry.entrySet()) {
                RecycleTableInfo tableInfo = entry.getValue();
                if (!canEraseTable(tableInfo, currentTimeMs)) {
                    continue;
                }
                if (tableInfo.table.isDeleteRetryable()) {
                    l1.add(tableInfo);
                } else {
                    l2.add(tableInfo);
                }
                if (l1.size()  + l2.size() >= Config.catalog_recycle_bin_erase_max_operations_per_cycle) {
                    break outerLoop;
                }
            }
        }
        if (!l1.isEmpty()) {
            List<RecycleTableInfo> tableInfos = l1.stream()
                    .filter(RecycleTableInfo::isRecoverable)
                    .toList();
            if (!tableInfos.isEmpty()) {
                List<Long> tableIds = tableInfos.stream()
                        .map(info -> info.getTable().getId())
                        .collect(Collectors.toList());
                GlobalStateMgr.getCurrentState().getEditLog().logDisableTableRecovery(tableIds, wal -> {
                    for (RecycleTableInfo info : tableInfos) {
                        info.setRecoverable(false);
                    }
                });
                LOG.info("Finished log disable table recovery of tables: {}", StringUtils.join(tableIds, ","));
            }
        }
        if (!l2.isEmpty()) {
            List<Long> tableIds = l2.stream().map(i -> i.getTable().getId()).collect(Collectors.toList());
            logAddApplyEraseTables(tableIds);
        }
        return ListUtils.union(l1, l2);
    }

    private void disableTableRecovery(List<Long> tableIds) {
        for (Long tableId : tableIds) {
            RecycleTableInfo info = idToTableInfo.column(tableId).values().stream().findFirst().orElse(null);
            if (info != null) {
                info.setRecoverable(false);
            }
        }
    }

    private void disablePartitionRecovery(long partitionId) {
        RecyclePartitionInfo info = idToPartition.get(partitionId);
        if (info != null) {
            info.setRecoverable(false);
        }
    }

    void logAddApplyEraseTables(List<Long> tableIds) {
        if (tableIds.isEmpty()) {
            return;
        }
        GlobalStateMgr.getCurrentState().getEditLog().logEraseMultiTables(tableIds, wal -> {
            removeTableFromRecycleBin(tableIds);
        });
        LOG.info("Finished log erase tables: {}", StringUtils.join(tableIds, ","));
    }

    synchronized List<RecycleTableInfo> removeTableFromRecycleBin(List<Long> tableIds) {
        List<RecycleTableInfo> removedTableInfos = Lists.newArrayListWithCapacity(tableIds.size());
        for (Long tableId : tableIds) {
            Map<Long, RecycleTableInfo> column = idToTableInfo.column(tableId);
            // For different TableIds, there must be only a unique DbId
            Long dbId = column.keySet().stream().findFirst().orElse(null);
            if (dbId == null) {
                continue;
            }
            RecycleTableInfo tableInfo = idToTableInfo.remove(dbId, tableId);
            if (tableInfo != null) {
                removedTableInfos.add(tableInfo);
                // A temporary table is not among the names, and may share its name with a table that is.
                if (nameToTableInfo.get(dbId, tableInfo.table.getName()) == tableInfo) {
                    nameToTableInfo.remove(dbId, tableInfo.table.getName());
                }
            }
            removeRecycleMarkers(tableId);
            // Clean up any table-deletion partitions that were converted from this table.
            // We derive the partition list from the table object itself rather than relying
            // solely on the in-memory lakeTableToPartitions map, because lakeTableToPartitions
            // is not persisted in checkpoint images. A FE that loads a checkpoint taken during
            // the partition conversion window would have these partitions in idToPartition but
            // no lakeTableToPartitions entry, leading to orphaned partition entries on replay.
            lakeTableToPartitions.remove(tableId);
            if (tableInfo != null && tableInfo.getTable() instanceof OlapTable) {
                OlapTable olapTable = (OlapTable) tableInfo.getTable();
                if (olapTable.isCloudNativeTableOrMaterializedView()) {
                    for (Partition partition : olapTable.getAllPartitions()) {
                        long partitionId = partition.getId();
                        RecyclePartitionInfo partitionInfo = removePartitionFromRecycleBinInternal(partitionId);
                        if (partitionInfo != null) {
                            asyncDeleteForPartitions.remove(partitionInfo);
                        }
                        removeRecycleMarkers(partitionId);
                    }
                }
            }
        }
        return removedTableInfos;
    }

    private synchronized void setNextEraseMinTime(long id, long eraseTime) {
        long expireTime = max(Config.catalog_trash_expire_second * 1000L, Config.catalog_recycle_bin_erase_min_latency_ms);
        idToRecycleTime.replace(id, eraseTime - expireTime);
    }

    /**
     * Add Lake Table's partitions to idToPartition for deletion by erasePartition().
     * This converts table deletion to partition-level deletion, reusing the same deletion logic.
     *
     * @param tableInfo the table info to process
     * @return true if partitions were added, false if table has no partitions
     */
    private boolean addLakeTablePartitionsToRecycleBin(RecycleTableInfo tableInfo) {
        OlapTable table = (OlapTable) tableInfo.getTable();
        long dbId = tableInfo.getDbId();
        long tableId = table.getId();

        // Remove table bindings (storage volume, etc.) at the start of deletion process.
        // This is consistent with the original LakeTableHelper.deleteTableFromRecycleBin behavior.
        // Note: removeTableBinds() is idempotent, so it's safe to call again after FE restart.
        table.removeTableBinds(false);

        // Inherit the table's recycle time for partitions to preserve ClusterSnapshot safety checks.
        // Using the table's original recycle time ensures that if a new cluster snapshot is created
        // between the table-level check and the partition-level deletion, the partition deletion
        // will be correctly blocked by checkValidDeletionByClusterSnapshot().
        // Since this method is only called after canEraseTable() confirms the table has expired,
        // the partitions will also pass the timeExpired() check with the table's recycle time.
        Long tableRecycleTime = idToRecycleTime.get(tableId);
        long partitionRecycleTime = (tableRecycleTime != null) ? tableRecycleTime : 0L;

        Set<Long> partitionIds = Sets.newHashSet();
        for (Partition partition : table.getAllPartitions()) {
            long partitionId = partition.getId();

            // After FE restart, lakeTableToPartitions is lost (in-memory only), so this method
            // may be called again for the same table. Skip partitions that are already in the
            // recycle bin (from a previous run before restart or checkpoint recovery) to ensure
            // idempotency and avoid resetting their async deletion state.
            if (idToPartition.containsKey(partitionId)) {
                partitionIds.add(partitionId);
                continue;
            }

            // Reuse the table's buildRecyclePartitionInfo to avoid code duplication
            RecyclePartitionInfo recyclePartitionInfo = table.buildRecyclePartitionInfo(dbId, partition);
            // Mark as not recoverable since the table is being erased
            recyclePartitionInfo.setRecoverable(false);
            // Mark this partition as coming from table deletion (also forces directory removal)
            recyclePartitionInfo.setFromTableDeletion(true);

            // Add via helper to keep recycle-bin indexes (physicalPartitionIdToPartitionId) consistent
            putPartitionToRecycleBin(recyclePartitionInfo);
            // Use the table's recycle time to maintain consistency with ClusterSnapshot safety checks
            idToRecycleTime.put(partitionId, partitionRecycleTime);
            partitionIds.add(partitionId);
        }

        if (partitionIds.isEmpty()) {
            return false;
        }

        // Track the relationship between table and partitions
        lakeTableToPartitions.put(tableId, partitionIds);
        LOG.debug("Added {} partitions from Lake table '{}' (tableId: {}) to recycle bin for deletion",
                partitionIds.size(), table.getName(), tableId);
        return true;
    }

    /**
     * Check if all partitions of a Lake Table have been deleted.
     *
     * @param tableId the table id to check
     * @return true if all partitions are deleted, false otherwise
     */
    private boolean areLakeTablePartitionsDeleted(long tableId) {
        Set<Long> partitionIds = lakeTableToPartitions.get(tableId);
        if (partitionIds == null || partitionIds.isEmpty()) {
            return true;
        }
        // Check if any partition is still in idToPartition
        for (Long partitionId : partitionIds) {
            if (idToPartition.containsKey(partitionId)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Clean up Lake Table resources after all its partitions have been deleted.
     *
     * @param info the table info to clean up
     */
    private void cleanupLakeTableAfterPartitionsDeletion(RecycleTableInfo info) {
        long tableId = info.getTable().getId();
        lakeTableToPartitions.remove(tableId);
        // Clean up table-level resources.
        // Note: removeTableBinds() was already called in addLakeTablePartitionsToRecycleBin().
        OlapTable table = (OlapTable) info.getTable();
        table.removeTabletsFromInvertedIndex();
        GlobalStateMgr.getCurrentState().getWarehouseMgr().removeTableWarehouseInfo(tableId);
        LOG.debug("All partitions of Lake table '{}' (tableId: {}) have been deleted, cleaned up table resources",
                table.getName(), tableId);
    }

    @VisibleForTesting
    synchronized void eraseTable(long currentTimeMs) {
        List<RecycleTableInfo> tableToErase = pickTablesToErase(currentTimeMs);
        if (tableToErase.isEmpty()) {
            return;
        }

        List<Long> finishedTables = Lists.newArrayList();
        for (RecycleTableInfo info : tableToErase) {
            // For non-retry-able tables (such as tables in shared-nothing mode), skip async deletion to prevent memory leak
            if (!info.table.isDeleteRetryable()) {
                // These tables are already removed from idToTableInfo in pickTablesToErase,
                // So directly call deleteFromRecycleBin synchronously
                info.table.deleteFromRecycleBin(info.dbId, false);
                continue;
            }

            // Use async deletion with tracking for lake(cloud-native) tables
            Preconditions.checkState(!info.isRecoverable() && info.table.isCloudNativeTableOrMaterializedView());
            long tableId = info.table.getId();

            // For lake table, we will convert it to partition-level deletion
            // First, we should check if all of table's partitions have already been added to idToPartition
            if (!lakeTableToPartitions.containsKey(tableId)) {
                // First time processing this table, add its partitions to idToPartition
                if (!addLakeTablePartitionsToRecycleBin(info)) {
                    // No partitions, table is ready to be erased
                    cleanupLakeTableAfterPartitionsDeletion(info);
                    finishedTables.add(tableId);
                    continue;
                }
                // Partitions added, will be processed by erasePartition() in next cycle
                continue;
            }

            // Check if all partitions have been deleted by erasePartition()
            if (areLakeTablePartitionsDeleted(tableId)) {
                cleanupLakeTableAfterPartitionsDeletion(info);
                finishedTables.add(tableId);
            }
            // If partitions are still being deleted, do nothing and wait for next cycle
        }

        logAddApplyEraseTables(finishedTables);
    }

    public synchronized void replayDisablePartitionRecovery(long partitionId) {
        disablePartitionRecovery(partitionId);
        LOG.info("Finished replay disable partition recovery. partitionId: {}", partitionId);
    }

    public synchronized void replayDisableTableRecovery(List<Long> tableIds) {
        disableTableRecovery(tableIds);
        LOG.info("Finished replay disable table recovery. table id list: {}", StringUtils.join(tableIds, ","));
    }

    public synchronized void replayEraseTable(List<Long> tableIds) {
        List<RecycleTableInfo> removedTableInfos = removeTableFromRecycleBin(tableIds);
        for (RecycleTableInfo info : removedTableInfos) {
            info.table.deleteFromRecycleBin(info.dbId, true);
        }
        LOG.info("Finished replay erase tables. table id list: {}", StringUtils.join(tableIds, ","));
    }

    /**
     * Erase the partitions whose retention has expired and whose data has been deleted.
     * <p>
     * By default every erased partition is journaled by its own blocking write while the recycle bin monitor
     * is held, so one pass holds the monitor for (journal commit latency x partitions erased). Everything
     * that needs the monitor meanwhile waits behind it, notably {@link #recyclePartition}, which INSERT
     * OVERWRITE and materialized view refresh call while holding a database lock.
     * <p>
     * With {@link Config#enable_catalog_recycle_bin_batch_erase_partition} the pass only picks the partitions
     * under the monitor. They are then journaled as one batch with the monitor released, and the monitor is
     * taken again briefly to drop the committed ones from memory. The order is still journal first, memory
     * second, and the journal entries are the same as in the default mode. A picked partition stays in the
     * recycle bin, with its finished delete task, until its entry commits; if the journal write fails, the
     * next pass picks it again without deleting its data a second time. While the monitor is released the
     * picked partitions are tracked in {@link #erasingPartitionIds}, so that {@link #recoverPartition} cannot
     * bring back a partition whose erase log is already queued.
     */
    protected void erasePartition(long currentTimeMs) {
        if (!Config.enable_catalog_recycle_bin_batch_erase_partition) {
            erasePartitionInternal(currentTimeMs, null);
            return;
        }

        Map<Long, RecyclePartitionInfo> pendingErase = Maps.newLinkedHashMap();
        erasePartitionInternal(currentTimeMs, pendingErase);
        if (pendingErase.isEmpty()) {
            return;
        }
        try {
            GlobalStateMgr.getCurrentState().getEditLog().logErasePartitions(
                    Lists.newArrayList(pendingErase.keySet()),
                    wal -> removeErasedPartitions((List<?>) wal, pendingErase));
        } finally {
            synchronized (this) {
                erasingPartitionIds.removeAll(pendingErase.keySet());
            }
        }
    }

    /**
     * Drop the partitions whose erase has been journaled by {@link #erasePartition} in batch mode.
     *
     * @param committedPartitionIds ids of the partitions whose erase log committed
     * @param pendingErase          the partitions picked by the pass, by id
     */
    private synchronized void removeErasedPartitions(List<?> committedPartitionIds,
                                                     Map<Long, RecyclePartitionInfo> pendingErase) {
        for (Object committedPartitionId : committedPartitionIds) {
            long partitionId = (Long) committedPartitionId;
            RecyclePartitionInfo partitionInfo = pendingErase.get(partitionId);
            removePartitionFromRecycleBinInternal(partitionId);
            asyncDeleteForPartitions.remove(partitionInfo);
            removeRecycleMarkers(partitionId);
            LOG.info("Removed partition '{}' from recycle bin. dbId: {} tableId: {} partitionId: {}",
                    partitionInfo.getPartition().getName(), partitionInfo.getDbId(), partitionInfo.getTableId(),
                    partitionId);
        }
    }

    /**
     * One pass over the recycled partitions.
     *
     * @param pendingErase null to journal and remove each erased partition inside the loop. Otherwise the
     *                     erased partitions that need an erase log are left in the recycle bin, added to
     *                     {@link #erasingPartitionIds} and collected here, by id, for the caller to journal
     *                     and remove.
     */
    private synchronized void erasePartitionInternal(long currentTimeMs,
                                                     @Nullable Map<Long, RecyclePartitionInfo> pendingErase) {
        Iterator<Map.Entry<Long, RecyclePartitionInfo>> iterator = idToPartition.entrySet().iterator();
        int currentEraseOpCnt = 0;
        while (iterator.hasNext()) {
            Map.Entry<Long, RecyclePartitionInfo> entry = iterator.next();
            RecyclePartitionInfo partitionInfo = entry.getValue();
            Partition partition = partitionInfo.getPartition();

            long partitionId = entry.getKey();
            if (!canErasePartition(partitionInfo, currentTimeMs)) {
                continue;
            }

            boolean finished = false;
            CompletableFuture<Boolean> future = asyncDeleteForPartitions.get(partitionInfo);
            if (future == null) {
                asyncDeleteForPartitions.put(partitionInfo,
                        CompletableFuture.supplyAsync(partitionInfo::delete, getAsyncRemovePartitionExecutor()));
            } else if (future.isDone()) {
                try {
                    finished = future.get();
                } catch (Exception e) {
                    finished = false;
                    LOG.warn("erase partition failed in Recycle Bin, DB id: {}, table id: {}, partition name: " +
                             "{}, partition id: {}, error message: {}", partitionInfo.getDbId(), partitionInfo.getTableId(),
                             partitionInfo.getPartition().getName(), partitionInfo.getPartition().getId(), e.getMessage());
                }

                if (!finished) {
                    // finish with error, re-submit in next round
                    asyncDeleteForPartitions.remove(partitionInfo);
                }
            }

            if (finished) {
                // Check if this partition comes from table deletion
                if (partitionInfo.isFromTableDeletion()) {
                    // Partition from table deletion: don't log individual partition erase
                    // The table's edit log will be recorded when all partitions are deleted
                    removePartitionFromRecycleBinInternal(iterator, partitionInfo);
                    asyncDeleteForPartitions.remove(partitionInfo);
                    removeRecycleMarkers(partitionId);
                    LOG.info("Removed partition '{}' related to table deletion from recycle bin."
                                    + " dbId: {} tableId: {} partitionId: {}",
                            partition.getName(), partitionInfo.getDbId(), partitionInfo.getTableId(), partitionId);
                } else if (pendingErase != null) {
                    // Normal partition deletion, batch mode: the caller journals and removes it.
                    pendingErase.put(partitionId, partitionInfo);
                    erasingPartitionIds.add(partitionId);
                } else {
                    // Normal partition deletion: log individual partition erase
                    GlobalStateMgr.getCurrentState().getEditLog().logErasePartition(partitionId, wal -> {
                        removePartitionFromRecycleBinInternal(iterator, partitionInfo);
                        asyncDeleteForPartitions.remove(partitionInfo);
                        removeRecycleMarkers(partitionId);
                    });
                    LOG.info("Removed partition '{}' from recycle bin. dbId: {} tableId: {} partitionId: {}",
                            partition.getName(), partitionInfo.getDbId(), partitionInfo.getTableId(), partitionId);
                }

                currentEraseOpCnt++;
                if (currentEraseOpCnt >= Config.catalog_recycle_bin_erase_max_operations_per_cycle) {
                    break;
                }
            } else if (asyncDeleteForPartitions.get(partitionInfo) == null) {
                // Task failed, schedule retry
                Preconditions.checkState(!partitionInfo.isRecoverable());
                setNextEraseMinTime(
                        partitionId, System.currentTimeMillis() +
                            Config.catalog_recycle_bin_erase_fail_retry_interval_ms);
            }
        } // end for partitions
    }

    /**
     * Marks all existing same-name partitions (matching {@code dbId}, {@code tableId}, and
     * {@code partitionName}) as non-recoverable when a new partition with the same name is
     * recycled.
     *
     * <p>Two invariants are maintained:
     * <ol>
     *   <li><b>All matches are processed</b> — every existing same-name partition is visited so
     *       that none remains recoverable (there is intentionally no early-exit {@code break}).
     *   <li><b>Retention clock is never reset for already-non-recoverable partitions</b> — only
     *       transitions from recoverable→non-recoverable update {@code idToRecycleTime}.
     *       Skipping non-recoverable partitions preserves their original retention deadline,
     *       preventing them from becoming permanently stuck in the recycle bin when a
     *       same-name partition is added within the retention window.
     * </ol>
     */
    private synchronized void disableRecoverPartitionWithSameName(long dbId, long tableId, String partitionName) {
        for (Map.Entry<Long, RecyclePartitionInfo> entry : idToPartition.entrySet()) {
            RecyclePartitionInfo partitionInfo = entry.getValue();
            if (partitionInfo.getDbId() != dbId || partitionInfo.getTableId() != tableId ||
                    !partitionInfo.getPartition().getName().equalsIgnoreCase(partitionName)) {
                continue;
            }
            if (partitionInfo.isRecoverable()) {
                partitionInfo.setRecoverable(false);
                idToRecycleTime.replace(partitionInfo.getPartition().getId(), System.currentTimeMillis());
            }
        }
    }

    public synchronized void replayErasePartition(long partitionId) {
        RecyclePartitionInfo partitionInfo = removePartitionFromRecycleBinInternal(partitionId);
        idToRecycleTime.remove(partitionId);

        Partition partition = partitionInfo.getPartition();
        if (!isCheckpointThread()) {
            GlobalStateMgr.getCurrentState().getLocalMetastore().onErasePartition(partition);
        }

        LOG.info("replay erase partition[{}-{}] finished", partitionId, partition.getName());
    }

    public synchronized Database recoverDatabase(String dbName) throws DdlException {
        RecycleDatabaseInfo dbInfo = null;
        Iterator<Map.Entry<Long, RecycleDatabaseInfo>> iterator = idToDatabase.entrySet().iterator();
        while (iterator.hasNext()) {
            Map.Entry<Long, RecycleDatabaseInfo> entry = iterator.next();
            if (dbName.equals(entry.getValue().getDb().getFullName())) {
                dbInfo = entry.getValue();
                break;
            }
        }

        if (dbInfo == null) {
            ErrorReport.reportDdlException(ErrorCode.ERR_BAD_DB_ERROR, dbName);
        }

        Database db = dbInfo.getDb();
        for (RecycleTableInfo tableInfo : idToTableInfo.row(db.getId()).values()) {
            if (tableInfo.getDbId() == db.getId() && dbInfo.getTableNames().contains(tableInfo.getTable().getName())
                    && tableInfo.isRecoverable()) {
                warnIfRecoveringNonNormalTable(db, tableInfo.getTable());
            }
        }
        // 1. recover all tables in this db
        recoverAllTables(dbInfo);

        // 2. remove db from idToDatabase and idToRecycleTime
        idToDatabase.remove(db.getId());
        removeRecycleMarkers(db.getId());

        return db;
    }

    public synchronized Database replayRecoverDatabase(long dbId) {
        RecycleDatabaseInfo dbInfo = idToDatabase.get(dbId);

        try {
            recoverAllTables(dbInfo);
        } catch (DdlException e) {
            // should not happend
            LOG.error("failed replay recover database: {}", dbId, e);
        }

        idToDatabase.remove(dbId);
        idToRecycleTime.remove(dbId);

        return dbInfo.getDb();
    }

    private void recoverAllTables(RecycleDatabaseInfo dbInfo) throws DdlException {
        if (dbInfo == null) {
            ErrorReport.reportDdlException(ErrorCode.ERR_NO_DB_ERROR);
        }
        Database db = dbInfo.getDb();
        Set<String> tableNames = Sets.newHashSet(dbInfo.getTableNames());
        long dbId = db.getId();
        Iterator<Map.Entry<Long, RecycleTableInfo>> iterator = idToTableInfo.row(dbId).entrySet().iterator();
        while (iterator.hasNext()) {
            Map.Entry<Long, RecycleTableInfo> entry = iterator.next();
            RecycleTableInfo tableInfo = entry.getValue();
            if (tableInfo.getDbId() != dbId || !tableNames.contains(tableInfo.getTable().getName())) {
                continue;
            }
            if (!tableInfo.isRecoverable()) {
                LOG.info("Table '{}' of id {} is not recoverable", tableInfo.getTable().getName(),
                        tableInfo.table.getId());
                continue;
            }

            Table table = tableInfo.getTable();
            db.registerTableUnlocked(table);
            LOG.info("Recovered table '{}' to database '{}'. tableId: {} dbId: {}", table.getName(),
                    db.getOriginName(), table.getId(), dbId);
            iterator.remove();
            nameToTableInfo.remove(dbId, table.getName());
            removeRecycleMarkers(table.getId());
            tableNames.remove(table.getName());
        }

        if (!tableNames.isEmpty()) {
            throw new DdlException(String.format(
                    "Unable to recover database '%s' because some tables have been deleted: %s",
                    db.getOriginName(), StringUtils.join(tableNames, ",")));
        }
    }

    private static void warnIfRecoveringNonNormalTable(Database db, Table table) {
        if (table.isNativeTableOrMaterializedView()) {
            OlapTable.OlapTableState state = ((OlapTable) table).getState();
            if (state != OlapTable.OlapTableState.NORMAL) {
                LOG.warn("Attempting to recover native table {}.{} (dbId={}, tableId={}) in state {}; "
                                + "unfinished alter/reshard metadata is not repaired and may leave version publication "
                                + "or subsequent DDL blocked.",
                        db.getFullName(), table.getName(), db.getId(), table.getId(), state);
            }
        }
    }

    public synchronized boolean recoverTable(Database db, String tableName) {
        // make sure to get db lock
        long dbId = db.getId();
        Map<String, RecycleTableInfo> nameToTableInfoDbLevel = nameToTableInfo.row(dbId);
        RecycleTableInfo recycleTableInfo = nameToTableInfoDbLevel.get(tableName);
        if (recycleTableInfo == null || !recycleTableInfo.isRecoverable()) {
            return false;
        }

        Table table = recycleTableInfo.getTable();
        warnIfRecoveringNonNormalTable(db, table);

        // log
        RecoverInfo recoverInfo = new RecoverInfo(dbId, table.getId(), -1L);
        GlobalStateMgr.getCurrentState().getEditLog().logRecoverTable(recoverInfo, wal -> {
            db.registerTableUnlocked(table);
            if (table instanceof OlapTable olapTable) {
                olapTable.resolveSyncMvDefinitions();
            }
            nameToTableInfoDbLevel.remove(tableName);
            idToTableInfo.row(dbId).remove(table.getId());
            removeRecycleMarkers(table.getId());
        });
        LOG.info("recover db[{}] with table[{}]: {}", dbId, table.getId(), table.getName());
        return true;
    }

    public synchronized void replayRecoverTable(Database db, long tableId) {
        // make sure to get db write lock
        long dbId = db.getId();
        Map<Long, RecycleTableInfo> idToTableInfoDbLevel = idToTableInfo.row(dbId);
        RecycleTableInfo tableInfo = idToTableInfoDbLevel.get(tableId);
        Preconditions.checkState(tableInfo.getDbId() == db.getId());
        Table table = tableInfo.getTable();
        db.registerTableUnlocked(table);
        if (table instanceof OlapTable olapTable) {
            olapTable.resolveSyncMvDefinitions();
        }
        nameToTableInfo.row(dbId).remove(table.getName());
        idToTableInfoDbLevel.remove(tableId);
        idToRecycleTime.remove(tableInfo.getTable().getId());
        LOG.info("replay recover table[{}-{}] finished", tableId, tableInfo.getTable().getName());
    }

    public synchronized void recoverPartition(long dbId, OlapTable table, String partitionName) throws DdlException {
        // make sure to get db write lock
        RecyclePartitionInfo recoverPartitionInfo = null;

        for (Map.Entry<Long, RecyclePartitionInfo> entry : idToPartition.entrySet()) {
            RecyclePartitionInfo partitionInfo = entry.getValue();

            if (partitionInfo.getTableId() != table.getId()) {
                continue;
            }

            if (!partitionInfo.getPartition().getName().equalsIgnoreCase(partitionName)) {
                continue;
            }

            if (!partitionInfo.isRecoverable() || erasingPartitionIds.contains(entry.getKey())) {
                LOG.info("Found a partition named '{}', but it cannot be recovered", partitionName);
                continue;
            }

            recoverPartitionInfo = partitionInfo;
            break;
        }

        if (recoverPartitionInfo == null) {
            throw new DdlException(String.format("No partition named '%s' in recycle bin that belongs to table '%s'",
                    partitionName, table.getName()));
        }

        // check recoverable
        recoverPartitionInfo.checkRecoverable(table);

        long partitionId = recoverPartitionInfo.getPartition().getId();
        // log
        RecoverInfo recoverInfo = new RecoverInfo(dbId, table.getId(), partitionId);
        final RecyclePartitionInfo finalRecoverPartitionInfo = recoverPartitionInfo;
        GlobalStateMgr.getCurrentState().getEditLog().logRecoverPartition(recoverInfo, wal -> {
            finalRecoverPartitionInfo.recover(table);
            // remove from recycle bin
            removePartitionFromRecycleBinInternal(partitionId);
            removeRecycleMarkers(partitionId);
        });
        LOG.info("Recovered partition '{}' of table '{}'. dbId={} tableId={} partitionId={}", partitionName,
                table.getName(), dbId, table.getId(), partitionId);
    }

    // The caller should keep db write lock
    public synchronized void replayRecoverPartition(OlapTable table, long partitionId) {
        Iterator<Map.Entry<Long, RecyclePartitionInfo>> iterator = idToPartition.entrySet().iterator();
        while (iterator.hasNext()) {
            Map.Entry<Long, RecyclePartitionInfo> entry = iterator.next();
            RecyclePartitionInfo partitionInfo = entry.getValue();
            if (partitionInfo.getPartition().getId() != partitionId) {
                continue;
            }

            Preconditions.checkState(partitionInfo.getTableId() == table.getId());

            table.addPartition(partitionInfo.getPartition());
            RangePartitionInfo rangePartitionInfo = (RangePartitionInfo) table.getPartitionInfo();
            rangePartitionInfo.setRange(partitionId, false, partitionInfo.getRange());
            rangePartitionInfo.setDataProperty(partitionId, partitionInfo.getDataProperty());
            rangePartitionInfo.setReplicationNum(partitionId, partitionInfo.getReplicationNum());

            if (table.isCloudNativeTable()) {
                rangePartitionInfo.setDataCacheInfo(partitionId,
                        ((RecyclePartitionInfoV2) partitionInfo).getDataCacheInfo());
            }

            // Corner case: The user may have dropped the partition (non-force), then changed
            // the table's datacache.enable property while the partition was in the recycle bin.
            // When the partition is recovered (including replay), its DataCacheInfo should be
            // updated to match the table's current datacache.enable value.
            partitionInfo.syncDataCacheInfoWithTable(table, rangePartitionInfo, partitionId);

            removePartitionFromRecycleBinInternal(iterator, partitionInfo);
            idToRecycleTime.remove(partitionId);

            LOG.info("replay recover partition[{}-{}] finished", partitionId, partitionInfo.getPartition().getName());
            break;
        }
    }

    // no need to use synchronized.
    // only called when loading image
    public void addTabletToInvertedIndex() {
        // no need to handle idToDatabase. Database is already empty before being put here

        TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
        // idToTable
        for (RecycleTableInfo tableInfo : idToTableInfo.values()) {
            Table table = tableInfo.getTable();
            if (!table.isNativeTableOrMaterializedView()) {
                continue;
            }

            long dbId = tableInfo.getDbId();
            OlapTable olapTable = (OlapTable) table;
            long tableId = olapTable.getId();
            for (Partition partition : olapTable.getAllPartitions()) {
                long partitionId = partition.getId();
                DataProperty dataProperty = olapTable.getPartitionInfo().getDataProperty(partitionId);
                if (dataProperty == null) {
                    LOG.warn("can not find data property for table: {}, partitionId: {} ", table.getName(), partitionId);
                    continue;
                }
                TStorageMedium medium = dataProperty.getStorageMedium();
                for (PhysicalPartition physicalPartition : partition.getSubPartitions()) {
                    long physicalPartitionId = physicalPartition.getId();
                    for (MaterializedIndex index : physicalPartition.getAllMaterializedIndices(IndexExtState.ALL)) {
                        long indexId = index.getId();
                        TabletMeta tabletMeta = new TabletMeta(dbId, tableId, physicalPartitionId, indexId, medium,
                                table.isCloudNativeTable());
                        for (Tablet tablet : index.getTablets()) {
                            long tabletId = tablet.getId();
                            invertedIndex.addTablet(tabletId, tabletMeta);
                            if (table.isOlapTableOrMaterializedView()) {
                                for (Replica replica : ((LocalTablet) tablet).getImmutableReplicas()) {
                                    invertedIndex.addReplica(tabletId, replica);
                                }
                            }
                        }
                    } // end for indices
                }
            } // end for partitions
        }

        // idToPartition
        for (RecyclePartitionInfo partitionInfo : idToPartition.values()) {
            long dbId = partitionInfo.getDbId();
            long tableId = partitionInfo.getTableId();
            Partition partition = partitionInfo.getPartition();
            long partitionId = partition.getId();

            // we need to get olap table to get schema hash info
            // first find it in globalStateMgr. if not found, it should be in recycle bin
            OlapTable olapTable = null;
            Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
            if (db == null) {
                // just log. db should be in recycle bin
                if (!idToDatabase.containsKey(dbId)) {
                    LOG.error("db[{}] is neither in globalStateMgr nor in recycle bin"
                                    + " when rebuilding inverted index from recycle bin, partition[{}]",
                            dbId, partitionId);
                    continue;
                }
            } else {
                olapTable = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), tableId);
            }

            if (olapTable == null) {
                if (!idToTableInfo.row(dbId).containsKey(tableId)) {
                    LOG.error("table[{}] is neither in globalStateMgr nor in recycle bin"
                                    + " when rebuilding inverted index from recycle bin, partition[{}]",
                            tableId, partitionId);
                    continue;
                }
                RecycleTableInfo tableInfo = idToTableInfo.row(dbId).get(tableId);
                olapTable = (OlapTable) tableInfo.getTable();
            }
            Preconditions.checkNotNull(olapTable);
            // storage medium should be got from RecyclePartitionInfo, not from olap table. because olap table
            // does not have this partition any more
            TStorageMedium medium = partitionInfo.getDataProperty().getStorageMedium();
            for (PhysicalPartition physicalPartition : partition.getSubPartitions()) {
                long physicalPartitionId = physicalPartition.getId();
                for (MaterializedIndex index : physicalPartition.getAllMaterializedIndices(IndexExtState.ALL)) {
                    long indexId = index.getId();
                    TabletMeta tabletMeta = new TabletMeta(dbId, tableId, physicalPartitionId, indexId, medium,
                            olapTable.isCloudNativeTable());
                    for (Tablet tablet : index.getTablets()) {
                        long tabletId = tablet.getId();
                        invertedIndex.addTablet(tabletId, tabletMeta);
                        if (olapTable.isOlapTableOrMaterializedView()) {
                            for (Replica replica : ((LocalTablet) tablet).getImmutableReplicas()) {
                                invertedIndex.addReplica(tabletId, replica);
                            }
                        }
                    }
                } // end for indices
            } // end for partitions
        }
        // Indexes parked by a reshard (idToIndex) stay installed on their live partition, so their
        // tablets are already registered by the partition walk above / the normal image load -- no
        // separate re-registration is needed here.
    }

    public void removeInvalidateReference() {
        // privilege object can be invalidated after gc
        GlobalStateMgr.getCurrentState().getAuthorizationMgr().removeInvalidObject();
    }

    private ExecutorService getAsyncRemovePartitionExecutor() {
        ExecutorService executor = asyncRemovePartitionExecutor;
        if (executor == null || executor.isShutdown()) {
            synchronized (this) {
                executor = asyncRemovePartitionExecutor;
                if (executor == null || executor.isShutdown()) {
                    executor = ThreadPoolManager.newDaemonFixedThreadPool(
                            Config.lake_remove_partition_thread_num, Integer.MAX_VALUE,
                            "lake-remove-partition-pool", true);
                    asyncRemovePartitionExecutor = executor;
                }
            }
        }
        return executor;
    }

    @Override
    protected void onStopped() {
        // Drain the async partition-delete pool to termination so isRunning (the gate's single
        // quiescence signal) is not cleared while a delete - a destructive external operation - is
        // still running; then null it for the lazy rebuild above. Drop the in-flight futures too:
        // the next leader re-drives erasure from its own durable recycle-bin state.
        ExecutorService executor = asyncRemovePartitionExecutor;
        if (executor != null) {
            shutdownNowAndAwaitTermination("CatalogRecycleBin.asyncRemovePartitionExecutor", executor);
            asyncRemovePartitionExecutor = null;
        }
        synchronized (this) {
            asyncDeleteForPartitions.clear();
        }
    }

    @Override
    protected void runAfterLeaseValid() {
        long currentTimeMs = System.currentTimeMillis();
        // Must follow the partition -> table -> db order for two reasons:
        // 1. Avoid dangling references: partition(table) should be erased before its parent table(db).
        // 2. Lake table deletion flow: eraseTable() converts table deletion into partition-level
        //    deletions (adding partitions to idToPartition), and erasePartition() processes them.
        //    On the next daemon cycle, erasePartition() runs first to delete the partitions,
        //    then eraseTable() checks completion and finalizes the table cleanup.
        try {
            erasePartition(currentTimeMs);
            // synchronized is unfair lock, sleep here allows other high-priority operations to obtain a lock
            Thread.sleep(100);
            eraseMaterializedIndex(currentTimeMs);
            Thread.sleep(100);
            eraseTable(currentTimeMs);
            Thread.sleep(100);
            eraseDatabase(currentTimeMs);
            removeInvalidateReference();
        } catch (InterruptedException e) {
            LOG.warn("Failed to execute runAfterCatalogReady", e);
        }
    }

    public synchronized List<List<String>> getCatalogRecycleBinInfo() {
        List<List<String>> tableInfos = Lists.newArrayList();
        for (Map<Long, RecycleTableInfo> tableEntry : idToTableInfo.rowMap().values()) {
            for (Map.Entry<Long, RecycleTableInfo> entry : tableEntry.entrySet()) {
                List<String> info = Lists.newArrayList();
                info.add("Table");
                RecycleTableInfo tableInfo = entry.getValue();
                Table table = tableInfo.getTable();
                info.add(table.getName());
                info.add(String.valueOf(tableInfo.getDbId()));
                info.add(String.valueOf(entry.getKey()));
                info.add("");
                info.add(Long.toString((idToRecycleTime.get(entry.getKey())) / 1000L));
                tableInfos.add(info);
            }
        }
        // sort by Name, DropTime
        tableInfos.sort((x, y) -> {
            int nameRet = x.get(1).compareTo(y.get(1));
            if (nameRet == 0) {
                return x.get(5).compareTo(y.get(5));
            } else {
                return nameRet;
            }
        });

        List<List<String>> partitionInfos = Lists.newArrayList();
        for (Map.Entry<Long, RecyclePartitionInfo> entry : idToPartition.entrySet()) {
            List<String> info = Lists.newArrayList();
            info.add("Partition");
            RecyclePartitionInfo partitionInfo = entry.getValue();
            Partition partition = partitionInfo.getPartition();
            info.add(partition.getName());
            info.add(String.valueOf(partitionInfo.getDbId()));
            info.add(String.valueOf(partitionInfo.getTableId()));
            info.add(String.valueOf(entry.getKey()));
            info.add(Long.toString((idToRecycleTime.get(entry.getKey())) / 1000L));
            partitionInfos.add(info);
        }
        // sort by Name, DropTime
        partitionInfos.sort((x, y) -> {
            int nameRet = x.get(1).compareTo(y.get(1));
            if (nameRet == 0) {
                return x.get(5).compareTo(y.get(5));
            } else {
                return nameRet;
            }
        });

        List<List<String>> dbInfos = Lists.newArrayList();
        for (Map.Entry<Long, RecycleDatabaseInfo> entry : idToDatabase.entrySet()) {
            List<String> info = Lists.newArrayList();
            info.add("Database");
            RecycleDatabaseInfo dbInfo = entry.getValue();
            Database db = dbInfo.getDb();
            info.add(db.getFullName());
            info.add(String.valueOf(entry.getKey()));
            info.add("");
            info.add("");
            info.add(Long.toString((idToRecycleTime.get(entry.getKey())) / 1000L));
            dbInfos.add(info);
        }
        // sort by Name, DropTime
        dbInfos.sort((x, y) -> {
            int nameRet = x.get(1).compareTo(y.get(1));
            if (nameRet == 0) {
                return x.get(5).compareTo(y.get(5));
            } else {
                return nameRet;
            }
        });

        return Stream.of(dbInfos, tableInfos, partitionInfos).flatMap(Collection::stream).collect(Collectors.toList());
    }

    public synchronized boolean isTabletInRecycleBin(TabletMeta tabletMeta) {
        return idToDatabase.containsKey(tabletMeta.getDbId()) ||
                idToTableInfo.containsColumn(tabletMeta.getTableId()) ||
                getPhysicalPartition(tabletMeta.getPhysicalPartitionId()) != null;
    }

    @VisibleForTesting
    synchronized boolean isContainedInidToRecycleTime(long id) {
        return idToRecycleTime.get(id) != null;
    }

    @VisibleForTesting
    synchronized boolean recyclePartitionInfoIsEmpty() {
        return idToPartition.isEmpty();
    }

    @VisibleForTesting
    public synchronized RecyclePartitionInfo getRecyclePartitionInfo(long id) {
        return idToPartition.get(id);
    }

    public synchronized int getRecycleDatabaseNum() {
        return idToDatabase.size();
    }

    public synchronized int getRecycleTableNum() {
        return idToTableInfo.size();
    }

    public synchronized int getRecyclePartitionNum() {
        return idToPartition.size();
    }

    @VisibleForTesting
    synchronized RecycleTableInfo getRecycleTableInfo(long id) {
        for (Map<Long, RecycleTableInfo> tableEntry : idToTableInfo.rowMap().values()) {
            if (tableEntry.get(id) != null) {
                return tableEntry.get(id);
            }
        }
        return null;
    }

    @VisibleForTesting
    synchronized RecycleDatabaseInfo getRecycleDatabaseInfo(long dbId) {
        return idToDatabase.get(dbId);
    }

    @VisibleForTesting
    synchronized RecycleMaterializedIndexInfo getRecycleMaterializedIndexInfo(long indexId) {
        return idToIndex.get(indexId);
    }

    @VisibleForTesting
    synchronized boolean isDeletingPartition(long id) {
        RecyclePartitionInfo info = getRecyclePartitionInfo(id);
        return info != null && asyncDeleteForPartitions.get(info) != null;
    }

    @VisibleForTesting
    synchronized boolean isLakeTableDeletingInProgress(long tableId) {
        return lakeTableToPartitions.containsKey(tableId);
    }

    @VisibleForTesting
    synchronized int getLakeTablePendingPartitionCount(long tableId) {
        Set<Long> partitionIds = lakeTableToPartitions.get(tableId);
        if (partitionIds == null) {
            return 0;
        }
        // Count partitions that are still in idToPartition (not yet deleted)
        int count = 0;
        for (Long partitionId : partitionIds) {
            if (idToPartition.containsKey(partitionId)) {
                count++;
            }
        }
        return count;
    }

    @VisibleForTesting
    synchronized boolean isPartitionFromTableDeletion(long partitionId) {
        RecyclePartitionInfo info = idToPartition.get(partitionId);
        return info != null && info.isFromTableDeletion();
    }

    /**
     * Check if any partition of a Lake Table is currently being deleted asynchronously.
     * This is useful for tests to wait for the current round of deletion attempts to complete.
     *
     * @param tableId the table id to check
     * @return true if any partition has an active async delete task, false otherwise
     */
    @VisibleForTesting
    synchronized boolean isAnyLakeTablePartitionDeleting(long tableId) {
        Set<Long> partitionIds = lakeTableToPartitions.get(tableId);
        if (partitionIds == null) {
            return false;
        }
        for (Long partitionId : partitionIds) {
            RecyclePartitionInfo info = idToPartition.get(partitionId);
            if (info != null && asyncDeleteForPartitions.get(info) != null) {
                return true;
            }
        }
        return false;
    }

    public static class RecycleDatabaseInfo implements Writable {
        @SerializedName("d")
        private Database db;
        @SerializedName("t")
        private Set<String> tableNames;
        @SerializedName(value = "r")
        private boolean recoverable;

        public RecycleDatabaseInfo() {
            tableNames = Sets.newHashSet();
            recoverable = true;
        }

        public RecycleDatabaseInfo(Database db, Set<String> tableNames, boolean recoverable) {
            this.db = db;
            this.tableNames = tableNames;
            this.recoverable = recoverable;
        }

        public Database getDb() {
            return db;
        }

        public Set<String> getTableNames() {
            return tableNames;
        }

        public boolean isRecoverable() {
            return recoverable;
        }

        public RecycleDatabaseInfoPB toProto() {
            RecycleDatabaseInfoPB.Builder builder = RecycleDatabaseInfoPB.newBuilder().setRecoverable(recoverable);
            if (db != null) {
                builder.setDatabase(db.toProto());
            }
            if (tableNames != null) {
                builder.addAllTableNames(tableNames);
            }
            return builder.build();
        }

        public static RecycleDatabaseInfo fromProto(RecycleDatabaseInfoPB pb) {
            RecycleDatabaseInfo info = new RecycleDatabaseInfo();
            Preconditions.checkArgument(pb.hasDatabase(), "missing recycled database definition");
            info.db = Database.fromProto(pb.getDatabase());
            info.tableNames.addAll(pb.getTableNamesList());
            if (pb.hasRecoverable()) {
                info.recoverable = pb.getRecoverable();
            }
            return info;
        }
    }

    static class RecycleTableInfo implements Writable {
        @SerializedName(value = "i")
        private long dbId;
        @SerializedName(value = "t")
        private Table table;
        // Whether this table can be recovered later.
        @SerializedName(value = "r")
        private boolean recoverable;

        public RecycleTableInfo() {
            // The default constructor is called when deserializing from json to `RecycleTableInfo` object.
            // Because `recoverable` does not exist in the old versions, the value of this field may not be set
            // during json deserialization, so here it is set to true.
            this.recoverable = true;
        }

        public RecycleTableInfo(long dbId, Table table, boolean recoverable) {
            this.dbId = dbId;
            this.table = table;
            this.recoverable = recoverable;
        }

        public long getDbId() {
            return dbId;
        }

        public Table getTable() {
            return table;
        }

        public void setRecoverable(boolean recoverable) {
            this.recoverable = recoverable;
        }

        public boolean isRecoverable() {
            return recoverable;
        }

        /** Image v3 form: the table as TablePB, which carries no partitions, plus its partitions. */
        public RecycleTableInfoPB toProto() throws IOException {
            RecycleTableInfoPB.Builder builder = RecycleTableInfoPB.newBuilder()
                    .setDbId(dbId)
                    .setRecoverable(recoverable);
            if (table != null) {
                builder.setTable(table.toProto());
            }
            if (table instanceof OlapTable) {
                OlapTable olapTable = (OlapTable) table;
                for (Partition partition : olapTable.getPartitions()) {
                    builder.addPartitions(partition.toProto());
                }
                for (Partition partition : olapTable.getTempPartitions()) {
                    builder.addTempPartitions(partition.toProto());
                }
            }
            return builder.build();
        }

        public static RecycleTableInfo fromProto(RecycleTableInfoPB pb) throws IOException {
            RecycleTableInfo info = new RecycleTableInfo();
            info.dbId = pb.getDbId();
            if (pb.hasRecoverable()) {
                info.recoverable = pb.getRecoverable();
            }
            Preconditions.checkArgument(pb.hasTable(), "missing recycled table in database %s", info.dbId);
            Table table = Table.fromProto(pb.getTable());
            info.table = table;
            Preconditions.checkArgument(table instanceof OlapTable ||
                    (pb.getPartitionsCount() == 0 && pb.getTempPartitionsCount() == 0),
                    "partitions on recycled table %s of type %s", table.getId(), table.getType());
            if (table instanceof OlapTable) {
                OlapTable olapTable = (OlapTable) table;
                for (PartitionPB partition : pb.getPartitionsList()) {
                    loadPartition(olapTable, partition, false);
                }
                for (PartitionPB partition : pb.getTempPartitionsList()) {
                    loadPartition(olapTable, partition, true);
                }
            }
            return info;
        }

        private static void loadPartition(OlapTable table, PartitionPB pb, boolean temp) {
            Preconditions.checkArgument(!pb.getName().isEmpty(), "missing name of partition %s in recycled table %s",
                    pb.getId(), table.getId());
            Partition partition = Partition.fromProto(pb);
            if (temp) {
                table.addTempPartition(partition);
            } else {
                table.addPartitionForImageLoad(partition);
            }
        }
    }

    public synchronized List<Long> getAllDbIds() {
        return Lists.newArrayList(idToDatabase.keySet());
    }

    public synchronized Set<Long> getAllTableIds() {
        return new HashSet<>(idToTableInfo.columnKeySet());
    }

    public void save(ImageWriter imageWriter) throws IOException, SRMetaBlockException {
        int numJson = 1 + idToDatabase.size() + 1 + idToTableInfo.size()
                + 1 + idToPartition.size() + 1
                + 1 + idToIndex.size();
        SRMetaBlockWriter writer = imageWriter.getBlockWriter(SRMetaBlockID.CATALOG_RECYCLE_BIN, numJson);

        writer.writeInt(idToDatabase.size());
        for (RecycleDatabaseInfo recycleDatabaseInfo : idToDatabase.values()) {
            writer.writeJson(recycleDatabaseInfo);
        }

        writer.writeInt(idToTableInfo.size());
        for (Map<Long, RecycleTableInfo> tableEntry : idToTableInfo.rowMap().values()) {
            for (RecycleTableInfo recycleTableInfo : tableEntry.values()) {
                writer.writeJson(recycleTableInfo);
            }
        }

        writer.writeInt(idToPartition.size());
        for (RecyclePartitionInfo recyclePartitionInfo : idToPartition.values()) {
            if (recyclePartitionInfo instanceof RecyclePartitionInfoV1) {
                RecyclePartitionInfoV1 recyclePartitionInfoV1 = (RecyclePartitionInfoV1) recyclePartitionInfo;
                RecycleRangePartitionInfo recycleRangePartitionInfo = new RecycleRangePartitionInfo(
                        recyclePartitionInfoV1.dbId, recyclePartitionInfoV1.tableId, recyclePartitionInfoV1.partition,
                        recyclePartitionInfoV1.range, recyclePartitionInfoV1.dataProperty,
                        recyclePartitionInfoV1.replicationNum,
                        null);
                writer.writeJson(recycleRangePartitionInfo);
            } else {
                writer.writeJson(recyclePartitionInfo);
            }
        }

        writer.writeJson(idToRecycleTime);

        // Written last so an older FE (which stops after idToRecycleTime) still loads a newer image,
        // and a newer FE tolerates an older image via the SRMetaBlockEOFException guard in load().
        writer.writeInt(idToIndex.size());
        for (RecycleMaterializedIndexInfo info : idToIndex.values()) {
            writer.writeJson(info);
        }

        writer.close();
    }

    public void load(SRMetaBlockReader reader) throws IOException, SRMetaBlockException, SRMetaBlockEOFException {
        physicalPartitionIdToPartitionId.clear();
        reader.readCollection(RecycleDatabaseInfo.class, this::loadDatabaseInfo);

        reader.readCollection(RecycleTableInfo.class, this::loadTableInfo);

        reader.readCollection(RecyclePartitionInfoV2.class, this::putPartitionToRecycleBin);

        idToRecycleTime = (Map<Long, Long>) reader.readJson(new TypeToken<Map<Long, Long>>() {
        }.getType());

        // Recycled materialized indexes are written after idToRecycleTime. An image produced before
        // this field existed ends earlier, so the read throws SRMetaBlockEOFException -- treat that as
        // "no recycled indexes" and continue.
        try {
            reader.readCollection(RecycleMaterializedIndexInfo.class, this::loadIndexInfo);
        } catch (SRMetaBlockEOFException e) {
            LOG.info("No recycled materialized indexes in image (older format), skip");
        }

        finishLoad();
    }

    /** Image v3 stores each recycled object list in its own section, in v2 order. */
    public void save(ImageWriterV3 imageWriter) throws IOException {
        try (SectionWriter writer = imageWriter.beginSection(SectionId.CATALOG_RECYCLE_BIN_DB)) {
            writer.writeManager(CatalogRecycleBinPB.newBuilder()
                    .putAllIdToRecycleTime(ProtoMaps.withoutNullValues(idToRecycleTime)).build());
            for (RecycleDatabaseInfo info : idToDatabase.values()) {
                writer.writeEntry(info.toProto());
            }
        }
        try (SectionWriter writer = imageWriter.beginSection(SectionId.CATALOG_RECYCLE_BIN_TABLE)) {
            for (Map<Long, RecycleTableInfo> tables : idToTableInfo.rowMap().values()) {
                for (RecycleTableInfo info : tables.values()) {
                    writer.writeEntry(info.toProto());
                }
            }
        }
        try (SectionWriter writer = imageWriter.beginSection(SectionId.CATALOG_RECYCLE_BIN_PARTITION)) {
            for (RecyclePartitionInfo info : idToPartition.values()) {
                writer.writeEntry(persistedForm(info).toProto());
            }
        }
        try (SectionWriter writer = imageWriter.beginSection(SectionId.CATALOG_RECYCLE_BIN_INDEX)) {
            for (RecycleMaterializedIndexInfo info : idToIndex.values()) {
                writer.writeEntry(info.toProto());
            }
        }
    }

    public List<Pair<SectionId, SectionLoader>> getImageV3Loaders() {
        return List.of(
                Pair.create(SectionId.CATALOG_RECYCLE_BIN_DB, this::loadDatabaseSection),
                Pair.create(SectionId.CATALOG_RECYCLE_BIN_TABLE, this::loadTableSection),
                Pair.create(SectionId.CATALOG_RECYCLE_BIN_PARTITION, this::loadPartitionSection),
                Pair.create(SectionId.CATALOG_RECYCLE_BIN_INDEX, this::loadIndexSection));
    }

    private void loadDatabaseSection(SectionReader reader) throws IOException {
        physicalPartitionIdToPartitionId.clear();
        CatalogRecycleBinPB pb = reader.readManager(CatalogRecycleBinPB.parser());
        idToRecycleTime = Maps.newHashMap(pb.getIdToRecycleTimeMap());
        reader.readEntries(RecycleDatabaseInfoPB.parser(),
                entry -> loadDatabaseInfo(RecycleDatabaseInfo.fromProto(entry)));
    }

    private void loadTableSection(SectionReader reader) throws IOException {
        try {
            reader.readEntries(RecycleTableInfoPB.parser(), entry -> {
                try {
                    loadTableInfo(RecycleTableInfo.fromProto(entry));
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            });
        } catch (UncheckedIOException e) {
            throw e.getCause();
        }
    }

    private void loadPartitionSection(SectionReader reader) throws IOException {
        try {
            reader.readEntries(RecyclePartitionInfoPB.parser(), entry -> {
                try {
                    putPartitionToRecycleBin(RecyclePartitionInfo.fromProto(entry));
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            });
        } catch (UncheckedIOException e) {
            throw e.getCause();
        }
    }

    private void loadIndexSection(SectionReader reader) throws IOException {
        reader.readEntries(RecycleMaterializedIndexInfoPB.parser(),
                entry -> loadIndexInfo(RecycleMaterializedIndexInfo.fromProto(entry)));
        finishLoad();
    }

    // RecyclePartitionInfoV1 predates the RecyclePartitionInfoV2 hierarchy and is written in its
    // RecycleRangePartitionInfo form.
    private static RecyclePartitionInfo persistedForm(RecyclePartitionInfo recyclePartitionInfo) {
        if (recyclePartitionInfo instanceof RecyclePartitionInfoV1) {
            RecyclePartitionInfoV1 recyclePartitionInfoV1 = (RecyclePartitionInfoV1) recyclePartitionInfo;
            return new RecycleRangePartitionInfo(
                    recyclePartitionInfoV1.dbId, recyclePartitionInfoV1.tableId, recyclePartitionInfoV1.partition,
                    recyclePartitionInfoV1.range, recyclePartitionInfoV1.dataProperty,
                    recyclePartitionInfoV1.replicationNum,
                    null);
        }
        return recyclePartitionInfo;
    }

    private void loadDatabaseInfo(RecycleDatabaseInfo recycleDatabaseInfo) {
        idToDatabase.put(recycleDatabaseInfo.db.getId(), recycleDatabaseInfo);
    }

    private void loadTableInfo(RecycleTableInfo recycleTableInfo) {
        idToTableInfo.put(recycleTableInfo.dbId, recycleTableInfo.table.getId(), recycleTableInfo);
        if (recycleTableInfo.getTable().isTemporaryTable()) {
            // As recycleTable keeps it, also when an older version recycled it under its name or as recoverable.
            recycleTableInfo.setRecoverable(false);
        } else {
            nameToTableInfo.put(recycleTableInfo.getDbId(), recycleTableInfo.getTable().getName(),
                    recycleTableInfo);
        }
    }

    private void loadIndexInfo(RecycleMaterializedIndexInfo info) {
        idToIndex.put(info.getIndexId(), info);
    }

    /** The post-load steps shared by the v2 and v3 image loads. */
    private void finishLoad() {
        if (!isCheckpointThread()) {
            // add tablet in Recycle bin to TabletInvertedIndex
            addTabletToInvertedIndex();
        }
        // create DatabaseTransactionMgr for db in recycle bin.
        // these dbs do not exist in `idToDb` of the globalStateMgr.
        for (Long dbId : getAllDbIds()) {
            GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().addDatabaseTransactionMgr(dbId);
        }
    }

    // Construct a table name that is illegal for the user and unique within the system.
    private static String uniqueIllegalTableName(String tableName, long tableId) {
        return String.format("%s@%s", tableName, tableId);
    }

    public static long getFailRetryInterval() {
        return Config.catalog_recycle_bin_erase_fail_retry_interval_ms;
    }

    public static long getMaxEraseOperationsPerCycle() {
        return Config.catalog_recycle_bin_erase_max_operations_per_cycle;
    }

    public static long getMinEraseLatency() {
        return Config.catalog_recycle_bin_erase_min_latency_ms;
    }

    // for test
    protected void clear() {
        idToDatabase.clear();
        idToTableInfo.clear();
        nameToTableInfo.clear();
        idToPartition.clear();
        idToIndex.clear();
        physicalPartitionIdToPartitionId.clear();
        idToRecycleTime.clear();
        enableEraseLater.clear();
        asyncDeleteForPartitions.clear();
        lakeTableToPartitions.clear();
    }

    // for test
    protected void setPartitionInfo(long partitionId, RecyclePartitionInfo partitionInfo) {
        Preconditions.checkState(partitionId == partitionInfo.getPartition().getId());
        putPartitionToRecycleBin(partitionInfo);
    }

    // for test
    protected void setDeleteFutureForPartition(RecyclePartitionInfo partitionInfo, CompletableFuture<Boolean> future) {
        asyncDeleteForPartitions.put(partitionInfo, future);
    }

    // for test
    public void removePartitionFromRecycleBin(long partitionId) {
        removePartitionFromRecycleBinInternal(partitionId);
        idToRecycleTime.remove(partitionId);
        enableEraseLater.remove(partitionId);
    }

    @Override
    public synchronized Map<String, Long> estimateCount() {
        return ImmutableMap.<String, Long>builder()
                .put("Database", (long) idToDatabase.size())
                .put("Table", (long) idToTableInfo.size())
                .put("Partition", (long) idToPartition.size())
                .put("PhysicalPartitionIndex", (long) physicalPartitionIdToPartitionId.size())
                .put("AsyncDeletePartition", (long) asyncDeleteForPartitions.size())
                .put("MaterializedIndex", (long) idToIndex.size())
                .build();
    }

    @Override
    public synchronized long estimateSize() {
        return Estimator.estimate(idToDatabase, 20) +
                Estimator.estimate(idToTableInfo.rowMap(), 20) +
                Estimator.estimate(idToPartition, 20) +
                Estimator.estimate(physicalPartitionIdToPartitionId, 20) +
                Estimator.estimate(idToIndex, 20) +
                Estimator.estimate(idToRecycleTime, 20);
    }
}
