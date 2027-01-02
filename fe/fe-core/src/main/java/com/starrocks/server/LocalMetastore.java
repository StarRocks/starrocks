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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/qe/ConnectProcessor.java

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

package com.starrocks.server;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Joiner;
import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.HashMultimap;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Multimap;
import com.google.common.collect.Range;
import com.google.common.collect.Sets;
import com.staros.proto.FilePathInfo;
import com.starrocks.alter.AlterJobExecutor;
import com.starrocks.alter.AlterJobMgr;
import com.starrocks.alter.AlterMVJobExecutor;
import com.starrocks.alter.MaterializedViewHandler;
import com.starrocks.alter.reshard.RangeDistributionMigrationService;
import com.starrocks.alter.reshard.RangeDistributionMigrationService.RangeSpec;
import com.starrocks.authorization.AccessDeniedException;
import com.starrocks.authorization.ObjectType;
import com.starrocks.authorization.PrivilegeType;
import com.starrocks.binlog.BinlogConfig;
import com.starrocks.catalog.CatalogRecycleBin;
import com.starrocks.catalog.CatalogUtils;
import com.starrocks.catalog.ColocateGroupSchema;
import com.starrocks.catalog.ColocateRange;
import com.starrocks.catalog.ColocateRangeUtils;
import com.starrocks.catalog.ColocateTableIndex;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.ColumnId;
import com.starrocks.catalog.DataProperty;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.DistributionInfo;
import com.starrocks.catalog.DistributionInfoBuilder;
import com.starrocks.catalog.FlatJsonConfig;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.HashDistributionInfo;
import com.starrocks.catalog.HiveTable;
import com.starrocks.catalog.Index;
import com.starrocks.catalog.ListPartitionInfo;
import com.starrocks.catalog.LocalTablet;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.MaterializedIndex.IndexExtState;
import com.starrocks.catalog.MaterializedIndexMeta;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.MaterializedViewRefreshType;
import com.starrocks.catalog.MvId;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PartitionInfo;
import com.starrocks.catalog.PartitionInfoBuilder;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.catalog.PartitionType;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.RandomDistributionInfo;
import com.starrocks.catalog.RangeDistributionInfo;
import com.starrocks.catalog.RangePartitionInfo;
import com.starrocks.catalog.Replica;
import com.starrocks.catalog.SinglePartitionInfo;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.catalog.TableProperty;
import com.starrocks.catalog.Tablet;
import com.starrocks.catalog.TabletInvertedIndex;
import com.starrocks.catalog.TabletMeta;
import com.starrocks.catalog.TabletRange;
import com.starrocks.catalog.View;
import com.starrocks.catalog.system.information.InfoSchemaDb;
import com.starrocks.catalog.system.sys.SysDb;
import com.starrocks.cluster.ClusterNamespace;
import com.starrocks.common.AlreadyExistsException;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReport;
import com.starrocks.common.ErrorReportException;
import com.starrocks.common.InvalidOlapTableStateException;
import com.starrocks.common.MaterializedViewExceptions;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.common.Pair;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.util.DebugUtil;
import com.starrocks.common.util.DynamicPartitionUtil;
import com.starrocks.common.util.PropertyAnalyzer;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.common.util.Util;
import com.starrocks.common.util.concurrent.CountingLatch;
import com.starrocks.common.util.concurrent.lock.AutoCloseableLock;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.connector.ConnectorMetadata;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.journal.SerializeException;
import com.starrocks.lake.DataCacheInfo;
import com.starrocks.lake.LakeMaterializedView;
import com.starrocks.lake.LakeTable;
import com.starrocks.lake.LakeTablet;
import com.starrocks.lake.StorageInfo;
import com.starrocks.listener.LoadJobMVListener;
import com.starrocks.load.PartitionUtils;
import com.starrocks.load.pipe.PipeManager;
import com.starrocks.memory.MemoryTrackable;
import com.starrocks.memory.estimate.Estimator;
import com.starrocks.mv.MVMetaVersionRepairer;
import com.starrocks.mv.MVRepairHandler;
import com.starrocks.mv.analyzer.MVPartitionExprResolver;
import com.starrocks.persist.AddPartitionsInfoV2;
import com.starrocks.persist.AddSubPartitionsInfoV2;
import com.starrocks.persist.AutoIncrementInfo;
import com.starrocks.persist.BackendIdsUpdateInfo;
import com.starrocks.persist.BackendTabletsInfo;
import com.starrocks.persist.BatchDeleteReplicaInfo;
import com.starrocks.persist.ColocatePersistInfo;
import com.starrocks.persist.ColumnRenameInfo;
import com.starrocks.persist.CreateDbInfo;
import com.starrocks.persist.CreateTableInfo;
import com.starrocks.persist.DatabaseInfo;
import com.starrocks.persist.DisablePartitionRecoveryInfo;
import com.starrocks.persist.DisableTableRecoveryInfo;
import com.starrocks.persist.DropDbInfo;
import com.starrocks.persist.DropInfo;
import com.starrocks.persist.DropPartitionInfo;
import com.starrocks.persist.DropPartitionsInfo;
import com.starrocks.persist.EditLog;
import com.starrocks.persist.ImageWriter;
import com.starrocks.persist.ListPartitionPersistInfo;
import com.starrocks.persist.ModifyColumnCommentLog;
import com.starrocks.persist.ModifyPartitionInfo;
import com.starrocks.persist.ModifyTableColumnOperationLog;
import com.starrocks.persist.ModifyTablePropertyOperationLog;
import com.starrocks.persist.MultiEraseTableInfo;
import com.starrocks.persist.OperationType;
import com.starrocks.persist.PartitionPersistInfoV2;
import com.starrocks.persist.PartitionVacuumStateInfo;
import com.starrocks.persist.PartitionVersionRecoveryInfo;
import com.starrocks.persist.PartitionVersionRecoveryInfo.PartitionVersion;
import com.starrocks.persist.PhysicalPartitionPersistInfoV2;
import com.starrocks.persist.RangePartitionPersistInfo;
import com.starrocks.persist.RecoverInfo;
import com.starrocks.persist.ReplacePartitionOperationLog;
import com.starrocks.persist.ReplicaPersistInfo;
import com.starrocks.persist.SetReplicaStatusOperationLog;
import com.starrocks.persist.TableInfo;
import com.starrocks.persist.TruncateTableInfo;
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
import com.starrocks.persist.proto.DatabasePB;
import com.starrocks.persist.proto.LocalMetastorePB;
import com.starrocks.persist.proto.PartitionEntryPB;
import com.starrocks.persist.proto.TableEntryPB;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.ShowResultSet;
import com.starrocks.qe.scheduler.DefaultWorkerProvider;
import com.starrocks.scheduler.Constants;
import com.starrocks.scheduler.ExecuteOption;
import com.starrocks.scheduler.Task;
import com.starrocks.scheduler.TaskBuilder;
import com.starrocks.scheduler.TaskManager;
import com.starrocks.scheduler.TaskRun;
import com.starrocks.sql.analyzer.AnalyzerUtils;
import com.starrocks.sql.analyzer.Authorizer;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.AddPartitionClause;
import com.starrocks.sql.ast.AdminCheckTabletsStmt;
import com.starrocks.sql.ast.AdminSetPartitionVersionStmt;
import com.starrocks.sql.ast.AdminSetReplicaStatusStmt;
import com.starrocks.sql.ast.AdminSetReplicaStatusStmt.ReplicaTarget;
import com.starrocks.sql.ast.AlterDatabaseQuotaStmt;
import com.starrocks.sql.ast.AlterDatabaseQuotaStmt.QuotaType;
import com.starrocks.sql.ast.AlterDatabaseRenameStatement;
import com.starrocks.sql.ast.AlterDatabaseSetStmt;
import com.starrocks.sql.ast.AlterMaterializedViewStmt;
import com.starrocks.sql.ast.AlterTableCommentClause;
import com.starrocks.sql.ast.AlterTableStmt;
import com.starrocks.sql.ast.AlterViewStmt;
import com.starrocks.sql.ast.AsyncRefreshSchemeDesc;
import com.starrocks.sql.ast.CancelAlterTableStmt;
import com.starrocks.sql.ast.CancelRefreshMaterializedViewStmt;
import com.starrocks.sql.ast.ColumnRenameClause;
import com.starrocks.sql.ast.CreateMaterializedViewStatement;
import com.starrocks.sql.ast.CreateSyncMVStmt;
import com.starrocks.sql.ast.CreateTableLikeStmt;
import com.starrocks.sql.ast.CreateTableStmt;
import com.starrocks.sql.ast.CreateTemporaryTableStmt;
import com.starrocks.sql.ast.CreateViewStmt;
import com.starrocks.sql.ast.DistributionDesc;
import com.starrocks.sql.ast.DropMaterializedViewStmt;
import com.starrocks.sql.ast.DropPartitionClause;
import com.starrocks.sql.ast.DropTableStmt;
import com.starrocks.sql.ast.ExpressionPartitionDesc;
import com.starrocks.sql.ast.HintNode;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.ast.ManualRefreshSchemeDesc;
import com.starrocks.sql.ast.MultiItemListPartitionDesc;
import com.starrocks.sql.ast.PartitionDesc;
import com.starrocks.sql.ast.PartitionRangeDesc;
import com.starrocks.sql.ast.PartitionRenameClause;
import com.starrocks.sql.ast.RecoverDbStmt;
import com.starrocks.sql.ast.RecoverPartitionStmt;
import com.starrocks.sql.ast.RecoverTableStmt;
import com.starrocks.sql.ast.RefreshMaterializedViewStatement;
import com.starrocks.sql.ast.RefreshSchemeClause;
import com.starrocks.sql.ast.ReplacePartitionClause;
import com.starrocks.sql.ast.ReplicaStatus;
import com.starrocks.sql.ast.RollupRenameClause;
import com.starrocks.sql.ast.ShowAlterStmt;
import com.starrocks.sql.ast.SingleItemListPartitionDesc;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.SyncRefreshSchemeDesc;
import com.starrocks.sql.ast.SystemVariable;
import com.starrocks.sql.ast.TableRef;
import com.starrocks.sql.ast.TableRenameClause;
import com.starrocks.sql.ast.TruncateTableStmt;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprToSql;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.ast.expression.IntervalLiteral;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.ast.expression.SetVarHint;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.ast.expression.UserVariableHint;
import com.starrocks.sql.common.MetaUtils;
import com.starrocks.sql.common.PListCell;
import com.starrocks.sql.common.SyncPartitionUtils;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.rule.transformation.materialization.MvUtils;
import com.starrocks.sql.optimizer.statistics.IDictManager;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.sql.util.EitherOr;
import com.starrocks.storagevolume.StorageVolume;
import com.starrocks.system.Backend;
import com.starrocks.system.SystemInfoService;
import com.starrocks.task.TabletTaskExecutor;
import com.starrocks.thrift.TGetTasksParams;
import com.starrocks.thrift.TStorageMedium;
import com.starrocks.thrift.TStorageType;
import com.starrocks.thrift.TTabletMetaType;
import com.starrocks.warehouse.Warehouse;
import com.starrocks.warehouse.cngroup.CRAcquireContext;
import com.starrocks.warehouse.cngroup.ComputeResource;
import org.apache.commons.collections.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.threeten.extra.PeriodDuration;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import javax.validation.constraints.NotNull;

import static com.starrocks.server.GlobalStateMgr.NEXT_ID_INIT_VALUE;
import static com.starrocks.server.GlobalStateMgr.isCheckpointThread;

public class LocalMetastore implements ConnectorMetadata, MVRepairHandler, MemoryTrackable {
    private static final Logger LOG = LogManager.getLogger(LocalMetastore.class);

    private final ConcurrentHashMap<Long, Database> idToDb = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Database> fullNameToDb = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Long, Long> tableIdToIncrementId = new ConcurrentHashMap<>();

    private final GlobalStateMgr stateMgr;
    private final CatalogRecycleBin recycleBin;
    private ColocateTableIndex colocateTableIndex;
    /**
     * Concurrent colocate table creation process have dependency on each other
     * (even in different databases), but we do not want to affect the performance
     * of non-colocate table creation, so here we use a separate latch to
     * synchronize only the creation of colocate tables.
     */
    private final CountingLatch colocateTableCreateSyncer = new CountingLatch(0);

    public LocalMetastore(GlobalStateMgr globalStateMgr, CatalogRecycleBin recycleBin,
                          ColocateTableIndex colocateTableIndex) {
        this.stateMgr = globalStateMgr;
        this.recycleBin = recycleBin;
        this.colocateTableIndex = colocateTableIndex;

        // put built-in database into local metastore
        InfoSchemaDb infoSchemaDb = new InfoSchemaDb();
        Preconditions.checkState(infoSchemaDb.getId() < NEXT_ID_INIT_VALUE,
                "InfoSchemaDb id shouldn't larger than " + NEXT_ID_INIT_VALUE);
        idToDb.put(infoSchemaDb.getId(), infoSchemaDb);
        fullNameToDb.put(infoSchemaDb.getFullName(), infoSchemaDb);

        SysDb starRocksDb = new SysDb();
        Preconditions.checkState(starRocksDb.getId() < NEXT_ID_INIT_VALUE,
                "starrocks id shouldn't larger than " + NEXT_ID_INIT_VALUE);
        idToDb.put(starRocksDb.getId(), starRocksDb);
        fullNameToDb.put(starRocksDb.getFullName(), starRocksDb);
    }

    boolean tryLock(boolean mustLock) {
        return stateMgr.tryLock(mustLock);
    }

    void unlock() {
        stateMgr.unlock();
    }

    long getNextId() {
        return stateMgr.getNextId();
    }

    GlobalStateMgr getStateMgr() {
        return stateMgr;
    }

    public void recreateTabletInvertIndex() {
        if (isCheckpointThread()) {
            return;
        }

        // create inverted index
        TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
        for (Database db : this.fullNameToDb.values()) {
            long dbId = db.getId();
            for (Table table : db.getTables()) {
                if (!table.isNativeTableOrMaterializedView()) {
                    continue;
                }

                OlapTable olapTable = (OlapTable) table;
                if (olapTable.isMaterializedView()) {
                    // For mv, this may throw exception in mv backup/restore case, we should catch it and set mv to inactive
                    MaterializedView mv = (MaterializedView) olapTable;
                    try {
                        recreateOlapTableTabletInvertIndex(dbId, mv, invertedIndex);
                    } catch (Exception e) {
                        LOG.error("recreate inverted index for metadata table {} failed", mv.getName(), e);
                        mv.setInactiveAndReason(MaterializedViewExceptions.inactiveReasonForMetadataTableRestoreCorrupted(
                                mv.getName()));
                    }
                } else {
                    recreateOlapTableTabletInvertIndex(dbId, olapTable, invertedIndex);
                }
            } // end for tables
        } // end for dbs
    }

    private void recreateOlapTableTabletInvertIndex(long dbId,
                                                    OlapTable olapTable,
                                                    TabletInvertedIndex invertedIndex) {
        long tableId = olapTable.getId();
        for (PhysicalPartition partition : olapTable.getAllPhysicalPartitions()) {
            long partitionId = partition.getParentId();
            TStorageMedium medium = olapTable.getPartitionInfo().getDataProperty(
                    partitionId).getStorageMedium();
            long physicalPartitionId = partition.getId();
            for (MaterializedIndex index : partition.getAllMaterializedIndices(IndexExtState.ALL)) {
                long indexId = index.getId();
                TabletMeta tabletMeta = new TabletMeta(dbId, tableId, physicalPartitionId,
                        indexId, medium, olapTable.isCloudNativeTableOrMaterializedView());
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
        }
    }

    public void createDb(String dbName) throws DdlException, AlreadyExistsException {
        createDb(dbName, new HashMap<>());
    }

    @Override
    public void createDb(ConnectContext context, String dbName, Map<String, String> properties)
            throws DdlException, AlreadyExistsException {
        createDb(dbName, properties);
    }

    public void createDb(String dbName, Map<String, String> properties) throws DdlException, AlreadyExistsException {
        long id = 0L;
        if (!tryLock(false)) {
            throw new DdlException("Failed to acquire globalStateMgr lock. Try again");
        }
        try {
            if (fullNameToDb.containsKey(dbName)) {
                throw new AlreadyExistsException("Database Already Exists");
            } else {
                id = getNextId();
                Database db = new Database(id, dbName);
                String volume = StorageVolumeMgr.DEFAULT;
                if (properties != null && properties.containsKey(PropertyAnalyzer.PROPERTIES_STORAGE_VOLUME)) {
                    volume = properties.remove(PropertyAnalyzer.PROPERTIES_STORAGE_VOLUME);
                }
                if (!GlobalStateMgr.getCurrentState().getStorageVolumeMgr().bindDbToStorageVolume(volume, id)) {
                    throw new DdlException(String.format("Storage volume %s not exists", volume));
                }
                String storageVolumeId = GlobalStateMgr.getCurrentState().getStorageVolumeMgr().getStorageVolumeIdOfDb(id);
                CreateDbInfo createDbInfo = new CreateDbInfo(db.getId(), db.getFullName());
                createDbInfo.setStorageVolumeId(storageVolumeId);
                GlobalStateMgr.getCurrentState().getEditLog().logCreateDb(createDbInfo, wal -> unprotectCreateDb(db));
            }
        } finally {
            unlock();
        }
        LOG.info("createDb dbName = " + dbName + ", id = " + id);
    }

    // For replay edit log, needn't lock metadata
    public void unprotectCreateDb(Database db) {
        idToDb.put(db.getId(), db);
        fullNameToDb.put(db.getFullName(), db);
        Locker locker = new Locker();
        locker.lockDatabase(db.getId(), LockType.WRITE);
        db.setExist(true);
        locker.unLockDatabase(db.getId(), LockType.WRITE);
        stateMgr.getGlobalTransactionMgr().addDatabaseTransactionMgr(db.getId());
    }

    public ConcurrentHashMap<Long, Database> getIdToDb() {
        return idToDb;
    }

    public void replayCreateDb(Database db) {
        tryLock(true);
        try {
            unprotectCreateDb(db);
            LOG.info("finish replay create db, name: {}, id: {}", db.getOriginName(), db.getId());
        } finally {
            unlock();
        }
    }

    public void replayCreateDb(CreateDbInfo createDbInfo) {
        tryLock(true);
        try {
            Database db = new Database(createDbInfo.getId(), createDbInfo.getDbName());
            unprotectCreateDb(db);
            // If user upgrades from 3.0, the storage volume id will be null
            if (createDbInfo.getStorageVolumeId() != null) {
                stateMgr.getStorageVolumeMgr().replayBindDbToStorageVolume(createDbInfo.getStorageVolumeId(), db.getId());
            }
            LOG.info("finish replay create db, name: {}, id: {}", db.getOriginName(), db.getId());
        } finally {
            unlock();
        }
    }

    @Override
    public void dropDb(ConnectContext context, String dbName, boolean isForceDrop) throws DdlException, MetaNotFoundException {
        // 1. check if database exists
        Database db;
        if (!tryLock(false)) {
            throw new DdlException("Failed to acquire globalStateMgr lock. Try again");
        }
        try {
            if (!fullNameToDb.containsKey(dbName)) {
                throw new MetaNotFoundException("Database not found");
            }
            db = this.fullNameToDb.get(dbName);
            if (!isForceDrop && !db.getTemporaryTables().isEmpty()) {
                throw new DdlException("The database [" + dbName + "] " +
                        "cannot be dropped because there are still some temporary tables in it. " +
                        "If you want to forcibly drop, please use \"DROP DATABASE <database> FORCE.\"");
            }
        } finally {
            unlock();
        }

        // 2. drop tables in db
        Locker locker = new Locker();
        locker.lockDatabase(db.getId(), LockType.WRITE);
        try {
            if (!db.isExist()) {
                throw new MetaNotFoundException("Database '" + dbName + "' not found");
            }
            if (!isForceDrop && stateMgr.getGlobalTransactionMgr().existCommittedTxns(db.getId(), null, null)) {
                throw new DdlException(
                        "There are still some transactions in the COMMITTED state waiting to be completed. " +
                                "The database [" + dbName +
                                "] cannot be dropped. If you want to forcibly drop(cannot be recovered)," +
                                " please use \"DROP DATABASE <database> FORCE\".");
            }

            Set<String> tableNames = new HashSet<>(db.getTableNamesViewWithLock());
            DropDbInfo info = new DropDbInfo(db.getFullName(), isForceDrop);
            GlobalStateMgr.getCurrentState().getEditLog().logDropDb(info, wal -> {
                // 1. drop all tables in db
                unprotectDropDb(db, isForceDrop, false);

                // 2. recycle db
                recycleBin.recycleDatabase(db, tableNames, !isForceDrop);
                db.setExist(false);

                // 3. remove db from globalStateMgr
                idToDb.remove(db.getId());
                fullNameToDb.remove(db.getFullName());

                // 4. drop mv task
                TaskManager taskManager = GlobalStateMgr.getCurrentState().getTaskManager();
                TGetTasksParams tasksParams = new TGetTasksParams();
                tasksParams.setDb(dbName);
                List<Long> dropTaskIdList = taskManager.filterTasks(tasksParams)
                        .stream().map(Task::getId).collect(Collectors.toList());
                taskManager.dropTasks(dropTaskIdList);

                // 5. Drop Pipes
                PipeManager pipeManager = GlobalStateMgr.getCurrentState().getPipeManager();
                pipeManager.dropPipesOfDb(dbName, db.getId());
            });

            LOG.info("finish drop database[{}], id: {}, is force : {}", dbName, db.getId(), isForceDrop);
        } finally {
            locker.unLockDatabase(db.getId(), LockType.WRITE);
        }
    }

    @NotNull
    public void unprotectDropDb(Database db, boolean isForeDrop, boolean isReplay) {
        for (Table table : db.getTables()) {
            db.unprotectDropTable(table.getId(), isForeDrop, isReplay);
            if (isForeDrop) {
                // Normally we should delete table after releasing the database lock, to
                // avoid occupying the database lock for too long. However, at this point
                // we are in the process of dropping the database, which means that the
                // database should no longer be in use, and occupying the database lock
                // should have no effect.
                table.delete(db.getId(), isReplay);
            }
        }
    }

    public void replayDropDb(String dbName, boolean isForceDrop) throws DdlException {
        tryLock(true);
        try {
            Database db = fullNameToDb.get(dbName);
            Locker locker = new Locker();
            locker.lockDatabase(db.getId(), LockType.WRITE);
            try {
                Set<String> tableNames = new HashSet(db.getTableNamesViewWithLock());
                unprotectDropDb(db, isForceDrop, true);
                recycleBin.recycleDatabase(db, tableNames, !isForceDrop);
                db.setExist(false);
            } finally {
                locker.unLockDatabase(db.getId(), LockType.WRITE);
            }

            fullNameToDb.remove(dbName);
            idToDb.remove(db.getId());

            LOG.info("finish replay drop db, name: {}, id: {}", dbName, db.getId());
        } finally {
            unlock();
        }
    }

    public void recoverDatabase(RecoverDbStmt recoverStmt) throws DdlException {
        // check is new db with same name already exist
        if (getDb(recoverStmt.getDbName()) != null) {
            throw new DdlException("Database[" + recoverStmt.getDbName() + "] already exist.");
        }

        Database db = recycleBin.recoverDatabase(recoverStmt.getDbName());

        // add db to globalStateMgr
        if (!tryLock(false)) {
            throw new DdlException("Failed to acquire globalStateMgr lock. Try again");
        }
        try {
            if (fullNameToDb.containsKey(db.getFullName())) {
                throw new DdlException("Database[" + db.getOriginName() + "] already exist.");
                // it's ok that we do not put db back to CatalogRecycleBin
                // cause this db cannot recover anymore
            }

            // log
            RecoverInfo recoverInfo = new RecoverInfo(db.getId(), -1L, -1L);
            GlobalStateMgr.getCurrentState().getEditLog().logRecoverDb(recoverInfo, wal -> {
                fullNameToDb.put(db.getFullName(), db);
                idToDb.put(db.getId(), db);
                Locker locker = new Locker();
                locker.lockDatabase(db.getId(), LockType.WRITE);
                try {
                    db.setExist(true);
                    resolveRecoveredSyncMvDefinitions(db);
                } finally {
                    locker.unLockDatabase(db.getId(), LockType.WRITE);
                }

                try {
                    recoverMvTasks(db);
                } catch (DdlException e) {
                    LOG.error("recover mv tasks failed after recover db {}", db.getFullName(), e);
                }
            });
        } finally {
            unlock();
        }

        LOG.info("finish recover database, name: {}, id: {}", recoverStmt.getDbName(), db.getId());
    }

    private void recoverMvTasks(Database db) throws DdlException {
        List<MaterializedView> materializedViews = db.getMaterializedViews();
        TaskManager taskManager = GlobalStateMgr.getCurrentState().getTaskManager();
        for (MaterializedView materializedView : materializedViews) {
            MaterializedViewRefreshType refreshType = materializedView.getRefreshScheme().getType();
            if (refreshType != MaterializedViewRefreshType.SYNC) {
                Task task = TaskBuilder.buildMvTask(materializedView, db.getFullName());
                TaskBuilder.updateTaskInfo(task, materializedView);
                taskManager.createTask(task);
            }
        }
    }

    public void recoverTable(RecoverTableStmt recoverStmt) throws DdlException {
        String dbName = recoverStmt.getDbName();

        Database db = null;
        if ((db = getDb(dbName)) == null) {
            ErrorReport.reportDdlException(ErrorCode.ERR_BAD_DB_ERROR, dbName);
        }

        String tableName = recoverStmt.getTableName();
        Locker locker = new Locker();
        locker.lockDatabase(db.getId(), LockType.WRITE);
        try {
            Table table = getTable(db.getFullName(), tableName);
            if (table != null) {
                ErrorReport.reportDdlException(ErrorCode.ERR_TABLE_EXISTS_ERROR, tableName);
            }

            if (!recycleBin.recoverTable(db, tableName)) {
                ErrorReport.reportDdlException(ErrorCode.ERR_BAD_TABLE_ERROR, tableName);
            }

            Table recoverTable = getTable(db.getFullName(), tableName);
            if (recoverTable instanceof OlapTable) {
                DynamicPartitionUtil.registerOrRemovePartitionScheduleInfo(db.getId(), (OlapTable) recoverTable);
            }

        } finally {
            locker.unLockDatabase(db.getId(), LockType.WRITE);
        }
    }

    public void recoverPartition(RecoverPartitionStmt recoverStmt) throws DdlException {
        String dbName = recoverStmt.getDbName();

        Database db = null;
        if ((db = getDb(dbName)) == null) {
            ErrorReport.reportDdlException(ErrorCode.ERR_BAD_DB_ERROR, dbName);
        }

        String tableName = recoverStmt.getTableName();
        // Optimistically get table without lock, get the table id for the lock
        Table shadowTable = getTable(db.getFullName(), tableName);
        if (shadowTable == null) {
            ErrorReport.reportDdlException(ErrorCode.ERR_BAD_TABLE_ERROR, tableName);
        }
        try (AutoCloseableLock ignore = new AutoCloseableLock(db.getId(), shadowTable.getId(), LockType.WRITE)) {
            // check again under lock, make sure it is not changed
            Table table = getTable(db.getFullName(), tableName);
            if (table == null) {
                ErrorReport.reportDdlException(ErrorCode.ERR_BAD_TABLE_ERROR, tableName);
            }
            if (table.getId() != shadowTable.getId()) {
                throw new DdlException("Table[" + tableName + "] has been changed. Try again.");
            }
            if (!table.isOlapOrCloudNativeTable()) {
                throw new DdlException("table[" + tableName + "] is not OLAP table or LAKE table");
            }
            OlapTable olapTable = (OlapTable) table;

            String partitionName = recoverStmt.getPartitionName();
            if (olapTable.getPartition(partitionName) != null) {
                throw new DdlException("partition[" + partitionName + "] already exist in table[" + tableName + "]");
            }

            recycleBin.recoverPartition(db.getId(), olapTable, partitionName);
        }
    }

    public void replayEraseDatabase(long dbId) {
        recycleBin.replayEraseDatabase(dbId);
    }

    public void replayRecoverDatabase(RecoverInfo info) {
        long dbId = info.getDbId();
        Database db = recycleBin.replayRecoverDatabase(dbId);

        // add db to globalStateMgr
        replayCreateDb(db);
        Locker locker = new Locker();
        locker.lockDatabase(db.getId(), LockType.WRITE);
        try {
            resolveRecoveredSyncMvDefinitions(db);
        } finally {
            locker.unLockDatabase(db.getId(), LockType.WRITE);
        }

        LOG.info("replay recover db[{}], name: {}", dbId, db.getOriginName());
    }

    // The synchronous MVs of a recovered database resolve once the database is registered again, as they find
    // their database by id.
    private static void resolveRecoveredSyncMvDefinitions(Database db) {
        for (Table table : db.getTables()) {
            if (table instanceof OlapTable olapTable) {
                olapTable.resolveSyncMvDefinitions();
            }
        }
    }

    public void alterDatabaseQuota(AlterDatabaseQuotaStmt stmt) throws DdlException {
        String dbName = stmt.getDbName();
        Database db = getDb(dbName);
        if (db == null) {
            ErrorReport.reportDdlException(ErrorCode.ERR_BAD_DB_ERROR, dbName);
        }

        Preconditions.checkArgument(stmt.getQuota() >= 0, "Quota must be non-negative");
        DatabaseInfo dbInfo = DatabaseInfo.newQuotaUpdateInfo(db.getFullName(), stmt.getQuota(), stmt.getQuotaType());
        Locker locker = new Locker();
        locker.lockDatabase(db.getId(), LockType.WRITE);
        try {
            GlobalStateMgr.getCurrentState().getEditLog().logAlterDb(dbInfo, wal -> {
                if (stmt.getQuotaType() == QuotaType.DATA) {
                    db.setDataQuota(stmt.getQuota());
                } else if (stmt.getQuotaType() == QuotaType.REPLICA) {
                    db.setReplicaQuota(stmt.getQuota());
                }
            });
        } finally {
            locker.unLockDatabase(db.getId(), LockType.WRITE);
        }
    }

    public void alterDatabaseSet(AlterDatabaseSetStmt stmt) throws DdlException {
        String dbName = stmt.getDbName();
        Database db = getDb(dbName);
        if (db == null) {
            ErrorReport.reportDdlException(ErrorCode.ERR_BAD_DB_ERROR, dbName);
        }

        Map<String, String> properties = stmt.getProperties();
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_STORAGE_VOLUME)) {
            if (!RunMode.isSharedDataMode()) {
                throw new DdlException("Storage volume can be set only in shared-data deployment");
            }
            String storageVolumeName = properties.get(PropertyAnalyzer.PROPERTIES_STORAGE_VOLUME);
            properties.remove(PropertyAnalyzer.PROPERTIES_STORAGE_VOLUME);

            StorageVolumeMgr svMgr = GlobalStateMgr.getCurrentState().getStorageVolumeMgr();
            StorageVolume newSv = svMgr.getStorageVolumeByName(storageVolumeName);
            if (newSv == null) {
                throw new DdlException("Storage volume " + storageVolumeName + " does not exist");
            }
            if (!newSv.getEnabled()) {
                throw new DdlException("Storage volume " + storageVolumeName + " is disabled");
            }
            String oldSvId = svMgr.getStorageVolumeIdOfDb(db.getId());
            StorageVolume oldSv = null;
            if (oldSvId == null) {
                LOG.error("Failed to find storage volume attached to the database {}, should not happen.", dbName);
                // Take the chance to fix the inconsistency by this set operation.
            } else {
                oldSv = svMgr.getStorageVolume(oldSvId);
                if (oldSv == null) {
                    throw new DdlException(
                            "Fail to retrieve the existing storage volume info attached to database " + dbName +
                                    ", please try again!");
                }
            }

            DatabaseInfo dbInfo = DatabaseInfo.newStorageVolumeUpdateInfo(db.getFullName(), newSv.getId());
            Locker locker = new Locker();
            locker.lockDatabase(db.getId(), LockType.WRITE);
            try {
                // Double check again under lock
                String currentSvId = svMgr.getStorageVolumeIdOfDb(db.getId());
                if (!Objects.equals(oldSvId, currentSvId)) {
                    throw new DdlException(String.format(
                            "Conflict operation detected. Database %s storage volume has changed, please retry again",
                            dbName));
                }
                if (newSv.getId().equals(currentSvId)) { // do nothing
                    return;
                }
                // It is not possible to do this in logApplier because it could fail and the editLog can't be rolled back.
                // So we do it here before writing the log, and roll it back if writing log failed.
                if (!GlobalStateMgr.getCurrentState().getStorageVolumeMgr()
                        .bindDbToStorageVolume(storageVolumeName, db.getId())) {
                    throw new DdlException(String.format("Storage volume %s does not exist", storageVolumeName));
                }
                try {
                    GlobalStateMgr.getCurrentState().getEditLog().logAlterDb(dbInfo, wal -> {});
                } catch (Throwable e) {
                    if (oldSv != null) {
                        // rollback to its original storage volume
                        svMgr.bindDbToStorageVolume(oldSv.getName(), db.getId());
                    } else {
                        // unbind the storage volume
                        svMgr.unbindDbToStorageVolume(db.getId());
                    }
                    throw e;
                }
            } finally {
                locker.unLockDatabase(db.getId(), LockType.WRITE);
            }
            LOG.info("alter database[{}] storage volume to {}", dbName, storageVolumeName);
        }
        if (!properties.isEmpty()) {
            throw new DdlException("Unknown properties: " + String.join(",", properties.keySet()));
        }
    }

    public void replayAlterDatabase(DatabaseInfo dbInfo) {
        String dbName = dbInfo.getDbName();
        LOG.info("Begin to unprotect alter db info {}", dbName);
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbName);
        if (db == null) {
            LOG.warn("Database {} does not exist when replaying alter database operation", dbName);
            return;
        }
        QuotaType quotaType = dbInfo.getQuotaType();
        long quota = dbInfo.getQuota();
        if (quotaType == QuotaType.DATA) {
            db.setDataQuota(quota);
        } else if (quotaType == QuotaType.REPLICA) {
            db.setReplicaQuota(quota);
        } else {
            // Process set ("storage_volume" = "volume_name") operation during replay
            if (!Strings.isNullOrEmpty(dbInfo.getStorageVolumeId())) {
                GlobalStateMgr.getCurrentState().getStorageVolumeMgr()
                        .replayBindDbToStorageVolume(dbInfo.getStorageVolumeId(), db.getId());
            }
        }
    }

    public void renameDatabase(AlterDatabaseRenameStatement stmt) throws DdlException {
        String fullDbName = stmt.getDbName();
        String newFullDbName = stmt.getNewDbName();

        if (fullDbName.equals(newFullDbName)) {
            throw new DdlException("Same database name");
        }

        Database db;
        if (!tryLock(false)) {
            throw new DdlException("Failed to acquire globalStateMgr lock. Try again");
        }
        try {
            // check if db exists
            db = fullNameToDb.get(fullDbName);
            if (db == null) {
                ErrorReport.reportDdlException(ErrorCode.ERR_BAD_DB_ERROR, fullDbName);
            }

            // check if name is already used
            if (fullNameToDb.get(newFullDbName) != null) {
                throw new DdlException("Database name[" + newFullDbName + "] is already used");
            }

            DatabaseInfo dbInfo = DatabaseInfo.newRenameInfo(fullDbName, newFullDbName);
            Locker locker = new Locker();
            locker.lockDatabase(db.getId(), LockType.WRITE);
            try {
                GlobalStateMgr.getCurrentState().getEditLog().logDatabaseRename(dbInfo, wal -> {
                    renameDbInternal(db, newFullDbName);
                });
            } finally {
                locker.unLockDatabase(db.getId(), LockType.WRITE);
            }
        } finally {
            unlock();
        }

        LOG.info("rename database[{}] to [{}], id: {}", fullDbName, newFullDbName, db.getId());
    }

    public void replayRenameDatabase(String dbName, String newDbName) {
        tryLock(true);
        try {
            Database db = fullNameToDb.get(dbName);
            renameDbInternal(db, newDbName);
            LOG.info("replay rename database {} to {}, id: {}", dbName, newDbName, db.getId());
        } finally {
            unlock();
        }
    }

    private void renameDbInternal(Database db, String newDbName) {
        String oldDbName = db.getFullName();
        db.setName(newDbName);
        fullNameToDb.remove(oldDbName);
        fullNameToDb.put(newDbName, db);
    }

    @Override
    public boolean createTable(ConnectContext context, CreateTableStmt stmt) throws DdlException {
        return createTable(stmt);
    }

    /**
     * Following is the step to create an olap table:
     * 1. create columns
     * 2. create partition info
     * 3. create distribution info
     * 4. set table id and base index id
     * 5. set bloom filter columns
     * 6. set and build TableProperty includes:
     * 6.1. dynamicProperty
     * 6.2. replicationNum
     * 6.3. inMemory
     * 7. set index meta
     * 8. check colocation properties
     * 9. create tablet in BE
     * 10. add this table to FE's meta
     * 11. add this table to ColocateGroup if necessary
     *
     * @return whether the table is created
     */
    public boolean createTable(CreateTableStmt stmt) throws DdlException {
        // check if db exists
        Database db = getDb(stmt.getDbName());
        if (db == null) {
            ErrorReport.reportDdlException(ErrorCode.ERR_BAD_DB_ERROR, stmt.getDbName());
        }

        boolean isTemporaryTable = (stmt instanceof CreateTemporaryTableStmt);
        // perform the existence check which is cheap before any further heavy operations.
        // NOTE: don't even check the quota if already exists.
        String tableName = stmt.getTableName();
        if (!isTemporaryTable && getTable(db.getFullName(), tableName) != null) {
            if (!stmt.isSetIfNotExists()) {
                throw new DdlException(ErrorCode.ERR_TABLE_EXISTS_ERROR, tableName);
            } else {
                LOG.info("create table[{}] which already exists", tableName);
                return false;
            }
        }

        if (!stmt.isExternal()) {
            // check cluster capacity
            try {
                GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().checkClusterCapacity();
                checkDataSizeQuota(db);
                checkReplicaQuota(db);
            } catch (StarRocksException e) {
                throw new DdlException(e.getMessage());
            }
        }

        AbstractTableFactory tableFactory = TableFactoryProvider.getFactory(stmt.getEngineName());
        if (tableFactory == null) {
            ErrorReport.reportDdlException(ErrorCode.ERR_UNKNOWN_STORAGE_ENGINE, stmt.getEngineName());
        }

        Table table = tableFactory.createTable(this, db, stmt);
        String storageVolumeId = GlobalStateMgr.getCurrentState().getStorageVolumeMgr()
                .getStorageVolumeIdOfTable(table.getId());

        try {
            onCreate(db, table, storageVolumeId, stmt.isSetIfNotExists());
        } catch (DdlException e) {
            if (table.isCloudNativeTable()) {
                GlobalStateMgr.getCurrentState().getStorageVolumeMgr().unbindTableToStorageVolume(table.getId());
            }
            throw e;
        }
        return true;
    }

    @Override
    public void createTableLike(CreateTableLikeStmt stmt) throws DdlException {
        createTable(stmt.getCreateTableStmt());
    }

    @Override
    public void addPartitions(ConnectContext ctx, Database db, String tableName, AddPartitionClause addPartitionClause)
            throws DdlException {
        // NOTE: no need to do the CatalogUtils.checkTableExist and CatalogUtils.checkNativeTable here,
        // it will be checked in the following method.
        addPartitions(ctx, db, tableName,
                addPartitionClause.getResolvedPartitionDescList(),
                addPartitionClause.isTempPartition(),
                addPartitionClause.getDistributionDesc());
    }

    private OlapTable checkTable(Database db, String tableName) throws DdlException {
        CatalogUtils.checkTableExist(db, tableName);
        Table table = getTable(db.getFullName(), tableName);
        CatalogUtils.checkNativeTable(db, table);
        OlapTable olapTable = (OlapTable) table;
        CatalogUtils.checkTableState(olapTable, tableName);
        return olapTable;
    }

    private OlapTable checkTable(Database db, Long tableId) throws DdlException {
        Table table = getTable(db.getId(), tableId);
        if (table == null) {
            ErrorReport.reportDdlException(ErrorCode.ERR_BAD_TABLE_ERROR, tableId);
        }
        CatalogUtils.checkNativeTable(db, table);
        OlapTable olapTable = (OlapTable) table;
        CatalogUtils.checkTableState(olapTable, table.getName());
        return olapTable;
    }

    /**
     * Whether a partition may be added to {@code olapTable} while it is in a non-NORMAL state.
     * Only the metadata-only, provably-safe alter situations are tolerated (gated by
     * {@link Config#enable_concurrent_add_partition_during_alter}): the transient UPDATING_META
     * window of fast schema evolution, and the alter jobs that declare
     * {@link com.starrocks.alter.AlterJobV2#allowConcurrentPartitionCreation()}: the shared-data
     * ADD/DROP INDEX fast-path jobs, and the optimize jobs while they wait for the table to become
     * stable (WAITING_STABLE). The consistency guarantee for the newly built tablets is provided by
     * checkIfMetaChange under the table WRITE lock, not by this coarse table-state check.
     */
    private boolean allowAddPartitionDuringAlter(OlapTable olapTable) {
        if (!Config.enable_concurrent_add_partition_during_alter) {
            return false;
        }
        OlapTable.OlapTableState state = olapTable.getState();
        return state == OlapTable.OlapTableState.UPDATING_META
                || ((state == OlapTable.OlapTableState.SCHEMA_CHANGE || state == OlapTable.OlapTableState.WAITING_STABLE)
                    && AlterJobMgr.unfinishedAlterJobsAllowConcurrentPartitionCreation(olapTable.getId()));
    }

    /**
     * Variant of {@link #checkTable(Database, String)} for the ADD PARTITION path: it keeps the
     * existence / native-table checks but skips the table-state check when
     * {@link #allowAddPartitionDuringAlter(OlapTable)} tolerates the current state.
     */
    private OlapTable checkTableForAddPartitions(Database db, String tableName) throws DdlException {
        CatalogUtils.checkTableExist(db, tableName);
        Table table = getTable(db.getFullName(), tableName);
        CatalogUtils.checkNativeTable(db, table);
        OlapTable olapTable = (OlapTable) table;
        if (!allowAddPartitionDuringAlter(olapTable)) {
            CatalogUtils.checkTableState(olapTable, tableName);
        }
        return olapTable;
    }

    private OlapTable checkTableForAddPartitions(Database db, Long tableId) throws DdlException {
        Table table = getTable(db.getId(), tableId);
        if (table == null) {
            ErrorReport.reportDdlException(ErrorCode.ERR_BAD_TABLE_ERROR, tableId);
        }
        CatalogUtils.checkNativeTable(db, table);
        OlapTable olapTable = (OlapTable) table;
        if (!allowAddPartitionDuringAlter(olapTable)) {
            CatalogUtils.checkTableState(olapTable, table.getName());
        }
        return olapTable;
    }

    private void checkPartitionType(PartitionInfo partitionInfo) throws DdlException {
        PartitionType partitionType = partitionInfo.getType();
        if (!partitionInfo.isRangePartition() && partitionType != PartitionType.LIST) {
            throw new DdlException("Only support adding partition to range/list partitioned table");
        }
    }

    private DistributionInfo getDistributionInfo(OlapTable olapTable, DistributionDesc distributionDesc)
            throws DdlException {
        DistributionInfo distributionInfo;
        List<Column> baseSchema = olapTable.getBaseSchema();
        DistributionInfo defaultDistributionInfo = olapTable.getDefaultDistributionInfo();
        if (distributionDesc != null) {
            distributionInfo = DistributionInfoBuilder.build(distributionDesc, baseSchema);
            // for now. we only support modify distribution's bucket num
            if (distributionInfo.getType() != defaultDistributionInfo.getType()) {
                throw new DdlException("Cannot assign different distribution type. default is: "
                        + defaultDistributionInfo.getType());
            }

            if (distributionInfo.getType() == DistributionInfo.DistributionInfoType.HASH) {
                HashDistributionInfo hashDistributionInfo = (HashDistributionInfo) distributionInfo;
                List<Column> newDistriCols = MetaUtils.getColumnsByColumnIds(olapTable,
                        hashDistributionInfo.getDistributionColumns());
                List<Column> defaultDistriCols = MetaUtils.getColumnsByColumnIds(olapTable,
                        defaultDistributionInfo.getDistributionColumns());
                if (!newDistriCols.equals(defaultDistriCols)) {
                    throw new DdlException("Cannot assign hash distribution with different distribution cols. "
                            + "default is: " + defaultDistriCols);
                }
                if (hashDistributionInfo.getBucketNum() < 0) {
                    throw new DdlException("Cannot assign hash distribution buckets less than 0");
                }
            }
            if (distributionInfo.getType() == DistributionInfo.DistributionInfoType.RANDOM) {
                RandomDistributionInfo randomDistributionInfo = (RandomDistributionInfo) distributionInfo;
                if (randomDistributionInfo.getBucketNum() < 0) {
                    throw new DdlException("Cannot assign random distribution buckets less than 0");
                }
            }
        } else {
            distributionInfo = defaultDistributionInfo;
        }
        return distributionInfo;
    }

    private void checkColocation(Database db, OlapTable olapTable, DistributionInfo distributionInfo,
                                 List<PartitionDesc> partitionDescs)
            throws DdlException {
        if (colocateTableIndex.isColocateTable(olapTable.getId())) {
            String fullGroupName = ColocateTableIndex.getFullGroupName(db.getId(), olapTable.getColocateGroup());
            ColocateGroupSchema groupSchema = colocateTableIndex.getGroupSchema(fullGroupName);
            Preconditions.checkNotNull(groupSchema);
            groupSchema.checkDistribution(olapTable, distributionInfo);
            for (PartitionDesc partitionDesc : partitionDescs) {
                groupSchema.checkReplicationNum(partitionDesc.getReplicationNum());
            }
        }
    }

    private void checkDataProperty(List<PartitionDesc> partitionDescs) {
        for (PartitionDesc partitionDesc : partitionDescs) {
            DataProperty dataProperty = partitionDesc.getPartitionDataProperty();
            Preconditions.checkNotNull(dataProperty);
        }
    }

    private List<Pair<Partition, PartitionDesc>> createPartitionMap(Database db, OlapTable copiedTable,
                                                                    List<PartitionDesc> partitionDescs,
                                                                    HashMap<String, Set<Long>> partitionNameToTabletSet,
                                                                    Set<Long> tabletIdSetForAll,
                                                                    Set<String> existPartitionNameSet,
                                                                    ComputeResource computeResource)
            throws DdlException {
        List<Pair<Partition, PartitionDesc>> partitionList = Lists.newArrayList();
        for (PartitionDesc partitionDesc : partitionDescs) {
            long partitionId = getNextId();
            DataProperty dataProperty = partitionDesc.getPartitionDataProperty();
            String partitionName = partitionDesc.getPartitionName();
            if (existPartitionNameSet.contains(partitionName)) {
                continue;
            }
            Long version = partitionDesc.getVersionInfo();
            Set<Long> tabletIdSet = Sets.newHashSet();

            copiedTable.getPartitionInfo().setDataProperty(partitionId, dataProperty);
            copiedTable.getPartitionInfo().setReplicationNum(partitionId, partitionDesc.getReplicationNum());
            copiedTable.getPartitionInfo().setDataCacheInfo(partitionId, partitionDesc.getDataCacheInfo());

            // Size buckets with this partition's replication_num (no-op if bucketNum already set).
            DistributionInfo dist = copiedTable.getDefaultDistributionInfo().copy();
            copiedTable.inferDistribution(dist, partitionDesc.getReplicationNum());
            Partition partition = createPartition(db, copiedTable, partitionId, partitionName, version,
                    tabletIdSet, dist, computeResource);

            partitionList.add(Pair.create(partition, partitionDesc));
            tabletIdSetForAll.addAll(tabletIdSet);
            partitionNameToTabletSet.put(partitionName, tabletIdSet);
        }
        return partitionList;
    }

    private void checkIfMetaChange(OlapTable olapTable, OlapTable copiedTable, String tableName) throws DdlException {
        // rollup index may be added or dropped during add partition operation.
        // schema may be changed during add partition operation.
        boolean metaChanged = false;
        if (olapTable.getIndexNameToMetaId().size() != copiedTable.getIndexNameToMetaId().size()) {
            metaChanged = true;
        } else {
            // compare schemaHash
            for (Map.Entry<Long, MaterializedIndexMeta> entry : olapTable.getIndexMetaIdToMeta().entrySet()) {
                long indexMetaId = entry.getKey();
                if (!copiedTable.getIndexMetaIdToMeta().containsKey(indexMetaId)) {
                    metaChanged = true;
                    break;
                }
                if (copiedTable.getIndexMetaIdToMeta().get(indexMetaId).getSchemaHash() !=
                        entry.getValue().getSchemaHash()) {
                    metaChanged = true;
                    break;
                }
            }
        }

        if (olapTable.getDefaultDistributionInfo().getType() !=
                copiedTable.getDefaultDistributionInfo().getType()) {
            metaChanged = true;
        }

        // An optimize may give the table other distribution columns while the partition is built: no load could write
        // the partition together with the ones that have the new columns.
        if (olapTable.getDefaultDistributionInfo() instanceof HashDistributionInfo distribution
                && copiedTable.getDefaultDistributionInfo() instanceof HashDistributionInfo copiedDistribution
                && !distribution.getDistributionColumns().equals(copiedDistribution.getDistributionColumns())) {
            metaChanged = true;
        }

        // The light_weight_tablet_creation snapshot from the lock-free phase decides whether
        // the loop in buildPartitions sends CreateReplicaTask. If a concurrent ALTER flipped
        // this property between the snapshot and the commit, the lock-free phase used a stale
        // value and the new partition would land without v1 metadata under a table that now
        // claims it has v1 in object storage - which silently undermines the downgrade
        // backfill in alterLightWeightTabletCreation. Treat this as a meta change and retry.
        if (olapTable.isLightWeightTabletCreation() != copiedTable.isLightWeightTabletCreation()) {
            metaChanged = true;
        }

        if (metaChanged) {
            throw new DdlException("Table[" + tableName + "]'s meta has been changed. try again.");
        }
    }

    /**
     * The lake tablets of a new partition (ADD PARTITION, TRUNCATE TABLE, the temp partitions of
     * INSERT OVERWRITE / OPTIMIZE) are created outside the table lock and pinned to the colocation
     * meta group looked up at that time (see {@link #createLakeTablets}). A concurrent
     * {@code ALTER TABLE ... SET ('colocate_with' = ...)} in that window would leave the new shards in a
     * meta group the table no longer belongs to: the post-commit {@code updateLakeTableColocationInfo}
     * only knows the table's current group. Fail the DDL so the caller retries against the new colocation;
     * the shards created by the failed attempt are reclaimed by StarMgrMetaSyncer.
     */
    public void checkIfColocateMetaGroupChange(OlapTable olapTable, ColocateTableIndex.GroupId expectedGroupId,
                                               String tableName) throws DdlException {
        ColocateTableIndex.GroupId currentGroupId = colocateTableIndex.getMetaGroupColocateGroupId(olapTable.getId());
        if (!Objects.equals(currentGroupId, expectedGroupId)) {
            throw new DdlException("Table[" + tableName + "]'s colocation has been changed. try again.");
        }
    }

    private static class PartitionInfoCheckResult {
        private final Map<Long, Range<PartitionKey>> idToRange;
        private final Map<Long, List<LiteralExpr>> idToLiteralExprValues;
        private final Map<Long, List<List<LiteralExpr>>> idToMultiLiteralExprValues;

        private PartitionInfoCheckResult(Map<Long, Range<PartitionKey>> idToRange,
                                         Map<Long, List<LiteralExpr>> idToLiteralExprValues,
                                         Map<Long, List<List<LiteralExpr>>> idToMultiLiteralExprValues) {
            this.idToRange = idToRange;
            this.idToLiteralExprValues = idToLiteralExprValues;
            this.idToMultiLiteralExprValues = idToMultiLiteralExprValues;
        }

        private static PartitionInfoCheckResult empty() {
            return new PartitionInfoCheckResult(Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap());
        }

        private Range<PartitionKey> getRange(long partitionId) {
            return idToRange.get(partitionId);
        }

        private List<LiteralExpr> getLiteralExprValues(long partitionId) {
            return idToLiteralExprValues.get(partitionId);
        }

        private List<List<LiteralExpr>> getMultiLiteralExprValues(long partitionId) {
            return idToMultiLiteralExprValues.get(partitionId);
        }
    }

    private PartitionInfoCheckResult checkPartitionInfo(PartitionInfo partitionInfo, OlapTable olapTable,
                                                        List<Pair<Partition, PartitionDesc>> partitionsToAdd,
                                                        boolean isTempPartition) throws DdlException {
        if (partitionInfo instanceof RangePartitionInfo rangePartitionInfo) {
            Map<Long, Range<PartitionKey>> idToRange = rangePartitionInfo
                    .checkNewRangePartitionDescs(olapTable.getIdToColumn(), partitionsToAdd, isTempPartition);
            return new PartitionInfoCheckResult(idToRange, Collections.emptyMap(), Collections.emptyMap());
        } else if (partitionInfo instanceof ListPartitionInfo listPartitionInfo) {
            Map<Long, List<LiteralExpr>> idToLiteralExprValues = Maps.newHashMapWithExpectedSize(partitionsToAdd.size());
            Map<Long, List<List<LiteralExpr>>> idToMultiLiteralExprValues =
                    Maps.newHashMapWithExpectedSize(partitionsToAdd.size());
            listPartitionInfo.checkNewListPartitionDescs(olapTable.getIdToColumn(),
                    partitionsToAdd,
                    idToLiteralExprValues,
                    idToMultiLiteralExprValues);
            return new PartitionInfoCheckResult(Collections.emptyMap(), idToLiteralExprValues, idToMultiLiteralExprValues);
        } else {
            throw new DdlException("Only support adding partition to range/list partitioned table");
        }
    }

    private void updatePartitionInfo(PartitionInfo partitionInfo, List<Pair<Partition, PartitionDesc>> partitionsToAdd,
                                     boolean isTempPartition, OlapTable olapTable,
                                     PartitionInfoCheckResult checkResult) {
        if (partitionInfo instanceof RangePartitionInfo rangePartitionInfo) {
            for (Pair<Partition, PartitionDesc> entry : partitionsToAdd) {
                Partition partition = entry.first;
                if (isTempPartition) {
                    olapTable.addTempPartition(partition);
                } else {
                    olapTable.addPartition(partition);
                }
                PartitionDesc partitionDesc = entry.second;
                Range<PartitionKey> range = checkResult.getRange(partition.getId());
                Preconditions.checkNotNull(range, "range should be checked before update");
                rangePartitionInfo.addPartition(partition.getId(), isTempPartition, range,
                        partitionDesc.getPartitionDataProperty(), partitionDesc.getReplicationNum(),
                        partitionDesc.getDataCacheInfo());
            }
        } else if (partitionInfo instanceof ListPartitionInfo listPartitionInfo) {
            for (Pair<Partition, PartitionDesc> entry : partitionsToAdd) {
                Partition partition = entry.first;
                if (isTempPartition) {
                    olapTable.addTempPartition(partition);
                } else {
                    olapTable.addPartition(partition);
                }
                long partitionId = partition.getId();
                PartitionDesc partitionDesc = entry.second;
                listPartitionInfo.addPartition(partitionId, partitionDesc.getPartitionDataProperty(),
                        partitionDesc.getReplicationNum(), partitionDesc.getDataCacheInfo());
                listPartitionInfo.setIdToIsTempPartition(partitionId, isTempPartition);
                if (partitionDesc instanceof MultiItemListPartitionDesc multiItemListPartitionDesc) {
                    List<List<String>> multiValues = multiItemListPartitionDesc.getMultiValues();
                    listPartitionInfo.setMultiValues(partitionId, multiValues);
                    List<List<LiteralExpr>> multiLiteralExprValues = checkResult.getMultiLiteralExprValues(partitionId);
                    listPartitionInfo.setDirectMultiLiteralExprValues(partitionId, multiLiteralExprValues);
                } else if (partitionDesc instanceof SingleItemListPartitionDesc singleItemListPartitionDesc) {
                    List<String> values = singleItemListPartitionDesc.getValues();
                    listPartitionInfo.setValues(partitionId, values);
                    List<LiteralExpr> literalExprValues = checkResult.getLiteralExprValues(partitionId);
                    listPartitionInfo.setDirectLiteralExprValues(partitionId, literalExprValues);
                }
            }
        }
    }

    private void cleanExistPartitionNameSet(Set<String> existPartitionNameSet,
                                            HashMap<String, Set<Long>> partitionNameToTabletSet) {
        Set<Long> allTabletIds = Sets.newHashSet();
        for (String partitionName : existPartitionNameSet) {
            Set<Long> existPartitionTabletSet = partitionNameToTabletSet.get(partitionName);
            if (existPartitionTabletSet == null) {
                // should not happen
                continue;
            }
            // createPartitionWithIndices create duplicate tablet that if not exists scenario
            // so here need to clean up those created tablets which partition already exists from invert index
            allTabletIds.addAll(existPartitionTabletSet);
        }
        GlobalStateMgr.getCurrentState().getTabletInvertedIndex().deleteTablets(allTabletIds);
    }

    private void cleanTabletIdSetForAll(Set<Long> tabletIdSetForAll) {
        // Cleanup of shards for LakeTable is taken care by ShardDeleter
        GlobalStateMgr.getCurrentState().getTabletInvertedIndex().deleteTablets(tabletIdSetForAll);
    }

    private void checkPartitionNum(OlapTable olapTable, int newPartitionNum) throws DdlException {
        if (olapTable.getNumberOfPartitions() + (long) newPartitionNum > Config.max_partition_number_per_table) {
            throw new DdlException("Table " + olapTable.getName() + " created partitions exceeded the maximum limit: " +
                    Config.max_partition_number_per_table + ". You can modify this restriction on by setting" +
                    " max_partition_number_per_table larger.");
        }
    }

    private void addPartitions(ConnectContext ctx, Database db, String tableName, List<PartitionDesc> partitionDescs,
                               boolean isTempPartition, DistributionDesc distributionDesc) throws DdlException {
        DistributionInfo distributionInfo;
        OlapTable olapTable = checkTableForAddPartitions(db, tableName);
        OlapTable copiedTable;
        ColocateTableIndex.GroupId metaGroupColocateGroupId;

        Locker locker = new Locker();
        locker.lockTableWithIntensiveDbLock(db.getId(), olapTable.getId(), LockType.READ);
        Set<String> checkExistPartitionName = Sets.newConcurrentHashSet();
        try {

            // get partition info
            PartitionInfo partitionInfo = olapTable.getPartitionInfo();

            // check partition type
            checkPartitionType(partitionInfo);

            // resolve which of the requested partitions already exist, so that the partition num check below
            // only counts the ones this batch would really add
            checkExistPartitionName = CatalogUtils.checkPartitionNameExistForAddPartitions(olapTable, partitionDescs);

            // check partition num; temp partitions are not held in idToPartition, so they are counted by
            // neither side of the comparison
            checkPartitionNum(olapTable,
                    isTempPartition ? 0 : partitionDescs.size() - checkExistPartitionName.size());

            // get distributionInfo
            distributionInfo = getDistributionInfo(olapTable, distributionDesc).copy();
            // Auto-bucket is filled per partition in createPartitionMap using that partition's
            // replication_num. Colocate still needs a concrete bucket count before checkDistribution.
            if (colocateTableIndex.isColocateTable(olapTable.getId())) {
                olapTable.inferDistribution(distributionInfo);
                checkColocation(db, olapTable, distributionInfo, partitionDescs);
            }
            // Snapshot the colocation meta group that the lock-free tablet creation below pins the new
            // shards to; re-validated under the WRITE lock before commit.
            metaGroupColocateGroupId = colocateTableIndex.getMetaGroupColocateGroupId(olapTable.getId());
            copiedTable = AnalyzerUtils.getShadowCopyTable(olapTable);
            copiedTable.setDefaultDistributionInfo(distributionInfo);
        } finally {
            locker.unLockTableWithIntensiveDbLock(db.getId(), olapTable.getId(), LockType.READ);
        }

        Preconditions.checkNotNull(distributionInfo);
        Preconditions.checkNotNull(olapTable);
        Preconditions.checkNotNull(copiedTable);

        // create partition outside db lock
        checkDataProperty(partitionDescs);

        Set<Long> tabletIdSetForAll = Sets.newHashSet();
        HashMap<String, Set<Long>> partitionNameToTabletSet = Maps.newHashMap();
        try {
            // create partition list
            List<Pair<Partition, PartitionDesc>> newPartitions =
                    createPartitionMap(db, copiedTable, partitionDescs, partitionNameToTabletSet, tabletIdSetForAll,
                            checkExistPartitionName, ctx.getCurrentComputeResource());

            // build partitions
            List<Partition> partitionList = newPartitions.stream().map(x -> x.first).toList();
            List<PhysicalPartition> physicalPartitions = partitionList.stream().map(Partition::getSubPartitions)
                    .flatMap(Collection::stream).collect(Collectors.toList());
            buildPartitions(db, copiedTable, physicalPartitions, ctx.getCurrentComputeResource());

            // check again
            if (!locker.lockTableAndCheckDbExist(db, olapTable.getId(), LockType.WRITE)) {
                throw new DdlException("db " + db.getFullName()
                        + "(" + db.getId() + ") has been dropped");
            }
            Set<String> existPartitionNameSet = Sets.newHashSet();
            try {
                // Use ID-based lookup to ensure we get the same table we locked,
                // avoiding lock leak when a concurrent SWAP changes the name-to-table mapping.
                olapTable = checkTableForAddPartitions(db, olapTable.getId());
                existPartitionNameSet = CatalogUtils.checkPartitionNameExistForAddPartitions(olapTable,
                        partitionDescs);
                if (!existPartitionNameSet.isEmpty()) {
                    for (String partitionName : existPartitionNameSet) {
                        LOG.info("add partition[{}] which already exists", partitionName);
                    }
                }

                Set<String> finalExistPartitionNameSet = existPartitionNameSet;
                List<Pair<Partition, PartitionDesc>> partitionsToAdd = newPartitions.stream()
                        .filter(entry -> !finalExistPartitionNameSet.contains(entry.first.getName()))
                        .collect(Collectors.toList());
                if (partitionsToAdd.isEmpty()) {
                    return;
                }

                // re-check the partition num: the count checked under the READ lock above is stale as soon as
                // that lock is dropped, and this WRITE lock is the one the batch commits under
                checkPartitionNum(olapTable, isTempPartition ? 0 : partitionsToAdd.size());

                // check if meta changed
                checkIfMetaChange(olapTable, copiedTable, tableName);
                checkIfColocateMetaGroupChange(olapTable, metaGroupColocateGroupId, tableName);

                // get partition info
                PartitionInfo partitionInfo = olapTable.getPartitionInfo();

                // check partition type
                checkPartitionType(partitionInfo);

                PartitionInfoCheckResult checkResult =
                        checkPartitionInfo(olapTable.getPartitionInfo(), olapTable, partitionsToAdd, isTempPartition);

                List<PartitionPersistInfoV2> partitionInfoV2List = genPartitionInfoList(
                        db, olapTable, partitionsToAdd, partitionInfo, checkResult, isTempPartition);
                AddPartitionsInfoV2 infos = new AddPartitionsInfoV2(partitionInfoV2List);
                OlapTable finalOlapTable = olapTable;
                GlobalStateMgr.getCurrentState().getEditLog().logAddPartitions(infos, wal -> {
                    updatePartitionInfo(partitionInfo, partitionsToAdd, isTempPartition, finalOlapTable, checkResult);
                    try {
                        colocateTableIndex.updateLakeTableColocationInfo(finalOlapTable, true, null);
                    } catch (DdlException e) {
                        LOG.info("table {} update colocation info failed when add partition, {}",
                                finalOlapTable.getId(), e.getMessage());
                    }
                });

                for (PartitionPersistInfoV2 infoV2 : partitionInfoV2List) {
                    LOG.info("succeed in creating partition[{}], name: {}, temp: {}", infoV2.getPartition().getId(),
                            infoV2.getPartition().getName(), isTempPartition);
                }
            } finally {
                cleanExistPartitionNameSet(existPartitionNameSet, partitionNameToTabletSet);
                locker.unLockTableWithIntensiveDbLock(db.getId(), olapTable.getId(), LockType.WRITE);
            }
        } catch (DdlException e) {
            cleanTabletIdSetForAll(tabletIdSetForAll);
            throw e;
        }
    }

    private List<PartitionPersistInfoV2> genPartitionInfoList(Database db,
                                                              OlapTable olapTable,
                                                              List<Pair<Partition, PartitionDesc>> partitionsToAdd,
                                                              PartitionInfo partitionInfo,
                                                              PartitionInfoCheckResult checkResult,
                                                              boolean isTempPartition) {
        List<PartitionPersistInfoV2> partitionInfoV2List =
                Lists.newArrayListWithCapacity(partitionsToAdd.size());
        if (partitionInfo.isRangePartition()) {
            for (Pair<Partition, PartitionDesc> entry : partitionsToAdd) {
                Partition partition = entry.first;
                PartitionDesc partitionDesc = entry.second;
                Range<PartitionKey> range = checkResult.getRange(partition.getId());
                Preconditions.checkNotNull(range, "range should be checked before logging");
                PartitionPersistInfoV2 info = new RangePartitionPersistInfo(db.getId(), olapTable.getId(), partition,
                        partitionDesc.getPartitionDataProperty(),
                        partitionDesc.getReplicationNum(),
                        isTempPartition,
                        range,
                        partitionDesc.getDataCacheInfo());
                partitionInfoV2List.add(info);
            }
        } else if (partitionInfo.getType() == PartitionType.LIST) {
            for (Pair<Partition, PartitionDesc> entry : partitionsToAdd) {
                Partition partition = entry.first;
                PartitionDesc partitionDesc = entry.second;
                List<String> values = null;
                List<List<String>> multiValues = null;
                if (partitionDesc instanceof MultiItemListPartitionDesc) {
                    multiValues = ((MultiItemListPartitionDesc) partitionDesc).getMultiValues();
                } else if (partitionDesc instanceof SingleItemListPartitionDesc) {
                    values = ((SingleItemListPartitionDesc) partitionDesc).getValues();
                }
                PartitionPersistInfoV2 info = new ListPartitionPersistInfo(db.getId(), olapTable.getId(), partition,
                        partitionDesc.getPartitionDataProperty(),
                        partitionDesc.getReplicationNum(),
                        isTempPartition,
                        values,
                        multiValues,
                        partitionDesc.getDataCacheInfo());
                partitionInfoV2List.add(info);
            }
        }
        return partitionInfoV2List;
    }

    public void replayAddPartition(PartitionPersistInfoV2 info) throws DdlException {
        Database db = this.getDb(info.getDbId());
        try (AutoCloseableLock ignore = new AutoCloseableLock(db.getId(), info.getTableId(), LockType.WRITE)) {
            OlapTable olapTable = (OlapTable) getTable(db.getId(), info.getTableId());
            Partition partition = info.getPartition();

            PartitionInfo partitionInfo = olapTable.getPartitionInfo();
            if (info.isTempPartition()) {
                olapTable.addTempPartition(partition);
            } else {
                olapTable.addPartition(partition);
            }

            PartitionType partitionType = partitionInfo.getType();
            if (partitionType == PartitionType.LIST) {
                try {
                    ((ListPartitionInfo) partitionInfo).unprotectHandleNewPartitionDesc(
                            olapTable.getIdToColumn(), info.asListPartitionPersistInfo());
                } catch (AnalysisException e) {
                    throw new DdlException(e.getMessage());
                }
            } else if (partitionInfo.isRangePartition()) {
                ((RangePartitionInfo) partitionInfo).unprotectHandleNewSinglePartitionDesc(
                        info.asRangePartitionPersistInfo());
            } else if (partitionType == PartitionType.UNPARTITIONED) {
                // insert overwrite job will create temp partition and replace the single partition.
                partitionInfo.addPartition(partition.getId(), info.getDataProperty(), info.getReplicationNum(),
                        info.getDataCacheInfo());
            } else {
                throw new DdlException("Unsupported partition type: " + partitionType.name());
            }

            if (!isCheckpointThread()) {
                // add to inverted index
                TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
                PhysicalPartition physicalPartition = partition.getDefaultPhysicalPartition();
                for (MaterializedIndex index : physicalPartition.getAllMaterializedIndices(IndexExtState.ALL)) {
                    TabletMeta tabletMeta = new TabletMeta(info.getDbId(), info.getTableId(), physicalPartition.getId(),
                            index.getId(), info.getDataProperty().getStorageMedium());
                    for (Tablet tablet : index.getTablets()) {
                        long tabletId = tablet.getId();
                        invertedIndex.addTablet(tabletId, tabletMeta);
                        // modify some logic
                        if (tablet instanceof LocalTablet) {
                            for (Replica replica : ((LocalTablet) tablet).getImmutableReplicas()) {
                                invertedIndex.addReplica(tabletId, replica);
                            }
                        }
                    }
                }
            }
        }
    }

    @Override
    public void dropPartition(Database db, Table table, DropPartitionClause clause) throws DdlException {
        dropPartition(db, table, clause, 0L);
    }

    /**
     * Same as {@link #dropPartition(Database, Table, DropPartitionClause)}, but a force drop keeps the
     * dropped partitions' tablets in the recycle bin, non-recoverable, for `retentionPeriod` seconds, so
     * that statements already running against them can finish.
     */
    public void dropPartition(Database db, Table table, DropPartitionClause clause, long retentionPeriod)
            throws DdlException {
        CatalogUtils.checkTableExist(db, table.getName());
        Locker locker = new Locker();
        OlapTable olapTable = (OlapTable) table;
        Preconditions.checkArgument(locker.isDbWriteLockHeldByCurrentThread(db));
        PartitionInfo partitionInfo = olapTable.getPartitionInfo();
        boolean isTempPartition = clause.isTempPartition();
        boolean isDropAll = clause.isDropAll();
        long dbId = db.getId();
        long tableId = olapTable.getId();
        EditLog editLog = GlobalStateMgr.getCurrentState().getEditLog();

        if (olapTable.getState() != OlapTable.OlapTableState.NORMAL
                && olapTable.getState() != OlapTable.OlapTableState.TABLET_RESHARD) {
            throw InvalidOlapTableStateException.of(olapTable.getState(), olapTable.getName());
        }

        if (isDropAll && isTempPartition) {
            DropPartitionsInfo info =
                    new DropPartitionsInfo(dbId, tableId, true, clause.isForceDrop(), null, true);
            editLog.logDropPartitions(info, wal -> olapTable.dropAllTempPartitions());
            LOG.info("succeed in dropping all partitions, db: {}, table: {}, is temp: {}, is force: {}",
                    db.getFullName(), olapTable.getName(), true, clause.isForceDrop());
            return;
        }

        if (!partitionInfo.isRangePartition() && partitionInfo.getType() != PartitionType.LIST) {
            throw new DdlException("Alter table [" + olapTable.getName() + "] failed. Not a partitioned table");
        }

        List<String> existPartitions = Lists.newArrayList();
        List<String> notExistPartitions = Lists.newArrayList();
        for (String partitionName : clause.getResolvedPartitionNames()) {
            if (olapTable.checkPartitionNameExist(partitionName, isTempPartition)) {
                existPartitions.add(partitionName);
            } else {
                notExistPartitions.add(partitionName);
            }
        }
        if (CollectionUtils.isNotEmpty(notExistPartitions)) {
            if (clause.isSetIfExists()) {
                LOG.info("drop partition[{}] which does not exist", notExistPartitions);
            } else {
                ErrorReport.reportDdlException(ErrorCode.ERR_DROP_PARTITION_NON_EXISTENT, notExistPartitions);
            }
        }
        if (CollectionUtils.isEmpty(existPartitions)) {
            return;
        }

        if (!isTempPartition && !clause.isForceDrop()) {
            List<Partition> partitions = new ArrayList<>(existPartitions.size());
            for (String partitionName : existPartitions) {
                partitions.add(olapTable.getPartition(partitionName));
            }
            // A partition dropped without FORCE can be recovered. A committed load has already taken a version of the
            // partition, and its publish may skip the partition while the partition is dropped. The recovered partition
            // would then miss that version, or have it visible without the data of the load.
            Set<Long> partitionIdsWithCommittedTxn =
                    PartitionUtils.getPartitionsWithCommittedNotVisibleTxn(dbId, tableId, partitions);
            for (Partition partition : partitions) {
                if (partitionIdsWithCommittedTxn.contains(partition.getId())) {
                    throw new DdlException(
                            "There are still some transactions in the COMMITTED state waiting to be completed." +
                                    " The partition [" + partition.getName() +
                                    "] cannot be dropped. If you want to forcibly drop(cannot be recovered)," +
                                    " please use \"DROP PARTITION <partition> FORCE\".");
                }
                // A tablet split or merge reserves its publish version without registering a transaction,
                // so the check above cannot see it, and a recovered partition would sit below that version.
                for (PhysicalPartition physicalPartition : partition.getSubPartitions()) {
                    if (stateMgr.getTabletReshardJobMgr()
                            .isPhysicalPartitionReshardingLocked(olapTable, physicalPartition.getId())) {
                        throw new DdlException("A tablet split or merge is in progress on the partition [" +
                                partition.getName() + "]. Wait until it completes, or use " +
                                "\"DROP PARTITION <partition> FORCE\" to drop it forcibly (cannot be recovered).");
                    }
                }
            }
        }

        DropPartitionsInfo info = new DropPartitionsInfo(dbId, tableId, isTempPartition, clause.isForceDrop(),
                existPartitions, false, retentionPeriod);
        editLog.logDropPartitions(info, wal -> {
            dropPartitionInternal(olapTable, db, existPartitions, isTempPartition, clause.isForceDrop(), retentionPeriod);
        });

        if (!isTempPartition) {
            LoadJobMVListener.INSTANCE.onTableDataChange(db, olapTable);
        }
        LOG.info("succeed in dropping partitions[{}], db: {}, table: {}, is temp : {}, is force : {}, " +
                        "retention period : {}s", existPartitions,
                db.getFullName(), olapTable.getName(),
                isTempPartition,
                clause.isForceDrop(),
                retentionPeriod);
    }

    protected void dropPartitionInternal(OlapTable olapTable,
                                       Database db,
                                       List<String> partitionNames,
                                       boolean isTempPartition,
                                       boolean isForceDrop,
                                       long retentionPeriod) {
        PartitionInfo partitionInfo = olapTable.getPartitionInfo();
        for (String partitionName : partitionNames) {
            // drop
            if (isTempPartition) {
                olapTable.dropTempPartition(partitionName, true);
            } else {
                Range<PartitionKey> partitionRange = null;
                Partition partition = olapTable.getPartition(partitionName);
                if (partition != null) {
                    GlobalStateMgr.getCurrentState().getAnalyzeMgr().recordDropPartition(partition.getId());
                    if (partitionInfo instanceof RangePartitionInfo) {
                        partitionRange = ((RangePartitionInfo) partitionInfo).getRange(partition.getId());
                    }
                }
                olapTable.dropPartition(db.getId(), partitionName, isForceDrop, retentionPeriod);
                if (olapTable instanceof MaterializedView mv) {
                    try {
                        SyncPartitionUtils.dropBaseVersionMeta(mv, partitionName, partitionRange);
                    } catch (Exception e) {
                        LOG.warn("failed to drop base version meta for mv {}, partition {}",
                                mv.getName(), partitionName, e);
                    }
                }
            }
        }
    }

    public void replayDropPartition(DropPartitionInfo info) {
        Database db = this.getDb(info.getDbId());
        try (AutoCloseableLock ignore = new AutoCloseableLock(db.getId(), info.getTableId(), LockType.WRITE)) {
            OlapTable olapTable = (OlapTable) getTable(db.getId(), info.getTableId());
            if (info.isTempPartition()) {
                olapTable.dropTempPartition(info.getPartitionName(), true);
            } else {
                olapTable.dropPartition(info.getDbId(), info.getPartitionName(), info.isForceDrop());
            }
        }
    }

    public void replayDropPartitions(DropPartitionsInfo info) {
        Database db = this.getDb(info.getDbId());
        try (AutoCloseableLock ignore = new AutoCloseableLock(db.getId(), info.getTableId(), LockType.WRITE)) {
            LOG.info("Begin to unprotect drop partitions. db = " + info.getDbId()
                    + " table = " + info.getTableId()
                    + " partitionNames = " + info.getPartitionNames()
                    + " isTempPartition = " + info.isTempPartition()
                    + " isForceDrop = " + info.isForceDrop()
                    + " isDropAll = " + info.isDropAll()
                    + " retentionPeriod = " + info.getRetentionPeriod());
            List<String> partitionNames = info.getPartitionNames();
            OlapTable olapTable = (OlapTable) getTable(db.getId(), info.getTableId());
            boolean isTempPartition = info.isTempPartition();
            long dbId = info.getDbId();
            boolean isForceDrop = info.isForceDrop();
            boolean isDropAll = info.isDropAll();
            long retentionPeriod = info.getRetentionPeriod();
            if (isDropAll && isTempPartition) {
                olapTable.dropAllTempPartitions();
                return;
            }
            partitionNames.stream().forEach(partitionName -> {
                if (isTempPartition) {
                    olapTable.dropTempPartition(partitionName, true);
                } else {
                    olapTable.dropPartition(dbId, partitionName, isForceDrop, retentionPeriod);
                }
            });
        }
    }

    public void replayErasePartition(long partitionId) throws DdlException {
        recycleBin.replayErasePartition(partitionId);
    }

    public void replayRecoverPartition(RecoverInfo info) {
        long dbId = info.getDbId();
        Database db = getDb(dbId);
        try (AutoCloseableLock ignore = new AutoCloseableLock(db.getId(), info.getTableId(), LockType.WRITE)) {
            Table table = getTable(db.getId(), info.getTableId());
            recycleBin.replayRecoverPartition((OlapTable) table, info.getPartitionId());
        }
    }

    public void replayModifyPartitionVacuumState(PartitionVacuumStateInfo info) {
        Database db = getDb(info.getDbId());
        if (db == null) {
            return;
        }
        try (AutoCloseableLock ignore = new AutoCloseableLock(db.getId(), info.getTableId(), LockType.WRITE)) {
            Table table = getTable(db.getId(), info.getTableId());
            if (!(table instanceof OlapTable)) {
                return;
            }
            PhysicalPartition partition = ((OlapTable) table).getPhysicalPartition(info.getPhysicalPartitionId());
            if (partition != null) {
                partition.setVacuumState(info.getVacuumState());
                // lastSuccVacuumVersion has no dedicated edit log (image-only); it equals the completed pass
                // floor, which is also carried here as VacuumState.minRetainedVersion. Restore it from the
                // replayed state so a frequent FE restart/failover (before the next image) keeps the vacuum
                // watermark and shouldVacuum's "already caught up" skip, instead of reverting to a stale image
                // value and re-vacuuming every already-drained partition after each restart.
                long replayedFloor = info.getVacuumState().getMinRetainedVersion();
                if (replayedFloor > partition.getLastSuccVacuumVersion()) {
                    partition.setLastSuccVacuumVersion(replayedFloor);
                }
                // The switch-clearing is image-only too: the SET (by the alter) is journaled but the CLEAR
                // (setMetadataSwitchVersion(0) in the vacuum) is not, so a failover replays the alter's set
                // and reverts the clear -- pinning min_retain at the switch forever, leaving everything above
                // it un-vacuumable. Re-derive the clear from the durable pass floor: once the pass has drained
                // down to (>=) the switch version, the switch has served its purpose and is cleared.
                if (partition.getMetadataSwitchVersion() != 0
                        && replayedFloor >= partition.getMetadataSwitchVersion()) {
                    partition.setMetadataSwitchVersion(0);
                }
            }
        }
    }

    private PhysicalPartition createPhysicalPartition(Database db, OlapTable olapTable,
                                                      Partition partition, ComputeResource computeResource) throws DdlException {
        long partitionId = partition.getId();
        PartitionInfo partitionInfo = olapTable.getPartitionInfo();
        short replicationNum = partitionInfo.getReplicationNum(partitionId);
        DistributionInfo distributionInfo = olapTable.getDefaultDistributionInfo().copy();
        olapTable.inferDistribution(distributionInfo, replicationNum);
        // create sub partition
        Map<Long, MaterializedIndex> indexMap = new HashMap<>();
        // physical partitions in the same logical partition use the same shard_group_id,
        // so that the shards of this logical partition are more evenly distributed.
        long shardGroupId = partition.getDefaultPhysicalPartition().getLatestBaseIndex().getShardGroupId();
        for (long indexMetaId : olapTable.getIndexMetaIdToMeta().keySet()) {
            // initially, index id and index meta id are the same
            MaterializedIndex rollup = new MaterializedIndex(indexMetaId, MaterializedIndex.IndexState.NORMAL, shardGroupId);
            indexMap.put(indexMetaId, rollup);
        }

        long id = GlobalStateMgr.getCurrentState().getNextId();
        PhysicalPartition physicalPartition = new PhysicalPartition(
                id, partition.getId(), indexMap.get(olapTable.getBaseIndexMetaId()));
        // Assigned here rather than in the constructor: the GTID generator may only be called on
        // the leader, and constructors also run where a partition is rebuilt from stored metadata.
        physicalPartition.setVersionEpoch(GlobalStateMgr.getCurrentState().getGtidGenerator().nextGtid());
        // set ShardGroupId to partition for rollback to old version
        physicalPartition.setShardGroupId(shardGroupId);
        physicalPartition.setBucketNum(distributionInfo.getBucketNum());

        TStorageMedium storageMedium = partitionInfo.getDataProperty(partitionId).getStorageMedium();
        for (Map.Entry<Long, MaterializedIndex> entry : indexMap.entrySet()) {
            MaterializedIndex index = entry.getValue();
            Set<Long> tabletIdSet = new HashSet<>();

            // create tablets
            TabletMeta tabletMeta =
                    new TabletMeta(db.getId(), olapTable.getId(), id, index.getId(),
                            storageMedium, olapTable.isCloudNativeTableOrMaterializedView());

            if (olapTable.isCloudNativeTableOrMaterializedView()) {
                createLakeTablets(olapTable, id, index.getShardGroupId(), index, distributionInfo,
                        tabletMeta, tabletIdSet, computeResource);
            } else {
                createOlapTablets(olapTable, index, Replica.ReplicaState.NORMAL, distributionInfo,
                        physicalPartition.getVisibleVersion(), replicationNum, tabletMeta, tabletIdSet);
            }
            if (index.getMetaId() != olapTable.getBaseIndexMetaId()) {
                // add rollup index to partition
                physicalPartition.createRollupIndex(index);
            }
        }

        return physicalPartition;
    }

    public void addSubPartitions(Database db, OlapTable table, Partition partition,
                                 int numSubPartition, ComputeResource computeResource) throws DdlException {
        addSubPartitions(db, table, partition, numSubPartition, 0, computeResource);
    }

    public void addSubPartitions(Database db, OlapTable table, Partition partition,
                                 int numSubPartition, int bucketNum,
                                 ComputeResource computeResource) throws DdlException {
        try {
            table.setAutomaticBucketing(true);

            OlapTable olapTable = checkTable(db, table.getId());
            OlapTable copiedTable;

            Locker locker = new Locker();
            locker.lockTableWithIntensiveDbLock(db.getId(), olapTable.getId(), LockType.READ);
            try {

                if (partition.getDistributionInfo().getType() != DistributionInfo.DistributionInfoType.RANDOM) {
                    throw new DdlException("Only support adding physical partition to random distributed table");
                }

                copiedTable = AnalyzerUtils.getShadowCopyTable(olapTable);
            } finally {
                locker.unLockTableWithIntensiveDbLock(db.getId(), olapTable.getId(), LockType.READ);
            }

            // Set user-specified bucket number on the copied table (thread-safe, no impact on the original table)
            if (bucketNum > 0) {
                copiedTable.setMutableBucketNum(bucketNum);
            }

            Preconditions.checkNotNull(olapTable);
            Preconditions.checkNotNull(copiedTable);

            List<PhysicalPartition> subPartitions = new ArrayList<>();
            // create physical partition
            for (int i = 0; i < numSubPartition; i++) {
                PhysicalPartition subPartition = createPhysicalPartition(db, copiedTable, partition, computeResource);
                subPartitions.add(subPartition);
            }

            // build partitions
            buildPartitions(db, copiedTable, subPartitions, computeResource);

            // check again
            if (!locker.lockTableAndCheckDbExist(db, olapTable.getId(), LockType.WRITE)) {
                throw new DdlException("db " + db.getFullName()
                        + "(" + db.getId() + ") has been dropped");
            }
            try {
                olapTable = checkTable(db, table.getId());
                // check if meta changed
                checkIfMetaChange(olapTable, copiedTable, table.getName());

                if (olapTable.getPartition(partition.getId()) == null) {
                    throw new DdlException("Partition[" + partition.getName() + "]' has been dropped.");
                }

                List<PhysicalPartitionPersistInfoV2> partitionInfoV2List = Lists.newArrayList();
                for (PhysicalPartition subPartition : subPartitions) {
                    PhysicalPartitionPersistInfoV2 info =
                            new PhysicalPartitionPersistInfoV2(db.getId(), olapTable.getId(), partition.getId(), subPartition);
                    partitionInfoV2List.add(info);
                }
                AddSubPartitionsInfoV2 infos = new AddSubPartitionsInfoV2(partitionInfoV2List);
                final OlapTable finalOlapTable = olapTable;
                GlobalStateMgr.getCurrentState().getEditLog().logAddSubPartitions(infos, wal -> {
                    for (PhysicalPartition subPartition : subPartitions) {
                        // add sub partition
                        partition.addSubPartition(subPartition);
                        finalOlapTable.addPhysicalPartition(subPartition);
                    }

                    finalOlapTable.setShardGroupChanged(true);
                });

                for (PhysicalPartition subPartition : subPartitions) {
                    LOG.info("succeed in creating sub partitions[{}]", subPartition);
                }
            } finally {
                locker.unLockTableWithIntensiveDbLock(db.getId(), olapTable.getId(), LockType.WRITE);
            }
        } finally {
            table.setAutomaticBucketing(false);
        }
    }

    /**
     * Add a new physical partition to an existing logical partition.
     * This method is designed to be called via admin execute script for cross-cluster
     * data replication scenarios.
     *
     *
     * @param dbName        the database name
     * @param tableName     the table name
     * @param partitionName the partition name (null for non-partitioned table)
     * @param bucketNum     the bucket number (0 to use system default)
     */
    public void addPhysicalPartition(String dbName, String tableName, String partitionName,
                                     int bucketNum) throws DdlException {
        addPhysicalPartition(dbName, tableName, partitionName, bucketNum, 1);
    }

    /**
     * Add {@code count} new physical partitions to an existing logical partition, each with the
     * given bucket number, persisted in a single batch. Calling this with {@code count == 1} is
     * equivalent to the 4-argument overload. Designed to be called via admin execute script for
     * cross-cluster data replication scenarios that need to backfill many physical partitions on a
     * random-distribution table in one call instead of one per scheduling cycle.
     *
     * @param dbName        the database name
     * @param tableName     the table name
     * @param partitionName the partition name (null for non-partitioned table)
     * @param bucketNum     the bucket number (0 to use system default)
     * @param count         the number of physical partitions to add (must be {@code >= 1} and
     *                      {@code <= Config.max_partitions_in_one_batch})
     */
    public void addPhysicalPartition(String dbName, String tableName, String partitionName,
                                     int bucketNum, int count) throws DdlException {
        Database db = getDb(dbName);
        if (db == null) {
            throw new DdlException("Database '" + dbName + "' does not exist");
        }

        Table table = getTable(dbName, tableName);
        if (table == null) {
            throw new DdlException("Table '" + tableName + "' does not exist in database '" + dbName + "'");
        }

        if (!(table instanceof OlapTable)) {
            throw new DdlException("Only OLAP table supports adding physical partition");
        }

        OlapTable olapTable = (OlapTable) table;

        // Check if the table uses random distribution
        if (olapTable.getDefaultDistributionInfo().getType() != DistributionInfo.DistributionInfoType.RANDOM) {
            throw new DdlException("Only random distribution table supports adding physical partition");
        }

        Partition partition;
        if (partitionName == null) {
            // For non-partitioned table, get the single partition
            if (olapTable.getPartitionInfo().isPartitioned()) {
                throw new DdlException("Partition name must be specified for partitioned table");
            }
            Collection<Partition> partitions = olapTable.getPartitions();
            if (partitions.size() != 1) {
                throw new DdlException("Non-partitioned table should have exactly one partition");
            }
            partition = partitions.iterator().next();
        } else {
            partition = olapTable.getPartition(partitionName);
            if (partition == null) {
                throw new DdlException("Partition '" + partitionName + "' does not exist");
            }
        }

        // Validate distribution type at partition level
        if (partition.getDistributionInfo().getType() != DistributionInfo.DistributionInfoType.RANDOM) {
            throw new DdlException("Only random distribution table supports adding physical partition");
        }

        if (bucketNum < 0) {
            throw new DdlException("Bucket number must be non-negative");
        }

        if (bucketNum > Config.max_bucket_number_per_partition) {
            throw new DdlException("Bucket number exceeds maximum allowed: " + Config.max_bucket_number_per_partition);
        }

        if (count < 1) {
            throw new DdlException("Count must be at least 1");
        }

        if (count > Config.max_partitions_in_one_batch) {
            throw new DdlException(String.format(
                    "Count %d exceeds the maximum number of physical partitions allowed in one batch: %d. " +
                            "You can modify this restriction by setting max_partitions_in_one_batch larger.",
                    count, Config.max_partitions_in_one_batch));
        }

        // Get compute resource
        long warehouseId = ConnectContext.get() != null
                ? ConnectContext.get().getCurrentWarehouseId()
                : WarehouseManager.DEFAULT_WAREHOUSE_ID;
        final WarehouseManager warehouseManager = GlobalStateMgr.getCurrentState().getWarehouseMgr();
        final CRAcquireContext acquireContext = CRAcquireContext.of(warehouseId);
        final ComputeResource computeResource = warehouseManager.acquireComputeResource(acquireContext);

        // Add `count` physical partitions with the specified bucket number, persisted in one batch.
        // The bucketNum is set on the shadow-copied table inside addSubPartitions,
        // so there is no concurrent safety issue with the original table object.
        addSubPartitions(db, olapTable, partition, count, bucketNum, computeResource);

        LOG.info("Successfully added {} physical partition(s) to partition '{}' in table '{}'",
                count, partition.getName(), olapTable.getName());
    }

    public void replayAddSubPartition(PhysicalPartitionPersistInfoV2 info) throws DdlException {
        Database db = this.getDb(info.getDbId());
        try (AutoCloseableLock ignore = new AutoCloseableLock(db.getId(), info.getTableId(), LockType.WRITE)) {
            OlapTable olapTable = (OlapTable) getTable(db.getId(), info.getTableId());
            if (olapTable == null) {
                LOG.warn("replay add sub partition failed, table is null, info: {}", info);
                return;
            }
            Partition partition = olapTable.getPartition(info.getPartitionId());
            if (partition == null) {
                LOG.warn("replay add sub partition failed, partition is null, info: {}", info);
                return;
            }
            PhysicalPartition physicalPartition = info.getPhysicalPartition();
            partition.addSubPartition(physicalPartition);
            // the shardGrouId may invalid when upgrade from old version
            if (olapTable.isCloudNativeTable()) {
                for (MaterializedIndex index : physicalPartition.getBaseIndices()) {
                    if (index.getShardGroupId() == PhysicalPartition.INVALID_SHARD_GROUP_ID) {
                        index.setShardGroupId(physicalPartition.getShardGroupId());
                    }
                }
            }
            olapTable.addPhysicalPartition(physicalPartition);

            if (!isCheckpointThread()) {
                // add to inverted index
                TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
                for (MaterializedIndex index : physicalPartition.getAllMaterializedIndices(IndexExtState.ALL)) {
                    TabletMeta tabletMeta = new TabletMeta(info.getDbId(), info.getTableId(),
                            physicalPartition.getId(), index.getId(), olapTable.getPartitionInfo().getDataProperty(
                            info.getPartitionId()).getStorageMedium(), false);
                    for (Tablet tablet : index.getTablets()) {
                        long tabletId = tablet.getId();
                        invertedIndex.addTablet(tabletId, tabletMeta);
                        // modify some logic
                        if (tablet instanceof LocalTablet) {
                            for (Replica replica : ((LocalTablet) tablet).getImmutableReplicas()) {
                                invertedIndex.addReplica(tabletId, replica);
                            }
                        }
                    }
                }
            }
        }
    }

    Partition createPartition(Database db, OlapTable table, long partitionId, String partitionName,
                              Long version, Set<Long> tabletIdSet, ComputeResource computeResource) throws DdlException {
        DistributionInfo distributionInfo = table.getDefaultDistributionInfo().copy();
        short replicationNum = table.getPartitionInfo().getReplicationNum(partitionId);
        table.inferDistribution(distributionInfo, replicationNum);

        return createPartition(db, table, partitionId, partitionName, version, tabletIdSet, distributionInfo, computeResource);
    }

    Partition createPartition(Database db, OlapTable table, long partitionId, String partitionName,
                              Long version, Set<Long> tabletIdSet, DistributionInfo distributionInfo,
                              ComputeResource computeResource) throws DdlException {
        PartitionInfo partitionInfo = table.getPartitionInfo();
        Map<Long, MaterializedIndex> indexMap = new HashMap<>();
        for (long indexMetaId : table.getIndexMetaIdToMeta().keySet()) {
            long shardGroupId = PhysicalPartition.INVALID_SHARD_GROUP_ID;
            if (table.isCloudNativeTableOrMaterializedView()) {
                // create shard group
                shardGroupId = GlobalStateMgr.getCurrentState().getStarOSAgent().
                        createShardGroup(db.getId(), table.getId(), partitionId, indexMetaId);
            }
            // initially, index id and index meta id are the same
            MaterializedIndex rollup = new MaterializedIndex(indexMetaId, MaterializedIndex.IndexState.NORMAL, shardGroupId);
            indexMap.put(indexMetaId, rollup);
        }

        Partition logicalPartition = new Partition(
                partitionId,
                partitionName,
                distributionInfo);

        long physicalPartitionId = GlobalStateMgr.getCurrentState().getNextId();
        PhysicalPartition physicalPartition = new PhysicalPartition(
                physicalPartitionId, partitionId, indexMap.get(table.getBaseIndexMetaId()));
        // Assigned here rather than in the constructor: the GTID generator may only be called on
        // the leader, and constructors also run where a partition is rebuilt from stored metadata.
        physicalPartition.setVersionEpoch(GlobalStateMgr.getCurrentState().getGtidGenerator().nextGtid());
        physicalPartition.setBucketNum(distributionInfo.getBucketNum());

        logicalPartition.addSubPartition(physicalPartition);

        // version
        if (version != null) {
            physicalPartition.updateVisibleVersion(version);
        }

        short replicationNum = partitionInfo.getReplicationNum(partitionId);
        TStorageMedium storageMedium = partitionInfo.getDataProperty(partitionId).getStorageMedium();
        for (Map.Entry<Long, MaterializedIndex> entry : indexMap.entrySet()) {
            MaterializedIndex index = entry.getValue();

            // create tablets
            TabletMeta tabletMeta =
                    new TabletMeta(db.getId(), table.getId(), physicalPartitionId, index.getId(),
                            storageMedium, table.isCloudNativeTableOrMaterializedView());

            if (table.isCloudNativeTableOrMaterializedView()) {
                createLakeTablets(table, physicalPartitionId, index.getShardGroupId(), index, distributionInfo,
                        tabletMeta, tabletIdSet, computeResource);
            } else {
                createOlapTablets(table, index, Replica.ReplicaState.NORMAL, distributionInfo,
                        physicalPartition.getVisibleVersion(), replicationNum, tabletMeta, tabletIdSet);
            }
            if (index.getMetaId() != table.getBaseIndexMetaId()) {
                // add rollup index to partition
                physicalPartition.createRollupIndex(index);
            } else {
                // base index set ShardGroupId for rollback to old version
                physicalPartition.setShardGroupId(index.getShardGroupId());
            }
        }

        return logicalPartition;
    }

    void buildPartitions(Database db, OlapTable table, List<PhysicalPartition> partitions,
                         ComputeResource computeResource) throws DdlException {
        buildPartitions(db, table, partitions, computeResource, false);
    }

    void buildPartitions(Database db, OlapTable table, List<PhysicalPartition> partitions,
                         ComputeResource computeResource, boolean backfill) throws DdlException {
        if (partitions.isEmpty()) {
            return;
        }
        int numAliveNodes = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getAliveBackendNumber();

        if (RunMode.isSharedDataMode()) {
            numAliveNodes = 0;
            final WarehouseManager warehouseManager = GlobalStateMgr.getCurrentState().getWarehouseMgr();
            final List<Long> computeNodeIds = warehouseManager.getAllComputeNodeIds(computeResource);
            for (long nodeId : computeNodeIds) {
                if (GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getBackendOrComputeNode(nodeId).isAlive()) {
                    ++numAliveNodes;
                }
            }
        }
        if (numAliveNodes == 0 && (backfill || !table.isLightWeightTabletCreation())) {
            if (RunMode.isSharedDataMode()) {
                throw new DdlException("no alive compute nodes");
            } else {
                throw new DdlException("no alive backends");
            }
        }

        int numReplicas = 0;
        for (PhysicalPartition partition : partitions) {
            numReplicas += partition.storageReplicaCount();
        }

        TabletTaskExecutor.CreateTabletOption option = new TabletTaskExecutor.CreateTabletOption();
        // A `file_bundling` table creates only one shared version-1 tablet metadata for all tablets under a
        // partition; any other table creates one per tablet. `file_bundling` is the only switch: it is also what
        // makes the shared object readable on the publish, vacuum and alter paths, which the retired
        // Config.lake_enable_tablet_creation_optimization never set up.
        // The shared metadata carries a single tablet range, and the tablets of a range-distribution table each have
        // their own, so those tables always get per-tablet metadata.
        option.setEnableTabletCreationOptimization(table.isCloudNativeTableOrMaterializedView()
                && !table.isRangeDistribution()
                && table.isFileBundling());
        option.setGtid(GlobalStateMgr.getCurrentState().getGtidGenerator().nextGtid());
        option.setBackfill(backfill);

        try {
            GlobalStateMgr.getCurrentState().getConsistencyChecker().addCreatingTableId(table.getId());
            if (numReplicas > Config.create_table_max_serial_replicas) {
                LOG.info("start to build {} partitions concurrently for table {}.{} with {} replicas, resource:{}",
                        partitions.size(), db.getFullName(), table.getName(), numReplicas, computeResource);
                TabletTaskExecutor.buildPartitionsConcurrently(
                        db.getId(), table, partitions, numReplicas, numAliveNodes, computeResource, option);
            } else {
                LOG.info("start to build {} partitions sequentially for table {}.{} with {} replicas, resource:{}",
                        partitions.size(), db.getFullName(), table.getName(), numReplicas, computeResource);
                TabletTaskExecutor.buildPartitionsSequentially(
                        db.getId(), table, partitions, numReplicas, numAliveNodes, computeResource, option);
            }
        } catch (RuntimeException e) {
            // A create replica task that cannot be sent, as to a backend that is down, fails with a RuntimeException
            // in shared-nothing mode. The callers drop the tablets they registered for the partitions on a
            // DdlException only, and a tablet left in the inverted index keeps a decommission of its backend from
            // ever ending.
            LOG.warn("failed to build {} partitions for table {}.{}", partitions.size(), db.getFullName(),
                    table.getName(), e);
            throw new DdlException(e.getMessage(), e);
        } finally {
            GlobalStateMgr.getCurrentState().getConsistencyChecker().deleteCreatingTableId(table.getId());
        }
    }

    /*
     * generate and check columns' order and key's existence
     */
    void validateColumns(List<Column> columns) throws DdlException {
        if (columns.isEmpty()) {
            ErrorReport.reportDdlException(ErrorCode.ERR_TABLE_MUST_HAVE_COLUMNS);
        }

        boolean encounterValue = false;
        boolean hasKey = false;
        for (Column column : columns) {
            if (column.isKey()) {
                if (encounterValue) {
                    ErrorReport.reportDdlException(ErrorCode.ERR_OLAP_KEY_MUST_BEFORE_VALUE);
                }
                hasKey = true;
            } else {
                encounterValue = true;
            }
        }

        if (!hasKey) {
            ErrorReport.reportDdlException(ErrorCode.ERR_TABLE_MUST_HAVE_KEYS);
        }
    }

    // only for test
    public void setColocateTableIndex(ColocateTableIndex colocateTableIndex) {
        this.colocateTableIndex = colocateTableIndex;
    }

    public ColocateTableIndex getColocateTableIndex() {
        return colocateTableIndex;
    }

    public void setLakeStorageInfo(Database db, OlapTable table, String storageVolumeId, Map<String, String> properties)
            throws DdlException {
        DataCacheInfo dataCacheInfo = null;
        try {
            dataCacheInfo = PropertyAnalyzer.analyzeDataCacheInfo(properties);
        } catch (AnalysisException e) {
            throw new DdlException(e.getMessage());
        }

        // get service shard storage info from StarMgr
        FilePathInfo pathInfo = !storageVolumeId.isEmpty() ?
                stateMgr.getStarOSAgent().allocateFilePath(storageVolumeId, db.getId(), table.getId()) :
                stateMgr.getStarOSAgent().allocateFilePath(db.getId(), table.getId());
        table.setStorageInfo(pathInfo, dataCacheInfo);
    }

    public void onCreate(Database db, Table table, String storageVolumeId, boolean isSetIfNotExists)
            throws DdlException {
        // check database exists again, because database can be dropped when creating table
        if (!tryLock(false)) {
            throw new DdlException("Failed to acquire globalStateMgr lock. " +
                    "Try again or increasing value of `catalog_try_lock_timeout_ms` configuration.");
        }

        try {
            /*
             * When creating table or mv, we need to create the tablets and prepare some of the
             * metadata first before putting this new table or mv in the database. So after the
             * first step, we need to acquire the global lock and double check whether the db still
             * exists because it maybe dropped by other concurrent client. And if we don't use the lock
             * protection and handle the concurrency properly, the replay of table/mv creation may fail
             * on restart or on follower.
             *
             * After acquire the db lock, we also need to acquire the db lock and write edit log. Since the
             * db lock maybe under high contention and IO is busy, current thread can hold the global lock
             * for quite a long time and make the other operation waiting for the global lock fail.
             *
             * So here after the confirmation of existence of modifying database, we release the global lock
             * When dropping database, we will set the `exist` field of db object to false. And in the following
             * creation process, we will double-check the `exist` field.
             */
            if (getDb(db.getId()) == null) {
                throw new DdlException("Database has been dropped when creating table/mv/view");
            }
        } finally {
            unlock();
        }

        if (db.isSystemDatabase()) {
            ErrorReport.reportDdlException(ErrorCode.ERR_CANT_CREATE_TABLE, table.getName(),
                    "cannot create table in system database");
        }
        Locker locker = new Locker();
        locker.lockDatabase(db.getId(), LockType.WRITE);
        // Once logCreateTable returns, the creation is published: the applier has registered the table and
        // the record is durable, so a later failure can no longer be undone by simply not registering it.
        // These two say which of those states we are in, so the outer finally knows whether there is
        // anything to roll back.
        boolean journaled = false;
        boolean createFinished = false;
        // Set when another table with this name is already registered, with or without IF NOT EXISTS. The table
        // built for this request is then deleted in the outer finally, after the database lock is released.
        boolean cleanupRejectedTable = false;
        try {
            try {
                if (!db.isExist()) {
                    throw new DdlException("Database has been dropped when creating table/mv/view");
                }

                if (db.isTableExist(table)) {
                    // The table is deleted in the outer finally, after the lock is released, because for an OlapTable
                    // TabletTaskExecutor.deleteAllReplicas() can be slow due to batching and sleeping. For a lake
                    // table, the recycle bin deletes the shards later, in the background.
                    // See: https://github.com/StarRocks/starrocks/issues/85718
                    cleanupRejectedTable = true;
                    if (!isSetIfNotExists) {
                        ErrorReport.reportDdlException(ErrorCode.ERR_CANT_CREATE_TABLE, table.getName(),
                                "table already exists");
                    } else {
                        LOG.info("Create table[{}] which already exists", table.getName());
                    }
                    return;
                }
                // NOTE: The table metadata has been prepared. From the journal record below onwards a
                // failure is no longer free -- it has to be rolled back, see rollbackJournaledCreate.
                LOG.info("Successfully create table: {}-{}, in database: {}-{}",
                        table.getName(), table.getId(), db.getFullName(), db.getId());

                CreateTableInfo createTableInfo = new CreateTableInfo(db.getFullName(), table, storageVolumeId);
                GlobalStateMgr.getCurrentState().getEditLog().logCreateTable(createTableInfo, wal -> {
                    db.registerTableUnlocked(table);
                });
                journaled = true;
                table.onCreate(db);
            } catch (SerializeException e) {
                // The record never became durable, so nothing was journaled; only the registration the
                // applier had already performed has to be taken back.
                journaled = false;
                db.unRegisterTableUnlocked(table);
                LOG.warn("create table failed", e);
                ErrorReport.reportDdlException(ErrorCode.ERR_CANT_CREATE_TABLE, table.getName(), e.getMessage());
            } finally {
                locker.unLockDatabase(db.getId(), LockType.WRITE);
            }

            // The rest of the creation runs with the database lock released, because for a materialized
            // view it resolves every base table and analyzes the partition exprs -- remote calls when a
            // base table lives in an external catalog. See Table#onCreateAfterUnlock.
            table.onCreateAfterUnlock(db);
            createFinished = true;

            // The table is registered and visible while the step above runs, so a concurrent drop can
            // complete inside that window and its cleanup then runs before this finishes re-publishing the
            // relationships. Reported rather than prevented: what is left behind is bounded, in-memory and
            // self-healing -- see Table#onCreateAfterUnlock for exactly what and why -- and preventing it
            // would mean holding the lock across the connector calls this change exists to get out of it.
            if (db.getTable(table.getId()) != table) {
                LOG.warn("Table {}.{} (id {}) was dropped while its creation was still initializing. The "
                                + "creation itself is committed and the drop is authoritative; some in-memory "
                                + "relationships (base tables' related-MV sets, connector table info, global "
                                + "constraints) may name it until they are rebuilt.",
                        db.getFullName(), table.getName(), table.getId());
            }
        } finally {
            if (cleanupRejectedTable) {
                try {
                    table.delete(db.getId(), false);
                } catch (Exception e) {
                    LOG.warn("Failed to clean up rejected table {}.{}, tableId: {}", db.getFullName(), table.getName(),
                            table.getId(), e);
                }
            } else if (journaled && !createFinished) {
                rollbackJournaledCreate(db, table);
            }
        }
    }

    /**
     * Undo a table creation that has already been journaled, because a later step of the same DDL failed.
     * <p>
     * Without this the caller is told the DDL failed while the table stays registered and durable, and for
     * a materialized view it stays there without the refresh task that the create path would have added
     * afterwards -- an object that exists, is never refreshed, and that nothing in the failure message
     * mentions. Rolling back has to be a real drop, journaled like any other, because followers have
     * already replayed the creation.
     * <p>
     * Best effort: it swallows its own failures, because the exception the caller is about to report is
     * why the DDL failed and must not be replaced by a secondary one from the cleanup.
     */
    private void rollbackJournaledCreate(Database db, Table table) {
        try {
            Locker locker = new Locker();
            locker.lockDatabase(db.getId(), LockType.WRITE);
            try {
                // By identity, not by name: the lock was released in between, so the name may since belong
                // to a different table, and dropping that one would be far worse than leaving ours behind.
                if (db.getTable(table.getId()) != table) {
                    LOG.info("skip rolling back the creation of table {}.{} (id {}): it is no longer the "
                            + "table registered under that id", db.getFullName(), table.getName(), table.getId());
                    return;
                }
                DropInfo dropInfo = new DropInfo(db.getId(), table.getId(), -1L, true);
                GlobalStateMgr.getCurrentState().getEditLog().logDropTable(dropInfo, wal -> {
                    if (table.isTemporaryTable()) {
                        db.unprotectDropTemporaryTable(table.getId(), true, false);
                        UUID sessionId = ((OlapTable) table).getSessionId();
                        GlobalStateMgr.getCurrentState().getTemporaryTableMgr()
                                .dropTemporaryTable(sessionId, db.getId(), table.getName());
                    } else {
                        db.unprotectDropTable(table.getId(), true, false);
                    }
                });
            } finally {
                locker.unLockDatabase(db.getId(), LockType.WRITE);
            }
            // Force, so the failed creation does not land in the recycle bin: a table the user was just
            // told does not exist has no business showing up in SHOW RECOVER.
            table.delete(db.getId(), false);
            LOG.info("Rolled back the creation of table {}.{}, tableId: {}",
                    db.getFullName(), table.getName(), table.getId());
        } catch (Throwable t) {
            LOG.warn("failed to roll back the creation of table {}.{}, tableId: {}; it may be left behind",
                    db.getFullName(), table.getName(), table.getId(), t);
        }
    }

    public void replayCreateTable(CreateTableInfo info) {
        Table table = info.getTable();
        Database db = this.fullNameToDb.get(info.getDbName());
        try {
            Locker locker = new Locker();
            locker.lockDatabase(db.getId(), LockType.WRITE);
            try {
                db.registerTableUnlocked(table);
                if (table.isTemporaryTable()) {
                    TemporaryTableMgr temporaryTableMgr = GlobalStateMgr.getCurrentState().getTemporaryTableMgr();
                    UUID sessionId = ((OlapTable) table).getSessionId();
                    temporaryTableMgr.addLoadedTemporaryTable(sessionId, db.getId(), table.getName(), table.getId());
                }
            } finally {
                locker.unLockDatabase(db.getId(), LockType.WRITE);
            }

            // onReload runs outside the db lock. Registering the table and writing it to the catalog is what
            // needs mutual exclusion; for an MV the reload is the single most expensive thing this thread
            // does: onReload walks every base table through MetadataMgr.getTable, twice (analyzePartitionExprs
            // and checkIsActiveOnLoadBlocking), and expands a hierarchical MV's whole dependency chain
            // recursively. On a replaying follower the connector caches are cold, so those are real remote
            // calls -- one slow external catalog used to hold this database's write lock for their entire
            // duration, stalling every query against it as well as the replay thread.
            //
            // Safe here specifically because the table is *new*: before this journal entry nobody could see it
            // at all, so the worst a reader can observe is a just-registered table whose derived state is not
            // rebuilt yet, which for anything depending on it is indistinguishable from the entry not having
            // been replayed. Nothing that was already correct is exposed half-updated -- which is exactly what
            // would happen if an alter job moved its onReload out of the lock, since there the table is
            // already serving queries.
            //
            // Note the register-then-reload order is unchanged, and Database.getTable is a plain map lookup,
            // so a lock-free reader could already land between the two; releasing the lock first only widens
            // that gap for readers that do take the lock, by the few instructions before
            // MaterializedView.onReload marks itself inactive. From that point waitForReloaded (hierarchical
            // reload, MVTaskRunProcessor) blocks whoever cannot tolerate a half-reloaded MV. Image loading
            // leaves MVs in that same registered-but-not-reloaded state far longer and on purpose,
            // asynchronously -- see GlobalStateMgr.processMvRelatedMeta.
            table.onReload();
        } catch (Throwable e) {
            LOG.error("replay create table failed: {}", table, e);
            // Rethrow, we should not eat the exception when replaying editlog.
            throw e;
        }

        if (!isCheckpointThread()) {
            // add to inverted index
            if (table.isOlapOrCloudNativeTable() || table.isMaterializedView()) {
                TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
                OlapTable olapTable = (OlapTable) table;
                long dbId = db.getId();
                long tableId = table.getId();
                for (PhysicalPartition partition : olapTable.getAllPhysicalPartitions()) {
                    long physicalPartitionId = partition.getId();
                    TStorageMedium medium = olapTable.getPartitionInfo().getDataProperty(
                            partition.getParentId()).getStorageMedium();
                    for (MaterializedIndex mIndex : partition.getAllMaterializedIndices(IndexExtState.ALL)) {
                        TabletMeta tabletMeta = new TabletMeta(dbId, tableId, physicalPartitionId,
                                mIndex.getId(), medium, table.isCloudNativeTableOrMaterializedView());
                        for (Tablet tablet : mIndex.getTablets()) {
                            long tabletId = tablet.getId();
                            invertedIndex.addTablet(tabletId, tabletMeta);
                            if (tablet instanceof LocalTablet) {
                                for (Replica replica : ((LocalTablet) tablet).getImmutableReplicas()) {
                                    invertedIndex.addReplica(tabletId, replica);
                                }
                            }
                        }
                    }
                } // end for partitions

                DynamicPartitionUtil.registerOrRemovePartitionScheduleInfo(db.getId(), olapTable);
            }
        }

        // If user upgrades from 3.0, the storage volume id will be null
        if (table.isCloudNativeTableOrMaterializedView() && info.getStorageVolumeId() != null) {
            GlobalStateMgr.getCurrentState().getStorageVolumeMgr()
                    .replayBindTableToStorageVolume(info.getStorageVolumeId(), table.getId());
        }
    }

    private void createLakeTablets(OlapTable table, long physicalPartitionId, long shardGroupId, MaterializedIndex index,
                                   DistributionInfo distributionInfo, TabletMeta tabletMeta,
                                   Set<Long> tabletIdSet, ComputeResource computeResource)
            throws DdlException {
        Preconditions.checkArgument(table.isCloudNativeTableOrMaterializedView());

        DistributionInfo.DistributionInfoType distributionInfoType = distributionInfo.getType();
        if (distributionInfoType != DistributionInfo.DistributionInfoType.HASH
                && distributionInfoType != DistributionInfo.DistributionInfoType.RANDOM
                && distributionInfoType != DistributionInfo.DistributionInfoType.RANGE) {
            throw new DdlException("Unknown distribution type: " + distributionInfoType);
        }

        Map<String, String> properties = new HashMap<>();
        properties.put(LakeTablet.PROPERTY_KEY_TABLE_ID, Long.toString(table.getId()));
        properties.put(LakeTablet.PROPERTY_KEY_PARTITION_ID, Long.toString(physicalPartitionId));
        properties.put(LakeTablet.PROPERTY_KEY_INDEX_ID, Long.toString(index.getId()));
        final long warehouseId = computeResource.getWarehouseId();
        final WarehouseManager warehouseManager = GlobalStateMgr.getCurrentState().getWarehouseMgr();
        // light-weight tablet creation skips CreateReplicaTask and does not need a live CN,
        // so skip checking compute resource to allow table creation when all CNs are down.
        if (!table.isLightWeightTabletCreation() && !warehouseManager.isResourceAvailable(computeResource)) {
            Warehouse warehouse = warehouseManager.getWarehouse(warehouseId);
            throw ErrorReportException.report(ErrorCode.ERR_NO_NODES_IN_WAREHOUSE, warehouse.getName());
        }

        // For range colocate tables: create tablets aligned with colocate ranges,
        // each tablet belonging to both SPREAD and PACK shard groups.
        ColocateTableIndex colocateTableIndex = GlobalStateMgr.getCurrentState().getColocateTableIndex();
        if (distributionInfo instanceof RangeDistributionInfo
                && colocateTableIndex.isColocateTable(table.getId())) {
            createRangeColocateLakeTablets(table, physicalPartitionId, shardGroupId,
                    index, tabletMeta, tabletIdSet, computeResource, properties,
                    colocateTableIndex.getGroup(table.getId()));
            return;
        }

        int bucketNum = distributionInfo.getBucketNum();
        // For meta-group colocate tables (hash colocate lake tables — the only groups that get a
        // StarOS meta group), create the shards already joined to the colocation meta group (same
        // effect as the later updateMetaGroup join), so the very first placement honors the
        // colocation constraint. Otherwise the shards get generic placement first and are only
        // migrated onto the colocate-aligned workers after their shard groups join the meta group
        // (InsertOverwriteJobRunner post-commit / StarMgrMetaSyncer), which runs after the load
        // has finished and therefore orphans the caches the load populated on the original
        // workers.
        // The join can only be honored once the meta group has buckets, i.e. once some shard group
        // has joined it, which StarOS rejects otherwise. A table without any shard group yet cannot
        // tell (its group may have been created empty, e.g. a colocate table created without any
        // partition), so its first partition is created without the join and the post-commit join
        // defines the buckets, as it always did for the first member of a meta group.
        ColocateTableIndex.GroupId colocateGroupId = table.getShardGroupIds().isEmpty() ? null
                : colocateTableIndex.getMetaGroupColocateGroupId(table.getId());
        long metaGroupId = colocateGroupId == null ? 0 : colocateGroupId.grpId;
        List<Long> shardIds = stateMgr.getStarOSAgent().createShards(bucketNum,
                table.getPartitionFilePathInfo(physicalPartitionId),
                table.getPartitionFileCacheInfo(physicalPartitionId),
                shardGroupId,
                null, properties, metaGroupId, computeResource);
        for (long shardId : shardIds) {
            Tablet tablet = new LakeTablet(shardId);
            if (distributionInfoType == DistributionInfo.DistributionInfoType.RANGE) {
                tablet.setRange(new TabletRange());
            }
            index.addTablet(tablet, tabletMeta);
            tabletIdSet.add(tablet.getId());
        }
    }

    private void createRangeColocateLakeTablets(OlapTable table, long physicalPartitionId,
                                                 long spreadShardGroupId, MaterializedIndex index,
                                                 TabletMeta tabletMeta, Set<Long> tabletIdSet,
                                                 ComputeResource computeResource,
                                                 Map<String, String> properties,
                                                 ColocateTableIndex.GroupId groupId)
            throws DdlException {
        ColocateTableIndex colocateTableIndex = GlobalStateMgr.getCurrentState().getColocateTableIndex();
        List<ColocateRange> colocateRanges = colocateTableIndex.getColocateRanges(groupId.grpId);
        if (colocateRanges.isEmpty()) {
            throw new DdlException("Colocate range metadata is missing for group '"
                    + table.getColocateGroup() + "', cannot create range colocate tablets");
        }
        int colocateColumnCount = colocateTableIndex.getGroupSchema(groupId).getColocateColumnCount();
        // Expand with the sort key of the index being created, not the base index's: every index routes its rows by its
        // own sort key, which starts with the colocate columns but can be shorter or longer than the base sort key.
        List<Column> sortKeyColumns = MetaUtils.getRangeDistributionColumns(table, index.getMetaId());

        for (ColocateRange colocateRange : colocateRanges) {
            List<Long> shardIds = stateMgr.getStarOSAgent().createShards(1,
                    table.getPartitionFilePathInfo(physicalPartitionId),
                    table.getPartitionFileCacheInfo(physicalPartitionId),
                    List.of(spreadShardGroupId, colocateRange.getShardGroupId()),
                    null, properties, computeResource);

            long shardId = shardIds.get(0);
            TabletRange tabletRange = new TabletRange(ColocateRangeUtils.expandToFullSortKey(
                    colocateRange.getRange(), sortKeyColumns, colocateColumnCount));
            LakeTablet tablet = new LakeTablet(shardId, tabletRange);
            index.addTablet(tablet, tabletMeta);
            tabletIdSet.add(shardId);
        }
    }

    private void createOlapTablets(OlapTable table, MaterializedIndex index, Replica.ReplicaState replicaState,
                                   DistributionInfo distributionInfo, long version, short replicationNum,
                                   TabletMeta tabletMeta, Set<Long> tabletIdSet) throws DdlException {
        Preconditions.checkArgument(replicationNum > 0);

        DistributionInfo.DistributionInfoType distributionInfoType = distributionInfo.getType();
        if (distributionInfoType != DistributionInfo.DistributionInfoType.HASH
                && distributionInfoType != DistributionInfo.DistributionInfoType.RANDOM
                && distributionInfoType != DistributionInfo.DistributionInfoType.RANGE) {
            throw new DdlException("Unknown distribution type: " + distributionInfoType);
        }

        List<List<Long>> backendsPerBucketSeq = null;
        ColocateTableIndex.GroupId groupId = null;
        boolean initBucketSeqWithSameOrigNameGroup = false;
        boolean isColocateTable = colocateTableIndex.isColocateTable(tabletMeta.getTableId());
        // chooseBackendsArbitrary is true, means this may be the first table of colocation group,
        // or this is just a normal table, and we can choose backends arbitrary.
        // otherwise, backends should be chosen from backendsPerBucketSeq;
        boolean chooseBackendsArbitrary;

        // We should synchronize the creation of colocate tables, otherwise it can have concurrent issues.
        // Considering the following situation,
        // T1: P1 issues `create colocate table` and finds that there isn't a bucket sequence associated
        //     with the colocate group, so it will initialize the bucket sequence for the first time
        // T2: P2 do the same thing as P1
        // T3: P1 set the bucket sequence for colocate group stored in `ColocateTableIndex`
        // T4: P2 also set the bucket sequence, hence overwrite what P1 just wrote
        // T5: After P1 creates the colocate table, the actual tablet distribution won't match the bucket sequence
        //     of the colocate group, and balancer will create a lot of COLOCATE_MISMATCH tasks which shouldn't exist.
        if (isColocateTable) {
            try {
                // Optimization: wait first, before global lock
                colocateTableCreateSyncer.awaitZero();
                // Since we have supported colocate tables in different databases,
                // we should use global lock, not db lock.
                tryLock(false);
                try {
                    // Wait again, for safety
                    // We are in global lock, we should have timeout in case holding lock for too long
                    colocateTableCreateSyncer.awaitZero(Config.catalog_try_lock_timeout_ms, TimeUnit.MILLISECONDS);
                    // if this is a colocate table, try to get backend seqs from colocation index.
                    groupId = colocateTableIndex.getGroup(tabletMeta.getTableId());
                    backendsPerBucketSeq = colocateTableIndex.getBackendsPerBucketSeq(groupId);
                    if (backendsPerBucketSeq.isEmpty()) {
                        List<ColocateTableIndex.GroupId> colocateWithGroupsInOtherDb =
                                colocateTableIndex.getColocateWithGroupsInOtherDb(groupId);
                        if (!colocateWithGroupsInOtherDb.isEmpty()) {
                            backendsPerBucketSeq =
                                    colocateTableIndex.getBackendsPerBucketSeq(colocateWithGroupsInOtherDb.get(0));
                            initBucketSeqWithSameOrigNameGroup = true;
                        }
                    }
                    chooseBackendsArbitrary = backendsPerBucketSeq == null || backendsPerBucketSeq.isEmpty();
                    if (chooseBackendsArbitrary) {
                        colocateTableCreateSyncer.increment();
                    }
                } finally {
                    unlock();
                }
            } catch (InterruptedException e) {
                LOG.warn("wait for concurrent colocate table creation finish failed, msg: {}",
                        e.getMessage(), e);
                Thread.currentThread().interrupt();
                throw new DdlException("wait for concurrent colocate table creation finish failed", e);
            }
        } else {
            chooseBackendsArbitrary = true;
        }

        try {
            if (chooseBackendsArbitrary) {
                backendsPerBucketSeq = Lists.newArrayList();
            }
            for (int i = 0; i < distributionInfo.getBucketNum(); ++i) {
                // create a new tablet with random chosen backends
                LocalTablet tablet = new LocalTablet(getNextId());
                if (distributionInfoType == DistributionInfo.DistributionInfoType.RANGE) {
                    tablet.setRange(new TabletRange());
                }

                // add tablet to inverted index first
                index.addTablet(tablet, tabletMeta);
                tabletIdSet.add(tablet.getId());

                // get BackendIds
                List<Long> chosenBackendIds;
                if (chooseBackendsArbitrary) {
                    // This is the first colocate table in the group, or just a normal table,
                    // randomly choose backends
                    if (Config.enable_strict_storage_medium_check) {
                        chosenBackendIds =
                                chosenBackendIdBySeq(replicationNum, table.getLocation(), tabletMeta.getStorageMedium());
                    } else {
                        try {
                            chosenBackendIds = chosenBackendIdBySeq(replicationNum, table.getLocation());
                        } catch (DdlException ex) {
                            throw new DdlException(String.format(
                                    "%s, table=%s, replication_num=%d, default_replication_num=%d",
                                    ex.getMessage(), table.getName(), replicationNum, Config.default_replication_num));
                        }
                    }
                    backendsPerBucketSeq.add(chosenBackendIds);
                } else {
                    // get backends from existing backend sequence
                    chosenBackendIds = backendsPerBucketSeq.get(i);
                }

                // create replicas
                int schemaHash = table.getSchemaHashByIndexMetaId(index.getMetaId());
                for (long backendId : chosenBackendIds) {
                    long replicaId = getNextId();
                    Replica replica = new Replica(replicaId, backendId, replicaState, version, schemaHash);
                    tablet.addReplica(replica);
                }
                Preconditions.checkState(chosenBackendIds.size() == replicationNum,
                        chosenBackendIds.size() + " vs. " + replicationNum);
            }

            // In the following two situations, we should set the bucket seq for colocate group and persist the info,
            //   1. This is the first time we add a table to colocate group, and it doesn't have the same original name
            //      with colocate group in other database.
            //   2. It's indeed the first time, but it should colocate with group in other db
            //      (because of having the same original name), we should use the bucket
            //      seq of other group to initialize our own.
            if ((groupId != null && chooseBackendsArbitrary) || initBucketSeqWithSameOrigNameGroup) {
                ColocatePersistInfo info =
                        ColocatePersistInfo.createForBackendsPerBucketSeq(groupId, backendsPerBucketSeq);
                final ColocateTableIndex.GroupId finalGroupId = groupId;
                final List<List<Long>> finalBackendsPerBucketSeq = backendsPerBucketSeq;
                GlobalStateMgr.getCurrentState().getEditLog().logColocateBackendsPerBucketSeq(info, wal -> {
                    colocateTableIndex.addBackendsPerBucketSeq(finalGroupId, finalBackendsPerBucketSeq);
                });
            }
        } finally {
            if (isColocateTable && chooseBackendsArbitrary) {
                colocateTableCreateSyncer.decrement();
            }
        }
    }

    // create replicas for tablet with random chosen backends
    private List<Long> chosenBackendIdBySeq(int replicationNum, Multimap<String, String> locReq,
                                            TStorageMedium storageMedium)
            throws DdlException {
        List<Long> chosenBackendIds =
                GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getNodeSelector()
                        .seqChooseBackendIdsByStorageMedium(replicationNum,
                                true, true, locReq, storageMedium);
        if (CollectionUtils.isEmpty(chosenBackendIds)) {
            throw new DdlException(
                    "Failed to find enough hosts with storage medium " + storageMedium +
                            " at all backends, number of replicas needed: " +
                            replicationNum + ". Storage medium check failure can be forcefully ignored by executing " +
                            "'ADMIN SET FRONTEND CONFIG (\"enable_strict_storage_medium_check\" = \"false\");', " +
                            "but incompatible medium type can cause balance problem, so we strongly recommend" +
                            " creating table with compatible 'storage_medium' property set.");
        }
        return chosenBackendIds;
    }

    private List<Long> chosenBackendIdBySeq(int replicationNum, Multimap<String, String> locReq) throws DdlException {
        SystemInfoService systemInfoService = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
        List<Long> chosenBackendIds = systemInfoService.getNodeSelector()
                .seqChooseBackendIds(replicationNum, true, true, locReq);
        if (CollectionUtils.isEmpty(chosenBackendIds)) {
            StringBuffer sb = new StringBuffer();
            List<Backend> availableBes = systemInfoService.getAvailableBackends();
            List<Long> availableBeIds = availableBes.stream().filter(b -> !b.checkDiskExceedLimitForCreate()).map(Backend::getId)
                    .collect(Collectors.toList());
            sb.append(String.format("Table replication num should be less than or equal to the number of available backends. "
                    + "You can change this default by setting the replication_num table properties. "
                    + "Current available backends: [%s]", Joiner.on(",").join(availableBeIds)));

            List<Long> decommissionedBeIds = systemInfoService.getDecommissionedBackendIds();
            if (!decommissionedBeIds.isEmpty()) {
                sb.append(String.format(", decommissioned backends: [%s]", Joiner.on(",").join(decommissionedBeIds)));
            }

            List<Long> noDiskSpaceBeIds = availableBes.stream().filter(b -> b.checkDiskExceedLimitForCreate()).map(Backend::getId)
                    .collect(Collectors.toList());
            if (!noDiskSpaceBeIds.isEmpty()) {
                sb.append(String.format(", backends without enough disk space: [%s]", Joiner.on(",").join(noDiskSpaceBeIds)));
            }

            throw new DdlException(sb.toString());
        }
        return chosenBackendIds;
    }

    @Override
    public void dropTable(ConnectContext context, DropTableStmt stmt) throws DdlException {
        dropTable(stmt);
    }

    // Drop table
    public void dropTable(DropTableStmt stmt) throws DdlException {
        String dbName = stmt.getDbName();
        String tableName = stmt.getTableName();

        // check database
        Database db = getDb(dbName);
        if (db == null) {
            ErrorReport.reportDdlException(ErrorCode.ERR_BAD_DB_ERROR, dbName);
        }
        if (db.isSystemDatabase()) {
            ErrorReport.reportDdlException(ErrorCode.ERR_COMMON_ERROR,
                    "cannot drop table in system database: " + db.getOriginName());
        }
        db.dropTable(tableName, stmt.isSetIfExists(), stmt.isForceDrop());
    }

    public void dropTemporaryTable(String dbName, long tableId, String tableName,
                                   boolean isSetIfExsists, boolean isForce) throws DdlException {
        Database db = getDb(dbName);
        if (db == null) {
            ErrorReport.reportDdlException(ErrorCode.ERR_BAD_DB_ERROR, dbName);
        }
        db.dropTemporaryTable(tableId, tableName, isSetIfExsists, isForce);
    }

    public void replayDropTable(Database db, long tableId, boolean isForceDrop) {
        Table table;
        Locker locker = new Locker();
        locker.lockDatabase(db.getId(), LockType.WRITE);
        try {
            table = getTable(db.getId(), tableId);
            if (table.isTemporaryTable()) {
                table = db.unprotectDropTemporaryTable(tableId, isForceDrop, true);
                UUID sessionId = ((OlapTable) table).getSessionId();
                TemporaryTableMgr temporaryTableMgr = GlobalStateMgr.getCurrentState().getTemporaryTableMgr();
                temporaryTableMgr.dropTemporaryTable(sessionId, db.getId(), table.getName(), tableId);
            } else {
                table = db.unprotectDropTable(tableId, isForceDrop, true);
            }
        } finally {
            locker.unLockDatabase(db.getId(), LockType.WRITE);
        }
        // A temporary table is deleted on every drop, forced or not, as on the leader (Database#dropTemporaryTable).
        if (table != null && (isForceDrop || table.isTemporaryTable())) {
            table.delete(db.getId(), true);
        }
    }

    public void replayEraseTable(long tableId) {
        recycleBin.replayEraseTable(Collections.singletonList(tableId));
    }

    public void replayEraseMultiTables(MultiEraseTableInfo multiEraseTableInfo) {
        List<Long> tableIds = multiEraseTableInfo.getTableIds();
        recycleBin.replayEraseTable(tableIds);
    }

    public void replayDisableTableRecovery(DisableTableRecoveryInfo disableTableRecoveryInfo) {
        recycleBin.replayDisableTableRecovery(disableTableRecoveryInfo.getTableIds());
    }

    public void replayDisablePartitionRecovery(DisablePartitionRecoveryInfo disablePartitionRecoveryInfo) {
        recycleBin.replayDisablePartitionRecovery(disablePartitionRecoveryInfo.getPartitionId());
    }

    public void replayRecoverTable(RecoverInfo info) {
        long dbId = info.getDbId();
        Database db = getDb(dbId);
        Locker locker = new Locker();
        locker.lockDatabase(db.getId(), LockType.WRITE);
        try {
            recycleBin.replayRecoverTable(db, info.getTableId());
        } finally {
            locker.unLockDatabase(db.getId(), LockType.WRITE);
        }
    }

    public void replayAddReplica(ReplicaPersistInfo info) {
        Database db = getDbIncludeRecycleBin(info.getDbId());
        if (db == null) {
            LOG.warn("replay add replica failed, db is null, info: {}", info);
            return;
        }
        try (AutoCloseableLock ignore = new AutoCloseableLock(db.getId(), info.getTableId(), LockType.WRITE)) {
            OlapTable olapTable = (OlapTable) getTableIncludeRecycleBin(db, info.getTableId());
            if (olapTable == null) {
                LOG.warn("replay add replica failed, table is null, info: {}", info);
                return;
            }
            PhysicalPartition partition = getPhysicalPartitionIncludeRecycleBin(olapTable, info.getPartitionId());
            if (partition == null) {
                LOG.warn("replay add replica failed, partition is null, info: {}", info);
                return;
            }
            MaterializedIndex materializedIndex = partition.getIndex(info.getIndexId());
            if (materializedIndex == null) {
                LOG.warn("replay add replica failed, materializedIndex is null, info: {}", info);
                return;
            }
            LocalTablet tablet = (LocalTablet) materializedIndex.getTablet(info.getTabletId());
            if (tablet == null) {
                LOG.warn("replay add replica failed, tablet is null, info: {}", info);
                return;
            }

            // for compatibility
            int schemaHash = info.getSchemaHash();
            if (schemaHash == -1) {
                schemaHash = olapTable.getSchemaHashByIndexMetaId(materializedIndex.getMetaId());
            }

            Replica replica = new Replica(info.getReplicaId(), info.getBackendId(), info.getVersion(),
                    schemaHash, info.getDataSize(), info.getRowCount(),
                    Replica.ReplicaState.NORMAL,
                    info.getLastFailedVersion(),
                    info.getLastSuccessVersion(),
                    info.getMinReadableVersion());
            tablet.addReplica(replica);
        }
    }

    public void replayUpdateReplica(ReplicaPersistInfo info) {
        Database db = getDbIncludeRecycleBin(info.getDbId());
        if (db == null) {
            LOG.warn("replay update replica failed, db is null, info: {}", info);
            return;
        }
        try (AutoCloseableLock ignore = new AutoCloseableLock(db.getId(), info.getTableId(), LockType.WRITE)) {
            OlapTable olapTable = (OlapTable) getTableIncludeRecycleBin(db, info.getTableId());
            if (olapTable == null) {
                LOG.warn("replay update replica failed, table is null, info: {}", info);
                return;
            }
            PhysicalPartition partition = getPhysicalPartitionIncludeRecycleBin(olapTable, info.getPartitionId());
            if (partition == null) {
                LOG.warn("replay update replica failed, partition is null, info: {}", info);
                return;
            }
            MaterializedIndex materializedIndex = partition.getIndex(info.getIndexId());
            if (materializedIndex == null) {
                LOG.warn("replay update replica failed, materializedIndex is null, info: {}", info);
                return;
            }
            LocalTablet tablet = (LocalTablet) materializedIndex.getTablet(info.getTabletId());
            if (tablet == null) {
                LOG.warn("replay update replica failed, tablet is null, info: {}", info);
                return;
            }
            Replica replica = tablet.getReplicaByBackendId(info.getBackendId());
            if (replica == null) {
                LOG.warn("replay update replica failed, replica is null, info: {}", info);
                return;
            }
            replica.updateRowCount(info.getVersion(), info.getMinReadableVersion(), info.getDataSize(), info.getRowCount());
            replica.setBad(false);
        }
    }

    public void replayDeleteReplica(ReplicaPersistInfo info) {
        Database db = getDbIncludeRecycleBin(info.getDbId());
        if (db == null) {
            LOG.warn("replay delete replica failed, db is null, info: {}", info);
            return;
        }
        try (AutoCloseableLock ignore = new AutoCloseableLock(db.getId(), info.getTableId(), LockType.WRITE)) {
            OlapTable olapTable = (OlapTable) getTableIncludeRecycleBin(db, info.getTableId());
            if (olapTable == null) {
                LOG.warn("replay delete replica failed, table is null, info: {}", info);
                return;
            }
            PhysicalPartition partition = getPhysicalPartitionIncludeRecycleBin(olapTable, info.getPartitionId());
            if (partition == null) {
                LOG.warn("replay delete replica failed, partition is null, info: {}", info);
                return;
            }
            MaterializedIndex materializedIndex = partition.getIndex(info.getIndexId());
            if (materializedIndex == null) {
                LOG.warn("replay delete replica failed, materializedIndex is null, info: {}", info);
                return;
            }
            LocalTablet tablet = (LocalTablet) materializedIndex.getTablet(info.getTabletId());
            if (tablet == null) {
                LOG.warn("replay delete replica failed, tablet is null, info: {}", info);
                return;
            }
            tablet.deleteReplicaByBackendId(info.getBackendId());
        }
    }

    public void replayBatchDeleteReplica(BatchDeleteReplicaInfo info) {
        if (info.getReplicaInfoList() != null) {
            for (ReplicaPersistInfo persistInfo : info.getReplicaInfoList()) {
                replayDeleteReplica(persistInfo);
            }
        } else {
            LOG.warn("invalid BatchDeleteReplicaInfo, replicaInfoList is null");
        }
    }

    @Override
    public Database getDb(ConnectContext context, String name) {
        return getDb(name);
    }

    public Database getDb(String name) {
        if (name == null) {
            return null;
        }
        if (fullNameToDb.containsKey(name)) {
            return fullNameToDb.get(name);
        } else {
            // This maybe an information_schema db request, and information_schema db name is case-insensitive.
            // So, we first extract db name to check if it is information_schema.
            // Then we reassemble the origin cluster name with lower case db name,
            // and finally get information_schema db from the name map.
            String dbName = ClusterNamespace.getNameFromFullName(name);
            if (dbName.equalsIgnoreCase(InfoSchemaDb.DATABASE_NAME) ||
                    dbName.equalsIgnoreCase(SysDb.DATABASE_NAME)) {
                return fullNameToDb.get(dbName.toLowerCase());
            }
        }
        return null;
    }

    @Override
    public Database getDb(long dbId) {
        return idToDb.get(dbId);
    }

    public List<Database> getAllDbs() {
        return Lists.newArrayList(idToDb.values());
    }

    public Optional<Database> mayGetDb(String name) {
        return Optional.ofNullable(getDb(name));
    }

    public Optional<Database> mayGetDb(long dbId) {
        return Optional.ofNullable(getDb(dbId));
    }

    public Optional<Table> mayGetTable(long dbId, long tableId) {
        return mayGetDb(dbId).flatMap(db -> Optional.ofNullable(db.getTable(tableId)));
    }

    public Optional<Table> mayGetTable(String dbName, String tableName) {
        return mayGetDb(dbName).flatMap(db -> Optional.ofNullable(db.getTable(tableName)));
    }

    public ConcurrentHashMap<String, Database> getFullNameToDb() {
        return fullNameToDb;
    }

    public Database getDbIncludeRecycleBin(long dbId) {
        Database db = idToDb.get(dbId);
        if (db == null) {
            db = recycleBin.getDatabase(dbId);
        }
        return db;
    }

    @Override
    public boolean tableExists(ConnectContext context, String dbName, String tblName) {
        Database database = getDb(context, dbName);
        if (database == null) {
            return false;
        }
        return database.getTable(tblName) != null;
    }

    @Override
    public Table getTable(ConnectContext context, String dbName, String tblName) {
        return getTable(dbName, tblName);
    }

    public Table getTable(String dbName, String tblName) {
        Database database = getDb(dbName);
        if (database == null) {
            return null;
        }
        return database.getTable(tblName);
    }

    /**
     * @param mvId mv's mvid
     * @return a checked mv by input mvid.
     */
    public MaterializedView getMaterializedView(MvId mvId) {
        long dbId = mvId.getDbId();
        long tableId = mvId.getId();
        Table table = getTable(dbId, tableId);
        if (table == null || !(table instanceof MaterializedView)) {
            return null;
        }
        return (MaterializedView) table;
    }

    public Table getTable(Long dbId, Long tableId) {
        Database database = getDb(dbId);
        if (database == null) {
            return null;
        }
        return database.getTable(tableId);
    }

    public List<Table> getTables(Long dbId) {
        Database database = getDb(dbId);
        if (database == null) {
            return Collections.emptyList();
        } else {
            return database.getTables();
        }
    }

    /**
     * Get the tables and materialized indexes of every visible rollup or synchronous materialized view named
     * `dbName`.`indexName`. The base index of a table is left out.
     *
     * @param dbName    - the string represents the database name
     * @param indexName - the string represents the rollup or synchronous materialized view name
     * @param sessionId - the session reading it: the temporary tables of other sessions are left out
     * @return each matching index with its table; empty when there is none or the database does not exist
     */
    public List<Pair<Table, MaterializedIndexMeta>> getMaterializedViewIndexes(String dbName, String indexName,
                                                                               UUID sessionId) {
        Database database = getDb(dbName);
        if (database == null) {
            return List.of();
        }
        return database.getMaterializedViewIndexes(indexName, sessionId);
    }

    public Table getTableIncludeRecycleBin(Database db, long tableId) {
        Table table = getTable(db.getId(), tableId);
        if (table == null) {
            table = recycleBin.getTable(db.getId(), tableId);
        }
        return table;
    }

    public List<Table> getTablesIncludeRecycleBin(Database db) {
        List<Table> tables = db.getTables();
        tables.addAll(recycleBin.getTables(db.getId()));
        return tables;
    }

    public Partition getPartitionIncludeRecycleBin(OlapTable table, long partitionId) {
        Partition partition = table.getPartition(partitionId);
        if (partition == null) {
            partition = recycleBin.getPartition(partitionId);
        }
        return partition;
    }

    public PhysicalPartition getPhysicalPartitionIncludeRecycleBin(OlapTable table, long physicalPartitionId) {
        PhysicalPartition partition = table.getPhysicalPartition(physicalPartitionId);
        if (partition == null) {
            partition = recycleBin.getPhysicalPartition(physicalPartitionId);
        }
        return partition;
    }

    public Collection<Partition> getPartitionsIncludeRecycleBin(OlapTable table) {
        Collection<Partition> partitions = new ArrayList<>(table.getPartitions());
        partitions.addAll(recycleBin.getPartitions(table.getId()));
        return partitions;
    }

    public Collection<Partition> getAllPartitionsIncludeRecycleBin(OlapTable table) {
        Collection<Partition> partitions = table.getAllPartitions();
        partitions.addAll(recycleBin.getPartitions(table.getId()));
        return partitions;
    }

    public Collection<PhysicalPartition> getAllPhysicalPartitionsIncludeRecycleBin(OlapTable table) {
        Collection<PhysicalPartition> partitions = table.getAllPhysicalPartitions();
        partitions.addAll(recycleBin.getPhysicalPartitions(table.getId()));
        return partitions;
    }

    // NOTE: result can be null, cause partition erase is not in db lock
    public DataProperty getDataPropertyIncludeRecycleBin(PartitionInfo info, long partitionId) {
        DataProperty dataProperty = info.getDataProperty(partitionId);
        if (dataProperty == null) {
            dataProperty = recycleBin.getPartitionDataProperty(partitionId);
        }
        return dataProperty;
    }

    // NOTE: result can be -1, cause partition erase is not in db lock
    public short getReplicationNumIncludeRecycleBin(PartitionInfo info, long partitionId) {
        short replicaNum = info.getReplicationNum(partitionId);
        if (replicaNum == (short) -1) {
            replicaNum = recycleBin.getPartitionReplicationNum(partitionId);
        }
        return replicaNum;
    }

    @Override
    public List<String> listDbNames(ConnectContext context) {
        return Lists.newArrayList(fullNameToDb.keySet());
    }

    @Override
    public List<String> listTableNames(ConnectContext context, String dbName) {
        Database database = getDb(dbName);
        if (database != null) {
            return database.getTables().stream()
                    .map(Table::getName).collect(Collectors.toList());
        } else {
            throw new StarRocksConnectorException("Database " + dbName + " doesn't exist");
        }
    }

    @Override
    public List<Long> getDbIds() {
        return Lists.newArrayList(idToDb.keySet());
    }

    public List<Long> getDbIdsIncludeRecycleBin() {
        List<Long> dbIds = getDbIds();
        dbIds.addAll(recycleBin.getAllDbIds());
        return dbIds;
    }

    public HashMap<Long, TStorageMedium> getPartitionIdToStorageMediumMap() {
        HashMap<Long, TStorageMedium> storageMediumMap = new HashMap<>();

        // record partition which need to change storage medium
        // dbId -> (tableId -> partitionId)
        HashMap<Long, Multimap<Long, Long>> changedPartitionsMap = new HashMap<>();
        long currentTimeMs = System.currentTimeMillis();
        List<Long> dbIds = getDbIds();

        for (long dbId : dbIds) {
            Database db = getDb(dbId);
            if (db == null) {
                LOG.warn("db {} does not exist while doing backend report", dbId);
                continue;
            }

            List<Long> tableIds = db.getTables().stream().map(Table::getId).collect(Collectors.toList());
            for (Long tableId : tableIds) {
                try (AutoCloseableLock ignore = new AutoCloseableLock(db.getId(), tableId, LockType.READ)) {
                    Table table = getTable(db.getId(), tableId);
                    if (table == null) {
                        continue;
                    }
                    if (!table.isOlapTableOrMaterializedView()) {
                        continue;
                    }
                    OlapTable olapTable = (OlapTable) table;
                    PartitionInfo partitionInfo = olapTable.getPartitionInfo();
                    for (Partition partition : olapTable.getAllPartitions()) {
                        long partitionId = partition.getId();
                        DataProperty dataProperty = partitionInfo.getDataProperty(partition.getId());
                        Preconditions.checkNotNull(dataProperty,
                                partition.getName() + ", pId:" + partitionId + ", db: " + dbId + ", tbl: " + tableId);
                        // only normal state table can migrate.
                        // PRIMARY_KEYS table does not support local migration.
                        if (dataProperty.getStorageMedium() == TStorageMedium.SSD
                                && dataProperty.getCooldownTimeMs() < currentTimeMs
                                && olapTable.getState() == OlapTable.OlapTableState.NORMAL) {
                            // expire. change to HDD.
                            // record and change when holding write lock
                            Multimap<Long, Long> multimap = changedPartitionsMap.get(dbId);
                            if (multimap == null) {
                                multimap = HashMultimap.create();
                                changedPartitionsMap.put(dbId, multimap);
                            }
                            multimap.put(tableId, partitionId);
                        } else {
                            storageMediumMap.put(partitionId, dataProperty.getStorageMedium());
                        }
                    } // end for partitions
                }
            } // end for tables
        } // end for dbs

        // handle data property changed
        for (Long dbId : changedPartitionsMap.keySet()) {
            Database db = getDb(dbId);
            if (db == null) {
                LOG.warn("db {} does not exist while checking backend storage medium", dbId);
                continue;
            }
            Multimap<Long, Long> tableIdToPartitionIds = changedPartitionsMap.get(dbId);

            for (Long tableId : tableIdToPartitionIds.keySet()) {
                // The DataProperty mutation only touches this table's partitions, so scope the
                // WRITE to the single table. Use a per-table try lock with timeout to avoid
                // blocking a long time; if block too long the backend report rpc would time out.
                // The lock wraps the log-and-apply phase so the synchronous WAL callback stays
                // protected.
                Locker locker = new Locker();
                if (!locker.tryLockTableWithIntensiveDbLock(db.getId(), tableId, LockType.WRITE,
                        Database.TRY_LOCK_TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
                    LOG.warn("try get db {}-{} table {} write lock but failed when checking backend storage medium",
                            db.getFullName(), dbId, tableId);
                    continue;
                }
                try {
                    Table table = getTable(db.getId(), tableId);
                    if (table == null) {
                        continue;
                    }
                    OlapTable olapTable = (OlapTable) table;
                    PartitionInfo partitionInfo = olapTable.getPartitionInfo();

                    Collection<Long> partitionIds = tableIdToPartitionIds.get(tableId);
                    for (Long partitionId : partitionIds) {
                        Partition partition = olapTable.getPartition(partitionId);
                        if (partition == null) {
                            continue;
                        }
                        DataProperty dataProperty = partitionInfo.getDataProperty(partition.getId());
                        if (dataProperty.getStorageMedium() == TStorageMedium.SSD
                                && dataProperty.getCooldownTimeMs() < currentTimeMs) {
                            // expire. change to HDD.
                            DataProperty hdd = new DataProperty(TStorageMedium.HDD);
                            // log
                            ModifyPartitionInfo info =
                                    new ModifyPartitionInfo(db.getId(), olapTable.getId(),
                                            partition.getId(),
                                            hdd,
                                            (short) -1);
                            GlobalStateMgr.getCurrentState().getEditLog().logModifyPartition(info, wal -> {
                                partitionInfo.setDataProperty(partition.getId(), hdd);
                            });
                            LOG.debug("partition[{}-{}-{}] storage medium changed from SSD to HDD",
                                    dbId, tableId, partitionId);
                            storageMediumMap.put(partitionId, TStorageMedium.HDD);
                        }
                    } // end for partitions
                } finally {
                    locker.unLockTableWithIntensiveDbLock(db.getId(), tableId, LockType.WRITE);
                }
            } // end for tables
        } // end for dbs
        return storageMediumMap;
    }

    /*
     * used for handling AlterTableStmt (for client is the ALTER TABLE command).
     * including SchemaChangeHandler and RollupHandler
     */
    @Override
    public ShowResultSet alterTable(ConnectContext context, AlterTableStmt stmt) throws StarRocksException {
        AlterJobExecutor alterJobExecutor = new AlterJobExecutor();
        alterJobExecutor.process(stmt, context);
        return null;
    }

    /**
     * used for handling AlterViewStmt (the ALTER VIEW command).
     */
    @Override
    public void alterView(ConnectContext context, AlterViewStmt stmt) throws StarRocksException {
        new AlterJobExecutor().process(stmt, context);
    }

    @Override
    public void createMaterializedView(CreateSyncMVStmt stmt)
            throws AnalysisException, DdlException {
        MaterializedViewHandler materializedViewHandler =
                GlobalStateMgr.getCurrentState().getAlterJobMgr().getMaterializedViewHandler();
        String tableName = stmt.getBaseIndexName();
        // check db
        String dbName = stmt.getDBName();
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbName);
        if (db == null) {
            ErrorReport.reportDdlException(ErrorCode.ERR_BAD_DB_ERROR, dbName);
        }
        // check cluster capacity
        GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().checkClusterCapacity();
        Locker locker = new Locker();
        locker.lockDatabase(db.getId(), LockType.READ);
        try {
            // check db quota
            checkDataSizeQuota(db);
            checkReplicaQuota(db);
        } catch (StarRocksException e) {
            throw new DdlException(e.getMessage());
        } finally {
            locker.unLockDatabase(db.getId(), LockType.READ);
        }

        Table table = getTable(db.getFullName(), tableName);
        if (table == null) {
            throw new DdlException("create materialized failed. table:" + tableName + " not exist");
        }
        if (!table.isOlapOrCloudNativeTable()) {
            throw new DdlException("Do not support create synchronous materialized view(rollup) on " +
                    table.getType().name() + " table[" + tableName + "]");
        }
        OlapTable olapTable = (OlapTable) table;

        if (!locker.lockTableAndCheckDbExist(db, olapTable.getId(), LockType.WRITE)) {
            throw new DdlException("create materialized failed. database:" + db.getFullName() + " not exist");
        }
        try {
            if (olapTable.getKeysType() == KeysType.PRIMARY_KEYS) {
                throw new DdlException(
                        "Do not support create materialized view on primary key table[" + tableName + "]");
            }
            if (GlobalStateMgr.getCurrentState().getInsertOverwriteJobMgr().hasRunningOverwriteJob(olapTable.getId())) {
                throw new DdlException("Table[" + olapTable.getName() + "] is doing insert overwrite job, " +
                        "please start to create materialized view after insert overwrite");
            }
            olapTable.checkStableAndNormal();

            materializedViewHandler.processCreateMaterializedView(stmt, db, olapTable);
        } finally {
            locker.unLockTableWithIntensiveDbLock(db.getId(), olapTable.getId(), LockType.WRITE);
        }
    }

    /**
     * The sort key column positions for the index meta, or null to let the storage sort by the key columns.
     * An mv whose sort key IS its key columns needs no explicit one. This comparison is only safe because a
     * range-distributed incremental mv rejects ORDER BY (see
     * {@code MaterializedViewAnalyzer#checkIvmSortKeySupported}): its sort keys would be a prefix of its key
     * columns, and emitting them would change how the storage derives its tablet boundaries.
     */
    private static List<Integer> independentSortKeyIdxes(CreateMaterializedViewStatement stmt,
                                                         List<Column> baseSchema) {
        if (CollectionUtils.isEmpty(stmt.getSortKeys())) {
            return null;
        }
        List<Integer> sortKeyIdxes = Lists.newArrayList();
        for (String sortKey : stmt.getSortKeys()) {
            int idx = -1;
            for (int i = 0; i < baseSchema.size(); i++) {
                if (baseSchema.get(i).getName().equalsIgnoreCase(sortKey)) {
                    idx = i;
                    break;
                }
            }
            // The analyzer already resolved every sort key against the schema it built.
            Preconditions.checkState(idx >= 0, "sort key column %s not found in mv schema", sortKey);
            sortKeyIdxes.add(idx);
        }
        List<Integer> keyColumnIdxes = Lists.newArrayList();
        for (int i = 0; i < baseSchema.size(); i++) {
            if (baseSchema.get(i).isKey()) {
                keyColumnIdxes.add(i);
            }
        }
        return sortKeyIdxes.equals(keyColumnIdxes) ? null : sortKeyIdxes;
    }

    // TODO(murphy) refactor it into MVManager
    @Override
    public void createMaterializedView(CreateMaterializedViewStatement stmt)
            throws DdlException {
        // check mv exists,name must be different from view/mv/table which exists in metadata
        String mvName = stmt.getTblName();
        String dbName = stmt.getDbName();
        LOG.debug("Begin create materialized view: {}", mvName);
        // check if db exists
        Database db = this.getDb(dbName);
        if (db == null) {
            ErrorReport.reportDdlException(ErrorCode.ERR_BAD_DB_ERROR, dbName);
        }

        // check if table exists in db
        Locker locker = new Locker();
        locker.lockDatabase(db.getId(), LockType.READ);
        try {
            if (getTable(db.getFullName(), mvName) != null) {
                if (stmt.isIfNotExists()) {
                    LOG.info("Create materialized view [{}] which already exists", mvName);
                    return;
                } else {
                    ErrorReport.reportDdlException(ErrorCode.ERR_TABLE_EXISTS_ERROR, mvName);
                }
            }
        } finally {
            locker.unLockDatabase(db.getId(), LockType.READ);
        }
        // create columns
        List<Column> baseSchema = stmt.getMvColumnItems();
        validateColumns(baseSchema);

        Map<String, String> properties = stmt.getProperties();
        if (properties == null) {
            properties = Maps.newHashMap();
        }

        // create partition info
        // add generate columns into base schema
        PartitionInfo partitionInfo = buildPartitionInfo(stmt, baseSchema);

        // create distribution info
        DistributionDesc distributionDesc = stmt.getDistributionDesc();
        Preconditions.checkNotNull(distributionDesc);
        DistributionInfo baseDistribution = DistributionInfoBuilder.build(distributionDesc, baseSchema);
        // create refresh scheme
        MaterializedView.MvRefreshScheme mvRefreshScheme;
        RefreshSchemeClause refreshSchemeDesc = stmt.getRefreshSchemeDesc();
        if (refreshSchemeDesc instanceof AsyncRefreshSchemeDesc) {
            mvRefreshScheme = new MaterializedView.MvRefreshScheme();
            AsyncRefreshSchemeDesc asyncRefreshSchemeDesc = (AsyncRefreshSchemeDesc) refreshSchemeDesc;
            MaterializedView.AsyncRefreshContext asyncRefreshContext = mvRefreshScheme.getAsyncRefreshContext();
            asyncRefreshContext.setDefineStartTime(asyncRefreshSchemeDesc.isDefineStartTime());
            int randomizeStart = 0;
            if (properties.containsKey(PropertyAnalyzer.PROPERTY_MV_RANDOMIZE_START)) {
                try {
                    randomizeStart = Integer.parseInt(properties.get((PropertyAnalyzer.PROPERTY_MV_RANDOMIZE_START)));
                } catch (NumberFormatException e) {
                    ErrorReport.reportSemanticException(ErrorCode.ERR_INVALID_PARAMETER,
                            PropertyAnalyzer.PROPERTY_MV_RANDOMIZE_START + " only accept integer as parameter");
                }
                // remove this transient variable
                properties.remove(PropertyAnalyzer.PROPERTY_MV_RANDOMIZE_START);
            }

            long random = getRandomStart(asyncRefreshSchemeDesc.getIntervalLiteral(), randomizeStart);
            if (asyncRefreshSchemeDesc.isDefineStartTime() || randomizeStart == -1) {
                long definedStartTime = Utils.getLongFromDateTime(asyncRefreshSchemeDesc.getStartTime());
                // Add random set only if mv_randomize_start > 0 when user has already set the start time
                if (randomizeStart > 0) {
                    definedStartTime += random;
                }
                asyncRefreshContext.setStartTime(definedStartTime);
            } else if (asyncRefreshSchemeDesc.getIntervalLiteral() != null) {
                long currentTimeSecond = Utils.getLongFromDateTime(LocalDateTime.now());
                long randomizedStart = currentTimeSecond + random;
                asyncRefreshContext.setStartTime(randomizedStart);
            }
            if (asyncRefreshSchemeDesc.getIntervalLiteral() != null) {
                long intervalStep = ((IntLiteral) asyncRefreshSchemeDesc.getIntervalLiteral().getValue()).getValue();
                String refreshTimeUnit = asyncRefreshSchemeDesc.getIntervalLiteral().getUnitIdentifier().getDescription();
                asyncRefreshContext.setStep(intervalStep);
                asyncRefreshContext.setTimeUnit(refreshTimeUnit);

                // Check the interval time should not be less than the min allowed config time.
                if (Config.materialized_view_min_refresh_interval > 0) {
                    TimeUnit intervalTimeUnit = TimeUtils.convertUnitIdentifierToTimeUnit(refreshTimeUnit);
                    long periodSeconds = TimeUtils.convertTimeUnitValueToSecond(intervalStep, intervalTimeUnit);
                    if (periodSeconds < Config.materialized_view_min_refresh_interval) {
                        throw new DdlException(String.format("Refresh schedule interval %s is too small which may cost " +
                                        "a lot of memory/cpu resources to refresh the asynchronous materialized view, " +
                                        "please config an interval larger than " +
                                        "Config.materialized_view_min_refresh_interval(%ss).",
                                periodSeconds,
                                Config.materialized_view_min_refresh_interval));
                    }
                }
            }

            // task which type is EVENT_TRIGGERED can not use external table as base table now.
            if (asyncRefreshContext.getTimeUnit() == null) {
                // asyncRefreshContext's timeUnit is null means this task's type is EVENT_TRIGGERED
                Map<TableName, Table> tableNameTableMap = AnalyzerUtils.collectAllTable(stmt.getQueryStatement());
                if (tableNameTableMap.values().stream().anyMatch(table -> !table.isNativeTableOrMaterializedView())) {
                    throw new DdlException(
                            "Materialized view which type is ASYNC need to specify refresh interval for " +
                                    "external table");
                }
            }
        } else if (refreshSchemeDesc instanceof SyncRefreshSchemeDesc) {
            mvRefreshScheme = new MaterializedView.MvRefreshScheme();
            mvRefreshScheme.setType(MaterializedViewRefreshType.SYNC);
        } else if (refreshSchemeDesc instanceof ManualRefreshSchemeDesc) {
            mvRefreshScheme = new MaterializedView.MvRefreshScheme();
            mvRefreshScheme.setType(MaterializedViewRefreshType.MANUAL);
        } else {
            throw new DdlException("Unsupported refresh scheme type");
        }

        if (refreshSchemeDesc.getMoment() == RefreshSchemeClause.RefreshMoment.IMMEDIATE) {
            mvRefreshScheme.setMoment(MaterializedView.RefreshMoment.IMMEDIATE);
        } else if (refreshSchemeDesc.getMoment() == RefreshSchemeClause.RefreshMoment.DEFERRED) {
            mvRefreshScheme.setMoment(MaterializedView.RefreshMoment.DEFERRED);
        } else {
            throw new DdlException("Unknown refresh moment " + refreshSchemeDesc.getMoment() + " for materialized view");
        }

        // create mv
        long mvId = GlobalStateMgr.getCurrentState().getNextId();
        MaterializedView materializedView;
        if (RunMode.isSharedNothingMode()) {
            materializedView =
                    new MaterializedView(mvId, db.getId(), mvName, baseSchema, stmt.getKeysType(), partitionInfo,
                            baseDistribution, mvRefreshScheme);
        } else {
            Preconditions.checkState(RunMode.isSharedDataMode());
            materializedView =
                    new LakeMaterializedView(mvId, db.getId(), mvName, baseSchema, stmt.getKeysType(), partitionInfo,
                            baseDistribution, mvRefreshScheme);
        }

        //bitmap indexes
        List<Index> mvIndexes = stmt.getMvIndexes();
        materializedView.setIndexes(mvIndexes);

        // sort keys
        if (CollectionUtils.isNotEmpty(stmt.getSortKeys())) {
            materializedView.setTableProperty(new TableProperty());
            materializedView.getTableProperty().setMvSortKeys(stmt.getSortKeys());
        }
        // set comment
        materializedView.setComment(stmt.getComment());
        // set baseTableIds
        materializedView.setBaseTableInfos(stmt.getBaseTableInfos());
        // set viewDefineSql
        materializedView.setViewDefineSql(stmt.getInlineViewDef());
        materializedView.setSimpleDefineSql(stmt.getSimpleViewDef());
        materializedView.setOriginalViewDefineSql(stmt.getOriginalViewDefineSql());
        if (!Strings.isNullOrEmpty(stmt.getIvmViewDef())) {
            materializedView.setIvmDefineSql(stmt.getIvmViewDef());
        }
        materializedView.setOriginalDBName(stmt.getOriginalDBName());
        // current refresh mode
        materializedView.setCurrentRefreshMode(stmt.getCurrentRefreshMode());
        // set encode row id version
        materializedView.setEncodeRowIdVersion(stmt.getEncodeRowIdVersion());
        // set partitionRefTableExprs
        if (stmt.getPartitionRefTableExpr() != null) {
            //avoid to get a list of null inside
            materializedView.setPartitionRefTableExprs(Lists.newArrayList(stmt.getPartitionRefTableExpr()));
        }
        // set base index id
        long baseIndexMetaId = getNextId();
        materializedView.setBaseIndexMetaId(baseIndexMetaId);
        // set query output indexes
        materializedView.setQueryOutputIndices(stmt.getQueryOutputIndices());
        // set base index meta
        int schemaVersion = 0;
        int schemaHash = Util.schemaHash(schemaVersion, baseSchema, null, 0d);
        // The short-key index covers the leading sort key columns, so it must be sized from the sort key
        // the index meta ends up with -- sizing it from the key columns would cap it at __ROW_ID__ alone.
        List<Integer> sortKeyIdxes = independentSortKeyIdxes(stmt, baseSchema);
        short shortKeyColumnCount = sortKeyIdxes == null
                ? GlobalStateMgr.calcShortKeyColumnCount(baseSchema, null)
                : GlobalStateMgr.calcShortKeyColumnCount(baseSchema, null, sortKeyIdxes);
        TStorageType baseIndexStorageType = TStorageType.COLUMN;
        materializedView.setIndexMeta(baseIndexMetaId, mvName, baseSchema, schemaVersion, schemaHash,
                shortKeyColumnCount, baseIndexStorageType, stmt.getKeysType(), null, sortKeyIdxes);

        // Assign unique ids for columns after index meta is set up, so that getBaseSchema() returns
        // the actual columns. The initUniqueId() call in the MV constructor is a no-op because it
        // runs before setIndexMeta(), when getBaseSchema() returns an empty list.
        materializedView.initUniqueId();

        // validate hint
        Map<String, String> optHints = Maps.newHashMap();
        if (stmt.isExistQueryScopeHint()) {
            SessionVariable sessionVariable = GlobalStateMgr.getCurrentState().getVariableMgr().newSessionVariable();
            for (HintNode hintNode : stmt.getAllQueryScopeHints()) {
                if (hintNode instanceof SetVarHint) {
                    for (Map.Entry<String, String> entry : hintNode.getValue().entrySet()) {
                        GlobalStateMgr.getCurrentState().getVariableMgr().setSystemVariable(sessionVariable,
                                new SystemVariable(entry.getKey(), new StringLiteral(entry.getValue())), true);
                        optHints.put(entry.getKey(), entry.getValue());
                    }
                } else if (hintNode instanceof UserVariableHint) {
                    throw new DdlException("unsupported user variable hint in Materialized view for now.");
                }
            }
        }

        boolean isNonPartitioned = partitionInfo.isUnPartitioned();
        DataProperty dataProperty = PropertyAnalyzer.analyzeMVDataProperty(materializedView, properties);
        String colocateGroup = properties.get(PropertyAnalyzer.PROPERTIES_COLOCATE_WITH);
        // PropertyAnalyzer.analyzeMVProperties calls addTableToGroup(false) internally,
        // which handles non-lake MVs and range colocate lake MVs (before tablet creation).
        PropertyAnalyzer.analyzeMVProperties(db, materializedView, properties, isNonPartitioned,
                stmt.getPartitionByExprToAdjustExprMap());
        final long warehouseId = materializedView.getWarehouseId();
        try {
            // process single partition info
            if (isNonPartitioned) {
                final WarehouseManager warehouseManager = GlobalStateMgr.getCurrentState().getWarehouseMgr();
                final CRAcquireContext acquireContext = CRAcquireContext.of(warehouseId);
                final ComputeResource computeResource = warehouseManager.acquireComputeResource(acquireContext);
                if (!warehouseManager.isResourceAvailable(computeResource)) {
                    throw new DdlException("No available resource for warehouse " + warehouseId);
                }
                buildNonPartitionOlapTable(db, materializedView, partitionInfo, dataProperty, computeResource);
            } else {
                List<Expr> mvPartitionExprs = stmt.getPartitionByExprs();
                LinkedHashMap<Expr, SlotRef> partitionExprMaps = MVPartitionExprResolver.getMVPartitionExprsChecked(
                        mvPartitionExprs, stmt.getQueryStatement(), stmt.getBaseTableInfos());
                LOG.info("Generate mv {} partition exprs: {}", mvName, partitionExprMaps);
                materializedView.setPartitionExprMaps(partitionExprMaps);
            }

            // Hash colocate lake tables: set up MetaGroup after tablet creation
            if (StringUtils.isNotEmpty(colocateGroup)) {
                colocateTableIndex.addTableToGroup(db, materializedView, colocateGroup,
                        true /* afterTabletCreation */);
            }

            String storageVolumeId = "";
            if (materializedView.isCloudNativeMaterializedView()) {
                storageVolumeId = GlobalStateMgr.getCurrentState().getStorageVolumeMgr()
                        .getStorageVolumeIdOfTable(materializedView.getId());
            }
            onCreate(db, materializedView, storageVolumeId, stmt.isIfNotExists());
        } catch (DdlException e) {
            if (materializedView.isCloudNativeMaterializedView()) {
                GlobalStateMgr.getCurrentState().getStorageVolumeMgr().unbindTableToStorageVolume(materializedView.getId());
            }
            throw e;
        }
        LOG.info("Successfully create materialized view [{}:{}]", mvName, materializedView.getMvId());

        // NOTE: The materialized view has been added to the database, and the following procedure cannot throw exception.
        createTaskForMaterializedView(dbName, materializedView, optHints);
        DynamicPartitionUtil.registerOrRemovePartitionTTLTable(db.getId(), materializedView);
    }

    /**
     * Initialize a non-partitioned table with one partition.
     */
    public void buildNonPartitionOlapTable(Database db,
                                           OlapTable olapTable,
                                           PartitionInfo partitionInfo,
                                           DataProperty dataProperty,
                                           ComputeResource computeResource) throws DdlException {
        if (olapTable.isPartitionedTable()) {
            throw new DdlException("Table " + olapTable.getName() + " is a partitioned table, not a non-partitioned table");
        }

        long partitionId = GlobalStateMgr.getCurrentState().getNextId();
        Preconditions.checkNotNull(dataProperty);
        partitionInfo.setDataProperty(partitionId, dataProperty);
        partitionInfo.setReplicationNum(partitionId, olapTable.getDefaultReplicationNum());
        StorageInfo storageInfo = olapTable.getTableProperty().getStorageInfo();
        partitionInfo.setDataCacheInfo(partitionId,
                storageInfo == null ? null : storageInfo.getDataCacheInfo());
        Set<Long> tabletIdSet = new HashSet<>();
        Long version = Partition.PARTITION_INIT_VERSION;
        Partition partition = createPartition(db, olapTable, partitionId, olapTable.getName(), version, tabletIdSet,
                computeResource);
        buildPartitions(db, olapTable, new ArrayList<>(partition.getSubPartitions()), computeResource);
        olapTable.addPartition(partition);
    }

    private long getRandomStart(IntervalLiteral interval, long randomizeStart) throws DdlException {
        if (interval == null || randomizeStart == -1) {
            return 0;
        }
        // randomize the start time if not specified manually, to avoid refresh conflicts
        // default random interval is min(300s, INTERVAL/2)
        // user could specify it through mv_randomize_start
        long period = ((IntLiteral) interval.getValue()).getLongValue();
        TimeUnit timeUnit =
                TimeUtils.convertUnitIdentifierToTimeUnit(interval.getUnitIdentifier().getDescription());
        long intervalSeconds = TimeUtils.convertTimeUnitValueToSecond(period, timeUnit);
        long randomInterval = randomizeStart == 0 ? Math.min(300, intervalSeconds / 2) : randomizeStart;
        return randomInterval > 0 ? ThreadLocalRandom.current().nextLong(randomInterval) : randomInterval;
    }

    public static PartitionInfo buildPartitionInfo(CreateMaterializedViewStatement stmt,
                                                   List<Column> baseSchema) throws DdlException {
        List<Expr> partitionByExprs = stmt.getPartitionByExprs();
        PartitionType partitionType = stmt.getPartitionType();
        List<Column> mvPartitionColumns = stmt.getPartitionColumns();
        if (CollectionUtils.isNotEmpty(partitionByExprs)) {
            if (partitionByExprs.size() != mvPartitionColumns.size()) {
                throw new DdlException(String.format("Partition by exprs size %s is not equal to partition columns size %s",
                        partitionByExprs.size(), mvPartitionColumns.size()));
            }

            if (partitionType == PartitionType.LIST) {
                Map<Integer, Column> generatedPartitionCols = stmt.getGeneratedPartitionCols();
                List<Column> newPartitionColumns = new ArrayList<>();
                Preconditions.checkNotNull(baseSchema);
                for (int i = 0; i < partitionByExprs.size(); i++) {
                    Expr partitionByExpr = partitionByExprs.get(i);
                    Column mvPartitionColumn = mvPartitionColumns.get(i);
                    // generate column can be any partition expression.
                    if (generatedPartitionCols.containsKey(i)) {
                        Column generatedCol = generatedPartitionCols.get(i);
                        if (generatedCol == null) {
                            throw new DdlException("Partition expression for list must be a generated column: "
                                    + ExprToSql.toSql(partitionByExpr));
                        }
                        baseSchema.add(generatedCol);
                        newPartitionColumns.add(generatedCol);
                    } else {
                        if (!(partitionByExpr instanceof SlotRef || MvUtils.isFuncCallExpr(partitionByExpr,
                                FunctionSet.DATE_TRUNC))) {
                            throw new DdlException("List partition expression can only be ref-base-table's partition " +
                                    "expression but contains: " + ExprToSql.toSql(partitionByExpr));
                        }
                        newPartitionColumns.add(mvPartitionColumn);
                    }
                }
                return new ListPartitionInfo(PartitionType.LIST, newPartitionColumns);
            } else {
                if (partitionByExprs.size() > 1) {
                    throw new DdlException("Only support one partition column for range partition");
                }

                Expr partitionByExpr = partitionByExprs.get(0);
                ExpressionPartitionDesc expressionPartitionDesc = new ExpressionPartitionDesc(partitionByExpr);
                return PartitionInfoBuilder.build(expressionPartitionDesc, mvPartitionColumns, Maps.newHashMap(), false);
            }
        } else {
            if (partitionType != PartitionType.UNPARTITIONED && partitionType != null) {
                throw new DdlException("Partition type is " + stmt.getPartitionType() + ", but partition by expr is null");
            }
            return new SinglePartitionInfo();
        }
    }

    private void createTaskForMaterializedView(String dbName, MaterializedView materializedView,
                                               Map<String, String> optHints) throws DdlException {
        MaterializedViewRefreshType refreshType = materializedView.getRefreshScheme().getType();
        MaterializedView.RefreshMoment refreshMoment = materializedView.getRefreshScheme().getMoment();

        if (refreshType.equals(MaterializedViewRefreshType.INCREMENTAL)) {
            throwLegacyIncrementalMaintenanceUnsupported();
        }

        if (refreshType != MaterializedViewRefreshType.SYNC) {

            Task task = TaskBuilder.buildMvTask(materializedView, dbName);
            TaskBuilder.updateTaskInfo(task, materializedView);

            if (optHints != null) {
                Map<String, String> taskProperties = task.getProperties();
                taskProperties.putAll(optHints);
            }

            TaskManager taskManager = GlobalStateMgr.getCurrentState().getTaskManager();
            taskManager.createTask(task);
            if (refreshMoment.equals(MaterializedView.RefreshMoment.IMMEDIATE)) {
                taskManager.executeTask(task.getName());
            }
        }
    }

    /**
     * Leave some clean up work to {@link MaterializedView#onDrop}
     */
    @Override
    public void dropMaterializedView(DropMaterializedViewStmt stmt) throws DdlException, MetaNotFoundException {
        Database db = getDb(stmt.getDbName());
        if (db == null) {
            ErrorReport.reportDdlException(ErrorCode.ERR_BAD_DB_ERROR, stmt.getDbName());
        }
        Table table;
        Locker locker = new Locker();
        locker.lockDatabase(db.getId(), LockType.READ);
        try {
            table = getTable(db.getFullName(), stmt.getMvName());
        } finally {
            locker.unLockDatabase(db.getId(), LockType.READ);
        }
        if (table instanceof MaterializedView) {
            try {
                TableRef tableRef = stmt.getTableRef();
                NodePosition pos = (tableRef != null) ? tableRef.getPos() : NodePosition.ZERO;
                TableName tableName = new TableName(stmt.getCatalogName(), stmt.getDbName(),
                        stmt.getMvName(), pos);
                Authorizer.checkMaterializedViewAction(ConnectContext.get(), tableName, PrivilegeType.DROP);
            } catch (AccessDeniedException e) {
                AccessDeniedException.reportAccessDenied(
                        stmt.getCatalogName(),
                        ConnectContext.get().getCurrentUserIdentity(),
                        ConnectContext.get().getCurrentRoleIds(), PrivilegeType.DROP.name(), ObjectType.MATERIALIZED_VIEW.name(),
                        stmt.getMvName());
            }

            db.dropTable(table.getName(), stmt.isSetIfExists(), true);
        } else {
            stateMgr.getAlterJobMgr().processDropMaterializedView(stmt);
        }
    }

    @Override
    public void alterMaterializedView(AlterMaterializedViewStmt stmt) throws DdlException, MetaNotFoundException {
        new AlterMVJobExecutor().process(stmt, ConnectContext.get());
    }

    private String executeRefreshMvTask(String dbName, MaterializedView materializedView,
                                        ExecuteOption executeOption)
            throws DdlException {
        MaterializedViewRefreshType refreshType = materializedView.getRefreshScheme().getType();
        LOG.info("Start to execute refresh materialized view task, mv: {}, refreshType: {}, executionOption:{}",
                materializedView.getName(), refreshType, executeOption);
        throwLegacyIncrementalMaintenanceUnsupported(materializedView);

        if (refreshType != MaterializedViewRefreshType.SYNC) {
            TaskManager taskManager = GlobalStateMgr.getCurrentState().getTaskManager();
            final String mvTaskName = TaskBuilder.getMvTaskName(materializedView.getId());
            if (!taskManager.containTask(mvTaskName)) {
                Task task = TaskBuilder.buildMvTask(materializedView, dbName);
                TaskBuilder.updateTaskInfo(task, materializedView);
                taskManager.createTask(task);
            }
            return taskManager.executeTask(mvTaskName, executeOption).getQueryId();
        }
        return null;
    }

    private MaterializedView getMaterializedViewToRefresh(String dbName, String mvName)
            throws DdlException, MetaNotFoundException {
        Database db = this.getDb(dbName);
        if (db == null) {
            ErrorReport.reportDdlException(ErrorCode.ERR_BAD_DB_ERROR, dbName);
        }
        final Table table = getTable(db.getFullName(), mvName);
        MaterializedView materializedView = null;
        if (table instanceof MaterializedView) {
            materializedView = (MaterializedView) table;
        }
        if (materializedView == null) {
            throw new MetaNotFoundException(mvName + " is not a materialized view");
        }
        return materializedView;
    }

    public String refreshMaterializedView(String dbName, String mvName, boolean force,
                                          EitherOr<PartitionRangeDesc, Set<PListCell>> partitionDesc,
                                          int priority, boolean mergeRedundant, boolean isManual)
            throws DdlException, MetaNotFoundException {
        return refreshMaterializedView(dbName, mvName, force, partitionDesc, priority, mergeRedundant, isManual, false,
                null);
    }

    public String refreshMaterializedView(String dbName, String mvName, boolean force,
                                          EitherOr<PartitionRangeDesc, Set<PListCell>> partitionDesc,
                                          int priority, boolean mergeRedundant, boolean isManual, boolean isSync,
                                          StatementBase statement) throws DdlException, MetaNotFoundException {
        MaterializedView materializedView = getMaterializedViewToRefresh(dbName, mvName);
        throwLegacyIncrementalMaintenanceUnsupported(materializedView);
        String mvTaskName = TaskBuilder.getMvTaskName(materializedView.getId());
        TaskManager taskManager = GlobalStateMgr.getCurrentState().getTaskManager();
        Task task = taskManager.getTask(mvTaskName);

        HashMap<String, String> taskRunProperties = new HashMap<>(task.getProperties());
        if (partitionDesc != null) {
            if (!partitionDesc.getFirst().isEmpty()) {
                PartitionRangeDesc range = partitionDesc.left();
                taskRunProperties.put(TaskRun.PARTITION_START, range == null ? null : range.getPartitionStart());
                taskRunProperties.put(TaskRun.PARTITION_END, range == null ? null : range.getPartitionEnd());
            } else if (!partitionDesc.getSecond().isEmpty()) {
                Set<PListCell> list = partitionDesc.right();
                if (!CollectionUtils.isEmpty(list)) {
                    taskRunProperties.put(TaskRun.PARTITION_VALUES, PListCell.batchSerialize(list));
                }
            }
        }
        taskRunProperties.put(TaskRun.FORCE, Boolean.toString(force));

        ExecuteOption executeOption = new ExecuteOption(priority, mergeRedundant, taskRunProperties);
        executeOption.setManual(isManual);
        executeOption.setSync(isSync);
        if (statement != null && statement.isExplain()) {
            return taskManager.getMVRefreshExplain(task, executeOption, statement);
        } else {
            return executeRefreshMvTask(dbName, materializedView, executeOption);
        }
    }

    @Override
    public String refreshMaterializedView(RefreshMaterializedViewStatement refreshMaterializedViewStatement)
            throws DdlException, MetaNotFoundException {
        String dbName = refreshMaterializedViewStatement.getDbName();
        String mvName = refreshMaterializedViewStatement.getMvName();
        boolean force = refreshMaterializedViewStatement.isForceRefresh();
        EitherOr<PartitionRangeDesc, Set<PListCell>> partitionDesc = refreshMaterializedViewStatement.getPartitionDesc();
        int priority = refreshMaterializedViewStatement.getPriority() != null ?
                refreshMaterializedViewStatement.getPriority() : Constants.TaskRunPriority.HIGH.value();
        return refreshMaterializedView(dbName, mvName, force, partitionDesc, priority,
                Config.enable_mv_refresh_sync_refresh_mergeable, true, refreshMaterializedViewStatement.isSync(),
                refreshMaterializedViewStatement);
    }

    private void throwLegacyIncrementalMaintenanceUnsupported(MaterializedView materializedView) throws DdlException {
        if (materializedView.getRefreshScheme().getType() == MaterializedViewRefreshType.INCREMENTAL) {
            throwLegacyIncrementalMaintenanceUnsupported();
        }
    }

    private void throwLegacyIncrementalMaintenanceUnsupported() throws DdlException {
        throw new DdlException(MaterializedViewExceptions.unsupportedReasonForLegacyIncrementalMaintenance());
    }

    @Override
    public void cancelRefreshMaterializedView(
            CancelRefreshMaterializedViewStmt stmt) throws DdlException, MetaNotFoundException {
        String dbName = stmt.getDbName();
        String mvName = stmt.getMvName();
        MaterializedView materializedView = getMaterializedViewToRefresh(dbName, mvName);
        TaskManager taskManager = GlobalStateMgr.getCurrentState().getTaskManager();
        Task refreshTask = taskManager.getTask(TaskBuilder.getMvTaskName(materializedView.getId()));
        boolean isForce = stmt.isForce();
        if (refreshTask != null) {
            taskManager.killTask(refreshTask.getName(), isForce);
        }
    }

    /*
     * used for handling CacnelAlterStmt (for client is the CANCEL ALTER
     * command). including SchemaChangeHandler and RollupHandler
     */
    public void cancelAlter(CancelAlterTableStmt stmt, String reason) throws DdlException {
        if (stmt.getAlterType() == ShowAlterStmt.AlterType.ROLLUP) {
            stateMgr.getRollupHandler().cancel(stmt, reason);
        } else if (stmt.getAlterType() == ShowAlterStmt.AlterType.COLUMN
                || stmt.getAlterType() == ShowAlterStmt.AlterType.OPTIMIZE) {
            stateMgr.getSchemaChangeHandler().cancel(stmt, reason);
        } else if (stmt.getAlterType() == ShowAlterStmt.AlterType.MATERIALIZED_VIEW) {
            stateMgr.getRollupHandler().cancelMV(stmt);
        } else {
            throw new DdlException("Cancel " + stmt.getAlterType() + " does not implement yet");
        }
    }

    public void cancelAlter(CancelAlterTableStmt stmt) throws DdlException {
        cancelAlter(stmt, "user cancelled");
    }

    // entry of rename table operation
    @Override
    public void renameTable(Database db, Table table, TableRenameClause tableRenameClause) throws DdlException {
        OlapTable olapTable = (OlapTable) table;
        if (olapTable.getState() != OlapTable.OlapTableState.NORMAL
                && olapTable.getState() != OlapTable.OlapTableState.TABLET_RESHARD) {
            throw new DdlException("Table[" + olapTable.getName() + "] is under " + olapTable.getState());
        }

        String oldTableName = olapTable.getName();
        String newTableName = tableRenameClause.getNewTableName();
        if (oldTableName.equals(newTableName)) {
            throw new DdlException("Same table name");
        }

        // check if name is already used
        if (getTable(db.getFullName(), newTableName) != null) {
            throw new DdlException("Table name[" + newTableName + "] is already used");
        }
        olapTable.checkNameConflict(newTableName);

        TableInfo tableInfo = TableInfo.createForTableRename(db.getId(), olapTable.getId(), newTableName);
        GlobalStateMgr.getCurrentState().getEditLog().logTableRename(tableInfo, wal -> {
            olapTable.setName(newTableName);
            db.dropTable(oldTableName);
            db.registerTableUnlocked(olapTable);
        });
        AlterMVJobExecutor.inactiveRelatedMaterializedViewsForRename(olapTable,
                MaterializedViewExceptions.inactiveReasonForBaseTableRenamed(oldTableName));
        LOG.info("rename table[{}] to {}, tableId: {}", oldTableName, newTableName, olapTable.getId());
    }

    @Override
    public void alterTableComment(Database db, Table table, AlterTableCommentClause clause) {
        ModifyTablePropertyOperationLog log = new ModifyTablePropertyOperationLog(db.getId(), table.getId());
        log.setComment(clause.getNewComment());
        GlobalStateMgr.getCurrentState().getEditLog().logAlterTableProperties(log, wal -> {
            table.setComment(clause.getNewComment());
        });
    }

    public void replayRenameTable(TableInfo tableInfo) {
        long dbId = tableInfo.getDbId();
        long tableId = tableInfo.getTableId();
        String newTableName = tableInfo.getNewTableName();

        Database db = getDb(dbId);
        Locker locker = new Locker();
        locker.lockDatabase(db.getId(), LockType.WRITE);
        try {
            OlapTable table = (OlapTable) getTable(db.getId(), tableId);
            String tableName = table.getName();
            db.dropTable(tableName);
            table.setName(newTableName);
            db.registerTableUnlocked(table);
            LOG.info("replay rename table[{}] to {}, tableId: {}", tableName, newTableName, table.getId());
        } finally {
            locker.unLockDatabase(db.getId(), LockType.WRITE);
        }
    }

    @Override
    public void renamePartition(Database db, Table table, PartitionRenameClause renameClause) throws DdlException {
        OlapTable olapTable = (OlapTable) table;
        if (olapTable.getState() != OlapTable.OlapTableState.NORMAL
                && olapTable.getState() != OlapTable.OlapTableState.TABLET_RESHARD) {
            throw new DdlException("Table[" + olapTable.getName() + "] is under " + olapTable.getState());
        }

        if (!olapTable.getPartitionInfo().isRangePartition()) {
            throw new DdlException("Table[" + olapTable.getName() + "] is single partitioned. "
                    + "no need to rename partition name.");
        }

        // for automatic partitioned table, not support to rename partition name
        // since partition name is generated by system and depends on partition value
        if (olapTable.getPartitionInfo().isAutomaticPartition()) {
            throw new DdlException("Table[" + olapTable.getName() + "] is automatic partitioned. "
                    + "not support to rename partition name.");
        }

        String partitionName = renameClause.getPartitionName();
        String newPartitionName = renameClause.getNewPartitionName();
        if (partitionName.equalsIgnoreCase(newPartitionName)) {
            throw new DdlException("Same partition name");
        }

        Partition partition = olapTable.getPartition(partitionName);
        if (partition == null) {
            throw new DdlException("Partition[" + partitionName + "] does not exists");
        }

        // check if name is already used
        if (olapTable.checkPartitionNameExist(newPartitionName)) {
            throw new DdlException("Partition name[" + newPartitionName + "] is already used");
        }

        // log
        TableInfo tableInfo = TableInfo.createForPartitionRename(db.getId(), olapTable.getId(), partition.getId(),
                newPartitionName);
        GlobalStateMgr.getCurrentState().getEditLog().logPartitionRename(tableInfo, wal -> {
            olapTable.renamePartition(partitionName, newPartitionName);
        });
        LOG.info("rename partition[{}] to {}", partitionName, newPartitionName);
    }

    public void replayRenamePartition(TableInfo tableInfo) {
        long dbId = tableInfo.getDbId();
        long tableId = tableInfo.getTableId();
        long partitionId = tableInfo.getPartitionId();
        String newPartitionName = tableInfo.getNewPartitionName();

        Database db = getDb(dbId);
        try (AutoCloseableLock ignore = new AutoCloseableLock(db.getId(), tableId, LockType.WRITE)) {
            OlapTable table = (OlapTable) getTable(db.getId(), tableId);
            Partition partition = table.getPartition(partitionId);
            table.renamePartition(partition.getName(), newPartitionName);
            LOG.info("replay rename partition[{}] to {}", partition.getName(), newPartitionName);
        }
    }

    public void renameRollup(Database db, OlapTable table, RollupRenameClause renameClause) throws DdlException {
        if (table.getState() != OlapTable.OlapTableState.NORMAL
                && table.getState() != OlapTable.OlapTableState.TABLET_RESHARD) {
            throw new DdlException("Table[" + table.getName() + "] is under " + table.getState());
        }

        String rollupName = renameClause.getRollupName();
        // check if it is base table name
        if (rollupName.equals(table.getName())) {
            throw new DdlException("Using ALTER TABLE RENAME to change table name");
        }

        String newRollupName = renameClause.getNewRollupName();
        if (rollupName.equals(newRollupName)) {
            throw new DdlException("Same rollup name");
        }

        Map<String, Long> indexNameToMetaId = table.getIndexNameToMetaId();
        if (indexNameToMetaId.get(rollupName) == null) {
            throw new DdlException("Rollup index[" + rollupName + "] does not exists");
        }

        // check if name is already used
        if (indexNameToMetaId.get(newRollupName) != null) {
            throw new DdlException("Rollup name[" + newRollupName + "] is already used");
        }

        long indexMetaId = indexNameToMetaId.get(rollupName);
        // log
        TableInfo tableInfo = TableInfo.createForRollupRename(db.getId(), table.getId(), indexMetaId, newRollupName);
        GlobalStateMgr.getCurrentState().getEditLog().logRollupRename(tableInfo, wal -> {
            indexNameToMetaId.remove(rollupName);
            indexNameToMetaId.put(newRollupName, indexMetaId);
        });
        LOG.info("rename rollup[{}] to {}", rollupName, newRollupName);
    }

    public void replayRenameRollup(TableInfo tableInfo) {
        long dbId = tableInfo.getDbId();
        long tableId = tableInfo.getTableId();
        long indexMetaId = tableInfo.getIndexMetaId();
        String newRollupName = tableInfo.getNewRollupName();

        Database db = getDb(dbId);
        Locker locker = new Locker();
        locker.lockDatabase(db.getId(), LockType.WRITE);
        try {
            OlapTable table = (OlapTable) getTable(db.getId(), tableId);
            String rollupName = table.getIndexNameByMetaId(indexMetaId);
            Map<String, Long> indexNameToIdMap = table.getIndexNameToMetaId();
            indexNameToIdMap.remove(rollupName);
            indexNameToIdMap.put(newRollupName, indexMetaId);

            LOG.info("replay rename rollup[{}] to {}", rollupName, newRollupName);
        } finally {
            locker.unLockDatabase(db.getId(), LockType.WRITE);
        }
    }

    public void renameColumn(Database db, Table table, ColumnRenameClause renameClause) {
        if (!(table instanceof OlapTable olapTable)) {
            throw ErrorReportException.report(ErrorCode.ERR_COLUMN_RENAME_ONLY_FOR_OLAP_TABLE);
        }
        if (db.isSystemDatabase() || db.isStatisticsDatabase()) {
            throw ErrorReportException.report(ErrorCode.ERR_CANNOT_RENAME_COLUMN_IN_INTERNAL_DB, db.getFullName());
        }
        if (olapTable.getState() != OlapTable.OlapTableState.NORMAL
                && olapTable.getState() != OlapTable.OlapTableState.TABLET_RESHARD) {
            throw ErrorReportException.report(ErrorCode.ERR_CANNOT_RENAME_COLUMN_OF_NOT_NORMAL_TABLE, olapTable.getState());
        }

        String colName = renameClause.getColName();
        String newColName = renameClause.getNewColName();

        Column column = olapTable.getColumn(colName);
        if (column == null) {
            throw ErrorReportException.report(ErrorCode.ERR_BAD_FIELD_ERROR, colName, table.getName());
        }
        Column currentColumn = olapTable.getColumn(newColName);
        if (currentColumn != null) {
            throw ErrorReportException.report(ErrorCode.ERR_DUP_FIELDNAME, newColName);
        }

        // A rename can create the ambiguity that CREATE TABLE refuses: zstd_compression_columns is
        // rendered as "<name>:<bytes>", and the parser resolves a whole token as a column name before
        // splitting it, so a column renamed INTO that rendered form would make the table's own DDL name
        // the wrong column. The property is not restated here and nothing else revalidates it.
        // Gate on the nomination SET, not the page-size map: the set is what getCommonProperties
        // renders, and the map is null whenever no nomination carries an explicit size -- which used
        // to skip these checks entirely for the plain "zstd_compression_columns = v" case.
        Set<ColumnId> zstdCompressionColumns = olapTable.getZstdCompressionColumnIds();
        Map<ColumnId, Integer> zstdCompressionPageSizes = olapTable.getZstdCompressionPageSizes();
        if (zstdCompressionColumns != null && !zstdCompressionColumns.isEmpty()) {
            // A nominated column's name has to be writable into the property text at all. Renaming it
            // to something carrying a delimiter does not fail here today, it fails later and silently:
            // a comma splits the entry in two (naming other columns, or none), and leading/trailing
            // whitespace is trimmed on the way back in, resolving to a different column.
            if (zstdCompressionColumns.contains(column.getColumnId())) {
                String unrepresentable = PropertyAnalyzer.zstdCompressionNameUnrepresentable(newColName);
                if (unrepresentable != null) {
                    throw ErrorReportException.report(ErrorCode.ERR_COMMON_ERROR,
                            "Cannot rename " + colName + " to " + newColName + ": " + unrepresentable
                                    + ". Remove the column from "
                                    + PropertyAnalyzer.PROPERTIES_ZSTD_COMPRESSION_COLUMNS
                                    + " first, or pick another name.");
                }
            }
        }
        if (zstdCompressionPageSizes != null && !zstdCompressionPageSizes.isEmpty()) {
            // Both roles move, so the check is against the whole post-rename schema rather than just
            // the new name: renaming some other column INTO the rendered form breaks it, and so does
            // renaming the nominated column so that IT renders as a column that was already there.
            Set<String> postRenameNames = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);
            for (Column existing : olapTable.getBaseSchema()) {
                postRenameNames.add(existing.getName().equalsIgnoreCase(colName) ? newColName : existing.getName());
            }
            for (Map.Entry<ColumnId, Integer> entry : zstdCompressionPageSizes.entrySet()) {
                Column nominated = olapTable.getColumn(entry.getKey());
                if (nominated == null || entry.getValue() == null || entry.getValue() <= 0) {
                    continue;
                }
                String nominatedName = nominated.getName().equalsIgnoreCase(colName) ? newColName : nominated.getName();
                String rendered = nominatedName + ":" + entry.getValue();
                if (postRenameNames.contains(rendered)) {
                    throw ErrorReportException.report(ErrorCode.ERR_COMMON_ERROR,
                            "Cannot rename " + colName + " to " + newColName + ": the table would then have a column "
                                    + "named '" + rendered + "', which is exactly how "
                                    + PropertyAnalyzer.PROPERTIES_ZSTD_COMPRESSION_COLUMNS + " renders column "
                                    + nominatedName + ", so the table's own DDL could not tell the two apart. "
                                    + "Drop the page size from that entry first, or pick another name.");
                }
            }
        }

        ColumnRenameInfo columnRenameInfo = new ColumnRenameInfo(db.getId(), table.getId(), colName, newColName);
        GlobalStateMgr.getCurrentState().getEditLog().logColumnRename(columnRenameInfo, wal -> {
            olapTable.renameColumn(colName, newColName);
        });
        LOG.info("rename column {} to {}", colName, newColName);
    }

    public void replayRenameColumn(ColumnRenameInfo columnRenameInfo) throws DdlException {
        long dbId = columnRenameInfo.getDbId();
        long tableId = columnRenameInfo.getTableId();
        String colName = columnRenameInfo.getColumnName();
        String newColName = columnRenameInfo.getNewColumnName();
        Database db = getDb(dbId);
        try (AutoCloseableLock ignore = new AutoCloseableLock(db.getId(), tableId, LockType.WRITE)) {
            OlapTable olapTable = (OlapTable) getTable(db.getId(), tableId);
            olapTable.renameColumn(colName, newColName);
            LOG.info("replay rename column[{}] to {}", colName, newColName);
        }
    }

    // properties must be checked before this call
    public void modifyTableDynamicPartition(Database db, OlapTable table, Map<String, String> properties)
            throws DdlException {
        Map<String, String> logProperties = new HashMap<>(properties);
        TableProperty tableProperty = table.getTableProperty();
        Map<String, String> analyzedDynamicPartition = DynamicPartitionUtil.analyzeDynamicPartition(properties);

        ModifyTablePropertyOperationLog info =
                new ModifyTablePropertyOperationLog(db.getId(), table.getId(), logProperties);
        GlobalStateMgr.getCurrentState().getEditLog().logDynamicPartition(info, wal -> {
            tableProperty.modifyTableProperties(analyzedDynamicPartition);
            tableProperty.buildDynamicProperty();
            DynamicPartitionUtil.registerOrRemovePartitionScheduleInfo(db.getId(), table);
        });
    }

    private void alterPartitionLiveNumber(Database db,
                                          OlapTable table,
                                          Map<String, String> properties,
                                          List<Runnable> appliers) throws DdlException {
        if (!table.getPartitionInfo().isRangePartition()) {
            throw new DdlException("Table[" + table.getName() + "] is not range partitioned. "
                    + "no need to set partition live number.");
        }
        int partitionLiveNumber = PropertyAnalyzer.analyzePartitionLiveNumber(properties, true);
        TableProperty tableProperty = table.getTableProperty();
        appliers.add(() -> {
            tableProperty.modifyTableProperties(
                    PropertyAnalyzer.PROPERTIES_PARTITION_LIVE_NUMBER, String.valueOf(partitionLiveNumber));
            tableProperty.setPartitionTTLNumber(partitionLiveNumber);
            if (partitionLiveNumber == TableProperty.INVALID) {
                GlobalStateMgr.getCurrentState().getDynamicPartitionScheduler()
                        .removeTtlPartitionTable(db.getId(), table.getId());
            } else {
                GlobalStateMgr.getCurrentState().getDynamicPartitionScheduler()
                        .registerTtlPartitionTable(db.getId(), table.getId());
            }
        });
    }

    private void alterLoadInitialOpenPartitionNumber(OlapTable table,
                                                     Map<String, String> properties,
                                                     List<Runnable> appliers) {
        int value = PropertyAnalyzer.analyzeLoadInitialOpenPartitionNumber(properties, true);
        TableProperty tableProperty = table.getTableProperty();
        appliers.add(() -> {
            tableProperty.modifyTableProperties(
                    PropertyAnalyzer.PROPERTIES_LOAD_INITIAL_OPEN_PARTITION_NUMBER, String.valueOf(value));
            tableProperty.buildLoadInitialOpenPartitionNumber();
        });
    }

    private void alterStorageMedium(OlapTable table,
                                    Map<String, String> properties,
                                    List<Runnable> appliers) throws DdlException {
        try {
            DataProperty dataProperty = PropertyAnalyzer.analyzeDataProperty(
                    properties, DataProperty.getInferredDefaultDataProperty(), false);
            TStorageMedium storageMedium = dataProperty.getStorageMedium();
            appliers.add(() -> {
                table.setStorageMedium(storageMedium);
                table.getTableProperty().modifyTableProperties(PropertyAnalyzer.PROPERTIES_STORAGE_COOLDOWN_TIME,
                        String.valueOf(dataProperty.getCooldownTimeMs()));
            });
        } catch (AnalysisException ex) {
            throw new DdlException(ex.getMessage());
        }
    }

    private void alterStorageCooldownTTL(OlapTable table,
                                       Map<String, String> properties,
                                       List<Runnable> appliers) throws DdlException {
        try {
            String storageCoolDownTTL = properties.get(PropertyAnalyzer.PROPERTIES_STORAGE_COOLDOWN_TTL);
            PeriodDuration periodDuration = PropertyAnalyzer.analyzeStorageCoolDownTTL(properties, true);
            TableProperty tableProperty = table.getTableProperty();
            appliers.add(() -> {
                tableProperty.modifyTableProperties(
                        PropertyAnalyzer.PROPERTIES_STORAGE_COOLDOWN_TTL, storageCoolDownTTL);
                tableProperty.setStorageCoolDownTTL(periodDuration);
            });
        } catch (AnalysisException ex) {
            throw new DdlException(ex.getMessage());
        }
    }

    private void alterDataCachePartitionDuration(OlapTable table,
                                                 Map<String, String> properties,
                                                 List<Runnable> appliers) throws DdlException {
        try {
            String partitionDuration = properties.get(PropertyAnalyzer.PROPERTIES_DATACACHE_PARTITION_DURATION);
            PeriodDuration periodDuration = PropertyAnalyzer.analyzeDataCachePartitionDuration(properties);
            TableProperty tableProperty = table.getTableProperty();
            appliers.add(() -> {
                tableProperty.modifyTableProperties(
                        PropertyAnalyzer.PROPERTIES_DATACACHE_PARTITION_DURATION, partitionDuration);
                tableProperty.setDataCachePartitionDuration(periodDuration);
            });
        } catch (AnalysisException ex) {
            throw new DdlException(ex.getMessage());
        }
    }

    private void alterLabelsLocation(OlapTable table,
                                    Map<String, String> properties,
                                    List<Runnable> appliers) throws DdlException {
        if (table.getColocateGroup() != null) {
            throw new DdlException("Cannot set location for colocate table");
        }
        String location = properties.get(PropertyAnalyzer.PROPERTIES_LABELS_LOCATION);
        PropertyAnalyzer.analyzeLocation(properties, true);
        appliers.add(() -> {
            table.setLocation(location);
        });
    }

    private void alterPartitionTTL(OlapTable table,
                                   Map<String, String> properties,
                                   List<Runnable> appliers) throws DdlException {
        if (!table.getPartitionInfo().isRangePartition()) {
            throw new DdlException("Table[" + table.getName() + "] is not range partitioned. "
                    + "no need to set partition ttl.");
        }
        Pair<String, PeriodDuration> ttlDuration = PropertyAnalyzer.analyzePartitionTTL(properties, true);
        TableProperty tableProperty = table.getTableProperty();
        appliers.add(() -> {
            tableProperty.modifyTableProperties(
                    PropertyAnalyzer.PROPERTIES_PARTITION_TTL, ttlDuration.first);
            tableProperty.setPartitionTTL(ttlDuration.second);
        });
    }

    private void alterPartitionRetentionCondition(Database db,
                                                  OlapTable table,
                                                  Map<String, String> properties,
                                                  List<Runnable> appliers) throws DdlException {
        if (!table.getPartitionInfo().isPartitioned()) {
            throw new DdlException("Table[" + table.getName() + "] is not partitioned. "
                    + "no need to set partition retention condition.");
        }
        String ttlRetentionCondition = PropertyAnalyzer
                .analyzePartitionRetentionCondition(db, table, properties, true, null);
        TableProperty tableProperty = table.getTableProperty();
        appliers.add(() -> {
            tableProperty.modifyTableProperties(
                    PropertyAnalyzer.PROPERTIES_PARTITION_RETENTION_CONDITION, ttlRetentionCondition);
            tableProperty.setPartitionRetentionCondition(ttlRetentionCondition);
            // register or remove ttl partition table
            if (Strings.isNullOrEmpty(ttlRetentionCondition)) {
                GlobalStateMgr.getCurrentState().getDynamicPartitionScheduler().removeTtlPartitionTable(db.getId(),
                        table.getId());
            } else {
                GlobalStateMgr.getCurrentState().getDynamicPartitionScheduler().registerTtlPartitionTable(db.getId(),
                        table.getId());
            }
        });
    }

    private void alterTimeDriftConstraint(OlapTable table,
                                        Map<String, String> properties,
                                        List<Runnable> appliers) {
        String spec = properties.get(PropertyAnalyzer.PROPERTIES_TIME_DRIFT_CONSTRAINT);
        PropertyAnalyzer.analyzeTimeDriftConstraint(spec, table, properties);
        TableProperty tableProperty = table.getTableProperty();
        appliers.add(() -> {
            tableProperty.modifyTableProperties(PropertyAnalyzer.PROPERTIES_TIME_DRIFT_CONSTRAINT, spec);
            tableProperty.setTimeDriftConstraintSpec(spec);
        });
    }

    private void alterEnableStatisticCollectOnFirstLoad(OlapTable table,
                                                        Map<String, String> properties,
                                                        List<Runnable> appliers) {
        boolean enable = PropertyAnalyzer.analyzeEnableStatisticCollectOnFirstLoad(properties);
        properties.remove(PropertyAnalyzer.PROPERTIES_ENABLE_STATISTIC_COLLECT_ON_FIRST_LOAD);
        appliers.add(() -> {
            table.setEnableStatisticCollectOnFirstLoad(enable);
        });
    }

    private void alterEnableStatisticAutoCollect(OlapTable table,
                                                 Map<String, String> properties,
                                                 List<Runnable> appliers) {
        boolean enable = PropertyAnalyzer.analyzeBooleanPropStrictly(properties,
                PropertyAnalyzer.PROPERTIES_ENABLE_STATISTIC_AUTO_COLLECT, true);
        appliers.add(() -> table.setEnableStatisticAutoCollect(enable));
    }

    private void alterEnableTabletWriteLog(OlapTable table,
                                           Map<String, String> properties,
                                           List<Runnable> appliers) throws DdlException {
        if (!table.isCloudNativeTable()) {
            throw new DdlException("Property " + PropertyAnalyzer.PROPERTIES_ENABLE_TABLET_WRITE_LOG +
                    " can only be set for cloud native tables");
        }
        boolean enable = PropertyAnalyzer.analyzeBooleanPropStrictly(properties,
                PropertyAnalyzer.PROPERTIES_ENABLE_TABLET_WRITE_LOG, false);
        appliers.add(() -> table.setEnableTabletWriteLog(enable));
    }

    private void alterCloudNativeFastSchemaEvolutionV2(OlapTable table,
                                                       Map<String, String> properties,
                                                       List<Runnable> appliers) {
        boolean value = PropertyAnalyzer.analyzeCloudNativeFastSchemaEvolutionV2(table.getType(), properties, true);
        appliers.add(() -> {
            ((LakeTable) table).setFastSchemaEvolutionV2(value);
        });
    }

    private void alterLakeCompactionMaxParallel(OlapTable table,
                                                Map<String, String> properties,
                                                List<Runnable> appliers) throws DdlException {
        if (!table.isCloudNativeTableOrMaterializedView()) {
            throw new DdlException("Property " + PropertyAnalyzer.PROPERTIES_LAKE_COMPACTION_MAX_PARALLEL +
                    " can only be set for cloud native tables");
        }
        String value = properties.remove(PropertyAnalyzer.PROPERTIES_LAKE_COMPACTION_MAX_PARALLEL);
        try {
            int maxParallel = Integer.parseInt(value);
            if (maxParallel < 0) {
                throw new DdlException("Invalid lake_compaction_max_parallel value: " + value +
                        ". Value must be non-negative.");
            }
            appliers.add(() -> {
                table.setLakeCompactionMaxParallel(maxParallel);
            });
        } catch (NumberFormatException e) {
            throw new DdlException("Invalid lake_compaction_max_parallel value: " + value +
                    ". Value must be an integer.");
        }
    }

    private void alterLightWeightTabletCreation(Database db, OlapTable table,
                                                Map<String, String> properties,
                                                List<Runnable> appliers) throws DdlException {
        if (!table.isCloudNativeTable()) {
            throw new DdlException("Property " + PropertyAnalyzer.PROPERTIES_LIGHT_WEIGHT_TABLET_CREATION +
                    " can only be set for cloud native tables");
        }
        // Strict validation: AlterTableClauseAnalyzer matches at most one branch in its
        // else-if chain, so if light_weight_tablet_creation comes after another recognized
        // property in a multi-property ALTER, its analyzer branch is skipped. Validate
        // here as well to ensure invalid values are always rejected.
        String value = properties.remove(PropertyAnalyzer.PROPERTIES_LIGHT_WEIGHT_TABLET_CREATION);
        if (!"true".equalsIgnoreCase(value) && !"false".equalsIgnoreCase(value)) {
            throw new DdlException("Property " + PropertyAnalyzer.PROPERTIES_LIGHT_WEIGHT_TABLET_CREATION +
                    " must be bool type(false/true)");
        }
        boolean newValue = Boolean.parseBoolean(value);
        // true -> false: tablets that never published (visibleVersion == 1) have no v1
        // metadata or schema file in object storage. Re-dispatch CreateReplicaTask for those
        // tablets so that downgrade to a version without the CN-side fallback can read v1
        // from object storage.
        if (table.isLightWeightTabletCreation() && !newValue) {
            backfillLightWeightTabletMetadata(db, table);
        }
        appliers.add(() -> table.setLightWeightTabletCreation(newValue));
    }

    private void backfillLightWeightTabletMetadata(Database db, OlapTable table) throws DdlException {
        ConnectContext ctx = ConnectContext.get();
        ComputeResource computeResource = ctx != null ? ctx.getCurrentComputeResource()
                                                      : WarehouseManager.DEFAULT_RESOURCE;
        List<PhysicalPartition> partitionsToBackfill = new ArrayList<>();
        for (Partition partition : table.getPartitions()) {
            for (PhysicalPartition pp : partition.getSubPartitions()) {
                if (pp.getVisibleVersion() == PhysicalPartition.PARTITION_INIT_VERSION) {
                    partitionsToBackfill.add(pp);
                }
            }
        }
        if (partitionsToBackfill.isEmpty()) {
            return;
        }
        LOG.info("backfilling tablet metadata for table {}.{}: {} physical partitions",
                db.getFullName(), table.getName(), partitionsToBackfill.size());
        buildPartitions(db, table, partitionsToBackfill, computeResource, true /* backfill */);
    }

    private void alterTableQueryTimeout(OlapTable table,
                                       Map<String, String> properties,
                                       List<Runnable> appliers) throws DdlException {
        try {
            int tableQueryTimeout = PropertyAnalyzer.analyzeTableQueryTimeout(properties);
            appliers.add(() -> table.setTableQueryTimeout(tableQueryTimeout));
        } catch (AnalysisException ex) {
            throw new DdlException(ex.getMessage());
        }
    }

    private void alterTabletReshardTargetSize(OlapTable table, Map<String, String> properties,
                                              Map<String, String> propertiesToPersist,
                                              List<Runnable> appliers) throws DdlException {
        if (!table.isRangeDistribution()) {
            throw new DdlException(PropertyAnalyzer.TABLET_RESHARD_TARGET_SIZE_RANGE_ONLY_MSG);
        }
        long size;
        try {
            size = PropertyAnalyzer.analyzeTableTabletReshardTargetSize(
                    properties.remove(PropertyAnalyzer.PROPERTIES_TABLET_RESHARD_TARGET_SIZE), true);
        } catch (SemanticException e) {
            throw new DdlException(e.getMessage(), e);
        }
        // Store and journal the parsed value, as CREATE TABLE does, so "+1073741824" reads back as "1073741824";
        // "" (a clear) stays "".
        String value = size == 0L ? "" : String.valueOf(size);
        propertiesToPersist.put(PropertyAnalyzer.PROPERTIES_TABLET_RESHARD_TARGET_SIZE, value);
        // The same steps replay takes, so an empty value removes the property here as it does on a follower.
        appliers.add(() -> {
            TableProperty tableProperty = table.getTableProperty();
            tableProperty.modifyTableProperties(PropertyAnalyzer.PROPERTIES_TABLET_RESHARD_TARGET_SIZE, value);
            tableProperty.buildTabletReshardTargetSize();
        });
    }

    private void alterDataCacheEnable(Database db, OlapTable table,
                                      Map<String, String> properties,
                                      List<Runnable> appliers) throws DdlException {
        // We need hold lock to prevent concurrent partition additions/drops while we iterate over the partition list
        // and update DataCacheInfo.
        // However since the caller in AlterJobExecutor have already locked the database, we don't need to lock again here.
        boolean isEnable;
        try {
            isEnable = PropertyAnalyzer.analyzeDataCacheEnable(properties);
        } catch (AnalysisException ex) {
            throw new DdlException(ex.getMessage());
        }

        if (!table.isCloudNativeTableOrMaterializedView()) {
            throw new DdlException("Property 'datacache.enable' is only supported for cloud native tables");
        }

        // Collect partitions that need shard group update
        PartitionInfo partitionInfo = table.getPartitionInfo();
        Collection<Partition> partitions = table.getPartitions();
        List<Partition> partitionsToUpdateShardGroup = new ArrayList<>();

        for (Partition partition : partitions) {
            DataCacheInfo dataCacheInfo = partitionInfo.getDataCacheInfo(partition.getId());
            if (dataCacheInfo == null || isEnable != dataCacheInfo.isEnabled()) {
                partitionsToUpdateShardGroup.add(partition);
            }
        }

        // Call StarOS to update shard groups BEFORE persisting
        if (!partitionsToUpdateShardGroup.isEmpty()) {
            GlobalStateMgr.getCurrentState().getStarOSAgent()
                    .updateShardGroup(partitionsToUpdateShardGroup, isEnable);
        }

        // Add applier for table property + partition DataCacheInfo updates.
        // Note: We do NOT write a separate OP_BATCH_MODIFY_PARTITION log here.
        // The partition-level DataCacheInfo is derived from the table property during
        // replay of OP_ALTER_TABLE_PROPERTIES (see replayModifyTableProperty), ensuring
        // atomicity — a single edit log entry covers both table and partition state.
        appliers.add(() -> {
            // Update table property
            table.setDataCacheEnable(isEnable);

            // Update partition DataCacheInfo in memory
            for (Partition partition : partitions) {
                DataCacheInfo dataCacheInfo = partitionInfo.getDataCacheInfo(partition.getId());
                boolean asyncWriteBack = dataCacheInfo != null && dataCacheInfo.isAsyncWriteBack();
                partitionInfo.setDataCacheInfo(partition.getId(), new DataCacheInfo(isEnable, asyncWriteBack));
            }
        });
    }

    public void alterTableProperties(Database db, OlapTable table, Map<String, String> properties)
            throws DdlException {
        Map<String, String> propertiesToPersist = new HashMap<>(properties);
        List<Runnable> appliers = new ArrayList<>();
        if (propertiesToPersist.containsKey(PropertyAnalyzer.PROPERTIES_PARTITION_LIVE_NUMBER)) {
            alterPartitionLiveNumber(db, table, properties, appliers);
        }
        if (propertiesToPersist.containsKey(PropertyAnalyzer.PROPERTIES_LOAD_INITIAL_OPEN_PARTITION_NUMBER)) {
            alterLoadInitialOpenPartitionNumber(table, properties, appliers);
        }
        if (propertiesToPersist.containsKey(PropertyAnalyzer.PROPERTIES_STORAGE_MEDIUM)) {
            alterStorageMedium(table, properties,  appliers);
        }
        if (propertiesToPersist.containsKey(PropertyAnalyzer.PROPERTIES_STORAGE_COOLDOWN_TTL)) {
            alterStorageCooldownTTL(table, properties, appliers);
        }
        if (propertiesToPersist.containsKey(PropertyAnalyzer.PROPERTIES_DATACACHE_PARTITION_DURATION)) {
            alterDataCachePartitionDuration(table, properties, appliers);
        }
        if (propertiesToPersist.containsKey(PropertyAnalyzer.PROPERTIES_LABELS_LOCATION)) {
            alterLabelsLocation(table, properties, appliers);
        }
        if (propertiesToPersist.containsKey(PropertyAnalyzer.PROPERTIES_PARTITION_TTL)) {
            alterPartitionTTL(table, properties, appliers);
        }
        if (propertiesToPersist.containsKey(PropertyAnalyzer.PROPERTIES_PARTITION_RETENTION_CONDITION)) {
            alterPartitionRetentionCondition(db, table, properties, appliers);
        }
        if (propertiesToPersist.containsKey(PropertyAnalyzer.PROPERTIES_TIME_DRIFT_CONSTRAINT)) {
            alterTimeDriftConstraint(table, properties, appliers);
        }
        if (propertiesToPersist.containsKey(PropertyAnalyzer.PROPERTIES_ENABLE_STATISTIC_COLLECT_ON_FIRST_LOAD)) {
            alterEnableStatisticCollectOnFirstLoad(table, properties, appliers);
        }
        if (propertiesToPersist.containsKey(PropertyAnalyzer.PROPERTIES_ENABLE_STATISTIC_AUTO_COLLECT)) {
            alterEnableStatisticAutoCollect(table, properties, appliers);
        }
        if (propertiesToPersist.containsKey(PropertyAnalyzer.PROPERTIES_ENABLE_TABLET_WRITE_LOG)) {
            alterEnableTabletWriteLog(table, properties, appliers);
        }
        if (propertiesToPersist.containsKey(PropertyAnalyzer.PROPERTIES_CLOUD_NATIVE_FAST_SCHEMA_EVOLUTION_V2)) {
            alterCloudNativeFastSchemaEvolutionV2(table, properties, appliers);
        }
        if (propertiesToPersist.containsKey(PropertyAnalyzer.PROPERTIES_LAKE_COMPACTION_MAX_PARALLEL)) {
            alterLakeCompactionMaxParallel(table, properties, appliers);
        }
        if (propertiesToPersist.containsKey(PropertyAnalyzer.PROPERTIES_LIGHT_WEIGHT_TABLET_CREATION)) {
            alterLightWeightTabletCreation(db, table, properties, appliers);
        }
        if (propertiesToPersist.containsKey(PropertyAnalyzer.PROPERTIES_TABLE_QUERY_TIMEOUT)) {
            alterTableQueryTimeout(table, properties, appliers);
        }
        if (propertiesToPersist.containsKey(PropertyAnalyzer.PROPERTIES_TABLET_RESHARD_TARGET_SIZE)) {
            alterTabletReshardTargetSize(table, properties, propertiesToPersist, appliers);
        }
        if (propertiesToPersist.containsKey(PropertyAnalyzer.PROPERTIES_DATACACHE_ENABLE)) {
            alterDataCacheEnable(db, table, properties, appliers);
        }
        if (!properties.isEmpty()) {
            throw new DdlException("Modify failed because unknown properties: " + properties);
        }

        if (!appliers.isEmpty()) {
            ModifyTablePropertyOperationLog info =
                    new ModifyTablePropertyOperationLog(db.getId(), table.getId(), propertiesToPersist);
            GlobalStateMgr.getCurrentState().getEditLog().logAlterTableProperties(info, wal -> {
                for (Runnable applier : appliers) {
                    applier.run();
                }
            });
        }
    }

    /**
     * Set replication number for unpartitioned table.
     * ATTN: only for unpartitioned table now.
     *
     * @param db
     * @param table
     * @param properties
     * @throws DdlException
     */
    // The caller need to hold the db write lock
    public void modifyTableReplicationNum(Database db, OlapTable table, Map<String, String> properties)
            throws DdlException {
        if (table.hasColocateGroup()) {
            throw new DdlException("table " + table.getName() + " is colocate table, cannot change replicationNum");
        }

        String defaultReplicationNumName = "default." + PropertyAnalyzer.PROPERTIES_REPLICATION_NUM;
        PartitionInfo partitionInfo = table.getPartitionInfo();
        if (partitionInfo.isRangePartition()) {
            throw new DdlException(
                    "This is a range partitioned table, you should specify partitions with MODIFY PARTITION clause." +
                            " If you want to set default replication number, please use '" + defaultReplicationNumName +
                            "' instead of '" + PropertyAnalyzer.PROPERTIES_REPLICATION_NUM + "' to escape misleading.");
        }

        // unpartitioned table
        // update partition replication num
        String partitionName = table.getName();
        Partition partition = table.getPartition(partitionName);
        if (partition == null) {
            throw new DdlException("Partition does not exist. name: " + partitionName);
        }

        short replicationNum = Short.parseShort(properties.get(PropertyAnalyzer.PROPERTIES_REPLICATION_NUM));
        DataProperty newDataProperty = partitionInfo.getDataProperty(partition.getId());

        // log
        ModifyPartitionInfo info = new ModifyPartitionInfo(db.getId(), table.getId(), partition.getId(),
                newDataProperty, replicationNum);
        GlobalStateMgr.getCurrentState().getEditLog().logModifyPartition(info, wal -> {
            partitionInfo.setReplicationNum(partition.getId(), replicationNum);
            // update table default replication num
            table.setReplicationNum(replicationNum);
        });
        LOG.info("modify partition[{}-{}-{}] replication num to {}", db.getOriginName(), table.getName(),
                partition.getName(), replicationNum);
    }

    /**
     * Set default replication number for a specified table.
     * You can see the default replication number by Show Create Table stmt.
     *
     * @param db
     * @param table
     * @param properties
     */
    // The caller need to hold the db write lock
    public void modifyTableDefaultReplicationNum(Database db, OlapTable table, Map<String, String> properties)
            throws DdlException {
        Locker locker = new Locker();
        Preconditions.checkArgument(locker.isDbWriteLockHeldByCurrentThread(db));
        if (table.hasColocateGroup()) {
            throw new DdlException("table " + table.getName() + " is colocate table, cannot change replicationNum");
        }

        // check unpartitioned table
        PartitionInfo partitionInfo = table.getPartitionInfo();
        Partition partition = null;
        boolean isUnpartitionedTable = (partitionInfo.getType() == PartitionType.UNPARTITIONED);
        if (isUnpartitionedTable) {
            String partitionName = table.getName();
            partition = table.getPartition(partitionName);
            if (partition == null) {
                throw new DdlException("Partition does not exist. name: " + partitionName);
            }
        }

        short replicationNum = Short.parseShort(properties.getOrDefault(PropertyAnalyzer.PROPERTIES_REPLICATION_NUM,
                String.valueOf(RunMode.defaultReplicationNum())));
        TableProperty tableProperty = table.getTableProperty();

        // log
        ModifyTablePropertyOperationLog info =
                new ModifyTablePropertyOperationLog(db.getId(), table.getId(), properties);
        final Partition finalPartition = partition;
        GlobalStateMgr.getCurrentState().getEditLog().logModifyReplicationNum(info, wal -> {
            tableProperty.modifyTableProperties(properties);
            tableProperty.setReplicationNum(replicationNum);
            // update partition replication num if this table is unpartitioned table
            if (isUnpartitionedTable) {
                partitionInfo.setReplicationNum(finalPartition.getId(), replicationNum);
            }
        });
        LOG.info("modify table[{}] replication num to {}", table.getName(),
                properties.get(PropertyAnalyzer.PROPERTIES_REPLICATION_NUM));
    }

    // The property must be checked before this call
    public void modifyTableEnablePersistentIndexMeta(Database db, OlapTable table, Map<String, String> properties) {
        Locker locker = new Locker();
        Preconditions.checkArgument(locker.isDbWriteLockHeldByCurrentThread(db));
        TableProperty tableProperty = table.getTableProperty();

        ModifyTablePropertyOperationLog info =
                new ModifyTablePropertyOperationLog(db.getId(), table.getId(), properties);
        GlobalStateMgr.getCurrentState().getEditLog().logModifyEnablePersistentIndex(info, wal -> {
            tableProperty.modifyTableProperties(properties);
            tableProperty.buildEnablePersistentIndex();
            if (table.isCloudNativeTable()) {
                // now default to CLOUD_NATIVE
                tableProperty.buildPersistentIndexType();
            }
        });
    }

    // The property must be checked before this call
    public void modifyFlatJsonMeta(Database db, OlapTable table, FlatJsonConfig flatJsonConfig) {
        Locker locker = new Locker();
        Preconditions.checkArgument(locker.isDbWriteLockHeldByCurrentThread(db));

        ModifyTablePropertyOperationLog info = new ModifyTablePropertyOperationLog(
                db.getId(),
                table.getId(),
                flatJsonConfig.toProperties()
        );
        GlobalStateMgr.getCurrentState().getEditLog().logModifyFlatJsonConfig(info, wal -> {
            table.setFlatJsonConfig(flatJsonConfig);
        });
    }

    public void modifyBinlogMeta(Database db, OlapTable table, BinlogConfig binlogConfig) {
        Locker locker = new Locker();
        Preconditions.checkArgument(locker.isDbWriteLockHeldByCurrentThread(db));
        ModifyTablePropertyOperationLog log = new ModifyTablePropertyOperationLog(
                db.getId(),
                table.getId(),
                binlogConfig.toProperties());
        GlobalStateMgr.getCurrentState().getEditLog().logModifyBinlogConfig(log, wal -> {
            if (!binlogConfig.getBinlogEnable()) {
                table.clearBinlogAvailableVersion();
                table.setBinlogTxnId(BinlogConfig.INVALID);
            }
            table.setCurBinlogConfig(binlogConfig);
        });
    }

    public void modifyTableConstraint(Database db,
                                      OlapTable olapTable,
                                      Map<String, String> properties) {
        TableProperty tableProperty = olapTable.getTableProperty();
        ModifyTablePropertyOperationLog info =
                new ModifyTablePropertyOperationLog(db.getId(), olapTable.getId(), properties);
        GlobalStateMgr.getCurrentState().getEditLog().logModifyConstraint(info, wal -> {
            tableProperty.modifyTableProperties(properties);
            tableProperty.buildConstraint();
        });
    }

    // The caller need to hold the db write lock
    public void modifyTableWriteQuorum(Database db, OlapTable table, Map<String, String> properties) {
        Locker locker = new Locker();
        Preconditions.checkArgument(locker.isDbWriteLockHeldByCurrentThread(db));
        TableProperty tableProperty = table.getTableProperty();

        ModifyTablePropertyOperationLog info =
                new ModifyTablePropertyOperationLog(db.getId(), table.getId(), properties);
        GlobalStateMgr.getCurrentState().getEditLog().logModifyWriteQuorum(info, wal -> {
            tableProperty.modifyTableProperties(properties);
            tableProperty.buildWriteQuorum();
        });
    }

    // The caller need to hold the db write lock
    public void modifyTableReplicatedStorage(Database db, OlapTable table, Map<String, String> properties) {
        Locker locker = new Locker();
        Preconditions.checkArgument(locker.isDbWriteLockHeldByCurrentThread(db));
        TableProperty tableProperty = table.getTableProperty();

        ModifyTablePropertyOperationLog info =
                new ModifyTablePropertyOperationLog(db.getId(), table.getId(), properties);
        GlobalStateMgr.getCurrentState().getEditLog().logModifyReplicatedStorage(info, wal -> {
            tableProperty.modifyTableProperties(properties);
            tableProperty.buildReplicatedStorage();
        });
    }

    // The caller need to hold the db write lock
    public void modifyTableAutomaticBucketSize(Database db, OlapTable table, Map<String, String> properties) {
        Locker locker = new Locker();
        Preconditions.checkArgument(locker.isDbWriteLockHeldByCurrentThread(db));
        TableProperty tableProperty = table.getTableProperty();

        ModifyTablePropertyOperationLog info =
                new ModifyTablePropertyOperationLog(db.getId(), table.getId(), properties);
        GlobalStateMgr.getCurrentState().getEditLog().logModifyBucketSize(info, wal -> {
            tableProperty.modifyTableProperties(properties);
            tableProperty.buildBucketSize();
        });
    }

    // The property must be checked before this call
    public void modifyTableMutableBucketNum(Database db, OlapTable table, Map<String, String> properties) {
        Locker locker = new Locker();
        Preconditions.checkArgument(locker.isDbWriteLockHeldByCurrentThread(db));
        TableProperty tableProperty = table.getTableProperty();

        ModifyTablePropertyOperationLog info = new ModifyTablePropertyOperationLog(db.getId(), table.getId(),
                properties);
        GlobalStateMgr.getCurrentState().getEditLog().logModifyMutableBucketNum(info, wal -> {
            tableProperty.modifyTableProperties(properties);
            tableProperty.buildMutableBucketNum();
        });
    }

    // The property must be checked before this call
    public void modifyTableEnableLoadProfile(Database db, OlapTable table, Map<String, String> properties) {
        Locker locker = new Locker();
        Preconditions.checkArgument(locker.isDbWriteLockHeldByCurrentThread(db));
        TableProperty tableProperty = table.getTableProperty();
        ModifyTablePropertyOperationLog info =
                new ModifyTablePropertyOperationLog(db.getId(), table.getId(), properties);
        GlobalStateMgr.getCurrentState().getEditLog().logModifyEnableLoadProfile(info, wal -> {
            tableProperty.modifyTableProperties(properties);
            tableProperty.buildEnableLoadProfile();
        });
    }

    // The property must be checked before this call
    public void modifyTableBaseCompactionForbiddenTimeRanges(Database db, OlapTable table, Map<String, String> properties) {
        Locker locker = new Locker();
        Preconditions.checkArgument(locker.isDbWriteLockHeldByCurrentThread(db));
        TableProperty tableProperty = table.getTableProperty();
        ModifyTablePropertyOperationLog info = new ModifyTablePropertyOperationLog(db.getId(), table.getId(),
                properties);
        GlobalStateMgr.getCurrentState().getEditLog().logModifyBaseCompactionForbiddenTimeRanges(info, wal -> {
            tableProperty.modifyTableProperties(properties);
            tableProperty.buildBaseCompactionForbiddenTimeRanges();
        });
    }

    public void modifyTablePrimaryIndexCacheExpireSec(Database db, OlapTable table, Map<String, String> properties) {
        Locker locker = new Locker();
        Preconditions.checkArgument(locker.isDbWriteLockHeldByCurrentThread(db));
        TableProperty tableProperty = table.getTableProperty();
        ModifyTablePropertyOperationLog info = new ModifyTablePropertyOperationLog(db.getId(), table.getId(),
                properties);
        GlobalStateMgr.getCurrentState().getEditLog().logModifyPrimaryIndexCacheExpireSec(info, wal -> {
            tableProperty.modifyTableProperties(properties);
            tableProperty.buildPrimaryIndexCacheExpireSec();
        });
    }

    public void modifyTableMeta(Database db, OlapTable table, Map<String, String> properties,
                                TTabletMetaType metaType) {
        if (metaType == TTabletMetaType.ENABLE_PERSISTENT_INDEX) {
            modifyTableEnablePersistentIndexMeta(db, table, properties);
        } else if (metaType == TTabletMetaType.WRITE_QUORUM) {
            modifyTableWriteQuorum(db, table, properties);
        } else if (metaType == TTabletMetaType.REPLICATED_STORAGE) {
            modifyTableReplicatedStorage(db, table, properties);
        } else if (metaType == TTabletMetaType.BUCKET_SIZE) {
            modifyTableAutomaticBucketSize(db, table, properties);
        } else if (metaType == TTabletMetaType.MUTABLE_BUCKET_NUM) {
            modifyTableMutableBucketNum(db, table, properties);
        } else if (metaType == TTabletMetaType.BASE_COMPACTION_FORBIDDEN_TIME_RANGES) {
            modifyTableBaseCompactionForbiddenTimeRanges(db, table, properties);
        } else if (metaType == TTabletMetaType.PRIMARY_INDEX_CACHE_EXPIRE_SEC) {
            modifyTablePrimaryIndexCacheExpireSec(db, table, properties);
        } else if (metaType == TTabletMetaType.ENABLE_LOAD_PROFILE) {
            modifyTableEnableLoadProfile(db, table, properties);
        }
    }

    public void setHasForbiddenGlobalDict(String dbName, String tableName, boolean isForbit) throws DdlException {
        Map<String, String> property = new HashMap<>();
        Database db = getDb(dbName);
        if (db == null) {
            throw new DdlException("the DB " + dbName + " is not exist");
        }
        // Optimistically get table by name under no lock.
        Table shadowTable = db.getTable(tableName);
        if (shadowTable == null) {
            throw new DdlException("the DB " + dbName + " table: " + tableName + " doesn't exist");
        }
        // WRITE (not READ): the edit-log callback mutates TableProperty.hasForbiddenGlobalDict, a plain
        // non-volatile boolean that optimizer rules read under a table READ lock. The replay path
        // (replayModifyTableProperty) already takes WRITE here, so match it to serialize the mutation.
        try (AutoCloseableLock ignore = new AutoCloseableLock(db.getId(), shadowTable.getId(), LockType.WRITE)) {
            Table table = getTable(db.getFullName(), tableName);
            if (table == null) {
                throw new DdlException("the DB " + dbName + " table: " + tableName + " doesn't exist");
            }
            if (table.getId() != shadowTable.getId()) {
                throw new DdlException("the DB " + dbName + " table: " + tableName + " has changed, please retry again");
            }

            if (table instanceof OlapTable olapTable) {
                if (isForbit) {
                    property.put(PropertyAnalyzer.ENABLE_LOW_CARD_DICT_TYPE, PropertyAnalyzer.DISABLE_LOW_CARD_DICT);
                } else {
                    property.put(PropertyAnalyzer.ENABLE_LOW_CARD_DICT_TYPE, PropertyAnalyzer.ABLE_LOW_CARD_DICT);
                }
                ModifyTablePropertyOperationLog info =
                        new ModifyTablePropertyOperationLog(db.getId(), table.getId(), property);
                GlobalStateMgr.getCurrentState().getEditLog().logSetHasForbiddenGlobalDict(info, wal -> {
                    olapTable.setHasForbiddenGlobalDict(isForbit);
                    if (isForbit) {
                        IDictManager.getInstance().disableGlobalDict(olapTable.getId());
                    } else {
                        IDictManager.getInstance().enableGlobalDict(olapTable.getId());
                    }
                });
            }
        }
    }

    // Convenience wrapper used by the dictionary thrash guard: add one column to the persisted forbid set.
    public void disableGlobalDictForColumn(long dbId, long tableId, String columnName) {
        updateNoDictColumns(dbId, tableId, java.util.Collections.singleton(columnName),
                java.util.Collections.emptySet(), true);
    }

    // Persist a column-level global-dictionary forbid change: newSet = (existing UNION add) MINUS drop.
    // Idempotent (no-op + no journal write when the set is unchanged). Runs on the leader; the WRITE lock
    // and edit log mirror setHasForbiddenGlobalDict above. Both the thrash guard (add one) and the
    // ALTER TABLE ... DISABLE/ENABLE DICTIONARY clause (add/drop several) funnel through this.
    public void updateNoDictColumns(long dbId, long tableId, Set<String> add, Set<String> drop) {
        updateNoDictColumns(dbId, tableId, add, drop, false);
    }

    // fromThrashGuard: this add was queued asynchronously by the dictionary thrash guard. If an explicit
    // ALTER TABLE ... ENABLE DICTIONARY has cleared the column's in-memory forbid in the meantime, that
    // ENABLE wins: the column must not be re-persisted here, otherwise the late guard write would silently
    // resurrect a forbid the operator just removed. Both callers take the table WRITE lock below, so the
    // "still forbidden?" check and any ENABLE clear are serialized.
    public void updateNoDictColumns(long dbId, long tableId, Set<String> add, Set<String> drop, boolean fromThrashGuard) {
        Database db = getDb(dbId);
        if (db == null) {
            return;
        }
        try (AutoCloseableLock ignore = new AutoCloseableLock(dbId, tableId, LockType.WRITE)) {
            Table table = getTable(dbId, tableId);
            if (!(table instanceof OlapTable olapTable)) {
                return;
            }
            // ENABLE must clear the in-memory forbid for these columns even when the persisted set does not
            // change (e.g. a thrash-guard add is still pending and has not been written yet). hasGlobalDict
            // checks the in-memory set first, so clearing only on a persisted change would leave the column
            // disabled. Followers do the same in replayModifyTableProperty. Clearing a non-forbidden column
            // is a no-op.
            if (drop != null && !drop.isEmpty()) {
                IDictManager.getInstance().clearForbiddenColumns(tableId, drop);
            }
            Set<String> effectiveAdd = add;
            if (fromThrashGuard && add != null && !add.isEmpty()) {
                effectiveAdd = new HashSet<>();
                for (String c : add) {
                    if (IDictManager.getInstance().isColumnForbidden(tableId, c)) {
                        effectiveAdd.add(c);
                    }
                }
            }
            Set<String> newSet = new HashSet<>(olapTable.getNoDictColumns());
            boolean changed = false;
            if (effectiveAdd != null) {
                changed |= newSet.addAll(effectiveAdd);
            }
            if (drop != null) {
                changed |= newSet.removeAll(drop);
            }
            if (!changed) {
                return;
            }
            Map<String, String> property = new HashMap<>();
            property.put(PropertyAnalyzer.PROPERTIES_NO_DICT_COLUMNS, String.join(",", newSet));
            ModifyTablePropertyOperationLog info =
                    new ModifyTablePropertyOperationLog(dbId, tableId, property);
            GlobalStateMgr.getCurrentState().getEditLog().logModifyNoDictColumns(info, wal -> {
                olapTable.setNoDictColumns(newSet);
            });
            LOG.info("persist no-dict columns, table:{} add:{} drop:{} result:{}", tableId, effectiveAdd, drop, newSet);
        }
    }

    public void replayModifyHiveTableColumn(short opCode, ModifyTableColumnOperationLog info) {
        if (info.getDbName() == null) {
            return;
        }
        String hiveExternalDb = info.getDbName();
        String hiveExternalTable = info.getTableName();
        LOG.info("replayModifyTableColumn hiveDb:{},hiveTable:{}", hiveExternalDb, hiveExternalTable);
        List<Column> columns = info.getColumns();
        Database db = getDb(hiveExternalDb);
        HiveTable table;
        Locker locker = new Locker();
        locker.lockDatabase(db.getId(), LockType.WRITE);
        try {
            Table tbl = getTable(db.getFullName(), hiveExternalTable);
            table = (HiveTable) tbl;
            table.replayModifyTableSchema(columns);
        } finally {
            locker.unLockDatabase(db.getId(), LockType.WRITE);
        }
    }

    public void replayModifyColumnComment(short opCode, ModifyColumnCommentLog info) {
        OlapTable table = (OlapTable) getTable(info.getDbId(), info.getTableId());
        if (table == null) {
            return;
        }
        Locker locker = new Locker();
        locker.lockTableWithIntensiveDbLock(info.getDbId(), info.getTableId(), LockType.WRITE);
        try {
            Column olapColumn = table.getColumn(info.getColumnName());
            if (olapColumn != null) {
                olapColumn.setComment(info.getComment());
            }
        } finally {
            locker.unLockTableWithIntensiveDbLock(info.getDbId(), info.getTableId(), LockType.WRITE);
        }
    }

    public void replayModifyTableProperty(short opCode, ModifyTablePropertyOperationLog info) {
        long dbId = info.getDbId();
        long tableId = info.getTableId();
        Map<String, String> properties = info.getProperties();
        String comment = info.getComment();

        Database db = getDb(dbId);
        try (AutoCloseableLock ignore = new AutoCloseableLock(db.getId(), tableId, LockType.WRITE)) {
            OlapTable olapTable = (OlapTable) getTable(db.getId(), tableId);
            if (opCode == OperationType.OP_MODIFY_DEFAULT_BUCKET_NUM) {
                if (olapTable != null &&
                        olapTable.getDefaultDistributionInfo() instanceof com.starrocks.catalog.HashDistributionInfo) {
                    String bucketNumStr = properties.get("default_bucket_num");
                    if (bucketNumStr != null) {
                        int bucketNum = Integer.parseInt(bucketNumStr);
                        ((com.starrocks.catalog.HashDistributionInfo) olapTable.getDefaultDistributionInfo())
                                .setBucketNum(bucketNum);
                        LOG.info("Replay OP_MODIFY_DEFAULT_BUCKET_NUM: set table {} default bucket num to {}",
                                tableId, bucketNum);
                    }
                }
            } else if (opCode == OperationType.OP_SET_FORBIDDEN_GLOBAL_DICT) {
                String enAble = properties.get(PropertyAnalyzer.ENABLE_LOW_CARD_DICT_TYPE);
                Preconditions.checkState(enAble != null);
                if (olapTable != null) {
                    if (enAble.equals(PropertyAnalyzer.DISABLE_LOW_CARD_DICT)) {
                        olapTable.setHasForbiddenGlobalDict(true);
                        IDictManager.getInstance().disableGlobalDict(olapTable.getId());
                    } else {
                        olapTable.setHasForbiddenGlobalDict(false);
                        IDictManager.getInstance().enableGlobalDict(olapTable.getId());
                    }
                }
            } else if (opCode == OperationType.OP_MODIFY_NO_DICT_COLUMNS) {
                if (olapTable != null) {
                    String cols = properties.get(PropertyAnalyzer.PROPERTIES_NO_DICT_COLUMNS);
                    Set<String> set = new HashSet<>();
                    if (cols != null && !cols.isEmpty()) {
                        for (String c : cols.split(",")) {
                            if (!c.isEmpty()) {
                                set.add(c);
                            }
                        }
                    }
                    // Columns removed from the forbid set (an ENABLE) must also have their in-memory forbid
                    // cleared, so hasGlobalDict stops short-circuiting on this FE.
                    Set<String> dropped = new HashSet<>(olapTable.getNoDictColumns());
                    dropped.removeAll(set);
                    olapTable.setNoDictColumns(set);
                    if (!dropped.isEmpty()) {
                        IDictManager.getInstance().clearForbiddenColumns(olapTable.getId(), dropped);
                    }
                }
            } else if (opCode == OperationType.OP_SET_HAS_DELETE) {
                olapTable.setHasDelete();
            } else {
                TableProperty tableProperty = olapTable.getTableProperty();
                tableProperty.modifyTableProperties(properties);
                tableProperty.buildProperty(opCode);
                if (opCode == OperationType.OP_ALTER_TABLE_PROPERTIES &&
                        properties.containsKey(PropertyAnalyzer.PROPERTIES_ENABLE_STATISTIC_COLLECT_ON_FIRST_LOAD)) {
                    tableProperty.setEnableStatisticCollectOnFirstLoad(
                            Boolean.parseBoolean(properties.get(
                                    PropertyAnalyzer.PROPERTIES_ENABLE_STATISTIC_COLLECT_ON_FIRST_LOAD)));
                }

                if (StringUtils.isNotEmpty(comment)) {
                    olapTable.setComment(comment);
                }

                // need to replay partition info meta
                if (opCode == OperationType.OP_MODIFY_REPLICATION_NUM) {
                    // update partition replication num if this table is unpartitioned table
                    PartitionInfo partitionInfo = olapTable.getPartitionInfo();
                    if (partitionInfo.getType() == PartitionType.UNPARTITIONED) {
                        String partitionName = olapTable.getName();
                        Partition partition = olapTable.getPartition(partitionName);
                        if (partition != null) {
                            partitionInfo.setReplicationNum(partition.getId(), tableProperty.getReplicationNum());
                        }
                    }
                } else if (opCode == OperationType.OP_MODIFY_ENABLE_PERSISTENT_INDEX) {
                    olapTable.setEnablePersistentIndex(tableProperty.enablePersistentIndex());
                    if (olapTable.isCloudNativeTable()) {
                        olapTable.setPersistentIndexType(tableProperty.getPersistentIndexType());
                    }
                } else if (opCode == OperationType.OP_MODIFY_PRIMARY_INDEX_CACHE_EXPIRE_SEC) {
                    olapTable.setPrimaryIndexCacheExpireSec(tableProperty.primaryIndexCacheExpireSec());
                } else if (opCode == OperationType.OP_MODIFY_BINLOG_CONFIG) {
                    if (!olapTable.isBinlogEnabled()) {
                        olapTable.clearBinlogAvailableVersion();
                    }
                } else if (opCode == OperationType.OP_MODIFY_FLAT_JSON_CONFIG) {
                    // buildFlatJsonConfig is already called in buildProperty(opCode) above,
                    // and it will build the config from properties. But we need to ensure
                    // the config is set on the table after building.
                    FlatJsonConfig config = tableProperty.getFlatJsonConfig();
                    if (config != null) {
                        olapTable.setFlatJsonConfig(config);
                    }
                } else if (opCode == OperationType.OP_MODIFY_BASE_COMPACTION_FORBIDDEN_TIME_RANGES) {
                    GlobalStateMgr.getCurrentState().getCompactionControlScheduler().updateTableForbiddenTimeRanges(
                            tableId, tableProperty.getBaseCompactionForbiddenTimeRanges());
                } else if (opCode == OperationType.OP_ALTER_TABLE_PROPERTIES) {
                    // When datacache.enable is changed at the table level, also update all
                    // partition-level DataCacheInfo to match. This ensures atomicity: a single
                    // OP_ALTER_TABLE_PROPERTIES log entry covers both table and partition state.
                    if (properties.containsKey(PropertyAnalyzer.PROPERTIES_DATACACHE_ENABLE)
                            && olapTable.isCloudNativeTableOrMaterializedView()) {
                        boolean dataCacheEnable = Boolean.parseBoolean(
                                properties.get(PropertyAnalyzer.PROPERTIES_DATACACHE_ENABLE));
                        PartitionInfo partitionInfo = olapTable.getPartitionInfo();
                        for (Partition partition : olapTable.getPartitions()) {
                            DataCacheInfo dataCacheInfo = partitionInfo.getDataCacheInfo(partition.getId());
                            boolean asyncWriteBack = dataCacheInfo != null && dataCacheInfo.isAsyncWriteBack();
                            partitionInfo.setDataCacheInfo(partition.getId(),
                                    new DataCacheInfo(dataCacheEnable, asyncWriteBack));
                        }
                    }
                }
            }
        } catch (Exception ex) {
            LOG.warn("The replay log failed and this log was ignored.", ex);
        }
    }

    public void replayAlterMaterializedViewProperties(ModifyTablePropertyOperationLog log) {
        long dbId = log.getDbId();
        long tableId = log.getTableId();
        Map<String, String> properties = log.getProperties();

        Database db = getDb(dbId);
        MaterializedView mv = (MaterializedView) getTable(db.getId(), tableId);
        if (mv == null) {
            LOG.warn("Ignore change materialized view properties og because table:" + tableId + "is null");
            return;
        }

        Locker locker = new Locker();
        locker.lockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(mv.getId()), LockType.WRITE);
        try {
            TableProperty tableProperty = mv.getTableProperty();
            tableProperty.modifyTableProperties(properties);
            tableProperty.buildMvProperties();

            if (properties.containsKey(PropertyAnalyzer.PROPERTIES_PARTITION_RETENTION_CONDITION)) {
                mv.analyzeAndSetMVRetentionCondition(new ConnectContext());
            }
            if (properties.containsKey(PropertyAnalyzer.PROPERTIES_MV_REFRESH_MODE)) {
                mv.setCurrentRefreshMode(MaterializedView.RefreshMode.valueOf(
                        tableProperty.getMvRefreshMode().toUpperCase(Locale.ROOT)));
            }
            if (properties.containsKey(PropertyAnalyzer.PROPERTIES_MV_REWRITE_STALENESS_SECOND)) {
                mv.setMaxMVRewriteStaleness(
                        Integer.parseInt(properties.get(PropertyAnalyzer.PROPERTIES_MV_REWRITE_STALENESS_SECOND)));
            }
            if (properties.containsKey(PropertyAnalyzer.PROPERTIES_WAREHOUSE)) {
                String warehouseName = properties.get(PropertyAnalyzer.PROPERTIES_WAREHOUSE);
                Warehouse warehouse = GlobalStateMgr.getCurrentState().getWarehouseMgr().getWarehouse(warehouseName);
                mv.setWarehouseId(warehouse.getId());
            }
        } catch (Throwable e) {
            mv.setInactiveAndReason("replay failed: " + e.getMessage());
            LOG.warn("replay alter materialized-view properties failed: {}", mv.getName(), e);
        } finally {
            locker.unLockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(mv.getId()), LockType.WRITE);
        }
    }

    @Override
    public void createView(ConnectContext context, CreateViewStmt stmt) throws DdlException {
        createView(stmt);
    }

    public void createView(CreateViewStmt stmt) throws DdlException {
        String dbName = stmt.getDbName();
        String tableName = stmt.getTable();

        // check if db exists
        Database db = this.getDb(stmt.getDbName());
        if (db == null) {
            ErrorReport.reportDdlException(ErrorCode.ERR_BAD_DB_ERROR, dbName);
        }
        // check if table exists in db
        boolean existed = false;
        Locker locker = new Locker();
        locker.lockDatabase(db.getId(), LockType.READ);
        try {
            if (getTable(db.getFullName(), tableName) != null) {
                existed = true;
                if (stmt.isSetIfNotExists()) {
                    LOG.info("create view[{}] which already exists", tableName);
                    return;
                } else if (stmt.isReplace()) {
                    LOG.info("view {} already exists, need to replace it", tableName);
                } else {
                    ErrorReport.reportDdlException(ErrorCode.ERR_TABLE_EXISTS_ERROR, tableName);
                }
            }
        } finally {
            locker.unLockDatabase(db.getId(), LockType.READ);
        }

        if (existed) {
            // already existed, need to alter the view
            AlterViewStmt alterViewStmt = AlterViewStmt.fromReplaceStmt(stmt);
            new AlterJobExecutor().process(alterViewStmt, ConnectContext.get());
            LOG.info("replace view {} successfully", tableName);
        } else {
            List<Column> columns = stmt.getColumns();
            long tableId = getNextId();
            View view = new View(tableId, tableName, columns);
            try {
                view.checkInlineViewDef(stmt.getInlineViewDef(), ConnectContext.get().getSessionVariable().getSqlMode());
            } catch (StarRocksException e) {
                throw new DdlException("failed to check inline view def", e);
            }

            view.setComment(stmt.getComment());
            view.setInlineViewDefWithSqlMode(stmt.getInlineViewDef(),
                    ConnectContext.get().getSessionVariable().getSqlMode());
            view.setOriginalViewDef(stmt.getOriginalViewDefineSql());

            if (stmt.isSecurity()) {
                view.setSecurity(stmt.isSecurity());
            }
            onCreate(db, view, "", stmt.isSetIfNotExists());
            LOG.info("successfully create view[" + tableName + "-" + view.getId() + "]");
        }
    }

    public void replayUpdateClusterAndBackends(BackendIdsUpdateInfo info) {
        for (long id : info.getBackendList()) {
            final Backend backend = stateMgr.getNodeMgr().getClusterInfo().getBackend(id);
            backend.setDecommissioned(false);
            backend.setBackendState(Backend.BackendState.free);
        }
    }

    /**
     * Validates that a table exists (by ID), is an OLAP/Cloud Native table, and is in NORMAL state.
     * This method should be called while holding a lock on the table.
     * Supports both permanent tables and session-specific temporary tables.
     *
     * @param context the connection context (used for session-aware table lookup)
     * @param db the database containing the table
     * @param tableId the ID of the table to validate
     * @param dbTbl the table name (used for lookup and error messages)
     * @return the validated OlapTable
     * @throws DdlException if validation fails (table not found, wrong type, wrong state, or table replaced)
     */
    private OlapTable validateTableForTruncate(ConnectContext context, Database db, long tableId, TableName dbTbl)
            throws DdlException {
        Table table;
        try {
            table = MetaUtils.getSessionAwareTable(context, db, dbTbl);
        } catch (SemanticException exception) {
            throw new DdlException(exception.getMessage());
        }
        // Check if the table has been replaced (dropped and recreated) during truncation
        if (table.getId() != tableId) {
            throw new DdlException("Table [" + dbTbl.getTbl() + "] has been modified during truncation, please retry");
        }
        if (!table.isOlapOrCloudNativeTable()) {
            throw new DdlException("Only support truncate OLAP table or LAKE table");
        }
        OlapTable olapTable = (OlapTable) table;
        if (olapTable.getState() != OlapTable.OlapTableState.NORMAL
                && olapTable.getState() != OlapTable.OlapTableState.TABLET_RESHARD) {
            throw InvalidOlapTableStateException.of(olapTable.getState(), olapTable.getName());
        }
        return olapTable;
    }

    /*
     * Truncate specified table or partitions.
     * The main idea is:
     *
     * 1. using the same schema to create new table(partitions)
     * 2. use the new created table(partitions) to replace the old ones.
     *
     * if no partition specified, it will truncate all partitions of this table, including all temp partitions,
     * otherwise, it will only truncate those specified partitions.
     *
     */
    @Override
    public void truncateTable(TruncateTableStmt truncateTableStmt, ConnectContext context) throws DdlException {
        String dbName = truncateTableStmt.getDbName();
        if (dbName == null) {
            dbName = context.getDatabase();
        }
        String tableName = truncateTableStmt.getTblName();

        // check, and save some info which need to be checked again later
        Map<String, Partition> origPartitions = Maps.newTreeMap(String.CASE_INSENSITIVE_ORDER);
        OlapTable copiedTbl;
        Database db = getDb(dbName);
        if (db == null) {
            ErrorReport.reportDdlException(ErrorCode.ERR_BAD_DB_ERROR, dbName);
        }

        TableRef tblRef = truncateTableStmt.getTblRef();
        TableName dbTbl = new TableName(dbName, tableName);
        boolean truncateEntireTable = tblRef.getPartitionDef() == null;

        // Get the table outside the lock to obtain the tableId for fine-grained locking.
        // Use session-aware lookup to support temporary tables.
        long tableId = MetaUtils.getSessionAwareTable(context, db, dbTbl).getId();
        Locker locker = new Locker();
        OlapTable olapTable = null;
        ColocateTableIndex.GroupId metaGroupColocateGroupId;
        if (!locker.lockTableAndCheckDbExist(db, tableId, LockType.READ)) {
            ErrorReport.reportDdlException(ErrorCode.ERR_BAD_DB_ERROR, dbName);
        }
        try {
            // Retrieve the table again under the lock, make sure the table still exists.
            olapTable = validateTableForTruncate(context, db, tableId, dbTbl);
            if (!truncateEntireTable) {
                for (String partName : tblRef.getPartitionDef().getPartitionNames()) {
                    Partition partition = olapTable.getPartition(partName);
                    if (partition == null) {
                        throw new DdlException("Partition " + partName + " does not exist");
                    }

                    origPartitions.put(partName, partition);
                    GlobalStateMgr.getCurrentState().getAnalyzeMgr().recordDropPartition(partition.getId());
                }
            } else {
                for (Partition partition : olapTable.getPartitions()) {
                    origPartitions.put(partition.getName(), partition);
                    GlobalStateMgr.getCurrentState().getAnalyzeMgr().recordDropPartition(partition.getId());
                }
            }

            copiedTbl = AnalyzerUtils.getShadowCopyTable(olapTable);
            // Same as addPartitions: the new partitions' shards are pinned to this meta group outside the lock.
            metaGroupColocateGroupId = colocateTableIndex.getMetaGroupColocateGroupId(olapTable.getId());
        } finally {
            locker.unLockTableWithIntensiveDbLock(db.getId(), tableId, LockType.READ);
        }

        // 2. use the copied table to create partitions outside the lock
        List<Partition> newPartitions = Lists.newArrayListWithCapacity(origPartitions.size());
        // tabletIdSet to save all newly created tablet ids.
        Set<Long> tabletIdSet = Sets.newHashSet();
        try {
            for (Map.Entry<String, Partition> entry : origPartitions.entrySet()) {
                long oldPartitionId = entry.getValue().getId();
                long newPartitionId = getNextId();
                String newPartitionName = entry.getKey();

                PartitionInfo partitionInfo = copiedTbl.getPartitionInfo();
                partitionInfo.setReplicationNum(newPartitionId, partitionInfo.getReplicationNum(oldPartitionId));
                partitionInfo.setDataProperty(newPartitionId, partitionInfo.getDataProperty(oldPartitionId));

                if (copiedTbl.isCloudNativeTable()) {
                    partitionInfo.setDataCacheInfo(newPartitionId,
                            partitionInfo.getDataCacheInfo(oldPartitionId));
                }

                copiedTbl.setDefaultDistributionInfo(entry.getValue().getDistributionInfo());

                Partition newPartition =
                        createPartition(db, copiedTbl, newPartitionId, newPartitionName, null, tabletIdSet,
                                ConnectContext.get().getCurrentComputeResource());
                newPartitions.add(newPartition);
            }
            final ConnectContext connectContext = ConnectContext.get();
            final ComputeResource computeResource = connectContext.getCurrentComputeResource();
            buildPartitions(db, copiedTbl, newPartitions.stream().map(Partition::getSubPartitions)
                    .flatMap(p -> p.stream()).collect(Collectors.toList()), computeResource);
        } catch (DdlException e) {
            deleteUselessTablets(tabletIdSet);
            throw e;
        }
        Preconditions.checkState(origPartitions.size() == newPartitions.size());

        // all partitions are created successfully, try to replace the old partitions.
        // before replacing, we need to check again.
        if (!locker.lockTableAndCheckDbExist(db, tableId, LockType.WRITE)) {
            // The db could be dropped during the unlock-READ and lock-WRITE.
            deleteUselessTablets(tabletIdSet);
            ErrorReport.reportDdlException(ErrorCode.ERR_BAD_DB_ERROR, dbName);
        }
        try {
            // The table could also be changed during the unlock-READ and lock-WRITE.
            olapTable = validateTableForTruncate(context, db, tableId, dbTbl);
            // check partitions
            for (Map.Entry<String, Partition> entry : origPartitions.entrySet()) {
                Partition partition = olapTable.getPartition(entry.getValue().getId());
                if (partition == null || !partition.getName().equalsIgnoreCase(entry.getKey())) {
                    throw new DdlException("Partition [" + entry.getKey() + "] is changed during truncating table, " +
                            "please retry");
                }
            }

            // check if meta changed
            // rollup index may be added or dropped, and schema may be changed during creating partition operation.
            boolean metaChanged = false;
            if (olapTable.getIndexNameToMetaId().size() != copiedTbl.getIndexNameToMetaId().size()) {
                metaChanged = true;
            } else {
                // compare schemaHash
                Map<Long, Integer> copiedIndexMetaIdToSchemaHash = copiedTbl.getIndexMetaIdToSchemaHash();
                for (Map.Entry<Long, Integer> entry : olapTable.getIndexMetaIdToSchemaHash().entrySet()) {
                    long indexMetaId = entry.getKey();
                    if (!copiedIndexMetaIdToSchemaHash.containsKey(indexMetaId)) {
                        metaChanged = true;
                        break;
                    }
                    if (!copiedIndexMetaIdToSchemaHash.get(indexMetaId).equals(entry.getValue())) {
                        metaChanged = true;
                        break;
                    }
                }
            }

            if (olapTable.getDefaultDistributionInfo().getType() != copiedTbl.getDefaultDistributionInfo().getType()) {
                metaChanged = true;
            }

            if (metaChanged) {
                throw new DdlException("Table[" + copiedTbl.getName() + "]'s meta has been changed. try again.");
            }
            checkIfColocateMetaGroupChange(olapTable, metaGroupColocateGroupId, copiedTbl.getName());

            // write edit log
            TruncateTableInfo info = new TruncateTableInfo(db.getId(), olapTable.getId(), newPartitions,
                    truncateEntireTable);

            final OlapTable finalOlapTable = olapTable;
            GlobalStateMgr.getCurrentState().getEditLog().logTruncateTable(info, wal -> {
                // replace
                truncateTableInternal(db.getId(), finalOlapTable, newPartitions, truncateEntireTable, false);
                try {
                    colocateTableIndex.updateLakeTableColocationInfo(finalOlapTable, true /* isJoin */,
                            null /* expectGroupId */);
                } catch (DdlException e) {
                    LOG.info("table {} update colocation info failed when truncate table, {}",
                            finalOlapTable.getId(), e.getMessage());
                }
            });
        } catch (DdlException e) {
            deleteUselessTablets(tabletIdSet);
            throw e;
        } finally {
            locker.unLockTableWithIntensiveDbLock(db.getId(), tableId, LockType.WRITE);
        }

        LoadJobMVListener.INSTANCE.onTableDataChange(db, olapTable);

        LOG.info("finished to truncate table {}, partitions: {}",
                tblRef.getTableName(), tblRef.getPartitionDef() != null ? tblRef.getPartitionDef().getPartitionNames() : null);
    }

    private void deleteUselessTablets(Set<Long> tabletIdSet) {
        // create partition failed, remove all newly created tablets.
        // For lakeTable, shards cleanup is taken care in ShardDeleter.
        GlobalStateMgr.getCurrentState().getTabletInvertedIndex().deleteTablets(tabletIdSet);
    }

    protected void truncateTableInternal(long dbId, OlapTable olapTable, List<Partition> newPartitions,
                                       boolean isEntireTable, boolean isReplay) {
        // use new partitions to replace the old ones.
        Set<Tablet> oldTablets = Sets.newHashSet();
        for (Partition newPartition : newPartitions) {
            Partition oldPartition = olapTable.replacePartition(dbId, newPartition);
            for (PhysicalPartition physicalPartition : oldPartition.getSubPartitions()) {
                // save old tablets to be removed
                for (MaterializedIndex index : physicalPartition.getAllMaterializedIndices(IndexExtState.ALL)) {
                    // let HashSet do the deduplicate work
                    oldTablets.addAll(index.getTablets());
                }
            }
        }

        if (isEntireTable) {
            // drop all temp partitions
            olapTable.dropAllTempPartitions();
        }

        // remove the tablets in old partitions
        TabletInvertedIndex index = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
        // Mark force-delete before removing tablet meta so that ReportHandler always
        // sees the force flag when it discovers a missing tablet during the race window.
        // TODO(yangzaorang): the information will be lost when failover occurs. The probability of this case
        // happening is small, and the trash data will be deleted by BE anyway, but we need to find a better
        // solution.
        if (!isReplay) {
            index.markTabletsForceDelete(oldTablets);
        }
        List<Long> oldTabletIds = oldTablets.stream().map(Tablet::getId).collect(Collectors.toList());
        index.deleteTablets(oldTabletIds);
    }

    public void replayTruncateTable(TruncateTableInfo info) {
        Database db = getDb(info.getDbId());
        long tblId = info.getTblId();
        try (AutoCloseableLock ignore = new AutoCloseableLock(db.getId(), tblId, LockType.WRITE)) {
            OlapTable olapTable = (OlapTable) getTable(db.getId(), info.getTblId());
            truncateTableInternal(info.getDbId(), olapTable, info.getPartitions(), info.isEntireTable(), true);

            if (!GlobalStateMgr.isCheckpointThread()) {
                // add tablet to inverted index
                TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
                for (Partition partition : info.getPartitions()) {
                    long partitionId = partition.getId();
                    TStorageMedium medium = olapTable.getPartitionInfo().getDataProperty(
                            partitionId).getStorageMedium();
                    for (PhysicalPartition physicalPartition : partition.getSubPartitions()) {
                        for (MaterializedIndex mIndex : physicalPartition.getAllMaterializedIndices(IndexExtState.ALL)) {
                            TabletMeta tabletMeta = new TabletMeta(db.getId(), olapTable.getId(),
                                    physicalPartition.getId(), mIndex.getId(), medium,
                                    olapTable.isCloudNativeTableOrMaterializedView());
                            for (Tablet tablet : mIndex.getTablets()) {
                                long tabletId = tablet.getId();
                                invertedIndex.addTablet(tabletId, tabletMeta);
                                if (olapTable.isOlapTable()) {
                                    for (Replica replica : ((LocalTablet) tablet).getImmutableReplicas()) {
                                        invertedIndex.addReplica(tabletId, replica);
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    public void replayBackendTabletsInfo(BackendTabletsInfo backendTabletsInfo) {
        List<Pair<Long, Integer>> tabletsWithSchemaHash = backendTabletsInfo.getTabletSchemaHash();
        if (!tabletsWithSchemaHash.isEmpty()) {
            // In previous version, we save replica info in `tabletsWithSchemaHash`,
            // but it is wrong because we can not get replica from `tabletInvertedIndex` when doing checkpoint,
            // because when doing checkpoint, the tabletInvertedIndex is not initialized at all.
            //
            // So we can only discard this information, in this case, it is equivalent to losing the record of these operations.
            // But it doesn't matter, these records are currently only used to record whether a replica is in a bad state.
            // This state has little effect on the system, and it can be restored after the system has processed the bad state
            // replica.
            for (Pair<Long, Integer> tabletInfo : tabletsWithSchemaHash) {
                LOG.warn("find an old backendTabletsInfo for tablet {}, ignore it", tabletInfo.first);
            }
            return;
        }

        // in new version, replica info is saved here.
        // but we need to get replica from db->tbl->partition->...
        List<ReplicaPersistInfo> replicaPersistInfos = backendTabletsInfo.getReplicaPersistInfos();
        // re-order the replicaPersistInfos by dbId and tableId to reduce lock times
        Map<Long, Map<Long, List<ReplicaPersistInfo>>> replicaInfoMap = Maps.newHashMap();
        for (ReplicaPersistInfo info : replicaPersistInfos) {
            long dbId = info.getDbId();
            long tableId = info.getTableId();
            replicaInfoMap
                    .computeIfAbsent(dbId, k -> Maps.newHashMap())
                    .computeIfAbsent(tableId, k -> Lists.newArrayList())
                    .add(info);
        }
        for (Map.Entry<Long, Map<Long, List<ReplicaPersistInfo>>> entry : replicaInfoMap.entrySet()) {
            long dbId = entry.getKey();
            for (Map.Entry<Long, List<ReplicaPersistInfo>> tableEntry : entry.getValue().entrySet()) {
                long tableId = tableEntry.getKey();
                Database db = getDb(dbId);
                if (db == null) {
                    continue;
                }
                try (AutoCloseableLock ignore = new AutoCloseableLock(dbId, tableId, LockType.WRITE)) {
                    OlapTable tbl = (OlapTable) getTable(db.getId(), tableId);
                    if (tbl == null) {
                        continue;
                    }
                    for (ReplicaPersistInfo info : tableEntry.getValue()) {
                        Partition partition = tbl.getPartition(info.getPartitionId());
                        if (partition == null) {
                            continue;
                        }
                        MaterializedIndex mindex = partition.getDefaultPhysicalPartition().getIndex(info.getIndexId());
                        if (mindex == null) {
                            continue;
                        }
                        LocalTablet tablet = (LocalTablet) mindex.getTablet(info.getTabletId());
                        if (tablet == null) {
                            continue;
                        }
                        Replica replica = tablet.getReplicaById(info.getReplicaId());
                        if (replica != null) {
                            replica.setBad(true);
                            LOG.debug("get replica {} of tablet {} on backend {} to bad when replaying",
                                    info.getReplicaId(), info.getTabletId(), info.getBackendId());
                        }
                    }
                }
            }
        }
    }

    public void replayConvertDistributionType(TableInfo tableInfo) {
        // nothing to do, for compatibility
    }

    /*
     * The entry of replacing partitions with temp partitions.
     */
    public void replaceTempPartition(Database db, String tableName, ReplacePartitionClause clause) throws DdlException {
        List<String> partitionNames = clause.getPartitionNames();
        // duplicate temp partition will cause Incomplete transaction
        List<String> tempPartitionNames =
                clause.getTempPartitionNames().stream().distinct().collect(Collectors.toList());

        boolean isStrictRange = clause.isStrictRange();
        boolean useTempPartitionName = clause.useTempPartitionName();
        Table shadowTable = db.getTable(tableName);
        if (shadowTable == null) {
            ErrorReport.reportDdlException(ErrorCode.ERR_BAD_TABLE_ERROR, tableName);
        }
        try (AutoCloseableLock ignore = new AutoCloseableLock(db.getId(), shadowTable.getId(), LockType.WRITE)) {
            Table table = getTable(db.getFullName(), tableName);
            if (table == null) {
                ErrorReport.reportDdlException(ErrorCode.ERR_BAD_TABLE_ERROR, tableName);
            }
            if (table.getId() != shadowTable.getId()) {
                throw new DdlException("Table [" + tableName + "] has been modified during replacing partitions, please retry");
            }
            if (!table.isOlapOrCloudNativeTable()) {
                throw new DdlException("Table[" + tableName + "] is not OLAP table or LAKE table");
            }

            OlapTable olapTable = (OlapTable) table;
            // check partition exist
            for (String partName : partitionNames) {
                if (!olapTable.checkPartitionNameExist(partName, false)) {
                    throw new DdlException("Partition[" + partName + "] does not exist");
                }
            }
            for (String partName : tempPartitionNames) {
                if (!olapTable.checkPartitionNameExist(partName, true)) {
                    throw new DdlException("Temp partition[" + partName + "] does not exist");
                }
            }

            partitionNames.stream().forEach(e ->
                    GlobalStateMgr.getCurrentState().getAnalyzeMgr().recordDropPartition(olapTable.getPartition(e).getId()));
            olapTable.checkReplaceTempPartitions(partitionNames, tempPartitionNames, isStrictRange);

            // write log
            ReplacePartitionOperationLog info = new ReplacePartitionOperationLog(db.getId(), olapTable.getId(),
                    partitionNames, tempPartitionNames, isStrictRange, useTempPartitionName);
            GlobalStateMgr.getCurrentState().getEditLog().logReplaceTempPartition(info, wal -> {
                olapTable.replaceTempPartitionsWithoutCheck(
                        db.getId(), partitionNames, tempPartitionNames, useTempPartitionName);
            });

            // trigger to refresh related mvs
            LoadJobMVListener.INSTANCE.onTableDataChange(db, olapTable);
          
            LOG.info("finished to replace partitions {} with temp partitions {} from table: {}",
                    clause.getPartitionNames(), clause.getTempPartitionNames(), tableName);

        }
    }

    public void replayReplaceTempPartition(ReplacePartitionOperationLog replaceTempPartitionLog) {
        Database db = getDb(replaceTempPartitionLog.getDbId());
        if (db == null) {
            return;
        }
        long tableId = replaceTempPartitionLog.getTblId();
        try (AutoCloseableLock ignore = new AutoCloseableLock(db.getId(), tableId, LockType.WRITE)) {
            OlapTable olapTable = (OlapTable) getTable(db.getId(), replaceTempPartitionLog.getTblId());
            if (olapTable == null) {
                return;
            }
            if (replaceTempPartitionLog.isUnPartitionedTable()) {
                olapTable.replacePartition(db.getId(), replaceTempPartitionLog.getPartitions().get(0),
                        replaceTempPartitionLog.getTempPartitions().get(0));
                return;
            }
            olapTable.replaceTempPartitions(db.getId(), replaceTempPartitionLog.getPartitions(),
                    replaceTempPartitionLog.getTempPartitions(),
                    replaceTempPartitionLog.isStrictRange(),
                    replaceTempPartitionLog.useTempPartitionName());
        } catch (DdlException e) {
            LOG.warn("should not happen.", e);
        }
    }

    // entry of checking tablets operation
    public void checkTablets(AdminCheckTabletsStmt stmt) {
        AdminCheckTabletsStmt.CheckType type = stmt.getType();
        if (type == AdminCheckTabletsStmt.CheckType.CONSISTENCY) {
            stateMgr.getConsistencyChecker().addTabletsToCheck(stmt.getTabletIds());
        }
    }

    public record ReplicaStatusBatchResult(int updated, int unchanged) {
    }

    private record ReplicaStatusTarget(ReplicaTarget target, TabletMeta meta, Replica replica) {
    }

    public ReplicaStatusBatchResult setReplicaStatusBatch(AdminSetReplicaStatusStmt stmt) {
        return setReplicaStatusBatch(stmt, null);
    }

    public ReplicaStatusBatchResult setReplicaStatusBatch(AdminSetReplicaStatusStmt stmt, ConnectContext context) {
        long statementDeadlineMs = replicaStatusStatementDeadlineMs(context);
        long lockDeadlineNs = replicaStatusLockDeadlineNs(statementDeadlineMs);
        TabletInvertedIndex invertedIndex = stateMgr.getTabletInvertedIndex();
        List<ReplicaStatusTarget> targets = new ArrayList<>();
        Map<Long, Set<Long>> tablesByDb = new TreeMap<>();
        Map<Long, List<ReplicaStatusTarget>> targetsByTablet = new LinkedHashMap<>();
        for (ReplicaTarget target : stmt.getReplicaTargets()) {
            TabletMeta meta = invertedIndex.getTabletMeta(target.tabletId());
            Replica replica = invertedIndex.getReplica(target.tabletId(), target.backendId());
            if (meta == null || meta.isLakeTablet() || replica == null) {
                throw new SemanticException("Replica target %s does not identify a local replica. No targets were processed",
                        target);
            }
            ReplicaStatusTarget resolved = new ReplicaStatusTarget(target, meta, replica);
            targets.add(resolved);
            tablesByDb.computeIfAbsent(meta.getDbId(), ignored -> new HashSet<>()).add(meta.getTableId());
            targetsByTablet.computeIfAbsent(target.tabletId(), ignored -> new ArrayList<>()).add(resolved);
        }

        // Lock databases and their tables in a stable order and retain the locks through the WAL callbacks.
        List<Map.Entry<Long, List<Long>>> locks = new ArrayList<>();
        Locker locker = new Locker();
        boolean bad = stmt.getStatus() == ReplicaStatus.BAD;
        try {
            for (var entry : tablesByDb.entrySet()) {
                checkReplicaStatusBatchCancellation(context, statementDeadlineMs, 0, 0, targets.size());
                List<Long> tableIds = List.copyOf(entry.getValue());
                boolean acquired = System.nanoTime() - lockDeadlineNs < 0
                        && locker.tryLockTablesWithIntensiveDbLockUntil(entry.getKey(), tableIds, LockType.WRITE,
                        lockDeadlineNs);
                if (acquired) {
                    locks.add(Map.entry(entry.getKey(), tableIds));
                }
                if (!acquired || System.nanoTime() - lockDeadlineNs >= 0) {
                    checkReplicaStatusBatchCancellation(context, statementDeadlineMs, 0, 0, targets.size());
                    throw ErrorReportException.report(ErrorCode.ERR_LOCK_ERROR,
                            "Timed out acquiring replica status batch table locks. No targets were processed");
                }
            }
            for (List<ReplicaStatusTarget> tabletTargets : targetsByTablet.values()) {
                validateReplicaStatusTargets(invertedIndex, tabletTargets, bad);
            }

            int updated = 0;
            int unchanged = 0;
            for (int i = 0; i < targets.size(); i++) {
                ReplicaStatusTarget target = targets.get(i);
                checkReplicaStatusBatchCancellation(context, statementDeadlineMs, updated, unchanged, targets.size() - i);
                if (target.replica().isBad() == bad) {
                    unchanged++;
                    continue;
                }
                try {
                    logReplicaStatus(target.target().tabletId(), target.replica(), stmt.getStatus(), true);
                } catch (RuntimeException e) {
                    throw new SemanticException(String.format(
                            "Replica status batch stopped at target %d %s. %d updated, %d unchanged before failure, "
                                    + "%d unattempted. Verify the failed target before retrying",
                            i + 1, target.target(), updated, unchanged, targets.size() - i - 1), e);
                }
                updated++;
                try {
                    scheduleReplicaStatusRepair(target.meta());
                } catch (RuntimeException e) {
                    throw new SemanticException(String.format(
                            "Replica status batch stopped after target %d %s was updated but repair scheduling failed. "
                                    + "%d updated, %d unchanged, %d unattempted",
                            i + 1, target.target(), updated, unchanged, targets.size() - i - 1), e);
                }
            }
            return new ReplicaStatusBatchResult(updated, unchanged);
        } finally {
            for (int i = locks.size() - 1; i >= 0; i--) {
                var lock = locks.get(i);
                locker.unLockTablesWithIntensiveDbLock(lock.getKey(), lock.getValue(), LockType.WRITE);
            }
        }
    }

    private static long replicaStatusStatementDeadlineMs(ConnectContext context) {
        if (context == null) {
            return Long.MAX_VALUE;
        }
        long startTimeMs = context.getStartTime();
        long timeoutMs = TimeUnit.SECONDS.toMillis(context.getExecTimeout());
        return startTimeMs > 0 && timeoutMs > 0 ? startTimeMs + timeoutMs : Long.MAX_VALUE;
    }

    private static long replicaStatusLockDeadlineNs(long statementDeadlineMs) {
        long budgetMs = Math.min(Config.catalog_try_lock_timeout_ms, statementDeadlineMs - System.currentTimeMillis());
        return System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(Math.max(1, budgetMs));
    }

    private static void checkReplicaStatusBatchCancellation(ConnectContext context, long deadlineMs,
                                                           int updated, int unchanged, int unattempted) {
        boolean cancelled = Thread.currentThread().isInterrupted() || (context != null && context.isStatementCancelled());
        boolean timedOut = System.currentTimeMillis() >= deadlineMs;
        if (cancelled || timedOut) {
            throw new SemanticException("Replica status batch %s before the next target. "
                    + "%d updated, %d unchanged, %d unattempted",
                    timedOut ? "timed out" : "was cancelled", updated, unchanged, unattempted);
        }
    }

    private void validateReplicaStatusTargets(TabletInvertedIndex invertedIndex, List<ReplicaStatusTarget> targets,
                                              boolean bad) {
        ReplicaStatusTarget first = targets.get(0);
        long tabletId = first.target().tabletId();
        TabletMeta meta = first.meta();
        Table table = getTable(meta.getDbId(), meta.getTableId());
        if (!(table instanceof OlapTable olapTable)) {
            throw new SemanticException("Table for local tablet %d no longer exists. No targets were processed", tabletId);
        }
        // Restore publishes NORMAL replicas before the DOWNLOAD journal entry can reconstruct them.
        // The table stays in a restore state through publication and until completion or rollback under DB WRITE.
        OlapTable.OlapTableState tableState = olapTable.getState();
        if (tableState == OlapTable.OlapTableState.RESTORE || tableState == OlapTable.OlapTableState.RESTORE_WITH_LOAD) {
            throw new SemanticException("Table for local tablet %d is being restored (%s). No targets were processed",
                    tabletId, tableState);
        }
        PhysicalPartition partition = olapTable.getPhysicalPartition(meta.getPhysicalPartitionId());
        MaterializedIndex index = partition == null ? null : partition.getIndex(meta.getIndexId());
        if (index == null || !(index.getTablet(tabletId) instanceof LocalTablet tablet)) {
            throw new SemanticException("Local tablet %d no longer exists. No targets were processed", tabletId);
        }

        Set<Long> targetBackends = new HashSet<>();
        var clusterInfo = stateMgr.getNodeMgr().getClusterInfo();
        for (ReplicaStatusTarget target : targets) {
            long backendId = target.target().backendId();
            if (target.meta() != meta || invertedIndex.getTabletMeta(tabletId) != meta
                    || invertedIndex.getReplica(tabletId, backendId) != target.replica()
                    || tablet.getReplicaByBackendId(backendId) != target.replica()
                    || clusterInfo.getBackend(backendId) == null) {
                throw new SemanticException("Replica target %s no longer identifies a local replica. No targets were processed",
                        target.target());
            }
            // Full clone publishes a CLONE replica in memory before writing ADD. Under this same table
            // lock the finish path sets it to NORMAL in the ADD WAL callback. Other transitional states
            // are also outside the batch contract.
            if (target.replica().getState() != Replica.ReplicaState.NORMAL) {
                throw new SemanticException("Replica target %s is in state %s. Batch updates require NORMAL replicas. "
                        + "No targets were processed", target.target(), target.replica().getState());
            }
            targetBackends.add(backendId);
        }
        if (bad && targets.stream().anyMatch(target -> !target.replica().isBad())) {
            List<Replica> queryable = new ArrayList<>();
            int schemaHash = olapTable.getSchemaHashByIndexMetaId(index.getMetaId());
            tablet.getQueryableReplicas(queryable, null, partition.getVisibleVersion(), -1, schemaHash);
            for (Replica replica : queryable) {
                Backend backend = clusterInfo.getBackend(replica.getBackendId());
                // Protect the leader's default scan scheduling, regardless of the caller's skip_black_list setting.
                if (backend != null && !targetBackends.contains(backend.getId())
                        && DefaultWorkerProvider.isWorkerAvailable(backend)) {
                    return;
                }
            }
            throw new SemanticException("Marking the requested replicas BAD would leave tablet %d without a queryable "
                    + "replica on an available backend (alive and not blocklisted on the leader). No targets were processed",
                    tabletId);
        }
    }

    // Set specified replica's status. If replica does not exist, just ignore it.
    public void setReplicaStatus(AdminSetReplicaStatusStmt stmt) {
        long tabletId = stmt.getTabletId();
        long backendId = stmt.getBackendId();
        ReplicaStatus status = stmt.getStatus();
        setReplicaStatusInternal(tabletId, backendId, status);
    }

    private Pair<Replica, TabletMeta> getReplicaAndMeta(long tabletId, long backendId) {
        TabletMeta meta = stateMgr.getTabletInvertedIndex().getTabletMeta(tabletId);
        if (meta == null) {
            LOG.info("tablet {} does not exist", tabletId);
            return null;
        }
        Replica replica = stateMgr.getTabletInvertedIndex().getReplica(tabletId, backendId);
        if (replica == null) {
            LOG.info("replica of tablet {} does not exist", tabletId);
            return null;
        }
        return Pair.create(replica, meta);
    }

    private void setReplicaBadStatus(Replica replica, long tabletId, boolean isToSetBad) {
        replica.setBadForce(isToSetBad);
        LOG.info("set replica {} of tablet {} on backend {} as {}.",
                replica.getId(), tabletId, replica.getBackendId(),
                isToSetBad ? ReplicaStatus.BAD : ReplicaStatus.OK);
    }

    public void replaySetReplicaStatus(SetReplicaStatusOperationLog log) {
        long tabletId = log.getTabletId();
        long backendId = log.getBackendId();
        Pair<Replica, TabletMeta> pair = getReplicaAndMeta(tabletId, backendId);
        if (pair == null) {
            return;
        }
        Replica replica = pair.first;
        if (log.getReplicaId() != null && replica.getId() != log.getReplicaId()) {
            LOG.info("skip replica status replay for replaced replica {} of tablet {} on backend {}",
                    log.getReplicaId(), tabletId, backendId);
            return;
        }
        ReplicaStatus status = log.getReplicaStatus();
        if (status == ReplicaStatus.BAD || status == ReplicaStatus.OK) {
            boolean isToSetBad = (status == ReplicaStatus.BAD);
            if (replica.isBad() != isToSetBad) {
                setReplicaBadStatus(replica, tabletId, isToSetBad);
            }
        }
    }

    protected void setReplicaStatusInternal(long tabletId, long backendId, ReplicaStatus status) {
        Pair<Replica, TabletMeta> snapshot = getReplicaAndMeta(tabletId, backendId);
        if (snapshot == null) {
            return;
        }
        TabletMeta meta = snapshot.second;
        Locker locker = new Locker();
        List<Long> tableIds = List.of(meta.getTableId());
        // Serialize legacy status changes with the batch safety check.
        long deadlineNs = replicaStatusLockDeadlineNs(Long.MAX_VALUE);
        if (!locker.tryLockTablesWithIntensiveDbLockUntil(meta.getDbId(), tableIds, LockType.WRITE, deadlineNs)) {
            throw ErrorReportException.report(ErrorCode.ERR_LOCK_ERROR,
                    "Timed out acquiring the replica status table lock. No replica was updated");
        }
        try {
            Pair<Replica, TabletMeta> pair = getReplicaAndMeta(tabletId, backendId);
            if (pair == null) {
                return;
            }
            if (pair.second != meta || pair.first != snapshot.first) {
                throw new SemanticException("Replica target (%d, %d) changed while waiting for the table lock. "
                        + "No replica was updated", tabletId, backendId);
            }
            if ((status == ReplicaStatus.BAD || status == ReplicaStatus.OK)
                    && pair.first.isBad() != (status == ReplicaStatus.BAD)) {
                logReplicaStatus(tabletId, pair.first, status, false);
                scheduleReplicaStatusRepair(meta);
            }
        } finally {
            locker.unLockTablesWithIntensiveDbLock(meta.getDbId(), tableIds, LockType.WRITE);
        }
    }

    private void logReplicaStatus(long tabletId, Replica replica, ReplicaStatus status, boolean includeReplicaId) {
        SetReplicaStatusOperationLog log = new SetReplicaStatusOperationLog(replica.getBackendId(), tabletId, status,
                includeReplicaId ? replica.getId() : null);
        GlobalStateMgr.getCurrentState().getEditLog().logSetReplicaStatus(log, wal ->
                setReplicaBadStatus(replica, tabletId, status == ReplicaStatus.BAD));
    }

    private void scheduleReplicaStatusRepair(TabletMeta meta) {
        stateMgr.getTabletChecker().setTabletForUrgentRepair(
                meta.getDbId(), meta.getTableId(), meta.getPhysicalPartitionId());
    }

    public void setPartitionVersion(AdminSetPartitionVersionStmt stmt) {
        TableRef tableRef = stmt.getTableRef();
        Database database = getDb(tableRef.getDbName());
        if (database == null) {
            throw ErrorReportException.report(ErrorCode.ERR_BAD_DB_ERROR, tableRef.getDbName());
        }
        Table shadowTable = database.getTable(tableRef.getTableName());
        if (shadowTable == null) {
            throw ErrorReportException.report(ErrorCode.ERR_BAD_TABLE_ERROR, tableRef.getTableName());
        }
        try (AutoCloseableLock ignore = new AutoCloseableLock(database.getId(), shadowTable.getId(), LockType.WRITE)) {
            Table table = getTable(database.getFullName(), tableRef.getTableName());
            if (table == null) {
                throw ErrorReportException.report(ErrorCode.ERR_BAD_TABLE_ERROR, tableRef.getTableName());
            }
            if (table.getId() != shadowTable.getId()) {
                throw ErrorReportException.report(ErrorCode.ERR_BAD_TABLE_ERROR, tableRef.getTableName());
            }
            if (!table.isOlapTableOrMaterializedView()) {
                throw ErrorReportException.report(ErrorCode.ERR_NOT_OLAP_TABLE, tableRef.getTableName());
            }

            PhysicalPartition physicalPartition;
            OlapTable olapTable = (OlapTable) table;
            if (stmt.getPartitionId() != -1) {
                physicalPartition = olapTable.getPhysicalPartition(stmt.getPartitionId());
                if (physicalPartition == null) {
                    throw ErrorReportException.report(ErrorCode.ERR_NO_SUCH_PARTITION, stmt.getPartitionName());
                }
            } else {
                Partition partition = olapTable.getPartition(stmt.getPartitionName());
                if (partition == null) {
                    throw ErrorReportException.report(ErrorCode.ERR_NO_SUCH_PARTITION, stmt.getPartitionName());
                }
                if (partition.getSubPartitions().size() >= 2) {
                    throw ErrorReportException.report(ErrorCode.ERR_MULTI_SUB_PARTITION, stmt.getPartitionName());
                }
                physicalPartition = partition.getDefaultPhysicalPartition();
            }

            long visibleVersionTime = System.currentTimeMillis();
            PartitionVersion partitionVersion = new PartitionVersion(
                    database.getId(), table.getId(), physicalPartition.getId(), stmt.getVersion());
            GlobalStateMgr.getCurrentState().getEditLog().logRecoverPartitionVersion(
                    new PartitionVersionRecoveryInfo(Lists.newArrayList(partitionVersion), visibleVersionTime), wal -> {
                        physicalPartition.setVisibleVersion(stmt.getVersion(), visibleVersionTime);
                        physicalPartition.setNextVersion(stmt.getVersion() + 1);
                        setBadForHighVersionReplica(physicalPartition, stmt.getVersion());
                    });
            LOG.info("Successfully set partition: {} version to {}, table: {}, db: {}",
                    stmt.getPartitionName(), stmt.getVersion(), table.getName(), database.getFullName());
        }
    }

    private void setBadForHighVersionReplica(PhysicalPartition physicalPartition, long version) {
        for (MaterializedIndex index : physicalPartition.getLatestMaterializedIndices(IndexExtState.VISIBLE)) {
            for (Tablet tablet : index.getTablets()) {
                if (!(tablet instanceof LocalTablet localTablet)) {
                    continue;
                }

                for (Replica replica : localTablet.getAllReplicas()) {
                    if (replica.getVersion() > version && localTablet.getAllReplicas().size() > 1) {
                        replica.setBad(true);
                        LOG.warn("set tablet: {} on backend: {} to bad, " +
                                        "because its version: {} is higher than partition visible version: {}",
                                tablet.getId(), replica.getBackendId(), replica.getVersion(), version);
                    }
                }
            }
        }
    }

    public String getRangeDistributionTopology(String databaseName, String tableName) throws StarRocksException {
        return new RangeDistributionMigrationService().getTopology(databaseName, tableName);
    }

    public long submitRangeDistributionSplit(String databaseName, String tableName,
                                             Map<Long, List<RangeSpec>> parentTabletIdToRanges)
            throws StarRocksException {
        return new RangeDistributionMigrationService().submitSplit(
                databaseName, tableName, parentTabletIdToRanges);
    }

    public void onEraseDatabase(long dbId) {
        // remove database transaction manager
        stateMgr.getGlobalTransactionMgr().removeDatabaseTransactionMgr(dbId);
        // remove load jobs belonging to this database
        stateMgr.getLoadMgr().removeLoadJobsByDb(dbId);
        // unbind db to storage volume
        stateMgr.getStorageVolumeMgr().unbindDbToStorageVolume(dbId);
    }

    public void onErasePartition(Partition partition) {
        // remove tablet in inverted index
        TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
        List<Long> tabletIds = new ArrayList<>();
        for (PhysicalPartition subPartition : partition.getSubPartitions()) {
            for (MaterializedIndex index : subPartition.getAllMaterializedIndices(IndexExtState.ALL)) {
                for (Tablet tablet : index.getTablets()) {
                    tabletIds.add(tablet.getId());
                }
            }
        }
        invertedIndex.deleteTablets(tabletIds);
    }

    // for test only
    @VisibleForTesting
    public void clear() {
        if (idToDb != null) {
            idToDb.clear();
        }
        if (fullNameToDb != null) {
            fullNameToDb.clear();
        }
        System.gc();
    }

    @VisibleForTesting
    public OlapTable getCopiedTable(Database db, OlapTable olapTable, List<Long> sourcePartitionIds,
                                    Map<Long, String> origPartitions, boolean isOptimize) {
        OlapTable copiedTbl;
        try (AutoCloseableLock ignore = new AutoCloseableLock(db.getId(), olapTable.getId(), LockType.READ)) {
            if (olapTable.getState() != OlapTable.OlapTableState.NORMAL
                    && olapTable.getState() != OlapTable.OlapTableState.OPTIMIZE
                    && olapTable.getState() != OlapTable.OlapTableState.TABLET_RESHARD) {
                throw new RuntimeException("Table' state is not NORMAL: " + olapTable.getState()
                        + ", tableId:" + olapTable.getId() + ", tabletName:" + olapTable.getName());
            }
            for (Long id : sourcePartitionIds) {
                origPartitions.put(id, olapTable.getPartition(id).getName());
            }
            copiedTbl = AnalyzerUtils.getShadowCopyTable(olapTable);
        }
        return copiedTbl;
    }

    @VisibleForTesting
    public OlapTable getCopiedTable(Database db, OlapTable olapTable, List<Long> sourcePartitionIds,
                                    Map<Long, String> origPartitions) {
        return getCopiedTable(db, olapTable, sourcePartitionIds, origPartitions, false);
    }

    @VisibleForTesting
    public List<Partition> getNewPartitionsFromPartitions(Database db, OlapTable olapTable,
                                                          List<Long> sourcePartitionIds,
                                                          Map<Long, String> origPartitions, OlapTable copiedTbl,
                                                          String namePostfix, Set<Long> tabletIdSet,
                                                          List<Long> tmpPartitionIds, DistributionDesc distributionDesc,
                                                          ComputeResource computeResource)
            throws DdlException {
        List<Partition> newPartitions = Lists.newArrayListWithCapacity(sourcePartitionIds.size());
        for (int i = 0; i < sourcePartitionIds.size(); ++i) {
            long newPartitionId = tmpPartitionIds.get(i);
            long sourcePartitionId = sourcePartitionIds.get(i);
            String newPartitionName = origPartitions.get(sourcePartitionId) + namePostfix;
            if (olapTable.checkPartitionNameExist(newPartitionName, true)) {
                // to prevent creating the same partitions when failover
                // this will happen when OverwriteJob crashed after created temp partitions,
                // but before changing to PREPARED state
                LOG.warn("partition:{} already exists in table:{}", newPartitionName, olapTable.getName());
                continue;
            }
            PartitionInfo partitionInfo = copiedTbl.getPartitionInfo();
            partitionInfo.setReplicationNum(newPartitionId, partitionInfo.getReplicationNum(sourcePartitionId));
            partitionInfo.setDataProperty(newPartitionId, partitionInfo.getDataProperty(sourcePartitionId));

            if (copiedTbl.isCloudNativeTableOrMaterializedView()) {
                partitionInfo.setDataCacheInfo(newPartitionId, partitionInfo.getDataCacheInfo(sourcePartitionId));
            }

            Partition newPartition = null;
            if (distributionDesc != null) {
                DistributionInfo distributionInfo = DistributionInfoBuilder.build(distributionDesc, olapTable.getColumns());
                if (distributionInfo.getBucketNum() == 0) {
                    Partition sourcePartition = olapTable.getPartition(sourcePartitionId);
                    olapTable.optimizeDistribution(distributionInfo, sourcePartition);
                }
                newPartition = createPartition(
                        db, copiedTbl, newPartitionId, newPartitionName, null, tabletIdSet, distributionInfo, computeResource);
            } else {
                newPartition = createPartition(db, copiedTbl, newPartitionId, newPartitionName, null, tabletIdSet,
                        computeResource);
            }

            newPartitions.add(newPartition);
        }
        return newPartitions;
    }

    // create new partitions from source partitions.
    // new partitions have the same indexes as source partitions.
    public List<Partition> createTempPartitionsFromPartitions(Database db, Table table,
                                                              String namePostfix, List<Long> sourcePartitionIds,
                                                              List<Long> tmpPartitionIds, DistributionDesc distributionDesc,
                                                              ComputeResource computeResource) {
        Preconditions.checkState(table instanceof OlapTable);
        OlapTable olapTable = (OlapTable) table;
        Map<Long, String> origPartitions = Maps.newHashMap();
        OlapTable copiedTbl = getCopiedTable(db, olapTable, sourcePartitionIds, origPartitions, distributionDesc != null);
        copiedTbl.setDefaultDistributionInfo(olapTable.getDefaultDistributionInfo());

        // 2. use the copied table to create partitions
        List<Partition> newPartitions = null;
        // tabletIdSet to save all newly created tablet ids.
        Set<Long> tabletIdSet = Sets.newHashSet();
        try {
            newPartitions = getNewPartitionsFromPartitions(db, olapTable, sourcePartitionIds, origPartitions,
                    copiedTbl, namePostfix, tabletIdSet, tmpPartitionIds, distributionDesc, computeResource);
            buildPartitions(db, copiedTbl, newPartitions.stream().map(Partition::getSubPartitions)
                    .flatMap(p -> p.stream()).collect(Collectors.toList()), computeResource);
        } catch (Exception e) {
            // create partition failed, remove all newly created tablets
            GlobalStateMgr.getCurrentState().getTabletInvertedIndex().deleteTablets(tabletIdSet);
            LOG.warn("create partitions from partitions failed.", e);
            throw new RuntimeException("create partitions failed: " + e.getMessage(), e);
        }
        return newPartitions;
    }

    public void replayDeleteAutoIncrementId(AutoIncrementInfo info) throws IOException {
        for (Map.Entry<Long, Long> entry : info.tableIdToIncrementId().entrySet()) {
            Long tableId = entry.getKey();
            tableIdToIncrementId.remove(tableId);
        }
    }

    public void deleteAutoIncrementIdForTable(Long tableId) {
        tableIdToIncrementId.remove(tableId);
    }

    public void replayAutoIncrementId(AutoIncrementInfo info) throws IOException {
        for (Map.Entry<Long, Long> entry : info.tableIdToIncrementId().entrySet()) {
            Long tableId = entry.getKey();
            Long id = entry.getValue();

            Long oldId = tableIdToIncrementId.putIfAbsent(tableId, id);

            if (oldId != null && id > tableIdToIncrementId.get(tableId)) {
                tableIdToIncrementId.replace(tableId, id);
            }
        }
    }

    public Long allocateAutoIncrementId(Long tableId, Long rows) {
        Long endId = tableIdToIncrementId.compute(tableId, (k, val) -> {
            Long currentVal = val;
            if (currentVal == null) {
                currentVal = 1L;
            }

            Long newVal = currentVal + rows;
            if (newVal < currentVal) {
                throw new RuntimeException("AUTO_INCREMENT counter overflow");
            }

            // log the delta result.
            ConcurrentHashMap<Long, Long> deltaMap = new ConcurrentHashMap<>();
            deltaMap.put(tableId, newVal);
            AutoIncrementInfo info = new AutoIncrementInfo(deltaMap);
            GlobalStateMgr.getCurrentState().getEditLog().logSaveAutoIncrementId(info, wal -> {
                // noting to do, tableIdToIncrementId will be updated after the compute end.
            });
            return newVal;
        });

        return endId - rows;
    }

    public void removeAutoIncrementIdByTableId(Long tableId) {
        Long id = tableIdToIncrementId.get(tableId);

        if (id != null) {
            ConcurrentHashMap<Long, Long> deltaMap = new ConcurrentHashMap<>();
            deltaMap.put(tableId, 0L);
            AutoIncrementInfo info = new AutoIncrementInfo(deltaMap);
            GlobalStateMgr.getCurrentState().getEditLog()
                    .logSaveDeleteAutoIncrementId(info, wal -> tableIdToIncrementId.remove(tableId));
        }
    }

    public ConcurrentHashMap<Long, Long> tableIdToIncrementId() {
        return tableIdToIncrementId;
    }

    public Long getCurrentAutoIncrementIdByTableId(Long tableId) {
        return tableIdToIncrementId.get(tableId);
    }

    public void addOrReplaceAutoIncrementIdByTableId(Long tableId, Long id) {
        Long oldId = tableIdToIncrementId.putIfAbsent(tableId, id);
        if (oldId != null) {
            tableIdToIncrementId.replace(tableId, id);
        }
    }

    public void checkDataSizeQuota(Database database) throws StarRocksException {
        long usedQuotaDataBytes = database.usedDataQuotaBytes.get();
        long dataQuotaBytes = database.getDataQuota();
        if (usedQuotaDataBytes >= dataQuotaBytes) {
            Pair<Double, String> quotaUnitPair = DebugUtil.getByteUint(dataQuotaBytes);
            String readableQuota = DebugUtil.DECIMAL_FORMAT_SCALE_3.format(quotaUnitPair.first) + " " + quotaUnitPair.second;
            throw new StarRocksException("Database[" + database.getFullName() + "] data size exceeds quota["
                    + readableQuota + "]");
        }
    }

    public void checkReplicaQuota(Database database) throws StarRocksException {
        long usedReplicaQuotaBytes = database.usedReplicaQuotaBytes.get();
        long replicaQuotaSize = database.getReplicaQuota();
        if (usedReplicaQuotaBytes >= replicaQuotaSize) {
            throw new StarRocksException("Database[" + database.getFullName() + "] replica number exceeds quota[" +
                    replicaQuotaSize + "]");
        }
    }

    public void save(ImageWriter imageWriter) throws IOException, SRMetaBlockException {
        // Don't write system db meta
        Map<Long, Database> idToDbNormal =
                idToDb.entrySet().stream().filter(entry -> entry.getKey() > NEXT_ID_INIT_VALUE)
                        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
        int totalTableNum = 0;
        for (Database database : idToDbNormal.values()) {
            totalTableNum += database.getTableNumber();
        }
        int cnt = 1 + idToDbNormal.size() + idToDbNormal.size() /* record database table size */ + totalTableNum + 1;
        SRMetaBlockWriter writer = imageWriter.getBlockWriter(SRMetaBlockID.LOCAL_META_STORE, cnt);

        writer.writeInt(idToDbNormal.size());
        for (Database database : idToDbNormal.values()) {
            writer.writeJson(database);
            int totalTableNumber = database.getTables().size();
            writer.writeInt(totalTableNumber);
            List<Table> tables = database.getTables();
            for (Table table : tables) {
                writer.writeJson(table);
            }
        }

        AutoIncrementInfo info = new AutoIncrementInfo(tableIdToIncrementId);
        writer.writeJson(info);

        writer.close();
    }

    /**
     * When loading the LocalMetastore, the DB/Catalog that the materialized view depends
     * on may not have been loaded yet, so you cannot reload the materialized view.
     * The reload operation of a materialized view should be called by {@link GlobalStateMgr#postLoadImage()}.
     */
    public void load(SRMetaBlockReader reader) throws IOException, SRMetaBlockException, SRMetaBlockEOFException {
        reader.readCollection(Database.class, db -> {
            reader.readCollection(Table.class, db::registerTableUnlocked);
            registerDatabase(db);
        });

        AutoIncrementInfo autoIncrementInfo = reader.readJson(AutoIncrementInfo.class);
        for (Map.Entry<Long, Long> entry : autoIncrementInfo.tableIdToIncrementId().entrySet()) {
            Long tableId = entry.getKey();
            Long id = entry.getValue();

            tableIdToIncrementId.put(tableId, id);
        }

        finishLoad();
    }

    /**
     * Image v3: three flat sections instead of the nested v2 block. The DB section carries the manager message
     * (the auto-increment map) and one entry per database without its tables, the TABLE section one entry per
     * table without its partitions, the PARTITION section one entry per partition (temporary ones included) with
     * the whole physical-partition subtree. The reader attaches each entry to its parent by id.
     */
    public void save(ImageWriterV3 imageWriter) throws IOException {
        // Don't write system db meta
        List<Database> databases = idToDb.entrySet().stream()
                .filter(entry -> entry.getKey() > NEXT_ID_INIT_VALUE)
                .map(Map.Entry::getValue)
                .collect(Collectors.toList());
        // One snapshot of each database's tables serves both the TABLE and the PARTITION pass, so every partition
        // entry has its table entry.
        Map<Long, List<Table>> tablesByDb = new HashMap<>();
        for (Database database : databases) {
            tablesByDb.put(database.getId(), database.getTables());
        }

        try (SectionWriter writer = imageWriter.beginSection(SectionId.LOCAL_METASTORE_DB)) {
            writer.writeManager(LocalMetastorePB.newBuilder()
                    .putAllTableIdToIncrementId(ProtoMaps.withoutNullValues(tableIdToIncrementId)).build());
            for (Database database : databases) {
                writer.writeEntry(database.toProto());
            }
        }

        try (SectionWriter writer = imageWriter.beginSection(SectionId.LOCAL_METASTORE_TABLE)) {
            for (Database database : databases) {
                for (Table table : tablesByDb.get(database.getId())) {
                    writer.writeEntry(TableEntryPB.newBuilder()
                            .setDbId(database.getId())
                            .setTable(table.toProto())
                            .build());
                }
            }
        }

        try (SectionWriter writer = imageWriter.beginSection(SectionId.LOCAL_METASTORE_PARTITION)) {
            for (Database database : databases) {
                for (Table table : tablesByDb.get(database.getId())) {
                    if (!(table instanceof OlapTable)) {
                        continue;
                    }
                    OlapTable olapTable = (OlapTable) table;
                    for (Partition partition : olapTable.getPartitions()) {
                        writer.writeEntry(PartitionEntryPB.newBuilder()
                                .setTableId(olapTable.getId())
                                .setTemp(false)
                                .setPartition(partition.toProto())
                                .build());
                    }
                    for (Partition partition : olapTable.getTempPartitions()) {
                        writer.writeEntry(PartitionEntryPB.newBuilder()
                                .setTableId(olapTable.getId())
                                .setTemp(true)
                                .setPartition(partition.toProto())
                                .build());
                    }
                }
            }
        }
    }

    /**
     * The image v3 sections of this manager, in the order the reader must load them: databases, then tables
     * (attached to their database), then partitions (attached to their table). The PARTITION loader ends with the
     * post-load steps shared with the v2 load.
     */
    public List<Pair<SectionId, SectionLoader>> getImageV3Loaders() {
        Map<Long, OlapTable> olapTables = Maps.newHashMap();
        return List.of(
                Pair.<SectionId, SectionLoader>create(SectionId.LOCAL_METASTORE_DB, this::loadDbSection),
                Pair.<SectionId, SectionLoader>create(SectionId.LOCAL_METASTORE_TABLE,
                        reader -> loadTableSection(reader, olapTables)),
                Pair.<SectionId, SectionLoader>create(SectionId.LOCAL_METASTORE_PARTITION,
                        reader -> loadPartitionSection(reader, olapTables)));
    }

    private void loadDbSection(SectionReader reader) throws IOException {
        LocalMetastorePB pb = reader.readManager(LocalMetastorePB.parser());
        tableIdToIncrementId.putAll(pb.getTableIdToIncrementIdMap());
        reader.readEntries(DatabasePB.parser(), entry -> registerDatabase(Database.fromProto(entry)));
    }

    private void loadTableSection(SectionReader reader, Map<Long, OlapTable> olapTables) throws IOException {
        try {
            reader.readEntries(TableEntryPB.parser(), entry -> {
                LoadedTable loaded = loadedTableFromProto(entry);
                Database db = idToDb.get(loaded.dbId);
                if (db == null) {
                    throw new IllegalStateException("table " + loaded.table.getId() + " refers to unknown database "
                            + loaded.dbId);
                }
                db.registerTableUnlocked(loaded.table);
                if (loaded.table instanceof OlapTable) {
                    olapTables.put(loaded.table.getId(), (OlapTable) loaded.table);
                }
            });
        } catch (UncheckedIOException e) {
            throw e.getCause();
        }
    }

    private void loadPartitionSection(SectionReader reader, Map<Long, OlapTable> olapTables) throws IOException {
        reader.readEntries(PartitionEntryPB.parser(), entry -> {
            LoadedPartition loaded = loadedPartitionFromProto(entry);
            OlapTable table = olapTables.get(loaded.tableId);
            if (table == null) {
                throw new IllegalStateException("partition " + loaded.partition.getId()
                        + " refers to unknown table " + loaded.tableId);
            }
            if (loaded.temp) {
                table.addTempPartition(loaded.partition);
            } else {
                table.addPartitionForImageLoad(loaded.partition);
            }
        });
        finishLoad();
    }

    private static LoadedTable loadedTableFromProto(TableEntryPB entry) {
        Preconditions.checkArgument(entry.hasTable(), "missing table definition in database %s", entry.getDbId());
        try {
            return new LoadedTable(entry.getDbId(), Table.fromProto(entry.getTable()));
        } catch (IllegalArgumentException e) {
            LOG.error("Cannot restore image table {} ({}) in database {}", entry.getTable().getCore().getName(),
                    entry.getTable().getCore().getId(), entry.getDbId(), e);
            throw e;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static LoadedPartition loadedPartitionFromProto(PartitionEntryPB entry) {
        Preconditions.checkArgument(entry.hasPartition() && !entry.getPartition().getName().isEmpty(),
                "missing partition or partition name in table %s", entry.getTableId());
        return new LoadedPartition(entry.getTableId(), entry.getTemp(), Partition.fromProto(entry.getPartition()));
    }

    private static final class LoadedTable {
        private final long dbId;
        private final Table table;

        private LoadedTable(long dbId, Table table) {
            this.dbId = dbId;
            this.table = table;
        }
    }

    private static final class LoadedPartition {
        private final long tableId;
        private final boolean temp;
        private final Partition partition;

        private LoadedPartition(long tableId, boolean temp, Partition partition) {
            this.tableId = tableId;
            this.temp = temp;
            this.partition = partition;
        }
    }

    private void registerDatabase(Database db) {
        idToDb.put(db.getId(), db);
        fullNameToDb.put(db.getFullName(), db);
        stateMgr.getGlobalTransactionMgr().addDatabaseTransactionMgr(db.getId());
    }

    /** The post-load steps shared by the v2 and v3 image loads. */
    private void finishLoad() {
        recreateTabletInvertIndex();
        stateMgr.getEsRepository().loadTableFromCatalog();
    }

    @Override
    public void handleMVRepair(Database db, Table table, List<MVRepairHandler.PartitionRepairInfo> partitionRepairInfos) {
        MVMetaVersionRepairer.repairBaseTableVersionChanges(table, partitionRepairInfos);
    }

    @Override
    public Map<String, Long> estimateCount() {
        long totalCount = idToDb.values()
                .stream()
                .mapToInt(database -> {
                    Locker locker = new Locker();
                    locker.lockDatabase(database.getId(), LockType.READ);
                    try {
                        return database.getOlapPartitionsCount();
                    } finally {
                        locker.unLockDatabase(database.getId(), LockType.READ);
                    }
                }).sum();
        return ImmutableMap.of("Partition", totalCount);
    }

    @Override
    public long estimateSize() {
        long size = 0;
        for (Database database : idToDb.values()) {
            Locker locker = new Locker();
            locker.lockDatabase(database.getId(), LockType.READ);
            try {
                size += Estimator.estimate(database.getTables());
            } finally {
                locker.unLockDatabase(database.getId(), LockType.READ);
            }
        }
        return size;
    }

    public void alterTableAutoIncrement(String dbName, String tableName, long newAutoIncrementValue) throws DdlException {
        Table table = getTable(dbName, tableName);
        Long tableId = table.getId();
        Long currentValue = getCurrentAutoIncrementIdByTableId(tableId);

        if (currentValue != null && newAutoIncrementValue <= currentValue) {
            throw new DdlException("New auto_increment value must be greater than current value: " + currentValue);
        }

        if (!((OlapTable) table).sendDropAutoIncrementMapTask()) {
            throw new DdlException("Failed to drop auto increment cache in CN/BE");
        }

        ConcurrentHashMap<Long, Long> idMap = new ConcurrentHashMap<>();
        idMap.put(tableId, newAutoIncrementValue);
        AutoIncrementInfo info = new AutoIncrementInfo(idMap);
        stateMgr.getEditLog().logSaveAutoIncrementId(
                info, wal -> addOrReplaceAutoIncrementIdByTableId(tableId, newAutoIncrementValue));

        LOG.info("Set auto_increment value for table {}.{} to {}", dbName, tableName, newAutoIncrementValue);
    }
}
