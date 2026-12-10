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

package com.starrocks.lake.delete;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.MaterializedIndex.IndexExtState;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.Tablet;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReport;
import com.starrocks.common.NoAliveBackendException;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.load.DeleteJob;
import com.starrocks.load.DeleteMgr;
import com.starrocks.load.MultiDeleteInfo;
import com.starrocks.proto.BinaryPredicatePB;
import com.starrocks.proto.DeleteDataRequest;
import com.starrocks.proto.DeleteDataResponse;
import com.starrocks.proto.DeletePredicatePB;
import com.starrocks.proto.InPredicatePB;
import com.starrocks.proto.IsNullPredicatePB;
import com.starrocks.proto.TableSchemaKeyPB;
import com.starrocks.qe.QueryStateException;
import com.starrocks.rpc.BrpcProxy;
import com.starrocks.rpc.LakeService;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.ast.DeleteStmt;
import com.starrocks.sql.ast.expression.BinaryPredicate;
import com.starrocks.sql.ast.expression.InPredicate;
import com.starrocks.sql.ast.expression.IsNullPredicate;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.ast.expression.Predicate;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.common.DmlException;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.SystemInfoService;
import com.starrocks.transaction.TabletCommitInfo;
import com.starrocks.transaction.TabletFailInfo;
import com.starrocks.transaction.TransactionState;
import com.starrocks.warehouse.cngroup.ComputeResource;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Future;

/**
 * LakeDeleteJob is used to delete data for lake table.
 * 1. Creates DeletePredicatePB which is used in BE tablet metadata directly.
 * 2. No longer use the old push task api.
 */
public class LakeDeleteJob extends DeleteJob {
    private static final Logger LOG = LogManager.getLogger(LakeDeleteJob.class);

    /**
     * Schema id of each index (index meta id -> schema id), taken when the delete predicate is validated. For fast
     * schema evolution v2 the backend moves a tablet to the schema in its delete request when the transaction is
     * published, so a tablet must only receive the schema of its own index: a synchronous materialized view has
     * columns the base table does not have, and they become unreadable under the base table's schema.
     */
    private final Map<Long, Long> indexMetaIdToSchemaId;
    private final ComputeResource computeResource;

    // compute node id -> schema id of the tablet's index -> tablet ids
    private final Map<Long, Map<Long, List<Long>>> beToSchemaIdToTablets;

    public LakeDeleteJob(long id, long transactionId, String label, Map<Long, Long> indexMetaIdToSchemaId,
                         MultiDeleteInfo deleteInfo, ComputeResource computeResource) {
        super(id, transactionId, label, deleteInfo);
        this.indexMetaIdToSchemaId = indexMetaIdToSchemaId;
        this.computeResource = computeResource;
        beToSchemaIdToTablets = Maps.newHashMap();
    }

    @Override
    @java.lang.SuppressWarnings("squid:S2142")  // allow catch InterruptedException
    public void run(DeleteStmt stmt, Database db, Table table, List<Partition> partitions)
            throws DdlException, QueryStateException {
        Preconditions.checkState(table.isCloudNativeTable());

        TransactionState txnState = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr()
                .getTransactionState(db.getId(), getTransactionId());
        if (txnState == null) {
            ErrorReport.reportDdlException(ErrorCode.ERR_TXN_NOT_EXIST, getTransactionId());
        }

        WarehouseManager warehouseManager = GlobalStateMgr.getCurrentState().getWarehouseMgr();

        Locker locker = new Locker();
        locker.lockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(table.getId()), LockType.READ);
        try {
            for (Partition partition : partitions) {
                for (PhysicalPartition physicalPartition : partition.getSubPartitions()) {
                    List<Long> indexIds = Lists.newArrayList();
                    for (MaterializedIndex index : physicalPartition.getLatestMaterializedIndices(IndexExtState.VISIBLE)) {
                        indexIds.add(index.getId());
                        // The predicate was validated against the indexes in the snapshot, do not write it to another.
                        Long schemaId = indexMetaIdToSchemaId.get(index.getMetaId());
                        if (schemaId == null) {
                            throw new DdlException("Index " + index.getMetaId() + " of table " + table.getName()
                                    + " was added after the delete started, please retry");
                        }
                        for (Tablet tablet : index.getTablets()) {
                            ComputeNode computeNode = warehouseManager.getComputeNodeAssignedToTablet(computeResource,
                                    tablet.getId());
                            if (computeNode == null) {
                                throw new NoAliveBackendException("no alive backend");
                            }
                            beToSchemaIdToTablets.computeIfAbsent(computeNode.getId(), k -> Maps.newHashMap())
                                    .computeIfAbsent(schemaId, k -> Lists.newArrayList()).add(tablet.getId());
                        }
                    }

                    txnState.addPartitionLoadedIndexes(table.getId(), physicalPartition.getId(), indexIds);
                }
            }
        } catch (Throwable t) {
            LOG.warn("error occurred during delete process", t);
            // transaction has been begun, need to abort it
            cancel(DeleteMgr.CancelType.UNKNOWN, t.getMessage());
            throw new DdlException(t.getMessage(), t);
        } finally {
            locker.unLockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(table.getId()), LockType.READ);
        }

        // create delete predicate
        List<Predicate> conditions = getDeleteConditions();
        DeletePredicatePB deletePredicate = createDeletePredicate(table, conditions);

        // send delete data request to BE
        try {
            List<Future<DeleteDataResponse>> responseList = Lists.newArrayList();
            SystemInfoService systemInfoService = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
            for (Map.Entry<Long, Map<Long, List<Long>>> entry : beToSchemaIdToTablets.entrySet()) {
                // TODO: need to refactor after be split into cn + dn
                ComputeNode backend = systemInfoService.getBackendOrComputeNode(entry.getKey());
                if (backend == null) {
                    throw new DdlException("Backend or computeNode" + entry.getKey() + " has been dropped");
                }
                LakeService lakeService = BrpcProxy.getLakeService(backend.getHost(), backend.getBrpcPort());
                // A request carries one schema key, so a node gets one request per index it has tablets of.
                for (Map.Entry<Long, List<Long>> schemaEntry : entry.getValue().entrySet()) {
                    TableSchemaKeyPB schemaKey = new TableSchemaKeyPB();
                    schemaKey.setDbId(db.getId());
                    schemaKey.setTableId(table.getId());
                    schemaKey.setSchemaId(schemaEntry.getKey());

                    DeleteDataRequest request = new DeleteDataRequest();
                    request.tabletIds = schemaEntry.getValue();
                    request.txnId = getTransactionId();
                    request.deletePredicate = deletePredicate;
                    request.setSchemaKey(schemaKey);

                    Future<DeleteDataResponse> responseFuture = lakeService.deleteData(request);
                    responseList.add(responseFuture);
                }
            }

            for (Future<DeleteDataResponse> responseFuture : responseList) {
                DeleteDataResponse response = responseFuture.get();
                if (response != null && response.failedTablets != null && !response.failedTablets.isEmpty()) {
                    LOG.warn("Failed to execute delete. failed tablet: {}", response.failedTablets);
                    throw new DdlException("Failed to execute delete. failed tablet num: "
                            + response.failedTablets.size());
                }
            }
        } catch (Throwable e) {
            cancel(DeleteMgr.CancelType.UNKNOWN, e.getMessage());
            throw new DdlException(e.getMessage());
        }

        commit(db, getTimeoutMs());
    }

    private static String getTableColumnId(Table table, String columnName) throws DmlException {
        Column column = table.getColumn(columnName);
        if (column == null) {
            throw new DmlException(String.format("Cannot find column by name: %s", columnName));
        }
        return column.getColumnId().getId();
    }

    private DeletePredicatePB createDeletePredicate(Table table, List<Predicate> conditions) {
        DeletePredicatePB deletePredicate = new DeletePredicatePB();
        deletePredicate.version = -1; // Required but unused
        deletePredicate.binaryPredicates = Lists.newArrayList();
        deletePredicate.isNullPredicates = Lists.newArrayList();
        deletePredicate.inPredicates = Lists.newArrayList();
        for (Predicate condition : conditions) {
            if (condition instanceof BinaryPredicate) {
                BinaryPredicate binaryPredicate = (BinaryPredicate) condition;
                BinaryPredicatePB binaryPredicatePB = new BinaryPredicatePB();
                String columnName = ((SlotRef) binaryPredicate.getChild(0)).getColumnName();
                binaryPredicatePB.columnName = getTableColumnId(table, columnName);
                binaryPredicatePB.op = binaryPredicate.getOp().toString();
                binaryPredicatePB.value = ((LiteralExpr) binaryPredicate.getChild(1)).getStringValue();
                deletePredicate.binaryPredicates.add(binaryPredicatePB);
            } else if (condition instanceof IsNullPredicate) {
                IsNullPredicate isNullPredicate = (IsNullPredicate) condition;
                IsNullPredicatePB isNullPredicatePB = new IsNullPredicatePB();
                String columnName = ((SlotRef) isNullPredicate.getChild(0)).getColumnName();
                isNullPredicatePB.columnName = getTableColumnId(table, columnName);
                isNullPredicatePB.isNotNull = isNullPredicate.isNotNull();
                deletePredicate.isNullPredicates.add(isNullPredicatePB);
            } else if (condition instanceof InPredicate) {
                InPredicate inPredicate = (InPredicate) condition;
                InPredicatePB inPredicatePB = new InPredicatePB();
                String columnName = ((SlotRef) inPredicate.getChild(0)).getColumnName();
                inPredicatePB.columnName = getTableColumnId(table, columnName);
                inPredicatePB.isNotIn = inPredicate.isNotIn();
                inPredicatePB.values = Lists.newArrayList();
                for (int i = 1; i <= inPredicate.getInElementNum(); i++) {
                    inPredicatePB.values.add(((LiteralExpr) inPredicate.getChild(i)).getStringValue());
                }
                deletePredicate.inPredicates.add(inPredicatePB);
            }
        }
        return deletePredicate;
    }

    @Override
    public long getTimeoutMs() {
        long totalTablets = beToSchemaIdToTablets.values().stream()
                .flatMap(schemaIdToTablets -> schemaIdToTablets.values().stream())
                .mapToLong(List::size)
                .sum();
        // timeout is between 30 seconds to 5 min
        long timeout = Math.max(totalTablets * Config.tablet_delete_timeout_second * 1000L, 30000L);
        return Math.min(timeout, Config.load_straggler_wait_second * 1000L);
    }

    @Override
    public void clear() {
        GlobalStateMgr.getCurrentState().getDeleteMgr().removeKillJob(getId());
    }

    @Override
    public boolean commitImpl(Database db, long timeoutMs) throws StarRocksException {
        return GlobalStateMgr.getCurrentState().getGlobalTransactionMgr()
                .commitAndPublishTransaction(db, getTransactionId(), getTabletCommitInfos(), getTabletFailInfos(),
                        timeoutMs);
    }

    @Override
    protected List<TabletCommitInfo> getTabletCommitInfos() {
        List<TabletCommitInfo> tabletCommitInfos = Lists.newArrayList();
        for (Map.Entry<Long, Map<Long, List<Long>>> entry : beToSchemaIdToTablets.entrySet()) {
            long backendId = entry.getKey();
            for (List<Long> tabletIds : entry.getValue().values()) {
                for (long tabletId : tabletIds) {
                    tabletCommitInfos.add(new TabletCommitInfo(tabletId, backendId));
                }
            }
        }
        return tabletCommitInfos;
    }

    @Override
    protected List<TabletFailInfo> getTabletFailInfos() {
        return Collections.emptyList();
    }
}
