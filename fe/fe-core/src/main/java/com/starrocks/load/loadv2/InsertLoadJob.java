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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/load/loadv2/InsertLoadJob.java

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

package com.starrocks.load.loadv2;

import com.google.common.base.Strings;
import com.google.common.collect.Sets;
import com.google.gson.annotations.SerializedName;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.ExternalOlapTable;
import com.starrocks.catalog.HiveTable;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.system.SystemTable;
import com.starrocks.common.Config;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.common.StarRocksException;
import com.starrocks.load.EtlJobType;
import com.starrocks.load.FailMsg;
import com.starrocks.load.FailMsg.CancelType;
import com.starrocks.persist.proto.InsertLoadJobPB;
import com.starrocks.persist.proto.LoadJobPB;
import com.starrocks.qe.scheduler.Coordinator;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.thrift.TLoadJobType;
import com.starrocks.thrift.TReportExecStatusParams;
import com.starrocks.transaction.TabletCommitInfo;
import com.starrocks.transaction.TabletFailInfo;
import com.starrocks.transaction.TransactionException;
import com.starrocks.transaction.TransactionState;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The class is performed to record the finished info of insert load job.
 * It is created after txn is visible which belongs to insert load job.
 * The state of insert load job is always finished, so it will never be scheduled by JobScheduler.
 */
public class InsertLoadJob extends LoadJob {
    private static final Logger LOG = LogManager.getLogger(LoadJob.class);

    @SerializedName("tid")
    private long tableId;
    private long estimateScanRow = 0;
    private TLoadJobType loadType;
    private Coordinator coordinator;
    private InsertLoadTxnCallback txnCallback;
    // Not persisted, like the coordinator: only the FE that runs the explicit transaction needs it.
    private volatile boolean ofExplicitTransaction = false;

    // only for log replay
    public InsertLoadJob() {
        super();
        this.jobType = EtlJobType.INSERT;
    }

    public InsertLoadJob(String label, long dbId, long tableId, long txnId,
                         String loadId, String user, long createTimestamp,
                         long timeout, long warehouseId, Coordinator coordinator,
                         InsertLoadTxnCallback insertLoadTxnCallback) {
        super(dbId, label);
        this.tableId = tableId;
        this.createTimestamp = createTimestamp;
        this.loadStartTimestamp = createTimestamp;
        this.state = JobState.LOADING;
        this.jobType = EtlJobType.INSERT;
        this.loadType = coordinator.getLoadJobType();
        this.timeoutSecond = timeout;
        this.warehouseId = warehouseId;
        this.coordinator = coordinator;
        this.loadIds.add(loadId);
        this.transactionId = txnId;
        this.user = user;
        this.txnCallback = insertLoadTxnCallback;
    }

    // only used for test
    public InsertLoadJob(String label, long dbId, long tableId, long createTimestamp, String failMsg,
                         String trackingUrl, Coordinator coordinator) throws MetaNotFoundException {
        super(dbId, label);
        this.tableId = tableId;
        this.createTimestamp = createTimestamp;
        this.loadStartTimestamp = createTimestamp;
        this.finishTimestamp = System.currentTimeMillis();
        if (Strings.isNullOrEmpty(failMsg)) {
            this.state = JobState.FINISHED;
            this.progress = 100;
        } else {
            this.state = JobState.CANCELLED;
            this.failMsg = new FailMsg(CancelType.LOAD_RUN_FAIL, failMsg);
            this.progress = 0;
        }
        this.jobType = EtlJobType.INSERT;
        this.timeoutSecond = Config.insert_load_default_timeout_second;
        this.loadingStatus.setTrackingUrl(trackingUrl);
        this.loadType = TLoadJobType.INSERT_QUERY;
        this.coordinator = coordinator;
    }

    // Holds on every FE and after a restart: the commit timestamp is set on replay as well, and it is persisted.
    boolean isTxnCommitted() {
        return loadCommittedTimestamp != -1;
    }

    // Whether a statement on this FE runs this job. That statement clears the coordinator when it records the final
    // state, and a job restored from the journal or an image has no coordinator.
    boolean hasRunningStatement() {
        // The statement clears the coordinator before it logs the final state, so a reader without the lock could
        // see a job in between as one that no statement runs.
        readLock();
        try {
            return coordinator != null;
        } finally {
            readUnlock();
        }
    }

    // Marks a job whose statement of an explicit transaction (BEGIN ... COMMIT) has returned. A statement that succeeds
    // keeps the coordinator set: the COMMIT or ROLLBACK of its transaction records the final state, through the
    // transaction's explicit state. A statement that fails records the final state itself before it returns.
    public void markOfExplicitTransaction() {
        ofExplicitTransaction = true;
    }

    boolean isOfExplicitTransaction() {
        return ofExplicitTransaction;
    }

    public void setLoadFinishOrCancel(String failMsg, String trackingUrl) {
        endLoad(failMsg, trackingUrl, false);
    }

    // Records the final state like setLoadFinishOrCancel, unless the job has already ended. The check is made under the
    // write lock, which a caller holds until its final state is applied, so of two callers that end the job at the same
    // time, such as a ROLLBACK and LoadMgr.endResidualInsertJobs, only the first records it. Returns whether this call
    // recorded the final state.
    boolean trySetLoadFinishOrCancel(String failMsg, String trackingUrl) {
        return endLoad(failMsg, trackingUrl, true);
    }

    private boolean endLoad(String failMsg, String trackingUrl, boolean unlessEnded) {
        writeLock();
        try {
            // The states in which LoadMgr.recordFinishedOrCancelledLoadJob refuses to end the job.
            if (unlessEnded && (isCompleted() || (isTxnDone() && !Strings.isNullOrEmpty(failMsg)))) {
                return false;
            }
            this.finishTimestamp = System.currentTimeMillis();
            JobState finalState;
            if (Strings.isNullOrEmpty(failMsg)) {
                finalState = JobState.FINISHED;
                this.progress = 100;
            } else {
                finalState = JobState.CANCELLED;
                this.failMsg = new FailMsg(CancelType.LOAD_RUN_FAIL, failMsg);
                this.progress = 0;
            }
            this.loadingStatus.setTrackingUrl(trackingUrl);
            this.coordinator = null;
            // persistent
            GlobalStateMgr.getCurrentState().getEditLog().logEndLoadJob(
                    new LoadJobFinalOperation(this.id, this.loadingStatus, this.progress,
                            this.loadStartTimestamp, this.finishTimestamp, finalState, this.failMsg),
                    wal -> {
                        this.state = finalState;
                    });
            return true;
        } finally {
            writeUnlock();
            GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().getCallbackFactory().removeCallback(this.id);
        }
    }

    @Override
    public void updateProgress(TReportExecStatusParams params) {
        writeLock();
        try {
            super.updateProgress(params);
            if (!loadingStatus.getLoadStatistic().getLoadFinish()) {
                if (this.loadType == TLoadJobType.INSERT_QUERY) {
                    if (loadingStatus.getLoadStatistic().totalFileSizeB != 0) {
                        // progress of file scan
                        progress = (int) ((double) loadingStatus.getLoadStatistic().sourceScanBytes() /
                                loadingStatus.getLoadStatistic().totalFileSize() * 100);
                    } else {
                        // progress of table scan. Slightly smaller than actual
                        progress = (int) ((double) loadingStatus.getLoadStatistic().totalSourceLoadRows()
                                / (estimateScanRow + 1) * 100);
                    }
                } else {
                    progress = (int) ((double) loadingStatus.getLoadStatistic().totalSinkLoadRows() 
                        / (estimateScanRow + 1) * 100);
                }

                if (progress >= 100) {
                    progress = 99;
                }
            }
        } finally {
            writeUnlock();
        }
    }

    @Override
    public Set<String> getTableNamesForShow() {
        Database database = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (database == null) {
            return Sets.newHashSet(String.valueOf(tableId));
        }
        // The database will not be locked in here.
        // The getTable is a thread-safe method called without read lock of database
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(database.getId(), tableId);
        if (table == null) {
            return Sets.newHashSet(String.valueOf(tableId));
        }
        return Sets.newHashSet(table.getName());
    }

    @Override
    public Set<Long> getTableIds() {
        return Sets.newHashSet(tableId);
    }

    @Override
    public Set<String> getTableNames(boolean noThrow) throws MetaNotFoundException {
        Database database = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (database == null) {
            throw new MetaNotFoundException("Database " + dbId + "has been deleted");
        }
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(database.getId(), tableId);
        if (table == null) {
            if (noThrow) {
                return Sets.newHashSet();
            } else {
                throw new MetaNotFoundException("Failed to find table " + tableId + " in db " + dbId);
            }
        }
        return Sets.newHashSet(table.getName());
    }

    @Override
    public boolean hasTxn() {
        Database database = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (database == null) {
            return true;
        }

        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(database.getId(), tableId);
        if (table == null) {
            return true;
        }

        if (table instanceof SystemTable
                || table instanceof IcebergTable
                || table instanceof HiveTable
                || table instanceof ExternalOlapTable) {
            return false;
        } else {
            return true;
        }
    }

    @Override
    protected List<TabletCommitInfo> getTabletCommitInfos() {
        return Coordinator.getCommitInfos(coordinator);
    }

    @Override
    protected List<TabletFailInfo> getTabletFailInfos() {
        return Coordinator.getFailInfos(coordinator);
    }

    public void setEstimateScanRow(long rows) {
        this.estimateScanRow = rows;
    }

    public void updateLoadingStatus(Map<String, String> counters) {
        this.loadingStatus.getCounters().putAll(counters);
    }

    public void setTransactionId(long txnId) {
        this.transactionId = txnId;
    }

    @Override
    public void beforeCommitted(TransactionState txnState) throws TransactionException {
        if (txnCallback != null) {
            txnCallback.beforeCommitted(txnState);
        }
    }

    @Override
    public void afterCommitted(TransactionState txnState) throws StarRocksException {
        loadCommittedTimestamp = txnState.getCommitTime();
        if (txnCallback != null) {
            txnCallback.afterCommitted(txnState);
        }
    }

    @Override
    public void replayOnCommitted(TransactionState txnState) {
        loadCommittedTimestamp = txnState.getCommitTime();
        // The live txnCallback is not persisted, so the replaying node asks the factory instead.
        InsertLoadTxnCallback replayCallback = InsertLoadTxnCallbackFactory.ofReplay(dbId, tableId, txnState);
        if (replayCallback != null) {
            replayCallback.replayOnCommitted(txnState);
        }
    }

    @Override
    public void afterAborted(TransactionState txnState, String txnStatusChangeReason) {
    }

    @Override
    public void replayOnAborted(TransactionState txnState) {
    }

    @Override
    public void afterVisible(TransactionState txnState) {
    }

    @Override
    public void replayOnVisible(TransactionState txnState) {
    }

    public long getTableId() {
        return tableId;
    }

    @Override
    protected void fillProtoVariant(LoadJobPB.Builder builder) {
        builder.setKind(LoadJobPB.Kind.INSERT_LOAD_JOB).setInsert(InsertLoadJobPB.newBuilder().setTableId(tableId));
    }

    @Override
    protected void fillFromVariantProto(LoadJobPB pb) {
        if (pb.getInsert().hasTableId()) {
            tableId = pb.getInsert().getTableId();
        }
    }
}
