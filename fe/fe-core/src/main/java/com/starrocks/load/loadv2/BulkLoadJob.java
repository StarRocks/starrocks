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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/load/loadv2/BulkLoadJob.java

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
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.google.gson.annotations.SerializedName;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.Table;
import com.starrocks.common.DdlException;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.util.LogBuilder;
import com.starrocks.common.util.LogKey;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.load.BrokerFileGroup;
import com.starrocks.load.BrokerFileGroupAggInfo;
import com.starrocks.load.FailMsg;
import com.starrocks.load.routineload.TxnStatusChangeReason;
import com.starrocks.persist.BrokerPropertiesPersistInfo;
import com.starrocks.persist.OriginStatementInfo;
import com.starrocks.persist.image.ProtoMaps;
import com.starrocks.persist.proto.BulkLoadJobCorePB;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.SqlModeHelper;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.ast.DataDescription;
import com.starrocks.sql.ast.LoadStmt;
import com.starrocks.sql.ast.OriginStatement;
import com.starrocks.transaction.TabletCommitInfo;
import com.starrocks.transaction.TabletFailInfo;
import com.starrocks.transaction.TransactionState;
import com.starrocks.warehouse.cngroup.CRAcquireContext;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * parent class of BrokerLoadJob and SparkLoadJob from load stmt
 */
public abstract class BulkLoadJob extends LoadJob {
    private static final Logger LOG = LogManager.getLogger(BulkLoadJob.class);

    // input params
    @SerializedName("bds")
    protected BrokerPropertiesPersistInfo brokerPersistInfo;
    // this param is used to persist the expr of columns
    // the origin stmt is persisted instead of columns expr
    // the expr of columns will be reanalyze when the log is replayed
    @SerializedName("ost")
    protected OriginStatementInfo originStmt;

    // include broker desc and data desc
    protected BrokerFileGroupAggInfo fileGroupAggInfo = new BrokerFileGroupAggInfo();
    // The ids of the target tables. Persisted because fileGroupAggInfo is rebuilt only for a pending job, and only
    // on the leader.
    @SerializedName("tids")
    protected Set<Long> tableIds = Sets.newHashSet();
    protected List<TabletCommitInfo> commitInfos = Lists.newArrayList();
    protected List<TabletFailInfo> failInfos = Lists.newArrayList();

    // sessionVariable's name -> sessionVariable's value
    // we persist these sessionVariables due to the session is not available when replaying the job.
    @SerializedName("svs")
    protected Map<String, String> sessionVariables = Maps.newHashMap();

    protected static final String PRIORITY_SESSION_VARIABLE_KEY = "priority.session.variable.key";
    public static final String LOG_REJECTED_RECORD_NUM_SESSION_VARIABLE_KEY =
            "log.rejected.record.num.session.variable.key";
    public static final String CURRENT_USER_IDENT_KEY = "current.user.ident.key";
    public static final String CURRENT_QUALIFIED_USER_KEY = "current.qualified.user.key";

    // only for log replay
    public BulkLoadJob() {
        super();
    }

    public BulkLoadJob(long dbId, String label, OriginStatement originStmt) {
        super(dbId, label);
        if (originStmt != null) {
            this.originStmt = new OriginStatementInfo(originStmt.getOrigStmt(), originStmt.getIdx());
        }

        if (ConnectContext.get() != null) {
            SessionVariable var = ConnectContext.get().getSessionVariable();
            sessionVariables.put(SessionVariable.SQL_MODE, Long.toString(var.getSqlMode()));
            sessionVariables.put(SessionVariable.LOAD_TRANSMISSION_COMPRESSION_TYPE,
                    var.getloadTransmissionCompressionType());
            // Persist the per-session Sample-Based Tablet Pre-Split opt-out so a load submitted
            // with `SET enable_tablet_pre_split = false` still honors that intent after FE failover.
            sessionVariables.put(SessionVariable.ENABLE_TABLET_PRE_SPLIT,
                    Boolean.toString(var.isEnableTabletPreSplit()));
            // Same reason, for multi-node tablet write, and one more: a Broker Load is planned long
            // after this statement returns, so the submitting session may have SET these to
            // something else -- or be gone -- by then. LoadPlanner reads them back from here and
            // hands them to the sink, so the load plans the session that was actually asked. The
            // mode especially: it defaults to `auto`, so losing an explicit `off` is the opposite of
            // the instruction, not merely an optimisation lost.
            sessionVariables.put(SessionVariable.LAKE_MULTI_NODE_TABLET_WRITE_MODE,
                    var.getLakeMultiNodeTabletWriteMode());
            sessionVariables.put(SessionVariable.LAKE_MULTI_NODE_WRITE_MAX_NODES,
                    Integer.toString(var.getLakeMultiNodeWriteMaxNodes()));
            sessionVariables.put(SessionVariable.LAKE_MULTI_NODE_WRITE_BYTES_PER_NODE,
                    Long.toString(var.getLakeMultiNodeWriteBytesPerNode()));
            sessionVariables.put(CURRENT_QUALIFIED_USER_KEY, ConnectContext.get().getQualifiedUser());
            sessionVariables.put(CURRENT_USER_IDENT_KEY, ConnectContext.get().getCurrentUserIdentity().toString());
        } else {
            sessionVariables.put(SessionVariable.SQL_MODE, String.valueOf(SqlModeHelper.MODE_DEFAULT));
        }
    }

    public static BulkLoadJob fromLoadStmt(LoadStmt stmt, ConnectContext context) throws DdlException {
        // get db id
        String dbName = stmt.getLabel().getDbName();
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbName);
        if (db == null) {
            throw new DdlException("Database[" + dbName + "] does not exist");
        }

        // create job
        BulkLoadJob bulkLoadJob = null;
        try {
            switch (stmt.getEtlJobType()) {
                case BROKER:
                    bulkLoadJob = new BrokerLoadJob(db.getId(), stmt.getLabel().getLabelName(),
                            stmt.getBrokerDesc(), stmt, context);
                    break;
                case SPARK:
                    bulkLoadJob = new SparkLoadJob(db.getId(), stmt.getLabel().getLabelName(),
                            stmt.getResourceDesc(), stmt.getOrigStmt(), context);
                    break;
                case MINI:
                case DELETE:
                case HADOOP:
                case INSERT:
                    throw new DdlException("LoadManager only support create broker and spark load job from stmt.");
                default:
                    throw new DdlException("Unknown load job type.");
            }
            bulkLoadJob.setJobProperties(stmt.getProperties());
            if (bulkLoadJob.priority != 0) {
                bulkLoadJob.sessionVariables.put(BulkLoadJob.PRIORITY_SESSION_VARIABLE_KEY,
                        Integer.toString(bulkLoadJob.priority));
            }
            if (bulkLoadJob.logRejectedRecordNum != 0) {
                bulkLoadJob.sessionVariables.put(BulkLoadJob.LOG_REJECTED_RECORD_NUM_SESSION_VARIABLE_KEY,
                        Long.toString(bulkLoadJob.logRejectedRecordNum));
            }
            bulkLoadJob.checkAndSetDataSourceInfo(db, stmt.getDataDescriptions());

            final WarehouseManager warehouseManager = GlobalStateMgr.getCurrentState().getWarehouseMgr();
            final CRAcquireContext crAcquireContext = CRAcquireContext.of(bulkLoadJob.warehouseId, bulkLoadJob.computeResource);
            bulkLoadJob.computeResource = warehouseManager.acquireComputeResource(crAcquireContext);

            return bulkLoadJob;
        } catch (MetaNotFoundException e) {
            throw new DdlException(e.getMessage());
        }
    }

    private void checkAndSetDataSourceInfo(Database db, List<DataDescription> dataDescriptions) throws DdlException {
        // check data source info
        Locker locker = new Locker();
        locker.lockDatabase(db.getId(), LockType.READ);
        try {
            for (DataDescription dataDescription : dataDescriptions) {
                BrokerFileGroup fileGroup = new BrokerFileGroup(dataDescription);
                fileGroup.parse(db, dataDescription);
                fileGroupAggInfo.addFileGroup(fileGroup);
            }
            tableIds = fileGroupAggInfo.getAllTableIds();
        } finally {
            locker.unLockDatabase(db.getId(), LockType.READ);
        }
    }

    @Override
    public Set<String> getTableNamesForShow() {
        Set<String> result = Sets.newHashSet();
        Database database = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (database == null) {
            for (long tableId : fileGroupAggInfo.getAllTableIds()) {
                result.add(String.valueOf(tableId));
            }
            return result;
        }
        for (long tableId : fileGroupAggInfo.getAllTableIds()) {
            Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(database.getId(), tableId);
            if (table == null) {
                result.add(String.valueOf(tableId));
            } else {
                result.add(table.getName());
            }
        }
        return result;
    }

    @Override
    public Set<Long> getTableIds() {
        // Empty when the target tables are unknown, as for a finished job persisted by an older version.
        return tableIds;
    }

    public static void setTableIds(BulkLoadJob bulkLoadJob, Set<Long> tableIds) {
        bulkLoadJob.tableIds = tableIds;
    }

    @Override
    public Set<String> getTableNames(boolean noThrow) throws MetaNotFoundException {
        Set<String> result = Sets.newHashSet();
        Database database = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (database == null) {
            if (noThrow) {
                return result;
            } else {
                throw new MetaNotFoundException("Database " + dbId + "has been deleted");
            }
        }
        // The database will not be locked in here.
        // The getTable is a thread-safe method called without read lock of database
        for (long tableId : fileGroupAggInfo.getAllTableIds()) {
            Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(database.getId(), tableId);
            if (table == null) {
                if (!noThrow) {
                    throw new MetaNotFoundException("Failed to find table " + tableId + " in db " + dbId);
                }
            } else {
                result.add(table.getName());
            }
        }
        return result;
    }

    @Override
    protected List<TabletCommitInfo> getTabletCommitInfos() {
        return commitInfos;
    }

    @Override
    protected List<TabletFailInfo> getTabletFailInfos() {
        return failInfos;
    }

    // Update failInfos under load job write lock when task is failed
    protected void updateTabletFailInfos(TaskAttachment attachment) {
    }

    @Override
    protected void reset() {
        super.reset();
        commitInfos.clear();
        failInfos.clear();
    }

    /**
     * Not retryable cases
     * 1. already retry too many times
     * 2. Cancel type is USER_CANCEL
     * 3. BE parses data error, such as invalid json
     */
    protected boolean isRetryable(FailMsg failMsg) {
        TxnStatusChangeReason reason = TxnStatusChangeReason.fromString(failMsg.getMsg());
        return retryTime > 0
                && failMsg.getCancelType() != FailMsg.CancelType.USER_CANCEL
                && reason != TxnStatusChangeReason.PARSE_ERROR;
    }

    @Override
    public void onTaskFailed(long taskId, FailMsg failMsg, TaskAttachment attachment) {
        List<TabletFailInfo> lastFailInfos = null;
        long attemptTxnId;
        writeLock();
        try {
            // check if job has been completed
            if (isTxnDone()) {
                LOG.warn(new LogBuilder(LogKey.LOAD_JOB, id)
                        .add("state", state)
                        .add("error_msg", "this task will be ignored when job is: " + state)
                        .build());
                return;
            }

            // A task of an attempt that a retry has replaced says nothing about the current attempt. Aborting
            // the current transaction for it would waste a retry, and cancel the job once retries run out.
            if (!isTaskOfCurrentAttempt(taskId)) {
                LOG.warn(new LogBuilder(LogKey.LOAD_JOB, id)
                        .add("task_id", taskId)
                        .add("txn_id", transactionId)
                        .add("error_msg", "ignore the failure of a task of a previous attempt: " + failMsg.getMsg())
                        .build());
                return;
            }

            updateTabletFailInfos(attachment);
            lastFailInfos = Lists.newArrayList(failInfos);
            // The abort below runs after the lock is released; abort the transaction of this task's attempt.
            attemptTxnId = transactionId;

            boolean needRetry = isRetryable(failMsg);
            if (!needRetry) {
                // For not retryable failure, cancel job and return
                unprotectedExecuteCancel(failMsg, true, true);
                return;
            }
        } finally {
            writeUnlock();
        }

        // For retryable failure, should abort the transaction and retry as soon as possible.
        // attemptTxnId == 0 (no transaction begun) means the broker pending task failed before BrokerLoadJob
        // began its load transaction (the pre-split hook runs between the two); there is
        // no GTM record to abort, so the GTM cannot fire afterAborted to drive the retry.
        // Hand off to the subclass hook (passing taskId so the override can ignore stale
        // callbacks from a prior attempt) so a retryable pending-task failure still
        // triggers a retry attempt or terminal cancel if retries are exhausted.
        if (attemptTxnId == 0L) {
            LOG.debug("Loading task failed before transaction was begun — driving retry directly. " +
                            "job_id: {}, task_id: {}, task fail message: {}",
                    id, taskId, failMsg.getMsg());
            retryWithoutTransaction(taskId, failMsg);
            return;
        }
        try {
            LOG.debug("Loading task with retryable failure try to abort transaction, " +
                            "job_id: {}, task_id: {}, txn_id: {}, task fail message: {}",
                    id, taskId, attemptTxnId, failMsg.getMsg());
            GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().abortTransaction(
                    dbId, attemptTxnId, failMsg.getMsg(), lastFailInfos);
        } catch (StarRocksException e) {
            LOG.warn("Loading task failed to abort transaction, job_id: {}, task_id: {}, txn_id: {}, " +
                    "task fail message: {}, abort exception:", id, taskId, attemptTxnId, failMsg.getMsg(), e);
        }
    }

    /**
     * Subclass hook invoked from {@link #onTaskFailed} when a retryable failure
     * fires before {@link LoadJob#beginTxn()} has run, so the normal GTM
     * abort → {@code afterAborted} retry cycle never starts. The default is a
     * no-op (matches {@code SparkLoadJob}, which always begins its txn first).
     * {@link BrokerLoadJob} overrides to clear in-flight task state, decrement
     * the retry counter, and resubmit the pending task; without this hook a
     * retryable broker-side failure would leave the load stuck in {@code PENDING}.
     *
     * <p>The {@code taskId} is the failing task's id. Overrides must verify
     * under the job write lock that the id refers to the current attempt's
     * pending task and that {@link #hasBegunTransaction()} is still false;
     * stale callbacks from a prior attempt's tasks must be ignored.
     */
    protected void retryWithoutTransaction(long taskId, FailMsg failMsg) {
    }

    /**
     * If the db or table could not be found, the Broker load job will be cancelled.
     */
    @Override
    public void analyze() {
        if (originStmt == null || Strings.isNullOrEmpty(originStmt.originStmt)) {
            return;
        }
        // Reset dataSourceInfo, it will be re-created in analyze
        fileGroupAggInfo = new BrokerFileGroupAggInfo();
        LoadStmt stmt = null;
        try {
            stmt = (LoadStmt) com.starrocks.sql.parser.SqlParser.parseFirstStatement(originStmt.originStmt,
                    Long.parseLong(sessionVariables.get(SessionVariable.SQL_MODE)));
            for (DataDescription dataDescription : stmt.getDataDescriptions()) {
                dataDescription.analyzeWithoutCheckPriv();
            }
            Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
            if (db == null) {
                throw new DdlException("Database[" + dbId + "] does not exist");
            }
            checkAndSetDataSourceInfo(db, stmt.getDataDescriptions());
        } catch (Exception e) {
            LOG.info(new LogBuilder(LogKey.LOAD_JOB, id)
                    .add("origin_stmt", originStmt)
                    .add("msg", "The failure happens in analyze, the load job will be cancelled with error:"
                            + e.getMessage())
                    .build(), e);
            cancelJobWithoutCheck(new FailMsg(FailMsg.CancelType.LOAD_RUN_FAIL, e.getMessage()), false);
        }
    }

    @Override
    protected void replayTxnAttachment(TransactionState txnState) {
        if (txnState.getTxnCommitAttachment() == null) {
            // The txn attachment maybe null when broker load has been cancelled without attachment.
            // The end log of broker load has been record but the callback id of txnState hasn't been removed
            // So the callback of txn is executed when log of txn aborted is replayed.
            return;
        }
        unprotectReadEndOperation((LoadJobFinalOperation) txnState.getTxnCommitAttachment(), true);
    }

    protected BulkLoadJobCorePB toBulkCoreProto() {
        BulkLoadJobCorePB.Builder builder = BulkLoadJobCorePB.newBuilder();
        if (tableIds != null) {
            for (Long tableId : tableIds) {
                if (tableId != null) {
                    builder.addTableIds(tableId);
                }
            }
        }
        if (brokerPersistInfo != null) {
            builder.setBrokerPersistInfo(brokerPersistInfo.toProto());
        }
        if (originStmt != null) {
            builder.setOriginStmt(originStmt.toProto());
        }
        if (sessionVariables != null) {
            builder.setSessionVariables(ProtoMaps.toStringMapProto(sessionVariables));
        }
        return builder.build();
    }

    protected void fillBulkCoreFromProto(BulkLoadJobCorePB pb) {
        tableIds = Sets.newHashSet(pb.getTableIdsList());
        if (pb.hasBrokerPersistInfo()) {
            brokerPersistInfo = BrokerPropertiesPersistInfo.fromProto(pb.getBrokerPersistInfo());
        }
        if (pb.hasOriginStmt()) {
            originStmt = OriginStatementInfo.fromProto(pb.getOriginStmt());
        }
        if (pb.hasSessionVariables()) {
            sessionVariables = new HashMap<>(pb.getSessionVariables().getValuesMap());
        }
    }
}
