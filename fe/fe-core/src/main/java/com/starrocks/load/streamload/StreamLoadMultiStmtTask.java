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

package com.starrocks.load.streamload;

import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.Lists;
import com.google.gson.annotations.SerializedName;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.OlapTable;
import com.starrocks.common.Config;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.http.rest.ActionStatus;
import com.starrocks.http.rest.TransactionResult;
import com.starrocks.persist.image.ProtoEnums;
import com.starrocks.persist.image.ProtoMaps;
import com.starrocks.persist.proto.StreamLoadMultiStmtTaskPB;
import com.starrocks.persist.proto.StreamLoadTaskMapPB;
import com.starrocks.persist.proto.StreamLoadTaskPB;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.ast.txn.BeginStmt;
import com.starrocks.sql.ast.txn.CommitStmt;
import com.starrocks.sql.ast.txn.RollbackStmt;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.thrift.TLoadInfo;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TStreamLoadInfo;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.transaction.ExplicitTxnState;
import com.starrocks.transaction.GlobalTransactionMgr;
import com.starrocks.transaction.TabletCommitInfo;
import com.starrocks.transaction.TabletFailInfo;
import com.starrocks.transaction.TransactionException;
import com.starrocks.transaction.TransactionState;
import com.starrocks.transaction.TransactionStatus;
import com.starrocks.transaction.TransactionStmtExecutor;
import com.starrocks.warehouse.cngroup.ComputeResource;
import io.netty.handler.codec.http.HttpHeaders;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Multi-statement stream load task state transition diagram:
 *
 * <pre>
 *   BEGIN
 *     |
 *     +--[commitTxn]-------------------------> COMMITING
 *     |                                            |
 *     |                                            +--[success]---------> COMMITED
 *     |                                            +--[fail, txn found committed]--> COMMITED
 *     |                                            +--[fail]------------> ABORTING
 *     |
 *     +--[manualCancel / timeout / exception]----> ABORTING
 *     +--[cancelAfterRestart, txnId!=0]---------> ABORTING
 *     +--[cancelAfterRestart, txnId==0]---------> CANCELLED
 *
 *   ABORTING
 *     |
 *     +--[tryRollbackNow / reconcile success]----> CANCELLED
 *     +--[reconcile finds txn committed]---------> COMMITED
 * </pre>
 *
 * Final states: CANCELLED, COMMITED, FINISHED.
 * COMMITING and ABORTING are intermediate; cancel and new loads are rejected in COMMITING.
 * BEFORE_LOAD, LOADING, PREPARING, PREPARED are defined for compatibility but not used in this class.
 *
 * Sub-tasks in taskMaps are not registered as transaction state callbacks, so this task
 * must propagate its final state to them: commit success and reconcile-found-committed call
 * propagateCommitStateToSubTasks (COMMITED, or FINISHED when the txn is visible), and abort
 * paths call cancelCoordinatorOnly (CANCELLED). Display outlets (information_schema.loads,
 * SHOW STREAM LOAD) delegate to sub-tasks and rely on this propagation.
 */
public class StreamLoadMultiStmtTask extends AbstractStreamLoadTask {
    private static final Logger LOG = LogManager.getLogger(StreamLoadMultiStmtTask.class);

    /** Initial retry interval (ms) for stream load abort rollback. */
    private static final long ABORT_RETRY_INTERVAL_MS = 5000;
    /** Max retry interval (ms) for stream load abort rollback backoff. */
    private static final long ABORT_RETRY_MAX_INTERVAL_MS = 60000;

    public enum State {
        BEGIN,
        BEFORE_LOAD,
        LOADING,
        PREPARING,
        PREPARED,
        COMMITING,  // Intermediate state: commit in progress, reject cancel during this state
        ABORTING,   // Intermediate state: rollback in progress or pending retry, non-final
        COMMITED,
        CANCELLED,
        FINISHED
    }

    @SerializedName(value = "id")
    private long id;
    private TUniqueId loadId;
    @SerializedName("loadIdHi")
    private long loadIdHi;
    @SerializedName("loadIdLo")
    private long loadIdLo;
    @SerializedName(value = "label")
    private String label;
    @SerializedName(value = "dbId")
    private long dbId;
    @SerializedName(value = "dbName")
    private String dbName;
    @SerializedName(value = "txnId")
    private long txnId;
    @SerializedName(value = "createTimeMs")
    private long createTimeMs;
    @SerializedName(value = "state")
    private State state;
    @SerializedName(value = "warehouseId")
    private long warehouseId;
    @SerializedName(value = "computeResource")
    private ComputeResource computeResource = WarehouseManager.DEFAULT_RESOURCE;

    @SerializedName(value = "type")
    private StreamLoadTask.Type type = StreamLoadTask.Type.MULTI_STATEMENT_STREAM_LOAD;

    private ConnectContext context = new ConnectContext();
    @SerializedName(value = "taskMaps")
    private Map<String, StreamLoadTask> taskMaps = new ConcurrentHashMap<>();
    private ReentrantReadWriteLock lock;
    @SerializedName(value = "timeoutMs")
    private long timeoutMs;
    @SerializedName(value = "user")
    private String user = "";
    @SerializedName(value = "clientIp")
    private String clientIp = "";
    @SerializedName(value = "endTimeMs")
    private long endTimeMs = -1;

    private String errorMsg = "";
    private int channelNum = 0;
    private List<Object> channels = Lists.newArrayList();

    @SerializedName(value = "abortRetryCount")
    private int abortRetryCount = 0;
    @SerializedName(value = "nextAbortRetryTimeMs")
    private long nextAbortRetryTimeMs = 0;
    @SerializedName(value = "abortReason")
    private String abortReason = "";
    private String lastAbortErrorMsg = "";
    // Set right before commitStmt runs. Whatever its outcome, commitStmt clears the explicit transaction
    // state and resets the context's txnId, so rollbackStmt can no longer reach the transaction (it takes
    // its "not after begin" branch and does nothing): from then on the rollback aborts the transaction in
    // the transaction manager, where it is registered since the first load, and reconciles against it.
    private volatile boolean explicitTxnStateCleared = false;

    public StreamLoadMultiStmtTask(long id, Database db, String label, String user, String clientIp,
                          long timeoutMs, long createTimeMs, ComputeResource computeResource) {
        this.id = id;
        this.dbId = db.getId();
        this.dbName = db.getFullName();
        this.label = label;
        this.user = user;
        this.clientIp = clientIp;
        this.timeoutMs = timeoutMs;
        this.createTimeMs = createTimeMs;
        this.computeResource = computeResource;
        this.warehouseId = computeResource.getWarehouseId();
        this.state = State.BEGIN;
        this.type = StreamLoadTask.Type.MULTI_STATEMENT_STREAM_LOAD;
        this.loadId = UUIDUtil.genTUniqueId();
        init();
    }

    private void writeLock() {
        lock.writeLock().lock();
    }

    private void writeUnlock() {
        lock.writeLock().unlock();
    }

    public void init() {
        this.lock = new ReentrantReadWriteLock(true);
    }

    /**
     * Transition state to ABORTING and record the reason.
     * Caller MUST hold writeLock.
     */
    private void transitionToAborting(String reason) {
        this.state = State.ABORTING;
        this.abortReason = reason;
        this.abortRetryCount = 0;
        this.nextAbortRetryTimeMs = 0;
        this.lastAbortErrorMsg = "";
    }

    /**
     * Attempt to rollback the transaction right now.
     * If rollback succeeds, transitions state from ABORTING to CANCELLED.
     * If rollback fails, stays in ABORTING with retry info updated.
     * Also cancels sub-task coordinators on success.
     *
     * @return true if transaction has reached final state (CANCELLED or COMMITED)
     */
    private boolean tryRollbackNow() {
        if (txnId == 0 || context == null) {
            writeLock();
            try {
                this.state = State.CANCELLED;
                this.endTimeMs = System.currentTimeMillis();
            } finally {
                writeUnlock();
            }
            return true;
        }

        boolean rollbackSuccess = false;
        try {
            if (explicitTxnStateCleared) {
                abortTxnInTxnManager();
            } else {
                TransactionStmtExecutor.rollbackStmt(context, new RollbackStmt(NodePosition.ZERO));
            }
            rollbackSuccess = true;
        } catch (Exception e) {
            this.lastAbortErrorMsg = e.getMessage();
            LOG.warn("Failed to rollback transaction, label: {}, txnId: {}, reason: {}, " +
                    "retryCount: {}", label, txnId, abortReason, abortRetryCount, e);
        }

        if (!rollbackSuccess) {
            rollbackSuccess = reconcileWithTxnManager();
        }

        if (rollbackSuccess) {
            for (StreamLoadTask task : taskMaps.values()) {
                task.cancelCoordinatorOnly(abortReason);
            }
            writeLock();
            try {
                if (this.state != State.COMMITED) {
                    this.state = State.CANCELLED;
                }
                this.endTimeMs = System.currentTimeMillis();
            } finally {
                writeUnlock();
            }
            LOG.info("Transaction rollback succeeded, label: {}, txnId: {}, reason: {}, " +
                    "retryCount: {}", label, txnId, abortReason, abortRetryCount);
            return true;
        }

        writeLock();
        try {
            this.abortRetryCount++;
            long backoffMs = Math.min(
                    ABORT_RETRY_INTERVAL_MS * (1L << Math.min(abortRetryCount, 10)),
                    ABORT_RETRY_MAX_INTERVAL_MS);
            this.nextAbortRetryTimeMs = System.currentTimeMillis() + backoffMs;
        } finally {
            writeUnlock();
        }
        return false;
    }

    /**
     * Abort the transaction in the transaction manager once commitStmt has cleared the explicit
     * transaction state (see explicitTxnStateCleared). Without this the transaction, registered since
     * the first load, would stay PREPARE or PREPARED until the transaction timeout, holding its tables
     * against schema changes. The sub-tasks' tablets are passed along, as rollbackStmt passes those of
     * the explicit state's items, so the abort can clean up the data the loads wrote. A transaction
     * that is already final or committed makes the abort throw; reconcileWithTxnManager then reads its
     * status.
     */
    private void abortTxnInTxnManager() throws StarRocksException {
        List<TabletCommitInfo> commitInfos = Lists.newArrayList();
        List<TabletFailInfo> failInfos = Lists.newArrayList();
        for (StreamLoadTask task : taskMaps.values()) {
            ExplicitTxnState.ExplicitTxnStateItem item = task.getTxnStateItem();
            if (item.getTabletCommitInfos() != null) {
                commitInfos.addAll(item.getTabletCommitInfos());
            }
            if (item.getTabletFailInfos() != null) {
                failInfos.addAll(item.getTabletFailInfos());
            }
        }
        GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().abortTransaction(
                dbId, txnId, abortReason, commitInfos, failInfos, null);
    }

    /**
     * Check the actual transaction status in the transaction manager to handle cases
     * where rollbackStmt fails but the transaction has already reached a final state.
     *
     * @return true if the transaction is confirmed to be in a final state
     */
    private boolean reconcileWithTxnManager() {
        try {
            GlobalTransactionMgr txnMgr =
                    GlobalStateMgr.getCurrentState().getGlobalTransactionMgr();
            TransactionState txnState;
            if (explicitTxnStateCleared) {
                // The explicit state is gone whatever happened to the transaction, so only the
                // transaction manager can tell whether it is still running.
                txnState = txnMgr.getTransactionState(dbId, txnId);
                if (txnState == null) {
                    LOG.info("Transaction not found in transaction manager, txnId: {}, label: {}, " +
                            "treating as aborted", txnId, label);
                    return true;
                }
            } else {
                ExplicitTxnState explicitState = txnMgr.getExplicitTxnState(txnId);
                if (explicitState == null) {
                    LOG.info("ExplicitTxnState already cleared for txnId: {}, label: {}, " +
                            "treating as aborted", txnId, label);
                    return true;
                }
                txnState = explicitState.getTransactionState();
            }
            if (txnState != null) {
                TransactionStatus status = txnState.getTransactionStatus();
                if (status == TransactionStatus.ABORTED || status == TransactionStatus.VISIBLE
                        || status == TransactionStatus.COMMITTED) {
                    LOG.info("Transaction already in final status {}, label: {}, txnId: {}",
                            status, label, txnId);
                    if (status == TransactionStatus.VISIBLE
                            || status == TransactionStatus.COMMITTED) {
                        writeLock();
                        try {
                            this.state = State.COMMITED;
                            this.endTimeMs = System.currentTimeMillis();
                        } finally {
                            writeUnlock();
                        }
                        // Mark sub-tasks committed before tryRollbackNow invokes
                        // cancelCoordinatorOnly on them; otherwise a committed
                        // transaction would display CANCELLED sub-tasks.
                        propagateCommitStateToSubTasks(status == TransactionStatus.VISIBLE);
                    }
                    return true;
                }
            }
        } catch (Exception e) {
            LOG.warn("Failed to reconcile transaction status, label: {}, txnId: {}",
                    label, txnId, e);
        }
        return false;
    }

    /**
     * Called by background cleanup thread to retry abort for tasks stuck in ABORTING state.
     *
     * @param currentMs current time in milliseconds
     * @return true if task is no longer in ABORTING state (either CANCELLED or reconciled)
     */
    public boolean retryAbortIfNeeded(long currentMs) {
        if (this.state != State.ABORTING) {
            return true;
        }
        if (currentMs < this.nextAbortRetryTimeMs) {
            return false;
        }
        LOG.info("Background retry abort for label: {}, txnId: {}, retryCount: {}, reason: {}",
                label, txnId, abortRetryCount, abortReason);
        return tryRollbackNow();
    }

    @Override
    public void beginTxnFromFrontend(TransactionResult resp) {
        beginTxn(resp);
    }

    @Override
    public long getCurrentWarehouseId() {
        return warehouseId;
    }

    @Override
    public void beginTxnFromFrontend(int channelId, int channelNum, TransactionResult resp) {
        beginTxn(resp);
    }

    @Override
    public void beginTxnFromBackend(TUniqueId requestId, String clientIp, long backendId, TUniqueId processUid,
                                    TransactionResult resp) {
    }

    public void beginTxn(TransactionResult resp) {
        // Check if task already committed or finished - return LABEL_ALREADY_EXISTS like basic transaction
        if (this.state == State.COMMITED || this.state == State.FINISHED) {
            resp.status = ActionStatus.LABEL_ALREADY_EXISTS;
            resp.msg = String.format("Label [%s] has already been used.", label);
            resp.addResultEntry("ExistingJobStatus", state.name());
            return;
        }

        // Check if transaction already started (Double Begin) - return LABEL_ALREADY_EXISTS like basic transaction
        if (this.txnId != 0) {
            resp.status = ActionStatus.LABEL_ALREADY_EXISTS;
            resp.msg = String.format("Transaction already started with label [%s], txnId: %d", label, txnId);
            resp.addResultEntry("ExistingJobStatus", state.name());
            resp.addResultEntry("TxnId", txnId);
            return;
        }

        // Ensure a non-empty label is generated in TransactionStmtExecutor.beginStmt
        // by providing a valid executionId. Use the pre-generated loadId as executionId.
        if (context.getExecutionId() == null) {
            context.setExecutionId(loadId);
        }
        // Bind the context to the task's warehouse and compute resource before the transaction is
        // created: TransactionStmtExecutor.beginStmt stores context.getCurrentComputeResource() in
        // the TransactionState, and createPartition, updateImmutablePartition and publish derive
        // tablet locations and nodes from it. In shared-data mode getCurrentComputeResource() never
        // returns null: it acquires a resource from the context's warehouse (the default one for
        // this private context) and re-acquires whenever the resource's warehouse differs from the
        // context's, so a null check left the transaction on the default warehouse while the load's
        // coordinator runs on the task's warehouse.
        if (RunMode.isSharedDataMode()) {
            context.setCurrentWarehouseId(computeResource.getWarehouseId());
        }
        context.setCurrentComputeResource(computeResource);
        // The transaction's timeout is the task's (the HTTP "timeout" header), as for a classic
        // stream load: TransactionStmtExecutor.beginStmt takes it from context.getExecTimeout(),
        // i.e. the session's query_timeout, and the transaction is visible to the transaction
        // timeout checker from the first load. commitStmt's lock and publish waits follow the
        // same value. Set it after the warehouse binding, which replaces the session variables.
        context.getSessionVariable().setQueryTimeoutS((int) Math.max(1L, timeoutMs / 1000L));

        TransactionStmtExecutor.beginStmt(context, new BeginStmt(NodePosition.ZERO),
                TransactionState.LoadJobSourceType.MULTI_STATEMENT_STREAMING, label);
        this.txnId = context.getTxnId();
        LOG.info("start transaction id {}", txnId);
    }

    @Override
    public void waitCoordFinishAndPrepareTxn(long preparedTimeoutMs, TransactionResult resp) {
        // Prepare all sub-tasks
        for (StreamLoadTask task : taskMaps.values()) {
            task.waitCoordFinishAndPrepareTxn(preparedTimeoutMs, resp);
            if (!resp.stateOK()) {
                return;
            }
        }
    }

    @Override
    public void commitTxn(HttpHeaders headers, TransactionResult resp) throws StarRocksException {
        // Phase 1: Check state and mark as COMMITING (with lock)
        writeLock();
        try {
            if (this.state == State.COMMITED || this.state == State.FINISHED) {
                resp.setOKMsg(String.format("Transaction %d has already committed, label is %s", txnId, label));
                resp.addResultEntry("Label", label);
                resp.addResultEntry("TxnId", txnId);
                return;
            }
            if (this.state == State.CANCELLED) {
                resp.setErrorMsg(String.format("Can not commit CANCELLED transaction %d, label is %s", txnId, label));
                return;
            }
            if (this.state == State.ABORTING) {
                resp.setErrorMsg(String.format("Transaction %d is aborting (reason: %s), label is %s",
                        txnId, abortReason, label));
                return;
            }
            if (this.state == State.COMMITING) {
                resp.setErrorMsg(String.format("Transaction %d is already committing, label is %s", txnId, label));
                return;
            }
            this.state = State.COMMITING;
        } finally {
            writeUnlock();
        }

        // Phase 2: Execute time-consuming operations (without lock)
        boolean success = false;
        String commitErrorMsg = null;
        boolean commitStmtFailed = false;
        try {
            LOG.info("commit {} sub tasks", taskMaps.size());
            // Fire every table's channel first. prepareChannel only dispatches the
            // coordinator (Coordinator.exec() is non-blocking); issuing them up front lets
            // the per-table flushes overlap on the BEs instead of running one-at-a-time. The
            // blocking join happens below in waitCoordFinish, so splitting the fire and the
            // wait bounds total commit latency by the slowest table rather than the sum. New
            // loads are rejected once the task is COMMITING, so taskMaps is stable across the
            // two iterations below.
            List<StreamLoadTask> dispatched = Lists.newArrayList();
            for (StreamLoadTask task : taskMaps.values()) {
                task.prepareChannel(0, task.getTableName(), headers, resp);
                if (!resp.stateOK()) {
                    commitErrorMsg = tableLoadErrorMsg(task, resp.msg);
                    resp.setErrorMsg(commitErrorMsg);
                    break;
                }
                dispatched.add(task);
            }
            // Wait for every dispatched coordinator and add its result to the transaction.
            // Run this even when a prepare failed above: the loads already dispatched must be
            // added via loadData so the rollback path aborts them with their tablet infos --
            // otherwise the explicit transaction would carry no items and rollbackStmt would
            // take its empty-item branch, skipping abortTransaction. A per-task result keeps
            // an earlier prepare failure from poisoning the wait check below.
            for (StreamLoadTask task : dispatched) {
                if (task.checkNeedPrepareTxn()) {
                    TransactionResult waitResp = new TransactionResult();
                    task.waitCoordFinish(waitResp);
                    if (!waitResp.stateOK()) {
                        if (commitErrorMsg == null) {
                            commitErrorMsg = tableLoadErrorMsg(task, waitResp.msg);
                            resp.setErrorMsg(commitErrorMsg);
                        }
                        // waitCoordFinish already aborted the shared transaction on failure
                        // (cancelTask -> abortTransaction). Stop draining: calling loadData for
                        // a later table after the transaction is aborted would add it to an
                        // already-aborted transaction. The remaining dispatched coordinators are
                        // cancelled by the rollback path (tryRollbackNow -> cancelCoordinatorOnly).
                        break;
                    }
                }
                TransactionStmtExecutor.loadData(dbId, task.getTable().getId(), task.getTxnStateItem(), context);
            }
            if (commitErrorMsg != null) {
                return;
            }
            explicitTxnStateCleared = true;
            String commitStmtError = executeCommitStmt();
            if (commitStmtError == null) {
                success = true;
            } else if (isTxnCommittedInTxnManager()) {
                // commitStmt failed after the transaction was committed: its data is or becomes
                // visible. Reporting a failure would make the client load the data again, and the
                // rollback would mark the task CANCELLED while the transaction is VISIBLE.
                LOG.warn("Commit reported an error but transaction {} is committed, label: {}, error: {}",
                        txnId, label, commitStmtError);
                success = true;
            } else {
                // commitStmt reports a failed commit through the context state instead of throwing.
                // The response is set below, once the rollback has settled the outcome.
                commitErrorMsg = commitStmtError;
                commitStmtFailed = true;
            }
        } catch (Exception e) {
            commitErrorMsg = e.getMessage();
            throw e;
        } finally {
            if (success) {
                writeLock();
                try {
                    this.state = State.COMMITED;
                    this.endTimeMs = System.currentTimeMillis();
                } finally {
                    writeUnlock();
                }
                propagateCommitStateToSubTasks();
            } else {
                this.errorMsg = commitErrorMsg != null ? commitErrorMsg : "commit failed";
                LOG.warn("Commit failed for transaction {}, label: {}, error: {}",
                        txnId, label, this.errorMsg);
                writeLock();
                try {
                    transitionToAborting("commit failed: " + this.errorMsg);
                } finally {
                    writeUnlock();
                }
                tryRollbackNow();
                // The client must get a failed commit: an OK response makes it treat the transaction
                // as committed. The response follows the outcome the rollback settled: if it found the
                // transaction committed, the task is COMMITED and the response stays OK.
                if (commitStmtFailed && this.state != State.COMMITED) {
                    resp.setErrorMsg(commitErrorMsg);
                }
            }
        }
    }

    // All tables of the transaction share its label, so an error of one table's load must name the table:
    // otherwise the client cannot tell which table failed.
    private static String tableLoadErrorMsg(StreamLoadTask task, String errorMsg) {
        return String.format("Failed to load table %s: %s", task.getTableName(), errorMsg);
    }

    /**
     * Run commitStmt and return its error, or null if it succeeded. commitStmt reports a failed commit
     * through the context state rather than by throwing; an unchecked exception escaping it, possibly
     * thrown after the transaction was committed, is returned the same way, so the caller checks the
     * transaction status in both cases.
     */
    private String executeCommitStmt() {
        String error;
        try {
            TransactionStmtExecutor.commitStmt(context, new CommitStmt(NodePosition.ZERO));
            if (!context.getState().isError()) {
                return null;
            }
            error = context.getState().getErrorMessage();
        } catch (RuntimeException e) {
            LOG.warn("Failed to commit transaction {}, label: {}", txnId, label, e);
            error = e.getMessage();
        }
        return Strings.isNullOrEmpty(error) ? "commit failed" : error;
    }

    private boolean isTxnCommittedInTxnManager() {
        TransactionState txnState = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr()
                .getTransactionState(dbId, txnId);
        if (txnState == null) {
            return false;
        }
        TransactionStatus status = txnState.getTransactionStatus();
        return status == TransactionStatus.COMMITTED || status == TransactionStatus.VISIBLE;
    }

    /**
     * Propagate the committed transaction's final state to all sub-tasks, resolving the
     * actual transaction status to decide between COMMITED and FINISHED.
     * The explicit transaction created by TransactionStmtExecutor.beginStmt carries no
     * callback id, so afterCommitted/afterVisible are never dispatched to this task.
     * All display outlets (information_schema.loads, SHOW STREAM LOAD) delegate to the
     * sub-tasks; without this propagation they would show PREPARING forever for
     * committed transactions.
     */
    private void propagateCommitStateToSubTasks() {
        if (taskMaps.isEmpty()) {
            return;
        }
        boolean visible = false;
        try {
            TransactionState txnState = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr()
                    .getTransactionState(dbId, txnId);
            visible = txnState != null && txnState.getTransactionStatus() == TransactionStatus.VISIBLE;
        } catch (Exception e) {
            LOG.warn("Failed to get transaction status when propagating commit state, label: {}, " +
                    "txnId: {}, treating as committed", label, txnId, e);
        }
        propagateCommitStateToSubTasks(visible);
    }

    /**
     * Propagate the committed transaction's final state to all sub-tasks.
     * Sub-tasks already in an unreversible state are left untouched.
     */
    private void propagateCommitStateToSubTasks(boolean visible) {
        // For FINISHED sub-tasks use the time visibility was observed: convergence via
        // checkNeedRemove may happen long after the parent's commit endTimeMs, and the
        // single-table afterVisible path also stamps the observation time. COMMITED
        // sub-tasks keep the commit completion time.
        long finishTimeMs = !visible && this.endTimeMs != -1 ? this.endTimeMs : System.currentTimeMillis();
        for (StreamLoadTask task : taskMaps.values()) {
            task.markCommittedByParent(visible, finishTimeMs);
        }
    }

    @Override
    public void manualCancelTask(TransactionResult resp) throws StarRocksException {
        writeLock();
        try {
            if (this.state == State.COMMITED || this.state == State.FINISHED) {
                resp.setErrorMsg(String.format("Can not abort VISIBLE transaction %d, label is %s", txnId, label));
                return;
            }
            if (this.state == State.CANCELLED) {
                resp.setOKMsg(String.format("Transaction %d has already aborted, label is %s", txnId, label));
                resp.addResultEntry("Label", label);
                resp.addResultEntry("TxnId", txnId);
                return;
            }
            if (this.state == State.COMMITING) {
                resp.setErrorMsg(String.format("Can not abort transaction %d during committing, label is %s",
                        txnId, label));
                return;
            }
            if (this.state == State.ABORTING) {
                resp.setOKMsg(String.format("Transaction %d abort is already in progress, label is %s. " +
                        "Background retry will continue.", txnId, label));
                return;
            }
            transitionToAborting("manual abort");
        } finally {
            writeUnlock();
        }

        if (tryRollbackNow()) {
            resp.setOKMsg("stream load " + label + " abort");
        } else {
            resp.setOKMsg(String.format("stream load %s abort initiated, rollback pending " +
                    "(background retry will continue), label is %s, txnId is %d", label, label, txnId));
        }
    }

    @Override
    public boolean checkNeedRemove(long currentMs, boolean isForce) {
        if (this.state == State.ABORTING) {
            return false;
        }

        if (isFinalState()) {
            if (endTimeMs == -1) {
                endTimeMs = currentMs;
            }
            // Opportunistically converge sub-task display state: no transaction callback
            // ever fires for multi-statement transactions, so a sub-task left COMMITED
            // (commit returned before publish finished) or missed by a racing load is
            // upgraded here once the transaction becomes visible.
            if (this.state == State.COMMITED
                    && taskMaps.values().stream().anyMatch(task -> !task.isFinalState())) {
                propagateCommitStateToSubTasks();
            }
            return isForce || ((currentMs - endTimeMs) > Config.stream_load_task_keep_max_second * 1000L);
        }

        if (isTimeout(currentMs)) {
            cancelOnTimeout();
            return false;
        }

        return false;
    }

    public boolean isAborting() {
        return this.state == State.ABORTING;
    }

    /**
     * Check if the task has exceeded its timeout period.
     * Timeout is calculated from createTimeMs (when BEGIN was called).
     */
    public boolean isTimeout(long currentMs) {
        if (isFinalState() || this.state == State.ABORTING) {
            return false;
        }
        return currentMs - createTimeMs > timeoutMs;
    }

    public void cancelOnTimeout() {
        writeLock();
        try {
            if (isFinalState() || this.state == State.COMMITING || this.state == State.ABORTING) {
                return;
            }
            LOG.info("Cancel multi-statement stream load task due to timeout, label: {}, txnId: {}, " +
                    "createTimeMs: {}, timeoutMs: {}", label, txnId, createTimeMs, timeoutMs);
            this.errorMsg = "transaction timeout after " + timeoutMs + "ms";
            transitionToAborting("timeout");
        } finally {
            writeUnlock();
        }

        tryRollbackNow();
    }

    public void cancelOnException(String errorMessage) {
        writeLock();
        try {
            if (isFinalState() || this.state == State.COMMITING || this.state == State.ABORTING) {
                return;
            }
            LOG.warn("Multi-statement stream load task cancelled due to exception, label: {}, txnId: {}, " +
                    "error: {}. Transaction auto-aborted (consistent with basic transaction behavior).",
                    label, txnId, errorMessage);
            this.errorMsg = errorMessage;
            transitionToAborting("LOAD exception: " + errorMessage);
        } finally {
            writeUnlock();
        }

        tryRollbackNow();
    }

    @Override
    public boolean checkNeedPrepareTxn() {
        return taskMaps.values().stream().allMatch(task -> task.checkNeedPrepareTxn());
    }

    @Override
    public boolean isDurableLoadState() {
        return state == State.PREPARED || state == State.CANCELLED || state == State.COMMITED
                || state == State.FINISHED || state == State.ABORTING;
    }

    @Override
    public long endTimeMs() {
        return endTimeMs;
    }

    @Override
    public long createTimeMs() {
        return createTimeMs;
    }

    @Override
    public List<List<String>> getShowInfo() {
        List<List<String>> result = Lists.newArrayList();
        for (StreamLoadTask task : taskMaps.values()) {
            result.addAll(task.getShowInfo());
        }
        return result;
    }

    @Override
    public List<List<String>> getShowBriefInfo() {
        List<List<String>> result = Lists.newArrayList();
        for (StreamLoadTask task : taskMaps.values()) {
            result.addAll(task.getShowBriefInfo());
        }
        return result;
    }

    // Implement abstract methods from parent class
    @Override
    public long getId() {
        return id;
    }

    @Override
    public String getLabel() {
        return label;
    }

    @Override
    public long getDBId() {
        return dbId;
    }

    @Override
    public String getUser() {
        return user;
    }

    @Override
    public Long getLoadStartTimeMs() {
        return null;
    }

    @Override
    public String getDBName() {
        return dbName;
    }

    @Override
    public long getTxnId() {
        return txnId;
    }

    @Override
    public String getStateName() {
        return state.name();
    }

    @Override
    public boolean isFinal() {
        return isFinalState();
    }

    @Override
    public boolean isFinalState() {
        if (this.state == State.CANCELLED || this.state == State.COMMITED || this.state == State.FINISHED) {
            return true;
        }
        // ABORTING is NOT a final state - rollback is pending
        return false;
    }

    @Override
    public List<TLoadInfo> toThrift() {
        // loop taskMaps
        List<TLoadInfo> result = Lists.newArrayList();
        for (StreamLoadTask task : taskMaps.values()) {
            result.addAll(task.toThrift());
        }
        return result;
    }

    @Override
    public List<TStreamLoadInfo> toStreamLoadThrift() {
        // loop taskMaps
        List<TStreamLoadInfo> result = Lists.newArrayList();
        for (StreamLoadTask task : taskMaps.values()) {
            result.addAll(task.toStreamLoadThrift());
        }
        return result;
    }

    @Override
    public void gsonPostProcess() throws IOException {
        loadId = new TUniqueId(loadIdHi, loadIdLo);
        init();
    }

    @Override
    public void gsonPreProcess() throws IOException {
        loadIdHi = loadId.getHi();
        loadIdLo = loadId.getLo();
    }

    /**
     * Check whether the task can accept load requests in its current state, filling
     * resp with the rejection reason otherwise. Reads {@code state} without the lock
     * when used as a fast-fail pre-check; the sub-task creation path in tryLoad
     * re-runs it under the write lock to serialize against commitTxn's
     * COMMITING/COMMITED transitions.
     */
    private boolean checkLoadAllowed(TransactionResult resp) {
        if (this.state == State.CANCELLED) {
            resp.setErrorMsg(String.format("stream load task %s has already been cancelled: %s", label, errorMsg));
            return false;
        }
        if (this.state == State.ABORTING) {
            resp.setErrorMsg(String.format("stream load task %s is aborting: %s", label, abortReason));
            return false;
        }
        if (this.state == State.COMMITED || this.state == State.FINISHED) {
            resp.setErrorMsg(String.format("stream load task %s has already been %s", label, state.name().toLowerCase()));
            return false;
        }
        if (this.state == State.COMMITING) {
            // Reject new loads while the commit is in progress: a sub-task created here
            // would neither be included in the committing transaction nor be reached by
            // propagateCommitStateToSubTasks, leaving it displayed as PREPARING forever.
            resp.setErrorMsg(String.format("stream load task %s is committing, can not accept new loads", label));
            return false;
        }
        return true;
    }

    @Override
    public TNetworkAddress tryLoad(int channelId, String tableName, TransactionResult resp) throws StarRocksException {
        if (!checkLoadAllowed(resp)) {
            return null;
        }

        // For multi-statement tasks, delegate to specific table task if exists
        StreamLoadTask task = taskMaps.get(tableName);
        if (task == null) {
            // Resolve metadata outside the lock to keep the critical section small.
            Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
            if (db == null) {
                throw new MetaNotFoundException("Database " + dbId + "has been deleted");
            }
            OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(dbName, tableName);
            if (table == null) {
                throw new MetaNotFoundException("Failed to find table " + tableName + " in db " + dbName);
            }
            long id = GlobalStateMgr.getCurrentState().getNextId();
            StreamLoadTask newTask =
                    new StreamLoadTask(id, db, table, label, user, clientIp, timeoutMs, 1, 0, createTimeMs, computeResource);
            // Registering a new sub-task must be serialized with commitTxn's COMMITING
            // transition (taken under the same write lock): otherwise a load racing with
            // commit could add a sub-task that neither joins the committing transaction
            // nor is reached by propagateCommitStateToSubTasks.
            writeLock();
            try {
                if (!checkLoadAllowed(resp)) {
                    return null;
                }
                task = taskMaps.get(table.getName());
                if (task == null) {
                    // Register the transaction with DatabaseTransactionMgr and add this table to it
                    // before the sub-task exists, as the INSERT path of an explicit transaction does
                    // before it executes. The BE looks the transaction up there while it writes
                    // (createPartition for automatic partitioning, updateImmutablePartition for
                    // automatic bucketing); a transaction that only reaches DatabaseTransactionMgr at
                    // commit fails those lookups with "txn %d not exist". It also lets a failed
                    // sub-task abort the shared transaction (StreamLoadTask.cancelTask). If this
                    // throws, nothing is added to taskMaps and executeLoadTask aborts the transaction.
                    TransactionStmtExecutor.activateTable(dbId, table.getId(), context);
                    task = newTask;
                    taskMaps.put(table.getName(), task);
                    boolean isFirstSubTask = taskMaps.size() == 1;
                    LOG.info("Add stream load task {}", task.getShowInfo());
                    task.tryBegin(0, 1, txnId);
                    if (isFirstSubTask) {
                        decideCombinedTxnLogFromFirstTable(table);
                    }
                }
            } finally {
                writeUnlock();
            }
        }
        return task.tryLoad(0, tableName, resp);
    }

    // The first table to join the multi-statement stream load decides, once and for all, whether
    // the transaction aggregates its txn logs (combined txn log). A file_bundling lake table already
    // writes one bundled data file plus one aggregated metadata file per partition version, so it
    // also aggregates its per-tablet txn logs into a single file per partition, matching the
    // single-table load path where DatabaseTransactionMgr sets
    // useCombinedTxnLog = combinedTxnLog || fileBundling.
    //
    // The decision is frozen after the first table because the transaction carries a single
    // useCombinedTxnLog flag that every sub-task's sink and the publish path use uniformly. A
    // multi-statement transaction is created (beginStmt) before any target table is known, and each
    // sub-task's sink is planned during its own load; flipping the flag once a later table joins
    // would make publish look for combined logs an earlier sub-task never wrote (or per-tablet logs
    // a later sub-task did not write), wedging publish. So a later file_bundling table does not turn
    // aggregation on if the first table did not, and a later non-file_bundling table keeps writing
    // combined logs if the first table did -- both are correct, only the file count differs.
    private void decideCombinedTxnLogFromFirstTable(OlapTable table) {
        if (!table.isFileBundling()) {
            return;
        }
        ExplicitTxnState explicitTxnState =
                GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().getExplicitTxnState(txnId);
        if (explicitTxnState == null || explicitTxnState.getTransactionState() == null) {
            return;
        }
        explicitTxnState.getTransactionState().setUseCombinedTxnLog(true);
    }

    @Override
    public TNetworkAddress executeTask(int channelId, String tableName, HttpHeaders headers, TransactionResult resp) {
        if (!checkLoadAllowed(resp)) {
            return null;
        }

        // For multi-statement tasks, delegate to specific table task if exists
        StreamLoadTask task = taskMaps.get(tableName);
        if (task != null) {
            return task.executeTask(0, tableName, headers, resp);
        }
        // For multi-statement tasks, we don't strictly validate table names
        // as they can handle multiple tables dynamically
        resp.setErrorMsg("Table " + tableName + " not found in multi-statement task or not initialized yet");
        return null;
    }

    @Override
    public void prepareChannel(int channelId, String tableName, HttpHeaders headers, TransactionResult resp) {
        // For multi-statement tasks, delegate to specific table task if exists
        StreamLoadTask task = taskMaps.get(tableName);
        if (task != null) {
            task.prepareChannel(0, tableName, headers, resp);
        } else {
            // For multi-statement tasks, we don't strictly validate table names
            // as they can handle multiple tables dynamically
            resp.setErrorMsg("Table " + tableName + " not found in multi-statement task or not initialized yet");
        }
    }

    @Override
    public void cancelAfterRestart() {
        for (StreamLoadTask task : taskMaps.values()) {
            task.cancelAfterRestart();
        }
        this.errorMsg = "cancelled after FE restart";
        if (txnId != 0) {
            transitionToAborting("recover after FE restart");
            tryRollbackNow();
        } else {
            this.state = State.CANCELLED;
            this.endTimeMs = System.currentTimeMillis();
        }
    }

    @Override
    public long getFinishTimestampMs() {
        // loop taskMaps get max finish timestamp
        return taskMaps.values().stream()
                .mapToLong(StreamLoadTask::getFinishTimestampMs)
                .max()
                .orElse(-1L);
    }

    @Override
    public String getStringByType() {
        return "MULTI_STATEMENT_STREAM_LOAD";
    }

    @Override
    public String getTableName() {
        // loop taskMaps and get table names
        return String.join(",", taskMaps.keySet());
    }

    @Override
    public void beforePrepared(TransactionState txnState) throws TransactionException {
        for (StreamLoadTask task : taskMaps.values()) {
            task.beforePrepared(txnState);
        }
    }

    @Override
    public void afterPrepared(TransactionState txnState) throws StarRocksException {
        for (StreamLoadTask task : taskMaps.values()) {
            task.afterPrepared(txnState);
        }
    }

    @Override
    public void replayOnPrepared(TransactionState txnState) {
        for (StreamLoadTask task : taskMaps.values()) {
            task.replayOnPrepared(txnState);
        }
    }

    @Override
    public void beforeCommitted(TransactionState txnState) throws TransactionException {
        for (StreamLoadTask task : taskMaps.values()) {
            task.beforeCommitted(txnState);
        }
    }

    @Override
    public void afterCommitted(TransactionState txnState) throws StarRocksException {
        for (StreamLoadTask task : taskMaps.values()) {
            task.afterCommitted(txnState);
        }
    }

    @Override
    public void replayOnCommitted(TransactionState txnState) {
        for (StreamLoadTask task : taskMaps.values()) {
            task.replayOnCommitted(txnState);
        }
    }

    @Override
    public void afterAborted(TransactionState txnState, String txnStatusChangeReason)
            throws StarRocksException {
        for (StreamLoadTask task : taskMaps.values()) {
            task.afterAborted(txnState, txnStatusChangeReason);
        }
    }

    @Override
    public void replayOnAborted(TransactionState txnState) {
        for (StreamLoadTask task : taskMaps.values()) {
            task.replayOnAborted(txnState);
        }
    }

    @Override
    public void afterVisible(TransactionState txnState) {
        for (StreamLoadTask task : taskMaps.values()) {
            task.afterVisible(txnState);
        }
    }

    @Override
    public void replayOnVisible(TransactionState txnState) {
        for (StreamLoadTask task : taskMaps.values()) {
            task.replayOnVisible(txnState);
        }
    }

    public Collection<StreamLoadTask> getTasks() {
        return taskMaps.values();
    }

    public StreamLoadMultiStmtTaskPB toProto() {
        StreamLoadMultiStmtTaskPB.Builder builder = StreamLoadMultiStmtTaskPB.newBuilder();
        builder.setId(id);
        if (loadId != null) {
            builder.setLoadIdHi(loadId.getHi());
            builder.setLoadIdLo(loadId.getLo());
        } else {
            builder.setLoadIdHi(loadIdHi);
            builder.setLoadIdLo(loadIdLo);
        }
        if (label != null) {
            builder.setLabel(label);
        }
        builder.setDbId(dbId);
        if (dbName != null) {
            builder.setDbName(dbName);
        }
        builder.setTxnId(txnId);
        builder.setCreateTimeMs(createTimeMs);
        if (state != null) {
            builder.setState(ProtoEnums.toProto(state, StreamLoadMultiStmtTaskPB.State.class, "STATE_"));
        }
        builder.setWarehouseId(warehouseId);
        if (computeResource != null) {
            builder.setComputeResource(computeResource.toProto());
        }
        if (type != null) {
            builder.setType(ProtoEnums.toProto(type, StreamLoadMultiStmtTaskPB.Type.class, "TYPE_"));
        }
        builder.setTimeoutMs(timeoutMs);
        if (user != null) {
            builder.setUser(user);
        }
        if (clientIp != null) {
            builder.setClientIp(clientIp);
        }
        builder.setEndTimeMs(endTimeMs);
        builder.setAbortRetryCount(abortRetryCount);
        builder.setNextAbortRetryTimeMs(nextAbortRetryTimeMs);
        if (abortReason != null) {
            builder.setAbortReason(abortReason);
        }
        if (taskMaps != null) {
            StreamLoadTaskMapPB.Builder tasks = StreamLoadTaskMapPB.newBuilder();
            ProtoMaps.forEachNonNull(taskMaps, (name, task) -> tasks.putValues(name, task.toProto()));
            builder.setTaskMaps(tasks);
        }
        return builder.build();
    }

    public static StreamLoadMultiStmtTask fromProto(StreamLoadMultiStmtTaskPB pb) {
        Preconditions.checkArgument(!pb.getLabel().isEmpty() && pb.hasState(),
                "Missing label or state for multi-statement stream load task %s", pb.getId());
        return new StreamLoadMultiStmtTask(pb);
    }

    private StreamLoadMultiStmtTask(StreamLoadMultiStmtTaskPB pb) {
        // Match v2 recovery: no session is restored for rollback, and no runtime error is persisted.
        context = null;
        errorMsg = null;
        this.id = pb.getId();
        this.loadIdHi = pb.getLoadIdHi();
        this.loadIdLo = pb.getLoadIdLo();
        if (pb.hasLabel()) {
            this.label = pb.getLabel();
        }
        this.dbId = pb.getDbId();
        if (pb.hasDbName()) {
            this.dbName = pb.getDbName();
        }
        if (pb.hasTxnId()) {
            this.txnId = pb.getTxnId();
        }
        if (pb.hasCreateTimeMs()) {
            this.createTimeMs = pb.getCreateTimeMs();
        }
        if (pb.hasState()) {
            this.state = ProtoEnums.fromProto(pb.getState(), pb.getStateValue(),
                    State.class, "STATE_", State.CANCELLED);
        }
        if (pb.hasWarehouseId()) {
            this.warehouseId = pb.getWarehouseId();
        }
        if (pb.hasComputeResource()) {
            this.computeResource = ComputeResource.fromProto(pb.getComputeResource());
        }
        if (pb.hasType()) {
            this.type = ProtoEnums.fromProto(pb.getType(), pb.getTypeValue(), StreamLoadTask.Type.class, "TYPE_", type);
        }
        if (pb.hasTimeoutMs()) {
            this.timeoutMs = pb.getTimeoutMs();
        }
        if (pb.hasUser()) {
            this.user = pb.getUser();
        }
        if (pb.hasClientIp()) {
            this.clientIp = pb.getClientIp();
        }
        if (pb.hasEndTimeMs()) {
            this.endTimeMs = pb.getEndTimeMs();
        }
        if (pb.hasAbortRetryCount()) {
            this.abortRetryCount = pb.getAbortRetryCount();
        }
        if (pb.hasNextAbortRetryTimeMs()) {
            this.nextAbortRetryTimeMs = pb.getNextAbortRetryTimeMs();
        }
        if (pb.hasAbortReason()) {
            this.abortReason = pb.getAbortReason();
        }
        if (pb.hasTaskMaps()) {
            for (Map.Entry<String, StreamLoadTaskPB> entry : pb.getTaskMaps().getValuesMap().entrySet()) {
                this.taskMaps.put(entry.getKey(), StreamLoadTask.fromProto(entry.getValue()));
            }
        }
        this.loadId = new TUniqueId(loadIdHi, loadIdLo);
        init();
    }
}
