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

package com.starrocks.transaction;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Lists;
import com.google.common.primitives.Ints;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.catalog.TabletInvertedIndex;
import com.starrocks.catalog.TabletMeta;
import com.starrocks.common.Config;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReportException;
import com.starrocks.common.LabelAlreadyUsedException;
import com.starrocks.common.LoadException;
import com.starrocks.common.NoAliveBackendException;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.TimeoutException;
import com.starrocks.common.util.DebugUtil;
import com.starrocks.common.util.LogUtil;
import com.starrocks.common.util.SqlCredentialRedactor;
import com.starrocks.common.util.concurrent.lock.LockTimeoutException;
import com.starrocks.lake.LakeTableHelper;
import com.starrocks.load.EtlJobType;
import com.starrocks.load.loadv2.InsertLoadJob;
import com.starrocks.load.loadv2.InsertLoadTxnCallback;
import com.starrocks.load.loadv2.InsertLoadTxnCallbackFactory;
import com.starrocks.load.loadv2.LoadJob;
import com.starrocks.load.loadv2.LoadMgr;
import com.starrocks.metric.MetricRepo;
import com.starrocks.metric.TableMetricsEntity;
import com.starrocks.metric.TableMetricsRegistry;
import com.starrocks.planner.FileScanNode;
import com.starrocks.planner.OlapScanNode;
import com.starrocks.planner.ScanNode;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.DefaultCoordinator;
import com.starrocks.qe.DmlType;
import com.starrocks.qe.QeProcessorImpl;
import com.starrocks.qe.QueryWarning;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.scheduler.Coordinator;
import com.starrocks.rpc.RpcException;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.service.FrontendOptions;
import com.starrocks.sql.analyzer.AnalyzerUtils;
import com.starrocks.sql.analyzer.FeNameFormat;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.CreateTableAsSelectStmt;
import com.starrocks.sql.ast.DeleteStmt;
import com.starrocks.sql.ast.DmlStmt;
import com.starrocks.sql.ast.InsertStmt;
import com.starrocks.sql.ast.LoadStmt;
import com.starrocks.sql.ast.OriginStatement;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.TableRef;
import com.starrocks.sql.ast.UpdateStmt;
import com.starrocks.sql.ast.txn.BeginStmt;
import com.starrocks.sql.ast.txn.CommitStmt;
import com.starrocks.sql.ast.txn.RollbackStmt;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.task.LoadEtlTask;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.thrift.TLoadJobType;
import com.starrocks.warehouse.cngroup.ComputeResource;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static com.starrocks.common.ErrorCode.ERR_TXN_NOT_EXIST;

public class TransactionStmtExecutor {
    private static final Logger LOG = LogManager.getLogger(TransactionStmtExecutor.class);
    private static final String USER_ROLLBACK_REASON = "rollback transaction by user";

    public static void beginStmt(ConnectContext context, BeginStmt stmt) {
        beginStmt(context, stmt, TransactionState.LoadJobSourceType.INSERT_STREAMING);
    }

    public static void beginStmt(ConnectContext context, BeginStmt stmt,
                                 TransactionState.LoadJobSourceType sourceType) {
        beginStmt(context, stmt, sourceType, null);
    }

    // Overload allowing explicit label override for creating the transaction state.
    // Label priority: 1. stmt.getLabel() 2. labelOverride 3. executionId
    public static void beginStmt(ConnectContext context, BeginStmt stmt,
                                 TransactionState.LoadJobSourceType sourceType,
                                 String labelOverride) {
        GlobalTransactionMgr globalTransactionMgr = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr();
        if (context.getTxnId() != 0) {
            // Repeated begin does not create a new transaction
            ExplicitTxnState explicitTxnState = globalTransactionMgr.getExplicitTxnState(context.getTxnId());
            if (explicitTxnState == null || explicitTxnState.getTransactionState() == null) {
                // Transaction state was lost (e.g., FE leader switch), reset and start fresh
                if (explicitTxnState != null) {
                    // Clear stale explicit transaction state to avoid leaving an orphaned entry
                    globalTransactionMgr.clearExplicitTxnState(context.getTxnId());
                }
                context.setTxnId(0);
            } else {
                String existingLabel = explicitTxnState.getTransactionState().getLabel();
                long transactionId = explicitTxnState.getTransactionState().getTransactionId();

                // If user explicitly specifies a different label, throw an error
                String requestedLabel = stmt.getLabel();
                if (requestedLabel != null && !requestedLabel.isEmpty() && !requestedLabel.equals(existingLabel)) {
                    throw new SemanticException("Transaction already exists with label '" + existingLabel +
                            "', cannot begin with different label '" + requestedLabel + "'");
                }

                context.getState().setOk(0, 0,
                        buildMessage(existingLabel, TransactionStatus.PREPARE, transactionId, -1));
                return;
            }
        }

        // Label priority: 1. stmt.getLabel() 2. labelOverride 3. executionId
        String stmtLabel = stmt.getLabel();
        String label;
        // A user-specified label must be unique in the cluster, align with INSERT statement behavior. The check
        // is deferred to the registration below so that checking and publishing happen atomically.
        boolean checkLabelConflict = false;
        if (stmtLabel != null && !stmtLabel.isEmpty()) {
            FeNameFormat.checkLabel(stmtLabel);
            checkLabelConflict = true;
            label = stmtLabel;
        } else if (labelOverride != null && !labelOverride.isEmpty()) {
            label = labelOverride;
        } else {
            label = DebugUtil.printId(context.getExecutionId());
        }
        TransactionState.TxnCoordinator coordinator = new TransactionState.TxnCoordinator(
                TransactionState.TxnSourceType.FE, FrontendOptions.getLocalHostAddress());
        long timeoutMs = context.getExecTimeout() * 1000L;
        ComputeResource computeResource = context.getCurrentComputeResource();
        boolean combinedTxnLog = LakeTableHelper.supportCombinedTxnLog(sourceType);

        // The id is drawn together with the registration, so that a lake alter job waiting for the explicit
        // transactions that began before its watershed cannot miss this one (see
        // GlobalTransactionMgr#getOldestExplicitTransactionBefore).
        ExplicitTxnState explicitTxnState;
        try {
            explicitTxnState = globalTransactionMgr.beginExplicitTransaction(txnId -> {
                TransactionState state = new TransactionState(txnId, label, null, sourceType, coordinator, timeoutMs);
                state.setPrepareTime(System.currentTimeMillis());
                state.setComputeResource(computeResource);
                state.setUseCombinedTxnLog(combinedTxnLog);
                return state;
            }, checkLabelConflict);
        } catch (LabelAlreadyUsedException e) {
            throw new SemanticException(e.getMessage());
        }
        long transactionId = explicitTxnState.getTransactionState().getTransactionId();

        context.setTxnId(transactionId);
        context.getState().setOk(0, 0,
                buildMessage(label, TransactionStatus.PREPARE, transactionId, -1));
    }

    public static void loadData(Database database,
                                Table targetTable,
                                ExecPlan execPlan,
                                DmlStmt dmlStmt,
                                OriginStatement originStmt,
                                ConnectContext context) {
        Coordinator coordinator = new DefaultCoordinator.Factory().createInsertScheduler(
                context, execPlan.getFragments(), execPlan.getScanNodes(), execPlan.getDescTbl().toThrift(), execPlan);

        GlobalTransactionMgr globalTransactionMgr = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr();
        try {
            TransactionState transactionState = globalTransactionMgr.registerExplicitTransactionState(
                    context.getTxnId(), database.getId());

            Map<TableName, Table> m = AnalyzerUtils.collectAllTable(dmlStmt);
            for (Table table : m.values()) {
                // Cloud Native tables (Lake tables) support multiple DMLs on the same table within a
                // single transaction because their storage layer handles concurrent writes natively.
                // Non-Cloud-Native (OLAP) tables do not support this due to tablet version conflicts.
                if (transactionState.getTableIdList().contains(table.getId()) && !table.isCloudNativeTableOrMaterializedView()) {
                    throw ErrorReportException.report(ErrorCode.ERR_TXN_IMPORT_SAME_TABLE);
                }
            }

            ExplicitTxnState explicitTxnState = globalTransactionMgr.activateExplicitTransactionTable(
                    context.getTxnId(), database.getId(), targetTable.getId());
            // record modified table id in explicit txn state for later SELECT validation
            explicitTxnState.addModifiedTableId(targetTable.getId());

            for (TableName tableName : m.keySet()) {
                if (explicitTxnState.getTableHasExplicitStmt(tableName.getTbl())) {
                    if (dmlStmt instanceof DeleteStmt || dmlStmt instanceof UpdateStmt) {
                        throw ErrorReportException.report(ErrorCode.ERR_EXPLICIT_TXN_NOT_SUPPORT_STMT_ORDER);
                    }
                }
                explicitTxnState.setTableHasExplicitStmt(tableName.getTbl(), true);
            }

            ExplicitTxnState.ExplicitTxnStateItem item =
                    load(database, targetTable, execPlan, dmlStmt, originStmt, context, coordinator);
            explicitTxnState.addTransactionItem(item);

            if (item.getFilteredRows() > 0) {
                // Mirror the autocommit path (StmtExecutor.handleDMLStmt): the OK packet below
                // reports the filtered-row count, so record the matching session warning for
                // SHOW WARNINGS. COMMIT and other no-table statements preserve the diagnostics
                // area (see StmtExecutor.execute), so the warning stays readable both inside the
                // transaction and right after COMMIT, until the next data statement.
                context.addWarning(QueryWarning.filteredRowsWarning(item.getFilteredRows(),
                        coordinator.getTrackingUrl()));
            }
            context.getState().setOk(item.getLoadedRows(), Ints.saturatedCast(item.getFilteredRows()),
                    buildMessage(transactionState.getLabel(), TransactionStatus.PREPARE,
                            transactionState.getTransactionId(), database.getId()));
        } catch (StarRocksException | RpcException | InterruptedException e) {
            context.getState().setError(e.getMessage());
        }
    }

    // A column counts as checked against a dict only if every statement that wrote to the table reported it valid.
    // The commit merges all the statements' tablet reports, and the txn state listener takes the valid columns from
    // the first tablet that reports any, so one statement checked against the dict would vouch for another that
    // reported nothing for the column, such as a primary key partial update that leaves it out and gives its new
    // rows the column's default. A table written by more than one statement (shared-data tables allow it) reports no
    // valid columns, and its dicts are collected again after the commit. Its invalid reports are kept. A column left
    // unreported does not count toward the dict thrash guard.
    @VisibleForTesting
    static void ignoreValidDictReportsOfTablesWrittenMoreThanOnce(List<ExplicitTxnState.ExplicitTxnStateItem> items) {
        if (items.size() < 2) {
            return;
        }
        TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
        Map<Long, Long> tableIdOfTablet = new HashMap<>();
        Map<Long, Integer> statementsPerTable = new HashMap<>();
        for (ExplicitTxnState.ExplicitTxnStateItem item : items) {
            if (item.getTabletCommitInfos() == null) {
                continue;
            }
            Set<Long> tableIds = new HashSet<>();
            for (TabletCommitInfo info : item.getTabletCommitInfos()) {
                TabletMeta tabletMeta = invertedIndex.getTabletMeta(info.getTabletId());
                if (tabletMeta != null) {
                    tableIdOfTablet.put(info.getTabletId(), tabletMeta.getTableId());
                    tableIds.add(tabletMeta.getTableId());
                }
            }
            tableIds.forEach(tableId -> statementsPerTable.merge(tableId, 1, Integer::sum));
        }
        for (ExplicitTxnState.ExplicitTxnStateItem item : items) {
            if (item.getTabletCommitInfos() == null) {
                continue;
            }
            for (TabletCommitInfo info : item.getTabletCommitInfos()) {
                Long tableId = tableIdOfTablet.get(info.getTabletId());
                if (tableId != null && statementsPerTable.get(tableId) > 1) {
                    info.clearValidDictCacheColumns();
                }
            }
        }
    }

    public static void loadData(long dbId, long tableId, ExplicitTxnState.ExplicitTxnStateItem item,
            ConnectContext context) throws StarRocksException {
        GlobalTransactionMgr globalTransactionMgr = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr();
        TransactionState transactionState = globalTransactionMgr.registerExplicitTransactionState(
                context.getTxnId(), dbId);
        ExplicitTxnState explicitTxnState = globalTransactionMgr.activateExplicitTransactionTable(
                context.getTxnId(), dbId, tableId);

        // record modified table id in explicit txn state for later SELECT validation
        explicitTxnState.addModifiedTableId(tableId);

        explicitTxnState.addTransactionItem(item);

        context.getState().setOk(item.getLoadedRows(), Ints.saturatedCast(item.getFilteredRows()),
                buildMessage(transactionState.getLabel(), TransactionStatus.PREPARE,
                        transactionState.getTransactionId(), dbId));
        LOG.info("load database {} table {} item {} txn {}", dbId, tableId, item, context.getTxnId());
    }

    /**
     * Register the explicit transaction with the database transaction manager and add {@code tableId} to it.
     * This is the registration the INSERT path above performs before it executes, and a load must perform it
     * before its coordinator starts as well: while the data is being written, the BE looks the transaction up
     * through DatabaseTransactionMgr (createPartition for automatic partitioning, updateImmutablePartition for
     * automatic bucketing), and an abort of the load has to find it there too. A transaction that only lives in
     * the explicit transaction map until commit fails those lookups with "txn %d not exist". The registration is
     * idempotent, so the commit-time {@link #loadData(long, long, ExplicitTxnState.ExplicitTxnStateItem,
     * ConnectContext)} may repeat it.
     */
    public static TransactionState activateTable(long dbId, long tableId, ConnectContext context)
            throws StarRocksException {
        GlobalTransactionMgr globalTransactionMgr = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr();
        TransactionState transactionState = globalTransactionMgr.registerExplicitTransactionState(
                context.getTxnId(), dbId);
        globalTransactionMgr.activateExplicitTransactionTable(context.getTxnId(), dbId, tableId);
        return transactionState;
    }

    public static void commitStmt(ConnectContext context, CommitStmt stmt) {
        GlobalTransactionMgr globalTransactionMgr = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr();
        ExplicitTxnState explicitTxnState = globalTransactionMgr.getExplicitTxnState(context.getTxnId());
        if (explicitTxnState == null) {
            if (context.getTxnId() != 0) {
                reportExplicitTxnStateNotFound(context);
                return;
            }
            // commit statement not after begin, do nothing
            return;
        }

        if (explicitTxnState.getTransactionStateItems().isEmpty()) {
            TransactionState transactionState = explicitTxnState.getTransactionState();
            // The INSERT path registers the transaction with DatabaseTransactionMgr before it
            // executes, so a transaction whose statements all failed is registered without any
            // item. Abort it there; otherwise it stays PREPARE until the transaction timeout,
            // holding a running-transaction slot, its label and its tables against schema changes.
            String abortError = null;
            try {
                abortError = abortRegisteredTransaction(explicitTxnState,
                        "no data loaded in the explicit transaction before commit");
            } finally {
                globalTransactionMgr.clearExplicitTxnState(context.getTxnId());
                context.setTxnId(0);
            }
            if (abortError != null) {
                context.getState().setError(abortError);
                return;
            }
            context.getState().setOk(0, 0, buildMessage(transactionState.getLabel(),
                    TransactionStatus.VISIBLE, transactionState.getTransactionId(), -1));
            return;
        }

        GlobalTransactionMgr transactionMgr = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr();

        long transactionId = context.getTxnId();
        TransactionState transactionState = explicitTxnState.getTransactionState();
        long databaseId = transactionState.getDbId();

        try {
            Database database = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(databaseId);
            if (database == null) {
                throw new StarRocksException("database " + databaseId + " is not found");
            }

            int timeout = context.getSessionVariable().getQueryTimeoutS();
            long jobDeadLineMs = System.currentTimeMillis() + timeout * 1000L;

            ignoreValidDictReportsOfTablesWrittenMoreThanOnce(explicitTxnState.getTransactionStateItems());
            List<TabletCommitInfo> commitInfos = Lists.newArrayList();
            List<TabletFailInfo> failInfos = Lists.newArrayList();
            long loadedRows = 0;
            for (ExplicitTxnState.ExplicitTxnStateItem item : explicitTxnState.getTransactionStateItems()) {
                commitInfos.addAll(item.getTabletCommitInfos());
                failInfos.addAll(item.getTabletFailInfos());
                loadedRows += item.getLoadedRows();
                transactionState.addLoadId(item.getLoadId());
            }

            TxnCommitAttachment txnCommitAttachment = new InsertTxnCommitAttachment(loadedRows);
            VisibleStateWaiter visibleWaiter = transactionMgr.retryCommitOnRateLimitExceeded(
                    database,
                    transactionId,
                    commitInfos,
                    failInfos,
                    txnCommitAttachment,
                    timeout * 1000L);
            // The transaction is COMMITTED: its table list is final, and the database's scan of running transactions
            // finds it until it is VISIBLE. End the explicit registration now rather than in the finally block, so
            // that a lake alter job waiting for the explicit transactions below its watershed
            // (GlobalTransactionMgr#getOldestExplicitTransactionBefore) does not also wait through the publish wait
            // and the statistics collection below.
            globalTransactionMgr.clearExplicitTxnState(transactionId);

            // Re-fetch transactionState after commit because the COW pattern in DatabaseTransactionMgr
            // replaces the in-memory state with a deep copy, making the original reference stale.
            TransactionState freshTxnState = transactionMgr.getTransactionState(databaseId, transactionId);
            if (freshTxnState != null) {
                transactionState = freshTxnState;
            }

            long publishWaitMs = Config.enable_sync_publish ? jobDeadLineMs - System.currentTimeMillis() :
                    context.getSessionVariable().getTransactionVisibleWaitTimeout() * 1000;

            TransactionStatus txnStatus;
            if (visibleWaiter.await(publishWaitMs, TimeUnit.MILLISECONDS)) {
                txnStatus = TransactionStatus.VISIBLE;
            } else {
                txnStatus = TransactionStatus.COMMITTED;
            }

            for (ExplicitTxnState.ExplicitTxnStateItem item : explicitTxnState.getTransactionStateItems()) {
                DmlStmt dmlStmt = item.getDmlStmt();
                if (dmlStmt instanceof InsertStmt) {
                    TableRef tableRef = dmlStmt.getTableRef();
                    Table targetTable = GlobalStateMgr.getCurrentState().getLocalMetastore()
                            .getTable(database.getFullName(), tableRef.getTableName());
                    // collect table-level metrics
                    TableMetricsEntity entity = TableMetricsRegistry.getInstance().getMetricsEntity(targetTable.getId());
                    entity.counterInsertLoadFinishedTotal.increase(1L);
                    entity.counterInsertLoadRowsTotal.increase(item.getLoadedRows());
                    entity.counterInsertLoadBytesTotal.increase(item.getLoadedBytes());

                    GlobalStateMgr.getCurrentState().getOperationListenerBus()
                            .onDMLStmtJobTransactionFinish(transactionState, database, targetTable, DmlType.fromStmt(dmlStmt));
                }

                if (item.getInsertLoadJobId() != -1) {
                    context.getGlobalStateMgr().getLoadMgr().recordFinishedOrCancelledLoadJob(
                            item.getInsertLoadJobId(),
                            EtlJobType.INSERT,
                            "",
                            "");
                }
                MetricRepo.COUNTER_LOAD_FINISHED.increase(1L);
            }

            context.getState().setOk(0, 0,
                    buildMessage(transactionState.getLabel(), txnStatus, transactionId, database.getId()));
        } catch (StarRocksException | LockTimeoutException e) {
            LOG.warn("errors when commit txn {}", transactionId, e);
            // The session lets go of the transaction below. Abort it as a ROLLBACK would; otherwise it stays running
            // until the transaction timeout, holding its label and its tables against schema changes.
            abortRegisteredTransaction(explicitTxnState, "commit failed: " + e.getMessage());
            context.getState().setError(e.getMessage());
        } finally {
            // Clean the global explicit transaction state, if a successful commit has not already done so.
            globalTransactionMgr.clearExplicitTxnState(context.getTxnId());
            context.setTxnId(0);
        }
    }

    public static void rollbackStmt(ConnectContext context, RollbackStmt stmt) {
        GlobalTransactionMgr globalTransactionMgr = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr();
        ExplicitTxnState explicitTxnState = globalTransactionMgr.getExplicitTxnState(context.getTxnId());
        if (explicitTxnState == null) {
            if (context.getTxnId() != 0) {
                reportExplicitTxnStateNotFound(context);
                return;
            }
            // rollback statement not after begin, do nothing
            return;
        }

        if (explicitTxnState.getTransactionStateItems().isEmpty()) {
            TransactionState transactionState = explicitTxnState.getTransactionState();
            // A load registers the transaction with DatabaseTransactionMgr before it runs (see
            // activateTable), so the transaction may be registered although no load produced an
            // item (every load failed or was cancelled). Abort it there as well; otherwise it stays
            // PREPARE until the transaction timeout and keeps its tables against schema changes.
            String abortError = null;
            try {
                abortError = abortRegisteredTransaction(explicitTxnState, USER_ROLLBACK_REASON);
            } finally {
                // Same contract as the branch below: the explicit state is gone whatever the abort
                // did, a failure is reported to the user, and the transaction timeout checker bounds
                // the remainder.
                globalTransactionMgr.clearExplicitTxnState(context.getTxnId());
                context.setTxnId(0);
            }
            if (abortError != null) {
                context.getState().setError(abortError);
                return;
            }
            context.getState().setOk(0, 0, buildMessage(transactionState.getLabel(),
                    TransactionStatus.ABORTED, transactionState.getTransactionId(), -1));
            return;
        }

        LoadMgr loadMgr = GlobalStateMgr.getCurrentState().getLoadMgr();
        long transactionId = context.getTxnId();
        try {
            TransactionState transactionState = explicitTxnState.getTransactionState();
            long databaseId = transactionState.getDbId();
            Database database = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(databaseId);
            if (database == null) {
                throw new StarRocksException("database " + databaseId + " is not found");
            }

            GlobalTransactionMgr transactionMgr = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr();
            List<TabletCommitInfo> commitInfos = Lists.newArrayList();
            List<TabletFailInfo> failInfos = Lists.newArrayList();

            List<ExplicitTxnState.ExplicitTxnStateItem> explicitTxnStateItems
                    = explicitTxnState.getTransactionStateItems();
            for (ExplicitTxnState.ExplicitTxnStateItem item : explicitTxnStateItems) {
                commitInfos.addAll(item.getTabletCommitInfos());
                failInfos.addAll(item.getTabletFailInfos());
            }

            transactionMgr.abortTransaction(
                    databaseId,
                    transactionId,
                    USER_ROLLBACK_REASON,
                    commitInfos,
                    failInfos,
                    null);
            // The transaction is ABORTED. End the explicit registration now, as commitStmt does once it has committed,
            // so that a lake alter job waiting for the explicit transactions below its watershed does not also wait
            // through the load job records below.
            globalTransactionMgr.clearExplicitTxnState(transactionId);

            for (ExplicitTxnState.ExplicitTxnStateItem item : explicitTxnStateItems) {
                if (item.getInsertLoadJobId() != -1) {
                    recordRolledBackLoadJob(loadMgr, item.getInsertLoadJobId());
                }
            }

            context.getState().setOk(0, 0,
                    buildMessage(transactionState.getLabel(), TransactionStatus.ABORTED, transactionId, -1));
        } catch (StarRocksException e) {
            // just print a log if abort txn failed. This failure do not need to pass to user.
            // user only concern abort how txn failed.
            LOG.warn("errors when abort txn", e);
            context.getState().setError(e.getMessage());
        } finally {
            // Clean the global explicit transaction state, if a successful abort has not already done so.
            globalTransactionMgr.clearExplicitTxnState(context.getTxnId());
            context.setTxnId(0);
        }
    }

    /**
     * Record the final state of a load job of the transaction that this ROLLBACK has aborted. While the ROLLBACK runs,
     * the transaction timeout checker may drop the explicit state of a transaction past its timeout, and the residual
     * cleanup then ends the jobs of the aborted transaction (LoadMgr.endResidualInsertJobs), possibly at the same time.
     * Such a job ended with the abort of this ROLLBACK, and may even have been removed since, so it is not ended again
     * and the ROLLBACK still succeeds.
     */
    private static void recordRolledBackLoadJob(LoadMgr loadMgr, long jobId) {
        if (!loadMgr.tryRecordFinishedOrCancelledInsertJob(jobId, USER_ROLLBACK_REASON, "")) {
            LOG.info("load job {} already ended before rollback recorded it", jobId);
        }
    }

    /**
     * Report a COMMIT or ROLLBACK whose explicit transaction state is gone as an error instead of a silent success.
     * The transaction timeout checker aborts a transaction that timed out and drops its explicit state, so while the
     * transaction manager still has the aborted transaction, the error names its abort reason. A transaction that no
     * statement registered with a database, or whose state was lost on an FE leader switch, is not found there.
     */
    private static void reportExplicitTxnStateNotFound(ConnectContext context) {
        long txnId = context.getTxnId();
        String error = "Transaction state not found, possibly timed out or lost due to FE leader switch";
        for (DatabaseTransactionMgr dbTxnMgr :
                GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().getAllDatabaseTransactionMgrs().values()) {
            TransactionState txnState = dbTxnMgr.getTransactionState(txnId);
            if (txnState != null && txnState.getTransactionStatus() == TransactionStatus.ABORTED) {
                error = "Transaction " + txnId + " has been aborted: " + txnState.getReason();
                break;
            }
        }
        LOG.warn("explicit transaction state not found for txn {}: {}", txnId, error);
        context.setTxnId(0);
        context.getState().setError(error);
    }

    /**
     * Abort the transaction in the database transaction manager it was registered with, if any, with the tablets
     * its statements wrote, as ROLLBACK does. A transaction that already reached a final state (aborted by a failed
     * load or by the timeout checker) is left alone.
     *
     * @return null when the transaction is aborted, was never registered or is already final; otherwise the
     *         error message of the failed abort
     */
    private static String abortRegisteredTransaction(ExplicitTxnState explicitTxnState, String reason) {
        TransactionState transactionState = explicitTxnState.getTransactionState();
        if (transactionState.getDbId() == 0 || !transactionState.isRunning()) {
            return null;
        }
        List<TabletCommitInfo> commitInfos = Lists.newArrayList();
        List<TabletFailInfo> failInfos = Lists.newArrayList();
        for (ExplicitTxnState.ExplicitTxnStateItem item : explicitTxnState.getTransactionStateItems()) {
            commitInfos.addAll(item.getTabletCommitInfos());
            failInfos.addAll(item.getTabletFailInfos());
        }
        try {
            GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().abortTransaction(transactionState.getDbId(),
                    transactionState.getTransactionId(), reason, commitInfos, failInfos, null);
        } catch (TransactionNotFoundException e) {
            LOG.debug("txn {} already reached a final state before rollback", transactionState.getTransactionId());
        } catch (StarRocksException e) {
            LOG.warn("errors when abort txn {}", transactionState.getTransactionId(), e);
            return e.getMessage();
        }
        return null;
    }

    public static String buildMessage(String label, TransactionStatus txnStatus, long transactionId, long databaseId) {
        StringBuilder sb = new StringBuilder();
        sb.append("{");
        sb.append("'label':'").append(label).append("', ");
        sb.append("'status':'").append(txnStatus.name()).append("', ");
        sb.append("'txnId':'").append(transactionId).append("'");

        if (txnStatus == TransactionStatus.COMMITTED) {
            GlobalTransactionMgr transactionMgr = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr();
            String timeoutInfo = transactionMgr.getTxnPublishTimeoutDebugInfo(databaseId, transactionId);
            LOG.warn("txn {} publish timeout {}", transactionId, timeoutInfo);
            if (timeoutInfo.length() > 240) {
                timeoutInfo = timeoutInfo.substring(0, 240) + "...";
            }
            String errMsg = "Publish timeout " + timeoutInfo;

            sb.append(", 'err':'").append(errMsg).append("'");
        }

        sb.append("}");

        return sb.toString();
    }

    public static ExplicitTxnState.ExplicitTxnStateItem load(
            Database database,
            Table targetTable,
            ExecPlan execPlan,
            DmlStmt dmlStmt,
            OriginStatement originStmt,
            ConnectContext context,
            Coordinator coord) throws StarRocksException, InterruptedException, RpcException {
        long jobId = -1;
        InsertLoadJob loadJob = null;
        try {
            GlobalTransactionMgr transactionMgr = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr();

            MetricRepo.COUNTER_LOAD_ADD.increase(1L);

            // Every time set no send flag and clean all data in buffer
            if (context.getMysqlChannel() != null) {
                context.getMysqlChannel().reset();
            }

            long transactionId = context.getTxnId();
            TransactionState txnState = transactionMgr.getTransactionState(database.getId(), transactionId);
            if (txnState == null) {
                throw ErrorReportException.report(ERR_TXN_NOT_EXIST, transactionId);
            }
            if (!txnState.getTableIdList().contains(targetTable.getId())) {
                txnState.getTableIdList().add(targetTable.getId());
            }

            String label = txnState.getLabel();
            if (execPlan.getScanNodes().stream()
                    .anyMatch(scanNode -> scanNode instanceof OlapScanNode || scanNode instanceof FileScanNode)) {
                coord.setLoadJobType(TLoadJobType.INSERT_QUERY);
            } else {
                coord.setLoadJobType(TLoadJobType.INSERT_VALUES);
            }

            InsertLoadTxnCallback insertLoadTxnCallback =
                    InsertLoadTxnCallbackFactory.of(context, database.getId(), targetTable);
            loadJob = context.getGlobalStateMgr().getLoadMgr().registerInsertLoadJob(
                    label,
                    database.getFullName(),
                    targetTable.getId(),
                    transactionId,
                    DebugUtil.printId(context.getExecutionId()),
                    context.getQualifiedUser(),
                    EtlJobType.INSERT,
                    System.currentTimeMillis(),
                    estimate(execPlan),
                    context.getSessionVariable().getQueryTimeoutS(),
                    context.getCurrentWarehouseId(),
                    coord,
                    insertLoadTxnCallback);
            loadJob.setJobProperties(dmlStmt.getProperties());
            jobId = loadJob.getId();
            coord.setLoadJobId(jobId);

            QeProcessorImpl.QueryInfo queryInfo =
                    new QeProcessorImpl.QueryInfo(context, SqlCredentialRedactor.redact(originStmt.originStmt), coord);
            QeProcessorImpl.INSTANCE.registerQuery(context.getExecutionId(), queryInfo);

            coord.exec();
            coord.setExecPlan(execPlan);

            int timeout = context.getSessionVariable().getQueryTimeoutS();
            coord.join(timeout);
            if (!coord.isDone()) {
                /*
                 * In this case, There are two factors that lead query cancelled:
                 * 1: TIMEOUT
                 * 2: BE EXCEPTION
                 * So we should distinguish these two factors.
                 */
                if (!coord.checkBackendState()) {
                    // When enable_collect_query_detail_info is set to true, the plan will be recorded in the query detail,
                    // and hence there is no need to log it here.
                    if (Config.log_plan_cancelled_by_crash_be && context.getQueryDetail() == null) {
                        LOG.warn("Query cancelled by crash of backends [QueryId={}] [SQL={}] [Plan={}]",
                                DebugUtil.printId(context.getExecutionId()),
                                LogUtil.desensitizeSql(originStmt == null ? "" : originStmt.originStmt, dmlStmt),
                                execPlan.getExplainStringForLog(TExplainLevel.COSTS));
                    }

                    coord.cancel(ErrorCode.ERR_QUERY_CANCELLED_BY_CRASH.formatErrorMsg());
                    throw new NoAliveBackendException();
                } else {
                    coord.cancel(ErrorCode.ERR_TIMEOUT.formatErrorMsg(getExecType(dmlStmt), timeout, ""));
                    if (coord.isThriftServerHighLoad()) {
                        throw new TimeoutException(getExecType(dmlStmt),
                                timeout,
                                "Please check the thrift-server-pool metrics, " +
                                        "if the pool size reaches thrift_server_max_worker_threads(default is 4096), " +
                                        "you can set the config to a higher value in fe.conf, " +
                                        "or set parallel_fragment_exec_instance_num to a lower value in session variable");
                    } else {
                        throw new TimeoutException(getExecType(dmlStmt), timeout,
                                String.format("please increase the '%s' session variable and retry",
                                        SessionVariable.INSERT_TIMEOUT));
                    }
                }
            }

            if (!coord.getExecStatus().ok()) {
                throw new LoadException(ErrorCode.ERR_FAILED_WHEN_INSERT, coord.getExecStatus().getErrorMsg().isEmpty() ?
                        coord.getExecStatus().getErrorCodeString() : coord.getExecStatus().getErrorMsg());
            }

            LOG.debug("delta files is {}", coord.getDeltaUrls());

            loadJob.updateLoadingStatus(coord.getLoadCounters());

            long loadedRows = coord.getLoadCounters().get(LoadEtlTask.DPP_NORMAL_ALL) != null ?
                    Long.parseLong(coord.getLoadCounters().get(LoadEtlTask.DPP_NORMAL_ALL)) : 0;

            // filteredRows is stored in int64_t in the backend, so use long here.
            long filteredRows = coord.getLoadCounters().get(LoadEtlTask.DPP_ABNORMAL_ALL) != null ?
                    Long.parseLong(coord.getLoadCounters().get(LoadEtlTask.DPP_ABNORMAL_ALL)) : 0;

            // insert will fail if 'filtered rows / total rows' exceeds max_filter_ratio
            // for native table and external catalog table(without insert load job)
            if (filteredRows > (filteredRows + loadedRows) * getMaxFilterRatio(dmlStmt)) {
                String trackingSql = "select tracking_log from information_schema.load_tracking_logs where job_id=" + jobId;
                throw new LoadException(ErrorCode.ERR_LOAD_HAS_FILTERED_DATA,
                        "txn_id = " + transactionId + ", tracking sql = " + trackingSql);
            }

            long loadedBytes = coord.getLoadCounters().get(LoadJob.LOADED_BYTES) != null ?
                    Long.parseLong(coord.getLoadCounters().get(LoadJob.LOADED_BYTES)) : 0;

            txnState.addCallbackId(jobId);

            ExplicitTxnState.ExplicitTxnStateItem item = new ExplicitTxnState.ExplicitTxnStateItem();
            item.setDmlStmt(dmlStmt);
            item.setTabletCommitInfos(TabletCommitInfo.fromThrift(coord.getCommitInfos()));
            item.setTabletFailInfos(TabletFailInfo.fromThrift(coord.getFailInfos()));
            item.addLoadedRows(loadedRows);
            item.addFilteredRows(filteredRows);
            item.addLoadedBytes(loadedBytes);
            item.setLoadId(context.getExecutionId());
            item.setInsertLoadJobId(jobId);
            return item;
        } catch (StarRocksException | RpcException | InterruptedException e) {
            if (jobId != -1) {
                try {
                    GlobalStateMgr.getCurrentState().getLoadMgr().recordFinishedOrCancelledLoadJob(
                            jobId, EtlJobType.INSERT, "Cancelled, msg: " + e.getMessage(), coord.getTrackingUrl());
                } catch (Exception abortTxnException) {
                    LOG.warn("errors when cancel insert load job {}", jobId);
                }
            }
            throw e;
        } finally {
            QeProcessorImpl.INSTANCE.unregisterQuery(context.getExecutionId());
            if (loadJob != null) {
                // Only now, once the statement has returned, is the job left to the COMMIT or ROLLBACK of the
                // transaction, or to the residual cleanup (LoadMgr.endResidualInsertJobs). Until then the cleanup
                // leaves it alone, so a statement that fails records its own error and tracking URL above. Marking it
                // here rather than on success also covers a statement that ends with an unexpected exception, which
                // records nothing.
                loadJob.markOfExplicitTransaction();
            }
        }
    }

    public static LoadMgr.EstimateStats estimate(ExecPlan execPlan) {
        long estimateScanRows = -1;
        int estimateFileNum = 0;
        long estimateScanFileSize = 0;

        boolean needQuery = false;
        for (ScanNode scanNode : execPlan.getScanNodes()) {
            if (scanNode instanceof OlapScanNode) {
                estimateScanRows += ((OlapScanNode) scanNode).getActualRows();
                needQuery = true;
            }
            if (scanNode instanceof FileScanNode) {
                estimateFileNum += ((FileScanNode) scanNode).getFileNum();
                estimateScanFileSize += ((FileScanNode) scanNode).getFileTotalSize();
                needQuery = true;
            }
        }

        if (needQuery) {
            estimateScanRows = execPlan.getFragments().get(0).getPlanRoot().getCardinality();
        }

        return new LoadMgr.EstimateStats(estimateScanRows, estimateFileNum, estimateScanFileSize);
    }

    public static String getExecType(StatementBase stmt) {
        if (stmt instanceof InsertStmt || stmt instanceof CreateTableAsSelectStmt) {
            return "Insert";
        } else if (stmt instanceof UpdateStmt) {
            return "Update";
        } else if (stmt instanceof DeleteStmt) {
            return "Delete";
        } else {
            return "Query";
        }
    }

    public static double getMaxFilterRatio(DmlStmt dmlStmt) {
        Map<String, String> properties = dmlStmt.getProperties();
        if (properties.containsKey(LoadStmt.MAX_FILTER_RATIO_PROPERTY)) {
            try {
                return Double.parseDouble(properties.get(LoadStmt.MAX_FILTER_RATIO_PROPERTY));
            } catch (NumberFormatException e) {
                // ignore
            }
        }
        return ConnectContext.get().getSessionVariable().getInsertMaxFilterRatio();
    }
}
