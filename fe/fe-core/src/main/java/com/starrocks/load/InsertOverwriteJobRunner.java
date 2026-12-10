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

package com.starrocks.load;

import com.google.common.base.Preconditions;
import com.google.common.collect.HashBasedTable;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.starrocks.alter.reshard.presplit.Estimates;
import com.starrocks.alter.reshard.presplit.InsertPreSplitHook;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.MaterializedIndex.IndexExtState;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PartitionInfo;
import com.starrocks.catalog.PartitionType;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.SinglePartitionInfo;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.Tablet;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.DdlException;
import com.starrocks.common.util.DynamicPartitionUtil;
import com.starrocks.common.util.concurrent.lock.AutoCloseableLock;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.persist.InsertOverwriteStateChangeInfo;
import com.starrocks.proto.TabletStatPB;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.QueryDetail;
import com.starrocks.qe.QueryState;
import com.starrocks.qe.StmtExecutor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.service.FrontendOptions;
import com.starrocks.sql.StatementPlanner;
import com.starrocks.sql.analyzer.AlterTableClauseAnalyzer;
import com.starrocks.sql.analyzer.AnalyzerUtils;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.AddPartitionClause;
import com.starrocks.sql.ast.InsertStmt;
import com.starrocks.sql.ast.ListPartitionDesc;
import com.starrocks.sql.ast.PartitionDesc;
import com.starrocks.sql.ast.PartitionRef;
import com.starrocks.sql.ast.RangePartitionDesc;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.common.DmlException;
import com.starrocks.sql.common.MetaUtils;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.transaction.GlobalTransactionMgr;
import com.starrocks.transaction.InsertOverwriteJobStats;
import com.starrocks.transaction.InsertTxnCommitAttachment;
import com.starrocks.transaction.PartitionCommitInfo;
import com.starrocks.transaction.TableCommitInfo;
import com.starrocks.transaction.TransactionState;
import com.starrocks.transaction.TransactionStatus;
import com.starrocks.transaction.TxnCommitAttachment;
import com.starrocks.warehouse.cngroup.ComputeResource;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

import static com.starrocks.load.InsertOverwriteJobState.OVERWRITE_FAILED;

// InsertOverwriteJobRunner will execute the insert overwrite.
// The main idea is that:
//     1. create temporary partitions as target partitions
//     2. insert selected data into temporary partitions. This is done by modifying the
//          insert target partition names of InsertStmt and replan.
//     3. wait until the insert transaction is VISIBLE, then swap temporary partitions
//     4. if insert failed before commit, remove the temporary partitions created
//     5. after FE restart, resume committed jobs waiting for visibility.
//
// Concurrency: there is NO mutual exclusion between concurrent insert overwrite jobs
// on the same table or the same partitions. InsertOverwriteJobMgr keeps a list of
// running jobs per table and never rejects a new one; the table locks taken by the
// individual phases protect metadata consistency only, not job-level serialization.
// Overwrites of disjoint partition sets run in parallel without interference. For
// overlapping partitions the outcome depends on timing:
//   - if one job commits before another passes prepare()/createTempPartitions(), the
//     later job fails because its source partition ids no longer exist (the swap
//     replaces a partition with a new one that keeps the name but gets a new id);
//   - if both jobs pass prepare(), both succeed and the LAST commit wins: source
//     partitions are matched by NAME in doCommit(), so the later swap replaces the
//     earlier job's just-committed partitions, equivalent to running the two
//     statements serially in commit order.
// A dynamic overwrite finds its source partitions by name at commit and loads into
// temporary partitions of its own (txn<txn_id>_<name>), which may hold the same range
// as another job's (see RangePartitionInfo.tempRangeIndex), so concurrent dynamic
// overwrites of one partition both succeed too, the last commit winning.
// No interleaving corrupts metadata: the swap always runs under the table WRITE lock
// and re-resolves partitions at commit time.
public class InsertOverwriteJobRunner {
    private static final Logger LOG = LogManager.getLogger(InsertOverwriteJobRunner.class);

    private final InsertOverwriteJob job;

    private InsertStmt insertStmt;
    private StmtExecutor stmtExecutor;
    private ConnectContext context;
    private final long dbId;
    private final long tableId;
    private final String postfix;
    // What the optimizer estimated this statement writes. A boundary source that derives boundaries
    // without sampling reads no data, so it has no sample to learn the input size from and takes it
    // from here.
    private final Estimates outputEstimates;

    // execution stat
    private long createPartitionElapse;
    private long insertElapse;
    private TransactionState transactionState;

    // Matches the pre-split coordinator's job-poll cadence: a reshard of an empty temp partition is
    // metadata-only and finishes in seconds, so a sub-second poll keeps the added commit latency small.
    private static final long COMMIT_TABLE_STATE_POLL_INTERVAL_MS = 500L;

    public InsertOverwriteJobRunner(InsertOverwriteJob job, ConnectContext context, StmtExecutor stmtExecutor) {
        this(job, context, stmtExecutor, Estimates.ZERO);
    }

    public InsertOverwriteJobRunner(InsertOverwriteJob job, ConnectContext context, StmtExecutor stmtExecutor,
                                    Estimates outputEstimates) {
        this.job = job;
        this.context = context;
        this.stmtExecutor = stmtExecutor;
        this.insertStmt = job.getInsertStmt();
        this.dbId = job.getTargetDbId();
        this.tableId = job.getTargetTableId();
        this.postfix = "_" + job.getJobId();
        this.outputEstimates = outputEstimates;
        this.createPartitionElapse = 0;
        this.insertElapse = 0;
    }

    // for replay
    public InsertOverwriteJobRunner(InsertOverwriteJob job) {
        this.job = job;
        this.dbId = job.getTargetDbId();
        this.tableId = job.getTargetTableId();
        this.postfix = "_" + job.getJobId();
        // Replay has no plan to estimate from, and it never loads data, so there is nothing to size.
        this.outputEstimates = Estimates.ZERO;
        this.createPartitionElapse = 0;
        this.insertElapse = 0;
    }

    public boolean isFinished() {
        return job.isFinished();
    }

    // only called from log replay
    // there is no concurrent problem here
    public boolean cancel() {
        synchronized (job) {
            if (isFinished()) {
                return job.getJobState() == OVERWRITE_FAILED;
            }
            InsertOverwriteJobState previousState = job.getJobState();
            try {
                transferTo(OVERWRITE_FAILED);
                return true;
            } catch (Exception e) {
                // A failed FAILED-journal write must leave the job retryable. In particular,
                // the manager must not deregister a job whose temporary partitions remain.
                job.setJobState(previousState);
                LOG.warn("cancel insert overwrite job:{} failed", job.getJobId(), e);
                return false;
            }
        }
    }

    public void run() throws Exception {
        try {
            handle();
        } catch (Exception e) {
            // A committed transaction must retain its temporary partitions for recovery.
            TransactionState state = getTransactionState();
            if (job.getTxnId() > 0 && (state == null || state.getTransactionStatus() == TransactionStatus.COMMITTED
                    || state.getTransactionStatus() == TransactionStatus.VISIBLE)) {
                LOG.warn("overwrite job {} failed with transaction {} pending or unknown; retain temporary partitions",
                        job.getJobId(), job.getTxnId(), e);
                if (context != null && state != null) {
                    reportPendingOverwrite(state);
                    return;
                }
            } else if (job.getJobState() != OVERWRITE_FAILED) {
                transferTo(OVERWRITE_FAILED);
            }
            throw e;
        }
    }

    public void handle() throws Exception {
        switch (job.getJobState()) {
            case OVERWRITE_PENDING:
                prepare();
                break;
            case OVERWRITE_RUNNING:
                doLoad();
                break;
            case OVERWRITE_WAITING_VISIBLE:
                break;
            case OVERWRITE_FAILED:
                gc();
                LOG.warn("insert overwrite job:{} failed. createPartitionElapse:{} ms, insertElapse:{} ms",
                        job.getJobId(), createPartitionElapse, insertElapse);
                break;
            case OVERWRITE_SUCCESS:
                LOG.info("insert overwrite job:{} succeed. createPartitionElapse:{} ms, insertElapse:{} ms",
                        job.getJobId(), createPartitionElapse, insertElapse);
                break;
            default:
                throw new RuntimeException("invalid jobState:" + job.getJobState());
        }
    }

    private void doLoad() throws Exception {
        Preconditions.checkState(job.getJobState() == InsertOverwriteJobState.OVERWRITE_RUNNING);
        createTempPartitions();
        preSplitStaticOverwriteTempPartitions();
        preSplitDynamicOverwriteTempPartitions();
        prepareInsert();
        executeInsert();
        finishAfterInsert();
    }

    void finishAfterInsert() {
        if (job.getJobState() == InsertOverwriteJobState.OVERWRITE_SUCCESS) {
            reportSuccessfulOverwrite();
            return;
        }
        TransactionState state = getTransactionState();
        if (state == null || (state.getTransactionStatus() != TransactionStatus.COMMITTED
                && state.getTransactionStatus() != TransactionStatus.VISIBLE)) {
            if (job.getJobState() == InsertOverwriteJobState.OVERWRITE_SUCCESS) {
                reportSuccessfulOverwrite();
                return;
            }
            throw new DmlException("insert overwrite transaction %s is not committed", job.getTxnId());
        }
        prepareWaitingVisible(state);
        if (state.getTransactionStatus() == TransactionStatus.VISIBLE) {
            try {
                if (GlobalStateMgr.getCurrentState().getInsertOverwriteJobMgr().tryFinishVisible(job)) {
                    reportSuccessfulOverwrite();
                    return;
                }
            } catch (Exception e) {
                if (GlobalStateMgr.getCurrentState().getInsertOverwriteJobMgr()
                        .failPermanentReplacement(job, e)) {
                    context.getState().setError(e.getMessage());
                    return;
                }
                LOG.warn("overwrite job {} remains pending after failed immediate replacement", job.getJobId(), e);
            }
        }
        if (job.getJobState() == InsertOverwriteJobState.OVERWRITE_SUCCESS) {
            reportSuccessfulOverwrite();
            return;
        }
        if (job.getJobState() == OVERWRITE_FAILED) {
            context.getState().setError("insert overwrite job " + job.getJobId()
                    + " failed during partition replacement");
            return;
        }
        // The inner INSERT may be VISIBLE while an earlier overlapping overwrite is pending.
        reportPendingOverwrite(state);
    }

    private void reportSuccessfulOverwrite() {
        context.getState().setOk(context.getState().getAffectedRows(), context.getState().getWarningRows(),
                "{'status':'VISIBLE','txnId':'" + job.getTxnId() + "','overwriteJobId':'" + job.getJobId()
                        + "','overwriteStatus':'SUCCESS'}");
    }

    void reportPendingOverwrite(TransactionState state) {
        if (context.getQuerySource() == QueryDetail.QuerySource.MV) {
            // An MV refresh must not advance its base-table version metadata until the new
            // partitions replace the old ones. MVTaskRunProcessor treats ERR as a failed refresh.
            context.getState().setError("INSERT OVERWRITE transaction " + job.getTxnId()
                    + " is " + state.getTransactionStatus() + " but partition replacement for job "
                    + job.getJobId() + " is pending");
            return;
        }
        context.getState().setOk(context.getState().getAffectedRows(), context.getState().getWarningRows(),
                "{'status':'" + state.getTransactionStatus() + "','txnId':'" + job.getTxnId()
                        + "','overwriteJobId':'" + job.getJobId()
                        + "','overwriteStatus':'WAITING_VISIBLE'}");
    }

    Estimates getOutputEstimates() {
        return outputEstimates;
    }

    void preSplitDynamicOverwriteTempPartitions() {
        if (job.isDynamicOverwrite() && job.getTxnId() > 0) {
            InsertPreSplitHook.maybeRunDynamicOverwritePreSplit(insertStmt, context, job.getTxnId());
        }
    }

    void preSplitStaticOverwriteTempPartitions() {
        try {
            if (job.isDynamicOverwrite() || job.getTmpPartitionIds() == null || job.getTmpPartitionIds().isEmpty()) {
                return;
            }
            Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
            if (db == null) {
                return;
            }
            List<String> temporaryPartitionNames;
            try (AutoCloseableLock ignored = new AutoCloseableLock(
                    new Locker(), db.getId(), Lists.newArrayList(tableId), LockType.READ)) {
                OlapTable targetTable = checkAndGetTable(db, tableId);
                temporaryPartitionNames = job.getTmpPartitionIds().stream()
                        .map(targetTable::getPartition)
                        .filter(Objects::nonNull)
                        .map(Partition::getName)
                        .toList();
            }
            if (temporaryPartitionNames.size() != job.getTmpPartitionIds().size()) {
                return;
            }
            InsertPreSplitHook.maybeRunStaticOverwritePreSplit(
                    insertStmt, context, job.getSourcePartitionNames(), temporaryPartitionNames,
                    getOutputEstimates());
        } catch (Throwable unexpected) {
            // Pre-split is opportunistic. A catalog race or coordinator failure must never turn a
            // valid INSERT OVERWRITE into a failed load after its temporary partitions were cloned.
            LOG.warn("Sample-Based Tablet Pre-Split (static INSERT OVERWRITE) failed; "
                    + "proceeding without pre-split", unexpected);
        }
    }

    public void replayStateChange(InsertOverwriteStateChangeInfo info) {
        LOG.info("replay state change:{}", info);
        // If the final status is failure, then GC must be done
        if (info.getToState() == OVERWRITE_FAILED) {
            job.setTmpPartitionIds(info.getTmpPartitionIds());
            job.setTxnId(info.getTxnId());
            job.setJobState(OVERWRITE_FAILED);
            LOG.info("replay insert overwrite job:{} to FAILED", job.getJobId());
            replayGC();
            return;
        } else if (job.getJobState() != info.getFromState()) {
            LOG.warn("invalid job info. current state:{}, from state:{}", job.getJobState(), info.getFromState());
            return;
        }
        // state can not be PENDING here
        switch (info.getToState()) {
            case OVERWRITE_RUNNING:
                job.setSourcePartitionIds(info.getSourcePartitionIds());
                job.setTmpPartitionIds(info.getTmpPartitionIds());
                job.setSourcePartitionNames(info.getSourcePartitionNames());
                job.setTxnId(info.getTxnId());
                job.setJobState(InsertOverwriteJobState.OVERWRITE_RUNNING);
                break;
            case OVERWRITE_WAITING_VISIBLE:
                job.setSourcePartitionIds(info.getSourcePartitionIds());
                job.setSourcePartitionNames(info.getSourcePartitionNames());
                job.setTmpPartitionIds(info.getTmpPartitionIds());
                job.setTxnId(info.getTxnId());
                job.setCommitTime(info.getCommitTime());
                job.setJobState(InsertOverwriteJobState.OVERWRITE_WAITING_VISIBLE);
                break;
            case OVERWRITE_SUCCESS:
                job.setTmpPartitionIds(info.getTmpPartitionIds());
                job.setTxnId(info.getTxnId());
                job.setJobState(InsertOverwriteJobState.OVERWRITE_SUCCESS);
                if (!replacementAlreadyApplied()) {
                    replayCommit();
                }
                LOG.info("replay insert overwrite job:{} to SUCCESS", job.getJobId());
                break;
            default:
                LOG.warn("invalid to state:{} for insert overwrite job:{}", info.getToState(), job.getJobId());
                break;
        }
    }

    private void transferTo(InsertOverwriteJobState state) throws Exception {
        if (state == InsertOverwriteJobState.OVERWRITE_SUCCESS) {
            Preconditions.checkState(job.getJobState() == InsertOverwriteJobState.OVERWRITE_WAITING_VISIBLE);
        }
        job.setJobState(state);
        handle();
    }

    private void prepare() throws Exception {
        Preconditions.checkState(job.getJobState() == InsertOverwriteJobState.OVERWRITE_PENDING);
        // support automatic partition
        createPartitionByValue(insertStmt);
        // get tmpPartitionIds first because they are used to drop created partitions when restarted.
        List<Long> tmpPartitionIds = Lists.newArrayList();
        for (int i = 0; i < job.getSourcePartitionIds().size(); ++i) {
            tmpPartitionIds.add(GlobalStateMgr.getCurrentState().getNextId());
        }
        job.setTmpPartitionIds(tmpPartitionIds);

        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (db == null) {
            throw new DmlException("database id:%s does not exist", dbId);
        }

        // For dynamic overwrite, begin transaction to get txnId early. This allows us
        // to persist txnId in the log, so that after FE restart, we can identify temp
        // partitions belonging to this job (prefix: "txn{txnId}_"). Beginning the
        // transaction only touches transaction manager state, so it runs before the
        // table lock; if prepare fails after this point, gc() aborts the transaction.
        if (job.isDynamicOverwrite()) {
            long txnId = beginTransactionForDynamicOverwrite();
            job.setTxnId(txnId);
            LOG.info("dynamic overwrite job {} begin transaction, txnId: {}", job.getJobId(), txnId);
        }

        // A READ lock is enough here: this section only resolves partition ids to
        // names and logs the RUNNING state change with an empty WAL applier, so no
        // table state is mutated. The READ lock keeps the id-to-name mapping stable
        // (rename/drop requires the table WRITE lock) until the log entry is durable.
        // It provides NO exclusion between concurrent insert overwrite jobs on the
        // same table (see the class comment).
        Locker locker = new Locker();
        if (!locker.lockTableAndCheckDbExist(db, tableId, LockType.READ)) {
            throw new DmlException("insert overwrite commit failed because locking db:%s failed", dbId);
        }

        try {
            OlapTable targetTable;
            targetTable = checkAndGetTable(db, tableId);
            if (targetTable.getState() != OlapTable.OlapTableState.NORMAL
                    && !(targetTable.getState() == OlapTable.OlapTableState.TABLET_RESHARD
                        && targetTable.isCloudNativeTableOrMaterializedView() && targetTable.isRangeDistribution())) {
                throw new DmlException("table state is %s, please wait to insert overwrite until table state is normal",
                        targetTable.getState());
            }
            List<String> sourcePartitionNames = Lists.newArrayList();
            for (Long partitionId : job.getSourcePartitionIds()) {
                Partition partition = targetTable.getPartition(partitionId);
                if (partition == null) {
                    throw new DmlException("partition id:%s does not exist in table id:%s", partitionId, tableId);
                }
                sourcePartitionNames.add(partition.getName());
            }
            job.setSourcePartitionNames(sourcePartitionNames);

            InsertOverwriteStateChangeInfo info = new InsertOverwriteStateChangeInfo(job.getJobId(), job.getJobState(),
                    InsertOverwriteJobState.OVERWRITE_RUNNING, job.getSourcePartitionIds(), job.getSourcePartitionNames(),
                    job.getTmpPartitionIds(), job.getTxnId());
            GlobalStateMgr.getCurrentState().getEditLog().logInsertOverwriteStateChange(info, wal -> {});
        } finally {
            locker.unLockTableWithIntensiveDbLock(db.getId(), tableId, LockType.READ);
        }

        transferTo(InsertOverwriteJobState.OVERWRITE_RUNNING);
    }

    private long beginTransactionForDynamicOverwrite() throws Exception {
        GlobalTransactionMgr transactionMgr = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr();
        String label = MetaUtils.genInsertLabel(context.getExecutionId());
        TransactionState.LoadJobSourceType sourceType = TransactionState.LoadJobSourceType.INSERT_STREAMING;

        return transactionMgr.beginTransaction(
                dbId,
                Lists.newArrayList(tableId),
                label,
                new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.FE,
                        FrontendOptions.getLocalHostAddress()),
                sourceType,
                context.getExecTimeout(),
                context.getCurrentComputeResource());
    }

    private void createPartitionByValue(InsertStmt insertStmt) {
        AddPartitionClause addPartitionClause;
        if (insertStmt.getTargetPartitionNames() == null) {
            return;
        }
        if (insertStmt.isDynamicOverwrite()) {
            return;
        }
        OlapTable olapTable = (OlapTable) insertStmt.getTargetTable();
        List<List<String>> partitionValues = Lists.newArrayList();
        if (!olapTable.getPartitionInfo().isAutomaticPartition()) {
            return;
        }

        if (insertStmt.isSpecifyPartitionNames())  {
            // The specified partition must already exist; it does not need to be created.
            return;
        } else {
            // This is for insert overwrite t partition(k=v) values(...)
            List<Expr> partitionColValues = insertStmt.getTargetPartitionNames().getPartitionColValues();
            // Currently we only support overwriting one partition at a time
            List<String> firstValues = Lists.newArrayList();
            partitionValues.add(firstValues);
            for (Expr expr : partitionColValues) {
                if (expr instanceof LiteralExpr) {
                    firstValues.add(((LiteralExpr) expr).getStringValue());
                } else {
                    throw new SemanticException("Only support literal value for partition column.");
                }
            }
        }

        GlobalStateMgr state = GlobalStateMgr.getCurrentState();
        String targetDb = insertStmt.getDbName();
        Database db = state.getLocalMetastore().getDb(targetDb);
        try (AutoCloseableLock ignore = new AutoCloseableLock(new Locker(), db.getId(), Lists.newArrayList(olapTable.getId()),
                LockType.READ)) {
            addPartitionClause = AnalyzerUtils.getAddPartitionClauseFromPartitionValues(olapTable, partitionValues, false, null);
        } catch (AnalysisException ex) {
            LOG.warn(ex.getMessage(), ex);
            throw new RuntimeException(ex);
        }
        List<Long> sourcePartitionIds = job.getSourcePartitionIds();
        try {
            try (AutoCloseableLock ignore = new AutoCloseableLock(new Locker(), db.getId(), Lists.newArrayList(olapTable.getId()),
                    LockType.READ)) {
                AlterTableClauseAnalyzer analyzer = new AlterTableClauseAnalyzer(olapTable);
                analyzer.analyze(context, addPartitionClause);
            }
            state.getLocalMetastore().addPartitions(context, db, olapTable.getName(), addPartitionClause);
        } catch (Exception ex) {
            LOG.warn(ex.getMessage(), ex);
            throw new RuntimeException(ex);
        }
        PartitionDesc partitionDesc = addPartitionClause.getPartitionDesc();
        List<String> partitionNames;
        if (partitionDesc instanceof RangePartitionDesc) {
            partitionNames = ((RangePartitionDesc) partitionDesc).getPartitionNames();
        } else if (partitionDesc instanceof ListPartitionDesc) {
            partitionNames = ((ListPartitionDesc) partitionDesc).getPartitionNames();
        } else {
            throw new RuntimeException("Unsupported partitionDesc");
        }
        // addPartitions released its lock: a DROP TABLE / DROP PARTITION may have landed since, so collect the ids
        // under the target's lock and fail with a clear error instead of an NPE.
        try (AutoCloseableLock ignore = new AutoCloseableLock(new Locker(), db.getId(), Lists.newArrayList(olapTable.getId()),
                LockType.READ)) {
            if (db.getTable(olapTable.getId()) != olapTable) {
                throw new DmlException("table %s was dropped concurrently", olapTable.getName());
            }
            for (String partitionName : partitionNames) {
                Partition partition = olapTable.getPartition(partitionName);
                if (partition == null) {
                    throw new DmlException("partition %s of table %s was dropped concurrently",
                            partitionName, olapTable.getName());
                }
                if (!sourcePartitionIds.contains(partition.getId())) {
                    sourcePartitionIds.add(partition.getId());
                }
            }
        }
    }

    private void executeInsert() throws Exception {
        long insertStartTimestamp = System.currentTimeMillis();
        // should replan here because prepareInsert has changed the targetPartitionNames of insertStmt.
        // The re-plan creates a fresh ColumnRefFactory; lambda-argument -> ColumnRefOperator caches
        // live on the factory (see ColumnRefFactory.computeLambdaArgRefIfAbsent), so stale ids from
        // the first plan cannot leak into the second.
        try (var guard = context.bindScope()) {
            // For dynamic overwrite, set the txnId to insertStmt so that StatementPlanner.beginTransaction()
            // will skip creating a new transaction and reuse the one we created in prepare().
            if (job.isDynamicOverwrite() && job.getTxnId() > 0) {
                insertStmt.setTxnId(job.getTxnId());
            }
            ExecPlan newPlan = StatementPlanner.plan(insertStmt, context);
            job.setTxnId(insertStmt.getTxnId());
            // Static overwrite begins its transaction during planning. Persist the binding before
            // execution so recovery will not discard partitions of a committed transaction.
            if (!job.isDynamicOverwrite()) {
                InsertOverwriteStateChangeInfo info = new InsertOverwriteStateChangeInfo(job.getJobId(),
                        InsertOverwriteJobState.OVERWRITE_RUNNING, InsertOverwriteJobState.OVERWRITE_RUNNING,
                        job.getSourcePartitionIds(), job.getSourcePartitionNames(), job.getTmpPartitionIds(), job.getTxnId());
                GlobalStateMgr.getCurrentState().getEditLog().logInsertOverwriteStateChange(info, wal -> {});
            }
            // Use `handleDMLStmt` instead of `handleDMLStmtWithProfile` because cannot call `writeProfile` in
            // InsertOverwriteJobRunner.
            // InsertOverWriteJob is executed as below:
            // - StmtExecutor#handleDMLStmtWithProfile
            //    - StmtExecutor#executeInsert
            //  - StmtExecutor#handleInsertOverwrite#InsertOverwriteJobMgr#run
            //  - InsertOverwriteJobRunner#executeInsert
            //  - StmtExecutor#handleDMLStmt <- no call `handleDMLStmt` again.
            // `writeProfile` is called in `handleDMLStmt`, and no need call it again later.
            stmtExecutor.handleDMLStmt(newPlan, insertStmt);
        }
        insertElapse = System.currentTimeMillis() - insertStartTimestamp;
        if (context.getState().getStateType() == QueryState.MysqlStateType.ERR) {
            LOG.warn("insert overwrite failed. error message:{}", context.getState().getErrorMessage());
            throw new DmlException(context.getState().getErrorMessage());
        }
    }

    TransactionState getTransactionState() {
        if (job.getTxnId() <= 0) {
            return null;
        }
        return GlobalStateMgr.getCurrentState().getGlobalTransactionMgr()
                .getTransactionState(dbId, job.getTxnId());
    }

    void prepareWaitingVisible(TransactionState state) {
        synchronized (job) {
            prepareWaitingVisibleLocked(state);
        }
    }

    private void prepareWaitingVisibleLocked(TransactionState state) {
        if (job.getJobState() == InsertOverwriteJobState.OVERWRITE_WAITING_VISIBLE
                || job.getJobState() == InsertOverwriteJobState.OVERWRITE_SUCCESS) {
            return;
        }
        Preconditions.checkState(job.getJobState() == InsertOverwriteJobState.OVERWRITE_RUNNING);
        Preconditions.checkState(state.getTransactionStatus() == TransactionStatus.COMMITTED
                || state.getTransactionStatus() == TransactionStatus.VISIBLE);
        job.setCommitTime(state.getCommitTime());
        if (job.isDynamicOverwrite()) {
            Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
            if (db == null) {
                throw new PermanentOverwriteException("overwrite database " + dbId + " no longer exists");
            }
            Locker locker = new Locker();
            if (!locker.lockTableAndCheckDbExist(db, tableId, LockType.READ)) {
                throw new DmlException("database id:%s does not exist", dbId);
            }
            try {
                if (GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(dbId, tableId) == null) {
                    throw new PermanentOverwriteException("overwrite table " + tableId + " no longer exists");
                }
                OlapTable table = checkAndGetTable(db, tableId);
                List<Long> tempIds = new ArrayList<>();
                List<String> sourceNames = new ArrayList<>();
                List<Long> sourceIds = new ArrayList<>();
                Set<String> tempNames = collectDynamicTempPartitionNames(table, state, tableId, job.getTxnId());
                for (String tempName : tempNames) {
                    Partition tempPartition = table.getPartition(tempName, true);
                    if (tempPartition == null) {
                        throw new DmlException("temporary partition %s does not exist", tempName);
                    }
                    int separator = tempName.indexOf(AnalyzerUtils.PARTITION_NAME_PREFIX_SPLIT);
                    if (separator < 0) {
                        throw new DmlException("invalid dynamic overwrite partition name %s", tempName);
                    }
                    String sourceName = tempName.substring(separator + 1);
                    tempIds.add(tempPartition.getId());
                    sourceNames.add(sourceName);
                    Partition sourcePartition = table.getPartition(sourceName, false);
                    if (sourcePartition != null) {
                        sourceIds.add(sourcePartition.getId());
                    }
                }
                job.setTmpPartitionIds(tempIds);
                job.setSourcePartitionNames(sourceNames);
                job.setSourcePartitionIds(sourceIds);
            } finally {
                locker.unLockTableWithIntensiveDbLock(dbId, tableId, LockType.READ);
            }
        }
        InsertOverwriteStateChangeInfo info = new InsertOverwriteStateChangeInfo(job.getJobId(),
                InsertOverwriteJobState.OVERWRITE_RUNNING, InsertOverwriteJobState.OVERWRITE_WAITING_VISIBLE,
                job.getSourcePartitionIds(), job.getSourcePartitionNames(), job.getTmpPartitionIds(),
                job.getTxnId(), job.getCommitTime());
        GlobalStateMgr.getCurrentState().getEditLog().logInsertOverwriteStateChange(info, wal -> {});
        job.setJobState(InsertOverwriteJobState.OVERWRITE_WAITING_VISIBLE);
    }

    static Set<String> collectDynamicTempPartitionNames(OlapTable table, TransactionState state,
                                                         long tableId, long txnId) {
        Set<String> tempNames = new TreeSet<>(state.getCreatedPartitionNames(tableId));
        String txnPrefix = "txn" + txnId + AnalyzerUtils.PARTITION_NAME_PREFIX_SPLIT;
        TableCommitInfo commitInfo = state.getIdToTableCommitInfos().get(tableId);
        Set<Long> committedPhysicalIds = commitInfo == null ? Set.of()
                : commitInfo.getIdToPartitionCommitInfo().keySet();
        // After a Leader FE restart, reconstruct missing names from committed physical
        // partitions. A pre-split temporary partition with no committed data must not be promoted.
        for (Partition partition : table.getTempPartitions()) {
            if (partition.getName().startsWith(txnPrefix) && partition.getSubPartitions().stream()
                    .anyMatch(physical -> committedPhysicalIds.contains(physical.getId()))) {
                tempNames.add(partition.getName());
            }
        }
        return tempNames;
    }

    void finishVisible() throws Exception {
        Preconditions.checkState(job.getJobState() == InsertOverwriteJobState.OVERWRITE_WAITING_VISIBLE);
        if (replacementAlreadyApplied()) {
            InsertOverwriteStateChangeInfo info = new InsertOverwriteStateChangeInfo(job.getJobId(),
                    job.getJobState(), InsertOverwriteJobState.OVERWRITE_SUCCESS,
                    job.getSourcePartitionIds(), job.getSourcePartitionNames(), job.getTmpPartitionIds(), job.getTxnId());
            GlobalStateMgr.getCurrentState().getEditLog().logInsertOverwriteStateChange(info, wal -> {});
        } else {
            doCommit();
        }
        transferTo(InsertOverwriteJobState.OVERWRITE_SUCCESS);
    }

    private boolean replacementAlreadyApplied() {
        if (job.getTmpPartitionIds() == null || job.getTmpPartitionIds().isEmpty()) {
            return false;
        }
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (db == null) {
            return false;
        }
        try (AutoCloseableLock ignored = new AutoCloseableLock(
                new Locker(), db.getId(), Lists.newArrayList(tableId), LockType.READ)) {
            OlapTable table = checkAndGetTable(db, tableId);
            return job.getTmpPartitionIds().stream().allMatch(id -> {
                Partition partition = table.getPartition(id);
                return partition != null && table.getPartition(partition.getName(), false) == partition;
            });
        }
    }

    private void createTempPartitions() throws DdlException {
        if (job.isDynamicOverwrite()) {
            return;
        }
        long createPartitionStartTimestamp = System.currentTimeMillis();
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (db == null || !db.isExist()) {
            throw new DmlException("database id:%s does not exist", dbId);
        }
        if (!db.isExist()) {
            throw new DmlException("insert overwrite commit failed because locking db:%s failed", dbId);
        }
        OlapTable targetTable = checkAndGetTable(db, tableId);
        // acquire compute resource
        ComputeResource computeResource = context.getCurrentComputeResource();
        if (computeResource == null) {
            throw new DmlException("insert overwrite commit failed because no available resource");
        }
        PartitionUtils.createAndAddTempPartitionsForTable(db, targetTable, postfix,
                job.getSourcePartitionIds(), job.getTmpPartitionIds(), null,
                computeResource);
        createPartitionElapse = System.currentTimeMillis() - createPartitionStartTimestamp;
    }

    protected void gc() {
        LOG.info("insert overwrite job {} start to garbage collect", job.getJobId());

        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (db == null || !db.isExist()) {
            logFailedWithoutTargetTable();
            abortDynamicOverwriteTxnQuietly();
            return;
        }
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), tableId);
        if (table == null) {
            logFailedWithoutTargetTable();
            abortDynamicOverwriteTxnQuietly();
            return;
        }
        Preconditions.checkState(table instanceof OlapTable);
        OlapTable targetTable = (OlapTable) table;

        // For dynamic overwrite, the temp partition names come from the load transaction,
        // and the transaction may still be finalizing. The wait polls with sleeps, so run
        // it before taking the table lock; it only reads transaction state.
        if (job.isDynamicOverwrite() && insertStmt != null && job.getTxnId() > 0) {
            try {
                waitTransactionSettled();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                LOG.warn("interrupted while waiting for insert overwrite transaction {} to settle", job.getTxnId(), e);
            } catch (Exception e) {
                LOG.warn("failed to wait for insert overwrite transaction {} to settle", job.getTxnId(), e);
            }
        }

        Set<Tablet> sourceTablets = Sets.newHashSet();
        Locker locker = new Locker();
        if (!locker.lockTableAndCheckDbExist(db, tableId, LockType.WRITE)) {
            throw new DmlException("insert overwrite commit failed because locking db:%s failed", dbId);
        }
        try {
            // Drop temp partitions by partition IDs (for non-dynamic overwrite)
            List<String> partitionNamesToDrop = new ArrayList<>();
            if (job.getTmpPartitionIds() != null) {
                for (long pid : job.getTmpPartitionIds()) {
                    // A temp partition that was already swapped in keeps its id and is live now, so leave it alone.
                    if (!targetTable.isTempPartition(pid)) {
                        continue;
                    }
                    LOG.info("drop temp partition:{}", pid);
                    Partition partition = targetTable.getPartition(pid);
                    if (partition != null) {
                        collectTabletsFromPartition(partition, sourceTablets);
                        partitionNamesToDrop.add(partition.getName());
                    } else {
                        LOG.warn("partition {} is null", pid);
                    }
                }
            }

            // Drop temp partitions for dynamic overwrite
            if (job.isDynamicOverwrite()) {
                List<String> tmpPartitions = getDynamicOverwriteTempPartitions(targetTable);
                List<Long> tmpPartitionIds = new ArrayList<>();
                for (String partitionName : tmpPartitions) {
                    Partition partition = targetTable.getPartition(partitionName, true);
                    if (partition != null) {
                        collectTabletsFromPartition(partition, sourceTablets);
                        partitionNamesToDrop.add(partitionName);
                        tmpPartitionIds.add(partition.getId());
                    }
                }
                job.setTmpPartitionIds(tmpPartitionIds);
            }

            InsertOverwriteStateChangeInfo info = new InsertOverwriteStateChangeInfo(job.getJobId(), job.getJobState(),
                    OVERWRITE_FAILED, job.getSourcePartitionIds(), job.getSourcePartitionNames(),
                    job.getTmpPartitionIds(), job.getTxnId());
            GlobalStateMgr.getCurrentState().getEditLog().logInsertOverwriteStateChange(info, wal -> {
                for (String pName : partitionNamesToDrop) {
                    targetTable.dropTempPartition(pName, true);
                }
            });
        } catch (Exception e) {
            LOG.warn("exception when gc insert overwrite job.", e);
            throw new DmlException("failed to journal insert overwrite cleanup", e);
        } finally {
            locker.unLockTableWithIntensiveDbLock(db.getId(), tableId, LockType.WRITE);
        }

        // Mark all source tablet ids force delete to drop it directly on BE. Best-effort
        // in-memory hints, no table lock needed.
        try {
            GlobalStateMgr.getCurrentState().getTabletInvertedIndex().markTabletsForceDelete(sourceTablets);
        } catch (Exception e) {
            LOG.warn("failed to mark discarded overwrite tablets for deletion, job {}", job.getJobId(), e);
        }

        abortDynamicOverwriteTxnQuietly();
    }

    private void logFailedWithoutTargetTable() {
        InsertOverwriteStateChangeInfo info = new InsertOverwriteStateChangeInfo(job.getJobId(), job.getJobState(),
                OVERWRITE_FAILED, job.getSourcePartitionIds(), job.getSourcePartitionNames(),
                job.getTmpPartitionIds(), job.getTxnId());
        GlobalStateMgr.getCurrentState().getEditLog().logInsertOverwriteStateChange(info, wal -> {});
    }

    // Abort the transaction created in prepare() for a dynamic overwrite job, if any.
    // It needs only dbId and txnId and takes transaction manager locks, so it must be
    // called without the table lock held, and it works even when the target db/table
    // has been dropped concurrently.
    private void abortDynamicOverwriteTxnQuietly() {
        if (!job.isDynamicOverwrite() || job.getTxnId() <= 0) {
            return;
        }
        TransactionState state = getTransactionState();
        if (state != null && (state.getTransactionStatus() == TransactionStatus.COMMITTED
                || state.getTransactionStatus() == TransactionStatus.VISIBLE)) {
            return;
        }
        try {
            GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().abortTransaction(
                    dbId, job.getTxnId(), "insert overwrite job failed");
            LOG.info("dynamic overwrite job {} aborted transaction {}", job.getJobId(), job.getTxnId());
        } catch (Exception e) {
            LOG.warn("failed to abort transaction {} for dynamic overwrite job {}: {}",
                    job.getTxnId(), job.getJobId(), e.getMessage());
        }
    }

    /**
     * Get temp partitions for dynamic overwrite during GC.
     * Combines names recorded in transaction state with a catalog prefix scan. The latter is needed
     * both after FE restart and when pre-split created a temporary partition before the BE reported it
     * through the dynamic-partition RPC.
     */
    List<String> getDynamicOverwriteTempPartitions(OlapTable targetTable) {
        if (job.getTxnId() <= 0) {
            LOG.info("dynamic overwrite job {} cancelled before prepare phase, no temp partitions to clean up",
                    job.getJobId());
            return List.of();
        }

        Set<String> tmpPartitionNames = new LinkedHashSet<>();
        if (insertStmt != null) {
            try {
                tmpPartitionNames.addAll(getTempPartitionNamesFromTxnState());
            } catch (Exception e) {
                LOG.warn("failed to get temp partitions from transaction {} for dynamic overwrite job {}",
                        job.getTxnId(), job.getJobId(), e);
            }
        }

        String tempPartitionPrefix = "txn" + job.getTxnId() + "_";
        targetTable.getTempPartitions().stream()
                .map(Partition::getName)
                .filter(name -> name.startsWith(tempPartitionPrefix))
                .forEach(tmpPartitionNames::add);
        LOG.info("dynamic overwrite job {} drop temp partitions with prefix '{}': {}",
                job.getJobId(), tempPartitionPrefix, tmpPartitionNames);
        return new ArrayList<>(tmpPartitionNames);
    }

    // Wait until the load transaction of a dynamic overwrite job is no longer running,
    // so that getCreatedPartitionNames() below returns the complete list. This polls
    // with sleeps and only reads transaction state, so it must be called before the
    // table lock is taken.
    private void waitTransactionSettled() throws InterruptedException {
        int waitTimes = 10;
        while (true) {
            TransactionState txnState = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr()
                    .getTransactionState(dbId, job.getTxnId());
            if (txnState == null) {
                throw new DmlException("transaction state is null dbId:%s, txnId:%s", dbId, job.getTxnId());
            }
            if (!txnState.isRunning() || --waitTimes <= 0) {
                return;
            }
            Thread.sleep(200);
        }
    }

    private List<String> getTempPartitionNamesFromTxnState() {
        TransactionState txnState = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr()
                .getTransactionState(dbId, job.getTxnId());
        if (txnState == null) {
            throw new DmlException("transaction state is null dbId:%s, txnId:%s", dbId, job.getTxnId());
        }
        List<String> tmpPartitionNames = txnState.getCreatedPartitionNames(tableId);
        LOG.info("dynamic overwrite job {} drop tmpPartitionNames:{}", job.getJobId(), tmpPartitionNames);
        return tmpPartitionNames;
    }

    private void collectTabletsFromPartition(Partition partition, Set<Tablet> tablets) {
        for (PhysicalPartition subPartition : partition.getSubPartitions()) {
            for (MaterializedIndex index : subPartition.getAllMaterializedIndices(IndexExtState.ALL)) {
                tablets.addAll(index.getTablets());
            }
        }
    }

    protected void replayGC() {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (db == null) {
            return;
        }
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), tableId);
        if (table == null) {
            return;
        }
        OlapTable targetTable = (OlapTable) table;
        Locker locker = new Locker();
        if (!locker.lockTableAndCheckDbExist(db, tableId, LockType.WRITE)) {
            return;
        }
        try {
            if (job.getTmpPartitionIds() != null) {
                for (long pid : job.getTmpPartitionIds()) {
                    if (!targetTable.isTempPartition(pid)) {
                        continue;
                    }
                    LOG.info("drop temp partition:{}", pid);
                    Partition partition = targetTable.getPartition(pid);
                    if (partition != null) {
                        targetTable.dropTempPartition(partition.getName(), true);
                    } else {
                        LOG.warn("partition {} is null", pid);
                    }
                }
            }
        } finally {
            locker.unLockTableWithIntensiveDbLock(db.getId(), tableId, LockType.WRITE);
        }
    }

    /**
     * Acquires the target table's WRITE lock for {@link #doCommit}, waiting out a concurrent tablet
     * reshard. Returns holding that lock.
     *
     * <p>A tablet reshard (a load's pre-split, or the background split/merge daemon) holds
     * {@code TABLET_RESHARD} until it finishes, and it cannot be aborted once it has left PENDING.
     * Failing the commit for that would throw away everything this overwrite already wrote, so wait
     * instead. Only {@code TABLET_RESHARD} is waited out: it changes no schema and is designed to
     * coexist with DML. Every other non-NORMAL state (SCHEMA_CHANGE, ROLLUP, ...) can change the
     * schema or index metadata this job's temporary partitions and already-built insert plan were
     * derived from, so committing after it finished could target a layout that no longer matches —
     * those return immediately and the caller's own state check fails the commit, exactly as before.
     * So does a reshard that outlasts the load's remaining budget.
     *
     * <p>The state is only ever read under the WRITE lock — {@code OlapTable.state} is a plain field,
     * not volatile — and the table is re-resolved by id on every attempt so a concurrent drop cannot
     * be missed. The lock is never held across the sleep: a reshard job needs it to restore NORMAL.
     *
     * <p>One case this does NOT rescue, and it is pre-existing rather than introduced here. A reshard
     * job captures its cleanup watermark at the END of its RUNNING phase, not when it is admitted
     * ({@code SplitTabletJob#runRunningJob}), so a load transaction opened after a pre-split wait timed
     * out can still fall below that watermark. Its CLEANING phase then waits for that transaction to
     * become visible, while this loop waits for CLEANING to restore NORMAL. The transaction does become
     * visible eventually, so this resolves rather than deadlocks — but if publish is slow enough that the
     * transaction is still merely COMMITTED (a state the statement executor already reports as a
     * successful load) when this deadline expires, the commit fails after its data was written. Before
     * this wait existed that case failed immediately instead, so waiting is strictly better.
     *
     * <p>Dynamic overwrite is not immune to that window either, despite registering its transaction in
     * the job's cleanup-exclusion set: that exclusion is revoked as soon as its pre-split wait returns
     * ({@code PreSplitFlow}), because it is only sound while the transaction is known not to be writing.
     * Excluding a transaction that is writing would let CLEANING unregister the resharding tablets
     * underneath it. So the exclusion set cannot close this window for any route by construction —
     * closing it properly means scoping the reshard state to the partition being resharded, so an
     * overwrite's commit does not depend on a table-wide state at all. That is a separate fix.
     */
    private void lockForCommitWaitingOutReshard(Database db, Locker locker) {
        // The load's REMAINING budget, not a fresh timeout: planning and writing already spent part of
        // it. ConnectContext.getExecTimeout() honors a statement-level timeout property and excludes
        // query-queue waiting time, matching the normal timeout checker. Replay and test callers have
        // no context and no budget, so they never wait.
        //
        // A cancelled statement also stops waiting, so the request is released instead of sitting here
        // for the rest of its budget: by this point the data is written and the coordinator has already
        // finished, so nothing else interrupts this thread. It has to be isStatementCancelled() rather
        // than isKilled() -- the routes that matter for an overwrite all call kill(false, ...), which
        // leaves isKilled false: KILL QUERY, a cancelled MV TaskRun (TaskRunManager) and a closed client
        // (MySQLReadListener).
        Instant deadline = context == null
                ? Instant.EPOCH
                : context.getStartTimeInstant().plusSeconds(context.getExecTimeout());
        while (true) {
            if (!locker.lockTableAndCheckDbExist(db, tableId, LockType.WRITE)) {
                throw new DmlException("insert overwrite commit failed because locking db:%s failed", dbId);
            }
            OlapTable.OlapTableState state;
            try {
                if (GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(dbId, tableId) == null) {
                    throw new PermanentOverwriteException("overwrite table " + tableId + " no longer exists");
                }
                state = checkAndGetTable(db, tableId).getState();
            } catch (Throwable resolveFailure) {
                locker.unLockTableWithIntensiveDbLock(db.getId(), tableId, LockType.WRITE);
                throw resolveFailure;
            }
            if (state != OlapTable.OlapTableState.TABLET_RESHARD
                    || !Instant.now().isBefore(deadline)
                    || (context != null && context.isStatementCancelled())) {
                return;
            }
            locker.unLockTableWithIntensiveDbLock(db.getId(), tableId, LockType.WRITE);
            LOG.info("insert overwrite job {} waiting for table {} to leave {} before committing",
                    job.getJobId(), tableId, state);
            try {
                Thread.sleep(COMMIT_TABLE_STATE_POLL_INTERVAL_MS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                if (!locker.lockTableAndCheckDbExist(db, tableId, LockType.WRITE)) {
                    throw new DmlException("insert overwrite commit failed because locking db:%s failed", dbId);
                }
                return;
            }
        }
    }

    protected void doCommit() {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (db == null) {
            throw new PermanentOverwriteException("overwrite database " + dbId + " no longer exists");
        }
        OlapTable tmpTargetTable = null;
        InsertOverwriteJobStats stats = new InsertOverwriteJobStats();
        stats.setSourcePartitionIds(job.getSourcePartitionIds());
        stats.setTargetPartitionIds(job.getTmpPartitionIds());
        Set<Tablet> sourceTablets = Sets.newHashSet();

        Locker locker = new Locker();
        lockForCommitWaitingOutReshard(db, locker);
        try {
            // try exception to release write lock finally
            if (GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(dbId, tableId) == null) {
                throw new PermanentOverwriteException("overwrite table " + tableId + " no longer exists");
            }
            final OlapTable targetTable = checkAndGetTable(db, tableId);
            if (targetTable.getState() != OlapTable.OlapTableState.NORMAL) {
                throw new DmlException("table state is %s, please wait to insert overwrite until table state is normal",
                        targetTable.getState());
            }
            tmpTargetTable = targetTable;
            List<String> sourcePartitionNames = job.getSourcePartitionNames();
            if (sourcePartitionNames == null || sourcePartitionNames.isEmpty()) {
                sourcePartitionNames = new ArrayList<>();
                for (Long partitionId : job.getSourcePartitionIds()) {
                    Partition partition = targetTable.getPartition(partitionId);
                    if (partition == null) {
                        throw sourcePartitionMissing(targetTable, "id " + partitionId);
                    } else {
                        sourcePartitionNames.add(partition.getName());
                    }
                }
            }
            List<Long> tmpPartitionIds = job.getTmpPartitionIds();
            if (tmpPartitionIds == null) {
                throw new DmlException("tmp partitions are empty for job:%s", job.getJobId());
            }
            List<String> tmpPartitionNames = tmpPartitionIds.stream()
                    .map(partitionId -> {
                        Partition partition = targetTable.getPartition(partitionId);
                        if (partition == null) {
                            throw new PermanentOverwriteException("temp partition id:" + partitionId
                                    + " does not exist");
                        }
                        return partition.getName();
                    })
                    .collect(Collectors.toList());
            collectExistingSourceTablets(targetTable, sourcePartitionNames, sourceTablets);
            long sumSourceRows = job.getSourcePartitionIds().stream()
                    .mapToLong(p -> targetTable.mayGetPartition(p).stream().mapToLong(Partition::getRowCount).sum())
                    .sum();
            stats.setSourceRows(sumSourceRows);

            LOG.info("overwrite job {} replace source partitions:{} to tmp partitions:{}", job.getJobId(),
                    sourcePartitionNames, tmpPartitionNames);
            TransactionState visibleTxn = getTransactionState();
            if (visibleTxn == null || visibleTxn.getTransactionStatus() != TransactionStatus.VISIBLE) {
                throw new DmlException("overwrite transaction %s is not VISIBLE", job.getTxnId());
            }
            PartitionInfo partitionInfo = targetTable.getPartitionInfo();
            if (partitionInfo.isRangePartition() || partitionInfo.getType() == PartitionType.LIST) {
                if (job.isDynamicOverwrite()) {
                    TransactionState txnState = visibleTxn;
                    tmpPartitionNames = new ArrayList<>(collectDynamicTempPartitionNames(
                            targetTable, txnState, tableId, job.getTxnId()));

                    List<Long> dynamicSourcePartitionIds = new ArrayList<>();
                    for (String tempPartitionName : tmpPartitionNames) {
                        String oldPartitionName = tempPartitionName.substring(
                                tempPartitionName.indexOf(AnalyzerUtils.PARTITION_NAME_PREFIX_SPLIT) + 1);
                        Partition oldPartition = targetTable.getPartition(oldPartitionName, false);
                        if (oldPartition != null) {
                            dynamicSourcePartitionIds.add(oldPartition.getId());
                        }
                    }

                    // Collect target partition IDs for stats (the new temp partitions)
                    List<Long> dynamicTargetPartitionIds = tmpPartitionNames.stream()
                            .map(name -> {
                                Partition partition = targetTable.getPartition(name, true);
                                if (partition == null) {
                                    throw new PermanentOverwriteException("temp partition " + name + " does not exist");
                                }
                                return partition.getId();
                            })
                            .collect(Collectors.toList());

                    job.setTmpPartitionIds(dynamicTargetPartitionIds);
                    tmpPartitionIds = dynamicTargetPartitionIds;

                    if (stats.getSourcePartitionIds().isEmpty()) {
                        stats.setSourcePartitionIds(dynamicSourcePartitionIds);
                    }

                    if (stats.getTargetPartitionIds().isEmpty()) {
                        stats.setTargetPartitionIds(dynamicTargetPartitionIds);
                    }

                    if (stats.getSourceRows() == 0) {
                        // Recalculate sumSourceRows for dynamic overwrite
                        sumSourceRows = dynamicSourcePartitionIds.stream()
                                .mapToLong(pid -> targetTable.mayGetPartition(pid).stream()
                                        .mapToLong(Partition::getRowCount).sum())
                                .sum();
                        stats.setSourceRows(sumSourceRows);
                    }
                    LOG.info("dynamic overwrite job {} replace tmpPartitionNames:{}", job.getJobId(), tmpPartitionNames);
                    // replaceMatchPartitions swaps by name only; refuse a swap that would leave two formal
                    // partitions with overlapping ranges, which reads and later loads cannot tell apart
                    targetTable.checkReplaceMatchPartitions(tmpPartitionNames);
                    ensureTempPartitionsVisible(targetTable, tmpPartitionIds);
                } else {
                    ensureTempPartitionsVisible(targetTable, tmpPartitionIds);
                    targetTable.checkReplaceTempPartitions(sourcePartitionNames, tmpPartitionNames, true);
                }
            } else if (partitionInfo instanceof SinglePartitionInfo) {
                ensureTempPartitionsVisible(targetTable, tmpPartitionIds);
            } else {
                throw new DdlException("partition type " + partitionInfo.getType() + " is not supported");
            }

            InsertOverwriteStateChangeInfo info = new InsertOverwriteStateChangeInfo(job.getJobId(), job.getJobState(),
                    InsertOverwriteJobState.OVERWRITE_SUCCESS, job.getSourcePartitionIds(), job.getSourcePartitionNames(),
                    job.getTmpPartitionIds(), job.getTxnId());
            final List<String> finalSourcePartitionNames = sourcePartitionNames;
            final List<String> finalTmpPartitionNames = tmpPartitionNames;
            GlobalStateMgr.getCurrentState().getEditLog().logInsertOverwriteStateChange(info, wal -> {
                replacePartition(targetTable, finalSourcePartitionNames, finalTmpPartitionNames);
                dropUnusedDynamicOverwriteTempPartitions(targetTable);
            });

            targetTable.lastSchemaUpdateTime.set(System.nanoTime());
        } catch (Exception e) {
            LOG.warn("replace partitions failed when insert overwrite into dbId:{}, tableId:{}",
                    job.getTargetDbId(), job.getTargetTableId(), e);
            throw new DmlException("%s", e, buildReplacePartitionsFailedMessage(e));
        } finally {
            locker.unLockTableWithIntensiveDbLock(db.getId(), tableId, LockType.WRITE);
        }

        postCommit(tmpTargetTable, sourceTablets, stats);

        // trigger listeners after insert overwrite committed, trigger listeners after
        // write unlock to avoid holding lock too long
        GlobalStateMgr.getCurrentState().getOperationListenerBus()
                .onInsertOverwriteJobCommitFinish(db, tmpTargetTable, stats);
    }

    void collectExistingSourceTablets(OlapTable targetTable, List<String> sourcePartitionNames,
                                      Set<Tablet> sourceTablets) {
        for (String name : sourcePartitionNames) {
            Partition partition = targetTable.getPartition(name);
            if (partition == null) {
                if (!job.isDynamicOverwrite()) {
                    throw sourcePartitionMissing(targetTable, "'" + name + "'");
                }
                // A dynamic overwrite can create a new formal partition. There are no old
                // tablets to collect for that name before replaceMatchPartitions().
                continue;
            }
            for (PhysicalPartition subPartition : partition.getSubPartitions()) {
                for (MaterializedIndex index : subPartition.getAllMaterializedIndices(IndexExtState.ALL)) {
                    sourceTablets.addAll(index.getTablets());
                }
            }
        }
    }

    // Post-commit follow-up. The partition swap is already durable in the journal, so
    // nothing here may fail the job: an exception escaping doCommit() at this point
    // would route the job to gc(), which would drop the partitions that just became
    // live. None of this work needs the table WRITE lock.
    private void postCommit(OlapTable targetTable, Set<Tablet> sourceTablets, InsertOverwriteJobStats stats) {
        // mark all source tablet ids force delete to drop it directly on BE, not to
        // move it to trash. The marks are best-effort in-memory hints consumed by
        // ReportHandler only after the recycle bin erases the swapped-out partitions,
        // which happens far later than this point.
        GlobalStateMgr.getCurrentState().getTabletInvertedIndex().markTabletsForceDelete(sourceTablets);

        // Collect partition tablet row counts for statistics sampling
        com.google.common.collect.Table<Long, Long, Long> partitionTabletRowCounts = HashBasedTable.create();
        try (AutoCloseableLock ignore =
                new AutoCloseableLock(new Locker(), dbId, Lists.newArrayList(tableId), LockType.READ)) {
            long sumTargetRows = 0;
            if (job.getTxnId() > 0) {
                TransactionState txnState = GlobalStateMgr.getCurrentState()
                        .getGlobalTransactionMgr()
                        .getTransactionState(dbId, job.getTxnId());
                if (txnState != null) {
                    // Get target rows from TxnCommitAttachment
                    if (txnState.getTxnCommitAttachment() != null) {
                        TxnCommitAttachment attachment = txnState.getTxnCommitAttachment();
                        if (attachment instanceof InsertTxnCommitAttachment) {
                            sumTargetRows = ((InsertTxnCommitAttachment) attachment).getLoadedRows();
                        }
                    }

                    // Collect tablet row counts from TableCommitInfo for statistics sampling
                    TableCommitInfo tableCommitInfo = txnState.getIdToTableCommitInfos().get(tableId);
                    if (tableCommitInfo != null) {
                        for (var entry : tableCommitInfo.getIdToPartitionCommitInfo().entrySet()) {
                            long physicalPartitionId = entry.getKey();
                            PartitionCommitInfo partitionCommitInfo = entry.getValue();
                            Map<Long, TabletStatPB> tabletStats = partitionCommitInfo.getTabletStats();

                            PhysicalPartition physicalPartition = targetTable.getPhysicalPartition(physicalPartitionId);
                            if (physicalPartition != null) {
                                Partition partition = targetTable.getPartition(physicalPartition.getParentId());
                                if (partition != null && !tabletStats.isEmpty() &&
                                        stats.getTargetPartitionIds().contains(partition.getId())) {
                                    long partitionId = partition.getId();
                                    tabletStats.forEach((tabletId, stat) -> {
                                        if (stat != null && stat.numRows != null) {
                                            partitionTabletRowCounts.put(partitionId, tabletId, stat.numRows);
                                        }
                                    });
                                }
                            }
                        }
                    }
                }
            }

            if (sumTargetRows == 0) {
                LOG.warn("TxnCommitAttachment is null or invalid, fallback to partition.getRowCount() for " +

                        "table_id={}, partition_ids={}, txn_id={}",
                        tableId, job.getTmpPartitionIds(), job.getTxnId());

                sumTargetRows = job.getTmpPartitionIds().stream()
                        .mapToLong(p -> targetTable.mayGetPartition(p).stream().mapToLong(Partition::getRowCount).sum())
                        .sum();
            }

            stats.setTargetRows(sumTargetRows);
            stats.setPartitionTabletRowCounts(partitionTabletRowCounts);

            // ColocateTableIndex self-protects with its own lock, and for lake tables this
            // ends with a StarOS RPC, so it must not run under the table WRITE lock; the
            // table READ lock is enough for the shard group reads (same locking as
            // StarMgrMetaSyncer.syncTableColocationInfo).
            GlobalStateMgr.getCurrentState().getColocateTableIndex().updateLakeTableColocationInfo(targetTable,
                    true /* isJoin */, null /* expectGroupId */);
        } catch (Exception e) {
            // log an error if post-commit work failed, insert overwrite already succeeded
            LOG.error("insert overwrite post-commit work failed for dbId:{}, tableId:{}, the job still succeeds",
                    dbId, tableId, e);
        }
    }

    // Nothing stops a source partition from disappearing between prepare() and the swap: DROP PARTITION,
    // RENAME PARTITION and the partition TTL / dynamic partition schedulers do not wait for a running
    // INSERT OVERWRITE. The hint tells the user where to look instead of surfacing a NullPointerException.
    private static DmlException sourcePartitionMissing(OlapTable targetTable, String partitionDesc) {
        String message = String.format("partition %s of table '%s' no longer exists. Check whether it was dropped " +
                "or renamed while the INSERT OVERWRITE was running", partitionDesc, targetTable.getName());
        if (DynamicPartitionUtil.isTTLPartitionTable(targetTable)
                || DynamicPartitionUtil.isDynamicPartitionTable(targetTable)) {
            message += ". The table has partition TTL or dynamic partition configured, so also check whether " +
                    "the partition is still within the retention range";
        }
        return new PermanentOverwriteException(message);
    }

    static boolean isPermanentReplacementFailure(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof PermanentOverwriteException) {
                return true;
            }
        }
        return false;
    }

    private static final class PermanentOverwriteException extends DmlException {
        private PermanentOverwriteException(String message) {
            super(message);
        }
    }

    private static String buildReplacePartitionsFailedMessage(Throwable throwable) {
        String detail = null;
        for (Throwable current = throwable; current != null; current = current.getCause()) {
            if (current.getMessage() != null && !current.getMessage().isEmpty()) {
                detail = current.getMessage();
            }
        }
        if (detail == null) {
            return "replace partitions failed";
        }
        return "replace partitions failed: " + detail;
    }

    private void replacePartition(OlapTable targetTable,
                                  List<String> sourcePartitionNames,
                                  List<String> tmpPartitionNames) {
        PartitionInfo partitionInfo = targetTable.getPartitionInfo();
        if (partitionInfo.isRangePartition() || partitionInfo.getType() == PartitionType.LIST) {
            if (job.isDynamicOverwrite()) {
                targetTable.replaceMatchPartitions(dbId, tmpPartitionNames);
            } else {
                targetTable.replaceTempPartitionsWithoutCheck(dbId, sourcePartitionNames, tmpPartitionNames,  false);
            }
        } else {
            targetTable.replacePartition(dbId, sourcePartitionNames.get(0), tmpPartitionNames.get(0));
        }
    }

    /**
     * Sampling and the actual load use separate source snapshots. If rows for a sampled partition
     * disappear before the load starts, its pre-created temporary partition is never registered in
     * transaction state and therefore is not promoted. Drop every transaction-scoped temporary
     * partition left after the successful replacement.
     */
    void dropUnusedDynamicOverwriteTempPartitions(OlapTable targetTable) {
        if (!job.isDynamicOverwrite() || job.getTxnId() <= 0) {
            return;
        }
        String tempPartitionPrefix = "txn" + job.getTxnId() + "_";
        List<String> unusedPartitionNames = targetTable.getTempPartitions().stream()
                .map(Partition::getName)
                .filter(name -> name.startsWith(tempPartitionPrefix))
                .toList();
        for (String partitionName : unusedPartitionNames) {
            targetTable.dropTempPartition(partitionName, true);
        }
        if (!unusedPartitionNames.isEmpty()) {
            LOG.info("dynamic overwrite job {} dropped unused pre-split temp partitions: {}",
                    job.getJobId(), unusedPartitionNames);
        }
    }

    protected void replayCommit() {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (db == null) {
            return;
        }
        Locker locker = new Locker();
        if (!locker.lockTableAndCheckDbExist(db, tableId, LockType.WRITE)) {
            return;
        }
        try {
            final OlapTable targetTable = checkAndGetTable(db, tableId);
            List<String> tmpPartitionNames = job.getTmpPartitionIds().stream()
                    .map(partitionId -> targetTable.getPartition(partitionId).getName())
                    .toList();
            replacePartition(targetTable, job.getSourcePartitionNames(), tmpPartitionNames);
            dropUnusedDynamicOverwriteTempPartitions(targetTable);
        } finally {
            locker.unLockTableWithIntensiveDbLock(db.getId(), tableId, LockType.WRITE);
        }
    }

    private void prepareInsert() {
        Preconditions.checkState(job.getJobState() == InsertOverwriteJobState.OVERWRITE_RUNNING);
        Preconditions.checkState(insertStmt != null);

        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (db == null) {
            throw new DmlException("database id:%s does not exist", dbId);
        }
        Locker locker = new Locker();
        if (!locker.lockTableAndCheckDbExist(db, tableId, LockType.READ)) {
            throw new DmlException("insert overwrite commit failed because locking db:%s failed", dbId);
        }
        try {
            OlapTable targetTable = checkAndGetTable(db, tableId);
            if (job.getTmpPartitionIds().stream().anyMatch(id -> targetTable.getPartition(id) == null)) {
                throw new DmlException("partitions changed during insert");
            }
            List<String> tmpPartitionNames = job.getTmpPartitionIds().stream()
                    .map(partitionId -> targetTable.getPartition(partitionId).getName())
                    .collect(Collectors.toList());
            PartitionRef partitionNames = new PartitionRef(tmpPartitionNames, true, NodePosition.ZERO);
            // change the TargetPartitionNames from source partitions to new tmp partitions
            // should replan when load data
            if (insertStmt.getTargetPartitionNames() == null) {
                insertStmt.setPartitionNotSpecifiedInOverwrite(true);
            }
            if (!job.isDynamicOverwrite()) {
                insertStmt.setTargetPartitionNames(partitionNames);
                insertStmt.setTargetPartitionIds(job.getTmpPartitionIds());
            }
            insertStmt.setOverwrite(false);
            insertStmt.setIsFromOverwrite(true);
            insertStmt.setSystem(true);

        } catch (Exception e) {
            throw new DmlException("prepareInsert exception", e);
        } finally {
            locker.unLockTableWithIntensiveDbLock(db.getId(), tableId, LockType.READ);
        }
    }

    private OlapTable checkAndGetTable(Database db, long tableId) {
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), tableId);
        if (table == null) {
            throw new DmlException("table:% does not exist in database:%s", tableId, db.getFullName());
        }
        Preconditions.checkState(table instanceof OlapTable);
        return (OlapTable) table;
    }

    protected void testDoCommit() {
        doCommit();
    }

    protected void ensureTempPartitionsVisible(OlapTable targetTable, List<Long> partitionIds) {
        if (partitionIds == null) {
            return;
        }
        for (Long partitionId : partitionIds) {
            if (partitionId == null) {
                continue;
            }
            Partition partition = targetTable.getPartition(partitionId);
            if (partition == null) {
                throw new PermanentOverwriteException("temp partition id:" + partitionId + " does not exist");
            }
            for (PhysicalPartition physicalPartition : partition.getSubPartitions()) {
                if (hasCommittedNotVisible(physicalPartition.getId())) {
                    throw new DmlException("temp partition %s still has committed transactions not visible",
                            partition.getName());
                }
            }
        }
    }

    protected boolean hasCommittedNotVisible(long partitionId) {
        return GlobalStateMgr.getCurrentState().getGlobalTransactionMgr()
                .existCommittedTxns(dbId, tableId, partitionId);
    }
}
