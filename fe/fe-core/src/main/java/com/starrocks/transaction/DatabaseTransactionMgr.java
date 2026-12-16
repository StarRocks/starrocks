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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/transaction/DatabaseTransactionMgr.java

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

package com.starrocks.transaction;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Joiner;
import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.LocalTablet;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PartitionInfo;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.Replica;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.Tablet;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.DuplicatedRequestException;
import com.starrocks.common.LabelAlreadyUsedException;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.common.Pair;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.TraceManager;
import com.starrocks.common.util.DebugUtil;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.common.util.concurrent.lock.LockTimeoutException;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.lake.LakeTableHelper;
import com.starrocks.load.loadv2.ManualLoadTxnCommitAttachment;
import com.starrocks.load.routineload.KafkaProgress;
import com.starrocks.load.routineload.RLTaskTxnCommitAttachment;
import com.starrocks.memory.estimate.Estimator;
import com.starrocks.metric.MetricRepo;
import com.starrocks.metric.TableMetricsEntity;
import com.starrocks.metric.TableMetricsRegistry;
import com.starrocks.persist.EditLog;
import com.starrocks.persist.WALApplier;
import com.starrocks.persist.metablock.SRMetaBlockException;
import com.starrocks.persist.metablock.SRMetaBlockWriter;
import com.starrocks.replication.ReplicationTxnCommitAttachment;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.sql.analyzer.FeNameFormat;
import com.starrocks.task.AgentBatchTask;
import com.starrocks.task.AgentTaskExecutor;
import com.starrocks.task.ClearTransactionTask;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.warehouse.cngroup.ComputeResource;
import io.opentelemetry.api.trace.Span;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.LongPredicate;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import javax.validation.constraints.NotNull;

import static com.starrocks.common.ErrorCode.ERR_LOCK_ERROR;
import static com.starrocks.common.ErrorCode.ERR_NO_ROWS_IMPORTED;

/**
 * Transaction Manager in database level, as a component in GlobalTransactionMgr
 * DatabaseTransactionMgr mainly be responsible for the following content:
 * 1. provide read/write lock in database level
 * 2. provide basic txn infos interface in database level to GlobalTransactionMgr
 * 3. do some transaction management, such as add/update/delete transaction.
 * Attention: all api in DatabaseTransactionMgr should be only invoked by GlobalTransactionMgr
 */

public class DatabaseTransactionMgr {
    public static final String TXN_TIMEOUT_BY_MANAGER = "timeout by txn manager";
    private static final Logger LOG = LogManager.getLogger(DatabaseTransactionMgr.class);
    private final TransactionStateListenerFactory stateListenerFactory = new TransactionStateListenerFactory();
    private final TransactionLogApplierFactory txnLogApplierFactory = new TransactionLogApplierFactory();
    private final GlobalStateMgr globalStateMgr;
    private final EditLog editLog;

    // The id of the database that shapeless.the current transaction manager is responsible for
    private final long dbId;

    /*
     * transactionLock is used to control the access to database transaction manager data
     * Modifications to the following multiple data structures must be protected by this lock
     * */
    private final ReentrantReadWriteLock transactionLock = new ReentrantReadWriteLock(true);

    // count the number of running transactions of database, except for shapeless.the routine load txn
    private int runningTxnNums = 0;

    // count only the number of running routine load transactions of database
    private int runningRoutineLoadTxnNums = 0;

    /*
     * idToRunningTransactionState: transactionId -> running TransactionState
     * idToFinalStatusTransactionState: transactionId -> final status TransactionState
     * finalStatusTransactionStateDeque: to store transactionStates with final status
     * */
    private final Map<Long, TransactionState> idToRunningTransactionState = Maps.newHashMap();
    private final Map<Long, TransactionState> idToFinalStatusTransactionState = Maps.newHashMap();
    private final ArrayDeque<TransactionState> finalStatusTransactionStateDeque = new ArrayDeque<>();
    // Size of idToFinalStatusTransactionState, refreshed under the write lock whenever the map changes, so
    // that the historical_object_num metric can read it without taking the lock. It follows the map and not the
    // deque: a transaction that failed to be cleaned has left the deque but is still held by the map.
    private volatile int finalStatusTxnNum = 0;

    // store committed transactions' dependency relationships
    private final TransactionGraph transactionGraph = new TransactionGraph();

    /*
     * `labelToTxnIds` is used for checking if label already used. map label to transaction id
     * One label may correspond to multiple transactions, and only one is success.
     */
    private final Map<String, Set<Long>> labelToTxnIds = Maps.newHashMap();
    private long maxCommitTs = 0;

    public DatabaseTransactionMgr(long dbId, GlobalStateMgr globalStateMgr) {
        this.dbId = dbId;
        this.globalStateMgr = globalStateMgr;
        this.editLog = globalStateMgr.getEditLog();
    }

    /**
     * begin transaction and return new transaction id
     * <p>
     *
     * @param requestId is used to judge that whether the request is a internal retry request
     *                  if label already exist, and requestId are equal, we return the exist tid,
     *                  and consider this 'begin' as success. requestId == null is for compatibility
     * @return transaction id
     * @throws RunningTxnExceedException  when running transaction exceed limit
     * @throws DuplicatedRequestException when duplicate label
     */
    public long beginTransaction(List<Long> tableIdList, String label, TUniqueId requestId,
                                 TransactionState.TxnCoordinator coordinator,
                                 TransactionState.LoadJobSourceType sourceType,
                                 long callbackId,
                                 long timeoutSecond,
                                 ComputeResource computeResource)
            throws DuplicatedRequestException, LabelAlreadyUsedException, RunningTxnExceedException, AnalysisException {
        checkDatabaseDataQuota();
        Preconditions.checkNotNull(coordinator);
        Preconditions.checkNotNull(label);
        FeNameFormat.checkLabel(label);

        long tid = globalStateMgr.getGlobalTransactionMgr().getTransactionIDGenerator().getNextTransactionId();
        boolean combinedTxnLog = LakeTableHelper.supportCombinedTxnLog(sourceType);
        boolean fileBundling = LakeTableHelper.fileBundling(dbId, tableIdList)
                && LakeTableHelper.isTransactionSupportCombinedTxnLog(sourceType);
        LOG.info("begin transaction: txn_id: {} with label {} from coordinator {}, listner id: {}",
                tid, label, coordinator, callbackId);
        TransactionState transactionState = new TransactionState(dbId, tableIdList, tid, label, requestId, sourceType,
                coordinator, callbackId, timeoutSecond * 1000);

        transactionState.setPrepareTime(System.currentTimeMillis());
        transactionState.setComputeResource(computeResource);
        transactionState.setUseCombinedTxnLog(combinedTxnLog || fileBundling);
        transactionState.writeLock();
        try {
            writeLock();
            try {
                /*
                 * Check if label already used, by following steps
                 * 1. get all existing transactions
                 * 2. if there is a PREPARE transaction, check if this is a retry request. If yes, return the
                 *    existing txn id.
                 * 3. if there is a non-aborted transaction, throw label already used exception.
                 */
                Set<Long> existingTxnIds = unprotectedGetTxnIdsByLabel(label);
                if (existingTxnIds != null && !existingTxnIds.isEmpty()) {
                    List<TransactionState> notAbortedTxns = Lists.newArrayList();
                    for (long txnId : existingTxnIds) {
                        TransactionState txn = unprotectedGetTransactionState(txnId);
                        Preconditions.checkNotNull(txn);
                        if (txn.getTransactionStatus() != TransactionStatus.ABORTED) {
                            notAbortedTxns.add(txn);
                        }
                    }
                    // there should be at most 1 txn in PREPARE/COMMITTED/VISIBLE status
                    Preconditions.checkState(notAbortedTxns.size() <= 1, notAbortedTxns);
                    if (!notAbortedTxns.isEmpty()) {
                        TransactionState notAbortedTxn = notAbortedTxns.get(0);
                        if (requestId != null && notAbortedTxn.getTransactionStatus() == TransactionStatus.PREPARE
                                && notAbortedTxn.getRequestId() != null &&
                                notAbortedTxn.getRequestId().equals(requestId)) {
                            // this may be a retry request for same job, just return existing txn id.
                            throw new DuplicatedRequestException(DebugUtil.printId(requestId),
                                    notAbortedTxn.getTransactionId(), "");
                        }
                        throw new LabelAlreadyUsedException(label, notAbortedTxn.getTransactionStatus());
                    }
                }

                checkRunningTxnExceedLimit(sourceType);

                // only spark load will persist PREPARE txn state, so it's ok to put this into transaction mgr's lock
                persistTxnStateInTxnLevelLock(transactionState, wal -> {
                    unprotectUpsertTransactionState(transactionState);
                });

                if (MetricRepo.hasInit) {
                    MetricRepo.COUNTER_TXN_BEGIN.increase(1L);
                }
            } catch (DuplicatedRequestException e) {
                throw e;
            } catch (Exception e) {
                if (MetricRepo.hasInit) {
                    MetricRepo.COUNTER_TXN_REJECT.increase(1L);
                }
                throw e;
            } finally {
                writeUnlock();
            }
            return tid;
        } finally {
            transactionState.writeUnlock();
        }
    }

    public void upsertTransactionState(TransactionState transactionState)
            throws DuplicatedRequestException, LabelAlreadyUsedException, RunningTxnExceedException, AnalysisException {
        checkDatabaseDataQuota();

        writeLock();
        try {
            checkLabel(transactionState.getLabel(), transactionState.getRequestId());
            checkRunningTxnExceedLimit(transactionState.getSourceType());
            unprotectUpsertTransactionState(transactionState);

            if (MetricRepo.hasInit) {
                MetricRepo.COUNTER_TXN_BEGIN.increase(1L);
            }
        } catch (DuplicatedRequestException e) {
            throw e;
        } catch (Exception e) {
            if (MetricRepo.hasInit) {
                MetricRepo.COUNTER_TXN_REJECT.increase(1L);
            }
            throw e;
        } finally {
            writeUnlock();
        }
    }

    public TransactionState activateTransactionTable(long transactionId, long tableId)
            throws TransactionNotFoundException {
        writeLock();
        try {
            TransactionState transactionState = unprotectedGetTransactionState(transactionId);
            if (transactionState == null || !transactionState.isRunning()) {
                throw new TransactionNotFoundException(transactionId);
            }
            if (!transactionState.getTableIdList().contains(tableId)) {
                transactionState.addTableIdList(tableId);
            }
            return transactionState;
        } finally {
            writeUnlock();
        }
    }

    private void checkLabel(String label, TUniqueId requestId)
            throws LabelAlreadyUsedException, DuplicatedRequestException {
        /*
         * Check if label already used, by following steps
         * 1. get all existing transactions
         * 2. if there is a PREPARE transaction, check if this is a retry request. If yes, return the
         *    existing txn id.
         * 3. if there is a non-aborted transaction, throw label already used exception.
         */
        Set<Long> existingTxnIds = unprotectedGetTxnIdsByLabel(label);
        if (existingTxnIds != null && !existingTxnIds.isEmpty()) {
            List<TransactionState> notAbortedTxns = Lists.newArrayList();
            for (long txnId : existingTxnIds) {
                TransactionState txn = unprotectedGetTransactionState(txnId);
                Preconditions.checkNotNull(txn);
                if (txn.getTransactionStatus() != TransactionStatus.ABORTED) {
                    notAbortedTxns.add(txn);
                }
            }
            // there should be at most 1 txn in PREPARE/COMMITTED/VISIBLE status
            Preconditions.checkState(notAbortedTxns.size() <= 1, notAbortedTxns);
            if (!notAbortedTxns.isEmpty()) {
                TransactionState notAbortedTxn = notAbortedTxns.get(0);
                if (requestId != null && notAbortedTxn.getTransactionStatus() == TransactionStatus.PREPARE
                        && notAbortedTxn.getRequestId() != null &&
                        notAbortedTxn.getRequestId().equals(requestId)) {
                    // this may be a retry request for same job, just return existing txn id.
                    throw new DuplicatedRequestException(DebugUtil.printId(requestId),
                            notAbortedTxn.getTransactionId(), "");
                }
                throw new LabelAlreadyUsedException(label, notAbortedTxn.getTransactionStatus());
            }
        }
    }

    /**
     * Change the transaction status to Prepared, indicating that the data has been prepared and is waiting for commit
     * prepared transaction process as follows:
     * 1. validate whether `Load` is cancelled
     * 2. validate whether `Table` is deleted
     * 3. validate replicas consistency
     * 4. persistent transactionState
     *
     * @param transactionId     transactionId
     * @param tabletCommitInfos tabletCommitInfos
     */
    public void prepareTransaction(long transactionId,
                                   long preparedTimeoutMs,
                                   List<TabletCommitInfo> tabletCommitInfos,
                                   List<TabletFailInfo> tabletFailInfos,
                                   TxnCommitAttachment txnCommitAttachment,
                                   TransactionState.TxnPrepareMode txnPrepareMode)
            throws StarRocksException {
        Preconditions.checkNotNull(tabletCommitInfos, "tabletCommitInfos is null");
        Preconditions.checkNotNull(tabletFailInfos, "tabletFailInfos is null");
        Preconditions.checkNotNull(txnPrepareMode, "txnPrepareMode is null");
        // 1. check status
        // the caller method already own db lock, we do not obtain db lock here
        Database db = globalStateMgr.getLocalMetastore().getDb(dbId);
        if (null == db) {
            throw new MetaNotFoundException("could not find db [" + dbId + "]");
        }

        TransactionState lockedState = getTransactionState(transactionId);
        if (lockedState == null) {
            throw new TransactionNotFoundException(transactionId);
        }

        lockedState.writeLock();
        try {
            // An abort (a rollback, a cancel, the timeout checker) may have run after the lookup above, so prepare
            // the current state: preparing the looked-up copy would write PREPARED over the abort.
            TransactionState transactionState = getLatestTransactionStateInTxnLock(transactionId, lockedState);
            if (transactionState.getTransactionStatus() == TransactionStatus.ABORTED) {
                throw new TransactionCommitFailedException(transactionState.getReason());
            }
            if (transactionState.getTransactionStatus() == TransactionStatus.VISIBLE) {
                LOG.debug("transaction is already visible: {}", transactionId);
                return;
            }
            if (transactionState.getTransactionStatus() == TransactionStatus.COMMITTED) {
                LOG.debug("transaction is already committed: {}", transactionId);
                return;
            }
            if (transactionState.getTransactionStatus() == TransactionStatus.PREPARED) {
                LOG.debug("transaction is already prepared: {}", transactionId);
                return;
            }
            // For compatible reason, the default behavior of empty load is still returning
            // "No rows were imported from upstream" and abort transaction. A shadow-rewrite txn is exempt
            // too: an empty-partition range rewrite produces zero rows but must still commit so the flip
            // can anchor an empty op_schema_change@W on that partition (the BE converter tolerates an empty
            // source). Without this it would abort with ERR_NO_ROWS_IMPORTED and cancel the schema change.
            // Kafka routine load must also commit successful empty batches carrying consumption progress:
            // aborting them prevents the BE from committing the corresponding Kafka consumer-group offsets.
            if (Config.empty_load_as_error && tabletCommitInfos.isEmpty()
                    && transactionState.getSourceType() != TransactionState.LoadJobSourceType.INSERT_STREAMING
                    && !transactionState.isShadowRewrite()
                    && !canCommitEmptyKafkaRoutineLoad(transactionState, txnCommitAttachment)) {
                throw new TransactionCommitFailedException(ERR_NO_ROWS_IMPORTED.formatErrorMsg());
            }

            // COW
            TransactionState copiedState = new TransactionState(transactionState);

            if (copiedState.getWriteEndTimeMs() < 0) {
                copiedState.setWriteEndTimeMs(System.currentTimeMillis());
            }

            // update transaction state extra if exists
            if (txnCommitAttachment != null) {
                copiedState.setTxnCommitAttachment(txnCommitAttachment);
            }

            Span txnSpan = copiedState.getTxnSpan();
            txnSpan.setAttribute("db", db.getFullName());
            txnSpan.addEvent("pre_commit_start");
            txnSpan.setAttribute("tables", buildTableListString(db, copiedState));

            List<TransactionStateListener> stateListeners = populateTransactionStateListeners(copiedState, db);
            for (TransactionStateListener listener : stateListeners) {
                listener.prePrepared(copiedState, tabletCommitInfos, tabletFailInfos);
            }
            copiedState.beforeStateTransform(TransactionStatus.PREPARED);

            Span unprotectedCommitSpan = TraceManager.startSpan("unprotectedPreparedTransaction", txnSpan);
            if (copiedState.getTransactionStatus() == TransactionStatus.PREPARE) {
                // update transaction state version
                copiedState.setTransactionStatus(TransactionStatus.PREPARED);
                copiedState.setPreparedTimeAndTimeout(System.currentTimeMillis(), preparedTimeoutMs, txnPrepareMode);
                for (TransactionStateListener listener : stateListeners) {
                    listener.preWriteCommitLog(copiedState);
                }
            } else {
                // transaction state is modified during check if the transaction could commit
                unprotectedCommitSpan.end();
                return;
            }

            if (txnPrepareMode == TransactionState.TxnPrepareMode.EXPLICIT_TWO_PHASE) {
                persistTxnStateInTxnLevelLock(copiedState, wal -> {
                    writeLock();
                    try {
                        unprotectUpsertTransactionState(copiedState);
                    } finally {
                        writeUnlock();
                    }
                });
            } else {
                writeLock();
                try {
                    unprotectUpsertTransactionState(copiedState);
                } finally {
                    writeUnlock();
                }
            }

            txnSpan.setAttribute("num_partition", calculateNumPartitions(copiedState));
            unprotectedCommitSpan.end();
            // after state transform
            try {
                copiedState.afterStateTransform(TransactionStatus.PREPARED, true, null);
            } catch (Throwable t) {
                LOG.warn("transaction after state transform failed: {}", transactionState, t);
            }

            LOG.debug("transaction:[{}] successfully prepare", copiedState);
        } finally {
            lockedState.writeUnlock();
        }
    }

    /**
     * Change the transaction status to COMMITTED, indicating that the transaction has been committed
     * <p>
     * commit transaction process as follows:
     * 1. validate whether `Load` is cancelled
     * 2. validate whether `Table` is deleted
     * 3. validate replicas consistency
     * 4. update transaction state version
     * 5. persistent transactionState
     * 6. update nextVersion because of the failure of persistent transaction resulting in error version
     *
     * @param transactionId transactionId
     * @return a {@link VisibleStateWaiter} object used to wait for the transaction become visible.
     */
    @NotNull
    public VisibleStateWaiter commitPreparedTransaction(long transactionId) throws StarRocksException {
        // 1. check status
        // the caller method already own db lock, we do not obtain db lock here
        Database db = globalStateMgr.getLocalMetastore().getDb(dbId);
        if (null == db) {
            throw new MetaNotFoundException("could not find db [" + dbId + "]");
        }

        TransactionState lockedState = getTransactionState(transactionId);
        if (lockedState == null) {
            throw new TransactionNotFoundException(transactionId);
        }
        lockedState.writeLock();
        // The callbacks that beforeStateTransform prepared, kept until afterStateTransform is about to run.
        List<TxnStateChangeCallback> pendingCallbacks = null;
        try {
            // A rollback sent together with this commit may have aborted the transaction after the lookup above.
            // Commit the current state: committing the looked-up PREPARED copy would write COMMITTED over the abort,
            // while the abort has told the backends to delete the load's txn logs and segments.
            TransactionState transactionState = getLatestTransactionStateInTxnLock(transactionId, lockedState);
            if (transactionState.getTransactionStatus() == TransactionStatus.ABORTED) {
                throw new TransactionCommitFailedException(transactionState.getReason());
            }
            VisibleStateWaiter waiter = new VisibleStateWaiter(transactionState);
            if (transactionState.getTransactionStatus() == TransactionStatus.VISIBLE) {
                LOG.debug("transaction is already visible: {}", transactionId);
                return waiter;
            }
            if (transactionState.getTransactionStatus() == TransactionStatus.COMMITTED) {
                LOG.debug("transaction is already committed: {}", transactionId);
                return waiter;
            }

            Span txnSpan = transactionState.getTxnSpan();
            txnSpan.setAttribute("db", db.getFullName());
            txnSpan.addEvent("commit_start");
            txnSpan.setAttribute("tables", buildTableListString(db, transactionState));

            List<TransactionStateListener> stateListeners = populateTransactionStateListeners(transactionState, db);
            for (TransactionStateListener listener : stateListeners) {
                listener.preCommit(transactionState);
            }

            // before state transform
            pendingCallbacks = transactionState.beforeStateTransform(TransactionStatus.COMMITTED);
            // COW
            TransactionState copiedState = new TransactionState(transactionState);
            Span unprotectedCommitSpan = TraceManager.startSpan("unprotectedCommitPreparedTransaction", txnSpan);

            // transaction state transform
            boolean txnOperated;
            List<Long> leftOutDoubleWritePartitionIds = new ArrayList<>();
            writeLock();
            try {
                checkPartitionsStillEmptyForPlainInsert(copiedState, db);
                txnOperated = unprotectedCommitPreparedTransaction(copiedState, db, leftOutDoubleWritePartitionIds);
            } finally {
                writeUnlock();
            }
            if (!txnOperated) {
                return null;
            }

            persistTxnStateInTxnLevelLock(copiedState, wal -> {
                writeLock();
                try {
                    unprotectUpsertTransactionState(copiedState);
                } finally {
                    writeUnlock();
                }
            });
            // Not before the commit is logged: a commit that fails before and is retried can take a version above the
            // rewrite version by then, and keep these partitions.
            clearLeftOutDoubleWrites(copiedState, leftOutDoubleWritePartitionIds);

            txnSpan.setAttribute("num_partition", calculateNumPartitions(copiedState));
            unprotectedCommitSpan.end();
            // after state transform
            List<TxnStateChangeCallback> preparedCallbacks = pendingCallbacks;
            pendingCallbacks = null;
            try {
                copiedState.afterStateTransform(preparedCallbacks, TransactionStatus.COMMITTED, null);
            } catch (Throwable t) {
                LOG.warn("transaction after state transform failed: {}", transactionState, t);
            }
            // the commit went through, so the rows of the tablets it skipped are lost now
            TxnStateLogUtils.logIgnoredTablets(copiedState);

            // 6. update nextVersion because of the failure of persistent transaction resulting in error version
            Span updateCatalogAfterCommittedSpan = TraceManager.startSpan("updateCatalogAfterCommitted", txnSpan);
            try {
                updateCatalogAfterCommitted(copiedState, db);
            } finally {
                updateCatalogAfterCommittedSpan.end();
            }
            LOG.info("transaction:[{}] successfully committed", copiedState);
            return waiter;
        } finally {
            if (pendingCallbacks != null) {
                lockedState.abandonStateTransform(pendingCallbacks, TransactionStatus.COMMITTED);
            }
            lockedState.writeUnlock();
        }
    }

    /**
     * Returns the current state object of a transaction. Call it while holding the transaction's write lock, which
     * the caller took on {@code lockedState}, the object it looked up before.
     * <p>
     * Every state change stores a new copy in the transaction maps, so the looked-up object can be replaced before
     * the caller gets the lock: a concurrent abort, which does not take the table locks, may already have stored an
     * ABORTED copy. All copies share one lock, so the map entry no longer changes while the caller holds it, and a
     * caller that checks and copies the returned object cannot write its change over a newer state.
     */
    private TransactionState getLatestTransactionStateInTxnLock(long transactionId, TransactionState lockedState)
            throws TransactionNotFoundException {
        TransactionState latest = getTransactionState(transactionId);
        if (latest == null) {
            // Only a finished transaction leaves the maps, when it expires.
            throw new TransactionNotFoundException(transactionId);
        }
        if (latest != lockedState) {
            LOG.info("transaction {} changed from {} to {} before its lock was taken, using the current state",
                    transactionId, lockedState.getTransactionStatus(), latest.getTransactionStatus());
        }
        return latest;
    }

    private String buildTableListString(Database db, TransactionState transactionState) {
        StringBuilder tableListString = new StringBuilder();
        for (Long tableId : transactionState.getTableIdList()) {
            Table table = globalStateMgr.getLocalMetastore().getTable(db.getId(), tableId);
            if (table == null) {
                // this can happen when tableId == -1 (tablet being dropping)
                // or table really not exist.
                continue;
            }
            if (!tableListString.isEmpty()) {
                tableListString.append(',');
            }
            tableListString.append(table.getName());
        }
        return tableListString.toString();
    }

    private int calculateNumPartitions(TransactionState transactionState) {
        int numPartitions = 0;
        for (Map.Entry<Long, TableCommitInfo> entry : transactionState.getIdToTableCommitInfos().entrySet()) {
            numPartitions += entry.getValue().getIdToPartitionCommitInfo().size();
        }
        return numPartitions;
    }

    /**
     * Merge prepare and commit phases and automatically commit transactions
     *
     * @param transactionId     transactionId
     * @param tabletCommitInfos tabletCommitInfos
     * @return a {@link VisibleStateWaiter} object used to wait for the transaction become visible.
     * @throws TransactionCommitFailedException when commit transaction failed
     * @note callers should get db.write lock before call this api
     */
    @NotNull
    public VisibleStateWaiter commitTransaction(long transactionId,
                                                @NotNull List<TabletCommitInfo> tabletCommitInfos,
                                                @NotNull List<TabletFailInfo> tabletFailInfos,
                                                @Nullable TxnCommitAttachment txnCommitAttachment)
            throws StarRocksException {
        prepareTransaction(transactionId, TransactionState.DEFAULT_PREPARED_TIMEOUT_MS,
                tabletCommitInfos, tabletFailInfos, txnCommitAttachment,
                TransactionState.TxnPrepareMode.INTERNAL_ONE_PHASE);
        return commitPreparedTransaction(transactionId);
    }

    /**
     * Abort transaction
     *
     * @param transactionId transactionId
     * @param reason        abort reason
     */
    public void abortTransaction(long transactionId, boolean abortPrepared, String reason,
                                 TxnCommitAttachment txnCommitAttachment,
                                 List<TabletCommitInfo> finishedTablets,
                                 List<TabletFailInfo> failedTablets)
            throws StarRocksException {
        if (transactionId < 0) {
            LOG.info("transaction id is {}, less than 0, maybe this is an old type load job, ignore abort operation",
                    transactionId);
            return;
        }
        TransactionState transactionState = null;
        readLock();
        try {
            transactionState = idToRunningTransactionState.get(transactionId);
        } finally {
            readUnlock();
        }
        if (transactionState == null) {
            // If the transaction state does not exist, this task might have been aborted by
            // the txntimeoutchecker thread. We need to perform some additional work.
            processNotFoundTxn(transactionId, reason, txnCommitAttachment);
            throw new TransactionNotFoundException(transactionId);
        }

        // update transaction state extra if exists
        if (txnCommitAttachment != null) {
            transactionState.setTxnCommitAttachment(txnCommitAttachment);
        }

        // Keep a stable reference to the object whose writeLock we actually acquire,
        // so the finally block always unlocks the same object. The local
        // `transactionState` reference may be reassigned to `latest` below when a
        // concurrent commit has replaced the map entry; unlocking that reassigned
        // object (which this thread never locked) would throw IllegalMonitorStateException
        // and leak the lock on the original object.
        final TransactionState lockedState = transactionState;
        lockedState.writeLock();
        TransactionState copiedState = null;
        // The callbacks that beforeStateTransform prepared, kept until afterStateTransform is about to run.
        List<TxnStateChangeCallback> pendingCallbacks = null;
        try {
            // Re-fetch the latest TransactionState under writeLock. Between releasing
            // readLock above and acquiring writeLock here, a concurrent commit path may
            // have COW'd a new TransactionState object and replaced the map entry via
            // unprotectUpsertTransactionState. The local `transactionState` reference
            // would then point at a stale snapshot whose status is still PREPARED, even
            // though the canonical map entry has already advanced to COMMITTED. Without
            // this re-fetch, unprotectAbortTransaction's status-guard reads from the
            // stale copy, the abort proceeds, and the freshly committed map entry gets
            // overwritten with an ABORTED state carrying version=-1.
            TransactionState latest;
            readLock();
            try {
                latest = unprotectedGetTransactionState(transactionId);
            } finally {
                readUnlock();
            }
            if (latest != null && latest != transactionState) {
                transactionState = latest;
            }
            // COW
            copiedState = new TransactionState(transactionState);
            // Decide on the copy before calling the callbacks. beforeAborted may keep a resource for afterAborted, as
            // RoutineLoadJob keeps its write lock, and a transaction that cannot be aborted never gets to afterAborted.
            if (!checkAbortable(copiedState, abortPrepared)) {
                return;
            }
            // before state transform
            pendingCallbacks = copiedState.beforeStateTransform(TransactionStatus.ABORTED);
            // Marking the copy ABORTED counts a failed transaction and ends its span, so it waits for the callbacks.
            boolean txnOperated = unprotectAbortTransaction(copiedState, abortPrepared, reason);
            if (!txnOperated) {
                return;
            }

            final TransactionState finalState = copiedState;
            persistTxnStateInTxnLevelLock(copiedState, wal -> {
                writeLock();
                try {
                    unprotectUpsertTransactionState(finalState);
                } finally {
                    writeUnlock();
                }
            });

            List<TxnStateChangeCallback> preparedCallbacks = pendingCallbacks;
            pendingCallbacks = null;
            try {
                copiedState.afterStateTransform(preparedCallbacks, TransactionStatus.ABORTED, reason);
            } catch (Throwable t) {
                LOG.warn("transaction after state transform failed: {}", transactionState, t);
            }
        } finally {
            if (pendingCallbacks != null) {
                copiedState.abandonStateTransform(pendingCallbacks, TransactionStatus.ABORTED);
            }
            lockedState.writeUnlock();
        }

        if (copiedState.getTransactionStatus() != TransactionStatus.ABORTED) {
            return;
        }

        LOG.info("transaction:[{}] successfully rollback", copiedState);

        Database db = globalStateMgr.getLocalMetastore().getDb(dbId);
        if (db == null) {
            return;
        }
        for (Long tableId : copiedState.getTableIdList()) {
            Table table = globalStateMgr.getLocalMetastore().getTable(db.getId(), tableId);
            if (table == null) {
                continue;
            }
            TransactionStateListener listener = stateListenerFactory.create(this, table);
            if (listener != null) {
                listener.postAbort(copiedState, finishedTablets, failedTablets);
            }
        }
    }

    /**
     * Delete transaction
     *
     * @param transactionState transactionState
     */
    public void deleteTransaction(TransactionState transactionState) {
        writeLock();
        try {
            // here we only delete the oldest element, so if element exist in finalStatusTransactionStateDeque,
            // it must at the front of the finalStatusTransactionStateDeque
            if (!finalStatusTransactionStateDeque.isEmpty() &&
                    transactionState.getTransactionId() ==
                            finalStatusTransactionStateDeque.getFirst().getTransactionId()) {
                finalStatusTransactionStateDeque.pop();
                clearTransactionState(transactionState);
                finalStatusTxnNum = idToFinalStatusTransactionState.size();
            }
        } finally {
            writeUnlock();
        }
    }

    protected void readLock() {
        this.transactionLock.readLock().lock();
    }

    protected void readUnlock() {
        this.transactionLock.readLock().unlock();
    }

    protected void writeLock() {
        this.transactionLock.writeLock().lock();
    }

    protected void writeUnlock() {
        this.transactionLock.writeLock().unlock();
    }

    public long getDbId() {
        return dbId;
    }

    public TransactionState getTransactionState(Long transactionId) {
        readLock();
        try {
            return unprotectedGetTransactionState(transactionId);
        } finally {
            readUnlock();
        }
    }

    private TransactionState unprotectedGetTransactionState(Long transactionId) {
        TransactionState transactionState = idToRunningTransactionState.get(transactionId);
        if (transactionState != null) {
            return transactionState;
        } else {
            return idToFinalStatusTransactionState.get(transactionId);
        }
    }

    @VisibleForTesting
    @Nullable
    protected Set<Long> unprotectedGetTxnIdsByLabel(String label) {
        return labelToTxnIds.get(label);
    }

    public int getRunningTxnNums() {
        return runningTxnNums;
    }

    @VisibleForTesting
    protected int getRunningRoutineLoadTxnNums() {
        return runningRoutineLoadTxnNums;
    }

    @VisibleForTesting
    protected int getFinishedTxnNums() {
        return finalStatusTransactionStateDeque.size();
    }

    // Number of final status transactions this database still retains. Does not take the lock, so the value
    // may lag a cleanup round that is in progress.
    public int getFinalStatusTxnNum() {
        return finalStatusTxnNum;
    }

    public List<List<String>> getTxnStateInfoList(boolean running, int limit) {
        List<List<String>> infos = Lists.newArrayList();
        Collection<TransactionState> transactionStateCollection = null;
        readLock();
        try {
            if (running) {
                transactionStateCollection = idToRunningTransactionState.values();
            } else {
                transactionStateCollection = finalStatusTransactionStateDeque;
            }
            // get transaction order by txn id desc limit 'limit'
            transactionStateCollection.stream()
                    .sorted(TransactionState.TXN_ID_COMPARATOR)
                    .limit(limit)
                    .forEach(t -> {
                        List<String> info = Lists.newArrayList();
                        getTxnStateInfo(t, info);
                        infos.add(info);
                    });
        } finally {
            readUnlock();
        }
        return infos;
    }

    public Optional<Long> getMinActiveTxnId() {
        readLock();
        try {
            return idToRunningTransactionState.keySet().stream().min(Comparator.comparing(Long::longValue));
        } finally {
            readUnlock();
        }
    }

    public Optional<Long> getMinActiveCompactionTxnId() {
        readLock();
        try {
            OptionalLong minId = idToRunningTransactionState.values().stream()
                    .filter(state -> state.getSourceType() == TransactionState.LoadJobSourceType.LAKE_COMPACTION)
                    .mapToLong(TransactionState::getTransactionId).min();
            return minId.isPresent() ? Optional.of(minId.getAsLong()) : Optional.empty();
        } finally {
            readUnlock();
        }
    }

    private void getTxnStateInfo(TransactionState txnState, List<String> info) {
        info.add(String.valueOf(txnState.getTransactionId()));
        info.add(txnState.getLabel());
        info.add(txnState.getCoordinator().toString());
        info.add(txnState.getTransactionStatus().name());
        info.add(txnState.getSourceType().name());
        info.add(TimeUtils.longToTimeString(txnState.getPrepareTime()));
        info.add(TimeUtils.longToTimeString(txnState.getPreparedTime()));
        info.add(TimeUtils.longToTimeString(txnState.getCommitTime()));
        info.add(TimeUtils.longToTimeString(txnState.getPublishVersionTime()));
        info.add(TimeUtils.longToTimeString(txnState.getFinishTime()));
        info.add(txnState.getReason());
        info.add(String.valueOf(txnState.getErrorReplicas().size()));
        info.add(String.valueOf(txnState.getCallbackId()));
        info.add(String.valueOf(txnState.getTimeoutMs()));
        info.add(String.valueOf(txnState.getPreparedTimeoutMs()));
        info.add(txnState.getErrMsg());
        info.add(String.valueOf(txnState.isNoOpPublish()));
        info.add(txnState.getNoOpPublishReason());
    }

    public TransactionStateSnapshot getLabelState(String label) {
        readLock();
        try {
            Set<Long> existingTxnIds = unprotectedGetTxnIdsByLabel(label);
            if (existingTxnIds == null || existingTxnIds.isEmpty()) {
                return new TransactionStateSnapshot(TransactionStatus.UNKNOWN, null);
            }
            // find the latest txn (which id is largest)
            long maxTxnId = existingTxnIds.stream().max(Comparator.comparingLong(Long::valueOf)).orElse(Long.MIN_VALUE);
            TransactionState transactionState = unprotectedGetTransactionState(maxTxnId);
            return new TransactionStateSnapshot(transactionState.getTransactionStatus(), transactionState.getReason());
        } finally {
            readUnlock();
        }
    }

    public TransactionState getLabelTransactionState(String label) {
        readLock();
        try {
            Set<Long> existingTxnIds = unprotectedGetTxnIdsByLabel(label);
            if (existingTxnIds == null || existingTxnIds.isEmpty()) {
                return null;
            }
            // find the latest txn (which id is largest)
            long maxTxnId = existingTxnIds.stream().max(Comparator.comparingLong(Long::valueOf)).orElse(Long.MIN_VALUE);
            return unprotectedGetTransactionState(maxTxnId);
        } finally {
            readUnlock();
        }
    }

    public Long getLabelTxnID(String label) {
        readLock();
        try {
            Set<Long> existingTxnIds = unprotectedGetTxnIdsByLabel(label);
            if (existingTxnIds == null || existingTxnIds.isEmpty()) {
                return (long) -1;
            }
            // find the latest txn (which id is largest)
            Optional<Long> v = existingTxnIds.stream().max(Comparator.comparingLong(Long::valueOf));
            if (v.isPresent()) {
                return v.get();
            } else {
                return (long) -1;
            }
        } finally {
            readUnlock();
        }
    }

    public List<TransactionState> getCommittedTxnList() {
        readLock();
        try {
            // only send task to committed transaction
            return idToRunningTransactionState.values().stream()
                    .filter(transactionState -> (transactionState.getTransactionStatus() ==
                            TransactionStatus.COMMITTED))
                    .sorted(Comparator.comparing(TransactionState::getCommitTime))
                    .collect(Collectors.toList());
        } finally {
            readUnlock();
        }
    }

    // Return the time in milliseconds that the oldest committed-but-not-yet-visible transaction has been
    // pending publish, i.e. (currentTimeMs - oldest commit time). Returns 0 when there is no committed
    // transaction. A continuously growing value indicates that version publishing is stuck or lagging
    // behind commits.
    public long getMaxCommittedTxnPendingPublishMs(long currentTimeMs) {
        readLock();
        try {
            long oldestCommitTime = idToRunningTransactionState.values().stream()
                    .filter(transactionState -> transactionState.getTransactionStatus() == TransactionStatus.COMMITTED)
                    .mapToLong(TransactionState::getCommitTime)
                    .min()
                    .orElse(0L);
            return oldestCommitTime <= 0 ? 0L : Math.max(0L, currentTimeMs - oldestCommitTime);
        } finally {
            readUnlock();
        }
    }

    /**
     * Find, per physical partition, the running transactions of this database that may write to it.
     * <p>
     * A transaction is reported as conflicting when either
     * <ul>
     *   <li>it is already COMMITTED and its commit info covers the partition, or</li>
     *   <li>it is still in flight (PREPARE/PREPARED) and its tablet sink has registered the partition as a
     *       write target, see {@link TransactionState#getLoadedPhysicalPartitionIds}.</li>
     * </ul>
     * Each running transaction is looked at once whatever the number of partitions, so the cost stays linear
     * even when a load targets every one of the thousands of partitions that a whole table optimize replaces.
     * Callers that are about to replace or drop those partitions must invoke this while holding the table write
     * lock, so that no transaction can commit in between.
     * <p>
     * An explicit transaction joins this manager only right before its statement starts writing, after its plan
     * registered the write targets. Callers go through
     * {@link GlobalTransactionMgr#getConflictingTxnIdsByPartition(long, long, Set)}, which covers that window.
     *
     * @param physicalPartitionIds physical partition ids, NOT logical partition ids
     * @return physical partition id -> ids of the conflicting transactions, only for the partitions that have any
     */
    public Map<Long, List<Long>> getConflictingTxnIdsByPartition(long tableId, Set<Long> physicalPartitionIds) {
        if (physicalPartitionIds.isEmpty()) {
            return Collections.emptyMap();
        }

        Map<Long, List<Long>> conflictingTxnIds = Maps.newHashMap();
        for (TransactionState txn : getRunningTxnsOfTable(tableId)) {
            for (Long physicalPartitionId : getTouchedPartitions(txn, tableId, physicalPartitionIds)) {
                conflictingTxnIds.computeIfAbsent(physicalPartitionId, id -> Lists.newArrayList())
                        .add(txn.getTransactionId());
            }
        }
        return conflictingTxnIds;
    }

    /**
     * The given physical partitions that a COMMITTED, not yet VISIBLE transaction of the table covers.
     * <p>
     * One pass over one snapshot of the running transactions of the table, however many partitions are checked.
     * Checking them one at a time with {@link GlobalTransactionMgr#existCommittedTxns} copies and sorts every
     * committed transaction of the database for each of them, see {@link #getCommittedTxnList()}, which adds up
     * while a caller holds the table lock over all the temp partitions of a job.
     *
     * @param physicalPartitionIds physical partition ids, NOT logical partition ids
     */
    public Set<Long> getPhysicalPartitionsWithCommittedTxns(long tableId, Set<Long> physicalPartitionIds) {
        if (physicalPartitionIds.isEmpty()) {
            return Collections.emptySet();
        }

        Set<Long> partitionsWithCommittedTxns = Sets.newHashSet();
        for (TransactionState txn : getRunningTxnsOfTable(tableId)) {
            if (txn.getTransactionStatus() != TransactionStatus.COMMITTED) {
                continue;
            }
            TableCommitInfo tableCommitInfo = txn.getTableCommitInfo(tableId);
            if (tableCommitInfo != null && tableCommitInfo.getIdToPartitionCommitInfo() != null) {
                addIntersection(tableCommitInfo.getIdToPartitionCommitInfo().keySet(), physicalPartitionIds,
                        partitionsWithCommittedTxns);
            }
        }
        return partitionsWithCommittedTxns;
    }

    private List<TransactionState> getRunningTxnsOfTable(long tableId) {
        // Take a snapshot under the transaction manager lock and evaluate the candidates outside of it:
        // transaction level locks are taken before the manager lock elsewhere (see abortTransaction),
        // so holding both at the same time would invert the lock order.
        readLock();
        try {
            return idToRunningTransactionState.values().stream()
                    .filter(txn -> txn.isRunning() && txn.getTableIdList().contains(tableId))
                    .collect(Collectors.toList());
        } finally {
            readUnlock();
        }
    }

    /**
     * The given physical partitions that the transaction committed into or may still write to.
     */
    static Set<Long> getTouchedPartitions(TransactionState txn, long tableId, Set<Long> physicalPartitionIds) {
        Set<Long> touched = Sets.newHashSet();
        TableCommitInfo tableCommitInfo = txn.getTableCommitInfo(tableId);
        Map<Long, PartitionCommitInfo> committedPartitions = tableCommitInfo == null ? null
                : tableCommitInfo.getIdToPartitionCommitInfo();
        if (committedPartitions != null) {
            addIntersection(committedPartitions.keySet(), physicalPartitionIds, touched);
            // Once committed, no more partitions can be written. Planned targets may include partitions
            // that received no rows, so the actual commit metadata (even an empty map) is authoritative.
            if (txn.getTransactionStatus() == TransactionStatus.COMMITTED) {
                return touched;
            }
        }
        // Keep the conservative planning fallback while in flight or when commit metadata is missing.
        addIntersection(txn.getLoadedPhysicalPartitionIds(tableId), physicalPartitionIds, touched);
        return touched;
    }

    // Iterates the smaller set, so a load that targets every partition costs one pass over its targets
    private static void addIntersection(Set<Long> left, Set<Long> right, Set<Long> intersection) {
        Set<Long> smaller = left.size() <= right.size() ? left : right;
        Set<Long> larger = smaller == left ? right : left;
        for (Long id : smaller) {
            if (larger.contains(id)) {
                intersection.add(id);
            }
        }
    }

    public Map<Long, Long> getLakeCompactionActiveTxnMap() {
        readLock();
        try {
            // for lake compaction txn, there can only be one table id for each txn state
            Map<Long, Long> txnIdToTableIdMap = new HashMap<>();
            idToRunningTransactionState.values().stream()
                    .filter(state -> state.getSourceType() == TransactionState.LoadJobSourceType.LAKE_COMPACTION)
                    .forEach(state -> txnIdToTableIdMap.put(state.getTransactionId(), state.getTableIdList().get(0)));
            return txnIdToTableIdMap;
        } finally {
            readUnlock();
        }
    }

    // Check whether there is committed txns on partitionId.
    public boolean hasCommittedTxnOnPartition(long tableId, long partitionId) {
        readLock();
        try {
            for (TransactionState state : idToRunningTransactionState.values()) {
                if (state.getTransactionStatus() != TransactionStatus.COMMITTED) {
                    continue;
                }

                TableCommitInfo tableCommitInfo = state.getTableCommitInfo(tableId);
                if (tableCommitInfo == null) {
                    continue;
                }

                if (tableCommitInfo.getPartitionCommitInfo(partitionId) != null) {
                    return true;
                }
            }
        } finally {
            readUnlock();
        }

        return false;
    }

    public List<TransactionState> getReadyToPublishTxnList() {
        readLock();
        try {
            List<Long> txnIds = transactionGraph.getTxnsWithoutDependency();
            return txnIds.stream().map(idToRunningTransactionState::get).collect(Collectors.toList());
        } finally {
            readUnlock();
        }
    }

    // Per-partition state carried across TransactionStates while building a
    // TransactionStateBatch: previous version (must stay consecutive) and the
    // materialized-index id snapshot (must stay identical across the batch).
    private record PartitionCommitState(long version, List<Long> loadedIndexIds) {
    }

    private boolean hasSentPublishTask(long txnId) {
        TransactionState state = idToRunningTransactionState.get(txnId);
        return state != null && state.hasSendTask();
    }

    public List<TransactionStateBatch> getReadyToPublishTxnListBatch() {
        List<TransactionStateBatch> result = new ArrayList<>();
        readLock();

        try {
            List<Long> txnIds = transactionGraph.getTxnsWithoutDependency();
            for (long txnId : txnIds) {
                // A head that was already sent belongs to a publish attempt that did not finish. Retry it with
                // only the txns of that attempt, the only ones sent: taking in txns committed since would move
                // every partition's new version and waste what the attempt already published. Such a retry is
                // as big as the attempt was.
                TransactionState head = idToRunningTransactionState.get(txnId);
                boolean retryLastAttempt = Config.lake_enable_batch_publish_retry_freeze
                        && head != null && head.hasSendTask();
                LongPredicate canJoin = retryLastAttempt ? this::hasSentPublishTask : id -> true;
                List<Long> txnsWithDependency;
                if (Config.lake_enable_batch_publish_multi_table) {
                    txnsWithDependency = transactionGraph.getTxnsWithTxnDependencyBatchMultiTable(
                            Config.lake_batch_publish_max_version_num, txnId, canJoin);
                } else {
                    txnsWithDependency = transactionGraph.getTxnsWithTxnDependencyBatch(
                            Config.lake_batch_publish_max_version_num, txnId, canJoin);
                }
                List<TransactionState> states = txnsWithDependency.stream().map(idToRunningTransactionState::get)
                        .filter(Objects::nonNull)
                        .collect(Collectors.toList());
                if (states.isEmpty()) {
                    continue;
                }
                if (states.size() == 1) { // fast path: no batch
                    result.add(new TransactionStateBatch(states));
                    continue;
                }

                // Without lake_enable_batch_publish_multi_table only single table transactions are
                // batched together. With it, txns whose dependencies are all inside the batch are
                // grouped regardless of table set, so the checks below iterate each txn's own
                // table list.

                // Cut the batch whenever a per-(table, partition) invariant breaks: version must stay
                // consecutive (schema change can occupy a version) and the loaded materialized-index
                // id snapshot must stay identical (so a SplitTabletJob window does not let one batch
                // mix old + new tablet ids and produce overlapping PublishTabletInfo tasks on BE).
                // Partition ids are globally unique, so one map keyed by partition id covers all tables.
                Map<Long, PartitionCommitState> partitionCommitStates = new HashMap<>();

                outerLoop:
                for (int i = 0; i < states.size(); i++) {
                    TransactionState state = states.get(i);
                    // Handle special transaction types separately to prevent batching:
                    // 1. Replication transactions: may have non-consecutive versions
                    // 2. DELETE transactions: each delete predicate needs its own version
                    //    to ensure proper ordering during tablet merge operations
                    // 3. Shadow-rewrite transactions: allocate no partition version, so they must
                    //    never be mixed into a normal-version batch (the version-adjacency check and
                    //    checkTxnStateBatchConsistent() would otherwise see the sentinel version).
                    // e.g. assume there are 4 txns in `states`: <txn_normal_0, txn_rep_0, txn_normal_1, txn_normal_2>
                    // 3 txn batch will be generated as: <txn_normal_0>, <txn_rep_0>, <txn_normal_1, txn_normal_2>
                    if (state.getSourceType() == TransactionState.LoadJobSourceType.REPLICATION
                            || state.getSourceType() == TransactionState.LoadJobSourceType.DELETE
                            || state.isShadowRewrite()) {
                        states = states.subList(0, Math.max(i, 1));
                        break;
                    }

                    for (Long tableId : state.getTableIdList()) {
                        TableCommitInfo tableInfo = state.getTableCommitInfo(tableId);
                        // TableCommitInfo could be null if the table has been dropped
                        // before this transaction is committed.
                        if (tableInfo == null) {
                            states = states.subList(0, Math.max(i, 1));
                            break outerLoop;
                        }

                        Map<Long, PartitionCommitInfo> partitionInfoMap = tableInfo.getIdToPartitionCommitInfo();
                        for (Map.Entry<Long, PartitionCommitInfo> item : partitionInfoMap.entrySet()) {
                            PartitionCommitInfo currTxnInfo = item.getValue();
                            PartitionCommitState previousCommitState = partitionCommitStates.get(item.getKey());
                            List<Long> currentLoadedIndexIds =
                                    state.getPartitionLoadedIndexIdsWithoutLock(tableId, item.getKey());
                            if (previousCommitState != null
                                    && (previousCommitState.version() + 1 != currTxnInfo.getVersion()
                                            || !Objects.equals(previousCommitState.loadedIndexIds(),
                                                    currentLoadedIndexIds))) {
                                assert i > 0;
                                states = states.subList(0, i);
                                break outerLoop;
                            }
                            partitionCommitStates.put(item.getKey(),
                                    new PartitionCommitState(currTxnInfo.getVersion(), currentLoadedIndexIds));
                        }
                    }
                }

                TransactionStateBatch batch = new TransactionStateBatch(states);
                result.add(batch);
            }
        } finally {
            readUnlock();
        }
        return result;
    }

    private static boolean canCommitEmptyKafkaRoutineLoad(TransactionState transactionState,
                                                          TxnCommitAttachment attachment) {
        if (transactionState.getSourceType() != TransactionState.LoadJobSourceType.ROUTINE_LOAD_TASK
                || !(attachment instanceof RLTaskTxnCommitAttachment)) {
            return false;
        }
        RLTaskTxnCommitAttachment routineLoadAttachment = (RLTaskTxnCommitAttachment) attachment;
        return routineLoadAttachment.getLoadedRows() == 0
                && !routineLoadAttachment.isNonRetryable()
                && routineLoadAttachment.getProgress() instanceof KafkaProgress;
    }

    // check whether transaction can be finished or not
    // for each tablet of load txn, if most replicas version publish successed
    // the trasaction can be treated as successful and can be finished
    public boolean canTxnFinished(TransactionState txn, Set<Long> errReplicas, Set<Long> unfinishedBackends,
                                  long lockTimeoutMs) throws LockTimeoutException {
        Database db = globalStateMgr.getLocalMetastore().getDb(txn.getDbId());
        if (db == null) {
            return true;
        }

        List<Long> tableIdList = txn.getTableIdList();
        Locker locker = new Locker();
        if (lockTimeoutMs > 0) {
            if (!locker.tryLockTablesWithIntensiveDbLock(db.getId(), tableIdList, LockType.READ, lockTimeoutMs,
                    TimeUnit.MILLISECONDS)) {
                throw new LockTimeoutException(
                        "Failed to acquire read lock on database " + db.getId() + ", tables: " + tableIdList
                                + " within " + lockTimeoutMs + " ms");
            }
        } else {
            locker.lockTablesWithIntensiveDbLock(db.getId(), tableIdList, LockType.READ);
        }
        long currentTs = System.currentTimeMillis();
        try {
            // check each table involved in transaction
            for (TableCommitInfo tableCommitInfo : txn.getIdToTableCommitInfos().values()) {
                long tableId = tableCommitInfo.getTableId();
                OlapTable table = (OlapTable) globalStateMgr.getLocalMetastore().getTable(db.getId(), tableId);
                // table maybe dropped between commit and publish, ignore it
                // it will be processed in finishTransaction
                if (table == null) {
                    continue;
                }
                PartitionInfo partitionInfo = table.getPartitionInfo();
                for (PartitionCommitInfo partitionCommitInfo : tableCommitInfo.getIdToPartitionCommitInfo().values()) {
                    long physicalPartitionId = partitionCommitInfo.getPhysicalPartitionId();
                    PhysicalPartition partition = table.getPhysicalPartition(physicalPartitionId);
                    // partition maybe dropped between commit and publish version, ignore it
                    if (partition == null) {
                        continue;
                    }

                    // The version of a replication transaction may not continuously
                    if (txn.getSourceType() != TransactionState.LoadJobSourceType.REPLICATION &&
                            !txn.isVersionOverwrite() &&
                            !isDoubleWriteToTempPartition(table, partition, partitionCommitInfo) &&
                            !txn.isShadowRewrite() &&
                            partition.getVisibleVersion() != partitionCommitInfo.getVersion() - 1) {
                        return false;
                    }

                    List<MaterializedIndex> allIndices = txn.getPartitionLoadedIndexes(tableId, partition);
                    int quorumNum = partitionInfo.getQuorumNum(partition.getParentId(), table.writeQuorum());
                    int replicaNum = partitionInfo.getReplicationNum(partition.getParentId());
                    for (MaterializedIndex index : allIndices) {
                        for (Tablet tablet : index.getTablets()) {
                            int successHealthyReplicaNum = 0;
                            // if most replica's version have been updated to version published
                            // which means publish version task finished in replica
                            for (Replica replica : ((LocalTablet) tablet).getImmutableReplicas()) {
                                // A double write to the temp partition moves the version of a replica in the
                                // catalog past the versions that a version overwrite fills: for an overwrite,
                                // trust the version its backend reports, as finishTransaction does.
                                long publishedVersion =
                                        txn.isVersionOverwrite() ? replica.getLastReportVersion() : replica.getVersion();
                                if (!errReplicas.contains(replica.getId())) {
                                    // success healthy replica condition:
                                    // 1. version is equal to partition's visible version
                                    // 2. publish version task in this replica has finished
                                    if (replica.checkVersionCatchUp(partition.getVisibleVersion(), true)
                                            && replica.getLastFailedVersion() < 0
                                            && (unfinishedBackends == null
                                            || !unfinishedBackends.contains(replica.getBackendId()))) {
                                        ++successHealthyReplicaNum;
                                        // replica report version has greater cur transaction commit version
                                        // This can happen when the BE publish succeeds but fails to send a response to FE
                                    } else if (publishedVersion >= partitionCommitInfo.getVersion()) {
                                        ++successHealthyReplicaNum;
                                    } else if (unfinishedBackends != null
                                            && unfinishedBackends.contains(replica.getBackendId())) {
                                        errReplicas.add(replica.getId());
                                    }
                                } else if (publishedVersion >= partitionCommitInfo.getVersion()) {
                                    // the replica's version is larger than or equal to current transaction partition's version
                                    // the replica is normal, then remove it from error replica ids
                                    // this branch will be true if BE's replica reports it's version to FE
                                    // after publish version succeed in BE
                                    errReplicas.remove(replica.getId());
                                    ++successHealthyReplicaNum;
                                }
                            }
                            if (successHealthyReplicaNum < quorumNum) {
                                return false;
                            }
                            // quorum publish will make table unstable
                            // so that we wait quorum_publish_wait_time_ms util all backend publish finish
                            // before quorum publish
                            if (successHealthyReplicaNum < replicaNum
                                    && CollectionUtils.isNotEmpty(unfinishedBackends)
                                    && currentTs
                                    - txn.getCommitTime() < Config.quorum_publish_wait_time_ms) {

                                // if all unfinished backends already down through heartbeat detect, we don't need to wait anymore
                                for (Long backendID : unfinishedBackends) {
                                    if (GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo()
                                            .checkBackendAlive(backendID)) {
                                        return false;
                                    }
                                }
                            }
                        }
                    }
                }
            }
        } finally {
            locker.unLockTablesWithIntensiveDbLock(db.getId(), tableIdList, LockType.READ);
        }
        txn.setReadyToFinishTimeIfUnset();
        return true;
    }

    public TransactionState finishTransaction(long transactionId, Set<Long> errorReplicaIds, long lockTimeoutMs)
            throws StarRocksException {
        TransactionState transactionState = getTransactionState(transactionId);
        // add all commit errors and publish errors to a single set
        if (errorReplicaIds == null) {
            errorReplicaIds = Sets.newHashSet();
        }
        Set<Long> originalErrorReplicas = transactionState.getErrorReplicas();
        if (originalErrorReplicas != null) {
            errorReplicaIds.addAll(originalErrorReplicas);
        }

        Database db = globalStateMgr.getLocalMetastore().getDb(transactionState.getDbId());
        if (db == null) {
            transactionState.writeLock();
            try {
                TransactionState copiedState = new TransactionState(transactionState);
                copiedState.setTransactionStatus(TransactionStatus.ABORTED);
                copiedState.setReason("db is dropped");
                LOG.warn("db is dropped during transaction, abort transaction {}", copiedState);

                persistTxnStateInTxnLevelLock(copiedState, wal -> {
                    writeLock();
                    try {
                        unprotectUpsertTransactionState(copiedState);
                    } finally {
                        writeUnlock();
                    }
                });

                return copiedState;
            } finally {
                transactionState.writeUnlock();
            }
        }
        Span finishSpan = TraceManager.startSpan("finishTransaction", transactionState.getTxnSpan());

        List<Long> tableIdList = transactionState.getTableIdList();
        Locker locker = new Locker();
        if (lockTimeoutMs > 0) {
            if (!locker.tryLockTablesWithIntensiveDbLock(db.getId(), tableIdList, LockType.WRITE, lockTimeoutMs,
                    TimeUnit.MILLISECONDS)) {
                finishSpan.end();
                throw new StarRocksException(ERR_LOCK_ERROR,
                        "Failed to acquire lock on database " + db.getId() + ", tables: " + tableIdList + " within " +
                                lockTimeoutMs + " ms");
            }
        } else {
            locker.lockTablesWithIntensiveDbLock(db.getId(), tableIdList, LockType.WRITE);
        }
        TransactionState copiedState = null;
        try {
            transactionState.writeLock();
            try {
                // Fold in the stats the BEs reported through their publish tasks before snapshotting,
                // so the finishing thread is the only writer of the commit infos (see issue #77595).
                transactionState.applyPublishTaskTabletStats();
                copiedState = new TransactionState(transactionState);
                boolean hasError = false;
                Set<Long> droppedTableIds = Sets.newHashSet();
                for (TableCommitInfo tableCommitInfo : copiedState.getIdToTableCommitInfos().values()) {
                    long tableId = tableCommitInfo.getTableId();
                    OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                            .getTable(db.getId(), tableId);
                    // table maybe dropped between commit and publish, ignore this error
                    if (table == null) {
                        droppedTableIds.add(tableId);
                        LOG.warn("table {} is dropped, skip version check and remove it from transaction state {}",
                                tableId,
                                copiedState);
                        continue;
                    }
                    Set<Long> droppedPartitionIds = Sets.newHashSet();
                    PartitionInfo partitionInfo = table.getPartitionInfo();

                    Map<Long, PartitionCommitInfo> idToPartitionCommitInfo =
                            tableCommitInfo.getIdToPartitionCommitInfo();
                    if (idToPartitionCommitInfo == null) {
                        LOG.warn("table {} has no partition commit info,{}", tableId, copiedState);
                        continue;
                    }
                    for (PartitionCommitInfo partitionCommitInfo : idToPartitionCommitInfo.values()) {
                        long physicalPartitionId = partitionCommitInfo.getPhysicalPartitionId();
                        PhysicalPartition physicalPartition = table.getPhysicalPartition(physicalPartitionId);
                        // partition maybe dropped between commit and publish version, ignore this error
                        if (physicalPartition == null) {
                            droppedPartitionIds.add(physicalPartitionId);
                            TxnStateLogUtils.logDroppedCommittedPartition(copiedState, tableId, physicalPartitionId);
                            continue;
                        }
                        // The version of a replication transaction may not continuously
                        if (copiedState.getSourceType() != TransactionState.LoadJobSourceType.REPLICATION &&
                                !copiedState.isVersionOverwrite() &&
                                !isDoubleWriteToTempPartition(table, physicalPartition, partitionCommitInfo) &&
                                !copiedState.isShadowRewrite() &&
                                physicalPartition.getVisibleVersion() != partitionCommitInfo.getVersion() - 1) {
                            // prevent excessive logging
                            if (copiedState.getLastErrTimeMs() + 3000 < System.nanoTime() / 1000000) {
                                LOG.debug("transactionId {} partition {} commitInfo version {} is not equal with " +
                                                "partition visible version {} plus one, need wait",
                                        transactionId,
                                        physicalPartitionId,
                                        partitionCommitInfo.getVersion(),
                                        physicalPartition.getVisibleVersion());
                            }
                            String errMsg =
                                    String.format(
                                            "wait for publishing partition %d version %d. self version: %d. table %d",
                                            physicalPartitionId, physicalPartition.getVisibleVersion() + 1,
                                            partitionCommitInfo.getVersion(), tableId);
                            // set errMsg to transactionState instead of copiedState,
                            // because copiedState will not be upserted in this case.
                            transactionState.setErrorMsg(errMsg);
                            return transactionState;
                        }

                        if (table.isCloudNativeTableOrMaterializedView()) {
                            continue;
                        }

                        int quorumReplicaNum =
                                partitionInfo.getQuorumNum(physicalPartition.getParentId(), table.writeQuorum());

                        List<MaterializedIndex> allIndices =
                                copiedState.getPartitionLoadedIndexesWithoutLock(tableId, physicalPartition);
                        for (MaterializedIndex index : allIndices) {
                            for (Tablet tablet : index.getTablets()) {
                                int healthReplicaNum = 0;
                                for (Replica replica : ((LocalTablet) tablet).getImmutableReplicas()) {
                                    if (copiedState.isVersionOverwrite()) {
                                        // A replica whose overwrite failed lacks the versions it overwrites until a
                                        // republish or a clone brings them, which its backend then reports. Its
                                        // version in the catalog proves nothing: a double write to the temp
                                        // partition published since moves it past them.
                                        if (replica.getLastReportVersion() >= partitionCommitInfo.getVersion()) {
                                            errorReplicaIds.remove(replica.getId());
                                        }
                                        if (!errorReplicaIds.contains(replica.getId())) {
                                            ++healthReplicaNum;
                                        }
                                        continue;
                                    }
                                    if (!errorReplicaIds.contains(replica.getId())
                                            && replica.getLastFailedVersion() < 0) {
                                        if (partitionCommitInfo.isDoubleWrite()) {
                                            ++healthReplicaNum;
                                            continue;
                                        }
                                        // if replica not commit yet, skip it. This may happen when it's just create by clone.
                                        if (copiedState.checkReplicaNeedSkip(tablet, replica, partitionCommitInfo)) {
                                            continue;
                                        }
                                        // this means the replica is a healthy replica,
                                        // it is healthy in the past and does not have error in current load
                                        if (replica.checkVersionCatchUp(physicalPartition.getVisibleVersion(), true)) {
                                            // during rollup, the rollup replica's last failed version < 0,
                                            // it may be treated as a normal replica.

                                            // Here we still update the replica's info even if we failed to publish
                                            // this txn, for the following case:
                                            // replica A,B,C is successfully committed, but only A is successfully
                                            // published,
                                            // B and C is crashed, now we need a Clone task to repair this tablet.
                                            // So, here we update A's version info, so that clone task will clone
                                            // the latest version of data.

                                            replica.updateRowCount(partitionCommitInfo.getVersion(),
                                                    replica.getDataSize(), replica.getRowCount());
                                            ++healthReplicaNum;
                                        } else {
                                            // this means the replica has error in the past, but we did not observe it
                                            // during upgrade, one job maybe in quorum finished state, for example, A,B,C 3 replica
                                            // A,B 's version is 10, C's version is 10 but C' 10 is abnormal should be rollback
                                            // then we will detect this and set C's last failed version to 10 and last success version to 11
                                            // this logic has to be replayed in checkpoint thread
                                            replica.updateVersionInfo(replica.getVersion(),
                                                    physicalPartition.getVisibleVersion(),
                                                    partitionCommitInfo.getVersion());
                                            LOG.warn("transaction state {} has error, the replica [{}] not appeared " +
                                                            "in error replica list and its version not equal to partition " +
                                                            "commit version or commit version - 1 if it's not a upgrade " +
                                                            "stage, its a fatal error. ",
                                                    copiedState, replica);
                                        }
                                    } else if (replica.getVersion() >= partitionCommitInfo.getVersion()) {
                                        // the replica's version is larger than or equal to current transaction partition's version
                                        // the replica is normal, then remove it from error replica ids
                                        errorReplicaIds.remove(replica.getId());
                                        ++healthReplicaNum;
                                    }
                                }

                                if (healthReplicaNum < quorumReplicaNum) {
                                    // prevent excessive logging
                                    if (copiedState.getLastErrTimeMs() + 3000 < System.nanoTime() / 1000000) {
                                        LOG.info(
                                                "publish version failed for transaction {} on tablet {}, with only {} " +
                                                        "replicas less than quorum {}",
                                                copiedState, tablet, healthReplicaNum, quorumReplicaNum);
                                    }
                                    String errMsg = String.format(
                                            "publish on tablet %d failed. succeed replica num %d less than quorum %d."
                                                    + " table: %d, partition: %d, publish version: %d",
                                            tablet.getId(), healthReplicaNum, quorumReplicaNum, tableId,
                                            physicalPartitionId,
                                            physicalPartition.getVisibleVersion() + 1);
                                    // set errMsg to transactionState instead of copiedState,
                                    // because copiedState will not be upserted in this case.
                                    transactionState.setErrorMsg(errMsg);
                                    hasError = true;
                                }

                                // collect unknown replicas
                                long tabletId = tablet.getId();
                                for (Replica replica : ((LocalTablet) tablet).getImmutableReplicas()) {
                                    long replicaId = replica.getId();
                                    long backendId = replica.getBackendId();

                                    if (errorReplicaIds.contains(replicaId)) {
                                        continue;
                                    }

                                    if (copiedState.tabletCommitInfosContainsReplica(tabletId, backendId, replicaId)) {
                                        continue;
                                    }

                                    copiedState.addUnknownReplica(replicaId);
                                }
                            }
                        }
                    }
                    for (Long partitionId : droppedPartitionIds) {
                        tableCommitInfo.removePartition(partitionId);
                    }
                }
                for (Long tableId : droppedTableIds) {
                    copiedState.removeTable(tableId);
                }
                if (hasError) {
                    LOG.warn("transaction state {} has error, the replica not appeared in error replica list and its " +
                                    "version not equal to partition commit version or commit version - 1 if it's not a " +
                                    "upgrade stage, its a fatal error. ",
                            copiedState);
                    return transactionState;
                }
                copiedState.setErrorReplicas(errorReplicaIds);
                copiedState.setFinishTime(System.currentTimeMillis());
                copiedState.clearErrorMsg();
                copiedState.setTransactionStatus(TransactionStatus.VISIBLE);
                // TODO(cmy): We found a very strange problem. When delete-related transactions are processed here,
                // subsequent `updateCatalogAfterVisible()` is called, but it does not seem to be executed here
                // (because the relevant editlog does not see the log of visible transactions).
                // So I add a log here for observation.
                LOG.debug("after set transaction {} to visible", copiedState);

                final TransactionState finalState = copiedState;
                persistTxnStateInTxnLevelLock(copiedState, wal -> {
                    writeLock();
                    try {
                        unprotectUpsertTransactionState(finalState);
                    } finally {
                        writeUnlock();
                    }
                });


                try {
                    copiedState.afterStateTransform(TransactionStatus.VISIBLE, true, "");
                } catch (Throwable t) {
                    LOG.warn("transaction after state transform failed: {}", copiedState, t);
                }

                Span updateCatalogSpan = TraceManager.startSpan("updateCatalogAfterVisible", finishSpan);
                try {
                    updateCatalogAfterVisible(copiedState, db);
                } finally {
                    updateCatalogSpan.end();
                }
            } catch (Exception e) {
                LOG.warn("finish transaction failed", e);
                throw e;
            } finally {
                transactionState.writeUnlock();
            }
        } finally {
            locker.unLockTablesWithIntensiveDbLock(db.getId(), tableIdList, LockType.WRITE);
            finishSpan.end();
        }

        resetTransactionStateTabletCommitInfos(copiedState);
        copiedState.notifyVisible();
        // do after transaction finish
        GlobalStateMgr.getCurrentState().getOperationListenerBus().onStreamJobTransactionFinish(copiedState);
        GlobalStateMgr.getCurrentState().getLocalMetastore().handleMVRepair(copiedState);
        LOG.info("finish transaction {} successfully", copiedState);
        updateTransactionMetrics(copiedState);
        return copiedState;
    }

    // A column-subset INSERT that InsertAnalyzer planned as a plain insert filled its missing columns
    // with defaults, which is only correct while no row exists in its target partitions. Any
    // transaction committed to those partitions since it was planned would have its columns
    // overwritten. nextVersion advances only under this manager's lock, when a transaction is
    // assigned its version, so checking it here settles the race for every concurrent writer: the
    // first one through takes the initial version, every later one sees a larger value and must be
    // re-planned, which the retry does as a partial update.
    private void checkPartitionsStillEmptyForPlainInsert(TransactionState transactionState, Database db)
            throws TransactionException {
        if (!transactionState.requiresEmptyPartitions()) {
            return;
        }
        for (TableCommitInfo tableCommitInfo : transactionState.getIdToTableCommitInfos().values()) {
            Table table = globalStateMgr.getLocalMetastore().getTable(db.getId(), tableCommitInfo.getTableId());
            if (!(table instanceof OlapTable)) {
                continue;
            }
            OlapTable olapTable = (OlapTable) table;
            for (PartitionCommitInfo partitionCommitInfo : tableCommitInfo.getIdToPartitionCommitInfo().values()) {
                PhysicalPartition partition = olapTable.getPhysicalPartition(partitionCommitInfo.getPhysicalPartitionId());
                if (partition == null) {
                    continue;
                }
                if (partition.getNextVersion() != PhysicalPartition.PARTITION_INIT_VERSION + 1) {
                    throw new PlainInsertOnEmptyPartitionsConflictException(String.format(
                            "partition %d of table %s received other writes while this INSERT was planned as a "
                                    + "plain insert on an empty partition, retry the statement",
                            partition.getId(), olapTable.getName()));
                }
            }
        }
    }

    // Adds to leftOutDoubleWritePartitionIds the physical partitions of online optimize temp partitions that the
    // transaction double wrote but leaves out of its commit.
    protected boolean unprotectedCommitPreparedTransaction(TransactionState transactionState, Database db,
                                                           List<Long> leftOutDoubleWritePartitionIds) {
        // transaction state is modified during check if the transaction could be committed
        if (transactionState.getTransactionStatus() != TransactionStatus.PREPARED) {
            return false;
        }
        // commit timestamps needs to be strictly monotonically increasing
        long commitTs = reserveCommitTs();
        transactionState.setCommitTime(commitTs);
        // update transaction state version
        transactionState.setTransactionStatus(TransactionStatus.COMMITTED);

        // update global transaction id
        transactionState.setGlobalTransactionId(GlobalStateMgr.getCurrentState().getGtidGenerator().nextGtid());

        Iterator<TableCommitInfo> tableCommitInfoIterator =
                transactionState.getIdToTableCommitInfos().values().iterator();
        while (tableCommitInfoIterator.hasNext()) {
            TableCommitInfo tableCommitInfo = tableCommitInfoIterator.next();
            long tableId = tableCommitInfo.getTableId();
            OlapTable table = (OlapTable) globalStateMgr.getLocalMetastore().getTable(db.getId(), tableId);
            // table maybe dropped between commit and publish, ignore this error
            if (table == null) {
                transactionState.removeTable(tableId);
                LOG.warn("table {} is dropped, skip version check and remove it from transaction state {}",
                        tableId,
                        transactionState);
                continue;
            }
            Map<Long, PartitionCommitInfo> doubleWritePartitionCommitInfos = Maps.newHashMap();
            Map<Long, Long> doubleWritePartitionVersions = Maps.newHashMap();
            Map<Long, PartitionCommitInfo> doubleWriteSourceCommitInfos = Maps.newHashMap();
            Iterator<PartitionCommitInfo> partitionCommitInfoIterator = tableCommitInfo.getIdToPartitionCommitInfo()
                    .values().iterator();
            while (partitionCommitInfoIterator.hasNext()) {
                PartitionCommitInfo partitionCommitInfo = partitionCommitInfoIterator.next();
                long partitionId = partitionCommitInfo.getPhysicalPartitionId();
                PhysicalPartition partition = table.getPhysicalPartition(partitionId);
                // partition maybe dropped between commit and publish version, ignore this error
                if (partition == null) {
                    partitionCommitInfoIterator.remove();
                    LOG.warn("partition {} is dropped, skip and remove it from transaction state {}",
                            partitionId,
                            transactionState);
                    continue;
                }
                // A shadow-rewrite txn allocates no partition version; its PartitionCommitInfo keeps
                // its sentinel version (-1) and is converted to an op_schema_change log at publish.
                if (transactionState.isShadowRewrite()) {
                    continue;
                }
                long parentPartitionId = partition.getParentId();
                if (transactionState.getSourceType() == TransactionState.LoadJobSourceType.REPLICATION) {
                    ReplicationTxnCommitAttachment replicationTxnAttachment =
                            (ReplicationTxnCommitAttachment) transactionState
                                    .getTxnCommitAttachment();
                    Map<Long, Long> partitionVersions = replicationTxnAttachment.getPartitionVersions();
                    long newDataVersion = partitionVersions.get(partitionCommitInfo.getPhysicalPartitionId());
                    long dataVersionDiff = newDataVersion - partition.getDataVersion();
                    partitionCommitInfo.setVersion(partition.getCommittedVersion() + dataVersionDiff);
                    partitionCommitInfo.setDataVersion(newDataVersion);
                    Map<Long, Long> partitionVersionEpochs = replicationTxnAttachment.getPartitionVersionEpochs();
                    if (partitionVersionEpochs != null) {
                        long newVersionEpoch = partitionVersionEpochs.get(partitionCommitInfo.getPhysicalPartitionId());
                        partitionCommitInfo.setVersionEpoch(newVersionEpoch);
                    }
                } else if (transactionState.isVersionOverwrite()) {
                    partitionCommitInfo.setVersion(((InsertTxnCommitAttachment) transactionState
                            .getTxnCommitAttachment()).getPartitionVersion());
                    // reset data version to visible version
                    partitionCommitInfo.setDataVersion(partitionCommitInfo.getVersion());
                    if (partition.getVersionTxnType() == TransactionType.TXN_REPLICATION) {
                        partitionCommitInfo.setVersionEpoch(GlobalStateMgr.getCurrentState().getGtidGenerator().nextGtid());
                    }
                } else {
                    // double write logic partition
                    Map<Long, Long> doubleWritePartitions = table.getDoubleWritePartitions();
                    if (doubleWritePartitions != null && !doubleWritePartitions.isEmpty()) {
                        if (doubleWritePartitions.containsValue(parentPartitionId)) {
                            doubleWritePartitionCommitInfos.put(parentPartitionId, partitionCommitInfo);
                        } else {
                            // double write partition version is the same as the original partition
                            if (doubleWritePartitions.containsKey(parentPartitionId)) {
                                doubleWritePartitionVersions.put(doubleWritePartitions.get(parentPartitionId),
                                        partition.getNextVersion());
                                doubleWriteSourceCommitInfos.put(doubleWritePartitions.get(parentPartitionId),
                                        partitionCommitInfo);
                            }
                            partitionCommitInfo.setVersion(partition.getNextVersion());
                            LOG.info("set partition {}:{} version to {} in transaction {}",
                                    parentPartitionId, partitionId, partitionCommitInfo.getVersion(), transactionState);
                        }
                    } else {
                        partitionCommitInfo.setVersion(partition.getNextVersion());
                    }
                    // update data version
                    partitionCommitInfo.setDataVersion(partition.getNextDataVersion());
                    if (transactionState.getSourceType() != TransactionState.LoadJobSourceType.LAKE_COMPACTION &&
                            partition.getVersionTxnType() == TransactionType.TXN_REPLICATION) {
                        partitionCommitInfo.setVersionEpoch(GlobalStateMgr.getCurrentState().getGtidGenerator().nextGtid());
                    }
                    LOG.debug("set partition {} version to {} in transaction {}",
                            partitionId, partitionCommitInfo.getVersion(), transactionState);
                }
                // versionTime has different meanings in shared data and shared nothing mode.
                // In shared nothing mode, versionTime is the time when the transaction was
                // committed, while in shared data mode, versionTime is the time when the
                // transaction was successfully published. This is a design error due to
                // carelessness, and should have been consistent here.
                partitionCommitInfo.setVersionTime(table.isCloudNativeTableOrMaterializedView() ? 0 : commitTs);
            }

            // set double write partition version
            for (Map.Entry<Long, PartitionCommitInfo> entry : doubleWritePartitionCommitInfos.entrySet()) {
                long tempPartitionId = entry.getKey();
                PartitionCommitInfo partitionCommitInfo = entry.getValue();
                Long version = doubleWritePartitionVersions.get(tempPartitionId);
                if (version == null) {
                    continue;
                }
                Long rewriteVersion = table.getDoubleWriteRewriteVersion(tempPartitionId);
                if (rewriteVersion == null || version <= rewriteVersion) {
                    // The online optimize rewrite copies this load from the source partition: the job fixes the
                    // version it reads at no lower than any version committed before. The temp partition must hold
                    // no double-written version at or below the rewrite's version overwrite, see
                    // OnlineOptimizeJobV2.fixRewriteVersion.
                    // The listener may have put the dictionary metadata of the load on this partition only.
                    doubleWriteSourceCommitInfos.get(tempPartitionId).takeDictMetadataFrom(partitionCommitInfo);
                    tableCommitInfo.getIdToPartitionCommitInfo().remove(partitionCommitInfo.getPhysicalPartitionId());
                    leftOutDoubleWritePartitionIds.add(partitionCommitInfo.getPhysicalPartitionId());
                    LOG.info("leave double write partition {}:{} out of transaction {}: version {} is not above the "
                                    + "rewrite version {}", tempPartitionId, partitionCommitInfo.getPhysicalPartitionId(),
                            transactionState.getTransactionId(), version, rewriteVersion);
                    continue;
                }
                partitionCommitInfo.setVersion(version);
                partitionCommitInfo.setIsDoubleWrite(true);
                // The job swaps the temp partition in without waiting for this load to become visible, and the swap
                // drops the source partition, which the listener may have put the dictionary metadata of the load on.
                partitionCommitInfo.takeDictMetadataFrom(doubleWriteSourceCommitInfos.get(tempPartitionId));
                LOG.info("set double write partition {}:{} version to {} in transaction {}",
                        tempPartitionId, partitionCommitInfo.getPhysicalPartitionId(), version, transactionState);
            }
        }

        return true;
    }

    /**
     * A double write of an online optimize takes the version of its source partition, so its temp partition sees
     * gaps and does not wait for the version below it: the source partition already orders the transactions. Once
     * the job has swapped the temp partition in, the source partition is gone and the double writes still pending
     * are the next versions of the swapped-in partition, which have to become visible in order like any load.
     */
    private static boolean isDoubleWriteToTempPartition(OlapTable table, PhysicalPartition partition,
                                                        PartitionCommitInfo partitionCommitInfo) {
        return partitionCommitInfo.isDoubleWrite() && table.isTempPartition(partition.getParentId());
    }

    /**
     * Drops the double writes a committed transaction left out of online optimize temp partitions from the backends
     * that took part in it. No publish of the transaction reaches these partitions, so the backends would otherwise
     * keep the committed rowsets in their transaction manager until they expire, and under steady loads enough of
     * them pile up there to make the backends refuse new transactions. A backend this misses reports them as
     * expired later, see ReportHandler.
     */
    private static void clearLeftOutDoubleWrites(TransactionState transactionState, List<Long> partitionIds) {
        if (partitionIds.isEmpty()) {
            return;
        }
        AgentBatchTask batchTask = new AgentBatchTask();
        for (long backendId : transactionState.getPublishVersionTasks().keySet()) {
            batchTask.addTask(new ClearTransactionTask(backendId, transactionState.getTransactionId(), partitionIds,
                    transactionState.getTransactionType()));
        }
        AgentTaskExecutor.submit(batchTask);
    }

    private long reserveCommitTs() {
        Preconditions.checkState(transactionLock.isWriteLockedByCurrentThread());
        long commitTs = Math.max(System.currentTimeMillis(), maxCommitTs + 1);
        maxCommitTs = commitTs;
        return commitTs;
    }

    // for add/update/delete TransactionState
    protected void unprotectUpsertTransactionState(TransactionState transactionState) {
        // it's OK if getCommitTime() returns -1
        maxCommitTs = Math.max(maxCommitTs, transactionState.getCommitTime());
        if (!transactionState.getTransactionStatus().isFinalStatus()) {
            if (idToRunningTransactionState.put(transactionState.getTransactionId(), transactionState) == null) {
                if (transactionState.getSourceType() == TransactionState.LoadJobSourceType.ROUTINE_LOAD_TASK) {
                    runningRoutineLoadTxnNums++;
                } else {
                    runningTxnNums++;
                }
            }
            if ((Config.enable_new_publish_mechanism || RunMode.isSharedDataMode()) &&
                    transactionState.getTransactionStatus() == TransactionStatus.COMMITTED) {
                transactionGraph.add(transactionState.getTransactionId(), transactionState.getTableIdList());
            }
        } else {
            if (idToRunningTransactionState.remove(transactionState.getTransactionId()) != null) {
                if (transactionState.getSourceType() == TransactionState.LoadJobSourceType.ROUTINE_LOAD_TASK) {
                    runningRoutineLoadTxnNums--;
                } else {
                    runningTxnNums--;
                }
            }
            if (transactionState.getSourceType() == TransactionState.LoadJobSourceType.LAKE_COMPACTION) {
                // make sure remove txn from startup active compaction transaction map for visible/aborted state
                // The startup active compaction transaction map is built when FE starts, and it is used to track the
                // active compaction txn when FE restarts.
                GlobalStateMgr.getCurrentState().getCompactionMgr()
                        .removeFromStartupActiveCompactionTransactionMap(transactionState.getTransactionId());
            }
            transactionGraph.remove(transactionState.getTransactionId());
            // A transaction may reach a final status more than once (a duplicated finish, a replayed edit
            // log, an image load). The deque is what removeExpiredTxns walks and it must hold every
            // transaction exactly once: a second entry would count twice against label_keep_max_num and
            // be cleaned a second time after its label mapping was already removed.
            if (idToFinalStatusTransactionState.put(transactionState.getTransactionId(), transactionState) == null) {
                finalStatusTransactionStateDeque.add(transactionState);
                finalStatusTxnNum = idToFinalStatusTransactionState.size();
            }
        }
        updateTxnLabels(transactionState);
    }

    private void persistTxnStateInTxnLevelLock(TransactionState transactionState, WALApplier walApplier) {
        if (transactionState.getTransactionStatus() != TransactionStatus.PREPARE
                || transactionState.getSourceType() == TransactionState.LoadJobSourceType.FRONTEND) {
            // if this is a prepared txn, and load source type is not FRONTEND
            // no need to persist it. if prepare txn lost, the following commit will just be failed.
            // user only need to retry this txn.
            // The FRONTEND type txn is committed and running asynchronously, so we have to persist it.
            long start = System.currentTimeMillis();
            editLog.logInsertTransactionState(transactionState, walApplier);
            LOG.debug("insert txn state for txn {}, current state: {}, cost: {}ms",
                    transactionState.getTransactionId(), transactionState.getTransactionStatus(),
                    System.currentTimeMillis() - start);
        } else {
            walApplier.apply(transactionState);
        }
    }

    private void persistTxnStateBatchInTxnLevelLock(TransactionStateBatch stateBatch, WALApplier walApplier) {
        long start = System.currentTimeMillis();
        editLog.logInsertTransactionStateBatch(stateBatch, walApplier);
        LOG.debug("insert txn state visible for txnIds batch {}, cost: {}ms",
                stateBatch.getTxnIds(), System.currentTimeMillis() - start);
    }

    // The status of stateBach is VISIBLE or ABORTED
    public void unprotectSetTransactionStateBatch(TransactionStateBatch stateBatch) {
        for (TransactionState transactionState : stateBatch.getTransactionStates()) {
            if (idToRunningTransactionState.remove(transactionState.getTransactionId()) != null) {
                if (transactionState.getSourceType() == TransactionState.LoadJobSourceType.ROUTINE_LOAD_TASK) {
                    runningRoutineLoadTxnNums--;
                } else {
                    runningTxnNums--;
                }
            }
            if (transactionState.getSourceType() == TransactionState.LoadJobSourceType.LAKE_COMPACTION) {
                // make sure remove txn from startup active compaction transaction map for visible/aborted state
                // The startup active compaction transaction map is built when FE starts, and it is used to track the
                // active compaction txn when FE restarts.
                GlobalStateMgr.getCurrentState().getCompactionMgr()
                        .removeFromStartupActiveCompactionTransactionMap(transactionState.getTransactionId());
            }
            transactionGraph.remove(transactionState.getTransactionId());
            // See unprotectUpsertTransactionState(): enqueue a transaction at most once.
            if (idToFinalStatusTransactionState.put(transactionState.getTransactionId(), transactionState) == null) {
                finalStatusTransactionStateDeque.add(transactionState);
                finalStatusTxnNum = idToFinalStatusTransactionState.size();
            }
            updateTxnLabels(transactionState);
        }
    }

    private void updateTxnLabels(TransactionState transactionState) {
        Set<Long> txnIds = labelToTxnIds.computeIfAbsent(transactionState.getLabel(), k -> Sets.newHashSet());
        txnIds.add(transactionState.getTransactionId());
    }

    public void abortTransaction(String label, String reason) throws StarRocksException {
        Preconditions.checkNotNull(label);
        long transactionId = -1;
        readLock();
        try {
            Set<Long> existingTxns = unprotectedGetTxnIdsByLabel(label);
            if (existingTxns == null || existingTxns.isEmpty()) {
                throw new TransactionNotFoundException(label);
            }
            // find PREPARE txn. For one load label, there should be only one PREPARE txn.
            TransactionState prepareTxn = null;
            for (Long txnId : existingTxns) {
                TransactionState txn = unprotectedGetTransactionState(txnId);
                if (txn.getTransactionStatus() == TransactionStatus.PREPARE) {
                    prepareTxn = txn;
                    break;
                }
            }

            if (prepareTxn == null) {
                throw new TransactionNotFoundException(label);
            }

            transactionId = prepareTxn.getTransactionId();
        } finally {
            readUnlock();
        }
        abortTransaction(transactionId, reason, null);
    }

    public void abortAllRunningTransaction() throws StarRocksException {
        for (Map.Entry<Long, TransactionState> entry : idToRunningTransactionState.entrySet()) {
            abortTransaction(entry.getKey(), "The cluster is under safe mode!", null);
        }
    }

    public void abortTransaction(long transactionId, String reason, TxnCommitAttachment txnCommitAttachment)
            throws StarRocksException {
        abortTransaction(transactionId, true, reason, txnCommitAttachment,
                Collections.emptyList(), Collections.emptyList());
    }

    /**
     * Mark a COMMITTED but publish-stuck transaction as a no-op publish. The
     * txn's data contribution is discarded; partition visible version still
     * advances by writing a metadata file with no data changes from this txn.
     * Used by the ADMIN SKIP COMMITTED TRANSACTION SQL.
     *
     * <p>Phase-1 scope: only supports load (incl. routine/stream) and
     * compaction txns on lake tables with {@code file_bundling=true}.
     * Alter / schema-change txns are rejected (will be supported in phase 2).
     *
     * <p>Behavior:
     * <ol>
     *   <li>Validate state is COMMITTED, source type is allowed, all affected
     *       tables are lake + file_bundling.</li>
     *   <li>Mark the txn with {@code isNoOpPublish=true} and persist to edit
     *       log (durable before any BE RPC).</li>
     *   <li>Return immediately. {@link PublishVersionDaemon} picks up the
     *       flag on its next tick and propagates it to BE via
     *       {@link com.starrocks.proto.TxnInfoPB#noOpPublish}, where BE's
     *       publish loop bypasses txn-log loading and apply for this txn.</li>
     * </ol>
     *
     * <p>Race resolution: if a publish RPC was already in flight when the
     * admin command landed, FE waits for it to complete or fail naturally;
     * subsequent retries (or the first retry after failure) pick up the
     * persisted flag. If the in-flight publish happens to succeed first,
     * the txn becomes VISIBLE normally and the no-op publish flag becomes a
     * no-op itself (audit log records the race outcome).
     */
    public void markCommittedTransactionAsNoOpPublish(long transactionId, String reason) throws StarRocksException {
        if (!Config.enable_admin_skip_committed_txn) {
            throw new StarRocksException(
                    "ADMIN SKIP COMMITTED TRANSACTION is disabled. "
                            + "Set FE config enable_admin_skip_committed_txn=true to enable it. "
                            + "This is an operator-only escape hatch for publish-stuck transactions; "
                            + "use with care.");
        }

        TransactionState transactionState;
        writeLock();
        try {
            transactionState = unprotectedGetTransactionState(transactionId);
            if (transactionState == null) {
                throw new StarRocksException("transaction " + transactionId + " does not exist");
            }
        } finally {
            writeUnlock();
        }
        // NOTE: the per-txn writeLock acquired below does NOT prevent a concurrent
        // finishTransaction() from copy-on-writing the entry to VISIBLE and moving
        // it from idToRunningTransactionState to idToFinalStatusTransactionState
        // BEFORE we even try to take that lock. finishTransaction modifies a copy,
        // so our `transactionState` reference would still read COMMITTED even
        // though the canonical map entry is already VISIBLE. Without re-validating
        // identity inside the per-txn lock we would happily overwrite the VISIBLE
        // entry with a stale COMMITTED-with-marker copy and resurrect the txn.
        // Identity re-check is performed below after acquiring the per-txn lock.

        // Validate source type. v1 supports load + compaction only. See
        // TransactionState.LoadJobSourceType for the canonical list.
        TransactionState.LoadJobSourceType sourceType = transactionState.getSourceType();
        switch (sourceType) {
            case FRONTEND:
            case BACKEND_STREAMING:
            case INSERT_STREAMING:
            case ROUTINE_LOAD_TASK:
            case BATCH_LOAD_JOB:
            case FRONTEND_STREAMING:
            case BYPASS_WRITE:
            case MULTI_STATEMENT_STREAMING:
            case LAKE_COMPACTION:
                break;
            default:
                throw new StarRocksException(
                        "transaction " + transactionId + " has source type " + sourceType
                                + " which is not supported by ADMIN SKIP COMMITTED TRANSACTION in this version. "
                                + "Only load and lake-compaction txns are supported in phase 1; "
                                + "alter/schema-change txns will be supported in a later release.");
        }

        // Validate all affected tables are lake + file_bundling. Per the design,
        // non-file-bundling tables can have partial-publish states that this
        // feature cannot make atomic; bundled mode's aggregator-write guarantees
        // partition-wide atomicity for the no-op-publish path.
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (db == null) {
            throw new StarRocksException("database " + dbId + " does not exist");
        }
        for (Long tableId : transactionState.getTableIdList()) {
            Table table = db.getTable(tableId);
            if (table == null) {
                // Same posture as finishTransaction: a table dropped between
                // commit and recovery has no live state to validate against;
                // the partition-version advance is still safe because there is
                // nothing left to be inconsistent with. Log so operators see
                // it in the same way as the normal publish path.
                LOG.warn("ADMIN SKIP COMMITTED TRANSACTION: table {} is dropped, skipping "
                        + "file_bundling validation for txn {}", tableId, transactionId);
                continue;
            }
            if (!(table instanceof OlapTable) || !((OlapTable) table).isCloudNativeTable()) {
                throw new StarRocksException("table " + table.getName()
                        + " is not a shared-data (lake) table; ADMIN SKIP COMMITTED TRANSACTION only "
                        + "supports shared-data tables");
            }
            OlapTable olapTable = (OlapTable) table;
            if (!Boolean.TRUE.equals(olapTable.isFileBundling())) {
                throw new StarRocksException("table " + table.getName()
                        + " does not have file_bundling=true; ADMIN SKIP COMMITTED TRANSACTION only "
                        + "supports lake tables with file_bundling enabled. "
                        + "Enable it via: ALTER TABLE " + table.getName()
                        + " SET ('file_bundling' = 'true'); or use other recovery paths "
                        + "(drop partition / rebuild).");
            }
        }

        // Validate state and persist the no-op-publish flag. Done under per-txn
        // write lock so we don't race with finishTransaction marking it VISIBLE.
        TransactionState copiedState;
        transactionState.writeLock();
        try {
            // Identity re-check: if finishTransaction completed between our
            // snapshot and lock acquisition, the canonical map entry is now a
            // *different* TransactionState object (VISIBLE), and our reference
            // points at an orphaned copy whose status field still reads
            // COMMITTED. Refusing here avoids resurrecting the finished txn by
            // upserting a stale COMMITTED-with-marker entry.
            writeLock();
            TransactionState canonical;
            try {
                canonical = unprotectedGetTransactionState(transactionId);
            } finally {
                writeUnlock();
            }
            if (canonical != transactionState) {
                throw new StarRocksException("transaction " + transactionId
                        + " state changed concurrently (likely completed publish or aborted "
                        + "between lookup and lock acquisition); retry the ADMIN SKIP if it "
                        + "is still stuck in COMMITTED");
            }
            if (transactionState.getTransactionStatus() == TransactionStatus.VISIBLE) {
                throw new StarRocksException("transaction " + transactionId
                        + " is already VISIBLE; cannot mark a finished transaction as no-op publish");
            }
            if (transactionState.getTransactionStatus() == TransactionStatus.ABORTED) {
                throw new StarRocksException("transaction " + transactionId
                        + " is already ABORTED; cannot mark an aborted transaction as no-op publish");
            }
            if (transactionState.getTransactionStatus() != TransactionStatus.COMMITTED) {
                throw new StarRocksException("transaction " + transactionId
                        + " is in state " + transactionState.getTransactionStatus()
                        + ", not COMMITTED; ADMIN SKIP COMMITTED TRANSACTION only handles COMMITTED txns. "
                        + "PREPARED loads usually time out on their own or can be cancelled via the "
                        + "loader-specific path (e.g. CANCEL LOAD for broker load, "
                        + "POST /api/transaction/rollback for stream load).");
            }
            if (transactionState.isNoOpPublish()) {
                // Idempotent: already marked. Just log and return.
                LOG.info("transaction {} already marked as no-op publish (reason: {}), re-issue ignored",
                        transactionId, transactionState.getNoOpPublishReason());
                return;
            }

            copiedState = new TransactionState(transactionState);
            copiedState.markAsNoOpPublish(reason);

            // Persist + upsert MUST stay inside the per-txn writeLock window.
            // Releasing the lock here and then upserting reopens the race we
            // just guarded against: finishTransaction() could finalize the txn
            // as VISIBLE in the gap, and our stale copiedState upsert would
            // resurrect it as COMMITTED. All other state-transition paths in
            // this file follow this same lock-then-persist-then-unlock layout.
            final TransactionState finalState = copiedState;
            persistTxnStateInTxnLevelLock(finalState, wal -> {
                writeLock();
                try {
                    unprotectUpsertTransactionState(finalState);
                } finally {
                    writeUnlock();
                }
            });

            LOG.warn("ADMIN SKIP COMMITTED TRANSACTION: marked txn {} as no-op publish, reason='{}', "
                    + "sourceType={}, affectedTables={}. PublishVersionDaemon will propagate the flag "
                    + "to BE on next tick.",
                    transactionId, reason, sourceType, transactionState.getTableIdList());
        } finally {
            transactionState.writeUnlock();
        }
    }

    private void processNotFoundTxn(long transactionId, String reason, TxnCommitAttachment txnCommitAttachment) {
        if (txnCommitAttachment == null) {
            return;
        }
        if (txnCommitAttachment instanceof RLTaskTxnCommitAttachment) {
            GlobalStateMgr.getCurrentState().getRoutineLoadMgr().setRoutineLoadJobOtherMsg(reason, txnCommitAttachment);
        }
    }

    // Whether the transaction can be aborted, without changing it: false when there is nothing to abort, and
    // TransactionAlreadyCommitException when it is already committed.
    private static boolean checkAbortable(TransactionState transactionState, boolean abortPrepared)
            throws TransactionAlreadyCommitException {
        if (transactionState.getTransactionStatus() == TransactionStatus.ABORTED) {
            return false;
        }
        if (transactionState.getTransactionStatus() == TransactionStatus.PREPARED && !abortPrepared) {
            return false;
        }
        if (transactionState.getTransactionStatus() == TransactionStatus.COMMITTED
                || transactionState.getTransactionStatus() == TransactionStatus.VISIBLE) {
            String msg = String.format("transaction %d state is %s, could not abort",
                    transactionState.getTransactionId(), transactionState.getTransactionStatus().toString());
            LOG.warn(msg);
            throw new TransactionAlreadyCommitException(msg);
        }
        return true;
    }

    private boolean unprotectAbortTransaction(TransactionState transactionState, boolean abortPrepared, String reason)
            throws StarRocksException {
        if (!checkAbortable(transactionState, abortPrepared)) {
            return false;
        }
        transactionState.setFinishTime(System.currentTimeMillis());
        transactionState.setReason(reason);
        transactionState.setTransactionStatus(TransactionStatus.ABORTED);
        return true;
    }

    protected List<List<Comparable>> getTableTransInfo(long txnId) throws AnalysisException {
        List<List<Comparable>> tableInfos = new ArrayList<>();
        readLock();
        try {
            TransactionState transactionState = unprotectedGetTransactionState(txnId);
            if (null == transactionState) {
                throw new AnalysisException("Transaction[" + txnId + "] does not exist.");
            }

            for (Map.Entry<Long, TableCommitInfo> entry : transactionState.getIdToTableCommitInfos().entrySet()) {
                List<Comparable> tableInfo = new ArrayList<>();
                tableInfo.add(entry.getKey());
                tableInfo.add(Joiner.on(", ").join(entry.getValue().getIdToPartitionCommitInfo().values().stream().map(
                        PartitionCommitInfo::getPhysicalPartitionId).collect(Collectors.toList())));
                tableInfos.add(tableInfo);
            }
        } finally {
            readUnlock();
        }
        return tableInfos;
    }

    protected List<List<Comparable>> getPartitionTransInfo(long txnId, long tableId) throws AnalysisException {
        List<List<Comparable>> partitionInfos = new ArrayList<List<Comparable>>();
        readLock();
        try {
            TransactionState transactionState = unprotectedGetTransactionState(txnId);
            if (null == transactionState) {
                throw new AnalysisException("Transaction[" + txnId + "] does not exist.");
            }
            TableCommitInfo tableCommitInfo = transactionState.getIdToTableCommitInfos().get(tableId);
            Map<Long, PartitionCommitInfo> idToPartitionCommitInfo = tableCommitInfo.getIdToPartitionCommitInfo();
            for (Map.Entry<Long, PartitionCommitInfo> entry : idToPartitionCommitInfo.entrySet()) {
                List<Comparable> partitionInfo = new ArrayList<Comparable>();
                partitionInfo.add(entry.getKey());
                partitionInfo.add(entry.getValue().getVersion());
                partitionInfos.add(partitionInfo);
            }
        } finally {
            readUnlock();
        }
        return partitionInfos;
    }

    public void removeExpiredTxns(long currentMillis) {
        writeLock();
        try {
            StringBuilder expiredTxnMsgs = new StringBuilder(1024);
            String prefix = "";
            int numJobsToRemove = getTransactionNum() - Config.label_keep_max_num;
<<<<<<< HEAD
            while (!finalStatusTransactionStateDeque.isEmpty()) {
                TransactionState transactionState = finalStatusTransactionStateDeque.getFirst();
                if (transactionState.isExpired(currentMillis) || numJobsToRemove > 0) {
                    finalStatusTransactionStateDeque.pop();
                    clearTransactionState(transactionState);
                    --numJobsToRemove;
=======
            int countEvicted = 0;
            long youngestCountEvictedAgeMs = Long.MAX_VALUE;
            int countFailed = 0;
            long firstFailedTxnId = -1;
            Exception firstFailure = null;
            while (!finalStatusTransactionStateDeque.isEmpty()) {
                TransactionState transactionState = finalStatusTransactionStateDeque.getFirst();
                boolean ageExpired = transactionState.isExpired(currentMillis);
                if (ageExpired || numJobsToRemove > 0) {
                    finalStatusTransactionStateDeque.pop();
                    // The transaction has left the deque whether or not the cleanup below succeeds, so it
                    // always counts against the quota. Counting only the successes would evict one more
                    // unexpired transaction for every failure.
                    --numJobsToRemove;
                    try {
                        clearTransactionState(transactionState);
                    } catch (Exception e) {
                        // One transaction that cannot be cleaned must not end the round for the ones behind it.
                        if (countFailed++ == 0) {
                            firstFailedTxnId = transactionState.getTransactionId();
                            firstFailure = e;
                        }
                        continue;
                    }
                    if (!ageExpired) {
                        // Removed purely because the finished-txn count exceeds label_keep_max_num, even
                        // though it has not yet reached label_keep_max_second. This is the eviction that
                        // can make a connector re-commit after a savepoint/resume see the txn as missing.
                        // A transaction that failed to be cleaned is not counted: it has not gone missing.
                        ++countEvicted;
                        youngestCountEvictedAgeMs =
                                Math.min(youngestCountEvictedAgeMs, currentMillis - transactionState.getFinishTime());
                    }
>>>>>>> fdd0953cc28... [Enhancement] Keep cleaning finished transactions when one of them fails (#72523)
                    expiredTxnMsgs.append(prefix);
                    prefix = ", ";
                    expiredTxnMsgs.append(transactionState.getTransactionId());
                    if (expiredTxnMsgs.length() > 4096) {
                        LOG.debug("transaction list [{}] are expired, remove them from transaction manager",
                                expiredTxnMsgs);
                        expiredTxnMsgs = new StringBuilder(1024);
                    }
                } else {
                    break;
                }
            }
            if (expiredTxnMsgs.length() > 0) {
                LOG.debug("transaction list [{}] are expired, remove them from transaction manager",
                        expiredTxnMsgs);
            }
<<<<<<< HEAD
=======
            if (countFailed > 0) {
                // One line per round however many failed, so a failure that repeats cannot flood the log.
                LOG.warn("db[{}] failed to clean {} finished transaction(s) while removing expired ones, the first "
                                + "one is txn {}. They can still be queried, and stay in memory until this FE restarts.",
                        dbId, countFailed, firstFailedTxnId, firstFailure);
                // Not counted on the checkpoint copy, for the same reason as the eviction metric below.
                if (!GlobalStateMgr.isCheckpointThread() && MetricRepo.hasInit) {
                    MetricRepo.COUNTER_TXN_CLEANUP_FAILED.increase((long) countFailed);
                }
            }
            // The checkpoint worker runs this on a throwaway copy of the state, so evictions it performs
            // are not user-visible eviction pressure: the serving manager still holds those transactions
            // and reports them itself when its own cleaner removes them. Counting the copy as well would
            // double the metric and repeat the warning.
            if (countEvicted > 0 && !GlobalStateMgr.isCheckpointThread()) {
                if (MetricRepo.hasInit) {
                    MetricRepo.COUNTER_TXN_COUNT_EVICTION.increase((long) countEvicted);
                }
                LOG.warn("db[{}] evicted {} finished transaction(s) by count (label_keep_max_num={}) before reaching "
                                + "label_keep_max_second={}s; youngest evicted was {}s old. If connectors re-commit "
                                + "after long pauses, raise label_keep_max_num or transaction_terminal_state_cache_num.",
                        dbId, countEvicted, Config.label_keep_max_num, Config.label_keep_max_second,
                        youngestCountEvictedAgeMs / 1000);
            }
            // Proactively release age-expired cache entries every cleanup cycle, so an idle database
            // does not hold them until the next read or checkpoint. This cleanup runs on every FE node.
            terminalStateCache.evictExpired();
            // Drained on every FE, including the checkpoint copy, but only the serving state reports it,
            // for the same reason as the count-eviction metric above.
            long cacheCapEvicted = terminalStateCache.drainCapacityEvictedLive();
            if (cacheCapEvicted > 0 && !GlobalStateMgr.isCheckpointThread() && MetricRepo.hasInit) {
                MetricRepo.COUNTER_TXN_TERMINAL_CACHE_CAPACITY_EVICTION.increase(cacheCapEvicted);
            }
>>>>>>> fdd0953cc28... [Enhancement] Keep cleaning finished transactions when one of them fails (#72523)
        } finally {
            finalStatusTxnNum = idToFinalStatusTransactionState.size();
            writeUnlock();
        }
    }

    private void clearTransactionState(TransactionState transactionState) {
<<<<<<< HEAD
=======
        // Remember the terminal outcome before the full state is dropped, so a later re-commit of
        // this (now evicted) transaction can be answered definitively instead of "not found".
        // If this throws, the full state below is deliberately left in place: without a cached outcome
        // it is the only thing that can still answer such a re-commit.
        terminalStateCache.put(transactionState);
>>>>>>> fdd0953cc28... [Enhancement] Keep cleaning finished transactions when one of them fails (#72523)
        idToFinalStatusTransactionState.remove(transactionState.getTransactionId());
        Set<Long> txnIds = unprotectedGetTxnIdsByLabel(transactionState.getLabel());
        // No mapping means the label has been released already, so there is nothing left to remove.
        if (txnIds != null) {
            txnIds.remove(transactionState.getTransactionId());
            if (txnIds.isEmpty()) {
                labelToTxnIds.remove(transactionState.getLabel());
            }
        }
    }

    public int getTransactionNum() {
        try {
            readLock();
            return idToRunningTransactionState.size() + finalStatusTransactionStateDeque.size();
        } finally {
            readUnlock();
        }
    }

    public List<Pair<Long, Long>> getTransactionIdByCoordinateBe(String coordinateHost, int limit) {
        ArrayList<Pair<Long, Long>> txnInfos = new ArrayList<>();
        readLock();
        try {
            idToRunningTransactionState.values().stream()
                    .filter(t -> (t.getCoordinator().sourceType == TransactionState.TxnSourceType.BE
                            && t.getCoordinator().ip.equals(coordinateHost)))
                    .limit(limit)
                    .forEach(t -> txnInfos.add(new Pair<>(t.getDbId(), t.getTransactionId())));
        } finally {
            readUnlock();
        }
        return txnInfos;
    }

    // The PREPARE transactions that a process of a backend began, told by its process uid. The uid is not persisted,
    // so a transaction replayed from the edit log has none and is left out.
    public List<Long> getPrepareTxnIdsByCoordinateProcess(long backendId, TUniqueId processUid) {
        List<Long> txnIds = new ArrayList<>();
        readLock();
        try {
            for (TransactionState txn : idToRunningTransactionState.values()) {
                TransactionState.TxnCoordinator coordinator = txn.getCoordinator();
                if (txn.getTransactionStatus() == TransactionStatus.PREPARE
                        && coordinator.sourceType == TransactionState.TxnSourceType.BE
                        && coordinator.getBackendId() == backendId
                        && processUid.equals(coordinator.getProcessUid())) {
                    txnIds.add(txn.getTransactionId());
                }
            }
        } finally {
            readUnlock();
        }
        return txnIds;
    }

    public Long getTransactionNumByCoordinateBe(String coordinateHost) {
        readLock();
        try {
            return idToRunningTransactionState.values().stream()
                    .filter(t -> (t.getCoordinator().sourceType == TransactionState.TxnSourceType.BE
                            && t.getCoordinator().ip.equals(coordinateHost)))
                    .mapToLong(item -> 1).sum();
        } finally {
            readUnlock();
        }
    }

    // get show info of a specified txnId
    public List<List<String>> getSingleTranInfo(long dbId, long txnId) throws AnalysisException {
        List<List<String>> infos = new ArrayList<List<String>>();
        readLock();
        try {
            Database db = globalStateMgr.getLocalMetastore().getDb(dbId);
            if (db == null) {
                throw new AnalysisException("Database[" + dbId + "] does not exist");
            }

            TransactionState txnState = unprotectedGetTransactionState(txnId);
            if (txnState == null) {
                throw new AnalysisException("transaction with id " + txnId + " does not exist");
            }

            List<String> info = Lists.newArrayList();
            getTxnStateInfo(txnState, info);
            infos.add(info);
        } finally {
            readUnlock();
        }
        return infos;
    }

    protected void checkRunningTxnExceedLimit(TransactionState.LoadJobSourceType sourceType)
            throws RunningTxnExceedException {
        switch (sourceType) {
            case ROUTINE_LOAD_TASK:
                // no need to check limit for routine load task:
                // 1. the number of running routine load tasks is limited by Config.max_routine_load_task_num_per_be
                // 2. if we add routine load txn to runningTxnNums, runningTxnNums will always be occupied by routine load,
                //    and other txn may not be able to submitted.
                break;
            case LAKE_COMPACTION:
                // no need to check limit for cloud native table compaction.
                // high frequency and small batch loads may cause compaction execute rarely.
                break;
            default:
                if (runningTxnNums >= Config.max_running_txn_num_per_db) {
                    throw new RunningTxnExceedException("current running txns on db " + dbId + " is "
                            + runningTxnNums + ", larger than limit " + Config.max_running_txn_num_per_db);
                }
                break;
        }
    }

    private void updateCatalogAfterCommitted(TransactionState transactionState, Database db) {
        for (TableCommitInfo tableCommitInfo : transactionState.getIdToTableCommitInfos().values()) {
            long tableId = tableCommitInfo.getTableId();
            Table table = globalStateMgr.getLocalMetastore().getTable(db.getId(), tableId);
            TransactionLogApplier applier = txnLogApplierFactory.create(table);
            applier.applyCommitLog(transactionState, tableCommitInfo);
        }
    }

    private boolean updateCatalogAfterVisible(TransactionState transactionState, Database db) {
        for (TableCommitInfo tableCommitInfo : transactionState.getIdToTableCommitInfos().values()) {
            Table table = globalStateMgr.getLocalMetastore().getTable(db.getId(), tableCommitInfo.getTableId());
            // table may be dropped by force after transaction committed
            // so that it will be a visible edit log after drop table
            if (table == null) {
                continue;
            }
            TransactionLogApplier applier = txnLogApplierFactory.create(table);
            applier.applyVisibleLog(transactionState, tableCommitInfo, db);
        }
        try {
            GlobalStateMgr.getCurrentState().getAnalyzeMgr().updateLoadRows(transactionState);
        } catch (Throwable t) {
            LOG.warn("update load rows failed for txn: {}", transactionState, t);
        }
        return true;
    }

    // the write lock of database has been hold
    private boolean updateCatalogAfterVisibleBatch(TransactionStateBatch transactionStateBatch, Database db) {
        // one applier per table; a single-table batch loops exactly once
        for (Long tableId : transactionStateBatch.getTableIdList()) {
            Table table = GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .getTable(db.getId(), tableId);
            if (table == null) {
                continue;
            }
            TransactionLogApplier applier = txnLogApplierFactory.create(table);
            ((LakeTableTxnLogApplier) applier).applyVisibleLogBatch(transactionStateBatch, db);
        }
        // same per-transaction load row accounting as updateCatalogAfterVisible
        for (TransactionState transactionState : transactionStateBatch.getTransactionStates()) {
            try {
                GlobalStateMgr.getCurrentState().getAnalyzeMgr().updateLoadRows(transactionState);
            } catch (Throwable t) {
                LOG.warn("update load rows failed for txn: {}", transactionState, t);
            }
        }
        return true;
    }

    public boolean isPreviousTransactionsFinished(long endTransactionId, List<Long> tableIdList) {
        return isPreviousTransactionsFinished(endTransactionId, tableIdList, Collections.emptySet());
    }

    public boolean isPreviousTransactionsFinished(long endTransactionId, List<Long> tableIdList,
                                                  Set<Long> excludeTransactionIds) {
        readLock();
        try {
            for (Map.Entry<Long, TransactionState> entry : idToRunningTransactionState.entrySet()) {
                // An explicit transaction adds a table to its list only when one of its statements writes it, so one
                // passed over here may still write these tables. A caller that must not miss it also waits for the
                // explicit transactions (GlobalTransactionMgr#getOldestExplicitTransactionBefore).
                if (entry.getValue().getDbId() != dbId || !isIntersectionNotEmpty(entry.getValue().getTableIdList(),
                        tableIdList) || !entry.getValue().isRunning()) {
                    continue;
                }
                if (excludeTransactionIds.contains(entry.getKey())) {
                    continue;
                }
                if (entry.getKey() <= endTransactionId) {
                    LOG.debug("find a running txn with txn_id: {} on db: {}, less than watermark txn_id {}",
                            entry.getKey(), dbId, endTransactionId);
                    return false;
                }
            }
        } finally {
            readUnlock();
        }
        return true;
    }

    /**
     * The oldest of the running transactions that {@link #isPreviousTransactionsFinished(long, List)} waits for, or
     * null when there is none.
     */
    public TransactionState getOldestPreviousRunningTransaction(long endTransactionId, List<Long> tableIdList) {
        readLock();
        try {
            TransactionState oldest = null;
            for (TransactionState state : idToRunningTransactionState.values()) {
                if (state.getDbId() == dbId && isIntersectionNotEmpty(state.getTableIdList(), tableIdList)
                        && state.isRunning() && state.getTransactionId() <= endTransactionId
                        && (oldest == null || state.getTransactionId() < oldest.getTransactionId())) {
                    oldest = state;
                }
            }
            return oldest;
        } finally {
            readUnlock();
        }
    }

    /**
     * check if there exists a intersection between the source tableId list and target tableId list
     * if one of them is null or empty, that means that we don't know related tables in tableList,
     * we think the two lists may have intersection for right ordered txns
     */
    public boolean isIntersectionNotEmpty(List<Long> sourceTableIdList, List<Long> targetTableIdList) {
        if (CollectionUtils.isEmpty(sourceTableIdList) || CollectionUtils.isEmpty(targetTableIdList)) {
            return true;
        }
        for (Long srcValue : sourceTableIdList) {
            for (Long targetValue : targetTableIdList) {
                if (srcValue.equals(targetValue)) {
                    return true;
                }
            }
        }
        return false;
    }

    public List<Long> getTimeoutTxns(long currentMillis) {
        List<Long> timeoutTxns = Lists.newArrayList();
        readLock();
        try {
            for (TransactionState transactionState : idToRunningTransactionState.values()) {
                if (transactionState.isTimeout(currentMillis)) {
                    // txn is running but timeout, abort it.
                    timeoutTxns.add(transactionState.getTransactionId());
                }
            }
        } finally {
            readUnlock();
        }
        return timeoutTxns;
    }

    public void abortTimeoutTxns(long currentMillis) {
        List<Long> timeoutTxns = getTimeoutTxns(currentMillis);
        // abort timeout txns
        for (Long txnId : timeoutTxns) {
            try {
                abortTransaction(txnId, TXN_TIMEOUT_BY_MANAGER, null);
                LOG.info("transaction [" + txnId + "] is timeout, abort it by transaction manager");
            } catch (StarRocksException e) {
                // abort may be failed. it is acceptable. just print a log
                LOG.warn("abort timeout txn {} failed. msg: {}", txnId, e.getMessage());
            }
        }
    }

    public void replayUpsertTransactionState(TransactionState transactionState) {
        boolean isCheckpoint = GlobalStateMgr.isCheckpointThread();
        Database db = globalStateMgr.getLocalMetastore().getDb(transactionState.getDbId());
        // A VISIBLE record moves the version of every partition the transaction wrote, one at a time. Hold the tables'
        // WRITE locks as the leader and the batch replay do, before this manager's lock, or a reader holding a table
        // lock could see the transaction in some partitions only (StarRocksTest#12648).
        List<Long> lockedTableIds = db != null && transactionState.getTransactionStatus() == TransactionStatus.VISIBLE
                ? tablesToLockForReplay(transactionState, db) : List.of();
        Locker locker = new Locker();
        if (!lockedTableIds.isEmpty()) {
            locker.lockTablesWithIntensiveDbLock(db.getId(), lockedTableIds, LockType.WRITE);
        }
        writeLock();
        try {
            if (transactionState.getTransactionStatus() == TransactionStatus.UNKNOWN) {
                LOG.debug("remove unknown transaction: {}", transactionState);
                return;
            }
            // set transaction status will call txn state change listener
            transactionState.replaySetTransactionStatus();
            if (db != null) {
                if (transactionState.getTransactionStatus() == TransactionStatus.COMMITTED) {
                    if (!isCheckpoint) {
                        LOG.info("replay a committed transaction {}", transactionState.getBrief());
                    }
                    LOG.debug("replay a committed transaction {}", transactionState);
                    updateCatalogAfterCommitted(transactionState, db);
                } else if (transactionState.getTransactionStatus() == TransactionStatus.VISIBLE) {
                    if (!isCheckpoint) {
                        LOG.info("replay a visible transaction {}", transactionState.getBrief());
                    }
                    LOG.debug("replay a visible transaction {}", transactionState);
                    updateCatalogAfterVisible(transactionState, db);
                }
            }
            unprotectUpsertTransactionState(transactionState);
            if (transactionState.isExpired(System.currentTimeMillis())) {
                if (!isCheckpoint) {
                    LOG.info("remove expired transaction: {}", transactionState.getBrief());
                }
                LOG.debug("remove expired transaction: {}", transactionState);
                deleteTransaction(transactionState);
            }
        } finally {
            writeUnlock();
            if (!lockedTableIds.isEmpty()) {
                locker.unLockTablesWithIntensiveDbLock(db.getId(), lockedTableIds, LockType.WRITE);
            }
        }
    }

    /**
     * The tables to lock while a transaction's record is replayed: the ones it was opened on and any other it carries a
     * commit for, that still exist. A DROP is replayed by this same thread, so the set cannot change meanwhile.
     */
    private List<Long> tablesToLockForReplay(TransactionState transactionState, Database db) {
        Set<Long> tableIds = new TreeSet<>(transactionState.getTableIdList());
        tableIds.addAll(transactionState.getIdToTableCommitInfos().keySet());
        List<Long> existing = new ArrayList<>(tableIds.size());
        for (long tableId : tableIds) {
            if (globalStateMgr.getLocalMetastore().getTable(db.getId(), tableId) != null) {
                existing.add(tableId);
            }
        }
        return existing;
    }

    public void replayUpsertTransactionStateBatch(TransactionStateBatch transactionStateBatch) {
        // Locks are held to ensure that updates of visible version in the same batch are atomic,
        // so that intermediate versions cannot be seen.
        List<Long> tableIdList = transactionStateBatch.getTableIdList();
        Locker locker = new Locker();
        locker.lockTablesWithIntensiveDbLock(transactionStateBatch.getDbId(), tableIdList, LockType.WRITE);
        writeLock();

        try {
            LOG.debug("replay a transaction state batch{}", transactionStateBatch);
            transactionStateBatch.replaySetTransactionStatus();
            Database db = globalStateMgr.getLocalMetastore().getDb(transactionStateBatch.getDbId());
            // db may be dropped when doing finishTransactionBatch
            if (db != null) {
                updateCatalogAfterVisibleBatch(transactionStateBatch, db);
            }

            unprotectSetTransactionStateBatch(transactionStateBatch);
        } finally {
            writeUnlock();
            locker.unLockTablesWithIntensiveDbLock(transactionStateBatch.getDbId(), tableIdList, LockType.WRITE);
        }
    }

    public List<List<String>> getDbTransStateInfo() {
        List<List<String>> infos = Lists.newArrayList();
        readLock();
        try {
            infos.add(Lists.newArrayList("running", String.valueOf(
                    runningTxnNums + runningRoutineLoadTxnNums)));
            long finishedNum = getFinishedTxnNums();
            infos.add(Lists.newArrayList("finished", String.valueOf(finishedNum)));
        } finally {
            readUnlock();
        }
        return infos;
    }

    public void unprotectWriteAllTransactionStatesV2(SRMetaBlockWriter writer)
            throws IOException, SRMetaBlockException {
        for (TransactionState transactionState : idToRunningTransactionState.values()) {
            writer.writeJson(transactionState);
        }

        for (TransactionState transactionState : finalStatusTransactionStateDeque) {
            writer.writeJson(transactionState);
        }
    }

    GlobalStateMgr getGlobalStateMgr() {
        return globalStateMgr;
    }

    public TransactionState finishTransactionNew(TransactionState transactionState, Set<Long> publishErrorReplicas)
            throws StarRocksException {
        Database db = globalStateMgr.getLocalMetastore().getDb(transactionState.getDbId());
        if (db == null) {
            transactionState.writeLock();
            try {
                TransactionState copiedState = new TransactionState(transactionState);
                copiedState.setTransactionStatus(TransactionStatus.ABORTED);
                copiedState.setReason("db is dropped");
                LOG.warn("db is dropped during transaction, abort transaction {}", copiedState);

                persistTxnStateInTxnLevelLock(copiedState, wal -> {
                    writeLock();
                    try {
                        unprotectUpsertTransactionState(copiedState);
                    } finally {
                        writeUnlock();
                    }
                });

                return copiedState;
            } finally {
                transactionState.writeUnlock();
            }
        }

        Span finishSpan = TraceManager.startSpan("finishTransaction", transactionState.getTxnSpan());
        Locker locker = new Locker();
        List<Long> tableIdList = transactionState.getTableIdList();
        locker.lockTablesWithIntensiveDbLock(db.getId(), tableIdList, LockType.WRITE);
        finishSpan.addEvent("db_lock");
        TransactionState copiedState = null;
        try {
            transactionState.writeLock();
            try {
                // See the sibling call in finishTransaction(): merge the publish tasks' reported stats
                // here, under the txn write lock, so nothing mutates the commit infos while we copy.
                transactionState.applyPublishTaskTabletStats();
                copiedState = new TransactionState(transactionState);

                finishSpan.addEvent("txnmgr_lock");
                copiedState.setErrorReplicas(publishErrorReplicas);
                copiedState.setFinishTime(System.currentTimeMillis());
                copiedState.clearErrorMsg();
                copiedState.setNewFinish();
                copiedState.setTransactionStatus(TransactionStatus.VISIBLE);

                final TransactionState finalState = copiedState;
                persistTxnStateInTxnLevelLock(copiedState, wal -> {
                    writeLock();
                    try {
                        unprotectUpsertTransactionState(finalState);
                    } finally {
                        writeUnlock();
                    }
                });

                try {
                    copiedState.afterStateTransform(TransactionStatus.VISIBLE, true, "");
                } catch (Throwable t) {
                    LOG.warn("transaction after state transform failed: {}", copiedState, t);
                }

                Span updateCatalogSpan = TraceManager.startSpan("updateCatalogAfterVisible", finishSpan);
                try {
                    updateCatalogAfterVisible(copiedState, db);
                } finally {
                    updateCatalogSpan.end();
                }
            } finally {
                transactionState.writeUnlock();
            }
        } finally {
            locker.unLockTablesWithIntensiveDbLock(db.getId(), tableIdList, LockType.WRITE);
            finishSpan.end();
        }

        resetTransactionStateTabletCommitInfos(copiedState);
        copiedState.notifyVisible();
        // do after transaction finish
        GlobalStateMgr.getCurrentState().getOperationListenerBus().onStreamJobTransactionFinish(copiedState);
        GlobalStateMgr.getCurrentState().getLocalMetastore().handleMVRepair(copiedState);
        LOG.info("finish transaction {} successfully", copiedState);
        updateTransactionMetrics(copiedState);
        return copiedState;
    }

    // only for test
    public boolean checkTxnStateBatchConsistent(Database db, TransactionStateBatch stateBatch) {
        return isTxnStateBatchConsistent(db, stateBatch);
    }

    private boolean isTxnStateBatchConsistent(Database db, TransactionStateBatch stateBatch) {
        // Partition ids are globally unique, so one version map covers all tables of the batch.
        Map<Long, PartitionCommitInfo> versions = new HashMap<>();
        List<TransactionState> states = stateBatch.getTransactionStates();
        Map<Long, Table> tableCache = new HashMap<>();
        for (int i = 0; i < states.size(); i++) {
            TransactionState state = states.get(i);
            for (TableCommitInfo tableInfo : state.getIdToTableCommitInfos().values()) {
                long tableId = tableInfo.getTableId();
                Table table = tableCache.computeIfAbsent(tableId,
                        id -> GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), id));
                if (table == null) {
                    // table has been dropped
                    continue;
                }

                Map<Long, PartitionCommitInfo> partitionInfoMap = tableInfo.getIdToPartitionCommitInfo();
                for (Map.Entry<Long, PartitionCommitInfo> item : partitionInfoMap.entrySet()) {
                    PartitionCommitInfo currTxnInfo = item.getValue();
                    PartitionCommitInfo prevTxnInfo = versions.get(item.getKey());
                    if (prevTxnInfo != null && prevTxnInfo.getVersion() + 1 != currTxnInfo.getVersion()) {
                        // should't happen
                        String errMsg =
                                String.format(
                                        "partition version is inconsistent in transactionStateBatch," +
                                                " partition %d, prev version %d, curr version: %d. table %d",
                                        item.getKey(), prevTxnInfo.getVersion(), currTxnInfo.getVersion(), tableId);
                        state.setErrorMsg(errMsg);
                        LOG.warn(errMsg);
                        return false;
                    } else if (prevTxnInfo == null) {
                        long partitionId = currTxnInfo.getPhysicalPartitionId();
                        PhysicalPartition partition = table.getPhysicalPartition(partitionId);
                        if (partition == null) {
                            continue;
                        }
                        if (partition.getVisibleVersion() + 1 != currTxnInfo.getVersion() &&
                                state.getSourceType() != TransactionState.LoadJobSourceType.REPLICATION) {
                            // should't happen
                            String errMsg =
                                    String.format(
                                            "wait for publishing in batch partition %d version %d, " +
                                                    "self version: %d. table %d",
                                            item.getKey(), partition.getVisibleVersion(),
                                            currTxnInfo.getVersion(), tableId);

                            state.setErrorMsg(errMsg);
                            LOG.warn(errMsg);
                            return false;
                        }
                    }
                    versions.put(item.getKey(), currTxnInfo);
                }
            }
        }
        return true;
    }


    public TransactionStateBatch finishTransactionBatch(TransactionStateBatch stateBatch, Set<Long> errorReplicaIds) {
        Database db = globalStateMgr.getLocalMetastore().getDb(stateBatch.getDbId());
        if (db == null) {
            stateBatch.writeLock();
            try {
                TransactionStateBatch copiedStateBatch = new TransactionStateBatch(stateBatch);
                copiedStateBatch.setTransactionStatus(TransactionStatus.ABORTED);
                LOG.warn("db is dropped during transaction batch, abort transaction {}", copiedStateBatch);

                persistTxnStateBatchInTxnLevelLock(copiedStateBatch, wal -> {
                    writeLock();
                    try {
                        unprotectSetTransactionStateBatch((TransactionStateBatch) wal);
                    } finally {
                        writeUnlock();
                    }
                });
                return copiedStateBatch;
            } finally {
                stateBatch.writeUnlock();
            }
        }

        Locker locker = new Locker();
        Set<Long> tableIds = Sets.newHashSet();
        for (TransactionState transactionState : stateBatch.getTransactionStates()) {
            tableIds.addAll(transactionState.getTableIdList());
        }
        locker.lockTablesWithIntensiveDbLock(db.getId(), new ArrayList<>(tableIds), LockType.WRITE);

        TransactionStateBatch copiedStateBatch = null;
        try {
            try {
                stateBatch.writeLock();
                copiedStateBatch = new TransactionStateBatch(stateBatch);
                // check whether version is consistent
                if (!isTxnStateBatchConsistent(db, copiedStateBatch)) {
                    return stateBatch;
                }

                copiedStateBatch.setTransactionVisibleInfo();
                persistTxnStateBatchInTxnLevelLock(copiedStateBatch, wal -> {
                    writeLock();
                    try {
                        unprotectSetTransactionStateBatch((TransactionStateBatch) wal);
                    } finally {
                        writeUnlock();
                    }
                });

                copiedStateBatch.afterVisible(TransactionStatus.VISIBLE, true);
                updateCatalogAfterVisibleBatch(copiedStateBatch, db);
            } finally {
                stateBatch.writeUnlock();
            }
        } finally {
            locker.unLockTablesWithIntensiveDbLock(db.getId(), new ArrayList<>(tableIds), LockType.WRITE);
        }

        // do after transaction finish in batch
        for (TransactionState transactionState : copiedStateBatch.getTransactionStates()) {
            transactionState.notifyVisible();
            GlobalStateMgr.getCurrentState().getOperationListenerBus().onStreamJobTransactionFinish(transactionState);
            GlobalStateMgr.getCurrentState().getLocalMetastore().handleMVRepair(transactionState);
        }

        LOG.info("finish transaction {} batch successfully", copiedStateBatch);
        for (TransactionState transactionState : copiedStateBatch.getTransactionStates()) {
            updateTransactionMetrics(transactionState);
        }
        return copiedStateBatch;
    }

    private void updateTransactionMetrics(TransactionState txnState) {
        TransactionMetricRegistry.getInstance().update(txnState);
        if (txnState.getTableIdList().isEmpty()) {
            return;
        }
        long tableId = txnState.getTableIdList().get(0);
        TableMetricsEntity entity = TableMetricsRegistry.getInstance().getMetricsEntity(tableId);
        TxnCommitAttachment attachment = txnState.getTxnCommitAttachment();
        if (attachment instanceof RLTaskTxnCommitAttachment) {
            RLTaskTxnCommitAttachment routineAttachment = (RLTaskTxnCommitAttachment) attachment;
            entity.counterRoutineLoadFinishedTotal.increase(1L);
            entity.counterRoutineLoadBytesTotal.increase(routineAttachment.getReceivedBytes());
            entity.counterRoutineLoadRowsTotal.increase(routineAttachment.getLoadedRows());
            entity.counterRoutineLoadErrorRowsTotal.increase(routineAttachment.getFilteredRows());
            entity.counterRoutineLoadUnselectedRowsTotal.increase(routineAttachment.getUnselectedRows());
        }

        if (attachment instanceof ManualLoadTxnCommitAttachment) {
            ManualLoadTxnCommitAttachment streamAttachment = (ManualLoadTxnCommitAttachment) attachment;
            entity.counterStreamLoadFinishedTotal.increase(1L);
            entity.counterStreamLoadRowsTotal.increase(streamAttachment.getLoadedRows());
            entity.counterStreamLoadBytesTotal.increase(streamAttachment.getLoadedBytes());
        }
    }

    public String getTxnPublishTimeoutDebugInfo(long txnId) {
        TransactionState transactionState = getTransactionState(txnId);
        if (transactionState == null) {
            return "";
        }
        return transactionState.getPublishTimeoutDebugInfo();
    }

    @NotNull
    private List<TransactionStateListener> populateTransactionStateListeners(@NotNull TransactionState transactionState,
                                                                             @NotNull Database database)
            throws TransactionException {
        List<TransactionStateListener> stateListeners = Lists.newArrayList();
        for (Long tableId : transactionState.getTableIdList()) {
            Table table = globalStateMgr.getLocalMetastore().getTable(database.getId(), tableId);
            if (table == null) {
                // this can happen when tableId == -1 (tablet being dropping)
                // or table really not exist.
                continue;
            }
            TransactionStateListener listener = stateListenerFactory.create(this, table);
            if (listener == null) {
                throw new TransactionCommitFailedException(table.getName() + " does not support write");
            }
            stateListeners.add(listener);
        }
        return stateListeners;
    }

    public TransactionStateSnapshot getTxnState(long txnId) {
        readLock();
        try {
            TransactionState transactionState = unprotectedGetTransactionState(txnId);
            return transactionState == null ? new TransactionStateSnapshot(TransactionStatus.UNKNOWN, null)
                    : new TransactionStateSnapshot(transactionState.getTransactionStatus(), transactionState.getReason());
        } finally {
            readUnlock();
        }
    }

    private void checkDatabaseDataQuota() throws AnalysisException {
        Database db = globalStateMgr.getLocalMetastore().getDb(dbId);
        if (db == null) {
            throw new AnalysisException("Database[" + dbId + "] does not exist");
        }

        try {
            GlobalStateMgr.getCurrentState().getLocalMetastore().checkDataSizeQuota(db);
        } catch (StarRocksException e) {
            throw new AnalysisException(e.toString());
        }
    }

    public void resetTransactionStateTabletCommitInfos(TransactionState transactionState) {
        writeLock();
        try {
            transactionState.resetTabletCommitInfos();
        } finally {
            writeUnlock();
        }
    }

    public long estimateSize() {
        readLock();
        try {
            return Estimator.estimate(idToRunningTransactionState, 20) +
                    Estimator.estimate(idToFinalStatusTransactionState, 20);
        } finally {
            readUnlock();
        }
    }
}
