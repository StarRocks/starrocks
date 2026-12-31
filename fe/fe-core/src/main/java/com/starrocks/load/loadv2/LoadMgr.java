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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/load/loadv2/LoadManager.java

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
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.starrocks.catalog.Database;
import com.starrocks.common.Config;
import com.starrocks.common.DataQualityException;
import com.starrocks.common.DdlException;
import com.starrocks.common.LabelAlreadyUsedException;
import com.starrocks.common.LoadException;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.common.Pair;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.TimeoutException;
import com.starrocks.common.util.LogBuilder;
import com.starrocks.common.util.LogKey;
import com.starrocks.load.EtlJobType;
import com.starrocks.load.FailMsg;
import com.starrocks.load.FailMsg.CancelType;
import com.starrocks.load.Load;
import com.starrocks.load.LoadJobRedaction;
import com.starrocks.load.LoadJobVisibility;
import com.starrocks.memory.MemoryTrackable;
import com.starrocks.memory.estimate.Estimator;
import com.starrocks.metric.MetricRepo;
import com.starrocks.persist.AlterLoadJobOperationLog;
import com.starrocks.persist.ImageWriter;
import com.starrocks.persist.image.ImageFormatException;
import com.starrocks.persist.image.ImageWriterV3;
import com.starrocks.persist.image.SectionId;
import com.starrocks.persist.image.SectionLoader;
import com.starrocks.persist.image.SectionReader;
import com.starrocks.persist.image.SectionWriter;
import com.starrocks.persist.metablock.SRMetaBlockEOFException;
import com.starrocks.persist.metablock.SRMetaBlockException;
import com.starrocks.persist.metablock.SRMetaBlockID;
import com.starrocks.persist.metablock.SRMetaBlockReader;
import com.starrocks.persist.metablock.SRMetaBlockWriter;
import com.starrocks.persist.proto.LoadJobPB;
import com.starrocks.persist.proto.LoadMgrPB;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.scheduler.Coordinator;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.AlterLoadStmt;
import com.starrocks.sql.ast.CancelLoadStmt;
import com.starrocks.sql.ast.LoadStmt;
import com.starrocks.thrift.TReportExecStatusParams;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.transaction.GlobalTransactionMgr;
import com.starrocks.transaction.TransactionState;
import com.starrocks.transaction.TransactionStatus;
import com.starrocks.warehouse.WarehouseLoadInfoBuilder;
import com.starrocks.warehouse.WarehouseLoadStatusInfo;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.stream.Collectors;

/**
 * The broker and spark load jobs are included in this class.
 * <p>
 * The lock sequence:
 * Database.lock
 * LoadManager.lock
 * LoadJob.lock
 */
public class LoadMgr implements MemoryTrackable {
    private static final Logger LOG = LogManager.getLogger(LoadMgr.class);

    private final Map<Long, LoadJob> idToLoadJob = Maps.newConcurrentMap();
    private final Map<Long, Map<String, List<LoadJob>>> dbIdToLabelToLoadJobs = Maps.newConcurrentMap();
    private final LoadJobScheduler loadJobScheduler;

    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();

    protected final WarehouseLoadInfoBuilder warehouseLoadInfoBuilder =
            new WarehouseLoadInfoBuilder();

    // Every listed job that finished before this time is in loads_history. Long.MAX_VALUE while this FE does not sync
    // loads_history, so removeOldLoadJob keeps nothing for it.
    private volatile long loadsHistorySyncedBeforeMs = Long.MAX_VALUE;

    public LoadMgr(LoadJobScheduler loadJobScheduler) {
        this.loadJobScheduler = loadJobScheduler;
    }

    /**
     * This method will be invoked by the broker load(v2) now.
     *
     * @param stmt
     * @throws DdlException
     */
    public void createLoadJobFromStmt(LoadStmt stmt, ConnectContext context) throws DdlException {
        Database database = checkDb(stmt.getLabel().getDbName());
        long dbId = database.getId();
        // LoadJob must be created outside LoadMgr's lock because the database lock will be held in fromLoadStmt().
        // In other functions, such as LeaderImpl.finishRealtimePush, the locking sequence is: db Lock => LoadMgr Lock.
        LoadJob loadJob = BulkLoadJob.fromLoadStmt(stmt, context);
        writeLock();
        try {
            checkLabelUsed(dbId, stmt.getLabel().getLabelName());
            if (stmt.getBrokerDesc() == null && stmt.getResourceDesc() == null) {
                throw new DdlException("LoadManager only support the broker and spark load.");
            }
            if (loadJobScheduler.isQueueFull()) {
                throw new DdlException(
                        "There are more than " + Config.desired_max_waiting_jobs + " load jobs in waiting queue, "
                                + "please retry later.");
            }
            GlobalStateMgr.getCurrentState().getEditLog().logCreateLoadJob(loadJob, wal -> createLoadJob((LoadJob) wal));
        } finally {
            writeUnlock();
        }

        // The job must be submitted after edit log.
        // It guarantee that load job has not been changed before edit log.
        loadJobScheduler.submitJob(loadJob);
    }

    public void alterLoadJob(AlterLoadStmt stmt) throws DdlException {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(stmt.getDbName());
        if (db == null) {
            throw new DdlException("Db does not exist. name: " + stmt.getDbName());
        }

        LoadJob loadJob = null;
        readLock();
        try {
            Map<String, List<LoadJob>> labelToLoadJobs = dbIdToLabelToLoadJobs.get(db.getId());
            if (labelToLoadJobs == null) {
                throw new DdlException("Load job does not exist");
            }
            List<LoadJob> loadJobList = labelToLoadJobs.get(stmt.getLabel());
            if (loadJobList == null) {
                throw new DdlException("Load job does not exist");
            }
            Optional<LoadJob> loadJobOptional = loadJobList.stream().filter(entity -> !entity.isTxnDone()).findFirst();
            if (!loadJobOptional.isPresent()) {
                throw new DdlException("There is no uncompleted job which label is " + stmt.getLabel());
            }
            loadJob = loadJobOptional.get();

        } finally {
            readUnlock();
        }

        loadJob.alterJob(stmt);
    }

    public void replayCreateLoadJob(LoadJob loadJob) {
        createLoadJob(loadJob);
        LOG.info(new LogBuilder(LogKey.LOAD_JOB, loadJob.getId())
                .add("msg", "replay create load job")
                .build());
    }

    // add load job and also add to callback factory
    private void createLoadJob(LoadJob loadJob) {
        addLoadJob(loadJob);
        // add callback before txn created, because callback will be performed on replay without txn begin
        // register txn state listener
        if (!loadJob.isCompleted()) {
            GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().getCallbackFactory().addCallback(loadJob);
        }
    }

    protected void addLoadJob(LoadJob loadJob) {
        addLoadJobs(loadJob.getDbId(), loadJob.getLabel(), List.of(loadJob));
    }

    // Adds jobs that all have this database and label. INSERT registration and journal replay get here without the
    // write lock, while readers scan the lists under the read lock. Every change to a database's labels runs inside
    // compute on its entry, and the lists are copy-on-write, so a scan works on a snapshot of each list.
    private void addLoadJobs(long dbId, String label, List<LoadJob> loadJobs) {
        dbIdToLabelToLoadJobs.compute(dbId, (id, labelToLoadJobs) -> {
            // The jobs go into idToLoadJob first, inside this compute, so a scan that lists a job under its label also
            // finds it by its id. The cleanup finds the jobs to remove in idToLoadJob and removes their label entries
            // in a computeIfPresent on this database, which waits for this compute, so no label entry stays behind.
            for (LoadJob loadJob : loadJobs) {
                idToLoadJob.put(loadJob.getId(), loadJob);
            }
            Map<String, List<LoadJob>> labels = labelToLoadJobs != null ? labelToLoadJobs : new ConcurrentHashMap<>();
            // one copy of the label's list for all the jobs
            labels.computeIfAbsent(label, k -> new CopyOnWriteArrayList<>()).addAll(loadJobs);
            return labels;
        });
    }

    public void recordFinishedOrCancelledLoadJob(long jobId, EtlJobType jobType, String failMsg, String trackingUrl)
            throws StarRocksException {
        LoadJob loadJob = getLoadJob(jobId);
        if (loadJob.isTxnDone() && !Strings.isNullOrEmpty(failMsg)) {
            throw new LoadException("LoadJob " + jobId + " state " + loadJob.getState().name()
                    + ", can not be cancelled");
        }
        if (loadJob.isCompleted()) {
            throw new LoadException(
                    "LoadJob " + jobId + " state " + loadJob.getState().name() + ", can not be cancelled/publish");
        }
        if (Objects.requireNonNull(jobType) == EtlJobType.INSERT) {
            InsertLoadJob insertLoadJob = (InsertLoadJob) loadJob;
            insertLoadJob.setLoadFinishOrCancel(failMsg, trackingUrl);
        } else {
            throw new LoadException("Unknown job type [" + jobType.name() + "]");
        }
    }

    /**
     * Records the final state of an INSERT job like {@link #recordFinishedOrCancelledLoadJob}, unless the job has
     * already ended or is gone: a job is removed only after it ended. The check and the write are made under the job's
     * lock, so of two callers that end a job at the same time, such as a ROLLBACK and {@link #endResidualInsertJobs},
     * only the first records its final state.
     *
     * @return whether this call recorded the final state
     */
    public boolean tryRecordFinishedOrCancelledInsertJob(long jobId, String failMsg, String trackingUrl) {
        LoadJob loadJob = getLoadJob(jobId);
        return loadJob instanceof InsertLoadJob
                && ((InsertLoadJob) loadJob).trySetLoadFinishOrCancel(failMsg, trackingUrl);
    }

    public static class EstimateStats {
        long estimateScanRows;
        int estimateFileNum;
        long estimateFileSize;

        public EstimateStats(long estimateScanRows, int estimateFileNum, long estimateFileSize) {
            this.estimateScanRows = estimateScanRows;
            this.estimateFileNum = estimateFileNum;
            this.estimateFileSize = estimateFileSize;
        }
    }

    public InsertLoadJob registerInsertLoadJob(String label, String dbName, long tableId, long txnId, String loadId,
                                               String user,
                                               EtlJobType jobType,
                                               long createTimestamp,
                                               EstimateStats estimateStats,
                                               long timeout,
                                               long warehouseId,
                                               Coordinator coordinator,
                                               InsertLoadTxnCallback insertLoadTxnCallback) throws StarRocksException {
        // get db id
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbName);
        if (db == null) {
            throw new MetaNotFoundException("Database[" + dbName + "] does not exist");
        }

        InsertLoadJob loadJob;
        if (Objects.requireNonNull(jobType) == EtlJobType.INSERT) {
            loadJob = new InsertLoadJob(label, db.getId(), tableId, txnId, loadId, user,
                    createTimestamp, timeout, warehouseId, coordinator, insertLoadTxnCallback);
            loadJob.setLoadFileInfo(estimateStats.estimateFileNum, estimateStats.estimateFileSize);
            loadJob.setEstimateScanRow(estimateStats.estimateScanRows);
            loadJob.setTransactionId(txnId);
        } else {
            throw new LoadException("Unknown job type [" + jobType.name() + "]");
        }
        // persistent
        GlobalStateMgr.getCurrentState().getEditLog().logCreateLoadJob(loadJob, wal -> createLoadJob((LoadJob) wal));
        return loadJob;
    }

    public void cancelLoadJob(CancelLoadStmt stmt) throws DdlException {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(stmt.getDbName());
        if (db == null) {
            throw new DdlException("Db does not exist. name: " + stmt.getDbName());
        }

        LoadJob loadJob = null;
        readLock();
        try {
            Map<String, List<LoadJob>> labelToLoadJobs = dbIdToLabelToLoadJobs.get(db.getId());
            if (labelToLoadJobs == null) {
                throw new DdlException("Load job does not exist");
            }
            List<LoadJob> loadJobList = labelToLoadJobs.get(stmt.getLabel());
            if (loadJobList == null) {
                throw new DdlException("Load job does not exist");
            }
            Optional<LoadJob> loadJobOptional = loadJobList.stream().filter(entity -> !entity.isTxnDone()).findFirst();
            if (!loadJobOptional.isPresent()) {
                throw new DdlException("There is no uncompleted job which label is " + stmt.getLabel());
            }
            loadJob = loadJobOptional.get();
        } finally {
            readUnlock();
        }

        loadJob.cancelJob(new FailMsg(FailMsg.CancelType.USER_CANCEL, "user cancel"));
    }

    public void replayEndLoadJob(LoadJobFinalOperation operation) {
        LoadJob job = idToLoadJob.get(operation.getId());
        if (job == null) {
            // This should not happen.
            // Last time I found that when user submit a job with already used label, an END_LOAD_JOB edit log
            // will be wrote but the job is not added to 'idToLoadJob', so this job here we got will be null.
            // And this bug has been fixed.
            // Just add a log here to observe.
            LOG.warn("job does not exist when replaying end load job edit log: {}", operation);
            return;
        }
        job.unprotectReadEndOperation(operation, true);

        GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().getCallbackFactory().removeCallback(job.id);

        LOG.info(new LogBuilder(LogKey.LOAD_JOB, operation.getId())
                .add("operation", operation)
                .add("msg", "replay end load job")
                .build());
        if (isJobExpired(job, System.currentTimeMillis())) {
            LOG.info("remove expired job: {}", job);
            writeLock();
            try {
                unprotectedRemoveJobRelatedMeta(job);
            } finally {
                writeUnlock();
            }
        }
    }

    public void replayUpdateLoadJobStateInfo(LoadJob.LoadJobStateUpdateInfo info) {
        long jobId = info.getJobId();
        LoadJob job = idToLoadJob.get(jobId);
        if (job == null) {
            LOG.warn("replay update load job state failed. error: job not found, id: {}", jobId);
            return;
        }

        job.replayUpdateStateInfo(info);

        if (isJobExpired(job, System.currentTimeMillis())) {
            LOG.info("remove expired job: {}", job);
            writeLock();
            try {
                unprotectedRemoveJobRelatedMeta(job);
            } finally {
                writeUnlock();
            }
        }
    }

    public void replayAlterLoadJob(AlterLoadJobOperationLog op) {
        long jobId = op.getJobId();
        LoadJob job = idToLoadJob.get(jobId);
        if (job == null) {
            LOG.warn("replay alter load job state failed. error: job not found, id: {}", jobId);
            return;
        }

        job.replayAlterJob(op);
    }

    public long getLoadJobNum(JobState jobState, long dbId) {
        readLock();
        try {
            Map<String, List<LoadJob>> labelToLoadJobs = dbIdToLabelToLoadJobs.get(dbId);
            if (labelToLoadJobs == null) {
                return 0;
            }
            List<LoadJob> loadJobList = labelToLoadJobs.values().stream()
                    .flatMap(entity -> entity.stream()).collect(Collectors.toList());
            return (int) loadJobList.stream().filter(entity -> entity.getState() == jobState).count();
        } finally {
            readUnlock();
        }
    }

    public long getLoadJobNum(JobState jobState, EtlJobType jobType) {
        return idToLoadJob.values().stream().filter(j -> j.getState() == jobState && j.getJobType() == jobType)
                .count();
    }

    private void unprotectedRemoveJobRelatedMeta(LoadJob job) {
        long dbId = job.getDbId();
        String label = job.getLabel();

        // 1. remove from idToLoadJob
        idToLoadJob.remove(job.getId());

        // 2. remove from dbIdToLabelToLoadJobs, atomically with addLoadJob on this database's entry
        dbIdToLabelToLoadJobs.computeIfPresent(dbId, (id, labelToLoadJobs) -> {
            List<LoadJob> sameLabelJobs = labelToLoadJobs.get(label);
            if (sameLabelJobs != null) {
                sameLabelJobs.remove(job);
                if (sameLabelJobs.isEmpty()) {
                    labelToLoadJobs.remove(label);
                }
            }
            return labelToLoadJobs.isEmpty() ? null : labelToLoadJobs;
        });
        // 3. remove spark launcher log
        if (job instanceof SparkLoadJob) {
            ((SparkLoadJob) job).clearSparkLauncherLog();
        }

        warehouseLoadInfoBuilder.withRemovedJob(job);
    }

    private boolean isJobExpired(LoadJob job, long currentTimeMs) {
        if (!job.isCompleted()) {
            return false;
        }
        return (currentTimeMs - job.getFinishTimestamp()) / 1000 > Config.label_keep_max_second;
    }

    /**
     * Ends the INSERT jobs whose statements will not record their final state, for example because the FE running a
     * statement stopped being the leader in the middle of it, or because the explicit transaction of a job was aborted
     * and its state dropped. Each such job ends the way its transaction did.
     */
    public void endResidualInsertJobs() {
        readLock();
        List<LoadJob> insertJobs;
        try {
            insertJobs = idToLoadJob.values().stream()
                    .filter(job -> job.hasTxn() && job.getJobType() == EtlJobType.INSERT && !job.isCompleted())
                    .collect(Collectors.toList());
        } finally {
            readUnlock();
        }

        GlobalTransactionMgr txnMgr = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr();
        for (LoadJob job : insertJobs) {
            InsertLoadJob insertJob = (InsertLoadJob) job;
            // A label is reusable once its transaction is aborted, so look the transaction up by id.
            TransactionState txnState = txnMgr.getTransactionState(job.getDbId(), job.getTransactionId());
            TransactionStatus txnStatus;
            if (txnState != null) {
                txnStatus = txnState.getTransactionStatus();
            } else if (insertJob.isTxnCommitted()
                    && GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(job.getDbId()) != null) {
                // The transaction manager drops a transaction some time after it finishes, and a committed
                // transaction is aborted only if its database is dropped.
                txnStatus = TransactionStatus.VISIBLE;
            } else {
                // An INSERT transaction is persisted only once it commits, so the transaction of a job created on an
                // FE that stopped being the leader before the commit is lost. The jobs of a dropped database are
                // removed when the database is erased.
                txnStatus = TransactionStatus.UNKNOWN;
            }

            String failMsg;
            switch (txnStatus) {
                case VISIBLE:
                    failMsg = "";
                    break;
                case ABORTED:
                    failMsg = "Cancelled since transaction aborted: " + txnState.getReason();
                    break;
                case UNKNOWN:
                    failMsg = "Cancelled since transaction status unknown";
                    break;
                default:
                    continue;
            }
            // The statement that runs a job on this FE records the final state itself, with the load statistics and
            // the tracking URL, possibly after the jobs were listed. A transaction is dropped long after it is
            // aborted, so a statement that has not recorded the final state when its transaction is gone never will.
            if ((txnStatus != TransactionStatus.UNKNOWN && insertJob.hasRunningStatement()
                    && !isAbandonedByExplicitTransaction(insertJob, txnStatus, txnMgr)) || job.isCompleted()) {
                continue;
            }

            // A statement can end the job at the same time, for example a ROLLBACK whose explicit state the transaction
            // timeout checker has just dropped. Only one of them records the final state.
            if (tryRecordFinishedOrCancelledInsertJob(job.getId(), failMsg, "")) {
                LOG.warn("end residual insert job: {}-{}, transaction {} {}, {}", job.getLabel(), job.getId(),
                        job.getTransactionId(), txnState == null ? "not found" : "is " + txnStatus,
                        failMsg.isEmpty() ? "finished" : failMsg);
            }
        }
    }

    /**
     * Whether no statement will end this job of an aborted explicit transaction. The COMMIT or ROLLBACK of an explicit
     * transaction records the final state of the jobs of its succeeded statements through the transaction's explicit
     * state, which the transaction timeout checker, a closing session or a failed COMMIT drops. The job keeps its
     * coordinator after that. A job is marked only once its statement has returned: a statement that is still running
     * records its own failure, with its error and tracking URL. Only an aborted transaction counts: a COMMIT can still
     * be waiting for its transaction to become visible when the timeout checker drops the state, and it records the
     * final state itself. A ROLLBACK that has aborted the transaction can still be recording the final state when the
     * timeout checker drops the state; it accepts a job that this cleanup ended.
     */
    private static boolean isAbandonedByExplicitTransaction(InsertLoadJob job, TransactionStatus txnStatus,
                                                            GlobalTransactionMgr txnMgr) {
        return txnStatus == TransactionStatus.ABORTED && job.isOfExplicitTransaction()
                && txnMgr.getExplicitTxnState(job.getTransactionId()) == null;
    }

    public void removeOldLoadJob() {
        // clean expired load job
        long currentTimeMs = System.currentTimeMillis();
        int numFailed = 0;
        LoadJob firstFailedJob = null;
        Exception firstFailure = null;

        writeLock();
        try {
            // add load job to a sorted tree set
            Set<LoadJob> jobs = new TreeSet<>(new Comparator<LoadJob>() {
                @Override
                public int compare(LoadJob o1, LoadJob o2) {
                    // sort by finish time desc
                    return Long.signum(o1.getFinishTimestamp() - o2.getFinishTimestamp());
                }
            });

            for (Map.Entry<Long, LoadJob> entry : idToLoadJob.entrySet()) {
                LoadJob job = entry.getValue();
                if (!job.isCompleted()) {
                    continue;
                }
                if (isJobExpired(job, currentTimeMs)) {
                    // remove expired job
                    LOG.debug("remove expired job: {}", job.getLabel());
                    try {
                        unprotectedRemoveJobRelatedMeta(job);
                    } catch (Exception e) {
                        // One job that cannot be removed must not end the round for the ones after it.
                        if (numFailed++ == 0) {
                            firstFailedJob = job;
                            firstFailure = e;
                        }
                    }
                } else {
                    jobs.add(job);
                }
            }

            // if there are still more jobs than LABEL_KEEP_MAX_NUM
            // remove the ones that finished earlier
            int numJobsToRemove = idToLoadJob.size() - Config.label_keep_max_num;
            if (numJobsToRemove > 0) {
                LOG.debug("remove {} jobs from {}", numJobsToRemove, jobs.size());
                // A job loads_history does not have yet stays for a later cleanup, unless that leaves more than
                // twice LABEL_KEEP_MAX_NUM jobs. The jobs come in finish time order, so the rest are not synced either.
                long syncedBeforeMs = loadsHistorySyncedBeforeMs;
                long numUnsyncedJobsToRemove = idToLoadJob.size() - 2L * Config.label_keep_max_num;
                int removed = 0;
                int removedUnsynced = 0;
                Iterator<LoadJob> iterator = jobs.iterator();
                while (removed != numJobsToRemove && iterator.hasNext()) {
                    LoadJob job = iterator.next();
                    if (job.getFinishTimestamp() >= syncedBeforeMs) {
                        if (removed >= numUnsyncedJobsToRemove) {
                            break;
                        }
                        removedUnsynced++;
                    }
                    LOG.debug("remove redundant job: {}", job.getLabel());
                    try {
                        unprotectedRemoveJobRelatedMeta(job);
                    } catch (Exception e) {
                        if (numFailed++ == 0) {
                            firstFailedJob = job;
                            firstFailure = e;
                        }
                    }
                    // A job whose removal failed has left idToLoadJob as well, so it counts as removed. Counting
                    // only the successes would remove one more job for every failure.
                    removed++;
                }
                if (removedUnsynced > 0) {
                    LOG.warn("loads_history misses {} load jobs: more than twice label_keep_max_num ({}) jobs " +
                            "finished before the loads history sync copied them", removedUnsynced,
                            Config.label_keep_max_num);
                }
            }
        } finally {
            writeUnlock();
        }

        if (numFailed > 0) {
            // One line per round however many failed, so a failure that repeats cannot flood the log.
            LOG.warn("failed to remove {} old load job(s), the first one is {}-{}. What is left of them stays in " +
                            "memory until this FE restarts.",
                    numFailed, firstFailedJob.getLabel(), firstFailedJob.getId(), firstFailure);
            // The checkpoint worker runs this on a throwaway copy of the jobs: the serving LoadMgr still holds them
            // and reports its own failures.
            if (!GlobalStateMgr.isCheckpointThread() && MetricRepo.hasInit) {
                MetricRepo.COUNTER_LOAD_CLEANUP_FAILED.increase((long) numFailed);
            }
        }
    }

    // Called by LoadsHistorySyncer, as StreamLoadMgr#setLoadsHistorySyncedBeforeMs.
    public void setLoadsHistorySyncedBeforeMs(long syncedBeforeMs) {
        loadsHistorySyncedBeforeMs = syncedBeforeMs;
    }

    public void removeLoadJobsByDb(long dbId) {
        writeLock();
        try {
            // Get all jobs belonging to the database
            List<LoadJob> jobsToRemove = idToLoadJob.values().stream()
                    .filter(job -> job.getDbId() == dbId)
                    .collect(Collectors.toList());

            // Remove each job
            for (LoadJob job : jobsToRemove) {
                LOG.info("remove load job {} of database {}", job.getLabel(), dbId);
                unprotectedRemoveJobRelatedMeta(job);
            }
        } finally {
            writeUnlock();
        }
    }

    // only for those jobs which transaction is not started
    public void processTimeoutJobs() {
        idToLoadJob.values().stream().forEach(entity -> entity.processTimeout());
    }

    // only for those jobs which have etl state, like SparkLoadJob
    public void processEtlStateJobs() {
        idToLoadJob.values().stream().filter(job -> (job.jobType == EtlJobType.SPARK && job.state == JobState.ETL))
                .forEach(job -> {
                    try {
                        ((SparkLoadJob) job).updateEtlStatus();
                    } catch (DataQualityException e) {
                        LOG.info("update load job etl status failed. job id: {}", job.getId(), e);
                        job.cancelJobWithoutCheck(new FailMsg(FailMsg.CancelType.ETL_QUALITY_UNSATISFIED,
                                        DataQualityException.QUALITY_FAIL_MSG),
                                true);
                    } catch (TimeoutException e) {
                        // timeout, retry next time
                        LOG.warn("update load job etl status failed. job id: {}", job.getId(), e);
                    } catch (StarRocksException e) {
                        LOG.warn("update load job etl status failed. job id: {}", job.getId(), e);
                        job.cancelJobWithoutCheck(new FailMsg(CancelType.ETL_RUN_FAIL, e.getMessage()), true);
                    } catch (Exception e) {
                        LOG.warn("update load job etl status failed. job id: {}", job.getId(), e);
                    }
                });
    }

    // only for those jobs which load by PushTask
    public void processLoadingStateJobs() {
        idToLoadJob.values().stream().filter(job -> (job.jobType == EtlJobType.SPARK && job.state == JobState.LOADING))
                .forEach(job -> {
                    try {
                        ((SparkLoadJob) job).updateLoadingStatus();
                    } catch (StarRocksException e) {
                        LOG.warn("update load job loading status failed. job id: {}", job.getId(), e);
                        job.cancelJobWithoutCheck(new FailMsg(CancelType.LOAD_RUN_FAIL, e.getMessage()), true);
                    } catch (Exception e) {
                        LOG.warn("update load job loading status failed. job id: {}", job.getId(), e);
                    }
                });
    }

    /**
     * This method will return the jobs info which can meet the condition of input param.
     *
     * @param dbId          used to filter jobs which belong to this db
     * @param labelValue    used to filter jobs which's label is or like labelValue.
     * @param accurateMatch true: filter jobs which's label is labelValue. false: filter jobs which's label like itself.
     * @param statesValue   used to filter jobs which's state within the statesValue set.
     * @param caller        the user to show the jobs to: each job is shown as {@link LoadJobVisibility} allows.
     * @return The result is the list of jobInfo.
     * JobInfo is a List<Comparable> which includes the comparable object: jobId, label, state etc.
     * The result is unordered.
     */
    public List<List<Comparable>> getLoadJobInfosByDb(long dbId, String labelValue, boolean accurateMatch,
                                                      Set<String> statesValue, ConnectContext caller) {

        LinkedList<List<Comparable>> loadJobInfos = new LinkedList<>();

        Set<JobState> states = Sets.newHashSet();
        if (statesValue == null || statesValue.size() == 0) {
            states.addAll(EnumSet.allOf(JobState.class));
        } else {
            for (String stateValue : statesValue) {
                try {
                    states.add(JobState.valueOf(stateValue));
                } catch (IllegalArgumentException e) {
                    // ignore this state
                }
            }
        }

        List<LoadJob> loadJobList = getLoadJobsByDb(dbId, labelValue, accurateMatch);
        // check state
        for (LoadJob loadJob : loadJobList) {
            try {
                if (!states.contains(loadJob.getAcutalState())) {
                    continue;
                }
                // With the rule off SHOW LOAD and SHOW PROC check nothing, as before it.
                LoadJobVisibility.Access access = LoadJobVisibility.isEnabled()
                        ? LoadJobVisibility.accessOf(caller, loadJob) : LoadJobVisibility.Access.FULL;
                if (access == LoadJobVisibility.Access.NONE) {
                    continue;
                }
                // add load job info
                List<Comparable> jobInfo = loadJob.getShowInfo();
                loadJobInfos.add(access == LoadJobVisibility.Access.FULL ? jobInfo
                        : LoadJobRedaction.redactShowLoad(jobInfo, loadJob.getFailMsg()));
            } catch (DdlException ignored) {
                // ignored
            }
        }
        return loadJobInfos;
    }

    public List<LoadJob> getLoadJobs(String labelValue) {
        List<LoadJob> loadJobList = Lists.newArrayList();
        readLock();
        try {
            if (Strings.isNullOrEmpty(labelValue)) {
                loadJobList.addAll(dbIdToLabelToLoadJobs.values().stream().flatMap(it -> it.values().stream())
                        .flatMap(Collection::stream).collect(Collectors.toList()));
            } else {
                loadJobList.addAll(dbIdToLabelToLoadJobs.values().stream().flatMap(it -> it.values().stream())
                        .flatMap(Collection::stream).filter(it -> it.getLabel().equals(labelValue))
                        .collect(Collectors.toList()));
            }
            return loadJobList;
        } finally {
            readUnlock();
        }
    }

    public long getLatestFinishTimeExcludeTable(long dbId, long tableId) {
        long latestFinishTime = -1L;
        readLock();
        try {
            for (LoadJob loadJob : idToLoadJob.values()) {
                if (loadJob instanceof InsertLoadJob
                        && loadJob.getDbId() == dbId
                        && ((InsertLoadJob) loadJob).getTableId() == tableId) {
                    continue;
                }
                if (loadJob.isFinal()) {
                    latestFinishTime = Math.max(latestFinishTime, loadJob.getFinishTimestamp());
                }
            }
        } finally {
            readUnlock();
        }

        return latestFinishTime;
    }

    public List<LoadJob> getLoadJobsByDb(long dbId, String labelValue, boolean accurateMatch) {
        List<LoadJob> loadJobList = Lists.newArrayList();
        readLock();
        try {
            if (dbId != -1 && !dbIdToLabelToLoadJobs.containsKey(dbId)) {
                return loadJobList;
            }

            for (Map<String, List<LoadJob>> dbJobs : dbIdToLabelToLoadJobs.values()) {
                Map<String, List<LoadJob>> labelToLoadJobs = dbId == -1 ? dbJobs : dbIdToLabelToLoadJobs.get(dbId);

                if (Strings.isNullOrEmpty(labelValue)) {
                    loadJobList.addAll(labelToLoadJobs.values()
                            .stream().flatMap(Collection::stream).collect(Collectors.toList()));
                } else {
                    // check label value
                    if (accurateMatch) {
                        if (!labelToLoadJobs.containsKey(labelValue)) {
                            return loadJobList;
                        }
                        loadJobList.addAll(labelToLoadJobs.get(labelValue));
                    } else {
                        // non-accurate match
                        for (Map.Entry<String, List<LoadJob>> entry : labelToLoadJobs.entrySet()) {
                            if (entry.getKey().contains(labelValue)) {
                                loadJobList.addAll(entry.getValue());
                            }
                        }
                    }
                }
                if (dbId != -1) {
                    break;
                }
            }
            return loadJobList;
        } finally {
            readUnlock();
        }
    }

    /**
     * Fills {@code info} from the latest load job with its label, and returns that job.
     */
    public LoadJob getLoadJobInfo(Load.JobInfo info) throws DdlException {
        Database database = checkDb(info.dbName);
        readLock();
        try {
            // find the latest load job by info
            Map<String, List<LoadJob>> labelToLoadJobs = dbIdToLabelToLoadJobs.get(database.getId());
            if (labelToLoadJobs == null) {
                throw new DdlException("No jobs belong to database(" + info.dbName + ")");
            }
            List<LoadJob> loadJobList = labelToLoadJobs.get(info.label);
            if (loadJobList == null || loadJobList.isEmpty()) {
                throw new DdlException("Unknown job(" + info.label + ")");
            }

            LoadJob loadJob = loadJobList.get(loadJobList.size() - 1);
            loadJob.getJobInfo(info);
            return loadJob;
        } finally {
            readUnlock();
        }
    }

    public LoadJob getLoadJob(long jobId) {
        readLock();
        try {
            return idToLoadJob.get(jobId);
        } finally {
            readUnlock();
        }
    }

    public void prepareJobs() {
        analyzeLoadJobs();
        submitJobs();
    }

    private void submitJobs() {
        loadJobScheduler.submitJob(idToLoadJob.values().stream().filter(
                loadJob -> loadJob.state == JobState.PENDING).collect(Collectors.toList()));
    }

    private void analyzeLoadJobs() {
        for (LoadJob loadJob : idToLoadJob.values()) {
            if (loadJob.getState() == JobState.PENDING) {
                loadJob.analyze();
            }
        }
    }

    private Database checkDb(String dbName) throws DdlException {
        // get db
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbName);
        if (db == null) {
            LOG.warn("Database {} does not exist", dbName);
            throw new DdlException("Database[" + dbName + "] does not exist");
        }
        return db;
    }

    /**
     * step1: if label has been used in old load jobs which belong to load class
     * step2: if label has been used in v2 load jobs
     * step2.1: if label has been user in v2 load jobs, the create timestamp will be checked
     *
     * @param dbId
     * @param label
     * @throws LabelAlreadyUsedException throw exception when label has been used by an unfinished job.
     */
    private void checkLabelUsed(long dbId, String label)
            throws DdlException {
        // if label has been used in v2 of load jobs
        if (dbIdToLabelToLoadJobs.containsKey(dbId)) {
            Map<String, List<LoadJob>> labelToLoadJobs = dbIdToLabelToLoadJobs.get(dbId);
            if (labelToLoadJobs.containsKey(label)) {
                List<LoadJob> labelLoadJobs = labelToLoadJobs.get(label);
                Optional<LoadJob> loadJobOptional =
                        labelLoadJobs.stream().filter(entity -> entity.getState() != JobState.CANCELLED).findFirst();
                if (loadJobOptional.isPresent()) {
                    LOG.warn("Failed to add load job when label {} has been used.", label);
                    throw new LabelAlreadyUsedException(label);
                }
            }
        }
    }

    private void readLock() {
        lock.readLock().lock();
    }

    private void readUnlock() {
        lock.readLock().unlock();
    }

    private void writeLock() {
        lock.writeLock().lock();
    }

    private void writeUnlock() {
        lock.writeLock().unlock();
    }

    // If load job will be removed by cleaner later, it will not be saved in image.
    private boolean needSave(LoadJob loadJob) {
        if (!loadJob.isCompleted()) {
            return true;
        }

        long currentTimeMs = System.currentTimeMillis();
        return loadJob.isCompleted() &&
                ((currentTimeMs - loadJob.getFinishTimestamp()) / 1000 <= Config.label_keep_max_second);
    }

    public void initJobProgress(Long jobId, TUniqueId loadId, Set<TUniqueId> fragmentIds,
                                List<Long> relatedBackendIds) {
        LoadJob job = idToLoadJob.get(jobId);
        if (job != null) {
            job.initLoadProgress(loadId, fragmentIds, relatedBackendIds);
        }
    }

    public void updateJobPrgress(Long jobId, TReportExecStatusParams params) {
        LoadJob job = idToLoadJob.get(jobId);
        if (job != null) {
            job.updateProgress(params);
        }
    }

    public void loadLoadJobsV2JsonFormat(SRMetaBlockReader reader)
            throws IOException, SRMetaBlockException, SRMetaBlockEOFException {
        long now = System.currentTimeMillis();
        // Adding a job copies its label's list, so the jobs of each label are collected first, in image order, and go
        // into the list together.
        Map<Long, Map<String, List<LoadJob>>> dbIdToLabelToImageJobs = new HashMap<>();
        reader.readCollection(LoadJob.class, job -> collectImageLoadJob(job, now, dbIdToLabelToImageJobs));
        putImageLoadJobs(dbIdToLabelToImageJobs);
    }

    public Map<Long, WarehouseLoadStatusInfo> getWarehouseLoadInfo() {
        readLock();
        try {
            return warehouseLoadInfoBuilder.buildFromJobs(idToLoadJob.values());
        } finally {
            readUnlock();
        }
    }

    private void putLoadJobs(long dbId, String label, List<LoadJob> loadJobs) {
        addLoadJobs(dbId, label, loadJobs);
        for (LoadJob loadJob : loadJobs) {
            // The callback of load job which is replayed by image need to be registered in callback factory.
            // The commit and visible txn will callback the unfinished load job.
            // Otherwise, the load job always does not be completed while the txn is visible.
            if (!loadJob.isCompleted()) {
                GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().getCallbackFactory().addCallback(loadJob);
            }
        }
    }

    public void saveLoadJobsV2JsonFormat(ImageWriter imageWriter) throws IOException, SRMetaBlockException {
        List<LoadJob> loadJobs = idToLoadJob.values().stream().filter(this::needSave).collect(Collectors.toList());
        // 1 json for number of jobs, size of idToLoadJob for jobs
        final int cnt = 1 + loadJobs.size();
        SRMetaBlockWriter writer = imageWriter.getBlockWriter(SRMetaBlockID.LOAD_MGR, cnt);
        writer.writeInt(loadJobs.size());
        for (LoadJob loadJob : loadJobs) {
            writer.writeJson(loadJob);
        }
        writer.close();
    }

    @Override
    public Map<String, Long> estimateCount() {
        return ImmutableMap.of("LoadJob", (long) idToLoadJob.size());
    }

    @Override
    public long estimateSize() {
        return Estimator.estimate(idToLoadJob, 20);
    }

    public Map<Long, Long> getRunningLoadCount() {
        Map<Long, Long> result = new HashMap<>();
        readLock();
        try {
            for (LoadJob loadJob : idToLoadJob.values()) {
                if (!loadJob.isFinal() && loadJob.getJobType() != EtlJobType.INSERT) {
                    result.compute(loadJob.getCurrentWarehouseId(), (key, value) -> value == null ? 1L : value + 1);
                }
            }
        } finally {
            readUnlock();
        }
        return result;
    }

    private void putImageLoadJobs(Map<Long, Map<String, List<LoadJob>>> dbIdToLabelToImageJobs) {
        dbIdToLabelToImageJobs.forEach((dbId, labelToJobs) -> labelToJobs.forEach(
                (label, jobs) -> putLoadJobs(dbId, label, jobs)));
    }

    private void collectImageLoadJob(LoadJob loadJob, long now,
                                     Map<Long, Map<String, List<LoadJob>>> dbIdToLabelToImageJobs) {
        if (isJobExpired(loadJob, now)) {
            LOG.info("discard expired job: {}", loadJob);
            return;
        }
        dbIdToLabelToImageJobs.computeIfAbsent(loadJob.getDbId(), k -> new HashMap<>())
                .computeIfAbsent(loadJob.getLabel(), k -> new ArrayList<>()).add(loadJob);
    }

    public void save(ImageWriterV3 imageWriter) throws IOException {
        try (SectionWriter writer = imageWriter.beginSection(SectionId.LOAD_MGR)) {
            writer.writeManager(LoadMgrPB.getDefaultInstance());
            for (LoadJob job : idToLoadJob.values()) {
                if (needSave(job)) {
                    writer.writeEntry(job.toProto());
                }
            }
        }
    }

    public List<Pair<SectionId, SectionLoader>> getImageV3Loaders() {
        return List.of(Pair.create(SectionId.LOAD_MGR, this::loadSection));
    }

    private void loadSection(SectionReader reader) throws IOException {
        reader.readManager(LoadMgrPB.parser());
        long now = System.currentTimeMillis();
        Map<Long, Map<String, List<LoadJob>>> dbIdToLabelToImageJobs = new HashMap<>();
        try {
            reader.readEntries(LoadJobPB.parser(),
                    pb -> collectImageLoadJob(LoadJob.fromProto(pb), now, dbIdToLabelToImageJobs));
            putImageLoadJobs(dbIdToLabelToImageJobs);
        } catch (IllegalArgumentException | IllegalStateException | NullPointerException e) {
            throw new ImageFormatException("invalid LOAD_MGR entry", e);
        }
    }
}
