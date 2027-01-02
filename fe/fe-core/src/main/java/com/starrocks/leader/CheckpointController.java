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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/master/Checkpoint.java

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

package com.starrocks.leader;

import com.google.common.base.Strings;
import com.google.common.collect.Lists;
import com.starrocks.common.Config;
import com.starrocks.common.FeConstants;
import com.starrocks.common.Pair;
import com.starrocks.common.util.LeaderDaemon;
import com.starrocks.common.util.NetUtils;
import com.starrocks.http.meta.MetaService;
import com.starrocks.journal.CheckpointException;
import com.starrocks.journal.CheckpointWorker;
import com.starrocks.journal.Journal;
import com.starrocks.journal.JournalType;
import com.starrocks.lake.snapshot.ClusterSnapshotInfo;
import com.starrocks.metric.MetricRepo;
import com.starrocks.persist.ImageFormatVersion;
import com.starrocks.persist.MetaCleaner;
import com.starrocks.persist.Storage;
import com.starrocks.rpc.ThriftConnectionPool;
import com.starrocks.rpc.ThriftRPCRequestExecutor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.LeaderLease;
import com.starrocks.staros.StarMgrServer;
import com.starrocks.system.Frontend;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TStartCheckpointRequest;
import com.starrocks.thrift.TStartCheckpointResponse;
import com.starrocks.thrift.TStatus;
import com.starrocks.thrift.TStatusCode;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.thrift.TException;

import java.io.File;
import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.URL;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * CheckpointController daemon is running on master node. handle the checkpoint work for starrocks.
 */
public class CheckpointController extends LeaderDaemon {
    public static final Logger LOG = LogManager.getLogger(CheckpointController.class);
    private static final int PUT_TIMEOUT_SECOND = 3600;
    private static final int CONNECT_TIMEOUT_SECOND = 1;
    private static final int READ_TIMEOUT_SECOND = 1;
    private static final ReentrantReadWriteLock RW_LOCK = new ReentrantReadWriteLock();

    // The kind of checkpoint that is waiting for a node, and the time since which it has been waiting: the rounds of
    // its controller since then have ended without a worker, because a node that could take the checkpoint was doing
    // the other kind. Null if neither kind is waiting. The controller of the other kind reads it to give way. Only
    // one kind is recorded: if both are refused, the first one stays and the other gives way to it.
    private static final AtomicReference<Pair<JournalType, Long>> WAITING = new AtomicReference<>();

    private final Journal journal;
    // subDir comes after base imageDir, to distinguish different module's image dir
    private final String subDir;
    private final boolean belongToGlobalStateMgr;
    private final JournalType journalType;

    // Package-private so same-package tests can assert on the cleared-on-demotion contract
    // without reflection.
    final Map<String, Long> lastFailedTime = new HashMap<>();

    // Only an image created in this leader session may authorize cleanup. A successful push
    // remains valid while a later /journal_id request is retried.
    private PendingImage pendingImage;

    private volatile String workerNodeName;
    private volatile long workerSelectedTime;
    private volatile long journalId;
    // The number of journals that no image covered in the first of the rounds that this controller has run in a
    // row without finding a worker; -1 after a round that found one. See isOverdue().
    private volatile long journalCountAtFirstTry = -1;
    private volatile BlockingQueue<CheckpointCompletionStatus> result;

    // save the cluster snapshot info getted from the checkpoint worker.
    private volatile ClusterSnapshotInfo clusterSnapshotInfo;

    // The HTTP connection this controller's worker thread is currently blocked on (image
    // push / download / journal_id probe), or null between calls. Held so onStopRequested()
    // can disconnect OUR OWN connection on demotion to break out of an otherwise-uninterruptible
    // socket read (a push can block up to PUT_TIMEOUT_SECOND). Scoped to this controller, so it
    // never touches another caller's connection. Only one HTTP op runs at a time on the
    // single-threaded worker, so a single reference is sufficient.
    // Package-private so same-package tests can set it to verify the disconnect-on-stop path.
    volatile HttpURLConnection inFlightConnection;

    public CheckpointController(String name, Journal journal, String subDir) {
        super(name, FeConstants.checkpoint_interval_second * 1000L);
        this.journal = journal;
        this.subDir = subDir;
        this.belongToGlobalStateMgr = Strings.isNullOrEmpty(subDir);
        this.journalType = belongToGlobalStateMgr ? JournalType.FE_META : JournalType.STAR_MGR;
        this.clusterSnapshotInfo = null;
    }

    public static void exclusiveLock() {
        RW_LOCK.writeLock().lock();
    }

    public static void exclusiveUnlock() {
        RW_LOCK.writeLock().unlock();
    }

    @Override
    protected void runAfterLeaseValid() {
        RW_LOCK.readLock().lock();
        try {
            runCheckpointController();
        } finally {
            RW_LOCK.readLock().unlock();
        }
    }

    /**
     * Coordinated stop for leader demotion. All three checkpoint phases (createImage,
     * pushImage, deleteOldJournals) are idempotent at the system level - worker FE
     * keeps writing the image regardless of this leader's lifecycle, and the next
     * leader will re-orchestrate pushImage / deleteOldJournals from scratch. So we
     * only have to wake the current checkpoint wait, break out of any in-flight HTTP,
     * and let the daemon thread exit; onStopped() clears the leader-session bookkeeping.
     *
     * Bare {@link HttpURLConnection} socket reads honor neither {@link Thread#interrupt()}
     * nor any cooperative flag, so we disconnect the connection this controller's own worker
     * is currently blocked on. That unblocks its read within the drain budget instead of
     * waiting out the per-node push/download timeout (up to 3600s). We only ever disconnect
     * OUR OWN connection, so no other caller's request is affected.
     */
    @Override
    protected void onStopRequested() {
        BlockingQueue<CheckpointCompletionStatus> currentResult = result;
        if (currentResult != null) {
            currentResult.offer(new CheckpointCompletionStatus(false, "leader checkpoint controller is stopping", null));
        }
        HttpURLConnection conn = inFlightConnection;
        if (conn != null) {
            try {
                conn.disconnect();
            } catch (Throwable t) {
                LOG.warn("failed to disconnect in-flight checkpoint connection on stop", t);
            }
        }
    }

    @Override
    protected void onStopped() {
        // pendingImage tracks propagation and cleanup for the last successful checkpoint.
        // lastFailedTime drives worker selection in the next round. Reset both on demotion.
        // workerNodeName / workerSelectedTime / journalId / result /
        // clusterSnapshotInfo are per-round volatile fields naturally overwritten by
        // the next createImage() call - no need to clear here.
        // Under RW_LOCK like every other accessor of this state: the cluster-snapshot
        // scheduler drives this controller inline from its own worker thread, which can run
        // concurrently with this daemon's onStopped.
        RW_LOCK.writeLock().lock();
        try {
            pendingImage = null;
            lastFailedTime.clear();
        } finally {
            RW_LOCK.writeLock().unlock();
        }
        // The next leader starts its own count. Left behind, the record would make the other controller give way
        // if this node is elected again.
        clearWaiting();
        journalCountAtFirstTry = -1;
    }

    /**
     * Interrupt-unsafe: the worker calls BDBJE/JE directly (getFinalizedJournalId /
     * deleteJournals -> removeDatabase) where an interrupt can invalidate the environment, and
     * blocks in uninterruptible HttpURLConnection reads. It stops cooperatively instead: the
     * isStopRequested() polling between phases + onStopRequested() (waking the result queue and
     * disconnecting the in-flight HTTP connection).
     */
    @Override
    protected boolean interruptOnStop() {
        return false;
    }

    protected void runCheckpointController() {
        // ignore return value in normal checkpoint controller
        runCheckpointControllerWithIds(getImageJournalId(), getCheckpointJournalId(), false);
    }

    public long getCheckpointJournalId() {
        return journal.getFinalizedJournalId();
    }

    public long getImageJournalId() {
        long imageJournalId = 0;
        try {
            Storage storage = new Storage(MetaHelper.getImageFileDir(belongToGlobalStateMgr));
            // get max image version
            imageJournalId = storage.getImageJournalId();
        } catch (IOException e) {
            LOG.error("Failed to get storage info", e);
        }
        return imageJournalId;
    }

    public Pair<Boolean, String> runCheckpointControllerWithIds(long imageJournalId, long maxJournalId,
                                                                boolean needClusterSnapshotInfo) {
        LOG.info("checkpoint imageJournalId {}, logJournalId {}", imageJournalId, maxJournalId);

        GlobalStateMgr state = GlobalStateMgr.getServingState();
        Pair<Boolean, String> createImageRet = Pair.create(false, "");
        if (imageJournalId < maxJournalId) {
            LeaderLease lease = state.captureLeaderLease();
            Set<Peer> peers = otherFrontends(state);
            this.journalId = maxJournalId;
            createImageRet = createImage(needClusterSnapshotInfo, maxJournalId - imageJournalId);
            if (createImageRet.first) {
                pendingImage = new PendingImage(maxJournalId, lease);
                // The worker already has the image. If it restarted during creation, push it again.
                for (Peer peer : peers) {
                    if (peer.name().equals(createImageRet.second)) {
                        pendingImage.acknowledged.add(peer);
                    }
                }
                lastFailedTime.clear();
            } else if (!Strings.isNullOrEmpty(createImageRet.second)) {
                lastFailedTime.put(createImageRet.second, System.currentTimeMillis());
            }
        } else {
            // Nothing to checkpoint, so nothing to wait for.
            clearWaiting();
            journalCountAtFirstTry = -1;
        }

        if (pendingImage != null && !isStopRequested()) {
            finishPendingImage(state, createImageRet.first ? maxJournalId : imageJournalId);
        }
        return createImageRet;
    }

    private Pair<Boolean, String> createImage(boolean needClusterSnapshotInfo, long journalCount) {
        // reset the cluster snapshot info before sending the checkpoint request
        this.clusterSnapshotInfo = null;

        // A checkpoint of the cluster snapshot job is not a round of this daemon: it is not counted here, does not
        // give way, and is not recorded as waiting. Giving way would fail the job. The job holds the exclusive
        // lock, so no round of a daemon sends a checkpoint while it runs, and a node still does one kind of
        // checkpoint at a time. A node that has not finished a checkpoint of the other kind yet refuses the one of
        // the job, which fails the job.
        boolean byClusterSnapshotJob = isCalledByClusterSnapshotJob();
        if (!byClusterSnapshotJob && journalCountAtFirstTry < 0) {
            journalCountAtFirstTry = journalCount;
        }
        boolean ignoreNodeBusy = ignoreNodeBusy(journalCount);
        // A checkpoint that does not wait for a busy node does not give way either.
        if (!byClusterSnapshotJob && !ignoreNodeBusy && shouldGiveWay()) {
            return Pair.create(false, null);
        }

        result = new ArrayBlockingQueue<>(1);
        workerNodeName = selectWorker(needClusterSnapshotInfo, ignoreNodeBusy);
        if (workerNodeName == null) {
            LOG.warn("Failed to select worker to do checkpoint, journalId: {}", journalId);
            return Pair.create(false, workerNodeName);
        }
        workerSelectedTime = System.currentTimeMillis();

        // check the worker node is available
        Frontend frontend = GlobalStateMgr.getCurrentState().getNodeMgr().getFeByName(workerNodeName);
        if (frontend == null || !frontend.isAlive()) {
            LOG.warn("worker node: {} is not available", workerNodeName);
            return Pair.create(false, workerNodeName);
        }

        try {
            long startNs = System.nanoTime();
            CheckpointCompletionStatus ret = null;
            while (ret == null
                    && !isStopRequested()
                    && System.nanoTime() - startNs < TimeUnit.SECONDS.toNanos(Config.checkpoint_timeout_seconds)) {
                ret = result.poll(1, TimeUnit.SECONDS);
            }
            if (isStopRequested()) {
                LOG.info("stop waiting checkpoint on node: {} because leader checkpoint controller is stopping",
                        workerNodeName);
                return Pair.create(false, workerNodeName);
            }
            if (ret == null) {
                LOG.warn("do checkpoint timeout on node: {}", workerNodeName);
                return Pair.create(false, workerNodeName);
            }
            if (!ret.success) {
                LOG.warn("do checkpoint failed on node: {}, reason: {}", workerNodeName, ret.reason);
                return Pair.create(false, workerNodeName);
            }

            if (needClusterSnapshotInfo) {
                // set cluter snapshot versions info
                this.clusterSnapshotInfo = ret.clusterSnapshotInfo;
            }

            // download Image
            downloadImage();
            return Pair.create(true, workerNodeName);
        } catch (Exception e) {
            LOG.warn("create image failed", e);
            return Pair.create(false, workerNodeName);
        } finally {
            workerNodeName = null;
        }
    }

    private void downloadImage() throws IOException {
        // if worker is self, do not download.
        if (workerNodeName.equals(GlobalStateMgr.getCurrentState().getNodeMgr().getNodeName())) {
            return;
        }

        if (belongToGlobalStateMgr) {
            downloadImage(ImageFormatVersion.v2, MetaHelper.getImageFileDir(true));
            GlobalStateMgr.getCurrentState().setImageJournalId(journalId);
        } else {
            downloadImage(ImageFormatVersion.v1, MetaHelper.getImageFileDir(false));
        }
    }

    private void downloadImage(ImageFormatVersion imageFormatVersion, String imageDir) throws IOException {
        Frontend frontend = GlobalStateMgr.getCurrentState().getNodeMgr().getFeByName(workerNodeName);
        if (frontend == null || !frontend.isAlive()) {
            String errMessage = String.format("worker node: %s not available", workerNodeName);
            LOG.warn(errMessage);
            throw new IOException(errMessage);
        }
        File dir = new File(imageDir);
        String url = "http://" + NetUtils.getHostPortInAccessibleFormat(frontend.getHost(), Config.http_port) +
                "/image?version=" + journalId
                + "&subdir=" + subDir
                + "&image_format_version=" + imageFormatVersion;
        try {
            MetaHelper.downloadImageFile(url, MetaService.DOWNLOAD_TIMEOUT_SECOND * 1000, String.valueOf(journalId), dir,
                    imageFormatVersion,
                    conn -> {
                        // Publish-point self-check: a stop landing between the worker's last
                        // isStopRequested() poll and this publication would find inFlightConnection
                        // still null in onStopRequested() and disconnect nothing. requestStop sets the
                        // flag BEFORE onStopRequested, so checking it here covers both orders.
                        inFlightConnection = conn;
                        if (isStopRequested()) {
                            conn.disconnect();
                        }
                    });
        } finally {
            inFlightConnection = null;
        }

        // clean the old images
        MetaCleaner cleaner = new MetaCleaner(imageDir);
        cleaner.clean();
    }

    private String selectWorker(boolean needClusterSnapshotInfo, boolean ignoreNodeBusy) {
        String selfName = GlobalStateMgr.getServingState().getNodeMgr().getNodeName();
        boolean hasBusyNode = false;
        for (Frontend frontend : getWorkers(needClusterSnapshotInfo)) {
            if (!frontend.isAlive()) {
                continue;
            }
            // A busy node is free again once its checkpoint of the other kind ends. Retry in the next round
            // rather than put the checkpoint on the leader.
            if (hasBusyNode && frontend.getNodeName().equals(selfName)) {
                LOG.info("skip the leader itself, because a node is busy with the other kind of checkpoint");
                continue;
            }
            TStatusCode code = doCheckpoint(frontend, needClusterSnapshotInfo, ignoreNodeBusy);
            if (code == TStatusCode.OK) {
                LOG.info("select worker: {} to do checkpoint", frontend.getNodeName());
                clearWaiting();
                journalCountAtFirstTry = -1;
                return frontend.getNodeName();
            }
            if (code == TStatusCode.RESOURCE_BUSY) {
                hasBusyNode = true;
            }
        }

        if (hasBusyNode) {
            // Only this daemon retries every round. The checkpoint of the cluster snapshot job fails its job if it
            // is refused.
            if (!isCalledByClusterSnapshotJob()) {
                markWaiting();
            }
        } else if (!ignoreNodeBusy) {
            // A round that ignores busy nodes cannot tell whether one is still busy, and keeps the record, so that
            // the next round ignores them as well.
            clearWaiting();
        }
        return null;
    }

    // Returns true if this kind of checkpoint is overdue: the journals that no image covers yet have doubled since
    // the first of the rounds in a row that found no worker for it, and are at least twice what the edit log lets
    // pile up before it rolls, which is edit_log_roll_num journals, or edit_log_roll_bytes if that is set. The
    // journals are compared with the first round and not with the configs alone, because a cluster that writes
    // journals fast has more than twice edit_log_roll_num of them at the start of every round.
    private boolean isOverdue(long journalCount) {
        if (journalCountAtFirstTry < 0 || journalCount < 2 * journalCountAtFirstTry) {
            return false;
        }
        // The two configs can be changed at any time. Read each once, so that the checks and the logs see one value.
        long rollNum = Config.edit_log_roll_num;
        long rollBytes = Config.edit_log_roll_bytes;
        if (journalCount >= 2 * rollNum) {
            LOG.info("the {} checkpoint is overdue, send it without regard to the other kind of checkpoint:"
                    + " {} journals since the last image, {} when it first found no worker, edit_log_roll_num is {}",
                    journalType, journalCount, journalCountAtFirstTry, rollNum);
            return true;
        }
        if (rollBytes <= 0) {
            return false;
        }
        // The size is known only as an estimate, and only for all the journals that are kept, which can be more
        // than the ones since the last image. Take the same share of it.
        long retainedJournals = MetricRepo.getEditLogRetainedCount(journalType);
        long retainedBytes = MetricRepo.getEditLogRetainedBytesEstimate(journalType);
        if (retainedJournals <= 0 || retainedBytes <= 0) {
            return false;
        }
        double bytes = (double) retainedBytes / retainedJournals * journalCount;
        if (bytes < 2.0 * rollBytes) {
            return false;
        }
        LOG.info("the {} checkpoint is overdue, send it without regard to the other kind of checkpoint:"
                + " {} journals of about {} bytes since the last image, {} journals when it first found no worker,"
                + " edit_log_roll_bytes is {}",
                journalType, journalCount, (long) bytes, journalCountAtFirstTry, rollBytes);
        return true;
    }

    // Returns true if this round sends the checkpoint as it was sent before a node was limited to one kind of
    // checkpoint at a time, so that a node takes it even while it does the other kind. That is the case if
    // checkpoint_busy_wait_timeout_seconds turns the limit off, if the checkpoint is overdue, or if this kind of
    // checkpoint has waited for a busy node for checkpoint_busy_wait_timeout_seconds.
    private boolean ignoreNodeBusy(long journalCount) {
        long timeoutMs = Config.checkpoint_busy_wait_timeout_seconds * 1000L;
        if (timeoutMs <= 0 || isOverdue(journalCount)) {
            return true;
        }
        Pair<JournalType, Long> waiting = WAITING.get();
        if (waiting == null || waiting.first != journalType) {
            return false;
        }
        long waitedMs = System.currentTimeMillis() - waiting.second;
        // A wait that cannot be measured, which is the case when the clock has been set back, counts as over.
        if (waitedMs >= 0 && waitedMs < timeoutMs) {
            return false;
        }
        LOG.info("the {} checkpoint has been waiting for a busy node for {} ms, send it without regard to the other"
                + " kind of checkpoint", journalType, waitedMs);
        return true;
    }

    // Returns true if the cluster snapshot job sends this checkpoint, and not a round of this daemon. The job runs
    // its checkpoints, the GlobalStateMgr one and then the StarMgr one, from its own thread under the exclusive
    // lock, see ClusterSnapshotJobScheduler. A round of a daemon holds the shared lock.
    private static boolean isCalledByClusterSnapshotJob() {
        return RW_LOCK.isWriteLockedByCurrentThread();
    }

    // Records that this kind of checkpoint is waiting for a node, unless a kind is already recorded.
    private void markWaiting() {
        WAITING.compareAndSet(null, Pair.create(journalType, System.currentTimeMillis()));
    }

    // Clears the record if it is the one of this kind of checkpoint.
    private void clearWaiting() {
        Pair<JournalType, Long> waiting = WAITING.get();
        if (waiting != null && waiting.first == journalType) {
            WAITING.compareAndSet(waiting, null);
        }
    }

    // Returns true if this round must not send a checkpoint, because the other kind of checkpoint is waiting for a
    // node. A new checkpoint of this kind could take the node as soon as it is free, or be queued on it behind a
    // running one of this kind, and keep the other kind out for one more checkpoint.
    private boolean shouldGiveWay() {
        Pair<JournalType, Long> waiting = WAITING.get();
        if (waiting == null || waiting.first == journalType) {
            return false;
        }
        long waitedMs = System.currentTimeMillis() - waiting.second;
        // Do not give way if the wait cannot be measured, which is the case when the clock has been set back, or if
        // it has lasted checkpoint_busy_wait_timeout_seconds: the other kind then no longer waits for a busy node,
        // see ignoreNodeBusy().
        if (waitedMs < 0 || waitedMs >= Config.checkpoint_busy_wait_timeout_seconds * 1000L) {
            return false;
        }
        LOG.info("skip this round of the {} checkpoint, because the {} checkpoint has been waiting for a busy node"
                + " for {} ms", journalType, waiting.first, waitedMs);
        return true;
    }

    protected List<Frontend> getWorkers(boolean needClusterSnapshotInfo) {
        List<Frontend> workers;
        if (Config.checkpoint_only_on_leader || needClusterSnapshotInfo /* get snapshot info by leader worker to avoid RPC*/) {
            workers = Lists.newArrayList(GlobalStateMgr.getServingState().getNodeMgr().getMySelf());
        } else {
            workers = GlobalStateMgr.getServingState().getNodeMgr().getAllFrontends();
            String leaderNode = GlobalStateMgr.getServingState().getNodeMgr().getMySelf().getNodeName();
            // sort workers by
            // 1. lastFailedTime: The closer the time of failure, the lower the probability of being selected as a worker.
            // 2. heapUsedPercent: The higher the heap usage, the lower the probability of being selected as a worker node.
            //    To conserve the leader node's memory, the leader node's memory usage is considered infinite.
            workers.sort((fe1, fe2) -> {
                long failedTime1 = lastFailedTime.getOrDefault(fe1.getNodeName(), -1L);
                long failedTime2 = lastFailedTime.getOrDefault(fe2.getNodeName(), -1L);
                if (failedTime1 != failedTime2) {
                    return Long.compare(failedTime1, failedTime2);
                } else {
                    float usedPercent1 = fe1.getNodeName().equals(leaderNode)
                            ? Float.MAX_VALUE : fe1.getHeapUsedPercent();
                    float usedPercent2 = fe2.getNodeName().equals(leaderNode)
                            ? Float.MAX_VALUE : fe2.getHeapUsedPercent();
                    return Float.compare(usedPercent1, usedPercent2);
                }
            });
        }

        StringBuilder sb = new StringBuilder();
        sb.append("workers: ");
        for (Frontend fe : workers) {
            sb.append("nodeName=").append(fe.getNodeName())
                    .append(", heapUsedPercent=").append(fe.getHeapUsedPercent())
                    .append(", lastFailedTime=").append(lastFailedTime.getOrDefault(fe.getNodeName(), -1L))
                    .append(" ");
        }
        LOG.info(sb.toString());
        return workers;
    }

    // Returns OK if the node takes the checkpoint, RESOURCE_BUSY if it refuses because it is doing the other kind
    // of checkpoint, and CANCELLED for any other failure.
    private TStatusCode doCheckpoint(Frontend frontend, boolean needClusterSnapshotInfo, boolean ignoreNodeBusy) {
        if (isStopRequested()) {
            return TStatusCode.CANCELLED;
        }
        String selfName = GlobalStateMgr.getServingState().getNodeMgr().getNodeName();
        long epoch = GlobalStateMgr.getCurrentState().getEpoch();
        if (selfName.equals(frontend.getNodeName())) {
            CheckpointWorker worker = getCheckpointWorker();
            try {
                worker.setNextCheckpoint(epoch, journalId, needClusterSnapshotInfo, ignoreNodeBusy);
                return TStatusCode.OK;
            } catch (CheckpointException e) {
                LOG.warn("set next checkpoint failed", e);
                return e.isNodeBusy() ? TStatusCode.RESOURCE_BUSY : TStatusCode.CANCELLED;
            }
        } else {
            try {
                // call doCheckpoint rpc
                TStartCheckpointRequest request = new TStartCheckpointRequest();
                request.setEpoch(epoch);
                request.setJournal_id(journalId);
                request.setIs_global_state_mgr(belongToGlobalStateMgr);
                request.setIgnore_node_busy(ignoreNodeBusy);
                TStartCheckpointResponse response = ThriftRPCRequestExecutor.call(
                        ThriftConnectionPool.frontendPool,
                        new TNetworkAddress(frontend.getHost(), frontend.getRpcPort()),
                        Config.thrift_rpc_timeout_ms,
                        client -> client.startCheckpoint(request));
                TStatus status = response.getStatus();
                if (status.getStatus_code() != TStatusCode.OK) {
                    String errMessage = "";
                    if (status.getError_msgs() != null && !status.getError_msgs().isEmpty()) {
                        errMessage = String.join(",", status.getError_msgs());
                    }
                    LOG.warn("call doCheckpoint failed for node: {}, error message: {}",
                            frontend.getNodeName(), errMessage);
                    return status.getStatus_code() == TStatusCode.RESOURCE_BUSY
                            ? TStatusCode.RESOURCE_BUSY : TStatusCode.CANCELLED;
                } else {
                    return TStatusCode.OK;
                }
            } catch (TException e) {
                LOG.warn("call doCheckpoint failed for node: {}", frontend.getNodeName(), e);
                return TStatusCode.CANCELLED;
            }
        }
    }

    private CheckpointWorker getCheckpointWorker() {
        if (belongToGlobalStateMgr) {
            return GlobalStateMgr.getCurrentState().getCheckpointWorker();
        } else {
            return StarMgrServer.getCurrentState().getCheckpointWorker();
        }
    }

    private record Peer(String name, String host, long startTime) {
    }

    private static final class PendingImage {
        final long version;
        final LeaderLease lease;
        final Set<Peer> acknowledged = new HashSet<>();
        long deletedThrough;

        PendingImage(long version, LeaderLease lease) {
            this.version = version;
            this.lease = lease;
        }
    }

    private static Set<Peer> otherFrontends(GlobalStateMgr state) {
        // Include observers and FEs that have not yet joined the replication group.
        Set<Peer> peers = new HashSet<>();
        for (Frontend fe : state.getNodeMgr().getOtherFrontends()) {
            peers.add(new Peer(fe.getNodeName(), fe.getHost(), fe.getStartTime()));
        }
        return peers;
    }

    private void finishPendingImage(GlobalStateMgr state, long imageVersion) {
        PendingImage image = pendingImage;
        if (!state.isLeaderLeaseValid(image.lease) || imageVersion > image.version) {
            pendingImage = null;
            return;
        }
        if (imageVersion != image.version) {
            return;
        }

        Set<Peer> peers = otherFrontends(state);
        image.acknowledged.retainAll(peers);
        if (!image.acknowledged.containsAll(peers)) {
            pushImage(image, peers);
            if (!image.acknowledged.containsAll(peers)) {
                return;
            }
        }

        long minReplayedJournalId = Long.MAX_VALUE;
        for (Peer peer : peers) {
            if (isStopRequested()) {
                return;
            }
            try {
                minReplayedJournalId = Math.min(minReplayedJournalId, getReplayedJournalId(peer));
            } catch (IOException | NumberFormatException e) {
                LOG.warn("Defer journal cleanup for image {} prefix [{}], cannot read replay ID from {}: {}",
                        image.version, journal.getPrefix(), peer.name(), e.getMessage());
                return;
            }
        }

        // A slow FE may advance even when no new image is created. Recheck only the remaining range.
        long deleteVersion = Math.min(image.version, minReplayedJournalId);
        if (deleteVersion <= image.deletedThrough || deleteVersion == Long.MAX_VALUE) {
            return;
        }
        // The membership and leader lease can both change while awaiting HTTP responses.
        if (!peers.equals(otherFrontends(state)) || isStopRequested() || !state.isLeaderLeaseValid(image.lease)) {
            return;
        }
        deleteOldJournals(deleteVersion);
        image.deletedThrough = deleteVersion;
        LOG.info("journals <= {} with prefix [{}] are deleted. image version {}, other nodes min version {}",
                deleteVersion, journal.getPrefix(), image.version, minReplayedJournalId);
        if (deleteVersion == image.version) {
            pendingImage = null;
        }
    }

    private void deleteOldJournals(long deleteVersion) {
        long minJournalId = journal.deleteJournalsAndGetMinJournalId(deleteVersion + 1);
        MetricRepo.updateEditLogRetainedMinJournalId(journalType, minJournalId);
    }

    private void pushImage(PendingImage image, Set<Peer> peers) {
        long imageVersion = image.version;
        int needToPushCnt = peers.size() - image.acknowledged.size();
        int successPushedCnt = 0;
        for (Peer peer : peers) {
            if (isStopRequested()) {
                break;
            }
            if (image.acknowledged.contains(peer)) {
                continue;
            }

            ImageFormatVersion formatVersion = belongToGlobalStateMgr ? ImageFormatVersion.v2 : ImageFormatVersion.v1;
            String url = "http://" + NetUtils.getHostPortInAccessibleFormat(peer.host(), Config.http_port)
                    + "/put?version=" + imageVersion
                    + "&port=" + Config.http_port
                    + "&subdir=" + subDir
                    + "&for_global_state=" + belongToGlobalStateMgr
                    + "&image_format_version=" + formatVersion.toString();
            try {
                MetaHelper.httpGet(url, PUT_TIMEOUT_SECOND * 1000, conn -> {
                    // Publish-point self-check (see downloadImage): without it, a stop landing in the
                    // check-then-publish gap leaves this worker blocked on a socket read for up to
                    // PUT_TIMEOUT_SECOND (an hour) with no interrupt possible (interruptOnStop is
                    // false), keeping isRunning true and tripping the re-activation gate into exit.
                    inFlightConnection = conn;
                    if (isStopRequested()) {
                        conn.disconnect();
                    }
                });

                LOG.info("push image successfully, url = {}", url);
                if (MetricRepo.hasInit) {
                    MetricRepo.COUNTER_IMAGE_PUSH.increase(1L);
                }
            } catch (IOException e) {
                LOG.error("Exception when pushing image file. url = {}", url, e);
                continue;
            } finally {
                inFlightConnection = null;
            }
            image.acknowledged.add(peer);
            successPushedCnt++;
        }

        LOG.info("push image.{} from subdir [{}] to other nodes. totally {} nodes, push succeeded {} nodes",
                imageVersion, subDir, needToPushCnt, successPushedCnt);
    }

    private long getReplayedJournalId(Peer peer) throws IOException {
        URL url = new URL("http://" + NetUtils.getHostPortInAccessibleFormat(peer.host(), Config.http_port)
                + "/journal_id?prefix=" + journal.getPrefix());
        HttpURLConnection conn = (HttpURLConnection) url.openConnection();
        try {
            inFlightConnection = conn;
            if (isStopRequested()) {
                // Publish-point self-check, same as downloadImage/pushImage.
                throw new IOException("checkpoint controller is stopping");
            }
            conn.setInstanceFollowRedirects(false);
            conn.setConnectTimeout(CONNECT_TIMEOUT_SECOND * 1000);
            conn.setReadTimeout(READ_TIMEOUT_SECOND * 1000);
            // getHeaderField alone can hide a connection failure and return null.
            int status = conn.getResponseCode();
            if (status != HttpURLConnection.HTTP_OK) {
                throw new IOException("Unexpected /journal_id HTTP status " + status);
            }
            List<String> ids = conn.getHeaderFields().entrySet().stream()
                    .filter(entry -> "id".equalsIgnoreCase(entry.getKey()))
                    .flatMap(entry -> entry.getValue().stream()).toList();
            if (ids.size() != 1 || !ids.get(0).matches("[0-9]{1,19}")) {
                throw new IOException("Expected one unsigned decimal id header from /journal_id");
            }
            return Long.parseLong(ids.get(0));
        } finally {
            inFlightConnection = null;
            conn.disconnect();
        }
    }

    public void finishCheckpoint(long journalId, String nodeName,
                                 ClusterSnapshotInfo clusterSnapshotInfo) throws CheckpointException {
        if (!nodeName.equals(workerNodeName)) {
            throw new CheckpointException(String.format("worker node name node match, current worker is: %s, param worker is: %s",
                    workerNodeName, nodeName));
        }
        if (journalId != this.journalId) {
            throw new CheckpointException(String.format("journalId not match, current journalId is: %d, param journalId is: %d",
                    this.journalId, journalId));
        }

        if (result.offer(new CheckpointCompletionStatus(true, "", clusterSnapshotInfo))) {
            LOG.info("finish checkpoint successfully, journalId: {}, nodeName: {}", journalId, nodeName);
        } else {
            LOG.warn("There are already other values in the result queue");
        }
    }

    public void cancelCheckpoint(String nodeName, String reason) {
        if (nodeName.equals(workerNodeName)) {
            result.offer(new CheckpointCompletionStatus(false, reason, null));
            LOG.warn("cancel checkpoint on node: {}, because: {}", nodeName, reason);
        }
    }

    public void workerRestarted(String nodeName, long startTime) {
        if (startTime > workerSelectedTime) {
            cancelCheckpoint(nodeName, "worker restarted");
        }
    }

    public Journal getJournal() {
        return journal;
    }

    public ClusterSnapshotInfo getClusterSnapshotInfo() {
        return this.clusterSnapshotInfo;
    }

    static class CheckpointCompletionStatus {
        private final boolean success;
        private final String reason;
        private final ClusterSnapshotInfo clusterSnapshotInfo;

        public CheckpointCompletionStatus(boolean success, String reason, ClusterSnapshotInfo clusterSnapshotInfo) {
            this.success = success;
            this.reason = reason;
            this.clusterSnapshotInfo = clusterSnapshotInfo;
        }
    }

    // Only for test
    protected void setLastFailedTime(String workerNodeName, long ts) {
        lastFailedTime.put(workerNodeName, ts);
    }
}
