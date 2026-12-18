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


package com.starrocks.staros;

import com.google.common.annotations.VisibleForTesting;
import com.staros.manager.StarManager;
import com.staros.manager.StarManagerServer;
import com.staros.metrics.MetricsSystem;
import com.starrocks.common.Config;
import com.starrocks.common.ThreadPoolManager;
import com.starrocks.ha.FrontendNodeType;
import com.starrocks.ha.StateChangeExecution;
import com.starrocks.journal.CheckpointWorker;
import com.starrocks.journal.StarMgrCheckpointWorker;
import com.starrocks.journal.bdbje.BDBEnvironment;
import com.starrocks.lake.StarOSAgent;
import com.starrocks.leader.CheckpointController;
import com.starrocks.metric.MetricVisitor;
import com.starrocks.metric.PrometheusRegistryHelper;
import com.starrocks.persist.Storage;
import com.starrocks.qe.JournalObservable;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.service.FrontendOptions;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.util.concurrent.ThreadPoolExecutor;

public class StarMgrServer {
    public static final String IMAGE_SUBDIR = "/starmgr"; // do not change this string!

    private static final Logger LOG = LogManager.getLogger(StarMgrServer.class);

    private static StarMgrServer CHECKPOINT = null;
    // Package-private so same-package tests can inject a mock controller and verify
    // stopCheckpointController without reflection.
    CheckpointController checkpointController = null;
    private CheckpointWorker checkpointWorker = null;
    private boolean checkpointWorkerStarted = false;
    private static long checkpointThreadId = -1;
    private String imageDir;
    private StateChangeExecution execution;

    private static class SingletonHolder {
        private static final StarMgrServer INSTANCE = new StarMgrServer();
    }

    public static boolean isCheckpointThread() {
        return Thread.currentThread().getId() == checkpointThreadId;
    }

    public static void destroyCheckpoint() {
        if (CHECKPOINT != null) {
            CHECKPOINT = null;
        }
    }

    public static StarMgrServer getCurrentState() {
        if (isCheckpointThread()) {
            // only checkpoint thread it self will goes here.
            // so no need to care about thread safe.
            if (CHECKPOINT == null) {
                CHECKPOINT = new StarMgrServer(SingletonHolder.INSTANCE.getJournalSystem().getJournal());
            }
            return CHECKPOINT;
        } else {
            return SingletonHolder.INSTANCE;
        }
    }

    public static StarMgrServer getServingState() {
        return SingletonHolder.INSTANCE;
    }

    private StarManagerServer starMgrServer;
    private StarOSBDBJEJournalSystem journalSystem;
    private final JournalObservable starMgrJournalObservable = new JournalObservable();
    private ThreadPoolExecutor grpcExecutor;

    public StarMgrServer() {
        execution = new StateChangeExecution() {
            @Override
            public void transferToLeader() {
                becomeLeader();
            }

            @Override
            public void transferToNonLeader(FrontendNodeType newType) {
                becomeFollower();
            }
        };
    }

    // for checkpoint thread only
    public StarMgrServer(com.starrocks.journal.Journal journal) {
        journalSystem = new StarOSBDBJEJournalSystem(journal);
        starMgrServer = new StarManagerServer(journalSystem);
    }

    public StarManager getStarMgr() {
        return starMgrServer.getStarManager();
    }

    public StarOSBDBJEJournalSystem getJournalSystem() {
        return journalSystem;
    }

    public StateChangeExecution getStateChangeExecution() {
        return execution;
    }

    /**
     * NOTE: Only used by UtFrameUtils to construct a StarMgrServer with MockedJournal for testing.
     */
    @VisibleForTesting
    public void initializeForTest(StarOSBDBJEJournalSystem bdbJournalSystem, String baseImageDir) throws IOException {
        initializeImpl(bdbJournalSystem, baseImageDir);
    }

    public void initialize(BDBEnvironment environment, String baseImageDir) throws IOException {
        StarOSBDBJEJournalSystem bdbJournalSystem = new StarOSBDBJEJournalSystem(environment);
        initializeImpl(bdbJournalSystem, baseImageDir);
    }

    private void initializeImpl(StarOSBDBJEJournalSystem bdbJournalSystem, String baseImageDir) throws IOException {
        this.journalSystem = bdbJournalSystem;
        this.journalSystem.setJournalObservable(starMgrJournalObservable);
        imageDir = baseImageDir + IMAGE_SUBDIR;

        // TODO: remove separate deployment capability for now
        // necessary starMgr config setting
        com.staros.util.Config.STARMGR_IP = FrontendOptions.getLocalHostAddress();
        com.staros.util.Config.STARMGR_RPC_PORT = Config.cloud_native_meta_port;

        // Storage fs type
        com.staros.util.Config.DEFAULT_FS_TYPE = "";

        // use tablet_sched_disable_balance
        // TODO: shard check will be bound to a different Config var
        com.staros.util.Config.DISABLE_BACKGROUND_SHARD_SCHEDULE_CHECK = Config.tablet_sched_disable_balance;
        com.staros.util.Config.DISABLE_BACKGROUND_SHARD_GROUP_BALANCE_CHECK = Config.tablet_sched_disable_balance;
        // turn on 0 as default worker group id, to be compatible with add/drop backend in FE
        com.staros.util.Config.ENABLE_ZERO_WORKER_GROUP_COMPATIBILITY = true;
        // set the same heartbeat configuration to starmgr, but not able to change in runtime.
        com.staros.util.Config.WORKER_HEARTBEAT_INTERVAL_SEC = Config.heartbeat_timeout_second;
        com.staros.util.Config.WORKER_HEARTBEAT_RETRY_COUNT = Config.heartbeat_retry_times;
        com.staros.util.Config.GRPC_RPC_TIME_OUT_SEC = Config.starmgr_grpc_timeout_seconds;
        com.staros.util.Config.ENABLE_BALANCE_SHARD_NUM_BETWEEN_WORKERS = Config.lake_enable_balance_tablets_between_workers;
        com.staros.util.Config.BALANCE_WORKER_SHARDS_THRESHOLD_IN_PERCENT = Config.lake_balance_tablets_threshold;
        com.staros.util.Config.SHARD_DEAD_REPLICA_EXPIRE_SECS = (int) Config.tablet_sched_be_down_tolerate_time_s;
        com.staros.util.Config.SCHEDULER_ENABLE_PACK_GROUP_SAMPLE = Config.lake_scheduler_enable_colocate_group_sample;
        com.staros.util.Config.SCHEDULER_PACK_GROUP_SAMPLE_THRESHOLD = Config.lake_scheduler_colocate_group_sample_threshold;
        com.staros.util.Config.SCHEDULER_PACK_GROUP_SAMPLE_SIZE = Config.lake_scheduler_colocate_group_sample_size;
        com.staros.util.Config.SCHEDULER_PACK_GROUP_SAMPLE_EMPTY_FALLBACK_PERCENT =
                Config.lake_scheduler_colocate_group_sample_empty_fallback_percent;
        com.staros.util.Config.ENABLE_INCREMENTAL_SHARD_REPLICA_JOURNAL =
                Config.lake_enable_incremental_shard_replica_journal;
        com.staros.util.Config.WORKER_DRAIN_ROUTE_AWAY_IMMEDIATELY = Config.starmgr_drain_route_away_immediately;
        // Deliberately not refreshed below: StarMgr builds the reverse index while loadImage() runs at the
        // end of this method and maintains it from there on, so a later change cannot take effect without a
        // restart, and applying one at runtime would leave an index that was never seeded.
        com.staros.util.Config.ENABLE_SHARDMANAGER_WORKER_SHARD_REVERSE_INDEX =
                Config.lake_enable_worker_shard_reverse_index;
        // Deliberately not refreshed below, and set before StarOSAgent builds the StarOS client further down:
        // StarMgr and the StarOS client read it whenever they build a gRPC channel, which happens at unrelated
        // times, so a runtime change would reach some channels and not others.
        com.staros.util.Config.GRPC_CLIENT_ENABLE_HTTP_PROXY = Config.starmgr_grpc_client_enable_http_proxy;
        LOG.info("StarMgr and StarOS client gRPC channels use the JVM HTTP proxy: {}",
                Config.starmgr_grpc_client_enable_http_proxy);

        // The pool runs every call stage of short reads and heartbeats, and also handlers that block for
        // seconds (CreateShard, GetShard waiting for placement), so it must be able to grow large. A fixed
        // pool of that size grows to it under any load and then hands each stage to one of about a thousand
        // threads parked on its queue's take lock, which costs far more than the handler. A scaling pool
        // starts a thread only while all are busy and hands a stage to an idle thread without that lock.
        int grpcMaxThreads = Config.starmgr_grpc_server_max_worker_threads;
        grpcExecutor = ThreadPoolManager.newDaemonScalingThreadPool(grpcExecutorCoreThreads(grpcMaxThreads),
                grpcMaxThreads, "starmgr-grpc-default-executor", true);

        // sync the mutable configVar to StarMgr in case any changes
        GlobalStateMgr.getCurrentState().getConfigRefreshDaemon().registerListener(() -> {
            // TODO: shard check will be bound to a different Config var
            com.staros.util.Config.DISABLE_BACKGROUND_SHARD_SCHEDULE_CHECK = Config.tablet_sched_disable_balance;
            com.staros.util.Config.DISABLE_BACKGROUND_SHARD_GROUP_BALANCE_CHECK = Config.tablet_sched_disable_balance;
            com.staros.util.Config.WORKER_HEARTBEAT_INTERVAL_SEC = Config.heartbeat_timeout_second;
            com.staros.util.Config.WORKER_HEARTBEAT_RETRY_COUNT = Config.heartbeat_retry_times;
            com.staros.util.Config.GRPC_RPC_TIME_OUT_SEC = Config.starmgr_grpc_timeout_seconds;
            com.staros.util.Config.ENABLE_BALANCE_SHARD_NUM_BETWEEN_WORKERS = Config.lake_enable_balance_tablets_between_workers;
            com.staros.util.Config.BALANCE_WORKER_SHARDS_THRESHOLD_IN_PERCENT = Config.lake_balance_tablets_threshold;
            com.staros.util.Config.SHARD_DEAD_REPLICA_EXPIRE_SECS = (int) Config.tablet_sched_be_down_tolerate_time_s;
            com.staros.util.Config.SCHEDULER_ENABLE_PACK_GROUP_SAMPLE = Config.lake_scheduler_enable_colocate_group_sample;
            com.staros.util.Config.SCHEDULER_PACK_GROUP_SAMPLE_THRESHOLD = Config.lake_scheduler_colocate_group_sample_threshold;
            com.staros.util.Config.SCHEDULER_PACK_GROUP_SAMPLE_SIZE = Config.lake_scheduler_colocate_group_sample_size;
            com.staros.util.Config.SCHEDULER_PACK_GROUP_SAMPLE_EMPTY_FALLBACK_PERCENT =
                    Config.lake_scheduler_colocate_group_sample_empty_fallback_percent;
            com.staros.util.Config.ENABLE_INCREMENTAL_SHARD_REPLICA_JOURNAL =
                    Config.lake_enable_incremental_shard_replica_journal;
            com.staros.util.Config.WORKER_DRAIN_ROUTE_AWAY_IMMEDIATELY = Config.starmgr_drain_route_away_immediately;
            int maxThreads = Config.starmgr_grpc_server_max_worker_threads;
            ThreadPoolManager.setScalingThreadPoolSize(grpcExecutor, grpcExecutorCoreThreads(maxThreads), maxThreads);
        });
        // set the following config, in order to provide a customized worker group definition
        // com.staros.util.Config.RESOURCE_MANAGER_WORKER_GROUP_SPEC_RESOURCE_FILE = "";

        // use external resource provisioner service to provision/release worker group resource.
        // Keep this empty if using builtin one for testing
        // com.staros.util.Config.RESOURCE_PROVISIONER_ADDRESS = "";

        // turn on the following config, in case to use starmgr for internal multi-cluster testing
        // com.staros.util.Config.ENABLE_BUILTIN_RESOURCE_PROVISIONER_FOR_TEST = true;

        // set the following config, in order to enable the builtin test resource provisioner dump its meta to disk
        // com.staros.util.Config.BUILTIN_PROVISION_SERVER_DATA_DIR = "./";

        // start rpc server
        starMgrServer = new StarManagerServer(journalSystem);
        starMgrServer.start(FrontendOptions.getLocalHostAddress(), com.staros.util.Config.STARMGR_RPC_PORT, grpcExecutor);
        if (com.staros.util.Config.STARMGR_RPC_PORT == 0) {
            // get the actual port
            com.staros.util.Config.STARMGR_RPC_PORT = starMgrServer.getServerPort();
            // update the configuration to reflect the real port
            Config.cloud_native_meta_port = com.staros.util.Config.STARMGR_RPC_PORT;
            LOG.info("star mgr rpc server bind port is set to {}.", com.staros.util.Config.STARMGR_RPC_PORT);
        }

        StarOSAgent starOsAgent = GlobalStateMgr.getCurrentState().getStarOSAgent();
        if (starOsAgent != null && !starOsAgent.init(starMgrServer)) {
            LOG.error("init star os agent failed.");
            System.exit(-1);
        }

        // load meta
        loadImage(imageDir);
    }

    // Threads the gRPC pool keeps while idle: enough for a CPU-bound burst of short calls, and at least one
    // so a call queued while the pool is at its maximum always has a thread to run it.
    private static int grpcExecutorCoreThreads(int maxThreads) {
        return Math.max(1, Math.min(ThreadPoolManager.cpuCores(), maxThreads));
    }

    @VisibleForTesting
    ThreadPoolExecutor getGrpcExecutor() {
        return grpcExecutor;
    }

    private void becomeLeader() {
        getStarMgr().becomeLeader();
    }

    public void startCheckpointController() {
        // start checkpoint thread after everything is ready
        checkpointController = new CheckpointController(
                "star_os_checkpoint_controller", getJournalSystem().getJournal(), IMAGE_SUBDIR);
        checkpointController.start();
    }

    /**
     * Symmetric counterpart to {@link #startCheckpointController()}. Fire-and-forget stop for leader
     * demotion: requests stop on the StarMgr-side CheckpointController without joining, so the single
     * state-change thread is not blocked. The controller's worker self-cleans in onStopped() and
     * deregisters on exit; the re-activation cleanliness gate verifies quiescence. The field is left
     * as-is because {@link #startCheckpointController()} unconditionally replaces it with a fresh
     * instance on re-election; the old one becomes garbage once its worker exits.
     */
    public void stopCheckpointController() {
        CheckpointController controller = checkpointController;
        if (controller != null) {
            controller.stopBestEffort();
        }
    }

    private void becomeFollower() {
        getStarMgr().becomeFollower();
    }

    public void startCheckpointWorker() {
        if (!checkpointWorkerStarted) {
            checkpointWorker = new StarMgrCheckpointWorker(getJournalSystem().getJournal());
            checkpointThreadId = checkpointWorker.getId();
            checkpointWorker.start();
            checkpointWorkerStarted = true;
            LOG.info("star mgr checkpoint worker thread started. thread id is {}.", checkpointThreadId);
        }
    }

    private void loadImage(String imageDir) throws IOException {
        Storage storage = new Storage(imageDir);
        File curFile = storage.getCurrentImageFile();
        if (!curFile.exists()) {
            // image.0 may not exist
            LOG.info("star mgr image does not exist in {}.", curFile.getAbsolutePath());
            return;
        }
        DataInputStream in = new DataInputStream(new BufferedInputStream(new FileInputStream(curFile)));
        try {
            getStarMgr().loadMeta(in);
        } finally {
            in.close();
        }
    }

    public void replayAndGenerateImage(String imageDir, long checkPointVersion) throws IOException {
        // 1. load base image
        loadImage(imageDir);

        // 2. replay incremental journal
        getJournalSystem().replayTo(checkPointVersion);
        if (getJournalSystem().getReplayId() != checkPointVersion) {
            throw new IOException(String.format("star mgr checkpoint version should be %d, actual replayed journal id is %d",
                    checkPointVersion, getJournalSystem().getReplayId()));
        }

        // 3. write new image
        // Write image.ckpt
        Storage storage = new Storage(imageDir);
        File imageFile = storage.getImageFile(getJournalSystem().getReplayId());
        File ckpt = new File(imageDir, Storage.IMAGE_NEW);
        if (!ckpt.exists()) {
            if (!ckpt.getParentFile().exists()) {
                LOG.info("create image dir for star mgr, {}.", ckpt.getParentFile().getAbsolutePath());
                if (!ckpt.getParentFile().mkdir()) {
                    String errorMessage = String.format("fail to create image dir %s for star mgr.",
                            ckpt.getAbsolutePath());
                    LOG.warn(errorMessage);
                    throw new IOException(errorMessage);
                }
            }
            if (!ckpt.createNewFile()) {
                LOG.warn("middle star mgr image {} already existed.", ckpt.getAbsolutePath());
            }
        }
        try (FileOutputStream fos = new FileOutputStream(ckpt);
                DataOutputStream dos = new DataOutputStream(fos)) {
            getStarMgr().dumpMeta(dos);
            dos.flush();
            fos.getChannel().force(true);
        }
        // Move image.ckpt to image.dataVersion
        LOG.info("move star mgr " + ckpt.getAbsolutePath() + " to " + imageFile.getAbsolutePath());
        if (!ckpt.renameTo(imageFile)) {
            if (!ckpt.delete()) {
                LOG.warn("rename failed, fail to delete middle star mgr image " + ckpt.getAbsolutePath() + ".");
            }
            throw new IOException(String.format("failed to remove file %s to %s",
                    ckpt.getAbsolutePath(), imageFile.getAbsolutePath()));
        }
    }

    public void visitMetrics(MetricVisitor visitor) {
        if (starMgrServer == null) {
            return;
        }
        PrometheusRegistryHelper.visitPrometheusRegistry(MetricsSystem.METRIC_REGISTRY, visitor);
    }

    public JournalObservable getStarMgrJournalObservable() {
        return starMgrJournalObservable;
    }

    public long getMaxJournalId() {
        return getJournalSystem().getJournal().getMaxJournalId();
    }

    public long getReplayId() {
        return getJournalSystem().getReplayId();
    }

    public CheckpointController getCheckpointController() {
        return checkpointController;
    }

    public CheckpointWorker getCheckpointWorker() {
        return checkpointWorker;
    }

    public void triggerNewImage() {
        journalSystem.getJournalWriter().setForceRollJournal();
    }
}
