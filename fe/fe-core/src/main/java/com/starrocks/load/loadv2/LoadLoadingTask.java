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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/load/loadv2/LoadLoadingTask.java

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

import com.starrocks.alter.reshard.presplit.PreSplitProfile;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.OlapTable;
import com.starrocks.common.Config;
import com.starrocks.common.LoadException;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.Status;
import com.starrocks.common.Version;
import com.starrocks.common.util.DebugUtil;
import com.starrocks.common.util.LogBuilder;
import com.starrocks.common.util.LogKey;
import com.starrocks.common.util.ProfileKeyDictionary;
import com.starrocks.common.util.ProfileManager;
import com.starrocks.common.util.RuntimeProfile;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.load.BrokerFileGroup;
import com.starrocks.load.FailMsg;
import com.starrocks.persist.OriginStatementInfo;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.DefaultCoordinator;
import com.starrocks.qe.QeProcessorImpl;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.scheduler.Coordinator;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.LoadPlanner;
import com.starrocks.sql.analyzer.AstToSQLBuilder;
import com.starrocks.sql.ast.BrokerDesc;
import com.starrocks.sql.ast.LoadStmt;
import com.starrocks.sql.common.AuditEncryptionChecker;
import com.starrocks.thrift.TBrokerFileStatus;
import com.starrocks.thrift.TLoadJobType;
import com.starrocks.thrift.TPartialUpdateMode;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.transaction.TabletCommitInfo;
import com.starrocks.transaction.TabletFailInfo;
import com.starrocks.warehouse.cngroup.ComputeResource;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.List;
import java.util.Map;

public class LoadLoadingTask extends LoadTask {
    private static final Logger LOG = LogManager.getLogger(LoadLoadingTask.class);

    /*
     * load id is used for plan.
     * It should be changed each time we retry this load plan
     */
    private TUniqueId loadId;
    private final Database db;
    private final OlapTable table;
    private final BrokerDesc brokerDesc;
    private final List<BrokerFileGroup> fileGroups;
    private final long jobDeadlineMs;
    private final long execMemLimit;
    private final boolean strictMode;
    private final long txnId;
    private final String timezone;
    private final long createTimestamp;
    private final boolean partialUpdate;
    // timeout of load job, in seconds
    private final long timeoutS;
    private final Map<String, String> sessionVariables;
    private final TLoadJobType loadJobType;
    private final String mergeConditionStr;
    private final TPartialUpdateMode partialUpdateMode;

    private final ConnectContext context;
    private final PreSplitProfile preSplitProfile;

    private LoadPlanner loadPlanner;
    private final OriginStatementInfo originStmt;
    private final LoadStmt loadStmt;
    private final List<List<TBrokerFileStatus>> fileStatusList;
    private final int fileNum;

    private final LoadJob.JSONOptions jsonOptions;
    private ComputeResource computeResource;

    private LoadLoadingTask(Builder builder) {
        super(builder.callback, TaskType.LOADING, builder.priority);
        this.db = builder.db;
        this.table = builder.table;
        this.brokerDesc = builder.brokerDesc;
        this.fileGroups = builder.fileGroups;
        this.jobDeadlineMs = builder.jobDeadlineMs;
        this.execMemLimit = builder.execMemLimit;
        this.strictMode = builder.strictMode;
        this.txnId = builder.txnId;
        this.timezone = builder.timezone;
        this.timeoutS = builder.timeoutS;
        this.createTimestamp = builder.createTimestamp;
        this.partialUpdate = builder.partialUpdate;
        this.mergeConditionStr = builder.mergeConditionStr;
        this.sessionVariables = builder.sessionVariables;
        this.context = builder.context;
        this.preSplitProfile = builder.preSplitProfile;
        this.loadJobType = builder.loadJobType;
        this.originStmt = builder.originStmt;
        this.loadStmt = builder.loadStmt;
        this.partialUpdateMode = builder.partialUpdateMode;
        this.failMsg = new FailMsg(FailMsg.CancelType.LOAD_RUN_FAIL);
        this.loadId = builder.loadId;
        this.fileStatusList = builder.fileStatusList;
        this.fileNum = builder.fileNum;
        this.jsonOptions = builder.jsonOptions;
        this.computeResource = builder.computeResource;
    }

    public void prepare() throws StarRocksException {
        try (var scope = context.bindScope()) {
            loadPlanner = new LoadPlanner(callback.getCallbackId(), loadId, txnId, db.getId(), table, strictMode,
                    timezone, timeoutS, createTimestamp, partialUpdate, context, sessionVariables, execMemLimit, execMemLimit,
                    brokerDesc, fileGroups, fileStatusList, fileNum, computeResource);
            loadPlanner.setPartialUpdateMode(partialUpdateMode);
            loadPlanner.setMergeConditionStr(mergeConditionStr);
            loadPlanner.setJsonOptions(jsonOptions);
            loadPlanner.plan();
        }
    }

    public TUniqueId getLoadId() {
        return loadId;
    }

    public OlapTable getTargetTable() {
        return table;
    }

    @Override
    protected void executeTask() throws Exception {
        executeOnce();
    }

    private Coordinator.Factory getCoordinatorFactory() {
        return new DefaultCoordinator.Factory();
    }

    public RuntimeProfile buildFinishedTopLevelProfile() {
        return buildTopLevelProfile(true);
    }

    public RuntimeProfile buildRunningTopLevelProfile() {
        return buildTopLevelProfile(false);
    }

    public RuntimeProfile buildTopLevelProfile(boolean isFinished) {
        RuntimeProfile profile = new RuntimeProfile("Load");
        RuntimeProfile summaryProfile = new RuntimeProfile("Summary");
        java.time.ZoneId profileZone = TimeUtils.getTimeZone().toZoneId();
        summaryProfile.addInfoString(ProfileManager.QUERY_ID, DebugUtil.printId(getLoadId()));
        summaryProfile.addInfoString(ProfileManager.START_TIME,
                TimeUtils.longToTimeStringWithTimeZone(createTimestamp, profileZone));

        long currentTimestamp = System.currentTimeMillis();
        long totalTimeMs = currentTimestamp - createTimestamp;
        summaryProfile.addInfoString(ProfileManager.END_TIME,
                TimeUtils.longToTimeStringWithTimeZone(currentTimestamp, profileZone));
        summaryProfile.addInfoString(ProfileManager.TOTAL_TIME, DebugUtil.getPrettyStringMs(totalTimeMs));

        summaryProfile.addInfoString(ProfileManager.QUERY_TYPE, "Load");
        summaryProfile.addInfoString(ProfileManager.QUERY_STATE, isFinished ? "Finished" : "Running");
        summaryProfile.addInfoString(ProfileKeyDictionary.STARROCKS_VERSION,
                String.format("%s-%s", Version.STARROCKS_VERSION, Version.STARROCKS_COMMIT_HASH));
        summaryProfile.addInfoString(ProfileManager.USER, context.getQualifiedUser());
        summaryProfile.addInfoString(ProfileManager.DEFAULT_DB, context.getDatabase());
        if (AuditEncryptionChecker.needEncrypt(loadStmt)) {
            summaryProfile.addInfoString(ProfileManager.SQL_STATEMENT,
                    AstToSQLBuilder.toSQLOrDefault(loadStmt, originStmt.originStmt));
        } else {
            summaryProfile.addInfoString(ProfileManager.SQL_STATEMENT, originStmt.originStmt);
        }
        summaryProfile.addInfoString("Timeout", DebugUtil.getPrettyStringMs(timeoutS * 1000));
        summaryProfile.addInfoString("Strict Mode", String.valueOf(strictMode));
        summaryProfile.addInfoString("Partial Update", String.valueOf(partialUpdate));
        summaryProfile.addInfoString(ProfileManager.WAREHOUSE_CNGROUP,
                GlobalStateMgr.getCurrentState().getWarehouseMgr().getWarehouseComputeResourceName(computeResource));

        SessionVariable variables = context.getSessionVariable();
        if (variables != null) {
            StringBuilder sb = new StringBuilder();
            sb.append("load_parallel_instance_num=").append(Config.load_parallel_instance_num).append(",");
            sb.append(SessionVariable.PARALLEL_FRAGMENT_EXEC_INSTANCE_NUM).append("=")
                    .append(variables.getParallelExecInstanceNum()).append(",");
            sb.append(SessionVariable.MAX_PARALLEL_SCAN_INSTANCE_NUM).append("=")
                    .append(variables.getMaxParallelScanInstanceNum()).append(",");
            sb.append(SessionVariable.PIPELINE_DOP).append("=").append(variables.getPipelineDop()).append(",");
            sb.append(SessionVariable.ENABLE_ADAPTIVE_SINK_DOP).append("=")
                    .append(variables.getEnableAdaptiveSinkDop())
                    .append(",");
            if (context.getResourceGroup() != null) {
                sb.append(SessionVariable.RESOURCE_GROUP).append("=")
                        .append(context.getResourceGroup().getName())
                        .append(",");
            }
            sb.deleteCharAt(sb.length() - 1);
            summaryProfile.addInfoString(ProfileManager.VARIABLES, sb.toString());

            summaryProfile.addInfoString(ProfileKeyDictionary.NON_DEFAULT_SESSION_VARIABLES,
                    variables.getNonDefaultVariablesJson());
        }

        profile.addChild(summaryProfile);
        if (preSplitProfile != null) {
            PreSplitProfile.appendTo(profile, preSplitProfile);
        } else {
            PreSplitProfile.appendTo(profile, context);
        }

        return profile;
    }

    private void executeOnce() throws Exception {
        context.setThreadLocalInfo();
        checkMeta();

        // New one query id,
        Coordinator curCoordinator;
        curCoordinator = getCoordinatorFactory().createBrokerLoadScheduler(loadPlanner);
        curCoordinator.setLoadJobType(loadJobType);
        curCoordinator.setExecPlan(loadPlanner.getExecPlan());
        curCoordinator.setTopProfileSupplier(this::buildRunningTopLevelProfile);

        long beginTimeInNanoSecond = TimeUtils.getStartTime();
        boolean started = false;
        try {
            QeProcessorImpl.INSTANCE.registerQuery(loadId, curCoordinator);
            // A retry or cancel of the job cancels the registered coordinators of the tasks it unregisters. A task
            // that it unregistered before this check would otherwise run unseen: it must not start.
            if (!callback.isTaskOfCurrentAttempt(signature)) {
                throw new LoadException("the loading task belongs to a previous attempt of load job "
                        + callback.getCallbackId());
            }
            started = true;
            actualExecute(curCoordinator);
        } finally {
            try {
                // A task rejected before it started has no execution profile to collect.
                if (started && (context.getSessionVariable().isEnableProfile()
                        || LoadErrorUtils.enableProfileAfterError(curCoordinator)
                        || ProfileManager.getInstance().hasProfile(DebugUtil.printId(loadId)))) {
                    RuntimeProfile profile = buildFinishedTopLevelProfile();

                    curCoordinator.getQueryProfile().getCounterTotalTime()
                            .setValue(TimeUtils.getEstimatedTime(beginTimeInNanoSecond));
                    curCoordinator.collectProfileSync();
                    profile.addChild(curCoordinator.buildQueryProfile(true));

                    StringBuilder builder = new StringBuilder();
                    profile.prettyPrint(builder, "");
                    String profileContent = ProfileManager.getInstance().pushProfile(
                            loadPlanner.getExecPlan().getProfilingPlan(), profile);
                    if (context.getQueryDetail() != null) {
                        context.getQueryDetail().setProfile(profileContent);
                    }
                }
            } finally {
                // Unregister even if collecting the profile fails, or the coordinator stays reachable from the
                // registry.
                QeProcessorImpl.INSTANCE.unregisterQuery(loadId);
            }
        }
    }

    private void actualExecute(Coordinator curCoordinator) throws Exception {
        int waitSecond = (int) (getLeftTimeMs() / 1000);
        if (waitSecond <= 0) {
            throw new LoadException("Load timeout. Increase the timeout and retry");
        }

        if (LOG.isDebugEnabled()) {
            LOG.debug(new LogBuilder(LogKey.LOAD_JOB, callback.getCallbackId())
                    .add("task_id", signature)
                    .add("query_id", DebugUtil.printId(curCoordinator.getQueryId()))
                    .add("msg", "begin to execute plan")
                    .build());
        }
        long writeBeginTime = System.currentTimeMillis();
        curCoordinator.exec();
        if (curCoordinator.join(waitSecond)) {
            Status status = curCoordinator.getExecStatus();
            if (status.ok()) {
                attachment = new BrokerLoadingTaskAttachment(signature,
                        curCoordinator.getLoadCounters(),
                        curCoordinator.getTrackingUrl(),
                        TabletCommitInfo.fromThrift(curCoordinator.getCommitInfos()),
                        TabletFailInfo.fromThrift(curCoordinator.getFailInfos()),
                        curCoordinator.getRejectedRecordPaths(),
                        System.currentTimeMillis() - writeBeginTime);
            } else {
                attachment = new BrokerLoadingTaskAttachment(signature,
                        TabletFailInfo.fromThrift(curCoordinator.getFailInfos()));
                throw new LoadException(status.getErrorMsg());
            }
        } else {
            throw new LoadException("coordinator could not finished before job timeout");
        }
    }

    private long getLeftTimeMs() {
        return jobDeadlineMs - System.currentTimeMillis();
    }

    private void checkMeta() throws LoadException {
        Database database = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(db.getId());
        if (database == null) {
            throw new LoadException(String.format("db: %s-%d has been dropped", db.getFullName(), db.getId()));
        }

        if (GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(database.getId(), table.getId()) == null) {
            throw new LoadException(String.format("table: %s-%d has been dropped from db: %s-%d",
                    table.getName(), table.getId(), db.getFullName(), db.getId()));
        }
    }

    public static class Builder {
        private TUniqueId loadId;
        private Database db;
        private OlapTable table;
        private BrokerDesc brokerDesc;
        private List<BrokerFileGroup> fileGroups;
        private long jobDeadlineMs;
        private long execMemLimit;
        private boolean strictMode;
        private long txnId;
        private String timezone;
        private long createTimestamp;
        private boolean partialUpdate;
        private long timeoutS;
        private Map<String, String> sessionVariables;
        private TLoadJobType loadJobType;
        private String mergeConditionStr;
        private TPartialUpdateMode partialUpdateMode;
        private ConnectContext context;
        private PreSplitProfile preSplitProfile;
        private OriginStatementInfo originStmt;
        private LoadStmt loadStmt;
        private List<List<TBrokerFileStatus>> fileStatusList;
        private int fileNum = 0;
        private LoadTaskCallback callback;
        private int priority;
        private ComputeResource computeResource;

        private LoadJob.JSONOptions jsonOptions = new LoadJob.JSONOptions();

        public Builder setCallback(LoadTaskCallback callback) {
            this.callback = callback;
            return this;
        }

        public Builder setPriority(int priority) {
            this.priority = priority;
            return this;
        }

        public Builder setLoadId(TUniqueId loadId) {
            this.loadId = loadId;
            return this;
        }

        public Builder setDb(Database db) {
            this.db = db;
            return this;
        }

        public Builder setTable(OlapTable table) {
            this.table = table;
            return this;
        }

        public Builder setBrokerDesc(BrokerDesc brokerDesc) {
            this.brokerDesc = brokerDesc;
            return this;
        }

        public Builder setFileGroups(List<BrokerFileGroup> fileGroups) {
            this.fileGroups = fileGroups;
            return this;
        }

        public Builder setJobDeadlineMs(long jobDeadlineMs) {
            this.jobDeadlineMs = jobDeadlineMs;
            return this;
        }

        public Builder setExecMemLimit(long execMemLimit) {
            this.execMemLimit = execMemLimit;
            return this;
        }

        public Builder setStrictMode(boolean strictMode) {
            this.strictMode = strictMode;
            return this;
        }

        public Builder setTxnId(long txnId) {
            this.txnId = txnId;
            return this;
        }

        public Builder setTimezone(String timezone) {
            this.timezone = timezone;
            return this;
        }

        public Builder setCreateTimestamp(long createTimestamp) {
            this.createTimestamp = createTimestamp;
            return this;
        }

        public Builder setPartialUpdate(boolean partialUpdate) {
            this.partialUpdate = partialUpdate;
            return this;
        }

        public Builder setTimeoutS(long timeoutS) {
            this.timeoutS = timeoutS;
            return this;
        }

        public Builder setSessionVariables(Map<String, String> sessionVariables) {
            this.sessionVariables = sessionVariables;
            return this;
        }

        public Builder setLoadJobType(TLoadJobType loadJobType) {
            this.loadJobType = loadJobType;
            return this;
        }

        public Builder setMergeConditionStr(String mergeConditionStr) {
            this.mergeConditionStr = mergeConditionStr;
            return this;
        }

        public Builder setPartialUpdateMode(TPartialUpdateMode partialUpdateMode) {
            this.partialUpdateMode = partialUpdateMode;
            return this;
        }

        public Builder setContext(ConnectContext context) {
            this.context = context;
            return this;
        }

        public Builder setPreSplitProfile(PreSplitProfile preSplitProfile) {
            this.preSplitProfile = preSplitProfile;
            return this;
        }

        public Builder setOriginStmt(OriginStatementInfo originStmt) {
            this.originStmt = originStmt;
            return this;
        }

        public Builder setLoadStmt(LoadStmt loadStmt) {
            this.loadStmt = loadStmt;
            return this;
        }

        public Builder setFileStatusList(List<List<TBrokerFileStatus>> fileStatusList) {
            this.fileStatusList = fileStatusList;
            return this;
        }

        public Builder setFileNum(int fileNum) {
            this.fileNum = fileNum;
            return this;
        }

        public Builder setJSONOptions(LoadJob.JSONOptions options) {
            this.jsonOptions = options;
            return this;
        }

        public Builder setComputeResource(ComputeResource computeResource) {
            this.computeResource = computeResource;
            return this;
        }

        public LoadLoadingTask build() {
            return new LoadLoadingTask(this);
        }
    }
}
