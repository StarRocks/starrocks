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

package com.starrocks.scheduler.persist;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.gson.annotations.SerializedName;
import com.starrocks.authentication.UserIdentityUtils;
import com.starrocks.catalog.UserIdentity;
import com.starrocks.cluster.ClusterNamespace;
import com.starrocks.common.Config;
import com.starrocks.common.io.Writable;
import com.starrocks.common.util.PropertyAnalyzer;
import com.starrocks.persist.gson.GsonPostProcessable;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.persist.image.ProtoEnums;
import com.starrocks.persist.image.ProtoMaps;
import com.starrocks.persist.proto.TaskCorePB;
import com.starrocks.persist.proto.TaskRunStatePB;
import com.starrocks.persist.proto.TaskRunStatusPB;
import com.starrocks.scheduler.Constants;
import com.starrocks.scheduler.TaskRun;
import com.starrocks.server.WarehouseManager;
import com.starrocks.thrift.TGetTasksParams;
import com.starrocks.thrift.TResultBatch;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.apache.commons.collections.MapUtils;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.ListUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class TaskRunStatus implements Writable, GsonPostProcessable {
    private static final Logger LOG = LogManager.getLogger(TaskRun.class);

    // Sort task run status by create time in descending order
    public static final Comparator<TaskRunStatus> COMPARATOR_BY_CREATE_TIME_DESC =
            Comparator.comparingLong(TaskRunStatus::getCreateTime).reversed();

    // A refresh may contain a batch of task runs, startTaskRunId is to mark the unique id of the batch task run status.
    // You can use the startTaskRunId to find the batch of task runs.
    @SerializedName("startTaskRunId")
    private String startTaskRunId;

    @SerializedName("taskRunId")
    private String taskRunId;

    @SerializedName("queryId")
    private String queryId;

    @SerializedName("taskId")
    private long taskId;

    @SerializedName("taskName")
    private String taskName;

    // task run submit/created time
    @SerializedName("createTime")
    private long createTime;

    @SerializedName("catalogName")
    private String catalogName;

    @SerializedName("dbName")
    private String dbName;

    @Deprecated
    @SerializedName("definition")
    private String definition;

    @SerializedName("postRun")
    private String postRun;

    @SerializedName("user")
    @Deprecated
    private String user;

    @SerializedName("userIdentity")
    private UserIdentity userIdentity;

    // Who triggered this run: the session user for a manual submit, "system" for scheduled/event-triggered
    // runs; batch follow-up runs inherit the leader's value. Feeds refresh_jobs.SUBMIT_USER.
    @SerializedName("submitUser")
    private String submitUser;

    @SerializedName("expireTime")
    private long expireTime;

    // the larger the value, the higher the priority, the default value is 0
    @SerializedName("priority")
    private int priority = Constants.TaskRunPriority.LOWEST.value();

    @SerializedName("mergeRedundant")
    private boolean mergeRedundant = false;

    // Runs persisted before this field existed have no recorded source and default to UNKNOWN (not a misleading CTAS).
    @SerializedName("source")
    private Constants.TaskSource source = Constants.TaskSource.UNKNOWN;

    //////////// Variables should be volatile which can be visited by multi threads ///////////

    @SerializedName("errorCode")
    private volatile int errorCode;

    @SerializedName("errorMessage")
    private volatile String errorMessage;

    // task run success/fail time which this task run is finished
    // NOTE: finishTime - createTime =
    //          pending time in task queue  + process task time + other time
    @SerializedName("finishTime")
    private volatile long finishTime;

    // task run starts to process time
    // NOTE: finishTime - processStartTime = process task run time(exclude pending time)
    @SerializedName("processStartTime")
    private volatile long processStartTime = 0;

    @SerializedName("state")
    private volatile Constants.TaskRunState state = Constants.TaskRunState.PENDING;

    @SerializedName("progress")
    private volatile int progress;

    @SerializedName("mvExtraMessage")
    private volatile MVTaskRunExtraMessage mvTaskRunExtraMessage = new MVTaskRunExtraMessage();

    @SerializedName("dataCacheSelectExtraMessage")
    private volatile String dataCacheSelectExtraMessage;

    @SerializedName("properties")
    private volatile Map<String, String> properties;

    public TaskRunStatus() {
    }

    public String getStartTaskRunId() {
        // NOTE: startTaskRunId may not be set since it's initialized in TaskRun#executeTaskRun
        // But properties must contain START_TASK_RUN_ID first.
        if (properties != null && properties.containsKey(TaskRun.START_TASK_RUN_ID)) {
            return properties.get(TaskRun.START_TASK_RUN_ID);
        }
        return startTaskRunId;
    }

    public void setStartTaskRunId(String startTaskRunId) {
        this.startTaskRunId = startTaskRunId;
    }

    public String getTaskRunId() {
        return taskRunId;
    }

    public void setTaskRunId(String taskRunId) {
        this.taskRunId = taskRunId;
    }

    public String getQueryId() {
        return queryId;
    }

    public void setQueryId(String queryId) {
        this.queryId = queryId;
    }

    public long getTaskId() {
        return taskId;
    }

    public void setTaskId(long taskId) {
        this.taskId = taskId;
    }

    public String getTaskName() {
        return taskName;
    }

    public void setTaskName(String taskName) {
        this.taskName = taskName;
    }

    public long getCreateTime() {
        return createTime;
    }

    public void setCreateTime(long createTime) {
        this.createTime = createTime;
    }

    public long getFinishTime() {
        return finishTime;
    }

    public void setFinishTime(long finishTime) {
        this.finishTime = finishTime;
    }

    public Constants.TaskRunState getState() {
        return state;
    }

    public void setState(Constants.TaskRunState state) {
        this.state = state;
    }

    public int getProgress() {
        return progress;
    }

    public void setProgress(int progress) {
        this.progress = progress;
    }

    public String getCatalogName() {
        return catalogName;
    }

    public void setCatalogName(String catalogName) {
        this.catalogName = catalogName;
    }

    public String getWarehouseName() {
        if (properties != null) {
            return properties.getOrDefault(PropertyAnalyzer.PROPERTIES_WAREHOUSE,
                    WarehouseManager.DEFAULT_WAREHOUSE_NAME);
        } else {
            return WarehouseManager.DEFAULT_WAREHOUSE_NAME;
        }
    }

    public String getDbName() {
        return dbName;
    }

    public void setDbName(String dbName) {
        this.dbName = dbName;
    }

    @Override
    public void gsonPostProcess() throws IOException {
        // Images, edit logs and task_run_history rows written by older versions carry the default_cluster prefix.
        dbName = ClusterNamespace.getNameFromFullName(dbName);
    }

    public String getUser() {
        return user;
    }

    public void setUser(String user) {
        this.user = user;
    }

    public UserIdentity getUserIdentity() {
        return userIdentity;
    }

    public void setUserIdentity(UserIdentity userIdentity) {
        this.userIdentity = userIdentity;
    }

    public String getSubmitUser() {
        return submitUser;
    }

    public void setSubmitUser(String submitUser) {
        this.submitUser = submitUser;
    }

    public String getPostRun() {
        return postRun;
    }

    public void setPostRun(String postRun) {
        this.postRun = postRun;
    }

    public int getErrorCode() {
        return errorCode;
    }

    public void setErrorCode(int errorCode) {
        this.errorCode = errorCode;
    }

    public String getErrorMessage() {
        return errorMessage;
    }

    public void setErrorMessage(String errorMessage) {
        this.errorMessage = errorMessage;
    }

    public long getExpireTime() {
        return expireTime;
    }

    public void setExpireTime(long expireTime) {
        this.expireTime = expireTime;
    }

    public int getPriority() {
        return priority;
    }

    public void setPriority(int priority) {
        this.priority = priority;
    }

    public boolean isMergeRedundant() {
        return mergeRedundant;
    }

    public void setMergeRedundant(boolean mergeRedundant) {
        this.mergeRedundant = mergeRedundant;
    }

    public Constants.TaskSource getSource() {
        return source;
    }

    public void setSource(Constants.TaskSource source) {
        this.source = source;
    }

    public MVTaskRunExtraMessage getMvTaskRunExtraMessage() {
        return mvTaskRunExtraMessage;
    }

    public void setMvTaskRunExtraMessage(MVTaskRunExtraMessage mvTaskRunExtraMessage) {
        this.mvTaskRunExtraMessage = mvTaskRunExtraMessage;
    }

    public String getExtraMessage() {
        if (source == Constants.TaskSource.MV) {
            return GsonUtils.GSON.toJson(mvTaskRunExtraMessage);
        } else if (source == Constants.TaskSource.DATACACHE_SELECT) {
            return dataCacheSelectExtraMessage;
        } else {
            return "";
        }
    }
    public void setExtraMessage(String extraMessage) {
        if (extraMessage == null) {
            return;
        }

        if (source == Constants.TaskSource.MV) {
            this.mvTaskRunExtraMessage =
                    GsonUtils.GSON.fromJson(extraMessage, MVTaskRunExtraMessage.class);
        } else if (source == Constants.TaskSource.DATACACHE_SELECT) {
            this.dataCacheSelectExtraMessage = extraMessage;
        } else {
            // do nothing
        }
    }

    public long getProcessStartTime() {
        return processStartTime;
    }

    public void setProcessStartTime(long processStartTime) {
        this.processStartTime = processStartTime;
        // update process start time in mvTaskRunExtraMessage to display in the web page
        if (mvTaskRunExtraMessage != null) {
            mvTaskRunExtraMessage.setProcessStartTime(processStartTime);
        }
    }

    public Map<String, String> getProperties() {
        return properties;
    }

    public String getPropertiesJson() {
        if (MapUtils.isEmpty(properties)) {
            return null;
        }
        return GsonUtils.GSON.toJson(properties);
    }

    public void setProperties(Map<String, String> properties) {
        this.properties = properties;
    }

    public Constants.TaskRunState getLastRefreshState() {
        if (!source.isMVTask()) {
            return state;
        }

        if (isRefreshFinished()) {
            Preconditions.checkArgument(state.isFinishState(), String.format("state %s must be finish state", state));
            return state;
        } else {
            if (state.equals(Constants.TaskRunState.SUCCESS)) {
                return Constants.TaskRunState.RUNNING;
            }
            String startTaskRunId = getStartTaskRunId();
            if (startTaskRunId != null && startTaskRunId.equals(taskRunId)) {
                // if startTaskRunId equals taskRunId, it means this is the first task run in the batch
                // so we return the current state
                return state;
            } else {
                // if startTaskRunId is not equals taskRunId, it means this is a sub task run in the batch
                // so we return RUNNING state
                return processStartTime == 0 ? state : Constants.TaskRunState.RUNNING;
            }
        }
    }

    @VisibleForTesting
    public boolean isRefreshFinished() {
        if (!state.isFinishState()) {
            return false;
        } else {
            if (!state.equals(Constants.TaskRunState.SUCCESS)) {
                return true;
            }
            // if state is success, we should check if the mvTaskRunExtraMessage is empty (a run rehydrated from
            // archived history can have a null extra message, which means no pending partitions, i.e. finished)
            return mvTaskRunExtraMessage == null
                    || (Strings.isNullOrEmpty(mvTaskRunExtraMessage.getNextPartitionEnd()) &&
                    Strings.isNullOrEmpty(mvTaskRunExtraMessage.getNextPartitionStart()) &&
                    Strings.isNullOrEmpty(mvTaskRunExtraMessage.getNextPartitionValues()));
        }
    }

    public boolean matchByTaskName(String dbName, Set<String> taskNames) {
        if (dbName != null && !dbName.equals(getDbName())) {
            return false;
        }
        if (CollectionUtils.isNotEmpty(taskNames) && !taskNames.contains(getTaskName())) {
            return false;
        }
        return true;
    }

    public boolean match(TGetTasksParams params) {
        if (params == null) {
            return true;
        }
        String dbName = params.db;
        if (dbName != null && !dbName.equals(getDbName())) {
            return false;
        }
        String taskName = params.task_name;
        if (taskName != null && !taskName.equalsIgnoreCase(getTaskName())) {
            return false;
        }
        String queryId = params.query_id;
        if (queryId != null && !queryId.equalsIgnoreCase(getQueryId())) {
            return false;
        }
        String state = params.state;
        if (state != null && !state.equalsIgnoreCase(getState().name())) {
            return false;
        }
        return true;
    }

    public String getDefinition() {
        return definition;
    }

    public void setDefinition(String definition) {
        this.definition = definition;
    }

    @Override
    public String toString() {
        return "TaskRunStatus{" +
                "queryId='" + queryId + '\'' +
                ", taskName='" + taskName + '\'' +
                ", taskRunId='" + taskRunId + '\'' +
                ", startTaskRunId='" + startTaskRunId + '\'' +
                ", createTime=" + createTime +
                ", finishTime=" + finishTime +
                ", processStartTime=" + processStartTime +
                ", state=" + state +
                ", progress=" + progress + "%" +
                ", dbName='" + getDbName() + '\'' +
                ", definition='" + definition + '\'' +
                ", postRun='" + postRun + '\'' +
                ", user='" + user + '\'' +
                ", errorCode=" + errorCode +
                ", errorMessage='" + errorMessage + '\'' +
                ", expireTime=" + expireTime +
                ", priority=" + priority +
                ", mergeRedundant=" + mergeRedundant +
                ", extraMessage=" + getExtraMessage() +
                '}';
    }

    public String toJSON() {
        return GsonUtils.GSON.toJson(this);
    }

    public static TaskRunStatus fromJson(String json) {
        return GsonUtils.GSON.fromJson(json, TaskRunStatus.class);
    }

    /**
     * Only used for deserialization of ResultBatch
     */
    public static class TaskRunStatusJSONRecord {
        /**
         * Only one item in the array, like:
         * { data: [ {TaskRunStatus} ] }
         */
        @SerializedName("data")
        public List<TaskRunStatus> data;

        public static TaskRunStatusJSONRecord fromJson(String json) {
            return GsonUtils.GSON.fromJson(json, TaskRunStatusJSONRecord.class);
        }
    }

    public static List<TaskRunStatus> fromResultBatch(List<TResultBatch> batches) {
        List<TaskRunStatus> res = new ArrayList<>();
        for (TResultBatch batch : ListUtils.emptyIfNull(batches)) {
            for (ByteBuffer buffer : batch.getRows()) {
                String jsonString = "";
                try {
                    ByteBuf copied = Unpooled.copiedBuffer(buffer);
                    jsonString = copied.toString(Charset.defaultCharset());
                    res.addAll(ListUtils.emptyIfNull(TaskRunStatusJSONRecord.fromJson(jsonString).data));
                } catch (Exception e) {
                    // If the task run history is corrupted, we can use `ignore_task_run_history_replay_error` config to ignore
                    // it and continue to process the next one.
                    if (!Config.ignore_task_run_history_replay_error) {
                        LOG.warn("Failed to deserialize TaskRunStatus from json， please delete it from " +
                                "_statistics_.task_run_history table: {}", jsonString, e);
                        throw new RuntimeException("Failed to deserialize TaskRunStatus from json， please delete it from " +
                                "_statistics_.task_run_history table: " + jsonString, e);
                    }
                }
            }
        }
        return res;
    }

    public TaskRunStatusPB toProto() {
        TaskRunStatusPB.Builder builder = TaskRunStatusPB.newBuilder();
        if (startTaskRunId != null) {
            builder.setStartTaskRunId(startTaskRunId);
        }
        if (taskRunId != null) {
            builder.setTaskRunId(taskRunId);
        }
        if (queryId != null) {
            builder.setQueryId(queryId);
        }
        builder.setTaskId(taskId);
        if (taskName != null) {
            builder.setTaskName(taskName);
        }
        builder.setCreateTime(createTime);
        if (catalogName != null) {
            builder.setCatalogName(catalogName);
        }
        if (dbName != null) {
            builder.setDbName(dbName);
        }
        if (definition != null) {
            builder.setDefinition(definition);
        }
        if (postRun != null) {
            builder.setPostRun(postRun);
        }
        if (user != null) {
            builder.setUser(user);
        }
        if (userIdentity != null) {
            builder.setUserIdentity(UserIdentityUtils.toProto(userIdentity));
        }
        if (submitUser != null) {
            builder.setSubmitUser(submitUser);
        }
        builder.setExpireTime(expireTime);
        builder.setPriority(priority);
        builder.setMergeRedundant(mergeRedundant);
        if (source != null) {
            builder.setSource(ProtoEnums.toProto(source, TaskCorePB.Source.class, "SOURCE_"));
        }
        builder.setErrorCode(errorCode);
        if (errorMessage != null) {
            builder.setErrorMessage(errorMessage);
        }
        builder.setFinishTime(finishTime);
        builder.setProcessStartTime(processStartTime);
        if (state != null) {
            builder.setState(ProtoEnums.toProto(state, TaskRunStatePB.class, "TASK_RUN_STATE_"));
        }
        builder.setProgress(progress);
        if (mvTaskRunExtraMessage != null) {
            builder.setMvTaskRunExtraMessage(mvTaskRunExtraMessage.toProto());
        }
        if (dataCacheSelectExtraMessage != null) {
            builder.setDataCacheSelectExtraMessage(dataCacheSelectExtraMessage);
        }
        if (properties != null) {
            builder.setProperties(ProtoMaps.toStringMapProto(properties));
        }
        return builder.build();
    }

    public static TaskRunStatus fromProto(TaskRunStatusPB pb) {
        TaskRunStatus result = new TaskRunStatus();
        if (pb.hasStartTaskRunId()) {
            result.startTaskRunId = pb.getStartTaskRunId();
        }
        if (pb.hasTaskRunId()) {
            result.taskRunId = pb.getTaskRunId();
        }
        if (pb.hasQueryId()) {
            result.queryId = pb.getQueryId();
        }
        result.taskId = pb.getTaskId();
        if (pb.hasTaskName()) {
            result.taskName = pb.getTaskName();
        }
        if (pb.hasCreateTime()) {
            result.createTime = pb.getCreateTime();
        }
        if (pb.hasCatalogName()) {
            result.catalogName = pb.getCatalogName();
        }
        if (pb.hasDbName()) {
            result.dbName = pb.getDbName();
        }
        if (pb.hasDefinition()) {
            result.definition = pb.getDefinition();
        }
        if (pb.hasPostRun()) {
            result.postRun = pb.getPostRun();
        }
        if (pb.hasUser()) {
            result.user = pb.getUser();
        }
        if (pb.hasUserIdentity()) {
            result.userIdentity = UserIdentityUtils.fromProto(pb.getUserIdentity());
        }
        if (pb.hasSubmitUser()) {
            result.submitUser = pb.getSubmitUser();
        }
        if (pb.hasExpireTime()) {
            result.expireTime = pb.getExpireTime();
        }
        if (pb.hasPriority()) {
            result.priority = pb.getPriority();
        }
        if (pb.hasMergeRedundant()) {
            result.mergeRedundant = pb.getMergeRedundant();
        }
        if (pb.hasSource()) {
            result.source = ProtoEnums.fromProto(pb.getSource(), pb.getSourceValue(),
                    Constants.TaskSource.class, "SOURCE_", Constants.TaskSource.UNKNOWN);
        }
        if (pb.hasErrorCode()) {
            result.errorCode = pb.getErrorCode();
        }
        if (pb.hasErrorMessage()) {
            result.errorMessage = pb.getErrorMessage();
        }
        if (pb.hasFinishTime()) {
            result.finishTime = pb.getFinishTime();
        }
        if (pb.hasProcessStartTime()) {
            result.processStartTime = pb.getProcessStartTime();
        }
        if (pb.hasState()) {
            result.state = ProtoEnums.fromProto(pb.getState(), pb.getStateValue(),
                    Constants.TaskRunState.class, "TASK_RUN_STATE_", Constants.TaskRunState.FAILED);
        }
        if (pb.hasProgress()) {
            result.progress = pb.getProgress();
        }
        if (pb.hasMvTaskRunExtraMessage()) {
            result.mvTaskRunExtraMessage = MVTaskRunExtraMessage.fromProto(pb.getMvTaskRunExtraMessage());
        }
        if (pb.hasDataCacheSelectExtraMessage()) {
            result.dataCacheSelectExtraMessage = pb.getDataCacheSelectExtraMessage();
        }
        if (pb.hasProperties()) {
            result.properties = new HashMap<>(pb.getProperties().getValuesMap());
        }
        result.dbName = ClusterNamespace.getNameFromFullName(result.dbName);
        return result;
    }
}