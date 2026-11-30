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

package com.starrocks.load.pipe;

import com.google.common.base.Preconditions;
import com.google.gson.Gson;
import com.google.gson.annotations.SerializedName;
import com.starrocks.catalog.TableName;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.CloseableLock;
import com.starrocks.common.Config;
import com.starrocks.common.Pair;
import com.starrocks.common.util.DateUtils;
import com.starrocks.common.util.ParseUtil;
import com.starrocks.common.util.PropertyAnalyzer;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.persist.AlterPipeLog;
import com.starrocks.persist.gson.GsonPostProcessable;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.analyzer.PipeAnalyzer;
import com.starrocks.sql.ast.pipe.CreatePipeStmt;
import com.starrocks.sql.ast.pipe.PipeName;
import org.apache.commons.collections.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Pipe: continuously load and unload data
 */
public class Pipe implements GsonPostProcessable {

    private static final Logger LOG = LogManager.getLogger(Pipe.class);

    public static final int MAX_POLL_INTERVAL = 3600; // 1 hour
    public static final long DEFAULT_BATCH_SIZE = 1 << 30; // 1 GB
    public static final long DEFAULT_BATCH_FILES = 256;
    // How many times a failed task is retried before it gives up and marks its files as ERROR. The
    // pipe itself stops on Config.pipe_max_consecutive_failed_task_executions failures in a row.
    public static final int FAILED_TASK_THRESHOLD = 5;

    private static final String TASK_PROPERTY_PREFIX = "task.";

    @SerializedName(value = "name")
    private final String name;
    @SerializedName(value = "id")
    private final PipeId id;
    @SerializedName(value = "type")
    private final Type type;
    @SerializedName(value = "state")
    private State state;
    @SerializedName(value = "originSql")
    private String originSql;
    @SerializedName(value = "filePipeSource")
    private FilePipeSource pipeSource;
    @SerializedName(value = "targetTable")
    private TableName targetTable;
    @SerializedName(value = "properties")
    private Map<String, String> properties;
    @SerializedName(value = "createdTime")
    private long createdTime;
    @SerializedName(value = "load_status")
    private LoadStatus loadStatus = new LoadStatus();
    @SerializedName(value = "task_execution_variables")
    private Map<String, String> taskExecutionVariables;

    private ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
    private ErrorInfo lastErrorInfo = new ErrorInfo();
    private int pollIntervalSecond = Config.pipe_default_poll_interval_s;
    // The loading loop of a file pipe; null for other types.
    private transient FilePipeRunner fileRunner;

    protected Pipe(PipeId id, String name, TableName targetTable, FilePipeSource sourceTable, String originSql) {
        this.name = Preconditions.checkNotNull(name);
        this.id = Preconditions.checkNotNull(id);
        this.targetTable = Preconditions.checkNotNull(targetTable);
        this.type = Type.FILE;
        this.state = State.RUNNING;
        this.pipeSource = sourceTable;
        this.originSql = originSql;
        this.createdTime = TimeUtils.getEpochSeconds();
        this.properties = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        this.taskExecutionVariables = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        this.fileRunner = new FilePipeRunner(this);
    }

    public static Pipe fromStatement(long id, CreatePipeStmt stmt) {
        PipeName pipeName = stmt.getPipeName();
        long dbId = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(pipeName.getDbName()).getId();
        PipeId pipeId = new PipeId(dbId, id);
        com.starrocks.catalog.TableName targetTableName = 
                com.starrocks.catalog.TableName.fromTableRef(stmt.getTargetTableRef());
        if (targetTableName == null) {
            throw new IllegalArgumentException("Target table reference cannot be null when creating a pipe");
        }
        Pipe res = new Pipe(pipeId, pipeName.getPipeName(), targetTableName, stmt.getDataSource(),
                stmt.getInsertSql());
        stmt.getDataSource().initPipeId(pipeId);
        res.fileRunner.markRecovered();
        res.processProperties(stmt.getProperties());
        return res;
    }

    public void alterProperties(Map<String, String> properties) {
        try (CloseableLock l = takeWriteLock()) {
            validateProperties(properties);
            AlterPipeLog alterPipeLog = new AlterPipeLog(id);
            alterPipeLog.setChangeProps(properties);
            GlobalStateMgr.getCurrentState().getEditLog().logAlterPipe(alterPipeLog, wal -> {
                processProperties(properties);
            });
        }
    }

    private void validateProperties(Map<String, String> properties) {
        for (Map.Entry<String, String> entry : properties.entrySet()) {
            String key = entry.getKey().toLowerCase();
            String value = entry.getValue();
            switch (key) {
                case PipeAnalyzer.PROPERTY_POLL_INTERVAL, PipeAnalyzer.PROPERTY_BATCH_FILES: {
                    Integer.parseInt(value);
                    break;
                }
                case PipeAnalyzer.PROPERTY_AUTO_INGEST: {
                    ParseUtil.parseBooleanValue(value, PipeAnalyzer.PROPERTY_AUTO_INGEST);
                    break;
                }
                case PipeAnalyzer.PROPERTY_BATCH_SIZE: {
                    ParseUtil.parseDataVolumeStr(value);
                    break;
                }
                case PropertyAnalyzer.PROPERTIES_WAREHOUSE: {
                    // warehouse property is validated in PipeAnalyzer.analyzeWarehouseProperty
                    // Just check that value is not empty
                    if (StringUtils.isEmpty(value)) {
                        throw new IllegalArgumentException("warehouse property cannot be empty");
                    }
                    break;
                }
                default: {
                    // task execution variables
                    if (!key.startsWith(TASK_PROPERTY_PREFIX)) {
                        throw new IllegalArgumentException("unsupported property: " + entry.getKey());
                    }
                }
            }
        }
    }

    private enum BatchSizeOnOverflow {
        // CREATE and ALTER statements. PipeAnalyzer and validateProperties already reject overflow.
        REJECT,
        // Image load. The numeric batch size was deserialized with the pipe.
        KEEP_DESERIALIZED,
        // OP_ALTER_PIPE replay. The log has only the raw string, so apply the wrapped product
        // an older FE stored instead of leaving the pre-alter batch size.
        LEGACY_WRAP
    }

    public void processProperties(Map<String, String> properties) {
        applyProperties(properties, BatchSizeOnOverflow.REJECT);
    }

    void restorePersistedProperties(Map<String, String> properties) {
        applyProperties(properties, BatchSizeOnOverflow.KEEP_DESERIALIZED);
    }

    void replayAlterProperties(Map<String, String> properties) {
        applyProperties(properties, BatchSizeOnOverflow.LEGACY_WRAP);
    }

    private void applyProperties(Map<String, String> properties, BatchSizeOnOverflow batchSizeOnOverflow) {
        for (Map.Entry<String, String> entry : properties.entrySet()) {
            String key = entry.getKey().toLowerCase();
            String value = entry.getValue();
            switch (key) {
                case PipeAnalyzer.PROPERTY_POLL_INTERVAL: {
                    this.pollIntervalSecond = Integer.parseInt(value);
                    break;
                }
                case PipeAnalyzer.PROPERTY_AUTO_INGEST: {
                    pipeSource.setAutoIngest(ParseUtil.parseBooleanValue(value, PipeAnalyzer.PROPERTY_AUTO_INGEST));
                    break;
                }
                case PipeAnalyzer.PROPERTY_BATCH_SIZE: {
                    applyBatchSize(value, batchSizeOnOverflow);
                    break;
                }
                case PipeAnalyzer.PROPERTY_BATCH_FILES: {
                    pipeSource.setBatchFiles(Integer.parseInt(value));
                    break;
                }
                case PropertyAnalyzer.PROPERTIES_WAREHOUSE: {
                    // put the warehouse into variables, and it would be processed by TaskRun
                    this.taskExecutionVariables.put(key, value);
                    break;
                }
                default: {
                    // task execution variables
                    if (key.startsWith(TASK_PROPERTY_PREFIX)) {
                        String taskVariable = StringUtils.removeStart(key, TASK_PROPERTY_PREFIX);
                        this.taskExecutionVariables.put(taskVariable, value);
                    } else {
                        throw new IllegalArgumentException("unsupported property: " + entry.getKey());
                    }
                }
            }
            if (this.properties != properties) {
                this.properties.put(key, value);
            }
        }
    }

    private void applyBatchSize(String value, BatchSizeOnOverflow batchSizeOnOverflow) {
        if (batchSizeOnOverflow == BatchSizeOnOverflow.LEGACY_WRAP) {
            long wrapped = ParseUtil.parseDataVolumeStrWithWrap(value);
            if (overflows(value)) {
                LOG.warn("pipe {} replays batch_size '{}' as wrapped value {}", name, value, wrapped);
            }
            pipeSource.setBatchSize(wrapped);
            return;
        }
        try {
            pipeSource.setBatchSize(ParseUtil.parseDataVolumeStr(value));
        } catch (RuntimeException e) {
            if (batchSizeOnOverflow != BatchSizeOnOverflow.KEEP_DESERIALIZED || !isDataVolumeOverflow(e)) {
                throw e;
            }
            LOG.warn("pipe {} keeps deserialized batch_size {} because '{}' overflows a long and was "
                            + "stored by an older version: {}",
                    name, pipeSource.getBatchSize(), value, e.getMessage());
        }
    }

    private static boolean overflows(String value) {
        try {
            ParseUtil.parseDataVolumeStr(value);
            return false;
        } catch (RuntimeException e) {
            return isDataVolumeOverflow(e);
        }
    }

    void recordPipeError(String error) {
        lastErrorInfo.errorMessage = error;
        lastErrorInfo.errorTime = LocalDateTime.now(ZoneId.systemDefault());
    }

    void changeState(State state, boolean persist) {
        PipeManager pm = GlobalStateMgr.getCurrentState().getPipeManager();
        try (CloseableLock l = pm.takeWriteLock();
                CloseableLock r = this.takeWriteLock()) {
            unprotectedChangeState(state, persist);
        } catch (Throwable e) {
            LOG.error("update pipe state {} failed: {}", toString(), e.getMessage(), e);
        }
    }

    private void unprotectedChangeState(State state, boolean persist) {
        if (this.state.equals(state)) {
            return;
        }
        if (persist) {
            AlterPipeLog alterPipeLog = new AlterPipeLog(this.id);
            alterPipeLog.setState(state);
            GlobalStateMgr.getCurrentState().getEditLog().logAlterPipe(alterPipeLog, wal -> this.state = state);
        } else {
            this.state = state;
        }
    }

    public void suspend(boolean persist) {
        try (CloseableLock l = takeWriteLock()) {
            if (this.state == State.RUNNING) {
                unprotectedChangeState(State.SUSPEND, persist);
                if (fileRunner != null) {
                    fileRunner.onSuspend();
                }
                LOG.info("suspend pipe {}", this);
            }
        }
    }

    public void resume() {
        try (CloseableLock l = takeWriteLock()) {
            if (this.state == State.SUSPEND || this.state == State.ERROR) {
                unprotectedChangeState(State.RUNNING, true);
                if (fileRunner != null) {
                    fileRunner.onResume();
                }
                LOG.info("Resume pipe " + this);
            }
        }
    }

    public CloseableLock takeWriteLock() {
        return CloseableLock.lock(lock.writeLock());
    }

    public CloseableLock takeReadLock() {
        return CloseableLock.lock(lock.readLock());
    }

    public State getState() {
        try (CloseableLock l = takeReadLock()) {
            return state;
        }
    }

    // Without the lock: the file loop checks it under PipeManager's lock, and a pipe holds its own across a DML.
    State unprotectedGetState() {
        return state;
    }

    public String getName() {
        return name;
    }

    public long getId() {
        return id.getId();
    }

    public PipeId getPipeId() {
        return id;
    }

    /**
     * Pair<DatabaseId, PipeName>
     */
    public Pair<Long, String> getDbAndName() {
        return Pair.create(getPipeId().getDbId(), getName());
    }

    public Type getType() {
        return type;
    }

    public TableName getTargetTable() {
        return targetTable;
    }

    public FilePipeSource getPipeSource() {
        return pipeSource;
    }

    /** The loading loop of a file pipe; only a file pipe has one. */
    public FilePipeRunner getFileRunner() {
        Preconditions.checkState(type == Type.FILE, "%s is not a file pipe", this);
        return fileRunner;
    }

    public String getOriginSql() {
        return originSql;
    }

    public LoadStatus getLoadStatus() {
        return loadStatus;
    }

    public ErrorInfo getLastErrorInfo() {
        return lastErrorInfo;
    }

    /**
     * Unix timestamp in seconds
     */
    public long getCreatedTime() {
        return createdTime;
    }

    public int getPollIntervalSecond() {
        return pollIntervalSecond;
    }

    public Map<String, String> getProperties() {
        return properties;
    }

    public Map<String, String> getTaskProperties() {
        return taskExecutionVariables;
    }

    public String getPropertiesJson() {
        if (MapUtils.isEmpty(properties)) {
            return "";
        }
        Gson gsonObj = new Gson();
        return gsonObj.toJson(properties);
    }

    public String getPropertiesString() {
        return PropertyAnalyzer.stringifyProperties(properties);
    }

    public void setState(State state) {
        this.state = state;
    }

    public void setLoadStatus(LoadStatus loadStatus) {
        this.loadStatus = loadStatus;
    }

    private static boolean isDataVolumeOverflow(RuntimeException e) {
        Throwable cause = e.getCause();
        return cause instanceof AnalysisException
                && cause.getMessage() != null
                && cause.getMessage().contains("data volume overflow");
    }

    @Override
    public void gsonPostProcess() throws IOException {
        this.fileRunner = type == Type.FILE ? new FilePipeRunner(this) : null;
        this.lock = new ReentrantReadWriteLock();
        this.lastErrorInfo = new ErrorInfo();
        pipeSource.initPipeId(id);
        restorePersistedProperties(this.properties);
    }

    public String toJson() {
        return GsonUtils.GSON.toJson(this);
    }

    public static Pipe fromJson(String json) {
        return GsonUtils.GSON.fromJson(json, Pipe.class);
    }

    @Override
    public String toString() {
        return "pipe(" + name + ")";
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        Pipe pipe = (Pipe) o;
        return Objects.equals(name, pipe.name) && Objects.equals(id, pipe.id);
    }

    @Override
    public int hashCode() {
        return Objects.hash(name, id);
    }

    public static class LoadStatus implements GsonPostProcessable {
        @SerializedName(value = "loadedFiles")
        public long loadedFiles = 0;
        @SerializedName(value = "loadedBytes")
        public long loadedBytes = 0;

        // Display it, but not persist it
        @SerializedName(value = "loadingFiles")
        public long loadingFiles = 0;
        @SerializedName(value = "lastLoadedTime")
        public LocalDateTime lastLoadedTime;

        // TODO: account loaded rows
        // @SerializedName(value = "load_rows")
        public long loadRows = 0;

        public String toJson() {
            return DateUtils.GSON_PRINTER.toJson(this);
        }

        @Override
        public void gsonPostProcess() throws IOException {
            loadingFiles = 0;
            lastLoadedTime = null;
        }

        public LoadStatus cloneForUpdate() {
            LoadStatus status = new LoadStatus();
            status.loadedFiles = this.loadedFiles;
            status.loadedBytes = this.loadedBytes;
            status.loadingFiles = this.loadingFiles;
            status.loadRows = this.loadRows;
            status.lastLoadedTime = this.lastLoadedTime;
            return status;
        }
    }

    /**
     * Last error information of pipe
     */
    public static class ErrorInfo {
        @SerializedName(value = "errorMessage")
        public String errorMessage;
        @SerializedName(value = "errorTime")
        public LocalDateTime errorTime;

        // TODO: file locator

        public String toJson() {
            if (StringUtils.isEmpty(errorMessage)) {
                return null;
            }
            return DateUtils.GSON_PRINTER.toJson(this);
        }
    }

    public enum State {
        SUSPEND,
        RUNNING,
        FINISHED,
        ERROR;

        public boolean canResume() {
            return this.equals(SUSPEND) || this.equals(ERROR);
        }
    }

    enum Type {
        FILE,
        KAFKA,
    }

}
