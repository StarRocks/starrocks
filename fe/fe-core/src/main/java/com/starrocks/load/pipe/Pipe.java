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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.gson.Gson;
import com.google.gson.annotations.SerializedName;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.TableName;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.CloseableLock;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReport;
import com.starrocks.common.LabelAlreadyUsedException;
import com.starrocks.common.Pair;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.util.DateUtils;
import com.starrocks.common.util.ParseUtil;
import com.starrocks.common.util.PropertyAnalyzer;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.load.pipe.filelist.FileListRepo;
import com.starrocks.persist.AlterPipeLog;
import com.starrocks.persist.gson.GsonPostProcessable;
import com.starrocks.persist.gson.GsonUtils;
<<<<<<< HEAD
import com.starrocks.scheduler.Constants;
import com.starrocks.scheduler.ExecuteOption;
import com.starrocks.scheduler.SubmitResult;
import com.starrocks.scheduler.Task;
import com.starrocks.scheduler.TaskBuilder;
import com.starrocks.scheduler.TaskManager;
import com.starrocks.scheduler.TaskRunManager;
import com.starrocks.scheduler.persist.TaskRunStatus;
=======
import com.starrocks.persist.image.ProtoDateTimes;
import com.starrocks.persist.image.ProtoEnums;
import com.starrocks.persist.image.ProtoMaps;
import com.starrocks.persist.proto.PipeLoadStatusPB;
import com.starrocks.persist.proto.PipePB;
>>>>>>> 91241c2 ([Enhancement] Persist FE load, export, pipe and small file managers with protobuf (#89123))
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.analyzer.PipeAnalyzer;
import com.starrocks.sql.ast.pipe.AlterPipeClauseRetry;
import com.starrocks.sql.ast.pipe.CreatePipeStmt;
import com.starrocks.sql.ast.pipe.PipeName;
import com.starrocks.sql.common.DmlException;
import com.starrocks.transaction.GlobalTransactionMgr;
import com.starrocks.transaction.TransactionStatus;
import org.apache.commons.collections.CollectionUtils;
import org.apache.commons.collections.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.stream.Collectors;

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
    private Map<Long, PipeTaskDesc> runningTasks = new HashMap<>();
    private ErrorInfo lastErrorInfo = new ErrorInfo();
    private int failedTaskExecutionCount = 0;
    // Not persisted. Image load and ALTER replay set it from the stored batch_size string, and
    // applying a valid batch_size clears it, so every FE shows the same message.
    private transient String ignoredBatchSizeError;
    private int pollIntervalSecond = Config.pipe_default_poll_interval_s;
    private long lastPolledTime = 0;
    private boolean recovered = false;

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
        res.recovered = true;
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

    public void processProperties(Map<String, String> properties) {
        applyProperties(properties, false);
    }

    /**
     * Image load and ALTER PIPE replay. An older FE may have stored a batch_size that no longer
     * parses, such as one that overflows a long. It is ignored with an error instead of failing
     * startup.
     */
    void replayProperties(Map<String, String> properties) {
        applyProperties(properties, true);
    }

    private void applyProperties(Map<String, String> properties, boolean replay) {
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
                    applyBatchSize(value, replay);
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

    private void applyBatchSize(String value, boolean replay) {
        if (!replay) {
            pipeSource.setBatchSize(ParseUtil.parseDataVolumeStr(value));
            ignoredBatchSizeError = null;
            return;
        }
        try {
            pipeSource.setBatchSize(ParseUtil.analyzeDataVolume(value));
            ignoredBatchSizeError = null;
        } catch (AnalysisException e) {
            // The raw string stays in the properties; only the effective batch size falls back.
            pipeSource.setBatchSize(DEFAULT_BATCH_SIZE);
            ignoredBatchSizeError = String.format(
                    "batch_size '%s' is ignored and the default 1GB is used: %s. Fix it with ALTER PIPE",
                    value, e.getMessage());
            LOG.error("pipe {}: {}", name, ignoredBatchSizeError);
        }
    }

    /**
     * Poll event from data source
     */
    public void poll() throws StarRocksException {
        long nextPollTime = lastPolledTime + pollIntervalSecond;
        if (System.currentTimeMillis() / 1000 < nextPollTime) {
            return;
        }
        if (pipeSource.eos()) {
            return;
        }

        try {
            lastPolledTime = System.currentTimeMillis() / 1000;
            pipeSource.poll();
        } catch (Throwable e) {
            recordPipeError("poll from source failed: " + e.getMessage());
        }
    }

    /**
     * Try to execute the pipe
     * 1. It should be event-driven and asynchronous, and drive the task lifecycle
     * 2. It needs to clean up the timeout and failed task in asynchronous style
     * <p>
     * Running Task Lifecycle:
     * 1. Pull from PipeSource: turn a PipePiece(a bunch of files) into a task
     * 2. Runnable and wait for schedule
     * 3. Get scheduled, and become running
     * 4. If the task execution get any error, retry for a few times, before it fails
     * 5. Either FINISHED/FAILED, change the state of corresponding source file and remove the tasks
     */
    public void schedule() {
        if (!getState().equals(State.RUNNING)) {
            return;
        }

        buildNewTasks();
        scheduleRunnableTasks();
        finalizeTasks();
    }

    /**
     * Recovery after restart, to guarantee exactly-once ingestion
     * 1. Persist the insert label along with file before loading state
     * 2. Check the insert success or not by insert-label after restart recovery
     * 3. As a result, we could clearly distinguish insert success or not,
     * so that each file would not be ingested repeatedly
     */
    public void recovery() {
        if (recovered) {
            return;
        }
        LOG.info("pipe {} start to recover", name);

        GlobalTransactionMgr txnMgr = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr();
        long dbId = getPipeId().getDbId();
        List<PipeFileRecord> loadingFiles =
                pipeSource.getFileListRepo().listFilesByState(FileListRepo.PipeFileState.LOADING, -1);

        if (CollectionUtils.isEmpty(loadingFiles)) {
            recovered = true;
            return;
        }

        for (PipeFileRecord file : loadingFiles) {
            if (StringUtils.isEmpty(file.insertLabel)) {
                file.loadState = FileListRepo.PipeFileState.ERROR;
            } else {
                TransactionStatus txnStatus = txnMgr.getLabelStatus(dbId, file.insertLabel).getStatus();
                if (txnStatus == null || txnStatus.isFailed()) {
                    file.loadState = FileListRepo.PipeFileState.ERROR;
                } else {
                    file.loadState = FileListRepo.PipeFileState.FINISHED;
                }
            }
        }

        List<PipeFileRecord> failedFiles = loadingFiles.stream()
                .filter(x -> x.loadState == FileListRepo.PipeFileState.ERROR)
                .collect(Collectors.toList());
        List<PipeFileRecord> loadedFiles = loadingFiles.stream()
                .filter(x -> x.loadState == FileListRepo.PipeFileState.FINISHED)
                .collect(Collectors.toList());

        if (CollectionUtils.isNotEmpty(failedFiles)) {
            pipeSource.getFileListRepo().updateFileState(failedFiles, FileListRepo.PipeFileState.ERROR, null);
        }
        if (CollectionUtils.isNotEmpty(loadedFiles)) {
            pipeSource.getFileListRepo().updateFileState(loadedFiles, FileListRepo.PipeFileState.FINISHED, null);
        }

        LOG.info("{} pipe recovered to state {}, failed-files: {}, loaded-files: {}",
                name, state, failedFiles, loadedFiles);
        recovered = true;
    }

    /**
     * Pull PipePiece from source, and build new tasks
     */
    private void buildNewTasks() {
        Preconditions.checkState(type == Type.FILE);

        if (MapUtils.isNotEmpty(runningTasks)) {
            return;
        }
        FilePipeSource fileSource = (FilePipeSource) pipeSource;
        FilePipePiece piece = (FilePipePiece) fileSource.pullPiece();
        if (piece == null) {
            // EOS
            if (fileSource.eos()) {
                boolean allLoaded = fileSource.allLoaded();
                if (allLoaded) {
                    changeState(State.FINISHED, true);
                    LOG.info("pipe {} finish all tasks, change state to {}", this, state);
                } else {
                    // Some error happen
                    recordPipeError("leave some unfinished files");
                    changeState(State.ERROR, true);
                    LOG.info("pipe {} finish all tasks but with error files, change state to {}, ", this, state);
                }
            }
            return;
        }

        try (CloseableLock l = takeWriteLock()) {
            long taskId = GlobalStateMgr.getCurrentState().getNextId();
            PipeId pipeId = getPipeId();
            String uniqueName = PipeTaskDesc.genUniqueTaskName(getName(), taskId, 0);
            String dbName = GlobalStateMgr.getCurrentState().getLocalMetastore().mayGetDb(pipeId.getDbId())
                    .map(Database::getOriginName)
                    .orElseThrow(() -> ErrorReport.buildSemanticException(ErrorCode.ERR_BAD_DB_ERROR));
            String sqlTask = FilePipeSource.buildInsertSql(this, piece, uniqueName);
            PipeTaskDesc taskDesc = new PipeTaskDesc(taskId, uniqueName, dbName, sqlTask, piece);
            taskDesc.getVariables().putAll(taskExecutionVariables);
            taskDesc.setErrorLimit(FAILED_TASK_THRESHOLD);

            // Persist the loading state
            fileSource.getFileListRepo()
                    .updateFileState(piece.getFiles(), FileListRepo.PipeFileState.LOADING, uniqueName);

            runningTasks.put(taskId, taskDesc);
            loadStatus.loadingFiles += piece.getNumFiles();
            LOG.debug("pipe {} build task: {}", name, taskDesc);
        } catch (Throwable e) {
            recordPipeError(e.getMessage());
        }
    }

    /**
     * Schedule runnable tasks
     */
    private void scheduleRunnableTasks() {
        if (MapUtils.isEmpty(runningTasks)) {
            return;
        }

        for (PipeTaskDesc task : runningTasks.values()) {
            executeTask(task);
        }
    }

    /**
     * Clean up FINISHED/FAILED tasks
     */
    private void finalizeTasks() {
        List<Long> removeTaskId = new ArrayList<>();
        List<String> endedTaskNames = new ArrayList<>();
        Runnable changeStateAction = null;
        LoadStatus changedLoadStatus = loadStatus.cloneForUpdate();
        try (CloseableLock l = takeWriteLock()) {
            for (PipeTaskDesc task : runningTasks.values()) {
                if (task.isFinished() || task.isError()) {
                    // The attempt is over either way, and a retry runs as a new task: drop this one below.
                    endedTaskNames.add(task.getUniqueTaskName());
                }
                if (task.isFinished() || task.tooManyErrors()) {
                    removeTaskId.add(task.getId());
                    pipeSource.finishPiece(task);
                    changedLoadStatus.loadingFiles -= task.getPiece().getNumFiles();
                }
                if (task.isError()) {
                    failedTaskExecutionCount++;
                    int maxFailures = Config.pipe_max_consecutive_failed_task_executions;
                    if (failedTaskExecutionCount > maxFailures) {
                        LOG.warn("pipe {} changes to ERROR: {} task executions failed in a row, more than "
                                        + "pipe_max_consecutive_failed_task_executions={}, last error: {}",
                                this, failedTaskExecutionCount, maxFailures, task.getErrorMsg());
                        // Persisted like every other state change, so that followers, a restarted
                        // FE and the next leader all keep the pipe stopped.
                        changeStateAction = () -> changeState(State.ERROR, true);
                    }
                }
                if (task.isFinished()) {
                    // A task that loads ends the failure streak. The pipe stops only on failures in
                    // a row, so transient ones spread over time never add up to stopping it.
                    failedTaskExecutionCount = 0;
                    FilePipePiece piece = task.getPiece();
                    changedLoadStatus.loadedFiles += piece.getNumFiles();
                    changedLoadStatus.loadedBytes += piece.getTotalBytes();
                    changedLoadStatus.loadRows += piece.getTotalRows();
                    changedLoadStatus.lastLoadedTime = LocalDateTime.now(ZoneId.systemDefault());
                }
            }
            for (long taskId : removeTaskId) {
                runningTasks.remove(taskId);
            }
        }

        if (changeStateAction != null) {
            changeStateAction.run();
        }

        // Persist LoadStatus
        // TODO: currently we cannot guarantee the consistency of LoadStatus and FileList
        if (CollectionUtils.isNotEmpty(removeTaskId)) {
            PipeManager pm = GlobalStateMgr.getCurrentState().getPipeManager();
            AlterPipeLog alterPipeLog = new AlterPipeLog(id);
            alterPipeLog.setLoadStatus(changedLoadStatus);
            try (CloseableLock l = pm.takeWriteLock();
                    CloseableLock r = takeWriteLock()) {
                GlobalStateMgr.getCurrentState().getEditLog().logAlterPipe(
                        alterPipeLog, wal -> this.loadStatus = changedLoadStatus);
            }
            LOG.info("pipe {} remove finalized tasks {}", this, removeTaskId);
        }

        dropEndedTasks(endedTaskNames);
    }

    /**
     * Drop the tasks of ended attempts from TaskManager. Pipe tasks carry no expire time, so nothing else removes them:
     * without this, every batch and every retry of one would stay registered for good. The task run history is kept
     * apart from the task and is not affected.
     */
    private void dropEndedTasks(List<String> taskNames) {
        if (taskNames.isEmpty()) {
            return;
        }
        TaskManager taskManager = GlobalStateMgr.getCurrentState().getTaskManager();
        List<Long> taskIds = new ArrayList<>();
        for (String taskName : taskNames) {
            // There is no task if creating it failed. The source check leaves alone a task of another kind that
            // happens to have the same name.
            Task task = taskManager.getTask(taskName);
            if (task != null && task.getSource() == Constants.TaskSource.PIPE) {
                taskIds.add(task.getId());
            }
        }
        if (!taskIds.isEmpty()) {
            taskManager.dropTasks(taskIds);
        }
    }

    private void recordTaskError(PipeTaskDesc task, Throwable e) {
        task.onError(e.getMessage());
        lastErrorInfo.errorMessage = e.getMessage();
        lastErrorInfo.errorTime = LocalDateTime.now(ZoneId.systemDefault());
        LOG.warn("pipe {} execute task {} failed: {}", this, task, e.getMessage(), e);
    }

    private void recordTaskError(PipeTaskDesc task, String error) {
        task.onError(error);
        lastErrorInfo.errorMessage = error;
        lastErrorInfo.errorTime = LocalDateTime.now(ZoneId.systemDefault());
        LOG.warn("pipe {} execute task {} failed: {}", this, task, error);
    }

    void recordPipeError(String error) {
        lastErrorInfo.errorMessage = error;
        lastErrorInfo.errorTime = LocalDateTime.now(ZoneId.systemDefault());
    }

    private void changeState(State state, boolean persist) {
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

    private void executeTask(PipeTaskDesc taskDesc) {
        if (!taskDesc.needSchedule()) {
            return;
        }

        if (taskDesc.isRunning()) {
            // Task is running, check the execution state
            Preconditions.checkNotNull(taskDesc.getFuture());
            checkTaskExecutionResult(taskDesc);
        } else if (taskDesc.isRunnable()) {
            // Submit a new task
            TaskManager taskManager = GlobalStateMgr.getCurrentState().getTaskManager();
            Task task = TaskBuilder.buildPipeTask(taskDesc);
            try {
                taskManager.createTask(task);
            } catch (DdlException e) {
                recordTaskError(taskDesc, "create task failed");
                return;
            }
            SubmitResult result = taskManager.executeTaskAsync(task, new ExecuteOption(task));
            taskDesc.onRunning();
            taskDesc.setFuture(result.getFuture());
            if (result.getStatus() != SubmitResult.SubmitStatus.SUBMITTED) {
                recordTaskError(taskDesc, "submit task failed: " + result);
            }
        } else if (taskDesc.isError()) {
            // On error, need retry
            // TODO: retry the task itself instead of creating another task
            taskDesc.onRetry();
            String newName = PipeTaskDesc.genUniqueTaskName(getName(), taskDesc.getId(), taskDesc.getRetryCount());
            taskDesc.setUniqueTaskName(newName);
            LOG.info("retry pipe {} failed task {}", this, taskDesc);
        }
    }

    private void checkTaskExecutionResult(PipeTaskDesc taskDesc) {
        if (taskDesc.getFuture().isCancelled()) {
            recordTaskError(taskDesc, "task got cancelled");
            return;
        } else if (!taskDesc.getFuture().isDone() || isTaskRunArchivePending(taskDesc)) {
            return;
        }
        try {
            Constants.TaskRunState taskRunState = taskDesc.getFuture().get();
            if (taskRunState == Constants.TaskRunState.FAILED) {
                TaskManager tm = GlobalStateMgr.getCurrentState().getTaskManager();
                TaskRunStatus status = tm.getTaskRunHistory().getTaskByName(taskDesc.getUniqueTaskName());
                if (status != null) {
                    throw new DmlException("execution failed: " + status.getErrorMessage());
                } else {
                    throw new DmlException("task failed with unknown status");
                }
            }
            taskDesc.onFinished();
        } catch (Throwable e) {
            String message = e.getMessage();
            if (LabelAlreadyUsedException.isLabelAlreadyUsed(message)) {
                taskDesc.onFinished();
                return;
            }
            recordTaskError(taskDesc, e.getMessage());
        }
    }

    /**
     * Whether the attempt's task run is still registered as running although its future is done. The task run
     * scheduler moves a done run into the task run history on its next dispatch round, so wait for that before treating
     * the attempt as ended:
     * - a failed attempt reads its error from the history, which does not have the run before then;
     * - {@link #dropEndedTasks} must journal the drop after the run's archive record. Dropping a task kills its
     *   registered run: the leader then archives the run from the kill path, but a follower replaying the drop discards
     *   the run first and the archive record that follows finds nothing, so the run is missing from its history.
     * The scheduler archives a run under the task run lock, removing it from the running map before adding it to the
     * history, so check under that lock: a run gone from the map is then in the history too. While the lock is busy,
     * check again next round.
     */
    private static boolean isTaskRunArchivePending(PipeTaskDesc taskDesc) {
        TaskManager taskManager = GlobalStateMgr.getCurrentState().getTaskManager();
        Task task = taskManager.getTask(taskDesc.getUniqueTaskName());
        if (task == null) {
            return false;
        }
        TaskRunManager taskRunManager = taskManager.getTaskRunManager();
        if (!taskRunManager.tryTaskRunLock()) {
            return true;
        }
        try {
            return taskRunManager.getTaskRunScheduler().getRunningTaskRun(task.getId()) != null;
        } finally {
            taskRunManager.taskRunUnlock();
        }
    }

    public void suspend(boolean persist) {
        try (CloseableLock l = takeWriteLock()) {
            if (this.state == State.RUNNING) {
                unprotectedChangeState(State.SUSPEND, persist);

                for (PipeTaskDesc task : runningTasks.values()) {
                    if (task.isTaskRunning()) {
                        task.interrupt();
                    }
                }
                LOG.info("suspend pipe {}", this);

                loadStatus.loadingFiles = 0;
            }
        }
    }

    public void resume() {
        try (CloseableLock l = takeWriteLock()) {
            if (this.state == State.SUSPEND || this.state == State.ERROR) {
                unprotectedChangeState(State.RUNNING, true);
                this.failedTaskExecutionCount = 0;
                LOG.info("Resume pipe " + this);
            }
        }
    }

    public void retry(AlterPipeClauseRetry retry) {
        // Update file state to allow scheduling
        if (retry.isRetryAll()) {
            getPipeSource().retryErrorFiles();
        } else {
            getPipeSource().retryFailedFile(retry.getFile());
        }

        // Change the pipe state if it's stopped
        if (getState().canResume()) {
            // Restart with a clean failure count, as RESUME does. Clear it while the pipe is still
            // stopped: once it is RUNNING the scheduler may count a new failure.
            try (CloseableLock l = takeWriteLock()) {
                this.failedTaskExecutionCount = 0;
            }
            changeState(State.RUNNING, true);
        }
    }

    public void destroy() {
        getPipeSource().getFileListRepo().destroy();
    }

    /**
     * Reset transient leader-session state so the next leader re-runs
     * {@link #recovery()} and rebuilds {@code runningTasks} via {@link #buildNewTasks()}.
     * Pipe metadata itself is persistent; only the in-memory progress flags are dropped.
     * The PipeTaskDesc handles in {@code runningTasks} were tied to BE RPC bookkeeping on
     * the old leader, so leaving them around would block buildNewTasks() (it skips when
     * runningTasks is non-empty) and Pipe.recovery() (it short-circuits when recovered).
     */
    public void resetForLeaderHandoff() {
        try (CloseableLock l = takeWriteLock()) {
            recovered = false;
            runningTasks.clear();
        }
    }

    public boolean isRecovered() {
        return recovered;
    }

    public boolean isRunnable() {
        return recovered && this.state != null && this.state.equals(State.RUNNING);
    }

    public List<PipeTaskDesc> getRunningTasks() {
        try (CloseableLock l = takeReadLock()) {
            return new ArrayList<>(runningTasks.values());
        }
    }

    public CloseableLock takeWriteLock() {
        return CloseableLock.lock(lock.writeLock());
    }

    public CloseableLock takeReadLock() {
        return CloseableLock.lock(lock.readLock());
    }

    public int getFailedTaskExecutionCount() {
        return failedTaskExecutionCount;
    }

    public State getState() {
        try (CloseableLock l = takeReadLock()) {
            return state;
        }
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
     * The LAST_ERROR column of SHOW PIPES and information_schema.pipes. An ignored batch_size
     * comes first and the latest runtime error follows it, so neither hides the other.
     */
    public String getLastErrorJson() {
        String ignored = ignoredBatchSizeError;
        if (ignored == null) {
            return lastErrorInfo.toJson();
        }
        ErrorInfo shown = new ErrorInfo();
        shown.errorMessage = StringUtils.isEmpty(lastErrorInfo.errorMessage)
                ? ignored
                : ignored + "; " + lastErrorInfo.errorMessage;
        shown.errorTime = lastErrorInfo.errorTime;
        return shown.toJson();
    }

    String getIgnoredBatchSizeError() {
        return ignoredBatchSizeError;
    }

    /**
     * Unix timestamp in seconds
     */
    public long getCreatedTime() {
        return createdTime;
    }

    public long getLastPolledTime() {
        return lastPolledTime;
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

    @VisibleForTesting
    public void setLastPolledTime(long value) {
        this.lastPolledTime = value;
    }

    public void setState(State state) {
        this.state = state;
    }

    public void setLoadStatus(LoadStatus loadStatus) {
        this.loadStatus = loadStatus;
    }

    @Override
    public void gsonPostProcess() throws IOException {
        this.runningTasks = new HashMap<>();
        this.lock = new ReentrantReadWriteLock();
        this.lastErrorInfo = new ErrorInfo();
        // Not persisted, and Gson skips its initializer; a stored poll_interval overrides it below.
        this.pollIntervalSecond = Config.pipe_default_poll_interval_s;
        pipeSource.initPipeId(id);
        replayProperties(this.properties);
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

        public PipeLoadStatusPB toProto() {
            PipeLoadStatusPB.Builder builder = PipeLoadStatusPB.newBuilder()
                    .setLoadedFiles(loadedFiles).setLoadedBytes(loadedBytes).setLoadingFiles(loadingFiles);
            if (lastLoadedTime != null) {
                builder.setLastLoadedTime(ProtoDateTimes.toEpochSecond(lastLoadedTime));
            }
            return builder.build();
        }

        public static LoadStatus fromProto(PipeLoadStatusPB pb) throws IOException {
            LoadStatus status = new LoadStatus();
            if (pb.hasLoadedFiles()) {
                status.loadedFiles = pb.getLoadedFiles();
            }
            if (pb.hasLoadedBytes()) {
                status.loadedBytes = pb.getLoadedBytes();
            }
            if (pb.hasLoadingFiles()) {
                status.loadingFiles = pb.getLoadingFiles();
            }
            if (pb.hasLastLoadedTime()) {
                status.lastLoadedTime = ProtoDateTimes.fromEpochSecond(pb.getLastLoadedTime());
            }
            status.gsonPostProcess();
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

    private Pipe(PipePB pb, Type restoredType) throws IOException {
        Preconditions.checkArgument(pb.hasId() && !pb.getName().isEmpty() && pb.hasPipeSource() && pb.hasTargetTable(),
                "missing ID, name, source or target table for image pipe %s", pb.getName());
        name = pb.getName();
        id = PipeId.fromProto(pb.getId());
        type = restoredType;
        state = State.RUNNING;
        properties = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        taskExecutionVariables = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        if (pb.hasState()) {
            state = ProtoEnums.fromProto(pb.getState(), pb.getStateValue(), State.class, State.ERROR);
        }
        if (pb.hasOriginSql()) {
            originSql = pb.getOriginSql();
        }
        pipeSource = FilePipeSource.fromProto(pb.getPipeSource());
        targetTable = TableName.fromProto(pb.getTargetTable());
        if (pb.hasProperties()) {
            properties.putAll(pb.getProperties().getValuesMap());
        }
        if (pb.hasCreatedTime()) {
            createdTime = pb.getCreatedTime();
        }
        if (pb.hasLoadStatus()) {
            loadStatus = LoadStatus.fromProto(pb.getLoadStatus());
        }
        if (pb.hasTaskExecutionVariables()) {
            taskExecutionVariables.putAll(pb.getTaskExecutionVariables().getValuesMap());
        }
        try {
            gsonPostProcess();
        } catch (RuntimeException e) {
            LOG.warn("Invalid properties in image for pipe {}, suspending it", name, e);
            state = State.SUSPEND;
        }
    }

    public PipePB toProto() {
        PipePB.Builder builder = PipePB.newBuilder().setCreatedTime(createdTime);
        if (name != null) {
            builder.setName(name);
        }
        if (id != null) {
            builder.setId(id.toProto());
        }
        if (type != null) {
            builder.setType(ProtoEnums.toProto(type, PipePB.Type.class));
        }
        if (state != null) {
            builder.setState(ProtoEnums.toProto(state, PipePB.State.class));
        }
        if (originSql != null) {
            builder.setOriginSql(originSql);
        }
        if (pipeSource != null) {
            builder.setPipeSource(pipeSource.toProto());
        }
        if (targetTable != null) {
            builder.setTargetTable(targetTable.toProto());
        }
        if (properties != null) {
            builder.setProperties(ProtoMaps.toStringMapProto(properties));
        }
        if (loadStatus != null) {
            builder.setLoadStatus(loadStatus.toProto());
        }
        if (taskExecutionVariables != null) {
            builder.setTaskExecutionVariables(ProtoMaps.toStringMapProto(taskExecutionVariables));
        }
        return builder.build();
    }

    public static Pipe fromProto(PipePB pb) {
        Type type = pb.hasType() ? ProtoEnums.fromProto(pb.getType(), pb.getTypeValue(), Type.class, null) : Type.FILE;
        if (type == null) {
            Preconditions.checkArgument(pb.getType() == PipePB.Type.UNRECOGNIZED, "unspecified image pipe type");
            return null;
        }
        try {
            return new Pipe(pb, type);
        } catch (IOException e) {
            throw new IllegalArgumentException("invalid Pipe metadata", e);
        }
    }
}
