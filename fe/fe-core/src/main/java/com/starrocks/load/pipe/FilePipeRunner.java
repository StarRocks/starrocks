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
import com.starrocks.catalog.Database;
import com.starrocks.common.CloseableLock;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReport;
import com.starrocks.common.LabelAlreadyUsedException;
import com.starrocks.common.StarRocksException;
import com.starrocks.load.pipe.filelist.FileListRepo;
import com.starrocks.persist.AlterPipeLog;
import com.starrocks.scheduler.Constants;
import com.starrocks.scheduler.ExecuteOption;
import com.starrocks.scheduler.SubmitResult;
import com.starrocks.scheduler.Task;
import com.starrocks.scheduler.TaskBuilder;
import com.starrocks.scheduler.TaskManager;
import com.starrocks.scheduler.TaskRunManager;
import com.starrocks.scheduler.persist.TaskRunStatus;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.pipe.AlterPipeClauseRetry;
import com.starrocks.sql.common.DmlException;
import com.starrocks.transaction.GlobalTransactionMgr;
import com.starrocks.transaction.TransactionStatus;
import org.apache.commons.collections.CollectionUtils;
import org.apache.commons.collections.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * The loading loop of a file pipe: polls its source, turns the files found into tasks and runs them. One per file pipe,
 * never persisted; what is persisted, the pipe's state and its lock stay on the {@link Pipe}.
 */
public class FilePipeRunner {

    private static final Logger LOG = LogManager.getLogger(FilePipeRunner.class);

    private final Pipe pipe;
    private final Map<Long, PipeTaskDesc> runningTasks = new HashMap<>();
    private int failedTaskExecutionCount = 0;
    private long lastPolledTime = 0;
    private boolean recovered = false;

    FilePipeRunner(Pipe pipe) {
        this.pipe = Preconditions.checkNotNull(pipe);
    }

    public Pipe getPipe() {
        return pipe;
    }

    void markRecovered() {
        recovered = true;
    }

    /**
     * Poll event from data source
     */
    public void poll() throws StarRocksException {
        long nextPollTime = lastPolledTime + pipe.getPollIntervalSecond();
        if (System.currentTimeMillis() / 1000 < nextPollTime) {
            return;
        }
        FilePipeSource pipeSource = pipe.getPipeSource();
        if (pipeSource.eos()) {
            return;
        }

        try {
            lastPolledTime = System.currentTimeMillis() / 1000;
            pipeSource.poll();
        } catch (Throwable e) {
            pipe.recordPipeError("poll from source failed: " + e.getMessage());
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
        if (!pipe.getState().equals(Pipe.State.RUNNING)) {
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
        LOG.info("pipe {} start to recover", pipe.getName());

        GlobalTransactionMgr txnMgr = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr();
        long dbId = pipe.getPipeId().getDbId();
        FileListRepo fileListRepo = pipe.getPipeSource().getFileListRepo();
        List<PipeFileRecord> loadingFiles = fileListRepo.listFilesByState(FileListRepo.PipeFileState.LOADING, -1);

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
            fileListRepo.updateFileState(failedFiles, FileListRepo.PipeFileState.ERROR, null);
        }
        if (CollectionUtils.isNotEmpty(loadedFiles)) {
            fileListRepo.updateFileState(loadedFiles, FileListRepo.PipeFileState.FINISHED, null);
        }

        LOG.info("{} pipe recovered to state {}, failed-files: {}, loaded-files: {}",
                pipe.getName(), pipe.unprotectedGetState(), failedFiles, loadedFiles);
        recovered = true;
    }

    /**
     * Pull PipePiece from source, and build new tasks
     */
    private void buildNewTasks() {
        if (MapUtils.isNotEmpty(runningTasks)) {
            return;
        }
        FilePipeSource fileSource = pipe.getPipeSource();
        FilePipePiece piece = (FilePipePiece) fileSource.pullPiece();
        if (piece == null) {
            // EOS
            if (fileSource.eos()) {
                boolean allLoaded = fileSource.allLoaded();
                if (allLoaded) {
                    pipe.changeState(Pipe.State.FINISHED, true);
                    LOG.info("pipe {} finish all tasks, change state to {}", pipe, pipe.unprotectedGetState());
                } else {
                    // Some error happen
                    pipe.recordPipeError("leave some unfinished files");
                    pipe.changeState(Pipe.State.ERROR, true);
                    LOG.info("pipe {} finish all tasks but with error files, change state to {}, ", pipe,
                            pipe.unprotectedGetState());
                }
            }
            return;
        }

        try (CloseableLock l = pipe.takeWriteLock()) {
            long taskId = GlobalStateMgr.getCurrentState().getNextId();
            PipeId pipeId = pipe.getPipeId();
            String uniqueName = PipeTaskDesc.genUniqueTaskName(pipe.getName(), taskId, 0);
            String dbName = GlobalStateMgr.getCurrentState().getLocalMetastore().mayGetDb(pipeId.getDbId())
                    .map(Database::getOriginName)
                    .orElseThrow(() -> ErrorReport.buildSemanticException(ErrorCode.ERR_BAD_DB_ERROR));
            String sqlTask = FilePipeSource.buildInsertSql(pipe, piece, uniqueName);
            PipeTaskDesc taskDesc = new PipeTaskDesc(taskId, uniqueName, dbName, sqlTask, piece);
            taskDesc.getVariables().putAll(pipe.getTaskProperties());
            taskDesc.setErrorLimit(Pipe.FAILED_TASK_THRESHOLD);

            // Persist the loading state
            fileSource.getFileListRepo()
                    .updateFileState(piece.getFiles(), FileListRepo.PipeFileState.LOADING, uniqueName);

            runningTasks.put(taskId, taskDesc);
            pipe.getLoadStatus().loadingFiles += piece.getNumFiles();
            LOG.debug("pipe {} build task: {}", pipe.getName(), taskDesc);
        } catch (Throwable e) {
            pipe.recordPipeError(e.getMessage());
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
        Pipe.LoadStatus changedLoadStatus = pipe.getLoadStatus().cloneForUpdate();
        try (CloseableLock l = pipe.takeWriteLock()) {
            for (PipeTaskDesc task : runningTasks.values()) {
                if (task.isFinished() || task.isError()) {
                    // The attempt is over either way, and a retry runs as a new task: drop this one below.
                    endedTaskNames.add(task.getUniqueTaskName());
                }
                if (task.isFinished() || task.tooManyErrors()) {
                    removeTaskId.add(task.getId());
                    pipe.getPipeSource().finishPiece(task);
                    changedLoadStatus.loadingFiles -= task.getPiece().getNumFiles();
                }
                if (task.isError()) {
                    failedTaskExecutionCount++;
                    int maxFailures = Config.pipe_max_consecutive_failed_task_executions;
                    if (failedTaskExecutionCount > maxFailures) {
                        LOG.warn("pipe {} changes to ERROR: {} task executions failed in a row, more than "
                                        + "pipe_max_consecutive_failed_task_executions={}, last error: {}",
                                pipe, failedTaskExecutionCount, maxFailures, task.getErrorMsg());
                        // Persisted like every other state change, so that followers, a restarted
                        // FE and the next leader all keep the pipe stopped.
                        changeStateAction = () -> pipe.changeState(Pipe.State.ERROR, true);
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
            AlterPipeLog alterPipeLog = new AlterPipeLog(pipe.getPipeId());
            alterPipeLog.setLoadStatus(changedLoadStatus);
            try (CloseableLock l = pm.takeWriteLock();
                    CloseableLock r = pipe.takeWriteLock()) {
                GlobalStateMgr.getCurrentState().getEditLog().logAlterPipe(
                        alterPipeLog, wal -> pipe.setLoadStatus(changedLoadStatus));
            }
            LOG.info("pipe {} remove finalized tasks {}", pipe, removeTaskId);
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

    private void recordTaskError(PipeTaskDesc task, String error) {
        task.onError(error);
        pipe.recordPipeError(error);
        LOG.warn("pipe {} execute task {} failed: {}", pipe, task, error);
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
            String newName = PipeTaskDesc.genUniqueTaskName(pipe.getName(), taskDesc.getId(),
                    taskDesc.getRetryCount());
            taskDesc.setUniqueTaskName(newName);
            LOG.info("retry pipe {} failed task {}", pipe, taskDesc);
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

    // Under the pipe's write lock, once it has turned from RUNNING to SUSPEND.
    void onSuspend() {
        for (PipeTaskDesc task : runningTasks.values()) {
            if (task.isTaskRunning()) {
                task.interrupt();
            }
        }
        pipe.getLoadStatus().loadingFiles = 0;
    }

    // Under the pipe's write lock, once it has turned to RUNNING.
    void onResume() {
        this.failedTaskExecutionCount = 0;
    }

    public void retry(AlterPipeClauseRetry retry) {
        // Update file state to allow scheduling
        if (retry.isRetryAll()) {
            pipe.getPipeSource().retryErrorFiles();
        } else {
            pipe.getPipeSource().retryFailedFile(retry.getFile());
        }

        // Change the pipe state if it's stopped
        if (pipe.getState().canResume()) {
            // Restart with a clean failure count, as RESUME does. Clear it while the pipe is still
            // stopped: once it is RUNNING the scheduler may count a new failure.
            try (CloseableLock l = pipe.takeWriteLock()) {
                this.failedTaskExecutionCount = 0;
            }
            pipe.changeState(Pipe.State.RUNNING, true);
        }
    }

    public void destroy() {
        pipe.getPipeSource().getFileListRepo().destroy();
    }

    /**
     * Reset transient leader-session state so the next leader re-runs
     * {@link #recovery()} and rebuilds {@code runningTasks} via {@link #buildNewTasks()}.
     * Pipe metadata itself is persistent; only the in-memory progress flags are dropped.
     * The PipeTaskDesc handles in {@code runningTasks} were tied to BE RPC bookkeeping on
     * the old leader, so leaving them around would block buildNewTasks() (it skips when
     * runningTasks is non-empty) and recovery() (it short-circuits when recovered).
     */
    public void resetForLeaderHandoff() {
        try (CloseableLock l = pipe.takeWriteLock()) {
            recovered = false;
            runningTasks.clear();
        }
    }

    public boolean isRecovered() {
        return recovered;
    }

    public boolean isRunnable() {
        return recovered && pipe.unprotectedGetState() == Pipe.State.RUNNING;
    }

    public List<PipeTaskDesc> getRunningTasks() {
        try (CloseableLock l = pipe.takeReadLock()) {
            return new ArrayList<>(runningTasks.values());
        }
    }

    public int getFailedTaskExecutionCount() {
        return failedTaskExecutionCount;
    }

    public long getLastPolledTime() {
        return lastPolledTime;
    }

    @VisibleForTesting
    public void setLastPolledTime(long value) {
        this.lastPolledTime = value;
    }
}
