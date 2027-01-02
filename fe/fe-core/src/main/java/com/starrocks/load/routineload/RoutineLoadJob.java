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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/load/routineload/RoutineLoadJob.java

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

package com.starrocks.load.routineload;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Joiner;
import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.EvictingQueue;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.annotations.SerializedName;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PartitionNames;
import com.starrocks.catalog.Table;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.ErrorReportException;
import com.starrocks.common.InternalErrorCode;
import com.starrocks.common.LoadException;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.io.Writable;
import com.starrocks.common.util.DebugUtil;
import com.starrocks.common.util.LogBuilder;
import com.starrocks.common.util.LogKey;
import com.starrocks.common.util.ParseUtil;
import com.starrocks.common.util.PropertyAnalyzer;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.common.util.concurrent.QueryableReentrantReadWriteLock;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.load.Load;
import com.starrocks.load.RoutineLoadDesc;
import com.starrocks.load.streamload.StreamLoadInfo;
import com.starrocks.load.streamload.StreamLoadMgr;
import com.starrocks.load.streamload.StreamLoadTask;
import com.starrocks.metric.MetricRepo;
import com.starrocks.metric.TableMetricsEntity;
import com.starrocks.metric.TableMetricsRegistry;
import com.starrocks.persist.AlterRoutineLoadJobOperationLog;
import com.starrocks.persist.OriginStatementInfo;
import com.starrocks.persist.RoutineLoadOperation;
import com.starrocks.persist.gson.GsonPostProcessable;
import com.starrocks.persist.image.ProtoEnums;
import com.starrocks.persist.image.ProtoKinds;
import com.starrocks.persist.image.ProtoMaps;
import com.starrocks.persist.proto.RoutineLoadJobCorePB;
import com.starrocks.persist.proto.RoutineLoadJobPB;
import com.starrocks.planner.StreamLoadPlanner;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.DefaultCoordinator;
import com.starrocks.qe.QeProcessorImpl;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.SqlModeHelper;
import com.starrocks.qe.scheduler.Coordinator;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.LoadPlanner;
import com.starrocks.sql.analyzer.PlannerMetaLocker;
import com.starrocks.sql.ast.ColumnSeparator;
import com.starrocks.sql.ast.CreateRoutineLoadStmt;
import com.starrocks.sql.ast.ImportColumnDesc;
import com.starrocks.sql.ast.ImportColumnsStmt;
import com.starrocks.sql.ast.ImportMetadataStmt;
import com.starrocks.sql.ast.LoadStmt;
import com.starrocks.sql.ast.PartitionRef;
import com.starrocks.sql.ast.RoutineLoadDataSourceProperties;
import com.starrocks.sql.ast.RowDelimiter;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprToSql;
import com.starrocks.thrift.TExecPlanFragmentParams;
import com.starrocks.thrift.TLoadJobType;
import com.starrocks.thrift.TRoutineLoadJobInfo;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.transaction.AbstractTxnStateChangeCallback;
import com.starrocks.transaction.DatabaseTransactionMgr;
import com.starrocks.transaction.TransactionException;
import com.starrocks.transaction.TransactionState;
import com.starrocks.transaction.TransactionStatus;
import com.starrocks.warehouse.LoadJobWithWarehouse;
import com.starrocks.warehouse.Warehouse;
import com.starrocks.warehouse.WarehouseIdleChecker;
import com.starrocks.warehouse.cngroup.CRAcquireContext;
import com.starrocks.warehouse.cngroup.ComputeResource;
import org.apache.commons.text.StringEscapeUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static com.starrocks.common.ErrorCode.ERR_LOAD_DATA_PARSE_ERROR;
import static com.starrocks.common.ErrorCode.ERR_TOO_MANY_ERROR_ROWS;

/**
 * Routine load job is a function which stream load data from streaming medium to starrocks.
 * This function is suitable for streaming load job which loading data continuously
 * The properties include stream load properties and job properties.
 * The desireTaskConcurrentNum means that user expect the number of concurrent stream load
 * The routine load job support different streaming medium such as KAFKA and Pulsar
 */
public abstract class RoutineLoadJob extends AbstractTxnStateChangeCallback
        implements Writable, GsonPostProcessable, LoadJobWithWarehouse {
    private static final Logger LOG = LogManager.getLogger(RoutineLoadJob.class);

    public static final long DEFAULT_MAX_ERROR_NUM = 0;
    public static final long DEFAULT_MAX_BATCH_ROWS = 200000;

    public static final long DEFAULT_TASK_SCHED_INTERVAL_SECOND = 10;
    public static final boolean DEFAULT_STRICT_MODE = false; // default is false
    public static final boolean DEFAULT_PAUSE_ON_FATAL_PARSE_ERROR = false;

    protected static final String STAR_STRING = "*";
    // at most this much of a coordinated round's startup is taken off the wait before the next round, see
    // shortRoundDelayMs
    private static final long MAX_ROUND_STARTUP_MS = 1000;

    /*
                     +-----------------+
    fe schedule job  |  NEED_SCHEDULE  |  user resume job
         +-----------+                 | <---------+
         |           |                 |           |
         v           +-----------------+           ^
         |                                         |
    +------------+   user(system)pause job +-------+----+
    |  RUNNING   |                         |  PAUSED    |
    |            +-----------------------> |            |
    +----+-------+                         +-------+----+
    |    |                                         |
    |    |           +---------------+             |
    |    |           | STOPPED       |             |
    |    +---------> |               | <-----------+
    |   user stop job+---------------+    user stop job
    |
    |
    |               +---------------+
    |               | CANCELLED     |
    +-------------> |               |
    system error    +---------------+
    */
    public enum JobState {
        NEED_SCHEDULE,
        RUNNING,
        PAUSED,
        STOPPED,
        CANCELLED;

        public boolean isFinalState() {
            return this == STOPPED || this == CANCELLED;
        }
    }

    public enum JobSubstate {
        STABLE,
        UNSTABLE
    }

    @SerializedName("i")
    protected long id;
    @SerializedName("n")
    protected String name;
    @SerializedName("d")
    protected long dbId;
    @SerializedName("t")
    protected long tableId;
    // TODO: record user identity
    // this code is used to verify be task request
    protected long authCode;
    //    protected RoutineLoadDesc routineLoadDesc; // optional
    protected PartitionNames partitions; // optional
    protected List<ImportColumnDesc> columnDescs; // optional
    // INCLUDE METADATA clause; optional. Transient like columnDescs — not GSON-persisted; rebuilt from
    // origStmt on restart via gsonPostProcess -> getLoadDesc -> setRoutineLoadDesc.
    protected ImportMetadataStmt metadata; // optional
    protected Expr whereExpr; // optional
    protected ColumnSeparator columnSeparator; // optional
    protected RowDelimiter rowDelimiter; // optional
    @SerializedName("de")
    protected int desireTaskConcurrentNum; // optional
    @SerializedName("s")
    protected JobState state = JobState.NEED_SCHEDULE;
    protected JobSubstate substate = JobSubstate.STABLE;
    @SerializedName("da")
    protected LoadDataSourceType dataSourceType;
    @SerializedName("mfr")
    protected double maxFilterRatio = 1;
    // max number of error data in max batch rows * 10
    // maxErrorNum / (maxBatchRows * 10) = max error rate of routine load job
    // if current error rate is more than max error rate, the job will be paused
    @SerializedName("me")
    protected long maxErrorNum = DEFAULT_MAX_ERROR_NUM; // optional
    // include strict mode
    @SerializedName("jp")
    protected Map<String, String> jobProperties = Maps.newHashMap();

    // sessionVariable's name -> sessionVariable's value
    // we persist these sessionVariables due to the session is not available when replaying the job.
    @SerializedName("sv")
    protected Map<String, String> sessionVariables = Maps.newHashMap();

    /**
     * task submitted to be every taskSchedIntervalS,
     * and consume data for Config.routine_load_consume_second or consumed data size exceeds Config.max_routine_load_batch_size
     * maxBatchRows only used to judge error data and dose not limit the batch data
     */
    @SerializedName("ta")
    protected long taskSchedIntervalS = DEFAULT_TASK_SCHED_INTERVAL_SECOND;
    @SerializedName("mr")
    protected long maxBatchRows = DEFAULT_MAX_BATCH_ROWS;

    // deprecated
    // set to Config.max_routine_load_batch_size, so that if fe rolls back to old version, routine load can still work
    @SerializedName("mb")
    protected long maxBatchSizeBytes = Config.max_routine_load_batch_size;

    private String confluentSchemaRegistryUrl;

    protected int currentTaskConcurrentNum;
    @SerializedName("p")
    protected RoutineLoadProgress progress;

    @SerializedName("tp")
    protected RoutineLoadProgress timestampProgress;

    protected long firstResumeTimestamp; // the first resume time
    protected long autoResumeCount;
    protected boolean autoResumeLock = false; //it can't auto resume iff true
    // some other msg which need to show to user;
    protected String otherMsg = "";
    protected ErrorReason pauseReason;
    protected ErrorReason cancelReason;

    protected ErrorReason stateChangedReason;

    @SerializedName("c")
    protected long createTimestamp = System.currentTimeMillis();
    @SerializedName("pa")
    protected long pauseTimestamp = -1;
    @SerializedName("e")
    protected long endTimestamp = -1;

    /*
     * The following variables are for statistics
     * currentErrorRows/currentTotalRows: the row statistics of current sampling period
     * errorRows/totalRows/receivedBytes: cumulative measurement
     * totalTaskExcutorTimeMs: cumulative execution time of tasks
     */
    /*
     * Rows will be updated after txn state changed when txn state has been successfully changed.
     */
    @SerializedName("ce")
    protected long currentErrorRows = 0;
    @SerializedName("ct")
    protected long currentTotalRows = 0;
    @SerializedName("er")
    protected long errorRows = 0;
    @SerializedName("tr")
    protected long totalRows = 0;
    @SerializedName("u")
    protected long unselectedRows = 0;
    @SerializedName("rb")
    protected long receivedBytes = 0;
    @SerializedName("tt")
    protected long totalTaskExcutionTimeMs = 1; // init as 1 to avoid division by zero
    @SerializedName("cn")
    protected long committedTaskNum = 0;
    @SerializedName("at")
    protected long abortedTaskNum = 0;
    @SerializedName("tcs")
    protected long taskConsumeSecond = Config.routine_load_task_consume_second;
    @SerializedName("tts")
    protected long taskTimeoutSecond = Config.routine_load_task_timeout_second;

    // The tasks belong to this job
    protected List<RoutineLoadTaskInfo> routineLoadTaskInfoList = Lists.newArrayList();

    // this is the origin stmt of CreateRoutineLoadStmt, we use it to persist the RoutineLoadJob,
    // because we can not serialize the Expressions contained in job.
    @SerializedName("os")
    protected OriginStatementInfo origStmt;

    @SerializedName("warehouseId")
    protected long warehouseId = WarehouseManager.DEFAULT_WAREHOUSE_ID;

    @SerializedName("wcr")
    protected ComputeResource computeResource = WarehouseManager.DEFAULT_RESOURCE;

    protected QueryableReentrantReadWriteLock lock = new QueryableReentrantReadWriteLock(true);

    // Monotonically increased whenever `applyModifyJob` is called with a non-null
    // RoutineLoadDataSourceProperties (i.e. any ALTER ROUTINE LOAD that carries a data-source
    // clause), regardless of whether `modifyDataSourceProperties` actually mutated a field or
    // threw. The conservative bump is intentional: a spurious bump only costs one extra
    // scheduler refetch, while missing a bump could send stale-config fetch results into apply.
    // Used by refreshPartitionsIfNeeded() to detect mid-flight ALTER and discard a stale fetch.
    // Reads happen under read or write lock; writes happen under writeLock. Not persisted in the
    // checkpoint image - reinitialized to 0 on image load, then re-incremented for each
    // ALTER ROUTINE LOAD edit log entry replayed afterwards (so the post-restart value depends
    // on replay). The absolute value carries no meaning across restarts; only monotonic
    // comparison between a snapshot and its corresponding apply matters.
    protected long dataSourceConfigVersion = 0;
    // TODO(ml): error sample

    // save the latest 3 error log urls
    private Queue<String> errorLogUrls = EvictingQueue.create(3);

    // what the rounds of the coordinated execution mode carry over to the next ones; runtime only
    private final CoordinatedRoundState coordinatedRoundState = new CoordinatedRoundState();
    // Whether a round of the job took its slots in the coordinated execution mode on this FE. The executors of such
    // rounds may still hand their consumer group offsets on after a task that ran in the classic way, also after an
    // ALTER switched the job to the classic mode, so the classic tasks record the offsets their BEs commit; see
    // onClassicTaskCommitted. Runtime only: a new leader runs no executor of the old one.
    private volatile boolean coordinatedRoundsStarted = false;
    // The last coordinated round whose data is written while too many rounds waited to commit or to become visible
    // for its next round to start, with the offsets that round starts from: it starts as soon as one of them commits
    // or becomes visible, see resumeCoordinatedRounds. Guarded by the job lock.
    private RoutineLoadTaskInfo waitingRound;
    private Map<Integer, Long> waitingRoundNextOffsets;

    protected boolean isTypeRead = false;

    public void setTypeRead(boolean isTypeRead) {
        this.isTypeRead = isTypeRead;
    }

    public RoutineLoadJob() {
        computeResource = WarehouseManager.DEFAULT_RESOURCE;
    }

    public RoutineLoadJob(long id, LoadDataSourceType type) {
        this.id = id;
        this.dataSourceType = type;
    }

    public RoutineLoadJob(Long id, String name,
                          long dbId, long tableId, LoadDataSourceType dataSourceType) {
        this(id, dataSourceType);
        this.name = name;
        this.dbId = dbId;
        this.tableId = tableId;
        this.authCode = 0;

        if (ConnectContext.get() != null) {
            SessionVariable var = ConnectContext.get().getSessionVariable();
            sessionVariables.put(SessionVariable.SQL_MODE, Long.toString(var.getSqlMode()));
            sessionVariables.put(SessionVariable.EXEC_MEM_LIMIT, Long.toString(var.getMaxExecMemByte()));
            sessionVariables.put(SessionVariable.LOAD_TRANSMISSION_COMPRESSION_TYPE, var.getloadTransmissionCompressionType());
        } else {
            sessionVariables.put(SessionVariable.SQL_MODE, String.valueOf(SqlModeHelper.MODE_DEFAULT));
            sessionVariables.put(SessionVariable.EXEC_MEM_LIMIT, Long.toString(SessionVariable.DEFAULT_EXEC_MEM_LIMIT));
        }
    }

    @Override
    public long getCurrentWarehouseId() {
        return warehouseId;
    }

    @Override
    public boolean isFinal() {
        return state.isFinalState();
    }

    @Override
    public long getFinishTimestampMs() {
        return getEndTimestamp();
    }

    protected void setOptional(CreateRoutineLoadStmt stmt) throws StarRocksException {
        if (stmt.getRoutineLoadDesc() != null) {
            setRoutineLoadDesc(stmt.getRoutineLoadDesc());
        }
        if (stmt.getDesiredConcurrentNum() != -1) {
            this.desireTaskConcurrentNum = stmt.getDesiredConcurrentNum();
        }
        if (stmt.getMaxErrorNum() != -1) {
            this.maxErrorNum = stmt.getMaxErrorNum();
        }
        this.maxFilterRatio = stmt.getMaxFilterRatio();
        if (stmt.getMaxBatchIntervalS() != -1) {
            this.taskSchedIntervalS = stmt.getMaxBatchIntervalS();
        }
        if (stmt.getMaxBatchRows() != -1) {
            this.maxBatchRows = stmt.getMaxBatchRows();
        }
        jobProperties.put(LoadStmt.LOG_REJECTED_RECORD_NUM, String.valueOf(stmt.getLogRejectedRecordNum()));
        jobProperties.put(LoadStmt.PARTIAL_UPDATE, String.valueOf(stmt.isPartialUpdate()));
        jobProperties.put(LoadStmt.PARTIAL_UPDATE_MODE, String.valueOf(stmt.getPartialUpdateMode()));
        jobProperties.put(LoadStmt.TIMEZONE, stmt.getTimezone());
        jobProperties.put(LoadStmt.STRICT_MODE, String.valueOf(stmt.isStrictMode()));
        jobProperties.put(CreateRoutineLoadStmt.PAUSE_ON_FATAL_PARSE_ERROR, String.valueOf(stmt.isPauseOnFatalParseError()));
        if (stmt.getMergeConditionStr() != null) {
            jobProperties.put(LoadStmt.MERGE_CONDITION, stmt.getMergeConditionStr());
        }
        if (Strings.isNullOrEmpty(stmt.getFormat()) || stmt.getFormat().equals("csv")) {
            jobProperties.put(CreateRoutineLoadStmt.FORMAT, "csv");
            jobProperties.put(CreateRoutineLoadStmt.STRIP_OUTER_ARRAY, "false");
            jobProperties.put(CreateRoutineLoadStmt.JSONPATHS, "");
            jobProperties.put(CreateRoutineLoadStmt.JSONROOT, "");
            jobProperties.put(CreateRoutineLoadStmt.TRIMSPACE, stmt.isTrimspace() ? "true" : "false");
            jobProperties.put(CreateRoutineLoadStmt.ENCLOSE, Byte.toString(stmt.getEnclose()));
            jobProperties.put(CreateRoutineLoadStmt.ESCAPE, Byte.toString(stmt.getEscape()));
        } else if (stmt.getFormat().equals("json")) {
            jobProperties.put(CreateRoutineLoadStmt.FORMAT, "json");
            if (!Strings.isNullOrEmpty(stmt.getJsonPaths())) {
                jobProperties.put(CreateRoutineLoadStmt.JSONPATHS, stmt.getJsonPaths());
            } else {
                jobProperties.put(CreateRoutineLoadStmt.JSONPATHS, "");
            }
            if (!Strings.isNullOrEmpty(stmt.getJsonRoot())) {
                jobProperties.put(CreateRoutineLoadStmt.JSONROOT, stmt.getJsonRoot());
            } else {
                jobProperties.put(CreateRoutineLoadStmt.JSONROOT, "");
            }
            if (stmt.isStripOuterArray()) {
                jobProperties.put(CreateRoutineLoadStmt.STRIP_OUTER_ARRAY, "true");
            } else {
                jobProperties.put(CreateRoutineLoadStmt.STRIP_OUTER_ARRAY, "false");
            }
            if (!Strings.isNullOrEmpty(stmt.getEnvelope())) {
                jobProperties.put(CreateRoutineLoadStmt.ENVELOPE, stmt.getEnvelope());
            }
        } else if (stmt.getFormat().equals("avro")) {
            jobProperties.put(CreateRoutineLoadStmt.FORMAT, "avro");
            if (!Strings.isNullOrEmpty(stmt.getJsonPaths())) {
                jobProperties.put(CreateRoutineLoadStmt.JSONPATHS, stmt.getJsonPaths());
            } else {
                jobProperties.put(CreateRoutineLoadStmt.JSONPATHS, "");
            }
            this.confluentSchemaRegistryUrl = stmt.getConfluentSchemaRegistryUrl();
        } else {
            throw new StarRocksException("Invalid format type.");
        }

        taskConsumeSecond = stmt.getTaskConsumeSecond();
        taskTimeoutSecond = stmt.getTaskTimeoutSecond();
        // remembers which settings were given under a descriptive name, to report them under that name
        jobProperties.putAll(stmt.getDescriptivePropertyValues());
        // a new job always records its execution mode, so a later change of the default does not affect it
        jobProperties.put(RoutineLoadExecutionMode.PROPERTY, stmt.getExecutionMode().toPropertyValue());

        // set warehouse
        Map<String, String> prop = stmt.getJobProperties();
        if (prop.containsKey(PropertyAnalyzer.PROPERTIES_WAREHOUSE)) {
            String warehouseName = prop.get(PropertyAnalyzer.PROPERTIES_WAREHOUSE);
            jobProperties.put(PropertyAnalyzer.PROPERTIES_WAREHOUSE, warehouseName);

            Warehouse warehouse = GlobalStateMgr.getCurrentState().getWarehouseMgr().getWarehouseAllowNull(warehouseName);
            if (warehouse == null) {
                throw new StarRocksException("Warehouse " + warehouseName + " not exists.");
            }

            setWarehouseId(warehouse.getId());
        } else {
            setWarehouseId(ConnectContext.get().getCurrentWarehouseId());
        }
    }

    private void setRoutineLoadDesc(RoutineLoadDesc routineLoadDesc) {
        if (routineLoadDesc == null) {
            return;
        }
        if (routineLoadDesc.getColumnsInfo() != null) {
            ImportColumnsStmt columnsStmt = routineLoadDesc.getColumnsInfo();
            if (columnsStmt.getColumns() != null || !columnsStmt.getColumns().isEmpty()) {
                columnDescs = Lists.newArrayList();
                columnDescs.addAll(columnsStmt.getColumns());
            }
        }
        if (routineLoadDesc.getMetadata() != null) {
            metadata = routineLoadDesc.getMetadata();
        }
        if (routineLoadDesc.getWherePredicate() != null) {
            whereExpr = routineLoadDesc.getWherePredicate().getExpr();
        }
        if (routineLoadDesc.getColumnSeparator() != null) {
            columnSeparator = routineLoadDesc.getColumnSeparator();
        }
        if (routineLoadDesc.getRowDelimiter() != null) {
            rowDelimiter = routineLoadDesc.getRowDelimiter();
        }
        if (routineLoadDesc.getPartitionNames() != null) {
            PartitionRef partitionRef = routineLoadDesc.getPartitionNames();
            partitions = new PartitionNames(partitionRef.isTemp(), partitionRef.getPartitionNames(), partitionRef.getPos());
        }
    }

    public String getConfluentSchemaRegistryUrl() {
        return confluentSchemaRegistryUrl;
    }

    public void setConfluentSchemaRegistryUrl(String confluentSchemaRegistryUrl) {
        this.confluentSchemaRegistryUrl = confluentSchemaRegistryUrl;
    }

    @Override
    public long getId() {
        return id;
    }

    protected void readLock() {
        lock.sharedLockDetectingSlowLock(Config.slow_lock_threshold_ms, TimeUnit.MILLISECONDS);
    }

    protected void readUnlock() {
        lock.sharedUnlock();
    }

    protected void writeLock() {
        lock.exclusiveLockDetectingSlowLock(Config.slow_lock_threshold_ms, TimeUnit.MILLISECONDS);
    }

    protected void writeUnlock() {
        lock.exclusiveUnlock();
    }

    public long getTaskConsumeSecond() {
        return taskConsumeSecond;
    }

    public long getTaskTimeoutSecond() {
        return taskTimeoutSecond;
    }

    public boolean isTrimspace() {
        return Boolean.parseBoolean(jobProperties.getOrDefault(CreateRoutineLoadStmt.TRIMSPACE, "false"));
    }

    public byte getEnclose() {
        return Byte.parseByte(jobProperties.getOrDefault(CreateRoutineLoadStmt.ENCLOSE, "0"));
    }

    public byte getEscape() {
        return Byte.parseByte(jobProperties.getOrDefault(CreateRoutineLoadStmt.ESCAPE, "0"));
    }

    public String getName() {
        return name;
    }

    public long getDbId() {
        return dbId;
    }

    public void setOtherMsg(String otherMsg) {
        this.otherMsg = String.format("[%s] %s", LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")),
                Strings.nullToEmpty(otherMsg));
    }

    public void clearOtherMsg() {
        this.otherMsg = "";
    }

    public String getDbFullName() throws MetaNotFoundException {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (db == null) {
            throw new MetaNotFoundException("Database " + dbId + "has been deleted");
        }
        return db.getFullName();
    }

    public long getTableId() {
        return tableId;
    }

    public String getTableName() throws MetaNotFoundException {
        Database database = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (database == null) {
            throw new MetaNotFoundException("Database " + dbId + "has been deleted");
        }
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(database.getId(), tableId);
        if (table == null) {
            throw new MetaNotFoundException("Failed to find table " + tableId + " in db " + dbId);
        }
        return table.getName();
    }

    public JobState getState() {
        return state;
    }

    public boolean isUnstable() {
        return state == JobState.RUNNING && substate == JobSubstate.UNSTABLE;
    }

    public long getAuthCode() {
        return authCode;
    }

    public long getCreateTimestamp() {
        return createTimestamp;
    }

    public long getPauseTimestamp() {
        return pauseTimestamp;
    }

    public long getEndTimestamp() {
        return endTimestamp;
    }

    public String getDataSourceTypeName() {
        return dataSourceType.name();
    }

    public String getPauseReason() {
        return pauseReason == null ? "" : pauseReason.toString();
    }

    public String getOtherMsg() {
        return otherMsg;
    }

    public PartitionNames getPartitions() {
        return partitions;
    }

    public List<ImportColumnDesc> getColumnDescs() {
        return columnDescs;
    }

    public ImportMetadataStmt getMetadata() {
        return metadata;
    }

    public Expr getWhereExpr() {
        return whereExpr;
    }

    public ColumnSeparator getColumnSeparator() {
        return columnSeparator;
    }

    public RowDelimiter getRowDelimiter() {
        return rowDelimiter;
    }

    public boolean isStrictMode() {
        String value = jobProperties.get(LoadStmt.STRICT_MODE);
        if (value == null) {
            return DEFAULT_STRICT_MODE;
        }
        return Boolean.valueOf(value);
    }

    public boolean isPauseOnFatalParseError() {
        String value = jobProperties.get(CreateRoutineLoadStmt.PAUSE_ON_FATAL_PARSE_ERROR);
        if (value == null) {
            return DEFAULT_PAUSE_ON_FATAL_PARSE_ERROR;
        }
        return Boolean.valueOf(value);
    }

    public String getTimezone() {
        String value = jobProperties.get(LoadStmt.TIMEZONE);
        if (value == null) {
            return TimeUtils.DEFAULT_TIME_ZONE;
        }
        return value;
    }

    public boolean isPartialUpdate() {
        String value = jobProperties.get(LoadStmt.PARTIAL_UPDATE);
        if (value == null) {
            return false;
        }
        return Boolean.valueOf(value);
    }

    public String getPartialUpdateMode() {
        // RoutineLoad job only support row mode.
        return "row";
    }

    public RoutineLoadProgress getProgress() {
        return progress;
    }

    public RoutineLoadProgress getTimestampProgress() {
        return timestampProgress;
    }

    protected abstract String getSourceProgressString();

    protected abstract String getSourceLagString(String progressJsonStr);

    public double getMaxFilterRatio() {
        return maxFilterRatio;
    }

    public long getMaxBatchRows() {
        return maxBatchRows;
    }

    public long getLogRejectedRecordNum() {
        String v = jobProperties.get(LoadStmt.LOG_REJECTED_RECORD_NUM);
        if (v == null) {
            return 0;
        } else {
            return Long.valueOf(v);
        }
    }

    public long getTaskSchedIntervalS() {
        return taskSchedIntervalS;
    }

    public RoutineLoadExecutionMode getExecutionMode() {
        return RoutineLoadExecutionMode.fromJobProperty(jobProperties.get(RoutineLoadExecutionMode.PROPERTY));
    }

    // the load interval in milliseconds, which keeps a sub-second load_interval of a coordinated job
    public long getLoadIntervalMs() {
        return RoutineLoadPropertyNames.durationMs(jobProperties, RoutineLoadPropertyNames.LOAD_INTERVAL,
                taskSchedIntervalS);
    }

    // how long one round consumes at most, which keeps a sub-second max_consume_duration
    public long getMaxConsumeDurationMs() {
        return RoutineLoadPropertyNames.durationMs(jobProperties, RoutineLoadPropertyNames.MAX_CONSUME_DURATION,
                taskConsumeSecond);
    }

    CoordinatedRoundState getCoordinatedRoundState() {
        return coordinatedRoundState;
    }

    // called by a coordinated round once it took its slots, before its txn begins
    void markCoordinatedRoundStarted() {
        coordinatedRoundsStarted = true;
    }

    // The interval between two tasks of the classic execution mode. A job switched from the coordinated mode may keep
    // a shorter interval, which the classic mode runs at its own minimum.
    protected long getClassicTaskSchedIntervalMs() {
        return Math.max(taskSchedIntervalS, RoutineLoadExecutionMode.CLASSIC.getMinLoadIntervalSecond()) * 1000;
    }

    // The interval in whole seconds that the job runs at, which SHOW ROUTINE LOAD and SHOW CREATE ROUTINE LOAD give: a
    // classic job runs at least the classic minimum, also when it was switched from the coordinated mode.
    private long getEffectiveTaskSchedIntervalS() {
        return getExecutionMode() == RoutineLoadExecutionMode.COORDINATED ? taskSchedIntervalS
                : getClassicTaskSchedIntervalMs() / 1000;
    }

    public String getFormat() {
        String value = jobProperties.get(CreateRoutineLoadStmt.FORMAT);
        if (value == null) {
            return "csv";
        }
        return value;
    }

    public String getMergeCondition() {
        return jobProperties.get(LoadStmt.MERGE_CONDITION);
    }

    public boolean isStripOuterArray() {
        return Boolean.parseBoolean(jobProperties.get(CreateRoutineLoadStmt.STRIP_OUTER_ARRAY));
    }

    public String getJsonPaths() {
        String value = jobProperties.get(CreateRoutineLoadStmt.JSONPATHS);
        if (value == null) {
            return "";
        }
        return value;
    }

    public String getJsonRoot() {
        String value = jobProperties.get(CreateRoutineLoadStmt.JSONROOT);
        if (value == null) {
            return "";
        }
        return value;
    }

    public String getEnvelope() {
        String value = jobProperties.get(CreateRoutineLoadStmt.ENVELOPE);
        if (value == null) {
            return "";
        }
        return value;
    }

    public int getSizeOfRoutineLoadTaskInfoList() {
        readLock();
        try {
            return routineLoadTaskInfoList.size();
        } finally {
            readUnlock();
        }
    }

    public void setWarehouseId(long warehouseId) {
        this.warehouseId = warehouseId;
    }

    public long getWarehouseId() {
        return warehouseId;
    }

    public ComputeResource getComputeResource() {
        return computeResource;
    }

    // RoutineLoadScheduler will run this method at fixed interval, and renew the timeout tasks
    public void processTimeoutTasks() {
        writeLock();
        try {
            List<RoutineLoadTaskInfo> runningTasks = new ArrayList<>(routineLoadTaskInfoList);
            for (RoutineLoadTaskInfo routineLoadTaskInfo : runningTasks) {
                // a round executed in the coordinated way times out by itself and aborts its txn
                if (!routineLoadTaskInfo.isExecutedCoordinated() && routineLoadTaskInfo.isRunningTimeout()) {
                    // here we simply discard the timeout task and create a new one.
                    // the corresponding txn will be aborted by txn manager.
                    // and after renew, the previous task is removed from routineLoadTaskInfoList,
                    // so task can no longer be committed successfully.
                    // the already committed task will not be handled here.
                    RoutineLoadTaskInfo newTask =
                            unprotectRenewTask(System.currentTimeMillis() + getClassicTaskSchedIntervalMs(),
                                    routineLoadTaskInfo);
                    GlobalStateMgr.getCurrentState().getRoutineLoadMgr()
                            .releaseBeTaskSlot(routineLoadTaskInfo.getWarehouseId(),
                                    routineLoadTaskInfo.getJobId(), routineLoadTaskInfo.getBeId());
                    GlobalStateMgr.getCurrentState().getRoutineLoadTaskScheduler().addTaskInQueue(newTask);
                    LOG.warn(
                            "routine load task [job name {}, task id {}] timeout, remove old task and generate new one",
                            name, routineLoadTaskInfo.getId().toString());
                }
            }
        } finally {
            writeUnlock();
        }
    }

    abstract void divideRoutineLoadJob(int currentConcurrentTaskNum) throws StarRocksException;

    public int calculateCurrentConcurrentTaskNum() throws MetaNotFoundException {
        return 0;
    }

    public boolean containsTask(UUID taskId) {
        readLock();
        try {
            return routineLoadTaskInfoList.stream()
                    .anyMatch(entity -> entity.getId().equals(taskId));
        } finally {
            readUnlock();
        }
    }

    /**
     * Runs {@code action} under the job's write lock if {@code task} is still in this job's task list, and returns
     * false without running it once the task has left the list.
     * <p>
     * The task scheduler hands a BE slot to a task, and gives back the slot of a task it failed to submit, through
     * this. A task holds its slot while it is in the list, and the code that removes it from the list under this
     * lock gives the slot back: clearTasks() when the job is paused, stopped or rescheduled, and the paths that
     * renew the task. So a slot handed to a task that has left the list would never be given back, and giving back
     * the slot of such a task would give it back twice.
     */
    boolean runIfTaskInJob(RoutineLoadTaskInfo task, Runnable action) {
        writeLock();
        try {
            // clearTasks() reads the beId of the task objects in the list, so look for this very object
            if (routineLoadTaskInfoList.stream().noneMatch(entity -> entity == task)) {
                return false;
            }
            action.run();
            return true;
        } finally {
            writeUnlock();
        }
    }

    // All of private method could not be call without lock
    private void checkStateTransform(JobState desireState) throws StarRocksException {
        switch (state) {
            case PAUSED:
                if (desireState == JobState.PAUSED) {
                    throw new DdlException("Could not transform " + state + " to " + desireState);
                }
                break;
            case STOPPED:
            case CANCELLED:
                throw new DdlException("Could not transform " + state + " to " + desireState);
            default:
                break;
        }
    }

    // if rate of error data is more than max_filter_ratio, pause job
    protected void updateProgress(RLTaskTxnCommitAttachment attachment) throws StarRocksException {
        updateNumOfData(attachment.getTotalRows(), attachment.getFilteredRows(), attachment.getUnselectedRows(),
                attachment.getReceivedBytes(), attachment.getTaskExecutionTimeMs(),
                false /* not replay */);
    }

    private void updateNumOfData(long numOfTotalRows, long numOfErrorRows, long unselectedRows, long receivedBytes,
                                 long taskExecutionTime, boolean isReplay) throws StarRocksException {
        this.totalRows += numOfTotalRows;
        this.errorRows += numOfErrorRows;
        this.unselectedRows += unselectedRows;
        this.receivedBytes += receivedBytes;
        this.totalTaskExcutionTimeMs += taskExecutionTime;

        if (MetricRepo.hasInit && !isReplay) {
            MetricRepo.COUNTER_ROUTINE_LOAD_ROWS.increase(numOfTotalRows);
            MetricRepo.COUNTER_ROUTINE_LOAD_ERROR_ROWS.increase(numOfErrorRows);
            MetricRepo.COUNTER_ROUTINE_LOAD_RECEIVED_BYTES.increase(receivedBytes);
        }

        // check error rate
        currentErrorRows += numOfErrorRows;
        currentTotalRows += numOfTotalRows;
        if (currentTotalRows > maxBatchRows * 10) {
            if (currentErrorRows > maxErrorNum) {
                LOG.info(new LogBuilder(LogKey.ROUTINE_LOAD_JOB, id)
                        .add("current_total_rows", currentTotalRows)
                        .add("current_error_rows", currentErrorRows)
                        .add("max_error_num", maxErrorNum)
                        .add("msg", "current error rows is more than max error num, begin to pause job")
                        .build());
                // if this is a replay thread, the update state should already be replayed by OP_CHANGE_ROUTINE_LOAD_JOB
                if (!isReplay) {
                    // remove all of task in jobs and change job state to paused
                    String errMsg =
                            String.format("Current error rows: %d is more than max error num: %d", currentErrorRows, maxErrorNum);
                    updateState(JobState.PAUSED,
                            new ErrorReason(InternalErrorCode.TOO_MANY_FAILURE_ROWS_ERR,
                                    ERR_TOO_MANY_ERROR_ROWS.formatErrorMsg(errMsg, "max_error_number")));
                }
            }

            if (LOG.isDebugEnabled()) {
                LOG.debug(new LogBuilder(LogKey.ROUTINE_LOAD_JOB, id)
                        .add("current_total_rows", currentTotalRows)
                        .add("current_error_rows", currentErrorRows)
                        .add("max_error_num", maxErrorNum)
                        .add("msg", "reset current total rows and current error rows "
                                + "when current total rows is more than base")
                        .build());
            }
            // reset currentTotalNum and currentErrorNum
            currentErrorRows = 0;
            currentTotalRows = 0;
        } else if (currentErrorRows > maxErrorNum) {
            LOG.info(new LogBuilder(LogKey.ROUTINE_LOAD_JOB, id)
                    .add("current_total_rows", currentTotalRows)
                    .add("current_error_rows", currentErrorRows)
                    .add("max_error_num", maxErrorNum)
                    .add("msg", "current error rows is more than max error num, begin to pause job")
                    .build());
            if (!isReplay) {
                // remove all of task in jobs and change job state to paused
                String errMsg =
                        String.format("Current error rows: %d is more than max error num: %d", currentErrorRows, maxErrorNum);
                updateState(JobState.PAUSED,
                        new ErrorReason(InternalErrorCode.TOO_MANY_FAILURE_ROWS_ERR,
                                ERR_TOO_MANY_ERROR_ROWS.formatErrorMsg(errMsg, "max_error_number")));
            }
            // reset currentTotalNum and currentErrorNum
            currentErrorRows = 0;
            currentTotalRows = 0;
        }
    }

    protected void replayUpdateProgress(RLTaskTxnCommitAttachment attachment) {
        try {
            updateNumOfData(attachment.getTotalRows(), attachment.getFilteredRows(), attachment.getUnselectedRows(),
                    attachment.getReceivedBytes(), attachment.getTaskExecutionTimeMs(), true /* is replay */);
        } catch (StarRocksException e) {
            LOG.error("should not happen", e);
        }
    }

    abstract RoutineLoadTaskInfo unprotectRenewTask(long timeToExecuteMs, RoutineLoadTaskInfo routineLoadTaskInfo);

    // called by the scheduler every time this job is scheduled, i.e. whenever it is in
    // NEED_SCHEDULE: the initial scheduling, after each resume, and on reschedules
    // (e.g. after a Kafka partition-count change).
    // derived class can override this.
    public void prepare() throws StarRocksException {
        this.computeResource = acquireComputeResource();
    }

    // Acquire a compute resource for this job's warehouse and return it WITHOUT mutating the
    // shared computeResource field. Only the scheduling path (prepare()) writes the field, so
    // validation-only callers (partition checks at CREATE/ALTER) acquire a local resource to
    // route their broker RPC to the right warehouse without racing the scheduler/refresh paths
    // that read computeResource under the job lock. An unavailable warehouse is rethrown as a
    // checked LoadException so that every caller handles it as a regular job/DDL failure: the
    // scheduler in particular only catches StarRocksException per job, and an escaping
    // RuntimeException would abort the whole scheduler round and stall all other routine load
    // jobs.
    protected ComputeResource acquireComputeResource() throws LoadException {
        final WarehouseManager warehouseManager = GlobalStateMgr.getCurrentState().getWarehouseMgr();
        final CRAcquireContext acquireContext = CRAcquireContext.of(this.warehouseId, this.computeResource);
        try {
            return warehouseManager.acquireComputeResource(acquireContext);
        } catch (ErrorReportException e) {
            throw new LoadException(e.getMessage(), e);
        }
    }

    // Pick the compute resource that the scheduler's partition-list RPC is routed through, WITHOUT
    // writing the shared computeResource field. The scheduler refreshes partitions in update()
    // before prepare() acquires the field, so a job not yet prepared on this leader (a new job, or
    // one restored from the image or journal) still holds its created or persisted resource,
    // initially CN group 0 of default_warehouse. If that group has no alive CN, e.g. when every CN
    // sits in other CN groups, the fetch fails and pauses the NEED_SCHEDULE job before prepare()
    // ever runs, and every RESUME fails the same way. So keep `current` only while it belongs to
    // this job's warehouse and still has an alive CN; otherwise acquire a local one.
    protected ComputeResource resolveFetchComputeResource(ComputeResource current) throws LoadException {
        if (!RunMode.isSharedDataMode()) {
            return current;
        }
        final WarehouseManager warehouseManager = GlobalStateMgr.getCurrentState().getWarehouseMgr();
        if (current != null && current.getWarehouseId() == warehouseId
                && warehouseManager.isResourceAvailable(current)) {
            return current;
        }
        return acquireComputeResource();
    }

    Coordinator.Factory getCoordinatorFactory() {
        return new DefaultCoordinator.Factory();
    }

    public TExecPlanFragmentParams plan(TUniqueId loadId, long txnId, String label, long beId)
            throws StarRocksException {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (db == null) {
            throw new MetaNotFoundException("db " + dbId + " does not exist");
        }

        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), this.tableId);
        if (table == null) {
            throw new MetaNotFoundException("table " + this.tableId + " does not exist");
        }

        StreamLoadMgr streamLoadManager = GlobalStateMgr.getCurrentState().getStreamLoadMgr();
        TExecPlanFragmentParams planParams = null;
        StreamLoadTask streamLoadTask;
        StreamLoadInfo info = StreamLoadInfo.fromRoutineLoadJob(this);
        info.setTxnId(txnId);
        PlannerMetaLocker locker = Load.lockTablesToPlan(db, (OlapTable) table, info.getColumnExprDescs(),
                info.getWhereExpr(), -1);
        try {

            Coordinator coord = null;
            if (Config.enable_pipeline_routine_load && beId != RoutineLoadTaskInfo.INVALID_BE_ID) {
                // Run this routine load task on the pipeline engine. Reuse LoadPlanner (ROUTINE_LOAD)
                // pinned to the task's assigned BE (which consumes Kafka/Pulsar into a StreamLoadPipe),
                // then materialize a single BE-local params blob (params.is_pipeline routes it to the
                // pipeline engine in StreamLoadOrchestrator). Same mechanism as classic stream load.
                // On any planning failure (e.g. the pinned BE transiently unavailable) fall back to
                // the legacy engine below rather than failing the task.
                try {
                    ConnectContext loadContext = Load.createLoadConnectContext(db.getFullName());
                    loadContext.getSessionVariable().setTimeZone(info.getTimezone());
                    // LoadPlanner/coordinator read the thread-local ConnectContext (unlike StreamLoadPlanner
                    // which binds internally); the routine load scheduler thread has none, so bind it here.
                    try (var scope = loadContext.bindScope()) {
                        // loadJobId = txnId: the StreamLoadTask is not created until planning succeeds
                        // (see below), so do not depend on its id here.
                        LoadPlanner loadPlanner = new LoadPlanner(txnId, loadId, txnId, db.getId(),
                                db.getFullName(), (OlapTable) table, info.isStrictMode(), info.getTimezone(),
                                info.isPartialUpdate(), loadContext, null,
                                info.getLoadMemLimit(), info.getExecMemLimit(), info.getNegative(), 1,
                                info.getColumnExprDescs(), info, label, info.getTimeout());
                        loadPlanner.setSyncStreamLoad(true);
                        loadPlanner.setPartialUpdateMode(info.getPartialUpdateMode());
                        loadPlanner.setSyncStreamLoadBackendId(beId);
                        loadPlanner.plan();
                        DefaultCoordinator routineLoadCoord =
                                (DefaultCoordinator) getCoordinatorFactory().createStreamLoadScheduler(loadPlanner);
                        planParams = routineLoadCoord.buildLocalStreamLoadParams();
                        // Carry over load-specific query options the LoadPlanner/JobSpec path omits
                        // (matching legacy StreamLoadPlanner).
                        planParams.query_options.setLoad_transmission_compression_type(
                                info.getTransmisionCompressionType());
                        planParams.query_options.setLog_rejected_record_num(info.getLogRejectedRecordNum());
                        // Honor table-level load-profile collection with the same collect-interval throttle
                        // the legacy StreamLoadPlanner applies, so a high-frequency routine load does not
                        // collect a full profile for every task.
                        boolean enableLoadProfile = ((OlapTable) table).enableLoadProfile();
                        if (Config.load_profile_collect_interval_second > 0
                                && System.currentTimeMillis() - ((OlapTable) table).getLastCollectProfileTime()
                                        < Config.load_profile_collect_interval_second * 1000) {
                            enableLoadProfile = false;
                        }
                        if (enableLoadProfile) {
                            planParams.query_options.setEnable_profile(true);
                            planParams.query_options.setLoad_profile_collect_second(
                                    Config.stream_load_profile_collect_threshold_second);
                            ((OlapTable) table).updateLastCollectProfileTime();
                        }
                        coord = routineLoadCoord;
                    }
                } catch (Exception e) {
                    LOG.warn("pipeline routine load planning failed for label {}, fall back to legacy engine: {}",
                            label, e.getMessage());
                    planParams = null;
                    coord = null;
                }
            }
            if (planParams == null) {
                StreamLoadPlanner planner = new StreamLoadPlanner(
                        Load.createLoadConnectContext(db.getFullName()), db, (OlapTable) table, info);
                planParams = planner.plan(loadId);
                coord = getCoordinatorFactory().createSyncStreamLoadScheduler(planner, planParams.getCoord());
            }

            planParams.query_options.setLoad_job_type(TLoadJobType.ROUTINE_LOAD);

            // Look up the txn before registering anything for the task: nothing unregisters what a failed plan
            // registered, so a query registered before this check would keep its coordinator in QeProcessorImpl until
            // the FE restarts. OlapTableSink found the txn while planning, but it can be gone by now: aborted, e.g. by
            // its timeout while plan waited for the table lock, then removed by LoadLabelCleaner.
            TransactionState txnState =
                    GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().getTransactionState(db.getId(), txnId);
            if (txnState == null) {
                throw new StarRocksException("txn does not exist: " + txnId);
            }

            // Register the task only after planning succeeded, so a plan failure (schema change in
            // flight, no available replica, pinned BE unavailable, ...) does not leave an orphan
            // StreamLoadTask registered in StreamLoadMgr.
            streamLoadTask = streamLoadManager.createLoadTaskWithoutLock(db, table, label, "", "",
                    taskTimeoutSecond * 1000, true, computeResource);
            streamLoadTask.setTxnId(txnId);
            streamLoadTask.setLabel(label);
            streamLoadTask.setTUniqueId(loadId);
            streamLoadTask.setCoordinator(coord);
            streamLoadTask.markLoadingStarted();

            QeProcessorImpl.INSTANCE.registerQuery(loadId, coord);

            planParams.setImport_label(txnState.getLabel());
            planParams.setDb_name(db.getFullName());
            planParams.setLoad_job_id(txnId);
        } finally {
            locker.unlock();
        }

        // Register the task after releasing the table lock. addLoadTask waits for the StreamLoadMgr write lock, whose
        // holder may wait for this table's lock (aborting a transaction takes it); with a table writer queued behind
        // the READ lock held here, neither could proceed.
        streamLoadManager.addLoadTask(streamLoadTask);

        LOG.info(new LogBuilder("routine load task create stream load task success").
                add("transactionId", txnId).
                add("label", label).
                add("streamLoadTaskId", streamLoadTask.getId()));

        return planParams;
    }

    // if task not exists, before aborted will reset the txn attachment to null, task will not be updated
    // if task pass the checker, task will be updated by attachment
    // *** Please do not call before individually. It must be combined use with after ***
    @Override
    public void beforeAborted(TransactionState txnState) throws TransactionException {
        if (LOG.isDebugEnabled()) {
            LOG.debug(new LogBuilder(LogKey.ROUTINE_LOAD_TASK, txnState.getLabel())
                    .add("txn_state", txnState)
                    .add("msg", "task before aborted")
                    .build());
        }
        executeBeforeCheck(txnState, TransactionStatus.ABORTED);
    }

    // if task not exists, before committed will throw exception, commit txn will failed
    // if task pass the checker, lock job will be locked
    // *** Please do not call before individually. It must be combined use with after ***
    @Override
    public void beforeCommitted(TransactionState txnState) throws TransactionException {
        if (LOG.isDebugEnabled()) {
            LOG.debug(new LogBuilder(LogKey.ROUTINE_LOAD_TASK, txnState.getLabel())
                    .add("txn_state", txnState)
                    .add("msg", "task before committed")
                    .build());
        }
        executeBeforeCheck(txnState, TransactionStatus.COMMITTED);
    }

    /*
     * try lock the write lock.
     * Make sure lock is released if any exception being thrown
     */
    private void executeBeforeCheck(TransactionState txnState, TransactionStatus transactionStatus)
            throws TransactionException {
        // this lock will be released in afterCommitted, afterAborted or onStateTransformAbandoned if no exception thrown
        writeLock();

        // task already pass the checker
        boolean passCheck = false;
        try {
            // check if task has been aborted
            Optional<RoutineLoadTaskInfo> routineLoadTaskInfoOptional =
                    routineLoadTaskInfoList.stream()
                            .filter(entity -> entity.getTxnId() == txnState.getTransactionId()).findFirst();
            if (!routineLoadTaskInfoOptional.isPresent()) {
                switch (transactionStatus) {
                    case COMMITTED:
                        throw new TransactionException("txn " + txnState.getTransactionId()
                                + " could not be " + transactionStatus
                                + " while task " + txnState.getLabel() + " has been aborted.");
                    default:
                        break;
                }
            } else if (transactionStatus == TransactionStatus.COMMITTED) {
                // A round that started from where the round before it stopped commits only after that round committed:
                // committing first would move the progress past it, and lose its data if it then aborted.
                RoutineLoadTaskInfo task = routineLoadTaskInfoOptional.get();
                CompletableFuture<Boolean> previous = task.getPreviousRoundCommitted();
                if (task.isRoundDoomed() || (previous != null && !Boolean.TRUE.equals(previous.getNow(null)))) {
                    throw new TransactionException("txn " + txnState.getTransactionId()
                            + " could not be committed while the routine load round before task "
                            + txnState.getLabel() + " has not committed");
                }
            }
            passCheck = true;
        } finally {
            if (!passCheck) {
                writeUnlock();
                LOG.debug("unlock write lock of routine load job before check: {}", id);
            }
        }
    }

    // txn already committed before calling afterCommitted
    // the task will be committed
    // check currentErrorRows > maxErrorRows
    // paused job or renew task
    // *** Please do not call after individually. It must be combined use with before ***
    @Override
    public void afterCommitted(TransactionState txnState) throws StarRocksException {
        long taskBeId = -1L;
        try {
            // find task in job
            Optional<RoutineLoadTaskInfo> routineLoadTaskInfoOptional = routineLoadTaskInfoList.stream().filter(
                    entity -> entity.getTxnId() == txnState.getTransactionId()).findFirst();
            if (routineLoadTaskInfoOptional.isPresent()) {
                RoutineLoadTaskInfo routineLoadTaskInfo = routineLoadTaskInfoOptional.get();
                taskBeId = routineLoadTaskInfo.getBeId();
                executeTaskOnTxnStatusChanged(routineLoadTaskInfo, txnState, TransactionStatus.COMMITTED, null);
                routineLoadTaskInfo.afterCommitted(txnState);
                if (routineLoadTaskInfo.isExecutedCoordinated()) {
                    onCoordinatedRoundCommitted(routineLoadTaskInfo, txnState.getTransactionId());
                } else if (coordinatedRoundsStarted) {
                    onClassicTaskCommitted(txnState);
                }
            }
            ++committedTaskNum;
            TableMetricsEntity entity = TableMetricsRegistry.getInstance().getMetricsEntity(tableId);
            entity.counterRoutineLoadCommittedTasksTotal.increase(1L);
            LOG.debug("routine load task committed. task id: {}, job id: {}", txnState.getLabel(), id);

            StreamLoadTask streamLoadTask = GlobalStateMgr.getCurrentState().getStreamLoadMgr().
                    getSyncSteamLoadTaskByTxnId(txnState.getTransactionId());
            if (streamLoadTask != null) {
                streamLoadTask.afterCommitted(txnState);
            }
        } catch (Throwable e) {
            LOG.warn("after committed failed", e);
            String errmsg = "be " + taskBeId + " commit task failed " + txnState.getLabel()
                    + " with error " + e.getMessage()
                    + " while transaction " + txnState.getTransactionId() + " has been committed";
            updateState(JobState.PAUSED, new ErrorReason(InternalErrorCode.INTERNAL_ERR, errmsg));
        } finally {
            // this lock is locked in executeBeforeCheck function
            writeUnlock();
            LOG.debug("unlock write lock of routine load job after committed: {}", id);
        }
    }

    // A coordinated round whose next round did not start once its data was written creates the next one as soon as it
    // commits, if the rounds committed before are all visible; otherwise when it becomes visible. A slow publish thus
    // holds back new rounds instead of piling them up. The limits of CoordinatedRoundState.canStartNextRound apply only
    // to starting a round: the rounds started already, up to MAX_UNCOMMITTED_ROUNDS + 1 of them, still commit when their
    // data is written, also while more than MAX_INVISIBLE_ROUNDS committed rounds wait to become visible.
    private void onCoordinatedRoundCommitted(RoutineLoadTaskInfo routineLoadTaskInfo, long txnId) {
        // how the round went for the parallelism follows once its executor asked the source, see onCoordinatedRoundPaced
        coordinatedRoundState.onRoundCommitted(txnId);
        // A committed round becomes visible, so it counts as a finished load now, as a load that FE commits through
        // GlobalTransactionMgr.commitPreparedTransaction does: neither a stop of the job, after which its callbacks
        // are gone, nor a new leader loses the count.
        if (MetricRepo.hasInit) {
            MetricRepo.COUNTER_LOAD_FINISHED.increase(1L);
        }
        routineLoadTaskInfo.getRoundCommitted().complete(true);
        resumeCoordinatedRounds();
        if (routineLoadTaskInfo.getNextRound() != null) {
            // the next round started when this one's data was written
            return;
        }
        if (state == JobState.RUNNING && coordinatedRoundState.isOnlyCommittedTxn(txnId)) {
            // Whether the source has more is asked only for the round created here: the commit runs under the table
            // lock, which most commits, those whose next round started already, release sooner without it.
            renewCoordinatedRound(routineLoadTaskInfo, isBehindAfter(routineLoadTaskInfo));
        }
    }

    /**
     * Called by a committed coordinated round, whose instances stopped consuming at {@code consumeEndMs}, once it knows
     * whether the job caught up with its source, which it asks the source while it commits so as not to delay the
     * commit. The parallelism and the length of the next rounds follow; a round that could not tell counts neither
     * way. A round that was taken as caught up when its data was written started its next round a window after it, see
     * shortRoundDelayMs: if the source holds more after all, that round is due now.
     */
    void onCoordinatedRoundPaced(RoutineLoadTaskInfo round, long consumeEndMs) {
        Boolean caughtUp = round.getCaughtUpAfterRound();
        coordinatedRoundState.onRoundCatchUp(caughtUp, consumeEndMs);
        if (caughtUp == null) {
            return;
        }
        coordinatedRoundState.onRoundPaced(caughtUp, round.isFarBehindAfterRound(), round.getRoundRowsPerSecond(),
                round.getRoundBytesPerSecond());
        RoutineLoadTaskInfo next = round.getNextRound();
        if (!caughtUp && next != null) {
            next.advanceTimeToExecute(System.currentTimeMillis());
        }
    }

    /**
     * Called by a coordinated round once its instances finished and its data is written, before it commits: starts the
     * next round from where this one stopped, so that it consumes while this one waits to commit, unless too many
     * rounds wait already, in which case the next round starts as soon as one of them commits or becomes visible. The
     * rounds commit in their order, and a round aborts with the one before it.
     */
    void onCoordinatedRoundWritten(RoutineLoadTaskInfo round, Map<Integer, Long> nextOffsets) {
        writeLock();
        try {
            // A round the job dropped meanwhile, by a pause, a reschedule, a leader change or the txn manager aborting
            // its txn, can no longer commit: nothing would take it out of the rounds that wait to commit again, and
            // the next rounds would find the pipeline full.
            if (state != JobState.RUNNING || !routineLoadTaskInfoList.contains(round)) {
                return;
            }
            coordinatedRoundState.onRoundWritten(round.getTxnId());
            if (round.isRoundDoomed() || round.getNextRound() != null) {
                return;
            }
            if (!coordinatedRoundState.canStartNextRound()) {
                waitingRound = round;
                waitingRoundNextOffsets = nextOffsets;
                return;
            }
            startNextRound(round, nextOffsets);
        } finally {
            writeUnlock();
        }
    }

    /**
     * Starts the round after the round that waits for one, see waitingRound, once the rounds before it let it: when one
     * of them committed or became visible. Without this, the next round would start only when the waiting round itself
     * commits, after all the rounds before it, and the source would pile up meanwhile. Called under the write lock.
     */
    @VisibleForTesting
    void resumeCoordinatedRounds() {
        RoutineLoadTaskInfo round = waitingRound;
        if (round == null) {
            return;
        }
        if (state != JobState.RUNNING || round.isRoundDoomed() || round.getNextRound() != null
                || !routineLoadTaskInfoList.contains(round)) {
            clearWaitingRound();
            return;
        }
        if (!coordinatedRoundState.canStartNextRound()) {
            return;
        }
        Map<Integer, Long> nextOffsets = waitingRoundNextOffsets;
        clearWaitingRound();
        startNextRound(round, nextOffsets);
    }

    private void clearWaitingRound() {
        waitingRound = null;
        waitingRoundNextOffsets = null;
    }

    /**
     * Starts the round after {@code round} from {@code nextOffsets}; called under the write lock. While the job is
     * behind, the next round starts at once, or a window after a short round, see shortRoundDelayMs, without waiting
     * for the source to show new data; once caught up, after the load interval, when it checks for new data, or after
     * the backoff of consecutive failures.
     */
    private void startNextRound(RoutineLoadTaskInfo round, Map<Integer, Long> nextOffsets) {
        // The committed progress may not cover the round yet, so whether the source has more data is measured from
        // where the next round starts.
        boolean hasMoreData = !round.isRoundReachedEnd() || hasMoreDataBeyond(round, nextOffsets);
        long delayMs = hasMoreData ? shortRoundDelayMs(round)
                : coordinatedRoundState.getEffectiveIntervalMs(getLoadIntervalMs(), getMaxConsumeDurationMs());
        RoutineLoadTaskInfo next = unprotectStartNextRound(System.currentTimeMillis() + delayMs, round, nextOffsets);
        next.setBehindSource(hasMoreData);
        GlobalStateMgr.getCurrentState().getRoutineLoadTaskScheduler().addTaskInQueue(next);
    }

    /**
     * Creates the round that starts from where {@code round} stopped, at {@code nextOffsets} for the partitions it
     * consumed, links it to {@code round} and adds it to the job, keeping {@code round} until it commits.
     */
    RoutineLoadTaskInfo unprotectStartNextRound(long timeToExecuteMs, RoutineLoadTaskInfo round,
                                                Map<Integer, Long> nextOffsets) {
        throw new UnsupportedOperationException("only a Kafka routine load job runs coordinated rounds");
    }

    /**
     * Creates the round that tries {@code aborted} again from where it began, after {@code previous}, the round it
     * started from, which has not committed yet; called under the write lock. It takes the place of {@code aborted}
     * as the round that started from {@code previous}, so that it commits after it, and aborts with it.
     */
    RoutineLoadTaskInfo unprotectRetryRound(long timeToExecuteMs, RoutineLoadTaskInfo previous,
                                            RoutineLoadTaskInfo aborted) {
        throw new UnsupportedOperationException("only a Kafka routine load job runs coordinated rounds");
    }

    // The round that {@code round} started from, while it is in the job and has neither committed nor aborted; null
    // when there is no such round.
    private RoutineLoadTaskInfo findPendingPreviousRound(RoutineLoadTaskInfo round) {
        CompletableFuture<Boolean> previous = round.getPreviousRoundCommitted();
        if (previous == null || previous.isDone()) {
            return null;
        }
        for (RoutineLoadTaskInfo task : routineLoadTaskInfoList) {
            if (task.getRoundCommitted() == previous) {
                return task;
            }
        }
        return null;
    }

    // whether the cached latest offsets of the source are beyond where the round after {@code round} starts
    boolean hasMoreDataBeyond(RoutineLoadTaskInfo round, Map<Integer, Long> nextOffsets) {
        return false;
    }

    // Whether the job is behind after a round: the round stopped at its consume time or size limit with data left, or
    // the cached latest offsets of the source are beyond the progress. The cache alone would miss what arrived while
    // the round consumed, since it is refreshed when a round is scheduled.
    private boolean isBehindAfter(RoutineLoadTaskInfo round) {
        return !round.isRoundReachedEnd() || hasMoreDataToConsume();
    }

    /**
     * Returns how long the round after {@code round} waits while the source has more data: a round that consumed only
     * about as long as a window's data takes and left the job caught up is followed a window after it started, so that
     * the rounds commit as often as with whole windows; otherwise the next round starts at once, also after a round
     * shortened for the ingestion slowdown of the target table.
     */
    private long shortRoundDelayMs(RoutineLoadTaskInfo round) {
        if (!round.isRoundDrainSized() || round.getRoundStartMs() <= 0
                || !Boolean.TRUE.equals(round.getCaughtUpAfterRound())) {
            return 0;
        }
        // the next round is due a window after this one started consuming, less the time this one took from being due
        // to consuming (scheduling, its transaction and its plan), which the next one takes too
        long startupMs = round.getTimeToExecuteMs() > 0
                ? Math.min(MAX_ROUND_STARTUP_MS, Math.max(0, round.getRoundStartMs() - round.getTimeToExecuteMs())) : 0;
        return Math.max(0, round.getRoundStartMs() + getMaxConsumeDurationMs() - startupMs
                - System.currentTimeMillis());
    }

    private void renewCoordinatedRound(RoutineLoadTaskInfo routineLoadTaskInfo, boolean hasMoreData) {
        if (routineLoadTaskInfo == waitingRound) {
            // the renewed round is the one it waited to start
            clearWaitingRound();
        }
        long delayMs = hasMoreData ? shortRoundDelayMs(routineLoadTaskInfo)
                : coordinatedRoundState.getEffectiveIntervalMs(getLoadIntervalMs(), getMaxConsumeDurationMs());
        RoutineLoadTaskInfo newRoutineLoadTaskInfo =
                unprotectRenewTask(System.currentTimeMillis() + delayMs, routineLoadTaskInfo);
        newRoutineLoadTaskInfo.setBehindSource(hasMoreData);
        GlobalStateMgr.getCurrentState().getRoutineLoadTaskScheduler().addTaskInQueue(newRoutineLoadTaskInfo);
    }

    // whether the cached latest offsets of the source are beyond the progress
    boolean hasMoreDataToConsume() {
        return false;
    }

    // Called under the job lock when a task that ran in the classic way committed, once the job ran coordinated rounds
    // on this FE, whose executors may still hand on what they consumed.
    void onClassicTaskCommitted(TransactionState txnState) {
    }

    @Override
    public void replayOnCommitted(TransactionState txnState) {
        Preconditions.checkNotNull(txnState.getTxnCommitAttachment(), txnState);
        replayUpdateProgress((RLTaskTxnCommitAttachment) txnState.getTxnCommitAttachment());
        this.committedTaskNum++;
        StreamLoadTask streamLoadTask = GlobalStateMgr.getCurrentState().getStreamLoadMgr().
                getSyncSteamLoadTaskByTxnId(txnState.getTransactionId());
        if (streamLoadTask != null) {
            streamLoadTask.replayOnCommitted(txnState);
        }
        LOG.debug("replay on committed: {}", txnState);
    }

    /*
     * the corresponding txn is visible, create a new task
     */
    @Override
    public void afterVisible(TransactionState txnState) {
        writeLock();
        try {
            coordinatedRoundState.onTxnVisible(txnState.getTransactionId());
            if (state != JobState.RUNNING) {
                // job is not running, nothing need to be done
                return;
            }

            StreamLoadTask streamLoadTask = GlobalStateMgr.getCurrentState().getStreamLoadMgr().
                    getSyncSteamLoadTaskByTxnId(txnState.getTransactionId());
            if (streamLoadTask != null) {
                streamLoadTask.afterVisible(txnState);
            }

            Optional<RoutineLoadTaskInfo> routineLoadTaskInfoOptional = routineLoadTaskInfoList.stream().filter(
                    entity -> entity.getTxnId() == txnState.getTransactionId()).findFirst();
            if (!routineLoadTaskInfoOptional.isPresent()) {
                // not find task in routineLoadTaskInfoList. this may happen in following case:
                //      After the txn of the task is COMMITTED, but before it becomes VISIBLE,
                //      the routine load job has been paused and then start again.
                //      The routineLoadTaskInfoList will be cleared when job being paused.
                //      So the task can not be found here.
                // This is a normal case, we just print a log here to observe.
                LOG.info("Can not find task with transaction {} after visible, job: {}", txnState.getTransactionId(),
                        id);
                return;
            }
            RoutineLoadTaskInfo routineLoadTaskInfo = routineLoadTaskInfoOptional.get();
            if (routineLoadTaskInfo.getTxnStatus() != TransactionStatus.COMMITTED) {
                // TODO(cmy): Normally, this should not happen. But for safe reason, just pause the job
                String msg = String.format(
                        "should not happen, we find that task %s is not COMMITTED when handling afterVisble. " +
                                "job id: %d, txn_id: %d, txn status: %s",
                        DebugUtil.printId(routineLoadTaskInfo.getId()), id, txnState.getTransactionId(),
                        routineLoadTaskInfo.getTxnStatus().name());
                LOG.warn(msg);
                try {
                    updateState(JobState.PAUSED, new ErrorReason(InternalErrorCode.IMPOSSIBLE_ERROR_ERR, msg));
                } catch (StarRocksException e) {
                    // should not happen
                    LOG.warn("failed to pause the job {}. this should not happen", id, e);
                }
                return;
            }

            try {
                routineLoadTaskInfo.afterVisible(txnState);
            } catch (StarRocksException e) {
                LOG.warn("failed to execute 'routineLoadTaskInfo.afterVisible', txnId {}, label {}. " +
                        "this should not happen", txnState.getTransactionId(), routineLoadTaskInfo.getLabel());
            }

            if (routineLoadTaskInfo.isExecutedCoordinated()) {
                resumeCoordinatedRounds();
                if (routineLoadTaskInfo.getNextRound() != null) {
                    // the next round started from it already
                    routineLoadTaskInfoList.remove(routineLoadTaskInfo);
                    return;
                }
                // a coordinated round that waited for the rounds committed before it; its slots are released
                renewCoordinatedRound(routineLoadTaskInfo, isBehindAfter(routineLoadTaskInfo));
                return;
            }

            // create new task
            long timeToExecuteMs;
            RLTaskTxnCommitAttachment rlTaskTxnCommitAttachment =
                    (RLTaskTxnCommitAttachment) txnState.getTxnCommitAttachment();
            // isProgressKeepUp returns false means there is too much data in kafka/pulsar stream,
            // we set timeToExecuteMs to now, so that data not accumulated in kafka/pulsar
            if (!routineLoadTaskInfo.isProgressKeepUp(rlTaskTxnCommitAttachment.getProgress())) {
                timeToExecuteMs = System.currentTimeMillis();
            } else {
                timeToExecuteMs = System.currentTimeMillis() + getClassicTaskSchedIntervalMs();
            }
            RoutineLoadTaskInfo newRoutineLoadTaskInfo = unprotectRenewTask(timeToExecuteMs, routineLoadTaskInfo);
            GlobalStateMgr.getCurrentState().getRoutineLoadMgr().
                    releaseBeTaskSlot(routineLoadTaskInfo.getWarehouseId(),
                            routineLoadTaskInfo.getJobId(), routineLoadTaskInfo.getBeId());
            GlobalStateMgr.getCurrentState().getRoutineLoadTaskScheduler().addTaskInQueue(newRoutineLoadTaskInfo);
        } finally {
            writeUnlock();
        }
    }

    // the task is aborted when the correct number of rows is more than 0
    // be will abort txn when all of kafka data is wrong or total consume data is 0
    // txn will be aborted but progress will be update
    // progress will be update otherwise the progress will be hung
    // *** Please do not call after individually. It must be combined use with before ***
    @Override
    public void afterAborted(TransactionState txnState, String txnStatusChangeReasonString)
            throws StarRocksException {
        long taskBeId = -1L;
        try {
            StreamLoadTask streamLoadTask = GlobalStateMgr.getCurrentState().getStreamLoadMgr().
                    getSyncSteamLoadTaskByTxnId(txnState.getTransactionId());
            if (streamLoadTask != null) {
                streamLoadTask.afterAborted(txnState, txnStatusChangeReasonString);
            }

            // step0: find task in job
            Optional<RoutineLoadTaskInfo> routineLoadTaskInfoOptional = routineLoadTaskInfoList.stream().filter(
                    entity -> entity.getTxnId() == txnState.getTransactionId()).findFirst();
            TableMetricsEntity entity = TableMetricsRegistry.getInstance().getMetricsEntity(tableId);
            if (!routineLoadTaskInfoOptional.isPresent()) {
                //  The task of the timed-out transaction will be detected by the transaction checker thread
                //  and subsequently aborted. Here, we need to update the abortedTaskNum.
                ++abortedTaskNum;
                entity.counterRoutineLoadAbortedTasksTotal.increase(1L);
                // task will not be update when task has been aborted by fe
                return;
            }
            RoutineLoadTaskInfo routineLoadTaskInfo = routineLoadTaskInfoOptional.get();
            taskBeId = routineLoadTaskInfo.getBeId();
            // step1: job state will be changed depending on txnStatusChangeReasonString
            if (LOG.isDebugEnabled()) {
                LOG.debug(new LogBuilder(LogKey.ROUTINE_LOAD_TASK, txnState.getLabel())
                        .add("txn_id", txnState.getTransactionId())
                        .add("msg", "txn abort with reason " + txnStatusChangeReasonString)
                        .build());
            }
            routineLoadTaskInfo.afterAborted(txnState, txnStatusChangeReasonString);
            ++abortedTaskNum;
            entity.counterRoutineLoadAbortedTasksTotal.increase(1L);
            if (!CoordinatedRoundExecutor.NO_DATA_CONSUMED.equals(txnStatusChangeReasonString)) {
                setOtherMsg(txnStatusChangeReasonString);
            }
            TxnStatusChangeReason txnStatusChangeReason = null;
            if (txnStatusChangeReasonString != null) {
                txnStatusChangeReason =
                        TxnStatusChangeReason.fromString(txnStatusChangeReasonString);
                if (txnStatusChangeReason != null) {
                    switch (txnStatusChangeReason) {
                        case OFFSET_OUT_OF_RANGE:
                        case PAUSE:
                            String msg = "be " + taskBeId + " abort task "
                                    + "with reason: " + txnStatusChangeReasonString;
                            updateState(JobState.PAUSED,
                                    new ErrorReason(InternalErrorCode.TASKS_ABORT_ERR, msg));
                            return;
                        default:
                            break;
                    }
                }
                // TODO(ml): use previous be id depend on change reason
            }

            // check if BE explicitly marked this error as non-retryable
            RLTaskTxnCommitAttachment rlAttachment =
                    (RLTaskTxnCommitAttachment) txnState.getTxnCommitAttachment();
            if (rlAttachment != null && rlAttachment.isNonRetryable()) {
                String msg = "be " + taskBeId + " abort task "
                        + "with non-retryable reason: " + txnStatusChangeReasonString;
                updateState(JobState.PAUSED, new ErrorReason(InternalErrorCode.TASKS_ABORT_ERR, msg));
                return;
            }

            // step2: commit task , update progress, maybe create a new task
            executeTaskOnTxnStatusChanged(routineLoadTaskInfo, txnState, TransactionStatus.ABORTED,
                    txnStatusChangeReasonString);
        } catch (Exception e) {
            String msg =
                    "be " + taskBeId + " abort task " + txnState.getLabel() + " failed with error " + e.getMessage();
            updateState(JobState.PAUSED, new ErrorReason(InternalErrorCode.TASKS_ABORT_ERR, msg));
            LOG.warn(new LogBuilder(LogKey.ROUTINE_LOAD_JOB, id)
                    .add("task_id", txnState.getLabel())
                    .add("error_msg",
                            "change job state to paused when task has been aborted with error " + e.getMessage())
                    .build(), e);
        } finally {
            // this lock is locked in executeBeforeCheck function
            writeUnlock();
            LOG.debug("unlock write lock of routine load job after aborted: {}", id);
        }
    }

    // the transaction gave up the change that beforeCommitted or beforeAborted locked the job for, or the job was
    // stopped and left the callback registry meanwhile, so neither afterCommitted nor afterAborted will run to release
    // the lock
    @Override
    public void onStateTransformAbandoned(TransactionState txnState, TransactionStatus targetStatus) {
        // this lock is locked in executeBeforeCheck function
        writeUnlock();
        LOG.debug("unlock write lock of routine load job after abandoned change to {}: {}", targetStatus, id);
    }

    @Override
    public void replayOnAborted(TransactionState txnState) {
        // Attachment may be null if this task is aborted by FE.
        // For the aborted txn, we should check the cause of the error,
        // the detailed information is in the checkCommitInfo function.
        if (txnState.getTxnCommitAttachment() != null &&
                checkCommitInfo((RLTaskTxnCommitAttachment) txnState.getTxnCommitAttachment(),
                        txnState,
                        TxnStatusChangeReason.fromString(txnState.getReason()))) {
            replayUpdateProgress((RLTaskTxnCommitAttachment) txnState.getTxnCommitAttachment());
        }
        this.abortedTaskNum++;
        StreamLoadTask streamLoadTask = GlobalStateMgr.getCurrentState().getStreamLoadMgr().
                getSyncSteamLoadTaskByTxnId(txnState.getTransactionId());
        if (streamLoadTask != null) {
            streamLoadTask.replayOnAborted(txnState);
        }
        LOG.debug("replay on aborted: {}, has attachment: {}", txnState, txnState.getTxnCommitAttachment() == null);
    }

    private Optional<ErrorReason> shouldPauseOnTxnStateChange(String txnStatusChangeReasonStr) {
        TxnStatusChangeReason reason =
                TxnStatusChangeReason.fromString(txnStatusChangeReasonStr);
        if (reason == null) {
            return Optional.empty();
        }
        switch (reason) {
            case FILTERED_ROWS:
                return Optional.of(new ErrorReason(InternalErrorCode.TOO_MANY_FAILURE_ROWS_ERR,
                        ERR_TOO_MANY_ERROR_ROWS.formatErrorMsg(txnStatusChangeReasonStr, "max_filter_ratio")));
            case PARSE_ERROR:
                return !isPauseOnFatalParseError() ? Optional.empty() : Optional.of(
                        new ErrorReason(ERR_LOAD_DATA_PARSE_ERROR.getCode(),
                                ERR_LOAD_DATA_PARSE_ERROR.formatErrorMsg(txnStatusChangeReasonStr)));
            default:
                return Optional.empty();
        }
    }

    // check task exists or not before call method
    private void executeTaskOnTxnStatusChanged(RoutineLoadTaskInfo routineLoadTaskInfo, TransactionState txnState,
                                               TransactionStatus txnStatus, String txnStatusChangeReasonStr)
            throws StarRocksException {
        // step0: get progress from transaction state
        RLTaskTxnCommitAttachment rlTaskTxnCommitAttachment =
                (RLTaskTxnCommitAttachment) txnState.getTxnCommitAttachment();
        if (rlTaskTxnCommitAttachment == null) {
            if (LOG.isDebugEnabled()) {
                LOG.debug(new LogBuilder(LogKey.ROUTINE_LOAD_TASK, routineLoadTaskInfo.getId())
                        .add("job_id", routineLoadTaskInfo.getJobId())
                        .add("txn_id", routineLoadTaskInfo.getTxnId())
                        .add("msg", "commit task will be ignore when attachment txn of task is null,"
                                + " maybe task was aborted by master when timeout")
                        .build());
            }
        } else if (checkCommitInfo(rlTaskTxnCommitAttachment, txnState,
                TxnStatusChangeReason.fromString(txnStatusChangeReasonStr))) {
            // step2: update job progress
            updateProgress(rlTaskTxnCommitAttachment);
        }

        if (rlTaskTxnCommitAttachment != null && !Strings.isNullOrEmpty(rlTaskTxnCommitAttachment.getErrorLogUrl())) {
            errorLogUrls.add(rlTaskTxnCommitAttachment.getErrorLogUrl());
        }

        routineLoadTaskInfo.setTxnStatus(txnStatus);

        Optional<ErrorReason> pauseOptional = shouldPauseOnTxnStateChange(txnStatusChangeReasonStr);
        if (pauseOptional.isPresent()) {
            updateState(JobState.PAUSED, pauseOptional.get());
            LOG.warn(
                    "routine load task [job name {}, task id {}] aborted because of {}, change state to PAUSED",
                    name, routineLoadTaskInfo.getId().toString(), txnStatusChangeReasonStr);
            return;
        }

        if (state == JobState.RUNNING) {
            if (txnStatus == TransactionStatus.ABORTED) {
                long delayMs;
                boolean noData = CoordinatedRoundExecutor.NO_DATA_CONSUMED.equals(txnStatusChangeReasonStr);
                if (routineLoadTaskInfo.isExecutedCoordinated()) {
                    abortNextRounds(routineLoadTaskInfo, noData);
                }
                // With a sub-second interval a persistent error would be retried several times a second, so a failed
                // round backs off, including when later rounds already began. A round that found no data is no failure,
                // and neither is one aborted with the round before it, which counted already.
                if (routineLoadTaskInfo.isExecutedCoordinated() && !noData && !routineLoadTaskInfo.isRoundDoomed()
                        && !CoordinatedRoundExecutor.PREVIOUS_ROUND_ABORTED.equals(txnStatusChangeReasonStr)) {
                    // a round that ran out of time, by its own deadline or by the transaction's, backs off less
                    boolean timedOut = routineLoadTaskInfo.isRoundTimedOut()
                            || DatabaseTransactionMgr.TXN_TIMEOUT_BY_MANAGER.equals(txnStatusChangeReasonStr);
                    coordinatedRoundState.onRoundFailed(timedOut, routineLoadTaskInfo.getRoundConsumeMs());
                }
                if (!routineLoadTaskInfo.isExecutedCoordinated()) {
                    // a coordinated round released its slots when its instances finished
                    GlobalStateMgr.getCurrentState().getRoutineLoadMgr()
                            .releaseBeTaskSlot(routineLoadTaskInfo.getWarehouseId(),
                                    routineLoadTaskInfo.getJobId(), routineLoadTaskInfo.getBeId());
                }
                if (routineLoadTaskInfo.isRoundSuperseded()) {
                    // An earlier abort already replaced this round and all the rounds that depend on it.
                    routineLoadTaskInfoList.remove(routineLoadTaskInfo);
                    return;
                }
                // The round before it may be written but not committed yet. The committed progress does not count that
                // round, so starting the job over from it would load the data of that round twice once it commits:
                // the round is tried again from where it began instead, after that round.
                RoutineLoadTaskInfo pendingRound = findPendingPreviousRound(routineLoadTaskInfo);
                if (routineLoadTaskInfo.isExecutedCoordinated()) {
                    delayMs = coordinatedRoundState.getEffectiveIntervalMs(getLoadIntervalMs(), getMaxConsumeDurationMs());
                } else {
                    delayMs = getClassicTaskSchedIntervalMs();
                }
                RoutineLoadTaskInfo newRoutineLoadTaskInfo;
                if (pendingRound != null) {
                    newRoutineLoadTaskInfo = unprotectRetryRound(System.currentTimeMillis() + delayMs, pendingRound,
                            routineLoadTaskInfo);
                    // a round that found no data waits for new data, as a renewed one does
                    newRoutineLoadTaskInfo.setBehindSource(!noData && routineLoadTaskInfo.isBehindSource());
                    routineLoadTaskInfoList.remove(routineLoadTaskInfo);
                } else {
                    newRoutineLoadTaskInfo = unprotectRenewTask(System.currentTimeMillis() + delayMs,
                            routineLoadTaskInfo);
                }
                if (!noData) {
                    newRoutineLoadTaskInfo.setMsg("previous task aborted because of " + txnStatusChangeReasonStr,
                            true);
                }
                GlobalStateMgr.getCurrentState().getRoutineLoadTaskScheduler().addTaskInQueue(newRoutineLoadTaskInfo);
                LOG.warn(
                        "routine load task [job name {}, task id {}] aborted because of {}, remove old task and generate new one",
                        name, routineLoadTaskInfo.getId().toString(), txnStatusChangeReasonStr);
            } else if (txnStatus == TransactionStatus.COMMITTED) {
                // this txn is just COMMITTED, create new task when the this txn is VISIBLE
                // or if publish version task has some error, there will be lots of COMMITTED txns in GlobalTransactionMgr
            }
        }
    }

    /**
     * The transaction of a coordinated round aborted: no later round that depends on it can commit. Under the job
     * write lock, supersede and stop the entire suffix before any of its abort callbacks can run. The current callback
     * alone creates the retry or restart; dependent callbacks only clean up, in any order.
     */
    private void abortNextRounds(RoutineLoadTaskInfo round, boolean noData) {
        coordinatedRoundState.onRoundAborted(round.getTxnId(), !noData, System.currentTimeMillis());
        if (round == waitingRound) {
            // the job starts over from the committed progress instead
            clearWaitingRound();
        }
        round.getRoundCommitted().complete(false);
        for (RoutineLoadTaskInfo next = round.getNextRound(); next != null; next = next.getNextRound()) {
            if (!routineLoadTaskInfoList.contains(next)) {
                continue;
            }
            next.supersedeRound();
            next.doomRound(CoordinatedRoundExecutor.PREVIOUS_ROUND_ABORTED);
            if (next.getTxnId() == -1L) {
                routineLoadTaskInfoList.remove(next);
            }
        }
    }

    protected static void unprotectedCheckMeta(Database db, String tblName, RoutineLoadDesc routineLoadDesc)
            throws StarRocksException {
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), tblName);

        if (table instanceof MaterializedView) {
            throw new AnalysisException(String.format(
                    "The data of '%s' cannot be inserted because '%s' is a materialized view," +
                            "and the data of materialized view must be consistent with the base table.",
                    tblName, tblName));
        }

        if (!table.isOlapOrCloudNativeTable()) {
            throw new AnalysisException("Only olap/lake table support routine load");
        }

        if (routineLoadDesc == null) {
            return;
        }

        checkMetadataAliasCollision(table, routineLoadDesc.getMetadata());

        PartitionRef partitionNames = routineLoadDesc.getPartitionNames();
        if (partitionNames == null) {
            return;
        }

        // check partitions
        OlapTable olapTable = (OlapTable) table;
        for (String partName : partitionNames.getPartitionNames()) {
            if (olapTable.getPartition(partName, partitionNames.isTemp()) == null) {
                throw new DdlException("Partition " + partName + " does not exist");
            }
        }

        // columns will be checked when planing
    }

    // Rejects an INCLUDE METADATA alias that collides with a destination-table column. The alias becomes
    // a hidden source column, so a clash would shadow the table column; checked at CREATE and ALTER where
    // the table is available, so the job fails fast instead of failing every task at planning.
    private static void checkMetadataAliasCollision(Table table, ImportMetadataStmt metadata) throws DdlException {
        if (metadata == null || metadata.getItems() == null || !(table instanceof OlapTable)) {
            return;
        }
        for (ImportMetadataStmt.Item item : metadata.getItems()) {
            if (((OlapTable) table).getColumn(item.getAlias()) != null) {
                throw new DdlException("INCLUDE METADATA alias '" + item.getAlias()
                        + "' collides with a column of table " + table.getName());
            }
        }
    }

    public void updateState(JobState jobState, ErrorReason reason) throws StarRocksException {
        writeLock();
        try {
            unprotectUpdateState(jobState, reason);
        } finally {
            writeUnlock();
        }
    }

    public void replayUpdateState(JobState jobState, ErrorReason reason) {
        writeLock();
        try {
            transformState(jobState, reason);
        } finally {
            writeUnlock();
        }

        LOG.info(new LogBuilder(LogKey.ROUTINE_LOAD_JOB, id)
                .add("current_job_state", getState())
                .add("msg", "job state has been changed")
                .add("is replay", "true")
                .build());
    }

    protected void unprotectUpdateState(JobState jobState, ErrorReason reason) throws
            StarRocksException {
        LOG.info(new LogBuilder(LogKey.ROUTINE_LOAD_JOB, id)
                .add("current_job_state", getState())
                .add("desire_job_state", jobState)
                .add("msg", reason)
                .build());

        checkStateTransform(jobState);

        if (jobState != JobState.RUNNING) {
            GlobalStateMgr.getCurrentState().getEditLog().logOpRoutineLoadJob(new RoutineLoadOperation(id, jobState), wal -> {
                transformState(jobState, reason);
            });
        } else {
            transformState(jobState, reason);
        }

        if (MetricRepo.hasInit && JobState.PAUSED == jobState) {
            MetricRepo.COUNTER_ROUTINE_LOAD_PAUSED.increase(1L);
        }
        LOG.info(new LogBuilder(LogKey.ROUTINE_LOAD_JOB, id)
                .add("current_job_state", getState())
                .add("msg", "job state has been changed")
                .add("is replay", "false")
                .build());
    }

    private void transformState(JobState jobState, ErrorReason reason) {
        switch (jobState) {
            case RUNNING:
                executeRunning();
                break;
            case PAUSED:
                executePause(reason);
                LOG.warn("routine load job {}-{} changed to PAUSED with reason: {}", id, name, reason);
                break;
            case NEED_SCHEDULE:
                executeNeedSchedule();
                break;
            case STOPPED:
                executeStop();
                LOG.warn("routine load job {}-{} changed to STOPPED with reason: {}", id, name, reason);
                break;
            case CANCELLED:
                executeCancel(reason);
                LOG.warn("routine load job {}-{} changed to CANCELLED with reason: {}", id, name, reason);
                break;
            default:
                break;
        }

        if (state.isFinalState()) {
            GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().getCallbackFactory().removeCallback(id);
        }
    }

    private void executeRunning() {
        state = JobState.RUNNING;
    }

    private void executePause(ErrorReason reason) {
        // remove all of task in jobs and change job state to paused
        pauseReason = reason;
        state = JobState.PAUSED;
        pauseTimestamp = System.currentTimeMillis();
        clearTasks();
    }

    private void executeNeedSchedule() {
        state = JobState.NEED_SCHEDULE;
        pauseTimestamp = -1;
        clearTasks();
    }

    private void executeStop() {
        state = JobState.STOPPED;
        clearTasks();
        endTimestamp = System.currentTimeMillis();
        WarehouseIdleChecker.updateJobLastFinishTime(warehouseId, "RoutineLoad: name: " + name);
    }

    private void executeCancel(ErrorReason reason) {
        cancelReason = reason;
        state = JobState.CANCELLED;
        clearTasks();
        endTimestamp = System.currentTimeMillis();
        WarehouseIdleChecker.updateJobLastFinishTime(warehouseId, "RoutineLoad: name: " + name);
    }

    private void clearTasks() {
        for (RoutineLoadTaskInfo task : routineLoadTaskInfoList) {
            if (task.getBeId() != RoutineLoadTaskInfo.INVALID_BE_ID) {
                GlobalStateMgr.getCurrentState().getRoutineLoadMgr().
                        releaseBeTaskSlot(task.getWarehouseId(), task.getJobId(), task.getBeId());
            }
        }
        for (RoutineLoadTaskInfo task : routineLoadTaskInfoList) {
            // a round waiting for the one before it to commit stops waiting
            task.getRoundCommitted().complete(false);
        }
        routineLoadTaskInfoList.clear();
        clearWaitingRound();
        // a round still running cannot commit without its task; the job starts its rounds over when it resumes
        coordinatedRoundState.reset();
    }

    /**
     * Restore this job to its last durable state on leader demotion. RUNNING is the only in-memory-only
     * job state (the NEED_SCHEDULE -> RUNNING branch of unprotectUpdateState deliberately skips the
     * journal), so the durable copy of a healthy job is always NEED_SCHEDULE: map it back and drop the
     * leader-session task bookkeeping, and a re-elected leader in this same process re-divides the job
     * exactly like a restarted FE would. Without this, the job stays RUNNING with its queued tasks
     * already thrown away by demotion, and since only NEED_SCHEDULE jobs are divided, an idle job would
     * never produce tasks again. MUST NOT write the journal - it is already sealed when this runs.
     * Called from RoutineLoadScheduler.onStopped().
     */
    protected void resetToLastDurableStateOnDemotion() {
        writeLock();
        try {
            if (state == JobState.RUNNING) {
                executeNeedSchedule();
            }
        } finally {
            writeUnlock();
        }
    }

    public void update() throws StarRocksException {
        // check if db and table exist
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (db == null) {
            LOG.warn(new LogBuilder(LogKey.ROUTINE_LOAD_JOB, id)
                    .add("db_id", dbId)
                    .add("msg", "The database has been deleted. Change job state to cancelled").build());
            writeLock();
            try {
                if (!state.isFinalState()) {
                    unprotectUpdateState(JobState.CANCELLED,
                            new ErrorReason(InternalErrorCode.DB_ERR, "db " + dbId + "not exist"));
                }
                return;
            } finally {
                writeUnlock();
            }
        }

        // check table belong to database
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), tableId);
        if (table == null) {
            LOG.warn(new LogBuilder(LogKey.ROUTINE_LOAD_JOB, id).add("db_id", dbId)
                    .add("table_id", tableId)
                    .add("msg", "The table has been deleted change job state to cancelled").build());
            writeLock();
            try {
                if (!state.isFinalState()) {
                    unprotectUpdateState(JobState.CANCELLED,
                            new ErrorReason(InternalErrorCode.TABLE_ERR, "table not exist"));
                }
                return;
            } finally {
                writeUnlock();
            }
        }

        // check if partition has been changed
        refreshPartitionsIfNeeded();
    }

    /**
     * Refresh the per-job view of external partitions and trigger a reschedule if it changed.
     *
     * The default implementation runs the legacy `unprotectNeedReschedule` decision under the
     * per-job writeLock. Subclasses whose decision requires a slow external call (e.g. a BE
     * brpc to fetch broker metadata) should override this method and split the work into a
     * snapshot phase under readLock, a fetch phase under no per-job lock, and an apply phase
     * under writeLock that checks `dataSourceConfigVersion` to discard a stale result.
     *
     * Called by the single-threaded routine-load scheduler on each scheduler tick.
     */
    protected void refreshPartitionsIfNeeded() throws StarRocksException {
        writeLock();
        try {
            if (unprotectNeedReschedule()) {
                LOG.info(new LogBuilder(LogKey.ROUTINE_LOAD_JOB, id)
                        .add("msg", "Job need to be rescheduled")
                        .build());
                unprotectUpdateProgress();
                unprotectUpdateState(JobState.NEED_SCHEDULE, null);
            }
        } finally {
            writeUnlock();
        }
    }

    protected void unprotectUpdateProgress() {
    }

    protected boolean unprotectNeedReschedule() throws StarRocksException {
        return false;
    }

    public void setOrigStmt(OriginStatementInfo origStmt) {
        this.origStmt = origStmt;
    }

    public OriginStatementInfo getOrigStmt() {
        return origStmt;
    }

    // check the correctness of commit info
    protected abstract boolean checkCommitInfo(RLTaskTxnCommitAttachment rlTaskTxnCommitAttachment,
                                               TransactionState txnState,
                                               TxnStatusChangeReason txnStatusChangeReason);

    protected abstract String getStatistic();

    public List<String> getShowInfo() {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        Table tbl = null;
        if (db != null) {
            Locker locker = new Locker();
            locker.lockDatabase(db.getId(), LockType.READ);
            try {
                tbl = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), tableId);
            } finally {
                locker.unLockDatabase(db.getId(), LockType.READ);
            }
        }

        readLock();
        try {
            List<String> row = Lists.newArrayList();
            row.add(String.valueOf(id));
            row.add(name);
            row.add(TimeUtils.longToTimeString(createTimestamp));
            row.add(TimeUtils.longToTimeString(pauseTimestamp));
            row.add(TimeUtils.longToTimeString(endTimestamp));
            row.add(db == null ? String.valueOf(dbId) : db.getFullName());
            row.add(tbl == null ? String.valueOf(tableId) : tbl.getName());
            if (state == JobState.RUNNING) {
                row.add(substate == JobSubstate.STABLE ? state.name() : substate.name());
            } else {
                row.add(state.name());
            }
            row.add(dataSourceType.name());
            row.add(String.valueOf(getSizeOfRoutineLoadTaskInfoList()));
            row.add(jobPropertiesToJsonString());
            row.add(dataSourcePropertiesJsonToString());
            row.add(customPropertiesJsonToString());
            row.add(getStatistic());
            String progressJsonStr = getProgress().toJsonString();
            row.add(progressJsonStr);
            row.add(getTimestampProgress().toJsonString());
            switch (state) {
                case PAUSED:
                    row.add(pauseReason == null ? "" : pauseReason.toString());
                    break;
                case CANCELLED:
                    row.add(cancelReason == null ? "" : cancelReason.toString());
                    break;
                case RUNNING:
                    if (substate == JobSubstate.UNSTABLE) {
                        row.add(stateChangedReason == null ? "" : stateChangedReason.toString());
                    } else {
                        row.add("");
                    }
                    break;
                default:
                    row.add("");
            }
            // tracking url
            if (!errorLogUrls.isEmpty()) {
                row.add(Joiner.on(", ").join(errorLogUrls));
                row.add("select tracking_log from information_schema.load_tracking_logs where job_id=" + id);
            } else {
                row.add("");
                row.add("");
            }
            row.add(otherMsg);

            if (RunMode.getCurrentRunMode() == RunMode.SHARED_DATA) {
                try {
                    Warehouse warehouse = GlobalStateMgr.getCurrentState().getWarehouseMgr().getWarehouse(warehouseId);
                    row.add(warehouse.getName());
                } catch (Exception e) {
                    row.add(e.getMessage());
                }
            }
            row.add(getSourceProgressString());
            row.add(getSourceLagString(progressJsonStr));
            return row;
        } finally {
            readUnlock();
        }
    }

    public List<List<String>> getTasksShowInfo() {
        readLock();
        try {
            List<List<String>> rows = Lists.newArrayList();
            routineLoadTaskInfoList.stream().forEach(entity -> rows.add(entity.getTaskShowInfo()));
            return rows;
        } finally {
            readUnlock();
        }
    }

    public List<String> getShowStatistic() {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        readLock();
        try {
            List<String> row = Lists.newArrayList();
            row.add(name);
            row.add(String.valueOf(id));
            row.add(db == null ? String.valueOf(dbId) : db.getFullName());
            row.add(getStatistic());
            row.add(getTaskStatistic());
            return row;
        } finally {
            readUnlock();
        }
    }

    private String getTaskStatistic() {
        Map<String, String> result = Maps.newHashMap();
        result.put("running_task",
                String.valueOf(routineLoadTaskInfoList.stream().filter(entity -> entity.isRunning()).count()));
        result.put("waiting_task",
                String.valueOf(routineLoadTaskInfoList.stream().filter(entity -> !entity.isRunning()).count()));
        Gson gson = new GsonBuilder().disableHtmlEscaping().create();
        return gson.toJson(result);
    }

    public Map<String, String> getSessionVariables() {
        return sessionVariables;
    }

    private String jobPropertiesToJsonString() {
        Map<String, String> jobProperties = Maps.newHashMap();
        jobProperties.put("partitions", partitions == null ? STAR_STRING
                : partitions.getPartitionNames().stream().map(ParseUtil::backquote).collect(Collectors.joining(",")));
        jobProperties.put("columnToColumnExpr", columnDescs == null ? STAR_STRING : columnDescsToSql(columnDescs));
        jobProperties.put("whereExpr", whereExpr == null ? STAR_STRING : ExprToSql.toSql(whereExpr));
        if (getFormat().equalsIgnoreCase("json")) {
            jobProperties.put("dataFormat", "json");
        } else {
            jobProperties.put("columnSeparator", columnSeparator == null ? "\t" : columnSeparator.getOriSeparator());
            jobProperties.put("rowDelimiter", rowDelimiter == null ? "\n" : rowDelimiter.getOriDelimiter());
        }
        jobProperties.put("maxErrorNum", String.valueOf(maxErrorNum));
        jobProperties.put("maxFilterRatio", String.valueOf(maxFilterRatio));
        jobProperties.put("maxBatchIntervalS", String.valueOf(getEffectiveTaskSchedIntervalS()));
        jobProperties.put("maxBatchRows", String.valueOf(maxBatchRows));
        jobProperties.put("currentTaskConcurrentNum", String.valueOf(currentTaskConcurrentNum));
        jobProperties.put("desireTaskConcurrentNum", String.valueOf(desireTaskConcurrentNum));
        jobProperties.put("taskConsumeSecond", String.valueOf(taskConsumeSecond));
        jobProperties.put("taskTimeoutSecond", String.valueOf(taskTimeoutSecond));
        // A coordinated job, or one with a setting given under a descriptive name, also reports the settings in effect
        // under the descriptive names, see RoutineLoadPropertyNames; the output of any other job stays as it was. The
        // coordinated mode keeps the milliseconds of a duration, the classic mode runs whole seconds and at least its
        // minimum interval.
        boolean coordinated = getExecutionMode() == RoutineLoadExecutionMode.COORDINATED;
        if (coordinated || RoutineLoadPropertyNames.hasDescriptiveValues(this.jobProperties)) {
            jobProperties.put("loadInterval", RoutineLoadPropertyNames.formatDurationMs(
                    coordinated ? getLoadIntervalMs() : getClassicTaskSchedIntervalMs()));
            jobProperties.put("maxConsumeDuration", coordinated
                    ? RoutineLoadPropertyNames.formatDurationMs(getMaxConsumeDurationMs()) : taskConsumeSecond + "s");
            jobProperties.put("loadTimeout", taskTimeoutSecond + "s");
            jobProperties.put("maxConcurrency", String.valueOf(desireTaskConcurrentNum));
            jobProperties.put("maxErrorRows", String.valueOf(maxErrorNum));
            jobProperties.put("errorWindowRows",
                    String.valueOf(maxBatchRows * RoutineLoadPropertyNames.ERROR_WINDOW_ROWS_PER_BATCH_ROW));
        }
        jobProperties.putAll(this.jobProperties);
        // the stored descriptive values keep the user's spelling for SHOW CREATE; the settings in effect are above
        RoutineLoadPropertyNames.LEGACY_NAMES.keySet().forEach(jobProperties::remove);
        Gson gson = new GsonBuilder().disableHtmlEscaping().create();
        return gson.toJson(jobProperties);
    }

    // Emits a setting under the descriptive name when the user gave it that way, otherwise under the legacy name, so a
    // job created with legacy names still produces a statement that an older FE accepts. A load_interval below the
    // minimum of the mode the job runs in, kept from before an ALTER switched the mode, would fail the statement.
    private void appendAliasedPropertySql(StringBuilder sb, String descriptiveName, long legacyValue) {
        String value = RoutineLoadPropertyNames.matchingDescriptiveValue(jobProperties, descriptiveName, legacyValue,
                getExecutionMode().getMinLoadIntervalMs());
        if (value != null) {
            sb.append("\"").append(descriptiveName).append("\"=\"").append(value).append("\",\n");
        } else {
            sb.append("\"").append(RoutineLoadPropertyNames.LEGACY_NAMES.get(descriptiveName)).append("\"=\"");
            sb.append(legacyValue).append("\",\n");
        }
    }

    private static String columnDescsToSql(List<ImportColumnDesc> columnDescs) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < columnDescs.size(); i++) {
            if (i > 0) {
                sb.append(",");
            }
            ImportColumnDesc desc = columnDescs.get(i);
            sb.append(ParseUtil.backquote(desc.getColumnName()));
            if (desc.getExpr() != null) {
                sb.append("=").append(ExprToSql.toSql(desc.getExpr()));
            }
        }
        return sb.toString();
    }

    // Escape a value for embedding in a double-quoted SQL string literal: backslash first, then
    // double quote. Pairs with the parser's escapeBackSlash() so the emitted DDL parses back to
    // the original value. escapeJava is unsuitable here: it emits \\uXXXX for non-ASCII chars,
    // which escapeBackSlash() cannot decode, silently corrupting e.g. CJK jsonpaths.
    private static String escapeForDoubleQuotedSql(String value) {
        return value.replace("\\", "\\\\").replace("\"", "\\\"");
    }

    public String jobPropertiesToSql() {
        StringBuilder sb = new StringBuilder();
        sb.append("(\n");
        // A job created before execution modes existed has none, and its statement leaves it out to stay valid for older
        // versions. When a new Kafka job that sets no mode would get another one on this FE, the statement gives the
        // mode the job runs in, so that the job it creates runs as this one does.
        String executionMode = jobProperties.get(RoutineLoadExecutionMode.PROPERTY);
        if (executionMode == null && dataSourceType == LoadDataSourceType.KAFKA
                && RoutineLoadExecutionMode.defaultForNewJob() != getExecutionMode()) {
            executionMode = getExecutionMode().toPropertyValue();
        }
        if (executionMode != null) {
            sb.append("\"").append(RoutineLoadExecutionMode.PROPERTY).append("\"=\"").append(executionMode)
                    .append("\",\n");
        }
        appendAliasedPropertySql(sb, RoutineLoadPropertyNames.MAX_CONCURRENCY, desireTaskConcurrentNum);
        appendAliasedPropertySql(sb, RoutineLoadPropertyNames.MAX_ERROR_ROWS, maxErrorNum);

        sb.append("\"").append(CreateRoutineLoadStmt.MAX_FILTER_RATIO_PROPERTY).append("\"=\"");
        sb.append(maxFilterRatio).append("\",\n");

        // A job switched to the classic mode with a shorter interval gets the interval it runs at, which the classic mode
        // accepts; a load_interval below the classic minimum then no longer matches and is given under the legacy name.
        appendAliasedPropertySql(sb, RoutineLoadPropertyNames.LOAD_INTERVAL, getEffectiveTaskSchedIntervalS());
        appendAliasedPropertySql(sb, RoutineLoadPropertyNames.ERROR_WINDOW_ROWS, maxBatchRows);
        appendAliasedPropertySql(sb, RoutineLoadPropertyNames.MAX_CONSUME_DURATION, taskConsumeSecond);
        appendAliasedPropertySql(sb, RoutineLoadPropertyNames.LOAD_TIMEOUT, taskTimeoutSecond);

        sb.append("\"").append(CreateRoutineLoadStmt.FORMAT).append("\"=\"");
        sb.append(getFormat()).append("\",\n");

        sb.append("\"").append(CreateRoutineLoadStmt.JSONPATHS).append("\"=\"");
        sb.append(escapeForDoubleQuotedSql(getJsonPaths())).append("\",\n");

        sb.append("\"").append(CreateRoutineLoadStmt.STRIP_OUTER_ARRAY).append("\"=\"");
        sb.append(isStripOuterArray()).append("\",\n");

        sb.append("\"").append(CreateRoutineLoadStmt.JSONROOT).append("\"=\"");
        sb.append(escapeForDoubleQuotedSql(getJsonRoot())).append("\",\n");

        if (!Strings.isNullOrEmpty(getEnvelope())) {
            sb.append("\"").append(CreateRoutineLoadStmt.ENVELOPE).append("\"=\"");
            sb.append(getEnvelope()).append("\",\n");
        }

        sb.append("\"").append(LoadStmt.STRICT_MODE).append("\"=\"");
        sb.append(isStrictMode()).append("\",\n");

        sb.append("\"").append(CreateRoutineLoadStmt.PAUSE_ON_FATAL_PARSE_ERROR).append("\"=\"");
        sb.append(isPauseOnFatalParseError()).append("\",\n");

        sb.append("\"").append(LoadStmt.TIMEZONE).append("\"=\"");
        sb.append(getTimezone()).append("\",\n");

        sb.append("\"").append(LoadStmt.PARTIAL_UPDATE).append("\"=\"");
        sb.append(isPartialUpdate()).append("\",\n");

        if (getMergeCondition() != null) {
            sb.append("\"").append(LoadStmt.MERGE_CONDITION).append("\"=\"");
            sb.append(escapeForDoubleQuotedSql(getMergeCondition())).append("\",\n");
        }

        sb.append("\"").append(CreateRoutineLoadStmt.TRIMSPACE).append("\"=\"");
        sb.append(isTrimspace()).append("\",\n");

        sb.append("\"").append(CreateRoutineLoadStmt.ENCLOSE).append("\"=\"");
        sb.append(StringEscapeUtils.escapeJava(String.valueOf(getEnclose()))).append("\",\n");

        sb.append("\"").append(CreateRoutineLoadStmt.ESCAPE).append("\"=\"");
        sb.append(StringEscapeUtils.escapeJava(String.valueOf(getEscape()))).append("\",\n");

        sb.append("\"").append(CreateRoutineLoadStmt.LOG_REJECTED_RECORD_NUM_PROPERTY).append("\"=\"");
        sb.append(getLogRejectedRecordNum());

        if (RunMode.getCurrentRunMode() == RunMode.SHARED_DATA) {
            sb.append("\",\n");
            sb.append("\"").append(PropertyAnalyzer.PROPERTIES_WAREHOUSE).append("\"=\"");
            Warehouse warehouse = GlobalStateMgr.getCurrentState().getWarehouseMgr().getWarehouseAllowNull(warehouseId);
            if (warehouse != null) {
                sb.append(warehouse.getName()).append("\"\n");
            } else {
                sb.append("NULL").append("\"\n");
            }
        } else {
            sb.append("\"\n");
        }

        sb.append(")\n");
        return sb.toString();
    }

    public abstract String dataSourcePropertiesToSql();

    abstract String dataSourcePropertiesJsonToString();

    abstract String customPropertiesJsonToString();

    public boolean needRemove() {
        if (!isFinal()) {
            return false;
        }
        Preconditions.checkState(endTimestamp != -1, endTimestamp);
        if ((System.currentTimeMillis() - endTimestamp) > Config.label_keep_max_second * 1000) {
            return true;
        }
        return false;
    }

    // ALTER can replace the COLUMNS / INCLUDE METADATA clauses, so re-validate the metadata against
    // this job's source and format. A clause omitted by the ALTER keeps the job's existing one, so
    // collisions are checked against the effective pair. CREATE is validated in CreateRoutineLoadAnalyzer.
    private void checkIncludeMetadataAfterAlter(RoutineLoadDesc routineLoadDesc) throws DdlException {
        List<ImportColumnDesc> columnDescsForCheck =
                (routineLoadDesc != null && routineLoadDesc.getColumnsInfo() != null)
                        ? routineLoadDesc.getColumnsInfo().getColumns()
                        : this.columnDescs;
        ImportMetadataStmt metadataForCheck =
                (routineLoadDesc != null && routineLoadDesc.getMetadata() != null)
                        ? routineLoadDesc.getMetadata()
                        : this.metadata;
        RoutineLoadMetadata.validateIncludeMetadata(metadataForCheck, columnDescsForCheck, getDataSourceTypeName(),
                getFormat());
        // ALTER persists before planning, so check the alias/table-column collision here too (CREATE does
        // it in unprotectedCheckMeta); otherwise an ALTER adding a colliding alias only fails every task.
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (db != null) {
            checkMetadataAliasCollision(
                    GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), tableId),
                    metadataForCheck);
        }
    }

    public void modifyJob(RoutineLoadDesc routineLoadDesc,
                          Map<String, String> jobProperties,
                          RoutineLoadDataSourceProperties dataSourceProperties,
                          OriginStatementInfo originStatement) throws DdlException {
        // rejects a conflict before the broker is asked below; the check that counts is the one under the write lock
        readLock();
        try {
            checkIncludeMetadataAfterAlter(routineLoadDesc);
        } finally {
            readUnlock();
        }
        if (jobProperties != null) {
            checkCommonJobProperties(jobProperties);
        }
        if (dataSourceProperties != null) {
            // may ask the broker for the topic's partitions, so it stays out of the job's lock
            checkDataSourceProperties(dataSourceProperties);
        }

        writeLock();
        try {
            // A RESUME since the caller checked the state may have created tasks already, which would keep what this
            // ALTER changes, such as the execution mode, while SHOW reports the new values.
            if (state != JobState.PAUSED) {
                throw new DdlException("Only supports modification of PAUSED jobs");
            }
<<<<<<< HEAD
=======
            if (replaced) {
                throw new DdlException("A refresh of the failover group has just replaced the job, please try again");
            }
            // again: another ALTER may have replaced the clause that this one leaves out since the check above
            checkIncludeMetadataAfterAlter(routineLoadDesc);
>>>>>>> e237e98d4ec ([BugFix][RB-3361] Check COLUMNS and INCLUDE METADATA of an ALTER ROUTINE LOAD under the lock of the job (#76011))
            if (jobProperties != null) {
                // under the lock, so that another ALTER cannot change the execution mode after the check
                checkAgainstExecutionMode(jobProperties);
            }
            final RoutineLoadDataSourceProperties completedProperties =
                    dataSourceProperties == null ? null : completeDataSourceProperties(dataSourceProperties);
            AlterRoutineLoadJobOperationLog log = new AlterRoutineLoadJobOperationLog(id,
                    jobProperties, completedProperties, originStatement);
            GlobalStateMgr.getCurrentState().getEditLog().logAlterRoutineLoadJob(log,
                    wal -> applyModifyJob(routineLoadDesc, jobProperties, completedProperties));
        } finally {
            writeUnlock();
        }
    }

    // The data source properties for the journal record of an ALTER: what the statement gives, and what the record has to
    // carry besides. The given ones belong to the statement and stay as they are. Called under the write lock, before the
    // record is written.
    protected RoutineLoadDataSourceProperties completeDataSourceProperties(
            RoutineLoadDataSourceProperties dataSourceProperties) {
        return dataSourceProperties;
    }

    protected void applyModifyJob(RoutineLoadDesc routineLoadDesc,
                                  Map<String, String> jobProperties,
                                  RoutineLoadDataSourceProperties dataSourceProperties) {
        if (routineLoadDesc != null) {
            setRoutineLoadDesc(routineLoadDesc);
            mergeLoadDescToOriginStatement(routineLoadDesc);
        }
        if (jobProperties != null) {
            try {
                modifyCommonJobProperties(jobProperties);
            } catch (DdlException e) {
                LOG.error("modify common job properties failed", e);
            }
        }
        if (dataSourceProperties != null) {
            try {
                modifyDataSourceProperties(dataSourceProperties);
            } catch (DdlException e) {
                LOG.error("modify data source properties failed", e);
            }
            // Invalidate any in-flight partition-fetch snapshot.
            ++dataSourceConfigVersion;
        }
    }

    public void replayModifyJob(RoutineLoadDesc routineLoadDesc,
                                Map<String, String> jobProperties,
                                RoutineLoadDataSourceProperties dataSourceProperties) {
        writeLock();
        try {
            applyModifyJob(routineLoadDesc, jobProperties, dataSourceProperties);
        } finally {
            writeUnlock();
        }
    }

    public void mergeLoadDescToOriginStatement(RoutineLoadDesc routineLoadDesc) {
        if (origStmt == null) {
            return;
        }

        RoutineLoadDesc originLoadDesc = CreateRoutineLoadStmt.getLoadDesc(origStmt, sessionVariables);
        if (originLoadDesc == null) {
            originLoadDesc = new RoutineLoadDesc();
        }
        if (routineLoadDesc.getColumnSeparator() != null) {
            originLoadDesc.setColumnSeparator(routineLoadDesc.getColumnSeparator());
        }
        if (routineLoadDesc.getRowDelimiter() != null) {
            originLoadDesc.setRowDelimiter(routineLoadDesc.getRowDelimiter());
        }
        if (routineLoadDesc.getColumnsInfo() != null) {
            originLoadDesc.setColumnsInfo(routineLoadDesc.getColumnsInfo());
        }
        if (routineLoadDesc.getWherePredicate() != null) {
            originLoadDesc.setWherePredicate(routineLoadDesc.getWherePredicate());
        }
        if (routineLoadDesc.getPartitionNames() != null) {
            originLoadDesc.setPartitionNames(routineLoadDesc.getPartitionNames());
        }
        if (routineLoadDesc.getMetadata() != null) {
            originLoadDesc.setMetadata(routineLoadDesc.getMetadata());
        }

        String tableName = null;
        try {
            tableName = getTableName();
        } catch (Exception e) {
            LOG.warn("get table name failed", e);
            tableName = "unknown";
        }

        // we use sql to persist the load properties, so we just put the load properties to sql.
        // Backquote the job name and table name so that reserved-keyword or special-character
        // identifiers (e.g. `order`) can be re-parsed when the statement is deserialized on FE
        // restart; otherwise getLoadDesc() fails to parse and routineLoadDesc is lost. ParseUtil
        // .backquote also escapes embedded backticks (a -> `a`, a`b -> `a``b`), which naive
        // string concatenation does not.
        String sql = String.format("CREATE ROUTINE LOAD %s ON %s %s" +
                        " PROPERTIES (\"desired_concurrent_number\"=\"1\")" +
                        " FROM KAFKA (\"kafka_topic\" = \"my_topic\")",
                ParseUtil.backquote(name), ParseUtil.backquote(tableName), originLoadDesc.toSql());
        LOG.debug("merge result: {}", sql);
        origStmt = new OriginStatementInfo(sql, 0);
    }

    protected abstract void checkDataSourceProperties(RoutineLoadDataSourceProperties dataSourceProperties)
            throws DdlException;

    protected abstract void modifyDataSourceProperties(RoutineLoadDataSourceProperties dataSourceProperties)
            throws DdlException;

    private void checkCommonJobProperties(Map<String, String> jobProperties) throws DdlException {
        if (jobProperties.containsKey(CreateRoutineLoadStmt.DESIRED_CONCURRENT_NUMBER_PROPERTY)) {
            Integer.parseInt(jobProperties.get(CreateRoutineLoadStmt.DESIRED_CONCURRENT_NUMBER_PROPERTY));
        }
        if (jobProperties.containsKey(CreateRoutineLoadStmt.MAX_ERROR_NUMBER_PROPERTY)) {
            Long.parseLong(jobProperties.get(CreateRoutineLoadStmt.MAX_ERROR_NUMBER_PROPERTY));
        }
        if (jobProperties.containsKey(CreateRoutineLoadStmt.MAX_FILTER_RATIO_PROPERTY)) {
            Double.parseDouble(jobProperties.get(CreateRoutineLoadStmt.MAX_FILTER_RATIO_PROPERTY));
        }
        if (jobProperties.containsKey(CreateRoutineLoadStmt.MAX_BATCH_INTERVAL_SEC_PROPERTY)) {
            Long.parseLong(jobProperties.get(CreateRoutineLoadStmt.MAX_BATCH_INTERVAL_SEC_PROPERTY));
        }
        if (jobProperties.containsKey(CreateRoutineLoadStmt.MAX_BATCH_ROWS_PROPERTY)) {
            Long.parseLong(jobProperties.get(CreateRoutineLoadStmt.MAX_BATCH_ROWS_PROPERTY));
        }
        if (jobProperties.containsKey(CreateRoutineLoadStmt.TASK_CONSUME_SECOND)) {
            Long.parseLong(jobProperties.get(CreateRoutineLoadStmt.TASK_CONSUME_SECOND));
        }
        if (jobProperties.containsKey(CreateRoutineLoadStmt.TASK_TIMEOUT_SECOND)) {
            Long.parseLong(jobProperties.get(CreateRoutineLoadStmt.TASK_TIMEOUT_SECOND));
        }
        if (jobProperties.containsKey(PropertyAnalyzer.PROPERTIES_WAREHOUSE)) {
            String warehouseName = jobProperties.get(PropertyAnalyzer.PROPERTIES_WAREHOUSE);
            Warehouse warehouse = GlobalStateMgr.getCurrentState().getWarehouseMgr().getWarehouseAllowNull(warehouseName);
            if (warehouse == null) {
                if (!warehouseName.equalsIgnoreCase(WarehouseManager.DEFAULT_WAREHOUSE_NAME)) {
                    throw new DdlException("Warehouse " + warehouseName + " not exist");
                }
            }
        }
    }

    // The analyzer did not know the job: checks the change against the execution mode the job has after it. Called under
    // the job's write lock.
    private void checkAgainstExecutionMode(Map<String, String> jobProperties) throws DdlException {
        RoutineLoadExecutionMode executionMode = jobProperties.containsKey(RoutineLoadExecutionMode.PROPERTY)
                ? RoutineLoadExecutionMode.fromJobProperty(jobProperties.get(RoutineLoadExecutionMode.PROPERTY))
                : getExecutionMode();
        if (executionMode == RoutineLoadExecutionMode.COORDINATED && dataSourceType != LoadDataSourceType.KAFKA) {
            throw new DdlException(RoutineLoadExecutionMode.PROPERTY + " coordinated supports only Kafka");
        }
        try {
            RoutineLoadPropertyNames.checkLoadInterval(jobProperties, executionMode);
        } catch (AnalysisException e) {
            throw new DdlException(e.getMessage());
        }
    }
    // for ALTER ROUTINE LOAD
    private void modifyCommonJobProperties(Map<String, String> jobProperties) throws DdlException {
        // Some properties will be remove from the map, so we copy the jobProperties to copiedJobProperties
        Map<String, String> copiedJobProperties = new HashMap<>(jobProperties);
        if (copiedJobProperties.containsKey(CreateRoutineLoadStmt.DESIRED_CONCURRENT_NUMBER_PROPERTY)) {
            this.desireTaskConcurrentNum = Integer.parseInt(
                    copiedJobProperties.remove(CreateRoutineLoadStmt.DESIRED_CONCURRENT_NUMBER_PROPERTY));
        }
        if (copiedJobProperties.containsKey(CreateRoutineLoadStmt.MAX_ERROR_NUMBER_PROPERTY)) {
            this.maxErrorNum = Long.parseLong(
                    copiedJobProperties.remove(CreateRoutineLoadStmt.MAX_ERROR_NUMBER_PROPERTY));
        }
        if (copiedJobProperties.containsKey(CreateRoutineLoadStmt.MAX_FILTER_RATIO_PROPERTY)) {
            this.maxFilterRatio = Double.parseDouble(
                    copiedJobProperties.remove(CreateRoutineLoadStmt.MAX_FILTER_RATIO_PROPERTY));
        }
        if (copiedJobProperties.containsKey(CreateRoutineLoadStmt.MAX_BATCH_INTERVAL_SEC_PROPERTY)) {
            this.taskSchedIntervalS = Long.parseLong(
                    copiedJobProperties.remove(CreateRoutineLoadStmt.MAX_BATCH_INTERVAL_SEC_PROPERTY));
        }
        if (copiedJobProperties.containsKey(CreateRoutineLoadStmt.MAX_BATCH_ROWS_PROPERTY)) {
            this.maxBatchRows = Long.parseLong(
                    copiedJobProperties.remove(CreateRoutineLoadStmt.MAX_BATCH_ROWS_PROPERTY));
        }
        if (copiedJobProperties.containsKey(CreateRoutineLoadStmt.TASK_CONSUME_SECOND)) {
            this.taskConsumeSecond = Long.parseLong(
                    copiedJobProperties.remove(CreateRoutineLoadStmt.TASK_CONSUME_SECOND));
        }
        if (copiedJobProperties.containsKey(CreateRoutineLoadStmt.TASK_TIMEOUT_SECOND)) {
            this.taskTimeoutSecond = Long.parseLong(
                    copiedJobProperties.remove(CreateRoutineLoadStmt.TASK_TIMEOUT_SECOND));
        }

        if (copiedJobProperties.containsKey(PropertyAnalyzer.PROPERTIES_WAREHOUSE)) {
            String warehouseName = copiedJobProperties.get(PropertyAnalyzer.PROPERTIES_WAREHOUSE);
            Warehouse warehouse = GlobalStateMgr.getCurrentState().getWarehouseMgr().getWarehouseAllowNull(warehouseName);
            if (warehouse != null) {
                this.warehouseId = warehouse.getId();
            } else {
                // because default_warehouse not persist, so when replay, warehouse will be null, cause npe
                if (warehouseName.equalsIgnoreCase(WarehouseManager.DEFAULT_WAREHOUSE_NAME)) {
                    this.warehouseId = WarehouseManager.DEFAULT_WAREHOUSE_ID;
                } else {
                    throw new DdlException("Warehouse " + warehouseName + " not exist");
                }
            }
        }

        // A setting changed through its legacy name is reported under that name from now on; one changed through a
        // descriptive name carries both, and its descriptive value is stored below.
        RoutineLoadPropertyNames.forgetReplacedDescriptiveValues(jobProperties, this.jobProperties);
        this.jobProperties.putAll(copiedJobProperties);
    }

    @Override
    public void gsonPostProcess() throws IOException {
        setRoutineLoadDesc(CreateRoutineLoadStmt.getLoadDesc(origStmt, sessionVariables));
    }

    public TRoutineLoadJobInfo toThrift() {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        Table tbl = null;
        if (db != null) {
            Locker locker = new Locker();
            locker.lockDatabase(db.getId(), LockType.READ);
            try {
                tbl = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), tableId);
            } finally {
                locker.unLockDatabase(db.getId(), LockType.READ);
            }
        }
        readLock();
        try {
            TRoutineLoadJobInfo info = new TRoutineLoadJobInfo();
            info.setId(id);
            info.setName(name);
            info.setCreate_time(TimeUtils.longToTimeString(createTimestamp));
            info.setPause_time(TimeUtils.longToTimeString(pauseTimestamp));
            info.setEnd_time(TimeUtils.longToTimeString(endTimestamp));
            info.setDb_name(db == null ? String.valueOf(dbId) : db.getFullName());
            info.setTable_name(tbl == null ? String.valueOf(tableId) : tbl.getName());
            info.setState(getState().name());
            info.setCurrent_task_num(getSizeOfRoutineLoadTaskInfoList());
            info.setJob_properties(jobPropertiesToJsonString());
            info.setData_source_properties(dataSourcePropertiesJsonToString());
            info.setCustom_properties(customPropertiesJsonToString());
            info.setData_source_type(dataSourceType.name());
            info.setStatistic(getStatistic());
            String progressJsonStr = getProgress().toJsonString();
            info.setProgress(progressJsonStr);
            switch (state) {
                case PAUSED:
                    info.setReasons_of_state_changed(pauseReason == null ? "" : pauseReason.toString());
                    break;
                case CANCELLED:
                    info.setReasons_of_state_changed(cancelReason == null ? "" : cancelReason.toString());
                    break;
                default:
                    info.setReasons_of_state_changed("");
            }

            // tracking url
            if (!errorLogUrls.isEmpty()) {
                info.setError_log_urls(Joiner.on(",").join(errorLogUrls));
                info.setTracking_sql("select tracking_log from information_schema.load_tracking_logs where job_id=" + id);
            }
            info.setOther_msg(otherMsg);
            info.setLatest_source_position(getSourceProgressString());
            info.setOffset_lag(getSourceLagString(progressJsonStr));
            info.setTimestamp_progress(getTimestampProgress().toJsonString());
            return info;
        } finally {
            readUnlock();
        }
    }

    protected void updateSubstate(JobSubstate substate, ErrorReason reason) throws StarRocksException {
        writeLock();
        LOG.info(new LogBuilder(LogKey.ROUTINE_LOAD_JOB, id)
                .add("current_job_substate", this.substate)
                .add("desire_job_substate", substate)
                .add("msg", reason)
                .build());
        try {
            this.substate = substate;
            this.stateChangedReason = reason;
        } finally {
            writeUnlock();
        }
    }

    public void updateSubstateStable() throws StarRocksException {
        updateSubstate(JobSubstate.STABLE, null);
    }

    public void updateSubstate() throws StarRocksException {
    }

    @Override
    public void replayOnVisible(TransactionState txnState) {
        StreamLoadTask streamLoadTask = GlobalStateMgr.getCurrentState().getStreamLoadMgr().
                getSyncSteamLoadTaskByTxnId(txnState.getTransactionId());
        if (streamLoadTask != null) {
            streamLoadTask.replayOnVisible(txnState);
        }
    }

    protected RoutineLoadJobCorePB toJobCoreProto() {
        RoutineLoadJobCorePB.Builder builder = RoutineLoadJobCorePB.newBuilder();
        builder.setId(id);
        if (name != null) {
            builder.setName(name);
        }
        builder.setDbId(dbId);
        builder.setTableId(tableId);
        builder.setDesireTaskConcurrentNum(desireTaskConcurrentNum);
        if (state != null) {
            builder.setState(RoutineLoadJobCorePB.State.valueOf(state.name()));
        }
        if (dataSourceType != null) {
            builder.setDataSourceType(RoutineLoadJobCorePB.SourceType.valueOf(dataSourceType.name()));
        }
        builder.setMaxFilterRatio(maxFilterRatio);
        builder.setMaxErrorNum(maxErrorNum);
        if (jobProperties != null) {
            builder.setJobProperties(ProtoMaps.toStringMapProto(jobProperties));
        }
        if (sessionVariables != null) {
            builder.setSessionVariables(ProtoMaps.toStringMapProto(sessionVariables));
        }
        builder.setTaskSchedIntervalS(taskSchedIntervalS);
        builder.setMaxBatchRows(maxBatchRows);
        builder.setMaxBatchSizeBytes(maxBatchSizeBytes);
        if (progress != null) {
            builder.setProgress(progress.toProto());
        }
        if (timestampProgress != null) {
            builder.setTimestampProgress(timestampProgress.toProto());
        }
        builder.setCreateTimestamp(createTimestamp);
        builder.setPauseTimestamp(pauseTimestamp);
        builder.setEndTimestamp(endTimestamp);
        builder.setCurrentErrorRows(currentErrorRows);
        builder.setCurrentTotalRows(currentTotalRows);
        builder.setErrorRows(errorRows);
        builder.setTotalRows(totalRows);
        builder.setUnselectedRows(unselectedRows);
        builder.setReceivedBytes(receivedBytes);
        builder.setTotalTaskExcutionTimeMs(totalTaskExcutionTimeMs);
        builder.setCommittedTaskNum(committedTaskNum);
        builder.setAbortedTaskNum(abortedTaskNum);
        builder.setTaskConsumeSecond(taskConsumeSecond);
        builder.setTaskTimeoutSecond(taskTimeoutSecond);
        if (origStmt != null) {
            builder.setOrigStmt(origStmt.toProto());
        }
        builder.setWarehouseId(warehouseId);
        if (computeResource != null) {
            builder.setComputeResource(computeResource.toProto());
        }
        return builder.build();
    }

    protected void fillJobCoreFromProto(RoutineLoadJobCorePB pb) {
        id = pb.getId();
        if (pb.hasName()) {
            name = pb.getName();
        }
        dbId = pb.getDbId();
        tableId = pb.getTableId();
        if (pb.hasDesireTaskConcurrentNum()) {
            desireTaskConcurrentNum = pb.getDesireTaskConcurrentNum();
        }
        if (pb.hasState()) {
            JobState fallback = pb.hasEndTimestamp() && pb.getEndTimestamp() >= 0
                    ? JobState.CANCELLED : JobState.PAUSED;
            state = ProtoEnums.fromProto(pb.getState(), pb.getStateValue(), JobState.class, fallback);
        }
        if (pb.hasDataSourceType()) {
            dataSourceType = ProtoEnums.fromProto(pb.getDataSourceType(), pb.getDataSourceTypeValue(),
                    LoadDataSourceType.class, dataSourceType);
        }
        if (pb.hasMaxFilterRatio()) {
            maxFilterRatio = pb.getMaxFilterRatio();
        }
        if (pb.hasMaxErrorNum()) {
            maxErrorNum = pb.getMaxErrorNum();
        }
        if (pb.hasJobProperties()) {
            jobProperties = new HashMap<>(pb.getJobProperties().getValuesMap());
        }
        if (pb.hasSessionVariables()) {
            sessionVariables = new HashMap<>(pb.getSessionVariables().getValuesMap());
        }
        if (pb.hasTaskSchedIntervalS()) {
            taskSchedIntervalS = pb.getTaskSchedIntervalS();
        }
        if (pb.hasMaxBatchRows()) {
            maxBatchRows = pb.getMaxBatchRows();
        }
        if (pb.hasMaxBatchSizeBytes()) {
            maxBatchSizeBytes = pb.getMaxBatchSizeBytes();
        }
        if (pb.hasProgress()) {
            progress = RoutineLoadProgress.fromProto(pb.getProgress());
        }
        if (pb.hasTimestampProgress()) {
            timestampProgress = RoutineLoadProgress.fromProto(pb.getTimestampProgress());
        }
        if (pb.hasCreateTimestamp()) {
            createTimestamp = pb.getCreateTimestamp();
        }
        if (pb.hasPauseTimestamp()) {
            pauseTimestamp = pb.getPauseTimestamp();
        }
        if (pb.hasEndTimestamp()) {
            endTimestamp = pb.getEndTimestamp();
        }
        if (pb.hasCurrentErrorRows()) {
            currentErrorRows = pb.getCurrentErrorRows();
        }
        if (pb.hasCurrentTotalRows()) {
            currentTotalRows = pb.getCurrentTotalRows();
        }
        if (pb.hasErrorRows()) {
            errorRows = pb.getErrorRows();
        }
        if (pb.hasTotalRows()) {
            totalRows = pb.getTotalRows();
        }
        if (pb.hasUnselectedRows()) {
            unselectedRows = pb.getUnselectedRows();
        }
        if (pb.hasReceivedBytes()) {
            receivedBytes = pb.getReceivedBytes();
        }
        if (pb.hasTotalTaskExcutionTimeMs()) {
            totalTaskExcutionTimeMs = pb.getTotalTaskExcutionTimeMs();
        }
        if (pb.hasCommittedTaskNum()) {
            committedTaskNum = pb.getCommittedTaskNum();
        }
        if (pb.hasAbortedTaskNum()) {
            abortedTaskNum = pb.getAbortedTaskNum();
        }
        if (pb.hasTaskConsumeSecond()) {
            taskConsumeSecond = pb.getTaskConsumeSecond();
        }
        if (pb.hasTaskTimeoutSecond()) {
            taskTimeoutSecond = pb.getTaskTimeoutSecond();
        }
        if (pb.hasOrigStmt()) {
            origStmt = OriginStatementInfo.fromProto(pb.getOrigStmt());
        }
        if (pb.hasWarehouseId()) {
            warehouseId = pb.getWarehouseId();
        }
        if (pb.hasComputeResource()) {
            computeResource = ComputeResource.fromProto(pb.getComputeResource());
        }
    }

    public RoutineLoadJobPB toProto() {
        RoutineLoadJobPB.Builder builder = RoutineLoadJobPB.newBuilder().setCore(toJobCoreProto());
        fillProtoVariant(builder);
        return builder.build();
    }

    protected void fillProtoVariant(RoutineLoadJobPB.Builder builder) {
        throw new IllegalStateException("cannot persist " + getClass().getName());
    }

    protected void fillFromVariantProto(RoutineLoadJobPB pb) {
        throw new IllegalStateException("cannot persist " + getClass().getName());
    }

    public static RoutineLoadJob fromProto(RoutineLoadJobPB pb) {
        ProtoKinds.checkKnown(pb.getKind(), pb.getKindValue());
        Preconditions.checkArgument(pb.hasCore(), "Missing core for %s routine load job", pb.getKind());
        Preconditions.checkArgument(!pb.getCore().getName().isEmpty() && pb.getCore().hasState(),
                "Missing name or state for routine load job %s", pb.getCore().getId());
        RoutineLoadJob job;
        switch (pb.getKind()) {
            case KAFKA_ROUTINE_LOAD_JOB:
                Preconditions.checkArgument(pb.hasKafka(), "Missing Kafka routine load job payload for job %s",
                        pb.getCore().getId());
                job = new KafkaRoutineLoadJob();
                break;
            case PULSAR_ROUTINE_LOAD_JOB:
                Preconditions.checkArgument(pb.hasPulsar(), "Missing Pulsar routine load job payload for job %s",
                        pb.getCore().getId());
                job = new PulsarRoutineLoadJob();
                break;
            default:
                throw ProtoKinds.unknown(pb.getKind(), pb.getKindValue());
        }
        LoadDataSourceType expectedType = job.dataSourceType;
        job.fillJobCoreFromProto(pb.getCore());
        Preconditions.checkArgument(job.dataSourceType == expectedType
                        && (!pb.getCore().hasProgress() || job.progress.loadDataSourceType == expectedType)
                        && (!pb.getCore().hasTimestampProgress()
                        || job.timestampProgress.loadDataSourceType == expectedType),
                "Incompatible progress or source for %s routine load job %s", pb.getKind(), job.id);
        Preconditions.checkArgument(job.origStmt != null && job.origStmt.originStmt != null,
                "Missing statement for routine load job %s", job.id);
        job.fillFromVariantProto(pb);
        job.setRoutineLoadDesc(CreateRoutineLoadStmt.getLoadDesc(job.origStmt, job.sessionVariables));
        return job;
    }
}
