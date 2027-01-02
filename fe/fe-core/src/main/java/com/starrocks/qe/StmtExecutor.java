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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/qe/StmtExecutor.java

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

package com.starrocks.qe;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.base.Throwables;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.google.common.primitives.Ints;
import com.google.gson.Gson;
import com.starrocks.alter.AlterJobException;
import com.starrocks.alter.reshard.presplit.InsertPreSplitHook;
import com.starrocks.alter.reshard.presplit.PreSplitEstimates;
import com.starrocks.alter.reshard.presplit.PreSplitProfile;
import com.starrocks.authorization.AccessDeniedException;
import com.starrocks.authorization.ObjectType;
import com.starrocks.authorization.PrivilegeException;
import com.starrocks.authorization.PrivilegeType;
import com.starrocks.catalog.Catalog;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.ExternalOlapTable;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.InternalCatalog;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PaimonTable;
import com.starrocks.catalog.PartitionAccessTimeMgr;
import com.starrocks.catalog.ResourceGroup;
import com.starrocks.catalog.ResourceGroupClassifier;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableFunctionTable;
import com.starrocks.catalog.TableName;
import com.starrocks.catalog.TableWriteTrait;
import com.starrocks.catalog.system.SystemTable;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReport;
import com.starrocks.common.FeConstants;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.common.NoAliveBackendException;
import com.starrocks.common.Pair;
import com.starrocks.common.QueryDumpLog;
import com.starrocks.common.SqlBlacklistedException;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.Status;
import com.starrocks.common.TimeoutException;
import com.starrocks.common.Version;
import com.starrocks.common.profile.RawScopedTimer;
import com.starrocks.common.profile.Timer;
import com.starrocks.common.profile.Tracers;
import com.starrocks.common.util.AuditStatisticsUtil;
import com.starrocks.common.util.DebugUtil;
import com.starrocks.common.util.LogUtil;
import com.starrocks.common.util.ProfileKeyDictionary;
import com.starrocks.common.util.ProfileManager;
import com.starrocks.common.util.ProfilingExecPlan;
import com.starrocks.common.util.RuntimeProfile;
import com.starrocks.common.util.SqlCredentialRedactor;
import com.starrocks.common.util.SqlUtils;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.connector.ConnectorMetadata;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.iceberg.IcebergMetadata;
import com.starrocks.connector.paimon.PaimonSinkExtra;
import com.starrocks.failpoint.FailPointExecutor;
import com.starrocks.ha.BDBHA;
import com.starrocks.ha.FrontendNodeType;
import com.starrocks.http.HttpConnectContext;
import com.starrocks.http.HttpResultSender;
import com.starrocks.load.DeleteMgr;
import com.starrocks.load.EtlJobType;
import com.starrocks.load.ExportJob;
import com.starrocks.load.InsertOverwriteJob;
import com.starrocks.load.InsertOverwriteJobMgr;
import com.starrocks.load.loadv2.InsertLoadJob;
import com.starrocks.load.loadv2.InsertLoadTxnCallback;
import com.starrocks.load.loadv2.InsertLoadTxnCallbackFactory;
import com.starrocks.load.loadv2.LoadErrorUtils;
import com.starrocks.load.loadv2.LoadJob;
import com.starrocks.load.loadv2.LoadMgr;
import com.starrocks.metric.ConnectorMetricsMgr;
import com.starrocks.metric.MetricRepo;
import com.starrocks.metric.TableMetricsEntity;
import com.starrocks.metric.TableMetricsRegistry;
import com.starrocks.mysql.MysqlChannel;
import com.starrocks.mysql.MysqlCommand;
import com.starrocks.mysql.MysqlEofPacket;
import com.starrocks.mysql.MysqlSerializer;
import com.starrocks.persist.CreateInsertOverwriteJobLog;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.planner.DataSink;
import com.starrocks.planner.FileScanNode;
import com.starrocks.planner.HiveTableSink;
import com.starrocks.planner.IcebergDeleteSink;
import com.starrocks.planner.IcebergMetadataDeleteNode;
import com.starrocks.planner.IcebergRowDeltaSink;
import com.starrocks.planner.IcebergScanNode;
import com.starrocks.planner.IcebergTableSink;
import com.starrocks.planner.OlapScanNode;
import com.starrocks.planner.PaimonMetadataDeleteNode;
import com.starrocks.planner.PaimonTableSink;
import com.starrocks.planner.PlanFragment;
import com.starrocks.planner.PlanNodeId;
import com.starrocks.planner.ScanNode;
import com.starrocks.plugin.AuditEvent;
import com.starrocks.proto.AIExecutionStatisticsPB;
import com.starrocks.proto.PPlanFragmentCancelReason;
import com.starrocks.proto.PQueryStatistics;
import com.starrocks.proto.QueryStatisticsItemPB;
import com.starrocks.qe.QueryState.MysqlStateType;
import com.starrocks.qe.feedback.OperatorTuningGuides;
import com.starrocks.qe.feedback.PlanAdvisorExecutor;
import com.starrocks.qe.feedback.PlanTuningAdvisor;
import com.starrocks.qe.feedback.analyzer.PlanTuningAnalyzer;
import com.starrocks.qe.feedback.skeleton.SkeletonBuilder;
import com.starrocks.qe.feedback.skeleton.SkeletonNode;
import com.starrocks.qe.recursivecte.RecursiveCTEAstCheck;
import com.starrocks.qe.recursivecte.RecursiveCTEExecutor;
import com.starrocks.qe.scheduler.Coordinator;
import com.starrocks.qe.scheduler.FeExecuteCoordinator;
import com.starrocks.qe.scheduler.PlanSizeLimit;
import com.starrocks.qe.scheduler.dag.ExecutionFragment;
import com.starrocks.qe.scheduler.dag.FragmentInstance;
import com.starrocks.qe.scheduler.dag.JobSpec;
import com.starrocks.qe.scheduler.slot.BaseSlotManager;
import com.starrocks.qe.scheduler.slot.BaseSlotTracker;
import com.starrocks.qe.scheduler.slot.LogicalSlot;
import com.starrocks.qe.scheduler.slot.QueryQueueOptions;
import com.starrocks.qe.scheduler.slot.SlotEstimatorFactory;
import com.starrocks.rpc.ThriftConnectionPool;
import com.starrocks.server.CatalogMgr;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.service.ExecuteEnv;
import com.starrocks.service.arrow.flight.sql.ArrowFlightSqlConnectContext;
import com.starrocks.service.arrow.flight.sql.ArrowFlightSqlResultDescriptor;
import com.starrocks.sql.ExplainAnalyzer;
import com.starrocks.sql.PrepareStmtPlanner;
import com.starrocks.sql.StatementPlanner;
import com.starrocks.sql.analyzer.AnalyzerUtils;
import com.starrocks.sql.analyzer.AstToSQLBuilder;
import com.starrocks.sql.analyzer.AstToStringBuilder;
import com.starrocks.sql.analyzer.Authorizer;
import com.starrocks.sql.analyzer.Field;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.analyzer.SetStmtAnalyzer;
import com.starrocks.sql.analyzer.ShowStmtToSelectStmtConverter;
import com.starrocks.sql.ast.AddBackendBlackListStmt;
import com.starrocks.sql.ast.AddComputeNodeBlackListStmt;
import com.starrocks.sql.ast.AddSqlBlackListStmt;
import com.starrocks.sql.ast.AddSqlDigestBlackListStmt;
import com.starrocks.sql.ast.AdminSetConfigStmt;
import com.starrocks.sql.ast.AnalyzeProfileStmt;
import com.starrocks.sql.ast.AnalyzeStmt;
import com.starrocks.sql.ast.AnalyzeTypeDesc;
import com.starrocks.sql.ast.CreateMaterializedViewStatement;
import com.starrocks.sql.ast.CreateTableAsSelectStmt;
import com.starrocks.sql.ast.CreateTemporaryTableAsSelectStmt;
import com.starrocks.sql.ast.CreateTemporaryTableStmt;
import com.starrocks.sql.ast.DdlStmt;
import com.starrocks.sql.ast.DeallocateStmt;
import com.starrocks.sql.ast.DelBackendBlackListStmt;
import com.starrocks.sql.ast.DelComputeNodeBlackListStmt;
import com.starrocks.sql.ast.DelSqlBlackListStmt;
import com.starrocks.sql.ast.DelSqlDigestBlackListStmt;
import com.starrocks.sql.ast.DeleteStmt;
import com.starrocks.sql.ast.DmlStmt;
import com.starrocks.sql.ast.DropHistogramStmt;
import com.starrocks.sql.ast.DropStatsStmt;
import com.starrocks.sql.ast.DropTableStmt;
import com.starrocks.sql.ast.DropTemporaryTableStmt;
import com.starrocks.sql.ast.ExecuteAsStmt;
import com.starrocks.sql.ast.ExecuteScriptStmt;
import com.starrocks.sql.ast.ExecuteStmt;
import com.starrocks.sql.ast.ExportStmt;
import com.starrocks.sql.ast.HintNode;
import com.starrocks.sql.ast.IcebergRewriteStmt;
import com.starrocks.sql.ast.InsertStmt;
import com.starrocks.sql.ast.KillAnalyzeStmt;
import com.starrocks.sql.ast.KillStmt;
import com.starrocks.sql.ast.LoadStmt;
import com.starrocks.sql.ast.MergeIntoStmt;
import com.starrocks.sql.ast.OriginStatement;
import com.starrocks.sql.ast.PrepareStmt;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.RefreshConnectionsStmt;
import com.starrocks.sql.ast.RefreshMaterializedViewStatement;
import com.starrocks.sql.ast.SetCatalogStmt;
import com.starrocks.sql.ast.SetDefaultRoleStmt;
import com.starrocks.sql.ast.SetRoleStmt;
import com.starrocks.sql.ast.SetStmt;
import com.starrocks.sql.ast.ShowBackendsStmt;
import com.starrocks.sql.ast.ShowExportStmt;
import com.starrocks.sql.ast.ShowStmt;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.SystemVariable;
import com.starrocks.sql.ast.TableRef;
import com.starrocks.sql.ast.UnsupportedStmt;
import com.starrocks.sql.ast.UpdateFailPointStatusStatement;
import com.starrocks.sql.ast.UpdateStmt;
import com.starrocks.sql.ast.UseCatalogStmt;
import com.starrocks.sql.ast.UseDbStmt;
import com.starrocks.sql.ast.UserVariable;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.ast.expression.Parameter;
import com.starrocks.sql.ast.expression.SetVarHint;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.ast.expression.UserVariableExpr;
import com.starrocks.sql.ast.expression.UserVariableHint;
import com.starrocks.sql.ast.feedback.PlanAdvisorStmt;
import com.starrocks.sql.ast.translate.TranslateStmt;
import com.starrocks.sql.ast.txn.BeginStmt;
import com.starrocks.sql.ast.txn.CommitStmt;
import com.starrocks.sql.ast.txn.RollbackStmt;
import com.starrocks.sql.ast.warehouse.SetWarehouseStmt;
import com.starrocks.sql.common.AuditEncryptionChecker;
import com.starrocks.sql.common.DmlException;
import com.starrocks.sql.common.ErrorType;
import com.starrocks.sql.common.LargeInPredicateException;
import com.starrocks.sql.common.MetaUtils;
import com.starrocks.sql.common.StarRocksPlannerException;
import com.starrocks.sql.formatter.FormatOptions;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.cost.feature.CostPredictor;
import com.starrocks.sql.optimizer.dump.QueryDumpInfo;
import com.starrocks.sql.optimizer.operator.physical.PhysicalValuesOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.StatisticStorage;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.sql.plan.PlanFragmentBuilder;
import com.starrocks.statistic.AnalyzeJob;
import com.starrocks.statistic.AnalyzeMgr;
import com.starrocks.statistic.AnalyzeStatus;
import com.starrocks.statistic.CancelableAnalyzeTask;
import com.starrocks.statistic.ExternalAnalyzeStatus;
import com.starrocks.statistic.ExternalHistogramStatisticsCollectJob;
import com.starrocks.statistic.HistogramStatisticsCollectJob;
import com.starrocks.statistic.NativeAnalyzeJob;
import com.starrocks.statistic.NativeAnalyzeStatus;
import com.starrocks.statistic.StatisticExecutor;
import com.starrocks.statistic.StatisticUtils;
import com.starrocks.statistic.StatisticsCollectJobFactory;
import com.starrocks.statistic.StatsConstants;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.Frontend;
import com.starrocks.system.SystemInfoService;
import com.starrocks.task.LoadEtlTask;
import com.starrocks.thrift.FrontendService;
import com.starrocks.thrift.TDescriptorTable;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.thrift.TLoadJobType;
import com.starrocks.thrift.TMasterOpResult;
import com.starrocks.thrift.TQueryType;
import com.starrocks.thrift.TResultBatch;
import com.starrocks.thrift.TSinkCommitInfo;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.thrift.TWorkGroup;
import com.starrocks.transaction.GlobalTransactionMgr;
import com.starrocks.transaction.InsertTxnCommitAttachment;
import com.starrocks.transaction.PlainInsertOnEmptyPartitionsConflictException;
import com.starrocks.transaction.RemoteTransactionMgr;
import com.starrocks.transaction.TabletCommitInfo;
import com.starrocks.transaction.TabletFailInfo;
import com.starrocks.transaction.TransactionCommitFailedException;
import com.starrocks.transaction.TransactionState;
import com.starrocks.transaction.TransactionStatus;
import com.starrocks.transaction.TransactionStmtExecutor;
import com.starrocks.transaction.VisibleStateWaiter;
import com.starrocks.type.TypeFactory;
import com.starrocks.warehouse.WarehouseIdleChecker;
import com.starrocks.warehouse.cngroup.ComputeResource;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang.exception.ExceptionUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.thrift.TException;
import org.apache.thrift.transport.TTransportException;

import java.io.IOException;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static com.starrocks.common.ErrorCode.ERR_NO_ROWS_IMPORTED;
import static com.starrocks.service.arrow.flight.sql.ArrowFlightSqlServiceImpl.buildSchema;
import static com.starrocks.sql.parser.ErrorMsgProxy.PARSER_ERROR_MSG;
import static com.starrocks.statistic.AnalyzeMgr.IS_MULTI_COLUMN_STATS;

// Do one COM_QUERY process.
// first: Parse receive byte array to statement struct.
// second: Do handle function for statement.
public class StmtExecutor {
    private static final Logger LOG = LogManager.getLogger(StmtExecutor.class);
    private static final Logger PROFILE_LOG = LogManager.getLogger("profile");
    private static final Gson GSON = new Gson();

    private static final AtomicLong STMT_ID_GENERATOR = new AtomicLong(0);
    // How long an unload with file_name_prefix waits for its writers to stop before it gives up its claim on the
    // path and prefix, see releaseFileNamePrefixOnceWritersStop.
    private static final long FILE_NAME_PREFIX_RELEASE_WAIT_MS = 30_000L;
    // Timers named by fixed strings in the planner and scheduler.
    private static final List<String> PLANNER_STAGE_TIMERS = List.of(
            "Parser", "Total", "Analyzer", "Lock", "Transformer", "Optimizer", "ExecPlanBuild", "Prepare", "Deploy");

    private final ConnectContext context;
    private final MysqlSerializer serializer;
    private final OriginStatement originStmt;
    // originStmt with its credentials redacted, computed on first use; the same string when it has none
    private String redactedOriginStmt;
    private StatementBase parsedStmt;
    private RuntimeProfile profile;
    private volatile Coordinator coord = null;
    private LeaderOpExecutor leaderOpExecutor = null;
    private RedirectStatus redirectStatus = null;
    /**
     * When isProxy is true, it proves that the current FE is acting as the
     * Leader and executing the statement forwarded by the Follower
     */
    private boolean isProxy;
    private List<ByteBuffer> proxyResultBuffer = null;
    private ShowResultSet proxyResultSet = null;
    // Authoritative result-batch or forwarded statistics; coordinator snapshots are read on demand.
    private PQueryStatistics statisticsForAuditLog;
    private volatile List<StmtExecutor> subStmtExecutors;
    // Set as soon as a cancellation reaches this statement, by whatever route: KILL QUERY, a cancelled
    // TaskRun, a closed client. cancel() itself only reaches the coordinator, so once a statement has
    // moved past execution -- committing, for instance -- this flag is the only thing that keeps the
    // cancellation observable. A StmtExecutor serves exactly one statement, so it cannot leak to the
    // next one. Written by the killing thread, read by the executing thread.
    private volatile boolean cancelled;
    private Optional<Boolean> isForwardToLeaderOpt = Optional.empty();
    private HttpResultSender httpResultSender;
    private PrepareStmtContext prepareStmtContext = null;
    // null when the session still has the settings the statement was parsed with
    private PreparedQuery.ParserSettings parserSettings = null;
    private boolean isInternalStmt = false;
    // Stores the last generated exec plan, used to dump the plan to fe.plan.log on query failure.
    private ExecPlan lastExecPlan = null;
    // Per-scan read statistics of each execution attempt, for the ScanStats audit column.
    private final ScanStatsRecorder scanStatsRecorder = new ScanStatsRecorder();
    // The plan a statement that runs no retry loop ran, when it is not lastExecPlan (the INSERT of a CTAS).
    private ExecPlan scanStatsFallbackPlan = null;

    // Whether the DML attempt handleDMLStmtWithProfile last ran lost the plain insert commit race and is to run
    // again. Decided once, there, and read by handleDMLStmtRetryingPlainInsertConflict: were the two to decide
    // separately, a cancellation landing between them would make the first drop the failed attempt's profile
    // and the second decline the retry that was to produce the next one, leaving the statement with none.
    private boolean retryPlainInsertConflict = false;

    // Store table query timeout info for error message
    private String tableQueryTimeoutTableName = null;
    private int tableQueryTimeoutValue = -1;

    // Catalog types involved in this query (e.g., "default", "hive", "iceberg")
    private Set<String> catalogTypesInvolved = Collections.emptySet();
    private PaimonSinkExtra paimonOperation;

    private final CompletableFuture<ArrowFlightSqlResultDescriptor> deploymentFinished;

    public StmtExecutor(ConnectContext ctx, StatementBase parsedStmt) {
        this(ctx, parsedStmt, false);
    }

    public StmtExecutor(ConnectContext ctx, StatementBase parsedStmt,
                        CompletableFuture<ArrowFlightSqlResultDescriptor> deploymentFinished) {
        this(ctx, parsedStmt, false, deploymentFinished);
    }

    // ctx stays marked as INTERNAL. A caller that runs an internal statement in the session of a client has to wrap it
    // in ConnectContext.keepQuerySource(), or the statements of the client count as internal from then on.
    public static StmtExecutor newInternalExecutor(ConnectContext ctx, StatementBase parsedStmt) {
        // Set query source to INTERNAL for system/internal queries only if not already set
        if (ctx.getQuerySource().equals(QueryDetail.QuerySource.EXTERNAL)) {
            ctx.setQuerySource(QueryDetail.QuerySource.INTERNAL);
        }
        return new StmtExecutor(ctx, parsedStmt, true);
    }

    private StmtExecutor(ConnectContext ctx, StatementBase parsedStmt, boolean isInternalStmt) {
        this(ctx, parsedStmt, isInternalStmt, null);
    }

    private StmtExecutor(ConnectContext ctx, StatementBase parsedStmt, boolean isInternalStmt,
                         CompletableFuture<ArrowFlightSqlResultDescriptor> deploymentFinished) {
        this.context = ctx;
        this.parsedStmt = Preconditions.checkNotNull(parsedStmt);
        this.originStmt = parsedStmt.getOrigStmt();
        this.serializer = context.getSerializer();
        this.isProxy = false;
        this.isInternalStmt = isInternalStmt;
        this.deploymentFinished = deploymentFinished;
    }

    public void setProxy() {
        isProxy = true;
        proxyResultBuffer = new ArrayList<>();
    }

    public Coordinator getCoordinator() {
        return this.coord;
    }

    private RuntimeProfile buildTopLevelProfile() {
        RuntimeProfile profile = new RuntimeProfile("Query");
        RuntimeProfile summaryProfile = new RuntimeProfile("Summary");
        java.time.ZoneId profileZone = TimeUtils.getTimeZone().toZoneId();
        summaryProfile.addInfoString(ProfileManager.QUERY_ID, DebugUtil.printId(context.getExecutionId()));
        summaryProfile.addInfoString(ProfileManager.CUSTOM_QUERY_ID, context.getCustomQueryId());
        summaryProfile.addInfoString(ProfileManager.START_TIME,
                TimeUtils.longToTimeStringWithTimeZone(context.getStartTime(), profileZone));

        long currentTimestamp = System.currentTimeMillis();
        long totalTimeMs = currentTimestamp - context.getStartTime();
        summaryProfile.addInfoString(ProfileManager.END_TIME,
                TimeUtils.longToTimeStringWithTimeZone(currentTimestamp, profileZone));
        summaryProfile.addInfoString(ProfileManager.TOTAL_TIME, DebugUtil.getPrettyStringMs(totalTimeMs));

        summaryProfile.addInfoString(ProfileManager.QUERY_TYPE, "Query");
        summaryProfile.addInfoString(ProfileManager.QUERY_STATE, context.getState().toProfileString());
        summaryProfile.addInfoString(ProfileKeyDictionary.STARROCKS_VERSION,
                String.format("%s-%s", Version.STARROCKS_VERSION, Version.STARROCKS_COMMIT_HASH));
        summaryProfile.addInfoString(ProfileManager.USER, context.getQualifiedUser());
        summaryProfile.addInfoString(ProfileManager.DEFAULT_DB, context.getDatabase());
        if (Config.enable_sql_desensitize_in_log) {
            summaryProfile.addInfoString(ProfileManager.SQL_STATEMENT, AstToSQLBuilder.toDesensitizedSQL(parsedStmt));
        } else if (AuditEncryptionChecker.needEncrypt(parsedStmt)) {
            summaryProfile.addInfoString(ProfileManager.SQL_STATEMENT,
                    SqlCredentialRedactor.redact(AstToSQLBuilder.toSQLOrDefault(parsedStmt, originStmt.originStmt)));
        } else {
            // only print the sepecific sql in multi statement
            String sql = !context.isMultiStmt() ? originStmt.originStmt :
                    AstToSQLBuilder.toSQLOrDefault(parsedStmt, originStmt.originStmt);
            summaryProfile.addInfoString(ProfileManager.SQL_STATEMENT, SqlCredentialRedactor.redact(sql));
        }
        summaryProfile.addInfoString(ProfileManager.WAREHOUSE_CNGROUP, GlobalStateMgr.getCurrentState().getWarehouseMgr()
                .getWarehouseComputeResourceName(context.getCurrentComputeResource()));

        // Add some import variables in profile
        SessionVariable variables = context.getSessionVariable();
        if (variables != null) {
            // Add SQL dialect as a separate info string
            summaryProfile.addInfoString(ProfileManager.SQL_DIALECT, variables.getSqlDialect());

            StringBuilder sb = new StringBuilder();
            sb.append(SessionVariable.PARALLEL_FRAGMENT_EXEC_INSTANCE_NUM).append("=")
                    .append(variables.getParallelExecInstanceNum()).append(",");
            sb.append(SessionVariable.MAX_PARALLEL_SCAN_INSTANCE_NUM).append("=")
                    .append(variables.getMaxParallelScanInstanceNum()).append(",");
            sb.append(SessionVariable.PIPELINE_DOP).append("=").append(variables.getPipelineDop()).append(",");
            sb.append(SessionVariable.ENABLE_ADAPTIVE_SINK_DOP).append("=")
                    .append(variables.getEnableAdaptiveSinkDop())
                    .append(",");
            sb.append(SessionVariable.ENABLE_RUNTIME_ADAPTIVE_DOP).append("=")
                    .append(variables.isEnableRuntimeAdaptiveDop())
                    .append(",");
            sb.append(SessionVariable.RUNTIME_PROFILE_REPORT_INTERVAL).append("=")
                    .append(variables.getRuntimeProfileReportInterval())
                    .append(",");
            if (context.getResourceGroup() != null) {
                sb.append(SessionVariable.RESOURCE_GROUP).append("=").append(context.getResourceGroup().getName())
                        .append(",");
            }
            sb.deleteCharAt(sb.length() - 1);
            summaryProfile.addInfoString(ProfileManager.VARIABLES, sb.toString());

            summaryProfile.addInfoString(ProfileKeyDictionary.NON_DEFAULT_SESSION_VARIABLES,
                    variables.getNonDefaultVariablesJson());
            String hitMvs = context.getAuditEventBuilder().getHitMvs();
            if (StringUtils.isNotEmpty(hitMvs)) {
                summaryProfile.addInfoString(ProfileKeyDictionary.HIT_MATERIALIZED_VIEWS, hitMvs);
            }
        }

        profile.addChild(summaryProfile);

        profile.addChild(buildPlannerProfile());
        PreSplitProfile.appendTo(profile, context);
        return profile;
    }

    /**
     * Whether to forward to leader from follower which should be the same in the StmtExecutor's lifecycle.
     */
    public boolean isForwardToLeader() {
        return getIsForwardToLeaderOrInit(true);
    }

    public boolean getIsForwardToLeaderOrInit(boolean isInitIfNoPresent) {
        if (!isForwardToLeaderOpt.isPresent()) {
            if (!isInitIfNoPresent) {
                return false;
            }
            isForwardToLeaderOpt = Optional.of(initForwardToLeaderState());
        }
        return isForwardToLeaderOpt.get();
    }

    private boolean initForwardToLeaderState() {
        if (GlobalStateMgr.getCurrentState().isLeader()) {
            return false;
        }

        if (parsedStmt instanceof ShowBackendsStmt && isChangingLeader() && canUseBackendSnapshot()) {
            return false;
        }

        // If this node is transferring to the leader, we should wait for it to complete to avoid forwarding to its own node.
        if (GlobalStateMgr.getCurrentState().isInTransferringToLeader()) {
            long lastPrintTime = -1L;
            // Bound by the statement's own execution budget: a legitimately slow activation (journal
            // replay catch-up) can take minutes, and an RPC-scale bound (thrift_rpc_timeout_ms = 10s)
            // failed statements that would have succeeded by waiting as long as their owner allowed.
            // A failed activation no longer strands the waiter either way - it exits the process.
            long timeoutMs = Math.max(1L, context != null
                    ? context.getExecTimeout() * 1000L : Config.thrift_rpc_timeout_ms);
            long deadlineMs = System.currentTimeMillis() + timeoutMs;
            while (GlobalStateMgr.getCurrentState().isInTransferringToLeader()) {
                try {
                    Thread.sleep(Math.min(20L, Math.max(1L, deadlineMs - System.currentTimeMillis())));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new StarRocksPlannerException("interrupted while waiting current FE node transferring to LEADER state",
                            ErrorType.INTERNAL_ERROR);
                }

                long now = System.currentTimeMillis();
                if (now - lastPrintTime > 1000L) {
                    lastPrintTime = now;
                    LOG.info("waiting for current FE node transferring to LEADER state");
                }

                if (GlobalStateMgr.getCurrentState().isLeader()) {
                    return false;
                }
                if (now >= deadlineMs) {
                    throw new StarRocksPlannerException(
                            "timed out after " + timeoutMs
                                    + " ms waiting current FE node transferring to LEADER state",
                            ErrorType.INTERNAL_ERROR);
                }
            }
            if (GlobalStateMgr.getCurrentState().isLeader()) {
                return false;
            }
        }

        // keep explicit transaction semantics consistent: let the leader run any read statements so it can enforce
        // validation (for example, checking tables already modified in the same transaction)
        if (context != null && context.getTxnId() != 0 && context.isQueryStmt(parsedStmt)) {
            return true;
        }

        // this is a query stmt, but this non-master FE can not read, forward it to master
        if (parsedStmt instanceof QueryStatement) {
            // When FollowerQueryForwardMode is not default, forward it to leader or follower by default.
            if (context != null && context.getSessionVariable() != null &&
                    context.getSessionVariable().isFollowerForwardToLeaderOpt().isPresent()) {
                return context.getSessionVariable().isFollowerForwardToLeaderOpt().get();
            }

            if (!GlobalStateMgr.getCurrentState().canRead()) {
                return true;
            }
        }

        if (redirectStatus == null) {
            return false;
        } else {
            return redirectStatus.isForwardToLeader();
        }
    }

    public LeaderOpExecutor getLeaderOpExecutor() {
        return leaderOpExecutor;
    }

    public ByteBuffer getOutputPacket() {
        if (leaderOpExecutor == null) {
            return null;
        } else {
            return leaderOpExecutor.getOutputPacket();
        }
    }

    public ShowResultSet getProxyResultSet() {
        return proxyResultSet;
    }

    public ShowResultSet getShowResultSet() {
        if (leaderOpExecutor == null) {
            return null;
        } else {
            return leaderOpExecutor.getProxyResultSet();
        }
    }

    public boolean sendResultToChannel(MysqlChannel channel) throws IOException {
        if (leaderOpExecutor == null) {
            return false;
        } else {
            return leaderOpExecutor.sendResultToChannel(channel);
        }
    }

    public StatementBase getParsedStmt() {
        return parsedStmt;
    }

    // A packet is parsed as a whole, so a SET in it may have changed the settings before this statement runs.
    void setParserSettings(PreparedQuery.ParserSettings parserSettings) {
        this.parserSettings = parserSettings;
    }

    public String getPreparedStmtId() {
        // For EXECUTE, either `parsedStmt` is an `ExecuteStmt`, or `prepareStmtContext` has already been set.
        // Initially, `parsedStmt` is an `ExecuteStmt`. After it matches the corresponding `PrepareStmt`, `parsedStmt` is replaced
        // with a `QueryStatement`, while `prepareStmtContext` stores the associated `PrepareStmt` information.
        if (parsedStmt != null && parsedStmt instanceof ExecuteStmt) {
            ExecuteStmt executeStmt = (ExecuteStmt) parsedStmt;
            return executeStmt.getStmtName();
        }
        if (prepareStmtContext != null) {
            return prepareStmtContext.getStmt().getName();
        }

        // For PREPARE.
        if (parsedStmt != null && parsedStmt instanceof PrepareStmt) {
            PrepareStmt prepareStmt = (PrepareStmt) parsedStmt;
            return prepareStmt.getName();
        }
        return null;
    }

    /**
     * The execution timeout varies among different statements:
     * 1. SELECT:
     *    - If session query_timeout is not explicitly overridden, table_query_timeout (if set) can take effect.
     *    - If session query_timeout is explicitly overridden, always use session query_timeout.
     * 2. DML: use insert_timeout or statement-specified timeout
     * 3. ANALYZE: use fe_conf.statistic_collect_query_timeout
     */
    public int getExecTimeout() {
        // Metadata workers may inspect a parent executor while their own context is thread-bound.
        // Resolve the timeout against this statement's context, not the worker's session.
        if (parsedStmt instanceof CreateTableAsSelectStmt ctas) {
            Map<String, String> properties = ctas.getInsertStmt().getProperties();
            if (properties.containsKey(LoadStmt.TIMEOUT_PROPERTY)) {
                try {
                    return Integer.parseInt(properties.get(LoadStmt.TIMEOUT_PROPERTY));
                } catch (NumberFormatException e) {
                    // ignore
                }
            }
            return context.getSessionVariable().getInsertTimeoutS();
        } else if (parsedStmt instanceof DmlStmt) {
            Map<String, String> properties = ((DmlStmt) parsedStmt).getProperties();
            if (properties.containsKey(LoadStmt.TIMEOUT_PROPERTY)) {
                try {
                    return Integer.parseInt(properties.get(LoadStmt.TIMEOUT_PROPERTY));
                } catch (NumberFormatException e) {
                    // ignore
                }
            }
            return context.getSessionVariable().getInsertTimeoutS();
        } else if (parsedStmt instanceof AnalyzeStmt) {
            return (int) Config.statistic_collect_query_timeout;
        } else {
            // For SELECT queries:
            // session query_timeout is authoritative if explicitly overridden
            ConnectContext ctx = context;
            int sessionQueryTimeout = ctx.getSessionVariable().getQueryTimeoutS();
            boolean sessionTimeoutOverridden = ctx.isSessionQueryTimeoutOverridden();
            if (parsedStmt instanceof QueryStatement) {
                try {
                    Map<TableName, Table> tables = AnalyzerUtils.collectAllTable(parsedStmt);
                    int minTableTimeout = -1;
                    String tableName = null;

                    // get minimum timeout among all tables
                    for (Map.Entry<TableName, Table> entry : tables.entrySet()) {
                        Table table = entry.getValue();
                        if (table instanceof OlapTable) {
                            OlapTable olapTable = (OlapTable) table;
                            int tableTimeout = olapTable.getTableQueryTimeout();
                            if (tableTimeout > 0) {
                                if (minTableTimeout < 0 || tableTimeout < minTableTimeout) {
                                    minTableTimeout = tableTimeout;
                                    tableName = entry.getKey() != null ? entry.getKey().toString() : table.getName();
                                }
                            }
                        }
                    }

                    // If table timeout is set, use it when session timeout is not explicitly overridden.
                    if (minTableTimeout > 0) {
                        tableQueryTimeoutTableName = tableName;
                        tableQueryTimeoutValue = minTableTimeout;
                        if (!sessionTimeoutOverridden) {
                            return minTableTimeout;
                        }
                        return sessionQueryTimeout;
                    } else {
                        tableQueryTimeoutTableName = null;
                        tableQueryTimeoutValue = -1;
                    }
                } catch (Exception e) {
                    LOG.warn("Cannot collect tables for table_query_timeout check, use cluster timeout", e);
                    tableQueryTimeoutTableName = null;
                    tableQueryTimeoutValue = -1;
                }
            }
            return sessionQueryTimeout;
        }
    }

    public String getExecType() {
        if (parsedStmt instanceof InsertStmt || parsedStmt instanceof CreateTableAsSelectStmt) {
            return "Insert";
        } else if (parsedStmt instanceof UpdateStmt) {
            return "Update";
        } else if (parsedStmt instanceof DeleteStmt) {
            return "Delete";
        } else if (parsedStmt instanceof MergeIntoStmt) {
            return "MergeInto";
        } else {
            return "Query";
        }
    }

    public boolean isExecLoadType() {
        return parsedStmt instanceof DmlStmt || parsedStmt instanceof CreateTableAsSelectStmt;
    }

    public Pair<String, Integer> getTableQueryTimeoutInfo() {
        if (tableQueryTimeoutTableName != null && tableQueryTimeoutValue > 0) {
            return Pair.create(tableQueryTimeoutTableName, tableQueryTimeoutValue);
        }
        return null;
    }

    public Set<String> getCatalogTypesInvolved() {
        return catalogTypesInvolved;
    }

    public static String toCatalogType(Table.TableType tableType) {
        switch (tableType) {
            case OLAP:
            case CLOUD_NATIVE:
            case MATERIALIZED_VIEW:
            case CLOUD_NATIVE_MATERIALIZED_VIEW:
                return "default";
            case HIVE:
            case HIVE_VIEW:
                return "hive";
            case ICEBERG:
            case ICEBERG_VIEW:
                return "iceberg";
            case HUDI:
                return "hudi";
            case DELTALAKE:
                return "deltalake";
            case JDBC:
                return "jdbc";
            case PAIMON:
            case PAIMON_VIEW:
                return "paimon";
            case ODPS:
                return "odps";
            case KUDU:
                return "kudu";
            case LANCE:
                return "lance";
            case ELASTICSEARCH:
                return "elasticsearch";
            default:
                return "default";
        }
    }

    /**
     * Infer catalog type from the session's current catalog.
     * Used as a fallback for per-catalog-type metrics when the exec plan is unavailable
     * (e.g. query failed during analysis/planning).
     */
    private Set<String> catalogTypeFromSession() {
        String currentCatalog = context.getCurrentCatalog();
        if (currentCatalog == null || CatalogMgr.isInternalCatalog(currentCatalog)) {
            return Collections.singleton("default");
        }
        Catalog catalog = GlobalStateMgr.getCurrentState().getCatalogMgr().getCatalogByName(currentCatalog);
        if (catalog != null) {
            return Collections.singleton(catalog.getType().toLowerCase());
        }
        return Collections.singleton("default");
    }

    private Set<String> extractCatalogTypes(ExecPlan execPlan) {
        if (execPlan == null) {
            return Collections.emptySet();
        }
        List<ScanNode> scanNodes = execPlan.getScanNodes();
        if (scanNodes == null || scanNodes.isEmpty()) {
            return catalogTypeFromSession();
        }
        Set<String> types = new HashSet<>();
        for (ScanNode scanNode : scanNodes) {
            if (scanNode.getDesc() != null && scanNode.getDesc().getTable() != null) {
                types.add(toCatalogType(scanNode.getDesc().getTable().getType()));
            }
        }
        return types.isEmpty() ? Collections.singleton("default") : types;
    }

    private ExecPlan generateExecPlan() throws Exception {
        ExecPlan execPlan = null;

        // Collect optimizer timing only when explicitly enabled to avoid overhead on normal queries.
        // When enabled, we only dump the trace to logs on planning failure.
        if (Config.enable_dump_optimizer_trace_on_error) {
            Tracers.enableTraceMode(Tracers.Mode.TIMER);
            Tracers.enableTraceModule(Tracers.Module.BASE);
            Tracers.enableTraceModule(Tracers.Module.OPTIMIZER);
        }
        try (Timer ignored = Tracers.watchScope("Total")) {
            if (!isForwardToLeader()) {
                if (context.shouldDumpQuery()) {
                    if (context.getDumpInfo() == null) {
                        context.setDumpInfo(new QueryDumpInfo(context));
                    } else {
                        context.getDumpInfo().reset();
                    }
                    context.getDumpInfo().setOriginStmt(parsedStmt.getOrigStmt().originStmt);
                    context.getDumpInfo().setStatement(parsedStmt);
                }
                if (parsedStmt instanceof ShowStmt) {
                    com.starrocks.sql.analyzer.Analyzer.analyze(parsedStmt, context);
                    Authorizer.check(parsedStmt, context);

                    QueryStatement selectStmt =
                            ShowStmtToSelectStmtConverter.toSelectStmt((ShowStmt) parsedStmt);
                    if (selectStmt != null) {
                        parsedStmt = selectStmt;
                        execPlan = StatementPlanner.plan(parsedStmt, context);
                    }
                } else if (parsedStmt instanceof ExecuteStmt) {
                    ExecuteStmt executeStmt = (ExecuteStmt) parsedStmt;
                    com.starrocks.sql.analyzer.Analyzer.analyze(executeStmt, context);
                    prepareStmtContext = context.getPreparedStmt(executeStmt.getStmtName());
                    if (null == prepareStmtContext) {
                        throw new StarRocksPlannerException(ErrorType.INTERNAL_ERROR,
                                "prepare statement can't be found @ %s, maybe has expired",
                                executeStmt.getStmtName());
                    }
                    PrepareStmt prepareStmt = prepareStmtContext.getStmt();
                    parsedStmt = prepareStmtContext.getStmtToExecute(context)
                            .assignValues(executeStmt.getParamsExpr());
                    parsedStmt.setOrigStmt(originStmt);

                    if (prepareStmt.getInnerStmt().isExistQueryScopeHint()) {
                        processQueryScopeHint();
                        // execute() has recorded the warehouse of the session, the hint may name another one.
                        context.getAuditEventBuilder().setWarehouse(context.getCurrentWarehouseName());
                    }

                    try {
                        execPlan = PrepareStmtPlanner.plan(executeStmt, parsedStmt, context);
                    } catch (SemanticException e) {
                        if (e.getMessage().contains("Unknown partition")) {
                            throw new SemanticException(e.getMessage() +
                                    " maybe table partition changed after prepared statement creation");
                        } else {
                            throw e;
                        }
                    }
                } else {
                    // Sample-Based Tablet Pre-Split runs pre-plan; see InsertPreSplitHook for rationale.
                    InsertPreSplitHook.maybeRunPreSplit(parsedStmt, context);
                    execPlan = StatementPlanner.plan(parsedStmt, context);
                    if (parsedStmt instanceof QueryStatement && context.shouldDumpQuery()) {
                        context.getDumpInfo().setExplainInfo(execPlan.getExplainString(TExplainLevel.COSTS));
                    }
                }
            }
        // When analysis/planning fails, no exec plan is available to extract catalog types from scan nodes.
        // Fall back to the session's current catalog so that per-catalog-type error metrics
        // (e.g. catalog_query_analysis_err) are still recorded in auditAfterExec().
        } catch (SemanticException e) {
            logOptimizerTraceOnGenerateExecPlanFailure(e);
            dumpException(e);
            catalogTypesInvolved = catalogTypeFromSession();
            throw new AnalysisException(e.getMessage(), e);
        } catch (StarRocksPlannerException e) {
            logOptimizerTraceOnGenerateExecPlanFailure(e);
            dumpException(e);
            catalogTypesInvolved = catalogTypeFromSession();
            if (e.getType().equals(ErrorType.USER_ERROR)) {
                throw e;
            } else {
                LOG.warn("Planner error: {}", LogUtil.redactSqlForLog(getOriginStmtInString(), parsedStmt),
                        LogUtil.desensitize(e));
                throw e;
            }
        } catch (Exception e) {
            logOptimizerTraceOnGenerateExecPlanFailure(e);
            catalogTypesInvolved = catalogTypeFromSession();
            throw e;
        }
        lastExecPlan = execPlan;
        catalogTypesInvolved = extractCatalogTypes(execPlan);
        return execPlan;
    }

    private void logOptimizerTraceOnGenerateExecPlanFailure(Throwable e) {
        String qid = DebugUtil.printId(context.getQueryId());
        String sql = LogUtil.redactSqlForLog(originStmt == null ? "" : originStmt.originStmt, parsedStmt);
        String err = e == null ? "" :
                (e.getClass().getSimpleName() + ": " + LogUtil.desensitizeText(StringUtils.defaultString(e.getMessage())));

        // the trace prints every timer name, and some quote the query; the profile below falls back to stage timings
        if (Config.enable_dump_optimizer_trace_on_error && !Config.enable_sql_desensitize_in_log) {
            String trace = Tracers.printScopeTimer();
            if (StringUtils.isNotBlank(trace)) {
                final int maxLen = 64 * 1024;
                if (trace.length() > maxLen) {
                    trace = trace.substring(0, maxLen) + "\n... truncated ...";
                }
                LOG.warn("Generate exec plan failed, dump optimizer trace (trace times optimizer)." +
                        " query_id={}, err={}\n{}\nsql={}", qid, err, trace, sql);
                return;
            }
        }

        // Keep the error and profile before potentially huge SQL so log collection truncation preserves them.
        LOG.warn("Generate exec plan failed. Planner profile: query_id={}, err={}, profile={}, sql={}",
                qid, err, buildPlannerProfile(), sql);
    }

    // Under enable_sql_desensitize_in_log, only the timings of the fixed stages: other timer names (e.g. the Iceberg
    // split timers), vars and reasons (e.g. MV rewrite failures) can quote the query.
    private static RuntimeProfile buildPlannerProfile() {
        RuntimeProfile plannerProfile = new RuntimeProfile("Planner");
        if (!Config.enable_sql_desensitize_in_log) {
            Tracers.toRuntimeProfile(plannerProfile);
            return plannerProfile;
        }
        for (String stage : PLANNER_STAGE_TIMERS) {
            Tracers.getSpecifiedTimer(stage).ifPresent(timer ->
                    plannerProfile.addInfoString(stage, DebugUtil.getPrettyStringMs(timer.getTotalTime())));
        }
        return plannerProfile;
    }

    // Execute one statement.
    // Exception:
    // IOException: talk with client failed.
    public void execute() throws Exception {
        long beginTimeInNanoSecond = TimeUtils.getStartTime();
        context.setStmtId(STMT_ID_GENERATOR.incrementAndGet());
        context.setIsForward(false);
        context.setCurrentThreadId(Thread.currentThread().getId());

        // A statement replaces the previous statement's diagnostics, following the MySQL
        // diagnostics area. Three statement classes are exempt while they succeed: SET,
        // transaction control, and SHOW (which covers SHOW WARNINGS / SHOW ERRORS reading the
        // buffer back), so a load's warnings stay readable across the SET / COMMIT / SHOW
        // statements a client typically issues before checking them. This is narrower than the
        // MySQL rule, which exempts every statement that uses no tables and generates no
        // messages. A failing statement of any class, including the three above, still replaces
        // the buffer with its own error (see the finally block below).
        boolean preservesDiagnosticsArea = parsedStmt instanceof ShowStmt
                || parsedStmt instanceof SetStmt
                || parsedStmt instanceof BeginStmt
                || parsedStmt instanceof CommitStmt
                || parsedStmt instanceof RollbackStmt;
        if (!preservesDiagnosticsArea) {
            context.clearWarnings();
        }

        SessionVariable sessionVariableBackup = context.getSessionVariable();
        ComputeResource computeResourceBackup = context.getCurrentComputeResourceNoAcquire();
        // set true to change session variable
        boolean skipRestore = false;
        boolean restoreComputeResourceForWarehouseHint = shouldRestoreComputeResourceForQueryScopeHint(parsedStmt);
        // set execution id.
        // For statements other than `cache select`, try to use query id as execution id when execute first time.
        UUID uuid = context.getQueryId();
        if (!sessionVariableBackup.isEnableCacheSelect()) {
            context.setExecutionId(UUIDUtil.toTUniqueId(uuid));
        }

        // if use http protocol, use httpResultSender to send result to netty channel
        if (context instanceof HttpConnectContext) {
            httpResultSender = new HttpResultSender((HttpConnectContext) context);
        }

        final boolean shouldMarkIdleCheck = shouldMarkIdleCheck(parsedStmt);
        final Long originWarehouseId = context.getCurrentWarehouseIdAllowNull();
        if (shouldMarkIdleCheck && originWarehouseId != null) {
            WarehouseIdleChecker.increaseRunningSQL(originWarehouseId);
        }

        final boolean originSkipIcebergCache = context.isOnlyReadIcebergCache();
        if (parsedStmt instanceof InsertStmt || parsedStmt instanceof CreateTableAsSelectStmt) {
            context.setOnlyReadIcebergCache(true);
        } else if (parsedStmt instanceof RefreshMaterializedViewStatement 
                || parsedStmt instanceof CreateMaterializedViewStatement) {
            context.setOnlyReadIcebergCache(true);
        }

        RecursiveCTEExecutor cteExecutor = null;
        try {
            if (parsedStmt instanceof PrepareStmt prepareStmt) {
                // before the hints of the statement change the session
                prepareStmtContext = new PrepareStmtContext(prepareStmt, context, null,
                        parserSettings != null ? parserSettings : PreparedQuery.ParserSettings.of(sessionVariableBackup));
            }
            context.getState().setIsQuery(context.isQueryStmt(parsedStmt));
            if (parsedStmt.isExistQueryScopeHint()) {
                processQueryScopeHint();
            }

            // set warehouse for auditLog
            context.getAuditEventBuilder()
                    .setWarehouse(context.getCurrentWarehouseName())
                    .setCNGroup(context.getCurrentComputeResourceName());
            LOG.debug("set warehouse {} for stmt: {}", context.getCurrentWarehouseName(), parsedStmt);
            if (parsedStmt.isExplain()) {
                // reset the explain level to avoid the previous explain level affect the current query.
                context.setExplainLevel(parsedStmt.getExplainLevel());
            } else {
                context.setExplainLevel(null);
            }

            if (RecursiveCTEAstCheck.hasRecursiveCte(parsedStmt, context)) {
                redirectStatus = RedirectStatus.FORWARD_WITH_SYNC;
                if (isForwardToLeader()) {
                    context.setIsForward(true);
                    forwardToLeader();
                    return;
                }
                cteExecutor = new RecursiveCTEExecutor(context);
                parsedStmt = cteExecutor.splitOuterStmt(parsedStmt);
                if (parsedStmt.isExplain()) {
                    // Every time set no send flag and clean all data in buffer
                    context.getMysqlChannel().reset();
                    String explainString = cteExecutor.explainCTE(parsedStmt);
                    handleExplainStmt(explainString);
                    return;
                } else {
                    cteExecutor.prepareRecursiveCTE();
                }
            }

            redirectStatus = RedirectStatus.getRedirectStatus(parsedStmt);
            // for explain query, we can trace even if optimizer fails and execPlan is null
            // for refresh materialized view, use handleDdlStmt instead.
            if (parsedStmt.isExplainTrace() && !(parsedStmt instanceof RefreshMaterializedViewStatement)) {
                if (isForwardToLeader()) {
                    context.setIsForward(true);
                    forwardToLeader();
                    return;
                }

                ExecPlan execPlan = null;
                try {
                    execPlan = generateExecPlan();
                } catch (Exception e) {
                    LOG.warn("Generate exec plan failed for explain stmt: {}",
                            LogUtil.redactSqlForLog(getOriginStmtInString(), parsedStmt), LogUtil.desensitize(e));
                }
                handleExplainExecPlan(execPlan);
                return;
            }

            // Register as a planning query so it is visible in current_queries during optimization.
            // The planning entry is removed before handleQueryStmt/handleDMLStmt re-registers
            // with the real Coordinator, avoiding AlreadyExistsException from putIfAbsent.
            ExecPlan execPlan;
            context.setPlanning(true);
            try {
                QeProcessorImpl.INSTANCE.registerQuery(context.getExecutionId(),
                        QeProcessorImpl.QueryInfo.fromPlanningQuery(context, getRedactedOriginStmtInString()));
            } catch (Exception e) {
                LOG.warn("Failed to register planning query: {}", DebugUtil.printId(context.getExecutionId()), e);
            }
            try {
                execPlan = generateExecPlan();
            } finally {
                context.setPlanning(false);
                QeProcessorImpl.INSTANCE.unregisterQuery(context.getExecutionId());
            }

            // no need to execute http query dump request in BE
            if (context.isHTTPQueryDump) {
                return;
            }

            // For follower: verify sql in BlackList before forward to leader
            // For leader: if this is a proxy sql, no need to verify sql in BlackList because every fe has its own blacklist
            if ((parsedStmt instanceof QueryStatement || parsedStmt instanceof InsertStmt
                    || parsedStmt instanceof CreateTableAsSelectStmt)
                    && Config.enable_sql_blacklist && !parsedStmt.isExplain() && !isProxy) {
                OriginStatement origStmt = parsedStmt.getOrigStmt();
                if (context.isStatisticsConnection() || context.isStatisticsJob()) {
                    // For statistics connection or job, we trust it and skip sql blacklist check
                    LOG.debug("skip sql blacklist check for statistics connection or job. stmt: {}",
                            origStmt.originStmt);
                } else if (origStmt != null) {
                    String originSql = origStmt.originStmt.trim()
                            .toLowerCase().replaceAll(" +", " ");
                    // If this sql is in blacklist, show message.
                    GlobalStateMgr.getCurrentState().getSqlBlackList().verifying(originSql);
                    if (Config.enable_sql_digest || context.getSessionVariable().isEnableSQLDigest()) {
                        String digest = ConnectProcessor.computeStatementDigest(parsedStmt);
                        if (!digest.isEmpty()) {
                            GlobalStateMgr.getCurrentState().getSqlDigestBlackList().verifying(digest);
                        }
                    }
                }
            }

            if (isForwardToLeader()) {
                context.setIsForward(true);
                if (!(parsedStmt instanceof ShowBackendsStmt) || !canUseBackendSnapshot()) {
                    forwardToLeader();
                    return;
                }
                if (forwardShowBackends()) {
                    return;
                }
                // Forwarded statements skipped analysis and authorization. Re-enter the usual local
                // SHOW path, including the OPERATE / NODE check and local MySQL result handling.
                leaderOpExecutor = null;
                context.setIsForward(false);
                isForwardToLeaderOpt = Optional.of(false);
                execPlan = generateExecPlan();
            } else {
                LOG.debug("no need to transfer to Leader. stmt: {}", context.getStmtId());
            }

            if (parsedStmt instanceof QueryStatement) {
                final boolean isStatisticsJob = AnalyzerUtils.isStatisticsJob(context, parsedStmt);
                context.setStatisticsJob(isStatisticsJob);

                // Record planner costs in audit log
                Preconditions.checkNotNull(execPlan, "query must has a plan");

                int retryTime = Config.max_query_retry_time;
                ExecuteExceptionHandler.RetryContext retryContext =
                        new ExecuteExceptionHandler.RetryContext(0, execPlan, context, parsedStmt);
                for (int i = 0; i < retryTime; i++) {
                    boolean needRetry = false;
                    Throwable failure = null;
                    retryContext.setRetryTime(i);
                    // The plan this attempt actually runs. A previous iteration's
                    // ExecuteExceptionHandler.handle() may have replaced it via rebuildExecPlan(), so the
                    // profile and EXPLAIN ANALYZE below must describe this plan rather than the one the
                    // first planning produced -- otherwise the new coordinator's runtime counters are
                    // paired with a stale operator tree. retryContext owns the current plan; this is only
                    // a per-attempt snapshot of it, distinct from lastExecPlan, which tracks the latest
                    // generated plan for the failure dump in fe.plan.log.
                    final ExecPlan attemptPlan = retryContext.getExecPlan();
                    final long attemptStartMs = System.currentTimeMillis();
                    try {
                        //reset query id for each retry
                        if (i > 0) {
                            // Re-read the cancellation flag: a KILL can land between the gate below and
                            // here, because the finally block does real work in between (profile cleanup,
                            // compute-resource re-acquisition). Without this, a query stopped in that
                            // window still gets a fresh coordinator and is redeployed. This narrows the
                            // window rather than closing it -- cancel() and the coord handoff inside
                            // handleQueryStmt are still not atomic, which predates this path.
                            if (isCancelled()) {
                                throw new StarRocksException("Query has been cancelled");
                            }
                            uuid = UUIDUtil.genUUID();
                            LOG.info("transfer QueryId: {} to {}", DebugUtil.printId(context.getQueryId()),
                                    DebugUtil.printId(uuid));
                            context.setExecutionId(UUIDUtil.toTUniqueId(uuid));
                            // The failed attempt left its error in the state, and the profile of this one reads it.
                            boolean isQuery = context.getState().isQuery();
                            context.getState().reset();
                            context.getState().setIsQuery(isQuery);
                            retryContext.prepareRetry();
                        }

                        handleQueryStmt(attemptPlan);
                        break;
                    } catch (Exception e) {
                        failure = e;
                        // For Arrow Flight SQL, FE doesn't know whether the client has already pull data from BE.
                        // So FE cannot decide whether it is able to retry.
                        if (i == retryTime - 1 || context.isArrowFlightSql()) {
                            throw e;
                        }
                        ExecuteExceptionHandler.handle(e, retryContext);
                        // sync lastExecPlan in case rebuildExecPlan produced a new plan
                        lastExecPlan = retryContext.getExecPlan();
                        // Two things make a retry unsafe. Results already on the wire (isSend), and a
                        // cancellation that has reached this statement: KILL QUERY or a closed client
                        // sets `cancelled`, and without this check a retryable failure recorded before
                        // the KILL would still start a whole new execution of a query someone stopped.
                        if (!context.getMysqlChannel().isSend() && !isCancelled()) {
                            String originStmt;
                            if (parsedStmt.getOrigStmt() != null) {
                                originStmt = parsedStmt.getOrigStmt().originStmt;
                            } else {
                                originStmt = this.originStmt.originStmt;
                            }
                            needRetry = true;
                            LOG.warn("retry {} times. stmt: {}", (i + 1),
                                    LogUtil.redactSqlForLog(originStmt, parsedStmt));
                        } else {
                            throw e;
                        }
                    } catch (Error e) {
                        failure = e;
                        throw e;
                    } finally {
                        recordScanStatsAttempt(i, attemptStartMs, attemptPlan, needRetry);
                        boolean isAsync = false;
                        try {
                            if (needRetry) {
                                // If the runtime profile is enabled, then we need to clean up the profile record related
                                // to this failed execution.
                                String queryId = DebugUtil.printId(context.getExecutionId());
                                ProfileManager.getInstance().removeProfile(queryId);
                                // reset compute resource
                                context.ensureCurrentComputeResourceAvailable();
                            } else {
                                if (failure != null) {
                                    // The final profile is built below from the state, before the exception reaches
                                    // the handlers of this method, and a failure that no BE reported, e.g. the client
                                    // is gone, has not touched the state yet. Not for an attempt that is retried:
                                    // MySQLReadListener stops the query of a client that left only while it is running.
                                    context.getState().setError(LogUtil.getUnwoundExceptionMessage(failure));
                                }
                                // Release all resources after the query finish as soon as possible, as query profile is
                                // asynchronous which can be delayed a long time.
                                if (coord != null) {
                                    coord.onReleaseSlots();
                                }

                                if (context.isProfileEnabled()) {
                                    isAsync = tryProcessProfileAsync(attemptPlan, i);
                                    if (parsedStmt.isExplainAnalyze()) {
                                        if (coord != null && coord.isShortCircuit()) {
                                            throw new StarRocksException(
                                                    "short circuit point query doesn't suppot explain analyze stmt, " +
                                                            "you can set it off by using  set enable_short_circuit=false");
                                        }
                                        handleExplainStmt(ExplainAnalyzer.analyze(
                                                ProfilingExecPlan.buildFrom(attemptPlan), profile, null,
                                                context.getSessionVariable().getColorExplainOutput()));
                                    }
                                }
                            }

                            if (context.getState().isError()) {
                                LOG.warn("Query {} failed. Planner profile : {}",
                                        context.getQueryId().toString(), buildPlannerProfile());
                            }
                        } finally {
                            if (isAsync) {
                                QeProcessorImpl.INSTANCE.monitorQuery(context.getExecutionId(),
                                        System.currentTimeMillis() +
                                                context.getSessionVariable().getProfileTimeout() * 1000L);
                            } else {
                                QeProcessorImpl.INSTANCE.unregisterQuery(context.getExecutionId());
                            }
                            // The record ties this query to the tuning guides it was planned with. A successful
                            // run consumes it in analyzePlanWithExecStats. Settle it here in every other way the
                            // query ends: a failure without a result batch, e.g. an instance that runs out of
                            // memory before returning statistics, is only visible in the coordinator status.
                            if (!needRetry) {
                                handleTuningGuidesOfFailedQuery(coord != null ? coord.getExecStatus() : Status.OK);
                            }
                        }
                    }
                }
            } else if (parsedStmt instanceof SetStmt) {
                // set statement will ignore hint.
                handleSetStmt();
                skipRestore = context.getState().getStateType().equals(MysqlStateType.OK);
            } else if (parsedStmt instanceof RefreshConnectionsStmt) {
                handleRefreshConnectionsStmt();
            } else if (parsedStmt instanceof UseDbStmt) {
                handleUseDbStmt();
            } else if (parsedStmt instanceof SetWarehouseStmt) {
                handleSetWarehouseStmt();
                skipRestore = context.getState().getStateType().equals(MysqlStateType.OK);
            } else if (parsedStmt instanceof UseCatalogStmt) {
                handleUseCatalogStmt();
            } else if (parsedStmt instanceof SetCatalogStmt) {
                handleSetCatalogStmt();
            } else if (parsedStmt instanceof CreateTableAsSelectStmt) {
                handleCreateTableAsSelectStmt(beginTimeInNanoSecond);
            } else if (parsedStmt instanceof DmlStmt dmlStmt) {
                execPlan = handleDMLStmtRetryingPlainInsertConflict(execPlan, dmlStmt);
            } else if (parsedStmt instanceof DdlStmt) {
                handleDdlStmt();
            } else if (parsedStmt instanceof ShowStmt) {
                handleShow();
            } else if (parsedStmt instanceof KillStmt) {
                handleKill();
            } else if (parsedStmt instanceof ExportStmt) {
                handleExportStmt(context.getQueryId());
            } else if (parsedStmt instanceof UnsupportedStmt) {
                handleUnsupportedStmt();
            } else if (parsedStmt instanceof AnalyzeStmt) {
                handleAnalyzeStmt();
            } else if (parsedStmt instanceof AnalyzeProfileStmt) {
                handleAnalyzeProfileStmt();
            } else if (parsedStmt instanceof DropHistogramStmt) {
                handleDropHistogramStmt();
            } else if (parsedStmt instanceof DropStatsStmt) {
                handleDropStatsStmt();
            } else if (parsedStmt instanceof KillAnalyzeStmt) {
                handleKillAnalyzeStmt();
            } else if (parsedStmt instanceof AddSqlBlackListStmt) {
                handleAddSqlBlackListStmt();
            } else if (parsedStmt instanceof DelSqlBlackListStmt) {
                handleDelSqlBlackListStmt();
            } else if (parsedStmt instanceof AddSqlDigestBlackListStmt) {
                handleAddSqlDigestBlackListStmt();
            } else if (parsedStmt instanceof DelSqlDigestBlackListStmt) {
                handleDelSqlDigestBlackListStmt();
            } else if (parsedStmt instanceof ExecuteAsStmt) {
                handleExecAsStmt();
            } else if (parsedStmt instanceof ExecuteScriptStmt) {
                handleExecScriptStmt();
            } else if (parsedStmt instanceof SetRoleStmt) {
                handleSetRole();
            } else if (parsedStmt instanceof SetDefaultRoleStmt) {
                handleSetDefaultRole();
            } else if (parsedStmt instanceof UpdateFailPointStatusStatement) {
                handleUpdateFailPointStatusStmt();
            } else if (parsedStmt instanceof PrepareStmt) {
                handlePrepareStmt(execPlan);
            } else if (parsedStmt instanceof DeallocateStmt) {
                handleDeallocateStmt();
            } else if (parsedStmt instanceof AddBackendBlackListStmt) {
                handleAddBackendBlackListStmt();
            } else if (parsedStmt instanceof DelBackendBlackListStmt) {
                handleDelBackendBlackListStmt();
            } else if (parsedStmt instanceof AddComputeNodeBlackListStmt) {
                handleAddComputeNodeBlackListStmt();
            } else if (parsedStmt instanceof DelComputeNodeBlackListStmt) {
                handleDelComputeNodeBlackListStmt();
            } else if (parsedStmt instanceof PlanAdvisorStmt) {
                handlePlanAdvisorStmt();
            } else if (parsedStmt instanceof TranslateStmt) {
                handleTranslateStmt();
            } else if (parsedStmt instanceof BeginStmt) {
                if (context.getSessionVariable().isEnableSqlTransaction()) {
                    TransactionStmtExecutor.beginStmt(context, (BeginStmt) parsedStmt);
                } else {
                    // transaction disabled: keep syntax only, do nothing and return OK
                    context.getState().setOk(0, 0, "");
                }
            } else if (parsedStmt instanceof CommitStmt) {
                if (context.getSessionVariable().isEnableSqlTransaction() || context.getTxnId() != 0) {
                    TransactionStmtExecutor.commitStmt(context, (CommitStmt) parsedStmt);
                } else {
                    // transaction disabled: keep syntax only, do nothing and return OK
                    context.getState().setOk(0, 0, "");
                }
            } else if (parsedStmt instanceof RollbackStmt) {
                if (context.getSessionVariable().isEnableSqlTransaction() || context.getTxnId() != 0) {
                    TransactionStmtExecutor.rollbackStmt(context, (RollbackStmt) parsedStmt);
                } else {
                    // transaction disabled: keep syntax only, do nothing and return OK
                    context.getState().setOk(0, 0, "");
                }
            } else {
                context.getState().setError("Do not support this query.");
            }
        } catch (IOException e) {
            LOG.warn("execute IOException ", LogUtil.desensitize(e));
            // the exception happens when interact with client
            // this exception shows the connection is gone
            context.getState().setError(e.getMessage());
            context.getState().setErrType(QueryState.ErrType.IO_ERR);
        } catch (LargeInPredicateException e) {
            // Re-throw LargeInPredicateException to trigger a full retry from parser stage
            // The query will be re-parsed and re-executed with enable_large_in_predicate=false
            // to use the traditional expression-based approach instead of raw constant optimization
            String sql = originStmt != null ? originStmt.originStmt : "";
            String truncatedSql = sql.length() > 200 ? sql.substring(0, 200) + "..." : sql;
            LOG.error("LargeInPredicate optimization failed, sql: {}, error: {}. Will retry with" +
                    " enable_large_in_predicate=false.", LogUtil.redactSqlForLog(truncatedSql, parsedStmt),
                    LogUtil.desensitizeText(e.getMessage()));
            throw e;
        } catch (StarRocksException e) {
            String sql = originStmt != null ? originStmt.originStmt : "";
            // analysis exception only print message, not print the stack
            LOG.info("execute Exception, error: {}, sql: {}", LogUtil.desensitizeMessage(e),
                    LogUtil.redactSqlForLog(sql, parsedStmt));
            context.getState().setError(LogUtil.getUnwoundExceptionMessage(e));
            if (parsedStmt instanceof KillStmt) {
                // ignore kill stmt execute err(not monitor it)
                context.getState().setErrType(QueryState.ErrType.IGNORE_ERR);
            } else if (e instanceof SqlBlacklistedException) {
                context.getState().setErrType(QueryState.ErrType.BLACKLISTED);
            } else if (e instanceof PlanSizeLimit.ExceededException) {
                // Raised after planning but caused by the query itself, not by the cluster.
                context.getState().setErrType(QueryState.ErrType.ANALYSIS_ERR);
            } else if (e instanceof TimeoutException) {
                context.getState().setErrType(QueryState.ErrType.EXEC_TIME_OUT);
            } else if (e instanceof NoAliveBackendException) {
                context.getState().setErrType(QueryState.ErrType.INTERNAL_ERR);
            } else {
                // If planning completed (lastExecPlan != null) the exception is from execution
                // (e.g. BE CORRUPTION/CANCELLED), not from analysis — classify as INTERNAL_ERR.
                // Only fall back to ANALYSIS_ERR when planning itself failed (no plan was produced).
                if (lastExecPlan != null) {
                    context.getState().setErrType(QueryState.ErrType.INTERNAL_ERR);
                } else {
                    context.getState().setErrType(QueryState.ErrType.ANALYSIS_ERR);
                }
            }
        } catch (Throwable e) {
            String sql = originStmt != null ? originStmt.originStmt : "";
            LOG.warn("execute Exception, sql: {}", LogUtil.redactSqlForLog(sql, parsedStmt),
                    LogUtil.desensitize(e));
            context.getState().setError(LogUtil.getUnwoundExceptionMessage(e));
            context.getState().setErrType(QueryState.ErrType.INTERNAL_ERR);
        } finally {
            GlobalStateMgr.getCurrentState().getMetadataMgr().removeQueryMetadata();
            if (context.getState().isError()) {
                // Surface the failing statement's error as a session diagnostic so SHOW ERRORS /
                // SHOW WARNINGS can read it back. The code mirrors the ERR packet (default 1064).
                if (preservesDiagnosticsArea) {
                    // A failure generates a message, which replaces the diagnostics area even for
                    // statement classes that preserve it on success (skipped at the top). This
                    // includes SHOW WARNINGS / SHOW ERRORS themselves: they only read the buffer
                    // back while they succeed, and a client that just received an ERR packet for
                    // one of them must find that error in the buffer, not the previous statement's
                    // diagnostics.
                    context.clearWarnings();
                }
                // A statement forwarded to the leader is answered with the leader's own ERR
                // packet, which ConnectProcessor.finalizeCommand() relays verbatim. TMasterOpResult
                // brings the message back but carries no error code, so LeaderOpExecutor leaves
                // this QueryState without one and a diagnostic built here would pair the leader's
                // message with the local 1064 fallback, disagreeing with the code the client just
                // read. Record nothing in that case, matching the empty result a follower already
                // returns for the warnings of a forwarded statement. getOutputPacket() is non-null
                // exactly when a leader result came back, which is the same condition
                // finalizeCommand() uses to pick the leader's packet.
                if (getOutputPacket() == null) {
                    context.addWarning(QueryWarning.fromErrorState(context.getState()));
                }
                ExecuteExceptionHandler.logFailedQueryPlan(lastExecPlan, context, originStmt);
                if (coord != null) {
                    coord.cancel(PPlanFragmentCancelReason.INTERNAL_ERROR, context.getState().getErrorMessage());
                }
            }

            if (coord != null) {
                coord.clearExternalResources();
            }

            if (parsedStmt != null && parsedStmt.isExistQueryScopeHint()) {
                clearQueryScopeHintContext();
            }

            // restore session variable in connect context
            if (!skipRestore) {
                context.setSessionVariable(sessionVariableBackup);
            }

            if (shouldMarkIdleCheck && originWarehouseId != null) {
                WarehouseIdleChecker.decreaseRunningSQL(originWarehouseId,
                        getRedactedOriginStmtInString());
            }

            recordExecStatsIntoContext();

            // process post-action after query is finished
            context.onQueryFinished();

            // Restore compute resource only when a query-scope hint changed the warehouse.
            // For normal statements (no hint), the compute resource may have been legitimately
            // updated during execution (e.g., reset due to unavailability), and we must not
            // overwrite those safety updates. Restore after onQueryFinished() so that audit
            // CN group reflects the actual execution resource.
            if (!skipRestore && restoreComputeResourceForWarehouseHint) {
                context.setCurrentComputeResource(computeResourceBackup);
            }
            context.setOnlyReadIcebergCache(originSkipIcebergCache);
            if (cteExecutor != null) {
                cteExecutor.finalizeRecursiveCTE();
            }
        }
    }

    /**
     * record execution stats for all kinds of statement
     * some statements may execute multiple statement which will also create multiple StmtExecutor, so here
     * we accumulate them into the ConnectContext instead of using the last one
     */
    public void recordExecStatsIntoContext() {
        PQueryStatistics execStats = getQueryStatisticsForAuditLog();
        context.getAuditEventBuilder().addCpuCostNs(execStats.getCpuCostNs() != null ? execStats.getCpuCostNs() : 0);
        context.getAuditEventBuilder()
                .addMemCostBytes(execStats.getMemCostBytes() != null ? execStats.getMemCostBytes() : 0);
        context.getAuditEventBuilder().addScanBytes(execStats.getScanBytes() != null ? execStats.getScanBytes() : 0);
        context.getAuditEventBuilder().addScanRows(execStats.getScanRows() != null ? execStats.getScanRows() : 0);
        context.getAuditEventBuilder().addSpilledBytes(execStats.spillBytes != null ? execStats.spillBytes : 0);
        context.getAuditEventBuilder().addReadLocalCnt(execStats.readLocalCnt != null ? execStats.readLocalCnt : 0);
        context.getAuditEventBuilder().addReadRemoteCnt(execStats.readRemoteCnt != null ? execStats.readRemoteCnt : 0);
        context.getAuditEventBuilder().setReturnRows(execStats.returnedRows == null ? 0 : execStats.returnedRows);
        context.getAuditEventBuilder().addTransmittedBytes(execStats.transmittedBytes != null ? execStats.transmittedBytes : 0);
        if (execStats.aiStatistics != null) {
            AIExecutionStatisticsPB ai = execStats.aiStatistics;
            context.getAuditEventBuilder()
                    .addAITaskCount(ai.taskCount)
                    .addAIRequestCount(ai.requestCount)
                    .addAIRetryCount(ai.retryCount)
                    .addAITimeoutCount(ai.timeoutCount)
                    .addAIErrorCount(ai.errorCount)
                    .addAIHttpTimeNs(ai.httpTimeNs)
                    .addAIPromptTokens(ai.promptTokens, ai.promptUsageCount)
                    .addAICompletionTokens(ai.completionTokens, ai.completionUsageCount)
                    .addAITotalTokens(ai.totalTokens, ai.totalUsageCount);
        }
    }

    private void clearQueryScopeHintContext() {
        Iterator<Map.Entry<String, UserVariable>> iterator = context.userVariables.entrySet().iterator();
        while (iterator.hasNext()) {
            Map.Entry<String, UserVariable> entry = iterator.next();
            if (entry.getValue().isFromHint()) {
                iterator.remove();
            }
        }
    }

    private Map<String, String> collectQueryScopeSetVarHints(StatementBase stmt) {
        Map<String, String> hintSvs = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        if (stmt instanceof ExecuteStmt) {
            // EXECUTE applies the hints of the statement that it runs.
            PrepareStmtContext prepared = context.getPreparedStmt(((ExecuteStmt) stmt).getStmtName());
            stmt = prepared == null ? null : prepared.getStmt().getInnerStmt();
        }
        if (stmt == null || !stmt.isExistQueryScopeHint()) {
            return hintSvs;
        }

        for (HintNode hint : stmt.getAllQueryScopeHints()) {
            if (!(hint instanceof SetVarHint)) {
                continue;
            }
            hintSvs.putAll(hint.getValue());
        }
        return hintSvs;
    }

    private boolean shouldRestoreComputeResourceForQueryScopeHint(StatementBase stmt) {
        String hintedWarehouse = collectQueryScopeSetVarHints(stmt).get(SessionVariable.WAREHOUSE_NAME);
        return hintedWarehouse != null && !StringUtils.equalsIgnoreCase(hintedWarehouse, context.getCurrentWarehouseName());
    }

    public void processQueryScopeSetVarHint() throws DdlException {
        Map<String, String> hintSvs = collectQueryScopeSetVarHints(parsedStmt);

        if (hintSvs.isEmpty()) {
            return;
        }

        SessionVariable clonedSessionVariable = context.sessionVariable.clone();
        // apply warehouse
        if (hintSvs.containsKey(SessionVariable.WAREHOUSE_NAME)) {
            context.applyWarehouseSessionVariable(hintSvs.get(SessionVariable.WAREHOUSE_NAME), clonedSessionVariable);
        }
        GlobalStateMgr.getCurrentState().getVariableMgr().applySessionVariable(hintSvs, clonedSessionVariable);
        context.setSessionVariable(clonedSessionVariable);
    }

    // support select hint e.g. select /*+ SET_VAR(query_timeout=1) */ sleep(3);
    public void processQueryScopeHint() throws DdlException {
        SessionVariable clonedSessionVariable = null;
        UUID queryId = context.getQueryId();
        final TUniqueId executionId = context.getExecutionId();

        Map<String, UserVariable> clonedUserVars = new ConcurrentHashMap<>(context.getUserVariables());
        boolean hasUserVariableHint = parsedStmt.getAllQueryScopeHints()
                .stream().anyMatch(hint -> hint instanceof UserVariableHint);
        if (hasUserVariableHint) {
            context.modifyUserVariablesCopyInWrite(clonedUserVars);
        }

        boolean executeSuccess = true;
        try {
            for (HintNode hint : parsedStmt.getAllQueryScopeHints()) {
                if (hint instanceof SetVarHint) {
                    if (clonedSessionVariable == null) {
                        clonedSessionVariable = context.sessionVariable.clone();
                    }
                    for (Map.Entry<String, String> entry : hint.getValue().entrySet()) {
                        if (entry.getKey().equalsIgnoreCase(SessionVariable.WAREHOUSE_NAME)) {
                            context.applyWarehouseSessionVariable(entry.getValue(), clonedSessionVariable);
                        }
                        GlobalStateMgr.getCurrentState().getVariableMgr().setSystemVariable(clonedSessionVariable,
                                new SystemVariable(entry.getKey(), new StringLiteral(entry.getValue())), true);
                    }
                }

                if (hint instanceof UserVariableHint) {
                    UserVariableHint userVariableHint = (UserVariableHint) hint;
                    for (Map.Entry<String, UserVariable> entry : userVariableHint.getUserVariables().entrySet()) {
                        if (context.userVariables.containsKey(entry.getKey())) {
                            throw new SemanticException(PARSER_ERROR_MSG.invalidUserVariableHint(entry.getKey(),
                                    "the user variable name in the hint must not match any existing variable names"));
                        }
                        // Every EXECUTE of a prepared statement shares this hint, so compute the value in a copy.
                        // The expression is copied too: the analyzer rewrites typeof(1), for example, in place.
                        UserVariable hinted = entry.getValue();
                        UserVariable userVariable = new UserVariable(hinted.getVariable(),
                                hinted.getUnevaluatedExpression().clone(), hinted.isFromHint(), hinted.getPos());
                        SetStmtAnalyzer.analyzeUserVariable(userVariable);
                        SetStmtAnalyzer.calcuteUserVariable(userVariable);
                        if (userVariable.getEvaluatedExpression() == null) {
                            // reset() below also clears this flag of the statement that has the hint, and nothing
                            // sets it again: the audit log and the query metrics would not count it as a query.
                            boolean isQuery = context.getState().isQuery();
                            try {
                                final UUID uuid = UUIDUtil.genUUID();
                                context.setQueryId(uuid);
                                context.setExecutionId(UUIDUtil.toTUniqueId(uuid));
                                userVariable.deriveUserVariableExpressionResult(context);
                            } finally {
                                context.setQueryId(queryId);
                                context.setExecutionId(executionId);
                                context.resetReturnRows();
                                context.getState().reset();
                                context.getState().setIsQuery(isQuery);
                            }
                        }
                        clonedUserVars.put(entry.getKey(), userVariable);
                    }
                }
            }
        } catch (Throwable t) {
            executeSuccess = false;
            throw t;
        } finally {
            if (hasUserVariableHint) {
                context.resetUserVariableCopyInWrite();
                if (executeSuccess) {
                    context.modifyUserVariables(clonedUserVars);
                }
            }
        }

        if (clonedSessionVariable != null) {
            context.setSessionVariable(clonedSessionVariable);
            context.getAuditEventBuilder().setCustomQueryId(clonedSessionVariable.getCustomQueryId());
        }
    }

    private boolean createTableCreatedByCTAS(CreateTableAsSelectStmt stmt) throws Exception {
        try {
            if (stmt instanceof CreateTemporaryTableAsSelectStmt) {
                CreateTemporaryTableStmt createTemporaryTableStmt = (CreateTemporaryTableStmt) stmt.getCreateTableStmt();
                createTemporaryTableStmt.setSessionId(context.getSessionId());
                return context.getGlobalStateMgr().getMetadataMgr().createTemporaryTable(context, createTemporaryTableStmt);
            } else {
                return context.getGlobalStateMgr().getMetadataMgr().createTable(context, stmt.getCreateTableStmt());
            }
        } catch (DdlException e) {
            throw new AnalysisException(e.getMessage());
        }
    }

    private void dropTableCreatedByCTAS(CreateTableAsSelectStmt stmt) throws Exception {
        if (stmt instanceof CreateTemporaryTableAsSelectStmt) {
            DropTemporaryTableStmt dropTemporaryTableStmt =
                    new DropTemporaryTableStmt(true, stmt.getCreateTableStmt().getTableRef(), true);
            dropTemporaryTableStmt.setSessionId(context.getSessionId());
            DDLStmtExecutor.execute(dropTemporaryTableStmt, context);
        } else {
            DDLStmtExecutor.execute(new DropTableStmt(
                    true, stmt.getCreateTableStmt().getTableRef(), true), context);
        }
    }

    private void handleCreateTableAsSelectStmt(long beginTimeInNanoSecond) throws Exception {
        CreateTableAsSelectStmt createTableAsSelectStmt = (CreateTableAsSelectStmt) parsedStmt;

        if (!createTableCreatedByCTAS(createTableAsSelectStmt)) {
            return;
        }

        // if create table failed should not drop table. because table may already exist,
        // and for other cases the exception will throw and the rest of the code will not be executed.
        try {
            // Set CTAS flag for metrics tracking
            context.setCTAS(true);
            InsertStmt insertStmt = createTableAsSelectStmt.getInsertStmt();
            ExecPlan execPlan = StatementPlanner.plan(insertStmt, context);
            // The plan that reads the source tables; the CTAS statement itself has none.
            scanStatsFallbackPlan = execPlan;
            handleDMLStmtWithProfile(execPlan, ((CreateTableAsSelectStmt) parsedStmt).getInsertStmt());
            if (context.getState().getStateType() == MysqlStateType.ERR) {
                dropTableCreatedByCTAS(createTableAsSelectStmt);
            }
        } catch (Throwable t) {
            LOG.warn("handle create table as select stmt fail", t);
            dropTableCreatedByCTAS(createTableAsSelectStmt);
            throw t;
        } finally {
            // Reset CTAS flag
            context.setCTAS(false);
        }
    }

    private void dumpException(Exception e) {
        if (context.isHTTPQueryDump()) {
            context.getDumpInfo().addException(ExceptionUtils.getStackTrace(e));
        } else if (context.getSessionVariable().getEnableQueryDump()) {
            QueryDumpLog.getQueryDump().log(GsonUtils.GSON.toJson(context.getDumpInfo()));
        }
    }

    // Disk and resource reports are leader-only. A local view can have stale heartbeats and
    // missing reports, so reserve it for elections and honor explicit leader reads.
    private boolean canUseBackendSnapshot() {
        if (isProxy || context.getForwardTimes() != 0
                || context.getSessionVariable().getForwardToLeader() || !RunMode.isSharedNothingMode()
                || Config.ignore_meta_check) {
            return false;
        }
        GlobalStateMgr state = context.getGlobalStateMgr();
        return state.getHaProtocol() instanceof BDBHA && state.getNodeMgr().isElectable()
                && state.getFeType() != FrontendNodeType.INIT && state.canRead();
    }

    private boolean isChangingLeader() {
        GlobalStateMgr state = context.getGlobalStateMgr();
        return state.getFeType() == FrontendNodeType.UNKNOWN || state.isInTransferringToLeader() || !state.isReady();
    }

    // Returns false only when this FE should serve the diagnostic locally.
    private boolean forwardShowBackends() throws Exception {
        GlobalStateMgr state = context.getGlobalStateMgr();
        // The regular lookup performs a blocking JE admin call when readiness changes.
        Pair<String, Integer> target = state.getNodeMgr().getCachedLeaderIpAndRpcPort();
        if (state.isLeader() || (isChangingLeader() && canUseBackendSnapshot())) {
            return false;
        }
        try {
            forwardToLeader(target, ThriftConnectionPool.BACKEND_STATUS_POOL);
            return true;
        } catch (TException failure) {
            // A pool borrow failure is reported as a plain TException. Never mask an application or
            // protocol exception, or a leader response (including access denied).
            if (leaderOpExecutor.getResult() != null
                    || !(failure instanceof TTransportException || failure.getClass() == TException.class)) {
                throw failure;
            }
            return recoverShowBackends(target, failure);
        }
    }

    private boolean checkShowBackendsCancelled() {
        if (!isCancelled()) {
            return false;
        }
        context.getState().setErrorCode(ErrorCode.ERR_QUERY_INTERRUPTED);
        context.getState().setError(ErrorCode.ERR_QUERY_INTERRUPTED.formatErrorMsg());
        return true;
    }

    private boolean recoverShowBackends(Pair<String, Integer> target, TException failure) throws Exception {
        // During graceful shutdown the RPC server can stop just before JE reports UNKNOWN.
        GlobalStateMgr state = context.getGlobalStateMgr();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
        long queryDeadline = context.getStartTime() + TimeUnit.SECONDS.toMillis(context.getExecTimeout());
        while (!context.isKilled() && !Thread.currentThread().isInterrupted()
                && System.currentTimeMillis() < queryDeadline) {
            Pair<String, Integer> current = state.getNodeMgr().getCachedLeaderIpAndRpcPort();
            boolean useLocal = state.isLeader() || isChangingLeader();
            // Both local and leader-acknowledged KILL QUERY keep the session alive.
            if (checkShowBackendsCancelled()) {
                return true;
            }
            if (useLocal) {
                if (!canUseBackendSnapshot()) {
                    throw failure;
                }
                return false;
            }
            if (!target.equals(current)) {
                forwardToLeader(current, ThriftConnectionPool.BACKEND_STATUS_POOL);
                return true;
            }
            if (System.nanoTime() - deadline >= 0) {
                // A slow but healthy leader must not inherit the short diagnostic timeout.
                if (failure.getCause() instanceof SocketTimeoutException || failure.getClass() == TException.class) {
                    forwardToLeader(current, ThriftConnectionPool.frontendPool);
                    return true;
                }
                throw failure;
            }
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw failure;
            }
        }
        throw failure;
    }

    private void forwardToLeader() throws Exception {
        forwardToLeader(null, null);
    }

    private void forwardToLeader(Pair<String, Integer> target, ThriftConnectionPool<FrontendService.Client> pool)
            throws Exception {
        if (parsedStmt instanceof ExecuteStmt) {
            throw new AnalysisException("ExecuteStmt Statement don't support statement need to be forward to leader");
        }
        try {
            context.incPendingForwardRequest();
            if (target != null) {
                leaderOpExecutor = new LeaderOpExecutor(target, parsedStmt, originStmt, context, redirectStatus,
                        isInternalStmt, deploymentFinished, pool);
            } else {
                leaderOpExecutor = new LeaderOpExecutor(parsedStmt, originStmt, context, redirectStatus,
                        isInternalStmt, deploymentFinished);
            }
            LOG.debug("need to transfer to Leader. stmt: {}", context.getStmtId());
            leaderOpExecutor.execute();
        } finally {
            context.decPendingForwardRequest();
        }
    }

    /**
     * Try to process profile async without exception.
     */
    private boolean tryProcessProfileAsync(ExecPlan plan, int retryIndex) {
        try {
            return processProfileAsync(plan, retryIndex);
        } catch (Exception e) {
            LOG.warn("process profile async failed", e);
            return false;
        }
    }

    private boolean processProfileAsync(ExecPlan plan, int retryIndex) {
        if (coord == null) {
            return false;
        }

        // Disable runtime profile processing after the query is finished.
        coord.setTopProfileSupplier(null);

        if (coord.getQueryProfile() == null) {
            return false;
        }

        // This process will get information from the context, so it must be executed synchronously.
        // Otherwise, the context may be changed, for example, containing the wrong query id.
        profile = buildTopLevelProfile();
        maybeEmbedExplainPlanInProfile(profile, plan);
        appendStatsSourceToProfile(profile, plan);
        // Capture the session timezone now so that the async profile task uses the same zone
        // as START_TIME (the context may change before the async task runs).
        java.time.ZoneId profileZoneForAsync = TimeUtils.getTimeZone().toZoneId();

        long profileCollectStartTime = System.currentTimeMillis();
        long startTime = context.getStartTime();
        TUniqueId executionId = context.getExecutionId();
        QueryDetail queryDetail = context.getQueryDetail();
        boolean needMerge = context.needMergeProfile();

        // DO NOT use context int the async task, because the context is shared among consecutive queries.
        // profile of query1 maybe executed when query2 is under execution.
        Consumer<Boolean> task = (Boolean isAsync) -> {
            RuntimeProfile summaryProfile = profile.getChild("Summary");
            summaryProfile.addInfoString(ProfileManager.PROFILE_COLLECT_TIME,
                    DebugUtil.getPrettyStringMs(System.currentTimeMillis() - profileCollectStartTime));
            summaryProfile.addInfoString(ProfileKeyDictionary.IS_PROFILE_ASYNC, String.valueOf(isAsync));
            profile.addChild(coord.buildQueryProfile(needMerge));

            // Update TotalTime to include the Profile Collect Time and the time to build the profile.
            long now = System.currentTimeMillis();
            long totalTimeMs = now - startTime;
            summaryProfile.addInfoString(ProfileManager.END_TIME,
                    TimeUtils.longToTimeStringWithTimeZone(now, profileZoneForAsync));
            summaryProfile.addInfoString(ProfileManager.TOTAL_TIME, DebugUtil.getPrettyStringMs(totalTimeMs));
            if (retryIndex > 0) {
                summaryProfile.addInfoString(ProfileManager.RETRY_TIMES, Integer.toString(retryIndex + 1));
            }

            ProfilingExecPlan profilingPlan;
            if (coord.isShortCircuit()) {
                profilingPlan = null;
            } else {
                profilingPlan = plan == null ? null : plan.getProfilingPlan();
            }
            String profileContent = ProfileManager.getInstance().pushProfile(profilingPlan, profile);
            if (queryDetail != null) {
                queryDetail.setProfile(profileContent);
            }
            QeProcessorImpl.INSTANCE.unMonitorQuery(executionId);
            QeProcessorImpl.INSTANCE.unregisterQuery(executionId);
            if (Config.enable_collect_query_detail_info && Config.enable_profile_log) {
                long latencyThresholdMs = Config.profile_log_latency_threshold_ms;
                if (context.getSessionVariable().getProfileLogLatencyThresholdMs() >= 0) {
                    latencyThresholdMs = context.getSessionVariable().getProfileLogLatencyThresholdMs();
                }
                if (totalTimeMs >= latencyThresholdMs) {
                    String jsonString = GSON.toJson(queryDetail);
                    PROFILE_LOG.info(jsonString);
                }
            }
        };
        return coord.tryProcessProfileAsync(task);
    }

    /**
     * Traverse scan operators in the profiled plan and record per-table StatsSource
     * into a dedicated section of the runtime profile.
     */
    private void appendStatsSourceToProfile(RuntimeProfile profile, ExecPlan plan) {
        if (plan == null) {
            return;
        }
        ProfilingExecPlan profilingPlan = plan.getProfilingPlan();
        if (profilingPlan == null) {
            return;
        }
        RuntimeProfile statsSourceProfile = new RuntimeProfile("StatsSource");
        for (ProfilingExecPlan.ProfilingFragment fragment : profilingPlan.getFragments()) {
            collectStatsSource(fragment.getRoot(), statsSourceProfile);
        }
        profile.addChild(statsSourceProfile);
    }

    private static void collectStatsSource(ProfilingExecPlan.ProfilingElement element,
                                           RuntimeProfile statsSourceProfile) {
        if (element == null) {
            return;
        }
        if (element.instanceOf(ScanNode.class)) {
            String tableName = element.getUniqueInfos().get("Table");
            String label = tableName != null ? tableName : String.valueOf(element.getId());
            statsSourceProfile.addInfoString(label, element.getStatsSource().name());
        }
        for (ProfilingExecPlan.ProfilingElement child : element.getChildren()) {
            collectStatsSource(child, statsSourceProfile);
        }
    }

    /**
     * When the {@code enable_explain_in_profile} session variable is true and an executed plan is
     * available, render its {@link TExplainLevel#COSTS} text and embed it into the profile's
     * {@code Summary} section under {@link ProfileKeyDictionary#EXPLAIN_PLAN}. Honors the existing
     * SQL desensitization signals so the embedded plan does not reintroduce sensitive values.
     * Any failure here is swallowed and logged so it never prevents the rest of profile processing.
     */
    private void maybeEmbedExplainPlanInProfile(RuntimeProfile profile, ExecPlan plan) {
        SessionVariable sv = context.getSessionVariable();
        if (plan == null || sv == null || !sv.isEnableExplainInProfile()) {
            return;
        }
        try {
            RuntimeProfile summaryProfile = profile.getChild(ProfileKeyDictionary.SUMMARY);
            // Honor both the cluster-wide FE config `enable_sql_desensitize_in_log` (which
            // already governs the sibling "Sql Statement" info-string in this same Summary)
            // and the session variable `enable_desensitize_explain` (which governs literal
            // digesting in EXPLAIN output via PlanNode.explainExpr). Temporarily force-on
            // `enable_desensitize_explain` while rendering when either signal is set, then
            // restore the previous value.
            boolean prevDesensitize = sv.isEnableDesensitizeExplain();
            boolean forceDesensitize = Config.enable_sql_desensitize_in_log || prevDesensitize;
            String explainPlan;
            try {
                sv.setEnableDesensitizeExplain(forceDesensitize);
                context.setExplainForProfile(true);
                explainPlan = plan.getExplainString(TExplainLevel.COSTS);
            } finally {
                context.setExplainForProfile(false);
                sv.setEnableDesensitizeExplain(prevDesensitize);
            }
            // Defense in depth: also strip credential-bearing literals (e.g. FILES("...")
            // properties) that the digest pass does not specifically target.
            summaryProfile.addInfoString(ProfileKeyDictionary.EXPLAIN_PLAN,
                    SqlCredentialRedactor.redact(explainPlan));
        } catch (Exception e) {
            LOG.warn("Failed to embed explain plan in profile", e);
        }
    }

    public synchronized void registerSubStmtExecutor(StmtExecutor subStmtExecutor) {
        if (subStmtExecutors == null) {
            // Registration can overlap KILL QUERY on another thread.
            subStmtExecutors = Lists.newCopyOnWriteArrayList();
        }
        subStmtExecutors.add(subStmtExecutor);
        // cancel() may have traversed the old snapshot before this child was registered.
        if (cancelled) {
            subStmtExecutor.cancel("Parent query was cancelled");
        }
    }

    public List<StmtExecutor> getSubStmtExecutors() {
        if (subStmtExecutors == null) {
            return Lists.newArrayList();
        }
        return subStmtExecutors;
    }

    // Publish cancellation without waiting on the coordinator's deployment lock. The caller must
    // still call cancel() to stop dispatched work once it has released the task scheduler lock.
    public void markCancelled() {
        cancelled = true;
    }

    public void cancel(String cancelledMessage) {
        markCancelled();
        if (parsedStmt instanceof DeleteStmt && ((DeleteStmt) parsedStmt).shouldHandledByDeleteHandler()) {
            DeleteStmt deleteStmt = (DeleteStmt) parsedStmt;
            long jobId = deleteStmt.getJobId();
            if (jobId != -1) {
                GlobalStateMgr.getCurrentState().getDeleteMgr().killJob(jobId);
            }
        } else {
            if (subStmtExecutors != null && !subStmtExecutors.isEmpty()) {
                for (StmtExecutor sub : subStmtExecutors) {
                    sub.cancel(cancelledMessage);
                }
            }
            Coordinator coordRef = coord;
            if (coordRef != null) {
                coordRef.cancel(cancelledMessage);
            }
        }
    }

    /** Whether a cancellation has reached this statement. See {@link #cancelled}. */
    public boolean isCancelled() {
        return cancelled;
    }

    // Handle kill statement.
    private void handleKill() throws DdlException {
        KillStmt killStmt = (KillStmt) parsedStmt;
        if (killStmt.getQueryId() != null) {
            handleKillQuery(killStmt.getQueryId());
        } else {
            long id = killStmt.getConnectionId();
            ConnectContext killCtx = null;
            if (isProxy) {
                final String hostName = context.getProxyHostName();
                killCtx = ProxyContextManager.getInstance().getContext(hostName, (int) id);
            } else {
                killCtx = ExecuteEnv.getInstance().getScheduler().getContext(id);
            }
            if (killCtx == null) {
                ErrorReport.reportDdlException(ErrorCode.ERR_NO_SUCH_THREAD, id);
            }
            handleKill(killCtx, killStmt.isConnectionKill() && !isProxy);
        }
    }

    // Handle kill statement.
    private void handleKill(ConnectContext killCtx, boolean killConnection) {
        Preconditions.checkNotNull(killCtx);
        if (killCtx.hasPendingForwardRequest()) {
            if (killConnection) {
                // The connection is closed below whatever the leader answers, so check the privilege here.
                checkKillPrivilege(killCtx);
            }
            try {
                // The session may have moved on to another statement by the time the leader responds.
                StmtExecutor target = killCtx.getExecutor();
                forwardToLeader();
                if (!killConnection) {
                    TMasterOpResult result = leaderOpExecutor.getResult();
                    if (target != null && target.parsedStmt instanceof ShowBackendsStmt
                            && result != null && MysqlStateType.OK.name().equals(result.getState())) {
                        target.markCancelled();
                    }
                    return;
                }
            } catch (Exception e) {
                LOG.warn("failed to kill connection", e);
            }
            // The leader only cancels the forwarded statement, the connection itself belongs to this FE. The leader may
            // also have answered that it does not know the connection, because the statement has just finished there.
            context.getState().reset();
        }

        if (context == killCtx) {
            // Suicide
            context.setKilled();
        } else {
            checkKillPrivilege(killCtx);
            if (!killConnection) {
                // Expose a structured cancellation signal for query-level kill.
                killCtx.getState().setErrorCode(ErrorCode.ERR_QUERY_INTERRUPTED);
            }
            killCtx.kill(killConnection, "killed manually: " + originStmt.getOrigStmt());
        }
        context.getState().setOk();
    }

    private void checkKillPrivilege(ConnectContext killCtx) {
        if (Objects.equals(killCtx.getQualifiedUser(), context.getQualifiedUser())) {
            return;
        }
        try {
            Authorizer.checkSystemAction(context, PrivilegeType.OPERATE);
        } catch (AccessDeniedException e) {
            AccessDeniedException.reportAccessDenied(
                    InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME,
                    context.getCurrentUserIdentity(), context.getCurrentRoleIds(),
                    PrivilegeType.OPERATE.name(), ObjectType.SYSTEM.name(), null);
        }
    }

    // Handle kill running query statement.
    private void handleKillQuery(String queryId) throws DdlException {
        if (StringUtils.isEmpty(queryId)) {
            context.getState().setOk();
            return;
        }

        // Try to resolve and kill the query on the local FE first. Queries running here - including
        // coordinator-backed internal queries (statistics collection, task runs, MV refreshes) that only
        // live in this FE's coordinator map and never had a client connection - can be killed directly.
        // This also avoids forwarding the kill to ourselves over thrift, which the receiving FE rejects
        // when the self-connection's source address is not in its frontend host allowlist.
        ConnectContext killCtx = findLocalKillTarget(queryId);
        if (killCtx != null) {
            handleKill(killCtx, false);
            return;
        }

        // A request forwarded from another FE (forwardTimes > 0) must be resolvable locally; if it is not,
        // the query no longer exists on this FE.
        if (context.getForwardTimes() > 0) {
            ErrorReport.reportDdlException(ErrorCode.ERR_NO_SUCH_QUERY, queryId);
            return;
        }

        // Not found locally: forward to the OTHER frontends so the FE that owns the query can kill it. Skip
        // ourselves - the local FE was already searched above, and forwarding the kill back to this node over
        // thrift can be rejected by the receiving FE's host allowlist in some network setups.
        Frontend self = GlobalStateMgr.getCurrentState().getNodeMgr().getMySelf();
        String selfNodeName = (self == null) ? null : self.getNodeName();
        String forwardErrorMsg = null;
        for (Frontend fe : GlobalStateMgr.getCurrentState().getNodeMgr().getFrontends(null /* all */)) {
            if (selfNodeName != null && selfNodeName.equals(fe.getNodeName())) {
                continue;
            }
            LeaderOpExecutor leaderOpExecutor =
                    new LeaderOpExecutor(Pair.create(fe.getHost(), fe.getRpcPort()), parsedStmt, originStmt,
                            context, redirectStatus, false);
            try {
                leaderOpExecutor.execute();
                // if query is successfully killed by that fe, it can return now
                if (context.getState().getStateType() == MysqlStateType.OK) {
                    context.getState().setOk();
                    return;
                }
                // reached, but that fe does not own the query either; keep looking
            } catch (TTransportException e) {
                forwardErrorMsg = "Failed to connect to fe " + fe.getHost() + ":" + fe.getRpcPort();
                LOG.warn(forwardErrorMsg, e);
            } catch (Exception e) {
                forwardErrorMsg = "Failed to connect to fe " + fe.getHost() + ":" + fe.getRpcPort() + " due to " +
                        e.getMessage();
                LOG.warn(e.getMessage(), e);
            }
        }
        // Surface a frontend we could not reach as-is; otherwise the query was not found on any FE.
        if (forwardErrorMsg != null) {
            context.getState().setError(forwardErrorMsg);
        } else {
            ErrorReport.reportDdlException(ErrorCode.ERR_NO_SUCH_QUERY, queryId);
        }
    }

    // Resolve a query running on the local FE by id, covering both client connections (in the
    // ConnectScheduler / proxy manager) and coordinator-backed internal queries that are only present in
    // the coordinator map (statistics collection, task runs, MV refreshes, etc.). The privilege check in
    // handleKill() still applies via the resolved ConnectContext's user.
    private ConnectContext findLocalKillTarget(String queryId) {
        ConnectContext killCtx = ExecuteEnv.getInstance().getScheduler().findContextByCustomQueryId(queryId);
        if (killCtx == null) {
            killCtx = ExecuteEnv.getInstance().getScheduler().findContextByQueryId(queryId);
        }
        if (killCtx == null) {
            killCtx = ProxyContextManager.getInstance().getContextByQueryId(queryId);
        }
        if (killCtx == null) {
            killCtx = QeProcessorImpl.INSTANCE.getConnectContextByQueryId(queryId);
        }
        return killCtx;
    }

    // Process set statement.
    private void handleSetStmt() {
        try {
            SetStmt setStmt = (SetStmt) parsedStmt;
            SetExecutor executor = new SetExecutor(context, setStmt);
            executor.execute();
        } catch (DdlException e) {
            // Return error message to client.
            context.getState().setError(e.getMessage());
            return;
        }
        context.getState().setOk();
    }

    // Process refresh connections statement.
    private void handleRefreshConnectionsStmt() {
        try {
            RefreshConnectionsStmt stmt = (RefreshConnectionsStmt) parsedStmt;
            GlobalStateMgr.getCurrentState().getVariableMgr().refreshConnections(stmt.isForce());
        } catch (Exception e) {
            context.getState().setError(e.getMessage());
            return;
        }
        context.getState().setOk();
    }

    private Coordinator.Factory getCoordinatorFactory() {
        return new DefaultCoordinator.Factory();
    }

    private CostPredictor getCostPredictor() {
        return CostPredictor.getServiceBasedCostPredictor();
    }

    /**
     * Handle Explain stmt. NOTE: we can record some traces even if execPlan is null.
     */
    private void handleExplainExecPlan(ExecPlan execPlan) throws Exception {
        // Every time set no send flag and clean all data in buffer
        context.getMysqlChannel().reset();
        String explainString = buildExplainString(execPlan, parsedStmt, context, ResourceGroupClassifier.QueryType.SELECT,
                parsedStmt.getExplainLevel());
        handleExplainStmt(explainString);
    }

    // Process a select statement.
    private void handleQueryStmt(ExecPlan execPlan) throws Exception {
        // Every time set no send flag and clean all data in buffer
        context.getMysqlChannel().reset();

        boolean isExplainQuery = parsedStmt.isExplain();
        boolean isExplainAnalyze = isExplainQuery
                && StatementBase.ExplainLevel.ANALYZE.equals(parsedStmt.getExplainLevel());
        boolean isSchedulerExplain = isExplainQuery
                && StatementBase.ExplainLevel.SCHEDULER.equals(parsedStmt.getExplainLevel());

        boolean isPlanAdvisorAnalyze = StatementBase.ExplainLevel.PLAN_ADVISOR.equals(parsedStmt.getExplainLevel());

        boolean isOutfileQuery =
                (parsedStmt instanceof QueryStatement) && ((QueryStatement) parsedStmt).hasOutFileClause();

        if (isOutfileQuery) {
            boolean hasTemporaryTable = AnalyzerUtils.hasTemporaryTables(parsedStmt);
            if (hasTemporaryTable) {
                throw new SemanticException("temporary table doesn't support select outfile statement");
            }
        }

        // TODO(liuzihe): support execute in FE for Arrow Flight SQL.
        boolean executeInFe = !isExplainAnalyze && !isSchedulerExplain && !isOutfileQuery
                && canExecuteInFe(context, execPlan.getPhysicalPlan()) && !(context.isArrowFlightSql());

        if (isExplainAnalyze) {
            context.getSessionVariable().setEnableProfile(true);
            context.getSessionVariable().setEnableAsyncProfile(false);
            context.getSessionVariable().setPipelineProfileLevel(1);
        } else if (isSchedulerExplain) {
            // Do nothing.
        } else if (isExplainQuery) {
            String explainString =
                    buildExplainString(execPlan, parsedStmt, context, ResourceGroupClassifier.QueryType.SELECT,
                            parsedStmt.getExplainLevel());
            if (executeInFe) {
                explainString = "EXECUTE IN FE\n" + explainString;
            }
            handleExplainStmt(explainString);
            return;
        }

        List<PlanFragment> fragments = execPlan.getFragments();
        List<ScanNode> scanNodes = execPlan.getScanNodes();
        TDescriptorTable descTable = execPlan.getDescTbl().toThrift();
        List<String> colNames = execPlan.getColNames();
        List<Expr> outputExprs = execPlan.getOutputExprs();

        // Skip scheduler-only explains: they build the schedule via execWithoutDeploy() below and
        // return without scanning any data, so they must not advance LAST_ACCESS_TIME.
        if (!isSchedulerExplain) {
            recordPartitionAccessTime(execPlan);
        }

        if (executeInFe) {
            coord = new FeExecuteCoordinator(context, execPlan);
        } else {
            coord = getCoordinatorFactory().createQueryScheduler(context, fragments, scanNodes, descTable, execPlan);
        }

        // Predict the cost of this query
        if (Config.enable_query_cost_prediction) {
            CostPredictor predictor = getCostPredictor();
            long memBytes = predictor.tryPredictMemoryBytes(execPlan);
            coord.setPredictedCost(memBytes);
            context.getAuditEventBuilder().setPredictMemBytes(memBytes);
        }

        QeProcessorImpl.INSTANCE.registerQuery(context.getExecutionId(),
                new QeProcessorImpl.QueryInfo(context, getRedactedOriginStmtInString(), coord));

        if (isSchedulerExplain) {
            coord.execWithoutDeploy();
            handleExplainStmt(coord.getSchedulerExplain());
            return;
        }

        coord.execWithQueryDeployExecutor(context);
        coord.setTopProfileSupplier(this::buildTopLevelProfile);
        coord.setExecPlan(execPlan);

        RowBatch batch = null;
        if (context instanceof HttpConnectContext) {
            batch = httpResultSender.sendQueryResult(coord, execPlan,
                    SqlCredentialRedactor.redact(parsedStmt.getOrigStmt().getOrigStmt()));
        } else {
            final boolean isArrowFlight = context.isArrowFlightSql() && deploymentFinished != null;
            if (isArrowFlight && !isExplainAnalyze && !isOutfileQuery) {
                Preconditions.checkState(coord instanceof DefaultCoordinator,
                        "Coordinator is not DefaultCoordinator, cannot proceed with BE execution.");
                DefaultCoordinator defaultCoordinator = (DefaultCoordinator) coord;

                ExecutionFragment rootFragment = defaultCoordinator.getExecutionDAG().getRootFragment();
                FragmentInstance rootFragmentInstance = rootFragment.getInstances().get(0);
                ComputeNode worker = rootFragmentInstance.getWorker();
                TUniqueId rootFragmentInstanceId = rootFragmentInstance.getInstanceId();
                Schema schema = buildSchema(execPlan);

                ArrowFlightSqlResultDescriptor backendResultDesc =
                        new ArrowFlightSqlResultDescriptor(worker.getId(), rootFragmentInstanceId, schema);

                deploymentFinished.complete(backendResultDesc);
            }

            final boolean needSendResult = !isPlanAdvisorAnalyze && !isExplainAnalyze
                    && !context.getSessionVariable().isEnableExecutionOnly() && !isArrowFlight;
            // send mysql result
            // 1. If this is a query with OUTFILE clause, eg: select * from tbl1 into outfile xxx,
            //    We will not send real query result to client. Instead, we only send OK to client with
            //    number of rows selected. For example:
            //          mysql> select * from tbl1 into outfile xxx;
            //          Query OK, 10 rows affected (0.01 sec)
            //
            // 2. If this is a query, send the result expr fields first, and send result data back to client.
            MysqlChannel channel = context.getMysqlChannel();
            boolean isSendFields = false;
            final RawScopedTimer rawScopedTimer = new RawScopedTimer();
            do {
                batch = coord.getNext();
                if (batch.getStatus() != null && batch.getInternalErrorCode() != null) {
                    processQueryStatisticsFromResult(batch, execPlan, isOutfileQuery);
                    throw new StarRocksException(batch.getInternalErrorCode(), batch.getStatus().getErrorMsg());
                }

                // for outfile query, there will be only one empty batch send back with eos flag
                if (batch.getBatch() != null && !isOutfileQuery && needSendResult) {
                    // For some language driver, getting error packet after fields packet will be recognized as a success result
                    // so We need to send fields after first batch arrived
                    if (!isSendFields) {
                        responseFields(rawScopedTimer, colNames, outputExprs);
                        isSendFields = true;
                    }
                    if (!isProxy && channel.isSendBufferNull()) {
                        int bufferSize = 0;
                        for (ByteBuffer row : batch.getBatch().getRows()) {
                            bufferSize += (row.position() - row.limit());
                        }
                        // +8 for header size
                        channel.initBuffer(bufferSize + 8);
                    }

                    responseRowBatch(rawScopedTimer, batch, channel);
                }
                if (batch.getBatch() != null) {
                    context.updateReturnRows(batch.getBatch().getRows().size());
                }
            } while (!batch.isEos());

            if (!isSendFields && !isOutfileQuery && !isExplainAnalyze && !isPlanAdvisorAnalyze && !isArrowFlight) {
                responseFields(rawScopedTimer, colNames, outputExprs);
            }
            
            context.getAuditEventBuilder().setWriteClientTimeMs(rawScopedTimer.getTotalTime());
        }

        processQueryStatisticsFromResult(batch, execPlan, isOutfileQuery);
        GlobalStateMgr.getCurrentState().getQueryHistoryMgr().addQueryHistory(context, execPlan);
    }

    /**
     * Record that the OLAP partitions scanned by {@code execPlan} were accessed by a user statement
     * now, feeding the per-partition last query access time exposed via
     * information_schema.partitions_meta and SHOW PARTITIONS. Covers every user path that carries a
     * scan plan: SELECT, INSERT ... SELECT / INSERT OVERWRITE, CTAS, primary-key UPDATE / DELETE, and
     * materialized-view refresh (which runs as an internal INSERT). System-driven reads (statistics
     * collection, internal metadata queries) are skipped by {@link #isInternalAccess} so the signal
     * reflects user access only, consistent with LAST_UPDATE_TIME excluding system transactions.
     * Best-effort: recording must never fail the statement.
     */
    private void recordPartitionAccessTime(ExecPlan execPlan) {
        if (execPlan == null || isInternalAccess() || !Config.enable_collect_partition_access_time) {
            return;
        }
        PartitionAccessTimeMgr accessTimeMgr = GlobalStateMgr.getCurrentState().getPartitionAccessTimeMgr();
        for (ScanNode scanNode : execPlan.getScanNodes()) {
            if (scanNode instanceof OlapScanNode) {
                OlapScanNode olapScanNode = (OlapScanNode) scanNode;
                OlapTable olapTable = olapScanNode.getOlapTable();
                accessTimeMgr.recordAccess(MetaUtils.lookupDbIdByTable(olapTable), olapTable.getId(),
                        olapScanNode.getSelectedPartitionIds());
            }
        }
    }

    /**
     * Whether the current statement is a system-driven read that must not update the partition access
     * time: statistics collection (analyze jobs and the statistics connection) and internal metadata
     * queries. Materialized-view refresh and user DML run on non-statistics contexts and are recorded.
     */
    private boolean isInternalAccess() {
        return context != null
                && (context.isStatisticsJob() || context.isStatisticsConnection() || context.isMetadataContext());
    }

    private void responseRowBatch(RawScopedTimer timer, RowBatch batch, MysqlChannel channel) throws IOException {
        try (final RawScopedTimer.Guard ignore = timer.start()) {
            for (ByteBuffer row : batch.getBatch().getRows()) {
                if (isProxy) {
                    proxyResultBuffer.add(row);
                } else {
                    channel.sendOnePacket(row);
                }
            }
        }
    }

    private void responseFields(RawScopedTimer timer, List<String> colNames, List<Expr> exprs) throws IOException {
        try (final RawScopedTimer.Guard ignore = timer.start()) {
            sendFields(colNames, exprs);
        }
    }

    /**
     * The query result batch will piggyback query statistics in it
     */
    @VisibleForTesting
    public void processQueryStatisticsFromResult(RowBatch batch, ExecPlan execPlan, boolean isOutfileQuery) {
        if (batch != null && parsedStmt.getOrigStmt() != null && parsedStmt.getOrigStmt().getOrigStmt() != null) {
            statisticsForAuditLog = batch.getQueryStatistics();
            // The batch that reports a failure carries statistics as well. Recording them must not turn the error
            // in the state into a success.
            if (batch.getInternalErrorCode() == null) {
                if (!isOutfileQuery) {
                    context.getState().setEof();
                } else {
                    context.getState().setOk(statisticsForAuditLog.returnedRows, 0, "");
                }
            }

            // A failed batch is still passed here so its statistics reach the audit log, but its
            // elapsed time and exec stats must not feed the plan advisor.
            boolean queryFailed = batch.getStatus() != null && batch.getInternalErrorCode() != null;
            if (queryFailed) {
                handleTuningGuidesOfFailedQuery(batch.getStatus());
            }

            if (null == statisticsForAuditLog) {
                return;
            }

            if (!queryFailed) {
                analyzePlanWithExecStats(execPlan);
            }
            // Arrow Flight SQL and OUTFILE queries do not deliver result rows to the client through
            // the normal row batches (the responseRowBatch path in the result loop is skipped for
            // both), so context.returnRows is never accumulated from batch sizes for them. Take the
            // row count from the BE-reported statistics instead. Other queries already count rows
            // per batch in the result loop, so they must NOT enter here to avoid double counting.
            if (context.isArrowFlightSql() || isOutfileQuery) {
                Long returnedRows = statisticsForAuditLog.getReturnedRows();
                if (returnedRows != null) {
                    context.updateReturnRows(returnedRows);
                }
            }

            if (null == statisticsForAuditLog.statsItems || statisticsForAuditLog.statsItems.isEmpty()) {
                return;
            }

            // collect table-level metrics
            Set<Long> tableIds = Sets.newHashSet();
            for (QueryStatisticsItemPB item : statisticsForAuditLog.statsItems) {
                if (item == null) {
                    continue;
                }
                TableMetricsEntity entity = TableMetricsRegistry.getInstance().getMetricsEntity(item.tableId);
                entity.counterScanRowsTotal.increase(item.scanRows);
                entity.counterScanBytesTotal.increase(item.scanBytes);
                tableIds.add(item.tableId);
            }
            for (Long tableId : tableIds) {
                TableMetricsEntity entity = TableMetricsRegistry.getInstance().getMetricsEntity(tableId);
                entity.counterScanFinishedTotal.increase(1L);
            }
        }
    }

    // A query that failed while running with tuning guides must not count as an optimized run: its shorter
    // elapsed time would make the guides look useful. When it ran out of memory the guides may be the cause,
    // e.g. a forced pre-aggregation, so drop them instead of reusing them, and blacklist the pattern only when
    // the session allows blacklisting (same setting as ApplyTuningGuideRule). Other failures, such as a cancel,
    // a timeout or a lost node, say nothing about the guides, so the guides are kept.
    private void handleTuningGuidesOfFailedQuery(Status status) {
        OperatorTuningGuides usedTuningGuides =
                PlanTuningAdvisor.getInstance().getOperatorTuningGuides(context.getQueryId());
        if (usedTuningGuides == null) {
            return;
        }
        PlanTuningAdvisor.getInstance().removeOptimizedQueryRecord(context.getQueryId());
        TStatusCode code = status.getErrorCode();
        if (code != TStatusCode.MEM_LIMIT_EXCEEDED && code != TStatusCode.MEM_ALLOC_FAILED) {
            return;
        }
        boolean blacklist = context.getSessionVariable().isEnablePlanAdvisorBlacklist();
        PlanTuningAdvisor.getInstance().deleteTuningGuides(usedTuningGuides.getOriginalQueryId(), blacklist);
        LOG.warn("Query {} ran out of memory with tuning guides of query {}, discard them (blacklist={})",
                DebugUtil.printId(context.getQueryId()), usedTuningGuides.getOriginalQueryId(), blacklist);
    }

    private void analyzePlanWithExecStats(ExecPlan execPlan) {
        SessionVariable sessionVariable = context.getSessionVariable();
        if (!sessionVariable.isEnablePlanAdvisor() ||
                CollectionUtils.isEmpty(statisticsForAuditLog.getNodeExecStatsItems())) {
            return;
        }
        long elapseMs = System.currentTimeMillis() - context.getStartTime();
        OperatorTuningGuides usedTuningGuides =
                PlanTuningAdvisor.getInstance().getOperatorTuningGuides(context.getQueryId());
        if (usedTuningGuides != null) {
            usedTuningGuides.addOptimizedRecord(context.getQueryId(), elapseMs);
            PlanTuningAdvisor.getInstance().removeOptimizedQueryRecord(context.getQueryId());
        } else if (sessionVariable.isEnablePlanAnalyzer() || elapseMs > Config.slow_query_analyze_threshold) {
            try (Timer ignored = Tracers.watchScope(Tracers.Module.OPTIMIZER, "AnalyzeExecStats")) {
                SkeletonBuilder builder = new SkeletonBuilder(statisticsForAuditLog.getNodeExecStatsItems());
                Pair<SkeletonNode, Map<Integer, SkeletonNode>> pair = builder.buildSkeleton(execPlan.getPhysicalPlan());
                OperatorTuningGuides tuningGuides = new OperatorTuningGuides(context.getQueryId(), elapseMs);
                PlanTuningAnalyzer.getInstance().analyzePlan(execPlan.getPhysicalPlan(), pair.second, tuningGuides);
                PlanTuningAdvisor.getInstance()
                        .putTuningGuides(parsedStmt.getOrigStmt().getOrigStmt(), pair.first, tuningGuides);
                if (!tuningGuides.isEmpty()) {
                    Tracers.record(Tracers.Module.BASE, "BuildTuningGuides", tuningGuides.getFullTuneGuidesInfo());
                }
            }
        }
    }

    // TODO: move to DdlExecutor
    private void handleAnalyzeStmt() throws IOException {
        AnalyzeStmt analyzeStmt = (AnalyzeStmt) parsedStmt;
        TableRef tableRef = analyzeStmt.getTableRef();
        TableName tableName = new TableName(tableRef.getCatalogName(), tableRef.getDbName(),
                tableRef.getTableName(), tableRef.getPos());
        Database db =
                GlobalStateMgr.getCurrentState().getMetadataMgr().getDb(context, tableName.getCatalog(), tableName.getDb());
        if (db == null) {
            throw new SemanticException("Database %s is not found", tableName.getCatalogAndDb());
        }
        Table table = MetaUtils.getSessionAwareTable(context, db, tableName);
        if (StatisticUtils.isEmptyTable(table)) {
            return;
        }

        StatsConstants.AnalyzeType analyzeType;
        AnalyzeTypeDesc analyzeTypeDesc = analyzeStmt.getAnalyzeTypeDesc();
        if (analyzeTypeDesc.isHistogram()) {
            analyzeType = StatsConstants.AnalyzeType.HISTOGRAM;
        } else {
            analyzeType = analyzeStmt.isSample() ? StatsConstants.AnalyzeType.SAMPLE : StatsConstants.AnalyzeType.FULL;
        }

        AnalyzeStatus analyzeStatus;
        if (analyzeStmt.isExternal()) {
            String catalogName = analyzeStmt.getCatalogName();
            analyzeStatus = new ExternalAnalyzeStatus(GlobalStateMgr.getCurrentState().getNextId(),
                    catalogName, db.getOriginName(), table.getName(),
                    table.getUUID(),
                    analyzeStmt.getColumnNames(),
                    analyzeType, StatsConstants.ScheduleType.ONCE, analyzeStmt.getProperties(), LocalDateTime.now());
        } else {
            //Only for send sync command to client
            analyzeStatus = new NativeAnalyzeStatus(GlobalStateMgr.getCurrentState().getNextId(),
                    db.getId(), table.getId(), analyzeStmt.getColumnNames(),
                    analyzeType, StatsConstants.ScheduleType.ONCE, analyzeStmt.getProperties(), LocalDateTime.now());
        }

        // TODO(stephen): we need to persist statisticsTypes to analyzeStatus when supporting auto collect multi_columns stats
        // Currently temporarily identified by properties
        if (!analyzeTypeDesc.getStatsTypes().isEmpty()) {
            analyzeStatus.getProperties().put(IS_MULTI_COLUMN_STATS, "true");
        }

        // Resolve the warehouse (and capture submission-time settings) before publishing any analyze status:
        // a stale warehouse must fail the statement without leaving an orphan PENDING entry.
        int statisticCollectParallelism = context.getSessionVariable().getStatisticCollectParallelism();
        long currentWarehouseId = context.getCurrentWarehouseId();
        String currentWarehouseName = context.getCurrentWarehouseName();

        analyzeStatus.setStatus(StatsConstants.ScheduleStatus.FAILED);
        GlobalStateMgr.getCurrentState().getAnalyzeMgr().addAnalyzeStatus(analyzeStatus);
        analyzeStatus.setStatus(StatsConstants.ScheduleStatus.PENDING);
        GlobalStateMgr.getCurrentState().getAnalyzeMgr().replayAddAnalyzeStatus(analyzeStatus);

        int queryTimeout = context.getSessionVariable().getQueryTimeoutS();
        int insertTimeout = context.getSessionVariable().getInsertTimeoutS();
        try {
            Runnable originalTask = () -> executeAnalyze(analyzeStmt, analyzeStatus, db, table,
                    currentWarehouseId, currentWarehouseName, statisticCollectParallelism);
            CancelableAnalyzeTask cancelableTask = new CancelableAnalyzeTask(originalTask, analyzeStatus);
            GlobalStateMgr.getCurrentState().getAnalyzeMgr().getAnalyzeTaskThreadPool().execute(cancelableTask);

            if (!analyzeStmt.isAsync()) {
                // sync statistics collection doesn't be interrupted by query timeout, but
                // will print warning log if timeout, so we update timeout temporarily to avoid
                // warning log
                context.getSessionVariable().setQueryTimeoutS((int) Config.statistic_collect_query_timeout);
                context.getSessionVariable().setInsertTimeoutS((int) Config.statistic_collect_query_timeout);
                cancelableTask.get();
            }
        } catch (RejectedExecutionException e) {
            analyzeStatus.setStatus(StatsConstants.ScheduleStatus.FAILED);
            analyzeStatus.setReason("The statistics tasks running concurrently exceed the upper limit");
            LOG.warn("analyze statement exceed concurrency limit {}", analyzeStmt.toString(), e);
            GlobalStateMgr.getCurrentState().getAnalyzeMgr().addAnalyzeStatus(analyzeStatus);
        } catch (ExecutionException | InterruptedException e) {
            analyzeStatus.setStatus(StatsConstants.ScheduleStatus.FAILED);
            analyzeStatus.setReason("analyze failed due to " + e.getMessage());
            LOG.warn("analyze statement failed {}", analyzeStmt.toString(), e);
            GlobalStateMgr.getCurrentState().getAnalyzeMgr().addAnalyzeStatus(analyzeStatus);
        } finally {
            context.getSessionVariable().setQueryTimeoutS(queryTimeout);
            context.getSessionVariable().setInsertTimeoutS(insertTimeout);
        }

        ShowResultSet resultSet = analyzeStatus.toShowResult();
        if (isProxy) {
            proxyResultSet = resultSet;
            context.getState().setEof();
            return;
        }

        sendShowResult(resultSet);
    }

    private void handleAnalyzeProfileStmt() throws IOException, StarRocksException {
        AnalyzeProfileStmt analyzeProfileStmt = (AnalyzeProfileStmt) parsedStmt;
        String queryId = analyzeProfileStmt.getQueryId();
        List<Integer> planNodeIds = analyzeProfileStmt.getPlanNodeIds();

        ProfileManager.ProfileElement profileElement = ProfileManager.getInstance().getProfileElement(queryId);
        if (profileElement == null) {
            throw new StarRocksException("Query profile not found for query_id: " + queryId +
                ". The query may not have generated a profile, or the profile has been evicted from memory.");
        }
        // Checked again here, not only in the analyzer: a profile absent at analysis time is allowed through,
        // and a running query publishes its profile every runtime_profile_report_interval, so it can appear
        // between the two lookups.
        Authorizer.checkQueryProfileAccessAndReport(context, profileElement);
        // For short circuit query, 'ProfileElement#plan' is null
        if (profileElement.plan == null && profileElement.infoStrings.get(ProfileManager.QUERY_TYPE) != null &&
                !profileElement.infoStrings.get(ProfileManager.QUERY_TYPE).equals("Load")) {
            throw new StarRocksException(
                    "short circuit point query doesn't suppot analyze profile stmt, " +
                            "you can set it off by using  set enable_short_circuit=false");
        }
        handleExplainStmt(ExplainAnalyzer.analyze(profileElement.plan,
                profileElement.getRuntimeProfile(),
                planNodeIds, context.getSessionVariable().getColorExplainOutput()));
    }

    protected void executeAnalyze(AnalyzeStmt analyzeStmt, AnalyzeStatus analyzeStatus, Database db,
                                Table table, long warehouseId, String warehouseName,
                                int statisticCollectParallelism) {
        ConnectContext statsConnectCtx = StatisticUtils.buildConnectContextWithWarehouse(warehouseId);
        if (table.isTemporaryTable()) {
            statsConnectCtx.setSessionId(context.getSessionId());
        }
        statsConnectCtx.setStatisticsConnection(true);
        // honor session variable for ANALYZE; use the values captured when the statement was submitted, so a
        // queued async task is not affected by later changes on the caller connection.
        statsConnectCtx.setCurrentWarehouse(warehouseName);
        // setCurrentWarehouse re-clones the session variable; re-apply stats overrides and then the caller's
        // session parallelism, so a session SET statistic_collect_parallel works and other stats options survive.
        StatisticUtils.applyStatsSessionOverrides(statsConnectCtx);
        statsConnectCtx.getSessionVariable().setStatisticCollectParallelism(statisticCollectParallelism);
        try (var guard = statsConnectCtx.bindScope()) {
            executeAnalyze(statsConnectCtx, analyzeStmt, analyzeStatus, db, table);
        } finally {
            // copy the stats to current context
            AuditEvent event = statsConnectCtx.getAuditEventBuilder().build();
            context.getAuditEventBuilder().copyExecStatsFrom(event);
        }
    }

    private void executeAnalyze(ConnectContext statsConnectCtx, AnalyzeStmt analyzeStmt,
                                AnalyzeStatus analyzeStatus, Database db, Table table) {
        AnalyzeTypeDesc analyzeTypeDesc = analyzeStmt.getAnalyzeTypeDesc();
        StatisticExecutor statisticExecutor = new StatisticExecutor();
        if (analyzeStmt.isExternal()) {
            if (analyzeTypeDesc.isHistogram()) {
                List<com.starrocks.type.Type> columnTypes = analyzeStmt.getColumnTypes();
                if (CollectionUtils.isEmpty(columnTypes) && CollectionUtils.isNotEmpty(analyzeStmt.getColumnNames())) {
                    columnTypes = analyzeStmt.getColumnNames().stream()
                            .map(col -> table.getColumn(col).getType())
                            .collect(Collectors.toList());
                }
                statisticExecutor.collectStatistics(statsConnectCtx,
                        new ExternalHistogramStatisticsCollectJob(analyzeStmt.getCatalogName(),
                                db, table, analyzeStmt.getColumnNames(), columnTypes,
                                StatsConstants.AnalyzeType.HISTOGRAM, StatsConstants.ScheduleType.ONCE,
                                analyzeStmt.getProperties()),
                        analyzeStatus,
                        false, false /* resetWarehouse */);
            } else {
                StatsConstants.AnalyzeType analyzeType = analyzeStmt.isSample() ? StatsConstants.AnalyzeType.SAMPLE :
                        StatsConstants.AnalyzeType.FULL;
                statisticExecutor.collectStatistics(statsConnectCtx,
                        StatisticsCollectJobFactory.buildExternalStatisticsCollectJob(
                                analyzeStmt.getCatalogName(),
                                db, table, null,
                                analyzeStmt.getColumnNames(),
                                analyzeStmt.getColumnTypes(),
                                analyzeType,
                                StatsConstants.ScheduleType.ONCE, analyzeStmt.getProperties()),
                        analyzeStatus,
                        false, false /* resetWarehouse */);
            }
        } else {
            if (analyzeTypeDesc.isHistogram()) {
                List<com.starrocks.type.Type> columnTypes = analyzeStmt.getColumnTypes();
                if (CollectionUtils.isEmpty(columnTypes) && CollectionUtils.isNotEmpty(analyzeStmt.getColumnNames())) {
                    columnTypes = analyzeStmt.getColumnNames().stream()
                            .map(col -> table.getColumn(col).getType())
                            .collect(Collectors.toList());
                }
                statisticExecutor.collectStatistics(statsConnectCtx,
                        new HistogramStatisticsCollectJob(db, table, analyzeStmt.getColumnNames(),
                                columnTypes, StatsConstants.ScheduleType.ONCE,
                                analyzeStmt.getProperties()),
                        analyzeStatus,
                        // Sync load cache, auto-populate column statistic cache after Analyze table manually
                        false, false /* resetWarehouse */);
            } else {
                StatsConstants.AnalyzeType analyzeType = analyzeStatus.getType();
                statisticExecutor.collectStatistics(statsConnectCtx,
                        StatisticsCollectJobFactory.buildStatisticsCollectJob(db, table, analyzeStmt.getPartitionIds(),
                                analyzeStmt.getColumnNames(),
                                analyzeStmt.getColumnTypes(),
                                analyzeType,
                                StatsConstants.ScheduleType.ONCE,
                                analyzeStmt.getProperties(),
                                analyzeTypeDesc.getStatsTypes(),
                                analyzeStmt.getColumnNames() != null ? List.of(analyzeStmt.getColumnNames()) : null,
                                true),
                        analyzeStatus,
                        // Sync load cache, auto-populate column statistic cache after Analyze table manually
                        false, false /* resetWarehouse */);
            }
        }
    }

    private void handleDropStatsStmt() {
        DropStatsStmt dropStatsStmt = (DropStatsStmt) parsedStmt;
        TableRef tableRef = dropStatsStmt.getTableRef();
        if (tableRef == null) {
            throw new SemanticException("Table ref is null");
        }
        TableName tableName = new TableName(tableRef.getCatalogName(), tableRef.getDbName(),
                tableRef.getTableName(), tableRef.getPos());
        Table table = GlobalStateMgr.getCurrentState().getMetadataMgr().getTable(context, tableName.getCatalog(),
                tableName.getDb(), tableName.getTbl());
        if (table == null) {
            throw new SemanticException("Table %s is not found", tableName.toString());
        }

        AnalyzeMgr analyzeMgr = GlobalStateMgr.getCurrentState().getAnalyzeMgr();
        StatisticStorage statisticStorage = GlobalStateMgr.getCurrentState().getStatisticStorage();
        if (dropStatsStmt.isExternal()) {
            analyzeMgr.dropExternalAnalyzeStatus(table.getUUID());
            analyzeMgr.dropExternalBasicStatsData(table.getUUID());
            analyzeMgr.removeExternalBasicStatsMeta(tableName.getCatalog(), tableName.getDb(), tableName.getTbl());
            List<String> columns = table.getBaseSchema().stream().map(Column::getName).collect(Collectors.toList());
            statisticStorage.expireConnectorTableColumnStatistics(table, columns);
        } else {
            List<String> columns = table.getBaseSchema().stream().filter(d -> !d.isAggregated()).map(Column::getName)
                    .collect(Collectors.toList());
            analyzeMgr.dropMultiColumnStatsMetaAndData(StatisticUtils.buildConnectContext(), List.of(table.getId()));
            statisticStorage.expireMultiColumnStatistics(table.getId());
            GlobalStateMgr.getCurrentState().getAnalyzeMgr().dropAnalyzeStatus(table.getId());

            if (!dropStatsStmt.isMultiColumn()) {
                GlobalStateMgr.getCurrentState().getAnalyzeMgr().dropAnalyzeStatus(table.getId());
                GlobalStateMgr.getCurrentState().getAnalyzeMgr()
                        .dropBasicStatsMetaAndData(StatisticUtils.buildConnectContext(), List.of(table.getId()));
                GlobalStateMgr.getCurrentState().getStatisticStorage().expireTableAndColumnStatistics(table, columns);
            }
        }
    }

    private void handleDropHistogramStmt() {
        DropHistogramStmt dropHistogramStmt = (DropHistogramStmt) parsedStmt;
        TableRef tableRef = dropHistogramStmt.getTableRef();
        if (tableRef == null) {
            throw new SemanticException("Table ref is null");
        }
        TableName tableName = new TableName(tableRef.getCatalogName(), tableRef.getDbName(),
                tableRef.getTableName(), tableRef.getPos());
        Table table = GlobalStateMgr.getCurrentState().getMetadataMgr().getTable(context, tableName.getCatalog(),
                tableName.getDb(), tableName.getTbl());
        if (table == null) {
            throw new SemanticException("Table %s is not found", tableName.toString());
        }

        if (dropHistogramStmt.isExternal()) {
            List<String> columns = dropHistogramStmt.getColumnNames();

            GlobalStateMgr.getCurrentState().getAnalyzeMgr().dropExternalAnalyzeStatus(table.getUUID());
            GlobalStateMgr.getCurrentState().getAnalyzeMgr().dropExternalHistogramStatsMetaAndData(
                    StatisticUtils.buildConnectContext(), tableName, table, columns);
            GlobalStateMgr.getCurrentState().getStatisticStorage().expireConnectorHistogramStatistics(table, columns);
        } else {
            List<String> columns = table.getBaseSchema().stream().filter(d -> !d.isAggregated()).map(Column::getName)
                    .collect(Collectors.toList());

            GlobalStateMgr.getCurrentState().getAnalyzeMgr().dropAnalyzeStatus(table.getId());
            GlobalStateMgr.getCurrentState().getAnalyzeMgr()
                    .dropHistogramStatsMetaAndData(StatisticUtils.buildConnectContext(),
                            List.of(table.getId()));
            GlobalStateMgr.getCurrentState().getStatisticStorage().expireHistogramStatistics(table.getId(), columns);
        }
    }

    private void handleKillAnalyzeStmt() {
        KillAnalyzeStmt killAnalyzeStmt = (KillAnalyzeStmt) parsedStmt;
        AnalyzeMgr analyzeManager = GlobalStateMgr.getCurrentState().getAnalyzeMgr();
        if (killAnalyzeStmt.isKillAllPendingTasks()) {
            analyzeManager.killAllPendingTasks();
        } else {
            long analyzeId;
            if (killAnalyzeStmt.hasUserVariable()) {
                UserVariableExpr userVariableExpr = killAnalyzeStmt.getUserVariableExpr();
                // Analyze the user variable expression to get its value
                com.starrocks.sql.analyzer.ExpressionAnalyzer.analyzeExpressionIgnoreSlot(userVariableExpr, context);
                Expr value = userVariableExpr.getValue();
                if (value instanceof com.starrocks.sql.ast.expression.NullLiteral) {
                    throw new SemanticException("User variable '%s' is not set", userVariableExpr.getName());
                }
                if (!(value instanceof IntLiteral)) {
                    throw new SemanticException("User variable '%s' must be an integer, but got %s",
                            userVariableExpr.getName(), value.getType().toSql());
                }
                analyzeId = ((IntLiteral) value).getLongValue();
            } else {
                analyzeId = killAnalyzeStmt.getAnalyzeId();
            }
            checkPrivilegeForKillAnalyzeStmt(context, analyzeId);
            // Try to kill the job anyway.
            analyzeManager.killConnection(analyzeId);
        }
    }

    private void checkTblPrivilegeForKillAnalyzeStmt(ConnectContext context, String catalogName, String dbName,
                                                     String tableName) {
        Database db = GlobalStateMgr.getCurrentState().getMetadataMgr().getDb(context, catalogName, dbName);
        if (db == null) {
            ErrorReport.reportSemanticException(ErrorCode.ERR_BAD_DB_ERROR, dbName);
        }

        Table table = GlobalStateMgr.getCurrentState().getMetadataMgr().getTable(context, catalogName, dbName, tableName);
        if (table == null) {
            throw new SemanticException("Table %s is not found", tableName);
        }
        Authorizer.checkActionForAnalyzeStatement(context, new TableName(catalogName, dbName, tableName));
    }

    public void checkPrivilegeForKillAnalyzeStmt(ConnectContext context, long analyzeId) {
        AnalyzeMgr analyzeManager = GlobalStateMgr.getCurrentState().getAnalyzeMgr();
        AnalyzeStatus analyzeStatus = analyzeManager.getAnalyzeStatus(analyzeId);
        AnalyzeJob analyzeJob = analyzeManager.getAnalyzeJob(analyzeId);
        if (analyzeStatus != null) {
            try {
                String catalogName = analyzeStatus.getCatalogName();
                String dbName = analyzeStatus.getDbName();
                String tableName = analyzeStatus.getTableName();
                checkTblPrivilegeForKillAnalyzeStmt(context, catalogName, dbName, tableName);
            } catch (MetaNotFoundException ignore) {
                // If the db or table doesn't exist anymore, we won't check privilege on it
            }
        } else if (analyzeJob != null && analyzeJob.isNative()) {
            NativeAnalyzeJob nativeAnalyzeJob = (NativeAnalyzeJob) analyzeJob;
            Set<TableName> tableNames = AnalyzerUtils.getAllTableNamesForAnalyzeJobStmt(nativeAnalyzeJob.getDbId(),
                    nativeAnalyzeJob.getTableId());
            tableNames.forEach(tableName ->
                    checkTblPrivilegeForKillAnalyzeStmt(context, tableName.getCatalog(), tableName.getDb(),
                            tableName.getTbl())
            );
        }
    }

    private void handleAddSqlBlackListStmt() {
        GlobalStateMgr.getCurrentState().getSqlBlackList().addBlackSql((AddSqlBlackListStmt) parsedStmt);
    }

    private void handleDelSqlBlackListStmt() {
        GlobalStateMgr.getCurrentState().getSqlBlackList().deleteBlackSql((DelSqlBlackListStmt) parsedStmt);
    }

    private void handleAddSqlDigestBlackListStmt() {
        AddSqlDigestBlackListStmt stmt = (AddSqlDigestBlackListStmt) parsedStmt;
        String digest = stmt.getDigest();
        if (!digest.matches("^[a-f0-9]{32}$")) {
            throw new SemanticException("Invalid digest format. Expected 32-character hex string: " + digest);
        }
        GlobalStateMgr.getCurrentState().getSqlDigestBlackList().addDigest(stmt.getDigest());
    }

    private void handleDelSqlDigestBlackListStmt() {
        DelSqlDigestBlackListStmt delSqlDigestBlackListStmt = (DelSqlDigestBlackListStmt) parsedStmt;
        List<String> digests = delSqlDigestBlackListStmt.getDigests();
        if (digests != null) {
            GlobalStateMgr.getCurrentState().getSqlDigestBlackList().deleteDigests(digests);
        }
    }

    private void handleAddBackendBlackListStmt() throws StarRocksException {
        AddBackendBlackListStmt addBackendBlackListStmt = (AddBackendBlackListStmt) parsedStmt;
        Authorizer.check(addBackendBlackListStmt, context);
        SystemInfoService sis = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
        for (Long backendId : addBackendBlackListStmt.getBackendIds()) {
            if (sis.getBackend(backendId) == null) {
                throw new StarRocksException("Not found backend: " + backendId);
            }
            SimpleScheduler.getHostBlacklist().addByManual(backendId);
        }
    }

    private void handleDelBackendBlackListStmt() throws StarRocksException {
        DelBackendBlackListStmt delBackendBlackListStmt = (DelBackendBlackListStmt) parsedStmt;
        Authorizer.check(delBackendBlackListStmt, context);
        SystemInfoService sis = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
        for (Long backendId : delBackendBlackListStmt.getBackendIds()) {
            if (sis.getBackend(backendId) == null) {
                throw new StarRocksException("Not found backend: " + backendId);
            }
            SimpleScheduler.getHostBlacklist().remove(backendId);
        }
    }

    private void handleAddComputeNodeBlackListStmt() throws StarRocksException {
        AddComputeNodeBlackListStmt addComputeNodeBlackListStmt = (AddComputeNodeBlackListStmt) parsedStmt;
        Authorizer.check(addComputeNodeBlackListStmt, context);
        SystemInfoService sis = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
        for (Long computeNodeId : addComputeNodeBlackListStmt.getComputeNodeIds()) {
            if (sis.getComputeNode(computeNodeId) == null) {
                throw new StarRocksException("Not found compute node: " + computeNodeId);
            }
            SimpleScheduler.getHostBlacklist().addByManual(computeNodeId);
        }
    }

    private void handleDelComputeNodeBlackListStmt() throws StarRocksException {
        DelComputeNodeBlackListStmt delComputeNodeBlackListStmt = (DelComputeNodeBlackListStmt) parsedStmt;
        Authorizer.check(delComputeNodeBlackListStmt, context);
        SystemInfoService sis = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
        for (Long computeNodeId : delComputeNodeBlackListStmt.getComputeNodeIds()) {
            if (sis.getComputeNode(computeNodeId) == null) {
                throw new StarRocksException("Not found compute node: " + computeNodeId);
            }
            SimpleScheduler.getHostBlacklist().remove(computeNodeId);
        }
    }

    private void handleExecAsStmt() throws StarRocksException {
        ExecuteAsExecutor.execute((ExecuteAsStmt) parsedStmt, context);
    }

    private void handleExecScriptStmt() throws IOException, StarRocksException {
        ShowResultSet resultSet = ExecuteScriptExecutor.execute((ExecuteScriptStmt) parsedStmt, context);
        if (isProxy) {
            proxyResultSet = resultSet;
            context.getState().setEof();
            return;
        }
        sendShowResult(resultSet);
    }

    private void handleSetRole() throws PrivilegeException, StarRocksException {
        SetRoleExecutor.execute((SetRoleStmt) parsedStmt, context);
    }

    private void handleSetDefaultRole() throws PrivilegeException, StarRocksException {
        SetDefaultRoleExecutor.execute((SetDefaultRoleStmt) parsedStmt, context);
    }

    private void handleUnsupportedStmt() {
        context.getMysqlChannel().reset();
        // do nothing
        context.getState().setOk();
    }

    // Process use [catalog].db statement.
    private void handleUseDbStmt() throws AnalysisException {
        UseDbStmt useDbStmt = (UseDbStmt) parsedStmt;
        try {
            context.changeCatalogDb(useDbStmt.getIdentifier());
        } catch (Exception e) {
            context.getState().setError(e.getMessage());
            return;
        }
        context.getState().setOk();
    }

    // Process use catalog statement
    private void handleUseCatalogStmt() {
        UseCatalogStmt useCatalogStmt = (UseCatalogStmt) parsedStmt;
        try {
            String catalogName = useCatalogStmt.getCatalogName();
            context.changeCatalog(catalogName);
        } catch (Exception e) {
            context.getState().setError(e.getMessage());
            return;
        }
        context.getState().setOk();
    }

    private void handleSetCatalogStmt() throws AnalysisException {
        SetCatalogStmt setCatalogStmt = (SetCatalogStmt) parsedStmt;
        try {
            String catalogName = setCatalogStmt.getCatalogName();
            context.changeCatalog(catalogName);
        } catch (Exception e) {
            context.getState().setError(e.getMessage());
            return;
        }
        context.getState().setOk();
    }

    // Process use warehouse statement
    private void handleSetWarehouseStmt() throws StarRocksException {
        SetWarehouseStmt setWarehouseStmt = (SetWarehouseStmt) parsedStmt;
        try {
            WarehouseManager warehouseMgr = GlobalStateMgr.getCurrentState().getWarehouseMgr();
            String newWarehouseName = setWarehouseStmt.getWarehouseName();
            if (!warehouseMgr.warehouseExists(newWarehouseName)) {
                throw new StarRocksException(ErrorCode.ERR_UNKNOWN_WAREHOUSE, newWarehouseName);
            }
            context.setCurrentWarehouse(newWarehouseName);
        } catch (Exception e) {
            context.getState().setError(e.getMessage());
            return;
        }
        context.getState().setOk();
    }

    private void handleTranslateStmt() throws IOException {
        ShowResultSet resultSet = TranslateExecutor.execute((TranslateStmt) parsedStmt);
        sendShowResult(resultSet);
    }

    private void sendMetaData(ShowResultSetMetaData metaData) throws IOException {
        // sends how many columns
        serializer.reset();
        serializer.writeVInt(metaData.getColumnCount());
        context.getMysqlChannel().sendOnePacket(serializer.toByteBuffer());
        // send field one by one
        for (Column col : metaData.getColumns()) {
            serializer.reset();
            // TODO(zhaochun): only support varchar type
            serializer.writeField(col.getName(), col.getType());
            context.getMysqlChannel().sendOnePacket(serializer.toByteBuffer());
        }
        // send EOF
        serializer.reset();
        MysqlEofPacket eofPacket = new MysqlEofPacket(context.getState());
        eofPacket.writeTo(serializer);
        context.getMysqlChannel().sendOnePacket(serializer.toByteBuffer());
    }

    private void sendFields(List<String> colNames, List<Expr> exprs) throws IOException {
        // sends how many columns
        serializer.reset();
        serializer.writeVInt(colNames.size());
        if (isProxy) {
            proxyResultBuffer.add(serializer.toByteBuffer());
        } else {
            context.getMysqlChannel().sendOnePacket(serializer.toByteBuffer());
        }
        // send field one by one
        for (int i = 0; i < colNames.size(); ++i) {
            serializer.reset();
            serializer.writeField(colNames.get(i), exprs.get(i).getOriginType());
            if (isProxy) {
                proxyResultBuffer.add(serializer.toByteBuffer());
            } else {
                context.getMysqlChannel().sendOnePacket(serializer.toByteBuffer());
            }
        }
        // send EOF
        serializer.reset();
        MysqlEofPacket eofPacket = new MysqlEofPacket(context.getState());
        eofPacket.writeTo(serializer);
        if (isProxy) {
            proxyResultBuffer.add(serializer.toByteBuffer());
        } else {
            context.getMysqlChannel().sendOnePacket(serializer.toByteBuffer());
        }
    }

    public void sendShowResult(ShowResultSet resultSet) throws IOException {
        context.updateReturnRows(resultSet.getResultRows().size());
        // Send result set for http.
        if (context instanceof HttpConnectContext) {
            httpResultSender.sendShowResult(resultSet);
            return;
        }

        // Send result set for Arrow Flight SQL.
        if (context.isArrowFlightSql()) {
            ArrowFlightSqlConnectContext ctx = (ArrowFlightSqlConnectContext) context;
            ctx.addShowResult(DebugUtil.printId(ctx.getExecutionId()), resultSet);
            context.getState().setEof();
            return;
        }

        // Send meta data.
        sendMetaData(resultSet.getMetaData());

        // Send result set.
        for (List<String> row : resultSet.getResultRows()) {
            serializer.reset();
            for (String item : row) {
                if (item == null || item.equals(FeConstants.NULL_STRING)) {
                    serializer.writeNull();
                } else {
                    serializer.writeLenEncodedString(item);
                }
            }
            context.getMysqlChannel().sendOnePacket(serializer.toByteBuffer());
        }

        context.getState().setEof();
    }

    // Process show statement
    private void handleShow() throws IOException, AnalysisException, DdlException {
        ShowResultSet resultSet =
                GlobalStateMgr.getCurrentState().getShowExecutor().execute((ShowStmt) parsedStmt, context);
        if (resultSet == null) {
            // state changed in execute
            return;
        }
        // SHOW BACKENDS has no coordinator to stop while collecting rows. Honor KILL QUERY
        // before publishing those rows to either the client or the originating FE.
        if (parsedStmt instanceof ShowBackendsStmt && checkShowBackendsCancelled()) {
            return;
        }
        if (isProxy) {
            proxyResultSet = resultSet;
            context.getState().setEof();
            return;
        }

        sendShowResult(resultSet);
    }

    private void handleExplainStmt(String explainString) throws IOException {
        QueryDetail queryDetail = context.getQueryDetail();
        if (queryDetail != null) {
            if (!Config.enable_sql_desensitize_in_log) {
                queryDetail.setExplain(explainString);
            } else if (queryDetail.getExplain() == null) {
                // keep the desensitized plan recorded at planning time; paths that skip planning (recursive CTE,
                // ANALYZE PROFILE) have none, and their explain text can carry literals
                queryDetail.setExplain("PLAN NOT AVAILABLE\n");
            }
        }

        if (context instanceof HttpConnectContext) {
            httpResultSender.sendExplainResult(explainString);
        } else if (context.isArrowFlightSql()) {
            ArrowFlightSqlConnectContext ctx = (ArrowFlightSqlConnectContext) context;
            ctx.addExplainResult(DebugUtil.printId(ctx.getExecutionId()), explainString);
        } else {
            ShowResultSetMetaData metaData =
                    ShowResultSetMetaData.builder()
                            .addColumn(new Column("Explain String", TypeFactory.createVarcharType(20)))
                            .build();
            sendMetaData(metaData);

            if (isProxy) {
                proxyResultSet = new ShowResultSet(metaData,
                        Arrays.stream(explainString.split("\n")).map(Collections::singletonList).collect(
                                Collectors.toList()));
            } else {
                // Send result set.
                for (String item : explainString.split("\n")) {
                    serializer.reset();
                    serializer.writeLenEncodedString(item);
                    context.getMysqlChannel().sendOnePacket(serializer.toByteBuffer());
                }
            }
        }

        context.getState().setEof();
    }

    /**
     * Build explain string for explain statement.
     * NOTE: execPlan maybe null but we can still trace some broken optimizer messages for better debug.
     */
    public static String buildExplainString(ExecPlan execPlan, StatementBase parsedStmt, ConnectContext context,
                                            ResourceGroupClassifier.QueryType queryType,
                                            StatementBase.ExplainLevel explainLevel) {
        String explainString = "";
        if (parsedStmt.getExplainLevel() == StatementBase.ExplainLevel.VERBOSE) {
            TWorkGroup resourceGroup = CoordinatorPreprocessor.prepareResourceGroup(context, queryType);
            String resourceGroupStr =
                    resourceGroup != null ? resourceGroup.getName() : ResourceGroup.DEFAULT_RESOURCE_GROUP_NAME;
            explainString += "RESOURCE GROUP: " + resourceGroupStr + "\n\n";
        }
        // marked delete will get execPlan null
        if (execPlan == null) {
            explainString += "PLAN NOT AVAILABLE\n";
        }

        Tracers.Mode mode = Tracers.Mode.NONE;
        try {
            mode = Tracers.Mode.valueOf(parsedStmt.getTraceMode());
        } catch (Exception e) {
            // pass
        }
        if (mode == Tracers.Mode.TIMER) {
            explainString += Tracers.printScopeTimer();
        } else if (mode == Tracers.Mode.VARS) {
            explainString += Tracers.printVars();
        } else if (mode == Tracers.Mode.TIMING) {
            explainString += Tracers.printTiming();
        } else if (mode == Tracers.Mode.LOGS) {
            explainString += Tracers.printLogs();
        } else if (mode == Tracers.Mode.REASON) {
            explainString += Tracers.printReasons();
        } else {
            OperatorTuningGuides.OptimizedRecord optimizedRecord = PlanTuningAdvisor.getInstance()
                    .getOptimizedRecord(context.getQueryId());
            if (optimizedRecord != null) {
                explainString += optimizedRecord.getExplainString();
            }
            if (context.getSessionVariable().isEnableExtendedExplain() && execPlan != null
                    && (explainLevel == StatementBase.ExplainLevel.COSTS
                    || explainLevel == StatementBase.ExplainLevel.VERBOSE)) {
                explainString += buildQueryQueueExplainString(execPlan, context, queryType);
            }
            if (execPlan != null) {
                explainString += execPlan.getExplainString(explainLevel);
            }
        }

        return explainString;
    }

    private static String buildQueryQueueExplainString(ExecPlan execPlan, ConnectContext context,
                                                       ResourceGroupClassifier.QueryType queryType) {
        if (execPlan == null || context == null) {
            return "";
        }

        BaseSlotManager slotManager = GlobalStateMgr.getCurrentState().getSlotManager();
        if (slotManager == null) {
            return "";
        }

        try {
            TQueryType tQueryType = queryType == ResourceGroupClassifier.QueryType.INSERT
                    ? TQueryType.LOAD
                    : TQueryType.SELECT;
            JobSpec jobSpec = JobSpec.Factory.fromQuerySpec(context, execPlan.getFragments(),
                    execPlan.getScanNodes(), execPlan.getDescTbl().toThrift(), tQueryType, execPlan);

            long warehouseId = context.getCurrentWarehouseId();
            BaseSlotTracker slotTracker = slotManager.getSlotTracker(warehouseId);
            QueryQueueOptions opts = QueryQueueOptions.createFromEnv(warehouseId);

            boolean enableQueue = jobSpec.isEnableQueue();
            boolean needQueued = jobSpec.isNeedQueued();
            boolean queryQueueEnabled = enableQueue && needQueued;

            int estimatedSlots = SlotEstimatorFactory.estimateSlotsForExplain(opts, context, execPlan);
            TWorkGroup resourceGroup = CoordinatorPreprocessor.prepareResourceGroup(context, queryType);
            long groupId = resourceGroup == null ? LogicalSlot.ABSENT_GROUP_ID : resourceGroup.getId();

            StringBuilder sb = new StringBuilder();
            sb.append("QUERY QUEUE\n");
            sb.append("  Enabled: ").append(queryQueueEnabled);
            if (!enableQueue) {
                sb.append(" (disabled by config/session)");
            } else if (!needQueued) {
                sb.append(" (query not subject to queue)");
            }
            sb.append("\n");
            sb.append("  Version: ").append(opts.isEnableQueryQueueV2() ? "v2" : "v1").append("\n");
            sb.append("  Estimated slots: ").append(queryQueueEnabled ? estimatedSlots : "N/A").append("\n");
            sb.append("  Warehouse: ").append(warehouseId);
            if (slotTracker != null) {
                String warehouseName = slotTracker.getWarehouseName();
                if (!warehouseName.isEmpty()) {
                    sb.append(" (").append(warehouseName).append(")");
                }
            }
            sb.append("\n");
            if (opts.isEnableQueryQueueV2()) {
                sb.append("  Capacity: total_slots=").append(opts.v2().getTotalSlots())
                        .append(", total_small_slots=").append(opts.v2().getTotalSmallSlots())
                        .append(", num_workers=").append(opts.v2().getNumWorkers()).append("\n");
            } else {
                int concurrencyLimit = slotManager.getQueryQueueConcurrencyLimit(warehouseId);
                sb.append("  Capacity: concurrency_limit=")
                        .append(concurrencyLimit < 0 ? "unlimited" : concurrencyLimit)
                        .append("\n");
            }
            if (slotTracker != null) {
                sb.append("  Load: running_queries=").append(slotTracker.getCurrentCurrency())
                        .append(", running_slots=").append(slotTracker.getNumAllocatedSlots())
                        .append(", pending_queries=").append(slotTracker.getQueuePendingLength());
                if (opts.isEnableQueryQueueV2()) {
                    slotTracker.getSumRequiredSlots().ifPresent(sum -> sb.append(", pending_slots=").append(sum));
                    slotTracker.getMaxRequiredSlots().ifPresent(max -> sb.append(", max_pending_slots=").append(max));
                }
                sb.append("\n");
                if (opts.isEnableQueryQueueV2()) {
                    int remaining = Math.max(0, opts.v2().getTotalSlots() - slotTracker.getNumAllocatedSlots());
                    sb.append("  Remaining slots: ").append(remaining).append("\n");
                } else {
                    int concurrencyLimit = slotManager.getQueryQueueConcurrencyLimit(warehouseId);
                    if (concurrencyLimit >= 0) {
                        int remaining = Math.max(0, concurrencyLimit - slotTracker.getCurrentCurrency());
                        sb.append("  Remaining slots: ").append(remaining).append("\n");
                    }
                }
            }
            sb.append("  Limits: max_queued_queries=").append(slotManager.getQueryQueueMaxQueuedQueries(warehouseId))
                    .append(", pending_timeout_s=").append(slotManager.getQueryQueuePendingTimeoutSecond(warehouseId))
                    .append("\n");
            sb.append("  Resource overloaded: global=")
                    .append(slotManager.getResourceUsageMonitor().isGlobalResourceOverloaded());
            if (groupId != LogicalSlot.ABSENT_GROUP_ID) {
                sb.append(", group=").append(slotManager.getResourceUsageMonitor().isGroupResourceOverloaded(groupId));
            }
            sb.append("\n");
            if (opts.isEnableQueryQueueV2()) {
                sb.append("  Schedule policy: ").append(opts.getPolicy()).append("\n");
            }
            sb.append("\n");

            return sb.toString();
        } catch (Exception e) {
            LOG.warn("Failed to build query queue explain info.", e);
            return "";
        }
    }

    private void handleDdlStmt() throws DdlException {
        try {
            ShowResultSet resultSet = DDLStmtExecutor.execute(parsedStmt, context);
            if (resultSet == null) {
                context.getState().setOk();
            } else {
                if (isProxy) {
                    proxyResultSet = resultSet;
                    context.getState().setEof();
                } else {
                    sendShowResult(resultSet);
                }
            }
        } catch (QueryStateException e) {
            if (e.getQueryState().getStateType() != MysqlStateType.OK) {
                String sql = AstToStringBuilder.toString(parsedStmt);
                if (sql == null) {
                    sql = originStmt.originStmt;
                }
                LOG.warn("DDL statement ({}) process failed.",
                        LogUtil.redactSqlForLog(sql, parsedStmt),
                        LogUtil.desensitize(e));
            }
            context.setState(e.getQueryState());
        } catch (DdlException | AlterJobException e) {
            // let StmtExecutor.execute catch this exception
            // which will set error as ANALYSIS_ERR
            throw e;
        } catch (Throwable e) {
            // Maybe our bug or wrong input parameters
            String sql = AstToStringBuilder.toString(parsedStmt);
            if (sql == null || sql.isEmpty()) {
                sql = originStmt.originStmt;
            }
            LOG.warn("DDL statement ({}) process failed.", LogUtil.redactSqlForLog(sql, parsedStmt),
                    LogUtil.desensitize(e));
            context.getState().setError(e.getMessage());
        }
    }

    private void handleExportStmt(UUID queryId) throws Exception {
        ExportStmt exportStmt = (ExportStmt) parsedStmt;
        exportStmt.setExportStartTime(context.getStartTime());
        context.getGlobalStateMgr().getExportMgr().addExportJob(queryId, exportStmt);

        if (!exportStmt.getSync()) {
            return;
        }
        // poll and check export job state
        int timeoutSeconds = Config.export_task_default_timeout_second + Config.export_checker_interval_second;
        long start = System.currentTimeMillis();
        while (System.currentTimeMillis() < (start + timeoutSeconds * 1000L)) {
            ExportJob exportJob = context.getGlobalStateMgr().getExportMgr().getExportByQueryId(queryId);
            if (exportJob != null) {
                timeoutSeconds = exportJob.getTimeoutSecond() + Config.export_checker_interval_second;
            }
            if (exportJob == null ||
                    (exportJob.getState() != ExportJob.JobState.FINISHED
                            && exportJob.getState() != ExportJob.JobState.CANCELLED)) {
                try {
                    Thread.sleep(Config.export_checker_interval_second * 1000L);
                } catch (InterruptedException interruptedException) {
                    Thread.currentThread().interrupt();
                }
                continue;
            }
            break;
        }

        // proxy send show export result
        String db = exportStmt.getDbName();
        String showStmt = String.format("SHOW EXPORT FROM %s WHERE QueryId = \"%s\";", db, queryId);
        StatementBase statementBase =
                com.starrocks.sql.parser.SqlParser.parse(showStmt, context.getSessionVariable()).get(0);
        ShowExportStmt showExportStmt = (ShowExportStmt) statementBase;
        showExportStmt.setQueryId(queryId);
        ShowResultSet resultSet = GlobalStateMgr.getCurrentState().getShowExecutor().execute(showExportStmt, context);
        if (resultSet == null) {
            // state changed in execute
            return;
        }
        if (isProxy) {
            proxyResultSet = resultSet;
            context.getState().setEof();
            return;
        }

        sendShowResult(resultSet);
    }

    private void handleUpdateFailPointStatusStmt() throws Exception {
        FailPointExecutor executor = new FailPointExecutor(parsedStmt);
        executor.execute();
    }

    private void handleDeallocateStmt() throws Exception {
        DeallocateStmt deallocateStmt = (DeallocateStmt) parsedStmt;
        String stmtName = deallocateStmt.getStmtName();
        if (context.getPreparedStmt(stmtName) == null) {
            throw new StarRocksException("PrepareStatement `" + stmtName + "` not exist");
        }
        context.removePreparedStmt(stmtName);
        context.getState().setOk();
    }

    private void handlePrepareStmt(ExecPlan execPlan) throws Exception {
        PrepareStmt prepareStmt = (PrepareStmt) parsedStmt;
        boolean isBinaryRowFormat = context.getCommand() == MysqlCommand.COM_STMT_PREPARE;
        // register prepareStmt
        LOG.debug("add prepared statement {}, isBinaryProtocol {}", prepareStmt.getName(), isBinaryRowFormat);
        prepareStmtContext.setExecPlan(execPlan);
        context.putPreparedStmt(prepareStmt.getName(), prepareStmtContext);
        if (isBinaryRowFormat) {
            sendStmtPrepareOK(prepareStmt);
        }
    }

    private void sendStmtPrepareOK(PrepareStmt prepareStmt) throws IOException {
        // https://dev.mysql.com/doc/dev/mysql-server/latest/page_protocol_com_stmt_prepare.html#sect_protocol_com_stmt_prepare_response
        QueryStatement query = (QueryStatement) prepareStmt.getInnerStmt();
        int numColumns = query.getQueryRelation().getRelationFields().size();
        int numParams = prepareStmt.getParameters().size();
        serializer.reset();
        // 0x00 OK
        serializer.writeInt1(0);
        // statement_id
        serializer.writeInt4(Integer.valueOf(prepareStmt.getName()));
        // num_columns
        serializer.writeInt2(numColumns);
        // num_params
        serializer.writeInt2(numParams);
        // reserved_1
        serializer.writeInt1(0);
        // warning_count
        serializer.writeInt2(0);

        context.getMysqlChannel().sendOnePacket(serializer.toByteBuffer());

        if (numParams > 0) {
            List<String> colNames = prepareStmt.getParameterLabels();
            List<Parameter> parameters = prepareStmt.getParameters();
            for (int i = 0; i < colNames.size(); ++i) {
                serializer.reset();
                serializer.writeField(colNames.get(i), parameters.get(i).getType());
                context.getMysqlChannel().sendOnePacket(serializer.toByteBuffer());
            }
            // send EOF
            serializer.reset();
            MysqlEofPacket eofPacket = new MysqlEofPacket(context.getState());
            eofPacket.writeTo(serializer);
            context.getMysqlChannel().sendOnePacket(serializer.toByteBuffer());
        }

        if (numColumns > 0) {
            for (Field field : query.getQueryRelation().getRelationFields().getAllFields()) {
                serializer.reset();
                serializer.writeField(field.getName(), field.getType());
                context.getMysqlChannel().sendOnePacket(serializer.toByteBuffer());
            }
            // send EOF
            serializer.reset();
            MysqlEofPacket eofPacket = new MysqlEofPacket(context.getState());
            eofPacket.writeTo(serializer);
            context.getMysqlChannel().sendOnePacket(serializer.toByteBuffer());
        }

        context.getMysqlChannel().flush();
        context.getState().setStateType(MysqlStateType.NOOP);
    }

    // Called when an attempt of the query retry loop ends. A retried attempt keeps the statistics it reported; the
    // last one is completed with the statement's statistics when it is audited, see getScanStatsForAuditLog.
    private void recordScanStatsAttempt(int attemptId, long startTimeMs, ExecPlan attemptPlan, boolean retried) {
        try {
            if (!context.getSessionVariable().isEnableCollectTableLevelScanStats()) {
                return;
            }
            long endTimeMs = System.currentTimeMillis();
            if (retried) {
                PQueryStatistics statistics = statisticsForAuditLog;
                if (statistics == null && coord != null) {
                    statistics = coord.getAuditStatistics();
                }
                scanStatsRecorder.recordRetriedAttempt(attemptId, context.getExecutionId(), startTimeMs, endTimeMs,
                        attemptPlan, AuditStatisticsUtil.copyProtobuf(statistics));
            } else {
                scanStatsRecorder.recordLastAttempt(attemptId, context.getExecutionId(), startTimeMs, endTimeMs,
                        attemptPlan);
            }
        } catch (Exception e) {
            LOG.warn("Failed to record the scan statistics of query {}", DebugUtil.printId(context.getExecutionId()), e);
        }
    }

    /**
     * The ScanStats audit column: the read statistics of every scan, per execution attempt. Null when the session
     * does not collect scan statistics or the statement ran no plan.
     */
    public String getScanStatsForAuditLog(PQueryStatistics finalStatistics, ScanStatsRecorder.AttemptState finalState,
                                          boolean referencesTables) {
        if (!context.getSessionVariable().isEnableCollectTableLevelScanStats()) {
            return null;
        }
        try {
            ExecPlan fallbackPlan = scanStatsFallbackPlan != null ? scanStatsFallbackPlan : lastExecPlan;
            return scanStatsRecorder.toJson(finalState, finalStatistics, referencesTables, fallbackPlan,
                    context.getExecutionId(), context.getStartTime(), System.currentTimeMillis());
        } catch (Exception e) {
            LOG.warn("Failed to build the scan statistics of query {}", DebugUtil.printId(context.getExecutionId()), e);
            return null;
        }
    }

    public void setQueryStatistics(PQueryStatistics statistics) {
        this.statisticsForAuditLog = statistics;
    }

    public PQueryStatistics getQueryStatisticsForAuditLog() {
        PQueryStatistics statistics = statisticsForAuditLog;
        if (statistics == null && coord != null) {
            // Read a fresh snapshot so late reports remain visible to later audit/detail consumers.
            statistics = coord.getAuditStatistics();
        }
        if (statistics == null) {
            statistics = new PQueryStatistics();
        }
        if (statistics.scanBytes == null) {
            statistics.scanBytes = 0L;
        }
        if (statistics.scanRows == null) {
            statistics.scanRows = 0L;
        }
        if (statistics.cpuCostNs == null) {
            statistics.cpuCostNs = 0L;
        }
        if (statistics.memCostBytes == null) {
            statistics.memCostBytes = 0L;
        }
        if (statistics.spillBytes == null) {
            statistics.spillBytes = 0L;
        }
        if (statistics.readLocalCnt == null) {
            statistics.readLocalCnt = 0L;
        }
        if (statistics.readRemoteCnt == null) {
            statistics.readRemoteCnt = 0L;
        }
        return statistics;
    }

    public void handleInsertOverwrite(ExecPlan execPlan, InsertStmt insertStmt) throws Exception {
        TableRef tableRef = insertStmt.getTableRef();
        Database db =
                GlobalStateMgr.getCurrentState().getMetadataMgr().getDb(context, tableRef.getCatalogName(), tableRef.getDbName());
        if (db == null) {
            String catalogAndDb = tableRef.getCatalogName() != null ?
                    tableRef.getCatalogName() + "." + tableRef.getDbName() : tableRef.getDbName();
            throw new SemanticException("Database %s is not found", catalogAndDb);
        }

        Locker locker = new Locker();
        Table table = insertStmt.getTargetTable();
        if (!(table instanceof OlapTable)) {
            LOG.warn("insert overwrite table:{} type:{} is not supported", table.getName(), table.getClass());
            throw new RuntimeException("not supported table type for insert overwrite");
        }
        OlapTable olapTable = (OlapTable) insertStmt.getTargetTable();
        InsertOverwriteJob job = new InsertOverwriteJob(GlobalStateMgr.getCurrentState().getNextId(),
                insertStmt, db.getId(), olapTable.getId(), context.getCurrentWarehouseId(),
                insertStmt.isDynamicOverwrite());
        // A READ lock is enough here: the job is fully built above and the critical
        // section only writes the job-creation edit log; no table state is read or
        // mutated. The lock merely keeps the table from being dropped until the job
        // creation is durable, and InsertOverwriteJobRunner.prepare() re-validates the
        // table after this. Note it provides NO exclusion between concurrent insert
        // overwrite jobs on the same table (see InsertOverwriteJobRunner).
        if (!locker.lockTableAndCheckDbExist(db, olapTable.getId(), LockType.READ)) {
            throw new DmlException("database:%s does not exist.", db.getFullName());
        }
        try {
            // add an edit log
            CreateInsertOverwriteJobLog info = new CreateInsertOverwriteJobLog(job.getJobId(),
                    job.getTargetDbId(), job.getTargetTableId(), job.getSourcePartitionIds(),
                    job.isDynamicOverwrite());
            GlobalStateMgr.getCurrentState().getEditLog().logCreateInsertOverwrite(info);
        } finally {
            locker.unLockTableWithIntensiveDbLock(db.getId(), olapTable.getId(), LockType.READ);
        }
        insertStmt.setOverwriteJobId(job.getJobId());
        InsertOverwriteJobMgr manager = GlobalStateMgr.getCurrentState().getInsertOverwriteJobMgr();
        // The runner replans against the temporary partitions and never sees the plan built for this
        // statement, so the size the optimizer estimated has to be read here and handed down.
        manager.executeJob(context, this, job, PreSplitEstimates.fromExecPlan(execPlan));
    }

    /**
     * `handleDMLStmtWithProfile` executes DML statement and write profile at the end.
     * NOTE: `writeProfile` can only be called once, otherwise the profile detail will be lost.
     */
    // Runs the DML once. If it was a plain insert on never-written partitions and lost the commit race
    // (another transaction committed to one of them first), runs it once more: re-planned, it reads the
    // advanced partition version and keeps the partial update. Returns the plan of the attempt that ran.
    private ExecPlan handleDMLStmtRetryingPlainInsertConflict(ExecPlan execPlan, DmlStmt stmt) throws Exception {
        try {
            handleDMLStmtWithProfile(execPlan, stmt, 0, true);
            return execPlan;
        } catch (Exception e) {
            if (!retryPlainInsertConflict) {
                throw e;
            }
            // Nothing of the first attempt is left: handleDMLStmt aborted its transaction and cancelled
            // its load job, and handleDMLStmtWithProfile released its coordinator's connector resources.
            // Plan again under a new execution id. The statement still carries two results of the first
            // attempt that the re-plan must not reuse: the aborted transaction's id
            // (StatementPlanner.beginTransaction opens a new transaction only for a statement without one)
            // and the resolved target table (InsertAnalyzer keeps a target it finds set, while
            // beginTransaction resolves the name again).
            LOG.info("retry INSERT {} as a partial update: {}", DebugUtil.printId(context.getQueryId()),
                    e.getMessage());
            context.getState().reset();
            context.setExecutionId(UUIDUtil.toTUniqueId(UUIDUtil.genUUID()));
            stmt.setTxnId(DmlStmt.INVALID_TXN_ID);
            // Only an InsertStmt is retried, see shouldRetryPlainInsertOnEmptyPartitions.
            InsertStmt insertStmt = (InsertStmt) stmt;
            long firstTargetTableId = insertStmt.getTargetTable().getId();
            insertStmt.setTargetTable(null);
            ExecPlan retryPlan = StatementPlanner.plan(stmt, context);
            lastExecPlan = retryPlan;
            if (insertStmt.getTargetTable().getId() != firstTargetTableId) {
                // The name now resolves to another table: swapped, or dropped and re-created, in between. The
                // statement was analyzed in place against the first table and keeps one-way state from that
                // analysis, usePartialUpdate among it, which InsertAnalyzer sets only for a primary key target
                // and never clears, and which InsertPlanner trusts. Planned for a replacement that is not a
                // primary key table, the retry would send a partial update's tuple against the full schema.
                // Release the transaction the re-plan opened and fail instead.
                String msg = "table " + stmt.getTableRef().getTableName() + " was replaced while this INSERT was"
                        + " retried after losing the commit race, retry the statement";
                if (context.getTxnId() == 0) {
                    StatementPlanner.abortTransaction(stmt, context, msg);
                }
                throw new StarRocksException(msg);
            }
            handleDMLStmtWithProfile(retryPlan, stmt, 1, false);
            return retryPlan;
        }
    }

    public void handleDMLStmtWithProfile(ExecPlan execPlan, DmlStmt stmt) throws Exception {
        handleDMLStmtWithProfile(execPlan, stmt, 0, false);
    }

    // Only the conflict DatabaseTransactionMgr raises for a plain insert on never-written partitions is
    // retried, and only when this plan was such an insert; every other failure keeps its meaning. The
    // conflict arrives wrapped by GlobalTransactionMgr and handleDMLStmt, so look down the cause chain.
    private boolean shouldRetryPlainInsertOnEmptyPartitions(ExecPlan execPlan, Throwable t) {
        return parsedStmt instanceof InsertStmt
                && execPlan != null && execPlan.isPlainInsertOnEmptyPartitions()
                && !isCancelled()
                && Throwables.getCausalChain(t).stream()
                        .anyMatch(PlainInsertOnEmptyPartitionsConflictException.class::isInstance);
    }

    // retryIndex is the attempt number of this statement, 0 for the first; it only labels the profile. mayRetry
    // says whether the caller runs a plain insert that lost the commit race once more; a caller that does not
    // (CTAS, a materialized view refresh) keeps the failed attempt's profile.
    private void handleDMLStmtWithProfile(ExecPlan execPlan, DmlStmt stmt, int retryIndex, boolean mayRetry)
            throws Exception {
        retryPlainInsertConflict = false;
        try {
            handleDMLStmt(execPlan, stmt);
        } catch (Throwable t) {
            LOG.warn("DML statement({}) process failed.", LogUtil.redactSqlForLog(getOriginStmtInString(), parsedStmt),
                    LogUtil.desensitize(t));
            retryPlainInsertConflict = mayRetry && shouldRetryPlainInsertOnEmptyPartitions(execPlan, t);
            throw t;
        } finally {
            if (retryPlainInsertConflict) {
                // execute() is about to run this statement again under a new execution id. As the query
                // retry loop does, drop this attempt's profile instead of queuing it: the async profile
                // task reads the executor's coord and profile fields, which the next attempt replaces.
                ProfileManager.getInstance().removeProfile(DebugUtil.printId(context.getExecutionId()));
                QeProcessorImpl.INSTANCE.unregisterQuery(context.getExecutionId());
            } else {
                processDMLProfile(execPlan, retryIndex);
            }
            if (coord != null) {
                // Paths that bypass execute(), such as MV refresh DML, release scan resources here; so does
                // an attempt that is about to be retried, whose coordinator execute() never sees.
                coord.clearExternalResources();
            }
        }
    }

    private void processDMLProfile(ExecPlan execPlan, int retryIndex) {
        boolean isAsync = false;
        try {
            if (context.isProfileEnabled() || LoadErrorUtils.enableProfileAfterError(coord)) {
                isAsync = tryProcessProfileAsync(execPlan, retryIndex);
                if (parsedStmt.isExplain() &&
                        StatementBase.ExplainLevel.ANALYZE.equals(parsedStmt.getExplainLevel())) {
                    handleExplainStmt(ExplainAnalyzer.analyze(ProfilingExecPlan.buildFrom(execPlan),
                            profile, null, context.getSessionVariable().getColorExplainOutput()));
                }
            }
        } catch (Exception e) {
            LOG.warn("Failed to process profile async", e);
        } finally {
            if (isAsync) {
                QeProcessorImpl.INSTANCE.monitorQuery(context.getExecutionId(), System.currentTimeMillis() +
                        context.getSessionVariable().getProfileTimeout() * 1000L);
            } else {
                QeProcessorImpl.INSTANCE.unregisterQuery(context.getExecutionId());
            }
        }
    }

    public IcebergMetadata.IcebergSinkExtra fillRewriteFiles(DmlStmt stmt, ExecPlan execPlan,
                                                             List<TSinkCommitInfo> commitInfos,
                                                             IcebergMetadata.IcebergSinkExtra extra) {
        if (stmt instanceof IcebergRewriteStmt) {
            for (TSinkCommitInfo commitInfo : commitInfos) {
                commitInfo.setIs_rewrite(true);
            }
            if (extra == null) {
                extra = new IcebergMetadata.IcebergSinkExtra();
            }
            extra.setRewrite(true);
            // A rewrite removes the data files it scanned, so a delete file may only be removed along with them
            // when it is provably dangling afterwards. Removing one that still applies to an untouched data file
            // would resurrect the rows it deletes.
            boolean wholeTableRewrite = ((IcebergRewriteStmt) stmt).rewriteAll()
                    && !((IcebergRewriteStmt) stmt).hasPartitionFilter();
            for (PlanFragment fragment : execPlan.getFragments()) {
                for (ScanNode scan : fragment.collectScanNodes().values()) {
                    if (scan instanceof IcebergScanNode && scan.getPlanNodeName().equals("IcebergScanNode")) {
                        Set<DataFile> scannedDataFiles = ((IcebergScanNode) scan).getScannedDataFiles();
                        extra.addScannedDataFiles(scannedDataFiles);
                        extra.addAppliedDeleteFiles(
                                danglingPosDeleteFiles(((IcebergScanNode) scan).getPosAppliedDeleteFiles(),
                                        scannedDataFiles, wholeTableRewrite));
                        // Equality deletes carry no reference to the data files they apply to; they cover every
                        // file of their partition with a lower sequence number. Only a rewrite of the whole table
                        // is guaranteed to have rewritten all of them. Keeping them is harmless: the files written
                        // by the rewrite get a higher sequence number, so the deletes no longer apply to them.
                        if (wholeTableRewrite) {
                            extra.addAppliedDeleteFiles(((IcebergScanNode) scan).getEqualAppliedDeleteFiles());
                        }
                    }
                }
            }
        }
        return extra;
    }

    // A position delete is file scoped when it names the single data file it applies to; deletion vectors always
    // are. Such a file becomes dangling once that data file is rewritten, so it can be dropped with it. Position
    // deletes without a reference span the whole partition and would still apply to data files this rewrite left
    // untouched - unless the rewrite covered the whole table, in which case there is no untouched file left and
    // every applied position delete, file scoped or not, is dangling.
    private static Set<DeleteFile> danglingPosDeleteFiles(Set<DeleteFile> posDeleteFiles,
                                                          Set<DataFile> scannedDataFiles,
                                                          boolean wholeTableRewrite) {
        if (wholeTableRewrite) {
            return posDeleteFiles;
        }
        Set<String> rewrittenLocations = scannedDataFiles.stream()
                .map(ContentFile::location)
                .collect(Collectors.toSet());
        return posDeleteFiles.stream()
                .filter(deleteFile -> deleteFile.referencedDataFile() != null
                        && rewrittenLocations.contains(deleteFile.referencedDataFile()))
                .collect(Collectors.toSet());
    }

    /**
     * `handleDMLStmt` only executes DML statement and no write profile at the end.
     */
    public void handleDMLStmt(ExecPlan execPlan, DmlStmt stmt) throws Exception {
        if (catalogTypesInvolved.isEmpty()) {
            catalogTypesInvolved = extractCatalogTypes(execPlan);
        }
        boolean isExplainAnalyze = parsedStmt.isExplain()
                && StatementBase.ExplainLevel.ANALYZE.equals(parsedStmt.getExplainLevel());
        boolean isSchedulerExplain = parsedStmt.isExplain()
                && StatementBase.ExplainLevel.SCHEDULER.equals(parsedStmt.getExplainLevel());

        // Handle metadata-level delete for Paimon before generic EXPLAIN handling,
        // because metadata-only delete plans have no physical optimizer tree (physicalPlan == null).
        if (stmt instanceof DeleteStmt && execPlan != null && execPlan.isPaimonMetadataDelete()) {
            if (isExplainAnalyze) {
                Preconditions.checkState(false, "explain analyze only supports insert into olap native table");
            }
            if (isSchedulerExplain || stmt.isExplain() || parsedStmt.isExplain()) {
                StatementBase.ExplainLevel effectiveLevel = parsedStmt.getExplainLevel();
                if (effectiveLevel != StatementBase.ExplainLevel.NORMAL
                        && effectiveLevel != StatementBase.ExplainLevel.VERBOSE
                        && effectiveLevel != StatementBase.ExplainLevel.COSTS) {
                    effectiveLevel = StatementBase.ExplainLevel.NORMAL;
                }
                String explainPrefix = isSchedulerExplain ? "EXECUTE IN FE\n" : "";
                handleExplainStmt(explainPrefix + buildExplainString(execPlan, parsedStmt, context,
                        ResourceGroupClassifier.QueryType.INSERT, effectiveLevel));
                return;
            }
            PaimonMetadataDeleteNode node = (PaimonMetadataDeleteNode) execPlan.getTopFragment().getPlanRoot();
            PaimonTable table = node.getTable();
            ScalarOperator predicate = node.getPredicate();

            Optional<ConnectorMetadata> connectorMetadata = GlobalStateMgr.getCurrentState()
                    .getMetadataMgr().getOptionalMetadata(table.getCatalogName());
            if (connectorMetadata.isPresent()) {
                connectorMetadata.get().executeMetadataDelete(table, predicate, context);
            } else {
                throw new StarRocksConnectorException("Can not find {} connector metadata for table: {}",
                        table.getCatalogName(), table.getName());
            }
            context.getState().setOk();
            return;
        }

        if (isExplainAnalyze) {
            context.getSessionVariable().setEnableProfile(true);
            context.getSessionVariable().setEnableAsyncProfile(false);
            context.getSessionVariable().setPipelineProfileLevel(1);
        } else if (isSchedulerExplain) {
            // Do nothing.
        } else if (stmt.isExplain()) {
            handleExplainStmt(buildExplainString(execPlan, parsedStmt, context, ResourceGroupClassifier.QueryType.INSERT,
                    parsedStmt.getExplainLevel()));
            return;
        }
        // special handling for delete of non-primary key table, using old handler
        if (stmt instanceof DeleteStmt && ((DeleteStmt) stmt).shouldHandledByDeleteHandler()) {
            context.setState(executeNonPrimaryKeyDelete(
                    (DeleteStmt) stmt,
                    context.getGlobalStateMgr().getDeleteMgr(),
                    this::getRedactedOriginStmtInString));
            return;
        }

        // Handle metadata-level delete for Iceberg
        if (stmt instanceof DeleteStmt && execPlan != null && execPlan.isIcebergMetadataDelete()) {
            // Execute metadata-level delete
            IcebergMetadataDeleteNode node = (IcebergMetadataDeleteNode) execPlan.getTopFragment().getPlanRoot();
            IcebergTable table = node.getTable();
            ScalarOperator predicate = node.getPredicate();

            Optional<ConnectorMetadata> connectorMetadata = GlobalStateMgr.getCurrentState()
                    .getMetadataMgr().getOptionalMetadata(table.getCatalogName());
            if (connectorMetadata.isPresent()) {
                connectorMetadata.get().executeMetadataDelete(table, predicate, context);
            } else {
                throw new StarRocksConnectorException("Can not find {} connector metadata for table: {}",
                        table.getCatalogName(), table.getName());
            }
            context.getState().setOk();
            return;
        }

        DmlType dmlType = DmlType.fromStmt(stmt);
        TableRef tableRef = stmt.getTableRef();
        if (tableRef == null) {
            throw new SemanticException("Table ref is null");
        }
        String catalogName = tableRef.getCatalogName();
        String dbName = tableRef.getDbName();
        String tableName = tableRef.getTableName();
        Database database = GlobalStateMgr.getCurrentState().getMetadataMgr().getDb(context, catalogName, dbName);
        GlobalTransactionMgr transactionMgr = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr();
        final Table targetTable;
        if (stmt instanceof InsertStmt && ((InsertStmt) stmt).getTargetTable() != null) {
            targetTable = ((InsertStmt) stmt).getTargetTable();
        } else if (stmt instanceof UpdateStmt updateStmt && updateStmt.getTable() instanceof PaimonTable) {
            targetTable = updateStmt.getTable();
        } else if (stmt instanceof DeleteStmt deleteStmt && deleteStmt.getTable() instanceof PaimonTable) {
            targetTable = deleteStmt.getTable();
        } else {
            TableName tableNameObj = new TableName(catalogName, dbName, tableName, tableRef.getPos());
            targetTable = MetaUtils.getSessionAwareTable(context, database, tableNameObj);
        }
        if (isExplainAnalyze) {
            Preconditions.checkState(targetTable instanceof OlapTable,
                    "explain analyze only supports insert into olap native table");
        }
        if (targetTable.isPaimonTable()) {
            if (execPlan.getFragments().isEmpty()
                    || !(execPlan.getFragments().get(0).getSink() instanceof PaimonTableSink sink)) {
                throw new StarRocksConnectorException("Paimon write is missing its native sink context");
            }
            paimonOperation = sink.getPaimonSinkExtra();
        }

        if (dmlType == DmlType.INSERT_OVERWRITE && !((InsertStmt) parsedStmt).hasOverwriteJob() &&
                !targetTable.getWriteTraits().contains(TableWriteTrait.CONNECTOR_SINK_OVERWRITE)) {
            handleInsertOverwrite(execPlan, (InsertStmt) parsedStmt);
            return;
        }

        // Record the source-side scan as a user access. Skip scheduler-only explains, which build the
        // schedule via execWithoutDeploy() without scanning any data.
        if (!isSchedulerExplain) {
            recordPartitionAccessTime(execPlan);
        }

        MetricRepo.COUNTER_LOAD_ADD.increase(1L);

        if (context.getTxnId() != 0) {
            TransactionStmtExecutor.loadData(database, targetTable, execPlan, stmt, originStmt, context);
            return;
        }
        long transactionId = stmt.getTxnId();
        TransactionState txnState = null;
        String label = DebugUtil.printId(context.getExecutionId());
        if (targetTable instanceof ExternalOlapTable) {
            Preconditions.checkState(stmt instanceof InsertStmt,
                    "External OLAP table only supports insert statement");
            String stmtLabel = ((InsertStmt) stmt).getLabel();
            label = Strings.isNullOrEmpty(stmtLabel) ? MetaUtils.genInsertLabel(context.getExecutionId()) : stmtLabel;
        } else if (targetTable instanceof OlapTable) {
            txnState = transactionMgr.getTransactionState(database.getId(), transactionId);
            if (txnState == null) {
                throw new DdlException("txn does not exist: " + transactionId);
            }
            label = txnState.getLabel();
        }
        // Every time set no send flag and clean all data in buffer
        if (context.getMysqlChannel() != null) {
            context.getMysqlChannel().reset();
        }
        long createTime = System.currentTimeMillis();

        long loadedRows = 0;
        // filteredRows is stored in int64_t in the backend, so use long here.
        long filteredRows = 0;
        long loadedBytes = 0;
        long jobId = -1;
        long estimateScanRows = -1;
        int estimateFileNum = 0;
        long estimateScanFileSize = 0;
        TransactionStatus txnStatus = TransactionStatus.ABORTED;
        boolean insertError = false;
        boolean fileNamePrefixClaimed = false;
        // Whether a failure may still delete the files an external file-system sink wrote. Cleared once the
        // table may reference them: the publication is done, or its outcome can be unknown.
        boolean externalSinkAbortable = true;
        String trackingSql = "";
        try {
            coord = getCoordinatorFactory().createInsertScheduler(
                    context, execPlan.getFragments(), execPlan.getScanNodes(), execPlan.getDescTbl().toThrift(), execPlan);
            // A KILL that landed while this statement was being planned, or while the coordinator above was
            // being created, could only reach the coordinator the executor held at that moment: none for a
            // first attempt, the finished one for the plain insert retry. Re-read the flag now that the new
            // coordinator is installed (a later cancel reaches it directly), or the killed statement would
            // still write and commit; the catch below aborts the transaction.
            if (isCancelled()) {
                throw new StarRocksException("Statement has been cancelled");
            }
            List<ScanNode> scanNodes = execPlan.getScanNodes();

            boolean needQuery = false;
            for (ScanNode scanNode : scanNodes) {
                if (scanNode instanceof OlapScanNode) {
                    estimateScanRows += ((OlapScanNode) scanNode).getActualRows();
                    needQuery = true;
                }
                if (scanNode instanceof FileScanNode) {
                    estimateFileNum += ((FileScanNode) scanNode).getFileNum();
                    estimateScanFileSize += ((FileScanNode) scanNode).getFileTotalSize();
                    needQuery = true;
                }
            }

            if (needQuery) {
                coord.setLoadJobType(TLoadJobType.INSERT_QUERY);
            } else {
                estimateScanRows = execPlan.getFragments().get(0).getPlanRoot().getCardinality();
                coord.setLoadJobType(TLoadJobType.INSERT_VALUES);
            }

            context.setStatisticsJob(AnalyzerUtils.isStatisticsJob(context, parsedStmt));
            InsertLoadJob loadJob = null;
            // A system table has no StarRocks transaction either, but its writes (UPDATE of be_configs) still
            // register a load job to keep their status and failures in SHOW LOAD.
            if (!targetTable.getWriteTraits().contains(TableWriteTrait.NO_LOAD_TRANSACTION)
                    || targetTable instanceof SystemTable) {
                InsertLoadTxnCallback insertLoadTxnCallback =
                        InsertLoadTxnCallbackFactory.of(context, database.getId(), targetTable);
                // insert, update and delete job
                loadJob = context.getGlobalStateMgr().getLoadMgr().registerInsertLoadJob(
                        label,
                        database.getFullName(),
                        targetTable.getId(),
                        transactionId,
                        DebugUtil.printId(context.getExecutionId()),
                        context.getQualifiedUser(),
                        EtlJobType.INSERT,
                        createTime,
                        new LoadMgr.EstimateStats(estimateScanRows, estimateFileNum, estimateScanFileSize),
                        getExecTimeout(),
                        context.getCurrentWarehouseId(),
                        coord,
                        insertLoadTxnCallback);
                loadJob.setJobProperties(stmt.getProperties());
                jobId = loadJob.getId();
                if (txnState != null) {
                    txnState.addCallbackId(jobId);
                }
            }

            coord.setLoadJobId(jobId);
            trackingSql = "select tracking_log from information_schema.load_tracking_logs where job_id=" + jobId;
            QeProcessorImpl.QueryInfo queryInfo =
                    new QeProcessorImpl.QueryInfo(context, getRedactedOriginStmtInString(), coord);
            QeProcessorImpl.INSTANCE.registerQuery(context.getExecutionId(), queryInfo);
            if (isSchedulerExplain) {
                coord.execWithoutDeploy();
                handleExplainStmt(coord.getSchedulerExplain());
                return;
            }

            if (targetTable instanceof TableFunctionTable) {
                fileNamePrefixClaimed = ((TableFunctionTable) targetTable).claimFileNamePrefix();
            }
            coord.exec();
            coord.setTopProfileSupplier(this::buildTopLevelProfile);
            coord.setExecPlan(execPlan);

            int timeout = getExecTimeout();
            long jobDeadLineMs = System.currentTimeMillis() + timeout * 1000;
            coord.join(timeout);
            if (!coord.isDone()) {
                /*
                 * In this case, There are two factors that lead query cancelled:
                 * 1: TIMEOUT
                 * 2: BE EXCEPTION
                 * So we should distinguish these two factors.
                 */
                if (!coord.checkBackendState()) {
                    // When enable_collect_query_detail_info is set to true, the plan will be recorded in the query detail,
                    // and hence there is no need to log it here.
                    if (Config.log_plan_cancelled_by_crash_be && context.getQueryDetail() == null) {
                        LOG.warn("Query cancelled by crash of backends [QueryId={}] [SQL={}] [Plan={}]",
                                DebugUtil.printId(context.getExecutionId()),
                                LogUtil.redactSqlForLog(getOriginStmtInString(), parsedStmt),
                                execPlan.getExplainStringForLog(TExplainLevel.COSTS));
                    }

                    coord.cancel(ErrorCode.ERR_QUERY_CANCELLED_BY_CRASH.formatErrorMsg());
                    ErrorReport.reportNoAliveBackendException(ErrorCode.ERR_QUERY_CANCELLED_BY_CRASH);
                } else {
                    coord.cancel(ErrorCode.ERR_TIMEOUT.formatErrorMsg(getExecType(), timeout, ""));
                    if (coord.isThriftServerHighLoad()) {
                        ErrorReport.reportTimeoutException(ErrorCode.ERR_TIMEOUT, getExecType(), timeout,
                                "Please check the thrift-server-pool metrics, " +
                                        "if the pool size reaches thrift_server_max_worker_threads(default is 4096), " +
                                        "you can set the config to a higher value in fe.conf, " +
                                        "or set parallel_fragment_exec_instance_num to a lower value in session variable");
                    } else {
                        ErrorReport.reportTimeoutException(ErrorCode.ERR_TIMEOUT, getExecType(), timeout,
                                String.format("please increase the '%s' session variable or the '%s' property for " +
                                                "insert statement and retry",
                                        SessionVariable.INSERT_TIMEOUT, LoadStmt.TIMEOUT_PROPERTY));
                    }
                }
            }

            if (!coord.getExecStatus().ok()) {
                String errMsg = coord.getExecStatus().getErrorMsg();
                if (errMsg.length() == 0) {
                    errMsg = coord.getExecStatus().getErrorCodeString();
                }
                LOG.warn("insert failed: {}", errMsg);
                ErrorReport.reportDdlException("%s", ErrorCode.ERR_FAILED_WHEN_INSERT, errMsg);
            }
            LOG.debug("delta files is {}", coord.getDeltaUrls());

            if (coord.getLoadCounters().get(LoadEtlTask.DPP_NORMAL_ALL) != null) {
                loadedRows = Long.parseLong(coord.getLoadCounters().get(LoadEtlTask.DPP_NORMAL_ALL));
            }
            if (coord.getLoadCounters().get(LoadEtlTask.DPP_ABNORMAL_ALL) != null) {
                filteredRows = Long.parseLong(coord.getLoadCounters().get(LoadEtlTask.DPP_ABNORMAL_ALL));
            }

            if (coord.getLoadCounters().get(LoadJob.LOADED_BYTES) != null) {
                loadedBytes = Long.parseLong(coord.getLoadCounters().get(LoadJob.LOADED_BYTES));
            }

            if (loadJob != null) {
                loadJob.updateLoadingStatus(coord.getLoadCounters());
            }

            // insert will fail if 'filtered rows / total rows' exceeds max_filter_ratio
            // for native table and external catalog table(without insert load job)
            if (filteredRows > (filteredRows + loadedRows) * getMaxFilterRatio(stmt)) {
                if (targetTable instanceof ExternalOlapTable) {
                    ExternalOlapTable externalTable = (ExternalOlapTable) targetTable;
                    RemoteTransactionMgr.abortRemoteTransaction(externalTable.getSourceTableDbId(), transactionId,
                            externalTable.getSourceTableHost(), externalTable.getSourceTablePort(),
                            TransactionCommitFailedException.FILTER_DATA_ERR + ", tracking sql = " + trackingSql,
                            coord == null ? Collections.emptyList() : coord.getCommitInfos(),
                            coord == null ? Collections.emptyList() : coord.getFailInfos());
                } else if (targetTable.isPaimonTable()) {
                    try {
                        abortPaimonSink(catalogName, dbName, tableName);
                    } catch (Exception abortException) {
                        // Retain the quality failure as the user-visible error if cleanup cannot be proven safe.
                        LOG.warn("Cannot abort filtered Paimon operation", abortException);
                    }
                } else if (targetTable.isExternalTableWithFileSystem()) {
                    try {
                        abortExternalSink(targetTable, catalogName, dbName, tableName);
                    } catch (Exception abortException) {
                        // Keep the quality failure as the user-visible error
                        LOG.warn("Cannot clean up the files of a filtered write", abortException);
                    }
                } else if (targetTable.getWriteTraits().contains(TableWriteTrait.NO_LOAD_TRANSACTION)) {
                    // schema table does not need txn
                } else {
                    transactionMgr.abortTransaction(database.getId(), transactionId,
                            TransactionCommitFailedException.FILTER_DATA_ERR + ", tracking sql = " + trackingSql,
                            Coordinator.getCommitInfos(coord), Coordinator.getFailInfos(coord), null);
                }
                context.getState().setError(
                        TransactionCommitFailedException.FILTER_DATA_ERR + ", txn_id = " + transactionId +
                                ", tracking sql = " + trackingSql);
                insertError = true;

                return;
            }
            // An Iceberg rewrite writes no row when every row of its files is deleted; it still has to commit
            // to drop those files.
            if (loadedRows == 0 && filteredRows == 0 && !targetTable.isPaimonTable()
                    && !(stmt instanceof IcebergRewriteStmt)
                    && (stmt instanceof DeleteStmt || stmt instanceof InsertStmt
                    || stmt instanceof UpdateStmt || stmt instanceof MergeIntoStmt)) {
                // when the target table is not ExternalOlapTable or OlapTable
                // if there is no data to load, the result of the insert statement is success
                // otherwise, the result of the insert statement is failed
                GlobalTransactionMgr mgr = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr();
                if (!(targetTable instanceof ExternalOlapTable || targetTable instanceof OlapTable)) {
                    if (!targetTable.getWriteTraits().contains(TableWriteTrait.NO_LOAD_TRANSACTION)) {
                        // schema table and iceberg table does not need txn
                        mgr.abortTransaction(database.getId(), transactionId, ERR_NO_ROWS_IMPORTED.formatErrorMsg(),
                                Coordinator.getCommitInfos(coord), Coordinator.getFailInfos(coord), null);
                    }
                    context.getState().setOk();
                    insertError = true;
                    return;
                }
            }

            if (targetTable instanceof ExternalOlapTable) {
                ExternalOlapTable externalTable = (ExternalOlapTable) targetTable;
                if (RemoteTransactionMgr.commitRemoteTransaction(
                        externalTable.getSourceTableDbId(), transactionId,
                        externalTable.getSourceTableHost(),
                        externalTable.getSourceTablePort(),
                        coord.getCommitInfos())) {
                    txnStatus = TransactionStatus.VISIBLE;
                    MetricRepo.COUNTER_LOAD_FINISHED.increase(1L);
                } else {
                    txnStatus = TransactionStatus.COMMITTED;
                }
            } else if (targetTable instanceof SystemTable) {
                // schema table does not need txn
                txnStatus = TransactionStatus.VISIBLE;
            } else if (targetTable.isIcebergTable()) {
                List<TSinkCommitInfo> commitInfos = coord.getSinkCommitInfos();
                // A failed Iceberg commit can leave the outcome unknown, and the connector cleans up the files
                // of a commit it knows failed
                externalSinkAbortable = false;

                DataSink dataSink = execPlan.getFragments().get(0).getSink();
                if (dataSink instanceof IcebergRowDeltaSink rowDeltaSink) {
                    // This is an UPDATE/MERGE operation, use IcebergRowDeltaSink.
                    // NOTE: the row-delta commit path in MetadataMgr.finishSink (mixing new DATA files
                    // with POSITION_DELETES into a single Iceberg RowDelta) is added in a follow-up PR;
                    // this PR only wires the FE planner / executor entry points.
                    IcebergMetadata.IcebergSinkExtra extra = rowDeltaSink.getSinkExtraInfo();
                    context.getGlobalStateMgr().getMetadataMgr().finishSink(
                            catalogName, dbName, tableName, commitInfos, rowDeltaSink.getTargetBranch(), extra, context);
                } else if (dataSink instanceof IcebergDeleteSink deleteSink) {
                    // This is a DELETE operation, use IcebergDeleteSink
                    IcebergMetadata.IcebergSinkExtra extra = deleteSink.getSinkExtraInfo();
                    context.getGlobalStateMgr().getMetadataMgr().finishSink(
                            catalogName, dbName, tableName, commitInfos, deleteSink.getTargetBranch(), extra, context);
                } else if (dataSink instanceof IcebergTableSink) {
                    // This is an INSERT/OVERWRITE operation, use IcebergTableSink
                    IcebergTableSink sink = (IcebergTableSink) dataSink;
                    if (stmt instanceof InsertStmt && ((InsertStmt) stmt).isOverwrite()) {
                        for (TSinkCommitInfo commitInfo : commitInfos) {
                            commitInfo.setIs_overwrite(true);
                        }
                    }

                    IcebergMetadata.IcebergSinkExtra extra = null;
                    extra = fillRewriteFiles(stmt, execPlan, commitInfos, extra);
                    if (context.getSkipFinishSink()) {
                        context.getFinishSinkHandler()
                                .finish(catalogName, dbName, tableName, commitInfos, sink.getTargetBranch(), (Object) extra);
                    } else {
                        context.getGlobalStateMgr().getMetadataMgr().finishSink(
                                catalogName, dbName, tableName, commitInfos, sink.getTargetBranch(), (Object) extra, context);
                    }
                } else {
                    throw new RuntimeException("Unsupported sink type for Iceberg table: " + dataSink.getClass().getName());
                }
                txnStatus = TransactionStatus.VISIBLE;
                label = "FAKE_ICEBERG_SINK_LABEL";
            } else if (targetTable.isPaimonTable()) {
                if (isCancelled() || context.isStatementCancelled()) {
                    throw new StarRocksConnectorException("Paimon operation was cancelled before publication");
                }
                paimonOperation.setLoadedRows(loadedRows);
                // Validate even empty writes; the connector confirms an empty append as a no-op.
                context.getGlobalStateMgr().getMetadataMgr().finishSink(catalogName, dbName, tableName,
                        coord.getSinkCommitInfos(), null, paimonOperation, context);
                if (paimonOperation.getPublicationState() != PaimonSinkExtra.PublicationState.COMMITTED) {
                    throw new StarRocksConnectorException("Paimon publication was not confirmed");
                }
                txnStatus = TransactionStatus.VISIBLE;
                label = paimonOperation.getOperationId();
                MetricRepo.COUNTER_LOAD_FINISHED.increase(1L);
            } else if (targetTable.isHiveTable()) {
                List<TSinkCommitInfo> commitInfos = coord.getSinkCommitInfos();
                HiveTableSink hiveTableSink = (HiveTableSink) execPlan.getFragments().get(0).getSink();
                String stagingDir = hiveTableSink.getStagingDir();
                if (stmt instanceof InsertStmt) {
                    InsertStmt insertStmt = (InsertStmt) stmt;
                    for (TSinkCommitInfo commitInfo : commitInfos) {
                        commitInfo.setStaging_dir(stagingDir);
                        if (insertStmt.isOverwrite()) {
                            commitInfo.setIs_overwrite(true);
                        }
                    }
                }
                context.getGlobalStateMgr().getMetadataMgr()
                        .finishSink(catalogName, dbName, tableName, commitInfos, null);
                // The Hive committer rolls back a commit that fails; once it returns, the files are published
                externalSinkAbortable = false;
                txnStatus = TransactionStatus.VISIBLE;
                label = "FAKE_HIVE_SINK_LABEL";
            } else if (targetTable.isTableFunctionTable()) {
                txnStatus = TransactionStatus.VISIBLE;
                label = "FAKE_TABLE_FUNCTION_TABLE_SINK_LABEL";
            } else if (targetTable.isBlackHoleTable()) {
                txnStatus = TransactionStatus.VISIBLE;
                label = "FAKE_BLACKHOLE_TABLE_SINK_LABEL";
            } else if (isExplainAnalyze) {
                transactionMgr.abortTransaction(database.getId(), transactionId, "Explain Analyze",
                        Coordinator.getCommitInfos(coord), Coordinator.getFailInfos(coord), null);
                txnStatus = TransactionStatus.ABORTED;
            } else {
                InsertTxnCommitAttachment attachment = null;
                if (stmt instanceof InsertStmt) {
                    InsertStmt insertStmt = (InsertStmt) stmt;
                    if (insertStmt.isVersionOverwrite()) {
                        Map<Long, Long> partitionVersionMap = Maps.newHashMap();
                        Map<PlanNodeId, ScanNode> scanNodeMap = execPlan.getFragments().get(0).collectScanNodes();
                        for (Map.Entry<PlanNodeId, ScanNode> entry : scanNodeMap.entrySet()) {
                            if (entry.getValue() instanceof OlapScanNode) {
                                OlapScanNode olapScanNode = (OlapScanNode) entry.getValue();
                                partitionVersionMap.putAll(olapScanNode.getScanPartitionVersions());
                            }
                        }
                        Preconditions.checkState(partitionVersionMap.size() <= 1);
                        if (partitionVersionMap.size() == 1) {
                            attachment = new InsertTxnCommitAttachment(
                                    loadedRows, partitionVersionMap.values().iterator().next());
                        } else if (partitionVersionMap.size() == 0) {
                            attachment = new InsertTxnCommitAttachment(loadedRows);
                        }
                        LOG.debug("insert overwrite txn {} with partition version map {}", transactionId,
                                partitionVersionMap);
                    } else {
                        attachment = new InsertTxnCommitAttachment(loadedRows);
                    }
                    if (insertStmt.isShadowRewrite()) {
                        attachment.setShadowRewriteWatershedTxnId(insertStmt.getShadowRewriteWatershedTxnId());
                        attachment.setShadowRewriteAlterVersion(insertStmt.getShadowRewriteAlterVersion());
                    }
                    if (execPlan != null && execPlan.isPlainInsertOnEmptyPartitions()) {
                        attachment.setRequireEmptyPartitions(true);
                    }
                } else {
                    attachment = new InsertTxnCommitAttachment(loadedRows);
                }
                List<TabletCommitInfo> commitInfos = TabletCommitInfo.fromThrift(coord.getCommitInfos());
                List<TabletFailInfo> failInfos = TabletFailInfo.fromThrift(coord.getFailInfos());
                long remainingMs = jobDeadLineMs - System.currentTimeMillis();
                VisibleStateWaiter visibleWaiter = context.isOptimizeRewrite()
                        ? transactionMgr.retryCommitOnRateLimitExceeded(database, transactionId, commitInfos, failInfos,
                                attachment, remainingMs, this::isCancelled)
                        : transactionMgr.retryCommitOnRateLimitExceeded(database, transactionId, commitInfos, failInfos,
                                attachment, remainingMs);

                // A shadow rewrite runs on the alter scheduler thread that runs every other alter job of its kind,
                // and its job checks a committed rewrite again on later ticks. Waiting until the INSERT deadline
                // would stop all of those jobs for as long as this publish cannot finish.
                boolean isShadowRewrite = stmt instanceof InsertStmt && ((InsertStmt) stmt).isShadowRewrite();
                long publishWaitMs = Config.enable_sync_publish && !isShadowRewrite
                        ? jobDeadLineMs - System.currentTimeMillis()
                        : context.getSessionVariable().getTransactionVisibleWaitTimeout() * 1000;

                txnStatus = TransactionStatus.COMMITTED;
                final long waitInterval = 300;
                boolean stopPublishWaitForLeaderTransfer = false;
                while (publishWaitMs > 0) {
                    if (shouldStopPublishWaitAfterCommit()) {
                        stopPublishWaitForLeaderTransfer = true;
                        break;
                    }

                    long currentWaitMs = Math.min(publishWaitMs, waitInterval);
                    if (visibleWaiter.await(currentWaitMs, TimeUnit.MILLISECONDS)) {
                        txnStatus = TransactionStatus.VISIBLE;
                        MetricRepo.COUNTER_LOAD_FINISHED.increase(1L);
                        // collect table-level metrics
                        TableMetricsEntity entity =
                                TableMetricsRegistry.getInstance().getMetricsEntity(targetTable.getId());
                        entity.counterInsertLoadFinishedTotal.increase(1L);
                        entity.counterInsertLoadRowsTotal.increase(loadedRows);
                        entity.counterInsertLoadBytesTotal.increase(loadedBytes);
                        break;
                    } else {
                        publishWaitMs -= currentWaitMs;
                    }
                }
                if (stopPublishWaitForLeaderTransfer) {
                    LOG.warn("txn {} committed, but stop waiting for publish because this FE is leaving leader role. "
                            + "feType={}, admissionOpen={}, demoting={}",
                            transactionId, context.getGlobalStateMgr().getFeType(),
                            context.getGlobalStateMgr().isLeaderWorkAdmissionOpen(),
                            context.getGlobalStateMgr().isLeaderDemoting());
                }
            }
        } catch (Throwable t) {
            // if any throwable being thrown during insert operation, first we should abort this txn
            String failedSql = getRedactedOriginStmtInString();
            LOG.warn("failed to handle stmt [{}] label: {}", LogUtil.desensitizeSql(failedSql, parsedStmt), label,
                    LogUtil.desensitize(t));
            String errMsg = t.getMessage();
            if (errMsg == null) {
                errMsg = "A problem occurred while executing the [ " + failedSql + "] statement with label:" + label;
            }

            try {
                if (targetTable instanceof ExternalOlapTable) {
                    ExternalOlapTable externalTable = (ExternalOlapTable) targetTable;
                    RemoteTransactionMgr.abortRemoteTransaction(
                            externalTable.getSourceTableDbId(), transactionId,
                            externalTable.getSourceTableHost(),
                            externalTable.getSourceTablePort(),
                            errMsg,
                            coord == null ? Collections.emptyList() : coord.getCommitInfos(),
                            coord == null ? Collections.emptyList() : coord.getFailInfos());
                } else if (targetTable.isPaimonTable()) {
                    abortPaimonSink(catalogName, dbName, tableName);
                } else if (targetTable.isExternalTableWithFileSystem()) {
                    if (externalSinkAbortable) {
                        abortExternalSink(targetTable, catalogName, dbName, tableName);
                    }
                    recordExternalSinkFailure(targetTable, dmlType, t);
                } else if (targetTable.isTableFunctionTable() || targetTable.isBlackHoleTable()) {
                    // INSERT INTO FILES(...) (table function) and black hole tables begin no FE txn
                    // (see the transaction-begin skip and the commit path), so there is nothing to
                    // abort here. `database` is null for a table function table, so calling
                    // abortTransaction(database.getId(), ...) would throw an NPE.
                } else {
                    transactionMgr.abortTransaction(database.getId(), transactionId, errMsg,
                            Coordinator.getCommitInfos(coord), Coordinator.getFailInfos(coord), null);
                }
            } catch (Exception abortTxnException) {
                // just print a log if abort txn failed. This failure do not need to pass to user.
                // user only concern abort how txn failed.
                LOG.warn("errors when abort txn", abortTxnException);
            }

            // if not using old load usage pattern, error will be returned directly to user
            StringBuilder sb = new StringBuilder(errMsg);
            if (coord != null && !Strings.isNullOrEmpty(coord.getTrackingUrl())) {
                sb.append(". tracking sql: ").append(trackingSql);
            }
            context.getState().setError(sb.toString());

            // cancel insert load job
            try {
                if (jobId != -1) {
                    Preconditions.checkNotNull(coord);
                    context.getGlobalStateMgr().getLoadMgr()
                            .recordFinishedOrCancelledLoadJob(jobId, EtlJobType.INSERT,
                                    "Cancelled, msg: " + t.getMessage(), coord.getTrackingUrl());
                    jobId = -1;
                }
            } catch (Exception abortTxnException) {
                LOG.warn("errors when cancel insert load job {}", jobId);
            }
            throw new StarRocksException(t.getMessage(), t);
        } finally {
            if (fileNamePrefixClaimed) {
                // before unregisterQuery: the final reports of the writers it waits for go through the registry
                releaseFileNamePrefixOnceWritersStop((TableFunctionTable) targetTable);
            }
            QeProcessorImpl.INSTANCE.unregisterQuery(context.getExecutionId());
            if (insertError) {
                try {
                    if (jobId != -1) {
                        context.getGlobalStateMgr().getLoadMgr()
                                .recordFinishedOrCancelledLoadJob(jobId, EtlJobType.INSERT,
                                        "Cancelled", coord.getTrackingUrl());
                        jobId = -1;
                    }
                } catch (Exception abortTxnException) {
                    LOG.warn("errors when cancel insert load job {}", jobId);
                }
            } else if (txnState != null) {
                // Re-fetch txnState after commit because the COW pattern in DatabaseTransactionMgr
                // replaces the in-memory state with a deep copy, making the original reference stale.
                TransactionState freshTxnState = transactionMgr.getTransactionState(
                        database.getId(), transactionId);
                if (freshTxnState != null) {
                    txnState = freshTxnState;
                }
                GlobalStateMgr.getCurrentState().getOperationListenerBus()
                        .onDMLStmtJobTransactionFinish(txnState, database, targetTable, dmlType);
            }
        }

        String errMsg = "";
        if (txnStatus.equals(TransactionStatus.COMMITTED)) {
            if (shouldStopPublishWaitAfterCommit()) {
                errMsg = "Publish pending because leader transfer started after transaction commit";
            } else {
                String timeoutInfo = transactionMgr.getTxnPublishTimeoutDebugInfo(database.getId(), transactionId);
                LOG.warn("txn {} publish timeout {}", transactionId, timeoutInfo);
                if (timeoutInfo.length() > 240) {
                    timeoutInfo = timeoutInfo.substring(0, 240) + "...";
                }
                errMsg = "Publish timeout " + timeoutInfo;
            }
        }
        try {
            if (jobId != -1) {
                context.getGlobalStateMgr().getLoadMgr().recordFinishedOrCancelledLoadJob(jobId,
                        EtlJobType.INSERT,
                        "",
                        coord.getTrackingUrl());
            }
        } catch (Exception e) {
            LOG.warn("Record info of insert load with error {}", e.getMessage(), e);
            errMsg = "Record info of insert load with error " + e.getMessage();
        }

        StringBuilder sb = new StringBuilder();
        if (!label.startsWith("FAKE")) {
            sb.append("{'label':'").append(label).append("', 'status':'").append(txnStatus.name());
            sb.append("', 'txnId':'").append(transactionId).append("'");
            if (!Strings.isNullOrEmpty(errMsg)) {
                sb.append(", 'err':'").append(errMsg).append("'");
            }
            sb.append("}");
        }

        if (filteredRows > 0) {
            // Surface the silently filtered / NULL-substituted rows as a session warning so the
            // client can read the detail back via SHOW WARNINGS (the OK packet already reports the
            // count).
            context.addWarning(QueryWarning.filteredRowsWarning(filteredRows, coord.getTrackingUrl()));
        }
        // filterRows may be overflow when to convert it into int, use `saturatedCast` to avoid overflow
        context.getState().setOk(loadedRows, Ints.saturatedCast(filteredRows), sb.toString());
    }

    /**
     * The files of an unload with file_name_prefix carry no query id, and a cancelled sink deletes the files it
     * committed by name. A failed, timed-out or killed unload has only asked its backends to stop, so its claim on
     * the path and prefix is held until every writer has stopped: an unload started right after it would otherwise
     * write files that these writers still replace or delete. After a successful unload the writers have stopped
     * already and nothing is waited for. The wait is bounded so that the statement returns even when a backend
     * cannot be reached; the claim is released then although such a writer may still run.
     */
    private void releaseFileNamePrefixOnceWritersStop(TableFunctionTable table) {
        try {
            if (coord != null && !coord.waitForTableFunctionTableSinksToStop(FILE_NAME_PREFIX_RELEASE_WAIT_MS)) {
                LOG.warn("release file_name_prefix \"{}\" under \"{}\" of query {} while some writers have not " +
                                "reported that they stopped after {}ms", table.getFileNamePrefix(), table.getPath(),
                        DebugUtil.printId(context.getExecutionId()), FILE_NAME_PREFIX_RELEASE_WAIT_MS);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            LOG.warn("release file_name_prefix \"{}\" under \"{}\" of query {} without waiting for its writers: " +
                            "interrupted", table.getFileNamePrefix(), table.getPath(),
                    DebugUtil.printId(context.getExecutionId()));
        } finally {
            table.releaseFileNamePrefix();
        }
    }

    // Deletes the files this statement wrote. Only before the sink is committed: the table references them after.
    private void abortExternalSink(Table targetTable, String catalogName, String dbName, String tableName) {
        GlobalStateMgr.getCurrentState().getMetadataMgr().abortSink(catalogName, targetTable, dbName, tableName,
                coord == null ? Collections.emptyList() : coord.getSinkCommitInfos());
    }

    private void abortPaimonSink(String catalogName, String dbName, String tableName) {
        // Publication may already be durable. Never abort files on an unknown outcome, even when the
        // client saw cancellation/failure. The contextual connector repeats this guard under its lock.
        if (paimonOperation != null && paimonOperation.canAbort()) {
            context.getGlobalStateMgr().getMetadataMgr().abortSink(catalogName, dbName, tableName,
                    coord == null ? Collections.emptyList() : coord.getSinkCommitInfos(), paimonOperation, context);
        }
    }

    private boolean shouldStopPublishWaitAfterCommit() {
        if (context == null || context.getGlobalStateMgr() == null) {
            return false;
        }
        GlobalStateMgr globalStateMgr = context.getGlobalStateMgr();
        return globalStateMgr.shouldStopPublishWaitAfterCommit();
    }

    private void recordExternalSinkFailure(Table targetTable, DmlType dmlType, Throwable t) {
        String connectorType = null;
        if (targetTable.isIcebergTable()) {
            connectorType = ConnectorMetricsMgr.CONNECTOR_ICEBERG;
        } else if (targetTable.isHiveTable()) {
            connectorType = ConnectorMetricsMgr.CONNECTOR_HIVE;
        }
        if (connectorType == null) {
            return;
        }

        if (dmlType == DmlType.UPDATE) {
            ConnectorMetricsMgr.increaseUpdateTotalFail(connectorType, t);
        } else if (dmlType == DmlType.DELETE) {
            ConnectorMetricsMgr.increaseDeleteTotalFail(connectorType, t, "position");
        } else if (dmlType == DmlType.MERGE_INTO) {
            ConnectorMetricsMgr.increaseIcebergMergeTotalFail(t);
        } else {
            String writeType = dmlType == DmlType.INSERT_OVERWRITE ? "overwrite" : "insert";
            ConnectorMetricsMgr.increaseWriteTotalFail(connectorType, t, writeType);
        }
    }

    private void handlePlanAdvisorStmt() throws IOException {
        ShowResultSet resultSet = PlanAdvisorExecutor.execute(parsedStmt, context);
        if (resultSet != null) {
            sendShowResult(resultSet);
        }
    }

    public String getOriginStmtInString() {
        if (originStmt == null) {
            return "";
        }
        return originStmt.originStmt;
    }

    @VisibleForTesting
    String getRedactedOriginStmtInString() {
        if (redactedOriginStmt == null) {
            redactedOriginStmt = SqlCredentialRedactor.redact(getOriginStmtInString());
        }
        return redactedOriginStmt;
    }

    public Pair<List<TResultBatch>, Status> executeStmtWithExecPlan(ConnectContext context, ExecPlan plan) {
        List<TResultBatch> sqlResult = Lists.newArrayList();
        // Set when the statement fails before a coordinator exists, e.g. while serializing the descriptor table.
        Status failedBeforeScheduling = null;
        coord = null;
        try {
            UUID uuid = context.getQueryId();
            context.setExecutionId(UUIDUtil.toTUniqueId(uuid));

            coord = getCoordinatorFactory().createQueryScheduler(
                    context, plan.getFragments(), plan.getScanNodes(), plan.getDescTbl().toThrift(), plan);
            // Register with the ConnectContext and SQL so that these coordinator-backed internal queries
            // (e.g. statistics dict/sample/table-stats collection, internal SimpleExecutor and user-variable
            // sub-queries) are visible in "SHOW PROC '/current_queries'" and '/global_current_queries',
            // instead of being filtered out by the sql/context null check in getQueryStatistics().
            QeProcessorImpl.INSTANCE.registerQuery(context.getExecutionId(),
                    new QeProcessorImpl.QueryInfo(context, getRedactedOriginStmtInString(), coord));

            // Cancellation may arrive before this internal query has a coordinator to cancel.
            if (context.isStatementCancelled()) {
                coord.cancel("User cancelled");
                return Pair.create(sqlResult, Status.CANCELLED);
            }
            coord.exec();
            RowBatch batch;
            do {
                batch = coord.getNext();
                if (batch.getStatus() != null && batch.getInternalErrorCode() != null) {
                    processQueryStatisticsFromResult(batch, plan, false);
                    throw new StarRocksException(batch.getInternalErrorCode(), batch.getStatus().getErrorMsg());
                }
                if (batch.getBatch() != null) {
                    sqlResult.add(batch.getBatch());
                }
            } while (!batch.isEos());
            processQueryStatisticsFromResult(batch, plan, false);
        } catch (Exception e) {
            // A global dict collection that finds no dict is an expected outcome, not a failure: the caller
            // turns it into a "not a low cardinality column" decision. Keep it out of the warn log, the same
            // way DefaultCoordinator suppresses it, so it can't drown the real failures on this path.
            if (coord != null && coord.getExecStatus().isSuppressedError()) {
                LOG.debug("Failed to execute executeStmtWithExecPlan: {}", e.getMessage());
            } else {
                LOG.warn("Failed to execute executeStmtWithExecPlan", e);
            }
            if (coord == null) {
                failedBeforeScheduling = Status.internalError(e.getMessage());
            } else if (coord.getExecStatus().ok()) {
                coord.getExecStatus().setInternalErrorStatus(e.getMessage());
            }
        } finally {
            QeProcessorImpl.INSTANCE.unregisterQuery(context.getExecutionId());
            recordExecStatsIntoContext();
            if (coord != null) {
                // Internal queries bypass execute() and publish no query-finished event; release scans here.
                coord.clearExternalResources();
            } else {
                PlanFragmentBuilder.releaseScanResources(plan);
            }
        }
        return Pair.create(sqlResult, failedBeforeScheduling != null ? failedBeforeScheduling : coord.getExecStatus());
    }

    public List<ByteBuffer> getProxyResultBuffer() {
        return proxyResultBuffer;
    }

    // scenes can execute in FE should meet all these requirements:
    // 1. enable_constant_execute_in_fe = true
    // 2. is mysql text protocol
    // 3. all values are constantOperator
    private boolean canExecuteInFe(ConnectContext context, OptExpression optExpression) {
        if (!context.getSessionVariable().isEnableConstantExecuteInFE()) {
            return false;
        }

        if (context instanceof HttpConnectContext || context.getCommand() == MysqlCommand.COM_STMT_EXECUTE) {
            return false;
        }

        if (optExpression.getOp() instanceof PhysicalValuesOperator) {
            PhysicalValuesOperator valuesOperator = (PhysicalValuesOperator) optExpression.getOp();
            boolean isAllConstants = true;
            if (valuesOperator.getProjection() != null) {
                isAllConstants = valuesOperator.getProjection().getColumnRefMap().values().stream()
                        .allMatch(ScalarOperator::isConstantRef);
            } else if (CollectionUtils.isNotEmpty(valuesOperator.getRows())) {
                isAllConstants = valuesOperator.getRows().stream().allMatch(row ->
                        row.stream().allMatch(ScalarOperator::isConstantRef));
            }

            return isAllConstants;
        }
        return false;
    }

    public void executeStmtWithResultQueue(ConnectContext context, ExecPlan plan, Queue<TResultBatch> sqlResult) {
        executeStmtWithResultConsumer(context, plan, sqlResult::add);
    }

    public void executeStmtWithResultConsumer(ConnectContext context, ExecPlan plan,
                                              java.util.function.Consumer<TResultBatch> consumer) {
        coord = null;
        try {
            SimpleExecutor.checkInternalQueryState(context);
            UUID uuid = context.getQueryId();
            context.setExecutionId(UUIDUtil.toTUniqueId(uuid));
            coord = getCoordinatorFactory().createQueryScheduler(
                    context, plan.getFragments(), plan.getScanNodes(), plan.getDescTbl().toThrift(), plan);
            // Register with the ConnectContext and SQL so this coordinator-backed metadata collection query
            // is visible in "SHOW PROC '/current_queries'" and '/global_current_queries', instead of being
            // filtered out by the sql/context null check in getQueryStatistics().
            QeProcessorImpl.INSTANCE.registerQuery(context.getExecutionId(),
                    new QeProcessorImpl.QueryInfo(context, getRedactedOriginStmtInString(), coord));

            coord.setTimeoutSecond(SimpleExecutor.checkInternalQueryState(context));
            coord.exec();
            RowBatch batch;
            do {
                batch = coord.getNext();
                if (batch.getStatus() != null && batch.getInternalErrorCode() != null) {
                    processQueryStatisticsFromResult(batch, plan, false);
                    throw new StarRocksException(batch.getInternalErrorCode(), batch.getStatus().getErrorMsg());
                }

                if (batch.getBatch() != null) {
                    consumer.accept(batch.getBatch());
                }
            } while (!batch.isEos());
            context.getState().setEof();
            processQueryStatisticsFromResult(batch, plan, false);
        } catch (Exception e) {
            LOG.error("Failed to execute metadata collection job", e);
            if (coord == null || coord.getExecStatus().ok()) {
                context.getState().setError(e.getMessage());
            }
            if (coord != null) {
                coord.cancel("Metadata collection failed: " + e.getMessage());
                coord.getExecStatus().setInternalErrorStatus(e.getMessage());
            }
        } finally {
            try {
                if (coord != null) {
                    coord.onReleaseSlots();
                }
                boolean asyncProfile = context.isProfileEnabled() && tryProcessProfileAsync(plan, 0);
                if (asyncProfile) {
                    QeProcessorImpl.INSTANCE.monitorQuery(context.getExecutionId(), System.currentTimeMillis() +
                            context.getSessionVariable().getProfileTimeout() * 1000L);
                } else {
                    QeProcessorImpl.INSTANCE.unregisterQuery(context.getExecutionId());
                }
                recordExecStatsIntoContext();
            } catch (Exception e) {
                LOG.warn("Failed to unregister query", e);
            }
            if (coord != null) {
                coord.clearExternalResources();
            } else {
                for (ScanNode scanNode : plan.getScanNodes()) {
                    try {
                        scanNode.clear();
                    } catch (Exception e) {
                        LOG.warn("Failed to clear scan resources for {}", scanNode.getClass().getSimpleName(), e);
                    }
                }
            }
        }
    }

    /**
     * Record this sql into the query details, which would be collected by external query history system
     */
    public void addRunningQueryDetail(StatementBase parsedStmt) {
        if (!Config.enable_collect_query_detail_info) {
            return;
        }

        SessionVariable sessionVariableBackup = context.getSessionVariable();
        ComputeResource computeResourceBackup = context.getCurrentComputeResourceNoAcquire();
        boolean restoreComputeResourceForWarehouseHint = shouldRestoreComputeResourceForQueryScopeHint(parsedStmt);
        try {
            processQueryScopeSetVarHint();
        } catch (DdlException e) {
            LOG.warn("Failed to process query scope set variable.", e);
        }

        try {
            String originSql = getQueryDetailSql(parsedStmt);
            String sql = originSql;
            if (Config.enable_sql_desensitize_in_log) {
                sql = AstToSQLBuilder.toDesensitizedSQL(parsedStmt);
            } else if (AuditEncryptionChecker.needEncrypt(parsedStmt)) {
                sql = AstToSQLBuilder.toSQL(parsedStmt, FormatOptions.allEnable()
                                .setColumnSimplifyTableName(false)
                                .setHideCredential(true)
                                .setEnableDigest(false))
                        .orElse("this is a desensitized sql");
            } else if (SqlCredentialRedactor.mayNeedCredentialRedaction(originSql)) {
                sql = SqlCredentialRedactor.redact(originSql);
            }

            boolean isQuery = context.isQueryStmt(parsedStmt);

            QueryDetail queryDetail = new QueryDetail(
                    DebugUtil.printId(context.getQueryId()),
                    isQuery,
                    context.connectionId,
                    context.getMysqlChannel() != null ? context.getMysqlChannel().getRemoteIp() : "System",
                    context.getStartTime(), -1, -1,
                    QueryDetail.QueryMemState.RUNNING,
                    context.getDatabase(),
                    sql,
                    context.getQualifiedUser(),
                    Optional.ofNullable(context.getResourceGroup()).map(TWorkGroup::getName).orElse(""),
                    context.getCurrentWarehouseName(),
                    context.getCurrentCatalog(),
                    context.getCommandStr(),
                    getPreparedStmtId());
            // Set query source from context
            queryDetail.setQuerySource(context.getQuerySource());
            queryDetail.setUserIdentity(context.getCurrentUserIdentity() == null
                    ? null : context.getCurrentUserIdentity().toString());
            queryDetail.setImpersonatedUser(resolveImpersonatedUser());
            context.setQueryDetail(queryDetail);
            // copy queryDetail, cause some properties can be changed in future
            QueryDetailQueue.addQueryDetail(queryDetail.copy());
        } finally {
            context.setSessionVariable(sessionVariableBackup);
            if (restoreComputeResourceForWarehouseHint) {
                context.setCurrentComputeResource(computeResourceBackup);
            }
        }
    }

    private String getQueryDetailSql(StatementBase parsedStmt) {
        String originSql = parsedStmt.getOrigStmt().originStmt;
        if (!context.isMultiStmt()) {
            return originSql;
        }
        return AstToSQLBuilder.toSQLOrDefault(parsedStmt, originSql);
    }

    /*
     * Record this finished sql into the query details, which would be collected by external query history system
     */
    public void addFinishedQueryDetail() {
        if (!Config.enable_collect_query_detail_info) {
            return;
        }
        ConnectContext ctx = context;
        QueryDetail queryDetail = ctx.getQueryDetail();
        if (queryDetail == null || !queryDetail.getQueryId().equals(DebugUtil.printId(ctx.getQueryId()))) {
            return;
        }

        long endTime = System.currentTimeMillis();
        long elapseMs = endTime - ctx.getStartTime();
        long queryFeMemory =
                ConnectProcessor.getThreadAllocatedBytes(Thread.currentThread().getId()) -
                        ctx.getCurrentThreadAllocatedMemory();

        if (ctx.getState().getStateType() == QueryState.MysqlStateType.ERR) {
            queryDetail.setState(QueryDetail.QueryMemState.FAILED);
            // the message can quote literals, like the audit ErrorMessage cleared in AuditEvent
            queryDetail.setErrorMessage(Config.enable_sql_desensitize_in_log ? "" : ctx.getState().getErrorMessage());
        } else {
            queryDetail.setState(QueryDetail.QueryMemState.FINISHED);
        }
        queryDetail.setEndTime(endTime);
        queryDetail.setLatency(elapseMs);
        queryDetail.setQueryFeMemory(queryFeMemory);
        long pendingTime = ctx.getAuditEventBuilder().build().pendingTimeMs;
        pendingTime = pendingTime < 0 ? 0 : pendingTime;
        queryDetail.setPendingTime(pendingTime);
        queryDetail.setNetTime(elapseMs - pendingTime);
        long parseTime = Tracers.getSpecifiedTimer("Parser").map(Timer::getTotalTime).orElse(0L);
        long planTime = Tracers.getSpecifiedTimer("Total").map(Timer::getTotalTime).orElse(0L);
        long prepareTime = Tracers.getSpecifiedTimer("Prepare").map(Timer::getTotalTime).orElse(0L);
        long deployTime = Tracers.getSpecifiedTimer("Deploy").map(Timer::getTotalTime).orElse(0L);
        queryDetail.setNetComputeTime(elapseMs - parseTime - planTime - prepareTime - pendingTime - deployTime);
        queryDetail.setResourceGroupName(ctx.getResourceGroup() != null ? ctx.getResourceGroup().getName() : "");
        // add execution statistics into queryDetail
        queryDetail.setReturnRows(ctx.getReturnRows());
        queryDetail.setDigest(ctx.getAuditEventBuilder().build().digest);
        PQueryStatistics statistics = getQueryStatisticsForAuditLog();
        if (statistics != null) {
            queryDetail.setScanBytes(statistics.scanBytes);
            queryDetail.setScanRows(statistics.scanRows);
            queryDetail.setCpuCostNs(statistics.cpuCostNs == null ? -1 : statistics.cpuCostNs);
            queryDetail.setMemCostBytes(statistics.memCostBytes == null ? -1 : statistics.memCostBytes);
            queryDetail.setSpillBytes(statistics.spillBytes == null ? -1 : statistics.spillBytes);
            queryDetail.calculateCacheMissRatio(statistics.readLocalCnt == null ? 0 : statistics.readLocalCnt,
                    statistics.readRemoteCnt == null ? 0 : statistics.readRemoteCnt);
        }
        queryDetail.setCatalog(ctx.getCurrentCatalog());

        QueryDetailQueue.addQueryDetail(queryDetail);
    }

    protected boolean shouldMarkIdleCheck(StatementBase parsedStmt) {
        boolean isPreQuerySQL = false;
        boolean isInformationQuery = false;
        try {
            isPreQuerySQL = SqlUtils.isPreQuerySQL(parsedStmt);
            isInformationQuery = StatsConstants.INFORMATION_SCHEMA.equalsIgnoreCase(context.currentDb)
                    || SqlUtils.isInformationQuery(parsedStmt);
        } catch (Exception e) {
            LOG.warn("check isPreQuerySQL failed", e);
        }
        return !isInternalStmt
                && !isPreQuerySQL
                && !isInformationQuery
                && !(parsedStmt instanceof ShowStmt)
                && !(parsedStmt instanceof AdminSetConfigStmt);
    }

    private String resolveImpersonatedUser() {
        String qualifiedUser = context.getQualifiedUser();
        String currentUser = context.getCurrentUserIdentity() == null ? null : context.getCurrentUserIdentity().getUser();
        if (currentUser == null || qualifiedUser == null || currentUser.equals(qualifiedUser)) {
            return null;
        }
        return currentUser;
    }

    public double getMaxFilterRatio(DmlStmt dmlStmt) {
        Map<String, String> properties = dmlStmt.getProperties();
        if (properties.containsKey(LoadStmt.MAX_FILTER_RATIO_PROPERTY)) {
            try {
                return Double.parseDouble(properties.get(LoadStmt.MAX_FILTER_RATIO_PROPERTY));
            } catch (NumberFormatException e) {
                // ignore
            }
        }
        return ConnectContext.get().getSessionVariable().getInsertMaxFilterRatio();
    }

    // Run the non-Primary-Key DELETE path and return the resulting QueryState. Encapsulates
    // the dual completion model of DeleteMgr.process(): a normal return (e.g. partition
    // pruning yielded no work) is treated as success; a successful job exits via
    // QueryStateException(OK, "{label,status,txnId}") whose state we keep and onto which
    // we attach the non-PK DELETE notice. Non-OK QueryStateExceptions are propagated as
    // the resulting state with the notice suppressed.
    static QueryState executeNonPrimaryKeyDelete(DeleteStmt stmt, DeleteMgr deleteMgr,
                                                 Supplier<String> redactedStmtSupplier) throws DdlException {
        String okInfo = stmt.getOkInfoMessage();
        try {
            deleteMgr.process(stmt);
            QueryState state = new QueryState();
            if (okInfo != null && !okInfo.isEmpty()) {
                state.setOk(0, 0, okInfo);
            } else {
                state.setOk();
            }
            return state;
        } catch (QueryStateException e) {
            if (e.getQueryState().getStateType() != MysqlStateType.OK) {
                LOG.warn("DELETE statement({}) process failed.", redactedStmtSupplier.get(), e);
            }
            QueryState state = e.getQueryState();
            attachDeleteOkInfo(state, okInfo);
            return state;
        }
    }

    // Append the non-Primary-Key DELETE notice on top of an existing OK QueryState.
    // DeleteMgr signals successful DELETE via QueryStateException(OK, "{label,status,txnId}"),
    // whose state replaces the executor's state in the catch block. To make the notice
    // reach the client, we re-call setOk with the merged info string. No-op when the
    // notice is empty or the state is not OK.
    static void attachDeleteOkInfo(QueryState state, String okInfo) {
        if (okInfo == null || okInfo.isEmpty()) {
            return;
        }
        if (state.getStateType() != MysqlStateType.OK) {
            return;
        }
        String existing = state.getInfoMessage();
        String merged = (existing == null || existing.isEmpty()) ? okInfo : existing + "; " + okInfo;
        state.setOk(state.getAffectedRows(), state.getWarningRows(), merged);
    }
}
