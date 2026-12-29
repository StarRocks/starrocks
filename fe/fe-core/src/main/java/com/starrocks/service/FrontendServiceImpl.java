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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/service/FrontendServiceImpl.java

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

package com.starrocks.service;

import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Multimap;
import com.google.common.collect.Range;
import com.google.common.collect.Sets;
import com.starrocks.alter.AlterJobMgr;
import com.starrocks.alter.AlterJobV2;
import com.starrocks.authentication.AuthChannel;
import com.starrocks.authentication.AuthCredentialKind;
import com.starrocks.authentication.AuthCredentials;
import com.starrocks.authentication.AuthenticationException;
import com.starrocks.authentication.AuthenticationHandler;
import com.starrocks.authentication.AuthenticationMgr;
import com.starrocks.authentication.UserAuthenticationInfo;
import com.starrocks.authentication.UserIdentityUtils;
import com.starrocks.authorization.AccessDeniedException;
import com.starrocks.authorization.PrivilegeType;
import com.starrocks.catalog.BasicTable;
import com.starrocks.catalog.CatalogUtils;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.ExpressionRangePartitionInfo;
import com.starrocks.catalog.FlatJsonConfig;
import com.starrocks.catalog.InternalCatalog;
import com.starrocks.catalog.ListPartitionInfo;
import com.starrocks.catalog.LocalTablet;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.MaterializedIndexMeta;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PartitionAccessTimeMgr;
import com.starrocks.catalog.PartitionInfo;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.RangePartitionInfo;
import com.starrocks.catalog.Replica;
import com.starrocks.catalog.SchemaInfo;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.catalog.Tablet;
import com.starrocks.catalog.TabletInvertedIndex;
import com.starrocks.catalog.TabletMeta;
import com.starrocks.catalog.UserIdentity;
import com.starrocks.catalog.system.information.AnalyzeStatusSystemTable;
import com.starrocks.catalog.system.information.ColumnStatsUsageSystemTable;
import com.starrocks.catalog.system.information.FeThreadsSystemTable;
import com.starrocks.catalog.system.information.LoadsSystemTable;
import com.starrocks.catalog.system.information.MaterializedViewRefreshJobsSystemTable;
import com.starrocks.catalog.system.information.MaterializedViewsSystemTable;
import com.starrocks.catalog.system.information.TablesSystemTable;
import com.starrocks.catalog.system.information.TaskRunsSystemTable;
import com.starrocks.catalog.system.information.TasksSystemTable;
import com.starrocks.catalog.system.information.ViewsSystemTable;
import com.starrocks.catalog.system.sys.GrantsTo;
import com.starrocks.catalog.system.sys.RoleEdges;
import com.starrocks.catalog.system.sys.SysFeLocks;
import com.starrocks.catalog.system.sys.SysFeMemoryUsage;
import com.starrocks.catalog.system.sys.SysObjectDependencies;
import com.starrocks.common.AlreadyExistsException;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.CaseSensibility;
import com.starrocks.common.Config;
import com.starrocks.common.ConfigBase;
import com.starrocks.common.DdlException;
import com.starrocks.common.DuplicatedRequestException;
import com.starrocks.common.FeConstants;
import com.starrocks.common.IdGenerator;
import com.starrocks.common.LabelAlreadyUsedException;
import com.starrocks.common.MaterializedViewExceptions;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.common.PatternMatcher;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.Status;
import com.starrocks.common.ThriftServerContext;
import com.starrocks.common.ThriftServerEventProcessor;
import com.starrocks.common.util.DateUtils;
import com.starrocks.common.util.DebugUtil;
import com.starrocks.common.util.ProfileManager;
import com.starrocks.common.util.Util;
import com.starrocks.common.util.concurrent.lock.AutoCloseableLock;
import com.starrocks.common.util.concurrent.lock.LockTimeoutException;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.connector.statistics.ConnectorTableTriggerAnalyzeMgr;
import com.starrocks.failpoint.FailPoint;
import com.starrocks.failpoint.TriggerPolicy;
import com.starrocks.http.BaseAction;
import com.starrocks.http.rest.MetricsAction;
import com.starrocks.http.rest.TransactionResult;
import com.starrocks.http.rest.WarehouseInfosBuilder;
import com.starrocks.journal.CheckpointException;
import com.starrocks.journal.CheckpointWorker;
import com.starrocks.lake.Utils;
import com.starrocks.lake.compaction.CompactionMgr;
import com.starrocks.leader.CheckpointController;
import com.starrocks.leader.LeaderImpl;
import com.starrocks.load.EtlJobType;
import com.starrocks.load.Load;
import com.starrocks.load.LoadJobRedaction;
import com.starrocks.load.LoadJobVisibility;
import com.starrocks.load.LoadJobVisibility.VisibleTask;
import com.starrocks.load.batchwrite.RequestLoadResult;
import com.starrocks.load.batchwrite.TableId;
import com.starrocks.load.loadv2.LoadJob;
import com.starrocks.load.loadv2.LoadMgr;
import com.starrocks.load.pipe.Pipe;
import com.starrocks.load.pipe.PipeFileRecord;
import com.starrocks.load.pipe.PipeId;
import com.starrocks.load.pipe.PipeManager;
import com.starrocks.load.pipe.filelist.RepoAccessor;
import com.starrocks.load.rejected.RejectedRecordsTable;
import com.starrocks.load.routineload.RoutineLoadJob;
import com.starrocks.load.routineload.RoutineLoadMgr;
import com.starrocks.load.streamload.AbstractStreamLoadTask;
import com.starrocks.load.streamload.StreamLoadInfo;
import com.starrocks.load.streamload.StreamLoadKvParams;
import com.starrocks.load.streamload.StreamLoadMgr;
import com.starrocks.load.streamload.StreamLoadTask;
import com.starrocks.metric.JsonMetricVisitor;
import com.starrocks.metric.MetricRepo;
import com.starrocks.planner.OlapTableSink;
import com.starrocks.planner.SlotDescriptor;
import com.starrocks.planner.SlotId;
import com.starrocks.planner.StreamLoadPlanner;
import com.starrocks.planner.TupleDescriptor;
import com.starrocks.planner.TupleId;
import com.starrocks.planner.expression.ExprToThrift;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.ConnectProcessor;
import com.starrocks.qe.DefaultCoordinator;
import com.starrocks.qe.GlobalVariable;
import com.starrocks.qe.ProxyContextManager;
import com.starrocks.qe.QeProcessorImpl;
import com.starrocks.qe.QueryQueueManager;
import com.starrocks.qe.QueryStatisticsInfo;
import com.starrocks.qe.ScanCredentialsRefresher;
import com.starrocks.qe.scheduler.Coordinator;
import com.starrocks.qe.scheduler.slot.LogicalSlot;
import com.starrocks.qe.scheduler.warehouse.WarehouseQueryQueueMetrics;
import com.starrocks.rpc.ThriftConnectionPool;
import com.starrocks.rpc.ThriftRPCRequestExecutor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.LocalMetastore;
import com.starrocks.server.MetadataMgr;
import com.starrocks.server.NodeMgr;
import com.starrocks.server.TemporaryTableMgr;
import com.starrocks.server.WarehouseManager;
import com.starrocks.service.arrow.flight.sql.ArrowFlightSqlConnectContext;
import com.starrocks.service.arrow.flight.sql.ArrowFlightSqlConnectProcessor;
import com.starrocks.service.arrow.flight.sql.ArrowFlightSqlProxyQueryManager;
import com.starrocks.service.arrow.flight.sql.ArrowFlightSqlResultDescriptor;
import com.starrocks.sql.LoadPlanner;
import com.starrocks.sql.analyzer.AlterTableClauseAnalyzer;
import com.starrocks.sql.analyzer.AnalyzerUtils;
import com.starrocks.sql.analyzer.Authorizer;
import com.starrocks.sql.analyzer.PlannerMetaLocker;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.AddPartitionClause;
import com.starrocks.sql.ast.CancelAlterTableStmt;
import com.starrocks.sql.ast.PartitionDesc;
import com.starrocks.sql.ast.QualifiedName;
import com.starrocks.sql.ast.RangePartitionDesc;
import com.starrocks.sql.ast.SetType;
import com.starrocks.sql.ast.ShowAlterStmt;
import com.starrocks.sql.ast.TableRef;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.ast.pipe.PipeName;
import com.starrocks.sql.common.StarRocksPlannerException;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.staros.StarMgrServer;
import com.starrocks.statistic.StatsConstants;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.Frontend;
import com.starrocks.system.SystemInfoService;
import com.starrocks.thrift.FrontendService;
import com.starrocks.thrift.FrontendServiceVersion;
import com.starrocks.thrift.TAbortRemoteTxnRequest;
import com.starrocks.thrift.TAbortRemoteTxnResponse;
import com.starrocks.thrift.TAllocateAutoIncrementIdParam;
import com.starrocks.thrift.TAllocateAutoIncrementIdResult;
import com.starrocks.thrift.TAnalyzeStatusReq;
import com.starrocks.thrift.TAnalyzeStatusRes;
import com.starrocks.thrift.TAuthInfo;
import com.starrocks.thrift.TAuthenticateParams;
import com.starrocks.thrift.TBatchGetTableSchemaRequest;
import com.starrocks.thrift.TBatchGetTableSchemaResponse;
import com.starrocks.thrift.TBatchGetTabletMetadataRequest;
import com.starrocks.thrift.TBatchGetTabletMetadataResponse;
import com.starrocks.thrift.TBatchReportExecStatusParams;
import com.starrocks.thrift.TBatchReportExecStatusResult;
import com.starrocks.thrift.TBeginRemoteTxnRequest;
import com.starrocks.thrift.TBeginRemoteTxnResponse;
import com.starrocks.thrift.TCloudTabletMeta;
import com.starrocks.thrift.TClusterSnapshotJobsRequest;
import com.starrocks.thrift.TClusterSnapshotJobsResponse;
import com.starrocks.thrift.TClusterSnapshotsRequest;
import com.starrocks.thrift.TClusterSnapshotsResponse;
import com.starrocks.thrift.TColumnDef;
import com.starrocks.thrift.TColumnDesc;
import com.starrocks.thrift.TColumnStatsUsageReq;
import com.starrocks.thrift.TColumnStatsUsageRes;
import com.starrocks.thrift.TCommitRemoteTxnRequest;
import com.starrocks.thrift.TCommitRemoteTxnResponse;
import com.starrocks.thrift.TConnectionInfo;
import com.starrocks.thrift.TCreatePartitionRequest;
import com.starrocks.thrift.TCreatePartitionResult;
import com.starrocks.thrift.TDBPrivDesc;
import com.starrocks.thrift.TDescribeTableParams;
import com.starrocks.thrift.TDescribeTableResult;
import com.starrocks.thrift.TExecPlanFragmentParams;
import com.starrocks.thrift.TExprNode;
import com.starrocks.thrift.TFeLocksReq;
import com.starrocks.thrift.TFeLocksRes;
import com.starrocks.thrift.TFeMemoryReq;
import com.starrocks.thrift.TFeMemoryRes;
import com.starrocks.thrift.TFeMetricsResult;
import com.starrocks.thrift.TFeResult;
import com.starrocks.thrift.TFetchResourceResult;
import com.starrocks.thrift.TFinishCheckpointRequest;
import com.starrocks.thrift.TFinishCheckpointResponse;
import com.starrocks.thrift.TFinishSlotRequirementRequest;
import com.starrocks.thrift.TFinishSlotRequirementResponse;
import com.starrocks.thrift.TFinishTaskRequest;
import com.starrocks.thrift.TGetApplicableRolesRequest;
import com.starrocks.thrift.TGetApplicableRolesResponse;
import com.starrocks.thrift.TGetDBPrivsParams;
import com.starrocks.thrift.TGetDBPrivsResult;
import com.starrocks.thrift.TGetDbsParams;
import com.starrocks.thrift.TGetDbsResult;
import com.starrocks.thrift.TGetDictQueryParamRequest;
import com.starrocks.thrift.TGetDictQueryParamResponse;
import com.starrocks.thrift.TGetFeThreadsRequest;
import com.starrocks.thrift.TGetFeThreadsResponse;
import com.starrocks.thrift.TGetGrantsToRolesOrUserRequest;
import com.starrocks.thrift.TGetGrantsToRolesOrUserResponse;
import com.starrocks.thrift.TGetKeysRequest;
import com.starrocks.thrift.TGetKeysResponse;
import com.starrocks.thrift.TGetKeywordsRequest;
import com.starrocks.thrift.TGetKeywordsResponse;
import com.starrocks.thrift.TGetLoadTxnStatusRequest;
import com.starrocks.thrift.TGetLoadTxnStatusResult;
import com.starrocks.thrift.TGetLoadsParams;
import com.starrocks.thrift.TGetLoadsResult;
import com.starrocks.thrift.TGetPartitionAccessTimesRequest;
import com.starrocks.thrift.TGetPartitionAccessTimesResponse;
import com.starrocks.thrift.TGetPartitionsMetaRequest;
import com.starrocks.thrift.TGetPartitionsMetaResponse;
import com.starrocks.thrift.TGetProfileRequest;
import com.starrocks.thrift.TGetProfileResponse;
import com.starrocks.thrift.TGetQueryStatisticsRequest;
import com.starrocks.thrift.TGetQueryStatisticsResponse;
import com.starrocks.thrift.TGetRoleEdgesRequest;
import com.starrocks.thrift.TGetRoleEdgesResponse;
import com.starrocks.thrift.TGetRoutineLoadJobsResult;
import com.starrocks.thrift.TGetStreamLoadsResult;
import com.starrocks.thrift.TGetTableMetaRequest;
import com.starrocks.thrift.TGetTableMetaResponse;
import com.starrocks.thrift.TGetTablePrivsParams;
import com.starrocks.thrift.TGetTablePrivsResult;
import com.starrocks.thrift.TGetTableSchemaRequest;
import com.starrocks.thrift.TGetTableSchemaResponse;
import com.starrocks.thrift.TGetTablesConfigRequest;
import com.starrocks.thrift.TGetTablesConfigResponse;
import com.starrocks.thrift.TGetTablesInfoRequest;
import com.starrocks.thrift.TGetTablesInfoResponse;
import com.starrocks.thrift.TGetTablesParams;
import com.starrocks.thrift.TGetTablesResult;
import com.starrocks.thrift.TGetTabletMetadataRequest;
import com.starrocks.thrift.TGetTabletMetadataResponse;
import com.starrocks.thrift.TGetTabletScheduleRequest;
import com.starrocks.thrift.TGetTabletScheduleResponse;
import com.starrocks.thrift.TGetTaskInfoResult;
import com.starrocks.thrift.TGetTaskRunInfoResult;
import com.starrocks.thrift.TGetTasksParams;
import com.starrocks.thrift.TGetTemporaryTablesInfoRequest;
import com.starrocks.thrift.TGetTemporaryTablesInfoResponse;
import com.starrocks.thrift.TGetTrackingLoadsResult;
import com.starrocks.thrift.TGetUserPrivsParams;
import com.starrocks.thrift.TGetUserPrivsResult;
import com.starrocks.thrift.TGetWarehouseMetricsRequest;
import com.starrocks.thrift.TGetWarehouseMetricsRespone;
import com.starrocks.thrift.TGetWarehouseQueriesRequest;
import com.starrocks.thrift.TGetWarehouseQueriesResponse;
import com.starrocks.thrift.TGetWarehousesRequest;
import com.starrocks.thrift.TGetWarehousesResponse;
import com.starrocks.thrift.TImmutablePartitionRequest;
import com.starrocks.thrift.TImmutablePartitionResult;
import com.starrocks.thrift.TIsMethodSupportedRequest;
import com.starrocks.thrift.TListConnectionRequest;
import com.starrocks.thrift.TListConnectionResponse;
import com.starrocks.thrift.TListMaterializedViewRefreshJobsResult;
import com.starrocks.thrift.TListMaterializedViewStatusResult;
import com.starrocks.thrift.TListPipeFilesInfo;
import com.starrocks.thrift.TListPipeFilesParams;
import com.starrocks.thrift.TListPipeFilesResult;
import com.starrocks.thrift.TListPipesInfo;
import com.starrocks.thrift.TListPipesParams;
import com.starrocks.thrift.TListPipesResult;
import com.starrocks.thrift.TListRecycleBinCatalogsInfo;
import com.starrocks.thrift.TListRecycleBinCatalogsParams;
import com.starrocks.thrift.TListRecycleBinCatalogsResult;
import com.starrocks.thrift.TListSessionsOptions;
import com.starrocks.thrift.TListSessionsRequest;
import com.starrocks.thrift.TListSessionsResponse;
import com.starrocks.thrift.TListTableStatusResult;
import com.starrocks.thrift.TLoadInfo;
import com.starrocks.thrift.TLoadJobType;
import com.starrocks.thrift.TLoadTxnBeginRequest;
import com.starrocks.thrift.TLoadTxnBeginResult;
import com.starrocks.thrift.TLoadTxnCommitRequest;
import com.starrocks.thrift.TLoadTxnCommitResult;
import com.starrocks.thrift.TLoadTxnRollbackRequest;
import com.starrocks.thrift.TLoadTxnRollbackResult;
import com.starrocks.thrift.TMVMaintenanceTasks;
import com.starrocks.thrift.TMVReportEpochResponse;
import com.starrocks.thrift.TMasterOpRequest;
import com.starrocks.thrift.TMasterOpResult;
import com.starrocks.thrift.TMasterResult;
import com.starrocks.thrift.TMergeCommitRequest;
import com.starrocks.thrift.TMergeCommitResult;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TNodesInfo;
import com.starrocks.thrift.TNotifyForwardDeploymentFinishedRequest;
import com.starrocks.thrift.TNotifyForwardDeploymentFinishedRespone;
import com.starrocks.thrift.TObjectDependencyReq;
import com.starrocks.thrift.TObjectDependencyRes;
import com.starrocks.thrift.TOlapTableIndexTablets;
import com.starrocks.thrift.TOlapTablePartition;
import com.starrocks.thrift.TOlapTablePartitionParam;
import com.starrocks.thrift.TPartitionAccessTimeTableRef;
import com.starrocks.thrift.TPartitionMeta;
import com.starrocks.thrift.TPartitionMetaRequest;
import com.starrocks.thrift.TPartitionMetaResponse;
import com.starrocks.thrift.TPrivilegeRequirement;
import com.starrocks.thrift.TQueryStatisticsInfo;
import com.starrocks.thrift.TRefreshConnectionsRequest;
import com.starrocks.thrift.TRefreshConnectionsResponse;
import com.starrocks.thrift.TRefreshScanCredentialsRequest;
import com.starrocks.thrift.TRefreshScanCredentialsResponse;
import com.starrocks.thrift.TRefreshTableRequest;
import com.starrocks.thrift.TRefreshTableResponse;
import com.starrocks.thrift.TReleaseSlotRequest;
import com.starrocks.thrift.TReleaseSlotResponse;
import com.starrocks.thrift.TReportAuditStatisticsParams;
import com.starrocks.thrift.TReportAuditStatisticsResult;
import com.starrocks.thrift.TReportExecStatusParams;
import com.starrocks.thrift.TReportExecStatusResult;
import com.starrocks.thrift.TReportFragmentFinishParams;
import com.starrocks.thrift.TReportFragmentFinishResponse;
import com.starrocks.thrift.TReportLakeCompactionRequest;
import com.starrocks.thrift.TReportLakeCompactionResponse;
import com.starrocks.thrift.TReportRequest;
import com.starrocks.thrift.TRequireSlotRequest;
import com.starrocks.thrift.TRequireSlotResponse;
import com.starrocks.thrift.TRoutineLoadJobInfo;
import com.starrocks.thrift.TSessionInfo;
import com.starrocks.thrift.TSetConfigRequest;
import com.starrocks.thrift.TSetConfigResponse;
import com.starrocks.thrift.TShowVariableRequest;
import com.starrocks.thrift.TShowVariableResult;
import com.starrocks.thrift.TSnapshotLoaderReportRequest;
import com.starrocks.thrift.TStartCheckpointRequest;
import com.starrocks.thrift.TStartCheckpointResponse;
import com.starrocks.thrift.TStatus;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.thrift.TStreamLoadInfo;
import com.starrocks.thrift.TStreamLoadPutRequest;
import com.starrocks.thrift.TStreamLoadPutResult;
import com.starrocks.thrift.TTablePrivDesc;
import com.starrocks.thrift.TTableReplicationRequest;
import com.starrocks.thrift.TTableReplicationResponse;
import com.starrocks.thrift.TTabletLocation;
import com.starrocks.thrift.TTabletRange;
import com.starrocks.thrift.TTabletReshardJobsRequest;
import com.starrocks.thrift.TTabletReshardJobsResponse;
import com.starrocks.thrift.TTaskInfo;
import com.starrocks.thrift.TTrackingLoadInfo;
import com.starrocks.thrift.TTransactionStatus;
import com.starrocks.thrift.TTriggerExternalAnalyzeRequest;
import com.starrocks.thrift.TTriggerExternalAnalyzeResponse;
import com.starrocks.thrift.TTriggerExternalAnalyzeTable;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.thrift.TUpdateExportTaskStatusRequest;
import com.starrocks.thrift.TUpdateFailPointRequest;
import com.starrocks.thrift.TUpdateFailPointResponse;
import com.starrocks.thrift.TUpdateResourceUsageRequest;
import com.starrocks.thrift.TUpdateResourceUsageResponse;
import com.starrocks.thrift.TUserPrivDesc;
import com.starrocks.thrift.TVerboseVariableRecord;
import com.starrocks.thrift.TWarehouseInfo;
import com.starrocks.transaction.CommitRateExceededException;
import com.starrocks.transaction.TabletCommitInfo;
import com.starrocks.transaction.TabletFailInfo;
import com.starrocks.transaction.TransactionNotFoundException;
import com.starrocks.transaction.TransactionState;
import com.starrocks.transaction.TransactionStateSnapshot;
import com.starrocks.transaction.TxnCommitAttachment;
import com.starrocks.type.TypeSerializer;
import com.starrocks.warehouse.Warehouse;
import com.starrocks.warehouse.WarehouseInfo;
import com.starrocks.warehouse.cngroup.ComputeResource;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.thrift.TBase;
import org.apache.thrift.TException;
import org.apache.thrift.TFieldIdEnum;
import org.jetbrains.annotations.NotNull;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

import static com.starrocks.thrift.TStatusCode.NOT_IMPLEMENTED_ERROR;
import static com.starrocks.thrift.TStatusCode.OK;
import static com.starrocks.thrift.TStatusCode.RUNTIME_ERROR;
import static com.starrocks.thrift.TStatusCode.SERVICE_UNAVAILABLE;

// Frontend service used to serve all request for this frontend through
// thrift protocol
public class FrontendServiceImpl implements FrontendService.Iface {
    private static final Logger LOG = LogManager.getLogger(FrontendServiceImpl.class);
    // Stands in for the passwd field when a load request is logged: with auth_type=bearer that field
    // carries the caller's token, which must never reach a log file.
    private static final String REDACTED_CREDENTIAL = "***";

    /**
     * A copy of a load request with its {@code passwd} field replaced, for a debug log line. The
     * generated toString prints every field, and the credential field carries the caller's password
     * or, with auth_type=bearer, its token. The field is found by name, so the helper works for every
     * request struct that carries one, whatever its field id.
     */
    private static <T extends TBase<T, F>, F extends TFieldIdEnum> T withCredentialRedacted(T request) {
        T copy = request.deepCopy();
        for (short id = 1; id < 64; id++) {
            F field = copy.fieldForId(id);
            if (field != null && "passwd".equals(field.getFieldName())) {
                copy.setFieldValue(field, REDACTED_CREDENTIAL);
                break;
            }
        }
        return copy;
    }

    // Pending partition creation requests.
    // Key = "tableId_txnId_sortedNormalizedPartitionValues" -> CompletableFuture.
    // Used to deduplicate concurrent identical partition creation requests within the same transaction.
    // For range partitions with interval=1, partition values are truncated to partition boundaries before keying.
    private static final ConcurrentHashMap<String, CompletableFuture<TCreatePartitionResult>>
            PENDING_PARTITION_REQUESTS = new ConcurrentHashMap<>();

    private final LeaderImpl leaderImpl;
    private final ExecuteEnv exeEnv;
    private final ProxyContextManager proxyContextManager;
    public AtomicLong partitionRequestNum = new AtomicLong(0);

    public FrontendServiceImpl(ExecuteEnv exeEnv) {
        leaderImpl = new LeaderImpl();
        proxyContextManager = ProxyContextManager.getInstance();
        this.exeEnv = exeEnv;
    }

    @Override
    public TGetDbsResult getDbNames(TGetDbsParams params) throws TException {
        LOG.debug("get db request: {}", params);
        TGetDbsResult result = new TGetDbsResult();

        PatternMatcher matcher = null;
        boolean caseSensitive = CaseSensibility.DATABASE.getCaseSensibility();
        if (params.isSetPattern()) {
            try {
                matcher = PatternMatcher.createMysqlPattern(params.getPattern(), caseSensitive);
            } catch (SemanticException e) {
                throw new TException("Pattern is in bad format: " + params.getPattern());
            }
        }

        String catalogName = InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME;
        if (params.isSetCatalog_name()) {
            catalogName = params.getCatalog_name();
        }

        ConnectContext context = new ConnectContext();
        if (params.isSetCurrent_user_ident()) {
            UserIdentityUtils.setAuthInfoFromThrift(context, params.current_user_ident);
        } else {
            UserIdentity currentUser = UserIdentity.createAnalyzedUserIdentWithIp(params.user, params.user_ip);
            context.setCurrentUserIdentity(currentUser);
            context.setCurrentRoleIds(currentUser);
        }

        MetadataMgr metadataMgr = GlobalStateMgr.getCurrentState().getMetadataMgr();
        List<String> dbNames = metadataMgr.listDbNames(context, catalogName);
        LOG.debug("get db names: {}", dbNames);

        List<String> dbs = new ArrayList<>();
        for (String db : dbNames) {
            if (!PatternMatcher.matchPattern(params.getPattern(), db, matcher, caseSensitive)) {
                continue;
            }

            try {
                Authorizer.checkAnyActionOnOrInDb(context, catalogName, db);
            } catch (AccessDeniedException e) {
                continue;
            }

            dbs.add(db);
        }
        result.setDbs(dbs);
        return result;
    }

    @Override
    public TGetTablesResult getTableNames(TGetTablesParams params) throws TException {
        LOG.debug("get table name request: {}", params);
        TGetTablesResult result = new TGetTablesResult();
        List<String> tablesResult = Lists.newArrayList();
        result.setTables(tablesResult);
        PatternMatcher matcher = null;
        boolean caseSensitive = CaseSensibility.TABLE.getCaseSensibility();
        if (params.isSetPattern()) {
            try {
                matcher = PatternMatcher.createMysqlPattern(params.getPattern(),
                        CaseSensibility.TABLE.getCaseSensibility());
            } catch (SemanticException e) {
                throw new TException("Pattern is in bad format: " + params.getPattern());
            }
        }

        // database privs should be checked in analysis phase
        String catalogName = null;
        if (params.isSetCatalog_name()) {
            catalogName = params.getCatalog_name();
        }

        ConnectContext context = new ConnectContext();
        if (params.isSetCurrent_user_ident()) {
            UserIdentityUtils.setAuthInfoFromThrift(context, params.current_user_ident);
        } else {
            UserIdentity currentUser = UserIdentity.createAnalyzedUserIdentWithIp(params.user, params.user_ip);
            context.setCurrentUserIdentity(currentUser);
            context.setCurrentRoleIds(currentUser);
        }

        MetadataMgr metadataMgr = GlobalStateMgr.getCurrentState().getMetadataMgr();
        Database db = metadataMgr.getDb(context, catalogName, params.db);

        if (db != null) {
            for (String tableName : metadataMgr.listTableNames(context, catalogName, params.db)) {
                LOG.debug("get table: {}, wait to check", tableName);
                BasicTable tbl = null;
                if (!PatternMatcher.matchPattern(params.getPattern(), tableName, matcher, caseSensitive)) {
                    continue;
                }

                try {
                    tbl = metadataMgr.getBasicTable(context, catalogName, params.db, tableName);
                } catch (Exception e) {
                    LOG.warn(e.getMessage(), e);
                }

                if (tbl == null) {
                    continue;
                }

                try {
                    Authorizer.checkAnyActionOnTableLikeObject(context, params.db, tbl);
                } catch (AccessDeniedException e) {
                    continue;
                }

                tablesResult.add(tableName);
            }
        }
        return result;
    }

    @Override
    public TListTableStatusResult listTableStatus(TGetTablesParams params) throws TException {
        ConnectContext context = new ConnectContext();
        return ViewsSystemTable.query(params, context);
    }

    @Override
    public TListMaterializedViewStatusResult listMaterializedViewStatus(TGetTablesParams params) throws TException {
        LOG.debug("get list table request: {}", params);
        ConnectContext context = new ConnectContext();
        // When this is served for a BE schema scan (the non-FE-evaluated information_schema.materialized_views
        // path, e.g. a LIKE predicate), the BE forwards the outer query's query_timeout. Install the context
        // as thread-local and stamp its start time so SimpleExecutor.outerRemainingQueryTimeoutS() bounds the
        // internal task_run_history read by query_timeout instead of statistic_collect_query_timeout.
        if (params.isSetQuery_timeout() && params.getQuery_timeout() > 0) {
            context.getSessionVariable().setQueryTimeoutS((int) params.getQuery_timeout());
            context.setStartTime();
            context.setThreadLocalInfo();
            try {
                return MaterializedViewsSystemTable.query(params, context);
            } finally {
                ConnectContext.remove();
            }
        }
        return MaterializedViewsSystemTable.query(params, context);
    }

    @Override
    public TListMaterializedViewRefreshJobsResult listMaterializedViewRefreshJobs(TGetTasksParams params) throws TException {
        ConnectContext context = new ConnectContext();
        return MaterializedViewRefreshJobsSystemTable.query(params, context);
    }

    @Override
    public TListPipesResult listPipes(TListPipesParams params) throws TException {
        if (!params.isSetUser_ident()) {
            throw new TException("missed user_identity");
        }
        ConnectContext context = new ConnectContext();
        UserIdentityUtils.setAuthInfoFromThrift(context, params.getUser_ident());
        PipeManager pm = GlobalStateMgr.getCurrentState().getPipeManager();
        Map<PipeId, Pipe> pipes = pm.getPipesUnlock();
        TListPipesResult result = new TListPipesResult();
        for (Pipe pipe : pipes.values()) {
            String databaseName = GlobalStateMgr.getCurrentState().getLocalMetastore().mayGetDb(pipe.getPipeId().getDbId())
                    .map(Database::getOriginName)
                    .orElse(null);
            if (databaseName == null || !hasAnyActionOnPipe(context, databaseName, pipe.getName())) {
                continue;
            }

            TListPipesInfo row = new TListPipesInfo();
            row.setPipe_id(pipe.getPipeId().getId());
            row.setPipe_name(pipe.getName());
            row.setProperties(pipe.getPropertiesString());
            row.setDatabase_name(databaseName);
            row.setState(pipe.getState().toString());
            row.setTable_name(Optional.ofNullable(pipe.getTargetTable()).map(TableName::toString).orElse(""));
            row.setLast_error(pipe.getLastErrorJson());
            row.setCreated_time(pipe.getCreatedTime());

            row.setLoad_status(pipe.getLoadStatus().toJson());
            row.setLoaded_files(pipe.getLoadStatus().loadedFiles);
            row.setLoaded_rows(pipe.getLoadStatus().loadRows);
            row.setLoaded_bytes(pipe.getLoadStatus().loadedBytes);

            result.addToPipes(row);
        }

        return result;
    }

    @Override
    public TListPipeFilesResult listPipeFiles(TListPipeFilesParams params) throws TException {
        if (!params.isSetUser_ident()) {
            throw new TException("missed user_identity");
        }
        LOG.info("listPipeFiles params={}", params);
        ConnectContext context = new ConnectContext();
        UserIdentityUtils.setAuthInfoFromThrift(context, params.getUser_ident());
        TListPipeFilesResult result = new TListPipeFilesResult();
        PipeManager pm = GlobalStateMgr.getCurrentState().getPipeManager();
        RepoAccessor repo = RepoAccessor.getInstance();
        List<PipeFileRecord> files = repo.listAllFiles();
        // pipe id -> database name, empty if the caller holds no privilege on the pipe
        Map<Long, Optional<String>> visiblePipes = new HashMap<>();
        for (PipeFileRecord record : files) {
            Optional<Pipe> mayPipe = pm.mayGetPipe(record.pipeId);
            if (!mayPipe.isPresent()) {
                LOG.warn("Pipe not found with id {}", record.pipeId);
                continue;
            }
            Pipe pipe = mayPipe.get();
            Optional<String> databaseName = visiblePipes.computeIfAbsent(record.pipeId, id ->
                    GlobalStateMgr.getCurrentState().getLocalMetastore().mayGetDb(pipe.getDbAndName().first)
                            .map(Database::getOriginName)
                            .filter(db -> hasAnyActionOnPipe(context, db, pipe.getName())));
            if (databaseName.isEmpty()) {
                continue;
            }

            TListPipeFilesInfo file = new TListPipeFilesInfo();
            file.setPipe_id(record.pipeId);
            file.setDatabase_name(databaseName.get());
            file.setPipe_name(pipe.getName());

            file.setFile_name(record.fileName);
            file.setFile_version(record.fileVersion);
            file.setFile_rows(0L); // TODO(murphy)
            file.setFile_size(record.fileSize);
            file.setLast_modified(DateUtils.formatDateTimeUnix(record.lastModified));

            file.setState(record.loadState.toString());
            file.setStaged_time(DateUtils.formatDateTimeUnix(record.stagedTime));
            file.setStart_load(DateUtils.formatDateTimeUnix(record.startLoadTime));
            file.setFinish_load(DateUtils.formatDateTimeUnix(record.finishLoadTime));

            file.setFirst_error_msg(record.getErrorMessage());
            file.setError_count(record.getErrorCount());
            file.setError_line(record.getErrorLine());

            result.addToPipe_files(file);
        }

        return result;
    }

    private static boolean hasAnyActionOnPipe(ConnectContext context, String dbName, String pipeName) {
        try {
            Authorizer.checkAnyActionOnPipe(context, new PipeName(dbName, pipeName));
            return true;
        } catch (AccessDeniedException e) {
            return false;
        }
    }

    @Override
    public TObjectDependencyRes listObjectDependencies(TObjectDependencyReq params) throws TException {
        return SysObjectDependencies.listObjectDependencies(params);
    }

    @Override
    public TFeLocksRes listFeLocks(TFeLocksReq params) throws TException {
        return SysFeLocks.listLocks(params, true);
    }

    @Override
    public TFeMemoryRes listFeMemoryUsage(TFeMemoryReq request) throws TException {
        return SysFeMemoryUsage.listFeMemoryUsage(request);
    }

    // information_schema.fe_metrics: return this FE's metrics as the JSON payload that the
    // HTTP `/metrics?type=json` endpoint produces. Serving it over this Thrift RPC (instead of
    // the BE scanner scraping the HTTP endpoint) keeps fe_metrics working regardless of
    // `enable_http_auth` — the internal RPC needs no HTTP Basic credentials. FE process metrics
    // have no per-object RBAC, so the RPC takes no arguments and there is nothing to authorize
    // here.
    @Override
    public TFeMetricsResult getFeMetrics() throws TException {
        TFeMetricsResult result = new TFeMetricsResult();
        try {
            JsonMetricVisitor visitor = new JsonMetricVisitor("starrocks_fe");
            String json = MetricRepo.getMetric(visitor,
                    new MetricsAction.RequestParams(false, false, false, false, false));
            result.setJson_metrics(json);
            result.setStatus(new TStatus(TStatusCode.OK));
        } catch (Exception e) {
            LOG.warn("get fe metrics failed", e);
            TStatus status = new TStatus(TStatusCode.INTERNAL_ERROR);
            status.setError_msgs(Lists.newArrayList(e.getMessage()));
            result.setStatus(status);
        }
        return result;
    }

    @Override
    public TColumnStatsUsageRes getColumnStatsUsage(TColumnStatsUsageReq request) throws TException {
        ConnectContext context = new ConnectContext();
        UserIdentityUtils.setAuthInfoFromThrift(context, request.getAuth_info());

        TColumnStatsUsageRes result = ColumnStatsUsageSystemTable.query(request);
        result.getItems().removeIf(item -> {
            try {
                if (item.getTable_database() == null || item.getTable_name() == null) {
                    return true;
                }
                Authorizer.checkTableAction(context, item.getTable_database(), item.getTable_name(), PrivilegeType.SELECT);
                return false;
            } catch (AccessDeniedException e) {
                return true;
            }
        });

        return result;
    }

    @Override
    public TAnalyzeStatusRes getAnalyzeStatus(TAnalyzeStatusReq request) throws TException {
        TAnalyzeStatusRes res = AnalyzeStatusSystemTable.query(request);
        ConnectContext context = new ConnectContext();
        UserIdentityUtils.setAuthInfoFromThrift(context, request.getAuth_info());

        res.getItems().removeIf(item -> {
            try {
                Authorizer.checkTableAction(context, item.getDatabase_name(), item.getTable_name(),
                        PrivilegeType.SELECT);
                return false;
            } catch (AccessDeniedException e) {
                return true;
            }
        });

        return res;
    }

    @Override
    public TGetTaskInfoResult getTasks(TGetTasksParams params) throws TException {
        LOG.debug("get show task request: {}", params);

        List<TTaskInfo> tasksResult = TasksSystemTable.query(params);
        TGetTaskInfoResult result = new TGetTaskInfoResult();
        result.setTasks(tasksResult);

        return result;
    }

    @Override
    public TGetTaskRunInfoResult getTaskRuns(TGetTasksParams params) throws TException {
        LOG.debug("get show task run request: {}", params);
        return TaskRunsSystemTable.query(params);
    }

    @Override
    public TGetDBPrivsResult getDBPrivs(TGetDBPrivsParams params) throws TException {
        LOG.debug("get database privileges request: {}", params);
        TGetDBPrivsResult result = new TGetDBPrivsResult();
        List<TDBPrivDesc> tDBPrivs = Lists.newArrayList();
        result.setDb_privs(tDBPrivs);
        // TODO(yiming): support showing user privilege info in information_schema later
        return result;
    }

    @Override
    public TGetTablePrivsResult getTablePrivs(TGetTablePrivsParams params) throws TException {
        LOG.debug("get table privileges request: {}", params);
        TGetTablePrivsResult result = new TGetTablePrivsResult();
        List<TTablePrivDesc> tTablePrivs = Lists.newArrayList();
        result.setTable_privs(tTablePrivs);
        // TODO(yiming): support showing user privilege info in information_schema later
        return result;
    }

    @Override
    public TGetKeysResponse getKeys(TGetKeysRequest params) throws TException {
        // get encrypted keys as binary meta format
        LOG.debug("getKeys request: {}", params);
        try {
            return GlobalStateMgr.getCurrentState().getKeyMgr().getKeys(params);
        } catch (IOException e) {
            throw new TException(e);
        }
    }

    @Override
    public TGetProfileResponse getQueryProfile(TGetProfileRequest params) throws TException {
        LOG.debug("get query profile request: {}", params);
        boolean isRequestAllFrontend = params == null || !params.isSetIs_request_all_frontend()
                || params.isIs_request_all_frontend();
        List<String> queryIds = params == null ? null : params.getQuery_id();
        TGetProfileResponse result = new TGetProfileResponse();
        if (queryIds != null) {
            for (String queryId : queryIds) {
                String profile = ProfileManager.getInstance().getProfile(queryId);
                if ((profile == null || profile.isEmpty()) && isRequestAllFrontend) {
                    profile = getProfileFromOtherFEs(queryId);
                }
                result.addToQuery_result(Strings.nullToEmpty(profile));
            }
        }
        return result;
    }

    private String getProfileFromOtherFEs(String queryId) {
        NodeMgr nodeMgr = GlobalStateMgr.getCurrentState().getNodeMgr();
        List<Frontend> frontends = nodeMgr.getOtherFrontends()
                .stream()
                .filter(Frontend::isAlive)
                .collect(Collectors.toList());

        for (Frontend frontend : frontends) {

            try {
                TGetProfileRequest request = new TGetProfileRequest();
                List<String> queryIds = Lists.newArrayList(queryId);
                request.setQuery_id(queryIds);
                request.setIs_request_all_frontend(false);

                TNetworkAddress thriftAddress = new TNetworkAddress(frontend.getHost(), frontend.getRpcPort());
                TGetProfileResponse response = ThriftRPCRequestExecutor.call(
                        ThriftConnectionPool.frontendPool,
                        thriftAddress,
                        client -> client.getQueryProfile(request));

                if (response.isSetQuery_result() && !response.getQuery_result().isEmpty()) {
                    String profile = response.getQuery_result().get(0);
                    if (profile != null && !profile.isEmpty()) {
                        LOG.debug("Found profile for query {} on remote FE {}", queryId, frontend.getHost());
                        return profile;
                    }
                }
            } catch (TException e) {
                LOG.warn("Failed to get profile for query {} from FE {}", queryId, frontend.getHost(), e);
            }
        }

        return null;
    }

    @Override
    public TGetUserPrivsResult getUserPrivs(TGetUserPrivsParams params) throws TException {
        LOG.debug("get user privileges request: {}", params);
        TGetUserPrivsResult result = new TGetUserPrivsResult();
        List<TUserPrivDesc> tUserPrivs = Lists.newArrayList();
        result.setUser_privs(tUserPrivs);

        // TODO(yiming): support showing user privilege info in information_schema later
        return result;
    }

    @Override
    public TFeResult updateExportTaskStatus(TUpdateExportTaskStatusRequest request) throws TException {
        TStatus status = new TStatus(TStatusCode.OK);
        return new TFeResult(FrontendServiceVersion.V1, status);
    }

    @Override
    public TDescribeTableResult describeTable(TDescribeTableParams params) throws TException {
        LOG.debug("get desc table request: {}", params);
        TDescribeTableResult result = new TDescribeTableResult();
        List<TColumnDef> columns = Lists.newArrayList();
        result.setColumns(columns);

        // database privs should be checked in analysis phrase
        ConnectContext context = new ConnectContext();
        if (params.isSetCurrent_user_ident()) {
            UserIdentityUtils.setAuthInfoFromThrift(context, params.current_user_ident);
        } else {
            UserIdentity currentUser = UserIdentity.createAnalyzedUserIdentWithIp(params.user, params.user_ip);
            context.setCurrentUserIdentity(currentUser);
            context.setCurrentRoleIds(currentUser);
        }

        long limit = params.isSetLimit() ? params.getLimit() : -1;

        // if user query schema meta such as "select * from information_schema.columns limit 10;",
        // in this case, there is no predicate and only has limit clause,we can call the
        // describe_table interface only once, which can reduce RPC time from BE to FE, and
        // the amount of data. In additional,we need add db_name & table_name values to TColumnDesc.
        if (!params.isSetDb() && StringUtils.isBlank(params.getTable_name())) {
            describeWithoutDbAndTable(context, columns, limit);
            return result;
        }

        String catalogName = null;
        if (params.isSetCatalog_name()) {
            catalogName = params.getCatalog_name();
        }

        MetadataMgr metadataMgr = GlobalStateMgr.getCurrentState().getMetadataMgr();
        Database db = metadataMgr.getDb(context, catalogName, params.db);

        if (db != null) {
            Table table = metadataMgr.getTable(context, catalogName, params.db, params.table_name);
            if (table == null) {
                return result;
            }
            try {
                Authorizer.checkAnyActionOnTableLikeObject(context, params.db, table);
            } catch (AccessDeniedException e) {
                return result;
            }
            // Only the target table's schema is read, so an intensive
            // IS-on-db + READ-on-table lock is sufficient; it lets concurrent
            // DDL/ALTER on other tables in the same db proceed.
            // Skipped entirely for an external catalog: both ids come from MetadataMgr and are minted by the
            // connector, so the lock guards no FE-owned state and, on a collision with the internal id space,
            // would stall DDL on an unrelated internal table. Fail-closed via Table#isMetaLockTarget, which
            // keeps the lock for a resource-mapping table rewritten in place under it.
            boolean needLock = table.isMetaLockTarget();
            Locker locker = new Locker();
            if (needLock) {
                locker.lockTableWithIntensiveDbLock(db.getId(), table.getId(), LockType.READ);
            }
            try {
                setColumnDesc(columns, table, limit, false, params.db, params.table_name);
            } finally {
                if (needLock) {
                    locker.unLockTableWithIntensiveDbLock(db.getId(), table.getId(), LockType.READ);
                }
            }
        }
        return result;
    }

    // get describeTable without db name and table name parameter, so we need iterate over
    // dbs and tables, when reach limit, we break;
    private void describeWithoutDbAndTable(ConnectContext context, List<TColumnDef> columns, long limit) {
        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();

        List<String> dbNames = globalStateMgr.getLocalMetastore().listDbNames(context);
        boolean reachLimit;
        for (String fullName : dbNames) {
            try {
                Authorizer.checkAnyActionOnOrInDb(context,
                        InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME, fullName);
            } catch (AccessDeniedException e) {
                continue;
            }
            Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(fullName);
            if (db != null) {
                for (String tableName : db.getTableNamesViewWithLock()) {
                    Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), tableName);
                    if (table == null) {
                        continue;
                    }

                    try {
                        Authorizer.checkAnyActionOnTableLikeObject(context, fullName, table);
                    } catch (AccessDeniedException e) {
                        continue;
                    }

                    // Per-table schema read: lock only this table (IS-on-db + READ-on-table)
                    // instead of the whole db, so DDL/ALTER on other tables is not blocked.
                    Locker locker = new Locker();
                    locker.lockTableWithIntensiveDbLock(db.getId(), table.getId(), LockType.READ);
                    try {
                        reachLimit = setColumnDesc(columns, table, limit, true, fullName, tableName);
                    } finally {
                        locker.unLockTableWithIntensiveDbLock(db.getId(), table.getId(), LockType.READ);
                    }
                    if (reachLimit) {
                        return;
                    }
                }
            }
        }
    }

    private boolean setColumnDesc(List<TColumnDef> columns, Table table, long limit,
                                  boolean needSetDbAndTable, String db, String tbl) {
        String tableKeysType = "";
        if (table.isNativeTableOrMaterializedView()) {
            OlapTable olapTable = (OlapTable) table;
            tableKeysType = olapTable.getKeysType().name().substring(0, 3).toUpperCase();
        }
        for (Column column : table.getBaseSchema()) {
            if (column.isHidden()) {
                continue;
            }
            // Filter out expression partition generated columns in DESC and information_schema.columns.
            // SHOW CREATE TABLE also filters them in AstToStringBuilder to display user-created DDL.
            if (column.isNameWithPrefix(FeConstants.GENERATED_PARTITION_COLUMN_PREFIX)) {
                continue;
            }
            final TColumnDesc desc =
                    new TColumnDesc(column.getName(), TypeSerializer.toThrift(column.getPrimitiveType()));
            final Integer precision = column.getType().getPrecision();
            if (precision != null) {
                desc.setColumnPrecision(precision);
            }
            desc.setColumnDefault(column.getMetaDefaultValue(null));
            final Integer columnLength = column.getType().getColumnSize();
            if (columnLength != null) {
                desc.setColumnLength(columnLength);
            }
            final Integer decimalDigits = column.getType().getDecimalDigits();
            if (decimalDigits != null) {
                desc.setColumnScale(decimalDigits);
            }
            desc.setAllowNull(column.isAllowNull());
            if (column.isKey()) {
                // COLUMN_KEY (UNI, AGG, DUP, PRI)
                desc.setColumnKey(tableKeysType);
            } else {
                desc.setColumnKey("");
            }
            desc.setDataType(column.getType().toMysqlDataTypeString());
            desc.setColumnTypeStr(column.getType().toMysqlColumnTypeString());
            String generatedColumnExprStr = column.generatedColumnExprToString();
            if (generatedColumnExprStr != null && !generatedColumnExprStr.isEmpty()) {
                desc.setGeneratedColumnExprStr(generatedColumnExprStr);
            }
            final TColumnDef colDef = new TColumnDef(desc);
            final String comment = column.getComment();
            if (comment != null) {
                colDef.setComment(comment);
            }
            columns.add(colDef);
            // add db_name and table_name values to TColumnDesc if needed
            if (needSetDbAndTable) {
                columns.get(columns.size() - 1).columnDesc.setDbName(db);
                columns.get(columns.size() - 1).columnDesc.setTableName(tbl);
            }
            // if user set limit, then only return limit size result
            if (limit > 0 && columns.size() >= limit) {
                return true;
            }
        }

        return false;
    }

    @Override
    public TShowVariableResult showVariables(TShowVariableRequest params) throws TException {
        TShowVariableResult result = new TShowVariableResult();
        Map<String, String> map = Maps.newHashMap();
        result.setVariables(map);
        // Find connect
        ConnectContext ctx = exeEnv.getScheduler().getContext(params.getThreadId());
        if (ctx == null) {
            return result;
        }
        SetType setType = ExprToThrift.setTypeFromThrift(params.getVarType());
        List<List<String>> rows = GlobalStateMgr.getCurrentState().getVariableMgr().dump(setType,
                ctx.getSessionVariable(), null);
        if (setType != SetType.VERBOSE) {
            for (List<String> row : rows) {
                map.put(row.get(0), row.get(1));
            }
        } else {
            for (List<String> row : rows) {
                TVerboseVariableRecord record = new TVerboseVariableRecord();
                record.setVariable_name(row.get(0));
                record.setValue(row.get(1));
                record.setDefault_value(row.get(2));
                record.setIs_changed(row.get(3).equals("1"));
                result.addToVerbose_variables(record);
            }
        }
        return result;
    }

    @Override
    public TReportExecStatusResult reportExecStatus(TReportExecStatusParams params) throws TException {
        return QeProcessorImpl.INSTANCE.reportExecStatus(params, getClientAddr());
    }

    @Override
    public TReportAuditStatisticsResult reportAuditStatistics(TReportAuditStatisticsParams params) throws TException {
        return QeProcessorImpl.INSTANCE.reportAuditStatistics(params, getClientAddr());
    }

    @Override
    public TBatchReportExecStatusResult batchReportExecStatus(TBatchReportExecStatusParams params) throws TException {
        return QeProcessorImpl.INSTANCE.batchReportExecStatus(params, getClientAddr());
    }

    @Override
    public TMasterResult finishTask(TFinishTaskRequest request) throws TException {
        return leaderImpl.finishTask(request);
    }

    @Override
    public TMasterResult report(TReportRequest request) throws TException {
        return leaderImpl.report(request);
    }

    @Override
    public TFetchResourceResult fetchResource() throws TException {
        throw new TException("not supported");
    }

    @Override
    public TFeResult isMethodSupported(TIsMethodSupportedRequest request) throws TException {
        TStatus status = new TStatus(TStatusCode.OK);
        TFeResult result = new TFeResult(FrontendServiceVersion.V1, status);
        switch (request.getFunction_name()) {
            case "STREAMING_MINI_LOAD":
                break;
            default:
                status.setStatus_code(NOT_IMPLEMENTED_ERROR);
                break;
        }
        return result;
    }

    @Override
    public TFeResult checkAuth(TAuthenticateParams request) throws TException {
        TStatus status = new TStatus(TStatusCode.OK);
        TFeResult result = new TFeResult(FrontendServiceVersion.V1, status);
        if (request == null || !request.isSetPasswd()) {
            status.setStatus_code(TStatusCode.NOT_AUTHORIZED);
            status.addToError_msgs("missing authentication parameters");
            return result;
        }
        // Bearer carries no declared user (the principal lives in the token), so only require
        // `user` for basic. Only the Resource Server form of OAuth2 arrives here, i.e. a client
        // that already holds an IdP token and presents it. The MySQL browser flow never reaches
        // this RPC at all: its token arrives asynchronously through the OAuth2Action callback, not
        // in TAuthenticateParams.
        boolean isBearer = AuthCredentialKind.isBearer(request.getAuth_type());
        if (!isBearer && !request.isSetUser()) {
            status.setStatus_code(TStatusCode.NOT_AUTHORIZED);
            status.addToError_msgs("missing authentication parameters");
            return result;
        }

        if (LOG.isDebugEnabled()) {
            LOG.debug("checkAuth request user={} host={} requiredPriv={}",
                    request.getUser(),
                    request.isSetHost() ? request.getHost() : null,
                    request.isSetRequired_privilege() ? request.getRequired_privilege() : null);
        }

        String host = request.isSetHost() ? request.getHost() : "";
        try {
            ConnectContext ctx = new ConnectContext();
            // authenticate() populates ctx.currentUserIdentity + currentRoleIds (with group-derived roles),
            // so we MUST NOT overwrite them afterward; doing so would drop LDAP/security-integration groups
            // and the OPERATE/NODE checks below would falsely reject privileged callers.
            AuthCredentials cred = isBearer
                    ? AuthCredentials.ofBearer(request.getPasswd(), AuthChannel.THRIFT_GATEWAY, host)
                    : AuthCredentials.ofPassword(request.getUser(), request.getPasswd(),
                            AuthChannel.THRIFT_GATEWAY, host);
            AuthenticationHandler.authenticate(ctx, cred);

            // getRequired_privilege() can return null when a newer BE sends an enum value
            // this FE doesn't know (TPrivilegeRequirement.findByValue returns null); guard
            // before the switch so we reject cleanly instead of throwing NPE.
            TPrivilegeRequirement requiredPriv = request.isSetRequired_privilege()
                    ? request.getRequired_privilege() : TPrivilegeRequirement.NONE;
            if (requiredPriv == null) {
                LOG.warn("checkAuth received unknown required_privilege (enum int) from BE for user={}",
                        request.getUser());
                status.setStatus_code(TStatusCode.INTERNAL_ERROR);
                status.addToError_msgs("auth verification failed");
                return result;
            }
            switch (requiredPriv) {
                case NONE:
                    break;
                case OPERATE:
                    Authorizer.checkSystemAction(ctx, PrivilegeType.OPERATE);
                    break;
                case NODE:
                    Authorizer.checkSystemAction(ctx, PrivilegeType.NODE);
                    break;
                default:
                    LOG.warn("checkAuth hit default switch arm for required_privilege={} (FE enum out of sync)",
                            requiredPriv);
                    status.setStatus_code(TStatusCode.INTERNAL_ERROR);
                    status.addToError_msgs("auth verification failed");
                    return result;
            }
        } catch (AuthenticationException e) {
            LOG.warn("checkAuth authentication failed for user={}: {}", request.getUser(), e.getMessage());
            status.setStatus_code(TStatusCode.NOT_AUTHORIZED);
            status.addToError_msgs("Access denied for " + request.getUser() + "@" + host);
        } catch (AccessDeniedException e) {
            LOG.warn("checkAuth privilege check failed for user={}: {}", request.getUser(), e.getMessage());
            status.setStatus_code(TStatusCode.NOT_AUTHORIZED);
            status.addToError_msgs("Access denied for " + request.getUser() + "@" + host);
        }
        return result;
    }

    @Override
    public TMasterOpResult forward(TMasterOpRequest params) throws TException {
        TNetworkAddress clientAddr = getClientAddr();
        Frontend fe = null;
        if (clientAddr != null) {
            fe = GlobalStateMgr.getCurrentState().getNodeMgr().getFeByHost(clientAddr.getHostname());
            if (fe == null) {
                LOG.warn("reject request from invalid host. client: {}", clientAddr);
                throw new TException("request from invalid host was rejected.");
            }
        }

        if (fe == null && params.isIs_arrow_flight_sql()) {
            throw new TException("Arrow Flight SQL request must be with valid FE host info.");
        }

        // add this log so that we can track this stmt
        LOG.info("receive forwarded stmt {} from FE: {}",
                params.getStmt_id(), clientAddr != null ? clientAddr.getHostname() : "unknown");
        ConnectContext context = !params.isIs_arrow_flight_sql() ? new ConnectContext(null) :
                new ArrowFlightSqlConnectContext("");
        String hostname = "";
        if (clientAddr != null) {
            hostname = clientAddr.getHostname();
        }
        context.setProxyHostName(hostname);
        boolean addToProxyManager = params.isSetConnectionId();
        final int connectionId = params.getConnectionId();

        try (var guard = proxyContextManager.guard(hostname, connectionId, context, addToProxyManager)) {
            ConnectProcessor processor = !params.isIs_arrow_flight_sql() ? new ConnectProcessor(context) :
                    new ArrowFlightSqlConnectProcessor(context, params.getSql());
            return processor.proxyExecute(params, fe);
        } catch (Exception e) {
            LOG.warn("unreachable path:", e);
            final TMasterOpResult result = new TMasterOpResult();
            result.setErrorMsg(e.getMessage());
            return result;
        } finally {
            ConnectContext.remove();
        }
    }

    @Override
    public TNotifyForwardDeploymentFinishedRespone notifyForwardDeploymentFinished(
            TNotifyForwardDeploymentFinishedRequest request) throws TException {
        long backendId = request.getArrow_flight_sql_result_backend_id();
        TUniqueId fragmentId = request.getArrow_flight_sql_result_fragment_id();
        byte[] schemaBytes = request.getArrow_flight_sql_result_schema();
        Schema schema = Schema.deserializeMessage(ByteBuffer.wrap(schemaBytes));
        ArrowFlightSqlResultDescriptor resultDesc = new ArrowFlightSqlResultDescriptor(backendId, fragmentId, schema);

        ArrowFlightSqlProxyQueryManager.getInstance().notifyBackendResult(request.getQuery_id(), resultDesc);

        TStatus status = new TStatus(TStatusCode.OK);
        return new TNotifyForwardDeploymentFinishedRespone().setStatus(status);
    }

    private UserIdentity checkAuthAndLoadPriv(String user, String passwd, String authType, String db, String tbl,
                                          String clientIp) throws AuthenticationException {
        if (checkIsInternalLoad(user, passwd, db, tbl, clientIp)) {
            return UserIdentity.ROOT;
        }
        // A bearer kind means `passwd` holds an IdP token and no user was declared; otherwise it
        // is an ordinary plaintext password.
        AuthCredentials cred = AuthCredentialKind.isBearer(authType)
                ? AuthCredentials.ofBearer(passwd, AuthChannel.THRIFT_LOAD, clientIp)
                : AuthCredentials.ofPassword(user, passwd, AuthChannel.THRIFT_LOAD, clientIp);
        ConnectContext authCtx = new ConnectContext();
        UserIdentity currentUser = AuthenticationHandler.authenticate(authCtx, cred);
        // check INSERT action on table, reusing the authenticated context so group-derived roles
        // (e.g. INSERT granted via an LDAP/SI group mapping) are honored rather than user-only
        // roles.
        try {
            Authorizer.checkTableAction(authCtx, db, tbl, PrivilegeType.INSERT);
        } catch (AccessDeniedException e) {
            throw new AuthenticationException(
                    "Access denied; you need (at least one of) the INSERT privilege(s) for this operation");
        }
        return currentUser;
    }

    // Cluster-internal trust bypass for system-table loads driven by BE
    // daemons (currently the rejected_records sync daemon). When the
    // request carries an `internal_token` that matches the FE cluster
    // token AND the target is the rejected_records system table, we
    // dispatch the load as ROOT without checking the caller's password
    // or INSERT privilege. The same model is used by
    // {@link com.starrocks.http.rest.LoadAction#tryInternalTokenBypass}
    // for the HTTP entry; this thrift entry mirrors it. Returns false
    // for any other table or any other token value -- never opens up a
    // privilege escalation path for non-system tables.
    //
    // Package-private for testability (FrontendServiceImplTest exercises
    // each fall-through branch directly rather than through the full
    // requestMergeCommit RPC).
    boolean isAuthorizedByInternalToken(String token, String db, String tbl) {
        if (token == null || token.isEmpty()) {
            return false;
        }
        if (!RejectedRecordsTable.DATABASE_NAME.equals(db)
                || !RejectedRecordsTable.TABLE_NAME.equals(tbl)) {
            return false;
        }
        String expected = GlobalStateMgr.getCurrentState().getNodeMgr().getToken();
        return expected != null && !expected.isEmpty() && expected.equals(token);
    }

    private boolean checkIsInternalLoad(String user, String passwd, String db, String tbl,
                                        String clientIp) {
        for (Frontend fe : GlobalStateMgr.getCurrentState().getNodeMgr().getAllFrontends()) {
            if (fe.getHost().equals(clientIp) && fe.isAlive() && fe.getHost().equals(user) &&
                    fe.getNodeName().equals(passwd) && StatsConstants.STATISTICS_DB_NAME.equals(db) &&
                    StatsConstants.QUERY_HISTORY_TABLE_NAME.equals(tbl)) {
                return true;
            }
        }
        return false;
    }

    @Override
    public TLoadTxnBeginResult loadTxnBegin(TLoadTxnBeginRequest request) throws TException {
        String clientAddr = getClientAddrAsString();
        LOG.info("receive txn begin request, db: {}, tbl: {}, label: {}, backend: {}",
                request.getDb(), request.getTbl(), request.getLabel(), clientAddr);
        LOG.debug("txn begin request: {}", () -> withCredentialRedacted(request));

        TLoadTxnBeginResult result = new TLoadTxnBeginResult();
        TStatus rejectStatus = rejectIfLeaderLoadTxnAdmissionClosed();
        if (rejectStatus != null) {
            result.setStatus(rejectStatus);
            return result;
        }

        TStatus status = new TStatus(TStatusCode.OK);
        result.setStatus(status);
        long timeoutSecond = request.isSetTimeout() ? request.getTimeout() : Config.stream_load_default_timeout_second;
        if (Config.enable_sync_publish) {
            result.setTimeout(timeoutSecond);
        } else {
            result.setTimeout(0);
        }

        try {
            result.setTxnId(loadTxnBeginImpl(request, clientAddr));
        } catch (DuplicatedRequestException e) {
            // this is a duplicate request, just return previous txn id
            LOG.info("duplicate request for stream load. request id: {}, txn_id: {}", e.getDuplicatedRequestId(),
                    e.getTxnId());
            result.setTxnId(e.getTxnId());
        } catch (LabelAlreadyUsedException e) {
            status.setStatus_code(TStatusCode.LABEL_ALREADY_EXISTS);
            status.addToError_msgs(e.getMessage());
            result.setJob_status(e.getJobStatus());
        } catch (StarRocksException e) {
            LOG.warn("failed to begin: {}", e.getMessage());
            status.setStatus_code(TStatusCode.ANALYSIS_ERROR);
            status.addToError_msgs(e.getMessage());
        } catch (Throwable e) {
            LOG.warn("catch unknown result.", e);
            status.setStatus_code(TStatusCode.INTERNAL_ERROR);
            status.addToError_msgs(Strings.nullToEmpty(e.getMessage()));
            return result;
        }
        return result;
    }

    private long loadTxnBeginImpl(TLoadTxnBeginRequest request, String clientIp) throws Exception {
        UserIdentity authenticatedUser = checkAuthAndLoadPriv(request.getUser(),
                request.getPasswd(), request.getAuth_type(), request.getDb(), request.getTbl(),
                request.getUser_ip());
        // A Bearer request declares no user (the BE sends an empty one; the principal lives in the
        // token), so record the load under the user the token authenticated as.
        String loadUser = AuthCredentialKind.isBearer(request.getAuth_type())
                ? authenticatedUser.getUser() : request.getUser();

        // check txn
        long limit = Config.stream_load_max_txn_num_per_be;
        if (limit >= 0) {
            long txnNumBe = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().getTransactionNumByCoordinateBe(clientIp);
            LOG.info("streamload check txn num, be: {}, txn_num: {}, limit: {}", clientIp, txnNumBe, limit);
            if (txnNumBe >= limit) {
                throw new StarRocksException("streamload txn num per be exceeds limit, be: "
                        + clientIp + ", txn_num: " + txnNumBe + ", limit: " + limit);
            }
        }
        // check label
        if (Strings.isNullOrEmpty(request.getLabel())) {
            throw new StarRocksException("empty label in begin request");
        }
        // check database
        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        String dbName = request.getDb();
        Database db = globalStateMgr.getLocalMetastore().getDb(dbName);
        if (db == null) {
            throw new StarRocksException("unknown database, database=" + dbName);
        }
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), request.getTbl());
        if (table == null) {
            throw new StarRocksException("unknown table \"" + request.getDb() + "." + request.getTbl() + "\"");
        }

        long timeoutSecond = request.isSetTimeout() ? request.getTimeout() : Config.stream_load_default_timeout_second;
        MetricRepo.COUNTER_LOAD_ADD.increase(1L);

        long backendId = request.isSetBackend_id() ? request.getBackend_id() : -1;
        long warehouseId = WarehouseManager.DEFAULT_WAREHOUSE_ID;
        if (backendId > 0) {
            SystemInfoService systemInfo = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
            warehouseId = Utils.getWarehouseIdByNodeId(systemInfo, request.getBackend_id())
                    .orElse(WarehouseManager.DEFAULT_WAREHOUSE_ID);
        } else if (request.getWarehouse() != null && !request.getWarehouse().isEmpty()) {
            // For backward, we keep this else branch. We should prioritize using the method to get the warehouse by backend.
            String warehouseName = request.getWarehouse();
            Warehouse warehouse = GlobalStateMgr.getCurrentState().getWarehouseMgr().getWarehouse(warehouseName);
            warehouseId = warehouse.getId();
        }

        ComputeResource computeResource = GlobalStateMgr.getCurrentState().getWarehouseMgr().acquireComputeResource(warehouseId);
        TransactionResult resp = new TransactionResult();
        StreamLoadMgr streamLoadManager = GlobalStateMgr.getCurrentState().getStreamLoadMgr();
        streamLoadManager.beginLoadTaskFromBackend(dbName, table.getName(), request.getLabel(), request.getRequest_id(),
                loadUser, clientIp, timeoutSecond * 1000, resp, false, computeResource, backendId,
                request.isSetProcess_uid() ? request.getProcess_uid() : null);
        if (!resp.stateOK()) {
            LOG.warn(resp.msg);
            throw resp.getException();
        }

        AbstractStreamLoadTask task = streamLoadManager.getTaskByLabel(request.getLabel());
        // this should't open
        if (task == null || task.getTxnId() == -1) {
            throw new StarRocksException(String.format("Load label: {} begin transacton failed", request.getLabel()));
        }
        return task.getTxnId();
    }

    @Override
    public TLoadTxnCommitResult loadTxnCommit(TLoadTxnCommitRequest request) throws TException {
        String clientAddr = getClientAddrAsString();
        LOG.debug("receive txn commit request. db: {}, tbl: {}, txn_id: {}, backend: {}",
                request.getDb(), request.getTbl(), request.getTxnId(), clientAddr);
        LOG.debug("txn commit request: {}", () -> withCredentialRedacted(request));

        TLoadTxnCommitResult result = new TLoadTxnCommitResult();
        TStatus rejectStatus = rejectIfLeaderLoadTxnAdmissionClosed();
        if (rejectStatus != null) {
            result.setStatus(rejectStatus);
            return result;
        }

        TStatus status = new TStatus(TStatusCode.OK);
        result.setStatus(status);
        try {
            loadTxnCommitImpl(request, status);
        } catch (LockTimeoutException e) {
            LOG.warn("failed to commit txn_id: {}: {}", request.getTxnId(), e.getMessage());
            status.setStatus_code(TStatusCode.TIMEOUT);
            status.addToError_msgs(e.getMessage());
        } catch (CommitRateExceededException e) {
            long allowCommitTime = e.getAllowCommitTime();
            LOG.warn("commit rate exceeded. txn_id: {}: allow commit time: {}", request.getTxnId(), allowCommitTime);
            status.setStatus_code(TStatusCode.SR_EAGAIN);
            status.addToError_msgs(e.getMessage());
            result.setRetry_interval_ms(Math.max(allowCommitTime - System.currentTimeMillis(), 0));
        } catch (StarRocksException e) {
            LOG.warn("failed to commit txn_id: {}: {}", request.getTxnId(), e.getMessage());
            status.setStatus_code(TStatusCode.ANALYSIS_ERROR);
            status.addToError_msgs(e.getMessage());
        } catch (Throwable e) {
            LOG.warn("catch unknown result.", e);
            status.setStatus_code(TStatusCode.INTERNAL_ERROR);
            status.addToError_msgs(Strings.nullToEmpty(e.getMessage()));
            return result;
        }
        return result;
    }

    // return true if commit success and publish success, return false if publish timeout
    void loadTxnCommitImpl(TLoadTxnCommitRequest request, TStatus status) throws StarRocksException, LockTimeoutException {
        if (request.isSetAuth_code()) {
            // TODO: find a way to check
        } else {
            checkAuthAndLoadPriv(request.getUser(), request.getPasswd(), request.getAuth_type(), request.getDb(),
                    request.getTbl(), request.getUser_ip());
        }

        // get database
        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        String dbName = request.getDb();
        Database db = globalStateMgr.getLocalMetastore().getDb(dbName);
        if (db == null) {
            throw new StarRocksException("unknown database, database=" + dbName);
        }
        TxnCommitAttachment attachment = TxnCommitAttachment.fromThrift(request.txnCommitAttachment);
        long timeoutMs = request.isSetThrift_rpc_timeout_ms() ? request.getThrift_rpc_timeout_ms() : 5000;

        // Make publish timeout is less than thrift_rpc_timeout_ms
        // Otherwise, the publish process will be successful but commit timeout in BE
        // It will result in error like "call frontend service failed"
        timeoutMs = timeoutMs * 3 / 4;
        boolean ret = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().commitAndPublishTransaction(
                db, request.getTxnId(),
                TabletCommitInfo.fromThrift(request.getCommitInfos()),
                TabletFailInfo.fromThrift(request.getFailInfos()),
                timeoutMs, attachment);
        // The transaction is committed even when it does not become visible in time, so the counters the backend
        // reported are final. Record them before returning a publish timeout: the task still turns FINISHED when
        // the transaction becomes visible, and information_schema.loads would otherwise show -1 for its rows.
        GlobalStateMgr.getCurrentState().getStreamLoadMgr().setSyncStreamLoadState(request.getTxnId(), attachment, "");
        if (!ret) {
            // committed success but not visible
            status.setStatus_code(TStatusCode.PUBLISH_TIMEOUT);
            String timeoutInfo = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr()
                    .getTxnPublishTimeoutDebugInfo(db.getId(), request.getTxnId());
            LOG.warn("txn {} publish timeout {}", request.getTxnId(), timeoutInfo);
            if (timeoutInfo.length() > 240) {
                timeoutInfo = timeoutInfo.substring(0, 240) + "...";
            }
            status.addToError_msgs("Publish timeout. The data will be visible after a while, " + timeoutInfo);
            return;
        }
        // if commit and publish is success, load can be regarded as success
        MetricRepo.COUNTER_LOAD_FINISHED.increase(1L);
    }

    @Override
    public TGetLoadTxnStatusResult getLoadTxnStatus(TGetLoadTxnStatusRequest request) throws TException {
        String clientAddr = getClientAddrAsString();
        LOG.debug("receive get txn status request. db: {}, tbl: {}, txn_id: {}, backend: {}",
                request.getDb(), request.getTbl(), request.getTxnId(), clientAddr);
        LOG.debug("get txn status request: {}", () -> withCredentialRedacted(request));

        TGetLoadTxnStatusResult result = new TGetLoadTxnStatusResult();
        // if current node is not master, reject the request
        if (!GlobalStateMgr.getCurrentState().isLeader()) {
            LOG.warn("current fe is not leader");
            result.setStatus(TTransactionStatus.UNKNOWN);
            return result;
        }

        // get database
        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        String dbName = request.getDb();
        Database db = globalStateMgr.getLocalMetastore().getDb(dbName);
        if (db == null) {
            LOG.warn("unknown database, database=" + dbName);
            result.setStatus(TTransactionStatus.UNKNOWN);
            return result;
        }

        try {
            TransactionStateSnapshot transactionStateSnapshot =
                    GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().getTxnState(db, request.getTxnId());
            LOG.debug("txn {} status is {}", request.getTxnId(), transactionStateSnapshot);
            result.setStatus(transactionStateSnapshot.getStatus().toThrift());
            result.setReason(transactionStateSnapshot.getReason());
        } catch (Throwable e) {
            result.setStatus(TTransactionStatus.UNKNOWN);
            LOG.warn("catch unknown result.", e);
        }
        return result;
    }

    @Override
    public TLoadTxnCommitResult loadTxnPrepare(TLoadTxnCommitRequest request) throws TException {
        String clientAddr = getClientAddrAsString();
        LOG.debug("receive txn prepare request. db: {}, tbl: {}, txn_id: {}, backend: {}",
                request.getDb(), request.getTbl(), request.getTxnId(), clientAddr);
        LOG.debug("txn prepare request: {}", () -> withCredentialRedacted(request));

        TLoadTxnCommitResult result = new TLoadTxnCommitResult();
        TStatus rejectStatus = rejectIfLeaderLoadTxnAdmissionClosed();
        if (rejectStatus != null) {
            result.setStatus(rejectStatus);
            return result;
        }

        TStatus status = new TStatus(TStatusCode.OK);
        result.setStatus(status);
        try {
            loadTxnPrepareImpl(request);
        } catch (StarRocksException e) {
            LOG.warn("failed to prepare txn_id: {}: {}", request.getTxnId(), e.getMessage());
            status.setStatus_code(TStatusCode.ANALYSIS_ERROR);
            status.addToError_msgs(e.getMessage());
        } catch (Throwable e) {
            LOG.warn("catch unknown result.", e);
            status.setStatus_code(TStatusCode.INTERNAL_ERROR);
            status.addToError_msgs(Strings.nullToEmpty(e.getMessage()));
            return result;
        }
        return result;
    }

    private void loadTxnPrepareImpl(TLoadTxnCommitRequest request) throws StarRocksException {
        if (request.isSetAuth_code()) {
            // TODO: find a way to check
        } else {
            checkAuthAndLoadPriv(request.getUser(), request.getPasswd(), request.getAuth_type(), request.getDb(),
                    request.getTbl(), request.getUser_ip());
        }

        // get database
        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        String dbName = request.getDb();
        Database db = globalStateMgr.getLocalMetastore().getDb(dbName);
        if (db == null) {
            throw new StarRocksException("unknown database, database=" + dbName);
        }

        long preparedTimeoutMs = TransactionState.DEFAULT_PREPARED_TIMEOUT_MS;
        if (request.isSetPrepared_timeout_second() && request.getPrepared_timeout_second() > 0) {
            preparedTimeoutMs = request.getPrepared_timeout_second() * 1000L;
        }
        TxnCommitAttachment attachment = TxnCommitAttachment.fromThrift(request.txnCommitAttachment);
        GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().prepareTransaction(
                db.getId(), request.getTxnId(), preparedTimeoutMs,
                TabletCommitInfo.fromThrift(request.getCommitInfos()),
                TabletFailInfo.fromThrift(request.getFailInfos()),
                attachment);
        GlobalStateMgr.getCurrentState().getStreamLoadMgr().setSyncStreamLoadState(request.getTxnId(), attachment, "");
    }

    @Override
    public TLoadTxnRollbackResult loadTxnRollback(TLoadTxnRollbackRequest request) throws TException {
        String clientAddr = getClientAddrAsString();
        LOG.debug("receive txn rollback request. db: {}, tbl: {}, txn_id: {}, reason: {}, backend: {}",
                request.getDb(), request.getTbl(), request.getTxnId(), request.getReason(), clientAddr);
        LOG.debug("txn rollback request: {}", () -> withCredentialRedacted(request));

        TLoadTxnRollbackResult result = new TLoadTxnRollbackResult();
        TStatus rejectStatus = rejectIfLeaderLoadTxnAdmissionClosed();
        if (rejectStatus != null) {
            result.setStatus(rejectStatus);
            return result;
        }

        TStatus status = new TStatus(TStatusCode.OK);
        result.setStatus(status);
        try {
            loadTxnRollbackImpl(request);
        } catch (TransactionNotFoundException e) {
            LOG.warn("failed to rollback txn {}: {}", request.getTxnId(), e.getMessage());
            status.setStatus_code(TStatusCode.TXN_NOT_EXISTS);
            status.addToError_msgs(e.getMessage());
        } catch (StarRocksException e) {
            LOG.warn("failed to rollback txn {}: {}", request.getTxnId(), e.getMessage());
            status.setStatus_code(TStatusCode.ANALYSIS_ERROR);
            status.addToError_msgs(e.getMessage());
        } catch (Throwable e) {
            LOG.warn("catch unknown result.", e);
            status.setStatus_code(TStatusCode.INTERNAL_ERROR);
            status.addToError_msgs(Strings.nullToEmpty(e.getMessage()));
            return result;
        }

        return result;
    }

    private TStatus rejectIfLeaderLoadTxnAdmissionClosed() {
        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        if (!globalStateMgr.isLeader()) {
            return buildLoadTxnRejectStatus("current fe is not master");
        }
        if (globalStateMgr.isLeaderDemoting()) {
            return buildLoadTxnRejectStatus("leader is demoting, submit log is not allowed");
        }
        if (!globalStateMgr.isLeaderWorkAdmissionOpen()) {
            return buildLoadTxnRejectStatus("leader work admission is closed");
        }
        return null;
    }

    private TStatus buildLoadTxnRejectStatus(String message) {
        TStatus status = new TStatus(TStatusCode.INTERNAL_ERROR);
        status.setError_msgs(Lists.newArrayList(message));
        return status;
    }

    private void loadTxnRollbackImpl(TLoadTxnRollbackRequest request) throws StarRocksException {
        if (request.isSetAuth_code()) {
            // TODO: find a way to check
        } else {
            checkAuthAndLoadPriv(request.getUser(), request.getPasswd(), request.getAuth_type(), request.getDb(),
                    request.getTbl(), request.getUser_ip());
        }
        String dbName = request.getDb();
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbName);
        if (db == null) {
            throw new MetaNotFoundException("db " + dbName + " does not exist");
        }
        long dbId = db.getId();
        TxnCommitAttachment attachment = TxnCommitAttachment.fromThrift(request.getTxnCommitAttachment());
        GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().abortTransaction(dbId, request.getTxnId(),
                request.isSetReason() ? request.getReason() : "system cancel",
                TabletCommitInfo.fromThrift(request.getCommitInfos()),
                TabletFailInfo.fromThrift(request.getFailInfos()), attachment);
        GlobalStateMgr.getCurrentState().getStreamLoadMgr()
                .setSyncStreamLoadState(request.getTxnId(), attachment, request.getReason());
    }

    @Override
    public TStreamLoadPutResult streamLoadPut(TStreamLoadPutRequest request) {
        String clientAddr = getClientAddrAsString();
        LOG.debug("receive stream load put request. db:{}, tbl: {}, txn_id: {}, load id: {}, backend: {}",
                request.getDb(), request.getTbl(), request.getTxnId(), DebugUtil.printId(request.getLoadId()),
                clientAddr);
        LOG.debug("stream load put request: {}", () -> withCredentialRedacted(request));

        ConnectContext context = new ConnectContext();
        context.setGlobalStateMgr(GlobalStateMgr.getCurrentState());

        AuthenticationMgr authMgr = GlobalStateMgr.getCurrentState().getAuthenticationMgr();
        final Map.Entry<UserIdentity, UserAuthenticationInfo> res =
                authMgr.getBestMatchedUserIdentity(request.getUser(), request.getUser_ip());
        if (res != null) {
            context.setCurrentUserIdentity(res.getKey());
            context.setCurrentRoleIds(res.getKey());
        } else {
            // SI / ephemeral / Bearer users are not in the native user table, so
            // getBestMatchedUserIdentity cannot resolve them. Authenticate the credential to
            // recover the real identity (and group-derived roles) instead of guessing from the user
            // name -- otherwise an SI/Bearer stream load that passed loadTxnBegin would still fail
            // at the put/plan stage.
            boolean resolved = false;
            if (request.isSetPasswd()) {
                try {
                    AuthCredentials cred = AuthCredentialKind.isBearer(request.getAuth_type())
                            ? AuthCredentials.ofBearer(request.getPasswd(), AuthChannel.THRIFT_LOAD, request.getUser_ip())
                            : AuthCredentials.ofPassword(request.getUser(), request.getPasswd(),
                                    AuthChannel.THRIFT_LOAD, request.getUser_ip());
                    AuthenticationHandler.authenticate(context, cred);
                    resolved = true;
                } catch (AuthenticationException e) {
                    LOG.warn("stream load put failed to resolve identity for user={}: {}",
                            request.getUser(), e.getMessage());
                }
            }
            if (!resolved) {
                TAuthInfo auth = new TAuthInfo();
                auth.setUser(request.getUser());
                auth.setUser_ip(request.getUser_ip());
                UserIdentityUtils.setAuthInfoFromThrift(context, auth);
            }
        }

        TStreamLoadPutResult result = new TStreamLoadPutResult();
        TStatus status = new TStatus(TStatusCode.OK);
        result.setStatus(status);
        try (var scope = context.bindScope()) {
            result.setParams(streamLoadPutImpl(context, request));
        } catch (LockTimeoutException e) {
            LOG.warn("failed to get stream load plan: {}", e.getMessage());
            status.setStatus_code(TStatusCode.TIMEOUT);
            status.addToError_msgs(e.getMessage());
        } catch (StarRocksException | StarRocksPlannerException e) {
            LOG.warn("failed to get stream load plan: {}", e.getMessage());
            status.setStatus_code(TStatusCode.ANALYSIS_ERROR);
            status.addToError_msgs(e.getMessage());
        } catch (Throwable e) {
            LOG.warn("catch unknown result.", e);
            status.setStatus_code(TStatusCode.INTERNAL_ERROR);
            status.addToError_msgs(Strings.nullToEmpty(e.getMessage()));
            return result;
        }
        return result;
    }

    private Coordinator.Factory getCoordinatorFactory() {
        return new DefaultCoordinator.Factory();
    }

    TExecPlanFragmentParams streamLoadPutImpl(ConnectContext context, TStreamLoadPutRequest request)
            throws StarRocksException, LockTimeoutException {
        String cluster = request.getCluster();
        if (Strings.isNullOrEmpty(cluster)) {
            cluster = SystemInfoService.DEFAULT_CLUSTER;
        }

        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        String dbName = request.getDb();
        Database db = globalStateMgr.getLocalMetastore().getDb(dbName);
        if (db == null) {
            throw new StarRocksException("unknown database, database=" + dbName);
        }

        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), request.getTbl());
        if (table == null) {
            throw new StarRocksException("unknown table, table=" + request.getTbl());
        }
        if (!(table instanceof OlapTable)) {
            throw new StarRocksException("load table type is not OlapTable, type=" + table.getClass());
        }
        if (table instanceof MaterializedView) {
            throw new StarRocksException(String.format(
                    "The data of '%s' cannot be inserted because '%s' is a materialized view," +
                            "and the data of materialized view must be consistent with the base table.",
                    table.getName(), table.getName()));
        }

        long timeoutMs = request.isSetThrift_rpc_timeout_ms() ? request.getThrift_rpc_timeout_ms() : 5000;
        // Make timeout less than thrift_rpc_timeout_ms.
        // Otherwise, it will result in error like "call frontend service failed"
        timeoutMs = timeoutMs * 3 / 4;
        long deadlineMs = System.currentTimeMillis() + timeoutMs;

        StreamLoadInfo streamLoadInfo = StreamLoadInfo.fromTStreamLoadPutRequest(request, db);
        PlannerMetaLocker locker = Load.lockTablesToPlan(db, (OlapTable) table, streamLoadInfo.getColumnExprDescs(),
                streamLoadInfo.getWhereExpr(), timeoutMs);
        if (locker == null) {
            throw new LockTimeoutException(
                    "get database read lock timeout, database=" + dbName + ", timeout=" + timeoutMs + "ms");
        }
        TExecPlanFragmentParams plan;
        DefaultCoordinator pipelineCoord = null;
        StreamLoadTask pipelineTask = null;
        TUniqueId pipelineLoadId = null;
        try {
            Coordinator coord;
            StreamLoadTask streamLoadTask;
            // Only take the pipeline path when the requesting BE id is known, so the scan can be
            // pinned to the BE that owns the StreamLoadPipe. Otherwise fall back to the legacy path.
            if (Config.enable_pipeline_stream_load && request.isSetBackend_id()) {
                // The pipeline LoadPlanner needs the task's id + label, so look it up before planning.
                streamLoadTask = GlobalStateMgr.getCurrentState().getStreamLoadMgr()
                        .getSyncSteamLoadTaskByTxnId(request.getTxnId());
                if (streamLoadTask == null) {
                    throw new StarRocksException("can not find stream load task by txnId " + request.getTxnId());
                }
                // Resource-group resolution on the pipeline path reads ctx.getQualifiedUser();
                // set it here (pipeline path only, so the legacy path is unchanged). A Bearer
                // request declares no user, and authenticating its token already set the real one.
                if (!AuthCredentialKind.isBearer(request.getAuth_type())) {
                    context.setQualifiedUser(request.getUser());
                }
                // The LoadPlanner/JobSpec path derives query_globals.time_zone from the context
                // session variable, not from streamLoadInfo; set it so the load honors its timezone.
                context.getSessionVariable().setTimeZone(streamLoadInfo.getTimezone());
                context.getSessionVariable().setQueryTimeoutS(streamLoadInfo.getTimeout());
                // Run the classic synchronous stream load on the pipeline engine. Reuse LoadPlanner
                // (the pipeline-correct planner used by the transaction stream load) so the FILE_STREAM
                // scan range is assigned as a pipeline morsel, then materialize a single BE-local
                // TExecPlanFragmentParams WITHOUT an RPC deploy; the receiving BE runs it in-process
                // (params.is_pipeline routes it to the pipeline engine in StreamLoadOrchestrator).
                LoadPlanner loadPlanner = new LoadPlanner(streamLoadTask.getId(), streamLoadInfo.getId(),
                        request.getTxnId(), db.getId(), dbName, (OlapTable) table, streamLoadInfo.isStrictMode(),
                        streamLoadInfo.getTimezone(), streamLoadInfo.isPartialUpdate(), context, null,
                        streamLoadInfo.getLoadMemLimit(), streamLoadInfo.getExecMemLimit(), streamLoadInfo.getNegative(),
                        1, streamLoadInfo.getColumnExprDescs(), streamLoadInfo, streamLoadTask.getLabel(),
                        streamLoadInfo.getTimeout());
                loadPlanner.setSyncStreamLoad(true);
                loadPlanner.setPartialUpdateMode(streamLoadInfo.getPartialUpdateMode());
                // Pin the scan to the BE that received the HTTP body and owns the pipe
                // (backend_id is guaranteed set by the branch condition above).
                loadPlanner.setSyncStreamLoadBackendId(request.getBackend_id());
                loadPlanner.plan();
                DefaultCoordinator streamLoadCoord =
                        (DefaultCoordinator) getCoordinatorFactory().createStreamLoadScheduler(loadPlanner);
                plan = streamLoadCoord.buildLocalStreamLoadParams();
                // Carry over load-specific query options the LoadPlanner/JobSpec path does not set
                // (it reads them from a session-variable map we do not pass), matching legacy StreamLoadPlanner.
                plan.query_options.setLoad_transmission_compression_type(
                        streamLoadInfo.getTransmisionCompressionType());
                plan.query_options.setLog_rejected_record_num(streamLoadInfo.getLogRejectedRecordNum());
                // Honor table-level / session load-profile collection (matching legacy StreamLoadPlanner),
                // with the same collect-interval throttle. The pipeline engine reports the profile to the
                // coordinator, which StreamLoadTask surfaces to ProfileManager on commit.
                boolean enableLoadProfile = ((OlapTable) table).enableLoadProfile()
                        || context.getSessionVariable().isEnableLoadProfile();
                if (Config.load_profile_collect_interval_second > 0
                        && System.currentTimeMillis() - ((OlapTable) table).getLastCollectProfileTime()
                                < Config.load_profile_collect_interval_second * 1000) {
                    enableLoadProfile = false;
                }
                if (enableLoadProfile) {
                    plan.query_options.setEnable_profile(true);
                    plan.query_options.setLoad_profile_collect_second(
                            Config.stream_load_profile_collect_threshold_second);
                    ((OlapTable) table).updateLastCollectProfileTime();
                }
                coord = streamLoadCoord;
                pipelineCoord = streamLoadCoord;
                pipelineTask = streamLoadTask;
                pipelineLoadId = streamLoadInfo.getId();
            } else {
                // Legacy path: plan first so a column-map / analysis error surfaces before the task
                // lookup (relied on by FrontendServiceImplTest.testStreamLoadPutColumnMapException).
                StreamLoadPlanner planner = new StreamLoadPlanner(context, db, (OlapTable) table, streamLoadInfo);
                plan = planner.plan(streamLoadInfo.getId());
                coord = getCoordinatorFactory().createSyncStreamLoadScheduler(planner, getClientAddr());
                streamLoadTask = GlobalStateMgr.getCurrentState().getStreamLoadMgr()
                        .getSyncSteamLoadTaskByTxnId(request.getTxnId());
                if (streamLoadTask == null) {
                    throw new StarRocksException("can not find stream load task by txnId " + request.getTxnId());
                }
            }
            if (pipelineCoord != null) {
                try {
                    QeProcessorImpl.INSTANCE.registerQuery(streamLoadInfo.getId(), coord);
                } catch (AlreadyExistsException e) {
                    throw new StarRocksException("duplicate stream load put request: "
                            + DebugUtil.printId(request.getLoadId()), e);
                }
                streamLoadTask.setTUniqueId(request.getLoadId());
                streamLoadTask.setCoordinator(coord);
            } else {
                streamLoadTask.setTUniqueId(request.getLoadId());
                streamLoadTask.setCoordinator(coord);
                streamLoadTask.markLoadingStarted();
                try {
                    QeProcessorImpl.INSTANCE.registerQuery(streamLoadInfo.getId(), coord);
                } catch (AlreadyExistsException e) {
                    LOG.info("receive duplicate stream load put request: {}", request.getLoadId());
                }
            }

            plan.query_options.setLoad_job_type(TLoadJobType.STREAM_LOAD);
            // add table indexes to transaction state
            TransactionState txnState =
                    GlobalStateMgr.getCurrentState().getGlobalTransactionMgr()
                            .getTransactionState(db.getId(), request.getTxnId());
            if (txnState == null) {
                if (pipelineLoadId != null) {
                    QeProcessorImpl.INSTANCE.unregisterQuery(pipelineLoadId);
                }
                throw new StarRocksException("txn does not exist: " + request.getTxnId());
            }
            plan.setImport_label(txnState.getLabel());
            plan.setDb_name(dbName);
            plan.setLoad_job_id(request.getTxnId());
        } finally {
            locker.unlock();
        }

        if (pipelineCoord != null) {
            boolean admitted = false;
            try {
                if (pipelineTask.isFinalStateLocked()) {
                    throw new StarRocksException("stream load task has already finished: "
                            + DebugUtil.printId(pipelineLoadId));
                }
                long remainingTimeoutMs = Math.max(1L, deadlineMs - System.currentTimeMillis());
                QueryQueueManager.getInstance().maybeWait(context, pipelineCoord, remainingTimeoutMs);
                if (pipelineTask.isFinalStateLocked()) {
                    throw new StarRocksException("stream load task was cancelled while waiting in query queue: "
                            + DebugUtil.printId(pipelineLoadId));
                }
                pipelineTask.markLoadingStarted();
                admitted = true;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new StarRocksException("interrupted while waiting for query queue: " + e.getMessage(), e);
            } finally {
                if (!admitted) {
                    QeProcessorImpl.INSTANCE.unregisterQuery(pipelineLoadId);
                }
            }
        }
        return plan;
    }

    @Override
    public TMergeCommitResult requestMergeCommit(TMergeCommitRequest request) throws TException {
        TMergeCommitResult result = new TMergeCommitResult();
        try {
            GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
            Database db = globalStateMgr.getLocalMetastore().getDb(request.getDb());
            if (db == null) {
                throw new StarRocksException(String.format("unknown database [%s]", request.getDb()));
            }
            Table table = db.getTable(request.getTbl());
            if (table == null) {
                throw new StarRocksException(String.format("unknown table [%s.%s]", request.getDb(), request.getTbl()));
            }
            UserIdentity userIdentity;
            if (isAuthorizedByInternalToken(request.getInternal_token(), request.getDb(), request.getTbl())) {
                userIdentity = UserIdentity.ROOT;
            } else {
                userIdentity = checkAuthAndLoadPriv(request.getUser(), request.getPasswd(),
                        request.getAuth_type(), request.getDb(), request.getTbl(), request.getUser_ip());
            }
            TableId tableId = new TableId(request.getDb(), request.getTbl());
            StreamLoadKvParams params = new StreamLoadKvParams(request.getParams());
            RequestLoadResult loadResult = GlobalStateMgr.getCurrentState().getBatchWriteMgr().requestLoad(
                            tableId, params, userIdentity, request.getBackend_id(), request.getBackend_host());
            result.setStatus(loadResult.getStatus());
            if (loadResult.isOk()) {
                result.setLabel(loadResult.getValue());
            }
        } catch (AuthenticationException authenticationException) {
            TStatus status = new TStatus();
            status.setStatus_code(TStatusCode.NOT_AUTHORIZED);
            status.addToError_msgs(authenticationException.getMessage());
            result.setStatus(status);
        } catch (Exception exception) {
            TStatus status = new TStatus();
            status.setStatus_code(TStatusCode.INTERNAL_ERROR);
            status.addToError_msgs(exception.getMessage());
            result.setStatus(status);
        }
        return result;
    }

    @Override
    public TStatus snapshotLoaderReport(TSnapshotLoaderReportRequest request) throws TException {
        if (GlobalStateMgr.getCurrentState().getBackupHandler().report(request.getTask_type(), request.getJob_id(),
                request.getTask_id(), request.getFinished_num(), request.getTotal_num())) {
            return new TStatus(TStatusCode.OK);
        }
        return new TStatus(TStatusCode.CANCELLED);
    }

    @Override
    public TRefreshTableResponse refreshTable(TRefreshTableRequest request) throws TException {
        try {
            // Adapt to the situation that the Fe node before upgrading sends a request to the Fe node after upgrading.
            if (request.getCatalog_name() == null) {
                request.setCatalog_name(InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME);
            }
            String catalog = request.getCatalog_name();
            String db = request.getDb_name();
            String table = request.getTable_name();
            if (request.isInvalidate_only()) {
                // The sender committed to the table and waits for this; drop the cached copy, load nothing
                GlobalStateMgr.getCurrentState().getMetadataMgr().invalidateCachedTable(catalog, db, table);
                LOG.info("Invalidated cached external table {}.{}.{}", catalog, db, table);
                return new TRefreshTableResponse(new TStatus(TStatusCode.OK));
            }
            List<String> partitions = request.getPartitions() == null ? new ArrayList<>() : request.getPartitions();
            LOG.info("Start to refresh external table {}.{}.{}.{}", catalog, db, table, partitions);
            GlobalStateMgr.getCurrentState().refreshExternalTable(new ConnectContext(),
                    new TableName(catalog, db, table), partitions);
            LOG.info("Finish to refresh external table {}.{}.{}.{}", catalog, db, table, partitions);
            return new TRefreshTableResponse(new TStatus(TStatusCode.OK));
        } catch (Exception e) {
            TStatus status = new TStatus(TStatusCode.INTERNAL_ERROR);
            status.setError_msgs(Lists.newArrayList(e.getMessage()));
            return new TRefreshTableResponse(status);
        }
    }

    @Override
    public TRefreshScanCredentialsResponse refreshScanCredentials(TRefreshScanCredentialsRequest request)
            throws TException {
        return ScanCredentialsRefresher.refresh(request);
    }

    // A follower's query found external table statistics missing or expired; the leader runs the analyze. Only
    // buffered here, the trigger analyze scheduler resolves and queues the tables.
    @Override
    public TTriggerExternalAnalyzeResponse triggerExternalAnalyze(TTriggerExternalAnalyzeRequest request)
            throws TException {
        TTriggerExternalAnalyzeResponse response = new TTriggerExternalAnalyzeResponse();
        if (!GlobalStateMgr.getCurrentState().isLeader()) {
            TStatus status = new TStatus(TStatusCode.CANCELLED);
            status.addToError_msgs("current node is not leader");
            response.setStatus(status);
            return response;
        }
        if (request != null && request.isSetTables()) {
            ConnectorTableTriggerAnalyzeMgr mgr = GlobalStateMgr.getCurrentState().getConnectorTableTriggerAnalyzeMgr();
            for (TTriggerExternalAnalyzeTable table : request.getTables()) {
                mgr.addTriggeredColumns(table.getTable_uuid(), table.getColumns());
                mgr.addTriggeredHistogramColumns(table.getTable_uuid(), table.getHistogram_columns());
            }
        }
        response.setStatus(new TStatus(OK));
        return response;
    }

    @Override
    public TRefreshConnectionsResponse refreshConnections(TRefreshConnectionsRequest request) throws TException {
        try {
            boolean force = request.isForce();
            GlobalStateMgr.getCurrentState().getVariableMgr().refreshConnectionsInternal(force);
            LOG.info("Finished refresh connections, force: {}", force);
            TRefreshConnectionsResponse res = new TRefreshConnectionsResponse();
            res.setStatus(new TStatus(OK));
            return res;
        } catch (Exception e) {
            LOG.warn("Failed to refresh connections", e);
            TStatus status = new TStatus(TStatusCode.INTERNAL_ERROR);
            status.setError_msgs(Lists.newArrayList(e.getMessage()));
            TRefreshConnectionsResponse res = new TRefreshConnectionsResponse();
            res.setStatus(status);
            return res;
        }
    }

    public TNetworkAddress getClientAddr() {
        ThriftServerContext connectionContext = ThriftServerEventProcessor.getConnectionContext();
        // For NonBlockingServer, we can not get client ip.
        if (connectionContext != null) {
            return connectionContext.getClient();
        }
        return null;
    }

    private String getClientAddrAsString() {
        TNetworkAddress addr = getClientAddr();
        return addr == null ? "unknown" : addr.hostname;
    }

    @Override
    public TGetTableMetaResponse getTableMeta(TGetTableMetaRequest request) throws TException {
        return leaderImpl.getTableMeta(request);
    }

    // Authenticate a FrontendServiceImpl#beginRemoteTxn RPC for StarRocks external table.
    // The beginRemoteTxn is sent by the source cluster, and received by the target cluster.
    // The target cluster should do authentication using the TAuthenticateParams. This method
    // will check whether the user has an authorization, and whether the user has a
    // PrivPredicate.LOAD on the given tables. The implementation is similar with that
    // of stream load, and you can refer to RestBaseAction#execute and LoadAction#executeWithoutPassword
    // to know more about the related part.
    static TStatus checkAuthAndExternalTablePriv(TAuthenticateParams authParams) {
        if (authParams == null) {
            LOG.debug("received null TAuthenticateParams");
            return new TStatus(TStatusCode.OK);
        }

        LOG.debug("Receive TAuthenticateParams [user: {}, host: {}, db: {}, tables: {}]",
                authParams.user, authParams.getHost(), authParams.getDb_name(), authParams.getTable_names());
        if (!Config.enable_starrocks_external_table_auth_check) {
            LOG.debug("enable_starrocks_external_table_auth_check is disabled, " +
                    "and skip to check authorization and privilege for {}", authParams);
            return new TStatus(TStatusCode.OK);
        }
        String configHintMsg = "Set the configuration 'enable_starrocks_external_table_auth_check' to 'false' on the" +
                " target cluster if you don't want to check the authorization and privilege.";

        // 1. check user and password
        ConnectContext context = new ConnectContext();
        try {
            // The external-table check comes in over the BE->FE gateway RPC and always carries a
            // plaintext password. Strip a "user@host" form the same way the HTTP Basic parser does.
            String user = authParams.getUser();
            String[] elements = user == null ? new String[0] : user.split("@");
            if (elements.length == 2) {
                user = elements[0];
            }
            // Form B on purpose: authenticate onto the very context the privilege check below uses,
            // so roles derived from LDAP / security-integration groups survive. Handing back only a
            // UserIdentity and rebuilding a context would drop them and reject users whose INSERT
            // comes from a group mapping.
            BaseAction.checkCredential(context, AuthCredentials.ofPassword(
                    user, authParams.getPasswd(), AuthChannel.THRIFT_GATEWAY, authParams.getHost()));
        } catch (Exception e) {
            LOG.warn("Failed to check TAuthenticateParams [user: {}, host: {}, db: {}, tables: {}]",
                    authParams.user, authParams.getHost(), authParams.getDb_name(), authParams.getTable_names(), e);
            TStatus status = new TStatus(TStatusCode.NOT_AUTHORIZED);
            status.setError_msgs(Lists.newArrayList(e.getMessage(), "Please check that your user or password " +
                    "is correct", configHintMsg));
            return status;
        }

        // 2. check privilege
        try {
            String dbName = authParams.getDb_name();
            for (String tableName : authParams.getTable_names()) {
                Authorizer.checkTableAction(context, dbName, tableName, PrivilegeType.INSERT);
            }
            return new TStatus(TStatusCode.OK);
        } catch (Exception e) {
            LOG.warn("Failed to check TAuthenticateParams [user: {}, host: {}, db: {}, tables: {}]",
                    authParams.user, authParams.getHost(), authParams.getDb_name(), authParams.getTable_names(), e);
            TStatus status = new TStatus(TStatusCode.NOT_AUTHORIZED);
            status.setError_msgs(Lists.newArrayList(e.getMessage(), configHintMsg));
            return status;
        }
    }

    @Override
    public TBeginRemoteTxnResponse beginRemoteTxn(TBeginRemoteTxnRequest request) throws TException {
        TStatus status = checkAuthAndExternalTablePriv(request.getAuth_info());
        if (status.getStatus_code() != TStatusCode.OK) {
            TBeginRemoteTxnResponse response = new TBeginRemoteTxnResponse();
            response.setStatus(status);
            return response;
        }
        return leaderImpl.beginRemoteTxn(request);
    }

    @Override
    public TCommitRemoteTxnResponse commitRemoteTxn(TCommitRemoteTxnRequest request) throws TException {
        return leaderImpl.commitRemoteTxn(request);
    }

    @Override
    public TAbortRemoteTxnResponse abortRemoteTxn(TAbortRemoteTxnRequest request) throws TException {
        return leaderImpl.abortRemoteTxn(request);
    }

    @Override
    public TSetConfigResponse setConfig(TSetConfigRequest request) throws TException {
        try {
            Preconditions.checkState(request.getKeys().size() == request.getValues().size());
            Map<String, String> configs = new HashMap<>();
            for (int i = 0; i < request.getKeys().size(); i++) {
                String key = request.getKeys().get(i);
                String value = request.getValues().get(i);
                configs.put(key, value);
                if ("mysql_server_version".equalsIgnoreCase(key)) {
                    if (!Strings.isNullOrEmpty(value)) {
                        GlobalVariable.version = value;
                    }
                }
            }
            ConfigBase.setFrontendConfig(configs, request.isIs_persistent(),
                    request.getUser_identity());
            return new TSetConfigResponse(new TStatus(TStatusCode.OK));
        } catch (DdlException e) {
            TStatus status = new TStatus(TStatusCode.INTERNAL_ERROR);
            status.setError_msgs(Lists.newArrayList(e.getMessage()));
            return new TSetConfigResponse(status);
        }
    }

    public TAllocateAutoIncrementIdResult allocAutoIncrementId(TAllocateAutoIncrementIdParam request) throws TException {
        TAllocateAutoIncrementIdResult result = new TAllocateAutoIncrementIdResult();
        long rows = Math.max(request.rows, Config.auto_increment_cache_size);
        Long nextId = null;
        try {
            nextId = GlobalStateMgr.getCurrentState().getLocalMetastore().allocateAutoIncrementId(request.table_id, rows);
        } catch (Exception e) {
            result.setAuto_increment_id(0);
            result.setAllocated_rows(0);

            TStatus status = new TStatus(TStatusCode.INTERNAL_ERROR);
            status.setError_msgs(Lists.newArrayList(e.getMessage()));
            result.setStatus(status);
            return result;
        }

        if (nextId == null) {
            result.setAuto_increment_id(0);
            result.setAllocated_rows(0);

            TStatus status = new TStatus(TStatusCode.INTERNAL_ERROR);
            status.setError_msgs(Lists.newArrayList("No ids have been allocated"));
            result.setStatus(status);
            return result;
        }

        result.setAuto_increment_id(nextId);
        result.setAllocated_rows(rows);

        TStatus status = new TStatus(TStatusCode.OK);
        result.setStatus(status);

        return result;
    }

    @Override
    public TImmutablePartitionResult updateImmutablePartition(TImmutablePartitionRequest request) throws TException {
        LOG.debug("Receive update immutable partition: {}", request);

        TStatus notLeader = rejectIfNotActiveLeader("updateImmutablePartition", request.getTxn_id());
        if (notLeader != null) {
            TImmutablePartitionResult refused = new TImmutablePartitionResult();
            refused.setStatus(notLeader);
            return refused;
        }

        TImmutablePartitionResult result;
        try {
            result = updateImmutablePartitionInternal(request);
        } catch (Throwable t) {
            LOG.warn(t.getMessage(), t);
            result = new TImmutablePartitionResult();
            TStatus errorStatus = new TStatus(RUNTIME_ERROR);
            errorStatus.setError_msgs(Lists.newArrayList(String.format("txn_id=%d failed. %s",
                    request.getTxn_id(), t.getMessage())));
            result.setStatus(errorStatus);
        }

        LOG.info("Finish update immutable partition: {}", result);

        return result;
    }

    public synchronized TImmutablePartitionResult updateImmutablePartitionInternal(TImmutablePartitionRequest request)
            throws StarRocksException {
        long dbId = request.getDb_id();
        long tableId = request.getTable_id();
        TImmutablePartitionResult result = new TImmutablePartitionResult();
        TStatus errorStatus = new TStatus(RUNTIME_ERROR);

        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (db == null) {
            errorStatus.setError_msgs(
                    Lists.newArrayList(String.format("dbId=%d is not exists", dbId)));
            result.setStatus(errorStatus);
            return result;
        }
        Locker locker = new Locker();
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), tableId);
        if (table == null) {
            errorStatus.setError_msgs(
                    Lists.newArrayList(String.format("dbId=%d tableId=%d is not exists", dbId, tableId)));
            result.setStatus(errorStatus);
            return result;
        }
        if (!(table instanceof OlapTable)) {
            errorStatus.setError_msgs(
                    Lists.newArrayList(String.format("dbId=%d tableId=%d is not olap table", dbId, tableId)));
            result.setStatus(errorStatus);
            return result;
        }
        OlapTable olapTable = (OlapTable) table;

        if (request.partition_ids == null) {
            errorStatus.setError_msgs(Lists.newArrayList("partition_ids should not null."));
            result.setStatus(errorStatus);
            return result;
        }

        long txnId = request.getTxn_id();
        TransactionState txnState = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().getTransactionState(dbId, txnId);
        if (txnState == null) {
            errorStatus.setError_msgs(Lists.newArrayList(
                    String.format("immutable partition failed. error: txn %d does not exist", txnId)));
            result.setStatus(errorStatus);
            return result;
        }

        List<TOlapTablePartition> partitions = Lists.newArrayList();
        List<TTabletLocation> tablets = Lists.newArrayList();
        Set<Long> updatePartitionIds = Sets.newHashSet();

        // The whole load transaction runs on a single compute resource (worker group). The new
        // sub-partition shards, the tablet locations, and the nodes_info built below must all be
        // derived from this same resource; otherwise a tablet location may reference a compute node
        // that is absent from nodes_info and the BE reports "Unknown node_id". This mirrors the
        // self-consistent handling on the create-partition path (buildCreatePartitionResponse).
        final ComputeResource computeResource = txnState.getComputeResource();
        final WarehouseManager warehouseManager = GlobalStateMgr.getCurrentState().getWarehouseMgr();
        // Validate the resource before mutating any metadata below, so an unavailable worker group
        // fails fast instead of leaving partitions marked immutable with no replacement created.
        if (!warehouseManager.isResourceAvailable(computeResource)) {
            errorStatus.setError_msgs(Lists.newArrayList(
                    "No available worker group for warehouse " + computeResource));
            result.setStatus(errorStatus);
            return result;
        }

        // immute partitions and create new sub partitions
        for (Long id : request.partition_ids) {
            Partition partition;
            List<PhysicalPartition> mutablePartitions;
            // Reads the partition maps and sub-partitions of one known table; intensive table READ
            // (IS-on-db + READ-on-table) is enough. Acquire before try so a
            // failed acquire does not trigger an unlock of an unheld lock.
            locker.lockTableWithIntensiveDbLock(db.getId(), tableId, LockType.READ);
            try {
                PhysicalPartition p = table.getPhysicalPartition(id);
                if (p == null) {
                    LOG.warn("physical partition id {} does not exist", id);
                    continue;
                }
                partition = olapTable.getPartition(p.getParentId());
                if (partition == null) {
                    LOG.warn("partition id {} does not exist", p.getParentId());
                    continue;
                }
                updatePartitionIds.add(p.getParentId());
                p.setImmutable(true);

                mutablePartitions = partition.getSubPartitions().stream()
                        .filter(physicalPartition -> !physicalPartition.isImmutable())
                        .collect(Collectors.toList());
            } finally {
                locker.unLockTableWithIntensiveDbLock(db.getId(), tableId, LockType.READ);
            }
            if (mutablePartitions.size() <= 0) {
                GlobalStateMgr.getCurrentState().getLocalMetastore()
                        .addSubPartitions(db, olapTable, partition, 1, computeResource);
            }
        }

        // Multi-node write, resolved the same way as on the create-partition path
        // (buildCreatePartitionResponse): the width this table's plan recorded, and the nodes alive now.
        final int writerWidth = txnState.getMultiNodeWriteWidth(olapTable.getId());
        final List<Long> writerCandidates = writerWidth > 1
                ? OlapTableSink.resolveWriterCandidates(warehouseManager, computeResource)
                : Collections.emptyList();

        // return all mutable partitions
        for (Long id : updatePartitionIds) {
            long mutablePartitionNum = 0;
            locker.lockTableWithIntensiveDbLock(db.getId(), tableId, LockType.READ);
            try {
                Partition partition = olapTable.getPartition(id);
                if (partition == null) {
                    LOG.warn("partition id {} does not exist", id);
                    continue;
                }
                for (PhysicalPartition physicalPartition : partition.getSubPartitions()) {
                    if (physicalPartition.isImmutable()) {
                        continue;
                    }
                    if (mutablePartitionNum >= 8) {
                        continue;
                    }
                    ++mutablePartitionNum;

                    TOlapTablePartition tPartition = new TOlapTablePartition();
                    tPartition.setId(physicalPartition.getId());
                    buildPartitions(olapTable, physicalPartition, partitions, tPartition, txnState);
                    buildTablets(physicalPartition, tablets, olapTable, computeResource, txnState,
                            writerWidth, writerCandidates);
                }
            } finally {
                locker.unLockTableWithIntensiveDbLock(db.getId(), tableId, LockType.READ);
            }
        }
        result.setPartitions(partitions);
        result.setTablets(tablets);

        // build nodes from the same compute resource used for the tablet locations above, so every
        // location node id is guaranteed to be present in nodes_info.
        TNodesInfo nodesInfo = GlobalStateMgr.getCurrentState().createNodesInfo(computeResource,
                GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo());
        result.setNodes(nodesInfo.nodes);
        result.setStatus(new TStatus(OK));
        return result;
    }

    private static void buildPartitions(OlapTable olapTable, PhysicalPartition physicalPartition,
                                        List<TOlapTablePartition> partitions, TOlapTablePartition tPartition,
                                        TransactionState txnState) {
        PartitionInfo partitionInfo = olapTable.getPartitionInfo();
        if (partitionInfo.isRangePartition()) {
            RangePartitionInfo rangePartitionInfo = (RangePartitionInfo) olapTable.getPartitionInfo();
            Range<PartitionKey> range = rangePartitionInfo.getRange(physicalPartition.getParentId());
            int partColNum = rangePartitionInfo.getPartitionColumnsSize();
            // set start keys
            if (range.hasLowerBound() && !range.lowerEndpoint().isMinValue()) {
                for (int i = 0; i < partColNum; i++) {
                    tPartition.addToStart_keys(
                            ExprToThrift
                                    .treeToThrift(range.lowerEndpoint().getKeys().get(i)).getNodes().get(0));
                }
            }
            // set end keys
            if (range.hasUpperBound() && !range.upperEndpoint().isMaxValue()) {
                for (int i = 0; i < partColNum; i++) {
                    tPartition.addToEnd_keys(
                            ExprToThrift
                                    .treeToThrift(range.upperEndpoint().getKeys().get(i)).getNodes().get(0));
                }
            }
        } else if (partitionInfo instanceof ListPartitionInfo) {
            ListPartitionInfo listPartitionInfo = (ListPartitionInfo) olapTable.getPartitionInfo();
            List<List<TExprNode>> inKeysExprNodes = new ArrayList<>();

            List<List<LiteralExpr>> multiValues = listPartitionInfo.getMultiLiteralExprValues().get(
                    physicalPartition.getParentId());
            if (multiValues != null && !multiValues.isEmpty()) {
                inKeysExprNodes = multiValues.stream()
                        .map(values -> values.stream()
                                .map(value -> ExprToThrift
                                        .treeToThrift(value).getNodes().get(0))
                                .collect(Collectors.toList()))
                        .collect(Collectors.toList());
                tPartition.setIn_keys(inKeysExprNodes);
            }

            List<LiteralExpr> values = listPartitionInfo.getLiteralExprValues().get(physicalPartition.getParentId());
            if (values != null && !values.isEmpty()) {
                inKeysExprNodes = values.stream()
                        .map(value -> Lists.newArrayList(value).stream()
                                .map(value1 -> ExprToThrift
                                        .treeToThrift(value1).getNodes().get(0))
                                .collect(Collectors.toList()))
                        .collect(Collectors.toList());
            }

            if (!inKeysExprNodes.isEmpty()) {
                tPartition.setIn_keys(inKeysExprNodes);
            }
        }

        List<Long> indexIds = Lists.newArrayList();
        for (MaterializedIndex index : physicalPartition.getLatestMaterializedIndices(MaterializedIndex.IndexExtState.ALL)) {
            tPartition.addToIndexes(OlapTableSink.createIndexTablets(index, olapTable.isRangeDistribution()));
            indexIds.add(index.getId());
        }
        partitions.add(tPartition);
        txnState.addPartitionLoadedIndexes(olapTable.getId(), physicalPartition.getId(), indexIds);
    }

    private static void buildTablets(PhysicalPartition physicalPartition, List<TTabletLocation> tablets,
                                     OlapTable olapTable, ComputeResource computeResource, TransactionState txnState,
                                     int writerWidth, List<Long> writerCandidates)
            throws StarRocksException {
        final WarehouseManager warehouseManager = GlobalStateMgr.getCurrentState().getWarehouseMgr();
        int quorum = olapTable.getPartitionInfo().getQuorumNum(physicalPartition.getParentId(), olapTable.writeQuorum());
        for (MaterializedIndex index : txnState.getPartitionLoadedIndexes(olapTable.getId(), physicalPartition)) {
            if (olapTable.isCloudNativeTable()) {
                int tabletCount = index.getTablets().size();
                for (Tablet tablet : index.getTablets()) {
                    // Every sink instance of the load sends this RPC on its own, and each response
                    // lists every mutable sub-partition, including ones an earlier call created. Key-hash
                    // routing needs all instances to see the SAME node list for a tablet, so the first
                    // answer for a tablet is kept for the rest of the transaction, as the create-partition
                    // path does. BE keeps the first location it gets for a tablet, so answering a tablet the
                    // sink already knows from its plan changes nothing there.
                    TTabletLocation cached = txnState.getTabletIdToTTabletLocation().get(tablet.getId());
                    if (cached != null) {
                        tablets.add(cached);
                        continue;
                    }
                    try {
                        // use default warehouse nodes
                        ComputeNode computeNode = warehouseManager.getComputeNodeAssignedToTablet(computeResource,
                                tablet.getId());
                        TTabletLocation tabletLocation = new TTabletLocation(tablet.getId(),
                                OlapTableSink.buildRuntimePartitionNodeIds(computeNode.getId(), writerCandidates,
                                        writerWidth, tabletCount, tablet.getId()));
                        TTabletLocation previous =
                                txnState.getTabletIdToTTabletLocation().putIfAbsent(tablet.getId(), tabletLocation);
                        tablets.add(previous != null ? previous : tabletLocation);
                    } catch (Exception exception) {
                        throw new StarRocksException("Check if any backend is down or not. tablet_id: " + tablet.getId());
                    }
                }
            } else {
                for (Tablet tablet : index.getTablets()) {
                    // we should ensure the replica backend is alive
                    // otherwise, there will be a 'unknown node id, id=xxx' error for stream load
                    LocalTablet localTablet = (LocalTablet) tablet;
                    Multimap<Replica, Long> bePathsMap =
                            localTablet.getNormalReplicaBackendPathMap(
                                    GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo(), false);
                    if (bePathsMap.keySet().size() < quorum) {
                        throw new StarRocksException(String.format("Tablet lost replicas. Check if any backend is down or not. " +
                                        "tablet_id: %s, replicas: %s. Check quorum number failed(buildTablets): " +
                                        "BeReplicaSize:%s, quorum:%s", tablet.getId(), localTablet.getReplicaInfos(),
                                bePathsMap.size(), quorum));
                    }
                    // replicas[0] will be the primary replica
                    // getNormalReplicaBackendPathMap returns a linkedHashMap, it's keysets is stable
                    List<Replica> replicas = Lists.newArrayList(bePathsMap.keySet());
                    tablets.add(new TTabletLocation(tablet.getId(), replicas.stream().map(Replica::getBackendId)
                            .collect(Collectors.toList())));
                }
            }
        }

    }

    @Override
    public TCreatePartitionResult createPartition(TCreatePartitionRequest request) throws TException {

        LOG.info("Receive create partition: {}", request);

        TStatus notLeader = rejectIfNotActiveLeader("createPartition", request.getTxn_id());
        if (notLeader != null) {
            TCreatePartitionResult refused = new TCreatePartitionResult();
            refused.setStatus(notLeader);
            return refused;
        }

        TCreatePartitionResult result;
        try {
            if (partitionRequestNum.incrementAndGet() >= Config.thrift_server_max_worker_threads / 4) {
                result = new TCreatePartitionResult();
                TStatus errorStatus = new TStatus(SERVICE_UNAVAILABLE);
                errorStatus.setError_msgs(Lists.newArrayList(
                        String.format("Too many create partition requests, please try again later txn_id=%d",
                                request.getTxn_id())));
                result.setStatus(errorStatus);
                return result;
            }

            result = createPartitionProcess(request);
        } catch (Exception t) {
            LOG.warn(DebugUtil.getStackTrace(t));
            result = new TCreatePartitionResult();
            TStatus errorStatus = new TStatus(RUNTIME_ERROR);
            errorStatus.setError_msgs(Lists.newArrayList(String.format("txn_id=%d failed. %s",
                    request.getTxn_id(), t.getMessage())));
            result.setStatus(errorStatus);
        } finally {
            partitionRequestNum.decrementAndGet();
        }

        return result;
    }

    /**
     * A partition request changes the catalog and the load's transaction state, which only the leader may do. Returns
     * {@code LEADER_TRANSFERRED} unless this FE holds the active leader lease, so that a follower, or a newly elected
     * leader that has not opened leader work yet, refuses the request and the BE sends it again to the leader address
     * it reads then. Returns {@code null} when the request may go on. The check covers admission only: a request
     * admitted here runs on if this FE loses leadership while it waits.
     */
    private static TStatus rejectIfNotActiveLeader(String rpc, long txnId) {
        GlobalStateMgr state = GlobalStateMgr.getCurrentState();
        if (state.isLeaderLeaseValid(state.captureLeaderLease())) {
            return null;
        }
        LOG.info("Refuse {} for txn_id={}: this FE is not the leader", rpc, txnId);
        TStatus status = new TStatus(TStatusCode.LEADER_TRANSFERRED);
        status.setError_msgs(Lists.newArrayList(
                String.format("txn_id=%d: this FE is not the leader, please retry against the leader", txnId)));
        return status;
    }

    @NotNull
    private static TCreatePartitionResult createPartitionProcess(TCreatePartitionRequest request) {
        CreatePartitionMetrics metrics = new CreatePartitionMetrics();

        long dbId = request.getDb_id();
        long tableId = request.getTable_id();
        boolean isTemp = request.isSetIs_temp() && request.isIs_temp();
        String partitionNamePrefix = isTemp ? "txn" + request.getTxn_id() : null;

        // Validate request parameters and retrieve db/table in one pass (no lock needed)
        ValidatedTableInfo tableInfo = validateAndGetTableInfo(request, dbId, tableId);
        metrics.recordValidateRequest();
        if (tableInfo.errorResult != null) {
            metrics.finish();
            logMetrics(metrics, request);
            return tableInfo.errorResult;
        }

        Database db = tableInfo.db;
        OlapTable olapTable = tableInfo.olapTable;
        GlobalStateMgr state = GlobalStateMgr.getCurrentState();

        // Build dedup key from txn_id + normalized partition values (no lock needed).
        // txn_id is included because responses contain txn-specific tablet locations.
        // For range partitions, values are truncated to partition boundaries based on granularity.
        String requestKey = buildPartitionRequestKey(
                tableId, request.getTxn_id(), request.partition_values, olapTable);
        long timeoutMs = getPartitionRequestTimeoutMs(request);
        metrics.recordBuildRequestKey();

        // Use CompletableFuture to deduplicate identical concurrent requests.
        // Only the first request will execute creation, others will wait for the result.
        AtomicBoolean isCreator = new AtomicBoolean(false);
        CompletableFuture<TCreatePartitionResult> future = PENDING_PARTITION_REQUESTS.computeIfAbsent(requestKey, k -> {
            isCreator.set(true);
            return new CompletableFuture<>();
        });

        if (!isCreator.get()) {
            return waitForCreatorResult(future, timeoutMs, requestKey, metrics, request);
        }

        metrics.recordWaitForOtherRequest(true, false);

        // This is the creator - do the actual work (parse clause, create partitions, build response).
        // All lock-requiring operations are confined to the creator path.
        try {
            TCreatePartitionResult result = doCreatePartition(state, db, olapTable, tableId, request.getTxn_id(),
                    request.partition_values, isTemp, partitionNamePrefix, timeoutMs, metrics);
            future.complete(result);
            metrics.finish();
            logMetrics(metrics, request);
            return result;
        } catch (Exception e) {
            LOG.warn("Failed to create partitions for requestKey: {}", requestKey, e);
            TCreatePartitionResult errResult = buildErrorResult(
                    String.format("automatic create partition failed. error:%s", e.getMessage()));
            future.completeExceptionally(e);
            metrics.finish();
            logMetrics(metrics, request);
            return errResult;
        } finally {
            PENDING_PARTITION_REQUESTS.remove(requestKey);
        }
    }

    private static void logMetrics(CreatePartitionMetrics metrics, TCreatePartitionRequest request) {
        if (metrics.isSlow()) {
            LOG.info("{}", metrics.toLogString(request));
        } else {
            LOG.debug("{}", metrics.toLogString(request));
        }
    }

    private static TCreatePartitionResult waitForCreatorResult(
            CompletableFuture<TCreatePartitionResult> future, long timeoutMs, String requestKey,
            CreatePartitionMetrics metrics, TCreatePartitionRequest request) {
        try {
            TCreatePartitionResult result = future.get(timeoutMs, TimeUnit.MILLISECONDS);
            metrics.recordWaitForOtherRequest(false, false);
            metrics.recordBuildResponse();
            metrics.finish();
            logMetrics(metrics, request);
            return result.deepCopy();
        } catch (TimeoutException e) {
            metrics.recordWaitForOtherRequest(false, true);
            metrics.finish();
            logMetrics(metrics, request);
            LOG.warn("Timeout waiting for partition creation: {}", requestKey);
            return buildErrorResult("Timeout waiting for partition creation");
        } catch (ExecutionException e) {
            metrics.recordWaitForOtherRequest(false, false);
            metrics.finish();
            logMetrics(metrics, request);
            LOG.warn("Partition creation failed for requestKey: {}", requestKey, e.getCause());
            return buildErrorResult("Partition creation failed: " + e.getCause().getMessage());
        } catch (InterruptedException e) {
            metrics.recordWaitForOtherRequest(false, false);
            metrics.finish();
            logMetrics(metrics, request);
            Thread.currentThread().interrupt();
            LOG.warn("Partition creation interrupted for requestKey: {}", requestKey);
            return buildErrorResult("Partition creation interrupted");
        }
    }

    private static String buildPartitionRequestKey(long tableId, long txnId,
                                                       List<List<String>> partitionValues,
                                                       OlapTable olapTable) {
        Set<String> normalizedKeys = new TreeSet<>();
        String granularity = null;

        PartitionInfo partitionInfo = olapTable.getPartitionInfo();
        if (partitionInfo instanceof ExpressionRangePartitionInfo) {
            try {
                ExpressionRangePartitionInfo exprInfo = (ExpressionRangePartitionInfo) partitionInfo;
                List<Expr> exprs = exprInfo.getPartitionExprs(olapTable.getIdToColumn());
                if (!exprs.isEmpty()) {
                    PartitionMeasure measure = AnalyzerUtils.checkAndGetPartitionMeasure(exprs.get(0));
                    if (measure.getInterval() == 1) {
                        granularity = measure.getGranularity();
                    }
                }
            } catch (Exception e) {
                LOG.debug("Failed to get granularity for dedup key, falling back to raw values", e);
            }
        }

        for (List<String> pv : partitionValues) {
            String key;
            if (granularity != null && pv.size() == 1) {
                try {
                    key = AnalyzerUtils.truncateToPartitionBoundary(pv.get(0), granularity);
                } catch (Exception e) {
                    key = String.join("|", pv);
                }
            } else {
                key = String.join("|", pv);
            }
            normalizedKeys.add(key);
        }
        return tableId + "_" + txnId + "_" + String.join(",", normalizedKeys);
    }

    private static long getPartitionRequestTimeoutMs(TCreatePartitionRequest request) {
        if (request.isSetTimeout_s()) {
            return (long) request.getTimeout_s() * 1000;
        }
        return 30000L;
    }

    private static TCreatePartitionResult doCreatePartition(
            GlobalStateMgr state, Database db, OlapTable olapTable, long tableId, long txnId,
            List<List<String>> partitionValues, boolean isTemp, String partitionNamePrefix,
            long timeoutMs, CreatePartitionMetrics metrics) throws Exception {

        // Step 1: Parse partition clause under READ lock (only creator does this)
        AddPartitionClause addPartitionClause = parseAddPartitionClause(
                db, olapTable, partitionValues, isTemp, partitionNamePrefix);
        Set<String> creatingPartitionNames = CatalogUtils.getPartitionNamesFromAddPartitionClause(addPartitionClause);
        metrics.recordGeneratePartitionNames(creatingPartitionNames.size());

        // Step 2: Validate transaction state
        TransactionState txnState = state.getGlobalTransactionMgr().getTransactionState(db.getId(), txnId);
        TCreatePartitionResult errorResult =
                validateTransactionState(txnState, txnId, tableId, olapTable.getName(), creatingPartitionNames);
        metrics.recordValidateTxnState();
        if (errorResult != null) {
            return errorResult;
        }

        ConcurrentMap<String, TOlapTablePartition> cachedPartitions = txnState.getPartitionNameToTPartition(tableId);

        // Step 3: Fast path - if all partitions are already cached, skip creation
        boolean isFastPath = areAllPartitionsCached(cachedPartitions, creatingPartitionNames);
        metrics.recordFastPathCheck(isFastPath);
        if (isFastPath) {
            if (txnState.getTransactionStatus().isFinalStatus()) {
                return buildErrorResult(String.format("automatic create partition failed. error: txn %d is %s",
                        txnId, txnState.getTransactionStatus().name()));
            }
            TCreatePartitionResult result = buildResponseWithLock(
                    db, olapTable, txnState, creatingPartitionNames, isTemp);
            metrics.recordBuildResponse();
            return result;
        }

        // Step 4: Acquire partition-level locks and create partitions
        List<String> acquiredLocks = new ArrayList<>();
        try {
            acquirePartitionLocks(olapTable, creatingPartitionNames, acquiredLocks);
            metrics.recordAcquireLocks();

            boolean needCreate = !areAllPartitionsCached(cachedPartitions, creatingPartitionNames);
            metrics.recordDoubleCheck();

            if (needCreate) {
                try {
                    createPartitionsIfNeeded(state, db, olapTable, txnState, txnId,
                            addPartitionClause, creatingPartitionNames, timeoutMs);
                } catch (Exception e) {
                    txnState.setIsCreatePartitionFailed(true);
                    throw e;
                }
                metrics.recordCreatePartitions();
            }
        } finally {
            releasePartitionLocks(olapTable, acquiredLocks);
            metrics.recordReleaseLocks();
        }

        // Step 5: Check txn status and build response
        if (txnState.getTransactionStatus().isFinalStatus()) {
            return buildErrorResult(String.format("automatic create partition failed. error: txn %d is %s",
                    txnId, txnState.getTransactionStatus().name()));
        }

        TCreatePartitionResult result = buildResponseWithLock(db, olapTable, txnState, creatingPartitionNames, isTemp);
        metrics.recordBuildResponse();
        return result;
    }

    private static class ValidatedTableInfo {
        final Database db;
        final OlapTable olapTable;
        final TCreatePartitionResult errorResult;

        ValidatedTableInfo(Database db, OlapTable olapTable) {
            this.db = db;
            this.olapTable = olapTable;
            this.errorResult = null;
        }

        ValidatedTableInfo(TCreatePartitionResult errorResult) {
            this.db = null;
            this.olapTable = null;
            this.errorResult = errorResult;
        }
    }

    private static ValidatedTableInfo validateAndGetTableInfo(TCreatePartitionRequest request,
                                                              long dbId, long tableId) {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (db == null) {
            return new ValidatedTableInfo(buildErrorResult(String.format("dbId=%d is not exists", dbId)));
        }

        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), tableId);
        if (table == null) {
            return new ValidatedTableInfo(
                    buildErrorResult(String.format("dbId=%d tableId=%d is not exists", dbId, tableId)));
        }
        if (!(table instanceof OlapTable)) {
            return new ValidatedTableInfo(
                    buildErrorResult(String.format("dbId=%d tableId=%d is not olap table", dbId, tableId)));
        }

        if (request.partition_values == null) {
            return new ValidatedTableInfo(buildErrorResult("partition_values should not null."));
        }

        OlapTable olapTable = (OlapTable) table;
        PartitionInfo partitionInfo = olapTable.getPartitionInfo();
        if (partitionInfo.isRangePartition() && olapTable.getPartitionColumnNames().size() != 1) {
            return new ValidatedTableInfo(
                    buildErrorResult("automatic partition only support single column for range partition."));
        }

        return new ValidatedTableInfo(db, olapTable);
    }

    /**
     * Validate the transaction and the per-load partition budget.
     *
     * <p>The budget is counted over the partitions this transaction would have touched once the request is
     * served, i.e. the union of the partitions already cached on the transaction and {@code creatingPartitionNames}.
     */
    private static TCreatePartitionResult validateTransactionState(TransactionState txnState, long txnId,
                                                                   long tableId, String tableName,
                                                                   Set<String> creatingPartitionNames) {
        if (txnState == null) {
            return buildErrorResult(String.format("automatic create partition failed. error: txn %d not exist", txnId));
        }

        ConcurrentMap<String, TOlapTablePartition> cachedPartitions = txnState.getPartitionNameToTPartition(tableId);
        long partitionNumAfterRequest = cachedPartitions.size()
                + creatingPartitionNames.stream().filter(name -> !cachedPartitions.containsKey(name)).count();
        if (partitionNumAfterRequest > Config.max_partitions_in_one_batch) {
            return buildErrorResult(String.format(
                    "Table %s automatic create partition failed. error: partitions in one batch exceed limit %d," +
                            "You can modify this restriction on by setting max_partitions_in_one_batch larger.",
                    tableName, Config.max_partitions_in_one_batch));
        }

        return null;
    }

    private static TCreatePartitionResult buildErrorResult(String errorMsg) {
        TCreatePartitionResult result = new TCreatePartitionResult();
        TStatus errorStatus = new TStatus(RUNTIME_ERROR);
        errorStatus.setError_msgs(Lists.newArrayList(errorMsg));
        result.setStatus(errorStatus);
        return result;
    }

    private static AddPartitionClause parseAddPartitionClause(Database db, OlapTable olapTable,
                                                              List<List<String>> partitionValues,
                                                              boolean isTemp, String partitionNamePrefix)
            throws AnalysisException {
        try (AutoCloseableLock ignore = new AutoCloseableLock(new Locker(), db.getId(),
                Lists.newArrayList(olapTable.getId()), LockType.READ)) {
            AddPartitionClause clause = AnalyzerUtils.getAddPartitionClauseFromPartitionValues(
                    olapTable, partitionValues, isTemp, partitionNamePrefix);

            Set<String> partitionNames = CatalogUtils.getPartitionNamesFromAddPartitionClause(clause);
            if (olapTable.getNumberOfPartitions() + partitionNames.size() > Config.max_partition_number_per_table) {
                throw new AnalysisException("Table " + olapTable.getName() +
                        " automatically created partitions exceeded the maximum limit: " +
                        Config.max_partition_number_per_table + ". You can modify this restriction on by setting" +
                        " max_partition_number_per_table larger.");
            }
            return clause;
        }
    }

    private static boolean areAllPartitionsCached(ConcurrentMap<String, TOlapTablePartition> cachedPartitions,
                                                  Set<String> partitionNames) {
        for (String partitionName : partitionNames) {
            if (cachedPartitions.get(partitionName) == null) {
                return false;
            }
        }
        return true;
    }

    private static void acquirePartitionLocks(OlapTable olapTable, Set<String> partitionNames,
                                              List<String> acquiredLocks) {
        List<String> sortedNames = partitionNames.stream().sorted().collect(Collectors.toList());
        for (String partitionName : sortedNames) {
            olapTable.lockCreatePartition(partitionName);
            acquiredLocks.add(partitionName);
        }
    }

    private static void releasePartitionLocks(OlapTable olapTable, List<String> acquiredLocks) {
        for (int i = acquiredLocks.size() - 1; i >= 0; i--) {
            olapTable.unlockCreatePartition(acquiredLocks.get(i));
        }
    }

    private static void createPartitionsIfNeeded(GlobalStateMgr state, Database db, OlapTable olapTable,
                                                 TransactionState txnState, long txnId,
                                                 AddPartitionClause addPartitionClause,
                                                 Set<String> creatingPartitionNames,
                                                 long timeoutMs) throws Exception {
        if (txnState.getIsCreatePartitionFailed()) {
            throw new StarRocksException("automatic create partition failed. error: txn " + txnId +
                    " already create partition failed");
        }

        boolean newInnerCtx = ConnectContext.get() == null;
        ConnectContext ctx = Util.getOrCreateInnerContext();
        if (txnState.getWarehouseId() != WarehouseManager.DEFAULT_WAREHOUSE_ID) {
            ctx.setCurrentWarehouseId(txnState.getWarehouseId());
            if (newInnerCtx) {
                // setCurrentWarehouseId replaces sessionVariable with a clone of the global
                // default, discarding ConnectContext.buildInner's MV-rewrite override. Only
                // re-apply when the context is freshly created so we don't mutate a reused
                // user session.
                ctx.getSessionVariable().setEnableMaterializedViewRewrite(false);
            }
        }

        // Run analyzer first so that system partitions enclosed by existing partitions
        // are removed from the resolved list before we decide whether new partitions
        // will actually be created.
        try (AutoCloseableLock ignore = new AutoCloseableLock(new Locker(), db.getId(),
                Lists.newArrayList(olapTable.getId()), LockType.READ)) {
            AlterTableClauseAnalyzer analyzer = new AlterTableClauseAnalyzer(olapTable);
            analyzer.analyze(ctx, addPartitionClause);
        }

        // The analyzer may remap partition names when a requested partition is enclosed
        // by an existing merged partition (e.g. p202201 -> p2022). Update
        // creatingPartitionNames so that buildResponseWithLock looks up the correct names.
        PartitionDesc partDesc = addPartitionClause.getPartitionDesc();
        if (partDesc instanceof RangePartitionDesc) {
            creatingPartitionNames.clear();
            creatingPartitionNames.addAll(((RangePartitionDesc) partDesc).getPartitionNames());
        }

        Set<String> resolvedPartitionNames = new TreeSet<>();
        for (PartitionDesc desc : addPartitionClause.getResolvedPartitionDescList()) {
            resolvedPartitionNames.add(desc.getPartitionName());
        }
        boolean willCreateNewPartition =
                CatalogUtils.checkIfNewPartitionExists(olapTable, resolvedPartitionNames);

        cancelConflictingAlterJobs(state, db, olapTable, txnId, willCreateNewPartition, timeoutMs);

        if (willCreateNewPartition) {
            state.getLocalMetastore().addPartitions(ctx, db, olapTable.getName(), addPartitionClause);
        } else {
            LOG.info("skip addPartitions for automatic create partition txn_id={}, no new partition after analyze",
                    txnId);
        }
    }

    private static void cancelConflictingAlterJobs(GlobalStateMgr state, Database db, OlapTable olapTable,
                                                   long txnId, boolean willCreateNewPartition,
                                                   long timeoutMs) {
        if (!willCreateNewPartition) {
            return;
        }

        String errMsg = "Alter job conflicts with partition creation, for more details please check "
                + "https://docs.starrocks.io/docs/faq/Others#how-can-i-prevent-expression-partition-conflicts"
                + "-caused-by-concurrent-execution-of-loading-tasks-and-partition-creation-tasks";

        try {
            if (olapTable.getState() == OlapTable.OlapTableState.ROLLUP) {
                LOG.info("cancel rollup for automatic create partition txn_id={}", txnId);
                cancelAlterJob(state, db, olapTable, ShowAlterStmt.AlterType.ROLLUP, errMsg);
            }

            if (olapTable.getState() == OlapTable.OlapTableState.SCHEMA_CHANGE) {
                if (Config.enable_concurrent_add_partition_during_alter
                        && AlterJobMgr.unfinishedAlterJobsAllowConcurrentPartitionCreation(olapTable.getId())) {
                    LOG.info("skip cancelling alter job for automatic partition creation, jobs tolerate "
                            + "concurrent partition creation. txn_id={} table={}", txnId, olapTable.getName());
                } else {
                    LOG.info("cancel schema change for automatic create partition txn_id={}", txnId);
                    cancelAlterJob(state, db, olapTable, ShowAlterStmt.AlterType.COLUMN, errMsg);
                }
            }
        } catch (Exception e) {
            LOG.warn("cancel schema change or rollup failed. error: {}", e.getMessage());
            // If cancel failed and the table is still in a non-NORMAL state, check whether
            // the alter job is in FINISHED_REWRITING (Lake table specific). In this state,
            // the job cannot be cancelled but will complete naturally. We poll-wait for the
            // table state to return to NORMAL so that addPartitions can proceed safely.
            // Directly skipping checkTableState is NOT safe because visualiseShadowIndex
            // would crash on partitions not in its commitVersionMap.
            if (olapTable.getState() == OlapTable.OlapTableState.SCHEMA_CHANGE
                    || olapTable.getState() == OlapTable.OlapTableState.ROLLUP) {
                waitForAlterJobCompletion(state, olapTable, txnId, timeoutMs);
            }
        }
    }

    private static void waitForAlterJobCompletion(GlobalStateMgr state, OlapTable olapTable,
                                                  long txnId, long requestTimeoutMs) {
        // Only wait if the alter job is in FINISHED_REWRITING — a transient state where cancel
        // is rejected but the job is guaranteed to finish (only needs version publishing).
        // For other non-cancellable states (FINISHED, CANCELLED), no point in waiting.
        if (!isAlterJobInFinishedRewriting(state, olapTable)) {
            return;
        }

        // Use up to half of the remaining request timeout for waiting, capped by config.
        long maxWaitMs = Math.min(requestTimeoutMs / 2,
                Config.auto_partition_wait_alter_finish_timeout_ms);
        long pollIntervalMs = 500;
        long waited = 0;

        LOG.info("schema change job is in FINISHED_REWRITING for table {}, "
                        + "waiting up to {}ms for completion, txn_id={}",
                olapTable.getName(), maxWaitMs, txnId);

        while (waited < maxWaitMs) {
            try {
                Thread.sleep(pollIntervalMs);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                break;
            }
            waited += pollIntervalMs;

            OlapTable.OlapTableState currentState = olapTable.getState();
            if (currentState == OlapTable.OlapTableState.NORMAL
                    || currentState == OlapTable.OlapTableState.OPTIMIZE
                    || currentState == OlapTable.OlapTableState.TABLET_RESHARD) {
                LOG.info("table {} state changed to {} after waiting {}ms, txn_id={}",
                        olapTable.getName(), currentState, waited, txnId);
                return;
            }
        }

        LOG.warn("timed out waiting {}ms for alter job completion on table {}, "
                        + "current state={}, txn_id={}",
                waited, olapTable.getName(), olapTable.getState(), txnId);
    }

    private static boolean isAlterJobInFinishedRewriting(GlobalStateMgr state, OlapTable olapTable) {
        try {
            List<AlterJobV2> jobs = state.getSchemaChangeHandler()
                    .getUnfinishedAlterJobV2ByTableId(olapTable.getId());
            if (!jobs.isEmpty() && jobs.stream()
                    .allMatch(j -> j.getJobState() == AlterJobV2.JobState.FINISHED_REWRITING)) {
                return true;
            }
            // Also check rollup handler
            jobs = state.getRollupHandler()
                    .getUnfinishedAlterJobV2ByTableId(olapTable.getId());
            return !jobs.isEmpty() && jobs.stream()
                    .allMatch(j -> j.getJobState() == AlterJobV2.JobState.FINISHED_REWRITING);
        } catch (Exception e) {
            LOG.warn("failed to check alter job state for table {}", olapTable.getName(), e);
            return false;
        }
    }

    private static void cancelAlterJob(GlobalStateMgr state, Database db, OlapTable olapTable,
                                       ShowAlterStmt.AlterType alterType, String errMsg) throws Exception {
        QualifiedName qualifiedName = QualifiedName.of(Lists.newArrayList(db.getFullName(), olapTable.getName()));
        TableRef tableRef = new TableRef(qualifiedName, null, NodePosition.ZERO);
        state.getLocalMetastore().cancelAlter(new CancelAlterTableStmt(alterType, tableRef), errMsg);
    }

    private static TCreatePartitionResult buildResponseWithLock(Database db, OlapTable olapTable,
                                                                TransactionState txnState,
                                                                Set<String> partitionNames, boolean isTemp) {
        List<TOlapTablePartition> partitions = Lists.newArrayList();
        List<TTabletLocation> tablets = Lists.newArrayList();
        List<String> partitionNameList = Lists.newArrayList(partitionNames);

        Locker locker = new Locker();
        locker.lockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(olapTable.getId()), LockType.READ);
        try {
            txnState.writeLock();
            try {
                return buildCreatePartitionResponse(olapTable, txnState, partitions, tablets, partitionNameList, isTemp);
            } finally {
                txnState.writeUnlock();
            }
        } finally {
            locker.unLockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(olapTable.getId()), LockType.READ);
        }
    }

    private static TCreatePartitionResult buildCreatePartitionResponse(OlapTable olapTable,
                                                                       TransactionState txnState,
                                                                       List<TOlapTablePartition> partitions,
                                                                       List<TTabletLocation> tablets,
                                                                       List<String> partitionNames,
                                                                       boolean isTemp) {
        TCreatePartitionResult result = new TCreatePartitionResult();
        TStatus errorStatus = new TStatus(RUNTIME_ERROR);
        final WarehouseManager warehouseManager = GlobalStateMgr.getCurrentState().getWarehouseMgr();
        final ComputeResource computeResource = txnState.getComputeResource();
        if (!warehouseManager.isResourceAvailable(computeResource)) {
            errorStatus.setError_msgs(Lists.newArrayList(
                    "No available worker group for warehouse " + computeResource));
            result.setStatus(errorStatus);
            return result;
        }
        // Multi-node write: the width OlapTableSink.createLocation resolved for THIS table when this
        // load was planned, and the nodes alive now to spend it on. A load long enough to create a
        // partition can outlive the node list it was planned against, so the candidates are resolved
        // here rather than carried. Both are left at their no-spread values unless that table's plan
        // recorded a width, which it does only for a table whose own sink also carries
        // enable_multi_node_write -- see TransactionState. Asking per table matters because one
        // transaction can carry several and only some of them may be eligible.
        final int writerWidth = txnState.getMultiNodeWriteWidth(olapTable.getId());
        final List<Long> writerCandidates = writerWidth > 1
                ? OlapTableSink.resolveWriterCandidates(warehouseManager, computeResource)
                : Collections.emptyList();
        for (String partitionName : partitionNames) {
            // get partition info from snapshot
            TOlapTablePartition tPartition = txnState.getPartitionNameToTPartition(olapTable.getId()).get(partitionName);
            if (tPartition != null) {
                partitions.add(tPartition);
                for (TOlapTableIndexTablets index : tPartition.getIndexes()) {
                    for (long tabletId : index.getTablet_ids()) {
                        TTabletLocation tablet = txnState.getTabletIdToTTabletLocation().get(tabletId);
                        if (tablet != null) {
                            tablets.add(tablet);
                        }
                    }
                }
                continue;
            }

            Partition partition = olapTable.getPartition(partitionName, isTemp);
            // partition maybe dropped between create and get, e.g. by TTL cleaner.
            // Skip this partition and let BE handle it as partition not exist, data will be filtered.
            if (partition == null) {
                LOG.warn("partition {} is dropped during auto partition creation, skip it", partitionName);
                continue;
            }
            PhysicalPartition physicalPartition = partition.getDefaultPhysicalPartition();
            tPartition = new TOlapTablePartition();
            tPartition.setId(physicalPartition.getId());
            buildPartitionInfo(olapTable, partitions, partition, tPartition, txnState);
            // tablet
            int quorum = olapTable.getPartitionInfo().getQuorumNum(partition.getId(), olapTable.writeQuorum());
            for (MaterializedIndex index :
                    txnState.getPartitionLoadedIndexesWithoutLock(olapTable.getId(), physicalPartition)) {
                if (olapTable.isCloudNativeTable()) {
                    int tabletCount = index.getTablets().size();
                    for (Tablet tablet : index.getTablets()) {
                        try {
                            // use default warehouse nodes
                            Long computeNodeId = warehouseManager.getAliveComputeNodeId(computeResource, tablet.getId());
                            if (computeNodeId == null) {
                                errorStatus.setError_msgs(Lists.newArrayList(
                                        "No alive compute node found for tablet. Check if any backend is down or not. tablet_id: "
                                                + tablet.getId()));
                                result.setStatus(errorStatus);
                                return result;
                            }
                            // One node unless this load spreads a tablet's write, which is the whole reason
                            // a brand-new partition -- typically one tablet, since its data boundaries have
                            // not been seen yet -- would otherwise funnel through a single node for the rest
                            // of the load.
                            TTabletLocation tabletLocation = new TTabletLocation(tablet.getId(),
                                    OlapTableSink.buildRuntimePartitionNodeIds(computeNodeId, writerCandidates,
                                            writerWidth, tabletCount, tablet.getId()));
                            tablets.add(tabletLocation);
                            txnState.getTabletIdToTTabletLocation().put(tablet.getId(), tabletLocation);
                        } catch (Exception exception) {
                            errorStatus.setError_msgs(Lists.newArrayList(
                                    "Tablet lost replicas. Check if any backend is down or not. tablet_id: "
                                            + tablet.getId() + ", backends: none(cloud native table)"));
                            result.setStatus(errorStatus);
                            return result;
                        }
                    }
                } else {
                    for (Tablet tablet : index.getTablets()) {
                        // we should ensure the replica backend is alive
                        // otherwise, there will be a 'unknown node id, id=xxx' error for stream load
                        LocalTablet localTablet = (LocalTablet) tablet;
                        Multimap<Replica, Long> bePathsMap =
                                localTablet.getNormalReplicaBackendPathMap(
                                        GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo(), false);
                        if (bePathsMap.keySet().size() < quorum) {
                            String errorMsg = String.format("Tablet lost replicas. Check if any backend is down or not. " +
                                            "tablet_id: %s, replicas: %s. Check quorum number failed" +
                                            "(buildCreatePartitionResponse): BeReplicaSize:%s, quorum:%s",
                                    tablet.getId(), localTablet.getReplicaInfos(), bePathsMap.size(), quorum);
                            errorStatus.setError_msgs(Lists.newArrayList(errorMsg));
                            result.setStatus(errorStatus);
                            return result;
                        }
                        // replicas[0] will be the primary replica
                        List<Replica> replicas = Lists.newArrayList(bePathsMap.keySet());
                        Collections.shuffle(replicas);
                        TTabletLocation tabletLocation = new TTabletLocation(tablet.getId(),
                                replicas.stream().map(Replica::getBackendId).collect(Collectors.toList()));
                        tablets.add(tabletLocation);
                        txnState.getTabletIdToTTabletLocation().put(tablet.getId(), tabletLocation);
                    }
                }
            }
        }
        result.setPartitions(partitions);
        result.setTablets(tablets);

        // build nodes
        TNodesInfo nodesInfo = GlobalStateMgr.getCurrentState().createNodesInfo(txnState.getComputeResource(),
                GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo());
        result.setNodes(nodesInfo.nodes);
        result.setStatus(new TStatus(OK));
        return result;
    }

    private static List<TExprNode> literalExprsToTExprNodes(List<LiteralExpr> values) {
        return values.stream()
                .map(value -> ExprToThrift
                        .treeToThrift(value).getNodes().get(0))
                .collect(Collectors.toList());
    }

    private static void buildPartitionInfo(OlapTable olapTable, List<TOlapTablePartition> partitions,
                                           Partition partition, TOlapTablePartition tPartition, TransactionState txnState) {
        PartitionInfo partitionInfo = olapTable.getPartitionInfo();
        if (partitionInfo.isRangePartition()) {
            RangePartitionInfo rangePartitionInfo = (RangePartitionInfo) olapTable.getPartitionInfo();
            Range<PartitionKey> range = rangePartitionInfo.getRange(partition.getId());
            int partColNum = rangePartitionInfo.getPartitionColumnsSize();
            // set start keys
            if (range.hasLowerBound() && !range.lowerEndpoint().isMinValue()) {
                for (int i = 0; i < partColNum; i++) {
                    tPartition.addToStart_keys(
                            ExprToThrift
                                    .treeToThrift(range.lowerEndpoint().getKeys().get(i)).getNodes().get(0));
                }
            }
            // set end keys
            if (range.hasUpperBound() && !range.upperEndpoint().isMaxValue()) {
                for (int i = 0; i < partColNum; i++) {
                    tPartition.addToEnd_keys(
                            ExprToThrift
                                    .treeToThrift(range.upperEndpoint().getKeys().get(i)).getNodes().get(0));
                }
            }
        } else if (partitionInfo instanceof ListPartitionInfo) {
            ListPartitionInfo listPartitionInfo = (ListPartitionInfo) olapTable.getPartitionInfo();
            List<List<TExprNode>> inKeysExprNodes = new ArrayList<>();

            List<List<LiteralExpr>> multiValues = listPartitionInfo.getMultiLiteralExprValues().get(partition.getId());
            if (multiValues != null && !multiValues.isEmpty()) {
                inKeysExprNodes = multiValues.stream()
                        .map(values -> values.stream()
                                .map(value -> ExprToThrift
                                        .treeToThrift(value).getNodes().get(0))
                                .collect(Collectors.toList()))
                        .collect(Collectors.toList());
                tPartition.setIn_keys(inKeysExprNodes);
            }

            List<LiteralExpr> values = listPartitionInfo.getLiteralExprValues().get(partition.getId());
            if (values != null && !values.isEmpty()) {
                inKeysExprNodes = values.stream()
                        .map(value -> Lists.newArrayList(value).stream()
                                .map(value1 -> ExprToThrift
                                        .treeToThrift(value1).getNodes().get(0))
                                .collect(Collectors.toList()))
                        .collect(Collectors.toList());
            }

            if (!inKeysExprNodes.isEmpty()) {
                tPartition.setIn_keys(inKeysExprNodes);
            }
        }

        List<Long> indexIds = Lists.newArrayList();
        PhysicalPartition physicalPartition = partition.getDefaultPhysicalPartition();
        for (MaterializedIndex index : physicalPartition.getLatestMaterializedIndices(MaterializedIndex.IndexExtState.ALL)) {
            tPartition.addToIndexes(OlapTableSink.createIndexTablets(index, olapTable.isRangeDistribution()));
            indexIds.add(index.getId());
        }
        partitions.add(tPartition);
        txnState.getPartitionNameToTPartition(olapTable.getId()).put(partition.getName(), tPartition);
        txnState.addPartitionLoadedIndexesWithoutLock(olapTable.getId(), physicalPartition.getId(), indexIds);
    }

    @Override
    public TGetTablesConfigResponse getTablesConfig(TGetTablesConfigRequest request) throws TException {
        return InformationSchemaDataSource.generateTablesConfigResponse(request);
    }

    @Override
    public TGetPartitionsMetaResponse getPartitionsMeta(TGetPartitionsMetaRequest request) throws TException {
        return InformationSchemaDataSource.generatePartitionsMetaResponse(request);
    }

    @Override
    public TGetPartitionAccessTimesResponse getPartitionAccessTimes(TGetPartitionAccessTimesRequest request)
            throws TException {
        TGetPartitionAccessTimesResponse response = new TGetPartitionAccessTimesResponse();
        PartitionAccessTimeMgr accessTimeMgr = GlobalStateMgr.getCurrentState().getPartitionAccessTimeMgr();
        Map<Long, Long> result = new HashMap<>();
        List<TPartitionAccessTimeTableRef> tables = request.getTables();
        // When access-time collection is disabled this FE contributes nothing; return an empty (OK) response
        // so a peer's aggregation still sees a successful reply.
        if (tables != null && Config.enable_collect_partition_access_time) {
            result.putAll(accessTimeMgr.getLocalAccessTimes(tables));
        }
        response.setPartition_id_to_access_time_ms(result);
        response.setStatus(new TStatus(TStatusCode.OK));
        return response;
    }

    @Override
    public TGetTablesInfoResponse getTablesInfo(TGetTablesInfoRequest request) throws TException {
        return TablesSystemTable.query(request);
    }

    /**
     * This RPC method does nothing. It is just for compatibility.
     * From the version 3.2, the resource usage is only maintained in the master FE, and isn't synchronized between FEs anymore.
     */
    @Override
    @Deprecated
    public TUpdateResourceUsageResponse updateResourceUsage(TUpdateResourceUsageRequest request) throws TException {
        TUpdateResourceUsageResponse res = new TUpdateResourceUsageResponse();
        TStatus status = new TStatus(TStatusCode.OK);
        res.setStatus(status);
        return res;
    }

    @Override
    public TGetWarehousesResponse getWarehouses(TGetWarehousesRequest request) throws TException {
        Map<Long, WarehouseInfo> warehouseToInfo = WarehouseInfosBuilder.makeBuilderFromMetricAndMgrs().build();
        List<TWarehouseInfo> warehouseInfos = warehouseToInfo.values().stream()
                .map(WarehouseInfo::toThrift)
                .collect(Collectors.toList());

        TGetWarehousesResponse res = new TGetWarehousesResponse();
        res.setStatus(new TStatus(OK));
        res.setWarehouse_infos(warehouseInfos);

        return res;
    }

    @Override
    public TGetQueryStatisticsResponse getQueryStatistics(TGetQueryStatisticsRequest request) throws TException {
        try {
            List<QueryStatisticsInfo> queryStatisticsInfos = QueryStatisticsInfo.makeListFromMetricsAndMgrs();
            List<TQueryStatisticsInfo> queryStatisticsThrift = queryStatisticsInfos
                    .stream()
                    .map(QueryStatisticsInfo::toThrift)
                    .collect(Collectors.toList());

            TGetQueryStatisticsResponse res = new TGetQueryStatisticsResponse();
            res.setStatus(new TStatus(OK));
            res.setQueryStatistics_infos(queryStatisticsThrift);

            return res;
        } catch (AnalysisException e) {
            throw new TException(e.getMessage());
        }
    }

    @Override
    public TMVReportEpochResponse mvReport(TMVMaintenanceTasks request) throws TException {
        LOG.warn("Ignore legacy mvReport request because {}: {}",
                MaterializedViewExceptions.unsupportedReasonForLegacyIncrementalMaintenance(), request);
        return new TMVReportEpochResponse();
    }

    @Override
    public TGetLoadsResult getLoads(TGetLoadsParams request) throws TException {
        LOG.debug("Recieve getLoads: {}", request);
        return LoadsSystemTable.query(request);
    }

    @Override
    public TGetTrackingLoadsResult getTrackingLoads(TGetLoadsParams request) throws TException {
        LOG.debug("Receive getTrackingLoads: {}", request);
        TGetTrackingLoadsResult result = new TGetTrackingLoadsResult();
        List<TTrackingLoadInfo> trackingLoadInfoList = Lists.newArrayList();

        // Since job_id is globally unique, when one job has been found, no need to go forward.
        if (request.isSetJob_id()) {
            RESULT:
            {
                // BROKER, INSERT
                LoadMgr loadManager = GlobalStateMgr.getCurrentState().getLoadMgr();
                LoadJob loadJob = loadManager.getLoadJob(request.getJob_id());
                if (loadJob != null) {
                    trackingLoadInfoList = convertLoadInfoList(request);
                    break RESULT;
                }

                // ROUTINE LOAD
                RoutineLoadMgr routineLoadManager = GlobalStateMgr.getCurrentState().getRoutineLoadMgr();
                RoutineLoadJob routineLoadJob = routineLoadManager.getJob(request.getJob_id());
                if (routineLoadJob != null) {
                    trackingLoadInfoList = convertRoutineLoadInfoList(request);
                    break RESULT;
                }

                // STREAM LOAD
                StreamLoadMgr streamLoadManager = GlobalStateMgr.getCurrentState().getStreamLoadMgr();
                AbstractStreamLoadTask streamLoadTask = streamLoadManager.getTaskById(request.getJob_id());
                if (streamLoadTask != null) {
                    trackingLoadInfoList = convertStreamLoadInfoList(request);
                }
            }
        } else {
            // iterate all types of loads to find the matching records
            trackingLoadInfoList.addAll(convertLoadInfoList(request));
            trackingLoadInfoList.addAll(convertRoutineLoadInfoList(request));
            trackingLoadInfoList.addAll(convertStreamLoadInfoList(request));
        }

        result.setTrackingLoads(trackingLoadInfoList);
        LOG.debug("get tracking load jobs size: {}", trackingLoadInfoList.size());
        return result;
    }

    private List<TTrackingLoadInfo> convertLoadInfoList(TGetLoadsParams request) throws TException {
        TGetLoadsResult loadsResult = getLoads(request);
        List<TLoadInfo> loads = loadsResult.loads;
        if (loads == null) {
            return Lists.newArrayList();
        }
        return loads.stream().map(load -> convertToTrackingLoadInfo(load.getJob_id(),
                        load.getDb(), load.getLabel(), load.getType(), load.getUrl()))
                .collect(Collectors.toList());
    }

    private List<TTrackingLoadInfo> convertRoutineLoadInfoList(TGetLoadsParams request) throws TException {
        TGetRoutineLoadJobsResult loadsResult = getRoutineLoadJobs(request);
        List<TRoutineLoadJobInfo> loads = loadsResult.loads;
        if (loads == null) {
            return Lists.newArrayList();
        }
        return loads.stream().map(load -> convertToTrackingLoadInfo(load.getId(),
                        load.getDb_name(), load.getName(), EtlJobType.ROUTINE_LOAD.name(), load.getError_log_urls()))
                .collect(Collectors.toList());
    }

    private List<TTrackingLoadInfo> convertStreamLoadInfoList(TGetLoadsParams request) throws TException {
        TGetStreamLoadsResult loadsResult = getStreamLoads(request);
        List<TStreamLoadInfo> loads = loadsResult.loads;
        if (loads == null) {
            return Lists.newArrayList();
        }
        return loads.stream().map(load -> convertToTrackingLoadInfo(load.getId(),
                        load.getDb_name(), load.getLabel(), EtlJobType.STREAM_LOAD.name(), load.getTracking_url()))
                .collect(Collectors.toList());
    }

    private TTrackingLoadInfo convertToTrackingLoadInfo(long jobId, String dbName, String label, String type, String url) {
        TTrackingLoadInfo trackingLoad = new TTrackingLoadInfo();
        trackingLoad.setJob_id(jobId);
        trackingLoad.setDb(dbName);
        trackingLoad.setLabel(label);
        trackingLoad.setLoad_type(type);
        if (url != null) {
            if (url.contains(",")) {
                trackingLoad.setUrls(Arrays.asList(url.split(",")));
            } else {
                trackingLoad.addToUrls(url);
            }
        }
        return trackingLoad;
    }

    @Override
    public TGetRoutineLoadJobsResult getRoutineLoadJobs(TGetLoadsParams request) throws TException {
        LOG.debug("Receive getRoutineLoadJobs: {}", request);
        TGetRoutineLoadJobsResult result = new TGetRoutineLoadJobsResult();
        RoutineLoadMgr routineLoadManager = GlobalStateMgr.getCurrentState().getRoutineLoadMgr();
        ConnectContext caller = LoadJobVisibility.callerOf(request);
        List<TRoutineLoadJobInfo> loads = Lists.newArrayList();
        try {
            if (request.isSetJob_id()) {
                RoutineLoadJob job = routineLoadManager.getJob(request.getJob_id());
                if (job != null) {
                    addRoutineLoadJobInfo(loads, caller, job);
                }
            } else {
                List<RoutineLoadJob> loadJobList;
                if (request.isSetDb()) {
                    if (request.isSetLabel()) {
                        loadJobList = routineLoadManager.getJob(request.getDb(), request.getLabel(), true);
                    } else {
                        loadJobList = routineLoadManager.getJob(request.getDb(), null, true);
                    }
                } else {
                    if (request.isSetLabel()) {
                        loadJobList = routineLoadManager.getJob(null, request.getLabel(), true);
                    } else {
                        loadJobList = routineLoadManager.getJob(null, null, true);
                    }
                }
                for (RoutineLoadJob job : loadJobList) {
                    addRoutineLoadJobInfo(loads, caller, job);
                }
            }
            result.setLoads(loads);
        } catch (MetaNotFoundException e) {
            LOG.warn("Failed to getRoutineLoadJobs", e);
            throw new TException();
        }
        return result;
    }

    @Override
    public TGetStreamLoadsResult getStreamLoads(TGetLoadsParams request) throws TException {
        LOG.debug("Receive getStreamLoads: {}", request);
        TGetStreamLoadsResult result = new TGetStreamLoadsResult();
        StreamLoadMgr loadManager = GlobalStateMgr.getCurrentState().getStreamLoadMgr();
        ConnectContext caller = LoadJobVisibility.callerOf(request);
        List<TStreamLoadInfo> loads = Lists.newArrayList();
        try {
            if (request.isSetJob_id()) {
                long jobId = request.getJob_id();
                if (LoadJobVisibility.isEnabled()) {
                    // A statement of a multi-statement transaction is authorized with the transaction.
                    AbstractStreamLoadTask task = loadManager.getRegisteredTaskById(jobId);
                    if (task != null) {
                        for (VisibleTask visibleTask : LoadJobVisibility.visibleTasks(caller, task)) {
                            if (task.getId() == jobId || visibleTask.task().getId() == jobId) {
                                addStreamLoadInfos(loads, visibleTask);
                            }
                        }
                    }
                } else {
                    AbstractStreamLoadTask task = loadManager.getTaskById(jobId);
                    if (task != null) {
                        addStreamLoadInfos(loads, caller, task);
                    }
                }
            } else {
                List<AbstractStreamLoadTask> streamLoadTaskList = loadManager.getTaskByName(request.getLabel());
                if (streamLoadTaskList != null) {
                    for (AbstractStreamLoadTask task : streamLoadTaskList) {
                        addStreamLoadInfos(loads, caller, task);
                    }
                }
            }
            result.setLoads(loads);
        } catch (Exception e) {
            LOG.warn("Failed to getStreamLoads", e);
        }
        return result;
    }

    private static void addRoutineLoadJobInfo(List<TRoutineLoadJobInfo> loads, ConnectContext caller,
                                              RoutineLoadJob job) {
        // With the rule off the views check nothing, as before it.
        LoadJobVisibility.Access access = LoadJobVisibility.isEnabled() ? LoadJobVisibility.accessOf(caller, job)
                : LoadJobVisibility.Access.FULL;
        if (access != LoadJobVisibility.Access.NONE) {
            TRoutineLoadJobInfo info = job.toThrift();
            loads.add(access == LoadJobVisibility.Access.FULL ? info : LoadJobRedaction.redact(info));
        }
    }

    private static void addStreamLoadInfos(List<TStreamLoadInfo> loads, ConnectContext caller,
                                           AbstractStreamLoadTask task) {
        List<VisibleTask> visibleTasks = LoadJobVisibility.isEnabled() ? LoadJobVisibility.visibleTasks(caller, task)
                : LoadJobVisibility.allTasksInFull(task);
        for (VisibleTask visibleTask : visibleTasks) {
            addStreamLoadInfos(loads, visibleTask);
        }
    }

    private static void addStreamLoadInfos(List<TStreamLoadInfo> loads, VisibleTask visibleTask) {
        for (TStreamLoadInfo info : visibleTask.task().toStreamLoadThrift()) {
            boolean full = visibleTask.access() == LoadJobVisibility.Access.FULL;
            loads.add(full ? info : LoadJobRedaction.redact(info));
        }
    }

    @Override
    public TGetTabletScheduleResponse getTabletSchedule(TGetTabletScheduleRequest request) throws TException {
        TGetTabletScheduleResponse response = GlobalStateMgr.getCurrentState().getTabletScheduler().getTabletSchedule(request);
        LOG.info("getTabletSchedule: {} return {} TabletSchedule", request, response.getTablet_schedulesSize());
        return response;
    }

    @Override
    public TGetFeThreadsResponse getFeThreads(TGetFeThreadsRequest request) throws TException {
        return FeThreadsSystemTable.generateFeThreadsResponse(request);
    }

    @Override
    public TGetRoleEdgesResponse getRoleEdges(TGetRoleEdgesRequest request) {
        return RoleEdges.getRoleEdges(request);
    }

    @Override
    public TGetGrantsToRolesOrUserResponse getGrantsTo(TGetGrantsToRolesOrUserRequest request) {
        return GrantsTo.getGrantsTo(request);
    }

    @Override
    public TRequireSlotResponse requireSlotAsync(TRequireSlotRequest request) throws TException {
        LogicalSlot slot = LogicalSlot.fromThrift(request.getSlot());
        GlobalStateMgr.getCurrentState().getSlotManager().requireSlotAsync(slot);

        return new TRequireSlotResponse();
    }

    @Override
    public TFinishSlotRequirementResponse finishSlotRequirement(TFinishSlotRequirementRequest request) throws TException {
        Status status = GlobalStateMgr.getCurrentState().getGlobalSlotProvider()
                .finishSlotRequirement(request.getSlot_id(), request.getPipeline_dop(), new Status(request.getStatus()));

        TFinishSlotRequirementResponse res = new TFinishSlotRequirementResponse();
        res.setStatus(status.toThrift());

        return res;
    }

    @Override
    public TReleaseSlotResponse releaseSlot(TReleaseSlotRequest request) throws TException {
        long warehouseId = request.getWarehouse_id();
        TUniqueId slotId = request.getSlot_id();
        GlobalStateMgr.getCurrentState().getSlotManager().releaseSlotAsync(warehouseId, slotId);

        TStatus tstatus = new TStatus(OK);
        TReleaseSlotResponse res = new TReleaseSlotResponse();
        res.setStatus(tstatus);

        return res;
    }

    @Override
    public TGetDictQueryParamResponse getDictQueryParam(TGetDictQueryParamRequest request) throws TException {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(request.getDb_name());
        if (db == null) {
            throw new SemanticException("Database %s is not found", request.getDb_name());
        }
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), request.getTable_name());
        if (table == null) {
            throw new SemanticException("dict table %s is not found", request.getTable_name());
        }
        if (!(table instanceof OlapTable)) {
            throw new SemanticException("dict table type is not OlapTable, type=" + table.getClass());
        }
        OlapTable dictTable = (OlapTable) table;
        TupleDescriptor tupleDescriptor = new TupleDescriptor(TupleId.createGenerator().getNextId());
        IdGenerator<SlotId> slotIdIdGenerator = SlotId.createGenerator();

        for (Column column : dictTable.getBaseSchema()) {
            SlotDescriptor slotDescriptor = new SlotDescriptor(slotIdIdGenerator.getNextId(), tupleDescriptor);
            slotDescriptor.setColumn(column);
            slotDescriptor.setIsMaterialized(true);
            tupleDescriptor.addSlot(slotDescriptor);
        }

        TGetDictQueryParamResponse response = new TGetDictQueryParamResponse();
        response.setSchema(OlapTableSink.createSchema(db.getId(), dictTable, tupleDescriptor, null));
        try {
            List<Long> allPartitions = dictTable.getAllPartitionIds();
            TOlapTablePartitionParam partitionParam = OlapTableSink.createPartition(
                    db.getId(), dictTable, tupleDescriptor, dictTable.supportedAutomaticPartition(),
                    dictTable.getAutomaticBucketSize(), allPartitions, null, null);
            response.setPartition(partitionParam);
            response.setLocation(OlapTableSink.createLocation(
                    dictTable, partitionParam, dictTable.enableReplicatedStorage(), null));
            // TODO(ComputeResource): support more better compute resource acquiring.
            response.setNodes_info(GlobalStateMgr.getCurrentState().createNodesInfo(WarehouseManager.DEFAULT_RESOURCE,
                    GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo()));
        } catch (StarRocksException e) {
            SemanticException semanticException = new SemanticException("build DictQueryParams error in dict_query_expr.");
            semanticException.initCause(e);
            throw semanticException;
        }
        return response;
    }

    @Override
    public TTableReplicationResponse startTableReplication(TTableReplicationRequest request) throws TException {
        return leaderImpl.startTableReplication(request);
    }

    @Override
    public TReportLakeCompactionResponse reportLakeCompaction(TReportLakeCompactionRequest request) throws TException {
        TReportLakeCompactionResponse resp = new TReportLakeCompactionResponse();
        if (GlobalStateMgr.getCurrentState().isLeader()) {
            CompactionMgr compactionMgr = GlobalStateMgr.getCurrentState().getCompactionMgr();
            resp.setValid(compactionMgr.existCompaction(request.getTxn_id()));
        } else {
            // if not leader, treat all compactions as valid in case compactions is cancelled in the middle
            resp.setValid(true);
        }
        return resp;
    }

    @Override
    public TListSessionsResponse listSessions(TListSessionsRequest request) throws TException {
        TListSessionsResponse response = new TListSessionsResponse();
        if (!request.isSetOptions()) {
            TStatus status = new TStatus(TStatusCode.INVALID_ARGUMENT);
            status.addToError_msgs("options must be set");
            response.setStatus(status);
            return response;
        }
        TListSessionsOptions options = request.options;
        if (options.isSetTemporary_table_only() && options.temporary_table_only) {
            TemporaryTableMgr temporaryTableMgr = GlobalStateMgr.getCurrentState().getTemporaryTableMgr();
            Set<UUID> sessions = ExecuteEnv.getInstance().getScheduler().listAllSessionsId();
            sessions.retainAll(temporaryTableMgr.listSessions().keySet());
            List<TSessionInfo> sessionInfos = new ArrayList<>();
            for (UUID session : sessions) {
                TSessionInfo sessionInfo = new TSessionInfo();
                sessionInfo.setSession_id(session.toString());
                sessionInfos.add(sessionInfo);
            }
            response.setStatus(new TStatus(TStatusCode.OK));
            response.setSessions(sessionInfos);
        } else {
            TStatus status = new TStatus(NOT_IMPLEMENTED_ERROR);
            status.addToError_msgs("only support temporary_table_only options now");
            response.setStatus(status);
        }
        return response;
    }

    @Override
    public TGetTemporaryTablesInfoResponse getTemporaryTablesInfo(TGetTemporaryTablesInfoRequest request)
            throws TException {
        return InformationSchemaDataSource.generateTemporaryTablesInfoResponse(request);
    }

    @Override
    public TReportFragmentFinishResponse reportFragmentFinish(TReportFragmentFinishParams request) throws TException {
        return QeProcessorImpl.INSTANCE.reportFragmentFinish(request);
    }

    @Override
    public TStartCheckpointResponse startCheckpoint(TStartCheckpointRequest request) throws TException {
        CheckpointWorker worker;
        if (request.is_global_state_mgr) {
            worker = GlobalStateMgr.getCurrentState().getCheckpointWorker();
        } else {
            worker = StarMgrServer.getCurrentState().getCheckpointWorker();
        }

        TStartCheckpointResponse response = new TStartCheckpointResponse();
        try {
            worker.setNextCheckpoint(request.getEpoch(), request.getJournal_id(), false,
                    request.isIgnore_node_busy());
            response.setStatus(new TStatus(OK));
            return response;
        } catch (CheckpointException e) {
            LOG.warn("set next checkpoint failed", e);
            // RESOURCE_BUSY tells the leader that this node is doing the other kind of checkpoint.
            TStatus status = new TStatus(e.isNodeBusy() ? TStatusCode.RESOURCE_BUSY : TStatusCode.CANCELLED);
            status.addToError_msgs(e.getMessage());
            response.setStatus(status);
            return response;
        }
    }

    @Override
    public TFinishCheckpointResponse finishCheckpoint(TFinishCheckpointRequest request) throws TException {
        TFinishCheckpointResponse response = new TFinishCheckpointResponse();
        if (!GlobalStateMgr.getCurrentState().isLeader()) {
            TStatus status = new TStatus(TStatusCode.CANCELLED);
            status.addToError_msgs("current node is not leader");
            response.setStatus(status);
            return response;
        }

        CheckpointController controller;
        if (request.is_global_state_mgr) {
            controller = GlobalStateMgr.getCurrentState().getCheckpointController();
        } else {
            controller = StarMgrServer.getCurrentState().getCheckpointController();
        }

        try {
            if (request.isIs_success()) {
                controller.finishCheckpoint(request.getJournal_id(), request.getNode_name(), null);
            } else {
                controller.cancelCheckpoint(request.getNode_name(), request.getMessage());
            }
            response.setStatus(new TStatus(OK));
            return response;
        } catch (CheckpointException e) {
            LOG.warn("finishCheckpoint failed", e);
            TStatus status = new TStatus(TStatusCode.CANCELLED);
            status.addToError_msgs(e.getMessage());
            response.setStatus(status);
            return response;
        }
    }

    public TListRecycleBinCatalogsResult listRecycleBinCatalogs(TListRecycleBinCatalogsParams params) throws TException {
        if (!params.isSetUser_ident()) {
            throw new TException("missed user_identity");
        }
        LOG.info("listRecycleBinCatalogs params={}", params);
        UserIdentity userIdentity = UserIdentityUtils.fromThrift(params.getUser_ident());
        if (!userIdentity.equals(UserIdentity.ROOT)) {
            throw new TException("operation can be executed only by root user");
        }
        TListRecycleBinCatalogsResult result = new TListRecycleBinCatalogsResult();
        List<List<String>> rowSet = GlobalStateMgr.getCurrentState().getRecycleBin().getCatalogRecycleBinInfo();

        for (List<String> record : rowSet) {
            TListRecycleBinCatalogsInfo info = new TListRecycleBinCatalogsInfo();
            info.setType(record.get(0));
            info.setName(record.get(1));
            if (!record.get(2).isEmpty()) {
                info.setDbid(Long.parseLong(record.get(2)));
            }
            if (!record.get(3).isEmpty()) {
                info.setTableid(Long.parseLong(record.get(3)));
            }
            if (!record.get(4).isEmpty()) {
                info.setPartitionid(Long.parseLong(record.get(4)));
            }
            info.setDroptime(Long.parseLong(record.get(5)));

            result.addToRecyclebin_catalogs(info);
        }

        return result;
    }

    @Override
    public TPartitionMetaResponse getPartitionMeta(TPartitionMetaRequest request) throws TException {
        TPartitionMetaResponse response = new TPartitionMetaResponse();
        if (!request.isSetTablet_ids() || request.getTablet_ids().isEmpty()) {
            String errMsg = "Invalid parameter from getPartitionMeta request, tablet_ids is required";
            LOG.info(errMsg);
            TStatus status = new TStatus(TStatusCode.INVALID_ARGUMENT);
            status.addToError_msgs(errMsg);
            response.setStatus(status);
            return response;
        }

        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        TabletInvertedIndex invertedIndex = globalStateMgr.getTabletInvertedIndex();

        Map<Long, TabletMeta> tabletMetas = new HashMap<>();
        List<Long> tabletIds = request.getTablet_ids();
        tabletIds.forEach(id -> tabletMetas.put(id, invertedIndex.getTabletMeta(id)));
        // build a list of the partitionMeta from the tabletMetaList
        List<TPartitionMeta> partitionMetaList = getPartitionMetaImpl(tabletMetas.values());
        if (partitionMetaList.isEmpty()) {
            TStatus status = new TStatus(TStatusCode.NOT_FOUND);
            response.setStatus(status);
            return response;
        }

        // build the index for partitionId -> offset of partitionMeta array
        Map<Long, Integer> partitionId2ArrayIndex = new HashMap<>();
        for (int i = 0; i < partitionMetaList.size(); ++i) {
            partitionId2ArrayIndex.put(partitionMetaList.get(i).getPartition_id(), i);
        }
        // build tabletId -> offset of partitionMeta array
        Map<Long, Integer> tabletIdMetaIndex = new HashMap<>();
        tabletMetas.forEach((key, value) -> {
            if (value != null) {
                long phyPartitionId = value.getPhysicalPartitionId();
                if (partitionId2ArrayIndex.containsKey(phyPartitionId)) {
                    tabletIdMetaIndex.put(key, partitionId2ArrayIndex.get(phyPartitionId));
                }
            }
        });
        response.setTablet_id_partition_meta_index(tabletIdMetaIndex);
        response.setPartition_metas(partitionMetaList);
        response.setStatus(new TStatus(OK));
        return response;
    }

    static List<TPartitionMeta> getPartitionMetaImpl(Collection<TabletMeta> tabletMetas) {
        List<TPartitionMeta> result = new ArrayList<>();
        Set<Long> donePartitionIds = new HashSet<>();
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        for (TabletMeta tabletMeta : tabletMetas) {
            if (tabletMeta == null) {
                continue;
            }
            long partitionId = tabletMeta.getPhysicalPartitionId();
            if (donePartitionIds.contains(partitionId)) {
                continue;
            }
            long dbId = tabletMeta.getDbId();
            long tableId = tabletMeta.getTableId();

            Locker locker = new Locker();
            locker.lockTableWithIntensiveDbLock(dbId, tableId, LockType.READ);
            try {
                Database db = metastore.getDb(dbId);
                if (db == null) {
                    donePartitionIds.add(partitionId);
                    continue;
                }
                Table table = db.getTable(tableId);
                if (table == null) {
                    donePartitionIds.add(partitionId);
                    continue;
                }
                OlapTable olapTable = (OlapTable) table;
                PhysicalPartition physicalPartition = olapTable.getPhysicalPartition(partitionId);
                if (physicalPartition == null) {
                    donePartitionIds.add(partitionId);
                    continue;
                }
                long parentPartitionId = physicalPartition.getParentId();
                Partition partition = olapTable.getPartition(parentPartitionId);
                if (partition == null) {
                    donePartitionIds.add(partitionId);
                    continue;
                }
                TPartitionMeta partitionMeta = new TPartitionMeta();
                partitionMeta.setPartition_id(partitionId);
                partitionMeta.setPartition_name(partition.getName());
                partitionMeta.setState(partition.getState().name());
                partitionMeta.setVisible_version(physicalPartition.getVisibleVersion());
                partitionMeta.setVisible_time(physicalPartition.getVisibleVersionTime());
                partitionMeta.setNext_version(physicalPartition.getNextVersion());
                partitionMeta.setIs_temp(olapTable.isTempPartition(parentPartitionId));
                result.add(partitionMeta);
                donePartitionIds.add(partitionId);
            } finally {
                locker.unLockTableWithIntensiveDbLock(dbId, tableId, LockType.READ);
            }
        }
        return result;
    }

    @Override
    public TClusterSnapshotsResponse getClusterSnapshotsInfo(TClusterSnapshotsRequest params) {
        return GlobalStateMgr.getCurrentState().getClusterSnapshotMgr().getAllSnapshotsInfo();
    }

    @Override
    public TClusterSnapshotJobsResponse getClusterSnapshotJobsInfo(TClusterSnapshotJobsRequest params) {
        return GlobalStateMgr.getCurrentState().getClusterSnapshotMgr().getAllSnapshotJobsInfo();
    }

    @Override
    public TGetApplicableRolesResponse getApplicableRoles(TGetApplicableRolesRequest request) throws TException {
        return InformationSchemaDataSource.generateApplicableRolesResp(request);
    }

    @Override
    public TGetKeywordsResponse getKeywords(TGetKeywordsRequest request) throws TException {
        return InformationSchemaDataSource.generateKeywordsResponse(request);
    }

    @Override
    public TGetWarehouseMetricsRespone getWarehouseMetrics(TGetWarehouseMetricsRequest request) throws TException {
        return WarehouseQueryQueueMetrics.build(request);
    }

    @Override
    public TGetWarehouseQueriesResponse getWarehouseQueries(TGetWarehouseQueriesRequest request) throws TException {
        return WarehouseQueryQueueMetrics.build(request);
    }

    @Override
    public TListConnectionResponse listConnections(TListConnectionRequest request) {
        TListConnectionResponse response = new TListConnectionResponse();

        ConnectContext context = new ConnectContext();
        UserIdentityUtils.setAuthInfoFromThrift(context, request.getAuth_info());

        String forUser = request.getFor_user();
        boolean showFull = request.isSetShow_full();

        List<ConnectContext.ThreadInfo> threadInfos = ExecuteEnv.getInstance().getScheduler()
                .listConnection(context, forUser);
        long nowMs = System.currentTimeMillis();
        for (ConnectContext.ThreadInfo info : threadInfos) {
            List<String> row = info.toRow(nowMs, showFull);
            if (row != null) {
                TConnectionInfo tConnectionInfo = getTConnectionInfo(row);
                response.addToConnections(tConnectionInfo);
            }
        }

        return response;
    }

    @Override
    public TUpdateFailPointResponse updateFailPointStatus(TUpdateFailPointRequest request) {
        TStatus status = new TStatus();
        if (FailPoint.isEnabled()) {
            // Not `request.isIs_enable()`: a pause request deliberately carries is_enable = false so
            // that an FE predating the pause field removes the policy instead of arming an ENABLE it
            // cannot honour. isArming() is what keeps a pause from being read as a removal here.
            if (TriggerPolicy.isArming(request)) {
                FailPoint.setTriggerPolicy(request.getName(), TriggerPolicy.fromThrift(request));
            } else {
                FailPoint.removeTriggerPolicy(request.getName());
            }
            status.setStatus_code(OK);
        } else {
            status.setStatus_code(SERVICE_UNAVAILABLE);
            status.setError_msgs(
                    Lists.newArrayList("fail point is not enabled, please start fe with --failpoint option"));
        }

        TUpdateFailPointResponse response = new TUpdateFailPointResponse();
        response.setStatus(status);
        return response;
    }

    @Override
    public TTabletReshardJobsResponse getTabletReshardJobsInfo(TTabletReshardJobsRequest params) {
        return GlobalStateMgr.getCurrentState().getTabletReshardJobMgr().getAllJobsInfo();
    }

    @NotNull
    private static TConnectionInfo getTConnectionInfo(List<String> row) {
        TConnectionInfo tConnectionInfo = new TConnectionInfo();
        tConnectionInfo.setConnection_id(row.get(0));
        tConnectionInfo.setUser(row.get(1));
        tConnectionInfo.setHost(row.get(2));
        tConnectionInfo.setDb(row.get(3));
        tConnectionInfo.setCommand(row.get(4));
        tConnectionInfo.setConnection_start_time(row.get(5));
        tConnectionInfo.setTime(row.get(6));
        tConnectionInfo.setState(row.get(7));
        tConnectionInfo.setInfo(row.get(8));
        tConnectionInfo.setIsPending(row.get(9));
        tConnectionInfo.setWarehouse(row.get(10));
        tConnectionInfo.setCngroup(row.get(11));
        return tConnectionInfo;
    }

    @Override
    public TBatchGetTableSchemaResponse getTableSchema(TBatchGetTableSchemaRequest batchRequest) {
        TBatchGetTableSchemaResponse batchResponse = new TBatchGetTableSchemaResponse();
        // Always set global status OK for now. Could use it for authentication/QoS, etc., in the future.
        batchResponse.setStatus(new TStatus(OK));
        if (batchRequest.isSetRequests()) {
            for (TGetTableSchemaRequest request : batchRequest.getRequests()) {
                TGetTableSchemaResponse response = TableSchemaService.getTableSchema(request);
                batchResponse.addToResponses(response);
            }
        }
        return batchResponse;
    }

    @Override
    public TBatchGetTabletMetadataResponse getTabletMetadata(
            TBatchGetTabletMetadataRequest batchRequest) {
        TBatchGetTabletMetadataResponse batchResponse = new TBatchGetTabletMetadataResponse();
        batchResponse.setStatus(new TStatus(OK));
        if (!batchRequest.isSetRequests() || batchRequest.getRequests().isEmpty()) {
            return batchResponse;
        }
        // The thrift type is a batch but only single-request payloads are accepted today.
        // A real batch implementation would have to take a read lock on every distinct
        // (db, table) covered by the batch and hold all of them for the full batch so that
        // sibling tablets observe one consistent snapshot. Otherwise a schema change
        // committing between two per-request locks would leave sibling responses with
        // mismatched schemas and CN would assemble inconsistent TabletMetadataPBs. The
        // grouping, lock-ordering (to avoid deadlocks against other DDL), and partial-failure
        // bookkeeping needed to do that correctly are not worth the complexity given that
        // the current CN caller packs exactly one request.
        // Keep the wire shape so a future change can lift the restriction; reject the
        // overflow case loudly until then.
        if (batchRequest.getRequests().size() > 1) {
            TStatus status = new TStatus(TStatusCode.NOT_IMPLEMENTED_ERROR);
            status.addToError_msgs("multi-request batches are not supported, got: "
                    + batchRequest.getRequests().size());
            batchResponse.setStatus(status);
            return batchResponse;
        }
        batchResponse.addToResponses(handleGetTabletMetadata(batchRequest.getRequests().get(0)));
        return batchResponse;
    }

    private TGetTabletMetadataResponse handleGetTabletMetadata(TGetTabletMetadataRequest request) {
        TGetTabletMetadataResponse response = new TGetTabletMetadataResponse();
        // Only version 1 (initial empty metadata) is supported today. Higher versions
        // would require returning rowsets and historical schemas, which are not yet
        // wired through this RPC.
        long version = request.isSetVersion() ? request.getVersion() : 1;
        if (version != 1) {
            TStatus status = new TStatus(TStatusCode.NOT_IMPLEMENTED_ERROR);
            status.addToError_msgs("only version 1 is supported, requested version: " + version);
            response.setStatus(status);
            return response;
        }
        long tableId = request.getTable_id();
        long partitionId = request.getPartition_id();
        long indexId = request.getIndex_id();

        long tabletId = request.getTablet_id();
        TabletMeta tabletMeta = GlobalStateMgr.getCurrentState().getTabletInvertedIndex().getTabletMeta(tabletId);
        if (tabletMeta == null) {
            TStatus status = new TStatus(TStatusCode.NOT_FOUND);
            status.addToError_msgs("tablet not found: " + tabletId);
            response.setStatus(status);
            return response;
        }
        long dbId = tabletMeta.getDbId();

        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(dbId, tableId);
        if (table == null) {
            TStatus status = new TStatus(TStatusCode.NOT_FOUND);
            status.addToError_msgs("table not found, db_id: " + dbId + ", table_id: " + tableId);
            response.setStatus(status);
            return response;
        }
        if (!table.isCloudNativeTableOrMaterializedView()) {
            TStatus status = new TStatus(TStatusCode.INTERNAL_ERROR);
            status.addToError_msgs("not a cloud native table, table_id: " + tableId);
            response.setStatus(status);
            return response;
        }
        OlapTable olapTable = (OlapTable) table;
        try (AutoCloseableLock ignore = new AutoCloseableLock(
                new Locker(), dbId, Collections.singletonList(tableId), LockType.READ)) {
            PhysicalPartition partition = olapTable.getPhysicalPartition(partitionId);
            if (partition == null) {
                TStatus status = new TStatus(TStatusCode.NOT_FOUND);
                status.addToError_msgs("partition not found: " + partitionId);
                response.setStatus(status);
                return response;
            }

            MaterializedIndex index = partition.getIndex(indexId);
            if (index == null) {
                TStatus status = new TStatus(TStatusCode.NOT_FOUND);
                status.addToError_msgs("index not found: " + indexId);
                response.setStatus(status);
                return response;
            }

            MaterializedIndexMeta indexMeta = olapTable.getIndexMetaByMetaId(index.getMetaId());
            if (indexMeta == null) {
                TStatus status = new TStatus(TStatusCode.NOT_FOUND);
                status.addToError_msgs("index meta not found for metaId: " + index.getMetaId());
                response.setStatus(status);
                return response;
            }

            TCloudTabletMeta meta = new TCloudTabletMeta();
            meta.setTablet_id(tabletId);

            long indexMetaId = index.getMetaId();
            SchemaInfo schemaInfo = SchemaInfo.fromMaterializedIndex(olapTable, indexMetaId, indexMeta);
            meta.setSchema(schemaInfo.toTabletSchema());

            meta.setEnable_persistent_index(olapTable.enablePersistentIndex());
            if (olapTable.getPersistentIndexType() != null) {
                meta.setPersistent_index_type(olapTable.getPersistentIndexType());
            }
            meta.setCompaction_strategy(olapTable.getCompactionStrategy());
            FlatJsonConfig flatJsonConfig = olapTable.getFlatJsonConfig();
            if (flatJsonConfig != null) {
                meta.setFlat_json_config(flatJsonConfig.toTFlatJsonConfig());
            }
            if (olapTable.getCompressionType() != null) {
                meta.setCompression_type(olapTable.getCompressionType());
            }
            meta.setCompression_level(olapTable.getCompressionLevel());

            // tablet_ranges holds all tablets' ranges in this index, only for range distribution
            if (olapTable.isRangeDistribution()) {
                Map<Long, TTabletRange> tabletRanges = new HashMap<>();
                for (Tablet tablet : index.getTablets()) {
                    if (tablet.getRange() != null) {
                        tabletRanges.put(tablet.getId(), tablet.getRange().toThrift());
                    }
                }
                if (!tabletRanges.isEmpty()) {
                    meta.setTablet_ranges(tabletRanges);
                }
            }

            meta.setGtid(0);

            response.setMeta(meta);
            response.setStatus(new TStatus(TStatusCode.OK));
        } catch (Exception e) {
            TStatus status = new TStatus(TStatusCode.INTERNAL_ERROR);
            status.addToError_msgs("failed to get tablet metadata, table_id: " + tableId
                    + ", partition_id: " + partitionId + ", index_id: " + indexId
                    + ", error: " + e.getMessage());
            response.setStatus(status);
        }
        return response;
    }

    private static class CreatePartitionMetrics {
        private static final long SLOW_THRESHOLD_NS = 1_000_000_000L; // 1 second

        private final long startTimeNs;
        private long lastTimestampNs;
        private long validateRequestNs;
        private long generatePartitionNamesNs;
        private long validateTxnStateNs;
        private long fastPathCheckNs;
        private long buildRequestKeyNs;
        private long waitForOtherRequestNs;
        private long acquireLocksNs;
        private long doubleCheckNs;
        private long createPartitionsNs;
        private long releaseLocksNs;
        private long buildResponseNs;
        private long totalNs;
        private boolean isCreator;
        private boolean isFastPath;
        private boolean isWaitTimeout;
        private int partitionCount;

        public CreatePartitionMetrics() {
            long now = System.nanoTime();
            this.startTimeNs = now;
            this.lastTimestampNs = now;
        }

        private long lap() {
            long now = System.nanoTime();
            long elapsed = now - lastTimestampNs;
            lastTimestampNs = now;
            return elapsed;
        }

        public void recordValidateRequest() {
            this.validateRequestNs = lap();
        }

        public void recordGeneratePartitionNames(int count) {
            this.generatePartitionNamesNs = lap();
            this.partitionCount = count;
        }

        public void recordValidateTxnState() {
            this.validateTxnStateNs = lap();
        }

        public void recordFastPathCheck(boolean isFastPath) {
            this.fastPathCheckNs = lap();
            this.isFastPath = isFastPath;
        }

        public void recordBuildRequestKey() {
            this.buildRequestKeyNs = lap();
        }

        public void recordWaitForOtherRequest(boolean isCreator, boolean isWaitTimeout) {
            this.waitForOtherRequestNs = lap();
            this.isCreator = isCreator;
            this.isWaitTimeout = isWaitTimeout;
        }

        public void recordAcquireLocks() {
            this.acquireLocksNs = lap();
        }

        public void recordDoubleCheck() {
            this.doubleCheckNs = lap();
        }

        public void recordCreatePartitions() {
            this.createPartitionsNs = lap();
        }

        public void recordReleaseLocks() {
            this.releaseLocksNs = lap();
        }

        public void recordBuildResponse() {
            this.buildResponseNs = lap();
        }

        public void finish() {
            this.totalNs = System.nanoTime() - startTimeNs;
        }

        public boolean isSlow() {
            return totalNs >= SLOW_THRESHOLD_NS;
        }

        private static double nsToMs(long ns) {
            return ns / 1_000_000.0;
        }

        public String toLogString(TCreatePartitionRequest request) {
            StringBuilder sb = new StringBuilder();
            sb.append("CreatePartition metrics: ");
            sb.append("txn_id=").append(request.getTxn_id());
            sb.append(", db_id=").append(request.getDb_id());
            sb.append(", table_id=").append(request.getTable_id());
            sb.append(", partition_count=").append(partitionCount);
            sb.append(", is_temp=").append(request.isSetIs_temp() && request.isIs_temp());
            sb.append(", is_creator=").append(isCreator);
            sb.append(", is_fast_path=").append(isFastPath);
            sb.append(", is_wait_timeout=").append(isWaitTimeout);
            // Timing fields are logged in actual execution order:
            // validate_request -> build_key -> wait_for_other -> (creator: generate_names ->
            //   validate_txn -> fast_path_check -> acquire_locks -> double_check ->
            //   create_partitions -> release_locks) -> build_response -> total
            sb.append(" | Timing(ms): ");
            sb.append("validate_request=").append(String.format("%.2f", nsToMs(validateRequestNs)));
            sb.append(", build_key=").append(String.format("%.2f", nsToMs(buildRequestKeyNs)));
            sb.append(", wait_for_other=").append(String.format("%.2f", nsToMs(waitForOtherRequestNs)));
            if (isCreator) {
                sb.append(", generate_names=").append(String.format("%.2f", nsToMs(generatePartitionNamesNs)));
                sb.append(", validate_txn=").append(String.format("%.2f", nsToMs(validateTxnStateNs)));
                sb.append(", fast_path_check=").append(String.format("%.2f", nsToMs(fastPathCheckNs)));
                if (!isFastPath) {
                    sb.append(", acquire_locks=").append(String.format("%.2f", nsToMs(acquireLocksNs)));
                    sb.append(", double_check=").append(String.format("%.2f", nsToMs(doubleCheckNs)));
                    sb.append(", create_partitions=").append(String.format("%.2f", nsToMs(createPartitionsNs)));
                    sb.append(", release_locks=").append(String.format("%.2f", nsToMs(releaseLocksNs)));
                }
            }
            sb.append(", build_response=").append(String.format("%.2f", nsToMs(buildResponseNs)));
            sb.append(", total=").append(String.format("%.2f", nsToMs(totalNs)));
            return sb.toString();
        }
    }
}
