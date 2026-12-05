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

package com.starrocks.qe;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableSet;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.common.InternalErrorCode;
import com.starrocks.common.QueryDumpLog;
import com.starrocks.common.QueryPlanLog;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.profile.Tracers;
import com.starrocks.common.util.DebugUtil;
import com.starrocks.common.util.LogUtil;
import com.starrocks.connector.ConnectorMetadata;
import com.starrocks.connector.exception.RemoteFileNotFoundException;
import com.starrocks.connector.starrocks.StarRocksRemoteScanSessionManager;
import com.starrocks.lake.LakeMetaVersionNotFoundException;
import com.starrocks.planner.DeltaLakeScanNode;
import com.starrocks.planner.HdfsScanNode;
import com.starrocks.planner.HudiScanNode;
import com.starrocks.planner.IcebergScanNode;
import com.starrocks.planner.OlapScanNode;
import com.starrocks.planner.RangeColocateUnalignedException;
import com.starrocks.planner.ScanNode;
import com.starrocks.rpc.RpcException;
import com.starrocks.server.CatalogMgr;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.StatementPlanner;
import com.starrocks.sql.ast.OriginStatement;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.optimizer.dump.DumpInfo;
import com.starrocks.sql.optimizer.dump.QueryDumpInfo;
import com.starrocks.sql.optimizer.dump.QueryDumper;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.thrift.TStatusCode;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.OptionalLong;
import java.util.Set;

public class ExecuteExceptionHandler {

    private static final Logger LOG = LogManager.getLogger(ExecuteExceptionHandler.class);

    private static final Set<String> SCHEMA_NOT_MATCH_ERROR = ImmutableSet.of("invalid field name");

    public static void handle(Exception e, RetryContext context) throws Exception {
        if (e instanceof RemoteFileNotFoundException) {
            handleRemoteFileNotFound((RemoteFileNotFoundException) e, context);
<<<<<<< HEAD
=======
            // Refreshing the metadata does not renew per-query credentials, and an Iceberg scan stays on the
            // snapshot it was planned at: its retry would list that snapshot's files again, the very ones an
            // expire or a drop-and-recreate removed. Such a plan is rebuilt, and its Iceberg tables are resolved
            // again: the statement still holds the version it was analyzed with, which the refresh replaced.
            if (carriesQueryScopedCredentials(context.execPlan) || scansIcebergTable(context.execPlan)) {
                markIcebergTablesStaleForPlanning(context.execPlan);
                rebuildExecPlan(e, context);
            }
>>>>>>> 096086b4d76... [BugFix][RB-2039] Keep Iceberg reads working after an external expire or drop-and-recreate (#72550)
        } else if (e instanceof RpcException) {
            handleRpcException((RpcException) e, context);
        } else if (e instanceof StarRocksException) {
            handleUserException((StarRocksException) e, context);
        } else if (e instanceof LakeMetaVersionNotFoundException) {
            handleLakeMetaVersionNotFound((LakeMetaVersionNotFoundException) e, context);
        } else if (e instanceof RangeColocateUnalignedException) {
            handleRangeColocateUnaligned((RangeColocateUnalignedException) e, context);
        } else {
            throw e;
        }
    }

    /**
     * Writes the COSTS plan to fe.plan.log when {@code log_plan_on_query_failure} is enabled
     * and the error type is listed in {@code plan_log_failure_types}.
     * Called from the finally block of {@code StmtExecutor.execute()} after error state is set.
     * Safe to call when {@code execPlan} is null (e.g. planning itself failed).
     */
    public static void logFailedQueryPlan(ExecPlan execPlan, ConnectContext connectContext,
                                          OriginStatement originStmt) {
        QueryState state = connectContext.getState();
        logFailedQueryPlan(execPlan, connectContext, originStmt,
                state.getErrorMessage(), state.getErrType());
    }

    /**
     * Same as above, but accepts explicit {@code errorMsg} and {@code errType}.
     * Used during retry handling (e.g. RpcException), where the context error state is not yet set.
     */
    public static void logFailedQueryPlan(ExecPlan execPlan, ConnectContext connectContext,
                                          OriginStatement originStmt, String errorMsg,
                                          QueryState.ErrType errType) {
        if (!shouldLog(errType, errorMsg)) {
            return;
        }
        // Write COSTS plan to fe.plan.log.
        // When enable_collect_query_detail_info is set to true, the plan will be recorded in the query
        // detail, and hence there is no need to log it here.
        if (Config.log_plan_on_query_failure && execPlan != null && connectContext.getQueryDetail() == null) {
            try {
                String sql = originStmt != null ? originStmt.originStmt : "";
                String queryId = DebugUtil.printId(connectContext.getQueryId());
                String plan = execPlan.getExplainStringForLog(TExplainLevel.COSTS);
                QueryPlanLog.getQueryPlan().log(String.format(
                        "Query failed. queryId=%s, errType=%s, error=%s, sql=%s\n%s",
                        queryId, errType, LogUtil.desensitizeText(errorMsg),
                        LogUtil.redactSqlForLog(sql, null), plan));
            } catch (Exception e) {
                LOG.warn("Failed to write plan to fe.plan.log", e);
            }
        }
        // Write query dump to fe.dump.log.
        // Two cases:
        //   1. DumpInfo already exists (session var enable_query_dump was set): write the full dump.
        //   2. DumpInfo is absent: re-plan the SQL with dump mode enabled to generate a full dump
        //      (FE-side planning only, no BE execution) with zero upfront overhead on normal queries.
        if (Config.dump_query_on_failure) {
            try {
                DumpInfo dumpInfo = connectContext.getDumpInfo();
                if (dumpInfo == null) {
                    dumpInfo = buildVirtualDump(connectContext, originStmt, errorMsg, execPlan != null);
                }
                if (dumpInfo instanceof QueryDumpInfo) {
                    String queryId = DebugUtil.printId(connectContext.getQueryId());
                    QueryDumpLog.getQueryDump().log(QueryDumper.toJson((QueryDumpInfo) dumpInfo, queryId));
                }
            } catch (Exception e) {
                LOG.warn("Failed to write query dump to fe.dump.log", e);
            }
        }
    }

    /**
     * Regenerates a full {@link QueryDumpInfo} by re-planning the failed query with dump mode enabled.
     * This re-runs only FE-side planning (no BE execution), so table schemas, column statistics,
     * and optimizer decisions are captured exactly as during the original query.
     *
     * <p>Re-planning is only attempted when {@code execPlanSucceeded} is true — i.e. the original
     * planning succeeded but execution failed. If planning itself failed, re-planning would hit the
     * same error again, so we skip it and return a minimal dump (SQL + error message only).
     */
    private static QueryDumpInfo buildVirtualDump(ConnectContext connectContext,
                                                  OriginStatement originStmt, String errorMsg,
                                                  boolean execPlanSucceeded) {
        String sql = originStmt != null ? originStmt.originStmt : "";
        QueryDumpInfo dump = new QueryDumpInfo(connectContext);
        dump.setOriginStmt(sql);
        dump.addException(errorMsg);
        if (sql.isEmpty() || !execPlanSucceeded) {
            // Planning failed originally; skip re-plan to avoid repeating the same error.
            return dump;
        }
        DumpInfo prevDumpInfo = connectContext.getDumpInfo();
        connectContext.setDumpInfo(dump);
        try {
            List<StatementBase> stmts = SqlParser.parse(sql, connectContext.getSessionVariable());
            int idx = originStmt.idx < stmts.size() ? originStmt.idx : 0;
            StatementPlanner.plan(stmts.get(idx), connectContext);
        } catch (Exception e) {
            LOG.debug("Re-plan for dump failed, dump will be partial", e);
        } finally {
            connectContext.setDumpInfo(prevDumpInfo);
        }
        return dump;
    }

    /**
     * Returns true if the failed query should be logged to fe.plan.log / fe.dump.log.
     * Triggers when either condition is met (OR logic):
     * 1. The error type is listed in {@code plan_log_failure_types}.
     * 2. The error message contains any keyword in {@code plan_log_error_keywords}
     * (case-insensitive substring match; ignored when the keyword list is empty).
     *
     * <p>ANALYSIS_ERR is always excluded — SQL syntax/semantic mistakes are user errors
     * and should never produce a plan dump, even if a keyword accidentally matches.
     */
    private static boolean shouldLog(QueryState.ErrType errType, String errorMsg) {
        // Hard-exclude user SQL mistakes regardless of any other config.
        if (errType == QueryState.ErrType.ANALYSIS_ERR) {
            return false;
        }
        if (Arrays.asList(Config.plan_log_failure_types).contains(errType.name())) {
            return true;
        }
        String[] keywords = Config.plan_log_error_keywords;
        if (keywords.length > 0 && errorMsg != null) {
            String lower = errorMsg.toLowerCase();
            for (String kw : keywords) {
                if (!kw.isEmpty() && lower.contains(kw.toLowerCase())) {
                    return true;
                }
            }
        }
        return false;
    }

    public static boolean isRetryableStatus(TStatusCode statusCode) {
        return statusCode == TStatusCode.REMOTE_FILE_NOT_FOUND
                || statusCode == TStatusCode.THRIFT_RPC_ERROR
                || statusCode == TStatusCode.LAKE_META_VERSION_NOT_FOUND;
    }

    // If modifications are made to the partition files of a Hive table by user,
    // such as through "insert overwrite partition", the Frontend couldn't be aware of these changes.
    // As a result, queries may use the file information cached in the FE for execution.
    // When the Backend cannot find the corresponding files, it returns a "Status::ACCESS_REMOTE_FILE_ERROR."
    // To handle this exception, we perform a retry. Before initiating the retry, we need to
    // refresh the metadata cache for the table and clear the query-level metadata cache.
    private static void handleRemoteFileNotFound(RemoteFileNotFoundException e, RetryContext context) {
        List<ScanNode> scanNodes = context.execPlan.getScanNodes();
        boolean existExternalCatalog = false;
        for (ScanNode scanNode : scanNodes) {
            Table table = null;
            if (scanNode instanceof HdfsScanNode) {
                table = ((HdfsScanNode) scanNode).getHiveTable();
            } else if (scanNode instanceof IcebergScanNode) {
                table = ((IcebergScanNode) scanNode).getIcebergTable();
            } else if (scanNode instanceof DeltaLakeScanNode) {
                table = ((DeltaLakeScanNode) scanNode).getDeltaLakeTable();
            } else if (scanNode instanceof HudiScanNode) {
                table = ((HudiScanNode) scanNode).getHudiTable();
            }
            if (table != null) {
                existExternalCatalog |= refreshExternalTableIfNeeded(table);
            }
        }
        if (!existExternalCatalog) {
            throw e;
        }
        Tracers.record(Tracers.Module.EXTERNAL, "HMS.RETRY", String.valueOf(context.retryTime + 1));
    }

    /**
     * Refreshes the connector metadata cache for an external catalog table.
     * Returns true if the table belongs to an external catalog and was refreshed.
     */
    private static boolean refreshExternalTableIfNeeded(Table table) {
        String catalogName = table.getCatalogName();
        if (!CatalogMgr.isExternalCatalog(catalogName)) {
            return false;
        }
        ConnectorMetadata metadata = GlobalStateMgr.getCurrentState().getMetadataMgr()
                .getOptionalMetadata(catalogName).get();
        // refresh catalog level metadata cache
        metadata.refreshTable(table.getCatalogDBName(), table, new ArrayList<>(), true);
        // clear query level metadata cache
        metadata.clear();
        return true;
    }

    /**
     * A BE could not read the lake tablet metadata object for the version one of its scan ranges carries.
     * That version is the partition version this query captured while planning, and it is not -- and in
     * the batch-publish case never will be -- materialized in object storage. Redelivering the existing
     * fragments is pointless because their scan ranges still name that version, so the statement goes
     * through the full planning flow again and picks up the partition's current visible version.
     *
     * <p>Whether the retry actually happens is still StmtExecutor's call: it only retries while nothing
     * has been sent to the client yet, which is the safety gate every query retry already honours.
     */
    private static void handleLakeMetaVersionNotFound(LakeMetaVersionNotFoundException e, RetryContext context)
            throws Exception {
        OptionalLong partitionId = e.getPartitionId();

        rebuildExecPlan(e, context);

        // The version the fresh plan picked for the same physical partition: with the failing version
        // gone, this is what the retry will read, so logging both ends makes a retry that keeps landing
        // on an unreadable version distinguishable from one that moved forward.
        OptionalLong replannedScanVersion = partitionId.isPresent()
                ? findScanVersion(context.execPlan, partitionId.getAsLong())
                : OptionalLong.empty();
        // Reports the replan, which has certainly happened by this point -- not the retry, which is
        // StmtExecutor's call afterwards and may still be refused because results are already on the
        // wire or the statement was cancelled. Whether a retry actually followed is visible from
        // StmtExecutor's own "retry N times" line for the same query id.
        LOG.warn("Lake metadata version not found, replanned. status={}, queryId={}, tabletId={}, " +
                        "partitionId={}, scanVersion={}, replannedScanVersion={}, attempt={}, error={}",
                TStatusCode.LAKE_META_VERSION_NOT_FOUND,
                DebugUtil.printId(context.connectContext.getExecutionId()),
                describe(e.getTabletId()), describe(partitionId), describe(e.getScanVersion()),
                describe(replannedScanVersion), context.retryTime + 1, e.getMessage());
        Tracers.record(Tracers.Module.SCHEDULER, "LakeMetaVersion.REPLAN",
                String.format("attempt=%d, partitionId=%s, scanVersion=%s, replannedScanVersion=%s",
                        context.retryTime + 1, describe(partitionId), describe(e.getScanVersion()),
                        describe(replannedScanVersion)));
    }

    /**
     * Returns the version {@code execPlan} assigned to {@code physicalPartitionId}, or empty when no
     * OlapScanNode in the plan scans that partition (it may have been pruned by the fresh plan).
     */
    @VisibleForTesting // package-private, not private: this JMockit version cannot fake private methods
    static OptionalLong findScanVersion(ExecPlan execPlan, long physicalPartitionId) {
        if (execPlan == null) {
            return OptionalLong.empty();
        }
        for (ScanNode scanNode : execPlan.getScanNodes()) {
            if (!(scanNode instanceof OlapScanNode)) {
                continue;
            }
            Long version = ((OlapScanNode) scanNode).getScanPartitionVersions().get(physicalPartitionId);
            if (version != null) {
                return OptionalLong.of(version);
            }
        }
        return OptionalLong.empty();
    }

    private static String describe(OptionalLong value) {
        return value.isPresent() ? String.valueOf(value.getAsLong()) : "unknown";
    }

    /**
     * A range-colocate scan's tablet-to-bucket assignment went stale between planning and scheduling (a tablet split
     * or merge published in between). The attempt failed before anything was deployed; a new plan uses the current
     * tablets, or a shuffle while the group is realigned. If the layout is still unaligned when the statement is
     * re-planned, the retries fail with the same error.
     */
    private static void handleRangeColocateUnaligned(RangeColocateUnalignedException e, RetryContext context)
            throws Exception {
        rebuildExecPlan(e, context);
        LOG.warn("Range colocate bucket assignment is stale, replanned. queryId={}, attempt={}, error={}",
                DebugUtil.printId(context.connectContext.getExecutionId()), context.retryTime + 1, e.getMessage());
        Tracers.record(Tracers.Module.SCHEDULER, "RangeColocate.REPLAN",
                String.format("attempt=%d, error=%s", context.retryTime + 1, e.getMessage()));
    }

    private static void handleRpcException(RpcException e, RetryContext context) throws Exception {
        ConnectContext connectContext = context.connectContext;
        // Log only on the first attempt to avoid duplicate entries during retries.
        // The plan is written to fe.plan.log; the inline plan is no longer written to fe.log
        // to keep it readable. If the query ultimately fails, the finally block in
        // StmtExecutor will log again with the latest rebuilt plan.
        if (context.retryTime == 0) {
            LOG.warn("Query cancelled by crash of backends or RpcException, [QueryId={}] [SQL={}]",
                    DebugUtil.printId(connectContext.getExecutionId()),
                    LogUtil.desensitizeSql(
                            context.parsedStmt.getOrigStmt() == null ? "" : context.parsedStmt.getOrigStmt().originStmt,
                            context.parsedStmt),
                    LogUtil.desensitize(e));
            logFailedQueryPlan(context.execPlan, connectContext,
                    context.parsedStmt.getOrigStmt(), e.getMessage(), QueryState.ErrType.INTERNAL_ERR);
        }
        // rebuild the exec plan in case the node is not available any more.
        rebuildExecPlan(e, context);
    }

<<<<<<< HEAD
    private static void rebuildExecPlan(Exception e, RetryContext context) throws Exception {
        try {
=======
    private static boolean carriesQueryScopedCredentials(ExecPlan execPlan) {
        return execPlan != null && ScanNode.anyCarriesQueryScopedCredentials(execPlan.getScanNodes());
    }

    private static void markIcebergTablesStaleForPlanning(ExecPlan execPlan) {
        if (execPlan == null) {
            return;
        }
        for (ScanNode scanNode : execPlan.getScanNodes()) {
            if (scanNode instanceof IcebergScanNode icebergScanNode) {
                IcebergTable table = icebergScanNode.getIcebergTable();
                if (CatalogMgr.isExternalCatalog(table.getCatalogName())) {
                    table.markStaleForPlanning();
                }
            }
        }
    }

    private static boolean scansIcebergTable(ExecPlan execPlan) {
        return execPlan != null && execPlan.getScanNodes().stream().anyMatch(IcebergScanNode.class::isInstance);
    }

    private static void rebuildExecPlan(Exception e, RetryContext context) throws Exception {
        try {
            // A remote StarRocks scan registers its session under the execution id and is started once per id: a
            // plan rebuilt under the failed attempt's id would never start its new remote scan.
            if (carriesQueryScopedCredentials(context.execPlan)
                    || StarRocksRemoteScanSessionManager.hasPreparedRemoteScans(context.connectContext)) {
                context.execPlan = context.planForNextAttempt();
                return;
            }
>>>>>>> 096086b4d76... [BugFix][RB-2039] Keep Iceberg reads working after an external expire or drop-and-recreate (#72550)
            context.execPlan = StatementPlanner.plan(context.parsedStmt, context.connectContext);
        } catch (Exception e1) {
            // encounter exception when re-plan, just log the new error but throw the original cause.
            if (LOG.isDebugEnabled()) {
                ConnectContext connectContext = context.connectContext;
                LOG.debug("encounter exception when retry, [QueryId={}] [SQL={}], ",
                        DebugUtil.printId(connectContext.getExecutionId()),
                        context.parsedStmt.getOrigStmt() == null ? "" :
                                context.parsedStmt.getOrigStmt().originStmt,
                        e1);
            }
            throw e;
        }
    }

    private static void handleUserException(StarRocksException e, RetryContext context) throws Exception {
        String msg = e.getMessage();
        if (context.parsedStmt instanceof QueryStatement) {
            for (String errMsg : SCHEMA_NOT_MATCH_ERROR) {
                if (msg.contains(errMsg)) {
                    rebuildExecPlan(e, context);
                    return;
                }
            }
            // if it is cancelled due to backend not alive, rebuild the plan and retry again
            if (e.getInternalErrorCode().equals(InternalErrorCode.CANCEL_NODE_NOT_ALIVE_ERR)) {
                rebuildExecPlan(e, context);
                return;
            }
        }
        throw e;
    }

    public static class RetryContext {
        private int retryTime;

        private ExecPlan execPlan;

        private ConnectContext connectContext;

        private StatementBase parsedStmt;

        public RetryContext(int retryTime, ExecPlan execPlan, ConnectContext connectContext,
                            StatementBase parsedStmt) {
            this.retryTime = retryTime;
            this.execPlan = execPlan;
            this.connectContext = connectContext;
            this.parsedStmt = parsedStmt;
        }

        public void prepareRetry() {
            List<ScanNode> scanNodes = execPlan.getScanNodes();
            for (ScanNode scanNode : scanNodes) {
                scanNode.prepareRetry();
            }
        }

        public ExecPlan getExecPlan() {
            return execPlan;
        }

        public void setRetryTime(int retryTime) {
            this.retryTime = retryTime;
        }
    }
}
