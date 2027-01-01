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

package com.starrocks.sql;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Stopwatch;
import com.google.common.base.Strings;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.ExternalOlapTable;
import com.starrocks.catalog.LogicalSinkMV;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.ResourceGroupClassifier;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.catalog.TableWriteTrait;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.DuplicatedRequestException;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReport;
import com.starrocks.common.FeConstants;
import com.starrocks.common.LabelAlreadyUsedException;
import com.starrocks.common.profile.Timer;
import com.starrocks.common.profile.Tracers;
import com.starrocks.common.util.LogUtil;
import com.starrocks.http.HttpConnectContext;
import com.starrocks.planner.PlanFragment;
import com.starrocks.planner.ResultSink;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.CatalogMgr;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.service.FrontendOptions;
import com.starrocks.sql.analyzer.Analyzer;
import com.starrocks.sql.analyzer.AnalyzerUtils;
import com.starrocks.sql.analyzer.Authorizer;
import com.starrocks.sql.analyzer.Field;
import com.starrocks.sql.analyzer.InsertAnalyzer;
import com.starrocks.sql.analyzer.InsertSourceRefresher;
import com.starrocks.sql.analyzer.PipeAnalyzer;
import com.starrocks.sql.analyzer.PlannerMetaLocker;
import com.starrocks.sql.analyzer.QueryAnalyzer;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.CreateTableAsSelectStmt;
import com.starrocks.sql.ast.DeleteStmt;
import com.starrocks.sql.ast.DmlStmt;
import com.starrocks.sql.ast.InsertStmt;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.ast.MergeIntoStmt;
import com.starrocks.sql.ast.QueryRelation;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.SubmitTaskStmt;
import com.starrocks.sql.ast.TableRef;
import com.starrocks.sql.ast.UpdateStmt;
import com.starrocks.sql.ast.ValuesRelation;
import com.starrocks.sql.ast.expression.ExprToSql;
import com.starrocks.sql.ast.pipe.CreatePipeStmt;
import com.starrocks.sql.common.ErrorType;
import com.starrocks.sql.common.MetaUtils;
import com.starrocks.sql.common.StarRocksPlannerException;
import com.starrocks.sql.common.UnsupportedException;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.Optimizer;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.OptimizerFactory;
import com.starrocks.sql.optimizer.OptimizerOptions;
import com.starrocks.sql.optimizer.OptimizerTraceUtil;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.base.ColumnRefSet;
import com.starrocks.sql.optimizer.base.PhysicalPropertySet;
import com.starrocks.sql.optimizer.statistics.StatisticsLoadBudget;
import com.starrocks.sql.optimizer.transformer.LogicalPlan;
import com.starrocks.sql.optimizer.transformer.MVTransformerContext;
import com.starrocks.sql.optimizer.transformer.RelationTransformer;
import com.starrocks.sql.optimizer.transformer.TransformerContext;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.sql.plan.PlanFragmentBuilder;
import com.starrocks.sql.plan.PlanningVersionRecheck;
import com.starrocks.sql.plan.RangeScanExecutionValidator;
import com.starrocks.sql.spm.SPMPlanner;
import com.starrocks.thrift.TAuthenticateParams;
import com.starrocks.thrift.TResultSinkType;
import com.starrocks.transaction.BeginTransactionException;
import com.starrocks.transaction.ExplicitTxnStatementValidator;
import com.starrocks.transaction.GlobalTransactionMgr;
import com.starrocks.transaction.RemoteTransactionMgr;
import com.starrocks.transaction.RunningTxnExceedException;
import com.starrocks.transaction.TransactionState;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.Type;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import static com.starrocks.qe.StmtExecutor.buildExplainString;

public class StatementPlanner {
    private static final Logger LOG = LogManager.getLogger(StatementPlanner.class);

    public static ExecPlan plan(StatementBase stmt, ConnectContext session) {
        if (session instanceof HttpConnectContext) {
            return plan(stmt, session, TResultSinkType.HTTP_PROTOCAL);
        } else if (session.isArrowFlightSql()) {
            return plan(stmt, session, TResultSinkType.ARROW_FLIGHT_PROTOCAL);
        }

        return plan(stmt, session, TResultSinkType.MYSQL_PROTOCAL);
    }

    public static ExecPlan plan(StatementBase stmt, ConnectContext session,
                                TResultSinkType resultSinkType) {
        if (stmt instanceof QueryStatement) {
            OptimizerTraceUtil.logQueryStatement("after parse:\n%s", (QueryStatement) stmt);
        } else if (stmt instanceof DmlStmt) {
            try {
                beginTransaction((DmlStmt) stmt, session);
            } catch (RunningTxnExceedException | LabelAlreadyUsedException | DuplicatedRequestException | AnalysisException |
                     BeginTransactionException e) {
                throw new SemanticException("fail to begin transaction. " + e.getMessage());
            }
        }

        boolean needWholePhaseLock = true;
        PlannerMetaLocker plannerMetaLocker = null;
        // 1. For all queries, we need db lock when analyze phase
        try (var guard = session.bindScope();
                var ignoredBudget = StatisticsLoadBudget.openScope(session)) {
            SPMPlanner spmPlanner = new SPMPlanner(session);
            stmt = spmPlanner.plan(stmt);

            plannerMetaLocker = new PlannerMetaLocker(session, stmt);
            // Analyze
            analyzeStatement(stmt, session, plannerMetaLocker);
            RangeScanExecutionValidator.validateStatement(stmt, session);

            // Whether planning will run off private snapshots is decided here, before the authorization
            // check, and when it will the snapshots are taken and the lock dropped first. The check is not
            // free for an external catalog that has an ExternalAccessController (Ranger et al.): to get the
            // pruned column list, ColumnPrivilege.check runs a whole rule-based optimization, and that asks
            // the connector for partitions, statistics and file lists. This lock protects none of that, so
            // there is no reason for it to be held across those round trips.
            PlanningSnapshot snapshot = takePlanningSnapshotAndUnlock(stmt, session, plannerMetaLocker);
            if (snapshot != null && stmt instanceof QueryStatement) {
                needWholePhaseLock = false;
            }

            // Authorization check
            if (!session.isBypassAuthorizerCheck()) {
                Authorizer.check(stmt, session);
            }
            if (stmt instanceof QueryStatement) {
                OptimizerTraceUtil.logQueryStatement("after analyze:\n%s", (QueryStatement) stmt);
            }

            // Note: we only could get the olap table after Analyzing phase
            if (stmt instanceof QueryStatement) {
                QueryStatement queryStmt = (QueryStatement) stmt;
                resultSinkType = queryStmt.hasOutFileClause() ? TResultSinkType.FILE : resultSinkType;
                ExecPlan plan;
                if (needWholePhaseLock) {
                    plan = createQueryPlan(queryStmt, session, resultSinkType);
                } else {
                    plan = createQueryPlanWithReTry(queryStmt, session, resultSinkType, plannerMetaLocker,
                            snapshot.planStartTime(), snapshot.originalOlapTables());
                }
                if (spmPlanner.getBaseline() != null) {
                    plan.setUseBaseline(spmPlanner.getBaseline().getId());
                }
                setOutfileSink(queryStmt, plan);
                setExplainToQueryDetail(plan, stmt, session, ResourceGroupClassifier.QueryType.SELECT);
                return plan;
            } else if (stmt instanceof InsertStmt) {
                ExecPlan plan = planInsertStmt(plannerMetaLocker, (InsertStmt) stmt, session, snapshot);
                setExplainToQueryDetail(plan, stmt, session, ResourceGroupClassifier.QueryType.INSERT);
                return plan;
            } else if (stmt instanceof UpdateStmt updateStmt) {
                return withExplainInQueryDetail(planDmlOffSnapshots(stmt, session, plannerMetaLocker, snapshot,
                        () -> new UpdatePlanner().plan(updateStmt, session)), stmt, session);
            } else if (stmt instanceof DeleteStmt deleteStmt) {
                return withExplainInQueryDetail(planDmlOffSnapshots(stmt, session, plannerMetaLocker, snapshot,
                        () -> new DeletePlanner().plan(deleteStmt, session)), stmt, session);
            } else if (stmt instanceof MergeIntoStmt mergeIntoStmt) {
                return withExplainInQueryDetail(planDmlOffSnapshots(stmt, session, plannerMetaLocker, snapshot,
                        () -> new MergeIntoPlanner().plan(mergeIntoStmt, session)), stmt, session);
            }
        } catch (OutOfMemoryError e) {
            LOG.warn("planner out of memory, sql is:" +
                    LogUtil.redactSqlForLog(stmt.getOrigStmt().getOrigStmt(), stmt));
            throw e;
        } catch (Throwable e) {
            if (stmt instanceof DmlStmt) {
                //If it is an explicit transaction, the transaction will not be aborted automatically.
                if (session.getTxnId() == 0) {
                    abortTransaction((DmlStmt) stmt, session, e.getMessage());
                }
            }
            throw e;
        } finally {
            if (needWholePhaseLock && plannerMetaLocker != null) {
                unLock(plannerMetaLocker);
            }
            // Whatever the pre-pass captured belongs to this statement only: anything expansion did not
            // consume (a view behind a branch that was never reached, a body the "still current" check
            // rejected) must not be offered to the next one. Same for a write target the analyzer did not
            // come to collect -- a statement that failed before it reached its target, say.
            session.getPreResolvedState().clear();
            GlobalStateMgr.getCurrentState().getMetadataMgr().removeQueryMetadata();
        }

        return null;
    }

    // Under enable_sql_desensitize_in_log, StmtExecutor#handleExplainStmt keeps the planning-time plan in the query
    // detail instead of the client's copy; queries and INSERT record one above, so EXPLAIN on these DMLs does too.
    private static ExecPlan withExplainInQueryDetail(ExecPlan plan, StatementBase stmt, ConnectContext session) {
        if (stmt.isExplain() && Config.enable_sql_desensitize_in_log && session.getQueryDetail() != null) {
            if (plan == null) {
                // DELETE run by DeleteHandler has no plan
                session.getQueryDetail().setExplain("PLAN NOT AVAILABLE\n");
            } else {
                setExplainToQueryDetail(plan, stmt, session, ResourceGroupClassifier.QueryType.INSERT);
            }
        }
        return plan;
    }

    /**
     * Generate a query plan for query detail.
     * Explaining internal table is very quick, we prefer to use EXPLAIN COSTS.
     * But explaining external table is expensive, may need to access lots of metadata, so have to use EXPLAIN.
     *
     * <p> NOTE that `buildExplainString` will access table metadata, so need be called in the critical section of the lock.
     */
    private static void setExplainToQueryDetail(ExecPlan plan, StatementBase stmt, ConnectContext session,
                                                ResourceGroupClassifier.QueryType queryType) {
        if (plan == null || session.getQueryDetail() == null) {
            return;
        }

        StatementBase.ExplainLevel level = AnalyzerUtils.hasExternalTables(stmt) ?
                StatementBase.ExplainLevel.defaultValue() :
                StatementBase.ExplainLevel.parse(Config.query_detail_explain_level);
        // the plan quotes literal values, which enable_sql_desensitize_in_log keeps out of query details
        String explain = Config.enable_sql_desensitize_in_log
                ? ExprToSql.withDigestedLiterals(() -> buildExplainString(plan, stmt, session, queryType, level))
                : buildExplainString(plan, stmt, session, queryType, level);
        session.getQueryDetail().setExplain(explain);
    }

    /**
     * Analyze the statement.
     * 1. Optimization for INSERT-SELECT: if the SELECT doesn't need the lock, we can defer the lock acquisition
     * after analyzing the SELECT. That can help the case which SELECT is a time-consuming external table access.
     */
    @VisibleForTesting
    protected static boolean analyzeStatement(StatementBase statement, ConnectContext session,
                                              PlannerMetaLocker locker) {
        boolean deferredLock = false;
        Runnable takeLock = () -> {
            // By now the pre-pass below has resolved the external tables, outside the lock; what their policies
            // read can join the lock set before it is taken.
            locker.addTablesReadByExternalTablePolicies(session, statement);
            try (Timer lockerTime = Tracers.watchScope("Lock")) {
                lock(locker);
            }
        };
        try (Timer ignored = Tracers.watchScope("Analyzer")) {
            InsertStmt insertStmt = null;
            if (statement instanceof SubmitTaskStmt submitTaskStmt && submitTaskStmt.getInsertStmt() != null) {
                insertStmt = ((SubmitTaskStmt) statement).getInsertStmt();
            } else if (statement instanceof InsertStmt) {
                insertStmt = (InsertStmt) statement;
            }
            if (insertStmt != null) {
                Map<Long, Database> dbs = Maps.newHashMap();
                Map<Long, Set<Long>> tables = Maps.newHashMap();
                PlannerMetaLocker.collectTablesNeedLock(insertStmt.getQueryStatement(), session, dbs, tables);

                // If SELECT contains files() table function, resolve files() without lock but analyze normal tables
                // under lock. So:
                // - files() present AND normal tables present: pre-analyze files() without lock, then lock and analyze
                //   the whole statement under lock (no overall deferred lock).
                // - files() present AND no normal tables to lock: safe to use overall deferred lock path.
                boolean hasFileTableFunction =
                        !AnalyzerUtils.collectFileTableFunctionRelation(insertStmt.getQueryStatement()).isEmpty();
                boolean hasNormalTablesToLock = !tables.isEmpty();

                if (hasFileTableFunction && hasNormalTablesToLock) {
                    // Pre-analyze files() without lock to fetch schema via BE RPC
                    new QueryAnalyzer(session).analyzeFilesOnly(insertStmt.getQueryStatement());
                    // We will take lock and run full analyze below (no deferred lock)
                    deferredLock = false;
                } else if (hasFileTableFunction || tables.isEmpty() || FeConstants.runningUnitTest) {
                    // Only files() or no tables at all: allow deferred lock
                    deferredLock = true;
                }

                // This external-table-only pre-pass is orthogonal to deferredLock.
                // Even when the statement still needs the normal locked analyzer path,
                // we can pre-resolve or pre-refresh external source tables here so slow
                // connector/filesystem metadata I/O does not remain on the lock critical path.
                if (Config.enable_experimental_external_table_preparse ||
                        session.getSessionVariable().isEnableInsertSelectExternalAutoRefresh()) {
                    new QueryAnalyzer(session).analyzeExternalTablesOnly(statement,
                            session.getSessionVariable().isEnableInsertSelectExternalAutoRefresh());
                } else {
                    new QueryAnalyzer(session).preResolvePaimonInsertTarget(insertStmt);
                }
            }

            // Statements other than INSERT cannot use the deferred-lock path above, but their files() still
            // needs the same treatment as an INSERT-SELECT -- files() schema inference does an object-store
            // LIST plus a BE get_file_schema RPC, and running that inside the PlannerMetaLock critical
            // section stalls every db-level DDL behind the database intention lock. Pre-resolve it here;
            // resolveTableRef reuses the already-built TableFunctionTable once the lock is held.
            QueryStatement filesQuery = queryWithFilesToPreResolve(statement);
            if (filesQuery != null && locker != null && !locker.isEmpty()
                    && !AnalyzerUtils.collectFileTableFunctionRelation(filesQuery).isEmpty()) {
                if (statement instanceof CreatePipeStmt createPipeStmt) {
                    // Keep the original error order: PipeAnalyzer rejects bad properties before the INSERT.
                    PipeAnalyzer.analyzeBeforeInsert(createPipeStmt);
                }
                new QueryAnalyzer(session).analyzeFilesOnly(filesQuery);
            }

            if (deferredLock) {
                if (statement instanceof SubmitTaskStmt) {
                    InsertAnalyzer.analyzeWithDeferredLock(insertStmt, session, takeLock);
                    Analyzer.AnalyzerVisitor.analyzeSubmitTaskOnly(insertStmt, (SubmitTaskStmt) statement, session);
                } else {
                    // The SELECT does not need the lock: refresh its remaining sources before taking it.
                    InsertAnalyzer.analyzeWithDeferredLock((InsertStmt) statement, session, takeLock,
                            () -> refreshRemainingInsertSources(statement, session));
                }
                ExplicitTxnStatementValidator.validate(statement, session);
                return true;
            } else {
                // Only pre-resolve external tables when there are internal tables to lock.
                // This avoids holding meta lock while fetching external metadata.
                // Check config first (cheapest), then locker state. A policy on an external table may read
                // internal tables, which only resolving it tells; those have to be locked too.
                if (insertStmt == null) {
                    if (Config.enable_experimental_external_table_preparse
                            && locker != null && (!locker.isEmpty() || locker.mayReachExternalTablePolicy())) {
                        new QueryAnalyzer(session).analyzeExternalTablesOnly(statement);
                    } else if (statement instanceof UpdateStmt || statement instanceof DeleteStmt) {
                        new QueryAnalyzer(session).preResolvePaimonWriteTarget(statement);
                    }
                }
                // An INSERT analyzed before planning (the one a CTAS carries, a replanned statement) has every
                // relation bound already, so the pre-pass skipped its sources: refresh and reload them here, not
                // under the lock. The refresh after analysis below then only rebinds them.
                refreshRemainingInsertSources(statement, session);
                takeLock.run();
                Analyzer.analyze(statement, session);
                checkQueryOutput(statement);
                refreshRemainingInsertSources(statement, session);
                ExplicitTxnStatementValidator.validate(statement, session);
                return false;
            }
        }
    }

    private static void checkQueryOutput(StatementBase statement) {
        if (statement instanceof QueryStatement query && !query.hasOutFileClause()) {
            if (query.isExplain() && !query.isExplainAnalyze()) {
                return;
            }
            for (Field field : query.getQueryRelation().getRelationFields().getAllFields()) {
                Type type = field.getType();
                boolean nestedGeo = type.hasNestedGeoType();
                if (nestedGeo || type.isScalarType(PrimitiveType.GEOMETRY)) {
                    String resultType = nestedGeo ? "Nested GEOGRAPHY/GEOMETRY" : "GEOMETRY";
                    String hint = nestedGeo ? " on geo elements" : "";
                    throw new SemanticException(resultType + " query results are not supported; use ST_AsText or ST_AsBinary"
                            + hint, query.getPos());
                }
            }
        }
    }

    /**
     * The pre-pass above refreshes the sources of an INSERT it reaches; this refreshes the rest and rebinds them,
     * now that analysis has expanded every view and subquery. Outside the lock on the deferred path, under it on
     * the locked one -- where the sources of an already analyzed INSERT were refreshed before the lock, so it only
     * reaches the connector for a source the analysis under the lock newly bound. Only for an INSERT about to be
     * planned: a SUBMIT TASK plans its INSERT when the task runs, and refreshes then.
     */
    private static void refreshRemainingInsertSources(StatementBase statement, ConnectContext session) {
        if (statement instanceof InsertStmt insertStmt && InsertSourceRefresher.isEnabled(session)) {
            InsertSourceRefresher.refreshRemaining(insertStmt.getQueryStatement(), session);
        }
    }

    /**
     * The SELECT whose files() the pre-pass in {@link #analyzeStatement} resolves before the lock, for a
     * statement the INSERT branch there does not cover. A CTAS target does not exist until execution, and
     * CREATE PIPE analyzes its INSERT from inside PipeAnalyzer, after the lock of the outer statement is
     * already held -- so neither reaches the deferred-lock path. SUBMIT TASK carries either an INSERT
     * (handled by that branch) or a CTAS.
     */
    private static QueryStatement queryWithFilesToPreResolve(StatementBase statement) {
        if (statement instanceof QueryStatement queryStatement) {
            return queryStatement;
        }
        if (statement instanceof CreateTableAsSelectStmt ctas) {
            return ctas.getQueryStatement();
        }
        if (statement instanceof SubmitTaskStmt submitTaskStmt && submitTaskStmt.getCreateTableAsSelectStmt() != null) {
            return submitTaskStmt.getCreateTableAsSelectStmt().getQueryStatement();
        }
        if (statement instanceof CreatePipeStmt createPipeStmt && createPipeStmt.getInsertStmt() != null) {
            return createPipeStmt.getInsertStmt().getQueryStatement();
        }
        return null;
    }

    /**
     * The private copies planning will work off, plus the instant they were taken.
     *
     * @param originalOlapTables  the live tables the copies were made from, to revalidate against at the end
     * @param planStartTime       generated before the lock was dropped, so any schema update that races with
     *                            planning sorts after it
     * @param originalWriteTarget the target table the statement carried in, so planning can put it back --
     *                            see {@code InsertPlanner#plan} and {@link #planDmlOffSnapshots}. Null for a
     *                            statement that does not write.
     */
    public record PlanningSnapshot(Set<OlapTable> originalOlapTables, long planStartTime,
                                   Table originalWriteTarget) {
    }

    /**
     * Snapshot the statement's olap tables and drop the meta lock, but only when planning is going to run
     * off snapshots anyway. Returns null when it is not, leaving the lock held.
     *
     * <p>Two things move earlier because of this. The snapshot itself used to be taken by
     * {@link #collectOriginalOlapTables}, i.e. after the lock had been dropped and by taking it again; taking
     * it here, while the lock is still held, saves that second acquisition whenever the lock already covers
     * every table analysis left in the statement -- see {@link #copyOlapTablesAndUnlock} for when it does not.
     * And the unlock now happens before the authorization check rather than after it, which is the point: see
     * the caller.
     */
    private static PlanningSnapshot takePlanningSnapshotAndUnlock(StatementBase stmt, ConnectContext session,
                                                                  PlannerMetaLocker plannerMetaLocker) {
        boolean lockFree;
        if (stmt instanceof QueryStatement) {
            lockFree = isLockFree(AnalyzerUtils.areTablesCopySafe(stmt), session);
        } else if (stmt instanceof InsertStmt insertStmt) {
            lockFree = isLockFreeInsertStmt(insertStmt, session);
        } else if (stmt instanceof UpdateStmt || stmt instanceof DeleteStmt || stmt instanceof MergeIntoStmt) {
            lockFree = isLockFree(AnalyzerUtils.areTablesCopySafe(stmt), session);
        } else {
            return null;
        }
        if (!lockFree) {
            return null;
        }

        long planStartTime = OptimisticVersion.generate();
        // Captured before the copy, because copying replaces it on the statement.
        Table originalWriteTarget = writeTargetOf(stmt);
        Set<OlapTable> originalOlapTables = copyOlapTablesAndUnlock(stmt, session, plannerMetaLocker);
        return new PlanningSnapshot(originalOlapTables, planStartTime, originalWriteTarget);
    }

    /**
     * Copy every olap table of an analyzed statement under its read lock, then release {@code locker}.
     *
     * <p>{@code locker} was collected from the statement as parsed. It covers the tables behind a view, but not
     * what only analysis brings in -- the tables a row access or column masking policy reads, or those of a view
     * redefined since. Copying those without their lock races whatever modifies them -- INSERT OVERWRITE swapping
     * partitions, on the leader or on a follower's replayer -- and fails the statement with a
     * ConcurrentModificationException out of {@link OlapTable#copyOnlyForQuery}.
     *
     * <p>They are not locked on top of what {@code locker} holds: waiting for more while holding some takes locks
     * out of the order everyone else takes them in, and LockManager queues a reader behind a waiting writer, so two
     * such statements could wait on one another for good. Instead everything {@code locker} holds is dropped --
     * every acquisition, as re-analysis is reached with the lock taken twice ({@code InsertPlanner#planWithRetry},
     * {@link #planDmlOffSnapshots}) -- and the whole set taken in one ordered pass. A table the statement was
     * bound to may have been dropped or replaced in between, and planning off its copy would read metadata no
     * longer published, which no later check catches. That fails the statement, to be retried.
     *
     * <p>{@code SPMPlanBuilder} plans a baseline off the copies this takes too, for the same reason.
     */
    public static Set<OlapTable> copyOlapTablesAndUnlock(StatementBase stmt, ConnectContext session,
                                                         PlannerMetaLocker locker) {
        Set<OlapTable> copies = Sets.newHashSet();
        if (locker.forTablesNotLockedOf(session, stmt).isEmpty()) {
            try {
                AnalyzerUtils.copyOlapTable(stmt, copies);
            } catch (Throwable t) {
                locker.close();
                throw t;
            }
            unLock(locker);
            return copies;
        }
        locker.close();
        try (PlannerMetaLocker all = locker.forAllTablesOf(session, stmt)) {
            try (Timer ignored = Tracers.watchScope("Lock")) {
                lock(all);
            }
            // The names were resolved before the lock was taken, so a table dropped or swapped in between left a stale
            // id in it. Resolve them again: under the database intention lock now held, no name can move.
            PlannerMetaLocker current = locker.forAllTablesOf(session, stmt);
            if (!all.locksAll(current) || !current.locksAll(AnalyzerUtils.collectOlapTablesToCopy(stmt))) {
                throw new StarRocksPlannerException("A table the statement reads was dropped or replaced while it "
                        + "was being planned, please retry", ErrorType.INTERNAL_ERROR);
            }
            AnalyzerUtils.copyOlapTable(stmt, copies);
            resetAllTargetPartitionIds(stmt);
        }
        return copies;
    }

    /**
     * An INSERT into every partition of an olap table took their ids at analysis, under the lock {@link
     * #copyOlapTablesAndUnlock} dropped before taking the whole set again. A partition dropped or replaced in between
     * would fail the sink with an unknown partition, so take them again, under the lock now held. Partitions the
     * statement names are left alone: one gone since is an error.
     */
    private static void resetAllTargetPartitionIds(StatementBase stmt) {
        if (!(stmt instanceof InsertStmt insertStmt) || !(insertStmt.getTargetTable() instanceof OlapTable target)
                || insertStmt.isSpecifyPartitionNames() || insertStmt.isStaticKeyPartitionInsert()
                || insertStmt.isDynamicOverwrite()) {
            return;
        }
        List<Long> targetPartitionIds = target.getPartitions().stream().map(Partition::getId).toList();
        if (targetPartitionIds.isEmpty()) {
            throw new SemanticException("data cannot be inserted into table with empty partition." +
                    "Use `SHOW PARTITIONS FROM %s` to see the currently partitions of this table. ", target.getName());
        }
        insertStmt.setTargetPartitionIds(Lists.newArrayList(targetPartitionIds));
    }

    /** The table a writing statement writes into, or null for anything else. */
    private static Table writeTargetOf(StatementBase stmt) {
        if (stmt instanceof InsertStmt insertStmt) {
            return insertStmt.getTargetTable();
        } else if (stmt instanceof UpdateStmt updateStmt) {
            return updateStmt.getTable();
        } else if (stmt instanceof DeleteStmt deleteStmt) {
            return deleteStmt.getTable();
        } else if (stmt instanceof MergeIntoStmt mergeIntoStmt) {
            return mergeIntoStmt.getTable();
        }
        return null;
    }

    private static void setWriteTarget(StatementBase stmt, Table table) {
        if (stmt instanceof UpdateStmt updateStmt) {
            updateStmt.setTable(table);
        } else if (stmt instanceof DeleteStmt deleteStmt) {
            deleteStmt.setTable(table);
        } else if (stmt instanceof MergeIntoStmt mergeIntoStmt) {
            mergeIntoStmt.setTable(table);
        }
    }

    /**
     * UPDATE / DELETE / MERGE INTO planning, off the private copies when there are any.
     *
     * <p>Without a snapshot this is what it has always been: one pass with the meta lock held from analysis
     * to the end of fragment building, which for a statement that also reads an external catalog means the
     * lock is held across that catalog's statistics, partition lists and file lists. With one, the lock is
     * already released and the shape is {@code InsertPlanner#planWithRetry}: plan off the copies, take the
     * lock back, and accept the plan only if nothing it was built on changed in the meantime.
     *
     * <p>One difference from the INSERT path, and the reason there is no "put the live target back before
     * re-analyzing" step here: re-analysis of these three resolves the target from metadata again
     * ({@code UpdateAnalyzer} / {@code DeleteAnalyzer} / {@code MergeIntoAnalyzer} all end in
     * {@code setTable}), so the previous attempt's copy cannot leak into the next one. The copy is still put
     * back when planning is done, because a statement's caller is entitled to find it as it left it --
     * {@code StmtExecutor} resolves the live target itself, and leaving a snapshot behind would hand a later
     * re-plan a table object that predates whatever it is re-planning for.
     *
     * <p>Returns with the lock held, as the caller's {@code finally} expects.
     */
    private static ExecPlan planDmlOffSnapshots(StatementBase stmt, ConnectContext session,
                                                PlannerMetaLocker plannerMetaLocker, PlanningSnapshot snapshot,
                                                Supplier<ExecPlan> planner) {
        if (snapshot == null) {
            return planner.get();
        }
        Set<OlapTable> olapTables = snapshot.originalOlapTables();
        long planStartTime = snapshot.planStartTime();
        Stopwatch watch = Stopwatch.createStarted();
        try {
            for (int i = 0; i < Config.max_query_retry_time; i++) {
                if (i > 0) {
                    // Always generated before the copies it will be compared against: a version that is too
                    // early only costs a spurious retry, one that is too late accepts a racing change.
                    planStartTime = OptimisticVersion.generate();
                    olapTables = reAnalyzeStmt(stmt, session, plannerMetaLocker);
                }
                // A no-op on the first pass -- the caller released the lock when it took the snapshot, so
                // that the authorization check runs off the lock too -- and the actual release on a retry.
                plannerMetaLocker.unlock();
                ExecPlan plan;
                // A re-read of the planning versions takes table locks too, within the bound of the re-acquire below.
                try (PlanningVersionRecheck.LockWaitBound ignored =
                        PlanningVersionRecheck.boundLockWaits(plannerMetaLocker.getAcquireTimeoutMs())) {
                    plan = planner.get();
                } finally {
                    try (Timer ignore = Tracers.watchScope("Lock")) {
                        lock(plannerMetaLocker);
                    }
                }
                long validateAgainst = planStartTime;
                if (olapTables.stream().allMatch(t -> OptimisticVersion.validateTableUpdate(t, validateAgainst))) {
                    return plan;
                }
            }
            throw new StarRocksPlannerException(String.format("failed to generate plan for the statement after %dms",
                    watch.elapsed(TimeUnit.MILLISECONDS)), ErrorType.INTERNAL_ERROR);
        } finally {
            setWriteTarget(stmt, snapshot.originalWriteTarget());
        }
    }

    /** For callers that still hold the lock and have not decided anything about it. */
    public static ExecPlan planInsertStmt(PlannerMetaLocker plannerMetaLocker,
                                          InsertStmt insertStmt,
                                          ConnectContext connectContext) {
        // if use optimistic lock, we will unlock it in InsertPlanner#buildExecPlanWithRetry
        boolean useOptimisticLock = isLockFreeInsertStmt(insertStmt, connectContext);
        return new InsertPlanner(plannerMetaLocker, useOptimisticLock, null).plan(insertStmt, connectContext);
    }

    /**
     * @param snapshot the copies taken by {@link #takePlanningSnapshotAndUnlock}. Non-null exactly when that
     *                 decided this INSERT plans off copies, which also means the lock is already released;
     *                 {@code InsertPlanner} re-acquires it before it returns, so the caller's unlock stays
     *                 balanced either way.
     */
    private static ExecPlan planInsertStmt(PlannerMetaLocker plannerMetaLocker,
                                           InsertStmt insertStmt,
                                           ConnectContext connectContext,
                                           PlanningSnapshot snapshot) {
        return new InsertPlanner(plannerMetaLocker, snapshot != null, snapshot).plan(insertStmt, connectContext);
    }

    private static boolean isLockFreeInsertStmt(InsertStmt insertStmt,
                                                ConnectContext connectContext) {
        boolean isSelect = !(insertStmt.getQueryStatement().getQueryRelation() instanceof ValuesRelation);
        boolean areTablesCopySafe = AnalyzerUtils.areTablesCopySafe(insertStmt);
        return areTablesCopySafe && isSelect && !connectContext.getSessionVariable().isCboUseDBLock();
    }

    private static boolean isLockFree(boolean areTablesCopySafe, ConnectContext session) {
        // condition can use conflict detection to replace db lock
        // 1. all tables are copy safe
        // 2. cbo_use_lock_db = false
        return areTablesCopySafe && !session.getSessionVariable().isCboUseDBLock();
    }

    private static ExecPlan createQueryPlan(StatementBase stmt,
                                            ConnectContext session,
                                            TResultSinkType resultSinkType) {
        QueryStatement queryStmt = (QueryStatement) stmt;
        QueryRelation query = queryStmt.getQueryRelation();
        List<String> colNames = query.getColumnOutputNames();
        // 1. Build Logical plan
        ColumnRefFactory columnRefFactory = new ColumnRefFactory();
        LogicalPlan logicalPlan;
        MVTransformerContext mvTransformerContext = MVTransformerContext.of(session, true);

        try (Timer ignored = Tracers.watchScope("Transformer")) {
            // get a logicalPlan without inlining views
            TransformerContext transformerContext = new TransformerContext(columnRefFactory, session, mvTransformerContext);
            logicalPlan = new RelationTransformer(transformerContext).transformWithSelectLimit(query);
        }

        boolean isShortCircuit = !session.getSessionVariable().isGroupedRangeScan()
                        && ShortCircuitPlanner.checkSupportShortCircuitRead(logicalPlan.getRoot(), session, resultSinkType);
        OptExpression optimizedPlan;
        try (Timer ignored = Tracers.watchScope("Optimizer")) {
            // 2. Optimize logical plan and build physical plan
            OptimizerContext optimizerContext = OptimizerFactory.initContext(session, columnRefFactory);
            optimizerContext.setMvTransformerContext(mvTransformerContext);
            optimizerContext.setStatement(stmt);
            // As createQueryPlanWithReTry and InsertPlanner do: whether a query is planned under the lock must
            // not decide whether disable_table_stats_from_metadata_for_single_table applies to it.
            optimizerContext.setSourceTablesCount(collectSourceTablesCount(session, queryStmt));
            if (isShortCircuit) {
                optimizerContext.setOptimizerOptions(OptimizerOptions.newShortCircuitOpt());
            }

            Optimizer optimizer = OptimizerFactory.create(optimizerContext);
            optimizedPlan = optimizer.optimize(logicalPlan.getRoot(),
                    new PhysicalPropertySet(),
                    new ColumnRefSet(logicalPlan.getOutputColumn()));
        }

        try (Timer ignored = Tracers.watchScope("ExecPlanBuild")) {
            // 3. Build fragment exec plan
            /*
             * SingleNodeExecPlan is set in TableQueryPlanAction to generate a single-node Plan,
             * currently only used in Spark/Flink Connector
             * Because the connector sends only simple queries, it only needs to remove the output fragment
             */
            RangeScanExecutionValidator.validatePhysicalPlan(optimizedPlan, queryStmt, session);
            ExecPlan execPlan = PlanFragmentBuilder.createPhysicalPlan(
                    optimizedPlan, session, logicalPlan.getOutputColumn(), columnRefFactory, colNames,
                    resultSinkType,
                    !session.getSessionVariable().isSingleNodeExecPlan(), isShortCircuit);
            execPlan.setLogicalPlan(logicalPlan);
            execPlan.setColumnRefFactory(columnRefFactory);
            return execPlan;
        }
    }

    public static ExecPlan createQueryPlanWithReTry(QueryStatement queryStmt,
                                                    ConnectContext session,
                                                    TResultSinkType resultSinkType,
                                                    PlannerMetaLocker plannerMetaLocker,
                                                    long planStartTime) {
        return createQueryPlanWithReTry(queryStmt, session, resultSinkType, plannerMetaLocker, planStartTime, null);
    }

    /**
     * @param originalOlapTables the snapshot the caller already took while it held the lock, or null to take
     *                           it here (which costs one more lock acquisition)
     */
    public static ExecPlan createQueryPlanWithReTry(QueryStatement queryStmt,
                                                    ConnectContext session,
                                                    TResultSinkType resultSinkType,
                                                    PlannerMetaLocker plannerMetaLocker,
                                                    long planStartTime,
                                                    Set<OlapTable> originalOlapTables) {
        QueryRelation query = queryStmt.getQueryRelation();
        List<String> colNames = query.getColumnOutputNames();

        // 1. Build Logical plan
        ColumnRefFactory columnRefFactory = new ColumnRefFactory();
        boolean isSchemaValid = true;

        int sourceTablesCount = collectSourceTablesCount(session, queryStmt);

        // TODO: double check relatedMvs for OlapTable
        // only collect once to save the original olapTable info
        // the original olapTable in queryStmt had been replaced with the copied olapTable
        Set<OlapTable> olapTables = originalOlapTables != null
                ? originalOlapTables
                : collectOriginalOlapTables(session, queryStmt, plannerMetaLocker);
        for (int i = 0; i < Config.max_query_retry_time; ++i) {
            if (!isSchemaValid) {
                planStartTime = OptimisticVersion.generate();
                reAnalyzeStmt(queryStmt, session, plannerMetaLocker);
                colNames = queryStmt.getQueryRelation().getColumnOutputNames();
                isSchemaValid = true;
            }

            try {
                LogicalPlan logicalPlan;
                MVTransformerContext mvTransformerContext = MVTransformerContext.of(session, true);
                try (Timer ignored = Tracers.watchScope("Transformer")) {
                    // get a logicalPlan without inlining views
                    TransformerContext transformerContext =
                            new TransformerContext(columnRefFactory, session, mvTransformerContext);
                    logicalPlan = new RelationTransformer(transformerContext).transformWithSelectLimit(query);
                }

                boolean isShortCircuit =
                        !session.getSessionVariable().isGroupedRangeScan()
                        && ShortCircuitPlanner.checkSupportShortCircuitRead(logicalPlan.getRoot(), session, resultSinkType);
                OptExpression optimizedPlan;
                try (Timer ignored = Tracers.watchScope("Optimizer")) {
                    OptimizerContext optimizerContext = OptimizerFactory.initContext(session, columnRefFactory);
                    // 2. Optimize logical plan and build physical plan
                    // FIXME: refactor this into Optimizer.optimize() method.
                    // set query tables into OptimizeContext so can be added for mv rewrite
                    if (Config.skip_whole_phase_lock_mv_limit >= 0) {
                        optimizerContext.setQueryTables(olapTables);
                    }

                    if (isShortCircuit) {
                        optimizerContext.setOptimizerOptions(OptimizerOptions.newShortCircuitOpt());
                    }
                    optimizerContext.setMvTransformerContext(mvTransformerContext);
                    optimizerContext.setStatement(queryStmt);
                    optimizerContext.setSourceTablesCount(sourceTablesCount);

                    Optimizer optimizer = OptimizerFactory.create(optimizerContext);
                    optimizedPlan = optimizer.optimize(logicalPlan.getRoot(), new PhysicalPropertySet(),
                            new ColumnRefSet(logicalPlan.getOutputColumn()));
                }

                try (Timer ignored = Tracers.watchScope("ExecPlanBuild")) {
                    // 3. Build fragment exec plan
                    // SingleNodeExecPlan is set in TableQueryPlanAction to generate a single-node Plan,
                    // currently only used in Spark/Flink Connector
                    // Because the connector sends only simple queries, it only needs to remove the output fragment
                    RangeScanExecutionValidator.validatePhysicalPlan(optimizedPlan, queryStmt, session);
                    ExecPlan plan = PlanFragmentBuilder.createPhysicalPlan(
                            optimizedPlan, session, logicalPlan.getOutputColumn(), columnRefFactory, colNames,
                            resultSinkType,
                            !session.getSessionVariable().isSingleNodeExecPlan(), isShortCircuit);
                    isSchemaValid = checkOlapTableSchemaValid(olapTables, planStartTime);
                    if (isSchemaValid) {
                        plan.setLogicalPlan(logicalPlan);
                        plan.setColumnRefFactory(columnRefFactory);
                        return plan;
                    }
                }
            } catch (RuntimeException exception) {
                isSchemaValid = checkOlapTableSchemaValid(olapTables, planStartTime);
                if (isSchemaValid) {
                    throw exception;
                }
            }
        }
        List<String> updatedTables = Lists.newArrayList();
        for (OlapTable olapTable : olapTables) {
            if (!OptimisticVersion.validateTableUpdate(olapTable, planStartTime)) {
                updatedTables.add(olapTable.getName());
            }
        }

        throw new StarRocksPlannerException(ErrorType.INTERNAL_ERROR,
                "schema of %s had been updated frequently during the plan generation", updatedTables);
    }

    private static boolean checkOlapTableSchemaValid(Set<OlapTable> olapTables, long planStartTime) {
        return olapTables.stream().allMatch(t -> OptimisticVersion.validateTableUpdate(t, planStartTime));
    }

    /**
     * Copy every olap table of an analyzed statement, for a caller that still holds {@code heldLocker}. Only what
     * that lock does not cover -- what analysis brought in -- is locked on top of it, and within the wait the caller
     * set on it ({@link PlannerMetaLocker#setAcquireTimeoutMs}), which an MV refresh bounds: a locker of its own
     * would wait for good, and building one from the statement would also look the policies up again and reset
     * the session's statement databases.
     */
    public static Set<OlapTable> collectOriginalOlapTables(ConnectContext session, StatementBase queryStmt,
                                                           PlannerMetaLocker heldLocker) {
        Set<OlapTable> olapTables = Sets.newHashSet();
        try (PlannerMetaLocker missing = heldLocker.forTablesNotLockedOf(session, queryStmt)) {
            // Need lock to avoid olap table metas ConcurrentModificationException. Usually the held lock covers every
            // table already, and then there is nothing to acquire.
            if (!missing.isEmpty()) {
                lock(missing);
            }
            AnalyzerUtils.copyOlapTable(queryStmt, olapTables);
            return olapTables;
        }
    }

    public static int collectSourceTablesCount(ConnectContext session, StatementBase queryStmt) {
        List<Table> sourceTables = Lists.newArrayList();
        AnalyzerUtils.collectSourceTables(queryStmt, sourceTables);
        return sourceTables.size();
    }

    public static Set<OlapTable> reAnalyzeStmt(StatementBase queryStmt, ConnectContext session, PlannerMetaLocker locker) {
        lock(locker);
        try {
            // analyze to obtain the latest table from metadata
            Analyzer.analyze(queryStmt, session);
        } catch (Throwable t) {
            unLock(locker);
            throw t;
        }
        // only copy the latest olap table
        return copyOlapTablesAndUnlock(queryStmt, session, locker);
    }

    // Lock all database before analyze
    public static void lock(PlannerMetaLocker locker) {
        locker.lockForPlanning();
    }

    // unLock all database after analyze
    public static void unLock(PlannerMetaLocker locker) {
        locker.unlock();
    }

    // if query stmt has OUTFILE clause, set info into ResultSink.
    // this should be done after fragments are generated.
    private static void setOutfileSink(QueryStatement queryStmt, ExecPlan plan) {
        if (!queryStmt.hasOutFileClause()) {
            return;
        }
        PlanFragment topFragment = plan.getTopFragment();
        if (!(topFragment.getSink() instanceof ResultSink)) {
            return;
        }

        List<String> columnOutputNames = queryStmt.getQueryRelation().getColumnOutputNames();
        if (columnOutputNames.size() != plan.getOutputExprs().size()) {
            throw new RuntimeException(String.format("output column names size isn't equal output exprs size, %d vs %d",
                    columnOutputNames.size(), plan.getOutputExprs().size()));
        }
        ResultSink resultSink = (ResultSink) topFragment.getSink();
        resultSink.setOutfileInfo(queryStmt.getOutFileClause(), columnOutputNames);
    }

    /**
     * An EXPLAIN begins no transaction, but it plans the INSERT all the same, and an external OLAP target has to be
     * synced from its cluster for that: the published table carries no partitions, tablets or backends of its own.
     * So the target is swapped for a synced private copy here, before the meta lock is taken, exactly as
     * {@link #beginTransaction} does for an INSERT that runs -- the planner never sees the published object.
     * Only an internal-catalog target can be one, so nothing else is resolved early; anything not found is left
     * for the analyzer to report.
     */
    private static void syncExternalOlapTargetForExplain(DmlStmt stmt, ConnectContext session) {
        if (!(stmt instanceof InsertStmt)) {
            return;
        }
        InsertStmt insertStmt = (InsertStmt) stmt;
        // An OVERWRITE is refused for an external OLAP table by the analyzer anyway, so it is not worth a sync.
        if (insertStmt.useTableFunctionAsTargetTable() || insertStmt.useBlackHoleTableAsTargetTable()
                || insertStmt.getTableRef() == null || insertStmt.isOverwrite()) {
            return;
        }
        TableRef tableRef = AnalyzerUtils.normalizedTableRef(insertStmt.getTableRef(), session);
        if (!CatalogMgr.isInternalCatalog(tableRef.getCatalogName())) {
            return;
        }
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(tableRef.getDbName());
        if (db == null) {
            return;
        }
        if (!(GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(),
                tableRef.getTableName()) instanceof ExternalOlapTable)) {
            return;
        }
        // Resolved again the way the INSERT is, so that a temporary table of the same name still shadows it.
        Table table = MetaUtils.getSessionAwareTable(session, db, TableName.fromTableRef(tableRef));
        if (table instanceof ExternalOlapTable) {
            // Written back as beginTransaction does: with the target set, InsertAnalyzer skips the resolution that
            // would normalize it, and the privilege check needs the database of an unqualified name.
            insertStmt.setTableRef(tableRef);
            insertStmt.setTargetTable(MetaUtils.syncOLAPExternalTableMeta((ExternalOlapTable) table));
        }
    }

    private static void beginTransaction(DmlStmt stmt, ConnectContext session)
            throws BeginTransactionException, RunningTxnExceedException, AnalysisException, LabelAlreadyUsedException,
            DuplicatedRequestException {
        if (session.getTxnId() != 0) {
            stmt.setTxnId(session.getTxnId());
            return;
        }

        // not need begin transaction here
        // 1. explain (exclude explain analyze)
        // 2. insert into files
        // 3. old delete
        // 4. insert overwrite (first plan, before handleInsertOverwrite)
        // 5. txnId already set (e.g., by InsertOverwriteJobRunner for dynamic overwrite re-plan)
        if (stmt.isExplain() && !StatementBase.ExplainLevel.ANALYZE.equals(stmt.getExplainLevel())) {
            syncExternalOlapTargetForExplain(stmt, session);
            return;
        }
        if (stmt instanceof InsertStmt) {
            if (((InsertStmt) stmt).useTableFunctionAsTargetTable() ||
                    ((InsertStmt) stmt).useBlackHoleTableAsTargetTable()) {
                return;
            }
        }
        // If txnId is already set, skip creating a new transaction.
        // This happens when InsertOverwriteJobRunner.executeInsert() re-plans the insertStmt
        // with txnId already set from prepare() phase.
        if (stmt.getTxnId() != DmlStmt.INVALID_TXN_ID) {
            return;
        }

        TableRef tableRef = stmt.getTableRef();
        if (tableRef == null) {
            throw new SemanticException("Table reference is null");
        }
        tableRef = AnalyzerUtils.normalizedTableRef(tableRef, session);
        if (stmt instanceof InsertStmt) {
            ((InsertStmt) stmt).setTableRef(tableRef);
        } else if (stmt instanceof DeleteStmt) {
            ((DeleteStmt) stmt).setTableRef(tableRef);
        } else if (stmt instanceof UpdateStmt) {
            ((UpdateStmt) stmt).setTableRef(tableRef);
        } else if (stmt instanceof MergeIntoStmt) {
            ((MergeIntoStmt) stmt).setTableRef(tableRef);
        }
        String catalogName = tableRef.getCatalogName();
        String dbName = tableRef.getDbName();
        String tableName = tableRef.getTableName();

        Database db = GlobalStateMgr.getCurrentState().getMetadataMgr().getDb(session, catalogName, dbName);
        if (db == null) {
            ErrorReport.reportSemanticException(ErrorCode.ERR_BAD_DB_ERROR, dbName);
        }
        TableName tableNameObj = TableName.fromTableRef(tableRef);
        Table targetTable = MetaUtils.getSessionAwareTable(session, db, tableNameObj);
        if (targetTable == null) {
            throw new SemanticException("Table %s is not found", tableName);
        }
        if (stmt instanceof DeleteStmt && targetTable instanceof OlapTable &&
                ((OlapTable) targetTable).getKeysType() != KeysType.PRIMARY_KEYS) {
            return;
        }
        if (stmt instanceof InsertStmt && ((InsertStmt) stmt).isOverwrite() &&
                !((InsertStmt) stmt).hasOverwriteJob() &&
                !(targetTable.isIcebergTable() || targetTable.isHiveTable())) {
            return;
        }

        String label;
        if (stmt instanceof InsertStmt) {
            String stmtLabel = ((InsertStmt) stmt).getLabel();
            label = Strings.isNullOrEmpty(stmtLabel) ? MetaUtils.genInsertLabel(session.getExecutionId()) : stmtLabel;
        } else if (stmt instanceof UpdateStmt) {
            label = MetaUtils.genUpdateLabel(session.getExecutionId());
        } else if (stmt instanceof DeleteStmt) {
            label = MetaUtils.genDeleteLabel(session.getExecutionId());
        } else if (stmt instanceof MergeIntoStmt) {
            label = MetaUtils.genMergeLabel(session.getExecutionId());
        } else {
            throw UnsupportedException.unsupportedException(
                    "Unsupported dml statement " + stmt.getClass().getSimpleName());
        }

        GlobalTransactionMgr transactionMgr = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr();
        TransactionState.LoadJobSourceType sourceType = (stmt instanceof InsertStmt && ((InsertStmt) stmt).isShadowRewrite())
                ? TransactionState.LoadJobSourceType.SHADOW_REWRITE
                : TransactionState.LoadJobSourceType.INSERT_STREAMING;
        long txnId = DmlStmt.INVALID_TXN_ID;
        if (targetTable instanceof ExternalOlapTable) {
            if (!(stmt instanceof InsertStmt)) {
                throw UnsupportedException.unsupportedException("External OLAP table only supports insert statement");
            }
            // sync OLAP external table meta here,
            // because beginRemoteTransaction will use the dbId and tableId as request param.
            ExternalOlapTable tbl = MetaUtils.syncOLAPExternalTableMeta((ExternalOlapTable) targetTable);
            ((InsertStmt) stmt).setTargetTable(tbl);
            TAuthenticateParams authenticateParams = new TAuthenticateParams();
            authenticateParams.setUser(tbl.getSourceTableUser());
            authenticateParams.setPasswd(tbl.getSourceTablePassword());
            authenticateParams.setHost(session.getRemoteIP());
            authenticateParams.setDb_name(tbl.getSourceTableDbName());
            authenticateParams.setTable_names(Lists.newArrayList(tbl.getSourceTableName()));
            txnId = RemoteTransactionMgr.beginTransaction(
                    tbl.getSourceTableDbId(),
                    Lists.newArrayList(tbl.getSourceTableId()),
                    label,
                    sourceType,
                    session.getExecTimeout(),
                    tbl.getSourceTableHost(),
                    tbl.getSourceTablePort(),
                    authenticateParams);
        } else if (targetTable.getWriteTraits().contains(TableWriteTrait.NO_LOAD_TRANSACTION)) {
            // These targets do not use StarRocks local transactions; their analyzers validate write support.
        } else {
            long dbId = db.getId();
            List<Long> txnTableIds = Lists.newArrayList(targetTable.getId());
            // CK-compatible logical-sink MVs: include their target tables so the base load and all MV
            // target writes commit in ONE transaction.
            if (targetTable instanceof OlapTable) {
                for (LogicalSinkMV logicalSinkMV : ((OlapTable) targetTable).getLogicalSinkMVs().values()) {
                    txnTableIds.add(logicalSinkMV.getTargetTableId());
                }
            }
            txnId = transactionMgr.beginTransaction(
                    dbId,
                    txnTableIds,
                    label,
                    new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.FE,
                            FrontendOptions.getLocalHostAddress()),
                    sourceType,
                    session.getExecTimeout(),
                    session.getCurrentComputeResource());
        }

        stmt.setTxnId(txnId);
    }

    /** Aborts the transaction {@link #beginTransaction} opened for stmt, if it opened one. */
    public static void abortTransaction(DmlStmt stmt, ConnectContext session, String errMsg) {
        long txnId = stmt.getTxnId();
        if (txnId == DmlStmt.INVALID_TXN_ID) {
            return;
        }

        TableRef tableRef = stmt.getTableRef();
        if (tableRef == null) {
            LOG.warn("Cannot abort transaction {}: table reference is null", txnId);
            return;
        }
        String catalogName = tableRef.getCatalogName();
        String dbName = tableRef.getDbName();
        Database db = GlobalStateMgr.getCurrentState().getMetadataMgr().getDb(session, catalogName, dbName);
        if (db == null) {
            ErrorReport.reportSemanticException(ErrorCode.ERR_BAD_DB_ERROR, dbName);
        }
        TableName tableNameObj = TableName.fromTableRef(tableRef);
        Table targetTable = MetaUtils.getSessionAwareTable(session, db, tableNameObj);
        try {
            if (targetTable instanceof ExternalOlapTable) {
                ExternalOlapTable tbl = (ExternalOlapTable) targetTable;
                RemoteTransactionMgr.abortRemoteTransaction(tbl.getSourceTableDbId(), txnId, tbl.getSourceTableHost(),
                        tbl.getSourceTablePort(), errMsg, Collections.emptyList(), Collections.emptyList());
            } else if (targetTable instanceof OlapTable) {
                GlobalTransactionMgr transactionMgr = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr();
                transactionMgr.abortTransaction(
                        db.getId(),
                        txnId,
                        errMsg,
                        Collections.emptyList(),
                        Collections.emptyList(),
                        null);
            }
        } catch (Throwable e) {
            // Just print a log if abort txn failed, this failure do not need to pass to user.
            LOG.warn("errors when abort txn", e);
        }
    }
}
