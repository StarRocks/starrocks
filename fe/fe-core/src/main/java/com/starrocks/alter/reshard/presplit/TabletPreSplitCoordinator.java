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

package com.starrocks.alter.reshard.presplit;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.starrocks.alter.reshard.SplitTabletJobFactory;
import com.starrocks.alter.reshard.TabletReshardJob;
import com.starrocks.alter.reshard.TabletReshardJobMgr;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.TabletRange;
import com.starrocks.catalog.Tuple;
import com.starrocks.catalog.Variant;
import com.starrocks.common.Config;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.TimeoutException;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.metric.MetricRepo;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.LeaderLease;
import com.starrocks.sql.common.MetaUtils;
import com.starrocks.warehouse.cngroup.ComputeResource;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.BooleanSupplier;

/**
 * FE-side orchestrator for Sample-Based Tablet Pre-Split.
 *
 * <p>{@link #maybeAct} is the eligibility gate — every check that fails
 * produces a specific {@link SkipReason} for downstream bvar labels.
 * {@link #runPreSplit(Database, OlapTable, long, ScanContext, LoadKind, PreSplitPipeline, int)}
 * is the full entry point used by the integrating load path (INSERT-from-FILES,
 * Broker Load): it runs the eligibility gate, then drives the
 * {@link PreSplitPipeline} through the pre-submit / submit / post-submit
 * phases described in the design doc.
 *
 * <p><b>Entry points</b>:
 * <ul>
 *   <li>{@link #submitAsynchronously} — single-partition path used by the
 *       load hooks when the target table has exactly one physical partition.
 *       Returns immediately after admitting the reshard job; the daemon
 *       drives it to FINISHED asynchronously.</li>
 *   <li>{@link #runPreSplit} — synchronous-await variant of
 *       {@link #submitAsynchronously} (tests and any future synchronous
 *       integration); blocks on {@link PreSplitPipeline#awaitFinished}.</li>
 *   <li>{@link #submitForPartitionsCombined} — multi-partition path;
 *       takes a {@link PartitionSampleGrouper#group grouped} list of
 *       {@link PartitionSamples}, pre-creates missing partitions, and
 *       submits ONE combined reshard via
 *       {@link com.starrocks.alter.reshard.SplitTabletJobFactory#forExternalBoundaries}.</li>
 * </ul>
 */
public final class TabletPreSplitCoordinator {

    private static final Logger LOG = LogManager.getLogger(TabletPreSplitCoordinator.class);

    /**
     * Placeholder byte budget for a derived route's {@link SampleRequest}. The derived pipeline never reads
     * it; it exists only because the shared request type requires a positive value.
     */
    private static final long DERIVED_ROUTE_UNUSED_SAMPLE_BYTE_LIMIT = 1L;

    private TabletPreSplitCoordinator() {
    }

    /**
     * @param database             table's database (carried through for the submission stage).
     * @param table                target table.
     * @param physicalPartitionId  load-target physical partition.
     * @param scanContext          integration-point scan context (used by the sampling stage).
     * @param loadKind             which integration path is calling — picks the right
     *                             per-path FE Config flag for the eligibility gate.
     * @param sessionPreSplitEnabled the {@code enable_tablet_pre_split} opt-out as the calling load
     *                             resolved it, or {@code null} to read it off the session this call
     *                             runs under. Only a load whose session-var value and whose execution
     *                             are separated in time passes it: a Broker Load fires its hook from
     *                             a scheduler thread while the submitter's session is still live and
     *                             free to {@code SET} the variable again, so it resolves the value
     *                             from the snapshot taken when the statement was accepted.
     */
    public static PreSplitOutcome maybeAct(
            Database database, OlapTable table, long physicalPartitionId, ScanContext scanContext,
            LoadKind loadKind, Boolean sessionPreSplitEnabled) {
        Objects.requireNonNull(database, "database");
        Objects.requireNonNull(table, "table");
        Objects.requireNonNull(scanContext, "scanContext");
        Objects.requireNonNull(loadKind, "loadKind");

        SkipReason gateReason = checkConfigAndSession(loadKind, sessionPreSplitEnabled);
        if (gateReason != null) {
            return skipEligibility(gateReason);
        }
        Locker locker = new Locker();
        locker.lockTableWithIntensiveDbLock(database.getId(), table.getId(), LockType.READ);
        try {
            if (!table.isRangeDistribution()) {
                return skipEligibility(SkipReason.NOT_RANGE_DISTRIBUTION);
            }
            if (table.getState() != OlapTable.OlapTableState.NORMAL
                    && table.getState() != OlapTable.OlapTableState.TABLET_RESHARD) {
                return skipEligibility(SkipReason.TABLE_NOT_NORMAL);
            }
            if (!areSortKeyColumnsSupported(table)) {
                return skipEligibility(SkipReason.UNSUPPORTED_SORT_KEY);
            }

            PhysicalPartition partition = table.getPhysicalPartition(physicalPartitionId);
            if (partition == null) {
                return skipEligibility(SkipReason.METADATA_NOT_RESOLVED);
            }
            if (table.getState() == OlapTable.OlapTableState.TABLET_RESHARD
                    && GlobalStateMgr.getCurrentState().getTabletReshardJobMgr()
                            .isPhysicalPartitionReshardingLocked(table, partition.getId())) {
                return skipEligibility(SkipReason.TABLE_NOT_NORMAL);
            }
            MaterializedIndex baseIndex = partition.getIndex(table.getBaseIndexMetaId());
            if (baseIndex == null) {
                return skipEligibility(SkipReason.METADATA_NOT_RESOLVED);
            }
            if (baseIndex.getTablets().size() != 1) {
                return skipEligibility(SkipReason.MULTIPLE_BASE_INDEX_TABLETS);
            }
            if (!PreSplitTargets.isEmptyPartition(partition, baseIndex)) {
                return skipEligibility(SkipReason.PARTITION_NOT_EMPTY);
            }
            if (PreSplitTargets.resolveVisibleIndexTargets(table, partition) == null) {
                return skipEligibility(SkipReason.HAS_MATERIALIZED_VIEW_OR_ROLLUP);
            }

            return new PreSplitOutcome.Eligible();
        } finally {
            locker.unLockTableWithIntensiveDbLock(database.getId(), table.getId(), LockType.READ);
        }
    }

    /** Build a {@code Skipped} outcome and record the eligibility-skipped counter for the given reason. */
    private static PreSplitOutcome.Skipped skipEligibility(SkipReason reason) {
        PreSplitMetrics.recordEligibilitySkip(reason);
        return new PreSplitOutcome.Skipped(reason);
    }

    /**
     * Whether {@code loadKind} is served by the derived tier, which reads no data. Such a route must not be
     * measured, configured or diagnosed as though a sampler had run.
     */
    private static boolean derivedRoute(LoadKind loadKind) {
        return loadKind == LoadKind.MV_REFRESH;
    }

    /**
     * Picks the per-path Config flag that gates the caller's load kind, then checks the
     * session opt-out -- the value the caller resolved when it passed one, otherwise the
     * session this call runs under. Returns {@code null} when both gates are open.
     */
    private static SkipReason checkConfigAndSession(LoadKind loadKind, Boolean sessionPreSplitEnabled) {
        boolean configEnabled = switch (loadKind) {
            case INSERT_FROM_FILES -> Config.enable_tablet_pre_split_for_insert_from_files;
            case BROKER_LOAD -> Config.enable_tablet_pre_split_for_broker_load;
            case INSERT_FROM_TABLE -> Config.enable_tablet_pre_split_for_insert_from_table;
            case MV_REFRESH -> Config.enable_tablet_pre_split_for_mv_refresh;
        };
        if (!configEnabled) {
            return SkipReason.DISABLED_BY_CONFIG;
        }
        boolean sessionEnabled = sessionPreSplitEnabled != null
                ? sessionPreSplitEnabled
                : ConnectContext.getSessionVariableOrDefault().isEnableTabletPreSplit();
        if (!sessionEnabled) {
            return SkipReason.DISABLED_BY_SESSION;
        }
        return null;
    }

    private static boolean areSortKeyColumnsSupported(OlapTable table) {
        // Use the same sort-key accessor the substrate's BE-side
        // validate_new_tablet_ranges expects boundaries to match. For
        // DUPLICATE KEY + ORDER BY tables the substrate's sort-key arity
        // includes the ORDER BY trailing columns that the KEY clause omits;
        // boundaries produced from getKeyColumnsInOrder() (KEY columns only)
        // would mismatch the substrate's expected schema and trigger the
        // identical-fallback safety net.
        List<Column> sortKeyColumns = MetaUtils.getRangeDistributionColumns(table);
        if (sortKeyColumns.isEmpty()) {
            return false;
        }
        // Every sort-key column must be scalar — the sampler projects all of them
        // and BoundaryPlanner per-column-validates each at plan time. Rejecting
        // unsupported trailing columns here (UNSUPPORTED_SORT_KEY) is cheaper
        // than running the sampler only to fail at decode/validation with
        // SAMPLE_FAILED. Deeper per-column validation (decimal precision/scale,
        // primitive-type match against sampler tuples) is still BoundaryPlanner's
        // job at plan time.
        for (Column column : sortKeyColumns) {
            if (!column.getType().isScalarType()) {
                return false;
            }
        }
        return true;
    }

    /**
     * Run eligibility, sample, plan, and admit the reshard job to
     * {@link com.starrocks.alter.reshard.TabletReshardJobMgr}, then return
     * immediately — the reshard daemon completes the split asynchronously.
     *
     * <p>This is the non-blocking submit entry point used by the integrating
     * load path. The load hook drives the await separately via
     * {@link #awaitFinishedAllowingFallback} or
     * {@link #awaitCombinedJobAllowingFallback}, which fail-safe on timeout
     * rather than aborting the load. The strict synchronous-await variant
     * {@link #runPreSplit} also exists for callers that want abort-on-timeout
     * semantics; it cannot be used from inside the planner because the
     * daemon's {@code TABLET_RESHARD} write-lock acquisition would deadlock
     * with the planner's read-lock.
     *
     * <p>Failures are mapped to {@link PreSplitOutcome.Skipped} with a specific
     * {@link SkipReason} so the load proceeds against the original single tablet:
     * {@link SkipReason#TIMEOUT_PRE_SUBMIT}, {@link SkipReason#SAMPLE_FAILED},
     * {@link SkipReason#NO_USEFUL_CUTS}, {@link SkipReason#SUBMIT_FAILED}. An input smaller than
     * twice the smaller of {@code tablet_reshard_min_split_size} and the pre-split target size
     * is skipped as {@link SkipReason#INPUT_TOO_SMALL}.
     *
     * @param activeComputeNodeCount total provisioned compute nodes in the load's warehouse
     *                               (passed to the pipeline's internal tablet-count selector).
     * @param sessionPreSplitEnabled see {@link #maybeAct}.
     */
    public static PreSplitOutcome submitAsynchronously(
            Database database, OlapTable table, long physicalPartitionId, ScanContext scanContext,
            LoadKind loadKind, PreSplitPipeline pipeline, int activeComputeNodeCount,
            Boolean sessionPreSplitEnabled) {
        Objects.requireNonNull(pipeline, "pipeline");
        Preconditions.checkArgument(activeComputeNodeCount >= 1,
                "activeComputeNodeCount must be >= 1, was %s", activeComputeNodeCount);

        PreSplitOutcome eligibility = maybeAct(database, table, physicalPartitionId, scanContext, loadKind,
                sessionPreSplitEnabled);
        if (!(eligibility instanceof PreSplitOutcome.Eligible)) {
            return eligibility;
        }

        // A route that reads nothing must not consult -- or be blocked by -- sampler-only configuration.
        // SampleRequest rejects a non-positive sampleByteLimit, and tablet_pre_split_sample_byte_limit is
        // mutable, so reading it here would let an operator turn a derived refresh into an unrecorded
        // IllegalArgumentException that escapes to the caller's fail-safe with no skip reason at all.
        // The derived pipeline ignores the request entirely; the placeholder only keeps the shared request
        // type valid.
        long sampleByteLimit = derivedRoute(loadKind)
                ? DERIVED_ROUTE_UNUSED_SAMPLE_BYTE_LIMIT
                : Config.tablet_pre_split_sample_byte_limit;
        SampleRequest sampleRequest = new SampleRequest(
                scanContext, MetaUtils.getRangeDistributionColumns(table), sampleByteLimit, /*seed*/ 0L);
        Duration preSubmitTimeout = Duration.ofSeconds(Config.tablet_pre_split_pre_submit_timeout_seconds);

        Optional<PreSplitPipeline.PreparedReshardJob> prepared;
        long preSubmitStartMillis = System.currentTimeMillis();
        try {
            prepared = pipeline.preSubmit(sampleRequest, activeComputeNodeCount, preSubmitTimeout);
        } catch (PreSplitPreSubmitTimeoutException timeout) {
            LOG.info("Pre-split skipped for table {}: pre-submit phase exceeded {}s — {}",
                    table.getName(), preSubmitTimeout.toSeconds(), timeout.getMessage());
            return skipPostEligibility(SkipReason.TIMEOUT_PRE_SUBMIT);
        } catch (PreSplitSourceUnsupportedException unsupported) {
            LOG.info("Pre-split skipped for table {}: source unsupported — {}",
                    table.getName(), unsupported.getMessage());
            return skipEligibility(unsupported.reason());
        } catch (StarRocksException sampleFailure) {
            LOG.warn("Pre-split skipped for table {}: sampling/planning failed — {}",
                    table.getName(), sampleFailure.getMessage());
            return skipPostEligibility(SkipReason.SAMPLE_FAILED);
        } finally {
            if (MetricRepo.hasInit) {
                MetricRepo.HISTO_TABLET_PRE_SPLIT_PRE_SUBMIT_WAIT_MS.update(
                        System.currentTimeMillis() - preSubmitStartMillis);
            }
        }
        if (prepared.isEmpty()) {
            SkipReason reason = pipeline.emptyPreSubmitReason();
            LOG.info("Pre-split skipped for table {}: no job prepared ({})", table.getName(), reason);
            return new PreSplitOutcome.Skipped(reason);
        }

        PreSplitPipeline.PreparedReshardJob preparedJob = prepared.get();
        try (PreSplitProfile.Scope ignored = PreSplitProfile.startPhase(
                PreSplitProfile.Phase.JOB_SUBMISSION)) {
            pipeline.submit(preparedJob);
        } catch (StarRocksException submitFailure) {
            // Surfaces the structured error so operators can diagnose admission failures
            // (table-state changed, journal write rejected, job-id collision, etc.).
            LOG.warn("Pre-split skipped for table {}: TabletReshardJobMgr rejected admission — {}",
                    table.getName(), submitFailure.getMessage());
            // On a derived route this lands in the eligibility family rather than the sampler-failed one:
            // no sampler ran, so a sampler-failure counter with no matching invocation would break the
            // ratio the invocation counter exists to support. Sampled routes keep their existing family.
            return derivedRoute(loadKind)
                    ? skipEligibility(SkipReason.SUBMIT_FAILED)
                    : skipPostEligibility(SkipReason.SUBMIT_FAILED);
        }
        return new PreSplitOutcome.Submitted(preparedJob);
    }

    /**
     * Build a {@code Skipped} outcome for a post-eligibility failure (the sampler
     * attempted but errored / timed out / could not admit) and record the
     * sampler-failed counter under the reason label. Distinct from
     * {@link #skipEligibility} which records eligibility-gate rejections, where
     * the sampler never ran.
     */
    private static PreSplitOutcome.Skipped skipPostEligibility(SkipReason reason) {
        PreSplitMetrics.recordSamplerFailed(reason);
        return new PreSplitOutcome.Skipped(reason);
    }

    /**
     * Submit pre-split and synchronously wait for FINISHED. Convenience entry
     * point retained for callers that want the full lifecycle (e.g. tests, or
     * future synchronous integrations). The integrating load path uses
     * {@link #submitAsynchronously} instead — running pre-split synchronously
     * while the planner holds metadata locks deadlocks with the reshard
     * daemon's table-state-transition write lock.
     */
    public static PreSplitOutcome runPreSplit(
            Database database, OlapTable table, long physicalPartitionId, ScanContext scanContext,
            LoadKind loadKind, PreSplitPipeline pipeline, int activeComputeNodeCount)
            throws PreSplitPostSubmitTimeoutException {
        PreSplitOutcome outcome = submitAsynchronously(database, table, physicalPartitionId, scanContext,
                loadKind, pipeline, activeComputeNodeCount, /*sessionPreSplitEnabled*/ null);
        // submitAsynchronously only emits Skipped or Submitted — Finished is reached after the await below.
        if (!(outcome instanceof PreSplitOutcome.Submitted submitted)) {
            return outcome;
        }
        Duration postSubmitTimeout = Duration.ofSeconds(Config.tablet_pre_split_post_submit_wait_seconds);
        try {
            awaitFinishedAndRecordMetrics(pipeline, submitted.preparedJob(), postSubmitTimeout, () -> false);
        } catch (PreSplitPostSubmitTimeoutException timeout) {
            // Strict-abort semantics: caller opted into runPreSplit, so a timeout
            // aborts the calling load. The hard-cap counter was bumped inside
            // awaitFinishedAndRecordMetrics; bump the abort counter and rethrow.
            if (MetricRepo.hasInit) {
                MetricRepo.COUNTER_TABLET_PRE_SPLIT_LOAD_ABORT.increase(1L);
            }
            LOG.warn("Pre-split post-submit timeout for table {} after {}s: {}",
                    table.getName(), postSubmitTimeout.toSeconds(), timeout.getMessage());
            throw timeout;
        } catch (StarRocksException waitFailure) {
            LOG.warn("Pre-split skipped for table {}: admitted job entered terminal-error state — {}",
                    table.getName(), waitFailure.getMessage());
            return new PreSplitOutcome.Skipped(SkipReason.JOB_FAILED_BEFORE_FINISH);
        }
        return new PreSplitOutcome.Finished();
    }

    /**
     * Block on {@link PreSplitPipeline#awaitFinished} for the admitted reshard job
     * and record the latency histogram + post-submit hard-cap counter consistently
     * across the two callers ({@link #runPreSplit} for abort-on-timeout semantics,
     * {@link com.starrocks.alter.reshard.presplit.InsertPreSplitHook} for
     * fail-safe semantics). Translates the generic {@link TimeoutException} the
     * pipeline declares into the package-typed
     * {@link PreSplitPostSubmitTimeoutException}; callers decide whether to abort
     * the load or fall back. Always updates the histogram, including on timeout
     * or failure, so operators see the wait distribution even for failed waits.
     */
    static void awaitFinishedAndRecordMetrics(
            PreSplitPipeline pipeline, PreSplitPipeline.PreparedReshardJob preparedJob, Duration timeout,
            BooleanSupplier shouldAbort)
            throws PreSplitPostSubmitTimeoutException, StarRocksException {
        long postSubmitStartMillis = System.currentTimeMillis();
        try (PreSplitProfile.Scope ignored = PreSplitProfile.startPhase(
                PreSplitProfile.Phase.RESHARD_WAIT)) {
            pipeline.awaitFinished(preparedJob, timeout, shouldAbort);
        } catch (TimeoutException timeoutException) {
            if (MetricRepo.hasInit) {
                MetricRepo.COUNTER_TABLET_PRE_SPLIT_POST_SUBMIT_HARD_CAP.increase(1L);
            }
            throw PreSplitPostSubmitTimeoutException.from(timeoutException);
        } finally {
            if (MetricRepo.hasInit) {
                MetricRepo.HISTO_TABLET_PRE_SPLIT_POST_SUBMIT_WAIT_MS.update(
                        System.currentTimeMillis() - postSubmitStartMillis);
            }
        }
    }

    /**
     * Fail-safe wrapper around {@link #awaitFinishedAndRecordMetrics}: any
     * timeout or wait failure is logged and the calling load proceeds without
     * abort against whatever tablet layout is currently visible.
     * {@code tablet_pre_split_load_abort} is intentionally not incremented;
     * the inner helper still updates the latency histogram and bumps the
     * hard-cap counter on timeout.
     *
     * <p>Used by the INSERT hook ({@link InsertPreSplitHook}), which runs before
     * {@code StatementPlanner.plan()} begins the load txn. Broker Load waits only for the
     * layout, through {@link #awaitCombinedJobLayoutReadyAllowingFallback}.
     *
     * @param loadKind      which integration path is calling — supplies the
     *                      operator-facing display name for log messages.
     * @param shouldAbort   polled between pipeline polls; once it returns
     *                      {@code true} the helper logs and returns
     *                      immediately so the caller's pool slot is released
     *                      (the calling load has been cancelled or timed out
     *                      mid-wait). Pass {@code () -> false} to disable.
     */
    public static void awaitFinishedAllowingFallback(
            LoadKind loadKind, OlapTable olapTable,
            PreSplitPipeline pipeline, PreSplitPipeline.PreparedReshardJob preparedJob,
            BooleanSupplier shouldAbort) {
        Duration postSubmitTimeout = Duration.ofSeconds(Config.tablet_pre_split_post_submit_wait_seconds);
        String loadKindLabel = loadKind.displayName();
        try {
            awaitFinishedAndRecordMetrics(pipeline, preparedJob, postSubmitTimeout, shouldAbort);
            PreSplitProfile.recordOutcome("FINISHED");
        } catch (PreSplitPostSubmitTimeoutException timeout) {
            PreSplitProfile.recordOutcome("RESHARD_WAIT_TIMEOUT_FALLBACK");
            LOG.warn("Pre-split awaitFinished timed out for {} on table {} after {}s; "
                            + "load will proceed without abort against the currently visible layout: {}",
                    loadKindLabel, olapTable.getName(), postSubmitTimeout.toSeconds(), timeout.getMessage());
        } catch (StarRocksException waitFailure) {
            PreSplitProfile.recordOutcome("RESHARD_WAIT_FAILED_FALLBACK");
            LOG.warn("Pre-split awaitFinished failed for {} on table {}; "
                            + "load will proceed without abort against the currently visible layout: {}",
                    loadKindLabel, olapTable.getName(), waitFailure.getMessage());
        }
    }

    /**
     * Multi-partition counterpart of {@link #awaitFinishedAllowingFallback}.
     * Polls {@link TabletReshardJobMgr} for the combined reshard job's terminal
     * state, bounded by {@code tablet_pre_split_post_submit_wait_seconds}.
     *
     * <p>The combined-job path bypasses {@link PreSplitPipeline}'s plan/submit
     * stages ({@code submitForPartitionsCombined} builds and admits the
     * {@link TabletReshardJob} directly), so there is no
     * {@link PreSplitPipeline.PreparedReshardJob} wrapper to feed into the
     * pipeline's polling helper. Same fail-safe contract: timeout / abort /
     * wait failure is logged and the load proceeds without abort. The
     * post-submit latency histogram is updated unconditionally; the hard-cap
     * counter is bumped on timeout.
     *
     * @param loadKind      which integration path is calling — supplies the
     *                      operator-facing display name for log messages.
     * @param shouldAbort   polled between job-state polls; once it returns
     *                      {@code true} the helper logs and returns
     *                      immediately so the caller's pool slot is released
     *                      (the calling load has been cancelled or timed out
     *                      mid-wait). Pass {@code () -> false} to disable.
     */
    public static void awaitCombinedJobAllowingFallback(
            LoadKind loadKind, OlapTable olapTable, TabletReshardJob combinedJob,
            BooleanSupplier shouldAbort) {
        awaitCombinedJob(loadKind, olapTable, combinedJob, shouldAbort, false, null);
    }

    /**
     * Wait only for the job's durable writable layout, not for the end of CLEANING. Dynamic overwrite
     * calls it because it already owns a transaction, so callers on disjoint partitions cannot wait for
     * each other's idle transaction in CLEANING. Broker Load calls it because it begins its transaction
     * only after this returns, and needs nothing from CLEANING.
     * The lease must be the original submitted job's admission lease, never one captured at wait start.
     * Every exit revokes the idle transaction's cleanup exclusion (if any) before the caller replans and writes.
     */
    public static void awaitCombinedJobLayoutReadyAllowingFallback(
            LoadKind loadKind, OlapTable olapTable, TabletReshardJob combinedJob,
            BooleanSupplier shouldAbort, LeaderLease expectedLease) {
        try {
            awaitCombinedJob(loadKind, olapTable, combinedJob, shouldAbort, true, expectedLease);
        } catch (RuntimeException failure) {
            PreSplitProfile.recordOutcome("RESHARD_WAIT_FAILED_FALLBACK");
            LOG.warn("Pre-split layout wait failed for {} on table {}, job {}",
                    loadKind.displayName(), olapTable.getName(), combinedJob.getJobId(), failure);
        } finally {
            combinedJob.clearCleanupExcludedTransactionIds();
        }
    }

    private static void awaitCombinedJob(
            LoadKind loadKind, OlapTable olapTable, TabletReshardJob combinedJob,
            BooleanSupplier shouldAbort, boolean waitForLayoutReady, LeaderLease expectedLease) {
        Duration postSubmitTimeout = Duration.ofSeconds(Config.tablet_pre_split_post_submit_wait_seconds);
        long jobId = combinedJob.getJobId();
        GlobalStateMgr globalState = GlobalStateMgr.getCurrentState();
        TabletReshardJobMgr tabletReshardJobManager = globalState.getTabletReshardJobMgr();
        Instant deadline = Instant.now().plus(postSubmitTimeout);
        long postSubmitStartMillis = System.currentTimeMillis();
        String loadKindLabel = loadKind.displayName();
        try (PreSplitProfile.Scope ignored = PreSplitProfile.startPhase(
                PreSplitProfile.Phase.RESHARD_WAIT)) {
            while (true) {
                if (waitForLayoutReady && !globalState.isLeaderLeaseValid(expectedLease)) {
                    PreSplitProfile.recordOutcome("RESHARD_LEADER_CHANGED_FALLBACK");
                    LOG.warn("Pre-split layout wait lost admission lease for {} on table {}, job {}",
                            loadKindLabel, olapTable.getName(), jobId);
                    return;
                }
                if (shouldAbort.getAsBoolean()) {
                    PreSplitProfile.recordOutcome("RESHARD_WAIT_ABORTED_FALLBACK");
                    LOG.info("Pre-split combined-job await abandoned for {} on table {} (caller " +
                                    "signalled abort); load will proceed against the currently visible layout",
                            loadKindLabel, olapTable.getName());
                    return;
                }
                TabletReshardJob latest = tabletReshardJobManager.getTabletReshardJob(jobId);
                if (latest == null) {
                    PreSplitProfile.recordOutcome("RESHARD_JOB_DISAPPEARED_FALLBACK");
                    LOG.warn("Pre-split combined job {} disappeared for {} on table {}; "
                                    + "load will proceed against the currently visible layout",
                            jobId, loadKindLabel, olapTable.getName());
                    return;
                }
                TabletReshardJob.JobState state = latest.getJobState();
                if ((state.isFinalState() && state != TabletReshardJob.JobState.FINISHED)
                        || (waitForLayoutReady && state == TabletReshardJob.JobState.ABORTING)) {
                    PreSplitProfile.recordOutcome("RESHARD_JOB_FAILED_FALLBACK");
                    LOG.warn("Pre-split combined job {} aborted for {} on table {}: {}; "
                                    + "load will proceed against the currently visible layout",
                            jobId, loadKindLabel, olapTable.getName(), latest.getErrorMessage());
                    return;
                }
                if (waitForLayoutReady ? latest.isLayoutReady() : state == TabletReshardJob.JobState.FINISHED) {
                    if (waitForLayoutReady && !globalState.isLeaderLeaseValid(expectedLease)) {
                        PreSplitProfile.recordOutcome("RESHARD_LEADER_CHANGED_FALLBACK");
                        return;
                    }
                    PreSplitProfile.recordOutcome(waitForLayoutReady ? "LAYOUT_READY" : "FINISHED");
                    return;
                }
                if (Instant.now().isAfter(deadline)) {
                    PreSplitProfile.recordOutcome("RESHARD_WAIT_TIMEOUT_FALLBACK");
                    if (MetricRepo.hasInit) {
                        MetricRepo.COUNTER_TABLET_PRE_SPLIT_POST_SUBMIT_HARD_CAP.increase(1L);
                    }
                    LOG.warn("Pre-split combined job {} did not {} in {}s for {} on table {}; "
                                    + "load will proceed without abort against the currently visible layout",
                            jobId, waitForLayoutReady ? "reach durable layout readiness" : "finish",
                            postSubmitTimeout.toSeconds(), loadKindLabel, olapTable.getName());
                    return;
                }
                try {
                    Thread.sleep(DefaultPreSplitPipeline.DEFAULT_POLL_INTERVAL.toMillis());
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    PreSplitProfile.recordOutcome("RESHARD_WAIT_INTERRUPTED_FALLBACK");
                    LOG.warn("Pre-split combined-job await interrupted for {} on table {}; "
                                    + "load will proceed against the currently visible layout",
                            loadKindLabel, olapTable.getName());
                    return;
                }
            }
        } finally {
            if (MetricRepo.hasInit) {
                MetricRepo.HISTO_TABLET_PRE_SPLIT_POST_SUBMIT_WAIT_MS.update(
                        System.currentTimeMillis() - postSubmitStartMillis);
            }
        }
    }

    /**
     * Pre-split variant of {@link #selectTabletCount(Estimates, int, long)}, sized against
     * {@link #preSplitTargetSize(OlapTable)}.
     *
     * <p>Every load-time pre-split path routes here so one config controls how finely a load's
     * target partitions are carved, independently of the size the background split/merge daemon
     * maintains for the rest of the cluster. Non-load callers (range-rewrite schema change,
     * range rollup) call {@link #selectTabletCount(Estimates, int, long)} with the table's own target
     * instead: they reshape an index that is not being written by a load, so the size the daemon
     * maintains for that table is the right size for them.
     */
    public static int selectPreSplitTabletCount(Estimates estimates, int activeComputeNodeCount, OlapTable table) {
        return selectTabletCount(estimates, activeComputeNodeCount, preSplitTargetSize(table));
    }

    /**
     * Sizing for a load that carves several old tablets with one estimate: the same arithmetic as
     * {@link #selectPreSplitTabletCount} without the {@code tablet_reshard_max_split_count} bound, which limits how many
     * tablets ONE old tablet may split into, not how many a whole load may produce. The caller shares the budget across
     * its tablets and caps each share itself. Saturates at {@link Integer#MAX_VALUE}, which also keeps the compute-node
     * rounding free of overflow. Below the cap the result equals {@link #selectPreSplitTabletCount}.
     */
    static int selectPreSplitTabletBudget(Estimates estimates, int activeComputeNodeCount, OlapTable table) {
        return (int) sizeTabletCount(estimates, activeComputeNodeCount, preSplitTargetSize(table), Integer.MAX_VALUE);
    }

    /**
     * The target tablet size load-time pre-split sizes against: the table's own target when its
     * {@code tablet_reshard_target_size} property is in force, else {@code tablet_pre_split_target_size}
     * when set to a positive value, else the {@code tablet_reshard_target_size} configuration.
     *
     * <p>A load that starts from one catch-all range tablet is bottlenecked on a single writer, and
     * the split count that fixes that is driven by write parallelism, not by the steady-state
     * tablet size the cluster wants to keep. Splitting below {@code tablet_reshard_target_size}
     * is therefore deliberate and self-correcting: the background merge daemon measures against the
     * table's target (its {@code tablet_reshard_target_size} property when in force, else the configuration,
     * which is the case whenever this fallback applies) and merges the finer tablets back after the load.
     */
    @VisibleForTesting
    static long preSplitTargetSize(OlapTable table) {
        long reshardTargetSize = Config.tablet_reshard_target_size;
        long tableTarget = table.getTabletReshardTargetSizeOverride(reshardTargetSize);
        if (tableTarget > 0) {
            return tableTarget;
        }
        long preSplitTargetSize = Config.tablet_pre_split_target_size;
        return preSplitTargetSize > 0 ? preSplitTargetSize : reshardTargetSize;
    }

    /**
     * The input a load needs before pre-split is worth doing: enough to fill two tablets of the size the
     * sizer aligns to ({@code effectiveMinSize}), that is twice the smaller of
     * {@code tablet_reshard_min_split_size} and {@link #preSplitTargetSize}. Returns 0 when that size is not
     * positive, which turns the check off, and saturates at {@code Long.MAX_VALUE}.
     */
    @VisibleForTesting
    static long preSplitFloorBytes(OlapTable table) {
        long smaller = Math.min(Config.tablet_reshard_min_split_size, preSplitTargetSize(table));
        if (smaller <= 0) {
            return 0L;
        }
        return smaller > Long.MAX_VALUE / 2 ? Long.MAX_VALUE : 2 * smaller;
    }

    /**
     * Whether {@code estimatedBytes} is known and below {@link #preSplitFloorBytes}. An estimate of 0 means
     * unknown and never skips. When it returns true the skip has already been recorded in the metrics, the
     * profile and the log.
     */
    static boolean skipBelowPreSplitFloor(OlapTable table, long estimatedBytes, String scope) {
        long floor = preSplitFloorBytes(table);
        if (floor <= 0 || estimatedBytes <= 0 || estimatedBytes >= floor) {
            return false;
        }
        PreSplitMetrics.recordEligibilitySkip(SkipReason.INPUT_TOO_SMALL);
        PreSplitProfile.recordOutcome("SKIPPED: " + SkipReason.INPUT_TOO_SMALL);
        PreSplitProfile.recordEstimatedInputBytes(estimatedBytes);
        LOG.info("Sample-Based Tablet Pre-Split skipped for table {} ({}): estimated input of {} bytes is below "
                + "the pre-split floor of {} bytes", table.getName(), scope, estimatedBytes, floor);
        return true;
    }

    /**
     * Choose how many tablets to split into, sized against a caller-supplied target-size snapshot:
     * load-time pre-split passes {@link #preSplitTargetSize(OlapTable)} through
     * {@link #selectPreSplitTabletCount}, and the non-load callers that reshape an index outside a load
     * (range-rewrite schema change, range rollup) pass {@link OlapTable#getTabletReshardTargetSize()}.
     * Callers that branch on the mutable target config must capture it once and pass the same value
     * here so one sizing decision cannot mix config generations. Every other bound still comes from the
     * {@code tablet_reshard_*} configs.
     *
     * <p>Takes the byte-volume estimate ({@code ceil(estimatedTotalBytes / targetSize)}), rounds it up
     * to a whole multiple of the active compute-node count so tablets spread evenly
     * across nodes, floors it at the node count (so every node gets at least one
     * tablet), and clamps to {@code [2, tablet_reshard_max_split_count]}. Two is the
     * minimum because a single-tablet result is equivalent to skipping pre-split.
     * The {@code max_split_count} cap takes precedence, so a clamped result is not
     * necessarily a multiple of the node count.
     *
     * <p>The compute-node count used for the rounding/floor is itself bounded by how
     * many {@code tablet_reshard_min_split_size} tablets the input can fill
     * ({@code estimatedTotalBytes / tablet_reshard_min_split_size}). This stops a small
     * load on a large cluster from being split into one tiny tablet per node — without
     * it, the node-count floor alone would force {@code activeComputeNodeCount} tablets
     * regardless of how little data there is.
     *
     * @param estimates              full-input estimates from the sampler. Only
     *                               {@link Estimates#totalBytes} is read.
     * @param activeComputeNodeCount total provisioned compute nodes in the load's warehouse.
     *                               Must be {@code >= 1}.
     * @param targetSize             target tablet size in bytes the byte-volume estimate is divided by.
     *                               Must be {@code > 0}.
     */
    public static int selectTabletCount(Estimates estimates, int activeComputeNodeCount, long targetSize) {
        int maxSplitCount = Config.tablet_reshard_max_split_count;
        Preconditions.checkState(maxSplitCount >= 2,
                "tablet_reshard_max_split_count must be >= 2, was %s", maxSplitCount);
        return (int) sizeTabletCount(estimates, activeComputeNodeCount, targetSize, maxSplitCount);
    }

    /**
     * The sizing arithmetic shared by {@link #selectTabletCount(Estimates, int, long)} and
     * {@link #selectPreSplitTabletBudget}; {@code upperBound} is the largest count it may return.
     */
    private static long sizeTabletCount(Estimates estimates, int activeComputeNodeCount, long targetSize,
                                        long upperBound) {
        Objects.requireNonNull(estimates, "estimates");
        Preconditions.checkArgument(activeComputeNodeCount >= 1,
                "activeComputeNodeCount must be >= 1, was %s", activeComputeNodeCount);

        long minSplitSize = Config.tablet_reshard_min_split_size;
        Preconditions.checkState(targetSize > 0,
                "target tablet size must be > 0, was %s", targetSize);
        Preconditions.checkState(minSplitSize > 0,
                "tablet_reshard_min_split_size must be > 0, was %s", minSplitSize);

        // Integer ceil-divide written as (n - 1) / d + 1 with a zero-case guard so it
        // does not overflow when totalBytes is near Long.MAX_VALUE.
        long totalBytes = estimates.totalBytes();
        long byteTargetTabletCount = totalBytes == 0L ? 0L : ((totalBytes - 1) / targetSize) + 1;
        // Clamp to upperBound before the node-count rounding. The final result is
        // capped at upperBound anyway, and clamping first keeps the rounding
        // arithmetic (+ activeComputeNodeCount) from overflowing on a near-
        // Long.MAX_VALUE estimate (tiny target_size + huge input).
        long boundedByteTarget = Math.min(byteTargetTabletCount, upperBound);
        // Bound the node count we align to by how many min-split-size tablets the input can
        // fill (totalBytes / tablet_reshard_min_split_size). Without this, the rounding and
        // node-count floor below would split a small load into one tiny tablet per node on a
        // large cluster. effectiveMinSize is clamped to targetSize so the bound never forces
        // tablets larger than the byte-volume target already implies; max(1, ...) keeps the
        // divisor positive (and yields the minimum 2 after clamping for an empty input).
        long effectiveMinSize = Math.min(minSplitSize, targetSize);
        long maxTabletsByMinSize = totalBytes / effectiveMinSize;
        long alignmentNodeCount = Math.min(activeComputeNodeCount, Math.max(1L, maxTabletsByMinSize));
        // Round the byte-volume estimate up to a whole multiple of the (size-bounded) node
        // count so the tablets distribute evenly. A count that is not a multiple of that node
        // count leaves some nodes owning one more tablet than the rest (e.g. 4 tablets on 3
        // nodes -> 2/1/1), skewing load-write and scan parallelism toward the heavier nodes.
        long nodeAlignedCount =
                ((boundedByteTarget + alignmentNodeCount - 1) / alignmentNodeCount)
                        * alignmentNodeCount;
        long proposed = Math.max(alignmentNodeCount, nodeAlignedCount);
        return Math.max(2L, Math.min(proposed, upperBound));
    }

    /**
     * Multi-partition entry point. Drives per-partition pre-create + boundary
     * planning, then submits ONE combined reshard job spanning every partition
     * whose pre-create + plan succeeded.
     *
     * <p>For each {@link PartitionSamples} entry:
     * <ul>
     *   <li>If the partition's estimated input is positive but below the floor (twice the smaller of
     *       {@code tablet_reshard_min_split_size} and the pre-split target size), it is skipped as
     *       {@link SkipReason#INPUT_TOO_SMALL} before pre-create, unless the estimate may be stale
     *       ({@link PartitionSamples#estimateMayBeStale}). A load whose every partition is below the floor
     *       ends as {@link SkipReason#INPUT_TOO_SMALL}.</li>
     *   <li>If {@code !existsInCatalog}, call
     *       {@link com.starrocks.server.LocalMetastore#addPartitions} to
     *       pre-create. If the partition raced into the catalog after the
     *       grouper's snapshot, the call is skipped and recorded as
     *       {@link PreSplitMetrics.PreCreateResult#ALREADY_EXISTS}.</li>
     *   <li>Re-resolve the post-create state under a brief intensive table
     *       READ lock and verify per-partition eligibility (single base
     *       tablet, empty). Mismatches surface as
     *       {@link SkipReason#PARTITION_NOT_ELIGIBLE_POST_CREATE} for that
     *       partition only; sibling partitions continue.</li>
     *   <li>Compute K_i via {@link #selectTabletCount} and plan boundaries
     *       via {@link BoundaryPlanner#planRowQuantileBoundaries}. K_i &lt; 2
     *       cannot occur (the selector clamps); planner returning no-split
     *       (effectiveK &lt; 2 from duplicate-collapse) yields
     *       {@link SkipReason#NO_USEFUL_CUTS} for that partition.</li>
     * </ul>
     *
     * <p>After the loop, when at least one partition contributed,
     * {@link SplitTabletJobFactory#forExternalBoundaries} builds
     * the combined job and
     * {@link com.starrocks.alter.reshard.TabletReshardJobMgr#addTabletReshardJob}
     * admits it. Any synchronous failure of either step downgrades the whole
     * hook to {@link SkipReason#SUBMIT_FAILED} — the in-flight per-partition
     * Submitted markers are NOT promoted (the load proceeds against the
     * pre-create-only layout).
     *
     * <p>The concurrent same-table race surfaces asynchronously inside
     * {@code SplitTabletJob.runPendingJob}'s {@code setTableState}; the
     * caller's {@code awaitFinishedAllowingFallback} handles
     * {@link SkipReason#JOB_FAILED_BEFORE_FINISH} from there.
     *
     * @param ctx ConnectContext used both for {@code LocalMetastore.addPartitions}
     *            (which reads the caller's compute resource for tablet
     *            allocation) and for any analyzer pass that the entry's
     *            AddPartitionClause defers.
     * @return {@link PreSplitOutcome.SubmittedCombined} on success;
     *         {@link PreSplitOutcome.Skipped} with a specific reason when no
     *         partition contributed or the combined submit failed.
     */
    public static PreSplitOutcome submitForPartitionsCombined(
            Database database, OlapTable table, List<PartitionSamples> partitionSamplesList,
            int activeComputeNodeCount, ConnectContext ctx, ComputeResource loadComputeResource,
            Set<Long> sampledSecondaryIndexMetaIds) {
        return submitForPartitionsCombined(database, table, partitionSamplesList, activeComputeNodeCount,
                ctx, loadComputeResource, sampledSecondaryIndexMetaIds, false, -1L);
    }

    /**
     * Dynamic-overwrite counterpart that creates and resolves transaction-scoped temporary
     * partitions. The already-open overwrite transaction has not started writing, so it is
     * excluded from the reshard job's cleanup watermark wait to avoid a synchronous wait cycle.
     */
    public static PreSplitOutcome submitForTemporaryPartitionsCombined(
            Database database, OlapTable table, List<PartitionSamples> partitionSamplesList,
            int activeComputeNodeCount, ConnectContext ctx, ComputeResource loadComputeResource,
            Set<Long> sampledSecondaryIndexMetaIds, long overwriteTransactionId) {
        Preconditions.checkArgument(overwriteTransactionId > 0,
                "overwriteTransactionId must be positive, was %s", overwriteTransactionId);
        return submitForPartitionsCombined(database, table, partitionSamplesList, activeComputeNodeCount,
                ctx, loadComputeResource, sampledSecondaryIndexMetaIds, true, overwriteTransactionId);
    }

    /**
     * Static-overwrite / explicit INSERT counterpart for temporary partitions that already exist.
     * No transaction is excluded from cleanup: unlike dynamic overwrite, the static overwrite
     * transaction has not been opened before this synchronous pre-split wait.
     *
     * <p>That is true when the job is admitted but does not make the load immune to the job's cleanup
     * watermark, which {@code SplitTabletJob#runRunningJob} captures only at the END of its RUNNING
     * phase. A load whose transaction opens after this wait times out can therefore still fall below it
     * and be waited on by CLEANING. Excluding that transaction would not be sound — by then it is
     * writing to the very tablets CLEANING is about to unregister, which is why dynamic overwrite
     * revokes its own exclusion at the same point and shares the same window. See the note on
     * {@code InsertOverwriteJobRunner#lockForCommitWaitingOutReshard}.
     */
    public static PreSplitOutcome submitForExistingTemporaryPartitionsCombined(
            Database database, OlapTable table, List<PartitionSamples> partitionSamplesList,
            int activeComputeNodeCount, ConnectContext ctx, ComputeResource loadComputeResource,
            Set<Long> sampledSecondaryIndexMetaIds) {
        return submitForPartitionsCombined(database, table, partitionSamplesList, activeComputeNodeCount,
                ctx, loadComputeResource, sampledSecondaryIndexMetaIds, true, -1L);
    }

    private static PreSplitOutcome submitForPartitionsCombined(
            Database database, OlapTable table, List<PartitionSamples> partitionSamplesList,
            int activeComputeNodeCount, ConnectContext ctx, ComputeResource loadComputeResource,
            Set<Long> sampledSecondaryIndexMetaIds, boolean temporaryPartition,
            long cleanupExcludedTransactionId) {
        Objects.requireNonNull(database, "database");
        Objects.requireNonNull(table, "table");
        Objects.requireNonNull(partitionSamplesList, "partitionSamplesList");
        Objects.requireNonNull(ctx, "ctx");
        Objects.requireNonNull(sampledSecondaryIndexMetaIds, "sampledSecondaryIndexMetaIds");
        Preconditions.checkArgument(activeComputeNodeCount >= 1,
                "activeComputeNodeCount must be >= 1, was %s", activeComputeNodeCount);

        // Phase 1: table-level eligibility re-check (defensive against concurrent ALTER
        // between the caller's earlier check and this entry).
        SkipReason tableLevelReason = PreSplitTargets.findEligibleTable(database, table);
        if (tableLevelReason != null) {
            return skipEligibility(tableLevelReason);
        }

        // Phase 2: per-partition pre-create + plan, accumulating into oldTabletIdToRanges.
        // perPartitionResults is parallel-by-input bookkeeping: Skipped(reason) for dropped
        // entries, Submitted(null) sentinel for entries that fed the combined job.
        Map<Long, List<TabletRange>> oldTabletIdToRanges = new LinkedHashMap<>();
        List<PreSplitOutcome> perPartitionResults = new ArrayList<>(partitionSamplesList.size());

        try (PreSplitProfile.Scope ignored = PreSplitProfile.startPhase(
                PreSplitProfile.Phase.PARTITION_AND_BOUNDARY_PLANNING)) {
            for (PartitionSamples entry : partitionSamplesList) {
                PreSplitMetrics.recordPartitionCounted();
                PreSplitOutcome perPartition = planOnePartition(
                        database, table, entry, activeComputeNodeCount, ctx,
                        sampledSecondaryIndexMetaIds, temporaryPartition, oldTabletIdToRanges);
                perPartitionResults.add(perPartition);
            }
        }

        if (oldTabletIdToRanges.isEmpty()) {
            boolean allBelowFloor = !perPartitionResults.isEmpty() && perPartitionResults.stream().allMatch(
                    result -> result instanceof PreSplitOutcome.Skipped skipped
                            && skipped.reason() == SkipReason.INPUT_TOO_SMALL);
            return new PreSplitOutcome.Skipped(allBelowFloor ? SkipReason.INPUT_TOO_SMALL : SkipReason.NO_USEFUL_CUTS);
        }

        // Phase 3: single combined submit. Any synchronous failure here surfaces as
        // SUBMIT_FAILED — the per-partition Submitted-pending markers were never promoted
        // to a real reshard job so callers see "no pre-split happened".
        try (PreSplitProfile.Scope ignored = PreSplitProfile.startPhase(
                PreSplitProfile.Phase.JOB_SUBMISSION)) {
            TabletReshardJob combinedJob = SplitTabletJobFactory.forExternalBoundaries(
                    database, table, oldTabletIdToRanges);
            // Carry the load's acquired compute resource (the one that sized the split) so the job's
            // shard creation + publish run in the load's warehouse. Use prepared.computeResource() (passed
            // in), NOT ctx.getCurrentComputeResource(): the latter can be the session warehouse when the
            // load specifies a different `warehouse` property.
            if (loadComputeResource != null) {
                combinedJob.setWarehouseId(loadComputeResource.getWarehouseId());
            }
            if (cleanupExcludedTransactionId > 0) {
                combinedJob.addCleanupExcludedTransactionId(cleanupExcludedTransactionId);
            }
            boolean handedOff = false;
            try {
                GlobalStateMgr.getCurrentState().getTabletReshardJobMgr().addTabletReshardJob(combinedJob);
                PreSplitOutcome outcome = new PreSplitOutcome.SubmittedCombined(combinedJob, perPartitionResults);
                handedOff = true;
                return outcome;
            } finally {
                // Admission can be durable even when a stale-lease check prevents returning the job.
                // The waiting flow cannot revoke that idle transaction's exclusion on a failed handoff.
                if (!handedOff) {
                    combinedJob.clearCleanupExcludedTransactionIds();
                }
            }
        } catch (StarRocksException submitFailure) {
            LOG.warn("Pre-split combined submit failed for table {}: {}",
                    table.getName(), submitFailure.getMessage());
            return skipPostEligibility(SkipReason.SUBMIT_FAILED);
        } catch (RuntimeException submitFailure) {
            // forExternalBoundaries validates the range list shape and may throw
            // IllegalArgumentException for bad caller-supplied ranges. Map to SUBMIT_FAILED
            // so the load still proceeds against the pre-create-only layout.
            LOG.warn("Pre-split combined submit rejected for table {}: {}",
                    table.getName(), submitFailure.getMessage());
            return skipPostEligibility(SkipReason.SUBMIT_FAILED);
        }
    }

    /**
     * Pre-create (when missing), re-resolve post-create state, and plan
     * boundaries for one {@link PartitionSamples} entry. On success, mutates
     * {@code oldTabletIdToRanges} and returns a {@code Submitted(null)}
     * sentinel; on any per-partition failure, returns a {@link PreSplitOutcome.Skipped}
     * carrying the specific reason. Throwables are caught and mapped — the
     * caller iterates the full list regardless of one entry's outcome.
     *
     * <p>Every visible index (base + rollups) is re-resolved and planned inside a
     * LOCAL {@code {oldTabletId -> ranges}} map; the local map is merged into the
     * combined {@code oldTabletIdToRanges} only after ALL indexes planned
     * successfully. Any throw discards the local map, so a base-only remnant never
     * leaks into the combined submit. A no-cut index is simply omitted from the
     * local map; if EVERY index is no-cut the partition returns
     * {@link SkipReason#NO_USEFUL_CUTS}.
     */
    private static PreSplitOutcome planOnePartition(
            Database database, OlapTable table, PartitionSamples entry,
            int activeComputeNodeCount, ConnectContext ctx,
            Set<Long> sampledSecondaryIndexMetaIds,
            boolean temporaryPartition,
            Map<Long, List<TabletRange>> oldTabletIdToRanges) {
        try {
            if (!entry.estimateMayBeStale()
                    && skipBelowPreSplitFloor(table, entry.estimatedBytes(), "partition " + entry.partitionName())) {
                return new PreSplitOutcome.Skipped(SkipReason.INPUT_TOO_SMALL);
            }
            if (!entry.existsInCatalog()) {
                // Cheap pre-check: if the partition raced into the catalog since the grouper
                // snapshot, skip the addPartitions call and record ALREADY_EXISTS. addPartitions
                // would otherwise silently dedupe — we want the metric to attribute correctly.
                Partition existingPartition = temporaryPartition
                        ? table.getPartition(entry.partitionName(), true)
                        : table.getPartition(entry.partitionName());
                if (existingPartition != null) {
                    PreSplitMetrics.recordPreCreate(PreSplitMetrics.PreCreateResult.ALREADY_EXISTS);
                } else {
                    try {
                        GlobalStateMgr.getCurrentState().getLocalMetastore()
                                .addPartitions(ctx, database, table.getName(), entry.analyzedClause());
                        PreSplitMetrics.recordPreCreate(PreSplitMetrics.PreCreateResult.SUCCEEDED);
                    } catch (Throwable preCreateFailure) {
                        LOG.warn("Pre-split pre-create failed for partition {} on table {}: {}",
                                entry.partitionName(), table.getName(), preCreateFailure.getMessage());
                        PreSplitMetrics.recordPreCreate(PreSplitMetrics.PreCreateResult.FAILED);
                        // Bucket as a post-eligibility (sampler-failed) reason: the eligibility
                        // gate already passed and we attempted real work. Aligns with
                        // SUBMIT_FAILED's bucketing in submitForPartitionsCombined.
                        PreSplitMetrics.recordSamplerFailed(SkipReason.PRE_CREATE_FAILED);
                        return new PreSplitOutcome.Skipped(SkipReason.PRE_CREATE_FAILED);
                    }
                }
            }

            // Always re-resolve the partition's full visible-index target list immediately before
            // planning (existing AND pre-created partitions): the factory does NOT enforce
            // one-tablet-per-index, so a concurrent split could otherwise leak stale targets. A
            // resolved secondary index-id set that no longer equals the sampled set drops the
            // partition here rather than submitting a base-only partial.
            List<IndexPreSplitTarget> resolvedTargets =
                    resolveUnderReadLock(database, table, entry.partitionName(), temporaryPartition,
                            sampledSecondaryIndexMetaIds);
            if (resolvedTargets == null) {
                PreSplitMetrics.recordEligibilitySkip(SkipReason.PARTITION_NOT_ELIGIBLE_POST_CREATE);
                return new PreSplitOutcome.Skipped(SkipReason.PARTITION_NOT_ELIGIBLE_POST_CREATE);
            }

            int requestedTabletCount = selectPreSplitTabletCount(
                    new Estimates(entry.estimatedBytes(), 0L), activeComputeNodeCount, table);
            // Plan every index into a LOCAL map first; merge only on full success so a throw
            // mid-way never leaves a base-only remnant in the combined map. targets.get(0) is the
            // base (resolveVisibleIndexTargets returns base first); the rest are rollups matched
            // to each row's IndexTuple by indexMetaId, never by list position.
            Map<Long, List<TabletRange>> local = new LinkedHashMap<>();
            for (int i = 0; i < resolvedTargets.size(); i++) {
                IndexPreSplitTarget target = resolvedTargets.get(i);
                Long secondaryIndexMetaId = i == 0 ? null : target.indexMetaId();
                SampleSet sampleSet = buildSampleSet(entry, secondaryIndexMetaId);
                BoundaryPlannerResult planResult = BoundaryPlanner.planRowQuantileBoundaries(
                        sampleSet, requestedTabletCount, target.sortKey());
                if (planResult.isNoSplit()) {
                    continue;
                }
                PreSplitProfile.recordBoundariesPlanned(planResult.getBoundaries().size());
                local.put(target.oldTabletId(),
                        DefaultPreSplitPipeline.buildTabletRanges(planResult.getBoundaries()));
            }
            if (local.isEmpty()) {
                PreSplitMetrics.recordEligibilitySkip(SkipReason.NO_USEFUL_CUTS);
                return new PreSplitOutcome.Skipped(SkipReason.NO_USEFUL_CUTS);
            }

            oldTabletIdToRanges.putAll(local);
            // Submitted(null) is a "fed-into-combined-submit" sentinel; promoted at the outer
            // level when the combined job is admitted.
            return new PreSplitOutcome.Submitted(null);
        } catch (StarRocksException planFailure) {
            LOG.warn("Pre-split per-partition planning failed for partition {} on table {}: {}",
                    entry.partitionName(), table.getName(), planFailure.getMessage());
            PreSplitMetrics.recordSamplerFailed(SkipReason.SAMPLE_FAILED);
            return new PreSplitOutcome.Skipped(SkipReason.SAMPLE_FAILED);
        } catch (RuntimeException planFailure) {
            LOG.warn("Pre-split per-partition planning errored for partition {} on table {}: {}",
                    entry.partitionName(), table.getName(), planFailure.getMessage());
            PreSplitMetrics.recordSamplerFailed(SkipReason.SAMPLE_FAILED);
            return new PreSplitOutcome.Skipped(SkipReason.SAMPLE_FAILED);
        }
    }

    /**
     * Acquire an intensive table READ lock and re-resolve the partition's FULL
     * visible-index target list (base first) via
     * {@link PreSplitTargets#resolveVisibleIndexTargets}. Verifies the base index
     * is empty (its row count is not checked by the resolver) and that the
     * resolved secondary index-id set still equals {@code sampledSecondaryIndexMetaIds}.
     * Runs for BOTH existing and pre-created partitions -- always re-resolve
     * immediately before planning, because the factory does NOT enforce
     * one-tablet-per-index and a stale target from the grouper snapshot must be
     * rejected here. Returns {@code null} when any check fails (caller maps to
     * PARTITION_NOT_ELIGIBLE_POST_CREATE).
     */
    private static List<IndexPreSplitTarget> resolveUnderReadLock(
            Database database, OlapTable table, String partitionName, boolean temporaryPartition,
            Set<Long> sampledSecondaryIndexMetaIds) {
        Locker locker = new Locker();
        locker.lockTableWithIntensiveDbLock(database.getId(), table.getId(), LockType.READ);
        try {
            Partition partition = temporaryPartition
                    ? table.getPartition(partitionName, true)
                    : table.getPartition(partitionName);
            if (partition == null) {
                return null;
            }
            PhysicalPartition physicalPartition = partition.getDefaultPhysicalPartition();
            if (physicalPartition == null) {
                return null;
            }
            if (table.getState() != OlapTable.OlapTableState.NORMAL
                    && table.getState() != OlapTable.OlapTableState.TABLET_RESHARD) {
                return null;
            }
            if (table.getState() == OlapTable.OlapTableState.TABLET_RESHARD
                    && GlobalStateMgr.getCurrentState().getTabletReshardJobMgr()
                            .isPhysicalPartitionReshardingLocked(table, physicalPartition.getId())) {
                return null;
            }
            MaterializedIndex baseIndex = physicalPartition.getIndex(table.getBaseIndexMetaId());
            if (baseIndex == null || !PreSplitTargets.isEmptyPartition(physicalPartition, baseIndex)) {
                // resolveVisibleIndexTargets covers base tablet count + sort key, but intentionally
                // not emptiness -- gate that here before resolving the full index set.
                return null;
            }
            List<IndexPreSplitTarget> targets =
                    PreSplitTargets.resolveVisibleIndexTargets(table, physicalPartition);
            if (targets == null) {
                return null;
            }
            Set<Long> resolvedSecondaryIndexMetaIds = new HashSet<>();
            for (int i = 1; i < targets.size(); i++) {
                resolvedSecondaryIndexMetaIds.add(targets.get(i).indexMetaId());
            }
            if (!resolvedSecondaryIndexMetaIds.equals(sampledSecondaryIndexMetaIds)) {
                return null;
            }
            return targets;
        } finally {
            locker.unLockTableWithIntensiveDbLock(database.getId(), table.getId(), LockType.READ);
        }
    }

    /**
     * Project the entry's {@link SampleRow} list into a {@link SampleSet} the
     * {@link BoundaryPlanner} consumes for one index. When
     * {@code secondaryIndexMetaId} is {@code null} the base sort-key tuples are
     * used; otherwise each row's {@link IndexTuple} whose {@code indexMetaId}
     * matches is selected (matched by id, never by list position). Only the
     * per-index tuples and a zero-byte {@link Estimates} are needed here
     * (estimatedBytes already drove K_i selection).
     */
    private static SampleSet buildSampleSet(PartitionSamples entry, Long secondaryIndexMetaId) {
        List<SampleRow> rows = entry.samples();
        List<Tuple> tuples = new ArrayList<>(rows.size());
        for (SampleRow row : rows) {
            List<Variant> values = secondaryIndexMetaId == null
                    ? row.sortKeyTuple() : indexTupleValues(row, secondaryIndexMetaId);
            tuples.add(new Tuple(values));
        }
        return new SampleSet(tuples, Estimates.ZERO);
    }

    /**
     * The values of the row's {@link IndexTuple} tagged with {@code indexMetaId}.
     * The grouper carries exactly one tuple per sampled secondary index, so a
     * missing match signals a corrupt sample and is thrown as a RuntimeException
     * that {@link #planOnePartition} maps to SAMPLE_FAILED (the whole partition,
     * never a base-only remnant).
     */
    private static List<Variant> indexTupleValues(SampleRow row, long indexMetaId) {
        for (IndexTuple indexTuple : row.secondaryIndexTuples()) {
            if (indexTuple.indexMetaId() == indexMetaId) {
                return indexTuple.values();
            }
        }
        throw new IllegalStateException(
                "sample row is missing a secondary-index tuple for index " + indexMetaId);
    }
}
