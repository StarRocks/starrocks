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

/**
 * Reason {@link TabletPreSplitCoordinator#maybeAct} declined to pre-split.
 * One value per eligibility branch; each value is a stable label for the
 * skip-metric bvar so operators can tell at a glance why pre-split was not
 * exercised.
 */
public enum SkipReason {
    /** Operator-side feature gates ({@code enable_tablet_pre_split_for_*}) are off. */
    DISABLED_BY_CONFIG,
    /** Per-session opt-out ({@code SET enable_tablet_pre_split = false}). */
    DISABLED_BY_SESSION,
    /**
     * Target is not a cloud-native (shared-data) table. The reshard substrate
     * requires cloud-native, so this must be gated at the table level before the
     * multi-partition path pre-creates any partition that the factory would then
     * reject.
     */
    NOT_CLOUD_NATIVE,
    NOT_RANGE_DISTRIBUTION,
    TABLE_NOT_NORMAL,
    HAS_MATERIALIZED_VIEW_OR_ROLLUP,
    MULTIPLE_BASE_INDEX_TABLETS,
    PARTITION_NOT_EMPTY,
    UNSUPPORTED_SORT_KEY,
    /**
     * A column the sampler has to project -- the base sort key, a visible rollup's sort key, or a
     * partition source column -- is absent from the resolved INSERT projection. Reached by an
     * INSERT-from-FILES whose target column is legitimately absent from the inferred
     * {@code FILES()} schema (a {@code BY NAME} load defaults it, or reads it NULL under
     * {@code fill_mismatch_column_with=null}), and by an INSERT whose explicit target column list
     * omits a nullable partition column.
     *
     * <p>Deliberately NOT recorded for a projection-shape rejection (a duplicate output name, a
     * by-position arity mismatch, a foreign-qualified slot), a computed or NULL projection, a
     * generated column, nor for a key made only of literals:
     * those decline for reasons that have nothing to do with a missing column, and a wrong reason
     * sends an operator to the wrong place.
     */
    SOURCE_MISSING_SAMPLED_COLUMN,
    /**
     * A sampled INSERT column is supplied by an expression the sampler cannot reproduce, or reads a FILES
     * column that column-type push-down reads at another target column's type.
     */
    UNSUPPORTED_SAMPLED_PROJECTION,
    /**
     * A sampled column is a generated column the sampler cannot compute the way the load does. The FE
     * log names the exact reason.
     */
    UNSUPPORTED_GENERATED_COLUMN,
    /**
     * The INSERT's query is not one SELECT the sampler can re-issue against {@code FILES()} or a single
     * plain table: for example a set operation, CTE, join, subquery in FROM, a table modifier, or a
     * projection {@code InsertPreSplitHook#hasSupportedProjectionShape} rejects. Recorded only for a
     * target the sampled routes would otherwise accept, so INSERTs into other tables add nothing; a
     * target whose partition checks fail before sampling records that check's reason instead.
     * Not counted: {@code VALUES}, a SELECT without FROM, and subqueries or set operations built only
     * from these. CTE references are not followed, so a query that reads a CTE in FROM is counted even
     * when the CTE's rows are inline.
     */
    UNSUPPORTED_SOURCE_SHAPE,
    /** Catalog snapshot did not resolve the partition or base index — load surfaces this error. */
    METADATA_NOT_RESOLVED,
    /** Pre-submit phase (sample + plan + build job) exceeded its timeout. */
    TIMEOUT_PRE_SUBMIT,
    /** Sampler or boundary planner failed for a non-timeout reason — load proceeds without pre-split. */
    SAMPLE_FAILED,
    /** Planner concluded no useful split exists (no distinct cuts above the minimum). */
    NO_USEFUL_CUTS,
    /**
     * Submission of the reshard job to {@code TabletReshardJobMgr} failed (state check, journal, etc.).
     * On the derived tier this also covers the reshard-job factory refusing to build the job at all —
     * by then the cuts exist, so it is not a {@link #DERIVATION_FAILED}.
     */
    SUBMIT_FAILED,
    /** Admitted reshard job entered a terminal-error state (CANCELLED, etc.) before reaching FINISHED. */
    JOB_FAILED_BEFORE_FINISH,
    /** A partition source column has a type the grouper cannot project into a SQL-parseable string. */
    UNSUPPORTED_PARTITION_COLUMN_TYPE,
    /** A sampled partition tuple could not be turned into a usable AddPartitionClause (formatter null or analyzer threw). */
    INVALID_PARTITION_VALUE,
    /**
     * Manually range-partitioned target: a sampled partition tuple lies outside every declared range
     * the load may write. Dropped rather than pre-created -- the load rejects those rows itself.
     */
    NO_MATCHING_PARTITION,
    /** Grouping produced no usable target partitions (every row dropped). */
    GROUPER_EMPTY,
    /**
     * Catalog raced under the grouper: an existing partition was found by name
     * but its physical partition or base index was no longer available between
     * the {@code getPartition} hit and the index/tablet lookup. Distinct from
     * {@link #INVALID_PARTITION_VALUE} (which signals bad data); this signals
     * a stale catalog snapshot the load can retry against.
     */
    STALE_CATALOG_STATE,
    // Also recorded by the derived tier when the target's visible-index set changes between planning the
    // cuts and building the job -- the same class of stale-snapshot race, seen on a different snapshot.
    /**
     * Multi-partition path: {@link com.starrocks.server.LocalMetastore#addPartitions}
     * threw while pre-creating a target partition. Just this partition is
     * dropped from the combined submit; sibling partitions continue.
     */
    PRE_CREATE_FAILED,
    /**
     * Multi-partition path: after pre-create (or for an existing partition
     * re-resolved under the coordinator's READ lock), the partition no longer
     * meets per-partition eligibility — physical partition or base index
     * missing, multiple tablets, or non-empty. Caused by concurrent ALTER /
     * load between the grouper snapshot and the coordinator's re-resolve.
     */
    PARTITION_NOT_ELIGIBLE_POST_CREATE,
    /**
     * Target is a materialized view written by anything other than its own refresh, or an incremental
     * MV the derived tier cannot key: more than one visible index, a sort key that is not the single
     * hidden row-id column, or a row id that is an order-preserving encoding of the group-by keys,
     * whose values follow the data. A view without a row id (a PCT view) refreshed by the system is
     * sampled instead. Replaces an older unconditional materialized-view skip that recorded nothing at all.
     */
    MATERIALIZED_VIEW_TARGET,
    /**
     * Derived tier: the estimated output is too small for the row-id key space to be carved usefully.
     * For auto-increment ids, a tablet's share of rows would not stay clear of the gaps that per-node
     * id caching leaves behind, so the split would be unbalanced rather than helpful. For fingerprint
     * ids, each partition's share of the estimate cannot fill two tablets of
     * {@code tablet_reshard_min_split_size}. A multi-partition refresh is also skipped when its estimate
     * calls for no more tablets than it has partitions: each partition's share is then one tablet, which
     * the partition already has, whatever {@code tablet_reshard_min_split_size} is.
     */
    ROW_ID_SPAN_TOO_SMALL,
    /** Derived tier: no usable output-size estimate, so the tablet count cannot be chosen. */
    ESTIMATE_UNAVAILABLE,
    /**
     * Derived tier: the load writes more than one temporary partition of a view keyed by auto-increment
     * row ids. Those ids are allocated from one counter for the whole table, so ids for any single
     * partition form a contiguous band whenever the source is scanned in partition order — cuts spanning
     * the whole id space would then leave most of each partition's tablets empty. Enabling the feature
     * would not change this, which is why it is reported separately from the config gate. Fingerprint row
     * ids are uniform in every partition, so a fingerprint view's partitions are all carved instead and
     * never record this.
     */
    MULTIPLE_TEMPORARY_PARTITIONS,
    /**
     * Derived tier: the boundary source threw. Distinct from {@link #SAMPLE_FAILED}, which belongs to
     * the sampling tiers — the derived tier reads no data, so a failure there is a planning bug or a
     * metadata race, not a sampling problem.
     */
    DERIVATION_FAILED,
}
