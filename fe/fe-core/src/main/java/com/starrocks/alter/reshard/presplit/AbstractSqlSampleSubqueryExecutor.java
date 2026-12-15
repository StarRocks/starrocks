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
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonParser;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Variant;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.util.SqlUtils;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.SimpleExecutor;
import com.starrocks.statistic.StatisticUtils;
import com.starrocks.thrift.TResultBatch;
import com.starrocks.thrift.TResultSinkType;
import com.starrocks.warehouse.cngroup.ComputeResource;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.stream.Collectors;

/**
 * Shared scaffolding for data-tier sample sub-query executors that synthesize a
 * {@code SELECT <sort_key> FROM <source>} sub-query, submit it through
 * {@link SimpleExecutor#executeDQL} on the load's compute resource, and decode
 * the JSON result rows into {@link SampleRow} values.
 *
 * <p>Subclasses implement {@link #resolveSampleSpec} to supply the FROM clause
 * SQL, an optional WHERE predicate, the total input byte count, the compute
 * resource, and the base sort-key / partition projection identifier lists; a
 * subclass may also override {@link #secondaryProjectionIdents} to control how
 * the secondary indexes' sort keys are projected. Everything else —
 * sampling-rate math, projection de-duplication, SQL synthesis, BE invocation,
 * and JSON row decode — is shared here.
 */
abstract class AbstractSqlSampleSubqueryExecutor implements SampleSubqueryExecutor {

    private static final Logger LOG = LogManager.getLogger(AbstractSqlSampleSubqueryExecutor.class);

    /** Soft target row count the sampling rate is sized to deliver. */
    static final int TARGET_SAMPLE_ROW_COUNT = 50_000;

    /**
     * Coarse FE-side estimate of an average input row's serialized byte size,
     * used only to convert the FE-known input byte total into a sampling rate
     * targeting {@link #TARGET_SAMPLE_ROW_COUNT} rows. Wrong by a constant
     * factor is fine — the SQL {@code LIMIT} caps over-sampling and the byte
     * cap in {@link ReservoirSampler} bounds FE memory regardless.
     */
    static final long AVERAGE_ROW_BYTES_ESTIMATE = 256L;

    /**
     * Hard ceiling on rows returned to FE, in addition to the rate-derived
     * Bernoulli filter. Two over-shoot paths are guarded: a small input
     * pushes the rate to ~1.0, and a narrow-column input delivers more rows
     * than expected at a given rate. The 4× factor is large enough to absorb
     * both without truncating an unbiased sample at the cap.
     */
    static final int SAMPLE_ROW_HARD_LIMIT = TARGET_SAMPLE_ROW_COUNT * 4;

    /**
     * Submits a built sampling SELECT under the supplied {@link ComputeResource}
     * and returns the BE-side result batches. Constructor-injected to keep the
     * executor unit-testable without bringing up the full FE planner/coordinator
     * stack — production wires this to {@link SimpleExecutor#executeDQL} via a
     * scoped {@link ConnectContext} carrying the load's compute resource.
     *
     * <p>{@code queryTimeoutSeconds} caps the sub-query's wall-clock runtime
     * ({@code 0} = uncapped); the production runner applies it via
     * {@code query_timeout} on the sample context so an over-budget sample is
     * cancelled by the BE. Test stubs return canned batches and ignore it.
     *
     * <p>{@code loadTimeZone} is the zone the load reads its source in, and {@code sessionSemantics} are the load
     * session's variables the sub-query must parse and evaluate under ({@link SampleSessionSemantics}); the
     * production runner sets both on the sample session. Test stubs implement the three-argument form, which the
     * default five-argument form calls, ignoring both.
     */
    @FunctionalInterface
    interface SampleQueryRunner {
        List<TResultBatch> run(String sampleSql, ComputeResource computeResource, int queryTimeoutSeconds)
                throws StarRocksException;

        default List<TResultBatch> run(String sampleSql, ComputeResource computeResource, int queryTimeoutSeconds,
                                       String loadTimeZone, SampleSessionSemantics sessionSemantics)
                throws StarRocksException {
            return run(sampleSql, computeResource, queryTimeoutSeconds);
        }
    }

    /**
     * Inputs the template needs from a concrete subclass. The FROM clause SQL
     * and optional WHERE predicate are expressed as raw SQL fragments; the byte
     * total and compute resource drive sampling-rate computation and sub-query
     * routing; the projected identifier lists define the logical sort-key and
     * partition-source slots. SQL generation may reuse an earlier result ordinal
     * when both lists contain the same expression.
     *
     * <p>The projection ident lists and the column lists are paired
     * POSITIONALLY: {@code sortKeyProjectionIdents.get(i)} is the SQL the SELECT
     * emits for {@code sortKeyColumns.get(i)}, and likewise for the partition
     * slice. Bundling both in the spec keeps the SELECT projection and the JSON
     * decode in lock-step even when a subclass remaps which source columns back
     * a target column, so the two halves cannot silently desync. Each ident must
     * already be backtick-quoted (e.g. via {@link SqlUtils#getIdentSql}).
     *
     * <p>{@code scannedInputBytes} is what the sample actually reads and sizes its rate for;
     * {@code totalInputBytes} is the whole input, which the estimates report. {@code sessionSemantics} are the load
     * session's variables the sub-query runs under; the constructor that does not take them carries
     * {@link SampleSessionSemantics#NONE}. With {@code predicateAsHitFlag} the predicate is projected last as a
     * 0/1 hit flag instead of filtering in the WHERE clause, and only the rows it flags are decoded.
     */
    protected record SampleSpec(
            String fromClauseSql,
            String whereClauseSqlOrNull,
            long totalInputBytes,
            ComputeResource computeResource,
            List<String> sortKeyProjectionIdents,
            List<String> partitionProjectionIdents,
            List<Column> sortKeyColumns,
            List<Column> partitionSourceColumns,
            long totalInputRows,
            boolean estimateFilteredInput,
            long scannedInputBytes,
            List<Estimates.PartitionSourceBytes> partitionSourceBytes,
            SampleSessionSemantics sessionSemantics,
            boolean predicateAsHitFlag) {
        public SampleSpec(
                String fromClauseSql, String whereClauseSqlOrNull, long totalInputBytes,
                ComputeResource computeResource, List<String> sortKeyProjectionIdents,
                List<String> partitionProjectionIdents, List<Column> sortKeyColumns,
                List<Column> partitionSourceColumns, long totalInputRows, boolean estimateFilteredInput,
                long scannedInputBytes, List<Estimates.PartitionSourceBytes> partitionSourceBytes,
                SampleSessionSemantics sessionSemantics) {
            this(fromClauseSql, whereClauseSqlOrNull, totalInputBytes, computeResource, sortKeyProjectionIdents,
                    partitionProjectionIdents, sortKeyColumns, partitionSourceColumns, totalInputRows,
                    estimateFilteredInput, scannedInputBytes, partitionSourceBytes, sessionSemantics, false);
        }

        public SampleSpec(
                String fromClauseSql, String whereClauseSqlOrNull, long totalInputBytes,
                ComputeResource computeResource, List<String> sortKeyProjectionIdents,
                List<String> partitionProjectionIdents, List<Column> sortKeyColumns,
                List<Column> partitionSourceColumns) {
            this(fromClauseSql, whereClauseSqlOrNull, totalInputBytes, computeResource,
                    sortKeyProjectionIdents, partitionProjectionIdents, sortKeyColumns,
                    partitionSourceColumns, 0L, false, totalInputBytes, List.of(), SampleSessionSemantics.NONE);
        }

        public SampleSpec {
            Objects.requireNonNull(fromClauseSql, "fromClauseSql");
            Objects.requireNonNull(computeResource, "computeResource");
            Objects.requireNonNull(sortKeyProjectionIdents, "sortKeyProjectionIdents");
            Objects.requireNonNull(partitionProjectionIdents, "partitionProjectionIdents");
            Objects.requireNonNull(sortKeyColumns, "sortKeyColumns");
            Objects.requireNonNull(partitionSourceColumns, "partitionSourceColumns");
            Objects.requireNonNull(partitionSourceBytes, "partitionSourceBytes");
            Objects.requireNonNull(sessionSemantics, "sessionSemantics");
            if (totalInputBytes < 0) {
                throw new IllegalArgumentException("totalInputBytes must be non-negative, was " + totalInputBytes);
            }
            if (totalInputRows < 0) {
                throw new IllegalArgumentException("totalInputRows must be non-negative, was " + totalInputRows);
            }
            if (scannedInputBytes < 0 || scannedInputBytes > totalInputBytes) {
                throw new IllegalArgumentException("scannedInputBytes must be within [0, " + totalInputBytes
                        + "], was " + scannedInputBytes);
            }
            // The filtered estimate extrapolates the scanned input's hit ratio to totalInputRows, which
            // is only sound when the scanned input IS the whole input.
            if (estimateFilteredInput && scannedInputBytes != totalInputBytes) {
                throw new IllegalArgumentException("the filtered-input estimate cannot be combined with a file subset");
            }
            if (predicateAsHitFlag && estimateFilteredInput) {
                throw new IllegalArgumentException("the hit flag cannot be combined with the filtered-input estimate");
            }
            if (predicateAsHitFlag && whereClauseSqlOrNull == null) {
                throw new IllegalArgumentException("the hit flag needs a predicate");
            }
        }
    }

    private final String errorPrefix;
    private final SampleQueryRunner sampleQueryRunner;

    AbstractSqlSampleSubqueryExecutor(String errorPrefix, String executorName) {
        this(errorPrefix, defaultRunner(executorName));
    }

    @VisibleForTesting
    AbstractSqlSampleSubqueryExecutor(String errorPrefix, SampleQueryRunner sampleQueryRunner) {
        this.errorPrefix = Objects.requireNonNull(errorPrefix, "errorPrefix");
        this.sampleQueryRunner = Objects.requireNonNull(sampleQueryRunner, "sampleQueryRunner");
    }

    /**
     * Builds the production sub-query runner backed by a {@link SimpleExecutor}
     * named {@code executorName}, so each load path's sample sub-query carries
     * its own audit / profile attribution.
     */
    private static SampleQueryRunner defaultRunner(String executorName) {
        Objects.requireNonNull(executorName, "executorName");
        SimpleExecutor simpleExecutor = new SimpleExecutor(executorName, TResultSinkType.HTTP_PROTOCAL);
        return new SampleQueryRunner() {
            @Override
            public List<TResultBatch> run(String sampleSql, ComputeResource computeResource, int queryTimeoutSeconds)
                    throws StarRocksException {
                return run(sampleSql, computeResource, queryTimeoutSeconds, null, SampleSessionSemantics.NONE);
            }

            @Override
            public List<TResultBatch> run(String sampleSql, ComputeResource computeResource, int queryTimeoutSeconds,
                                          String loadTimeZone, SampleSessionSemantics sessionSemantics)
                    throws StarRocksException {
                return runViaSimpleExecutor(simpleExecutor, sampleSql, computeResource, queryTimeoutSeconds,
                        loadTimeZone, sessionSemantics);
            }
        };
    }

    /**
     * Translate the load's scan context into the FROM clause, optional WHERE
     * predicate, byte total, compute resource, and projected identifier lists
     * needed to synthesize and execute the sampling SELECT. Implementations
     * throw {@link StarRocksException} for any source shape they cannot handle.
     */
    protected abstract SampleSpec resolveSampleSpec(SampleRequest request) throws StarRocksException;

    @Override
    public final SampleExecution execute(SampleRequest request) throws StarRocksException {
        SampleSpec spec = resolveSampleSpec(request);
        double samplingRate = pickSamplingRate(spec.scannedInputBytes());
        int rowLimit = pickRowLimit(request.getSampleByteLimit());
        List<SecondaryIndexSpec> secondaryIndexSortKeys = request.getSecondaryIndexSortKeys();
        List<Column> secondaryColumns = secondaryIndexSortKeys.stream()
                .flatMap(secondaryIndexSpec -> secondaryIndexSpec.sortKey().stream())
                .collect(Collectors.toList());
        boolean hitFlag = spec.predicateAsHitFlag();
        ProjectionLayout projectionLayout = buildProjectionLayout(
                hexStringKeyProjections(spec.sortKeyProjectionIdents(), spec.sortKeyColumns()),
                hexStringKeyProjections(secondaryProjectionIdents(request), secondaryColumns),
                spec.partitionProjectionIdents(),
                hitFlag ? hitFlagProjection(spec.whereClauseSqlOrNull()) : null);
        String sampleSql = buildSampleSqlFromProjection(
                spec.fromClauseSql(), hitFlag ? null : spec.whereClauseSqlOrNull(),
                projectionLayout.projectedIdents(),
                samplingRate, rowLimit, request.getSeed(), request.getScanContext().loadTimeZone());
        List<TResultBatch> resultBatches = runSampleQuery(
                sampleSql, spec.computeResource(), request.getQueryTimeoutSeconds(),
                request.getScanContext().loadTimeZone(), spec.sessionSemantics());
        DecodedSample decoded = decodeRows(
                resultBatches, spec.sortKeyColumns(), secondaryIndexSortKeys, spec.partitionSourceColumns(),
                projectionLayout, hitFlag && !spec.partitionSourceBytes().isEmpty());
        Estimates estimates = hitFlag
                ? estimateHitFilteredInput(spec, decoded)
                : estimateInput(spec, samplingRate, rowLimit, decoded.rows().size());
        return new SampleExecution(decoded.rows().iterator(), estimates);
    }

    /** Rows kept for the sample, plus the hit counts the filtered estimate needs. */
    private record DecodedSample(
            List<SampleRow> rows, long returnedRows, long hitRows,
            Map<List<Variant>, HitCounts> countsByPartitionTuple) {
    }

    private static final class HitCounts {
        long returned;
        long hits;
    }

    /**
     * Sizes the load's filtered input from the sampled hit flags: each partition-source stratum is
     * scaled by its own hit ratio, a stratum with no returned row and the bytes the breakdown leaves
     * out by the pooled ratio. Assumes every scanned row had the same Bernoulli inclusion chance and
     * that a stratum's bytes are proportional to its rows.
     */
    private Estimates estimateHitFilteredInput(SampleSpec spec, DecodedSample sample) {
        long returned = sample.returnedRows();
        long hits = sample.hitRows();
        long totalBytes = spec.totalInputBytes();
        if (returned == 0L) {
            LOG.info("Pre-split {}sample returned no rows: hit ratio unavailable, whole-input estimate used",
                    errorPrefix);
            return new Estimates(totalBytes, spec.totalInputRows(), spec.partitionSourceBytes());
        }
        double pooledRatio = (double) hits / returned;
        long estimatedBytes = 0L;
        long coveredBytes = 0L;
        List<Estimates.PartitionSourceBytes> scaledBreakdown = new ArrayList<>();
        for (Estimates.PartitionSourceBytes stratum : spec.partitionSourceBytes()) {
            HitCounts counts = sample.countsByPartitionTuple().get(stratum.values());
            double ratio = counts == null || counts.returned == 0L
                    ? pooledRatio : (double) counts.hits / counts.returned;
            long bytes = scale(stratum.bytes(), ratio);
            scaledBreakdown.add(new Estimates.PartitionSourceBytes(stratum.values(), bytes));
            estimatedBytes += bytes;
            coveredBytes += stratum.bytes();
        }
        estimatedBytes += scale(Math.max(0L, totalBytes - coveredBytes), pooledRatio);
        LOG.info("Pre-split {}sample: {} of {} returned rows pass the load's filter (ratio {}); "
                + "estimated input {} of {} bytes", errorPrefix, hits, returned, pooledRatio, estimatedBytes, totalBytes);
        return new Estimates(estimatedBytes, scale(spec.totalInputRows(), pooledRatio), scaledBreakdown);
    }

    /** A rounded share never exceeds the count it scales, so the sum cannot pass the listed total or overflow. */
    private static long scale(long count, double ratio) {
        return Math.min(count, Math.round(count * ratio));
    }

    /**
     * Estimates the predicate-filtered input from the Bernoulli sample. External sources expose
     * snapshot-wide bytes/rows, while the INSERT may select only one tenant or date range. Using
     * the observed hit ratio avoids sizing every target partition from the whole Iceberg snapshot.
     * A sample that hits the SQL LIMIT is deliberately treated as snapshot-wide because its true
     * selectivity is censored and under-sizing is worse than a conservative over-estimate.
     */
    private static Estimates estimateInput(SampleSpec spec, double samplingRate, int rowLimit, int sampledRows) {
        if (!spec.estimateFilteredInput() || spec.totalInputRows() <= 0L || sampledRows >= rowLimit
                || samplingRate <= 0.0) {
            return new Estimates(spec.totalInputBytes(), spec.totalInputRows(), spec.partitionSourceBytes());
        }
        long estimatedRows = Math.min(spec.totalInputRows(), Math.max(0L, Math.round(sampledRows / samplingRate)));
        long estimatedBytes = spec.totalInputBytes() == 0L ? 0L : Math.min(spec.totalInputBytes(),
                Math.max(0L, Math.round((double) spec.totalInputBytes() * estimatedRows / spec.totalInputRows())));
        return new Estimates(estimatedBytes, estimatedRows);
    }

    /**
     * Projection idents to SELECT for the request's secondary indexes (rollups), flattened in
     * spec order then per-spec column order. Empty when the request carries no secondary indexes,
     * so the projection is byte-identical to the pre-multi-index SQL. The default projects each
     * column by its own name -- correct when the source is name-aligned to the target. A subclass
     * that remaps source columns back to target columns overrides this to project by the
     * source-table column name instead.
     */
    protected List<String> secondaryProjectionIdents(SampleRequest request) throws StarRocksException {
        List<String> idents = new ArrayList<>();
        for (SecondaryIndexSpec spec : request.getSecondaryIndexSortKeys()) {
            idents.addAll(columnIdentsOf(spec.sortKey()));
        }
        return idents;
    }

    static double pickSamplingRate(long totalFileBytes) {
        if (totalFileBytes <= 0L) {
            return 1.0;
        }
        double rate = (double) TARGET_SAMPLE_ROW_COUNT * AVERAGE_ROW_BYTES_ESTIMATE / totalFileBytes;
        return Math.min(1.0, rate);
    }

    /**
     * Caps the SQL-side {@code LIMIT} at whichever is smaller: the per-feature
     * hard cap, or the FE-memory cap implied by {@code sampleByteLimit}. The
     * byte cap matters because {@code SimpleExecutor.executeDQL} materializes
     * every result batch on the FE heap before this executor decodes — without
     * this cap, a rate over-estimate against narrow rows can balloon FE memory
     * before {@link ReservoirSampler}'s soft byte cap engages.
     */
    static int pickRowLimit(long sampleByteLimit) {
        long rowLimitFromBytes = sampleByteLimit / AVERAGE_ROW_BYTES_ESTIMATE;
        return (int) Math.min(SAMPLE_ROW_HARD_LIMIT, Math.max(1L, rowLimitFromBytes));
    }

    /**
     * Builds the sampling SELECT from the supplied FROM clause, optional WHERE
     * predicate, projected identifier lists, sampling rate, row limit, and seed.
     * Projects every sort-key identifier followed by partition-source identifiers
     * not already present in the SELECT list. The {@code ORDER BY rand(seed XOR
     * 0x5...)} before {@code LIMIT} re-shuffles the {@code WHERE}-survivors so an
     * over-rate truncation does not bias toward earlier files in scan order. When
     * {@code whereClauseSqlOrNull} is null, only the Bernoulli rand filter is
     * emitted in the WHERE clause.
     */
    @VisibleForTesting
    static String buildSampleSql(
            String fromClauseSql, String whereClauseSqlOrNull,
            List<String> sortKeyProjectionIdents, List<String> partitionProjectionIdents,
            double samplingRate, int rowLimit, long seed) {
        return buildSampleSql(fromClauseSql, whereClauseSqlOrNull, sortKeyProjectionIdents, List.of(),
                partitionProjectionIdents, samplingRate, rowLimit, seed);
    }

    /**
     * Extended overload additionally projecting {@code secondaryProjectionIdents}
     * between the sort-key and partition-source slices, for the multi-index
     * data-tier sampler. An empty {@code secondaryProjectionIdents} produces SQL
     * byte-identical to the base overload above.
     */
    @VisibleForTesting
    static String buildSampleSql(
            String fromClauseSql, String whereClauseSqlOrNull,
            List<String> sortKeyProjectionIdents, List<String> secondaryProjectionIdents,
            List<String> partitionProjectionIdents,
            double samplingRate, int rowLimit, long seed) {
        ProjectionLayout projectionLayout = buildProjectionLayout(
                sortKeyProjectionIdents, secondaryProjectionIdents, partitionProjectionIdents, null);
        return buildSampleSqlFromProjection(
                fromClauseSql, whereClauseSqlOrNull, projectionLayout.projectedIdents(),
                samplingRate, rowLimit, seed, null);
    }

    /**
     * Keeps the base and secondary-index projections in their existing positional order, then
     * appends only partition-source expressions that have not already been selected. A partition
     * column may therefore point at an earlier base-key or secondary-key result ordinal. This is
     * intentionally narrower than globally de-duplicating the projection: the existing
     * base/secondary positional contract remains byte-for-byte unchanged. A non-null
     * {@code hitFlagProjectionOrNull} is appended last, never de-duplicated, and its ordinal recorded.
     */
    private static ProjectionLayout buildProjectionLayout(
            List<String> sortKeyProjectionIdents, List<String> secondaryProjectionIdents,
            List<String> partitionProjectionIdents, String hitFlagProjectionOrNull) {
        List<String> projected = new ArrayList<>(
                sortKeyProjectionIdents.size() + secondaryProjectionIdents.size() + partitionProjectionIdents.size());
        projected.addAll(sortKeyProjectionIdents);
        projected.addAll(secondaryProjectionIdents);

        List<Integer> partitionSourceOrdinals = new ArrayList<>(partitionProjectionIdents.size());
        for (String partitionProjectionIdent : partitionProjectionIdents) {
            int ordinal = findProjectionOrdinal(projected, partitionProjectionIdent);
            if (ordinal < 0) {
                ordinal = projected.size();
                projected.add(partitionProjectionIdent);
            }
            partitionSourceOrdinals.add(ordinal);
        }
        int hitFlagOrdinal = -1;
        if (hitFlagProjectionOrNull != null) {
            hitFlagOrdinal = projected.size();
            projected.add(hitFlagProjectionOrNull);
        }
        return new ProjectionLayout(List.copyOf(projected), List.copyOf(partitionSourceOrdinals), hitFlagOrdinal);
    }

    private static String hitFlagProjection(String predicateSql) {
        return "CASE WHEN (" + predicateSql + ") THEN 1 ELSE 0 END";
    }

    private static int findProjectionOrdinal(List<String> projectedIdents, String candidate) {
        for (int ordinal = 0; ordinal < projectedIdents.size(); ordinal++) {
            if (sameProjection(projectedIdents.get(ordinal), candidate)) {
                return ordinal;
            }
        }
        return -1;
    }

    /**
     * Quoted identifiers match case-insensitively, as column names do. Any other projection -- a cast
     * literal or a computed expression -- must match exactly: a string literal inside it is data, so
     * {@code concat('A', x)} and {@code concat('a', x)} are different values.
     */
    private static boolean sameProjection(String projected, String candidate) {
        return isQuotedIdentifier(projected) && isQuotedIdentifier(candidate)
                ? projected.equalsIgnoreCase(candidate)
                : projected.equals(candidate);
    }

    /**
     * Projects each key whose target column is CHAR, VARCHAR or VARBINARY as {@code hex(CAST(<expr> AS VARCHAR))}, so
     * the JSON result carries its exact bytes as ASCII even when they are not valid UTF-8. The CAST makes a non-string
     * source use the string overload of {@code hex} (the BIGINT one hexes the number, not its text) and, being
     * unbounded, truncates nothing. {@code columns} are the target columns paired positionally with
     * {@code projections}; every other projection is returned unchanged.
     */
    private static List<String> hexStringKeyProjections(List<String> projections, List<Column> columns) {
        List<String> result = new ArrayList<>(projections.size());
        for (int index = 0; index < projections.size(); index++) {
            String projection = projections.get(index);
            result.add(isSampledAsHex(columns.get(index)) ? hexProjection(projection) : projection);
        }
        return result;
    }

    private static boolean isSampledAsHex(Column column) {
        return column.getType().isStringType() || column.getType().isBinaryType();
    }

    /**
     * Wraps {@code projection} in {@code hex(CAST(... AS VARCHAR))}. A terminal alias -- {@code " AS "} followed by one
     * complete backtick-quoted identifier at the very end -- stays outside the wrapper; anything else is wrapped whole.
     * An alias whose name itself contains {@code " AS "} or a doubled backtick is kept whole.
     */
    private static String hexProjection(String projection) {
        int aliasStart = terminalAliasStart(projection);
        int expressionEnd = aliasStart < 0 ? projection.length() : aliasStart;
        return "hex(CAST(" + projection.substring(0, expressionEnd) + " AS VARCHAR))" + projection.substring(expressionEnd);
    }

    /** Index of the {@code " AS "} that starts a terminal alias of {@code projection}, or -1 when it has none. */
    private static int terminalAliasStart(String projection) {
        // From the end, the first " AS `" whose remainder is one complete quoted identifier starts the alias.
        for (int candidate = projection.lastIndexOf(ALIAS_PREFIX); candidate > 0;
                candidate = projection.lastIndexOf(ALIAS_PREFIX, candidate - 1)) {
            if (isQuotedIdentifier(projection.substring(candidate + ALIAS_PREFIX.length() - 1))) {
                return candidate;
            }
        }
        return -1;
    }

    private static boolean isQuotedIdentifier(String projection) {
        int closingQuote = projection.length() - 1;
        if (closingQuote < 1 || projection.charAt(0) != '`' || projection.charAt(closingQuote) != '`') {
            return false;
        }
        int index = 1;
        while (index < closingQuote) {
            if (projection.charAt(index) == '`') {
                if (index + 1 == closingQuote || projection.charAt(index + 1) != '`') {
                    return false;
                }
                index += 2;
            } else {
                index++;
            }
        }
        return true;
    }

    private static String buildSampleSqlFromProjection(
            String fromClauseSql, String whereClauseSqlOrNull, List<String> projectedIdents,
            double samplingRate, int rowLimit, long seed, String loadTimeZone) {
        String projection = String.join(", ", projectedIdents);
        long orderShuffleSeed = seed ^ 0x5A5A5A5A5A5A5A5AL;
        String randFilter = "rand(" + seed + ") < " + Double.toString(samplingRate);
        String whereClause = whereClauseSqlOrNull == null
                ? randFilter
                : "(" + whereClauseSqlOrNull + ") AND " + randFilter;
        // SimpleExecutor applies query-scope hints before planning, after configureSampleContext
        // switches warehouses (which replaces session variables). This overrides global/warehouse
        // defaults for UTC-adjusted timestamps and keeps the data and meta tiers in the load's zone.
        String timeZoneHint = loadTimeZone == null ? ""
                : "/*+ SET_VAR(time_zone='" + SqlUtils.escapeSqlString(loadTimeZone) + "') */ ";
        return String.format(
                "SELECT %s%s FROM %s WHERE %s ORDER BY rand(%d) LIMIT %d",
                timeZoneHint, projection, fromClauseSql, whereClause, orderShuffleSeed, rowLimit);
    }

    private List<TResultBatch> runSampleQuery(
            String sampleSql, ComputeResource computeResource, int queryTimeoutSeconds,
            String loadTimeZone, SampleSessionSemantics sessionSemantics) throws StarRocksException {
        try {
            return sampleQueryRunner.run(sampleSql, computeResource, queryTimeoutSeconds, loadTimeZone,
                    sessionSemantics);
        } catch (RuntimeException runtimeFailure) {
            throw new StarRocksException(
                    errorPrefix + "sample sub-query failed: " + runtimeFailure.getMessage(), runtimeFailure);
        }
    }

    /**
     * Production sub-query runner: builds a {@link ConnectContext} pinned to
     * the load's {@link ComputeResource} so the sample executes on the same
     * warehouse the user load will use, not the statistics-default one
     * {@link SimpleExecutor#executeDQL(String)} would build implicitly. Thread-
     * local context handling follows the same prior-context save/restore
     * pattern {@code SimpleExecutor.executeDQL(String)} uses internally.
     */
    private static List<TResultBatch> runViaSimpleExecutor(
            SimpleExecutor simpleExecutor, String sampleSql, ComputeResource computeResource,
            int queryTimeoutSeconds, String loadTimeZone, SampleSessionSemantics sessionSemantics)
            throws StarRocksException {
        ConnectContext priorContext = ConnectContext.get();
        ConnectContext sampleContext = configureSampleContext(StatisticUtils.buildConnectContext(), computeResource,
                queryTimeoutSeconds, loadTimeZone, sessionSemantics);
        sampleContext.setThreadLocalInfo();
        try {
            return simpleExecutor.executeDQL(sampleSql, sampleContext);
        } finally {
            PreSplitProfile.recordSampleQueryId(priorContext, sampleContext.getQueryId());
            ConnectContext.remove();
            if (priorContext != null) {
                priorContext.setThreadLocalInfo();
            }
        }
    }

    /**
     * The number of values from which the sample sub-query's parser reads an IN list as a large IN predicate,
     * or {@link Integer#MAX_VALUE} when that session does not parse large IN predicates. The sub-query is parsed in
     * the session {@link #runViaSimpleExecutor} builds the same way, a statistics context switched to the load's
     * warehouse; {@link #configureSampleContext} then sets the time zone, the carried {@link SampleSessionSemantics}
     * and its own overrides, none of which is {@code enable_large_in_predicate} or
     * {@code large_in_predicate_threshold}, so these are the values its parser reads.
     */
    static int sampleLargeInPredicateThreshold(ComputeResource computeResource) {
        ConnectContext sample = StatisticUtils.buildConnectContext();
        sample.setCurrentWarehouseId(computeResource.getWarehouseId());
        SessionVariable session = sample.getSessionVariable();
        return session.enableLargeInPredicate() ? session.getLargeInPredicateThreshold() : Integer.MAX_VALUE;
    }

    /**
     * Aligns a freshly built {@link ConnectContext} with the load's compute
     * resource. The warehouse id MUST be set before
     * {@code setCurrentComputeResource}: {@code ConnectContext.getCurrentComputeResource}
     * discards and re-acquires the resource if its {@code getWarehouseId()}
     * disagrees with the context's {@code currentWarehouseId}, so omitting
     * the warehouse-id alignment silently routes the sub-query to the
     * statistics-default warehouse instead of the load's.
     *
     * <p>{@code queryTimeoutSeconds > 0} sets {@code query_timeout} on the
     * sample session so the BE cancels an over-budget sample (the data-tier
     * pipeline derives this from the remaining pre-submit budget); {@code 0}
     * leaves the built context's default timeout untouched. This is the seam
     * that makes the pre-submit deadline hard — {@code executeDQL} reads the
     * cap from {@code SessionVariable.toThrift()}, not from any SQL hint.
     *
     * <p>{@code sessionSemantics} -- the load session's variables that decide how the sub-query's expressions parse
     * and evaluate -- go on the final session variable as well, before the sampler's own overrides so that no carried
     * value can undo them. A variable that cannot be set fails the sample rather than letting it run in a session that
     * only partly matches the load's.
     */
    @VisibleForTesting
    static ConnectContext configureSampleContext(
            ConnectContext context, ComputeResource computeResource, int queryTimeoutSeconds, String loadTimeZone,
            SampleSessionSemantics sessionSemantics) throws StarRocksException {
        // setCurrentWarehouseId delegates to setCurrentWarehouse, which REPLACES the session-variable
        // object with a fresh warehouse-defaulted one (re-applying only tracked SET variables). The
        // pre-submit-budget query_timeout is applied via a direct setter (not a tracked SET), so it
        // would be dropped if set before the switch — apply it AFTER, on the final session variable,
        // or an over-budget sample runs to the warehouse/default timeout and blocks the load past the
        // pre-submit budget instead of failing fast and falling back.
        context.setCurrentWarehouseId(computeResource.getWarehouseId());
        context.setCurrentComputeResource(computeResource);
        // Warehouse switching replaces the session defaults. Apply the captured load time zone
        // afterward, even on branches whose SimpleExecutor does not apply SET_VAR hints.
        if (loadTimeZone != null) {
            context.getSessionVariable().setTimeZone(loadTimeZone);
        }
        sessionSemantics.applyTo(context.getSessionVariable());
        // Pin the sample scan to the BASE index. setCurrentWarehouseId above re-clones the session
        // variable, so (like the query_timeout below) disable BOTH async and sync MV/rollup rewrite
        // AFTER the switch or the disable is dropped. Without this, once the table carries sibling
        // rollups the sync-MV/rollup rewrite (on by default) could sample a coarser sibling and skew the
        // tablet boundaries. Mirrors the rewrite-INSERT base pinning in
        // LakeOnlineRewriteJobBase.runPartitionRewrite.
        context.getSessionVariable().setEnableMaterializedViewRewrite(false);
        context.getSessionVariable().setEnableSyncMaterializedViewRewrite(false);
        if (queryTimeoutSeconds > 0) {
            context.getSessionVariable().setQueryTimeoutS(queryTimeoutSeconds);
        }
        context.setNeedQueued(false);
        context.setStartTime();
        return context;
    }

    private DecodedSample decodeRows(
            List<TResultBatch> resultBatches,
            List<Column> sortKeyColumns,
            List<SecondaryIndexSpec> secondaryIndexSortKeys,
            List<Column> partitionSourceColumns,
            ProjectionLayout projectionLayout,
            boolean countPerPartitionTuple) throws StarRocksException {
        List<SampleRow> rows = new ArrayList<>();
        Map<List<Variant>, HitCounts> countsByTuple = new TreeMap<>(Variant::compatibleCompare);
        long returnedRows = 0L;
        long hitRows = 0L;
        boolean hitFlag = projectionLayout.hitFlagOrdinal() >= 0;
        if (resultBatches != null) {
            for (TResultBatch resultBatch : resultBatches) {
                List<ByteBuffer> batchRows = resultBatch.getRows();
                if (batchRows == null) {
                    continue;
                }
                for (ByteBuffer rowBuffer : batchRows) {
                    JsonArray cells = extractDataArray(rowBuffer, projectionLayout.projectedIdents().size());
                    returnedRows++;
                    boolean hit = !hitFlag || isHit(cells.get(projectionLayout.hitFlagOrdinal()));
                    List<Variant> tuple = null;
                    if (hit) {
                        hitRows++;
                        SampleRow row = decodeRow(cells, sortKeyColumns, secondaryIndexSortKeys,
                                partitionSourceColumns, projectionLayout);
                        rows.add(row);
                        tuple = row.partitionSourceTuple();
                    } else if (countPerPartitionTuple) {
                        try {
                            tuple = decodePartitionTuple(cells, partitionSourceColumns, projectionLayout);
                        } catch (StarRocksException e) {
                            // The row belongs to no stratum; it still counts in the pooled ratio.
                        }
                    }
                    if (countPerPartitionTuple && tuple != null) {
                        HitCounts counts = countsByTuple.computeIfAbsent(tuple, t -> new HitCounts());
                        counts.returned++;
                        if (hit) {
                            counts.hits++;
                        }
                    }
                }
            }
        }
        return new DecodedSample(rows, returnedRows, hitRows, countsByTuple);
    }

    /**
     * Decode one HTTP_PROTOCAL JSON row ({@code {"data":[<val0>, ...]}}) into a
     * {@link SampleRow}. The JSON array carries one cell per SQL projection in
     * {@code projectionLayout}. The leading base and secondary-index slices keep
     * their existing positional order. Each partition-source value is read from
     * its mapped result ordinal, which may point into either leading slice when
     * the same column serves both roles, or to a trailing partition-only cell.
     * A CHAR, VARCHAR or VARBINARY key cell holds hex text and decodes to its
     * bytes; a partition source is read as raw text, and since its projection is
     * never a hex wrapper, it never shares such a cell.
     * The logical {@link SampleRow} contract is unchanged: every role still gets
     * a value in its own tuple even when the SQL selected that value only once.
     *
     * <p>Nullable columns accept JSON nulls and decode to
     * {@link com.starrocks.catalog.NullVariant}; non-nullable columns surface a
     * null cell as an executor failure rather than silently dropping the row.
     * Any shape deviation or type-coerce failure becomes a
     * {@link StarRocksException} so the coordinator records SAMPLE_FAILED
     * instead of letting an unchecked exception unwind the load thread.
     */
    private SampleRow decodeRow(
            JsonArray dataArray,
            List<Column> sortKeyColumns,
            List<SecondaryIndexSpec> secondaryIndexSortKeys,
            List<Column> partitionSourceColumns,
            ProjectionLayout projectionLayout) throws StarRocksException {
        List<Variant> sortKeyValues = new ArrayList<>(sortKeyColumns.size());
        for (int columnIndex = 0; columnIndex < sortKeyColumns.size(); columnIndex++) {
            Column column = sortKeyColumns.get(columnIndex);
            sortKeyValues.add(decodeCell(
                    dataArray.get(columnIndex), column, COLUMN_ROLE_SORT_KEY, isSampledAsHex(column)));
        }
        List<IndexTuple> secondaryIndexTuples = new ArrayList<>(secondaryIndexSortKeys.size());
        int cursor = sortKeyColumns.size();
        for (SecondaryIndexSpec secondaryIndexSpec : secondaryIndexSortKeys) {
            List<Column> indexSortKey = secondaryIndexSpec.sortKey();
            List<Variant> indexValues = new ArrayList<>(indexSortKey.size());
            for (Column column : indexSortKey) {
                indexValues.add(decodeCell(
                        dataArray.get(cursor), column, COLUMN_ROLE_SECONDARY_INDEX, isSampledAsHex(column)));
                cursor++;
            }
            secondaryIndexTuples.add(new IndexTuple(secondaryIndexSpec.indexMetaId(), indexValues));
        }
        return new SampleRow(sortKeyValues, decodePartitionTuple(dataArray, partitionSourceColumns, projectionLayout),
                secondaryIndexTuples);
    }

    private List<Variant> decodePartitionTuple(
            JsonArray dataArray, List<Column> partitionSourceColumns, ProjectionLayout layout)
            throws StarRocksException {
        List<Variant> partitionSourceValues = new ArrayList<>(partitionSourceColumns.size());
        for (int columnIndex = 0; columnIndex < partitionSourceColumns.size(); columnIndex++) {
            partitionSourceValues.add(decodeCell(
                    dataArray.get(layout.partitionSourceOrdinals().get(columnIndex)),
                    partitionSourceColumns.get(columnIndex),
                    COLUMN_ROLE_PARTITION_SOURCE, /*hexEncoded=*/ false));
        }
        return partitionSourceValues;
    }

    /** The hit flag must be a scalar 0 or 1; anything else fails the sample rather than counting as a hit. */
    private boolean isHit(JsonElement cell) throws StarRocksException {
        if (cell.isJsonPrimitive()) {
            String value = cell.getAsString();
            if ("1".equals(value)) {
                return true;
            }
            if ("0".equals(value)) {
                return false;
            }
        }
        throw new StarRocksException(errorPrefix + "the hit flag cell is not 0 or 1: " + cell);
    }

    /**
     * Parse {@code rowBuffer} as JSON and return its {@code data} array,
     * validating shape (non-empty UTF-8, root is JSON object, has a
     * {@code data} array, arity matches the expected projection count).
     */
    private JsonArray extractDataArray(ByteBuffer rowBuffer, int expectedArity) throws StarRocksException {
        String jsonRow = StandardCharsets.UTF_8.decode(rowBuffer.duplicate()).toString();
        JsonElement root;
        try {
            root = JsonParser.parseString(jsonRow);
        } catch (RuntimeException parseFailure) {
            throw new StarRocksException(
                    errorPrefix + "row decode failed: " + parseFailure.getMessage(), parseFailure);
        }
        if (!root.isJsonObject()) {
            throw new StarRocksException(errorPrefix + "row root is not a JSON object: " + jsonRow);
        }
        JsonElement dataElement = root.getAsJsonObject().get("data");
        if (dataElement == null || !dataElement.isJsonArray()) {
            throw new StarRocksException(errorPrefix + "row is missing a JSON array `data` field: " + jsonRow);
        }
        JsonArray dataArray = dataElement.getAsJsonArray();
        if (dataArray.size() != expectedArity) {
            throw new StarRocksException(errorPrefix + "expected " + expectedArity
                    + " projected column(s) per row but row carried " + dataArray.size());
        }
        return dataArray;
    }

    /**
     * Coerce one JSON cell into a {@link Variant} of {@code column}'s declared
     * type. Null cells produce a typed {@link Variant#nullVariant} for nullable
     * columns (BoundaryPlanner's compareTo orders {@code NullVariant} lower
     * than any non-null value); non-nullable columns reject null as a schema
     * invariant violation. {@code columnRole} names the projection slice the
     * cell belongs to (sort-key or partition-source) so a non-null violation
     * reports the schema an operator should actually inspect. A {@code hexEncoded}
     * cell holds the value's bytes as hex text and decodes to exactly those bytes.
     */
    private Variant decodeCell(JsonElement valueElement, Column column, String columnRole, boolean hexEncoded)
            throws StarRocksException {
        if (valueElement.isJsonNull()) {
            if (column.isAllowNull()) {
                return Variant.nullVariant(column.getType());
            }
            throw new StarRocksException(errorPrefix + "sample returned a null value for non-nullable "
                    + columnRole + " column " + column.getName());
        }
        try {
            if (hexEncoded) {
                // hex() returns a string; anything else (a number, an array) is not a sampled value.
                if (!valueElement.isJsonPrimitive() || !valueElement.getAsJsonPrimitive().isString()) {
                    throw new IllegalArgumentException("expected a hex string, got " + valueElement);
                }
                return Variant.of(column.getType(), HEX_FORMAT.parseHex(valueElement.getAsString()));
            }
            return Variant.of(column.getType(), valueElement.getAsString());
        } catch (RuntimeException variantFailure) {
            throw new StarRocksException(errorPrefix + "failed to coerce sample value for " + columnRole
                    + " column " + column.getName() + " to " + column.getType().toSql() + ": "
                    + variantFailure.getMessage(),
                    variantFailure);
        }
    }

    private static final String COLUMN_ROLE_SORT_KEY = "sort-key";
    private static final String COLUMN_ROLE_SECONDARY_INDEX = "secondary-index";
    private static final String COLUMN_ROLE_PARTITION_SOURCE = "partition-source";
    private static final String ALIAS_PREFIX = " AS `";
    private static final HexFormat HEX_FORMAT = HexFormat.of();

    /**
     * Physical SELECT list, the result ordinal backing each logical partition-source slot, and the
     * ordinal of the trailing hit flag ({@code -1} when the predicate is not sampled as a flag).
     */
    private record ProjectionLayout(
            List<String> projectedIdents, List<Integer> partitionSourceOrdinals, int hitFlagOrdinal) {
    }

    /**
     * Converts a list of raw column names into backtick-quoted SQL identifiers
     * suitable for embedding in a SELECT projection.
     */
    protected static List<String> identsOf(List<String> columnNames) {
        return columnNames.stream().map(SqlUtils::getIdentSql).collect(Collectors.toList());
    }

    /**
     * Backtick-quotes each column's own name into a SQL identifier. Column-typed sibling of
     * {@link #identsOf}, shared by the default {@link #secondaryProjectionIdents} and by
     * name-aligned subclasses that project by target column name.
     */
    protected static List<String> columnIdentsOf(List<Column> columns) {
        return columns.stream().map(column -> SqlUtils.getIdentSql(column.getName())).collect(Collectors.toList());
    }
}
