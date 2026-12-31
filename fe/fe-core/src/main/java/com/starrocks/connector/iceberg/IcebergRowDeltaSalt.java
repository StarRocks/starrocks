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

package com.starrocks.connector.iceberg;

import com.starrocks.catalog.IcebergTable;
import com.starrocks.common.profile.Tracers;
import com.starrocks.connector.statistics.ConnectorMetadataSummaryStore;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.SortField;
import org.apache.iceberg.expressions.Evaluator;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Projections;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.DoubleSupplier;
import java.util.stream.Collectors;

/**
 * Decides the salt of an Iceberg UPDATE / MERGE INTO: over how many drivers it spreads each partition, and in what pieces.
 */
public final class IcebergRowDeltaSalt {
    private static final Logger LOG = LogManager.getLogger(IcebergRowDeltaSalt.class);
    private static final String TRACE = "ICEBERG.rowDeltaSaltBuckets";
    // enough that hardly any two pieces of a partition share a salt: the sink gives every key a driver of its own, but
    // cannot tell apart two pieces that have the same key
    private static final int DISTINCT_BUCKETS = 4096;
    // With more pieces than the open files allow, several share a salt, and several salted partitions a driver: it takes
    // more of them than the drivers the written rows are worth.
    private static final int BUCKETS_PER_DRIVER = 4;
    // a partition is spread over one more driver, which writes one more file, for this many rows
    private static final long MIN_ROWS_PER_DRIVER = 1_000_000;
    // open files, so memory, of one driver if the statement writes every partition its conditions leave
    private static final int MAX_WRITERS_PER_DRIVER = 16;
    // A partition has a segment for every so many drivers, thus as many drivers that write it. Each of them adds a data
    // file and, for each data file it has a segment of, a delete file.
    private static final int DRIVERS_PER_SEGMENT = 5;
    // the rows the statement writes of one segment: fewer add small files
    private static final long MIN_ROWS_PER_SEGMENT = 2_000_000;
    // Rows next to each other are in more segments than they fill: the estimate may be half of them, and both ends of each
    // stretch of them add a segment. So the segments are this many times longer than such rows would need.
    private static final int ADJACENT_ROWS_MARGIN = 4;
    // But the partitions written have no more segments than this for each driver, unless those of a whole partition: in many
    // partitions the ends of the stretches alone make many files, however few rows are written.
    private static final int MAX_SEGMENTS_PER_DRIVER = 2;

    /**
     * The rows of a data file whose {@code _pos / segmentRows} is the same take one of {@code buckets} salts, all rows of
     * the file if segmentRows is 0.
     */
    public record Salt(int buckets, long segmentRows) {
        private static final Salt NONE = new Salt(1, 0);
    }

    // The partitions the conditions leave. A row is in one of partitionRows rows and partitionFiles files on average.
    // Without a salt, unsaltedDrivers drivers write one of them. If scattered, the statement is taken to write some rows of
    // every segment, else all rows of a segment or none, so rows next to each other.
    private record Candidates(long partitions, long files, long rows, double partitionRows, double partitionFiles,
                              long drivers, int unsaltedDrivers, boolean scattered) {
        // for a statement that writes so many rows, all in so many of the partitions
        Salt salt(long written, double writtenRows) {
            // of each partition it writes
            double writtenShare = writtenRows * partitions / written / rows;
            // of the partition that a row is in on average, not of a small one
            double segments = Math.min((double) drivers / DRIVERS_PER_SEGMENT,
                    partitionRows * (scattered ? writtenShare : 1) / MIN_ROWS_PER_SEGMENT);
            // rows next to each other are in this part of the partition, which has the segments then
            double writtenPart = scattered ? 1 : Math.min(1, ADJACENT_ROWS_MARGIN * writtenShare);
            double longest = partitionRows / segments;
            double shortest = Math.min(longest, written * partitionRows / (MAX_SEGMENTS_PER_DRIVER * drivers));
            long segmentRows = (long) Math.ceil(Math.max(MIN_ROWS_PER_DRIVER, Math.max(shortest, longest * writtenPart)));
            // of all partitions, as if it wrote as much of each: each file ends with a shorter segment
            double pieces = files * writtenPart + rows * (scattered ? 1 : writtenShare) / segmentRows;
            long buckets = (long) Math.min(MAX_WRITERS_PER_DRIVER * drivers / partitions,
                    Math.min(BUCKETS_PER_DRIVER * writtenRows / written, rows / partitions) / MIN_ROWS_PER_DRIVER);
            return written * unsaltedDrivers >= drivers
                    || Math.min(buckets, (long) Math.max(partitionFiles, segments)) <= unsaltedDrivers
                    ? Salt.NONE : new Salt(pieces <= buckets * partitions ? DISTINCT_BUCKETS : (int) buckets, segmentRows);
        }
    }

    private IcebergRowDeltaSalt() {
    }

    /**
     * The drivers shared out over the partitions the statement writes, several salted partitions for each, when these
     * are too few to keep the drivers busy; 1, the partition shuffle, when they are enough. That hashes the source
     * column between the nodes and the partition value within one: one driver writes a partition of an identity field,
     * and one per node a partition of any other transform. With enough partitions it is not even either, as several hash
     * to one driver, but so do salted partitions, which only add files and open writers then.
     * <p>
     * {@code conjuncts} leave the partitions the statement may write. If they select all rows of these, it writes them
     * whole. Else {@code estimatedRows}, the optimizer's estimate, tells how many rows it writes. For whole partitions
     * the estimate is not used: ANALYZE samples, so it puts the rows of the newest day, which the sample may miss, at 1.
     * <p>
     * A statement that is {@code joined}, so filtered by what it reads when it runs, is taken to write as few of the
     * partitions as hold that many rows: an UPDATE of one day by {@code day IN (SELECT ...)} writes one partition, but no
     * condition says so. The files the drivers may have open bound the salt in case the rows are in more partitions than
     * that. An infinite estimate, as the joined columns have no statistics, gives 1.
     * <p>
     * Also 1 when a salt spreads a partition no wider than the partition shuffle, over at most as many drivers as it has
     * segments, and when the partitions or the written rows are few. And with a file of an earlier partition spec, as its
     * partition does not tell how many partitions of the current spec its rows go to.
     * <p>
     * The segments of a data file go to different drivers, so a few large files are spread evenly too. Each driver that
     * gets one writes a position delete file for it, so the fewer rows of the partitions are written, the longer the
     * segments. But the shorter if {@code filterColumns}, the columns of the table that the conditions, joins and subqueries
     * use, are partition columns: such rows are taken to be next to each other in a file, so in few of its segments, unless
     * the table is sorted by another column. Only for a V2 table: a V3 data file has a single deletion vector, which one
     * driver has to write.
     * <p>
     * Reads the kept {@link IcebergPartitionSummary} of any snapshot: every UPDATE makes a new snapshot, but hardly
     * changes the partitions. 1 without a summary, which the scan's row count then asks for.
     */
    public static Salt decide(IcebergTable table, List<ScalarOperator> conjuncts, boolean joined,
                              Set<String> filterColumns, int nodes, int driversPerNode, DoubleSupplier estimatedRows) {
        try {
            if (!(ConnectorMetadataSummaryStore.get().kept(IcebergPartitionSummary.tableKey(table.getUUID()))
                    instanceof IcebergPartitionSummary summary)) {
                return unsalted("no partition summary");
            }
            if (!summary.foldedRanges.isEmpty()) {
                return unsalted("too many partitions to count");
            }
            org.apache.iceberg.Table nativeTable = table.getNativeTable();
            ScalarOperatorToIcebergExpr.IcebergContext context =
                    new ScalarOperatorToIcebergExpr.IcebergContext(nativeTable.schema().asStruct());
            Expression filter = new ScalarOperatorToIcebergExpr().convert(conjuncts, context);
            Map<Integer, Evaluator> evaluators = new HashMap<>();
            // null if a condition has no Iceberg expression, so may leave rows out
            Expression strictFilter = new ScalarOperatorToIcebergExpr().convertStrict(conjuncts, context);
            PartitionSpec currentSpec = nativeTable.spec();
            Evaluator selectsAllRows = strictFilter == null ? null : new Evaluator(currentSpec.partitionType(),
                    Projections.strict(currentSpec, true).project(strictFilter), true);
            boolean whole = !joined;
            long partitions = 0;
            long files = 0;
            long rows = 0;
            // by the rows of the partitions
            double weightedRows = 0;
            double weightedFiles = 0;
            for (int i = 0; i < summary.liveKeys.length; i++) {
                Evaluator evaluator = evaluators.computeIfAbsent(summary.liveSpecIds[i], specId -> {
                    PartitionSpec spec = nativeTable.specs().get(specId);
                    return new Evaluator(spec.partitionType(), Projections.inclusive(spec, true).project(filter), true);
                });
                if (evaluator.eval(summary.liveKeys[i])) {
                    if (summary.liveSpecIds[i] != currentSpec.specId()) {
                        return unsalted("files of an earlier partition spec");
                    }
                    whole = whole && selectsAllRows != null && selectsAllRows.eval(summary.liveKeys[i]);
                    partitions++;
                    files += summary.liveCounts[i].files;
                    long liveRows = summary.liveCounts[i].liveRows();
                    rows += liveRows;
                    weightedRows += (double) liveRows * liveRows;
                    weightedFiles += (double) liveRows * summary.liveCounts[i].files;
                }
            }
            if (rows == 0) {
                return unsalted("no rows match");
            }
            // the drivers that write one partition without a salt
            int unsaltedDrivers = currentSpec.fields().stream().allMatch(field -> field.transform().isIdentity()) ? 1 : nodes;
            Set<String> orderedColumns = currentSpec.fields().stream().filter(field -> field.transform().preservesOrder())
                    .map(field -> nativeTable.schema().findColumnName(field.sourceId()))
                    .collect(Collectors.toCollection(() -> new TreeSet<>(String.CASE_INSENSITIVE_ORDER)));
            boolean scattered = !whole && (filterColumns.isEmpty() || !orderedColumns.containsAll(filterColumns)
                    || sortedByAnotherColumn(nativeTable, filterColumns));
            Candidates candidates = new Candidates(partitions, files, rows, weightedRows / rows, weightedFiles / rows,
                    (long) nodes * driversPerNode, unsaltedDrivers, scattered);
            long written = joined ? 1 : partitions;
            double writtenRows = rows;
            Salt salt = candidates.salt(written, writtenRows);
            if (!whole && salt != Salt.NONE) {
                writtenRows = estimatedRows.getAsDouble();
                if (joined && !Double.isFinite(writtenRows)) {
                    return unsalted("no statistics of the joined columns, " + partitions + " partitions");
                }
                writtenRows = Math.max(1, Math.min(writtenRows, rows));
                if (joined) {
                    written = (long) Math.ceil(writtenRows * partitions / rows);
                }
                salt = candidates.salt(written, writtenRows);
            }
            return record(salt, partitions + " partitions, " + files + " files, " + rows + " rows, " + (long) writtenRows
                    + " rows written to " + written + " partitions, " + nodes + " nodes with " + driversPerNode + " drivers");
        } catch (RuntimeException e) {
            LOG.warn("Failed to decide the salt buckets of Iceberg table {}, not using any", table.getName(), e);
            return Salt.NONE;
        }
    }

    // Whether a column other than filterColumns comes first in the sort order of the files of a partition, so the rows these
    // select are all over a file. The column of an identity field has one value in a partition, so does not order it.
    private static boolean sortedByAnotherColumn(org.apache.iceberg.Table table, Set<String> filterColumns) {
        Set<Integer> constants = table.spec().identitySourceIds();
        Set<Integer> filterIds = filterColumns.stream().map(name -> table.schema().caseInsensitiveFindField(name).fieldId())
                .filter(id -> !constants.contains(id)).collect(Collectors.toSet());
        for (SortField field : table.sortOrder().fields()) {
            if (!constants.contains(field.sourceId())) {
                return !filterIds.isEmpty()
                        && !(filterIds.contains(field.sourceId()) && field.transform().preservesOrder());
            }
        }
        return false;
    }

    private static Salt unsalted(String reason) {
        return record(Salt.NONE, reason);
    }

    private static Salt record(Salt salt, String reason) {
        Tracers.record(Tracers.Module.EXTERNAL, TRACE, salt.buckets
                + (salt.segmentRows > 0 ? ", segments of " + salt.segmentRows + " rows: " : ": ") + reason);
        return salt;
    }
}
