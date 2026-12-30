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
import com.starrocks.common.Config;
import com.starrocks.connector.iceberg.IcebergRowDeltaSalt.Salt;
import com.starrocks.connector.statistics.ConnectorMetadataSummaryStore;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.type.IntegerType;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.function.DoubleFunction;
import java.util.function.DoubleSupplier;
import java.util.function.DoubleToIntFunction;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class IcebergRowDeltaSaltTest {
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.optional(1, "day", Types.IntegerType.get()),
            Types.NestedField.optional(2, "id", Types.IntegerType.get()));
    private static final PartitionSpec BY_DAY = PartitionSpec.builderFor(SCHEMA).identity("day").build();
    private static final PartitionSpec BY_30_DAYS = PartitionSpec.builderFor(SCHEMA).truncate("day", 30).build();
    private static final ColumnRefOperator DAY = new ColumnRefOperator(1, IntegerType.INT, "day", true);
    private static final ColumnRefOperator ID = new ColumnRefOperator(2, IntegerType.INT, "id", true);
    private static final long MILLION = 1_000_000;

    @TempDir
    Path tempDir;

    private final ConnectorMetadataSummaryStore store = ConnectorMetadataSummaryStore.get();
    private int fileId;

    @BeforeEach
    @AfterEach
    public void clearStore() {
        store.clear();
    }

    private Table create(PartitionSpec spec) {
        return new HadoopTables(new Configuration()).create(SCHEMA, spec, tempDir.resolve("t").toString());
    }

    // files data files of rowsPerFile rows in each partition field=first, first + step, ...
    private void append(Table table, String field, int first, int step, int partitions, int files, long rowsPerFile) {
        AppendFiles append = table.newAppend();
        for (int p = 0; p < partitions; p++) {
            for (int f = 0; f < files; f++) {
                append.appendFile(DataFiles.builder(table.spec()).withPath("/data/" + (fileId++) + ".parquet")
                        .withFileSizeInBytes(100).withRecordCount(rowsPerFile)
                        .withPartitionPath(field + "=" + (first + p * step)).build());
            }
        }
        append.commit();
    }

    private void summarize(Table table) {
        store.buildNow(IcebergPartitionSummary.tableKey("uuid"), "t",
                IcebergPartitionSummary.builder(table, table.currentSnapshot()));
    }

    private static IcebergTable icebergTable(Table table) {
        IcebergTable icebergTable = mock(IcebergTable.class);
        when(icebergTable.getNativeTable()).thenReturn(table);
        when(icebergTable.getUUID()).thenReturn("uuid");
        return icebergTable;
    }

    private static ScalarOperator compare(ColumnRefOperator column, BinaryType type, int value) {
        return new BinaryPredicateOperator(type, column, ConstantOperator.createInt(value));
    }

    private static final DoubleSupplier NOT_ESTIMATED = () -> {
        throw new AssertionError("estimated");
    };

    private static Salt decide(IcebergTable table, List<ScalarOperator> conjuncts, boolean joined, int nodes,
                               int driversPerNode, DoubleSupplier estimate) {
        Set<String> columns = conjuncts.stream().flatMap(conjunct -> conjunct.getColumnRefs().stream())
                .map(ColumnRefOperator::getName).collect(Collectors.toSet());
        return IcebergRowDeltaSalt.decide(table, conjuncts, joined, columns, nodes, driversPerNode, estimate);
    }

    // on 3 nodes with 5 drivers each, which may have 240 files open; the estimate, which may be far off, is not used if
    // the conditions select whole partitions
    private static int buckets(Table table, ScalarOperator... conjuncts) {
        return decide(icebergTable(table), List.of(conjuncts), false, 3, 5, NOT_ESTIMATED).buckets();
    }

    private static Salt estimated(Table table, double estimate, ScalarOperator... conjuncts) {
        return decide(icebergTable(table), List.of(conjuncts), false, 3, 5, () -> estimate);
    }

    private static int bucketsJoined(Table table, double estimate, ScalarOperator... conjuncts) {
        return decide(icebergTable(table), List.of(conjuncts), true, 3, 5, () -> estimate).buckets();
    }

    @Test
    public void testSharesTheDriversOutOverTheMatchedPartitions() {
        Table table = create(BY_DAY);
        append(table, "day", 1, 1, 100, 40, 2500000);
        // no summary yet
        assertEquals(1, buckets(table, compare(DAY, BinaryType.EQ, 1)));

        summarize(table);
        // a file is in one piece, and the drivers may have the 40 of a partition open: hardly any two share a bucket
        assertEquals(4096, buckets(table, compare(DAY, BinaryType.EQ, 1)));
        assertEquals(4096, buckets(table, compare(DAY, BinaryType.LE, 2)));
        // but not of 7 partitions: as many buckets as they may
        assertEquals(34, buckets(table, compare(DAY, BinaryType.GT, 10), compare(DAY, BinaryType.LE, 17)));
        assertEquals(17, buckets(table, compare(DAY, BinaryType.LE, 14)));
        // a partition for every driver
        assertEquals(1, buckets(table, compare(DAY, BinaryType.LE, 15)));
        // every partition: no condition, or one no partition value decides
        assertEquals(1, buckets(table));
        assertEquals(1, buckets(table, compare(ID, BinaryType.EQ, 1)));
        assertEquals(1, buckets(table, compare(DAY, BinaryType.GT, 100)));
    }

    @Test
    public void testDoesNotSpreadSmallPartitions() {
        Table table = create(BY_DAY);
        append(table, "day", 1, 1, 1, 10, MILLION / 2);
        append(table, "day", 2, 1, 1, 10, MILLION / 10);
        append(table, "day", 3, 1, 1, 1, 3 * MILLION);
        summarize(table);
        assertEquals(5, buckets(table, compare(DAY, BinaryType.EQ, 1)));
        assertEquals(1, buckets(table, compare(DAY, BinaryType.EQ, 2)));
        // a file of less than two segments
        assertEquals(1, buckets(table, compare(DAY, BinaryType.EQ, 3)));
    }

    @Test
    public void testCutsTheDataFiles() {
        Table table = create(BY_DAY);
        append(table, "day", 1, 1, 1, 1, 300 * MILLION);
        append(table, "day", 2, 1, 2, 10, 300 * MILLION);
        append(table, "day", 4, 1, 1, 1, 60 * MILLION);
        summarize(table);
        IcebergTable icebergTable = icebergTable(table);
        List<ScalarOperator> oneFile = List.of(compare(DAY, BinaryType.EQ, 1));
        List<ScalarOperator> manyFiles = List.of(compare(DAY, BinaryType.GE, 2), compare(DAY, BinaryType.LE, 3));
        // a segment for every five drivers in each partition
        assertEquals(new Salt(4096, 100 * MILLION), decide(icebergTable, oneFile, false, 3, 5, NOT_ESTIMATED));
        assertEquals(new Salt(4096, 1000 * MILLION), decide(icebergTable, manyFiles, false, 3, 5, NOT_ESTIMATED));
        assertEquals(new Salt(4096, 3 * MILLION), decide(icebergTable, oneFile, false, 10, 50, NOT_ESTIMATED));
        // of two million rows at least
        assertEquals(new Salt(4096, 2 * MILLION), decide(icebergTable, List.of(compare(DAY, BinaryType.EQ, 4)), false, 10, 50,
                NOT_ESTIMATED));
    }

    // the small partitions do not shorten the segments of a large one, which has most rows
    @Test
    public void testCutsSegmentsForTheLargePartitions() {
        Table table = create(BY_DAY);
        append(table, "day", 1, 1, 1, 1, 900 * MILLION);
        append(table, "day", 2, 1, 9, 1, 10 * MILLION);
        summarize(table);
        // a row is in a partition of (900 * 900 + 9 * 10 * 10) / 990 = 819 million rows on average
        assertEquals(new Salt(4096, 12798296), decide(icebergTable(table), List.of(), false, 10, 32, NOT_ESTIMATED));
    }

    // nor do many of them keep the large one on a single driver
    @Test
    public void testSpreadsALargePartitionAmongManySmallOnes() {
        Table table = create(BY_DAY);
        append(table, "day", 1, 1, 1, 1, 1000 * MILLION);
        append(table, "day", 2, 1, 99, 1, MILLION);
        summarize(table);
        // in 64 segments of (1000 * 1000 + 99) / 1099 / 64 million rows
        assertEquals(new Salt(4096, 14218878), decide(icebergTable(table), List.of(), false, 10, 32, NOT_ESTIMATED));
    }

    // Every file ends with a shorter segment. The 9600 segments are more than the 5120 files that the drivers may open.
    @Test
    public void testCountsTheLastSegmentOfEachFile() {
        Table table = create(BY_DAY);
        append(table, "day", 1, 1, 80, 60, 8 * MILLION);
        summarize(table);
        assertEquals(new Salt(64, 7500000), decide(icebergTable(table), List.of(), false, 10, 32, NOT_ESTIMATED));
    }

    @Test
    public void testCutsAFileForAFewDrivers() {
        Table table = create(BY_DAY);
        append(table, "day", 1, 1, 1, 1, 100 * MILLION + 1);
        summarize(table);
        IntFunction<Salt> salt = drivers -> decide(icebergTable(table), List.of(), false, 1, drivers, NOT_ESTIMATED);
        for (int drivers : List.of(1, 2, 4, 5, 9)) {
            assertEquals(new Salt(1, 0), salt.apply(drivers), drivers + " drivers");
        }
        // rounded up: no segment of the few rows left over
        assertEquals(new Salt(4096, 50 * MILLION + 1), salt.apply(10));
        assertEquals(new Salt(4096, 100 * MILLION / 3 + 1), salt.apply(15));
    }

    @Test
    public void testCutsLongerSegmentsForFewerRows() {
        Table table = create(BY_DAY);
        append(table, "day", 1, 1, 1, 3, 100 * MILLION);
        summarize(table);
        IcebergTable icebergTable = icebergTable(table);
        ScalarOperator day = compare(DAY, BinaryType.EQ, 1);
        ScalarOperator id = compare(ID, BinaryType.LT, 5);
        // no Iceberg expression, so convert() drops it
        ScalarOperator idIsData = new BinaryPredicateOperator(BinaryType.EQ, ID, DAY);
        for (ScalarOperator partOfTheDay : List.of(id, idIsData)) {
            DoubleFunction<Salt> salt = estimate ->
                    decide(icebergTable, List.of(day, partOfTheDay), false, 10, 32, () -> estimate);
            // a segment for every five of the 320 drivers
            assertEquals(new Salt(4096, 4687500), salt.apply(300 * MILLION));
            // two million written rows in each
            assertEquals(new Salt(4096, 8 * MILLION), salt.apply(75 * MILLION));
            assertEquals(new Salt(4096, 16 * MILLION), salt.apply(37.5 * MILLION));
            // whole files
            assertEquals(new Salt(4096, 300 * MILLION), salt.apply(2 * MILLION));
            assertEquals(new Salt(1, 0), salt.apply(1));
        }
        // a join on another column than the day, or conditions on no column of the table, such as rand() < 0.1
        Function<Set<String>, Salt> joined = columns ->
                IcebergRowDeltaSalt.decide(icebergTable, List.of(day), true, columns, 10, 32, () -> 37.5 * MILLION);
        assertEquals(new Salt(4096, 16 * MILLION), joined.apply(Set.of("day", "id")));
        assertEquals(new Salt(4096, 16 * MILLION), joined.apply(Set.of()));
    }

    // Such rows are taken to be next to each other: a segment is written whole or not at all. The fewer they are, the
    // shorter the segments, so that more than a few drivers write them.
    @Test
    public void testCutsShorterSegmentsForAConditionOnThePartitionColumns() {
        Table table = create(BY_30_DAYS);
        append(table, "day_trunc", 0, 30, 1, 3, 100 * MILLION);
        summarize(table);
        IcebergTable icebergTable = icebergTable(table);
        for (Set<String> columns : List.of(Set.of("day"), Set.of("DAY"))) {
            // day IN (SELECT ...)
            DoubleFunction<Salt> salt = estimate ->
                    IcebergRowDeltaSalt.decide(icebergTable, List.of(), true, columns, 10, 32, () -> estimate);
            // those of a whole partition from a quarter of its rows on, as the estimate may be too low
            assertEquals(new Salt(4096, 4687500), salt.apply(300 * MILLION));
            assertEquals(new Salt(4096, 4687500), salt.apply(75 * MILLION));
            assertEquals(new Salt(4096, 1875000), salt.apply(30 * MILLION));
            // of a million rows at least
            assertEquals(new Salt(4096, MILLION), salt.apply(10 * MILLION));
        }
        assertEquals(new Salt(4096, 1875000), decide(icebergTable, List.of(compare(DAY, BinaryType.EQ, 5)), false, 10, 32,
                () -> 30 * MILLION));
        assertEquals(new Salt(4096, 20 * MILLION), IcebergRowDeltaSalt.decide(icebergTable, List.of(), true,
                Set.of("day", "id"), 10, 32, () -> 30.0 * MILLION));
    }

    // The rows of a day are all over a file that is sorted by another column.
    @Test
    public void testCutsLongerSegmentsForFilesSortedByAnotherColumn() {
        Table table = create(BY_30_DAYS);
        append(table, "day_trunc", 0, 30, 1, 3, 100 * MILLION);
        summarize(table);
        Supplier<Salt> salt = () -> decide(icebergTable(table), List.of(compare(DAY, BinaryType.EQ, 5)), false, 10, 32,
                () -> 30 * MILLION);
        table.replaceSortOrder().asc("id").asc("day").commit();
        assertEquals(new Salt(4096, 20 * MILLION), salt.get());
        table.replaceSortOrder().asc(Expressions.bucket("day", 4)).commit();
        assertEquals(new Salt(4096, 20 * MILLION), salt.get());
        table.replaceSortOrder().desc("day").asc("id").commit();
        assertEquals(new Salt(4096, 1875000), salt.get());
        table.replaceSortOrder().asc(Expressions.truncate("day", 5)).commit();
        assertEquals(new Salt(4096, 1875000), salt.get());
    }

    // The column of an identity field has one value in a partition, so does not order the files of it.
    @Test
    public void testSortOrderWithinAPartition() {
        Table table = create(PartitionSpec.builderFor(SCHEMA).identity("day").truncate("id", 30).build());
        append(table, "day=5/id_trunc", 0, 30, 1, 3, 100 * MILLION);
        summarize(table);
        Function<String, Salt> salt = column -> IcebergRowDeltaSalt.decide(icebergTable(table), List.of(), true,
                Set.of(column), 10, 32, () -> 30.0 * MILLION);
        table.replaceSortOrder().asc("day").asc("id").commit();
        assertEquals(new Salt(4096, 1875000), salt.apply("id"));
        // whole partitions
        table.replaceSortOrder().asc("id").commit();
        assertEquals(new Salt(4096, 1875000), salt.apply("day"));
        table.replaceSortOrder().asc("day").asc(Expressions.bucket("id", 4)).commit();
        assertEquals(new Salt(4096, 20 * MILLION), salt.apply("id"));
    }

    // In many partitions the ends of such stretches alone make more segments than there are drivers. So the segments are
    // longer, up to those of a whole partition, until the partitions have two for each driver.
    @Test
    public void testCutsLongerSegmentsForAdjacentRowsOfManyPartitions() {
        Table table = create(BY_30_DAYS);
        append(table, "day_trunc", 0, 30, 30, 1, 100 * MILLION);
        summarize(table);
        IcebergTable icebergTable = icebergTable(table);
        ScalarOperator notWhole = compare(DAY, BinaryType.GE, 5);
        assertEquals(new Salt(4096, 15625000),
                decide(icebergTable, List.of(notWhole), false, 1, 32, () -> 30 * MILLION));
        // 64 segments in four partitions
        assertEquals(new Salt(4096, 6250000), decide(icebergTable,
                List.of(notWhole, compare(DAY, BinaryType.LT, 120)), false, 1, 32, () -> 4 * MILLION));
    }

    // small files, not segments, cut the rows into more pieces than the drivers they are worth
    @Test
    public void testDoesNotSpreadFewRowsOfSmallFiles() {
        Table table = create(BY_30_DAYS);
        append(table, "day_trunc", 0, 30, 1, 300, MILLION);
        summarize(table);
        assertEquals(new Salt(40, MILLION), IcebergRowDeltaSalt.decide(icebergTable(table), List.of(), true, Set.of("day"),
                10, 32, () -> 10.0 * MILLION));
    }

    // Updates of some days of a 10 TB TPC-DS store_sales of 3 years, which wrote about twice the estimated rows. Doris
    // writes 160 data files for a partition, and like us a delete file for every data file that has such rows.
    @Test
    public void testWritesNoMoreFilesThanDorisForSomeDays() {
        Table table = create(BY_30_DAYS);
        append(table, "day_trunc", 0, 30, 25, 20, 14800000);
        append(table, "day_trunc", 750, 30, 12, 20, 37960000);
        summarize(table);
        IcebergTable icebergTable = icebergTable(table);
        // in million rows: estimated, written, of a segment; pieces that the ends of the written rows add; files of Doris
        double[][] updates = {
                {15.2, 30.0, 1.17, 20, 168},
                {60.4, 150.0, 4.67, 47, 179},
                {135.9, 299.9, 8.62, 33, 180}};
        for (double[] update : updates) {
            Salt salt = IcebergRowDeltaSalt.decide(icebergTable, List.of(), true, Set.of("day"), 10, 32,
                    () -> update[0] * MILLION);
            assertEquals(4096, salt.buckets(), update[0] + " million rows");
            assertEquals(update[2], (double) salt.segmentRows() / MILLION, 0.01, update[0] + " million rows");
            double pieces = update[1] * MILLION / salt.segmentRows() + update[3];
            // each adds a data file and a delete file
            assertTrue(2 * pieces <= update[4], update[0] + " million rows: " + 2 * pieces + " files");
        }
        // two partitions and more: 64 segments in each, as if it wrote them whole
        for (double estimate : new double[] {452.9, 905.9, 2763.6, 5459.8}) {
            assertEquals(new Salt(4096, 8618636), IcebergRowDeltaSalt.decide(icebergTable, List.of(), true, Set.of("day"),
                    10, 32, () -> estimate * MILLION), estimate + " million rows");
        }
    }

    // the rows of an id are anywhere in the files of its bucket
    @Test
    public void testCutsLongerSegmentsForAConditionOnABucketColumn() {
        Table table = create(PartitionSpec.builderFor(SCHEMA).bucket("id", 4).build());
        append(table, "id_bucket", 0, 1, 1, 3, 100 * MILLION);
        summarize(table);
        assertEquals(new Salt(4096, 20 * MILLION), IcebergRowDeltaSalt.decide(icebergTable(table), List.of(), true,
                Set.of("id"), 10, 32, () -> 30.0 * MILLION));
    }

    @Test
    public void testSpreadsWiderThanThePartitionShuffleOrNotAtAll() {
        Table table = create(BY_30_DAYS);
        append(table, "day_trunc", 0, 30, 20, 4, 10 * MILLION);
        append(table, "day_trunc", 600, 30, 1, 3, 2 * MILLION);
        summarize(table);
        assertEquals(4096, buckets(table, compare(DAY, BinaryType.GE, 30), compare(DAY, BinaryType.LT, 60)));
        assertEquals(4096, buckets(table, compare(DAY, BinaryType.LT, 120)));
        // one day is in one partition, though the partition value does not tell which rows are of the day
        assertEquals(new Salt(4096, 40 * MILLION / 3 + 1), estimated(table, 10 * MILLION, compare(DAY, BinaryType.EQ, 45)));
        // the partition shuffle writes a partition on a driver of each of the 3 nodes: 5 partitions keep the 5 drivers
        // of a node busy, and 3 segments spread one no wider
        assertEquals(1, buckets(table, compare(DAY, BinaryType.LT, 150)));
        assertEquals(1, buckets(table, compare(DAY, BinaryType.EQ, 601)));
    }

    @Test
    public void testDoesNotSpreadAJoinWithoutStatistics() {
        Table table = create(BY_DAY);
        append(table, "day", 1, 1, 100, 10, 10 * MILLION);
        summarize(table);
        // the rows of one day: 16 open files per driver if they are in all the days, 240 / 40
        assertEquals(1, buckets(table, compare(DAY, BinaryType.LE, 40)));
        assertEquals(6, bucketsJoined(table, 100 * MILLION, compare(DAY, BinaryType.LE, 40)));
        assertEquals(4096, bucketsJoined(table, 100 * MILLION, compare(DAY, BinaryType.EQ, 1)));
        // a few rows of the only day
        assertEquals(1, bucketsJoined(table, 1000, compare(DAY, BinaryType.EQ, 1)));
        for (int days : new int[] {1, 2, 40, 100}) {
            assertEquals(1, bucketsJoined(table, Double.POSITIVE_INFINITY, compare(DAY, BinaryType.LE, days)));
        }
    }

    @Test
    public void testEstimatesTheWrittenPartitions() {
        Table table = create(BY_30_DAYS);
        // 400 million rows a partition
        append(table, "day_trunc", 0, 30, 13, 100, 4 * MILLION);
        summarize(table);
        // on 10 nodes with 8 drivers each
        DoubleToIntFunction buckets = estimate ->
                decide(icebergTable(table), List.of(), true, 10, 8, () -> estimate).buckets();
        // the rows of one partition or less: 16 open files per driver if they are in all 13, 1280 / 13
        assertEquals(98, buckets.applyAsInt(300.0 * MILLION));
        assertEquals(98, buckets.applyAsInt(400.0 * MILLION));
        // of 7 partitions
        assertEquals(98, buckets.applyAsInt(2700.0 * MILLION));
        // the partition shuffle writes 8 partitions on 80 drivers, or all if the optimizer expects too many rows
        assertEquals(1, buckets.applyAsInt(3000.0 * MILLION));
        assertEquals(1, buckets.applyAsInt(6000.0 * MILLION));
        // a million rows a driver, and not worth it for a few
        assertEquals(80, buckets.applyAsInt(20.0 * MILLION));
        assertEquals(1, buckets.applyAsInt(2.0 * MILLION));
        assertEquals(1, buckets.applyAsInt(1.0));
    }

    @Test
    public void testDoesNotEstimateWhenItCannotMatter() {
        Table table = create(BY_DAY);
        append(table, "day", 1, 1, 2, 10, 10 * MILLION);
        append(table, "day", 3, 1, 2, 10, MILLION / 10);
        summarize(table);
        assertEquals(1, decide(icebergTable(table), List.of(compare(DAY, BinaryType.GE, 3)), true, 3, 5, NOT_ESTIMATED)
                .buckets());
    }

    // an UPDATE commits a snapshot whose summary is not built yet when the next UPDATE is planned
    @Test
    public void testReadsTheSummaryOfAnEarlierSnapshot() {
        Table table = create(BY_DAY);
        append(table, "day", 1, 1, 2, 10, 10 * MILLION);
        summarize(table);
        long summarized = table.currentSnapshot().snapshotId();
        table.newDelete().deleteFromRowFilter(Expressions.equal("day", 2)).commit();
        assertNotEquals(summarized, table.currentSnapshot().snapshotId());
        assertEquals(4096, buckets(table, compare(DAY, BinaryType.EQ, 1)));
    }

    // it is unknown how many partitions of the current spec their rows go to
    @Test
    public void testDoesNotCountPartitionsOfAnEarlierSpec() {
        Table table = create(BY_30_DAYS);
        append(table, "day_trunc", 0, 30, 2, 10, 10 * MILLION);
        table.updateSpec().removeField("day_trunc").addField("day").commit();
        append(table, "day", 60, 1, 3, 10, 10 * MILLION);
        summarize(table);
        assertEquals(1, buckets(table, compare(DAY, BinaryType.GE, 40), compare(DAY, BinaryType.LE, 60)));
        // the condition leaves none of them
        assertEquals(4096, buckets(table, compare(DAY, BinaryType.EQ, 60)));
        table.updateSpec().addField(Expressions.bucket("id", 128)).commit();
        assertEquals(1, buckets(table, compare(DAY, BinaryType.EQ, 60)));
    }

    @Test
    public void testNeverFailsTheStatement() {
        Table table = create(BY_DAY);
        append(table, "day", 1, 1, 1, 10, 10 * MILLION);
        summarize(table);
        IcebergTable broken = icebergTable(table);
        when(broken.getNativeTable()).thenThrow(new IllegalStateException("broken"));
        assertEquals(1, decide(broken, List.of(), false, 3, 5, () -> 1).buckets());
    }

    @Test
    public void testDoesNotCountFoldedPartitions() {
        Table table = create(BY_DAY);
        append(table, "day", 1, 1, 10, 10, 10 * MILLION);
        long maxPartitions = Config.connector_metadata_summary_max_partitions_per_table;
        Config.connector_metadata_summary_max_partitions_per_table = 5;
        try {
            summarize(table);
            assertEquals(1, buckets(table, compare(DAY, BinaryType.EQ, 10)));
        } finally {
            Config.connector_metadata_summary_max_partitions_per_table = maxPartitions;
        }
    }
}
