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

import com.google.common.collect.Range;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.MaterializedIndexMeta;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PartitionInfo;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.catalog.PartitionType;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.RangePartitionInfo;
import com.starrocks.catalog.Tablet;
import com.starrocks.catalog.Tuple;
import com.starrocks.catalog.Variant;
import com.starrocks.common.Config;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.metric.LongCounterMetric;
import com.starrocks.metric.Metric.MetricUnit;
import com.starrocks.metric.MetricRepo;
import com.starrocks.sql.analyzer.AlterTableClauseAnalyzer;
import com.starrocks.sql.analyzer.AnalyzerUtils;
import com.starrocks.sql.ast.AddPartitionClause;
import com.starrocks.sql.ast.InsertStmt;
import com.starrocks.sql.ast.PartitionDesc;
import com.starrocks.sql.ast.PartitionKeyDesc;
import com.starrocks.sql.ast.PartitionRef;
import com.starrocks.sql.ast.PartitionValue;
import com.starrocks.sql.ast.SingleRangePartitionDesc;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.type.ArrayType;
import com.starrocks.type.DateType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.StringType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.when;

/**
 * Unit tests for {@link PartitionSampleGrouper} and {@link PartitionValueFormatter}.
 *
 * <p>The grouper has three load-bearing behaviors verified here:
 * <ol>
 *   <li>Type-aware {@link Variant} -> String formatting for the partition
 *       source tuple (the regression rebut for DATE/DATETIME's ISO-instant
 *       {@code getStringValue}).</li>
 *   <li>Per-distinct-value invocation of
 *       {@link AnalyzerUtils#getAddPartitionClauseFromPartitionValues} +
 *       {@link AlterTableClauseAnalyzer#analyze} so the resulting clause
 *       carries a populated {@code resolvedPartitionDescList}.</li>
 *   <li>Catalog reads under a single intensive table READ lock that is
 *       released before {@code group} returns.</li>
 * </ol>
 */
public class PartitionSampleGrouperTest {

    private static final long DB_ID = 100L;
    private static final long TABLE_ID = 200L;
    private static final long BASE_INDEX_META_ID = 300L;
    private static final long TOTAL_FILE_BYTES = 1_000_000L;
    private static final Column RANGE_COLUMN = new Column("k", IntegerType.INT);

    private int savedCap;
    private boolean savedMetricHasInit;
    private LongCounterMetric savedPartitionsCappedCounter;

    @BeforeEach
    public void setUp() {
        savedCap = Config.tablet_pre_split_max_partitions_per_load;
        savedMetricHasInit = MetricRepo.hasInit;
        savedPartitionsCappedCounter = MetricRepo.COUNTER_TABLET_PRE_SPLIT_PARTITIONS_CAPPED;
        // Wire a fresh counter for tests that read it; MetricRepo.init() is not
        // run inside this unit test, so the static field is otherwise null.
        MetricRepo.COUNTER_TABLET_PRE_SPLIT_PARTITIONS_CAPPED = new LongCounterMetric(
                "tablet_pre_split_partitions_capped", MetricUnit.REQUESTS, "test wire");
    }

    @AfterEach
    public void tearDown() {
        Config.tablet_pre_split_max_partitions_per_load = savedCap;
        MetricRepo.hasInit = savedMetricHasInit;
        MetricRepo.COUNTER_TABLET_PRE_SPLIT_PARTITIONS_CAPPED = savedPartitionsCappedCounter;
    }

    // ---------- PartitionValueFormatter ----------

    @Test
    public void formatsDateVariantWithSqlFormat() {
        // Formatter must emit the day-granularity SQL form "yyyy-MM-dd" the analyzer accepts.
        Column col = new Column("d", DateType.DATE);
        PartitionValueFormatter formatter = new PartitionValueFormatter(col);
        Variant cell = Variant.of(DateType.DATE, "2026-05-26");
        assertEquals("2026-05-26", formatter.format(cell));
    }

    @Test
    public void formatsDatetimeVariantWithSqlFormat() {
        Column col = new Column("dt", DateType.DATETIME);
        PartitionValueFormatter formatter = new PartitionValueFormatter(col);
        Variant cell = Variant.of(DateType.DATETIME, "2026-05-26 12:34:56");
        assertEquals("2026-05-26 12:34:56", formatter.format(cell));
    }

    @Test
    public void formatsIntVariantAsPlainNumber() {
        Column col = new Column("n", IntegerType.INT);
        PartitionValueFormatter formatter = new PartitionValueFormatter(col);
        Variant cell = Variant.of(IntegerType.INT, "42");
        assertEquals("42", formatter.format(cell));
    }

    @Test
    public void formatsStringVariantVerbatim() {
        Column col = new Column("s", StringType.DEFAULT_STRING);
        PartitionValueFormatter formatter = new PartitionValueFormatter(col);
        Variant cell = Variant.of(StringType.DEFAULT_STRING, "my-tag");
        assertEquals("my-tag", formatter.format(cell));
    }

    @Test
    public void formatsNullCellReturnsNull() {
        Column col = new Column("n", IntegerType.INT);
        PartitionValueFormatter formatter = new PartitionValueFormatter(col);
        assertNull(formatter.format(null));
        assertNull(formatter.format(Variant.nullVariant(IntegerType.INT)));
    }

    @Test
    public void isSupportedColumnTypeAcceptsDateAndIntegers() {
        assertTrue(PartitionValueFormatter.isSupportedColumnType(new Column("d", DateType.DATE)));
        assertTrue(PartitionValueFormatter.isSupportedColumnType(new Column("dt", DateType.DATETIME)));
        assertTrue(PartitionValueFormatter.isSupportedColumnType(new Column("i", IntegerType.INT)));
        assertTrue(PartitionValueFormatter.isSupportedColumnType(new Column("b", IntegerType.BIGINT)));
        assertTrue(PartitionValueFormatter.isSupportedColumnType(new Column("s", StringType.DEFAULT_STRING)));
    }

    @Test
    public void isSupportedColumnTypeRejectsArray() {
        Column arrayCol = new Column("a", new ArrayType(IntegerType.INT));
        assertFalse(PartitionValueFormatter.isSupportedColumnType(arrayCol));
    }

    // ---------- PartitionSampleGrouper.group ----------

    @Test
    public void rejectsUnsupportedPartitionColumnType() {
        // STRUCT / ARRAY partition columns aren't reachable in production today,
        // but the grouper must refuse them defensively + bump the bvar.
        MetricRepo.hasInit = true;
        long baseline = eligibilitySkipCount(SkipReason.UNSUPPORTED_PARTITION_COLUMN_TYPE);

        Column unsupportedCol = new Column("a", new ArrayType(IntegerType.INT));
        OlapTable table = stubTable(List.of(unsupportedCol));
        SampleSet samples = buildSampleSet(List.of(
                rowWithPartitionCells(Variant.of(IntegerType.INT, "1"))));

        try (MockedConstruction<Locker> ignored = Mockito.mockConstruction(Locker.class)) {
            List<PartitionSamples> out = PartitionSampleGrouper.group(samples, table, null, DB_ID, TOTAL_FILE_BYTES, Set.of());
            assertTrue(out.isEmpty());
        }

        assertEquals(baseline + 1L, eligibilitySkipCount(SkipReason.UNSUPPORTED_PARTITION_COLUMN_TYPE),
                "unsupported partition column must bump the bvar");
    }

    @Test
    public void groupsByDistinctPartitionValue() {
        Column dateCol = new Column("d", DateType.DATE);
        OlapTable table = stubTable(List.of(dateCol));

        List<Tuple> partitionTuples = new ArrayList<>();
        // 3 distinct dates with 5/3/2 rows each
        for (int i = 0; i < 5; i++) {
            partitionTuples.add(tuple(Variant.of(DateType.DATE, "2026-05-26")));
        }
        for (int i = 0; i < 3; i++) {
            partitionTuples.add(tuple(Variant.of(DateType.DATE, "2026-05-27")));
        }
        for (int i = 0; i < 2; i++) {
            partitionTuples.add(tuple(Variant.of(DateType.DATE, "2026-05-28")));
        }
        SampleSet samples = sampleSetOf(partitionTuples);

        try (MockedStatic<AnalyzerUtils> analyzerUtils = Mockito.mockStatic(AnalyzerUtils.class);
                MockedConstruction<AlterTableClauseAnalyzer> alterCtor =
                        Mockito.mockConstruction(AlterTableClauseAnalyzer.class, (mockObj, ctx) -> { });
                MockedConstruction<Locker> lockerCtor = Mockito.mockConstruction(Locker.class)) {
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "2026-05-26", "p20260526");
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "2026-05-27", "p20260527");
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "2026-05-28", "p20260528");

            List<PartitionSamples> out = PartitionSampleGrouper.group(samples, table, null, DB_ID, TOTAL_FILE_BYTES, Set.of());

            assertEquals(3, out.size());
            assertEquals(5, out.get(0).samples().size());
            assertEquals(3, out.get(1).samples().size());
            assertEquals(2, out.get(2).samples().size());
            assertEquals("p20260526", out.get(0).partitionName());
            assertEquals(List.of("2026-05-26"), out.get(0).partitionValues());
        }
    }

    @Test
    public void dynamicOverwriteUsesTemporaryTransactionScopedPartitionNames() {
        Column dateCol = new Column("d", DateType.DATE);
        OlapTable table = stubTable(List.of(dateCol));
        SampleSet samples = sampleSetOf(List.of(tuple(Variant.of(DateType.DATE, "2026-05-26"))));

        AddPartitionClause clause = new AddPartitionClause(null, null, null, true);
        PartitionDesc desc = mock(PartitionDesc.class);
        when(desc.getPartitionName()).thenReturn("txn42_p20260526");
        clause.setResolvedPartitionDescList(List.of(desc));

        try (MockedStatic<AnalyzerUtils> analyzerUtils = Mockito.mockStatic(AnalyzerUtils.class);
                MockedConstruction<AlterTableClauseAnalyzer> alterCtor =
                        Mockito.mockConstruction(AlterTableClauseAnalyzer.class, (mockObj, ctx) -> { });
                MockedConstruction<Locker> lockerCtor = Mockito.mockConstruction(Locker.class)) {
            analyzerUtils.when(() -> AnalyzerUtils.getAddPartitionClauseFromPartitionValues(
                            eq(table), eq(List.of(List.of("2026-05-26"))), eq(true), eq("txn42")))
                    .thenReturn(clause);

            List<PartitionSamples> out = PartitionSampleGrouper.groupTemporary(
                    samples, table, null, DB_ID, TOTAL_FILE_BYTES, Set.of(), 42L);

            assertEquals(1, out.size());
            assertEquals("txn42_p20260526", out.get(0).partitionName());
            assertFalse(out.get(0).existsInCatalog());
            assertTrue(out.get(0).analyzedClause().isTempPartition());
            analyzerUtils.verify(() -> AnalyzerUtils.getAddPartitionClauseFromPartitionValues(
                    eq(table), eq(List.of(List.of("2026-05-26"))), eq(true), eq("txn42")), times(1));
        }
    }

    @Test
    public void staticOverwriteMapsLogicalPartitionToExistingTemporaryPartition() {
        Column dateCol = new Column("d", DateType.DATE);
        OlapTable table = stubTable(List.of(dateCol));
        installPartitionWithTablets(
                table, "p20260526_job101", 9001L, List.of(8001L), 0L, true);
        SampleSet samples = sampleSetOf(List.of(tuple(Variant.of(DateType.DATE, "2026-05-26"))));
        PreSplitPartitionScope scope = PreSplitPartitionScope.staticOverwrite(
                List.of("p20260526"), List.of("p20260526_job101"));

        try (MockedStatic<AnalyzerUtils> analyzerUtils = Mockito.mockStatic(AnalyzerUtils.class);
                MockedConstruction<AlterTableClauseAnalyzer> alterCtor =
                        Mockito.mockConstruction(AlterTableClauseAnalyzer.class, (mockObj, ctx) -> { });
                MockedConstruction<Locker> lockerCtor = Mockito.mockConstruction(Locker.class)) {
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "2026-05-26", "p20260526");

            List<PartitionSamples> out = PartitionSampleGrouper.groupSpecified(
                    samples, table, null, DB_ID, TOTAL_FILE_BYTES, Set.of(), scope);

            assertEquals(1, out.size());
            assertEquals("p20260526_job101", out.get(0).partitionName());
            assertTrue(out.get(0).existsInCatalog());
            assertNull(out.get(0).analyzedClause(), "an explicit target must never be auto-created");
        }
    }

    @Test
    public void explicitScopeSurvivesTheGlobalPartitionCap() {
        // The cap ranks groups by sampled row count. If it runs before the scope filter, a target
        // named by the INSERT but lightly sampled is evicted by heavier out-of-scope partitions,
        // and the scope filter then discards everything the cap kept -- the explicitly targeted
        // load silently gets no pre-split. Scope must be applied first.
        Column dateCol = new Column("d", DateType.DATE);
        OlapTable table = stubTable(List.of(dateCol));
        installPartitionWithTablets(table, "p20260526_job101", 9001L, List.of(8001L), 0L, true);

        // One in-scope row against a cap's worth of heavier out-of-scope partitions.
        List<Tuple> tuples = new ArrayList<>();
        tuples.add(tuple(Variant.of(DateType.DATE, "2026-05-26")));
        for (int day = 1; day <= 3; day++) {
            for (int repeat = 0; repeat < 5; repeat++) {
                tuples.add(tuple(Variant.of(DateType.DATE, String.format("2026-06-%02d", day))));
            }
        }
        SampleSet samples = sampleSetOf(tuples);
        PreSplitPartitionScope scope = PreSplitPartitionScope.staticOverwrite(
                List.of("p20260526"), List.of("p20260526_job101"));

        int savedCap = Config.tablet_pre_split_max_partitions_per_load;
        Config.tablet_pre_split_max_partitions_per_load = 2;
        try (MockedStatic<AnalyzerUtils> analyzerUtils = Mockito.mockStatic(AnalyzerUtils.class);
                MockedConstruction<AlterTableClauseAnalyzer> alterCtor =
                        Mockito.mockConstruction(AlterTableClauseAnalyzer.class, (mockObj, ctx) -> { });
                MockedConstruction<Locker> lockerCtor = Mockito.mockConstruction(Locker.class)) {
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "2026-05-26", "p20260526");
            for (int day = 1; day <= 3; day++) {
                stubAnalyzerToReturnClauseFor(analyzerUtils, table,
                        String.format("2026-06-%02d", day), String.format("p202606%02d", day));
            }

            List<PartitionSamples> out = PartitionSampleGrouper.groupSpecified(
                    samples, table, null, DB_ID, TOTAL_FILE_BYTES, Set.of(), scope);

            assertEquals(1, out.size(), "the named target must survive a cap it would lose on row count");
            assertEquals("p20260526_job101", out.get(0).partitionName());
        } finally {
            Config.tablet_pre_split_max_partitions_per_load = savedCap;
        }
    }

    @Test
    public void explicitScopeDropsSampleForPartitionOutsideTargetList() {
        Column dateCol = new Column("d", DateType.DATE);
        OlapTable table = stubTable(List.of(dateCol));
        SampleSet samples = sampleSetOf(List.of(tuple(Variant.of(DateType.DATE, "2026-05-26"))));
        PreSplitPartitionScope scope = PreSplitPartitionScope.staticOverwrite(
                List.of("p20260527"), List.of("p20260527_job101"));

        try (MockedStatic<AnalyzerUtils> analyzerUtils = Mockito.mockStatic(AnalyzerUtils.class);
                MockedConstruction<AlterTableClauseAnalyzer> alterCtor =
                        Mockito.mockConstruction(AlterTableClauseAnalyzer.class, (mockObj, ctx) -> { });
                MockedConstruction<Locker> lockerCtor = Mockito.mockConstruction(Locker.class)) {
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "2026-05-26", "p20260526");

            List<PartitionSamples> out = PartitionSampleGrouper.groupSpecified(
                    samples, table, null, DB_ID, TOTAL_FILE_BYTES, Set.of(), scope);

            assertTrue(out.isEmpty());
            Mockito.verify(table, Mockito.never()).getPartition("p20260526_job101", true);
        }
    }

    @Test
    public void singlePartitionValueProducesOneGroup() {
        Column dateCol = new Column("d", DateType.DATE);
        OlapTable table = stubTable(List.of(dateCol));
        List<Tuple> partitionTuples = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            partitionTuples.add(tuple(Variant.of(DateType.DATE, "2026-05-26")));
        }
        SampleSet samples = sampleSetOf(partitionTuples);

        try (MockedStatic<AnalyzerUtils> analyzerUtils = Mockito.mockStatic(AnalyzerUtils.class);
                MockedConstruction<AlterTableClauseAnalyzer> alterCtor =
                        Mockito.mockConstruction(AlterTableClauseAnalyzer.class, (mockObj, ctx) -> { });
                MockedConstruction<Locker> lockerCtor = Mockito.mockConstruction(Locker.class)) {
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "2026-05-26", "p20260526");

            List<PartitionSamples> out = PartitionSampleGrouper.group(samples, table, null, DB_ID, TOTAL_FILE_BYTES, Set.of());

            assertEquals(1, out.size());
            assertEquals(10, out.get(0).samples().size());
            // Sample of 10 of 10 rows -> ratio 1.0 -> all of totalFileBytes.
            assertEquals(TOTAL_FILE_BYTES, out.get(0).estimatedBytes());
        }
    }

    @Test
    public void analyzerInvokedOncePerDistinctPartitionValue() {
        // 100 rows but only 2 distinct values -> analyzer called exactly twice.
        Column dateCol = new Column("d", DateType.DATE);
        OlapTable table = stubTable(List.of(dateCol));

        List<Tuple> partitionTuples = new ArrayList<>();
        for (int i = 0; i < 60; i++) {
            partitionTuples.add(tuple(Variant.of(DateType.DATE, "2026-05-26")));
        }
        for (int i = 0; i < 40; i++) {
            partitionTuples.add(tuple(Variant.of(DateType.DATE, "2026-05-27")));
        }
        SampleSet samples = sampleSetOf(partitionTuples);

        try (MockedStatic<AnalyzerUtils> analyzerUtils = Mockito.mockStatic(AnalyzerUtils.class);
                MockedConstruction<AlterTableClauseAnalyzer> alterCtor =
                        Mockito.mockConstruction(AlterTableClauseAnalyzer.class, (mockObj, ctx) -> { });
                MockedConstruction<Locker> lockerCtor = Mockito.mockConstruction(Locker.class)) {
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "2026-05-26", "p20260526");
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "2026-05-27", "p20260527");

            PartitionSampleGrouper.group(samples, table, null, DB_ID, TOTAL_FILE_BYTES, Set.of());

            analyzerUtils.verify(() -> AnalyzerUtils.getAddPartitionClauseFromPartitionValues(
                    eq(table), eq(List.of(List.of("2026-05-26"))), eq(false), any()), times(1));
            analyzerUtils.verify(() -> AnalyzerUtils.getAddPartitionClauseFromPartitionValues(
                    eq(table), eq(List.of(List.of("2026-05-27"))), eq(false), any()), times(1));
        }
    }

    @Test
    public void analyzedClauseCarriesResolvedPartitionDescList() {
        // The coordinator calls clause.getResolvedPartitionDescList(); confirm it's non-empty.
        Column dateCol = new Column("d", DateType.DATE);
        OlapTable table = stubTable(List.of(dateCol));
        SampleSet samples = sampleSetOf(List.of(tuple(Variant.of(DateType.DATE, "2026-05-26"))));

        try (MockedStatic<AnalyzerUtils> analyzerUtils = Mockito.mockStatic(AnalyzerUtils.class);
                MockedConstruction<AlterTableClauseAnalyzer> alterCtor =
                        Mockito.mockConstruction(AlterTableClauseAnalyzer.class, (mockObj, ctx) -> { });
                MockedConstruction<Locker> lockerCtor = Mockito.mockConstruction(Locker.class)) {
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "2026-05-26", "p20260526");

            List<PartitionSamples> out = PartitionSampleGrouper.group(samples, table, null, DB_ID, TOTAL_FILE_BYTES, Set.of());

            assertEquals(1, out.size());
            AddPartitionClause clause = out.get(0).analyzedClause();
            assertNotNull(clause);
            assertNotNull(clause.getResolvedPartitionDescList());
            assertFalse(clause.getResolvedPartitionDescList().isEmpty());
            assertEquals("p20260526", clause.getResolvedPartitionDescList().get(0).getPartitionName());
        }
    }

    @Test
    public void marksExistingPartitionWhenCatalogHasIt() {
        Column dateCol = new Column("d", DateType.DATE);
        OlapTable table = stubTable(List.of(dateCol));
        // Catalog has p20260526 with 1 tablet, 0 rows -> eligible existing partition
        installPartitionWithTablets(table, "p20260526", /*physicalId*/ 9001L,
                /*tabletIds*/ List.of(8001L), /*rowCount*/ 0L);

        SampleSet samples = sampleSetOf(List.of(tuple(Variant.of(DateType.DATE, "2026-05-26"))));

        try (MockedStatic<AnalyzerUtils> analyzerUtils = Mockito.mockStatic(AnalyzerUtils.class);
                MockedConstruction<AlterTableClauseAnalyzer> alterCtor =
                        Mockito.mockConstruction(AlterTableClauseAnalyzer.class, (mockObj, ctx) -> { });
                MockedConstruction<Locker> lockerCtor = Mockito.mockConstruction(Locker.class)) {
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "2026-05-26", "p20260526");

            List<PartitionSamples> out = PartitionSampleGrouper.group(samples, table, null, DB_ID, TOTAL_FILE_BYTES, Set.of());

            assertEquals(1, out.size());
            PartitionSamples ps = out.get(0);
            assertTrue(ps.existsInCatalog());
            assertEquals(9001L, ps.partitionIdIfExists());
            assertEquals(8001L, ps.oldTabletIdIfExists());
            assertNull(ps.analyzedClause());
        }
    }

    @Test
    public void marksMissingPartitionForPreCreate() {
        Column dateCol = new Column("d", DateType.DATE);
        OlapTable table = stubTable(List.of(dateCol));
        // No partition installed -> getPartition returns null -> grouper marks as pre-create.

        SampleSet samples = sampleSetOf(List.of(tuple(Variant.of(DateType.DATE, "2026-05-26"))));

        try (MockedStatic<AnalyzerUtils> analyzerUtils = Mockito.mockStatic(AnalyzerUtils.class);
                MockedConstruction<AlterTableClauseAnalyzer> alterCtor =
                        Mockito.mockConstruction(AlterTableClauseAnalyzer.class, (mockObj, ctx) -> { });
                MockedConstruction<Locker> lockerCtor = Mockito.mockConstruction(Locker.class)) {
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "2026-05-26", "p20260526");

            List<PartitionSamples> out = PartitionSampleGrouper.group(samples, table, null, DB_ID, TOTAL_FILE_BYTES, Set.of());

            assertEquals(1, out.size());
            PartitionSamples ps = out.get(0);
            assertFalse(ps.existsInCatalog());
            assertNotNull(ps.analyzedClause());
        }
    }

    @Test
    public void dropsNonEmptyExistingPartitions() {
        Column dateCol = new Column("d", DateType.DATE);
        OlapTable table = stubTable(List.of(dateCol));
        // existing partition has rowCount > 0 -> drop
        installPartitionWithTablets(table, "p20260526", 9001L, List.of(8001L), /*rowCount*/ 1L);

        SampleSet samples = sampleSetOf(List.of(tuple(Variant.of(DateType.DATE, "2026-05-26"))));

        try (MockedStatic<AnalyzerUtils> analyzerUtils = Mockito.mockStatic(AnalyzerUtils.class);
                MockedConstruction<AlterTableClauseAnalyzer> alterCtor =
                        Mockito.mockConstruction(AlterTableClauseAnalyzer.class, (mockObj, ctx) -> { });
                MockedConstruction<Locker> lockerCtor = Mockito.mockConstruction(Locker.class)) {
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "2026-05-26", "p20260526");

            List<PartitionSamples> out = PartitionSampleGrouper.group(samples, table, null, DB_ID, TOTAL_FILE_BYTES, Set.of());

            assertTrue(out.isEmpty(), "non-empty existing partition must be dropped");
        }
    }

    @Test
    public void dropsMultiTabletExistingPartitions() {
        Column dateCol = new Column("d", DateType.DATE);
        OlapTable table = stubTable(List.of(dateCol));
        installPartitionWithTablets(table, "p20260526", 9001L,
                List.of(8001L, 8002L), /*rowCount*/ 0L);

        MetricRepo.hasInit = true;
        long ineligibleBaseline = eligibilitySkipCount(SkipReason.PARTITION_NOT_ELIGIBLE_POST_CREATE);

        SampleSet samples = sampleSetOf(List.of(tuple(Variant.of(DateType.DATE, "2026-05-26"))));

        try (MockedStatic<AnalyzerUtils> analyzerUtils = Mockito.mockStatic(AnalyzerUtils.class);
                MockedConstruction<AlterTableClauseAnalyzer> alterCtor =
                        Mockito.mockConstruction(AlterTableClauseAnalyzer.class, (mockObj, ctx) -> { });
                MockedConstruction<Locker> lockerCtor = Mockito.mockConstruction(Locker.class)) {
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "2026-05-26", "p20260526");

            List<PartitionSamples> out = PartitionSampleGrouper.group(samples, table, null, DB_ID, TOTAL_FILE_BYTES, Set.of());

            assertTrue(out.isEmpty(), "multi-tablet existing partition must be dropped");
            assertEquals(ineligibleBaseline + 1L,
                    eligibilitySkipCount(SkipReason.PARTITION_NOT_ELIGIBLE_POST_CREATE),
                    "multi-tablet existing partition must bump PARTITION_NOT_ELIGIBLE_POST_CREATE");
        }
    }

    @Test
    public void dropsAndBumpsStaleCatalogOnNullPhysicalPartition() {
        // Catalog race: getPartition returned a Partition, but its physical
        // partition vanished by the time we read it. Grouper must drop the
        // group AND bump SkipReason.STALE_CATALOG_STATE.
        Column dateCol = new Column("d", DateType.DATE);
        OlapTable table = stubTable(List.of(dateCol));
        Partition partition = mock(Partition.class);
        when(partition.getDefaultPhysicalPartition()).thenReturn(null);
        when(table.getPartition("p20260526")).thenReturn(partition);

        MetricRepo.hasInit = true;
        long baseline = eligibilitySkipCount(SkipReason.STALE_CATALOG_STATE);

        SampleSet samples = sampleSetOf(List.of(tuple(Variant.of(DateType.DATE, "2026-05-26"))));
        try (MockedStatic<AnalyzerUtils> analyzerUtils = Mockito.mockStatic(AnalyzerUtils.class);
                MockedConstruction<AlterTableClauseAnalyzer> alterCtor =
                        Mockito.mockConstruction(AlterTableClauseAnalyzer.class, (mockObj, ctx) -> { });
                MockedConstruction<Locker> lockerCtor = Mockito.mockConstruction(Locker.class)) {
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "2026-05-26", "p20260526");

            List<PartitionSamples> out = PartitionSampleGrouper.group(samples, table, null, DB_ID, TOTAL_FILE_BYTES, Set.of());

            assertTrue(out.isEmpty(), "stale catalog must drop the group");
            assertEquals(baseline + 1L, eligibilitySkipCount(SkipReason.STALE_CATALOG_STATE));
        }
    }

    @Test
    public void dropsAndBumpsStaleCatalogOnNullBaseIndex() {
        // Catalog race: physical partition exists but its base index was dropped.
        Column dateCol = new Column("d", DateType.DATE);
        OlapTable table = stubTable(List.of(dateCol));
        Partition partition = mock(Partition.class);
        PhysicalPartition physicalPartition = mock(PhysicalPartition.class);
        when(physicalPartition.getIndex(BASE_INDEX_META_ID)).thenReturn(null);
        when(partition.getDefaultPhysicalPartition()).thenReturn(physicalPartition);
        when(table.getPartition("p20260526")).thenReturn(partition);

        MetricRepo.hasInit = true;
        long baseline = eligibilitySkipCount(SkipReason.STALE_CATALOG_STATE);

        SampleSet samples = sampleSetOf(List.of(tuple(Variant.of(DateType.DATE, "2026-05-26"))));
        try (MockedStatic<AnalyzerUtils> analyzerUtils = Mockito.mockStatic(AnalyzerUtils.class);
                MockedConstruction<AlterTableClauseAnalyzer> alterCtor =
                        Mockito.mockConstruction(AlterTableClauseAnalyzer.class, (mockObj, ctx) -> { });
                MockedConstruction<Locker> lockerCtor = Mockito.mockConstruction(Locker.class)) {
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "2026-05-26", "p20260526");

            List<PartitionSamples> out = PartitionSampleGrouper.group(samples, table, null, DB_ID, TOTAL_FILE_BYTES, Set.of());

            assertTrue(out.isEmpty(), "stale catalog must drop the group");
            assertEquals(baseline + 1L, eligibilitySkipCount(SkipReason.STALE_CATALOG_STATE));
        }
    }

    @Test
    public void resultIsSortedByHeaviestSampleCountWithoutCap() {
        // Cap not exceeded -> ordering must still be heaviest-first
        // (insertion order would be 2/5/3, but expected output is 5/3/2).
        Config.tablet_pre_split_max_partitions_per_load = 0; // disabled cap
        Column dateCol = new Column("d", DateType.DATE);
        OlapTable table = stubTable(List.of(dateCol));

        List<Tuple> partitionTuples = new ArrayList<>();
        // Insert lightest first to ensure sort actually reorders.
        for (int i = 0; i < 2; i++) {
            partitionTuples.add(tuple(Variant.of(DateType.DATE, "2026-05-28")));
        }
        for (int i = 0; i < 5; i++) {
            partitionTuples.add(tuple(Variant.of(DateType.DATE, "2026-05-26")));
        }
        for (int i = 0; i < 3; i++) {
            partitionTuples.add(tuple(Variant.of(DateType.DATE, "2026-05-27")));
        }
        SampleSet samples = sampleSetOf(partitionTuples);

        try (MockedStatic<AnalyzerUtils> analyzerUtils = Mockito.mockStatic(AnalyzerUtils.class);
                MockedConstruction<AlterTableClauseAnalyzer> alterCtor =
                        Mockito.mockConstruction(AlterTableClauseAnalyzer.class, (mockObj, ctx) -> { });
                MockedConstruction<Locker> lockerCtor = Mockito.mockConstruction(Locker.class)) {
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "2026-05-26", "p20260526");
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "2026-05-27", "p20260527");
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "2026-05-28", "p20260528");

            List<PartitionSamples> out = PartitionSampleGrouper.group(samples, table, null, DB_ID, TOTAL_FILE_BYTES, Set.of());

            assertEquals(3, out.size());
            assertEquals(5, out.get(0).samples().size());
            assertEquals(3, out.get(1).samples().size());
            assertEquals(2, out.get(2).samples().size());
        }
    }

    @Test
    public void analyzerFailureSkipsThatGroupAndBumpsBvar() {
        Column dateCol = new Column("d", DateType.DATE);
        OlapTable table = stubTable(List.of(dateCol));
        MetricRepo.hasInit = true;
        long baseline = eligibilitySkipCount(SkipReason.INVALID_PARTITION_VALUE);

        // Row 1's analyzer throws; row 2's succeeds -> 1 result, baseline+1 INVALID counter.
        SampleSet samples = sampleSetOf(List.of(
                tuple(Variant.of(DateType.DATE, "2026-05-26")),
                tuple(Variant.of(DateType.DATE, "2026-05-27"))));

        try (MockedStatic<AnalyzerUtils> analyzerUtils = Mockito.mockStatic(AnalyzerUtils.class);
                MockedConstruction<AlterTableClauseAnalyzer> alterCtor =
                        Mockito.mockConstruction(AlterTableClauseAnalyzer.class, (mockObj, ctx) -> { });
                MockedConstruction<Locker> lockerCtor = Mockito.mockConstruction(Locker.class)) {
            // 2026-05-26 -> analyzer throws
            analyzerUtils.when(() -> AnalyzerUtils.getAddPartitionClauseFromPartitionValues(
                    eq(table), eq(List.of(List.of("2026-05-26"))), anyBoolean(), any()))
                    .thenThrow(new RuntimeException("synthetic analyzer failure"));
            // 2026-05-27 -> succeeds
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "2026-05-27", "p20260527");

            List<PartitionSamples> out = PartitionSampleGrouper.group(samples, table, null, DB_ID, TOTAL_FILE_BYTES, Set.of());

            assertEquals(1, out.size());
            assertEquals("p20260527", out.get(0).partitionName());
            assertEquals(baseline + 1L, eligibilitySkipCount(SkipReason.INVALID_PARTITION_VALUE));
        }
    }

    @Test
    public void emptyInputReturnsEmpty() {
        Column dateCol = new Column("d", DateType.DATE);
        OlapTable table = stubTable(List.of(dateCol));
        SampleSet samples = sampleSetOf(Collections.emptyList());

        try (MockedConstruction<Locker> ignored = Mockito.mockConstruction(Locker.class)) {
            List<PartitionSamples> out = PartitionSampleGrouper.group(samples, table, null, DB_ID, TOTAL_FILE_BYTES, Set.of());
            assertTrue(out.isEmpty());
        }
    }

    @Test
    public void unpartitionedSampleSetShortCircuits() {
        // SampleSet with no partitionSourceTuples (sampler ran without partition projection).
        Column dateCol = new Column("d", DateType.DATE);
        OlapTable table = stubTable(List.of(dateCol));
        Tuple sortOnly = tuple(Variant.of(IntegerType.INT, "1"));
        SampleSet samples = new SampleSet(List.of(sortOnly), Estimates.ZERO);

        List<PartitionSamples> out = PartitionSampleGrouper.group(samples, table, null, DB_ID, TOTAL_FILE_BYTES, Set.of());
        assertTrue(out.isEmpty());
    }

    @Test
    public void appliesMaxPartitionsCap() {
        Config.tablet_pre_split_max_partitions_per_load = 2;
        MetricRepo.hasInit = true;
        long baseline = MetricRepo.COUNTER_TABLET_PRE_SPLIT_PARTITIONS_CAPPED.getValue();

        Column dateCol = new Column("d", DateType.DATE);
        OlapTable table = stubTable(List.of(dateCol));
        // 3 distinct values with samples 5/3/2 -> cap=2 keeps the top 2 (5 and 3).
        List<Tuple> partitionTuples = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            partitionTuples.add(tuple(Variant.of(DateType.DATE, "2026-05-26")));
        }
        for (int i = 0; i < 3; i++) {
            partitionTuples.add(tuple(Variant.of(DateType.DATE, "2026-05-27")));
        }
        for (int i = 0; i < 2; i++) {
            partitionTuples.add(tuple(Variant.of(DateType.DATE, "2026-05-28")));
        }
        SampleSet samples = sampleSetOf(partitionTuples);

        try (MockedStatic<AnalyzerUtils> analyzerUtils = Mockito.mockStatic(AnalyzerUtils.class);
                MockedConstruction<AlterTableClauseAnalyzer> alterCtor =
                        Mockito.mockConstruction(AlterTableClauseAnalyzer.class, (mockObj, ctx) -> { });
                MockedConstruction<Locker> lockerCtor = Mockito.mockConstruction(Locker.class)) {
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "2026-05-26", "p20260526");
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "2026-05-27", "p20260527");
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "2026-05-28", "p20260528");

            List<PartitionSamples> out = PartitionSampleGrouper.group(samples, table, null, DB_ID, TOTAL_FILE_BYTES, Set.of());

            assertEquals(2, out.size());
            assertEquals(5, out.get(0).samples().size());
            assertEquals(3, out.get(1).samples().size());
            assertEquals(baseline + 1L,
                    MetricRepo.COUNTER_TABLET_PRE_SPLIT_PARTITIONS_CAPPED.getValue().longValue());
        }
    }

    @Test
    public void capDisabledWhenConfigNonPositive() {
        Config.tablet_pre_split_max_partitions_per_load = 0;
        MetricRepo.hasInit = true;
        long baseline = MetricRepo.COUNTER_TABLET_PRE_SPLIT_PARTITIONS_CAPPED.getValue();

        Column dateCol = new Column("d", DateType.DATE);
        OlapTable table = stubTable(List.of(dateCol));
        List<Tuple> partitionTuples = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            partitionTuples.add(tuple(Variant.of(DateType.DATE, "2026-05-26")));
        }
        partitionTuples.add(tuple(Variant.of(DateType.DATE, "2026-05-27")));
        SampleSet samples = sampleSetOf(partitionTuples);

        try (MockedStatic<AnalyzerUtils> analyzerUtils = Mockito.mockStatic(AnalyzerUtils.class);
                MockedConstruction<AlterTableClauseAnalyzer> alterCtor =
                        Mockito.mockConstruction(AlterTableClauseAnalyzer.class, (mockObj, ctx) -> { });
                MockedConstruction<Locker> lockerCtor = Mockito.mockConstruction(Locker.class)) {
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "2026-05-26", "p20260526");
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "2026-05-27", "p20260527");

            List<PartitionSamples> out = PartitionSampleGrouper.group(samples, table, null, DB_ID, TOTAL_FILE_BYTES, Set.of());

            assertEquals(2, out.size());
            assertEquals(baseline,
                    MetricRepo.COUNTER_TABLET_PRE_SPLIT_PARTITIONS_CAPPED.getValue().longValue());
        }
    }

    @Test
    public void acquiresIntensiveReadLockAroundCatalogReads() {
        // Verify lockTablesWithIntensiveDbLock(...) is called for READ on this dbId+tableId
        // and unLockTablesWithIntensiveDbLock is called before group() returns.
        Column dateCol = new Column("d", DateType.DATE);
        OlapTable table = stubTable(List.of(dateCol));
        SampleSet samples = sampleSetOf(List.of(tuple(Variant.of(DateType.DATE, "2026-05-26"))));

        AtomicInteger lockCalls = new AtomicInteger();
        AtomicInteger unlockCalls = new AtomicInteger();

        try (MockedStatic<AnalyzerUtils> analyzerUtils = Mockito.mockStatic(AnalyzerUtils.class);
                MockedConstruction<AlterTableClauseAnalyzer> alterCtor =
                        Mockito.mockConstruction(AlterTableClauseAnalyzer.class, (mockObj, ctx) -> { });
                MockedConstruction<Locker> lockerCtor = Mockito.mockConstruction(Locker.class,
                        (mockLocker, ctx) -> {
                            Mockito.doAnswer(inv -> {
                                Long db = inv.getArgument(0);
                                LockType lt = inv.getArgument(2);
                                if (db == DB_ID && lt == LockType.READ) {
                                    lockCalls.incrementAndGet();
                                }
                                return null;
                            }).when(mockLocker).lockTablesWithIntensiveDbLock(
                                    any(Long.class), any(), any(LockType.class));
                            Mockito.doAnswer(inv -> {
                                Long db = inv.getArgument(0);
                                LockType lt = inv.getArgument(2);
                                if (db == DB_ID && lt == LockType.READ) {
                                    unlockCalls.incrementAndGet();
                                }
                                return null;
                            }).when(mockLocker).unLockTablesWithIntensiveDbLock(
                                    any(Long.class), any(), any(LockType.class));
                        })) {
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "2026-05-26", "p20260526");

            PartitionSampleGrouper.group(samples, table, null, DB_ID, TOTAL_FILE_BYTES, Set.of());
        }

        assertEquals(1, lockCalls.get(), "exactly one intensive READ lock must be acquired");
        assertEquals(1, unlockCalls.get(), "intensive READ lock must be released before return");
    }

    @Test
    public void mergesRawValuesResolvingToSamePartition() {
        // W1 rebut: two DIFFERENT raw partition-source values resolve to the SAME
        // partition (the expression-partitioning case, e.g.
        // PARTITION BY date_trunc('day', ts) folding two timestamps into one day).
        // The grouper must merge them into ONE PartitionSamples carrying every
        // row, not two entries sharing one oldTabletId (which the coordinator's
        // oldTabletIdToRanges.put would silently overwrite).
        Column dtCol = new Column("dt", DateType.DATETIME);
        OlapTable table = stubTable(List.of(dtCol));

        List<Tuple> partitionTuples = new ArrayList<>();
        for (int i = 0; i < 30; i++) {
            partitionTuples.add(tuple(Variant.of(DateType.DATETIME, "2026-05-26 01:00:00")));
        }
        for (int i = 0; i < 20; i++) {
            partitionTuples.add(tuple(Variant.of(DateType.DATETIME, "2026-05-26 23:00:00")));
        }
        SampleSet samples = sampleSetOf(partitionTuples);

        try (MockedStatic<AnalyzerUtils> analyzerUtils = Mockito.mockStatic(AnalyzerUtils.class);
                MockedConstruction<AlterTableClauseAnalyzer> alterCtor =
                        Mockito.mockConstruction(AlterTableClauseAnalyzer.class, (mockObj, ctx) -> { });
                MockedConstruction<Locker> lockerCtor = Mockito.mockConstruction(Locker.class)) {
            // Both raw values resolve to the SAME partition name regardless of input.
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "2026-05-26 01:00:00", "p20260526");
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "2026-05-26 23:00:00", "p20260526");

            List<PartitionSamples> out = PartitionSampleGrouper.group(samples, table, null, DB_ID, TOTAL_FILE_BYTES, Set.of());

            assertEquals(1, out.size(), "two raw values resolving to one partition must merge into one entry");
            assertEquals("p20260526", out.get(0).partitionName());
            assertEquals(50, out.get(0).samples().size(),
                    "merged group must carry ALL 50 rows (30 + 20), not one raw value's subset");
        }
    }

    @Test
    public void analyzerRunsOutsideReadLock() {
        // W2 rebut: the analyzer (AnalyzerUtils.getAddPartitionClauseFromPartitionValues)
        // must run BEFORE the intensive READ lock is acquired, matching the runtime
        // auto-create path. Capture whether the lock was held when each analyze call
        // ran, and verify the lock is acquired exactly once.
        Column dateCol = new Column("d", DateType.DATE);
        OlapTable table = stubTable(List.of(dateCol));

        List<Tuple> partitionTuples = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            partitionTuples.add(tuple(Variant.of(DateType.DATE, "2026-05-26")));
        }
        for (int i = 0; i < 3; i++) {
            partitionTuples.add(tuple(Variant.of(DateType.DATE, "2026-05-27")));
        }
        SampleSet samples = sampleSetOf(partitionTuples);

        AtomicBoolean lockHeld = new AtomicBoolean(false);
        AtomicInteger lockCalls = new AtomicInteger();
        AtomicInteger analyzeCallsWhileLocked = new AtomicInteger();
        AtomicInteger analyzeCalls = new AtomicInteger();

        try (MockedStatic<AnalyzerUtils> analyzerUtils = Mockito.mockStatic(AnalyzerUtils.class);
                MockedConstruction<AlterTableClauseAnalyzer> alterCtor =
                        Mockito.mockConstruction(AlterTableClauseAnalyzer.class, (mockObj, ctx) -> { });
                MockedConstruction<Locker> lockerCtor = Mockito.mockConstruction(Locker.class,
                        (mockLocker, ctx) -> {
                            Mockito.doAnswer(inv -> {
                                lockCalls.incrementAndGet();
                                lockHeld.set(true);
                                return null;
                            }).when(mockLocker).lockTablesWithIntensiveDbLock(
                                    any(Long.class), any(), any(LockType.class));
                            Mockito.doAnswer(inv -> {
                                lockHeld.set(false);
                                return null;
                            }).when(mockLocker).unLockTablesWithIntensiveDbLock(
                                    any(Long.class), any(), any(LockType.class));
                        })) {
            analyzerUtils.when(() -> AnalyzerUtils.getAddPartitionClauseFromPartitionValues(
                            eq(table), any(), anyBoolean(), any()))
                    .thenAnswer(inv -> {
                        analyzeCalls.incrementAndGet();
                        if (lockHeld.get()) {
                            analyzeCallsWhileLocked.incrementAndGet();
                        }
                        List<List<String>> values = inv.getArgument(1);
                        String formatted = values.get(0).get(0);
                        String partitionName = "p" + formatted.replace("-", "");
                        AddPartitionClause clause = new AddPartitionClause(null, null, null, false);
                        PartitionDesc desc = mock(PartitionDesc.class);
                        when(desc.getPartitionName()).thenReturn(partitionName);
                        clause.setResolvedPartitionDescList(List.of(desc));
                        return clause;
                    });

            PartitionSampleGrouper.group(samples, table, null, DB_ID, TOTAL_FILE_BYTES, Set.of());
        }

        assertEquals(2, analyzeCalls.get(), "analyze must run for both distinct raw values");
        assertEquals(0, analyzeCallsWhileLocked.get(),
                "analyzer must NOT run while the intensive READ lock is held");
        assertEquals(1, lockCalls.get(), "intensive READ lock must be acquired exactly once");
    }

    @Test
    public void capAppliesBeforeCatalogLookup() {
        // W2 rebut: with cap=2 and 5 distinct partitions, only 2 partitions may
        // reach the catalog-lookup phase (table.getPartition <= 2 invocations) and
        // recordPartitionCapped must fire 3 times for the dropped groups.
        Config.tablet_pre_split_max_partitions_per_load = 2;
        MetricRepo.hasInit = true;
        long cappedBaseline = MetricRepo.COUNTER_TABLET_PRE_SPLIT_PARTITIONS_CAPPED.getValue();

        Column dateCol = new Column("d", DateType.DATE);
        OlapTable table = stubTable(List.of(dateCol));
        AtomicInteger getPartitionCalls = new AtomicInteger();
        when(table.getPartition(any(String.class))).thenAnswer(inv -> {
            getPartitionCalls.incrementAndGet();
            return null;
        });

        // 5 distinct values with descending sample counts so the cap keeps the
        // two heaviest deterministically.
        String[] dates = {"2026-05-21", "2026-05-22", "2026-05-23", "2026-05-24", "2026-05-25"};
        int[] counts = {9, 7, 5, 3, 1};
        List<Tuple> partitionTuples = new ArrayList<>();
        for (int g = 0; g < dates.length; g++) {
            for (int i = 0; i < counts[g]; i++) {
                partitionTuples.add(tuple(Variant.of(DateType.DATE, dates[g])));
            }
        }
        SampleSet samples = sampleSetOf(partitionTuples);

        try (MockedStatic<AnalyzerUtils> analyzerUtils = Mockito.mockStatic(AnalyzerUtils.class);
                MockedConstruction<AlterTableClauseAnalyzer> alterCtor =
                        Mockito.mockConstruction(AlterTableClauseAnalyzer.class, (mockObj, ctx) -> { });
                MockedConstruction<Locker> lockerCtor = Mockito.mockConstruction(Locker.class)) {
            for (String date : dates) {
                stubAnalyzerToReturnClauseFor(analyzerUtils, table, date, "p" + date.replace("-", ""));
            }

            List<PartitionSamples> out = PartitionSampleGrouper.group(samples, table, null, DB_ID, TOTAL_FILE_BYTES, Set.of());

            assertEquals(2, out.size(), "cap=2 must keep exactly the two heaviest groups");
            assertTrue(getPartitionCalls.get() <= 2,
                    "only capped (<= 2) groups may reach the catalog-lookup phase, got "
                            + getPartitionCalls.get());
            assertEquals(cappedBaseline + 3L,
                    MetricRepo.COUNTER_TABLET_PRE_SPLIT_PARTITIONS_CAPPED.getValue().longValue(),
                    "3 dropped groups must each bump recordPartitionCapped");
        }
    }

    @Test
    public void recordsPartitionNotEligiblePostCreateOnNonEmptyExisting() {
        // SUGGESTION fix: a non-empty existing partition is dropped, and the drop
        // now records PARTITION_NOT_ELIGIBLE_POST_CREATE at the drop site instead
        // of being silently folded into a trailing GROUPER_EMPTY.
        Column dateCol = new Column("d", DateType.DATE);
        OlapTable table = stubTable(List.of(dateCol));
        installPartitionWithTablets(table, "p20260526", 9001L, List.of(8001L), /*rowCount*/ 5L);

        MetricRepo.hasInit = true;
        long ineligibleBaseline = eligibilitySkipCount(SkipReason.PARTITION_NOT_ELIGIBLE_POST_CREATE);
        long emptyBaseline = eligibilitySkipCount(SkipReason.GROUPER_EMPTY);

        SampleSet samples = sampleSetOf(List.of(tuple(Variant.of(DateType.DATE, "2026-05-26"))));

        try (MockedStatic<AnalyzerUtils> analyzerUtils = Mockito.mockStatic(AnalyzerUtils.class);
                MockedConstruction<AlterTableClauseAnalyzer> alterCtor =
                        Mockito.mockConstruction(AlterTableClauseAnalyzer.class, (mockObj, ctx) -> { });
                MockedConstruction<Locker> lockerCtor = Mockito.mockConstruction(Locker.class)) {
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "2026-05-26", "p20260526");

            List<PartitionSamples> out = PartitionSampleGrouper.group(samples, table, null, DB_ID, TOTAL_FILE_BYTES, Set.of());

            assertTrue(out.isEmpty(), "non-empty existing partition must be dropped");
            assertEquals(ineligibleBaseline + 1L,
                    eligibilitySkipCount(SkipReason.PARTITION_NOT_ELIGIBLE_POST_CREATE),
                    "non-empty existing partition must bump PARTITION_NOT_ELIGIBLE_POST_CREATE");
            assertEquals(emptyBaseline, eligibilitySkipCount(SkipReason.GROUPER_EMPTY),
                    "an ineligible-but-present group must NOT bump GROUPER_EMPTY");
        }
    }

    @Test
    public void carriesSecondaryIndexTuplesIntoGroupedRows() {
        // A sample carrying a secondary (rollup) index tuple must pass the id-tagged
        // IndexTuple through into every grouped SampleRow. Verified against the
        // pre-create branch (no partition installed) so the conditional carry is
        // isolated from the catalog re-resolve.
        long rollupMetaId = 4001L;
        Column dateCol = new Column("d", DateType.DATE);
        OlapTable table = stubTable(List.of(dateCol));

        List<Tuple> sortTuples = List.of(tuple(Variant.of(IntegerType.INT, "7")));
        List<Tuple> partitionTuples = List.of(tuple(Variant.of(DateType.DATE, "2026-05-26")));
        List<List<IndexTuple>> secondaryTuples = List.of(List.of(
                new IndexTuple(rollupMetaId, List.of(Variant.of(IntegerType.INT, "70")))));
        SampleSet samples = new SampleSet(sortTuples, partitionTuples,
                List.of(rollupMetaId), secondaryTuples, Estimates.ZERO);

        try (MockedStatic<AnalyzerUtils> analyzerUtils = Mockito.mockStatic(AnalyzerUtils.class);
                MockedConstruction<AlterTableClauseAnalyzer> alterCtor =
                        Mockito.mockConstruction(AlterTableClauseAnalyzer.class, (mockObj, ctx) -> { });
                MockedConstruction<Locker> lockerCtor = Mockito.mockConstruction(Locker.class)) {
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "2026-05-26", "p20260526");

            List<PartitionSamples> out = PartitionSampleGrouper.group(
                    samples, table, null, DB_ID, TOTAL_FILE_BYTES, Set.of(rollupMetaId));

            assertEquals(1, out.size());
            List<IndexTuple> carried = out.get(0).samples().get(0).secondaryIndexTuples();
            assertEquals(1, carried.size(), "the rollup IndexTuple must be carried into the grouped row");
            assertEquals(rollupMetaId, carried.get(0).indexMetaId());
        }
    }

    @Test
    public void dropsPartitionWhenResolvedSecondaryIdSetDiffersFromSampled() {
        // The sampler projected a rollup (id 4001) but the existing partition resolves
        // to base only -> the resolved secondary id set ({}) differs from the sampled
        // set ({4001}) -> drop as PARTITION_NOT_ELIGIBLE_POST_CREATE.
        Column dateCol = new Column("d", DateType.DATE);
        OlapTable table = stubTable(List.of(dateCol));
        installPartitionWithTablets(table, "p20260526", 9001L, List.of(8001L), /*rowCount*/ 0L);

        MetricRepo.hasInit = true;
        long baseline = eligibilitySkipCount(SkipReason.PARTITION_NOT_ELIGIBLE_POST_CREATE);

        SampleSet samples = sampleSetOf(List.of(tuple(Variant.of(DateType.DATE, "2026-05-26"))));

        try (MockedStatic<AnalyzerUtils> analyzerUtils = Mockito.mockStatic(AnalyzerUtils.class);
                MockedConstruction<AlterTableClauseAnalyzer> alterCtor =
                        Mockito.mockConstruction(AlterTableClauseAnalyzer.class, (mockObj, ctx) -> { });
                MockedConstruction<Locker> lockerCtor = Mockito.mockConstruction(Locker.class)) {
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "2026-05-26", "p20260526");

            List<PartitionSamples> out = PartitionSampleGrouper.group(
                    samples, table, null, DB_ID, TOTAL_FILE_BYTES, Set.of(4001L));

            assertTrue(out.isEmpty(),
                    "a resolved secondary id set differing from the sampled set must drop the partition");
            assertEquals(baseline + 1L, eligibilitySkipCount(SkipReason.PARTITION_NOT_ELIGIBLE_POST_CREATE));
        }
    }

    @Test
    public void exactPartitionBytesSizeAndRankEachPartition() {
        Config.tablet_pre_split_max_partitions_per_load = 0;
        Column dateCol = new Column("d", DateType.DATE);
        OlapTable table = stubTable(List.of(dateCol));
        // Sample shares 5/3/2 rows, but the files say 100/900/300 bytes.
        SampleSet samples = sampleSetWithBreakdown(List.of("2026-05-26", "2026-05-27", "2026-05-28"),
                List.of(5, 3, 2), List.of(100L, 900L, 300L));

        try (MockedStatic<AnalyzerUtils> analyzerUtils = Mockito.mockStatic(AnalyzerUtils.class);
                MockedConstruction<AlterTableClauseAnalyzer> alterCtor =
                        Mockito.mockConstruction(AlterTableClauseAnalyzer.class, (mockObj, ctx) -> { });
                MockedConstruction<Locker> lockerCtor = Mockito.mockConstruction(Locker.class)) {
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "2026-05-26", "p20260526");
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "2026-05-27", "p20260527");
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "2026-05-28", "p20260528");

            List<PartitionSamples> out = PartitionSampleGrouper.group(samples, table, null, DB_ID, 1300L, Set.of());

            assertEquals(List.of("p20260527", "p20260528", "p20260526"),
                    out.stream().map(PartitionSamples::partitionName).toList());
            assertEquals(List.of(900L, 300L, 100L), out.stream().map(PartitionSamples::estimatedBytes).toList());
        }
    }

    @Test
    public void theCapKeepsTheHeaviestPartitionsByExactBytes() {
        Config.tablet_pre_split_max_partitions_per_load = 2;
        Column dateCol = new Column("d", DateType.DATE);
        OlapTable table = stubTable(List.of(dateCol));
        SampleSet samples = sampleSetWithBreakdown(List.of("2026-05-26", "2026-05-27", "2026-05-28"),
                List.of(5, 3, 2), List.of(100L, 900L, 300L));

        try (MockedStatic<AnalyzerUtils> analyzerUtils = Mockito.mockStatic(AnalyzerUtils.class);
                MockedConstruction<AlterTableClauseAnalyzer> alterCtor =
                        Mockito.mockConstruction(AlterTableClauseAnalyzer.class, (mockObj, ctx) -> { });
                MockedConstruction<Locker> lockerCtor = Mockito.mockConstruction(Locker.class)) {
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "2026-05-26", "p20260526");
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "2026-05-27", "p20260527");
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "2026-05-28", "p20260528");

            List<PartitionSamples> out = PartitionSampleGrouper.group(samples, table, null, DB_ID, 1300L, Set.of());

            assertEquals(List.of("p20260527", "p20260528"), out.stream().map(PartitionSamples::partitionName).toList());
        }
    }

    @Test
    public void exactBytesSumEveryPathValueMergedIntoOnePartition() {
        Config.tablet_pre_split_max_partitions_per_load = 0;
        Column dateCol = new Column("d", DateType.DATE);
        OlapTable table = stubTable(List.of(dateCol));
        SampleSet samples = sampleSetWithBreakdown(List.of("2026-05-26", "2026-05-27"),
                List.of(1, 1), List.of(100L, 250L));

        try (MockedStatic<AnalyzerUtils> analyzerUtils = Mockito.mockStatic(AnalyzerUtils.class);
                MockedConstruction<AlterTableClauseAnalyzer> alterCtor =
                        Mockito.mockConstruction(AlterTableClauseAnalyzer.class, (mockObj, ctx) -> { });
                MockedConstruction<Locker> lockerCtor = Mockito.mockConstruction(Locker.class)) {
            // Both days land in one monthly partition.
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "2026-05-26", "p202605");
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "2026-05-27", "p202605");

            List<PartitionSamples> out = PartitionSampleGrouper.group(samples, table, null, DB_ID, 1000L, Set.of());

            assertEquals(1, out.size());
            assertEquals(350L, out.get(0).estimatedBytes());
        }
    }

    @Test
    public void aPathValueTheFileCapLeftUnsampledStillSizesItsPartition() {
        // The file cap kept only the 2026-05-26 files, so no sampled row carries 2026-05-27, whose 2 GiB the
        // estimate still counts. Both days fall in p202605's range, which needs all 5 GiB to clear the 4 GiB
        // floor. 2026-06-01 falls outside it and creates no group. Only the sampled day is analyzed.
        Config.tablet_pre_split_max_partitions_per_load = 0;
        long savedMinSplitSize = Config.tablet_reshard_min_split_size;
        long savedTargetSize = Config.tablet_pre_split_target_size;
        Config.tablet_reshard_min_split_size = 2L << 30;
        Config.tablet_pre_split_target_size = 2L << 30;
        Column dateCol = new Column("d", DateType.DATE);
        OlapTable table = stubTable(List.of(dateCol));
        SampleSet samples = sampleSetWithBreakdown(List.of("2026-05-26", "2026-05-27", "2026-06-01"),
                List.of(4, 0, 0), List.of(3L << 30, 2L << 30, 1L << 30));

        try (MockedStatic<AnalyzerUtils> analyzerUtils = Mockito.mockStatic(AnalyzerUtils.class);
                MockedConstruction<AlterTableClauseAnalyzer> alterCtor =
                        Mockito.mockConstruction(AlterTableClauseAnalyzer.class, (mockObj, ctx) -> { });
                MockedConstruction<Locker> lockerCtor = Mockito.mockConstruction(Locker.class)) {
            stubAnalyzerToReturnRangeClauseFor(analyzerUtils, table, "2026-05-26", "p202605", "2026-05-01", "2026-06-01");
            stubAnalyzerToReturnRangeClauseFor(analyzerUtils, table, "2026-05-27", "p202605", "2026-05-01", "2026-06-01");
            stubAnalyzerToReturnRangeClauseFor(analyzerUtils, table, "2026-06-01", "p202606", "2026-06-01", "2026-07-01");

            List<PartitionSamples> out = PartitionSampleGrouper.group(samples, table, null, DB_ID, 6L << 30, Set.of());

            assertEquals(List.of("p202605"), out.stream().map(PartitionSamples::partitionName).toList());
            assertEquals(5L << 30, out.get(0).estimatedBytes());
            assertFalse(TabletPreSplitCoordinator.skipBelowPreSplitFloor(table, out.get(0).estimatedBytes(), "p202605"));
            assertEquals(1, alterCtor.constructed().size(), "only the sampled day's group is analyzed");
        } finally {
            Config.tablet_reshard_min_split_size = savedMinSplitSize;
            Config.tablet_pre_split_target_size = savedTargetSize;
        }
    }

    @Test
    public void aSampledValueWithoutExactBytesSizesEveryPartitionFromItsSampleShare() {
        Config.tablet_pre_split_max_partitions_per_load = 0;
        Column dateCol = new Column("d", DateType.DATE);
        OlapTable table = stubTable(List.of(dateCol));
        List<Tuple> partitionTuples = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            partitionTuples.add(tuple(Variant.of(DateType.DATE, "2026-05-26")));
        }
        partitionTuples.add(tuple(Variant.of(DateType.DATE, "2026-05-27")));
        List<Tuple> sortTuples = new ArrayList<>();
        for (int i = 0; i < partitionTuples.size(); i++) {
            sortTuples.add(tuple(Variant.of(IntegerType.INT, String.valueOf(i))));
        }
        // Only 2026-05-26 has an exact size.
        SampleSet samples = new SampleSet(sortTuples, partitionTuples, new Estimates(1000L, 0L, List.of(
                new Estimates.PartitionSourceBytes(List.of(Variant.of(DateType.DATE, "2026-05-26")), 10L))));

        try (MockedStatic<AnalyzerUtils> analyzerUtils = Mockito.mockStatic(AnalyzerUtils.class);
                MockedConstruction<AlterTableClauseAnalyzer> alterCtor =
                        Mockito.mockConstruction(AlterTableClauseAnalyzer.class, (mockObj, ctx) -> { });
                MockedConstruction<Locker> lockerCtor = Mockito.mockConstruction(Locker.class)) {
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "2026-05-26", "p20260526");
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "2026-05-27", "p20260527");

            List<PartitionSamples> out = PartitionSampleGrouper.group(samples, table, null, DB_ID, 1000L, Set.of());

            assertEquals(List.of(750L, 250L), out.stream().map(PartitionSamples::estimatedBytes).toList());
        }
    }

    @Test
    public void aListValueNoSampledRowCarriesAddsToNoOtherValuesPartition() {
        // Under automatic list partitioning "a-b" and "ab" share the provisional name pab, yet each value is its
        // own partition. Only the sampled a-b's 3 GiB sizes pab, which stays below the 4 GiB floor.
        Config.tablet_pre_split_max_partitions_per_load = 0;
        long savedMinSplitSize = Config.tablet_reshard_min_split_size;
        long savedTargetSize = Config.tablet_pre_split_target_size;
        Config.tablet_reshard_min_split_size = 2L << 30;
        Config.tablet_pre_split_target_size = 2L << 30;
        OlapTable table = stubTable(List.of(new Column("s", StringType.DEFAULT_STRING)));
        when(table.getPartitionInfo().getType()).thenReturn(PartitionType.LIST);
        Variant sampled = Variant.of(StringType.DEFAULT_STRING, "a-b");
        SampleSet samples = new SampleSet(List.of(intTuple(0), intTuple(1)), List.of(tuple(sampled), tuple(sampled)),
                new Estimates(5L << 30, 0L, List.of(
                        new Estimates.PartitionSourceBytes(List.of(sampled), 3L << 30),
                        new Estimates.PartitionSourceBytes(
                                List.of(Variant.of(StringType.DEFAULT_STRING, "ab")), 2L << 30))));

        try (MockedStatic<AnalyzerUtils> analyzerUtils = Mockito.mockStatic(AnalyzerUtils.class);
                MockedConstruction<AlterTableClauseAnalyzer> alterCtor =
                        Mockito.mockConstruction(AlterTableClauseAnalyzer.class, (mockObj, ctx) -> { });
                MockedConstruction<Locker> lockerCtor = Mockito.mockConstruction(Locker.class)) {
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "a-b", "pab");
            stubAnalyzerToReturnClauseFor(analyzerUtils, table, "ab", "pab");

            List<PartitionSamples> out = PartitionSampleGrouper.group(samples, table, null, DB_ID, 5L << 30, Set.of());

            assertEquals(List.of("pab"), out.stream().map(PartitionSamples::partitionName).toList());
            assertEquals(3L << 30, out.get(0).estimatedBytes());
            assertTrue(TabletPreSplitCoordinator.skipBelowPreSplitFloor(table, out.get(0).estimatedBytes(), "pab"));
        } finally {
            Config.tablet_reshard_min_split_size = savedMinSplitSize;
            Config.tablet_pre_split_target_size = savedTargetSize;
        }
    }

    // ---------- manually range-partitioned target ----------

    @Test
    public void manualRangeSizesAPartitionWithTheValuesNoSampledRowCarries() throws Exception {
        // Rows reach only p0 [0, 100). The breakdown's 50 also lands in p0 and adds to it; 150 lands in p1, which
        // no sampled row reaches, and 250 in no range: neither creates a group or counts as an unmatched value.
        List<Partition> partitions = new ArrayList<>();
        OlapTable table = stubManualRangeTable(partitions);
        installRangePartition(table, partitions, "p0", 11L, 0, 100, 0L, false);
        installRangePartition(table, partitions, "p1", 12L, 100, 200, 0L, false);
        MetricRepo.hasInit = true;
        long noMatchBaseline = eligibilitySkipCount(SkipReason.NO_MATCHING_PARTITION);
        SampleSet samples = new SampleSet(List.of(intTuple(0), intTuple(1)), List.of(intTuple(5), intTuple(5)),
                new Estimates(1000L, 0L, List.of(
                        new Estimates.PartitionSourceBytes(List.of(Variant.of(IntegerType.INT, "5")), 100L),
                        new Estimates.PartitionSourceBytes(List.of(Variant.of(IntegerType.INT, "50")), 200L),
                        new Estimates.PartitionSourceBytes(List.of(Variant.of(IntegerType.INT, "150")), 300L),
                        new Estimates.PartitionSourceBytes(List.of(Variant.of(IntegerType.INT, "250")), 400L))));

        try (MockedStatic<AnalyzerUtils> analyzerUtils = Mockito.mockStatic(AnalyzerUtils.class);
                MockedConstruction<AlterTableClauseAnalyzer> alterCtor =
                        Mockito.mockConstruction(AlterTableClauseAnalyzer.class);
                MockedConstruction<Locker> lockerCtor = Mockito.mockConstruction(Locker.class)) {
            List<PartitionSamples> out = PartitionSampleGrouper.group(samples, table, null, DB_ID, 1000L, Set.of());

            assertEquals(List.of("p0"), out.stream().map(PartitionSamples::partitionName).toList());
            assertEquals(300L, out.get(0).estimatedBytes());
            assertEquals(noMatchBaseline, eligibilitySkipCount(SkipReason.NO_MATCHING_PARTITION));
        }
    }

    @Test
    public void manualRangeMapsSamplesOntoContainingExistingPartitions() throws Exception {
        // Samples land in the existing partition whose declared range contains them; a value outside
        // every range is dropped, never turned into an AddPartitionClause.
        List<Partition> partitions = new ArrayList<>();
        OlapTable table = stubManualRangeTable(partitions);
        installRangePartition(table, partitions, "p0", 11L, 0, 100, 0L, false);
        installRangePartition(table, partitions, "p1", 12L, 100, 200, 0L, false);

        MetricRepo.hasInit = true;
        long noMatchBaseline = eligibilitySkipCount(SkipReason.NO_MATCHING_PARTITION);
        SampleSet samples = sampleSetOf(List.of(
                intTuple(5), intTuple(150), intTuple(199), intTuple(100), intTuple(250)));

        try (MockedStatic<AnalyzerUtils> analyzerUtils = Mockito.mockStatic(AnalyzerUtils.class);
                MockedConstruction<AlterTableClauseAnalyzer> alterCtor =
                        Mockito.mockConstruction(AlterTableClauseAnalyzer.class);
                MockedConstruction<Locker> lockerCtor = Mockito.mockConstruction(Locker.class)) {
            List<PartitionSamples> out = PartitionSampleGrouper.group(
                    samples, table, null, DB_ID, TOTAL_FILE_BYTES, Set.of());

            assertEquals(2, out.size());
            assertEquals("p1", out.get(0).partitionName(), "heaviest first: 150, 199 and 100 fall in p1");
            assertEquals(3, out.get(0).samples().size());
            assertEquals("p0", out.get(1).partitionName());
            assertEquals(1, out.get(1).samples().size());
            for (PartitionSamples entry : out) {
                assertTrue(entry.existsInCatalog(), "a manual target's groups must all be existing partitions");
                assertNull(entry.analyzedClause());
            }
            assertEquals(noMatchBaseline + 1L, eligibilitySkipCount(SkipReason.NO_MATCHING_PARTITION),
                    "250 lies outside every declared range");
            analyzerUtils.verifyNoInteractions();
            assertTrue(alterCtor.constructed().isEmpty(), "no AddPartitionClause is analyzed for a manual target");
        }
    }

    @Test
    public void manualRangeDropsNonEmptyPartitionAndKeepsFreshOne() throws Exception {
        // The repeated-load shape: p0 already holds rows and is ineligible, p1 was just added.
        List<Partition> partitions = new ArrayList<>();
        OlapTable table = stubManualRangeTable(partitions);
        installRangePartition(table, partitions, "p0", 11L, 0, 100, 42L, false);
        installRangePartition(table, partitions, "p1", 12L, 100, 200, 0L, false);

        MetricRepo.hasInit = true;
        long ineligibleBaseline = eligibilitySkipCount(SkipReason.PARTITION_NOT_ELIGIBLE_POST_CREATE);
        SampleSet samples = sampleSetOf(List.of(intTuple(5), intTuple(6), intTuple(150)));

        try (MockedConstruction<Locker> lockerCtor = Mockito.mockConstruction(Locker.class)) {
            List<PartitionSamples> out = PartitionSampleGrouper.group(
                    samples, table, null, DB_ID, TOTAL_FILE_BYTES, Set.of());

            assertEquals(1, out.size());
            assertEquals("p1", out.get(0).partitionName());
            assertEquals(ineligibleBaseline + 1L,
                    eligibilitySkipCount(SkipReason.PARTITION_NOT_ELIGIBLE_POST_CREATE));
        }
    }

    @Test
    public void manualRangeDropsPartitionWhoseRowCountHasNotCaughtUp() throws Exception {
        // Right after a load the index row count still reads 0; the visible version is what shows the
        // partition already holds rows. Neither the pre-check nor the grouper may treat it as empty.
        List<Partition> partitions = new ArrayList<>();
        OlapTable table = stubManualRangeTable(partitions);
        installRangePartition(table, partitions, "p0", 11L, 0, 100, 0L, false);
        when(partitions.get(0).getDefaultPhysicalPartition().getVisibleVersion())
                .thenReturn(PhysicalPartition.PARTITION_INIT_VERSION + 1);

        try (MockedConstruction<Locker> lockerCtor = Mockito.mockConstruction(Locker.class)) {
            assertFalse(PartitionSampleGrouper.hasEmptySingleTabletPartition(
                    DB_ID, table, PreSplitPartitionScope.unrestricted()));
            assertTrue(PartitionSampleGrouper.group(
                    sampleSetOf(List.of(intTuple(5))), table, null, DB_ID, TOTAL_FILE_BYTES, Set.of()).isEmpty());
        }
    }

    @Test
    public void manualRangeNeverCreatesAPartitionThatVanished() throws Exception {
        // A partition dropped between the range snapshot and the locked pass must be skipped, not
        // handed to the coordinator as a partition to create.
        List<Partition> partitions = new ArrayList<>();
        OlapTable table = stubManualRangeTable(partitions);
        installRangePartition(table, partitions, "p0", 11L, 0, 100, 0L, false);
        when(table.getPartition("p0")).thenReturn(null);

        try (MockedConstruction<Locker> lockerCtor = Mockito.mockConstruction(Locker.class)) {
            List<PartitionSamples> out = PartitionSampleGrouper.group(
                    sampleSetOf(List.of(intTuple(5))), table, null, DB_ID, TOTAL_FILE_BYTES, Set.of());

            assertTrue(out.isEmpty());
        }
    }

    @Test
    public void manualRangeHonorsPartitionCap() throws Exception {
        List<Partition> partitions = new ArrayList<>();
        OlapTable table = stubManualRangeTable(partitions);
        installRangePartition(table, partitions, "p0", 11L, 0, 100, 0L, false);
        installRangePartition(table, partitions, "p1", 12L, 100, 200, 0L, false);
        installRangePartition(table, partitions, "p2", 13L, 200, 300, 0L, false);
        Config.tablet_pre_split_max_partitions_per_load = 2;

        SampleSet samples = sampleSetOf(List.of(
                intTuple(1), intTuple(101), intTuple(102), intTuple(201), intTuple(202), intTuple(203)));

        try (MockedConstruction<Locker> lockerCtor = Mockito.mockConstruction(Locker.class)) {
            List<PartitionSamples> out = PartitionSampleGrouper.group(
                    samples, table, null, DB_ID, TOTAL_FILE_BYTES, Set.of());

            assertEquals(List.of("p2", "p1"), out.stream().map(PartitionSamples::partitionName).toList());
        }
    }

    @Test
    public void manualRangeRestrictsToNamedPartitions() throws Exception {
        // INSERT INTO t PARTITION (p1): a sample that falls in p0 must not split p0.
        List<Partition> partitions = new ArrayList<>();
        OlapTable table = stubManualRangeTable(partitions);
        installRangePartition(table, partitions, "p0", 11L, 0, 100, 0L, false);
        installRangePartition(table, partitions, "p1", 12L, 100, 200, 0L, false);

        SampleSet samples = sampleSetOf(List.of(intTuple(5), intTuple(6), intTuple(150)));

        try (MockedConstruction<Locker> lockerCtor = Mockito.mockConstruction(Locker.class)) {
            List<PartitionSamples> out = PartitionSampleGrouper.groupSpecified(
                    samples, table, null, DB_ID, TOTAL_FILE_BYTES, Set.of(), scopeOf(false, "p1"));

            assertEquals(List.of("p1"), out.stream().map(PartitionSamples::partitionName).toList());
        }
    }

    @Test
    public void manualRangeResolvesNamedTemporaryPartitions() throws Exception {
        List<Partition> partitions = new ArrayList<>();
        OlapTable table = stubManualRangeTable(partitions);
        installRangePartition(table, partitions, "p0", 11L, 0, 100, 5L, false);
        installRangePartition(table, partitions, "tp0", 21L, 0, 100, 0L, true);

        try (MockedConstruction<Locker> lockerCtor = Mockito.mockConstruction(Locker.class)) {
            List<PartitionSamples> out = PartitionSampleGrouper.groupSpecified(
                    sampleSetOf(List.of(intTuple(5))), table, null, DB_ID, TOTAL_FILE_BYTES, Set.of(),
                    scopeOf(true, "tp0"));

            assertEquals(1, out.size());
            assertEquals("tp0", out.get(0).partitionName());
            assertTrue(out.get(0).existsInCatalog());
        }
    }

    @Test
    public void hasEmptySingleTabletPartitionLooksOnlyAtReachablePartitions() throws Exception {
        List<Partition> partitions = new ArrayList<>();
        OlapTable table = stubManualRangeTable(partitions);
        installRangePartition(table, partitions, "p0", 11L, 0, 100, 42L, false);

        try (MockedConstruction<Locker> lockerCtor = Mockito.mockConstruction(Locker.class)) {
            assertFalse(PartitionSampleGrouper.hasEmptySingleTabletPartition(
                    DB_ID, table, PreSplitPartitionScope.unrestricted()));

            installRangePartition(table, partitions, "p1", 12L, 100, 200, 0L, false);
            assertTrue(PartitionSampleGrouper.hasEmptySingleTabletPartition(
                    DB_ID, table, PreSplitPartitionScope.unrestricted()));
            assertFalse(PartitionSampleGrouper.hasEmptySingleTabletPartition(
                    DB_ID, table, scopeOf(false, "p0")), "the empty p1 is outside the named scope");
            assertFalse(PartitionSampleGrouper.hasEmptySingleTabletPartition(
                    DB_ID, table, scopeOf(false, "no_such_partition")));
        }
    }

    @Test
    public void onlyPlainRangePartitioningCountsAsManualRange() {
        OlapTable table = mock(OlapTable.class);
        when(table.getPartitionInfo()).thenReturn(new RangePartitionInfo(List.of(RANGE_COLUMN)));
        assertTrue(PartitionSampleGrouper.isManualRangePartitioned(table));

        PartitionInfo list = mock(PartitionInfo.class);
        when(list.getType()).thenReturn(PartitionType.LIST);
        when(table.getPartitionInfo()).thenReturn(list);
        assertFalse(PartitionSampleGrouper.isManualRangePartitioned(table));

        PartitionInfo expressionRange = mock(PartitionInfo.class);
        when(expressionRange.getType()).thenReturn(PartitionType.EXPR_RANGE_V2);
        when(table.getPartitionInfo()).thenReturn(expressionRange);
        assertFalse(PartitionSampleGrouper.isManualRangePartitioned(table));
    }

    private static PreSplitPartitionScope scopeOf(boolean temporary, String... partitionNames) {
        InsertStmt insertStmt = mock(InsertStmt.class);
        when(insertStmt.isSpecifyPartitionNames()).thenReturn(true);
        when(insertStmt.getTargetPartitionNames()).thenReturn(new PartitionRef(
                List.of(partitionNames), temporary, NodePosition.ZERO));
        return PreSplitPartitionScope.fromInsert(insertStmt);
    }

    // ---------- helpers ----------

    private static long eligibilitySkipCount(SkipReason reason) {
        return MetricRepo.COUNTER_TABLET_PRE_SPLIT_ELIGIBILITY_SKIPPED
                .getMetric(reason.name().toLowerCase()).getValue();
    }

    /**
     * Build a stub {@link OlapTable} that returns the given partition columns
     * via {@code getPartitionInfo().getPartitionColumns(getIdToColumn())}.
     */
    private static OlapTable stubTable(List<Column> partitionColumns) {
        OlapTable table = mock(OlapTable.class);
        when(table.getId()).thenReturn(TABLE_ID);
        when(table.getName()).thenReturn("stub_table");
        when(table.getBaseIndexMetaId()).thenReturn(BASE_INDEX_META_ID);
        when(table.getIdToColumn()).thenReturn(Collections.emptyMap());
        PartitionInfo info = mock(PartitionInfo.class);
        when(info.getPartitionColumns(any())).thenReturn(partitionColumns);
        when(table.getPartitionInfo()).thenReturn(info);
        // Base index meta so MetaUtils.getRangeDistributionColumns resolves a scalar sort key
        // when the grouper re-resolves the partition's visible-index targets under its READ lock.
        MaterializedIndexMeta baseMeta = mock(MaterializedIndexMeta.class);
        when(baseMeta.getIndexMetaId()).thenReturn(BASE_INDEX_META_ID);
        when(baseMeta.getSchema()).thenReturn(List.of(new Column("k", IntegerType.BIGINT)));
        when(baseMeta.getSortKeyIdxes()).thenReturn(List.of(0));
        when(table.getIndexMetaByMetaId(BASE_INDEX_META_ID)).thenReturn(baseMeta);
        return table;
    }

    /**
     * Stub {@code AnalyzerUtils.getAddPartitionClauseFromPartitionValues} so
     * that the call with {@code [[formattedValue]]} returns a pre-populated
     * {@link AddPartitionClause} whose resolved partition desc reports
     * {@code partitionName}.
     */
    private static void stubAnalyzerToReturnClauseFor(MockedStatic<AnalyzerUtils> analyzerUtils,
                                                      OlapTable table,
                                                      String formattedValue,
                                                      String partitionName) {
        analyzerUtils.when(() -> AnalyzerUtils.getAddPartitionClauseFromPartitionValues(
                        eq(table), eq(List.of(List.of(formattedValue))), anyBoolean(), any()))
                .thenAnswer(inv -> {
                    AddPartitionClause clause = new AddPartitionClause(null, null, null, false);
                    PartitionDesc desc = mock(PartitionDesc.class);
                    when(desc.getPartitionName()).thenReturn(partitionName);
                    clause.setResolvedPartitionDescList(List.of(desc));
                    return clause;
                });
    }

    /** As {@link #stubAnalyzerToReturnClauseFor}, with a clause that declares the range {@code [lower, upper)}. */
    private static void stubAnalyzerToReturnRangeClauseFor(MockedStatic<AnalyzerUtils> analyzerUtils, OlapTable table,
                                                           String formattedValue, String partitionName,
                                                           String lower, String upper) {
        analyzerUtils.when(() -> AnalyzerUtils.getAddPartitionClauseFromPartitionValues(
                        eq(table), eq(List.of(List.of(formattedValue))), anyBoolean(), any()))
                .thenAnswer(inv -> {
                    AddPartitionClause clause = new AddPartitionClause(null, null, null, false);
                    clause.setResolvedPartitionDescList(List.of(new SingleRangePartitionDesc(false, partitionName,
                            new PartitionKeyDesc(List.of(new PartitionValue(lower)), List.of(new PartitionValue(upper))),
                            Map.of())));
                    return clause;
                });
    }

    /**
     * Install an existing partition on {@code table} that reports the given
     * physical partition id, tablet ids, and row count for the table's base
     * index. Used by the existing-partition eligibility tests.
     */
    private static void installPartitionWithTablets(OlapTable table, String partitionName,
                                                    long physicalPartitionId,
                                                    List<Long> tabletIds, long rowCount) {
        installPartitionWithTablets(table, partitionName, physicalPartitionId, tabletIds, rowCount, false);
    }

    private static Partition installPartitionWithTablets(OlapTable table, String partitionName,
                                                         long physicalPartitionId,
                                                         List<Long> tabletIds, long rowCount,
                                                         boolean temporary) {
        Partition partition = mock(Partition.class);
        PhysicalPartition physicalPartition = mock(PhysicalPartition.class);
        when(physicalPartition.getId()).thenReturn(physicalPartitionId);
        MaterializedIndex baseIndex = mock(MaterializedIndex.class);
        List<Tablet> tablets = new ArrayList<>();
        for (Long tabletId : tabletIds) {
            Tablet tablet = mock(Tablet.class);
            when(tablet.getId()).thenReturn(tabletId);
            tablets.add(tablet);
        }
        when(baseIndex.getTablets()).thenReturn(tablets);
        when(baseIndex.getRowCount()).thenReturn(rowCount);
        when(baseIndex.getMetaId()).thenReturn(BASE_INDEX_META_ID);
        when(physicalPartition.getIndex(BASE_INDEX_META_ID)).thenReturn(baseIndex);
        when(physicalPartition.getLatestMaterializedIndices(MaterializedIndex.IndexExtState.VISIBLE))
                .thenReturn(List.of(baseIndex));
        when(partition.getDefaultPhysicalPartition()).thenReturn(physicalPartition);
        when(table.getPartition(partitionName, temporary)).thenReturn(partition);
        if (!temporary) {
            when(table.getPartition(partitionName)).thenReturn(partition);
        }
        return partition;
    }

    /**
     * Stub a manually range-partitioned {@link OlapTable} over one INT column {@code k}: a real
     * {@link RangePartitionInfo} (so range containment is the production code's own) and a mocked
     * catalog that {@link #installRangePartition} fills in.
     */
    private static OlapTable stubManualRangeTable(List<Partition> partitions) {
        OlapTable table = stubTable(List.of(RANGE_COLUMN));
        when(table.getIdToColumn()).thenReturn(Map.of(RANGE_COLUMN.getColumnId(), RANGE_COLUMN));
        when(table.getPartitionInfo()).thenReturn(new RangePartitionInfo(List.of(RANGE_COLUMN)));
        when(table.getPartitions()).thenAnswer(invocation -> new ArrayList<>(partitions));
        return table;
    }

    /** Install partition {@code [lower, upper)} of a {@link #stubManualRangeTable} table. */
    private static void installRangePartition(OlapTable table, List<Partition> partitions, String partitionName,
                                              long partitionId, int lower, int upper, long rowCount,
                                              boolean temporary) throws Exception {
        Partition partition = installPartitionWithTablets(table, partitionName, partitionId + 1000L,
                List.of(partitionId + 2000L), rowCount, temporary);
        when(partition.getId()).thenReturn(partitionId);
        when(partition.getName()).thenReturn(partitionName);
        ((RangePartitionInfo) table.getPartitionInfo()).setRange(partitionId, temporary, Range.closedOpen(
                PartitionKey.createPartitionKey(List.of(new PartitionValue(String.valueOf(lower))),
                        List.of(RANGE_COLUMN)),
                PartitionKey.createPartitionKey(List.of(new PartitionValue(String.valueOf(upper))),
                        List.of(RANGE_COLUMN))));
        if (!temporary) {
            partitions.add(partition);
        }
    }

    private static Tuple intTuple(int value) {
        return tuple(Variant.of(IntegerType.INT, String.valueOf(value)));
    }

    private static Tuple tuple(Variant... values) {
        return new Tuple(List.of(values));
    }

    private static Tuple rowWithPartitionCells(Variant... cells) {
        return new Tuple(List.of(cells));
    }

    /**
     * Build a {@link SampleSet} with the same sort-key tuple for every row
     * (the sort key is not load-bearing for grouper tests) and the given
     * partition source tuples.
     */
    private static SampleSet sampleSetOf(List<Tuple> partitionSourceTuples) {
        List<Tuple> sortTuples = new ArrayList<>(partitionSourceTuples.size());
        for (int i = 0; i < partitionSourceTuples.size(); i++) {
            sortTuples.add(tuple(Variant.of(IntegerType.INT, String.valueOf(i))));
        }
        return new SampleSet(sortTuples, partitionSourceTuples, Estimates.ZERO);
    }

    /**
     * Build a {@link SampleSet} for one explicit partition tuple. Convenience
     * wrapper for the simpler one-row tests.
     */
    private static SampleSet buildSampleSet(List<Tuple> partitionTuples) {
        return sampleSetOf(partitionTuples);
    }

    /** {@code rowCounts.get(i)} rows of date {@code dates.get(i)}, whose files hold {@code bytes.get(i)}. */
    private static SampleSet sampleSetWithBreakdown(List<String> dates, List<Integer> rowCounts, List<Long> bytes) {
        List<Tuple> partitionTuples = new ArrayList<>();
        List<Estimates.PartitionSourceBytes> breakdown = new ArrayList<>();
        long totalBytes = 0L;
        for (int i = 0; i < dates.size(); i++) {
            for (int row = 0; row < rowCounts.get(i); row++) {
                partitionTuples.add(tuple(Variant.of(DateType.DATE, dates.get(i))));
            }
            breakdown.add(new Estimates.PartitionSourceBytes(List.of(Variant.of(DateType.DATE, dates.get(i))),
                    bytes.get(i)));
            totalBytes += bytes.get(i);
        }
        List<Tuple> sortTuples = new ArrayList<>();
        for (int i = 0; i < partitionTuples.size(); i++) {
            sortTuples.add(tuple(Variant.of(IntegerType.INT, String.valueOf(i))));
        }
        return new SampleSet(sortTuples, partitionTuples, new Estimates(totalBytes, 0L, breakdown));
    }
}
