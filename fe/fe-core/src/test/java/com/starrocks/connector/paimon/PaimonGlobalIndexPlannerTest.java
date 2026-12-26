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

package com.starrocks.connector.paimon;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.starrocks.common.VectorIndexParams;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.LargeInPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.LikePredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.type.BooleanType;
import com.starrocks.type.DateType;
import com.starrocks.type.FloatType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.VarcharType;
import org.apache.paimon.FileStore;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryRowWriter;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.fs.Path;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileHandler;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.LocalZonedTimestampType;
import org.apache.paimon.utils.Filter;
import org.apache.paimon.utils.SnapshotManager;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class PaimonGlobalIndexPlannerTest {
    private static final ColumnRefOperator KEY = new ColumnRefOperator(101, IntegerType.INT, "key", true);
    private static final ColumnRefOperator PART = new ColumnRefOperator(102, IntegerType.INT, "part", true);
    private static final ColumnRefOperator TEXT = new ColumnRefOperator(103, VarcharType.VARCHAR, "text", true);
    private static final ColumnRefOperator NUMBER = new ColumnRefOperator(104, FloatType.DOUBLE, "number", true);
    private static final Map<Integer, String> COLUMNS = Map.of(101, "key", 102, "part", 103, "text", 104, "number");

    private static FileStoreTable table(String keyName, int keyId) {
        TableSchema schema = new TableSchema(3, List.of(DataTypes.FIELD(keyId, keyName, DataTypes.INT()),
                DataTypes.FIELD(8, "part", DataTypes.INT()), DataTypes.FIELD(9, "text", DataTypes.STRING()),
                DataTypes.FIELD(10, "number", DataTypes.DOUBLE())), 20, List.of("part"), List.of(),
                Map.of("data-evolution.enabled", "true"), "");
        FileStoreTable table = mock(FileStoreTable.class);
        when(table.schema()).thenReturn(schema);
        when(table.options()).thenReturn(schema.options());
        when(table.location()).thenReturn(new Path("file:///warehouse/db.db/table"));
        return table;
    }

    private static FileStoreTable table() {
        return table("key", 7);
    }

    private static ScalarOperator equal(ScalarOperator column) {
        return new BinaryPredicateOperator(BinaryType.EQ, column, ConstantOperator.createInt(5));
    }

    private static ScalarOperator or(ScalarOperator left, ScalarOperator right) {
        return new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR, left, right);
    }

    private static IndexManifestEntry index(int fieldId, String provider) {
        GlobalIndexMeta global = new GlobalIndexMeta(0, 99, fieldId, new int[0], new byte[0]);
        IndexFileMeta file = new IndexFileMeta(provider, "index-" + fieldId, 100L, 100L, global, null);
        return new IndexManifestEntry(FileKind.ADD, BinaryRow.singleColumn(5), 0, file);
    }

    private static IndexManifestEntry partitionIndex(String type, BinaryRow partition) {
        return new IndexManifestEntry(FileKind.ADD, partition, 0, index(7, type).indexFile());
    }

    private static void discover(FileStoreTable table, List<IndexManifestEntry> indexes) {
        Snapshot snapshot = mock(Snapshot.class);
        long schemaId = table.schema().id();
        when(snapshot.schemaId()).thenReturn(schemaId);
        SnapshotManager snapshots = mock(SnapshotManager.class);
        FileStore<?> store = mock(FileStore.class);
        IndexFileHandler handler = mock(IndexFileHandler.class);
        when(table.snapshotManager()).thenReturn(snapshots);
        when(snapshots.snapshot(1L)).thenReturn(snapshot);
        doReturn(store).when(table).store();
        when(store.newIndexFileHandler()).thenReturn(handler);
        when(handler.scan(eq(snapshot), org.mockito.ArgumentMatchers.<Filter<IndexManifestEntry>>any()))
                .thenAnswer(call -> {
                    Filter<IndexManifestEntry> filter = call.getArgument(1);
                    return indexes.stream().filter(filter::test).toList();
                });
    }

    private static void assertNoDiscovery(FileStoreTable table) {
        verify(table, never()).snapshotManager();
        verify(table, never()).store();
    }

    private static JsonObject predicateJson(PaimonGlobalIndexRequest request) {
        assertNotNull(request);
        assertNotNull(request.getPredicateJson());
        return JsonParser.parseString(request.getPredicateJson()).getAsJsonObject();
    }

    @Test
    void testPartitionOnlySkipsDiscovery() {
        FileStoreTable table = table();
        assertNull(PaimonGlobalIndexPlanner.plan(table, 1, null, equal(PART), COLUMNS, () -> {
            throw new AssertionError("An ineligible lookup must not start an internal query");
        }, PaimonGlobalIndexPlanner.ScanPolicy.COMPLETE));
        assertNoDiscovery(table);
    }

    @Test
    void testUnsupportedExpressionsSkipDiscovery() {
        List<ScalarOperator> unsupported = List.of(
                new LikePredicateOperator(TEXT, ConstantOperator.createVarchar("prefix%")),
                equal(new CallOperator("abs", IntegerType.INT, List.of(KEY))),
                equal(new CastOperator(IntegerType.BIGINT, KEY)),
                new BinaryPredicateOperator(BinaryType.EQ, KEY, PART),
                new BinaryPredicateOperator(BinaryType.EQ, KEY, ConstantOperator.createNull(IntegerType.INT)),
                new BinaryPredicateOperator(BinaryType.EQ, KEY, ConstantOperator.createVarchar("5")),
                new BinaryPredicateOperator(BinaryType.EQ, NUMBER, ConstantOperator.createDouble(5)),
                new InPredicateOperator(false, KEY, ConstantOperator.createNull(IntegerType.INT)),
                new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.NOT, equal(KEY)));
        for (ScalarOperator predicate : unsupported) {
            FileStoreTable table = table();
            assertNull(PaimonGlobalIndexPlanner.discover(table, 1, null, predicate, COLUMNS), predicate.toString());
            assertNoDiscovery(table);
        }
    }

    @Test
    void testUnusableOrSkipsDiscoveryAsAWhole() {
        for (ScalarOperator residual : List.of(equal(PART),
                new LikePredicateOperator(TEXT, ConstantOperator.createVarchar("a%")))) {
            FileStoreTable table = table();
            assertNull(PaimonGlobalIndexPlanner.discover(table, 1, null, or(equal(KEY), residual), COLUMNS));
            assertNoDiscovery(table);
        }
    }

    @Test
    void testAndKeepsUsableConjunctAndOriginalPredicate() {
        FileStoreTable table = table();
        discover(table, List.of(index(7, "btree")));
        ScalarOperator predicate = Utils.compoundAnd(equal(KEY), equal(PART),
                new LikePredicateOperator(TEXT, ConstantOperator.createVarchar("a%")));
        String original = predicate.toString();
        var request = PaimonGlobalIndexPlanner.discover(table, 1, null, predicate, COLUMNS).request();
        assertEquals(Set.of(7), request.getRequiredFieldIds());
        var expected = PaimonGlobalIndexRequest.builder()
                .withScalarPredicate(equal(KEY), Map.of(101, table.schema().idToFieldMap().get(7)))
                .build();
        assertEquals(predicateJson(expected), predicateJson(request));
        assertEquals(original, predicate.toString());
        assertEquals(3, Utils.extractConjuncts(predicate).size());
        verify(table.snapshotManager()).snapshot(1L);
        verify(table.store().newIndexFileHandler()).scan(any(Snapshot.class),
                org.mockito.ArgumentMatchers.<Filter<IndexManifestEntry>>any());
    }

    @Test
    void testSupportedPredicateShapesStillDiscoverIndexes() {
        List<ScalarOperator> supported = List.of(equal(KEY),
                new BinaryPredicateOperator(BinaryType.LT, ConstantOperator.createInt(1), KEY),
                new InPredicateOperator(false, KEY, ConstantOperator.createInt(1), ConstantOperator.createInt(2)),
                new InPredicateOperator(true, KEY, ConstantOperator.createInt(1)),
                new IsNullPredicateOperator(false, KEY), new IsNullPredicateOperator(true, KEY),
                new CallOperator("starts_with", BooleanType.BOOLEAN, List.of(TEXT, ConstantOperator.createVarchar("a"))),
                or(equal(KEY), new IsNullPredicateOperator(false, TEXT)));
        for (ScalarOperator predicate : supported) {
            FileStoreTable table = table();
            discover(table, List.of(index(7, "btree"), index(9, "btree")));
            var request = PaimonGlobalIndexPlanner.discover(table, 1, null, predicate, COLUMNS).request();
            assertNotNull(request, predicate.toString());
            request.validatePredicate(table.schema());
        }
    }

    @Test
    void testOrRequiresEveryReferencedFieldToBeIndexed() {
        FileStoreTable table = table();
        discover(table, List.of(index(7, "btree")));
        ScalarOperator partiallyIndexed = or(equal(KEY), new IsNullPredicateOperator(false, TEXT));
        assertNull(PaimonGlobalIndexPlanner.discover(table, 1, null, partiallyIndexed, COLUMNS));
        var request = PaimonGlobalIndexPlanner.discover(table, 1, null,
                Utils.compoundAnd(equal(KEY), partiallyIndexed), COLUMNS).request();
        assertEquals(Set.of(7), request.getRequiredFieldIds());
        assertEquals("b", predicateJson(request).get("o").getAsString());
    }

    @Test
    void testMissingOrMixedProviderIndexesAreNotUsed() {
        for (List<IndexManifestEntry> indexes : List.of(List.<IndexManifestEntry>of(),
                List.of(index(7, "btree"), index(7, "bitmap")))) {
            FileStoreTable table = table();
            discover(table, indexes);
            assertNull(PaimonGlobalIndexPlanner.discover(table, 1, null, equal(KEY), COLUMNS));
        }
    }

    @Test
    void testAliasUsesScanColumnAndDoesNotRenameOriginalPredicate() {
        FileStoreTable table = table();
        discover(table, List.of(index(7, "btree")));
        // An alias that happens to match the partition column must still bind to the actual data column.
        ColumnRefOperator alias = new ColumnRefOperator(101, IntegerType.INT, "part", true);
        ScalarOperator predicate = equal(alias);
        var request = PaimonGlobalIndexPlanner.discover(table, 1, null, predicate, COLUMNS).request();
        assertEquals(Set.of(7), request.getRequiredFieldIds());
        assertEquals(List.of("key"), request.getIndexedColumns());
        assertEquals("key", predicateJson(request).getAsJsonArray("c")
                .get(0).getAsJsonObject().get("n").getAsString());
        assertEquals("part", ((ColumnRefOperator) predicate.getChild(0)).getName());
        assertEquals("part", alias.getName());
    }

    @Test
    void testSelfJoinColumnRequiresItsOwnScanBinding() {
        FileStoreTable table = table();
        ColumnRefOperator otherScan = new ColumnRefOperator(201, IntegerType.INT, "key", true);
        assertNull(PaimonGlobalIndexPlanner.discover(table, 1, null, equal(otherScan), COLUMNS));
        assertNull(PaimonGlobalIndexPlanner.discover(table, 1, null, or(equal(KEY), equal(otherScan)), COLUMNS));
        assertNoDiscovery(table);
        discover(table, List.of(index(7, "btree")));
        assertNotNull(PaimonGlobalIndexPlanner.discover(table, 1, null, equal(otherScan), Map.of(201, "key")));
    }

    @Test
    void testRenameUsesCurrentSchemaNameAndStableFieldId() {
        FileStoreTable table = table("renamed", 7);
        assertNull(PaimonGlobalIndexPlanner.discover(table, 1, null, equal(KEY), COLUMNS));
        assertNoDiscovery(table);
        discover(table, List.of(index(7, "btree")));
        var request = PaimonGlobalIndexPlanner.discover(table, 1, null, equal(KEY), Map.of(101, "renamed")).request();
        assertEquals(Set.of(7), request.getRequiredFieldIds());
        assertEquals(List.of("renamed"), request.getIndexedColumns());
    }

    @Test
    void testRecreatedColumnCannotUseOldFieldIndex() {
        FileStoreTable table = table("key", 11);
        discover(table, List.of(index(7, "btree")));
        assertNull(PaimonGlobalIndexPlanner.discover(table, 1, null, equal(KEY), COLUMNS));
    }

    @Test
    void testPartitionFilterAppliesBeforeProviderSelection() {
        var first = BinaryRow.singleColumn(5);
        var other = BinaryRow.singleColumn(6);
        var table = table();
        discover(table, List.of(partitionIndex("btree", first), partitionIndex("bitmap", other), index(9, "btree")));
        for (var partition : List.of(equal(PART),
                new BinaryPredicateOperator(BinaryType.GT, ConstantOperator.createInt(6), PART),
                or(equal(PART), new IsNullPredicateOperator(false, PART)),
                new InPredicateOperator(true, PART, ConstantOperator.createInt(6), ConstantOperator.createInt(7)))) {
            var selection = PaimonGlobalIndexPlanner.discover(table, 1, null,
                    Utils.compoundAnd(equal(KEY), partition), COLUMNS);
            assertEquals(Set.of(7), selection.request().getRequiredFieldIds());
            assertTrue(selection.partitionFilter().test(first));
            assertFalse(selection.partitionFilter().test(other));
            assertEquals(2, selection.entries().size());
        }
        var both = new InPredicateOperator(false, PART, ConstantOperator.createInt(5), ConstantOperator.createInt(6));
        assertNull(PaimonGlobalIndexPlanner.discover(table, 1, null, Utils.compoundAnd(both, equal(KEY)), COLUMNS));
        var usable = PaimonGlobalIndexPlanner.discover(table, 1, null,
                Utils.compoundAnd(both, equal(KEY), new IsNullPredicateOperator(false, TEXT)), COLUMNS);
        assertEquals(Set.of(9), usable.request().getRequiredFieldIds());
    }

    @Test
    void testUnconvertiblePartitionConjunctKeepsBTree() {
        var table = table();
        discover(table, List.of(index(7, "btree")));
        for (var residual : List.of(equal(new CallOperator("abs", IntegerType.INT, List.of(PART))),
                new LargeInPredicateOperator("1,2", List.of(1, 2), 2, false, IntegerType.INT, List.of(PART)),
                or(equal(PART), equal(KEY)))) {
            var selected = PaimonGlobalIndexPlanner.discover(table, 1, null, Utils.compoundAnd(equal(KEY), residual), COLUMNS);
            assertNull(selected.partitionFilter());
            assertEquals(Set.of(7), selected.request().getRequiredFieldIds());
        }
    }

    @Test
    void testUnsupportedPartitionTypeDoesNotDisableIndependentIntFilter() {
        for (var type : List.of(DataTypes.CHAR(8), new LocalZonedTimestampType(3))) {
            var table = table();
            var schema = new TableSchema(3, List.of(DataTypes.FIELD(7, "key", DataTypes.INT()),
                    DataTypes.FIELD(8, "part", DataTypes.INT()), DataTypes.FIELD(9, "other", type)),
                    20, List.of("part", "other"), List.of(), Map.of("data-evolution.enabled", "true"), "");
            when(table.schema()).thenReturn(schema);
            var match = intAndNull(5);
            discover(table, List.of(partitionIndex("btree", match), partitionIndex("bitmap", intAndNull(6))));
            // This would exclude both partitions if IS NOT NULL were pushed on the unsupported column.
            var other = new ColumnRefOperator(103, type instanceof LocalZonedTimestampType
                    ? DateType.DATETIME : VarcharType.VARCHAR, "other", true);
            var predicate = Utils.compoundAnd(equal(KEY), equal(PART), new IsNullPredicateOperator(true, other));
            var selected = PaimonGlobalIndexPlanner.discover(table, 1, null, predicate,
                    Map.of(101, "key", 102, "part", 103, "other"));
            assertEquals(List.of(match), selected.entries().stream().map(IndexManifestEntry::partition).toList());
        }
    }

    private static BinaryRow intAndNull(int value) {
        var row = new BinaryRow(2);
        var writer = new BinaryRowWriter(row);
        writer.writeInt(0, value);
        writer.setNullAt(1);
        writer.complete();
        return row;
    }

    @Test
    void testDateAndStringUsePartitionRowPositions() {
        var day = LocalDate.of(2026, 12, 1);
        var date = new ColumnRefOperator(102, DateType.DATE, "alias", true);
        var table = table();
        var schema = new TableSchema(3, List.of(DataTypes.FIELD(7, "key", DataTypes.INT()),
                DataTypes.FIELD(8, "dt", DataTypes.DATE()), DataTypes.FIELD(9, "region", DataTypes.STRING())),
                20, List.of("region", "dt"), List.of(), Map.of("data-evolution.enabled", "true"), "");
        when(table.schema()).thenReturn(schema);
        var match = regionDay("us-east", day);
        discover(table, List.of(partitionIndex("btree", match),
                partitionIndex("bitmap", regionDay("eu-west", day)),
                partitionIndex("bitmap", regionDay("us-east", day.minusDays(1)))));
        var dateFilter = new BinaryPredicateOperator(BinaryType.EQ, date, ConstantOperator.createDate(day.atStartOfDay()));
        for (var prefix : List.of(new LikePredicateOperator(TEXT, ConstantOperator.createVarchar("us%")),
                new CallOperator("starts_with", BooleanType.BOOLEAN, List.of(TEXT, ConstantOperator.createVarchar("us"))))) {
            var selected = PaimonGlobalIndexPlanner.discover(table, 1, null,
                    Utils.compoundAnd(equal(KEY), dateFilter, prefix), Map.of(101, "key", 102, "dt", 103, "region"));
            assertEquals(List.of(match), selected.entries().stream().map(IndexManifestEntry::partition).toList());
            assertEquals("alias", date.getName());
        }
    }

    private static BinaryRow regionDay(String region, LocalDate day) {
        var row = new BinaryRow(2);
        var writer = new BinaryRowWriter(row);
        writer.writeString(0, BinaryString.fromString(region));
        writer.writeInt(1, (int) day.toEpochDay());
        writer.complete();
        return row;
    }

    @Test
    void testResidualOrderPreservesBTreeWhenAnnIsUnavailable() {
        var table = table();
        var schema = new TableSchema(3, List.of(DataTypes.FIELD(7, "key", DataTypes.INT()),
                DataTypes.FIELD(8, "part", DataTypes.INT()), DataTypes.FIELD(9, "text", DataTypes.STRING()),
                DataTypes.FIELD(11, "vec", DataTypes.ARRAY(DataTypes.FLOAT().notNull()).notNull())),
                20, List.of("part"), List.of(),
                Map.of("data-evolution.enabled", "true", "row-tracking.enabled", "true"), "");
        when(table.schema()).thenReturn(schema);
        discover(table, List.of(index(7, "btree"), partitionIndex("bitmap", BinaryRow.singleColumn(6)),
                index(11, "lumina")));
        var vector = new PaimonVectorSearchQuery("vec", VectorIndexParams.MetricsType.L2_DISTANCE, List.of(1.0f), 10);
        for (var residual : List.of(new LikePredicateOperator(TEXT, ConstantOperator.createVarchar("a_")),
                equal(new CallOperator("abs", IntegerType.INT, List.of(PART))))) {
            for (var predicate : List.of(Utils.compoundAnd(residual, equal(PART), equal(KEY)),
                    Utils.compoundAnd(equal(PART), equal(KEY), residual))) {
                var selection = PaimonGlobalIndexPlanner.discover(table, 1, vector, predicate, COLUMNS);
                assertFalse(selection.request().isAnn());
                assertTrue(selection.partitionFilter().test(BinaryRow.singleColumn(5)));
                assertFalse(selection.partitionFilter().test(BinaryRow.singleColumn(6)));
            }
        }
    }

    @Test
    void testOversizedScalarPredicateDoesNotRetryUnprunedDiscovery() {
        var table = table();
        discover(table, List.of(index(9, "btree")));
        var low = new BinaryPredicateOperator(BinaryType.GE, TEXT, ConstantOperator.createVarchar("a".repeat(34000)));
        var high = new BinaryPredicateOperator(BinaryType.LE, TEXT, ConstantOperator.createVarchar("b".repeat(34000)));
        var error = assertThrows(IllegalArgumentException.class, () -> PaimonGlobalIndexPlanner.discover(
                table, 1, null, Utils.compoundAnd(equal(PART), low, high), COLUMNS));
        assertTrue(error.getMessage().contains("predicate JSON is too large"));
        verify(table.store().newIndexFileHandler()).scan(any(Snapshot.class),
                org.mockito.ArgumentMatchers.<Filter<IndexManifestEntry>>any());
    }
}
