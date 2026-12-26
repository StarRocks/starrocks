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

import com.starrocks.catalog.PaimonTable;
import com.starrocks.common.VectorIndexParams;
import com.starrocks.connector.paimon.PaimonGlobalIndexPlanner.PartitionBucket;
import com.starrocks.connector.paimon.PaimonGlobalIndexPlanner.ScanPolicy;
import com.starrocks.connector.paimon.PaimonGlobalIndexPlanner.Selection;
import com.starrocks.connector.paimon.PaimonGlobalIndexPlanner.TableBinding;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.thrift.TPaimonGlobalIndexRequestKind;
import com.starrocks.type.IntegerType;
import com.starrocks.type.VarcharType;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.globalindex.GlobalIndexResult;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileHandler;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.table.source.ScanMode;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.snapshot.SnapshotReader;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.Filter;
import org.apache.paimon.utils.Range;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class PaimonGlobalIndexMetadataTest {
    private FileStoreTable table;
    private PaimonTable origin;
    private Snapshot snapshot;
    private IndexFileHandler handler;
    private TableSchema schema;
    private PaimonGlobalIndexRequest request;

    private static ConnectContext newMetadataContext() {
        ConnectContext context = new ConnectContext();
        context.setMetadataContext(true);
        return context;
    }

    private TableBinding binding() {
        return new TableBinding("file:/warehouse/orders", 42, schema.id(), schema.timeMillis());
    }

    private PaimonGlobalIndexPlanner.Metadata plan(PaimonVectorSearchQuery query, ScalarOperator predicate,
                                                   Map<Integer, String> names) {
        var plan = PaimonGlobalIndexPlanner.plan(table, 42, query, predicate, names, () -> {}, ScanPolicy.COMPLETE);
        return plan == null ? null : plan.metadata();
    }

    private PaimonGlobalIndexPlanner.Metadata metadata(PaimonGlobalIndexRequest value) {
        binding().validate(origin);
        List<IndexManifestEntry> entries = value.isAnn() && !value.hasScalarPredicate()
                ? handler.scan(snapshot, "lumina")
                : handler.scan(snapshot, unused -> true);
        var selection = new Selection(value, snapshot, table.schemaManager().schema(snapshot.schemaId()), entries, null);
        return PaimonGlobalIndexPlanner.buildPlan(table, binding(), selection, ScanPolicy.COMPLETE).metadata();
    }

    private static TableSchema schema(long id, List<DataField> fields) {
        return new TableSchema(id, fields, 20, List.of(), List.of(),
                Map.of("data-evolution.enabled", "true"), "");
    }

    @BeforeEach
    void setUp() {
        ConnectContext.remove();
        schema = schema(1, List.of(DataTypes.FIELD(7, "k", DataTypes.INT()),
                DataTypes.FIELD(9, "s", DataTypes.STRING())));
        table = mock(FileStoreTable.class, RETURNS_DEEP_STUBS);
        origin = mock(PaimonTable.class);
        when(origin.getNativeTable()).thenReturn(table);
        when(table.schema()).thenReturn(schema);
        when(table.location()).thenReturn(new Path("file:/warehouse/orders"));
        when(table.options()).thenReturn(schema.options());
        when(table.schemaManager().schema(1)).thenReturn(schema);
        when(table.schemaManager().schema(0)).thenReturn(schema(0, schema.fields()));
        snapshot = table.snapshotManager().snapshot(42);
        when(snapshot.schemaId()).thenReturn(1L);
        handler = table.store().newIndexFileHandler();
        when(handler.filePath(any())).thenAnswer(call ->
                new Path("file:/warehouse/orders/index/" + ((IndexManifestEntry) call.getArgument(0)).indexFile().fileName()));
        setData(List.of(new Range(0, 19)));
        request = request(false);
        indexes(List.of(index(7, 0, 19, 100)));
    }

    @AfterEach
    void tearDown() {
        ConnectContext.remove();
    }

    private PaimonGlobalIndexRequest request(boolean twoFields) {
        ScalarOperator predicate = new BinaryPredicateOperator(BinaryType.EQ,
                new ColumnRefOperator(1, IntegerType.INT, "k", true), ConstantOperator.createInt(10));
        if (twoFields) {
            predicate = Utils.compoundAnd(predicate, new IsNullPredicateOperator(false,
                    new ColumnRefOperator(2, VarcharType.VARCHAR, "s", true)));
        }
        return PaimonGlobalIndexRequest.builder()
                .withScalarPredicate(predicate, Map.of(1, schema.idToFieldMap().get(7), 2, schema.idToFieldMap().get(9)))
                .build();
    }

    private static IndexManifestEntry index(int field, long from, long to, long bytes) {
        return index(field, from, to, bytes, "btree", new byte[9]);
    }

    private static IndexManifestEntry index(int field, long from, long to, long bytes, String provider, byte[] metadata) {
        var global = new GlobalIndexMeta(from, to, field, new int[0], metadata);
        var file = new IndexFileMeta(provider, "index-" + field + "-" + from, bytes, to - from + 1, global, null);
        return new IndexManifestEntry(FileKind.ADD, BinaryRow.EMPTY_ROW, 0, file);
    }

    private void indexes(List<IndexManifestEntry> entries) {
        doAnswer(call -> {
            Filter<IndexManifestEntry> filter = call.getArgument(1);
            return entries.stream().filter(filter::test).toList();
        }).when(handler).scan(eq(snapshot), org.mockito.ArgumentMatchers.<Filter<IndexManifestEntry>>any());
    }

    private void splits(List<Split> splits) {
        SnapshotReader reader = table.newSnapshotReader().withSnapshot(snapshot).withMode(ScanMode.ALL);
        when(reader.withPartitionFilter(any(Predicate.class))).thenReturn(reader);
        when(reader.withPartitionFilter(anyList())).thenReturn(reader);
        when(reader.read().splits()).thenReturn(splits);
    }

    private void setData(List<Range> ranges) {
        splits(List.of(dataSplit(BinaryRow.EMPTY_ROW, ranges)));
    }

    private DataSplit dataSplit(BinaryRow partition, List<Range> ranges) {
        List<DataFileMeta> files = new ArrayList<>();
        for (Range range : ranges) {
            DataFileMeta file = mock(DataFileMeta.class);
            when(file.firstRowId()).thenReturn(range.from);
            when(file.schemaId()).thenReturn(schema.id());
            when(file.rowCount()).thenReturn(range.count());
            when(file.writeCols()).thenReturn(null);
            when(file.nonNullRowIdRange()).thenReturn(range);
            files.add(file);
        }
        DataSplit split = mock(DataSplit.class);
        when(split.dataFiles()).thenReturn(files);
        when(split.partition()).thenReturn(partition);
        return split;
    }

    private void annRequest() {
        annRequest(List.of());
    }

    private void annRequest(List<String> partitionKeys) {
        schema = new TableSchema(1, List.of(DataTypes.FIELD(7, "vec", new ArrayType(false, DataTypes.FLOAT().notNull())),
                DataTypes.FIELD(9, "key", DataTypes.INT()), DataTypes.FIELD(10, "part", DataTypes.INT())),
                20, partitionKeys, List.of(), Map.of("data-evolution.enabled", "true", "row-tracking.enabled", "true"), "");
        when(table.schema()).thenReturn(schema);
        when(table.options()).thenReturn(schema.options());
        when(table.schemaManager().schema(1)).thenReturn(schema);
        when(table.schemaManager().schema(0)).thenReturn(schema(0, schema.fields()));
        request = PaimonGlobalIndexRequest.builder()
                .withVector(7, "vec", VectorIndexParams.MetricsType.L2_DISTANCE, List.of(1F, 2F), 3)
                .build();
    }

    private static IndexManifestEntry annIndex(long from, long to, String metric) {
        byte[] metadata = ("""
                {"index.dimension":"2","index.type":"diskann","distance.metric":"%s","encoding.type":"rawf32"}
                """.formatted(metric)).getBytes(StandardCharsets.UTF_8);
        return index(7, from, to, 100, "lumina", metadata);
    }

    private static IndexManifestEntry inPartition(IndexManifestEntry index, BinaryRow partition) {
        return new IndexManifestEntry(index.kind(), partition, index.bucket(), index.indexFile());
    }

    private static ScalarOperator keyPredicate() {
        return new IsNullPredicateOperator(true, new ColumnRefOperator(11, IntegerType.INT, "key", true));
    }

    @Test
    void testAnnRequestRequiresAnIndexOnTheBoundField() {
        annRequest();
        var query = new PaimonVectorSearchQuery("vec", VectorIndexParams.MetricsType.L2_DISTANCE, List.of(1F, 2F), 3);
        when(handler.scan(snapshot, "lumina")).thenReturn(List.of());
        assertNull(plan(query, null, Map.of()));
        when(handler.scan(snapshot, "lumina")).thenReturn(List.of(annIndex(0, 19, "l2")));
        assertEquals(request.toBeThrift(),
                plan(query, null, Map.of()).request().toBeThrift());
    }

    @Test
    void testAnnMetadataUsesPhysicalSegmentBoundaries() {
        annRequest();
        List<IndexManifestEntry> manifests = List.of(annIndex(256, 511, "l2"), annIndex(0, 255, "l2"));
        when(handler.scan(snapshot, "lumina")).thenReturn(manifests);
        setData(List.of(new Range(0, 127), new Range(128, 383), new Range(384, 511)));

        var shards = metadata(request).shards();
        assertEquals(2, shards.size());
        assertEquals(List.of(new Range(0, 255), new Range(256, 511)),
                shards.stream().map(shard -> new Range(shard.from(), shard.to())).toList());
        assertEquals(1, shards.get(1).files().size());
        var file = shards.get(1).files().get(0);
        assertEquals(256, file.getRow_range_from());
        assertEquals("file:/warehouse/orders/index/index-7-256", file.getPath());
    }

    @Test
    void testPartitionRangesCountOnceInPlanningBudget() {
        var bucket = new PartitionBucket(BinaryRow.singleColumn(1), 0);
        List<Range> ranges = new ArrayList<>();
        for (int i = 0; i < PaimonGlobalIndexPlanner.MAX_SHARDS; i++) {
            long id = (1L << 42) + 2L * i;
            ranges.add(new Range(id, id));
        }
        assertEquals(128L + bucket.partition().getSizeInBytes() + 32L * ranges.size(),
                PaimonGlobalIndexPlanner.partitionPlanningBytes(Map.of(bucket, ranges)));
        var other = new PartitionBucket(bucket.partition(), 1);
        assertThrows(IllegalArgumentException.class, () -> PaimonGlobalIndexPlanner.partitionPlanningBytes(
                Map.of(bucket, ranges, other, List.of(new Range(0, 0)))));
    }

    @Test
    void testAnnBudgetCountsRequestOnceAcrossShards() {
        annRequest();
        when(handler.scan(snapshot, "lumina")).thenReturn(List.of(annIndex(0, 9, "l2"), annIndex(10, 19, "l2")));
        var splits = metadata(request).shards();
        long bytes = request.estimatedPlanningBytes(binding());
        for (var split : splits) {
            var file = (split).files().get(0);
            bytes += 128L + 128L + file.getMetadata().length + file.getPath().getBytes(StandardCharsets.UTF_8).length;
        }
        // The planner gets a quarter of the result budget, which is one eighth of the query memory limit.
        ConnectContext context = new ConnectContext();
        context.setThreadLocalInfo();
        context.getSessionVariable().setMaxExecMemByte(bytes * 32);
        assertEquals(2, metadata(request).shards().size());
        context.getSessionVariable().setMaxExecMemByte((bytes - 1) * 32);
        rejects("shard payload exceeds");
    }

    @Test
    void testFilteredAnnKeepsVectorShardsWithDifferentBTreeBoundaries() {
        annRequest();
        var query = new PaimonVectorSearchQuery("vec", VectorIndexParams.MetricsType.L2_DISTANCE, List.of(1F, 2F), 3);
        setData(List.of(new Range(0, 511)));
        var vectorIndexes = List.of(annIndex(0, 255, "l2"), annIndex(256, 511, "l2"));
        var btreeIndexes = List.of(index(9, 0, 127, 50), index(9, 128, 383, 60), index(9, 384, 511, 70));
        when(handler.scan(snapshot, "lumina")).thenReturn(vectorIndexes);
        indexes(Stream.concat(vectorIndexes.stream(), btreeIndexes.stream()).toList());
        var predicate = keyPredicate();
        clearInvocations(handler);
        var completed = plan(query, predicate, Map.of(11, "key"));
        request = completed.request();
        assertNotNull(request);
        assertTrue(request.isAnn() && request.hasScalarPredicate());
        assertEquals(1, predicate.getColumnRefs().size());
        verify(handler, times(1)).scan(eq(snapshot), org.mockito.ArgumentMatchers.<Filter<IndexManifestEntry>>any());
        var shards = completed.shards();
        assertEquals(2, shards.size());
        assertEquals(List.of(0L, 256L), shards.stream().map(PaimonGlobalIndexPlanner.Shard::from).toList());
        assertEquals(List.of(0L, 0L, 128L), shards.get(0).files().stream()
                .map(file -> file.getRow_range_from()).toList());
        assertEquals(List.of(256L, 128L, 384L), shards.get(1).files().stream()
                .map(file -> file.getRow_range_from()).toList());
        assertEquals(230, shards.get(1).bytes());

        indexes(Stream.concat(vectorIndexes.stream(), Stream.of(btreeIndexes.get(0), btreeIndexes.get(2))).toList());
        rejects("does not cover its vector shard");
        indexes(Stream.concat(vectorIndexes.stream(),
                Stream.of(index(9, 0, 128, 50), btreeIndexes.get(1), btreeIndexes.get(2))).toList());
        rejects("overlapping BTree ranges");
    }

    @Test
    void testFilteredAnnPartitionAndCombinedSelection() {
        annRequest(List.of("part"));
        var first = BinaryRow.singleColumn(1);
        var second = BinaryRow.singleColumn(2);
        splits(List.of(dataSplit(first, List.of(new Range(0, 255))), dataSplit(second, List.of(new Range(256, 511)))));
        var vectorIndexes = List.of(inPartition(annIndex(0, 255, "l2"), first),
                inPartition(annIndex(256, 511, "l2"), second));
        when(handler.scan(snapshot, "lumina")).thenReturn(vectorIndexes);
        var scalar = inPartition(index(9, 256, 511, 50), second);
        indexes(Stream.concat(vectorIndexes.stream(), Stream.of(scalar)).toList());

        var query = new PaimonVectorSearchQuery("vec", VectorIndexParams.MetricsType.L2_DISTANCE, List.of(1F, 2F), 3);
        var part = new ColumnRefOperator(12, IntegerType.INT, "alias", true);
        var partitionFilter = new BinaryPredicateOperator(BinaryType.EQ, part, ConstantOperator.createInt(2));
        var names = Map.of(11, "key", 12, "part");
        var partitionOnly = plan(query, partitionFilter, names);
        assertNotNull(partitionOnly);
        assertFalse(partitionOnly.request().hasScalarPredicate());
        assertEquals("alias", part.getName());
        assertEquals(1, partitionOnly.shards().size());
        assertEquals(256L, partitionOnly.shards().get(0).from());
        assertEquals(1, partitionOnly.shards().get(0).files().size());

        var shards = plan(query, Utils.compoundAnd(partitionFilter, keyPredicate()), names).shards();
        assertEquals(1, shards.size());
        var shard = shards.get(0);
        assertEquals(256L, shard.from());
        assertEquals(2, shard.files().size());

        assertNotNull(plan(query, null, Map.of()));
        splits(List.of(dataSplit(second, List.of(new Range(257, 511)))));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> plan(query, partitionFilter, names))
                .getMessage().contains("does not match complete ANN shards"));
        var noPartition = new BinaryPredicateOperator(BinaryType.EQ, part, ConstantOperator.createInt(3));
        assertNull(plan(query, noPartition, names));
    }

    @Test
    void testPartitionFilteredAnnIgnoresUnindexedUnqueriedPartition() throws Exception {
        annRequest(List.of("part"));
        var part1 = BinaryRow.singleColumn(1);
        var part2 = BinaryRow.singleColumn(2);
        // Partition 1 has no Lumina index; Partition 2 has complete Lumina + BTree coverage.
        splits(List.of(dataSplit(part1, List.of(new Range(0, 255))), dataSplit(part2, List.of(new Range(256, 511)))));
        var vector2 = inPartition(annIndex(256, 511, "l2"), part2);
        var btree2 = inPartition(index(9, 256, 511, 50), part2);
        when(handler.scan(snapshot, "lumina")).thenReturn(List.of(vector2));
        indexes(List.of(vector2, btree2));

        var query = new PaimonVectorSearchQuery("vec", VectorIndexParams.MetricsType.L2_DISTANCE, List.of(1F, 2F), 3);
        var part = new ColumnRefOperator(12, IntegerType.INT, "part", true);
        var names = Map.of(11, "key", 12, "part");
        var filterPart2 = new BinaryPredicateOperator(BinaryType.EQ, part, ConstantOperator.createInt(2));
        var filterPart1 = new BinaryPredicateOperator(BinaryType.EQ, part, ConstantOperator.createInt(1));

        // The completed plan can be resolved repeatedly without further discovery.
        SnapshotReader reader = table.newSnapshotReader().withSnapshot(snapshot).withMode(ScanMode.ALL);
        clearInvocations(reader);
        var completedPart2 = plan(query, filterPart2, names);
        var shardsPart2 = completedPart2.shards();
        assertThrows(UnsupportedOperationException.class, () -> shardsPart2.clear());
        String originalPath = shardsPart2.get(0).files().get(0).getPath();
        shardsPart2.get(0).files().get(0).setPath("mutated");
        assertEquals(originalPath, completedPart2.shards().get(0).files().get(0).getPath());
        assertEquals(1, shardsPart2.size());
        assertEquals(256L, shardsPart2.get(0).from());
        assertEquals(511L, shardsPart2.get(0).to());

        try (var scope = newMetadataContext().bindScope()) {
            ConnectContext child = ConnectContext.get();
            try (var ignored = child.bindMetadataRequest("plan", completedPart2)) {
                clearInvocations(handler, reader);
                assertSame(completedPart2, child.requireMetadataRequest("plan", PaimonGlobalIndexPlanner.Metadata.class));
                assertEquals(shardsPart2, child.requireMetadataRequest("plan",
                        PaimonGlobalIndexPlanner.Metadata.class).shards());
                verify(handler, never()).scan(eq(snapshot), org.mockito.ArgumentMatchers.<Filter<IndexManifestEntry>>any());
                verify(handler, never()).scan(snapshot, "lumina");
                verify(reader, never()).read();
            }
        }

        // WHERE part = 2 AND key IS NOT NULL succeeds with Lumina + BTree on Partition 2 only.
        clearInvocations(reader);
        var combinedShards = plan(query, Utils.compoundAnd(filterPart2, keyPredicate()), names).shards();
        assertEquals(1, combinedShards.size());
        assertEquals(2, combinedShards.get(0).files().size());

        verify(reader, times(1)).read();

        // Discovery skips a partition without a Lumina index.
        assertNull(plan(query, filterPart1, names));

        // An unfiltered query still needs full coverage of Partition 1.
        assertTrue(assertThrows(IllegalArgumentException.class, () -> plan(query, null, Map.of()))
                .getMessage().contains("do not exactly cover"));
    }

    @Test
    void testPartitionFilteredAnnIgnoresUnqueriedDeletionVectorsAndUnindexedRows() {
        annRequest(List.of("part"));
        var part1 = BinaryRow.singleColumn(1);
        var part2 = BinaryRow.singleColumn(2);
        var query = new PaimonVectorSearchQuery("vec", VectorIndexParams.MetricsType.L2_DISTANCE, List.of(1F, 2F), 3);
        var part = new ColumnRefOperator(12, IntegerType.INT, "part", true);
        var names = Map.of(11, "key", 12, "part");
        var filterPart2 = new BinaryPredicateOperator(BinaryType.EQ, part, ConstantOperator.createInt(2));
        var filterPart1 = new BinaryPredicateOperator(BinaryType.EQ, part, ConstantOperator.createInt(1));

        // Subcase 1: Partition 1 has deletion vectors while Partition 2 is clean and fully indexed.
        DataSplit dvSplit = dataSplit(part1, List.of(new Range(0, 255)));
        when(dvSplit.deletionFiles()).thenReturn(Optional.of(List.of(mock(DeletionFile.class))));
        splits(List.of(dvSplit, dataSplit(part2, List.of(new Range(256, 511)))));
        var vector1 = inPartition(annIndex(0, 255, "l2"), part1);
        var vector2 = inPartition(annIndex(256, 511, "l2"), part2);
        indexes(List.of(vector1, vector2));

        var reqPart2 = plan(query, filterPart2, names);
        assertNotNull(reqPart2);
        var shards = reqPart2.shards();
        assertEquals(1, shards.size());
        assertEquals(256L, shards.get(0).from());
        assertThrows(IllegalArgumentException.class,
                () -> plan(query, filterPart1, names));

        // Subcase 2: Partition 1 has unindexed appended rows [128, 255] beyond its Lumina shard [0, 127].
        splits(List.of(dataSplit(part1, List.of(new Range(0, 127), new Range(128, 255))),
                dataSplit(part2, List.of(new Range(256, 511)))));
        indexes(
                List.of(inPartition(annIndex(0, 127, "l2"), part1), vector2));

        var reqPart2Appended = plan(query, filterPart2, names);
        assertNotNull(reqPart2Appended);
        assertEquals(1, reqPart2Appended.shards().size());

        assertTrue(assertThrows(IllegalArgumentException.class, () -> plan(query, filterPart1, names))
                .getMessage().contains("do not exactly cover"));
    }

    @Test
    void testFilteredAnnDoesNotDiscardAnUnsupportedResidualAndDegradesInSingleScan() {
        annRequest();
        var query = new PaimonVectorSearchQuery("vec", VectorIndexParams.MetricsType.L2_DISTANCE, List.of(1F, 2F), 3);
        var vectorIndex = annIndex(0, 19, "l2");
        var btreeIndex = index(9, 0, 19, 50);
        when(handler.scan(snapshot, "lumina")).thenReturn(List.of(vectorIndex));
        indexes(List.of(vectorIndex, btreeIndex));
        var key = new ColumnRefOperator(11, IntegerType.INT, "key", true);
        var notIn = new InPredicateOperator(true,
                List.of(key, ConstantOperator.createInt(1), ConstantOperator.createInt(2)));
        clearInvocations(handler);
        var degraded = plan(query,
                Utils.compoundAnd(keyPredicate(), notIn), Map.of(11, "key")).request();
        assertNotNull(degraded);
        assertFalse(degraded.isAnn());
        assertEquals(TPaimonGlobalIndexRequestKind.SCALAR, degraded.getKind());
        assertEquals(Set.of(9), degraded.getRequiredFieldIds());
        verify(handler, times(1)).scan(eq(snapshot), org.mockito.ArgumentMatchers.<Filter<IndexManifestEntry>>any());
        verify(handler, never()).scan(snapshot, "lumina");

        assertThrows(IllegalArgumentException.class, () -> PaimonGlobalIndexPlanner.plan(table, 42, query,
                Utils.compoundAnd(keyPredicate(), notIn), Map.of(11, "key"), () -> {}, ScanPolicy.ANN_ONLY));

        // Missing Lumina index on a vector query with a BTree filter degrades to scalar BTree in a single scan.
        indexes(List.of(btreeIndex));
        clearInvocations(handler);
        var missingLuminaDegraded = plan(query, keyPredicate(), Map.of(11, "key")).request();
        assertNotNull(missingLuminaDegraded);
        assertFalse(missingLuminaDegraded.isAnn());
        assertEquals(TPaimonGlobalIndexRequestKind.SCALAR, missingLuminaDegraded.getKind());
        verify(handler, times(1)).scan(eq(snapshot), org.mockito.ArgumentMatchers.<Filter<IndexManifestEntry>>any());
        verify(handler, never()).scan(snapshot, "lumina");

        assertThrows(IllegalArgumentException.class, () -> PaimonGlobalIndexPlanner.plan(table, 42, query,
                keyPredicate(), Map.of(11, "key"), () -> {}, ScanPolicy.ANN_ONLY));

        // When no BTree index exists for the filter column, neither filtered ANN nor scalar BTree is planned.
        indexes(List.of(vectorIndex));
        assertNull(plan(query, keyPredicate(), Map.of(11, "key")));
    }

    @Test
    void testHybridCombinesCommonScalarDomainWithGapsOnce() {
        var selection = new Selection(request(true), snapshot, schema,
                List.of(index(7, 0, 17, 100), index(9, 2, 15, 50)), null);
        var plan = PaimonGlobalIndexPlanner.buildPlan(table, binding(), selection, ScanPolicy.AUTO);
        assertEquals(1, plan.metadata().shards().size());
        assertEquals(2, plan.metadata().shards().get(0).from());
        assertEquals(15, plan.metadata().shards().get(0).to());
        var coverage = plan.coverage();
        assertTrue(coverage.hybrid());
        assertEquals(List.of(new Range(0, 1), new Range(16, 19)), coverage.uncovered());
        // Include a hit outside the visible snapshot and hits already in the gap.
        assertEquals(List.of(new Range(0, 1), new Range(14, 19)),
                coverage.hybridRanges(GlobalIndexResult.fromRange(new Range(14, 24))));
        assertThrows(IllegalArgumentException.class,
                () -> PaimonGlobalIndexPlanner.buildPlan(table, binding(), selection, ScanPolicy.COMPLETE));
    }

    @Test
    void testHybridBudgetAndAmbiguousVisibility() {
        var visible = List.of(new Range(0, 19));
        var coverage = PaimonIndexCoverage.of(42, true, false, visible, List.of(new Range(0, 8)));
        assertTrue(coverage.useOrdinaryScan());
        assertThrows(IllegalArgumentException.class, () -> PaimonIndexCoverage.checkRangeBudget(Long.MAX_VALUE));
        assertThrows(IllegalArgumentException.class, () -> PaimonIndexCoverage.of(42, true, true,
                List.of(new Range(0, 10), new Range(10, 19)), visible));
    }

    @Test
    void testAnnCoverageIsBoundToWholePhysicalSegments() {
        annRequest();
        var query = new PaimonVectorSearchQuery("vec", VectorIndexParams.MetricsType.L2_DISTANCE, List.of(1F, 2F), 3);
        when(handler.scan(snapshot, "lumina")).thenReturn(List.of(annIndex(0, 9, "l2")));
        assertThrows(IllegalArgumentException.class, () -> plan(query, null, Map.of()));
        for (var policy : List.of(ScanPolicy.AUTO, ScanPolicy.ANN_ONLY)) {
            var planned = PaimonGlobalIndexPlanner.plan(table, 42, query, null, Map.of(), () -> {}, policy);
            assertTrue(planned.metadata().request().isAnn());
            assertEquals(List.of(new Range(10, 19)), planned.coverage().uncovered());
            assertEquals(policy == ScanPolicy.AUTO, planned.coverage().hybrid());
            assertEquals(policy == ScanPolicy.ANN_ONLY, planned.coverage().indexedOnly());
        }
        setData(List.of(new Range(0, 3), new Range(5, 19)));
        assertThrows(IllegalArgumentException.class, () -> PaimonGlobalIndexPlanner.plan(
                table, 42, query, null, Map.of(), () -> {}, ScanPolicy.ANN_ONLY));
    }

    @Test
    void testPartialPrefilterExcludesEntireSecondSegmentBeforeTopK() {
        annRequest();
        var query = new PaimonVectorSearchQuery("vec", VectorIndexParams.MetricsType.L2_DISTANCE, List.of(1F, 2F), 3);
        indexes(List.of(annIndex(0, 9, "l2"), annIndex(10, 19, "l2"), index(9, 0, 14, 50)));
        assertThrows(IllegalArgumentException.class, () -> plan(query, keyPredicate(), Map.of(11, "key")));
        for (var policy : List.of(ScanPolicy.AUTO, ScanPolicy.ANN_ONLY)) {
            var planned = PaimonGlobalIndexPlanner.plan(table, 42, query, keyPredicate(),
                    Map.of(11, "key"), () -> {}, policy);
            assertEquals(1, planned.metadata().shards().size());
            assertEquals(2, planned.metadata().shards().get(0).files().size());
            assertEquals(List.of(new Range(0, 9)), planned.coverage().covered());
            assertEquals(List.of(new Range(10, 19)), planned.coverage().uncovered());
        }
    }

    @Test
    void testZeroCoverageIsNotEmptyDataOrMissingProvider() {
        annRequest(List.of("part"));
        var query = new PaimonVectorSearchQuery("vec", VectorIndexParams.MetricsType.L2_DISTANCE, List.of(1F, 2F), 3);
        var filter = new BinaryPredicateOperator(BinaryType.EQ, PART, ConstantOperator.createInt(2));
        splits(List.of(dataSplit(BinaryRow.singleColumn(2), List.of(new Range(10, 19)))));
        when(handler.scan(snapshot, "lumina")).thenReturn(List.of(inPartition(annIndex(0, 9, "l2"),
                BinaryRow.singleColumn(1))));
        var zero = PaimonGlobalIndexPlanner.plan(table, 42, query, filter,
                PARTITION_COLUMNS, () -> {}, ScanPolicy.ANN_ONLY);
        assertNull(zero.metadata());
        assertEquals("zero", zero.coverage().state());
        assertEquals(10, zero.coverage().uncoveredRows());
        assertFalse(zero.coverage().useOrdinaryScan());
        splits(List.of());
        var empty = PaimonGlobalIndexPlanner.plan(table, 42, query, filter,
                PARTITION_COLUMNS, () -> {}, ScanPolicy.ANN_ONLY);
        assertEquals("empty", empty.coverage().state());
        when(handler.scan(snapshot, "lumina")).thenReturn(List.of());
        assertThrows(IllegalArgumentException.class, () -> PaimonGlobalIndexPlanner.plan(
                table, 42, query, filter, PARTITION_COLUMNS, () -> {}, ScanPolicy.ANN_ONLY));
    }

    private static final Map<Integer, String> PARTITION_COLUMNS = Map.of(11, "key", 12, "part");
    private static final ColumnRefOperator PART = new ColumnRefOperator(12, IntegerType.INT, "part", true);

    private static ScalarOperator partitionedKey(int partition) {
        return Utils.compoundAnd(keyPredicate(),
                new BinaryPredicateOperator(BinaryType.EQ, PART, ConstantOperator.createInt(partition)));
    }

    @Test
    void testMissingLuminaKeepsScopedBTreeAfterPolicyCheck() {
        annRequest(List.of("part"));
        var first = BinaryRow.singleColumn(1);
        var second = BinaryRow.singleColumn(2);
        var other = dataSplit(first, List.of(new Range(0, 9)));
        when(other.dataFiles().get(0).firstRowId()).thenReturn(null);
        // Return both splits even when the reader is given a filter. Only the selected one has stable row IDs.
        splits(List.of(other, dataSplit(second, List.of(new Range(10, 19), new Range(30, 39)))));
        indexes(List.of(inPartition(annIndex(0, 9, "l2"), first),
                inPartition(index(9, 0, 9, 10, "bitmap", new byte[9]), first),
                inPartition(index(9, 10, 39, 50), second)));
        var query = new PaimonVectorSearchQuery("vec", VectorIndexParams.MetricsType.L2_DISTANCE, List.of(1F, 2F), 3);
        SnapshotReader reader = table.newSnapshotReader().withSnapshot(snapshot).withMode(ScanMode.ALL);
        clearInvocations(reader, handler);
        assertThrows(IllegalStateException.class, () -> PaimonGlobalIndexPlanner.plan(
                table, 42, query, partitionedKey(2), PARTITION_COLUMNS, () -> {
                    throw new IllegalStateException("denied");
                }, ScanPolicy.COMPLETE));
        verify(reader, never()).read();
        clearInvocations(handler);
        var completed = plan(query, partitionedKey(2), PARTITION_COLUMNS);
        assertFalse(completed.request().isAnn());
        var shard = completed.shards().get(0);
        assertEquals(1, completed.shards().size());
        assertEquals(10, shard.from());
        assertEquals(39, shard.to());
        assertEquals(1, shard.files().size());
        verify(handler).scan(eq(snapshot), org.mockito.ArgumentMatchers.<Filter<IndexManifestEntry>>any());
        verify(reader).withPartitionFilter(any(Predicate.class));
        verify(reader).read();
    }

    @Test
    void testPartialBTreeCoverageCannotBorrowRowIdsFromAnotherPartition() {
        annRequest(List.of("part"));
        var first = BinaryRow.singleColumn(1);
        var second = BinaryRow.singleColumn(2);
        splits(List.of(dataSplit(first, List.of(new Range(0, 9), new Range(20, 29))),
                dataSplit(second, List.of(new Range(10, 19)))));
        var both = Utils.compoundAnd(keyPredicate(), new InPredicateOperator(false, PART,
                ConstantOperator.createInt(1), ConstantOperator.createInt(2)));
        for (int end : List.of(9, 29)) {
            indexes(List.of(inPartition(index(9, 0, end, 10), first)));
            assertTrue(assertThrows(IllegalArgumentException.class, () -> plan(null, both, PARTITION_COLUMNS))
                    .getMessage().contains("completely cover"));
        }
        assertNull(plan(null, partitionedKey(2), PARTITION_COLUMNS));
        indexes(List.of(inPartition(index(9, 0, 9, 10), first), inPartition(index(9, 20, 29, 10), first),
                inPartition(index(9, 10, 19, 10), second)));
        assertEquals(3, plan(null, both, PARTITION_COLUMNS).shards().size());
    }

    @Test
    void testEmptyAnnSelectionDoesNotAttemptOrphanBTree() {
        annRequest(List.of("part"));
        var part = BinaryRow.singleColumn(1);
        splits(List.of());
        indexes(List.of(inPartition(annIndex(0, 9, "l2"), part), inPartition(index(9, 0, 9, 10), part)));
        var query = new PaimonVectorSearchQuery("vec", VectorIndexParams.MetricsType.L2_DISTANCE, List.of(1F, 2F), 3);
        SnapshotReader reader = table.newSnapshotReader().withSnapshot(snapshot).withMode(ScanMode.ALL);
        clearInvocations(reader);
        var rejected = new IllegalStateException("policy denied");
        assertSame(rejected, assertThrows(IllegalStateException.class, () ->
                PaimonGlobalIndexPlanner.plan(table, 42, query, partitionedKey(1), PARTITION_COLUMNS, () -> {
                    throw rejected;
                }, ScanPolicy.COMPLETE)));
        verify(reader, never()).read();

        Runnable prepare = mock(Runnable.class);
        assertNull(PaimonGlobalIndexPlanner.plan(table, 42, query, partitionedKey(1), PARTITION_COLUMNS,
                prepare, ScanPolicy.COMPLETE));
        verify(prepare).run();
        verify(reader).read();
        assertTrue(assertThrows(IllegalArgumentException.class, () -> plan(null, partitionedKey(1), PARTITION_COLUMNS))
                .getMessage().contains("completely cover"));
    }

    @Test
    void testHistoricalPartitionSchemaAndMissingScalarField() {
        annRequest(List.of("part"));
        var first = BinaryRow.singleColumn(1);
        var second = BinaryRow.singleColumn(2);
        when(snapshot.schemaId()).thenReturn(0L);
        splits(List.of(dataSplit(first, List.of(new Range(0, 9))), dataSplit(second, List.of(new Range(10, 19)))));
        indexes(List.of(inPartition(index(9, 0, 9, 10), first), inPartition(index(9, 10, 19, 10), second),
                inPartition(annIndex(0, 9, "l2"), first)));
        var query = new PaimonVectorSearchQuery("vec", VectorIndexParams.MetricsType.L2_DISTANCE, List.of(1F, 2F), 3);
        // Snapshot 0 has the same data fields but no partition key. It requires unpruned scalar coverage.
        var all = plan(query, partitionedKey(1), PARTITION_COLUMNS);
        assertFalse(all.request().isAnn());
        assertEquals(2, all.shards().size());
        var historical = new TableSchema(0, schema.fields(), 20, List.of("part"), List.of(), schema.options(), "");
        when(table.schemaManager().schema(0)).thenReturn(historical);
        assertEquals(1, plan(null, partitionedKey(1), PARTITION_COLUMNS).shards().size());
        var noKey = new TableSchema(0, List.of(schema.fields().get(0), schema.fields().get(2)), 20, List.of("part"),
                List.of(), schema.options(), "");
        when(table.schemaManager().schema(0)).thenReturn(noKey);
        assertTrue(assertThrows(IllegalArgumentException.class, () -> plan(query, partitionedKey(1), PARTITION_COLUMNS))
                .getMessage().contains("incompatible scalar schema"));
    }

    @Test
    void testLargeExactAnnPartitionInDoesNotUseScalarTransportBudget() {
        annRequest(List.of("part"));
        var part = BinaryRow.singleColumn(1);
        splits(List.of(dataSplit(part, List.of(new Range(0, 9)))));
        indexes(List.of(inPartition(annIndex(0, 9, "l2"), part), inPartition(index(9, 0, 9, 10), part)));
        var query = new PaimonVectorSearchQuery("vec", VectorIndexParams.MetricsType.L2_DISTANCE, List.of(1F, 2F), 3);
        List<ScalarOperator> args = new ArrayList<>();
        args.add(PART);
        for (int i = 0; i < 3000; i++) {
            args.add(ConstantOperator.createInt(i));
        }
        var partitionIn = new InPredicateOperator(false, args);
        var result = plan(query, partitionIn, PARTITION_COLUMNS);
        assertTrue(result.request().isAnn());
        assertFalse(result.request().hasScalarPredicate());
        assertEquals(1, result.shards().size());

        // An equally large predicate on a BTree field must still respect the BE JSON limit.
        args.set(0, new ColumnRefOperator(11, IntegerType.INT, "key", true));
        var scalarIn = new InPredicateOperator(false, args);
        assertTrue(assertThrows(IllegalArgumentException.class, () -> PaimonGlobalIndexRequest.validateScalarConjunct(
                schema, scalarIn, Map.of(11, schema.nameToFieldMap().get("key")))).getMessage().contains("too large"));
        assertNull(plan(query, scalarIn, PARTITION_COLUMNS));

        var widened = new BinaryPredicateOperator(BinaryType.EQ, PART, ConstantOperator.createBigint(1));
        assertNull(plan(query, widened, PARTITION_COLUMNS));
    }

    @Test
    void testNotInAndLargePartitionListStayOutOfBTreePayload() {
        annRequest(List.of("part"));
        var part = BinaryRow.singleColumn(0);
        var selected = dataSplit(part, List.of(new Range(0, 399)));
        when(selected.bucket()).thenReturn(3);
        splits(List.of(selected));
        List<IndexManifestEntry> entries = new ArrayList<>();
        for (int i = 0; i < 400; i++) {
            entries.add(inPartition(index(9, i, i, 10), part));
        }
        indexes(entries);
        var plain = plan(null, keyPredicate(), PARTITION_COLUMNS);
        entries.add(inPartition(index(9, 400, 409, 10, "bitmap", new byte[9]), BinaryRow.singleColumn(-1)));
        indexes(entries);
        for (int count : List.of(2, 3, 20, 21, 1500)) {
            List<ScalarOperator> args = new ArrayList<>();
            args.add(PART);
            boolean notIn = count != 1500;
            for (int i = 0; i < count; i++) {
                args.add(ConstantOperator.createInt(notIn ? -i - 1 : i));
            }
            var filtered = plan(null, Utils.compoundAnd(keyPredicate(), new InPredicateOperator(notIn, args)),
                    PARTITION_COLUMNS);
            assertEquals(plain.request().toBeThrift(), filtered.request().toBeThrift());
            assertEquals(400, filtered.shards().size());
        }
    }

    @Test
    void testOnlyPhysicalShardCountIsBounded() {
        int count = PaimonGlobalIndexPlanner.MAX_SHARDS + 1;
        List<Range> ranges = new ArrayList<>();
        List<IndexManifestEntry> entries = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            ranges.add(new Range(2L * i, 2L * i));
            entries.add(index(7, 2L * i, 2L * i, 10));
        }
        setData(ranges);
        indexes(List.of(index(7, 0, 2L * count, 10)));
        assertEquals(1, metadata(request).shards().size());
        indexes(entries);
        rejects("shard count");
    }

    @Test
    void testAnnRejectsMissingOrExtraVisibilityAndOverlappingSegments() {
        annRequest();
        setData(List.of(new Range(50, 99)));
        when(handler.scan(snapshot, "lumina")).thenReturn(List.of());
        rejects("no Lumina index");
        when(handler.scan(snapshot, "lumina")).thenReturn(List.of(annIndex(0, 99, "l2")));
        rejects("do not exactly cover");
        when(handler.scan(snapshot, "lumina")).thenReturn(List.of(annIndex(50, 98, "l2")));
        rejects("do not exactly cover");
        when(handler.scan(snapshot, "lumina")).thenReturn(List.of(annIndex(50, 80, "l2"), annIndex(80, 99, "l2")));
        rejects("overlapping");
        when(handler.scan(snapshot, "lumina")).thenReturn(List.of(annIndex(50, 99, "cosine")));
        rejects("metadata does not match");
    }

    private void rejects(String reason) {
        Exception error = assertThrows(IllegalArgumentException.class,
                () -> metadata(request));
        assertTrue(error.getMessage().contains(reason), error.getMessage());
    }

    @Test
    void testMetadataRequestsAreIsolatedAcrossContexts() throws Exception {
        ConnectContext first = new ConnectContext();
        ConnectContext second = new ConnectContext();
        first.setMetadataContext(true);
        second.setMetadataContext(true);
        second.setParentConnectContext(first);
        var other = request(true);
        try (var one = first.bindMetadataRequest("one", request)) {
            assertThrows(IllegalArgumentException.class,
                    () -> second.requireMetadataRequest("one", PaimonGlobalIndexRequest.class));
            try (var two = second.bindMetadataRequest("two", other)) {
                assertSame(other, second.requireMetadataRequest("two", PaimonGlobalIndexRequest.class));
                assertThrows(IllegalArgumentException.class,
                        () -> second.requireMetadataRequest("one", PaimonGlobalIndexRequest.class));
                assertThrows(IllegalStateException.class, () -> second.bindMetadataRequest("three", request));
            }
            assertSame(request, first.requireMetadataRequest("one", PaimonGlobalIndexRequest.class));
        }
    }

    @Test
    void testShardBoundariesFilesAndByteLengths() {
        request = request(true);
        indexes(List.of(index(7, 0, 4, 100), index(7, 5, 14, 200), index(7, 15, 19, 300),
                index(9, 0, 9, 400), index(9, 10, 19, 500), index(11, 0, 19, 999)));
        var metadata = metadata(request);
        assertEquals(binding(), metadata.binding());
        var shards = metadata.shards();
        assertEquals(List.of(new Range(0, 4), new Range(5, 9), new Range(10, 14), new Range(15, 19)),
                shards.stream().map(shard -> new Range(shard.from(), shard.to())).toList());
        var bindings = metadata.request().toBeThrift().getIndexes();
        assertEquals("int", bindings.get("k").getField_type());
        assertEquals("string", bindings.get("s").getField_type());
        assertEquals(List.of(500L, 600L, 700L, 800L), shards.stream().map(PaimonGlobalIndexPlanner.Shard::bytes).toList());
        for (int i = 0; i < shards.size(); i++) {
            var shard = shards.get(i);
            assertEquals(i, shard.id());
            assertEquals(2, shard.files().size());
            assertEquals(List.of(7, 9), shard.files().stream().map(file -> file.getField_id()).toList());
            assertTrue(shard.files().stream().allMatch(file -> file.getMetadata().length == 9
                    && file.getPath().startsWith("file:/warehouse/orders/index/")));
        }
    }

    @Test
    void testCoverageRequiresEveryDataRange() {
        List<Range> merged = PaimonGlobalIndexPlanner.mergeRanges(List.of(
                new Range(10, 12), new Range(0, 4), new Range(5, 9), new Range(20, 21)));
        assertEquals(List.of(new Range(0, 12), new Range(20, 21)), merged);
        assertTrue(PaimonGlobalIndexPlanner.covers(merged, List.of(new Range(2, 8), new Range(20, 20))));
        assertFalse(PaimonGlobalIndexPlanner.covers(merged, List.of(new Range(2, 13))));
        assertFalse(PaimonGlobalIndexPlanner.covers(merged, List.of(new Range(22, 23))));
        assertFalse(PaimonGlobalIndexPlanner.covers(List.of(new Range(1, 19)), List.of(new Range(0, 19))));
        assertEquals(List.of(new Range(0, 4), new Range(5, 12), new Range(20, 21)),
                PaimonGlobalIndexPlanner.mergeRanges(List.of(
                        new Range(5, 9), new Range(0, 4), new Range(8, 12), new Range(20, 21)), false));
        for (List<IndexManifestEntry> entries : List.of(List.of(index(7, 0, 18, 100)),
                List.of(index(7, 0, 9, 100), index(7, 11, 19, 100)))) {
            indexes(entries);
            rejects("completely cover");
        }
        indexes(List.of(index(7, 0, 19, 100)));
        setData(List.of());
        rejects("completely cover");
    }

    @Test
    void testMissingIndexAndMixedProviders() {
        indexes(List.of(index(9, 0, 19, 100)));
        rejects("no BTree index");
        indexes(List.of(index(7, 0, 19, 100), index(7, 0, 19, 100, "bitmap", new byte[9])));
        rejects("mixed providers");
    }

    @Test
    void testInvalidFileMetadata() {
        for (IndexManifestEntry entry : List.of(index(7, 0, 19, 0), index(7, -1, 19, 100),
                index(7, 0, Long.MAX_VALUE, 100), index(7, 0, 19, 100, "btree", new byte[8]),
                index(7, 0, 19, 100, "btree", new byte[65537]))) {
            indexes(List.of(entry));
            rejects("Invalid or oversized");
        }
    }

    @Test
    void testUnsupportedDataSplitAndMissingRowId() {
        splits(List.of(mock(Split.class)));
        rejects("Unsupported Paimon data split");
        DataSplit split = mock(DataSplit.class);
        DataFileMeta file = mock(DataFileMeta.class);
        when(file.firstRowId()).thenReturn(null);
        when(split.dataFiles()).thenReturn(List.of(file));
        splits(List.of(split));
        rejects("no stable row ID");
    }

    @Test
    void testSnapshotAndReadSchemaMustRemainCompatible() {
        when(table.location()).thenReturn(new Path("file:/other"));
        rejects("table, branch or schema changed");
        when(table.location()).thenReturn(new Path(binding().tablePath()));
        when(table.options()).thenReturn(Map.of("branch", "dev"));
        rejects("table, branch or schema changed");
        when(table.options()).thenReturn(schema.options());
        when(table.schema()).thenReturn(schema(2, schema.fields()));
        rejects("table, branch or schema changed");
        when(table.schema()).thenReturn(schema);
        when(table.schemaManager().schema(1)).thenReturn(schema(1, List.of(DataTypes.FIELD(9, "s", DataTypes.STRING()))));
        rejects("incompatible key schema");
    }

    @Test
    void testSchemaHistoryAllowsRenameButRejectsEncodingChanges() {
        when(table.schemaManager().schema(0)).thenReturn(schema(0, List.of(DataTypes.FIELD(7, "old_name", DataTypes.INT()))));
        assertEquals(1, metadata(request).shards().size());
        when(table.schemaManager().schema(0)).thenReturn(schema(0, List.of(DataTypes.FIELD(7, "k", DataTypes.BIGINT()))));
        rejects("incompatible key schema");
        when(table.schemaManager().schema(0)).thenReturn(null);
        assertThrows(IllegalStateException.class, () -> metadata(request));
    }

    @Test
    void testMetadataAndTaskPayloadBudgetsWithNodeLevelRequest() {
        ConnectContext context = new ConnectContext();
        context.setThreadLocalInfo();
        context.getSessionVariable().setMaxExecMemByte(1024);
        rejects("file metadata exceeds");
        // Node-level request is counted once rather than multiplied per shard, while total shard
        // file descriptors remain bounded by the planning payload budget.
        List<IndexManifestEntry> entries = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            entries.add(index(7, i * 5, i * 5 + 4, 100));
        }
        indexes(entries);
        context.getSessionVariable().setMaxExecMemByte(64 * 1024);
        assertEquals(4, metadata(request).shards().size());
        context.getSessionVariable().setMaxExecMemByte(32 * 1024);
        rejects("task payload exceeds");
    }
}
