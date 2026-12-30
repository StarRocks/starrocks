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

import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.globalindex.GlobalIndexResult;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.globalindex.ResultEntry;
import org.apache.paimon.globalindex.btree.BTreeGlobalIndexer;
import org.apache.paimon.globalindex.io.GlobalIndexFileWriter;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.lumina.index.LuminaVectorGlobalIndexWriter;
import org.apache.paimon.lumina.index.LuminaVectorIndexOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.StreamTableCommit;
import org.apache.paimon.table.sink.StreamTableWrite;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.InnerTableScan;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.ScanMode;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.Range;
import org.aliyun.lumina.Lumina;

import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.stream.IntStream;

/** Frozen Paimon 2.0.0 ANN fixtures with deliberately different vector and scalar boundaries. */
public final class GenerateAnnGlobalIndexFixture {
    private static final int ROWS = 256;
    private static final List<Range> VECTOR_RANGES = List.of(new Range(0, 255), new Range(256, 511));
    private static final List<Range> SCALAR_RANGES =
            List.of(new Range(0, 127), new Range(128, 383), new Range(384, 511));

    private static float[] vector(int id) {
        return new float[] {id, id % 7, id % 11, 1};
    }

    private static Integer key(int id) {
        if (id % 4 == 0 && (id < 285 || id > 315)) return 1;
        if (id % 7 == 0) return null;
        return 0;
    }

    private static Identifier identifier(String kind) {
        return Identifier.create("paimon_test", "ann_" + kind + "_v1");
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 2 || !Set.of("generate", "verify").contains(args[0])) {
            throw new IllegalArgumentException("Usage: GenerateAnnGlobalIndexFixture generate|verify <warehouse>");
        }
        require("2.0.0".equals(FileStoreTable.class.getPackage().getImplementationVersion()), "Expected Paimon 2.0.0");
        java.nio.file.Path warehouse = java.nio.file.Path.of(args[1]).toAbsolutePath();
        boolean generate = args[0].equals("generate");
        if (generate) {
            Files.createDirectory(warehouse);
            Lumina.loadLibrary();
            require(Lumina.isLibraryLoaded(), "Native Lumina failed to load");
        }
        try (Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(new Path(warehouse.toUri())))) {
            if (generate) catalog.createDatabase("paimon_test", false);
            for (String kind : List.of("bruteforce", "diskann")) {
                if (generate) generate(catalog, kind);
                else verify((FileStoreTable) catalog.getTable(identifier(kind)));
            }
        }
        if (!generate) System.out.println("FIXTURE_MANIFEST\tann_global_index_v1\t2.0.0\t3\t0");
    }

    private static void generate(Catalog catalog, String kind) throws Exception {
        Identifier name = identifier(kind);
        catalog.createTable(name, Schema.newBuilder()
                .column("id", DataTypes.INT().notNull())
                .column("filter_key", DataTypes.INT())
                .column("vec", new ArrayType(false, DataTypes.FLOAT().notNull()))
                .option(CoreOptions.BUCKET.key(), "-1")
                .option("data-evolution.enabled", "true").option("row-tracking.enabled", "true")
                .option("lumina.index.dimension", "4").option("lumina.distance.metric", "l2")
                .option("lumina.index.type", kind).option("lumina.encoding.type", "rawf32")
                .option("lumina.diskann.build.thread_count", "1")
                .option("lumina.diskann.build.neighbor_count", "16")
                .option("lumina.diskann.build.ef_construction", "64").build(), false);
        FileStoreTable table = (FileStoreTable) catalog.getTable(name);
        var io = table.fileIO();
        String user = "ann-sql-fixture";
        for (int segment = 0; segment < 2; segment++) {
            try (StreamTableWrite write = table.newWrite(user); StreamTableCommit commit = table.newCommit(user)) {
                for (int local = 0; local < ROWS; local++) {
                    int id = segment * ROWS + local;
                    write.write(GenericRow.of(id, key(id), new GenericArray(vector(id))));
                }
                commit.commit(segment, write.prepareCommit(false, segment));
            }
        }
        Path indexDir = table.store().pathFactory().indexPath();
        io.mkdirs(indexDir);
        GlobalIndexFileWriter files = new GlobalIndexFileWriter() {
            @Override
            public String newFileName(String prefix) {
                return prefix + "-" + UUID.randomUUID();
            }

            @Override
            public PositionOutputStream newOutputStream(String name) throws IOException {
                return io.newOutputStream(new Path(indexDir, name), false);
            }
        };
        int fieldId = table.rowType().getField("vec").id();
        List<IndexFileMeta> metas = new ArrayList<>();
        for (int segment = 0; segment < 2; segment++) {
            long start = (long) segment * ROWS;
            try (var writer = new LuminaVectorGlobalIndexWriter(files,
                    table.rowType().getField("vec").type(), new LuminaVectorIndexOptions(new Options(table.options())))) {
                for (int local = 0; local < ROWS; local++) writer.write(vector(segment * ROWS + local), local);
                for (ResultEntry entry : writer.finish()) {
                    var meta = new GlobalIndexMeta(start, start + ROWS - 1, fieldId, null, entry.meta());
                    metas.add(new IndexFileMeta("lumina", entry.fileName(), io.getFileSize(new Path(indexDir, entry.fileName())),
                            entry.rowCount(), meta, (String) null));
                }
            }
        }
        var btree = new BTreeGlobalIndexer(table.rowType().getField("filter_key"), new Options());
        int keyField = table.rowType().getField("filter_key").id();
        for (Range range : SCALAR_RANGES) {
            var writer = btree.createWriter(files);
            // The BTree writer requires sorted keys and segment-local row IDs.
            for (Integer value : Arrays.asList(null, 0, 1)) {
                for (int id = (int) range.from; id <= range.to; id++) {
                    if (Objects.equals(key(id), value)) writer.write(value, id - range.from);
                }
            }
            for (ResultEntry entry : writer.finish()) {
                var meta = new GlobalIndexMeta(range.from, range.to, keyField, null, entry.meta());
                metas.add(new IndexFileMeta("btree", entry.fileName(), io.getFileSize(new Path(indexDir, entry.fileName())),
                        entry.rowCount(), meta, (String) null));
            }
        }
        try (StreamTableCommit commit = table.newCommit(user)) {
            commit.commit(2, Collections.singletonList(new CommitMessageImpl(BinaryRow.EMPTY_ROW, 0, 1,
                    DataIncrement.indexIncrement(metas), CompactIncrement.emptyIncrement())));
        }
    }

    private static void verify(FileStoreTable table) throws Exception {
        var snapshot = table.latestSnapshot().orElseThrow();
        require(snapshot.id() == 3 && snapshot.schemaId() == 0 && table.schema().id() == 0,
                "Expected frozen snapshot 3 / schema 0");
        List<Range> data = new ArrayList<>();
        for (var split : table.newSnapshotReader().withSnapshot(snapshot).withMode(ScanMode.ALL).read().splits()) {
            for (var file : ((DataSplit) split).dataFiles()) data.add(file.nonNullRowIdRange());
        }
        requireRanges(data, VECTOR_RANGES);
        int vectorField = table.rowType().getField("vec").id();
        int keyField = table.rowType().getField("filter_key").id();
        var handler = table.store().newIndexFileHandler();
        Map<Integer, List<Range>> ranges = new HashMap<>();
        for (var entry : handler.scan(snapshot, ignored -> true)) {
            var file = entry.indexFile();
            var meta = file.globalIndexMeta();
            require(meta != null && file.fileSize() > 0 && handler.existsIndexFile(entry), "Missing index file");
            require((meta.indexFieldId() == vectorField && file.indexType().equals("lumina"))
                    || (meta.indexFieldId() == keyField && file.indexType().equals("btree")), "Unexpected index");
            ranges.computeIfAbsent(meta.indexFieldId(), ignored -> new ArrayList<>()).add(meta.rowRange());
        }
        require(ranges.keySet().equals(Set.of(vectorField, keyField)), "Missing field index");
        requireRanges(ranges.get(vectorField), VECTOR_RANGES);
        requireRanges(ranges.get(keyField), SCALAR_RANGES);
        var ordinary = table.copyWithoutTimeTravel(Map.of("global-index.enabled", "false",
                CoreOptions.SCAN_SNAPSHOT_ID.key(), "3"));
        var read = ordinary.newReadBuilder();
        require(readRows(read, read.newScan().plan().splits()).equals(IntStream.range(0, 512).boxed().toList()),
                "Frozen rows differ");
        var selected = GlobalIndexResult.fromRanges(List.of(new Range(100, 100), new Range(300, 300)));
        var splits = ((InnerTableScan) read.newScan()).withGlobalIndexResult(selected).plan().splits();
        require(splits.stream().allMatch(IndexedSplit.class::isInstance), "Expected IndexedSplit readback");
        require(readRows(read, splits).equals(List.of(100, 300)), "IndexedSplit rows differ");
        var indexed = table.copyWithoutTimeTravel(Map.of("global-index.enabled", "true",
                CoreOptions.SCAN_SNAPSHOT_ID.key(), "3", CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(), "FULL"));
        var builder = new PredicateBuilder(indexed.rowType());
        var filtered = indexed.newReadBuilder().withFilter(builder.equal(indexed.rowType().getFieldIndex("filter_key"), 1));
        var expected = IntStream.range(0, 512).filter(id -> Integer.valueOf(1).equals(key(id))).boxed().toList();
        require(readRows(filtered, filtered.newScan().plan().splits()).equals(expected), "BTree rows differ");
    }

    private static List<Integer> readRows(ReadBuilder read, List<Split> splits) throws Exception {
        List<Integer> ids = new ArrayList<>();
        try (var reader = read.newRead().createReader(splits)) {
            reader.forEachRemaining(row -> {
                int id = row.getInt(0);
                require(id >= 0 && id < 512 && Objects.equals(row.isNullAt(1) ? null : row.getInt(1), key(id)),
                        "Unexpected scalar row");
                var actual = row.getArray(2);
                require(actual.size() == 4, "Unexpected vector dimension");
                float[] expected = vector(id);
                for (int i = 0; i < 4; i++) require(actual.getFloat(i) == expected[i], "Unexpected vector element");
                ids.add(id);
            });
        }
        ids.sort(Integer::compareTo);
        return ids;
    }

    private static void requireRanges(List<Range> actual, List<Range> expected) {
        actual.sort(Comparator.comparingLong(range -> range.from));
        require(actual.equals(expected), "Unexpected ranges " + actual);
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new IllegalStateException(message);
    }
}
