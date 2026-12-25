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

package com.starrocks.lance.metadata;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.lance.Dataset;
import org.lance.Fragment;
import org.lance.ReadOptions;
import org.lance.Ref;
import org.lance.WriteParams;
import org.lance.index.IndexParams;
import org.lance.index.IndexType;
import org.lance.index.scalar.ScalarIndexParams;
import org.lance.ipc.ScanOptions;
import org.lance.operation.Append;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LanceDirectoryNamespaceTest {
    @Test
    void indexesUsePinnedSnapshotAndExcludeStorageDetails(@TempDir Path root) throws Exception {
        String uri = root.resolve("indexed.lance").toString();
        Schema schema = new Schema(List.of(Field.notNullable("id", new ArrowType.Int(32, true))));
        ObjectMapper json = new ObjectMapper();
        try (RootAllocator allocator = new RootAllocator();
                Dataset empty = Dataset.create(allocator, uri, schema, new WriteParams.Builder().build());
                VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            for (int row = 0; row < 8; row++) {
                ((IntVector) batch.getVector("id")).set(row, row);
            }
            batch.setRowCount(8);
            var fragments = Fragment.write().datasetUri(uri).allocator(allocator).data(batch)
                    .maxRowsPerFile(4).maxRowsPerGroup(4).execute();
            var append = Append.builder().fragments(fragments).build();
            try (var transaction = empty.newTransactionBuilder().operation(append).build();
                    Dataset dataset = transaction.commit()) {
                String before = Long.toString(dataset.version());
                dataset.createIndex(List.of("id"), IndexType.BTREE, Optional.of("by_id"),
                        IndexParams.builder().setScalarIndexParams(ScalarIndexParams.create("btree")).build(), false);
                String current = Long.toString(dataset.version());
                assertEquals("[]", LanceDirectoryNamespace.listIndexes(uri, "{}", before));
                String encoded = LanceDirectoryNamespace.listIndexes(uri, "{}", current);
                assertFalse(encoded.contains(uri));
                JsonNode index = json.readTree(encoded).get(0);
                assertEquals("by_id", index.get("name").asText());
                assertEquals("BTREE", index.get("type").asText());
                assertEquals("id", index.get("columns").get(0).asText());
                assertEquals(json.readTree("[0,1]"), index.at("/segments/0/fragmentIds"));
                assertThrows(Exception.class, () -> LanceDirectoryNamespace.listIndexes(uri, "{}", "0"));
            }
        }
    }

    @TempDir
    Path warehouse;

    @Test
    void discoverSameNamedTablesInRootAndNestedDirectory() throws Exception {
        Path nested = Files.createDirectories(warehouse.resolve("team$one/project%20"));
        Map<Path, String> columns = Map.of(warehouse, "root_id", nested, "project_id");
        try (RootAllocator allocator = new RootAllocator()) {
            for (var entry : columns.entrySet()) {
                Schema schema = new Schema(List.of(Field.nullable(entry.getValue(), ArrowType.Utf8.INSTANCE)));
                try (Dataset ignored = Dataset.create(allocator, entry.getKey().resolve("events.lance").toString(),
                        schema, new WriteParams.Builder().build())) {
                    // Each directory has its own events table with a distinct schema.
                }
            }
        }

        ObjectMapper json = new ObjectMapper();
        for (var entry : columns.entrySet()) {
            Path directory = entry.getKey();
            String root = directory.toUri().toASCIIString();
            assertEquals("[\"events\"]", LanceDirectoryNamespace.listTables(root, "{}"));
            JsonNode table = json.readTree(LanceDirectoryNamespace.describeTable(root, "{}", "events"));
            assertEquals(directory.resolve("events.lance"), Path.of(URI.create(table.get("location").asText())));
            assertEquals(entry.getValue(), table.at("/schema/fields/0/name").asText());
            assertFalse(Files.exists(directory.resolve("__manifest")));
        }
    }

    @Test
    void readNumericAndTaggedSchemasAfterDroppingAColumn() throws Exception {
        Field id = new Field("id", FieldType.notNullable(new ArrowType.Int(64, true)), null);
        Field old = new Field("old_name", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        String root = warehouse.toString();
        try (RootAllocator allocator = new RootAllocator();
                Dataset dataset = Dataset.create(allocator, warehouse.resolve("events.lance").toString(),
                        new Schema(List.of(id, old)), new WriteParams.Builder().build())) {
            dataset.tags().create("Release", dataset.version());
            dataset.dropColumns(List.of("old_name"));
        }
        ObjectMapper json = new ObjectMapper();
        JsonNode latest = json.readTree(LanceDirectoryNamespace.describeTable(root, "{}", "events"));
        JsonNode first = json.readTree(LanceDirectoryNamespace.describeTable(root, "{}", "events", "1", null));
        JsonNode tagged = json.readTree(LanceDirectoryNamespace.describeTable(root, "{}", "events", null, "Release"));
        assertEquals(2, latest.get("version").asLong());
        assertEquals(1, latest.at("/schema/fields").size());
        assertEquals(1, first.get("version").asLong());
        assertEquals("old_name", first.at("/schema/fields/1/name").asText());
        assertEquals(first, tagged);
        assertThrows(Exception.class, () -> LanceDirectoryNamespace.describeTable(root, "{}", "events", null, "unknown-tag"));
        assertThrows(Exception.class, () -> LanceDirectoryNamespace.describeTable(root, "{}", "events", "99", null));
    }

    @Test
    void tagResolvesToTheTargetDatasetLocation() throws Exception {
        Schema schema = new Schema(List.of(Field.notNullable("id", new ArrowType.Int(32, true)),
                Field.nullable("old_name", ArrowType.Utf8.INSTANCE)));
        String uri = warehouse.resolve("events.lance").toString();
        try (RootAllocator allocator = new RootAllocator();
                Dataset main = Dataset.create(allocator, uri, schema, new WriteParams.Builder().build());
                Dataset branch = main.createBranch("dev", Ref.ofMain(1))) {
            branch.dropColumns(List.of("old_name"));
            main.tags().create("stable", Ref.ofBranch("dev", branch.version()));
            JsonNode result = new ObjectMapper().readTree(
                    LanceDirectoryNamespace.describeTable(warehouse.toString(), "{}", "events", null, "stable"));
            assertEquals(branch.uri(), result.get("location").asText());
            assertEquals(branch.version(), result.get("version").asLong());
            try (Dataset reopened = Dataset.open(result.get("location").asText(),
                    new ReadOptions.Builder().setVersion(result.get("version").asLong()).build())) {
                assertEquals(branch.getLanceSchema().asArrowSchema(), reopened.getLanceSchema().asArrowSchema());
            }
        }
    }

    @Test
    void scannerReturnsLiteralPathAliasesForStructProjections() throws Exception {
        Schema schema = new Schema(List.of(
                new Field("profile", FieldType.notNullable(ArrowType.Struct.INSTANCE), List.of(
                        Field.nullable("city", ArrowType.Utf8.INSTANCE),
                        Field.nullable("house.id", new ArrowType.Int(32, true)),
                        Field.nullable("quote`d", new ArrowType.Int(64, true)),
                        Field.nullable("unused", ArrowType.Utf8.INSTANCE)))));
        List<String> paths = List.of("profile.city", "profile.`house.id`", "profile.`quote``d`");
        String uri = warehouse.resolve("profiles.lance").toString();
        try (RootAllocator allocator = new RootAllocator();
                Dataset dataset = Dataset.create(allocator, uri, schema, new WriteParams.Builder().build());
                VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            StructVector profile = (StructVector) batch.getVector("profile");
            profile.setIndexDefined(0);
            profile.getChild("house.id", IntVector.class).set(0, 42);
            batch.setRowCount(1);
            var fragments = Fragment.write().datasetUri(uri).allocator(allocator).data(batch).execute();
            var append = Append.builder().fragments(fragments).build();
            try (var transaction = dataset.newTransactionBuilder().operation(append).build();
                    Dataset appended = transaction.commit();
                    var scan = appended.newScan(new ScanOptions.Builder().columns(paths).build());
                    var reader = scan.scanBatches()) {
                assertTrue(reader.loadNextBatch());
                VectorSchemaRoot result = reader.getVectorSchemaRoot();
                assertEquals(paths, result.getSchema().getFields().stream().map(Field::getName).toList());
                assertTrue(result.getVector(0).isNull(0));
                assertEquals(42, ((IntVector) result.getVector(1)).get(0));
                assertTrue(result.getVector(2).isNull(0));
            }
        }
    }

    @Test
    void branchHeadAndVersionReopenTheSelectedSchema() throws Exception {
        Schema schema = new Schema(List.of(Field.notNullable("id", new ArrowType.Int(32, true)),
                Field.nullable("main_only", ArrowType.Utf8.INSTANCE), Field.nullable("dev_only", ArrowType.Utf8.INSTANCE)));
        String root = warehouse.toString();
        String uri = warehouse.resolve("events.lance").toString();
        try (RootAllocator allocator = new RootAllocator();
                Dataset main = Dataset.create(allocator, uri, schema, new WriteParams.Builder().build());
                Dataset dev = main.createBranch("dev", Ref.ofMain(1))) {
            main.dropColumns(List.of("dev_only"));
            dev.dropColumns(List.of("main_only"));
            assertEquals(main.version(), dev.version());
            ObjectMapper json = new ObjectMapper();
            JsonNode head = json.readTree(LanceDirectoryNamespace.describeBranch(root, "{}", "events", "dev", null));
            assertEquals(dev.uri(), head.get("location").asText());
            assertEquals(dev.version(), head.get("version").asLong());
            assertEquals("dev_only", head.at("/schema/fields/1/name").asText());
            JsonNode old = json.readTree(LanceDirectoryNamespace.describeBranch(root, "{}", "events", "dev", "1"));
            assertEquals(1, old.get("version").asLong());
            assertEquals(3, old.at("/schema/fields").size());
            try (Dataset reopened = Dataset.open(head.get("location").asText(),
                    new ReadOptions.Builder().setVersion(head.get("version").asLong()).build())) {
                assertEquals(dev.getLanceSchema().asArrowSchema(), reopened.getLanceSchema().asArrowSchema());
            }
        }
        assertThrows(Exception.class, () -> LanceDirectoryNamespace.describeBranch(root, "{}", "events", "dev", "99"));
        assertThrows(Exception.class, () -> LanceDirectoryNamespace.describeBranch(root, "{}", "events", "missing", null));
    }

    @Test
    void discoverDatasetsAndReadSchemaWithoutRegistration() throws Exception {
        Schema schema = new Schema(List.of(
                new Field("ID", FieldType.notNullable(new ArrowType.Int(64, true)), null),
                new Field("label", FieldType.nullable(ArrowType.Utf8.INSTANCE), null),
                new Field("vector", FieldType.nullable(new ArrowType.FixedSizeList(3)), List.of(
                        new Field("item", FieldType.nullable(new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE)), null))),
                new Field("price", FieldType.nullable(new ArrowType.Decimal(20, 2, 128)), null)));
        try (RootAllocator allocator = new RootAllocator();
                Dataset ignored = Dataset.create(allocator, warehouse.resolve("vectors.lance").toString(), schema,
                        new WriteParams.Builder().build())) {
            // Dataset schema is persisted before catalog discovery.
        }
        Files.createDirectory(warehouse.resolve("unrelated"));
        ObjectMapper json = new ObjectMapper();
        assertEquals("[\"vectors\"]", LanceDirectoryNamespace.listTables(warehouse.toString(), "{}"));
        JsonNode table = json.readTree(LanceDirectoryNamespace.describeTable(warehouse.toString(), "{}", "vectors"));
        assertEquals(warehouse.resolve("vectors.lance").toString(), table.get("location").asText());
        assertEquals(1, table.get("version").asLong());
        JsonNode fields = table.get("schema").get("fields");
        assertEquals(4, fields.size());
        assertEquals("ID", fields.get(0).get("name").asText());
        assertFalse(fields.get(0).get("nullable").asBoolean());
        assertTrue(fields.get(1).get("nullable").asBoolean());
        assertEquals("fixedsizelist", fields.get(2).get("type").get("name").asText());
        assertEquals("decimal", fields.get(3).get("type").get("name").asText());
        assertEquals(20, fields.get(3).get("type").get("precision").asInt());
        assertEquals(2, fields.get(3).get("type").get("scale").asInt());
        try (var files = Files.list(warehouse)) {
            assertEquals(List.of("unrelated", "vectors.lance"),
                    files.map(path -> path.getFileName().toString()).sorted().toList());
        }
        assertThrows(Exception.class, () -> LanceDirectoryNamespace.describeTable(warehouse.toString(), "{}", "missing"));
    }
}
