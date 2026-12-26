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
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.lance.Dataset;
import org.lance.Fragment;
import org.lance.WriteParams;
import org.lance.index.IndexParams;
import org.lance.index.IndexType;
import org.lance.index.scalar.ScalarIndexParams;
import org.lance.operation.Append;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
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
                assertEquals(8, index.get("coveredRows").asLong());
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
        assertEquals(json.createArrayNode(), table.get("fragmentIds"));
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

    @Test
    void discoverFragmentIdsAfterAppendAndDeletion() throws Exception {
        String uri = warehouse.resolve("events.lance").toString();
        Schema schema = new Schema(List.of(Field.notNullable("id", new ArrowType.Int(32, true))));
        ObjectMapper json = new ObjectMapper();
        try (RootAllocator allocator = new RootAllocator();
                Dataset empty = Dataset.create(allocator, uri, schema, new WriteParams.Builder().build());
                VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            IntVector ids = (IntVector) batch.getVector("id");
            for (int row = 0; row < 6; row++) {
                ids.set(row, row);
            }
            batch.setRowCount(6);
            var fragments = Fragment.write().datasetUri(uri).allocator(allocator).data(batch)
                    .maxRowsPerFile(2).maxRowsPerGroup(2).execute();
            var append = Append.builder().fragments(fragments).build();
            try (var transaction = empty.newTransactionBuilder().operation(append).build();
                    Dataset appended = transaction.commit()) {
                JsonNode before = json.readTree(LanceDirectoryNamespace.describeTable(warehouse.toString(), "{}", "events"));
                assertEquals(appended.version(), before.get("version").asLong());
                assertEquals(json.readTree("[0,1,2]"), before.get("fragmentIds"));

                // Delete all of the middle fragment and only part of the first.
                appended.delete("id = 0 OR id IN (2, 3)");
                JsonNode after = json.readTree(LanceDirectoryNamespace.describeTable(warehouse.toString(), "{}", "events"));
                assertEquals(appended.version(), after.get("version").asLong());
                assertTrue(after.get("version").asLong() > before.get("version").asLong());
                assertEquals(json.readTree("[0,2]"), after.get("fragmentIds"));
            }
        }
    }
}
