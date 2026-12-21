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

package com.starrocks.connector.share.iceberg;

import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionSpecParser;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests for IcebergPartitionUtils.getAllPartitionFields() to ensure deterministic ordering
 * of partition fields across multiple invocations.
 *
 * This is critical because both FE and JNI readers must agree on the order of partition fields
 * when reading partition values from metadata tables. See GitHub issue #87101.
 */
public class IcebergPartitionUtilsTest {
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "dt_string", Types.StringType.get()),  // String for bucket
            Types.NestedField.optional(3, "ts", Types.TimestampType.withZone()));  // Timestamp for year/month/day

    private static Table table;

    @BeforeAll
    public static void setupTable() {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", new HashMap<>());
        catalog.createNamespace(Namespace.of("db"));

        // Create a table with partition specs that have different specIds.
        // We create multiple specs to test that the ordering is by specId.
        Map<String, String> properties = new HashMap<>();
        properties.put("format-version", "2");
        properties.put("write.format.default", "parquet");

        // Create initial spec with id=0 (default spec)
        PartitionSpec defaultSpec = PartitionSpec.builderFor(SCHEMA).identity("id").build();

        table = catalog.createTable(
                TableIdentifier.of("db", "test_table"),
                SCHEMA,
                defaultSpec,
                properties);
    }

    @Test
    public void testGetAllPartitionFieldsDeterministicOrdering() {
        // Call getAllPartitionFields multiple times and verify the order is consistent.
        // This test verifies the fix for GitHub issue #87101.
        List<PartitionField> firstCall = IcebergPartitionUtils.getAllPartitionFields(table);
        List<PartitionField> secondCall = IcebergPartitionUtils.getAllPartitionFields(table);
        List<PartitionField> thirdCall = IcebergPartitionUtils.getAllPartitionFields(table);

        // All calls should return the same order
        assertEquals(firstCall.size(), secondCall.size(), "Partition fields count should be consistent");
        assertEquals(secondCall.size(), thirdCall.size(), "Partition fields count should be consistent");

        for (int i = 0; i < firstCall.size(); i++) {
            assertEquals(firstCall.get(i).fieldId(), secondCall.get(i).fieldId(),
                    "Partition field order should be deterministic across calls");
            assertEquals(secondCall.get(i).fieldId(), thirdCall.get(i).fieldId(),
                    "Partition field order should be deterministic across calls");
        }
    }

    @Test
    public void testPartitionFieldOrderingBySpecIdEnsuresDeterministicOrdering() {
        PartitionSpec spec0 = PartitionSpecParser.fromJson(SCHEMA,
                "{\"spec-id\":0,\"fields\":[{\"source-id\":2,\"field-id\":1000,"
                        + "\"name\":\"dt_string\",\"transform\":\"identity\"}]}");

        PartitionSpec spec1 = PartitionSpecParser.fromJson(SCHEMA,
                "{\"spec-id\":1,\"fields\":[{\"source-id\":3,\"field-id\":1001,"
                        + "\"name\":\"ts_year\",\"transform\":\"year\"}]}");

        PartitionSpec spec2 = PartitionSpecParser.fromJson(SCHEMA,
                "{\"spec-id\":2,\"fields\":[{\"source-id\":3,\"field-id\":1002,"
                        + "\"name\":\"ts_month\",\"transform\":\"month\"}]}");

        Map<Integer, PartitionSpec> unorderedSpecs = new LinkedHashMap<>();
        unorderedSpecs.put(2, spec2);
        unorderedSpecs.put(0, spec0);
        unorderedSpecs.put(1, spec1);

        Table unorderedTable = createMockTableWithSpecs(SCHEMA, unorderedSpecs);

        assertEquals(List.of(1000, 1001, 1002),
                extractFieldIds(IcebergPartitionUtils.getAllPartitionFields(unorderedTable)));

        Map<Integer, PartitionSpec> orderedSpecs = new LinkedHashMap<>();
        orderedSpecs.put(0, spec0);
        orderedSpecs.put(1, spec1);
        orderedSpecs.put(2, spec2);

        Table orderedTable = createMockTableWithSpecs(SCHEMA, orderedSpecs);

        assertEquals(List.of(1000, 1001, 1002),
                extractFieldIds(IcebergPartitionUtils.getAllPartitionFields(orderedTable)));
    }

    /**
     * Extracts field IDs from a list of partition fields.
     */
    private static List<Integer> extractFieldIds(List<PartitionField> fields) {
        List<Integer> ids = new ArrayList<>();
        for (PartitionField field : fields) {
            ids.add(field.fieldId());
        }
        return ids;
    }

    /**
     * Creates a mock Table using Java dynamic proxy.
     * Uses a LinkedHashMap for specs to preserve non-sorted insertion order (2, 0, 1).
     */
    private static Table createMockTableWithSpecs(Schema schema, Map<Integer, PartitionSpec> specs) {
        return (Table) Proxy.newProxyInstance(Table.class.getClassLoader(), new Class<?>[] {Table.class},
                (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "schema":
                            return schema;
                        case "specs":
                            return specs;
                        case "name":
                            return "test_table";
                        case "toString":
                            return "test_table[name=test_table]";
                        case "hashCode":
                            return System.identityHashCode(proxy);
                        case "equals":
                            return proxy == args[0];
                        default:
                            throw new UnsupportedOperationException("Method " + method.getName() + " not supported");
                    }
                });
    }

    @Test
    public void testFilterDuplicatesRemovesDuplicateFieldIds() {
        // Test that filterDuplicates removes duplicate field IDs correctly.
        // If the same spec is evolved, the same partition field ID may appear multiple times,
        // and we should only keep the first occurrence.

        List<PartitionField> input = new ArrayList<>();

        // Get partition fields from the table's default spec
        PartitionSpec spec = table.specs().get(0);
        PartitionField field1 = spec.fields().get(0);

        // Add field1 twice to simulate duplicate
        input.add(field1);
        input.add(field1);

        List<PartitionField> result = IcebergPartitionUtils.filterDuplicates(input);

        // Should have only 1 field after deduplication
        assertEquals(1, result.size(), "Should deduplicate partition fields by fieldId");

        Set<Integer> resultFieldIds = new HashSet<>();
        for (PartitionField field : result) {
            assertTrue(resultFieldIds.add(field.fieldId()), "Should not have duplicate fieldIds");
        }
    }

    @Test
    public void testGetAllPartitionFieldsEmptyForNonPartitionedTable() {
        // Create a table without partition fields
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test_empty", new HashMap<>());
        catalog.createNamespace(Namespace.of("db_empty"));

        Table nonPartitionedTable = catalog.createTable(
                TableIdentifier.of("db_empty", "non_partitioned"),
                SCHEMA);

        List<PartitionField> partitionFields = IcebergPartitionUtils.getAllPartitionFields(nonPartitionedTable);
        assertTrue(partitionFields.isEmpty(), "Non-partitioned table should have empty partition fields list");
    }
}