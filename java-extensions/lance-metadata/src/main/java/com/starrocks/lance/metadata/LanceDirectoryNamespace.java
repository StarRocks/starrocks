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

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.lance.Dataset;
import org.lance.ReadOptions;
import org.lance.Ref;
import org.lance.index.Index;
import org.lance.namespace.DirectoryNamespace;
import org.lance.namespace.model.DescribeTableRequest;
import org.lance.namespace.model.DescribeTableResponse;
import org.lance.namespace.model.ListTablesRequest;
import org.lance.namespace.model.ListTablesResponse;
import org.lance.schema.LanceField;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/** FE-only SDK adapter. Only strings cross the isolated class loader boundary. */
public final class LanceDirectoryNamespace {
    private static final ObjectMapper JSON = new ObjectMapper();

    private LanceDirectoryNamespace() {
    }

    public static String listTables(String warehouse, String options) throws Exception {
        try (DirectoryNamespace namespace = open(warehouse, options)) {
            Set<String> names = new TreeSet<>();
            Set<String> tokens = new HashSet<>();
            String token = null;
            do {
                ListTablesResponse response = namespace.listTables(
                        new ListTablesRequest().id(List.of()).pageToken(token).limit(1000));
                names.addAll(response.getTables());
                token = response.getPageToken();
                if (token != null && !token.isEmpty() && !tokens.add(token)) {
                    throw new IllegalStateException("Lance directory listing repeated a page token");
                }
            } while (token != null && !token.isEmpty());
            return JSON.writeValueAsString(names);
        }
    }

    public static String describeTable(String warehouse, String options, String table) throws Exception {
        return describeTable(warehouse, options, table, null, null);
    }

    public static String describeTable(String warehouse, String options, String table, String version, String tag)
            throws Exception {
        return describeSnapshot(warehouse, options, table, version, tag == null ? null : Ref.ofTag(tag));
    }

    public static String describeBranch(String warehouse, String options, String table, String branch, String version)
            throws Exception {
        Ref ref = version == null ? Ref.ofBranch(branch) : Ref.ofBranch(branch, Long.parseLong(version));
        return describeSnapshot(warehouse, options, table, null, ref);
    }

    private static String describeSnapshot(String warehouse, String options, String table, String version, Ref ref)
            throws Exception {
        try (DirectoryNamespace namespace = open(warehouse, options)) {
            DescribeTableResponse response = namespace.describeTable(
                    new DescribeTableRequest().id(List.of(table)));
            if (response.getLocation() == null) {
                throw new IllegalStateException("Lance directory returned incomplete table metadata");
            }
            // Do not return credentials or SDK-specific objects to the FE class loader.
            Map<String, String> storage = JSON.readValue(options, new TypeReference<Map<String, String>>() {});
            ReadOptions.Builder read = new ReadOptions.Builder().setStorageOptions(storage);
            if (version != null) {
                read.setVersion(Long.parseLong(version));
            }
            try (Dataset dataset = Dataset.open().uri(response.getLocation()).readOptions(read.build()).build();
                    Dataset checkedOut = ref == null ? null : dataset.checkout(ref)) {
                // Namespace JSON types omit details such as decimal precision. Read the persisted schema instead.
                // getLanceSchema does not allocate Arrow C Data buffers in the FE.
                Dataset selected = checkedOut == null ? dataset : checkedOut;
                // Branches can have the same version number. Keep the SDK-resolved URI with its version.
                String uri = checkedOut == null ? response.getLocation() : selected.uri();
                return JSON.writeValueAsString(Map.of("location", uri, "version", selected.version(),
                        "schema", JSON.readTree(selected.getLanceSchema().asArrowSchema().toJson())));
            }
        }
    }

    static String readDataset(String location, String options, Long version) throws Exception {
        Map<String, String> storage = JSON.readValue(options, new TypeReference<Map<String, String>>() {});
        ReadOptions.Builder read = new ReadOptions.Builder().setStorageOptions(storage);
        if (version != null) {
            if (version <= 0) {
                throw new IllegalArgumentException("Invalid Lance dataset version");
            }
            read.setVersion(version);
        }
        try (Dataset dataset = Dataset.open().uri(location).readOptions(read.build()).build()) {
            // Read the persisted schema because Namespace JSON can omit decimal precision.
            // Return neither credentials nor SDK-specific objects to the FE class loader.
            return JSON.writeValueAsString(Map.of("location", location, "version", dataset.version(), "schema",
                    JSON.readTree(dataset.getLanceSchema().asArrowSchema().toJson())));
        }
    }

    // Keep index IO off the normal schema lookup path. Do not export the SDK details blob or file URIs.
    public static String listIndexes(String uri, String options, String version) throws Exception {
        long snapshot = Long.parseLong(version);
        if (snapshot <= 0) {
            throw new IllegalArgumentException("Index discovery requires a positive Lance version");
        }
        Map<String, String> storage = JSON.readValue(options, new TypeReference<Map<String, String>>() {});
        ReadOptions read = new ReadOptions.Builder().setStorageOptions(storage).setVersion(snapshot).build();
        try (Dataset dataset = Dataset.open().uri(uri).readOptions(read).build()) {
            Map<Integer, String> names = new HashMap<>();
            collectFields(dataset.getLanceSchema().fields(), "", names);
            List<Map<String, Object>> indexes = new ArrayList<>();
            for (var index : dataset.describeIndices()) {
                if ("__lance_frag_reuse".equals(index.getName()) || "__lance_mem_wal".equals(index.getName())) {
                    continue;
                }
                List<String> columns = index.getFieldIds().stream()
                        .map(id -> names.getOrDefault(id, "<field_id:" + id + ">")).toList();
                List<Map<String, Object>> segments = new ArrayList<>();
                for (Index segment : index.getSegments()) {
                    List<Long> ids = segment.fragments().orElse(List.of()).stream().map(Integer::toUnsignedLong).toList();
                    segments.add(Map.of("uuid", segment.uuid().toString(), "fragmentIds", ids));
                }
                String details = index.getDetailsJson();
                String metric = details == null || details.isBlank() ? "" :
                        JSON.readTree(details).path("metric_type").asText("").toUpperCase(Locale.ROOT);
                String type = index.getIndexType() == null ? "UNKNOWN" : index.getIndexType().toUpperCase(Locale.ROOT);
                indexes.add(Map.of("name", index.getName(), "columns", columns, "type", type,
                        "metric", metric, "segments", segments));
            }
            indexes.sort(Comparator.comparing(index -> (String) index.get("name")));
            return JSON.writeValueAsString(indexes);
        }
    }

    private static void collectFields(List<LanceField> fields, String prefix, Map<Integer, String> names) {
        for (LanceField field : fields) {
            String path = prefix + field.getName();
            names.put(field.getId(), path);
            collectFields(field.getChildren(), path + ".", names);
        }
    }

    private static DirectoryNamespace open(String warehouse, String options) throws Exception {
        Map<String, String> properties = new HashMap<>();
        properties.put("root", warehouse);
        // Discover existing datasets without creating or updating a namespace manifest.
        properties.put("manifest_enabled", "false");
        properties.put("dir_listing_enabled", "true");
        Map<String, String> storage = JSON.readValue(options, new TypeReference<Map<String, String>>() {});
        storage.forEach((key, value) -> properties.put("storage." + key, value));
        DirectoryNamespace namespace = new DirectoryNamespace();
        try {
            // Listing and describing schemas use JSON, not Arrow data buffers.
            namespace.initialize(properties, null);
            return namespace;
        } catch (Exception | LinkageError e) {
            namespace.close();
            throw e;
        }
    }
}
