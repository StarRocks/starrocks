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
import org.lance.namespace.RestNamespace;
import org.lance.namespace.model.DescribeTableRequest;
import org.lance.namespace.model.DescribeTableResponse;
import org.lance.namespace.model.ListNamespacesRequest;
import org.lance.namespace.model.ListTablesRequest;

import java.net.URI;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;

/** Read-only namespace operations. Only the REST client receives the service authorization header. */
public final class LanceRestNamespace {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final int PAGE_SIZE = 1000;
    private static final int MAX_PAGES = 10000;

    private LanceRestNamespace() {
    }

    public static String listNamespaces(String connection, String parent, String remaining) throws Exception {
        List<String> id = parseId(parent);
        Map<String, List<String>> children = new HashMap<>();
        for (String child : list(connection, id, true, Integer.parseInt(remaining))) {
            List<String> path = new ArrayList<>(id);
            path.add(child);
            children.put(child, path);
        }
        return JSON.writeValueAsString(children);
    }

    public static String listTables(String connection, String namespace) throws Exception {
        return JSON.writeValueAsString(list(connection, parseId(namespace), false, Integer.MAX_VALUE));
    }

    private static Set<String> list(String connection, List<String> id, boolean namespaces, int remaining) throws Exception {
        try (RestNamespace client = new RestNamespace()) {
            initialize(client, connection);
            Set<String> names = new TreeSet<>();
            Set<String> tokens = new HashSet<>();
            String token = null;
            do {
                Set<String> page;
                if (namespaces) {
                    var response = client.listNamespaces(new ListNamespacesRequest().id(id).pageToken(token).limit(PAGE_SIZE));
                    token = response.getPageToken();
                    page = response.getNamespaces();
                } else {
                    var response = client.listTables(new ListTablesRequest().id(id).pageToken(token)
                            .limit(PAGE_SIZE).includeDeclared(false));
                    token = response.getPageToken();
                    page = response.getTables();
                }
                if (page != null) {
                    for (String name : page) {
                        validateComponent(name);
                        names.add(name);
                        if (names.size() > remaining) {
                            throw new IllegalStateException("Lance namespace count exceeds lance.namespace.max_count");
                        }
                    }
                }
                if (token == null || token.isEmpty()) {
                    return names;
                }
                if (!tokens.add(token) || tokens.size() >= MAX_PAGES) {
                    throw new IllegalStateException("Invalid or excessive Lance Namespace pagination");
                }
            } while (true);
        }
    }

    public static String describeTable(String connection, String namespace, String table,
                                       String warehouse, String storage) throws Exception {
        List<String> id = new ArrayList<>(parseId(namespace));
        validateComponent(table);
        id.add(table);
        DescribeTableResponse response;
        try (RestNamespace client = new RestNamespace()) {
            initialize(client, connection);
            response = client.describeTable(new DescribeTableRequest().id(id).vendCredentials(false)
                    .loadDetailedMetadata(false).checkDeclared(true));
        }
        // A manifest managed by the service cannot be resolved safely by the ordinary native reader.
        if (Boolean.TRUE.equals(response.getManagedVersioning()) || Boolean.TRUE.equals(response.getIsOnlyDeclared())
                || response.getStorageOptions() != null && !response.getStorageOptions().isEmpty()
                || response.getLocation() == null) {
            throw new UnsupportedOperationException();
        }
        String location = checkedLocation(warehouse, response.getLocation());
        return LanceDirectoryNamespace.readDataset(location, storage, response.getVersion());
    }

    private static void initialize(RestNamespace client, String connection) throws Exception {
        Map<String, String> options = JSON.readValue(connection, new TypeReference<Map<String, String>>() {});
        // JSON metadata requests allocate no Arrow buffers.
        client.initialize(options, null);
    }

    private static List<String> parseId(String namespace) throws Exception {
        List<String> id = JSON.readValue(namespace, new TypeReference<List<String>>() {});
        id.forEach(LanceRestNamespace::validateComponent);
        return id;
    }

    private static void validateComponent(String component) {
        if (component == null || component.isBlank() || component.contains("$") || component.contains("/")
                || component.contains("\\") || component.equals(".") || component.equals("..")
                || component.chars().anyMatch(Character::isISOControl)) {
            throw new IllegalArgumentException("Invalid Lance Namespace component");
        }
    }

    // Never let a service response redirect catalog-scoped storage access to another warehouse.
    static String checkedLocation(String warehouse, String location) throws Exception {
        URI root = URI.create(warehouse);
        URI target = URI.create(location);
        if (target.getRawQuery() != null || target.getRawFragment() != null
                || target.getPath() == null || !target.getPath().startsWith("/")) {
            throw new UnsupportedOperationException();
        }
        if (root.getScheme() == null || "file".equals(root.getScheme())) {
            if (target.getScheme() != null && !"file".equals(target.getScheme())
                    || target.getRawAuthority() != null) {
                throw new UnsupportedOperationException();
            }
            Path directory = Path.of(root.getPath()).toRealPath();
            Path dataset = Path.of(target.getPath()).toRealPath();
            if (dataset.equals(directory) || !dataset.startsWith(directory)) {
                throw new UnsupportedOperationException();
            }
            return dataset.toUri().toASCIIString();
        }
        String prefix = root.getPath().endsWith("/") ? root.getPath() : root.getPath() + "/";
        if (!root.getScheme().equals(target.getScheme()) || !Objects.equals(root.getRawAuthority(), target.getRawAuthority())
                || !target.getPath().startsWith(prefix) || target.getPath().length() <= prefix.length()
                || target.getPath().contains("\\") || target.getPath().contains("%")
                || !Path.of(target.getPath()).normalize().startsWith(Path.of(prefix))) {
            throw new UnsupportedOperationException();
        }
        return location;
    }
}
