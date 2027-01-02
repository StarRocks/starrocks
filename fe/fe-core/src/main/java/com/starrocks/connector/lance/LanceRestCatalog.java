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

package com.starrocks.connector.lance;

import com.google.gson.Gson;
import com.google.gson.JsonParser;
import com.starrocks.common.profile.Tracers;
import com.starrocks.connector.exception.StarRocksConnectorException;
import org.apache.hadoop.conf.Configuration;

import java.net.URI;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;

/** REST namespace IDs are opaque JSON arrays. Storage access stays scoped to the configured warehouse. */
final class LanceRestCatalog extends LanceCatalog {
    private static final Gson JSON = new Gson();
    private final String connection;
    private final String warehouse;

    LanceRestCatalog(Map<String, String> properties) {
        String endpoint = properties.getOrDefault("lance.rest.uri", "").trim();
        URI uri;
        try {
            uri = URI.create(endpoint);
            if (!("https".equalsIgnoreCase(uri.getScheme()) || "http".equalsIgnoreCase(uri.getScheme()))
                    || uri.getHost() == null || uri.getUserInfo() != null
                    || uri.getRawQuery() != null || uri.getRawFragment() != null) {
                throw new IllegalArgumentException();
            }
        } catch (IllegalArgumentException e) {
            throw new StarRocksConnectorException("lance.rest.uri must be an HTTP(S) base URI without credentials, "
                    + "query parameters or fragments");
        }

        Map<String, String> options = new HashMap<>();
        options.put("uri", endpoint);
        options.put("delimiter", "$");
        String token = properties.get("lance.rest.token");
        if (token != null) {
            if (!"https".equalsIgnoreCase(uri.getScheme()) || token.isEmpty()
                    || !token.chars().allMatch(c -> c > 32 && c < 127)) {
                throw new StarRocksConnectorException("lance.rest.token requires HTTPS and a nonempty bearer token");
            }
            options.put("headers.authorization", "Bearer " + token);
        }
        connection = JSON.toJson(options);
        warehouse = properties.getOrDefault("lance.catalog.warehouse", "").trim();
    }

    static String rootId(Map<String, String> properties) {
        String root = properties.getOrDefault("lance.namespace.root", "");
        if (root.isEmpty()) {
            return "[]";
        }
        List<String> id = List.of(root.split("\\$", -1));
        if (id.stream().anyMatch(String::isBlank)) {
            throw new StarRocksConnectorException("lance.namespace.root must contain nonempty namespace components");
        }
        return JSON.toJson(id);
    }

    @Override
    Optional<Map<String, String>> listNamespaces(String parent, Supplier<Configuration> ignored,
                                                 int remaining, Set<String> pending) {
        try (var timer = Tracers.watchScope(Tracers.Module.EXTERNAL, "Lance.listNamespaces")) {
            String response = invoke(true, "listNamespaces", connection, parent, Integer.toString(remaining));
            Map<String, String> children = new HashMap<>();
            JsonParser.parseString(response).getAsJsonObject().entrySet()
                    .forEach(entry -> children.put(entry.getKey(), entry.getValue().toString()));
            return Optional.of(children);
        }
    }

    @Override
    String listTables(String namespace, String options) {
        try (var timer = Tracers.watchScope(Tracers.Module.EXTERNAL, "Lance.rest.listTables")) {
            return invoke(true, "listTables", connection, namespace);
        }
    }

    @Override
    String describeTable(String namespace, String options, String table) {
        try (var timer = Tracers.watchScope(Tracers.Module.EXTERNAL, "Lance.rest.describeTable")) {
            return invoke(true, "describeTable", connection, namespace, table, warehouse, options);
        }
    }

    @Override
    String describeTable(String namespace, String options, String table, String version, String tag) {
        throw new StarRocksConnectorException("Lance REST catalog does not support FOR VERSION AS OF");
    }

    @Override
    String describeBranch(String namespace, String options, String table, String branch, String version) {
        throw new StarRocksConnectorException("Lance REST catalog does not support FOR VERSION AS OF");
    }
}
