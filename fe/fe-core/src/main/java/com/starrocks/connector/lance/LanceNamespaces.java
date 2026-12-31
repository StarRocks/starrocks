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

import com.google.common.base.Suppliers;
import com.google.common.net.PercentEscaper;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.credential.CloudConfiguration;
import com.starrocks.sql.analyzer.FeNameFormat;
import org.apache.hadoop.conf.Configuration;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Supplier;

/** A query-local namespace tree. All access is serialized by LanceMetadata. */
final class LanceNamespaces {
    private static final PercentEscaper ESCAPER = new PercentEscaper("-._~", false);

    record Namespace(String database, String location, int depth) {
    }

    private final Namespace root;
    private final LanceCatalog catalog;
    private final Supplier<Configuration> hadoopConf;
    private final int maxDepth;
    private final int maxCount;
    private final Map<Namespace, Optional<Map<String, Namespace>>> children = new HashMap<>();
    private final Set<Namespace> counted = new HashSet<>();
    private int count;

    LanceNamespaces(String rootDatabase, String rootLocation, Map<String, String> properties,
                    LanceCatalog catalog, CloudConfiguration cloud) {
        this.root = new Namespace(rootDatabase, rootLocation, 0);
        this.catalog = catalog;
        this.hadoopConf = Suppliers.memoize(() -> LanceStorageOptions.buildHadoopConfiguration(rootLocation, cloud));
        maxDepth = limit(properties, "lance.namespace.max_depth", 32, 128);
        maxCount = limit(properties, "lance.namespace.max_count", 10000, 100000);
    }

    private static int limit(Map<String, String> properties, String key, int defaultValue, int maximum) {
        if (!properties.containsKey(key)) {
            return defaultValue;
        }
        try {
            int value = Integer.parseInt(properties.get(key));
            if (value >= 1 && value <= maximum) {
                return value;
            }
        } catch (NumberFormatException ignored) {
            // Report the allowed range without repeating the input.
        }
        throw new StarRocksConnectorException("Property %s must be an integer between 1 and %s", key, maximum);
    }

    List<String> listDatabases() {
        List<String> names = new ArrayList<>();
        ArrayDeque<Namespace> pending = new ArrayDeque<>();
        pending.add(root);
        while (!pending.isEmpty()) {
            Namespace current = pending.removeFirst();
            var listing = getChildren(current);
            if (current == root || listing.isPresent()) {
                names.add(current.database());
                pending.addAll(listing.orElse(Map.of()).values());
            }
        }
        return names;
    }

    Namespace resolve(String database) {
        if (root.database().equalsIgnoreCase(database)) {
            return root;
        }
        // Only follow canonical keys returned by the catalog. Never decode a SQL identifier into a path.
        Namespace current = root;
        for (String component : database.split("\\$", -1)) {
            if (component.isEmpty()) {
                return null;
            }
            current = getChildren(current).orElse(Map.of()).get(component);
            if (current == null) {
                return null;
            }
        }
        return getChildren(current).isPresent() ? current : null;
    }

    private Optional<Map<String, Namespace>> getChildren(Namespace parent) {
        Optional<Map<String, Namespace>> cached = children.get(parent);
        if (cached != null) {
            return cached;
        }
        Optional<Map<String, Namespace>> computed = listChildren(parent);
        children.put(parent, computed);
        return computed;
    }

    private Optional<Map<String, Namespace>> listChildren(Namespace parent) {
        Optional<Map<String, String>> listed = catalog.listNamespaces(parent.location(), hadoopConf, maxCount - count);
        if (listed.isEmpty()) {
            // Bare suffixless datasets (directories containing _versions) do not count against namespace limits.
            if (counted.remove(parent)) {
                count--;
            }
            return Optional.empty();
        }
        return Optional.of(indexChildren(parent, listed.get()));
    }

    private Map<String, Namespace> indexChildren(Namespace parent, Map<String, String> entries) {
        Map<String, Namespace> result = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        for (Map.Entry<String, String> entry : entries.entrySet()) {
            if (parent.depth() >= maxDepth) {
                throw new StarRocksConnectorException("Lance namespace depth exceeds lance.namespace.max_depth");
            }
            String component = ESCAPER.escape(entry.getKey());
            String name = parent == root ? component : parent.database() + "$" + component;
            if (name.length() > FeNameFormat.MAX_DB_NAME_LENGTH) {
                throw new StarRocksConnectorException("Lance namespace database name exceeds %s characters",
                        FeNameFormat.MAX_DB_NAME_LENGTH);
            }
            Namespace child = new Namespace(name, entry.getValue(), parent.depth() + 1);
            if (name.equalsIgnoreCase(root.database())) {
                // Distinguish a bare suffixless dataset (e.g. default/_versions) from a real namespace collision.
                if (getChildren(child).isEmpty()) {
                    continue;
                }
                throw new StarRocksConnectorException("Ambiguous Lance namespace: %s", name);
            }
            if (result.putIfAbsent(component, child) != null) {
                throw new StarRocksConnectorException("Ambiguous Lance namespace: %s", name);
            }
        }
        // Failed or incomplete listings must not consume the budget or shadow a later retry.
        counted.addAll(result.values());
        count += result.size();
        return result;
    }
}
