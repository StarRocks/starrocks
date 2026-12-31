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

import com.google.common.collect.Lists;
import com.google.gson.Gson;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.LanceTable;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.common.tvr.TvrVersionRange;
import com.starrocks.connector.ConnectorMetadata;
import com.starrocks.connector.ConnectorTableVersion;
import com.starrocks.connector.PointerType;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.credential.CloudConfiguration;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.sql.optimizer.statistics.StatisticsCalcUtils;

import java.net.URI;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static com.starrocks.connector.ConnectorTableId.CONNECTOR_ID_GENERATOR;

public class LanceMetadata implements ConnectorMetadata {
    private final String catalogName;
    private final CloudConfiguration cloudConfiguration;
    private final String warehouse;
    private final String rootDatabase;
    private final LanceNamespaces namespaces;
    private final String storageOptions;
    private final LanceCatalog catalog;
    private final LanceSnapshotCache snapshots;
    // This metadata instance belongs to one query, including all aliases in a self-join.
    private final Map<SnapshotKey, LanceTable> discoveredTables = new HashMap<>();
    private final Map<LanceNamespaces.Namespace, Map<String, List<String>>> tableNames = new HashMap<>();
    private final Map<String, Database> databases = new ConcurrentHashMap<>();
    private final Map<String, List<Table>> tables = new ConcurrentHashMap<>();

    static LanceCatalog createCatalog(Map<String, String> properties) {
        return "rest".equalsIgnoreCase(properties.get("lance.catalog.type"))
                ? new LanceRestCatalog(properties) : new LanceDirectoryCatalog();
    }

    public LanceMetadata(String catalogName, Map<String, String> properties) {
        this(catalogName, properties, createCatalog(properties));
    }

    LanceMetadata(String catalogName, Map<String, String> properties, LanceCatalog catalog) {
        this(catalogName, properties, catalog, null);
    }

    LanceMetadata(String catalogName, Map<String, String> properties, LanceCatalog catalog,
                  LanceSnapshotCache snapshots) {
        this.snapshots = snapshots;
        this.catalogName = catalogName;
        String type = properties.getOrDefault("lance.catalog.type", "directory");
        boolean rest = "rest".equalsIgnoreCase(type);
        if (!rest && !"directory".equalsIgnoreCase(type)) {
            throw new StarRocksConnectorException("lance.catalog.type must be directory or rest");
        }
        if (properties.containsKey("database") || properties.keySet().stream().anyMatch(key -> key.startsWith("table."))) {
            throw new StarRocksConnectorException("Use lance.catalog.warehouse and lance.namespace.root_database; "
                    + "table URIs and schemas are discovered from Lance datasets");
        }
        this.warehouse = properties.getOrDefault("lance.catalog.warehouse", "").trim();
        if (warehouse.isEmpty()) {
            throw new StarRocksConnectorException("lance.catalog.warehouse is required");
        }
        try {
            URI uri = URI.create(warehouse);
            if (uri.getRawQuery() != null || uri.getRawFragment() != null || uri.getRawAuthority() == null
                    && uri.getScheme() != null && !"file".equals(uri.getScheme())) {
                throw new IllegalArgumentException();
            }
            if (uri.getScheme() == null && !warehouse.startsWith("/")) {
                throw new IllegalArgumentException();
            }
        } catch (IllegalArgumentException e) {
            throw new StarRocksConnectorException("Invalid Lance warehouse URI; use an absolute path or storage URI "
                    + "without query parameters or fragments");
        }
        this.rootDatabase = properties.getOrDefault("lance.namespace.root_database", "default").trim();
        if (rootDatabase.isEmpty()) {
            throw new StarRocksConnectorException("lance.namespace.root_database must not be empty");
        }
        this.catalog = catalog;
        // Service authentication belongs only on the FE. Never send it to the dataset reader or workers.
        var storage = new HashMap<>(properties);
        storage.remove("lance.rest.token");
        storage.remove("lance.rest.uri");
        this.cloudConfiguration = LanceStorageOptions.buildCloudConfiguration(storage);
        this.storageOptions = new Gson().toJson(LanceStorageOptions.from(warehouse, cloudConfiguration));
        String root = rest ? LanceRestCatalog.rootId(properties) : warehouse;
        this.namespaces = new LanceNamespaces(rootDatabase, root, properties, catalog, cloudConfiguration);
        addDatabase(new Database(CONNECTOR_ID_GENERATOR.getNextId().asLong(), rootDatabase));
    }

    @Override
    public CloudConfiguration getCloudConfiguration() {
        return cloudConfiguration;
    }

    @Override
    public Table.TableType getTableType() {
        return Table.TableType.LANCE;
    }

    @Override
    public synchronized List<String> listDbNames(ConnectContext context) {
        var names = new LinkedHashSet<>(namespaces.listDatabases());
        names.addAll(databases.keySet());
        return List.copyOf(names);
    }

    @Override
    public synchronized List<String> listTableNames(ConnectContext context, String dbName) {
        LanceNamespaces.Namespace namespace = namespaces.resolve(dbName);
        List<String> names = new ArrayList<>();
        if (namespace != null) {
            getTableNameIndex(namespace).values().forEach(names::addAll);
        }
        tables.getOrDefault(dbName, List.of()).forEach(table -> names.add(table.getName()));
        return names.stream().distinct().sorted().collect(Collectors.toList());
    }

    private Map<String, List<String>> getTableNameIndex(LanceNamespaces.Namespace namespace) {
        return tableNames.computeIfAbsent(namespace, key -> {
            Map<String, List<String>> index = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
            JsonParser.parseString(catalog.listTables(key.location(), storageOptions)).getAsJsonArray().forEach(value -> {
                String name = value.getAsString();
                List<String> matches = index.computeIfAbsent(name, ignored -> new ArrayList<>());
                if (!matches.contains(name)) {
                    matches.add(name);
                }
            });
            // Publish only a complete listing; a failed page must not become a cached missing table.
            return index;
        });
    }

    @Override
    public synchronized Database getDb(ConnectContext context, String dbName) {
        Database db = databases.get(dbName);
        if (db != null) {
            return db;
        }
        LanceNamespaces.Namespace namespace = namespaces.resolve(dbName);
        return namespace == null ? null : databases.computeIfAbsent(namespace.database(),
                name -> new Database(CONNECTOR_ID_GENERATOR.getNextId().asLong(), name));
    }

    @Override
    public boolean dbExists(ConnectContext context, String dbName) {
        return getDb(context, dbName) != null;
    }

    @Override
    public boolean tableExists(ConnectContext context, String dbName, String tableName) {
        return listTableNames(context, dbName).stream().anyMatch(tableName::equalsIgnoreCase);
    }

    @Override
    public Table getTable(ConnectContext context, String dbName, String tblName) {
        return getTableAtVersion(context, dbName, tblName, null);
    }

    @Override
    public synchronized Table getTableAtVersion(ConnectContext context, String dbName, String tblName,
                                                 ConnectorTableVersion selector) {
        Table registered = tables.getOrDefault(dbName, List.of()).stream()
                .filter(table -> table.getName().equalsIgnoreCase(tblName)).findFirst().orElse(null);
        if (registered != null) {
            if (selector != null) {
                throw new StarRocksConnectorException("Historical metadata is unavailable for a registered Lance table");
            }
            return registered;
        }
        LanceNamespaces.Namespace namespace = namespaces.resolve(dbName);
        if (namespace == null) {
            return null;
        }
        List<String> matches = getTableNameIndex(namespace).getOrDefault(tblName, List.of());
        if (matches.isEmpty()) {
            return null;
        }
        if (matches.size() != 1) {
            throw new StarRocksConnectorException("Ambiguous Lance table name: " + tblName);
        }
        String name = matches.get(0);
        return discoveredTables.computeIfAbsent(snapshotKey(namespace.database(), name, selector),
                key -> loadTable(namespace, key));
    }

    // Keep numeric versions distinct from numeric-looking tags and preserve tag case.
    private record SnapshotKey(String database, String table, String version, String tag, String branch) {
        // Lance tags cannot contain ':', and branch names cannot contain '@'.
        private static final Pattern BRANCH_REF = Pattern.compile("branch:([\\p{L}\\p{N}._/-]+)(?:@([0-9]+))?");

        static SnapshotKey branch(String database, String table, String ref) {
            Matcher matcher = BRANCH_REF.matcher(ref);
            if (!matcher.matches()) {
                throw new StarRocksConnectorException("Expected branch:<name> or branch:<name>@<version>");
            }
            String name = matcher.group(1);
            if (name.contains("..") || name.endsWith(".lock")) {
                throw new StarRocksConnectorException("Invalid Lance branch name");
            }
            for (String part : name.split("/", -1)) {
                if (part.isEmpty() || part.equals(".")) {
                    throw new StarRocksConnectorException("Invalid Lance branch name");
                }
            }
            String version = matcher.group(2);
            return new SnapshotKey(database, table, version == null ? null : positiveVersion(version), null, name);
        }
    }

    private static String positiveVersion(String value) {
        try {
            long version = Long.parseLong(value);
            if (version > 0) {
                return Long.toString(version);
            }
        } catch (NumberFormatException ignored) {
            // The native reader takes a positive signed 64-bit version.
        }
        throw new StarRocksConnectorException("Expected a positive Lance version");
    }

    private static SnapshotKey snapshotKey(String database, String name, ConnectorTableVersion selector) {
        if (selector == null) {
            return new SnapshotKey(database, name, null, null, null);
        }
        ConstantOperator value = selector.getConstantOperator();
        if (selector.getPointerType() == PointerType.VERSION && !value.isNull()) {
            if (value.getType().isIntegerType()) {
                return new SnapshotKey(database, name, positiveVersion(value.getValue().toString()), null, null);
            } else if (value.getType().isStringType() && !value.getVarchar().isEmpty()) {
                String ref = value.getVarchar();
                return ref.startsWith("branch:") ? SnapshotKey.branch(database, name, ref)
                        : new SnapshotKey(database, name, null, ref, null);
            }
        }
        throw new StarRocksConnectorException("Expected a positive Lance version, tag or branch reference");
    }

    String loadSnapshot(LanceSnapshotCache.Key key) {
        String raw = catalog.describeTable(key.location(), storageOptions, key.table());
        // Do not replace a valid snapshot during refresh with an incomplete response.
        validate(JsonParser.parseString(raw).getAsJsonObject());
        return raw;
    }

    private static List<Column> validate(JsonObject description) {
        if (!description.has("version") || description.get("version").getAsLong() <= 0) {
            throw new StarRocksConnectorException("Lance metadata must include a positive dataset version");
        }
        if (!description.has("location") || description.get("location").getAsString().isBlank()) {
            throw new StarRocksConnectorException("Lance metadata must include a dataset location");
        }
        return LanceApiConverter.fromSchema(description.getAsJsonObject("schema"));
    }

    private LanceTable loadTable(LanceNamespaces.Namespace namespace, SnapshotKey key) {
        String name = key.table();
        String raw;
        if (key.branch() != null) {
            raw = catalog.describeBranch(namespace.location(), storageOptions, name, key.branch(), key.version());
        } else if (key.version() != null || key.tag() != null) {
            raw = catalog.describeTable(namespace.location(), storageOptions, name, key.version(), key.tag());
        } else if (snapshots != null) {
            raw = snapshots.get(new LanceSnapshotCache.Key(namespace.database(), namespace.location(), name));
        } else {
            raw = catalog.describeTable(namespace.location(), storageOptions, name);
        }
        JsonObject description = JsonParser.parseString(raw).getAsJsonObject();
        List<Column> columns = validate(description);
        if (key.version() != null && !key.version().equals(description.get("version").getAsString())) {
            throw new StarRocksConnectorException("Lance returned a different dataset version");
        }
        String uri = description.get("location").getAsString();
        long version = description.get("version").getAsLong();
        return new LanceTable(CONNECTOR_ID_GENERATOR.getNextId().asLong(), catalogName, namespace.database(), name,
                columns, uri, version, cloudConfiguration, () -> catalog.listIndexes(uri, storageOptions, version));
    }

    @Override
    public synchronized void refreshTable(String dbName, Table table, List<String> partitions, boolean onlyCachedPartitions) {
        if (partitions != null && !partitions.isEmpty()) {
            throw new StarRocksConnectorException("Lance supports only whole-table refresh");
        }
        if (snapshots == null) {
            return;
        }
        LanceNamespaces.Namespace namespace = namespaces.resolve(dbName);
        if (namespace != null) {
            snapshots.refresh(new LanceSnapshotCache.Key(namespace.database(), namespace.location(), table.getName()));
        }
    }

    @Override
    public void invalidateCachedTable(String dbName, String tableName) {
        if (snapshots != null) {
            snapshots.invalidate(dbName, tableName);
        }
    }

    @Override
    public synchronized void invalidateTableForRead(String dbName, Table table) {
        invalidateCachedTable(dbName, table.getName());
        discoveredTables.keySet().removeIf(key -> key.database().equalsIgnoreCase(dbName)
                && key.table().equalsIgnoreCase(table.getName()) && key.version() == null && key.tag() == null
                && key.branch() == null);
    }

    @Override
    public Statistics getTableStatistics(OptimizerContext session,
                                         Table table,
                                         Map<ColumnRefOperator, Column> columns,
                                         List<PartitionKey> partitionKeys,
                                         ScalarOperator predicate,
                                         long limit,
                                         TvrVersionRange versionRange) {
        // Dataset statistics are not available yet. Leave predicate and LIMIT evaluation to the optimizer.
        return StatisticsCalcUtils.estimateScanColumns(table, columns, session)
                .setOutputRowCount(Config.default_statistics_output_row_count)
                .build();
    }

    // In-memory registrations used by planner test fixtures; production metadata comes from the catalog.
    public void addDatabase(Database db) {
        databases.put(db.getFullName(), db);
    }

    public void addTable(String dbName, Table table) {
        tables.computeIfAbsent(dbName, k -> Lists.newCopyOnWriteArrayList()).add(table);
    }
}
