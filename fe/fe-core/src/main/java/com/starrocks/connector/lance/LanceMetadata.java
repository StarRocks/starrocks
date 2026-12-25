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

import com.google.common.collect.ImmutableList;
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
    private final String storageOptions;
    private final LanceDirectoryCatalog directory;
    // This metadata instance belongs to one query, including all aliases in a self-join.
    private final Map<SnapshotKey, LanceTable> discoveredTables = new ConcurrentHashMap<>();
    private Map<String, List<String>> tableNameIndex;
    private final Map<String, Database> databases = new ConcurrentHashMap<>();
    private final Map<String, List<Table>> tables = new ConcurrentHashMap<>();

    public LanceMetadata(String catalogName, Map<String, String> properties) {
        this(catalogName, properties, new LanceDirectoryCatalog());
    }

    LanceMetadata(String catalogName, Map<String, String> properties, LanceDirectoryCatalog directory) {
        this.catalogName = catalogName;
        String type = properties.getOrDefault("lance.catalog.type", "directory");
        if (!"directory".equalsIgnoreCase(type)) {
            throw new StarRocksConnectorException("Only lance.catalog.type=directory is supported; REST is not yet supported");
        }
        if (properties.containsKey("database") || properties.keySet().stream().anyMatch(key -> key.startsWith("table."))) {
            throw new StarRocksConnectorException("Use lance.catalog.warehouse and lance.namespace.root_database; "
                    + "table URIs and schemas are discovered from Lance datasets");
        }
        warehouse = properties.getOrDefault("lance.catalog.warehouse", "").trim();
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
        rootDatabase = properties.getOrDefault("lance.namespace.root_database", "default").trim();
        if (rootDatabase.isEmpty()) {
            throw new StarRocksConnectorException("lance.namespace.root_database must not be empty");
        }
        this.directory = directory;
        this.cloudConfiguration = LanceStorageOptions.buildCloudConfiguration(properties);
        this.storageOptions = new Gson().toJson(LanceStorageOptions.from(warehouse, cloudConfiguration));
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
    public List<String> listDbNames(ConnectContext context) {
        return ImmutableList.copyOf(databases.keySet());
    }

    @Override
    public synchronized List<String> listTableNames(ConnectContext context, String dbName) {
        if (!databases.containsKey(dbName)) {
            return ImmutableList.of();
        }
        List<String> names = new ArrayList<>();
        if (rootDatabase.equals(dbName)) {
            getTableNameIndex().values().forEach(names::addAll);
        }
        tables.getOrDefault(dbName, List.of()).forEach(table -> names.add(table.getName()));
        return names.stream().distinct().sorted().collect(Collectors.toList());
    }

    private Map<String, List<String>> getTableNameIndex() {
        if (tableNameIndex == null) {
            Map<String, List<String>> index = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
            JsonParser.parseString(directory.listTables(warehouse, storageOptions)).getAsJsonArray().forEach(value -> {
                String name = value.getAsString();
                List<String> matches = index.computeIfAbsent(name, ignored -> new ArrayList<>());
                if (!matches.contains(name)) {
                    matches.add(name);
                }
            });
            // Publish only a complete listing; a failed page must not become a cached missing table.
            tableNameIndex = index;
        }
        return tableNameIndex;
    }

    @Override
    public Database getDb(ConnectContext context, String dbName) {
        return databases.get(dbName);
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
        if (registered != null || !rootDatabase.equals(dbName)) {
            if (registered != null && selector != null) {
                throw new StarRocksConnectorException("Historical metadata is unavailable for a registered Lance table");
            }
            return registered;
        }
        List<String> matches = getTableNameIndex().getOrDefault(tblName, List.of());
        if (matches.isEmpty()) {
            return null;
        }
        if (matches.size() != 1) {
            throw new StarRocksConnectorException("Ambiguous Lance table name: " + tblName);
        }
        return discoveredTables.computeIfAbsent(snapshotKey(matches.get(0), selector), this::loadTable);
    }

    // Keep numeric versions distinct from numeric-looking tags and preserve tag case.
    private record SnapshotKey(String table, String version, String tag, String branch) {
        // Lance tags cannot contain ':', and branch names cannot contain '@'.
        private static final Pattern BRANCH_REF = Pattern.compile("branch:([\\p{L}\\p{N}._/-]+)(?:@([0-9]+))?");

        static SnapshotKey branch(String table, String ref) {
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
            return new SnapshotKey(table, version == null ? null : positiveVersion(version), null, name);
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

    private static SnapshotKey snapshotKey(String name, ConnectorTableVersion selector) {
        if (selector == null) {
            return new SnapshotKey(name, null, null, null);
        }
        ConstantOperator value = selector.getConstantOperator();
        if (selector.getPointerType() == PointerType.VERSION && !value.isNull()) {
            if (value.getType().isIntegerType()) {
                return new SnapshotKey(name, positiveVersion(value.getValue().toString()), null, null);
            } else if (value.getType().isStringType() && !value.getVarchar().isEmpty()) {
                String ref = value.getVarchar();
                return ref.startsWith("branch:") ? SnapshotKey.branch(name, ref) : new SnapshotKey(name, null, ref, null);
            }
        }
        throw new StarRocksConnectorException("Expected a positive Lance version, tag or branch reference");
    }

    private LanceTable loadTable(SnapshotKey key) {
        String name = key.table();
        String json;
        if (key.branch() != null) {
            json = directory.describeBranch(warehouse, storageOptions, name, key.branch(), key.version());
        } else if (key.version() != null || key.tag() != null) {
            json = directory.describeTable(warehouse, storageOptions, name, key.version(), key.tag());
        } else {
            json = directory.describeTable(warehouse, storageOptions, name);
        }
        JsonObject description = JsonParser.parseString(json).getAsJsonObject();
        List<Column> columns = LanceApiConverter.fromSchema(description.getAsJsonObject("schema"));
        if (!description.has("version") || description.get("version").getAsLong() <= 0) {
            throw new StarRocksConnectorException("Lance metadata must include a positive dataset version");
        }
        if (key.version() != null && !key.version().equals(description.get("version").getAsString())) {
            throw new StarRocksConnectorException("Lance returned a different dataset version");
        }
        return new LanceTable(CONNECTOR_ID_GENERATOR.getNextId().asLong(), catalogName, rootDatabase, name,
                columns, description.get("location").getAsString(), description.get("version").getAsLong(), cloudConfiguration);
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

    // In-memory registrations used by planner test fixtures; production metadata comes from the directory.
    public void addDatabase(Database db) {
        databases.put(db.getFullName(), db);
    }

    public void addTable(String dbName, Table table) {
        tables.computeIfAbsent(dbName, k -> Lists.newCopyOnWriteArrayList()).add(table);
    }
}
