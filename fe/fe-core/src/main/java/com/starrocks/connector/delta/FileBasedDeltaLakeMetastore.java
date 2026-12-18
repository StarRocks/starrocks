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

package com.starrocks.connector.delta;

import com.google.common.base.Strings;
import com.starrocks.catalog.Database;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.metastore.IMetastore;
import com.starrocks.connector.metastore.MetastoreTable;
import io.delta.kernel.internal.actions.Metadata;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.Closeable;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import static com.starrocks.connector.ConnectorTableId.CONNECTOR_ID_GENERATOR;
import static com.starrocks.connector.delta.DeltaLakeCatalogProperties.DELTA_LAKE_CATALOG_WAREHOUSE;

/**
 * A Delta Lake metastore that reads databases and tables directly from a warehouse directory, so no
 * Hive Metastore, AWS Glue or DLF is needed. The layout follows the Iceberg hadoop catalog:
 *
 * <pre>
 *   s3://bucket/warehouse/                          catalog root
 *   s3://bucket/warehouse/sales/                    database "sales"
 *   s3://bucket/warehouse/sales/orders/_delta_log/  table "sales.orders"
 * </pre>
 *
 * <ul>
 *   <li>A database is a directory directly under the warehouse that is not itself a Delta table.</li>
 *   <li>A table is a directory directly under a database directory that contains {@code _delta_log/}.</li>
 *   <li>Directories whose names start with {@code _} or {@code .} are ignored.</li>
 *   <li>Discovery is not recursive, so the cost of listing is bounded by the number of direct children.</li>
 * </ul>
 */
public class FileBasedDeltaLakeMetastore extends DeltaLakeMetastore {
    private static final Logger LOG = LogManager.getLogger(FileBasedDeltaLakeMetastore.class);

    public FileBasedDeltaLakeMetastore(String catalogName, String warehouse, Configuration hdfsConfiguration,
                                       DeltaLakeCatalogProperties properties) {
        super(catalogName, new FileSystemMetastore(parseWarehouse(warehouse), hdfsConfiguration),
                hdfsConfiguration, properties);
    }

    /**
     * Returns the table location without reading the Delta log, so {@code createTime} is 0 and the
     * identifier is a placeholder. Callers that need the creation time or table identity must use
     * {@link #getLatestSnapshot} or {@link #getTable}, which take both from the Delta metadata.
     */
    @Override
    public MetastoreTable getMetastoreTable(String dbName, String tableName) {
        return this.delegate.getMetastoreTable(dbName, tableName);
    }

    @Override
    public DeltaLakeSnapshot getLatestSnapshot(String dbName, String tableName) {
        DeltaLakeSnapshot snapshot = super.getLatestSnapshot(dbName, tableName);
        Metadata metadata = snapshot.getSnapshot().getMetadata();
        MetastoreTable table = snapshot.getMetastoreTable();
        // The Delta metadata id identifies the table across log cleanup and writes, and changes when the table
        // is recreated. Nothing in the read path guarantees it is present, so fall back to the location, which
        // is also stable per table; createTime would make a recreated table look the same.
        String identifier = metadata.getId() != null ? metadata.getId() : table.getTableLocation();
        // createdTime is optional in Delta metadata.
        MetastoreTable snapshotTable = new MetastoreTable(dbName, tableName, table.getTableLocation(),
                metadata.getCreatedTime().orElse(0L) / 1000, table.getCloudConfiguration(), identifier);
        return new DeltaLakeSnapshot(dbName, tableName, snapshot.getDeltaLakeEngine(), snapshot.getSnapshot(), snapshotTable);
    }

    /**
     * Validates the warehouse property without touching the file system, so that catalog creation and
     * FE metadata replay do not depend on storage availability.
     */
    public static Path parseWarehouse(String warehouse) {
        if (Strings.isNullOrEmpty(warehouse) || warehouse.trim().isEmpty()) {
            throw new StarRocksConnectorException("The property %s must be set when hive.metastore.type is filesystem.",
                    DELTA_LAKE_CATALOG_WAREHOUSE);
        }
        Path path;
        try {
            path = new Path(warehouse.trim());
        } catch (IllegalArgumentException e) {
            throw new StarRocksConnectorException(String.format("Invalid %s [%s]: %s",
                    DELTA_LAKE_CATALOG_WAREHOUSE, warehouse, e.getMessage()), e);
        }
        URI uri = path.toUri();
        if (Strings.isNullOrEmpty(uri.getScheme())) {
            throw new StarRocksConnectorException("Invalid %s [%s]: it must be a URI with a scheme, " +
                    "for example s3://bucket/warehouse or hdfs://namenode:8020/warehouse.",
                    DELTA_LAKE_CATALOG_WAREHOUSE, warehouse);
        }
        // A bucket root such as s3://bucket has an empty path, which would make s3://bucket + "db"
        // resolve to s3://bucketdb. Use "/" so that children resolve to s3://bucket/db.
        if (Strings.isNullOrEmpty(uri.getPath())) {
            path = new Path(uri.getScheme(), uri.getAuthority(), "/");
        }
        return path;
    }

    static class FileSystemMetastore implements IMetastore {
        static final String DELTA_LOG_DIR = "_delta_log";

        private final Path warehouse;
        private final Configuration hdfsConfiguration;

        FileSystemMetastore(Path warehouse, Configuration hdfsConfiguration) {
            this.warehouse = warehouse;
            this.hdfsConfiguration = hdfsConfiguration;
        }

        @Override
        public List<String> getAllDatabaseNames() {
            try (FileSystemScope scope = openFileSystem()) {
                FileSystem fs = scope.fileSystem();
                List<String> databases = new ArrayList<>();
                for (Path dir : listVisibleDirectories(fs, warehouse)) {
                    if (!isDeltaTable(fs, dir)) {
                        databases.add(dir.getName());
                    }
                }
                return databases;
            } catch (FileNotFoundException e) {
                throw new StarRocksConnectorException(
                        String.format("Delta Lake warehouse %s does not exist", warehouse), e);
            } catch (IOException e) {
                throw new StarRocksConnectorException(
                        String.format("Failed to list databases under %s: %s", warehouse, e.getMessage()), e);
            }
        }

        @Override
        public List<String> getAllTableNames(String dbName) {
            Path dbPath = resolveDatabasePath(dbName);
            List<String> tables = new ArrayList<>();
            if (dbPath == null) {
                return tables;
            }
            try (FileSystemScope scope = openFileSystem()) {
                FileSystem fs = scope.fileSystem();
                // A table directory is not a database. Checking first also avoids listing its data files.
                if (isDeltaTable(fs, dbPath)) {
                    return tables;
                }
                for (Path dir : listVisibleDirectories(fs, dbPath)) {
                    if (isDeltaTable(fs, dir)) {
                        tables.add(dir.getName());
                    }
                }
                return tables;
            } catch (FileNotFoundException e) {
                return new ArrayList<>();
            } catch (IOException e) {
                throw new StarRocksConnectorException(
                        String.format("Failed to list tables under %s: %s", dbPath, e.getMessage()), e);
            }
        }

        @Override
        public Database getDb(String dbName) {
            // Throw rather than return null: the caching layers in front of this class use Guava loading
            // caches, which reject null values. This matches HMS, which also throws for a missing database.
            Path dbPath = resolveDatabasePath(dbName);
            if (dbPath == null) {
                throw new StarRocksConnectorException("Database %s does not exist", dbName);
            }
            try (FileSystemScope scope = openFileSystem()) {
                FileSystem fs = scope.fileSystem();
                FileStatus status = getFileStatusOrNull(fs, dbPath);
                if (status == null || !status.isDirectory() || isDeltaTable(fs, dbPath)) {
                    throw new StarRocksConnectorException("Database %s does not exist", dbName);
                }
            } catch (IOException e) {
                throw new StarRocksConnectorException(
                        String.format("Failed to get database %s at %s: %s", dbName, dbPath, e.getMessage()), e);
            }
            return new Database(CONNECTOR_ID_GENERATOR.getNextId().asLong(), dbName, dbPath.toString());
        }

        /**
         * Resolves the table location only. The returned {@link MetastoreTable} has {@code createTime} 0 and
         * a placeholder identifier; {@link FileBasedDeltaLakeMetastore#getLatestSnapshot} replaces both with
         * the values from the Delta metadata.
         *
         * @throws DeltaLakeTableNotFoundException if the name does not resolve to a Delta table
         */
        @Override
        public MetastoreTable getMetastoreTable(String dbName, String tableName) {
            Path tablePath = resolveTablePath(dbName, tableName);
            if (tablePath == null) {
                throw new DeltaLakeTableNotFoundException(dbName, tableName);
            }
            try (FileSystemScope scope = openFileSystem()) {
                if (!isTableInDatabase(scope.fileSystem(), tablePath)) {
                    throw new DeltaLakeTableNotFoundException(dbName, tableName);
                }
                // The snapshot supplies the authoritative creation time and identity from Delta metadata.
                return new MetastoreTable(dbName, tableName, tablePath.toString(), 0);
            } catch (IOException e) {
                throw new StarRocksConnectorException(String.format("Failed to get table %s.%s at %s: %s",
                        dbName, tableName, tablePath, e.getMessage()), e);
            }
        }

        @Override
        public boolean tableExists(String dbName, String tableName) {
            Path tablePath = resolveTablePath(dbName, tableName);
            if (tablePath == null) {
                return false;
            }
            try (FileSystemScope scope = openFileSystem()) {
                return isTableInDatabase(scope.fileSystem(), tablePath);
            } catch (IOException e) {
                throw new StarRocksConnectorException(String.format("Failed to check table %s.%s at %s: %s",
                        dbName, tableName, tablePath, e.getMessage()), e);
            }
        }

        /**
         * Returns null when the name is not a single, visible path segment, so that a name such as
         * {@code ..} or {@code s3://other-bucket} can never resolve outside the warehouse.
         */
        Path resolveDatabasePath(String dbName) {
            return resolveChild(warehouse, dbName);
        }

        Path resolveTablePath(String dbName, String tableName) {
            Path dbPath = resolveDatabasePath(dbName);
            return dbPath == null ? null : resolveChild(dbPath, tableName);
        }

        private static Path resolveChild(Path parent, String name) {
            if (!isValidName(name)) {
                return null;
            }
            Path child = new Path(parent, name);
            return isDirectChild(parent, child, name) ? child : null;
        }

        static boolean isValidName(String name) {
            return !Strings.isNullOrEmpty(name)
                    && !isHidden(name)
                    && name.indexOf('/') < 0
                    && name.indexOf('\\') < 0
                    && name.indexOf(':') < 0;
        }

        private static boolean isHidden(String name) {
            return name.startsWith("_") || name.startsWith(".");
        }

        private static boolean isDirectChild(Path parent, Path child, String name) {
            URI parentUri = parent.toUri();
            URI childUri = child.toUri();
            String parentPath = parentUri.getPath();
            if (parentPath.endsWith("/")) {
                parentPath = parentPath.substring(0, parentPath.length() - 1);
            }
            return Objects.equals(parentUri.getScheme(), childUri.getScheme())
                    && Objects.equals(parentUri.getAuthority(), childUri.getAuthority())
                    && childUri.getPath().equals(parentPath + "/" + name);
        }

        /**
         * Returns the shared, cached client unless the warehouse scheme disables the Hadoop FileSystem cache. Then
         * every lookup would create a client nobody closes, so this creates one that the scope closes.
         */
        FileSystemScope openFileSystem() throws IOException {
            URI uri = warehouse.toUri();
            if (hdfsConfiguration.getBoolean(String.format("fs.%s.impl.disable.cache", uri.getScheme()), false)) {
                return new FileSystemScope(FileSystem.newInstance(uri, hdfsConfiguration), true);
            }
            return new FileSystemScope(FileSystem.get(uri, hdfsConfiguration), false);
        }

        static final class FileSystemScope implements Closeable {
            private final FileSystem fileSystem;
            private final boolean owned;

            FileSystemScope(FileSystem fileSystem, boolean owned) {
                this.fileSystem = fileSystem;
                this.owned = owned;
            }

            FileSystem fileSystem() {
                return fileSystem;
            }

            @Override
            public void close() {
                if (!owned) {
                    return;
                }
                try {
                    fileSystem.close();
                } catch (IOException e) {
                    // A close failure must not hide the result or the error of the lookup itself.
                    LOG.warn("Failed to close file system {}", fileSystem.getUri(), e);
                }
            }
        }

        /**
         * Same rule as discovery: a table is a Delta table whose parent is not itself a Delta table, since a
         * directory holding {@code _delta_log} is a table rather than a database.
         */
        private static boolean isTableInDatabase(FileSystem fs, Path tablePath) throws IOException {
            return !isDeltaTable(fs, tablePath.getParent()) && isDeltaTable(fs, tablePath);
        }

        private static List<Path> listVisibleDirectories(FileSystem fs, Path dir) throws IOException {
            List<Path> directories = new ArrayList<>();
            for (FileStatus status : fs.listStatus(dir)) {
                if (status.isDirectory() && isValidName(status.getPath().getName())) {
                    directories.add(status.getPath());
                }
            }
            return directories;
        }

        /**
         * Probes {@code _delta_log} directly instead of listing {@code dir}: an unpartitioned table keeps
         * all of its data files at the top level, so listing it can be far more expensive than one probe.
         */
        private static boolean isDeltaTable(FileSystem fs, Path dir) throws IOException {
            FileStatus status = getFileStatusOrNull(fs, new Path(dir, DELTA_LOG_DIR));
            return status != null && status.isDirectory();
        }

        private static FileStatus getFileStatusOrNull(FileSystem fs, Path path) throws IOException {
            try {
                return fs.getFileStatus(path);
            } catch (FileNotFoundException e) {
                return null;
            }
        }
    }
}
