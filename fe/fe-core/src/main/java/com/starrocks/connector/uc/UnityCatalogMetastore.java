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

package com.starrocks.connector.uc;

import com.databricks.sdk.WorkspaceClient;
import com.databricks.sdk.core.error.platform.NotFound;
import com.databricks.sdk.service.catalog.SchemaInfo;
import com.databricks.sdk.service.catalog.TableInfo;
import com.google.common.base.Joiner;
import com.google.common.collect.Lists;
import com.google.common.collect.Streams;
import com.starrocks.catalog.Database;
import com.starrocks.connector.ConnectorTableId;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.metastore.IMetastore;
import com.starrocks.connector.metastore.MetastoreTable;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.List;
import java.util.stream.Collectors;

/**
 * Unity Catalog Metastore implementation for accessing Databricks Unity Catalog.
 * This class provides integration with Unity Catalog to retrieve database and table metadata.
 */
public class UnityCatalogMetastore implements IMetastore {
    private static final Logger LOG = LogManager.getLogger(UnityCatalogMetastore.class);

    // Unity Catalog configuration keys
    public static final String UC_HOST = "uc.host";
    public static final String UC_TOKEN = "uc.token";
    public static final String UC_CATALOG_NAME = "uc.catalog.name";

    private final String catalogName;
    private final String ucCatalogName;
    private final WorkspaceClient workspaceClient;

    /**
     * Constructor for UnityCatalogMetastore
     *
     * @param catalogName The StarRocks catalog name
     * @param ucCatalogName The Unity Catalog name in Databricks
     * @param workspaceClient The Databricks workspace client for API calls
     */
    public UnityCatalogMetastore(String catalogName, String ucCatalogName, WorkspaceClient workspaceClient) {
        this.catalogName = catalogName;
        this.ucCatalogName = ucCatalogName;
        this.workspaceClient = workspaceClient;
    }

    /**
     * Retrieves all database (schema) names from Unity Catalog
     *
     * @return List of database names
     */
    @Override
    public List<String> getAllDatabaseNames() {
        List<String> dbNames = Lists.newArrayList();
        try {
            dbNames = Streams.stream(workspaceClient.schemas().list(ucCatalogName).iterator())
                    .map(SchemaInfo::getName)
                    .collect(Collectors.toList());
            LOG.info("Retrieved {} databases from Unity Catalog {}", dbNames.size(), ucCatalogName);
        } catch (NullPointerException e) {
            LOG.warn("Null pointer exception when getting all databases from {} catalog", ucCatalogName);
        } catch (Exception e) {
            LOG.error("Failed to get all databases from catalog {}", ucCatalogName, e);
            throw new StarRocksConnectorException(
                    String.format("Failed to get all databases from Unity Catalog %s", ucCatalogName), e);
        }
        return dbNames;
    }

    /**
     * Retrieves all table names in a specific database
     *
     * @param dbName The database name
     * @return List of table names
     */
    @Override
    public List<String> getAllTableNames(String dbName) {
        List<String> tableNames = Lists.newArrayList();
        try {
            LOG.debug("Getting tables from {}.{}", ucCatalogName, dbName);
            tableNames = Streams.stream(workspaceClient.tables().list(ucCatalogName, dbName).iterator())
                    .map(TableInfo::getName)
                    .collect(Collectors.toList());
            LOG.info("Retrieved {} tables from {}.{}", tableNames.size(), ucCatalogName, dbName);
        } catch (NullPointerException e) {
            // Empty database may throw null pointer exception, return empty list
            LOG.warn("Null pointer exception when getting all tables from {}.{}", ucCatalogName, dbName);
        } catch (Exception e) {
            LOG.error("Failed to get all tables from database {}.{}", ucCatalogName, dbName, e);
            throw new StarRocksConnectorException(
                    String.format("Failed to get all tables from database %s.%s", ucCatalogName, dbName), e);
        }
        return tableNames;
    }

    /**
     * Retrieves database information from Unity Catalog
     *
     * @param dbName The database name
     * @return Database object containing metadata
     * @throws StarRocksConnectorException if database doesn't exist
     */
    @Override
    public Database getDb(String dbName) {
        try {
            String fullSchemaName = ucCatalogName + "." + dbName;
            SchemaInfo schemaInfo = workspaceClient.schemas().get(fullSchemaName);

            if (schemaInfo == null) {
                throw new StarRocksConnectorException(
                        String.format("Unity Catalog database [%s.%s] doesn't exist", ucCatalogName, dbName));
            }

            return new Database(
                    ConnectorTableId.CONNECTOR_ID_GENERATOR.getNextId().asLong(),
                    schemaInfo.getName(),
                    schemaInfo.getStorageLocation());
        } catch (Exception e) {
            LOG.error("Failed to get database {} from Unity Catalog {}", dbName, ucCatalogName, e);
            throw new StarRocksConnectorException(
                    String.format("Failed to get database %s from Unity Catalog %s", dbName, ucCatalogName), e);
        }
    }

    /**
     * Retrieves metastore table information
     *
     * @param dbName The database name
     * @param tableName The table name
     * @return MetastoreTable object or null if table doesn't exist
     * @throws StarRocksConnectorException if the lookup fails for any other reason
     */
    @Override
    public MetastoreTable getMetastoreTable(String dbName, String tableName) {
        try {
            String fullTableName = Joiner.on(".").join(ucCatalogName, dbName, tableName);
            LOG.debug("Getting metastore table {}", fullTableName);

            TableInfo tableInfo = workspaceClient.tables().get(fullTableName);
            if (tableInfo == null) {
                LOG.warn("Table {} not found in Unity Catalog", fullTableName);
                return null;
            }

            String tableLocation = tableInfo.getStorageLocation();
            // Unity Catalog returns epoch milliseconds, while MetastoreTable keeps epoch seconds.
            long createTime = tableInfo.getCreatedAt() != null ? tableInfo.getCreatedAt() / 1000 : 0L;

            return new MetastoreTable(dbName, tableName, tableLocation, createTime);
        } catch (NotFound e) {
            LOG.warn("Table {}.{}.{} not found in Unity Catalog", ucCatalogName, dbName, tableName);
            return null;
        } catch (Exception e) {
            LOG.error("Failed to get table {}.{}.{} from Unity Catalog", ucCatalogName, dbName, tableName, e);
            throw new StarRocksConnectorException(String.format("Failed to get table %s.%s.%s from Unity Catalog: %s",
                    ucCatalogName, dbName, tableName, e.getMessage()), e);
        }
    }

    /**
     * Checks if a table exists in Unity Catalog
     *
     * @param dbName The database name
     * @param tableName The table name
     * @return true if table exists, false otherwise
     * @throws StarRocksConnectorException if the lookup fails for any other reason than a missing table
     */
    @Override
    public boolean tableExists(String dbName, String tableName) {
        try {
            String fullTableName = Joiner.on(".").join(ucCatalogName, dbName, tableName);
            TableInfo tableInfo = workspaceClient.tables().get(fullTableName);
            return tableInfo != null;
        } catch (NotFound e) {
            return false;
        } catch (Exception e) {
            LOG.error("Failed to check if table {}.{}.{} exists in Unity Catalog", ucCatalogName, dbName, tableName, e);
            throw new StarRocksConnectorException(
                    String.format("Failed to check if table %s.%s.%s exists in Unity Catalog: %s",
                            ucCatalogName, dbName, tableName, e.getMessage()), e);
        }
    }

    /**
     * Gets the catalog name
     *
     * @return The StarRocks catalog name
     */
    public String getCatalogName() {
        return this.catalogName;
    }

    /**
     * Gets the Unity Catalog name
     *
     * @return The Unity Catalog name in Databricks
     */
    public String getUcCatalogName() {
        return this.ucCatalogName;
    }
}
