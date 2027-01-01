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

package com.starrocks.server;

import com.google.api.client.util.Lists;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;
import com.google.common.cache.RemovalCause;
import com.google.common.cache.RemovalListener;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.starrocks.catalog.BaseTableInfo;
import com.starrocks.catalog.BasicTable;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.ExternalCatalogTableBasicInfo;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.InternalCatalog;
import com.starrocks.catalog.MvId;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.catalog.mv.PreResolvedBaseTables;
import com.starrocks.common.AlreadyExistsException;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReport;
import com.starrocks.common.MaterializedViewExceptions;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.profile.Tracers;
import com.starrocks.common.tvr.TvrTableDeltaTrait;
import com.starrocks.common.tvr.TvrTableSnapshot;
import com.starrocks.common.tvr.TvrVersionRange;
import com.starrocks.connector.CatalogConnector;
import com.starrocks.connector.ConnectorMetadata;
import com.starrocks.connector.ConnectorMetadataRequestContext;
import com.starrocks.connector.ConnectorMgr;
import com.starrocks.connector.ConnectorTableVersion;
import com.starrocks.connector.ConnectorTblMetaInfoMgr;
import com.starrocks.connector.DatabaseTableName;
import com.starrocks.connector.GetRemoteFilesParams;
import com.starrocks.connector.PartitionInfo;
import com.starrocks.connector.Procedure;
import com.starrocks.connector.RemoteFileInfo;
import com.starrocks.connector.RemoteFileInfoDefaultSource;
import com.starrocks.connector.RemoteFileInfoSource;
import com.starrocks.connector.SerializedMetaSpec;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.metadata.MetadataTable;
import com.starrocks.connector.metadata.MetadataTableType;
import com.starrocks.connector.statistics.ConnectorTableColumnStats;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.ShowResultSet;
import com.starrocks.sql.ast.AlterTableStmt;
import com.starrocks.sql.ast.AlterViewStmt;
import com.starrocks.sql.ast.CallProcedureStatement;
import com.starrocks.sql.ast.CleanTemporaryTableStmt;
import com.starrocks.sql.ast.CreateTableLikeStmt;
import com.starrocks.sql.ast.CreateTableStmt;
import com.starrocks.sql.ast.CreateTemporaryTableStmt;
import com.starrocks.sql.ast.CreateViewStmt;
import com.starrocks.sql.ast.DropTableStmt;
import com.starrocks.sql.ast.DropTemporaryTableStmt;
import com.starrocks.sql.ast.TableRef;
import com.starrocks.sql.ast.TruncateTableStmt;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.dump.RecordingScanStatsSources;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rule.tree.VariantPathRewriteRule;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.Histogram;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.sql.optimizer.statistics.scan.HybridScanStatsPolicy;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsPolicy;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsRequest;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsResult;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsSources;
import com.starrocks.statistic.StatisticUtils;
import com.starrocks.thrift.TSinkCommitInfo;
import org.apache.commons.lang3.StringUtils;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.jetbrains.annotations.NotNull;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

public class MetadataMgr {
    private static final Logger LOG = LogManager.getLogger(MetadataMgr.class);

    public class QueryMetadatas {
        private final Map<String, ConnectorMetadata> metadatas = new HashMap<>();

        public QueryMetadatas() {
        }

        public synchronized ConnectorMetadata getConnectorMetadata(String catalogName, String queryId) {
            if (metadatas.containsKey(catalogName)) {
                return metadatas.get(catalogName);
            }

            CatalogConnector connector = connectorMgr.getConnector(catalogName);
            if (connector == null) {
                LOG.error("Connector [{}] doesn't exist", catalogName);
                return null;
            }
            ConnectorMetadata connectorMetadata = connector.getMetadata();
            metadatas.put(catalogName, connectorMetadata);
            LOG.info("Succeed to register query level connector metadata [catalog:{}, queryId: {}]", catalogName, queryId);
            return connectorMetadata;
        }
    }

    private final LocalMetastore localMetastore;
    private final TemporaryTableMgr temporaryTableMgr;
    // where the statistics of an external table scan come from (see ScanStatsPolicy)
    private final ScanStatsPolicy scanStatsPolicy = new HybridScanStatsPolicy();
    // what a query dump records about those statistics (see ExternalScanStatsDump)
    private final ExternalScanStatsDump scanStatsDump = new ExternalScanStatsDump(this);
    // the most estimates one statement's profile keeps in detail (see estimateId)
    private static final long MAX_ESTIMATE_TRACE_ENTRIES = 100;
    private static final int MAX_TRACED_CONJUNCTS_LENGTH = 1000;
    private final ConnectorMgr connectorMgr;
    private final ConnectorTblMetaInfoMgr connectorTblMetaInfoMgr;

    private static final RemovalListener<String, QueryMetadatas> CACHE_REMOVAL_LISTENER = (notification) -> {
        String queryId = notification.getKey();
        QueryMetadatas meta = notification.getValue();
        if (meta != null) {
            meta.metadatas.values().forEach(ConnectorMetadata::clear);
            if (notification.getCause() != RemovalCause.EXPLICIT) {
                LOG.info("Evict cache due to {} and deregister query-level " +
                        "connector metadata on query id: {}", notification.getCause(), queryId);
            }
        }
    };

    private final LoadingCache<String, QueryMetadatas> metadataCacheByQueryId =
            CacheBuilder.newBuilder()
                    .maximumSize(Config.catalog_metadata_cache_size)
                    .expireAfterAccess(300, TimeUnit.SECONDS)
                    .removalListener(CACHE_REMOVAL_LISTENER)
                    .build(new CacheLoader<String, QueryMetadatas>() {
                        @NotNull
                        @Override
                        public QueryMetadatas load(String key) throws Exception {
                            return new QueryMetadatas();
                        }
                    });

    public MetadataMgr(LocalMetastore localMetastore, TemporaryTableMgr temporaryTableMgr, ConnectorMgr connectorMgr,
                       ConnectorTblMetaInfoMgr connectorTblMetaInfoMgr) {
        Preconditions.checkNotNull(localMetastore, "localMetastore is null");
        Preconditions.checkNotNull(temporaryTableMgr, "temporaryTableMgr is null");
        this.localMetastore = localMetastore;
        this.temporaryTableMgr = temporaryTableMgr;
        this.connectorMgr = connectorMgr;
        this.connectorTblMetaInfoMgr = connectorTblMetaInfoMgr;
    }

    // get query id from thread local context if possible
    private Optional<String> getOptionalQueryID() {
        if (ConnectContext.get() != null && ConnectContext.get().getQueryId() != null) {
            return Optional.of(ConnectContext.get().getQueryId().toString());
        }
        return Optional.empty();
    }

    public Optional<ConnectorMetadata> getOptionalMetadata(String catalogName) {
        Optional<String> queryId = getOptionalQueryID();
        return getOptionalMetadata(queryId, catalogName);
    }

    /**
     * get ConnectorMetadata by catalog name
     * if catalog is null or empty will return localMetastore
     *
     * @param catalogName catalog's name
     * @return ConnectorMetadata
     */
    public Optional<ConnectorMetadata> getOptionalMetadata(Optional<String> queryId, String catalogName) {
        if (Strings.isNullOrEmpty(catalogName) || CatalogMgr.isInternalCatalog(catalogName)) {
            return Optional.of(localMetastore);
        }

        CatalogConnector connector = connectorMgr.getConnector(catalogName);
        if (connector == null) {
            LOG.error("Failed to get {} catalog", catalogName);
            return Optional.empty();
        }

        if (queryId.isPresent()) { // use query-level cache if from query
            QueryMetadatas queryMetadatas = metadataCacheByQueryId.getUnchecked(queryId.get());
            return Optional.ofNullable(queryMetadatas.getConnectorMetadata(catalogName, queryId.get()));
        }

        return Optional.ofNullable(connector.getMetadata());
    }

    public void removeQueryMetadata() {
        if (ConnectContext.get() != null) {
            ConnectContext.get().clearLanceQueryMetadata();
        }
        Optional<String> queryId = getOptionalQueryID();
        if (queryId.isPresent()) {
            QueryMetadatas queryMetadatas = metadataCacheByQueryId.getIfPresent(queryId.get());
            if (queryMetadatas != null) {
                queryMetadatas.metadatas.values().forEach(ConnectorMetadata::clear);
                metadataCacheByQueryId.invalidate(queryId.get());
                LOG.info("Succeed to deregister query level connector metadata on query id: {}", queryId);
            }
        }
    }

    public List<String> listDbNames(ConnectContext context, String catalogName) {
        Optional<ConnectorMetadata> connectorMetadata = getOptionalMetadata(catalogName);
        ImmutableSet.Builder<String> dbNames = ImmutableSet.builder();

        if (connectorMetadata.isPresent()) {
            try {
                connectorMetadata.get().listDbNames(context).forEach(dbNames::add);
            } catch (StarRocksConnectorException e) {
                LOG.error("Failed to listDbNames on catalog {}", catalogName, e);
                throw e;
            }
        }
        return ImmutableList.copyOf(dbNames.build());
    }

    public void createDb(ConnectContext context, String catalogName, String dbName, Map<String, String> properties)
            throws DdlException, AlreadyExistsException {
        Optional<ConnectorMetadata> connectorMetadata = getOptionalMetadata(catalogName);
        if (connectorMetadata.isPresent()) {
            connectorMetadata.get().createDb(context, dbName, properties);
        }
    }

    public void dropDb(ConnectContext context, String catalogName, String dbName, boolean isForce)
            throws DdlException, MetaNotFoundException {
        Optional<ConnectorMetadata> connectorMetadata = getOptionalMetadata(catalogName);
        if (connectorMetadata.isPresent()) {
            if (getDb(context, catalogName, dbName) == null) {
                throw new MetaNotFoundException(String.format("Database %s.%s doesn't exists", catalogName, dbName));
            }
            connectorMetadata.get().dropDb(context, dbName, isForce);
        }
    }

    public Database getDb(ConnectContext context, String catalogName, String dbName) {
        Optional<ConnectorMetadata> connectorMetadata = getOptionalMetadata(catalogName);
        Database db = connectorMetadata.map(metadata -> metadata.getDb(context, dbName)).orElse(null);
        // set catalog name if external catalog
        if (db != null && CatalogMgr.isExternalCatalog(catalogName)) {
            db.setCatalogName(catalogName);
        }
        return db;
    }

    public Database getDb(Long databaseId) {
        return localMetastore.getDb(databaseId);
    }

    public List<String> listTableNames(ConnectContext context, String catalogName, String dbName) {
        Optional<ConnectorMetadata> connectorMetadata = getOptionalMetadata(catalogName);
        ImmutableSet.Builder<String> tableNames = ImmutableSet.builder();
        if (connectorMetadata.isPresent()) {
            try {
                connectorMetadata.get().listTableNames(context, dbName).forEach(tableNames::add);
            } catch (Exception e) {
                LOG.error("Failed to listTableNames on [{}.{}]", catalogName, dbName, e);
                throw e;
            }
        }
        return ImmutableList.copyOf(tableNames.build());
    }

    /**
     * List the names of views (a subset of {@link #listTableNames}) for connectors that distinguish views in listing.
     * It may involve remote calls, so callers should invoke it once per database rather than once per table.
     */
    public Set<String> listViewNames(ConnectContext context, String catalogName, String dbName) {
        Optional<ConnectorMetadata> connectorMetadata = getOptionalMetadata(catalogName);
        if (connectorMetadata.isEmpty()) {
            return Collections.emptySet();
        }
        try {
            return ImmutableSet.copyOf(connectorMetadata.get().listViewNames(context, dbName));
        } catch (Exception e) {
            LOG.error("Failed to listViewNames on [{}.{}]", catalogName, dbName, e);
            throw e;
        }
    }

    public boolean createTable(ConnectContext context, CreateTableStmt stmt) throws DdlException {
        String catalogName = stmt.getCatalogName();
        Optional<ConnectorMetadata> connectorMetadata = getOptionalMetadata(catalogName);

        if (connectorMetadata.isPresent()) {
            if (!CatalogMgr.isInternalCatalog(catalogName)) {
                String dbName = stmt.getDbName();
                String tableName = stmt.getTableName();
                if (getDb(context, catalogName, dbName) == null) {
                    ErrorReport.reportDdlException(ErrorCode.ERR_BAD_DB_ERROR, dbName);
                }

                // Paimon's native create handles existing tables without consulting the read-side table cache.
                if (!Table.TableType.PAIMON.name().equalsIgnoreCase(stmt.getEngineName())
                        && tableExists(context, catalogName, dbName, tableName)) {
                    if (stmt.isSetIfNotExists()) {
                        LOG.info("create table[{}] which already exists", tableName);
                        return false;
                    } else {
                        ErrorReport.reportDdlException(ErrorCode.ERR_TABLE_EXISTS_ERROR, tableName);
                    }
                }
            }
            return connectorMetadata.get().createTable(context, stmt);
        } else {
            throw new DdlException("Invalid catalog " + catalogName + " , ConnectorMetadata doesn't exist");
        }
    }

    public void createTableLike(ConnectContext context, CreateTableLikeStmt stmt) throws DdlException {
        String catalogName = stmt.getCatalogName();
        Optional<ConnectorMetadata> connectorMetadata = getOptionalMetadata(catalogName);

        if (connectorMetadata.isPresent()) {
            String dbName = stmt.getDbName();
            String tableName = stmt.getTableName();
            if (tableExists(context, catalogName, dbName, tableName)) {
                if (stmt.isSetIfNotExists()) {
                    LOG.info("create table[{}] which already exists", tableName);
                    return;
                } else {
                    ErrorReport.reportDdlException(ErrorCode.ERR_TABLE_EXISTS_ERROR, tableName);
                }
            }
            connectorMetadata.get().createTableLike(stmt);
        } else {
            throw new DdlException("Invalid catalog " + catalogName + " , ConnectorMetadata doesn't exist");
        }
    }

    public boolean createTemporaryTable(ConnectContext context, CreateTemporaryTableStmt stmt) throws DdlException {
        Preconditions.checkArgument(stmt.getSessionId() != null,
                "session id should not be null in CreateTemporaryTableStmt");
        String catalogName = stmt.getCatalogName();

        Optional<ConnectorMetadata> connectorMetadata = getOptionalMetadata(catalogName);
        if (!connectorMetadata.isPresent()) {
            throw new DdlException("Invalid catalog " + catalogName + ", ConnectorMetadata doesn't exist");
        } else if (!CatalogMgr.isInternalCatalog(catalogName)) {
            throw new DdlException("temporary table must be created under internal catalog");
        } else {
            String dbName = stmt.getDbName();
            Database db = localMetastore.getDb(dbName);
            if (db == null) {
                throw new DdlException("Database '" + dbName + "' does not exist in catalog '" + catalogName + "'");
            }

            TemporaryTableMgr temporaryTableMgr = GlobalStateMgr.getCurrentState().getTemporaryTableMgr();
            String tableName = stmt.getTableName();
            UUID sessionId = stmt.getSessionId();

            if (temporaryTableMgr.tableExists(sessionId, db.getId(), tableName)) {
                if (stmt.isSetIfNotExists()) {
                    LOG.info("create temporary table[{}.{}] which already exists in session[{}]",
                            dbName, tableName, sessionId);
                    return false;
                } else {
                    ErrorReport.reportDdlException(ErrorCode.ERR_TABLE_EXISTS_ERROR, tableName);
                }
            }
            return connectorMetadata.get().createTable(context, stmt);
        }
    }

    public void createView(ConnectContext context, CreateViewStmt stmt) throws DdlException {
        String catalogName = stmt.getCatalog();
        Optional<ConnectorMetadata> connectorMetadata = getOptionalMetadata(catalogName);

        if (connectorMetadata.isPresent()) {
            connectorMetadata.get().createView(context, stmt);
        }
    }

    public ShowResultSet alterTable(ConnectContext context, AlterTableStmt stmt) throws StarRocksException {
        String catalogName = stmt.getCatalogName();
        Optional<ConnectorMetadata> connectorMetadata = getOptionalMetadata(catalogName);

        if (connectorMetadata.isPresent()) {
            String dbName = stmt.getDbName();
            String tableName = stmt.getTableName();
            if (getDb(context, catalogName, dbName) == null) {
                throw new DdlException("Database '" + dbName + "' does not exist in catalog '" + catalogName + "'");
            }

            if (!tableExists(context, catalogName, dbName, tableName)) {
                throw new DdlException("Table '" + tableName + "' does not exist in database '" + dbName + "'");
            }

            return connectorMetadata.get().alterTable(context, stmt);
        } else {
            throw new DdlException("Invalid catalog " + catalogName + " , ConnectorMetadata doesn't exist");
        }
    }

    public void alterView(ConnectContext context, AlterViewStmt stmt) throws StarRocksException {
        String catalogName = stmt.getCatalog();
        Optional<ConnectorMetadata> connectorMetadata = getOptionalMetadata(catalogName);

        if (connectorMetadata.isPresent()) {
            connectorMetadata.get().alterView(context, stmt);
        }
    }

    public void truncateTable(ConnectContext context, TruncateTableStmt stmt) throws StarRocksException {
        String catalogName = stmt.getCatalogName();
        Optional<ConnectorMetadata> connectorMetadata = getOptionalMetadata(catalogName);

        if (connectorMetadata.isPresent()) {
            connectorMetadata.get().truncateTable(stmt, context);
        }
    }

    public void dropTable(String catalogName, String dbName, String tblName) {
        com.starrocks.sql.ast.QualifiedName qualifiedName = com.starrocks.sql.ast.QualifiedName.of(
                catalogName != null ? java.util.Arrays.asList(catalogName, dbName, tblName)
                        : java.util.Arrays.asList(dbName, tblName));
        TableRef tableRef = new TableRef(qualifiedName, null, com.starrocks.sql.parser.NodePosition.ZERO);
        DropTableStmt dropTableStmt = new DropTableStmt(false, tableRef, false);
        dropTable(ConnectContext.get(), dropTableStmt);
    }

    public void dropTable(ConnectContext context, DropTableStmt stmt) {
        String catalogName = stmt.getCatalogName();
        String dbName = stmt.getDbName();
        String tableName = stmt.getTableName();

        Optional<ConnectorMetadata> connectorMetadata = getOptionalMetadata(catalogName);
        connectorMetadata.ifPresent(metadata -> {
            try {
                metadata.dropTable(context, stmt);
            } catch (DdlException e) {
                LOG.error("Failed to drop table {}.{}.{}", catalogName, dbName, tableName, e);
                throw new StarRocksConnectorException("Failed to drop table %s.%s.%s. msg: %s",
                        catalogName, dbName, tableName, e.getMessage());
            }
        });
    }

    public void dropTemporaryTable(DropTemporaryTableStmt stmt) {
        Preconditions.checkArgument(stmt.getSessionId() != null,
                "session id should not be null in DropTemporaryTableStmt");
        String catalogName = stmt.getCatalogName();
        if (!CatalogMgr.isInternalCatalog(catalogName)) {
            throw new StarRocksConnectorException("temporary table must be under internal catalog");
        }
        Optional<ConnectorMetadata> connectorMetadata = getOptionalMetadata(catalogName);
        connectorMetadata.ifPresent(metadata -> {
            String dbName = stmt.getDbName();
            Database db = localMetastore.getDb(dbName);
            if (db == null) {
                throw new StarRocksConnectorException(
                        "Database '" + dbName + "' does not exist in catalog '" + catalogName + "'");
            }

            TemporaryTableMgr temporaryTableMgr = GlobalStateMgr.getCurrentState().getTemporaryTableMgr();
            String tableName = stmt.getTableName();
            UUID sessionId = stmt.getSessionId();

            Long tableId = temporaryTableMgr.getTable(sessionId, db.getId(), tableName);
            if (tableId == null) {
                if (stmt.isSetIfExists()) {
                    LOG.debug("drop temporary table[{}.{}] which doesn't exist in session[{}]",
                            dbName, tableName, sessionId);
                    return;
                } else {
                    throw new StarRocksConnectorException("Temporary table '" + tableName + "' doesn't exist");
                }
            }
            try {
                metadata.dropTemporaryTable(dbName, tableId, tableName, stmt.isSetIfExists(), stmt.isForceDrop());
                temporaryTableMgr.dropTemporaryTable(sessionId, db.getId(), tableName);
            } catch (DdlException e) {
                LOG.error("Failed to drop temporary table {}.{}.{} in session {}, {}",
                        catalogName, dbName, tableName, sessionId, e);
                throw new StarRocksConnectorException("Failed to drop temporary table %s.%s.%s. msg: %s",
                        catalogName, dbName, tableName, e.getMessage());
            }
        });
    }

    public void cleanTemporaryTables(CleanTemporaryTableStmt stmt) {
        Preconditions.checkArgument(stmt.getSessionId() != null,
                "session id should not be null in DropTemporaryTableStmt");
        cleanTemporaryTables(stmt.getSessionId());
    }

    public void cleanTemporaryTables(UUID sessionId) {
        TemporaryTableMgr temporaryTableMgr = GlobalStateMgr.getCurrentState().getTemporaryTableMgr();
        com.google.common.collect.Table<Long, String, Long> allTables = temporaryTableMgr.getTemporaryTables(sessionId);

        for (Long databaseId : allTables.rowKeySet()) {
            Database database = localMetastore.getDb(databaseId);
            if (database == null) {
                // database maybe dropped by force, we should clean temporary tables on it.
                temporaryTableMgr.dropTemporaryTables(sessionId, databaseId);
                continue;
            }
            Map<String, Long> tables = allTables.row(databaseId);
            tables.forEach((tableName, tableId) -> {
                try {
                    database.dropTemporaryTable(tableId, tableName, true, true);
                    temporaryTableMgr.dropTemporaryTable(sessionId, database.getId(), tableName);
                } catch (DdlException e) {
                    LOG.error("Failed to drop temporary table {}.{} in session {}",
                            database.getFullName(), tableName, sessionId, e);
                }
            });
        }
        temporaryTableMgr.removeTemporaryTables(sessionId);
    }

    public Optional<Table> getTable(ConnectContext context, TableName tableName) {
        return Optional.ofNullable(getTable(context, tableName.getCatalog(), tableName.getDb(), tableName.getTbl()));
    }

    public Table getTable(ConnectContext context, String catalogName, String dbName, String tblName) {
        Optional<ConnectorMetadata> connectorMetadata = getOptionalMetadata(catalogName);
        Table connectorTable = connectorMetadata.map(metadata -> metadata.getTable(context, dbName, tblName)).orElse(null);
        if (connectorTable != null && !connectorTable.isMetadataTable()) {
            // Load meta information from ConnectorTblMetaInfoMgr for each external table.
            connectorTblMetaInfoMgr.setTableInfoForConnectorTable(catalogName, dbName, connectorTable);
        }

        if (connectorTable != null && connectorTable.isMetadataTable()) {
            MetadataTable metadataTable = (MetadataTable) connectorTable;
            String originDbName = metadataTable.getOriginDb();
            String originTableName = metadataTable.getOriginTable();
            boolean originTableExist = connectorMetadata.map(metadata ->
                    metadata.tableExists(context, originDbName, originTableName)).orElse(false);
            if (!originTableExist) {
                LOG.error("origin table not exists with {}.{}.{}", catalogName, dbName, tblName);
                return null;
            }
        }
        return connectorTable;
    }

    public TvrTableSnapshot getCurrentTvrSnapshot(String dbName, Table table) {
        Optional<ConnectorMetadata> connectorMetadata = getOptionalMetadata(table.getCatalogName());
        return connectorMetadata.map(metadata -> metadata.getCurrentTvrSnapshot(dbName, table))
                .orElse(TvrTableSnapshot.empty());
    }

    public TvrTableSnapshot acquireTvrSnapshot(String dbName, Table table, MvId mvId) {
        Optional<ConnectorMetadata> connectorMetadata = getOptionalMetadata(table.getCatalogName());
        return connectorMetadata.map(metadata -> metadata.acquireTvrSnapshot(dbName, table, mvId))
                .orElse(TvrTableSnapshot.empty());
    }

    public List<TvrTableDeltaTrait> listTableDeltaTraits(String dbName, Table table,
                                                         TvrTableSnapshot fromSnapshotExclusive,
                                                         TvrTableSnapshot toSnapshotInclusive) {
        Optional<ConnectorMetadata> connectorMetadata = getOptionalMetadata(table.getCatalogName());
        return connectorMetadata.map(metadata -> metadata.listTableDeltaTraits(
                        dbName, table, fromSnapshotExclusive, toSnapshotInclusive))
                .orElse(Lists.newArrayList());
    }

    public TvrVersionRange getTableVersionRange(String dbName, Table table,
                                                Optional<ConnectorTableVersion> startVersion,
                                                Optional<ConnectorTableVersion> endVersion) {
        Optional<ConnectorMetadata> connectorMetadata = getOptionalMetadata(table.getCatalogName());
        return connectorMetadata.map(metadata -> metadata.getTableVersionRange(dbName, table, startVersion, endVersion))
                .orElse(TvrTableSnapshot.empty());
    }

    public Optional<Long> getVersionCommitTimeMillis(String dbName, Table table, long version) {
        Optional<ConnectorMetadata> connectorMetadata = getOptionalMetadata(table.getCatalogName());
        return connectorMetadata.flatMap(metadata -> metadata.getVersionCommitTimeMillis(dbName, table, version));
    }

    public Optional<Database> getDatabase(ConnectContext context, BaseTableInfo baseTableInfo) {
        if (baseTableInfo.isInternalCatalog()) {
            return Optional.ofNullable(getDb(baseTableInfo.getDbId()));
        } else {
            return Optional.ofNullable(getDb(context, baseTableInfo.getCatalogName(), baseTableInfo.getDbName()));
        }
    }

    public Optional<Table> getTable(ConnectContext context, BaseTableInfo baseTableInfo) {
        if (baseTableInfo.isInternalCatalog()) {
            return Optional.ofNullable(localMetastore.getTable(baseTableInfo.getDbId(), baseTableInfo.getTableId()));
        } else {
            return PreResolvedBaseTables.getOrResolve(baseTableInfo, () -> Optional.ofNullable(
                    getTable(context, baseTableInfo.getCatalogName(), baseTableInfo.getDbName(), baseTableInfo.getTableName())));
        }
    }

    public Optional<Table> getTableWithIdentifier(ConnectContext context, BaseTableInfo baseTableInfo) {
        Optional<Table> tableOpt = getTable(context, baseTableInfo);
        if (baseTableInfo.isInternalCatalog()) {
            return tableOpt;
        } else if (tableOpt.isPresent()) {
            Table table = tableOpt.get();
            String tableIdentifier = baseTableInfo.getTableIdentifier();
            if (tableIdentifier != null && tableIdentifier.equals(table.getTableIdentifier())) {
                return tableOpt;
            }
        }
        return Optional.empty();
    }

    public Table getTableChecked(ConnectContext context, BaseTableInfo baseTableInfo) {
        Optional<Table> tableOpt = getTableWithIdentifier(context, baseTableInfo);
        if (tableOpt.isPresent()) {
            return tableOpt.get();
        }
        throw MaterializedViewExceptions.reportBaseTableNotExists(baseTableInfo.getTableName());
    }

    public Table getTemporaryTable(UUID sessionId, String catalogName, Long databaseId, String tblName) {
        if (!CatalogMgr.isInternalCatalog(catalogName)) {
            return null;
        }
        Long tableId = temporaryTableMgr.getTable(sessionId, databaseId, tblName);
        if (tableId == null) {
            return null;
        }
        Database database = localMetastore.getDb(databaseId);
        if (database == null) {
            return null;
        }
        return localMetastore.getTable(database.getId(), tableId);
    }

    public boolean tableExists(ConnectContext context, String catalogName, String dbName, String tblName) {
        Optional<ConnectorMetadata> connectorMetadata = getOptionalMetadata(catalogName);
        return connectorMetadata.map(metadata -> metadata.tableExists(context, dbName, tblName)).orElse(false);
    }

    /**
     * getTableLocally avoids network interactions with external metadata service when using external catalog(e.g. hive catalog).
     * In this case, only basic information of namespace and table type (derived from the type of its connector) is returned.
     * For default/internal catalog, this method is equivalent to
     * {@link MetadataMgr#getTable(ConnectContext, String, String, String)}.
     * Use this method if you are absolutely sure, otherwise use MetadataMgr#getTable.
     */
    public BasicTable getBasicTable(ConnectContext context, String catalogName, String dbName, String tblName) {
        return getBasicTable(context, catalogName, dbName, tblName, false);
    }

    public BasicTable getBasicTable(ConnectContext context, String catalogName, String dbName, String tblName,
                                    boolean fetchExternalMetadata) {
        return getBasicTable(context, catalogName, dbName, tblName, fetchExternalMetadata, null);
    }

    /**
     * Same as {@link #getBasicTable(ConnectContext, String, String, String, boolean)}, but when external metadata is
     * not fetched, the table is typed as a connector view if its name is in {@code viewNames}.
     * Callers listing a whole database should obtain {@code viewNames} once via
     * {@link #listViewNames(ConnectContext, String, String)} and reuse it for every table; null means "do not check views".
     */
    public BasicTable getBasicTable(ConnectContext context, String catalogName, String dbName, String tblName,
                                    boolean fetchExternalMetadata, Set<String> viewNames) {
        if (catalogName == null) {
            return getTable(context, InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME, dbName, tblName);
        }

        if (CatalogMgr.isInternalCatalog(catalogName)) {
            return getTable(context, catalogName, dbName, tblName);
        }

        // for external catalog, optionally reach external metadata service
        if (fetchExternalMetadata) {
            return getTable(context, catalogName, dbName, tblName);
        }

        Optional<ConnectorMetadata> connectorMetadata = getOptionalMetadata(catalogName);
        return connectorMetadata.map(metadata -> {
            Table.TableType tableType = metadata.getTableType();
            if (viewNames != null && viewNames.contains(tblName) && metadata.getViewType() != null) {
                tableType = metadata.getViewType();
            }
            return new ExternalCatalogTableBasicInfo(catalogName, dbName, tblName, tableType);
        })
                .orElse(null);
    }

    public List<String> listPartitionNames(String catalogName, String dbName, String tableName,
                                           ConnectorMetadataRequestContext requestContext) {
        Optional<ConnectorMetadata> connectorMetadata = getOptionalMetadata(catalogName);
        ImmutableSet.Builder<String> partitionNames = ImmutableSet.builder();
        if (connectorMetadata.isPresent()) {
            try {
                connectorMetadata.get().listPartitionNames(dbName, tableName, requestContext).forEach(partitionNames::add);
            } catch (Exception e) {
                LOG.error("Failed to listPartitionNames on [{}.{}]", catalogName, dbName, e);
                throw e;
            }
        }
        return ImmutableList.copyOf(partitionNames.build());
    }

    /**
     * List partition names by partition values, The partition values are in the same order as the partition columns,
     * it used for get partial partition names from hms/glue
     * <p>
     * For example:
     * SQL ： select dt,hh,mm from tbl where hh = '12' and mm = '30';
     * the partition columns are [dt,hh,mm]
     * the partition values should be [empty,'12','30']
     */
    public List<String> listPartitionNamesByValue(String catalogName, String dbName, String tableName,
                                                  List<Optional<String>> partitionValues) {
        Optional<ConnectorMetadata> connectorMetadata = getOptionalMetadata(catalogName);
        ImmutableSet.Builder<String> partitionNames = ImmutableSet.builder();
        if (connectorMetadata.isPresent()) {
            try {
                connectorMetadata.get().listPartitionNamesByValue(dbName, tableName, partitionValues).
                        forEach(partitionNames::add);
            } catch (Exception e) {
                LOG.error("Failed to listPartitionNamesByValue on [{}.{}]", catalogName, dbName, e);
                throw e;
            }
        }
        return ImmutableList.copyOf(partitionNames.build());
    }

    public Optional<List<String>> listPartitionNamesByFilter(String catalogName, String dbName, String tableName,
                                                             String filter) {
        Optional<ConnectorMetadata> connectorMetadata = getOptionalMetadata(catalogName);
        if (connectorMetadata.isEmpty()) {
            return Optional.empty();
        }
        try {
            return connectorMetadata.get().listPartitionNamesByFilter(dbName, tableName, filter);
        } catch (Exception e) {
            LOG.warn("Failed to listPartitionNamesByFilter on [{}.{}.{}] with filter [{}], " +
                    "falling back to listPartitionNames", catalogName, dbName, tableName, filter, e);
            return Optional.empty();
        }
    }

    public Statistics getTableStatisticsFromInternalStatistics(Table table, Map<ColumnRefOperator, Column> columns,
                                                               boolean queryTriggerAnalyzeEnabled) {
        Statistics.Builder statistics = Statistics.builder();

        List<ColumnRefOperator> requiredColumnRefs = new ArrayList<>();
        List<ColumnRefOperator> variantPathRefs = new ArrayList<>();
        for (ColumnRefOperator colRef : columns.keySet()) {
            if (colRef.getHints().contains(VariantPathRewriteRule.COLUMN_REF_HINT)
                    && StatisticUtils.variantPathBase(table, columns.get(colRef).getName()) != null) {
                variantPathRefs.add(colRef);
                continue;
            }
            if (!MetadataScanStatsSources.canHaveAnalyzedStatistics(table, colRef)) {
                statistics.addColumnStatistic(colRef, ColumnStatistic.unknown());
                continue;
            }
            requiredColumnRefs.add(colRef);
        }

        List<String> columnNames = requiredColumnRefs.stream().map(col -> columns.get(col).getName()).collect(
                Collectors.toList());
        List<ConnectorTableColumnStats> columnStatisticList = GlobalStateMgr.getCurrentState().getStatisticStorage()
                .getConnectorTableStatistics(table, columnNames, queryTriggerAnalyzeEnabled);

        Map<String, Histogram> histogramStatistics =
                GlobalStateMgr.getCurrentState().getStatisticStorage().getConnectorHistogramStatistics(table, columnNames);

        for (int i = 0; i < requiredColumnRefs.size(); ++i) {
            ColumnRefOperator columnRef = requiredColumnRefs.get(i);
            ConnectorTableColumnStats connectorTableColumnStats;
            if (histogramStatistics.containsKey(columnRef.getName())) {
                // add histogram to column statistic
                Histogram histogram = histogramStatistics.get(columnRef.getName());
                connectorTableColumnStats = new ConnectorTableColumnStats(
                        ColumnStatistic.buildFrom(columnStatisticList.get(i).getColumnStatistic()).
                                setHistogram(histogram).build(),
                        columnStatisticList.get(i).getRowCount(), columnStatisticList.get(i).getUpdateTime());
            } else {
                connectorTableColumnStats = columnStatisticList.get(i);
            }
            if (connectorTableColumnStats != null) {
                statistics.addColumnStatistic(columnRef, connectorTableColumnStats.getColumnStatistic());
                if (!connectorTableColumnStats.isUnknown()) {
                    double rowCount = Double.isNaN(statistics.getOutputRowCount()) ? connectorTableColumnStats.getRowCount()
                            : Math.max(statistics.getOutputRowCount(), connectorTableColumnStats.getRowCount());
                    statistics.setOutputRowCount(rowCount);
                }
            }
        }
        addVariantPathStatistics(table, columns, variantPathRefs, queryTriggerAnalyzeEnabled, statistics);
        // Histograms keep the counts of the rows the collection read: the scan statistics policy scales them once, to
        // the row count it chooses for the scan.
        return statistics.setStatsSource(Statistics.StatsSource.ANALYZE).build();
    }

    // The columns the VARIANT path rewrite makes for paths (data.id) read the statistics ANALYZE collected for the
    // path, when enable_external_variant_path_statistics is on. They are loaded on their own: a path is collected by
    // the query trigger only with the automatic collection of subfield statistics. A path is collected as a string
    // (get_variant_string), so a column that reads it as another type keeps only its NDV and nulls.
    private static void addVariantPathStatistics(Table table, Map<ColumnRefOperator, Column> columns,
                                                 List<ColumnRefOperator> refs, boolean queryTriggerAnalyzeEnabled,
                                                 Statistics.Builder statistics) {
        if (refs.isEmpty()) {
            return;
        }
        if (!Config.enable_external_variant_path_statistics) {
            refs.forEach(ref -> statistics.addColumnStatistic(ref, ColumnStatistic.unknown()));
            return;
        }
        List<String> names = refs.stream().map(ref -> columns.get(ref).getName()).collect(Collectors.toList());
        List<ConnectorTableColumnStats> pathStatistics = GlobalStateMgr.getCurrentState().getStatisticStorage()
                .getConnectorTableStatistics(table, names,
                        queryTriggerAnalyzeEnabled && Config.enable_external_subfield_statistics_auto_collection);
        for (int i = 0; i < refs.size(); i++) {
            ConnectorTableColumnStats path = i < pathStatistics.size() ? pathStatistics.get(i) : null;
            if (path == null || path.isUnknown()) {
                statistics.addColumnStatistic(refs.get(i), ColumnStatistic.unknown());
                continue;
            }
            ColumnStatistic statistic = path.getColumnStatistic();
            if (!refs.get(i).getType().isStringType()) {
                statistic = ColumnStatistic.buildFrom(statistic).setMinValue(Double.NEGATIVE_INFINITY)
                        .setMaxValue(Double.POSITIVE_INFINITY).setMinString(null).setMaxString(null)
                        .setHistogram(null).build();
            }
            statistics.addColumnStatistic(refs.get(i), statistic);
            double rowCount = Double.isNaN(statistics.getOutputRowCount()) ? path.getRowCount()
                    : Math.max(statistics.getOutputRowCount(), path.getRowCount());
            statistics.setOutputRowCount(rowCount);
        }
    }

    public Statistics getTableStatistics(OptimizerContext session,
                                         String catalogName,
                                         Table table,
                                         Map<ColumnRefOperator, Column> columns,
                                         List<PartitionKey> partitionKeys,
                                         ScalarOperator predicate,
                                         long limit,
                                         TvrVersionRange versionRange) {
        long estimateId = estimateId();
        ScanStatsRequest request = new ScanStatsRequest(session, catalogName, table, columns, partitionKeys,
                predicate, limit, versionRange).withEstimateId(estimateId);
        ScanStatsSources sources = scanStatsSources();
        // A query dump records what each source answered for this scan, so a replay plans it from the same answers.
        RecordingScanStatsSources recording = session != null && session.getDumpInfo() != null
                && !CatalogMgr.isInternalCatalog(catalogName) ? new RecordingScanStatsSources(sources, request) : null;
        ScanStatsResult result = scanStatsPolicy.estimate(request, recording != null ? recording : sources,
                StatisticUtils.statisticTableBlackListCheck(table.getId()));
        if (recording != null) {
            session.getDumpInfo().addExternalScanStatistics(table, recording.record());
        }
        if (!result.decisions().isEmpty()) {
            recordDecisions(estimateId, catalogName, table, result, predicate);
        }
        if (LOG.isDebugEnabled()) {
            LOG.debug("statistics of {}.{}: {}", catalogName, table.getName(), result.decisions());
        }
        if (result.usedAnalyze()) {
            scanStatsDump.captureAnalyzedColumnRowCounts(session, catalogName, table, columns);
        }
        // The dump records the table version's statistics, not the scan's: statistics refined with the scan's
        // partition conjuncts would have them applied again by a replay (that plans with the table's row count).
        scanStatsDump.captureTableStatistics(session, catalogName, table, result.tableStatistics());
        return result.scanStatistics();
    }

    // The statistics sources of external table scans: the statistics storage and the catalogs' connectors. A query
    // dump replay answers them from the dump instead.
    protected ScanStatsSources scanStatsSources() {
        return new MetadataScanStatsSources(this);
    }

    // A statement-wide number for one estimate, shared by its decisions and its file-source trace. The retries of a
    // statement keep the tracer, so the number keeps growing instead of reusing the keys of the previous attempt.
    // Beyond MAX_ESTIMATE_TRACE_ENTRIES the profile keeps no per-estimate detail: the fixed keys are overwritten and
    // the omitted count grows, so a query planning many scans cannot grow the profile without bound.
    private static long estimateId() {
        if (!Tracers.isSetTraceModule(Tracers.Module.EXTERNAL) || !Tracers.isSetTraceMode(Tracers.Mode.VARS)) {
            return 0;
        }
        long id = Tracers.nextStatementSequence();
        if (id > MAX_ESTIMATE_TRACE_ENTRIES) {
            Tracers.count(Tracers.Module.EXTERNAL, "ScanStats.estimates.omitted", 1);
            return 0;
        }
        return id;
    }

    // The same reasons as the debug log, on the query trace. A query can estimate several scans (a join of two
    // external tables, the same table twice): each decision set goes under its own key, with its table, so one does
    // not overwrite another.
    private static void recordDecisions(long estimateId, String catalogName, Table table, ScanStatsResult result,
                                        ScalarOperator predicate) {
        if (!Tracers.isSetTraceModule(Tracers.Module.EXTERNAL) || !Tracers.isSetTraceMode(Tracers.Mode.VARS)) {
            return;
        }
        String key = estimateId > 0 ? "ScanStats.estimates." + estimateId + ".decisions"
                : "ScanStats.decisions";
        Tracers.record(Tracers.Module.EXTERNAL, key,
                catalogName + "." + table.getName() + ": " + String.join(" | ", result.decisions())
                        + describeAppliedConjuncts(predicate, result.scanStatistics()));
    }

    // Which conjuncts of the scan predicate the chosen row count already includes, and which the optimizer still has
    // to estimate: a wrong estimate comes from one of the two. Each list is cut, as an IN list can hold any number of
    // values.
    @VisibleForTesting
    static String describeAppliedConjuncts(ScalarOperator predicate, Statistics statistics) {
        if (predicate == null || statistics == null) {
            return "";
        }
        List<ScalarOperator> reported =
                statistics.hasReportedAppliedConjuncts() ? statistics.getAppliedConjuncts() : List.of();
        Map<Boolean, List<ScalarOperator>> conjuncts = Utils.extractConjuncts(predicate).stream()
                .collect(Collectors.partitioningBy(reported::contains));
        return " | applied: " + StringUtils.abbreviate(conjuncts.get(true).toString(), MAX_TRACED_CONJUNCTS_LENGTH)
                + " | not applied: "
                + StringUtils.abbreviate(conjuncts.get(false).toString(), MAX_TRACED_CONJUNCTS_LENGTH);
    }

    public Statistics getTableStatistics(OptimizerContext session,
                                         String catalogName,
                                         Table table,
                                         Map<ColumnRefOperator, Column> columns,
                                         List<PartitionKey> partitionKeys,
                                         ScalarOperator predicate) {
        return getTableStatistics(session, catalogName, table, columns, partitionKeys, predicate, -1,
                TvrTableSnapshot.empty());
    }

    public Set<DeleteFile> getDeleteFiles(IcebergTable table, Long snapshotId, ScalarOperator predicate, FileContent content) {
        Optional<ConnectorMetadata> connectorMetadata = getOptionalMetadata(table.getCatalogName());
        if (connectorMetadata.isPresent()) {
            try {
                return connectorMetadata.get().getDeleteFiles(table, snapshotId, predicate, content);
            } catch (Exception e) {
                LOG.error("Failed to get delete files on catalog [{}], table [{}]", table.getCatalogName(), table, e);
                throw e;
            }
        }
        return new HashSet<>();
    }

    public List<RemoteFileInfo> getRemoteFiles(Table table, GetRemoteFilesParams params) {
        Optional<ConnectorMetadata> connectorMetadata = getOptionalMetadata(table.getCatalogName());
        if (connectorMetadata.isPresent()) {
            try {
                return connectorMetadata.get().getRemoteFiles(table, params);
            } catch (Exception e) {
                LOG.error("Failed to list remote file's metadata on catalog [{}], table [{}]", table.getCatalogName(), table, e);
                throw e;
            }
        }
        return new ArrayList<>();
    }

    public RemoteFileInfoSource getRemoteFilesAsync(Table table, GetRemoteFilesParams params) {
        Optional<ConnectorMetadata> connectorMetadata = getOptionalMetadata(table.getCatalogName());
        if (connectorMetadata.isPresent()) {
            try {
                return connectorMetadata.get().getRemoteFilesAsync(table, params);
            } catch (Exception e) {
                LOG.error("Failed to list remote file's metadata on catalog [{}], table [{}]", table.getCatalogName(), table, e);
                throw e;
            }
        }
        return RemoteFileInfoDefaultSource.EMPTY;
    }

    public List<PartitionInfo> getPartitions(String catalogName, Table table, List<String> partitionNames) {
        Optional<ConnectorMetadata> connectorMetadata = getOptionalMetadata(catalogName);
        if (connectorMetadata.isPresent()) {
            try {
                return connectorMetadata.get().getPartitions(table, partitionNames);
            } catch (Exception e) {
                LOG.error("Failed to get partitions on catalog [{}], table [{}]", catalogName, table, e);
                throw e;
            }
        }
        return new ArrayList<>();
    }

    /**
     * Get partition info at a specific snapshot identified by the request context.
     */
    public List<PartitionInfo> getPartitions(String catalogName, Table table, List<String> partitionNames,
                                             ConnectorMetadataRequestContext requestContext) {
        Optional<ConnectorMetadata> connectorMetadata = getOptionalMetadata(catalogName);
        if (connectorMetadata.isPresent()) {
            try {
                return connectorMetadata.get().getPartitions(table, partitionNames, requestContext);
            } catch (Exception e) {
                LOG.error("Failed to get partitions on catalog [{}], table [{}]", catalogName, table, e);
                throw e;
            }
        }
        return new ArrayList<>();
    }

    public SerializedMetaSpec getSerializedMetaSpec(String catalogName, String dbName, String tableName, long snapshotId,
                                                    String serializedPredicate, MetadataTableType type) {
        Optional<ConnectorMetadata> connectorMetadata = getOptionalMetadata(catalogName);
        if (connectorMetadata.isPresent()) {
            try {
                return connectorMetadata.get().getSerializedMetaSpec(dbName, tableName, snapshotId, serializedPredicate, type);
            } catch (Exception e) {
                LOG.error("Failed to get remote meta splits on catalog [{}], table [{}.{}]", catalogName, dbName, tableName, e);
                throw e;
            }
        }
        return null;
    }

    public void refreshTable(String catalogName, String srDbName, Table table,
                             List<String> partitionNames, boolean onlyCachedPartitions) {
        Optional<ConnectorMetadata> connectorMetadata = getOptionalMetadata(catalogName);
        connectorMetadata.ifPresent(metadata -> metadata.refreshTable(srDbName, table, partitionNames, onlyCachedPartitions));
    }

    /**
     * See {@link ConnectorMetadata#invalidateTableForRead}. Goes through the query-level metadata when there is a
     * query, so what this query already cached about the table is dropped along with the catalog's cache.
     */
    public void invalidateTableForRead(String catalogName, String srDbName, Table table) {
        Optional<ConnectorMetadata> connectorMetadata = getOptionalMetadata(catalogName);
        connectorMetadata.ifPresent(metadata -> metadata.invalidateTableForRead(srDbName, table));
    }

    /**
     * See {@link ConnectorMetadata#invalidateCachedTable}.
     */
    public void invalidateCachedTable(String catalogName, String dbName, String tableName) {
        Optional<ConnectorMetadata> connectorMetadata = getOptionalMetadata(catalogName);
        connectorMetadata.ifPresent(metadata -> metadata.invalidateCachedTable(dbName, tableName));
    }

    /**
     * See {@link ConnectorMetadata#supportsRefreshTableByName}.
     */
    public boolean supportsRefreshTableByName(String catalogName) {
        return getOptionalMetadata(catalogName).map(ConnectorMetadata::supportsRefreshTableByName).orElse(false);
    }

    /**
     * See {@link ConnectorMetadata#refreshTableByName}.
     */
    public boolean refreshTableByName(String catalogName, String dbName, String tableName) {
        return getOptionalMetadata(catalogName)
                .map(metadata -> metadata.refreshTableByName(dbName, tableName)).orElse(false);
    }

    public void finishSink(String catalogName, String dbName, String tableName,
                           List<TSinkCommitInfo> sinkCommitInfos, String branch) {
        Optional<ConnectorMetadata> connectorMetadata = getOptionalMetadata(catalogName);
        connectorMetadata.ifPresent(metadata -> {
            try {
                metadata.finishSink(dbName, tableName, sinkCommitInfos, branch);
            } catch (StarRocksConnectorException e) {
                LOG.error("table sink commit failed", e);
                throw new StarRocksConnectorException(e.getMessage());
            }
        });
    }

    public void finishSink(String catalogName, String dbName, String tableName,
                           List<TSinkCommitInfo> sinkCommitInfos, String branch, Object extra) {
        finishSink(catalogName, dbName, tableName, sinkCommitInfos, branch, extra, null);
    }

    public void finishSink(String catalogName, String dbName, String tableName,
                           List<TSinkCommitInfo> sinkCommitInfos, String branch, Object extra,
                           ConnectContext context) {
        Optional<ConnectorMetadata> connectorMetadata = getOptionalMetadata(catalogName);
        connectorMetadata.ifPresent(metadata -> {
            try {
                metadata.finishSink(dbName, tableName, sinkCommitInfos, branch, extra, context);
            } catch (StarRocksConnectorException e) {
                LOG.error("table sink commit failed", e);
                throw e;
            }
        });
    }

    public void abortSink(String catalogName, String dbName, String tableName, List<TSinkCommitInfo> sinkCommitInfos) {
        Optional<ConnectorMetadata> connectorMetadata = getOptionalMetadata(catalogName);
        connectorMetadata.ifPresent(metadata -> {
            try {
                metadata.abortSink(dbName, tableName, sinkCommitInfos);
            } catch (StarRocksConnectorException e) {
                LOG.error("table sink abort failed", e);
                throw new StarRocksConnectorException(e.getMessage());
            }
        });
    }

    public void abortSink(String catalogName, Table table, String dbName, String tableName,
                          List<TSinkCommitInfo> sinkCommitInfos) {
        getOptionalMetadata(catalogName).ifPresent(metadata -> metadata.abortSink(table, dbName, tableName,
                sinkCommitInfos));
    }

    public void abortSink(String catalogName, String dbName, String tableName, List<TSinkCommitInfo> sinkCommitInfos,
                          Object extra, ConnectContext context) {
        Optional<ConnectorMetadata> connectorMetadata = getOptionalMetadata(catalogName);
        connectorMetadata.ifPresent(metadata -> {
            try {
                metadata.abortSink(dbName, tableName, sinkCommitInfos, extra, context);
            } catch (StarRocksConnectorException e) {
                LOG.error("table sink abort failed", e);
                throw e;
            }
        });
    }

    public Optional<Procedure> getProcedure(String catalogName, String dbName, String procedureName) {
        Optional<ConnectorMetadata> connectorMetadata = getOptionalMetadata(catalogName);
        return connectorMetadata.map(metadata -> metadata.getProcedure(DatabaseTableName.of(dbName, procedureName)));
    }

    public void callProcedure(CallProcedureStatement stmt, ConnectContext context) {
        Procedure procedure = stmt.getProcedure();
        if (procedure == null) {
            throw new StarRocksConnectorException("Procedure not found: %s", stmt.getQualifiedName());
        }
        procedure.execute(context, stmt.getAnalyzedArguments());
    }
}
