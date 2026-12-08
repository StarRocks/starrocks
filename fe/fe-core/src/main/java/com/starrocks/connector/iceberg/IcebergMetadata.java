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

package com.starrocks.connector.iceberg;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Strings;
import com.google.common.base.Throwables;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.hash.Hashing;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.IcebergView;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.catalog.constraint.ForeignKeyConstraint;
import com.starrocks.catalog.constraint.UniqueConstraint;
import com.starrocks.common.AlreadyExistsException;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReport;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.common.Pair;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.Version;
import com.starrocks.common.profile.Timer;
import com.starrocks.common.profile.Tracers;
import com.starrocks.common.tvr.TvrDeltaStats;
import com.starrocks.common.tvr.TvrTableDelta;
import com.starrocks.common.tvr.TvrTableDeltaTrait;
import com.starrocks.common.tvr.TvrTableSnapshot;
import com.starrocks.common.tvr.TvrVersionRange;
import com.starrocks.common.util.DateUtils;
import com.starrocks.common.util.DebugUtil;
import com.starrocks.common.util.PropertyAnalyzer;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.connector.ConnectorMetadata;
import com.starrocks.connector.ConnectorMetadataRequestContext;
import com.starrocks.connector.ConnectorProperties;
import com.starrocks.connector.ConnectorTableVersion;
import com.starrocks.connector.ConnectorType;
import com.starrocks.connector.ConnectorViewDefinition;
import com.starrocks.connector.DatabaseTableName;
import com.starrocks.connector.DelegatingConnectorMetadata;
import com.starrocks.connector.GetRemoteFilesParams;
import com.starrocks.connector.HdfsEnvironment;
import com.starrocks.connector.MetaPreparationItem;
import com.starrocks.connector.PartitionCastPredicatePruner;
import com.starrocks.connector.PartitionInfo;
import com.starrocks.connector.PartitionUtil;
import com.starrocks.connector.PlanMode;
import com.starrocks.connector.PredicateSearchKey;
import com.starrocks.connector.Procedure;
import com.starrocks.connector.RemoteFileInfo;
import com.starrocks.connector.RemoteFileInfoDefaultSource;
import com.starrocks.connector.RemoteFileInfoSource;
import com.starrocks.connector.RemoteMetaSplit;
import com.starrocks.connector.SerializedMetaSpec;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.iceberg.cost.IcebergMetricsReporter;
import com.starrocks.connector.iceberg.cost.IcebergStatisticProvider;
import com.starrocks.connector.iceberg.io.IcebergCachingFileIO;
import com.starrocks.connector.iceberg.io.IcebergFairPlanningExecutor;
import com.starrocks.connector.iceberg.io.IcebergPlanningIoStats;
import com.starrocks.connector.iceberg.procedure.IcebergProcedureRegistry;
import com.starrocks.connector.iceberg.procedure.RewriteDataFilesProcedure;
import com.starrocks.connector.metadata.MetadataTableType;
import com.starrocks.connector.share.iceberg.IcebergTablePayload;
import com.starrocks.connector.share.iceberg.SerializableTable;
import com.starrocks.connector.statistics.StatisticsUtils;
import com.starrocks.connector.statistics.TableChangesSince;
import com.starrocks.credential.CloudConfiguration;
import com.starrocks.metric.ConnectorMetricsMgr;
import com.starrocks.metric.MetricRepo;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.ShowResultSet;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.AlterClause;
import com.starrocks.sql.ast.AlterTableOperationClause;
import com.starrocks.sql.ast.AlterTableStmt;
import com.starrocks.sql.ast.AlterViewStmt;
import com.starrocks.sql.ast.CreateTableStmt;
import com.starrocks.sql.ast.CreateViewStmt;
import com.starrocks.sql.ast.DropTableStmt;
import com.starrocks.sql.ast.ListPartitionDesc;
import com.starrocks.sql.ast.PartitionDesc;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.TableRenameClause;
import com.starrocks.sql.ast.TruncateTablePartitionStmt;
import com.starrocks.sql.ast.TruncateTableStmt;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.ExternalScanPredicates;
import com.starrocks.sql.optimizer.rule.transformation.ListPartitionPruner;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.sql.optimizer.statistics.scan.PartitionStatsPlan;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsRequest;
import com.starrocks.statistic.AnalyzeMgr;
import com.starrocks.statistic.StatisticUtils;
import com.starrocks.system.ComputeNode;
import com.starrocks.thrift.TIcebergDataFile;
import com.starrocks.thrift.TIcebergFileContent;
import com.starrocks.thrift.TSinkCommitInfo;
import com.starrocks.type.DateType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.VarcharType;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.BaseFileScanTask;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.DeleteFiles;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.HistoryEntry;
import org.apache.iceberg.IncrementalAppendScan;
import org.apache.iceberg.IsolationLevel;
import org.apache.iceberg.ManifestContent;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.MetricsModes;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionSpecParser;
import org.apache.iceberg.ReplacePartitions;
import org.apache.iceberg.RewriteFiles;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Scan;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.SnapshotUpdate;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.StarRocksIcebergTableScan;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.encryption.StarRocksKeyMetadata;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Binder;
import org.apache.iceberg.expressions.Evaluator;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.ExpressionParser;
import org.apache.iceberg.expressions.ExpressionUtil;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.Projections;
import org.apache.iceberg.expressions.ResidualEvaluator;
import org.apache.iceberg.expressions.StrictMetricsEvaluator;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.metrics.CounterResult;
import org.apache.iceberg.metrics.MetricsContext;
import org.apache.iceberg.metrics.ScanMetricsResult;
import org.apache.iceberg.metrics.ScanReport;
import org.apache.iceberg.metrics.TimerResult;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.PropertyUtil;
import org.apache.iceberg.util.SerializationUtil;
import org.apache.iceberg.util.SnapshotUtil;
import org.apache.iceberg.view.View;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.starrocks.catalog.Table.TableType.ICEBERG;
import static com.starrocks.common.profile.Tracers.Module.EXTERNAL;
import static com.starrocks.connector.ColumnTypeConverter.fromIcebergType;
import static com.starrocks.connector.PartitionUtil.createPartitionKeyWithType;
import static com.starrocks.connector.iceberg.IcebergApiConverter.filterManifests;
import static com.starrocks.connector.iceberg.IcebergApiConverter.mayHaveEqualityDeletes;
import static com.starrocks.connector.iceberg.IcebergApiConverter.parsePartitionFields;
import static com.starrocks.connector.iceberg.IcebergApiConverter.toIcebergApiSchema;
import static com.starrocks.connector.iceberg.IcebergUtil.checkFileFormatSupportedDelete;
import static com.starrocks.server.CatalogMgr.ResourceMappingCatalog.isResourceMappingCatalog;
import static java.util.Comparator.comparing;
import static org.apache.iceberg.TableProperties.DEFAULT_WRITE_METRICS_MODE_DEFAULT;
import static org.apache.iceberg.TableProperties.DELETE_ISOLATION_LEVEL;
import static org.apache.iceberg.TableProperties.DELETE_ISOLATION_LEVEL_DEFAULT;
import static org.apache.iceberg.TableProperties.ENCRYPTION_DEK_LENGTH;
import static org.apache.iceberg.TableProperties.ENCRYPTION_DEK_LENGTH_DEFAULT;
import static org.apache.iceberg.TableProperties.ENCRYPTION_TABLE_KEY;
import static org.apache.iceberg.TableProperties.MERGE_ISOLATION_LEVEL;
import static org.apache.iceberg.TableProperties.MERGE_ISOLATION_LEVEL_DEFAULT;
import static org.apache.iceberg.TableProperties.UPDATE_ISOLATION_LEVEL;
import static org.apache.iceberg.TableProperties.UPDATE_ISOLATION_LEVEL_DEFAULT;

public class IcebergMetadata implements ConnectorMetadata {
    // Adjacent row-group splits of a data file are merged into one scan range only up to this size.
    private static final long SMALL_SPLIT_MERGE_SIZE = 4L * 1024 * 1024;

    private static final Logger LOG = LogManager.getLogger(IcebergMetadata.class);
    // Bounds the commit-time manifest reads that share the planning executor with scans.
    private static final int MAX_OTHER_SPEC_MANIFEST_READERS = 8;
    private static final long CLOSE_WARN_DELAY_SECONDS = 60;

    public static final String LOCATION_PROPERTY = "location";
    public static final String FILE_FORMAT = "file_format";
    public static final String COMPRESSION_CODEC = "compression_codec";
    public static final String COMMENT = "comment";
    public static final String ENGINE_NAME = "engine-name";
    public static final String ENGINE_VERSION = "engine-version";
    public static final String STARROCKS_USER = "starrocks_user";

    private final String catalogName;
    // Storage I/O of this query on Iceberg tables (this metadata lives as long as the query): a scan's planning under
    // "catalog.db.table#<scan node id>", the phases it took over under ".../TableLoad" and ".../Optimizer"; "#-1/<phase>"
    // holds a table's I/O until its first scan plans.
    private final Map<String, IcebergPlanningIoStats> planningIoStats = new ConcurrentHashMap<>();
    private static final String IO_PHASE_TABLE_LOAD = "TableLoad";
    private static final String IO_PHASE_OPTIMIZER = "Optimizer";
    private final HdfsEnvironment hdfsEnvironment;
    private final IcebergCatalog icebergCatalog;
    private final IcebergStatisticProvider statisticProvider = new IcebergStatisticProvider();

    private final Map<TableIdentifier, org.apache.iceberg.Table> tables = new ConcurrentHashMap<>();
    // The tables the catalog serves now, loaded once per query for the single-split metadata table scans
    private final Map<TableIdentifier, org.apache.iceberg.Table> uncachedTables = new ConcurrentHashMap<>();
    // Owned by MetadataMgr's per-query ConnectorMetadata; removeQueryMetadata invokes clear at planning/execution end.
    private final Map<TableIdentifier, View> views = new ConcurrentHashMap<>();
    private final Map<String, Database> databases = new ConcurrentHashMap<>();
    private final Map<PredicateSearchKey, List<FileScanTask>> splitTasks = new ConcurrentHashMap<>();
    private final Set<PredicateSearchKey> scannedTables = new HashSet<>();
    private final Set<PredicateSearchKey> preparedTables = ConcurrentHashMap.newKeySet();

    private final Map<IcebergRemoteFileInfoSourceKey, RemoteFileInfoSource> remoteFileInfoSources = new ConcurrentHashMap<>();

    // FileScanTaskSchema -> Pair<schema_string, partition_string>
    private final Map<FileScanTaskSchema, Pair<String, String>> fileScanTaskSchemas = new ConcurrentHashMap<>();
    private final ExecutorService jobPlanningExecutor;
    private final IcebergCatalogProperties catalogProperties;
    private final ConnectorProperties properties;
    private final IcebergProcedureRegistry procedureRegistry;

    // Commit queue manager for serializing Iceberg commits to avoid optimistic locking conflicts
    private final IcebergCommitQueueManager commitQueueManager;

    public IcebergMetadata(String catalogName, HdfsEnvironment hdfsEnvironment, IcebergCatalog icebergCatalog,
                           ExecutorService jobPlanningExecutor,
                           IcebergCatalogProperties catalogProperties) {
        this(catalogName, hdfsEnvironment, icebergCatalog, jobPlanningExecutor,
                catalogProperties, new ConnectorProperties(ConnectorType.ICEBERG), new IcebergProcedureRegistry(),
                null);
    }

    /** The catalog this metadata reads through; a {@link CachingIcebergCatalog} when metadata caching is on. */
    public IcebergCatalog getIcebergCatalog() {
        return icebergCatalog;
    }

    public IcebergMetadata(String catalogName, HdfsEnvironment hdfsEnvironment, IcebergCatalog icebergCatalog,
                           ExecutorService jobPlanningExecutor,
                           IcebergCatalogProperties catalogProperties, ConnectorProperties properties,
                           IcebergProcedureRegistry procedureRegistry) {
        this(catalogName, hdfsEnvironment, icebergCatalog, jobPlanningExecutor,
                catalogProperties, properties, procedureRegistry, null);
    }

    public IcebergMetadata(String catalogName, HdfsEnvironment hdfsEnvironment, IcebergCatalog icebergCatalog,
                           ExecutorService jobPlanningExecutor,
                           IcebergCatalogProperties catalogProperties, ConnectorProperties properties,
                           IcebergProcedureRegistry procedureRegistry, IcebergCommitQueueManager commitQueueManager) {
        this.catalogName = catalogName;
        this.hdfsEnvironment = hdfsEnvironment;
        this.icebergCatalog = icebergCatalog;
        this.jobPlanningExecutor = jobPlanningExecutor;
        this.catalogProperties = catalogProperties;
        this.properties = properties;
        this.procedureRegistry = procedureRegistry;

        // Use the shared commit queue manager from IcebergConnector if provided.
        // When null (e.g., for testing or backwards compatibility), fall back to direct commit without queueing.
        this.commitQueueManager = commitQueueManager;
        if (commitQueueManager != null) {
            LOG.info("IcebergMetadata using shared commit queue manager for catalog {}", catalogName);
        } else {
            LOG.info("IcebergMetadata will use direct commit (no queue) for catalog {}", catalogName);
        }
    }

    @Override
    public Table.TableType getTableType() {
        return ICEBERG;
    }

    @Override
    public List<String> listDbNames(ConnectContext context) {
        return icebergCatalog.listAllDatabases(context);
    }

    @Override
    public void createDb(ConnectContext context, String dbName, Map<String, String> properties) throws AlreadyExistsException {
        if (dbExists(context, dbName)) {
            throw new AlreadyExistsException("Database Already Exists");
        }

        icebergCatalog.createDB(context, dbName, properties);
    }

    @Override
    public void dropDb(ConnectContext context, String dbName, boolean isForceDrop) throws MetaNotFoundException {
        context.getCurrentWarehouseName();

        if (listTableNames(context, dbName).size() != 0) {
            throw new StarRocksConnectorException("Database %s not empty", dbName);
        }

        icebergCatalog.dropDB(context, dbName);
        databases.remove(dbName);
    }

    @Override
    public Database getDb(ConnectContext context, String dbName) {
        if (databases.containsKey(dbName)) {
            return databases.get(dbName);
        }
        Database db;
        try {
            db = icebergCatalog.getDB(context, dbName);
        } catch (NoSuchNamespaceException e) {
            LOG.error("Database {} not found", dbName, e);
            return null;
        }

        databases.put(dbName, db);
        return db;
    }

    @Override
    public List<String> listTableNames(ConnectContext context, String dbName) {
        return icebergCatalog.listTables(context, dbName);
    }

    @Override
    public boolean createTable(ConnectContext context, CreateTableStmt stmt) throws DdlException {
        String dbName = stmt.getDbName();
        String tableName = stmt.getTableName();

        Schema schema = toIcebergApiSchema(stmt.getColumns());
        Map<String, String> properties = stmt.getProperties() == null ? new HashMap<>() :
                new HashMap<>(stmt.getProperties());
        // identifier fields belong to the schema, not the table properties
        String identifierFields = properties.remove(IcebergApiConverter.IDENTIFIER_FIELDS);
        if (identifierFields != null) {
            schema = IcebergApiConverter.withIdentifierFields(schema, identifierFields);
        }
        PartitionDesc partitionDesc = stmt.getPartitionDesc();
        if (partitionDesc != null && !(partitionDesc instanceof ListPartitionDesc)) {
            throw new DdlException("Only list partition is supported for iceberg table");
        }
        PartitionSpec partitionSpec = parsePartitionFields(schema, (ListPartitionDesc) partitionDesc);
        String tableLocation = properties.get(LOCATION_PROPERTY);
        String comment = stmt.getComment();
        if (comment != null && !comment.isEmpty()) {
            properties.put(COMMENT, comment);
        }
        Map<String, String> createTableProperties = IcebergApiConverter.rebuildCreateTableProperties(properties);
        // checked after the rebuild, so SR aliases are checked under the native key they resolve to
        createTableProperties.forEach(IcebergApiConverter::checkWriteProperty);
        SortOrder sortOrder = IcebergApiConverter.toIcebergSortOrder(schema, stmt.getOrderByElements());

        return icebergCatalog.createTable(context, dbName, tableName, schema, partitionSpec, tableLocation,
                sortOrder, createTableProperties);
    }

    @Override
    public void createView(ConnectContext context, CreateViewStmt stmt) throws DdlException {
        String dbName = stmt.getDbName();
        String viewName = stmt.getTable();

        Database db = getDb(new ConnectContext(), stmt.getDbName());
        if (db == null) {
            ErrorReport.reportDdlException(ErrorCode.ERR_BAD_DB_ERROR, dbName);
        }

        if (getView(context, dbName, viewName) != null) {
            if (stmt.isSetIfNotExists()) {
                LOG.info("create view[{}] which already exists", viewName);
                return;
            } else if (stmt.isReplace()) {
                LOG.info("view {} already exists, need to replace it", viewName);
            } else {
                ErrorReport.reportDdlException(ErrorCode.ERR_TABLE_EXISTS_ERROR, viewName);
            }
        }

        ConnectorViewDefinition viewDefinition = ConnectorViewDefinition.fromCreateViewStmt(stmt);
        icebergCatalog.createView(context, catalogName, viewDefinition, stmt.isReplace());
    }

    @Override
    public void alterView(ConnectContext context, AlterViewStmt stmt) throws StarRocksException {
        String dbName = stmt.getDbName();
        String viewName = stmt.getTable();

        Database db = getDb(new ConnectContext(), stmt.getDbName());
        if (db == null) {
            ErrorReport.reportDdlException(ErrorCode.ERR_BAD_DB_ERROR, dbName);
        }
        if (getView(context, dbName, viewName) == null) {
            ErrorReport.reportSemanticException(ErrorCode.ERR_BAD_TABLE_ERROR, dbName + "." + viewName);
        }

        ConnectorViewDefinition viewDefinition = ConnectorViewDefinition.fromAlterViewStmt(stmt);
        View currentView = icebergCatalog.getView(context, dbName, viewName);
        if (!stmt.getProperties().isEmpty() || stmt.isAlterDialect()) {
            icebergCatalog.alterView(context, currentView, viewDefinition);
        } else {
            throw new DdlException("ALTER VIEW <viewName> AS is not supported. Use CREATE OR REPLACE VIEW instead");
        }
    }

    @Override
    public ShowResultSet alterTable(ConnectContext context, AlterTableStmt stmt) throws StarRocksException {
        String dbName = stmt.getDbName();
        String tableName = stmt.getTableName();
        org.apache.iceberg.Table table = icebergCatalog.getTable(context, dbName, tableName);

        if (table == null) {
            String tableNameStr;
            if (dbName != null && tableName != null) {
                tableNameStr = dbName + "." + tableName;
            } else if (tableName != null) {
                tableNameStr = tableName;
            } else {
                tableNameStr = "unknown";
            }
            throw new StarRocksConnectorException("Failed to load iceberg table: " + tableNameStr);
        }

        IcebergAlterTableExecutor executor = new IcebergAlterTableExecutor(stmt, table, icebergCatalog, context, hdfsEnvironment);
        // A rename drops the old name, and the new one too: this FE or a peer may still cache a table that had it
        // before, dropped by another engine
        Optional<String> newTableName = renamedTo(stmt);
        ShowResultSet resultSet;
        try {
            resultSet = executor.execute();
        } catch (Exception e) {
            // The change may have been applied although the statement fails: when the commit state is unknown, as in
            // truncateTable, and after any failed rename, which is no commit and is never reported as unknown (a REST
            // catalog that applied it and answered 5xx fails the call with a RESTException). indexOfType, unlike
            // Throwables.getCausalChain, does not throw on a cause loop and replace e.
            if (newTableName.isPresent() || ExceptionUtils.indexOfType(e, CommitStateUnknownException.class) >= 0) {
                LOG.warn("ALTER TABLE {}.{}.{} failed but may have been applied, dropping the cached table",
                        catalogName, dbName, tableName, e);
                invalidateCachedTableEverywhere(dbName, tableName);
                newTableName.ifPresent(name -> invalidateCachedTableEverywhere(dbName, name));
            }
            throw e;
        }

        synchronized (this) {
            tables.remove(TableIdentifier.of(dbName, tableName));
            newTableName.ifPresent(name -> tables.remove(TableIdentifier.of(dbName, name)));
            try {
                icebergCatalog.refreshTable(dbName, tableName, context, jobPlanningExecutor);
            } catch (Exception exception) {
                LOG.error("Failed to refresh caching iceberg table.");
                icebergCatalog.invalidateCache(dbName, tableName);
            }
        }
        // Schema and property changes, branches and tags, and the table procedures (rollback, cherry-pick,
        // expire snapshots, ...) all commit new table metadata.
        notifyOthersFeTableAltered(stmt, dbName, tableName);
        newTableName.ifPresent(name -> notifyOthersFeTableAltered(stmt, dbName, name));
        return resultSet;
    }

    // The background refresh always, as the fallback for a peer the wait misses or skips (a timeout of 0 or less),
    // and the wait for the other FEs, unless the statement committed only through finishSink, which already waited
    private void notifyOthersFeTableAltered(AlterTableStmt stmt, String dbName, String tableName) {
        if (commitsOnlyThroughSink(stmt)) {
            asyncRefreshOthersFeMetadataCache(dbName, tableName);
        } else {
            notifyOthersFeTableChanged(dbName, tableName);
        }
    }

    private static Optional<String> renamedTo(AlterTableStmt stmt) {
        return stmt.getAlterClauseList().stream()
                .filter(TableRenameClause.class::isInstance)
                .map(clause -> ((TableRenameClause) clause).getNewTableName())
                .findFirst();
    }

    // rewrite_data_files commits through finishSink, which has already told the other FEs: do not wait for them twice
    private static boolean commitsOnlyThroughSink(AlterTableStmt stmt) {
        List<AlterClause> clauses = stmt.getAlterClauseList();
        return !clauses.isEmpty() && clauses.stream().allMatch(clause -> clause instanceof AlterTableOperationClause op
                && op.getTableProcedure() instanceof RewriteDataFilesProcedure);
    }

    @Override
    public void truncateTable(TruncateTableStmt truncateTableStmt, ConnectContext context) {
        String dbName = truncateTableStmt.getDbName();
        String tableName = truncateTableStmt.getTblName();
        org.apache.iceberg.Table table = icebergCatalog.getTable(context, dbName, tableName);

        if (table == null) {
            throw new StarRocksConnectorException(
                    "Failed to load iceberg table: " + truncateTableStmt.getTblRef().toString());
        }

        if (truncateTableStmt instanceof TruncateTablePartitionStmt) {
            throw new StarRocksConnectorException("Iceberg table partition truncate is not supported: %s.%s",
                    dbName, tableName);
        }

        DeleteFiles deleteFiles = table.newDelete().deleteFromRowFilter(Expressions.alwaysTrue());
        updateCommitInfo(deleteFiles, context);
        boolean shouldInvalidateCache = true;
        try {
            deleteFiles.commit();
        } catch (UncheckedIOException | ValidationException | CommitFailedException | CommitStateUnknownException e) {
            shouldInvalidateCache = e instanceof CommitStateUnknownException;
            LOG.error("Failed to truncate iceberg table: {}.{}", dbName, tableName, e);
            throw new StarRocksConnectorException(
                    String.format("Failed to truncate iceberg table: %s.%s", dbName, tableName), e);
        } finally {
            if (shouldInvalidateCache) {
                invalidateCacheAfterCommit(dbName, tableName);
                notifyOthersFeTableChanged(dbName, tableName);
            }
        }
    }

    public static void updateCommitInfo(SnapshotUpdate update, ConnectContext context) {
        updateCommitInfo(update, "StarRocks",
                GlobalStateMgr.getCurrentState().getNodeMgr().getMySelf().getFeVersion(),
                context.getCurrentUserIdentity() != null ?
                        context.getCurrentUserIdentity().getUser() : "None");
    }

    public static void updateCommitInfo(SnapshotUpdate update, String engineName, String engineVersion, String user) {
        update.set(ENGINE_NAME, engineName);
        update.set(ENGINE_VERSION, engineVersion);
        update.set(STARROCKS_USER, user);
    }

    /**
     * Check if the delete can be performed using metadata operations only.
     * This is possible when:
     * 1. The delete expression selects entire partitions, OR
     * 2. The delete expression matches all rows in candidate files (based on file statistics)
     *
     * @param table     The Iceberg table
     * @param predicate The delete predicate in ScalarOperator form
     * @return true if metadata-level delete can be used, false otherwise
     */
    @Override
    public boolean canDeleteUsingMetadata(Table table, ScalarOperator predicate) {
        IcebergTable icebergTable = (IcebergTable) table;
        org.apache.iceberg.Table nativeTable = icebergTable.getNativeTable();
        // Use caseSensitive=false to be consistent with StarRocks expression conversion
        boolean caseSensitive = false;

        // Cast-on-string-partition conjuncts (e.g. CAST(c AS DATETIME) = <ts>) cannot be soundly expressed as an
        // Iceberg (string-domain) filter, so they are split out and evaluated StarRocks-side per partition in
        // executeMetadataDelete. Metadata (whole-file) delete stays sound only when every candidate file is
        // entirely matched or entirely unmatched by the whole predicate.
        List<ScalarOperator> conjuncts = Utils.extractConjuncts(predicate);
        ExternalScanPredicates.PartitionResidual residual =
                ExternalScanPredicates.splitStringPartitionCast(conjuncts, identityStringPartitionColumns(icebergTable));
        boolean droppedExists = residual.pushable.size() + residual.residual.size() < conjuncts.size();
        if (droppedExists) {
            // A cast-on-string conjunct references a non-partition column (or a mixed OR): a file may contain
            // both matching and non-matching rows, so it cannot be whole-file deleted -> fall back to row-level.
            return false;
        }
        if (residual.hasResidual()) {
            // Partition values must be readable (no partition-transform evolution) to evaluate the residual, and
            // the pushable part must also be partition level so each file is wholly matched/unmatched; otherwise
            // fall back to row-level delete.
            if (icebergTable.hasPartitionTransformedEvolution()) {
                return false;
            }
            if (!residual.pushable.isEmpty()) {
                // Strict conversion: a non-cast conjunct that cannot be converted/bound must make metadata delete
                // ineligible. Non-strict convert would silently skip it and still return alwaysTrue, so
                // selectsPartitions could wrongly pass and the skipped conjunct would be ignored at execution ->
                // whole-file over-delete. On null (some pushable conjunct is unconvertible) fall back to row-level.
                Expression pushableExpr = new ScalarOperatorToIcebergExpr().convertStrict(residual.pushable,
                        new ScalarOperatorToIcebergExpr.IcebergContext(nativeTable.schema().asStruct()));
                if (pushableExpr == null || !ExpressionUtil.selectsPartitions(pushableExpr, nativeTable, caseSensitive)) {
                    return false;
                }
            }
            // The residual is evaluated against each partition value at execution time. A non-deterministic
            // function (rand(), uuid(), ...) only materializes per row at execution and never folds to a constant,
            // so executeMetadataDelete could evaluate nothing and silently delete nothing. Such predicates must be
            // evaluated per row -> fall back to row-level delete.
            for (ScalarOperator conjunct : residual.residual) {
                if (Utils.hasNonDeterministicFunc(conjunct)) {
                    return false;
                }
            }
            // Whole predicate is partition level and deterministic; the matching partitions are deleted
            // file-by-file in executeMetadataDelete after StarRocks-side residual evaluation.
            return true;
        }

        // Convert ScalarOperator to Iceberg Expression
        Expression deleteExpr = convertScalarOperatorToIcebergExpr(predicate, nativeTable.schema());
        if (deleteExpr == null) {
            return false;
        }

        // First check: does the expression select entire partitions?
        if (ExpressionUtil.selectsPartitions(deleteExpr, nativeTable, caseSensitive)) {
            return true;
        }

        // Second check: scan candidate files and verify all rows match using file statistics
        TableScan scan = nativeTable.newScan()
                .filter(deleteExpr)
                .caseSensitive(caseSensitive)
                .includeColumnStats()   // Must include column statistics for evaluation
                .ignoreResiduals();

        // Close the iterator too: closing only the iterable does not stop the planning workers of some scans
        // (e.g. REST server-side planning) when the loop exits early.
        try (CloseableIterable<FileScanTask> tasks = scan.planFiles();
                CloseableIterator<FileScanTask> taskIterator = tasks.iterator()) {
            StrictMetricsEvaluator metricsEvaluator =
                    new StrictMetricsEvaluator(nativeTable.schema(), deleteExpr, caseSensitive);

            while (taskIterator.hasNext()) {
                FileScanTask task = taskIterator.next();
                DataFile file = task.file();
                PartitionSpec spec = task.spec();

                // Check 1: strict partition projection matches
                Evaluator evaluator = new Evaluator(
                        spec.partitionType(),
                        Projections.strict(spec, caseSensitive).project(deleteExpr));
                boolean partitionMatches = evaluator.eval(file.partition());

                // Check 2: file statistics indicate all rows match
                boolean metricsMatch = metricsEvaluator.eval(file);

                // Must satisfy at least one condition, otherwise cannot use metadata delete
                if (!partitionMatches && !metricsMatch) {
                    return false;
                }
            }
            // All files can be deleted via metadata operation
            return true;
        } catch (IOException e) {
            LOG.warn("Failed to evaluate files for metadata delete", e);
            return false;
        }
    }

    /**
     * Execute metadata-level delete using Iceberg's DeleteFiles API.
     * This method is used for DELETE operations that can be performed without
     * generating position delete files, when the delete expression matches
     * entire partitions or all rows in candidate files.
     *
     * @param table     The Iceberg table
     * @param predicate The delete predicate in ScalarOperator form
     * @param context   The connect context for audit info
     */
    @Override
    public void executeMetadataDelete(Table table, ScalarOperator predicate, ConnectContext context) {
        IcebergTable icebergTable = (IcebergTable) table;
        org.apache.iceberg.Table nativeTbl = icebergTable.getNativeTable();
        String dbName = icebergTable.getCatalogDBName();
        String tableName = icebergTable.getCatalogTableName();

        long startMs = System.currentTimeMillis();
        String deleteType = "metadata";

        // Cast-on-string-partition conjuncts cannot be expressed as a sound Iceberg filter; evaluate them
        // StarRocks-side per partition and delete matching files individually. Anything else keeps the existing
        // row-filter delete. canDeleteUsingMetadata guarantees the whole predicate is partition level here.
        List<ScalarOperator> conjuncts = Utils.extractConjuncts(predicate);
        ExternalScanPredicates.PartitionResidual residual =
                ExternalScanPredicates.splitStringPartitionCast(conjuncts, identityStringPartitionColumns(icebergTable));

        DeleteFiles deleteFiles = nativeTbl.newDelete();
        String deleteDesc;
        if (residual.hasResidual()) {
            // This branch enumerates the files to delete (and skips the commit when nothing matches) from
            // nativeTbl, which is served from a cross-query cache and can lag the real table until the cache is
            // next refreshed (lazily on access, or by the periodic background refresh controlled by
            // background_refresh_metadata_interval_millis). Refresh so files appended by an external writer since
            // the handle was cached are not silently left behind; the row-filter branch below needs no refresh
            // because its DeleteFiles.commit() re-applies the filter against a refreshed snapshot internally.
            try {
                nativeTbl.refresh();
            } catch (Exception e) {
                ConnectorMetricsMgr.increaseDeleteTotalFail(ConnectorMetricsMgr.CONNECTOR_ICEBERG, e, deleteType);
                ConnectorMetricsMgr.increaseDeleteDurationMs(ConnectorMetricsMgr.CONNECTOR_ICEBERG,
                        System.currentTimeMillis() - startMs, deleteType);
                throw new StarRocksConnectorException("Failed to refresh Iceberg table %s.%s before metadata delete: %s",
                        dbName, tableName, e.getMessage());
            }
            if (icebergTable.hasPartitionTransformedEvolution()) {
                // Defensive: canDeleteUsingMetadata should have returned false; never silently mis-delete.
                ConnectorMetricsMgr.increaseDeleteTotalFail(ConnectorMetricsMgr.CONNECTOR_ICEBERG,
                        "Cannot metadata-delete cast-on-string-partition predicate under partition evolution", deleteType);
                ConnectorMetricsMgr.increaseDeleteDurationMs(ConnectorMetricsMgr.CONNECTOR_ICEBERG,
                        System.currentTimeMillis() - startMs, deleteType);
                throw new StarRocksConnectorException("Cannot metadata-delete a cast-on-string-partition predicate on " +
                        "partition-transform-evolved table %s.%s", dbName, tableName);
            }
            // Strict conversion, consistent with canDeleteUsingMetadata: an unconvertible pushable conjunct must
            // not be silently dropped (that would ignore it and over-delete). canDeleteUsingMetadata already
            // guarantees non-null here; guard defensively.
            Expression pushableExpr = new ScalarOperatorToIcebergExpr().convertStrict(residual.pushable,
                    new ScalarOperatorToIcebergExpr.IcebergContext(nativeTbl.schema().asStruct()));
            if (pushableExpr == null) {
                ConnectorMetricsMgr.increaseDeleteTotalFail(ConnectorMetricsMgr.CONNECTOR_ICEBERG,
                        "Unconvertible pushable predicate for metadata delete", deleteType);
                ConnectorMetricsMgr.increaseDeleteDurationMs(ConnectorMetricsMgr.CONNECTOR_ICEBERG,
                        System.currentTimeMillis() - startMs, deleteType);
                throw new StarRocksConnectorException("Cannot metadata-delete on %s.%s: pushable predicate is not " +
                        "convertible to an Iceberg expression", dbName, tableName);
            }
            int matchedFiles = 0;
            try (CloseableIterable<FileScanTask> tasks = nativeTbl.newScan()
                    .filter(pushableExpr).caseSensitive(false).ignoreResiduals().planFiles();
                    CloseableIterator<FileScanTask> taskIterator = tasks.iterator()) {
                while (taskIterator.hasNext()) {
                    FileScanTask task = taskIterator.next();
                    if (PartitionCastPredicatePruner.partitionDefinitelyMatches(residual.residual,
                            icebergPartitionValues(task, icebergTable, false))) {
                        deleteFiles.deleteFile(task.file());
                        matchedFiles++;
                    }
                }
            } catch (IOException e) {
                ConnectorMetricsMgr.increaseDeleteTotalFail(ConnectorMetricsMgr.CONNECTOR_ICEBERG, e, deleteType);
                ConnectorMetricsMgr.increaseDeleteDurationMs(ConnectorMetricsMgr.CONNECTOR_ICEBERG,
                        System.currentTimeMillis() - startMs, deleteType);
                throw new StarRocksConnectorException("Failed to plan files for metadata delete on %s.%s: %s",
                        dbName, tableName, e.getMessage());
            }
            if (matchedFiles == 0) {
                // No partition matched the residual -> nothing to delete; do not commit an empty snapshot.
                ConnectorMetricsMgr.increaseDeleteTotalSuccess(ConnectorMetricsMgr.CONNECTOR_ICEBERG, deleteType);
                ConnectorMetricsMgr.increaseDeleteDurationMs(ConnectorMetricsMgr.CONNECTOR_ICEBERG,
                        System.currentTimeMillis() - startMs, deleteType);
                LOG.info("Metadata delete on {}.{} matched no partitions; nothing deleted", dbName, tableName);
                return;
            }
            deleteDesc = "cast-on-string-partition residual, matchedFiles=" + matchedFiles;
        } else {
            // Convert ScalarOperator to Iceberg Expression
            Expression deleteExpr = convertScalarOperatorToIcebergExpr(predicate, nativeTbl.schema());
            if (deleteExpr == null) {
                ConnectorMetricsMgr.increaseDeleteTotalFail(ConnectorMetricsMgr.CONNECTOR_ICEBERG,
                        "Failed to convert predicate to Iceberg expression", deleteType);
                ConnectorMetricsMgr.increaseDeleteDurationMs(ConnectorMetricsMgr.CONNECTOR_ICEBERG,
                        System.currentTimeMillis() - startMs, deleteType);
                throw new StarRocksConnectorException("Failed to convert predicate to Iceberg expression");
            }
            deleteFiles.deleteFromRowFilter(deleteExpr);
            deleteDesc = deleteExpr.toString();
        }

        // Set engine info and user for audit
        updateCommitInfo(deleteFiles, context);

        boolean commitStateUnknown = false;
        try {
            deleteFiles.commit();
            LOG.info("Successfully executed metadata delete on {}.{}, delete: {}",
                    dbName, tableName, deleteDesc);

            // Get deleted rows and bytes from snapshot summary
            Snapshot newSnapshot = nativeTbl.currentSnapshot();
            if (newSnapshot != null && newSnapshot.summary() != null) {
                Map<String, String> summary = newSnapshot.summary();
                long deletedRows = Long.parseLong(
                        summary.getOrDefault(SnapshotSummary.DELETED_RECORDS_PROP, "0"));
                long deletedBytes = Long.parseLong(
                        summary.getOrDefault(SnapshotSummary.REMOVED_FILE_SIZE_PROP, "0"));
                ConnectorMetricsMgr.increaseDeleteTotalSuccess(ConnectorMetricsMgr.CONNECTOR_ICEBERG, deleteType);
                ConnectorMetricsMgr.increaseDeleteRows(ConnectorMetricsMgr.CONNECTOR_ICEBERG, deletedRows, deleteType);
                ConnectorMetricsMgr.increaseDeleteBytes(ConnectorMetricsMgr.CONNECTOR_ICEBERG, deletedBytes, deleteType);
            } else {
                ConnectorMetricsMgr.increaseDeleteTotalSuccess(ConnectorMetricsMgr.CONNECTOR_ICEBERG, deleteType);
            }
        } catch (UncheckedIOException | ValidationException | CommitFailedException | CommitStateUnknownException e) {
            LOG.error("Failed to execute metadata delete on {}.{}", dbName, tableName, e);
            ConnectorMetricsMgr.increaseDeleteTotalFail(ConnectorMetricsMgr.CONNECTOR_ICEBERG, e, deleteType);
            // The delete may have been applied: drop the cached table everywhere, as truncateTable does
            commitStateUnknown = e instanceof CommitStateUnknownException;
            throw new StarRocksConnectorException(
                    String.format("Failed to execute metadata delete on %s.%s", dbName, tableName), e);
        } finally {
            ConnectorMetricsMgr.increaseDeleteDurationMs(ConnectorMetricsMgr.CONNECTOR_ICEBERG,
                    System.currentTimeMillis() - startMs, deleteType);
            // After the duration is recorded, as on success: the wait for the other FEs is not part of the delete
            if (commitStateUnknown) {
                invalidateCachedTableEverywhere(dbName, tableName);
            }
        }

        invalidateCachedTableEverywhere(dbName, tableName);
    }

    private void invalidateCachedTableEverywhere(String dbName, String tableName) {
        invalidateCacheAfterCommit(dbName, tableName);
        notifyOthersFeTableChanged(dbName, tableName);
    }

    /**
     * Helper method to convert ScalarOperator to Iceberg Expression.
     * Returns null if conversion fails.
     */
    private Expression convertScalarOperatorToIcebergExpr(ScalarOperator predicate, Schema schema) {
        if (predicate == null) {
            return Expressions.alwaysTrue();
        }
        ScalarOperatorToIcebergExpr.IcebergContext icebergContext =
                new ScalarOperatorToIcebergExpr.IcebergContext(schema.asStruct());
        return new ScalarOperatorToIcebergExpr().convertStrict(Collections.singletonList(predicate), icebergContext);
    }

    @Override
    public void dropTable(ConnectContext context, DropTableStmt stmt) {
        Table icebergTable;
        try {
            icebergTable = getTable(new ConnectContext(), stmt.getDbName(), stmt.getTableName());
        } catch (StarRocksConnectorException | NotFoundException e) {
            // DROP VIEW must not remove a table's entry; it is also authorized against views, not tables.
            if (stmt.isView() || !isMetadataFileMissing(e)
                    || !isTableMetadataMissing(stmt.getDbName(), stmt.getTableName())) {
                throw e;
            }
            // Iceberg tolerates this on drop: HiveCatalog#dropTable still removes the catalog entry when the
            // metadata cannot be read. Never purge here, the table's files are unknown without its metadata.
            LOG.warn("Metadata of iceberg table {}.{} is missing, only dropping the catalog entry",
                    stmt.getDbName(), stmt.getTableName(), e);
            icebergCatalog.dropTable(context, stmt.getDbName(), stmt.getTableName(), false);
            tables.remove(TableIdentifier.of(stmt.getDbName(), stmt.getTableName()));
            dropNameKeyedStatistics(stmt.getDbName(), stmt.getTableName());
            notifyOthersFeTableChanged(stmt.getDbName(), stmt.getTableName());
            return;
        }

        if (icebergTable != null && icebergTable.isIcebergView()) {
            icebergCatalog.dropView(context, stmt.getDbName(), stmt.getTableName());
            return;
        }

        if (icebergTable == null) {
            return;
        }

        icebergCatalog.dropTable(context, stmt.getDbName(), stmt.getTableName(), stmt.isForceDrop());
        tables.remove(TableIdentifier.of(stmt.getDbName(), stmt.getTableName()));
        StatisticUtils.dropStatisticsAfterDropTable(icebergTable);
        // Otherwise the other FEs keep serving the dropped table, and a table re-created under its name
        notifyOthersFeTableChanged(stmt.getDbName(), stmt.getTableName());
    }

    /**
     * Iceberg raises {@link NotFoundException} only for a file that is really absent, so an unreadable one
     * (permission, connectivity) keeps propagating: that table's metadata may be intact and dropping its entry
     * would orphan the data. The cause chain is walked because {@link CachingIcebergCatalog#getTable} wraps
     * load failures into a {@link StarRocksConnectorException}.
     */
    private static boolean isMetadataFileMissing(Throwable throwable) {
        return Throwables.getCausalChain(throwable).stream().anyMatch(t -> t instanceof NotFoundException);
    }

    /**
     * {@link #getTable} also analyzes the table properties, which loads the tables a foreign key constraint
     * refers to ({@link PropertyAnalyzer#analyzeForeignKeyConstraint}). Confirm the missing file is this
     * table's own, or a healthy table would lose its catalog entry over a broken neighbour.
     */
    private boolean isTableMetadataMissing(String dbName, String tableName) {
        try {
            icebergCatalog.getTable(new ConnectContext(), dbName, tableName);
            return false;
        } catch (Exception e) {
            return isMetadataFileMissing(e);
        }
    }

    /**
     * Drops what is reachable by name, so that a table recreated under this name does not inherit a broken
     * table's leftovers. Data goes with the metadata describing it:
     * {@link AnalyzeMgr#clearStatisticFromExternalDroppedTable} finds leftovers through the basic stats
     * metadata, so dropping that alone would strand the rows for good. The rest is keyed by the table UUID,
     * unreachable without the missing metadata and never mistaken for a recreated table's own statistics.
     */
    private void dropNameKeyedStatistics(String dbName, String tableName) {
        IcebergCatalogType catalogType = icebergCatalog.getIcebergCatalogType();
        if (catalogType == IcebergCatalogType.HIVE_CATALOG || catalogType == IcebergCatalogType.GLUE_CATALOG) {
            // getTable() lower cases the names of these catalogs before the statistics get keyed by them
            dbName = dbName.toLowerCase();
            tableName = tableName.toLowerCase();
        }

        AnalyzeMgr analyzeMgr = GlobalStateMgr.getCurrentState().getAnalyzeMgr();
        analyzeMgr.dropExternalBasicStatsMetaAndData(catalogName, dbName, tableName);
        analyzeMgr.dropExternalHistogramStatsMetaAndData(catalogName, dbName, tableName);
        analyzeMgr.dropAnalyzeJob(catalogName, dbName, tableName);
    }

    public void updateTableProperty(Database db, IcebergTable icebergTable) {
        Map<String, String> properties = new HashMap(icebergTable.getNativeTable().properties());
        List<UniqueConstraint> uniqueConstraints = PropertyAnalyzer.analyzeUniqueConstraint(properties, db, icebergTable);
        icebergTable.setUniqueConstraints(uniqueConstraints);
        List<ForeignKeyConstraint> foreignKeyConstraints =
                PropertyAnalyzer.analyzeForeignKeyConstraint(properties, db, icebergTable);
        icebergTable.setForeignKeyConstraints(foreignKeyConstraints);
    }

    @Override
    public Table getTable(ConnectContext context, String dbName, String tblName) {
        TableIdentifier identifier = TableIdentifier.of(dbName, tblName);

        try {
            IcebergCatalogType catalogType = icebergCatalog.getIcebergCatalogType();
            // Hive/Glue catalog table name is case-insensitive, normalize it to lower case
            String normalizedDbName = dbName;
            String normalizedTblName = tblName;
            if (catalogType == IcebergCatalogType.HIVE_CATALOG || catalogType == IcebergCatalogType.GLUE_CATALOG) {
                normalizedDbName = dbName.toLowerCase();
                normalizedTblName = tblName.toLowerCase();
            }
            org.apache.iceberg.Table icebergTable;
            if (tables.containsKey(identifier)) {
                icebergTable = tables.get(identifier);
            } else {
                if (!views.isEmpty() && canReuseView(context) && views.containsKey(identifier)) {
                    return getView(context, dbName, tblName, identifier);
                }
                // Loading reads the table metadata file: storage I/O of this table, given to its first scan.
                try (IcebergPlanningIoStats.Scope ignored =
                        enterTableIo(normalizedDbName, normalizedTblName, IO_PHASE_TABLE_LOAD);
                        Timer ignoredTimer = Tracers.watchScope(EXTERNAL, "ICEBERG.loadTable")) {
                    icebergTable = icebergCatalog.getTable(context, dbName, tblName);
                }
            }
            dbName = normalizedDbName;
            tblName = normalizedTblName;
            Database db = getDb(context, dbName);
            IcebergTable table =
                    IcebergApiConverter.toIcebergTable(icebergTable, catalogName, dbName, tblName, catalogType.name());
            tables.put(identifier, icebergTable);
            updateTableProperty(db, table);
            return table;
        } catch (StarRocksConnectorException e) {
            LOG.error("Failed to get iceberg table {}", identifier, e);
            throw e;
        } catch (NoSuchTableException e) {
            return getView(context, dbName, tblName);
        }
    }

    /**
     * Encryption states this connector cannot serve, checked once on the scan path.
     *
     * <p>This used to refuse encrypted tables outright -- {@code encryption.key-id} present, or
     * encryption keys in table metadata, meant "not supported". Reading Parquet Modular Encryption is
     * now implemented, so a blanket refusal would make that support unreachable: the throw sat above
     * every read path, so the scan died here before any key could be recovered.
     *
     * <p>What replaces it is narrower and is the condition that actually matters: a table that
     * <b>declares</b> encryption which the catalog will not <b>enforce</b>. {@code encryption.key-id} is
     * a table property and reaches every catalog, but the {@code EncryptionManager} comes from the
     * catalog's {@code TableOperations}, so the two can disagree -- and when they do, no key can be
     * recovered and the scan must not proceed as though the table were plaintext. See
     * {@link IcebergEncryption}.
     *
     * <p>Deliberately expressed as that state rather than as a property or version test, so a catalog
     * gaining encryption support starts working here with no change.
     */
    static void checkUnsupportedEncryption(org.apache.iceberg.Table icebergTable) {
        IcebergEncryption.checkReadSupported(icebergTable, icebergTable.name());
    }

    public static long getSnapshotIdFromVersion(org.apache.iceberg.Table table, ConnectorTableVersion version) {
        switch (version.getPointerType()) {
            case TEMPORAL:
                return getSnapshotIdFromTemporalVersion(table, version.getConstantOperator());
            case VERSION:
                return getTargetSnapshotIdFromVersion(table, version.getConstantOperator());
            case UNKNOWN:
            default:
                throw new StarRocksConnectorException("Unknown version type %s", version.getPointerType());
        }
    }

    private static long getTargetSnapshotIdFromVersion(org.apache.iceberg.Table table, ConstantOperator version) {
        long snapshotId;
        if (version.getType() == IntegerType.BIGINT) {
            snapshotId = version.getBigint();
        } else if (version.getType() == VarcharType.VARCHAR) {
            String refName = version.getVarchar();
            SnapshotRef ref = table.refs().get(refName);
            if (ref == null) {
                throw new StarRocksConnectorException("Cannot find snapshot with reference name: " + refName);
            }
            snapshotId = ref.snapshotId();
        } else {
            throw new StarRocksConnectorException("Unsupported type for table version: " + version);
        }

        if (table.snapshot(snapshotId) == null) {
            throw new StarRocksConnectorException("Iceberg snapshot ID does not exists: " + snapshotId);
        }
        return snapshotId;
    }

    // Schema bound to the given snapshot. Returns null when it cannot be resolved (e.g. legacy
    // metadata without a per-snapshot schema id), in which case callers keep the current schema.
    public static Schema getSnapshotSchema(org.apache.iceberg.Table table, long snapshotId) {
        Snapshot snapshot = table.snapshot(snapshotId);
        if (snapshot == null || snapshot.schemaId() == null) {
            return null;
        }
        return table.schemas().get(snapshot.schemaId());
    }

    // Partition specs actually referenced by the snapshot's data manifests, keyed by spec id. This is
    // the snapshot's partitioning view (Iceberg plans a snapshot from the specs attached to its
    // manifests), which can differ from the current table spec after partition evolution. Returns null
    // when the snapshot is unresolved. Reads only the manifest list, and only for time-travel reads.
    // The snapshot specs of a time-travel read, bound in the analyzer: the manifest list it reads is the table's
    // TableLoad I/O of this query (the snapshot keeps the list, so no later phase reads it again).
    public static Map<Integer, PartitionSpec> getSnapshotSpecs(IcebergTable icebergTable, long snapshotId) {
        try (IcebergPlanningIoStats.Scope ignored = enterQueryTableLoadIo(icebergTable)) {
            return getSnapshotSpecs(icebergTable.getNativeTable(), snapshotId);
        }
    }

    // The TableLoad I/O scope of a table in the current query's metadata, for callers that do not hold it.
    private static IcebergPlanningIoStats.Scope enterQueryTableLoadIo(IcebergTable icebergTable) {
        ConnectorMetadata metadata = GlobalStateMgr.getCurrentState().getMetadataMgr()
                .getOptionalMetadata(icebergTable.getCatalogName()).orElse(null);
        if (metadata instanceof DelegatingConnectorMetadata delegating) {
            metadata = delegating.delegateFor(icebergTable);
        }
        if (metadata instanceof IcebergMetadata icebergMetadata) {
            return icebergMetadata.enterTableIo(icebergTable.getCatalogDBName(), icebergTable.getCatalogTableName(),
                    IO_PHASE_TABLE_LOAD);
        }
        return IcebergPlanningIoStats.none();
    }

    public static Map<Integer, PartitionSpec> getSnapshotSpecs(org.apache.iceberg.Table table, long snapshotId) {
        Snapshot snapshot = table.snapshot(snapshotId);
        if (snapshot == null) {
            return null;
        }
        // The spec never evolved: the only spec is the snapshot's spec; skip the manifest-list read.
        if (table.specs().size() == 1) {
            return table.specs();
        }
        Map<Integer, PartitionSpec> specsById = new HashMap<>();
        for (ManifestFile manifest : snapshot.dataManifests(table.io())) {
            PartitionSpec spec = table.specs().get(manifest.partitionSpecId());
            if (spec == null) {
                // A referenced spec is missing from the table metadata: treat the snapshot's
                // partitioning as unknown (empty map reads as unpartitioned, the conservative view).
                return Map.of();
            }
            specsById.put(manifest.partitionSpecId(), spec);
        }
        return specsById;
    }

    private static long getSnapshotIdFromTemporalVersion(org.apache.iceberg.Table table, ConstantOperator version) {
        try {
            if (version.getType() != DateType.DATETIME &&
                    version.getType() != DateType.DATE &&
                    version.getType() != VarcharType.VARCHAR) {
                throw new StarRocksConnectorException("Unsupported type for table temporal version: %s." +
                        " You should use timestamp type", version);
            }
            Optional<ConstantOperator> timestampVersion = version.castTo(DateType.DATETIME);
            if (timestampVersion.isEmpty()) {
                throw new StarRocksConnectorException("Unsupported type for table temporal version: %s." +
                        " You should use timestamp type", version);
            }
            LocalDateTime time = timestampVersion.get().getDatetime();
            long epochMillis = Duration.ofSeconds(time.atZone(TimeUtils.getTimeZone().toZoneId()).toEpochSecond()).toMillis();
            return getSnapshotIdAsOfTime(table, epochMillis);
        } catch (Exception e) {
            LOG.error("Invalid temporal version {}", version, e);
            throw new StarRocksConnectorException("Invalid temporal version [%s]", version, e);
        }
    }

    public static long getSnapshotIdAsOfTime(org.apache.iceberg.Table table, long epochMillis) {
        return table.history().stream()
                .filter(logEntry -> logEntry.timestampMillis() <= epochMillis)
                .max(comparing(HistoryEntry::timestampMillis))
                .orElseThrow(() -> new StarRocksConnectorException("No version history table %s at or before %s",
                        table.name(), Instant.ofEpochMilli(epochMillis)))
                .snapshotId();
    }

    public Table getView(ConnectContext context, String dbName, String viewName) {
        return getView(context, dbName, viewName,
                canReuseView(context) ? TableIdentifier.of(dbName, viewName) : null);
    }

    private static boolean canReuseView(ConnectContext context) {
        if (context == null || context.getQueryId() == null) {
            return false;
        }
        var executor = context.getExecutor();
        return executor != null && executor.getParsedStmt() instanceof QueryStatement;
    }

    private Table getView(ConnectContext context, String dbName, String viewName, TableIdentifier identifier) {
        try {
            View icebergView = identifier == null ? null : views.get(identifier);
            boolean cacheHit = icebergView != null;
            if (!cacheHit) {
                icebergView = loadView(context, dbName, viewName);
            }
            IcebergView view;
            try (Timer ignored = Tracers.watchScope(EXTERNAL, "ICEBERG.convertView")) {
                view = IcebergApiConverter.toView(catalogName, dbName, icebergView);
            }
            if (identifier != null && !cacheHit) {
                views.put(identifier, icebergView);
            }
            if (cacheHit) {
                Tracers.count(EXTERNAL, "ICEBERG.viewMetadataCacheHit", 1);
            }
            return view;
        } catch (Exception e) {
            LOG.error("Failed to get iceberg view {}.{}", dbName, viewName, e);
            return null;
        }
    }

    private View loadView(ConnectContext context, String dbName, String viewName) {
        try (Timer ignored = Tracers.watchScope(EXTERNAL, "ICEBERG.loadView")) {
            return icebergCatalog.getView(context, dbName, viewName);
        }
    }

    @Override
    public TvrTableSnapshot getCurrentTvrSnapshot(String dbName, Table table) {
        IcebergTable icebergTable = (IcebergTable) table;
        return TvrTableSnapshot.of(Optional.ofNullable(currentSnapshotOrFail(icebergTable)).map(Snapshot::snapshotId));
    }

    @Override
    public List<TvrTableDeltaTrait> listTableDeltaTraits(String dbName, Table table,
                                                         TvrTableSnapshot fromSnapshotExclusive,
                                                         TvrTableSnapshot toSnapshotInclusive) {
        if (fromSnapshotExclusive.equals(toSnapshotInclusive)) {
            return Collections.emptyList();
        }
        // fromSnapshotExclusive can be empty, but toSnapshotInclusive must have a valid snapshot ID
        final Long fromSnapshotIdExclusive = fromSnapshotExclusive.isEmpty() ? null : fromSnapshotExclusive.getSnapshotId();
        final long toSnapshotIdInclusive =
                toSnapshotInclusive.end().orElseThrow(() -> new StarRocksConnectorException(
                        "toSnapshotInclusive must have a valid snapshot ID"));
        final IcebergTable icebergTable = (IcebergTable) table;
        final org.apache.iceberg.Table nativeTable = icebergTable.getNativeTable();

        if (fromSnapshotIdExclusive != null &&
                !SnapshotUtil.isParentAncestorOf(nativeTable, toSnapshotIdInclusive, fromSnapshotIdExclusive)) {
            throw new StarRocksConnectorException(
                    "Starting snapshot (exclusive) %s is not a parent ancestor of end snapshot %s",
                    fromSnapshotIdExclusive, toSnapshotIdInclusive);
        }

        long lastSnapshotId = toSnapshotIdInclusive;

        final List<TvrTableDeltaTrait> tvrDeltaTraits = Lists.newArrayList();
        // snapshot from the last to the first
        final Iterable<Snapshot> snapshots = SnapshotUtil.ancestorsBetween(
                toSnapshotIdInclusive, fromSnapshotIdExclusive, nativeTable::snapshot);
        for (Snapshot snapshot : snapshots) {
            // Skip REPLACE (compaction) snapshots - they rewrite files without changing logical data,
            // consistent with Iceberg's IncrementalAppendScan and IncrementalChangelogScan behavior.
            if (DataOperations.REPLACE.equals(snapshot.operation())) {
                // A REPLACE still ends the range preceding it, so it stays a usable boundary for an older
                // delta. Before anything is emitted it would instead strand the range end on a snapshot
                // no delta covers, which the caller reads as a lineage break.
                if (!tvrDeltaTraits.isEmpty()) {
                    lastSnapshotId = snapshot.snapshotId();
                }
                continue;
            }
            long currentSnapshotId = snapshot.snapshotId();
            TvrTableDelta delta = TvrTableDelta.of(currentSnapshotId, lastSnapshotId);
            TvrDeltaStats stats = TvrDeltaStats.of(snapshot);
            if (snapshot.operation() != null && snapshot.operation().equals(DataOperations.APPEND)) {
                tvrDeltaTraits.add(TvrTableDeltaTrait.ofMonotonic(delta, stats));
            } else {
                tvrDeltaTraits.add(TvrTableDeltaTrait.ofRetractable(delta, stats));
            }
            lastSnapshotId = currentSnapshotId;
        }
        if (tvrDeltaTraits.isEmpty()) {
            // Nothing but skipped REPLACEs in range: emit one zero-stats delta spanning it so the caller
            // advances past the compaction. An empty list means "no delta derivable" and fails the refresh.
            return List.of(TvrTableDeltaTrait.ofMonotonic(
                    TvrTableDelta.of(fromSnapshotExclusive.to, toSnapshotInclusive.to), TvrDeltaStats.EMPTY));
        }
        // reserve to ensure the last snapshot is in the last of the collection.
        Collections.reverse(tvrDeltaTraits);
        return tvrDeltaTraits;
    }

    @Override
    public Optional<Long> getVersionCommitTimeMillis(String dbName, Table table, long version) {
        Snapshot snapshot = ((IcebergTable) table).getNativeTable().snapshot(version);
        return snapshot == null ? Optional.empty() : Optional.of(snapshot.timestampMillis());
    }

    @Override
    public TvrVersionRange getTableVersionRange(String dbName, Table table,
                                                Optional<ConnectorTableVersion> startVersion,
                                                Optional<ConnectorTableVersion> endVersion) {
        final IcebergTable icebergTable = (IcebergTable) table;
        Optional<Long> start = startVersion.map(v -> getSnapshotIdFromVersion(icebergTable.getNativeTable(), v));
        Optional<Long> end = endVersion.map(v -> getSnapshotIdFromVersion(icebergTable.getNativeTable(), v));
        if (start.isEmpty() && end.isEmpty()) {
            return TvrTableSnapshot.of(Optional.ofNullable(currentSnapshotOrFail(icebergTable)).map(Snapshot::snapshotId));
        } else {
            return TvrTableDelta.of(start, end);
        }
    }

    // The current snapshot, or null for a table without one. Read it once and check that same read: a failed lazy
    // snapshot load in another query can lose it between two reads of the shared table, and treating a lost current
    // snapshot as an empty table returns wrong results without an error.
    private static Snapshot currentSnapshotOrFail(IcebergTable icebergTable) {
        org.apache.iceberg.Table nativeTable = icebergTable.getNativeTable();
        TableMetadata metadata = nativeTable instanceof HasTableOperations hasOps && hasOps.operations() != null
                ? hasOps.operations().current() : null;
        Snapshot current = metadata != null ? metadata.currentSnapshot() : nativeTable.currentSnapshot();
        if (current == null && metadata != null && metadata.ref(SnapshotRef.MAIN_BRANCH) != null) {
            throw new StarRocksConnectorException("Iceberg table %s.%s.%s lost its current snapshot after a " +
                    "failed snapshot load, please retry", icebergTable.getCatalogName(),
                    icebergTable.getCatalogDBName(), icebergTable.getCatalogTableName());
        }
        return current;
    }

    @Override
    public boolean tableExists(ConnectContext context, String dbName, String tblName) {
        return icebergCatalog.tableExists(context, dbName, tblName);
    }

    @Override
    public List<String> listPartitionNames(String dbName, String tblName, ConnectorMetadataRequestContext requestContext) {
        try (ConnectContext.ContextScope scope = ConnectContext.enterOnlyReadIcebergCacheScope(ConnectContext.get())) {
            Table table = getTable(scope.getContext(), dbName, tblName);
            return icebergCatalog.listPartitionNames((IcebergTable) table, requestContext, jobPlanningExecutor);
        }
    }

    @Override
    public List<RemoteFileInfo> getRemoteFiles(Table table, GetRemoteFilesParams params) {
        String dbName = table.getCatalogDBName();
        String tableName = table.getCatalogTableName();

        PredicateSearchKey key = PredicateSearchKey.of(dbName, tableName, params);

        // Bounded-cost statistics scan (design 2.4): the split cache key ignores the scan caps, so we must
        // neither read it (a cached full split list would defeat early stop) nor write it (a truncated list
        // must never leak into an ordinary query and corrupt its result). Plan a fresh, budget-limited list.
        if (params.hasScanBudget()) {
            List<FileScanTask> boundedTasks = planIcebergScanTasks(key, table, ConnectContext.get(), true);
            return boundedTasks.stream().map(IcebergRemoteFileInfo::new).collect(Collectors.toList());
        }

        triggerIcebergPlanFilesIfNeeded(key, table);
        // Planned now or earlier (statistics may have planned the same request first): record what this scan read.
        publishCachedScanIo(dbName, tableName, params);

        List<FileScanTask> icebergScanTasks = splitTasks.get(key);
        if (icebergScanTasks == null) {
            throw new StarRocksConnectorException("Missing iceberg split task for table:[{}.{}]. predicate:[{}]",
                    dbName, tableName, params.getPredicate());
        }

        return icebergScanTasks.stream().map(IcebergRemoteFileInfo::new).collect(Collectors.toList());
    }

    @Override
    public List<PartitionInfo> getPartitions(Table table, List<String> partitionNames) {
        List<Partition> ans =
                icebergCatalog.getPartitionsByNames((IcebergTable) table, null, partitionNames);
        return new ArrayList<>(ans);
    }

    @Override
    public List<PartitionInfo> getPartitions(Table table, List<String> partitionNames,
                                             ConnectorMetadataRequestContext requestContext) {
        long snapshotId = requestContext.getSnapshotId();
        List<Partition> ans =
                icebergCatalog.getPartitionsByNames((IcebergTable) table, snapshotId, null, partitionNames);
        return new ArrayList<>(ans);
    }

    @Override
    public boolean prepareMetadata(MetaPreparationItem item, Tracers tracers, ConnectContext connectContext) {
        try (IcebergPlanningIoStats.Scope ignored = enterTableIo(item.getTable())) {
            return prepareMetadataInternal(item, tracers, connectContext);
        }
    }

    private boolean prepareMetadataInternal(MetaPreparationItem item, Tracers tracers, ConnectContext connectContext) {
        IcebergTable icebergTable;
        icebergTable = (IcebergTable) item.getTable();
        String dbName = icebergTable.getCatalogDBName();
        String tableName = icebergTable.getCatalogTableName();
        TvrVersionRange versionRange = item.getVersion();
        if (versionRange == null || versionRange.isEmpty()) {
            return true;
        }

        GetRemoteFilesParams params = GetRemoteFilesParams.newBuilder()
                .setPredicate(item.getPredicate())
                .setLimit(item.getLimit())
                .setTableVersionRange(versionRange)
                .build();

        PredicateSearchKey key = PredicateSearchKey.of(dbName, tableName, params);
        if (!preparedTables.add(key)) {
            return true;
        }

        // metadata collect has been triggered by other rules or process if contains
        if (!scannedTables.contains(key)) {
            synchronized (this) {
                try (Timer ignored = Tracers.watchScope(tracers, EXTERNAL, "ICEBERG.prepareTablesNum")) {
                    // Only record the number of tables that need to be prepared in parallel
                }
            }
        }
        if (connectContext == null) {
            connectContext = ConnectContext.get();
        }

        triggerIcebergPlanFilesIfNeeded(key, icebergTable, tracers, connectContext);
        return true;
    }

    @Override
    public SerializedMetaSpec getSerializedMetaSpec(String dbName, String tableName, long snapshotId, String serializedPredicate,
                                                    MetadataTableType metadataTableType) {
        ConnectContext connectContext = ConnectContext.get();
        if (connectContext == null || !connectContext.isMetadataContext()) {
            MetricRepo.COUNTER_ICEBERG_METADATA_TABLE_QUERY_TOTAL
                    .getMetric(metadataTableType.typeString)
                    .increase(1L);
        }

        List<RemoteMetaSplit> remoteMetaSplits = new ArrayList<>();
        IcebergTable icebergTable = (IcebergTable) getTable(new ConnectContext(), dbName, tableName);
        org.apache.iceberg.Table nativeTable = icebergTable.getNativeTable();
        // The tables over all snapshots list a branch written while main has no snapshot yet
        boolean allSnapshots = metadataTableType == MetadataTableType.ALL_DATA_FILES
                || metadataTableType == MetadataTableType.ALL_DELETE_FILES
                || metadataTableType == MetadataTableType.ALL_MANIFESTS
                || metadataTableType == MetadataTableType.ALL_ENTRIES;
        if (snapshotId == -1) {
            Snapshot currentSnapshot = currentSnapshotOrFail(icebergTable);
            if (currentSnapshot == null) {
                if (!allSnapshots) {
                    return IcebergMetaSpec.EMPTY;
                }
            } else {
                snapshotId = currentSnapshot.snapshotId();
            }
        }
        Snapshot snapshot = nativeTable.snapshot(snapshotId);

        Expression predicate = Expressions.alwaysTrue();
        if (!Strings.isNullOrEmpty(serializedPredicate)) {
            predicate = SerializationUtil.deserializeFromBase64(serializedPredicate);
        }

        // The BE scanners of the single-split tables read the snapshots from the table's metadata file. A writer
        // with write.metadata.delete-after-commit may have deleted the file of the cached table, so these tables
        // get the table as the catalog serves it now.
        org.apache.iceberg.Table tableToSerialize = nativeTable;
        if (IcebergMetaSplit.onlyNeedSingleSplit(metadataTableType)) {
            ConnectContext loadContext = connectContext != null ? connectContext : new ConnectContext();
            // All the scans of the table in the query serialize the same metadata version
            tableToSerialize = uncachedTables.computeIfAbsent(TableIdentifier.of(dbName, tableName),
                    id -> icebergCatalog.getTableUncached(loadContext, dbName, tableName));
        }

        FileIO fileIO = tableToSerialize.io();
        if (fileIO instanceof IcebergCachingFileIO) {
            fileIO = ((IcebergCachingFileIO) fileIO).getWrappedIO();
        }

        SerializableTable serializableTable = new SerializableTable(tableToSerialize, fileIO);
        String serializedTable = SerializationUtil.serializeToBase64(serializableTable);
        // The JSON forms a BE of another build reads instead of the Java-serialized ones (rolling upgrade). Only
        // built while some node runs another build than this FE, or always in mode 2 (tests), where it carries no
        // build so that every BE reads it.
        String jsonPayload = null;
        String predicateJson = null;
        int payloadMode = Config.iceberg_metadata_table_payload_mode;
        if (payloadMode == 2 || (payloadMode == 1 && anyNodeOfAnotherBuild())) {
            try {
                jsonPayload = IcebergTablePayload.toJson(serializableTable, payloadMode == 2 ? "" : metadataPayloadBuild());
                predicateJson = jsonPayload == null ? null : ExpressionParser.toJson(predicate);
            } catch (RuntimeException e) {
                // The BE still reads the Java form. Never log the payload: it holds storage credentials.
                LOG.warn("Failed to build the JSON payload of iceberg table {}.{}: {}", dbName, tableName,
                        e.getClass().getSimpleName());
                jsonPayload = null;
                predicateJson = null;
            }
        }

        if (IcebergMetaSplit.onlyNeedSingleSplit(metadataTableType)) {
            return new IcebergMetaSpec(serializedTable, jsonPayload, predicateJson,
                    List.of(IcebergMetaSplit.placeholderSplit()), false);
        }

        if (metadataTableType == MetadataTableType.ENTRIES) {
            // a manifest without live files still has the entries of the files it removed
            for (ManifestFile manifest : snapshot.allManifests(nativeTable.io())) {
                remoteMetaSplits.add(IcebergMetaSplit.from(manifest));
            }
            return new IcebergMetaSpec(serializedTable, jsonPayload, predicateJson, remoteMetaSplits, false);
        }

        if (allSnapshots) {
            // every manifest reachable from any snapshot, once
            Map<String, ManifestFile> manifests = new LinkedHashMap<>();
            for (Snapshot reachable : nativeTable.snapshots()) {
                for (ManifestFile manifest : reachable.allManifests(nativeTable.io())) {
                    manifests.putIfAbsent(manifest.path(), manifest);
                }
            }
            for (ManifestFile manifest : manifests.values()) {
                boolean live = manifest.hasAddedFiles() || manifest.hasExistingFiles();
                boolean data = manifest.content() == ManifestContent.DATA;
                // the files tables list only live files
                if (metadataTableType == MetadataTableType.ALL_ENTRIES
                        || (live && data == (metadataTableType == MetadataTableType.ALL_DATA_FILES))) {
                    remoteMetaSplits.add(IcebergMetaSplit.from(manifest));
                }
            }
            return new IcebergMetaSpec(serializedTable, jsonPayload, predicateJson, remoteMetaSplits, false);
        }

        List<ManifestFile> dataManifests = snapshot.dataManifests(nativeTable.io());

        List<ManifestFile> matchingDataManifests = filterManifests(dataManifests, nativeTable, predicate);
        for (ManifestFile file : matchingDataManifests) {
            remoteMetaSplits.add(IcebergMetaSplit.from(file));
        }

        List<ManifestFile> deleteManifests = snapshot.deleteManifests(nativeTable.io());
        List<ManifestFile> matchingDeleteManifests = filterManifests(deleteManifests, nativeTable, predicate);
        if (metadataTableType == MetadataTableType.FILES || metadataTableType == MetadataTableType.PARTITIONS) {
            for (ManifestFile file : matchingDeleteManifests) {
                remoteMetaSplits.add(IcebergMetaSplit.from(file));
            }
            return new IcebergMetaSpec(serializedTable, jsonPayload, predicateJson, remoteMetaSplits, false);
        }

        boolean loadColumnStats = enableCollectColumnStatistics(ConnectContext.get()) ||
                (!matchingDeleteManifests.isEmpty() && mayHaveEqualityDeletes(snapshot) &&
                        catalogProperties.enableDistributedPlanLoadColumnStatsWithEqDelete());

        return new IcebergMetaSpec(serializedTable, jsonPayload, predicateJson, remoteMetaSplits, loadColumnStats);
    }

    // The build the FE stamps on the JSON form; the BE compares it with its own (jni_scanner.cpp). It is the
    // same VERSION-COMMIT_HASH string a node reports in its heartbeat.
    static String metadataPayloadBuild() {
        return Version.STARROCKS_VERSION + "-" + Version.STARROCKS_COMMIT_HASH;
    }

    // Whether an alive backend or compute node runs another build than this FE (a rolling upgrade), so it may
    // not deserialize the Java form. A node that has not reported its version counts as another build.
    private static boolean anyNodeOfAnotherBuild() {
        String build = metadataPayloadBuild();
        return GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().backendAndComputeNodeStream()
                .filter(ComputeNode::isAlive)
                .anyMatch(node -> !build.equals(node.getVersion()));
    }

    private void triggerIcebergPlanFilesIfNeeded(PredicateSearchKey key, Table table) {
        triggerIcebergPlanFilesIfNeeded(key, table, null, ConnectContext.get());
    }

    private void triggerIcebergPlanFilesIfNeeded(PredicateSearchKey key, Table table,
                                                 Tracers tracers, ConnectContext connectContext) {
        if (!scannedTables.contains(key)) {
            tracers = tracers == null ? Tracers.get() : tracers;
            try (Timer ignored = Tracers.watchScope(tracers, EXTERNAL, "ICEBERG.processSplit." + key)) {
                collectTableStatisticsAndCacheIcebergSplit(key, table, tracers, connectContext);
            }
        }
    }

    public List<PartitionKey> getPrunedPartitions(Table table, ScalarOperator predicate, long limit, TvrVersionRange version) {
        IcebergTable icebergTable = (IcebergTable) table;
        String dbName = icebergTable.getCatalogDBName();
        String tableName = icebergTable.getCatalogTableName();
        if (version == null || version.isEmpty()) {
            return new ArrayList<>();
        }

        GetRemoteFilesParams params = GetRemoteFilesParams.newBuilder()
                .setPredicate(predicate)
                .setLimit(limit)
                .setTableVersionRange(version)
                .build();

        PredicateSearchKey key = PredicateSearchKey.of(dbName, tableName, params);
        triggerIcebergPlanFilesIfNeeded(key, icebergTable);

        List<PartitionKey> partitionKeys = new ArrayList<>();
        List<FileScanTask> icebergSplitTasks = splitTasks.get(key);
        if (icebergSplitTasks == null) {
            throw new StarRocksConnectorException("Missing iceberg split task for table:[{}.{}]. predicate:[{}]",
                    dbName, tableName, predicate);
        }

        Set<List<String>> scannedPartitions = new HashSet<>();
        // Use the read spec so the extracted values, the partition columns, and the evolution check
        // below all derive from the same partitioning view (the snapshot's for time travel).
        PartitionSpec spec = icebergTable.getReadSpec();
        List<Column> partitionColumns = icebergTable.getPartitionColumnsIncludeTransformed();
        boolean existPartitionTransformedEvolution = ((IcebergTable) table).hasPartitionTransformedEvolution();
        for (FileScanTask fileScanTask : icebergSplitTasks) {
            org.apache.iceberg.PartitionData partitionData = (org.apache.iceberg.PartitionData) fileScanTask.file().partition();
            List<String> values = PartitionUtil.getIcebergPartitionValues(
                    spec, partitionData, existPartitionTransformedEvolution);

            if (values.size() != partitionColumns.size()) {
                // ban partition evolution and non-identify column.
                continue;
            }

            if (scannedPartitions.contains(values)) {
                continue;
            } else {
                scannedPartitions.add(values);
            }

            try {
                List<com.starrocks.type.Type> srTypes = new ArrayList<>();
                for (PartitionField partitionField : spec.fields()) {
                    if (partitionField.transform().isVoid()) {
                        continue;
                    }

                    if (!partitionField.transform().isIdentity()) {
                        Type sourceType = spec.schema().findType(partitionField.sourceId());
                        Type resultType = partitionField.transform().getResultType(sourceType);
                        if (resultType == Types.DateType.get()) {
                            resultType = Types.IntegerType.get();
                        }
                        srTypes.add(fromIcebergType(resultType));
                        continue;
                    }

                    srTypes.add(icebergTable.getColumn(icebergTable.getPartitionSourceName(spec.schema(),
                            partitionField)).getType());
                }

                if (existPartitionTransformedEvolution) {
                    srTypes = partitionColumns.stream()
                            .map(Column::getType)
                            .collect(Collectors.toList());
                }

                partitionKeys.add(createPartitionKeyWithType(values, srTypes, table.getType()));
            } catch (Exception e) {
                LOG.error("create partition key failed.", e);
                throw new StarRocksConnectorException("create partition key failed", e);
            }
        }

        return partitionKeys;
    }

    private void collectTableStatisticsAndCacheIcebergSplit(PredicateSearchKey key, Table table, Tracers tracers,
                                                            ConnectContext connectContext) {
        TvrVersionRange tvrVersionRange = key.getVersion();
        // empty table
        if (tvrVersionRange == null || tvrVersionRange.isEmpty()) {
            return;
        }

        List<FileScanTask> icebergScanTasks = planIcebergScanTasks(key, table, connectContext, false);
        splitTasks.put(key, icebergScanTasks);
        scannedTables.add(key);
    }

    // Plans the split list for (predicate, version) once. When applyScanBudget is true the file-scan-task
    // iterator is wrapped with a bounded-cost budget (design 2.4): it stops early once a scan cap is reached,
    // and the caller must NOT cache the (possibly truncated) result. When false this is the ordinary full
    // planning used by the split cache.
    private List<FileScanTask> planIcebergScanTasks(PredicateSearchKey key, Table table,
                                                    ConnectContext connectContext, boolean applyScanBudget) {
        IcebergTable icebergTable = (IcebergTable) table;
        TvrVersionRange tvrVersionRange = key.getVersion();
        if (tvrVersionRange == null || tvrVersionRange.isEmpty()) {
            return Lists.newArrayList();
        }

        GetRemoteFilesParams params = key.getParams();
        // Optional statistics are for the scan ranges only: keep them on the tasks, and collect no table statistics.
        boolean enableCollectColumnStatistics = params.isEnableColumnStats() && !params.isOptionalColumnStats();

        org.apache.iceberg.Table nativeTbl = icebergTable.getNativeTable();
        List<ScalarOperator> scalarOperators = Utils.extractConjuncts(params.getPredicate());
        // Cast-on-string-partition-column conjuncts (e.g. CAST(c AS DATETIME) = <ts>) are pruned unsoundly
        // by Iceberg's native string comparison, so keep them out of the pushed predicate and evaluate them
        // here against each file's partition values (consistent with the backend filter).
        ExternalScanPredicates.PartitionResidual residual = ExternalScanPredicates.splitStringPartitionCast(
                scalarOperators, identityStringPartitionColumns(icebergTable));
        boolean existPartitionTransformedEvolution = icebergTable.hasPartitionTransformedEvolution();
        Expression icebergPredicate = convertPredicate(icebergTable, residual.pushable);

        List<FileScanTask> icebergScanTasks = Lists.newArrayList();
        try (CloseableIterator<FileScanTask> iterator =
                     maybeApplyScanBudget(
                             buildFileScanTaskIterator(icebergTable, icebergPredicate, key, connectContext),
                             applyScanBudget ? params : null)) {
            while (iterator.hasNext()) {
                FileScanTask scanTask = iterator.next();
                if (residual.hasResidual() && !PartitionCastPredicatePruner.partitionMayMatch(residual.residual,
                        icebergPartitionValues(scanTask, icebergTable, existPartitionTransformedEvolution))) {
                    continue;
                }

                FileScanTask icebergSplitScanTask = scanTask;
                if (enableCollectColumnStatistics) {
                    try (Timer ignored = Tracers.watchScope(EXTERNAL, "ICEBERG.buildSplitScanTask")) {
                        icebergSplitScanTask = buildIcebergSplitScanTask(scanTask, icebergPredicate, key);
                    }

                    List<Types.NestedField> fullColumns = nativeTbl.schema().columns();
                    Map<Integer, Type.PrimitiveType> idToTypeMapping = fullColumns.stream()
                            .filter(column -> column.type().isPrimitiveType())
                            .collect(Collectors.toMap(Types.NestedField::fieldId, column -> column.type().asPrimitiveType()));

                    Set<Integer> identityPartitionIds = nativeTbl.spec().fields().stream()
                            .filter(x -> x.transform().isIdentity())
                            .map(PartitionField::sourceId)
                            .collect(Collectors.toSet());

                    List<Types.NestedField> nonPartitionPrimitiveColumns = fullColumns.stream()
                            .filter(column -> !identityPartitionIds.contains(column.fieldId()) &&
                                    column.type().isPrimitiveType())
                            .collect(toImmutableList());

                    try (Timer ignored = Tracers.watchScope(EXTERNAL, "ICEBERG.updateIcebergFileStats")) {
                        statisticProvider.updateIcebergFileStats(
                                icebergTable, scanTask, idToTypeMapping, nonPartitionPrimitiveColumns, key);
                    }
                }
                icebergScanTasks.add(icebergSplitScanTask);
            }
        } catch (IOException e) {
            throw new StarRocksConnectorException("Failed to iter iceberg file scan iterator", e);
        }

        return icebergScanTasks;
    }

    // Wraps a lazy file-scan-task iterator with the bounded-cost statistics-scan budget (design 2.2/2.4).
    // Returns the delegate untouched when there is no active budget, so ordinary reads are unaffected.
    private CloseableIterator<FileScanTask> maybeApplyScanBudget(CloseableIterator<FileScanTask> delegate,
                                                                 GetRemoteFilesParams params) {
        if (params == null || !params.hasScanBudget()) {
            return delegate;
        }
        long filesCap = params.getScanFilesCap();
        return boundedFileScanTaskIterator(delegate, params.getScanBytesCap(), filesCap, params.getScanRowsCap(),
                maxEnumeratedFiles(filesCap, Config.connector_table_analyze_sample_enumeration_ratio));
    }

    // How many tasks a capped statistics scan lists: `ratio` times the files cap, so the share of listed files
    // that is read stays the same when the cap moves. 0 (no limit) without a files cap or a positive ratio.
    static long maxEnumeratedFiles(long filesCap, long ratio) {
        if (filesCap <= 0 || ratio <= 0) {
            return 0;
        }
        return filesCap > Long.MAX_VALUE / ratio ? 0 : filesCap * ratio;
    }

    // Package-private for unit testing. Picks the statistics sample under the bounded-cost scan budget (design
    // 2.2): of every task the planner lists, keep the ones with the smallest file-path hash, just enough to reach
    // the first positive cap (soft cap - the task that trips it is kept). Ranking by hash rather than by listing
    // order spreads the sample over the whole table: listing order follows write order, so a prefix of it is one
    // narrow slice of a table that was written sorted or clustered by some column, and its statistics would be
    // stored as the whole table's. The hash makes the pick repeatable across runs and independent of listing
    // order. The planner is drained - manifests only, no data - and only the kept tasks are held.
    static CloseableIterator<FileScanTask> boundedFileScanTaskIterator(CloseableIterator<FileScanTask> delegate,
                                                                       long bytesCap, long filesCap, long rowsCap) {
        return boundedFileScanTaskIterator(delegate, bytesCap, filesCap, rowsCap, 0);
    }

    // `maxEnumerated` (> 0) bounds the drain: past that many tasks the planner is closed and the sample is
    // picked among the tasks listed so far, so FE planning work stays bounded on a table with very many files,
    // at the price of a sample spread over a listing prefix instead of the whole scope.
    static CloseableIterator<FileScanTask> boundedFileScanTaskIterator(CloseableIterator<FileScanTask> delegate,
                                                                       long bytesCap, long filesCap, long rowsCap,
                                                                       long maxEnumerated) {
        return new CloseableIterator<>() {
            private Iterator<FileScanTask> picked = null;
            private boolean closed = false;

            @Override
            public boolean hasNext() {
                return pick().hasNext();
            }

            @Override
            public FileScanTask next() {
                return pick().next();
            }

            private Iterator<FileScanTask> pick() {
                if (picked == null) {
                    try {
                        picked = pickSampleTasks(delegate, bytesCap, filesCap, rowsCap, maxEnumerated).iterator();
                    } finally {
                        close();
                    }
                }
                return picked;
            }

            // Idempotent: the planner is closed as soon as it has been drained, and again by the caller.
            @Override
            public void close() {
                if (closed) {
                    return;
                }
                closed = true;
                try {
                    delegate.close();
                } catch (Exception e) {
                    LOG.warn("close budgeted file scan task iterator failed", e);
                }
            }
        };
    }

    private static final class RankedTask {
        final FileScanTask task;
        final long hash;
        final long seq;
        final long rows;

        RankedTask(FileScanTask task, long hash, long seq) {
            this.task = task;
            this.hash = hash;
            this.seq = seq;
            this.rows = estimateTaskRows(task);
        }
    }

    // Bottom-k by hash: a max-heap holds the smallest-hash tasks seen so far, and its largest is dropped whenever
    // the rest still reach a cap, so the heap is always the shortest hash-ordered run that reaches one. A task
    // with a larger hash than everything kept is dropped right away once a cap is reached. Returned in listing
    // order. Stops listing after `maxEnumerated` tasks when it is positive.
    static List<FileScanTask> pickSampleTasks(Iterator<FileScanTask> tasks, long bytesCap, long filesCap,
                                              long rowsCap, long maxEnumerated) {
        PriorityQueue<RankedTask> heap = new PriorityQueue<>(
                Comparator.comparingLong((RankedTask t) -> t.hash).thenComparingLong(t -> t.seq).reversed());
        long bytes = 0;
        long rows = 0;
        long seq = 0;
        while (tasks.hasNext()) {
            if (maxEnumerated > 0 && seq >= maxEnumerated) {
                LOG.info("[ExternalStats] statistics sample stopped listing files after {} tasks " +
                        "(connector_table_analyze_sample_enumeration_ratio); picked among those", seq);
                break;
            }
            FileScanTask task = tasks.next();
            RankedTask ranked = new RankedTask(task, sampleHash(task), seq++);
            heap.add(ranked);
            bytes += task.length();
            rows += ranked.rows;
            while (heap.size() > 1) {
                RankedTask top = heap.peek();
                if (!capReached(bytes - top.task.length(), heap.size() - 1, rows - top.rows,
                        bytesCap, filesCap, rowsCap)) {
                    break;
                }
                heap.poll();
                bytes -= top.task.length();
                rows -= top.rows;
            }
        }
        List<RankedTask> kept = new ArrayList<>(heap);
        kept.sort(Comparator.comparingLong(t -> t.seq));
        List<FileScanTask> out = new ArrayList<>(kept.size());
        for (RankedTask t : kept) {
            out.add(t.task);
        }
        return out;
    }

    private static boolean capReached(long bytes, long files, long rows, long bytesCap, long filesCap,
                                      long rowsCap) {
        return (bytesCap > 0 && bytes >= bytesCap) || (filesCap > 0 && files >= filesCap)
                || (rowsCap > 0 && rows >= rowsCap);
    }

    // Hash of where the task reads, so a file split into several tasks gives each split its own rank.
    static long sampleHash(FileScanTask task) {
        String location = task.file() == null ? null : task.file().location();
        return Hashing.murmur3_128().newHasher()
                .putUnencodedChars(Strings.nullToEmpty(location))
                .putLong(task.start())
                .hash().asLong();
    }

    // Best-effort row estimate for one split. Precise when the task spans the whole file (task.length() ==
    // fileSizeInBytes); otherwise pro-rated by byte fraction because recordCount() is per-file, not per-split.
    // Only feeds the auxiliary rows_cap, so approximation is acceptable (design 2.2). Package-private for tests.
    static long estimateTaskRows(FileScanTask task) {
        DataFile file = task.file();
        long recordCount = file.recordCount();
        long fileSize = file.fileSizeInBytes();
        if (recordCount <= 0 || fileSize <= 0) {
            return recordCount > 0 ? recordCount : 0;
        }
        if (task.length() >= fileSize) {
            return recordCount;
        }
        return (long) (recordCount * ((double) task.length() / fileSize));
    }

    @Override
    public RemoteFileInfoSource getRemoteFilesAsync(Table table, GetRemoteFilesParams params) {
        IcebergGetRemoteFilesParams param = params.cast();
        TvrVersionRange tvrVersionRange = param.getTableVersionRange();
        if (tvrVersionRange.isEmpty()) {
            return RemoteFileInfoDefaultSource.EMPTY;
        }
        IcebergTable icebergTable = (IcebergTable) table;

        String dbName = table.getCatalogDBName();
        String tableName = table.getCatalogTableName();
        PredicateSearchKey predicateSearchKey = PredicateSearchKey.of(dbName, tableName, params);
        RemoteFileInfoSource baseSource;
        // Bounded-cost statistics scan (design 2.4): never read a cached split list (it may be a full,
        // non-budgeted list) - always build a fresh, budget-limited source below.
        if (!params.hasScanBudget() && splitTasks.containsKey(predicateSearchKey)) {
            baseSource = buildRemoteInfoSource(splitTasks.get(predicateSearchKey), params);
            publishCachedScanIo(dbName, tableName, params);
        } else {
            List<ScalarOperator> scalarOperators = Utils.extractConjuncts(params.getPredicate());
            // See collectTableStatisticsAndCacheIcebergSplit: keep cast-on-string-partition conjuncts out of the
            // pushed predicate and evaluate them here so pruning stays consistent with the backend filter.
            ExternalScanPredicates.PartitionResidual residual = ExternalScanPredicates.splitStringPartitionCast(
                    scalarOperators, identityStringPartitionColumns(icebergTable));
            Expression icebergPredicate = convertPredicate(icebergTable, residual.pushable);
            baseSource = buildRemoteInfoSource(icebergTable, icebergPredicate, predicateSearchKey);
            if (residual.hasResidual()) {
                baseSource = filterByPartitionResidual(baseSource, residual.residual, icebergTable,
                        icebergTable.hasPartitionTransformedEvolution());
            }
        }

        IcebergTableMORParams tableFullMORParams = param.getTableFullMORParams();
        if (tableFullMORParams.isEmpty()) {
            return baseSource;
        } else if (params.hasScanBudget()) {
            // Bounded-cost statistics scan (design 2.4): do not populate the shared remoteFileInfoSources
            // cache (its key ignores the scan caps). Build a throwaway MOR trigger over the budget-limited
            // baseSource and return the queue for the requested MOR params, without caching.
            IcebergRemoteSourceTrigger trigger = new IcebergRemoteSourceTrigger(baseSource, tableFullMORParams);
            return new QueueIcebergRemoteFileInfoSource(trigger, trigger.getQueue(param.getMORParams()));
        } else {
            // build remote file info source for table with equality delete files.
            IcebergRemoteFileInfoSourceKey remoteFileInfoSourceKey = IcebergRemoteFileInfoSourceKey.of(
                    dbName, tableName, params, tableFullMORParams.getMORId(), param.getMORParams());

            if (!remoteFileInfoSources.containsKey(remoteFileInfoSourceKey)) {
                IcebergRemoteSourceTrigger trigger = new IcebergRemoteSourceTrigger(baseSource, tableFullMORParams);
                // The tableFullMORParams we recorded are mainly used here. Scheduling of multiple
                // split scan nodes from one table scan node is one by one. And in the IcebergRemoteSourceTrigger,
                // multiple queues need to be filled according to different iceberg mor params when executing iceberg planing.
                // Therefore, here we initialize the remoteFileInfoSource of all iceberg mor params for the first time.
                for (IcebergMORParams morParams : tableFullMORParams.getMorParamsList()) {
                    IcebergRemoteFileInfoSourceKey key = IcebergRemoteFileInfoSourceKey.of(
                            dbName, tableName, params, tableFullMORParams.getMORId(), morParams);
                    Deque<RemoteFileInfo> remoteFileInfoDeque = trigger.getQueue(morParams);
                    remoteFileInfoSources.put(key, new QueueIcebergRemoteFileInfoSource(trigger, remoteFileInfoDeque));
                }
            }

            return remoteFileInfoSources.get(remoteFileInfoSourceKey);
        }
    }

    private RemoteFileInfoSource buildRemoteInfoSource(IcebergTable table,
                                                       Expression icebergPredicate,
                                                       PredicateSearchKey key) {
        GetRemoteFilesParams params = key.getParams();
        CloseableIterator<FileScanTask> iterator =
                maybeApplyScanBudget(
                        buildFileScanTaskIterator(table, icebergPredicate, key, ConnectContext.get()),
                        params);
        return new RemoteFileInfoSource() {
            @Override
            public RemoteFileInfo getOutput() {
                FileScanTask fileScanTask = iterator.next();
                // the scan range source repeats the check knowing whether the scan reads row lineage
                checkFileFormatSupportedDelete(fileScanTask, params.usedForDelete(), false);
                return new IcebergRemoteFileInfo(fileScanTask);
            }

            @Override
            public boolean hasMoreOutput() {
                return iterator.hasNext();
            }

            @Override
            public void close() {
                try {
                    iterator.close();
                } catch (Exception ignore) {
                }
            }
        };
    }

    // Wraps a streaming source, dropping files whose partition value cannot satisfy the residual conjuncts
    // (cast-on-string-partition-column predicates that Iceberg cannot prune soundly).
    private RemoteFileInfoSource filterByPartitionResidual(RemoteFileInfoSource base,
                                                           List<ScalarOperator> residual,
                                                           IcebergTable table,
                                                           boolean existPartitionTransformedEvolution) {
        return new RemoteFileInfoSource() {
            private RemoteFileInfo next;

            private void advance() {
                while (next == null && base.hasMoreOutput()) {
                    RemoteFileInfo candidate = base.getOutput();
                    if (candidate instanceof IcebergRemoteFileInfo) {
                        FileScanTask task = ((IcebergRemoteFileInfo) candidate).getFileScanTask();
                        if (!PartitionCastPredicatePruner.partitionMayMatch(
                                residual, icebergPartitionValues(task, table, existPartitionTransformedEvolution))) {
                            continue;
                        }
                    }
                    next = candidate;
                }
            }

            @Override
            public RemoteFileInfo getOutput() {
                advance();
                RemoteFileInfo result = next;
                next = null;
                return result;
            }

            @Override
            public boolean hasMoreOutput() {
                advance();
                return next != null;
            }

            @Override
            public void close() throws Exception {
                base.close();
            }
        };
    }

    // Identity partition columns of string type (lower-cased names). Only these can be residual-pruned here:
    // their partition value round-trips through the same string cast the predicate carries.
    private static Set<String> identityStringPartitionColumns(IcebergTable table) {
        Set<String> names = new HashSet<>();
        org.apache.iceberg.Table nativeTable = table.getNativeTable();
        for (PartitionField field : nativeTable.spec().fields()) {
            if (!field.transform().isIdentity()) {
                continue;
            }
            String name = table.getPartitionSourceName(nativeTable.schema(), field);
            Column column = table.getColumn(name);
            if (column != null && column.getType().isStringType()) {
                names.add(name.toLowerCase(Locale.ROOT));
            }
        }
        return names;
    }

    // Raw string partition values for the file, keyed by (identity) partition column name. Returns an empty map
    // under partition-transform evolution, where getIcebergPartitionValues drops non-identity fields and would
    // misalign the value-to-column mapping (residual pruning then conservatively keeps every file).
    @VisibleForTesting
    static Map<String, String> icebergPartitionValues(FileScanTask task, IcebergTable table,
                                                      boolean existPartitionTransformedEvolution) {
        if (existPartitionTransformedEvolution) {
            return Collections.emptyMap();
        }
        // A partition tuple lines up positionally with the spec its file was written under, not the current one.
        PartitionSpec spec = task.spec();
        org.apache.iceberg.PartitionData partitionData =
                (org.apache.iceberg.PartitionData) task.file().partition();
        List<String> values = PartitionUtil.getIcebergPartitionValues(spec, partitionData, false);
        Map<String, String> result = new HashMap<>();
        int index = 0;
        for (PartitionField field : spec.fields()) {
            if (field.transform().isVoid()) {
                continue;
            }
            if (index >= values.size()) {
                break;
            }
            String value = values.get(index++);
            if (!field.transform().isIdentity()) {
                continue;
            }
            // An older spec can reference a since-dropped column; a null key would NPE in partitionMayMatch.
            String name = table.getPartitionSourceName(table.getNativeTable().schema(), field);
            if (name != null && value != null) {
                result.put(name, value);
            }
        }
        return result;
    }

    private RemoteFileInfoSource buildRemoteInfoSource(List<FileScanTask> tasks, GetRemoteFilesParams params) {
        Iterator<FileScanTask> iterator = tasks.iterator();
        return new RemoteFileInfoSource() {
            @Override
            public RemoteFileInfo getOutput() {
                FileScanTask fileScanTask = iterator.next();
                // the scan range source repeats the check knowing whether the scan reads row lineage
                checkFileFormatSupportedDelete(fileScanTask, params.usedForDelete(), false);
                return new IcebergRemoteFileInfo(fileScanTask);
            }

            @Override
            public boolean hasMoreOutput() {
                return iterator.hasNext();
            }
        };
    }

    // A table scan of `snapshotId` with the catalog's planning settings, not yet planned.
    private TableScan newSnapshotTableScan(IcebergTable icebergTable, long snapshotId, ConnectContext connectContext) {
        return newSnapshotTableScan(icebergTable, snapshotId, connectContext, false);
    }

    // `optionalColumnStats`: the requested column statistics may be left out where serving them would bypass the
    // manifest cache or force local planning.
    private TableScan newSnapshotTableScan(IcebergTable icebergTable, long snapshotId, ConnectContext connectContext,
                                          boolean optionalColumnStats) {
        org.apache.iceberg.Table nativeTbl = icebergTable.getNativeTable();
        // Force local planning for time-travel reads: the remote metadata-collection scanner
        // (IcebergMetadataScanner) binds the pushed-down predicate against the current table specs, so a
        // predicate on a column renamed after the target snapshot fails to bind. Local planning rebinds
        // the specs to the snapshot's read schema and evaluates correctly. Remove once the remote
        // metadata reader honors the snapshot schema/specs.
        PlanMode planMode = icebergTable.isTimeTravelRead() ? PlanMode.LOCAL : planMode(connectContext);
        StarRocksIcebergTableScanContext scanContext = new StarRocksIcebergTableScanContext(
                catalogName, icebergTable.getCatalogDBName(), icebergTable.getCatalogTableName(), planMode,
                connectContext);
        scanContext.setLocalParallelism(catalogProperties.getIcebergJobPlanningThreadNum());
        scanContext.setOptionalColumnStats(optionalColumnStats);
        scanContext.setLocalPlanningMaxSlotSize(catalogProperties.getLocalPlanningMaxSlotBytes());

        // Bind the scan to the query's read schema so scan planning matches the predicate/descriptor:
        //  - time-travel read: the targeted snapshot's schema (pinned via IcebergTable#withReadMetadata);
        //  - ordinary current read: the current table schema, so a metadata-only ADD COLUMN (no new
        //    snapshot) is visible instead of the stale schema recorded on the current snapshot.
        // Other reads (e.g. an internal read pinned to an older snapshot) keep Iceberg's per-snapshot schema.
        Snapshot currentSnapshot = nativeTbl.currentSnapshot();
        if (icebergTable.isTimeTravelRead()) {
            scanContext.setReadSchema(icebergTable.getReadSchema());
        } else if (currentSnapshot != null && snapshotId == currentSnapshot.snapshotId()) {
            scanContext.setReadSchema(nativeTbl.schema());
        }
        return icebergCatalog.getTableScan(nativeTbl, scanContext).useSnapshot(snapshotId);
    }

    // The columns whose file statistics the column-statistics path requests: the estimated top-level primitive
    // columns, plus the fields the pushed-down predicate prunes files on, when the manifest cache keeps all of their
    // statistics, so the path is served from the cache and prunes the same files. Otherwise null (all columns, read
    // past the cache as before), which also keeps one planning per table and predicate however many column sets
    // the optimizer estimates.
    @VisibleForTesting
    Set<String> statsColumnNamesServedFromCache(IcebergTable icebergTable, Collection<Column> columns,
                                                ScalarOperator predicate, TvrVersionRange version,
                                                ConnectContext connectContext) {
        if (version.isEmpty() || !version.end().isPresent() ||
                (version instanceof TvrTableDelta && version.start() != null && version.start().isPresent())) {
            // incremental scans never use the manifest cache
            return null;
        }
        TableScan scan = newSnapshotTableScan(icebergTable, version.end().get(), connectContext);
        if (!(scan instanceof StarRocksIcebergTableScan)) {
            return null;
        }
        Schema schema = scan.schema();
        Set<String> names = new HashSet<>();
        for (Column column : columns) {
            Types.NestedField field = schema.caseInsensitiveFindField(column.getName());
            // the provider estimates top-level primitive columns only; the others need no file statistics
            if (field != null && field.type().isPrimitiveType() &&
                    schema.asStruct().field(field.fieldId()) != null) {
                names.add(field.name());
            }
        }
        if (names.isEmpty()) {
            return null;
        }
        if (predicate != null) {
            // e.g. a struct subfield, which no estimated column covers
            Expression icebergPredicate = convertPredicate(icebergTable, predicate);
            if (icebergPredicate.op() != Expression.Operation.TRUE) {
                try {
                    for (Integer fieldId : Binder.boundReferences(schema.asStruct(), List.of(icebergPredicate),
                            false)) {
                        String name = schema.findColumnName(fieldId);
                        if (name == null) {
                            return null;
                        }
                        names.add(name);
                    }
                } catch (ValidationException e) {
                    return null;
                }
            }
        }
        boolean covered = ((StarRocksIcebergTableScan) scan.includeColumnStats(names)).statsServedFromCache();
        return covered ? names : null;
    }

    // Plans the files of `key`: its version, column statistics (the stats columns) and projected field names.
    // `icebergPredicate` is the key's predicate converted for Iceberg, which callers may have narrowed.
    private CloseableIterator<FileScanTask> buildFileScanTaskIterator(IcebergTable icebergTable,
                                                                      Expression icebergPredicate,
                                                                      PredicateSearchKey key,
                                                                      ConnectContext connectContext) {
        GetRemoteFilesParams params = key.getParams();
        TvrVersionRange tvrVersionRange = key.getVersion();
        boolean enableCollectColumnStats = params.isEnableColumnStats();
        Set<String> statsColumnNames = params.getStatsColumnNames();
        List<String> fieldNames = params.getFieldNames();
        if (tvrVersionRange.isEmpty()) {
            return new CloseableIterator<>() {
                @Override
                public void close() {
                    // no-op
                }

                @Override
                public boolean hasNext() {
                    return false;
                }

                @Override
                public FileScanTask next() {
                    throw new NoSuchElementException("empty iterator");
                }
            };
        }

        String dbName = icebergTable.getCatalogDBName();
        String tableName = icebergTable.getCatalogTableName();

        org.apache.iceberg.Table nativeTbl = icebergTable.getNativeTable();
        checkUnsupportedEncryption(nativeTbl);
        traceIcebergMetricsConfig(nativeTbl);

        final long snapshotId = tvrVersionRange.end().orElseThrow(() -> new StarRocksConnectorException(
                "Snapshot ID is not present in tvrVersionRange: " + tvrVersionRange));
        Scan scan;
        // Storage I/O of this planning, attributed through the planning thread and the planning pool.
        int scanNodeId = params.getScanNodeId();
        // The references are kept here: the planning can outlive the query metadata, cleared when the plan is done.
        ScanIo scanIo = scanNodeId >= 0 ? claimScanIo(dbName, tableName, scanNodeId) : null;
        IcebergPlanningIoStats ioStats = scanIo != null ? scanIo.planning : tableIo(dbName, tableName, IO_PHASE_OPTIMIZER);
        ExecutorService planningExecutor = ioStats.wrap(jobPlanningExecutor,
                connectContext != null ? IcebergFairPlanningExecutor.keyOf(connectContext)
                        : IcebergFairPlanningExecutor.currentKey());
        IcebergMetricsReporter metricsReporter = icebergTable.getIcebergMetricsReporter();
        if (metricsReporter == null) {
            throw new StarRocksConnectorException("IcebergMetricsReporter is null for table: " +
                    dbName + "." + tableName);
        }
        if (tvrVersionRange instanceof TvrTableDelta &&
                tvrVersionRange.start() != null && tvrVersionRange.start().isPresent()) {
            IncrementalAppendScan incrementalAppendScan = nativeTbl.newIncrementalAppendScan();
            incrementalAppendScan =
                    incrementalAppendScan.fromSnapshotExclusive(tvrVersionRange.from.getVersion());
            incrementalAppendScan =
                    incrementalAppendScan.toSnapshot(snapshotId);
            scan = incrementalAppendScan
                    .metricsReporter(metricsReporter)
                    .planWith(planningExecutor);
        } else {
            scan = newSnapshotTableScan(icebergTable, snapshotId, connectContext,
                    enableCollectColumnStats && params.isOptionalColumnStats())
                    .metricsReporter(metricsReporter)
                    .planWith(planningExecutor);
        }

        if (enableCollectColumnStats) {
            // Request the statistics of the given columns only (e.g. the min/max optimization), so the scan can be
            // served from the manifest cache when it keeps them. Without stats columns (the column-statistics path),
            // or when a name does not resolve against the scan schema, request all.
            Schema scanSchema = scan.schema();
            if (statsColumnNames != null && !statsColumnNames.isEmpty() &&
                    statsColumnNames.stream().allMatch(name -> scanSchema.findField(name) != null)) {
                scan = (Scan) scan.includeColumnStats(statsColumnNames);
            } else {
                scan = (Scan) scan.includeColumnStats();
            }
        }

        if (icebergPredicate.op() != Expression.Operation.TRUE) {
            scan = (Scan) scan.filter(icebergPredicate);
        }

        if (fieldNames != null) {
            scan = (Scan) scan.select(fieldNames);
        }

        Scan tableScan = scan;
        return new SynchronizedCloseableIterator<>(new CloseableIterator<>() {
            CloseableIterable<FileScanTask> fileScanTaskIterable;
            CloseableIterator<FileScanTask> fileScanTaskIterator;
            boolean hasMore = true;
            boolean opened;
            long publishedIo = -1;

            @Override
            public boolean hasNext() {
                if (hasMore) {
                    try (IcebergPlanningIoStats.Scope ignored = ioStats.enter()) {
                        ensureOpen();
                    } catch (RuntimeException e) {
                        publishPlanningIo();
                        throw e;
                    }
                    publishPlanningIoIfChanged();
                }
                return hasMore;
            }

            @Override
            public FileScanTask next() {
                FileScanTask task;
                try (IcebergPlanningIoStats.Scope ignored = ioStats.enter()) {
                    ensureOpen();
                    task = fileScanTaskIterator.next();
                } catch (RuntimeException e) {
                    publishPlanningIo();
                    throw e;
                }
                publishPlanningIoIfChanged();
                return task;
            }

            // The profile keeps the last record of a name, so the planning I/O is recorded again whenever it grew,
            // on the query thread that consumes the planning: a scan that stops early (a LIMIT reached, a query
            // cancelled) still shows what it read up to then, without depending on a close that may run on a
            // thread without the query's tracers (where a record is a no-op). It is also recorded when the planning
            // is exhausted, fails or is closed. Without a scan node the I/O stays with the table, for its first scan.
            private void publishPlanningIo() {
                if (scanIo != null && opened) {
                    publishedIo = scanIo.version();
                    recordPlanningIo(dbName, tableName, scanNodeId, scanIo);
                }
            }

            private void publishPlanningIoIfChanged() {
                if (scanIo != null && opened && scanIo.version() != publishedIo) {
                    publishPlanningIo();
                }
            }

            private void ensureOpen() {
                if (fileScanTaskIterator == null) {
                    openPlannedTaskIterator(tableScan);
                }
                if (fileScanTaskIterator.hasNext()) {
                    return;
                }
                closePlannedTaskIterator();
                recordScanMetrics(tableScan, dbName, tableName, scanNodeId);
                publishPlanningIo();
                hasMore = false;
            }

            private void openPlannedTaskIterator(Scan tableScan) {
                opened = true;
                fileScanTaskIterable = normalizePlannedTaskIterable(tableScan.planFiles());
                fileScanTaskIterator = buildSplitFileScanTaskIterator(
                        fileScanTaskIterable, fileScanTaskIterable.iterator(), tableScan.targetSplitSize(),
                        dbName, tableName, snapshotId);
            }

            private void closePlannedTaskIterator() {
                closeQuietly(fileScanTaskIterator, "fileScanTaskIterator", dbName, tableName, snapshotId);
                closeQuietly(fileScanTaskIterable, "fileScanTaskIterable", dbName, tableName, snapshotId);
                fileScanTaskIterator = null;
                fileScanTaskIterable = null;
            }

            @Override
            public void close() {
                closePlannedTaskIterator();
                publishPlanningIo();
            }
        });
    }

    private boolean hasPositionDeletes(FileScanTask task) {
        for (DeleteFile deleteFile : task.deletes()) {
            if (deleteFile.content() == FileContent.POSITION_DELETES) {
                return true;
            }
        }
        return false;
    }

    private CloseableIterable<FileScanTask> splitFileScanTask(FileScanTask task, long targetSplitSize) {
        List<FileScanTask> splitTasks = Lists.newArrayList(task.split(targetSplitSize));
        if (splitTasks.size() <= 1) {
            return CloseableIterable.withNoopClose(task);
        }
        if (!hasPositionDeletes(task)) {
            return CloseableIterable.withNoopClose(
                    mergeSmallSplitTasks(task, splitTasks, Math.min(targetSplitSize, SMALL_SPLIT_MERGE_SIZE)));
        }

        return CloseableIterable.withNoopClose(coalesceSplitTasks(task, splitTasks, targetSplitSize));
    }

    // Iceberg splits a file with split offsets (Parquet row groups) into one task per offset and ignores the target
    // split size, so a 200 KB file written with 1,000-row row groups becomes several scan ranges, each costing the FE
    // listing, assignment, serialization and deploy time for almost no data. Merge adjacent splits only while the
    // merged range stays within maxMergedSize: bigger row groups keep a range each, as they are worth scanning in
    // parallel (the BE splits a range again only above connector_max_split_size).
    private List<FileScanTask> mergeSmallSplitTasks(FileScanTask task, List<FileScanTask> splitTasks, long maxMergedSize) {
        List<FileScanTask> mergedTasks = new ArrayList<>();
        long currentOffset = splitTasks.get(0).start();
        long currentLength = splitTasks.get(0).length();
        for (FileScanTask splitTask : splitTasks.subList(1, splitTasks.size())) {
            if (currentOffset + currentLength == splitTask.start() &&
                    currentLength + splitTask.length() <= maxMergedSize) {
                currentLength += splitTask.length();
                continue;
            }
            mergedTasks.add(buildCoalescedSplitTask(task, currentOffset, currentLength));
            currentOffset = splitTask.start();
            currentLength = splitTask.length();
        }
        mergedTasks.add(buildCoalescedSplitTask(task, currentOffset, currentLength));
        return mergedTasks;
    }

    private List<FileScanTask> coalesceSplitTasks(FileScanTask task, List<FileScanTask> splitTasks, long targetSplitSize) {
        List<FileScanTask> coalescedTasks = new ArrayList<>();
        long currentOffset = -1;
        long currentLength = 0;
        long currentEnd = -1;
        for (FileScanTask splitTask : splitTasks) {
            if (currentOffset < 0) {
                currentOffset = splitTask.start();
                currentLength = splitTask.length();
                currentEnd = splitTask.start() + splitTask.length();
                continue;
            }

            if (currentLength < targetSplitSize && currentEnd == splitTask.start()) {
                currentLength += splitTask.length();
                currentEnd += splitTask.length();
                continue;
            }

            coalescedTasks.add(buildCoalescedSplitTask(task, currentOffset, currentLength));
            currentOffset = splitTask.start();
            currentLength = splitTask.length();
            currentEnd = splitTask.start() + splitTask.length();
        }
        coalescedTasks.add(buildCoalescedSplitTask(task, currentOffset, currentLength));
        return coalescedTasks;
    }

    private FileScanTask buildCoalescedSplitTask(FileScanTask task, long offset, long length) {
        if (offset == task.start() && length == task.length()) {
            return task;
        }
        return new IcebergSplitScanTask(offset, length, task);
    }

    private CloseableIterator<FileScanTask> buildSplitFileScanTaskIterator(
            CloseableIterable<FileScanTask> plannedTaskIterable,
            CloseableIterator<FileScanTask> plannedTaskIterator,
            long targetSplitSize,
            String dbName,
            String tableName,
            long snapshotId) {
        return new CloseableIterator<>() {
            private CloseableIterable<FileScanTask> currentTaskIterable = CloseableIterable.empty();
            private CloseableIterator<FileScanTask> currentTaskIterator = CloseableIterator.empty();

            @Override
            public void close() throws IOException {
                closeUnchecked(currentTaskIterator, "currentTaskIterator", dbName, tableName, snapshotId);
                closeUnchecked(currentTaskIterable, "currentTaskIterable", dbName, tableName, snapshotId);
                closeUnchecked(plannedTaskIterator, "plannedTaskIterator", dbName, tableName, snapshotId);
                closeUnchecked(plannedTaskIterable, "plannedTaskIterable", dbName, tableName, snapshotId);
            }

            @Override
            public boolean hasNext() {
                while (!currentTaskIterator.hasNext() && plannedTaskIterator.hasNext()) {
                    openNextTask();
                }
                return currentTaskIterator.hasNext();
            }

            @Override
            public FileScanTask next() {
                if (!hasNext()) {
                    throw new NoSuchElementException();
                }
                return currentTaskIterator.next();
            }

            private void openNextTask() {
                closeCurrentTask();
                FileScanTask task = plannedTaskIterator.next();
                currentTaskIterable = splitFileScanTask(task, targetSplitSize);
                currentTaskIterator = currentTaskIterable.iterator();
            }

            private void closeCurrentTask() {
                closeUnchecked(currentTaskIterator);
                closeUnchecked(currentTaskIterable);
                currentTaskIterator = CloseableIterator.empty();
                currentTaskIterable = CloseableIterable.empty();
            }
        };
    }

    private CloseableIterable<FileScanTask> normalizePlannedTaskIterable(CloseableIterable<FileScanTask> plannedTasks) {
        return plannedTasks != null ? plannedTasks : CloseableIterable.empty();
    }

    private void recordScanMetrics(Scan tableScan, String dbName, String tableName, int scanNodeId) {
        if (!(tableScan instanceof StarRocksIcebergTableScan icebergScan)) {
            return;
        }

        IcebergMetricsReporter metricsReporter = icebergScan.getMetricsReporter();
        if (metricsReporter.getScanReport() == null) {
            return;
        }

        // One group per scan, a field per line, under the same group name as PlanningIO.
        String prefix = "ICEBERG.ScanMetrics." + scanProfileGroup(catalogName, dbName, tableName, scanNodeId) + ".";
        scanMetricsFields(metricsReporter.getScanReport(), icebergScan.getCachedDataManifests(),
                icebergScan.getCachedDataFileEntries())
                .forEach((field, value) -> Tracers.record(EXTERNAL, prefix + field, value));
    }

    // The profile group of one scan: the table name, and the scan node when there is one. The profile nests on '.', so
    // the qualified name goes into a field instead.
    @VisibleForTesting
    static String scanProfileGroup(String catalog, String dbName, String tableName, int scanNodeId) {
        // A scan node id is unique in the query. Without one (column statistics), name the group by catalog and
        // database too, so t of db1 and t of db2 do not overwrite each other.
        return tableName + (scanNodeId >= 0 ? "[node=" + scanNodeId + "]" : "[" + catalog + "/" + dbName + "]");
    }

    // An Iceberg scan report as profile fields, in reading order. Counters the scan did not report are left out.
    @VisibleForTesting
    static Map<String, String> scanMetricsFields(
            ScanReport report, int cachedDataManifests, long cachedDataFileEntries) {
        Map<String, String> fields = new LinkedHashMap<>();
        fields.put("Table", report.tableName());
        fields.put("SnapshotId", String.valueOf(report.snapshotId()));
        fields.put("Filter", String.valueOf(report.filter()));
        fields.put("ProjectedFieldNames", String.valueOf(report.projectedFieldNames()));
        ScanMetricsResult metrics = report.scanMetrics();
        if (metrics == null) {
            return fields;
        }
        TimerResult planning = metrics.totalPlanningDuration();
        if (planning != null && planning.totalDuration() != null) {
            fields.put("TotalPlanningDuration", DebugUtil.getPrettyStringMs(planning.totalDuration().toMillis()));
        }
        putCounter(fields, "ResultDataFiles", metrics.resultDataFiles());
        putCounter(fields, "ResultDeleteFiles", metrics.resultDeleteFiles());
        putCounter(fields, "TotalDataManifests", metrics.totalDataManifests());
        putCounter(fields, "ScannedDataManifests", metrics.scannedDataManifests());
        putCounter(fields, "SkippedDataManifests", metrics.skippedDataManifests());
        fields.put("CachedDataManifests", String.valueOf(cachedDataManifests));
        fields.put("CachedDataFileEntries", String.valueOf(cachedDataFileEntries));
        putCounter(fields, "TotalDeleteManifests", metrics.totalDeleteManifests());
        putCounter(fields, "ScannedDeleteManifests", metrics.scannedDeleteManifests());
        putCounter(fields, "SkippedDeleteManifests", metrics.skippedDeleteManifests());
        putCounter(fields, "SkippedDataFiles", metrics.skippedDataFiles());
        putCounter(fields, "SkippedDeleteFiles", metrics.skippedDeleteFiles());
        putCounter(fields, "IndexedDeleteFiles", metrics.indexedDeleteFiles());
        putCounter(fields, "EqualityDeleteFiles", metrics.equalityDeleteFiles());
        putCounter(fields, "PositionalDeleteFiles", metrics.positionalDeleteFiles());
        putCounter(fields, "TotalFileSize", metrics.totalFileSizeInBytes());
        putCounter(fields, "TotalDeleteFileSize", metrics.totalDeleteFileSizeInBytes());
        return fields;
    }

    private static void putCounter(Map<String, String> fields, String name, CounterResult counter) {
        if (counter == null) {
            return;
        }
        fields.put(name, counter.unit() == MetricsContext.Unit.BYTES ?
                DebugUtil.getPrettyStringBytes(counter.value()) : String.valueOf(counter.value()));
    }

    private String planningIoKey(String dbName, String tableName, int scanNodeId) {
        return catalogName + "." + dbName + "." + tableName + "#" + scanNodeId;
    }

    // I/O of one phase on a table that is not yet any scan's: kept until the table's first scan plans.
    private IcebergPlanningIoStats tableIo(String dbName, String tableName, String phase) {
        return planningIoStats.computeIfAbsent(planningIoKey(dbName, tableName, -1) + "/" + phase,
                k -> new IcebergPlanningIoStats());
    }

    // The planning I/O of one scan, by phase.
    private static final class ScanIo {
        private final IcebergPlanningIoStats tableLoad;
        private final IcebergPlanningIoStats optimizer;
        private final IcebergPlanningIoStats planning;

        private ScanIo(IcebergPlanningIoStats tableLoad, IcebergPlanningIoStats optimizer,
                       IcebergPlanningIoStats planning) {
            this.tableLoad = tableLoad;
            this.optimizer = optimizer;
            this.planning = planning;
        }

        // Changes whenever a request or a retry is counted in any phase.
        private long version() {
            return tableLoad.getRequests() + optimizer.getRequests() + planning.getRequests() +
                    tableLoad.getRetries() + optimizer.getRetries() + planning.getRetries();
        }
    }

    // The planning I/O of a scan. The first scan of a table takes the I/O done on the table before any scan planned,
    // phase by phase: the table load, and the optimizer (statistics, plannings without a scan node).
    private ScanIo claimScanIo(String dbName, String tableName, int scanNodeId) {
        String scanKey = planningIoKey(dbName, tableName, scanNodeId);
        IcebergPlanningIoStats planning = planningIoStats.computeIfAbsent(scanKey, k -> new IcebergPlanningIoStats());
        return new ScanIo(claimTableIo(dbName, tableName, IO_PHASE_TABLE_LOAD, scanKey),
                claimTableIo(dbName, tableName, IO_PHASE_OPTIMIZER, scanKey), planning);
    }

    // Records the planning I/O of a scan whose files came from the split cache: no planning ran for it, but the I/O
    // done on the table before -- often the very planning that filled the cache -- is still its to show.
    private void publishCachedScanIo(String dbName, String tableName, GetRemoteFilesParams params) {
        if (params.getScanNodeId() >= 0) {
            recordPlanningIo(dbName, tableName, params.getScanNodeId(),
                    claimScanIo(dbName, tableName, params.getScanNodeId()));
        }
    }

    // Moves a table's pending I/O of one phase to a scan, and returns the scan's I/O of that phase.
    private IcebergPlanningIoStats claimTableIo(String dbName, String tableName, String phase, String scanKey) {
        IcebergPlanningIoStats claimed = planningIoStats.computeIfAbsent(scanKey + "/" + phase,
                k -> new IcebergPlanningIoStats());
        IcebergPlanningIoStats pending = planningIoStats.remove(planningIoKey(dbName, tableName, -1) + "/" + phase);
        if (pending != null) {
            claimed.add(pending);
        }
        return claimed;
    }

    private IcebergPlanningIoStats.Scope enterTableIo(String dbName, String tableName, String phase) {
        return IcebergPlanningIoStats.enterIfNone(tableIo(dbName, tableName, phase));
    }

    // The optimizer's I/O on a table: statistics, partition ranges, delete files, metadata preparation.
    private IcebergPlanningIoStats.Scope enterTableIo(Table table) {
        IcebergTable icebergTable = (IcebergTable) table;
        return enterTableIo(icebergTable.getCatalogDBName(), icebergTable.getCatalogTableName(), IO_PHASE_OPTIMIZER);
    }

    // The planning pool, carrying the calling thread's planning I/O stats if it has any.
    private ExecutorService planningExecutor() {
        IcebergPlanningIoStats current = IcebergPlanningIoStats.current();
        return current == null ? jobPlanningExecutor : current.wrap(jobPlanningExecutor);
    }

    // One group per scan in the profile:
    //   PlanningIO:
    //     store_sales[node=0]:
    //        - Table: iceberg.db1.store_sales
    //        - Requests: 2 (HEAD: 0, GET: 2)
    //        - IOTime: 40ms
    //        - Retries: 0
    //        - Slowest: GET xxx-m0.avro 24ms
    //        - TableLoad: 1 (HEAD: 0, GET: 1), 10ms
    //        - Optimizer: 0 (HEAD: 0, GET: 0), 0ms
    //        - Planning: 1 (HEAD: 0, GET: 1), 30ms
    // The totals cover the three phases. The profile nests on '.', so the group name keeps the table name only; the
    // qualified name is a field. The stats are per scan and per query, so a later planning of the same scan records
    // the sum of all.
    private void recordPlanningIo(String dbName, String tableName, int scanNodeId, ScanIo scanIo) {
        IcebergPlanningIoStats tableLoad = scanIo.tableLoad;
        IcebergPlanningIoStats optimizer = scanIo.optimizer;
        IcebergPlanningIoStats planning = scanIo.planning;
        IcebergPlanningIoStats total = new IcebergPlanningIoStats();
        total.add(tableLoad);
        total.add(optimizer);
        total.add(planning);

        String prefix = "ICEBERG.PlanningIO." + scanProfileGroup(catalogName, dbName, tableName, scanNodeId) + ".";
        Tracers.record(EXTERNAL, prefix + "Table", catalogName + "." + dbName + "." + tableName);
        Tracers.record(EXTERNAL, prefix + "Requests", total.formatRequests());
        Tracers.record(EXTERNAL, prefix + "IOTime", total.formatIoTime());
        Tracers.record(EXTERNAL, prefix + "Retries", String.valueOf(total.getRetries()));
        String slowest = total.formatSlowest();
        if (slowest != null) {
            Tracers.record(EXTERNAL, prefix + "Slowest", slowest);
        }
        Tracers.record(EXTERNAL, prefix + IO_PHASE_TABLE_LOAD, tableLoad.formatPhase());
        Tracers.record(EXTERNAL, prefix + IO_PHASE_OPTIMIZER, optimizer.formatPhase());
        Tracers.record(EXTERNAL, prefix + "Planning", planning.formatPhase());
    }

    private void closeUnchecked(AutoCloseable closeable, String closeableName, String dbName, String tableName,
                                long snapshotId) {
        AtomicBoolean finished = watchSlowClose(closeable, closeableName, dbName, tableName, snapshotId);
        try {
            closeable.close();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (Exception e) {
            throw new RuntimeException(e);
        } finally {
            finished.set(true);
        }
    }

    private void closeUnchecked(AutoCloseable closeable) {
        try {
            closeable.close();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private void closeQuietly(AutoCloseable closeable, String closeableName, String dbName, String tableName,
                              long snapshotId) {
        if (closeable == null) {
            return;
        }
        AtomicBoolean finished = watchSlowClose(closeable, closeableName, dbName, tableName, snapshotId);
        try {
            closeable.close();
        } catch (Exception ignore) {
        } finally {
            finished.set(true);
        }
    }

    private AtomicBoolean watchSlowClose(AutoCloseable closeable, String closeableName, String dbName, String tableName,
                                         long snapshotId) {
        AtomicBoolean finished = new AtomicBoolean(false);
        CompletableFuture.delayedExecutor(CLOSE_WARN_DELAY_SECONDS, TimeUnit.SECONDS).execute(() -> {
            if (!finished.get()) {
                LOG.warn("Iceberg planned task close is still running after {} seconds, table: {}.{}, snapshot: {}, "
                                + "closeable name: {}, closeable class: {}",
                        CLOSE_WARN_DELAY_SECONDS, dbName, tableName, snapshotId, closeableName,
                        closeable.getClass().getName());
            }
        });
        return finished;
    }

    public Set<DeleteFile> getDeleteFiles(IcebergTable icebergTable, Long snapshotId,
                                          ScalarOperator predicate, FileContent content) {
        try (IcebergPlanningIoStats.Scope ignored = enterTableIo(icebergTable)) {
            return getDeleteFilesInternal(icebergTable, snapshotId, predicate, content);
        }
    }

    private Set<DeleteFile> getDeleteFilesInternal(IcebergTable icebergTable, Long snapshotId,
                                                   ScalarOperator predicate, FileContent content) {
        String dbName = icebergTable.getCatalogDBName();
        String tableName = icebergTable.getCatalogTableName();
        org.apache.iceberg.Table table = icebergTable.getNativeTable();
        List<ScalarOperator> scalarOperators = Utils.extractConjuncts(predicate);
        // Cast-on-string-partition conjuncts (e.g. CAST(c AS DATETIME) = <ts>) are pruned unsoundly by Iceberg's
        // string-domain comparison; pushing them here would drop equality-delete files whose 'yyyy-MM-dd' partition
        // value never equals the rendered '...00:00:00' string, so the deletes would not be applied and already
        // deleted rows would leak back into the result. Keep such conjuncts out of the pushed predicate and instead
        // filter the returned delete files against their partition values StarRocks-side.
        ExternalScanPredicates.PartitionResidual residual = ExternalScanPredicates.splitStringPartitionCast(
                scalarOperators, identityStringPartitionColumns(icebergTable));
        Expression icebergPredicate = convertPredicate(icebergTable, residual.pushable);

        StarRocksIcebergTableScanContext scanContext = new StarRocksIcebergTableScanContext(
                catalogName, dbName, tableName, PlanMode.LOCAL, ConnectContext.get());
        // Bind the delete-file scan to the query's read schema, mirroring buildFileScanTaskIterator, so the
        // pushed predicate (already converted against getReadSchema) and the file specs resolve against the
        // same schema instead of the snapshot schema useSnapshot would otherwise fall back to:
        //  - time-travel read: the targeted snapshot's schema;
        //  - ordinary current read: the current table schema, so a metadata-only ADD COLUMN is visible.
        Snapshot currentSnapshot = table.currentSnapshot();
        if (icebergTable.isTimeTravelRead()) {
            scanContext.setReadSchema(icebergTable.getReadSchema());
        } else if (currentSnapshot != null && snapshotId == currentSnapshot.snapshotId()) {
            scanContext.setReadSchema(table.schema());
        }

        TableScan scan = icebergCatalog.getTableScan(table, scanContext)
                .useSnapshot(snapshotId)
                .metricsReporter(new IcebergMetricsReporter())
                .planWith(planningExecutor());

        if (icebergPredicate.op() != Expression.Operation.TRUE) {
            scan = scan.filter(icebergPredicate);
        }

        Set<DeleteFile> deleteFiles = ((StarRocksIcebergTableScan) scan).getDeleteFiles(content);
        if (residual.hasResidual()) {
            // Keep a delete file unless its partition value definitely cannot satisfy the residual (partitionMayMatch
            // drops only on a definitive false). Dropping a possibly-matching delete file would under-apply deletes,
            // so this only prunes delete files from partitions that provably cannot match.
            deleteFiles = deleteFiles.stream()
                    .filter(f -> PartitionCastPredicatePruner.partitionMayMatch(
                            residual.residual, deleteFilePartitionValues(f, icebergTable)))
                    .collect(Collectors.toSet());
        }
        return deleteFiles;
    }

    // Raw string partition values for an equality/position delete file, keyed by (identity) partition column name,
    // using the delete file's own partition spec (a delete file may predate the current spec). Returns an empty map
    // on any decoding uncertainty (partition-transform evolution, dropped source column, non-PartitionData), which
    // makes partitionMayMatch conservatively keep the file so a needed delete is never dropped.
    private static Map<String, String> deleteFilePartitionValues(DeleteFile file, IcebergTable table) {
        try {
            org.apache.iceberg.Table nativeTable = table.getNativeTable();
            PartitionSpec spec = nativeTable.specs().get(file.specId());
            if (spec == null || !(file.partition() instanceof org.apache.iceberg.PartitionData)) {
                return Collections.emptyMap();
            }
            org.apache.iceberg.PartitionData partitionData = (org.apache.iceberg.PartitionData) file.partition();
            List<String> values = PartitionUtil.getIcebergPartitionValues(spec, partitionData, false);
            Map<String, String> result = new HashMap<>();
            int index = 0;
            List<PartitionField> fields = spec.fields();
            for (int i = 0; i < fields.size(); i++) {
                PartitionField field = fields.get(i);
                // Stay aligned with getIcebergPartitionValues, which emits NO entry only for a void field whose
                // slot is null. A void field with a non-null slot (possible under partition evolution) still has an
                // entry, so it must consume one here; skipping it without consuming would shift every later value
                // onto the wrong identity column and could prune a required delete file.
                if (field.transform().isVoid() && partitionData.get(i) == null) {
                    continue;
                }
                if (index >= values.size()) {
                    break;
                }
                String value = values.get(index++);
                if (!field.transform().isIdentity()) {
                    continue;
                }
                String name = table.getPartitionSourceName(nativeTable.schema(), field);
                if (name != null && value != null) {
                    result.put(name, value);
                }
            }
            return result;
        } catch (Exception e) {
            LOG.debug("failed to decode delete file partition values, keep file: {}", file.path(), e);
            return Collections.emptyMap();
        }
    }

    private Expression convertPredicate(IcebergTable icebergTable, ScalarOperator predicate) {
        return convertPredicate(icebergTable, Utils.extractConjuncts(predicate));
    }

    private Expression convertPredicate(IcebergTable icebergTable, List<ScalarOperator> conjuncts) {
        ScalarOperatorToIcebergExpr.IcebergContext icebergContext = new ScalarOperatorToIcebergExpr.IcebergContext(
                icebergTable.getReadSchema().asStruct());
        return new ScalarOperatorToIcebergExpr().convert(conjuncts, icebergContext);
    }

    /**
     * To optimize the MetricsModes of the Iceberg tables, it's necessary to display the columns MetricsMode in the
     * ICEBERG query profile.
     * <br>
     * None:
     * <p>
     * Under this mode, value_counts, null_value_counts, nan_value_counts, lower_bounds, upper_bounds
     * are not persisted.
     * </p>
     * Counts:
     * <p>
     * Under this mode, only value_counts, null_value_counts, nan_value_counts are persisted.
     * </p>
     * Truncate:
     * <p>
     * Under this mode, value_counts, null_value_counts, nan_value_counts and truncated lower_bounds,
     * upper_bounds are persisted.
     * </p>
     * Full:
     * <p>
     * Under this mode, value_counts, null_value_counts, nan_value_counts and full lower_bounds,
     * upper_bounds are persisted.
     * </p>
     */
    public static Map<String, MetricsModes.MetricsMode> traceIcebergMetricsConfig(org.apache.iceberg.Table table) {
        MetricsModes.MetricsMode defaultMode = MetricsModes.fromString(DEFAULT_WRITE_METRICS_MODE_DEFAULT);
        MetricsConfig metricsConf = MetricsConfig.forTable(table);
        Map<String, MetricsModes.MetricsMode> fieldToMetricsMode = Maps.newHashMap();
        for (Types.NestedField field : table.schema().columns()) {
            MetricsModes.MetricsMode mode = metricsConf.columnMode(field.name());
            // To reduce printing, only print specific metrics that are not in the
            // DEFAULT_WRITE_METRICS_MODE_DEFAULT: truncate(16) mode
            if (!mode.equals(defaultMode)) {
                fieldToMetricsMode.put(field.name(), mode);
            }
        }

        if (!fieldToMetricsMode.isEmpty()) {
            Tracers.record(Tracers.Module.EXTERNAL, "ICEBERG.MetricsConfig." + table + ".write_metrics_mode_default",
                    DEFAULT_WRITE_METRICS_MODE_DEFAULT);
            Tracers.record(Tracers.Module.EXTERNAL, "ICEBERG.MetricsConfig." + table + ".non-default.size",
                    String.valueOf(fieldToMetricsMode.size()));
            Tracers.record(Tracers.Module.EXTERNAL, "ICEBERG.MetricsConfig." + table + ".non-default.columns",
                    fieldToMetricsMode.toString());
        }
        return fieldToMetricsMode;
    }

    @Override
    public Statistics getTableStatistics(OptimizerContext session,
                                         Table table,
                                         Map<ColumnRefOperator, Column> columns,
                                         List<PartitionKey> partitionKeys,
                                         ScalarOperator predicate,
                                         long limit,
                                         TvrVersionRange version) {
        // Statistics read manifests in the optimizer, before any scan plans: the I/O goes to the table.
        Statistics statistics;
        try (IcebergPlanningIoStats.Scope ignored = enterTableIo(table)) {
            statistics = getTableStatisticsInternal(session, table, columns, partitionKeys, predicate, limit, version);
        }
        return withAppliedConjuncts((IcebergTable) table, predicate, statistics);
    }

    @Override
    public PartitionStatsPlan planPartitionStatistics(ScanStatsRequest request) {
        if (!properties.enableGetTableStatsFromExternalMetadata() || request.versionRange() == null
                || request.versionRange().isEmpty() || !request.versionRange().end().isPresent()
                || request.isIncrementalRead() || request.predicate() == null || request.limit() >= 0
                || request.session().getSessionVariable().enableIcebergColumnStatistics()
                || planMode(ConnectContext.get()) == PlanMode.DISTRIBUTED
                || isSmallSnapshotForFileLevelStats((IcebergTable) request.table(), request.versionRange())) {
            return null;
        }
        try (IcebergPlanningIoStats.Scope ignored = enterTableIo(request.table())) {
            PartitionStatsPlan plan = IcebergPartitionStatsSource.plan(request, icebergCatalog);
            if (plan == null) {
                return null;
            }
            Tracers.record(EXTERNAL, "ICEBERG.partitionStats.manifestEntries", String.valueOf(plan.manifestEntries()));
            Tracers.record(EXTERNAL, "ICEBERG.partitionStats.manifests", String.valueOf(plan.manifests()));
            return new PartitionStatsPlan(plan.manifests(), plan.manifestEntries(), plan.appliedConjuncts(), () -> {
                try (IcebergPlanningIoStats.Scope scope = enterTableIo(request.table());
                        Timer timer = Tracers.watchScope(EXTERNAL, "ICEBERG.partitionStats")) {
                    Statistics result = plan.collect().get();
                    Tracers.record(EXTERNAL, "ICEBERG.partitionStats.result", result == null ? "declined" : "collected");
                    return result;
                } catch (RuntimeException e) {
                    LOG.warn("Failed to collect Iceberg partition statistics; using the existing statistics source", e);
                    return null;
                }
            });
        } catch (RuntimeException e) {
            LOG.warn("Failed to plan Iceberg partition statistics; using the existing statistics source", e);
            return null;
        }
    }

    // Report, with the statistics, the conjuncts their row count already includes. They are decided here, from the
    // statistics this connector computed, so a caller that merges in statistics from elsewhere (ANALYZE column
    // statistics) cannot change the answer.
    private static Statistics withAppliedConjuncts(IcebergTable table, ScalarOperator predicate,
                                                   Statistics statistics) {
        if (predicate == null || statistics == null
                || statistics.getStatsSource() != Statistics.StatsSource.TABLE_METADATA) {
            return statistics;
        }
        Predicate<ScalarOperator> applied = IcebergAppliedConjunctResolver.appliedBy(table, statistics);
        List<ScalarOperator> conjuncts = applied == null ? List.of()
                : Utils.extractConjuncts(predicate).stream()
                .filter(conjunct -> ListPartitionPruner.canPruneWithConjunct(conjunct) && applied.test(conjunct))
                .collect(Collectors.toList());
        return Statistics.buildFrom(statistics).setAppliedConjuncts(conjuncts).build();
    }

    // Statistics counted from the planned data files: their row count resolves partitions inside one manifest.
    private static Statistics fileGranular(Statistics statistics) {
        if (statistics == null || statistics.getStatsSource() != Statistics.StatsSource.TABLE_METADATA) {
            return statistics;
        }
        return Statistics.buildFrom(statistics).setFileGranularRowCount(true).build();
    }

    private Statistics getTableStatisticsInternal(OptimizerContext session,
                                                  Table table,
                                                  Map<ColumnRefOperator, Column> columns,
                                                  List<PartitionKey> partitionKeys,
                                                  ScalarOperator predicate,
                                                  long limit,
                                                  TvrVersionRange version) {
        if (!properties.enableGetTableStatsFromExternalMetadata()) {
            return StatisticsUtils.buildDefaultStatistics(columns.keySet());
        }
        IcebergTable icebergTable = (IcebergTable) table;
        if (version == null || version.isEmpty()) {
            return StatisticsUtils.buildDefaultStatistics(columns.keySet());
        }

        boolean enableColumnStats = session.getSessionVariable().enableIcebergColumnStatistics();
        boolean isIncrementalDelta = version instanceof TvrTableDelta &&
                version.start() != null && version.start().isPresent();

        // -------- path selection --------
        // Three paths with different accuracy/cost trade-offs:
        //
        // A. Column-statistics enabled (opt-in, default OFF):
        //    Must scan files for per-column bounds and Puffin NDV. buildFileScanTaskIterator
        //    handles both full-table and delta internally.  Cost: O(files) planFiles + per-column
        //    metadata collection.  Accuracy: best (NDV + min/max).
        if (enableColumnStats) {
            return fileGranular(
                    getFullTableStatisticsFromPlanFiles(icebergTable, columns, session, predicate, limit, version));
        }
        //
        // A'. A small whole-table snapshot is planned like A even when the switch is off: the file-level
        //    estimate costs about 12 us per data file on the planning thread, so it is only taken up to
        //    Config.iceberg_column_statistics_auto_max_data_files files (read from the snapshot summary, no I/O).
        //    Without ANALYZE statistics it gives the scan its real row count and column bounds, where the
        //    manifest-level estimate below is only as fine as one manifest's partition range.
        //    A snapshot with delete files is planned here too while they fit
        //    Config.external_scan_stats_max_delete_files: the file-level path counts the data files' rows and
        //    does not subtract delete files, so the row count is an over-estimate (the safe direction).
        // plan_mode=distributed collects metadata remotely with the session switch, which is off here, so it would
        // return no column metrics: keep that mode on the manifest-level estimate.
        if (!isIncrementalDelta && planMode(ConnectContext.get()) != PlanMode.DISTRIBUTED
                && isSmallSnapshotForFileLevelStats(icebergTable, version)) {
            return fileGranular(
                    getFullTableStatisticsFromPlanFiles(icebergTable, columns, session, predicate, limit, version));
        }
        //
        // B. Incremental delta (append-only, column-stats off):
        //    Requires datafile-level precision (added_snapshot_id) because MergeAppend/compaction
        //    rewrites manifests and merges old + new records, making manifest-level addedRows
        //    / existingRows unreliable for a snapshot range. Delta files are few by definition,
        //    so O(files) plan cost is acceptable; accuracy is required.
        if (isIncrementalDelta) {
            return fileGranular(getCardinalityFromPlanFiles(icebergTable, columns, predicate, limit, version));
        }
        //
        // C. Whole-table snapshot (default, column-stats off, non-delta):
        //    Manifest addedRows+existingRows is PROVABLY exact for total live files regardless of
        //    write style.  In the vast majority of cases (all modern Iceberg writers: StarRocks,
        //    Spark, Trino, Flink) manifests carry the row-count fields needed; partition-aware
        //    pruning via filterManifests at manifest-granularity yields a safe over-estimate.
        //    Cost: O(manifests), ZERO manifest-file opens, ZERO DataFile enumeration — splitTasks
        //    never populated, incremental scan range delivery stays unlocked.
        //    Rare fallback: if a matching manifest is missing row-count metadata (v1 manifest list
        //    or pre-0.10 Iceberg), we fall through to Path B for exact cardinality via planFiles.
        return getStatisticsFromManifest(icebergTable, columns, predicate, limit, version);
    }

    // -------------------------------------------------------------------------
    // Path A: whole-table snapshot, manifest-pruned (default, column-stats off, non-delta).
    //
    // Trade-off: manifest-level partition pruning (filterManifests) is coarser than file-level
    // — a matching manifest contributes its FULL row count even if the predicate doesn't match
    // every file within it. Typical over-estimate: <5x (safe direction for CBO).  Cost is
    // O(manifests) with ZERO manifest-file opens and ZERO DataFile enumeration, so splitTasks is
    // never populated and incremental scan range delivery stays lazy/streaming.
    //
    // Fallback: if any matching manifest has files but is missing both addedRowsCount and
    // existingRowsCount (e.g. older or upgraded Iceberg metadata with v1 manifest list), the
    // manifest-pruned count would be incomplete — fall back to planFiles for exact cardinality.
    private Statistics getStatisticsFromManifest(IcebergTable icebergTable,
                                                  Map<ColumnRefOperator, Column> columns,
                                                  ScalarOperator predicate,
                                                  long limit,
                                                  TvrVersionRange version) {
        try (Timer ignored = Tracers.watchScope(EXTERNAL, "ICEBERG.calculateCardinality")) {
            long rowCount = getManifestPrunedRowCount(icebergTable, predicate, version);
            if (rowCount < 0) {
                // Manifest row-count metadata incomplete → fall back to planFiles.
                return fileGranular(getCardinalityFromPlanFiles(icebergTable, columns, predicate, limit, version));
            }
            return Statistics.buildFrom(statisticProvider.buildRowCountStatistics(columns, rowCount))
                    .setRowCountGranularity(Statistics.RowCountGranularity.MANIFEST).build();
        }
    }

    // An equality delete file applies to every data file in its partition, so file-level planning copies it once
    // per data file; the data and delete file budgets do not bound that product. Equality deletes are rare, so stay
    // conservative (about 200 MB of copied delete metadata) and keep the manifest-level estimate above it.
    private static final long MAX_EQUALITY_DELETE_MATCHES = 1_000_000L;

    // True when the snapshot of the version lists at most Config.iceberg_column_statistics_auto_max_data_files data
    // files, at most Config.external_scan_stats_max_delete_files delete files, and its equality deletes match at most
    // MAX_EQUALITY_DELETE_MATCHES data files. A snapshot without a total-data-files summary, or with delete files but
    // no total-equality-deletes summary, counts as large, so it keeps the manifest-level estimate.
    @VisibleForTesting
    static boolean isSmallSnapshotForFileLevelStats(IcebergTable icebergTable, TvrVersionRange version) {
        long maxDataFiles = Config.iceberg_column_statistics_auto_max_data_files;
        if (maxDataFiles <= 0 || version == null || !version.end().isPresent()) {
            return false;
        }
        Snapshot snapshot = icebergTable.getNativeTable().snapshot(version.end().get());
        if (snapshot == null || snapshot.summary() == null) {
            return false;
        }
        String totalFiles = snapshot.summary().get(SnapshotSummary.TOTAL_DATA_FILES_PROP);
        if (totalFiles == null) {
            return false;
        }
        try {
            long dataFiles = Long.parseLong(totalFiles);
            if (dataFiles > maxDataFiles) {
                return false;
            }
            // Every planned task copies the delete files that match its data file, so delete files have their own
            // budget: file-level planning pays per delete file too, not only per data file. Delete files are not
            // subtracted from the file-level row count, so it is an over-estimate (the safe direction).
            String deleteFiles = snapshot.summary().get(SnapshotSummary.TOTAL_DELETE_FILES_PROP);
            long deletes = deleteFiles == null ? 0 : Long.parseLong(deleteFiles);
            long maxDeleteFiles = Config.external_scan_stats_max_delete_files;
            if (deletes > 0 && (maxDeleteFiles <= 0 || deletes > maxDeleteFiles)) {
                return false;
            }
            // Each equality delete row is copied once per data file it can match. Bound the product from the
            // snapshot summary (the row count is an upper bound on the file count) before planning anything.
            String equalityDeleteRows = snapshot.summary().get(SnapshotSummary.TOTAL_EQ_DELETES_PROP);
            if (deletes > 0 && equalityDeleteRows == null) {
                // Delete files are listed but the equality delete count is not: treat the match count as unknown
                // and keep the manifest-level estimate instead of assuming there are no equality deletes.
                return false;
            }
            long equalityDeletes = equalityDeleteRows == null ? 0 : Long.parseLong(equalityDeleteRows);
            return equalityDeletes == 0 || dataFiles <= MAX_EQUALITY_DELETE_MATCHES / equalityDeletes;
        } catch (NumberFormatException e) {
            return false;
        }
    }

    // -------------------------------------------------------------------------
    // Path B: incremental delta (append-only) and fallback — column-stats off.
    //
    // Used for two cases:
    //   1. Incremental delta: requires datafile-level precision (added_snapshot_id on each DataFile)
    //      because MergeAppend/compaction merges old + new records into the same manifest, making
    //      manifest-level addedRows/existingRows unreliable for snapshot ranges. Delta files are
    //      few, so O(files) is acceptable; accuracy is required.
    //   2. Fallback from manifest-pruned: when a matching manifest has live files but is missing
    //      addedRowsCount / existingRowsCount (e.g. v1 manifest list or pre-0.10 Iceberg metadata),
    //      the manifest-pruned count would be incomplete. planFiles gets exact cardinality every
    //      time because DataFile.recordCount() is a required field.
    private Statistics getCardinalityFromPlanFiles(IcebergTable icebergTable,
                                                               Map<ColumnRefOperator, Column> columns,
                                                               ScalarOperator predicate, long limit,
                                                               TvrVersionRange version) {
        GetRemoteFilesParams params = GetRemoteFilesParams.newBuilder()
                .setPredicate(predicate)
                .setLimit(limit)
                .setTableVersionRange(version)
                .setEnableColumnStats(false)
                .build();
        PredicateSearchKey key = PredicateSearchKey.of(
                icebergTable.getCatalogDBName(), icebergTable.getCatalogTableName(), params);
        triggerIcebergPlanFilesIfNeeded(key, icebergTable);
        // buildFileScanTaskIterator detects TvrTableDelta internally → IncrementalAppendScan.
        List<FileScanTask> icebergScanTasks = splitTasks.get(key);
        if (icebergScanTasks == null) {
            throw new StarRocksConnectorException("Missing iceberg split task for table:[{}.{}]. predicate:[{}]",
                    icebergTable.getCatalogDBName(), icebergTable.getCatalogTableName(), predicate);
        }
        try (Timer ignored = Tracers.watchScope(EXTERNAL, "ICEBERG.calculateCardinality" + key)) {
            return statisticProvider.getCardinalityStats(columns, icebergScanTasks);
        }
    }

    // -------------------------------------------------------------------------
    // Path C: column-statistics enabled (opt-in, default OFF).
    //
    // Trade-off: full file enumeration to collect per-column lowerBounds / upperBounds /
    // nullCounts / columnSizes and (when available) Puffin NDV.  Highest front-end cost
    // (O(files) planFiles + per-column metadata) but richest statistics (NDV + min/max).
    // buildFileScanTaskIterator handles both full-table and delta internally.
    private Statistics getFullTableStatisticsFromPlanFiles(IcebergTable icebergTable,
                                                            Map<ColumnRefOperator, Column> columns,
                                                            OptimizerContext session,
                                                            ScalarOperator predicate, long limit,
                                                            TvrVersionRange version) {
        GetRemoteFilesParams params = GetRemoteFilesParams.newBuilder()
                .setPredicate(predicate)
                .setLimit(limit)
                .setTableVersionRange(version)
                .setEnableColumnStats(true)
                .setStatsColumnNames(statsColumnNamesServedFromCache(
                        icebergTable, columns.values(), predicate, version, ConnectContext.get()))
                .build();
        PredicateSearchKey key = PredicateSearchKey.of(
                icebergTable.getCatalogDBName(), icebergTable.getCatalogTableName(), params);
        triggerIcebergPlanFilesIfNeeded(key, icebergTable);
        return statisticProvider.getTableStatistics(icebergTable, columns, session, params);
    }

    // -------------------------------------------------------------------------
    // Whole-table row count from manifest metadata with partition-aware manifest pruning.
    // O(manifests), ZERO manifest-file opens, ZERO DataFile enumeration.
    //
    // Accuracy: for a whole-table snapshot, the sum of (addedRowsCount + existingRowsCount)
    // across all matching data manifests is EXACTLY the total live file row count — regardless
    // of write style (fastAppend / MergeAppend / compaction / MOR). The manifest list is a
    // complete, consistent catalogue of all live data files at that snapshot. Delete files are
    // ignored (over-count not undercount; consistent with getCardinalityStats).
    //
    // Partition pruning: filterManifests uses ManifestEvaluator against inline manifest partition
    // summaries (from the manifest LIST; no manifest-file open). A matching manifest contributes
    // its FULL row count — resulting in a partition-aware over-estimate (safe for CBO).
    //
    // NOT SAFE for incremental versions (TvrTableDelta with start present): MergeAppend/compaction
    // makes manifest-level added/existing unreliable for ranges. Use Path B instead for delta.
    //
    // Returns a negative value when any matching manifest has files but is missing both
    // addedRowsCount and existingRowsCount (e.g. v1 manifest list or upgraded metadata) —
    // callers must fall back to planFiles for exact cardinality.
    // Read from the snapshot's manifest list only (memoized on the Snapshot, scan planning reads it anyway). An
    // incremental (delta) version reads part of the table, so it gets no range.
    @Override
    public Map<String, Pair<Double, Double>> getPartitionSourceColumnRanges(Table table, TvrVersionRange version) {
        if (!(table instanceof IcebergTable)) {
            return Map.of();
        }
        try (IcebergPlanningIoStats.Scope ignored = enterTableIo(table)) {
            return getPartitionSourceColumnRangesInternal(table, version);
        }
    }

    // From the snapshot read back along its parents, the snapshots committed after ANALYZE wrote its statistics: appends
    // (rows: their added records) and file rewrites (compaction, rows unchanged) are told apart; any other operation, or
    // a parent no longer in the metadata before reaching that time, cannot be told.
    //
    // ANALYZE is not taken to have read one snapshot: one running across commits, or a snapshot committed just before
    // it finished, makes its statistics a little older or newer than the history assumes. That skews the estimate by
    // at most the rows those commits changed, as any statistics of a table written since are skewed.
    @Override
    public TableChangesSince getChangesSinceAnalyze(Table table, TvrVersionRange version, long analyzedAtMillis) {
        if (!(table instanceof IcebergTable icebergTable) || version == null || version.isEmpty()
                || !version.end().isPresent()
                || (version instanceof TvrTableDelta && version.start() != null && version.start().isPresent())) {
            return TableChangesSince.UNKNOWN;
        }
        try {
            org.apache.iceberg.Table nativeTable = icebergTable.getNativeTable();
            long appended = 0;
            Snapshot snapshot = nativeTable.snapshot(version.end().get());
            while (snapshot != null && snapshot.timestampMillis() > analyzedAtMillis) {
                String operation = snapshot.operation();
                if (DataOperations.APPEND.equals(operation)) {
                    String added = snapshot.summary() == null ? null
                            : snapshot.summary().get(SnapshotSummary.ADDED_RECORDS_PROP);
                    if (added == null) {
                        return TableChangesSince.UNKNOWN;
                    }
                    appended += Long.parseLong(added);
                } else if (!DataOperations.REPLACE.equals(operation)) {
                    return TableChangesSince.UNKNOWN;
                }
                snapshot = snapshot.parentId() == null ? null : nativeTable.snapshot(snapshot.parentId());
            }
            // the history ran out before reaching ANALYZE: what was written in between is not known
            return snapshot == null ? TableChangesSince.UNKNOWN : TableChangesSince.appended(appended);
        } catch (Exception e) {
            LOG.debug("Failed to read the changes of {} since ANALYZE", table.getName(), e);
            return TableChangesSince.UNKNOWN;
        }
    }

    private Map<String, Pair<Double, Double>> getPartitionSourceColumnRangesInternal(Table table, TvrVersionRange version) {
        if (!(table instanceof IcebergTable icebergTable) || icebergTable.isUnPartitioned()
                || version == null || version.isEmpty() || !version.end().isPresent()
                || (version instanceof TvrTableDelta && version.start() != null && version.start().isPresent())) {
            return Map.of();
        }
        org.apache.iceberg.Table nativeTable = icebergTable.getNativeTable();
        Snapshot snapshot = nativeTable.snapshot(version.end().get());
        if (snapshot == null) {
            return Map.of();
        }
        // The schema the query is bound to (a time-travel read may use a historical one), so the ranges are keyed by
        // the column names the query uses.
        return IcebergPartitionSourceRanges.compute(icebergTable.getReadSchema(), nativeTable.specs(),
                snapshot.dataManifests(nativeTable.io()));
    }

    private long getManifestPrunedRowCount(IcebergTable icebergTable, ScalarOperator predicate, TvrVersionRange version) {
        org.apache.iceberg.Table nativeTbl = icebergTable.getNativeTable();
        if (!version.end().isPresent()) {
            return 1;
        }
        Snapshot snapshot = nativeTbl.snapshot(version.end().get());
        if (snapshot == null) {
            return 1;
        }

        // Cast-on-string-partition conjuncts (e.g. CAST(c AS DATETIME) = <ts> against a 'yyyy-MM-dd' partition)
        // are pruned unsoundly by Iceberg's string-domain manifest evaluator, so keep them out of the pushed
        // predicate. They are instead evaluated below against each manifest's partition summary in the DATETIME
        // domain, so a manifest whose partition range definitely cannot satisfy them is still pruned. A kept
        // manifest is counted in full (manifest-level granularity), so the result stays a safe over-estimate.
        Set<String> stringPartitionColumns = identityStringPartitionColumns(icebergTable);
        ExternalScanPredicates.PartitionResidual residual = ExternalScanPredicates.splitStringPartitionCast(
                Utils.extractConjuncts(predicate), stringPartitionColumns);
        ScalarOperatorToIcebergExpr.IcebergContext icebergContext =
                new ScalarOperatorToIcebergExpr.IcebergContext(nativeTbl.schema().asStruct());
        Expression icebergPredicate = new ScalarOperatorToIcebergExpr().convert(residual.pushable, icebergContext);

        List<ManifestFile> dataManifests = snapshot.dataManifests(nativeTbl.io());
        List<ManifestFile> matchingManifests = filterManifests(dataManifests, nativeTbl, icebergPredicate);
        // A kept manifest contributes the share of its partition range the predicate selects, not all its rows.
        // Only the range comparisons the optimizer drops from its selectivity are extrapolated: any other conjunct
        // (an equality, a function such as year(ts) = 2025) still applies its own selectivity.
        IcebergManifestRowFraction rowFraction = new IcebergManifestRowFraction(nativeTbl.specs(),
                IcebergManifestRowFraction.extrapolatedFilter(residual.pushable, icebergContext));

        long rowCount = 0;
        for (ManifestFile manifest : matchingManifests) {
            if (residual.hasResidual() && !PartitionCastPredicatePruner.rangeMayMatch(
                    residual.residual, manifestPartitionDateRanges(manifest, icebergTable, stringPartitionColumns))) {
                continue;
            }
            if (!canCountRowsFromManifest(manifest)) {
                return -1;
            }
            long manifestRows = orZeroRows(manifest.addedRowsCount()) + orZeroRows(manifest.existingRowsCount());
            double fraction = rowFraction.fraction(manifest);
            if (fraction < 1.0) {
                manifestRows = (long) Math.ceil(manifestRows * fraction);
            }
            rowCount += manifestRows;
        }
        return Math.max(rowCount, 1);
    }

    // Per identity string partition column, the manifest's [min, max] partition value parsed into the DATETIME
    // domain, for coarse residual pruning. A column is omitted (treated as "unknown range" -> keep) when its
    // bounds are absent or cannot be parsed as a temporal value, so pruning never drops a possibly-matching
    // manifest.
    private Map<String, LocalDateTime[]> manifestPartitionDateRanges(ManifestFile manifest, IcebergTable table,
                                                                     Set<String> stringPartitionColumns) {
        Map<String, LocalDateTime[]> ranges = new HashMap<>();
        List<ManifestFile.PartitionFieldSummary> summaries = manifest.partitions();
        if (summaries == null || summaries.isEmpty()) {
            return ranges;
        }
        org.apache.iceberg.Table nativeTable = table.getNativeTable();
        PartitionSpec spec = nativeTable.specs().get(manifest.partitionSpecId());
        if (spec == null) {
            return ranges;
        }
        List<PartitionField> fields = spec.fields();
        List<org.apache.iceberg.types.Types.NestedField> partitionTypeFields = spec.partitionType().fields();
        for (int i = 0; i < fields.size() && i < summaries.size() && i < partitionTypeFields.size(); i++) {
            PartitionField field = fields.get(i);
            if (!field.transform().isIdentity()) {
                continue;
            }
            String name = table.getPartitionSourceName(nativeTable.schema(), field);
            // findColumnName returns null when the field's source id is not in the current schema
            // (e.g. partition evolution / dropped source column). Skip it -> manifest conservatively kept.
            if (name == null) {
                continue;
            }
            String nameLower = name.toLowerCase(Locale.ROOT);
            if (!stringPartitionColumns.contains(nameLower)) {
                continue;
            }
            ManifestFile.PartitionFieldSummary summary = summaries.get(i);
            if (summary.lowerBound() == null || summary.upperBound() == null) {
                continue;
            }
            try {
                org.apache.iceberg.types.Type type = partitionTypeFields.get(i).type();
                String lower = Conversions.fromByteBuffer(type, summary.lowerBound()).toString();
                String upper = Conversions.fromByteBuffer(type, summary.upperBound()).toString();
                LocalDateTime lo = DateUtils.parseStrictDateTime(lower);
                LocalDateTime hi = DateUtils.parseStrictDateTime(upper);
                // Iceberg computes the summary min/max in the string domain. For values that parse as
                // dates but are not lexicographically ordered as dates (e.g. non-zero-padded fields),
                // the parsed bounds can come out inverted (lo > hi). Skip such a column so the manifest
                // is conservatively kept rather than pruned on an inverted range.
                if (lo.isAfter(hi)) {
                    LOG.debug("skip inverted manifest partition range for column {}: [{}, {}]", name, lower, upper);
                    continue;
                }
                ranges.put(nameLower, new LocalDateTime[] {lo, hi});
            } catch (Exception e) {
                // Undecodable / non-temporal bounds -> leave the column out so the manifest is conservatively kept.
                LOG.debug("skip manifest partition range for column {}", name, e);
            }
        }
        return ranges;
    }

    private static long orZeroRows(Long value) {
        return value == null ? 0L : value;
    }

    // A manifest can only be counted via addedRowsCount / existingRowsCount when the
    // manifest-list entry carries those row-count fields. They were added in Iceberg v2
    // manifest-list format (~0.10, 2021); v1 manifest lists and pre-0.10 metadata lack them.
    // All modern writers (StarRocks, Spark, Trino, Flink, etc.) write v2+ manifest lists
    // that include these fields, so normal tables always pass this check. It only rejects
    // manifests from very old or non-standard Iceberg metadata — and even then, only when
    // the manifest actually contains live files (added / existing / deleted).
    private static boolean canCountRowsFromManifest(ManifestFile manifest) {
        // At least one non-null row count → safe to estimate from manifest metadata.
        if (manifest.addedRowsCount() != null || manifest.existingRowsCount() != null) {
            return true;
        }
        // Both row counts are null. If the manifest has any live files, the count would be
        // a severe under-estimate → caller must fall back to planFiles for exact cardinality.
        return !manifest.hasAddedFiles() && !manifest.hasExistingFiles() && !manifest.hasDeletedFiles();
    }

    private IcebergSplitScanTask buildIcebergSplitScanTask(
            FileScanTask fileScanTask, Expression icebergPredicate, PredicateSearchKey filter) {
        long offset = fileScanTask.start();
        long length = fileScanTask.length();
        // With the statistics of a few columns requested, the file already carries just those (cheap to keep), and the
        // min/max optimization may reuse these tasks under the same key, so they keep them. All columns' statistics
        // are dropped.
        DataFile dataFile = filter.getParams().isEnableColumnStats() && filter.getParams().getStatsColumnNames() != null ?
                fileScanTask.file() : fileScanTask.file().copyWithoutStats();
        DeleteFile[] deleteFiles = fileScanTask.deletes().stream()
                .map(DeleteFile::copyWithoutStats)
                .toArray(DeleteFile[]::new);

        PartitionSpec taskSpec = fileScanTask.spec();
        Schema taskSchema = fileScanTask.spec().schema();
        String schemaString;
        String partitionString;
        FileScanTaskSchema schemaKey = new FileScanTaskSchema(filter.getDatabaseName(), filter.getTableName(),
                taskSchema.schemaId(), taskSpec.specId());
        Pair<String, String> schema = fileScanTaskSchemas.get(schemaKey);
        if (schema == null) {
            schemaString = SchemaParser.toJson(fileScanTask.spec().schema());
            partitionString = PartitionSpecParser.toJson(fileScanTask.spec());
            fileScanTaskSchemas.put(schemaKey, Pair.create(schemaString, partitionString));
        } else {
            schemaString = schema.first;
            partitionString = schema.second;
        }

        ResidualEvaluator residualEvaluator = ResidualEvaluator.of(taskSpec, icebergPredicate, true);

        BaseFileScanTask baseFileScanTask = new BaseFileScanTask(
                dataFile,
                deleteFiles,
                schemaString,
                partitionString,
                residualEvaluator);
        return new IcebergSplitScanTask(offset, length, baseFileScanTask);
    }

    @Override
    public void refreshTable(String srDbName, Table table, List<String> partitionNames, boolean onlyCachedPartitions) {
        if (isResourceMappingCatalog(catalogName)) {
            refreshTableWithResource(table);
        } else {
            IcebergTable icebergTable = (IcebergTable) table;
            String dbName = icebergTable.getCatalogDBName();
            String tableName = icebergTable.getCatalogTableName();
            tables.remove(TableIdentifier.of(dbName, tableName));
            try {
                icebergCatalog.refreshTable(dbName, tableName, new ConnectContext(), jobPlanningExecutor);
            } catch (Exception e) {
                LOG.error("Failed to refresh table {}.{}.{}. invalidate cache", catalogName, dbName, tableName, e);
                icebergCatalog.invalidateCache(dbName, tableName);
            }
        }
    }

    /**
     * Drop only the cached table object, with no remote I/O and without the catalog's per-table refresh lock: the
     * planner's next getTable then loads the table as it is now. A refresh would load it remotely under that lock,
     * so concurrent INSERTs reading the same source queue behind each other's remote load. The partition and
     * manifest caches are keyed by snapshot and file path, so they stay valid for whatever snapshot is loaded.
     */
    @Override
    public void invalidateTableForRead(String srDbName, Table table) {
        if (isResourceMappingCatalog(catalogName)) {
            refreshTable(srDbName, table, new ArrayList<>(), false);
            return;
        }
        IcebergTable icebergTable = (IcebergTable) table;
        String dbName = icebergTable.getCatalogDBName();
        String tableName = icebergTable.getCatalogTableName();
        tables.remove(TableIdentifier.of(dbName, tableName));
        icebergCatalog.invalidateTableCache(dbName, tableName);
    }

    // As invalidateTableForRead: the partition and manifest caches are keyed by snapshot and file path.
    @Override
    public void invalidateCachedTable(String dbName, String tableName) {
        tables.remove(TableIdentifier.of(dbName, tableName));
        icebergCatalog.invalidateTableCache(dbName, tableName);
    }

    private void refreshTableWithResource(Table table) {
        IcebergTable icebergTable = (IcebergTable) table;
        org.apache.iceberg.Table nativeTable = icebergTable.getNativeTable();
        try {
            if (nativeTable instanceof BaseTable) {
                BaseTable baseTable = (BaseTable) nativeTable;
                if (baseTable.operations().refresh() == null) {
                    // If table is loaded successfully, current table metadata will never be null.
                    // So when we get a null metadata after refresh, it indicates the table has been dropped.
                    // See: https://github.com/StarRocks/starrocks/issues/3076
                    throw new NoSuchTableException("No such table: %s", nativeTable.name());
                }
            } else {
                // table loaded by GlobalStateMgr should be a base table
                throw new StarRocksConnectorException("Invalid table type of %s, it should be a BaseTable!", nativeTable.name());
            }
        } catch (NoSuchTableException e) {
            throw new StarRocksConnectorException("No such table  %s", nativeTable.name());
        } catch (IllegalStateException ei) {
            throw new StarRocksConnectorException("Refresh table %s with failure, the table under hood" +
                    " may have been dropped. You should re-create the external table. cause %s",
                    nativeTable.name(), ei.getMessage());
        }

    }

    @Override
    public void finishSink(String dbName, String tableName, List<TSinkCommitInfo> commitInfos, String branch) {
        finishSink(dbName, tableName, commitInfos, branch, null);
    }

    @Override
    public void finishSink(String dbName, String tableName, List<TSinkCommitInfo> commitInfos, String branch, Object extra) {
        finishSink(dbName, tableName, commitInfos, branch, extra, null);
    }

    @Override
    public void finishSink(String dbName, String tableName, List<TSinkCommitInfo> commitInfos, String branch, Object extra,
                           ConnectContext context) {
        // Skip the commit entirely when there is nothing to write — a zero-row INSERT/UPDATE/DELETE
        // would otherwise produce an empty `append` snapshot that pollutes snapshot history and
        // confuses downstream CDC consumers. A rewrite that only drops files (every row of them deleted) has
        // no data file to add but must still commit.
        boolean rewriteOnlyRemovesFiles = commitInfos.isEmpty() && extra instanceof IcebergSinkExtra sinkExtra
                && sinkExtra.isRewrite() && !sinkExtra.getScannedDataFiles().isEmpty();
        if (commitInfos.isEmpty() && !rewriteOnlyRemovesFiles) {
            LOG.info("Skipping empty Iceberg commit for {}.{} (no data or delete files produced)", dbName, tableName);
            return;
        }

        // Normalize db name and table name to lower case for commit queue key
        // because some catalogs are case-insensitive (e.g., Hive, Glue)
        //
        // The normalizing for all catalogs is safe because:
        // 1. The commit queue only serializes commits, it doesn't affect table identity
        // 2. In the rare case where two tables differ only by case (e.g., "db.Table" vs "db.TABLE"),
        //    sharing the same commit queue executor is harmless - commits are still serialized
        // 3. It prevents bugs from inconsistent casing in user code (e.g., finishSink("DB") vs finishSink("db"))
        String queueDbName = dbName.toLowerCase(Locale.ROOT);
        String queueTableName = tableName.toLowerCase(Locale.ROOT);

        final boolean isOverwrite;
        final boolean isRewrite;
        if (!commitInfos.isEmpty()) {
            TSinkCommitInfo sinkCommitInfo = commitInfos.get(0);
            if (sinkCommitInfo.isSetIs_overwrite()) {
                isOverwrite = sinkCommitInfo.is_overwrite;
                isRewrite = false;
            } else if (sinkCommitInfo.isSetIs_rewrite()) {
                isOverwrite = false;
                isRewrite = sinkCommitInfo.is_rewrite;
            } else {
                isOverwrite = false;
                isRewrite = false;
            }
        } else {
            isOverwrite = false;
            isRewrite = rewriteOnlyRemovesFiles;
        }

        final List<TIcebergDataFile> dataFiles = commitInfos.stream()
                .map(TSinkCommitInfo::getIceberg_data_file).collect(Collectors.toList());

        // Commit task that performs the actual Iceberg transaction commit
        IcebergCommitQueueManager.CommitTask commitTask = () -> {
            IcebergTable table = (IcebergTable) getTable(new ConnectContext(), dbName, tableName);
            org.apache.iceberg.Table nativeTbl = table.getNativeTable();
            Transaction transaction = nativeTbl.newTransaction();

            // Validate the whole file set before any file is built or committed.
            //
            // These are refusals, not commit failures, so commitWithCleanup never sees them -- and it
            // is the only thing that calls deleteUncommittedDataFiles. Throwing straight out of the
            // build loops therefore left the BE's output on object storage forever, unreferenced by
            // any snapshot: for an encrypted table, permanent plaintext copies of exactly the rows
            // the refusal was protecting. So refuse here, and delete what the BE wrote.
            //
            // The equality-delete check needs a full pass because the flag scan below short-circuits
            // on `break` and would miss a delete that is not first.
            for (TIcebergDataFile dataFile : dataFiles) {
                if (dataFile.isSetFile_content() &&
                        dataFile.getFile_content() == TIcebergFileContent.EQUALITY_DELETES) {
                    // The dispatch below is a two-way split on POSITION_DELETES, so an equality
                    // delete falls into the data-file arm and would be committed through
                    // buildDataFile as a DataFile -- its rows ADDED to the table instead of deleting
                    // anything, silently. StarRocks emits none today; this makes that an enforced
                    // invariant. On an encrypted table it would also carry the literal column values
                    // that table encryption exists to protect.
                    refuseAndDeleteUncommitted(dataFiles, dbName, tableName,
                            "Refusing to commit %s into %s: equality-delete files are not supported. " +
                                    "Committing one would add its rows to the table rather than delete " +
                                    "them, and on an encrypted table would expose the column values it " +
                                    "matches on.",
                            dataFile.path, nativeTbl.name());
                }
            }
            try {
                for (TIcebergDataFile dataFile : dataFiles) {
                    validateFileEncryption(dataFile, nativeTbl);
                }
            } catch (StarRocksConnectorException e) {
                deleteUncommittedQuietly(dataFiles, dbName, tableName);
                throw e;
            }

            boolean hasPositionDeletes = false;
            boolean hasDataFiles = false;
            for (TIcebergDataFile dataFile : dataFiles) {
                if (dataFile.isSetFile_content() &&
                        dataFile.getFile_content() == TIcebergFileContent.POSITION_DELETES) {
                    hasPositionDeletes = true;
                } else {
                    hasDataFiles = true;
                }
                if (hasPositionDeletes && hasDataFiles) {
                    break;
                }
            }

            // Route MERGE by its operation type, not by the emitted file mix. Routing on
            // the file mix alone is wrong for a MERGE in two ways: (1) an INSERT-only MERGE
            // emits data files only and would take the plain-append path, which ignores the
            // frozen base snapshot and conflict-detection filter and so escapes SERIALIZABLE
            // conflict detection; (2) a delete-only MERGE would take the pure-DELETE path,
            // which records iceberg_delete_* metrics instead of the merge accounting and
            // skips validateNoConflictingDeleteFiles. Sending every MERGE that emits files
            // through commitRowDeltaOperation gives it uniform SERIALIZABLE validation and
            // merge metrics; commitRowDeltaOperation handles a data-only or delete-only file
            // set (it conditionally addRows()/addDeletes()). An empty MERGE (no files) has
            // nothing to validate or count and falls through to the no-op append path.
            boolean isMerge = extra instanceof IcebergSinkExtra
                    && ((IcebergSinkExtra) extra).getOperationType() == IcebergSinkExtra.OperationType.MERGE;

            if ((hasPositionDeletes && hasDataFiles) || (isMerge && (hasDataFiles || hasPositionDeletes))) {
                // UPDATE, or any MERGE that emitted files: RowDelta with delete and/or data files
                commitRowDeltaOperation(transaction, nativeTbl, dataFiles, branch,
                        dbName, tableName, extra, context);
            } else if (hasPositionDeletes) {
                // Pure (non-MERGE) DELETE (unchanged)
                commitDeleteOperation(transaction, nativeTbl, dataFiles, branch,
                        dbName, tableName, extra, context);
            } else {
                // Pure INSERT/OVERWRITE, or an empty MERGE (unchanged)
                commitDataOperation(transaction, nativeTbl, dataFiles, branch, isOverwrite,
                        isRewrite, extra, dbName, tableName, context);
            }
        };

        try {
            // Use commit queue if available and enabled, otherwise execute directly (original logic)
            if (commitQueueManager != null && commitQueueManager.isEnabled()) {
                // Use commit queue to serialize commits to the same table and avoid optimistic locking conflicts
                commitQueueManager.submitCommitAndRethrow(catalogName, queueDbName, queueTableName, commitTask);
            } else {
                // Direct execution without queueing (original logic)
                // The commit task internally uses commitWithCleanup which already handles exceptions
                // and converts them to RuntimeException. We need to catch Exception due to the
                // CommitTask.execute() signature, but RuntimeException and Error will propagate as-is.
                try {
                    commitTask.execute();
                } catch (RuntimeException | Error e) {
                    throw e;
                } catch (Exception e) {
                    // Should not reach here as commitWithCleanup already handles all exceptions
                    throw new RuntimeException(e);
                }
            }
        } catch (RuntimeException e) {
            // The commit may have landed although its state is unknown, so tell the other FEs as on success (this
            // FE's copy is dropped by the cleanup of commitWithCleanup, on the commit thread once the commit ends).
            // The commit queue throws the unknown state itself when it stops waiting; commitWithCleanup wraps
            // Iceberg's one, so one cause level is enough.
            if (e instanceof CommitStateUnknownException || e.getCause() instanceof CommitStateUnknownException) {
                LOG.warn("Commit state of {}.{}.{} is unknown, telling the other FEs to drop the table",
                        catalogName, dbName, tableName);
                notifyOthersFeTableChanged(dbName, tableName);
            }
            throw e;
        }

        // Outside the commit queue, so a slow peer does not hold up the next commit to the table.
        invalidateOthersFeTable(dbName, tableName);
    }

    // Dispatches the asynchronous refresh of the other FEs and waits for them to drop the table: what every path
    // that changes an Iceberg table calls, so that none of them does only one of the two. Never throws.
    private void notifyOthersFeTableChanged(String dbName, String tableName) {
        LOG.info("Tell the other FEs that iceberg table {}.{}.{} changed", catalogName, dbName, tableName);
        GlobalStateMgr.getCurrentState().notifyOthersFeTableChanged(new TableName(catalogName, dbName, tableName),
                Config.external_table_commit_invalidate_other_fe_timeout_ms);
    }

    // A change to an Iceberg table writes no edit log, so the journal wait of a forwarded statement does nothing
    // for it, and the refresh dispatched to the other FEs is not waited for: make them drop the pre-change table
    // before the statement returns, so that a read on any FE sees the change. Never throws.
    private void invalidateOthersFeTable(String dbName, String tableName) {
        GlobalStateMgr.getCurrentState().invalidateOthersFeTable(new TableName(catalogName, dbName, tableName),
                Config.external_table_commit_invalidate_other_fe_timeout_ms);
    }

    private void commitWithCleanup(Runnable commitAction, Runnable cleanupAction,
                                   List<TIcebergDataFile> dataFiles, String dbName, String tableName) {
        try {
            commitAction.run();
        } catch (Exception e) {
            // Check if this is a "commit state unknown" exception
            // - Iceberg's CommitStateUnknownException: from the actual Iceberg commit operation
            // - or from commit queue timeout/interruption where the actual commit may still be in progress
            boolean isCommitStateUnknown = e instanceof CommitStateUnknownException;

            if (!isCommitStateUnknown) {
                // Only delete files if we're certain the commit failed
                List<String> toDeleteFiles = dataFiles.stream()
                        .map(TIcebergDataFile::getPath)
                        .collect(Collectors.toList());
                icebergCatalog.deleteUncommittedDataFiles(toDeleteFiles);
            } else {
                // Commit state is unknown - the commit may have succeeded, failed, or still be in progress
                // Do NOT delete the data files as they may have been committed
                LOG.warn("Commit state unknown for {}.{}.{}, data files may have been committed. " +
                                "Do NOT retry without verification to avoid duplicate data ingestion.",
                        catalogName, dbName, tableName);
            }
            LOG.error("Failed to commit iceberg transaction on {}.{}", dbName, tableName, e);
            String message = commitFailureMessage(e, catalogName, dbName, tableName);
            // finishSink must still see an unknown state, to tell the other FEs
            throw isCommitStateUnknown ? new StarRocksConnectorException(message, e)
                    : new StarRocksConnectorException(message);
        } finally {
            cleanupAction.run();
        }
    }

    // Iceberg's own text for a commit rejected because the table moved on after this statement read it
    // names neither cause nor remedy. The failed commit drops this FE's cached table (cleanupAction), but a
    // retry may run on another FE that still caches the old metadata, so point at REFRESH EXTERNAL TABLE.
    @VisibleForTesting
    static String commitFailureMessage(Exception e, String catalogName, String dbName, String tableName) {
        String table = dbName + "." + tableName;
        String remedy = String.format("Run REFRESH EXTERNAL TABLE %s.%s and retry the statement.", catalogName, table);
        if (e instanceof ValidationException) {
            return String.format("Iceberg table %s was changed by another commit after this statement read it, " +
                    "and the change conflicts with this statement: %s. %s", table, e.getMessage(), remedy);
        }
        // Raised by Iceberg when the commit applies the BE's Parquet position deletes to a table that is now
        // format version 3 or later: the statement was planned against older, format-version-2 metadata.
        if (e instanceof IllegalArgumentException && e.getMessage() != null
                && e.getMessage().startsWith("Must use DVs for position deletes")) {
            return String.format("Iceberg table %s was upgraded to a newer format version after this statement " +
                    "was planned against its format-version-2 metadata, so the position delete files it wrote " +
                    "are no longer accepted (%s). %s", table, e.getMessage(), remedy);
        }
        return e.getMessage();
    }

    private void invalidateCacheAfterCommit(String dbName, String tableName) {
        // Invalidate cache after commit
        tables.remove(TableIdentifier.of(dbName, tableName));
        icebergCatalog.invalidateTableCache(dbName, tableName);
        icebergCatalog.invalidatePartitionCache(dbName, tableName);
    }

    // The spec the BE partitioned this DML's output by: frozen at plan time, it differs from the current spec
    // when the spec evolved between planning and commit.
    private static PartitionSpec writeSpec(org.apache.iceberg.Table nativeTbl, Object extra) {
        Integer specId = extra instanceof IcebergSinkExtra ? ((IcebergSinkExtra) extra).getWriteSpecId() : null;
        if (specId == null) {
            return nativeTbl.spec();
        }
        PartitionSpec spec = nativeTbl.specs().get(specId);
        if (spec == null) {
            // Expiring snapshots can remove an unused spec; the BE paths cannot be parsed without it.
            throw new StarRocksConnectorException("partition spec " + specId + " the statement was planned with "
                    + "no longer exists");
        }
        return spec;
    }

    // Finds, in the base snapshot, the referenced data files for position deletes so each delete file inherits
    // the exact spec and partition tuple of its target data file instead of relying on BE-recomputed paths
    // (which diverge under partition evolution, timestamptz transforms, partition-column updates, or legacy files).
    // Manifests that the DML scan left complete in the manifest cache are looked up there first; the rest are
    // read in parallel.
    private Map<String, DataFile> findReferencedDataFiles(org.apache.iceberg.Table nativeTbl,
                                                          List<TIcebergDataFile> dataFiles,
                                                          Long baseSnapshotId) {
        if (baseSnapshotId == null || nativeTbl.specs().values().stream().allMatch(PartitionSpec::isUnpartitioned)) {
            return Map.of();
        }
        Set<String> referenced = dataFiles.stream()
                .filter(f -> isPositionDelete(f) && f.isSetReferenced_data_file())
                .map(TIcebergDataFile::getReferenced_data_file)
                .collect(Collectors.toSet());
        if (referenced.isEmpty()) {
            return Map.of();
        }
        Snapshot snapshot = nativeTbl.snapshot(baseSnapshotId);
        if (snapshot == null) {
            throw new StarRocksConnectorException("base snapshot " + baseSnapshotId + " not found");
        }
        Map<String, DataFile> found = new ConcurrentHashMap<>();
        List<ManifestFile> uncached = new ArrayList<>();
        for (ManifestFile manifest : snapshot.dataManifests(nativeTbl.io())) {
            Map<String, DataFile> cached = icebergCatalog instanceof CachingIcebergCatalog
                    ? ((CachingIcebergCatalog) icebergCatalog).findCachedDataFiles(manifest, referenced) : null;
            if (cached == null) {
                uncached.add(manifest);
            } else {
                found.putAll(cached);
                if (found.size() == referenced.size()) {
                    return found;
                }
            }
        }
        if (found.size() == referenced.size() || uncached.isEmpty()) {
            return found;
        }

        int groups = Math.min(uncached.size(), MAX_OTHER_SPEC_MANIFEST_READERS);
        List<CompletableFuture<Void>> reads = new ArrayList<>();
        for (int g = 0; g < groups; g++) {
            List<ManifestFile> group = new ArrayList<>();
            for (int i = g; i < uncached.size(); i += groups) {
                group.add(uncached.get(i));
            }
            reads.add(CompletableFuture.runAsync(
                    () -> readReferencedDataFiles(nativeTbl, group, referenced, found), jobPlanningExecutor));
        }
        try {
            CompletableFuture.allOf(reads.toArray(new CompletableFuture[0])).get();
        } catch (InterruptedException e) {
            // The commit queue interrupts a timed-out commit; stop reading instead of committing afterwards.
            reads.forEach(read -> read.cancel(true));
            Thread.currentThread().interrupt();
            throw new StarRocksConnectorException("interrupted while looking up referenced data files", e);
        } catch (ExecutionException e) {
            throw new StarRocksConnectorException("failed to look up referenced data files: "
                    + e.getCause().getMessage(), e.getCause());
        }
        return found;
    }

    private static void readReferencedDataFiles(org.apache.iceberg.Table nativeTbl, List<ManifestFile> manifests,
                                                Set<String> referenced, Map<String, DataFile> found) {
        for (ManifestFile manifest : manifests) {
            if (found.size() == referenced.size()) {
                return;
            }
            try (ManifestReader<DataFile> reader = ManifestFiles.read(manifest, nativeTbl.io(), nativeTbl.specs())
                    .select(ImmutableList.of("file_path", "partition"))) {
                for (DataFile file : reader) {
                    if (referenced.contains(file.location())) {
                        found.put(file.location(), file);
                    }
                }
            } catch (IOException e) {
                throw new UncheckedIOException("failed to read manifest " + manifest.path(), e);
            }
        }
    }

    private static boolean isPositionDelete(TIcebergDataFile dataFile) {
        return dataFile.isSetFile_content() && dataFile.getFile_content() == TIcebergFileContent.POSITION_DELETES;
    }

    // The AAD prefix length BE generates for every encrypted file (ParquetFileWriter). Fixed rather than
    // configurable, so a commit can check it exactly.
    private static final int AAD_PREFIX_LENGTH = 16;

    /**
     * Refuses this file if the table declares encryption but the file was not encrypted to the
     * table's policy. Split out from {@link #encryptionKeyMetadata} so {@code finishSink} can run it
     * over the whole file set <em>before</em> anything is built or committed: the throw has to happen
     * somewhere that can still delete what the BE wrote, and the build loops cannot.
     */
    private void validateFileEncryption(TIcebergDataFile file, org.apache.iceberg.Table nativeTbl) {
        // The same predicate the sinks used to decide whether BE should encrypt (writeSignalOrNull), so the
        // plan and the commit cannot disagree about which tables are encrypted.
        boolean tableIsEncrypted = IcebergEncryption.declaresEncryption(nativeTbl.properties());
        if (!tableIsEncrypted) {
            // The other direction matters as much: a file BE encrypted reaching a commit that would record no
            // key. The commit re-reads the table, so if encryption.key-id was removed after planning, the key
            // would be dropped here and the encrypted file committed with nothing able to decrypt it -- the
            // data lost for good. Refuse instead; finishSink then deletes what BE wrote.
            if (file.isSetFile_dek()) {
                throw new StarRocksConnectorException(
                        "Refusing to commit %s into %s: the file was written encrypted but the table no longer " +
                                "declares encryption (%s), so its data key would not be recorded and the file " +
                                "could never be read. Retry the statement.",
                        file.path, nativeTbl.name(), ENCRYPTION_TABLE_KEY);
            }
            return;
        }
        // An encrypted table is format version 3, where Iceberg accepts only deletion vectors, and
        // StarRocks writes Parquet position deletes. Planning refuses the statements that would write them;
        // this keeps one that got past it from reaching the commit.
        if (isPositionDelete(file)) {
            throw new StarRocksConnectorException(
                    "Refusing to commit %s into encrypted table %s: position delete files are not supported " +
                            "on encrypted Iceberg tables.",
                    file.path, nativeTbl.name());
        }
        if (!file.isSetFile_dek()) {
            throw new StarRocksConnectorException(
                    "Refusing to commit %s into encrypted table %s: the backend returned no data " +
                            "encryption key, which means the file was written unencrypted. This usually " +
                            "means the BE does not support Iceberg table encryption; check that FE and BE " +
                            "are the same version.",
                    file.path, nativeTbl.name());
        }
        // The key BE returned must be the length the table's policy asked for. Nothing else checks
        // this: BE picks the length from what FE sent, and a mismatch would commit a file encrypted
        // below the table's declared strength with no error anywhere.
        int expectedDekLength = PropertyUtil.propertyAsInt(
                nativeTbl.properties(), ENCRYPTION_DEK_LENGTH, ENCRYPTION_DEK_LENGTH_DEFAULT);
        int actualDekLength = file.getFile_dek().length;
        if (actualDekLength != expectedDekLength) {
            throw new StarRocksConnectorException(
                    "Refusing to commit %s: it was encrypted with a %d-byte data key but the table's " +
                            "encryption.data-key-length is %d. Committing would record a file weaker " +
                            "than the table's encryption policy.",
                    file.path, actualDekLength, expectedDekLength);
        }
        // BE withholds the AAD prefix from the file (disable_aad_prefix_storage), so the copy recorded in
        // key_metadata is the only one. Committing without it, or with a wrong-sized one, records a file whose
        // module AADs no reader can rebuild: GCM verification then fails on every read, forever.
        if (!file.isSetAad_prefix() || file.getAad_prefix().length != AAD_PREFIX_LENGTH) {
            throw new StarRocksConnectorException(
                    "Refusing to commit %s: the backend returned %s AAD prefix, but an encrypted file needs its " +
                            "%d-byte prefix recorded in key_metadata to be readable.",
                    file.path, file.isSetAad_prefix() ? "a " + file.getAad_prefix().length + "-byte" : "no",
                    AAD_PREFIX_LENGTH);
        }
    }

    /**
     * Deletes files the BE already wrote, for a refusal that never reaches
     * {@link #commitWithCleanup} (the only other caller of
     * {@code deleteUncommittedDataFiles}). Best-effort: a cleanup failure must not mask the refusal
     * that caused it, so it is logged and the original exception still propagates.
     */
    private void deleteUncommittedQuietly(List<TIcebergDataFile> dataFiles, String dbName, String tableName) {
        try {
            icebergCatalog.deleteUncommittedDataFiles(
                    dataFiles.stream().map(TIcebergDataFile::getPath).collect(Collectors.toList()));
        } catch (Exception cleanupFailure) {
            LOG.warn("Failed to delete uncommitted data files for {}.{} after refusing the commit; " +
                    "they remain on storage and must be removed manually", dbName, tableName, cleanupFailure);
        }
    }

    /** Deletes what the BE wrote, then refuses. See {@link #deleteUncommittedQuietly}. */
    private void refuseAndDeleteUncommitted(List<TIcebergDataFile> dataFiles, String dbName, String tableName,
                                            String message, Object... args) {
        deleteUncommittedQuietly(dataFiles, dbName, tableName);
        throw new StarRocksConnectorException(message, args);
    }

    /**
     * The Iceberg {@code key_metadata} for a file BE just wrote, or null when the table is not
     * encrypted.
     *
     * <p>The requirement is driven by the TABLE, not by what BE happened to send. Keying it off
     * {@code isSetFile_dek()} fails OPEN: a BE that does not implement encryption ignores the unknown
     * optional thrift field, writes plaintext, and returns no key -- so the check would be skipped and
     * the plaintext file committed into an encrypted table. That is reachable during a rolling upgrade
     * with a new FE and an old BE.
     */
    private ByteBuffer encryptionKeyMetadata(TIcebergDataFile file, org.apache.iceberg.Table nativeTbl) {
        // Re-checked rather than assumed: this is the last point before the key is recorded, and the
        // data-file builder calls it independently of finishSink's pre-pass. Keeping the check here means
        // a new caller cannot skip it.
        validateFileEncryption(file, nativeTbl);
        if (!IcebergEncryption.declaresEncryption(nativeTbl.properties())) {
            return null;
        }
        return StarRocksKeyMetadata.serialize(file.getFile_dek(), file.getAad_prefix());
    }

    private org.apache.iceberg.DeleteFile buildPositionDeleteFile(
            TIcebergDataFile dataFile, PartitionSpec partitionSpec, org.apache.iceberg.Table nativeTbl,
            Map<String, DataFile> referencedDataFiles) {
        // Position delete files must carry the referenced data file's own spec and partition tuple, not a tuple
        // recomputed from row values on BE (which can diverge under partition evolution, timestamptz transforms,
        // partition-column updates, or legacy files).
        DataFile referenced = dataFile.isSetReferenced_data_file()
                ? referencedDataFiles.get(dataFile.getReferenced_data_file()) : null;
        PartitionSpec deleteSpec = partitionSpec;
        StructLike partition = null;
        if (referenced != null) {
            deleteSpec = nativeTbl.specs().get(referenced.specId());
            partition = referenced.partition();
        } else if (partitionSpec.isPartitioned()) {
            partition = IcebergPartitionData.partitionDataFromPath(
                    getIcebergRelativePartitionPath(IcebergUtil.tableDataLocation(nativeTbl), dataFile.partition_path),
                    dataFile.isSetPartition_null_fingerprint() ?
                            dataFile.getPartition_null_fingerprint() :
                            "0".repeat(partitionSpec.fields().size()),
                    partitionSpec);
        }

        FileMetadata.Builder builder = FileMetadata.deleteFileBuilder(deleteSpec)
                .ofPositionDeletes()
                .withPath(dataFile.path)
                .withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(dataFile.file_size_in_bytes)
                .withRecordCount(dataFile.record_count)
                .withPartition(deleteSpec.isPartitioned() ? partition : null)
                .withMetrics(dataFile.isSetColumn_stats() ?
                        IcebergApiConverter.buildDataFileMetrics(dataFile, nativeTbl) : null);

        if (dataFile.isSetReferenced_data_file()) {
            builder.withReferencedDataFile(dataFile.getReferenced_data_file());
        }
        return builder.build();
    }

    private org.apache.iceberg.DataFile buildDataFile(
            TIcebergDataFile dataFile, PartitionSpec partitionSpec, org.apache.iceberg.Table nativeTbl) {
        Metrics metrics = IcebergApiConverter.applyWriteMetricsConfig(
                IcebergApiConverter.buildDataFileMetrics(dataFile, nativeTbl), nativeTbl);
        DataFiles.Builder builder = DataFiles.builder(partitionSpec)
                .withMetrics(metrics)
                .withPath(dataFile.path)
                .withFormat(dataFile.format)
                .withRecordCount(dataFile.record_count)
                .withFileSizeInBytes(dataFile.file_size_in_bytes)
                .withSplitOffsets(dataFile.split_offsets);

        ByteBuffer keyMetadata = encryptionKeyMetadata(dataFile, nativeTbl);
        if (keyMetadata != null) {
            builder.withEncryptionKeyMetadata(keyMetadata);
        }

        if (partitionSpec.isPartitioned()) {
            String nullFingerprint = dataFile.isSetPartition_null_fingerprint() ?
                    dataFile.getPartition_null_fingerprint() :
                    "0".repeat(partitionSpec.fields().size());
            String relativePartitionLocation = getIcebergRelativePartitionPath(
                    IcebergUtil.tableDataLocation(nativeTbl), dataFile.partition_path);
            builder.withPartition(IcebergPartitionData.partitionDataFromPath(
                    relativePartitionLocation, nullFingerprint, partitionSpec));
        }
        return builder.build();
    }

    private void commitDeleteOperation(Transaction transaction, org.apache.iceberg.Table nativeTbl,
                                       List<TIcebergDataFile> dataFiles, String branch,
                                       String dbName, String tableName, Object extra,
                                       ConnectContext context) {
        long startMs = System.currentTimeMillis();
        String deleteType = "position";

        // DELETE operations - use RowDelta
        RowDelta rowDelta = transaction.newRowDelta();
        if (branch != null) {
            rowDelta.toBranch(branch);
        }

        ImmutableSet.Builder<String> referencedDataFiles = ImmutableSet.builder();
        for (TIcebergDataFile dataFile : dataFiles) {
            if (dataFile.isSetReferenced_data_file()) {
                referencedDataFiles.add(dataFile.getReferenced_data_file());
            }
        }

        // Use the base snapshot id frozen at plan time so conflict detection covers
        // every commit landed between scan and commit. Falling back to currentSnapshot
        // here would silently skip that window and defeat SERIALIZABLE isolation.
        Long baseSnapshotId = extra instanceof IcebergSinkExtra
                ? ((IcebergSinkExtra) extra).getBaseSnapshotId() : null;
        if (baseSnapshotId == null) {
            Snapshot head = headSnapshot(nativeTbl, branch);
            if (head != null) {
                baseSnapshotId = head.snapshotId();
            }
        }
        if (baseSnapshotId != null) {
            rowDelta.validateFromSnapshot(baseSnapshotId);
        }
        final Long lookupSnapshotId = baseSnapshotId;

        // Validate that referenced data files exist and haven't been deleted
        rowDelta.validateDataFilesExist(referencedDataFiles.build());
        rowDelta.validateDeletedFiles();

        // Set conflict detection filter if available
        // This filter defines which data files should be checked for conflicts during validation
        if (extra instanceof IcebergSinkExtra) {
            Expression conflictDetectionFilterObj = ((IcebergSinkExtra) extra).getConflictDetectionFilter();
            if (conflictDetectionFilterObj != null) {
                rowDelta.conflictDetectionFilter(conflictDetectionFilterObj);
            }
        }

        IsolationLevel isolationLevel = IsolationLevel.fromName(nativeTbl.properties().
                getOrDefault(DELETE_ISOLATION_LEVEL, DELETE_ISOLATION_LEVEL_DEFAULT));
        if (isolationLevel == IsolationLevel.SERIALIZABLE) {
            rowDelta.validateNoConflictingDataFiles();
        }

        // Set audit info for the commit
        if (context != null) {
            updateCommitInfo(rowDelta, context);
        }

        try {
            // Build the delete files inside commitWithCleanup so a failed lookup deletes the BE-written files.
            commitWithCleanup(() -> {
                // Validate the plan-time spec and resolve each delete file's target data file partition.
                PartitionSpec partitionSpec = writeSpec(nativeTbl, extra);
                Map<String, DataFile> referencedDataFileMap =
                        findReferencedDataFiles(nativeTbl, dataFiles, lookupSnapshotId);
                for (TIcebergDataFile dataFile : dataFiles) {
                    rowDelta.addDeletes(buildPositionDeleteFile(dataFile, partitionSpec, nativeTbl,
                            referencedDataFileMap));
                }
                rowDelta.commit();
                transaction.commitTransaction();
            }, () -> invalidateCacheAfterCommit(dbName, tableName), dataFiles, dbName, tableName);

            // Record metrics after successful commit, from the head of the branch it committed to
            Snapshot newSnapshot = headSnapshot(nativeTbl, branch);
            if (newSnapshot != null && newSnapshot.summary() != null) {
                Map<String, String> summary = newSnapshot.summary();
                long deletedRows = Long.parseLong(
                        summary.getOrDefault(SnapshotSummary.ADDED_POS_DELETES_PROP, "0"));
                long deletedBytes = Long.parseLong(
                        summary.getOrDefault(SnapshotSummary.ADDED_FILE_SIZE_PROP, "0"));
                ConnectorMetricsMgr.increaseDeleteTotalSuccess(ConnectorMetricsMgr.CONNECTOR_ICEBERG, deleteType);
                ConnectorMetricsMgr.increaseDeleteRows(ConnectorMetricsMgr.CONNECTOR_ICEBERG, deletedRows, deleteType);
                ConnectorMetricsMgr.increaseDeleteBytes(ConnectorMetricsMgr.CONNECTOR_ICEBERG, deletedBytes, deleteType);
            } else {
                ConnectorMetricsMgr.increaseDeleteTotalSuccess(ConnectorMetricsMgr.CONNECTOR_ICEBERG, deleteType);
            }
        } catch (Exception e) {
            // Delete failure metrics are recorded centrally in StmtExecutor.recordExternalSinkFailure(),
            // which covers both commit-time failures and BE-level write failures.
            throw e;
        } finally {
            ConnectorMetricsMgr.increaseDeleteDurationMs(ConnectorMetricsMgr.CONNECTOR_ICEBERG,
                    System.currentTimeMillis() - startMs, deleteType);
        }

        asyncRefreshOthersFeMetadataCache(dbName, tableName);
    }

    // The head of the branch a row delta commits to: validation must start from an ancestor of it
    private static Snapshot headSnapshot(org.apache.iceberg.Table nativeTbl, String branch) {
        return branch == null ? nativeTbl.currentSnapshot() : nativeTbl.snapshot(branch);
    }

    private void commitRowDeltaOperation(Transaction transaction, org.apache.iceberg.Table nativeTbl,
                                          List<TIcebergDataFile> dataFiles, String branch,
                                          String dbName, String tableName, Object extra,
                                          ConnectContext context) {
        long startMs = System.currentTimeMillis();

        // UPDATE operations - use RowDelta with both delete and data files
        RowDelta rowDelta = transaction.newRowDelta();
        if (branch != null) {
            rowDelta.toBranch(branch);
        }

        ImmutableSet.Builder<String> referencedDataFiles = ImmutableSet.builder();
        long deleteFileCount = 0;
        long dataFileCount = 0;
        long deleteBytes = 0;
        long dataBytes = 0;
        for (TIcebergDataFile dataFile : dataFiles) {
            if (isPositionDelete(dataFile)) {
                if (dataFile.isSetReferenced_data_file()) {
                    referencedDataFiles.add(dataFile.getReferenced_data_file());
                }
                deleteFileCount++;
                deleteBytes += dataFile.file_size_in_bytes;
            } else {
                dataFileCount++;
                dataBytes += dataFile.file_size_in_bytes;
            }
        }

        boolean isMerge = extra instanceof IcebergSinkExtra
                && ((IcebergSinkExtra) extra).getOperationType() == IcebergSinkExtra.OperationType.MERGE;

        // Use the base snapshot id frozen at plan time so conflict detection covers every
        // commit landed between scan and commit. The MERGE/UPDATE planners freeze it from the
        // target scan whenever existing rows are modified; the fallback to the head of the target
        // branch below covers paths that do not (plain appends, target-less MERGE).
        Long baseSnapshotId = extra instanceof IcebergSinkExtra
                ? ((IcebergSinkExtra) extra).getBaseSnapshotId() : null;
        if (baseSnapshotId == null) {
            Snapshot head = headSnapshot(nativeTbl, branch);
            if (head != null) {
                baseSnapshotId = head.snapshotId();
            }
        }
        if (baseSnapshotId != null) {
            rowDelta.validateFromSnapshot(baseSnapshotId);
        }
        final Long lookupSnapshotId = baseSnapshotId;

        // Validate that referenced data files exist and haven't been deleted
        rowDelta.validateDataFilesExist(referencedDataFiles.build());
        rowDelta.validateDeletedFiles();

        // Set conflict detection filter if available
        // This filter defines which data files should be checked for conflicts during validation
        if (extra instanceof IcebergSinkExtra) {
            Expression conflictDetectionFilterObj = ((IcebergSinkExtra) extra).getConflictDetectionFilter();
            if (conflictDetectionFilterObj != null) {
                rowDelta.conflictDetectionFilter(conflictDetectionFilterObj);
            }
        }

        // MERGE and UPDATE have separate Iceberg isolation-level properties; pick by op type
        // so a table that relaxes one but not the other validates at the right level.
        IsolationLevel isolationLevel = IsolationLevel.fromName(nativeTbl.properties().getOrDefault(
                isMerge ? MERGE_ISOLATION_LEVEL : UPDATE_ISOLATION_LEVEL,
                isMerge ? MERGE_ISOLATION_LEVEL_DEFAULT : UPDATE_ISOLATION_LEVEL_DEFAULT));
        if (isolationLevel == IsolationLevel.SERIALIZABLE) {
            rowDelta.validateNoConflictingDataFiles();
        }
        // Per Iceberg's RowDelta contract, validateNoConflictingDeleteFiles must be
        // called for UPDATE/MERGE "independently of the isolation level" — a concurrent
        // writer adding position-delete files that overlap rows being updated would
        // otherwise commit silently and resurrect rows that were concurrently deleted.
        // Not required for pure DELETE (deleting an already-deleted record is
        // idempotent), which is why the sibling DELETE-commit path above does not call
        // this method.
        // Reference: https://github.com/apache/iceberg/blob/main/api/src/main/java/org/apache/iceberg/RowDelta.java#L149-L163
        rowDelta.validateNoConflictingDeleteFiles();

        if (context != null) {
            updateCommitInfo(rowDelta, context);
        }

        try {
            // Build the files inside commitWithCleanup so a rejected entry deletes the BE-written files.
            commitWithCleanup(() -> {
                // New data rows use the plan-time write spec; position deletes inherit their target data file's
                // spec and partition tuple from the base snapshot.
                PartitionSpec partitionSpec = writeSpec(nativeTbl, extra);
                Map<String, DataFile> referencedDataFileMap =
                        findReferencedDataFiles(nativeTbl, dataFiles, lookupSnapshotId);
                for (TIcebergDataFile dataFile : dataFiles) {
                    if (isPositionDelete(dataFile)) {
                        rowDelta.addDeletes(buildPositionDeleteFile(dataFile, partitionSpec, nativeTbl,
                                referencedDataFileMap));
                    } else {
                        rowDelta.addRows(buildDataFile(dataFile, partitionSpec, nativeTbl));
                    }
                }
                rowDelta.commit();
                transaction.commitTransaction();
            }, () -> invalidateCacheAfterCommit(dbName, tableName), dataFiles, dbName, tableName);

            if (isMerge) {
                ConnectorMetricsMgr.increaseIcebergMergeTotalSuccess();

                Snapshot newSnapshot = headSnapshot(nativeTbl, branch);
                if (newSnapshot != null && newSnapshot.summary() != null) {
                    // position_delete = target rows hit by UPDATE/DELETE (added position deletes);
                    // data = data rows written (UPDATE rewrites + INSERTs).
                    long positionDeleteRows = Long.parseLong(newSnapshot.summary()
                            .getOrDefault(SnapshotSummary.ADDED_POS_DELETES_PROP, "0"));
                    long dataRows = Long.parseLong(newSnapshot.summary()
                            .getOrDefault(SnapshotSummary.ADDED_RECORDS_PROP, "0"));
                    ConnectorMetricsMgr.increaseIcebergMergeRows(positionDeleteRows,
                            ConnectorMetricsMgr.FILE_TYPE_POSITION_DELETE);
                    ConnectorMetricsMgr.increaseIcebergMergeRows(dataRows,
                            ConnectorMetricsMgr.FILE_TYPE_DATA);
                }

                ConnectorMetricsMgr.increaseIcebergMergeBytes(deleteBytes,
                        ConnectorMetricsMgr.FILE_TYPE_POSITION_DELETE);
                ConnectorMetricsMgr.increaseIcebergMergeBytes(dataBytes,
                        ConnectorMetricsMgr.FILE_TYPE_DATA);
                ConnectorMetricsMgr.increaseIcebergMergeFiles(deleteFileCount,
                        ConnectorMetricsMgr.FILE_TYPE_POSITION_DELETE);
                ConnectorMetricsMgr.increaseIcebergMergeFiles(dataFileCount,
                        ConnectorMetricsMgr.FILE_TYPE_DATA);
            } else {
                ConnectorMetricsMgr.increaseUpdateTotalSuccess(ConnectorMetricsMgr.CONNECTOR_ICEBERG);

                Snapshot updateSnapshot = headSnapshot(nativeTbl, branch);
                if (updateSnapshot != null && updateSnapshot.summary() != null) {
                    long affectedRows = Long.parseLong(updateSnapshot.summary()
                            .getOrDefault(SnapshotSummary.ADDED_POS_DELETES_PROP, "0"));
                    ConnectorMetricsMgr.increaseUpdateRows(ConnectorMetricsMgr.CONNECTOR_ICEBERG, affectedRows);
                }

                ConnectorMetricsMgr.increaseUpdateBytes(ConnectorMetricsMgr.CONNECTOR_ICEBERG,
                        deleteBytes, ConnectorMetricsMgr.FILE_TYPE_POSITION_DELETE);
                ConnectorMetricsMgr.increaseUpdateBytes(ConnectorMetricsMgr.CONNECTOR_ICEBERG,
                        dataBytes, ConnectorMetricsMgr.FILE_TYPE_DATA);
                ConnectorMetricsMgr.increaseUpdateFiles(ConnectorMetricsMgr.CONNECTOR_ICEBERG,
                        deleteFileCount, ConnectorMetricsMgr.FILE_TYPE_POSITION_DELETE);
                ConnectorMetricsMgr.increaseUpdateFiles(ConnectorMetricsMgr.CONNECTOR_ICEBERG,
                        dataFileCount, ConnectorMetricsMgr.FILE_TYPE_DATA);
            }
        } finally {
            if (isMerge) {
                ConnectorMetricsMgr.increaseIcebergMergeDurationMs(System.currentTimeMillis() - startMs);
            } else {
                ConnectorMetricsMgr.increaseUpdateDurationMs(ConnectorMetricsMgr.CONNECTOR_ICEBERG,
                        System.currentTimeMillis() - startMs);
            }
        }

        asyncRefreshOthersFeMetadataCache(dbName, tableName);
    }

    private void commitDataOperation(Transaction transaction, org.apache.iceberg.Table nativeTbl,
                                     List<TIcebergDataFile> dataFiles, String branch,
                                     boolean isOverwrite, boolean isRewrite, Object extra,
                                     String dbName, String tableName,
                                     ConnectContext context) {
        long startMs = System.currentTimeMillis();
        // Determine write type: ctas, overwrite, insert (default)
        String writeType;
        if (context != null && context.isCTAS()) {
            writeType = "ctas";
        } else if (isOverwrite) {
            writeType = "overwrite";
        } else {
            writeType = "insert";
        }

        // Validate a rewrite from the snapshot it planned against, not the one current at
        // commit time. RewriteFiles checks for row-level deletes added to the files being
        // replaced over the range (startingSnapshot, current]; passing the commit-time
        // snapshot makes that range empty, so a DELETE/UPDATE that landed while the rewrite
        // was running is never seen. Replacing its data files then strands the position
        // deletes on paths no longer in the table, silently resurrecting deleted rows.
        // Resolved once, so a retried rewrite commit keeps validating from the same snapshot.
        Long baseSnapshotId = null;
        if (isRewrite && extra != null) {
            baseSnapshotId = ((IcebergSinkExtra) extra).getBaseSnapshotId();
            if (baseSnapshotId == null) {
                Snapshot currentSnapshot = nativeTbl.currentSnapshot();
                if (currentSnapshot != null) {
                    baseSnapshotId = currentSnapshot.snapshotId();
                }
            }
        }
        final Long rewriteBaseSnapshotId = baseSnapshotId;

        try {
            // Build the files inside commitWithCleanup so a rejected entry deletes the BE-written files.
            commitWithCleanup(() -> {
                // Built once and reused by every retry: the BE wrote these files under the spec current
                // now, which a refresh between retries could replace, and buildDataFile converts the
                // thrift bounds in place, so it must not run twice on the same TIcebergDataFile.
                PartitionSpec partitionSpec = nativeTbl.spec();
                List<org.apache.iceberg.DataFile> icebergDataFiles = new ArrayList<>(dataFiles.size());
                for (TIcebergDataFile dataFile : dataFiles) {
                    icebergDataFiles.add(buildDataFile(dataFile, partitionSpec, nativeTbl));
                }
                Transaction txn = transaction;
                for (int retry = 0; ; retry++) {
                    BatchWrite batchWrite = newBatchWrite(txn, isOverwrite, isRewrite, branch, extra,
                            rewriteBaseSnapshotId, context);
                    try {
                        icebergDataFiles.forEach(batchWrite::addFile);
                        batchWrite.commit();
                        txn.commitTransaction();
                        return;
                    } catch (CommitFailedException e) {
                        // A rewrite's commit only fails here after Iceberg's own retries all lost the
                        // metadata swap to other writers; a rewrite does not conflict with their appends,
                        // so try again on the latest table. Conflicts (ValidationException) and an unknown
                        // commit state are not CommitFailedException and are never retried.
                        if (!isRewrite || retry >= Config.iceberg_rewrite_commit_max_retries) {
                            throw e;
                        }
                        long sleepMs = Math.min(30_000L, 1000L << Math.min(retry, 5));
                        sleepMs += ThreadLocalRandom.current().nextLong(sleepMs / 5 + 1);
                        LOG.warn("Iceberg rewrite commit on {}.{}.{} lost to concurrent commits, retry {}/{} in {} ms",
                                catalogName, dbName, tableName, retry + 1, Config.iceberg_rewrite_commit_max_retries,
                                sleepMs, e);
                        try {
                            Thread.sleep(sleepMs);
                        } catch (InterruptedException ie) {
                            Thread.currentThread().interrupt();
                            throw e;
                        }
                        nativeTbl.refresh();
                        txn = nativeTbl.newTransaction();
                    }
                }
            }, () -> invalidateCacheAfterCommit(dbName, tableName), dataFiles, dbName, tableName);

            // Record metrics after successful commit
            Snapshot newSnapshot = nativeTbl.currentSnapshot();
            if (newSnapshot != null && newSnapshot.summary() != null) {
                Map<String, String> summary = newSnapshot.summary();
                long writtenRows = Long.parseLong(
                        summary.getOrDefault(SnapshotSummary.ADDED_RECORDS_PROP, "0"));
                long writtenBytes = Long.parseLong(
                        summary.getOrDefault(SnapshotSummary.ADDED_FILE_SIZE_PROP, "0"));
                ConnectorMetricsMgr.increaseWriteTotalSuccess(ConnectorMetricsMgr.CONNECTOR_ICEBERG, writeType);
                ConnectorMetricsMgr.increaseWriteRows(ConnectorMetricsMgr.CONNECTOR_ICEBERG, writtenRows, writeType);
                ConnectorMetricsMgr.increaseWriteBytes(ConnectorMetricsMgr.CONNECTOR_ICEBERG, writtenBytes, writeType);
                ConnectorMetricsMgr.increaseWriteFiles(ConnectorMetricsMgr.CONNECTOR_ICEBERG, dataFiles.size(), writeType);
            } else {
                ConnectorMetricsMgr.increaseWriteTotalSuccess(ConnectorMetricsMgr.CONNECTOR_ICEBERG, writeType);
            }
        } catch (Exception e) {
            // Write failure metrics are recorded centrally in StmtExecutor.recordExternalSinkFailure(),
            // which covers both commit-time failures and BE-level write failures.
            throw e;
        } finally {
            ConnectorMetricsMgr.increaseWriteDurationMs(ConnectorMetricsMgr.CONNECTOR_ICEBERG,
                    System.currentTimeMillis() - startMs, writeType);
        }

        asyncRefreshOthersFeMetadataCache(dbName, tableName);
    }

    private void asyncRefreshOthersFeMetadataCache(String dbName, String tableName) {
        LOG.info("Submit async refresh others fe iceberg metadata cache on {}.{}.{}", catalogName, dbName, tableName);
        GlobalStateMgr.getCurrentState().refreshOthersFeTableAsync(
                new TableName(catalogName, dbName, tableName), new ArrayList<>());
    }

    private BatchWrite newBatchWrite(Transaction transaction, boolean isOverwrite, boolean isRewrite, String branch,
                                     Object extra, Long rewriteBaseSnapshotId, ConnectContext context) {
        BatchWrite batchWrite = getBatchWrite(transaction, isOverwrite, isRewrite);

        if (branch != null) {
            batchWrite.toBranch(branch);
        }

        if (isRewrite && extra != null) {
            ((IcebergSinkExtra) extra).getScannedDataFiles().forEach(batchWrite::deleteFile);
            ((IcebergSinkExtra) extra).getAppliedDeleteFiles().forEach(batchWrite::deleteFile);
            if (rewriteBaseSnapshotId != null) {
                ((RewriteData) batchWrite).setSnapshotId(rewriteBaseSnapshotId);
            }
        }

        // Set audit info for the commit
        if (context != null) {
            batchWrite.setAuditInfo("StarRocks",
                    GlobalStateMgr.getCurrentState().getNodeMgr().getMySelf().getFeVersion(),
                    context.getCurrentUserIdentity() != null ? context.getCurrentUserIdentity().getUser() : "None");
        }
        return batchWrite;
    }

    public BatchWrite getBatchWrite(Transaction transaction, boolean isOverwrite, boolean isRewrite) {
        if (isRewrite) {
            return new RewriteData(transaction);
        } else if (isOverwrite) {
            return new DynamicOverwrite(transaction);
        }
        return new Append(transaction);
    }

    public static String getIcebergRelativePartitionPath(String tableDataLocation, String partitionLocation) {
        tableDataLocation = tableDataLocation.endsWith("/") ? tableDataLocation.substring(0, tableDataLocation.length() - 1) :
                tableDataLocation;
        String path = PartitionUtil.getSuffixName(tableDataLocation, partitionLocation);
        if (path.startsWith("/")) {
            path = path.substring(1);
        }
        if (path.endsWith("/")) {
            path = path.substring(0, path.length() - 1);
        }

        return path;
    }

    private PlanMode planMode(ConnectContext connectContext) {
        if (connectContext == null) {
            return PlanMode.LOCAL;
        }

        if (connectContext.getSessionVariable() == null) {
            return PlanMode.LOCAL;
        }

        return PlanMode.fromName(connectContext.getSessionVariable().getPlanMode());
    }

    private boolean enableCollectColumnStatistics(ConnectContext connectContext) {
        if (connectContext == null) {
            return false;
        }

        if (connectContext.getSessionVariable() == null) {
            return false;
        }

        return connectContext.getSessionVariable().enableIcebergColumnStatistics();
    }

    @Override
    public void clear() {
        views.clear();
        splitTasks.clear();
        databases.clear();
        tables.clear();
        uncachedTables.clear();
        scannedTables.clear();
    }

    public interface BatchWrite {
        void addFile(DataFile file);

        void deleteFile(DeleteFile file);

        void deleteFile(DataFile file);

        void commit();

        void toBranch(String targetBranch);

        SnapshotUpdate<?> getSnapshotUpdate();

        default void setAuditInfo(String engineName, String engineVersion, String user) {
            SnapshotUpdate<?> update = getSnapshotUpdate();
            if (update != null) {
                IcebergMetadata.updateCommitInfo(update, engineName, engineVersion, user);
            }
        }
    }

    public static class Append implements BatchWrite {
        private AppendFiles append;

        public Append(Transaction txn) {
            append = txn.newAppend();
        }

        @Override
        public void addFile(DataFile file) {
            append.appendFile(file);
        }

        @Override
        public void deleteFile(DeleteFile file) {
            //not implement
        }

        @Override
        public void deleteFile(DataFile file) {
            //not implement
        }

        @Override
        public void commit() {
            append.commit();
        }

        @Override
        public void toBranch(String targetBranch) {
            append = append.toBranch(targetBranch);
        }

        @Override
        public SnapshotUpdate<?> getSnapshotUpdate() {
            return append;
        }
    }

    public static class IcebergSinkExtra {
        /**
         * Which row-delta DML produced this sink. Drives metric routing on the
         * commit path (UPDATE vs MERGE counters).
         */
        public enum OperationType {
            UPDATE,
            MERGE
        }

        private final Set<DataFile> scannedDataFiles;
        private final Set<DeleteFile> appliedDeleteFiles;
        private Expression conflictDetectionFilter;
        // Base snapshot id frozen at plan time. Used by RowDelta.validateFromSnapshot
        // so conflict detection covers the window between scan and commit, not a fresher
        // snapshot re-read at commit time.
        private Long baseSnapshotId;
        // Spec of the table descriptor the BE partitions this DML's output by, frozen at plan time.
        private Integer writeSpecId;
        private OperationType operationType = OperationType.UPDATE;
        // Set by rewrite_data_files. A rewrite whose scanned files hold no live row writes no data file, yet it
        // must still commit to remove those files and their deletion vectors.
        private boolean rewrite = false;

        public IcebergSinkExtra() {
            this.scannedDataFiles = new HashSet<>();
            this.appliedDeleteFiles = new HashSet<>();
        }

        public void setOperationType(OperationType operationType) {
            this.operationType = operationType;
        }

        public OperationType getOperationType() {
            return operationType;
        }

        public void setRewrite(boolean rewrite) {
            this.rewrite = rewrite;
        }

        public boolean isRewrite() {
            return rewrite;
        }

        public void addScannedDataFiles(Set<DataFile> o) {
            scannedDataFiles.addAll(o);
        }

        public void addAppliedDeleteFiles(Set<DeleteFile> o) {
            appliedDeleteFiles.addAll(o);
        }

        public Set<DataFile> getScannedDataFiles() {
            return scannedDataFiles;
        }

        public Set<DeleteFile> getAppliedDeleteFiles() {
            return appliedDeleteFiles;
        }

        public void setConflictDetectionFilter(Expression conflictDetectionFilter) {
            this.conflictDetectionFilter = conflictDetectionFilter;
        }

        public Expression getConflictDetectionFilter() {
            return conflictDetectionFilter;
        }

        public void setBaseSnapshotId(Long baseSnapshotId) {
            this.baseSnapshotId = baseSnapshotId;
        }

        public Long getBaseSnapshotId() {
            return baseSnapshotId;
        }

        public void setWriteSpecId(Integer writeSpecId) {
            this.writeSpecId = writeSpecId;
        }

        public Integer getWriteSpecId() {
            return writeSpecId;
        }
    }

    public static class DynamicOverwrite implements BatchWrite {
        private ReplacePartitions replace;

        public DynamicOverwrite(Transaction txn) {
            replace = txn.newReplacePartitions();
        }

        @Override
        public void addFile(DataFile file) {
            replace.addFile(file);
        }

        @Override
        public void deleteFile(DeleteFile file) {
            //not implement
        }

        @Override
        public void deleteFile(DataFile file) {
            //not implement
        }

        @Override
        public void commit() {
            replace.commit();
        }

        @Override
        public void toBranch(String targetBranch) {
            replace = replace.toBranch(targetBranch);
        }

        @Override
        public SnapshotUpdate<?> getSnapshotUpdate() {
            return replace;
        }
    }

    public static class RewriteData implements BatchWrite {
        private RewriteFiles rewriteFiles;

        public RewriteData(Transaction txn) {
            rewriteFiles = txn.newRewrite();
        }

        @Override
        public void addFile(DataFile file) {
            rewriteFiles.addFile(file);
        }

        @Override
        public void deleteFile(DeleteFile file) {
            rewriteFiles.deleteFile(file);
        }

        @Override
        public void deleteFile(DataFile file) {
            rewriteFiles.deleteFile(file);
        }

        @Override
        public void commit() {
            rewriteFiles.commit();
        }

        @Override
        public void toBranch(String targetBranch) {
            rewriteFiles = rewriteFiles.toBranch(targetBranch);
        }

        public void setSnapshotId(long snapshotId) {
            rewriteFiles.validateFromSnapshot(snapshotId);
        }

        @Override
        public SnapshotUpdate<?> getSnapshotUpdate() {
            return rewriteFiles;
        }
    }

    @Override
    public CloudConfiguration getCloudConfiguration() {
        return hdfsEnvironment.getCloudConfiguration();
    }

    @Override
    public Map<String, String> getCatalogProperties() {
        return icebergCatalog.getCatalogProperties();
    }

    @Override
    public Procedure getProcedure(DatabaseTableName procedureName) {
        Procedure procedure = procedureRegistry.find(procedureName);
        if (procedure == null) {
            throw new StarRocksConnectorException("No such iceberg procedure: %s", procedureName);
        }
        return procedure;
    }

    private static class FileScanTaskSchema {
        private final String dbName;
        private final String tableName;
        private final int schemaId;
        private final int specId;

        public FileScanTaskSchema(String dbName, String tableName, int schemaId, int specId) {
            this.dbName = dbName;
            this.tableName = tableName;
            this.schemaId = schemaId;
            this.specId = specId;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }

            FileScanTaskSchema that = (FileScanTaskSchema) o;
            return schemaId == that.schemaId && specId == that.specId &&
                    Objects.equals(dbName, that.dbName) && Objects.equals(tableName, that.tableName);
        }

        @Override
        public int hashCode() {
            return Objects.hash(dbName, tableName, schemaId, specId);
        }
    }
}
