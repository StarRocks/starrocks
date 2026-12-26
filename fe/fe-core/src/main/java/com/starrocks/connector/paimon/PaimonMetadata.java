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

package com.starrocks.connector.paimon;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.PaimonTable;
import com.starrocks.catalog.PaimonView;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.common.AlreadyExistsException;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.common.profile.Timer;
import com.starrocks.common.profile.Tracers;
import com.starrocks.common.tvr.TvrDeltaStats;
import com.starrocks.common.tvr.TvrTableDelta;
import com.starrocks.common.tvr.TvrTableDeltaTrait;
import com.starrocks.common.tvr.TvrTableSnapshot;
import com.starrocks.common.tvr.TvrVersionRange;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.connector.ColumnTypeConverter;
import com.starrocks.connector.ConnectorMetadata;
import com.starrocks.connector.ConnectorMetadataRequestContext;
import com.starrocks.connector.ConnectorProperties;
import com.starrocks.connector.ConnectorTableVersion;
import com.starrocks.connector.ConnectorViewDefinition;
import com.starrocks.connector.GetRemoteFilesParams;
import com.starrocks.connector.HdfsEnvironment;
import com.starrocks.connector.PartitionInfo;
import com.starrocks.connector.PointerType;
import com.starrocks.connector.PredicateSearchKey;
import com.starrocks.connector.RemoteFileInfo;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.paimon.PaimonGlobalIndexCollectJob.CollectedIndex;
import com.starrocks.connector.paimon.PaimonGlobalIndexPlanInfo.Reason;
import com.starrocks.connector.paimon.PaimonGlobalIndexPlanInfo.Result;
import com.starrocks.connector.statistics.ConnectorMetadataSummaryStore;
import com.starrocks.connector.statistics.ConnectorNdvEstimator;
import com.starrocks.connector.statistics.IdentityPartitionCount;
import com.starrocks.connector.statistics.IdentityPartitionSummary;
import com.starrocks.connector.statistics.SummaryLineage;
import com.starrocks.connector.statistics.TableChangesSince;
import com.starrocks.credential.CloudConfiguration;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.QueryWarning;
import com.starrocks.qe.SimpleExecutor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.CreateTableStmt;
import com.starrocks.sql.ast.CreateViewStmt;
import com.starrocks.sql.ast.DropTableStmt;
import com.starrocks.sql.ast.KeyPartitionRef;
import com.starrocks.sql.ast.TruncateTablePartitionStmt;
import com.starrocks.sql.ast.TruncateTableStmt;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.ExternalScanPredicates;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsPlan;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsReportKey;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsRequest;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsSwitches;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsWork;
import com.starrocks.thrift.TPaimonOverwriteMode;
import com.starrocks.thrift.TSinkCommitInfo;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.CachingCatalog;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.DelegateCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.globalindex.DataEvolutionBatchScan;
import org.apache.paimon.globalindex.GlobalIndexResult;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.metrics.Gauge;
import org.apache.paimon.metrics.Metric;
import org.apache.paimon.operation.metrics.ScanMetrics;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.reader.RecordReaderIterator;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.stats.ColStats;
import org.apache.paimon.table.DataTable;
import org.apache.paimon.table.FallbackReadFileStoreTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.InnerTableCommit;
import org.apache.paimon.table.source.InnerTableScan;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.system.SnapshotsTable;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeChecks;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.types.DateType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.DateTimeUtils;
import org.apache.paimon.utils.PartitionPathUtils;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.SnapshotManager;
import org.apache.paimon.utils.StringUtils;
import org.apache.paimon.utils.TagManager;
import org.apache.paimon.view.View;
import org.apache.paimon.view.ViewImpl;

import java.io.FileNotFoundException;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.stream.Collectors;

import static com.starrocks.common.profile.Tracers.Module.EXTERNAL;
import static com.starrocks.connector.ConnectorTableId.CONNECTOR_ID_GENERATOR;
import static com.starrocks.sql.optimizer.Utils.getLongFromDateTime;
import static org.apache.paimon.catalog.Identifier.DEFAULT_MAIN_BRANCH;

public class PaimonMetadata implements ConnectorMetadata {
    private static final Logger LOG = LogManager.getLogger(PaimonMetadata.class);

    public static final List<String> PARTITION_NULL_VALUES = ImmutableList.of("__DEFAULT_PARTITION__", "null");
    private static final String VIEW_DIALECTS_KEY = "starrocks";
    private final Catalog paimonNativeCatalog;
    private final HdfsEnvironment hdfsEnvironment;
    private final String catalogName;
    private final Map<Identifier, Table> tables = new ConcurrentHashMap<>();
    private final Map<String, Database> databases = new ConcurrentHashMap<>();
    private final Map<SplitCacheKey, PaimonSplitsInfo> paimonSplits = new ConcurrentHashMap<>();

    private record SplitCacheKey(PredicateSearchKey filter, PaimonGlobalIndexMode mode, String tablePath,
                                 String branch, long schemaId, long schemaTimeMillis,
                                 List<String> fieldNames, long limit) {
    }

    private final ConnectorProperties properties;
    private final Map<Identifier, Map<String, Partition>> partitionInfos = new ConcurrentHashMap<>();

    public PaimonMetadata(String catalogName, HdfsEnvironment hdfsEnvironment, Catalog paimonNativeCatalog,
                          ConnectorProperties properties) {
        this.paimonNativeCatalog = paimonNativeCatalog;
        this.hdfsEnvironment = hdfsEnvironment;
        this.catalogName = catalogName;
        this.properties = properties;
    }

    @Override
    public Table.TableType getTableType() {
        return Table.TableType.PAIMON;
    }

    @Override
    public List<String> listDbNames(ConnectContext context) {
        return paimonNativeCatalog.listDatabases();
    }

    @Override
    public List<String> listTableNames(ConnectContext context, String dbName) {
        try {
            List<String> tableIdentifiers = paimonNativeCatalog.listTables(dbName);
            List<String> viewIdentifiers = paimonNativeCatalog.listViews(dbName);
            if (!viewIdentifiers.isEmpty()) {
                tableIdentifiers.addAll(viewIdentifiers);
            }
            return tableIdentifiers;
        } catch (Catalog.DatabaseNotExistException e) {
            throw new StarRocksConnectorException("Database %s not exists", dbName);
        }
    }

    @Override
    public void createDb(ConnectContext context, String dbName, Map<String, String> dbProperties)
            throws DdlException, AlreadyExistsException {
        if (dbProperties != null && !dbProperties.isEmpty()) {
            throw new DdlException("Paimon CREATE DATABASE does not support catalog or location overrides");
        }
        try {
            paimonNativeCatalog.createDatabase(dbName, false);
            invalidateDatabaseAfterDdl(dbName);
        } catch (Catalog.DatabaseAlreadyExistException e) {
            throw new AlreadyExistsException("Paimon database already exists: " + dbName);
        } catch (RuntimeException e) {
            throw new DdlException("Cannot create Paimon database " + dbName, e);
        }
    }

    @Override
    public void dropDb(ConnectContext context, String dbName, boolean isForceDrop)
            throws DdlException, MetaNotFoundException {
        try {
            // FORCE must not turn a nonempty external database into a recursive delete.
            paimonNativeCatalog.dropDatabase(dbName, false, false);
            invalidateDatabaseAfterDdl(dbName);
        } catch (Catalog.DatabaseNotExistException e) {
            throw new MetaNotFoundException("Paimon database does not exist: " + dbName, e);
        } catch (Catalog.DatabaseNotEmptyException e) {
            throw new DdlException("Cannot drop nonempty Paimon database " + dbName, e);
        } catch (RuntimeException e) {
            throw new DdlException("Cannot drop Paimon database " + dbName, e);
        }
    }

    @Override
    public boolean createTable(ConnectContext context, CreateTableStmt stmt) throws DdlException {
        Schema schema = PaimonTableSchemaConverter.toSchema(stmt);
        Identifier identifier = new Identifier(stmt.getDbName(), stmt.getTableName());
        try {
            // Handle duplicates reported by the SDK; filesystem creation races may still raise RuntimeException.
            paimonNativeCatalog.createTable(identifier, schema, false);
        } catch (Catalog.TableAlreadyExistException e) {
            if (stmt.isSetIfNotExists()) {
                return false;
            }
            throw new DdlException("Paimon table already exists: " + identifier.getFullName(), e);
        } catch (Catalog.DatabaseNotExistException e) {
            throw new DdlException("Paimon database does not exist: " + stmt.getDbName(), e);
        } catch (RuntimeException e) {
            throw new DdlException("Cannot create Paimon table " + identifier.getFullName(), e);
        }
        invalidateTableAfterDdl(identifier);
        return true;
    }

    private void invalidateDatabaseAfterDdl(String dbName) {
        databases.remove(dbName);
        Set<Identifier> cached = new HashSet<>(tables.keySet());
        cached.addAll(partitionInfos.keySet());
        // The SDK only evicts cached tables for a cascading drop. An external client may already
        // have dropped the tables, leaving positive entries even though this database is empty.
        Catalog catalog = paimonNativeCatalog;
        while (catalog instanceof DelegateCatalog delegate) {
            if (catalog instanceof CachingCatalog caching) {
                caching.tableCache().asMap().keySet().stream()
                        .filter(identifier -> identifier.getDatabaseName().equals(dbName)).forEach(cached::add);
            }
            catalog = delegate.wrapped();
        }
        cached.stream().filter(identifier -> identifier.getDatabaseName().equals(dbName))
                .forEach(this::invalidateTableAfterDdl);
        paimonSplits.keySet().removeIf(key -> key.filter().getDatabaseName().equals(dbName));
    }

    private void invalidateTableAfterDdl(Identifier identifier) {
        tables.remove(identifier);
        partitionInfos.remove(identifier);
        paimonSplits.keySet().removeIf(key -> key.filter().getDatabaseName().equals(identifier.getDatabaseName())
                && key.filter().getTableName().equals(identifier.getObjectName()));
        try {
            paimonNativeCatalog.invalidateTable(identifier);
        } catch (RuntimeException e) {
            // The durable mutation succeeded; a cache failure must not report the DDL as failed.
            LOG.warn("Cannot invalidate Paimon metadata after a successful mutation of {}.{}",
                    identifier.getDatabaseName(), identifier.getObjectName());
        }
    }

    @Override
    public void finishSink(String dbName, String tableName, List<TSinkCommitInfo> commitInfos,
                           String branch, Object extra, ConnectContext context) {
        if (!(extra instanceof PaimonSinkExtra operation)) {
            throw new StarRocksConnectorException("Paimon commit requires its frozen write context");
        }
        if (branch != null && !branch.equals(DEFAULT_MAIN_BRANCH)) {
            throw new StarRocksConnectorException("Paimon branch writes are not supported");
        }
        synchronized (operation) {
            if (operation.getPublicationState() == PaimonSinkExtra.PublicationState.COMMITTED) {
                return;
            }
            if (operation.getPublicationState() != PaimonSinkExtra.PublicationState.WRITING) {
                throw new StarRocksConnectorException("Paimon operation is not eligible for publication");
            }
            operation.validateCommitReports(commitInfos);
            PaimonCommitCodec.CollectedMessages collected = PaimonCommitCodec.collect(commitInfos, operation);
            Identifier identifier = new Identifier(dbName, tableName);
            FileStoreTable table = loadWriteTarget(identifier, operation);
            List<CommitMessage> messages = collected.validateOwnership(table);
            TPaimonOverwriteMode mode = operation.getOverwriteMode();
            if (messages.isEmpty() && (mode == TPaimonOverwriteMode.APPEND || mode == TPaimonOverwriteMode.DYNAMIC)) {
                operation.transition(PaimonSinkExtra.PublicationState.WRITING,
                        PaimonSinkExtra.PublicationState.PREPARED);
                operation.transition(PaimonSinkExtra.PublicationState.PREPARED,
                        PaimonSinkExtra.PublicationState.COMMITTED);
                return;
            }
            operation.transition(PaimonSinkExtra.PublicationState.WRITING,
                    PaimonSinkExtra.PublicationState.PREPARED);
            // Paimon's default dynamic-partition-overwrite ignores an explicit static
            // target and treats empty input as a no-op. The selected SR mode supplies
            // the exact predicate itself, including an empty FULL/STATIC overwrite.
            FileStoreTable commitTable = operation.isOverwrite()
                    ? table.copy(Map.of(CoreOptions.DYNAMIC_PARTITION_OVERWRITE.key(), "false")) : table;
            try (InnerTableCommit commit = commitTable.newCommit(operation.getCommitUser());
                    Timer ignored = Tracers.watchScope(EXTERNAL, "PaimonSinkCommit")) {
                // Configure completely before publication. A failure in this phase remains abortable.
                configureOverwrite(commit, operation, messages);
                commit.ignoreEmptyCommit(false);
                if (context != null && context.isStatementCancelled()) {
                    throw new StarRocksConnectorException("Paimon operation was cancelled before publication");
                }
                operation.transition(PaimonSinkExtra.PublicationState.PREPARED,
                        PaimonSinkExtra.PublicationState.PUBLISHING);
                commit.commit(operation.getCommitIdentifier(), messages);
            } catch (Exception e) {
                if (operation.getPublicationState() == PaimonSinkExtra.PublicationState.PREPARED) {
                    throw new StarRocksConnectorException("Cannot prepare Paimon publication "
                            + operation.getOperationId(), e);
                }
                // Commit can fail after a durable snapshot (for example during maintenance/close).
                // A matching public snapshot identity proves success; absence does not prove failure.
                if (!publicationVisible(table, operation)) {
                    operation.transition(PaimonSinkExtra.PublicationState.PUBLISHING,
                            PaimonSinkExtra.PublicationState.UNKNOWN);
                    throw new PaimonCommitUnknownException(operation.getOperationId(), e);
                }
            }
            operation.transition(PaimonSinkExtra.PublicationState.PUBLISHING,
                    PaimonSinkExtra.PublicationState.COMMITTED);
            invalidateTableAfterDdl(identifier);
        }
        notifyOthersFeTableChanged(dbName, tableName);
    }

    // A Paimon commit or DDL writes no edit log, so the journal wait of a forwarded statement does nothing for it,
    // and nothing else tells the other FEs: their catalog keeps the table and its partitions (the partition list and
    // times that materialized view freshness is judged by) until the table is next refreshed, and keeps serving a
    // dropped table. Dispatch the asynchronous refresh, which also reaches an FE of an earlier version, and make them
    // drop it before the statement returns. Never throws.
    private void notifyOthersFeTableChanged(String dbName, String tableName) {
        LOG.info("Tell the other FEs that paimon table {}.{}.{} changed", catalogName, dbName, tableName);
        GlobalStateMgr.getCurrentState().notifyOthersFeTableChanged(new TableName(catalogName, dbName, tableName),
                Config.external_table_commit_invalidate_other_fe_timeout_ms);
    }

    // Sent by the FE that changed the table. The catalog-level caches are keyed by name and dropping them does no
    // I/O; what this instance caches belongs to one query.
    @Override
    public void invalidateCachedTable(String dbName, String tableName) {
        invalidateTableAfterDdl(new Identifier(dbName, tableName));
    }

    @Override
    public void abortSink(String dbName, String tableName, List<TSinkCommitInfo> commitInfos,
                          Object extra, ConnectContext context) {
        if (!(extra instanceof PaimonSinkExtra operation)) {
            // Without the identity there is no safe ownership or publication decision.
            return;
        }
        synchronized (operation) {
            if (!operation.canAbort()) {
                return;
            }
            PaimonCommitCodec.CollectedMessages collected = PaimonCommitCodec.collect(commitInfos, operation);
            FileStoreTable table = loadWriteTarget(new Identifier(dbName, tableName), operation);
            List<CommitMessage> messages = collected.validateOwnership(table);
            if (!messages.isEmpty()) {
                try (BatchTableCommit commit = table.newCommit(operation.getCommitUser())) {
                    commit.abort(messages);
                } catch (Exception e) {
                    throw new StarRocksConnectorException("Cannot abort uncommitted Paimon operation "
                            + operation.getOperationId(), e);
                }
            }
            operation.transition(operation.getPublicationState(), PaimonSinkExtra.PublicationState.ABORTED);
        }
    }

    private FileStoreTable loadWriteTarget(Identifier identifier, PaimonSinkExtra operation) {
        try {
            paimonNativeCatalog.invalidateTable(identifier);
            org.apache.paimon.table.Table nativeTable = paimonNativeCatalog.getTable(identifier);
            if (!(nativeTable instanceof FileStoreTable fileStoreTable)) {
                throw new StarRocksConnectorException("Paimon write target is no longer a file-store table");
            }
            operation.validateTable(fileStoreTable);
            return fileStoreTable;
        } catch (Catalog.TableNotExistException e) {
            throw new StarRocksConnectorException("Paimon write target no longer exists", e);
        }
    }

    private static void configureOverwrite(InnerTableCommit commit, PaimonSinkExtra operation,
                                           List<CommitMessage> messages) {
        switch (operation.getOverwriteMode()) {
            case APPEND -> {
            }
            case FULL -> commit.withOverwrite(Collections.emptyMap());
            case STATIC -> commit.withOverwrite(operation.getStaticPartition());
            case DYNAMIC -> commit.withOverwriteStaticPartitions(messages.stream().map(CommitMessage::partition)
                    .distinct().collect(Collectors.toList()));
        }
    }

    private static boolean publicationVisible(FileStoreTable table, PaimonSinkExtra operation) {
        try {
            Optional<Snapshot> snapshot = table.snapshotManager()
                    .latestSnapshotOfUserFromFilesystem(operation.getCommitUser());
            return snapshot.isPresent() && snapshot.get().commitIdentifier() == operation.getCommitIdentifier()
                    && snapshot.get().schemaId() == operation.getSchemaId();
        } catch (RuntimeException e) {
            return false;
        }
    }

    @Override
    public void createView(ConnectContext context, CreateViewStmt stmt) {
        String dbName = stmt.getDbName();
        String viewName = stmt.getTable();
        String viewDefinition = ConnectorViewDefinition.fromCreateViewStmt(stmt).getInlineViewDef();
        RowType rowType = ColumnTypeConverter.toPaimonRowType(stmt.getColumns());
        Identifier identifier = new org.apache.paimon.catalog.Identifier(dbName, viewName);
        Map<String, String> dialects = new HashMap<>(1);
        dialects.put(VIEW_DIALECTS_KEY, viewDefinition);
        View view = new ViewImpl(identifier, rowType.getFields(), viewDefinition, dialects, stmt.getComment(), new HashMap<>());
        try {
            paimonNativeCatalog.createView(new Identifier(dbName, viewName), view, stmt.isSetIfNotExists());
        } catch (Catalog.ViewAlreadyExistException | Catalog.DatabaseNotExistException e) {
            throw new StarRocksConnectorException(
                    String.format("Paimon createView error for %s.%s", dbName, viewName), e);
        }
    }

    @Override
    public void dropTable(ConnectContext context, DropTableStmt stmt) {
        String dbName = stmt.getDbName();
        String tableName = stmt.getTableName();
        Table paimonTable = getTable(context, stmt.getDbName(), stmt.getTableName());
        if (paimonTable == null) {
            if (!stmt.isSetIfExists()) {
                throw new StarRocksConnectorException("Paimon table %s.%s does not exist", dbName, tableName);
            }
            return;
        }
        Identifier identifier = new Identifier(dbName, tableName);
        try {
            if (paimonTable.isPaimonView()) {
                paimonNativeCatalog.dropView(identifier, stmt.isSetIfExists());
            } else {
                paimonNativeCatalog.dropTable(identifier, stmt.isSetIfExists());
            }
        } catch (Exception e) {
            throw new StarRocksConnectorException(
                    String.format("Paimon dropTable error for %s.%s", dbName, tableName), e);
        }
        invalidateTableAfterDdl(identifier);
        notifyOthersFeTableChanged(dbName, tableName);
    }

    private void updateAllPartitionInfos(String databaseName, String tableName) {
        Identifier identifier = new Identifier(databaseName, tableName);
        org.apache.paimon.table.Table paimonTable;
        RowType dataTableRowType;
        if (!this.partitionInfos.containsKey(identifier)) {
            this.partitionInfos.put(identifier, new ConcurrentHashMap<>());
        }
        try {
            paimonTable = this.paimonNativeCatalog.getTable(identifier);
            dataTableRowType = paimonTable.rowType();
        } catch (Catalog.TableNotExistException e) {
            throw new StarRocksConnectorException(String.format("Paimon table %s.%s does not exist.", databaseName, tableName));
        }
        List<String> partitionColumnNames = paimonTable.partitionKeys();
        if (partitionColumnNames.isEmpty()) {
            return;
        }

        List<DataType> partitionColumnTypes = new ArrayList<>();
        for (String partitionColumnName : partitionColumnNames) {
            partitionColumnTypes.add(dataTableRowType.getTypeAt(dataTableRowType.getFieldIndex(partitionColumnName)));
        }

        try {
            List<org.apache.paimon.partition.Partition> partitions = paimonNativeCatalog.listPartitions(identifier);
            Set<String> currentPartitionNames = new HashSet<>();
            boolean partitionLegacyName = getPartitionLegacyName(paimonTable);
            for (org.apache.paimon.partition.Partition partition : partitions) {
                String partitionPath = PartitionPathUtils.generatePartitionPath(partition.spec(), dataTableRowType,
                        /* onlyValue */ false);
                String[] partitionValues =
                        Arrays.stream(partitionPath.split("/")).map(part -> part.split("=")[1]).toArray(String[]::new);
                Partition srPartition =
                        getPartition(partition, partitionColumnNames, partitionColumnTypes, partitionValues, partitionLegacyName);
                currentPartitionNames.add(srPartition.getPartitionName());
                this.partitionInfos.get(identifier).put(srPartition.getPartitionName(), srPartition);
            }
            this.partitionInfos.get(identifier).keySet().retainAll(currentPartitionNames);
        } catch (Catalog.TableNotExistException e) {
            LOG.error("Failed to update partition info of paimon table {}.{}.", databaseName, tableName, e);
        }
    }

    private boolean getPartitionLegacyName(org.apache.paimon.table.Table paimonTable) {
        String partitionLegacyName = paimonTable.options().get(CoreOptions.PARTITION_GENERATE_LEGACY_NAME.key());
        //If the user does not explicitly set this option, the result is null,but its default value is true.
        return StringUtils.isEmpty(partitionLegacyName) || Boolean.parseBoolean(partitionLegacyName);
    }

    private Partition getPartition(org.apache.paimon.partition.Partition partition,
                                   List<String> partitionColumnNames,
                                   List<DataType> partitionColumnTypes,
                                   String[] partitionValues,
                                   boolean partitionLegacyName) {
        if (partitionValues.length != partitionColumnNames.size()) {
            String errorMsg = String.format("The length of partitionValues %s is not equal to " +
                    "the partitionColumnNames %s.", partitionValues.length, partitionColumnNames.size());
            throw new IllegalArgumentException(errorMsg);
        }

        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < partitionValues.length; i++) {
            String column = partitionColumnNames.get(i);
            String value = partitionValues[i].trim();
            if (partitionColumnTypes.get(i) instanceof DateType && partitionLegacyName
                    && !PARTITION_NULL_VALUES.contains(value)) {
                value = DateTimeUtils.formatDate(Integer.parseInt(value));
            }
            sb.append(column).append("=").append(value);
            sb.append("/");
        }
        sb.deleteCharAt(sb.length() - 1);
        String partitionName = sb.toString();
        Timestamp lastUpdateTime = Timestamp.fromEpochMillis(partition.lastFileCreationTime());
        return new Partition(partitionName, convertToSystemDefaultTime(lastUpdateTime),
                partition.recordCount(), partition.fileSizeInBytes(), partition.fileCount());
    }

    private Long convertToSystemDefaultTime(Timestamp lastUpdateTime) {
        LocalDateTime localDateTime = lastUpdateTime.toLocalDateTime();
        ZoneId zoneId = ZoneId.systemDefault();
        ZonedDateTime zonedDateTime = localDateTime.atZone(zoneId);
        return zonedDateTime.toInstant().toEpochMilli();
    }

    @Override
    public List<String> listPartitionNames(String databaseName, String tableName,
                                           ConnectorMetadataRequestContext requestContext) {
        Identifier identifier = new Identifier(databaseName, tableName);
        updateAllPartitionInfos(databaseName, tableName);
        if (this.partitionInfos.get(identifier) == null) {
            return Lists.newArrayList();
        }
        return new ArrayList<>(this.partitionInfos.get(identifier).keySet());
    }

    @Override
    public Database getDb(ConnectContext context, String dbName) {
        if (databases.containsKey(dbName)) {
            return databases.get(dbName);
        }
        try {
            // get database from paimon catalog to see if the database exists
            paimonNativeCatalog.getDatabase(dbName);
            Database db = new Database(CONNECTOR_ID_GENERATOR.getNextId().asLong(), dbName);
            databases.put(dbName, db);
            return db;
        } catch (Catalog.DatabaseNotExistException e) {
            LOG.error("Paimon database {}.{} does not exist.", catalogName, dbName);
            return null;
        }
    }

    @Override
    public Table getTable(ConnectContext context, String dbName, String tblName) {
        Identifier identifier = new Identifier(dbName, tblName);
        if (tables.containsKey(identifier)) {
            return tables.get(identifier);
        }
        org.apache.paimon.table.Table paimonNativeTable;
        try {
            paimonNativeTable = this.paimonNativeCatalog.getTable(identifier);
        } catch (Catalog.TableNotExistException e) {
            LOG.error("Paimon table {}.{} does not exist.", dbName, tblName, e);
            // Once a native system table is claimed, a missing table must not resolve to a view.
            return PaimonUtils.systemTableBaseName(dbName, tblName) == null ? getView(dbName, tblName) : null;
        }
        List<DataField> fields = paimonNativeTable.rowType().getFields();
        List<Column> fullSchema = ColumnTypeConverter.fromPaimonSchemas(fields);
        String comment = "";
        if (paimonNativeTable.comment().isPresent()) {
            comment = paimonNativeTable.comment().get();
        }
        PaimonTable table = new PaimonTable(this.catalogName, dbName, tblName, fullSchema, paimonNativeTable);
        table.setComment(comment);
        tables.put(identifier, table);
        return table;
    }

    public Table getView(String dbName, String viewName) {
        Identifier identifier = new Identifier(dbName, viewName);
        if (tables.containsKey(identifier)) {
            return tables.get(identifier);
        }
        org.apache.paimon.view.View paimonNativeView;
        try {
            paimonNativeView = paimonNativeCatalog.getView(new Identifier(dbName, viewName));
        } catch (Catalog.ViewNotExistException e) {
            LOG.error("Paimon view {}.{} does not exist.", dbName, viewName, e);
            return null;
        }
        PaimonView view = getPaimonView(this.catalogName, dbName, viewName, paimonNativeView);
        tables.put(identifier, view);
        return view;
    }

    private PaimonView getPaimonView(String catalogName, String dbName, String viewName, View paimonNativeView) {
        List<DataField> fields = paimonNativeView.rowType().getFields();
        List<Column> fullSchema = ColumnTypeConverter.fromPaimonSchemas(fields);
        String comment = "";
        Optional<String> commentOptional = paimonNativeView.comment();
        if (commentOptional.isPresent()) {
            comment = commentOptional.get();
        }
        String query;
        if (paimonNativeView.dialects().containsKey(VIEW_DIALECTS_KEY)) {
            query = paimonNativeView.dialects().get(VIEW_DIALECTS_KEY);
        } else {
            query = paimonNativeView.query();
        }
        PaimonView view = new PaimonView(CONNECTOR_ID_GENERATOR.getNextId().asLong(),
                catalogName, dbName, viewName, fullSchema, query);
        view.setComment(comment);
        return view;
    }

    @Override
    public TvrVersionRange getTableVersionRange(String dbName, Table table,
                                                Optional<ConnectorTableVersion> startVersion,
                                                Optional<ConnectorTableVersion> endVersion) {
        PaimonTable paimonTable = (PaimonTable) table;
        String branch = endVersion.map(PaimonMetadata::getRequestedBranch).orElse(DEFAULT_MAIN_BRANCH);
        String startBranch = startVersion.map(PaimonMetadata::getRequestedBranch).orElse(branch);
        if (!branch.equals(startBranch)) {
            throw new StarRocksConnectorException("Paimon version range cannot span different branches");
        }
        Optional<Long> start = startVersion.map(v -> getSnapshotIdFromVersion(paimonTable.getNativeTable(), v));
        Optional<Long> end = endVersion.map(v -> getSnapshotIdFromVersion(paimonTable.getNativeTable(), v));
        if (start.isEmpty() && end.isEmpty()) {
            long snapshotId = -1L;
            try {
                Optional<Snapshot> latestSnapshot = paimonTable.getNativeTable().latestSnapshot();
                if (latestSnapshot.isPresent()) {
                    snapshotId = latestSnapshot.get().id();
                }
            } catch (Exception e) {
                // System table does not have snapshotId, ignore it.
                LOG.warn("Cannot get snapshot because {}", e.getMessage());
            }
            return TvrTableSnapshot.of(Optional.of(snapshotId));
        } else {
            TvrVersionRange range = TvrTableDelta.of(start, end);
            return DEFAULT_MAIN_BRANCH.equals(branch) ? range : new PaimonVersionRange(range, branch);
        }
    }

    // Snapshots read on the planning thread at most: a longer history since ANALYZE is not told.
    static final int MAX_SNAPSHOTS_SINCE_ANALYZE = 100;

    // From the latest snapshot of the main branch back to the one before it, the snapshots committed after ANALYZE
    // wrote its statistics. Only an append-only table without deletion vectors tells its writes apart: there an APPEND
    // commit adds its delta records and nothing else, while ANALYZE commits and its compactions leave the rows
    // unchanged. In a primary-key table an APPEND commit may update rows it does not add and a compaction may drop
    // expired records, and deletion vectors delete rows in APPEND commits and apply them in compactions; those, an
    // OVERWRITE, a read of another snapshot or branch, a snapshot no longer kept before reaching that time, or a
    // history longer than MAX_SNAPSHOTS_SINCE_ANALYZE cannot be told.
    @Override
    public TableChangesSince getChangesSinceAnalyze(Table table, TvrVersionRange version, long analyzedAtMillis) {
        // a plain read of the table resolves to its latest snapshot (getTableVersionRange); a version or branch the
        // query names comes as another range
        if (!(table instanceof PaimonTable paimonTable) || !(version instanceof TvrTableSnapshot)
                || version.isEmpty() || !version.end().isPresent() || version.end().get() < 0) {
            return TableChangesSince.UNKNOWN;
        }
        try {
            org.apache.paimon.table.Table nativeTable = paimonTable.getNativeTable();
            if (!(nativeTable instanceof DataTable dataTable)) {
                return TableChangesSince.UNKNOWN;
            }
            boolean appendOnly = nativeTable.primaryKeys().isEmpty()
                    && !CoreOptions.fromMap(nativeTable.options()).deletionVectorsEnabled();
            SnapshotManager snapshotManager = dataTable.snapshotManager();
            long appended = 0;
            long id = version.end().get();
            for (int read = 0; ; read++) {
                Snapshot snapshot;
                try {
                    snapshot = read < MAX_SNAPSHOTS_SINCE_ANALYZE ? snapshotManager.tryGetSnapshot(id) : null;
                } catch (FileNotFoundException e) {
                    snapshot = null;
                }
                if (snapshot == null) {
                    // the history ran out (or is too long to read) before reaching ANALYZE
                    return TableChangesSince.UNKNOWN;
                }
                if (snapshot.timeMillis() <= analyzedAtMillis) {
                    return TableChangesSince.appended(appended);
                }
                Snapshot.CommitKind kind = snapshot.commitKind();
                if (kind == Snapshot.CommitKind.APPEND) {
                    if (!appendOnly || snapshot.deltaRecordCount() <= 0) {
                        return TableChangesSince.UNKNOWN;
                    }
                    appended += snapshot.deltaRecordCount();
                } else if (!(kind == Snapshot.CommitKind.COMPACT && appendOnly)
                        && kind != Snapshot.CommitKind.ANALYZE) {
                    return TableChangesSince.UNKNOWN;
                }
                id--;
            }
        } catch (Exception e) {
            LOG.debug("Failed to read the changes of {} since ANALYZE", table.getName(), e);
            return TableChangesSince.UNKNOWN;
        }
    }

    private static String getRequestedBranch(ConnectorTableVersion version) {
        ConstantOperator value = version.getConstantOperator();
        if (version.getPointerType() == PointerType.VERSION && value.getType().isStringType()) {
            String reference = value.getVarchar().toLowerCase(java.util.Locale.ROOT);
            if (reference.startsWith("branch:")) {
                return reference.substring("branch:".length());
            }
        }
        return DEFAULT_MAIN_BRANCH;
    }

    public long getSnapshotIdFromVersion(org.apache.paimon.table.Table table, ConnectorTableVersion version) {
        switch (version.getPointerType()) {
            case TEMPORAL: //specify timestamp
                return getSnapshotIdFromTemporalVersion(table, version.getConstantOperator());
            case VERSION: //specify snapshotId、branch、tag
                return getTargetSnapshotIdFromVersion(table, version.getConstantOperator());
            case UNKNOWN:
            default:
                throw new StarRocksConnectorException("Unknown version type %s", version.getPointerType());
        }
    }

    private long getSnapshotIdFromTemporalVersion(org.apache.paimon.table.Table table, ConstantOperator version) {
        long snapshotId = -1L;
        try {
            if (version.getType() != com.starrocks.type.DateType.DATETIME &&
                    version.getType() != com.starrocks.type.DateType.DATE &&
                    version.getType() != com.starrocks.type.VarcharType.VARCHAR) {
                throw new StarRocksConnectorException("Unsupported type for table temporal version: %s." +
                        " You should use timestamp type", version);
            }
            Optional<ConstantOperator> timestampVersion = version.castTo(com.starrocks.type.DateType.DATETIME);
            if (timestampVersion.isEmpty()) {
                throw new StarRocksConnectorException("Unsupported type for table temporal version: %s." +
                        " You should use timestamp type", version);
            }
            LocalDateTime time = timestampVersion.get().getDatetime();
            long epochMillis = Duration.ofSeconds(time.atZone(TimeUtils.getTimeZone().toZoneId()).toEpochSecond()).toMillis();
            SnapshotManager snapshotManager = ((DataTable) table).snapshotManager();
            Snapshot snapshot = snapshotManager.earlierOrEqualTimeMills(epochMillis);
            if (snapshot != null) {
                snapshotId = snapshot.id();
            } else {
                throw new StarRocksConnectorException("No version history table %s at or before %s",
                        table.fullName(), time);
            }
        } catch (Exception e) {
            throw new StarRocksConnectorException("Invalid temporal version [%s]", version, e);
        }
        return snapshotId;
    }

    private long getTargetSnapshotIdFromVersion(org.apache.paimon.table.Table table, ConstantOperator version) {
        long snapshotId = -1L;
        //specify snapshotId
        if (version.getType() == com.starrocks.type.IntegerType.TINYINT ||
                version.getType() == com.starrocks.type.IntegerType.SMALLINT ||
                version.getType() == com.starrocks.type.IntegerType.INT ||
                version.getType() == com.starrocks.type.IntegerType.BIGINT) {
            snapshotId = version.castTo(com.starrocks.type.IntegerType.BIGINT).get().getBigint();
            if (!((DataTable) table).snapshotManager().snapshotExists(snapshotId)) {
                throw new StarRocksConnectorException("%s does not include snapshot: %s",
                        table.fullName(), snapshotId);
            }
            //specify branch、tag
        } else if (version.getType() == com.starrocks.type.VarcharType.VARCHAR) {
            String refName = version.getVarchar().toLowerCase(java.util.Locale.ROOT);
            String[] refNameParts = refName.split(":");
            org.apache.paimon.table.Table paimonTable;
            if (refNameParts.length == 2 &&
                    (refNameParts[0].equals("branch") || refNameParts[0].equals("tag"))) {
                if (refNameParts[0].equals("branch")) {
                    //if branch, format like branch:b_1, return the latest snapshot of the branch
                    String[] tableFullName = table.fullName().split("\\.");
                    Identifier identifier = new Identifier(tableFullName[0], tableFullName[1], refNameParts[1]);
                    try {
                        paimonTable = paimonNativeCatalog.getTable(identifier);
                    } catch (Catalog.TableNotExistException e) {
                        throw new StarRocksConnectorException("%s does not include branch: %s",
                                table.fullName(), refNameParts[1]);
                    }
                    snapshotId = paimonTable.latestSnapshot().isPresent() ? paimonTable.latestSnapshot().get().id() : -1L;
                } else {
                    //if tag, format like tag:t_1, return the snapshot that the tag referenced
                    TagManager tagManager =  ((DataTable) table).tagManager();
                    if (!tagManager.tagExists(refNameParts[1])) {
                        throw new StarRocksConnectorException("%s does not include tag: %s",
                                table.fullName(), refNameParts[1]);
                    }
                    snapshotId = tagManager.tagObjects().stream()
                            .filter(p -> p.getValue().equals(refNameParts[1]))
                            .map(p -> p.getKey().id())
                            .findFirst()
                            .get();
                }
            } else {
                throw new StarRocksConnectorException("Please input correct format like branch:branch_name or tag:tag_name");
            }
        } else {
            throw new StarRocksConnectorException("Unsupported type for table version: " + version);
        }

        return snapshotId;
    }

    @Override
    public boolean tableExists(ConnectContext context, String dbName, String tableName) {
        try {
            paimonNativeCatalog.getTable(Identifier.create(dbName, tableName));
            return true;
        } catch (Catalog.TableNotExistException e) {
            return false;
        }
    }

    @Override
    public TvrTableSnapshot getCurrentTvrSnapshot(String dbName, Table table) {
        PaimonTable paimonTable = (PaimonTable) table;
        Optional<Long> snapshotId = paimonTable.getNativeTable().latestSnapshot().map(snapshot -> snapshot.id());
        return TvrTableSnapshot.of(snapshotId);
    }

    @Override
    public List<TvrTableDeltaTrait> listTableDeltaTraits(String dbName, Table table,
                                                         TvrTableSnapshot fromSnapshotExclusive,
                                                         TvrTableSnapshot toSnapshotInclusive) {
        if (fromSnapshotExclusive.equals(toSnapshotInclusive)) {
            return Collections.emptyList();
        }
        // fromSnapshotExclusive can be empty, but toSnapshotInclusive must have a valid snapshot ID
        final long fromSnapshotIdExclusive = fromSnapshotExclusive.getSnapshotId();
        final long toSnapshotIdInclusive =
                toSnapshotInclusive.end().orElseThrow(() -> new StarRocksConnectorException(
                        "toSnapshotInclusive must have a valid snapshot ID"));
        final PaimonTable paimonTable = (PaimonTable) table;
        final org.apache.paimon.table.Table paimonNativeTable = paimonTable.getNativeTable();
        if (paimonNativeTable instanceof org.apache.paimon.table.DataTable) {
            org.apache.paimon.table.DataTable paimonDataTable = (org.apache.paimon.table.DataTable) paimonNativeTable;
            SnapshotManager snapshotManager = new SnapshotManager(paimonNativeTable.fileIO(),
                    paimonDataTable.location(), null, null, null);
            // the result is ensured to sort by snapshot id
            Iterator<Snapshot> iterator = snapshotManager.snapshotsWithinRange(
                    Optional.of(toSnapshotIdInclusive),
                    Optional.of(fromSnapshotIdExclusive)
            );
            List<TvrTableDeltaTrait> result = new ArrayList<>();
            Snapshot lastSnapshot = null;
            while (iterator.hasNext()) {
                Snapshot currentSnapshot = iterator.next();
                if (lastSnapshot != null) {
                    long lastRecordCount = lastSnapshot.totalRecordCount();
                    long currentRecordCount = currentSnapshot.totalRecordCount();
                    long deltaRecordCount = currentRecordCount - lastRecordCount;
                    TvrTableDelta delta = TvrTableDelta.of(lastSnapshot.id(), currentSnapshot.id());
                    TvrDeltaStats stats = TvrDeltaStats.of(deltaRecordCount, 0L);
                    if (currentSnapshot.commitKind() == Snapshot.CommitKind.APPEND) {
                        result.add(TvrTableDeltaTrait.ofMonotonic(delta, stats));
                    } else {
                        result.add(TvrTableDeltaTrait.ofRetractable(delta, stats));
                    }
                } else {
                    // if start snapshot is min, add it into result
                    if (fromSnapshotExclusive.isEmpty()) {
                        long currentRecordCount = currentSnapshot.totalRecordCount();
                        TvrTableDelta delta = TvrTableDelta.of(fromSnapshotIdExclusive, currentSnapshot.id());
                        TvrDeltaStats stats = TvrDeltaStats.of(currentRecordCount, 0L);
                        if (currentSnapshot.commitKind() == Snapshot.CommitKind.APPEND) {
                            result.add(TvrTableDeltaTrait.ofMonotonic(delta, stats));
                        } else {
                            result.add(TvrTableDeltaTrait.ofRetractable(delta, stats));
                        }
                    } else {
                        // ensure this snapshot id is equal to from
                        if (currentSnapshot.id() != fromSnapshotIdExclusive) {
                            throw new SemanticException(String.format("Expect from snapshot id:%s, but got:%s",
                                    fromSnapshotIdExclusive, currentSnapshot.id()));
                        }
                    }
                }
                lastSnapshot = currentSnapshot;
            }
            return result;
        } else {
            throw new SemanticException("Incremental read unsupported table type: " + paimonNativeTable.getClass());
        }
    }

    /**
     * If tvrVersionRange is present, build an incremental scan from start snapshot to end snapshot.
     * @param nativeTable paimon native table
     * @param tvrVersionRange input tvrVersionRange
     * @return a native paimon table with
     */
    private org.apache.paimon.table.Table getNativeTable(org.apache.paimon.table.Table nativeTable,
                                                         TvrVersionRange tvrVersionRange,
                                                         String databaseName, String tableName) {
        String branch = PaimonVersionRange.branchOf(tvrVersionRange);
        if (!DEFAULT_MAIN_BRANCH.equals(branch) && !branch.equals(CoreOptions.branch(nativeTable.options()))) {
            try {
                nativeTable = paimonNativeCatalog.getTable(new Identifier(databaseName, tableName, branch));
            } catch (Catalog.TableNotExistException e) {
                throw new StarRocksConnectorException("%s does not include branch: %s", tableName, branch);
            }
        }
        Map<String, String> dynamicOptions = new HashMap<>();
        if (tvrVersionRange != null && tvrVersionRange.start().isPresent()
                && tvrVersionRange.end().isPresent()) {
            // Build dynamic options for incremental-between
            long startSnapshotId = tvrVersionRange.start().get();
            long endSnapshotId = tvrVersionRange.end().get();
            dynamicOptions.put("incremental-between", startSnapshotId + "," + endSnapshotId);
            dynamicOptions.put("incremental-between-scan-mode", "auto");
        }
        return nativeTable.copy(dynamicOptions);
    }

    @Override
    public List<RemoteFileInfo> getRemoteFiles(Table table, GetRemoteFilesParams params) {
        return planRemoteFiles(table, params, params instanceof PaimonScanRangeParams);
    }

    // The native table of the branch read (a system table as it is).
    private org.apache.paimon.table.Table branchTable(PaimonTable paimonTable, String branch) {
        if (new Identifier(paimonTable.getCatalogDBName(), paimonTable.getCatalogTableName()).isSystemTable()) {
            return paimonTable.getNativeTable();
        }
        try {
            return paimonNativeCatalog.getTable(new Identifier(paimonTable.getCatalogDBName(),
                    paimonTable.getCatalogTableName(), branch));
        } catch (Catalog.TableNotExistException e) {
            throw new StarRocksConnectorException("%s does not include branch: %s",
                    paimonTable.getCatalogTableName(), branch);
        }
    }

    private List<RemoteFileInfo> planRemoteFiles(Table table, GetRemoteFilesParams params, boolean forScan) {
        RemoteFileInfo remoteFileInfo = new RemoteFileInfo();
        PaimonTable paimonTable = (PaimonTable) table;
        TvrVersionRange tvrVersionRange = params.getTableVersionRange();
        String currentBranch = PaimonVersionRange.branchOf(tvrVersionRange);
        org.apache.paimon.table.Table resolvedTable = branchTable(paimonTable, currentBranch);
        long snapshotId = tvrVersionRange.end().isPresent() ? tvrVersionRange.end().get() : -1L;

        org.apache.paimon.table.Table versionedPaimonTable = getNativeTable(resolvedTable,
                tvrVersionRange, paimonTable.getCatalogDBName(), paimonTable.getCatalogTableName());
        Map<String, String> options = new HashMap<>();
        if (snapshotId >= 0) {
            options.put(CoreOptions.SCAN_SNAPSHOT_ID.key(), String.valueOf(snapshotId));
        }
        if (versionedPaimonTable instanceof FileStoreTable
                && !versionedPaimonTable.options().containsKey(CoreOptions.SCALAR_INDEX_SEARCH_MODE.key())
                && !versionedPaimonTable.options().containsKey(CoreOptions.GLOBAL_INDEX_SEARCH_MODE.key())) {
            // Paimon's FAST default only searches indexed row IDs. FULL also scans row IDs not
            // covered by an index, preserving SQL correctness while an index is being refreshed.
            options.put(CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(),
                    CoreOptions.GlobalIndexSearchMode.FULL.toString());
        }

        ConnectContext caller = ConnectContext.get();
        PaimonGlobalIndexMode mode = caller == null ? PaimonGlobalIndexMode.LOCAL
                : caller.getSessionVariable().getPaimonGlobalIndexMode();
        boolean usesDistributedIndex = mode == PaimonGlobalIndexMode.AUTO || mode == PaimonGlobalIndexMode.DISTRIBUTED;
        Tracers.record(EXTERNAL, "PaimonGlobalIndex.Mode", mode.modeName());
        boolean indexEnabled = versionedPaimonTable instanceof FileStoreTable fileStore
                && fileStore.coreOptions().globalIndexEnabled();
        if (mode != PaimonGlobalIndexMode.LOCAL) {
            // OFF, AUTO and DISTRIBUTED disable automatic SDK index evaluation, including in probes.
            // AUTO and DISTRIBUTED can still provide an explicit bitmap evaluated by the BE.
            options.put("global-index.enabled", "false");
        }
        // Pin data without rewinding the resolved read schema after a schema-only change.
        org.apache.paimon.table.Table paimonNativeTable = versionedPaimonTable instanceof FileStoreTable fileStoreTable
                ? fileStoreTable.copyWithoutTimeTravel(options) : versionedPaimonTable.copy(options);

        boolean evaluateIndex = usesDistributedIndex && forScan && indexEnabled && DEFAULT_MAIN_BRANCH.equals(currentBranch)
                && tvrVersionRange.start().isEmpty();
        boolean annOnly = forScan && params instanceof PaimonScanRangeParams scan
                && scan.getVectorSearchQuery() != null && caller != null
                && caller.getSessionVariable().isPaimonAnnIndexedOnly();
        if (annOnly && !evaluateIndex) {
            throw new StarRocksConnectorException("paimon_ann_indexed_only requires an enabled distributed ANN " +
                    "scan on the main branch at a single snapshot");
        }
        PaimonSplitsInfo splitsInfo;
        if (evaluateIndex) {
            // Scans that can attempt distributed indexing must plan their own splits.
            // Reusing optimizer/statistics probe splits here would skip index evaluation.
            splitsInfo = planSplits(paimonTable, paimonNativeTable, params, mode, true, snapshotId, caller);
        } else {
            PredicateSearchKey filter = PredicateSearchKey.of(paimonTable.getCatalogDBName(),
                    paimonTable.getCatalogTableName(), params.copy());
            FileStoreTable fileStore = paimonNativeTable instanceof FileStoreTable
                    ? (FileStoreTable) paimonNativeTable : null;
            // Snapshot ids alone do not identify a branch or its read schema. Keep the full
            // version range, including incremental bounds, in the split-cache identity.
            SplitCacheKey splitKey = new SplitCacheKey(filter, mode,
                    fileStore == null ? paimonNativeTable.fullName() : fileStore.location().toString(), currentBranch,
                    fileStore == null ? -1 : fileStore.schema().id(),
                    fileStore == null ? -1 : fileStore.schema().timeMillis(),
                    List.copyOf(params.getFieldNames()), params.getLimit());
            splitsInfo = paimonSplits.computeIfAbsent(splitKey, unused ->
                    planSplits(paimonTable, paimonNativeTable, params, mode, false, snapshotId, caller));
            if (forScan && fileStore != null) {
                splitsInfo = splitsInfo.withGlobalIndexPlanInfo(planWithoutDistributedIndex(mode, indexEnabled));
            }
        }
        remoteFileInfo.setFiles(ImmutableList.of(PaimonRemoteFileDesc.createPaimonRemoteFileDesc(splitsInfo)));

        return Lists.newArrayList(remoteFileInfo);
    }

    private static PaimonGlobalIndexPlanInfo planWithoutDistributedIndex(PaimonGlobalIndexMode mode, boolean indexEnabled) {
        if (mode == PaimonGlobalIndexMode.OFF) {
            return new PaimonGlobalIndexPlanInfo(mode, Result.DISABLED, null, null);
        }
        if (!indexEnabled) {
            return new PaimonGlobalIndexPlanInfo(mode, Result.SKIPPED, Reason.TABLE_INDEX_DISABLED, null);
        }
        if (mode == PaimonGlobalIndexMode.LOCAL) {
            return new PaimonGlobalIndexPlanInfo(mode, Result.SDK_MANAGED, null, null);
        }
        return new PaimonGlobalIndexPlanInfo(mode, Result.SKIPPED, Reason.UNSUPPORTED_SCAN_SCOPE, null);
    }

    private PaimonSplitsInfo planSplits(PaimonTable paimonTable, org.apache.paimon.table.Table paimonNativeTable,
                                       GetRemoteFilesParams params, PaimonGlobalIndexMode mode, boolean evaluateIndex,
                                       long snapshotId, ConnectContext caller) {
        ReadBuilder readBuilder = paimonNativeTable.newReadBuilder();
        List<String> nativeFieldNames = paimonNativeTable.rowType().getFieldNames();
        int[] projected = params.getFieldNames().stream().mapToInt(nativeFieldNames::indexOf).toArray();
        List<ScalarOperator> conjuncts = Utils.extractConjuncts(params.getPredicate());
        PaimonPredicateConverter converter = new PaimonPredicateConverter(paimonNativeTable.rowType());
        List<Predicate> predicates = extractPredicates(converter, conjuncts);
        // withLimit stops at the first splits that pass the pushed filter, so it is only safe when every
        // partition conjunct was converted: one left to the BE (e.g. LIKE 'a_c%') would let Paimon pick
        // splits the BE then filters out entirely, while splits that match are never scanned.
        boolean hasVectorSearchQuery = evaluateIndex && params instanceof PaimonScanRangeParams scanParams
                && scanParams.getVectorSearchQuery() != null;
        boolean pruneManifestsByLimit = !hasVectorSearchQuery && params.getLimit() != -1 && params.getLimit() < Integer.MAX_VALUE
                && onlyHasPartitionPredicate(paimonTable, params.getPredicate())
                && predicates.size() == conjuncts.size();
        // Pruning only: the column preimages of function predicates, and the partition expressions the converter
        // drops, folded per split partition below. The original predicate is still evaluated on the rows.
        predicates.addAll(extractPredicates(converter, PaimonPartitionPredicates.preimages(paimonNativeTable, conjuncts)));
        List<ScalarOperator> partitionResidual = PaimonPartitionPredicates.partitionResidual(paimonNativeTable,
                conjuncts, conjunct -> converter.convert(conjunct) != null);
        readBuilder = readBuilder.withFilter(predicates).withProjection(projected);

        if (pruneManifestsByLimit) {
            readBuilder = readBuilder.withLimit((int) params.getLimit());
        }
        PaimonMetricRegistry paimonMetricRegistry = new PaimonMetricRegistry();
        List<Split> splits = null;
        RuntimeException indexFailure = null;
        CollectedIndex collectedIndex = null;
        PaimonIndexCoverage coverage = null;
        boolean annOnly = hasVectorSearchQuery && caller.getSessionVariable().isPaimonAnnIndexedOnly();
        if (evaluateIndex && paimonNativeTable instanceof FileStoreTable fileStore) {
            SimpleExecutor.checkInternalQueryState(caller);
            try {
                var scan = (PaimonScanRangeParams) params;
                var policy = annOnly ? PaimonGlobalIndexPlanner.ScanPolicy.ANN_ONLY
                        : mode == PaimonGlobalIndexMode.AUTO ? PaimonGlobalIndexPlanner.ScanPolicy.AUTO
                        : PaimonGlobalIndexPlanner.ScanPolicy.COMPLETE;
                var job = new PaimonGlobalIndexCollectJob(paimonTable, PaimonGlobalIndexRequest.resultBudget());
                try (Timer ignored = Tracers.watchScope(EXTERNAL, "PaimonGlobalIndex.Evaluate")) {
                    var plan = PaimonGlobalIndexPlanner.plan(fileStore, snapshotId, scan.getVectorSearchQuery(),
                            scan.getPredicate(), scan.getColumnNames(), () -> job.prepare(caller), policy);
                    if (annOnly && (plan == null || (plan.metadata() != null && !plan.metadata().request().isAnn()))) {
                        throw new StarRocksConnectorException("paimon_ann_indexed_only requires an ANN scan plan");
                    }
                    if (plan != null) {
                        coverage = plan.coverage();
                        if (plan.metadata() != null) {
                            collectedIndex = job.collect(plan.metadata());
                            if (annOnly && !collectedIndex.ann()) {
                                throw new StarRocksConnectorException("paimon_ann_indexed_only requires ANN candidates");
                            }
                        } else if (!coverage.useOrdinaryScan()) {
                            // Proven empty snapshot, or an indexed-only scan with no searchable segments.
                            splits = List.of();
                        }
                    }
                }
                if (collectedIndex != null) {
                    SimpleExecutor.checkInternalQueryState(caller);
                    splits = coverage != null && coverage.hybrid()
                            ? planHybridSplits(readBuilder, paimonMetricRegistry, coverage, collectedIndex.result(), caller)
                            : planDataSplits(readBuilder, paimonMetricRegistry, collectedIndex.result());
                    if (annOnly && splits.stream().anyMatch(split -> !(split instanceof IndexedSplit))) {
                        throw new StarRocksConnectorException("Paimon ANN row restriction was not applied");
                    }
                } else if (coverage == null) {
                    Tracers.record(EXTERNAL, "PaimonGlobalIndex.Result",
                            hasVectorSearchQuery ? "no eligible ANN snapshot" : "no supported indexed scalar predicate");
                }
            } catch (RuntimeException e) {
                if (mode != PaimonGlobalIndexMode.AUTO || annOnly) {
                    throw e;
                }
                if (caller.isStatementCancelled() || SimpleExecutor.remainingQueryTimeoutS(caller) <= 0) {
                    throw new StarRocksConnectorException("Paimon index evaluation cancelled or timed out", e);
                }
                splits = null;
                indexFailure = e;
                Tracers.record(EXTERNAL, "PaimonGlobalIndex.Fallback", String.valueOf(e.getMessage()));
                LOG.debug("Paimon Global Index unavailable for {}.{}", paimonTable.getCatalogDBName(),
                        paimonTable.getCatalogTableName(), e);
            }
        }
        boolean applied = splits != null;
        if (applied) {
            Tracers.record(EXTERNAL, "PaimonGlobalIndex.Result", collectedIndex == null ? "empty" : "applied");
            if (collectedIndex != null && collectedIndex.ann()) {
                Tracers.record(EXTERNAL, "PaimonGlobalIndex.ANN", "applied");
            }
        } else {
            if (annOnly) {
                throw new StarRocksConnectorException("paimon_ann_indexed_only cannot use an ordinary scan");
            }
            if (indexFailure != null) {
                paimonMetricRegistry = new PaimonMetricRegistry();
            }
            try {
                if (evaluateIndex) {
                    SimpleExecutor.checkInternalQueryState(caller);
                }
                // Each attempt builds a fresh scan. The SDK can retain the bitmap even if injection fails.
                splits = planDataSplits(readBuilder, paimonMetricRegistry, null);
            } catch (RuntimeException e) {
                if (indexFailure != null && indexFailure != e) {
                    e.addSuppressed(indexFailure);
                }
                throw e;
            }
        }
        PaimonGlobalIndexPlanInfo planInfo = null;
        if (evaluateIndex) {
            SimpleExecutor.checkInternalQueryState(caller);
            if (applied) {
                planInfo = new PaimonGlobalIndexPlanInfo(mode, collectedIndex == null ? Result.EMPTY : Result.APPLIED,
                        null, collectedIndex == null ? null : collectedIndex.details());
            } else if (indexFailure != null) {
                Reason reason = collectedIndex == null
                        ? Reason.INDEX_EVALUATION_FAILED : Reason.INDEXED_SPLIT_PLANNING_FAILED;
                planInfo = new PaimonGlobalIndexPlanInfo(mode, Result.FALLBACK, reason, null);
            } else if (coverage != null) {
                Reason reason = coverage.coveredRows() == 0 ? Reason.ZERO_COVERAGE : Reason.HYBRID_BUDGET_EXCEEDED;
                planInfo = new PaimonGlobalIndexPlanInfo(mode, Result.FALLBACK, reason, null);
                Tracers.record(EXTERNAL, "PaimonGlobalIndex.Fallback", reason.name());
            } else {
                planInfo = new PaimonGlobalIndexPlanInfo(mode, Result.SKIPPED, Reason.NO_INDEX_REQUEST, null);
            }
            if (coverage != null) {
                planInfo = planInfo.withCoverage(coverage);
                Tracers.record(EXTERNAL, "PaimonGlobalIndex.Coverage", planInfo.coverage().explain());
                if (annOnly && coverage.uncoveredRows() > 0) {
                    caller.addWarning(new QueryWarning("Warning", "1105",
                            "paimon_ann_indexed_only excluded " + coverage.uncoveredRows() + " row IDs from " +
                                    paimonTable.getCatalogTableName() + " at snapshot " + snapshotId));
                }
            }
        }
        splits = PaimonPartitionPredicates.pruneSplits(paimonNativeTable, splits, partitionResidual);
        traceScanMetrics(paimonMetricRegistry, splits, paimonTable.getCatalogTableName(), predicates);

        return new PaimonSplitsInfo(predicates, splits, paimonNativeTable, planInfo);
    }

    private static List<Split> planHybridSplits(ReadBuilder builder, PaimonMetricRegistry metrics,
                                                PaimonIndexCoverage coverage, GlobalIndexResult result,
                                                ConnectContext caller) {
        // DataEvolutionBatchScan's bitmap and range setters are mutually exclusive. Do not mutate
        // the shared builder: a failed attachment must leave AUTO a clean ordinary scan.
        if (!(builder.newScan() instanceof DataEvolutionBatchScan scan)) {
            throw new StarRocksConnectorException("Paimon hybrid scan needs row-range support");
        }
        List<Range> ranges = coverage.hybridRanges(result);
        SimpleExecutor.checkInternalQueryState(caller);
        List<Split> splits = scan.withRowRanges(ranges).withMetricRegistry(metrics).plan().splits();
        long rangeCount = 0;
        for (Split split : splits) {
            SimpleExecutor.checkInternalQueryState(caller);
            if (!(split instanceof IndexedSplit indexed)) {
                throw new StarRocksConnectorException("Paimon hybrid row ranges were not applied");
            }
            rangeCount += indexed.rowRanges().size();
            PaimonIndexCoverage.checkRangeBudget(rangeCount);
        }
        Tracers.record(EXTERNAL, "PaimonGlobalIndex.HybridRanges", String.valueOf(rangeCount));
        return splits;
    }

    private static List<Split> planDataSplits(ReadBuilder readBuilder, PaimonMetricRegistry metricRegistry,
                                             GlobalIndexResult result) {
        InnerTableScan scan = (InnerTableScan) readBuilder.newScan();
        if (result != null) {
            scan.withGlobalIndexResult(result);
        }
        return scan.withMetricRegistry(metricRegistry).plan().splits();
    }

    @Override
    public void clear() {
        paimonSplits.clear();
    }

    private void traceScanMetrics(PaimonMetricRegistry metricRegistry,
                                  List<Split> splits,
                                  String tableName,
                                  List<Predicate> predicates) {
        // Don't need scan metrics when selecting system table, in which metric group is null.
        if (metricRegistry.getMetricGroup() == null) {
            return;
        }
        String prefix = "Paimon.plan.";

        if (paimonNativeCatalog instanceof CachingCatalog) {
            CachingCatalog.CacheSizes cacheSizes = ((CachingCatalog) paimonNativeCatalog).estimatedCacheSizes();
            Tracers.record(EXTERNAL, prefix + "total.cachedDatabaseNumInCatalog",
                    String.valueOf(cacheSizes.databaseCacheSize()));
            Tracers.record(EXTERNAL, prefix + "total.cachedTableNumInCatalog",
                    String.valueOf(cacheSizes.tableCacheSize()));
            Tracers.record(EXTERNAL, prefix + "total.cachedManifestNumInCatalog",
                    String.valueOf(cacheSizes.manifestCacheSize()));
            Tracers.record(EXTERNAL, prefix + "total.cachedManifestBytesInCatalog",
                    cacheSizes.manifestCacheBytes() + " B");
            Tracers.record(EXTERNAL, prefix + "total.cachedPartitionNumInCatalog",
                    String.valueOf(cacheSizes.partitionCacheSize()));
        }

        for (int i = 0; i < predicates.size(); i++) {
            Tracers.record(EXTERNAL, prefix + tableName + ".filter." + i, predicates.get(i).toString());
        }

        Map<String, Metric> metrics = metricRegistry.getMetrics();
        long manifestFileReadTime = (long) ((Gauge<?>) metrics.get(ScanMetrics.LAST_SCAN_DURATION)).getValue();
        long scannedManifestFileNum = (long) ((Gauge<?>) metrics.get(ScanMetrics.LAST_SCANNED_MANIFESTS)).getValue();
        long skippedDataFilesNum = (long) ((Gauge<?>) metrics.get(ScanMetrics.LAST_SCAN_SKIPPED_TABLE_FILES)).getValue();
        long resultedDataFilesNum = (long) ((Gauge<?>) metrics.get(ScanMetrics.LAST_SCAN_RESULTED_TABLE_FILES)).getValue();
        long manifestNumReadFromCache = (long) ((Gauge<?>) metrics.get(ScanMetrics.MANIFEST_HIT_CACHE)).getValue();
        long manifestNumReadFromRemote = (long) ((Gauge<?>) metrics.get(ScanMetrics.MANIFEST_MISSED_CACHE)).getValue();

        Tracers.record(EXTERNAL, prefix + tableName + "." + "manifestFileReadTime", manifestFileReadTime + "ms");
        Tracers.record(EXTERNAL, prefix + tableName + "." + "scannedManifestFileNum", String.valueOf(scannedManifestFileNum));
        Tracers.record(EXTERNAL, prefix + tableName + "." + "skippedDataFilesNum", String.valueOf(skippedDataFilesNum));
        Tracers.record(EXTERNAL, prefix + tableName + "." + "resultedDataFilesNum", String.valueOf(resultedDataFilesNum));
        Tracers.record(EXTERNAL, prefix + tableName + "." + "manifestNumReadFromCache",
                String.valueOf(manifestNumReadFromCache));
        Tracers.record(EXTERNAL, prefix + tableName + "." + "manifestNumReadFromRemote",
                String.valueOf(manifestNumReadFromRemote));
        Tracers.record(EXTERNAL, prefix + "total.resultSplitsNum", String.valueOf(splits.size()));

        AtomicLong resultedTableFilesSize = new AtomicLong(0);
        for (Split split : splits) {
            PaimonSplitUtils.getDataSplit(split).ifPresent(dataSplit -> dataSplit.dataFiles()
                    .forEach(dataFileMeta -> resultedTableFilesSize.addAndGet(dataFileMeta.fileSize())));
        }
        Tracers.record(EXTERNAL, prefix + tableName + "." + "resultedDataFilesSize", resultedTableFilesSize.get() + " B");
    }

    /**
     * The native statistics of the version read, the whole table's, with no conjunct of the scan predicate in them, when
     * the session asks for column statistics and the table has them; otherwise null. The count of the
     * splits a predicate keeps is the file-level source (planFileStatistics), which the policy tries first.
     */
    @Override
    public Statistics getTableStatistics(OptimizerContext session,
                                         Table table,
                                         Map<ColumnRefOperator, Column> columns,
                                         List<PartitionKey> partitionKeys,
                                         ScalarOperator predicate,
                                         long limit,
                                         TvrVersionRange versionRange) {
        try (Timer ignored = Tracers.watchScope(EXTERNAL, "GetPaimonTableStatistics")) {
            return session.getSessionVariable().enablePaimonColumnStatistics()
                    ? nativeStatistics(table, columns, versionRange) : null;
        }
    }

    /**
     * The row count of a scan reading a whole snapshot, from the snapshot's own metadata: over the partitions of its
     * {@link IdentityPartitionSummary} when published (the partition conjuncts every partition decides applied), or
     * over the kept summary of an earlier snapshot at most {@link SummaryLineage#MAX_VERSIONS_BEHIND} behind while
     * the summary of the scanned one is built (missing the rows appended since, counting those removed since),
     * otherwise the snapshot's total record count (none applied), which costs no I/O. A plain read of the latest
     * snapshot asks for the summary to be built meanwhile. A single-table query that keeps the default statistics
     * takes the count from a summary only. With {@code enable_paimon_column_statistics} the native column statistics
     * of the table come with it. Null for an incremental read, a limit, a primary-key table (whose records are counted
     * before they are merged, while its native statistics report the merged count), a table without snapshots, a
     * failure, and with {@code paimon_scan_stats_planning_budget_ms} 0, which turns these statistics off.
     */
    @Override
    public Statistics metadataCount(ScanStatsRequest request) {
        if (!(request.table() instanceof PaimonTable paimonTable)
                || request.isIncrementalRead() || request.limit() >= 0
                || isIncremental(request.versionRange()) || Config.paimon_scan_stats_planning_budget_ms == 0
                || isPrimaryKeyTable(paimonTable)) {
            return null;
        }
        TvrVersionRange versionRange = request.versionRange();
        // only a read of a snapshot pinned for the scan: the table of an unpinned one (an empty table when the scan was
        // planned) would read whatever snapshot is latest when the summary is built
        if (versionRange == null || versionRange.end().isEmpty() || versionRange.end().get() < 0
                // a read falling back to another branch reads partitions of that branch, which the summary of the main
                // one does not hold
                || paimonTable.getNativeTable() instanceof FallbackReadFileStoreTable) {
            return null;
        }
        String trace = "PAIMON.metadataCount." + paimonTable.getCatalogTableName();
        try (Timer ignored = Tracers.watchScope(EXTERNAL, "PAIMON.metadataCount")) {
            long snapshotId = versionRange.end().get();
            String branch = PaimonVersionRange.branchOf(versionRange);
            String tableKey = PaimonPartitionSummaries.tableKey(paimonTable, branch);
            ConnectorMetadataSummaryStore store = ConnectorMetadataSummaryStore.get();
            // the summary of the snapshot, else the kept one of an earlier snapshot not too far behind (the snapshots
            // between are not read on the planning thread)
            ConnectorMetadataSummaryStore.Lookup found = IdentityPartitionCount.lookup(request, store, tableKey,
                    snapshotId, SummaryLineage.versionsBehind());
            Statistics count = found == null ? null
                    : IdentityPartitionCount.count(request, found, Config.paimon_scan_stats_planning_budget_ms, trace);
            // the table of the snapshot read, resolved only to build a summary or to fall back to its record count
            FileStoreTable fileStore = null;
            if (found != null && !found.stale()) {
                Tracers.record(EXTERNAL, trace + ".summary", "published");
            } else if (versionRange instanceof TvrTableSnapshot) {
                fileStore = fileStoreTable(paimonTable, versionRange);
                if (fileStore == null) {
                    return count;
                }
                // a plain read: the latest snapshot (getTableVersionRange); a time travel is not built for
                String notQueued = store.request(tableKey, snapshotId,
                        "Paimon table " + paimonTable.getCatalogDBName() + "." + paimonTable.getCatalogTableName()
                                + " branch " + branch + " snapshot " + snapshotId,
                        PaimonPartitionSummaries.builder(fileStore, snapshotId));
                Tracers.record(EXTERNAL, trace + ".summary", notQueued == null ? "requested"
                        : "not requested: " + notQueued);
            } else {
                Tracers.record(EXTERNAL, trace + ".summary", "not the latest snapshot");
            }
            if (count == null) {
                if (ScanStatsSwitches.singleTableDefault(request)) {
                    return null;
                }
                if (fileStore == null) {
                    fileStore = fileStoreTable(paimonTable, versionRange);
                }
                Snapshot snapshot = fileStore == null ? null : fileStore.snapshotManager().snapshot(snapshotId);
                if (snapshot == null) {
                    return null;
                }
                long rows = snapshot.totalRecordCount();
                Tracers.record(EXTERNAL, trace, "TABLE: " + rows + " rows in snapshot " + snapshotId);
                Statistics.Builder builder = Statistics.builder().setOutputRowCount(Math.max(rows, 1))
                        .setStatsSource(Statistics.StatsSource.TABLE_METADATA)
                        .setRowCountGranularity(Statistics.RowCountGranularity.TABLE)
                        .setAppliedConjuncts(List.of());
                request.columns().keySet().forEach(column -> builder.addColumnStatistic(column,
                        ColumnStatistic.unknown()));
                count = builder.build();
            }
            OptimizerContext session = request.session();
            if (session != null && session.getSessionVariable().enablePaimonColumnStatistics()) {
                Statistics nativeStatistics = nativeStatistics(paimonTable, request.columns(), versionRange);
                if (nativeStatistics != null) {
                    // the whole table's distribution, but not over a partition column whose NDV the summary read
                    // exactly for the partitions kept
                    Map<ColumnRefOperator, ColumnStatistic> columnStatistics = new HashMap<>(
                            nativeStatistics.getColumnStatistics());
                    columnStatistics.keySet().removeAll(count.getVersionDistinctValues().keySet());
                    count = Statistics.buildFrom(count).addColumnStatistics(columnStatistics).build();
                }
            }
            return count;
        } catch (RuntimeException e) {
            LOG.warn("Failed to count Paimon rows from table metadata; using the other statistics sources", e);
            return null;
        }
    }

    // A primary-key table merges records by key: its snapshot's record count and partition summary count the records
    // before that merge, while the table's native statistics (mergedRecordCount) report the merged row count the scan
    // returns. Counts over the snapshot metadata are therefore left to the native statistics for such a table.
    private static boolean isPrimaryKeyTable(PaimonTable paimonTable) {
        org.apache.paimon.table.Table nativeTable = paimonTable.getNativeTable();
        return nativeTable != null && !nativeTable.primaryKeys().isEmpty();
    }

    // The file store table of the snapshot read, with it pinned; null for another kind of table or a read falling back
    // to another branch.
    private FileStoreTable fileStoreTable(PaimonTable paimonTable, TvrVersionRange versionRange) {
        org.apache.paimon.table.Table nativeTable = statisticsTable(paimonTable, versionRange);
        return nativeTable instanceof FileStoreTable fileStore && !(nativeTable instanceof FallbackReadFileStoreTable)
                ? fileStore : null;
    }

    @Override
    public long fileStatisticsBudgetMs(Table table) {
        return Config.paimon_scan_stats_planning_budget_ms;
    }

    // ANALYZE statistics are those of the main branch's latest data: a read of another snapshot or branch (any range
    // other than the latest snapshot) may hold other rows in the same partitions.
    @Override
    public boolean analyzedStatisticsDescribe(Table table, TvrVersionRange version) {
        return version instanceof TvrTableSnapshot;
    }

    // The table's native statistics of the snapshot read; null when it has none, or for an incremental read, which the
    // whole table's statistics do not count.
    private Statistics nativeStatistics(Table table, Map<ColumnRefOperator, Column> columns,
                                        TvrVersionRange versionRange) {
        if (isIncremental(versionRange)) {
            return null;
        }
        // The SDK reads the statistics of the snapshot the table travels to, the latest one unless it is pinned.
        org.apache.paimon.table.Table versioned = getNativeTable(((PaimonTable) table).getNativeTable(),
                versionRange, table.getCatalogDBName(), table.getCatalogTableName());
        org.apache.paimon.table.Table nativeTable = pinEndSnapshot(versioned, versionRange, new HashMap<>());
        Optional<org.apache.paimon.stats.Statistics> statistics = nativeTable.statistics();
        if (!statistics.isPresent() || statistics.get().colStats() == null
                || !statistics.get().mergedRecordCount().isPresent()) {
            return null;
        }
        long rowCount = statistics.get().mergedRecordCount().getAsLong();
        // the whole table's record count: no conjunct of the scan predicate is in it
        Statistics.Builder builder = Statistics.builder().setStatsSource(Statistics.StatsSource.TABLE_METADATA)
                .setOutputRowCount(rowCount).setAppliedConjuncts(List.of());
        Map<String, ColStats<?>> colStatsMap = statistics.get().colStats();
        for (ColumnRefOperator column : columns.keySet()) {
            builder.addColumnStatistic(column, buildColumnStatistic(columns.get(column), colStatsMap, rowCount));
        }
        return builder.build();
    }

    /**
     * The row count of the splits the accepted conjuncts keep, planned on their own for the statistics, apart from the
     * scan's splits and without a limit. Null when the native table statistics answer instead (getTableStatistics).
     */
    @Override
    public ScanStatsPlan planFileStatistics(ScanStatsRequest request) {
        if (!(request.table() instanceof PaimonTable paimonTable)) {
            return null;
        }
        OptimizerContext session = request.session();
        if (session != null && session.getSessionVariable().enablePaimonColumnStatistics()
                && nativeStatistics(paimonTable, request.columns(), request.versionRange()) != null) {
            return null;
        }
        TvrVersionRange versionRange = request.versionRange();
        if (isIncremental(versionRange)) {
            // an incremental read: the pinned snapshot would count the whole table, not the range read
            return null;
        }
        org.apache.paimon.table.Table nativeTable = statisticsTable(paimonTable, versionRange);
        List<ScalarOperator> conjuncts = Utils.extractConjuncts(request.predicate());
        List<ScalarOperator> accepted = acceptedConjuncts(nativeTable, conjuncts);
        Map<ColumnRefOperator, Column> columns = request.columns();
        // The count depends on the accepted conjuncts only: another scan accepting the same ones reuses it, its report
        // mapped onto its own conjuncts.
        Function<Statistics, Statistics> requestView = collected -> {
            List<ScalarOperator> applied = ScanStatsReportKey.onConjuncts(collected.getAppliedConjuncts(), conjuncts);
            if (applied == null) {
                return null;
            }
            Statistics.Builder builder = Statistics.builder().setStatsSource(Statistics.StatsSource.TABLE_METADATA)
                    .setOutputRowCount(collected.getOutputRowCount()).setAppliedConjuncts(applied);
            columns.keySet().forEach(column -> builder.addColumnStatistic(column, ColumnStatistic.unknown()));
            return builder.build();
        };
        // The SDK plans the splits in one call, not interrupted: the deadline drops a result finished past it.
        return new ScanStatsPlan(splitStatisticsCacheKey(paimonTable, nativeTable, versionRange, accepted),
                new ScanStatsWork(0, 0, false), accepted, List.of(),
                (deadline, interpolate) -> countSplits(paimonTable, nativeTable, accepted), requestView);
    }

    // The native table of the version read for the statistics: the snapshot pinned, no global index evaluated (the
    // count prunes by partition only).
    private org.apache.paimon.table.Table statisticsTable(PaimonTable paimonTable, TvrVersionRange versionRange) {
        org.apache.paimon.table.Table versioned = getNativeTable(
                branchTable(paimonTable, PaimonVersionRange.branchOf(versionRange)), versionRange,
                paimonTable.getCatalogDBName(), paimonTable.getCatalogTableName());
        Map<String, String> options = new HashMap<>();
        options.put("global-index.enabled", "false");
        return pinEndSnapshot(versioned, versionRange, options);
    }

    private static boolean isIncremental(TvrVersionRange versionRange) {
        return versionRange != null && versionRange.start().isPresent() && versionRange.end().isPresent();
    }

    // The table with the end snapshot of the version range pinned (none pinned without one) and the options added.
    private static org.apache.paimon.table.Table pinEndSnapshot(org.apache.paimon.table.Table table,
                                                                TvrVersionRange versionRange,
                                                                Map<String, String> options) {
        if (versionRange != null && versionRange.end().isPresent() && versionRange.end().get() >= 0) {
            options.put(CoreOptions.SCAN_SNAPSHOT_ID.key(), String.valueOf(versionRange.end().get()));
        }
        if (options.isEmpty()) {
            return table;
        }
        return table instanceof FileStoreTable fileStore
                ? fileStore.copyWithoutTimeTravel(options) : table.copy(options);
    }

    // What the split count depends on: the table's location and branch, its read schema, the version range read, and
    // the accepted conjuncts.
    @VisibleForTesting
    static String splitStatisticsCacheKey(PaimonTable table, org.apache.paimon.table.Table nativeTable,
                                          TvrVersionRange versionRange, List<ScalarOperator> accepted) {
        FileStoreTable fileStore = nativeTable instanceof FileStoreTable ? (FileStoreTable) nativeTable : null;
        return table.getCatalogName() + "." + table.getCatalogDBName() + "." + table.getCatalogTableName()
                + "|" + (fileStore == null ? nativeTable.fullName() : fileStore.location().toString())
                + "|" + PaimonVersionRange.branchOf(versionRange)
                + "|" + (fileStore == null ? -1 : fileStore.schema().id())
                + ":" + (fileStore == null ? -1 : fileStore.schema().timeMillis())
                + "|" + (versionRange == null ? "" : versionRange.start() + "," + versionRange.end())
                + "|" + accepted.stream().map(ScanStatsReportKey::print).collect(Collectors.joining(" AND "));
    }

    // The row count of the splits the accepted conjuncts keep, reporting them.
    private Statistics countSplits(PaimonTable table, org.apache.paimon.table.Table nativeTable,
                                   List<ScalarOperator> accepted) {
        try (Timer ignored = Tracers.watchScope(EXTERNAL, "PAIMON.splitStatistics." + table.getCatalogTableName())) {
            PaimonPredicateConverter converter = new PaimonPredicateConverter(nativeTable.rowType());
            ReadBuilder readBuilder = nativeTable.newReadBuilder().withFilter(extractPredicates(converter, accepted));
            long rowCount = getRowCount(planDataSplits(readBuilder, new PaimonMetricRegistry(), null));
            return Statistics.builder().setStatsSource(Statistics.StatsSource.TABLE_METADATA)
                    .setOutputRowCount(Math.max(rowCount, 1)).setAppliedConjuncts(accepted).build();
        }
    }

    /**
     * The conjuncts a count of the splits keeps its promise on (the accept protocol): those Paimon prunes whole
     * partitions by. A conjunct on partition columns only, which the converter takes whole into the read filter,
     * keeps exactly the partitions of its rows; the preimages of function predicates are conjuncts of the estimated
     * predicate already (ScanStatisticsPredicates). Not accepted:
     * <ul>
     *   <li>one the converter takes only in part (one side of an AND), which keeps more partitions;</li>
     *   <li>one on a data column, which only skips files by their statistics;</li>
     *   <li>a partition expression the converter cannot take, which the scan folds per split partition
     *       (PaimonPartitionPredicates.partitionResidual);</li>
     *   <li>one on a TIMESTAMP WITH LOCAL TIME ZONE column: the converter passes the session wall clock as the
     *       instant, which is not the BE filter (off by the zone offset, and ambiguous in a DST overlap or gap).</li>
     * </ul>
     */
    @VisibleForTesting
    public static List<ScalarOperator> acceptedConjuncts(org.apache.paimon.table.Table nativeTable,
                                                         List<ScalarOperator> conjuncts) {
        if (nativeTable.partitionKeys().isEmpty()) {
            return List.of();
        }
        RowType rowType = nativeTable.rowType();
        Set<String> partitionColumns = new HashSet<>();
        for (String key : nativeTable.partitionKeys()) {
            DataField field = rowType.getField(key);
            if (!field.type().is(DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE)) {
                partitionColumns.add(key.toLowerCase(Locale.ROOT));
            }
        }
        PaimonPredicateConverter converter = new PaimonPredicateConverter(rowType);
        return conjuncts.stream()
                .filter(conjunct -> ExternalScanPredicates.onlyOnColumns(conjunct, partitionColumns))
                .filter(conjunct -> ExternalScanPredicates.convertsWhole(conjunct, expression -> {
                    try {
                        return converter.convert(expression) != null;
                    } catch (RuntimeException e) {
                        return false;
                    }
                }))
                .collect(Collectors.toList());
    }

    private ColumnStatistic buildColumnStatistic(Column column, Map<String, ColStats<?>> colStatsMap,
                                                 long rowCount) {
        ColumnStatistic columnStatistic = null;
        for (Map.Entry<String, ColStats<?>> colStatsEntry : colStatsMap.entrySet()) {
            if (!colStatsEntry.getKey().equalsIgnoreCase(column.getName())) {
                continue;
            }
            ColumnStatistic.Builder builder = ColumnStatistic.builder();
            ColStats<?> colStats = colStatsEntry.getValue();
            Optional<? extends Comparable<?>> min = colStats.min();
            if (min.isPresent() && min.get() != null) {
                if (column.getType().isBoolean()) {
                    builder.setMinValue((Boolean) min.get() ? 1 : 0);
                } else if (column.getType().isDatetime()) {
                    builder.setMinValue(getLongFromDateTime(((Timestamp) min.get()).toLocalDateTime()));
                } else {
                    builder.setMinValue(Double.parseDouble(min.get().toString()));
                }
            }

            Optional<? extends Comparable<?>> max = colStats.max();
            if (max.isPresent() && max.get() != null) {
                if (column.getType().isBoolean()) {
                    builder.setMaxValue((Boolean) max.get() ? 1 : 0);
                } else if (column.getType().isDatetime()) {
                    builder.setMaxValue(getLongFromDateTime(((Timestamp) max.get()).toLocalDateTime()));
                } else if (!column.getType().isBoolean()) {
                    builder.setMaxValue(Double.parseDouble(max.get().toString()));
                }
            }

            if (colStats.nullCount().isPresent()) {
                builder.setNullsFraction(colStats.nullCount().getAsLong() * 1.0 / Math.max(rowCount, 1));
            } else {
                builder.setNullsFraction(0);
            }

            builder.setAverageRowSize(colStats.avgLen().isPresent()
                    ? colStats.avgLen().getAsLong() : column.getType().getTypeSize());

            if (colStats.distinctCount().isPresent()) {
                builder.setDistinctValuesCount(colStats.distinctCount().getAsLong());
            } else {
                builder.setDistinctValuesCount(ConnectorNdvEstimator.typeNdv(
                        ConnectorNdvEstimator.fromStarRocksType(column.getType()), Math.max(1L, rowCount)));
            }
            builder.setType(ColumnStatistic.StatisticType.ESTIMATE);
            columnStatistic = builder.build();
        }

        if (columnStatistic == null) {
            ConnectorNdvEstimator.TypeCategory cat = ConnectorNdvEstimator.fromStarRocksType(column.getType());
            columnStatistic = ColumnStatistic.builder()
                    .setDistinctValuesCount(ConnectorNdvEstimator.typeNdv(cat, Math.max(1L, rowCount)))
                    .setAverageRowSize(column.getType().getTypeSize())
                    .setNullsFraction(0)
                    .setType(ColumnStatistic.StatisticType.ESTIMATE)
                    .build();
        }
        return columnStatistic;
    }

    public static long getRowCount(List<? extends Split> splits) {
        long rowCount = 0;
        for (Split split : splits) {
            rowCount += split.rowCount();
        }
        return rowCount;
    }

    private static List<Predicate> extractPredicates(PaimonPredicateConverter converter,
                                                     List<ScalarOperator> scalarOperators) {
        List<Predicate> predicates = new ArrayList<>(scalarOperators.size());
        for (ScalarOperator operator : scalarOperators) {
            Predicate filter = converter.convert(operator);
            if (filter != null) {
                predicates.add(filter);
            }
        }
        return predicates;
    }

    @Override
    public CloudConfiguration getCloudConfiguration() {
        return hdfsEnvironment.getCloudConfiguration();
    }

    public long getTableUpdateTime(String dbName, String tblName) {
        Identifier snapshotsTableIdentifier = new Identifier(dbName, String.format("%s%s", tblName, "$snapshots"));
        RecordReaderIterator<InternalRow> iterator = null;
        long lastCommitTime = -1;
        try {
            SnapshotsTable table = (SnapshotsTable) paimonNativeCatalog.getTable(snapshotsTableIdentifier);
            RowType rowType = table.rowType();
            if (!rowType.getFieldNames().contains("commit_time")) {
                return System.currentTimeMillis();
            }
            DataType commitTimeType = rowType.getTypeAt(rowType.getFieldIndex("commit_time"));
            int[] projected = new int[] {5};
            RecordReader<InternalRow> recordReader = table.newReadBuilder().withProjection(projected)
                    .newRead().createReader(table.newScan().plan());
            iterator = new RecordReaderIterator<>(recordReader);
            while (iterator.hasNext()) {
                InternalRow rowData = iterator.next();
                Timestamp commitTime = rowData.getTimestamp(0, DataTypeChecks.getPrecision(commitTimeType));
                if (convertToSystemDefaultTime(commitTime) > lastCommitTime) {
                    lastCommitTime = convertToSystemDefaultTime(commitTime);
                }
            }
        } catch (Exception e) {
            LOG.error("Failed to get commit_time of paimon table {}.{}.", dbName, tblName, e);
        } finally {
            if (iterator != null) {
                try {
                    iterator.close();
                } catch (Exception e) {
                    LOG.error("Failed to get commit_time of paimon table {}.{}.", dbName, tblName, e);
                }
            }
        }
        if (lastCommitTime == -1) {
            lastCommitTime = System.currentTimeMillis();
        }
        return lastCommitTime;
    }

    @Override
    public void truncateTable(TruncateTableStmt truncateTableStmt, ConnectContext context) {
        String dbName = truncateTableStmt.getDbName();
        String tableName = truncateTableStmt.getTblName();
        Identifier identifier = new Identifier(dbName, tableName);

        org.apache.paimon.table.Table paimonTable;
        try {
            paimonTable = paimonNativeCatalog.getTable(identifier);
        } catch (Catalog.TableNotExistException e) {
            throw new StarRocksConnectorException("Failed to truncate paimon table: %s.%s, table does not exist",
                    dbName, tableName);
        }

        String user = context.getCurrentUserIdentity() != null
                ? context.getCurrentUserIdentity().getUser() : "None";

        LOG.info("Truncating paimon table: {}.{}, triggered by user: {}", dbName, tableName, user);

        try (BatchTableCommit commit = paimonTable.newBatchWriteBuilder().newCommit()) {
            if (truncateTableStmt instanceof TruncateTablePartitionStmt partitionStmt) {
                if (paimonTable.partitionKeys().isEmpty()) {
                    throw new StarRocksConnectorException("Table [%s.%s] is not partitioned, " +
                            "cannot truncate partitions", dbName, tableName);
                }

                KeyPartitionRef partitionRef = partitionStmt.getKeyPartitionRef();
                List<String> partitionColNames = partitionRef.getPartitionColNames();
                List<String> tablePartitionKeys = paimonTable.partitionKeys();
                
                if (partitionColNames.stream().anyMatch(p -> !tablePartitionKeys.contains(p))) {
                    throw new StarRocksConnectorException("Partition names in partition spec do not match " +
                            "table partition columns for table [%s.%s]", dbName, tableName);
                }

                Map<String, String> partitionMap = buildPartitionMap(partitionRef);

                if (partitionMap.isEmpty()) {
                    throw new StarRocksConnectorException("Partition specification is empty for truncate operation");
                }

                commit.truncatePartitions(Collections.singletonList(partitionMap));
                LOG.info("Successfully truncated partitions of paimon table: {}.{}, partitions: {}, user: {}",
                        dbName, tableName, partitionMap, user);
            } else {
                commit.truncateTable();
                LOG.info("Successfully truncated paimon table: {}.{}, user: {}", dbName, tableName, user);
            }
        } catch (StarRocksConnectorException e) {
            LOG.error("Failed to truncate paimon table: {}.{}", dbName, tableName, e);
            throw e;
        } catch (Exception e) {
            LOG.error("Failed to truncate paimon table: {}.{}", dbName, tableName, e);
            throw new StarRocksConnectorException("Failed to truncate paimon table: %s.%s, error: %s",
                    dbName, tableName, e.getMessage());
        }

        Table table = tables.get(identifier);
        if (table != null) {
            refreshTable(dbName, table, null, true);
        } else {
            // This instance belongs to one query and need not hold the table, but the catalog this FE shares does
            invalidateTableAfterDdl(identifier);
        }
        notifyOthersFeTableChanged(dbName, tableName);
    }

    @Override
    public boolean canDeleteUsingMetadata(Table table, ScalarOperator predicate) {
        if (!(table instanceof PaimonTable paimonTable)
                || !(paimonTable.getNativeTable() instanceof FileStoreTable fileStoreTable)) {
            return false;
        }
        try {
            PaimonWriteCapabilities.validateWrite(fileStoreTable);
        } catch (StarRocksConnectorException e) {
            return false;
        }
        CoreOptions coreOptions = new CoreOptions(fileStoreTable.options());
        if (fileStoreTable.primaryKeys().isEmpty()
                || coreOptions.ignoreDelete()
                || coreOptions.deleteForceProduceChangelog()) {
            return false;
        }
        if (predicate == null) {
            return true;
        }
        return extractMetadataDeletePartitionSpec(fileStoreTable, predicate) != null;
    }

    @Override
    public void executeMetadataDelete(Table table, ScalarOperator predicate, ConnectContext context) {
        if (!(table instanceof PaimonTable paimonTable)
                || !(paimonTable.getNativeTable() instanceof FileStoreTable plannedTable)) {
            throw new StarRocksConnectorException("Paimon metadata delete requires a file-store table");
        }
        if (context != null && context.isStatementCancelled()) {
            throw new StarRocksConnectorException("Paimon operation was cancelled before publication");
        }
        String dbName = paimonTable.getCatalogDBName();
        String tableName = paimonTable.getCatalogTableName();
        Identifier identifier = new Identifier(dbName, tableName);

        FileStoreTable latestTable;
        try {
            paimonNativeCatalog.invalidateTable(identifier);
            org.apache.paimon.table.Table loaded = paimonNativeCatalog.getTable(identifier);
            if (!(loaded instanceof FileStoreTable fileStoreTable)) {
                throw new StarRocksConnectorException("Paimon write target is no longer a file-store table");
            }
            latestTable = fileStoreTable;
        } catch (Catalog.TableNotExistException e) {
            throw new StarRocksConnectorException("Paimon write target no longer exists", e);
        }

        if ((paimonTable.hasNativeWriteIdentity() && !paimonTable.getNativeWriteIdentity().equals(latestTable.uuid()))
                || plannedTable.schema().id() != latestTable.schema().id()
                || !PaimonSinkExtra.canonicalSchemaJson(plannedTable)
                        .equals(PaimonSinkExtra.canonicalSchemaJson(latestTable))
                || !plannedTable.location().toString().equals(latestTable.location().toString())) {
            throw new StarRocksConnectorException("Paimon target identity or schema changed during the write");
        }
        PaimonWriteCapabilities.validateWrite(latestTable);
        CoreOptions latestOptions = new CoreOptions(latestTable.options());
        if (latestTable.primaryKeys().isEmpty()
                || latestOptions.ignoreDelete()
                || latestOptions.deleteForceProduceChangelog()) {
            throw new StarRocksConnectorException("Paimon target options no longer allow metadata delete");
        }

        Map<String, String> partitionSpec = null;
        if (predicate != null) {
            partitionSpec = extractMetadataDeletePartitionSpec(latestTable, predicate);
            if (partitionSpec == null || partitionSpec.isEmpty()) {
                throw new StarRocksConnectorException("Invalid Paimon metadata delete partition predicate");
            }
        }

        String operationId = context != null && (context.getQueryId() != null || context.getExecutionId() != null)
                ? PaimonUtils.getWriteOperationId(context)
                : UUIDUtil.genUUID().toString().replace('-', '_');
        String commitUser = "starrocks-" + operationId;

        try (BatchTableCommit commit = latestTable.newCommit(commitUser);
                Timer ignored = Tracers.watchScope(EXTERNAL, "PaimonMetadataDelete")) {
            if (context != null && context.isStatementCancelled()) {
                throw new StarRocksConnectorException("Paimon operation was cancelled before publication");
            }
            if (predicate == null) {
                commit.truncateTable();
            } else {
                commit.truncatePartitions(Collections.singletonList(partitionSpec));
            }
        } catch (StarRocksConnectorException e) {
            throw e;
        } catch (Exception e) {
            throw new StarRocksConnectorException("Failed to execute metadata delete on paimon table: %s.%s, error: %s",
                    dbName, tableName, e.getMessage());
        }

        Table cachedTable = tables.get(identifier);
        if (cachedTable != null) {
            refreshTable(dbName, cachedTable, null, true);
        } else {
            invalidateTableAfterDdl(identifier);
        }
        notifyOthersFeTableChanged(dbName, tableName);
    }

    static Map<String, String> extractMetadataDeletePartitionSpec(FileStoreTable table, ScalarOperator predicate) {
        List<String> partitionKeys = table.partitionKeys();
        if (predicate == null || partitionKeys.isEmpty()) {
            return null;
        }
        Map<String, String> canonicalKeys = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        for (String key : partitionKeys) {
            canonicalKeys.put(key, key);
        }
        boolean uniqueIgnoreCase = canonicalKeys.size() == partitionKeys.size();
        String defaultPartitionName = table.options().getOrDefault(
                CoreOptions.PARTITION_DEFAULT_NAME.key(), CoreOptions.PARTITION_DEFAULT_NAME.defaultValue());

        List<ScalarOperator> conjuncts = Utils.extractConjuncts(predicate);
        if (conjuncts.isEmpty()) {
            return null;
        }
        Map<String, String> partitionSpec = new LinkedHashMap<>();
        for (ScalarOperator conjunct : conjuncts) {
            ColumnRefOperator colRef;
            ScalarOperator valueOp;
            if (conjunct instanceof ColumnRefOperator boolCol && boolCol.getType().isBoolean()) {
                colRef = boolCol;
                valueOp = ConstantOperator.createBoolean(true);
            } else if (conjunct instanceof CompoundPredicateOperator compound
                    && compound.isNot()
                    && compound.getChild(0) instanceof ColumnRefOperator boolCol
                    && boolCol.getType().isBoolean()) {
                colRef = boolCol;
                valueOp = ConstantOperator.createBoolean(false);
            } else if (conjunct instanceof BinaryPredicateOperator binary
                    && binary.getBinaryType() == BinaryType.EQ) {
                if (binary.getChild(0) instanceof ColumnRefOperator leftCol
                        && !(binary.getChild(1) instanceof ColumnRefOperator)) {
                    colRef = leftCol;
                    valueOp = binary.getChild(1);
                } else if (binary.getChild(1) instanceof ColumnRefOperator rightCol
                        && !(binary.getChild(0) instanceof ColumnRefOperator)) {
                    colRef = rightCol;
                    valueOp = binary.getChild(0);
                } else {
                    return null;
                }
            } else {
                return null;
            }

            String partKey = uniqueIgnoreCase ? canonicalKeys.get(colRef.getName())
                    : (partitionKeys.contains(colRef.getName()) ? colRef.getName() : null);
            if (partKey == null || partitionSpec.containsKey(partKey)) {
                return null;
            }

            ConstantOperator constantOp;
            if (valueOp instanceof ConstantOperator c) {
                constantOp = c;
            } else if (valueOp instanceof CastOperator castOp
                    && castOp.getChild(0) instanceof ConstantOperator innerConst
                    && castOp.getType().equals(colRef.getType())) {
                Optional<ConstantOperator> casted = innerConst.castTo(colRef.getType());
                if (casted.isEmpty()) {
                    return null;
                }
                constantOp = casted.get();
            } else {
                return null;
            }

            if (constantOp.isNull()) {
                return null;
            }
            if (constantOp.getType().getPrimitiveType() != colRef.getType().getPrimitiveType()
                    || !constantOp.getType().matchesType(colRef.getType())) {
                Optional<ConstantOperator> casted = constantOp.castTo(colRef.getType());
                if (casted.isEmpty() || casted.get().isNull()) {
                    return null;
                }
                constantOp = casted.get();
            }

            String partValue = formatMetadataDeletePartitionConstant(constantOp, defaultPartitionName);
            if (partValue == null) {
                return null;
            }
            partitionSpec.put(partKey, partValue);
        }
        return partitionSpec.isEmpty() ? null : partitionSpec;
    }

    private static String formatMetadataDeletePartitionConstant(ConstantOperator constantOp,
                                                                String defaultPartitionName) {
        switch (constantOp.getType().getPrimitiveType()) {
            case BOOLEAN:
                return Boolean.toString(constantOp.getBoolean());
            case TINYINT:
                return Byte.toString(constantOp.getTinyInt());
            case SMALLINT:
                return Short.toString(constantOp.getSmallint());
            case INT:
                return Integer.toString(constantOp.getInt());
            case BIGINT:
                return Long.toString(constantOp.getBigint());
            case DATE:
                return constantOp.getDate().toLocalDate().format(DateTimeFormatter.ISO_LOCAL_DATE);
            case VARCHAR:
                Object raw = constantOp.getValue();
                if (!(raw instanceof String str) || str.isEmpty() || !str.equals(str.trim())
                        || str.equals(defaultPartitionName)) {
                    return null;
                }
                return str;
            default:
                return null;
        }
    }

    private Map<String, String> buildPartitionMap(KeyPartitionRef partitionRef) {
        Map<String, String> partitionMap = new HashMap<>();
        List<String> partitionColNames = partitionRef.getPartitionColNames();
        List<Expr> partitionColValues = partitionRef.getPartitionColValues();

        for (int i = 0; i < partitionColNames.size(); i++) {
            String colName = partitionColNames.get(i);
            Expr valueExpr = partitionColValues.get(i);

            if (!(valueExpr instanceof LiteralExpr)) {
                throw new StarRocksConnectorException(
                        "Partition value must be a literal expression, got: %s",
                        valueExpr.getClass().getSimpleName());
            }

            String colValue = ((LiteralExpr) valueExpr).getStringValue();
            partitionMap.put(colName, colValue);
        }

        return partitionMap;
    }

    @Override
    public List<PartitionInfo> getPartitions(Table table, List<String> partitionNames) {
        PaimonTable paimonTable = (PaimonTable) table;
        Identifier identifier = new Identifier(paimonTable.getCatalogDBName(), paimonTable.getCatalogTableName());
        List<PartitionInfo> result = new ArrayList<>();
        if (table.isUnPartitioned()) {

            result.add(new Partition(paimonTable.getCatalogTableName(),
                    this.getTableUpdateTime(paimonTable.getCatalogDBName(), paimonTable.getCatalogTableName()), null,
                    null, null));
            return result;
        }
        Map<String, Partition> partitionInfo = this.partitionInfos.getOrDefault(identifier, Collections.emptyMap());
        // Refresh before collecting results so a later cache miss also updates earlier hits.
        for (String partitionName : partitionNames) {
            if (!partitionInfo.containsKey(partitionName)) {
                this.updateAllPartitionInfos(paimonTable.getCatalogDBName(), paimonTable.getCatalogTableName());
                partitionInfo = this.partitionInfos.getOrDefault(identifier, Collections.emptyMap());
                break;
            }
        }
        for (String partitionName : partitionNames) {
            Partition partition = partitionInfo.get(partitionName);
            if (partition != null) {
                result.add(partition);
            } else {
                LOG.warn("Cannot find the paimon partition info: {}", partitionName);
            }
        }
        return result;
    }

    @Override
    public void refreshTable(String srDbName, Table table, List<String> partitionNames, boolean onlyCachedPartitions) {
        String tableName = table.getCatalogTableName();
        Identifier identifier = new Identifier(srDbName, tableName);
        paimonNativeCatalog.invalidateTable(identifier);
        try {
            ((PaimonTable) table).setPaimonNativeTable(paimonNativeCatalog.getTable(identifier));
            if (partitionNames != null && !partitionNames.isEmpty()) {
                // todo: paimon does not support to refresh an exact partition
                this.refreshPartitionInfo(identifier);
            } else {
                this.refreshPartitionInfo(identifier);
            }
            // Preheat manifest files, disabled by default
            if (Config.enable_paimon_refresh_manifest_files) {
                if (partitionNames == null || partitionNames.isEmpty()) {
                    ((PaimonTable) table).getNativeTable().newReadBuilder().newScan().plan();
                } else {
                    List<String> partitionColumnNames = table.getPartitionColumnNames();
                    Map<String, String> partitionSpec = new HashMap<>();
                    for (String partitionName : partitionNames) {
                        partitionSpec.put(String.join(",", partitionColumnNames), partitionName);
                    }
                    ((PaimonTable) table).getNativeTable().newReadBuilder()
                            .withPartitionFilter(partitionSpec).newScan().plan();
                }
            }
            tables.put(identifier, table);
        } catch (Exception e) {
            LOG.error("Failed to refresh table {}.{}.{}.", catalogName, srDbName, tableName, e);
        }
    }

    private void refreshPartitionInfo(Identifier identifier) {
        if (paimonNativeCatalog instanceof CachingCatalog) {
            try {
                paimonNativeCatalog.invalidateTable(identifier);
                ((CachingCatalog) paimonNativeCatalog).refreshPartitions(identifier);
            } catch (Catalog.TableNotExistException e) {
                throw new RuntimeException(e);
            }
        } else {
            LOG.warn("Current catalog {} does not support cache.", catalogName);
        }
    }

    public static boolean onlyHasPartitionPredicate(Table table, ScalarOperator predicate) {
        if (predicate == null) {
            return true;
        }

        List<ScalarOperator> scalarOperators = Utils.extractConjuncts(predicate);

        List<String> predicateColumns = new ArrayList<>();
        for (ScalarOperator operator : scalarOperators) {
            String columnName = null;
            if (operator.getChild(0) instanceof ColumnRefOperator) {
                columnName = ((ColumnRefOperator) operator.getChild(0)).getName();
            }

            if (columnName == null || columnName.isEmpty()) {
                return false;
            }

            predicateColumns.add(columnName);
        }

        List<String> partitionColNames = table.getPartitionColumnNames();
        for (String columnName : predicateColumns) {
            if (!partitionColNames.contains(columnName)) {
                return false;
            }
        }

        return true;
    }
}
