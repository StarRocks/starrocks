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

package com.starrocks.connector;

import com.google.common.base.Strings;
import com.google.common.collect.Lists;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.MvId;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.catalog.Table;
import com.starrocks.common.AlreadyExistsException;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.DdlException;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.common.Pair;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.tvr.TvrTableDeltaTrait;
import com.starrocks.common.tvr.TvrTableSnapshot;
import com.starrocks.common.tvr.TvrVersionRange;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.metadata.MetadataTableType;
import com.starrocks.connector.statistics.TableChangesSince;
import com.starrocks.credential.CloudConfiguration;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.ShowResultSet;
import com.starrocks.sql.ast.AddPartitionClause;
import com.starrocks.sql.ast.AlterMaterializedViewStmt;
import com.starrocks.sql.ast.AlterTableCommentClause;
import com.starrocks.sql.ast.AlterTableStmt;
import com.starrocks.sql.ast.AlterViewStmt;
import com.starrocks.sql.ast.CancelRefreshMaterializedViewStmt;
import com.starrocks.sql.ast.CreateMaterializedViewStatement;
import com.starrocks.sql.ast.CreateSyncMVStmt;
import com.starrocks.sql.ast.CreateTableLikeStmt;
import com.starrocks.sql.ast.CreateTableStmt;
import com.starrocks.sql.ast.CreateViewStmt;
import com.starrocks.sql.ast.DropMaterializedViewStmt;
import com.starrocks.sql.ast.DropPartitionClause;
import com.starrocks.sql.ast.DropTableStmt;
import com.starrocks.sql.ast.PartitionRenameClause;
import com.starrocks.sql.ast.RefreshMaterializedViewStatement;
import com.starrocks.sql.ast.TableRenameClause;
import com.starrocks.sql.ast.TruncateTableStmt;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsPlan;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsRequest;
import com.starrocks.thrift.TSinkCommitInfo;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

public interface ConnectorMetadata {
    /**
     * Use connector type as a hint of table type.
     * Caveat: there are exceptions that hive connector may have non-hive(e.g. iceberg) tables.
     */
    default Table.TableType getTableType() {
        throw new StarRocksConnectorException("This connector doesn't support getting table type");
    }

    /**
     * Table type of the views of this connector, used as a hint when only names are known (e.g. SHOW TABLES).
     *
     * @return null if the connector has no views
     */
    default Table.TableType getViewType() {
        return null;
    }

    /**
     * List all database names of connector
     *
     * @return a list of string containing all database names of connector
     */
    default List<String> listDbNames(ConnectContext context) {
        return Lists.newArrayList();
    }

    /**
     * List all table names of the database specific by `dbName`
     *
     * @param dbName - the string of which all table names are listed
     * @return a list of string containing all table names of `dbName`
     */
    default List<String> listTableNames(ConnectContext context, String dbName) {
        return Lists.newArrayList();
    }

    /**
     * List the names of views of the database specific by `dbName`.
     * The names must be a subset of the names returned by {@link #listTableNames}.
     *
     * @param dbName - the string of which all view names are listed
     * @return a list of string containing all view names of `dbName`
     */
    default List<String> listViewNames(ConnectContext context, String dbName) {
        return Lists.newArrayList();
    }

    /**
     * Return all partition names of the table.
     *
     * @param databaseName   the name of the database
     * @param tableName      the name of the table
     * @param requestContext request context
     * @return a list of partition names
     */
    default List<String> listPartitionNames(String databaseName, String tableName,
                                            ConnectorMetadataRequestContext requestContext) {
        return Lists.newArrayList();
    }

    /**
     * Return partial partition names of the table using partitionValues to filter.
     *
     * @param databaseName    the name of the database
     * @param tableName       the name of the table
     * @param partitionValues the partition value to filter
     * @return a list of partition names
     */
    default List<String> listPartitionNamesByValue(String databaseName, String tableName,
                                                   List<Optional<String>> partitionValues) {
        return Lists.newArrayList();
    }

    /**
     * Return partition names matching a native metastore filter.
     *
     * <p>An empty optional means this connector does not support server-side filter pruning.
     */
    default Optional<List<String>> listPartitionNamesByFilter(String databaseName, String tableName, String filter) {
        return Optional.empty();
    }

    /**
     * Get Table descriptor for the table specific by `dbName`.`tblName`
     *
     * @param dbName  - the string represents the database name
     * @param tblName - the string represents the table name
     * @return a Table instance
     */
    default Table getTable(ConnectContext context, String dbName, String tblName) {
        return null;
    }

    /**
     * Lazily fetch the table comment when a caller really needs it
     * (e.g. information_schema.tables). Default implementation returns
     * the comment already on the cached Table object — i.e. for Iceberg
     * the comment travels with getTable() so this is free. JDBC overrides
     * to issue a dedicated REMARKS query.
     */
    default String getTableComment(ConnectContext context, String dbName, String tblName) {
        Table table = getTable(context, dbName, tblName);
        return table == null ? "" : Strings.nullToEmpty(table.getComment());
    }

    /**
     * Build a temporary table from a pass-through query when the connector can infer the result schema.
     */
    default Table getTableFromQuery(ConnectContext context, String dbName, String query) {
        return null;
    }

    /**
     * Get the Time Varying Relation (TVR) version range for the table between the specified versions.
     */
    default TvrVersionRange getTableVersionRange(String dbName, Table table,
                                                 Optional<ConnectorTableVersion> startVersion,
                                                 Optional<ConnectorTableVersion> endVersion) {
        return TvrTableSnapshot.empty();
    }

    /**
     * @param dbName database name of the table
     * @param table table name
     * @return the current latest snapshot info of the input table.
     */
    default TvrTableSnapshot getCurrentTvrSnapshot(String dbName, Table table) {
        return TvrTableSnapshot.empty();
    }

    /**
     * Like {@link #getCurrentTvrSnapshot} but lets storages that pin snapshots
     * per caller attach a reference for {@code mvId} as a side effect. Default
     * is a pure read.
     */
    default TvrTableSnapshot acquireTvrSnapshot(String dbName, Table table, MvId mvId) {
        return getCurrentTvrSnapshot(dbName, table);
    }

    /**
     * NOTE: ensure the last snapshot is at the last of the collection.
     *
     * @param dbName  database name
     * @param table table name
     * @param fromSnapshotExclusive from snapshot which is exclusive
     * @param toSnapshotInclusive  to snapshot which is inclusive
     * @return ordered delta traits which are from the start snapshot to the start snapshot.
     */
    default List<TvrTableDeltaTrait> listTableDeltaTraits(String dbName, Table table,
                                                          TvrTableSnapshot fromSnapshotExclusive,
                                                          TvrTableSnapshot toSnapshotInclusive) {
        return Lists.newArrayList();
    }

    /**
     * Commit time of {@code version} (the table's own version space, e.g. an Iceberg snapshot id)
     * in epoch millis, or empty when it cannot be resolved (unknown/expired version, or a format
     * with no per-version commit time).
     */
    default Optional<Long> getVersionCommitTimeMillis(String dbName, Table table, long version) {
        return Optional.empty();
    }

    default boolean tableExists(ConnectContext context, String dbName, String tblName) {
        return listTableNames(context, dbName).contains(tblName);
    }

    /**
     * It is mainly used to generate ScanRange for scheduling.
     * There are two ways of current connector table.
     * 1. Get the remote files information from hdfs or s3 according to table or partition.
     * 2. Get file scan tasks for iceberg/deltalake metadata by query predicate.
     * <p>
     * There is an implicit contract here:
     * the order of remote file information in the list, must be identical to order of partition keys in params.
     *
     * @return the remote file information of the query to scan.
     */
    default List<RemoteFileInfo> getRemoteFiles(Table table, GetRemoteFilesParams params) {
        return Lists.newArrayList();
    }

    default RemoteFileInfoSource getRemoteFilesAsync(Table table, GetRemoteFilesParams params) {
        return RemoteFileInfoDefaultSource.EMPTY;
    }

    /**
     * Get table meta serialized specification
     *
     * @param dbName
     * @param tableName
     * @param snapshotId
     * @param serializedPredicate serialized predicate string of lake format expression
     * @param metadataTableType   metadata table type
     * @return table meta serialized specification
     */
    default SerializedMetaSpec getSerializedMetaSpec(String dbName, String tableName, long snapshotId,
                                                     String serializedPredicate, MetadataTableType metadataTableType) {
        return null;
    }

    default List<PartitionInfo> getPartitions(Table table, List<String> partitionNames) {
        return Lists.newArrayList();
    }

    /**
     * Get partition info at a specific snapshot identified by the request context.
     * Default implementation ignores the context and falls back to the live-snapshot variant.
     */
    default List<PartitionInfo> getPartitions(Table table, List<String> partitionNames,
                                              ConnectorMetadataRequestContext requestContext) {
        return getPartitions(table, partitionNames);
    }

    /**
     * Prepare the file-level metadata statistics of a scan (manifest entries read as a stream, no file list kept)
     * without reading them yet; the policy compares the predicted work with the planning budget. Null when the
     * format has no such source or it cannot answer this scan.
     */
    default ScanStatsPlan planFileStatistics(ScanStatsRequest request) {
        return null;
    }

    /**
     * The row count of a scan reading a whole table version, from the format's table-level metadata only (no file
     * entry read on the planning thread), with the partition conjuncts it applies. Null when the format has none or it
     * cannot answer this scan.
     */
    default Statistics metadataCount(ScanStatsRequest request) {
        return null;
    }

    /**
     * The planning budget in milliseconds of the file-level metadata statistics of a scan of {@code table}
     * ({@link #planFileStatistics}): 0 when the format has no such source, a negative value for no limit.
     */
    default long fileStatisticsBudgetMs(Table table) {
        return 0;
    }

    /**
     * Whether the ANALYZE statistics of {@code table}, those of its latest data, describe the rows a scan of
     * {@code version} reads, so their per-partition rows may estimate it.
     */
    default boolean analyzedStatisticsDescribe(Table table, TvrVersionRange version) {
        return true;
    }

    /**
     * Get statistics for the table.
     *
     * @param session           optimizer context
     * @param table
     * @param columns           selected columns
     * @param partitionKeys     selected partition keys
     * @param predicate         used to filter metadata for iceberg, etc
     * @param limit             scan limit if needed, default value is -1
     * @param tableVersionRange table version range in the query
     * @return the table statistics for the table; null when the connector has none, and the caller plans with the
     *         default statistics
     */
    default Statistics getTableStatistics(OptimizerContext session,
                                          Table table,
                                          Map<ColumnRefOperator, Column> columns,
                                          List<PartitionKey> partitionKeys,
                                          ScalarOperator predicate,
                                          long limit,
                                          TvrVersionRange tableVersionRange) {
        return Statistics.builder().build();
    }

    /**
     * The value range each partition source column covers in the given table version, read from table metadata
     * without scanning data. Used to widen ANALYZE min/max that predate later ingestion. Values are in the
     * optimizer's statistics domain (see {@link com.starrocks.statistic.StatisticUtils#convertStatisticsToDouble}).
     *
     * @return lower-cased column name to [min, max]; empty when unknown or unsupported
     */
    default Map<String, Pair<Double, Double>> getPartitionSourceColumnRanges(Table table,
                                                                          TvrVersionRange tableVersionRange) {
        return Map.of();
    }

    /**
     * What the table version holds beyond the table as it was when ANALYZE wrote its statistics
     * ({@code analyzedAtMillis}, epoch milliseconds), from the format's own history and without reading data files.
     * ANALYZE is not bound to one version (a long one may read across commits), so this only tells the writes after
     * that time apart; {@link TableChangesSince#UNKNOWN} when the history cannot tell them.
     */
    default TableChangesSince getChangesSinceAnalyze(Table table, TvrVersionRange tableVersionRange,
                                                     long analyzedAtMillis) {
        return TableChangesSince.UNKNOWN;
    }

    /**
     * {@link #getChangesSinceAnalyze(Table, TvrVersionRange, long)} for a format without a history of its own: it may
     * tell what was added since ANALYZE by the partitions ANALYZE did not see. {@code analyzedPartitionNameHashes}
     * holds {@link com.starrocks.connector.statistics.ConnectorPartitionSummary#hashPartitionName} of every partition
     * ANALYZE wrote statistics for, or is null when they are not known.
     */
    default TableChangesSince getChangesSinceAnalyze(Table table, TvrVersionRange tableVersionRange,
                                                     long analyzedAtMillis, long[] analyzedPartitionNameHashes) {
        return getChangesSinceAnalyze(table, tableVersionRange, analyzedAtMillis);
    }

    // return true if the connector has self info schema
    default boolean hasSelfInfoSchema() {
        return false;
    }

    /**
     * Clean the query level cache after the query.
     */
    default void clear() {
    }

    default void refreshTable(String srDbName, Table table, List<String> partitionNames, boolean onlyCachedPartitions) {
    }

    /**
     * Make the statement being planned read this table as it is now, for an INSERT ... SELECT that must not see
     * stale source data ({@code enable_insert_select_external_auto_refresh}). A connector that can simply drop
     * what it cached about the table -- no remote I/O -- does that and lets planning load only what it reads.
     * The default refreshes the whole table, which is what such a statement always did.
     */
    default void invalidateTableForRead(String srDbName, Table table) {
        refreshTable(srDbName, table, new ArrayList<>(), false);
    }

    /**
     * Drop what this FE cached about the table, by name and with no remote I/O, so the next read loads it as it
     * is now. Sent by the FE that committed to the table, so this FE does not keep serving the pre-commit table.
     */
    default void invalidateCachedTable(String dbName, String tableName) {
    }

    /**
     * Whether {@link #refreshTableByName} can refresh a table this FE can no longer resolve, so REFRESH EXTERNAL
     * TABLE does not require the table to exist when the statement is analyzed.
     */
    default boolean supportsRefreshTableByName() {
        return false;
    }

    /**
     * Refreshes a table by name without resolving it first, for a table that may have been deleted from the data
     * source. Returns true if the table is gone and what this FE cached about it was dropped: the refresh is then
     * complete. Returns false if the table still exists, and the caller resolves and refreshes it as usual.
     */
    default boolean refreshTableByName(String dbName, String tableName) {
        return false;
    }

    default boolean dbExists(ConnectContext context, String dbName) {
        return listDbNames(context).contains(dbName.toLowerCase(Locale.ROOT));
    }

    default void createDb(ConnectContext context, String dbName, Map<String, String> properties)
            throws DdlException, AlreadyExistsException {
        throw new StarRocksConnectorException("This connector doesn't support creating databases");
    }

    default void dropDb(ConnectContext context, String dbName, boolean isForceDrop) throws DdlException, MetaNotFoundException {
        throw new StarRocksConnectorException("This connector doesn't support dropping databases");
    }

    default Database getDb(long dbId) {
        return null;
    }

    default Database getDb(ConnectContext context, String name) {
        return null;
    }

    default List<Long> getDbIds() {
        return Lists.newArrayList();
    }

    default boolean createTable(ConnectContext context, CreateTableStmt stmt) throws DdlException {
        throw new StarRocksConnectorException("This connector doesn't support creating tables");
    }

    default void dropTable(ConnectContext context, DropTableStmt stmt) throws DdlException {
        throw new StarRocksConnectorException("This connector doesn't support dropping tables");
    }

    default void dropTemporaryTable(String dbName, long tableId, String tableName, boolean isSetIfExists, boolean isForce)
            throws DdlException {
        throw new StarRocksConnectorException("This connector doesn't support dropping temporary tables");
    }

    default void finishSink(String dbName, String table, List<TSinkCommitInfo> commitInfos, String branch) {
        throw new StarRocksConnectorException("This connector doesn't support sink");
    }

    default void finishSink(String dbName, String table, List<TSinkCommitInfo> commitInfos, String branch, Object extra) {
        throw new StarRocksConnectorException("This connector doesn't support sink");
    }

    default void finishSink(String dbName, String table, List<TSinkCommitInfo> commitInfos, String branch, Object extra,
                            ConnectContext context) {
        finishSink(dbName, table, commitInfos, branch, extra);
    }

    default void abortSink(String dbName, String table, List<TSinkCommitInfo> commitInfos) {
    }

    default void abortSink(String dbName, String table, List<TSinkCommitInfo> commitInfos,
                           Object extra, ConnectContext context) {
        abortSink(dbName, table, commitInfos);
    }

    // Aborts a write to the table the statement wrote, without resolving the name again: the lookup can fail or
    // find another table by then.
    default void abortSink(Table table, String dbName, String tableName, List<TSinkCommitInfo> commitInfos) {
        abortSink(dbName, tableName, commitInfos);
    }

    default ShowResultSet alterTable(ConnectContext context, AlterTableStmt stmt) throws StarRocksException {
        throw new StarRocksConnectorException("This connector doesn't support alter table");
    }

    default void renameTable(Database db, Table table, TableRenameClause tableRenameClause) throws DdlException {
    }

    default void alterTableComment(Database db, Table table, AlterTableCommentClause clause) {
    }

    default void truncateTable(TruncateTableStmt truncateTableStmt, ConnectContext context) throws DdlException {
        throw new StarRocksConnectorException("This connector doesn't support truncate table");
    }

    default void createTableLike(CreateTableLikeStmt stmt) throws DdlException {
        throw new StarRocksConnectorException("This connector doesn't support create table like");
    }

    default void addPartitions(ConnectContext ctx, Database db, String tableName, AddPartitionClause addPartitionClause)
            throws DdlException {
    }

    default void dropPartition(Database db, Table table, DropPartitionClause clause) throws DdlException {
    }

    default void renamePartition(Database db, Table table, PartitionRenameClause renameClause) throws DdlException {
    }

    default void createMaterializedView(CreateSyncMVStmt stmt)
            throws AnalysisException, DdlException {
    }

    default void createMaterializedView(CreateMaterializedViewStatement statement) throws DdlException {
    }

    default void dropMaterializedView(DropMaterializedViewStmt stmt) throws DdlException, MetaNotFoundException {
    }

    default void alterMaterializedView(AlterMaterializedViewStmt stmt)
            throws DdlException, MetaNotFoundException, AnalysisException {
    }

    default String refreshMaterializedView(RefreshMaterializedViewStatement refreshMaterializedViewStatement)
            throws DdlException, MetaNotFoundException {
        return null;
    }

    default void cancelRefreshMaterializedView(CancelRefreshMaterializedViewStmt stmt)
            throws DdlException, MetaNotFoundException {
    }

    default void createView(ConnectContext context, CreateViewStmt stmt) throws DdlException {
        throw new StarRocksConnectorException("This connector doesn't support create view");
    }

    default void alterView(ConnectContext context, AlterViewStmt stmt) throws StarRocksException {
        throw new StarRocksConnectorException("This connector doesn't support alter view");
    }

    default CloudConfiguration getCloudConfiguration() {
        throw new StarRocksConnectorException("This connector doesn't support getting cloud configuration");
    }

    default Map<String, String> getCatalogProperties() {
        return Map.of();
    }

    default Set<DeleteFile> getDeleteFiles(IcebergTable icebergTable, Long snapshotId,
                                           ScalarOperator predicate, FileContent fileContent) {
        throw new StarRocksConnectorException("This connector doesn't support getting delete files");
    }

    default Procedure getProcedure(DatabaseTableName procedureName) {
        throw new StarRocksConnectorException("This connector doesn't support getting procedure");
    }

    default void shutdown() {
    }

    /**
     * Check if the delete can be performed using metadata operations only.
     * This is connector-specific optimization that allows deleting data by
     * dropping entire files or partitions without generating position delete files.
     *
     * @param table     The table to delete from
     * @param predicate The delete predicate in ScalarOperator form
     * @return true if metadata-level delete can be used, false otherwise
     */
    default boolean canDeleteUsingMetadata(Table table, ScalarOperator predicate) {
        return false;
    }

    /**
     * Execute metadata-level delete for the given table and predicate.
     * This method should only be called when canDeleteUsingMetadata returns true.
     *
     * @param table     The table to delete from
     * @param predicate The delete predicate in ScalarOperator form
     * @param context   The connect context for audit info
     */
    default void executeMetadataDelete(Table table, ScalarOperator predicate, ConnectContext context) {
        throw new UnsupportedOperationException("Metadata delete is not supported by this connector");
    }
}
