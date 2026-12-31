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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.util.concurrent.Striped;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.DeltaLakeTable;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.common.Config;
import com.starrocks.common.Pair;
import com.starrocks.common.profile.Timer;
import com.starrocks.common.profile.Tracers;
import com.starrocks.common.tvr.TvrTableDelta;
import com.starrocks.common.tvr.TvrVersionRange;
import com.starrocks.common.util.DebugUtil;
import com.starrocks.connector.ConnectorMetadata;
import com.starrocks.connector.ConnectorMetadataRequestContext;
import com.starrocks.connector.ConnectorProperties;
import com.starrocks.connector.GetRemoteFilesParams;
import com.starrocks.connector.HdfsEnvironment;
import com.starrocks.connector.MetastoreType;
import com.starrocks.connector.PartitionCastPredicatePruner;
import com.starrocks.connector.PartitionUtil;
import com.starrocks.connector.RemoteFileInfo;
import com.starrocks.connector.RemoteFileInfoSource;
import com.starrocks.connector.ScanBudgetSampler;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.hadoop.HadoopExt;
import com.starrocks.connector.statistics.ConnectorMetadataSummaryStore;
import com.starrocks.connector.statistics.IdentityPartitionCount;
import com.starrocks.connector.statistics.IdentityPartitionSource;
import com.starrocks.connector.statistics.IdentityPartitionSummary;
import com.starrocks.connector.statistics.SummaryLineage;
import com.starrocks.connector.statistics.TableChangesSince;
import com.starrocks.credential.CloudConfiguration;
import com.starrocks.metric.ConnectorMetricsMgr;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.ExternalScanPredicates;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsDeadline;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsPlan;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsReportKey;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsRequest;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsWork;
import com.starrocks.thrift.TDeltaLakeDataFile;
import com.starrocks.thrift.TSinkCommitInfo;
import com.starrocks.type.Type;
import io.delta.kernel.Snapshot;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.data.Row;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.expressions.Predicate;
import io.delta.kernel.internal.InternalScanFileUtils;
import io.delta.kernel.internal.ScanBuilderImpl;
import io.delta.kernel.internal.ScanImpl;
import io.delta.kernel.internal.SnapshotImpl;
import io.delta.kernel.internal.actions.DeletionVectorDescriptor;
import io.delta.kernel.internal.actions.Metadata;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterator;
import org.apache.hadoop.conf.Configuration;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.locks.Lock;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.stream.Collectors;

import static com.starrocks.common.profile.Tracers.Module.EXTERNAL;

public class DeltaLakeMetadata implements ConnectorMetadata {
    private static final Logger LOG = LogManager.getLogger(DeltaLakeMetadata.class);
    private final String catalogName;
    private final DeltaMetastoreOperations deltaOps;
    private final HdfsEnvironment hdfsEnvironment;
    private final DeltaLakeCacheUpdateProcessor cacheUpdateProcessor;
    private static final String WRITE_TYPE = ConnectorMetricsMgr.WRITE_TYPE_INSERT;
    // Serializes the commits of one table within this FE, so that they do not race each other for a log version.
    private static final Striped<Lock> COMMIT_LOCKS = Striped.lock(64);

    private final DeltaStatisticProvider statisticProvider = new DeltaStatisticProvider();
    private final ConnectorProperties properties;

    public DeltaLakeMetadata(HdfsEnvironment hdfsEnvironment, String catalogName, DeltaMetastoreOperations deltaOps,
                             DeltaLakeCacheUpdateProcessor cacheUpdateProcessor, ConnectorProperties properties) {
        this.hdfsEnvironment = hdfsEnvironment;
        this.catalogName = catalogName;
        this.deltaOps = deltaOps;
        this.cacheUpdateProcessor = cacheUpdateProcessor;
        this.properties = properties;
    }

    public String getCatalogName() {
        return catalogName;
    }

    @Override
    public Table.TableType getTableType() {
        return Table.TableType.DELTALAKE;
    }

    @Override
    public List<String> listDbNames(ConnectContext context) {
        return deltaOps.getAllDatabaseNames();
    }

    @Override
    public List<String> listTableNames(ConnectContext context, String dbName) {
        return deltaOps.getAllTableNames(dbName);
    }

    @Override
    public Database getDb(ConnectContext context, String dbName) {
        return deltaOps.getDb(dbName);
    }

    @Override
    public List<String> listPartitionNames(String databaseName, String tableName,
                                           ConnectorMetadataRequestContext requestContext) {
        return deltaOps.getPartitionKeys(databaseName, tableName);
    }

    // The files are listed for this call and not kept, as getRemoteFilesAsync streams them: a scan listed again lists
    // them again. The scan statistics read the same files on their own and keep only their aggregate.
    @Override
    public List<RemoteFileInfo> getRemoteFiles(Table table, GetRemoteFilesParams params) {
        List<RemoteFileInfo> files = new ArrayList<>();
        try (Timer ignored = Tracers.watchScope(Tracers.get(), EXTERNAL, "DELTA_LAKE.processSplit." + table.getName());
                CloseableIterator<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> iterator = scanFileTasks(table, params)) {
            while (iterator.hasNext()) {
                files.add(new DeltaRemoteFileInfo(iterator.next().first));
            }
        } catch (IOException e) {
            throw new StarRocksConnectorException("Failed to iter deltalake file scan iterator", e);
        }
        return files;
    }

    @Override
    public RemoteFileInfoSource getRemoteFilesAsync(Table table, GetRemoteFilesParams params) {
        return buildRemoteInfoSource(table, params);
    }

    @Override
    public Statistics getTableStatistics(OptimizerContext session, Table table, Map<ColumnRefOperator, Column> columns,
                                         List<PartitionKey> partitionKeys, ScalarOperator predicate, long limit,
                                         TvrVersionRange versionRange) {
        // The file-level statistics of a Delta scan are a ScanStatsPlan (planFileStatistics); without them the scan
        // has no estimate from table metadata, and the scan statistics policy gives it the default statistics.
        return null;
    }

    @Override
    public ScanStatsPlan planFileStatistics(ScanStatsRequest request) {
        if (!(request.table() instanceof DeltaLakeTable table)) {
            return null;
        }
        SnapshotImpl snapshot = (SnapshotImpl) table.getDeltaSnapshot();
        if (snapshot == null) {
            return null;
        }
        StructType schema = table.getDeltaMetadata().getSchema();
        DeltaUtils.checkProtocolAndMetadata(snapshot.getProtocol(), snapshot.getMetadata());
        boolean columnStatistics = request.session() != null
                && request.session().getSessionVariable().enableDeltaLakeColumnStatistics();
        Map<ColumnRefOperator, Column> columns = request.columns();
        List<ScalarOperator> conjuncts = Utils.extractConjuncts(request.predicate());
        List<ScalarOperator> partitionAccepted = acceptedConjuncts(table, conjuncts, false);
        List<ScalarOperator> dataAccepted = acceptedConjuncts(table, conjuncts, true).stream()
                .filter(conjunct -> !partitionAccepted.contains(conjunct)).collect(Collectors.toList());
        // Keyed by column names, not references: another scan of the same snapshot with the same predicate (a
        // self-join) reuses the collection, its report mapped onto its own conjuncts. Without column statistics only
        // the row count is collected, which no column changes; with them, the columns aggregated are part of the key.
        String cacheKey = statisticsCacheKey(table, snapshot.getVersion(), request.predicate(), columns.values(),
                columnStatistics);
        // The add files are read as a stream and folded as they come; their number is not known before the log is
        // read, so the deadline (not a predicted work value) bounds the collection.
        ScanStatsWork work = new ScanStatsWork(0, 0, false);
        // What the collected statistics report is mapped onto this request's conjuncts, whichever scan collected it:
        // a report that does not map (another scan's predicate) is not used.
        Function<Statistics, Statistics> requestView = collected -> {
            List<ScalarOperator> applied = ScanStatsReportKey.onConjuncts(collected.getAppliedConjuncts(), conjuncts);
            List<ScalarOperator> estimated =
                    ScanStatsReportKey.onConjuncts(collected.getEstimatedConjuncts(), conjuncts);
            if (applied == null || estimated == null) {
                return null;
            }
            return Statistics.buildFrom(columnStatistics
                            ? onColumnRefs(collected, columns)
                            : statisticProvider.getTableStatistics(schema,
                                    new DeltaLakeFileStats((long) collected.getOutputRowCount()), columns))
                    .setOutputRowCount(collected.getOutputRowCount())
                    .setAppliedConjuncts(applied).setEstimatedConjuncts(estimated).build();
        };
        List<ScalarOperator> accepted = new ArrayList<>(partitionAccepted);
        accepted.addAll(dataAccepted);
        return new ScanStatsPlan(cacheKey, work, accepted, dataAccepted,
                (deadline, interpolate) -> collectFileStatistics(table, schema, columns, partitionAccepted,
                        interpolate ? dataAccepted : List.of(), columnStatistics, deadline),
                requestView);
    }

    /**
     * The row count of a scan reading a whole version, over the partitions of the version's
     * {@link IdentityPartitionSummary} (the partition conjuncts every partition decides applied, the others left to
     * the optimizer). Without a published summary it asks for one to be built and counts meanwhile over the kept
     * summary of an earlier version at most {@link SummaryLineage#MAX_VERSIONS_BEHIND} behind (missing the rows
     * appended since, counting those removed since); without one either it returns null: the file-level source
     * (planFileStatistics) estimates the scan. Null too with
     * {@code enable_delta_lake_column_statistics}, whose column statistics the file-level source aggregates, for a
     * limit, and for a failure.
     */
    @Override
    public Statistics metadataCount(ScanStatsRequest request) {
        if (!(request.table() instanceof DeltaLakeTable table)
                || request.isIncrementalRead() || request.limit() >= 0
                || Config.delta_lake_scan_stats_planning_budget_ms == 0
                || (request.session() != null
                && request.session().getSessionVariable().enableDeltaLakeColumnStatistics())) {
            return null;
        }
        String trace = "DELTA_LAKE.metadataCount." + table.getName();
        try (Timer ignored = Tracers.watchScope(EXTERNAL, "DELTA_LAKE.metadataCount")) {
            Snapshot snapshot = table.getDeltaSnapshot();
            if (snapshot == null) {
                return null;
            }
            long version = snapshot.getVersion();
            String tableKey = partitionSummaryKey(table);
            if (tableKey == null) {
                return null;
            }
            // the commits between a kept summary's version and the one scanned are not read on the planning thread
            IdentityPartitionSource source = new IdentityPartitionSource(tableKey, version,
                    SummaryLineage.versionsBehind(), "Delta Lake table " + table.getCatalogDBName() + "."
                    + table.getCatalogTableName() + " version " + version, null,
                    () -> previous -> previous != null && previous.version() > version ? null
                            : buildPartitionSummary(table, version));
            return IdentityPartitionCount.countOrRequest(request, source,
                    Config.delta_lake_scan_stats_planning_budget_ms, trace);
        } catch (RuntimeException e) {
            LOG.warn("Failed to count Delta Lake rows from table metadata; using the other statistics sources", e);
            return null;
        }
    }

    @Override
    public long fileStatisticsBudgetMs(Table table) {
        return Config.delta_lake_scan_stats_planning_budget_ms;
    }

    // The key of a table's partition summary in the store: its identity, location and the id in its Delta log, so a
    // table created again at the same location does not take the summary of the one before; null without that id.
    public static String partitionSummaryKey(DeltaLakeTable table) {
        String deltaId = table.getDeltaMetadata() == null ? null : table.getDeltaMetadata().getId();
        return deltaId == null ? null : "delta:" + table.getUUID() + "|" + table.getTableLocation() + "|" + deltaId;
    }

    /**
     * The partitions of a version from its add files (the log replayed from its checkpoint), each partition's record
     * count summed from its add files' numRecords, less the rows its deletion vectors delete. An add file without
     * numRecords or a deletion vector without its cardinality fails the build (the store backs off), so the scan keeps
     * its other statistics. A
     * partition value is bound as PartitionCastPredicatePruner binds it for the scan.
     */
    @VisibleForTesting
    static IdentityPartitionSummary buildPartitionSummary(DeltaLakeTable table, long version) {
        List<String> partitionColumns = table.getPartitionColumnNames();
        Type[] types = new Type[partitionColumns.size()];
        for (int i = 0; i < types.length; i++) {
            Column column = table.getColumn(partitionColumns.get(i));
            types[i] = column == null ? null : column.getType();
        }
        IdentityPartitionSummary.Builder builder =
                new IdentityPartitionSummary.Builder(version, partitionColumns, () -> Thread.interrupted());
        // the add files read: the log does not count them before it is replayed, so they are bounded as they come
        long filesRead = 0;
        try (CloseableIterator<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> files =
                ((DeltaLakeEngine) table.getDeltaEngine()).withFileSystemAccess(
                        scanFiles(table, null, false, ScanStatsDeadline.NONE))) {
            while (files.hasNext()) {
                if (Thread.currentThread().isInterrupted()) {
                    throw new IllegalStateException("cancelled");
                }
                ConnectorMetadataSummaryStore.checkFilesToRead(++filesRead);
                FileScanTask task = files.next().first;
                ConstantOperator[] values = new ConstantOperator[types.length];
                for (int i = 0; i < types.length; i++) {
                    String raw = task.getPartitionValues().get(partitionColumns.get(i));
                    if (PartitionCastPredicatePruner.isNullPartitionValue(raw)) {
                        continue;
                    }
                    ConstantOperator value = types[i] == null ? null
                            : PartitionCastPredicatePruner.bindValue(types[i], raw);
                    values[i] = value == null ? IdentityPartitionSummary.UNBOUND : value;
                }
                // the rows a file records: a count estimated from its size would stand in for ANALYZE's rows
                if (task.isRecordsEstimated()) {
                    throw new IllegalStateException("an add file without its record count");
                }
                // the live rows: a deletion vector's rows subtracted, as partitionRowCounts does
                long rows = task.getRecords();
                if (task.getDv() != null) {
                    long cardinality = task.getDv().getCardinality();
                    if (cardinality < 0) {
                        throw new IllegalStateException("a deletion vector without its cardinality");
                    }
                    rows = Math.max(0, rows - cardinality);
                }
                builder.add(values, rows, 1);
            }
        } catch (IOException e) {
            throw new StarRocksConnectorException("Failed to build the Delta Lake partition summary", e);
        }
        return builder.build();
    }

    /**
     * The conjuncts of {@code predicate} a count of the scan's files accepts: those on partition columns it keeps
     * whole partitions with, and those on data columns it interpolates by each file's min/max (DeltaLakeRangeFraction).
     */
    @VisibleForTesting
    public static List<ScalarOperator> acceptedConjuncts(DeltaLakeTable table, ScalarOperator predicate) {
        List<ScalarOperator> conjuncts = Utils.extractConjuncts(predicate);
        List<ScalarOperator> accepted = acceptedConjuncts(table, conjuncts, false);
        acceptedConjuncts(table, conjuncts, true).stream().filter(conjunct -> !accepted.contains(conjunct))
                .forEach(accepted::add);
        return accepted;
    }

    /**
     * The conjuncts a count of the scan's files can keep its promise on (the accept protocol): the count includes
     * exactly the rows of the files they keep.
     * <ul>
     *   <li>{@code dataColumns} false: the conjuncts on partition columns the kernel predicate takes whole. Delta
     *       partitioning is identity, so the kernel keeps whole partitions; the converter may take only one side of
     *       an AND, which keeps more partitions than the conjunct. A cast of a string partition column (the scan
     *       evaluates it on each file's partition value, keeping a file it cannot fold) and a partition expression
     *       the kernel cannot take are left to the optimizer.</li>
     *   <li>{@code dataColumns} true: the comparisons of a data column with a constant that the kernel predicate
     *       takes and DeltaLakeRangeFraction interpolates by each file's min/max.</li>
     * </ul>
     */
    private static List<ScalarOperator> acceptedConjuncts(DeltaLakeTable table, List<ScalarOperator> conjuncts,
                                                          boolean dataColumns) {
        Metadata metadata = table.getDeltaMetadata();
        Set<String> partitionColumns = new HashSet<>();
        metadata.getPartitionColNames().forEach(name -> partitionColumns.add(name.toLowerCase(Locale.ROOT)));
        ScalarOperationToDeltaLakeExpr.DeltaLakeContext context =
                new ScalarOperationToDeltaLakeExpr.DeltaLakeContext(metadata.getSchema(),
                        metadata.getPartitionColNames());
        ScalarOperationToDeltaLakeExpr converter = new ScalarOperationToDeltaLakeExpr();
        return conjuncts.stream()
                .filter(conjunct -> dataColumns
                        ? DeltaLakeRangeFraction.interpolableColumn(conjunct, metadata.getSchema(),
                                metadata.getPartitionColNames()) != null
                        : ExternalScanPredicates.onlyOnColumns(conjunct, partitionColumns)
                                && !ExternalScanPredicates.containsStringToTemporalCast(conjunct))
                .filter(conjunct -> ExternalScanPredicates.convertsWhole(conjunct,
                        expression -> converter.canConvert(expression, context)))
                .collect(Collectors.toCollection(ArrayList::new));
    }

    // The statistics of the add files the count keeps: the row count alone, or with the columns aggregated, when the
    // session asks for column statistics; they report the conjuncts the count accepted. A file without the min/max
    // the data conjuncts are interpolated by declines that count, and the files are counted again with the partition
    // conjuncts only. Null when the deadline passed first.
    private Statistics collectFileStatistics(DeltaLakeTable table, StructType schema,
                                             Map<ColumnRefOperator, Column> columns,
                                             List<ScalarOperator> partitionAccepted,
                                             List<ScalarOperator> dataAccepted,
                                             boolean columnStatistics, ScanStatsDeadline deadline) {
        // The timer the TRACE TIMER profile shows for a real collection; a cached one returns before this is called.
        String traceLabel = columnStatistics ? "DELTA_LAKE.getTableStatistics." + table.getName()
                : "DELTA_LAKE.getCardinalityStats." + table.getName();
        try (Timer ignored = Tracers.watchScope(EXTERNAL, traceLabel)) {
            FileCount count = countFiles(table, columns, partitionAccepted, dataAccepted, columnStatistics, deadline);
            if (count == FileCount.NO_BOUNDS) {
                Tracers.record(EXTERNAL, "DELTA_LAKE.fileStats." + table.getName(),
                        "declined: a file without the min/max of an accepted data column; counted by partition");
                count = countFiles(table, columns, partitionAccepted, List.of(), columnStatistics, deadline);
            }
            if (count == null || count == FileCount.NO_BOUNDS) {
                return null;
            }
            Statistics.Builder builder = columnStatistics
                    ? Statistics.buildFrom(statisticProvider.getTableStatistics(schema, count.stats,
                            namedColumns(columns)))
                    : Statistics.builder().setStatsSource(Statistics.StatsSource.TABLE_METADATA);
            return builder.setOutputRowCount(count.rows)
                    .setAppliedConjuncts(count.accepted)
                    .setEstimatedConjuncts(count.interpolated).build();
        }
    }

    // The scan's columns on references named after them, so a collection can be reused by another scan.
    private static Map<ColumnRefOperator, Column> namedColumns(Map<ColumnRefOperator, Column> columns) {
        Map<String, Column> distinct = new LinkedHashMap<>();
        columns.values().forEach(column -> distinct.putIfAbsent(column.getName(), column));
        Map<ColumnRefOperator, Column> named = new HashMap<>();
        int id = 0;
        for (Column column : distinct.values()) {
            named.put(new ColumnRefOperator(id++, column.getType(), column.getName(), column.isAllowNull()), column);
        }
        return named;
    }

    @VisibleForTesting
    static String statisticsCacheKey(DeltaLakeTable table, long version, ScalarOperator predicate,
                                     Collection<Column> columns, boolean columnStatistics) {
        return table.getCatalogName() + "." + table.getCatalogDBName() + "." + table.getCatalogTableName() + "@"
                + version + "|" + ScanStatsReportKey.print(predicate) + "|"
                + (columnStatistics ? "columns|" + columns.stream().map(Column::getName).distinct().sorted()
                .map(name -> name.length() + ":" + name).collect(Collectors.joining(",")) : "rows");
    }

    // `statistics`, whose column references are named after their columns, on the scan's own references
    private static Statistics onColumnRefs(Statistics statistics, Map<ColumnRefOperator, Column> columns) {
        Map<String, ColumnStatistic> byName = new HashMap<>();
        statistics.getColumnStatistics().forEach((ref, statistic) -> byName.putIfAbsent(ref.getName(), statistic));
        Statistics.Builder builder = Statistics.builder()
                .setOutputRowCount(statistics.getOutputRowCount())
                .setStatsSource(statistics.getStatsSource());
        columns.forEach((ref, column) ->
                builder.addColumnStatistic(ref, byName.getOrDefault(column.getName(), ColumnStatistic.unknown())));
        return builder.build();
    }

    // One count of the scan's files with its accepted conjuncts.
    private static final class FileCount {
        // the count declined: a file has no min/max to interpolate an accepted data conjunct by
        static final FileCount NO_BOUNDS = new FileCount(null, 0, List.of(), List.of());

        final DeltaLakeFileStats stats;
        final double rows;
        final List<ScalarOperator> accepted;
        // the accepted data conjuncts a file was kept in part by
        final List<ScalarOperator> interpolated;

        FileCount(DeltaLakeFileStats stats, double rows, List<ScalarOperator> accepted,
                  List<ScalarOperator> interpolated) {
            this.stats = stats;
            this.rows = rows;
            this.accepted = accepted;
            this.interpolated = interpolated;
        }
    }

    // The files the kernel keeps with the accepted conjuncts only, folded into one aggregate as they are read; none
    // of them is kept. A file a data conjunct keeps in part counts the share of its rows DeltaLakeRangeFraction
    // estimates (its column statistics count whole). NO_BOUNDS when a file has no min/max to interpolate by; null
    // when the deadline passed first.
    private FileCount countFiles(DeltaLakeTable table, Map<ColumnRefOperator, Column> columns,
                                 List<ScalarOperator> partitionAccepted, List<ScalarOperator> dataAccepted,
                                 boolean columnStatistics, ScanStatsDeadline deadline) {
        Metadata metadata = table.getDeltaMetadata();
        DeltaLakeEngine engine = (DeltaLakeEngine) table.getDeltaEngine();
        StructType schema = metadata.getSchema();
        Set<String> partitionColumns = metadata.getPartitionColNames();
        // Only columns the Delta log schema knows: a hidden meta column such as _file has no Delta stats.
        List<String> fieldNames = columns.values().stream().map(Column::getName)
                .filter(column -> schema.indexOf(column) >= 0).collect(Collectors.toList());
        Set<String> nonPartitionPrimitiveColumns = fieldNames.stream()
                .filter(column -> DeltaDataType.canUseStatsType(schema.get(column).getDataType())
                        && !partitionColumns.contains(column))
                .collect(Collectors.toSet());
        Set<String> partitionPrimitiveColumns = fieldNames.stream()
                .filter(column -> DeltaDataType.canUseStatsType(schema.get(column).getDataType())
                        && partitionColumns.contains(column))
                .collect(Collectors.toSet());

        List<ScalarOperator> accepted = new ArrayList<>(partitionAccepted);
        accepted.addAll(dataAccepted);
        Predicate kernelPredicate = new ScalarOperationToDeltaLakeExpr().convert(accepted,
                new ScalarOperationToDeltaLakeExpr.DeltaLakeContext(schema, partitionColumns));
        DeltaLakeRangeFraction fraction = dataAccepted.isEmpty() ? null
                : DeltaLakeRangeFraction.of(dataAccepted, schema);
        Set<String> interpolatedColumns = new HashSet<>();
        double rows = 0;
        boolean kept = false;
        DeltaLakeFileStats stats = null;
        // the iterator stops at the deadline itself: it may read many files before it returns one that matches
        try (CloseableIterator<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> iterator =
                engine.withFileSystemAccess(scanFiles(table, kernelPredicate,
                        columnStatistics || fraction != null, deadline))) {
            while (iterator.hasNext()) {
                Pair<FileScanTask, DeltaLakeAddFileStatsSerDe> pair = iterator.next();
                double share = 1;
                if (fraction != null) {
                    share = fraction.of(pair.second);
                    if (Double.isNaN(share)) {
                        return FileCount.NO_BOUNDS;
                    }
                    if (share < 1) {
                        interpolatedColumns.addAll(fraction.columns());
                    }
                }
                rows += share * pair.first.getRecords();
                kept |= share > 0 && pair.first.getRecords() > 0;
                if (columnStatistics) {
                    stats = statisticProvider.accumulate(stats, table, pair.first, pair.second,
                            nonPartitionPrimitiveColumns, partitionPrimitiveColumns);
                }
            }
        } catch (DeadlinePassed e) {
            return null;
        } catch (IOException e) {
            throw new StarRocksConnectorException("Failed to iter deltalake file scan iterator", e);
        }
        if (deadline.passed()) {
            return null;
        }
        List<ScalarOperator> interpolated = dataAccepted.stream()
                .filter(conjunct -> interpolatedColumns.contains(
                        DeltaLakeRangeFraction.interpolableColumn(conjunct, schema, partitionColumns)))
                .collect(Collectors.toList());
        // a file kept in part keeps at least a row
        return new FileCount(stats == null ? new DeltaLakeFileStats(0) : stats, kept ? Math.max(rows, 1) : rows,
                accepted, interpolated);
    }

    // Thrown by a file iterator whose deadline passed; the iterator is closed on the way out.
    private static final class DeadlinePassed extends RuntimeException {
        DeadlinePassed() {
            super("the Delta Lake statistics deadline passed", null, false, false);
        }
    }

    CloseableIterator<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> buildFileScanTaskIterator(
            Table table, ScalarOperator operator, boolean enableCollectColumnStats) {
        return buildFileScanTaskIterator(table, operator, enableCollectColumnStats, ScanStatsDeadline.NONE, true);
    }

    // The scan's files: pruned with every conjunct the kernel predicate takes, the preimages of function predicates,
    // and the partition conjuncts it cannot express, evaluated on each file's partition values
    // (ExternalScanPredicates.splitPartitionResidual). The statistics count with their accepted conjuncts only
    // (countFiles), not through this method.
    // `deadline`: checked before each batch and each file read, past it the iterator throws DeadlinePassed.
    // `partitionExpressionResidual`: also prune with the partition expressions the kernel predicate cannot express.
    private CloseableIterator<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> buildFileScanTaskIterator(
            Table table, ScalarOperator operator, boolean enableCollectColumnStats, ScanStatsDeadline deadline,
            boolean partitionExpressionResidual) {
        DeltaLakeTable deltaLakeTable = (DeltaLakeTable) table;
        Metadata metadata = deltaLakeTable.getDeltaMetadata();
        DeltaLakeEngine engine = (DeltaLakeEngine) deltaLakeTable.getDeltaEngine();

        StructType schema = metadata.getSchema();
        Set<String> partitionColumns = metadata.getPartitionColNames();

        List<ScalarOperator> scalarOperators = Utils.extractConjuncts(operator);
        // Cast-on-string-partition conjuncts (e.g. CAST(c AS DATETIME) = <ts>) are unwrapped by
        // ScalarOperationToDeltaLakeExpr into a string-domain comparison, which never equals a 'yyyy-MM-dd'
        // partition value and would prune every file (wrong empty result / under-estimated cardinality). Keep them
        // out of the pushed predicate and evaluate them StarRocks-side against each file's partition values below.
        // So are the conjuncts on partition columns the kernel predicate cannot express, e.g.
        // CAST(concat(year, month, day) AS INT) = 20260901, which the converter would otherwise drop.
        ScalarOperationToDeltaLakeExpr.DeltaLakeContext deltaLakeContext =
                new ScalarOperationToDeltaLakeExpr.DeltaLakeContext(schema, partitionColumns);
        ScalarOperationToDeltaLakeExpr converter = new ScalarOperationToDeltaLakeExpr();
        ExternalScanPredicates.PartitionResidual residual = ExternalScanPredicates.splitPartitionResidual(
                ExternalScanPredicates.Connector.DELTA_LAKE, scalarOperators,
                identityStringPartitionColumns(deltaLakeTable, partitionColumns),
                partitionExpressionResidual ? identityPartitionColumns(deltaLakeTable, partitionColumns) : Set.of(),
                conjunct -> converter.canConvert(conjunct, deltaLakeContext));
        List<ScalarOperator> pushable = residual.pushable;
        // column predicates implied by function predicates (year(c) = 2024 -> c >= ... and c < ...), so the kernel
        // skips files on them
        List<ScalarOperator> preimages = DeltaLakePreimagePredicates.forFileSkipping(pushable, schema);
        if (!preimages.isEmpty()) {
            pushable = new ArrayList<>(pushable);
            pushable.addAll(preimages);
        }
        Predicate deltaLakePredicate = converter.convert(pushable, deltaLakeContext);

        CloseableIterator<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> baseIterator =
                scanFiles(table, deltaLakePredicate, enableCollectColumnStats, deadline);

        if (residual.residual.isEmpty()) {
            return engine.withFileSystemAccess(baseIterator);
        }
        // Evaluate the cast-on-string-partition residual StarRocks-side: keep a file unless its partition value
        // provably cannot satisfy the residual (partitionMayMatch drops only on a definitive false), consistent
        // with the backend filter and never dropping a possibly-matching file.
        PartitionCastPredicatePruner.ResidualMatcher matcher =
                new PartitionCastPredicatePruner.ResidualMatcher(residual.residual);
        return engine.withFileSystemAccess(new CloseableIterator<>() {
            Pair<FileScanTask, DeltaLakeAddFileStatsSerDe> nextMatch = null;
            boolean finished = false;

            @Override
            public boolean hasNext() {
                advance();
                return nextMatch != null;
            }

            @Override
            public Pair<FileScanTask, DeltaLakeAddFileStatsSerDe> next() {
                advance();
                if (nextMatch == null) {
                    throw new java.util.NoSuchElementException();
                }
                Pair<FileScanTask, DeltaLakeAddFileStatsSerDe> result = nextMatch;
                nextMatch = null;
                return result;
            }

            private void advance() {
                if (nextMatch != null || finished) {
                    return;
                }
                // the base iterator checks the deadline before each candidate it reads
                while (baseIterator.hasNext()) {
                    Pair<FileScanTask, DeltaLakeAddFileStatsSerDe> candidate = baseIterator.next();
                    if (matcher.mayMatch(candidate.first.getPartitionValues())) {
                        nextMatch = candidate;
                        return;
                    }
                }
                finished = true;
            }

            @Override
            public void close() {
                try {
                    baseIterator.close();
                } catch (IOException e) {
                    LOG.error("Failed to close delta lake scan file iterator", e);
                }
            }
        });
    }


    // The add files the kernel keeps with `deltaLakePredicate`, as file scan tasks with their stats when
    // `needStats`. `deadline`: checked before each batch and each file read, past it the iterator throws
    // DeadlinePassed. The caller wraps it with the engine's file system access.
    private static CloseableIterator<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> scanFiles(
            Table table, Predicate deltaLakePredicate, boolean needStats, ScanStatsDeadline deadline) {
        DeltaLakeTable deltaLakeTable = (DeltaLakeTable) table;
        Metadata metadata = deltaLakeTable.getDeltaMetadata();
        DeltaLakeEngine engine = (DeltaLakeEngine) deltaLakeTable.getDeltaEngine();
        SnapshotImpl snapshot = (SnapshotImpl) deltaLakeTable.getDeltaSnapshot();
        ScanBuilderImpl scanBuilder = (ScanBuilderImpl) snapshot.getScanBuilder();
        ScanImpl scan = (ScanImpl) (deltaLakePredicate == null ? scanBuilder.build()
                : scanBuilder.withFilter(deltaLakePredicate).build());
        long estimateRowSize = defaultRowSize(table);
        return new CloseableIterator<>() {
            CloseableIterator<FilteredColumnarBatch> scanFilesAsBatches;
            CloseableIterator<Row> scanFileRows;
            ScanFileUtils.RowContext rowContext;
            boolean hasMore = true;

            @Override
            public boolean hasNext() {
                if (hasMore) {
                    ensureOpen();
                }
                return hasMore;
            }

            @Override
            public Pair<FileScanTask, DeltaLakeAddFileStatsSerDe> next() {
                ensureOpen();
                checkDeadline();
                Row scanFileRow = scanFileRows.next();

                DeletionVectorDescriptor dv = InternalScanFileUtils.getDeletionVectorDescriptorFromRow(scanFileRow);
                if (rowContext == null) {
                    rowContext = new ScanFileUtils.RowContext(metadata);
                }
                return ScanFileUtils.convertFromRowToFileScanTask(needStats, scanFileRow, rowContext,
                        estimateRowSize, dv);
            }

            private void checkDeadline() {
                if (deadline.passed()) {
                    throw new DeadlinePassed();
                }
            }

            private void ensureOpen() {
                try {
                    if (scanFilesAsBatches == null) {
                        checkDeadline();
                        scanFilesAsBatches = scan.getScanFiles(engine, true);
                    }
                    while (scanFileRows == null || !scanFileRows.hasNext()) {
                        checkDeadline();
                        if (!scanFilesAsBatches.hasNext()) {
                            scanFilesAsBatches.close();
                            hasMore = false;
                            break;
                        }
                        if (scanFileRows != null) {
                            scanFileRows.close();
                        }
                        FilteredColumnarBatch scanFileBatch = scanFilesAsBatches.next();
                        scanFileRows = scanFileBatch.getRows();
                    }
                } catch (IOException e) {
                    LOG.error("Failed to get delta lake scan files", e);
                    throw new StarRocksConnectorException("Failed to get delta lake scan files", e);
                }
            }

            @Override
            public void close() {
                try {
                    if (scanFileRows != null) {
                        scanFileRows.close();
                    }
                } catch (Exception ignored) {
                }
                try {
                    if (scanFilesAsBatches != null) {
                        scanFilesAsBatches.close();
                    }
                } catch (Exception ignored) {
                } finally {
                    scanFileRows = null;
                    scanFilesAsBatches = null;
                    hasMore = false;
                }
            }
        };
    }

    // Partition columns of string type. Delta partitioning is always identity, so every string partition column is
    // an identity string partition column for ExternalScanPredicates.splitStringPartitionCast. Also used by the
    // scan statistics to tell which conjuncts this residual prunes.
    public static Set<String> identityStringPartitionColumns(DeltaLakeTable table, Set<String> partitionColumns) {
        return partitionColumnsOfType(table, partitionColumns, Type::isStringType);
    }

    // Partition columns whose partition value PartitionCastPredicatePruner binds to a typed constant (lower-cased),
    // for ExternalScanPredicates.splitPartitionResidual.
    static Set<String> identityPartitionColumns(DeltaLakeTable table, Set<String> partitionColumns) {
        return partitionColumnsOfType(table, partitionColumns, PartitionCastPredicatePruner::isBindableType);
    }

    private static Set<String> partitionColumnsOfType(DeltaLakeTable table, Set<String> partitionColumns,
                                                      java.util.function.Predicate<Type> typeFilter) {
        Set<String> lowerPartitionColumns = new HashSet<>();
        for (String name : partitionColumns) {
            lowerPartitionColumns.add(name.toLowerCase(Locale.ROOT));
        }
        Set<String> result = new HashSet<>();
        for (Column column : table.getColumns()) {
            if (lowerPartitionColumns.contains(column.getName().toLowerCase(Locale.ROOT))
                    && typeFilter.test(column.getType())) {
                result.add(column.getName().toLowerCase(Locale.ROOT));
            }
        }
        return result;
    }

    // Bytes per visible column of a row, for an add-file without numRecords. Hidden meta columns are not read.
    static long defaultRowSize(Table table) {
        if (table instanceof DeltaLakeTable deltaTable) {
            return deltaTable.getRowSizeForEstimation();
        }
        return table.getFullVisibleSchema().stream().mapToInt(column -> column.getType().getTypeSize()).sum();
    }

    // Per-partition live row counts from the transaction log's add-files, for bounded-cost ANALYZE extrapolation.
    // Only add-files with an explicit numRecords (minus their deletion vector cardinality) contribute: a partition
    // holding an add-file whose row count would have to be estimated from bytes is left out, because an estimate
    // cannot be a fallback total (it could exceed the exact rows a full scan reports). Returns an empty map when
    // maxFiles / deadlineMillis / cancelled ends the scan early, since a partial scan cannot give a partition total.
    public static Map<String, Long> partitionRowCounts(DeltaLakeTable table) {
        return partitionRowCounts(table, 0, 0, null);
    }

    public static Map<String, Long> partitionRowCounts(DeltaLakeTable table, long maxFiles, long deadlineMillis,
                                                        BooleanSupplier cancelled) {
        List<String> partitionColumns = table.getPartitionColumnNames();
        Map<String, long[]> perPartition = new HashMap<>(); // partition -> {rows, exact(1) / unknown(0)}
        long seen = 0;
        CloseableIterator<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> files =
                ((DeltaLakeEngine) table.getDeltaEngine()).withFileSystemAccess(
                        scanFiles(table, null, false, ScanStatsDeadline.NONE));
        try (files) {
            while (files.hasNext()) {
                if (cancelled != null && cancelled.getAsBoolean()) {
                    LOG.info("[ExternalStats] Delta partition row-count scan stopped early | table={} files={} " +
                            "reason=cancelled", table.getName(), seen);
                    return Collections.emptyMap();
                }
                if (deadlineMillis > 0 && System.currentTimeMillis() > deadlineMillis) {
                    LOG.info("[ExternalStats] Delta partition row-count scan stopped early | table={} files={} " +
                            "reason=deadline", table.getName(), seen);
                    return Collections.emptyMap();
                }
                if (maxFiles > 0 && seen >= maxFiles) {
                    LOG.info("[ExternalStats] Delta partition row-count scan stopped early | table={} files={} " +
                            "reason=maxFiles", table.getName(), seen);
                    return Collections.emptyMap();
                }
                seen++;
                FileScanTask task = files.next().first;
                String partitionName;
                if (partitionColumns.isEmpty()) {
                    partitionName = table.getName();
                } else {
                    List<String> values = new ArrayList<>(partitionColumns.size());
                    for (String column : partitionColumns) {
                        values.add(task.getPartitionValues().get(column));
                    }
                    partitionName = PartitionUtil.toHivePartitionName(partitionColumns, values);
                }
                long[] agg = perPartition.computeIfAbsent(partitionName, key -> new long[] {0, 1});
                if (task.isRecordsEstimated()) {
                    agg[1] = 0;
                    continue;
                }
                long rows = task.getRecords();
                if (task.getDv() != null) {
                    long cardinality = task.getDv().getCardinality();
                    if (cardinality < 0) {
                        agg[1] = 0;
                        continue;
                    }
                    if (cardinality > 0) {
                        rows = Math.max(0, rows - cardinality);
                    }
                }
                agg[0] += Math.max(0, rows);
            }
        } catch (IOException e) {
            throw new StarRocksConnectorException("Failed to collect Delta Lake partition row counts", e);
        }
        Map<String, Long> counts = new HashMap<>();
        for (Map.Entry<String, long[]> entry : perPartition.entrySet()) {
            if (entry.getValue()[1] == 1) {
                counts.put(entry.getKey(), entry.getValue()[0]);
            }
        }
        return counts;
    }

    // The files of a remote-files request, with the bounded-cost statistics-scan budget applied when the request
    // carries one. Shared with a governed catalog's enumeration.
    protected CloseableIterator<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> scanFileTasks(Table table,
                                                                                              GetRemoteFilesParams params) {
        CloseableIterator<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> iterator =
                buildFileScanTaskIterator(table, params.getPredicate(), params.isEnableColumnStats());
        return maybeApplyScanBudget(iterator, table, params);
    }

    private CloseableIterator<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> maybeApplyScanBudget(
            CloseableIterator<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> delegate, Table table,
            GetRemoteFilesParams params) {
        if (params == null || !params.hasScanBudget()) {
            return delegate;
        }
        long rowSize = Math.max(1, defaultRowSize(table));
        long filesCap = params.getScanFilesCap();
        return boundedFileScanTaskIterator(delegate, rowSize, params.getScanBytesCap(), filesCap,
                params.getScanRowsCap(), ScanBudgetSampler.maxEnumeratedFiles(filesCap,
                        Config.connector_table_analyze_sample_enumeration_ratio));
    }

    // Package-private for unit testing. Wraps a delta file-scan-task iterator with the bounded-cost
    // statistics-scan budget through the connector-neutral sampler (ScanBudgetSampler).
    static CloseableIterator<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> boundedFileScanTaskIterator(
            CloseableIterator<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> delegate, long rowSize,
            long bytesCap, long filesCap, long rowsCap, long maxEnumerated) {
        ScanBudgetSampler.CloseableTaskIterator<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> iterator =
                ScanBudgetSampler.boundedIterator(skipEmptyTasks(delegate), taskView(rowSize), bytesCap, filesCap,
                        rowsCap, maxEnumerated);
        return new CloseableIterator<>() {
            @Override
            public boolean hasNext() {
                return iterator.hasNext();
            }

            @Override
            public Pair<FileScanTask, DeltaLakeAddFileStatsSerDe> next() {
                return iterator.next();
            }

            @Override
            public void close() {
                iterator.close();
            }
        };
    }

    // Package-private for unit testing. Picks the statistics sample under the bounded-cost scan budget.
    @VisibleForTesting
    static List<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> pickSampleTasks(
            Iterator<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> tasks, long rowSize, long bytesCap,
            long filesCap, long rowsCap, long maxEnumerated) {
        return ScanBudgetSampler.pickSampleTasks(tasks, taskView(rowSize), bytesCap, filesCap, rowsCap, maxEnumerated);
    }

    private static Function<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>, ScanBudgetSampler.Task> taskView(
            long rowSize) {
        return pair -> {
            FileScanTask task = pair.first;
            long bytes = task.getFileSize();
            long rows;
            if (task.isRecordsEstimated()) {
                // An add-file without numRecords: estimate by the row width, the same fallback the scan uses.
                // A non-empty file costs at least one row so a rows-only cap still binds on tiny files.
                rows = bytes > 0 ? Math.max(1, bytes / Math.max(1, rowSize)) : 0;
            } else {
                rows = task.getRecords();
                if (task.getDv() != null && task.getDv().getCardinality() > 0) {
                    rows = Math.max(0, rows - task.getDv().getCardinality());
                }
            }
            return new ScanBudgetSampler.Task(sampleHash(task), bytes, Math.max(0, rows));
        };
    }

    // Drops add-files that provably hold no live rows before the statistics sample picks among them, so a very
    // small files cap cannot select only empty files and collect a zero-row sample from a non-empty partition.
    private static CloseableIterator<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> skipEmptyTasks(
            CloseableIterator<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> delegate) {
        return new CloseableIterator<>() {
            private Pair<FileScanTask, DeltaLakeAddFileStatsSerDe> next;
            private boolean finished;

            private void advance() {
                while (next == null && !finished) {
                    if (!delegate.hasNext()) {
                        finished = true;
                        break;
                    }
                    Pair<FileScanTask, DeltaLakeAddFileStatsSerDe> candidate = delegate.next();
                    if (!isEmptyForStatistics(candidate.first)) {
                        next = candidate;
                    }
                }
            }

            @Override
            public boolean hasNext() {
                advance();
                return next != null;
            }

            @Override
            public Pair<FileScanTask, DeltaLakeAddFileStatsSerDe> next() {
                advance();
                if (next == null) {
                    throw new NoSuchElementException();
                }
                Pair<FileScanTask, DeltaLakeAddFileStatsSerDe> result = next;
                next = null;
                return result;
            }

            @Override
            public void close() throws IOException {
                delegate.close();
            }
        };
    }

    private static boolean isEmptyForStatistics(FileScanTask task) {
        if (task.isRecordsEstimated()) {
            return task.getFileSize() <= 0;
        }
        long rows = task.getRecords();
        if (task.getDv() != null && task.getDv().getCardinality() > 0) {
            rows = Math.max(0, rows - task.getDv().getCardinality());
        }
        return rows <= 0;
    }

    @VisibleForTesting
    static long sampleHash(FileScanTask task) {
        return ScanBudgetSampler.sampleHash(task.getFileStatus().getPath(), 0);
    }

    private RemoteFileInfoSource buildRemoteInfoSource(Table table, GetRemoteFilesParams params) {
        CloseableIterator<Pair<FileScanTask, DeltaLakeAddFileStatsSerDe>> iterator = scanFileTasks(table, params);
        return new RemoteFileInfoSource() {
            @Override
            public RemoteFileInfo getOutput() {
                Pair<FileScanTask, DeltaLakeAddFileStatsSerDe> pair = iterator.next();
                return new DeltaRemoteFileInfo(pair.first);
            }

            @Override
            public boolean hasMoreOutput() {
                return iterator.hasNext();
            }

            @Override
            public void close() {
                try {
                    iterator.close();
                } catch (Exception ignored) {
                }
            }
        };
    }

    @Override
    public Table getTable(ConnectContext context, String dbName, String tblName) {
        try {
            return deltaOps.getTable(dbName, tblName);
        } catch (Exception e) {
            LOG.error("Failed to get deltalake table {}.{}.{}", catalogName, dbName, tblName, e);
            throw new StarRocksConnectorException(
                    String.format("Failed to get Delta Lake table %s.%s.%s", catalogName, dbName, tblName), e);
        }
    }

    @Override
    public boolean tableExists(ConnectContext context, String dbName, String tblName) {
        return deltaOps.tableExists(dbName, tblName);
    }

    @Override
    public CloudConfiguration getCloudConfiguration() {
        return hdfsEnvironment.getCloudConfiguration();
    }

    public MetastoreType getMetastoreType() {
        return deltaOps.getMetastoreType();
    }

    @Override
    public void refreshTable(String srDbName, Table table, List<String> partitionNames, boolean onlyCachedPartitions) {
        if (cacheUpdateProcessor != null) {
            cacheUpdateProcessor.refreshTable(srDbName, table, onlyCachedPartitions);
        }
    }

    @Override
    public boolean supportsRefreshTableByName() {
        return getMetastoreType() == MetastoreType.FILESYSTEM;
    }

    @Override
    public boolean refreshTableByName(String dbName, String tableName) {
        if (!supportsRefreshTableByName()) {
            return false;
        }
        if (cacheUpdateProcessor != null) {
            return cacheUpdateProcessor.refreshDeletedTable(dbName, tableName);
        }
        // Without the catalog-level cache nothing outlives a statement, so a deleted table has nothing to drop.
        return !deltaOps.tableExists(dbName, tableName);
    }

    /**
     * Drops this table's snapshot from both cache levels instead of reloading it, with no remote I/O and without the
     * catalog's per-table refresh lock: the planner's next getTable then loads the latest snapshot. A refresh would
     * read the Delta log under that lock, so concurrent INSERTs reading the same source would queue behind it.
     */
    @Override
    public void invalidateTableForRead(String srDbName, Table table) {
        invalidateCachedTable(table.getCatalogDBName(), table.getCatalogTableName());
    }

    // Also what another FE runs when it is told that this table was committed to.
    @Override
    public void invalidateCachedTable(String dbName, String tableName) {
        deltaOps.invalidateTable(dbName, tableName);
        if (cacheUpdateProcessor != null) {
            cacheUpdateProcessor.invalidateTable(dbName, tableName);
        }
    }

    // From the commit files the table's snapshot was built from (those after its last checkpoint): see
    // DeltaLakeChangesSinceAnalyze. The scan reads the table's own snapshot, so an incremental read is not told.
    @Override
    public TableChangesSince getChangesSinceAnalyze(Table table, TvrVersionRange version, long analyzedAtMillis) {
        if (!(table instanceof DeltaLakeTable deltaTable)
                || (version instanceof TvrTableDelta && version.start() != null && version.start().isPresent())
                || !(deltaTable.getDeltaSnapshot() instanceof SnapshotImpl snapshot)
                || deltaTable.getDeltaEngine() == null) {
            return TableChangesSince.UNKNOWN;
        }
        try {
            return DeltaLakeChangesSinceAnalyze.since(deltaTable.getDeltaEngine(),
                    snapshot.getLogSegment().getDeltas(), analyzedAtMillis);
        } catch (Exception e) {
            LOG.debug("Failed to read the changes of {} since ANALYZE", table.getName(), e);
            return TableChangesSince.UNKNOWN;
        }
    }

    /**
     * Appends the data files the INSERT wrote to the Delta log with one Delta Kernel commit on the snapshot the
     * statement was planned on. When the commit fails the data files are deleted by {@link #abortSink}, except when its
     * outcome is unknown: then the log may reference them, and they are kept.
     */
    @Override
    public void finishSink(String dbName, String tableName, List<TSinkCommitInfo> commitInfos, String branch,
                           Object extra, ConnectContext context) {
        if (!(extra instanceof DeltaLakeSinkExtra sinkExtra)) {
            throw new StarRocksConnectorException("The Delta Lake sink did not hand over its write context");
        }
        List<TDeltaLakeDataFile> files = new ArrayList<>();
        if (commitInfos != null) {
            for (TSinkCommitInfo commitInfo : commitInfos) {
                if (commitInfo.isSetDelta_lake_data_file()) {
                    files.add(commitInfo.getDelta_lake_data_file());
                }
            }
        }
        if (files.isEmpty()) {
            // Nothing to commit; the write still finished.
            ConnectorMetricsMgr.increaseWriteTotalSuccess(ConnectorMetricsMgr.CONNECTOR_DELTALAKE, WRITE_TYPE);
            return;
        }

        String tableId = catalogName + "." + dbName + "." + tableName;
        String outcome = "FAILED";
        long startMs = System.currentTimeMillis();
        DeltaLakeCommitter.Result result = null;
        Lock lock = COMMIT_LOCKS.get(tableId);
        try (Timer ignored = Tracers.watchScope(EXTERNAL, "DELTA_LAKE.Commit")) {
            lock.lock();
            try {
                Engine readEngine = sinkExtra.getEngine();
                Engine writeEngine = readEngine instanceof DeltaLakeEngine deltaEngine
                        ? deltaEngine.forWrite() : readEngine;
                Configuration conf = writeEngine instanceof DeltaLakeEngine writer
                        ? writer.getHadoopConf() : new Configuration();
                try (HadoopExt.FileSystemAccess access = HadoopExt.getInstance().acquireFileSystemAccess(conf)) {
                    result = DeltaLakeCommitter.commit(writeEngine, sinkExtra.getSnapshot(), files,
                            Math.max(0, Config.delta_lake_write_commit_max_retries), startMs,
                            sinkExtra::markCommitStarted);
                }
            } finally {
                lock.unlock();
            }
            outcome = "COMMITTED";
        } catch (DeltaLakeCommitException e) {
            if (e.isOutcomeUnknown()) {
                outcome = "OUTCOME_UNKNOWN";
                LOG.warn("Delta Lake commit outcome unknown for {} (query {}); keeping {} data files",
                        tableId, queryId(context), files.size(), e);
                // The commit may have landed: the next read must not be served the snapshot from before it.
                invalidateAfterWrite(dbName, tableName);
            } else {
                sinkExtra.markCommitFailedCleanly();
                LOG.warn("Delta Lake commit to {} failed (query {})", tableId, queryId(context), e);
            }
            throw e;
        } finally {
            long elapsedMs = System.currentTimeMillis() - startMs;
            recordCommit(tableId, sinkExtra, result, files.size(), outcome, elapsedMs);
        }

        invalidateAfterWrite(dbName, tableName);
        LOG.info("Delta Lake commit to {}: read version {}, committed version {}, attempts {}, files {}, rows {}, "
                        + "outcome {}", tableId, result.getReadVersion(), result.getCommittedVersion(),
                result.getAttempts(), result.getFiles(), result.getRows(), outcome);
    }

    // The profile group DELTA_LAKE.Commit and the deltalake_write_* metrics. Failures are counted once, with their
    // reason, in StmtExecutor where the statement fails, so that a failure before the commit is counted too.
    private void recordCommit(String tableId, DeltaLakeSinkExtra sinkExtra, DeltaLakeCommitter.Result result,
                              long fileCount, String outcome, long elapsedMs) {
        Tracers.record(EXTERNAL, "DELTA_LAKE.Commit.Table", tableId);
        Tracers.record(EXTERNAL, "DELTA_LAKE.Commit.ReadVersion", String.valueOf(
                result != null ? result.getReadVersion() : sinkExtra.getSnapshot().getVersion()));
        if (result != null) {
            Tracers.record(EXTERNAL, "DELTA_LAKE.Commit.CommittedVersion", String.valueOf(result.getCommittedVersion()));
            Tracers.record(EXTERNAL, "DELTA_LAKE.Commit.CommitAttempts", String.valueOf(result.getAttempts()));
        }
        Tracers.record(EXTERNAL, "DELTA_LAKE.Commit.CommitTime", elapsedMs + " ms");
        Tracers.record(EXTERNAL, "DELTA_LAKE.Commit.DataFiles", String.valueOf(fileCount));
        Tracers.record(EXTERNAL, "DELTA_LAKE.Commit.Outcome", outcome);
        if (result != null) {
            ConnectorMetricsMgr.increaseWriteTotalSuccess(ConnectorMetricsMgr.CONNECTOR_DELTALAKE, WRITE_TYPE);
            ConnectorMetricsMgr.increaseWriteRows(ConnectorMetricsMgr.CONNECTOR_DELTALAKE, result.getRows(), WRITE_TYPE);
            ConnectorMetricsMgr.increaseWriteBytes(ConnectorMetricsMgr.CONNECTOR_DELTALAKE, result.getBytes(), WRITE_TYPE);
            ConnectorMetricsMgr.increaseWriteFiles(ConnectorMetricsMgr.CONNECTOR_DELTALAKE, result.getFiles(), WRITE_TYPE);
        }
        ConnectorMetricsMgr.increaseWriteDurationMs(ConnectorMetricsMgr.CONNECTOR_DELTALAKE, elapsedMs, WRITE_TYPE);
    }

    private static String queryId(ConnectContext context) {
        return context == null || context.getExecutionId() == null ? "unknown"
                : DebugUtil.printId(context.getExecutionId());
    }

    // The next read of the table loads the committed snapshot: this FE's caches are dropped, not reloaded, and the
    // other FEs are told the table changed.
    private void invalidateAfterWrite(String dbName, String tableName) {
        try {
            invalidateCachedTable(dbName, tableName);
            GlobalStateMgr.getCurrentState().notifyOthersFeTableChanged(new TableName(catalogName, dbName, tableName),
                    Config.external_table_commit_invalidate_other_fe_timeout_ms);
        } catch (Exception e) {
            LOG.warn("Failed to invalidate the cached snapshot of {}.{}.{} after a write", catalogName, dbName,
                    tableName, e);
        }
    }

    /**
     * Deletes the data files of a statement that failed before the log entry could have been written. Nothing is
     * deleted once the commit started and did not fail cleanly: the log may reference the files, and a file the log
     * references that is gone makes the table unreadable. Files of a commit that did not land are left to VACUUM.
     */
    @Override
    public void abortSink(String dbName, String tableName, List<TSinkCommitInfo> commitInfos, Object extra,
                          ConnectContext context) {
        if (!(extra instanceof DeltaLakeSinkExtra sinkExtra) || commitInfos == null) {
            return;
        }
        if (!sinkExtra.canDeleteFiles()) {
            LOG.warn("Keeping the Delta Lake data files of {}.{}.{} (query {}): the commit outcome is unknown",
                    catalogName, dbName, tableName, queryId(context));
            return;
        }
        Engine engine = sinkExtra.getEngine();
        Configuration conf = engine instanceof DeltaLakeEngine deltaEngine ? deltaEngine.getHadoopConf()
                : new Configuration();
        try (HadoopExt.FileSystemAccess access = HadoopExt.getInstance().acquireFileSystemAccess(conf)) {
            for (TSinkCommitInfo commitInfo : commitInfos) {
                if (!commitInfo.isSetDelta_lake_data_file()) {
                    continue;
                }
                String path = DeltaLakeCommitFiles.physicalPath(sinkExtra.getLocation(),
                        commitInfo.getDelta_lake_data_file().getPath());
                try {
                    engine.getFileSystemClient().delete(path);
                } catch (Exception e) {
                    LOG.warn("Failed to delete the uncommitted Delta Lake data file {}", path, e);
                }
            }
        }
    }

    @Override
    public void clear() {
        deltaOps.invalidateAll();
    }
}
