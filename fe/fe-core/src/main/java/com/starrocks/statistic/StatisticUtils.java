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

package com.starrocks.statistic;

import com.google.common.base.Joiner;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.google.common.hash.HashFunction;
import com.google.common.hash.Hashing;
import com.starrocks.authorization.PrivilegeBuiltinConstants;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.LocalTablet;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.UserIdentity;
import com.starrocks.catalog.VirtualColumnRegistry;
import com.starrocks.common.Config;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReport;
import com.starrocks.common.FeConstants;
import com.starrocks.common.util.DateUtils;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.connector.ConnectorPartitionTraits;
import com.starrocks.connector.PartitionInfo;
import com.starrocks.connector.PartitionUtil;
import com.starrocks.connector.partitiontraits.DefaultTraits;
import com.starrocks.http.HttpConnectContext;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.DmlType;
import com.starrocks.qe.SimpleExecutor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.ast.AggregateType;
import com.starrocks.sql.ast.ColumnDef;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprToSql;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.ast.expression.SubfieldExpr;
import com.starrocks.sql.ast.expression.TypeDef;
import com.starrocks.sql.common.ErrorType;
import com.starrocks.sql.common.StarRocksPlannerException;
import com.starrocks.sql.optimizer.statistics.StatisticsEstimateCoefficient;
import com.starrocks.thrift.TResultSinkType;
import com.starrocks.transaction.InsertOverwriteJobStats;
import com.starrocks.transaction.TransactionState;
import com.starrocks.type.DateType;
import com.starrocks.type.HLLType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.ScalarType;
import com.starrocks.type.StructType;
import com.starrocks.type.Type;
import com.starrocks.type.TypeFactory;
import com.starrocks.warehouse.Warehouse;
import org.apache.commons.lang3.StringUtils;
import org.apache.iceberg.PartitionField;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.time.Clock;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.Maps.immutableEntry;
import static com.starrocks.sql.optimizer.Utils.getLongFromDateTime;

public class StatisticUtils {
    private static final Logger LOG = LogManager.getLogger(StatisticUtils.class);

    private static final List<String> COLLECT_DATABASES_BLACKLIST = ImmutableList.<String>builder()
            .add(StatsConstants.STATISTICS_DB_NAME)
            .add("starrocks_monitor")
            .add("information_schema").build();

    public static ConnectContext buildConnectContext() {
        return buildConnectContext(TResultSinkType.MYSQL_PROTOCAL);
    }

    public static ConnectContext buildConnectContext(TResultSinkType connectType) {
        ConnectContext context;
        switch (connectType) {
            case MYSQL_PROTOCAL:
                context = ConnectContext.buildInner();
                break;
            case HTTP_PROTOCAL:
                context = new HttpConnectContext();
                break;
            default:
                throw new IllegalStateException("Unexpected value: " + connectType);
        }
        // Set warehouse FIRST: ConnectContext.setCurrentWarehouse() replaces sessionVariable
        // with a fresh clone of defaultSessionVariable, which would discard every override
        // applied below (enable_profile, queryTimeoutS, parallelism, pipeline, CTE reuse, etc.).
        WarehouseManager manager = GlobalStateMgr.getCurrentState().getWarehouseMgr();
        Warehouse warehouse = manager.getBackgroundWarehouse();
        context.setCurrentWarehouse(warehouse.getName());

        // Note: statistics query does not register query id to QeProcessorImpl::coordinatorMap,
        // but QeProcessorImpl::reportExecStatus will check query id,
        // So we must disable report query status from BE to FE
        context.getSessionVariable().setEnableProfile(false);
        context.getSessionVariable().setEnableLoadProfile(false);
        context.getSessionVariable().setBigQueryProfileThreshold("0s");
        context.getSessionVariable().setEnableMaterializedViewRewrite(false);
        context.getSessionVariable().setParallelExecInstanceNum(1);
        // Note: queryTimeoutS and insertTimeoutS will be set dynamically based on remaining job time
        // in StatisticsCollectJob.calculateAndSetRemainingTimeout() to ensure the total job timeout
        // is respected across all SQL tasks, not just individual task timeout.
        // Set a default large value here, but it will be overridden per task.
        context.getSessionVariable().setQueryTimeoutS((int) Config.statistic_collect_query_timeout);
        context.getSessionVariable().setInsertTimeoutS((int) Config.statistic_collect_query_timeout);
        context.getSessionVariable().setEnablePipelineEngine(true);
        context.getSessionVariable().setCboCteReuse(true);
        context.getSessionVariable().setCboCTERuseRatio(0);
        context.getSessionVariable().setEnablePlanSerializeConcurrently(false);
        // set the max task num of connector io tasks per scan operator to collectStatsIoTasksPerConnectorOperator,
        // default value is 4, avoid generate too many chunk source for collect stats in BE
        context.getSessionVariable()
                .setConnectorIoTasksPerScanOperator(Config.collect_stats_io_tasks_per_connector_operator);
        context.getSessionVariable().setEnableSPMRewrite(false);
        context.getSessionVariable().setSingleNodeExecPlan(false);
        context.getSessionVariable().setEnablePredicateColLateMaterialize(false);

        context.setStatisticsContext(true);
        context.setOnlyReadIcebergCache(true);
        context.setDatabase(StatsConstants.STATISTICS_DB_NAME);
        context.setGlobalStateMgr(GlobalStateMgr.getCurrentState());
        context.setCurrentUserIdentity(UserIdentity.ROOT);
        context.setCurrentRoleIds(Sets.newHashSet(PrivilegeBuiltinConstants.ROOT_ROLE_ID));
        context.setQualifiedUser(UserIdentity.ROOT.getUser());
        context.setQueryId(UUIDUtil.genUUID());
        context.setExecutionId(UUIDUtil.toTUniqueId(context.getQueryId()));
        context.setStartTime();

        return context;
    }

    public static void triggerCollectionOnInsertOverwrite(InsertOverwriteJobStats stats,
                                                          Database db,
                                                          Table table,
                                                          boolean sync,
                                                          boolean useLock) {
        StatisticsCollectionTrigger.triggerOnInsertOverwrite(stats, db, table, sync, useLock);
    }

    public static void triggerCollectionOnFirstLoad(TransactionState txnState,
                                                    Database db,
                                                    Table table,
                                                    boolean sync,
                                                    boolean useLock) {
        triggerCollectionOnFirstLoad(txnState, db, table, sync, useLock, DmlType.INSERT_INTO);
    }

    public static void triggerCollectionOnFirstLoad(TransactionState txnState,
                                                    Database db,
                                                    Table table,
                                                    boolean sync,
                                                    boolean useLock,
                                                    DmlType dmlType) {
        StatisticsCollectionTrigger.triggerOnFirstLoad(txnState, db, table, sync, useLock, dmlType);
    }

    // check database in black list
    public static boolean statisticDatabaseBlackListCheck(String databaseName) {
        if (null == databaseName) {
            return true;
        }

        return COLLECT_DATABASES_BLACKLIST.stream().anyMatch(databaseName::equalsIgnoreCase);
    }

    public static boolean statisticTableBlackListCheck(long tableId) {
        if (null != ConnectContext.get() && ConnectContext.get().isStatisticsConnection()) {
            // avoid query statistics table when collect statistics
            return true;
        }

        for (String dbName : COLLECT_DATABASES_BLACKLIST) {
            Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbName);
            if (null != db &&
                    null != GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), tableId)) {
                return true;
            }
        }

        return false;
    }

    public static boolean checkStatisticTableStateNormal() {
        List<String> tableNameList = Lists.newArrayList(StatsConstants.SAMPLE_STATISTICS_TABLE_NAME,
                StatsConstants.FULL_STATISTICS_TABLE_NAME, StatsConstants.HISTOGRAM_STATISTICS_TABLE_NAME,
                StatsConstants.EXTERNAL_FULL_STATISTICS_TABLE_NAME, StatsConstants.MULTI_COLUMN_STATISTICS_TABLE_NAME);
        return checkStatisticTables(tableNameList);
    }

    public static boolean checkStatisticTables(List<String> tableNameList) {
        if (FeConstants.runningUnitTest) {
            return true;
        }
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(StatsConstants.STATISTICS_DB_NAME);
        // check database
        if (db == null) {
            LOG.warn("Statistics database {} not found", StatsConstants.STATISTICS_DB_NAME);
            return false;
        }

        for (String tableName : tableNameList) {
            // check table
            Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), tableName);
            if (table == null) {
                LOG.warn("Statistics table {} not found in database {}", tableName, db.getFullName());
                return false;
            }
            if (table.isCloudNativeTableOrMaterializedView()) {
                continue;
            }

            // check replicate miss
            for (Partition partition : table.getPartitions()) {
                if (partition.getDefaultPhysicalPartition().getLatestBaseIndex().getTablets().stream()
                        .anyMatch(t -> ((LocalTablet) t).getNormalReplicaBackendIds().isEmpty())) {
                    LOG.warn("Statistics table {} partition {} has tablets without normal replicas",
                            tableName, partition.getName());
                    return false;
                }
            }
        }
        return true;
    }

    public static LocalDateTime getTableLastUpdateTime(Table table) {
        if (table.isNativeTableOrMaterializedView()) {
            long maxTime = table.getPartitions().stream().flatMap(p -> p.getSubPartitions().stream()).map(
                    PhysicalPartition::getVisibleVersionTime).max(Long::compareTo).orElse(0L);
            return LocalDateTime.ofInstant(Instant.ofEpochMilli(maxTime), Clock.systemDefaultZone().getZone());
        } else {
            try {
                return ConnectorPartitionTraits.build(table).getTableLastUpdateTime(60);
            } catch (Exception e) {
                // ConnectorPartitionTraits do not support all type of table, ignore exception
                return null;
            }
        }
    }

    /**
     * Retrieves the last update timestamp of the specified table in milliseconds.
     *
     * @param table The table object for which the last update time is to be retrieved.
     * @return The timestamp in milliseconds since the Unix epoch, or null if the update time is not available.
     */
    public static Long getTableLastUpdateTimestamp(Table table) {
        LocalDateTime updateTime = getTableLastUpdateTime(table);
        if (updateTime == null) {
            return null;
        }
        Instant instant = updateTime.atZone(Clock.systemDefaultZone().getZone()).toInstant();
        return instant.toEpochMilli();
    }

    public static Set<String> getUpdatedPartitionNames(Table table, LocalDateTime checkTime) {
        // get updated partitions
        Set<String> updatedPartitions = null;
        try {
            updatedPartitions = ConnectorPartitionTraits.build(table).getUpdatedPartitionNames(checkTime, 60);
        } catch (Exception e) {
            // ConnectorPartitionTraits do not support all type of table, ignore exception
        }
        return updatedPartitions;
    }

    /**
     * The partitions updated since {@code checkTime} together with every partition of the table, both taken from
     * one fetch of the partition info map - the same fetch {@link #getUpdatedPartitionNames} makes and then throws
     * the full list of. Either field is null when the table's traits cannot list partitions with their info.
     */
    public record UpdatedPartitionNames(Set<String> updated, List<String> all) {
    }

    public static UpdatedPartitionNames getUpdatedAndAllPartitionNames(Table table, LocalDateTime checkTime) {
        ConnectorPartitionTraits traits;
        try {
            traits = ConnectorPartitionTraits.build(table);
        } catch (Exception e) {
            return new UpdatedPartitionNames(null, null);
        }
        if (!(traits instanceof DefaultTraits)) {
            return new UpdatedPartitionNames(getUpdatedPartitionNames(table, checkTime), null);
        }
        try {
            Map<String, PartitionInfo> partitionInfos = traits.getPartitionNameWithPartitionInfo();
            return new UpdatedPartitionNames(DefaultTraits.getUpdatedPartitionNames(partitionInfos, checkTime, 60),
                    new ArrayList<>(partitionInfos.keySet()));
        } catch (Exception e) {
            // same as getUpdatedPartitionNames: traits that cannot list partition info answer "unknown"
            return new UpdatedPartitionNames(null, null);
        }
    }

    // Don't use PartitionVisibleTime for data update checks as it's ineffective for ShareData architecture
    @Deprecated
    public static LocalDateTime getPartitionLastUpdateTime(Partition partition) {
        long time = partition.getDefaultPhysicalPartition().getVisibleVersionTime();
        return LocalDateTime.ofInstant(Instant.ofEpochMilli(time), Clock.systemDefaultZone().getZone());
    }

    /**
     * In V2: use relative changed row count to decide if a partition is healthy
     * In V1: use VISIBLE_VERSION, which doesn't work for shared-data
     */
    public static boolean isPartitionStatsHealthy(Table table, Partition partition, BasicStatsMeta stats) {
        long statsRowCount = 0;
        if (Config.statistic_partition_healthy_v2) {
            Map<Long, Optional<Long>> tableStatistics = GlobalStateMgr.getCurrentState().getStatisticStorage()
                    .getTableStatistics(table.getId(), Lists.newArrayList(partition));
            statsRowCount = tableStatistics.getOrDefault(partition.getId(), Optional.empty()).orElse(0L);
        }

        return isPartitionStatsHealthy(partition, stats, statsRowCount);
    }

    public static boolean isPartitionStatsHealthy(Partition partition, BasicStatsMeta stats, long statsRowCount) {
        if (stats == null) {
            return false;
        }
        if (!partition.hasData()) {
            return true;
        }
        if (Config.statistic_partition_healthy_v2) {
            long currentRowCount = partition.getRowCount();
            double relativeError = 1.0 * Math.abs(statsRowCount - currentRowCount) /
                    (double) (currentRowCount > 0 ? currentRowCount : 1);
            return relativeError <= 1 - Config.statistic_partition_health__v2_threshold;
        } else {
            return stats.isUpdatedAfterLoad(getPartitionLastUpdateTime(partition));
        }
    }

    public static boolean isEmptyTable(Table table) {
        if (!table.isNativeTableOrMaterializedView()) {
            // for external table, return false directly
            return false;
        }
        return table.getPartitions().stream().noneMatch(Partition::hasData);
    }

    // True when a partition's name/value directly and losslessly encodes `columnName`'s raw value for
    // every row in that partition. For such a column, scanning every partition (not just a sampled
    // subset) gives an exact NDV via the normal HLL merge - see
    // ExternalSampleStatisticsCollectJob#buildCollectSQLList, which routes exactly these columns through
    // every partition instead of the sampled ones, and StatisticExecutor, which then records the column's
    // AnalyzeType as FULL so read-side estimation does not apply sample extrapolation to it.
    //
    // - Hive/Hudi/Delta: every partition column qualifies unconditionally - these formats only support
    //   explicit-value partitioning, there's no transform concept to worry about.
    // - Iceberg: only a column used as an IDENTITY-transform partition field qualifies. A composite spec
    //   (e.g. identity(region), identity(dt)) is fine - every row in a partition still shares the same
    //   value for each individual identity field, we just parse out the specific field for this column
    //   rather than requiring the whole spec to be exactly one field. Non-identity transforms
    //   (year/month/day/hour/bucket/truncate) do NOT qualify: the partition value is a function of the
    //   raw value, not the raw value itself, so many distinct raw values can share one partition value.
    //   Spec-evolved tables are excluded: partitions written under a different historical spec may not
    //   carry this column as an identity field at all.
    static boolean isDirectValuePartitionColumn(Table table, String columnName) {
        if (table == null) {
            return false;
        }
        if (table.isHiveTable() || table.isHudiTable() || table.isDeltalakeTable()) {
            return table.getPartitionColumnNames().contains(columnName);
        }
        if (!(table instanceof IcebergTable)) {
            return false;
        }
        IcebergTable icebergTable = (IcebergTable) table;
        if (icebergTable.isUnPartitioned() || icebergTable.hasPartitionTransformedEvolution()) {
            return false;
        }
        PartitionField field = icebergTable.getPartitionField(columnName);
        return field != null && field.transform().isIdentity();
    }

    public static List<ColumnDef> buildStatsColumnDef(String tableName) {
        ScalarType columnNameType = TypeFactory.createVarcharType(65530);
        ScalarType tableNameType = TypeFactory.createVarcharType(65530);
        ScalarType tableUUIDType = TypeFactory.createVarcharType(65530);
        ScalarType partitionNameType = TypeFactory.createVarcharType(65530);
        ScalarType dbNameType = TypeFactory.createVarcharType(65530);
        ScalarType maxType = TypeFactory.createVarcharType(Config.max_varchar_length);
        ScalarType minType = TypeFactory.createVarcharType(Config.max_varchar_length);
        ScalarType bucketsType = TypeFactory.createVarcharType(Config.max_varchar_length);
        ScalarType mostCommonValueType = TypeFactory.createVarcharType(Config.max_varchar_length);
        ScalarType catalogNameType = TypeFactory.createVarcharType(65530);

        if (tableName.equals(StatsConstants.SAMPLE_STATISTICS_TABLE_NAME)) {
            return ImmutableList.of(
                    new ColumnDef("table_id", new TypeDef(IntegerType.BIGINT)),
                    new ColumnDef("column_name", new TypeDef(columnNameType)),
                    new ColumnDef("db_id", new TypeDef(IntegerType.BIGINT)),
                    new ColumnDef("table_name", new TypeDef(tableNameType)),
                    new ColumnDef("db_name", new TypeDef(dbNameType)),
                    new ColumnDef("row_count", new TypeDef(IntegerType.BIGINT)),
                    new ColumnDef("data_size", new TypeDef(IntegerType.BIGINT)),
                    new ColumnDef("distinct_count", new TypeDef(IntegerType.BIGINT)),
                    new ColumnDef("null_count", new TypeDef(IntegerType.BIGINT)),
                    new ColumnDef("max", new TypeDef(maxType)),
                    new ColumnDef("min", new TypeDef(minType)),
                    new ColumnDef("update_time", new TypeDef(DateType.DATETIME))
            );
        } else if (tableName.equals(StatsConstants.FULL_STATISTICS_TABLE_NAME)) {
            return ImmutableList.of(
                    new ColumnDef("table_id", new TypeDef(IntegerType.BIGINT)),
                    new ColumnDef("partition_id", new TypeDef(IntegerType.BIGINT)),
                    new ColumnDef("column_name", new TypeDef(columnNameType)),
                    new ColumnDef("db_id", new TypeDef(IntegerType.BIGINT)),
                    new ColumnDef("table_name", new TypeDef(tableNameType)),
                    new ColumnDef("partition_name", new TypeDef(partitionNameType)),
                    new ColumnDef("row_count", new TypeDef(IntegerType.BIGINT)),
                    new ColumnDef("data_size", new TypeDef(IntegerType.BIGINT)),
                    new ColumnDef("ndv", new TypeDef(HLLType.HLL)),
                    new ColumnDef("null_count", new TypeDef(IntegerType.BIGINT)),
                    new ColumnDef("max", new TypeDef(maxType)),
                    new ColumnDef("min", new TypeDef(minType)),
                    new ColumnDef("update_time", new TypeDef(DateType.DATETIME)),
                    new ColumnDef("collection_size",
                            new TypeDef(IntegerType.BIGINT), false, null,
                            null, true, new ColumnDef.DefaultValueDef(true, new StringLiteral("-1")), "")
            );
        } else if (tableName.equals(StatsConstants.EXTERNAL_FULL_STATISTICS_TABLE_NAME)) {
            return ImmutableList.of(
                    new ColumnDef("table_uuid", new TypeDef(tableUUIDType)),
                    new ColumnDef("partition_name", new TypeDef(partitionNameType)),
                    new ColumnDef("column_name", new TypeDef(columnNameType)),
                    new ColumnDef("catalog_name", new TypeDef(catalogNameType)),
                    new ColumnDef("db_name", new TypeDef(dbNameType)),
                    new ColumnDef("table_name", new TypeDef(tableNameType)),
                    new ColumnDef("row_count", new TypeDef(IntegerType.BIGINT)),
                    new ColumnDef("data_size", new TypeDef(IntegerType.BIGINT)),
                    new ColumnDef("ndv", new TypeDef(HLLType.HLL)),
                    new ColumnDef("null_count", new TypeDef(IntegerType.BIGINT)),
                    new ColumnDef("max", new TypeDef(maxType)),
                    new ColumnDef("min", new TypeDef(minType)),
                    new ColumnDef("update_time", new TypeDef(DateType.DATETIME))
            );
        } else if (tableName.equals(StatsConstants.HISTOGRAM_STATISTICS_TABLE_NAME)) {
            return ImmutableList.of(
                    new ColumnDef("table_id", new TypeDef(IntegerType.BIGINT)),
                    new ColumnDef("column_name", new TypeDef(columnNameType)),
                    new ColumnDef("db_id", new TypeDef(IntegerType.BIGINT)),
                    new ColumnDef("table_name", new TypeDef(tableNameType)),
                    new ColumnDef("buckets", new TypeDef(bucketsType), false, null, null,
                            true, ColumnDef.DefaultValueDef.NOT_SET, ""),
                    new ColumnDef("mcv", new TypeDef(mostCommonValueType), false, null, null,
                            true, ColumnDef.DefaultValueDef.NOT_SET, ""),
                    new ColumnDef("update_time", new TypeDef(DateType.DATETIME))
            );
        } else if (tableName.equals(StatsConstants.EXTERNAL_HISTOGRAM_STATISTICS_TABLE_NAME)) {
            return ImmutableList.of(
                    new ColumnDef("table_uuid", new TypeDef(tableUUIDType)),
                    new ColumnDef("column_name", new TypeDef(columnNameType)),
                    new ColumnDef("catalog_name", new TypeDef(catalogNameType)),
                    new ColumnDef("db_name", new TypeDef(dbNameType)),
                    new ColumnDef("table_name", new TypeDef(tableNameType)),
                    new ColumnDef("buckets", new TypeDef(bucketsType), false, null, null,
                            true, ColumnDef.DefaultValueDef.NOT_SET, ""),
                    new ColumnDef("mcv", new TypeDef(mostCommonValueType), false, null, null,
                            true, ColumnDef.DefaultValueDef.NOT_SET, ""),
                    new ColumnDef("update_time", new TypeDef(DateType.DATETIME))
            );
        } else if (tableName.equals(StatsConstants.MULTI_COLUMN_STATISTICS_TABLE_NAME)) {
            return ImmutableList.of(
                    new ColumnDef("table_id", new TypeDef(IntegerType.BIGINT)),
                    new ColumnDef("column_ids", new TypeDef(TypeFactory.createVarcharType(65530))),
                    new ColumnDef("db_id", new TypeDef(IntegerType.BIGINT)),
                    new ColumnDef("table_name", new TypeDef(tableNameType)),
                    new ColumnDef("column_names", new TypeDef(columnNameType)),
                    new ColumnDef("ndv", new TypeDef(IntegerType.BIGINT)),
                    new ColumnDef("update_time", new TypeDef(DateType.DATETIME))
            );
        } else {
            throw new StarRocksPlannerException("Not support stats table " + tableName, ErrorType.INTERNAL_ERROR);
        }
    }

    // Deterministic, fixed-length (32 hex chars) substitute for the raw table_uuid used as part of the
    // PK of external_column_statistics / external_histogram_statistics. Iceberg's table_uuid
    // (catalog.db.table.<36-byte-uuid>) is effectively always longer than this, so hashing it
    // unconditionally never makes things worse. catalog_name/db_name/table_name are stored as
    // separate non-key columns on every row, so no traceability is lost by hashing table_uuid.
    public static String hashTableUuidForPkStorage(String tableUuid) {
        return Hashing.murmur3_128().hashUnencodedChars(tableUuid).toString();
    }

    public static Optional<Double> convertStatisticsToDouble(Type type, String statistic) {
        if (!type.canStatistic()) {
            // No statistics for this type (e.g. VARBINARY): the caller estimates without a value, as for VARCHAR.
            return Optional.empty();
        }
        try {
            switch (type.getPrimitiveType()) {
                case BOOLEAN:
                    if (statistic.equalsIgnoreCase("TRUE")) {
                        return Optional.of(1D);
                    } else {
                        return Optional.of(0D);
                    }
                case DATE:
                    return Optional.of((double) getLongFromDateTime(DateUtils.parseStringWithDefaultHSM(
                            statistic, DateUtils.DATE_FORMATTER_UNIX)));
                case DATETIME:
                    return Optional.of((double) getLongFromDateTime(DateUtils.parseDatTimeString(statistic)));
                case CHAR:
                case VARCHAR:
                    return Optional.empty();
                default:
                    return Optional.of(Double.parseDouble(statistic));
            }
        } catch (Exception e) {
            LOG.warn(String.format("Statistic convert error, type %s, statistic %s, %s",
                    type.toSql(), statistic, e.getMessage()));
            return Optional.empty();
        }
    }

    // Get all the columns in the table that can be collected.
    // The list will only contain:
    // 1. non-aggregated column
    // 2. replace-aggregated columns which in primary key engine (unique engine has poor performance, we don't touch it)
    // This is because in aggregate type tables, metric columns generally do not participate in predicate.
    // Collecting these columns is not meaningful but time-consuming, so we exclude them.
    public static List<String> getCollectibleColumns(Table table) {
        boolean isPrimaryEngine = false;
        if (table instanceof OlapTable) {
            isPrimaryEngine = KeysType.PRIMARY_KEYS.equals(((OlapTable) table).getKeysType());
        }
        List<String> columns = new ArrayList<>();
        for (Column column : table.getBaseSchema()) {
            // disable stats collection for auto generated columns, see SelectAnalyzer#analyzeSelect
            if (column.isGeneratedColumn() && column.getName()
                    .startsWith(FeConstants.GENERATED_PARTITION_COLUMN_PREFIX)) {
                continue;
            }
            // skip hidden columns
            if (column.isHidden()) {
                continue;
            }
            // skip virtual columns (e.g. _tablet_id_), they are not real stored columns
            if (VirtualColumnRegistry.isVirtualColumn(column.getName())) {
                continue;
            }
            // generated column doesn't support cross DB use
            if (column.isGeneratedColumn() && column.generatedColumnExprToString() != null) {
                String expr = column.generatedColumnExprToString().toLowerCase();
                if (expr.contains("dict_mapping") || expr.contains("dictionary_get")) {
                    continue;
                }
            }
            if (!column.isAggregated()) {
                columns.add(column.getName());
            } else if (isPrimaryEngine && column.getAggregationType().equals(AggregateType.REPLACE)) {
                columns.add(column.getName());
            }
        }
        return columns;
    }

    public static boolean isUnsupportedHistogramColumnType(Type type) {
        return type.isComplexType() || type.isJsonType() || type.isOnlyMetricType() || type.isBinaryType();
    }

    public static double multiplyRowCount(double left, double right) {
        left = Math.min(left, StatisticsEstimateCoefficient.MAXIMUM_ROW_COUNT);
        right = Math.min(right, StatisticsEstimateCoefficient.MAXIMUM_ROW_COUNT);
        double result;
        if (left > StatisticsEstimateCoefficient.MAXIMUM_ROW_COUNT / right) {
            result = StatisticsEstimateCoefficient.MAXIMUM_ROW_COUNT;
        } else {
            result = left * right;
        }
        return result;
    }

    public static double multiplyOutputSize(double left, double right) {
        left = Math.min(left, StatisticsEstimateCoefficient.MAXIMUM_OUTPUT_SIZE);
        right = Math.min(right, StatisticsEstimateCoefficient.MAXIMUM_OUTPUT_SIZE);
        double result;
        if (left > StatisticsEstimateCoefficient.MAXIMUM_OUTPUT_SIZE / right) {
            result = StatisticsEstimateCoefficient.MAXIMUM_OUTPUT_SIZE;
        } else {
            result = left * right;
        }
        return result;
    }

    public static String quoting(String... parts) {
        return Arrays.stream(parts).map(c -> "`" + c + "`").collect(Collectors.joining("."));
    }

    public static String quoting(Table table, String columnName) {
        if (!columnName.contains(".")) {
            return quoting(columnName);
        }
        Column c = table.getColumn(columnName);
        if (c != null) {
            return quoting(columnName);
        }

        int start = 0;
        int end;

        StringBuilder sb = new StringBuilder();
        while ((end = columnName.indexOf(".", start)) > 0) {
            start = end + 1;
            String name = columnName.substring(0, end);
            c = table.getColumn(name);
            if (c != null && c.getType().isStructType()) {
                sb.append(quoting(name));
                columnName = columnName.substring(end + 1);
                Type type = c.getType();
                if (!columnName.contains(".")) {
                    sb.append(".").append(quoting(columnName));
                } else {
                    int subStart = 0;
                    int pos = 0;
                    int subEnd;
                    while ((subEnd = columnName.indexOf(".", pos)) > 0 && type.isStructType()) {
                        String subName = columnName.substring(subStart, subEnd);
                        if (((StructType) type).containsField(subName)) {
                            sb.append(".").append(quoting(subName));
                            type = ((StructType) type).getField(subName).getType();
                            subStart = subEnd + 1;
                        }
                        pos = subEnd + 1;
                    }
                    sb.append(".").append(quoting(columnName.substring(subStart)));
                }
                break;
            }
        }
        Preconditions.checkState(sb.length() != 0, "column name is not found in table");
        return sb.toString();
    }

    public static void dropStatisticsAfterDropTable(Table table) {
        GlobalStateMgr.getCurrentState().getAnalyzeMgr().dropExternalAnalyzeStatus(table.getUUID());
        GlobalStateMgr.getCurrentState().getAnalyzeMgr().dropExternalBasicStatsData(table.getUUID());

        if (table.isHiveTable() || table.isHudiTable()) {
            GlobalStateMgr.getCurrentState().getAnalyzeMgr().removeExternalBasicStatsMeta(table.getCatalogName(),
                    table.getCatalogDBName(), table.getCatalogTableName());
            GlobalStateMgr.getCurrentState().getAnalyzeMgr().dropAnalyzeJob(table.getCatalogName(),
                    table.getCatalogDBName(), table.getCatalogTableName());
        } else if (table.isIcebergTable()) {
            IcebergTable icebergTable = (IcebergTable) table;
            GlobalStateMgr.getCurrentState().getAnalyzeMgr().removeExternalBasicStatsMeta(icebergTable.getCatalogName(),
                    icebergTable.getCatalogDBName(), icebergTable.getCatalogTableName());
            GlobalStateMgr.getCurrentState().getAnalyzeMgr().dropAnalyzeJob(icebergTable.getCatalogName(),
                    icebergTable.getCatalogDBName(), icebergTable.getCatalogTableName());
        } else {
            LOG.warn("drop statistics after drop table, table type is not supported, table type: {}",
                    table.getType().name());
        }

        List<String> columns = table.getBaseSchema().stream().map(Column::getName).collect(Collectors.toList());
        GlobalStateMgr.getCurrentState().getStatisticStorage().expireConnectorTableColumnStatistics(table, columns);
    }

    /**
     * Clean up the statistics of columns whose previously collected values became semantically invalid
     * after a schema change, and submit an asynchronous FULL re-collection over all partitions for
     * the columns that had been analyzed.
     * <p>
     * Without the cleanup, the stale rows in {@code _statistics_} keep min/max strings computed under the
     * OLD type ordering which the statistics loader then casts to the NEW type: depending on the data
     * this yields silently wrong estimates or, under ERROR_IF_OVERFLOW, a cast failure on every cache load.
     * <p>
     * Leader-only, must be called outside any edit-log applier and without holding the db/table lock.
     * The actual work runs asynchronously on the analyze thread pool so an unhealthy statistics table
     * can never stall the alter daemon. Best-effort: failures are logged and the loader-side
     * robustness remains the safety net.
     */
    public static void dropStatisticsAfterTypeChange(long dbId, Table table, Set<String> columns) {
        if (columns == null || columns.isEmpty()) {
            return;
        }
        List<String> columnList = new ArrayList<>(columns);
        try {
            GlobalStateMgr.getCurrentState().getAnalyzeMgr().getAnalyzeTaskThreadPool().execute(
                    () -> dropStatisticsAfterTypeChangeInternal(dbId, table, columnList));
        } catch (Throwable e) {
            LOG.warn("failed to submit statistics cleanup after column type change, table: {}, columns: {}",
                    table.getId(), columnList, e);
        }
    }

    private static void dropStatisticsAfterTypeChangeInternal(long dbId, Table table, List<String> columnList) {
        try {
            AnalyzeMgr analyzeMgr = GlobalStateMgr.getCurrentState().getAnalyzeMgr();
            // snapshot what the affected columns currently carry before the cleanup wipes the meta:
            // only previously analyzed columns are worth re-collecting, and histograms must be
            // rebuilt with their original collection properties
            BasicStatsMeta basicStatsMeta = analyzeMgr.getTableBasicStatsMeta(table.getId());
            List<String> analyzedColumns = basicStatsMeta == null ? List.of() :
                    basicStatsMeta.getColumns().stream()
                            .filter(c -> columnList.stream().anyMatch(c::equalsIgnoreCase))
                            .collect(Collectors.toList());
            List<HistogramStatsMeta> histogramMetas = analyzeMgr.getHistogramMetaByTable(table.getId()).stream()
                    .filter(m -> columnList.stream().anyMatch(c -> c.equalsIgnoreCase(m.getColumn())))
                    .collect(Collectors.toList());

            ConnectContext statsConnectCtx = buildConnectContext();
            statsConnectCtx.setStatisticsConnection(true);
            if (analyzeMgr.dropColumnStatsMetaAndData(statsConnectCtx, dbId, table.getId(), columnList)) {
                LOG.info("dropped stale statistics after column type change, table: {}, columns: {}",
                        table.getId(), columnList);
            } else {
                LOG.warn("failed to drop stale statistics after type change, table: {}, columns: {}",
                        table.getId(), columnList);
                return;
            }

            // a stale histogram is worse than stale basic statistics: the optimizer prefers it over
            // the (re-collected) min/max for selectivity, so it must be dropped and rebuilt as well
            if (analyzeMgr.dropColumnHistogramMetaAndData(statsConnectCtx, dbId, table.getId(), columnList)) {
                LOG.info("dropped stale histogram after column type change, table: {}, columns: {}",
                        table.getId(), columnList);
            } else {
                LOG.warn("failed to drop stale histogram after type change, table: {}, columns: {}",
                        table.getId(), columnList);
                // don't rebuild on top of rows that could not be deleted
                histogramMetas = List.of();
            }

            if (analyzedColumns.isEmpty() && histogramMetas.isEmpty()) {
                return;
            }
            // Cheap staleness short-circuit, not a race-free guard
            Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
            if (db == null
                    || GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(dbId, table.getId()) == null) {
                return;
            }
            if (!analyzedColumns.isEmpty()) {
                StatisticsCollectionTrigger.triggerOnSchemaChange(db, table, analyzedColumns);
            }
            for (HistogramStatsMeta histogramMeta : histogramMetas) {
                Column column = table.getColumn(histogramMeta.getColumn());
                if (column == null || isUnsupportedHistogramColumnType(column.getType())) {
                    // the new type cannot carry a histogram: deletion alone is the correct end state
                    continue;
                }
                StatisticsCollectionTrigger.triggerHistogramOnSchemaChange(db, table,
                        List.of(histogramMeta.getColumn()), histogramMeta.getProperties());
            }
        } catch (Throwable e) {
            LOG.warn("failed to clean up statistics after column type change, table: {}", table.getId(), e);
        }
    }

    /**
     * Change the replication_num of system table according to cluster status
     * 1. When scale-out to greater than 3 nodes, change the replication_num to 3
     * 3. When scale-in to less than 3 node, change it to retainedBackendNum
     */
    public static boolean alterSystemTableReplicationNumIfNecessary(String tableName) {
        int expectedReplicationNum =
                GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getSystemTableExpectedReplicationNum();
        int replica = GlobalStateMgr.getCurrentState()
                .getLocalMetastore().mayGetTable(StatsConstants.STATISTICS_DB_NAME, tableName)
                .map(tbl -> ((OlapTable) tbl).getPartitionInfo().getMinReplicationNum())
                .orElse((short) 1);

        if (replica != expectedReplicationNum) {
            String sql = String.format("ALTER TABLE %s.%s SET ('replication_num'='%d')",
                    StatsConstants.STATISTICS_DB_NAME, tableName, expectedReplicationNum);
            if (StringUtils.isNotEmpty(sql)) {
                SimpleExecutor.getRepoExecutor().executeDDL(sql);
            }
            LOG.info("changed replication_number of table {} from {} to {}",
                    tableName, replica, expectedReplicationNum);
            return true;
        }
        return false;
    }

    // only support collect statistics for slotRef and subfield expr
    public static String getColumnName(Table table, Expr column) {
        String colName;
        if (column instanceof SlotRef) {
            colName = table.getColumn(((SlotRef) column).getColumnName()).getName();
        } else {
            SubfieldExpr subfieldExpr = (SubfieldExpr) column;
            String childPath;
            if (column.getChild(0) instanceof SlotRef) {
                childPath = ((SlotRef) column.getChild(0)).getColumnName();
            } else {
                childPath = ExprToSql.toSql(column.getChild(0));
            }

            colName = childPath + "." + Joiner.on('.').join(subfieldExpr.getFieldNames());

        }
        return colName;
    }

    public static Type getQueryStatisticsColumnType(Table table, String column) {
        // Try the full column name first so that columns with dots in their
        // names (e.g. "customer.is_verified_email") resolve correctly.
        Column directMatch = table.getColumn(column);
        if (directMatch != null) {
            return directMatch.getType();
        }

        // Otherwise the name must be a base column followed by struct subfields.
        // A base column name may itself contain dots, so we try the candidate
        // base-column prefixes from the longest to the shortest. A prefix is only
        // accepted when the remaining suffix fully resolves through struct fields,
        // which both prefers the most specific base column when several prefixes
        // exist (e.g. "customer" vs "customer.profile") and avoids returning a
        // wrong type or NPE-ing when a subfield does not exist.
        for (int end = column.lastIndexOf('.'); end > 0; end = column.lastIndexOf('.', end - 1)) {
            String prefix = column.substring(0, end);
            Column base = table.getColumn(prefix);
            if (base == null) {
                continue;
            }
            Type resolved = resolveStructFields(base.getType(), column.substring(end + 1));
            if (resolved != null) {
                return resolved;
            }
        }

        ErrorReport.reportSemanticException(ErrorCode.ERR_BAD_FIELD_ERROR, column, table.getName());
        return null;
    }

    // Walk a dotted subfield path (e.g. "address.zip") through a struct type.
    // Returns the resolved leaf type, or null if any segment is not a struct
    // field, so callers can fall back to trying a different base column.
    private static Type resolveStructFields(Type type, String fieldPath) {
        for (String fieldName : fieldPath.split("\\.")) {
            if (!type.isStructType()) {
                return null;
            }
            StructType structType = (StructType) type;
            if (!structType.containsField(fieldName)) {
                return null;
            }
            type = structType.getField(fieldName).getType();
        }
        return type;
    }

    // Use murmur3_128 hash function to break up the partitionName as randomly and scattered as possible,
    // and return an ordered list of partitionNames.
    // In order to ensure more accurate sampling, put min and max in the sampled result.
    public static List<String> getRandomPartitionsSample(List<String> partitions, int sampleSize) {
        checkArgument(sampleSize > 0, "sampleSize is expected to be greater than zero");

        if (partitions.size() <= sampleSize) {
            return partitions;
        }

        List<String> result = new ArrayList<>();
        int left = sampleSize;
        String min = partitions.get(0);
        String max = partitions.get(0);
        for (String partition : partitions) {
            if (partition.compareTo(min) < 0) {
                min = partition;
            } else if (partition.compareTo(max) > 0) {
                max = partition;
            }
        }

        result.add(min);
        left--;
        if (left > 0) {
            result.add(max);
            left--;
        }

        if (left > 0) {
            HashFunction hashFunction = Hashing.murmur3_128();
            Comparator<Map.Entry<String, Long>> hashComparator = Map.Entry.<String, Long>comparingByValue()
                    .thenComparing(Map.Entry::getKey);

            partitions.stream()
                    .filter(partition -> !result.contains(partition))
                    .map(partition -> immutableEntry(partition, hashFunction.hashUnencodedChars(partition).asLong()))
                    .sorted(hashComparator)
                    .limit(left)
                    .forEachOrdered(entry -> result.add(entry.getKey()));
        }
        return Lists.newArrayList(result);
    }

    private static boolean holdsNullValue(String partitionName, Collection<String> nullValues) {
        try {
            for (String value : PartitionUtil.toPartitionValues(partitionName)) {
                if (nullValues.contains(value)) {
                    return true;
                }
            }
        } catch (Exception e) {
            // Not a key=value name: nothing to tell, treat it as a regular partition.
        }
        return false;
    }

    // Outlier partitions for a stratified sample: those holding the null value of a partition column, and those
    // larger than OUTLIER_SIZE_FACTOR times the median partition. Both are rarely like the rest - the writer puts
    // every row it cannot place into the null partition - so the sample reads them as a stratum of their own
    // instead of averaging them into the regular partitions. Null-value partitions are always taken (while the
    // sample has room); the large ones are taken largest first while what they add to the read stays within
    // `budgetRatio` of what the regular partitions are expected to read (the rest of the sample times their mean
    // size), each counted at most `readCap` (the per-query scan cap in the unit of `sizes`; <= 0 means none). `sizes` (rows, or bytes when rows are unknown) must cover every partition; empty when there
    // is nothing to go on.
    public static final double OUTLIER_SIZE_FACTOR = 8;

    public static List<String> pickOutlierPartitions(List<String> partitions, int sampleSize,
                                                     Collection<String> nullValues, Map<String, Long> sizes,
                                                     long readCap, double budgetRatio) {
        if (sampleSize < 2 || partitions.size() <= sampleSize || sizes.isEmpty() || budgetRatio <= 0) {
            return Collections.emptyList();
        }
        List<Long> sorted = partitions.stream().map(p -> sizes.getOrDefault(p, 0L)).sorted()
                .collect(Collectors.toList());
        double median = sorted.get(sorted.size() / 2);
        List<String> candidates = new ArrayList<>();
        for (String partition : partitions) {
            long size = sizes.getOrDefault(partition, 0L);
            if (size > 0 && (holdsNullValue(partition, nullValues) || size > OUTLIER_SIZE_FACTOR * median)) {
                candidates.add(partition);
            }
        }
        candidates.sort(Comparator.comparingLong((String p) -> sizes.getOrDefault(p, 0L)).reversed()
                .thenComparing(Comparator.naturalOrder()));
        // What the regular sample is expected to read is its partitions' mean size, not the median: sizes are
        // skewed, and the median sits well below the mean.
        Set<String> candidateSet = new HashSet<>(candidates);
        double regularTotal = 0;
        int regularCount = 0;
        for (String partition : partitions) {
            if (!candidateSet.contains(partition)) {
                regularTotal += sizes.getOrDefault(partition, 0L);
                regularCount++;
            }
        }
        double mean = regularCount > 0 ? regularTotal / regularCount : median;
        List<String> outliers = new ArrayList<>();
        double used = 0;
        // Null-value partitions first and regardless of the budget: whatever share of the table they hold, their
        // nulls are not like the rest, and each is one query bounded by the scan cap (a truncated read is scaled
        // back to the partition's total). The budget bounds the large ones, of which a skewed table can have many.
        for (String partition : candidates) {
            if (holdsNullValue(partition, nullValues) && outliers.size() + 1 < sampleSize) {
                outliers.add(partition);
            }
        }
        for (String partition : candidates) {
            if (outliers.contains(partition)) {
                continue;
            }
            long size = sizes.get(partition);
            double read = readCap > 0 ? Math.min(size, readCap) : size;
            double budget = budgetRatio * (sampleSize - outliers.size() - 1) * mean;
            if (outliers.size() + 1 >= sampleSize || used + read > budget) {
                continue;
            }
            outliers.add(partition);
            used += read;
        }
        return outliers;
    }

    public static List<String> getLatestPartitionsSample(List<String> partitions, int sampleSize) {
        return getLatestPartitionsSample(partitions, sampleSize, Collections.emptySet());
    }

    // Same as above, but a partition holding the null value of some partition column (Iceberg `null`, Hive
    // `__HIVE_DEFAULT_PARTITION__`; see `nullValues`) is only picked once every other partition is. Its name
    // compares above every value of the column, so it would always be taken as the "latest" partition, and it is
    // rarely like the others: rows the writer could not place in a partition all land in it, so it can be many
    // times a regular partition's size, with a very different null rate in the other columns - and the read path
    // scales the sampled partitions' average up to the whole table.
    public static List<String> getLatestPartitionsSample(List<String> partitions, int sampleSize,
                                                         Collection<String> nullValues) {
        return getLatestPartitionsSample(partitions, sampleSize, nullValues, false);
    }

    // `nullAsCandidates`: the null-value partitions stay candidates of the hash stretches instead of being left
    // out, though never the min/max boundary. A stratified sample needs this for those it could not afford to
    // read as outliers: the estimate scales to every partition's rows, so none may be ruled out of the pick.
    public static List<String> getLatestPartitionsSample(List<String> partitions, int sampleSize,
                                                         Collection<String> nullValues, boolean nullAsCandidates) {
        checkArgument(sampleSize > 0, "sampleSize is expected to be greater than zero");
        if (!nullValues.isEmpty() && partitions.size() > sampleSize) {
            List<String> regular = new ArrayList<>();
            List<String> withNull = new ArrayList<>();
            for (String partition : partitions) {
                if (holdsNullValue(partition, nullValues)) {
                    withNull.add(partition);
                } else {
                    regular.add(partition);
                }
            }
            if (!withNull.isEmpty()) {
                if (regular.size() >= sampleSize) {
                    return nullAsCandidates ? spreadSample(regular, partitions, sampleSize)
                            : getLatestPartitionsSample(regular, sampleSize, Collections.emptySet());
                }
                List<String> result = new ArrayList<>(regular);
                withNull.stream().sorted().limit(sampleSize - regular.size()).forEachOrdered(result::add);
                return result;
            }
        }

        if (partitions.size() <= sampleSize) {
            return partitions;
        }
        return spreadSample(partitions, partitions, sampleSize);
    }

    // max and min of `boundaries`, then one pick per equal stretch of the rest of `partitions`.
    private static List<String> spreadSample(List<String> boundaries, List<String> partitions, int sampleSize) {
        LinkedHashSet<String> sortedSet = new LinkedHashSet<>();
        int left = sampleSize;
        String min = boundaries.get(0);
        String max = boundaries.get(0);
        for (String partition : boundaries) {
            if (partition.compareTo(min) < 0) {
                min = partition;
            } else if (partition.compareTo(max) > 0) {
                max = partition;
            }
        }

        sortedSet.add(max);
        left--;
        if (left > 0) {
            sortedSet.add(min);
            left--;
        }

        // The rest is spread over the whole range instead of being the latest partitions: the remaining partitions,
        // in name order, are cut into `left` equal stretches and each gives the one with the smallest hash. The
        // latest partitions are one stretch of time - a seasonal table makes them larger than the average one,
        // which the read path scales up to the whole table, and a column whose values change over time (a
        // versioned dimension key, an id that keeps growing) has values there that older partitions never hold,
        // which no extrapolation can recover from the sample. A plain hash pick fixes that too but clusters by
        // chance when the sample is small; one pick per stretch covers the range evenly, and taking the smallest
        // hash in each keeps the pick stable from one run to the next, where a fixed stride would shift every
        // pick whenever a partition is added. The max and min above still bound columns that grow with the key.
        if (left > 0) {
            HashFunction hashFunction = Hashing.murmur3_128();
            List<String> rest = partitions.stream()
                    .filter(partition -> !sortedSet.contains(partition))
                    .sorted()
                    .collect(Collectors.toList());
            int n = rest.size();
            for (int i = 0; i < left && i < n; i++) {
                int from = (int) ((long) i * n / left);
                int to = (int) ((long) (i + 1) * n / left);
                String pick = null;
                long pickHash = 0;
                for (int j = from; j < to; j++) {
                    long h = hashFunction.hashUnencodedChars(rest.get(j)).asLong();
                    if (pick == null || h < pickHash || (h == pickHash && rest.get(j).compareTo(pick) < 0)) {
                        pick = rest.get(j);
                        pickHash = h;
                    }
                }
                if (pick != null) {
                    sortedSet.add(pick);
                }
            }
        }

        return new ArrayList<>(sortedSet);
    }
}
