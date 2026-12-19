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

package com.starrocks.connector.odps;

import com.aliyun.odps.Odps;
import com.aliyun.odps.OdpsException;
import com.aliyun.odps.Partition;
import com.aliyun.odps.PartitionSpec;
import com.aliyun.odps.Project;
import com.aliyun.odps.rest.ResourceBuilder;
import com.aliyun.odps.security.SecurityManager;
import com.aliyun.odps.table.TableIdentifier;
import com.aliyun.odps.table.configuration.SplitOptions;
import com.aliyun.odps.table.enviroment.Credentials;
import com.aliyun.odps.table.enviroment.EnvironmentSettings;
import com.aliyun.odps.table.enviroment.RemoteEnvironment;
import com.aliyun.odps.table.read.TableBatchReadSession;
import com.aliyun.odps.table.read.TableReadSessionBuilder;
import com.aliyun.odps.table.read.split.InputSplit;
import com.aliyun.odps.table.read.split.InputSplitAssigner;
import com.aliyun.odps.utils.StringUtils;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.google.common.util.concurrent.MoreExecutors;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.OdpsTable;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.catalog.Table;
import com.starrocks.common.tvr.TvrVersionRange;
import com.starrocks.common.util.concurrent.lock.BlockingCallValidator;
import com.starrocks.common.util.concurrent.lock.LockInvariantViolationException;
import com.starrocks.connector.ConnectorMetadata;
import com.starrocks.connector.ConnectorMetadataRequestContext;
import com.starrocks.connector.ConnectorTableId;
import com.starrocks.connector.GetRemoteFilesParams;
import com.starrocks.connector.PartitionInfo;
import com.starrocks.connector.RemoteFileDesc;
import com.starrocks.connector.RemoteFileInfo;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.statistics.ConnectorNdvEstimator;
import com.starrocks.credential.CloudConfiguration;
import com.starrocks.credential.aliyun.AliyunCloudConfiguration;
import com.starrocks.credential.aliyun.AliyunCloudCredential;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.Statistics;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.stream.Collectors;

import static com.google.common.cache.CacheLoader.asyncReloading;
import static com.starrocks.connector.PartitionUtil.toHivePartitionName;
import static java.util.concurrent.TimeUnit.HOURS;

public class OdpsMetadata implements ConnectorMetadata {
    private static final String TABLE_DATA_RESOURCE = "table_data_resource";
    private static final Logger LOG = LogManager.getLogger(OdpsMetadata.class);
    public static final long NEVER_CACHE = 0;
    private final Odps odps;
    private final String catalogName;
    private final EnvironmentSettings settings;
    private final AliyunCloudCredential aliyunCloudCredential;
    private final OdpsProperties properties;

    private String catalogOwner;
    private LoadingCache<String, Set<String>> tableNameCache;
    private LoadingCache<OdpsTableName, OdpsTable> tableCache;
    private LoadingCache<OdpsTableName, List<Partition>> partitionCache;
    private final Optional<OdpsCacheUpdateProcessor> cacheUpdateProcessor;

    public OdpsMetadata(Odps odps, String catalogName, AliyunCloudCredential aliyunCloudCredential,
                        OdpsProperties properties) {
        this.odps = odps;
        this.catalogName = catalogName;
        this.aliyunCloudCredential = aliyunCloudCredential;
        this.properties = properties;
        settings = buildSettings(properties.get(OdpsProperties.TUNNEL_ENDPOINT));
        initMetaCache();
        this.cacheUpdateProcessor = Optional.of(new OdpsCacheUpdateProcessor(
                catalogName, odps, tableNameCache, tableCache, partitionCache));
    }

    private EnvironmentSettings buildSettings(String tunnelEndpoint) {
        EnvironmentSettings.Builder settingsBuilder =
                EnvironmentSettings.newBuilder().withServiceEndpoint(OdpsUtils.getEndpoint(odps))
                        .withCredentials(Credentials.newBuilder().withAccount(OdpsUtils.getAccount(odps)).build());
        if (!StringUtils.isNullOrEmpty(tunnelEndpoint)) {
            settingsBuilder.withTunnelEndpoint(tunnelEndpoint);
        }
        if (!StringUtils.isNullOrEmpty(properties.get(OdpsProperties.TUNNEL_QUOTA))) {
            settingsBuilder.withQuotaName(properties.get(OdpsProperties.TUNNEL_QUOTA));
        }
        return settingsBuilder.build();
    }

    public Optional<OdpsCacheUpdateProcessor> getCacheUpdateProcessor() {
        return cacheUpdateProcessor;
    }

    private void initMetaCache() {
        Executor executor = MoreExecutors.newDirectExecutorService();
        if (Boolean.parseBoolean(properties.get(OdpsProperties.ENABLE_TABLE_NAME_CACHE))) {
            tableNameCache =
                    newCacheBuilder(Long.parseLong(properties.get(OdpsProperties.TABLE_NAME_CACHE_EXPIRE_TIME)),
                            Long.parseLong(properties.get(OdpsProperties.PROJECT_CACHE_SIZE)))
                            .build(asyncReloading(CacheLoader.from(this::loadProjects), executor));
        } else {
            tableNameCache = newCacheBuilder(NEVER_CACHE, NEVER_CACHE)
                    .build(CacheLoader.from(this::loadProjects));
        }
        if (Boolean.parseBoolean(properties.get(OdpsProperties.ENABLE_TABLE_CACHE))) {
            tableCache = newCacheBuilder(Long.parseLong(properties.get(OdpsProperties.TABLE_CACHE_EXPIRE_TIME)),
                    Long.parseLong(properties.get(OdpsProperties.TABLE_CACHE_SIZE)))
                    .build(asyncReloading(CacheLoader.from(this::loadTable), executor));
        } else {
            tableCache = newCacheBuilder(NEVER_CACHE, NEVER_CACHE)
                    .build(asyncReloading(CacheLoader.from(this::loadTable), executor));
        }
        if (Boolean.parseBoolean(properties.get(OdpsProperties.ENABLE_PARTITION_CACHE))) {
            partitionCache = newCacheBuilder(Long.parseLong(properties.get(OdpsProperties.PARTITION_CACHE_EXPIRE_TIME)),
                    Long.parseLong(properties.get(OdpsProperties.PARTITION_CACHE_SIZE)))
                    .build(asyncReloading(CacheLoader.from(this::loadPartitions), executor));
        } else {
            partitionCache = newCacheBuilder(NEVER_CACHE, NEVER_CACHE)
                    .build(asyncReloading(CacheLoader.from(this::loadPartitions), executor));
        }
    }

    @Override
    public Table.TableType getTableType() {
        return Table.TableType.ODPS;
    }

    @Override
    public List<String> listDbNames(ConnectContext context) {
        // Uncached: a "whoami" security-manager query plus a project listing, both HTTP to the
        // MaxCompute endpoint. ODPS holds a third-party Odps object and calls it directly, so the
        // doors are the methods that call it -- the same shape as KuduMetadata.
        BlockingCallValidator.validateNotUnderLock("odps", catalogName);
        ImmutableList.Builder<String> builder = ImmutableList.builder();
        try {
            if (StringUtils.isNullOrEmpty(catalogOwner)) {
                SecurityManager sm = OdpsUtils.getSecurityManager(odps);
                String result = sm.runQuery("whoami", false);
                JsonObject js = JsonParser.parseString(result).getAsJsonObject();
                catalogOwner = js.get("DisplayName").getAsString();
            }
            Iterator<Project> iterator = OdpsUtils.getProjectIterator(odps, catalogOwner);
            while (iterator.hasNext()) {
                Project project = iterator.next();
                builder.add(project.getName());
            }
        } catch (OdpsException e) {
            e.printStackTrace();
            throw new StarRocksConnectorException("fail to list project names", e);
        }
        ImmutableList<String> databases = builder.build();
        if (databases.isEmpty()) {
            return ImmutableList.of(OdpsUtils.getDefaultProject(odps));
        }
        return databases;
    }

    @Override
    public Database getDb(ConnectContext context, String name) {
        try {
            return new Database(ConnectorTableId.CONNECTOR_ID_GENERATOR.getNextId().asLong(), name);
        } catch (StarRocksConnectorException e) {
            e.printStackTrace();
            return null;
        }
    }

    @Override
    public List<String> listTableNames(ConnectContext context, String dbName) {
        try {
            return new ArrayList<>(tableNameCache.get(dbName));
        } catch (ExecutionException e) {
            LOG.error("listTableNames error", e);
            return Collections.emptyList();
        }
    }

    private Set<String> loadProjects(String dbName) {
        // A cache loader, so it runs only on a miss -- Guava's asyncReloading defers the refresh of an
        // entry that already exists, never the first load, which happens on the calling thread.
        BlockingCallValidator.validateNotUnderLock("odps", catalogName);
        ImmutableSet.Builder<String> builder = ImmutableSet.builder();
        Iterator<com.aliyun.odps.Table> iterator = OdpsUtils.getOdpsTablesIterator(odps, dbName);
        while (iterator.hasNext()) {
            builder.add(iterator.next().getName());
        }
        return builder.build();
    }

    @Override
    public Table getTable(ConnectContext context, String dbName, String tblName) {
        return get(tableCache, OdpsTableName.of(dbName, tblName));
    }

    private OdpsTable loadTable(OdpsTableName odpsTableName) {
        // tableCache's loader; table.reload() below is the request.
        BlockingCallValidator.validateNotUnderLock("odps", catalogName);
        com.aliyun.odps.Table table = OdpsUtils.getOdpsTable(odps, odpsTableName);
        try {
            table.reload();
        } catch (OdpsException e) {
            return null;
        }
        return new OdpsTable(catalogName, table);
    }

    @Override
    public List<String> listPartitionNames(String databaseName, String tableName,
                                           ConnectorMetadataRequestContext requestContext) {
        OdpsTableName odpsTableName = OdpsTableName.of(databaseName, tableName);
        // TODO: perhaps not good to support users to fetch whole tables?
        List<Partition> partitions = get(partitionCache, odpsTableName);
        if (partitions == null || partitions.isEmpty()) {
            return Collections.emptyList();
        }
        return partitions.stream().map(Partition::getPartitionSpec)
                .map(p -> p.toString(false, true)).collect(
                        Collectors.toList());
    }

    @Override
    public List<String> listPartitionNamesByValue(String databaseName, String tableName,
                                                  List<Optional<String>> partitionValues) {
        List<Partition> partitions = get(partitionCache, OdpsTableName.of(databaseName, tableName));
        ImmutableList.Builder<String> builder = ImmutableList.builder();
        if (partitions == null || partitions.isEmpty()) {
            return builder.build();
        }
        List<PartitionSpec> partitionSpecs =
                partitions.stream().map(Partition::getPartitionSpec).collect(Collectors.toList());
        List<String> keys = new ArrayList<>(partitionSpecs.get(0).keys());
        for (PartitionSpec partitionSpec : partitionSpecs) {
            boolean present = true;
            for (int index = 0; index < keys.size(); index++) {
                String value = keys.get(index);
                if (partitionValues.get(index).isPresent() && partitionSpec.get(value) != null) {
                    if (!partitionSpec.get(value).equals(partitionValues.get(index).get())) {
                        present = false;
                        break;
                    }
                }
            }
            if (present) {
                builder.add(partitionSpec.toString(false, true));
            }
        }
        return builder.build();
    }

    @Override
    public Statistics getTableStatistics(OptimizerContext session,
                                         Table table,
                                         Map<ColumnRefOperator, Column> columns,
                                         List<PartitionKey> partitionKeys,
                                         ScalarOperator predicate,
                                         long limit,
                                         TvrVersionRange version) {
        Statistics.Builder builder = Statistics.builder();
        // cause we don't know the real schema in file，just use the default Row Count now
        long rowCount = 1;
        builder.setOutputRowCount(rowCount);
        for (Map.Entry<ColumnRefOperator, Column> entry : columns.entrySet()) {
            ConnectorNdvEstimator.TypeCategory cat =
                    ConnectorNdvEstimator.fromStarRocksType(entry.getValue().getType());
            double ndv = Math.max(1.0, Math.min(ConnectorNdvEstimator.typeNdv(cat, rowCount), rowCount));
            builder.addColumnStatistic(entry.getKey(), ColumnStatistic.builder()
                    .setDistinctValuesCount(ndv)
                    .setAverageRowSize(entry.getValue().getType().getTypeSize())
                    .setNullsFraction(0)
                    .setType(ColumnStatistic.StatisticType.ESTIMATE)
                    .build());
        }
        return builder.build();
    }

    private List<Partition> loadPartitions(OdpsTableName odpsTableName) {
        // partitionCache's loader; listing a table's partitions is one request per call.
        BlockingCallValidator.validateNotUnderLock("odps", catalogName);
        return OdpsUtils.getOdpsTablePartitions(odps, odpsTableName);
    }

    @Override
    public List<PartitionInfo> getPartitions(Table table, List<String> partitionNames) {
        if (partitionNames == null || partitionNames.isEmpty()) {
            return Collections.emptyList();
        }
        OdpsTable odpsTable = (OdpsTable) table;
        List<Partition> partitions = get(partitionCache,
                OdpsTableName.of(odpsTable.getCatalogDBName(), odpsTable.getCatalogTableName()));
        if (partitions == null || partitions.isEmpty()) {
            return Collections.emptyList();
        }
        Set<String> filter = new HashSet<>(partitionNames);
        return partitions.stream()
                .filter(partition -> filter.contains(partition.getPartitionSpec().toString(false, true)))
                .map(OdpsPartition::new).collect(Collectors.toList());
    }

    @Override
    public void refreshTable(String srDbName, Table table, List<String> partitionNames, boolean onlyCachedPartitions) {
        OdpsTableName odpsTableName = OdpsTableName.of(srDbName, table.getName());
        tableCache.invalidate(odpsTableName);
        get(tableCache, odpsTableName);
        if (!table.isUnPartitioned()) {
            partitionCache.invalidate(odpsTableName);
            get(partitionCache, odpsTableName);
        }

        if (partitionNames != null && !partitionNames.isEmpty()) {
            cacheUpdateProcessor.ifPresent(processor -> processor.refreshPartition(table, partitionNames));
        } else {
            cacheUpdateProcessor.ifPresent(processor -> processor.refreshTable(srDbName, table, onlyCachedPartitions));
        }
    }

    @Override
    public List<RemoteFileInfo> getRemoteFiles(Table table, GetRemoteFilesParams params) {
        // add scanBuilder param for mock
        return getRemoteFiles(table, params, new TableReadSessionBuilder());
    }

    public List<RemoteFileInfo> getRemoteFiles(Table table, GetRemoteFilesParams params,
                                               TableReadSessionBuilder scanBuilder) {
        RemoteFileInfo remoteFileInfo = new RemoteFileInfo();
        OdpsTable odpsTable = (OdpsTable) table;
        Set<String> set = new HashSet<>(params.getFieldNames());
        List<String> orderedColumnNames = new ArrayList<>();
        for (Column column : odpsTable.getFullSchema()) {
            if (set.contains(column.getName())) {
                orderedColumnNames.add(column.getName());
            }
        }
        List<PartitionSpec> partitionSpecs = new ArrayList<>();
        if (params.getPartitionKeys() != null) {
            for (PartitionKey partitionKey : params.getPartitionKeys()) {
                String hivePartitionName = toHivePartitionName(odpsTable.getPartitionColumnNames(), partitionKey);
                if (!hivePartitionName.isEmpty()) {
                    partitionSpecs.add(new PartitionSpec(hivePartitionName));
                }
            }
        }
        try {
            LOG.info("get remote file infos, project:{}, table:{}, columns:{}", odpsTable.getCatalogDBName(),
                    odpsTable.getCatalogTableName(), params.getFieldNames());
            TableReadSessionBuilder tableReadSessionBuilder =
                    scanBuilder.identifier(TableIdentifier.of(odpsTable.getCatalogDBName(), odpsTable.getCatalogTableName()))
                            .requiredDataColumns(orderedColumnNames)
                            .requiredPartitions(partitionSpecs);
            OdpsSplitsInfo odpsSplitsInfo = planSplits(tableReadSessionBuilder, params.getLimit());
            OdpsRemoteFileDesc odpsRemoteFileDesc = OdpsRemoteFileDesc.createOdpsRemoteFileDesc(odpsSplitsInfo);
            List<RemoteFileDesc> remoteFileDescs = ImmutableList.of(odpsRemoteFileDesc);
            remoteFileInfo.setFiles(remoteFileDescs);
            return Lists.newArrayList(remoteFileInfo);
        } catch (Exception e) {
            LockInvariantViolationException.rethrowIfRefusal(e);
            LOG.error("getRemoteFileInfos error", e);
            throw new StarRocksConnectorException("Encounter error when try to split the maxcompute table: " + e.getMessage(), e);
        }
    }

    private OdpsSplitsInfo planSplits(TableReadSessionBuilder builder, long limit) throws IOException {
        String policy = properties.get(OdpsProperties.SPLIT_POLICY);
        OdpsSplitsInfo.SplitPolicy splitPolicy = switch (policy) {
            case OdpsProperties.SIZE -> OdpsSplitsInfo.SplitPolicy.SIZE;
            case OdpsProperties.ROW_OFFSET -> OdpsSplitsInfo.SplitPolicy.ROW_OFFSET;
            default -> throw new StarRocksConnectorException("unsupported split policy: " + policy);
        };
        // Both endpoint discovery and session creation can issue requests.
        BlockingCallValidator.validateNotUnderLock("odps", catalogName);
        boolean byRow = splitPolicy == OdpsSplitsInfo.SplitPolicy.ROW_OFFSET;
        long rowsPerSplit = byRow ? Long.parseLong(properties.get(OdpsProperties.SPLIT_ROW_COUNT)) : 0;
        if (byRow && rowsPerSplit <= 0) {
            throw new StarRocksConnectorException(OdpsProperties.SPLIT_ROW_COUNT + " must be positive");
        }
        SessionVariable variables = ConnectContext.getSessionVariableOrDefault();
        boolean useJniReader = variables.isEnableOdpsJniReader();
        TableIdentifier identifier = builder.getIdentifier();
        EnvironmentSettings scanSettings = useJniReader ? settings : resolveNativeSettings(identifier);
        SplitOptions options = byRow ? SplitOptions.newBuilder().SplitByRowOffset().build() : SplitOptions.createDefault();
        // Extended IPC allows Tunnel to choose dictionary encoding. JNI always requests standard IPC.
        TableBatchReadSession session = builder.withSettings(scanSettings).withSplitOptions(options)
                .enableExtendedArrowIPC(!useJniReader && variables.isEnableOdpsDictEncoding())
                .buildBatchReadSession();
        InputSplitAssigner assigner = session.getInputSplitAssigner();
        List<InputSplit> splits = byRow ? buildRowOffsetSplits(assigner, rowsPerSplit, limit)
                : Arrays.asList(assigner.getAllSplits());

        Map<String, String> splitProperties = new HashMap<>();
        splitProperties.put("tunnel_endpoint", scanSettings.getTunnelEndpoint().orElse(""));
        splitProperties.put("quota_name", properties.get(OdpsProperties.TUNNEL_QUOTA));
        if (!useJniReader) {
            splitProperties.put(TABLE_DATA_RESOURCE, ResourceBuilder.buildTableDataResource("v1",
                    identifier.getProject(), identifier.getSchema(), identifier.getTable()));
        }
        return new OdpsSplitsInfo(splits, splitPolicy, splitProperties, useJniReader);
    }

    private EnvironmentSettings resolveNativeSettings(TableIdentifier identifier) {
        if (settings.getTunnelEndpoint().isPresent()) {
            return settings;
        }
        // Pin the session and all its splits to one endpoint without changing the catalog settings.
        String endpoint = new RemoteEnvironment(settings).getTunnelEndpoint(identifier.getProject());
        if (endpoint == null || endpoint.isBlank()) {
            throw new StarRocksConnectorException("ODPS Tunnel endpoint discovery returned an empty endpoint");
        }
        return buildSettings(endpoint);
    }

    private static List<InputSplit> buildRowOffsetSplits(InputSplitAssigner assigner, long rowsPerSplit, long limit) {
        List<InputSplit> splits = new ArrayList<>();
        long totalRowCount = assigner.getTotalRowCount();
        if (limit >= 0) {
            totalRowCount = Math.min(totalRowCount, limit);
        }
        // Never send a zero-length range to Tunnel for an empty table or LIMIT 0.
        for (long start = 0; start < totalRowCount; ) {
            long count = Math.min(rowsPerSplit, totalRowCount - start);
            splits.add(assigner.getSplitByRowOffset(start, count));
            start += count;
        }
        return splits;
    }

    @Override
    public CloudConfiguration getCloudConfiguration() {
        AliyunCloudConfiguration configuration = new AliyunCloudConfiguration(aliyunCloudCredential);
        configuration.loadCommonFields(new HashMap<>(0));
        return configuration;
    }

    private static CacheBuilder<Object, Object> newCacheBuilder(long expiresAfterWriteSec, long maximumSize) {
        CacheBuilder<Object, Object> cacheBuilder = CacheBuilder.newBuilder();
        if (expiresAfterWriteSec >= 0) {
            cacheBuilder.expireAfterWrite(expiresAfterWriteSec, HOURS);
        }
        cacheBuilder.maximumSize(maximumSize);
        return cacheBuilder;
    }

    private static <K, V> V get(LoadingCache<K, V> cache, K key) {
        try {
            return cache.get(key);
        } catch (Exception e) {
            // A miss loads on this thread, and the loaders below are guarded. Guava wraps whatever they
            // throw, and answering null to a refusal would turn it into "no such table" or an empty
            // partition list -- a wrong answer instead of a refused remote call, which is the one outcome
            // the check must never produce.
            LockInvariantViolationException.rethrowIfRefusal(e);
            return null;
        }
    }
}
