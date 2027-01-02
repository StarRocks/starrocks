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

package com.starrocks.connector.hive;

import com.github.benmanes.caffeine.cache.AsyncCacheLoader;
import com.github.benmanes.caffeine.cache.AsyncLoadingCache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.google.common.annotations.GwtIncompatible;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Streams;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.google.common.util.concurrent.UncheckedExecutionException;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.HiveTable;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.connector.DatabaseTableName;
import com.starrocks.connector.PartitionUtil;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.hive.events.MetastoreNotificationFetchException;
import com.starrocks.connector.metastore.CachingMetastore;
import com.starrocks.connector.metastore.MetastoreTable;
import org.apache.hadoop.hive.metastore.api.NoSuchObjectException;
import org.apache.hadoop.hive.metastore.api.NotificationEventResponse;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.jetbrains.annotations.NotNull;

import java.lang.reflect.InvocationTargetException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Throwables.throwIfInstanceOf;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.cache.CacheLoader.asyncReloading;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static com.starrocks.connector.hive.HiveMetadata.useMetadataCache;

public class CachingHiveMetastore extends CachingMetastore implements IHiveMetastore {
    private static final Logger LOG = LogManager.getLogger(CachingHiveMetastore.class);

    private final boolean enableListNameCache;
    protected final IHiveMetastore metastore;
    private final Executor partitionStatsCacheExecutor;

    private final Map<DatabaseTableName, Long> lastAccessTimeMap;

    // Partition entries due for a refresh, per table, waiting for the one task that reloads them together.
    //
    // The cache refreshes an entry once it is older than the refresh interval, one entry at a time. A caller
    // that reads many partitions of a table (query planning, or the table's last update time for a statistics
    // check) therefore used to send one get_partition per partition. Queue them instead, and let a single task
    // on partitionReloadExecutor load everything queued for the table with getPartitionsByNames, which batches
    // by max_hive_partitions_per_rpc.
    private final Map<DatabaseTableName, Map<HivePartitionName, SettableFuture<Partition>>> pendingPartitionReloads =
            new HashMap<>();
    private final Executor partitionReloadExecutor;
    // Tables whose batched reload this thread is holding back until its multi-partition read has queued every
    // stale entry (see getPartitionsByNames). The cache calls reload() on the reading thread, so without this a
    // fast executor could flush the first entry before the read reaches the others, one request per entry.
    private final ThreadLocal<Set<DatabaseTableName>> deferredPartitionReloads = new ThreadLocal<>();
    private final Set<DatabaseTableName> refreshingPartitionStatsTables;

    // eg: HivePartitionValue -> List("year=2022/month=10", "year=2022/month=11")
    protected LoadingCache<HivePartitionValue, List<String>> partitionKeysCache;

    // eg: "year=2022/month=10" -> Partition
    protected LoadingCache<HivePartitionName, Partition> partitionCache;
    protected LoadingCache<DatabaseTableName, HivePartitionStats> tableStatsCache;
    protected AsyncLoadingCache<HivePartitionName, HivePartitionStats> partitionStatsCache;
    protected Cache<DatabaseTableName, String> hmsExternalTableCache;
    protected Cache<DatabaseTableName, String> avroSchemaCache;
    private final Optional<AvroSchemaResolver> avroSchemaResolver;

    public static CachingHiveMetastore createQueryLevelInstance(IHiveMetastore metastore, long perQueryCacheMaxSize) {
        return createQueryLevelInstance(metastore, perQueryCacheMaxSize, Optional.empty());
    }

    public static CachingHiveMetastore createQueryLevelInstance(
            IHiveMetastore metastore, long perQueryCacheMaxSize, Optional<AvroSchemaResolver> avroSchemaResolver) {
        return new CachingHiveMetastore(metastore, newDirectExecutorService(), newDirectExecutorService(), NEVER_EVICT,
                NEVER_REFRESH, perQueryCacheMaxSize, true, avroSchemaResolver);
    }

    public static CachingHiveMetastore createCatalogLevelInstance(IHiveMetastore metastore, Executor executor,
                                                                  Executor partitionExecutor, long expireAfterWrite,
                                                                  long refreshInterval, long maxSize,
                                                                  boolean enableListNamesCache) {
        return createCatalogLevelInstance(metastore, executor, partitionExecutor, expireAfterWrite, refreshInterval,
                maxSize, enableListNamesCache, Optional.empty());
    }

    public static CachingHiveMetastore createCatalogLevelInstance(IHiveMetastore metastore, Executor executor,
            Executor partitionExecutor, long expireAfterWrite, long refreshInterval, long maxSize,
            boolean enableListNamesCache, Optional<AvroSchemaResolver> avroSchemaResolver) {
        return new CachingHiveMetastore(metastore, executor, partitionExecutor, expireAfterWrite, refreshInterval,
                maxSize, enableListNamesCache, avroSchemaResolver);
    }

    /** The metastore under this cache and those it wraps: for a background read that must not fill them. */
    IHiveMetastore uncached() {
        IHiveMetastore uncached = metastore;
        while (uncached instanceof CachingHiveMetastore caching) {
            uncached = caching.metastore;
        }
        return uncached;
    }

    public static class PartitionStatisticsLoader implements AsyncCacheLoader<HivePartitionName, HivePartitionStats> {
        protected final CachingHiveMetastore metastore;

        public PartitionStatisticsLoader(CachingHiveMetastore metastore) {
            this.metastore = metastore;
        }

        @Override
        public @NonNull CompletableFuture<HivePartitionStats> asyncLoad(@NonNull HivePartitionName key,
                                                                        @NonNull Executor executor) {
            return CompletableFuture.supplyAsync(() -> metastore.loadPartitionStatistics(key), executor);
        }

        @Override
        public @NonNull CompletableFuture<Map<HivePartitionName, HivePartitionStats>>
        asyncLoadAll(@NonNull Iterable<? extends @NonNull HivePartitionName> cacheKey, @NonNull Executor executor) {
            return CompletableFuture.supplyAsync(() -> metastore.loadPartitionsStatistics(cacheKey), executor);
        }
    }

    protected CachingHiveMetastore(IHiveMetastore metastore, Executor executor, Executor partitionExecutor,
                                   long expireAfterWriteSec, long refreshIntervalSec, long maxSize,
                                   boolean enableListNamesCache) {
        this(metastore, executor, partitionExecutor, expireAfterWriteSec, refreshIntervalSec, maxSize,
                enableListNamesCache, Optional.empty());
    }

    protected CachingHiveMetastore(IHiveMetastore metastore, Executor executor, Executor partitionExecutor,
            long expireAfterWriteSec, long refreshIntervalSec, long maxSize, boolean enableListNamesCache,
            Optional<AvroSchemaResolver> avroSchemaResolver) {
        super(executor, expireAfterWriteSec, refreshIntervalSec, maxSize);
        this.metastore = metastore;
        this.partitionStatsCacheExecutor = executor;
        this.enableListNameCache = enableListNamesCache;
        this.lastAccessTimeMap = Maps.newConcurrentMap();
        this.refreshingPartitionStatsTables = ConcurrentHashMap.newKeySet();
        this.avroSchemaResolver = avroSchemaResolver;

        // The list names interface of hive metastore latency is very low, so we default to pull the latest every time.
        if (enableListNamesCache) {
            partitionKeysCache = newCacheBuilder(expireAfterWriteSec, refreshIntervalSec, maxSize)
                    .build(asyncReloading(CacheLoader.from(this::loadPartitionKeys), executor));
        } else {
            partitionKeysCache = newCacheBuilder(NEVER_CACHE, NEVER_CACHE, NEVER_CACHE)
                    .build(asyncReloading(CacheLoader.from(this::loadPartitionKeys), executor));
        }

        hmsExternalTableCache = newCacheBuilder(expireAfterWriteSec, NEVER_REFRESH, maxSize).build();
        this.partitionReloadExecutor = partitionExecutor;
        // Not wrapped in asyncReloading: reload() only queues the entry, and the reloads of one table are
        // loaded together on partitionExecutor (see reloadPartitionInBatch).
        partitionCache = newCacheBuilder(expireAfterWriteSec, refreshIntervalSec, maxSize)
                .build(new CacheLoader<HivePartitionName, Partition>() {
                    @Override
                    public Partition load(@NotNull HivePartitionName key) {
                        return loadPartition(key);
                    }

                    @Override
                    @GwtIncompatible
                    public ListenableFuture<Partition> reload(
                            @NotNull HivePartitionName key, @NotNull Partition oldValue) {
                        if (isCachedExternalTable(key.getDatabaseTableName())) {
                            return reloadPartitionInBatch(key);
                        }
                        return Futures.immediateFuture(oldValue);
                    }

                    @Override
                    public Map<HivePartitionName, Partition> loadAll(
                            @NotNull Iterable<? extends HivePartitionName> partitionKeys) {
                        return loadPartitionsByNames(partitionKeys);
                    }
                });

        tableStatsCache = newCacheBuilder(expireAfterWriteSec, refreshIntervalSec, maxSize)
                .build(asyncReloading(CacheLoader.from(this::loadTableStatistics), executor));

        avroSchemaCache = newCacheBuilder(expireAfterWriteSec, NEVER_REFRESH, maxSize).build();

        // Partition stats refresh is driven exclusively by refreshTable() (background
        // metadata daemon or explicit REFRESH EXTERNAL TABLE); per-key refreshAfterWrite
        // on top of that amplifies HMS load on large partitioned tables.
        Caffeine<Object, Object> builder = Caffeine.newBuilder().maximumSize(maxSize)
                .executor(partitionStatsCacheExecutor);
        if (expireAfterWriteSec > 0) {
            builder.expireAfterWrite(expireAfterWriteSec, TimeUnit.SECONDS);
        }
        partitionStatsCache = builder.buildAsync(new PartitionStatisticsLoader(this));
    }

    public List<String> getAllDatabaseNames() {
        return get(databaseNamesCache, "");
    }

    public List<String> loadAllDatabaseNames() {
        return metastore.getAllDatabaseNames();
    }

    @Override
    public void createDb(String dbName, Map<String, String> properties) {
        try {
            metastore.createDb(dbName, properties);
        } finally {
            invalidateDatabase(dbName);
        }
    }

    @Override
    public void dropDb(String dbName, boolean deleteData) {
        try {
            metastore.dropDb(dbName, deleteData);
        } finally {
            invalidateDatabase(dbName);
        }
    }

    public List<String> getAllTableNames(String dbName) {
        return get(tableNamesCache, dbName);
    }

    public Set<DatabaseTableName> getCachedTableNames() {
        // use partition cache to get all cached table names because partition cache is more accurate,
        // table cache will be cached when user use `use catalog.db` command.
        return partitionCache.asMap().keySet().stream().map(hivePartitionName ->
                DatabaseTableName.of(hivePartitionName.getDatabaseName(), hivePartitionName.getTableName())).collect(
                Collectors.toSet());
    }

    public void createTable(String dbName, Table table) {
        try {
            metastore.createTable(dbName, table);
        } finally {
            invalidateTable(dbName, table.getName());
        }
    }

    @Override
    public void dropTable(String dbName, String tableName) {
        try {
            metastore.dropTable(dbName, tableName);
        } finally {
            invalidateTable(dbName, tableName);
        }
    }

    @Override
    public Map<HivePartitionName, Partition> getCachedPartitions(List<HivePartitionName> hivePartitionName) {
        return partitionCache.getAllPresent(hivePartitionName);
    }

    @Override
    public Map<HivePartitionName, Partition> getAllCachedPartitions() {
        return Maps.newHashMap(partitionCache.asMap());
    }

    /** The partitions of this table that this level has cached, without loading any. */
    public Map<HivePartitionName, Partition> getCachedPartitionsOfTable(String dbName, String tableName) {
        return partitionCache.getAllPresent(getPresentPartitionNames(partitionCache, dbName, tableName));
    }

    public List<String> loadAllTableNames(String dbName) {
        return metastore.getAllTableNames(dbName);
    }

    @Override
    public List<String> getPartitionKeysByValue(String dbName, String tableName, List<Optional<String>> partitionValues) {
        DatabaseTableName databaseTableName = DatabaseTableName.of(dbName, tableName);
        HivePartitionValue hivePartitionValue = HivePartitionValue.of(databaseTableName, partitionValues);
        if (metastore instanceof CachingHiveMetastore catalogLevel) {
            Table table = getTable(dbName, tableName);
            if (table.isHiveTable() && !useMetadataCache()) {
                // Past both levels, from the metastore itself, caching nothing. Dropping the cached names and loading
                // through the cache let a background refresh that read them before the drop fill it with what it read.
                return catalogLevel.metastore.getPartitionKeysByValue(dbName, tableName, partitionValues);
            }
        }
        // update last access time
        lastAccessTimeMap.put(databaseTableName, System.currentTimeMillis());
        // first check if the all partition keys are cached
        HivePartitionValue allPartitionValue = HivePartitionValue.of(databaseTableName, HivePartitionValue.ALL_PARTITION_VALUES);
        if (partitionKeysCache.asMap().containsKey(allPartitionValue)) {
            List<String> allPartitionNames = get(partitionKeysCache, allPartitionValue);
            if (partitionValues.stream().noneMatch(Optional::isPresent)) {
                // no need to filter partition names by values
                return allPartitionNames;
            }
            return PartitionUtil.getFilteredPartitionKeys(allPartitionNames, partitionValues);
        }
        return get(partitionKeysCache, hivePartitionValue);
    }

    @Override
    public boolean hasCachedAllPartitionKeys(String dbName, String tableName) {
        if (!useMetadataCache()) {
            return false;
        }
        DatabaseTableName databaseTableName = DatabaseTableName.of(dbName, tableName);
        HivePartitionValue allPartitionValue =
                HivePartitionValue.of(databaseTableName, HivePartitionValue.ALL_PARTITION_VALUES);
        if (partitionKeysCache.getIfPresent(allPartitionValue) != null) {
            return true;
        }
        return metastore.hasCachedAllPartitionKeys(dbName, tableName);
    }

    @Override
    public Optional<Map<String, Partition>> getPartitionsByFilter(String dbName, String tableName,
                                                                  List<String> partitionColumnNames, String filter,
                                                                  int maxPartitions) {
        DatabaseTableName databaseTableName = DatabaseTableName.of(dbName, tableName);
        if (!useMetadataCache()) {
            if (metastore instanceof CachingHiveMetastore catalogLevel) {
                return catalogLevel.metastore.getPartitionsByFilter(
                        dbName, tableName, partitionColumnNames, filter, maxPartitions);
            }
            return metastore.getPartitionsByFilter(dbName, tableName, partitionColumnNames, filter, maxPartitions);
        }

        lastAccessTimeMap.put(databaseTableName, System.currentTimeMillis());
        Optional<Map<String, Partition>> partitions =
                metastore.getPartitionsByFilter(dbName, tableName, partitionColumnNames, filter, maxPartitions);
        partitions.ifPresent(result -> {
            Map<HivePartitionName, Partition> cachedPartitions = result.entrySet().stream()
                    .collect(Collectors.toMap(
                            entry -> HivePartitionName.of(dbName, tableName, entry.getKey()),
                            Map.Entry::getValue));
            partitionCache.putAll(cachedPartitions);
        });
        return partitions;
    }

    @Override
    public boolean partitionExists(Table table, List<String> partitionValues) {
        return metastore.partitionExists(table, partitionValues);
    }

    private List<String> loadPartitionKeys(HivePartitionValue hivePartitionValue) {
        return metastore.getPartitionKeysByValue(hivePartitionValue.getHiveTableName().getDatabaseName(),
                hivePartitionValue.getHiveTableName().getTableName(), hivePartitionValue.getPartitionValues());
    }

    public Database getDb(String dbName) {
        return get(databaseCache, dbName);
    }

    public Database loadDb(String dbName) {
        return metastore.getDb(dbName);
    }

    @Override
    public MetastoreTable getMetastoreTable(String dbName, String tableName) {
        return metastore.getMetastoreTable(dbName, tableName);
    }

    public Table getTable(String dbName, String tableName) {
        return get(tableCache, DatabaseTableName.of(dbName, tableName));
    }

    // The cached table, or null: never loads it
    public Table getTableIfPresent(String dbName, String tableName) {
        return tableCache.getIfPresent(DatabaseTableName.of(dbName, tableName));
    }

    public boolean tableExists(String dbName, String tableName) {
        return metastore.tableExists(dbName, tableName);
    }

    public Table loadTable(DatabaseTableName databaseTableName) {
        Table table = metastore.getTable(databaseTableName.getDatabaseName(), databaseTableName.getTableName());
        if (table instanceof HiveTable hiveTable) {
            String avroSchema = avroSchemaCache.getIfPresent(databaseTableName);
            if (avroSchema == null) {
                Optional<String> schemaOpt = avroSchemaResolver.flatMap(resolver -> resolver.resolve(hiveTable));
                if (schemaOpt.isPresent()) {
                    avroSchema = schemaOpt.get();
                    avroSchemaCache.put(databaseTableName, avroSchema);
                }
            }
            if (avroSchema != null) {
                hiveTable.setAvroSchemaJson(avroSchema);
            }
        }
        if (table.isHMSExternalTable()) {
            hmsExternalTableCache.put(databaseTableName, databaseTableName.toString());
        }
        return table;
    }

    public Partition getPartition(String dbName, String tblName, List<String> partitionValues) {
        return get(partitionCache, HivePartitionName.of(dbName, tblName, partitionValues));
    }

    public Partition loadPartition(HivePartitionName key) {
        return metastore.getPartition(key.getDatabaseName(), key.getTableName(), key.getPartitionValues());
    }

    // Queues the entry for the table's next batched reload; see pendingPartitionReloads.
    @VisibleForTesting
    ListenableFuture<Partition> reloadPartitionInBatch(HivePartitionName key) {
        DatabaseTableName tableName = key.getDatabaseTableName();
        SettableFuture<Partition> future;
        boolean scheduleFlush;
        synchronized (pendingPartitionReloads) {
            Map<HivePartitionName, SettableFuture<Partition>> pending = pendingPartitionReloads.get(tableName);
            scheduleFlush = pending == null;
            if (scheduleFlush) {
                pending = new LinkedHashMap<>();
                pendingPartitionReloads.put(tableName, pending);
            }
            future = pending.computeIfAbsent(key, k -> SettableFuture.create());
        }
        if (scheduleFlush) {
            Set<DatabaseTableName> deferred = deferredPartitionReloads.get();
            if (deferred != null) {
                deferred.add(tableName);
            } else {
                schedulePartitionReloads(tableName);
            }
        }
        return future;
    }

    private void schedulePartitionReloads(DatabaseTableName tableName) {
        try {
            partitionReloadExecutor.execute(() -> flushPartitionReloads(tableName));
        } catch (RejectedExecutionException e) {
            flushPartitionReloads(tableName);
        }
    }

    // Reloads everything queued for the table in one getPartitionsByNames. Entries cached by partition values
    // (no partition name), and every entry when the request fails as a whole (a partition dropped meanwhile fails
    // the entire request), are reloaded one by one as before, so one bad partition does not keep the others
    // stale.
    private void flushPartitionReloads(DatabaseTableName tableName) {
        Map<HivePartitionName, SettableFuture<Partition>> batch;
        synchronized (pendingPartitionReloads) {
            batch = pendingPartitionReloads.remove(tableName);
        }
        if (batch == null) {
            return;
        }
        Map<HivePartitionName, SettableFuture<Partition>> oneByOne = new LinkedHashMap<>();
        List<HivePartitionName> named = Lists.newArrayList();
        batch.forEach((name, future) -> {
            if (name.getPartitionNames().isPresent()) {
                named.add(name);
            } else {
                oneByOne.put(name, future);
            }
        });
        if (!named.isEmpty()) {
            try {
                Map<HivePartitionName, Partition> loaded = loadPartitionsByNames(named);
                named.forEach(name -> batch.get(name).set(loaded.get(name)));
            } catch (Throwable e) {
                LOG.warn("Failed to reload {} partitions of {}.{} in one request, reloading them one by one: {}",
                        named.size(), tableName.getDatabaseName(), tableName.getTableName(), e.getMessage());
                named.forEach(name -> oneByOne.put(name, batch.get(name)));
            }
        }
        oneByOne.forEach((name, future) -> {
            try {
                future.set(loadPartition(name));
            } catch (Throwable e) {
                future.setException(e);
            }
        });
    }

    public void addPartitions(String dbName, String tableName, List<HivePartitionWithStats> partitions) {
        try {
            metastore.addPartitions(dbName, tableName, partitions);
        } catch (Exception e) {
            LOG.warn("Failed to execute metastore.addPartitions", e);
            throw e;
        } finally {
            if (!(metastore instanceof CachingHiveMetastore)) {
                List<HivePartitionName> partitionNames = partitions.stream()
                        .map(name -> HivePartitionName.of(dbName, tableName, name.getPartitionName()))
                        .collect(Collectors.toList());
                refreshPartition(partitionNames);
            }
        }
    }

    @Override
    public void dropPartition(String dbName, String tableName, List<String> partValues, boolean deleteData) {
        List<String> partitionColNames = getTable(dbName, tableName).getPartitionColumnNames();
        try {
            metastore.dropPartition(dbName, tableName, partValues, deleteData);
        } finally {
            String partitionName = PartitionUtil.toHivePartitionName(partitionColNames, partValues);
            HivePartitionName hivePartitionName = HivePartitionName.of(dbName, tableName, partitionName);
            invalidatePartition(hivePartitionName);
        }
    }

    public Map<String, Partition> getPartitionsByNames(String dbName, String tblName, List<String> partitionNames) {
        List<HivePartitionName> hivePartitionNames = partitionNames.stream()
                .map(partitionName -> HivePartitionName.of(dbName, tblName, partitionName))
                .peek(hivePartitionName -> checkState(hivePartitionName.getPartitionNames().isPresent(),
                        "partition name is missing"))
                .collect(Collectors.toList());

        Map<HivePartitionName, Partition> all = getAllDeferringReloads(hivePartitionNames);
        ImmutableMap.Builder<String, Partition> partitionsByName = ImmutableMap.builder();
        for (Map.Entry<HivePartitionName, Partition> entry : all.entrySet()) {
            Optional<String> optPartitionNames = entry.getKey().getPartitionNames();
            Preconditions.checkState(optPartitionNames.isPresent());
            partitionsByName.put(optPartitionNames.get(), entry.getValue());
        }
        return partitionsByName.build();
    }

    private Map<HivePartitionName, Partition> loadPartitionsByNames(Iterable<? extends HivePartitionName> partitionNames) {
        HivePartitionName hivePartitionName = Iterables.get(partitionNames, 0);
        Map<String, Partition> partitionsByNames = metastore.getPartitionsByNames(
                hivePartitionName.getDatabaseName(),
                hivePartitionName.getTableName(),
                Streams.stream(partitionNames).map(partitionName -> partitionName.getPartitionNames().get())
                        .collect(Collectors.toList()));

        ImmutableMap.Builder<HivePartitionName, Partition> partitions = ImmutableMap.builder();
        for (HivePartitionName partitionName : partitionNames) {
            Optional<Partition> optPartition = partitionName.getPartitionNames().map(partitionsByNames::get);
            Preconditions.checkState(optPartition.isPresent());
            partitions.put(partitionName, optPartition.get());
        }
        return partitions.build();
    }

    public HivePartitionStats getTableStatistics(String dbName, String tblName) {
        return get(tableStatsCache, DatabaseTableName.of(dbName, tblName));
    }

    private HivePartitionStats loadTableStatistics(DatabaseTableName databaseTableName) {
        return metastore.getTableStatistics(databaseTableName.getDatabaseName(), databaseTableName.getTableName());
    }

    public void updateTableStatistics(String dbName, String tableName, Function<HivePartitionStats, HivePartitionStats> update) {
        try {
            metastore.updateTableStatistics(dbName, tableName, update);
        } finally {
            if (!(metastore instanceof CachingHiveMetastore)) {
                refreshTable(dbName, tableName, true);
            }
        }
    }

    public void updatePartitionStatistics(String dbName, String tableName, String partitionName,
                                          Function<HivePartitionStats, HivePartitionStats> update) {
        try {
            metastore.updatePartitionStatistics(dbName, tableName, partitionName, update);
        } finally {
            if (!(metastore instanceof CachingHiveMetastore)) {
                refreshPartition(Lists.newArrayList(HivePartitionName.of(dbName, tableName, partitionName)));
            }
        }
    }

    @Override
    public Map<String, HivePartitionStats> getPartitionStatistics(Table table, List<String> partitionNames) {
        String dbName = (table).getCatalogDBName();
        String tblName = (table).getCatalogTableName();

        List<HivePartitionName> hivePartitionNames = partitionNames.stream()
                .map(partitionName -> HivePartitionName.of(dbName, tblName, partitionName))
                .collect(Collectors.toList());

        Map<HivePartitionName, HivePartitionStats> statistics = partitionStatsCache.getAll(hivePartitionNames).join();

        return statistics.entrySet()
                .stream()
                .collect(toImmutableMap(entry -> entry.getKey().getPartitionNames().get(), Map.Entry::getValue));
    }

    public Map<String, HivePartitionStats> getPresentPartitionsStatistics(List<HivePartitionName> partitions) {
        if (metastore instanceof CachingHiveMetastore) {
            return ((CachingHiveMetastore) metastore).getPresentPartitionsStatistics(partitions);
        } else {
            // trigger async loading
            partitionStatsCache.getAll(partitions);
            return partitionStatsCache.synchronous().getAllPresent(partitions).entrySet().stream()
                    .collect(Collectors.toMap(entry -> entry.getKey().getPartitionNames().get(), Map.Entry::getValue));
        }
    }

    private HivePartitionStats loadPartitionStatistics(HivePartitionName hivePartitionName) {
        Table table = getTable(hivePartitionName.getDatabaseName(), hivePartitionName.getTableName());
        Optional<String> optPartitionNames = hivePartitionName.getPartitionNames();
        Preconditions.checkState(optPartitionNames.isPresent(), "hive partition name is missing");
        Map<String, HivePartitionStats> partitionsStatistics = metastore
                .getPartitionStatistics(table, Lists.newArrayList(optPartitionNames.get()));

        return partitionsStatistics.get(optPartitionNames.get());
    }

    private Map<HivePartitionName, HivePartitionStats> loadPartitionsStatistics(
            Iterable<? extends HivePartitionName> partitionNames) {
        HivePartitionName hivePartitionName = Iterables.get(partitionNames, 0);
        Table table = getTable(hivePartitionName.getDatabaseName(), hivePartitionName.getTableName());

        Map<String, HivePartitionStats> partitionsStatistics = metastore.getPartitionStatistics(table,
                Streams.stream(partitionNames).map(partitionName -> partitionName.getPartitionNames().get())
                        .collect(Collectors.toList()));

        return partitionsStatistics.entrySet().stream().collect(Collectors.toMap(
                entry -> HivePartitionName.of(
                        hivePartitionName.getDatabaseName(), hivePartitionName.getTableName(), entry.getKey()),
                Map.Entry::getValue
        ));
    }

    @Override
    public List<HivePartitionName> refreshTable(String hiveDbName, String hiveTblName,
                                                boolean onlyCachedPartitions) {
        DatabaseTableName databaseTableName = DatabaseTableName.of(hiveDbName, hiveTblName);
        tableNameLockMap.putIfAbsent(databaseTableName, hiveDbName + "_" + hiveTblName + "_lock");
        String lockStr = tableNameLockMap.get(databaseTableName);
        synchronized (lockStr) {
            return refreshTableWithoutSync(hiveDbName, hiveTblName, databaseTableName, onlyCachedPartitions);
        }
    }

    public boolean refreshView(String hiveDbName, String hiveViewName) {
        DatabaseTableName databaseTableName = DatabaseTableName.of(hiveDbName, hiveViewName);
        tableNameLockMap.putIfAbsent(databaseTableName, hiveDbName + "_" + hiveViewName + "_lock");
        String lockStr = tableNameLockMap.get(databaseTableName);
        synchronized (lockStr) {
            Table updatedTable;
            try {
                updatedTable = loadTable(databaseTableName);
            } catch (StarRocksConnectorException e) {
                Throwable cause = e.getCause();
                if (cause instanceof InvocationTargetException &&
                        ((InvocationTargetException) cause).getTargetException() instanceof NoSuchObjectException) {
                    invalidateTable(hiveDbName, hiveViewName);
                    throw new StarRocksConnectorException(e.getMessage() + ", invalidated cache.", e);
                } else {
                    throw e;
                }
            }

            tableCache.put(databaseTableName, updatedTable);
        }
        return true;
    }

    public List<HivePartitionName> refreshTableWithoutSync(String hiveDbName, String hiveTblName,
                                                           DatabaseTableName databaseTableName,
                                                           boolean onlyCachedPartitions) {
        Table updatedTable;
        try {
            avroSchemaCache.invalidate(databaseTableName);
            updatedTable = loadTable(databaseTableName);
        } catch (StarRocksConnectorException e) {
            Throwable cause = e.getCause();
            if (cause instanceof InvocationTargetException &&
                    ((InvocationTargetException) cause).getTargetException() instanceof NoSuchObjectException) {
                invalidateTable(hiveDbName, hiveTblName);
                throw new StarRocksConnectorException(e.getMessage() + ", invalidated cache.", e);
            } else {
                throw e;
            }
        }

        tableCache.put(databaseTableName, updatedTable);

        // refresh table need to refresh partitionKeysCache with all partition values
        HivePartitionValue hivePartitionValue = HivePartitionValue.of(databaseTableName, HivePartitionValue.ALL_PARTITION_VALUES);
        List<String> updatedPartitionKeys = loadPartitionKeys(hivePartitionValue);
        if (enableListNameCache) {
            partitionKeysCache.put(hivePartitionValue, updatedPartitionKeys);
        }
        List<HivePartitionName> refreshPartitionNames = Lists.newArrayList();
        if (updatedTable.isUnPartitioned()) {
            HivePartitionName hivePartitionName = HivePartitionName.of(hiveDbName, hiveTblName, Lists.newArrayList());
            Partition updatedPartition = loadPartition(hivePartitionName);
            partitionCache.put(hivePartitionName, updatedPartition);
            tableStatsCache.put(databaseTableName, loadTableStatistics(databaseTableName));
        } else {
            List<HivePartitionName> allPartitionsInHms = updatedPartitionKeys.stream()
                    .map(key -> HivePartitionName.of(hiveDbName, hiveTblName, key))
                    .collect(Collectors.toList());

            List<HivePartitionName> presentPartitionNames = Lists.newArrayList();
            List<HivePartitionName> presentPartitionStatistics = Lists.newArrayList();

            if (onlyCachedPartitions) {
                for (HivePartitionName name : allPartitionsInHms) {
                    if (partitionCache.asMap().containsKey(name)) {
                        presentPartitionNames.add(name);
                    }

                    if (partitionStatsCache.asMap().containsKey(name)) {
                        presentPartitionStatistics.add(name);
                    }
                }
            } else {
                presentPartitionNames = presentPartitionStatistics = allPartitionsInHms;
            }

            refreshPartitionNames = refreshPartitions(presentPartitionNames, updatedPartitionKeys,
                    this::loadPartitionsByNames, partitionCache);
            if (Config.enable_refresh_hive_partitions_statistics) {
                refreshPartitionStatisticsAsync(databaseTableName, presentPartitionStatistics);
            }
        }
        return refreshPartitionNames;
    }

    @Override
    public List<HivePartitionName> refreshTableBackground(String hiveDbName, String hiveTblName, boolean onlyCachedPartitions) {
        DatabaseTableName databaseTableName = DatabaseTableName.of(hiveDbName, hiveTblName);
        if (lastAccessTimeMap.containsKey(databaseTableName)) {
            long lastAccessTime = lastAccessTimeMap.get(databaseTableName);
            long intervalSec = (System.currentTimeMillis() - lastAccessTime) / 1000;
            long refreshIntervalSinceLastAccess = Config.background_refresh_metadata_time_secs_since_last_access_secs;
            if (refreshIntervalSinceLastAccess >= 0 && intervalSec > refreshIntervalSinceLastAccess) {
                // invalidate table cache
                invalidateTable(hiveDbName, hiveTblName);
                lastAccessTimeMap.remove(databaseTableName);
                LOG.info("{}.{} skip refresh because of the last access time is {}", hiveDbName, hiveTblName,
                        LocalDateTime.ofInstant(Instant.ofEpochMilli(lastAccessTime), ZoneId.systemDefault()));
                return null;
            }
        }

        List<HivePartitionName> refreshPartitionNames = refreshTable(hiveDbName, hiveTblName, onlyCachedPartitions);
        Set<DatabaseTableName> cachedTableNames = getCachedTableNames();
        lastAccessTimeMap.keySet().removeIf(tableName -> !(cachedTableNames.contains(tableName)));
        LOG.info("Refresh table {}.{} in background", hiveDbName, hiveTblName);
        return refreshPartitionNames;
    }

    private void refreshPartitionStatisticsAsync(DatabaseTableName databaseTableName,
                                                 List<HivePartitionName> presentPartitionStatistics) {
        if (presentPartitionStatistics.isEmpty() || !refreshingPartitionStatsTables.add(databaseTableName)) {
            return;
        }

        CompletableFuture.runAsync(() -> {
            for (int i = 0; i < presentPartitionStatistics.size(); i += Config.max_hive_partitions_per_rpc) {
                List<HivePartitionName> partsToFetch = presentPartitionStatistics.subList(
                        i, Math.min(i + Config.max_hive_partitions_per_rpc, presentPartitionStatistics.size()));
                Map<HivePartitionName, HivePartitionStats> updatedPartitionStats =
                        loadPartitionsStatistics(partsToFetch);
                putReloadedPartitionStatistics(updatedPartitionStats);
            }
        }, partitionStatsCacheExecutor).whenComplete((ignored, throwable) -> {
            refreshingPartitionStatsTables.remove(databaseTableName);
            if (throwable != null) {
                LOG.warn("Failed to refresh partition statistics for {}", databaseTableName, throwable);
            }
        });
    }

    /**
     * Puts reloaded partition statistics into the cache. When the column statistics of a partition could not be
     * fetched, its cached column statistics are kept (with the reloaded common statistics), so a failed refresh
     * does not replace good statistics with empty ones. The partition is fetched again on the next refresh.
     */
    private void putReloadedPartitionStatistics(Map<HivePartitionName, HivePartitionStats> reloaded) {
        Map<HivePartitionName, HivePartitionStats> toPut = Maps.newHashMapWithExpectedSize(reloaded.size());
        int keptCount = 0;
        for (Map.Entry<HivePartitionName, HivePartitionStats> entry : reloaded.entrySet()) {
            HivePartitionStats stats = entry.getValue();
            if (stats.isColumnStatsFetchFailed()) {
                CompletableFuture<HivePartitionStats> cachedFuture = partitionStatsCache.getIfPresent(entry.getKey());
                // Only look at an entry that is already loaded; never wait for an in-flight load here.
                HivePartitionStats cached = cachedFuture == null || cachedFuture.isCompletedExceptionally() ?
                        null : cachedFuture.getNow(null);
                if (cached != null && !cached.isColumnStatsFetchFailed() && !cached.getColumnStats().isEmpty()) {
                    stats = new HivePartitionStats(stats.getCommonStats(), cached.getColumnStats());
                    keptCount++;
                }
            }
            toPut.put(entry.getKey(), stats);
        }
        partitionStatsCache.synchronous().putAll(toPut);
        if (keptCount > 0) {
            HivePartitionName name = reloaded.keySet().iterator().next();
            LOG.warn("Failed to refresh column statistics of {} partitions on [{}.{}], keep the cached ones",
                    keptCount, name.getDatabaseName(), name.getTableName());
        }
    }

    private <T> List<HivePartitionName> refreshPartitions(List<HivePartitionName> presentInCache,
                                                          List<String> partitionNamesInHMS,
                                                          Function<List<HivePartitionName>, Map<HivePartitionName, T>> reload,
                                                          LoadingCache<HivePartitionName, T> cache) {
        List<HivePartitionName> needToRefresh = Lists.newArrayList();
        List<HivePartitionName> needToInvalidate = Lists.newArrayList();
        for (HivePartitionName name : presentInCache) {
            Optional<String> optPartitionNames = name.getPartitionNames();
            if (optPartitionNames.isPresent() && partitionNamesInHMS.contains(optPartitionNames.get())) {
                needToRefresh.add(name);
            } else {
                needToInvalidate.add(name);
            }
        }

        if (needToRefresh.size() > 0) {
            for (int i = 0; i < needToRefresh.size(); i += Config.max_hive_partitions_per_rpc) {
                List<HivePartitionName> partsToFetch = needToRefresh.subList(
                        i, Math.min(i + Config.max_hive_partitions_per_rpc, needToRefresh.size()));
                Map<HivePartitionName, T> updatedPartitions = reload.apply(partsToFetch);
                cache.putAll(updatedPartitions);
            }
        }
        cache.invalidateAll(needToInvalidate);
        return needToRefresh;
    }

    public synchronized void refreshPartition(List<HivePartitionName> partitionNames) {
        if (metastore instanceof CachingHiveMetastore) {
            metastore.refreshPartition(partitionNames);
        } else {
            Map<HivePartitionName, Partition> updatedPartitions = loadPartitionsByNames(partitionNames);
            partitionCache.putAll(updatedPartitions);

            Map<HivePartitionName, HivePartitionStats> updatePartitionStats = loadPartitionsStatistics(partitionNames);
            putReloadedPartitionStatistics(updatePartitionStats);

            if (enableListNameCache && !partitionNames.isEmpty()) {
                HivePartitionName firstName = partitionNames.get(0);
                DatabaseTableName databaseTableName = DatabaseTableName.of(firstName.getDatabaseName(), firstName.getTableName());
                // refresh partitionKeysCache with all partition values
                HivePartitionValue hivePartitionValue = HivePartitionValue.of(
                        databaseTableName, HivePartitionValue.ALL_PARTITION_VALUES);
                partitionKeysCache.put(hivePartitionValue, loadPartitionKeys(hivePartitionValue));
            }
        }
    }

    // Reads the partitions, holding the batched reloads of their stale entries back until all of them are queued.
    private Map<HivePartitionName, Partition> getAllDeferringReloads(List<HivePartitionName> names) {
        if (deferredPartitionReloads.get() != null) {
            return getAll(partitionCache, names);
        }
        Set<DatabaseTableName> deferred = new LinkedHashSet<>();
        deferredPartitionReloads.set(deferred);
        try {
            return getAll(partitionCache, names);
        } finally {
            deferredPartitionReloads.remove();
            deferred.forEach(this::schedulePartitionReloads);
        }
    }

    private static <K, V> Map<K, V> getAll(LoadingCache<K, V> cache, Iterable<K> keys) {
        try {
            return cache.getAll(keys);
        } catch (ExecutionException | UncheckedExecutionException e) {
            LOG.error("Error occurred when loading cache", e);
            throwIfInstanceOf(e.getCause(), StarRocksConnectorException.class);
            throwIfUnchecked(e);
            throw new UncheckedExecutionException(e);
        }
    }

    private List<HivePartitionName> getPresentPartitionNames(AsyncLoadingCache<HivePartitionName, ?> cache,
                                                             String dbName, String tableName) {
        return cache.asMap().keySet().stream()
                .filter(partitionName -> partitionName.approximateMatchTable(dbName, tableName))
                .collect(Collectors.toList());
    }

    private List<HivePartitionName> getPresentPartitionNames(LoadingCache<HivePartitionName, ?> cache,
                                                             String dbName, String tableName) {
        return cache.asMap().keySet().stream()
                .filter(partitionName -> partitionName.approximateMatchTable(dbName, tableName))
                .collect(Collectors.toList());
    }

    @Override
    public synchronized void invalidateAll() {
        databaseNamesCache.invalidateAll();
        tableNamesCache.invalidateAll();
        partitionKeysCache.invalidateAll();
        databaseCache.invalidateAll();
        tableCache.invalidateAll();
        partitionCache.invalidateAll();
        tableStatsCache.invalidateAll();
        partitionStatsCache.synchronous().invalidateAll();
        hmsExternalTableCache.invalidateAll();
        avroSchemaCache.invalidateAll();
    }

    @Override
    public synchronized void invalidateDatabase(String dbName) {
        // The metastore ignores the case of a name, and each spelling that was used has its own entry
        databaseCache.asMap().keySet().removeIf(dbName::equalsIgnoreCase);
        databaseNamesCache.invalidateAll();
    }

    @Override
    public synchronized void invalidateTable(String dbName, String tableName) {
        DatabaseTableName databaseTableName = DatabaseTableName.of(dbName, tableName);
        tableCache.invalidate(databaseTableName);
        tableStatsCache.invalidate(databaseTableName);
        hmsExternalTableCache.invalidate(databaseTableName);
        avroSchemaCache.invalidate(databaseTableName);
        invalidateTablePartitionInfo(dbName, tableName, databaseTableName);
    }

    private void invalidateTablePartitionInfo(String dbName, String tableName, DatabaseTableName databaseTableName) {
        partitionKeysCache.asMap().keySet().stream().filter(hivePartitionValue -> hivePartitionValue.getHiveTableName().
                equals(databaseTableName)).forEach(partitionKeysCache::invalidate);
        List<HivePartitionName> presentPartitions = getPresentPartitionNames(partitionCache, dbName, tableName);
        partitionCache.invalidateAll(presentPartitions);
        List<HivePartitionName> presentPartitionStats = getPresentPartitionNames(partitionStatsCache, dbName, tableName);
        partitionStatsCache.synchronous().invalidateAll(presentPartitionStats);
    }

    public synchronized void invalidatePartition(HivePartitionName partitionName) {
        DatabaseTableName databaseTableName = DatabaseTableName.of(partitionName.getDatabaseName(), partitionName.getTableName());
        partitionKeysCache.asMap().keySet().stream().filter(hivePartitionValue -> hivePartitionValue.getHiveTableName().
                equals(databaseTableName)).forEach(partitionKeysCache::invalidate);
        partitionCache.invalidate(partitionName);
        partitionStatsCache.synchronous().invalidate(partitionName);
    }

    public synchronized void invalidatePartitionKeys(HivePartitionValue hivePartitionValue) {
        if (metastore instanceof CachingHiveMetastore) {
            metastore.invalidatePartitionKeys(hivePartitionValue);
            partitionKeysCache.invalidate(hivePartitionValue);
        } else {
            partitionKeysCache.invalidate(hivePartitionValue);
        }
    }

    public boolean isPartitionPresent(HivePartitionName hivePartitionName) {
        return partitionCache.getIfPresent(hivePartitionName) != null;
    }

    public boolean isCachedExternalTable(DatabaseTableName tableName) {
        return hmsExternalTableCache.asMap().containsKey(tableName);
    }

    public synchronized void refreshTableByEvent(HiveTable updatedHiveTable, HiveCommonStats commonStats, Partition partition) {
        String dbName = updatedHiveTable.getCatalogDBName();
        String tableName = updatedHiveTable.getCatalogTableName();
        DatabaseTableName databaseTableName = DatabaseTableName.of(dbName, tableName);
        tableCache.put(databaseTableName, updatedHiveTable);
        if (updatedHiveTable.isUnPartitioned()) {
            Map<String, HiveColumnStats> columnStats = get(tableStatsCache, databaseTableName).getColumnStats();
            HivePartitionStats updatedPartitionStats = createPartitionStats(commonStats, columnStats);
            tableStatsCache.put(databaseTableName, updatedPartitionStats);
            partitionCache.put(HivePartitionName.of(dbName, tableName, Lists.newArrayList()), partition);
        } else {
            invalidateTablePartitionInfo(dbName, tableName, databaseTableName);
        }
    }

    public synchronized void refreshPartitionByEvent(HivePartitionName hivePartitionName,
                                                     HiveCommonStats commonStats,
                                                     Partition partition) {
        Map<String, HiveColumnStats> columnStats = partitionStatsCache.get(hivePartitionName).join().getColumnStats();
        HivePartitionStats updatedPartitionStats = createPartitionStats(commonStats, columnStats);
        DatabaseTableName
                databaseTableName = DatabaseTableName.of(hivePartitionName.getDatabaseName(), hivePartitionName.getTableName());
        partitionKeysCache.asMap().keySet().stream().filter(hivePartitionValue -> hivePartitionValue.getHiveTableName().
                equals(databaseTableName)).forEach(partitionKeysCache::invalidate);
        partitionCache.put(hivePartitionName, partition);
        partitionStatsCache.put(hivePartitionName, CompletableFuture.completedFuture(updatedPartitionStats));
    }

    private HivePartitionStats createPartitionStats(HiveCommonStats commonStats, Map<String, HiveColumnStats> columnStats) {
        long totalRowNums = commonStats.getRowNums();
        if (totalRowNums == -1) {
            return HivePartitionStats.empty();
        }
        return new HivePartitionStats(commonStats, columnStats);
    }

    public long getCurrentEventId() {
        return metastore.getCurrentEventId();
    }

    public NotificationEventResponse getNextEventResponse(
            long lastSyncedEventId,
            String catalogName,
            final boolean getAllEvents) throws MetastoreNotificationFetchException {
        return ((HiveMetastore) metastore).getNextEventResponse(lastSyncedEventId, catalogName, getAllEvents);
    }
}
