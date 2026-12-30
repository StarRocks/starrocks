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

import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;
import com.google.common.collect.Maps;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.connector.ConnectorMetadataCache;
import com.starrocks.connector.DatabaseTableName;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.metastore.CachingMetastore;
import com.starrocks.connector.metastore.MetastoreTable;
import com.starrocks.memory.estimate.Estimator;
import com.starrocks.mysql.MysqlCommand;
import com.starrocks.qe.ConnectContext;
import org.apache.hadoop.hive.metastore.api.NoSuchObjectException;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.lang.reflect.InvocationTargetException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

import static com.google.common.cache.CacheLoader.asyncReloading;
import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;

public class CachingDeltaLakeMetastore extends CachingMetastore implements IDeltaLakeMetastore {
    private static final Logger LOG = LogManager.getLogger(CachingDeltaLakeMetastore.class);

    public final IDeltaLakeMetastore delegate;
    private final Map<DatabaseTableName, Long> lastAccessTimeMap;
    private final boolean listNamesCacheEnabled;
    // Filesystem metastore: names are case-sensitive paths, and a refresh can drop a deleted table by name.
    private final boolean fileBasedMetastore;
    // Used instead of the base class name caches when listNamesCacheEnabled.
    private final NameListCache databaseNames;
    private final NameListCache tableNames;
    protected LoadingCache<DatabaseTableName, DeltaLakeSnapshot> tableSnapshotCache;

    public CachingDeltaLakeMetastore(IDeltaLakeMetastore metastore, Executor executor, long expireAfterWriteSec,
                                     long refreshIntervalSec, long maxSize) {
        this(metastore, executor, expireAfterWriteSec, refreshIntervalSec, maxSize, false);
    }

    public CachingDeltaLakeMetastore(IDeltaLakeMetastore metastore, Executor executor, long expireAfterWriteSec,
                                     long refreshIntervalSec, long maxSize, boolean listNamesCacheEnabled) {
        super(executor, expireAfterWriteSec, refreshIntervalSec, maxSize);
        this.delegate = metastore;
        this.fileBasedMetastore = metastore instanceof FileBasedDeltaLakeMetastore
                || (metastore instanceof CachingDeltaLakeMetastore
                && ((CachingDeltaLakeMetastore) metastore).fileBasedMetastore);
        this.lastAccessTimeMap = Maps.newConcurrentMap();
        this.listNamesCacheEnabled = listNamesCacheEnabled;
        // The base class never caches database and table names. Listing them is cheap on HMS but means
        // listing directories on object storage for the filesystem metastore, so cache them like tables.
        if (listNamesCacheEnabled) {
            databaseNames = new NameListCache(newCacheBuilder(expireAfterWriteSec, refreshIntervalSec, maxSize),
                    ignored -> loadAllDatabaseNames(), executor);
            tableNames = new NameListCache(newCacheBuilder(expireAfterWriteSec, refreshIntervalSec, maxSize),
                    this::loadAllTableNames, executor);
        } else {
            databaseNames = null;
            tableNames = null;
        }
        tableSnapshotCache = newCacheBuilder(expireAfterWriteSec, refreshIntervalSec, maxSize)
                .build(asyncReloading(CacheLoader.from(dbTableName ->
                        getLatestSnapshot(dbTableName.getDatabaseName(), dbTableName.getTableName())), executor));
    }

    public static CachingDeltaLakeMetastore createQueryLevelInstance(IDeltaLakeMetastore metastore, long perQueryCacheMaxSize) {
        return new CachingDeltaLakeMetastore(
                metastore,
                newDirectExecutorService(),
                NEVER_EVICT,
                NEVER_REFRESH,
                perQueryCacheMaxSize);
    }

    public static CachingDeltaLakeMetastore createCatalogLevelInstance(IDeltaLakeMetastore metastore, Executor executor,
                                                                       long expireAfterWrite, long refreshInterval,
                                                                       long maxSize) {
        return createCatalogLevelInstance(metastore, executor, expireAfterWrite, refreshInterval, maxSize, false);
    }

    public static CachingDeltaLakeMetastore createCatalogLevelInstance(IDeltaLakeMetastore metastore, Executor executor,
                                                                       long expireAfterWrite, long refreshInterval,
                                                                       long maxSize, boolean listNamesCacheEnabled) {
        return new CachingDeltaLakeMetastore(metastore, executor, expireAfterWrite, refreshInterval, maxSize,
                listNamesCacheEnabled);
    }

    public boolean isListNamesCacheEnabled() {
        return listNamesCacheEnabled;
    }

    @Override
    public String getCatalogName() {
        return delegate.getCatalogName();
    }

    @Override
    public List<String> getAllDatabaseNames() {
        return listNamesCacheEnabled ? databaseNames.get("") : get(databaseNamesCache, "");
    }

    @Override
    public List<String> loadAllDatabaseNames() {
        return delegate.getAllDatabaseNames();
    }

    @Override
    public List<String> getAllTableNames(String dbName) {
        return listNamesCacheEnabled ? tableNames.get(dbName) : get(tableNamesCache, dbName);
    }

    @Override
    public List<String> loadAllTableNames(String dbName) {
        return delegate.getAllTableNames(dbName);
    }

    @Override
    public Database getDb(String dbName) {
        return get(databaseCache, dbName);
    }

    @Override
    public Database loadDb(String dbName) {
        return delegate.getDb(dbName);
    }

    @Override
    public Table loadTable(DatabaseTableName databaseTableName) {
        return delegate.getTable(databaseTableName.getDatabaseName(), databaseTableName.getTableName());
    }

    public DeltaLakeSnapshot getCachedSnapshot(DatabaseTableName databaseTableName) {
        databaseTableName = snapshotCacheKey(databaseTableName.getDatabaseName(), databaseTableName.getTableName());
        // The background refresh only refreshes tables with a recorded access time (getCachedTableNames), so every
        // user statement that reads the table has to record it. That includes a server-side prepared statement,
        // which reaches the FE as COM_STMT_EXECUTE rather than COM_QUERY.
        ConnectContext context = ConnectContext.get();
        if (context != null && (context.getCommand() == MysqlCommand.COM_QUERY
                || context.getCommand() == MysqlCommand.COM_STMT_EXECUTE)) {
            lastAccessTimeMap.put(databaseTableName, System.currentTimeMillis());
        }
        return get(tableSnapshotCache, databaseTableName);
    }

    @Override
    public DeltaLakeSnapshot getLatestSnapshot(String dbName, String tableName) {
        if (delegate instanceof CachingDeltaLakeMetastore) {
            return ((CachingDeltaLakeMetastore) delegate).getCachedSnapshot(DatabaseTableName.of(dbName, tableName));
        } else {
            return delegate.getLatestSnapshot(dbName, tableName);
        }
    }

    @Override
    public MetastoreTable getMetastoreTable(String dbName, String tableName) {
        return delegate.getMetastoreTable(dbName, tableName);
    }

    @Override
    public Table getTable(String dbName, String tableName) {
        DeltaLakeSnapshot snapshot = getCachedSnapshot(DatabaseTableName.of(dbName, tableName));
        return DeltaUtils.convertDeltaSnapshotToSRTable(getCatalogName(), snapshot);
    }

    @Override
    public List<String> getPartitionKeys(String dbName, String tableName) {
        // todo(Youngwb): cache partition keys
        return delegate.getPartitionKeys(dbName, tableName);
    }

    @Override
    public boolean tableExists(String dbName, String tableName) {
        return delegate.tableExists(dbName, tableName);
    }

    public void refreshTable(String dbName, String tblName, boolean onlyCachedPartitions) {
        DatabaseTableName databaseTableName = snapshotCacheKey(dbName, tblName);
        tableNameLockMap.putIfAbsent(databaseTableName, dbName + "_" + tblName + "_lock");
        synchronized (tableNameLockMap.get(databaseTableName)) {
            DeltaLakeSnapshot newSnapshot;
            try {
                newSnapshot = getLatestSnapshot(dbName, tblName);
            } catch (StarRocksConnectorException e) {
                Throwable cause = e.getCause();
                if (e instanceof DeltaLakeTableNotFoundException || (cause instanceof InvocationTargetException &&
                        ((InvocationTargetException) cause).getTargetException() instanceof NoSuchObjectException)) {
                    invalidateDeletedTable(dbName, tblName);
                    if (fileBasedMetastore) {
                        // Deleted from storage: dropping it from the cache is the refresh, so other FEs are
                        // refreshed too.
                        LOG.info("Refreshed table {}.{}: deleted from storage, invalidated cache", dbName, tblName);
                        return;
                    }
                    LOG.error("Failed to refresh table {}.{}: table does not exist", dbName, tblName, e);
                    throw new StarRocksConnectorException(e.getMessage() + ", invalidated cache.", e);
                } else {
                    LOG.error("Failed to refresh table {}.{}", dbName, tblName, e);
                    throw e;
                }
            }

            tableSnapshotCache.put(databaseTableName, newSnapshot);
        }
    }

    /**
     * Refreshes a table of the filesystem metastore by name, without resolving it first: a table deleted from
     * storage can no longer be resolved, yet this FE may still cache it. If the directory probe finds the table
     * gone, drops it from the caches and returns true. Returns false if it still exists, or for other metastores.
     * Storage errors propagate.
     */
    public boolean refreshDeletedTable(String dbName, String tblName) {
        if (!fileBasedMetastore || delegate.tableExists(dbName, tblName)) {
            return false;
        }
        DatabaseTableName databaseTableName = snapshotCacheKey(dbName, tblName);
        tableNameLockMap.putIfAbsent(databaseTableName, dbName + "_" + tblName + "_lock");
        synchronized (tableNameLockMap.get(databaseTableName)) {
            invalidateDeletedTable(dbName, tblName);
        }
        LOG.info("Refreshed table {}.{}: deleted from storage, invalidated cache", dbName, tblName);
        return true;
    }

    private void invalidateDeletedTable(String dbName, String tblName) {
        invalidateTable(dbName, tblName);
        if (listNamesCacheEnabled) {
            tableNames.invalidate(dbName);
        }
    }

    public Set<DatabaseTableName> getCachedTableNames() {
        return lastAccessTimeMap.keySet();
    }

    public void refreshTableBackground(String dbName, String tblName) {
        DatabaseTableName databaseTableName = snapshotCacheKey(dbName, tblName);
        if (lastAccessTimeMap.containsKey(databaseTableName)) {
            long lastAccessTime = lastAccessTimeMap.get(databaseTableName);
            long intervalSec = (System.currentTimeMillis() - lastAccessTime) / 1000;
            long refreshIntervalSinceLastAccess = Config.background_refresh_metadata_time_secs_since_last_access_secs;
            if (refreshIntervalSinceLastAccess >= 0 && intervalSec > refreshIntervalSinceLastAccess) {
                invalidateTable(dbName, tblName);
                lastAccessTimeMap.remove(databaseTableName);
                LOG.info("{}.{} skip refresh because of the last access time is {}", dbName, tblName,
                        LocalDateTime.ofInstant(Instant.ofEpochMilli(lastAccessTime), ZoneId.systemDefault()));
                return;
            }
        }
        refreshTable(dbName, tblName, true);
        Set<DatabaseTableName> cachedTableName = tableSnapshotCache.asMap().keySet();
        lastAccessTimeMap.keySet().retainAll(cachedTableName);
        LOG.info("Refresh table {}.{} in background", dbName, tblName);
    }

    @Override
    public boolean isTablePresent(DatabaseTableName tableName) {
        return tableSnapshotCache.getIfPresent(
                snapshotCacheKey(tableName.getDatabaseName(), tableName.getTableName())) != null;
    }

    @Override
    public void invalidateAll() {
        super.invalidateAll();
        if (listNamesCacheEnabled) {
            databaseNames.invalidateAll();
            tableNames.invalidateAll();
        }
        tableSnapshotCache.invalidateAll();
        if (delegate instanceof DeltaLakeMetastore) {
            ((DeltaLakeMetastore) delegate).invalidateAll();
        }
        lastAccessTimeMap.clear();
    }

    public void releaseCaches() {
        if (delegate instanceof DeltaLakeMetastore) {
            ((DeltaLakeMetastore) delegate).releaseCaches();
        }
    }

    @Override
    public synchronized void invalidateTable(String dbName, String tableName) {
        super.invalidateTable(dbName, tableName);
        DatabaseTableName databaseTableName = snapshotCacheKey(dbName, tableName);
        tableSnapshotCache.invalidate(databaseTableName);
        lastAccessTimeMap.remove(databaseTableName);
    }

    private DatabaseTableName snapshotCacheKey(String dbName, String tableName) {
        return fileBasedMetastore
                ? new CaseSensitiveTableName(dbName, tableName) : DatabaseTableName.of(dbName, tableName);
    }

    /**
     * A cache of name lists that an invalidation cannot lose to a load already in flight. Guava keeps a load that
     * is running when its key is invalidated and still stores its result, which would bring back a name the
     * invalidation dropped. So each value records the generation of its key when its load started, an
     * invalidation advances the generation, and a value of an older generation is dropped and loaded again.
     */
    private static final class NameListCache {
        private final AtomicLong epoch = new AtomicLong();
        private final Map<String, Long> generations = Maps.newConcurrentMap();
        private final LoadingCache<String, Names> cache;

        private record Names(long epoch, long generation, List<String> names) {
        }

        NameListCache(CacheBuilder<Object, Object> builder, Function<String, List<String>> loader, Executor executor) {
            cache = builder.build(asyncReloading(CacheLoader.from(key -> {
                long loadEpoch = epoch.get();
                long loadGeneration = generations.getOrDefault(key, 0L);
                return new Names(loadEpoch, loadGeneration, loader.apply(key));
            }), executor));
        }

        List<String> get(String key) {
            while (true) {
                Names names = CachingMetastore.get(cache, key);
                if (names.epoch() == epoch.get() && names.generation() == generations.getOrDefault(key, 0L)) {
                    return names.names();
                }
                // Loaded before an invalidation. Remove only this value, not a newer one stored meanwhile.
                cache.asMap().remove(key, names);
            }
        }

        void invalidate(String key) {
            generations.merge(key, 1L, Long::sum);
            cache.invalidate(key);
        }

        void invalidateAll() {
            // The new epoch rejects every older value, so the per-key generations are no longer needed.
            epoch.incrementAndGet();
            generations.clear();
            cache.invalidateAll();
        }

        Map<String, Names> asMap() {
            return cache.asMap();
        }
    }

    // Filesystem paths distinguish case; HMS cache identities must retain their existing semantics.
    private static final class CaseSensitiveTableName extends DatabaseTableName {
        private CaseSensitiveTableName(String dbName, String tableName) {
            super(dbName, tableName);
        }

        @Override
        public boolean equals(Object other) {
            if (this == other) {
                return true;
            }
            if (!(other instanceof CaseSensitiveTableName)) {
                return false;
            }
            CaseSensitiveTableName name = (CaseSensitiveTableName) other;
            return Objects.equals(getDatabaseName(), name.getDatabaseName())
                    && Objects.equals(getTableName(), name.getTableName());
        }

        @Override
        public int hashCode() {
            return Objects.hash(getDatabaseName(), getTableName());
        }
    }

    @Override
    public Map<String, Long> estimateCount() {
        Map<String, Long> delegateCount = Maps.newHashMap(delegate.estimateCount());
        delegateCount.put("databaseCache", databaseCache.size());
        delegateCount.put("tableCache", tableSnapshotCache.size());
        return delegateCount;
    }

    @Override
    public long estimateSize() {
        // A cached snapshot reaches the delegate's checkpoint and log file caches through its engine; those may be
        // in a store shared with other catalogs, so they are skipped here and reported by the delegate's ledger.
        return Estimator.estimate(databaseCache.asMap(), 20, SKIPPED_IN_ESTIMATE)
                + Estimator.estimate(databaseNamesCache.asMap(), 20, SKIPPED_IN_ESTIMATE)
                + Estimator.estimate(tableNamesCache.asMap(), 20, SKIPPED_IN_ESTIMATE)
                + (listNamesCacheEnabled ? Estimator.estimate(databaseNames.asMap(), 20, SKIPPED_IN_ESTIMATE)
                        + Estimator.estimate(tableNames.asMap(), 20, SKIPPED_IN_ESTIMATE) : 0)
                + Estimator.estimate(tableSnapshotCache.asMap(), 20, SKIPPED_IN_ESTIMATE)
                + Estimator.estimate(tableCache.asMap(), 20, SKIPPED_IN_ESTIMATE)
                + delegate.estimateSize();
    }

    private static final Set<Class<?>> SKIPPED_IN_ESTIMATE = Set.of(ConnectorMetadataCache.ScopedGuavaCache.class);
}
