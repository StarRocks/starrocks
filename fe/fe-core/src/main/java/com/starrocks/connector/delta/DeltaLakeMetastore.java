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

import com.fasterxml.jackson.databind.JsonNode;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.collect.Lists;
import com.google.common.hash.Hashing;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.DeltaLakeTable;
import com.starrocks.common.Pair;
import com.starrocks.common.profile.Timer;
import com.starrocks.common.profile.Tracers;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.hadoop.HadoopExt;
import com.starrocks.connector.hadoop.HadoopExt.FileSystemAccess;
import com.starrocks.connector.metastore.IMetastore;
import com.starrocks.connector.metastore.MetastoreTable;
import com.starrocks.memory.estimate.Estimator;
import com.starrocks.sql.analyzer.SemanticException;
import io.delta.kernel.Scan;
import io.delta.kernel.ScanBuilder;
import io.delta.kernel.Table;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.data.Row;
import io.delta.kernel.exceptions.TableNotFoundException;
import io.delta.kernel.internal.InternalScanFileUtils;
import io.delta.kernel.internal.SnapshotImpl;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterator;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static com.starrocks.common.profile.Tracers.Module.EXTERNAL;
import static com.starrocks.connector.PartitionUtil.toHivePartitionName;

public abstract class DeltaLakeMetastore implements IDeltaLakeMetastore {
    private static final Logger LOG = LogManager.getLogger(DeltaLakeMetastore.class);
    private static final Set<String> AZURE_SCHEMES = Set.of("abfs", "abfss", "wasb", "wasbs", "adl");
    // The cached values are heterogeneous at small fan-out: a checkpoint StructVector's member vectors
    // range from a long column to the path column, and a log line's ObjectNode has ~6 fields of which
    // `stats` dominates. A sample smaller than that fan-out extrapolates from whichever fields it hits
    // (measured 1.43x on checkpoints, 0.31x on json at 3/8 and 5/10), so sample them in full. Same values
    // as estimateSize(), so the ledger and the reported number agree.
    private static final int CHECKPOINT_ESTIMATOR_SAMPLE_SIZE = 20;
    private static final int CHECKPOINT_ESTIMATOR_MAX_DEPTH = 20;
    private static final int JSON_ESTIMATOR_SAMPLE_SIZE = 20;
    private static final int JSON_ESTIMATOR_MAX_DEPTH = 20;
    protected final String catalogName;
    protected final IMetastore delegate;
    protected final Configuration hdfsConfiguration;
    protected final DeltaLakeCatalogProperties properties;

    private final Cache<Pair<DeltaLakeFileStatus, StructType>, List<ColumnarBatch>> checkpointCache;
    private final Cache<DeltaLakeFileStatus, List<JsonNode>> jsonCache;

    public DeltaLakeMetastore(String catalogName, IMetastore metastore, Configuration hdfsConfiguration,
                              DeltaLakeCatalogProperties properties) {
        this.catalogName = catalogName;
        this.delegate = metastore;
        this.hdfsConfiguration = hdfsConfiguration;
        this.properties = properties;
        long checkpointCacheSize = Math.round(Runtime.getRuntime().maxMemory() *
                properties.getDeltaLakeCheckpointMetaCacheMemoryUsageRatio());
        long jsonCacheSize = Math.round(Runtime.getRuntime().maxMemory() *
                properties.getDeltaLakeJsonMetaCacheMemoryUsageRatio());

        this.checkpointCache = CacheBuilder.newBuilder()
                .expireAfterWrite(properties.getDeltaLakeCheckpointMetaCacheTtlSec(), TimeUnit.SECONDS)
                .weigher((key, value) -> weighCheckpointEntry((Pair<DeltaLakeFileStatus, StructType>) key,
                        (List<ColumnarBatch>) value))
                .maximumWeight(checkpointCacheSize)
<<<<<<< HEAD
                .build();
=======
                .build(new CacheLoader<>() {
                    @NotNull
                    @Override
                    public List<ColumnarBatch> load(@NotNull Pair<DeltaLakeFileStatus, StructType> pair) {
                        return DeltaLakeParquetHandler.readParquetFile(pair.first.getPath(), pair.first.getSize(),
                                pair.first.getModificationTime(), pair.second, hdfsConfiguration);
                    }
                });
>>>>>>> 9476d44 ([Enhancement] Bump delta kernel version to 4.2 (#74384))

        this.jsonCache = CacheBuilder.newBuilder()
                .expireAfterWrite(properties.getDeltaLakeJsonMetaCacheTtlSec(), TimeUnit.SECONDS)
                .weigher((key, value) -> weighJsonEntry((DeltaLakeFileStatus) key, (List<JsonNode>) value))
                .maximumWeight(jsonCacheSize)
                .build();
    }

    @Override
    public String getCatalogName() {
        return catalogName;
    }

    @Override
    public List<String> getAllDatabaseNames() {
        return delegate.getAllDatabaseNames();
    }

    @Override
    public List<String> getAllTableNames(String dbName) {
        return delegate.getAllTableNames(dbName);
    }

    @Override
    public Database getDb(String dbName) {
        return delegate.getDb(dbName);
    }

    @Override
    public DeltaLakeSnapshot getLatestSnapshot(String dbName, String tableName) {
        MetastoreTable metastoreTable = getMetastoreTable(dbName, tableName);
        if (metastoreTable == null) {
            LOG.error("get metastore table failed. dbName: {}, tableName: {}", dbName, tableName);
            return null;
        }

        String path = metastoreTable.getTableLocation();
        // A vended credential only grants access to its own table, so it must not reach the catalog-wide
        // Configuration that every cached engine references.
        Configuration snapshotConf = new Configuration(hdfsConfiguration);
        if (metastoreTable.getCloudConfiguration() != null) {
            metastoreTable.getCloudConfiguration().applyToConfiguration(snapshotConf);
        }
        String scheme = new Path(path).toUri().getScheme();
        if (scheme == null) {
            scheme = FileSystem.getDefaultUri(snapshotConf).getScheme();
        }
        String cloudConf = HadoopExt.getInstance().getCloudConfString(snapshotConf);
        if (scheme != null && AZURE_SCHEMES.contains(scheme) && !cloudConf.isEmpty()
                && !snapshotConf.getBoolean("fs." + scheme + ".impl.disable.cache", false)) {
            // Isolate expiring snapshot clients from catalog-owned clients with the same cloud configuration.
            snapshotConf.set(HadoopExt.HADOOP_DYNAMIC_CREDENTIAL_PREFIX + "delta.azure",
                    Hashing.sha256().hashString(cloudConf, StandardCharsets.UTF_8).toString());
        }
        DeltaLakeEngine deltaLakeEngine = DeltaLakeEngine.create(snapshotConf, properties, checkpointCache, jsonCache);
        SnapshotImpl snapshot;

        try (FileSystemAccess access = deltaLakeEngine.acquireFileSystemAccess();
                Timer ignored = Tracers.watchScope(EXTERNAL, "DeltaLake.getSnapshot")) {
            Table deltaTable = Table.forPath(deltaLakeEngine, path);
            snapshot = (SnapshotImpl) deltaTable.getLatestSnapshot(deltaLakeEngine);
        } catch (TableNotFoundException e) {
            LOG.error("Failed to find Delta table for {}.{}.{}, {}. caused by : {}", catalogName, dbName, tableName,
                    e.getMessage(), e.getCause());
            throw new SemanticException("Failed to find Delta table for %s.%s.%s, %s. caused by : %s", catalogName,
                    dbName, tableName, e.getMessage(), e.getCause());
        } catch (Exception e) {
            LOG.error("Failed to get latest snapshot for {}.{}.{}, {}. caused by : {}", catalogName, dbName,
                    tableName, e.getMessage(), e.getCause());
            throw new SemanticException("Failed to get latest snapshot for %s.%s.%s, %s. caused by : %s",
                    catalogName, dbName, tableName, e.getMessage(), e.getCause());
        }
        return new DeltaLakeSnapshot(dbName, tableName, deltaLakeEngine, snapshot, metastoreTable);
    }

    @Override
    public DeltaLakeTable getTable(String dbName, String tableName) {
        DeltaLakeSnapshot snapshot = getLatestSnapshot(dbName, tableName);
        return DeltaUtils.convertDeltaSnapshotToSRTable(catalogName, snapshot);
    }

    @Override
    public List<String> getPartitionKeys(String dbName, String tableName) {
        DeltaLakeTable deltaLakeTable = getTable(dbName, tableName);
        if (deltaLakeTable == null) {
            LOG.error("Table {}.{}.{} doesn't exist", catalogName, dbName, tableName);
            return Lists.newArrayList();
        }

        List<String> partitionKeys = Lists.newArrayList();
        DeltaLakeEngine deltaEngine = (DeltaLakeEngine) deltaLakeTable.getDeltaEngine();
        List<String> partitionColumnNames = deltaLakeTable.getPartitionColumnNames();

        ScanBuilder scanBuilder = deltaLakeTable.getDeltaSnapshot().getScanBuilder();
        Scan scan = scanBuilder.build();
        try (FileSystemAccess access = deltaEngine.acquireFileSystemAccess();
                CloseableIterator<FilteredColumnarBatch> scanFilesAsBatches = scan.getScanFiles(deltaEngine)) {
            while (scanFilesAsBatches.hasNext()) {
                FilteredColumnarBatch scanFileBatch = scanFilesAsBatches.next();

                try (CloseableIterator<Row> scanFileRows = scanFileBatch.getRows()) {
                    while (scanFileRows.hasNext()) {
                        Row scanFileRow = scanFileRows.next();
                        Map<String, String> partitionValueMap = InternalScanFileUtils.getPartitionValues(scanFileRow);
                        List<String> partitionValues =
                                partitionColumnNames.stream().map(partitionValueMap::get).collect(
                                        Collectors.toList());
                        String partitionName = toHivePartitionName(partitionColumnNames, partitionValues);
                        partitionKeys.add(partitionName);
                    }
                }
            }
        } catch (Exception e) {
            LOG.error("Failed to get partition keys for table {}.{}.{}", catalogName, dbName, tableName, e);
            throw new StarRocksConnectorException(String.format("Failed to get partition keys for table %s.%s.%s",
                    catalogName, dbName, tableName), e);
        }

        return partitionKeys;
    }

    @Override
    public boolean tableExists(String dbName, String tableName) {
        return delegate.tableExists(dbName, tableName);
    }

    private int weighCheckpointEntry(Pair<DeltaLakeFileStatus, StructType> key, List<ColumnarBatch> value) {
        long estimatorEstimated = estimateByEstimator(
                key, value, CHECKPOINT_ESTIMATOR_SAMPLE_SIZE, CHECKPOINT_ESTIMATOR_MAX_DEPTH);
        long effectiveEstimated = estimatorEstimated > 0 ? estimatorEstimated :
                DeltaLakeCacheSizeEstimator.estimateCheckpointByStructure(key, value);
        return clampToInt(effectiveEstimated);
    }

    private int weighJsonEntry(DeltaLakeFileStatus key, List<JsonNode> value) {
        long estimatorEstimated = estimateByEstimator(key, value, JSON_ESTIMATOR_SAMPLE_SIZE, JSON_ESTIMATOR_MAX_DEPTH);
        long effectiveEstimated = estimatorEstimated > 0 ? estimatorEstimated :
                DeltaLakeCacheSizeEstimator.estimateJsonByStructure(key, value);
        return clampToInt(effectiveEstimated);
    }

    private long estimateByEstimator(Object key, Object value, int sampleSize, int maxDepth) {
        try {
            long keyEstimate = Estimator.estimate(key);
            long valueEstimate = Estimator.estimate(value, sampleSize, maxDepth);
            return keyEstimate + valueEstimate;
        } catch (Exception e) {
            LOG.warn("Failed to estimate cache entry using Estimator for key={}", key, e);
            return -1;
        }
    }

    private int clampToInt(long size) {
        if (size <= 0) {
            return 0;
        }
        return (int) Math.min(size, Integer.MAX_VALUE);
    }

    public void invalidateAll() {
        checkpointCache.invalidateAll();
        jsonCache.invalidateAll();
    }

    @Override
    public Map<String, Long> estimateCount() {
        return Map.of("checkpointCache", checkpointCache.size(), "jsonCache", jsonCache.size());
    }

    @Override
    public long estimateSize() {
        return Estimator.estimate(checkpointCache, 20) + Estimator.estimate(jsonCache, 20);
    }
}
