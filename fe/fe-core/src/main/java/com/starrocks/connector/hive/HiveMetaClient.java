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

import com.google.common.collect.Lists;
import com.starrocks.common.Config;
import com.starrocks.common.Pair;
import com.starrocks.common.profile.Timer;
import com.starrocks.common.profile.Tracers;
import com.starrocks.common.util.concurrent.lock.BlockingCallValidator;
import com.starrocks.connector.HdfsEnvironment;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.hive.events.MetastoreNotificationFetchException;
import com.starrocks.connector.hive.glue.AWSCatalogMetastoreClient;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.HiveMetaHookLoader;
import org.apache.hadoop.hive.metastore.HiveMetaStoreClient;
import org.apache.hadoop.hive.metastore.IMetaStoreClient;
import org.apache.hadoop.hive.metastore.RetryingMetaStoreClient;
import org.apache.hadoop.hive.metastore.api.ColumnStatisticsObj;
import org.apache.hadoop.hive.metastore.api.CurrentNotificationEventId;
import org.apache.hadoop.hive.metastore.api.Database;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.api.NotificationEventResponse;
import org.apache.hadoop.hive.metastore.api.Partition;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.thrift.transport.TTransportException;

import java.lang.reflect.Method;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static com.starrocks.common.profile.Tracers.Module.EXTERNAL;
import static com.starrocks.connector.hive.HiveConnector.HIVE_METASTORE_CONNECTION_POOL_SIZE;
import static com.starrocks.connector.hive.HiveConnector.HIVE_METASTORE_TIMEOUT;
import static com.starrocks.connector.hive.HiveConnector.HIVE_METASTORE_TYPE;
import static com.starrocks.connector.hive.HiveConnector.HIVE_METASTORE_URIS;

public class HiveMetaClient {
    private static final Logger LOG = LogManager.getLogger(HiveMetaClient.class);
    public static final String PARTITION_NULL_VALUE = "__HIVE_DEFAULT_PARTITION__";
    public static final String HUDI_PARTITION_NULL_VALUE = "default";

    public static final String DLF_HIVE_METASTORE = "dlf";
    public static final String GLUE_HIVE_METASTORE = "glue";
    // Maximum number of idle metastore connections in the connection pool at any point.
    private final int maxPoolSize;
    private static final int MAX_HMS_CONNECTION_POOL_SIZE_DEFAULT = 32;

    private final LinkedList<RecyclableClient> clientPool = new LinkedList<>();
    private final Object clientPoolLock = new Object();

    private final HiveConf conf;

    /**
     * Only for diagnostics: it is what the blocking-call guard reports, so a slow lock held across an HMS
     * request names the catalog whose latency it is bound to instead of just "hive-metastore". Null where
     * the client is built without one, which is every test and nothing in production.
     */
    private final String catalogName;

    // Required for creating an instance of RetryingMetaStoreClient.
    private static final HiveMetaHookLoader DUMMY_HOOK_LOADER = tbl -> null;

    public HiveMetaClient(HiveConf conf) {
        this(conf, null);
    }

    public HiveMetaClient(HiveConf conf, String catalogName) {
        this.conf = conf;
        this.catalogName = catalogName;
        this.maxPoolSize = conf.getInt(HIVE_METASTORE_CONNECTION_POOL_SIZE, MAX_HMS_CONNECTION_POOL_SIZE_DEFAULT);
    }

    public static HiveMetaClient createHiveMetaClient(String catalogName, HdfsEnvironment env,
                                                      Map<String, String> properties) {
        HiveConf conf = new HiveConf();
        conf.addResource(env.getConfiguration());
        properties.forEach(conf::set);
        if (properties.containsKey(HIVE_METASTORE_URIS)) {
            conf.set(MetastoreConf.ConfVars.THRIFT_URIS.getHiveName(), properties.get(HIVE_METASTORE_URIS));
        }
        String hmsTimeout = properties.getOrDefault(HIVE_METASTORE_TIMEOUT, String.valueOf(Config.hive_meta_store_timeout_s));
        String poolSize = properties.getOrDefault(HIVE_METASTORE_CONNECTION_POOL_SIZE,
                String.valueOf(MAX_HMS_CONNECTION_POOL_SIZE_DEFAULT));
        conf.set(MetastoreConf.ConfVars.CLIENT_SOCKET_TIMEOUT.getHiveName(), hmsTimeout);
        conf.set(HIVE_METASTORE_CONNECTION_POOL_SIZE, poolSize);
        return new HiveMetaClient(conf, catalogName);
    }

    public class RecyclableClient {
        private final IMetaStoreClient hiveClient;

        private RecyclableClient(HiveConf conf) throws MetaException {
            if (DLF_HIVE_METASTORE.equalsIgnoreCase(conf.get(HIVE_METASTORE_TYPE))) {
                hiveClient = RetryingMetaStoreClient.getProxy(conf, DUMMY_HOOK_LOADER,
                        DLFProxyMetaStoreClient.class.getName());
            } else if (GLUE_HIVE_METASTORE.equalsIgnoreCase(conf.get(HIVE_METASTORE_TYPE))) {
                hiveClient = RetryingMetaStoreClient.getProxy(conf, DUMMY_HOOK_LOADER,
                        AWSCatalogMetastoreClient.class.getName());
            } else {
                hiveClient = RetryingMetaStoreClient.getProxy(conf, DUMMY_HOOK_LOADER,
                        HiveMetaStoreClient.class.getName());
            }
        }

        // When the number of currently used clients is less than maxPoolSize,
        // the client will be recycled and reused. If it does, we close the client.
        public void finish() {
            boolean shouldClose = false;
            synchronized (clientPoolLock) {
                if (clientPool.size() >= maxPoolSize) {
                    shouldClose = true;
                } else {
                    clientPool.offer(this);
                }
            }
            if (shouldClose) {
                LOG.warn("There are more than {} connections currently accessing the metastore",
                        maxPoolSize);
                close();
            }
        }

        public void close() {
            hiveClient.close();
        }
    }

    public int getMaxClientPoolSize() {
        return maxPoolSize;
    }

    public int getClientSize() {
        return clientPool.size();
    }

    private RecyclableClient getClient() throws MetaException {
        // Every path to the metastore comes through here -- callRPC and the direct
        // getPartitionsByNames alike -- and a pool miss constructs a client, which connects.
        BlockingCallValidator.validateNotUnderLock("hive-metastore", catalogName);
        // The MetaStoreClient c'tor relies on knowing the Hadoop version by asking
        // org.apache.hadoop.util.VersionInfo. The VersionInfo class relies on opening
        // the 'common-version-info.properties' file as a resource from hadoop-common*.jar
        // using the Thread's context classloader. If necessary, set the Thread's context
        // classloader, otherwise VersionInfo will fail in it's c'tor.
        if (Thread.currentThread().getContextClassLoader() == null) {
            Thread.currentThread().setContextClassLoader(ClassLoader.getSystemClassLoader());
        }

        RecyclableClient client = null;
        synchronized (clientPoolLock) {
            client = clientPool.poll();
        }

        return client != null ? client : new RecyclableClient(conf);
    }

    public <T> T callRPC(String methodName, String messageIfError, Object... args) {
        return callRPC(methodName, messageIfError, null, args);
    }

    public <T> T callRPC(String methodName, String messageIfError, Class<?>[] argClasses, Object... args) {
        RecyclableClient client = null;
        StarRocksConnectorException connectionException = null;

        try {
            client = getClient();
            argClasses = argClasses == null ? ClassUtils.getCompatibleParamClasses(args) : argClasses;
            Method method = client.hiveClient.getClass().getDeclaredMethod(methodName, argClasses);
            return (T) method.invoke(client.hiveClient, args);
        } catch (Throwable e) {
            LOG.error(messageIfError, e);
            connectionException = new StarRocksConnectorException(messageIfError, e);
            throw connectionException;
        } finally {
            if (client == null && connectionException != null) {
                LOG.error("Failed to get hive client. {}", connectionException.getMessage());
            } else if (connectionException != null) {
                LOG.error("An exception occurred when using the current long link " +
                        "to access metastore. msg: {}", messageIfError);
                client.close();
            } else if (client != null) {
                client.finish();
            }
        }
    }

    public List<String> getAllDatabaseNames() {
        try (Timer ignored = Tracers.watchScope(EXTERNAL, "HMS.getAllDatabases")) {
            return callRPC("getAllDatabases", "Failed to getAllDatabases", new Object[0]);
        }
    }

    public void createDatabase(Database database) {
        Class<?>[] argClasses = {Database.class};

        try (Timer ignored = Tracers.watchScope(EXTERNAL, "HMS.createDatabase")) {
            callRPC("createDatabase", "Failed to create database " + database.getName(), argClasses, database);
        }
    }

    public void dropDatabase(String dbName, boolean deleteData) {
        try (Timer ignored = Tracers.watchScope(EXTERNAL, "HMS.dropDatabase")) {
            callRPC("dropDatabase", "Failed to drop database " + dbName, dbName, deleteData, false, false);
        }
    }

    public List<String> getAllTableNames(String dbName) {
        try (Timer ignored = Tracers.watchScope(EXTERNAL, "HMS.getAllTables")) {
            return callRPC("getAllTables", "Failed to get all table names on database: " + dbName, dbName);
        }
    }

    public void createTable(Table table) {
        Class<?>[] argClasses = {Table.class};
        try (Timer ignored = Tracers.watchScope(EXTERNAL, "HMS.createTable")) {
            callRPC("createTable", "Failed to create table " + table.getDbName() + "." + table.getTableName(),
                    argClasses, table);
        }
    }

    public void dropTable(String dbName, String tableName) {
        try (Timer ignored = Tracers.watchScope(EXTERNAL, "HMS.dropTable")) {
            callRPC("dropTable", "Failed to drop table " + dbName + "." + tableName,
                    dbName, tableName, true, false);
        }
    }

    public void alterTable(String dbName, String tableName, Table newTable) {
        Class<?>[] argClasses = {String.class, String.class, Table.class};
        try (Timer ignored = Tracers.watchScope(EXTERNAL, "HMS.alterTable")) {
            callRPC("alter_table", "Failed to alter table " + dbName + "." + tableName,
                    argClasses, dbName, tableName, newTable);
        }
    }

    public void alterPartition(String dbName, String tableName, Partition newPartition) {
        Class<?>[] argClasses = {String.class, String.class, Partition.class};
        try (Timer ignored = Tracers.watchScope(EXTERNAL, "HMS.alterPartition")) {
            callRPC("alter_partition", "Failed to alter partition " + dbName + "." + tableName + newPartition.getValues(),
                    argClasses, dbName, tableName, newPartition);
        }
    }

    public List<String> getPartitionKeys(String dbName, String tableName) {
        try (Timer ignored = Tracers.watchScope(EXTERNAL, "HMS.listPartitionNames")) {
            return callRPC("listPartitionNames", String.format("Failed to get partitionKeys on [%s.%s]", dbName, tableName),
                    dbName, tableName, (short) -1);
        }
    }

    public List<String> getPartitionKeysByValue(String dbName, String tableName, List<String> partitionValues) {
        try (Timer ignored = Tracers.watchScope(EXTERNAL, "HMS.listPartitionNamesByValue")) {
            return callRPC("listPartitionNames", String.format("Failed to get partitionKeys on [%s.%s]", dbName, tableName),
                    dbName, tableName, partitionValues, (short) -1);
        }
    }

    public List<Partition> getPartitionsByFilter(String dbName, String tableName, String filter) {
        return getPartitionsByFilter(dbName, tableName, filter, (short) -1);
    }

    public List<Partition> getPartitionsByFilter(String dbName, String tableName, String filter, short maxParts) {
        try (Timer ignored = Tracers.watchScope(EXTERNAL, "HMS.listPartitionsByFilter")) {
            return callRPC("listPartitionsByFilter",
                    String.format("Failed to get partitions by filter on [%s.%s]", dbName, tableName),
                    dbName, tableName, filter, maxParts);
        }
    }

    public Database getDb(String dbName) {
        try (Timer ignored = Tracers.watchScope(EXTERNAL, "HMS.getDatabase")) {
            return callRPC("getDatabase", String.format("Failed to get database %s", dbName), dbName);
        }
    }

    public Table getTable(String dbName, String tableName) {
        try (Timer ignored = Tracers.watchScope(EXTERNAL, "HMS.getTable")) {
            return callRPC("getTable", String.format("Failed to get table [%s.%s]", dbName, tableName),
                    dbName, tableName);
        }
    }

    public boolean tableExists(String dbName, String tableName) {
        try (Timer ignored = Tracers.watchScope(EXTERNAL, "HMS.tableExists")) {
            return callRPC("tableExists", String.format("Failed to get table exists [%s.%s]", dbName, tableName),
                    dbName, tableName);
        }
    }

    public Partition getPartition(String dbName, String tableName, List<String> partitionValues) {
        try (Timer ignored = Tracers.watchScope(EXTERNAL, "HMS.getPartition")) {
            return callRPC("getPartition", String.format("Failed to get partition on %s.%s", dbName, tableName),
                    dbName, tableName, partitionValues);
        }
    }

    public void addPartitions(String dbName, String tableName, List<Partition> partitions) {
        try (Timer ignored = Tracers.watchScope(EXTERNAL, "HMS.addPartitions")) {
            callRPC("add_partitions", String.format("Failed to add partitions on %s.%s",
                    dbName, tableName), partitions);
        }
    }

    public void dropPartition(String dbName, String tableName, List<String> partValues, boolean deleteData) {
        try (Timer ignored = Tracers.watchScope(EXTERNAL, "HMS.dropPartition")) {
            callRPC("dropPartition", String.format("Failed to drop partition on %s.%s.%s",
                    dbName, tableName, partValues), dbName, tableName, partValues, deleteData);
        }
    }

    /**
     * Both 'getPartitionsByNames' and 'getPartitionColumnStatistics' could throw exception or no response
     * when querying too many partitions at present. Due to statistics don't affect accuracy, user could adjust
     * session variable 'hive_partition_stats_sample_size' to ensure 'getPartitionColumnStat' normal return.
     * But "getPartitionsByNames" interface must return the full contents due to the need to get partition file information.
     * So a request that fails with a transport error is split in half and retried (see {@link #callInBatches}),
     * down to single partitions if needed: with 'hive.metastore.try.direct.sql' false, the hive metastore can throw
     * StackOverflow on many partitions. Partitions already fetched are not fetched again.
     *
     * @throws StarRocksConnectorException if a request still fails, including one for a single partition, which
     *                                     points at a problem in the user's hive metastore.
     */
    public List<Partition> getPartitionsByNames(String dbName, String tblName, List<String> partitionNames) {
        int size = partitionNames.size();
        Tracers.record(EXTERNAL, "HMS.PARTITIONS.getPartitionsByNames." + tblName, size + " partitions");
        try (Timer ignored = Tracers.watchScope(EXTERNAL, "HMS.getPartitionsByNames")) {
            List<Partition> partitions = Lists.newArrayList();
            callInBatches("getPartitionsByNames", dbName, tblName, partitionNames, Math.max(1, size),
                    partitionsMaxSplitDepth(size), true,
                    (client, parts) -> partitions.addAll(client.hiveClient.getPartitionsByNames(dbName, tblName, parts)),
                    (failedBatch, pending, cause) -> {
                        LOG.error("Failed to get partitions on {}.{}", dbName, tblName, cause);
                        return new StarRocksConnectorException("Failed to get partitions on [%s.%s] from meta store: %s",
                                dbName, tblName, cause.getMessage());
                    });
            if (partitions.size() != partitionNames.size()) {
                LOG.warn("Expect to fetch {} partition on [{}.{}], but actually fetched {} partition",
                        partitionNames.size(), dbName, tblName, partitions.size());
            }
            return partitions;
        }
    }

    // How many times a failing partition request may be split: deep enough to reach single partitions, as the
    // request must return everything, unless hive_partition_stats_rpc_max_split_depth is 0 (splitting disabled).
    private static int partitionsMaxSplitDepth(int partitionCount) {
        int configured = Math.max(0, Config.hive_partition_stats_rpc_max_split_depth);
        if (configured == 0) {
            return 0;
        }
        int toSinglePartitions = partitionCount <= 1 ? 0 : 32 - Integer.numberOfLeadingZeros(partitionCount - 1);
        return Math.max(configured, toSinglePartitions);
    }

    public List<ColumnStatisticsObj> getTableColumnStats(String dbName, String tableName, List<String> columns) {
        try (Timer ignored = Tracers.watchScope(EXTERNAL, "HMS.getTableColumnStatistics")) {
            return callRPC("getTableColumnStatistics",
                    String.format("Failed to get table column statistics on [%s.%s]", dbName, tableName),
                    dbName, tableName, columns);
        }
    }

    /**
     * Fetches the partition column statistics in batches of {@code hive_partition_stats_rpc_batch_size}
     * partitions, so that one slow request (e.g. AWS Glue serves it one partition at a time) does not time out
     * as a whole. A batch that fails with a transport error is split in half and retried, at most
     * {@code hive_partition_stats_rpc_max_split_depth} times; the other batches are not fetched again.
     * A client that failed is closed, not returned to the pool, and at most one client is in use at a time.
     *
     * @throws PartitionColumnStatsException when a batch still fails. The fetch stops there; the exception
     *                                       carries the statistics fetched so far and the partitions not fetched.
     */
    public Map<String, List<ColumnStatisticsObj>> getPartitionColumnStats(String dbName, String tblName,
                                                                          List<String> partitionNames, List<String> columnNames) {
        int size = partitionNames.size();
        Tracers.record(EXTERNAL, "HMS.PARTITIONS.getPartitionColumnStats." + tblName, size + " partitionStats");
        try (Timer ignored = Tracers.watchScope(EXTERNAL, "HMS.getPartitionColumnStats")) {
            Map<String, List<ColumnStatisticsObj>> partitionStats =
                    getPartitionColumnStatsInBatches(dbName, tblName, partitionNames, columnNames);
            if (partitionStats.size() != partitionNames.size()) {
                LOG.warn("Expect to fetch {} partitionStats on [{}.{}], but actually fetched {} partition",
                        partitionNames.size(), dbName, tblName, partitionStats.size());
            }
            return partitionStats;
        }
    }

    private Map<String, List<ColumnStatisticsObj>> getPartitionColumnStatsInBatches(String dbName,
                                                                                   String tableName,
                                                                                   List<String> partNames,
                                                                                   List<String> columnNames) {
        Map<String, List<ColumnStatisticsObj>> partitionStats = new HashMap<>();
        callInBatches("getPartitionColumnStatistics", dbName, tableName, partNames,
                Math.max(1, Config.hive_partition_stats_rpc_batch_size),
                Math.max(0, Config.hive_partition_stats_rpc_max_split_depth), false,
                (client, parts) -> partitionStats.putAll(
                        client.hiveClient.getPartitionColumnStatistics(dbName, tableName, parts, columnNames)),
                (failedBatch, pending, cause) -> partitionColumnStatsFailure(dbName, tableName, partNames, failedBatch,
                        pending, partitionStats, cause));
        return partitionStats;
    }

    /** One metastore call for a batch of partition names; adds its result to the caller's accumulator. */
    @FunctionalInterface
    private interface BatchCall {
        void call(RecyclableClient client, List<String> partNames) throws Exception;
    }

    /** Builds the exception thrown when a batch still fails; the batches not yet fetched are in {@code pending}. */
    @FunctionalInterface
    private interface BatchFailure {
        RuntimeException fail(List<String> failedBatch, Deque<Pair<List<String>, Integer>> pending, Exception cause);
    }

    /**
     * Calls the metastore for {@code partNames} in batches of {@code batchSize}. A batch that fails with a
     * transport error (e.g. a read timeout) is split in half and retried, at most {@code maxSplitDepth} times;
     * batches already fetched are not fetched again. Any other error, or a batch that still fails, stops the
     * calls with the exception from {@code onFailure}. A client that failed is closed, not returned to the pool,
     * and at most one client is in use at a time.
     *
     * <p>{@code retrySinglePartitionOnce}: a request for a single partition cannot be split, so when the whole
     * request is one partition it is retried once on a new client instead (retry enabled, i.e. maxSplitDepth > 0).
     */
    private void callInBatches(String rpcName, String dbName, String tableName, List<String> partNames,
                               int batchSize, int maxSplitDepth, boolean retrySinglePartitionOnce,
                               BatchCall call, BatchFailure onFailure) {
        boolean singlePartitionRetry = retrySinglePartitionOnce && maxSplitDepth > 0 && partNames.size() == 1;
        // Each element is a batch of partition names and the number of times it has been split.
        Deque<Pair<List<String>, Integer>> pending = new ArrayDeque<>();
        for (List<String> batch : Lists.partition(partNames, batchSize)) {
            pending.addLast(Pair.create(batch, 0));
        }

        int splitCount = 0;
        while (!pending.isEmpty()) {
            Pair<List<String>, Integer> batch = pending.pollFirst();
            List<String> parts = batch.first;
            int depth = batch.second;
            RecyclableClient client = null;
            boolean succeeded = false;
            try {
                client = getClient();
                call.call(client, parts);
                succeeded = true;
            } catch (TTransportException te) {
                if (parts.size() > 1 && depth < maxSplitDepth) {
                    splitCount++;
                    LOG.warn("Failed to {} on [{}.{}] for {} partitions, split it in half and retry " +
                                    "({} of {} splits), msg: {}", rpcName, dbName, tableName, parts.size(),
                            depth + 1, maxSplitDepth, te.getMessage());
                    int mid = parts.size() / 2;
                    pending.addFirst(Pair.create(parts.subList(mid, parts.size()), depth + 1));
                    pending.addFirst(Pair.create(parts.subList(0, mid), depth + 1));
                    continue;
                }
                if (singlePartitionRetry) {
                    singlePartitionRetry = false;
                    LOG.warn("Failed to {} on [{}.{}] for 1 partition, retry once on a new client, msg: {}",
                            rpcName, dbName, tableName, te.getMessage());
                    pending.addFirst(batch);
                    continue;
                }
                throw onFailure.fail(parts, pending, te);
            } catch (Exception e) {
                throw onFailure.fail(parts, pending, e);
            } finally {
                if (client != null) {
                    if (succeeded) {
                        client.finish();
                    } else {
                        // The connection may be broken; do not return it to the pool.
                        client.close();
                    }
                }
            }
        }
        if (splitCount > 0) {
            LOG.info("Succeed to {} on [{}.{}] for {} partitions after {} splits",
                    rpcName, dbName, tableName, partNames.size(), splitCount);
        }
    }

    private PartitionColumnStatsException partitionColumnStatsFailure(String dbName, String tableName,
                                                                      List<String> partNames,
                                                                      List<String> failedBatch,
                                                                      Deque<Pair<List<String>, Integer>> pending,
                                                                      Map<String, List<ColumnStatisticsObj>> fetched,
                                                                      Exception cause) {
        Set<String> unfetched = new HashSet<>(failedBatch);
        pending.forEach(batch -> unfetched.addAll(batch.first));
        LOG.warn("Failed to getPartitionColumnStatistics on [{}.{}]: {} of {} partitions not fetched",
                dbName, tableName, unfetched.size(), partNames.size(), cause);
        return new PartitionColumnStatsException(String.format(
                "Failed to getPartitionColumnStatistics on [%s.%s], %d of %d partitions not fetched, msg: %s",
                dbName, tableName, unfetched.size(), partNames.size(), cause.getMessage()),
                cause, fetched, unfetched);
    }

    /**
     * A partition column statistics fetch that failed part way. It carries the statistics of the batches that
     * succeeded and the names of the partitions whose statistics were not fetched.
     */
    public static class PartitionColumnStatsException extends StarRocksConnectorException {
        private final Map<String, List<ColumnStatisticsObj>> fetchedStats;
        private final Set<String> unfetchedPartitions;

        public PartitionColumnStatsException(String message, Throwable cause,
                                             Map<String, List<ColumnStatisticsObj>> fetchedStats,
                                             Set<String> unfetchedPartitions) {
            super(message, cause);
            this.fetchedStats = fetchedStats;
            this.unfetchedPartitions = unfetchedPartitions;
        }

        public Map<String, List<ColumnStatisticsObj>> getFetchedStats() {
            return fetchedStats;
        }

        public Set<String> getUnfetchedPartitions() {
            return unfetchedPartitions;
        }
    }

    public CurrentNotificationEventId getCurrentNotificationEventId() {
        try {
            return callRPC("getCurrentNotificationEventId",
                    "Failed to fetch current notification event id", new Object[0]);
        } catch (Exception e) {
            throw new MetastoreNotificationFetchException(e.getMessage());
        }
    }

    public NotificationEventResponse getNextNotification(long lastEventId,
                                                         int maxEvents,
                                                         IMetaStoreClient.NotificationFilter filter)
            throws MetastoreNotificationFetchException {
        try {
            Class<?>[] argClasses = {long.class, int.class, IMetaStoreClient.NotificationFilter.class};
            return callRPC("getNextNotification", "Failed to get next notification based on last event id: " + lastEventId,
                    argClasses, lastEventId, maxEvents, filter);
        } catch (Exception e) {
            throw new MetastoreNotificationFetchException(e.getMessage());
        }
    }

    static class ClassUtils {
        private static final HashMap WRAPPER_TO_PRIMITIVE = new HashMap();

        static {
            WRAPPER_TO_PRIMITIVE.put(Boolean.class, Boolean.TYPE);
            WRAPPER_TO_PRIMITIVE.put(Character.class, Character.TYPE);
            WRAPPER_TO_PRIMITIVE.put(Byte.class, Byte.TYPE);
            WRAPPER_TO_PRIMITIVE.put(Short.class, Short.TYPE);
            WRAPPER_TO_PRIMITIVE.put(Integer.class, Integer.TYPE);
            WRAPPER_TO_PRIMITIVE.put(Float.class, Float.TYPE);
            WRAPPER_TO_PRIMITIVE.put(Long.class, Long.TYPE);
            WRAPPER_TO_PRIMITIVE.put(Double.class, Double.TYPE);
            WRAPPER_TO_PRIMITIVE.put(String.class, String.class);
        }

        public static Class<?>[] getCompatibleParamClasses(Object[] args) {
            Class<?>[] argTypes = new Class[args.length];
            for (int i = 0; i < args.length; i++) {
                argTypes[i] = toPrimitiveClass(args[i].getClass());
            }
            return argTypes;
        }

        public static Class<?> toPrimitiveClass(Class<?> parameterType) {
            if (List.class.isAssignableFrom(parameterType)) {
                return List.class;
            } else if (!parameterType.isPrimitive()) {
                Class<?> wrapperType = getWrapperType(parameterType);

                assert wrapperType != null;
                return wrapperType;
            } else {
                return parameterType;
            }
        }

        public static Class<?> getWrapperType(Class<?> primitiveType) {
            return (Class) WRAPPER_TO_PRIMITIVE.get(primitiveType);
        }
    }
}
