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

import com.starrocks.common.Config;
import com.starrocks.common.util.LogUtil;
import com.starrocks.connector.exception.StarRocksConnectorException;
import mockit.Expectations;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import mockit.Verifications;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.HiveMetaHookLoader;
import org.apache.hadoop.hive.metastore.HiveMetaStoreClient;
import org.apache.hadoop.hive.metastore.IMetaStoreClient;
import org.apache.hadoop.hive.metastore.RetryingMetaStoreClient;
import org.apache.hadoop.hive.metastore.api.ColumnStatisticsObj;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.api.Partition;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf;
import org.apache.thrift.TException;
import org.apache.thrift.transport.TTransportException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.starrocks.connector.hive.HiveConnector.HIVE_METASTORE_CONNECTION_POOL_SIZE;

public class HiveMetaClientTest {
    @Test
    public void testClientPool(@Mocked HiveMetaStoreClient metaStoreClient) throws Exception {
        new Expectations() {
            {
                metaStoreClient.getTable(anyString, anyString);
                result = new Table();
                minTimes = 0;
            }
        };

        final int[] clientNum = {0};

        new MockUp<RetryingMetaStoreClient>() {
            @Mock
            public IMetaStoreClient getProxy(Configuration hiveConf, HiveMetaHookLoader hookLoader,
                                             ConcurrentHashMap<String, Long> metaCallTimeMap, String mscClassName,
                                             boolean allowEmbedded) throws MetaException {
                clientNum[0]++;
                return metaStoreClient;
            }
        };

        HiveConf hiveConf = new HiveConf();
        hiveConf.set(MetastoreConf.ConfVars.THRIFT_URIS.getHiveName(), "thrift://127.0.0.1:9030");
        HiveMetaClient client = new HiveMetaClient(hiveConf);
        // NOTE: this is HiveMetaClient.MAX_HMS_CONNECTION_POOL_SIZE
        int poolSize = 32;

        // call client method concurrently,
        // and make sure the number of hive clients will not exceed poolSize
        for (int i = 0; i < 10; i++) {
            ExecutorService es = Executors.newCachedThreadPool();
            for (int j = 0; j < poolSize; j++) {
                es.execute(() -> {
                    try {
                        client.getTable("db", "tbl");
                    } catch (Exception e) {
                        e.printStackTrace();
                        Assertions.fail(e.getMessage());
                    }
                });
            }
            es.shutdown();
            es.awaitTermination(1, TimeUnit.HOURS);
        }
        System.out.println("called times is " + clientNum[0]);

        Assertions.assertTrue(
                clientNum[0] >= 1 && clientNum[0] <= poolSize);
    }

    @Test
    public void testGetHiveClient() {
        HiveConf hiveConf = new HiveConf();
        hiveConf.set(MetastoreConf.ConfVars.THRIFT_URIS.getHiveName(), "thrift://127.0.0.1:90303");
        HiveMetaClient client = new HiveMetaClient(hiveConf);
        try {
            client.getAllDatabaseNames();
        } catch (Exception e) {
            Assertions.assertTrue(LogUtil.getUnwoundExceptionMessage(e).contains("Invalid port 90303"));
        }
    }

    @Test
    public void testRecyclableClient(@Mocked HiveMetaStoreClient metaStoreClient) throws TException {
        new Expectations() {
            {
                metaStoreClient.getTable(anyString, anyString);
                result = new Exception("get table failed");
                minTimes = 0;
            }
        };

        new MockUp<RetryingMetaStoreClient>() {
            @Mock
            public IMetaStoreClient getProxy(Configuration hiveConf, HiveMetaHookLoader hookLoader,
                                             ConcurrentHashMap<String, Long> metaCallTimeMap, String mscClassName,
                                             boolean allowEmbedded) throws MetaException {
                return metaStoreClient;
            }
        };

        HiveConf hiveConf = new HiveConf();
        hiveConf.set(HIVE_METASTORE_CONNECTION_POOL_SIZE, "48");
        hiveConf.set(MetastoreConf.ConfVars.THRIFT_URIS.getHiveName(), "thrift://127.0.0.1:90300");
        HiveMetaClient client = new HiveMetaClient(hiveConf);
        Assertions.assertEquals(48, client.getMaxClientPoolSize());
        try {
            client.getTable("db", "tbl");
        } catch (Exception e) {
            Assertions.assertTrue(e.getMessage().contains("Failed to get table"));
            Assertions.assertEquals(0, client.getClientSize());
        }

        new Expectations() {
            {
                metaStoreClient.getTable(anyString, anyString);
                result = new Table();
                minTimes = 0;
            }
        };

        client.getTable("db", "tbl");
        Assertions.assertEquals(1, client.getClientSize());

        client.getTable("db", "tbl");
        Assertions.assertEquals(1, client.getClientSize());

    }

    @Test
    public void testRecyclableClientFinishClosesWhenPoolFull(
            @Mocked HiveMetaStoreClient metaStoreClient) throws Exception {
        new Expectations() {
            {
                metaStoreClient.getTable(anyString, anyString);
                result = new Table();
                minTimes = 0;
            }
        };

        // Use CyclicBarrier to ensure all 3 threads create their clients before any of them
        // can complete getTable and call finish(). Without this, due to the mock's instant
        // getTable return, threads may run sequentially and only 1 client is ever created,
        // so the pool never fills and close() is never called.
        CyclicBarrier barrier = new CyclicBarrier(3);

        new MockUp<RetryingMetaStoreClient>() {
            @Mock
            public IMetaStoreClient getProxy(Configuration hiveConf, HiveMetaHookLoader hookLoader,
                                             ConcurrentHashMap<String, Long> metaCallTimeMap, String mscClassName,
                                             boolean allowEmbedded) throws MetaException {
                try {
                    barrier.await(10, TimeUnit.SECONDS);
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
                return metaStoreClient;
            }
        };

        HiveConf hiveConf = new HiveConf();
        hiveConf.set(HIVE_METASTORE_CONNECTION_POOL_SIZE, "2");
        hiveConf.set(MetastoreConf.ConfVars.THRIFT_URIS.getHiveName(), "thrift://127.0.0.1:90300");
        HiveMetaClient client = new HiveMetaClient(hiveConf);

        ExecutorService es = Executors.newFixedThreadPool(3);
        for (int i = 0; i < 3; i++) {
            es.execute(() -> {
                try {
                    client.getTable("db", "tbl");
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            });
        }
        es.shutdown();
        es.awaitTermination(10, TimeUnit.SECONDS);

        Assertions.assertEquals(2, client.getClientSize());

        new Verifications() {
            {
                metaStoreClient.close();
                times = 1;
            }
        };
    }

    @Test
    public void testGetTextFileFormatDesc() {
        // Check is using default delimiter
        TextFileFormatDesc emptyDesc = HiveMetastoreApiConverter.toTextFileFormatDesc(new HashMap<>());
        Assertions.assertNull(emptyDesc.getFieldDelim());
        Assertions.assertNull(emptyDesc.getLineDelim());
        Assertions.assertNull(emptyDesc.getCollectionDelim());
        Assertions.assertNull(emptyDesc.getMapkeyDelim());

        // Check blank delimiter
        Map<String, String> blankParameters = new HashMap<>();
        blankParameters.put("field.delim", "");
        blankParameters.put("line.delim", "");
        blankParameters.put("collection.delim", "");
        blankParameters.put("mapkey.delim", "");
        TextFileFormatDesc blankDesc = HiveMetastoreApiConverter.toTextFileFormatDesc(blankParameters);
        Assertions.assertNull(blankDesc.getFieldDelim());
        Assertions.assertNull(blankDesc.getLineDelim());
        Assertions.assertNull(blankDesc.getCollectionDelim());
        Assertions.assertNull(blankDesc.getMapkeyDelim());
        Assertions.assertEquals(0, blankDesc.getSkipHeaderLineCount());

        // Check is using OpenCSVSerde
        Map<String, String> openCSVParameters = new HashMap<>();
        openCSVParameters.put("separatorChar", ",");
        TextFileFormatDesc openCSVDesc = HiveMetastoreApiConverter.toTextFileFormatDesc(openCSVParameters);
        Assertions.assertEquals(",", openCSVDesc.getFieldDelim());
        Assertions.assertNull(openCSVDesc.getLineDelim());
        Assertions.assertNull(openCSVDesc.getCollectionDelim());
        Assertions.assertNull(openCSVDesc.getMapkeyDelim());

        // Check is using custom delimiter
        Map<String, String> parameters = new HashMap<>();
        parameters.put("field.delim", ",");
        parameters.put("line.delim", "\004");
        parameters.put("collection.delim", "\006");
        parameters.put("mapkey.delim", ":");
        parameters.put("skip.header.line.count", "2");
        TextFileFormatDesc customDesc = HiveMetastoreApiConverter.toTextFileFormatDesc(parameters);
        Assertions.assertEquals(",", customDesc.getFieldDelim());
        Assertions.assertEquals("\004", customDesc.getLineDelim());
        Assertions.assertEquals("\006", customDesc.getCollectionDelim());
        Assertions.assertEquals(":", customDesc.getMapkeyDelim());
        Assertions.assertEquals(2, customDesc.getSkipHeaderLineCount());
        parameters.put("skip.header.line.count", "-10");
        customDesc = HiveMetastoreApiConverter.toTextFileFormatDesc(parameters);
        Assertions.assertEquals(0, customDesc.getSkipHeaderLineCount());
    }

    @Test
    public void testDropTable(@Mocked HiveMetaStoreClient metaStoreClient) throws TException {
        new Expectations() {
            {
                metaStoreClient.dropTable("hive_db", "hive_table", anyBoolean, anyBoolean);
                result = any;
            }
        };

        HiveConf hiveConf = new HiveConf();
        hiveConf.set(MetastoreConf.ConfVars.THRIFT_URIS.getHiveName(), "thrift://127.0.0.1:90300");
        HiveMetaClient client = new HiveMetaClient(hiveConf);
        client.dropTable("hive_db", "hive_table");
    }

    @Test
    public void testTableExists(@Mocked HiveMetaStoreClient metaStoreClient) throws TException {
        new Expectations() {
            {
                metaStoreClient.tableExists("hive_db", "hive_table");
                result = true;
            }
        };
        HiveConf hiveConf = new HiveConf();
        hiveConf.set(MetastoreConf.ConfVars.THRIFT_URIS.getHiveName(), "thrift://127.0.0.1:90300");
        HiveMetaClient client = new HiveMetaClient(hiveConf);
        Assertions.assertTrue(client.tableExists("hive_db", "hive_table"));
    }

    @Test
    public void testForCoverage(@Mocked HiveMetaStoreClient metaStoreClient) throws TException {
        Partition partition = new Partition();
        String dbName = "hive_db";
        String tblName = "hive_table";

        new Expectations() {
            {
                metaStoreClient.alter_table(dbName, tblName, null);
                result = any;

                metaStoreClient.alter_partition(dbName, tblName, partition);
                result = any;

                metaStoreClient.listPartitionNames(dbName, tblName, (short) -1);
                result = any;

                metaStoreClient.listPartitionNames(dbName, tblName, new ArrayList<String>(), (short) -1);
                result = any;

                metaStoreClient.getPartitionsByNames(dbName, tblName, Arrays.asList("retry"));
                result = new TTransportException("something wrong");

                metaStoreClient.getTableColumnStatistics(dbName, tblName, new ArrayList<>());
                result = any;

                metaStoreClient.getNextNotification(0, 0, null);
                result = any;
            }
        };
        HiveConf hiveConf = new HiveConf();
        hiveConf.set(MetastoreConf.ConfVars.THRIFT_URIS.getHiveName(), "thrift://127.0.0.1:90300");
        HiveMetaClient client = new HiveMetaClient(hiveConf);
        client.alterTable(dbName, tblName, null);
        client.alterPartition("hive_db", "hive_table", partition);
        client.getPartitionKeys(dbName, tblName);
        client.getPartitionKeysByValue(dbName, tblName, new ArrayList<String>());

        // No partitions, no request.
        Assertions.assertTrue(client.getPartitionsByNames(dbName, tblName, new ArrayList<>()).isEmpty());
        Assertions.assertThrows(StarRocksConnectorException.class,
                () -> client.getPartitionsByNames(dbName, tblName, Arrays.asList("retry")));

        // No partitions, no request.
        Assertions.assertTrue(client.getPartitionColumnStats(dbName, tblName, new ArrayList<>(), Arrays.asList()).isEmpty());
        client.getTableColumnStats(dbName, tblName, new ArrayList<>());
        client.getNextNotification(0, 0, null);

    }

    /**
     * A metastore client whose partition column statistics and partitions-by-names calls fail with a transport error when
     * {@code failsOn} matches the requested partitions. It records every request and every close.
     */
    private static class FakePartitionStatsClient {
        final List<List<String>> requests = new ArrayList<>();
        int closeCount = 0;
        Predicate<List<String>> failsOn = parts -> false;
        // Requests that fail regardless of failsOn, counted down per request.
        int failNextRequests = 0;
        boolean failWithMetaException = false;

        @SuppressWarnings("unchecked")
        IMetaStoreClient proxy() {
            return (IMetaStoreClient) Proxy.newProxyInstance(IMetaStoreClient.class.getClassLoader(),
                    new Class<?>[] {IMetaStoreClient.class}, (p, method, args) -> {
                        if (method.getName().equals("close")) {
                            closeCount++;
                            return null;
                        }
                        if (method.getName().equals("getPartitionColumnStatistics") && args.length == 4) {
                            List<String> parts = new ArrayList<>((List<String>) args[2]);
                            requests.add(parts);
                            if (failsOn.test(parts)) {
                                if (failWithMetaException) {
                                    throw new MetaException("rejected");
                                }
                                throw new TTransportException("Socket is closed by peer");
                            }
                            Map<String, List<ColumnStatisticsObj>> res = new HashMap<>();
                            parts.forEach(part -> res.put(part, new ArrayList<>()));
                            return res;
                        }
                        if (method.getName().equals("getPartitionsByNames") && args.length == 3) {
                            List<String> parts = new ArrayList<>((List<String>) args[2]);
                            requests.add(parts);
                            if (failNextRequests > 0) {
                                failNextRequests--;
                                throw new TTransportException("Read timed out");
                            }
                            if (failsOn.test(parts)) {
                                if (failWithMetaException) {
                                    throw new MetaException("rejected");
                                }
                                throw new TTransportException("Socket is closed by peer");
                            }
                            return parts.stream().map(part -> new org.apache.hadoop.hive.metastore.api.Partition())
                                    .collect(Collectors.toList());
                        }
                        return null;
                    });
        }
    }

    private static List<String> partitions(int n) {
        return IntStream.range(0, n).mapToObj(i -> "p" + i).collect(Collectors.toList());
    }

    private HiveMetaClient newClient(FakePartitionStatsClient fake) {
        IMetaStoreClient proxy = fake.proxy();
        new MockUp<RetryingMetaStoreClient>() {
            @Mock
            public IMetaStoreClient getProxy(Configuration hiveConf, HiveMetaHookLoader hookLoader,
                                             ConcurrentHashMap<String, Long> metaCallTimeMap, String mscClassName,
                                             boolean allowEmbedded) throws MetaException {
                return proxy;
            }
        };
        HiveConf hiveConf = new HiveConf();
        hiveConf.set(MetastoreConf.ConfVars.THRIFT_URIS.getHiveName(), "thrift://127.0.0.1:90300");
        return new HiveMetaClient(hiveConf);
    }

    private static void withStatsRpcConfig(int batchSize, int maxSplitDepth, Runnable body) {
        int oldBatchSize = Config.hive_partition_stats_rpc_batch_size;
        int oldMaxSplitDepth = Config.hive_partition_stats_rpc_max_split_depth;
        Config.hive_partition_stats_rpc_batch_size = batchSize;
        Config.hive_partition_stats_rpc_max_split_depth = maxSplitDepth;
        try {
            body.run();
        } finally {
            Config.hive_partition_stats_rpc_batch_size = oldBatchSize;
            Config.hive_partition_stats_rpc_max_split_depth = oldMaxSplitDepth;
        }
    }

    private static List<Integer> requestSizes(FakePartitionStatsClient fake) {
        return fake.requests.stream().map(List::size).collect(Collectors.toList());
    }

    @Test
    public void testPartitionColumnStatsFetchedInBatches() {
        FakePartitionStatsClient fake = new FakePartitionStatsClient();
        HiveMetaClient client = newClient(fake);
        withStatsRpcConfig(3, 3, () -> {
            Map<String, List<ColumnStatisticsObj>> stats =
                    client.getPartitionColumnStats("db", "tbl", partitions(7), Arrays.asList("c1"));
            Assertions.assertEquals(7, stats.size());
            Assertions.assertEquals(Arrays.asList(3, 3, 1), requestSizes(fake));
            Assertions.assertEquals(0, fake.closeCount);
        });
    }

    @Test
    public void testPartitionColumnStatsSplitsOnlyFailedBatch() {
        FakePartitionStatsClient fake = new FakePartitionStatsClient();
        // A request for more than 2 partitions that includes p5 times out.
        fake.failsOn = parts -> parts.size() > 2 && parts.contains("p5");
        HiveMetaClient client = newClient(fake);
        withStatsRpcConfig(4, 3, () -> {
            Map<String, List<ColumnStatisticsObj>> stats =
                    client.getPartitionColumnStats("db", "tbl", partitions(8), Arrays.asList("c1"));
            Assertions.assertEquals(8, stats.size());
            // p0..p3 is fetched once; only the failed batch p4..p7 is split.
            Assertions.assertEquals(Arrays.asList(
                    partitions(4),
                    Arrays.asList("p4", "p5", "p6", "p7"),
                    Arrays.asList("p4", "p5"),
                    Arrays.asList("p6", "p7")), fake.requests);
            // The client of the failed request is closed, not returned to the pool.
            Assertions.assertEquals(1, fake.closeCount);
        });
    }

    @Test
    public void testPartitionColumnStatsStopsAtMaxSplitDepth() {
        FakePartitionStatsClient fake = new FakePartitionStatsClient();
        fake.failsOn = parts -> parts.contains("p4");
        HiveMetaClient client = newClient(fake);
        withStatsRpcConfig(4, 1, () -> {
            HiveMetaClient.PartitionColumnStatsException e = Assertions.assertThrows(
                    HiveMetaClient.PartitionColumnStatsException.class,
                    () -> client.getPartitionColumnStats("db", "tbl", partitions(12), Arrays.asList("c1")));
            // p0..p3 ok, p4..p7 fails, split once into p4,p5 which fails again: stop, p8..p11 is not requested.
            Assertions.assertEquals(Arrays.asList(4, 4, 2), requestSizes(fake));
            Assertions.assertEquals(new HashSet<>(partitions(4)), e.getFetchedStats().keySet());
            Set<String> unfetched = new HashSet<>(partitions(12));
            unfetched.removeAll(partitions(4));
            Assertions.assertEquals(unfetched, e.getUnfetchedPartitions());
            Assertions.assertEquals(2, fake.closeCount);
        });
    }

    @Test
    public void testPartitionColumnStatsSinglePartitionFailureNotSplit() {
        FakePartitionStatsClient fake = new FakePartitionStatsClient();
        fake.failsOn = parts -> true;
        HiveMetaClient client = newClient(fake);
        withStatsRpcConfig(500, 3, () -> {
            Assertions.assertThrows(HiveMetaClient.PartitionColumnStatsException.class,
                    () -> client.getPartitionColumnStats("db", "tbl", partitions(1), Arrays.asList("c1")));
            Assertions.assertEquals(Arrays.asList(1), requestSizes(fake));
        });
    }

    @Test
    public void testPartitionColumnStatsNoSplitWhenDisabledOrNonTransportError() {
        FakePartitionStatsClient fake = new FakePartitionStatsClient();
        fake.failsOn = parts -> true;
        HiveMetaClient client = newClient(fake);
        withStatsRpcConfig(500, 0, () -> {
            Assertions.assertThrows(HiveMetaClient.PartitionColumnStatsException.class,
                    () -> client.getPartitionColumnStats("db", "tbl", partitions(10), Arrays.asList("c1")));
            Assertions.assertEquals(Arrays.asList(10), requestSizes(fake));
        });

        fake.requests.clear();
        fake.failWithMetaException = true;
        withStatsRpcConfig(500, 3, () -> {
            Assertions.assertThrows(HiveMetaClient.PartitionColumnStatsException.class,
                    () -> client.getPartitionColumnStats("db", "tbl", partitions(10), Arrays.asList("c1")));
            Assertions.assertEquals(Arrays.asList(10), requestSizes(fake));
        });
    }

    // A partition request must return everything, so a failing half is split down to single partitions even past
    // hive_partition_stats_rpc_max_split_depth; the halves already fetched are not fetched again.
    @Test
    public void testPartitionsByNamesSplitsOnlyFailedHalfDownToSinglePartitions() {
        FakePartitionStatsClient fake = new FakePartitionStatsClient();
        fake.failsOn = parts -> parts.size() > 1 && parts.contains("p5");
        HiveMetaClient client = newClient(fake);
        withStatsRpcConfig(500, 1, () -> {
            Assertions.assertEquals(8, client.getPartitionsByNames("db", "tbl", partitions(8)).size());
            Assertions.assertEquals(Arrays.asList(
                    partitions(8),
                    partitions(4),
                    Arrays.asList("p4", "p5", "p6", "p7"),
                    Arrays.asList("p4", "p5"),
                    Arrays.asList("p4"),
                    Arrays.asList("p5"),
                    Arrays.asList("p6", "p7")), fake.requests);
            // Each failed request's client is closed, not returned to the pool.
            Assertions.assertEquals(3, fake.closeCount);
        });
    }

    @Test
    public void testPartitionsByNamesFailsWhenSinglePartitionFails() {
        FakePartitionStatsClient fake = new FakePartitionStatsClient();
        fake.failsOn = parts -> parts.contains("p5");
        HiveMetaClient client = newClient(fake);
        withStatsRpcConfig(500, 3, () -> {
            Assertions.assertThrows(StarRocksConnectorException.class,
                    () -> client.getPartitionsByNames("db", "tbl", partitions(8)));
            // Stops at p5 alone; p6, p7 are not requested.
            Assertions.assertEquals(Arrays.asList(8, 4, 4, 2, 1, 1), requestSizes(fake));
        });
    }

    @Test
    public void testPartitionsByNamesNoSplitWhenDisabledOrNonTransportError() {
        FakePartitionStatsClient fake = new FakePartitionStatsClient();
        fake.failsOn = parts -> true;
        HiveMetaClient client = newClient(fake);
        withStatsRpcConfig(500, 0, () -> {
            Assertions.assertThrows(StarRocksConnectorException.class,
                    () -> client.getPartitionsByNames("db", "tbl", partitions(10)));
            Assertions.assertEquals(Arrays.asList(10), requestSizes(fake));
        });

        fake.requests.clear();
        fake.failWithMetaException = true;
        withStatsRpcConfig(500, 3, () -> {
            Assertions.assertThrows(StarRocksConnectorException.class,
                    () -> client.getPartitionsByNames("db", "tbl", partitions(10)));
            Assertions.assertEquals(Arrays.asList(10), requestSizes(fake));
        });
    }

    // A request for a single partition cannot be split; it is retried once on a new client.
    @Test
    public void testPartitionsByNamesSinglePartitionRetriedOnce() {
        FakePartitionStatsClient fake = new FakePartitionStatsClient();
        fake.failNextRequests = 1;
        HiveMetaClient client = newClient(fake);
        withStatsRpcConfig(500, 3, () -> {
            Assertions.assertEquals(1, client.getPartitionsByNames("db", "tbl", partitions(1)).size());
            Assertions.assertEquals(Arrays.asList(1, 1), requestSizes(fake));
            // The failed client is closed before the retry, not returned to the pool.
            Assertions.assertEquals(1, fake.closeCount);
        });

        // still failing: only one retry
        fake.requests.clear();
        fake.failsOn = parts -> true;
        withStatsRpcConfig(500, 3, () -> {
            Assertions.assertThrows(StarRocksConnectorException.class,
                    () -> client.getPartitionsByNames("db", "tbl", partitions(1)));
            Assertions.assertEquals(Arrays.asList(1, 1), requestSizes(fake));
        });

        // retry disabled: no retry
        fake.requests.clear();
        withStatsRpcConfig(500, 0, () -> {
            Assertions.assertThrows(StarRocksConnectorException.class,
                    () -> client.getPartitionsByNames("db", "tbl", partitions(1)));
            Assertions.assertEquals(Arrays.asList(1), requestSizes(fake));
        });
    }
}
