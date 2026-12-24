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

package com.starrocks.connector.hive.glue.metastore;

import com.google.common.collect.ImmutableList;
import com.starrocks.connector.exception.StarRocksConnectorException;
import org.apache.hadoop.hive.conf.HiveConf;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import software.amazon.awssdk.services.glue.GlueClient;
import software.amazon.awssdk.services.glue.model.BatchGetPartitionRequest;
import software.amazon.awssdk.services.glue.model.BatchGetPartitionResponse;
import software.amazon.awssdk.services.glue.model.GetColumnStatisticsForPartitionRequest;
import software.amazon.awssdk.services.glue.model.GetColumnStatisticsForPartitionResponse;
import software.amazon.awssdk.services.glue.model.GetColumnStatisticsForTableRequest;
import software.amazon.awssdk.services.glue.model.GetColumnStatisticsForTableResponse;
import software.amazon.awssdk.services.glue.model.Partition;
import software.amazon.awssdk.services.glue.model.PartitionValueList;

import java.util.List;

public class DefaultAWSGlueMetastoreTest {
    private static final String CATALOG_ID = "123456789012";

    private HiveConf confWithCatalogId() {
        HiveConf conf = new HiveConf();
        conf.set("aws.glue.catalog_id", CATALOG_ID);
        return conf;
    }

    @Test
    public void testGetTableColumnStatisticsCarriesCatalogId() {
        GlueClient glueClient = Mockito.mock(GlueClient.class);
        Mockito.when(glueClient.getColumnStatisticsForTable(Mockito.any(GetColumnStatisticsForTableRequest.class)))
                .thenReturn(GetColumnStatisticsForTableResponse.builder().build());

        DefaultAWSGlueMetastore metastore = new DefaultAWSGlueMetastore(confWithCatalogId(), glueClient);
        metastore.getTableColumnStatistics("db", "tbl", ImmutableList.of("c1"));

        ArgumentCaptor<GetColumnStatisticsForTableRequest> captor =
                ArgumentCaptor.forClass(GetColumnStatisticsForTableRequest.class);
        Mockito.verify(glueClient).getColumnStatisticsForTable(captor.capture());
        Assertions.assertEquals(CATALOG_ID, captor.getValue().catalogId());
    }

    @Test
    public void testGetPartitionColumnStatisticsCarriesCatalogId() {
        GlueClient glueClient = Mockito.mock(GlueClient.class);
        Mockito.when(glueClient
                        .getColumnStatisticsForPartition(Mockito.any(GetColumnStatisticsForPartitionRequest.class)))
                .thenReturn(GetColumnStatisticsForPartitionResponse.builder().build());

        DefaultAWSGlueMetastore metastore = new DefaultAWSGlueMetastore(confWithCatalogId(), glueClient);
        metastore.getPartitionColumnStatistics("db", "tbl", ImmutableList.of("p=1"), ImmutableList.of("c1"));

        ArgumentCaptor<GetColumnStatisticsForPartitionRequest> captor =
                ArgumentCaptor.forClass(GetColumnStatisticsForPartitionRequest.class);
        Mockito.verify(glueClient).getColumnStatisticsForPartition(captor.capture());
        Assertions.assertEquals(CATALOG_ID, captor.getValue().catalogId());
    }

    @Test
    public void testCatalogIdIsNullWhenNotConfigured() {
        GlueClient glueClient = Mockito.mock(GlueClient.class);
        Mockito.when(glueClient.getColumnStatisticsForTable(Mockito.any(GetColumnStatisticsForTableRequest.class)))
                .thenReturn(GetColumnStatisticsForTableResponse.builder().build());

        DefaultAWSGlueMetastore metastore = new DefaultAWSGlueMetastore(new HiveConf(), glueClient);
        metastore.getTableColumnStatistics("db", "tbl", ImmutableList.of("c1"));

        ArgumentCaptor<GetColumnStatisticsForTableRequest> captor =
                ArgumentCaptor.forClass(GetColumnStatisticsForTableRequest.class);
        Mockito.verify(glueClient).getColumnStatisticsForTable(captor.capture());
        Assertions.assertNull(captor.getValue().catalogId());
    }

    private static PartitionValueList key(String value) {
        return PartitionValueList.builder().values(value).build();
    }

    private static Partition partition(String value) {
        return Partition.builder().values(value).build();
    }

    @Test
    public void testGetPartitionsByNamesRetriesUnprocessedKeys() {
        GlueClient glueClient = Mockito.mock(GlueClient.class);
        Mockito.when(glueClient.batchGetPartition(Mockito.any(BatchGetPartitionRequest.class)))
                .thenReturn(BatchGetPartitionResponse.builder()
                        .partitions(partition("1"))
                        .unprocessedKeys(key("2"), key("3"))
                        .build())
                .thenReturn(BatchGetPartitionResponse.builder()
                        .partitions(partition("2"))
                        .unprocessedKeys(key("3"))
                        .build())
                .thenReturn(BatchGetPartitionResponse.builder()
                        .partitions(partition("3"))
                        .build());

        DefaultAWSGlueMetastore metastore = new DefaultAWSGlueMetastore(confWithCatalogId(), glueClient);
        List<Partition> partitions = metastore.getPartitionsByNames("db", "tbl",
                ImmutableList.of(key("1"), key("2"), key("3")));

        Assertions.assertEquals(ImmutableList.of(partition("1"), partition("2"), partition("3")), partitions);
        ArgumentCaptor<BatchGetPartitionRequest> captor = ArgumentCaptor.forClass(BatchGetPartitionRequest.class);
        Mockito.verify(glueClient, Mockito.times(3)).batchGetPartition(captor.capture());
        List<BatchGetPartitionRequest> requests = captor.getAllValues();
        Assertions.assertEquals(ImmutableList.of(key("1"), key("2"), key("3")), requests.get(0).partitionsToGet());
        Assertions.assertEquals(ImmutableList.of(key("2"), key("3")), requests.get(1).partitionsToGet());
        Assertions.assertEquals(ImmutableList.of(key("3")), requests.get(2).partitionsToGet());
        requests.forEach(request -> Assertions.assertEquals(CATALOG_ID, request.catalogId()));
    }

    @Test
    public void testGetPartitionsByNamesDoesNotRetryMissingPartitions() {
        // A partition that does not exist is neither returned nor unprocessed: it is not requested again.
        GlueClient glueClient = Mockito.mock(GlueClient.class);
        Mockito.when(glueClient.batchGetPartition(Mockito.any(BatchGetPartitionRequest.class)))
                .thenReturn(BatchGetPartitionResponse.builder().partitions(partition("1")).build());

        DefaultAWSGlueMetastore metastore = new DefaultAWSGlueMetastore(confWithCatalogId(), glueClient);
        List<Partition> partitions = metastore.getPartitionsByNames("db", "tbl",
                ImmutableList.of(key("1"), key("2")));

        Assertions.assertEquals(ImmutableList.of(partition("1")), partitions);
        Mockito.verify(glueClient, Mockito.times(1)).batchGetPartition(Mockito.any(BatchGetPartitionRequest.class));
    }

    @Test
    public void testGetPartitionsByNamesFailsWhenRetryIsInterrupted() {
        // The worker is interrupted before its backoff: the batch must fail, not return a partial result.
        GlueClient glueClient = Mockito.mock(GlueClient.class);
        Mockito.when(glueClient.batchGetPartition(Mockito.any(BatchGetPartitionRequest.class)))
                .thenAnswer(invocation -> {
                    Thread.currentThread().interrupt();
                    return BatchGetPartitionResponse.builder()
                            .partitions(partition("1"))
                            .unprocessedKeys(key("2"))
                            .build();
                });

        DefaultAWSGlueMetastore metastore = new DefaultAWSGlueMetastore(confWithCatalogId(), glueClient);
        Assertions.assertThrows(StarRocksConnectorException.class,
                () -> metastore.getPartitionsByNames("db", "tbl", ImmutableList.of(key("1"), key("2"))));
        Mockito.verify(glueClient, Mockito.times(1)).batchGetPartition(Mockito.any(BatchGetPartitionRequest.class));
    }
}
