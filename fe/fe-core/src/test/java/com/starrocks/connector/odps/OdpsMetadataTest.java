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

import com.aliyun.odps.OdpsException;
import com.aliyun.odps.TableSchema;
import com.aliyun.odps.table.enviroment.RemoteEnvironment;
import com.aliyun.odps.table.read.TableBatchReadSession;
import com.aliyun.odps.table.read.TableReadSessionBuilder;
import com.aliyun.odps.table.read.split.InputSplitAssigner;
import com.aliyun.odps.table.read.split.impl.RowRangeInputSplit;
import com.google.common.collect.ImmutableList;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.OdpsTable;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.catalog.Table;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.DdlException;
import com.starrocks.connector.ConnectorMetadata;
import com.starrocks.connector.ConnectorMetadataRequestContext;
import com.starrocks.connector.GetRemoteFilesParams;
import com.starrocks.connector.PartitionInfo;
import com.starrocks.connector.RemoteFileInfo;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.credential.CloudType;
import com.starrocks.credential.aliyun.AliyunCloudConfiguration;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.VariableMgr;
import com.starrocks.sql.ast.PartitionValue;
import com.starrocks.thrift.TTableDescriptor;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;

import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutionException;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.when;

public class OdpsMetadataTest extends MockedBase {

    @Mock
    protected static OdpsMetadata odpsMetadata;

    @BeforeAll
    public static void setUp() throws IOException, ExecutionException, OdpsException {
        initMock();
        odpsMetadata = new OdpsMetadata(odps, "odps", aliyunCloudCredential, odpsProperties);
    }

    @Test
    public void testInitMeta() {
        Map<String, String> properties = new HashMap<>();
        properties.put(OdpsProperties.ACCESS_ID, "ak");
        properties.put(OdpsProperties.ACCESS_KEY, "sk");
        properties.put(OdpsProperties.ENDPOINT, "http://127.0.0.1");
        properties.put(OdpsProperties.PROJECT, "project");
        properties.put(OdpsProperties.TUNNEL_QUOTA, "pay-as-you-go");
        properties.put(OdpsProperties.ENABLE_PARTITION_CACHE, "false");
        properties.put(OdpsProperties.ENABLE_TABLE_CACHE, "false");
        properties.put(OdpsProperties.ENABLE_TABLE_NAME_CACHE, "true");
        OdpsMetadata metadata = new OdpsMetadata(odps, "odps", aliyunCloudCredential, new OdpsProperties(properties));
        Assertions.assertNotNull(metadata);
    }

    @Test
    public void testGetMetadata() {
        OdpsConnector connector = new OdpsConnector(context);
        Assertions.assertNotNull(connector);
        ConnectorMetadata metadata = connector.getMetadata();
        Assertions.assertNotNull(metadata);
    }

    @Test
    public void testListDbNames() {
        List<String> expectedDbNames = Collections.singletonList("project");
        List<String> dbNames = odpsMetadata.listDbNames(new ConnectContext());
        Assertions.assertEquals(dbNames, expectedDbNames);
    }

    @Test
    public void testGetDb() {
        Database database = odpsMetadata.getDb(new ConnectContext(), "project");
        Assertions.assertNotNull(database);
        Assertions.assertEquals(database.getFullName(), "project");
    }

    @Test
    public void testListTableNames() {
        List<String> project = odpsMetadata.listTableNames(new ConnectContext(), "project");
        Assertions.assertEquals(Collections.singletonList("tableName"), project);
    }

    @Test
    public void testGetTable() throws ExecutionException {
        OdpsTable table = (OdpsTable) odpsMetadata.getTable(new ConnectContext(), "project", "tableName");
        Assertions.assertTrue(table.isOdpsTable());
        Assertions.assertEquals("tableName", table.getName());
        Assertions.assertEquals("project", table.getCatalogDBName());
        Assertions.assertFalse(table.isUnPartitioned());
        Assertions.assertEquals("c1", table.getColumn("c1").getName());
    }

    @Test
    public void testListPartitionNames() {
        List<String> partitionNames =
                odpsMetadata.listPartitionNames("project", "tableName", ConnectorMetadataRequestContext.DEFAULT);
        Assertions.assertEquals(Collections.singletonList("p1=a/p2=b"), partitionNames);
    }

    @Test
    public void testListPartitionNamesByValue() {
        List<String> partitions = odpsMetadata.listPartitionNamesByValue("project", "tableName",
                ImmutableList.of(Optional.of("a"), Optional.empty()));
        Assertions.assertEquals(Collections.singletonList("p1=a/p2=b"), partitions);

        partitions = odpsMetadata.listPartitionNamesByValue("project", "tableName",
                ImmutableList.of(Optional.empty(), Optional.of("b")));
        Assertions.assertEquals(Collections.singletonList("p1=a/p2=b"), partitions);
    }

    @Test
    public void testGetPartitions() {
        Table table = odpsMetadata.getTable(new ConnectContext(), "db", "tbl");
        List<String> partitionNames = odpsMetadata.listPartitionNames("db", "tbl", ConnectorMetadataRequestContext.DEFAULT);
        List<PartitionInfo> partitions = odpsMetadata.getPartitions(table, partitionNames);
        Assertions.assertEquals(1, partitions.size());
        PartitionInfo partitionInfo = partitions.get(0);
        Assertions.assertTrue(partitionInfo.getModifiedTime() > 0);
    }

    @Test
    public void testRefreshTable() {
        Table odpsTable = odpsMetadata.getTable(new ConnectContext(), "project", "tableName");
        // mock schema change
        when(table.getSchema()).thenReturn(new TableSchema());

        Table cacheTable = odpsMetadata.getTable(new ConnectContext(), "project", "tableName");
        Assertions.assertTrue(cacheTable.getColumns().size() > 0);

        odpsMetadata.refreshTable("project", odpsTable, null, false);
        Table refreshTable = odpsMetadata.getTable(new ConnectContext(), "project", "tableName");
        Assertions.assertTrue(refreshTable.getColumns().size() == 0);
    }

    @Test
    public void testGetRemoteFiles() throws AnalysisException, IOException {
        Table odpsTable = odpsMetadata.getTable(new ConnectContext(), "project", "tableName");
        PartitionKey partitionKey =
                PartitionKey.createPartitionKey(ImmutableList.of(new PartitionValue("a"), new PartitionValue("b")),
                        odpsTable.getPartitionColumns());
        GetRemoteFilesParams params = GetRemoteFilesParams.newBuilder().setFieldNames(odpsTable.getPartitionColumnNames())
                .setPartitionKeys(ImmutableList.of(partitionKey)).build();
        try (var discovery = mockConstruction(RemoteEnvironment.class, (env, construction) ->
                when(env.getTunnelEndpoint("project")).thenReturn("https://tunnel.example.com"))) {
            TableReadSessionBuilder builder = scanBuilder(tableBatchReadSession);
            List<RemoteFileInfo> remoteFileInfos = odpsMetadata.getRemoteFiles(odpsTable, params, builder);
            Assertions.assertEquals(1, remoteFileInfos.size());
            Assertions.assertTrue(builder.isEnableExtendedArrowIPC());
            Assertions.assertEquals(1, discovery.constructed().size());
        }
    }

    @Test
    public void testGetCloudConfiguration() {
        AliyunCloudConfiguration cloudConfiguration = (AliyunCloudConfiguration) odpsMetadata.getCloudConfiguration();
        Assertions.assertEquals(CloudType.ALIYUN, cloudConfiguration.getCloudType());
        Assertions.assertEquals("ak", cloudConfiguration.getAliyunCloudCredential().getAccessKey());
        Assertions.assertEquals("sk", cloudConfiguration.getAliyunCloudCredential().getSecretKey());
        Assertions.assertEquals("http://127.0.0.1", cloudConfiguration.getAliyunCloudCredential().getEndpoint());
    }

    @Test
    public void testOdpsTableToThrift() {
        OdpsTable odpsTable = new OdpsTable("catalog", table);
        TTableDescriptor thrift = odpsTable.toThrift(null);
        Assertions.assertNotNull(thrift);
    }

    // Exercise the SDK builder, stopping at the network boundary.
    private TableReadSessionBuilder scanBuilder(TableBatchReadSession session) {
        return new TableReadSessionBuilder() {
            @Override
            public TableBatchReadSession buildBatchReadSession() {
                return session;
            }
        };
    }

    private OdpsSplitsInfo plan(OdpsMetadata metadata, TableReadSessionBuilder builder, long limit) {
        GetRemoteFilesParams params = GetRemoteFilesParams.newBuilder().setFieldNames(List.of("c1")).setLimit(limit).build();
        RemoteFileInfo file = metadata.getRemoteFiles(new OdpsTable("catalog", table), params, builder).get(0);
        return ((OdpsRemoteFileDesc) file.getFiles().get(0)).getOdpsSplitsInfo();
    }

    @Test
    public void testConfiguredTunnelEndpointAndReaderSelection() {
        Map<String, String> properties = new HashMap<>(context.getProperties());
        properties.put(OdpsProperties.TUNNEL_ENDPOINT, "https://tunnel.example.com");
        OdpsMetadata metadata = new OdpsMetadata(odps, "odps", aliyunCloudCredential, new OdpsProperties(properties));
        ConnectContext ctx = new ConnectContext();
        try (var ignored = ctx.bindScope(); var discovery = mockConstruction(RemoteEnvironment.class)) {
            Assertions.assertFalse(ctx.getSessionVariable().isEnableOdpsJniReader());
            TableReadSessionBuilder builder = scanBuilder(tableBatchReadSession);
            for (boolean useJni : new boolean[] {false, true, false}) {
                ctx.getSessionVariable().setEnableOdpsJniReader(useJni);
                OdpsSplitsInfo info = plan(metadata, builder, -1);
                Assertions.assertEquals(useJni, info.useJniReader());
                Assertions.assertEquals(!useJni, builder.isEnableExtendedArrowIPC());
                Assertions.assertEquals("https://tunnel.example.com", info.getProperties().get("tunnel_endpoint"));
                Assertions.assertEquals("pay-as-you-go", info.getProperties().get("quota_name"));
                Assertions.assertEquals(!useJni, info.getProperties().containsKey("table_data_resource"));
            }
            Assertions.assertTrue(discovery.constructed().isEmpty());
        }
    }

    @Test
    public void testDictionaryNegotiationDoesNotChangeReader() throws DdlException {
        ConnectContext ctx = new ConnectContext();
        VariableMgr variables = new VariableMgr();
        try (var ignored = ctx.bindScope();
                var discovery = mockConstruction(RemoteEnvironment.class, (env, construction) ->
                        when(env.getTunnelEndpoint("project")).thenReturn("https://tunnel.example.com"))) {
            Assertions.assertTrue(ctx.getSessionVariable().isEnableOdpsDictEncoding());
            TableReadSessionBuilder builder = scanBuilder(tableBatchReadSession);
            for (boolean useJni : new boolean[] {false, true}) {
                ctx.getSessionVariable().setEnableOdpsJniReader(useJni);
                for (boolean enabled : new boolean[] {false, true}) {
                    variables.applySessionVariable(Map.of("enable_odps_dict_encoding", Boolean.toString(enabled)),
                            ctx.getSessionVariable());
                    OdpsSplitsInfo info = plan(odpsMetadata, builder, -1);
                    Assertions.assertEquals(useJni, info.useJniReader());
                    Assertions.assertEquals(!useJni && enabled, builder.isEnableExtendedArrowIPC());
                }
            }
        }
    }

    @Test
    public void testDiscoveredTunnelEndpointIsScopedToNativeScan() {
        ConnectContext ctx = new ConnectContext();
        String endpoint = "https://discovered.example.com";
        try (var ignored = ctx.bindScope();
                var discovery = mockConstruction(RemoteEnvironment.class, (env, construction) ->
                        when(env.getTunnelEndpoint("project")).thenReturn(endpoint))) {
            TableReadSessionBuilder builder = scanBuilder(tableBatchReadSession);
            OdpsSplitsInfo info = plan(odpsMetadata, builder, -1);
            Assertions.assertEquals(2, info.getSplits().size());
            Assertions.assertEquals(endpoint, builder.getSettings().getTunnelEndpoint().orElseThrow());
            Assertions.assertEquals("pay-as-you-go", builder.getSettings().getQuotaName().orElseThrow());
            Assertions.assertEquals(endpoint, info.getProperties().get("tunnel_endpoint"));
            Assertions.assertTrue(info.getProperties().get("table_data_resource").startsWith("/api/storage/v1/"));

            ctx.getSessionVariable().setEnableOdpsJniReader(true);
            OdpsSplitsInfo jni = plan(odpsMetadata, builder, -1);
            Assertions.assertTrue(jni.useJniReader());
            Assertions.assertFalse(builder.isEnableExtendedArrowIPC());
            Assertions.assertTrue(builder.getSettings().getTunnelEndpoint().isEmpty());
            Assertions.assertEquals("", jni.getProperties().get("tunnel_endpoint"));
            Assertions.assertEquals(1, discovery.constructed().size());
        }
    }

    @Test
    public void testEmptyTunnelEndpointFailsPlanning() {
        ConnectContext ctx = new ConnectContext();
        try (var ignored = ctx.bindScope(); var discovery = mockConstruction(RemoteEnvironment.class)) {
            StarRocksConnectorException error = Assertions.assertThrows(StarRocksConnectorException.class,
                    () -> plan(odpsMetadata, scanBuilder(tableBatchReadSession), -1));
            Assertions.assertTrue(error.getMessage().contains("empty endpoint"));
        }
    }

    @Test
    public void testInvalidSplitOptionsFailBeforeEndpointDiscovery() {
        ConnectContext ctx = new ConnectContext();
        try (var ignored = ctx.bindScope(); var discovery = mockConstruction(RemoteEnvironment.class)) {
            for (String policy : List.of("unknown", OdpsProperties.ROW_OFFSET)) {
                Map<String, String> properties = new HashMap<>(context.getProperties());
                properties.put(OdpsProperties.SPLIT_POLICY, policy);
                properties.put(OdpsProperties.SPLIT_ROW_COUNT, "0");
                OdpsMetadata metadata = new OdpsMetadata(odps, "odps", aliyunCloudCredential, new OdpsProperties(properties));
                StarRocksConnectorException error = Assertions.assertThrows(StarRocksConnectorException.class,
                        () -> plan(metadata, scanBuilder(tableBatchReadSession), -1));
                Assertions.assertTrue(error.getMessage().contains(
                        policy.equals("unknown") ? "unsupported split policy" : "must be positive"));
            }
            Assertions.assertTrue(discovery.constructed().isEmpty());
        }
    }

    @Test
    public void testRowRangesIncludeOnlyNonemptySplits() throws IOException {
        Map<String, String> properties = new HashMap<>(context.getProperties());
        properties.put(OdpsProperties.TUNNEL_ENDPOINT, "https://tunnel.example.com");
        properties.put(OdpsProperties.SPLIT_POLICY, OdpsProperties.ROW_OFFSET);
        properties.put(OdpsProperties.SPLIT_ROW_COUNT, "4");
        OdpsMetadata metadata = new OdpsMetadata(odps, "odps", aliyunCloudCredential, new OdpsProperties(properties));
        InputSplitAssigner assigner = mock(InputSplitAssigner.class);
        when(assigner.getTotalRowCount()).thenReturn(6L);
        when(assigner.getSplitByRowOffset(0, 4)).thenReturn(new RowRangeInputSplit("id", 0, 4));
        when(assigner.getSplitByRowOffset(4, 2)).thenReturn(new RowRangeInputSplit("id", 4, 2));
        ConnectContext ctx = new ConnectContext();
        try (var ignored = ctx.bindScope()) {
            TableBatchReadSession session = mock(TableBatchReadSession.class);
            when(session.getInputSplitAssigner()).thenReturn(assigner);
            TableReadSessionBuilder builder = scanBuilder(session);
            for (boolean useJni : new boolean[] {false, true}) {
                ctx.getSessionVariable().setEnableOdpsJniReader(useJni);
                Assertions.assertTrue(plan(metadata, builder, 0).isEmpty());
                OdpsSplitsInfo info = plan(metadata, builder, 6);
                Assertions.assertEquals(useJni, info.useJniReader());
                Assertions.assertEquals(!useJni, builder.isEnableExtendedArrowIPC());
                Assertions.assertEquals(2, info.getSplits().size());
                Assertions.assertFalse(info.getSplits().contains(null));
            }
        }
    }
}
