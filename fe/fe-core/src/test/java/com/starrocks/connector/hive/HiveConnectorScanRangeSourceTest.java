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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.HiveTable;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.connector.GetRemoteFilesParams;
import com.starrocks.connector.RemoteFileDesc;
import com.starrocks.connector.RemoteFileInfo;
import com.starrocks.connector.RemoteFileInfoSource;
import com.starrocks.planner.DescriptorTable;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.VariableMgr;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.MetadataMgr;
import com.starrocks.server.NodeMgr;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.plan.HDFSScanNodePredicates;
import com.starrocks.system.SystemInfoService;
import com.starrocks.thrift.TScanRangeLocations;
import com.starrocks.type.PrimitiveType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

public class HiveConnectorScanRangeSourceTest {

    private MockedStatic<GlobalStateMgr> globalStateMgrMockedStatic;

    @BeforeEach
    public void before() {
        globalStateMgrMockedStatic = Mockito.mockStatic(GlobalStateMgr.class);
    }

    @AfterEach
    public void after() {
        ConnectContext.remove();
        globalStateMgrMockedStatic.close();
    }

    @Test
    public void testInitRemoteFileInfoSourceUsesPartitionKeys() {
        GlobalStateMgr globalStateMgr = Mockito.mock(GlobalStateMgr.class);
        globalStateMgrMockedStatic.when(GlobalStateMgr::getCurrentState).thenReturn(globalStateMgr);
        Mockito.when(globalStateMgr.getVariableMgr()).thenReturn(new VariableMgr());

        MetadataMgr metadataMgr = Mockito.mock(MetadataMgr.class);
        Mockito.when(globalStateMgr.getMetadataMgr()).thenReturn(metadataMgr);

        ConnectContext context = new ConnectContext();
        context.getSessionVariable().setEnableScanDataCache(false);
        ConnectContext.set(context);

        HiveTable table = Mockito.mock(HiveTable.class);
        Mockito.when(table.getPartitionColumnNames()).thenReturn(ImmutableList.of("col1"));
        Mockito.when(table.getCatalogName()).thenReturn("hive_catalog");
        Mockito.when(table.getCatalogDBName()).thenReturn("db1");
        Mockito.when(table.getCatalogTableName()).thenReturn("tbl1");

        PartitionKey partitionKey = new PartitionKey();
        partitionKey.pushColumn(new IntLiteral(1), PrimitiveType.INT);
        Map<Long, PartitionKey> idToPartitionKey = Maps.newHashMap();
        idToPartitionKey.put(100L, partitionKey);

        HDFSScanNodePredicates predicates = new HDFSScanNodePredicates();
        predicates.setIdToPartitionKey(idToPartitionKey);
        predicates.setSelectedPartitionIds(Lists.newArrayList(100L));

        DescriptorTable descriptorTable = new DescriptorTable();
        TestHiveConnectorScanRangeSource scanRangeSource =
                new TestHiveConnectorScanRangeSource(descriptorTable, table, predicates);

        ArgumentCaptor<GetRemoteFilesParams> paramsCaptor = ArgumentCaptor.forClass(GetRemoteFilesParams.class);
        Mockito.when(metadataMgr.getRemoteFilesAsync(Mockito.eq(table), paramsCaptor.capture()))
                .thenReturn(Mockito.mock(RemoteFileInfoSource.class));

        scanRangeSource.invokeInitRemoteFileInfoSource();

        GetRemoteFilesParams capturedParams = paramsCaptor.getValue();
        assertThat(capturedParams.getPartitionNames()).isNull();
        assertThat(capturedParams.getPartitionKeys()).containsExactly(partitionKey);
        assertThat(capturedParams.getPartitionAttachments()).hasSize(1);
        HiveConnectorScanRangeSource.PartitionAttachment attachment =
                (HiveConnectorScanRangeSource.PartitionAttachment) capturedParams.getPartitionAttachments().get(0);
        assertThat(attachment.partitionId).isEqualTo(100L);
    }

    private static final class ListRemoteFileInfoSource implements RemoteFileInfoSource {
        private final List<RemoteFileInfo> infos;
        private int index;

        ListRemoteFileInfoSource(List<RemoteFileInfo> infos) {
            this.infos = infos;
        }

        @Override
        public RemoteFileInfo getOutput() {
            return infos.get(index++);
        }

        @Override
        public boolean hasMoreOutput() {
            return index < infos.size();
        }
    }

    private static RemoteFileInfo remoteFileInfo(String partitionPath, long fileLength, int fileCount) {
        List<RemoteFileDesc> files = new ArrayList<>();
        for (int i = 0; i < fileCount; i++) {
            files.add(new RemoteFileDesc("f" + i, "", fileLength, 0, ImmutableList.of()));
        }
        RemoteFileInfo info = new RemoteFileInfo(RemoteFileInputFormat.PARQUET, files, partitionPath);
        info.setAttachment(new HiveConnectorScanRangeSource.PartitionAttachment());
        return info;
    }

    private static long scannedBytes(List<TScanRangeLocations> ranges) {
        return ranges.stream().mapToLong(r -> r.getScan_range().getHdfs_scan_range().getLength()).sum();
    }

    private HiveConnectorScanRangeSource scanSourceWithFiles(List<RemoteFileInfo> infos, boolean statisticsQuery,
                                                            long bytesCap, long filesCap, long rowsCap) throws Exception {
        GlobalStateMgr globalStateMgr = Mockito.mock(GlobalStateMgr.class);
        globalStateMgrMockedStatic.when(GlobalStateMgr::getCurrentState).thenReturn(globalStateMgr);
        Mockito.when(globalStateMgr.getVariableMgr()).thenReturn(new VariableMgr());
        MetadataMgr metadataMgr = Mockito.mock(MetadataMgr.class);
        Mockito.when(globalStateMgr.getMetadataMgr()).thenReturn(metadataMgr);
        NodeMgr nodeMgr = Mockito.mock(NodeMgr.class);
        Mockito.when(nodeMgr.getClusterInfo()).thenReturn(Mockito.mock(SystemInfoService.class));
        Mockito.when(globalStateMgr.getNodeMgr()).thenReturn(nodeMgr);

        ConnectContext context = new ConnectContext();
        context.getSessionVariable().setEnableScanDataCache(false);
        context.setStatisticsConnection(statisticsQuery);
        context.getSessionVariable().setExternalStatsScanBytesCap(bytesCap);
        context.getSessionVariable().setExternalStatsScanFilesCap(filesCap);
        context.getSessionVariable().setExternalStatsScanRowsCap(rowsCap);
        ConnectContext.set(context);

        HiveTable table = Mockito.mock(HiveTable.class);
        Mockito.when(table.getPartitionColumnNames()).thenReturn(ImmutableList.of("col1"));
        Mockito.when(table.getCatalogName()).thenReturn("hive_catalog");
        Mockito.when(table.getCatalogDBName()).thenReturn("db1");
        Mockito.when(table.getCatalogTableName()).thenReturn("tbl1");
        Mockito.when(table.getFullVisibleSchema()).thenReturn(ImmutableList.of());

        PartitionKey partitionKey = new PartitionKey();
        partitionKey.pushColumn(new IntLiteral(1), PrimitiveType.INT);
        Map<Long, PartitionKey> idToPartitionKey = Maps.newHashMap();
        idToPartitionKey.put(100L, partitionKey);
        HDFSScanNodePredicates predicates = new HDFSScanNodePredicates();
        predicates.setIdToPartitionKey(idToPartitionKey);
        predicates.setSelectedPartitionIds(Lists.newArrayList(100L));

        Mockito.when(metadataMgr.getRemoteFilesAsync(Mockito.eq(table), Mockito.any(GetRemoteFilesParams.class)))
                .thenReturn(new ListRemoteFileInfoSource(infos));
        return new HiveConnectorScanRangeSource(new DescriptorTable(), table, predicates);
    }

    @Test
    public void testStatisticsScanBudgetCapsFiles() throws Exception {
        List<RemoteFileInfo> infos = List.of(remoteFileInfo("/p1", 100, 3), remoteFileInfo("/p2", 100, 2));
        HiveConnectorScanRangeSource source = scanSourceWithFiles(infos, true, -1, 3, -1);
        List<TScanRangeLocations> ranges = source.getAllOutputs();
        assertThat(ranges).hasSize(3);
        assertThat(scannedBytes(ranges)).isEqualTo(300);
        // a plain query keeps every file whatever the session caps say
        source = scanSourceWithFiles(infos, false, -1, 3, -1);
        ranges = source.getAllOutputs();
        assertThat(ranges).hasSize(5);
        assertThat(scannedBytes(ranges)).isEqualTo(500);
        // the bytes cap picks the hash-ordered prefix long enough to reach it
        source = scanSourceWithFiles(infos, true, 150, -1, -1);
        ranges = source.getAllOutputs();
        assertThat(ranges).hasSize(2);
        assertThat(scannedBytes(ranges)).isEqualTo(200);
        // no cap set: every file
        source = scanSourceWithFiles(infos, true, -1, -1, -1);
        assertThat(source.getAllOutputs()).hasSize(5);
    }

    private static class TestHiveConnectorScanRangeSource extends HiveConnectorScanRangeSource {
        public TestHiveConnectorScanRangeSource(DescriptorTable descriptorTable, HiveTable table,
                                               HDFSScanNodePredicates scanNodePredicates) {
            super(descriptorTable, table, scanNodePredicates);
        }

        public void invokeInitRemoteFileInfoSource() {
            super.initRemoteFileInfoSource();
        }
    }

    @Test
    public void testReset() throws Exception {
        HiveTable table = Mockito.mock(HiveTable.class);
        HDFSScanNodePredicates predicates = new HDFSScanNodePredicates();
        DescriptorTable descriptorTable = new DescriptorTable();
        HiveConnectorScanRangeSource source =
                new HiveConnectorScanRangeSource(descriptorTable, table, predicates);

        // simulate partially consumed state
        setField(source, "hasMoreOutput", false);
        setField(source, "backendSplitCount", 5L);

        source.reset();

        assertThat((boolean) getField(source, "hasMoreOutput")).isTrue();
        assertThat((long) getField(source, "backendSplitCount")).isZero();
        assertThat(getField(source, "remoteFileInfoSource")).isNull();
        assertThat(getField(source, "iterator")).isNull();
        assertThat(getField(source, "buffer")).isNull();
    }

    private static void setField(Object target, String fieldName, Object value) throws Exception {
        Field f = HiveConnectorScanRangeSource.class.getDeclaredField(fieldName);
        f.setAccessible(true);
        f.set(target, value);
    }

    private static Object getField(Object target, String fieldName) throws Exception {
        Field f = HiveConnectorScanRangeSource.class.getDeclaredField(fieldName);
        f.setAccessible(true);
        return f.get(target);
    }
}
