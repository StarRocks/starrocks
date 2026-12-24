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

package com.starrocks.planner;

import com.starrocks.catalog.PaimonTable;
import com.starrocks.catalog.Table;
import com.starrocks.common.VectorIndexParams;
import com.starrocks.connector.CatalogConnector;
import com.starrocks.connector.metadata.MetadataTableFactoryProvider;
import com.starrocks.connector.metadata.MetadataTableType;
import com.starrocks.connector.metadata.iceberg.IcebergMetadataTableFactory;
import com.starrocks.connector.paimon.PaimonGlobalIndexMetadataTable;
import com.starrocks.connector.paimon.PaimonGlobalIndexPlanner;
import com.starrocks.connector.paimon.PaimonGlobalIndexRequest;
import com.starrocks.connector.paimon.PaimonMetadataTableFactory;
import com.starrocks.credential.CloudConfiguration;
import com.starrocks.datacache.DataCacheOptions;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.StmtExecutor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.MetadataMgr;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.operator.logical.LogicalMetadataScanOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalMetadataScanOperator;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.rule.tree.DataCachePopulateRewriteRule;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.thrift.THdfsFileFormat;
import com.starrocks.thrift.TPaimonGlobalIndexFile;
import com.starrocks.thrift.TPlanNode;
import com.starrocks.thrift.TPlanNodeType;
import com.starrocks.thrift.TTableDescriptor;
import com.starrocks.type.IntegerType;
import mockit.Expectations;
import mockit.Mocked;
import mockit.Verifications;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class PaimonGlobalIndexScanNodeTest {
    private static PaimonTable origin() {
        PaimonTable origin = mock(PaimonTable.class);
        when(origin.getCatalogName()).thenReturn("paimon");
        when(origin.getCatalogDBName()).thenReturn("db");
        when(origin.getCatalogTableName()).thenReturn("orders");
        var nativeTable = mock(org.apache.paimon.table.FileStoreTable.class);
        when(nativeTable.location()).thenReturn(new org.apache.paimon.fs.Path("file:/orders"));
        when(nativeTable.options()).thenReturn(Map.of());
        var schema = mock(org.apache.paimon.schema.TableSchema.class);
        when(schema.id()).thenReturn(1L);
        when(schema.timeMillis()).thenReturn(1000L);
        when(nativeTable.schema()).thenReturn(schema);
        when(origin.getNativeTable()).thenReturn(nativeTable);
        when(origin.toThrift(anyList())).thenAnswer(call -> new TTableDescriptor());
        return origin;
    }

    private static PaimonGlobalIndexRequest request() {
        return PaimonGlobalIndexRequest.builder()
                .withScalarPredicate(new BinaryPredicateOperator(BinaryType.EQ,
                        new ColumnRefOperator(1, IntegerType.INT, "k", true),
                        ConstantOperator.createInt(10)), Map.of(1, DataTypes.FIELD(7, "k", DataTypes.INT())))
                .build();
    }

    @Test
    void testMetadataFactoryRoutingAndInternalOnlyAccess(@Mocked GlobalStateMgr state, @Mocked MetadataMgr manager) {
        assertSame(PaimonMetadataTableFactory.INSTANCE, MetadataTableFactoryProvider.getFactory("paimon"));
        assertSame(PaimonMetadataTableFactory.INSTANCE,
                MetadataTableFactoryProvider.getFactory("unified", MetadataTableType.PAIMON_GLOBAL_INDEX));
        assertSame(IcebergMetadataTableFactory.INSTANCE, MetadataTableFactoryProvider.getFactory("unified"));
        ConnectContext context = new ConnectContext();
        var factory = PaimonMetadataTableFactory.INSTANCE;
        assertThrows(IllegalArgumentException.class,
                () -> factory.createTable(context, "paimon", "db", "orders", MetadataTableType.PAIMON_GLOBAL_INDEX));
        assertThrows(IllegalArgumentException.class,
                () -> factory.createTable(null, "paimon", "db", "orders", MetadataTableType.PAIMON_GLOBAL_INDEX));
        context.setMetadataContext(true);
        var origin = origin();
        new Expectations() {{
                GlobalStateMgr.getCurrentState().getMetadataMgr();
                result = manager;
                manager.getTable(context, "paimon", "db", "orders");
                result = origin;
                manager.getTable(context, "paimon", "db", "other");
                result = mock(Table.class);
            }};
        var metadata = (PaimonGlobalIndexMetadataTable) factory.createTable(
                context, "paimon", "db", "orders", MetadataTableType.PAIMON_GLOBAL_INDEX);
        assertSame(origin, metadata.getOrigin());
        assertTrue(metadata.isInternalOnly());
        assertTrue(metadata.supportBuildPlan());
        assertEquals(IntegerType.BIGINT, metadata.getColumn("shard_id").getType());
        assertNotNull(metadata.getColumn("index_result"));
        TTableDescriptor descriptor = metadata.toThrift(List.of());
        assertEquals(metadata.getId(), descriptor.getId());
        assertEquals("orders$paimon_global_index", descriptor.getTableName());
        assertEquals(2, descriptor.getNumCols());
        assertThrows(IllegalArgumentException.class,
                () -> factory.createTable(context, "paimon", "db", "other", MetadataTableType.PAIMON_GLOBAL_INDEX));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testScanRangesCarryRowIdsAndPhysicalFileBytes(boolean ann, @Mocked GlobalStateMgr state,
            @Mocked CatalogConnector connector) throws Exception {
        String token = "index-job";
        var binding = ann
                ? PaimonGlobalIndexRequest.builder()
                        .withVector(7, "vec", VectorIndexParams.MetricsType.L2_DISTANCE, List.of(1.0f, 2.0f), 10)
                        .build()
                : request();
        TPaimonGlobalIndexFile file = new TPaimonGlobalIndexFile();
        file.setField_id(7);
        file.setPath("file:/orders/index/index-7");
        file.setFile_size(2048);
        file.setRow_range_from(100);
        file.setRow_range_to(199);
        file.setMetadata(new byte[9]);
        var shard = new PaimonGlobalIndexPlanner.Shard(0, 100, 199, 2048, List.of(file));
        var metadata = new PaimonGlobalIndexPlanner.Metadata(
                new PaimonGlobalIndexPlanner.TableBinding("file:/orders", 42, 1, 1000), binding, List.of(shard));
        new Expectations() {{
                GlobalStateMgr.getCurrentState().getConnectorMgr().getConnector("paimon");
                result = connector;
                connector.getMetadata().getCloudConfiguration();
                result = new CloudConfiguration();
            }};
        TupleDescriptor descriptor = new TupleDescriptor(new TupleId(3));
        descriptor.setTable(new PaimonGlobalIndexMetadataTable(origin()));
        var scan = new PaimonGlobalIndexScanNode(new PlanNodeId(0), descriptor);
        scan.preProcessMetadataPredicate(token);
        ConnectContext context = new ConnectContext();
        context.setMetadataContext(true);
        try (var scope = context.bindScope(); var ignored = context.bindMetadataRequest(token, metadata)) {
            scan.setupScanRangeLocations();
            scan.setupScanRangeLocations();
        }
        ConnectContext wrongContext = new ConnectContext();
        try (var scope = wrongContext.bindScope()) {
            assertThrows(IllegalArgumentException.class, scan::setupScanRangeLocations);
        }
        try (var scope = context.bindScope(); var ignored = context.bindMetadataRequest("wrong-token", metadata)) {
            assertThrows(IllegalArgumentException.class, scan::setupScanRangeLocations);
        }
        try (var scope = context.bindScope(); var ignored = context.bindMetadataRequest(token, binding)) {
            assertThrows(IllegalArgumentException.class, scan::setupScanRangeLocations);
        }
        var nativeTable = (org.apache.paimon.table.FileStoreTable)
                ((PaimonGlobalIndexMetadataTable) descriptor.getTable()).getOrigin().getNativeTable();
        var schema = nativeTable.schema();
        try (var scope = context.bindScope(); var ignored = context.bindMetadataRequest(token, metadata)) {
            when(schema.timeMillis()).thenReturn(1001L);
            assertThrows(IllegalArgumentException.class, scan::setupScanRangeLocations);
            when(schema.timeMillis()).thenReturn(1000L);
            when(nativeTable.location()).thenReturn(new org.apache.paimon.fs.Path("file:/other"));
            assertThrows(IllegalArgumentException.class, scan::setupScanRangeLocations);
            when(nativeTable.location()).thenReturn(new org.apache.paimon.fs.Path("file:/orders"));
            when(nativeTable.options()).thenReturn(Map.of("branch", "other"));
            assertThrows(IllegalArgumentException.class, scan::setupScanRangeLocations);
            when(nativeTable.options()).thenReturn(Map.of());
        }
        var locations = scan.getScanRangeLocations(0);
        assertEquals(1, locations.size());
        var range = locations.get(0).getScan_range().getHdfs_scan_range();
        assertEquals(2048, range.getLength());
        assertEquals(2048, range.getFile_length());
        assertEquals(0, range.getOffset());
        assertEquals(THdfsFileFormat.UNKNOWN, range.getFile_format());
        assertEquals(ann ? "file:/orders/index/index-7" : "file:/orders/#global-index-range/100-199",
                range.getFull_path());
        var task = range.getPaimon_global_index_scan_range();
        assertEquals(0, task.getShard_id());
        assertEquals(100, task.getRange_from());
        assertEquals(199, task.getRange_to());
        assertEquals(List.of(file), task.getIndex_files());
        assertNotNull(scan.getScanNodePredicates());

        TPlanNode unsetCache = new TPlanNode();
        scan.toThrift(unsetCache);
        assertEquals(TPlanNodeType.HDFS_SCAN_NODE, unsetCache.getNode_type());
        assertEquals(3, unsetCache.getHdfs_scan_node().getTuple_id());
        assertEquals("PAIMON_GLOBAL_INDEX", unsetCache.getHdfs_scan_node().getMetadata_table_type());
        assertEquals(binding.toBeThrift(), unsetCache.getHdfs_scan_node().getPaimon_global_index_request());
        assertTrue(unsetCache.getHdfs_scan_node().isSetCloud_configuration());
        assertFalse(unsetCache.getHdfs_scan_node().isSetDatacache_options());

        scan.setDataCacheOptions(DataCacheOptions.DataCacheOptionsBuilder.builder().setEnablePopulate(true).build());
        TPlanNode populate = new TPlanNode();
        scan.toThrift(populate);
        assertTrue(populate.getHdfs_scan_node().isSetDatacache_options());
        assertTrue(populate.getHdfs_scan_node().getDatacache_options().isEnable_populate_datacache());

        scan.setDataCacheOptions(DataCacheOptions.DataCacheOptionsBuilder.builder().setEnablePopulate(false).build());
        TPlanNode noPopulate = new TPlanNode();
        scan.toThrift(noPopulate);
        assertTrue(noPopulate.getHdfs_scan_node().isSetDatacache_options());
        assertFalse(noPopulate.getHdfs_scan_node().getDatacache_options().isEnable_populate_datacache());
    }

    @Test
    void testDataCachePopulateRewriteRuleForMetadataScan() {
        var metadataTable = new PaimonGlobalIndexMetadataTable(origin());
        ConnectContext context = new ConnectContext();
        SessionVariable variables = new SessionVariable();
        context.setSessionVariable(variables);
        var query = SqlParser.parseOneWithStarRocksDialect("SELECT 1", variables);

        // AUTO with QueryStatement executor enables populate.
        context.setExecutor(StmtExecutor.newInternalExecutor(context, query));
        variables.setEnableScanDataCache(true);
        variables.setEnablePopulateDataCache(true);
        variables.setDataCachePopulateMode("auto");
        PhysicalMetadataScanOperator autoScan = new PhysicalMetadataScanOperator(
                new LogicalMetadataScanOperator(metadataTable, Map.of(), Map.of(), -1, null));
        new DataCachePopulateRewriteRule(context).rewrite(OptExpression.create(autoScan), null);
        assertNotNull(autoScan.getDataCacheOptions());
        assertTrue(autoScan.getDataCacheOptions().isEnablePopulate());

        // NEVER disables populate while still emitting DataCacheOptions.
        variables.setDataCachePopulateMode("never");
        PhysicalMetadataScanOperator neverScan = new PhysicalMetadataScanOperator(
                new LogicalMetadataScanOperator(metadataTable, Map.of(), Map.of(), -1, null));
        new DataCachePopulateRewriteRule(context).rewrite(OptExpression.create(neverScan), null);
        assertNotNull(neverScan.getDataCacheOptions());
        assertFalse(neverScan.getDataCacheOptions().isEnablePopulate());

        // AUTO without executor downgrades to NEVER.
        context.setExecutor(null);
        variables.setDataCachePopulateMode("auto");
        PhysicalMetadataScanOperator noExecutorScan = new PhysicalMetadataScanOperator(
                new LogicalMetadataScanOperator(metadataTable, Map.of(), Map.of(), -1, null));
        new DataCachePopulateRewriteRule(context).rewrite(OptExpression.create(noExecutorScan), null);
        assertNotNull(noExecutorScan.getDataCacheOptions());
        assertFalse(noExecutorScan.getDataCacheOptions().isEnablePopulate());

        // Disabling scan data cache leaves DataCacheOptions unset.
        variables.setEnableScanDataCache(false);
        PhysicalMetadataScanOperator disabledScan = new PhysicalMetadataScanOperator(
                new LogicalMetadataScanOperator(metadataTable, Map.of(), Map.of(), -1, null));
        new DataCachePopulateRewriteRule(context).rewrite(OptExpression.create(disabledScan), null);
        assertNull(disabledScan.getDataCacheOptions());
    }

    @Test
    void testUnboundTokenDoesNotDiscoverMetadata(@Mocked GlobalStateMgr state, @Mocked CatalogConnector connector) {
        new Expectations() {{
                GlobalStateMgr.getCurrentState().getConnectorMgr().getConnector("paimon");
                result = connector;
            }};
        TupleDescriptor descriptor = new TupleDescriptor(new TupleId(0));
        descriptor.setTable(new PaimonGlobalIndexMetadataTable(origin()));
        var scan = new PaimonGlobalIndexScanNode(new PlanNodeId(0), descriptor);
        scan.preProcessMetadataPredicate("unbound");
        ConnectContext context = new ConnectContext();
        context.setMetadataContext(true);
        try (var scope = context.bindScope()) {
            assertThrows(IllegalArgumentException.class, scan::setupScanRangeLocations);
        }
        new Verifications() {{
                state.getMetadataMgr();
                times = 0;
            }};
    }

    @Test
    void testPlanOwnsFileDescriptorsAndRequiresDenseShardIds() {
        var binding = new PaimonGlobalIndexPlanner.TableBinding("file:/orders", 42, 1, 1000);
        var file = new TPaimonGlobalIndexFile().setPath("index").setMetadata(new byte[] {1});
        var shard = new PaimonGlobalIndexPlanner.Shard(0, 0, 99, 1024, List.of(file));
        var request = request();
        assertThrows(IllegalArgumentException.class,
                () -> new PaimonGlobalIndexPlanner.Metadata(binding, request, List.of()));
        assertThrows(IllegalArgumentException.class,
                () -> new PaimonGlobalIndexPlanner.Metadata(binding, request, List.of(shard, shard)));
        file.setPath("mutated");
        file.getMetadata()[0] = 2;
        var output = shard.files().get(0);
        assertEquals("index", output.getPath());
        assertEquals(1, output.getMetadata()[0]);
        output.setPath("changed");
        output.getMetadata()[0] = 3;
        assertEquals("index", shard.files().get(0).getPath());
        assertEquals(1, shard.files().get(0).getMetadata()[0]);
    }

    @Test
    void testShardLookupSurvivesInPlaceShuffleOfReturnedLocations(@Mocked GlobalStateMgr state,
            @Mocked CatalogConnector connector) throws Exception {
        String token = "ann-shuffle";
        var binding = PaimonGlobalIndexRequest.builder()
                .withVector(7, "vec", VectorIndexParams.MetricsType.L2_DISTANCE, List.of(1.0f, 2.0f), 10)
                .build();
        TPaimonGlobalIndexFile file0 = new TPaimonGlobalIndexFile()
                .setField_id(7).setPath("file:/orders/index/index-0").setFile_size(1024)
                .setRow_range_from(0).setRow_range_to(99).setMetadata(new byte[9]);
        TPaimonGlobalIndexFile file1 = new TPaimonGlobalIndexFile()
                .setField_id(7).setPath("file:/orders/index/index-1").setFile_size(1024)
                .setRow_range_from(100).setRow_range_to(199).setMetadata(new byte[9]);
        var shard0 = new PaimonGlobalIndexPlanner.Shard(0, 0, 99, 1024, List.of(file0));
        var shard1 = new PaimonGlobalIndexPlanner.Shard(1, 100, 199, 1024, List.of(file1));
        var metadata = new PaimonGlobalIndexPlanner.Metadata(
                new PaimonGlobalIndexPlanner.TableBinding("file:/orders", 42, 1, 1000), binding, List.of(shard0, shard1));
        new Expectations() {{
                GlobalStateMgr.getCurrentState().getConnectorMgr().getConnector("paimon");
                result = connector;
                connector.getMetadata().getCloudConfiguration();
                result = new CloudConfiguration();
            }};
        TupleDescriptor descriptor = new TupleDescriptor(new TupleId(3));
        descriptor.setTable(new PaimonGlobalIndexMetadataTable(origin()));
        var scan = new PaimonGlobalIndexScanNode(new PlanNodeId(0), descriptor);
        scan.preProcessMetadataPredicate(token);
        ConnectContext context = new ConnectContext();
        context.setMetadataContext(true);
        try (var scope = context.bindScope(); var ignored = context.bindMetadataRequest(token, metadata)) {
            file0.setPath("modified-input");
            scan.setupScanRangeLocations();
            var scheduledFile = scan.getScanRangeLocations(0).get(0).getScan_range().getHdfs_scan_range()
                    .getPaimon_global_index_scan_range().getIndex_files().get(0);
            assertEquals("file:/orders/index/index-0", scheduledFile.getPath());
            scheduledFile.setPath("modified-by-scheduler");
            scheduledFile.getMetadata()[0] = 1;
            scan.setupScanRangeLocations();
            var rebuilt = scan.getScanRangeLocations(0).get(0).getScan_range().getHdfs_scan_range()
                    .getPaimon_global_index_scan_range().getIndex_files().get(0);
            assertEquals("file:/orders/index/index-0", rebuilt.getPath());
            assertEquals(0, rebuilt.getMetadata()[0]);
        }

        // Simulate HDFSBackendSelector shuffling the returned list in place.
        var scheduled = scan.getScanRangeLocations(0);
        assertEquals(2, scheduled.size());
        Collections.reverse(scheduled);
        assertEquals(1, scheduled.get(0).getScan_range().getHdfs_scan_range()
                .getPaimon_global_index_scan_range().getShard_id());

        assertEquals(2, metadata.shards().size());
        assertEquals(0L, metadata.shards().get(0).from());
        assertEquals(100L, metadata.shards().get(1).from());
        assertEquals(0, scan.getScanRangeLocations(0).get(0).getScan_range().getHdfs_scan_range()
                .getPaimon_global_index_scan_range().getShard_id());
    }

    @Test
    void testAnnWithoutFilePathFallsBackToSyntheticRangePath(@Mocked GlobalStateMgr state,
            @Mocked CatalogConnector connector) throws Exception {
        String token = "ann-fallback-path";
        var binding = PaimonGlobalIndexRequest.builder()
                .withVector(7, "vec", VectorIndexParams.MetricsType.L2_DISTANCE, List.of(1.0f, 2.0f), 10)
                .build();
        var shardEmpty = new PaimonGlobalIndexPlanner.Shard(0, 0, 99, 1024, List.of());
        var shardUnsetPath = new PaimonGlobalIndexPlanner.Shard(1, 100, 199, 1024,
                List.of(new TPaimonGlobalIndexFile().setField_id(7)));
        var shardBlankPath = new PaimonGlobalIndexPlanner.Shard(2, 200, 299, 1024,
                List.of(new TPaimonGlobalIndexFile().setField_id(7).setPath("")));
        var metadata = new PaimonGlobalIndexPlanner.Metadata(
                new PaimonGlobalIndexPlanner.TableBinding("file:/orders", 42, 1, 1000),
                binding, List.of(shardEmpty, shardUnsetPath, shardBlankPath));
        new Expectations() {{
                GlobalStateMgr.getCurrentState().getConnectorMgr().getConnector("paimon");
                result = connector;
                connector.getMetadata().getCloudConfiguration();
                result = new CloudConfiguration();
            }};
        TupleDescriptor descriptor = new TupleDescriptor(new TupleId(3));
        descriptor.setTable(new PaimonGlobalIndexMetadataTable(origin()));
        var scan = new PaimonGlobalIndexScanNode(new PlanNodeId(0), descriptor);
        scan.preProcessMetadataPredicate(token);
        ConnectContext context = new ConnectContext();
        context.setMetadataContext(true);
        try (var scope = context.bindScope(); var ignored = context.bindMetadataRequest(token, metadata)) {
            scan.setupScanRangeLocations();
        }
        var locations = scan.getScanRangeLocations(0);
        assertEquals(3, locations.size());
        assertEquals("file:/orders/#global-index-range/0-99",
                locations.get(0).getScan_range().getHdfs_scan_range().getFull_path());
        assertEquals("file:/orders/#global-index-range/100-199",
                locations.get(1).getScan_range().getHdfs_scan_range().getFull_path());
        assertEquals("file:/orders/#global-index-range/200-299",
                locations.get(2).getScan_range().getHdfs_scan_range().getFull_path());
    }
}
