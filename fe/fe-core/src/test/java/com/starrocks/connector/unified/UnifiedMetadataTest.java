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

package com.starrocks.connector.unified;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.starrocks.catalog.DeltaLakeTable;
import com.starrocks.catalog.HiveTable;
import com.starrocks.catalog.HudiTable;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.KuduTable;
import com.starrocks.catalog.MvId;
import com.starrocks.catalog.PaimonTable;
import com.starrocks.catalog.Table;
import com.starrocks.common.AlreadyExistsException;
import com.starrocks.common.DdlException;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.tvr.TvrTableSnapshot;
import com.starrocks.connector.CatalogConnectorMetadata;
import com.starrocks.connector.ConnectorMetadata;
import com.starrocks.connector.ConnectorMetadataRequestContext;
import com.starrocks.connector.GetRemoteFilesParams;
import com.starrocks.connector.PartitionInfo;
import com.starrocks.connector.RemoteFileInfo;
import com.starrocks.connector.delta.DeltaLakeMetadata;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.hive.HiveMetadata;
import com.starrocks.connector.hudi.HudiMetadata;
import com.starrocks.connector.iceberg.IcebergMetaSpec;
import com.starrocks.connector.iceberg.IcebergMetadata;
import com.starrocks.connector.informationschema.InformationSchemaMetadata;
import com.starrocks.connector.kudu.KuduMetadata;
import com.starrocks.connector.metadata.TableMetaMetadata;
import com.starrocks.connector.metadata.iceberg.IcebergSnapshotsTable;
import com.starrocks.connector.paimon.PaimonMetadata;
import com.starrocks.credential.CloudConfiguration;
import com.starrocks.credential.CloudType;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.ShowResultSet;
import com.starrocks.sql.ast.AlterTableStmt;
import com.starrocks.sql.ast.CreateTableLikeStmt;
import com.starrocks.sql.ast.CreateTableStmt;
import com.starrocks.sql.ast.QualifiedName;
import com.starrocks.sql.ast.TableRef;
import com.starrocks.sql.ast.TruncateTableStmt;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsPlan;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsRequest;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsWork;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Expectations;
import mockit.Mocked;
import org.apache.hadoop.hive.metastore.api.NoSuchObjectException;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;
import org.wildfly.common.Assert;

import java.lang.reflect.InvocationTargetException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.starrocks.catalog.Table.TableType.DELTALAKE;
import static com.starrocks.catalog.Table.TableType.HIVE;
import static com.starrocks.catalog.Table.TableType.HUDI;
import static com.starrocks.catalog.Table.TableType.ICEBERG;
import static com.starrocks.catalog.Table.TableType.KUDU;
import static com.starrocks.catalog.Table.TableType.PAIMON;
import static com.starrocks.connector.unified.UnifiedMetadata.DELTA_LAKE_PROVIDER;
import static com.starrocks.connector.unified.UnifiedMetadata.ICEBERG_TABLE_TYPE_NAME;
import static com.starrocks.connector.unified.UnifiedMetadata.ICEBERG_TABLE_TYPE_VALUE;
import static com.starrocks.connector.unified.UnifiedMetadata.PAIMON_STORAGE_HANDLER_KEY;
import static com.starrocks.connector.unified.UnifiedMetadata.PAIMON_STORAGE_HANDLER_VALUE;
import static com.starrocks.connector.unified.UnifiedMetadata.SPARK_TABLE_PROVIDER_KEY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class UnifiedMetadataTest {
    @Mocked
    private HiveMetadata hiveMetadata;
    @Mocked
    private IcebergMetadata icebergMetadata;
    @Mocked
    private HudiMetadata hudiMetadata;
    @Mocked
    private DeltaLakeMetadata deltaLakeMetadata;
    @Mocked
    private PaimonMetadata paimonMetadata;
    @Mocked
    private KuduMetadata kuduMetadata;
    private final CreateTableStmt createTableStmt = new CreateTableStmt(false, true,
            new TableRef(QualifiedName.of(Lists.newArrayList("test_db", "test_tbl")),
                    null, NodePosition.ZERO), ImmutableList.of(), "hive",
            null, null, null, null, null, null);

    private UnifiedMetadata unifiedMetadata;

    private GetRemoteFilesParams getRemoteFilesParams;

    public static ConnectContext connectContext;

    @BeforeAll
    public static void beforeClass() throws Exception {
        connectContext = UtFrameUtils.createDefaultCtx();
    }

    @BeforeEach
    public void setUp() {
        this.unifiedMetadata = new UnifiedMetadata(ImmutableMap.of(
                HIVE, hiveMetadata,
                ICEBERG, icebergMetadata,
                HUDI, hudiMetadata,
                DELTALAKE, deltaLakeMetadata,
                PAIMON, paimonMetadata,
                KUDU, kuduMetadata
        )
        );
        this.getRemoteFilesParams = GetRemoteFilesParams.newBuilder().setPartitionKeys(ImmutableList.of())
                .setTableVersionRange(TvrTableSnapshot.empty()).build();
    }

    private CatalogConnectorMetadata unifiedCatalog() {
        return new CatalogConnectorMetadata(unifiedMetadata, new InformationSchemaMetadata("unified"),
                new TableMetaMetadata("unified", "unified"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"files", "manifests", "partitions", "snapshots", "SNAPSHOTS", "schemas", "options",
            "branch_dev$schemas"})
    public void testRoutesPaimonSystemTableToItsOwner(String suffix) {
        String name = "orders$" + suffix;
        PaimonTable system = new PaimonTable();
        HiveTable base = HiveTable.builder().setTableName("orders").setFullSchema(List.of())
                .setProperties(Map.of(PAIMON_STORAGE_HANDLER_KEY, PAIMON_STORAGE_HANDLER_VALUE)).build();
        new Expectations() {{
                hiveMetadata.getTable((ConnectContext) any, "db", "orders");
                result = base;
                hiveMetadata.tableExists(connectContext, "db", name);
                result = false;
                paimonMetadata.getTable(connectContext, "db", name);
                result = system;
                paimonMetadata.getTableComment(connectContext, "db", name);
                result = "system table";
                paimonMetadata.tableExists(connectContext, "db", name);
                times = 0;
            }};
        CatalogConnectorMetadata catalog = unifiedCatalog();
        assertSame(system, catalog.getTable(connectContext, "db", name));
        assertEquals("system table", catalog.getTableComment(connectContext, "db", name));
        assertFalse(catalog.tableExists(connectContext, "db", name));
    }

    @ParameterizedTest
    @ValueSource(strings = {"orders$custom", "orders$history", "orders$bad$schemas", "orders$"})
    public void testUnclaimedNameUsesPhysicalTable(String name) {
        HiveTable base = HiveTable.builder().setTableName("orders").setFullSchema(List.of())
                .setProperties(Map.of(PAIMON_STORAGE_HANDLER_KEY, PAIMON_STORAGE_HANDLER_VALUE)).build();
        HiveTable physical = HiveTable.builder().setTableName(name).setFullSchema(List.of()).setProperties(Map.of()).build();
        new Expectations() {{
                hiveMetadata.getTable((ConnectContext) any, "db", "orders");
                result = base;
                minTimes = 0;
                hiveMetadata.getTable((ConnectContext) any, "db", name);
                result = physical;
                hiveMetadata.tableExists(connectContext, "db", name);
                result = true;
            }};
        CatalogConnectorMetadata catalog = unifiedCatalog();
        assertSame(physical, catalog.getTable(connectContext, "db", name));
        assertTrue(catalog.tableExists(connectContext, "db", name));
    }

    @Test
    public void testClaimedTableFailureIsNotRetriedAsPhysicalTable() {
        HiveTable base = HiveTable.builder().setTableName("orders").setFullSchema(List.of())
                .setProperties(Map.of(PAIMON_STORAGE_HANDLER_KEY, PAIMON_STORAGE_HANDLER_VALUE)).build();
        var failure = new StarRocksConnectorException("Paimon system table unavailable");
        new Expectations() {{
                hiveMetadata.getTable((ConnectContext) any, "db", "orders");
                result = base;
                paimonMetadata.getTable(connectContext, "db", "orders$schemas");
                result = failure;
                hiveMetadata.getTable((ConnectContext) any, "db", "orders$schemas");
                times = 0;
            }};
        assertSame(failure, assertThrows(StarRocksConnectorException.class,
                () -> unifiedCatalog().getTable(connectContext, "db", "orders$schemas")));
    }

    @Test
    public void testIcebergSystemTableInUnifiedCatalog() {
        HiveTable base = HiveTable.builder().setTableName("orders").setFullSchema(List.of())
                .setProperties(Map.of(ICEBERG_TABLE_TYPE_NAME, ICEBERG_TABLE_TYPE_VALUE)).build();
        new Expectations() {{
                hiveMetadata.getTable((ConnectContext) any, "db", "orders");
                result = base;
                minTimes = 0;
            }};
        CatalogConnectorMetadata catalog = unifiedCatalog();
        Table snapshots = catalog.getTable(connectContext, "db", "orders$snapshots");
        assertInstanceOf(IcebergSnapshotsTable.class, snapshots);
        assertFalse(catalog.analyzedStatisticsDescribe(snapshots, TvrTableSnapshot.empty()));
        assertFalse(catalog.tableExists(connectContext, "db", "orders$snapshots"));
    }

    @Test
    public void testSystemTableBaseLookupErrorsUseFullName() {
        HiveTable physical = HiveTable.builder().setTableName("orders$schemas").setFullSchema(List.of())
                .setProperties(Map.of()).build();
        var fullNameFailure = new StarRocksConnectorException("Failed to read db.missing$snapshots");
        new Expectations() {{
                hiveMetadata.getTable((ConnectContext) any, "db", "orders");
                result = new StarRocksConnectorException("db.orders is a hive transactional table(insert only)");
                hiveMetadata.getTable((ConnectContext) any, "db", "orders$schemas");
                result = physical;
                hiveMetadata.getTable((ConnectContext) any, "db", "missing");
                result = new StarRocksConnectorException("Failed to get table",
                        new InvocationTargetException(new NoSuchObjectException("missing")));
                hiveMetadata.getTable((ConnectContext) any, "db", "missing$snapshots");
                result = fullNameFailure;
            }};
        CatalogConnectorMetadata catalog = unifiedCatalog();
        assertSame(physical, catalog.getTable(connectContext, "db", "orders$schemas"));
        assertSame(fullNameFailure, assertThrows(StarRocksConnectorException.class,
                () -> catalog.getTable(connectContext, "db", "missing$snapshots")));
    }

    @Test
    public void testSystemTableInDedicatedPaimonCatalog() {
        PaimonTable snapshots = new PaimonTable();
        new Expectations() {{
                paimonMetadata.getTableType();
                result = PAIMON;
                paimonMetadata.getTable(connectContext, "db", "orders$snapshots");
                result = snapshots;
            }};
        CatalogConnectorMetadata catalog = new CatalogConnectorMetadata(paimonMetadata, new InformationSchemaMetadata("paimon"),
                new TableMetaMetadata("paimon", "paimon"));
        assertSame(snapshots, catalog.getTable(connectContext, "db", "orders$snapshots"));
    }

    @Test
    public void testAlwaysRouteToHiveConnector() throws DdlException, AlreadyExistsException, MetaNotFoundException {
        new Expectations() {
            {
                hiveMetadata.listDbNames((ConnectContext) any);
                result = ImmutableList.of("test_db1", "test_db2");
                times = 1;
            }

            {
                hiveMetadata.listTableNames((ConnectContext) any, "test_db");
                result = ImmutableList.of("test_tbl1", "test_tbl2");
            }

            {
                hiveMetadata.createDb((ConnectContext) any, "test_db", new HashMap<>());
                times = 1;
            }

            {
                hiveMetadata.createDb((ConnectContext) any, "test_db", ImmutableMap.of("key", "value"));
                times = 1;
            }

            {
                hiveMetadata.dbExists((ConnectContext) any, "test_db");
                result = true;
                times = 1;
            }

            {
                hiveMetadata.dropDb((ConnectContext) any, "test_db", false);
                times = 1;
            }

            {
                hiveMetadata.getCloudConfiguration();
                result = new CloudConfiguration();
                times = 1;
            }
        };

        List<String> dbNames = unifiedMetadata.listDbNames(connectContext);
        assertEquals(ImmutableList.of("test_db1", "test_db2"), dbNames);
        List<String> tblNames = unifiedMetadata.listTableNames(connectContext, "test_db");
        assertEquals(ImmutableList.of("test_tbl1", "test_tbl2"), tblNames);
        unifiedMetadata.createDb(connectContext, "test_db", new HashMap<>());
        unifiedMetadata.createDb(connectContext, "test_db", ImmutableMap.of("key", "value"));
        assertTrue(unifiedMetadata.dbExists(connectContext, "test_db"));
        unifiedMetadata.dropDb(connectContext, "test_db", false);
        CloudConfiguration cloudConfiguration = unifiedMetadata.getCloudConfiguration();
        assertEquals(CloudType.DEFAULT, cloudConfiguration.getCloudType());
    }

    @Test
    public void testRouteToHiveConnector() throws DdlException {
        HiveTable hiveTable = new HiveTable();

        new Expectations() {
            {
                hiveMetadata.getTable((ConnectContext) any, "test_db", "test_tbl");
                result = hiveTable;
                minTimes = 1;
            }

            {
                hiveMetadata.listPartitionNames("test_db", "test_tbl", ConnectorMetadataRequestContext.DEFAULT);
                result = ImmutableList.of("test_part1", "test_part2");
                times = 1;
            }

            {
                hiveMetadata.listPartitionNamesByValue("test_db", "test_tbl", ImmutableList.of());
                result = ImmutableList.of("test_part1", "test_part2");
                times = 1;
            }

            {
                hiveMetadata.getRemoteFiles(hiveTable, getRemoteFilesParams);
                result = ImmutableList.of();
                times = 1;
            }

            {
                hiveMetadata.getPartitions(hiveTable, ImmutableList.of());
                result = ImmutableList.of();
                times = 1;
            }

            {
                hiveMetadata.refreshTable("test_db", hiveTable, ImmutableList.of(), false);
                times = 1;
            }

            {
                hiveMetadata.invalidateTableForRead("test_db", hiveTable);
                times = 1;
            }

            {
                hiveMetadata.finishSink("test_db", "test_tbl", ImmutableList.of(), null);
                times = 1;
            }

            {
                hiveMetadata.createTable((ConnectContext) any, createTableStmt);
                result = true;
                times = 1;
            }
        };

        Table table = unifiedMetadata.getTable(new ConnectContext(), "test_db", "test_tbl");
        assertTrue(table instanceof HiveTable);
        List<String> partitionNames =
                unifiedMetadata.listPartitionNames("test_db", "test_tbl", ConnectorMetadataRequestContext.DEFAULT);
        assertEquals(ImmutableList.of("test_part1", "test_part2"), partitionNames);
        partitionNames = unifiedMetadata.listPartitionNamesByValue("test_db", "test_tbl", ImmutableList.of());
        assertEquals(ImmutableList.of("test_part1", "test_part2"), partitionNames);

        List<RemoteFileInfo> remoteFileInfos = unifiedMetadata.getRemoteFiles(hiveTable, getRemoteFilesParams);
        assertEquals(ImmutableList.of(), remoteFileInfos);
        List<PartitionInfo> partitionInfos = unifiedMetadata.getPartitions(hiveTable, ImmutableList.of());
        assertEquals(ImmutableList.of(), partitionInfos);
        unifiedMetadata.refreshTable("test_db", hiveTable, ImmutableList.of(), false);
        unifiedMetadata.invalidateTableForRead("test_db", hiveTable);
        unifiedMetadata.finishSink("test_db", "test_tbl", ImmutableList.of(), null);
        createTableStmt.setEngineName("hive");
        assertTrue(unifiedMetadata.createTable(connectContext, createTableStmt));
    }

    @Test
    public void testAbortSinkRoutesToTableConnector() {
        // Without the route the default no-op would leave the files of a failed write behind
        HiveMetadata hive = Mockito.mock(HiveMetadata.class);
        ConnectorMetadata paimon = Mockito.mock(ConnectorMetadata.class);
        UnifiedMetadata unified = new UnifiedMetadata(ImmutableMap.of(HIVE, hive, PAIMON, paimon));
        Mockito.when(hive.getTable(Mockito.any(), Mockito.eq("test_db"), Mockito.eq("hive_tbl"))).thenReturn(null);
        HiveTable paimonTable = Mockito.mock(HiveTable.class);
        Mockito.when(paimonTable.getProperties()).thenReturn(
                ImmutableMap.of(UnifiedMetadata.PAIMON_STORAGE_HANDLER_KEY, UnifiedMetadata.PAIMON_STORAGE_HANDLER_VALUE));
        Mockito.when(hive.getTable(Mockito.any(), Mockito.eq("test_db"), Mockito.eq("paimon_tbl")))
                .thenReturn(paimonTable);

        unified.abortSink("test_db", "hive_tbl", ImmutableList.of());
        Mockito.verify(hive).abortSink("test_db", "hive_tbl", ImmutableList.of());

        Object extra = new Object();
        unified.abortSink("test_db", "paimon_tbl", ImmutableList.of(), extra, null);
        Mockito.verify(paimon).abortSink("test_db", "paimon_tbl", ImmutableList.of(), extra, null);
    }

    @Test
    public void testAbortSinkWithTableRoutesByItsTypeWithoutLookup() {
        // The written table decides the connector: the name may no longer resolve, or resolve to another format
        HiveMetadata hive = Mockito.mock(HiveMetadata.class);
        ConnectorMetadata iceberg = Mockito.mock(ConnectorMetadata.class);
        UnifiedMetadata unified = new UnifiedMetadata(ImmutableMap.of(HIVE, hive, ICEBERG, iceberg));
        Table table = new IcebergTable();

        unified.abortSink(table, "test_db", "test_tbl", ImmutableList.of());

        Mockito.verify(iceberg).abortSink(table, "test_db", "test_tbl", ImmutableList.of());
        Mockito.verify(hive, Mockito.never()).getTable(Mockito.any(), Mockito.anyString(), Mockito.anyString());
    }

    @Test
    public void testInvalidateCachedTableReachesEveryConnector() {
        // The table type is unknown without loading the table, so every connector drops its own copy
        HiveMetadata hive = Mockito.mock(HiveMetadata.class);
        ConnectorMetadata iceberg = Mockito.mock(ConnectorMetadata.class);
        new UnifiedMetadata(ImmutableMap.of(HIVE, hive, ICEBERG, iceberg))
                .invalidateCachedTable("test_db", "test_tbl");
        Mockito.verify(hive).invalidateCachedTable("test_db", "test_tbl");
        Mockito.verify(iceberg).invalidateCachedTable("test_db", "test_tbl");
    }

    @Test
    public void testInvalidateCachedDatabaseReachesEveryConnector() {
        HiveMetadata hive = Mockito.mock(HiveMetadata.class);
        ConnectorMetadata iceberg = Mockito.mock(ConnectorMetadata.class);
        new UnifiedMetadata(ImmutableMap.of(HIVE, hive, ICEBERG, iceberg)).invalidateCachedDatabase("test_db");
        Mockito.verify(hive).invalidateCachedDatabase("test_db");
        Mockito.verify(iceberg).invalidateCachedDatabase("test_db");
    }

    @Test
    public void testRouteToIcebergConnector(@Mocked HiveTable hiveTable) throws DdlException {
        Table icebergTable = new IcebergTable();

        new Expectations() {
            {
                hiveTable.getProperties();
                result = ImmutableMap.of(ICEBERG_TABLE_TYPE_NAME, ICEBERG_TABLE_TYPE_VALUE);
                minTimes = 1;
            }

            {
                hiveMetadata.getTable((ConnectContext) any, "test_db", "test_tbl");
                result = hiveTable;
                minTimes = 1;
            }

            {
                icebergMetadata.getTable((ConnectContext) any, "test_db", "test_tbl");
                result = icebergTable;
                times = 1;
            }

            {
                icebergMetadata.listPartitionNames("test_db", "test_tbl", ConnectorMetadataRequestContext.DEFAULT);
                result = ImmutableList.of("test_part1", "test_part2");
                times = 1;
            }

            {
                icebergMetadata.listPartitionNamesByValue("test_db", "test_tbl", ImmutableList.of());
                result = ImmutableList.of("test_part1", "test_part2");
                times = 1;
            }

            {
                icebergMetadata.getRemoteFiles(icebergTable, getRemoteFilesParams);
                result = ImmutableList.of();
                times = 1;
            }

            {
                icebergMetadata.getSerializedMetaSpec("test_db", "test_tbl", -1, null, null);
                result = new IcebergMetaSpec(null, null, false);
                times = 1;
            }

            {
                icebergMetadata.getPartitions(icebergTable, ImmutableList.of());
                result = ImmutableList.of();
                times = 1;
            }

            {
                icebergMetadata.refreshTable("test_db", icebergTable, ImmutableList.of(), false);
                times = 1;
            }

            {
                icebergMetadata.finishSink("test_db", "test_tbl", ImmutableList.of(), null);
                times = 1;
            }

            {
                icebergMetadata.createTable((ConnectContext) any, createTableStmt);
                result = true;
                times = 1;
            }

        };

        Table table = unifiedMetadata.getTable(new ConnectContext(), "test_db", "test_tbl");
        assertTrue(table instanceof IcebergTable);
        List<String> partitionNames =
                unifiedMetadata.listPartitionNames("test_db", "test_tbl", ConnectorMetadataRequestContext.DEFAULT);
        assertEquals(ImmutableList.of("test_part1", "test_part2"), partitionNames);
        partitionNames = unifiedMetadata.listPartitionNamesByValue("test_db", "test_tbl", ImmutableList.of());
        assertEquals(ImmutableList.of("test_part1", "test_part2"), partitionNames);
        List<RemoteFileInfo> remoteFileInfos = unifiedMetadata.getRemoteFiles(icebergTable, getRemoteFilesParams);
        assertEquals(ImmutableList.of(), remoteFileInfos);
        List<PartitionInfo> partitionInfos = unifiedMetadata.getPartitions(icebergTable, ImmutableList.of());
        assertEquals(ImmutableList.of(), partitionInfos);
        unifiedMetadata.refreshTable("test_db", icebergTable, ImmutableList.of(), false);
        unifiedMetadata.finishSink("test_db", "test_tbl", ImmutableList.of(), null);
        createTableStmt.setEngineName("iceberg");
        assertTrue(unifiedMetadata.createTable(connectContext, createTableStmt));
        Assert.assertNotNull(unifiedMetadata.getSerializedMetaSpec("test_db", "test_tbl", -1, null, null));
    }

    @Test
    public void testRouteToHudiConnector() throws DdlException {
        HudiTable hudiTable = new HudiTable();

        new Expectations() {
            {
                hiveMetadata.getTable((ConnectContext) any, "test_db", "test_tbl");
                result = hudiTable;
                minTimes = 1;
            }

            {
                hudiMetadata.getTable((ConnectContext) any, "test_db", "test_tbl");
                result = hudiTable;
                times = 1;
            }

            {
                hudiMetadata.listPartitionNames("test_db", "test_tbl", ConnectorMetadataRequestContext.DEFAULT);
                result = ImmutableList.of("test_part1", "test_part2");
                times = 1;
            }

            {
                hudiMetadata.listPartitionNamesByValue("test_db", "test_tbl", ImmutableList.of());
                result = ImmutableList.of("test_part1", "test_part2");
                times = 1;
            }

            {
                hudiMetadata.getRemoteFiles(hudiTable, getRemoteFilesParams);
                result = ImmutableList.of();
                times = 1;
            }

            {
                hudiMetadata.getPartitions(hudiTable, ImmutableList.of());
                result = ImmutableList.of();
                times = 1;
            }

            {
                hudiMetadata.refreshTable("test_db", hudiTable, ImmutableList.of(), false);
                times = 1;
            }

            {
                hudiMetadata.finishSink("test_db", "test_tbl", ImmutableList.of(), null);
                times = 1;
            }

            {
                hudiMetadata.createTable((ConnectContext) any, createTableStmt);
                result = true;
                times = 1;
            }
        };

        Table table = unifiedMetadata.getTable(new ConnectContext(), "test_db", "test_tbl");
        assertTrue(table instanceof HudiTable);
        List<String> partitionNames =
                unifiedMetadata.listPartitionNames("test_db", "test_tbl", ConnectorMetadataRequestContext.DEFAULT);
        assertEquals(ImmutableList.of("test_part1", "test_part2"), partitionNames);
        partitionNames = unifiedMetadata.listPartitionNamesByValue("test_db", "test_tbl", ImmutableList.of());
        assertEquals(ImmutableList.of("test_part1", "test_part2"), partitionNames);
        List<RemoteFileInfo> remoteFileInfos = unifiedMetadata.getRemoteFiles(hudiTable, getRemoteFilesParams);
        assertEquals(ImmutableList.of(), remoteFileInfos);
        List<PartitionInfo> partitionInfos = unifiedMetadata.getPartitions(hudiTable, ImmutableList.of());
        assertEquals(ImmutableList.of(), partitionInfos);
        unifiedMetadata.refreshTable("test_db", hudiTable, ImmutableList.of(), false);
        unifiedMetadata.finishSink("test_db", "test_tbl", ImmutableList.of(), null);
        createTableStmt.setEngineName("hudi");
        assertTrue(unifiedMetadata.createTable(connectContext, createTableStmt));
    }

    @Test
    public void testRouteToDeltaLakeConnector(@Mocked HiveTable hiveTable) throws DdlException {
        Table deltaLakeTable = new DeltaLakeTable();

        new Expectations() {
            {
                hiveTable.getProperties();
                result = ImmutableMap.of(SPARK_TABLE_PROVIDER_KEY, DELTA_LAKE_PROVIDER);
                minTimes = 1;
            }

            {
                hiveMetadata.getTable((ConnectContext) any, "test_db", "test_tbl");
                result = hiveTable;
                minTimes = 1;
            }

            {
                deltaLakeMetadata.getTable((ConnectContext) any, "test_db", "test_tbl");
                result = deltaLakeTable;
                times = 1;
            }

            {
                deltaLakeMetadata.listPartitionNames("test_db", "test_tbl", ConnectorMetadataRequestContext.DEFAULT);
                result = ImmutableList.of("test_part1", "test_part2");
                times = 1;
            }

            {
                deltaLakeMetadata.listPartitionNamesByValue("test_db", "test_tbl", ImmutableList.of());
                result = ImmutableList.of("test_part1", "test_part2");
                times = 1;
            }

            {
                deltaLakeMetadata.getRemoteFiles(deltaLakeTable, getRemoteFilesParams);
                result = ImmutableList.of();
                times = 1;
            }

            {
                deltaLakeMetadata.getPartitions(deltaLakeTable, ImmutableList.of());
                result = ImmutableList.of();
                times = 1;
            }

            {
                deltaLakeMetadata.refreshTable("test_db", deltaLakeTable, ImmutableList.of(), false);
                times = 1;
            }

            {
                deltaLakeMetadata.finishSink("test_db", "test_tbl", ImmutableList.of(), null);
                times = 1;
            }

            {
                deltaLakeMetadata.createTable((ConnectContext) any, createTableStmt);
                result = true;
                times = 1;
            }
        };

        Table table = unifiedMetadata.getTable(new ConnectContext(), "test_db", "test_tbl");
        assertTrue(table instanceof DeltaLakeTable);
        List<String> partitionNames =
                unifiedMetadata.listPartitionNames("test_db", "test_tbl", ConnectorMetadataRequestContext.DEFAULT);
        assertEquals(ImmutableList.of("test_part1", "test_part2"), partitionNames);
        partitionNames = unifiedMetadata.listPartitionNamesByValue("test_db", "test_tbl", ImmutableList.of());
        assertEquals(ImmutableList.of("test_part1", "test_part2"), partitionNames);
        List<RemoteFileInfo> remoteFileInfos = unifiedMetadata.getRemoteFiles(deltaLakeTable, getRemoteFilesParams);
        assertEquals(ImmutableList.of(), remoteFileInfos);
        List<PartitionInfo> partitionInfos = unifiedMetadata.getPartitions(deltaLakeTable, ImmutableList.of());
        assertEquals(ImmutableList.of(), partitionInfos);
        unifiedMetadata.refreshTable("test_db", deltaLakeTable, ImmutableList.of(), false);
        unifiedMetadata.finishSink("test_db", "test_tbl", ImmutableList.of(), null);
        createTableStmt.setEngineName("deltalake");
        assertTrue(unifiedMetadata.createTable(connectContext, createTableStmt));
    }

    @Test
    public void testRouteToKuduConnector() throws DdlException {
        Table kuduTable = new KuduTable();

        new Expectations() {
            {
                hiveMetadata.getTable((ConnectContext) any, "test_db", "test_tbl");
                result = kuduTable;
                minTimes = 1;
            }

            {
                kuduMetadata.getTable((ConnectContext) any, "test_db", "test_tbl");
                result = kuduTable;
                minTimes = 1;
            }

            {
                kuduMetadata.listPartitionNames("test_db", "test_tbl", ConnectorMetadataRequestContext.DEFAULT);
                result = ImmutableList.of("test_part1", "test_part2");
                times = 1;
            }

            {
                kuduMetadata.listPartitionNamesByValue("test_db", "test_tbl", ImmutableList.of());
                result = ImmutableList.of("test_part1", "test_part2");
                times = 1;
            }

            {
                kuduMetadata.getRemoteFiles(kuduTable, getRemoteFilesParams);
                result = ImmutableList.of();
                times = 1;
            }

            {
                kuduMetadata.getPartitions(kuduTable, ImmutableList.of());
                result = ImmutableList.of();
                times = 1;
            }
        };

        Table table = unifiedMetadata.getTable(new ConnectContext(), "test_db", "test_tbl");
        assertTrue(table instanceof KuduTable);
        List<String> partitionNames =
                unifiedMetadata.listPartitionNames("test_db", "test_tbl", ConnectorMetadataRequestContext.DEFAULT);
        assertEquals(ImmutableList.of("test_part1", "test_part2"), partitionNames);
        partitionNames = unifiedMetadata.listPartitionNamesByValue("test_db", "test_tbl", ImmutableList.of());
        assertEquals(ImmutableList.of("test_part1", "test_part2"), partitionNames);
        List<RemoteFileInfo> remoteFileInfos = unifiedMetadata.getRemoteFiles(kuduTable, getRemoteFilesParams);
        assertEquals(ImmutableList.of(), remoteFileInfos);
        List<PartitionInfo> partitionInfos = unifiedMetadata.getPartitions(kuduTable, ImmutableList.of());
        assertEquals(ImmutableList.of(), partitionInfos);
    }

    @Test
    public void testTableExists(@Mocked HiveTable hiveTable) {
        new Expectations() {
            {
                hiveMetadata.tableExists((ConnectContext) any, "test_db", "test_tbl");
                result = true;
                minTimes = 1;
            }
        };
        boolean exists = unifiedMetadata.tableExists(new ConnectContext(), "test_db", "test_tbl");
        Assert.assertTrue(exists);
    }

    @Test
    public void testAcquireTvrSnapshotRoutesByTableType(@Mocked IcebergTable icebergTable) {
        MvId mvId = new MvId(1L, 2L);
        TvrTableSnapshot expected = TvrTableSnapshot.of(42L);
        new Expectations() {
            {
                icebergTable.getType();
                result = ICEBERG;
                minTimes = 1;
            }
            {
                icebergMetadata.acquireTvrSnapshot("test_db", icebergTable, mvId);
                result = expected;
                times = 1;
            }
        };

        TvrTableSnapshot actual = unifiedMetadata.acquireTvrSnapshot("test_db", icebergTable, mvId);
        assertEquals(expected, actual);
    }

    @Test
    public void testPlanPartitionStatisticsRoutesByTableType() {
        // Mockito, not JMockit: the request and plan are records, which JMockit cannot redefine.
        IcebergMetadata iceberg = Mockito.mock(IcebergMetadata.class);
        IcebergTable table = Mockito.mock(IcebergTable.class);
        Mockito.when(table.getType()).thenReturn(ICEBERG);
        ScanStatsRequest request = new ScanStatsRequest(null, "unified", table, Map.of(), List.of(), null,
                -1, TvrTableSnapshot.empty());
        ScanStatsPlan expected = new ScanStatsPlan(null, new ScanStatsWork(0, 3, false), null, deadline -> null);
        Mockito.when(iceberg.planFileStatistics(request)).thenReturn(expected);
        UnifiedMetadata unified = new UnifiedMetadata(ImmutableMap.of(HIVE, hiveMetadata, ICEBERG, iceberg));
        assertEquals(expected, unified.planFileStatistics(request));
    }

    @Test
    public void testTruncateTableRoutesToIcebergConnector(@Mocked HiveTable hiveTable) throws DdlException {
        TruncateTableStmt stmt = new TruncateTableStmt(
                new TableRef(QualifiedName.of(Lists.newArrayList("test_db", "test_tbl")), null, NodePosition.ZERO));

        new Expectations() {
            {
                hiveTable.getProperties();
                result = ImmutableMap.of(ICEBERG_TABLE_TYPE_NAME, ICEBERG_TABLE_TYPE_VALUE);
                minTimes = 1;
            }

            {
                hiveMetadata.getTable((ConnectContext) any, "test_db", "test_tbl");
                result = hiveTable;
                minTimes = 1;
            }

            {
                icebergMetadata.truncateTable(stmt, connectContext);
                times = 1;
            }
        };

        unifiedMetadata.truncateTable(stmt, connectContext);
    }

    @Test
    public void testTruncateTableRoutesToHiveConnector() throws DdlException {
        HiveTable hiveTable = new HiveTable();
        TruncateTableStmt stmt = new TruncateTableStmt(
                new TableRef(QualifiedName.of(Lists.newArrayList("test_db", "test_tbl")), null, NodePosition.ZERO));

        new Expectations() {
            {
                hiveMetadata.getTable((ConnectContext) any, "test_db", "test_tbl");
                result = hiveTable;
                minTimes = 1;
            }

            {
                hiveMetadata.truncateTable(stmt, connectContext);
                times = 1;
            }
        };

        unifiedMetadata.truncateTable(stmt, connectContext);
    }

    @Test
    public void testTruncateTableRoutesToPaimonConnector(@Mocked HiveTable hiveTable) throws DdlException {
        TruncateTableStmt stmt = new TruncateTableStmt(
                new TableRef(QualifiedName.of(Lists.newArrayList("test_db", "test_tbl")), null, NodePosition.ZERO));

        new Expectations() {
            {
                hiveTable.getProperties();
                result = ImmutableMap.of(PAIMON_STORAGE_HANDLER_KEY, PAIMON_STORAGE_HANDLER_VALUE);
                minTimes = 1;
            }

            {
                hiveMetadata.getTable((ConnectContext) any, "test_db", "test_tbl");
                result = hiveTable;
                minTimes = 1;
            }

            {
                paimonMetadata.truncateTable(stmt, connectContext);
                times = 1;
            }
        };

        unifiedMetadata.truncateTable(stmt, connectContext);
    }

    @Test
    public void testTruncateTableReportsUnconfiguredConnectorInsteadOfNpe(@Mocked HiveTable hiveTable) {
        // A unified catalog created without "paimon.catalog.warehouse" has no PAIMON entry in the
        // metadata map, yet a Paimon table in the shared metastore still resolves to TableType.PAIMON.
        // The routing must report that clearly rather than dereference a null metadata.
        UnifiedMetadata withoutPaimon = new UnifiedMetadata(ImmutableMap.of(
                HIVE, hiveMetadata,
                ICEBERG, icebergMetadata));
        TruncateTableStmt stmt = new TruncateTableStmt(
                new TableRef(QualifiedName.of(Lists.newArrayList("test_db", "test_tbl")), null, NodePosition.ZERO));

        new Expectations() {
            {
                hiveTable.getProperties();
                result = ImmutableMap.of(PAIMON_STORAGE_HANDLER_KEY, PAIMON_STORAGE_HANDLER_VALUE);
                minTimes = 1;
            }

            {
                hiveMetadata.getTable((ConnectContext) any, "test_db", "test_tbl");
                result = hiveTable;
                minTimes = 1;
            }
        };

        StarRocksConnectorException e = assertThrows(StarRocksConnectorException.class,
                () -> withoutPaimon.truncateTable(stmt, connectContext));
        assertTrue(e.getMessage().contains("PAIMON"));
    }

    @Test
    public void testAlterTableRoutesToIcebergConnector(@Mocked HiveTable hiveTable) throws StarRocksException {
        AlterTableStmt stmt = new AlterTableStmt(
                new TableRef(QualifiedName.of(Lists.newArrayList("test_db", "test_tbl")), null, NodePosition.ZERO),
                ImmutableList.of());
        ShowResultSet expected = new ShowResultSet(null, ImmutableList.of());

        new Expectations() {
            {
                hiveTable.getProperties();
                result = ImmutableMap.of(ICEBERG_TABLE_TYPE_NAME, ICEBERG_TABLE_TYPE_VALUE);
                minTimes = 1;
            }

            {
                hiveMetadata.getTable((ConnectContext) any, "test_db", "test_tbl");
                result = hiveTable;
                minTimes = 1;
            }

            {
                icebergMetadata.alterTable(connectContext, stmt);
                result = expected;
                times = 1;
            }
        };

        assertSame(expected, unifiedMetadata.alterTable(connectContext, stmt));
    }

    @Test
    public void testAlterTableRoutesToHiveConnector() throws StarRocksException {
        HiveTable hiveTable = new HiveTable();
        AlterTableStmt stmt = new AlterTableStmt(
                new TableRef(QualifiedName.of(Lists.newArrayList("test_db", "test_tbl")), null, NodePosition.ZERO),
                ImmutableList.of());
        ShowResultSet expected = new ShowResultSet(null, ImmutableList.of());

        new Expectations() {
            {
                hiveMetadata.getTable((ConnectContext) any, "test_db", "test_tbl");
                result = hiveTable;
                minTimes = 1;
            }

            {
                hiveMetadata.alterTable(connectContext, stmt);
                result = expected;
                times = 1;
            }
        };

        assertSame(expected, unifiedMetadata.alterTable(connectContext, stmt));
    }

    @Test
    public void testGetVersionCommitTimeMillisRoutesByTableType(@Mocked IcebergTable icebergTable) {
        Optional<Long> expected = Optional.of(1781000000000L);
        new Expectations() {
            {
                icebergTable.getType();
                result = ICEBERG;
                minTimes = 1;
            }
            {
                icebergMetadata.getVersionCommitTimeMillis("test_db", icebergTable, 42L);
                result = expected;
                times = 1;
            }
        };

        assertEquals(expected, unifiedMetadata.getVersionCommitTimeMillis("test_db", icebergTable, 42L));
    }

    @Test
    public void testGetDeleteFilesRoutesToIcebergConnector(@Mocked IcebergTable icebergTable,
                                                          @Mocked DeleteFile deleteFile) {
        Set<DeleteFile> expected = Set.of(deleteFile);
        new Expectations() {
            {
                icebergTable.getType();
                result = ICEBERG;
                minTimes = 1;
            }
            {
                icebergMetadata.getDeleteFiles(icebergTable, 42L, null, FileContent.EQUALITY_DELETES);
                result = expected;
                times = 1;
            }
        };

        // Through the catalog wrapper, as MetadataMgr reaches it when planning equality deletes.
        assertSame(expected, unifiedCatalog().getDeleteFiles(icebergTable, 42L, null, FileContent.EQUALITY_DELETES));
    }

    private static CreateTableLikeStmt createTableLikeStmt(String engine) {
        CreateTableLikeStmt stmt = new CreateTableLikeStmt(false,
                new TableRef(QualifiedName.of(Lists.newArrayList("unified", "test_db", "t2")), null, NodePosition.ZERO),
                new TableRef(QualifiedName.of(Lists.newArrayList("unified", "test_db", "t1")), null, NodePosition.ZERO),
                null, null, new HashMap<>(), NodePosition.ZERO);
        CreateTableStmt createTableStmt = new CreateTableStmt(false, true,
                new TableRef(QualifiedName.of(Lists.newArrayList("test_db", "t2")), null, NodePosition.ZERO),
                ImmutableList.of(), engine, null, null, null, null, null, null);
        stmt.setCreateTableStmt(createTableStmt);
        return stmt;
    }

    // CREATE TABLE LIKE is routed by the engine of the replayed DDL, as CREATE TABLE is, instead of reaching the
    // no-op default and reporting success without creating the table.
    @Test
    public void testCreateTableLikeRoutesByEngine() throws Exception {
        CreateTableLikeStmt hiveLike = createTableLikeStmt("hive");
        new Expectations() {
            {
                hiveMetadata.createTableLike(hiveLike);
                times = 1;
            }
        };
        unifiedCatalog().createTableLike(hiveLike);

        assertThrows(StarRocksConnectorException.class,
                () -> unifiedCatalog().createTableLike(createTableLikeStmt("olap")));
    }

    @Test
    public void testCreateTableLikeDefaultIsUnsupported() {
        ConnectorMetadata metadata = new ConnectorMetadata() {
        };
        StarRocksConnectorException e = assertThrows(StarRocksConnectorException.class,
                () -> metadata.createTableLike(createTableLikeStmt("hive")));
        assertTrue(e.getMessage().contains("doesn't support create table like"));
    }
}
