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

package com.starrocks.sql.plan;

import com.google.common.collect.ImmutableList;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.LanceTable;
import com.starrocks.connector.MockedMetadataMgr;
import com.starrocks.connector.lance.LanceApiConverter;
import com.starrocks.connector.lance.LanceMetadata;
import com.starrocks.planner.LanceScanNode;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.thrift.TCloudType;
import com.starrocks.thrift.TPlanNode;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.starrocks.type.IntegerType.INT;

public class LancePlanTest extends PlanTestBase {

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();

        // 1. Create a mocked catalog
        String catalogName = "lance_catalog";
        Map<String, String> properties = new HashMap<>();
        properties.put("type", "lance");
        properties.put("lance.namespace.root_database", "bootstrap_db");
        properties.put("lance.catalog.warehouse", "s3://bucket/");
        properties.put("aws.s3.access_key", "test-access");
        properties.put("aws.s3.secret_key", "test-secret");
        properties.put("aws.s3.session_token", "test-session");
        properties.put("aws.s3.region", "us-east-1");
        GlobalStateMgr.getCurrentState().getCatalogMgr().createCatalog("lance", catalogName, "", properties);

        // 2. Wrap it with mocked metadata manager
        GlobalStateMgr gsmMgr = connectContext.getGlobalStateMgr();
        MockedMetadataMgr metadataMgr = new MockedMetadataMgr(gsmMgr.getLocalMetastore(), gsmMgr.getConnectorMgr());
        gsmMgr.setMetadataMgr(metadataMgr);

        // 3. Setup a mock Lance metadata with db & tables
        LanceMetadata metadata = new LanceMetadata(catalogName, properties);
        metadata.addTable("bootstrap_db", new LanceTable(20003, catalogName, "bootstrap_db", "nullable_rows", List.of(
                new Column("id", com.starrocks.type.IntegerType.BIGINT, true),
                new Column("label", com.starrocks.type.VarcharType.VARCHAR, true)), "s3://bucket/nullable_rows", 0,
                metadata.getCloudConfiguration()));
        Database db = new Database(10001, "db1");
        metadata.addDatabase(db);

        List<Column> columns = ImmutableList.of(
                new Column("id", INT),
                new Column("embedding", LanceApiConverter.parseType("fixed_size_list<float32, 128>"))
        );
        LanceTable table = new LanceTable(20001, catalogName, "db1", "vectors_table",
                columns, "s3://bucket/vectors", 7, metadata.getCloudConfiguration());
        metadata.addTable("db1", table);
        metadata.addTable("db1", new LanceTable(20002, catalogName, "db1", "events",
                columns, "s3://bucket/events", 0, metadata.getCloudConfiguration()));
        metadata.addTable("db1", new LanceTable(20004, catalogName, "db1", "reserved_name",
                List.of(new Column("id", INT), columns.get(1), new Column("_rowid", INT)),
                "s3://bucket/reserved_name", 7, metadata.getCloudConfiguration()));

        metadataMgr.registerMockedMetadata(catalogName, metadata);
    }

    @Test
    public void testLanceLookupRequiresOptInAndPinnedVersion() throws Exception {
        var session = connectContext.getSessionVariable();
        boolean oldGlobal = session.isEnableGlobalLateMaterialization();
        boolean oldLance = session.isEnableLanceLateMaterialization();
        String query = "SELECT embedding FROM lance_catalog.db1.%s WHERE id > 0 ORDER BY id LIMIT 3";
        try {
            session.setEnableGlobalLateMaterialization(true);
            session.setEnableLanceLateMaterialization(false);
            Assertions.assertFalse(getFragmentPlan(query.formatted("vectors_table")).contains("Lance row ID lookup"));
            session.setEnableLanceLateMaterialization(true);
            Assertions.assertFalse(getFragmentPlan(query.formatted("events")).contains("Lance row ID lookup"));
            Assertions.assertFalse(getFragmentPlan(query.formatted("reserved_name")).contains("Lance row ID lookup"));
            String sql = query.formatted("vectors_table");
            assertContains(getFragmentPlan(sql), "Lance row ID lookup", ":FETCH", "embedding");
            ExecPlan plan = getExecPlan(sql);
            LanceScanNode scan = (LanceScanNode) plan.getScanNodes().get(0);
            Assertions.assertTrue(scan.treeToThrift().getNodes().get(0).getHdfs_scan_node()
                    .isEnable_global_late_materialization());
            var names = scan.getDesc().getSlots().stream().map(slot -> slot.getColumn().getName()).toList();
            Assertions.assertEquals(List.of("_row_source_id", "_rowid", "id"), names.stream().sorted().toList());
            session.setEnableGlobalLateMaterialization(false);
            Assertions.assertFalse(getFragmentPlan(sql).contains("Lance row ID lookup"));
        } finally {
            session.setEnableGlobalLateMaterialization(oldGlobal);
            session.setEnableLanceLateMaterialization(oldLance);
        }
    }

    @Test
    public void testDatasetNullableColumnsRetainNullPredicates() throws Exception {
        String table = "lance_catalog.bootstrap_db.nullable_rows";
        String isNull = getFragmentPlan("SELECT id FROM " + table + " WHERE label IS NULL");
        assertContains(isNull, "LanceScanNode", "label IS NULL");
        Assertions.assertFalse(isNull.contains("EMPTYSET"));
        String isNotNull = getFragmentPlan("SELECT id FROM " + table + " WHERE label IS NOT NULL");
        assertContains(isNotNull, "LanceScanNode", "label IS NOT NULL");
    }

    @Test
    public void testPlannedSlotsPreserveDeclaredNullability() throws Exception {
        for (String table : List.of("lance_catalog.db1.vectors_table", "lance_catalog.bootstrap_db.nullable_rows")) {
            ExecPlan plan = getExecPlan("SELECT id FROM " + table);
            com.starrocks.planner.SlotDescriptor slot = plan.getScanNodes().get(0).getDesc().getSlots().get(0);
            boolean nullable = table.endsWith("nullable_rows");
            Assertions.assertEquals(nullable, slot.getIsNullable());
            Assertions.assertEquals(nullable, slot.toThrift().isIsNullable());
        }
    }

    @Test
    public void testConfiguredNullableColumnCountRetainsArgument() throws Exception {
        String plan = getFragmentPlan("SELECT COUNT(label) FROM lance_catalog.bootstrap_db.nullable_rows");
        assertContains(plan, "LanceScanNode", "count(2: label)");
    }

    @Test
    public void testSelectAll() throws Exception {
        String sql = "SELECT * FROM lance_catalog.db1.vectors_table";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "LanceScanNode");
        assertContains(plan, "TABLE: vectors_table");

        // A single whole-dataset range reads every fragment; the dataset URI is in the table descriptor.
        com.starrocks.common.Pair<String, com.starrocks.qe.DefaultCoordinator> pair =
                com.starrocks.utframe.UtFrameUtils.getPlanAndStartScheduling(connectContext, sql);
        java.util.List<com.starrocks.thrift.TScanRangeParams> tScanRangeLocationsList =
                collectAllScanRangeParams(pair.second);
        org.junit.jupiter.api.Assertions.assertFalse(tScanRangeLocationsList.isEmpty());
        com.starrocks.thrift.THdfsScanRange hdfsScanRange = tScanRangeLocationsList.get(0).scan_range.hdfs_scan_range;
        org.junit.jupiter.api.Assertions.assertFalse(hdfsScanRange.isSetDeprecated_use_lance_jni_reader());
        org.junit.jupiter.api.Assertions.assertFalse(hdfsScanRange.isSetLance_split_info());
    }

    @Test
    public void testSelectWithPredicate() throws Exception {
        String sql = "SELECT id, embedding FROM lance_catalog.db1.vectors_table WHERE id > 10";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "LanceScanNode");
        assertContains(plan, "TABLE: vectors_table");
        assertContains(plan, "PREDICATES: 1: id > 10");
    }
    @Test
    public void testProjectionPredicateAndCatalogCredentialsReachThrift() throws Exception {
        ExecPlan plan = getExecPlan("SELECT id FROM lance_catalog.db1.vectors_table WHERE id > 10 LIMIT 3");
        LanceScanNode scan = (LanceScanNode) plan.getScanNodes().get(0);
        Assertions.assertEquals(1, scan.getDesc().getSlots().size());
        Assertions.assertEquals("id", scan.getDesc().getSlots().get(0).getColumn().getName());
        Assertions.assertFalse(scan.getDesc().getSlots().get(0).getIsNullable());
        Assertions.assertFalse(scan.getDesc().getSlots().get(0).toThrift().isIsNullable());
        TPlanNode thrift = scan.treeToThrift().getNodes().get(0);
        Assertions.assertEquals(1, thrift.getConjunctsSize());
        Assertions.assertEquals(3, thrift.getLimit());
        Assertions.assertEquals(TCloudType.AWS, thrift.getHdfs_scan_node().getCloud_configuration().getCloud_type());
        Map<String, String> cloud = thrift.getHdfs_scan_node().getCloud_configuration().getCloud_properties();
        Assertions.assertEquals("test-access", cloud.get("aws.s3.access_key"));
        Assertions.assertEquals("test-secret", cloud.get("aws.s3.secret_key"));
        Assertions.assertEquals("test-session", cloud.get("aws.s3.session_token"));
        Assertions.assertFalse(getFragmentPlan("SELECT id FROM lance_catalog.db1.vectors_table").contains("test-secret"));
    }

    @Test
    public void testSelfJoinUsesOnePinnedTableDescriptor() throws Exception {
        ExecPlan plan = getExecPlan("SELECT a.id AS left_id, b.id AS right_id FROM lance_catalog.db1.vectors_table a "
                + "JOIN lance_catalog.db1.vectors_table b ON a.id = b.id");
        Assertions.assertEquals(2, plan.getScanNodes().size());
        for (com.starrocks.planner.ScanNode scan : plan.getScanNodes()) {
            LanceTable table = (LanceTable) scan.getDesc().getTable();
            Assertions.assertEquals(7, table.getDatasetVersion());
        }
        List<com.starrocks.thrift.TTableDescriptor> tables = plan.getDescTbl().toThrift().getTableDescriptors();
        Assertions.assertEquals(1, tables.size());
        Assertions.assertEquals(7, tables.get(0).getLanceTable().getLance_dataset_version());
    }

    @Test
    public void testJoinAndAggregationRetainBothScans() throws Exception {
        ExecPlan plan = getExecPlan("SELECT a.id, count(*) FROM lance_catalog.db1.vectors_table a "
                + "JOIN lance_catalog.db1.events b ON a.id = b.id WHERE a.id > 10 GROUP BY a.id");
        Assertions.assertEquals(2, plan.getScanNodes().size());
        for (com.starrocks.planner.ScanNode scan : plan.getScanNodes()) {
            Assertions.assertInstanceOf(LanceScanNode.class, scan);
            Assertions.assertEquals(1, scan.getDesc().getSlots().size());
            Assertions.assertFalse(scan.treeToThrift().getNodes().get(0).getConjuncts().isEmpty());
        }
    }

}
