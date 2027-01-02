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
import com.starrocks.common.AnalysisException;
import com.starrocks.connector.MockedMetadataMgr;
import com.starrocks.connector.lance.LanceApiConverter;
import com.starrocks.connector.lance.LanceIndex;
import com.starrocks.connector.lance.LanceMetadata;
import com.starrocks.planner.LanceScanNode;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.analyzer.AstToSQLBuilder;
import com.starrocks.sql.parser.ParsingException;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.thrift.TCloudType;
import com.starrocks.thrift.TPlanNode;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.starrocks.type.IntegerType.INT;

public class LancePlanTest extends PlanTestBase {
    private static final String SEARCH = "VECTOR_SEARCH(table => 'lance_catalog.db1.vectors_indexed', " +
            "vector_column => 'embedding', query_vector => [1.0, -2.0], metric => 'l2', top_k => 3";
    private static final List<String> SEGMENTS = List.of("14f86e9c-6f61-4fd2-8f84-bfa052a97952",
            "b3712325-47e7-4353-8b63-a92885bb6941");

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
                columns, "s3://bucket/vectors", 7, metadata.getCloudConfiguration(), List.of(0L, 2L, 9L));
        metadata.addTable("db1", table);
        var index = new LanceIndex("embedding_idx", "IVF_PQ", List.of("embedding"), "L2", List.of(
                new LanceIndex.Segment(SEGMENTS.get(0), List.of(0L, 2L)),
                new LanceIndex.Segment(SEGMENTS.get(1), List.of(9L))));
        metadata.addTable("db1", new LanceTable(20004, catalogName, "db1", "vectors_indexed",
                List.of(new Column("id", INT), new Column("embedding",
                        LanceApiConverter.parseType("fixed_size_list<float32, 2>"), false)),
                "s3://bucket/indexed", 11, metadata.getCloudConfiguration(), List.of(0L, 2L, 9L), () -> List.of(index)));
        metadata.addTable("db1", new LanceTable(20002, catalogName, "db1", "events",
                columns, "s3://bucket/events", 0, metadata.getCloudConfiguration()));

        metadataMgr.registerMockedMetadata(catalogName, metadata);
    }

    @Test
    public void testVectorSearchArgumentsAndViewReplay() throws Exception {
        String sql = "SELECT v.id, v._score FROM " + SEARCH +
                ", offset => 2, candidate_k => 20, options => '{\"lance.nprobes\":\"8\",\"lance.refine_factor\":2}') v";
        String replay = AstToSQLBuilder.toSQL(UtFrameUtils.parseStmtWithNewParser(sql, connectContext));
        assertContains(replay, "VECTOR_SEARCH(", "lance_catalog.db1.vectors_indexed", "candidate_k");
        for (String query : List.of(sql, replay)) {
            assertContains(getFragmentPlan(query), "Lance ANN: L2, segments=2, candidates per segment=20",
                    "approx_l2_distance", "TOP-N");
            var scan = getExecPlan(query).getScanNodes().get(0);
            var ann = scan.treeToThrift().getNodes().get(0).getHdfs_scan_node().getLance_ann_query();
            Assertions.assertEquals(20, ann.getCandidate_k());
            Assertions.assertEquals(List.of(1.0, -2.0), ann.getQuery_vector());
            Assertions.assertEquals(8, ann.getNprobes());
            Assertions.assertEquals(2, ann.getRefine_factor());
        }
    }

    @Test
    public void testVectorSearchOptionsRemainLocalToEachScan() throws Exception {
        String sql = "SELECT a.id, b._score FROM " + SEARCH + ", offset => 2) AS a JOIN " +
                SEARCH + ", candidate_k => 17) AS b ON a.id = b.id";
        var budgets = getExecPlan(sql).getScanNodes().stream()
                .map(scan -> scan.treeToThrift().getNodes().get(0).getHdfs_scan_node())
                .map(node -> node.getLance_ann_query().getCandidate_k()).sorted().toList();
        Assertions.assertEquals(List.of(5, 17), budgets);
    }

    @Test
    public void testVectorSearchFiltersAndFallback() throws Exception {
        String sql = "SELECT id, _score FROM " + SEARCH + ", candidate_k => 12, filter => id > 2";
        String pre = getFragmentPlan(sql + ", prefilter => TRUE)");
        assertContains(pre, "Lance fragments: 3", "PREDICATES", "TOP-N");
        Assertions.assertFalse(pre.contains("Lance ANN:"), pre);
        String post = getFragmentPlan(sql + ")");
        assertContains(post, "Lance ANN: L2, segments=2, candidates per segment=12", "SELECT", "TOP-N");
        String noIndex = "SELECT * FROM " + SEARCH.replace("vectors_indexed", "vectors_table") + ")";
        assertContains(getFragmentPlan(noIndex.replace("'l2'", "'dot'")), "approx_inner_product", "TOP-N");
        assertContains(getFragmentPlan(noIndex.replace("'l2'", "'cosine'")), "approx_cosine_similarity", "TOP-N");
    }

    @Test
    public void testVectorSearchRejectsInvalidArguments() {
        String sql = "SELECT * FROM " + SEARCH;
        for (String invalid : List.of(sql + ", TOP_K => 4)", sql + ", bad_option => 4)",
                sql + ", offset => -1)", sql + ", offset => 2147483647)", sql + ", candidate_k => 2)",
                sql + ", prefilter => TRUE)", sql + ", filter => 'id > 1')",
                sql + ", options => '{\"lance.nprobes\":0}')", sql + ", options => '{\"unknown\":1}')",
                sql.replace("'l2'", "'unknown'") + ")", sql.replace("vectors_indexed", "x; select 1") + ")",
                sql.replace("[1.0, -2.0]", "[1, NULL]") + ")", sql.replace("top_k => 3", "top_k => 0") + ")")) {
            Assertions.assertThrows(ParsingException.class, () -> SqlParser.parseSingleStatement(invalid, 0), invalid);
        }
        String nonLance = sql.replace("lance_catalog.db1.vectors_indexed", "test.t0") + ")";
        var failure = Assertions.assertThrows(AnalysisException.class,
                () -> UtFrameUtils.parseStmtWithNewParser(nonLance, connectContext));
        assertContains(failure.getMessage(), "VECTOR_SEARCH requires a Lance table");
        String notVector = sql.replace("'embedding'", "'id'") + ")";
        var invalidColumn = Assertions.assertThrows(AnalysisException.class,
                () -> UtFrameUtils.parseStmtWithNewParser(notVector, connectContext));
        assertContains(invalidColumn.getMessage(), "VECTOR_SEARCH requires an ARRAY<FLOAT> vector_column");
    }

    @Test
    public void testAnnScansSegmentsAndKeepsGlobalTopN() throws Exception {
        String sql = "SELECT id, approx_l2_distance(embedding, [1.0, 2.0]) AS score " +
                "FROM lance_catalog.db1.vectors_indexed ORDER BY score LIMIT 2, 3";
        String explain = getFragmentPlan(sql);
        assertContains(explain, "Lance ANN: L2, segments=2, candidates per segment=5", "TOP-N", "approx_l2_distance");
        LanceScanNode scan = (LanceScanNode) getExecPlan(sql).getScanNodes().get(0);
        var query = scan.treeToThrift().getNodes().get(0).getHdfs_scan_node().getLance_ann_query();
        Assertions.assertEquals("embedding", query.getVector_column());
        Assertions.assertEquals(List.of(1.0, 2.0), query.getQuery_vector());
        Assertions.assertEquals(5, query.getCandidate_k());
        Assertions.assertEquals(SEGMENTS, scan.getScanRangeLocations(0).stream()
                .map(r -> new String(r.scan_range.hdfs_scan_range.getLance_split_info(), StandardCharsets.US_ASCII))
                .toList());
    }

    @Test
    public void testUnsupportedAnnFallsBackToAllFragments() throws Exception {
        String sql = "SELECT id FROM lance_catalog.db1.vectors_indexed " +
                "ORDER BY approx_l2_distance(embedding, [1.0, 2.0]) LIMIT 3";
        for (String stmt : List.of(sql.replace("ORDER BY", "WHERE id > 4 ORDER BY"),
                sql.replace("LIMIT", "DESC LIMIT"), sql.replace("LIMIT", ", id LIMIT"),
                sql.replace("approx_l2_distance", "approx_inner_product").replace("LIMIT", "DESC LIMIT"),
                sql.replace("vectors_indexed", "vectors_table"))) {
            String plan = getFragmentPlan(stmt);
            assertContains(plan, "Lance fragments: 3");
            Assertions.assertFalse(plan.contains("Lance ANN:"), plan);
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

        assertContains(plan, "Lance fragments: 3");
        var pair = com.starrocks.utframe.UtFrameUtils.getPlanAndStartScheduling(connectContext, sql);
        List<Long> ids = collectAllScanRangeParams(pair.second).stream()
                .map(params -> params.scan_range.hdfs_scan_range)
                .map(range -> ByteBuffer.wrap(range.getLance_split_info()).getLong())
                .sorted().toList();
        Assertions.assertEquals(List.of(0L, 2L, 9L), ids);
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
            Assertions.assertEquals(3, scan.getScanRangeLocations(0).size());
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
