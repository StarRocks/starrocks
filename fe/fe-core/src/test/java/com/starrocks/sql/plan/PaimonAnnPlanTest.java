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

import com.starrocks.catalog.Table;
import com.starrocks.common.VectorIndexParams;
import com.starrocks.connector.GetRemoteFilesParams;
import com.starrocks.connector.RemoteFileInfo;
import com.starrocks.connector.paimon.PaimonGlobalIndexPlanner;
import com.starrocks.connector.paimon.PaimonGlobalIndexPlanner.Metadata;
import com.starrocks.connector.paimon.PaimonGlobalIndexPlanner.Shard;
import com.starrocks.connector.paimon.PaimonGlobalIndexPlanner.TableBinding;
import com.starrocks.connector.paimon.PaimonGlobalIndexRequest;
import com.starrocks.connector.paimon.PaimonScanRangeParams;
import com.starrocks.connector.paimon.PaimonVectorSearchQuery;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.MetadataMgr;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.thrift.TPaimonGlobalIndexRequest;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PaimonAnnPlanTest extends PlanTestBase {
    @Test
    void bindsAnnIntentAtFinalScanPlanning(@TempDir Path directory) throws Exception {
        String catalogName = "paimon_ann_planning";
        String warehouse = directory.toUri().toString();
        var paimonPath = new org.apache.paimon.fs.Path(warehouse);
        try (Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(paimonPath))) {
            catalog.createDatabase("db", true);
            Identifier identifier = Identifier.create("db", "documents");
            catalog.createTable(identifier, Schema.newBuilder()
                    .column("id", DataTypes.INT().notNull())
                    .column("embedding", new ArrayType(false, DataTypes.FLOAT().notNull()))
                    .option("bucket", "-1")
                    .option("data-evolution.enabled", "true")
                    .option("row-tracking.enabled", "true")
                    .build(), false);
            var writer = catalog.getTable(identifier).newBatchWriteBuilder();
            try (var write = writer.newWrite(); var commit = writer.newCommit()) {
                for (int i = 0; i < 12; ++i) {
                    write.write(GenericRow.of(i, new GenericArray(new float[] {i, 2, 3, 4})));
                }
                commit.commit(write.prepareCommit());
            }
        }

        GlobalStateMgr.getCurrentState().getCatalogMgr().createCatalog("paimon", catalogName, "", Map.of(
                "type", "paimon", "paimon.catalog.type", "filesystem", "paimon.catalog.warehouse", warehouse));
        String previousMode = connectContext.getSessionVariable().getPaimonGlobalIndexMode().modeName();
        boolean previousIndexedOnly = connectContext.getSessionVariable().isPaimonAnnIndexedOnly();
        try {
            connectContext.getSessionVariable().setPaimonAnnIndexedOnly(false);
            var scanParams = new AtomicReference<PaimonScanRangeParams>();
            new MockUp<MetadataMgr>() {
                @Mock
                public List<RemoteFileInfo> getRemoteFiles(Invocation invocation, Table table,
                                                          GetRemoteFilesParams params) {
                    if (params instanceof PaimonScanRangeParams finalScan) {
                        scanParams.set(finalScan);
                    }
                    return invocation.proceed(table, params);
                }
            };
            // A shape that would be eligible with an index still uses ordinary planning when none exists.
            connectContext.getSessionVariable().setPaimonGlobalIndexMode("distributed");
            String select = "SELECT id, approx_l2_distance(embedding, CAST([1,2,3,4] AS ARRAY<FLOAT>)) AS score "
                    + "FROM " + catalogName + ".db.documents ";
            String plan = getFragmentPlan(select + "ORDER BY score LIMIT 3 OFFSET 2").toLowerCase(Locale.ROOT);
            var scan = scanParams.get();
            assertNotNull(scan);
            assertNotNull(scan.getVectorSearchQuery());
            assertEquals("embedding", scan.getVectorSearchQuery().columnName());
            assertEquals(List.of(1F, 2F, 3F, 4F), scan.getVectorSearchQuery().queryVector());
            assertEquals(5, scan.getVectorSearchQuery().k());
            assertEquals(-1, scan.getLimit());
            assertTrue(scan.getFieldNames().contains("embedding"));
            assertTrue(plan.contains("approx_l2_distance") && plan.contains("top-n"), plan);

            scanParams.set(null);
            plan = getFragmentPlan(select + "WHERE id > 3 ORDER BY score LIMIT 3").toLowerCase(Locale.ROOT);
            scan = scanParams.get();
            assertNotNull(scan);
            assertNotNull(scan.getVectorSearchQuery());
            assertNotNull(scan.getPredicate());
            assertEquals(3, scan.getVectorSearchQuery().k());
            assertTrue(plan.contains("approx_l2_distance") && plan.contains("top-n"), plan);
            scanParams.set(null);
            String uncastL2 = "SELECT id, approx_l2_distance(embedding, [1.0, 2.0, 3.0, 4.0]) AS score FROM "
                    + catalogName + ".db.documents ORDER BY score LIMIT 3";
            plan = getFragmentPlan(uncastL2).toLowerCase(Locale.ROOT);
            scan = scanParams.get();
            assertNotNull(scan);
            assertNotNull(scan.getVectorSearchQuery());
            assertEquals(VectorIndexParams.MetricsType.L2_DISTANCE, scan.getVectorSearchQuery().metricType());
            assertEquals(List.of(1F, 2F, 3F, 4F), scan.getVectorSearchQuery().queryVector());
            assertEquals(3, scan.getVectorSearchQuery().k());
            assertTrue(plan.contains("approx_l2_distance") && plan.contains("top-n"), plan);

            scanParams.set(null);
            String uncastMixedCosine = "SELECT id, approx_cosine_similarity(embedding, [1, -2.5, 3, 4]) AS score FROM "
                    + catalogName + ".db.documents ORDER BY score DESC LIMIT 3";
            plan = getFragmentPlan(uncastMixedCosine).toLowerCase(Locale.ROOT);
            scan = scanParams.get();
            assertNotNull(scan);
            assertNotNull(scan.getVectorSearchQuery());
            assertEquals(VectorIndexParams.MetricsType.COSINE_SIMILARITY, scan.getVectorSearchQuery().metricType());
            assertEquals(List.of(1F, -2.5F, 3F, 4F), scan.getVectorSearchQuery().queryVector());
            assertEquals(3, scan.getVectorSearchQuery().k());
            assertTrue(plan.contains("approx_cosine_similarity") && plan.contains("top-n"), plan);

            scanParams.set(null);
            String uncastInnerProduct = "SELECT id, approx_inner_product(embedding, [1, -2.5, 3, 4]) AS score FROM "
                    + catalogName + ".db.documents ORDER BY score DESC LIMIT 3 OFFSET 1";
            plan = getFragmentPlan(uncastInnerProduct).toLowerCase(Locale.ROOT);
            scan = scanParams.get();
            assertNotNull(scan);
            assertNotNull(scan.getVectorSearchQuery());
            assertEquals(VectorIndexParams.MetricsType.INNER_PRODUCT, scan.getVectorSearchQuery().metricType());
            assertEquals(List.of(1F, -2.5F, 3F, 4F), scan.getVectorSearchQuery().queryVector());
            assertEquals(4, scan.getVectorSearchQuery().k());
            assertTrue(plan.contains("approx_inner_product") && plan.contains("top-n"), plan);

            scanParams.set(null);
            String preparedStringCast = "SELECT id, CAST(approx_cosine_similarity(embedding, "
                    + "CAST('[1, -2.5, 3, 4]' AS ARRAY<FLOAT>)) AS DOUBLE) AS score FROM "
                    + catalogName + ".db.documents ORDER BY score DESC LIMIT 3";
            plan = getFragmentPlan(preparedStringCast).toLowerCase(Locale.ROOT);
            scan = scanParams.get();
            assertNotNull(scan);
            assertNotNull(scan.getVectorSearchQuery());
            assertEquals(VectorIndexParams.MetricsType.COSINE_SIMILARITY, scan.getVectorSearchQuery().metricType());
            assertEquals(List.of(1F, -2.5F, 3F, 4F), scan.getVectorSearchQuery().queryVector());
            assertEquals(3, scan.getVectorSearchQuery().k());
            assertTrue(plan.contains("approx_cosine_similarity") && plan.contains("top-n"), plan);

            scanParams.set(null);
            String constantExpression = "SELECT id, approx_l2_distance(embedding, "
                    + "CAST([cos(0.0),cos(0.0),cos(0.0),cos(0.0)] AS ARRAY<FLOAT>)) AS score FROM "
                    + catalogName + ".db.documents ORDER BY score LIMIT 1";
            plan = getFragmentPlan(constantExpression).toLowerCase(Locale.ROOT);
            assertNotNull(scanParams.get());
            assertNull(scanParams.get().getVectorSearchQuery());
            assertTrue(plan.contains("approx_l2_distance") && plan.contains("top-n"), plan);

            // An equality predicate removes the first ordering key before the vector rewrite.
            String byDistance = select + "WHERE id = 2 ORDER BY id, score LIMIT 3 OFFSET 2";
            String insert = "INSERT INTO t0(v1, v2) " + byDistance;
            for (String sql : List.of(byDistance, insert)) {
                scanParams.set(null);
                getFragmentPlan(sql);
                assertEquals(5, scanParams.get().getVectorSearchQuery().k());
            }

            // The same SQL may not silently become a full scan under an explicit ANN-only request.
            connectContext.getSessionVariable().setPaimonAnnIndexedOnly(true);
            scanParams.set(null);
            Exception write = assertThrows(Exception.class, () -> getFragmentPlan(insert));
            assertTrue(write.getMessage().contains("read-only ANN queries"), write.getMessage());
            assertNull(scanParams.get());
            Exception noIndex = assertThrows(Exception.class, () -> getFragmentPlan(byDistance));
            assertTrue(noIndex.getMessage().contains("requires an executable ANN request"), noIndex.getMessage());
            assertEquals(5, scanParams.get().getVectorSearchQuery().k());

            // A non-constant primary sort key does not make an ANN request.
            scanParams.set(null);
            getFragmentPlan(select + "ORDER BY id, score LIMIT 3");
            assertNull(scanParams.get().getVectorSearchQuery());

            String table = catalogName + ".db.documents";
            String derived = "SELECT id FROM (%s) s ORDER BY "
                    + "approx_l2_distance(embedding, CAST([1,2,3,4] AS ARRAY<FLOAT>)) LIMIT 3";
            for (String sql : List.of(
                    constantExpression.replace("ORDER BY score", "WHERE id = 2 ORDER BY id, score"),
                    derived.formatted("SELECT id, any_value(embedding) AS embedding FROM " + table + " GROUP BY id"),
                    derived.formatted("SELECT id, first_value(embedding) OVER (ORDER BY id) AS embedding FROM " + table))) {
                scanParams.set(null);
                Exception unsupported = assertThrows(Exception.class, () -> getFragmentPlan(sql));
                assertTrue(unsupported.getMessage().contains("cannot preserve the target ANN search"), unsupported.getMessage());
                assertNull(scanParams.get());
            }
            Exception unrewritten = assertThrows(Exception.class, () -> getFragmentPlan(constantExpression));
            assertTrue(unrewritten.getMessage().contains("paimon_ann_indexed_only"), unrewritten.getMessage());
            Exception secondary = assertThrows(Exception.class,
                    () -> getFragmentPlan(select + "ORDER BY score, id LIMIT 3"));
            assertTrue(secondary.getMessage().contains("paimon_ann_indexed_only"), secondary.getMessage());
            for (String mode : List.of("off", "local")) {
                connectContext.getSessionVariable().setPaimonGlobalIndexMode(mode);
                Exception conflict = assertThrows(Exception.class,
                        () -> getFragmentPlan(select + "ORDER BY score LIMIT 3"));
                assertTrue(conflict.getMessage().contains("paimon_ann_indexed_only"), conflict.getMessage());
                // Only projecting the distance is not an ANN search and must remain unaffected.
                scanParams.set(null);
                getFragmentPlan(select + "LIMIT 3");
                assertNotNull(scanParams.get());
                assertNull(scanParams.get().getVectorSearchQuery());
            }
            connectContext.getSessionVariable().setPaimonAnnIndexedOnly(false);

            // Exercise both SQL planners and metadata lookup, stopping before any BE is scheduled.
            var planned = new AtomicReference<PaimonGlobalIndexRequest>();
            var resolved = new AtomicReference<PaimonGlobalIndexRequest>();
            new MockUp<PaimonGlobalIndexPlanner>() {
                @Mock
                public PaimonGlobalIndexPlanner.ScanPlan plan(
                        FileStoreTable table, long snapshotId, PaimonVectorSearchQuery vector,
                        ScalarOperator predicate, Map<Integer, String> columns, Runnable beforeCoverage,
                        PaimonGlobalIndexPlanner.ScanPolicy policy) {
                    if (vector == null) {
                        return null;
                    }
                    beforeCoverage.run();
                    var request = PaimonGlobalIndexRequest.builder()
                            .withVector(1, vector.columnName(), vector.metricType(), vector.queryVector(), vector.k())
                            .build();
                    planned.set(request);
                    var binding = new TableBinding(table.location().toString(), snapshotId,
                            table.schema().id(), table.schema().timeMillis());
                    return new PaimonGlobalIndexPlanner.ScanPlan(
                            new Metadata(binding, request, List.of(new Shard(0, 0, 11, 100, List.of()))), null);
                }
            };
            new MockUp<PaimonGlobalIndexRequest>() {
                @Mock
                public TPaimonGlobalIndexRequest toBeThrift(Invocation invocation) {
                    resolved.set(invocation.getInvokedInstance());
                    throw new IllegalArgumentException("Simulate unavailable index metadata");
                }
            };
            connectContext.getSessionVariable().setPaimonGlobalIndexMode("auto");
            plan = getFragmentPlan(select + "ORDER BY score LIMIT 7").toLowerCase(Locale.ROOT);
            assertNotNull(planned.get());
            assertSame(planned.get(), resolved.get());
            assertTrue(plan.contains("approx_l2_distance") && plan.contains("top-n"), plan);
            connectContext.getSessionVariable().setPaimonAnnIndexedOnly(true);
            planned.set(null);
            resolved.set(null);
            // The supported shape passes the optimizer guard, but the injected index failure must not fall back.
            assertThrows(Exception.class, () -> getFragmentPlan(select + "ORDER BY score LIMIT 7"));
            assertNotNull(planned.get());
            assertSame(planned.get(), resolved.get());
        } finally {
            connectContext.getSessionVariable().setPaimonGlobalIndexMode(previousMode);
            connectContext.getSessionVariable().setPaimonAnnIndexedOnly(previousIndexedOnly);
            starRocksAssert.dropCatalog(catalogName);
        }
    }
}
