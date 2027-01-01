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

package com.starrocks.sql.analyzer;

import com.starrocks.alter.AlterMVJobExecutor;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.ColumnId;
import com.starrocks.catalog.MaterializedIndexMeta;
import com.starrocks.catalog.MaterializedIndexMeta.SyncMvState;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.RandomDistributionInfo;
import com.starrocks.catalog.SyncMvDefinitionRecord;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.persist.OriginStatementInfo;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.CreateSyncMVStmt;
import com.starrocks.type.GeoType;
import com.starrocks.type.IntegerType;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class NativeGeoSyncMvTest {
    private static final String DB = "native_geo_sync_mv";
    private static final String CREATE = "CREATE MATERIALIZED VIEW geo_projection AS SELECT ";
    private static ConnectContext ctx;
    private static StarRocksAssert sr;
    private static OlapTable table;

    @BeforeAll
    static void setup() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        ctx = UtFrameUtils.createDefaultCtx();
        sr = new StarRocksAssert(ctx).withDatabase(DB).useDatabase(DB);
        boolean previous = Config.enable_experimental_geo_table;
        try {
            Config.enable_experimental_geo_table = true;
            sr.withTable("CREATE TABLE places (id INT NOT NULL, g GEOGRAPHY, p GEOMETRY('EPSG:03857') NOT NULL, n INT)"
                    + " DUPLICATE KEY(id) PARTITION BY RANGE(id) (PARTITION p1 VALUES LESS THAN ('10'),"
                    + " PARTITION p2 VALUES LESS THAN ('20'))"
                    + " DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES('replication_num'='1')");
            table = (OlapTable) sr.getTable(DB, "places");
        } finally {
            Config.enable_experimental_geo_table = previous;
        }
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            id, g AS aliased FROM places | not supported as synchronous materialized view columns
            id, g, n + 1 AS derived FROM places | require a direct projection
            id, g FROM places WHERE id > 0 | require a direct projection
            id, g FROM places ORDER BY id | require a direct projection
            g, id FROM places | Data type of first column cannot be GEOGRAPHY
            id, [g] AS nested FROM places | not supported as synchronous materialized view columns
            id, ST_GeogFromText(CAST(n AS STRING)) AS derived FROM places | not supported as synchronous materialized view columns
            """)
    void rejectsUnsupportedProjection(String select, String reason) {
        assertTrue(assertThrows(AnalysisException.class,
                () -> UtFrameUtils.parseStmtWithNewParser(CREATE + select, ctx)).getMessage().contains(reason));
    }

    @ParameterizedTest
    @ValueSource(strings = {"PARTITION (p1)", "PARTITION (p1,p2)", "SAMPLE",
            "SAMPLE ('percent'='10','method'='by_page','seed'='1234')", "BEFORE '1234567'"})
    void rejectsRestrictedSourceOnCreateAndRestore(String clause) {
        String sql = CREATE + "id, g FROM places " + clause;
        String reason = "must read the entire base table";
        assertTrue(assertThrows(AnalysisException.class,
                () -> UtFrameUtils.parseStmtWithNewParser(sql, ctx)).getMessage().contains(reason));
        List<Column> schema = List.of(table.getBaseColumn("id"), table.getBaseColumn("g"));
        var restored = CreateSyncMVStmtAnalyzer.resolve(new OriginStatementInfo(sql, 0), null,
                SyncMvDefinitionRecord.capture(0, schema), table.getBaseSchema(), schema, DB);
        assertFalse(restored.isResolvable());
        assertTrue(restored.getError().contains(reason), restored.getError());
    }

    @ParameterizedTest
    @ValueSource(strings = {"PARTITION (p1)", "SAMPLE"})
    void permitsSourceRestrictionsForNonGeoOutput(String clause) throws Exception {
        UtFrameUtils.parseStmtWithNewParser(CREATE + "id, n FROM places " + clause, ctx);
        UtFrameUtils.parseStmtWithNewParser(CREATE + "id, ST_AsText(g) AS wkt FROM places " + clause, ctx);
    }

    @ParameterizedTest
    @ValueSource(strings = {"g", "n"})
    void rejectsTypeChangeAfterAnalysis(String name) throws Exception {
        String sql = CREATE + "id, " + name + " FROM places" + ("n".equals(name) ? " WHERE id > 0" : "");
        var stmt = (CreateSyncMVStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        Column source = table.getBaseColumn(name);
        var original = source.getType();
        try {
            source.setType(original.isGeoType() ? IntegerType.INT : GeoType.createGeographyType("OGC:CRS84"));
            assertTrue(assertThrows(DdlException.class,
                    () -> GlobalStateMgr.getCurrentState().getLocalMetastore().createMaterializedView(stmt))
                    .getMessage().contains("changed type after synchronous materialized view analysis"));
        } finally {
            source.setType(original);
        }
    }

    @Test
    void checksCurrentDistributionAndFlag() throws Exception {
        var stmt = (CreateSyncMVStmt) UtFrameUtils.parseStmtWithNewParser(CREATE + "id, g FROM places", ctx);
        var metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        var distribution = table.getDefaultDistributionInfo();
        boolean previous = Config.enable_experimental_geo_table;
        try {
            Config.enable_experimental_geo_table = true;
            table.setDefaultDistributionInfo(new RandomDistributionInfo(1));
            assertTrue(assertThrows(DdlException.class, () -> metastore.createMaterializedView(stmt))
                    .getMessage().contains("hash-distributed DUPLICATE KEY"));
            table.setDefaultDistributionInfo(distribution);
            Config.enable_experimental_geo_table = false;
            assertTrue(assertThrows(DdlException.class, () -> metastore.createMaterializedView(stmt))
                    .getMessage().contains("enable_experimental_geo_table"));
        } finally {
            table.setDefaultDistributionInfo(distribution);
            Config.enable_experimental_geo_table = previous;
        }
    }

    @Test
    void restoresGeoProjectionAndRejectsIncompatibleMetadata() throws Exception {
        boolean previous = Config.enable_experimental_geo_table;
        try {
            Config.enable_experimental_geo_table = true;
            sr.withMaterializedView(CREATE + "id, p, g FROM places");
            Config.enable_experimental_geo_table = false;
            var meta = table.getIndexMetaByMetaId(table.getIndexMetaIdByName("geo_projection"));
            var restored = table.resolveDetachedSyncMvDefinition(MaterializedIndexMeta.fromProto(meta.toProto()),
                    "geo_projection");
            assertEquals(SyncMvState.NORMAL, restored.getSyncMvStatus().state());
            assertEquals(List.of("id", "p", "g"), restored.getSchema().stream().map(Column::getName).toList());
            for (Column projected : restored.getSchema().subList(1, 3)) {
                Column source = table.getBaseColumn(projected.getName());
                assertEquals(source.toThrift().getType_desc(), projected.toThrift().getType_desc());
                assertEquals(source.getColumnId(), projected.getColumnId());
                assertEquals(source.getUniqueId(), projected.getUniqueId());
                assertEquals(source.isAllowNull(), projected.isAllowNull());
                assertFalse(projected.isKey());
                assertNull(projected.getDefineExpr());
            }

            Column projected = restored.getSchema().get(1);
            Column badCrs = new Column(projected);
            badCrs.setType(GeoType.createGeometryType("EPSG:3857"));
            Column badId = new Column(projected);
            badId.setColumnId(ColumnId.create("different"));
            Column badUid = new Column(projected);
            badUid.setUniqueId(projected.getUniqueId() + 1);
            Column badNullability = new Column(projected);
            badNullability.setIsAllowNull(true);
            for (Column bad : List.of(badCrs, badId, badUid, badNullability)) {
                var corrupt = MaterializedIndexMeta.fromProto(meta.toProto());
                corrupt.setSchema(List.of(restored.getSchema().get(0), bad, restored.getSchema().get(2)));
                assertEquals(SyncMvState.UNRESOLVABLE,
                        table.resolveDetachedSyncMvDefinition(corrupt, "geo_projection").getSyncMvStatus().state());
                corrupt.setSyncMvRecord(null);
                assertEquals(SyncMvState.UNRESOLVABLE,
                        table.resolveDetachedSyncMvDefinition(corrupt, "geo_projection").getSyncMvStatus().state());
            }
            assertThrows(DdlException.class, () -> AlterMVJobExecutor.checkMaterializedViewDefinitionsWithSchema(
                    table, Map.of(table.getBaseIndexMetaId(), List.of(table.getBaseColumn("id"), badUid,
                            table.getBaseColumn("g"), table.getBaseColumn("n"))), "change schema"));
        } finally {
            try {
                sr.dropMaterializedView("geo_projection");
            } finally {
                Config.enable_experimental_geo_table = previous;
            }
        }
    }
}
