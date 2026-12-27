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

package com.starrocks.sql;

import com.starrocks.common.Config;
import com.starrocks.planner.OlapTableSink;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.InsertStmt;
import com.starrocks.sql.ast.ValuesRelation;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.thrift.TColumn;
import com.starrocks.thrift.TExpr;
import com.starrocks.thrift.TExprNodeType;
import com.starrocks.thrift.TOlapTableSchemaParam;
import com.starrocks.thrift.TPlanNode;
import com.starrocks.type.GeoType;
import com.starrocks.type.GeoTypeDescriptor;
import com.starrocks.type.Type;
import com.starrocks.type.TypeDeserializer;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Collections;
import java.util.List;

import static com.starrocks.type.GeoTypeDescriptor.EdgeAlgorithm.PLANAR;
import static com.starrocks.type.GeoTypeDescriptor.EdgeAlgorithm.SPHERICAL;
import static com.starrocks.type.GeoTypeDescriptor.LogicalType.GEOGRAPHY;
import static com.starrocks.type.GeoTypeDescriptor.LogicalType.GEOMETRY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class InsertPlannerGeoValuesTest {
    private static final String POINT = "0101000000000000000000F03F0000000000000040";
    private static final GeoTypeDescriptor GEOG = new GeoTypeDescriptor(GEOGRAPHY, SPHERICAL, "OGC:CRS84", 4326);
    private static final GeoTypeDescriptor PADDED = new GeoTypeDescriptor(GEOMETRY, PLANAR, "EPSG:03857", 3857);
    private static final List<GeoTypeDescriptor> DEFAULT_DESCRIPTORS =
            List.of(GEOG, GEOG, PADDED, PADDED);
    private static final List<GeoTypeDescriptor> CRS_DESCRIPTORS = List.of(
            GEOG, new GeoTypeDescriptor(GEOMETRY, PLANAR, "EPSG:3857", 3857),
            PADDED, new GeoTypeDescriptor(GEOMETRY, PLANAR, "LOCAL:CITY", null),
            new GeoTypeDescriptor(GEOMETRY, PLANAR, "EPSG:4326", 4326));
    private static final String TABLE_OPTIONS = " DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1"
            + " PROPERTIES('replication_num'='1')";
    private static ConnectContext context;

    @BeforeAll
    static void createTable() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        context = UtFrameUtils.createDefaultCtx();
        boolean oldGate = Config.enable_experimental_geo_table;
        Config.enable_experimental_geo_table = true;
        try {
            new StarRocksAssert(context).withDatabase("geo_values").useDatabase("geo_values").withTable(
                    "CREATE TABLE geo_defaults (id BIGINT NOT NULL,"
                            + " location GEOGRAPHY NULL DEFAULT NULL, location_implicit GEOGRAPHY NULL,"
                            + " shape GEOMETRY('EPSG:03857') NULL DEFAULT NULL,"
                            + " shape_implicit GEOMETRY('EPSG:03857') NULL)" + TABLE_OPTIONS).withTable(
                    "CREATE TABLE geo_crs (id BIGINT NOT NULL, location GEOGRAPHY NULL,"
                            + " projected GEOMETRY('EPSG:3857') NULL, padded GEOMETRY('EpSg:03857') NULL,"
                            + " local_shape GEOMETRY('Local:City') NULL, wgs84 GEOMETRY('EPSG:4326') NULL)"
                            + TABLE_OPTIONS);
        } finally {
            Config.enable_experimental_geo_table = oldGate;
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "VALUES (1, ST_GeogFromText('POINT (1 2)'), NULL, ST_GeomFromText('POINT (3 4)', 'EPSG:03857'), NULL)",
            "VALUES (1, NULL, NULL, ST_GeomFromWKB(UNHEX('" + POINT + "'), 'EPSG:03857'), NULL),"
                    + " (2, ST_GeogFromWKB(UNHEX('" + POINT + "')), NULL, NULL, NULL),"
                    + " (3, ST_GeogFromText('POINT (3 4)'), NULL, NULL, NULL)",
            "VALUES (1, NULL, NULL, NULL, NULL), (2, NULL, NULL, NULL, NULL)",
            "(id, shape) VALUES (1, ST_GeomFromText('POINT (1 2)', 'EPSG:03857')), (2, NULL)"
    })
    void preservesGeoTypesInValuesPlanAndSink(String values) throws Exception {
        ExecPlan plan = UtFrameUtils.getPlanAndFragment(context, "INSERT INTO geo_defaults " + values).second;
        assertGeoSink(plan, DEFAULT_DESCRIPTORS);
    }

    @ParameterizedTest
    @CsvSource({
            "EPSG:3857, EPSG:03857, LOCAL:CITY",
            "epsg:3857, EpSg:03857, local:city"
    })
    void canonicalizesCrsInInsertTypesAndPreservesAstLiteral(String projected, String padded, String local)
            throws Exception {
        List<String> literals = List.of(projected, padded, local);
        String sql = ("INSERT INTO geo_crs (id, location, projected, padded, local_shape) VALUES (1,"
                + " ST_GeogFromText('POINT (1 2)'), ST_GeomFromText('POINT (1000 2000)', '%s'),"
                + " ST_GeomFromWKB(X'%s', '%s'), ST_GeomFromText('POINT (3 4)', '%s'))")
                .formatted(projected, POINT, padded, local);
        InsertStmt insert = assertInstanceOf(InsertStmt.class, UtFrameUtils.parseStmtWithNewParser(sql, context));
        ValuesRelation values = assertInstanceOf(ValuesRelation.class, insert.getQueryStatement().getQueryRelation());
        for (int i = 0; i < CRS_DESCRIPTORS.size(); i++) {
            assertDescriptor(CRS_DESCRIPTORS.get(i), insert.getTargetTable().getBaseSchema().get(i + 1).getType());
        }
        assertDescriptor(GEOG, values.getRow(0).get(1).getType());
        for (int i = 0; i < literals.size(); i++) {
            FunctionCallExpr call = assertInstanceOf(FunctionCallExpr.class, values.getRow(0).get(i + 2));
            assertEquals(literals.get(i), assertInstanceOf(StringLiteral.class, call.getChild(1)).getStringValue());
            assertDescriptor(CRS_DESCRIPTORS.get(i + 1), call.getType());
        }
        assertGeoSink(UtFrameUtils.getPlanAndFragment(context, sql).second, CRS_DESCRIPTORS);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "VALUES (1, DEFAULT, DEFAULT, DEFAULT, DEFAULT), (2, NULL, NULL, NULL, NULL)",
            "(id, location, location_implicit, shape, shape_implicit) VALUES (1, DEFAULT, DEFAULT, DEFAULT, DEFAULT)",
            "(shape_implicit, location_implicit, id, shape, location) VALUES (DEFAULT, DEFAULT, 1, DEFAULT, DEFAULT)"
    })
    void serializesExplicitGeoDefaultsAsTypedNulls(String values) throws Exception {
        ExecPlan plan = UtFrameUtils.getPlanAndFragment(context, "INSERT INTO geo_defaults " + values).second;
        assertGeoSink(plan, DEFAULT_DESCRIPTORS);
        var rows = valuesRows(plan);
        assertTrue(!rows.isEmpty());
        rows.forEach(InsertPlannerGeoValuesTest::assertGeoNullRow);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void plansMixedGeoDefaultsAndConstructors(boolean defaultFirst) throws Exception {
        String defaults = "(1, DEFAULT, DEFAULT, DEFAULT, DEFAULT)";
        String constructors = "(2, ST_GeogFromText('POINT (1 2)'), ST_GeogFromText('POINT (3 4)'),"
                + " ST_GeomFromText('POINT (1000 2000)', 'EpSg:03857'),"
                + " ST_GeomFromText('POINT (3 4)', 'EpSg:03857'))";
        String rows = defaultFirst ? defaults + ", " + constructors : constructors + ", " + defaults;
        String sql = "INSERT INTO geo_defaults VALUES " + rows;
        ExecPlan plan = UtFrameUtils.getPlanAndFragment(context, sql).second;
        assertGeoSink(plan, DEFAULT_DESCRIPTORS);
        var plannedRows = valuesRows(plan);
        assertEquals(2, plannedRows.size());
        assertGeoNullRow(plannedRows.get(defaultFirst ? 0 : 1));

        InsertStmt insert = assertInstanceOf(InsertStmt.class, UtFrameUtils.parseStmtWithNewParser(sql, context));
        var constructorRow = assertInstanceOf(ValuesRelation.class, insert.getQueryStatement().getQueryRelation())
                .getRow(defaultFirst ? 1 : 0);
        for (int slot = 3; slot <= 4; slot++) {
            FunctionCallExpr constructor = assertInstanceOf(FunctionCallExpr.class, constructorRow.get(slot));
            assertEquals("EpSg:03857", assertInstanceOf(StringLiteral.class, constructor.getChild(1)).getStringValue());
            assertDescriptor(PADDED, constructor.getType());
        }
    }

    private static List<List<TExpr>> valuesRows(ExecPlan plan) {
        return plan.getTopFragment().toThrift().getPlan().getNodes().stream()
                .filter(TPlanNode::isSetUnion_node).findFirst().orElseThrow().getUnion_node().getConst_expr_lists();
    }

    private static void assertGeoNullRow(List<TExpr> row) {
        List<GeoTypeDescriptor> nullDescriptors = row.stream().map(expr -> expr.getNodes().get(0))
                .filter(node -> node.getNode_type() == TExprNodeType.NULL_LITERAL)
                .map(node -> assertInstanceOf(GeoType.class, TypeDeserializer.fromThrift(node.getType())))
                .map(GeoType::getGeoDescriptor).toList();
        assertEquals(4, nullDescriptors.size());
        assertEquals(2, Collections.frequency(nullDescriptors, GEOG));
        assertEquals(2, Collections.frequency(nullDescriptors, PADDED));
    }

    @Test
    void rejectsDefaultForRequiredId() {
        SemanticException error = assertThrows(SemanticException.class, () -> UtFrameUtils.getPlanAndFragment(context,
                "INSERT INTO geo_defaults VALUES (DEFAULT, DEFAULT, DEFAULT, DEFAULT, DEFAULT)"));
        assertTrue(error.getMessage().contains("Column has no default value, column=id."), error.getMessage());
    }

    private static void assertGeoSink(ExecPlan plan, List<GeoTypeDescriptor> descriptors) {
        OlapTableSink sink = assertInstanceOf(OlapTableSink.class, plan.getTopFragment().getSink());
        TOlapTableSchemaParam schema = sink.toThrift().getOlap_table_sink().getSchema();
        List<TColumn> columns = schema.getIndexes().get(0).getColumn_param().getColumns();
        for (int i = 0; i < descriptors.size(); i++) {
            int slot = i + 1;
            GeoTypeDescriptor descriptor = descriptors.get(i);
            assertDescriptor(descriptor, plan.getOutputExprs().get(slot).getType());
            assertDescriptor(descriptor, TypeDeserializer.fromThrift(schema.getSlot_descs().get(slot).getSlotType()));
            assertDescriptor(descriptor, TypeDeserializer.fromThrift(columns.get(slot).getType_desc()));
            assertTrue(schema.getSlot_descs().get(slot).isIsNullable());
            assertTrue(columns.get(slot).isIs_allow_null());
        }
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "padded   | ST_GeogFromText('POINT (1 2)')                   | from GEOGRAPHY to GEOMETRY('EPSG:03857')",
            "location | ST_GeomFromText('POINT (1 2)', 'EPSG:03857')     | from GEOMETRY('EPSG:03857') to GEOGRAPHY",
            "padded   | ST_GeomFromText('POINT (1 2)', 'EPSG:4326')      | from GEOMETRY('EPSG:4326') to GEOMETRY('EPSG:03857')",
            "padded   | ST_GeomFromText('POINT (1 2)', 'epsg:3857')      | from GEOMETRY('EPSG:3857') to GEOMETRY('EPSG:03857')",
            "wgs84    | ST_GeomFromText('POINT (1 2)', 'OGC:CRS84')      | from GEOMETRY('OGC:CRS84') to GEOMETRY('EPSG:4326')",
            "local_shape | ST_GeomFromText('POINT (1 2)', 'Local:Other')"
                    + " | from GEOMETRY('LOCAL:OTHER') to GEOMETRY('LOCAL:CITY')",
            "location | CAST('POINT (1 2)' AS VARCHAR)                  | from VARCHAR to GEOGRAPHY",
            "padded   | ST_AsBinary(ST_GeogFromText('POINT (1 2)'))      | from VARBINARY to GEOMETRY('EPSG:03857')"
    })
    void rejectsIncompatibleValues(String column, String value, String message) {
        String sql = "INSERT INTO geo_crs (id, %s) VALUES (1, %s)".formatted(column, value);
        SemanticException error = assertThrows(SemanticException.class, () -> UtFrameUtils.getPlanAndFragment(context, sql));
        assertTrue(error.getMessage().contains(message), error.getMessage());
    }

    private static void assertDescriptor(GeoTypeDescriptor expected, Type type) {
        assertEquals(expected, assertInstanceOf(GeoType.class, type).getGeoDescriptor());
    }
}
