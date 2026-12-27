// Copyright 2021-present StarRocks, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package com.starrocks.sql.analyzer;

import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.expression.CastExpr;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.type.ArrayType;
import com.starrocks.type.GeoType;
import com.starrocks.type.GeoTypeDescriptor;
import com.starrocks.type.IntegerType;
import com.starrocks.type.MapType;
import com.starrocks.type.PrimitiveType;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;

import static com.starrocks.type.GeoTypeDescriptor.EdgeAlgorithm.PLANAR;
import static com.starrocks.type.GeoTypeDescriptor.EdgeAlgorithm.SPHERICAL;
import static com.starrocks.type.GeoTypeDescriptor.LogicalType.GEOGRAPHY;
import static com.starrocks.type.GeoTypeDescriptor.LogicalType.GEOMETRY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

class GeoTypeSqlTest {
    @BeforeAll
    static void setUp() throws Exception {
        AnalyzeTestUtil.init();
    }

    @Test
    void identityCastsKeepTheCompleteDescriptor() {
        checkIdentity("GEOGRAPHY", "ST_GeogFromText('POINT (1 2)')", PrimitiveType.GEOGRAPHY,
                new GeoTypeDescriptor(GEOGRAPHY, SPHERICAL, "OGC:CRS84", 4326));
        checkIdentity("GEOMETRY('EPSG:3857')", "ST_GeomFromText('POINT (1 2)', 'EPSG:3857')", PrimitiveType.GEOMETRY,
                new GeoTypeDescriptor(GEOMETRY, PLANAR, "EPSG:3857", 3857));
        checkIdentity("GEOMETRY('EPSG:03857')", "ST_GeomFromText('POINT (1 2)', 'EPSG:03857')", PrimitiveType.GEOMETRY,
                new GeoTypeDescriptor(GEOMETRY, PLANAR, "EPSG:03857", 3857));
        checkIdentity("GEOMETRY('LOCAL:CITY')", "ST_GeomFromText('POINT (1 2)', 'local:city')", PrimitiveType.GEOMETRY,
                new GeoTypeDescriptor(GEOMETRY, PLANAR, "LOCAL:CITY", null));
        String escapedType = "GEOMETRY('LOCAL:BOB''S\\\\GRID')";
        checkIdentity(escapedType, "CAST(NULL AS " + escapedType + ")", PrimitiveType.GEOMETRY,
                new GeoTypeDescriptor(GEOMETRY, PLANAR, "LOCAL:BOB'S\\GRID", null));
    }

    private static void checkIdentity(String typeSql, String value, PrimitiveType primitive, GeoTypeDescriptor expected) {
        QueryStatement query = analyze("SELECT CAST(" + value + " AS " + typeSql + ") AS g");
        String sql = AstToSQLBuilder.toSQL(query);
        assertTrue(sql.contains(" AS " + typeSql + ")"), sql);
        for (QueryStatement statement : List.of(query, analyze(sql))) {
            CastExpr cast = assertInstanceOf(CastExpr.class, result(statement));
            GeoType type = assertInstanceOf(GeoType.class, cast.getType());
            assertEquals(primitive, type.getPrimitiveType());
            assertEquals(expected, type.getGeoDescriptor());
            assertEquals(typeSql, type.toSql());
            assertEquals(type, cast.getChild(0).getType());
        }
    }

    @Test
    void inferredGeometryArrayCanBeParsedAfterRendering() {
        QueryStatement query = analyze("SELECT cardinality([ST_GeomFromText('POINT (1 2)', 'EPSG:3857')]) AS n");
        String sql = AstToSQLBuilder.toSQL(query);
        assertTrue(sql.contains("ARRAY<GEOMETRY('EPSG:3857')>["), sql);
        for (QueryStatement statement : List.of(query, analyze(sql))) {
            ArrayType type = assertInstanceOf(ArrayType.class, result(statement).getChild(0).getType());
            GeoType item = assertInstanceOf(GeoType.class, type.getItemType());
            assertEquals(new GeoTypeDescriptor(GEOMETRY, PLANAR, "EPSG:3857", 3857), item.getGeoDescriptor());
        }
    }

    @Test
    void typedContainersKeepTheirGeoLeaves() {
        ArrayType expected = new ArrayType(GeoType.createGeographyType("OGC:CRS84"));
        for (String array : List.of("ARRAY<GEOGRAPHY>[]", "ARRAY<GEOGRAPHY>[NULL]")) {
            QueryStatement query = analyze("SELECT " + array + " AS a");
            assertEquals(expected, result(query).getType());
            assertEquals(expected, result(analyze(AstToSQLBuilder.toSQL(query))).getType());
        }
        for (String expression : List.of("MAP<INT, GEOMETRY('Local:City')>{}",
                "MAP<INT, GEOMETRY('Local:City')>{1:NULL}",
                "CAST(NULL AS STRUCT<g GEOMETRY('EpSg:03857')>)")) {
            QueryStatement query = analyze("SELECT " + expression + " AS v");
            String sql = AstToSQLBuilder.toSQL(query);
            assertTrue(sql.contains("GEOMETRY("), sql);
            assertEquals(result(query).getType(), result(analyze(sql)).getType(), sql);
        }
    }

    @Test
    void typedGeometryArraysRoundTripWithDeclaredCrs() {
        String typeSql = "ARRAY<GEOMETRY('EPSG:03857')>";
        GeoTypeDescriptor expected = new GeoTypeDescriptor(GEOMETRY, PLANAR, "EPSG:03857", 3857);
        for (String elements : List.of("[]", "[NULL]")) {
            QueryStatement query = analyze("SELECT ARRAY<GEOMETRY('EpSg:03857')>" + elements + " AS a");
            String sql = AstToSQLBuilder.toSQL(query);
            assertTrue(sql.contains(typeSql + "["), sql);
            for (QueryStatement statement : List.of(query, analyze(sql))) {
                ArrayType type = assertInstanceOf(ArrayType.class, result(statement).getType());
                GeoType item = assertInstanceOf(GeoType.class, type.getItemType());
                assertEquals(expected, item.getGeoDescriptor(), sql);
            }
        }
    }

    @Test
    void emptyTypedGeographyMapRoundTripsWithDeclaredTypes() {
        QueryStatement query = analyze("SELECT MAP<INT, GEOGRAPHY>{} AS m");
        String sql = AstToSQLBuilder.toSQL(query);
        GeoTypeDescriptor expected = new GeoTypeDescriptor(GEOGRAPHY, SPHERICAL, "OGC:CRS84", 4326);
        for (QueryStatement statement : List.of(query, analyze(sql))) {
            MapType type = assertInstanceOf(MapType.class, result(statement).getType());
            assertEquals(IntegerType.INT, type.getKeyType(), sql);
            GeoType value = assertInstanceOf(GeoType.class, type.getValueType());
            assertEquals(expected, value.getGeoDescriptor(), sql);
        }
    }

    @Test
    void geometryConstructorsPreserveCrsLiteralAfterRendering() {
        record CrsCase(String literal, String canonical, Integer srid) {
        }
        List<CrsCase> cases = List.of(new CrsCase("EpSg:03857", "EPSG:03857", 3857),
                new CrsCase("Local:City", "LOCAL:CITY", null));
        List<String> constructors = List.of("ST_GeomFromText('POINT (1 2)', '%s')",
                "ST_GeomFromWKB(X'0101000000000000000000F03F0000000000000040', '%s')");
        for (CrsCase crs : cases) {
            for (String constructor : constructors) {
                QueryStatement query = analyze("SELECT " + constructor.formatted(crs.literal()));
                String sql = AstToSQLBuilder.toSQL(query);
                assertTrue(sql.contains("'" + crs.literal() + "'"), sql);
                for (QueryStatement statement : List.of(query, analyze(sql))) {
                    FunctionCallExpr call = assertInstanceOf(FunctionCallExpr.class, result(statement));
                    StringLiteral literal = assertInstanceOf(StringLiteral.class, call.getChild(1));
                    assertEquals(crs.literal(), literal.getStringValue(), sql);
                    GeoType type = assertInstanceOf(GeoType.class, call.getType());
                    assertEquals("GEOMETRY('" + crs.canonical() + "')", type.toSql(), sql);
                    assertEquals(crs.srid(), type.getGeoDescriptor().srid(), sql);
                    assertEquals(type, call.getFn().getReturnType(), sql);
                }
            }
        }
    }

    @Test
    void compatibleCrsArgumentsUseOneCanonicalTypeAfterRendering() {
        String first = "ST_GeomFromText('POINT (0 0)', 'EPSG:03857')";
        String second = "ST_GeomFromText('POINT (3 4)', 'EpSg:03857')";
        QueryStatement query = analyze("SELECT ST_Distance(" + first + ", " + second + ")");
        for (QueryStatement statement : List.of(query, analyze(AstToSQLBuilder.toSQL(query)))) {
            FunctionCallExpr distance = assertInstanceOf(FunctionCallExpr.class, result(statement));
            assertEquals("GEOMETRY('EPSG:03857')", distance.getChild(0).getType().toSql());
            assertEquals(distance.getChild(0).getType(), distance.getChild(1).getType());
            assertEquals(distance.getChild(0).getType(), distance.getFn().getArgs()[0]);
            assertEquals(distance.getChild(1).getType(), distance.getFn().getArgs()[1]);
        }
    }

    @Test
    void incompatibleCrsArgumentsRejectEqualSrids() {
        AnalyzeTestUtil.analyzeFail("SELECT ST_Distance(ST_GeomFromText('POINT (0 0)', 'EPSG:3857'), " +
                "ST_GeomFromText('POINT (3 4)', 'epsg:03857'))", "No matching function with signature: st_distance");
    }

    @Test
    void geoTypeNamesRemainIdentifiers() {
        analyze("SELECT geometry.geography AS geometry, geography FROM (SELECT 1 AS geography) geometry");
        AnalyzeTestUtil.analyzeSuccess("CREATE TABLE geography (geometry INT) DISTRIBUTED BY HASH(geometry) BUCKETS 1");
    }

    @Test
    void rejectsUnsupportedTypeSyntaxAndCasts() {
        AnalyzeTestUtil.analyzeFail("SELECT CAST(NULL AS GEOMETRY(''))", "GEOMETRY requires a non-empty CRS");
        AnalyzeTestUtil.analyzeFail("SELECT CAST(NULL AS GEOMETRY)");
        AnalyzeTestUtil.analyzeFail("SELECT CAST(NULL AS GEOGRAPHY('OGC:CRS84'))");
        AnalyzeTestUtil.analyzeFail("SELECT MAP<GEOGRAPHY, INT>{}", "for map's key");
        String geometry = "ST_GeomFromText('POINT (1 2)', 'EPSG:3857')";
        for (String cast : List.of("CAST('POINT (1 2)' AS GEOGRAPHY)",
                "CAST(X'00' AS GEOMETRY('EPSG:3857'))",
                "CAST(" + geometry + " AS VARBINARY)", "CAST(" + geometry + " AS GEOGRAPHY)",
                "CAST(" + geometry + " AS GEOMETRY('EPSG:03857'))")) {
            AnalyzeTestUtil.analyzeFail("SELECT " + cast, "Invalid type cast");
        }
    }

    @Test
    void nativeTableColumnsStillRejectGeoTypes() {
        String error = "Unsupported data type";
        for (String type : List.of("GEOGRAPHY", "GEOMETRY('EPSG:3857')", "ARRAY<GEOMETRY('EPSG:3857')>")) {
            AnalyzeTestUtil.analyzeFail("CREATE TABLE geo_ddl (id INT, g " + type +
                    ") DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1", error);
            AnalyzeTestUtil.analyzeFail("ALTER TABLE t0 ADD COLUMN g " + type, error);
            AnalyzeTestUtil.analyzeFail("ALTER TABLE t0 MODIFY COLUMN v1 " + type, error);
            AnalyzeTestUtil.analyzeFail("CREATE TABLE geo_ctas AS SELECT CAST(NULL AS " + type + ") AS g", error);
        }
    }

    private static QueryStatement analyze(String sql) {
        return (QueryStatement) AnalyzeTestUtil.analyzeWithoutTestView(sql);
    }

    private static Expr result(QueryStatement statement) {
        return statement.getQueryRelation().getOutputExpression().get(0);
    }
}
