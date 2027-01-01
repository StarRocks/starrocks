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

import com.starrocks.catalog.AggregateFunction;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.sql.ast.QueryRelation;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.expression.AnalyticExpr;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprToSql;
import com.starrocks.sql.ast.expression.FloatLiteral;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.type.ArrayType;
import com.starrocks.type.GeoType;
import com.starrocks.type.GeoTypeDescriptor;
import com.starrocks.type.IntegerType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.ScalarType;
import com.starrocks.type.Type;
import com.starrocks.type.VarbinaryType;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeFail;
import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeSuccess;
import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeWithoutTestView;
import static com.starrocks.sql.analyzer.AnalyzeTestUtil.getConnectContext;

public class AnalyzeFunctionTest {
    private static final ScalarType CRS84_GEOGRAPHY = GeoType.createGeographyType("OGC:CRS84");

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        AnalyzeTestUtil.init();
    }

    @Test
    public void testFunctionWithoutDb() {
        StarRocksAssert starRocksAssert = AnalyzeTestUtil.getStarRocksAssert();
        starRocksAssert.withoutUseDatabase();
        analyzeFail("select query_idx()", "No matching function with signature: query_idx()");
        starRocksAssert.useDatabase(AnalyzeTestUtil.getDbName());
    }

    @Test
    public void testSingle() {
        analyzeFail("select sum() from t0", "No matching function with signature: sum()");
        analyzeFail("select now(*) from t0");

        analyzeSuccess("SHOW FULL BUILTIN FUNCTIONS FROM `testDb1` LIKE '%year%'");
    }

    @Test
    public void testNativeGeographySqlBoundary() {
        QueryRelation relation = ((QueryStatement) analyzeSuccess(
                "select ST_GeogFromText('POINT (1 2)')")).getQueryRelation();
        Assertions.assertEquals(CRS84_GEOGRAPHY,
                ((SelectRelation) relation).getOutputExpression().get(0).getType());

        analyzeSuccess("select ST_AsText(ST_GeogFromText('POINT EMPTY'))");
        analyzeSuccess("select ST_AsWKT(ST_GeogFromText('LINESTRING (1 2, 3 4)', 4326))");
        analyzeSuccess("select ST_AsBinary(ST_GeogFromWKB(ST_AsWKB(ST_GeogFromText('POINT (1 2)'))))");
        analyzeSuccess("select ST_X(ST_GeogFromText('POINT (1 2)'))");
        analyzeSuccess("select ST_Y(ST_GeogFromText('POINT (1 2)'))");
        analyzeSuccess("select ST_GeometryType(ST_GeogFromText('POLYGON ((0 0, 0 1, 1 1, 0 0))'))");
        analyzeSuccess("select ST_Distance(ST_GeogFromText('POINT (0 0)'), ST_GeogFromText('POINT (1 1)'))");
        analyzeFail("select ST_Distance('POINT (0 0)', 'POINT (1 1)')",
                "No matching function with signature: st_distance(varchar, varchar)");

    }

    @Test
    public void testNativeGeometrySqlBoundary() {
        QueryRelation relation = ((QueryStatement) analyzeSuccess(
                "select ST_GeomFromText('POINT (1000000 2000000)', 'EPSG:3857')")).getQueryRelation();
        ScalarType type = (ScalarType) ((SelectRelation) relation).getOutputExpression().get(0).getType();
        Assertions.assertEquals(PrimitiveType.GEOMETRY, type.getPrimitiveType());
        Assertions.assertEquals(GeoTypeDescriptor.geometry("EPSG:3857"), type.getGeoDescriptor());

        analyzeSuccess("select ST_AsText(ST_GeomFromText('POINT EMPTY', 'EPSG:3857'))");
        analyzeSuccess("select ST_AsWKT(ST_GeomFromText('LINESTRING (1 2, 3 4)', 'custom:local'))");
        analyzeSuccess("select ST_AsText(ST_GeomFromWKB(" +
                "ST_AsWKB(ST_GeomFromText('POINT (1 2)', 'EPSG:3857')), 'EPSG:3857'))");

        QueryRelation legacy = ((QueryStatement) analyzeSuccess(
                "select ST_GeomFromText('POINT (1 2)')")).getQueryRelation();
        Assertions.assertTrue(((SelectRelation) legacy).getOutputExpression().get(0).getType().isVarchar());

        analyzeFail("select ST_GeomFromText('POINT (1 2)', '')", "requires CRS to be a non-empty string literal");
        analyzeFail("select ST_GeomFromText('POINT (1 2)', concat('EPSG:', '3857'))",
                "requires CRS to be a non-empty string literal");
        analyzeFail("select ST_GeomFromWKB(cast('x' as varbinary))",
                "No matching function with signature: st_geomfromwkb(varbinary)");
    }

    @Test
    public void testScalarGeoOperations() {
        for (String constructor : List.of("ST_GeogFromText(%s)", "ST_GeomFromText(%s, 'EPSG:3857')")) {
            String type = constructor.contains("Geog") ? "GEOGRAPHY" : "GEOMETRY('EPSG:3857')";
            for (String wkt : List.of("'POINT (1 2)'", "'POINT EMPTY'", "NULL", "if(v1 IS NULL, NULL, 'POINT (1 2)')")) {
                String source = " from (select " + String.format(constructor, wkt) + " g, v1 id from t0) t";
                for (String operator : List.of("=", "<=>", "<", "!=", ">", "<=", ">=")) {
                    analyzeFail("select g " + operator + " g" + source,
                            "Column type " + type + " does not support binary predicate operation with type " + type);
                }
                analyzeFail("select g between g and g" + source,
                        "between predicate type " + type + " with type INVALID_TYPE is invalid");
                analyzeFail("select g in (g)" + source,
                        "The input types (" + type + "," + type + ") of in predict are not compatible");
                analyzeFail("select case when g then 1 else 0 end" + source,
                        "Invalid when type cast " + type + " to boolean");
                analyzeFail("select case g when g then 1 else 0 end" + source,
                        "Invalid when type cast " + type + " to INVALID_TYPE");
                analyzeFail("select id" + source + " where g in (select " +
                        String.format(constructor, "'POINT (1 2)'") + ")",
                        "The input types (" + type + "," + type + ") of in predict are not compatible");
                for (String setOp : List.of("union distinct", "intersect", "except")) {
                    analyzeFail("select g" + source + " " + setOp + " select g" + source,
                            type + " not support set operation");
                    analyzeFail("select NULL " + setOp + " select g" + source, type + " not support set operation");
                    analyzeFail("select g" + source + " " + setOp + " select NULL", type + " not support set operation");
                }
                for (String expr : List.of("case when id=1 then g end", "case when id=1 then NULL else g end",
                        "case when true then g else g end")) {
                    analyzeFail("select ST_AsText(" + expr + ")" + source,
                            "Invalid then type cast " + type + " to INVALID_TYPE");
                }
                for (String format : List.of("CSV", "PARQUET")) {
                    analyzeFail("select g" + source + " into outfile 'file:///tmp/scalar_geo_' format as " + format,
                            "Type " + type + " is not supported for " + format + " outfile");
                }
                analyzeSuccess("select case when id=1 then ST_AsText(g) else NULL end" + source);
                analyzeSuccess("select ST_AsText(g), ST_AsBinary(g), g IS NULL" + source);
                analyzeSuccess("select ST_AsText(g) from (select g" + source + " union all select g" + source + ") u");
            }
        }
        analyzeSuccess("select ST_GeomFromText('POINT (1 2)') = ST_GeomFromText('POINT (1 2)')");
    }

    @Test
    public void testNativeGeometryInitialFunctions() {
        analyzeSuccess("select ST_X(ST_GeomFromText('POINT (1 2)', 'EPSG:3857'))");
        analyzeSuccess("select ST_Y(ST_GeomFromText('POINT (1 2)', 'EPSG:3857'))");
        analyzeSuccess("select ST_GeometryType(" +
                "ST_GeomFromText('GEOMETRYCOLLECTION (POINT (1 2))', 'EPSG:3857'))");
        analyzeSuccess("select ST_Distance(" +
                "ST_GeomFromText('POINT (0 0)', 'EPSG:3857'), " +
                "ST_GeomFromText('POINT (3 4)', 'EPSG:3857'))");

        analyzeFail("select ST_Distance(" +
                        "ST_GeomFromText('POINT (0 0)', 'EPSG:3857'), " +
                        "ST_GeogFromText('POINT (3 4)'))",
                "No matching function with signature: st_distance");
    }

    @Test
    public void testNativeGeoStructAdmission() {
        for (String geo : List.of("ST_GeogFromText('POINT (1 2)')",
                "ST_GeomFromText('POINT (1 2)', 'EPSG:3857')")) {
            analyzeSuccess("select row(" + geo + ")");
            analyzeSuccess("select ST_AsText(row(" + geo + ").col1)");
            analyzeSuccess("select named_struct('g', " + geo + ")");
            analyzeSuccess("select row(named_struct('g', " + geo + "))");
            analyzeSuccess("select named_struct('g', row(" + geo + "))");
            analyzeSuccess("select row(ST_AsText(" + geo + "))");
        }
        analyzeSuccess("select row(1, NULL, 'a')");
        analyzeSuccess("select named_struct('i', 1, 'n', NULL)");
        // Legacy geometry is VARCHAR and is not affected by native-GEO admission.
        analyzeSuccess("select row(ST_GeomFromText('POINT (1 2)'))");
    }

    @Test
    public void testNestedGeoAdmission() throws Exception {
        // Nested geo is allowed in queries. Saved definitions have a separate rejection test.
        for (String constructor : List.of("ST_GeogFromText(%s)", "ST_GeomFromText(%s, 'EPSG:3857')")) {
            analyzeWithoutTestView("select [" + String.format(constructor, "'POINT (1 2)'") + "]");
            analyzeWithoutTestView("select [" + String.format(constructor, "NULL") + "]");
            String source = " from (select " + String.format(constructor, "if(v1 IS NULL, NULL, 'POINT (1 2)')")
                    + " g, v1 id from t0) t";
            for (String expr : List.of("[[g]]", "map{'a': g}", "row([g])", "named_struct('a', [g])",
                    "array_agg(g)", "map_agg(id, g)",
                    "ST_AsText([g][1])", "cardinality([g])")) {
                analyzeWithoutTestView("select " + expr + source);
            }
            analyzeFail("select map{g: 'a'}" + source, "Map key doesn't support type: ");
            analyzeFail("select [g] = [g]" + source, "does not support binary predicate operation");
            for (String query : List.of("select [g]" + source + " union all select [g]" + source,
                    "with c as (select [g] a" + source + ") select cardinality(a) from c",
                    "select cardinality(a) from (select [g] a" + source + ") s",
                    "select ST_AsText(x)" + source + ", unnest([g]) u(x)",
                    "select id" + source + " where cardinality([g]) = 1",
                    "select row(array_filter(x -> false, [g]))" + source + " order by id",
                    "insert into t0 select cardinality([g]), id, id" + source,
                    "create table nested_geo_ctas as select cardinality([g]) n" + source)) {
                analyzeWithoutTestView(query);
            }
            analyzeWithoutTestView("select ST_AsText(g), ST_AsBinary(g), g IS NULL" + source);
            analyzeWithoutTestView("select array_contains([ST_AsText(g)], ST_AsText(g))" + source);
            for (String expr : List.of("array_contains([], g)", "array_position([], g)", "array_contains(NULL, g)")) {
                analyzeFail("select " + expr + source, "does not support geo arguments");
            }
            StarRocksAssert sr = AnalyzeTestUtil.getStarRocksAssert();
            sr.withView("create view nested_geo_view as select " + String.format(constructor, "'POINT (1 2)'") + " g");
            try {
                analyzeWithoutTestView("select cardinality([g]) from nested_geo_view");
                analyzeWithoutTestView("select ST_AsText(g) from nested_geo_view");
            } finally {
                sr.dropView("nested_geo_view");
            }
        }
        analyzeWithoutTestView("select array_length([ST_AsText(ST_GeogFromText('POINT (1 2)'))])");
    }

    @Test
    public void testNestedGeoLambdaAdmission() {
        for (String geo : List.of("ST_GeogFromText('POINT (1 2)')", "ST_GeomFromText('POINT (1 2)', 'EPSG:3857')")) {
            for (String expr : List.of("array_map(x -> g, [1])", "array_filter(x -> true, [g])",
                    "map_apply((k,v) -> (k,g), map{1:2})",
                    "transform_values((k,v) -> g, map{1:2})")) {
                analyzeWithoutTestView("select cardinality(" + expr + ") from (select " + geo + " g) t");
            }
            analyzeFail("select cardinality(array_sortby(x -> g, [1])) from (select " + geo + " g) t",
                    "No matching function with signature: array_sortby");
            analyzeFail("select cardinality(transform_keys((k,v) -> g, map{1:2})) from (select " + geo + " g) t",
                    "Map key doesn't support type: ");
        }
    }

    @Test
    public void testGeometryOpaqueCrsDescriptor() {
        QueryRelation relation = ((QueryStatement) analyzeSuccess(
                "select ST_GeomFromText('POINT (1 2)', 'EPSG:+4326')")).getQueryRelation();
        ScalarType type = (ScalarType) ((SelectRelation) relation).getOutputExpression().get(0).getType();
        Assertions.assertEquals("EPSG:+4326", type.getGeoDescriptor().crs());
        Assertions.assertNull(type.getGeoDescriptor().srid());
        analyzeSuccess("select ST_AsText(ST_GeomFromText('POINT (1 2)', 'EPSG:+4326'))");
    }

    @Test
    public void testNativeGeoFunctionContract() {
        assertFunctionContract("select ST_GeogFromText('POINT (1 2)')", 120020, PrimitiveType.GEOGRAPHY);
        assertFunctionContract("select ST_GeogFromText('POINT (1 2)', 4326)", 120021,
                PrimitiveType.GEOGRAPHY);
        assertFunctionContract("select ST_GeomFromText('POINT (1 2)', 'EPSG:3857')", 120022,
                PrimitiveType.GEOMETRY);
        assertFunctionContract("select ST_GeogFromWKB(cast('x' as varbinary))", 120030,
                PrimitiveType.GEOGRAPHY);
        assertFunctionContract("select ST_GeogFromWKB(cast('x' as varbinary), 4326)", 120031,
                PrimitiveType.GEOGRAPHY);
        assertFunctionContract("select ST_GeomFromWKB(cast('x' as varbinary), 'EPSG:3857')", 120032,
                PrimitiveType.GEOMETRY);

        String geography = "ST_GeogFromText('POINT (1 2)')";
        String geometry = "ST_GeomFromText('POINT (1 2)', 'EPSG:3857')";
        assertFunctionContract("select ST_AsText(" + geography + ")", 120040, PrimitiveType.VARCHAR);
        assertFunctionContract("select ST_AsText(" + geometry + ")", 120041, PrimitiveType.VARCHAR);
        assertFunctionContract("select ST_AsWKT(" + geography + ")", 120050, PrimitiveType.VARCHAR);
        assertFunctionContract("select ST_AsWKT(" + geometry + ")", 120051, PrimitiveType.VARCHAR);
        assertFunctionContract("select ST_AsBinary(" + geography + ")", 120060, PrimitiveType.VARBINARY);
        assertFunctionContract("select ST_AsBinary(" + geometry + ")", 120061, PrimitiveType.VARBINARY);
        assertFunctionContract("select ST_AsWKB(" + geography + ")", 120070, PrimitiveType.VARBINARY);
        assertFunctionContract("select ST_AsWKB(" + geometry + ")", 120071, PrimitiveType.VARBINARY);

        assertFunctionContract("select ST_X(" + geography + ")", 120080, PrimitiveType.DOUBLE);
        assertFunctionContract("select ST_X(" + geometry + ")", 120081, PrimitiveType.DOUBLE);
        assertFunctionContract("select ST_Y(" + geography + ")", 120090, PrimitiveType.DOUBLE);
        assertFunctionContract("select ST_Y(" + geometry + ")", 120091, PrimitiveType.DOUBLE);
        assertFunctionContract("select ST_GeometryType(" + geography + ")", 120170, PrimitiveType.VARCHAR);
        assertFunctionContract("select ST_GeometryType(" + geometry + ")", 120171, PrimitiveType.VARCHAR);
        assertFunctionContract("select ST_Distance(" + geography + ", " + geography + ")", 120180,
                PrimitiveType.DOUBLE);
        assertFunctionContract("select ST_Distance(" + geometry + ", " + geometry + ")", 120181,
                PrimitiveType.DOUBLE);
        assertFunctionContract("select ST_DWithin(" + geography + ", " + geography + ", 100.0)", 120230,
                PrimitiveType.BOOLEAN);
        assertFunctionContract("select ST_DWithin(" + geometry + ", " + geometry + ", 100.0)", 120231,
                PrimitiveType.BOOLEAN);

        analyzeFail("select ST_DWithin(" + geography + ", " + geometry + ", 100.0)",
                "No matching function with signature: st_dwithin");

        assertFunctionContract("select ST_X(ST_Point(1, 2))", 120001, PrimitiveType.DOUBLE);
        assertFunctionContract("select ST_Y(ST_Point(1, 2))", 120002, PrimitiveType.DOUBLE);
        assertFunctionContract("select ST_AsText(ST_Point(1, 2))", 120004, PrimitiveType.VARCHAR);
        assertFunctionContract("select ST_AsWKT(ST_Point(1, 2))", 120005, PrimitiveType.VARCHAR);
        assertFunctionContract("select ST_GeometryFromText('POINT (1 2)')", 120006, PrimitiveType.VARCHAR);
        assertFunctionContract("select ST_GeomFromText('POINT (1 2)')", 120007, PrimitiveType.VARCHAR);
    }

    @Test
    public void testNativeGeoContainmentContract() {
        String geographyPoint = "ST_GeogFromText('POINT (1 1)')";
        String geographyPolygon = "ST_GeogFromText('POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0))')";
        String geometryPoint = "ST_GeomFromText('POINT (1 1)', 'EPSG:3857')";
        String geometryPolygon =
                "ST_GeomFromText('POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0))', 'EPSG:3857')";

        assertFunctionContract("select ST_Contains(" + geographyPolygon + ", " + geographyPoint + ")",
                120190, PrimitiveType.BOOLEAN);
        assertFunctionContract("select ST_Contains(" + geometryPolygon + ", " + geometryPoint + ")",
                120191, PrimitiveType.BOOLEAN);
        assertFunctionContract("select ST_Within(" + geographyPoint + ", " + geographyPolygon + ")",
                120200, PrimitiveType.BOOLEAN);
        assertFunctionContract("select ST_Within(" + geometryPoint + ", " + geometryPolygon + ")",
                120201, PrimitiveType.BOOLEAN);
        assertFunctionContract("select ST_Covers(" + geographyPolygon + ", " + geographyPoint + ")",
                120210, PrimitiveType.BOOLEAN);
        assertFunctionContract("select ST_Covers(" + geometryPolygon + ", " + geometryPoint + ")",
                120211, PrimitiveType.BOOLEAN);
        assertFunctionContract("select ST_CoveredBy(" + geographyPoint + ", " + geographyPolygon + ")",
                120220, PrimitiveType.BOOLEAN);
        assertFunctionContract("select ST_CoveredBy(" + geometryPoint + ", " + geometryPolygon + ")",
                120221, PrimitiveType.BOOLEAN);
        assertFunctionContract("select ST_Intersects(" + geographyPolygon + ", " + geographyPolygon + ")",
                120240, PrimitiveType.BOOLEAN);
        assertFunctionContract("select ST_Intersects(" + geometryPolygon + ", " + geometryPolygon + ")",
                120241, PrimitiveType.BOOLEAN);

        assertFunctionContract(
                "select ST_Contains(ST_Polygon('POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0))'), ST_Point(1, 1))",
                120014, PrimitiveType.BOOLEAN);
        analyzeFail("select ST_Contains(" + geographyPolygon + ", " + geometryPoint + ")",
                "No matching function with signature: st_contains");
        analyzeFail("select ST_Within(" + geometryPoint + ", " + geographyPolygon + ")",
                "No matching function with signature: st_within");
        analyzeFail("select ST_Intersects(" + geographyPolygon + ", " + geometryPolygon + ")",
                "No matching function with signature: st_intersects");
    }

    @Test
    public void testNativeGeoMeasurementContract() {
        String geography = "ST_GeogFromText('POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0))')";
        String geometry =
                "ST_GeomFromText('POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0))', 'EPSG:3857')";

        assertFunctionContract("select ST_Area(" + geography + ")", 120250, PrimitiveType.DOUBLE);
        assertFunctionContract("select ST_Area(" + geometry + ")", 120251, PrimitiveType.DOUBLE);
        assertFunctionContract("select ST_Length(" + geography + ")", 120260, PrimitiveType.DOUBLE);
        assertFunctionContract("select ST_Length(" + geometry + ")", 120261, PrimitiveType.DOUBLE);
        assertFunctionContract("select ST_Perimeter(" + geography + ")", 120270, PrimitiveType.DOUBLE);
        assertFunctionContract("select ST_Perimeter(" + geometry + ")", 120271, PrimitiveType.DOUBLE);
        assertFunctionContract("select ST_Centroid(" + geography + ")", 120280, PrimitiveType.GEOGRAPHY);
        assertFunctionContract("select ST_Centroid(" + geometry + ")", 120281, PrimitiveType.GEOMETRY);
        assertFunctionContract("select ST_IsValid(" + geography + ")", 120290, PrimitiveType.BOOLEAN);
        assertFunctionContract("select ST_IsValid(" + geometry + ")", 120291, PrimitiveType.BOOLEAN);

        QueryRelation relation = ((QueryStatement) analyzeSuccess(
                "select ST_Centroid(" + geometry + ")")).getQueryRelation();
        ScalarType centroidType = (ScalarType) ((SelectRelation) relation).getOutputExpression().get(0).getType();
        Assertions.assertEquals(GeoTypeDescriptor.geometry("EPSG:3857"), centroidType.getGeoDescriptor());

        analyzeFail("select ST_Area('POLYGON ((0 0, 1 0, 0 0))')",
                "No matching function with signature: st_area(varchar)");
    }
    @Test
    public void testNativeGeoBufferContract() {
        for (String crs : new String[] {"EPSG:3857", "EPSG:4326"}) {
            String geometry = "ST_GeomFromText('POLYGON ((0 0,10 0,10 10,0 10,0 0))', '" + crs + "')";
            for (String radius : new String[] {"1.0", "-1.0", "0", "NULL", "CAST(2 AS DOUBLE)"}) {
                String sql = "select ST_Buffer(" + geometry + ", " + radius + ")";
                assertFunctionContract(sql, 120401, PrimitiveType.GEOMETRY);
                QueryRelation relation = ((QueryStatement) analyzeSuccess(sql)).getQueryRelation();
                ScalarType output = (ScalarType) ((SelectRelation) relation).getOutputExpression().get(0).getType();
                Assertions.assertEquals(GeoTypeDescriptor.geometry(crs), output.getGeoDescriptor());
            }
        }
        analyzeSuccess("select ST_Area(ST_Buffer(ST_GeomFromText('POINT (0 0)', 'EPSG:3857'), r)) " +
                "from (select CAST(1 AS DOUBLE) r union all select CAST(2 AS DOUBLE)) radii");
        analyzeSuccess("select ST_SRID(ST_Buffer(ST_GeomFromText('POINT EMPTY', 'EPSG:4326'), 1))");
        analyzeFail("select ST_Buffer(ST_GeogFromText('POINT (0 0)'), 1)", "No matching function with signature");
        analyzeFail("select ST_Buffer('POINT (0 0)', 1)", "No matching function with signature");
        analyzeFail("select ST_Buffer(ST_GeomFromText('POINT (0 0)', 'EPSG:3857'))",
                "No matching function with signature");
        analyzeFail("select ST_Buffer(ST_GeomFromText('POINT (0 0)', 'EPSG:3857'), 1, 8)",
                "No matching function with signature");
        for (String function : new String[] {"ST_CoverageSimplify"}) {
            analyzeFail("select " + function + "(ST_GeomFromText('POINT (0 0)', 'EPSG:3857'), 1)",
                    "only used in analytic function");
        }
    }

    @Test
    public void testNativeGeoTopologySimplifyContract() {
        for (String crs : new String[] {"EPSG:3857", "EPSG:4326"}) {
            String geometry = "ST_GeomFromText('LINESTRING (0 0,1 0,2 0)', '" + crs + "')";
            for (String tolerance : new String[] {"0.01", "0", "NULL", "CAST(2 AS DOUBLE)"}) {
                String sql = "select ST_SimplifyPreserveTopology(" + geometry + ", " + tolerance + ")";
                assertFunctionContract(sql, 120411, PrimitiveType.GEOMETRY);
                QueryRelation relation = ((QueryStatement) analyzeSuccess(sql)).getQueryRelation();
                ScalarType output = (ScalarType) ((SelectRelation) relation).getOutputExpression().get(0).getType();
                Assertions.assertEquals(GeoTypeDescriptor.geometry(crs), output.getGeoDescriptor());
            }
        }
        analyzeSuccess("select ST_SRID(ST_SimplifyPreserveTopology(" +
                "ST_GeomFromText('MULTIPOLYGON EMPTY', 'EPSG:4326'), 0))");
        analyzeSuccess("select ST_AsText(ST_SimplifyPreserveTopology(" +
                "ST_GeomFromText('GEOMETRYCOLLECTION (POINT EMPTY,LINESTRING (0 0,1 0,2 0))', 'EPSG:3857'), t)) " +
                "from (select CAST(0 AS DOUBLE) t union all select CAST(1 AS DOUBLE)) tolerances");
        analyzeFail("select ST_SimplifyPreserveTopology(ST_GeogFromText('POINT (0 0)'), 1)",
                "No matching function with signature");
        analyzeFail("select ST_SimplifyPreserveTopology('POINT (0 0)', 1)", "No matching function with signature");
        analyzeFail("select ST_SimplifyPreserveTopology(ST_GeomFromText('POINT (0 0)', 'EPSG:3857'))",
                "No matching function with signature");
        analyzeFail("select ST_SimplifyPreserveTopology(ST_GeomFromText('POINT (0 0)', 'EPSG:3857'), 1, 2)",
                "No matching function with signature");
    }

    @Test
    public void testNativeGeoCoverageWindowSignaturesAndDescriptors() {
        for (String crs : new String[] {"EPSG:4326", "EPSG:3857"}) {
            String geometry = "ST_GeomFromText('POLYGON EMPTY', '" + crs + "')";
            for (String tail : new String[] {"0", "1 + 2", "NULL", "1, TRUE", "1, FALSE", "1, NULL"}) {
                QueryRelation relation = ((QueryStatement) analyzeSuccess(
                        "select ST_CoverageSimplify(" + geometry + ", " + tail + ") over ()")).getQueryRelation();
                AnalyticExpr call = (AnalyticExpr) ((SelectRelation) relation).getOutputExpression().get(0);
                Assertions.assertEquals(GeoTypeDescriptor.geometry(crs),
                        ((ScalarType) call.getType()).getGeoDescriptor());
            }
        }
        analyzeSuccess("select ST_CoverageSimplify(g, cast(1+2 as double), 1=1) over (partition by v1) " +
                "from (select v1, ST_GeomFromText('POLYGON EMPTY', 'EPSG:3857') g from t0) q");
        // A NULL optional parameter suppresses the kernel after constness/type checks.
        analyzeSuccess("select ST_CoverageSimplify(ST_GeomFromText('POLYGON EMPTY', 'EPSG:3857'), -1, NULL) over ()");
    }

    @Test
    public void testNativeGeoCoverageWindowRejectsUnsupportedForms() {
        String geometry = "ST_GeomFromText('POLYGON EMPTY', 'EPSG:3857')";
        analyzeFail("select ST_CoverageSimplify(" + geometry + ", 1)", "only used in analytic function");
        analyzeFail("select ST_CoverageSimplify(" + geometry + ", v1) over () from t0", "plan-constant");
        analyzeFail("select ST_CoverageSimplify(" + geometry + ", v1, NULL) over () from t0", "plan-constant");
        analyzeFail("select ST_CoverageSimplify(" + geometry + ", 1, v1=1) over () from t0", "plan-constant");
        for (String parameter : new String[] {"-1", "1e200"}) {
            analyzeFail("select ST_CoverageSimplify(" + geometry + ", " + parameter + ") over ()",
                    "finite nonnegative tolerance");
        }
        analyzeFail("select ST_CoverageSimplify(" + geometry + ", 'x') over ()", "tolerance must be numeric");
        analyzeFail("select ST_CoverageSimplify(" + geometry + ", 1, 1) over ()", "boundary must be BOOLEAN");
        analyzeFail("select ST_CoverageSimplify(ST_GeogFromText('POLYGON EMPTY'), 1) over ()",
                    "native GEOMETRY CRS descriptor");
        analyzeFail("select ST_CoverageSimplify(" + geometry + ", 1) over (order by v1) from t0", "full partition");
        analyzeFail("select ST_CoverageSimplify(" + geometry +
                ", 1) over (order by v1 rows between unbounded preceding and unbounded following) from t0",
                "full partition");
        analyzeFail("select ST_CoverageSimplify(" + geometry + ", 1) over ([skew] partition by v1) from t0");
        analyzeFail("select ST_CoverageSimplify(" + geometry + ", 1) ignore nulls over ()");
        analyzeFail("select ST_CoverageSimplify(" + geometry + ", 1) respect nulls over ()");
        analyzeFail("select ST_CoverageSimplify(distinct " + geometry + ", 1) over ()");
        analyzeFail("select ST_CoverageSimplify_state(" + geometry + ", 1)");
        analyzeFail("select ST_CoverageSimplify(" + geometry + ") over ()", "two or three arguments");
        analyzeFail("select ST_CoverageSimplify(" + geometry + ", 1, TRUE, TRUE) over ()", "two or three arguments");
    }

    @Test
    public void testNativeGeoTopologySimplifyRejectsMissingDescriptor() {
        // Native SQL constructors attach a CRS; exercise the guard with a descriptorless resolved slot.
        ScalarType geometryType = new ScalarType(PrimitiveType.GEOMETRY);
        SlotRef geometry = new SlotRef(null, "geometry_without_crs");
        geometry.setType(geometryType);
        FloatLiteral tolerance = new FloatLiteral(1.0);
        FunctionCallExpr call = new FunctionCallExpr(FunctionSet.ST_SIMPLIFY_PRESERVE_TOPOLOGY,
                List.of(geometry, tolerance));

        SemanticException error = Assertions.assertThrows(SemanticException.class,
                () -> FunctionAnalyzer.getAnalyzedFunction(getConnectContext(), call,
                        new Type[] {geometryType, tolerance.getType()}));
        Assertions.assertEquals("st_simplifypreservetopology requires a GEOMETRY CRS descriptor", error.getDetailMsg());
    }

    @Test
    public void testNativeGeoPolygonOverlayContract() {
        String geometry = "ST_GeomFromText('POLYGON ((0 0,2 0,2 2,0 2,0 0))', 'EPSG:3857')";
        String geography = "ST_GeogFromText('POLYGON ((0 0,2 0,2 2,0 2,0 0))')";
        String[] functions = {"ST_Intersection", "ST_Union", "ST_Difference", "ST_SymDifference"};
        long[] ids = {120341, 120351, 120361, 120371};
        for (int i = 0; i < functions.length; ++i) {
            String function = functions[i];
            String sql = "select " + function + "(" + geometry + ", " + geometry + ")";
            assertFunctionContract(sql, ids[i], PrimitiveType.GEOMETRY);
            QueryRelation relation = ((QueryStatement) analyzeSuccess(sql)).getQueryRelation();
            ScalarType output = (ScalarType) ((SelectRelation) relation).getOutputExpression().get(0).getType();
            Assertions.assertEquals(GeoTypeDescriptor.geometry("EPSG:3857"), output.getGeoDescriptor());
            for (String arguments : new String[] {geometry + ", NULL", "NULL, " + geometry}) {
                QueryRelation nullRelation = ((QueryStatement) analyzeSuccess(
                        "select " + function + "(" + arguments + ")")).getQueryRelation();
                ScalarType nullableOutput = (ScalarType) ((SelectRelation) nullRelation).getOutputExpression().get(0).getType();
                Assertions.assertEquals(GeoTypeDescriptor.geometry("EPSG:3857"), nullableOutput.getGeoDescriptor());
            }
            String degrees = geometry.replace("EPSG:3857", "EPSG:4326");
            QueryRelation degreeRelation = ((QueryStatement) analyzeSuccess(
                    "select ST_SRID(" + function + "(" + degrees + ", " + degrees + "))")).getQueryRelation();
            Assertions.assertEquals(PrimitiveType.INT,
                    ((SelectRelation) degreeRelation).getOutputExpression().get(0).getType().getPrimitiveType());
            analyzeFail("select " + function + "(" + geometry + ", " + degrees + ")",
                    "requires compatible GEOMETRY CRS descriptors");
            analyzeFail("select " + function + "(" + geography + ", " + geography + ")",
                    "No matching function with signature");
            analyzeFail("select " + function + "(" + geography + ", " + geometry + ")",
                    "No matching function with signature");
            analyzeFail("select " + function + "('POLYGON EMPTY', 'POLYGON EMPTY')",
                    "No matching function with signature");
            analyzeFail("select " + function + "(" + geometry + ")", "No matching function with signature");
            analyzeFail("select " + function + "(" + geometry + ", " + geometry + ", 0)",
                    "No matching function with signature");
        }
        analyzeSuccess("select ST_Area(ST_Intersection(" + geometry + ", " + geometry + "))");
        analyzeSuccess("select ST_AsText(ST_Intersection(" + geometry + ", " + geometry + "))");
        analyzeSuccess("select ST_Transform(ST_Intersection(" + geometry + ", " + geometry + "), 4326)");
    }

    @Test
    public void testNativeGeoCrsContract() {
        String geometry = "ST_GeomFromText('POINT (10 20)', 'EPSG:4326')";
        String geography = "ST_GeogFromText('POINT (10 20)')";
        assertFunctionContract("select ST_SRID(" + geometry + ")", 120300, PrimitiveType.INT);
        assertFunctionContract("select ST_SetSRID(" + geometry + ", 3857)", 120305, PrimitiveType.GEOMETRY);
        assertFunctionContract("select ST_Transform(" + geometry + ", 3857)", 120310, PrimitiveType.GEOMETRY);

        QueryRelation relation = ((QueryStatement) analyzeSuccess(
                "select ST_Transform(" + geometry + ", cast(4326 + 1 - 1 as int))")).getQueryRelation();
        ScalarType transformedType = (ScalarType) ((SelectRelation) relation).getOutputExpression().get(0).getType();
        Assertions.assertEquals(GeoTypeDescriptor.geometry("EPSG:4326"), transformedType.getGeoDescriptor());

        QueryRelation retagged = ((QueryStatement) analyzeSuccess(
                "select ST_SetSRID(" + geometry + ", 3857)")).getQueryRelation();
        ScalarType retaggedType = (ScalarType) ((SelectRelation) retagged).getOutputExpression().get(0).getType();
        Assertions.assertEquals(GeoTypeDescriptor.geometry("EPSG:3857"), retaggedType.getGeoDescriptor());

        analyzeFail("select ST_Transform(" + geometry + ", cast(v1 as int)) from t0",
                "requires a foldable constant target SRID");
        analyzeFail("select ST_Transform(" + geometry + ", cast(null as int))",
                "requires a positive INT target SRID");
        analyzeFail("select ST_SetSRID(" + geometry + ", 0)",
                "requires a positive INT target SRID");
        for (String function : new String[] {"ST_SetSRID", "ST_Transform"}) {
            for (String invalidSrid : new String[] {
                    "2147483648", "18446744073709555942", "-18446744073709547290"}) {
                analyzeFail("select " + function + "(" + geometry + ", " + invalidSrid + ")",
                        "requires a positive INT target SRID");
            }
        }
        for (String function : new String[] {"ST_SetSRID", "ST_Transform"}) {
            analyzeFail("select " + function + "(" + geometry + ", 9895)",
                    "supports only EPSG:4326 and EPSG:3857");
        }
        analyzeFail("select ST_Transform(" + geography + ", 3857)",
                "No matching function with signature: st_transform");
    }

    @Test
    public void testH3Contract() {
        String point = "ST_GeogFromText('POINT (0 0)')";
        String polygon = "ST_GeogFromText('POLYGON ((0 0, 1 0, 1 1, 0 1, 0 0))')";
        assertFunctionContract("select H3_FromGeo(" + point + ", 3)", 120500, PrimitiveType.BIGINT);
        assertH3ArrayContract("select H3_GridDisk(617700169958293503, 1)", 120501);
        assertFunctionContract("select H3_ToParent(617700169958293503, 2)", 120502, PrimitiveType.BIGINT);
        assertH3ArrayContract("select H3_ToChildren(617700169958293503, 4)", 120503);
        assertFunctionContract("select H3_Resolution(617700169958293503)", 120504, PrimitiveType.INT);
        assertH3ArrayContract("select H3_PolygonToCells(" + polygon + ", 3)", 120506);

        QueryStatement statement = (QueryStatement) analyzeSuccess(
                "select H3_ToBoundary(617700169958293503)");
        FunctionCallExpr call = (FunctionCallExpr) ((SelectRelation) statement.getQueryRelation())
                .getOutputExpression().get(0);
        Assertions.assertEquals(120505, call.getFn().getFunctionId());
        ScalarType type = (ScalarType) call.getType();
        Assertions.assertEquals(PrimitiveType.GEOGRAPHY, type.getPrimitiveType());
        Assertions.assertEquals(new GeoTypeDescriptor(GeoTypeDescriptor.LogicalType.GEOGRAPHY,
                GeoTypeDescriptor.EdgeAlgorithm.SPHERICAL,
                "OGC:CRS84", 4326), type.getGeoDescriptor());
        analyzeFail("select H3_FromGeo(ST_GeomFromText('POINT (0 0)', 'EPSG:4326'), 3)",
                "No matching function with signature: h3_fromgeo");
    }

    @Test
    public void testH3SqlPlanning() throws Exception {
        String cell = "592035265791393791";
        String point = "ST_GeogFromText('POINT (0 0)')";
        String polygon = "ST_GeogFromText('POLYGON ((-5 -5, 5 -5, 5 5, -5 5, -5 -5))')";
        // Cover SQL-tester query planning, including optimizer statistics and fragment construction.
        for (String sql : List.of(
                "SELECT IF(H3_FromGeo(" + point + ", 3) = " + cell + ", 'OK', 'FAIL')",
                "SELECT IF(H3_Resolution(" + cell + ") = 3 AND H3_ToParent(" + cell + ", 3) = " + cell +
                        " AND array_length(H3_ToChildren(" + cell + ", 3)) = 1, 'OK', 'FAIL')",
                "SELECT IF(array_length(H3_GridDisk(" + cell + ", 0)) = 1 AND array_contains(H3_GridDisk(" +
                        cell + ", 0), " + cell + "), 'OK', 'FAIL')",
                "SELECT IF(ST_GeometryType(H3_ToBoundary(" + cell + ")) = 'ST_Polygon', 'OK', 'FAIL')",
                "SELECT IF(array_contains(H3_PolygonToCells(" + polygon + ", 3), " + cell + "), 'OK', 'FAIL')",
                "SELECT IF(H3_Resolution(CAST(NULL AS BIGINT)) IS NULL AND " +
                        "H3_FromGeo(ST_GeogFromText('POINT EMPTY'), 3) IS NULL, 'OK', 'FAIL')",
                "SELECT IF(array_length(H3_PolygonToCells(ST_GeogFromText('POLYGON EMPTY'), 3)) = 0, 'OK', 'FAIL')",
                "SELECT H3_FromGeo(ST_GeogFromText('POINT (0 0)', 4326), 3)",
                "SELECT H3_FromGeo(ST_GeogFromWKB(ST_AsWKB(" + point + ")), 3)",
                "SELECT H3_FromGeo(ST_GeogFromWKB(ST_AsWKB(" + point + "), 4326), 3)",
                "SELECT H3_FromGeo(ST_Centroid(" + polygon + "), 3)")) {
            UtFrameUtils.getPlanAndFragment(getConnectContext(), sql).second.getFragments().forEach(fragment -> {
                fragment.toThrift();
            });
        }
    }

    private static void assertH3ArrayContract(String sql, long functionId) {
        QueryStatement statement = (QueryStatement) analyzeSuccess(sql);
        FunctionCallExpr call = (FunctionCallExpr) ((SelectRelation) statement.getQueryRelation())
                .getOutputExpression().get(0);
        Assertions.assertEquals(functionId, call.getFn().getFunctionId(), sql);
        Assertions.assertTrue(call.getType().isArrayType(), sql);
        Assertions.assertEquals(PrimitiveType.BIGINT, ((ArrayType) call.getType()).getItemType().getPrimitiveType(), sql);
    }

    private static void assertFunctionContract(String sql, long functionId, PrimitiveType returnType) {
        QueryStatement statement = (QueryStatement) analyzeSuccess(sql);
        FunctionCallExpr call = (FunctionCallExpr) ((SelectRelation) statement.getQueryRelation())
                .getOutputExpression().get(0);
        Assertions.assertEquals(functionId, call.getFn().getFunctionId(), sql);
        if (returnType == PrimitiveType.GEOGRAPHY) {
            Assertions.assertEquals(CRS84_GEOGRAPHY, call.getType(), sql);
        } else {
            Assertions.assertEquals(returnType, call.getType().getPrimitiveType(), sql);
        }
    }

    @Test
    public void testDateTrunc() {
        analyzeSuccess("select date_trunc(\"year\", ti) from tall");
        analyzeSuccess("select date_trunc(\"month\", ti) from tall");
        analyzeSuccess("select date_trunc(\"day\", ti) from tall");
        analyzeSuccess("select date_trunc(\"week\", ti) from tall");
        analyzeSuccess("select date_trunc(\"quarter\", ti) from tall");

        analyzeFail("select date_trunc(\"hour\", ti) from tall",
                "date_trunc function can't support argument other than year|quarter|month|week|day");
        analyzeFail("select date_trunc(\"minute\", ti) from tall",
                "date_trunc function can't support argument other than year|quarter|month|week|day");
        analyzeFail("select date_trunc(\"second\", ti) from tall",
                "date_trunc function can't support argument other than year|quarter|month|week|day");
        analyzeFail("select date_trunc(\"foo\", ti) from tall",
                "date_trunc function can't support argument other than year|quarter|month|week|day");

        analyzeSuccess("select date_trunc(\"year\", th) from tall");
        analyzeSuccess("select date_trunc(\"month\", th) from tall");
        analyzeSuccess("select date_trunc(\"day\", th) from tall");
        analyzeSuccess("select date_trunc(\"week\", th) from tall");
        analyzeSuccess("select date_trunc(\"quarter\", th) from tall");
        analyzeSuccess("select date_trunc(\"hour\", th) from tall");
        analyzeSuccess("select date_trunc(\"minute\", th) from tall");
        analyzeSuccess("select date_trunc(\"second\", th) from tall");

        analyzeFail("select date_trunc(\"foo\", th) from tall",
                "date_trunc function can't support argument other than year|quarter|month|week|day|hour|minute|second");

        analyzeFail("select date_trunc(ta, th) from tall",
                "date_trunc requires first parameter must be a string constant");
    }

    @Test
    public void testTimeSlice() {
        analyzeSuccess("select time_slice(th, interval 1 year) from tall");
        analyzeSuccess("select time_slice(th, interval 1 year, ceil) from tall");
        analyzeSuccess("select time_slice(th, interval 1 month) from tall");
        analyzeSuccess("select time_slice(th, interval 1 month, ceil) from tall");
        analyzeSuccess("select time_slice(th, interval 1 day) from tall");
        analyzeSuccess("select time_slice(th, interval 1 day, ceil) from tall");
        analyzeSuccess("select time_slice(th, interval 1 week) from tall");
        analyzeSuccess("select time_slice(th, interval 1 week, ceil) from tall");
        analyzeSuccess("select time_slice(th, interval 1 quarter) from tall");
        analyzeSuccess("select time_slice(th, interval 1 quarter, ceil) from tall");
        analyzeSuccess("select time_slice(th, interval 1 hour) from tall");
        analyzeSuccess("select time_slice(th, interval 1 hour, ceil) from tall");
        analyzeSuccess("select time_slice(th, interval 1 minute) from tall");
        analyzeSuccess("select time_slice(th, interval 1 minute, ceil) from tall");
        analyzeSuccess("select time_slice(th, interval 1 second) from tall");
        analyzeSuccess("select time_slice(th, interval 1 second, ceil) from tall");

        analyzeSuccess("select date_slice(ti, interval 1 year) from tall");
        analyzeSuccess("select date_slice(ti, interval 1 year, ceil) from tall");
        analyzeSuccess("select date_slice(ti, interval 1 month) from tall");
        analyzeSuccess("select date_slice(ti, interval 1 month, ceil) from tall");
        analyzeSuccess("select date_slice(ti, interval 1 day) from tall");
        analyzeSuccess("select date_slice(ti, interval 1 day, ceil) from tall");
        analyzeSuccess("select date_slice(ti, interval 1 week) from tall");
        analyzeSuccess("select date_slice(ti, interval 1 week, ceil) from tall");
        analyzeSuccess("select date_slice(ti, interval 1 quarter) from tall");
        analyzeSuccess("select date_slice(ti, interval 1 quarter, ceil) from tall");

        analyzeFail("select time_slice(ta, th) from tall",
                "time_slice requires second parameter must be a constant interval");

        analyzeFail("select time_slice(NULL, NULL) from tall",
                "time_slice requires second parameter must be a constant interval");

        analyzeFail("select time_slice(ta, -1) from tall",
                "time_slice requires second parameter must be greater than 0");

        analyzeFail("select time_slice(th, interval 1 second, FCEILK) from tall",
                "Incorrect type/value of arguments in expr 'time_slice'");

        analyzeFail("select time_slice('2023-12-31 03:12:04',interval -3.2 day)",
                "time_slice requires second parameter must be a constant interval");

        analyzeFail("select date_slice('2023-12-31',interval -3.2 day)",
                "date_slice requires second parameter must be a constant interval");
    }

    @Test
    public void testApproxCountDistinctWithMetricType() {
        analyzeFail("select approx_count_distinct(h1) from test_object");
        analyzeFail("select ndv(h1) from test_object");
        analyzeFail("select approx_count_distinct(b1) from test_object");
        analyzeFail("select ndv(b1) from test_object");
    }

    @Test
    public void testApproxCountDistinctWithVarbinary() {
        analyzeSuccess("select approx_count_distinct(v_varbinary) from tbinary");
        analyzeSuccess("select ndv(v_varbinary) from tbinary");
        analyzeSuccess("select ds_hll_count_distinct(v_varbinary) from tbinary");
        analyzeSuccess("select ds_theta_count_distinct(v_varbinary) from tbinary");
        analyzeSuccess("select count(distinct v_varbinary) from tbinary");
    }

    @Test
    public void testDsKll() {
        // Every fixed-size ordered type has a sketch, and k does not change the value type it is built over.
        for (String column : List.of("tb", "tc", "td", "te", "tf", "th", "ti", "tj")) {
            AggregateFunction plain = analyzeAggregateFunction("select ds_kll_accumulate(" + column + ") from tall");
            for (String k : List.of("8", "200", "65535")) {
                AggregateFunction withK = analyzeAggregateFunction(
                        "select ds_kll_accumulate(" + column + ", " + k + ") from tall");
                Assertions.assertEquals(plain.getArgs()[0], withK.getArgs()[0], column + ", " + k);
                Assertions.assertEquals(IntegerType.INT, withK.getArgs()[1], column + ", " + k);
            }
        }
        analyzeSuccess("select ds_kll_estimate(ds_kll_accumulate(tc), 64) from tall");
        analyzeSuccess("select ds_kll_estimate(ds_kll_combine(s), 8) from " +
                "(select tb, ds_kll_accumulate(tj) as s from tall group by tb) t");
        analyzeFail("select ds_kll_estimate(ds_kll_accumulate(tc)) from tall");
        // ds_kll_estimate reads one sketch: it is a scalar function, not an aggregate.
        analyzeSuccess("select ds_kll_estimate(s, 4) from (select tb, ds_kll_accumulate(tc) as s from tall group by tb) t");

        // ds_kll_histogram(col, n[, k]) is syntax sugar for ds_kll_estimate(ds_kll_accumulate(col[, k]), n).
        for (String sql : List.of("select ds_kll_histogram(tj, 64) from tall",
                "select DS_KLL_HISTOGRAM(tj, 64, 200) from tall")) {
            QueryStatement statement = (QueryStatement) analyzeSuccess(sql);
            FunctionCallExpr estimate =
                    (FunctionCallExpr) ((SelectRelation) statement.getQueryRelation()).getOutputExpression().get(0);
            Assertions.assertEquals(FunctionSet.DS_KLL_ESTIMATE, estimate.getFunctionName(), sql);
            Assertions.assertEquals(2, estimate.getChildren().size(), sql);
            Assertions.assertEquals(64, ((IntLiteral) estimate.getChild(1)).getLongValue(), sql);
            FunctionCallExpr accumulate = (FunctionCallExpr) estimate.getChild(0);
            Assertions.assertEquals(FunctionSet.DS_KLL_ACCUMULATE, accumulate.getFunctionName(), sql);
            Assertions.assertTrue(accumulate.getFn() instanceof AggregateFunction, sql);
            Assertions.assertTrue(accumulate.getFn().getArgs()[0].isDecimalV3(), sql);
            Assertions.assertEquals(sql.contains("200") ? 2 : 1, accumulate.getChildren().size(), sql);
        }
        analyzeSuccess("select tb, ds_kll_histogram(tc, 4) from tall group by tb");
        analyzeFail("select ds_kll_histogram(tc) from tall");
        analyzeFail("select ds_kll_histogram(tc, 4, 400, 1) from tall");
        analyzeFail("select ds_kll_histogram(tc, 4, 7) from tall",
                "ds_kll_accumulate requires k to be between 8 and 65535, but got 7");
        // It takes a column, not a sketch: a sketch is read with ds_kll_estimate.
        analyzeFail("select ds_kll_histogram(ds_kll_accumulate(tc), 4) from tall");

        // k is an integer literal in the range the sketch accepts.
        analyzeSuccess("select ds_kll_accumulate(tc, 8) from tall");
        analyzeSuccess("select ds_kll_accumulate(tc, 65535) from tall");
        analyzeFail("select ds_kll_accumulate(tc, 7) from tall",
                "ds_kll_accumulate requires k to be between 8 and 65535, but got 7");
        analyzeFail("select ds_kll_accumulate(tc, 65536) from tall",
                "ds_kll_accumulate requires k to be between 8 and 65535, but got 65536");
        analyzeFail("select ds_kll_accumulate(tc, -1) from tall", "ds_kll_accumulate requires k");
        analyzeFail("select ds_kll_accumulate(tc, tc) from tall",
                "ds_kll_accumulate requires k to be an integer literal");
        analyzeFail("select ds_kll_accumulate(tc, 400, 1) from tall");

        // The sketch records the type of its values, so a type it does not take is an error, not a cast to one it
        // does.
        String noMatch = "No matching function with signature: ds_kll_accumulate(";
        analyzeFail("select ds_kll_accumulate(ta) from tall", noMatch);
        analyzeFail("select ds_kll_accumulate(ta, 200) from tall", noMatch);
        analyzeFail("select ds_kll_histogram(ta, 4) from tall", noMatch);
        analyzeFail("select ds_kll_accumulate('1') from tall", noMatch);
        analyzeFail("select ds_kll_accumulate(v_varbinary) from tbinary", noMatch);
        // A stored sketch is merged with ds_kll_combine, not sketched again.
        analyzeFail("select ds_kll_accumulate(s) from (select ds_kll_accumulate(tc) as s from tall) t", noMatch);
        analyzeFail("select ds_kll_histogram(s, 4) from (select ds_kll_accumulate(tc) as s from tall) t", noMatch);
        // NULL has no type of its own, and still resolves.
        analyzeSuccess("select ds_kll_accumulate(null) from tall");
        analyzeSuccess("select ds_kll_accumulate(null, 200) from tall");

        // A decimal argument keeps its precision and scale, which the sketch records, and both the partial and
        // the final result are the serialized sketch. k keeps its type.
        for (String sql : List.of("select ds_kll_accumulate(tj) from tall", "select ds_kll_accumulate(tj, 200) from tall")) {
            AggregateFunction fn = analyzeAggregateFunction(sql);
            ScalarType argType = (ScalarType) fn.getArgs()[0];
            Assertions.assertTrue(argType.isDecimalV3(), sql);
            Assertions.assertEquals(9, argType.getScalarPrecision());
            Assertions.assertEquals(3, argType.getScalarScale());
            Assertions.assertEquals(VarbinaryType.VARBINARY, fn.getReturnType());
            // An aggregate function keeps no intermediate type when it is the return type.
            Assertions.assertNull(fn.getIntermediateType());
        }
    }

    // The aggregate function the first output expression of |sql| resolves to.
    private static AggregateFunction analyzeAggregateFunction(String sql) {
        QueryStatement statement = (QueryStatement) analyzeSuccess(sql);
        FunctionCallExpr call =
                (FunctionCallExpr) ((SelectRelation) statement.getQueryRelation()).getOutputExpression().get(0);
        return (AggregateFunction) call.getFn();
    }

    @Test
    public void testMatrixTypeCast() {
        analyzeFail("select trim(b1) from test_object");
        analyzeFail("select trim(h1) from test_object");
        analyzeFail("select trim(p1) from test_object");
    }

    @Test
    public void testToBitMap() {
        analyzeFail("select to_bitmap(b1) from test_object", "No matching function with signature: to_bitmap(bitmap)");
        analyzeFail("select to_bitmap(h1) from test_object", "No matching function with signature: to_bitmap(hll)");

        List<String> successColumns = Arrays.asList("ta", "tb", "tc", "td", "te", "tf", "tg", "th", "ti", "tj");
        for (String column : successColumns) {
            analyzeSuccess("select to_bitmap(" + column + ") from tall");
        }
    }

    @Test
    public void testTimestampArithmeticExpr() {
        QueryStatement queryStatement =
                (QueryStatement) analyzeSuccess("select date_add('2022-01-01', interval 2 day)");
        Assertions.assertEquals("SELECT date_add('2022-01-01 00:00:00', INTERVAL 2 DAY)",
                AstToStringBuilder.toString(queryStatement.getQueryRelation()));

        queryStatement = (QueryStatement) analyzeSuccess("select date_add('2022-01-01 00:00:00', interval 2 day)");
        Assertions.assertEquals("SELECT date_add('2022-01-01 00:00:00', INTERVAL 2 DAY)",
                AstToStringBuilder.toString(queryStatement.getQueryRelation()));

        queryStatement = (QueryStatement) analyzeSuccess("select date_add('2022-01-01', interval 2 minute)");
        Assertions.assertEquals("SELECT date_add('2022-01-01 00:00:00', INTERVAL 2 MINUTE)",
                AstToStringBuilder.toString(queryStatement.getQueryRelation()));

        queryStatement = (QueryStatement) analyzeSuccess("select date_add('2022-01-01 00:00:00', interval 2 minute)");
        Assertions.assertEquals("SELECT date_add('2022-01-01 00:00:00', INTERVAL 2 MINUTE)",
                AstToStringBuilder.toString(queryStatement.getQueryRelation()));

        queryStatement = (QueryStatement) analyzeSuccess("select timestampadd(day, 2, '2022-01-01')");
        Assertions.assertEquals("SELECT timestampadd(DAY, 2, '2022-01-01 00:00:00')",
                AstToStringBuilder.toString(queryStatement.getQueryRelation()));

        queryStatement = (QueryStatement) analyzeSuccess("select date_add('2022-01-01', 2)");
        Assertions.assertEquals("SELECT date_add('2022-01-01 00:00:00', INTERVAL 2 DAY)",
                AstToStringBuilder.toString(queryStatement.getQueryRelation()));

        queryStatement = (QueryStatement) analyzeSuccess("select date_add('2022-01-01', interval 2 year)");
        Assertions.assertEquals("SELECT date_add('2022-01-01 00:00:00', INTERVAL 2 YEAR)",
                AstToStringBuilder.toString(queryStatement.getQueryRelation()));

        queryStatement = (QueryStatement) analyzeSuccess("select date_sub('2022-01-01', interval 2 year)");
        Assertions.assertEquals("SELECT date_sub('2022-01-01 00:00:00', INTERVAL 2 YEAR)",
                AstToStringBuilder.toString(queryStatement.getQueryRelation()));

        queryStatement = (QueryStatement) analyzeSuccess("select subdate('2022-01-01', interval 2 year)");
        Assertions.assertEquals("SELECT subdate('2022-01-01 00:00:00', INTERVAL 2 YEAR)",
                AstToStringBuilder.toString(queryStatement.getQueryRelation()));

        queryStatement = (QueryStatement) analyzeSuccess("select date_add('2022-01-01', interval 2 year)");
        Assertions.assertEquals("SELECT date_add('2022-01-01 00:00:00', INTERVAL 2 YEAR)",
                AstToStringBuilder.toString(queryStatement.getQueryRelation()));

        queryStatement = (QueryStatement) analyzeSuccess("select timestampdiff(day, '2020-01-01', '2020-01-03')");
        Assertions.assertEquals("SELECT timestampdiff(DAY, '2020-01-01 00:00:00', '2020-01-03 00:00:00')",
                AstToStringBuilder.toString(queryStatement.getQueryRelation()));

        queryStatement = (QueryStatement) analyzeSuccess(
                "select timestampdiff(day, '2020-01-01 00:00:00', '2020-01-03 00:00:00')");
        Assertions.assertEquals("SELECT timestampdiff(DAY, '2020-01-01 00:00:00', '2020-01-03 00:00:00')",
                AstToStringBuilder.toString(queryStatement.getQueryRelation()));

        queryStatement = (QueryStatement) analyzeSuccess("select timestampdiff(minute, '2020-01-01', '2020-01-03')");
        Assertions.assertEquals("SELECT timestampdiff(MINUTE, '2020-01-01 00:00:00', '2020-01-03 00:00:00')",
                AstToStringBuilder.toString(queryStatement.getQueryRelation()));

        queryStatement = (QueryStatement) analyzeSuccess(
                "select timestampdiff(minute, '2020-01-01 00:00:00', '2020-01-03 00:00:00')");
        Assertions.assertEquals("SELECT timestampdiff(MINUTE, '2020-01-01 00:00:00', '2020-01-03 00:00:00')",
                AstToStringBuilder.toString(queryStatement.getQueryRelation()));
    }

    @Test
    public void testSpecialFunction() {
        analyzeSuccess("select char('A')");
        analyzeSuccess("select CURRENT_TIMESTAMP()");
        analyzeSuccess("select day('2022-01-01 00:00:00')");
        analyzeSuccess("select hour('2022-01-01 00:00:00')");
        analyzeSuccess("select minute('2022-01-01 00:00:00')");
        analyzeSuccess("select month('2022-01-01 00:00:00')");
        analyzeSuccess("select second('2022-01-01 00:00:00')");
        //analyzeSuccess("select week('2022-01-01 00:00:00')");
        analyzeSuccess("select year('2022-01-01 00:00:00')");
        analyzeSuccess("select quarter('2022-01-01 00:00:00')");

        analyzeSuccess("select password('root')");

        analyzeSuccess("select ilike(ta, ta) from tall");
        analyzeSuccess("select like(ta, ta) from tall");
        analyzeSuccess("select regexp(ta, ta) from tall");
        analyzeSuccess("select rlike(ta, ta) from tall");

        QueryStatement queryStatement = (QueryStatement) analyzeSuccess("select password('3wS_r7UHc')");
        Assertions.assertTrue(queryStatement.getQueryRelation().getOutputExpression().get(0) instanceof StringLiteral);
        StringLiteral stringLiteral = (StringLiteral) queryStatement.getQueryRelation().getOutputExpression().get(0);
        Assertions.assertEquals("*0B5CED987A45262765BB7DEE0EB00483E4AD82D0", stringLiteral.getValue());
    }

    @Test
    public void testRegexpInstr() {
        // regexp_instr is regexp_position that gives 0, not -1, when there is no match
        String[][] cases = {
                {"select regexp_instr(ta, 'b') from tall", "greatest(regexp_position(`ta`, 'b', 1, 1), 0)"},
                {"select regexp_instr(ta, 'b', 2) from tall", "greatest(regexp_position(`ta`, 'b', 2, 1), 0)"},
                {"select regexp_instr(ta, 'b', 2, 3) from tall", "greatest(regexp_position(`ta`, 'b', 2, 3), 0)"},
                {"select REGEXP_INSTR(ta, 'b') from tall", "greatest(regexp_position(`ta`, 'b', 1, 1), 0)"},
        };
        for (String[] c : cases) {
            QueryStatement stmt = (QueryStatement) analyzeSuccess(c[0]);
            Expr output = stmt.getQueryRelation().getOutputExpression().get(0);
            Assertions.assertEquals(c[1], ExprToSql.toSqlWithoutTbl(output), c[0]);
            Assertions.assertEquals(IntegerType.INT, output.getType(), c[0]);
        }
        analyzeFail("select regexp_instr(ta) from tall", "Incorrect number of arguments in expr 'regexp_instr'");
        analyzeFail("select regexp_instr(ta, 'b', 1, 1, 0) from tall", "Incorrect number of arguments in expr 'regexp_instr'");
    }

    @Test
    public void testODBCFunction() {
        analyzeSuccess("SELECT {fn ucase(ta)} FROM tall");
        analyzeSuccess("SELECT {fn ucase(`ta`)} FROM tall");
        analyzeSuccess("SELECT {fn UCASE(ucase(`ta`))} FROM tall");
        analyzeSuccess("select { fn extract(year from th)} from tall");
        analyzeFail("select {fn date_format(th, \"%Y\")} from tall",
                "Invalid odbc scalar function 'date_format(th, '%Y')'");
    }

    @Test
    public void testCreateFunction() throws Exception {
        UtFrameUtils.parseStmtWithNewParserNotIncludeAnalyzer("CREATE FUNCTION f(INT, INT) RETURNS INT",
                getConnectContext());
        UtFrameUtils.parseStmtWithNewParserNotIncludeAnalyzer(
                "CREATE FUNCTION f(INT, INT, CHAR(10), BIGINT, ...) RETURNS INT",
                getConnectContext());
        UtFrameUtils.parseStmtWithNewParserNotIncludeAnalyzer(
                "CREATE AGGREGATE FUNCTION f(INT, INT) RETURNS INT",
                getConnectContext());
        UtFrameUtils.parseStmtWithNewParserNotIncludeAnalyzer(
                "CREATE TABLE FUNCTION f(INT, INT) RETURNS INT",
                getConnectContext());
        UtFrameUtils.parseStmtWithNewParserNotIncludeAnalyzer(
                "CREATE FUNCTION f(INT, INT) RETURNS INT PROPERTIES (\"key\"=\"value\")",
                getConnectContext());
    }

    @Test
    public void testDropFunction() throws Exception {
        UtFrameUtils.parseStmtWithNewParserNotIncludeAnalyzer("DROP FUNCTION f()", getConnectContext());
        UtFrameUtils.parseStmtWithNewParserNotIncludeAnalyzer("DROP FUNCTION f(int)", getConnectContext());
        UtFrameUtils.parseStmtWithNewParserNotIncludeAnalyzer(
                "DROP FUNCTION f(int, ...)", getConnectContext());
        UtFrameUtils.parseStmtWithNewParserNotIncludeAnalyzer(
                "DROP FUNCTION db.f(int, char(2))", getConnectContext());
    }

    @Test
    public void testStatistics() throws Exception {
        analyzeFail("select corr(v1,3) from t0");
        analyzeFail("select covar_samp(v1,3) from t0");
        analyzeFail("select covar_samp(3,v1) from t0");
        analyzeFail("select covar_pop(v1,3) from t0");
        analyzeFail("select corr(v1) from t0");
    }

    @Test
    public void testTypeofFunction() throws Exception {
        analyzeFail("select typeof(cast(1 as tinyint),  cast(1 as int))");
        analyzeFail("select typeof()");
    }

    @Test
    public void testFieldFunction() throws Exception {
        analyzeSuccess("select field(1, 2, 2)");
        analyzeSuccess("select field(1, 2.0, 2.1)");
        analyzeSuccess("select field(1, 'a', 2.1)");
        analyzeSuccess("select field(1, 'a', 2.1, NULL)");
        analyzeSuccess("select field(NULL, 'a', 2.1, NULL)");
        analyzeFail("select field((1,2), (1,2))");
        analyzeFail("select field((1,2), 'a')");
        analyzeFail("select field(1)");
        analyzeFail("select field((1,2))");
    }

    @Test
    public void testArrayGenerate() throws Exception {
        analyzeSuccess("select array_generate(1, 5)");
        analyzeSuccess("select array_generate(1, array_length(split('a,b,c', ',')))");
        analyzeFail("select array_generate('a')");
        analyzeFail("select array_generate(1, 5, 'a')");
        analyzeFail("select array_generate(1, 2, 3, 4)");
    }

    @Test
    public void testSecToTime() throws Exception {
        analyzeFail("select sec_to_time()");
        analyzeSuccess("select sec_to_time(0)");
        analyzeSuccess("select sec_to_time(1)");
        analyzeSuccess("select sec_to_time(-1)");
        analyzeSuccess("select sec_to_time(3024000)");
        analyzeSuccess("select sec_to_time(-3024000)");
    }

    @Test
    public void testStringAgg() throws Exception {
        // Test basic STRING_AGG to GROUP_CONCAT conversion
        QueryStatement stmt = (QueryStatement) analyzeSuccess("select string_agg(ta, ',') from tall");
        QueryRelation relation = stmt.getQueryRelation();
        Assertions.assertTrue(relation instanceof SelectRelation);
        SelectRelation selectRelation = (SelectRelation) relation;
        Assertions.assertTrue(selectRelation.getOutputExpression().get(0) instanceof FunctionCallExpr);
        FunctionCallExpr functionCallExpr = (FunctionCallExpr) selectRelation.getOutputExpression().get(0);
        Assertions.assertEquals(FunctionSet.GROUP_CONCAT, functionCallExpr.getFunctionName());
        Assertions.assertEquals(2, functionCallExpr.getChildren().size());

        // Test STRING_AGG with ORDER BY
        stmt = (QueryStatement) analyzeSuccess("select string_agg(ta, ',' order by ta) from tall");
        relation = stmt.getQueryRelation();
        selectRelation = (SelectRelation) relation;
        functionCallExpr = (FunctionCallExpr) selectRelation.getOutputExpression().get(0);
        Assertions.assertEquals(FunctionSet.GROUP_CONCAT, functionCallExpr.getFunctionName());
        Assertions.assertNotNull(functionCallExpr.getParams().getOrderByElements());
        Assertions.assertEquals(1, functionCallExpr.getParams().getOrderByElements().size());

        // Test STRING_AGG with ORDER BY multiple columns
        stmt = (QueryStatement) analyzeSuccess("select string_agg(ta, ',' order by ta, tb desc) from tall");
        relation = stmt.getQueryRelation();
        selectRelation = (SelectRelation) relation;
        functionCallExpr = (FunctionCallExpr) selectRelation.getOutputExpression().get(0);
        Assertions.assertEquals(FunctionSet.GROUP_CONCAT, functionCallExpr.getFunctionName());
        Assertions.assertEquals(2, functionCallExpr.getParams().getOrderByElements().size());

        // Test STRING_AGG with DISTINCT
        stmt = (QueryStatement) analyzeSuccess("select string_agg(distinct ta, ',') from tall");
        relation = stmt.getQueryRelation();
        selectRelation = (SelectRelation) relation;
        functionCallExpr = (FunctionCallExpr) selectRelation.getOutputExpression().get(0);
        Assertions.assertEquals(FunctionSet.GROUP_CONCAT, functionCallExpr.getFunctionName());
        Assertions.assertTrue(functionCallExpr.getParams().isDistinct());

        // Test STRING_AGG with DISTINCT and ORDER BY
        stmt = (QueryStatement) analyzeSuccess("select string_agg(distinct ta, ',' order by ta) from tall");
        relation = stmt.getQueryRelation();
        selectRelation = (SelectRelation) relation;
        functionCallExpr = (FunctionCallExpr) selectRelation.getOutputExpression().get(0);
        Assertions.assertEquals(FunctionSet.GROUP_CONCAT, functionCallExpr.getFunctionName());
        Assertions.assertTrue(functionCallExpr.getParams().isDistinct());
        Assertions.assertEquals(1, functionCallExpr.getParams().getOrderByElements().size());

        // Test STRING_AGG in various contexts
        analyzeSuccess("select string_agg(ta, '-') from tall group by tb");
        analyzeSuccess("select tb, string_agg(ta, '|') from tall group by tb");
        analyzeSuccess("select string_agg(cast(ti as varchar), ',') from tall");
        analyzeSuccess("select string_agg(concat(ta, tb), ',') from tall");
        analyzeSuccess("select string_agg(ta, ' ') from tall where tb = 'test'");

        // Test STRING_AGG error cases - invalid syntax
        analyzeFail("select string_agg(ta) from tall",
                "No matching function with signature: string_agg(varchar(20))");
        analyzeFail("select string_agg(distinct ta) from tall",
                "Getting syntax error");
        analyzeFail("select string_agg(ta, ',', 'extra') from tall",
                "No matching function with signature: string_agg(varchar(20), varchar, varchar)");
        analyzeFail("select string_agg() from tall",
                "No matching function with signature: string_agg()");

        // Test STRING_AGG vs GROUP_CONCAT equivalence
        stmt = (QueryStatement) analyzeSuccess("select string_agg(ta, '|' order by ta desc) from tall");
        QueryStatement stmt2 =
                (QueryStatement) analyzeSuccess("select group_concat(ta order by ta desc separator '|') from tall");
        relation = stmt.getQueryRelation();
        QueryRelation relation2 = stmt2.getQueryRelation();
        selectRelation = (SelectRelation) relation;
        SelectRelation selectRelation2 = (SelectRelation) relation2;
        functionCallExpr = (FunctionCallExpr) selectRelation.getOutputExpression().get(0);
        FunctionCallExpr functionCallExpr2 = (FunctionCallExpr) selectRelation2.getOutputExpression().get(0);
        Assertions.assertEquals(functionCallExpr.getFunctionName(), functionCallExpr2.getFunctionName());
        Assertions.assertEquals(functionCallExpr.getChildren().size(), functionCallExpr2.getChildren().size());
    }

    @Test
    public void testLagLeadFunction() throws Exception {
        analyzeSuccess("select lag(ta, 2, tc) over() from test_laglead");
        analyzeSuccess("select lead(ta, 2, tc) over() from test_laglead");
        analyzeSuccess("select lag(ta ignore nulls, 2, tc) over() from test_laglead");
        analyzeSuccess("select lead(ta ignore nulls, 2, tc) over() from test_laglead");
        analyzeSuccess("select lag(ta, 1, NULL) over() from test_laglead");
        analyzeSuccess("select lead(ta, 1, NULL) over() from test_laglead");

        // Prefer third parameter's type when non-null (VARCHAR/ARRAY/JSON),
        // and cast first/third arguments to the target type
        analyzeSuccess("select lag(ta, 1, tc) over(order by tb) from test_laglead");
        analyzeSuccess("select lead(ta, 1, tc) over(order by tb) from test_laglead");

        // IGNORE NULLS with third parameter column
        analyzeSuccess("select lag(ta ignore nulls, 2, tc) over(order by tb) from test_laglead");
        analyzeSuccess("select lead(ta ignore nulls, 2, tc) over(order by tb) from test_laglead");

        // Error cases: non-constant offset, invalid arg count
        analyzeFail("select lag(ta, tb, tc) over() from test_laglead",
                "The offset parameter of LEAD/LAG must be a constant positive integer");
        // Single-argument LEAD/LAG is valid: offset/default will be filled by transformer
        analyzeSuccess("select lead(ta) over() from test_laglead");
        analyzeSuccess("select lag(ta) over() from test_laglead");
    }

    // ========== Named Arguments Tests ==========

    @Test
    public void testMixingNamedAndPositionalArguments() {
        // Test mixing named and positional arguments - should fail
        // With grammar separation, mixing is now a syntax error (not semantic)
        // namedArgsFunctionCall only accepts namedArgumentList
        // simpleFunctionCall only accepts expression list
        analyzeFail("select concat('hello', sep => ', ')",
                "Unexpected input");

        // Positional first, then named - should fail
        analyzeFail("select substr('hello', len => 3)",
                "Unexpected input");

        // Named first, then positional - should fail with syntax error
        analyzeFail("select substr(str => 'hello', 1)",
                "Unexpected input");
    }

    @Test
    public void testMixingNamedAndPositionalArgumentsSpecialFunctions() {
        // Special handler functions should also validate mixing
        // With grammar separation, mixing is now caught at parse time

        // LPAD - special handler in AstBuilder
        analyzeFail("select lpad('hello', len => 10)",
                "Unexpected input");

        // Multiple positional then named
        analyzeFail("select concat('a', 'b', sep => ',')",
                "Unexpected input");

        // RPAD
        analyzeFail("select rpad('hi', size => 5)",
                "Unexpected input");
    }

    @Test
    public void testPurePositionalArguments() {
        // Pure positional arguments should work normally
        analyzeSuccess("select concat('hello', 'world')");
        analyzeSuccess("select substr('hello', 1, 3)");
        analyzeSuccess("select lpad('hi', 5, '*')");
        analyzeSuccess("select rpad('hi', 5, '*')");
    }

    @Test
    public void testPureNamedArgumentsOnUnsupportedFunction() {
        // For functions WITHOUT special handling in AstBuilder,
        // pure named arguments should fail with clear error message

        // Note: Functions with special handling (substr, lpad, etc.)
        // will strip NamedArgument wrappers and treat them as positional,
        // so they will succeed (by design, for now)

        // array_length has no special handling - should fail with clear message
        analyzeFail("select array_length(arr => [1,2,3])",
                "does not support named arguments");
    }
}
