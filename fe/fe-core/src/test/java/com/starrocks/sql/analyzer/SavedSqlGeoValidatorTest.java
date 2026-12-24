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

import com.starrocks.catalog.Column;
import com.starrocks.catalog.MaterializedIndexMeta;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.View;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.persist.proto.ColumnPB;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.ast.CreateViewStmt;
import com.starrocks.sql.ast.ParseNode;
import com.starrocks.sql.ast.QueryPeriod;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.TableFunctionRelation;
import com.starrocks.sql.ast.TableRelation;
import com.starrocks.sql.ast.UnitIdentifier;
import com.starrocks.sql.ast.expression.ArrayExpr;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.ast.expression.IntervalLiteral;
import com.starrocks.sql.ast.expression.NamedArgument;
import com.starrocks.sql.ast.expression.Parameter;
import com.starrocks.sql.ast.pipe.CreatePipeStmt;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.type.ArrayType;
import com.starrocks.type.GeoType;
import com.starrocks.type.GeoTypeDescriptor;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SavedSqlGeoValidatorTest {
    private static final String ERROR = "Nested GEOGRAPHY/GEOMETRY types are not supported in saved SQL definitions";
    private static final String MV_COLUMN_ERROR =
            "GEOGRAPHY/GEOMETRY types are not supported as materialized view columns";
    private static final String BASE = " FROM geo_src";
    private static final String PIVOT = "SELECT * FROM geo_src PIVOT ("
            + "ARRAY_AGG(id ORDER BY cardinality([named_struct('g',%s),named_struct('g',NULL)])) FOR wkt IN ('test' AS a))";
    private static final String TABLE_OPTIONS =
            " DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES('replication_num'='1')";
    private static final String MV_OPTIONS =
            " DISTRIBUTED BY HASH(id) BUCKETS 1 REFRESH MANUAL PROPERTIES('replication_num'='1') AS ";
    private static final String PIPE =
            "CREATE PIPE bad_pipe AS INSERT INTO geo_src SELECT col_int,col_string "
                    + "FROM FILES('path'='fake://somewhere/1.parquet','format'='parquet') WHERE ";
    private static final String CREATE_TABLE = "CREATE TABLE %s(id INT NOT NULL,wkt VARCHAR(80),%s)";
    private static StarRocksAssert sql;
    private static ConnectContext context;
    private static boolean oldEnableUdf;

    @BeforeAll
    static void setup() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        context = UtFrameUtils.createDefaultCtx();
        sql = new StarRocksAssert(context).withDatabase("saved_geo").useDatabase("saved_geo");
        sql.withTable("CREATE TABLE geo_src(id INT NOT NULL,wkt VARCHAR(80))" + TABLE_OPTIONS);
        oldEnableUdf = Config.enable_udf;
        Config.enable_udf = true;
    }

    @AfterAll
    static void restoreConfig() {
        Config.enable_udf = oldEnableUdf;
    }

    @Test
    void checksSavedSqlWithRestoredKarneyGeography() throws Exception {
        // Match the GEOGRAPHY fixture from CatalogTypeProtoTest.testNativeGeoDescriptorsSurviveV2AndV3.
        GeoTypeDescriptor descriptor = new GeoTypeDescriptor(GeoTypeDescriptor.LogicalType.GEOGRAPHY,
                GeoTypeDescriptor.EdgeAlgorithm.KARNEY, "EPSG:4326", 4326);
        Column source = new Column("g", GeoType.createGeographyType(descriptor), true);
        var metastore = context.getGlobalStateMgr().getLocalMetastore();
        int variant = 0;
        for (Column restored : List.of(GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(source), Column.class),
                Column.fromProto(ColumnPB.parseFrom(source.toProto().toByteArray())))) {
            int suffix = variant++;
            String tableName = "karney_src_" + suffix;
            sql.withTable("CREATE TABLE " + tableName + "(id INT NOT NULL, g VARCHAR(80))" + TABLE_OPTIONS);
            Table table = metastore.getTable("saved_geo", tableName);
            // Seed FE catalog metadata only. Native GEO columns are not admitted by CREATE TABLE.
            table.getColumn("g").setType(restored.getType());
            assertEquals(descriptor, assertInstanceOf(GeoType.class, restored.getType()).getGeoDescriptor());

            String from = " FROM " + tableName;
            String viewName = "scalar_karney_" + suffix;
            sql.ddl("CREATE VIEW " + viewName + " AS SELECT g" + from);
            View view = assertInstanceOf(View.class, metastore.getTable("saved_geo", viewName));
            assertFalse(view.getInlineViewDef().contains("GEOGRAPHY"), view.getInlineViewDef());
            QueryStatement replay = view.getQueryStatement();
            Analyzer.analyze(replay, context);
            Expr output = replay.getQueryRelation().getOutputExpression().get(0);
            assertEquals(descriptor, assertInstanceOf(GeoType.class, output.getType()).getGeoDescriptor());

            CreateViewStmt cast = (CreateViewStmt) SqlParser.parseSingleStatement(
                    "CREATE VIEW cast_karney AS SELECT CAST(g AS GEOGRAPHY) AS g" + from,
                    context.getSessionVariable().getSqlMode());
            assertTrue(assertThrows(SemanticException.class, () -> Analyzer.analyze(cast, context))
                    .getDetailMsg().contains("Invalid type cast"));
            assertNull(cast.getInlineViewDef());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"ST_GeogFromText(wkt)", "ST_GeomFromText(wkt,'EPSG:03857')"})
    void checksWriteBoundaries(String geo) throws Exception {
        String suffix = geo.startsWith("ST_Geog") ? "gg" : "gm";
        String view = "v_" + suffix;
        String mvName = "am_" + suffix;
        String table = "gc_" + suffix;
        String scalar = "ST_AsText(" + geo + ")";
        String query = "SELECT id," + scalar + " AS v" + BASE;
        String column = "v VARCHAR(128) AS (" + scalar + ")";
        sql.ddl("CREATE VIEW " + view + " AS " + query);
        sql.ddl("CREATE OR REPLACE VIEW " + view + " AS " + query);
        sql.ddl("ALTER VIEW " + view + " AS " + query);
        sql.ddl("CREATE MATERIALIZED VIEW " + mvName + MV_OPTIONS
                + "SELECT id," + scalar + " AS keep_value,wkt AS removable" + BASE);
        analyze("CREATE MATERIALIZED VIEW sync_scalar AS " + query);
        analyze("CREATE FUNCTION f_scalar(wkt STRING) RETURNS " + scalar);
        analyze("CREATE FUNCTION f_geo(wkt STRING) RETURNS " + geo);
        reject("CREATE FUNCTION f_geo_array(wkt STRING) RETURNS [" + geo + "]");
        reject("CREATE FUNCTION f_geo_subscript(wkt STRING) RETURNS [" + geo + "][1]");
        sql.ddl(CREATE_TABLE.formatted(table, column) + TABLE_OPTIONS);
        analyze("ALTER TABLE " + table + " MODIFY COLUMN " + column);
        analyze("ALTER TABLE " + table + " ADD COLUMN " + column.replace("v VARCHAR", "v1 VARCHAR"));
        analyze("ALTER TABLE " + table + " ADD COLUMN (" + column.replace("v VARCHAR", "v2 VARCHAR") + ")");
        sql.ddl("CREATE BASELINE ON " + query + " USING " + query);
        CreatePipeStmt pipe = (CreatePipeStmt) analyze(PIPE + scalar.replace("wkt", "col_string") + " IS NOT NULL");

        MaterializedView mv = (MaterializedView) context.getGlobalStateMgr().getLocalMetastore()
                .getTable("saved_geo", mvName);
        String savedMv = mv.getViewDefineSql();
        String savedTable = sql.showCreateTable("SHOW CREATE TABLE " + table);

        for (String expr : List.of("cardinality([" + geo + "])", "ST_AsText(map{1:" + geo + "}[1])",
                "ST_AsText((named_struct('geo'," + geo + ")).geo)")) {
            String nested = "SELECT id," + expr + " AS v" + BASE;
            String generated = (expr.startsWith("cardinality") ? "INT" : "VARCHAR(128)") + " AS (" + expr + ")";
            String nestedView = view + "_nested";
            sql.ddl("CREATE OR REPLACE VIEW " + nestedView + " AS " + nested);
            analyze("SELECT v FROM " + nestedView);
            analyze("CREATE MATERIALIZED VIEW sync_nested AS " + nested);
            sql.ddl("CREATE OR REPLACE FUNCTION f_nested(wkt STRING) RETURNS " + expr);
            analyze("SELECT f_nested(wkt)" + BASE);
            analyze(CREATE_TABLE.formatted("nested_gc", "v " + generated) + TABLE_OPTIONS);
            analyze("ALTER TABLE " + table + " ADD COLUMN added " + generated);
            analyze("ALTER TABLE " + table + " ADD COLUMN (added " + generated + ")");
            analyze("ALTER TABLE " + table + " MODIFY COLUMN v " + generated);
            reject("CREATE BASELINE USING " + nested);
            reject("CREATE BASELINE ON " + nested + " USING " + query);
            assertEquals(savedTable, sql.showCreateTable("SHOW CREATE TABLE " + table));
        }

        for (String expr : List.of(geo, "[" + geo + "]")) {
            reject("CREATE MATERIALIZED VIEW bad_async" + MV_OPTIONS + "SELECT id, " + expr + " AS g" + BASE,
                    MV_COLUMN_ERROR);
            reject("ALTER MATERIALIZED VIEW " + mvName + " ADD COLUMN bad AS " + expr, MV_COLUMN_ERROR);
            assertNull(mv.getColumn("bad"));
            assertEquals(savedMv, mv.getViewDefineSql());
        }

        GeoTypeDescriptor descriptor = suffix.equals("gg") ? GeoTypeDescriptor.geography("OGC:CRS84")
                : new GeoTypeDescriptor(GeoTypeDescriptor.LogicalType.GEOMETRY,
                        GeoTypeDescriptor.EdgeAlgorithm.PLANAR, "EPSG:03857", 3857);
        sql.ddl("ALTER MATERIALIZED VIEW " + mvName + " ADD COLUMN added AS cardinality([" + geo + "])");
        assertMaterializedViewArrayDescriptor(mv, descriptor);
        sql.ddl("ALTER MATERIALIZED VIEW " + mvName + " DROP COLUMN removable");
        assertNull(mv.getColumn("removable"));
        assertMaterializedViewArrayDescriptor(mv, descriptor);
        assertAll(
                () -> checkQueryTraversal(geo, view),
                () -> assertNested(analyze(PIVOT.formatted(geo))),
                () -> checkRoundTrips(geo),
                () -> checkDetachedExpressions(geo),
                () -> roundTrip(pipe.getInsertStmt()),
                () -> roundTrip(query),
                () -> roundTrip(savedMv));
    }

    @Test
    void restoresGeneratedColumnGeoExpressionFromCatalog() throws Exception {
        String tableName = "gc_geo_descriptor";
        sql.ddl(CREATE_TABLE.formatted(tableName,
                "v VARCHAR(128) AS (ST_AsText([ST_GeomFromText(wkt, 'EPSG:03857')][1]))") + TABLE_OPTIONS);
        Table table = context.getGlobalStateMgr().getLocalMetastore().getTable("saved_geo", tableName);
        Column restored = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(table.getColumn("v")), Column.class);
        Expr expression = restored.getGeneratedColumnExpr(table.getIdToColumn());
        Scope scope = new Scope(RelationId.anonymous(), new RelationFields(table.getBaseSchema().stream()
                .map(column -> new Field(column.getName(), column.getType(), null, null)).toList()));
        ExpressionAnalyzer.analyzeExpression(expression, new AnalyzeState(), scope, context);
        assertGeometryDescriptor(expression);
    }

    private static void assertMaterializedViewArrayDescriptor(MaterializedView mv, GeoTypeDescriptor descriptor)
            throws Exception {
        assertNotNull(mv.getColumn("added"));
        String saved = mv.getViewDefineSql();
        assertEquals(saved, mv.getSimpleDefineSql());
        assertEquals(saved, mv.getOriginalViewDefineSql());
        QueryStatement query = (QueryStatement) analyze(saved);
        List<Expr> outputs = query.getQueryRelation().getOutputExpression();
        Expr array = outputs.get(outputs.size() - 1).getChild(0);
        ArrayType arrayType = assertInstanceOf(ArrayType.class, array.getType());
        GeoType item = assertInstanceOf(GeoType.class, arrayType.getItemType());
        assertEquals(descriptor, item.getGeoDescriptor());
    }

    @ParameterizedTest
    @ValueSource(strings = {"ST_GeogFromText(wkt)", "ST_GeomFromText(wkt,'EPSG:03857')"})
    void rejectsSyncMvGeoColumns(String geo) {
        for (String expr : List.of(geo, "[" + geo + "]")) {
            StatementBase stmt = SqlParser.parseSingleStatement(
                    "CREATE MATERIALIZED VIEW bad_sync AS SELECT id," + expr + " AS v" + BASE,
                    context.getSessionVariable().getSqlMode());
            SemanticException error = assertThrows(SemanticException.class, () -> Analyzer.analyze(stmt, context));
            assertTrue(error.getMessage().contains(
                    "GEOGRAPHY/GEOMETRY types are not supported as synchronous materialized view columns"),
                    error::getMessage);
        }
    }

    @Test
    void restoresSyncMvGeoExpressionsFromIndexMetadata() throws Exception {
        String mvName = "sync_geo_len";
        sql.withMaterializedView("CREATE MATERIALIZED VIEW " + mvName + " AS SELECT id,"
                + "length(ST_AsText([ST_GeomFromText(wkt, 'EPSG:03857')][1])) AS n" + BASE);
        try {
            var metastore = context.getGlobalStateMgr().getLocalMetastore();
            OlapTable table = assertInstanceOf(OlapTable.class, metastore.getTable("saved_geo", "geo_src"));
            MaterializedIndexMeta index = table.getIndexMetaByMetaId(table.getIndexMetaIdByName(mvName));
            MaterializedIndexMeta restored = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(index),
                    MaterializedIndexMeta.class);
            String savedSql = restored.getViewDefineSql();
            assertTrue(savedSql.contains("ARRAY<GEOMETRY('EPSG:03857')>"), savedSql);
            QueryStatement query = (QueryStatement) analyze(savedSql);
            assertGeometryDescriptor(query.getQueryRelation().getOutputExpression().get(1));

            OlapTable reloaded = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(table), OlapTable.class);
            reloaded.resolveSyncMvDefinitions();
            Column column = reloaded.getIndexMetaByMetaId(index.getIndexMetaId()).getSchema().stream()
                    .filter(c -> c.getName().equals("mv_n")).findFirst().orElseThrow();
            assertGeometryDescriptor(column.getDefineExpr());
        } finally {
            sql.dropMaterializedView(mvName);
        }
    }

    private static void assertGeometryDescriptor(Expr expression) {
        List<ArrayExpr> arrays = new ArrayList<>();
        expression.collect(ArrayExpr.class, arrays);
        assertEquals(1, arrays.size());
        ArrayExpr array = arrays.get(0);
        ArrayType type = assertInstanceOf(ArrayType.class, array.getType());
        GeoTypeDescriptor expected = new GeoTypeDescriptor(GeoTypeDescriptor.LogicalType.GEOMETRY,
                GeoTypeDescriptor.EdgeAlgorithm.PLANAR, "EPSG:03857", 3857);
        assertEquals(expected, assertInstanceOf(GeoType.class, type.getItemType()).getGeoDescriptor());
        assertEquals(expected, assertInstanceOf(GeoType.class, array.getChild(0).getType()).getGeoDescriptor());
    }

    private static void checkQueryTraversal(String geo, String view) throws Exception {
        String card = "cardinality([" + geo + "])";
        String leaf = geo.replace("wkt", "'POINT (1 2)'");
        String constant = "cardinality([" + leaf + "])";
        for (String query : List.of("SELECT id" + BASE + " WHERE " + card + " > 0",
                "SELECT a.id FROM geo_src a JOIN geo_src b ON a.id=b.id AND "
                        + card.replace("wkt", "a.wkt") + " > 0",
                "WITH c AS (SELECT " + card + " AS n" + BASE + ") SELECT 1 FROM c",
                "SELECT (SELECT " + constant + ")",
                "SELECT 1 FROM (VALUES (" + constant + ")) t(n)",
                "SELECT id FROM geo_src, UNNEST([" + geo + "])",
                "SELECT 1 AS n UNION ALL SELECT " + card + BASE)) {
            assertNested(analyze(query));
        }
        String ordered = "(SELECT 1 AS id) ORDER BY " + constant;
        String cte = "WITH c AS (SELECT [" + leaf + "] AS a) ";
        assertAll(
                () -> assertNested(analyze(ordered)),
                () -> assertNested(analyze("(" + cte + "SELECT 1 AS id FROM c) ORDER BY 1")),
                () -> assertNested(analyze(cte + "(SELECT 1 AS id FROM c) ORDER BY 1")),
                () -> assertNested(analyze("SELECT id FROM (" + ordered + " LIMIT 1) t")),
                () -> assertNested(analyze(
                        "SELECT id FROM ((SELECT id FROM geo_src) ORDER BY " + constant + " LIMIT 1) t")));

        roundTrip("SELECT id FROM " + view + " UNION ALL SELECT id" + BASE + " ORDER BY id");
        roundTrip("WITH c AS (SELECT n FROM TABLE(UNNEST([1])) t(n)) SELECT n FROM c");
        roundTrip("SELECT a.id FROM geo_src a JOIN [skew|b.id(1)] geo_src b ON a.id=b.id");
        roundTrip("SELECT * FROM geo_src PIVOT (SUM(id) FOR wkt IN ('test' AS a))");
    }

    private static void checkRoundTrips(String geo) {
        List<Executable> checks = new ArrayList<>();
        for (String shape : List.of(PIVOT,
                "SELECT ARRAY_AGG(id ORDER BY cardinality([%s])) AS a" + BASE,
                "SELECT GROUP_CONCAT(wkt ORDER BY cardinality([%s]) SEPARATOR '|') AS a" + BASE,
                "SELECT SUM(id) OVER (PARTITION BY cardinality([%s]) ORDER BY id "
                        + "ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING) AS a" + BASE,
                "SELECT ROW_NUMBER() OVER (PARTITION BY id ORDER BY cardinality([%s])) AS a" + BASE,
                "SELECT id FROM geo_src CROSS JOIN LATERAL UNNEST([%s]) AS u(x)",
                "SELECT id FROM geo_src, generate_series(1, cardinality([%s])) AS s(n)",
                "SELECT id" + BASE + " UNION ALL (SELECT cardinality([%s]) AS id" + BASE + " ORDER BY id LIMIT 1)",
                "SELECT id" + BASE + " WHERE EXISTS (SELECT 1" + BASE + " WHERE cardinality([%s]) > 0)",
                "SELECT count(*) AS n" + BASE + " GROUP BY cardinality([%s])",
                "SELECT count(*) AS n" + BASE + " GROUP BY GROUPING SETS ((cardinality([%s])), (id))",
                "SELECT count(*) AS n" + BASE + " HAVING SUM(cardinality([%s])) > 0")) {
            checks.add(() -> assertNested(analyze(shape.formatted(geo))));
            checks.add(() -> roundTrip(shape.formatted("id")));
        }

        String normalized = "SELECT 1 FROM TABLE(UNNEST([%s])) AS t(n)";
        checks.add(() -> assertNested(analyze(normalized.formatted(geo.replace("wkt", "'POINT (1 2)'")))));
        List.of(normalized.formatted("1"),
                "SELECT id" + BASE + " WHERE cardinality([id]) > 0",
                "SELECT a.id FROM geo_src a JOIN geo_src b ON a.id=b.id AND cardinality([a.id]) > 0",
                "WITH c AS (SELECT cardinality([id]) AS n" + BASE + ") SELECT 1 FROM c",
                "SELECT (SELECT cardinality([1])) AS n",
                "SELECT 1 AS id FROM (VALUES (cardinality([1]))) t(n)",
                "(SELECT 1 AS id) ORDER BY cardinality([1])",
                "(WITH c AS (SELECT [1] AS a) SELECT 1 AS id FROM c) ORDER BY 1",
                "WITH c AS (SELECT [1] AS a) (SELECT 1 AS id FROM c) ORDER BY 1",
                "SELECT id FROM ((SELECT id" + BASE + ") ORDER BY cardinality([id]) LIMIT 1) t",
                "SELECT cardinality([id]) AS a, map{1:wkt}[1] AS m, (named_struct('g',id)).g AS s" + BASE)
                .forEach(statement -> checks.add(() -> roundTrip(statement)));
        assertAll(checks);
    }

    private static void checkDetachedExpressions(String geo) throws Exception {
        String card = "cardinality([" + geo + "])";
        QueryStatement query = (QueryStatement) analyze("SELECT " + card + " AS n" + BASE);
        SelectRelation select = (SelectRelation) query.getQueryRelation();
        Expr expr = select.getOutputExpression().get(0);
        TableRelation table = (TableRelation) select.getRelation();
        detachedExpressions(table, expr).forEach(SavedSqlGeoValidatorTest::assertNested);
        detachedExpressions(table, new IntLiteral(1)).forEach(SavedSqlGeoValidator::validate);

        QueryStatement ordered = (QueryStatement) analyze("SELECT ARRAY_AGG(id ORDER BY " + card + ") AS a" + BASE);
        FunctionCallExpr aggregate = (FunctionCallExpr) ordered.getQueryRelation().getOutputExpression().get(0);
        aggregate.setChild(1, new IntLiteral(1));
        assertNested(aggregate);
    }

    private static List<ParseNode> detachedExpressions(TableRelation table, Expr expr) {
        table.setQueryPeriod(new QueryPeriod(QueryPeriod.PeriodType.VERSION, expr));
        return List.of(table, new Parameter(0, expr), new NamedArgument("arg", expr),
                new IntervalLiteral(expr, new UnitIdentifier("DAY")),
                new TableFunctionRelation(new FunctionCallExpr("generate_series", List.of(new IntLiteral(1), expr))));
    }

    private static void assertNested(ParseNode definition) {
        SemanticException error = assertThrows(SemanticException.class, () -> SavedSqlGeoValidator.validate(definition),
                () -> AstToSQLBuilder.toSQL(definition));
        assertTrue(error.getMessage().contains(ERROR), error::getMessage);
    }

    private static void roundTrip(String statement) throws Exception {
        roundTrip(analyze(statement));
    }

    private static void roundTrip(StatementBase definition) {
        SavedSqlGeoValidator.validate(definition);
        String serialized = AstToSQLBuilder.toSQL(definition);
        assertDoesNotThrow(() -> analyze(serialized), () -> "Could not reanalyze: " + serialized);
    }

    private static StatementBase analyze(String statement) throws Exception {
        return UtFrameUtils.parseStmtWithNewParser(statement, context);
    }

    private static void reject(String statement) {
        reject(statement, ERROR);
    }

    private static void reject(String statement, String message) {
        Exception error = assertThrows(Exception.class, () -> sql.ddl(statement), statement);
        Throwable cause = error instanceof AnalysisException ? error.getCause() : error;
        assertInstanceOf(SemanticException.class, cause, statement);
        assertTrue(cause.getMessage().contains(message), () -> statement + ": " + cause.getMessage());
    }
}
