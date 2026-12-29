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

import com.google.common.collect.Lists;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Dictionary;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.SyncMvDefinitionRecord;
import com.starrocks.common.AlreadyExistsException;
import com.starrocks.common.Config;
import com.starrocks.persist.OriginStatementInfo;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.SqlModeHelper;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.CreateSyncMVStmt;
import com.starrocks.sql.ast.MVColumnItem;
import com.starrocks.sql.ast.OriginStatement;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.expression.CastExpr;
import com.starrocks.sql.ast.expression.CompoundPredicate;
import com.starrocks.sql.ast.expression.DictionaryGetExpr;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprToSql;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.type.AggStateDesc;
import com.starrocks.type.FloatType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.StructField;
import com.starrocks.type.StructType;
import com.starrocks.type.Type;
import com.starrocks.type.VarbinaryType;
import com.starrocks.type.VarcharType;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

import static com.starrocks.catalog.SyncMvDefinitionRecord.recordedType;

public class SyncMvResolveTest {
    private static final String VOLUME = "sv_presign";
    private static final String NOT_ALLOWED = "not allowed in a synchronous materialized view definition";

    private static ConnectContext connectContext;
    private static List<Column> src;
    private static List<Column> literalSrc;

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        connectContext = UtFrameUtils.createDefaultCtx();
        StarRocksAssert starRocksAssert = new StarRocksAssert(connectContext);
        starRocksAssert.withDatabase("test").useDatabase("test")
                .withTable("CREATE TABLE t (k INT NOT NULL, d DECIMAL(18,4), dt DATETIME, s VARCHAR(20), "
                        + "st STRUCT<a INT, b VARCHAR(10)>, f DOUBLE, v INT, w INT) DUPLICATE KEY(k) "
                        + "DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num' = '1')")
                .withTable("CREATE TABLE dict_src (dk INT, dval VARCHAR(10)) DUPLICATE KEY(dk) "
                        + "DISTRIBUTED BY HASH(dk) BUCKETS 1 PROPERTIES('replication_num' = '1')")
                .withTable("CREATE TABLE literal_src (id INT NOT NULL, wkt VARCHAR(80), dt DATETIME, d DATE, "
                        + "dec DECIMAL(18,4), st STRUCT<a INT, b VARCHAR(10)>, j JSON) DUPLICATE KEY(id) "
                        + "DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES('replication_num' = '1')");
        src = ((OlapTable) starRocksAssert.getTable("test", "t")).getBaseSchema();
        literalSrc = ((OlapTable) starRocksAssert.getTable("test", "literal_src")).getBaseSchema();

        Map<String, String> properties = new HashMap<>();
        properties.put("aws.s3.region", "us-east-1");
        properties.put("aws.s3.endpoint", "https://s3.us-east-1.amazonaws.com");
        properties.put("aws.s3.use_aws_sdk_default_behavior", "false");
        properties.put("aws.s3.use_instance_profile", "false");
        properties.put("aws.s3.access_key", "sync_mv_ak");
        properties.put("aws.s3.secret_key", "sync_mv_sk");
        try {
            GlobalStateMgr.getCurrentState().getStorageVolumeMgr().createStorageVolume(VOLUME, "S3",
                    List.of("s3://sync-mv-bucket/media"), properties, Optional.of(true), "");
        } catch (AlreadyExistsException e) {
            // Another test class sharing the cluster may have created it already.
        }

        // A dictionary that has never been refreshed, as at image load.
        GlobalStateMgr.getCurrentState().getDictionaryMgr().addDictionary(new Dictionary(88001L, "dict", "dict_src",
                "default_catalog", "test", Lists.newArrayList("dk"), Lists.newArrayList("dval"), null));
    }

    private static OriginStatementInfo stmt(String select) {
        return new OriginStatementInfo("CREATE MATERIALIZED VIEW m AS " + select, 0);
    }

    private static SyncMvDefinitionRecord record(long sqlMode) {
        return new SyncMvDefinitionRecord(sqlMode, Map.of());
    }

    private static Column col(String name, Type type) {
        return new Column(name, type, true);
    }

    private static List<Column> mv(Column... columns) {
        return List.of(columns);
    }

    private static List<Column> withColumns(List<Column> schema, Column... extra) {
        List<Column> result = new ArrayList<>(schema);
        result.addAll(List.of(extra));
        return result;
    }

    private static List<Column> without(List<Column> schema, String name) {
        return schema.stream().filter(c -> !c.getName().equalsIgnoreCase(name)).collect(Collectors.toList());
    }

    // Restore with a definition record in MODE_DEFAULT.
    private static SyncMvResolution resolve(String select, List<Column> sourceSchema, List<Column> mvSchema,
                                            String dbName) {
        return CreateSyncMVStmtAnalyzer.resolve(stmt(select), null, record(SqlModeHelper.MODE_DEFAULT),
                sourceSchema, mvSchema, dbName);
    }

    private static SyncMvResolution resolve(String select, List<Column> mvSchema) {
        return resolve(select, src, mvSchema, "test");
    }

    // Restore of a record written before definition records existed.
    private static SyncMvResolution legacy(String select, String viewDefineSql, List<Column> sourceSchema,
                                           List<Column> mvSchema) {
        return CreateSyncMVStmtAnalyzer.resolve(stmt(select), viewDefineSql, null, sourceSchema, mvSchema, "test");
    }

    private static SyncMvResolution resolveForCreate(String select) {
        return CreateSyncMVStmtAnalyzer.resolveForCreate(
                new OriginStatement("CREATE MATERIALIZED VIEW m AS " + select, 0), SqlModeHelper.MODE_DEFAULT, src,
                "test");
    }

    private static CreateSyncMVStmt create(String select) throws Exception {
        return (CreateSyncMVStmt) UtFrameUtils.parseStmtWithNewParser("CREATE MATERIALIZED VIEW m AS " + select,
                connectContext);
    }

    private static SyncMvResolution resolved(SyncMvResolution resolution) {
        Assertions.assertTrue(resolution.isResolvable(), resolution.getError());
        return resolution;
    }

    private static MVColumnItem item(SyncMvResolution resolution, String name) {
        return resolved(resolution).getItems().stream().filter(i -> i.getName().equalsIgnoreCase(name)).findFirst()
                .orElseThrow(() -> new AssertionError("no item " + name));
    }

    private static List<String> names(SyncMvResolution resolution) {
        return resolved(resolution).getItems().stream().map(MVColumnItem::getName).collect(Collectors.toList());
    }

    private static List<Column> schemaOf(List<MVColumnItem> items) {
        return items.stream().map(i -> new Column(i.getName(), i.getType(), i.isAllowNull()))
                .collect(Collectors.toList());
    }

    private static void assertItemsMatch(List<MVColumnItem> expected, List<MVColumnItem> actual) {
        Assertions.assertEquals(expected.size(), actual.size());
        for (int i = 0; i < expected.size(); ++i) {
            MVColumnItem e = expected.get(i);
            MVColumnItem a = actual.get(i);
            Assertions.assertEquals(e.getName(), a.getName());
            Assertions.assertEquals(recordedType(e.getType()), recordedType(a.getType()), e.getName());
            Assertions.assertEquals(e.isAllowNull(), a.isAllowNull(), e.getName());
        }
    }

    private static boolean isConcat(Expr expr) {
        return expr instanceof FunctionCallExpr && "concat".equalsIgnoreCase(((FunctionCallExpr) expr).getFunctionName());
    }

    @Test
    public void testResolveMatchesCreateTypes() throws Exception {
        String select = "SELECT k, date_trunc('day', dt) AS d1, round(d, 2) AS r, truncate(d, 2) AS tr, st.a AS sa, "
                + "f * 2 AS fd FROM t";
        List<MVColumnItem> expected = create(select).getMVColumnItemList();
        List<Column> mvSchema = schemaOf(expected);

        SyncMvResolution resolution = resolve(select, mvSchema);
        assertItemsMatch(expected, resolved(resolution).getItems());
        assertItemsMatch(expected, resolved(resolveForCreate(select)).getItems());
        Assertions.assertNotEquals("DOUBLE", recordedType(item(resolution, "mv_tr").getType()));

        SyncMvResolution.Mapping mapping = resolution.mapTo(mvSchema, src);
        Assertions.assertNotNull(mapping.getExprs().get("mv_sa"), mapping.getExprs().toString());
        Assertions.assertTrue(mapping.getMissingColumns().isEmpty(), mapping.getMissingColumns().toString());
    }

    @Test
    public void testResolveUsesStoredSqlMode() {
        String select = "SELECT k, s || 'x' AS c FROM t";
        List<Column> mvSchema = mv(col("k", IntegerType.INT), col("mv_c", new VarcharType(65533)));
        SyncMvResolution concat = CreateSyncMVStmtAnalyzer.resolve(stmt(select), null,
                record(SqlModeHelper.MODE_PIPES_AS_CONCAT), src, mvSchema, "test");
        Assertions.assertTrue(isConcat(item(concat, "mv_c").getDefineExpr()));

        SyncMvResolution or = CreateSyncMVStmtAnalyzer.resolve(stmt(select), null,
                record(SqlModeHelper.MODE_DEFAULT), src, mvSchema, "test");
        Assertions.assertTrue(item(or, "mv_c").getType().isBoolean());
    }

    @Test
    public void testLegacyPrefersViewDefineSql() {
        SyncMvResolution resolution = legacy("SELECT k, s || 'x' AS c FROM t",
                "SELECT k, concat(s, 'x') AS c FROM test.t", src,
                mv(col("k", IntegerType.INT), col("mv_c", new VarcharType(65533))));
        Assertions.assertTrue(isConcat(item(resolution, "mv_c").getDefineExpr()));
    }

    @Test
    public void testLegacyAmbiguousFallbackUnresolvable() {
        String broken = "SELECT broken(";
        List<SyncMvResolution> ambiguous = List.of(
                legacy("SELECT k, s || 'x' AS c FROM t", broken, src,
                        mv(col("k", IntegerType.INT), col("mv_c", new VarcharType(65533)))),
                // Only WHERE depends on sql_mode.
                legacy("SELECT k, s FROM t WHERE s || 'x' = 'ax'", broken, src,
                        mv(col("k", IntegerType.INT), col("s", new VarcharType(20)))),
                // The literal kind depends on sql_mode while every column type stays the same.
                legacy("SELECT k, v FROM t WHERE d > 0.29", broken, src,
                        mv(col("k", IntegerType.INT), col("v", IntegerType.INT))));
        for (SyncMvResolution resolution : ambiguous) {
            Assertions.assertFalse(resolution.isResolvable());
            Assertions.assertTrue(resolution.getError().contains("sql_mode"), resolution.getError());
        }
        resolved(legacy("SELECT k, v + 1 AS x FROM t", broken, src,
                mv(col("k", IntegerType.INT), col("mv_x", IntegerType.BIGINT))));
    }

    @Test
    public void testLegacyTypeChangeKeepsDefinition() {
        // Created under DOUBLE_LITERAL: the column is DOUBLE, while both texts read 1.5 as a DECIMAL by default.
        List<Column> mvSchema = mv(col("k", IntegerType.INT), col("mv_x", FloatType.DOUBLE));
        SyncMvResolution resolution = resolved(legacy("SELECT k, v * 1.5 AS x FROM t",
                "SELECT k, v * 1.5 AS x FROM test.t", src, mvSchema));
        Assertions.assertNotNull(item(resolution, "mv_x").getDefineExpr());
        String change = resolution.getDefinitionChange();
        Assertions.assertNotNull(change);
        Assertions.assertTrue(change.contains("x") && change.contains("DOUBLE"), change);
    }

    @Test
    public void testLegacyRejectedViewDefineSqlChangesDefinition() {
        // The statement gives every column its type, but viewDefineSql, which query rewrite reads and which loads
        // used after a restart, does not: neither the rows nor the rewrite can be trusted.
        List<Column> mvSchema = mv(col("k", IntegerType.INT), col("mv_x", IntegerType.BIGINT));
        for (String viewDefineSql : List.of("SELECT k, v * 1.5 AS x FROM test.t", "SELECT broken(")) {
            SyncMvResolution resolution = resolved(legacy("SELECT k, v + 1 AS x FROM t", viewDefineSql, src, mvSchema));
            Assertions.assertEquals("BIGINT", recordedType(item(resolution, "mv_x").getType()));
            String change = resolution.getDefinitionChange();
            Assertions.assertNotNull(change, viewDefineSql);
            Assertions.assertTrue(change.contains("rebuild the materialized view"), change);
        }
        // Without viewDefineSql the statement alone stands for the view.
        Assertions.assertNull(resolved(legacy("SELECT k, v + 1 AS x FROM t", null, src, mvSchema))
                .getDefinitionChange());
    }

    @Test
    public void testLegacyFloatingPointAccepted() {
        resolved(legacy("SELECT k, f * 2 AS fd FROM t", null, src,
                mv(col("k", IntegerType.INT), col("mv_fd", FloatType.DOUBLE))));
    }

    @Test
    public void testLegacyHiddenColumnSkipsTypeCheck() {
        List<Column> sourceSchema = mv(new Column("k", IntegerType.INT, false), col("v", IntegerType.INT),
                col("mv_x", IntegerType.INT));
        List<Column> mvSchema = mv(new Column("k", IntegerType.INT, false), col("mv_x", IntegerType.INT));
        SyncMvResolution resolution = resolved(legacy("SELECT k, v + 1 AS x FROM t", null, sourceSchema, mvSchema));
        Assertions.assertEquals(List.of("mv_x"), resolution.mapTo(mvSchema, sourceSchema).getHiddenColumns());
    }

    @Test
    public void testResolveBindsBySchemaNotTableName() {
        List<Column> derived = mv(col("k", IntegerType.INT), col("mv_x", IntegerType.BIGINT));
        List<Column> struct = mv(col("k", IntegerType.INT), col("mv_sa", IntegerType.INT));
        resolved(resolve("SELECT k, v + 1 AS x FROM renamed_away", derived));

        resolved(resolve("SELECT k, test.t.v + 1 AS x FROM t", src, derived, "test"));
        // A FROM without a database binds the MV's current database; a column naming another one does not bind.
        Assertions.assertFalse(resolve("SELECT k, test.t.v + 1 AS x FROM t", src, derived, "test2").isResolvable());

        // A database named in FROM is used as parsed.
        resolved(resolve("SELECT k, old_db.t.st.a AS sa FROM old_db.t", src, struct, "test"));
        resolved(resolve("SELECT a.k, a.v + 1 AS x FROM t AS a", derived));

        // A top-level column named like the struct field does not capture the struct path.
        SyncMvResolution resolution = resolve("SELECT k, old_db.t.st.a AS sa FROM old_db.t",
                withColumns(src, col("a", IntegerType.INT)), struct, "test");
        Expr sa = item(resolution, "mv_sa").getDefineExpr();
        Assertions.assertTrue(sa instanceof SlotRef, ExprToSql.toSql(sa));
        Assertions.assertEquals("st.a", ((SlotRef) sa).getColumnName());
    }

    @Test
    public void testRestoreSkipsDroppedProjectedColumn() {
        SyncMvResolution resolution = resolve("SELECT k, w, v + 1 AS x FROM t", without(src, "w"),
                mv(col("k", IntegerType.INT), col("mv_x", IntegerType.BIGINT)), "test");
        Assertions.assertEquals(List.of("k", "mv_x"), names(resolution));
    }

    @Test
    public void testRestoreSkipsDroppedStructFieldProjection() {
        // The MV still has a top-level column named like the struct field.
        SyncMvResolution resolution = resolve("SELECT k, a, st.a AS sa FROM t",
                withColumns(without(src, "st"), col("a", IntegerType.INT)),
                mv(col("k", IntegerType.INT), col("a", IntegerType.INT)), "test");
        Assertions.assertEquals(List.of("k", "a"), names(resolution));
    }

    @Test
    public void testRestoreSkipsDroppedDerivedColumn() {
        String select = "SELECT k, w + 1 AS y, v + 1 AS x FROM t";
        resolved(resolve(select, without(src, "w"),
                mv(col("k", IntegerType.INT), col("mv_x", IntegerType.BIGINT)), "test"));

        SyncMvResolution resolution = resolve(select, without(src, "w"), mv(col("k", IntegerType.INT),
                col("mv_x", IntegerType.BIGINT), col("mv_y", IntegerType.BIGINT)), "test");
        Assertions.assertFalse(resolution.isResolvable());
        Assertions.assertTrue(resolution.getError().contains("'w'"), resolution.getError());
    }

    @Test
    public void testAliasReference() {
        SyncMvResolution resolution = resolve("SELECT k, v + 1 AS x, x * 2 AS y FROM t", mv(col("k", IntegerType.INT),
                col("mv_x", IntegerType.BIGINT), col("mv_y", IntegerType.BIGINT)));
        List<SlotRef> slots = new ArrayList<>();
        item(resolution, "mv_y").getDefineExpr().collect(SlotRef.class, slots);
        Assertions.assertEquals(List.of("v"), slots.stream().map(SlotRef::getColumnName).collect(Collectors.toList()));
    }

    @Test
    public void testMappingHiddenColumn() {
        List<Column> sourceSchema = withColumns(src, col("mv_x", IntegerType.INT), col("mv_p", IntegerType.INT));
        List<Column> mvSchema = mv(col("k", IntegerType.INT), col("mv_p", IntegerType.INT),
                col("mv_x", IntegerType.INT));
        SyncMvResolution resolution = resolved(resolve("SELECT k, mv_p, v + 1 AS x FROM t", sourceSchema, mvSchema,
                "test"));

        SyncMvResolution.Mapping mapping = resolution.mapTo(mvSchema, sourceSchema);
        Assertions.assertFalse(mapping.getExprs().containsKey("mv_x"));
        Assertions.assertFalse(mapping.getExprs().containsKey("mv_p"));
        Assertions.assertEquals(List.of("mv_x"), mapping.getHiddenColumns());
        Assertions.assertTrue(mapping.getMissingColumns().isEmpty(), mapping.getMissingColumns().toString());
    }

    @Test
    public void testResolveUnresolvable() {
        SyncMvResolution resolution = resolve("SELECT k, missing + 1 AS x FROM t",
                mv(col("k", IntegerType.INT), col("mv_x", IntegerType.BIGINT)));
        Assertions.assertFalse(resolution.isResolvable());
        Assertions.assertTrue(resolution.getError().contains("missing"), resolution.getError());
    }

    @Test
    public void testUnsupportedFormsRejected() {
        List<Column> mvSchema = mv(col("k", IntegerType.INT), col("mv_x", IntegerType.BIGINT));
        String[][] cases = {
                {"v + (SELECT 1)", "Subqueries are not supported"},
                {"v + @uv", "Variables are not supported"},
                {"v + @@query_timeout", "Variables are not supported"},
                {"inspect_table_partition_info(s)", NOT_ALLOWED}};
        for (String[] testCase : cases) {
            String select = "SELECT k, " + testCase[0] + " AS x FROM t";
            for (SyncMvResolution resolution : List.of(resolve(select, mvSchema), resolveForCreate(select))) {
                Assertions.assertFalse(resolution.isResolvable(), select);
                Assertions.assertTrue(resolution.getError().contains(testCase[1]), resolution.getError());
            }
        }
    }

    @Test
    public void testForbiddenFunctionsDoNotResolveInDefinitionContext() throws Exception {
        for (String sql : List.of("SELECT inspect_table_partition_info('test.t')",
                "SELECT get_presigned_url('" + VOLUME + "', 's3://b/k')")) {
            ConnectContext definition =
                    CreateSyncMVStmtAnalyzer.buildDefinitionContext(SqlModeHelper.MODE_DEFAULT, "test", null);
            try (var guard = definition.bindScope()) {
                SemanticException e = Assertions.assertThrows(SemanticException.class, () -> Analyzer.analyze(
                        SqlParser.parse(sql, definition.getSessionVariable()).get(0), definition), sql);
                Assertions.assertTrue(e.getMessage().contains(NOT_ALLOWED), e.getMessage());
            }
            QueryStatement query = (QueryStatement) UtFrameUtils.parseStmtWithNewParser(sql, connectContext);
            // Analyzed in an ordinary context, the call is still found and rejected by the explicit check.
            Expr output = ((SelectRelation) query.getQueryRelation()).getOutputExpression().get(0);
            SemanticException e = Assertions.assertThrows(SemanticException.class,
                    () -> SyncMvResolution.checkAllowedFunctions(output), sql);
            Assertions.assertTrue(e.getMessage().contains(NOT_ALLOWED), e.getMessage());
        }
    }

    @Test
    public void testPresignedRejected() throws Exception {
        UtFrameUtils.parseStmtWithNewParser("SELECT get_presigned_url('" + VOLUME + "', s) FROM t", connectContext);

        String select = "SELECT k, get_presigned_url('" + VOLUME + "', s) AS u FROM t";
        Assertions.assertFalse(resolve(select, mv(col("k", IntegerType.INT), col("mv_u", new VarcharType(65533))))
                .isResolvable());
        SyncMvResolution created = resolveForCreate(select);
        Assertions.assertFalse(created.isResolvable());
        Assertions.assertTrue(created.getError().toLowerCase(Locale.ROOT).contains("presigned"), created.getError());

        // A presigned call analyzed in an ordinary context is found by the explicit check.
        QueryStatement query = (QueryStatement) UtFrameUtils.parseStmtWithNewParser(
                "SELECT get_presigned_url('" + VOLUME + "', s) FROM t", connectContext);
        Expr output = ((SelectRelation) query.getQueryRelation()).getOutputExpression().get(0);
        SemanticException e = Assertions.assertThrows(SemanticException.class,
                () -> SyncMvResolution.checkAllowedFunctions(output));
        Assertions.assertTrue(e.getMessage().contains("Presigned functions"), e.getMessage());
    }

    @Test
    public void testDictionaryGetResolvesBeforeRefresh() {
        String select = "SELECT k, dictionary_get('dict', v) AS dv FROM t";
        Type dictType = new StructType(Lists.newArrayList(new StructField("dval", new VarcharType(10))));
        SyncMvResolution resolution = resolve(select, mv(col("k", IntegerType.INT), col("mv_dv", dictType)));
        List<DictionaryGetExpr> calls = new ArrayList<>();
        item(resolution, "mv_dv").getDefineExpr().collect(DictionaryGetExpr.class, calls);
        Assertions.assertEquals(1, calls.size());
        Assertions.assertFalse(calls.get(0).getSkipStateCheck());

        // CREATE still checks the dictionary state.
        SyncMvResolution created = resolveForCreate(select);
        Assertions.assertFalse(created.isResolvable());
        Assertions.assertTrue(created.getError().contains("UNINITIALIZED"), created.getError());

        // A lookup nested in another one is not checked either.
        String nested = "SELECT k, dictionary_get('dict', CAST(dictionary_get('dict', v).dval AS INT)) AS dv FROM t";
        resolution = resolve(nested, mv(col("k", IntegerType.INT), col("mv_dv", dictType)));
        calls.clear();
        item(resolution, "mv_dv").getDefineExpr().<Expr, DictionaryGetExpr>collectAll(
                e -> e instanceof DictionaryGetExpr, calls);
        Assertions.assertEquals(2, calls.size());
        Assertions.assertTrue(calls.stream().noneMatch(DictionaryGetExpr::getSkipStateCheck));
    }

    @Test
    public void testDictionaryGetInSqlFunctionResolvesBeforeRefresh() throws Exception {
        Dictionary dict = GlobalStateMgr.getCurrentState().getDictionaryMgr().getDictionaryByName("dict");
        boolean udfEnabled = Config.enable_udf;
        try {
            // The function body is analyzed when the function is created, after a refresh.
            dict.setFinished(0, 1);
            new StarRocksAssert(connectContext).withFunction(
                    "CREATE FUNCTION f_dict(x INT) RETURNS dictionary_get('dict', x).dval");
            dict.resetState();
            Config.enable_udf = true;
            String select = "SELECT k, v FROM t WHERE f_dict(v) = 'a'";
            resolved(resolve(select, mv(col("k", IntegerType.INT), col("v", IntegerType.INT))));

            // CREATE still checks the dictionary state; the error names the function body that failed.
            SyncMvResolution created = resolveForCreate(select);
            Assertions.assertFalse(created.isResolvable());
            Assertions.assertTrue(created.getError().contains("DICTIONARY_GET('dict'"), created.getError());
        } finally {
            dict.resetState();
            Config.enable_udf = udfEnabled;
        }
    }

    @Test
    public void testAliasQualifierWithDatabase() {
        List<Column> derived = mv(col("k", IntegerType.INT), col("mv_x", IntegerType.BIGINT));
        List<Column> struct = mv(col("k", IntegerType.INT), col("mv_sa", IntegerType.INT));
        for (String dbName : List.of("test", "test2")) {
            resolved(resolve("SELECT a.k, test.a.v + 1 AS x FROM test.t AS a", src, derived, dbName));
            resolved(resolve("SELECT a.k, test.a.st.a AS sa FROM test.t AS a", src, struct, dbName));
        }
    }

    @Test
    public void testCatalogQualifiedColumns() {
        String select = "SELECT k, v FROM t WHERE default_catalog.test.t.st[1] > 0 "
                + "AND default_catalog.test.t.st IS NOT NULL AND default_catalog.test.t.v > 0";
        resolved(resolveForCreate(select));
        resolved(resolve(select, mv(col("k", IntegerType.INT), col("v", IntegerType.INT))));
    }

    @Test
    public void testResolveIgnoresSessionVariables() throws Exception {
        String select = "SELECT k, d * d * d * d AS x FROM t";
        List<Column> mvSchema = mv(col("k", IntegerType.INT), col("mv_x", FloatType.DOUBLE));
        String expected = recordedType(item(resolve(select, mvSchema), "mv_x").getType());

        SessionVariable variables = connectContext.getSessionVariable();
        boolean decimalOverflowToDouble = variables.isDecimalOverflowToDouble();
        String cboEqBaseType = variables.getCboEqBaseType();
        try {
            variables.setDecimalOverflowToDouble(true);
            variables.setCboEqBaseType("varchar");
            // The session settings do change an ordinary analysis.
            QueryStatement query = (QueryStatement) UtFrameUtils.parseStmtWithNewParser(
                    "SELECT d * d * d * d FROM t", connectContext);
            Assertions.assertEquals("DOUBLE", recordedType(
                    ((SelectRelation) query.getQueryRelation()).getOutputExpression().get(0).getType()));

            String actual = recordedType(item(resolve(select, mvSchema), "mv_x").getType());
            Assertions.assertEquals(expected, actual);
            Assertions.assertNotEquals("DOUBLE", actual);
        } finally {
            variables.setDecimalOverflowToDouble(decimalOverflowToDouble);
            variables.setCboEqBaseType(cboEqBaseType);
        }
    }

    @Test
    public void testResolveAggregateItems() throws Exception {
        String select = "SELECT k, sum(v), count(v), bitmap_union(to_bitmap(v)), hll_union(hll_hash(s)) FROM t "
                + "GROUP BY k";
        List<MVColumnItem> expected = create(select).getMVColumnItemList();
        SyncMvResolution resolution = resolve(select, schemaOf(expected));
        Assertions.assertEquals(List.of("k", "mv_sum_v", "mv_count_v", "mv_bitmap_union_v", "mv_hll_union_s"),
                names(resolution));
        assertItemsMatch(expected, resolution.getItems());
    }

    // Some arguments must stay literals to analyze at all, and the round and truncate scale must stay an integer
    // literal, or they return DOUBLE instead of DECIMAL.
    @ParameterizedTest
    @ValueSource(strings = {"date_trunc('day', dt)", "ST_AsText(ST_GeomFromText(wkt, 'EPSG:03857'))",
            "named_struct('a', id)", "time_slice(dt, interval 5 minute)", "time_slice(dt, interval 2 hour, ceil)",
            "date_slice(d, interval 2 day)", "concat(wkt, 'x')", "round(dec, 2)", "truncate(dec, 2)", "st[1]",
            "array_generate(d, d, 1, 'day')", "tokenize('english', wkt)", "date_part('year', dt)", "j->'a'",
            "wkt LIKE 'a%'", "dt + interval 5 minute", "array_length([ST_GeomFromText(wkt, 'EPSG:03857')])"})
    public void testResolveLiteralOnlyArguments(String projection) throws Exception {
        String select = "SELECT id, " + projection + " AS x FROM literal_src";
        List<MVColumnItem> expected = create(select).getMVColumnItemList();
        assertItemsMatch(expected, resolved(resolve(select, literalSrc, schemaOf(expected), "test")).getItems());
    }

    @ParameterizedTest
    @CsvSource({"v,false", "d,false", "v,true", "d,true"})
    public void testStateTypeSurvivesUnrelatedBinaryColumn(String argument, boolean borrowStateType) throws Exception {
        AggStateDesc previous = VarbinaryType.VARBINARY.getAggStateDesc();
        try {
            OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .getDb("test").getTable("t");
            Column state = create("SELECT k, avg_union(avg_state(" + argument + ")) AS avg_value FROM t GROUP BY k")
                    .getMVColumnItemList().get(1).toMVColumn(table);
            AggStateDesc expected = state.getAggStateDesc();
            Assertions.assertNotNull(expected);
            // A view over a binary-returning builtin constructs an ordinary column from its shared type.
            new Column("unrelated_binary", borrowStateType ? state.getType() : VarbinaryType.VARBINARY);
            Assertions.assertEquals(expected, state.getType().getAggStateDesc());
            Assertions.assertNotSame(VarbinaryType.VARBINARY, state.getType());
            Column snapshot = new Column(state);
            Assertions.assertNotSame(state.getType(), snapshot.getType());
            new Column("borrowed_snapshot", snapshot.getType());
            Assertions.assertEquals(expected, snapshot.getType().getAggStateDesc());
            Assertions.assertEquals(expected, state.getType().getAggStateDesc());
        } finally {
            VarbinaryType.VARBINARY.setAggStateDesc(previous);
        }
    }

    @Test
    public void testAggregateInsidePerRowExpressionUnresolvable() {
        List<Column> mvSchema = mv(col("k", IntegerType.INT), col("mv_x", IntegerType.BIGINT));
        for (String select : List.of("SELECT k, abs(sum(v)) AS x FROM t GROUP BY k",
                "SELECT k, v AS x FROM t WHERE sum(v) > 0")) {
            for (SyncMvResolution resolution : List.of(resolve(select, mvSchema), resolveForCreate(select))) {
                Assertions.assertFalse(resolution.isResolvable(), select);
            }
        }
    }

    @Test
    public void testResolveWhere() throws Exception {
        List<Column> mvSchema = mv(col("k", IntegerType.INT), col("v", IntegerType.INT));

        String not = "SELECT k, v FROM t WHERE NOT (v > 1)";
        Expr where = resolved(resolve(not, mvSchema)).getWhereClause();
        Assertions.assertFalse(where instanceof CompoundPredicate
                && ((CompoundPredicate) where).getOp() == CompoundPredicate.Operator.NOT, ExprToSql.toSql(where));
        Assertions.assertEquals(ExprToSql.toSql(create(not).getWhereClause()), ExprToSql.toSql(where));

        where = resolved(resolve("SELECT k, v FROM t WHERE v", mvSchema)).getWhereClause();
        Assertions.assertTrue(where instanceof CastExpr && where.getType().isBoolean(), ExprToSql.toSql(where));

        String nullWhere = "SELECT k, v FROM t WHERE NULL";
        Assertions.assertEquals(ExprToSql.toSql(create(nullWhere).getWhereClause()),
                ExprToSql.toSql(resolved(resolve(nullWhere, mvSchema)).getWhereClause()));
    }

    @Test
    public void testNullability() throws Exception {
        String select = "SELECT k, k + 1 AS x FROM t";
        MVColumnItem created = create(select).getMVColumnItemList().get(1);
        Assertions.assertFalse(created.isAllowNull());
        Assertions.assertFalse(item(resolve(select, mv(col("k", IntegerType.INT), col("mv_x", IntegerType.BIGINT))),
                "mv_x").isAllowNull());
    }
}
