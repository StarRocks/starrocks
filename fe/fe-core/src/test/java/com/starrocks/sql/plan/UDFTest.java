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

import com.google.common.collect.Lists;
import com.starrocks.catalog.FunctionName;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.SqlFunction;
import com.starrocks.catalog.TableFunction;
import com.starrocks.common.Config;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.qe.DDLStmtExecutor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.analyzer.AnalyzeTestUtil;
import com.starrocks.sql.analyzer.CreateFunctionAnalyzer;
import com.starrocks.sql.analyzer.DropStmtAnalyzer;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.CreateFunctionStmt;
import com.starrocks.sql.ast.DropFunctionStmt;
import com.starrocks.sql.ast.HdfsURI;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.expression.ArrayExpr;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.optimizer.operator.physical.PhysicalTableFunctionOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.thrift.TFunctionBinaryType;
import com.starrocks.type.ArrayType;
import com.starrocks.type.GeoType;
import com.starrocks.type.GeoTypeDescriptor;
import com.starrocks.type.IntegerType;
import com.starrocks.type.Type;
import com.starrocks.type.VarcharType;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

public class UDFTest extends PlanTestBase {
    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        starRocksAssert.withTable("CREATE TABLE tab0 (" +
                "c_0_0 DECIMAL(26, 2) NOT NULL ," +
                "c_0_1 DECIMAL128(19, 3) NOT NULL ," +
                "c_0_2 DECIMAL128(4, 3) NULL ," +
                "c_0_3 BOOLEAN NOT NULL ," +
                "c_0_4 DECIMAL128(25, 19) NOT NULL ," +
                "c_0_5 BOOLEAN REPLACE NOT NULL ," +
                "c_0_6 DECIMAL32(8, 5) MIN NULL ," +
                "c_0_7 BOOLEAN REPLACE NULL ," +
                "c_0_8 PERCENTILE PERCENTILE_UNION NULL ," +
                "c_0_9 LARGEINT SUM NULL ," +
                "c_0_10 PERCENTILE PERCENTILE_UNION NOT NULL ," +
                "c_0_11 BITMAP BITMAP_UNION NULL ," +
                "c_0_12 HLL HLL_UNION NOT NULL ," +
                "c_0_13 DECIMAL(16, 3) MIN NULL ," +
                "c_0_14 DECIMAL128(18, 6) MAX NOT NULL " +
                ") AGGREGATE KEY (c_0_0,c_0_1,c_0_2,c_0_3,c_0_4) " +
                "DISTRIBUTED BY HASH (c_0_3,c_0_0,c_0_2) " +
                "properties(\"replication_num\"=\"1\") ;");
    }

    @Test
    public void testUDTF() throws Exception {
        final GlobalStateMgr globalStateMgr = connectContext.getGlobalStateMgr();
        final Field functionSetField = GlobalStateMgr.class.getDeclaredField("functionSet");
        functionSetField.setAccessible(true);
        final FunctionSet functionSet = (FunctionSet) functionSetField.get(globalStateMgr);

        {
            String fn = "table_function";
            final FunctionName functionName = new FunctionName(fn);
            List<String> colNames = new ArrayList<>();
            colNames.add("table_function");
            List<Type> argTypes = new ArrayList<>();
            argTypes.add(VarcharType.VARCHAR);
            List<Type> retTypes = new ArrayList<>();
            retTypes.add(VarcharType.VARCHAR);
            final TableFunction tableFunction = new TableFunction(functionName, colNames, argTypes, retTypes);
            functionSet.addBuiltin(tableFunction);
        }

        String sql;
        String explain;

        sql = "select table_function from tab0,table_function(c_0_3)";
        explain = getVerboseExplain(sql);
        Assertions.assertTrue(explain.contains("  1:Project"));
        Assertions.assertTrue(explain.contains("  |  output columns:\n" +
                "  |  17 <-> cast([4: c_0_3, BOOLEAN, false] as VARCHAR)"));

        sql = "select table_function from tab0, table_function(c_0_3 + 3)";
        explain = getVerboseExplain(sql);
        Assertions.assertTrue(
                explain.contains("  |  17 <-> cast(cast([4: c_0_3, BOOLEAN, false] as SMALLINT) + 3 as VARCHAR)"));

        sql = "select v1,v2,v3,t.unnest,o.unnest from t0,unnest([1,2,3]) t, unnest([4,5,6]) o ";
        explain = getFragmentPlan(sql);
        Assertions.assertTrue(explain.contains("TableValueFunction"));
    }

    @Test
    public void testMultiUnnest() throws Exception {
        String sql = "with t as (select [1,2,3] as a, [4,5,6] as b, [4,5,6] as c) select * from t,unnest(a,b,c)";
        ExecPlan execPlan = getExecPlan(sql);
        PhysicalTableFunctionOperator tp = (PhysicalTableFunctionOperator) execPlan.getPhysicalPlan().getOp();

        Assertions.assertEquals(3, tp.getFnParamColumnRefs().size());
        Assertions.assertEquals("[8, 9, 10]",
                tp.getFnParamColumnRefs().stream().map(ColumnRefOperator::getId).collect(Collectors.toList()).toString());
        Assertions.assertTrue(execPlan.getOptExpression(2).getStatistics().getColumnStatistics().values()
                .stream().anyMatch(x -> !x.isUnknown()));

        sql = "select * from tarray, unnest(v3, v3)";
        tp = (PhysicalTableFunctionOperator) getExecPlan(sql).getPhysicalPlan().getOp();
        Assertions.assertEquals(2, tp.getFnParamColumnRefs().size());
        Assertions.assertEquals("[3, 3]",
                tp.getFnParamColumnRefs().stream().map(ColumnRefOperator::getId).collect(Collectors.toList()).toString());

        sql = "WITH t AS (\n" +
                "SELECT array_sort(v3) AS a,\n" +
                "array_sort(v3) AS b\n" +
                "FROM tarray\n" +
                "GROUP BY v3 )\n" +
                "select unnest.a, unnest.b from t, unnest(a, b) as unnest(a, b);";
        tp = (PhysicalTableFunctionOperator) getExecPlan(sql).getPhysicalPlan().getOp();
        Assertions.assertEquals(2, tp.getFnParamColumnRefs().size());
        Assertions.assertEquals("[4, 4]",
                tp.getFnParamColumnRefs().stream().map(ColumnRefOperator::getId).collect(Collectors.toList()).toString());
    }

    @Test
    public void testFunctionSerialized() {
        FunctionName functionName = new FunctionName("db", "fn");
        List<Type> argList = Lists.newArrayList(IntegerType.INT);

        TableFunction tableFunction = new TableFunction(functionName,
                Lists.newArrayList(functionName.getFunction()),
                argList, Lists.newArrayList(IntegerType.INT));
        tableFunction.setBinaryType(TFunctionBinaryType.SRJAR);
        tableFunction.setChecksum("abc");
        tableFunction.setLocation(new HdfsURI("file://"));
        tableFunction.setSymbolName("sysmbol");

        String json = GsonUtils.GSON.toJson(tableFunction);
        TableFunction tableFunctionReload = GsonUtils.GSON.fromJson(json, TableFunction.class);
        Assertions.assertEquals(tableFunction.getFunctionName(), tableFunctionReload.getFunctionName());
        Assertions.assertEquals(tableFunction.getArgs()[0], tableFunctionReload.getArgs()[0]);
        Assertions.assertEquals(tableFunction.getLocation().toString(), tableFunctionReload.getLocation().toString());
    }

    @Test
    public void testSqlFunction1() throws Exception {
        try {
            String viewDef = "CREATE FUNCTION view_func(x string, y string) RETURNS concat(upper(x), lower(y));";
            Config.enable_udf = true;
            CreateFunctionStmt createFunctionStmt =
                    (CreateFunctionStmt) UtFrameUtils.parseStmtWithNewParserNotIncludeAnalyzer(viewDef, connectContext);
            CreateFunctionAnalyzer analyzer = new CreateFunctionAnalyzer();
            analyzer.analyze(createFunctionStmt, connectContext);
            DDLStmtExecutor.execute(createFunctionStmt, connectContext);

            String sql = "select view_func(c_0_3, c_0_7) from tab0;";
            String plan = getFragmentPlan(sql, viewDef);

            assertContains(plan, "concat(upper(CAST(4: c_0_3 AS VARCHAR)), lower(CAST(8: c_0_7 AS VARCHAR)))");
        } finally {
            String dropViewFunc = "DROP FUNCTION IF EXISTS view_func(string, string);";
            DropFunctionStmt dropFunctionStmt =
                    (DropFunctionStmt) UtFrameUtils.parseStmtWithNewParserNotIncludeAnalyzer(dropViewFunc, connectContext);
            DropStmtAnalyzer.analyze(dropFunctionStmt, connectContext);
            DDLStmtExecutor.execute(dropFunctionStmt, connectContext);

            Assertions.assertThrows(SemanticException.class, () -> {
                String sql = "select view_func(c_0_3, c_0_7) from tab0;";
                getFragmentPlan(sql, dropViewFunc);
            });
            Config.enable_udf = false;
        }
    }

    @Test
    public void testSqlFunction2() throws Exception {
        try {
            String viewDef = "CREATE FUNCTION view_func(y string) RETURNS concat('Name_', lower(y));";
            Config.enable_udf = true;
            CreateFunctionStmt createFunctionStmt =
                    (CreateFunctionStmt) UtFrameUtils.parseStmtWithNewParserNotIncludeAnalyzer(viewDef, connectContext);
            CreateFunctionAnalyzer analyzer = new CreateFunctionAnalyzer();
            analyzer.analyze(createFunctionStmt, connectContext);
            DDLStmtExecutor.execute(createFunctionStmt, connectContext);

            String sql = "select view_func(c_0_7) from tab0;";
            String plan = getFragmentPlan(sql, viewDef);

            assertContains(plan, "concat('Name_', lower(CAST(8: c_0_7 AS VARCHAR)))");
        } finally {
            String dropViewFunc = "DROP FUNCTION IF EXISTS view_func(string);";
            DropFunctionStmt dropFunctionStmt =
                    (DropFunctionStmt) UtFrameUtils.parseStmtWithNewParserNotIncludeAnalyzer(dropViewFunc, connectContext);
            DropStmtAnalyzer.analyze(dropFunctionStmt, connectContext);
            DDLStmtExecutor.execute(dropFunctionStmt, connectContext);

            Assertions.assertThrows(SemanticException.class, () -> {
                String sql = "select view_func(c_0_7) from tab0;";
                getFragmentPlan(sql, dropViewFunc);
            });
            Config.enable_udf = false;
        }
    }

    private static void createPythonUdf(String name, String strict) throws Exception {
        starRocksAssert.ddl("CREATE FUNCTION " + name + "(bigint) RETURNS bigint\n"
                + "strict = '" + strict + "'\n"
                + "type = 'Python'\n"
                + "symbol = 'identity'\n"
                + "AS $$\n"
                + "def identity(x):\n"
                + "   return x\n"
                + "$$");
    }

    @Test
    public void testStrictUdfIsNullForNull() throws Exception {
        boolean oldEnableUdf = Config.enable_udf;
        Config.enable_udf = true;
        try {
            createPythonUdf("strict_udf", "true");
            createPythonUdf("called_udf", "false");

            // A NULL argument makes a strict UDF NULL without calling it.
            String plan = getFragmentPlan("select strict_udf(NULL) from t0");
            Assertions.assertFalse(plan.contains("strict_udf("), plan);
            plan = getFragmentPlan("select called_udf(NULL) from t0");
            Assertions.assertTrue(plan.contains("called_udf(NULL)"), plan);

            // So a predicate on a strict UDF of the inner side rejects the NULL rows of an outer join.
            plan = getFragmentPlan("select * from t0 left join t1 on v1 = v4 where strict_udf(v5) > 0");
            Assertions.assertTrue(plan.contains("INNER JOIN"), plan);
            plan = getFragmentPlan("select * from t0 left join t1 on v1 = v4 where called_udf(v5) > 0");
            Assertions.assertTrue(plan.contains("LEFT OUTER JOIN"), plan);
        } finally {
            try {
                starRocksAssert.ddl("DROP FUNCTION IF EXISTS strict_udf(bigint)");
                starRocksAssert.ddl("DROP FUNCTION IF EXISTS called_udf(bigint)");
            } finally {
                Config.enable_udf = oldEnableUdf;
            }
        }
    }

    @Test
    public void testSqlFunctionWithNestedGeo() throws Exception {
        boolean oldEnableUdf = Config.enable_udf;
        Config.enable_udf = true;
        try {
            starRocksAssert.ddl("CREATE FUNCTION geo_wkt(wkt STRING) "
                    + "RETURNS ST_AsText([ST_GeomFromText(wkt, 'EPSG:03857')][1])");

            var db = connectContext.getGlobalStateMgr().getLocalMetastore().getDb(connectContext.getDatabase());
            SqlFunction saved = Assertions.assertInstanceOf(SqlFunction.class, db.getNameToFunction().get("geo_wkt").get(0));
            Assertions.assertTrue(saved.getSql().contains("ARRAY<GEOMETRY('EPSG:03857')>"), saved::getSql);

            QueryStatement query = (QueryStatement) UtFrameUtils.parseStmtWithNewParser(
                    "SELECT geo_wkt('POINT (1 2)')", connectContext);
            FunctionCallExpr call = Assertions.assertInstanceOf(FunctionCallExpr.class,
                    query.getQueryRelation().getOutputExpression().get(0));
            SqlFunction bound = Assertions.assertInstanceOf(SqlFunction.class, call.getFn());
            Assertions.assertEquals(saved.getSql(), bound.getSql());
            Assertions.assertTrue(call.getType().isVarchar());

            ArrayExpr array = Assertions.assertInstanceOf(ArrayExpr.class, bound.getAnalyzeExpr().getChild(0).getChild(0));
            ArrayType arrayType = Assertions.assertInstanceOf(ArrayType.class, array.getType());
            GeoType item = Assertions.assertInstanceOf(GeoType.class, arrayType.getItemType());
            Assertions.assertEquals(new GeoTypeDescriptor(GeoTypeDescriptor.LogicalType.GEOMETRY,
                    GeoTypeDescriptor.EdgeAlgorithm.PLANAR, "EPSG:03857", 3857), item.getGeoDescriptor());
        } finally {
            try {
                starRocksAssert.ddl("DROP FUNCTION IF EXISTS geo_wkt(STRING)");
            } finally {
                Config.enable_udf = oldEnableUdf;
            }
        }
    }

    @Test
    public void testSqlFunctionDuplicate() {
        AnalyzeTestUtil.connectContext = connectContext;
        AnalyzeTestUtil.starRocksAssert = starRocksAssert;
        AnalyzeTestUtil.analyzeFail("CREATE FUNCTION view_func(y string, y string) RETURNS concat('Name_', lower(y));");
        AnalyzeTestUtil.analyzeFail("CREATE FUNCTION view_func(y string) RETURNS concat('Name_', lower(z));");
    }

}
