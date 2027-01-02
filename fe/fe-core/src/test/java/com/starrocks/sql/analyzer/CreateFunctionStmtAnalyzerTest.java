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
import com.starrocks.catalog.Function;
import com.starrocks.catalog.ScalarFunction;
import com.starrocks.catalog.UserIdentity;
import com.starrocks.common.Config;
import com.starrocks.common.util.UDFInternalClassLoader;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.ast.CreateFunctionStmt;
import com.starrocks.thrift.TFunctionBinaryType;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertThrows;

public class CreateFunctionStmtAnalyzerTest {
    private static StarRocksAssert starRocksAssert;
    private static ConnectContext connectContext;

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        connectContext = UtFrameUtils.initCtxForNewPrivilege(UserIdentity.ROOT);
        starRocksAssert = new StarRocksAssert(connectContext);
        AnalyzeTestUtil.init();
    }

    private CreateFunctionStmt createStmt(String symbol, String type) {
        String createFunctionSql = String.format("CREATE %s FUNCTION ABC.MY_UDF_JSON_GET(string, string) \n"
                + "RETURNS string \n"
                + "properties (\n"
                + "    \"symbol\" = \"%s\",\n"
                + "    \"type\" = \"StarrocksJar\",\n"
                + "    \"file\" = \"http://localhost:8080/\"\n"
                + ");", type, symbol);
        return (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(
                createFunctionSql, 32).get(0);
    }

    private CreateFunctionStmt createMapStmt(String symbol, String type) {
        String createFunctionSql = String.format("CREATE %s FUNCTION ABC.MY_UDAF_MAP(map<string,string>) \n"
                + "RETURNS map<string,string> \n"
                + "properties (\n"
                + "    \"symbol\" = \"%s\",\n"
                + "    \"type\" = \"StarrocksJar\",\n"
                + "    \"file\" = \"http://localhost:8080/\"\n"
                + ");", type, symbol);
        return (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(
                createFunctionSql, 32).get(0);
    }

    private CreateFunctionStmt createListStmt(String symbol, String type) {
        String createFunctionSql = String.format("CREATE %s FUNCTION ABC.MY_UDAF_LIST(array<string>) \n"
                + "RETURNS array<string> \n"
                + "properties (\n"
                + "    \"symbol\" = \"%s\",\n"
                + "    \"type\" = \"StarrocksJar\",\n"
                + "    \"file\" = \"http://localhost:8080/\"\n"
                + ");", type, symbol);
        return (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(
                createFunctionSql, 32).get(0);
    }

    private CreateFunctionStmt createPyStmt(String symbol, String type, String target) {
        Config.enable_udf = true;
        String createFunctionSql = String.format("CREATE FUNCTION ABC.MY_UDF_JSON_GET(string, string) \n"
                + "RETURNS string \n"
                + "properties (\n"
                + "    \"symbol\" = \"%s\",\n"
                + "    \"type\" = \"Python\",\n"
                + "    \"file\" = \"%s\"\n"
                + ") AS $$\n"
                + "def a(b):"
                + "   return b "
                + "$$;", symbol, target);
        return (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(
                createFunctionSql, 32).get(0);
    }

    private CreateFunctionStmt createPyInlineStmtNoFile(String symbol) {
        Config.enable_udf = true;
        String createFunctionSql = String.format("CREATE FUNCTION ABC.MY_UDF_JSON_GET_NOFILE(string, string) \n"
                + "RETURNS string \n"
                + "type = 'Python'\n"
                + "symbol = '%s'\n"
                + "AS $$\n"
                + "def a(b):\n"
                + "   return b\n"
                + "$$;", symbol);
        return (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(
                createFunctionSql, 32).get(0);
    }

    @Test
    public void testJUDF() {
        assertThrows(Throwable.class, () -> {
            try {
                Config.enable_udf = true;
                CreateFunctionStmt stmt = createStmt("symbol", "");
                new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            } finally {
                Config.enable_udf = false;
            }
        });
    }

    private static class NormalEval {
        public String evaluate(String a, String b) {
            return a + b;
        }
    }

    @Test
    public void testJScalarUDF() {
        try {
            Config.enable_udf = true;
            new MockUp<CreateFunctionAnalyzer>() {
                @Mock
                public String computeMd5(CreateFunctionStmt stmt) {
                    return "0xff";
                }
            };
            new MockUp<UDFInternalClassLoader>() {
                @Mock
                public final Class<?> loadClass(String name, boolean resolve)
                        throws ClassNotFoundException {
                    return NormalEval.class;
                }
            };
            CreateFunctionStmt stmt = createStmt("symbol", "");
            new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            Assertions.assertEquals("0xff", stmt.getFunction().getChecksum());
        } finally {
            Config.enable_udf = false;
        }
    }

    private static class ComplexEval {
        public List<?> evaluate(List<?> a, Map<?, ?> b) {
            return Lists.newArrayList();
        }
    }

    @Test
    public void testJScalarUDFNoScalarInputs() {
        try {
            Config.enable_udf = true;
            new MockUp<CreateFunctionAnalyzer>() {
                @Mock
                public String computeMd5(CreateFunctionStmt stmt) {
                    return "0xff";
                }
            };
            new MockUp<UDFInternalClassLoader>() {
                @Mock
                public final Class<?> loadClass(String name, boolean resolve)
                        throws ClassNotFoundException {
                    return ComplexEval.class;
                }
            };

            String createFunctionSql = String.format("CREATE %s FUNCTION ABC.Echo(array<string>,map<int, string>) \n"
                    + "RETURNS array<int> \n"
                    + "properties (\n"
                    + "    \"symbol\" = \"%s\",\n"
                    + "    \"type\" = \"StarrocksJar\",\n"
                    + "    \"file\" = \"http://localhost:8080/\"\n"
                    + ");", "", "symbol");

            CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(
                    createFunctionSql, 32).get(0);
            new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            Assertions.assertEquals("0xff", stmt.getFunction().getChecksum());
        } finally {
            Config.enable_udf = false;
        }
    }

    private String buildFunction(String ret, String args) {
        String sql = String.format("CREATE FUNCTION ABC.Echo(%s) \n"
                + "RETURNS %s \n"
                + "properties (\n"
                + "    \"symbol\" = \"symbol\",\n"
                + "    \"type\" = \"StarrocksJar\",\n"
                + "    \"file\" = \"http://localhost:8080/\"\n"
                + ");", args, ret);
        return sql;
    }

    void mockClazz(Class<?> clazz) {
        new MockUp<CreateFunctionAnalyzer>() {
            @Mock
            public String computeMd5(CreateFunctionStmt stmt) {
                return "0xff";
            }
        };
        new MockUp<UDFInternalClassLoader>() {
            @Mock
            public final Class<?> loadClass(String name, boolean resolve)
                    throws ClassNotFoundException {
                return clazz;
            }
        };
    }

    @Test
    public void testJScalarUDFNoScalarUnmatchedArgs() {
        assertThrows(SemanticException.class, () -> {
            try {
                Config.enable_udf = true;
                mockClazz(ComplexEval.class);
                String createFunctionSql = buildFunction("array<string>", "array<int>, array<string>");
                CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(
                        createFunctionSql, 32).get(0);
                new CreateFunctionAnalyzer().analyze(stmt, connectContext);
                Assertions.assertEquals("0xff", stmt.getFunction().getChecksum());
            } finally {
                Config.enable_udf = false;
            }
        });
    }

    @Test
    public void testJScalarUDFNoScalarUnmatchedRetTypes() {
        assertThrows(SemanticException.class, () -> {
            try {
                Config.enable_udf = true;
                mockClazz(ComplexEval.class);
                String createFunctionSql = buildFunction("string", "array<int>, map<string,string>");
                CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(
                        createFunctionSql, 32).get(0);
                new CreateFunctionAnalyzer().analyze(stmt, connectContext);
                Assertions.assertEquals("0xff", stmt.getFunction().getChecksum());
            } finally {
                Config.enable_udf = false;
            }
        });
    }

    public static class EmptyAggEval {
        public static class State {
            public int serializeLength() {
                return 0;
            }
        }

        public State create() {
            return new State();
        }

        public void destroy(State state) {
        }

        public final void update(State state, String columnA, String columnB) {

        }

        public void serialize(State state, java.nio.ByteBuffer buff) {

        }

        public void merge(State state, java.nio.ByteBuffer buffer) {

        }

        public String finalize(State state) {
            return null;
        }
    }

    public static class EmptyAggMapEval {
        public static class State {
            public int serializeLength() {
                return 0;
            }
        }

        public State create() {
            return new State();
        }

        public void destroy(State state) {
        }

        public final void update(State state, Map<String, String> val) {
        }

        public void serialize(State state, java.nio.ByteBuffer buff) {

        }

        public void merge(State state, java.nio.ByteBuffer buffer) {

        }

        public Map<String, String> finalize(State state) {
            return null;
        }
    }

    public static class EmptyAggListEval {
        public static class State {
            public int serializeLength() {
                return 0;
            }
        }

        public State create() {
            return new State();
        }

        public void destroy(State state) {
        }

        public final void update(State state, List<String> val) {
        }

        public void serialize(State state, java.nio.ByteBuffer buff) {

        }

        public void merge(State state, java.nio.ByteBuffer buffer) {

        }

        public List<String> finalize(State state) {
            return null;
        }
    }

    @Test
    public void testJUDAF() {
        try {
            Config.enable_udf = true;
            new MockUp<CreateFunctionAnalyzer>() {
                @Mock
                public String computeMd5(CreateFunctionStmt stmt) {
                    return "0xff";
                }
            };
            new MockUp<UDFInternalClassLoader>() {
                @Mock
                public final Class<?> loadClass(String name, boolean resolve)
                        throws ClassNotFoundException {
                    if (name.contains("$")) {
                        return EmptyAggEval.State.class;
                    }
                    return EmptyAggEval.class;
                }
            };
            CreateFunctionStmt stmt = createStmt("symbol", "AGGREGATE");
            new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            Assertions.assertEquals("0xff", stmt.getFunction().getChecksum());
        } finally {
            Config.enable_udf = false;
        }
    }

    @Test
    public void testJUDAFMap() {
        try {
            Config.enable_udf = true;
            new MockUp<CreateFunctionAnalyzer>() {
                @Mock
                public String computeMd5(CreateFunctionStmt stmt) {
                    return "0xff";
                }
            };
            new MockUp<UDFInternalClassLoader>() {
                @Mock
                public final Class<?> loadClass(String name, boolean resolve)
                        throws ClassNotFoundException {
                    if (name.contains("$")) {
                        return EmptyAggMapEval.State.class;
                    }
                    return EmptyAggMapEval.class;
                }
            };
            CreateFunctionStmt stmt = createMapStmt("symbol", "AGGREGATE");
            new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            Assertions.assertEquals("0xff", stmt.getFunction().getChecksum());
        } finally {
            Config.enable_udf = false;
        }
    }

    @Test
    public void testJUDAFList() {
        try {
            Config.enable_udf = true;
            new MockUp<CreateFunctionAnalyzer>() {
                @Mock
                public String computeMd5(CreateFunctionStmt stmt) {
                    return "0xff";
                }
            };
            new MockUp<UDFInternalClassLoader>() {
                @Mock
                public final Class<?> loadClass(String name, boolean resolve)
                        throws ClassNotFoundException {
                    if (name.contains("$")) {
                        return EmptyAggListEval.State.class;
                    }
                    return EmptyAggListEval.class;
                }
            };
            CreateFunctionStmt stmt = createListStmt("symbol", "AGGREGATE");
            new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            Assertions.assertEquals("0xff", stmt.getFunction().getChecksum());
        } finally {
            Config.enable_udf = false;
        }
    }

    public static class JUDTF {
        public String[] process(String s, String s2) {
            return null;
        }
    }

    @Test
    public void testJUDTF() {
        try {
            Config.enable_udf = true;
            new MockUp<CreateFunctionAnalyzer>() {
                @Mock
                public String computeMd5(CreateFunctionStmt stmt) {
                    return "0xff";
                }
            };
            new MockUp<UDFInternalClassLoader>() {
                @Mock
                public final Class<?> loadClass(String name, boolean resolve)
                        throws ClassNotFoundException {
                    return JUDTF.class;
                }
            };
            CreateFunctionStmt stmt = createStmt("symbol", "TABLE");
            new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            Assertions.assertEquals("0xff", stmt.getFunction().getChecksum());
        } finally {
            Config.enable_udf = false;
        }
    }

    @Test
    public void testPyUDF() {
        CreateFunctionStmt stmt = createPyStmt("a", "Python", "inline");
        Assertions.assertNotNull(stmt.getContent());
        new CreateFunctionAnalyzer().analyze(stmt, connectContext);
    }

    @Test
    public void testPyUDFSymbolEmpty() {
        assertThrows(SemanticException.class, () -> {
            CreateFunctionStmt stmt = createPyStmt("a", "Python", "http://a/a.py.gz");
            Assertions.assertNotNull(stmt.getContent());
            new CreateFunctionAnalyzer().analyze(stmt, connectContext);
        });
    }

    @Test
    public void testS3UDF() {

        new MockUp<CreateFunctionAnalyzer>() {
            @Mock
            public String computeMd5(CreateFunctionStmt stmt) {
                return "0xff";
            }
        };

        assertThrows(Throwable.class, () -> {
            try {
                Config.enable_udf = true;
                String createFunctionSql = String.format("CREATE %s FUNCTION decrypt_udf(string, string)  \n"
                                + "RETURNS string \n"
                                + "properties (\n"
                                + "    \"symbol\" = \"%s\",\n"
                                + "    \"type\" = \"StarrocksJar\",\n"
                                + "    \"aws.s3.access_key\" = \"ak\",\n"
                                + "    \"aws.s3.secret_key\" = \"sk\",\n"
                                + "    \"aws.s3.region\" = \"us-east-1\",\n"
                                + "    \"file\" = \"%s\"\n"
                                + ");", "GLOBAL", "com.starrocks.udf.decrypt",
                        "s3://test-bucket/starrocks/udf/test.jar");
                CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(
                        createFunctionSql, 32).get(0);
                new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            } finally {
                Config.enable_udf = false;
            }
        });
    }

    // Varargs UDF test classes
    private static class VarargsStringEval {
        public String evaluate(String... args) {
            if (args == null || args.length == 0) {
                return "";
            }
            StringBuilder result = new StringBuilder();
            for (int i = 0; i < args.length; i++) {
                if (args[i] != null) {
                    if (i > 0) {
                        result.append(" ");
                    }
                    result.append(args[i]);
                }
            }
            return result.toString();
        }
    }

    private static class VarargsIntEval {
        public Integer evaluate(Integer... values) {
            if (values == null || values.length == 0) {
                return 0;
            }
            int sum = 0;
            for (Integer value : values) {
                if (value == null) {
                    return null;
                }
                sum += value;
            }
            return sum;
        }
    }

    private static class NonVarargsEval {
        public String evaluate(String a, String b) {
            return a + b;
        }
    }

    // Varargs UDAF test class
    public static class VarargsAggEval {
        public static class State {
            public int serializeLength() {
                return 0;
            }
        }

        public State create() {
            return new State();
        }

        public void destroy(State state) {
        }

        public final void update(State state, Integer... values) {
            // Variable argument update method
        }

        public void serialize(State state, java.nio.ByteBuffer buff) {
        }

        public void merge(State state, java.nio.ByteBuffer buffer) {
        }

        public Integer finalize(State state) {
            return 0;
        }
    }

    // Varargs UDTF test class
    private static class VarargsTableFunctionEval {
        public String[] process(String... values) {
            return values;
        }
    }

    @Test
    public void testVarargsScalarUDF() {
        try {
            Config.enable_udf = true;
            mockClazz(VarargsStringEval.class);
            
            String createFunctionSql = "CREATE FUNCTION ABC.concat_varargs(string, ...) \n"
                    + "RETURNS string \n"
                    + "properties (\n"
                    + "    \"symbol\" = \"symbol\",\n"
                    + "    \"type\" = \"StarrocksJar\",\n"
                    + "    \"file\" = \"http://localhost:8080/\"\n"
                    + ");";
            
            CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(
                    createFunctionSql, 32).get(0);
            new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            Assertions.assertEquals("0xff", stmt.getFunction().getChecksum());
            Assertions.assertTrue(stmt.getFunction().hasVarArgs());
        } finally {
            Config.enable_udf = false;
        }
    }

    @Test
    public void testVarargsIntScalarUDF() {
        try {
            Config.enable_udf = true;
            mockClazz(VarargsIntEval.class);
            
            String createFunctionSql = "CREATE FUNCTION ABC.sum_varargs(int, ...) \n"
                    + "RETURNS int \n"
                    + "properties (\n"
                    + "    \"symbol\" = \"symbol\",\n"
                    + "    \"type\" = \"StarrocksJar\",\n"
                    + "    \"file\" = \"http://localhost:8080/\"\n"
                    + ");";
            
            CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(
                    createFunctionSql, 32).get(0);
            new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            Assertions.assertEquals("0xff", stmt.getFunction().getChecksum());
            Assertions.assertTrue(stmt.getFunction().hasVarArgs());
        } finally {
            Config.enable_udf = false;
        }
    }

    @Test
    public void testVarargsUDFMismatchNoVarargs() {
        // Test error when CREATE declares varargs but Java method doesn't use varargs
        assertThrows(SemanticException.class, () -> {
            try {
                Config.enable_udf = true;
                mockClazz(NonVarargsEval.class);
                
                String createFunctionSql = "CREATE FUNCTION ABC.bad_varargs(string, ...) \n"
                        + "RETURNS string \n"
                        + "properties (\n"
                        + "    \"symbol\" = \"symbol\",\n"
                        + "    \"type\" = \"StarrocksJar\",\n"
                        + "    \"file\" = \"http://localhost:8080/\"\n"
                        + ");";
                
                CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(
                        createFunctionSql, 32).get(0);
                new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            } finally {
                Config.enable_udf = false;
            }
        });
    }

    @Test
    public void testVarargsUDFTypeMismatch() {
        // Test error when varargs type doesn't match
        assertThrows(SemanticException.class, () -> {
            try {
                Config.enable_udf = true;
                mockClazz(VarargsStringEval.class);
                
                String createFunctionSql = "CREATE FUNCTION ABC.bad_type_varargs(int, ...) \n"
                        + "RETURNS string \n"
                        + "properties (\n"
                        + "    \"symbol\" = \"symbol\",\n"
                        + "    \"type\" = \"StarrocksJar\",\n"
                        + "    \"file\" = \"http://localhost:8080/\"\n"
                        + ");";
                
                CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(
                        createFunctionSql, 32).get(0);
                new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            } finally {
                Config.enable_udf = false;
            }
        });
    }

    @Test
    public void testVarargsUDAF() {
        try {
            Config.enable_udf = true;
            new MockUp<CreateFunctionAnalyzer>() {
                @Mock
                public String computeMd5(CreateFunctionStmt stmt) {
                    return "0xff";
                }
            };
            new MockUp<UDFInternalClassLoader>() {
                @Mock
                public final Class<?> loadClass(String name, boolean resolve)
                        throws ClassNotFoundException {
                    if (name.contains("$")) {
                        return VarargsAggEval.State.class;
                    }
                    return VarargsAggEval.class;
                }
            };
            
            String createFunctionSql = "CREATE AGGREGATE FUNCTION ABC.sum_varargs_agg(int, ...) \n"
                    + "RETURNS int \n"
                    + "properties (\n"
                    + "    \"symbol\" = \"symbol\",\n"
                    + "    \"type\" = \"StarrocksJar\",\n"
                    + "    \"file\" = \"http://localhost:8080/\"\n"
                    + ");";
            
            CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(
                    createFunctionSql, 32).get(0);
            new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            Assertions.assertEquals("0xff", stmt.getFunction().getChecksum());
            Assertions.assertTrue(stmt.getFunction().hasVarArgs());
        } finally {
            Config.enable_udf = false;
        }
    }

    // DECIMAL / BigDecimal UDF test classes

    private static class DecimalScalarEval {
        public java.math.BigDecimal evaluate(java.math.BigDecimal a, java.math.BigDecimal b) {
            if (a == null || b == null) {
                return null;
            }
            return a.add(b);
        }
    }

    private static class DecimalScalarMismatchEval {
        // Wrong Java type: SQL declares DECIMAL but Java uses String.
        public String evaluate(String a) {
            return a;
        }
    }

    public static class DecimalAggEval {
        public static class State {
            public int serializeLength() {
                return 0;
            }
        }

        public State create() {
            return new State();
        }

        public void destroy(State state) {
        }

        public final void update(State state, java.math.BigDecimal v) {
        }

        public void serialize(State state, java.nio.ByteBuffer buff) {
        }

        public void merge(State state, java.nio.ByteBuffer buffer) {
        }

        public java.math.BigDecimal finalize(State state) {
            return null;
        }
    }

    @Test
    public void testJScalarUDFDecimal() {
        try {
            Config.enable_udf = true;
            mockClazz(DecimalScalarEval.class);

            String sql = "CREATE FUNCTION ABC.dec_add(DECIMAL(10, 2), DECIMAL(10, 2)) \n"
                    + "RETURNS DECIMAL(11, 2) \n"
                    + "properties (\n"
                    + "    \"symbol\" = \"symbol\",\n"
                    + "    \"type\" = \"StarrocksJar\",\n"
                    + "    \"file\" = \"http://localhost:8080/\"\n"
                    + ");";
            CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
            new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            Assertions.assertEquals("0xff", stmt.getFunction().getChecksum());
        } finally {
            Config.enable_udf = false;
        }
    }

    @Test
    public void testJScalarUDFDecimal256() {
        try {
            Config.enable_udf = true;
            mockClazz(DecimalScalarEval.class);

            String sql = "CREATE FUNCTION ABC.dec256_add(DECIMAL(76, 10), DECIMAL(76, 10)) \n"
                    + "RETURNS DECIMAL(76, 10) \n"
                    + "properties (\n"
                    + "    \"symbol\" = \"symbol\",\n"
                    + "    \"type\" = \"StarrocksJar\",\n"
                    + "    \"file\" = \"http://localhost:8080/\"\n"
                    + ");";
            CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
            new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            Assertions.assertEquals("0xff", stmt.getFunction().getChecksum());
        } finally {
            Config.enable_udf = false;
        }
    }

    @Test
    public void testJScalarUDFDecimalTypeMismatch() {
        // Declaring DECIMAL but providing a Java method that takes String should be rejected.
        assertThrows(SemanticException.class, () -> {
            try {
                Config.enable_udf = true;
                mockClazz(DecimalScalarMismatchEval.class);

                String sql = "CREATE FUNCTION ABC.bad_dec(DECIMAL(10, 2)) \n"
                        + "RETURNS DECIMAL(10, 2) \n"
                        + "properties (\n"
                        + "    \"symbol\" = \"symbol\",\n"
                        + "    \"type\" = \"StarrocksJar\",\n"
                        + "    \"file\" = \"http://localhost:8080/\"\n"
                        + ");";
                CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
                new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            } finally {
                Config.enable_udf = false;
            }
        });
    }

    @Test
    public void testJUDAFDecimal() {
        try {
            Config.enable_udf = true;
            new MockUp<CreateFunctionAnalyzer>() {
                @Mock
                public String computeMd5(CreateFunctionStmt stmt) {
                    return "0xff";
                }
            };
            new MockUp<UDFInternalClassLoader>() {
                @Mock
                public final Class<?> loadClass(String name, boolean resolve)
                        throws ClassNotFoundException {
                    if (name.contains("$")) {
                        return DecimalAggEval.State.class;
                    }
                    return DecimalAggEval.class;
                }
            };

            String sql = "CREATE AGGREGATE FUNCTION ABC.dec_sum(DECIMAL(18, 4)) \n"
                    + "RETURNS DECIMAL(38, 4) \n"
                    + "properties (\n"
                    + "    \"symbol\" = \"symbol\",\n"
                    + "    \"type\" = \"StarrocksJar\",\n"
                    + "    \"file\" = \"http://localhost:8080/\"\n"
                    + ");";
            CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
            new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            Assertions.assertEquals("0xff", stmt.getFunction().getChecksum());
        } finally {
            Config.enable_udf = false;
        }
    }

    @Test
    public void testVarargsUDTF() {
        try {
            Config.enable_udf = true;
            mockClazz(VarargsTableFunctionEval.class);

            String createFunctionSql = "CREATE TABLE FUNCTION ABC.process_varargs(string, ...) \n"
                    + "RETURNS array<string> \n"
                    + "properties (\n"
                    + "    \"symbol\" = \"symbol\",\n"
                    + "    \"type\" = \"StarrocksJar\",\n"
                    + "    \"file\" = \"http://localhost:8080/\"\n"
                    + ");";

            CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(
                    createFunctionSql, 32).get(0);
            new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            Assertions.assertEquals("0xff", stmt.getFunction().getChecksum());
            Assertions.assertTrue(stmt.getFunction().hasVarArgs());
        } finally {
            Config.enable_udf = false;
        }
    }

    // Java type erasure means nested generics (e.g. List<List<Integer>>) collapse to the raw
    // List/Map at reflection time, so the UDF's evaluate signature only carries List/Map. The
    // FE validates the SQL-side nested shape; runtime conversion is driven by the SQL signature.
    private static class NestedArrayEval {
        public List<?> evaluate(List<?> a) {
            return a;
        }
    }

    private static class NestedMapEval {
        public Map<?, ?> evaluate(Map<?, ?> a) {
            return a;
        }
    }

    @Test
    public void testJScalarUDFNestedArrayOfArray() {
        try {
            Config.enable_udf = true;
            mockClazz(NestedArrayEval.class);
            String sql = buildFunction("array<array<int>>", "array<array<int>>");
            CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
            new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            Assertions.assertEquals("0xff", stmt.getFunction().getChecksum());
        } finally {
            Config.enable_udf = false;
        }
    }

    @Test
    public void testJScalarUDFNestedArrayOfMap() {
        try {
            Config.enable_udf = true;
            mockClazz(NestedArrayEval.class);
            String sql = buildFunction("array<map<int,string>>", "array<map<int,string>>");
            CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
            new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            Assertions.assertEquals("0xff", stmt.getFunction().getChecksum());
        } finally {
            Config.enable_udf = false;
        }
    }

    @Test
    public void testJScalarUDFNestedMapWithArrayValue() {
        try {
            Config.enable_udf = true;
            mockClazz(NestedMapEval.class);
            String sql = buildFunction("map<int,array<string>>", "map<int,array<string>>");
            CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
            new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            Assertions.assertEquals("0xff", stmt.getFunction().getChecksum());
        } finally {
            Config.enable_udf = false;
        }
    }

    @Test
    public void testJScalarUDFDeeplyNestedArray() {
        try {
            Config.enable_udf = true;
            mockClazz(NestedArrayEval.class);
            String sql = buildFunction("array<array<array<int>>>", "array<array<array<int>>>");
            CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
            new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            Assertions.assertEquals("0xff", stmt.getFunction().getChecksum());
        } finally {
            Config.enable_udf = false;
        }
    }

    @Test
    public void testJScalarUDFNestedTypeMismatch() {
        // Nested SQL type still requires Java raw List/Map: passing a String parameter must fail.
        assertThrows(SemanticException.class, () -> {
            try {
                Config.enable_udf = true;
                mockClazz(NormalEval.class);
                String sql = buildFunction("array<array<int>>", "array<array<int>>, string");
                CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
                new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            } finally {
                Config.enable_udf = false;
            }
        });
    }

    // The negative cases below exercise each error branch of checkScalarUdfType so
    // every "does not support type" / "type does not match" / "non-scalar type" path
    // is covered, plus the recursive `return false` in isSupportedScalarUdfType.

    @Test
    public void testJScalarUDFUnsupportedScalarReturnType() {
        // SQL return type is JSON, which has no entry in PRIMITIVE_TYPE_TO_JAVA_CLASS_TYPE,
        // so checkScalarUdfType hits the `cls == null` branch on the ScalarType arm.
        assertThrows(SemanticException.class, () -> {
            try {
                Config.enable_udf = true;
                mockClazz(NormalEval.class);
                String sql = buildFunction("json", "string, string");
                CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
                new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            } finally {
                Config.enable_udf = false;
            }
        });
    }

    @Test
    public void testJScalarUDFUnsupportedScalarArgType() {
        // SQL arg type LARGEINT (BIGINT-mapped Java is Long, but PrimitiveType.LARGEINT
        // is NOT in PRIMITIVE_TYPE_TO_JAVA_CLASS_TYPE) — the ScalarType branch raises
        // "does not support type".
        assertThrows(SemanticException.class, () -> {
            try {
                Config.enable_udf = true;
                mockClazz(NormalEval.class);
                String sql = buildFunction("string", "largeint, string");
                CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
                new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            } finally {
                Config.enable_udf = false;
            }
        });
    }

    @Test
    public void testJScalarUDFArrayUnsupportedItem() {
        // array<json>: ArrayType branch passes the List Java-type check, then
        // isSupportedScalarUdfType recurses into JSON and returns false — the
        // "does not support type 'array<...>'" branch fires.
        assertThrows(SemanticException.class, () -> {
            try {
                Config.enable_udf = true;
                mockClazz(NestedArrayEval.class);
                String sql = buildFunction("string", "array<json>");
                CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
                new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            } finally {
                Config.enable_udf = false;
            }
        });
    }

    @Test
    public void testJScalarUDFMapWithNonMapJava() {
        // SQL map<int,int> declared but Java parameter is String, not Map: the
        // MapType branch raises "type does not match Map".
        assertThrows(SemanticException.class, () -> {
            try {
                Config.enable_udf = true;
                mockClazz(NormalEval.class);
                String sql = buildFunction("string", "map<int,int>, string");
                CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
                new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            } finally {
                Config.enable_udf = false;
            }
        });
    }

    @Test
    public void testJScalarUDFMapUnsupportedKey() {
        // map<largeint,int>: Java type is Map (passes), but the key recurses to
        // LARGEINT — it parses as a base type for map keys yet has no entry in
        // PRIMITIVE_TYPE_TO_JAVA_CLASS_TYPE, so isSupportedScalarUdfType returns
        // false and the MapType branch raises "does not support type 'map<...>'".
        assertThrows(SemanticException.class, () -> {
            try {
                Config.enable_udf = true;
                mockClazz(NestedMapEval.class);
                String sql = buildFunction("string", "map<largeint,int>");
                CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
                new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            } finally {
                Config.enable_udf = false;
            }
        });
    }

    @Test
    public void testJScalarUDFMapUnsupportedValue() {
        // map<int,json>: same recursive failure on the value side. JSON is allowed
        // as a map value (just not as a key) so this still reaches the analyzer.
        assertThrows(SemanticException.class, () -> {
            try {
                Config.enable_udf = true;
                mockClazz(NestedMapEval.class);
                String sql = buildFunction("string", "map<int,json>");
                CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
                new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            } finally {
                Config.enable_udf = false;
            }
        });
    }

    @Test
    public void testJScalarUDFTopLevelStruct() {
        // STRUCT is not ScalarType / ArrayType / MapType — checkScalarUdfType
        // falls through to the catch-all "does not support non-scalar type" report.
        assertThrows(SemanticException.class, () -> {
            try {
                Config.enable_udf = true;
                mockClazz(NormalEval.class);
                String sql = buildFunction("string", "struct<a int>, string");
                CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
                new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            } finally {
                Config.enable_udf = false;
            }
        });
    }

    @Test
    public void testJScalarUDFArrayOfStruct() {
        // array<struct<...>>: ArrayType branch recurses to the struct child, which is
        // neither scalar nor array nor map, so isSupportedScalarUdfType drops through
        // to its trailing `return false` — the only path that exercises that line.
        assertThrows(SemanticException.class, () -> {
            try {
                Config.enable_udf = true;
                mockClazz(NestedArrayEval.class);
                String sql = buildFunction("string", "array<struct<a int>>");
                CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
                new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            } finally {
                Config.enable_udf = false;
            }
        });
    }

    @Test
    public void testPyInlineUDFWithoutFileProperty() {
        CreateFunctionStmt stmt = createPyInlineStmtNoFile("a");
        Assertions.assertNotNull(stmt.getContent(), "Inline body must be parsed into content");
        new CreateFunctionAnalyzer().analyze(stmt, connectContext);
        Assertions.assertEquals("inline", stmt.getFunction().getLocation().toString(),
                "Analyzer must auto-set location to 'inline' when file property is omitted");
    }

    private CreateFunctionStmt createPyInlineStmtWithServiceUrl(String serviceUrl) {
        Config.enable_udf = true;
        String createFunctionSql = String.format("CREATE FUNCTION ABC.MY_PY_UDF_SVC(string) \n"
                + "RETURNS string \n"
                + "type = 'Python'\n"
                + "symbol = 'echo'\n"
                + "service_url = '%s'\n"
                + "AS $$\n"
                + "def echo(b):\n"
                + "   return b\n"
                + "$$;", serviceUrl);
        return (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(createFunctionSql, 32).get(0);
    }

    @Test
    public void testPyInlineUDFWithServiceUrl() {
        try {
            Config.enable_udf = true;
            String url = "grpc+tcp://192.168.1.10:8815";
            CreateFunctionStmt stmt = createPyInlineStmtWithServiceUrl(url);
            new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            Function fn = stmt.getFunction();
            Assertions.assertInstanceOf(ScalarFunction.class, fn);
            Assertions.assertEquals(url, ((ScalarFunction) fn).getServiceUrl(),
                    "service_url property must be carried onto the ScalarFunction");
            Assertions.assertEquals(url, fn.toThrift().getService_url(),
                    "service_url must be shipped to the BE via TFunction");
        } finally {
            Config.enable_udf = false;
        }
    }

    @Test
    public void testPyInlineUDFWithoutServiceUrl() {
        try {
            Config.enable_udf = true;
            CreateFunctionStmt stmt = createPyInlineStmtNoFile("a");
            new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            Assertions.assertNull(((ScalarFunction) stmt.getFunction()).getServiceUrl(),
                    "service_url must be null (local spawn) when not specified");
            Assertions.assertFalse(stmt.getFunction().toThrift().isSetService_url(),
                    "TFunction.service_url must be unset when no service_url is specified");
        } finally {
            Config.enable_udf = false;
        }
    }
    public static class DateEval {
        public java.time.LocalDateTime evaluate(java.time.LocalDate d, java.time.LocalDateTime ts) {
            return ts;
        }
    }

    @Test
    public void testJScalarUDFDateDateTime() {
        try {
            Config.enable_udf = true;
            mockClazz(DateEval.class);
            String createFunctionSql = buildFunction("datetime", "date, datetime");
            CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(
                    createFunctionSql, 32).get(0);
            new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            Assertions.assertEquals("0xff", stmt.getFunction().getChecksum());
        } finally {
            Config.enable_udf = false;
        }
    }

    @Test
    public void testJScalarUDFDateMismatchedJavaType() {
        // Java method takes LocalDate but SQL declares STRING; analyzer must reject the mismatch.
        assertThrows(SemanticException.class, () -> {
            try {
                Config.enable_udf = true;
                mockClazz(DateEval.class);
                String createFunctionSql = buildFunction("datetime", "string, datetime");
                CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(
                        createFunctionSql, 32).get(0);
                new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            } finally {
                Config.enable_udf = false;
            }
        });
    }

    // ----- STRUCT UDF tests -------------------------------------------------
    //
    // Verifies the record-class binding implemented in CreateFunctionAnalyzer:
    //  - STRUCT params/returns must be Java record classes
    //  - record component count must match struct field count
    //  - component types must match (positionally) the SQL field types
    //  - List<scalar> / Map<scalar,scalar> components are allowed
    //  - non-record classes, primitive types, or component count mismatch all
    //    produce a SemanticException at CREATE FUNCTION time

    public record Address(String street, Integer zip) {}

    public record AddressOut(String full, Integer region) {}

    public record WideStruct(String s, Integer i, Long l, Double d) {}

    public record StructWithList(String name, List<String> tags) {}

    public record StructWithMap(String name, Map<String, String> attrs) {}

    public record WrongTypes(Integer street, String zip) {}

    public static class StructEval {
        public AddressOut evaluate(Address addr) {
            return new AddressOut("", 0);
        }
    }

    public static class WideStructEval {
        public WideStruct evaluate(WideStruct s) {
            return s;
        }
    }

    public static class StructListEval {
        public StructWithList evaluate(StructWithList s) {
            return s;
        }
    }

    public static class StructMapEval {
        public StructWithMap evaluate(StructWithMap s) {
            return s;
        }
    }

    public static class StructWrongTypesEval {
        public WrongTypes evaluate(WrongTypes s) {
            return s;
        }
    }

    public static class StructNonRecordEval {
        // Address is a record but the parameter type here is its raw String component;
        // exercises the "STRUCT field bound to non-record" rejection path.
        public AddressOut evaluate(String s) {
            return new AddressOut("", 0);
        }
    }

    @Test
    public void testStructUDFRecord() {
        try {
            Config.enable_udf = true;
            mockClazz(StructEval.class);
            String sql = "CREATE FUNCTION ABC.addr_udf(struct<street string, zip int>) \n"
                    + "RETURNS struct<`full` string, region int> \n"
                    + "properties (\n"
                    + "    \"symbol\" = \"symbol\",\n"
                    + "    \"type\" = \"StarrocksJar\",\n"
                    + "    \"file\" = \"http://localhost:8080/\"\n"
                    + ");";
            CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
            new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            Assertions.assertEquals("0xff", stmt.getFunction().getChecksum());
        } finally {
            Config.enable_udf = false;
        }
    }

    @Test
    public void testStructUDFAllScalarFieldTypes() {
        try {
            Config.enable_udf = true;
            mockClazz(WideStructEval.class);
            String sql = "CREATE FUNCTION ABC.wide(struct<s string, i int, l bigint, d double>) \n"
                    + "RETURNS struct<s string, i int, l bigint, d double> \n"
                    + "properties (\n"
                    + "    \"symbol\" = \"symbol\",\n"
                    + "    \"type\" = \"StarrocksJar\",\n"
                    + "    \"file\" = \"http://localhost:8080/\"\n"
                    + ");";
            CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
            new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            Assertions.assertEquals("0xff", stmt.getFunction().getChecksum());
        } finally {
            Config.enable_udf = false;
        }
    }

    @Test
    public void testStructUDFListField() {
        try {
            Config.enable_udf = true;
            mockClazz(StructListEval.class);
            String sql = "CREATE FUNCTION ABC.with_list(struct<name string, tags array<string>>) \n"
                    + "RETURNS struct<name string, tags array<string>> \n"
                    + "properties (\n"
                    + "    \"symbol\" = \"symbol\",\n"
                    + "    \"type\" = \"StarrocksJar\",\n"
                    + "    \"file\" = \"http://localhost:8080/\"\n"
                    + ");";
            CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
            new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            Assertions.assertEquals("0xff", stmt.getFunction().getChecksum());
        } finally {
            Config.enable_udf = false;
        }
    }

    @Test
    public void testStructUDFMapField() {
        try {
            Config.enable_udf = true;
            mockClazz(StructMapEval.class);
            String sql = "CREATE FUNCTION ABC.with_map(struct<name string, attrs map<string,string>>) \n"
                    + "RETURNS struct<name string, attrs map<string,string>> \n"
                    + "properties (\n"
                    + "    \"symbol\" = \"symbol\",\n"
                    + "    \"type\" = \"StarrocksJar\",\n"
                    + "    \"file\" = \"http://localhost:8080/\"\n"
                    + ");";
            CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
            new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            Assertions.assertEquals("0xff", stmt.getFunction().getChecksum());
        } finally {
            Config.enable_udf = false;
        }
    }

    @Test
    public void testStructUDFNonRecordRejected() {
        assertThrows(SemanticException.class, () -> {
            try {
                Config.enable_udf = true;
                mockClazz(StructNonRecordEval.class);
                String sql = "CREATE FUNCTION ABC.bad(struct<a string>) \n"
                        + "RETURNS struct<`full` string, region int> \n"
                        + "properties (\n"
                        + "    \"symbol\" = \"symbol\",\n"
                        + "    \"type\" = \"StarrocksJar\",\n"
                        + "    \"file\" = \"http://localhost:8080/\"\n"
                        + ");";
                CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
                new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            } finally {
                Config.enable_udf = false;
            }
        });
    }

    @Test
    public void testStructUDFFieldCountMismatchRejected() {
        assertThrows(SemanticException.class, () -> {
            try {
                Config.enable_udf = true;
                mockClazz(StructEval.class);
                // Address record has 2 components but SQL declares 3 fields.
                String sql = "CREATE FUNCTION ABC.bad(struct<a string, b int, c int>) \n"
                        + "RETURNS struct<`full` string, region int> \n"
                        + "properties (\n"
                        + "    \"symbol\" = \"symbol\",\n"
                        + "    \"type\" = \"StarrocksJar\",\n"
                        + "    \"file\" = \"http://localhost:8080/\"\n"
                        + ");";
                CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
                new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            } finally {
                Config.enable_udf = false;
            }
        });
    }

    @Test
    public void testStructUDFFieldTypeMismatchRejected() {
        assertThrows(SemanticException.class, () -> {
            try {
                Config.enable_udf = true;
                mockClazz(StructWrongTypesEval.class);
                // Record (Integer street, String zip) vs SQL (street varchar, zip int) - swapped.
                String sql = "CREATE FUNCTION ABC.bad(struct<street varchar, zip int>) \n"
                        + "RETURNS struct<street varchar, zip int> \n"
                        + "properties (\n"
                        + "    \"symbol\" = \"symbol\",\n"
                        + "    \"type\" = \"StarrocksJar\",\n"
                        + "    \"file\" = \"http://localhost:8080/\"\n"
                        + ");";
                CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
                new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            } finally {
                Config.enable_udf = false;
            }
        });
    }

    // ----- Nested STRUCT (STRUCT inside STRUCT) tests -----------------------
    //
    // Validates that a record component which is itself a record class can bind
    // a nested SQL STRUCT field. This is the only nested-struct shape supported
    // by the BE/Java helper recursion: STRUCT inside ARRAY/MAP would require a
    // per-element record-class side channel that doesn't yet exist (Java type
    // erasure collapses List<Record> to raw List at the JNI boundary).

    public record Inner(Integer a, String b) {}

    public record Outer(String name, Inner inner) {}

    public record Outer2(Inner left, Inner right) {}

    public record DeeplyNested(Outer outer, Inner direct) {}

    public record OuterWithListInner(String name, List<Inner> items) {}

    public static class NestedStructEval {
        public Outer evaluate(Outer o) {
            return o;
        }
    }

    public static class NestedStructTwoFieldsEval {
        public Outer2 evaluate(Outer2 o) {
            return o;
        }
    }

    public static class DeeplyNestedEval {
        public DeeplyNested evaluate(DeeplyNested o) {
            return o;
        }
    }

    public static class StructArrayOfStructEval {
        // Field component is List<Inner>; RecordComponent.getGenericType() preserves
        // Inner.class through the ParameterizedType actual arguments, so the analyzer
        // recursion can drill into the nested STRUCT and bind it to Inner.
        public OuterWithListInner evaluate(OuterWithListInner o) {
            return o;
        }
    }

    @Test
    public void testStructUDFNestedStruct() {
        try {
            Config.enable_udf = true;
            mockClazz(NestedStructEval.class);
            String sql = "CREATE FUNCTION ABC.nested(struct<name string, `inner` struct<a int, b string>>) \n"
                    + "RETURNS struct<name string, `inner` struct<a int, b string>> \n"
                    + "properties (\n"
                    + "    \"symbol\" = \"symbol\",\n"
                    + "    \"type\" = \"StarrocksJar\",\n"
                    + "    \"file\" = \"http://localhost:8080/\"\n"
                    + ");";
            CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
            new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            Assertions.assertEquals("0xff", stmt.getFunction().getChecksum());
        } finally {
            Config.enable_udf = false;
        }
    }

    @Test
    public void testStructUDFTwoNestedStructFields() {
        try {
            Config.enable_udf = true;
            mockClazz(NestedStructTwoFieldsEval.class);
            String sql = "CREATE FUNCTION ABC.nested2("
                    + "struct<`left` struct<a int, b string>, `right` struct<a int, b string>>) \n"
                    + "RETURNS struct<`left` struct<a int, b string>, `right` struct<a int, b string>> \n"
                    + "properties (\n"
                    + "    \"symbol\" = \"symbol\",\n"
                    + "    \"type\" = \"StarrocksJar\",\n"
                    + "    \"file\" = \"http://localhost:8080/\"\n"
                    + ");";
            CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
            new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            Assertions.assertEquals("0xff", stmt.getFunction().getChecksum());
        } finally {
            Config.enable_udf = false;
        }
    }

    @Test
    public void testStructUDFTwoLevelNesting() {
        try {
            Config.enable_udf = true;
            mockClazz(DeeplyNestedEval.class);
            String sql = "CREATE FUNCTION ABC.deeply(struct<"
                    + "`outer` struct<name string, `inner` struct<a int, b string>>,"
                    + "direct struct<a int, b string>>) \n"
                    + "RETURNS struct<"
                    + "`outer` struct<name string, `inner` struct<a int, b string>>,"
                    + "direct struct<a int, b string>> \n"
                    + "properties (\n"
                    + "    \"symbol\" = \"symbol\",\n"
                    + "    \"type\" = \"StarrocksJar\",\n"
                    + "    \"file\" = \"http://localhost:8080/\"\n"
                    + ");";
            CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
            new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            Assertions.assertEquals("0xff", stmt.getFunction().getChecksum());
        } finally {
            Config.enable_udf = false;
        }
    }

    @Test
    public void testStructUDFNestedStructTypeMismatchRejected() {
        // Inner record is (Integer a, String b); SQL declares the inner field as
        // (a varchar, b varchar), so the recursion into checkStructRecord must
        // surface a type mismatch on Inner.a (Integer vs String).
        assertThrows(SemanticException.class, () -> {
            try {
                Config.enable_udf = true;
                mockClazz(NestedStructEval.class);
                String sql = "CREATE FUNCTION ABC.bad(struct<name varchar, `inner` struct<a varchar, b varchar>>) \n"
                        + "RETURNS struct<name varchar, `inner` struct<a varchar, b varchar>> \n"
                        + "properties (\n"
                        + "    \"symbol\" = \"symbol\",\n"
                        + "    \"type\" = \"StarrocksJar\",\n"
                        + "    \"file\" = \"http://localhost:8080/\"\n"
                        + ");";
                CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
                new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            } finally {
                Config.enable_udf = false;
            }
        });
    }

    @Test
    public void testStructUDFArrayOfStructFieldAccepted() {
        // ARRAY<STRUCT> as a record component: List<Inner> preserves Inner.class via
        // RecordComponent.getGenericType() actual type arguments, so the analyzer
        // resolves the element record class and accepts the binding.
        try {
            Config.enable_udf = true;
            mockClazz(StructArrayOfStructEval.class);
            String sql = "CREATE FUNCTION ABC.list_of_struct("
                    + "struct<name string, items array<struct<a int, b string>>>) \n"
                    + "RETURNS struct<name string, items array<struct<a int, b string>>> \n"
                    + "properties (\n"
                    + "    \"symbol\" = \"symbol\",\n"
                    + "    \"type\" = \"StarrocksJar\",\n"
                    + "    \"file\" = \"http://localhost:8080/\"\n"
                    + ");";
            CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
            new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            Assertions.assertEquals("0xff", stmt.getFunction().getChecksum());
        } finally {
            Config.enable_udf = false;
        }
    }

    public static class TopLevelArrayOfStructEval {
        // Top-level List<Inner> parameter: Method.getGenericParameterTypes()[i] preserves
        // Inner.class via the ParameterizedType actual arguments.
        public List<Inner> evaluate(List<Inner> items) {
            return items;
        }
    }

    @Test
    public void testTopLevelArrayOfStructAccepted() {
        try {
            Config.enable_udf = true;
            mockClazz(TopLevelArrayOfStructEval.class);
            String sql = "CREATE FUNCTION ABC.top_list(array<struct<a int, b string>>) \n"
                    + "RETURNS array<struct<a int, b string>> \n"
                    + "properties (\n"
                    + "    \"symbol\" = \"symbol\",\n"
                    + "    \"type\" = \"StarrocksJar\",\n"
                    + "    \"file\" = \"http://localhost:8080/\"\n"
                    + ");";
            CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
            new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            Assertions.assertEquals("0xff", stmt.getFunction().getChecksum());
        } finally {
            Config.enable_udf = false;
        }
    }

    public static class TopLevelMapOfStructEval {
        public Map<String, Inner> evaluate(Map<String, Inner> m) {
            return m;
        }
    }

    @Test
    public void testTopLevelMapOfStructAccepted() {
        try {
            Config.enable_udf = true;
            mockClazz(TopLevelMapOfStructEval.class);
            String sql = "CREATE FUNCTION ABC.top_map(map<string, struct<a int, b string>>) \n"
                    + "RETURNS map<string, struct<a int, b string>> \n"
                    + "properties (\n"
                    + "    \"symbol\" = \"symbol\",\n"
                    + "    \"type\" = \"StarrocksJar\",\n"
                    + "    \"file\" = \"http://localhost:8080/\"\n"
                    + ");";
            CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
            new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            Assertions.assertEquals("0xff", stmt.getFunction().getChecksum());
        } finally {
            Config.enable_udf = false;
        }
    }

    @Test
    public void testCreateRejectsUnsizedVarcharArg() {
        SemanticException ex = assertThrows(SemanticException.class, () -> {
            try {
                Config.enable_udf = true;
                CreateFunctionStmt stmt = (CreateFunctionStmt)
                        com.starrocks.sql.parser.SqlParser.parse(buildFunction("int", "varchar"), 32).get(0);
                new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            } finally {
                Config.enable_udf = false;
            }
        });
        Assertions.assertTrue(ex.getMessage().contains("Varchar size must be > 0"), ex.getMessage());
    }

    @Test
    public void testCreateRejectsUnsizedCharArg() {
        SemanticException ex = assertThrows(SemanticException.class, () -> {
            try {
                Config.enable_udf = true;
                CreateFunctionStmt stmt = (CreateFunctionStmt)
                        com.starrocks.sql.parser.SqlParser.parse(buildFunction("int", "char"), 32).get(0);
                new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            } finally {
                Config.enable_udf = false;
            }
        });
        Assertions.assertTrue(ex.getMessage().contains("Char size must be > 0"), ex.getMessage());
    }

    @Test
    public void testCreateRejectsUnsizedVarcharReturnType() {
        SemanticException ex = assertThrows(SemanticException.class, () -> {
            try {
                Config.enable_udf = true;
                CreateFunctionStmt stmt = (CreateFunctionStmt)
                        com.starrocks.sql.parser.SqlParser.parse(buildFunction("varchar", "int"), 32).get(0);
                new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            } finally {
                Config.enable_udf = false;
            }
        });
        Assertions.assertTrue(ex.getMessage().contains("Varchar size must be > 0"), ex.getMessage());
    }

    @Test
    public void testCreateRejectsUnsizedVarcharInsideArray() {
        SemanticException ex = assertThrows(SemanticException.class, () -> {
            try {
                Config.enable_udf = true;
                CreateFunctionStmt stmt = (CreateFunctionStmt)
                        com.starrocks.sql.parser.SqlParser.parse(buildFunction("int", "array<varchar>"), 32).get(0);
                new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            } finally {
                Config.enable_udf = false;
            }
        });
        Assertions.assertTrue(ex.getMessage().contains("Varchar size must be > 0"), ex.getMessage());
    }

    @Test
    public void testCreateAcceptsSizedVarcharInsideArray() {
        try {
            Config.enable_udf = true;
            mockClazz(NestedArrayEval.class);
            CreateFunctionStmt stmt = (CreateFunctionStmt)
                    com.starrocks.sql.parser.SqlParser.parse(
                            buildFunction("array<int>", "array<varchar(65500)>"), 32).get(0);
            new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            Assertions.assertEquals("0xff", stmt.getFunction().getChecksum());
        } finally {
            Config.enable_udf = false;
        }
    }

    @Test
    public void testCreateRejectsUnsizedVarcharAsMapKey() {
        SemanticException ex = assertThrows(SemanticException.class, () -> {
            try {
                Config.enable_udf = true;
                CreateFunctionStmt stmt = (CreateFunctionStmt)
                        com.starrocks.sql.parser.SqlParser.parse(buildFunction("int", "map<varchar, int>"), 32).get(0);
                new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            } finally {
                Config.enable_udf = false;
            }
        });
        Assertions.assertTrue(ex.getMessage().contains("Varchar size must be > 0"), ex.getMessage());
    }

    @Test
    public void testCreateRejectsUnsizedVarcharAsMapValue() {
        SemanticException ex = assertThrows(SemanticException.class, () -> {
            try {
                Config.enable_udf = true;
                CreateFunctionStmt stmt = (CreateFunctionStmt)
                        com.starrocks.sql.parser.SqlParser.parse(buildFunction("int", "map<int, varchar>"), 32).get(0);
                new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            } finally {
                Config.enable_udf = false;
            }
        });
        Assertions.assertTrue(ex.getMessage().contains("Varchar size must be > 0"), ex.getMessage());
    }
    // Covers checkVarargsParametersGeneric's `for (i = 0; i < length - 1; i++)`
    // body which only fires when declaredArgTypes.length >= 2 (existing varargs
    // tests use a single varargs-only signature, so this loop stays cold).
    public static class FixedAndVarargsEval {
        public String evaluate(Integer fixed, String... rest) {
            StringBuilder sb = new StringBuilder().append(fixed).append(':');
            for (int i = 0; i < rest.length; i++) {
                if (i > 0) {
                    sb.append(',');
                }
                sb.append(rest[i]);
            }
            return sb.toString();
        }
    }

    @Test
    public void testScalarVarargsWithFixedParam() {
        try {
            Config.enable_udf = true;
            mockClazz(FixedAndVarargsEval.class);
            String sql = "CREATE FUNCTION ABC.fixed_then_varargs(int, string, ...) \n"
                    + "RETURNS string \n"
                    + "properties (\n"
                    + "    \"symbol\" = \"symbol\",\n"
                    + "    \"type\" = \"StarrocksJar\",\n"
                    + "    \"file\" = \"http://localhost:8080/\"\n"
                    + ");";
            CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
            new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            Assertions.assertEquals("0xff", stmt.getFunction().getChecksum());
            Assertions.assertTrue(stmt.getFunction().hasVarArgs());
        } finally {
            Config.enable_udf = false;
        }
    }

    // Parameterized varargs: the Java method's varargs slot is `List<Integer>...`
    // (or any other parameterized type) so reflection exposes the varargs slot's
    // formal type as a GenericArrayType, not a raw Class<Integer[]>. Covers the
    // GenericArrayType.getGenericComponentType() unwrap branch in
    // checkVarargsParametersGeneric — the same path BE side relies on to
    // recover STRUCT element classes from `List<Inner>...` style varargs.
    public static class ParameterizedVarargsEval {
        @SafeVarargs
        public final Integer evaluate(List<Integer>... lists) {
            int sum = 0;
            for (List<Integer> l : lists) {
                if (l != null) {
                    for (Integer v : l) {
                        if (v != null) {
                            sum += v;
                        }
                    }
                }
            }
            return sum;
        }
    }

    @Test
    public void testParameterizedVarargsScalarUDF() {
        try {
            Config.enable_udf = true;
            mockClazz(ParameterizedVarargsEval.class);
            String sql = "CREATE FUNCTION ABC.param_varargs(array<int>, ...) \n"
                    + "RETURNS int \n"
                    + "properties (\n"
                    + "    \"symbol\" = \"symbol\",\n"
                    + "    \"type\" = \"StarrocksJar\",\n"
                    + "    \"file\" = \"http://localhost:8080/\"\n"
                    + ");";
            CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
            new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            Assertions.assertEquals("0xff", stmt.getFunction().getChecksum());
            Assertions.assertTrue(stmt.getFunction().hasVarArgs());
        } finally {
            Config.enable_udf = false;
        }
    }

    // ----- STRUCT support for UDAF / UDTF -----------------------------------
    //
    // Scalar UDF struct support shipped first; these tests cover the recursive
    // analyzer reuse for UDAF (update + finalize) and UDTF (process), plus
    // STRUCT-bearing types nested inside ARRAY / MAP arg / return slots.

    public static class StructAggEval {
        public static class State {
            public int serializeLength() {
                return 0;
            }
        }

        public State create() {
            return new State();
        }

        public void destroy(State state) {
        }

        public final void update(State state, Address addr) {
        }

        public void serialize(State state, java.nio.ByteBuffer buff) {
        }

        public void merge(State state, java.nio.ByteBuffer buffer) {
        }

        public AddressOut finalize(State state) {
            return null;
        }
    }

    private void mockUdafClazz(Class<?> mainClazz, Class<?> stateClazz) {
        new MockUp<CreateFunctionAnalyzer>() {
            @Mock
            public String computeMd5(CreateFunctionStmt stmt) {
                return "0xff";
            }
        };
        new MockUp<UDFInternalClassLoader>() {
            @Mock
            public final Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
                if (name.contains("$")) {
                    return stateClazz;
                }
                return mainClazz;
            }
        };
    }

    @Test
    public void testStructUDAFRecord() {
        try {
            Config.enable_udf = true;
            mockUdafClazz(StructAggEval.class, StructAggEval.State.class);
            String sql = "CREATE AGGREGATE FUNCTION ABC.struct_agg(struct<street string, zip int>) \n"
                    + "RETURNS struct<`full` string, region int> \n"
                    + "properties (\n"
                    + "    \"symbol\" = \"symbol\",\n"
                    + "    \"type\" = \"StarrocksJar\",\n"
                    + "    \"file\" = \"http://localhost:8080/\"\n"
                    + ");";
            CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
            new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            Assertions.assertEquals("0xff", stmt.getFunction().getChecksum());
        } finally {
            Config.enable_udf = false;
        }
    }

    public static class StructListAggEval {
        public static class State {
            public int serializeLength() {
                return 0;
            }
        }

        public State create() {
            return new State();
        }

        public void destroy(State state) {
        }

        public final void update(State state, List<Address> addrs) {
        }

        public void serialize(State state, java.nio.ByteBuffer buff) {
        }

        public void merge(State state, java.nio.ByteBuffer buffer) {
        }

        public List<AddressOut> finalize(State state) {
            return null;
        }
    }

    @Test
    public void testStructUDAFArrayOfRecord() {
        try {
            Config.enable_udf = true;
            mockUdafClazz(StructListAggEval.class, StructListAggEval.State.class);
            String sql = "CREATE AGGREGATE FUNCTION ABC.struct_list_agg(array<struct<street string, zip int>>) \n"
                    + "RETURNS array<struct<`full` string, region int>> \n"
                    + "properties (\n"
                    + "    \"symbol\" = \"symbol\",\n"
                    + "    \"type\" = \"StarrocksJar\",\n"
                    + "    \"file\" = \"http://localhost:8080/\"\n"
                    + ");";
            CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
            new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            Assertions.assertEquals("0xff", stmt.getFunction().getChecksum());
        } finally {
            Config.enable_udf = false;
        }
    }

    public static class StructUdafFieldCountMismatchEval {
        public static class State {
            public int serializeLength() {
                return 0;
            }
        }

        public State create() {
            return new State();
        }

        public void destroy(State state) {
        }

        // Address has 2 components but the SQL declares 3 fields.
        public final void update(State state, Address addr) {
        }

        public void serialize(State state, java.nio.ByteBuffer buff) {
        }

        public void merge(State state, java.nio.ByteBuffer buffer) {
        }

        public AddressOut finalize(State state) {
            return null;
        }
    }

    @Test
    public void testStructUDAFFieldCountMismatchRejected() {
        assertThrows(SemanticException.class, () -> {
            try {
                Config.enable_udf = true;
                mockUdafClazz(StructUdafFieldCountMismatchEval.class,
                        StructUdafFieldCountMismatchEval.State.class);
                String sql = "CREATE AGGREGATE FUNCTION ABC.bad(struct<a string, b int, c int>) \n"
                        + "RETURNS struct<`full` string, region int> \n"
                        + "properties (\n"
                        + "    \"symbol\" = \"symbol\",\n"
                        + "    \"type\" = \"StarrocksJar\",\n"
                        + "    \"file\" = \"http://localhost:8080/\"\n"
                        + ");";
                CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
                new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            } finally {
                Config.enable_udf = false;
            }
        });
    }

    public static class StructUDTF {
        public AddressOut[] process(Address addr) {
            return new AddressOut[0];
        }
    }

    @Test
    public void testStructUDTF() {
        try {
            Config.enable_udf = true;
            mockClazz(StructUDTF.class);
            String sql = "CREATE TABLE FUNCTION ABC.struct_udtf(struct<street string, zip int>) \n"
                    + "RETURNS struct<`full` string, region int> \n"
                    + "properties (\n"
                    + "    \"symbol\" = \"symbol\",\n"
                    + "    \"type\" = \"StarrocksJar\",\n"
                    + "    \"file\" = \"http://localhost:8080/\"\n"
                    + ");";
            CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
            new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            Assertions.assertEquals("0xff", stmt.getFunction().getChecksum());
        } finally {
            Config.enable_udf = false;
        }
    }

    public static class StructListUDTF {
        public AddressOut[] process(List<Address> addrs) {
            return new AddressOut[0];
        }
    }

    @Test
    public void testStructUDTFArrayOfRecord() {
        try {
            Config.enable_udf = true;
            mockClazz(StructListUDTF.class);
            String sql = "CREATE TABLE FUNCTION ABC.struct_list_udtf(array<struct<street string, zip int>>) \n"
                    + "RETURNS struct<`full` string, region int> \n"
                    + "properties (\n"
                    + "    \"symbol\" = \"symbol\",\n"
                    + "    \"type\" = \"StarrocksJar\",\n"
                    + "    \"file\" = \"http://localhost:8080/\"\n"
                    + ");";
            CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
            new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            Assertions.assertEquals("0xff", stmt.getFunction().getChecksum());
        } finally {
            Config.enable_udf = false;
        }
    }

    public static class StructUdtfFieldCountMismatchEval {
        public AddressOut[] process(Address addr) {
            return new AddressOut[0];
        }
    }

    @Test
    public void testStructUDTFFieldCountMismatchRejected() {
        assertThrows(SemanticException.class, () -> {
            try {
                Config.enable_udf = true;
                mockClazz(StructUdtfFieldCountMismatchEval.class);
                String sql = "CREATE TABLE FUNCTION ABC.bad(struct<a string, b int, c int>) \n"
                        + "RETURNS struct<`full` string, region int> \n"
                        + "properties (\n"
                        + "    \"symbol\" = \"symbol\",\n"
                        + "    \"type\" = \"StarrocksJar\",\n"
                        + "    \"file\" = \"http://localhost:8080/\"\n"
                        + ");";
                CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
                new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            } finally {
                Config.enable_udf = false;
            }
        });
    }

    private CreateFunctionStmt createPyInlineStmtWithStrict(String kind, String strictProperty) {
        Config.enable_udf = true;
        String createFunctionSql = String.format("CREATE %s FUNCTION ABC.MY_PY_UDF_NULLS(bigint) \n"
                + "RETURNS bigint \n"
                + "%s\n"
                + "type = 'Python'\n"
                + "symbol = 'add_one'\n"
                + "AS $$\n"
                + "def add_one(x):\n"
                + "   return x + 1\n"
                + "$$;", kind, strictProperty);
        return (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(createFunctionSql, 32).get(0);
    }

    @Test
    public void testNotStrictIsTheDefault() {
        try {
            for (String property : new String[] {"", "strict = 'false'", "STRICT = 'FALSE'"}) {
                CreateFunctionStmt stmt = createPyInlineStmtWithStrict("", property);
                new CreateFunctionAnalyzer().analyze(stmt, connectContext);
                Function fn = stmt.getFunction();
                Assertions.assertFalse(fn.isStrict(), property);
                Assertions.assertFalse(fn.toThrift().isSetStrict(), property);
            }
        } finally {
            Config.enable_udf = false;
        }
    }

    @Test
    public void testStrict() {
        try {
            for (String property : new String[] {"strict = 'true'", "STRICT = 'TRUE'"}) {
                CreateFunctionStmt stmt = createPyInlineStmtWithStrict("", property);
                new CreateFunctionAnalyzer().analyze(stmt, connectContext);
                Function fn = stmt.getFunction();
                Assertions.assertTrue(fn.isStrict(), property);
                Assertions.assertTrue(fn.toThrift().isStrict(), property);
            }
        } finally {
            Config.enable_udf = false;
        }
    }

    @Test
    public void testStrictRejectsOtherValues() {
        try {
            for (String value : new String[] {"yes", "1", ""}) {
                CreateFunctionStmt stmt = createPyInlineStmtWithStrict("", "strict = '" + value + "'");
                SemanticException e = assertThrows(SemanticException.class,
                        () -> new CreateFunctionAnalyzer().analyze(stmt, connectContext));
                Assertions.assertTrue(e.getMessage().contains("'strict' must be 'true' or 'false'"), e.getMessage());
            }
        } finally {
            Config.enable_udf = false;
        }
    }

    @Test
    public void testStrictSurvivesShowCreateFunction() {
        try {
            CreateFunctionStmt stmt = createPyInlineStmtWithStrict("", "strict = 'true'");
            new CreateFunctionAnalyzer().analyze(stmt, connectContext);
            String shown = stmt.getFunction().toSql(false);
            Assertions.assertTrue(shown.contains("\"strict\" = \"true\""), shown);
            CreateFunctionStmt recreated =
                    (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(shown, 32).get(0);
            new CreateFunctionAnalyzer().analyze(recreated, connectContext);
            Assertions.assertTrue(recreated.getFunction().isStrict(), shown);
        } finally {
            Config.enable_udf = false;
        }
    }

    @Test
    public void testStrictNotForWindowFunctions() {
        try {
            CreateFunctionStmt stmt = createPyInlineStmtWithStrict("AGGREGATE", "strict = 'true'\nanalytic = 'true'");
            SemanticException e = assertThrows(SemanticException.class,
                    () -> new CreateFunctionAnalyzer().analyze(stmt, connectContext));
            Assertions.assertTrue(e.getMessage().contains("'strict' = 'true' is not supported for window functions"),
                    e.getMessage());
        } finally {
            Config.enable_udf = false;
        }
    }

    public static class PrimitiveAgg {
        public static class State {
            public int serializeLength() {
                return 0;
            }
        }

        public State create() {
            return new State();
        }

        public void destroy(State state) {
        }

        public final void update(State state, int a, Long b) {
        }

        public void serialize(State state, java.nio.ByteBuffer buff) {
        }

        public void merge(State state, java.nio.ByteBuffer buffer) {
        }

        public Long finalize(State state) {
            return null;
        }
    }

    public static class PrimitiveUdtf {
        public String[] process(int n, String s) {
            return null;
        }
    }

    private Function analyzeJavaUdafOrUdtf(String kind, Class<?> clazz, Class<?> stateClazz, String args,
                                           String ret, String strictProperty) {
        Config.enable_udf = true;
        mockUdafClazz(clazz, stateClazz);
        String sql = "CREATE " + kind + " FUNCTION ABC.f(" + args + ") \n"
                + "RETURNS " + ret + " \n"
                + "properties (\n"
                + (strictProperty == null ? "" : "    " + strictProperty + ",\n")
                + "    \"symbol\" = \"symbol\",\n"
                + "    \"type\" = \"StarrocksJar\",\n"
                + "    \"file\" = \"http://localhost:8080/\"\n"
                + ");";
        CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
        new CreateFunctionAnalyzer().analyze(stmt, connectContext);
        return stmt.getFunction();
    }

    @Test
    public void testStrictAggregateAndTableFunctions() {
        try {
            for (String kind : List.of("AGGREGATE", "TABLE")) {
                Class<?> clazz = kind.equals("AGGREGATE") ? PrimitiveAgg.class : PrimitiveUdtf.class;
                String args = kind.equals("AGGREGATE") ? "int, bigint" : "int, string";
                String ret = kind.equals("AGGREGATE") ? "bigint" : "string";
                Function notStrict = analyzeJavaUdafOrUdtf(kind, clazz, PrimitiveAgg.State.class, args, ret, null);
                Assertions.assertFalse(notStrict.isStrict(), kind);
                Assertions.assertFalse(notStrict.toSql(false).contains("strict"), kind);
                Assertions.assertFalse(notStrict.getProperties().contains("strict"), kind);

                Function strict = analyzeJavaUdafOrUdtf(kind, clazz, PrimitiveAgg.State.class, args, ret,
                        "\"strict\" = \"true\"");
                Assertions.assertTrue(strict.isStrict(), kind);
                Assertions.assertTrue(strict.toSql(false).contains("\"strict\" = \"true\""), strict.toSql(false));
                Assertions.assertTrue(strict.getProperties().contains("\"strict\":\"true\""), strict.getProperties());
                Assertions.assertTrue(strict.copy().isStrict(), kind);
            }
        } finally {
            Config.enable_udf = false;
        }
    }

    @Test
    public void testPrimitiveTypesInAggregateAndTableFunctions() {
        try {
            SemanticException e = assertThrows(SemanticException.class, () -> analyzeJavaUdafOrUdtf("AGGREGATE",
                    PrimitiveAgg.class, PrimitiveAgg.State.class, "bigint, bigint", "bigint", null));
            Assertions.assertTrue(e.getMessage().contains("[int] type does not match java.lang.Long"), e.getMessage());
            e = assertThrows(SemanticException.class, () -> analyzeJavaUdafOrUdtf("TABLE",
                    PrimitiveUdtf.class, PrimitiveAgg.State.class, "double, string", "string", null));
            Assertions.assertTrue(e.getMessage().contains("[int] type does not match java.lang.Double"),
                    e.getMessage());
        } finally {
            Config.enable_udf = false;
        }
    }

    public static class PrimitiveEval {
        public int evaluate(int a, Integer b) {
            return a + b;
        }
    }

    public static class PrimitiveReturnEval {
        public long evaluate(Long a) {
            return a == null ? -1 : a;
        }
    }

    public static class PrimitiveVarargsEval {
        public int evaluate(int... values) {
            return values.length;
        }
    }

    private CreateFunctionStmt analyzeJavaUdf(Class<?> clazz, String ret, String args, String strictProperty) {
        Config.enable_udf = true;
        mockClazz(clazz);
        String sql = buildFunction(ret, args);
        if (strictProperty != null) {
            sql = sql.replace("\"type\" = \"StarrocksJar\",", "\"type\" = \"StarrocksJar\", " + strictProperty + ",");
        }
        CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
        new CreateFunctionAnalyzer().analyze(stmt, connectContext);
        return stmt;
    }

    @Test
    public void testJavaPrimitiveTypes() {
        try {
            // A primitive parameter does not change "strict": a NULL for it is an error at run time unless the
            // function is strict.
            Assertions.assertFalse(analyzeJavaUdf(PrimitiveEval.class, "int", "int, int", null)
                    .getFunction().isStrict());
            Assertions.assertFalse(analyzeJavaUdf(PrimitiveEval.class, "int", "int, int", "\"strict\" = \"false\"")
                    .getFunction().isStrict());
            Assertions.assertTrue(analyzeJavaUdf(PrimitiveEval.class, "int", "int, int", "\"strict\" = \"true\"")
                    .getFunction().isStrict());
            Assertions.assertFalse(analyzeJavaUdf(PrimitiveReturnEval.class, "bigint", "bigint", null)
                    .getFunction().isStrict());
        } finally {
            Config.enable_udf = false;
        }
    }

    @Test
    public void testJavaPrimitiveTypeMustMatch() {
        try {
            SemanticException e = assertThrows(SemanticException.class,
                    () -> analyzeJavaUdf(PrimitiveEval.class, "int", "bigint, int", null));
            Assertions.assertTrue(e.getMessage().contains("[int] type does not match java.lang.Long"),
                    e.getMessage());
            e = assertThrows(SemanticException.class,
                    () -> analyzeJavaUdf(PrimitiveEval.class, "bigint", "int, int", null));
            Assertions.assertTrue(e.getMessage().contains("type does not match java.lang.Long"), e.getMessage());
            e = assertThrows(SemanticException.class,
                    () -> analyzeJavaUdf(PrimitiveEval.class, "int", "string, int", null));
            Assertions.assertTrue(e.getMessage().contains("type does not match java.lang.String"), e.getMessage());
            // Varargs keep boxed types only.
            e = assertThrows(SemanticException.class,
                    () -> analyzeJavaUdf(PrimitiveVarargsEval.class, "int", "int, ...", null));
            Assertions.assertTrue(e.getMessage().contains("type does not match java.lang.Integer"), e.getMessage());
        } finally {
            Config.enable_udf = false;
        }
    }

    public static class ByteBufferEval {
        public java.nio.ByteBuffer evaluate(java.nio.ByteBuffer a, String b) {
            return a;
        }
    }

    public static class ByteBufferVarargsEval {
        public String evaluate(java.nio.ByteBuffer... values) {
            return null;
        }
    }

    @Test
    public void testJavaByteBufferForString() {
        try {
            analyzeJavaUdf(ByteBufferEval.class, "string", "string, string", null);
            analyzeJavaUdf(ByteBufferEval.class, "varchar(10)", "char(10), varchar(20)", null);

            SemanticException e = assertThrows(SemanticException.class,
                    () -> analyzeJavaUdf(ByteBufferEval.class, "string", "int, string", null));
            Assertions.assertTrue(e.getMessage().contains("type does not match java.lang.Integer"), e.getMessage());
            e = assertThrows(SemanticException.class,
                    () -> analyzeJavaUdf(ByteBufferEval.class, "int", "string, string", null));
            Assertions.assertTrue(e.getMessage().contains("type does not match java.lang.Integer"), e.getMessage());
            // Varargs take String only.
            e = assertThrows(SemanticException.class,
                    () -> analyzeJavaUdf(ByteBufferVarargsEval.class, "string", "string, ...", null));
            Assertions.assertTrue(e.getMessage().contains("type does not match java.lang.String"), e.getMessage());
        } finally {
            Config.enable_udf = false;
        }
    }

    public static class ByteBufferAgg {
        public static class State {
            public int serializeLength() {
                return 0;
            }
        }

        public State create() {
            return new State();
        }

        public void destroy(State state) {
        }

        public void update(State state, java.nio.ByteBuffer a) {
        }

        public void serialize(State state, java.nio.ByteBuffer buff) {
        }

        public void merge(State state, java.nio.ByteBuffer buff) {
        }

        public String finalize(State state) {
            return null;
        }
    }

    public static class ByteBufferUdtf {
        public String[] process(java.nio.ByteBuffer a) {
            return null;
        }
    }

    @Test
    public void testJavaByteBufferInScalarFunctionOnly() {
        try {
            SemanticException e = assertThrows(SemanticException.class, () -> analyzeJavaUdafOrUdtf("AGGREGATE",
                    ByteBufferAgg.class, ByteBufferAgg.State.class, "string", "string", null));
            Assertions.assertTrue(e.getMessage().contains("type does not match java.lang.String"), e.getMessage());
            e = assertThrows(SemanticException.class, () -> analyzeJavaUdafOrUdtf("TABLE",
                    ByteBufferUdtf.class, ByteBufferAgg.State.class, "string", "string", null));
            Assertions.assertTrue(e.getMessage().contains("type does not match java.lang.String"), e.getMessage());
        } finally {
            Config.enable_udf = false;
        }
    }

    private CreateFunctionStmt createWasmStmt(String kind, String properties) {
        Config.enable_udf = true;
        String sql = "CREATE " + kind + " FUNCTION ABC.WASM_ADD_ONE(bigint) RETURNS bigint PROPERTIES (" + properties + ")";
        return (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
    }

    private static void assertWasmRejected(CreateFunctionStmt stmt, String message) {
        SemanticException e = assertThrows(SemanticException.class,
                () -> new CreateFunctionAnalyzer().analyze(stmt, connectContext));
        Assertions.assertTrue(e.getMessage().contains(message), e.getMessage());
    }

    @Test
    public void testWasmUDF() {
        CreateFunctionStmt stmt = createWasmStmt("",
                "\"type\" = \"Wasm\", \"symbol\" = \"add_one\", \"file\" = \"http://a/udf.wasm\"");
        new CreateFunctionAnalyzer().analyze(stmt, connectContext);
        ScalarFunction fn = (ScalarFunction) stmt.getFunction();
        Assertions.assertEquals(TFunctionBinaryType.WASM, fn.getBinaryType());
        Assertions.assertEquals("add_one", fn.getSymbolName());
        Assertions.assertEquals("arrow", fn.getInputType());
        Assertions.assertEquals("http://a/udf.wasm", fn.getLocation().toString());
        // SHOW CREATE FUNCTION gives back a statement that creates the same function.
        String sql = fn.toSql(false);
        Assertions.assertTrue(sql.contains("\"type\" = \"Wasm\""), sql);
        Assertions.assertTrue(sql.contains("\"input\" = \"arrow\""), sql);
    }

    @Test
    public void testWasmUDFStrict() {
        CreateFunctionStmt stmt = createWasmStmt("", "\"type\" = \"Wasm\", \"symbol\" = \"add_one\", "
                + "\"file\" = \"http://a/udf.wasm\", \"strict\" = \"true\"");
        new CreateFunctionAnalyzer().analyze(stmt, connectContext);
        Assertions.assertTrue(stmt.getFunction().isStrict());
        String sql = stmt.getFunction().toSql(false);
        Assertions.assertTrue(sql.contains("\"strict\" = \"true\""), sql);
    }

    @Test
    public void testWasmUDFExplicitArrowInput() {
        CreateFunctionStmt stmt = createWasmStmt("", "\"type\" = \"wasm\", \"symbol\" = \"add_one\", "
                + "\"file\" = \"http://a/udf.WASM\", \"input\" = \"arrow\"");
        new CreateFunctionAnalyzer().analyze(stmt, connectContext);
        Assertions.assertEquals(TFunctionBinaryType.WASM, stmt.getFunction().getBinaryType());
    }

    @Test
    public void testWasmUDFRejected() {
        assertWasmRejected(createWasmStmt("AGGREGATE",
                        "\"type\" = \"Wasm\", \"symbol\" = \"f\", \"file\" = \"http://a/udf.wasm\""),
                "can only be scalar");
        assertWasmRejected(createWasmStmt("TABLE",
                        "\"type\" = \"Wasm\", \"symbol\" = \"f\", \"file\" = \"http://a/udf.wasm\""),
                "can only be scalar");
        assertWasmRejected(createWasmStmt("", "\"type\" = \"Wasm\", \"symbol\" = \"f\""), "No 'file'");
        assertWasmRejected(createWasmStmt("", "\"type\" = \"Wasm\", \"file\" = \"http://a/udf.wasm\""),
                "No 'symbol'");
        assertWasmRejected(createWasmStmt("",
                        "\"type\" = \"Wasm\", \"symbol\" = \"f\", \"file\" = \"http://a/udf.jar\""),
                "must end with .wasm");
        assertWasmRejected(createWasmStmt("", "\"type\" = \"Wasm\", \"symbol\" = \"f\", "
                        + "\"file\" = \"http://a/udf.wasm\", \"input\" = \"scalar\""),
                "only support 'input'='arrow'");
    }

    @Test
    public void testWasmUDFInlineRejected() {
        Config.enable_udf = true;
        String sql = "CREATE FUNCTION ABC.WASM_INLINE(bigint) RETURNS bigint "
                + "PROPERTIES (\"type\" = \"Wasm\", \"symbol\" = \"f\", \"file\" = \"inline\") AS $$ x $$";
        CreateFunctionStmt stmt = (CreateFunctionStmt) com.starrocks.sql.parser.SqlParser.parse(sql, 32).get(0);
        assertWasmRejected(stmt, "cannot be inline");
    }
}
