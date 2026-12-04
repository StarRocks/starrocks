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

package com.starrocks.catalog;

import com.google.common.collect.Lists;
import com.starrocks.common.DdlException;
import com.starrocks.common.ExceptionChecker;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.fs.HdfsUtil;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.SqlModeHelper;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.sql.analyzer.AstToSQLBuilder;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.BrokerDesc;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.system.Backend;
import com.starrocks.system.SystemInfoService;
import com.starrocks.type.IntegerType;
import com.starrocks.type.StringType;
import com.starrocks.type.VarcharType;
import mockit.Expectations;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class TableFunctionTableTest {

    Map<String, String> newProperties() {
        Map<String, String> properties = new HashMap<>();
        properties.put("path", "fake://some_bucket/some_path/*");
        properties.put("format", "ORC");
        properties.put("columns_from_path", "col_path1, col_path2,   col_path3");
        properties.put("strict_mode", "true");
        properties.put("auto_detect_sample_files", "10");
        properties.put("csv.column_separator", ",");
        properties.put("csv.row_delimiter", "\n");
        properties.put("csv.enclose", "\\");
        properties.put("csv.escape", "'");
        properties.put("csv.skip_header", "2");
        properties.put("csv.trim_space", "true");
        return properties;
    }

    @Test
    public void testNormal() {
        Assertions.assertDoesNotThrow(() -> {
            TableFunctionTable table = new TableFunctionTable(newProperties());
            List<Column> schema = table.getFullSchema();
            Assertions.assertEquals(5, schema.size());
            Assertions.assertEquals(new Column("col_int", IntegerType.INT), schema.get(0));
            Assertions.assertEquals(new Column("col_string", VarcharType.VARCHAR), schema.get(1));
            Assertions.assertEquals(new Column("col_path1", StringType.DEFAULT_STRING, true), schema.get(2));
            Assertions.assertEquals(new Column("col_path2", StringType.DEFAULT_STRING, true), schema.get(3));
            Assertions.assertEquals(new Column("col_path3", StringType.DEFAULT_STRING, true), schema.get(4));
        });
    }

    @Test
    public void testDuplicateColumnsInSchema() {
        Map<String, String> properties = newProperties();

        // duplicate with file schema
        properties.put("columns_from_path", "col_int");
        ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                "Duplicate column name 'col_int' in files table schema [col_int, col_string, col_int]",
                () -> new TableFunctionTable(properties));

        // duplicate in columns from path
        properties.put("columns_from_path", "col_path, col_path");
        ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                "Duplicate column name 'col_path' in files table schema [col_int, col_string, col_path, col_path]",
                () -> new TableFunctionTable(properties));

    }

    @Test
    public void testGetFileSchema(@Mocked GlobalStateMgr globalStateMgr,
                                  @Mocked SystemInfoService systemInfoService) throws Exception {
        new Expectations() {
            {
                globalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
                result = systemInfoService;
                minTimes = 0;

                systemInfoService.getBackendIds(anyBoolean);
                result = new ArrayList<>();
                minTimes = 0;
            }
        };

        TableFunctionTable t = new TableFunctionTable(newProperties());

        Method method = TableFunctionTable.class.getDeclaredMethod("getFileSchema", (Class<?>[]) null);
        method.setAccessible(true);

        InvocationTargetException e = Assertions.assertThrows(InvocationTargetException.class,
                () -> method.invoke(t, (Object[]) null));
        Assertions.assertTrue(e.getCause().getMessage().contains("Failed to send proxy request. No alive backends"));

        new MockUp<RunMode>() {
            @Mock
            public RunMode getCurrentRunMode() {
                return RunMode.SHARED_DATA;
            }
        };

        e = Assertions.assertThrows(InvocationTargetException.class, () -> method.invoke(t, (Object[]) null));
        Assertions.assertTrue(e.getCause().getMessage().
                contains("Failed to send proxy request. No alive backends or compute nodes"));

        Backend backend = new Backend(1L, "192.168.1.1", 9050);
        backend.setBrpcPort(8050);

        List<Long> nodeList = new ArrayList<>();
        nodeList.add(1L);

        new Expectations() {
            {
                systemInfoService.getBackendIds(anyBoolean);
                result = nodeList;
                minTimes = 0;

                systemInfoService.getComputeNodeIds(anyBoolean);
                result = new ArrayList<>();
                minTimes = 0;

                systemInfoService.getBackendOrComputeNode(anyLong);
                result = backend;
                minTimes = 0;
            }
        };

        // A node is alive now, so the call gets past node selection and fails inside the RPC instead.
        e = Assertions.assertThrows(InvocationTargetException.class, () -> method.invoke(t, (Object[]) null));
        Assertions.assertTrue(e.getCause().getMessage().contains("failed to get file schema"),
                e.getCause().getMessage());
    }

    @Test
    public void testProperties() {
        // normal case.
        Assertions.assertDoesNotThrow(() -> {
            TableFunctionTable table = new TableFunctionTable(newProperties());
            Assertions.assertEquals("fake://some_bucket/some_path/*", Deencapsulation.getField(table, "path"));
            Assertions.assertEquals("ORC", Deencapsulation.getField(table, "format"));
            Assertions.assertEquals(Arrays.asList("col_path1", "col_path2", "col_path3"),
                    Deencapsulation.getField(table, "columnsFromPath"));
            Assertions.assertEquals(true, table.isStrictMode());
            Assertions.assertEquals(10, (int) Deencapsulation.getField(table, "autoDetectSampleFiles"));
            Assertions.assertEquals("\n", table.getCsvRowDelimiter());
            Assertions.assertEquals(",", table.getCsvColumnSeparator());
            Assertions.assertEquals('\\', table.getCsvEnclose());
            Assertions.assertEquals('\'', table.getCsvEscape());
            Assertions.assertEquals(2, table.getCsvSkipHeader());
            Assertions.assertEquals(true, table.getCsvTrimSpace());
        });

        // csv column separator / row delimiter
        Assertions.assertDoesNotThrow(() -> {
            Map<String, String> properties = newProperties();
            properties.put("format", "csv");
            properties.put("csv.column_separator", "\\x01");
            properties.put("csv.row_delimiter", "0x02");
            TableFunctionTable table = new TableFunctionTable(properties);
            Assertions.assertEquals("csv", Deencapsulation.getField(table, "format"));
            Assertions.assertEquals("\1", table.getCsvColumnSeparator());
            Assertions.assertEquals("\2", table.getCsvRowDelimiter());
        });

        // abnormal case.
        Assertions.assertThrows(DdlException.class, () -> {
            Map<String, String> properties = newProperties();
            properties.put("auto_detect_sample_files", "not_a_number");
            new TableFunctionTable(properties);
        });
        Assertions.assertThrows(SemanticException.class, () -> {
            Map<String, String> properties = newProperties();
            properties.put("list_files_only", "not_true_false");
            new TableFunctionTable(properties);
        });
    }

    @Test
    public void testNoFilesFound() throws DdlException {
        new MockUp<HdfsUtil>() {
            @Mock
            public static List<FileStatus> listFileMeta(String path, Map<String, String> properties, boolean skipDir)
                    throws StarRocksException {
                return Lists.newArrayList();
            }
        };

        Map<String, String> properties = new HashMap<>();
        properties.put("path", "hdfs://127.0.0.1:9000/file1,hdfs://127.0.0.1:9000/file2");
        properties.put("format", "parquet");

        ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                "No files were found matching the pattern(s) or path(s): " +
                        "'hdfs://127.0.0.1:9000/file1,hdfs://127.0.0.1:9000/file2'",
                () -> new TableFunctionTable(properties));
    }

    @Test
    public void testIllegalDelimiter() throws DdlException {
        {
            Map<String, String> properties = newProperties();
            properties.put("csv.row_delimiter", "0123456789012345678901234567890123456789012345678901234567890");
            ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                    "The valid bytes length for 'csv.row_delimiter' is [1, 50]",
                    () -> new TableFunctionTable(properties));
            properties.put("csv.row_delimiter", "");
            ExceptionChecker.expectThrowsWithMsg(SemanticException.class,
                    "Delimiter cannot be empty or null",
                    () -> new TableFunctionTable(properties));
        }

        {
            Map<String, String> properties = newProperties();
            properties.put("csv.column_separator", "0123456789012345678901234567890123456789" +
                    "012345678901234567890");
            ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                    "The valid bytes length for 'csv.column_separator' is [1, 50]",
                    () -> new TableFunctionTable(properties));

            properties.put("csv.column_separator", "");
            ExceptionChecker.expectThrowsWithMsg(SemanticException.class,
                    "Delimiter cannot be empty or null",
                    () -> new TableFunctionTable(properties));
        }
    }

    @Test
    public void testIllegalCSVTrimSpace() throws DdlException {
        new MockUp<HdfsUtil>() {
            @Mock
            public List<FileStatus> listFileMeta(String path, BrokerDesc brokerDesc, boolean skipDir) throws StarRocksException {
                return Lists.newArrayList();
            }
        };

        Map<String, String> properties = newProperties();
        properties.put("csv.trim_space", "FALSE");

        ExceptionChecker.expectThrowsNoException(() -> new TableFunctionTable(properties));

        properties.put("csv.trim_space", "FALS");

        ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                "illegal value of csv.trim_space: FALS, only true/false allowed",
                () -> new TableFunctionTable(properties));
    }

    @Test
    public void testFilesCredentialDesensitization() {
        String sql = "insert into files('path' = 's3://xxx/yyy', 'format' = 'parquet', 'aws.s3.access_key' = 'abc', " +
                "'aws.s3.secret_key' = 'def', 'aws.s3.region' = 'us-west-2') " +
                "select * from files('path' = 's3://xxx/zzz', 'format' = 'parquet', 'aws.s3.access_key' = 'ghi', " +
                "'aws.s3.secret_key' = 'jkl', 'aws.s3.region' = 'us-west-1')";
        StatementBase stmt = SqlParser.parseSingleStatement(sql, SqlModeHelper.MODE_DEFAULT);
        String desensitizationSql = AstToSQLBuilder.toSQL(stmt);
        Assertions.assertEquals("INSERT INTO FILES(\"aws.s3.access_key\" = \"***\", \"aws.s3.region\" = \"us-west-2\", " +
                "\"aws.s3.secret_key\" = \"***\", \"format\" = \"parquet\", \"path\" = \"s3://xxx/yyy\") SELECT *\n" +
                "FROM FILES(\"aws.s3.access_key\" = \"***\", \"aws.s3.region\" = \"us-west-1\", " +
                "\"aws.s3.secret_key\" = \"***\", \"format\" = \"parquet\", \"path\" = \"s3://xxx/zzz\")", desensitizationSql);
    }

    @Test
    public void testCSVDelimiterConverterForUnload() {
        Map<String, String> properties = new HashMap<>();
        properties.put("path", "file:///test_dir");
        properties.put("format", "csv");

        {
            // normal case: default
            Assertions.assertDoesNotThrow(() -> {
                TableFunctionTable table = new TableFunctionTable(new ArrayList<>(), properties, new SessionVariable());
                Assertions.assertEquals("\t", table.getCsvColumnSeparator());
                Assertions.assertEquals("\n", table.getCsvRowDelimiter());
            });
        }

        {
            // normal case: support hexadecimal representations of ASCII control character
            properties.put("csv.column_separator", "\\x01");
            properties.put("csv.row_delimiter", "0x02");
            Assertions.assertDoesNotThrow(() -> {
                TableFunctionTable table = new TableFunctionTable(new ArrayList<>(), properties, new SessionVariable());
                Assertions.assertEquals("\1", table.getCsvColumnSeparator());
                Assertions.assertEquals("\2", table.getCsvRowDelimiter());
            });
        }

        // abnormal case 1
        properties.put("csv.column_separator", "0123456789012345678901234567890123456789012345678901234567890");
        ExceptionChecker.expectThrowsWithMsg(SemanticException.class,
                "The valid bytes length for 'csv.column_separator' is [1, 50]",
                () -> new TableFunctionTable(new ArrayList<>(), properties, new SessionVariable()));

        // abnormal case 2
        properties.put("csv.column_separator", "0x11");
        properties.put("csv.row_delimiter", "0123456789012345678901234567890123456789012345678901234567890");
        ExceptionChecker.expectThrowsWithMsg(SemanticException.class,
                "The valid bytes length for 'csv.row_delimiter' is [1, 50]",
                () -> new TableFunctionTable(new ArrayList<>(), properties, new SessionVariable()));

        // abnormal case 3
        properties.put("csv.column_separator", "");
        ExceptionChecker.expectThrowsWithMsg(SemanticException.class,
                "Delimiter cannot be empty or null",
                () -> new TableFunctionTable(new ArrayList<>(), properties, new SessionVariable()));
    }

    @Test
    public void testParquetVersion() {
        Map<String, String> properties = new HashMap<>();
        properties.put("path", "file://path");
        properties.put("format", "parquet");

        // normal
        TableFunctionTable table = new TableFunctionTable(new ArrayList<>(), properties, new SessionVariable());
        Assertions.assertEquals("2.6", Deencapsulation.getField(table, "parquetVersion"));

        properties.put("parquet.version", "1.0");
        table = new TableFunctionTable(new ArrayList<>(), properties, new SessionVariable());
        Assertions.assertEquals("1.0", Deencapsulation.getField(table, "parquetVersion"));

        // abnormal
        properties.put("parquet.version", "2.0");
        ExceptionChecker.expectThrowsWithMsg(SemanticException.class,
                "Invalid parquet.version: '2.0'. Expected values should be 2.4, 2.6, 1.0",
                () -> new TableFunctionTable(new ArrayList<>(), properties, new SessionVariable()));
    }

    @Test
    public void testCSVIncludeHeaderForUnload() {
        Map<String, String> properties = new HashMap<>();
        properties.put("path", "file:///test_dir");
        properties.put("format", "csv");

        // default: csv.include_header is false
        {
            TableFunctionTable table = new TableFunctionTable(new ArrayList<>(), properties, new SessionVariable());
            Assertions.assertFalse((Boolean) Deencapsulation.getField(table, "csvIncludeHeader"));
            // verify toTTableFunctionTable also sets this field
            Assertions.assertFalse(table.toTTableFunctionTable().isCsv_include_header());
        }

        // csv.include_header = true
        {
            properties.put("csv.include_header", "true");
            TableFunctionTable table = new TableFunctionTable(new ArrayList<>(), properties, new SessionVariable());
            Assertions.assertTrue((Boolean) Deencapsulation.getField(table, "csvIncludeHeader"));
            Assertions.assertTrue(table.toTTableFunctionTable().isCsv_include_header());
        }

        // csv.include_header = false (explicit)
        {
            properties.put("csv.include_header", "false");
            TableFunctionTable table = new TableFunctionTable(new ArrayList<>(), properties, new SessionVariable());
            Assertions.assertFalse((Boolean) Deencapsulation.getField(table, "csvIncludeHeader"));
            Assertions.assertFalse(table.toTTableFunctionTable().isCsv_include_header());
        }

        // csv.include_header = TRUE (case insensitive)
        {
            properties.put("csv.include_header", "TRUE");
            TableFunctionTable table = new TableFunctionTable(new ArrayList<>(), properties, new SessionVariable());
            Assertions.assertTrue((Boolean) Deencapsulation.getField(table, "csvIncludeHeader"));
        }

        // csv.include_header = FALSE (case insensitive)
        {
            properties.put("csv.include_header", "FALSE");
            TableFunctionTable table = new TableFunctionTable(new ArrayList<>(), properties, new SessionVariable());
            Assertions.assertFalse((Boolean) Deencapsulation.getField(table, "csvIncludeHeader"));
        }

        // abnormal: invalid value
        {
            properties.put("csv.include_header", "invalid");
            ExceptionChecker.expectThrowsWithMsg(SemanticException.class,
                    "got invalid parameter \"csv.include_header\" = \"invalid\", expect a boolean value (true or false).",
                    () -> new TableFunctionTable(new ArrayList<>(), properties, new SessionVariable()));
        }
    }

    @Test
    public void testCSVEncloseEscapeForUnload() {
        Map<String, String> properties = new HashMap<>();
        properties.put("path", "file:///test_dir");
        properties.put("format", "csv");

        // default: neither specified, both are 0 (disabled)
        {
            TableFunctionTable table = new TableFunctionTable(new ArrayList<>(), properties, new SessionVariable());
            Assertions.assertEquals((byte) 0, (byte) Deencapsulation.getField(table, "csvEnclose"));
            Assertions.assertEquals((byte) 0, (byte) Deencapsulation.getField(table, "csvEscape"));
            // toTTableFunctionTable should not set these fields when disabled
            Assertions.assertFalse(table.toTTableFunctionTable().isSetCsv_enclose());
            Assertions.assertFalse(table.toTTableFunctionTable().isSetCsv_escape());
        }

        // enclose='"' and escape='"' (RFC 4180 style)
        {
            properties.put("csv.enclose", "\"");
            properties.put("csv.escape", "\"");
            TableFunctionTable table = new TableFunctionTable(new ArrayList<>(), properties, new SessionVariable());
            Assertions.assertEquals((byte) '"', (byte) Deencapsulation.getField(table, "csvEnclose"));
            Assertions.assertEquals((byte) '"', (byte) Deencapsulation.getField(table, "csvEscape"));
            Assertions.assertTrue(table.toTTableFunctionTable().isSetCsv_enclose());
            Assertions.assertEquals((byte) '"', table.toTTableFunctionTable().getCsv_enclose());
            Assertions.assertTrue(table.toTTableFunctionTable().isSetCsv_escape());
            Assertions.assertEquals((byte) '"', table.toTTableFunctionTable().getCsv_escape());
        }

        // enclose='"' and escape='\\' (backslash escape style)
        {
            properties.put("csv.enclose", "\"");
            properties.put("csv.escape", "\\");
            TableFunctionTable table = new TableFunctionTable(new ArrayList<>(), properties, new SessionVariable());
            Assertions.assertEquals((byte) '"', (byte) Deencapsulation.getField(table, "csvEnclose"));
            Assertions.assertEquals((byte) '\\', (byte) Deencapsulation.getField(table, "csvEscape"));
            Assertions.assertEquals((byte) '"', table.toTTableFunctionTable().getCsv_enclose());
            Assertions.assertEquals((byte) '\\', table.toTTableFunctionTable().getCsv_escape());
        }

        // only enclose specified (escape disabled)
        {
            properties.remove("csv.escape");
            properties.put("csv.enclose", "|");
            TableFunctionTable table = new TableFunctionTable(new ArrayList<>(), properties, new SessionVariable());
            Assertions.assertEquals((byte) '|', (byte) Deencapsulation.getField(table, "csvEnclose"));
            Assertions.assertEquals((byte) 0, (byte) Deencapsulation.getField(table, "csvEscape"));
            Assertions.assertTrue(table.toTTableFunctionTable().isSetCsv_enclose());
            Assertions.assertFalse(table.toTTableFunctionTable().isSetCsv_escape());
        }

        // abnormal: empty csv.enclose
        {
            properties.clear();
            properties.put("path", "file:///test_dir");
            properties.put("format", "csv");
            properties.put("csv.enclose", "");
            ExceptionChecker.expectThrowsWithMsg(SemanticException.class,
                    "csv.enclose must be a single-byte ASCII character",
                    () -> new TableFunctionTable(new ArrayList<>(), properties, new SessionVariable()));
        }

        // abnormal: empty csv.escape
        {
            properties.clear();
            properties.put("path", "file:///test_dir");
            properties.put("format", "csv");
            properties.put("csv.escape", "");
            ExceptionChecker.expectThrowsWithMsg(SemanticException.class,
                    "csv.escape must be a single-byte ASCII character",
                    () -> new TableFunctionTable(new ArrayList<>(), properties, new SessionVariable()));
        }

        // abnormal: multi-character csv.enclose (would previously silently take first byte)
        {
            properties.clear();
            properties.put("path", "file:///test_dir");
            properties.put("format", "csv");
            properties.put("csv.enclose", "ab");
            ExceptionChecker.expectThrowsWithMsg(SemanticException.class,
                    "csv.enclose must be a single-byte ASCII character",
                    () -> new TableFunctionTable(new ArrayList<>(), properties, new SessionVariable()));
        }

        // abnormal: multi-character csv.escape
        {
            properties.clear();
            properties.put("path", "file:///test_dir");
            properties.put("format", "csv");
            properties.put("csv.escape", "\\\\");
            ExceptionChecker.expectThrowsWithMsg(SemanticException.class,
                    "csv.escape must be a single-byte ASCII character",
                    () -> new TableFunctionTable(new ArrayList<>(), properties, new SessionVariable()));
        }

        // abnormal: multi-byte (non-ASCII) csv.enclose (Chinese char is 3 UTF-8 bytes)
        {
            properties.clear();
            properties.put("path", "file:///test_dir");
            properties.put("format", "csv");
            properties.put("csv.enclose", "中");
            ExceptionChecker.expectThrowsWithMsg(SemanticException.class,
                    "csv.enclose must be a single-byte ASCII character",
                    () -> new TableFunctionTable(new ArrayList<>(), properties, new SessionVariable()));
        }

        // abnormal: multi-byte (non-ASCII) csv.escape
        {
            properties.clear();
            properties.put("path", "file:///test_dir");
            properties.put("format", "csv");
            properties.put("csv.escape", "中");
            ExceptionChecker.expectThrowsWithMsg(SemanticException.class,
                    "csv.escape must be a single-byte ASCII character",
                    () -> new TableFunctionTable(new ArrayList<>(), properties, new SessionVariable()));
        }
    }

    @Test
    public void testAutoDetectTypes() throws NoSuchFieldException {
        Map<String, String> properties = new HashMap<>();
        properties.put(TableFunctionTable.PROPERTY_PATH, "fake://test/path");
        properties.put(TableFunctionTable.PROPERTY_FORMAT, "csv");

        Field field = TableFunctionTable.class.getDeclaredField("autoDetectTypes");
        field.setAccessible(true);

        {
            // Case 1: default
            Assertions.assertDoesNotThrow(() -> {
                TableFunctionTable table = new TableFunctionTable(properties);
                Assertions.assertTrue((Boolean) field.get(table));
            });
        }

        {
            // Case 2: auto_detect_types = false
            properties.put(TableFunctionTable.PROPERTY_AUTO_DETECT_TYPES, "false");
            Assertions.assertDoesNotThrow(() -> {
                TableFunctionTable table = new TableFunctionTable(properties);
                Assertions.assertFalse((Boolean) field.get(table));
            });
        }

        {
            // Case 3: auto_detect_types = true
            properties.put(TableFunctionTable.PROPERTY_AUTO_DETECT_TYPES, "true");
            Assertions.assertDoesNotThrow(() -> {
                TableFunctionTable table = new TableFunctionTable(properties);
                Assertions.assertTrue((Boolean) field.get(table));
            });
        }

        {
            // abnormal
            properties.put(TableFunctionTable.PROPERTY_AUTO_DETECT_TYPES, "notaboolean");
            ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                    "Illegal value of auto_detect_types: notaboolean, only true/false allowed",
                    () -> new TableFunctionTable(properties)
            );
        }
    }
<<<<<<< HEAD
=======

    @Test
    public void testRequireExplicitCredentials() {
        boolean saved = Config.files_require_explicit_credentials;
        Config.files_require_explicit_credentials = true;
        try {
            // query / load: rejected before any listing when no credential is supplied
            Map<String, String> noCredentials = newProperties();
            noCredentials.put("path", "s3://bucket/dir/*");
            ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                    "files_require_explicit_credentials", () -> new TableFunctionTable(noCredentials));

            Map<String, String> instanceProfile = newProperties();
            instanceProfile.put("path", "s3://bucket/dir/*");
            instanceProfile.put("aws.s3.use_instance_profile", "true");
            ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                    "instance profile", () -> new TableFunctionTable(instanceProfile));

            // unload
            Map<String, String> unload = new HashMap<>();
            unload.put("path", "s3://bucket/dir/");
            unload.put("format", "parquet");
            unload.put("aws.s3.use_instance_profile", "true");
            unload.put("aws.s3.iam_role_arn", "arn:aws:iam::123456789012:role/r");
            ExceptionChecker.expectThrowsWithMsg(SemanticException.class, "instance profile",
                    () -> new TableFunctionTable(new ArrayList<>(), unload, new SessionVariable()));

            unload.remove("aws.s3.use_instance_profile");
            unload.put("aws.s3.access_key", "ak");
            unload.put("aws.s3.secret_key", "sk");
            ExceptionChecker.expectThrowsWithMsg(SemanticException.class, "iam_role_arn",
                    () -> new TableFunctionTable(new ArrayList<>(), unload, new SessionVariable()));

            unload.remove("aws.s3.iam_role_arn");
            ExceptionChecker.expectThrowsNoException(
                    () -> new TableFunctionTable(new ArrayList<>(), unload, new SessionVariable()));
        } finally {
            Config.files_require_explicit_credentials = saved;
        }
    }

    private static Map<String, String> newUnloadProperties() {
        Map<String, String> properties = new HashMap<>();
        properties.put("path", "hdfs://127.0.0.1:9000/unload");
        properties.put("format", "csv");
        return properties;
    }

    @Test
    public void testFileNamePrefixForUnload() {
        // default: the file names start with the query id
        {
            TableFunctionTable table = new TableFunctionTable(new ArrayList<>(), newUnloadProperties(),
                    new SessionVariable());
            Assertions.assertNull(table.getFileNamePrefix());
            Assertions.assertFalse(table.toTTableFunctionTable().isSetFile_name_prefix());
            Assertions.assertFalse((Boolean) Deencapsulation.getField(table, "allowOverwrite"));
            Assertions.assertFalse(table.toTTableFunctionTable().isSetAllow_overwrite());
        }

        // a prefix of every allowed character class is passed to BE as is
        {
            Map<String, String> properties = newUnloadProperties();
            properties.put("file_name_prefix", "Orders-2026.10_13_");
            TableFunctionTable table = new TableFunctionTable(new ArrayList<>(), properties, new SessionVariable());
            Assertions.assertEquals("Orders-2026.10_13_", table.getFileNamePrefix());
            Assertions.assertEquals("Orders-2026.10_13_", table.toTTableFunctionTable().getFile_name_prefix());
            // path stays the directory the files go to
            Assertions.assertEquals("hdfs://127.0.0.1:9000/unload/", table.toTTableFunctionTable().getPath());
            Assertions.assertFalse((Boolean) Deencapsulation.getField(table, "allowOverwrite"));
        }

        // abnormal: empty, a directory, glob or URI characters, spaces, non-ASCII
        for (String prefix : Arrays.asList("", "dir/orders_", "/orders_", "orders*", "orders?", "orders[0]",
                "orders{a}", "orders\\", "orders%20", "orders 1", "订单_")) {
            Map<String, String> properties = newUnloadProperties();
            properties.put("file_name_prefix", prefix);
            ExceptionChecker.expectThrowsWithMsg(SemanticException.class,
                    "got invalid parameter \"file_name_prefix\" = \"" + prefix + "\"",
                    () -> new TableFunctionTable(new ArrayList<>(), properties, new SessionVariable()));
        }
    }

    @Test
    public void testAllowOverwriteForUnload() {
        // allow_overwrite = true together with a prefix
        {
            Map<String, String> properties = newUnloadProperties();
            properties.put("file_name_prefix", "orders_");
            properties.put("allow_overwrite", "TRUE");
            TableFunctionTable table = new TableFunctionTable(new ArrayList<>(), properties, new SessionVariable());
            Assertions.assertTrue((Boolean) Deencapsulation.getField(table, "allowOverwrite"));
            // the BE opens the files so that they replace existing ones, which HDFS and local disks refuse otherwise
            Assertions.assertTrue(table.toTTableFunctionTable().isAllow_overwrite());
        }

        // allow_overwrite = false is the default, so it is accepted without a prefix
        {
            Map<String, String> properties = newUnloadProperties();
            properties.put("allow_overwrite", "false");
            TableFunctionTable table = new TableFunctionTable(new ArrayList<>(), properties, new SessionVariable());
            Assertions.assertFalse((Boolean) Deencapsulation.getField(table, "allowOverwrite"));
            Assertions.assertFalse(table.toTTableFunctionTable().isSetAllow_overwrite());
        }

        // abnormal: allow_overwrite = true without a prefix, file names carry the query id and never collide
        {
            Map<String, String> properties = newUnloadProperties();
            properties.put("allow_overwrite", "true");
            ExceptionChecker.expectThrowsWithMsg(SemanticException.class,
                    "\"allow_overwrite\" can only be used with \"file_name_prefix\"",
                    () -> new TableFunctionTable(new ArrayList<>(), properties, new SessionVariable()));
        }

        // abnormal: not a boolean
        {
            Map<String, String> properties = newUnloadProperties();
            properties.put("file_name_prefix", "orders_");
            properties.put("allow_overwrite", "yes");
            ExceptionChecker.expectThrowsWithMsg(SemanticException.class,
                    "got invalid parameter \"allow_overwrite\" = \"yes\", expect a boolean value (true or false).",
                    () -> new TableFunctionTable(new ArrayList<>(), properties, new SessionVariable()));
        }
    }

    @Test
    public void testFileNamePrefixRejectsGlobCharactersInPath() {
        // The check for files already named with the prefix matches "path" as a glob, while the BE writes to it as it
        // is: "reports[12]" would be checked as "reports1" and "reports2", and the files under "reports[12]" missed.
        for (String path : Arrays.asList("hdfs://127.0.0.1:9000/reports[12]/", "hdfs://127.0.0.1:9000/a]/",
                "hdfs://127.0.0.1:9000/a*/", "hdfs://127.0.0.1:9000/a?/", "hdfs://127.0.0.1:9000/{a,b}/",
                "hdfs://127.0.0.1:9000/a}/", "hdfs://127.0.0.1:9000/a\\b/")) {
            Map<String, String> properties = newUnloadProperties();
            properties.put("path", path);
            properties.put("file_name_prefix", "orders_");
            ExceptionChecker.expectThrowsWithMsg(SemanticException.class,
                    "got invalid parameter \"path\" = \"" + path + "\" for \"file_name_prefix\"",
                    () -> new TableFunctionTable(new ArrayList<>(), properties, new SessionVariable()));
        }

        // the brackets of an IPv6 host are not part of the directories
        Map<String, String> ipv6 = newUnloadProperties();
        ipv6.put("path", "hdfs://[::1]:9000/unload/");
        ipv6.put("file_name_prefix", "orders_");
        Assertions.assertEquals("orders_",
                new TableFunctionTable(new ArrayList<>(), ipv6, new SessionVariable()).getFileNamePrefix());

        // without a prefix nothing is listed, so such a path is accepted as before
        Map<String, String> noPrefix = newUnloadProperties();
        noPrefix.put("path", "hdfs://127.0.0.1:9000/reports[12]/");
        Assertions.assertEquals("hdfs://127.0.0.1:9000/reports[12]/",
                new TableFunctionTable(new ArrayList<>(), noPrefix, new SessionVariable()).getPath());
    }

    @Test
    public void testFileNamePrefixRejectsConsecutiveSlashesInPath() {
        // The listing that checks for files already named with the prefix drops an empty directory, while the BE keeps
        // it in an S3 or Azure Blob Storage object key: "reports//daily/" would be checked as "reports/daily/".
        for (String path : Arrays.asList("hdfs://127.0.0.1:9000/reports//daily/", "hdfs://127.0.0.1:9000//reports/",
                "hdfs://127.0.0.1:9000/reports//")) {
            Map<String, String> properties = newUnloadProperties();
            properties.put("path", path);
            properties.put("file_name_prefix", "orders_");
            ExceptionChecker.expectThrowsWithMsg(SemanticException.class,
                    "got invalid parameter \"path\" = \"" + path + "\" for \"file_name_prefix\", " +
                            "expect directories without consecutive '/'",
                    () -> new TableFunctionTable(new ArrayList<>(), properties, new SessionVariable()));
        }

        // the "//" that follows the scheme is no directory, also when the authority is empty
        Map<String, String> emptyAuthority = newUnloadProperties();
        emptyAuthority.put("path", "hdfs:///unload/");
        emptyAuthority.put("file_name_prefix", "orders_");
        Assertions.assertEquals("orders_",
                new TableFunctionTable(new ArrayList<>(), emptyAuthority, new SessionVariable()).getFileNamePrefix());

        // without a prefix nothing is listed, so such a path is accepted as before
        Map<String, String> noPrefix = newUnloadProperties();
        noPrefix.put("path", "hdfs://127.0.0.1:9000/reports//daily/");
        Assertions.assertEquals("hdfs://127.0.0.1:9000/reports//daily/",
                new TableFunctionTable(new ArrayList<>(), noPrefix, new SessionVariable()).getPath());
    }

    @Test
    public void testFileNamePrefixRejectsSlashInPartitionColumns() {
        // The BE writes a partition column as "<name>=<value>/", so a '/' in its name adds a directory level that the
        // check for files already named with the prefix does not look into.
        List<Column> columns = Arrays.asList(new Column("id", IntegerType.INT),
                new Column("sales/day", VarcharType.VARCHAR));
        Map<String, String> properties = newUnloadProperties();
        properties.put("file_name_prefix", "orders_");
        properties.put("partition_by", "sales/day");
        ExceptionChecker.expectThrowsWithMsg(SemanticException.class,
                "partition column(s) [sales/day] contain '/', which \"file_name_prefix\" does not support",
                () -> new TableFunctionTable(columns, properties, new SessionVariable()));

        // without a prefix such a column partitions the files as before
        Map<String, String> noPrefix = newUnloadProperties();
        noPrefix.put("partition_by", "sales/day");
        Assertions.assertEquals(List.of("sales/day"),
                new TableFunctionTable(columns, noPrefix, new SessionVariable()).getPartitionColumnNames());
    }

    private static TableFunctionTable newPrefixUnload(String path, String prefix) {
        Map<String, String> properties = newUnloadProperties();
        properties.put("path", path);
        properties.put("file_name_prefix", prefix);
        return new TableFunctionTable(new ArrayList<>(), properties, new SessionVariable());
    }

    @Test
    public void testClaimFileNamePrefixChecksExistingFiles() throws StarRocksException {
        List<String> listedPatterns = new ArrayList<>();
        List<Boolean> listedSkipDir = new ArrayList<>();
        List<FileStatus> existingFiles = new ArrayList<>();
        List<StarRocksException> listErrors = new ArrayList<>();
        List<RuntimeException> listCrashes = new ArrayList<>();
        new MockUp<HdfsUtil>() {
            @Mock
            public List<FileStatus> listFileMeta(String path, Map<String, String> properties, boolean skipDir)
                    throws StarRocksException {
                listedPatterns.add(path);
                listedSkipDir.add(skipDir);
                if (!listErrors.isEmpty()) {
                    throw listErrors.get(0);
                }
                if (!listCrashes.isEmpty()) {
                    throw listCrashes.get(0);
                }
                return existingFiles;
            }
        };

        TableFunctionTable table = newPrefixUnload("hdfs://127.0.0.1:9000/unload", "orders_");

        // nothing is named with the prefix yet
        Assertions.assertTrue(table.claimFileNamePrefix());
        table.releaseFileNamePrefix();
        Assertions.assertEquals(List.of("hdfs://127.0.0.1:9000/unload/orders_*"), listedPatterns);
        // only files count: a directory such as "orders_archive/" cannot collide with the file names
        Assertions.assertEquals(List.of(true), listedSkipDir);

        // an earlier unload left a file with the prefix
        existingFiles.add(new FileStatus(10, false, 1, 1024, 0,
                new Path("hdfs://127.0.0.1:9000/unload/orders_0.csv")));
        ExceptionChecker.expectThrowsWithMsg(StarRocksException.class,
                "file_name_prefix \"orders_\" is already used under \"hdfs://127.0.0.1:9000/unload/\", for example " +
                        "by \"hdfs://127.0.0.1:9000/unload/orders_0.csv\". Remove those files, use another prefix " +
                        "or path, or set \"allow_overwrite\" = \"true\" to overwrite them.",
                table::claimFileNamePrefix);

        // the listing fails, e.g. no list permission on the bucket
        listErrors.add(new StarRocksException("Access Denied"));
        ExceptionChecker.expectThrowsWithMsg(StarRocksException.class,
                "failed to check whether files named with file_name_prefix \"orders_\" already exist under " +
                        "\"hdfs://127.0.0.1:9000/unload/\": Access Denied. Set \"allow_overwrite\" = \"true\" to " +
                        "skip the check and overwrite such files.",
                table::claimFileNamePrefix);
        listErrors.clear();

        // the file system client fails with an unchecked exception
        listCrashes.add(new IllegalStateException("connection pool shut down"));
        ExceptionChecker.expectThrowsWithMsg(IllegalStateException.class, "connection pool shut down",
                table::claimFileNamePrefix);
        listCrashes.clear();

        // a failed check leaves nothing claimed
        existingFiles.clear();
        Assertions.assertTrue(table.claimFileNamePrefix());
        table.releaseFileNamePrefix();

        // allow_overwrite skips the listing
        listedPatterns.clear();
        Map<String, String> properties = newUnloadProperties();
        properties.put("file_name_prefix", "orders_");
        properties.put("allow_overwrite", "true");
        TableFunctionTable overwriting = new TableFunctionTable(new ArrayList<>(), properties, new SessionVariable());
        Assertions.assertTrue(overwriting.claimFileNamePrefix());
        overwriting.releaseFileNamePrefix();
        Assertions.assertTrue(listedPatterns.isEmpty());

        // without a prefix, the file names start with the query id: nothing is claimed or listed
        Assertions.assertFalse(new TableFunctionTable(new ArrayList<>(), newUnloadProperties(), new SessionVariable())
                .claimFileNamePrefix());
        Assertions.assertTrue(listedPatterns.isEmpty());

        // with partition_by, the files are one directory level down per partition column
        Map<String, String> partitioned = newUnloadProperties();
        partitioned.put("file_name_prefix", "orders_");
        partitioned.put("partition_by", "dt,region");
        List<Column> columns = Arrays.asList(new Column("id", IntegerType.INT),
                new Column("dt", VarcharType.VARCHAR), new Column("region", VarcharType.VARCHAR));
        TableFunctionTable partitionedTable = new TableFunctionTable(columns, partitioned, new SessionVariable());
        Assertions.assertTrue(partitionedTable.claimFileNamePrefix());
        partitionedTable.releaseFileNamePrefix();
        Assertions.assertEquals(List.of("hdfs://127.0.0.1:9000/unload/*/*/orders_*"), listedPatterns);
    }

    @Test
    public void testClaimFileNamePrefixDoesNotListFilePaths() throws StarRocksException {
        // An unload needs a file:// directory mounted only on the BE and CN nodes, so a listing on the FE would look at
        // another directory: whatever it finds there, nothing is listed. The claim still keeps other unloads away.
        List<String> listedPatterns = new ArrayList<>();
        new MockUp<HdfsUtil>() {
            @Mock
            public List<FileStatus> listFileMeta(String path, Map<String, String> properties, boolean skipDir) {
                listedPatterns.add(path);
                return List.of(new FileStatus(10, false, 1, 1024, 0, new Path("file:///mnt/nfs/unload/orders_7.csv")));
            }
        };

        TableFunctionTable table = newPrefixUnload("file:///mnt/nfs/unload", "orders_");
        Assertions.assertTrue(table.claimFileNamePrefix());
        try {
            Assertions.assertTrue(listedPatterns.isEmpty());
            ExceptionChecker.expectThrowsWithMsg(StarRocksException.class,
                    "another unload is writing under \"file:///mnt/nfs/unload/\" with file_name_prefix \"orders_\"",
                    newPrefixUnload("file:///mnt/nfs/unload", "orders_")::claimFileNamePrefix);
        } finally {
            table.releaseFileNamePrefix();
        }

        // the scheme is case-insensitive
        TableFunctionTable upperCase = newPrefixUnload("FILE:///mnt/nfs/unload", "orders_");
        Assertions.assertTrue(upperCase.claimFileNamePrefix());
        upperCase.releaseFileNamePrefix();
        Assertions.assertTrue(listedPatterns.isEmpty());
    }

    @Test
    public void testClaimFileNamePrefixRejectsOverlappingRunningUnloads() throws StarRocksException {
        new MockUp<HdfsUtil>() {
            @Mock
            public List<FileStatus> listFileMeta(String path, Map<String, String> properties, boolean skipDir) {
                return new ArrayList<>();
            }
        };

        TableFunctionTable running = newPrefixUnload("hdfs://127.0.0.1:9000/unload/", "orders_");
        Assertions.assertTrue(running.claimFileNamePrefix());
        List<TableFunctionTable> claimed = new ArrayList<>();
        try {
            // the same prefix, or one that starts with or is the start of it, could produce the same names
            for (String prefix : Arrays.asList("orders_", "orders_1", "orders")) {
                ExceptionChecker.expectThrowsWithMsg(StarRocksException.class,
                        "another unload is writing under \"hdfs://127.0.0.1:9000/unload/\" with file_name_prefix " +
                                "\"orders_\", which overlaps \"" + prefix + "\" of this one. Wait for it to finish, " +
                                "or use another prefix or path.",
                        newPrefixUnload("hdfs://127.0.0.1:9000/unload", prefix)::claimFileNamePrefix);
            }

            // another prefix on the same path, or the same prefix on another path, does not overlap
            for (TableFunctionTable other : Arrays.asList(
                    newPrefixUnload("hdfs://127.0.0.1:9000/unload/", "returns_"),
                    newPrefixUnload("hdfs://127.0.0.1:9000/unload/eu/", "orders_"))) {
                Assertions.assertTrue(other.claimFileNamePrefix());
                claimed.add(other);
            }

            // once the running unload finishes, the prefix is free again
            running.releaseFileNamePrefix();
            TableFunctionTable next = newPrefixUnload("hdfs://127.0.0.1:9000/unload/", "orders_");
            Assertions.assertTrue(next.claimFileNamePrefix());
            claimed.add(next);
        } finally {
            running.releaseFileNamePrefix();
            claimed.forEach(TableFunctionTable::releaseFileNamePrefix);
        }
    }
>>>>>>> 827910fe4b3... [Enhancement][RB-2200] Add file_name_prefix and allow_overwrite to INSERT INTO FILES (#66059)
}
