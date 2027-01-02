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


package com.starrocks.load;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.alter.AlterJobV2;
import com.starrocks.alter.LakeTableSchemaChangeJob;
import com.starrocks.alter.SchemaChangeHandler;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.ColumnId;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.Index;
import com.starrocks.catalog.MaterializedIndexMeta;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.RandomDistributionInfo;
import com.starrocks.catalog.SinglePartitionInfo;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.VirtualColumnRegistry;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.ExceptionChecker;
import com.starrocks.common.StarRocksException;
import com.starrocks.persist.ColumnIdExpr;
import com.starrocks.planner.DescriptorTable;
import com.starrocks.planner.SlotDescriptor;
import com.starrocks.planner.TupleDescriptor;
import com.starrocks.qe.SqlModeHelper;
import com.starrocks.sql.ast.AggregateType;
import com.starrocks.sql.ast.ColumnDef;
import com.starrocks.sql.ast.ImportColumnDesc;
import com.starrocks.sql.ast.ImportColumnsStmt;
import com.starrocks.sql.ast.ImportMetadataStmt;
import com.starrocks.sql.ast.IndexDef;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.ast.expression.ArithmeticExpr;
import com.starrocks.sql.ast.expression.ArrayExpr;
import com.starrocks.sql.ast.expression.CastExpr;
import com.starrocks.sql.ast.expression.CompoundPredicate;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprToSql;
import com.starrocks.sql.ast.expression.FloatLiteral;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.thrift.PlanNodesConstants;
import com.starrocks.thrift.TBrokerScanRangeParams;
import com.starrocks.thrift.TFileFormatType;
import com.starrocks.thrift.TOpType;
import com.starrocks.thrift.TRoutineLoadMetaColumn;
import com.starrocks.thrift.TStorageType;
import com.starrocks.thrift.TStreamSourceMetaKind;
import com.starrocks.type.ArrayType;
import com.starrocks.type.BitmapType;
import com.starrocks.type.DateType;
import com.starrocks.type.FloatType;
import com.starrocks.type.HLLType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.JsonType;
import com.starrocks.type.MapType;
import com.starrocks.type.PercentileType;
import com.starrocks.type.StringType;
import com.starrocks.type.StructField;
import com.starrocks.type.StructType;
import com.starrocks.type.VarcharType;
import mockit.Expectations;
import mockit.Mocked;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

public class LoadTest {

    @Mocked
    private OlapTable table;

    private DescriptorTable descTable;
    private TupleDescriptor srcTupleDesc;

    private List<Column> columns;
    private List<ImportColumnDesc> columnExprs;
    private List<String> columnsFromPath;

    private Map<String, Expr> exprsByName;
    private Map<String, SlotDescriptor> slotDescByName;
    private TBrokerScanRangeParams params;

    @BeforeEach
    public void setUp() {
        columns = Lists.newArrayList();
        table = new OlapTable(1, "test", columns, KeysType.DUP_KEYS,
                new SinglePartitionInfo(), new RandomDistributionInfo(3));

        descTable = new DescriptorTable();
        srcTupleDesc = descTable.createTupleDescriptor();
        srcTupleDesc.setTable(table);

        columnExprs = Lists.newArrayList();
        columnsFromPath = Lists.newArrayList();

        exprsByName = Maps.newHashMap();
        slotDescByName = Maps.newHashMap();
        params = new TBrokerScanRangeParams();
    }

    @Test
    public void testInitColumnsPathColumns() throws StarRocksException {
        // columns
        String c0Name = "c0";
        columns.add(new Column(c0Name, IntegerType.INT, true, null, true, null, ""));
        columnExprs.add(new ImportColumnDesc(c0Name, null));

        String c1Name = "c1";
        columns.add(new Column(c1Name, IntegerType.INT, true, null, true, null, ""));
        columnExprs.add(new ImportColumnDesc(c1Name, null));

        // column mappings
        // c1 = year(c1)
        List<Expr> params1 = Lists.newArrayList();
        params1.add(new SlotRef(null, c1Name));
        Expr mapping1 = new FunctionCallExpr(FunctionSet.YEAR, params1);
        CompoundPredicate compoundPredicate = new CompoundPredicate(CompoundPredicate.Operator.OR,
                mapping1, new SlotRef(null, c0Name));
        columnExprs.add(new ImportColumnDesc(c1Name, compoundPredicate));

        // c1 is from path
        // path/c1=2021-03-01/file
        columnsFromPath.add(c1Name);

        new Expectations() {
            {
                table.getBaseSchema();
                result = columns;
                table.getColumn(c0Name);
                result = columns.get(0);
                table.getColumn(c1Name);
                result = columns.get(1);
            }
        };

        Load.initColumns(table, columnExprs, null, exprsByName, new DescriptorTable(), srcTupleDesc,
                slotDescByName, params, true, true, columnsFromPath, false);

        // check
        System.out.println(slotDescByName);
        Assertions.assertEquals(2, slotDescByName.size());
        SlotDescriptor c1SlotDesc = slotDescByName.get(c1Name);
        Assertions.assertTrue(c1SlotDesc.getColumn().getType().equals(VarcharType.VARCHAR));
    }

    // A routine-load INCLUDE METADATA clause appends each alias as a hidden source column, fixed to the
    // metadata kind's type (VARCHAR/INT/BIGINT/MAP) and emitted into the scan params as a
    // TRoutineLoadMetaColumn (slot id + kind) for the BE scanner to fill.
    @Test
    public void testInitColumnsWithSourceMetadata() throws StarRocksException {
        columns.add(new Column("id", IntegerType.INT, true, null, true, null, ""));
        columnExprs.add(new ImportColumnDesc("id", null));
        columns.add(new Column("payload", VarcharType.VARCHAR, true, null, true, null, ""));
        columnExprs.add(new ImportColumnDesc("payload", null));

        new Expectations() {
            {
                table.getBaseSchema();
                result = columns;
                table.getColumn("id");
                result = columns.get(0);
                table.getColumn("payload");
                result = columns.get(1);
                // Metadata aliases are not table columns; return null explicitly (a mocked getColumn
                // otherwise cascades to a non-null stub and trips the alias/table-column collision check).
                table.getColumn("mt_topic");
                result = null;
                table.getColumn("mt_part");
                result = null;
                table.getColumn("mt_off");
                result = null;
                table.getColumn("mt_hdr");
                result = null;
            }
        };

        // INCLUDE METADATA(TOPIC AS mt_topic, PARTITION AS mt_part, OFFSET AS mt_off, HEADERS AS mt_hdr)
        List<ImportMetadataStmt.Item> items = Lists.newArrayList(
                new ImportMetadataStmt.Item("TOPIC", "mt_topic", NodePosition.ZERO),
                new ImportMetadataStmt.Item("PARTITION", "mt_part", NodePosition.ZERO),
                new ImportMetadataStmt.Item("OFFSET", "mt_off", NodePosition.ZERO),
                new ImportMetadataStmt.Item("HEADERS", "mt_hdr", NodePosition.ZERO));

        Load.initColumns(table, columnExprs, null, exprsByName, new DescriptorTable(), srcTupleDesc,
                slotDescByName, params, true, true, columnsFromPath, true, false, "KAFKA",
                new ImportMetadataStmt(items));

        // Hidden metadata slots are typed from the kind, before expression analysis.
        Assertions.assertEquals(VarcharType.VARCHAR, slotDescByName.get("mt_topic").getColumn().getType());
        Assertions.assertEquals(IntegerType.INT, slotDescByName.get("mt_part").getColumn().getType());
        Assertions.assertEquals(IntegerType.BIGINT, slotDescByName.get("mt_off").getColumn().getType());
        Assertions.assertTrue(slotDescByName.get("mt_hdr").getColumn().getType().isMapType());

        // One TRoutineLoadMetaColumn per alias, each with a slot id and its kind.
        List<TRoutineLoadMetaColumn> metaCols = params.getStream_source_meta_columns();
        Assertions.assertEquals(4, metaCols.size());
        List<TStreamSourceMetaKind> kinds = Lists.newArrayList();
        for (TRoutineLoadMetaColumn metaCol : metaCols) {
            Assertions.assertTrue(metaCol.isSetSlot_id());
            kinds.add(metaCol.getKind());
        }
        Assertions.assertTrue(kinds.contains(TStreamSourceMetaKind.TOPIC));
        Assertions.assertTrue(kinds.contains(TStreamSourceMetaKind.PARTITION));
        Assertions.assertTrue(kinds.contains(TStreamSourceMetaKind.OFFSET));
        Assertions.assertTrue(kinds.contains(TStreamSourceMetaKind.HEADERS));
    }

    // A metadata alias equal to a destination-table column is rejected in initColumns, where the table
    // (unavailable at CREATE-time validation) is present.
    @Test
    public void testInitColumnsMetadataAliasCollidesWithTableColumn() {
        columns.add(new Column("id", IntegerType.INT, true, null, true, null, ""));
        columnExprs.add(new ImportColumnDesc("id", null));

        new Expectations() {
            {
                table.getColumn("id");
                result = columns.get(0);
                table.getName();
                result = "test";
                minTimes = 0;
            }
        };

        List<ImportMetadataStmt.Item> items = Lists.newArrayList(
                new ImportMetadataStmt.Item("TOPIC", "id", NodePosition.ZERO));

        Assertions.assertThrows(DdlException.class,
                () -> Load.initColumns(table, columnExprs, null, exprsByName, new DescriptorTable(), srcTupleDesc,
                        slotDescByName, params, true, true, columnsFromPath, true, false, "KAFKA",
                        new ImportMetadataStmt(items)));
    }

    @Test
    public void testInitColumnsColumnInSchemaAndExprArgs() throws StarRocksException {
        table = new OlapTable(1, "test", columns, KeysType.AGG_KEYS,
                new SinglePartitionInfo(), new RandomDistributionInfo(3));

        // columns
        String c0Name = "c0";
        columns.add(new Column(c0Name, IntegerType.INT, true, null, true, null, ""));
        columnExprs.add(new ImportColumnDesc(c0Name, null));

        String c1Name = "c1";
        columns.add(new Column(c1Name, IntegerType.INT, true, null, true, null, ""));
        columnExprs.add(new ImportColumnDesc(c1Name, null));

        String c2Name = "c2";
        columns.add(new Column(c2Name, BitmapType.BITMAP, false, AggregateType.BITMAP_UNION, true, null, ""));
        columnExprs.add(new ImportColumnDesc(c2Name, null));

        String c3Name = "c3";
        columns.add(new Column(c3Name, VarcharType.VARCHAR, false, AggregateType.REPLACE, true, null, ""));
        columnExprs.add(new ImportColumnDesc(c3Name, null));
        String c31Name = "c31";
        columns.add(new Column(c31Name, IntegerType.INT, true, AggregateType.SUM, true, null, ""));

        // column mappings
        // c1 = year(c1)
        List<Expr> params1 = Lists.newArrayList();
        params1.add(new SlotRef(null, c1Name));
        Expr mapping1 = new FunctionCallExpr(FunctionSet.YEAR, params1);
        columnExprs.add(new ImportColumnDesc(c1Name, mapping1));

        // c2 = to_bitmap(c2)
        List<Expr> params2 = Lists.newArrayList();
        params2.add(new SlotRef(null, c2Name));
        Expr mapping2 = new FunctionCallExpr(FunctionSet.TO_BITMAP, params2);
        columnExprs.add(new ImportColumnDesc(c2Name, mapping2));

        // c31 = c3 + 1
        Expr mapping3 = new ArithmeticExpr(ArithmeticExpr.Operator.ADD, new SlotRef(null, c3Name),
                new IntLiteral(1, IntegerType.INT));
        columnExprs.add(new ImportColumnDesc(c31Name, mapping3));

        new Expectations() {
            {
                table.getBaseSchema();
                result = columns;
                table.getColumn(c0Name);
                result = columns.get(0);
                table.getColumn(c1Name);
                result = columns.get(1);
                table.getColumn(c2Name);
                result = columns.get(2);
                table.getColumn(c3Name);
                result = columns.get(3);
                table.getColumn(c31Name);
                result = columns.get(4);
            }
        };

        Load.initColumns(table, columnExprs, null, exprsByName, new DescriptorTable(), srcTupleDesc,
                slotDescByName, params, true, true, columnsFromPath, false);

        // check
        System.out.println(slotDescByName);
        Assertions.assertEquals(4, slotDescByName.size());
        SlotDescriptor c1SlotDesc = slotDescByName.get(c1Name);
        Assertions.assertTrue(c1SlotDesc.getColumn().getType().equals(VarcharType.VARCHAR));
        SlotDescriptor c2SlotDesc = slotDescByName.get(c2Name);
        Assertions.assertTrue(c2SlotDesc.getColumn().getType().equals(VarcharType.VARCHAR));
        SlotDescriptor c3SlotDesc = slotDescByName.get(c3Name);
        Assertions.assertTrue(c3SlotDesc.getColumn().getType().equals(VarcharType.VARCHAR));
    }

    /**
     * Column name in schema is C1, in source file is c1
     * set (C1 = year(c1))
     */
    @Test
    public void testSourceColumnCaseSensitive() throws StarRocksException {
        // columns
        String c0Name = "c0";
        columns.add(new Column(c0Name, IntegerType.INT, true, null, true, null, ""));
        columnExprs.add(new ImportColumnDesc(c0Name, null));

        String c1Name = "C1";
        columns.add(new Column(c1Name, IntegerType.INT, true, null, true, null, ""));
        // column name in source file is c1
        String c1NameInSource = "c1";
        columnExprs.add(new ImportColumnDesc(c1NameInSource, null));

        // column mappings
        // C1 = year(c1)
        List<Expr> params1 = Lists.newArrayList();
        params1.add(new SlotRef(null, c1NameInSource));
        Expr mapping1 = new FunctionCallExpr(FunctionSet.YEAR, params1);
        columnExprs.add(new ImportColumnDesc(c1Name, mapping1));

        new Expectations() {
            {
                table.getBaseSchema();
                result = columns;
                table.getColumn(c0Name);
                result = columns.get(0);
                table.getColumn(c1Name);
                result = columns.get(1);
            }
        };

        Load.initColumns(table, columnExprs, null, exprsByName, new DescriptorTable(), srcTupleDesc,
                slotDescByName, params, true, true, columnsFromPath, false);

        // check
        System.out.println(slotDescByName);
        Assertions.assertEquals(2, slotDescByName.size());
        Assertions.assertFalse(slotDescByName.containsKey(c1Name));
        Assertions.assertTrue(slotDescByName.containsKey(c1NameInSource));
    }

    /**
     * set (c1 = year())
     */
    @Test
    public void testMappingExprInvalid() {
        // columns
        String c0Name = "c0";
        columns.add(new Column(c0Name, IntegerType.INT, true, null, true, null, ""));
        columnExprs.add(new ImportColumnDesc(c0Name, null));

        String c1Name = "c1";
        columns.add(new Column(c1Name, IntegerType.INT, true, null, true, null, ""));

        // column mappings
        // c1 = year()
        List<Expr> params1 = Lists.newArrayList();
        Expr mapping1 = new FunctionCallExpr(FunctionSet.YEAR, params1);
        columnExprs.add(new ImportColumnDesc(c1Name, mapping1));

        new Expectations() {
            {
                table.getBaseSchema();
                result = columns;
                table.getColumn(c0Name);
                result = columns.get(0);
                table.getColumn(c1Name);
                result = columns.get(1);
            }
        };

        ExceptionChecker.expectThrowsWithMsg(AnalysisException.class,
                "Expr 'year()' analyze error: No matching function with signature: year(), derived column is 'c1'",
                () -> Load.initColumns(table, columnExprs, null, exprsByName, new DescriptorTable(), srcTupleDesc,
                        slotDescByName, params, true, true, columnsFromPath, false));
    }

    @Test
    public void testGetFormatType() {
        Assertions.assertEquals(TFileFormatType.FORMAT_PARQUET, Load.getFormatType("parquet", "hdfs://127.0.0.1:9000/some_file"));
        Assertions.assertEquals(TFileFormatType.FORMAT_ORC, Load.getFormatType("orc", "hdfs://127.0.0.1:9000/some_file"));
        Assertions.assertEquals(TFileFormatType.FORMAT_JSON, Load.getFormatType("json", "hdfs://127.0.0.1:9000/some_file"));

        Assertions.assertEquals(TFileFormatType.FORMAT_PARQUET, Load.getFormatType("", "hdfs://127.0.0.1:9000/some_file.parq"));
        Assertions.assertEquals(TFileFormatType.FORMAT_PARQUET, Load.getFormatType("", "hdfs://127.0.0.1:9000/some_file.parquet"));
        Assertions.assertEquals(TFileFormatType.FORMAT_ORC, Load.getFormatType("", "hdfs://127.0.0.1:9000/some_file.orc"));
        Assertions.assertEquals(TFileFormatType.FORMAT_CSV_GZ, Load.getFormatType("csv", "hdfs://127.0.0.1:9000/some_file.gz"));
        Assertions.assertEquals(TFileFormatType.FORMAT_CSV_BZ2, Load.getFormatType("csv", "hdfs://127.0.0.1:9000/some_file.bz2"));
        Assertions.assertEquals(TFileFormatType.FORMAT_CSV_LZ4_FRAME, Load.getFormatType("csv", "hdfs://127.0.0.1:9000/some_file.lz4"));
        Assertions.assertEquals(TFileFormatType.FORMAT_CSV_DEFLATE, Load.getFormatType("csv", "hdfs://127.0.0.1:9000/some_file.deflate"));
        Assertions.assertEquals(TFileFormatType.FORMAT_CSV_ZSTD, Load.getFormatType("csv", "hdfs://127.0.0.1:9000/some_file.zst"));
        Assertions.assertEquals(TFileFormatType.FORMAT_CSV_PLAIN, Load.getFormatType("csv", "hdfs://127.0.0.1:9000/some_file"));
        Assertions.assertEquals(TFileFormatType.FORMAT_ARROW, Load.getFormatType("arrow", "hdfs://127.0.0.1:9000/some_file"));
        Assertions.assertEquals(TFileFormatType.FORMAT_ARROW, Load.getFormatType("", "hdfs://127.0.0.1:9000/some_file.arrow"));
        Assertions.assertEquals(TFileFormatType.FORMAT_ARROW, Load.getFormatType("", "hdfs://127.0.0.1:9000/some_file.ipc"));
    }

    @Test
    public void testLambda() throws Exception {
        String c0Name = "c0";
        columns.add(new Column(c0Name, IntegerType.INT, true, null, true, null, ""));
        String c1Name = "c1";
        columns.add(new Column(c1Name, StringType.STRING, false, null, true, null, ""));
        String c2Name = "c2";
        columns.add(new Column(c2Name, StringType.STRING, false, null, true, null, ""));
        String c3Name = "c3";
        columns.add(new Column(c3Name, StringType.STRING, false, null, true, null, ""));

        new Expectations() {
            {
                table.getBaseSchema();
                result = columns;
                table.getColumn(c0Name);
                result = columns.get(0);
                table.getColumn(c1Name);
                result = columns.get(1);
                table.getColumn(c2Name);
                result = columns.get(2);
                table.getColumn(c3Name);
                result = columns.get(3);
            }
        };

        String columnsSQL = "COLUMNS (" +
                "   c0,t0,c1,t1," +
                "   c2=get_json_string(" +
                "           array_filter(" +
                "               e -> get_json_string(e,'$.name')='Tom'," +
                "               CAST(parse_json(t0) AS ARRAY<JSON>)" +
                "           )[1]," +
                "      '$.id')," +
                "   c3=get_json_string(" +
                "           map_values(" +
                "               map_filter(" +
                "                   (k,v) -> get_json_string(v,'$.name')='Jerry'," +
                "                   CAST(parse_json(t1) AS MAP<STRING,JSON>)" +
                "              )" +
                "           )[1]," +
                "       '$.id')" +
                " )";
        columnsFromPath.add("c1");
        ImportColumnsStmt columnsStmt = com.starrocks.sql.parser.SqlParser.parseImportColumns(columnsSQL,
                SqlModeHelper.MODE_DEFAULT);
        columnExprs.addAll(columnsStmt.getColumns());
        Load.initColumns(table, columnExprs, null, exprsByName, new DescriptorTable(), srcTupleDesc,
                slotDescByName, params, true, true, columnsFromPath, false);
        Assertions.assertEquals(7, slotDescByName.size());
        Assertions.assertTrue(slotDescByName.containsKey("c0"));
        Assertions.assertTrue(slotDescByName.containsKey("t0"));
        Assertions.assertTrue(slotDescByName.containsKey("c1"));
        Assertions.assertTrue(slotDescByName.containsKey("t1"));
        Assertions.assertTrue(slotDescByName.containsKey("e"));
        Assertions.assertTrue(slotDescByName.containsKey("k"));
        Assertions.assertTrue(slotDescByName.containsKey("v"));
        Assertions.assertEquals(4, params.getSrc_slot_idsSize());
        Assertions.assertEquals(2, exprsByName.size());
        Assertions.assertTrue(exprsByName.containsKey("c2"));
        Assertions.assertTrue(exprsByName.containsKey("c3"));

        int t0SlotId = slotDescByName.get("t0").getId().asInt();
        int eSlotId = slotDescByName.get("e").getId().asInt();
        String c2ExprExplain = String.format("get_json_string[(array_filter[(cast(parse_json[([%d, VARCHAR, true]); "
                        + "args: VARCHAR; result: JSON; "
                        + "args nullable: true; result nullable: true] as ARRAY<JSON>), "
                        + "array_map[([%d, JSON, true] -> get_json_string[([%d, JSON, true], '$.name'); "
                        + "args: JSON,VARCHAR; result: VARCHAR; args nullable: true; result nullable: true] = 'Tom', "
                        + "cast(parse_json[([%d, VARCHAR, true]); args: VARCHAR; result: JSON; "
                        + "args nullable: true; result nullable: true] as ARRAY<JSON>)); "
                        + "args: FUNCTION,INVALID_TYPE; result: ARRAY<BOOLEAN>; "
                        + "args nullable: true; result nullable: true]); args: INVALID_TYPE,INVALID_TYPE; "
                        + "result: ARRAY<JSON>; args nullable: true; result nullable: true][1], '$.id'); "
                        + "args: JSON,VARCHAR; result: VARCHAR; args nullable: true; result nullable: true]",
                    t0SlotId, eSlotId, eSlotId, t0SlotId);
        Assertions.assertEquals(c2ExprExplain, ExprToSql.explain(exprsByName.get("c2")));

        int t1SlotId = slotDescByName.get("t1").getId().asInt();
        int kSlotId = slotDescByName.get("k").getId().asInt();
        int vSlotId = slotDescByName.get("v").getId().asInt();
        String c3ExprExplain = String.format("get_json_string[(map_values[(map_filter[(cast(parse_json[([%d, VARCHAR, true]); "
                        + "args: VARCHAR; result: JSON; args nullable: true; result nullable: true] as MAP<VARCHAR(65533),"
                        + "JSON>), map_values[(map_apply[(([%d, VARCHAR(65533), true], [%d, JSON, true]) -> map{[%d, VARCHAR"
                        + "(65533), true]:get_json_string[([%d, JSON, true], '$.name'); args: JSON,VARCHAR; result: VARCHAR; "
                        + "args nullable: true; result nullable: true] = 'Jerry'}, cast(parse_json[([%d, VARCHAR, true]); args: "
                        + "VARCHAR; result: JSON; args nullable: true; result nullable: true] as MAP<VARCHAR(65533),JSON>)); "
                        + "args: FUNCTION,INVALID_TYPE; result: MAP<VARCHAR(65533),BOOLEAN>; args nullable: true; result "
                        + "nullable: true]); args: INVALID_TYPE; result: ARRAY<BOOLEAN>; args nullable: true; result nullable: "
                        + "true]); args: INVALID_TYPE,INVALID_TYPE; result: MAP<VARCHAR(65533),JSON>; args nullable: true; "
                        + "result nullable: true]); args: INVALID_TYPE; result: ARRAY<JSON>; args nullable: true; result "
                        + "nullable: true][1], '$.id'); args: JSON,VARCHAR; result: VARCHAR; args nullable: true; result "
                        + "nullable: true]",
                t1SlotId, kSlotId, vSlotId, kSlotId, vSlotId, t1SlotId);
        Assertions.assertEquals(c3ExprExplain, ExprToSql.explain(exprsByName.get("c3")));
    }
    
    @Test
    public void testNowPrecision() throws Exception {
        String c0Name = "c0";
        columns.add(new Column(c0Name, IntegerType.INT, true, null, true, null, ""));
        String c1Name = "c1";
        columns.add(new Column(c1Name, DateType.DATETIME, false, null, true, null, ""));
        String c2Name = "c2";
        columns.add(new Column(c2Name, DateType.DATETIME, false, null, true, null, ""));
        new Expectations() {
            {
                table.getBaseSchema();
                result = columns;
                table.getColumn(c0Name);
                result = columns.get(0);
                table.getColumn(c1Name);
                result = columns.get(1);
                table.getColumn(c2Name);
                result = columns.get(2);
            }
        };

        String columnsSQL = "COLUMNS(c0,c1=now(),c2=now(6))";
        ImportColumnsStmt columnsStmt =
                com.starrocks.sql.parser.SqlParser.parseImportColumns(columnsSQL, SqlModeHelper.MODE_DEFAULT);
        columnExprs.addAll(columnsStmt.getColumns());
        Load.initColumns(table, columnExprs, null, exprsByName, new DescriptorTable(), srcTupleDesc,
                slotDescByName, params, true, true, columnsFromPath, false);
        Expr c1Expr = exprsByName.get("c1");
        Assertions.assertNotNull(c1Expr);
        Assertions.assertEquals(
                "now[(); args: ; result: DATETIME; args nullable: false; result nullable: false]", ExprToSql.explain(c1Expr));

        Expr c2Expr = exprsByName.get("c2");
        Assertions.assertNotNull(c2Expr);
        Assertions.assertEquals(
                "now[(6); args: INT; result: DATETIME; args nullable: false; result nullable: false]", ExprToSql.explain(c2Expr));
    }

    @Test
    public void testRejectInvalidLoadColumnMappings() {
        Column source = new Column("source", IntegerType.INT);
        Column generated = new Column("generated", IntegerType.INT);
        List<Column> schema = List.of(source, generated);
        generated.setGeneratedColumnExpr(ColumnIdExpr.create(schema, new SlotRef(null, "source")));
        Table target = new Table(1L, "target", Table.TableType.OLAP, schema);
        ImportColumnDesc field = new ImportColumnDesc("source");
        ImportColumnDesc mapping = new ImportColumnDesc("source", new SlotRef(null, "input"));

        assertInvalidLoadColumnMapping(target, List.of(new ImportColumnDesc("generated")),
                "generated column: generated can not be specified");
        assertInvalidLoadColumnMapping(target, List.of(field, new ImportColumnDesc("SOURCE")),
                "Duplicate column: SOURCE");
        assertInvalidLoadColumnMapping(target, List.of(mapping, new ImportColumnDesc("SOURCE", new SlotRef(null, "other"))),
                "Duplicate column mapping: SOURCE");
        assertInvalidLoadColumnMapping(target, List.of(new ImportColumnDesc("source", new SlotRef(null, "generated"))),
                "Mapping column can not ref generated column: generated");
    }

    private static void assertInvalidLoadColumnMapping(Table table, List<ImportColumnDesc> columns, String message) {
        InvalidLoadColumnMappingException error = Assertions.assertThrows(InvalidLoadColumnMappingException.class,
                () -> Load.initColumns(table, columns, null));
        Assertions.assertEquals(message, error.getMessage());
    }

    @Test
    public void testGeneratedColumnUsesMappingExprBeforeSourceSlot() throws StarRocksException {
        Column c1 = new Column("c1", IntegerType.INT, true, null, true, null, "");
        Column c2 = new Column("c2", IntegerType.INT, true, null, true, null, "");
        Column c3 = new Column("c3", IntegerType.INT, true, null, true, null, "");
        List<Column> fullSchema = Lists.newArrayList(c1, c2, c3);
        c3.setGeneratedColumnExpr(ColumnIdExpr.create(fullSchema,
                new ArithmeticExpr(ArithmeticExpr.Operator.ADD, new SlotRef(null, "c2"),
                        new IntLiteral(1, IntegerType.INT))));
        Table localTable = new Table(1L, "table0", Table.TableType.OLAP, fullSchema);

        DescriptorTable localDescTable = new DescriptorTable();
        TupleDescriptor localSrcTupleDesc = localDescTable.createTupleDescriptor();
        localSrcTupleDesc.setTable(localTable);
        Map<String, Expr> localExprsByName = Maps.newHashMap();
        Map<String, SlotDescriptor> localSlotDescByName = Maps.newHashMap();
        List<ImportColumnDesc> localColumnExprs = Lists.newArrayList(
                new ImportColumnDesc("c1"),
                new ImportColumnDesc("c2"),
                new ImportColumnDesc("c2", new ArithmeticExpr(ArithmeticExpr.Operator.ADD, new SlotRef(null, "c2"),
                        new IntLiteral(2, IntegerType.INT))));

        Load.initColumns(localTable, localColumnExprs, null, localExprsByName, localDescTable, localSrcTupleDesc,
                localSlotDescByName, new TBrokerScanRangeParams(), true, true, Lists.newArrayList(), false);

        Expr generatedExpr = localExprsByName.get("c3");
        Assertions.assertNotNull(generatedExpr);
        Assertions.assertTrue(ExprToSql.explain(generatedExpr).contains("2"));
    }

    @Test
    public void testGeneratedColumnUsesSourceSlotWhenMappingExprMissing() throws StarRocksException {
        Column c1 = new Column("c1", IntegerType.INT, true, null, true, null, "");
        Column c2 = new Column("c2", IntegerType.INT, true, null, true, null, "");
        Column c3 = new Column("c3", IntegerType.INT, true, null, true, null, "");
        List<Column> fullSchema = Lists.newArrayList(c1, c2, c3);
        c3.setGeneratedColumnExpr(ColumnIdExpr.create(fullSchema, new SlotRef(null, "c2")));
        Table localTable = new Table(1L, "table0", Table.TableType.OLAP, fullSchema);

        DescriptorTable localDescTable = new DescriptorTable();
        TupleDescriptor localSrcTupleDesc = localDescTable.createTupleDescriptor();
        localSrcTupleDesc.setTable(localTable);
        Map<String, Expr> localExprsByName = Maps.newHashMap();
        Map<String, SlotDescriptor> localSlotDescByName = Maps.newHashMap();
        List<ImportColumnDesc> localColumnExprs = Lists.newArrayList(
                new ImportColumnDesc("c1"),
                new ImportColumnDesc("c2"));

        Load.initColumns(localTable, localColumnExprs, null, localExprsByName, localDescTable, localSrcTupleDesc,
                localSlotDescByName, new TBrokerScanRangeParams(), true, true, Lists.newArrayList(), false);

        Expr generatedExpr = localExprsByName.get("c3");
        Assertions.assertNotNull(generatedExpr);
        Assertions.assertInstanceOf(CastExpr.class, generatedExpr);
        Assertions.assertInstanceOf(SlotRef.class, generatedExpr.getChild(0));
        Assertions.assertEquals("c2", ((SlotRef) generatedExpr.getChild(0)).getColumnName());
    }

    @Test
    public void testGeneratedColumnMissingDependencyUsesDefaultNull() throws StarRocksException {
        Column c1 = new Column("c1", IntegerType.INT, true, null, true, null, "");
        Column c2 = new Column("c2", IntegerType.INT, true, null, true, null, "");
        Column c3 = new Column("c3", IntegerType.INT, true, null, true, null, "");
        List<Column> fullSchema = Lists.newArrayList(c1, c2, c3);
        c3.setGeneratedColumnExpr(ColumnIdExpr.create(fullSchema,
                new ArithmeticExpr(ArithmeticExpr.Operator.ADD, new SlotRef(null, "c2"),
                        new IntLiteral(1, IntegerType.INT))));
        Table localTable = new Table(1L, "table0", Table.TableType.OLAP, fullSchema);

        DescriptorTable localDescTable = new DescriptorTable();
        TupleDescriptor localSrcTupleDesc = localDescTable.createTupleDescriptor();
        localSrcTupleDesc.setTable(localTable);
        Map<String, Expr> localExprsByName = Maps.newHashMap();
        Map<String, SlotDescriptor> localSlotDescByName = Maps.newHashMap();
        List<ImportColumnDesc> localColumnExprs = Lists.newArrayList(new ImportColumnDesc("c1"));

        Load.initColumns(localTable, localColumnExprs, null, localExprsByName, localDescTable, localSrcTupleDesc,
                localSlotDescByName, new TBrokerScanRangeParams(), true, true, Lists.newArrayList(), false);

        Expr generatedExpr = localExprsByName.get("c3");
        Assertions.assertNotNull(generatedExpr);
        Assertions.assertTrue(ExprToSql.explain(generatedExpr).contains("NULL"));
    }

    @Test
    public void testGeneratedColumnMissingDependencyUsesConstDefault() throws StarRocksException {
        Column c1 = new Column("c1", IntegerType.INT, true, null, true, null, "");
        Column c2 = new Column("c2", IntegerType.INT, true, null, false,
                new ColumnDef.DefaultValueDef(true, new com.starrocks.sql.ast.expression.StringLiteral("7")), "");
        Column c3 = new Column("c3", IntegerType.INT, true, null, true, null, "");
        List<Column> fullSchema = Lists.newArrayList(c1, c2, c3);
        c3.setGeneratedColumnExpr(ColumnIdExpr.create(fullSchema, new SlotRef(null, "c2")));
        Table localTable = new Table(1L, "table0", Table.TableType.OLAP, fullSchema);

        DescriptorTable localDescTable = new DescriptorTable();
        TupleDescriptor localSrcTupleDesc = localDescTable.createTupleDescriptor();
        localSrcTupleDesc.setTable(localTable);
        Map<String, Expr> localExprsByName = Maps.newHashMap();
        Map<String, SlotDescriptor> localSlotDescByName = Maps.newHashMap();
        List<ImportColumnDesc> localColumnExprs = Lists.newArrayList(new ImportColumnDesc("c1"));

        Load.initColumns(localTable, localColumnExprs, null, localExprsByName, localDescTable, localSrcTupleDesc,
                localSlotDescByName, new TBrokerScanRangeParams(), true, true, Lists.newArrayList(), false);

        Expr generatedExpr = localExprsByName.get("c3");
        Assertions.assertNotNull(generatedExpr);
        Assertions.assertTrue(ExprToSql.explain(generatedExpr).contains("7"));
    }

    @Test
    public void testBuildLoadDefaultExprUsesExprObjectConstDefault() throws StarRocksException {
        Column c2 = new Column("c2", new ArrayType(IntegerType.INT), false, null, false,
                new ColumnDef.DefaultValueDef(true, new ArrayExpr(new ArrayType(IntegerType.INT),
                        Lists.newArrayList(new IntLiteral(7, IntegerType.INT)))), "");

        Expr defaultExpr = Load.buildLoadDefaultExpr(c2);
        Assertions.assertNotNull(defaultExpr);
        Assertions.assertInstanceOf(ArrayExpr.class, defaultExpr);
        Assertions.assertTrue(defaultExpr.getType().isArrayType());
        Assertions.assertTrue(ExprToSql.explain(defaultExpr).contains("7"));
    }

    @Test
    public void testGeneratedColumnMissingDependencyUsesVaryDefault() throws StarRocksException {
        Column c1 = new Column("c1", IntegerType.INT, true, null, true, null, "");
        Column c2 = new Column("c2", VarcharType.VARCHAR, true, null, false,
                new ColumnDef.DefaultValueDef(true, new FunctionCallExpr("uuid", Lists.newArrayList())), "");
        Column c3 = new Column("c3", VarcharType.VARCHAR, true, null, true, null, "");
        List<Column> fullSchema = Lists.newArrayList(c1, c2, c3);
        c3.setGeneratedColumnExpr(ColumnIdExpr.create(fullSchema, new SlotRef(null, "c2")));
        Table localTable = new Table(1L, "table0", Table.TableType.OLAP, fullSchema);

        DescriptorTable localDescTable = new DescriptorTable();
        TupleDescriptor localSrcTupleDesc = localDescTable.createTupleDescriptor();
        localSrcTupleDesc.setTable(localTable);
        Map<String, Expr> localExprsByName = Maps.newHashMap();
        Map<String, SlotDescriptor> localSlotDescByName = Maps.newHashMap();
        List<ImportColumnDesc> localColumnExprs = Lists.newArrayList(new ImportColumnDesc("c1"));

        Load.initColumns(localTable, localColumnExprs, null, localExprsByName, localDescTable, localSrcTupleDesc,
                localSlotDescByName, new TBrokerScanRangeParams(), true, true, Lists.newArrayList(), false);

        Expr generatedExpr = localExprsByName.get("c3");
        Assertions.assertNotNull(generatedExpr);
        Assertions.assertTrue(ExprToSql.explain(generatedExpr).contains("uuid"));
    }

    @Test
    public void testGeneratedColumnMissingDependencyFailsWhenNoDefault() {
        Column c1 = new Column("c1", IntegerType.INT, true, null, true, null, "");
        Column c2 = new Column("c2", IntegerType.INT, true, null, false, null, "");
        Column c3 = new Column("c3", IntegerType.INT, true, null, true, null, "");
        List<Column> fullSchema = Lists.newArrayList(c1, c2, c3);
        c3.setGeneratedColumnExpr(ColumnIdExpr.create(fullSchema,
                new ArithmeticExpr(ArithmeticExpr.Operator.ADD, new SlotRef(null, "c2"),
                        new IntLiteral(1, IntegerType.INT))));
        Table localTable = new Table(1L, "table0", Table.TableType.OLAP, fullSchema);

        DescriptorTable localDescTable = new DescriptorTable();
        TupleDescriptor localSrcTupleDesc = localDescTable.createTupleDescriptor();
        localSrcTupleDesc.setTable(localTable);
        Map<String, Expr> localExprsByName = Maps.newHashMap();
        Map<String, SlotDescriptor> localSlotDescByName = Maps.newHashMap();
        List<ImportColumnDesc> localColumnExprs = Lists.newArrayList(new ImportColumnDesc("c1"));

        ExceptionChecker.expectThrowsWithMsg(AnalysisException.class,
                "missing dependency column for generated column c3",
                () -> Load.initColumns(localTable, localColumnExprs, null, localExprsByName, localDescTable,
                        localSrcTupleDesc, localSlotDescByName, new TBrokerScanRangeParams(), true, true,
                        Lists.newArrayList(), false, true, null));
    }

    /**
     * For PRIMARY_KEYS tables, when __op is not explicitly specified and isLoadJson=false
     * (e.g. CSV load), initColumns should inject an IntLiteral(UPSERT=0) expression for __op.
     */
    @Test
    public void testInitColumnsAutoAddsUpsertOpExprForPrimaryKeyNonJsonLoad() throws StarRocksException {
        String idName = "id";
        columns.add(new Column(idName, IntegerType.INT, true, null, true, null, ""));
        columnExprs.add(new ImportColumnDesc(idName, null));

        new Expectations() {
            {
                table.getBaseSchema();
                result = columns;
                table.getColumn(idName);
                result = columns.get(0);
                table.getColumn(Load.LOAD_OP_COLUMN);
                result = null;
                result = columns.get(0);
                table.getKeysType();
                result = KeysType.PRIMARY_KEYS;
            }
        };

        Load.initColumns(table, columnExprs, null, exprsByName, new DescriptorTable(), srcTupleDesc,
                slotDescByName, params, true, true, columnsFromPath, false);

        // __op should be added as IntLiteral(UPSERT=0) in exprsByName
        Expr opExpr = exprsByName.get(Load.LOAD_OP_COLUMN);
        Assertions.assertNotNull(opExpr, "__op expr should be auto-injected for non-JSON primary key load");
        Assertions.assertInstanceOf(IntLiteral.class, opExpr);
        Assertions.assertEquals(TOpType.UPSERT.getValue(), ((IntLiteral) opExpr).getValue());
        // __op should not create a src slot since it has a constant expr
        Assertions.assertNull(slotDescByName.get(Load.LOAD_OP_COLUMN));
    }

    /**
     * For PRIMARY_KEYS tables, when __op is not explicitly specified and isLoadJson=true
     * (e.g. stream load / broker load JSON), initColumns should inject a null expression for
     * __op so that the runtime reads __op directly from the JSON object.
     */
    @Test
    public void testInitColumnsAutoAddsNullOpExprForPrimaryKeyJsonLoad() throws StarRocksException {
        String idName = "id";
        columns.add(new Column(idName, IntegerType.INT, true, null, true, null, ""));
        columnExprs.add(new ImportColumnDesc(idName, null));

        new Expectations() {
            {
                table.getBaseSchema();
                result = columns;
                table.getColumn(idName);
                result = columns.get(0);
                table.getColumn(Load.LOAD_OP_COLUMN);
                result = null;
                table.getKeysType();
                result = KeysType.PRIMARY_KEYS;
            }
        };

        Load.initColumns(table, columnExprs, null, exprsByName, new DescriptorTable(), srcTupleDesc,
                slotDescByName, params, true, true, columnsFromPath, true);

        // __op should be added as a src slot (null expr means "read from JSON"), not as a constant expr
        Assertions.assertNull(exprsByName.get(Load.LOAD_OP_COLUMN),
                "__op should not have a constant expr when loading JSON — it is read from the data");
        SlotDescriptor opSlot = slotDescByName.get(Load.LOAD_OP_COLUMN);
        Assertions.assertNotNull(opSlot, "__op src slot should be created for JSON primary key load");
        Assertions.assertEquals(IntegerType.TINYINT, opSlot.getColumn().getType());
    }

    /**
     * For non-PRIMARY_KEYS tables (DUP_KEYS), initColumns should never inject __op
     * regardless of the isLoadJson flag, since those tables do not use the op column.
     */
    @Test
    public void testInitColumnsDoesNotAddOpColumnForNonPrimaryKeyTable() throws StarRocksException {
        // DUP_KEYS table (setUp default)
        String idName = "id";
        columns.add(new Column(idName, IntegerType.INT, true, null, true, null, ""));
        columnExprs.add(new ImportColumnDesc(idName, null));

        new Expectations() {
            {
                table.getBaseSchema();
                result = columns;
                table.getColumn(idName);
                result = columns.get(0);
                table.getKeysType();
                result = KeysType.DUP_KEYS;
            }
        };

        Load.initColumns(table, columnExprs, null, exprsByName, new DescriptorTable(), srcTupleDesc,
                slotDescByName, params, true, true, columnsFromPath, true);

        Assertions.assertNull(exprsByName.get(Load.LOAD_OP_COLUMN));
        Assertions.assertNull(slotDescByName.get(Load.LOAD_OP_COLUMN));
    }

    // A flexible partial update has no columns list: it reads every base column. It also declares the hidden
    // per-row column-set id as a source field, typed as a materialized SMALLINT, so that the json scanner has a slot
    // to fill and the destination slot maps to it.
    @Test
    public void testInitColumnsFlexible() throws StarRocksException {
        String c0Name = "c0";
        columns.add(new Column(c0Name, IntegerType.INT, true, null, true, null, ""));
        String c1Name = "c1";
        columns.add(new Column(c1Name, IntegerType.INT, false, null, true, null, ""));

        new Expectations() {
            {
                table.getBaseSchema();
                result = columns;
                minTimes = 0;
                table.getColumn(c0Name);
                result = columns.get(0);
                minTimes = 0;
                table.getColumn(c1Name);
                result = columns.get(1);
                minTimes = 0;
                // The hidden set-id column is a source-only field, not a table column.
                table.getColumn(Load.LOAD_CSET_COLUMN);
                result = null;
                minTimes = 0;
            }
        };

        Load.initColumns(table, columnExprs, null, exprsByName, new DescriptorTable(), srcTupleDesc,
                slotDescByName, params, true, true, columnsFromPath, true, true, true, null, null);

        SlotDescriptor csetSlot = slotDescByName.get(Load.LOAD_CSET_COLUMN);
        Assertions.assertNotNull(csetSlot);
        Assertions.assertEquals(IntegerType.SMALLINT, csetSlot.getColumn().getType());
        Assertions.assertTrue(csetSlot.isMaterialized());
        Assertions.assertNotNull(slotDescByName.get(c0Name));
        Assertions.assertNotNull(slotDescByName.get(c1Name));
    }

    // A column a flexible partial update cannot write (HLL, BITMAP, PERCENTILE, also nested, or one with a vector index)
    // keeps a source slot, read as text, so that the json scanner sees the key and rejects the row that names it. The
    // other columns keep their own type.
    @Test
    public void testInitColumnsFlexibleUnwritableColumns() throws StarRocksException {
        Column k = new Column("k", IntegerType.BIGINT, true, null, false, null, "");
        Column v = new Column("v", IntegerType.INT, false, AggregateType.REPLACE, true, null, "");
        Column h = new Column("h", HLLType.HLL, false, AggregateType.REPLACE, true, null, "");
        Column b = new Column("b", BitmapType.BITMAP, false, AggregateType.REPLACE, true, null, "");
        Column p = new Column("p", PercentileType.PERCENTILE, false, AggregateType.REPLACE, true, null, "");
        Column nested = new Column("nested", new StructType(Lists.newArrayList(
                new StructField("f", PercentileType.PERCENTILE))), false, AggregateType.REPLACE, true, null, "");
        Column emb = new Column("emb", new ArrayType(FloatType.FLOAT), false, AggregateType.REPLACE, false, null, "");
        Index vectorIndex = new Index("vidx", Lists.newArrayList(ColumnId.create("emb")), IndexDef.IndexType.VECTOR,
                "", Map.of("dim", "2"));
        columns.addAll(Lists.newArrayList(k, v, h, b, p, nested, emb));

        new Expectations() {
            {
                table.getBaseSchema();
                result = columns;
                minTimes = 0;
                table.getIndexes();
                result = Lists.newArrayList(vectorIndex);
                minTimes = 0;
                table.getIdToColumn();
                result = Map.of(ColumnId.create("emb"), emb);
                minTimes = 0;
                table.getColumn("k");
                result = k;
                minTimes = 0;
                table.getColumn("v");
                result = v;
                minTimes = 0;
                table.getColumn("h");
                result = h;
                minTimes = 0;
                table.getColumn("b");
                result = b;
                minTimes = 0;
                table.getColumn("p");
                result = p;
                minTimes = 0;
                table.getColumn("nested");
                result = nested;
                minTimes = 0;
                table.getColumn("emb");
                result = emb;
                minTimes = 0;
                table.getColumn(Load.LOAD_OP_COLUMN);
                result = null;
                minTimes = 0;
                table.getColumn(Load.LOAD_CSET_COLUMN);
                result = null;
                minTimes = 0;
            }
        };

        Load.initColumns(table, columnExprs, null, exprsByName, new DescriptorTable(), srcTupleDesc,
                slotDescByName, params, true, true, columnsFromPath, true, true, true, null, null);

        Assertions.assertEquals(IntegerType.BIGINT, slotDescByName.get("k").getType());
        Assertions.assertEquals(IntegerType.INT, slotDescByName.get("v").getType());
        for (String name : List.of("h", "b", "p", "nested", "emb")) {
            SlotDescriptor slot = slotDescByName.get(name);
            Assertions.assertNotNull(slot, name);
            Assertions.assertTrue(slot.getType().isVarchar(), name);
            Assertions.assertTrue(slot.isMaterialized(), name);
        }
    }

    // A flexible partial update plans every base column it can write; the columns a row updates come from its keys.
    @Test
    public void testGetFlexiblePartialUpdateColumns(@Mocked OlapTable tbl) {
        Column k = new Column("k", IntegerType.BIGINT, true, null, false, null, "");
        Column v = new Column("v", IntegerType.INT, false, AggregateType.REPLACE, true, null, "");
        Column s = new Column("s", VarcharType.VARCHAR, false, AggregateType.REPLACE, true, null, "");
        Column array = new Column("array", new ArrayType(IntegerType.INT), false, AggregateType.REPLACE, true, null, "");
        Column h = new Column("h", HLLType.HLL, false, AggregateType.REPLACE, true, null, "");
        Column b = new Column("b", BitmapType.BITMAP, false, AggregateType.REPLACE, true, null, "");
        Column p = new Column("p", PercentileType.PERCENTILE, false, AggregateType.REPLACE, true, null, "");
        Column structOfMetric = new Column("sp", new StructType(Lists.newArrayList(
                new StructField("f", PercentileType.PERCENTILE))), false, AggregateType.REPLACE, true, null, "");
        Column mapOfMetric = new Column("mp", new MapType(IntegerType.INT, PercentileType.PERCENTILE), false,
                AggregateType.REPLACE, true, null, "");
        Column arrayOfStructOfMetric = new Column("ash", new ArrayType(new StructType(Lists.newArrayList(
                new StructField("f", HLLType.HLL)))), false, AggregateType.REPLACE, true, null, "");
        Column emb = new Column("emb", new ArrayType(FloatType.FLOAT), false, AggregateType.REPLACE, false, null, "");
        Index vectorIndex = new Index("vidx", Lists.newArrayList(ColumnId.create("emb")), IndexDef.IndexType.VECTOR,
                "", Map.of("dim", "2"));
        new Expectations() {
            {
                tbl.getBaseSchema();
                result = Lists.newArrayList(k, v, h, s, b, p, array, structOfMetric, mapOfMetric, arrayOfStructOfMetric,
                        emb);
                minTimes = 0;
                tbl.getIndexes();
                result = Lists.newArrayList(vectorIndex);
                minTimes = 0;
                tbl.getIdToColumn();
                result = Map.of(ColumnId.create("emb"), emb);
                minTimes = 0;
            }
        };
        Assertions.assertEquals(Lists.newArrayList(k, v, s, array), Load.getFlexiblePartialUpdateColumns(tbl));

        // A columns mapping writes an HLL or BITMAP column, which is then planned. A column the mappings leave alone
        // stays out, and so does the vector index column (checkFlexiblePartialUpdate refuses a mapping to it).
        List<ImportColumnDesc> mappings = Lists.newArrayList(new ImportColumnDesc("k"), new ImportColumnDesc("src"),
                new ImportColumnDesc("h", new FunctionCallExpr(FunctionSet.HLL_HASH,
                        Lists.newArrayList(new SlotRef(null, "src")))),
                new ImportColumnDesc("b", new FunctionCallExpr(FunctionSet.TO_BITMAP,
                        Lists.newArrayList(new SlotRef(null, "src")))));
        Assertions.assertEquals(Lists.newArrayList(k, v, h, s, b, array),
                Load.getFlexiblePartialUpdateColumns(tbl, mappings));
    }

    // A flexible partial update with a columns parameter still reads every column of the table from the JSON key of
    // its name. The parameter adds a source field (src) and mappings: a mapped column (h, w) is computed by its
    // mapping, so no source field takes its name, and a source field that a mapping reads is materialized.
    @Test
    public void testInitColumnsFlexibleWithColumnsParameter() throws StarRocksException {
        Column k = new Column("k", IntegerType.BIGINT, true, null, false, null, "");
        Column v = new Column("v", IntegerType.INT, false, AggregateType.REPLACE, true, null, "");
        Column h = new Column("h", HLLType.HLL, false, AggregateType.REPLACE, true, null, "");
        Column w = new Column("w", IntegerType.INT, false, AggregateType.REPLACE, true, null, "");
        columns.addAll(Lists.newArrayList(k, v, h, w));
        columnExprs.add(new ImportColumnDesc("k"));
        columnExprs.add(new ImportColumnDesc("src"));
        columnExprs.add(new ImportColumnDesc("h", new FunctionCallExpr(FunctionSet.HLL_HASH,
                Lists.newArrayList(new SlotRef(null, "src")))));
        columnExprs.add(new ImportColumnDesc("w", new IntLiteral(7, IntegerType.INT)));

        new Expectations() {
            {
                table.getBaseSchema();
                result = columns;
                minTimes = 0;
                table.getColumn("k");
                result = k;
                minTimes = 0;
                table.getColumn("v");
                result = v;
                minTimes = 0;
                table.getColumn("h");
                result = h;
                minTimes = 0;
                table.getColumn("w");
                result = w;
                minTimes = 0;
                table.getColumn("src");
                result = null;
                minTimes = 0;
                table.getColumn(Load.LOAD_OP_COLUMN);
                result = null;
                minTimes = 0;
                table.getColumn(Load.LOAD_CSET_COLUMN);
                result = null;
                minTimes = 0;
            }
        };

        Load.initColumns(table, columnExprs, null, exprsByName, new DescriptorTable(), srcTupleDesc,
                slotDescByName, params, true, true, columnsFromPath, true, true, true, null, null);

        for (String name : List.of("k", "src", "v", Load.LOAD_CSET_COLUMN)) {
            Assertions.assertNotNull(slotDescByName.get(name), name);
        }
        Assertions.assertNull(slotDescByName.get("h"));
        Assertions.assertNull(slotDescByName.get("w"));
        Assertions.assertTrue(slotDescByName.get("src").isMaterialized());
        Assertions.assertTrue(exprsByName.containsKey("h"));
        Assertions.assertTrue(exprsByName.containsKey("w"));
    }

    // A table column that the columns parameter names plainly is still read under the table's name: "K" is the key k,
    // whose source field is "k". A column named both plainly and in a mapping (c2, c2=7) is computed by the mapping and
    // has no source field, so a row's key "c2" is not read, rather than taken for a column the load cannot write.
    @Test
    public void testInitColumnsFlexibleReadsTableColumnsUnderTheirNames() throws StarRocksException {
        Column k = new Column("k", IntegerType.BIGINT, true, null, false, null, "");
        Column c2 = new Column("c2", IntegerType.INT, false, AggregateType.REPLACE, true, null, "");
        columns.addAll(Lists.newArrayList(k, c2));
        columnExprs.add(new ImportColumnDesc("K"));
        columnExprs.add(new ImportColumnDesc("c2"));
        columnExprs.add(new ImportColumnDesc("c2", new IntLiteral(7, IntegerType.INT)));

        new Expectations() {
            {
                table.getBaseSchema();
                result = columns;
                minTimes = 0;
                table.getColumn("K");
                result = k;
                minTimes = 0;
                table.getColumn("k");
                result = k;
                minTimes = 0;
                table.getColumn("c2");
                result = c2;
                minTimes = 0;
                table.getColumn(Load.LOAD_OP_COLUMN);
                result = null;
                minTimes = 0;
                table.getColumn(Load.LOAD_CSET_COLUMN);
                result = null;
                minTimes = 0;
            }
        };

        Load.initColumns(table, columnExprs, null, exprsByName, new DescriptorTable(), srcTupleDesc,
                slotDescByName, params, true, true, columnsFromPath, true, true, true, null, null);

        Assertions.assertNotNull(slotDescByName.get("k"));
        Assertions.assertNull(slotDescByName.get("K"));
        Assertions.assertNull(slotDescByName.get("c2"));
        Assertions.assertTrue(exprsByName.containsKey("c2"));
    }

    // The table (k, v), whose getColumn also finds the virtual column _tablet_id_, as an OlapTable's does.
    private void expectTableWithVirtualColumn() {
        Column k = new Column("k", IntegerType.BIGINT, true, null, false, null, "");
        Column v = new Column("v", IntegerType.BIGINT, false, AggregateType.REPLACE, true, null, "");
        Column tabletId = VirtualColumnRegistry.getColumn(PlanNodesConstants.TABLET_ID_COLUMN_NAME);
        Assertions.assertNotNull(tabletId);
        columns.addAll(Lists.newArrayList(k, v));

        new Expectations() {
            {
                table.getBaseSchema();
                result = columns;
                minTimes = 0;
                table.getColumn("k");
                result = k;
                minTimes = 0;
                table.getColumn("v");
                result = v;
                minTimes = 0;
                table.getColumn(PlanNodesConstants.TABLET_ID_COLUMN_NAME);
                result = tabletId;
                minTimes = 0;
                table.getColumn(Load.LOAD_OP_COLUMN);
                result = null;
                minTimes = 0;
                table.getColumn(Load.LOAD_CSET_COLUMN);
                result = null;
                minTimes = 0;
            }
        };
    }

    // A field of the columns parameter may have the name of a virtual column: getColumn finds _tablet_id_, but it is no
    // column of the base schema, so the field stays a source field, which the mapping of v reads.
    @Test
    public void testInitColumnsFlexibleKeepsFieldNamedLikeVirtualColumn() throws StarRocksException {
        String field = PlanNodesConstants.TABLET_ID_COLUMN_NAME;
        expectTableWithVirtualColumn();
        columnExprs.add(new ImportColumnDesc(field));
        columnExprs.add(new ImportColumnDesc("v", new SlotRef(null, field)));

        Load.initColumns(table, columnExprs, null, exprsByName, new DescriptorTable(), srcTupleDesc,
                slotDescByName, params, true, true, columnsFromPath, true, true, true, null, null);

        Assertions.assertNotNull(slotDescByName.get(field));
        Assertions.assertTrue(slotDescByName.get(field).isMaterialized());
        Assertions.assertNotNull(slotDescByName.get("k"));
        Assertions.assertNull(slotDescByName.get("v"));
        Assertions.assertTrue(exprsByName.containsKey("v"));
    }

    // A field named like a virtual column that no mapping reads is a temporary source field, not materialized, so the
    // scan does not read its key: a row that carries the key still updates v, instead of being rejected for naming a
    // column the load cannot write.
    @Test
    public void testInitColumnsFlexibleDoesNotReadUnusedFieldNamedLikeVirtualColumn() throws StarRocksException {
        String field = PlanNodesConstants.TABLET_ID_COLUMN_NAME;
        expectTableWithVirtualColumn();
        columnExprs.add(new ImportColumnDesc(field));

        Load.initColumns(table, columnExprs, null, exprsByName, new DescriptorTable(), srcTupleDesc,
                slotDescByName, params, true, true, columnsFromPath, true, true, true, null, null);

        Assertions.assertNotNull(slotDescByName.get(field));
        Assertions.assertFalse(slotDescByName.get(field).isMaterialized());
        Assertions.assertTrue(slotDescByName.get("v").isMaterialized());
    }

    // The table (k, c3) of the temporary-field tests, where getColumn finds no other name.
    private void expectTableForTemporaryFields() {
        Column k = new Column("k", IntegerType.BIGINT, true, null, false, null, "");
        Column c3 = new Column("c3", IntegerType.BIGINT, false, AggregateType.REPLACE, true, null, "");
        columns.addAll(Lists.newArrayList(k, c3));
        // As in the planners, source fields bind case-insensitively.
        slotDescByName = Maps.newTreeMap(String.CASE_INSENSITIVE_ORDER);

        new Expectations() {
            {
                table.getBaseSchema();
                result = columns;
                minTimes = 0;
                table.getColumn("k");
                result = k;
                minTimes = 0;
                table.getColumn("c3");
                result = c3;
                minTimes = 0;
                // Recorded last so the named columns above win.
                table.getColumn(anyString);
                result = null;
                minTimes = 0;
            }
        };
    }

    // A temporary field keeps the name the columns parameter declares it with: the mapping reads src as SRC, which binds
    // case-insensitively, and the cast the analysis adds for SRC + 1 does not rename the slot, so the scan still reads
    // the key src.
    @Test
    public void testInitColumnsFlexibleKeepsDeclaredFieldName() throws StarRocksException {
        expectTableForTemporaryFields();
        columnExprs.addAll(SqlParser.parseImportColumns("COLUMNS (src, c3 = SRC + 1)", SqlModeHelper.MODE_DEFAULT)
                .getColumns());

        Load.initColumns(table, columnExprs, null, exprsByName, new DescriptorTable(), srcTupleDesc,
                slotDescByName, params, true, true, columnsFromPath, true, true, true, null, null);

        SlotDescriptor src = slotDescByName.get("src");
        Assertions.assertNotNull(src);
        Assertions.assertTrue(src.isMaterialized());
        Assertions.assertEquals("src", src.getColumn().getName());
    }

    // A temporary field that no analyzed mapping reads is not materialized: if(false, ..., 7) folds to 7, so the scan
    // does not read the key src, and a row that carries it is not rejected for naming a column the load cannot write.
    @Test
    public void testInitColumnsFlexibleDropsFieldTheAnalysisSimplifiesAway() throws StarRocksException {
        expectTableForTemporaryFields();
        columnExprs.addAll(SqlParser.parseImportColumns("COLUMNS (src, c3 = if(false, cast(src as bigint), 7))",
                SqlModeHelper.MODE_DEFAULT).getColumns());

        Load.initColumns(table, columnExprs, null, exprsByName, new DescriptorTable(), srcTupleDesc,
                slotDescByName, params, true, true, columnsFromPath, true, true, true, null, null);

        Assertions.assertNotNull(slotDescByName.get("src"));
        Assertions.assertFalse(slotDescByName.get("src").isMaterialized());
        Assertions.assertTrue(slotDescByName.get("k").isMaterialized());
        Assertions.assertTrue(exprsByName.containsKey("c3"));
    }

    // The source of a column a mapping computes is materialized only when an analyzed expression reads it: c3 names
    // itself only in a branch that folds away, so the scan does not read the key c3, which nothing would take.
    @Test
    public void testInitColumnsFlexibleDropsComputedColumnSourceTheAnalysisSimplifiesAway()
            throws StarRocksException {
        expectTableForTemporaryFields();
        columnExprs.addAll(SqlParser.parseImportColumns("COLUMNS (c3 = if(false, cast(c3 as bigint), 7))",
                SqlModeHelper.MODE_DEFAULT).getColumns());

        Load.initColumns(table, columnExprs, null, exprsByName, new DescriptorTable(), srcTupleDesc,
                slotDescByName, params, true, true, columnsFromPath, true, true, true, null, null);

        Assertions.assertNotNull(slotDescByName.get("c3"));
        Assertions.assertFalse(slotDescByName.get("c3").isMaterialized());
        Assertions.assertTrue(exprsByName.containsKey("c3"));
    }

    // A column written from its key that no analyzed expression reads is read as the table types it: j, named only in a
    // branch that folds away, is read as JSON again rather than as text, which would re-parse a JSON string as JSON.
    @Test
    public void testInitColumnsFlexibleRestoresTypeOfColumnTheAnalysisNoLongerReads() throws StarRocksException {
        Column k = new Column("k", IntegerType.BIGINT, true, null, false, null, "");
        Column j = new Column("j", JsonType.JSON, false, AggregateType.REPLACE, true, null, "");
        Column c3 = new Column("c3", IntegerType.BIGINT, false, AggregateType.REPLACE, true, null, "");
        columns.addAll(Lists.newArrayList(k, j, c3));
        slotDescByName = Maps.newTreeMap(String.CASE_INSENSITIVE_ORDER);
        columnExprs.addAll(SqlParser.parseImportColumns("COLUMNS (c3 = if(false, length(j), 7))",
                SqlModeHelper.MODE_DEFAULT).getColumns());

        new Expectations() {
            {
                table.getBaseSchema();
                result = columns;
                minTimes = 0;
                table.getColumn("k");
                result = k;
                minTimes = 0;
                table.getColumn("j");
                result = j;
                minTimes = 0;
                table.getColumn("c3");
                result = c3;
                minTimes = 0;
                // Recorded last so the named columns above win.
                table.getColumn(anyString);
                result = null;
                minTimes = 0;
            }
        };

        Load.initColumns(table, columnExprs, null, exprsByName, new DescriptorTable(), srcTupleDesc,
                slotDescByName, params, true, true, columnsFromPath, true, true, true, null, null);

        SlotDescriptor jSlot = slotDescByName.get("j");
        Assertions.assertNotNull(jSlot);
        Assertions.assertTrue(jSlot.isMaterialized());
        Assertions.assertTrue(jSlot.getType().isJsonType());
    }

    // replace_value(null, 9) reads the column it computes, so c2 stays a source field: a row that carries the key c2
    // updates c2, to 9 when the value is null, instead of the load failing to plan.
    @Test
    public void testInitColumnsFlexibleReplaceValueReadsItsColumn() throws StarRocksException {
        Column k = new Column("k", IntegerType.BIGINT, true, null, false, null, "");
        Column c2 = new Column("c2", IntegerType.INT, false, AggregateType.REPLACE, true, null, "");
        columns.addAll(Lists.newArrayList(k, c2));
        columnExprs.addAll(SqlParser.parseImportColumns("COLUMNS (c2, c2 = replace_value(null, 9))",
                SqlModeHelper.MODE_DEFAULT).getColumns());

        new Expectations() {
            {
                table.getBaseSchema();
                result = columns;
                minTimes = 0;
                table.getColumn("k");
                result = k;
                minTimes = 0;
                table.getColumn("c2");
                result = c2;
                minTimes = 0;
                table.getColumn(Load.LOAD_OP_COLUMN);
                result = null;
                minTimes = 0;
                table.getColumn(Load.LOAD_CSET_COLUMN);
                result = null;
                minTimes = 0;
            }
        };

        Load.initColumns(table, columnExprs, null, exprsByName, new DescriptorTable(), srcTupleDesc,
                slotDescByName, params, true, true, columnsFromPath, true, true, true, null, null);

        Assertions.assertNotNull(slotDescByName.get("c2"));
        Assertions.assertTrue(slotDescByName.get("c2").isMaterialized());
        Assertions.assertTrue(exprsByName.containsKey("c2"));
    }

    // Without the flag the source tuple is exactly what it was before flexible partial update existed.
    @Test
    public void testInitColumnsWithoutFlexibleHasNoColumnSetSlot() throws StarRocksException {
        String c0Name = "c0";
        columns.add(new Column(c0Name, IntegerType.INT, true, null, true, null, ""));
        columnExprs.add(new ImportColumnDesc(c0Name, null));

        new Expectations() {
            {
                table.getBaseSchema();
                result = columns;
                minTimes = 0;
                table.getColumn(c0Name);
                result = columns.get(0);
                minTimes = 0;
            }
        };

        Load.initColumns(table, columnExprs, null, exprsByName, new DescriptorTable(), srcTupleDesc,
                slotDescByName, params, true, true, columnsFromPath, true, true, null, null);
        Assertions.assertNotNull(slotDescByName.get(c0Name));
        Assertions.assertNull(slotDescByName.get(Load.LOAD_CSET_COLUMN));
    }

    // checkFlexiblePartialUpdate: the shapes whose apply could leave a column of a row silently unapplied or
    // overwritten are rejected; a plain shared-data primary key table passes.
    @Test
    public void testCheckFlexiblePartialUpdate(@Mocked OlapTable localTbl, @Mocked OlapTable cnValid,
                                               @Mocked OlapTable cnDup, @Mocked OlapTable cnRange,
                                               @Mocked OlapTable cnAi, @Mocked OlapTable cnCset,
                                               @Mocked OlapTable cnGenerated, @Mocked OlapTable cnSortKey,
                                               @Mocked OlapTable cnPkSortKey, @Mocked OlapTable cnHll) {
        Column pk = new Column("pk", IntegerType.BIGINT, true, null, false, null, "");
        Column v = new Column("v", IntegerType.INT, false, null, true, null, "");
        Column h = new Column("h", HLLType.HLL, false, AggregateType.REPLACE, true, null, "");
        Column ai = new Column("id", IntegerType.BIGINT, false, null, false, null, "");
        ai.setIsAutoIncrement(true);
        // Upper case on purpose: column names are case-insensitive.
        Column cset = new Column(Load.LOAD_CSET_COLUMN.toUpperCase(), IntegerType.INT, false, null, true, null, "");

        new Expectations() {
            {
                cnValid.isCloudNativeTableOrMaterializedView();
                result = true;
                minTimes = 0;
                cnValid.getKeysType();
                result = KeysType.PRIMARY_KEYS;
                minTimes = 0;
                cnValid.getBaseSchema();
                result = Lists.newArrayList(pk, v);
                minTimes = 0;

                cnDup.isCloudNativeTableOrMaterializedView();
                result = true;
                minTimes = 0;
                cnDup.getKeysType();
                result = KeysType.DUP_KEYS;
                minTimes = 0;

                cnRange.isCloudNativeTableOrMaterializedView();
                result = true;
                minTimes = 0;
                cnRange.getKeysType();
                result = KeysType.PRIMARY_KEYS;
                minTimes = 0;
                cnRange.isRangeDistribution();
                result = true;
                minTimes = 0;

                cnAi.isCloudNativeTableOrMaterializedView();
                result = true;
                minTimes = 0;
                cnAi.getKeysType();
                result = KeysType.PRIMARY_KEYS;
                minTimes = 0;
                cnAi.getBaseSchema();
                result = Lists.newArrayList(pk, ai, v);
                minTimes = 0;

                cnCset.isCloudNativeTableOrMaterializedView();
                result = true;
                minTimes = 0;
                cnCset.getKeysType();
                result = KeysType.PRIMARY_KEYS;
                minTimes = 0;
                cnCset.getBaseSchema();
                result = Lists.newArrayList(pk, v, cset);
                minTimes = 0;

                cnGenerated.isCloudNativeTableOrMaterializedView();
                result = true;
                minTimes = 0;
                cnGenerated.getKeysType();
                result = KeysType.PRIMARY_KEYS;
                minTimes = 0;
                cnGenerated.hasGeneratedColumn();
                result = true;
                minTimes = 0;
                cnGenerated.getBaseSchema();
                result = Lists.newArrayList(pk, v);
                minTimes = 0;

                // ORDER BY (v): the sort key holds a value column.
                cnSortKey.isCloudNativeTableOrMaterializedView();
                result = true;
                minTimes = 0;
                cnSortKey.getKeysType();
                result = KeysType.PRIMARY_KEYS;
                minTimes = 0;
                cnSortKey.getBaseSchema();
                result = Lists.newArrayList(pk, v);
                minTimes = 0;
                cnSortKey.getIndexMetaByMetaId(anyLong);
                result = new MaterializedIndexMeta(1L, Lists.newArrayList(pk, v), 0, 0, (short) 1,
                        TStorageType.COLUMN, KeysType.PRIMARY_KEYS, null, Lists.newArrayList(1));
                minTimes = 0;

                // ORDER BY (pk): a sort key made only of primary key columns.
                cnPkSortKey.isCloudNativeTableOrMaterializedView();
                result = true;
                minTimes = 0;
                cnPkSortKey.getKeysType();
                result = KeysType.PRIMARY_KEYS;
                minTimes = 0;
                cnPkSortKey.getBaseSchema();
                result = Lists.newArrayList(pk, v);
                minTimes = 0;
                cnPkSortKey.getIndexMetaByMetaId(anyLong);
                result = new MaterializedIndexMeta(1L, Lists.newArrayList(pk, v), 0, 0, (short) 1,
                        TStorageType.COLUMN, KeysType.PRIMARY_KEYS, null, Lists.newArrayList(0));
                minTimes = 0;

                cnHll.isCloudNativeTableOrMaterializedView();
                result = true;
                minTimes = 0;
                cnHll.getKeysType();
                result = KeysType.PRIMARY_KEYS;
                minTimes = 0;
                cnHll.getBaseSchema();
                result = Lists.newArrayList(pk, v, h);
                minTimes = 0;
            }
        };

        ExceptionChecker.expectThrowsNoException(() -> Load.checkFlexiblePartialUpdate(cnValid, null, null, null));
        ExceptionChecker.expectThrowsNoException(
                () -> Load.checkFlexiblePartialUpdate(cnValid, "", Lists.newArrayList(), null));

        // Not cloud-native (an unstubbed mock), or not a primary key table.
        ExceptionChecker.expectThrowsWithMsg(DdlException.class, "shared-data primary key",
                () -> Load.checkFlexiblePartialUpdate(localTbl, null, null, null));
        ExceptionChecker.expectThrowsWithMsg(DdlException.class, "shared-data primary key",
                () -> Load.checkFlexiblePartialUpdate(cnDup, null, null, null));
        ExceptionChecker.expectThrowsWithMsg(DdlException.class, "range-distributed",
                () -> Load.checkFlexiblePartialUpdate(cnRange, null, null, null));
        ExceptionChecker.expectThrowsWithMsg(DdlException.class, "merge_condition",
                () -> Load.checkFlexiblePartialUpdate(cnValid, "v", null, null));
        // The columns parameter adds source fields and mappings to the columns a row takes from its keys: a plain
        // list, a mapping and a constant __op pass. The name of the hidden per-row column-set column is refused in it.
        List<ImportColumnDesc> plain = Lists.newArrayList(new ImportColumnDesc("pk"), new ImportColumnDesc("v"));
        List<ImportColumnDesc> derived = Lists.newArrayList(new ImportColumnDesc("pk"), new ImportColumnDesc("tmp"),
                new ImportColumnDesc("v", new ArithmeticExpr(ArithmeticExpr.Operator.ADD, new SlotRef(null, "tmp"),
                        new IntLiteral(1))));
        List<ImportColumnDesc> constantDelete = Lists.newArrayList(new ImportColumnDesc("pk"),
                new ImportColumnDesc(Load.LOAD_OP_COLUMN, new StringLiteral("delete")));
        for (List<ImportColumnDesc> columnDescs : List.of(plain, derived, constantDelete)) {
            ExceptionChecker.expectThrowsNoException(
                    () -> Load.checkFlexiblePartialUpdate(cnValid, null, columnDescs, null));
        }
        List<ImportColumnDesc> namesCset = Lists.newArrayList(new ImportColumnDesc("pk"),
                new ImportColumnDesc(Load.LOAD_CSET_COLUMN.toUpperCase()));
        ExceptionChecker.expectThrowsWithMsg(DdlException.class, "does not take " + Load.LOAD_CSET_COLUMN,
                () -> Load.checkFlexiblePartialUpdate(cnValid, null, namesCset, null));
        // A lambda argument named like a table column (V: names are case-insensitive), a field of the parameter (tmp)
        // or __op would be given that field's slot, and the mapped column would be updated only by the rows that carry
        // the field: refused. An argument of a name of its own passes.
        for (String argument : List.of("V", "tmp", Load.LOAD_OP_COLUMN)) {
            List<ImportColumnDesc> lambdaNamedLikeField = SqlParser.parseImportColumns("COLUMNS (pk, tmp, v = array_sum("
                    + "array_map(" + argument + " -> " + argument + " + 1, [1, 2])))", SqlModeHelper.MODE_DEFAULT)
                    .getColumns();
            ExceptionChecker.expectThrowsWithMsg(DdlException.class, "lambda parameter '" + argument + "'",
                    () -> Load.checkFlexiblePartialUpdate(cnValid, null, lambdaNamedLikeField, null));
        }
        List<ImportColumnDesc> lambdaOfItsOwnName = SqlParser.parseImportColumns(
                "COLUMNS (pk, tmp, v = array_sum(array_map(x -> x * 3, [1, 2])))", SqlModeHelper.MODE_DEFAULT)
                .getColumns();
        ExceptionChecker.expectThrowsNoException(
                () -> Load.checkFlexiblePartialUpdate(cnValid, null, lambdaOfItsOwnName, null));
        // A mapping cannot read __cset__ either: no row carries the key, so the mapped column would never be updated.
        List<ImportColumnDesc> readsCset = SqlParser.parseImportColumns("COLUMNS (pk, v = __CSET__ + 1)",
                SqlModeHelper.MODE_DEFAULT).getColumns();
        ExceptionChecker.expectThrowsWithMsg(DdlException.class, "does not take " + Load.LOAD_CSET_COLUMN,
                () -> Load.checkFlexiblePartialUpdate(cnValid, null, readsCset, null));
        // Nor a column a flexible row cannot write, such as the HLL column h that no mapping computes: the key h of a
        // row names a column the load cannot write. A mapping that computes h may read the key h.
        List<ImportColumnDesc> readsUnwritable = SqlParser.parseImportColumns("COLUMNS (pk, v = hll_cardinality(h))",
                SqlModeHelper.MODE_DEFAULT).getColumns();
        ExceptionChecker.expectThrowsWithMsg(DdlException.class, "cannot read column 'h' in the mapping of column 'v'",
                () -> Load.checkFlexiblePartialUpdate(cnHll, null, readsUnwritable, null));
        List<ImportColumnDesc> computesH = SqlParser.parseImportColumns("COLUMNS (pk, h = hll_hash(h))",
                SqlModeHelper.MODE_DEFAULT).getColumns();
        ExceptionChecker.expectThrowsNoException(() -> Load.checkFlexiblePartialUpdate(cnHll, null, computesH, null));
        // A mapping computes a column of the table or __op: getColumn also finds the virtual column _tablet_id_, which
        // no destination takes.
        List<ImportColumnDesc> mapsVirtual = SqlParser.parseImportColumns("COLUMNS (pk, tmp, _tablet_id_ = tmp)",
                SqlModeHelper.MODE_DEFAULT).getColumns();
        ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                "cannot take the mapping of '_tablet_id_': it is not a column of the table",
                () -> Load.checkFlexiblePartialUpdate(cnValid, null, mapsVirtual, null));
        // A where filter would see the NULL placeholder of a column a row omits.
        ExceptionChecker.expectThrowsWithMsg(DdlException.class, "where parameter",
                () -> Load.checkFlexiblePartialUpdate(cnValid, null, null, new SlotRef(null, "v")));
        ExceptionChecker.expectThrowsWithMsg(DdlException.class, "generated column",
                () -> Load.checkFlexiblePartialUpdate(cnGenerated, null, null, null));
        ExceptionChecker.expectThrowsWithMsg(DdlException.class, "auto-increment",
                () -> Load.checkFlexiblePartialUpdate(cnAi, null, null, null));
        ExceptionChecker.expectThrowsWithMsg(DdlException.class, Load.LOAD_CSET_COLUMN,
                () -> Load.checkFlexiblePartialUpdate(cnCset, null, null, null));
        // A sort key that holds a value column is accepted: the BE checks each upsert row for the sort key columns.
        ExceptionChecker.expectThrowsNoException(() -> Load.checkFlexiblePartialUpdate(cnSortKey, null, null, null));
        ExceptionChecker.expectThrowsNoException(() -> Load.checkFlexiblePartialUpdate(cnPkSortKey, null, null, null));
    }

    // A schema change that rewrites a column installs a shadow column, which a load fills through a mapping, so no
    // row's column set names it: a flexible load is rejected until the schema change finishes.
    @Test
    public void testCheckFlexiblePartialUpdateDuringSchemaChange(@Mocked OlapTable cnShadow) {
        Column pk = new Column("pk", IntegerType.BIGINT, true, null, false, null, "");
        Column v = new Column("v", IntegerType.INT, false, null, true, null, "");
        Column shadowV = new Column(SchemaChangeHandler.SHADOW_NAME_PREFIX + "v", IntegerType.BIGINT, false, null,
                true, null, "");

        new Expectations() {
            {
                cnShadow.isCloudNativeTableOrMaterializedView();
                result = true;
                minTimes = 0;
                cnShadow.getKeysType();
                result = KeysType.PRIMARY_KEYS;
                minTimes = 0;
                cnShadow.getBaseSchema();
                result = Lists.newArrayList(pk, v);
                minTimes = 0;
                cnShadow.getFullSchema();
                result = Lists.newArrayList(pk, v, shadowV);
                minTimes = 0;
            }
        };

        ExceptionChecker.expectThrowsWithMsg(DdlException.class, "schema change is rewriting column 'v'",
                () -> Load.checkFlexiblePartialUpdate(cnShadow, null, null, null));
    }

    // A flexible row may omit any value column, so a vector index column with no valid default vector is rejected: a
    // new key omitting it would get an empty vector, which the vector index rejects at publish. A default that is a
    // valid vector for the index (dim elements) passes.
    @Test
    public void testCheckFlexiblePartialUpdateVectorIndex(@Mocked OlapTable cnNoDefault,
                                                          @Mocked OlapTable cnValidDefault) {
        Column pk = new Column("pk", IntegerType.BIGINT, true, null, false, null, "");
        Column v = new Column("v", IntegerType.INT, false, null, true, null, "");
        ArrayType vectorType = new ArrayType(FloatType.FLOAT);
        Column emb = new Column("emb", vectorType, false, null, false, null, "");
        Column embWithDefault = new Column("emb", vectorType, false, null, false,
                new ColumnDef.DefaultValueDef(true, new ArrayExpr(vectorType, Lists.newArrayList(
                        new FloatLiteral(0.6, FloatType.FLOAT), new FloatLiteral(0.8, FloatType.FLOAT)))), "");
        Index vectorIndex = new Index("vidx", Lists.newArrayList(ColumnId.create("emb")), IndexDef.IndexType.VECTOR,
                "", Map.of("dim", "2"));

        new Expectations() {
            {
                cnNoDefault.isCloudNativeTableOrMaterializedView();
                result = true;
                minTimes = 0;
                cnNoDefault.getKeysType();
                result = KeysType.PRIMARY_KEYS;
                minTimes = 0;
                cnNoDefault.getName();
                result = "t_vec";
                minTimes = 0;
                cnNoDefault.getBaseSchema();
                result = Lists.newArrayList(pk, emb);
                minTimes = 0;
                cnNoDefault.getIndexes();
                result = Lists.newArrayList(vectorIndex);
                minTimes = 0;
                cnNoDefault.getIdToColumn();
                result = Map.of(ColumnId.create("pk"), pk, ColumnId.create("emb"), emb);
                minTimes = 0;

                cnValidDefault.isCloudNativeTableOrMaterializedView();
                result = true;
                minTimes = 0;
                cnValidDefault.getKeysType();
                result = KeysType.PRIMARY_KEYS;
                minTimes = 0;
                cnValidDefault.getName();
                result = "t_vec_default";
                minTimes = 0;
                cnValidDefault.getBaseSchema();
                result = Lists.newArrayList(pk, embWithDefault, v);
                minTimes = 0;
                cnValidDefault.getIndexes();
                result = Lists.newArrayList(vectorIndex);
                minTimes = 0;
                cnValidDefault.getIdToColumn();
                result = Map.of(ColumnId.create("pk"), pk, ColumnId.create("emb"), embWithDefault);
                minTimes = 0;
            }
        };

        String rejected = "Flexible partial update is not supported on a table with a vector index column";
        ExceptionChecker.expectThrowsWithMsg(DdlException.class, rejected,
                () -> Load.checkFlexiblePartialUpdate(cnNoDefault, null, null, null));
        ExceptionChecker.expectThrowsNoException(
                () -> Load.checkFlexiblePartialUpdate(cnValidDefault, null, null, null));

        // A load whose __op is the constant delete writes no rows, so it skips this check, as a plain partial update
        // does.
        List<ImportColumnDesc> deleteByValue = Lists.newArrayList(new ImportColumnDesc("pk"),
                new ImportColumnDesc(Load.LOAD_OP_COLUMN, new IntLiteral(TOpType.DELETE.getValue())));
        ExceptionChecker.expectThrowsNoException(
                () -> Load.checkFlexiblePartialUpdate(cnNoDefault, null, deleteByValue, null));

        // No flexible row writes the vector column, so a mapping to it is refused, even with a valid default vector.
        // Naming it in the columns parameter only declares the source field, like the key of a row.
        List<ImportColumnDesc> mapsVector = Lists.newArrayList(new ImportColumnDesc("pk"), new ImportColumnDesc("src"),
                new ImportColumnDesc("emb", new SlotRef(null, "src")));
        ExceptionChecker.expectThrowsWithMsg(DdlException.class, "cannot write column 'emb' through a columns mapping",
                () -> Load.checkFlexiblePartialUpdate(cnValidDefault, null, mapsVector, null));
        // Nor can a mapping read it.
        List<ImportColumnDesc> readsVector = SqlParser.parseImportColumns("COLUMNS (pk, v = array_length(emb))",
                SqlModeHelper.MODE_DEFAULT).getColumns();
        ExceptionChecker.expectThrowsWithMsg(DdlException.class, "cannot read column 'emb'",
                () -> Load.checkFlexiblePartialUpdate(cnValidDefault, null, readsVector, null));
        List<ImportColumnDesc> namesVector = Lists.newArrayList(new ImportColumnDesc("pk"), new ImportColumnDesc("emb"));
        ExceptionChecker.expectThrowsNoException(
                () -> Load.checkFlexiblePartialUpdate(cnValidDefault, null, namesVector, null));
    }

    // A schema change that adds a vector index puts it on the shadow tablets before the table has it, so a flexible
    // load is refused until it finishes. A job that leaves the vector indexes as they are does not refuse the load.
    @Test
    public void testCheckNoVectorIndexBeingAdded(@Mocked OlapTable tbl, @Mocked LakeTableSchemaChangeJob addsVector,
                                                 @Mocked LakeTableSchemaChangeJob keepsVector,
                                                 @Mocked LakeTableSchemaChangeJob addsBitmap,
                                                 @Mocked LakeTableSchemaChangeJob noIndexChange,
                                                 @Mocked AlterJobV2 otherJob) {
        Index existing = new Index("vold", Lists.newArrayList(ColumnId.create("e1")), IndexDef.IndexType.VECTOR, "",
                Map.of("dim", "2"));
        Index added = new Index("vnew", Lists.newArrayList(ColumnId.create("e2")), IndexDef.IndexType.VECTOR, "",
                Map.of("dim", "2"));
        Index bitmap = new Index("bm", Lists.newArrayList(ColumnId.create("v")), IndexDef.IndexType.BITMAP, "");
        new Expectations() {
            {
                tbl.getIndexes();
                result = Lists.newArrayList(existing);
                minTimes = 0;
                addsVector.getIndexesAfterChange();
                result = Lists.newArrayList(existing, added);
                minTimes = 0;
                keepsVector.getIndexesAfterChange();
                result = Lists.newArrayList(existing);
                minTimes = 0;
                addsBitmap.getIndexesAfterChange();
                result = Lists.newArrayList(existing, bitmap);
                minTimes = 0;
                noIndexChange.getIndexesAfterChange();
                result = null;
                minTimes = 0;
            }
        };

        ExceptionChecker.expectThrowsWithMsg(DdlException.class, "vector index 'vnew' is being added",
                () -> Load.checkNoVectorIndexBeingAdded(tbl, Lists.newArrayList(keepsVector, addsVector)));
        ExceptionChecker.expectThrowsNoException(() -> Load.checkNoVectorIndexBeingAdded(tbl,
                Lists.newArrayList(keepsVector, addsBitmap, noIndexChange, otherJob)));
        ExceptionChecker.expectThrowsNoException(() -> Load.checkNoVectorIndexBeingAdded(tbl, Lists.newArrayList()));
    }

    // resolveFlexiblePartialUpdate either plans the flexible bit or fails the load; it never drops the bit.
    @Test
    public void testResolveFlexiblePartialUpdate(@Mocked OlapTable localTbl, @Mocked OlapTable cnValid)
            throws DdlException {
        Column pk = new Column("pk", IntegerType.BIGINT, true, null, false, null, "");
        Column v = new Column("v", IntegerType.INT, false, null, true, null, "");
        new Expectations() {
            {
                cnValid.isCloudNativeTableOrMaterializedView();
                result = true;
                minTimes = 0;
                cnValid.getKeysType();
                result = KeysType.PRIMARY_KEYS;
                minTimes = 0;
                cnValid.getBaseSchema();
                result = Lists.newArrayList(pk, v);
                minTimes = 0;
            }
        };
        List<ImportColumnDesc> plain = Lists.newArrayList(new ImportColumnDesc("pk"), new ImportColumnDesc("v"));
        Expr where = new SlotRef(null, "v");

        boolean saved = Config.enable_flexible_partial_update;
        try {
            for (boolean enabled : new boolean[] {false, true}) {
                Config.enable_flexible_partial_update = enabled;
                // Not requested: never flexible, whatever the config and the table.
                Assertions.assertFalse(Load.resolveFlexiblePartialUpdate(cnValid, false, null, plain, null));
                Assertions.assertFalse(Load.resolveFlexiblePartialUpdate(localTbl, false, "v", plain, where));
            }

            // The config is reported first, so a load that also has a columns list learns the feature is off.
            Config.enable_flexible_partial_update = false;
            ExceptionChecker.expectThrowsWithMsg(DdlException.class, "enable_flexible_partial_update",
                    () -> Load.resolveFlexiblePartialUpdate(cnValid, true, null, plain, null));

            Config.enable_flexible_partial_update = true;
            Assertions.assertTrue(Load.resolveFlexiblePartialUpdate(cnValid, true, null, null, null));
            Assertions.assertTrue(Load.resolveFlexiblePartialUpdate(cnValid, true, null, Lists.newArrayList(), null));
            ExceptionChecker.expectThrowsWithMsg(DdlException.class, "shared-data primary key",
                    () -> Load.resolveFlexiblePartialUpdate(localTbl, true, null, null, null));
            ExceptionChecker.expectThrowsWithMsg(DdlException.class, "merge_condition",
                    () -> Load.resolveFlexiblePartialUpdate(cnValid, true, "v", null, null));
            Assertions.assertTrue(Load.resolveFlexiblePartialUpdate(cnValid, true, null, plain, null));
            ExceptionChecker.expectThrowsWithMsg(DdlException.class, "where parameter",
                    () -> Load.resolveFlexiblePartialUpdate(cnValid, true, null, null, where));
        } finally {
            Config.enable_flexible_partial_update = saved;
        }
    }
}
