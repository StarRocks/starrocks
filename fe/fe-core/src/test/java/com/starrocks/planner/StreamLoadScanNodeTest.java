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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/test/java/org/apache/doris/planner/StreamLoadScanNodeTest.java

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package com.starrocks.planner;

import com.google.common.collect.Lists;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Function;
import com.starrocks.catalog.FunctionName;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.ScalarFunction;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.Table.TableType;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.DdlException;
import com.starrocks.common.StarRocksException;
import com.starrocks.load.Load;
import com.starrocks.load.streamload.StreamLoadInfo;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.AggregateType;
import com.starrocks.sql.ast.ImportColumnDesc;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.parser.AstBuilder;
import com.starrocks.sql.parser.ParsingException;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.thrift.TBrokerScanRangeParams;
import com.starrocks.thrift.TDescriptorTable;
import com.starrocks.thrift.TEnvelopeType;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.thrift.TFileFormatType;
import com.starrocks.thrift.TFileType;
import com.starrocks.thrift.TPartialUpdateMode;
import com.starrocks.thrift.TPlanNode;
import com.starrocks.thrift.TPrimitiveType;
import com.starrocks.thrift.TSlotDescriptor;
import com.starrocks.thrift.TStreamLoadPutRequest;
import com.starrocks.thrift.TTypeNode;
import com.starrocks.type.DecimalType;
import com.starrocks.type.HLLType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.TypeFactory;
import mockit.Expectations;
import mockit.Injectable;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertThrows;

public class StreamLoadScanNodeTest {
    @Mocked
    GlobalStateMgr globalStateMgr;

    @Injectable
    ConnectContext connectContext;

    @Injectable
    OlapTable dstTable;

    @BeforeEach
    public void setUp() {
        SqlParser sqlParser = new SqlParser(AstBuilder.getInstance());
        new MockUp<GlobalStateMgr>() {
            @Mock
            public SqlParser getSqlParser() {
                return sqlParser;
            }
        };
    }

    TStreamLoadPutRequest getBaseRequest() {
        TStreamLoadPutRequest request = new TStreamLoadPutRequest();
        request.setFileType(TFileType.FILE_STREAM);
        request.setFormatType(TFileFormatType.FORMAT_CSV_PLAIN);
        request.setColumnSeparator(",");
        request.setRowDelimiter("\n");
        return request;
    }

    List<Column> getBaseSchema() {
        List<Column> columns = Lists.newArrayList();

        Column k1 = new Column("k1", IntegerType.BIGINT);
        k1.setIsKey(true);
        k1.setIsAllowNull(false);
        columns.add(k1);

        Column k2 = new Column("k2", TypeFactory.createVarcharType(25));
        k2.setIsKey(true);
        k2.setIsAllowNull(true);
        columns.add(k2);

        Column v1 = new Column("v1", IntegerType.BIGINT);
        v1.setIsKey(false);
        v1.setIsAllowNull(true);
        v1.setAggregationType(AggregateType.SUM, false);

        columns.add(v1);

        Column v2 = new Column("v2", TypeFactory.createVarcharType(25));
        v2.setIsKey(false);
        v2.setAggregationType(AggregateType.REPLACE, false);
        v2.setIsAllowNull(false);
        columns.add(v2);

        return columns;
    }

    List<Column> getHllSchema() {
        List<Column> columns = Lists.newArrayList();

        Column k1 = new Column("k1", IntegerType.BIGINT);
        k1.setIsKey(true);
        k1.setIsAllowNull(false);
        columns.add(k1);

        Column v1 = new Column("v1", HLLType.HLL);
        v1.setIsKey(false);
        v1.setIsAllowNull(true);
        v1.setAggregationType(AggregateType.HLL_UNION, false);

        columns.add(v1);

        return columns;
    }

    List<Column> getDecimalSchema() {
        List<Column> columns = Lists.newArrayList();

        Column c0 = new Column("c0", DecimalType.DEFAULT_DECIMAL32);
        c0.setIsKey(false);
        columns.add(c0);

        Column c1 = new Column("c1", DecimalType.DEFAULT_DECIMAL64);
        c0.setIsKey(false);
        columns.add(c1);

        Column c2 = new Column("c2", DecimalType.DEFAULT_DECIMAL128);
        c0.setIsKey(false);
        columns.add(c2);

        return columns;
    }

    private StreamLoadScanNode getStreamLoadScanNode(TupleDescriptor dstDesc, TStreamLoadPutRequest request)
            throws StarRocksException {
        StreamLoadInfo streamLoadInfo = StreamLoadInfo.fromTStreamLoadPutRequest(request, null);
        StreamLoadScanNode scanNode =
                new StreamLoadScanNode(streamLoadInfo.getId(), new PlanNodeId(1), dstDesc, dstTable, streamLoadInfo);
        return scanNode;
    }

    @Test
    public void testNormal() throws StarRocksException {
        
        DescriptorTable descTbl = new DescriptorTable();

        List<Column> columns = getBaseSchema();
        TupleDescriptor dstDesc = descTbl.createTupleDescriptor("DstTableDesc");
        for (Column column : columns) {
            SlotDescriptor slot = descTbl.addSlotDescriptor(dstDesc);
            slot.setColumn(column);
            slot.setIsMaterialized(true);
            if (column.isAllowNull()) {
                slot.setIsNullable(true);
            } else {
                slot.setIsNullable(false);
            }
        }

        TStreamLoadPutRequest request = getBaseRequest();
        StreamLoadScanNode scanNode = getStreamLoadScanNode(dstDesc, request);
        new Expectations() {{
            dstTable.getBaseSchema();
            result = columns;
            dstTable.getFullSchema();
            result = columns;
            dstTable.getColumn("k1");
            result = columns.get(0);
            dstTable.getColumn("k2");
            result = columns.get(1);
            dstTable.getColumn("v1");
            result = columns.get(2);
            dstTable.getColumn("v2");
            result = columns.get(3);
        }};
        scanNode.init(descTbl);
        scanNode.finalizeStats();
        scanNode.getNodeExplainString("", TExplainLevel.NORMAL);
        TPlanNode planNode = new TPlanNode();
        scanNode.toThrift(planNode);
        Assertions.assertEquals(1, scanNode.getScanRangeLocations(0).size());
    }

    // Plan a JSON partial update scan of the base schema, flexible or not, the way StreamLoadPlanner does: no
    // backend is assigned, and the request carries the load's txn id.
    private TBrokerScanRangeParams planJsonPartialUpdateScan(boolean flexible) throws StarRocksException {
        DescriptorTable descTbl = new DescriptorTable();
        List<Column> columns = getBaseSchema();
        TupleDescriptor dstDesc = descTbl.createTupleDescriptor("DstTableDesc");
        for (Column column : columns) {
            SlotDescriptor slot = descTbl.addSlotDescriptor(dstDesc);
            slot.setColumn(column);
            slot.setIsMaterialized(true);
            slot.setIsNullable(column.isAllowNull());
        }

        TStreamLoadPutRequest request = getBaseRequest();
        request.setTxnId(1234);
        request.setFormatType(TFileFormatType.FORMAT_JSON);
        request.setPartial_update(true);
        request.setPartial_update_mode(TPartialUpdateMode.ROW_MODE);
        if (flexible) {
            request.setFlexible_partial_update(true);
        }
        StreamLoadScanNode scanNode = getStreamLoadScanNode(dstDesc, request);
        new Expectations() {{
            dstTable.getBaseSchema();
            minTimes = 0;
            result = columns;
            dstTable.getFullSchema();
            minTimes = 0;
            result = columns;
            dstTable.getColumn("k1");
            minTimes = 0;
            result = columns.get(0);
            dstTable.getColumn("k2");
            minTimes = 0;
            result = columns.get(1);
            dstTable.getColumn("v1");
            minTimes = 0;
            result = columns.get(2);
            dstTable.getColumn("v2");
            minTimes = 0;
            result = columns.get(3);
        }};
        scanNode.init(descTbl);
        scanNode.finalizeStats();
        Assertions.assertEquals(1, scanNode.getScanRangeLocations(0).size());
        return scanNode.getScanRangeLocations(0).get(0).getScan_range().getBroker_scan_range().getParams();
    }

    // A flexible scan tells the BE json scanner to fill the per-row column-set slot. With no backend assigned it
    // also carries the load's txn id: the scanner and the tablet writers share the column-set dictionary under it.
    @Test
    public void testFlexiblePartialUpdateScanParams() throws StarRocksException {
        TBrokerScanRangeParams flexibleParams = planJsonPartialUpdateScan(true);
        Assertions.assertTrue(flexibleParams.isFlexible_partial_update());
        Assertions.assertEquals(1234L, flexibleParams.getTxn_id());

        TBrokerScanRangeParams plainParams = planJsonPartialUpdateScan(false);
        Assertions.assertFalse(plainParams.isSetFlexible_partial_update());
        Assertions.assertFalse(plainParams.isSetTxn_id());
    }

    @Test
    public void testLostV2() {
        assertThrows(AnalysisException.class, () -> {
            
            DescriptorTable descTbl = new DescriptorTable();

            List<Column> columns = getBaseSchema();
            TupleDescriptor dstDesc = descTbl.createTupleDescriptor("DstTableDesc");
            for (Column column : columns) {
                SlotDescriptor slot = descTbl.addSlotDescriptor(dstDesc);
                slot.setColumn(column);
                slot.setIsMaterialized(true);
                if (column.isAllowNull()) {
                    slot.setIsNullable(true);
                } else {
                    slot.setIsNullable(false);
                }
            }

            TStreamLoadPutRequest request = getBaseRequest();
            request.setColumns("k1, k2, v1");
            StreamLoadInfo streamLoadInfo = StreamLoadInfo.fromTStreamLoadPutRequest(request, null);
            StreamLoadScanNode scanNode = getStreamLoadScanNode(dstDesc, request);

            scanNode.init(descTbl);
            scanNode.finalizeStats();
            scanNode.getNodeExplainString("", TExplainLevel.NORMAL);
            TPlanNode planNode = new TPlanNode();
            scanNode.toThrift(planNode);
        });
    }

    @Test
    public void testBadColumns(@Mocked GlobalStateMgr globalStateMgr) {
        assertThrows(ParsingException.class, () -> {
            
            DescriptorTable descTbl = new DescriptorTable();

            List<Column> columns = getBaseSchema();
            TupleDescriptor dstDesc = descTbl.createTupleDescriptor("DstTableDesc");
            for (Column column : columns) {
                SlotDescriptor slot = descTbl.addSlotDescriptor(dstDesc);
                slot.setColumn(column);
                slot.setIsMaterialized(true);
                if (column.isAllowNull()) {
                    slot.setIsNullable(true);
                } else {
                    slot.setIsNullable(false);
                }
            }

            TStreamLoadPutRequest request = getBaseRequest();
            request.setColumns("k1 k2 v1");
            StreamLoadInfo streamLoadInfo = StreamLoadInfo.fromTStreamLoadPutRequest(request, null);
            StreamLoadScanNode scanNode = getStreamLoadScanNode(dstDesc, request);

            scanNode.init(descTbl);
            scanNode.finalizeStats();
            scanNode.getNodeExplainString("", TExplainLevel.NORMAL);
            TPlanNode planNode = new TPlanNode();
            scanNode.toThrift(planNode);
        });
    }

    @Test
    public void testColumnsNormal() throws StarRocksException, StarRocksException {
        
        DescriptorTable descTbl = new DescriptorTable();

        List<Column> columns = getBaseSchema();
        TupleDescriptor dstDesc = descTbl.createTupleDescriptor("DstTableDesc");
        for (Column column : columns) {
            SlotDescriptor slot = descTbl.addSlotDescriptor(dstDesc);
            slot.setColumn(column);
            slot.setIsMaterialized(true);
            if (column.isAllowNull()) {
                slot.setIsNullable(true);
            } else {
                slot.setIsNullable(false);
            }
        }

        new Expectations() {
            {
                dstTable.getColumn("k1");
                result = columns.stream().filter(c -> c.getName().equals("k1")).findFirst().get();

                dstTable.getColumn("k2");
                result = columns.stream().filter(c -> c.getName().equals("k2")).findFirst().get();

                dstTable.getColumn("v1");
                result = columns.stream().filter(c -> c.getName().equals("v1")).findFirst().get();

                dstTable.getColumn("v2");
                result = columns.stream().filter(c -> c.getName().equals("v2")).findFirst().get();
            }
        };

        TStreamLoadPutRequest request = getBaseRequest();
        request.setColumns("k1,k2,v1, v2=k2");
        StreamLoadInfo streamLoadInfo = StreamLoadInfo.fromTStreamLoadPutRequest(request, null);
        StreamLoadScanNode scanNode = getStreamLoadScanNode(dstDesc, request);
        scanNode.init(descTbl);
        scanNode.finalizeStats();
        scanNode.getNodeExplainString("", TExplainLevel.NORMAL);
        TPlanNode planNode = new TPlanNode();
        scanNode.toThrift(planNode);
    }

    @Test
    public void testSetColumnOfDecimal() {
        
        DescriptorTable descTbl = new DescriptorTable();
        List<Column> columns = getDecimalSchema();

        TupleDescriptor dstDesc = descTbl.createTupleDescriptor("DstTableDesc");
        for (Column column : columns) {
            SlotDescriptor slot = descTbl.addSlotDescriptor(dstDesc);
            slot.setColumn(column);
            slot.setIsMaterialized(true);
            if (column.isAllowNull()) {
                slot.setIsNullable(true);
            } else {
                slot.setIsNullable(false);
            }
        }
        TDescriptorTable tableDesc = descTbl.toThrift();
        TSlotDescriptor slotDesc = tableDesc.getSlotDescriptors().get(2);
        TTypeNode typeNode = slotDesc.slotType.getTypes().get(0);
        Assertions.assertTrue(typeNode.isSetScalar_type());
        Assertions.assertEquals(typeNode.scalar_type.type, TPrimitiveType.DECIMAL128);
        Assertions.assertEquals(typeNode.scalar_type.precision, 38);
        Assertions.assertEquals(typeNode.scalar_type.scale, 9);
    }

    @Test
    public void testHllColumnsNormal() throws StarRocksException {
        
        DescriptorTable descTbl = new DescriptorTable();

        List<Column> columns = getHllSchema();
        TupleDescriptor dstDesc = descTbl.createTupleDescriptor("DstTableDesc");
        for (Column column : columns) {
            SlotDescriptor slot = descTbl.addSlotDescriptor(dstDesc);
            slot.setColumn(column);
            slot.setIsMaterialized(true);
            if (column.isAllowNull()) {
                slot.setIsNullable(true);
            } else {
                slot.setIsNullable(false);
            }
        }

        new Expectations() {{
            globalStateMgr.getFunction((Function) any, (Function.CompareMode) any);
            result = new ScalarFunction(new FunctionName(FunctionSet.HLL_HASH), Lists.newArrayList(), IntegerType.BIGINT,
                    false);
        }};

        new Expectations() {
            {
                dstTable.getColumn("k1");
                result = columns.stream().filter(c -> c.getName().equals("k1")).findFirst().get();

                dstTable.getColumn("k2");
                result = null;

                dstTable.getColumn("v1");
                result = columns.stream().filter(c -> c.getName().equals("v1")).findFirst().get();
            }
        };

        TStreamLoadPutRequest request = getBaseRequest();
        request.setFileType(TFileType.FILE_STREAM);
        request.setColumns("k1,k2, v1=" + FunctionSet.HLL_HASH + "(k2)");
        StreamLoadInfo streamLoadInfo = StreamLoadInfo.fromTStreamLoadPutRequest(request, null);
        StreamLoadScanNode scanNode = getStreamLoadScanNode(dstDesc, request);

        scanNode.init(descTbl);
        scanNode.finalizeStats();
        scanNode.getNodeExplainString("", TExplainLevel.NORMAL);
        TPlanNode planNode = new TPlanNode();
        scanNode.toThrift(planNode);
    }

    @Test
    public void testHllColumnsWithDeserialize() throws StarRocksException {

        DescriptorTable descTbl = new DescriptorTable();

        List<Column> columns = getHllSchema();
        TupleDescriptor dstDesc = descTbl.createTupleDescriptor("DstTableDesc");
        for (Column column : columns) {
            SlotDescriptor slot = descTbl.addSlotDescriptor(dstDesc);
            slot.setColumn(column);
            slot.setIsMaterialized(true);
            if (column.isAllowNull()) {
                slot.setIsNullable(true);
            } else {
                slot.setIsNullable(false);
            }
        }

        new Expectations() {{
            globalStateMgr.getFunction((Function) any, (Function.CompareMode) any);
            result = new ScalarFunction(new FunctionName(FunctionSet.HLL_DESERIALIZE), Lists.newArrayList(),
                    IntegerType.BIGINT, false);
        }};

        new Expectations() {
            {
                dstTable.getColumn("k1");
                result = columns.stream().filter(c -> c.getName().equals("k1")).findFirst().get();

                dstTable.getColumn("k2");
                result = null;

                dstTable.getColumn("v1");
                result = columns.stream().filter(c -> c.getName().equals("v1")).findFirst().get();
            }
        };

        TStreamLoadPutRequest request = getBaseRequest();
        request.setFileType(TFileType.FILE_STREAM);
        request.setColumns("k1,k2, v1=" + FunctionSet.HLL_DESERIALIZE + "(k2)");
        StreamLoadInfo streamLoadInfo = StreamLoadInfo.fromTStreamLoadPutRequest(request, null);
        StreamLoadScanNode scanNode = getStreamLoadScanNode(dstDesc, request);

        scanNode.init(descTbl);
        scanNode.finalizeStats();
        scanNode.getNodeExplainString("", TExplainLevel.NORMAL);
        TPlanNode planNode = new TPlanNode();
        scanNode.toThrift(planNode);
    }

    @Test
    public void testHllColumnsNoFunctionExpr() {
        assertThrows(StarRocksException.class, () -> {
            DescriptorTable descTbl = new DescriptorTable();

            List<Column> columns = getHllSchema();
            TupleDescriptor dstDesc = descTbl.createTupleDescriptor("DstTableDesc");
            for (Column column : columns) {
                SlotDescriptor slot = descTbl.addSlotDescriptor(dstDesc);
                slot.setColumn(column);
                slot.setIsMaterialized(true);
                if (column.isAllowNull()) {
                    slot.setIsNullable(true);
                } else {
                    slot.setIsNullable(false);
                }
            }

            new Expectations() {
                {
                    dstTable.getColumn("k1");
                    result = columns.stream().filter(c -> c.getName().equals("k1")).findFirst().get();

                    dstTable.getColumn("v1");
                    result = columns.stream().filter(c -> c.getName().equals("v1")).findFirst().get();
                }
            };

            TStreamLoadPutRequest request = getBaseRequest();
            request.setFileType(TFileType.FILE_STREAM);
            request.setColumns("k1, v1");
            StreamLoadScanNode scanNode = getStreamLoadScanNode(dstDesc, request);

            scanNode.init(descTbl);
            scanNode.finalizeStats();
        });
    }

    @Test
    public void testHllColumnsWrongFunction() {
        assertThrows(StarRocksException.class, () -> {
            DescriptorTable descTbl = new DescriptorTable();

            List<Column> columns = getHllSchema();
            TupleDescriptor dstDesc = descTbl.createTupleDescriptor("DstTableDesc");
            for (Column column : columns) {
                SlotDescriptor slot = descTbl.addSlotDescriptor(dstDesc);
                slot.setColumn(column);
                slot.setIsMaterialized(true);
                if (column.isAllowNull()) {
                    slot.setIsNullable(true);
                } else {
                    slot.setIsNullable(false);
                }
            }

            new Expectations() {{
                globalStateMgr.getFunction((Function) any, (Function.CompareMode) any);
                result = new ScalarFunction(new FunctionName("upper"), Lists.newArrayList(), IntegerType.BIGINT, false);
                minTimes = 0;
            }};

            new Expectations() {
                {
                    dstTable.getColumn("k1");
                    result = columns.stream().filter(c -> c.getName().equals("k1")).findFirst().get();

                    dstTable.getColumn("k2");
                    result = null;

                    dstTable.getColumn("v1");
                    result = columns.stream().filter(c -> c.getName().equals("v1")).findFirst().get();
                }
            };

            TStreamLoadPutRequest request = getBaseRequest();
            request.setFileType(TFileType.FILE_STREAM);
            request.setColumns("k1,k2, v1=upper(k2)");
            StreamLoadScanNode scanNode = getStreamLoadScanNode(dstDesc, request);

            scanNode.init(descTbl);
            scanNode.finalizeStats();
        });
    }

    @Test
    public void testHllColumnsNoHllHash() {
        assertThrows(StarRocksException.class, () -> {
            
            DescriptorTable descTbl = new DescriptorTable();

            List<Column> columns = getHllSchema();
            TupleDescriptor dstDesc = descTbl.createTupleDescriptor("DstTableDesc");
            for (Column column : columns) {
                SlotDescriptor slot = descTbl.addSlotDescriptor(dstDesc);
                slot.setColumn(column);
                slot.setIsMaterialized(true);
                if (column.isAllowNull()) {
                    slot.setIsNullable(true);
                } else {
                    slot.setIsNullable(false);
                }
            }

            new Expectations() {
                {
                    globalStateMgr.getFunction((Function) any, (Function.CompareMode) any);
                    result = new ScalarFunction(new FunctionName("hll_hash1"), Lists.newArrayList(), IntegerType.BIGINT, false);
                    minTimes = 0;
                }
            };

            new Expectations() {
                {
                    dstTable.getColumn("k1");
                    result = columns.stream().filter(c -> c.getName().equals("k1")).findFirst().get();
                    minTimes = 0;

                    dstTable.getColumn("k2");
                    result = null;
                    minTimes = 0;

                    dstTable.getColumn("v1");
                    result = columns.stream().filter(c -> c.getName().equals("v1")).findFirst().get();
                    minTimes = 0;
                }
            };

            TStreamLoadPutRequest request = getBaseRequest();
            request.setFileType(TFileType.FILE_LOCAL);
            request.setColumns("k1,k2, v1=hll_hash1(k2)");
            StreamLoadInfo streamLoadInfo = StreamLoadInfo.fromTStreamLoadPutRequest(request, null);
            StreamLoadScanNode scanNode = getStreamLoadScanNode(dstDesc, request);

            scanNode.init(descTbl);
            scanNode.finalizeStats();
            scanNode.getNodeExplainString("", TExplainLevel.NORMAL);
            TPlanNode planNode = new TPlanNode();
            scanNode.toThrift(planNode);
        });
    }

    @Test
    public void testHllColumnsFail() {
        assertThrows(StarRocksException.class, () -> {
            
            DescriptorTable descTbl = new DescriptorTable();

            List<Column> columns = getHllSchema();
            TupleDescriptor dstDesc = descTbl.createTupleDescriptor("DstTableDesc");
            for (Column column : columns) {
                SlotDescriptor slot = descTbl.addSlotDescriptor(dstDesc);
                slot.setColumn(column);
                slot.setIsMaterialized(true);
                if (column.isAllowNull()) {
                    slot.setIsNullable(true);
                } else {
                    slot.setIsNullable(false);
                }
            }

            TStreamLoadPutRequest request = getBaseRequest();
            request.setFileType(TFileType.FILE_LOCAL);
            request.setColumns("k1,k2, v1=k2");
            StreamLoadScanNode scanNode = getStreamLoadScanNode(dstDesc, request);

            scanNode.init(descTbl);
            scanNode.finalizeStats();
            scanNode.getNodeExplainString("", TExplainLevel.NORMAL);
            TPlanNode planNode = new TPlanNode();
            scanNode.toThrift(planNode);
        });
    }

    @Test
    public void testUnsupportedFType() {
        assertThrows(StarRocksException.class, () -> {
            
            DescriptorTable descTbl = new DescriptorTable();

            List<Column> columns = getBaseSchema();
            TupleDescriptor dstDesc = descTbl.createTupleDescriptor("DstTableDesc");
            for (Column column : columns) {
                SlotDescriptor slot = descTbl.addSlotDescriptor(dstDesc);
                slot.setColumn(column);
                slot.setIsMaterialized(true);
                if (column.isAllowNull()) {
                    slot.setIsNullable(true);
                } else {
                    slot.setIsNullable(false);
                }
            }

            TStreamLoadPutRequest request = getBaseRequest();
            request.setFileType(TFileType.FILE_BROKER);
            request.setColumns("k1,k2,v1, v2=k2");
            StreamLoadScanNode scanNode = getStreamLoadScanNode(dstDesc, request);

            scanNode.init(descTbl);
            scanNode.finalizeStats();
            scanNode.getNodeExplainString("", TExplainLevel.NORMAL);
            TPlanNode planNode = new TPlanNode();
            scanNode.toThrift(planNode);
        });
    }

    @Test
    public void testColumnsUnknownRef() {
        assertThrows(StarRocksException.class, () -> {
            
            DescriptorTable descTbl = new DescriptorTable();

            List<Column> columns = getBaseSchema();
            TupleDescriptor dstDesc = descTbl.createTupleDescriptor("DstTableDesc");
            for (Column column : columns) {
                SlotDescriptor slot = descTbl.addSlotDescriptor(dstDesc);
                slot.setColumn(column);
                slot.setIsMaterialized(true);
                if (column.isAllowNull()) {
                    slot.setIsNullable(true);
                } else {
                    slot.setIsNullable(false);
                }
            }

            new Expectations() {
                {
                    dstTable.getColumn("k1");
                    result = columns.stream().filter(c -> c.getName().equals("k1")).findFirst().get();
                    minTimes = 0;

                    dstTable.getColumn("k2");
                    result = columns.stream().filter(c -> c.getName().equals("k2")).findFirst().get();
                    minTimes = 0;

                    dstTable.getColumn("v1");
                    result = columns.stream().filter(c -> c.getName().equals("v1")).findFirst().get();
                    minTimes = 0;

                    dstTable.getColumn("v2");
                    result = columns.stream().filter(c -> c.getName().equals("v2")).findFirst().get();
                    minTimes = 0;
                }
            };

            TStreamLoadPutRequest request = getBaseRequest();
            request.setColumns("k1,k2,v1, v2=k3");
            StreamLoadScanNode scanNode = getStreamLoadScanNode(dstDesc, request);

            scanNode.init(descTbl);
            scanNode.finalizeStats();
            scanNode.getNodeExplainString("", TExplainLevel.NORMAL);
            TPlanNode planNode = new TPlanNode();
            scanNode.toThrift(planNode);
        });
    }

    @Test
    public void testWhereNormal() throws StarRocksException, StarRocksException {
        
        DescriptorTable descTbl = new DescriptorTable();

        List<Column> columns = getBaseSchema();
        TupleDescriptor dstDesc = descTbl.createTupleDescriptor("DstTableDesc");
        for (Column column : columns) {
            SlotDescriptor slot = descTbl.addSlotDescriptor(dstDesc);
            slot.setColumn(column);
            slot.setIsMaterialized(true);
            if (column.isAllowNull()) {
                slot.setIsNullable(true);
            } else {
                slot.setIsNullable(false);
            }
        }

        new Expectations() {
            {
                dstTable.getColumn("k1");
                result = columns.stream().filter(c -> c.getName().equals("k1")).findFirst().get();
                minTimes = 0;

                dstTable.getColumn("k2");
                result = columns.stream().filter(c -> c.getName().equals("k2")).findFirst().get();
                minTimes = 0;

                dstTable.getColumn("v1");
                result = columns.stream().filter(c -> c.getName().equals("v1")).findFirst().get();
                minTimes = 0;

                dstTable.getColumn("v2");
                result = columns.stream().filter(c -> c.getName().equals("v2")).findFirst().get();
                minTimes = 0;
            }
        };

        TStreamLoadPutRequest request = getBaseRequest();
        request.setColumns("k1,k2,v1, v2=k1");
        request.setWhere("k1 = 1");
        StreamLoadScanNode scanNode = getStreamLoadScanNode(dstDesc, request);

        scanNode.init(descTbl);
        scanNode.finalizeStats();
        scanNode.getNodeExplainString("", TExplainLevel.NORMAL);
        TPlanNode planNode = new TPlanNode();
        scanNode.toThrift(planNode);
    }

    @Test
    public void testWhereBad() {
        assertThrows(ParsingException.class, () -> {
            
            DescriptorTable descTbl = new DescriptorTable();

            List<Column> columns = getBaseSchema();
            TupleDescriptor dstDesc = descTbl.createTupleDescriptor("DstTableDesc");
            for (Column column : columns) {
                SlotDescriptor slot = descTbl.addSlotDescriptor(dstDesc);
                slot.setColumn(column);
                slot.setIsMaterialized(true);
                if (column.isAllowNull()) {
                    slot.setIsNullable(true);
                } else {
                    slot.setIsNullable(false);
                }
            }

            new Expectations() {
                {
                    dstTable.getColumn("k1");
                    result = columns.stream().filter(c -> c.getName().equals("k1")).findFirst().get();
                    minTimes = 0;

                    dstTable.getColumn("k2");
                    result = columns.stream().filter(c -> c.getName().equals("k2")).findFirst().get();
                    minTimes = 0;

                    dstTable.getColumn("v1");
                    result = columns.stream().filter(c -> c.getName().equals("v1")).findFirst().get();
                    minTimes = 0;

                    dstTable.getColumn("v2");
                    result = columns.stream().filter(c -> c.getName().equals("v2")).findFirst().get();
                    minTimes = 0;
                }
            };

            TStreamLoadPutRequest request = getBaseRequest();
            request.setColumns("k1,k2,v1, v2=k2");
            request.setWhere("k1   1");
            StreamLoadInfo streamLoadInfo = StreamLoadInfo.fromTStreamLoadPutRequest(request, null);
            StreamLoadScanNode scanNode =
                    new StreamLoadScanNode(streamLoadInfo.getId(), new PlanNodeId(1), dstDesc, dstTable,
                            streamLoadInfo);

            scanNode.init(descTbl);
            scanNode.finalizeStats();
            scanNode.getNodeExplainString("", TExplainLevel.NORMAL);
            TPlanNode planNode = new TPlanNode();
            scanNode.toThrift(planNode);
        });
    }

    @Test
    public void testWhereUnknownRef() {
        assertThrows(StarRocksException.class, () -> {
            
            DescriptorTable descTbl = new DescriptorTable();

            List<Column> columns = getBaseSchema();
            TupleDescriptor dstDesc = descTbl.createTupleDescriptor("DstTableDesc");
            for (Column column : columns) {
                SlotDescriptor slot = descTbl.addSlotDescriptor(dstDesc);
                slot.setColumn(column);
                slot.setIsMaterialized(true);
                if (column.isAllowNull()) {
                    slot.setIsNullable(true);
                } else {
                    slot.setIsNullable(false);
                }
            }

            new Expectations() {
                {
                    dstTable.getColumn("k1");
                    result = columns.stream().filter(c -> c.getName().equals("k1")).findFirst().get();
                    minTimes = 0;

                    dstTable.getColumn("k2");
                    result = columns.stream().filter(c -> c.getName().equals("k2")).findFirst().get();
                    minTimes = 0;

                    dstTable.getColumn("v1");
                    result = columns.stream().filter(c -> c.getName().equals("v1")).findFirst().get();
                    minTimes = 0;

                    dstTable.getColumn("v2");
                    result = columns.stream().filter(c -> c.getName().equals("v2")).findFirst().get();
                    minTimes = 0;
                }
            };

            TStreamLoadPutRequest request = getBaseRequest();
            request.setColumns("k1,k2,v1, v2=k1");
            request.setWhere("k5 = 1");
            StreamLoadScanNode scanNode = getStreamLoadScanNode(dstDesc, request);

            scanNode.init(descTbl);
            scanNode.finalizeStats();
            scanNode.getNodeExplainString("", TExplainLevel.NORMAL);
            TPlanNode planNode = new TPlanNode();
            scanNode.toThrift(planNode);
        });
    }

    @Test
    public void testWhereNotBool() {
        assertThrows(StarRocksException.class, () -> {
            
            DescriptorTable descTbl = new DescriptorTable();

            List<Column> columns = getBaseSchema();
            TupleDescriptor dstDesc = descTbl.createTupleDescriptor("DstTableDesc");
            for (Column column : columns) {
                SlotDescriptor slot = descTbl.addSlotDescriptor(dstDesc);
                slot.setColumn(column);
                slot.setIsMaterialized(true);
                if (column.isAllowNull()) {
                    slot.setIsNullable(true);
                } else {
                    slot.setIsNullable(false);
                }
            }

            TStreamLoadPutRequest request = getBaseRequest();
            request.setColumns("k1,k2,v1,v2");
            request.setWhere("k1 + v1");
            StreamLoadScanNode scanNode = getStreamLoadScanNode(dstDesc, request);

            new Expectations() {
                {
                    dstTable.getBaseSchema();
                    result = columns;
                    dstTable.getFullSchema();
                    result = columns;
                    dstTable.getColumn("k1");
                    result = columns.get(0);
                    dstTable.getColumn("k2");
                    result = columns.get(1);
                    dstTable.getColumn("v1");
                    result = columns.get(2);
                    dstTable.getColumn("v2");
                    result = columns.get(3);
                }
            };

            new Expectations() {
                {
                    globalStateMgr.getFunction((Function) any, (Function.CompareMode) any);
                    result = new ScalarFunction(new FunctionName(FunctionSet.ADD), Lists.newArrayList(), IntegerType.BIGINT,
                            false);
                }
            };

            scanNode.init(descTbl);
            scanNode.finalizeStats();
            scanNode.getNodeExplainString("", TExplainLevel.NORMAL);
            TPlanNode planNode = new TPlanNode();
            scanNode.toThrift(planNode);
        });
    }

    @Test
    public void testEnvelopeDebeziumRequiresPrimaryKeyTable() throws StarRocksException {
        DescriptorTable descTbl = new DescriptorTable();
        TupleDescriptor dstDesc = descTbl.createTupleDescriptor("DstTableDesc");

        TStreamLoadPutRequest request = getBaseRequest();
        request.setFormatType(TFileFormatType.FORMAT_JSON);
        request.setEnvelope(TEnvelopeType.DEBEZIUM);

        StreamLoadScanNode scanNode = getStreamLoadScanNode(dstDesc, request);
        new Expectations() {{
            dstTable.getKeysType();
            result = KeysType.DUP_KEYS;
        }};
        assertThrows(StarRocksException.class, () -> scanNode.init(descTbl),
                "envelope=debezium is only supported on PRIMARY KEY tables");
    }

    @Test
    public void testLoadInitColumnsMappingColumnNotExist() {
        assertThrows(DdlException.class, () -> {
            List<Column> columns = Lists.newArrayList();
            columns.add(new Column("c1", IntegerType.INT, true, null, false, null, ""));
            columns.add(new Column("c2", TypeFactory.createVarcharType(10), true, null, false, null, ""));
            Table table = new Table(1L, "table0", TableType.OLAP, columns);
            List<ImportColumnDesc> columnExprs = Lists.newArrayList();
            columnExprs.add(new ImportColumnDesc("c3", new FunctionCallExpr("func", Lists.newArrayList())));
            Load.initColumns(table, columnExprs, null, null, null, null, null, null, true, false, Lists.newArrayList(),
                    false, false, null);
        });
    }
}
