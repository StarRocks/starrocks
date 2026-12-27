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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/test/java/org/apache/doris/planner/StreamLoadPlannerTest.java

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
import com.starrocks.catalog.Database;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.ExceptionChecker;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.load.routineload.KafkaRoutineLoadJob;
import com.starrocks.load.routineload.RoutineLoadJob;
import com.starrocks.load.streamload.StreamLoadInfo;
import com.starrocks.load.streamload.StreamLoadKvParams;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.ast.ImportColumnsStmt;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.ast.expression.CompoundPredicate;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.thrift.TCompressionType;
import com.starrocks.thrift.TFileFormatType;
import com.starrocks.thrift.TFileType;
import com.starrocks.thrift.TPartialUpdateMode;
import com.starrocks.thrift.TStreamLoadPutRequest;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.type.IntegerType;
import com.starrocks.utframe.UtFrameUtils;
import com.starrocks.warehouse.cngroup.CRAcquireContext;
import mockit.Expectations;
import mockit.Injectable;
import mockit.Mocked;
import mockit.Verifications;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

import static com.starrocks.load.streamload.StreamLoadHttpHeader.HTTP_PARTIAL_UPDATE_MODE;

public class StreamLoadPlannerTest {
    @Injectable
    Database db;

    @Injectable
    OlapTable destTable;

    @Mocked
    StreamLoadScanNode scanNode;

    @Mocked
    OlapTableSink sink;

    @Mocked
    Partition partition;

    @BeforeEach
    public void before() {
        UtFrameUtils.mockInitWarehouseEnv();
    }

    @Test
    public void testNormalPlan() throws StarRocksException {
        List<Column> columns = Lists.newArrayList();
        Column c1 = new Column("c1", IntegerType.BIGINT, false);
        columns.add(c1);
        Column c2 = new Column("c2", IntegerType.BIGINT, true);
        columns.add(c2);
        new Expectations() {
            {
                destTable.getBaseSchema();
                minTimes = 0;
                result = columns;
                destTable.getPartitions();
                minTimes = 0;
                result = Arrays.asList(partition);
                scanNode.getChildren();
                minTimes = 0;
                result = Lists.newArrayList();
                scanNode.getId();
                minTimes = 0;
                result = new PlanNodeId(5);
                partition.getId();
                minTimes = 0;
                result = 0;
            }
        };
        TStreamLoadPutRequest request = new TStreamLoadPutRequest();
        request.setTxnId(1);
        request.setLoadId(new TUniqueId(2, 3));
        request.setFileType(TFileType.FILE_STREAM);
        request.setFormatType(TFileFormatType.FORMAT_CSV_PLAIN);
        request.setLoad_dop(2);
        request.setPayload_compression_type("LZ4_FRAME");
        StreamLoadInfo streamLoadInfo = StreamLoadInfo.fromTStreamLoadPutRequest(request, db);
        StreamLoadPlanner planner = new StreamLoadPlanner(new ConnectContext(), db, destTable, streamLoadInfo);
        planner.plan(streamLoadInfo.getId());
        Assertions.assertEquals(TCompressionType.LZ4_FRAME, streamLoadInfo.getPayloadCompressionType());
    }

    @Test
    public void testPartialUpdatePlan() throws StarRocksException {
        List<Column> columns = Lists.newArrayList();
        Column c1 = new Column("c1", IntegerType.BIGINT, false);
        columns.add(c1);
        Column c2 = new Column("c2", IntegerType.BIGINT, true);
        columns.add(c2);
        new Expectations() {
            {
                destTable.getKeysType();
                minTimes = 0;
                result = KeysType.PRIMARY_KEYS;
                destTable.getBaseSchema();
                minTimes = 0;
                result = columns;
                destTable.getPartitions();
                minTimes = 0;
                result = Arrays.asList(partition);
                scanNode.getChildren();
                minTimes = 0;
                result = Lists.newArrayList();
                scanNode.getId();
                minTimes = 0;
                result = new PlanNodeId(5);
                partition.getId();
                minTimes = 0;
                result = 0;
            }
        };
        TStreamLoadPutRequest request = new TStreamLoadPutRequest();
        request.setTxnId(1);
        request.setLoadId(new TUniqueId(2, 3));
        request.setFileType(TFileType.FILE_STREAM);
        request.setFormatType(TFileFormatType.FORMAT_CSV_PLAIN);
        request.setPartial_update(true);
        request.setColumns("c1");
        StreamLoadInfo streamLoadInfo = StreamLoadInfo.fromTStreamLoadPutRequest(request, db);
        StreamLoadPlanner planner = new StreamLoadPlanner(new ConnectContext(), db, destTable, streamLoadInfo);
        planner.plan(streamLoadInfo.getId());
    }

    @Test
    public void testPartialUpdateMode() throws StarRocksException {
        StreamLoadKvParams param = new StreamLoadKvParams(
                Collections.singletonMap(HTTP_PARTIAL_UPDATE_MODE, "column"));
        TUniqueId loadId = UUIDUtil.genTUniqueId();
        StreamLoadInfo.fromHttpStreamLoadRequest(loadId, 100, Optional.of(100), param,
                CRAcquireContext.of(WarehouseManager.DEFAULT_WAREHOUSE_NAME));
        RoutineLoadJob routineLoadJob = new KafkaRoutineLoadJob();
        StreamLoadInfo.fromRoutineLoadJob(routineLoadJob);
    }

    private TStreamLoadPutRequest flexibleRequest() {
        TStreamLoadPutRequest request = new TStreamLoadPutRequest();
        request.setTxnId(1);
        request.setLoadId(new TUniqueId(2, 3));
        request.setFileType(TFileType.FILE_STREAM);
        request.setFormatType(TFileFormatType.FORMAT_JSON);
        request.setPartial_update(true);
        request.setPartial_update_mode(TPartialUpdateMode.ROW_MODE);
        request.setFlexible_partial_update(true);
        return request;
    }

    // A flexible request on a shared-data primary key table is planned as one: the sink is told so.
    @Test
    public void testFlexiblePartialUpdatePlan() throws StarRocksException {
        List<Column> columns = Lists.newArrayList();
        columns.add(new Column("c1", IntegerType.BIGINT, false));
        columns.add(new Column("c2", IntegerType.BIGINT, true));
        new Expectations() {
            {
                destTable.isCloudNativeTableOrMaterializedView();
                minTimes = 0;
                result = true;
                destTable.getKeysType();
                minTimes = 0;
                result = KeysType.PRIMARY_KEYS;
                destTable.getBaseSchema();
                minTimes = 0;
                result = columns;
                destTable.getPartitions();
                minTimes = 0;
                result = Arrays.asList(partition);
                scanNode.getChildren();
                minTimes = 0;
                result = Lists.newArrayList();
                scanNode.getId();
                minTimes = 0;
                result = new PlanNodeId(5);
                partition.getId();
                minTimes = 0;
                result = 0;
            }
        };
        boolean saved = Config.enable_flexible_partial_update;
        Config.enable_flexible_partial_update = true;
        try {
            StreamLoadInfo streamLoadInfo = StreamLoadInfo.fromTStreamLoadPutRequest(flexibleRequest(), db);
            Assertions.assertTrue(streamLoadInfo.isFlexiblePartialUpdate());
            StreamLoadPlanner planner = new StreamLoadPlanner(new ConnectContext(), db, destTable, streamLoadInfo);
            planner.plan(streamLoadInfo.getId());
            new Verifications() {
                {
                    sink.setFlexiblePartialUpdate(true);
                    times = 1;
                }
            };
        } finally {
            Config.enable_flexible_partial_update = saved;
        }
    }

    // With the feature off (the default) a flexible request fails, naming the config, instead of being planned
    // as a plain partial update.
    @Test
    public void testFlexiblePartialUpdateRejectedWhenDisabled() throws StarRocksException {
        List<Column> columns = Lists.newArrayList();
        columns.add(new Column("c1", IntegerType.BIGINT, false));
        columns.add(new Column("c2", IntegerType.BIGINT, true));
        new Expectations() {
            {
                destTable.isCloudNativeTableOrMaterializedView();
                minTimes = 0;
                result = true;
                destTable.getKeysType();
                minTimes = 0;
                result = KeysType.PRIMARY_KEYS;
                destTable.getBaseSchema();
                minTimes = 0;
                result = columns;
            }
        };
        StreamLoadInfo streamLoadInfo = StreamLoadInfo.fromTStreamLoadPutRequest(flexibleRequest(), db);
        StreamLoadPlanner planner = new StreamLoadPlanner(new ConnectContext(), db, destTable, streamLoadInfo);
        boolean saved = Config.enable_flexible_partial_update;
        Config.enable_flexible_partial_update = false;
        try {
            ExceptionChecker.expectThrowsWithMsg(DdlException.class, "enable_flexible_partial_update",
                    () -> planner.plan(streamLoadInfo.getId()));
        } finally {
            Config.enable_flexible_partial_update = saved;
        }
    }

    // A flexible request may carry a columns list, which adds source fields and mappings to the columns a row takes
    // from its JSON keys, but no filter.
    @Test
    public void testFlexiblePartialUpdateTakesColumnsRejectsWhere() throws StarRocksException {
        List<Column> columns = Lists.newArrayList();
        columns.add(new Column("c1", IntegerType.BIGINT, false));
        columns.add(new Column("c2", IntegerType.BIGINT, true));
        new Expectations() {
            {
                destTable.isCloudNativeTableOrMaterializedView();
                minTimes = 0;
                result = true;
                destTable.getKeysType();
                minTimes = 0;
                result = KeysType.PRIMARY_KEYS;
                destTable.getBaseSchema();
                minTimes = 0;
                result = columns;
                destTable.getPartitions();
                minTimes = 0;
                result = Arrays.asList(partition);
                scanNode.getChildren();
                minTimes = 0;
                result = Lists.newArrayList();
                scanNode.getId();
                minTimes = 0;
                result = new PlanNodeId(5);
                partition.getId();
                minTimes = 0;
                result = 0;
            }
        };
        boolean saved = Config.enable_flexible_partial_update;
        Config.enable_flexible_partial_update = true;
        try {
            TStreamLoadPutRequest withColumns = flexibleRequest();
            withColumns.setColumns("c1,c2");
            StreamLoadInfo columnsInfo = StreamLoadInfo.fromTStreamLoadPutRequest(withColumns, db);
            StreamLoadPlanner columnsPlanner = new StreamLoadPlanner(new ConnectContext(), db, destTable, columnsInfo);
            columnsPlanner.plan(columnsInfo.getId());
            new Verifications() {
                {
                    sink.setFlexiblePartialUpdate(true);
                    times = 1;
                }
            };

            TStreamLoadPutRequest withWhere = flexibleRequest();
            withWhere.setWhere("c2 > 1");
            StreamLoadInfo whereInfo = StreamLoadInfo.fromTStreamLoadPutRequest(withWhere, db);
            StreamLoadPlanner wherePlanner = new StreamLoadPlanner(new ConnectContext(), db, destTable, whereInfo);
            ExceptionChecker.expectThrowsWithMsg(DdlException.class, "where parameter",
                    () -> wherePlanner.plan(whereInfo.getId()));
        } finally {
            Config.enable_flexible_partial_update = saved;
        }
    }

    // With the feature on, a table flexible partial update cannot apply to is an error too.
    @Test
    public void testFlexiblePartialUpdateRejectedOnUnsupportedTable() throws StarRocksException {
        List<Column> columns = Lists.newArrayList();
        columns.add(new Column("c1", IntegerType.BIGINT, false));
        columns.add(new Column("c2", IntegerType.BIGINT, true));
        new Expectations() {
            {
                // Not stubbed: isCloudNativeTableOrMaterializedView() is false, a shared-nothing table.
                destTable.getKeysType();
                minTimes = 0;
                result = KeysType.PRIMARY_KEYS;
                destTable.getBaseSchema();
                minTimes = 0;
                result = columns;
            }
        };
        StreamLoadInfo streamLoadInfo = StreamLoadInfo.fromTStreamLoadPutRequest(flexibleRequest(), db);
        StreamLoadPlanner planner = new StreamLoadPlanner(new ConnectContext(), db, destTable, streamLoadInfo);
        boolean saved = Config.enable_flexible_partial_update;
        Config.enable_flexible_partial_update = true;
        try {
            ExceptionChecker.expectThrowsWithMsg(DdlException.class, "shared-data primary key",
                    () -> planner.plan(streamLoadInfo.getId()));
        } finally {
            Config.enable_flexible_partial_update = saved;
        }
    }

    @Test
    public void testParseStmt() {
        String sql = "COLUMNS (k1, k2, k3=abc(), k4=default_value())";
        ImportColumnsStmt columnsStmt = com.starrocks.sql.parser.SqlParser.parseImportColumns(sql, 0);
        Assertions.assertEquals(4, columnsStmt.getColumns().size());

        sql = "k1 > 2 and k3 < 4";
        Expr where = com.starrocks.sql.parser.SqlParser.parseSqlToExpr(sql, 0);
        Assertions.assertTrue(where instanceof CompoundPredicate);
    }
}
