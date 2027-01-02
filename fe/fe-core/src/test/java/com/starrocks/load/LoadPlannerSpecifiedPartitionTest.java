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
import com.starrocks.catalog.Database;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.load.streamload.StreamLoadHttpHeader;
import com.starrocks.load.streamload.StreamLoadInfo;
import com.starrocks.load.streamload.StreamLoadKvParams;
import com.starrocks.planner.OlapTableSink;
import com.starrocks.planner.PlanFragment;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.WarehouseManager;
import com.starrocks.service.ExecuteEnv;
import com.starrocks.service.FrontendServiceImpl;
import com.starrocks.sql.LoadPlanner;
import com.starrocks.thrift.TCreatePartitionRequest;
import com.starrocks.thrift.TCreatePartitionResult;
import com.starrocks.thrift.TOlapTablePartition;
import com.starrocks.thrift.TOlapTablePartitionParam;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.transaction.TransactionState;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import com.starrocks.warehouse.cngroup.CRAcquireContext;
import mockit.Mocked;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * A stream load that names its partitions (the partitions header, or the PARTITION clause of a routine load) writes
 * only to them: the BE filters a row outside them as out of partition ranges. With automatic partitioning on, the BE
 * instead asks the FE for the row's partition, which creates it, or hands back an existing partition the load did not
 * name, and writes the row there. StreamLoadPlanner and InsertPlanner turn automatic partitioning off for such a load;
 * LoadPlanner, which plans the transaction stream load, merge commit and the stream and routine loads on the pipeline
 * engine, has to as well.
 */
public class LoadPlannerSpecifiedPartitionTest {
    private static final String DB_NAME = "test_load_specified_partition";

    @Mocked
    private ExecuteEnv exeEnv;

    private static ConnectContext connectContext;
    private static Database db;
    private static OlapTable table;

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        connectContext = UtFrameUtils.createDefaultCtx();
        new StarRocksAssert(connectContext).withDatabase(DB_NAME).useDatabase(DB_NAME)
                .withTable("CREATE TABLE t (k BIGINT NOT NULL, dt DATE NOT NULL, v BIGINT) "
                        + "PRIMARY KEY (k, dt) PARTITION BY date_trunc('month', dt) "
                        + "DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
        table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(DB_NAME, "t");
        Assertions.assertTrue(table.supportedAutomaticPartition());
    }

    // A load naming p202610 plans a sink with automatic partitioning off that knows p202610 only, so the BE filters a
    // row of November, whose partition p202611 exists, and one of December, whose partition does not.
    @Test
    public void testNamedPartitionsTurnAutomaticPartitionOff() throws Exception {
        long txnId = beginTransaction("label_named_partition");
        try {
            createPartitions(txnId, "2026-10-05", "2026-11-05");
            Assertions.assertNotNull(table.getPartition("p202611"));

            TOlapTablePartitionParam partitionParam = planPartitionParam(txnId, "p202610");
            Assertions.assertFalse(partitionParam.isEnable_automatic_partition());
            // The sink lists the physical partitions it writes to.
            Set<Long> named = table.getPartition("p202610").getSubPartitions().stream()
                    .map(PhysicalPartition::getId).collect(Collectors.toSet());
            Assertions.assertEquals(named, partitionParam.getPartitions().stream()
                    .map(TOlapTablePartition::getId).collect(Collectors.toSet()));
        } finally {
            abortTransaction(txnId);
        }
    }

    // A load that names no partition keeps the table's automatic partitioning.
    @Test
    public void testLoadWithoutNamedPartitionsKeepsAutomaticPartition() throws Exception {
        long txnId = beginTransaction("label_no_named_partition");
        try {
            // the same partitions as the case above, whichever of the two runs first
            createPartitions(txnId, "2026-10-05", "2026-11-05");
            TOlapTablePartitionParam partitionParam = planPartitionParam(txnId, null);
            Assertions.assertTrue(partitionParam.isEnable_automatic_partition());
        } finally {
            abortTransaction(txnId);
        }
    }

    // A header of only commas names no partition either.
    @Test
    public void testHeaderOfOnlyCommasKeepsAutomaticPartition() throws Exception {
        long txnId = beginTransaction("label_only_commas");
        try {
            createPartitions(txnId, "2026-10-05", "2026-11-05");
            TOlapTablePartitionParam partitionParam = planPartitionParam(txnId, ",");
            Assertions.assertTrue(partitionParam.isEnable_automatic_partition());
        } finally {
            abortTransaction(txnId);
        }
    }

    // The partition param of the sink of a transaction stream load, planned the way StreamLoadTask plans it: from the
    // load's HTTP headers, under the table lock.
    private TOlapTablePartitionParam planPartitionParam(long txnId, String partitions) throws Exception {
        StreamLoadKvParams params = new StreamLoadKvParams(
                partitions == null ? Map.of() : Map.of(StreamLoadHttpHeader.HTTP_PARTITIONS, partitions));
        TUniqueId loadId = UUIDUtil.genTUniqueId();
        StreamLoadInfo streamLoadInfo = StreamLoadInfo.fromHttpStreamLoadRequest(loadId, txnId, Optional.of(60),
                params, CRAcquireContext.of(WarehouseManager.DEFAULT_WAREHOUSE_NAME));
        Assertions.assertEquals(partitions != null, streamLoadInfo.isSpecifiedPartitions());
        LoadPlanner planner = new LoadPlanner(1L, loadId, txnId, db.getId(), db.getFullName(), table,
                streamLoadInfo.isStrictMode(), streamLoadInfo.getTimezone(), streamLoadInfo.isPartialUpdate(),
                connectContext, null, streamLoadInfo.getLoadMemLimit(), streamLoadInfo.getExecMemLimit(),
                streamLoadInfo.getNegative(), 1, streamLoadInfo.getColumnExprDescs(), streamLoadInfo,
                "label_" + txnId, streamLoadInfo.getTimeout());
        try (var scope = connectContext.bindScope()) {
            planner.planUnderTableLock();
        }
        for (PlanFragment fragment : planner.getFragments()) {
            if (fragment.getSink() instanceof OlapTableSink) {
                return ((OlapTableSink) fragment.getSink()).toThrift().getOlap_table_sink().getPartition();
            }
        }
        throw new AssertionError("the load plan has no OlapTableSink");
    }

    // Creates the partitions of the given dates the way the BE has them created while it loads: by createPartition, in
    // the load's transaction.
    private void createPartitions(long txnId, String... dates) throws Exception {
        List<List<String>> partitionValues = Lists.newArrayList();
        for (String date : dates) {
            partitionValues.add(Lists.newArrayList(date));
        }
        TCreatePartitionRequest request = new TCreatePartitionRequest();
        request.setTxn_id(txnId);
        request.setDb_id(db.getId());
        request.setTable_id(table.getId());
        request.setPartition_values(partitionValues);
        TCreatePartitionResult result = new FrontendServiceImpl(exeEnv).createPartition(request);
        Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatus_code(), String.valueOf(result.getStatus()));
    }

    private static long beginTransaction(String label) throws Exception {
        return GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().beginTransaction(
                db.getId(), List.of(table.getId()), label,
                new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.FE, "127.0.0.1"),
                TransactionState.LoadJobSourceType.BACKEND_STREAMING, 600);
    }

    private static void abortTransaction(long txnId) throws Exception {
        GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().abortTransaction(db.getId(), txnId, "test done");
    }
}
