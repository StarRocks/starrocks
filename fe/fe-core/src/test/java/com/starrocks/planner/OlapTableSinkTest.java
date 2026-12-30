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

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Multimap;
import com.google.common.collect.Sets;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.ColumnId;
import com.starrocks.catalog.DataProperty;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.DistributionInfo;
import com.starrocks.catalog.ExternalOlapTable;
import com.starrocks.catalog.FlatJsonConfig;
import com.starrocks.catalog.HashDistributionInfo;
import com.starrocks.catalog.ListPartitionInfo;
import com.starrocks.catalog.LocalTablet;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.MaterializedIndexMeta;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PartitionInfo;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.catalog.PartitionType;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.RandomDistributionInfo;
import com.starrocks.catalog.RangePartitionInfo;
import com.starrocks.catalog.Replica;
import com.starrocks.catalog.SinglePartitionInfo;
import com.starrocks.catalog.TableProperty;
import com.starrocks.catalog.TabletMeta;
import com.starrocks.catalog.TabletRange;
import com.starrocks.common.Config;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.Status;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.lake.LakeTable;
import com.starrocks.lake.LakeTablet;
import com.starrocks.lake.qe.scheduler.DefaultSharedDataWorkerProvider;
import com.starrocks.load.Load;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.LocalMetastore;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.SessionVariableConstants;
import com.starrocks.qe.SimpleScheduler;
import com.starrocks.qe.SqlModeHelper;
import com.starrocks.sql.ast.AggregateType;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.ast.PartitionValue;
import com.starrocks.sql.common.MetaUtils;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.system.Backend;
import com.starrocks.system.BackendHbResponse;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.SystemInfoService;
import com.starrocks.thrift.TDataSink;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.thrift.TExpr;
import com.starrocks.thrift.TExprNode;
import com.starrocks.thrift.TExprNodeType;
import com.starrocks.thrift.TFlatJsonConfig;
import com.starrocks.thrift.TOlapTableIndexSchema;
import com.starrocks.thrift.TOlapTableIndexTablets;
import com.starrocks.thrift.TOlapTableLocationParam;
import com.starrocks.thrift.TOlapTableSchemaParam;
import com.starrocks.thrift.TOlapTableSink;
import com.starrocks.thrift.TOlapTablePartition;
import com.starrocks.thrift.TOlapTablePartitionParam;
import com.starrocks.thrift.TSlotDescriptor;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.thrift.TStorageMedium;
import com.starrocks.thrift.TStorageType;
import com.starrocks.thrift.TTabletLocation;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.thrift.TWriteQuorumType;
import com.starrocks.transaction.GlobalTransactionMgr;
import com.starrocks.transaction.TransactionState;
import com.starrocks.type.IntegerType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.StringType;
import com.starrocks.type.TypeFactory;
import com.starrocks.type.TypeSerializer;
import com.starrocks.type.VarcharType;
import com.starrocks.utframe.MockedWarehouseManager;
import com.starrocks.utframe.UtFrameUtils;
import com.starrocks.warehouse.cngroup.ComputeResource;
import mockit.Expectations;
import mockit.Injectable;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertThrows;

public class OlapTableSinkTest {
    private static final Logger LOG = LogManager.getLogger(OlapTableSinkTest.class);

    @Injectable
    public OlapTable dstTable;

    @Test
    public void testOnlyRangeDistributionIncludesTabletDetails() {
        MaterializedIndex index = new MaterializedIndex(100, 200, MaterializedIndex.IndexState.NORMAL, 1L);
        LakeTablet first = new LakeTablet(99L);
        first.setRange(new TabletRange());
        index.addTablet(first, null, false);
        index.addTablet(new LakeTablet(11L), null, false);

        TOlapTableIndexTablets byId = OlapTableSink.createIndexTablets(index, false);
        Assertions.assertEquals(200, byId.getIndex_id());
        Assertions.assertEquals(List.of(99L, 11L), byId.getTablet_ids());
        Assertions.assertFalse(byId.isSetTablets());

        TOlapTableIndexTablets byRange = OlapTableSink.createIndexTablets(index, true);
        Assertions.assertEquals(byId.getTablet_ids(), byRange.getTablet_ids());
        Assertions.assertEquals(2, byRange.getTabletsSize());
        Assertions.assertEquals(99L, byRange.getTablets().get(0).getId());
        Assertions.assertEquals(first.getRange().toThrift(), byRange.getTablets().get(0).getRange());
        Assertions.assertEquals(11L, byRange.getTablets().get(1).getId());
        Assertions.assertFalse(byRange.getTablets().get(1).isSetRange());
    }

    private TupleDescriptor getTuple() {
        DescriptorTable descTable = new DescriptorTable();
        TupleDescriptor tuple = descTable.createTupleDescriptor("DstTable");
        // k1
        SlotDescriptor k1 = descTable.addSlotDescriptor(tuple);
        k1.setColumn(new Column("k1", IntegerType.BIGINT));
        k1.setIsMaterialized(true);

        // k2
        SlotDescriptor k2 = descTable.addSlotDescriptor(tuple);
        k2.setColumn(new Column("k2", TypeFactory.createVarcharType(25)));
        k2.setIsMaterialized(true);
        // v1
        SlotDescriptor v1 = descTable.addSlotDescriptor(tuple);
        v1.setColumn(new Column("v1", TypeFactory.createVarcharType(25)));
        v1.setIsMaterialized(true);
        // v2
        SlotDescriptor v2 = descTable.addSlotDescriptor(tuple);
        v2.setColumn(new Column("v2", IntegerType.BIGINT));
        v2.setIsMaterialized(true);

        return tuple;
    }

    @BeforeEach
    public void before() {
        UtFrameUtils.mockInitWarehouseEnv();
    }

    @Test
    public void testSinglePartition(@Mocked GlobalStateMgr globalStateMgr,
                                    @Mocked GlobalTransactionMgr globalTransactionMgr) throws StarRocksException {
        TupleDescriptor tuple = getTuple();
        SinglePartitionInfo partInfo = new SinglePartitionInfo();
        partInfo.setReplicationNum(2, (short) 3);
        MaterializedIndex index = new MaterializedIndex(2, MaterializedIndex.IndexState.NORMAL);
        HashDistributionInfo distInfo = new HashDistributionInfo(
                2, Lists.newArrayList(new Column("k1", IntegerType.BIGINT)));
        Partition partition = new Partition(2, 22, "p1", index, distInfo);
        TransactionState registeredState = new TransactionState();
        registeredState.setUseCombinedTxnLog(true);

        new Expectations() {
            {
                GlobalStateMgr.getCurrentState();
                result = globalStateMgr;
                globalStateMgr.getGlobalTransactionMgr();
                result = globalTransactionMgr;
                globalTransactionMgr.reserveExplicitTransactionLayout(anyLong, anyLong, anyLong);
                result = null;
                globalTransactionMgr.getTransactionState(anyLong, anyLong);
                result = registeredState;
                globalStateMgr.getNodeMgr().getClusterInfo();
                result = new SystemInfoService();
                dstTable.getId();
                result = 1;
                dstTable.getPartitionInfo();
                result = partInfo;
                dstTable.getPartitions();
                result = Lists.newArrayList(partition);
                dstTable.getPartition(2L);
                result = partition;
                dstTable.getDefaultDistributionInfo();
                result = distInfo;
            }
        };

        OlapTableSink sink = new OlapTableSink(dstTable, tuple, Lists.newArrayList(2L),
                TWriteQuorumType.MAJORITY, false, false, false);
        sink.init(new TUniqueId(1, 2), 3, 4, 1000);
        sink.complete();
        LOG.info("sink is {}", sink.toThrift());
        LOG.info("{}", sink.getExplainString("", TExplainLevel.NORMAL));
        Assertions.assertTrue(sink.toThrift().getOlap_table_sink().isWrite_txn_log());
    }

    // init() plans the sink during the load, before an explicit transaction (multi-statement stream
    // load / BEGIN..COMMIT) is upserted into the DatabaseTransactionMgr. It must reserve the
    // explicit transaction layout to observe the
    // combined-txn-log decision; otherwise write_txn_log stays at the per-tablet default and publish
    // (which expects combined logs) wedges.
    @Test
    public void testInitFallsBackToExplicitTxnStateForCombinedTxnLog(
            @Mocked GlobalStateMgr globalStateMgr,
            @Mocked GlobalTransactionMgr globalTransactionMgr) throws StarRocksException {
        TupleDescriptor tuple = getTuple();
        SinglePartitionInfo partInfo = new SinglePartitionInfo();
        partInfo.setReplicationNum(2, (short) 3);
        MaterializedIndex index = new MaterializedIndex(2, MaterializedIndex.IndexState.NORMAL);
        HashDistributionInfo distInfo = new HashDistributionInfo(
                2, Lists.newArrayList(new Column("k1", IntegerType.BIGINT)));
        Partition partition = new Partition(2, 22, "p1", index, distInfo);

        TransactionState explicitState = new TransactionState();
        explicitState.setUseCombinedTxnLog(true);
        Deencapsulation.setField(explicitState, "sourceType",
                TransactionState.LoadJobSourceType.MULTI_STATEMENT_STREAMING);
        new Expectations() {
            {
                GlobalStateMgr.getCurrentState();
                result = globalStateMgr;
                globalStateMgr.getGlobalTransactionMgr();
                result = globalTransactionMgr;
                globalTransactionMgr.reserveExplicitTransactionLayout(3L, 4L, 1L);
                result = explicitState;
                globalTransactionMgr.getTransactionState(4L, 3L);
                result = null;
                globalStateMgr.getNodeMgr().getClusterInfo();
                result = new SystemInfoService();
                dstTable.getId();
                result = 1;
                dstTable.getPartitionInfo();
                result = partInfo;
                dstTable.getPartitions();
                result = Lists.newArrayList(partition);
                dstTable.getPartition(2L);
                result = partition;
                dstTable.getDefaultDistributionInfo();
                result = distInfo;
            }
        };

        OlapTableSink sink = new OlapTableSink(dstTable, tuple, Lists.newArrayList(2L),
                TWriteQuorumType.MAJORITY, false, false, false);
        sink.init(new TUniqueId(1, 2), 3, 4, 1000);
        sink.complete();
        Assertions.assertTrue(sink.toThrift().getOlap_table_sink().isWrite_txn_log());
    }

    // Layout reservation applies to every explicit transaction source, but INSERT_STREAMING must
    // keep its per-load-id logs rather than enabling the combined transaction log.
    @Test
    public void testInitDoesNotFallBackForInsertStreaming(
            @Mocked GlobalStateMgr globalStateMgr,
            @Mocked GlobalTransactionMgr globalTransactionMgr) throws StarRocksException {
        TupleDescriptor tuple = getTuple();
        SinglePartitionInfo partInfo = new SinglePartitionInfo();
        partInfo.setReplicationNum(2, (short) 3);
        MaterializedIndex index = new MaterializedIndex(2, MaterializedIndex.IndexState.NORMAL);
        HashDistributionInfo distInfo = new HashDistributionInfo(
                2, Lists.newArrayList(new Column("k1", IntegerType.BIGINT)));
        Partition partition = new Partition(2, 22, "p1", index, distInfo);

        TransactionState explicitState = new TransactionState();
        explicitState.setUseCombinedTxnLog(true);
        Deencapsulation.setField(explicitState, "sourceType",
                TransactionState.LoadJobSourceType.INSERT_STREAMING);
        new Expectations() {
            {
                GlobalStateMgr.getCurrentState();
                result = globalStateMgr;
                globalStateMgr.getGlobalTransactionMgr();
                result = globalTransactionMgr;
                globalTransactionMgr.reserveExplicitTransactionLayout(3L, 4L, 1L);
                result = explicitState;
                globalTransactionMgr.getTransactionState(4L, 3L);
                result = null;
                globalStateMgr.getNodeMgr().getClusterInfo();
                result = new SystemInfoService();
                dstTable.getId();
                result = 1;
                dstTable.getPartitionInfo();
                result = partInfo;
                dstTable.getPartitions();
                result = Lists.newArrayList(partition);
                dstTable.getPartition(2L);
                result = partition;
                dstTable.getDefaultDistributionInfo();
                result = distInfo;
            }
        };

        OlapTableSink sink = new OlapTableSink(dstTable, tuple, Lists.newArrayList(2L),
                TWriteQuorumType.MAJORITY, false, false, false);
        sink.init(new TUniqueId(1, 2), 3, 4, 1000);
        sink.complete();
        Assertions.assertFalse(sink.toThrift().getOlap_table_sink().isWrite_txn_log());
    }

    // A registered explicit INSERT_STREAMING transaction still reserves its layout, but the normal
    // database lookup must not let the same state enable combined transaction logs.
    @Test
    public void testInitKeepsPerTabletTxnLogForRegisteredExplicitInsertStreaming(
            @Mocked GlobalStateMgr globalStateMgr,
            @Mocked GlobalTransactionMgr globalTransactionMgr) throws StarRocksException {
        TupleDescriptor tuple = getTuple();
        SinglePartitionInfo partInfo = new SinglePartitionInfo();
        partInfo.setReplicationNum(2, (short) 3);
        MaterializedIndex index = new MaterializedIndex(2, MaterializedIndex.IndexState.NORMAL);
        HashDistributionInfo distInfo = new HashDistributionInfo(
                2, Lists.newArrayList(new Column("k1", IntegerType.BIGINT)));
        Partition partition = new Partition(2, 22, "p1", index, distInfo);

        TransactionState explicitState = new TransactionState();
        explicitState.setUseCombinedTxnLog(true);
        Deencapsulation.setField(explicitState, "sourceType",
                TransactionState.LoadJobSourceType.INSERT_STREAMING);

        new Expectations() {
            {
                GlobalStateMgr.getCurrentState();
                result = globalStateMgr;
                globalStateMgr.getGlobalTransactionMgr();
                result = globalTransactionMgr;
                globalTransactionMgr.reserveExplicitTransactionLayout(3L, 4L, 1L);
                result = explicitState;
                times = 2;
                globalTransactionMgr.getTransactionState(4L, 3L);
                result = explicitState;
                times = 1;
                globalStateMgr.getNodeMgr().getClusterInfo();
                result = new SystemInfoService();
                dstTable.getId();
                result = 1;
                dstTable.getPartitionInfo();
                result = partInfo;
                dstTable.getPartitions();
                result = Lists.newArrayList(partition);
                dstTable.getPartition(2L);
                result = partition;
                dstTable.getDefaultDistributionInfo();
                result = distInfo;
            }
        };

        OlapTableSink sink = new OlapTableSink(dstTable, tuple, Lists.newArrayList(2L),
                TWriteQuorumType.MAJORITY, false, false, false);
        sink.init(new TUniqueId(1, 2), 3, 4, 1000);
        sink.complete();

        Assertions.assertFalse(sink.toThrift().getOlap_table_sink().isWrite_txn_log());
    }

    @Test
    public void testRangePartition(@Injectable RangePartitionInfo partInfo,
                                   @Injectable MaterializedIndex index,
                                   @Mocked GlobalStateMgr globalStateMgr,
                                   @Mocked GlobalTransactionMgr globalTransactionMgr) throws StarRocksException {
        TupleDescriptor tuple = getTuple();

        HashDistributionInfo distInfo = new HashDistributionInfo(
                2, Lists.newArrayList(new Column("k1", IntegerType.BIGINT)));

        Column partKey = new Column("k2", VarcharType.VARCHAR);
        PartitionKey key = PartitionKey
                .createPartitionKey(Lists.newArrayList(new PartitionValue("123")), Lists.newArrayList(partKey));
        Partition p1 = new Partition(1, 21, "p1", index, distInfo);
        Partition p2 = new Partition(2, 22, "p2", index, distInfo);

        new Expectations() {
            {
                GlobalStateMgr.getCurrentState();
                result = globalStateMgr;
                globalStateMgr.getGlobalTransactionMgr();
                result = globalTransactionMgr;
                globalTransactionMgr.reserveExplicitTransactionLayout(anyLong, anyLong, anyLong);
                result = null;
                globalTransactionMgr.getTransactionState(anyLong, anyLong);
                result = new TransactionState();
                globalStateMgr.getNodeMgr().getClusterInfo();
                result = new SystemInfoService();
                dstTable.getId();
                result = 1;
                dstTable.getPartitionInfo();
                result = partInfo;
                partInfo.getType();
                result = PartitionType.RANGE;
                partInfo.getPartitionColumns((Map<ColumnId, Column>) any);
                result = Lists.newArrayList(partKey);
                dstTable.getPartitions();
                result = Lists.newArrayList(p1, p2);
                dstTable.getPartition(p1.getId());
                result = p1;
                dstTable.getDefaultDistributionInfo();
                result = distInfo;
            }
        };

        OlapTableSink sink = new OlapTableSink(dstTable, tuple, Lists.newArrayList(p1.getId()),
                TWriteQuorumType.MAJORITY, false, false, false);
        sink.init(new TUniqueId(1, 2), 3, 4, 1000);
        try {
            sink.complete();
        } catch (StarRocksException e) {

        }
        LOG.info("sink is {}", sink.toThrift());
        LOG.info("{}", sink.getExplainString("", TExplainLevel.NORMAL));
    }

    @Test
    public void testRangeUnknownPartition(
            @Injectable RangePartitionInfo partInfo,
            @Injectable MaterializedIndex index) {
        assertThrows(StarRocksException.class, () -> {
            TupleDescriptor tuple = getTuple();

            long unknownPartId = 12345L;
            new Expectations() {
                {
                    dstTable.getPartition(unknownPartId);
                    result = null;
                }
            };

            OlapTableSink sink = new OlapTableSink(dstTable, tuple, Lists.newArrayList(unknownPartId),
                    TWriteQuorumType.MAJORITY, false, false, false);
            sink.init(new TUniqueId(1, 2), 3, 4, 1000);
            sink.complete();
            LOG.info("sink is {}", sink.toThrift());
            LOG.info("{}", sink.getExplainString("", TExplainLevel.NORMAL));
        });
    }

    @Test
    public void testCreateLocationWithLocalTablet(@Mocked GlobalStateMgr globalStateMgr,
                                                  @Mocked SystemInfoService systemInfoService) throws Exception {
        long dbId = 1L;
        long tableId = 2L;
        long partitionId = 3L;
        long indexId = 4L;
        long tabletId = 5L;
        long physicalPartitionId = 6L;
        long replicaId = 10L;
        long backendId = 20L;

        // Columns
        List<Column> columns = new ArrayList<Column>();
        Column k1 = new Column("k1", IntegerType.INT, true, null, "", "");
        columns.add(k1);
        columns.add(new Column("k2", IntegerType.BIGINT, true, null, "", ""));
        columns.add(new Column("v", IntegerType.BIGINT, false, AggregateType.SUM, "0", ""));

        // Replica
        Replica replica1 = new Replica(replicaId, backendId, Replica.ReplicaState.NORMAL, 1, 0);
        Replica replica2 = new Replica(replicaId + 1, backendId + 1, Replica.ReplicaState.NORMAL, 1, 0);
        Replica replica3 = new Replica(replicaId + 2, backendId + 2, Replica.ReplicaState.NORMAL, 1, 0);

        // Tablet
        LocalTablet tablet = new LocalTablet(tabletId);
        tablet.addReplica(replica1);
        tablet.addReplica(replica2);
        tablet.addReplica(replica3);

        // Partition info and distribution info
        DistributionInfo distributionInfo = new HashDistributionInfo(1, Lists.newArrayList(k1));
        PartitionInfo partitionInfo = new SinglePartitionInfo();
        partitionInfo.setDataProperty(partitionId, new DataProperty(TStorageMedium.SSD));
        partitionInfo.setReplicationNum(partitionId, (short) 3);

        // Index
        MaterializedIndex index = new MaterializedIndex(indexId, MaterializedIndex.IndexState.NORMAL);
        TabletMeta tabletMeta = new TabletMeta(dbId, tableId, physicalPartitionId, indexId, TStorageMedium.SSD);
        index.addTablet(tablet, tabletMeta);

        // Partition
        Partition partition = new Partition(partitionId, physicalPartitionId, "p1", index, distributionInfo);

        // Table
        OlapTable table = new OlapTable(tableId, "t1", columns, KeysType.AGG_KEYS, partitionInfo, distributionInfo);
        Deencapsulation.setField(table, "baseIndexMetaId", indexId);
        table.addPartition(partition);
        table.setIndexMeta(indexId, "t1", columns, 0, 0, (short) 3, TStorageType.COLUMN, KeysType.AGG_KEYS);

        new Expectations() {
            {
                GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
                result = systemInfoService;
                systemInfoService.checkExceedDiskCapacityLimit((Multimap<Long, Long>) any, anyBoolean);
                result = Status.OK;
                GlobalStateMgr.getCurrentState();
                result = globalStateMgr;
                globalStateMgr.getNodeMgr().getClusterInfo();
                result = systemInfoService;
                systemInfoService.checkBackendAlive(anyLong);
                result = true;
            }
        };

        TOlapTablePartitionParam partitionParam = new TOlapTablePartitionParam();
        TOlapTablePartition tPartition = new TOlapTablePartition();
        tPartition.setId(physicalPartitionId);
        partitionParam.addToPartitions(tPartition);
        TOlapTableLocationParam param = OlapTableSink.createLocation(
                table, partitionParam, false, null);
        System.out.println(param);

        // Check
        List<TTabletLocation> locations = param.getTablets();
        Assertions.assertEquals(1, locations.size());
        TTabletLocation location = locations.get(0);
        List<Long> nodes = location.getNode_ids();
        Assertions.assertEquals(3, nodes.size());
        Collections.sort(nodes);
        Assertions.assertEquals(Lists.newArrayList(backendId, backendId + 1, backendId + 2), nodes);
    }

    @Test
    public void testReplicatedStorageWithLocalTablet(@Mocked GlobalStateMgr globalStateMgr,
                                                     @Mocked SystemInfoService systemInfoService) throws Exception {
        long dbId = 1L;
        long tableId = 2L;
        long partitionId = 3L;
        long indexId = 4L;
        long tabletId = 5L;
        long physicalPartitionId = 6L;
        long replicaId = 10L;
        long backendId = 20L;
        
        //init be node
        Backend be1 = new Backend(1001L, "127.0.0.1", 9050);
        Backend be2 = new Backend(1002L, "127.0.0.2", 9050);
        Backend be3 = new Backend(1003L, "127.0.0.3", 9050);
        be1.setAlive(true);
        be2.setAlive(true);
        be3.setAlive(true);
        
        Map<Long, Backend> idToBackendRef = new HashMap<>();
        idToBackendRef.put(be1.getId(), be1);
        idToBackendRef.put(be2.getId(), be2);
        idToBackendRef.put(be3.getId(), be3);
        new MockUp<SystemInfoService>() {
            @Mock
            public Backend getBackend(long backendId) {
                return idToBackendRef.get(backendId);
            }
        };

        // Columns
        List<Column> columns = new ArrayList<Column>();
        Column k1 = new Column("k1", IntegerType.INT, true, null, "", "");
        columns.add(k1);
        columns.add(new Column("k2", IntegerType.BIGINT, true, null, "", ""));
        columns.add(new Column("v", IntegerType.BIGINT, false, AggregateType.SUM, "0", ""));

        MaterializedIndex index = new MaterializedIndex(indexId, MaterializedIndex.IndexState.NORMAL);

        for (int i = 0; i < 9; i++) {
            // Replica
            Replica replica1 = new Replica(replicaId, be1.getId(), Replica.ReplicaState.NORMAL, 1, 0);
            Replica replica2 = new Replica(replicaId + 1, be2.getId(), Replica.ReplicaState.NORMAL, 1, 0);
            Replica replica3 = new Replica(replicaId + 2, be3.getId(), Replica.ReplicaState.NORMAL, 1, 0);

            // Tablet
            LocalTablet tablet = new LocalTablet(tabletId);
            tablet.addReplica(replica1);
            tablet.addReplica(replica2);
            tablet.addReplica(replica3);

            // Index
            TabletMeta tabletMeta = new TabletMeta(dbId, tableId, physicalPartitionId, indexId, TStorageMedium.SSD);
            index.addTablet(tablet, tabletMeta);
        }

        // Partition info and distribution info
        DistributionInfo distributionInfo = new HashDistributionInfo(1, Lists.newArrayList(k1));
        PartitionInfo partitionInfo = new SinglePartitionInfo();
        partitionInfo.setDataProperty(partitionId, new DataProperty(TStorageMedium.SSD));
        partitionInfo.setReplicationNum(partitionId, (short) 3);

        // Partition
        Partition partition = new Partition(partitionId, physicalPartitionId, "p1", index, distributionInfo);

        // Table
        OlapTable table = new OlapTable(tableId, "t1", columns, KeysType.AGG_KEYS, partitionInfo, distributionInfo);
        Deencapsulation.setField(table, "baseIndexMetaId", indexId);
        table.addPartition(partition);
        table.setIndexMeta(indexId, "t1", columns, 0, 0, (short) 3, TStorageType.COLUMN, KeysType.AGG_KEYS);

        new Expectations() {
            {
                GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
                result = systemInfoService;
                systemInfoService.checkExceedDiskCapacityLimit((Multimap<Long, Long>) any, anyBoolean);
                result = Status.OK;
                GlobalStateMgr.getCurrentState();
                result = globalStateMgr;
                globalStateMgr.getNodeMgr().getClusterInfo();
                result = systemInfoService;
                systemInfoService.checkBackendAlive(anyLong);
                result = true;
            }
        };

        TOlapTablePartitionParam partitionParam = new TOlapTablePartitionParam();
        TOlapTablePartition tPartition = new TOlapTablePartition();
        tPartition.setId(physicalPartitionId);
        partitionParam.addToPartitions(tPartition);
        TOlapTableLocationParam param = OlapTableSink.createLocation(
                table, partitionParam, true, null);
        System.out.println(param);

        // Check
        List<TTabletLocation> locations = param.getTablets();
        Assertions.assertEquals(9, locations.size());

        HashMap<Long, Integer> beCount = new HashMap<>();
        for (TTabletLocation location : locations) {
            List<Long> nodes = location.getNode_ids();
            Assertions.assertEquals(3, nodes.size());

            beCount.put(nodes.get(0), beCount.getOrDefault(nodes.get(0), 0) + 1);
        }

        for (Integer v : beCount.values()) {
            Assertions.assertEquals(3, v.longValue());
        }
    }

    @Test
    public void testSingleListPartition(@Mocked GlobalStateMgr globalStateMgr,
                                        @Mocked GlobalTransactionMgr globalTransactionMgr) throws StarRocksException {
        TupleDescriptor tuple = getTuple();
        ListPartitionInfo listPartitionInfo = new ListPartitionInfo(PartitionType.LIST,
                Lists.newArrayList(new Column("province", StringType.STRING)));
        listPartitionInfo.setValues(1, Lists.newArrayList("beijing", "shanghai"));
        listPartitionInfo.setReplicationNum(1, (short) 3);
        MaterializedIndex index = new MaterializedIndex(1, MaterializedIndex.IndexState.NORMAL);
        HashDistributionInfo distInfo = new HashDistributionInfo(
                3, Lists.newArrayList(new Column("id", IntegerType.BIGINT)));
        Partition partition = new Partition(1, 11, "p1", index, distInfo);

        Map<ColumnId, Column> idToColumn = Maps.newTreeMap(ColumnId.CASE_INSENSITIVE_ORDER);
        idToColumn.put(ColumnId.create("province"), new Column("province", StringType.STRING));

        new Expectations() {
            {
                GlobalStateMgr.getCurrentState();
                result = globalStateMgr;
                globalStateMgr.getGlobalTransactionMgr();
                result = globalTransactionMgr;
                globalTransactionMgr.reserveExplicitTransactionLayout(anyLong, anyLong, anyLong);
                result = null;
                globalTransactionMgr.getTransactionState(anyLong, anyLong);
                result = new TransactionState();
                globalStateMgr.getNodeMgr().getClusterInfo();
                result = new SystemInfoService();
                dstTable.getId();
                result = 1;
                dstTable.getPartitions();
                result = Lists.newArrayList(partition);
                dstTable.getPartition(1L);
                result = partition;
                dstTable.getPartitionInfo();
                result = listPartitionInfo;
                dstTable.getIdToColumn();
                result = idToColumn;
                dstTable.getDefaultDistributionInfo();
                result = distInfo;
            }
        };

        OlapTableSink sink = new OlapTableSink(dstTable, tuple, Lists.newArrayList(1L),
                TWriteQuorumType.MAJORITY, false, false, false);
        sink.init(new TUniqueId(1, 2), 3, 4, 1000);
        sink.complete();

        Assertions.assertTrue(sink.toThrift() instanceof TDataSink);
    }

    private OlapTableSink buildSinkForReplicaCountTest(TupleDescriptor tuple, short replicationNum) {
        return buildSinkForReplicaCountTest(tuple, dstTable, replicationNum);
    }

    private OlapTableSink buildSinkForReplicaCountTest(TupleDescriptor tuple, OlapTable table, short replicationNum) {
        ListPartitionInfo listPartitionInfo = new ListPartitionInfo(PartitionType.LIST,
                Lists.newArrayList(new Column("province", StringType.STRING)));
        listPartitionInfo.setValues(1, Lists.newArrayList("beijing", "shanghai"));
        listPartitionInfo.setReplicationNum(1, replicationNum);
        MaterializedIndex index = new MaterializedIndex(1, MaterializedIndex.IndexState.NORMAL);
        HashDistributionInfo distInfo = new HashDistributionInfo(
                3, Lists.newArrayList(new Column("id", IntegerType.BIGINT)));
        Partition partition = new Partition(1, 11, "p1", index, distInfo);

        Map<ColumnId, Column> idToColumn = Maps.newTreeMap(ColumnId.CASE_INSENSITIVE_ORDER);
        idToColumn.put(ColumnId.create("province"), new Column("province", StringType.STRING));

        new Expectations() {
            {
                table.getId();
                result = 1;
                minTimes = 0;
                table.getPartitions();
                result = Lists.newArrayList(partition);
                minTimes = 0;
                table.getPartition(1L);
                result = partition;
                minTimes = 0;
                table.getPartitionInfo();
                result = listPartitionInfo;
                minTimes = 0;
                table.getIdToColumn();
                result = idToColumn;
                minTimes = 0;
                table.getDefaultDistributionInfo();
                result = distInfo;
                minTimes = 0;
            }
        };

        return new OlapTableSink(table, tuple, Lists.newArrayList(1L),
                TWriteQuorumType.MAJORITY, false, false, false);
    }

    /**
     * A shared-data table can still carry replication_num > 1 in its persisted PartitionInfo,
     * typically inherited from a shared-nothing DDL. Shipping that value to the sink raises the
     * write-quorum threshold to (n + 1) / 2, so a single failed node channel is tolerated even
     * though, in shared-data, the tablets that node owned have no data anywhere. The sink must
     * report exactly one replica for cloud-native tables regardless of the stored property.
     */
    @Test
    public void testCloudNativeTableReportsSingleReplica(@Mocked GlobalStateMgr globalStateMgr,
                                                         @Mocked GlobalTransactionMgr globalTransactionMgr)
            throws StarRocksException {
        TupleDescriptor tuple = getTuple();
        new Expectations() {
            {
                GlobalStateMgr.getCurrentState();
                result = globalStateMgr;
                minTimes = 0;
                globalStateMgr.getGlobalTransactionMgr();
                result = globalTransactionMgr;
                minTimes = 0;
                globalTransactionMgr.reserveExplicitTransactionLayout(anyLong, anyLong, anyLong);
                result = null;
                minTimes = 0;
                globalTransactionMgr.getTransactionState(anyLong, anyLong);
                result = new TransactionState();
                minTimes = 0;
                globalStateMgr.getNodeMgr().getClusterInfo();
                result = new SystemInfoService();
                minTimes = 0;
                dstTable.isCloudNativeTableOrMaterializedView();
                result = true;
                minTimes = 0;
            }
        };

        OlapTableSink sink = buildSinkForReplicaCountTest(tuple, (short) 3);
        sink.init(new TUniqueId(1, 2), 3, 4, 1000);
        sink.complete();

        Assertions.assertEquals(1, sink.toThrift().getOlap_table_sink().getNum_replicas(),
                "shared-data sink must report a single replica so any node channel failure aborts the load");
    }

    /**
     * The CN writer takes the table's flat_json.* properties from the sink. Without them it reads
     * its tablet metadata cache and falls back to be.conf on a miss, which under
     * light_weight_tablet_creation is every tablet's first write.
     */
    @Test
    public void testCloudNativeSinkCarriesTableFlatJsonConfig(@Mocked GlobalStateMgr globalStateMgr,
                                                            @Mocked GlobalTransactionMgr globalTransactionMgr)
            throws StarRocksException {
        TupleDescriptor tuple = getTuple();
        FlatJsonConfig flatJsonConfig = new FlatJsonConfig(false, 0.25, 0.75, 12);
        flatJsonConfig.setVersion(3);
        new Expectations() {
            {
                GlobalStateMgr.getCurrentState();
                result = globalStateMgr;
                minTimes = 0;
                globalStateMgr.getGlobalTransactionMgr();
                result = globalTransactionMgr;
                minTimes = 0;
                globalTransactionMgr.reserveExplicitTransactionLayout(anyLong, anyLong, anyLong);
                result = null;
                minTimes = 0;
                globalTransactionMgr.getTransactionState(anyLong, anyLong);
                result = new TransactionState();
                minTimes = 0;
                globalStateMgr.getNodeMgr().getClusterInfo();
                result = new SystemInfoService();
                minTimes = 0;
                dstTable.isCloudNativeTableOrMaterializedView();
                result = true;
                minTimes = 0;
                dstTable.getFlatJsonConfig();
                result = flatJsonConfig;
                minTimes = 0;
            }
        };

        OlapTableSink sink = buildSinkForReplicaCountTest(tuple, (short) 3);
        sink.init(new TUniqueId(1, 2), 3, 4, 1000);
        sink.complete();

        TOlapTableSink tSink = sink.toThrift().getOlap_table_sink();
        Assertions.assertTrue(tSink.isSetFlat_json_config(), "a table with flat_json.* properties must send them");
        TFlatJsonConfig tConfig = tSink.getFlat_json_config();
        Assertions.assertFalse(tConfig.isFlat_json_enable());
        Assertions.assertEquals(0.25, tConfig.getFlat_json_null_factor(), 1e-9);
        Assertions.assertEquals(0.75, tConfig.getFlat_json_sparsity_factor(), 1e-9);
        Assertions.assertEquals(12, tConfig.getFlat_json_column_max());
        Assertions.assertEquals(3, tConfig.getVersion());
    }

    /**
     * A table without flat_json.* properties sends none, so the CN keeps following be.conf exactly as
     * an eagerly created tablet (whose version 1 carries no flat_json_config) does.
     */
    @Test
    public void testCloudNativeSinkWithoutTableFlatJsonConfigSendsNone(@Mocked GlobalStateMgr globalStateMgr,
                                                                       @Mocked GlobalTransactionMgr globalTransactionMgr)
            throws StarRocksException {
        TupleDescriptor tuple = getTuple();
        new Expectations() {
            {
                GlobalStateMgr.getCurrentState();
                result = globalStateMgr;
                minTimes = 0;
                globalStateMgr.getGlobalTransactionMgr();
                result = globalTransactionMgr;
                minTimes = 0;
                globalTransactionMgr.reserveExplicitTransactionLayout(anyLong, anyLong, anyLong);
                result = null;
                minTimes = 0;
                globalTransactionMgr.getTransactionState(anyLong, anyLong);
                result = new TransactionState();
                minTimes = 0;
                globalStateMgr.getNodeMgr().getClusterInfo();
                result = new SystemInfoService();
                minTimes = 0;
                dstTable.isCloudNativeTableOrMaterializedView();
                result = true;
                minTimes = 0;
                dstTable.getFlatJsonConfig();
                result = null;
                minTimes = 0;
            }
        };

        OlapTableSink sink = buildSinkForReplicaCountTest(tuple, (short) 3);
        sink.init(new TUniqueId(1, 2), 3, 4, 1000);
        sink.complete();

        Assertions.assertFalse(sink.toThrift().getOlap_table_sink().isSetFlat_json_config());
    }

    /**
     * The CN writers record their writes in be_tablet_write_log when the table set enable_tablet_write_log, whatever
     * the CN's enable_tablet_write_log config says, so the property travels on the sink.
     */
    @Test
    public void testCloudNativeSinkCarriesEnableTabletWriteLog(@Mocked GlobalStateMgr globalStateMgr,
            @Mocked GlobalTransactionMgr globalTransactionMgr) throws StarRocksException {
        TupleDescriptor tuple = getTuple();
        new Expectations() {
            {
                GlobalStateMgr.getCurrentState();
                result = globalStateMgr;
                minTimes = 0;
                globalStateMgr.getGlobalTransactionMgr();
                result = globalTransactionMgr;
                minTimes = 0;
                globalTransactionMgr.reserveExplicitTransactionLayout(anyLong, anyLong, anyLong);
                result = null;
                minTimes = 0;
                globalTransactionMgr.getTransactionState(anyLong, anyLong);
                result = new TransactionState();
                minTimes = 0;
                globalStateMgr.getNodeMgr().getClusterInfo();
                result = new SystemInfoService();
                minTimes = 0;
                dstTable.isCloudNativeTableOrMaterializedView();
                result = true;
                minTimes = 0;
                dstTable.enableTabletWriteLog();
                result = true;
                minTimes = 0;
            }
        };

        OlapTableSink sink = buildSinkForReplicaCountTest(tuple, (short) 3);
        sink.init(new TUniqueId(1, 2), 3, 4, 1000);
        sink.complete();

        TOlapTableSink tSink = sink.toThrift().getOlap_table_sink();
        Assertions.assertTrue(tSink.isSetEnable_tablet_write_log());
        Assertions.assertTrue(tSink.isEnable_tablet_write_log());
    }

    /**
     * A table that did not set enable_tablet_write_log sends nothing, leaving the CN to its own config.
     */
    @Test
    public void testCloudNativeSinkWithoutEnableTabletWriteLogSendsNone(@Mocked GlobalStateMgr globalStateMgr,
            @Mocked GlobalTransactionMgr globalTransactionMgr) throws StarRocksException {
        TupleDescriptor tuple = getTuple();
        new Expectations() {
            {
                GlobalStateMgr.getCurrentState();
                result = globalStateMgr;
                minTimes = 0;
                globalStateMgr.getGlobalTransactionMgr();
                result = globalTransactionMgr;
                minTimes = 0;
                globalTransactionMgr.reserveExplicitTransactionLayout(anyLong, anyLong, anyLong);
                result = null;
                minTimes = 0;
                globalTransactionMgr.getTransactionState(anyLong, anyLong);
                result = new TransactionState();
                minTimes = 0;
                globalStateMgr.getNodeMgr().getClusterInfo();
                result = new SystemInfoService();
                minTimes = 0;
                dstTable.isCloudNativeTableOrMaterializedView();
                result = true;
                minTimes = 0;
                dstTable.enableTabletWriteLog();
                result = false;
                minTimes = 0;
            }
        };

        OlapTableSink sink = buildSinkForReplicaCountTest(tuple, (short) 3);
        sink.init(new TUniqueId(1, 2), 3, 4, 1000);
        sink.complete();

        TOlapTableSink tSink = sink.toThrift().getOlap_table_sink();
        Assertions.assertFalse(tSink.isSetEnable_tablet_write_log());
    }

    /**
     * A CN writes what an older one cannot publish only when the sink says that all alive nodes run its version. So the
     * sink says nothing while they run different versions, as in a rolling upgrade.
     */
    @Test
    public void testCloudNativePrimaryKeySinkCarriesCommonNodeVersion(@Mocked GlobalStateMgr globalStateMgr,
            @Mocked GlobalTransactionMgr globalTransactionMgr) throws StarRocksException {
        TupleDescriptor tuple = getTuple();
        SystemInfoService nodes = new SystemInfoService();
        addAliveComputeNode(nodes, 1, "new-version");
        ComputeNode lastNode = addAliveComputeNode(nodes, 2, "old-version");
        new Expectations() {
            {
                GlobalStateMgr.getCurrentState();
                result = globalStateMgr;
                minTimes = 0;
                globalStateMgr.getGlobalTransactionMgr();
                result = globalTransactionMgr;
                minTimes = 0;
                globalStateMgr.getNodeMgr().getClusterInfo();
                result = nodes;
                minTimes = 0;
                dstTable.isCloudNativeTableOrMaterializedView();
                result = true;
                minTimes = 0;
                dstTable.getKeysType();
                result = KeysType.PRIMARY_KEYS;
                minTimes = 0;
            }
        };

        OlapTableSink sink = buildSinkForReplicaCountTest(tuple, (short) 3);
        sink.init(new TUniqueId(1, 2), 3, 4, 1000);
        Assertions.assertFalse(sink.toThrift().getOlap_table_sink().isSetCommon_node_version());

        lastNode.setVersion("new-version");
        sink.init(new TUniqueId(1, 2), 3, 4, 1000);
        Assertions.assertEquals("new-version", sink.toThrift().getOlap_table_sink().getCommon_node_version());
    }

    /**
     * The nodes of an external table's cluster write and publish the load. Their versions are not known here, and the
     * versions of this cluster's nodes say nothing about them.
     */
    @Test
    public void testExternalCloudNativeTableSinkCarriesNoCommonNodeVersion(@Injectable ExternalOlapTable extTable,
            @Mocked GlobalStateMgr globalStateMgr,
            @Mocked GlobalTransactionMgr globalTransactionMgr) throws StarRocksException {
        TupleDescriptor tuple = getTuple();
        SystemInfoService nodes = new SystemInfoService();
        addAliveComputeNode(nodes, 1, "new-version");
        SystemInfoService externalNodes = new SystemInfoService();
        addAliveComputeNode(externalNodes, 2, "");
        new Expectations() {
            {
                GlobalStateMgr.getCurrentState();
                result = globalStateMgr;
                minTimes = 0;
                globalStateMgr.getGlobalTransactionMgr();
                result = globalTransactionMgr;
                minTimes = 0;
                globalStateMgr.getNodeMgr().getClusterInfo();
                result = nodes;
                minTimes = 0;
                extTable.isCloudNativeTableOrMaterializedView();
                result = false;
                minTimes = 0;
                extTable.isOlapExternalTable();
                result = true;
                minTimes = 0;
                extTable.isSourceTableCloudNativeTableOrMaterializedView();
                result = true;
                minTimes = 0;
                extTable.getExternalSystemInfoService();
                result = externalNodes;
                minTimes = 0;
                extTable.getKeysType();
                result = KeysType.PRIMARY_KEYS;
                minTimes = 0;
            }
        };

        OlapTableSink sink = buildSinkForReplicaCountTest(tuple, extTable, (short) 3);
        sink.init(new TUniqueId(1, 2), 3, 4, 1000);
        TOlapTableSink tSink = sink.toThrift().getOlap_table_sink();
        Assertions.assertTrue(tSink.isIs_lake_table());
        Assertions.assertFalse(tSink.isSetCommon_node_version());
        // The nodes of this cluster do have a common version. The sink must not carry it.
        Assertions.assertEquals("new-version",
                GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getCommonVersionOfAliveNodes());
    }

    private static ComputeNode addAliveComputeNode(SystemInfoService nodes, long id, String version) {
        ComputeNode node = new ComputeNode(id, "127.0.0." + id, 9050);
        node.setAlive(true);
        node.setVersion(version);
        nodes.addComputeNode(node);
        return node;
    }

    /**
     * TOlapTableSink.enable_multi_node_write has to be true of every location this load will ever
     * receive, and the one the planner builds is not all of them: automatic partitioning creates
     * partitions DURING the load and FrontendServiceImpl.buildCreatePartitionResponse hands those
     * back long afterwards. createLocation records the width it resolved on the transaction exactly
     * when that can happen, and the flag is derived from that width rather than only from the
     * location built here -- which in this test carries no multi-node tablet at all, so the flag can
     * come from nowhere else.
     *
     * <p>The order is the point. A spread node list reaching BE without this flag is read as a
     * REPLICA set, and every row is written to every node in it.
     */
    @Test
    public void testMultiNodeWriteFlagFollowsTheRecordedWidth(@Mocked GlobalStateMgr globalStateMgr,
                                                              @Mocked GlobalTransactionMgr globalTransactionMgr)
            throws StarRocksException {
        TupleDescriptor tuple = getTuple();
        TransactionState spreadingTxn = new TransactionState();
        // dstTable is the @Injectable OlapTable whose getId() the Expectations below pin to 1.
        spreadingTxn.setMultiNodeWriteWidth(1L, 3);
        new Expectations() {
            {
                GlobalStateMgr.getCurrentState();
                result = globalStateMgr;
                minTimes = 0;
                globalStateMgr.getGlobalTransactionMgr();
                result = globalTransactionMgr;
                minTimes = 0;
                globalTransactionMgr.reserveExplicitTransactionLayout(anyLong, anyLong, anyLong);
                result = null;
                minTimes = 0;
                globalTransactionMgr.getTransactionState(anyLong, anyLong);
                result = spreadingTxn;
                minTimes = 0;
                globalStateMgr.getNodeMgr().getClusterInfo();
                result = new SystemInfoService();
                minTimes = 0;
                dstTable.isCloudNativeTableOrMaterializedView();
                result = true;
                minTimes = 0;
            }
        };

        OlapTableSink sink = buildSinkForReplicaCountTest(tuple, (short) 1);
        sink.init(new TUniqueId(1, 2), 3, 4, 1000);
        sink.complete();

        TOlapTableSink tSink = sink.toThrift().getOlap_table_sink();
        Assertions.assertFalse(OlapTableSink.hasMultiNodeTablet(tSink.getLocation()),
                "this location is built one node per tablet; the flag must not be coming from it");
        Assertions.assertTrue(tSink.isEnable_multi_node_write(),
                "a load that will spread a runtime-created partition must tell BE so before the "
                        + "create-partition path can hand one back");
    }

    /**
     * The width is per TABLE, not per transaction. A multi-table Broker Load plans one sink per
     * table on a single txn id -- {@code BrokerLoadJob.buildLoadingTasksUnderReadLock} calls
     * {@code task.prepare()} inside the per-table loop -- and only some of those tables may be
     * eligible. An eligible table's width must not turn on this table's flag: every input to the
     * decision (file bundling, colocate MV, and the estimated size the width is derived from) is
     * that other table's, and nothing here established this one's eligibility.
     */
    @Test
    public void testMultiNodeWriteFlagIgnoresAnotherTablesWidth(@Mocked GlobalStateMgr globalStateMgr,
                                                                @Mocked GlobalTransactionMgr globalTransactionMgr)
            throws StarRocksException {
        TupleDescriptor tuple = getTuple();
        TransactionState otherTableSpread = new TransactionState();
        // dstTable's id is pinned to 1 below; some other table in this transaction resolved 3.
        otherTableSpread.setMultiNodeWriteWidth(2L, 3);
        new Expectations() {
            {
                GlobalStateMgr.getCurrentState();
                result = globalStateMgr;
                minTimes = 0;
                globalStateMgr.getGlobalTransactionMgr();
                result = globalTransactionMgr;
                minTimes = 0;
                globalTransactionMgr.reserveExplicitTransactionLayout(anyLong, anyLong, anyLong);
                result = null;
                minTimes = 0;
                globalTransactionMgr.getTransactionState(anyLong, anyLong);
                result = otherTableSpread;
                minTimes = 0;
                globalStateMgr.getNodeMgr().getClusterInfo();
                result = new SystemInfoService();
                minTimes = 0;
                dstTable.isCloudNativeTableOrMaterializedView();
                result = true;
                minTimes = 0;
            }
        };

        OlapTableSink sink = buildSinkForReplicaCountTest(tuple, (short) 1);
        sink.init(new TUniqueId(1, 2), 3, 4, 1000);
        sink.complete();

        Assertions.assertFalse(sink.toThrift().getOlap_table_sink().isEnable_multi_node_write(),
                "another table's width must not enable the shard-set reading for this one");
    }

    /**
     * The other half of the same rule: a load the planner did not record a width for spreads
     * nothing, now or later, so the flag stays off and BE keeps the behaviour that existed before
     * multi-node write.
     */
    @Test
    public void testMultiNodeWriteFlagStaysOffWithoutARecordedWidth(@Mocked GlobalStateMgr globalStateMgr,
                                                                    @Mocked GlobalTransactionMgr globalTransactionMgr)
            throws StarRocksException {
        TupleDescriptor tuple = getTuple();
        new Expectations() {
            {
                GlobalStateMgr.getCurrentState();
                result = globalStateMgr;
                minTimes = 0;
                globalStateMgr.getGlobalTransactionMgr();
                result = globalTransactionMgr;
                minTimes = 0;
                globalTransactionMgr.reserveExplicitTransactionLayout(anyLong, anyLong, anyLong);
                result = null;
                minTimes = 0;
                globalTransactionMgr.getTransactionState(anyLong, anyLong);
                result = new TransactionState();
                minTimes = 0;
                globalStateMgr.getNodeMgr().getClusterInfo();
                result = new SystemInfoService();
                minTimes = 0;
                dstTable.isCloudNativeTableOrMaterializedView();
                result = true;
                minTimes = 0;
            }
        };

        OlapTableSink sink = buildSinkForReplicaCountTest(tuple, (short) 1);
        sink.init(new TUniqueId(1, 2), 3, 4, 1000);
        sink.complete();

        Assertions.assertFalse(sink.toThrift().getOlap_table_sink().isEnable_multi_node_write());
    }

    /**
     * A cross-cluster INSERT whose destination is an ExternalOlapTable backed by a cloud-native
     * source table is a lake write too -- init() derives is_lake_table from exactly that composite
     * condition. The replica count has to follow the same predicate: judged only by
     * isCloudNativeTableOrMaterializedView(), such a destination keeps shipping the source table's
     * stored replication_num and the quorum threshold stays raised on a single-copy write.
     */
    @Test
    public void testExternalCloudNativeTableReportsSingleReplica(@Injectable ExternalOlapTable extTable,
                                                                 @Mocked GlobalStateMgr globalStateMgr,
                                                                 @Mocked GlobalTransactionMgr globalTransactionMgr)
            throws StarRocksException {
        TupleDescriptor tuple = getTuple();
        new Expectations() {
            {
                GlobalStateMgr.getCurrentState();
                result = globalStateMgr;
                minTimes = 0;
                globalStateMgr.getGlobalTransactionMgr();
                result = globalTransactionMgr;
                minTimes = 0;
                globalStateMgr.getNodeMgr().getClusterInfo();
                result = new SystemInfoService();
                minTimes = 0;
                extTable.isCloudNativeTableOrMaterializedView();
                result = false;
                minTimes = 0;
                extTable.isOlapExternalTable();
                result = true;
                minTimes = 0;
                extTable.isSourceTableCloudNativeTableOrMaterializedView();
                result = true;
                minTimes = 0;
            }
        };

        OlapTableSink sink = buildSinkForReplicaCountTest(tuple, extTable, (short) 3);
        sink.init(new TUniqueId(1, 2), 3, 4, 1000);
        sink.complete();

        TOlapTableSink thriftSink = sink.toThrift().getOlap_table_sink();
        // Guard the invariant itself: the two must never disagree.
        Assertions.assertTrue(thriftSink.isIs_lake_table());
        Assertions.assertEquals(1, thriftSink.getNum_replicas(),
                "an external destination backed by a cloud-native table is still a single-copy write");
    }

    /** The shared-nothing path must keep using the table's real replication_num. */
    @Test
    public void testSharedNothingTableKeepsReplicationNum(@Mocked GlobalStateMgr globalStateMgr,
                                                          @Mocked GlobalTransactionMgr globalTransactionMgr)
            throws StarRocksException {
        TupleDescriptor tuple = getTuple();
        new Expectations() {
            {
                GlobalStateMgr.getCurrentState();
                result = globalStateMgr;
                minTimes = 0;
                globalStateMgr.getGlobalTransactionMgr();
                result = globalTransactionMgr;
                minTimes = 0;
                globalTransactionMgr.reserveExplicitTransactionLayout(anyLong, anyLong, anyLong);
                result = null;
                minTimes = 0;
                globalTransactionMgr.getTransactionState(anyLong, anyLong);
                result = new TransactionState();
                minTimes = 0;
                globalStateMgr.getNodeMgr().getClusterInfo();
                result = new SystemInfoService();
                minTimes = 0;
                dstTable.isCloudNativeTableOrMaterializedView();
                result = false;
                minTimes = 0;
            }
        };

        OlapTableSink sink = buildSinkForReplicaCountTest(tuple, (short) 3);
        sink.init(new TUniqueId(1, 2), 3, 4, 1000);
        sink.complete();

        Assertions.assertEquals(3, sink.toThrift().getOlap_table_sink().getNum_replicas());
    }

    @Test
    public void testImmutablePartition(@Mocked GlobalStateMgr globalStateMgr,
                                       @Mocked GlobalTransactionMgr globalTransactionMgr) throws StarRocksException {
        TupleDescriptor tuple = getTuple();
        SinglePartitionInfo partInfo = new SinglePartitionInfo();
        partInfo.setReplicationNum(2, (short) 3);
        MaterializedIndex index = new MaterializedIndex(2, MaterializedIndex.IndexState.NORMAL);
        RandomDistributionInfo distInfo = new RandomDistributionInfo(3);
        Partition partition = new Partition(2, 22, "p1", index, distInfo);

        PhysicalPartition physicalPartition = new PhysicalPartition(3, 2, index);
        partition.addSubPartition(physicalPartition);

        physicalPartition = new PhysicalPartition(4, 2, index);
        physicalPartition.setImmutable(true);
        partition.addSubPartition(physicalPartition);

        LOG.info("partition is {}", partition);

        new Expectations() {
            {
                GlobalStateMgr.getCurrentState();
                result = globalStateMgr;
                globalStateMgr.getGlobalTransactionMgr();
                result = globalTransactionMgr;
                globalTransactionMgr.reserveExplicitTransactionLayout(anyLong, anyLong, anyLong);
                result = null;
                globalTransactionMgr.getTransactionState(anyLong, anyLong);
                result = new TransactionState();
                globalStateMgr.getNodeMgr().getClusterInfo();
                result = new SystemInfoService();
                dstTable.getId();
                result = 1;
                dstTable.getPartitionInfo();
                result = partInfo;
                dstTable.getPartitions();
                result = Lists.newArrayList(partition);
                dstTable.getPartition(2L);
                result = partition;
                dstTable.getDefaultDistributionInfo();
                result = distInfo;
            }
        };

        OlapTableSink sink = new OlapTableSink(dstTable, tuple, Lists.newArrayList(2L),
                TWriteQuorumType.MAJORITY, false, false, false);
        sink.setAutomaticBucketSize(1);
        sink.init(new TUniqueId(1, 2), 3, 4, 1000);
        sink.complete();
        LOG.info("sink is {}", sink.toThrift());
        LOG.info("{}", sink.getExplainString("", TExplainLevel.NORMAL));
    }

    @Test
    public void testInitialOpenPartition(@Mocked GlobalStateMgr globalStateMgr,
                                         @Mocked GlobalTransactionMgr globalTransactionMgr) throws StarRocksException {
        TupleDescriptor tuple = getTuple();
        SinglePartitionInfo partInfo = new SinglePartitionInfo();
        partInfo.setReplicationNum(2, (short) 3);
        MaterializedIndex index = new MaterializedIndex(2, MaterializedIndex.IndexState.NORMAL);
        RandomDistributionInfo distInfo = new RandomDistributionInfo(3);
        Partition partition = new Partition(2, 22, "p1", index, distInfo);

        PhysicalPartition physicalPartition = new PhysicalPartition(3, 2, index);
        partition.addSubPartition(physicalPartition);

        physicalPartition = new PhysicalPartition(4, 2, index);
        physicalPartition.setImmutable(true);
        partition.addSubPartition(physicalPartition);

        LOG.info("partition is {}", partition);

        new Expectations() {
            {
                GlobalStateMgr.getCurrentState();
                result = globalStateMgr;
                globalStateMgr.getGlobalTransactionMgr();
                result = globalTransactionMgr;
                globalTransactionMgr.reserveExplicitTransactionLayout(anyLong, anyLong, anyLong);
                result = null;
                globalTransactionMgr.getTransactionState(anyLong, anyLong);
                result = new TransactionState();
                globalStateMgr.getNodeMgr().getClusterInfo();
                result = new SystemInfoService();
                dstTable.getId();
                result = 1;
                dstTable.getPartitionInfo();
                result = partInfo;
                dstTable.getPartitions();
                result = Lists.newArrayList(partition);
                dstTable.getPartition(2L);
                result = partition;
                dstTable.getDefaultDistributionInfo();
                result = distInfo;
            }
        };

        long savedMax = Config.max_load_initial_open_partition_number;
        Config.max_load_initial_open_partition_number = 1;
        try {
            OlapTableSink sink = new OlapTableSink(dstTable, tuple, Lists.newArrayList(2L),
                    TWriteQuorumType.MAJORITY, false, false, true);
            sink.setAutomaticBucketSize(1);
            sink.init(new TUniqueId(1, 2), 3, 4, 1000);
            sink.complete();
            LOG.info("sink is {}", sink.toThrift());
            LOG.info("{}", sink.getExplainString("", TExplainLevel.NORMAL));
        } finally {
            Config.max_load_initial_open_partition_number = savedMax;
        }
    }

    @Test
    public void testGetOpenPartitionsListOpensAllUnderLargeGlobalCap(@Mocked OlapTable mockTable) {
        List<Long> ids = Lists.newArrayList(10L, 20L, 30L, 40L, 50L);
        ListPartitionInfo listInfo = new ListPartitionInfo(PartitionType.LIST, Lists.newArrayList());

        new Expectations() {{
            mockTable.getState();
            result = OlapTable.OlapTableState.NORMAL;
            mockTable.getLoadInitialOpenPartitionNumber();
            result = TableProperty.INVALID;
            mockTable.getPartitionInfo();
            result = listInfo;
        }};

        OlapTableSink sink = new OlapTableSink(mockTable, getTuple(), ids,
                TWriteQuorumType.MAJORITY, false, false, true);

        long savedConfig = Config.max_load_initial_open_partition_number;
        Config.max_load_initial_open_partition_number = 4096;
        try {
            List<Long> open = sink.getOpenPartitions();
            Assertions.assertEquals(Sets.newHashSet(ids), Sets.newHashSet(open),
                    "LIST should open all partitions when count is below the global cap");
        } finally {
            Config.max_load_initial_open_partition_number = savedConfig;
        }
    }

    @Test
    public void testGetOpenPartitionsListCappedByGlobalMax(@Mocked OlapTable mockTable) {
        List<Long> ids = Lists.newArrayList(10L, 20L, 30L, 40L, 50L);
        ListPartitionInfo listInfo = new ListPartitionInfo(PartitionType.LIST, Lists.newArrayList());

        new Expectations() {{
            mockTable.getState();
            result = OlapTable.OlapTableState.NORMAL;
            mockTable.getLoadInitialOpenPartitionNumber();
            result = TableProperty.INVALID;
            mockTable.getPartitionInfo();
            result = listInfo;
            mockTable.getDoubleWritePartitions();
            result = Maps.newHashMap();
        }};

        OlapTableSink sink = new OlapTableSink(mockTable, getTuple(), ids,
                TWriteQuorumType.MAJORITY, false, false, true);

        long savedConfig = Config.max_load_initial_open_partition_number;
        Config.max_load_initial_open_partition_number = 2;
        try {
            List<Long> open = sink.getOpenPartitions();
            Assertions.assertEquals(Sets.newHashSet(40L, 50L), Sets.newHashSet(open),
                    "LIST should be capped by max_load_initial_open_partition_number when partitions exceed it");
        } finally {
            Config.max_load_initial_open_partition_number = savedConfig;
        }
    }

    @Test
    public void testGetOpenPartitionsTablePropertyCapsTheSet(@Mocked OlapTable mockTable) {
        List<Long> ids = Lists.newArrayList(10L, 20L, 30L, 40L, 50L);

        new Expectations() {{
            mockTable.getState();
            result = OlapTable.OlapTableState.NORMAL;
            mockTable.getLoadInitialOpenPartitionNumber();
            result = 2;
            mockTable.getDoubleWritePartitions();
            result = Maps.newHashMap();
        }};

        OlapTableSink sink = new OlapTableSink(mockTable, getTuple(), ids,
                TWriteQuorumType.MAJORITY, false, false, true);

        List<Long> open = sink.getOpenPartitions();
        Assertions.assertEquals(Sets.newHashSet(40L, 50L), Sets.newHashSet(open),
                "Table property load_initial_open_partition_number should cap the open set to the newest N");
    }

    @Test
    public void testGetOpenPartitionsTablePropertyBypassesGlobalCap(@Mocked OlapTable mockTable) {
        List<Long> ids = Lists.newArrayList(10L, 20L, 30L, 40L, 50L);

        new Expectations() {{
            mockTable.getState();
            result = OlapTable.OlapTableState.NORMAL;
            mockTable.getLoadInitialOpenPartitionNumber();
            result = 5;
        }};

        OlapTableSink sink = new OlapTableSink(mockTable, getTuple(), ids,
                TWriteQuorumType.MAJORITY, false, false, true);

        long savedConfig = Config.max_load_initial_open_partition_number;
        Config.max_load_initial_open_partition_number = 2;
        try {
            List<Long> open = sink.getOpenPartitions();
            Assertions.assertEquals(Sets.newHashSet(ids), Sets.newHashSet(open),
                    "Table property should bypass the global cap and open all 5 partitions");
        } finally {
            Config.max_load_initial_open_partition_number = savedConfig;
        }
    }

    @Test
    public void testGetOpenPartitionsRangeStreamingLoadKeeps32(@Mocked OlapTable mockTable) {
        List<Long> ids = Lists.newArrayList();
        for (long i = 1; i <= 40; i++) {
            ids.add(i);
        }
        RangePartitionInfo rangeInfo = new RangePartitionInfo();
        Deencapsulation.setField(rangeInfo, "type", PartitionType.RANGE);

        new Expectations() {{
            mockTable.getState();
            result = OlapTable.OlapTableState.NORMAL;
            mockTable.getLoadInitialOpenPartitionNumber();
            result = TableProperty.INVALID;
            mockTable.getPartitionInfo();
            result = rangeInfo;
            mockTable.getDoubleWritePartitions();
            result = Maps.newHashMap();
        }};

        OlapTableSink sink = new OlapTableSink(mockTable, getTuple(), ids,
                TWriteQuorumType.MAJORITY, false, false, true);
        sink.setIsStreamingLoad(true);

        long savedConfig = Config.max_load_initial_open_partition_number;
        Config.max_load_initial_open_partition_number = 4096;
        try {
            List<Long> open = sink.getOpenPartitions();
            Assertions.assertEquals(32, open.size(),
                    "RANGE + streaming load should keep the conservative latest-32 cap");
            Set<Long> expected = Sets.newHashSet();
            for (long i = 9; i <= 40; i++) {
                expected.add(i);
            }
            Assertions.assertEquals(expected, Sets.newHashSet(open),
                    "RANGE + streaming load should open the newest 32 partition ids");
        } finally {
            Config.max_load_initial_open_partition_number = savedConfig;
        }
    }

    @Test
    public void testGetOpenPartitionsRangeNonStreamingOpensAll(@Mocked OlapTable mockTable) {
        List<Long> ids = Lists.newArrayList(10L, 20L, 30L, 40L, 50L);
        RangePartitionInfo rangeInfo = new RangePartitionInfo();
        Deencapsulation.setField(rangeInfo, "type", PartitionType.RANGE);

        new Expectations() {{
            mockTable.getState();
            result = OlapTable.OlapTableState.NORMAL;
            mockTable.getLoadInitialOpenPartitionNumber();
            result = TableProperty.INVALID;
            mockTable.getPartitionInfo();
            result = rangeInfo;
        }};

        OlapTableSink sink = new OlapTableSink(mockTable, getTuple(), ids,
                TWriteQuorumType.MAJORITY, false, false, true);

        long savedConfig = Config.max_load_initial_open_partition_number;
        Config.max_load_initial_open_partition_number = 4096;
        try {
            List<Long> open = sink.getOpenPartitions();
            Assertions.assertEquals(Sets.newHashSet(ids), Sets.newHashSet(open),
                    "RANGE + non-streaming load should open all partitions when below the global cap");
        } finally {
            Config.max_load_initial_open_partition_number = savedConfig;
        }
    }

    @Test
    public void testGetOpenPartitionsRangeNonStreamingCappedByGlobalMax(@Mocked OlapTable mockTable) {
        List<Long> ids = Lists.newArrayList(10L, 20L, 30L, 40L, 50L);
        RangePartitionInfo rangeInfo = new RangePartitionInfo();
        Deencapsulation.setField(rangeInfo, "type", PartitionType.RANGE);

        new Expectations() {{
            mockTable.getState();
            result = OlapTable.OlapTableState.NORMAL;
            mockTable.getLoadInitialOpenPartitionNumber();
            result = TableProperty.INVALID;
            mockTable.getPartitionInfo();
            result = rangeInfo;
            mockTable.getDoubleWritePartitions();
            result = Maps.newHashMap();
        }};

        OlapTableSink sink = new OlapTableSink(mockTable, getTuple(), ids,
                TWriteQuorumType.MAJORITY, false, false, true);

        long savedConfig = Config.max_load_initial_open_partition_number;
        Config.max_load_initial_open_partition_number = 3;
        try {
            List<Long> open = sink.getOpenPartitions();
            Assertions.assertEquals(Sets.newHashSet(30L, 40L, 50L), Sets.newHashSet(open),
                    "RANGE + non-streaming load should respect the global cap when set lower");
        } finally {
            Config.max_load_initial_open_partition_number = savedConfig;
        }
    }

    @Test
    public void testSchemaChangeOpenPartition(@Mocked GlobalStateMgr globalStateMgr,
                                              @Mocked GlobalTransactionMgr globalTransactionMgr) throws StarRocksException {
        TupleDescriptor tuple = getTuple();
        SinglePartitionInfo partInfo = new SinglePartitionInfo();
        partInfo.setReplicationNum(2, (short) 3);
        MaterializedIndex index = new MaterializedIndex(2, MaterializedIndex.IndexState.NORMAL);
        RandomDistributionInfo distInfo = new RandomDistributionInfo(3);
        Partition partition = new Partition(2, 22, "p1", index, distInfo);

        PhysicalPartition physicalPartition = new PhysicalPartition(3, 2, index);
        partition.addSubPartition(physicalPartition);

        physicalPartition = new PhysicalPartition(4, 2, index);
        physicalPartition.setImmutable(true);
        partition.addSubPartition(physicalPartition);

        new Expectations() {
            {
                GlobalStateMgr.getCurrentState();
                result = globalStateMgr;
                globalStateMgr.getGlobalTransactionMgr();
                result = globalTransactionMgr;
                globalTransactionMgr.reserveExplicitTransactionLayout(anyLong, anyLong, anyLong);
                result = null;
                globalTransactionMgr.getTransactionState(anyLong, anyLong);
                result = new TransactionState();
                globalStateMgr.getNodeMgr().getClusterInfo();
                result = new SystemInfoService();
                dstTable.getId();
                result = 1;
                dstTable.getPartitionInfo();
                result = partInfo;
                dstTable.getPartitions();
                result = Lists.newArrayList(partition);
                dstTable.getPartition(2L);
                result = partition;
                dstTable.getState();
                result = OlapTable.OlapTableState.SCHEMA_CHANGE;
                dstTable.getDefaultDistributionInfo();
                result = distInfo;
            }
        };

        OlapTableSink sink = new OlapTableSink(dstTable, tuple, Lists.newArrayList(2L),
                TWriteQuorumType.MAJORITY, false, false, true);
        sink.setAutomaticBucketSize(1);
        sink.init(new TUniqueId(1, 2), 3, 4, 1000);
        sink.complete();
        LOG.info("sink is {}", sink.toThrift());
        LOG.info("{}", sink.getExplainString("", TExplainLevel.NORMAL));
    }

    @Test
    public void testFindPrimaryReplica() throws StarRocksException {

        //init be node
        Backend be1 = new Backend(1001L, "127.0.0.1", 9050);
        Backend be2 = new Backend(1002L, "127.0.0.2", 9050);
        Backend be3 = new Backend(1003L, "127.0.0.3", 9050);
        be1.setAlive(true);
        be2.setAlive(false);
        be3.setAlive(true);

        Map<Long, Backend> idToBackendRef = new HashMap<>();
        idToBackendRef.put(be1.getId(), be1);
        idToBackendRef.put(be2.getId(), be2);
        idToBackendRef.put(be3.getId(), be3);
        new MockUp<SystemInfoService>() {
            @Mock
            public Backend getBackend(long backendId) {
                return idToBackendRef.get(backendId);
            }
        };
        //init primary replica num for be node
        Map<Long, Long> bePrimaryMap = new HashMap<>();
        bePrimaryMap.put(be1.getId(), 2L);
        bePrimaryMap.put(be2.getId(), 0L);
        bePrimaryMap.put(be3.getId(), 1L);

        OlapTable olapTable = new OlapTable();
        SystemInfoService infoService = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
        MaterializedIndex index = new MaterializedIndex(1L, MaterializedIndex.IndexState.NORMAL);
        List<Long> selectedBackedIds = Lists.newArrayList();

        //1.check primary replica selection in multiple replica
        Replica replica1 = new Replica(11L, be1.getId(), Replica.ReplicaState.NORMAL, 1, 0);
        Replica replica2 = new Replica(22L, be2.getId(), Replica.ReplicaState.NORMAL, 1, 0);
        Replica replica3 = new Replica(33L, be3.getId(), Replica.ReplicaState.NORMAL, 1, 0);
        replica1.setLastWriteFail(false);
        replica2.setLastWriteFail(false);
        replica3.setLastWriteFail(false);
        List<Replica> multipleReplicaList = new ArrayList<>();
        multipleReplicaList.add(replica1);
        multipleReplicaList.add(replica2);
        multipleReplicaList.add(replica3);

        int lowUsageIndex1 = OlapTableSink.findPrimaryReplica(olapTable, bePrimaryMap, infoService,
                index, selectedBackedIds, multipleReplicaList);
        //note: even though in bePrimaryMap, primary replica num in be2 < primary replica num in be3,
        //      but be2 is in shutting down, so choose replica3 as primary replica.
        Assertions.assertEquals(multipleReplicaList.get(lowUsageIndex1).getId(), replica3.getId());
        Assertions.assertEquals(multipleReplicaList.get(lowUsageIndex1).getBackendId(), be3.getId());

        //2.check primary replica selection in single replica
        Replica replica4 = new Replica(44L, be2.getId(), Replica.ReplicaState.NORMAL, 1, 0);
        replica4.setLastWriteFail(false);
        List<Replica> singleReplicaList = new ArrayList<>();
        singleReplicaList.add(replica4);

        int lowUsageIndex2 = OlapTableSink.findPrimaryReplica(olapTable, bePrimaryMap, infoService,
                index, selectedBackedIds, singleReplicaList);
        //note: even though be2 is in shutting down, to ensure the load job can be loaded normally,
        //      be2 SHUTDOWN status could not be checked, so choose replica4 as primary replica. 
        Assertions.assertEquals(singleReplicaList.get(lowUsageIndex2).getId(), replica4.getId());
        Assertions.assertEquals(singleReplicaList.get(lowUsageIndex2).getBackendId(), be2.getId());
    }

    @Test
    public void testFindPrimaryReplicaSkipDecommission() throws StarRocksException {
        Backend be1 = new Backend(2001L, "127.0.0.1", 9050);
        Backend be2 = new Backend(2002L, "127.0.0.2", 9050);
        Backend be3 = new Backend(2003L, "127.0.0.3", 9050);
        be1.setAlive(true);
        be2.setAlive(true);
        be3.setAlive(true);

        Map<Long, Backend> idToBackendRef = new HashMap<>();
        idToBackendRef.put(be1.getId(), be1);
        idToBackendRef.put(be2.getId(), be2);
        idToBackendRef.put(be3.getId(), be3);
        new MockUp<SystemInfoService>() {
            @Mock
            public Backend getBackend(long backendId) {
                return idToBackendRef.get(backendId);
            }
        };

        //be1 hosts the fewest primaries, so without the DECOMMISSION check it would be selected
        Map<Long, Long> bePrimaryMap = new HashMap<>();
        bePrimaryMap.put(be1.getId(), 0L);
        bePrimaryMap.put(be2.getId(), 1L);
        bePrimaryMap.put(be3.getId(), 2L);

        OlapTable olapTable = new OlapTable();
        SystemInfoService infoService = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
        MaterializedIndex index = new MaterializedIndex(1L, MaterializedIndex.IndexState.NORMAL);
        List<Long> selectedBackedIds = Lists.newArrayList();

        //1.a replica being decommissioned must not be selected while other candidates exist
        Replica decommissioned = new Replica(55L, be1.getId(), Replica.ReplicaState.DECOMMISSION, 1, 0);
        Replica normal1 = new Replica(66L, be2.getId(), Replica.ReplicaState.NORMAL, 1, 0);
        Replica normal2 = new Replica(77L, be3.getId(), Replica.ReplicaState.NORMAL, 1, 0);
        decommissioned.setLastWriteFail(false);
        normal1.setLastWriteFail(false);
        normal2.setLastWriteFail(false);
        List<Replica> replicaList = new ArrayList<>();
        replicaList.add(decommissioned);
        replicaList.add(normal1);
        replicaList.add(normal2);

        int lowUsageIndex1 = OlapTableSink.findPrimaryReplica(olapTable, bePrimaryMap, infoService,
                index, selectedBackedIds, replicaList);
        Assertions.assertEquals(normal1.getId(), replicaList.get(lowUsageIndex1).getId());
        Assertions.assertEquals(be2.getId(), replicaList.get(lowUsageIndex1).getBackendId());

        //2.fall back to the decommissioned replica when it is the only candidate
        List<Replica> onlyDecommissionedList = new ArrayList<>();
        onlyDecommissionedList.add(decommissioned);

        int lowUsageIndex2 = OlapTableSink.findPrimaryReplica(olapTable, bePrimaryMap, infoService,
                index, selectedBackedIds, onlyDecommissionedList);
        Assertions.assertEquals(decommissioned.getId(), onlyDecommissionedList.get(lowUsageIndex2).getId());
    }

    private static final List<List<Long>> EXPECTED_LAKE_BATCHES =
            List.of(List.of(100L, 101L, 102L), List.of(103L, 104L, 105L), List.of(106L));

    private static class RecordingWarehouseManager extends MockedWarehouseManager {
        final List<List<Long>> batches = new ArrayList<>();
        final List<Long> fallbacks = new ArrayList<>();
        int failBatch;

        @Override
        public Map<Long, List<Long>> getAllComputeNodeIdsAssignToTablets(ComputeResource resource, List<Long> ids) {
            batches.add(List.copyOf(ids));
            if (batches.size() == failBatch) {
                return null;
            }
            Map<Long, List<Long>> routes = super.getAllComputeNodeIdsAssignToTablets(resource, ids);
            // A missing tablet and a dead owner in an otherwise successful batch.
            routes.remove(101L);
            routes.replace(104L, List.of(999L));
            return routes;
        }

        @Override
        public ComputeNode getComputeNodeAssignedToTablet(ComputeResource resource, long tabletId) {
            fallbacks.add(tabletId);
            return super.getComputeNodeAssignedToTablet(resource, tabletId);
        }
    }

    // With three writers, only the first index (two tablets) spreads its writes. At batch size
    // three, the first batch straddles both partitions and the last has just one tablet.
    private List<TTabletLocation> buildLakeLocations(GlobalStateMgr state, RecordingWarehouseManager warehouse,
                                                      int batchSize) throws Exception {
        return buildLakeLocations(state, warehouse, batchSize, 100L);
    }

    private List<TTabletLocation> buildLakeLocations(GlobalStateMgr state, RecordingWarehouseManager warehouse,
                                                      int batchSize, long firstTabletId) throws Exception {
        SystemInfoService info = new SystemInfoService();
        new Expectations() {
            {
                GlobalStateMgr.getCurrentState();
                result = state;
                state.getNodeMgr().getClusterInfo();
                result = info;
                state.getWarehouseMgr();
                result = warehouse;
            }
        };
        List<ComputeNode> nodes = new ArrayList<>();
        for (int i = 0; i < 3; ++i) {
            ComputeNode node = new ComputeNode(10001L + i, "127.0.0.1", 9071 + i);
            node.updateOnce(1, 2, 3);
            info.addComputeNode(node);
            nodes.add(node);
        }
        warehouse.setAllComputeNodeIds(List.of(10001L, 10002L, 10003L));
        warehouse.setAliveComputeNodes(nodes);
        warehouse.setComputeNodeIdsAssignToTablet(Set.of(10001L));
        warehouse.setComputeNodesAssignedToTablet(Set.of(nodes.get(1)));

        Column key = new Column("k", IntegerType.BIGINT);
        PartitionInfo partitions = new ListPartitionInfo(PartitionType.LIST, List.of(key));
        HashDistributionInfo distribution = new HashDistributionInfo(2, List.of(key));
        LakeTable table = new LakeTable(1L, "t", List.of(key), KeysType.PRIMARY_KEYS, partitions, distribution);
        TOlapTablePartitionParam param = new TOlapTablePartitionParam();
        long tabletId = firstTabletId;
        for (int count : List.of(2, 5)) {
            long partitionId = 10L + count;
            long physicalId = 20L + count;
            partitions.setReplicationNum(partitionId, (short) 1);
            MaterializedIndex index = new MaterializedIndex(30L + count, MaterializedIndex.IndexState.NORMAL);
            for (int i = 0; i < count; ++i) {
                index.addTablet(new LakeTablet(tabletId++), null, false);
            }
            table.addPartition(new Partition(partitionId, physicalId, "p" + count, index, distribution));
            param.addToPartitions(new TOlapTablePartition().setId(physicalId));
        }
        int saved = Config.star_client_get_shard_info_batch_size;
        try {
            Config.star_client_get_shard_info_batch_size = batchSize;
            return OlapTableSink.createLocation(table, param, false, WarehouseManager.DEFAULT_RESOURCE, null, 3)
                    .getTablets();
        } finally {
            Config.star_client_get_shard_info_batch_size = saved;
        }
    }

    @Test
    public void testLakeLocationBatches(@Mocked GlobalStateMgr state) throws Exception {
        RecordingWarehouseManager warehouse = new RecordingWarehouseManager();
        List<TTabletLocation> locations = buildLakeLocations(state, warehouse, 3);
        Assertions.assertEquals(EXPECTED_LAKE_BATCHES, warehouse.batches);
        Assertions.assertEquals(List.of(101L, 104L), warehouse.fallbacks);
        Assertions.assertEquals(7, locations.size());
        for (int i = 0; i < locations.size(); ++i) {
            Assertions.assertEquals(100L + i, locations.get(i).getTablet_id());
        }
        Assertions.assertEquals(List.of(10001L, 10002L, 10003L), locations.get(0).getNode_ids());
        Assertions.assertEquals(List.of(10002L, 10003L, 10001L), locations.get(1).getNode_ids());
        List<Long> owner = locations.get(2).getNode_ids();
        Assertions.assertEquals(List.of(10001L), owner);
        Assertions.assertEquals(List.of(10002L), locations.get(4).getNode_ids());
        Assertions.assertSame(owner, locations.get(3).getNode_ids());
        Assertions.assertSame(owner, locations.get(5).getNode_ids());
        Assertions.assertSame(owner, locations.get(6).getNode_ids());
        assertThrows(UnsupportedOperationException.class, () -> owner.set(0, 10003L));
    }

    @Test
    public void testLakeLocationBuildsKeepFullAndPartialBatchesSeparate(@Mocked GlobalStateMgr state) throws Exception {
        RecordingWarehouseManager warehouse = new RecordingWarehouseManager();
        List<Long> firstIds = List.of(100L, 101L, 102L, 103L, 104L, 105L, 106L);
        List<Long> secondIds = List.of(200L, 201L, 202L, 203L, 204L, 205L, 206L);

        // The first build ends on a batch boundary. The second has only a pending batch.
        List<TTabletLocation> first = buildLakeLocations(state, warehouse, 7, 100L);
        Assertions.assertEquals(List.of(firstIds), warehouse.batches);
        List<TTabletLocation> second = buildLakeLocations(state, warehouse, 8, 200L);
        Assertions.assertEquals(List.of(firstIds, secondIds), warehouse.batches);
        Assertions.assertEquals(firstIds, first.stream().map(TTabletLocation::getTablet_id).toList());
        Assertions.assertEquals(secondIds, second.stream().map(TTabletLocation::getTablet_id).toList());
    }

    @Test
    public void testLakeLocationBuildFallsBackForFinalPartialBatch(@Mocked GlobalStateMgr state) throws Exception {
        RecordingWarehouseManager warehouse = new RecordingWarehouseManager();
        warehouse.failBatch = 3;
        List<TTabletLocation> locations = buildLakeLocations(state, warehouse, 3);
        Assertions.assertEquals(EXPECTED_LAKE_BATCHES, warehouse.batches);
        // The final batch contains only tablet 106. The first two batches have one missing or dead owner each.
        Assertions.assertEquals(List.of(101L, 104L, 106L), warehouse.fallbacks);
        Assertions.assertEquals(7, locations.size());
        Assertions.assertEquals(106L, locations.get(6).getTablet_id());
        Assertions.assertEquals(List.of(10002L), locations.get(6).getNode_ids());
    }

    @Test
    public void testLakeLocationResumesBatchingAfterMiddleBatchFailure(@Mocked GlobalStateMgr state) throws Exception {
        RecordingWarehouseManager warehouse = new RecordingWarehouseManager();
        warehouse.failBatch = 2;
        List<TTabletLocation> locations = buildLakeLocations(state, warehouse, 3);
        Assertions.assertEquals(EXPECTED_LAKE_BATCHES, warehouse.batches);
        // Tablet 101 is missing from the first response. Only the second batch needs a full fallback.
        Assertions.assertEquals(List.of(101L, 103L, 104L, 105L), warehouse.fallbacks);
        Assertions.assertEquals(7, locations.size());
        Assertions.assertEquals(List.of(10001L), locations.get(2).getNode_ids());
        Assertions.assertEquals(List.of(10002L), locations.get(3).getNode_ids());
        Assertions.assertSame(locations.get(2).getNode_ids(), locations.get(6).getNode_ids());
    }

    @Test
    public void testLakeLocationResumesBatchingAfterFirstBatchFailure(@Mocked GlobalStateMgr state) throws Exception {
        RecordingWarehouseManager warehouse = new RecordingWarehouseManager();
        warehouse.failBatch = 1;
        List<TTabletLocation> locations = buildLakeLocations(state, warehouse, 3);
        Assertions.assertEquals(EXPECTED_LAKE_BATCHES, warehouse.batches);
        // The second batch succeeds, but tablet 104 still needs a fallback because its owner is down.
        Assertions.assertEquals(List.of(100L, 101L, 102L, 104L), warehouse.fallbacks);
        Assertions.assertEquals(7, locations.size());
        Assertions.assertEquals(List.of(10002L), locations.get(2).getNode_ids());
        Assertions.assertEquals(List.of(10001L), locations.get(3).getNode_ids());
        Assertions.assertSame(locations.get(3).getNode_ids(), locations.get(6).getNode_ids());
    }

    @Test
    public void testLakeLocationMinimumBatchSize(@Mocked GlobalStateMgr state) throws Exception {
        RecordingWarehouseManager warehouse = new RecordingWarehouseManager();
        List<TTabletLocation> locations = buildLakeLocations(state, warehouse, 0);
        Assertions.assertEquals(7, warehouse.batches.size());
        for (int i = 0; i < warehouse.batches.size(); ++i) {
            Assertions.assertEquals(List.of(100L + i), warehouse.batches.get(i));
        }
        Assertions.assertEquals(List.of(101L, 104L), warehouse.fallbacks);
        Assertions.assertEquals(7, locations.size());
    }

    @Test
    public void testCreateLocationWithSharedDataMode(@Mocked GlobalStateMgr globalStateMgr) throws Exception {
        SystemInfoService sysInfoService = new SystemInfoService();
        MockedWarehouseManager warehouseManager = new MockedWarehouseManager();

        new MockUp<RunMode>() {
            @Mock
            public RunMode getCurrentRunMode() {
                return RunMode.SHARED_DATA;
            }
        };
        new Expectations() {
            {
                GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
                result = sysInfoService;
                GlobalStateMgr.getCurrentState();
                result = globalStateMgr;
                globalStateMgr.getNodeMgr().getClusterInfo();
                result = sysInfoService;
                GlobalStateMgr.getCurrentState().getWarehouseMgr();
                result = warehouseManager;
            }
        };

        // create two ComputeNodes
        ComputeNode node1 = new ComputeNode(10001L, "127.0.0.1", 9071);
        node1.updateOnce(1, 2, 3);
        BackendHbResponse shutdownResponse =
                new BackendHbResponse(node1.getId(), TStatusCode.SHUTDOWN, "BE is in shutting down");
        // Set node1 to status:SHUTDOWN
        Assertions.assertTrue(node1.handleHbResponse(shutdownResponse, false));
        Assertions.assertEquals(node1.getStatus(), ComputeNode.Status.SHUTDOWN);
        Assertions.assertFalse(node1.isAlive());

        ComputeNode node2 = new ComputeNode(10002L, "127.0.0.1", 9072);
        node2.updateOnce(1, 2, 3);

        warehouseManager.setAllComputeNodeIds(Lists.newArrayList(node1.getId(), node2.getId()));
        warehouseManager.setAliveComputeNodes(Lists.newArrayList(node2));
        warehouseManager.setComputeNodesAssignedToTablet(Sets.newHashSet(node1));

        sysInfoService.addComputeNode(node1);
        sysInfoService.addComputeNode(node2);

        long dbId = 1L;
        long tableId = 2L;
        long partitionId = 3L;
        long indexId = 4L;
        long tabletId = 5L;
        long physicalPartitionId = 6L;

        // Columns
        List<Column> columns = new ArrayList<Column>();
        Column k1 = new Column("k1", IntegerType.INT, true, null, "", "");
        columns.add(k1);

        LakeTablet tablet = new LakeTablet(tabletId);
        // Partition info and distribution info
        DistributionInfo distributionInfo = new HashDistributionInfo(1, Lists.newArrayList(k1));
        PartitionInfo partitionInfo = new SinglePartitionInfo();
        partitionInfo.setDataProperty(partitionId, new DataProperty(TStorageMedium.SSD));
        partitionInfo.setReplicationNum(partitionId, (short) 3);
        // Index
        MaterializedIndex index = new MaterializedIndex(indexId, MaterializedIndex.IndexState.NORMAL);
        TabletMeta tabletMeta = new TabletMeta(dbId, tableId, physicalPartitionId, indexId, TStorageMedium.SSD);
        index.addTablet(tablet, tabletMeta);
        // Partition
        Partition partition = new Partition(partitionId, physicalPartitionId, "p1", index, distributionInfo);
        // Table
        OlapTable table = new LakeTable(tableId, "t1", columns, KeysType.AGG_KEYS, partitionInfo, distributionInfo);
        Deencapsulation.setField(table, "baseIndexMetaId", indexId);
        table.addPartition(partition);
        table.setIndexMeta(indexId, "t1", columns, 0, 0, (short) 3, TStorageType.COLUMN, KeysType.AGG_KEYS);

        TOlapTablePartitionParam partitionParam = new TOlapTablePartitionParam();
        TOlapTablePartition tPartition = new TOlapTablePartition();
        tPartition.setId(physicalPartitionId);
        partitionParam.addToPartitions(tPartition);
        TOlapTableLocationParam param = OlapTableSink.createLocation(table, partitionParam, false, null);
        LOG.warn("TableLocationParam: {}", param);
        // Check
        List<TTabletLocation> locations = param.getTablets();
        Assertions.assertEquals(1, locations.size());
        TTabletLocation location = locations.get(0);
        List<Long> nodes = location.getNode_ids();
        Assertions.assertEquals(1, nodes.size());
        Assertions.assertEquals((Long) node2.getId(), nodes.get(0));
    }

    /**
     * In shared-data mode the backup of an unavailable tablet owner follows the session's blacklist_backup_routing and
     * is keyed on the tablet, as the scan is: under TABLET_HASH the owner's tablets spread over the other nodes, each
     * on the backup a scan of it picks. TABLET_HASH is the default, for a session that does not set the variable and
     * for a load without a session. CIRCULAR sends all of them to the next node.
     */
    @Test
    public void testCreateLocationWithSharedDataModeRoutesBackupBySessionPolicy(@Mocked GlobalStateMgr globalStateMgr)
            throws Exception {
        SystemInfoService sysInfoService = new SystemInfoService();
        MockedWarehouseManager warehouseManager = new MockedWarehouseManager();

        new MockUp<RunMode>() {
            @Mock
            public RunMode getCurrentRunMode() {
                return RunMode.SHARED_DATA;
            }
        };
        new Expectations() {
            {
                GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
                result = sysInfoService;
                GlobalStateMgr.getCurrentState();
                result = globalStateMgr;
                globalStateMgr.getNodeMgr().getClusterInfo();
                result = sysInfoService;
                GlobalStateMgr.getCurrentState().getWarehouseMgr();
                result = warehouseManager;
            }
        };

        // node 10001 owns every tablet but is not alive; nodes 10002 to 10005 are
        ComputeNode owner = new ComputeNode(10001L, "127.0.0.1", 9071);
        Assertions.assertFalse(owner.isAlive());
        ImmutableMap.Builder<Long, ComputeNode> allNodesBuilder = ImmutableMap.builder();
        ImmutableMap.Builder<Long, ComputeNode> aliveNodesBuilder = ImmutableMap.builder();
        allNodesBuilder.put(owner.getId(), owner);
        sysInfoService.addComputeNode(owner);
        for (long id = 10002L; id <= 10005L; id++) {
            ComputeNode node = new ComputeNode(id, "127.0.0.1", 9071 + (int) (id - 10001L));
            node.updateOnce(1, 2, 3);
            allNodesBuilder.put(id, node);
            aliveNodesBuilder.put(id, node);
            sysInfoService.addComputeNode(node);
        }
        ImmutableMap<Long, ComputeNode> allNodes = allNodesBuilder.build();
        ImmutableMap<Long, ComputeNode> aliveNodes = aliveNodesBuilder.build();
        warehouseManager.setAllComputeNodeIds(Lists.newArrayList(allNodes.keySet()));
        warehouseManager.setAliveComputeNodes(Lists.newArrayList(aliveNodes.values()));
        warehouseManager.setComputeNodesAssignedToTablet(Sets.newHashSet(owner));

        long dbId = 1L;
        long tableId = 2L;
        long partitionId = 3L;
        long indexId = 4L;
        long physicalPartitionId = 6L;
        int numTablets = 64;

        List<Column> columns = new ArrayList<Column>();
        Column k1 = new Column("k1", IntegerType.INT, true, null, "", "");
        columns.add(k1);
        DistributionInfo distributionInfo = new HashDistributionInfo(numTablets, Lists.newArrayList(k1));
        PartitionInfo partitionInfo = new SinglePartitionInfo();
        partitionInfo.setDataProperty(partitionId, new DataProperty(TStorageMedium.SSD));
        partitionInfo.setReplicationNum(partitionId, (short) 1);
        MaterializedIndex index = new MaterializedIndex(indexId, MaterializedIndex.IndexState.NORMAL);
        TabletMeta tabletMeta = new TabletMeta(dbId, tableId, physicalPartitionId, indexId, TStorageMedium.SSD);
        for (long tabletId = 1000L; tabletId < 1000L + numTablets; tabletId++) {
            index.addTablet(new LakeTablet(tabletId), tabletMeta);
        }
        Partition partition = new Partition(partitionId, physicalPartitionId, "p1", index, distributionInfo);
        OlapTable table = new LakeTable(tableId, "t1", columns, KeysType.AGG_KEYS, partitionInfo, distributionInfo);
        Deencapsulation.setField(table, "baseIndexMetaId", indexId);
        table.addPartition(partition);
        table.setIndexMeta(indexId, "t1", columns, 0, 0, (short) 1, TStorageType.COLUMN, KeysType.AGG_KEYS);

        TOlapTablePartitionParam partitionParam = new TOlapTablePartitionParam();
        TOlapTablePartition tPartition = new TOlapTablePartition();
        tPartition.setId(physicalPartitionId);
        partitionParam.addToPartitions(tPartition);

        SessionVariable tabletHashSession = new SessionVariable();
        tabletHashSession.setBlacklistBackupRouting("tablet_hash");
        Map<Long, List<Long>> tabletHashNodes = createLocationNodeIds(table, partitionParam, tabletHashSession);

        DefaultSharedDataWorkerProvider scanProvider = new DefaultSharedDataWorkerProvider(allNodes, aliveNodes,
                WarehouseManager.DEFAULT_RESOURCE, SessionVariableConstants.BlacklistBackupRoutingPolicy.TABLET_HASH);
        Assertions.assertEquals(numTablets, tabletHashNodes.size());
        tabletHashNodes.forEach((tabletId, nodeIds) -> Assertions.assertEquals(
                Lists.newArrayList(scanProvider.selectBackupWorker(owner.getId(), tabletId)), nodeIds));
        Set<Long> tabletHashBackups = new HashSet<>();
        tabletHashNodes.values().forEach(tabletHashBackups::addAll);
        Assertions.assertEquals(aliveNodes.keySet(), tabletHashBackups);

        Assertions.assertEquals(tabletHashNodes, createLocationNodeIds(table, partitionParam, new SessionVariable()));
        Assertions.assertEquals(tabletHashNodes, createLocationNodeIds(table, partitionParam, null));

        SessionVariable circularSession = new SessionVariable();
        circularSession.setBlacklistBackupRouting("circular");
        Map<Long, List<Long>> circular = createLocationNodeIds(table, partitionParam, circularSession);
        Assertions.assertEquals(numTablets, circular.size());
        Assertions.assertEquals(List.of(10002L), circular.get(1000L));
        circular.values().forEach(ids -> Assertions.assertSame(circular.get(1000L), ids));
    }

    /**
     * Runs OlapTableSink.createLocation with {@code sessionVariable} in the thread's ConnectContext, or without a
     * ConnectContext if it is null, and returns the node ids of every tablet.
     */
    private static Map<Long, List<Long>> createLocationNodeIds(OlapTable table, TOlapTablePartitionParam partitionParam,
                                                               SessionVariable sessionVariable) throws Exception {
        if (sessionVariable != null) {
            ConnectContext context = new ConnectContext();
            context.setSessionVariable(sessionVariable);
            context.setThreadLocalInfo();
        }
        Map<Long, List<Long>> tabletToNodeIds = new HashMap<>();
        try {
            OlapTableSink.createLocation(table, partitionParam, false, null).getTablets()
                    .forEach(location -> tabletToNodeIds.put(location.getTablet_id(), location.getNode_ids()));
        } finally {
            ConnectContext.remove();
        }
        return tabletToNodeIds;
    }

    /**
     * skip_black_list keeps a blocklisted but alive tablet owner usable for the sink, as it does for the scan:
     * without it the owner's tablets go to a backup, with it they stay on the owner.
     */
    @Test
    public void testCreateLocationWithSharedDataModeHonorsSkipBlackList(@Mocked GlobalStateMgr globalStateMgr)
            throws Exception {
        SystemInfoService sysInfoService = new SystemInfoService();
        MockedWarehouseManager warehouseManager = new MockedWarehouseManager();

        new MockUp<RunMode>() {
            @Mock
            public RunMode getCurrentRunMode() {
                return RunMode.SHARED_DATA;
            }
        };
        new Expectations() {
            {
                GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
                result = sysInfoService;
                GlobalStateMgr.getCurrentState();
                result = globalStateMgr;
                globalStateMgr.getNodeMgr().getClusterInfo();
                result = sysInfoService;
                GlobalStateMgr.getCurrentState().getWarehouseMgr();
                result = warehouseManager;
            }
        };

        // node 10001 owns every tablet, is alive and blocklisted; nodes 10002 to 10004 are alive
        List<ComputeNode> nodes = new ArrayList<>();
        for (long id = 10001L; id <= 10004L; id++) {
            ComputeNode node = new ComputeNode(id, "127.0.0.1", 9070 + (int) (id - 10000L));
            node.updateOnce(1, 2, 3);
            nodes.add(node);
            sysInfoService.addComputeNode(node);
        }
        ComputeNode owner = nodes.get(0);
        warehouseManager.setAllComputeNodeIds(nodes.stream().map(ComputeNode::getId).collect(Collectors.toList()));
        warehouseManager.setAliveComputeNodes(nodes);
        warehouseManager.setComputeNodesAssignedToTablet(Sets.newHashSet(owner));

        long dbId = 1L;
        long tableId = 2L;
        long partitionId = 3L;
        long indexId = 4L;
        long physicalPartitionId = 6L;
        List<Column> columns = Lists.newArrayList(new Column("k1", IntegerType.INT, true, null, "", ""));
        DistributionInfo distributionInfo = new HashDistributionInfo(8, Lists.newArrayList(columns.get(0)));
        PartitionInfo partitionInfo = new SinglePartitionInfo();
        partitionInfo.setDataProperty(partitionId, new DataProperty(TStorageMedium.SSD));
        partitionInfo.setReplicationNum(partitionId, (short) 1);
        MaterializedIndex index = new MaterializedIndex(indexId, MaterializedIndex.IndexState.NORMAL);
        TabletMeta tabletMeta = new TabletMeta(dbId, tableId, physicalPartitionId, indexId, TStorageMedium.SSD);
        for (long tabletId = 1000L; tabletId < 1008L; tabletId++) {
            index.addTablet(new LakeTablet(tabletId), tabletMeta);
        }
        Partition partition = new Partition(partitionId, physicalPartitionId, "p1", index, distributionInfo);
        OlapTable table = new LakeTable(tableId, "t1", columns, KeysType.AGG_KEYS, partitionInfo, distributionInfo);
        Deencapsulation.setField(table, "baseIndexMetaId", indexId);
        table.addPartition(partition);
        table.setIndexMeta(indexId, "t1", columns, 0, 0, (short) 1, TStorageType.COLUMN, KeysType.AGG_KEYS);
        TOlapTablePartitionParam partitionParam = new TOlapTablePartitionParam();
        TOlapTablePartition tPartition = new TOlapTablePartition();
        tPartition.setId(physicalPartitionId);
        partitionParam.addToPartitions(tPartition);

        SimpleScheduler.getHostBlacklist().disableAutoUpdate();
        SimpleScheduler.getHostBlacklist().add(owner.getId());
        try {
            for (boolean skipBlackList : new boolean[] {false, true}) {
                ConnectContext context = new ConnectContext();
                SessionVariable sessionVariable = new SessionVariable();
                Deencapsulation.setField(sessionVariable, "skipBlackList", skipBlackList);
                sessionVariable.setBlacklistBackupRouting("circular");
                context.setSessionVariable(sessionVariable);
                context.setThreadLocalInfo();
                Set<Long> nodeIds = new HashSet<>();
                try {
                    OlapTableSink.createLocation(table, partitionParam, false, null).getTablets()
                            .forEach(location -> nodeIds.addAll(location.getNode_ids()));
                } finally {
                    ConnectContext.remove();
                }
                // CIRCULAR backup of 10001 is 10002
                Assertions.assertEquals(Set.of(skipBlackList ? owner.getId() : 10002L), nodeIds,
                        "skip_black_list=" + skipBlackList);
            }
        } finally {
            SimpleScheduler.getHostBlacklist().remove(owner.getId());
        }
    }

    // A reshard can install a newer index generation after the first sink is planned. Every later
    // partition and location build in that transaction must remain on the original tablet layout.
    @Test
    public void testCreatePartitionAndLocationReuseLoadedIndexGeneration(
            @Mocked GlobalStateMgr globalStateMgr) throws Exception {
        SystemInfoService sysInfoService = new SystemInfoService();
        MockedWarehouseManager warehouseManager = new MockedWarehouseManager();
        new MockUp<RunMode>() {
            @Mock
            public RunMode getCurrentRunMode() {
                return RunMode.SHARED_DATA;
            }
        };
        new Expectations() {
            {
                GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
                result = sysInfoService;
                GlobalStateMgr.getCurrentState();
                result = globalStateMgr;
                globalStateMgr.getNodeMgr().getClusterInfo();
                result = sysInfoService;
                globalStateMgr.getWarehouseMgr();
                result = warehouseManager;
            }
        };

        ComputeNode node = new ComputeNode(7010L, "127.0.0.1", 9071);
        node.updateOnce(1, 2, 3);
        sysInfoService.addComputeNode(node);
        warehouseManager.setAllComputeNodeIds(List.of(node.getId()));
        warehouseManager.setAliveComputeNodes(List.of(node));
        warehouseManager.setComputeNodeIdsAssignToTablet(Sets.newHashSet(node.getId()));

        long dbId = 7001L;
        long tableId = 7002L;
        long partitionId = 7003L;
        long physicalPartitionId = 7004L;
        long metaId = 7005L;
        long oldIndexId = 7006L;
        long newIndexId = 7007L;
        long oldTabletId = 7008L;
        long newTabletId = 7009L;

        Column k1 = new Column("k1", IntegerType.BIGINT);
        HashDistributionInfo distribution = new HashDistributionInfo(1, List.of(k1));
        SinglePartitionInfo partitionInfo = new SinglePartitionInfo();
        partitionInfo.setReplicationNum(partitionId, (short) 1);
        MaterializedIndex oldIndex = new MaterializedIndex(
                oldIndexId, metaId, MaterializedIndex.IndexState.NORMAL, 1L);
        oldIndex.addTablet(new LakeTablet(oldTabletId), null, false);
        Partition partition = new Partition(
                partitionId, physicalPartitionId, "p1", oldIndex, distribution);
        LakeTable table = new LakeTable(
                tableId, "pin_layout", List.of(k1), KeysType.PRIMARY_KEYS, partitionInfo, distribution);
        Deencapsulation.setField(table, "baseIndexMetaId", metaId);
        table.addPartition(partition);
        table.setIndexMeta(metaId, "pin_layout", List.of(k1), 0, 0,
                (short) 1, TStorageType.COLUMN, KeysType.PRIMARY_KEYS);

        TransactionState txn = new TransactionState();
        TOlapTablePartitionParam first = OlapTableSink.createPartition(
                dbId, table, null, false, 0, List.of(partitionId), txn, null);
        Assertions.assertFalse(first.getPartitions().get(0).getIndexes().get(0).isSetTablets());
        Assertions.assertEquals(oldTabletId,
                first.getPartitions().get(0).getIndexes().get(0).getTablet_ids().get(0));

        MaterializedIndex newIndex = new MaterializedIndex(
                newIndexId, metaId, MaterializedIndex.IndexState.NORMAL, 1L);
        newIndex.addTablet(new LakeTablet(newTabletId), null, false);
        partition.getDefaultPhysicalPartition().addMaterializedIndex(newIndex, true);

        TOlapTablePartitionParam second = OlapTableSink.createPartition(
                dbId, table, null, false, 0, List.of(partitionId), txn, null);
        Assertions.assertEquals(oldTabletId,
                second.getPartitions().get(0).getIndexes().get(0).getTablet_ids().get(0));

        TOlapTablePartitionParam fresh = OlapTableSink.createPartition(
                dbId, table, null, false, 0, List.of(partitionId), new TransactionState(), null);
        Assertions.assertEquals(newTabletId,
                fresh.getPartitions().get(0).getIndexes().get(0).getTablet_ids().get(0));

        TOlapTableLocationParam location = OlapTableSink.createLocation(table, second, false, txn);
        Assertions.assertEquals(1, location.getTablets().size());
        Assertions.assertEquals(oldTabletId, location.getTablets().get(0).getTablet_id());
    }

    // Verifies that `Config.lake_enable_per_partition_coordinator_txn_log` is
    // propagated verbatim onto `TOlapTableSink.enable_lake_per_partition_coordinator_txn_log`
    // on every built sink plan. This is the FE-side half of the per-partition
    // coordinator rollout interlock: BE reads the Thrift field on OpenRequest
    // build time and forwards it to each target CN.
    @Test
    public void testPerPartitionCoordinatorFlagFromConfig(@Mocked GlobalStateMgr globalStateMgr,
                                                          @Mocked GlobalTransactionMgr globalTransactionMgr)
            throws StarRocksException {
        TupleDescriptor tuple = getTuple();
        SinglePartitionInfo partInfo = new SinglePartitionInfo();
        partInfo.setReplicationNum(2, (short) 3);
        MaterializedIndex index = new MaterializedIndex(2, MaterializedIndex.IndexState.NORMAL);
        HashDistributionInfo distInfo = new HashDistributionInfo(
                2, Lists.newArrayList(new Column("k1", IntegerType.BIGINT)));
        Partition partition = new Partition(2, 22, "p1", index, distInfo);

        new Expectations() {
            {
                GlobalStateMgr.getCurrentState();
                result = globalStateMgr;
                globalStateMgr.getGlobalTransactionMgr();
                result = globalTransactionMgr;
                globalTransactionMgr.reserveExplicitTransactionLayout(anyLong, anyLong, anyLong);
                result = null;
                globalTransactionMgr.getTransactionState(anyLong, anyLong);
                result = new TransactionState();
                globalStateMgr.getNodeMgr().getClusterInfo();
                result = new SystemInfoService();
                dstTable.getId();
                result = 1;
                dstTable.getPartitionInfo();
                result = partInfo;
                dstTable.getPartitions();
                result = Lists.newArrayList(partition);
                dstTable.getPartition(2L);
                result = partition;
                dstTable.getDefaultDistributionInfo();
                result = distInfo;
            }
        };

        boolean original = Config.lake_enable_per_partition_coordinator_txn_log;
        try {
            Config.lake_enable_per_partition_coordinator_txn_log = true;
            OlapTableSink sinkOn = new OlapTableSink(dstTable, tuple, Lists.newArrayList(2L),
                    TWriteQuorumType.MAJORITY, false, false, false);
            sinkOn.init(new TUniqueId(1, 2), 3, 4, 1000);
            sinkOn.complete();
            TOlapTableSink tSinkOn = sinkOn.toThrift().getOlap_table_sink();
            Assertions.assertTrue(tSinkOn.isSetEnable_lake_per_partition_coordinator_txn_log(),
                    "flag must be set on the wire even when true");
            Assertions.assertTrue(tSinkOn.isEnable_lake_per_partition_coordinator_txn_log());

            Config.lake_enable_per_partition_coordinator_txn_log = false;
            OlapTableSink sinkOff = new OlapTableSink(dstTable, tuple, Lists.newArrayList(2L),
                    TWriteQuorumType.MAJORITY, false, false, false);
            sinkOff.init(new TUniqueId(1, 2), 3, 4, 1000);
            sinkOff.complete();
            TOlapTableSink tSinkOff = sinkOff.toThrift().getOlap_table_sink();
            Assertions.assertTrue(tSinkOff.isSetEnable_lake_per_partition_coordinator_txn_log());
            Assertions.assertFalse(tSinkOff.isEnable_lake_per_partition_coordinator_txn_log());
        } finally {
            Config.lake_enable_per_partition_coordinator_txn_log = original;
        }
    }

    // complete() writes the flexible partial update flag onto the thrift sink, and leaves it unset otherwise.
    @Test
    public void testCompleteWritesFlexiblePartialUpdateFlag(@Mocked GlobalStateMgr globalStateMgr,
                                                            @Mocked GlobalTransactionMgr globalTransactionMgr)
            throws StarRocksException {
        TupleDescriptor tuple = getTuple();
        SinglePartitionInfo partInfo = new SinglePartitionInfo();
        partInfo.setReplicationNum(2, (short) 3);
        MaterializedIndex index = new MaterializedIndex(2, MaterializedIndex.IndexState.NORMAL);
        HashDistributionInfo distInfo = new HashDistributionInfo(
                2, Lists.newArrayList(new Column("k1", IntegerType.BIGINT)));
        Partition partition = new Partition(2, 22, "p1", index, distInfo);

        new Expectations() {
            {
                GlobalStateMgr.getCurrentState();
                result = globalStateMgr;
                globalStateMgr.getGlobalTransactionMgr();
                result = globalTransactionMgr;
                globalTransactionMgr.reserveExplicitTransactionLayout(anyLong, anyLong, anyLong);
                result = null;
                globalTransactionMgr.getTransactionState(anyLong, anyLong);
                result = new TransactionState();
                globalStateMgr.getNodeMgr().getClusterInfo();
                result = new SystemInfoService();
                dstTable.getId();
                result = 1;
                dstTable.getPartitionInfo();
                result = partInfo;
                dstTable.getPartitions();
                result = Lists.newArrayList(partition);
                dstTable.getPartition(2L);
                result = partition;
                dstTable.getDefaultDistributionInfo();
                result = distInfo;
            }
        };

        OlapTableSink flexibleSink = new OlapTableSink(dstTable, tuple, Lists.newArrayList(2L),
                TWriteQuorumType.MAJORITY, false, false, false);
        flexibleSink.setFlexiblePartialUpdate(true);
        flexibleSink.init(new TUniqueId(1, 2), 3, 4, 1000);
        flexibleSink.complete();
        Assertions.assertTrue(flexibleSink.toThrift().getOlap_table_sink().isFlexible_partial_update());

        OlapTableSink plainSink = new OlapTableSink(dstTable, tuple, Lists.newArrayList(2L),
                TWriteQuorumType.MAJORITY, false, false, false);
        plainSink.init(new TUniqueId(1, 2), 3, 4, 1000);
        plainSink.complete();
        Assertions.assertFalse(plainSink.toThrift().getOlap_table_sink().isSetFlexible_partial_update());
    }

    // Build the sink output tuple from the table schema, mirroring how
    // StreamLoadPlanner/InsertPlanner bind one materialized slot per column.
    private static TupleDescriptor buildOutputTuple(List<Column> schema) {
        DescriptorTable descTable = new DescriptorTable();
        TupleDescriptor tuple = descTable.createTupleDescriptor("DstTable");
        for (Column col : schema) {
            SlotDescriptor slot = descTable.addSlotDescriptor(tuple);
            slot.setIsMaterialized(true);
            slot.setColumn(col);
            slot.setIsNullable(col.isAllowNull());
        }
        descTable.computeMemLayout();
        return tuple;
    }

    // A DUP-keys index over (k1, k2, v1) whose sort key is (k1, k2). createSchema reads only
    // metadata off the table; it never touches the cluster/backends, so a mocked table suffices.
    private MaterializedIndexMeta rangeIndexMeta(long indexMetaId, List<Column> schema) {
        return new MaterializedIndexMeta(indexMetaId, schema, 0, 0, (short) 2,
                TStorageType.COLUMN, KeysType.DUP_KEYS, null, Lists.newArrayList(0, 1));
    }

    @Test
    public void testRangeTableEmitsPerIndexDistributedExprs() {
        List<Column> schema = Lists.newArrayList(
                new Column("k1", IntegerType.INT, true, null, false, null, ""),
                new Column("k2", IntegerType.INT, true, null, false, null, ""),
                new Column("v1", IntegerType.INT, false, null, true, null, ""));
        long indexMetaId = 100L;
        MaterializedIndexMeta indexMeta = rangeIndexMeta(indexMetaId, schema);
        Map<Long, MaterializedIndexMeta> indexMetaIdToMeta = Maps.newLinkedHashMap();
        indexMetaIdToMeta.put(indexMetaId, indexMeta);

        new Expectations() {
            {
                dstTable.getId();
                result = 1L;
                dstTable.getBaseIndexMetaId();
                result = indexMetaId;
                dstTable.getIndexMetaByMetaId(indexMetaId);
                result = indexMeta;
                dstTable.getIndexMetaIdToMeta();
                result = indexMetaIdToMeta;
                dstTable.getKeysType();
                result = KeysType.DUP_KEYS;
                dstTable.getIndexes();
                result = Lists.newArrayList();
                dstTable.getBfColumnIds();
                result = Sets.newHashSet();
                dstTable.isRangeDistribution();
                result = true;
            }
        };

        TupleDescriptor tuple = buildOutputTuple(schema);
        TOlapTableSchemaParam schemaParam = OlapTableSink.createSchema(1L, dstTable, tuple, null, true);

        // Routing columns are the index sort key (k1, k2).
        int expectedExprCount = MetaUtils.getRangeDistributionColumns(dstTable, indexMetaId).size();
        Assertions.assertEquals(1, schemaParam.getIndexes().size());
        TOlapTableIndexSchema baseIndex = schemaParam.getIndexes().get(0);
        Assertions.assertTrue(baseIndex.isSetDistributed_exprs(),
                "range-distribution base index must carry distributed_exprs");
        List<TExpr> exprs = baseIndex.getDistributed_exprs();
        Assertions.assertEquals(expectedExprCount, exprs.size(),
                "one routing expr per range distribution column");
        for (TExpr expr : exprs) {
            Assertions.assertEquals(1, expr.getNodes().size(),
                    "each routing expr is a single slot-ref node");
            Assertions.assertEquals(TExprNodeType.SLOT_REF, expr.getNodes().get(0).getNode_type());
        }
    }

    @Test
    public void testRangeTableNonWritePathLeavesDistributedExprsUnset() {
        // Non-write callers (dictionary cache schema building) use the createSchema overload that
        // does not emit distributed_exprs (emitDistributedExprs = false). Their BE consumers init
        // OlapTableSchemaParam without a RuntimeState, which cannot build the per-index expr
        // contexts. Even on a range-distribution table the field must stay unset on this path.
        List<Column> schema = Lists.newArrayList(
                new Column("k1", IntegerType.INT, true, null, false, null, ""),
                new Column("k2", IntegerType.INT, true, null, false, null, ""),
                new Column("v1", IntegerType.INT, false, null, true, null, ""));
        long indexMetaId = 100L;
        MaterializedIndexMeta indexMeta = rangeIndexMeta(indexMetaId, schema);
        Map<Long, MaterializedIndexMeta> indexMetaIdToMeta = Maps.newLinkedHashMap();
        indexMetaIdToMeta.put(indexMetaId, indexMeta);

        new Expectations() {
            {
                dstTable.getId();
                result = 1L;
                dstTable.getBaseIndexMetaId();
                result = indexMetaId;
                dstTable.getIndexMetaByMetaId(indexMetaId);
                result = indexMeta;
                dstTable.getIndexMetaIdToMeta();
                result = indexMetaIdToMeta;
                dstTable.getKeysType();
                result = KeysType.DUP_KEYS;
                dstTable.getIndexes();
                result = Lists.newArrayList();
                dstTable.getBfColumnIds();
                result = Sets.newHashSet();
                // isRangeDistribution() is gated out before it is reached on the non-write path,
                // so it is allowed to be called zero times.
                dstTable.isRangeDistribution();
                result = true;
                minTimes = 0;
            }
        };

        TupleDescriptor tuple = buildOutputTuple(schema);
        // 4-arg overload == dictionary-style non-write call (emitDistributedExprs defaults to false).
        TOlapTableSchemaParam schemaParam = OlapTableSink.createSchema(1L, dstTable, tuple, null);

        Assertions.assertFalse(schemaParam.getIndexes().isEmpty());
        for (TOlapTableIndexSchema indexSchema : schemaParam.getIndexes()) {
            Assertions.assertFalse(indexSchema.isSetDistributed_exprs(),
                    "non-write (dictionary) createSchema must leave distributed_exprs unset on a range table");
        }
    }

    @Test
    public void testRangeTablePerIndexExprsMatchPartitionLevelColumns() {
        // Behavior-preservation guarantee: for a base-only range table the LIVE per-index routing
        // path must select exactly the columns (and order) the old partition-level
        // distributed_columns path used, i.e. MetaUtils.getRangeDistributionColumnIds(table).
        List<Column> schema = Lists.newArrayList(
                new Column("k1", IntegerType.INT, true, null, false, null, ""),
                new Column("k2", IntegerType.INT, true, null, false, null, ""),
                new Column("v1", IntegerType.INT, false, null, true, null, ""));
        long indexMetaId = 100L;
        MaterializedIndexMeta indexMeta = rangeIndexMeta(indexMetaId, schema);
        Map<Long, MaterializedIndexMeta> indexMetaIdToMeta = Maps.newLinkedHashMap();
        indexMetaIdToMeta.put(indexMetaId, indexMeta);

        new Expectations() {
            {
                dstTable.getId();
                result = 1L;
                dstTable.getBaseIndexMetaId();
                result = indexMetaId;
                dstTable.getIndexMetaByMetaId(indexMetaId);
                result = indexMeta;
                dstTable.getIndexMetaIdToMeta();
                result = indexMetaIdToMeta;
                dstTable.getKeysType();
                result = KeysType.DUP_KEYS;
                dstTable.getIndexes();
                result = Lists.newArrayList();
                dstTable.getBfColumnIds();
                result = Sets.newHashSet();
                dstTable.isRangeDistribution();
                result = true;
            }
        };

        TupleDescriptor tuple = buildOutputTuple(schema);
        TOlapTableSchemaParam schemaParam = OlapTableSink.createSchema(1L, dstTable, tuple, null, true);

        // TSlotRef carries only slot_id (no column-name field); resolve slot_id -> colName via the
        // schema param's slot descriptors.
        Map<Integer, String> slotIdToColName = Maps.newHashMap();
        for (TSlotDescriptor slotDesc : schemaParam.getSlot_descs()) {
            slotIdToColName.put(slotDesc.getId(), slotDesc.getColName());
        }

        TOlapTableIndexSchema baseIndex = schemaParam.getIndexes().get(0);
        List<String> perIndexColumnKeys = new ArrayList<>();
        for (TExpr expr : baseIndex.getDistributed_exprs()) {
            TExprNode root = expr.getNodes().get(0);
            Assertions.assertEquals(TExprNodeType.SLOT_REF, root.getNode_type(),
                    "each routing expr root must be a slot-ref");
            int slotId = root.getSlot_ref().getSlot_id();
            Assertions.assertTrue(slotIdToColName.containsKey(slotId),
                    "routing slot_id must resolve to a schema slot descriptor");
            perIndexColumnKeys.add(slotIdToColName.get(slotId));
        }

        // Per-index routing selects exactly the partition-level range distribution columns,
        // same columns AND same order.
        Assertions.assertEquals(MetaUtils.getRangeDistributionColumnIds(dstTable), perIndexColumnKeys,
                "per-index routing must match partition-level distributed columns (same columns, same order)");
    }

    @Test
    public void testNonRangeTableLeavesDistributedExprsUnset() {
        List<Column> schema = Lists.newArrayList(
                new Column("k1", IntegerType.INT, true, null, false, null, ""),
                new Column("k2", IntegerType.INT, true, null, false, null, ""),
                new Column("v1", IntegerType.INT, false, null, true, null, ""));
        long indexMetaId = 200L;
        MaterializedIndexMeta indexMeta = rangeIndexMeta(indexMetaId, schema);
        Map<Long, MaterializedIndexMeta> indexMetaIdToMeta = Maps.newLinkedHashMap();
        indexMetaIdToMeta.put(indexMetaId, indexMeta);

        new Expectations() {
            {
                dstTable.getId();
                result = 1L;
                dstTable.getBaseIndexMetaId();
                result = indexMetaId;
                dstTable.getIndexMetaByMetaId(indexMetaId);
                result = indexMeta;
                dstTable.getIndexMetaIdToMeta();
                result = indexMetaIdToMeta;
                dstTable.getKeysType();
                result = KeysType.DUP_KEYS;
                dstTable.getIndexes();
                result = Lists.newArrayList();
                dstTable.getBfColumnIds();
                result = Sets.newHashSet();
                // The 4-arg createSchema overload does not emit distributed_exprs, so the
                // emitDistributedExprs && isRangeDistribution() guard short-circuits before the
                // distribution check; allow zero invocations.
                dstTable.isRangeDistribution();
                result = false;
                minTimes = 0;
            }
        };

        TupleDescriptor tuple = buildOutputTuple(schema);
        TOlapTableSchemaParam schemaParam = OlapTableSink.createSchema(1L, dstTable, tuple, null);

        Assertions.assertFalse(schemaParam.getIndexes().isEmpty());
        for (TOlapTableIndexSchema indexSchema : schemaParam.getIndexes()) {
            Assertions.assertFalse(indexSchema.isSetDistributed_exprs(),
                    "hash-distribution index must leave distributed_exprs unset");
        }
    }

    // A single-partition (UNPARTITIONED) table with a base index plus one rollup index. The
    // target-write id is the index META id: createSchema and createPartition both filter on the
    // meta id, so the same index is selected on both sides regardless of MaterializedIndex.getId().
    // (These constants happen to set getId()==getMetaId(), but that equality is NOT relied on.)
    private static final long TARGET_BASE_INDEX_ID = 10L;
    private static final long TARGET_ROLLUP_INDEX_ID = 20L;
    private static final long TARGET_TABLE_ID = 1L;
    private static final long TARGET_DB_ID = 1000L;
    private static final long TARGET_PHYSICAL_PARTITION_ID = 1100L;

    private List<Column> targetIndexSchema() {
        return Lists.newArrayList(
                new Column("k1", IntegerType.INT, true, null, false, null, ""),
                new Column("v1", IntegerType.INT, false, null, true, null, ""));
    }

    // Mock the schema-side metadata reads for a base + rollup table.
    private void expectTargetWriteSchema(List<Column> schema) {
        MaterializedIndexMeta baseMeta = rangeIndexMeta(TARGET_BASE_INDEX_ID, schema);
        MaterializedIndexMeta rollupMeta = rangeIndexMeta(TARGET_ROLLUP_INDEX_ID, schema);
        Map<Long, MaterializedIndexMeta> indexMetaIdToMeta = Maps.newLinkedHashMap();
        indexMetaIdToMeta.put(TARGET_BASE_INDEX_ID, baseMeta);
        indexMetaIdToMeta.put(TARGET_ROLLUP_INDEX_ID, rollupMeta);

        new Expectations() {
            {
                dstTable.getId();
                result = TARGET_TABLE_ID;
                minTimes = 0;
                dstTable.getBaseIndexMetaId();
                result = TARGET_BASE_INDEX_ID;
                dstTable.getIndexMetaByMetaId(TARGET_BASE_INDEX_ID);
                result = baseMeta;
                dstTable.getIndexMetaIdToMeta();
                result = indexMetaIdToMeta;
                dstTable.getKeysType();
                result = KeysType.DUP_KEYS;
                dstTable.getIndexes();
                result = Lists.newArrayList();
                dstTable.getBfColumnIds();
                result = Sets.newHashSet();
                // createSchema is invoked through the 4-arg (non-write) overload here, which short-
                // circuits the emitDistributedExprs guard before the distribution check.
                dstTable.isRangeDistribution();
                result = false;
                minTimes = 0;
            }
        };
    }

    // Build a real single-partition Partition whose physical partition carries the base index and
    // one rollup index, and mock the partition-side metadata reads. createPartition then runs its
    // genuine UNPARTITIONED path (filter + setMaterializedIndexes + loaded-index recording).
    private Partition expectTargetWritePartition(List<Column> schema) {
        Column k1 = schema.get(0);
        HashDistributionInfo distInfo = new HashDistributionInfo(2, Lists.newArrayList(k1));
        MaterializedIndex baseIndex =
                new MaterializedIndex(TARGET_BASE_INDEX_ID, MaterializedIndex.IndexState.NORMAL);
        MaterializedIndex rollupIndex =
                new MaterializedIndex(TARGET_ROLLUP_INDEX_ID, MaterializedIndex.IndexState.NORMAL);
        Partition partition = new Partition(900, TARGET_PHYSICAL_PARTITION_ID, "p1", baseIndex, distInfo);
        partition.getDefaultPhysicalPartition().createRollupIndex(rollupIndex);

        SinglePartitionInfo partInfo = new SinglePartitionInfo();
        partInfo.setReplicationNum(900, (short) 1);

        new Expectations() {
            {
                dstTable.getId();
                result = TARGET_TABLE_ID;
                minTimes = 0;
                dstTable.getPartitionInfo();
                result = partInfo;
                dstTable.getDefaultDistributionInfo();
                result = distInfo;
                dstTable.getPartitions();
                result = Lists.newArrayList(partition);
                dstTable.getPartition(900L);
                result = partition;
            }
        };
        return partition;
    }

    @Test
    public void testTargetWriteIndexFilterRestrictsToOneIndex() throws StarRocksException {
        List<Column> schema = targetIndexSchema();
        expectTargetWriteSchema(schema);
        TupleDescriptor tuple = buildOutputTuple(schema);

        // Schema side: only the base index is emitted.
        TOlapTableSchemaParam schemaParam =
                OlapTableSink.createSchema(1L, dstTable, tuple, TARGET_BASE_INDEX_ID);
        Assertions.assertEquals(1, schemaParam.getIndexes().size(),
                "filter must restrict the schema to a single index");
        Assertions.assertEquals(TARGET_BASE_INDEX_ID, schemaParam.getIndexes().get(0).getId());

        // Partition side: every partition lists ONLY the base index, and the txn loaded-index
        // record agrees (the 1:1 invariant the BE relies on).
        Partition partition = expectTargetWritePartition(schema);
        TransactionState txnState = new TransactionState();
        TOlapTablePartitionParam partitionParam = OlapTableSink.createPartition(
                1L, dstTable, tuple, false, 0, Lists.newArrayList(900L), txnState, TARGET_BASE_INDEX_ID);

        Assertions.assertFalse(partitionParam.getPartitions().isEmpty());
        for (TOlapTablePartition tPartition : partitionParam.getPartitions()) {
            Assertions.assertEquals(1, tPartition.getIndexes().size(),
                    "filter must restrict every partition to a single index");
            Assertions.assertEquals(TARGET_BASE_INDEX_ID, tPartition.getIndexes().get(0).getIndex_id());
        }

        List<MaterializedIndex> loaded = txnState.getPartitionLoadedIndexes(
                TARGET_TABLE_ID, partition.getDefaultPhysicalPartition());
        Assertions.assertEquals(1, loaded.size(), "loaded-index state must record only the target index");
        Assertions.assertEquals(TARGET_BASE_INDEX_ID, loaded.get(0).getId());

        // Schema and partition must agree on the single index id.
        Assertions.assertEquals(schemaParam.getIndexes().get(0).getId(),
                partitionParam.getPartitions().get(0).getIndexes().get(0).getIndex_id(),
                "schema and partition index lists must stay 1:1");
    }

    @Test
    public void testTargetWriteIndexFilterUnsetWritesAllIndexes() throws StarRocksException {
        List<Column> schema = targetIndexSchema();
        expectTargetWriteSchema(schema);
        TupleDescriptor tuple = buildOutputTuple(schema);

        // Schema side: both indexes emitted when no target is set.
        TOlapTableSchemaParam schemaParam =
                OlapTableSink.createSchema(1L, dstTable, tuple, null);
        Assertions.assertEquals(2, schemaParam.getIndexes().size(),
                "unset filter must emit all indexes in the schema");
        Set<Long> schemaIndexIds = Sets.newHashSet();
        for (TOlapTableIndexSchema indexSchema : schemaParam.getIndexes()) {
            schemaIndexIds.add(indexSchema.getId());
        }
        Assertions.assertEquals(Sets.newHashSet(TARGET_BASE_INDEX_ID, TARGET_ROLLUP_INDEX_ID), schemaIndexIds);

        // Partition side: every partition lists ALL indexes when no target is set.
        Partition partition = expectTargetWritePartition(schema);
        TransactionState txnState = new TransactionState();
        TOlapTablePartitionParam partitionParam = OlapTableSink.createPartition(
                1L, dstTable, tuple, false, 0, Lists.newArrayList(900L), txnState, null);

        Assertions.assertFalse(partitionParam.getPartitions().isEmpty());
        for (TOlapTablePartition tPartition : partitionParam.getPartitions()) {
            Set<Long> partitionIndexIds = Sets.newHashSet();
            for (TOlapTableIndexTablets tIndex : tPartition.getIndexes()) {
                partitionIndexIds.add(tIndex.getIndex_id());
            }
            Assertions.assertEquals(Sets.newHashSet(TARGET_BASE_INDEX_ID, TARGET_ROLLUP_INDEX_ID),
                    partitionIndexIds, "unset filter must list all indexes per partition");
        }

        List<MaterializedIndex> loaded = txnState.getPartitionLoadedIndexes(
                TARGET_TABLE_ID, partition.getDefaultPhysicalPartition());
        Assertions.assertEquals(2, loaded.size(), "loaded-index state must record all indexes when unset");
    }

    @Test
    public void testTargetWriteIndexFilterThrowsWhenIndexAbsent() {
        List<Column> schema = targetIndexSchema();
        TupleDescriptor tuple = buildOutputTuple(schema);
        expectTargetWritePartition(schema);

        long absentIndexId = 999L;
        StarRocksException e = assertThrows(StarRocksException.class, () ->
                OlapTableSink.createPartition(
                        1L, dstTable, tuple, false, 0, Lists.newArrayList(900L), null, absentIndexId));
        Assertions.assertTrue(e.getMessage().contains("not found in partition"),
                "missing target index must fail with a 'not found in partition' message, got: " + e.getMessage());
    }

    // Verify that setTargetWriteIndexId() on the sink — which InsertPlanner calls when
    // insertStmt.getTargetWriteIndexId() is non-null — causes createSchema to emit only the
    // target index. The OlapTableSinkTest harness does not run a full InsertPlanner pipeline,
    // so this test exercises the sink-side forwarding contract that InsertPlanner depends on.
    @Test
    public void testInsertPlannerForwardsTargetWriteIndexIdToSink() {
        List<Column> schema = targetIndexSchema();
        expectTargetWriteSchema(schema);
        TupleDescriptor tuple = buildOutputTuple(schema);

        // Simulate what InsertPlanner does: create the sink and call setTargetWriteIndexId.
        OlapTableSink sink = new OlapTableSink(dstTable, tuple, Lists.newArrayList(900L),
                TWriteQuorumType.MAJORITY, false, false, false);
        sink.setTargetWriteIndexId(TARGET_ROLLUP_INDEX_ID);

        // Verify that the schema emitted via createSchema (which complete() delegates to) is
        // restricted to the single target index — the invariant the BE relies on.
        TOlapTableSchemaParam schema2 =
                OlapTableSink.createSchema(TARGET_TABLE_ID, dstTable, tuple, TARGET_ROLLUP_INDEX_ID);
        Assertions.assertEquals(1, schema2.getIndexes().size(),
                "schema must contain exactly one index when targetWriteIndexId is set");
        Assertions.assertEquals(TARGET_ROLLUP_INDEX_ID, schema2.getIndexes().get(0).getId(),
                "the single index in the schema must be the target write index");
    }

    // Verify that a SHADOW index whose MaterializedIndexMeta carries a reordered sort key emits
    // distributed_exprs over the NEW key order, so range-routing for double-writes uses the new key.
    //
    // Scenario: base sort key is (k1, k2) (sortKeyIdxes=[0,1]); shadow sort key is (k2, k1)
    // (sortKeyIdxes=[1,0]). The output tuple carries shadow-prefixed columns whose slot-binding key
    // is the column name (isShadowColumn() == true → getName()). We verify:
    //   1. MetaUtils.getRangeDistributionColumns returns (shadow_k2, shadow_k1) for the shadow meta.
    //   2. The TOlapTableIndexSchema for the shadow index has distributed_exprs set.
    //   3. The exprs have 2 slot-refs in shadow-key order: first points to shadow_k2, second to shadow_k1.
    @Test
    public void testShadowIndexEmitsDistributedExprsForNewSortKeyOrder() {
        // Shadow columns: prefix mirrors SchemaChangeHandler.SHADOW_NAME_PREFIX = "__starrocks_shadow_"
        String shadowPrefix = "__starrocks_shadow_";
        Column shadowK1 = new Column(shadowPrefix + "k1", IntegerType.INT, true, null, false, null, "");
        Column shadowK2 = new Column(shadowPrefix + "k2", IntegerType.INT, true, null, false, null, "");
        Column v1 = new Column("v1", IntegerType.INT, false, null, true, null, "");
        // Schema order: [shadowK1(0), shadowK2(1), v1(2)].
        // sortKeyIdxes=[1,0] → sort key is (shadowK2, shadowK1), i.e. the reordered/permuted new key.
        List<Column> schema = Lists.newArrayList(shadowK1, shadowK2, v1);
        long shadowMetaId = 300L;
        MaterializedIndexMeta shadowMeta = new MaterializedIndexMeta(shadowMetaId, schema, 0, 0, (short) 2,
                TStorageType.COLUMN, KeysType.DUP_KEYS, null, Lists.newArrayList(1, 0));
        Map<Long, MaterializedIndexMeta> indexMetaIdToMeta = Maps.newLinkedHashMap();
        indexMetaIdToMeta.put(shadowMetaId, shadowMeta);

        new Expectations() {
            {
                dstTable.getId();
                result = 1L;
                dstTable.getBaseIndexMetaId();
                result = shadowMetaId;
                dstTable.getIndexMetaByMetaId(shadowMetaId);
                result = shadowMeta;
                dstTable.getIndexMetaIdToMeta();
                result = indexMetaIdToMeta;
                dstTable.getKeysType();
                result = KeysType.DUP_KEYS;
                dstTable.getIndexes();
                result = Lists.newArrayList();
                dstTable.getBfColumnIds();
                result = Sets.newHashSet();
                dstTable.isRangeDistribution();
                result = true;
            }
        };

        // 1. Verify MetaUtils returns the new key order: (shadowK2, shadowK1).
        List<Column> routingCols = MetaUtils.getRangeDistributionColumns(dstTable, shadowMetaId);
        Assertions.assertEquals(2, routingCols.size());
        Assertions.assertEquals(shadowPrefix + "k2", routingCols.get(0).getName(),
                "first routing column must be shadow_k2 (the reordered new key)");
        Assertions.assertEquals(shadowPrefix + "k1", routingCols.get(1).getName(),
                "second routing column must be shadow_k1");

        // 2 & 3. Verify createSchema emits distributed_exprs with slot-refs in the new key order.
        TupleDescriptor tuple = buildOutputTuple(schema);
        TOlapTableSchemaParam schemaParam = OlapTableSink.createSchema(1L, dstTable, tuple, null, true);

        Assertions.assertEquals(1, schemaParam.getIndexes().size());
        TOlapTableIndexSchema indexSchema = schemaParam.getIndexes().get(0);
        Assertions.assertTrue(indexSchema.isSetDistributed_exprs(),
                "shadow range-distribution index must carry distributed_exprs");
        List<TExpr> exprs = indexSchema.getDistributed_exprs();
        Assertions.assertEquals(2, exprs.size(), "one routing expr per new sort-key column");

        // Resolve slot_id → column name via the schema param's slot descriptors.
        Map<Integer, String> slotIdToColName = Maps.newHashMap();
        for (TSlotDescriptor slotDesc : schemaParam.getSlot_descs()) {
            slotIdToColName.put(slotDesc.getId(), slotDesc.getColName());
        }

        // First expr must point to shadow_k2; second to shadow_k1 (the new key order, not the schema order).
        for (TExpr expr : exprs) {
            Assertions.assertEquals(1, expr.getNodes().size(), "each routing expr is a single slot-ref node");
            Assertions.assertEquals(TExprNodeType.SLOT_REF, expr.getNodes().get(0).getNode_type());
        }
        int slotId0 = exprs.get(0).getNodes().get(0).getSlot_ref().getSlot_id();
        int slotId1 = exprs.get(1).getNodes().get(0).getSlot_ref().getSlot_id();
        Assertions.assertEquals(shadowPrefix + "k2", slotIdToColName.get(slotId0),
                "first distributed_expr slot must resolve to shadow_k2 (new key order)");
        Assertions.assertEquals(shadowPrefix + "k1", slotIdToColName.get(slotId1),
                "second distributed_expr slot must resolve to shadow_k1 (new key order)");
    }

    /**
     * Streaming ingest must never spread a tablet's write, because it cannot be sized: neither
     * StreamLoadPlanner nor LoadPlanner's streaming path sets an estimate, so nodesForEstimatedSize
     * answers Integer.MAX_VALUE and the width would collapse to lake_multi_node_write_max_nodes.
     * That would give the smallest and most frequent writes the widest spread -- every micro-batch
     * cut into that many segments, each with its own partial txn log -- and stream load has no
     * session to SET, so nothing could turn it off.
     *
     * The control arm is the point: the same sink, same table, same settings, differing only in the
     * streaming flag, does spread. Without it this test would pass on any unrelated precondition.
     */
    @Test
    public void testStreamingLoadNeverSpreadsAcrossNodes(@Injectable OlapTable table) {
        new Expectations() {
            {
                table.isCloudNativeTableOrMaterializedView();
                result = true;
                minTimes = 0;
                table.isFileBundling();
                result = true;
                minTimes = 0;
            }
        };

        TransactionState txnState = new TransactionState();
        txnState.setUseCombinedTxnLog(true);

        OlapTableSink sink = new OlapTableSink(table, getTuple(), Lists.newArrayList(1L),
                TWriteQuorumType.MAJORITY, false, false, false);
        // Pinned explicitly so the resolution never reaches ConnectContext: the knobs are not what
        // this test is about, and a unit test has no bound session. A zero share means "no size
        // estimate", which is exactly the state both streaming planners leave the sink in.
        sink.setMultiNodeWriteSettings(new OlapTableSink.MultiNodeWriteSettings(
                SessionVariable.MultiNodeTabletWriteMode.FORCE, 6, 0));

        int spreadWidth = Deencapsulation.invoke(sink, "writerNodeCount", new TOlapTableSink(), txnState);
        Assertions.assertEquals(6, spreadWidth,
                "control: a non-streaming load with every precondition met spreads to the node bound");

        sink.setIsStreamingLoad(true);
        int streamingWidth = Deencapsulation.invoke(sink, "writerNodeCount", new TOlapTableSink(), txnState);
        Assertions.assertEquals(OlapTableSink.NO_MULTI_NODE_WRITE, streamingWidth,
                "a stream or routine load must stay on one node whatever the mode says");
    }

    @Test
    public void testFlexiblePartialUpdateFlagDefaultsOffAndFollowsSetter() {
        OlapTableSink sink = new OlapTableSink(dstTable, getTuple(), Lists.newArrayList(1L),
                TWriteQuorumType.MAJORITY, false, false, false);
        Assertions.assertFalse(sink.isFlexiblePartialUpdate(), "a new sink is not a flexible partial update");

        sink.setFlexiblePartialUpdate(true);
        Assertions.assertTrue(sink.isFlexiblePartialUpdate());

        sink.setFlexiblePartialUpdate(false);
        Assertions.assertFalse(sink.isFlexiblePartialUpdate());
    }

    // A PRIMARY_KEYS table with two index metas over the same schema, so the hidden column names are
    // checked on every index column list createSchema emits, not only on the base one.
    private static final long FLEXIBLE_BASE_INDEX_ID = 50L;
    private static final long FLEXIBLE_OTHER_INDEX_ID = 60L;

    private List<Column> flexiblePrimaryKeySchema() {
        return Lists.newArrayList(
                new Column("k1", IntegerType.INT, true, null, false, null, ""),
                new Column("v1", IntegerType.INT, false, null, true, null, ""),
                new Column("v2", IntegerType.BIGINT, false, null, true, null, ""));
    }

    private void expectFlexiblePrimaryKeySchema(List<Column> schema) {
        MaterializedIndexMeta baseMeta = new MaterializedIndexMeta(FLEXIBLE_BASE_INDEX_ID, schema, 0, 0,
                (short) 1, TStorageType.COLUMN, KeysType.PRIMARY_KEYS, null);
        MaterializedIndexMeta otherMeta = new MaterializedIndexMeta(FLEXIBLE_OTHER_INDEX_ID, schema, 0, 0,
                (short) 1, TStorageType.COLUMN, KeysType.PRIMARY_KEYS, null);
        Map<Long, MaterializedIndexMeta> indexMetaIdToMeta = Maps.newLinkedHashMap();
        indexMetaIdToMeta.put(FLEXIBLE_BASE_INDEX_ID, baseMeta);
        indexMetaIdToMeta.put(FLEXIBLE_OTHER_INDEX_ID, otherMeta);

        new Expectations() {
            {
                dstTable.getId();
                result = 1L;
                dstTable.getBaseIndexMetaId();
                result = FLEXIBLE_BASE_INDEX_ID;
                dstTable.getIndexMetaByMetaId(FLEXIBLE_BASE_INDEX_ID);
                result = baseMeta;
                dstTable.getIndexMetaIdToMeta();
                result = indexMetaIdToMeta;
                dstTable.getKeysType();
                result = KeysType.PRIMARY_KEYS;
                dstTable.getIndexes();
                result = Lists.newArrayList();
                dstTable.getBfColumnIds();
                result = Sets.newHashSet();
                dstTable.isRangeDistribution();
                result = false;
                minTimes = 0;
            }
        };
    }

    // The sink tuple of a primary-key load as LoadPlanner lays it out: the table's columns, then (flexible
    // only) the hidden per-row column-set slot, then "__op" last.
    private static TupleDescriptor buildPrimaryKeyLoadTuple(List<Column> schema, boolean flexiblePartialUpdate) {
        List<Column> columns = Lists.newArrayList(schema);
        if (flexiblePartialUpdate) {
            columns.add(new Column(Load.LOAD_CSET_COLUMN, IntegerType.SMALLINT));
        }
        columns.add(new Column(Load.LOAD_OP_COLUMN, IntegerType.TINYINT));
        return buildOutputTuple(columns);
    }

    @Test
    public void testFlexiblePartialUpdateSchemaNamesCsetRightBeforeOp() {
        List<Column> schema = flexiblePrimaryKeySchema();
        expectFlexiblePrimaryKeySchema(schema);
        TupleDescriptor tuple = buildPrimaryKeyLoadTuple(schema, true);

        TOlapTableSchemaParam schemaParam = OlapTableSink.createSchema(1L, dstTable, tuple, null, true, true);

        List<String> expected = Lists.newArrayList("k1", "v1", "v2", Load.LOAD_CSET_COLUMN, Load.LOAD_OP_COLUMN);
        Assertions.assertEquals(2, schemaParam.getIndexes().size());
        for (TOlapTableIndexSchema indexSchema : schemaParam.getIndexes()) {
            Assertions.assertEquals(expected, indexSchema.getColumns(),
                    "a flexible primary-key index lists the column-set column right before __op, which stays last");
            // Both hidden columns are only named in the list; the column descriptors stay the table's own.
            Assertions.assertEquals(schema.size(), indexSchema.getColumn_param().getColumns().size());
        }

        // The index column list names the hidden slots in the same order the tuple carries them.
        List<TSlotDescriptor> slotDescs = schemaParam.getSlot_descs();
        Assertions.assertEquals(Load.LOAD_CSET_COLUMN, slotDescs.get(slotDescs.size() - 2).getColName());
        Assertions.assertEquals(Load.LOAD_OP_COLUMN, slotDescs.get(slotDescs.size() - 1).getColName());
    }

    @Test
    public void testNonFlexibleSchemaKeepsOpLastWithoutCset() {
        List<Column> schema = flexiblePrimaryKeySchema();
        expectFlexiblePrimaryKeySchema(schema);
        TupleDescriptor tuple = buildPrimaryKeyLoadTuple(schema, false);

        TOlapTableSchemaParam explicitlyOff = OlapTableSink.createSchema(1L, dstTable, tuple, null, true, false);
        // The 5-arg overload every non-flexible caller uses must behave exactly like flexible == false.
        TOlapTableSchemaParam fiveArg = OlapTableSink.createSchema(1L, dstTable, tuple, null, true);

        List<String> expected = Lists.newArrayList("k1", "v1", "v2", Load.LOAD_OP_COLUMN);
        for (TOlapTableSchemaParam schemaParam : Lists.newArrayList(explicitlyOff, fiveArg)) {
            Assertions.assertEquals(2, schemaParam.getIndexes().size());
            for (TOlapTableIndexSchema indexSchema : schemaParam.getIndexes()) {
                Assertions.assertEquals(expected, indexSchema.getColumns(),
                        "a non-flexible primary-key index has no column-set column and keeps __op last");
                Assertions.assertFalse(indexSchema.getColumns().contains(Load.LOAD_CSET_COLUMN));
            }
        }
    }

    /**
     * A flexible partial update never spreads a tablet's write, independently of the streaming flag: its
     * per-row column-set dictionary is delivered on the assumption that one node writes each tablet. The
     * control arm (same sink, same table, same settings, flag off) does spread, so the assertion is about
     * the flag and not some unrelated precondition.
     */
    @Test
    public void testFlexiblePartialUpdateNeverSpreadsAcrossNodes(@Injectable OlapTable table) {
        new Expectations() {
            {
                table.isCloudNativeTableOrMaterializedView();
                result = true;
                minTimes = 0;
                table.isFileBundling();
                result = true;
                minTimes = 0;
            }
        };

        TransactionState txnState = new TransactionState();
        txnState.setUseCombinedTxnLog(true);

        OlapTableSink sink = new OlapTableSink(table, getTuple(), Lists.newArrayList(1L),
                TWriteQuorumType.MAJORITY, false, false, false);
        sink.setMultiNodeWriteSettings(new OlapTableSink.MultiNodeWriteSettings(
                SessionVariable.MultiNodeTabletWriteMode.FORCE, 6, 0));

        int spreadWidth = Deencapsulation.invoke(sink, "writerNodeCount", new TOlapTableSink(), txnState);
        Assertions.assertEquals(6, spreadWidth,
                "control: a non-flexible load with every precondition met spreads to the node bound");

        sink.setFlexiblePartialUpdate(true);
        int flexibleWidth = Deencapsulation.invoke(sink, "writerNodeCount", new TOlapTableSink(), txnState);
        Assertions.assertEquals(OlapTableSink.NO_MULTI_NODE_WRITE, flexibleWidth,
                "a flexible partial update must stay on one node per tablet whatever the mode says");
    }

    @Test
    public void testWhereFoldedInDefinitionContext() {
        List<Column> schema = Lists.newArrayList(
                new Column("k", IntegerType.INT, true, null, false, null, ""),
                new Column("d", TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL64, 18, 4), false, null, true,
                        null, ""));
        MaterializedIndexMeta baseMeta = rangeIndexMeta(TARGET_BASE_INDEX_ID, schema);
        MaterializedIndexMeta mvMeta = rangeIndexMeta(TARGET_ROLLUP_INDEX_ID, schema);
        mvMeta.setDbId(TARGET_DB_ID);
        mvMeta.setWhereClause(SqlParser.parseSqlToExpr("d * d * d * d > 1", SqlModeHelper.MODE_DEFAULT));
        Map<Long, MaterializedIndexMeta> indexMetaIdToMeta = Maps.newLinkedHashMap();
        indexMetaIdToMeta.put(TARGET_BASE_INDEX_ID, baseMeta);
        indexMetaIdToMeta.put(TARGET_ROLLUP_INDEX_ID, mvMeta);
        Database db = new Database(TARGET_DB_ID, "sink_where_db");
        new MockUp<LocalMetastore>() {
            @Mock
            public Database getDb(long dbId) {
                return dbId == TARGET_DB_ID ? db : null;
            }
        };
        new Expectations() {
            {
                dstTable.getId();
                result = TARGET_TABLE_ID;
                minTimes = 0;
                dstTable.getName();
                result = "sink_where";
                minTimes = 0;
                dstTable.getBaseIndexMetaId();
                result = TARGET_BASE_INDEX_ID;
                minTimes = 0;
                dstTable.getIndexMetaByMetaId(TARGET_BASE_INDEX_ID);
                result = baseMeta;
                minTimes = 0;
                dstTable.getIndexMetaIdToMeta();
                result = indexMetaIdToMeta;
                dstTable.getBaseSchema();
                result = schema;
                minTimes = 0;
                dstTable.getKeysType();
                result = KeysType.DUP_KEYS;
                dstTable.getIndexes();
                result = Lists.newArrayList();
                dstTable.getBfColumnIds();
                result = Sets.newHashSet();
                dstTable.isRangeDistribution();
                result = false;
                minTimes = 0;
            }
        };

        ConnectContext session = new ConnectContext();
        session.getSessionVariable().setDecimalOverflowToDouble(true);
        TOlapTableSchemaParam schemaParam;
        try (var guard = session.bindScope()) {
            schemaParam = OlapTableSink.createSchema(TARGET_DB_ID, dstTable, buildOutputTuple(schema), null);
        }

        TOlapTableIndexSchema mvSchema = schemaParam.getIndexes().stream()
                .filter(index -> index.getId() == TARGET_ROLLUP_INDEX_ID).findFirst().orElseThrow();
        // The comparison's left operand, d * d * d * d, as the definition context types it.
        Assertions.assertEquals(TypeSerializer.toThrift(
                        TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL128, 38, 16)),
                mvSchema.getWhere_clause().getNodes().get(1).getType());
    }

}
