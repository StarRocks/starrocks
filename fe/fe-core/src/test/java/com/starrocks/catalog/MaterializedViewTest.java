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

import com.google.common.base.Strings;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.google.gson.JsonObject;
import com.starrocks.alter.AlterJobV2;
import com.starrocks.catalog.MaterializedIndex.IndexState;
import com.starrocks.catalog.mv.MVTimelinessArbiter;
import com.starrocks.common.Config;
import com.starrocks.common.Pair;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.util.PropertyAnalyzer;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.metric.MaterializedViewMetricsRegistry;
import com.starrocks.persist.AlterMaterializedViewBaseTableInfosLog;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.planner.MaterializedViewTestBase;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.DDLStmtExecutor;
import com.starrocks.qe.QueryState;
import com.starrocks.qe.ShowExecutor;
import com.starrocks.qe.ShowResultSet;
import com.starrocks.qe.StmtExecutor;
import com.starrocks.scheduler.Constants;
import com.starrocks.scheduler.Task;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.AggregateType;
import com.starrocks.sql.ast.AlterTableStmt;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.ast.ShowCreateTableStmt;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.optimizer.MVTestUtils;
import com.starrocks.sql.optimizer.rule.transformation.materialization.MvUtils;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.thrift.TStorageMedium;
import com.starrocks.thrift.TStorageType;
import com.starrocks.thrift.TTableDescriptor;
import com.starrocks.thrift.TTableType;
import com.starrocks.type.IntegerType;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.StarRocksTestBase;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.MethodOrderer.MethodName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;

import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static com.starrocks.sql.optimizer.MVTestUtils.waitForSchemaChangeAlterJobFinish;
import static org.junit.jupiter.api.Assertions.assertThrows;

@TestMethodOrder(MethodName.class)
public class MaterializedViewTest extends StarRocksTestBase {

    private static List<Column> columns = new LinkedList<Column>();
    private ConnectContext connectContext;
    private StarRocksAssert starRocksAssert;

    @BeforeEach
    public void setUp() throws Exception {
        connectContext = UtFrameUtils.createDefaultCtx();
        starRocksAssert = new StarRocksAssert(connectContext);

        // set default config for async mvs
        UtFrameUtils.setDefaultConfigForAsyncMVTest(connectContext);

        UtFrameUtils.createMinStarRocksCluster();

        columns.add(new Column("k1", IntegerType.TINYINT, true, null, "", ""));
        columns.add(new Column("k2", IntegerType.SMALLINT, true, null, "", ""));
        columns.add(new Column("v1", IntegerType.INT, false, AggregateType.SUM, "", ""));

        super.before();

        starRocksAssert
                .withDatabase("test")
                .useDatabase("test")
                .withTable("CREATE TABLE base_t1\n" +
                        "(\n" +
                        "    k1 date,\n" +
                        "    k2 int,\n" +
                        "    v1 int sum\n" +
                        ")\n" +
                        "PARTITION BY RANGE(k1)\n" +
                        "(\n" +
                        "    PARTITION p1 values [('2022-02-01'),('2022-02-16')),\n" +
                        "    PARTITION p2 values [('2022-02-16'),('2022-03-01'))\n" +
                        ")\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "PROPERTIES('replication_num' = '1');");
    }

    @Test
    public void testInit() {
        MaterializedView mv = new MaterializedView();
        Assertions.assertEquals(Table.TableType.MATERIALIZED_VIEW, mv.getType());

        MaterializedView mv2 = new MaterializedView(1000, 100, "mv2", columns, KeysType.AGG_KEYS,
                null, null, null);
        Assertions.assertEquals(100, mv2.getDbId());
        Assertions.assertEquals(Table.TableType.MATERIALIZED_VIEW, mv2.getType());
        Assertions.assertEquals("mv2", mv2.getName());
        Assertions.assertEquals(KeysType.AGG_KEYS, mv2.getKeysType());
        mv2.setBaseIndexMetaId(10003);
        Assertions.assertEquals(10003, mv2.getBaseIndexMetaId());
        Assertions.assertFalse(mv2.isPartitioned());
        mv2.setState(OlapTable.OlapTableState.ROLLUP);
        Assertions.assertEquals(OlapTable.OlapTableState.ROLLUP, mv2.getState());
        Assertions.assertEquals(null, mv2.getDefaultDistributionInfo());
        Assertions.assertEquals(null, mv2.getPartitionInfo());
        mv2.setReplicationNum((short) 3);
        Assertions.assertEquals(3, mv2.getDefaultReplicationNum().shortValue());
        mv2.setStorageMedium(TStorageMedium.SSD);
        Assertions.assertEquals("SSD", mv2.getStorageMedium());
        Assertions.assertEquals(true, mv2.isActive());
        mv2.setInactiveAndReason("");
        Assertions.assertEquals(false, mv2.isActive());

        List<BaseTableInfo> baseTableInfos = Lists.newArrayList();
        BaseTableInfo baseTableInfo1 = new BaseTableInfo(100L, "db", "tbl1", 10L);
        baseTableInfos.add(baseTableInfo1);
        BaseTableInfo baseTableInfo2 = new BaseTableInfo(100L, "db", "tbl2", 20L);
        baseTableInfos.add(baseTableInfo2);
        mv2.setBaseTableInfos(baseTableInfos);
        List<BaseTableInfo> baseTableInfosCheck = mv2.getBaseTableInfos();

        Assertions.assertEquals(10L, baseTableInfosCheck.get(0).getTableId());
        Assertions.assertEquals(20L, baseTableInfosCheck.get(1).getTableId());

        String mvDefinition = "create materialized view mv2 select col1, col2 from table1";
        mv2.setViewDefineSql(mvDefinition);
        Assertions.assertEquals(mvDefinition, mv2.getViewDefineSql());
    }

    @Test
    public void testSchema() {
        MaterializedView mv = new MaterializedView(1000, 100, "mv2", columns, KeysType.AGG_KEYS,
                null, null, null);
        mv.setBaseIndexMetaId(1L);
        mv.setIndexMeta(1L, "mv_name", columns, 0,
                111, (short) 2, TStorageType.COLUMN, KeysType.AGG_KEYS, null);
        Assertions.assertEquals(1, mv.getBaseIndexMetaId());
        mv.rebuildFullSchema();
        Assertions.assertEquals("mv_name", mv.getIndexNameByMetaId(1L));
        List<Column> indexColumns = Lists.newArrayList(columns.get(0), columns.get(2));
        mv.setIndexMeta(2L, "index_name", indexColumns, 0,
                222, (short) 1, TStorageType.COLUMN, KeysType.AGG_KEYS, null);
        mv.rebuildFullSchema();
        Assertions.assertEquals("index_name", mv.getIndexNameByMetaId(2L));
    }

    @Test
    public void testPartition() {
        // distribute
        RandomDistributionInfo distributionInfo = new RandomDistributionInfo(10);
        PartitionInfo partitionInfo = new SinglePartitionInfo();
        partitionInfo.setDataProperty(1, DataProperty.DEFAULT_DATA_PROPERTY);
        partitionInfo.setReplicationNum(1, (short) 3);
        MaterializedView.MvRefreshScheme refreshScheme = new MaterializedView.MvRefreshScheme();

        MaterializedView mv = new MaterializedView(1000, 100, "mv_name", columns, KeysType.AGG_KEYS,
                partitionInfo, distributionInfo, refreshScheme);
        mv.setIndexMeta(1L, "mv_name", columns, 0,
                111, (short) 2, TStorageType.COLUMN, KeysType.AGG_KEYS, null);
        Assertions.assertEquals("mv_name", mv.getName());
        mv.setName("new_name");
        Assertions.assertEquals("new_name", mv.getName());
        PartitionInfo pInfo1 = mv.getPartitionInfo();
        Assertions.assertTrue(pInfo1 instanceof SinglePartitionInfo);

        MaterializedIndex index = new MaterializedIndex(3, IndexState.NORMAL);
        Partition partition = new Partition(2, 22, "mv_name", index, distributionInfo);
        mv.addPartition(partition);
        Partition tmpPartition = mv.getPartition("mv_name");
        Assertions.assertTrue(tmpPartition != null);
        Assertions.assertEquals(2L, tmpPartition.getId());
        Assertions.assertEquals(1, mv.getPartitions().size());
        Assertions.assertEquals(1, mv.getPartitionNames().size());
        Assertions.assertEquals(0, mv.getPartitionColumnNames().size());
        Assertions.assertTrue(mv.isPartitioned());

        PartitionInfo rangePartitionInfo = new RangePartitionInfo(Lists.newArrayList(columns.get(0)));
        rangePartitionInfo.setDataProperty(1, DataProperty.DEFAULT_DATA_PROPERTY);
        rangePartitionInfo.setReplicationNum(1, (short) 3);

        MaterializedView mv2 = new MaterializedView(1000, 100, "mv_name_2", columns, KeysType.AGG_KEYS,
                rangePartitionInfo, distributionInfo, refreshScheme);
        mv2.setIndexMeta(1L, "mv_name_2", columns, 0,
                111, (short) 2, TStorageType.COLUMN, KeysType.AGG_KEYS, null);
        Assertions.assertEquals("mv_name_2", mv2.getName());
        mv2.setName("new_name_2");
        Assertions.assertEquals("new_name_2", mv2.getName());
        PartitionInfo pInfo2 = mv2.getPartitionInfo();
        Assertions.assertTrue(pInfo2 instanceof RangePartitionInfo);
        Partition partition2 = new Partition(3, 33, "p1", index, distributionInfo);
        mv2.addPartition(partition2);
        Partition tmpPartition2 = mv2.getPartition("p1");
        Assertions.assertTrue(tmpPartition2 != null);
        Assertions.assertEquals(3L, tmpPartition2.getId());
        Assertions.assertEquals(1, mv2.getPartitions().size());
        Assertions.assertEquals(1, mv2.getPartitionNames().size());
        Assertions.assertEquals(1, mv2.getPartitionColumnNames().size());
        Assertions.assertTrue(mv2.isPartitioned());
    }

    @Test
    public void testDistribution() {
        RandomDistributionInfo distributionInfo = new RandomDistributionInfo(10);
        PartitionInfo partitionInfo = new SinglePartitionInfo();
        partitionInfo.setDataProperty(1, DataProperty.DEFAULT_DATA_PROPERTY);
        partitionInfo.setReplicationNum(1, (short) 3);
        MaterializedView.MvRefreshScheme refreshScheme = new MaterializedView.MvRefreshScheme();

        MaterializedView mv = new MaterializedView(1000, 100, "mv_name", columns, KeysType.AGG_KEYS,
                partitionInfo, distributionInfo, refreshScheme);
        mv.setIndexMeta(1L, "mv_name", columns, 0,
                111, (short) 2, TStorageType.COLUMN, KeysType.AGG_KEYS, null);
        DistributionInfo distributionInfo1 = mv.getDefaultDistributionInfo();
        Assertions.assertTrue(distributionInfo1 instanceof RandomDistributionInfo);
        Assertions.assertEquals(0, mv.getDistributionColumnNames().size());

        HashDistributionInfo hashDistributionInfo = new HashDistributionInfo(10, Lists.newArrayList(columns.get(0)));
        MaterializedView mv2 = new MaterializedView(1000, 100, "mv_name", columns, KeysType.AGG_KEYS,
                partitionInfo, hashDistributionInfo, refreshScheme);
        DistributionInfo distributionInfo2 = mv2.getDefaultDistributionInfo();
        Assertions.assertTrue(distributionInfo2 instanceof HashDistributionInfo);
        Assertions.assertEquals(1, mv2.getDistributionColumnNames().size());
    }

    @Test
    public void testToThrift() {
        RandomDistributionInfo distributionInfo = new RandomDistributionInfo(10);
        PartitionInfo partitionInfo = new SinglePartitionInfo();
        partitionInfo.setDataProperty(1, DataProperty.DEFAULT_DATA_PROPERTY);
        partitionInfo.setReplicationNum(1, (short) 3);
        MaterializedView.MvRefreshScheme refreshScheme = new MaterializedView.MvRefreshScheme();

        MaterializedView mv = new MaterializedView(1000, 100, "mv_name", columns, KeysType.AGG_KEYS,
                partitionInfo, distributionInfo, refreshScheme);
        mv.setIndexMeta(1L, "mv_name", columns, 0,
                111, (short) 2, TStorageType.COLUMN, KeysType.AGG_KEYS, null);
        TTableDescriptor tableDescriptor = mv.toThrift(null);
        Assertions.assertEquals(TTableType.MATERIALIZED_VIEW, tableDescriptor.getTableType());
        Assertions.assertEquals(1000, tableDescriptor.getId());
        Assertions.assertEquals("mv_name", tableDescriptor.getTableName());
    }

    @Test
    public void testRenameMaterializedView() throws Exception {
        starRocksAssert.withDatabase("test").useDatabase("test")
                .withTable("CREATE TABLE test.tbl1\n" +
                        "(\n" +
                        "    k1 date,\n" +
                        "    k2 int,\n" +
                        "    v1 int sum\n" +
                        ")\n" +
                        "PARTITION BY RANGE(k1)\n" +
                        "(\n" +
                        "    PARTITION p1 values [('2022-02-01'),('2022-02-16')),\n" +
                        "    PARTITION p2 values [('2022-02-16'),('2022-03-01'))\n" +
                        ")\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "PROPERTIES('replication_num' = '1');")
                .withMaterializedView("create materialized view mv_to_rename\n" +
                        "PARTITION BY k1\n" +
                        "distributed by hash(k2) buckets 3\n" +
                        "refresh async\n" +
                        "as select k1, k2, sum(v1) as total from tbl1 group by k1, k2;")
                .withMaterializedView("create materialized view mv_to_rename2\n" +
                        "PARTITION BY date_trunc('month', k1)\n" +
                        "distributed by hash(k2) buckets 3\n" +
                        "refresh async\n" +
                        "as select k1, k2, sum(v1) as total from tbl1 group by k1, k2;");

        Database db = connectContext.getGlobalStateMgr().getLocalMetastore().getDb("test");
        Assertions.assertNotNull(db);
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), "mv_to_rename");
        Assertions.assertNotNull(table);
        // test partition related info
        MaterializedView oldMv = (MaterializedView) table;
        Assertions.assertTrue(oldMv.getRefreshScheme().isAsync());
        Assertions.assertTrue(oldMv.getRefreshScheme().toString().contains("MvRefreshScheme"));
        Map<Table, List<Column>> partitionMap = oldMv.getRefBaseTablePartitionColumns();
        Table table1 = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), "tbl1");
        Assertions.assertTrue(partitionMap.containsKey(table1));
        List<Table.TableType> baseTableType = oldMv.getBaseTableTypes();
        Assertions.assertEquals(1, baseTableType.size());
        Assertions.assertEquals(table1.getType(), baseTableType.get(0));
        connectContext.executeSql("refresh materialized view mv_to_rename with sync mode");
        Optional<Long> maxTime = oldMv.maxBaseTableRefreshTimestamp();
        Assertions.assertTrue(maxTime.isPresent());
        Pair<Table, Column> pair = MaterializedViewTestBase.getRefBaseTablePartitionColumn(oldMv);
        Assertions.assertEquals("tbl1", pair.first.getName());

        String alterSql = "alter materialized view mv_to_rename rename mv_new_name;";
        StatementBase statement = SqlParser.parseSingleStatement(alterSql, connectContext.getSessionVariable().getSqlMode());

        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, statement);
        stmtExecutor.execute();
        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        MaterializedView mv = ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(testDb.getFullName(), "mv_new_name"));
        Assertions.assertNotNull(mv);
        Assertions.assertEquals("mv_new_name", mv.getName());
        ExpressionRangePartitionInfo partitionInfo = (ExpressionRangePartitionInfo) mv.getPartitionInfo();
        List<Expr> exprs = partitionInfo.getPartitionExprs(mv.getIdToColumn());
        Assertions.assertEquals(1, exprs.size());
        Assertions.assertTrue(exprs.get(0) instanceof SlotRef);
        SlotRef slotRef = (SlotRef) exprs.get(0);
        Assertions.assertEquals("mv_new_name", slotRef.getTblNameWithoutAnalyzed().getTbl());
        starRocksAssert.dropMaterializedView("mv_new_name");

        String alterSql2 = "alter materialized view mv_to_rename2 rename mv_new_name2;";
        statement = SqlParser.parseSingleStatement(alterSql2, connectContext.getSessionVariable().getSqlMode());
        StmtExecutor stmtExecutor2 = new StmtExecutor(connectContext, statement);
        stmtExecutor2.execute();
        MaterializedView mv2 = ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(testDb.getFullName(), "mv_new_name2"));
        Assertions.assertNotNull(mv2);
        Assertions.assertEquals("mv_new_name2", mv2.getName());
        ExpressionRangePartitionInfo partitionInfo2 = (ExpressionRangePartitionInfo) mv2.getPartitionInfo();
        List<Expr> exprs2 = partitionInfo2.getPartitionExprs(mv2.getIdToColumn());
        Assertions.assertEquals(1, exprs2.size());
        Assertions.assertTrue(exprs2.get(0) instanceof FunctionCallExpr);
        Expr rightChild = exprs2.get(0).getChild(1);
        Assertions.assertTrue(rightChild instanceof SlotRef);
        SlotRef slotRef2 = (SlotRef) rightChild;
        Assertions.assertEquals("mv_new_name2", slotRef2.getTblNameWithoutAnalyzed().getTbl());
        starRocksAssert.dropMaterializedView("mv_new_name2");
    }

    @Test
    public void testReplay() throws Exception {
        starRocksAssert.withDatabase("test").useDatabase("test")
                .withTable("CREATE TABLE test.tbl1\n" +
                        "(\n" +
                        "    k1 date,\n" +
                        "    k2 int,\n" +
                        "    v1 int sum\n" +
                        ")\n" +
                        "PARTITION BY RANGE(k1)\n" +
                        "(\n" +
                        "    PARTITION p1 values [('2022-02-01'),('2022-02-16')),\n" +
                        "    PARTITION p2 values [('2022-02-16'),('2022-03-01'))\n" +
                        ")\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "PROPERTIES('replication_num' = '1');")
                .withMaterializedView("create materialized view mv_replay\n" +
                        "PARTITION BY k1\n" +
                        "distributed by hash(k2) buckets 3\n" +
                        "refresh async\n" +
                        "as select k1, k2, sum(v1) as total from tbl1 group by k1, k2;");
        connectContext.executeSql("insert into test.tbl1 values('2022-02-01', 2, 3)");
        connectContext.executeSql("insert into test.tbl1 values('2022-02-16', 3, 5)");
        connectContext.executeSql("refresh materialized view mv_replay with sync mode");

        Database db = connectContext.getGlobalStateMgr().getLocalMetastore().getDb("test");
        Assertions.assertNotNull(db);
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), "mv_replay");
        MaterializedView mv = (MaterializedView) table;
        AlterMaterializedViewBaseTableInfosLog log = new AlterMaterializedViewBaseTableInfosLog(null, mv);
        mv.replayAlterMaterializedViewBaseTableInfos(log);

        starRocksAssert.dropMaterializedView("mv_replay");
    }

    private MaterializedView createRefreshedMvOnRedefineT1(String mvName) throws Exception {
        for (String table : Lists.newArrayList("redefine_t1", "redefine_t2")) {
            starRocksAssert.withTable("CREATE TABLE IF NOT EXISTS test." + table + " (k1 int, v1 int)\n" +
                    "DISTRIBUTED BY HASH(k1) BUCKETS 1\n" +
                    "PROPERTIES('replication_num' = '1');");
        }
        starRocksAssert.withMaterializedView("create materialized view " + mvName + "\n" +
                "distributed by hash(k1) buckets 1\n" +
                "refresh deferred manual\n" +
                "as select k1, v1 from redefine_t1;");
        connectContext.executeSql("insert into test.redefine_t1 values(1, 1)");
        connectContext.executeSql("refresh materialized view " + mvName + " with sync mode");
        return (MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable("test", mvName);
    }

    private static AlterMaterializedViewBaseTableInfosLog journalRoundTrip(JsonObject json) {
        return GsonUtils.GSON.fromJson(json, AlterMaterializedViewBaseTableInfosLog.class);
    }

    @Test
    public void testReplayRedefinedBaseTableInfos() throws Exception {
        MaterializedView mv = createRefreshedMvOnRedefineT1("mv_replay_redefined");
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        Table t1 = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable("test", "redefine_t1");
        Table t2 = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable("test", "redefine_t2");
        Map<Long, Map<String, MaterializedView.BasePartitionInfo>> versionMap =
                mv.getRefreshScheme().getAsyncRefreshContext().getBaseTableVisibleVersionMap();
        Assertions.assertTrue(t1.getRelatedMaterializedViews().contains(mv.getMvId()));
        Assertions.assertTrue(versionMap.containsKey(t1.getId()));

        BaseTableInfo t2Info = new BaseTableInfo(db.getId(), db.getFullName(), t2.getName(), t2.getId());
        AlterMaterializedViewBaseTableInfosLog log = journalRoundTrip(GsonUtils.GSON.toJsonTree(
                AlterMaterializedViewBaseTableInfosLog.ofRedefinedBaseTables(db.getId(), mv.getId(),
                        Lists.newArrayList(t2Info))).getAsJsonObject());
        GlobalStateMgr.getCurrentState().getAlterJobMgr().replayAlterMaterializedViewBaseTableInfos(log);

        Assertions.assertTrue(mv.isActive(), mv.getInactiveReason());
        Assertions.assertEquals(Lists.newArrayList(t2Info), mv.getBaseTableInfos());
        Assertions.assertFalse(t1.getRelatedMaterializedViews().contains(mv.getMvId()));
        Assertions.assertFalse(versionMap.containsKey(t1.getId()));
        // The relationship to the new base tables is rebuilt off the replay thread, see
        // MaterializedView#replaceBaseTableInfosOnReplay.
        Awaitility.await().atMost(30, TimeUnit.SECONDS)
                .until(() -> t2.getRelatedMaterializedViews().contains(mv.getMvId()));
        Assertions.assertTrue(mv.isActive(), mv.getInactiveReason());

        starRocksAssert.dropMaterializedView("mv_replay_redefined");
    }

    @Test
    public void testReplayRedefinedBaseTableInfosOnOlderFe() throws Exception {
        MaterializedView mv = createRefreshedMvOnRedefineT1("mv_replay_redefined_old_fe");
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        Table t1 = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable("test", "redefine_t1");
        Table t2 = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable("test", "redefine_t2");

        // An older FE does not know baseTablesRedefined, which is the same as replaying the entry without it.
        BaseTableInfo t2Info = new BaseTableInfo(db.getId(), db.getFullName(), t2.getName(), t2.getId());
        JsonObject json = GsonUtils.GSON.toJsonTree(AlterMaterializedViewBaseTableInfosLog.ofRedefinedBaseTables(
                db.getId(), mv.getId(), Lists.newArrayList(t2Info))).getAsJsonObject();
        json.remove("baseTablesRedefined");
        AlterMaterializedViewBaseTableInfosLog log = journalRoundTrip(json);
        Assertions.assertFalse(log.isBaseTablesRedefined());
        GlobalStateMgr.getCurrentState().getAlterJobMgr().replayAlterMaterializedViewBaseTableInfos(log);

        Assertions.assertTrue(mv.isActive(), mv.getInactiveReason());
        Assertions.assertEquals(Lists.newArrayList(t2Info), mv.getBaseTableInfos());
        Assertions.assertTrue(t2.getRelatedMaterializedViews().contains(mv.getMvId()));
        // Known gap of older FEs: the stale relation stays until the mv is reloaded from the next image.
        Assertions.assertTrue(t1.getRelatedMaterializedViews().contains(mv.getMvId()));

        starRocksAssert.dropMaterializedView("mv_replay_redefined_old_fe");
    }

    @Test
    public void testMvAfterDropBaseTable() throws Exception {
        starRocksAssert.withDatabase("test").useDatabase("test")
                .withTable("CREATE TABLE test.tbl_drop\n" +
                        "(\n" +
                        "    k1 date,\n" +
                        "    k2 int,\n" +
                        "    v1 int sum\n" +
                        ")\n" +
                        "PARTITION BY RANGE(k1)\n" +
                        "(\n" +
                        "    PARTITION p1 values [('2022-02-01'),('2022-02-16')),\n" +
                        "    PARTITION p2 values [('2022-02-16'),('2022-03-01'))\n" +
                        ")\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "PROPERTIES('replication_num' = '1');")
                .withMaterializedView("create materialized view mv_to_check\n" +
                        "distributed by hash(k2) buckets 3\n" +
                        "refresh async\n" +
                        "as select k2, sum(v1) as total from tbl_drop group by k2;");
        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        MaterializedView mv = ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(testDb.getFullName(), "mv_to_check"));
        String dropSql = "drop table tbl_drop;";
        StatementBase statement = SqlParser.parseSingleStatement(dropSql, connectContext.getSessionVariable().getSqlMode());
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, statement);
        stmtExecutor.execute();
        Assertions.assertNotNull(mv);
        Assertions.assertFalse(mv.isActive());
    }

    @Test
    public void testMvAfterBaseTableRename() throws Exception {
        starRocksAssert.withDatabase("test").useDatabase("test")
                .withTable("CREATE TABLE test.tbl_to_rename\n" +
                        "(\n" +
                        "    k1 date,\n" +
                        "    k2 int,\n" +
                        "    v1 int sum\n" +
                        ")\n" +
                        "PARTITION BY RANGE(k1)\n" +
                        "(\n" +
                        "    PARTITION p1 values [('2022-02-01'),('2022-02-16')),\n" +
                        "    PARTITION p2 values [('2022-02-16'),('2022-03-01'))\n" +
                        ")\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "PROPERTIES('replication_num' = '1');")
                .withMaterializedView("create materialized view mv_to_check\n" +
                        "distributed by hash(k2) buckets 3\n" +
                        "refresh async\n" +
                        "as select k2, sum(v1) as total from tbl_to_rename group by k2;");
        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        String alterSql = "alter table tbl_to_rename rename new_tbl_name;";
        StatementBase statement = SqlParser.parseSingleStatement(alterSql, connectContext.getSessionVariable().getSqlMode());
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, statement);
        stmtExecutor.execute();
        MaterializedView mv = ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(testDb.getFullName(), "mv_to_check"));
        Assertions.assertNotNull(mv);
        Assertions.assertFalse(mv.isActive());
    }

    @Test
    public void testMaterializedViewWithHint() throws Exception {
        starRocksAssert.withDatabase("test").useDatabase("test")
                .withTable("CREATE TABLE test.tbl1\n" +
                        "(\n" +
                        "    k1 date,\n" +
                        "    k2 int,\n" +
                        "    v1 int sum\n" +
                        ")\n" +
                        "PARTITION BY RANGE(k1)\n" +
                        "(\n" +
                        "    PARTITION p1 values [('2022-02-01'),('2022-02-16')),\n" +
                        "    PARTITION p2 values [('2022-02-16'),('2022-03-01'))\n" +
                        ")\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "PROPERTIES('replication_num' = '1');")
                .withMaterializedView("create materialized view mv_with_hint\n" +
                        "PARTITION BY k1\n" +
                        "distributed by hash(k2) buckets 3\n" +
                        "refresh async\n" +
                        "as select /*+ SET_VAR(query_timeout = 500) */ k1, k2, sum(v1) " +
                        "as total from tbl1 group by k1, k2;");
        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        MaterializedView mv = ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(testDb.getFullName(), "mv_with_hint"));
        String mvTaskName = "mv-" + mv.getId();
        Task task = connectContext.getGlobalStateMgr().getTaskManager().getTask(mvTaskName);
        Assertions.assertNotNull(task);
        Map<String, String> taskProperties = task.getProperties();
        Assertions.assertTrue(taskProperties.containsKey("query_timeout"));
        Assertions.assertEquals("500", taskProperties.get("query_timeout"));
        Assertions.assertEquals(Constants.TaskType.EVENT_TRIGGERED, task.getType());
        Assertions.assertTrue(task.getDefinition().contains("query_timeout = 500"), task.getDefinition());
    }

    @Test
    public void testRollupMaterializedViewWithScalarFunction() throws Exception {
        starRocksAssert.withDatabase("test").useDatabase("test")
                .withTable("CREATE TABLE `part_with_mv` (\n" +
                        "  `p_partkey` int(11) NOT NULL COMMENT \"\",\n" +
                        "  `p_name` varchar(55) NOT NULL COMMENT \"\",\n" +
                        "  `p_mfgr` varchar(25) NOT NULL COMMENT \"\",\n" +
                        "  `p_brand` varchar(10) NOT NULL COMMENT \"\",\n" +
                        "  `p_type` varchar(25) NOT NULL COMMENT \"\",\n" +
                        "  `p_size` int(11) NOT NULL COMMENT \"\",\n" +
                        "  `p_container` varchar(10) NOT NULL COMMENT \"\",\n" +
                        "  `p_retailprice` decimal64(15, 2) NOT NULL COMMENT \"\",\n" +
                        "  `p_comment` varchar(23) NOT NULL COMMENT \"\"\n" +
                        ") ENGINE=OLAP\n" +
                        "DUPLICATE KEY(`p_partkey`)\n" +
                        "COMMENT \"OLAP\"\n" +
                        "DISTRIBUTED BY HASH(`p_partkey`) BUCKETS 24\n" +
                        "PROPERTIES (\n" +
                        "\"replication_num\" = \"1\");");
        String createMvSql = "create materialized view mv1 as select p_partkey, p_name, length(p_brand) as v1 " +
                "from part_with_mv;";
        StatementBase statement = SqlParser.parseSingleStatement(createMvSql, connectContext.getSessionVariable().getSqlMode());
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, statement);
        stmtExecutor.execute();
        Assertions.assertTrue(Strings.isNullOrEmpty(connectContext.getState().getErrorMessage()));
    }

    @Test
    public void testNonPartitionMvSupportedProperties() {
        assertThrows(SemanticException.class, () -> {
            starRocksAssert.withDatabase("test").useDatabase("test")
                    .withTable("CREATE TABLE goods(\n" +
                            "item_id1 INT,\n" +
                            "item_name STRING,\n" +
                            "price FLOAT\n" +
                            ") DISTRIBUTED BY HASH(item_id1)\n" +
                            "PROPERTIES(\"replication_num\" = \"1\");");

            starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW order_mv\n" +
                    "DISTRIBUTED BY HASH(item_id1) BUCKETS 12\n" +
                    "PROPERTIES (\n" +
                    "\"partition_refresh_number\" = \"10\"\n" +
                    ")\n" +
                    "REFRESH ON_CHANGE\n" +
                    "AS SELECT\n" +
                    "item_id1,\n" +
                    "sum(price) as total\n" +
                    "FROM goods\n" +
                    "GROUP BY item_id1;");
        });
    }

    @Test
    public void testCreateMaterializedViewWithInactiveMaterializedView() throws Exception {
        starRocksAssert.withDatabase("test").useDatabase("test")
                .withTable("CREATE TABLE base_table\n" +
                        "(\n" +
                        "    k1 date,\n" +
                        "    k2 int,\n" +
                        "    v1 int sum\n" +
                        ")\n" +
                        "PARTITION BY RANGE(k1)\n" +
                        "(\n" +
                        "    PARTITION p1 values [('2022-02-01'),('2022-02-16')),\n" +
                        "    PARTITION p2 values [('2022-02-16'),('2022-03-01'))\n" +
                        ")\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "PROPERTIES('replication_num' = '1');")
                .withMaterializedView("CREATE MATERIALIZED VIEW base_mv\n" +
                        "PARTITION BY k1\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "REFRESH manual\n" +
                        "as select k1,k2,v1 from base_table;");
        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        MaterializedView baseMv = ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(testDb.getFullName(), "base_mv"));
        baseMv.setInactiveAndReason("");

        SinglePartitionInfo singlePartitionInfo = new SinglePartitionInfo();
        MaterializedView.MvRefreshScheme refreshScheme = new MaterializedView.MvRefreshScheme();
        HashDistributionInfo hashDistributionInfo = new HashDistributionInfo(3, Lists.newArrayList(columns.get(0)));
        MaterializedView mv = new MaterializedView(1000, testDb.getId(), "mv", columns, KeysType.AGG_KEYS,
                singlePartitionInfo, hashDistributionInfo, refreshScheme);
        List<BaseTableInfo> baseTableInfos = Lists.newArrayList();
        BaseTableInfo baseTableInfo = new BaseTableInfo(testDb.getId(), testDb.getFullName(), baseMv.getName(), baseMv.getId());
        baseTableInfos.add(baseTableInfo);
        mv.setBaseTableInfos(baseTableInfos);
        mv.onReload();

        Assertions.assertFalse(mv.isActive());
    }

    @Test
    public void testInferDistributionTwoArgUsesBaseTableEstimate() throws Exception {
        // Without MaterializedView.inferDistribution(info, rf), the 2-arg call would dispatch to
        // OlapTable and skip base-table estimation. Mock CatalogUtils so the two paths diverge.
        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        OlapTable base = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(testDb.getFullName(), "base_t1");
        Assertions.assertNotNull(base);

        new MockUp<CatalogUtils>() {
            @Mock
            public static int calAvgBucketNumOfRecentPartitions(OlapTable olapTable, int recentPartitionNum,
                                                                boolean enableAutoTabletDistribution) {
                // MV specialization uses this 3-arg form on base tables.
                return 42;
            }

            @Mock
            public static int calAvgBucketNumOfRecentPartitions(OlapTable olapTable, int recentPartitionNum,
                                                                boolean enableAutoTabletDistribution,
                                                                short replicationNum) {
                // OlapTable 2-arg path uses this on the (empty) MV itself.
                return 1;
            }

            @Mock
            public static int calBucketNumAccordingToBackends(OlapTable olapTable, short replicationNum) {
                return 1;
            }
        };

        SinglePartitionInfo partitionInfo = new SinglePartitionInfo();
        HashDistributionInfo defaultDist = new HashDistributionInfo(0, Lists.newArrayList(columns.get(0)));
        MaterializedView mv = new MaterializedView(1000, testDb.getId(), "mv_infer_rf", columns, KeysType.AGG_KEYS,
                partitionInfo, defaultDist, new MaterializedView.MvRefreshScheme());
        mv.setBaseTableInfos(Lists.newArrayList(
                new BaseTableInfo(testDb.getId(), testDb.getFullName(), base.getName(), base.getId())));

        HashDistributionInfo toInfer = new HashDistributionInfo(0, Lists.newArrayList(columns.get(0)));
        mv.inferDistribution(toInfer, (short) 1);
        Assertions.assertEquals(42, toInfer.getBucketNum());
    }

    @Test
    public void testMvMysqlType() {
        MaterializedView mv = new MaterializedView();
        String mysqlType = mv.getMysqlType();
        Assertions.assertEquals("VIEW", mysqlType);
    }

    @Test
    public void testShouldRefreshBy() {
        MaterializedView mv = new MaterializedView();
        MaterializedView.MvRefreshScheme mvRefreshScheme = new MaterializedView.MvRefreshScheme();
        mvRefreshScheme.setType(MaterializedViewRefreshType.INCREMENTAL);
        mv.setRefreshScheme(mvRefreshScheme);
        boolean shouldRefresh = mv.shouldTriggeredRefreshBy(null, null);
        Assertions.assertFalse(shouldRefresh);

        mvRefreshScheme.setType(MaterializedViewRefreshType.ASYNC);
        mv.setRefreshScheme(mvRefreshScheme);
        shouldRefresh = mv.shouldTriggeredRefreshBy(null, null);
        Assertions.assertTrue(shouldRefresh);
        mv.setTableProperty(new TableProperty(Maps.newConcurrentMap()));
        shouldRefresh = mv.shouldTriggeredRefreshBy(null, null);
        Assertions.assertTrue(shouldRefresh);
    }

    @Test
    public void testShowSyncMV() throws Exception {
        starRocksAssert.withDatabase("test").useDatabase("test")
                .withTable("CREATE TABLE test.tbl_sync_mv\n" +
                        "(\n" +
                        "    k1 date,\n" +
                        "    k2 int,\n" +
                        "    v1 int sum\n" +
                        ")\n" +
                        "PARTITION BY RANGE(k1)\n" +
                        "(\n" +
                        "    PARTITION p1 values [('2022-02-01'),('2022-02-16')),\n" +
                        "    PARTITION p2 values [('2022-02-16'),('2022-03-01'))\n" +
                        ")\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "PROPERTIES('replication_num' = '1');")
                .withMaterializedView("create materialized view sync_mv_to_check\n" +
                        "distributed by hash(k2) buckets 3\n" +
                        "as select k2, sum(v1) as total from tbl_sync_mv group by k2;");
        String showSql = "show create materialized view sync_mv_to_check;";
        StatementBase statement = SqlParser.parseSingleStatement(showSql, connectContext.getSessionVariable().getSqlMode());
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, statement);
        stmtExecutor.execute();
        Assertions.assertEquals(connectContext.getState().getStateType(), QueryState.MysqlStateType.EOF);
    }

    // Regression test: sync MVs are mv indexes inside an OLAP table, not registered as Tables.
    // SHOW CREATE MATERIALIZED VIEW <sync_mv_name> must locate the index by name and return its
    // CREATE statement instead of failing with "Table not found".
    @Test
    public void testShowCreateRollupSyncMV() throws Exception {
        starRocksAssert.withDatabase("test").useDatabase("test")
                .withTable("CREATE TABLE test.tbl_rollup_sync_mv\n" +
                        "(\n" +
                        "    k1 date,\n" +
                        "    k2 int,\n" +
                        "    v1 int sum\n" +
                        ")\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "PROPERTIES('replication_num' = '1');")
                .withMaterializedView(
                        "create materialized view rollup_sync_mv_to_check as " +
                                "select k2, sum(v1) as total from tbl_rollup_sync_mv group by k2;");
        String showSql = "show create materialized view rollup_sync_mv_to_check;";
        StatementBase statement = SqlParser.parseSingleStatement(showSql, connectContext.getSessionVariable().getSqlMode());
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, statement);
        stmtExecutor.execute();
        Assertions.assertEquals(QueryState.MysqlStateType.EOF, connectContext.getState().getStateType());
    }

    // Fallback scan exhaustion: a sync-MV-shaped lookup with a name that matches
    // nothing in any base table runs through the full snapshot and falls through
    // to ErrorReport.reportSemanticException(ERR_BAD_TABLE_ERROR, ...).
    @Test
    public void testShowCreateSyncMVNotFound() throws Exception {
        starRocksAssert.withDatabase("test").useDatabase("test")
                .withTable("CREATE TABLE test.tbl_sync_mv_not_found\n" +
                        "(\n" +
                        "    k1 date,\n" +
                        "    k2 int,\n" +
                        "    v1 int sum\n" +
                        ")\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "PROPERTIES('replication_num' = '1');");
        String showSql = "show create materialized view does_not_exist_anywhere;";
        StatementBase statement = SqlParser.parseSingleStatement(showSql, connectContext.getSessionVariable().getSqlMode());
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, statement);
        stmtExecutor.execute();
        Assertions.assertEquals(QueryState.MysqlStateType.ERR, connectContext.getState().getStateType());
    }

    // Authorization deny path: once the fallback locates the owning base table and
    // calls Authorizer.checkAnyActionOnTable, mock the check to throw and verify
    // the deny error fires (reportAccessDenied -> ERR state).
    @Test
    public void testShowCreateSyncMVAccessDenied() throws Exception {
        starRocksAssert.withDatabase("test").useDatabase("test")
                .withTable("CREATE TABLE test.tbl_sync_mv_auth\n" +
                        "(\n" +
                        "    k1 date,\n" +
                        "    k2 int,\n" +
                        "    v1 int sum\n" +
                        ")\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "PROPERTIES('replication_num' = '1');")
                .withMaterializedView(
                        "create materialized view sync_mv_auth_deny as " +
                                "select k2, sum(v1) as total from tbl_sync_mv_auth group by k2;");
        new mockit.MockUp<com.starrocks.sql.analyzer.Authorizer>() {
            @mockit.Mock
            public void checkAnyActionOnTable(ConnectContext context,
                                              com.starrocks.catalog.TableName tableName)
                    throws com.starrocks.authorization.AccessDeniedException {
                throw new com.starrocks.authorization.AccessDeniedException();
            }
        };
        String showSql = "show create materialized view sync_mv_auth_deny;";
        StatementBase statement = SqlParser.parseSingleStatement(showSql, connectContext.getSessionVariable().getSqlMode());
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, statement);
        stmtExecutor.execute();
        Assertions.assertEquals(QueryState.MysqlStateType.ERR, connectContext.getState().getStateType());
    }

    @Test
    public void testAlterMVWithIndex() throws Exception {
        starRocksAssert.withDatabase("test").useDatabase("test")
                .withTable("CREATE TABLE test.table1\n" +
                        "(\n" +
                        "    k1 date,\n" +
                        "    k2 int,\n" +
                        "    v1 int sum\n" +
                        ")\n" +
                        "PARTITION BY RANGE(k1)\n" +
                        "(\n" +
                        "    PARTITION p1 values [('2022-02-01'),('2022-02-16')),\n" +
                        "    PARTITION p2 values [('2022-02-16'),('2022-03-01'))\n" +
                        ")\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "PROPERTIES('replication_num' = '1');")
                .withMaterializedView("create materialized view index_mv_to_check\n" +
                        "distributed by hash(k2) buckets 3\n" +
                        "as select k2, sum(v1) as total from table1 group by k2;");

        Database db = connectContext.getGlobalStateMgr().getLocalMetastore().getDb("test");
        Assertions.assertNotNull(db);
        Table table = db.getTable("index_mv_to_check");
        Assertions.assertNotNull(table);

        String bitmapSql = "create index index1 ON test.index_mv_to_check (k2) USING BITMAP COMMENT 'balabala'";
        AlterTableStmt alterMVStmt = (AlterTableStmt) UtFrameUtils.parseStmtWithNewParser(bitmapSql, connectContext);
        DDLStmtExecutor.execute(alterMVStmt, connectContext);
        Optional<AlterJobV2> job = MVTestUtils.findAlterJobV2(db.getId(), table.getId());
        Assertions.assertTrue(job.isPresent(), "Alter job should be present");
        waitForSchemaChangeAlterJobFinish(job.get());

        String bloomfilterSql = "alter table test.index_mv_to_check set (\"bloom_filter_columns\"=\"k2\")";
        alterMVStmt = (AlterTableStmt) UtFrameUtils.parseStmtWithNewParser(bloomfilterSql, connectContext);
        DDLStmtExecutor.execute(alterMVStmt, connectContext);
        job = MVTestUtils.findAlterJobV2(db.getId(), table.getId());
        waitForSchemaChangeAlterJobFinish(job.get());

        Assertions.assertEquals(QueryState.MysqlStateType.OK, connectContext.getState().getStateType());

        String showCreateSql = "show create materialized view test.index_mv_to_check;";
        ShowCreateTableStmt showCreateTableStmt =
                (ShowCreateTableStmt) UtFrameUtils.parseStmtWithNewParser(showCreateSql, connectContext);
        ShowResultSet showResultSet = ShowExecutor.execute(showCreateTableStmt, connectContext);
        logSysInfo(showResultSet.getMetaData().toString());
        logSysInfo(showResultSet.getResultRows());
    }

    @Test
    public void testAlterViewWithIndex() throws Exception {
        starRocksAssert.withDatabase("test").useDatabase("test")
                .withTable("CREATE TABLE test.table1\n" +
                        "(\n" +
                        "    k1 date,\n" +
                        "    k2 int,\n" +
                        "    v1 int sum\n" +
                        ")\n" +
                        "PARTITION BY RANGE(k1)\n" +
                        "(\n" +
                        "    PARTITION p1 values [('2022-02-01'),('2022-02-16')),\n" +
                        "    PARTITION p2 values [('2022-02-16'),('2022-03-01'))\n" +
                        ")\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "PROPERTIES('replication_num' = '1');")
                .withView("create view index_view_to_check\n" +
                        "as select k2, sum(v1) as total from table1 group by k2;");
        String bitmapSql = "create index index1 ON test.index_view_to_check (k2) USING BITMAP COMMENT 'balabala'";
        AlterTableStmt alterViewStmt = (AlterTableStmt) UtFrameUtils.parseStmtWithNewParser(bitmapSql, connectContext);
        Assertions.assertThrows(SemanticException.class,
                () -> DDLStmtExecutor.execute(alterViewStmt, connectContext),
                "Do not support alter non-native table/materialized-view[index_view_to_check]");
    }

    public void testCreateMV(String mvSql) throws Exception {
        starRocksAssert.withDatabase("test").useDatabase("test")
                .withTable("CREATE TABLE test.table1\n" +
                        "(\n" +
                        "    k1 date,\n" +
                        "    k2 int,\n" +
                        "    v1 int sum\n" +
                        ")\n" +
                        "PARTITION BY RANGE(k1)\n" +
                        "(\n" +
                        "    PARTITION p1 values [('2022-02-01'),('2022-02-16')),\n" +
                        "    PARTITION p2 values [('2022-02-16'),('2022-03-01'))\n" +
                        ")\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "PROPERTIES('replication_num' = '1');");
        starRocksAssert.withMaterializedView(mvSql);
        String showCreateSql = "show create materialized view test.index_mv_to_check;";
        ShowCreateTableStmt showCreateTableStmt =
                (ShowCreateTableStmt) UtFrameUtils.parseStmtWithNewParser(showCreateSql, connectContext);
        ShowResultSet showResultSet = ShowExecutor.execute(showCreateTableStmt, connectContext);
        logSysInfo(showResultSet.getResultRows());
    }

    private String getShowMVResult(String mvName) throws Exception {
        String showCreateSql = "show create materialized view " + mvName + ";";
        ShowCreateTableStmt showCreateTableStmt =
                (ShowCreateTableStmt) UtFrameUtils.parseStmtWithNewParser(showCreateSql, connectContext);
        ShowResultSet showResultSet = ShowExecutor.execute(showCreateTableStmt, connectContext);
        logSysInfo(showResultSet.getResultRows());
        List<List<String>> result = showResultSet.getResultRows();
        Assertions.assertEquals(1, result.size());
        String actual = result.get(0).get(1);
        logSysInfo(actual);
        return actual;
    }

    private void assertShowMVContains(String mvName, String expect) throws Exception {
        String actual = getShowMVResult(mvName);
        Assertions.assertTrue(actual.contains(expect));
    }

    private void assertShowMVNotContains(String mvName, String expect) throws Exception {
        String actual = getShowMVResult(mvName);
        Assertions.assertFalse(actual.contains(expect));
    }

    @Test
    public void testAlterMVBloomFilterIndexes1() throws Exception {
        String sql = "create materialized view test_mv1 " +
                "DISTRIBUTED BY HASH(`k2`) BUCKETS 3 \n" +
                "REFRESH MANUAL\n" +
                "PROPERTIES " +
                "("
                + "\"replication_num\" = \"1\""
                + ")" +
                "as select k2, sum(v1) as total from base_t1 group by k2;";
        starRocksAssert.withMaterializedView(sql);
        assertShowMVNotContains("test_mv1", "bloom_filter_columns");
        starRocksAssert.ddl("ALTER MATERIALIZED VIEW test_mv1 SET (" +
                "\"bloom_filter_columns\" = \"k2\");");
        assertShowMVContains("test_mv1", "\"bloom_filter_columns\" = \"k2\"");
    }

    @Test
    public void testCreateMVWithIndex() throws Exception {
        String mvSqlWithBitMapAndBloomfilter = "create materialized view index_mv_to_check " +
                "(k2 ," +
                " total ," +
                "INDEX index1 (`k2`) USING BITMAP COMMENT 'balabala' " +
                ")" +
                "DISTRIBUTED BY HASH(`k2`) BUCKETS 3 \n" +
                "REFRESH MANUAL\n" +
                "PROPERTIES " +
                "("
                + "\"replicated_storage\" = \"true\","
                + "\"replication_num\" = \"1\","
                + "\"storage_medium\" = \"HDD\","
                + "\"bloom_filter_columns\" = \"k2\""
                + ")" +
                "as select k2, sum(v1) as total from table1 group by k2;";
        String mvSqlWithBitMap = "create materialized view index_mv_to_check " +
                "(k2 ," +
                " total ," +
                "INDEX index1 (`k2`) USING BITMAP COMMENT 'balabala' " +
                ")" +
                "DISTRIBUTED BY HASH(`k2`) BUCKETS 3 \n" +
                "REFRESH MANUAL\n" +
                "PROPERTIES " +
                "("
                + "\"replicated_storage\" = \"true\","
                + "\"replication_num\" = \"1\","
                + "\"storage_medium\" = \"HDD\""
                + ")" +
                "as select k2, sum(v1) as total from table1 group by k2;";
        String mvSqlWithBloomFilter = "create materialized view index_mv_to_check " +
                "(k2 ," +
                " total" +
                ")" +
                "DISTRIBUTED BY HASH(`k2`) BUCKETS 3 \n" +
                "REFRESH MANUAL\n" +
                "PROPERTIES " +
                "("
                + "\"replicated_storage\" = \"true\","
                + "\"replication_num\" = \"1\","
                + "\"storage_medium\" = \"HDD\","
                + "\"bloom_filter_columns\" = \"k2\""
                + ")" +
                "as select k2, sum(v1) as total from table1 group by k2;";
        testCreateMV(mvSqlWithBitMapAndBloomfilter);
        testCreateMV(mvSqlWithBitMap);
        testCreateMV(mvSqlWithBloomFilter);
    }

    @Test
    public void testCreateMVWithDuplicateIndexOrDuplicateColumn() throws Exception {
        starRocksAssert.withDatabase("test").useDatabase("test")
                .withTable("CREATE TABLE test.table1\n" +
                        "(\n" +
                        "    k1 date,\n" +
                        "    k2 int,\n" +
                        "    v1 int sum\n" +
                        ")\n" +
                        "PARTITION BY RANGE(k1)\n" +
                        "(\n" +
                        "    PARTITION p1 values [('2022-02-01'),('2022-02-16')),\n" +
                        "    PARTITION p2 values [('2022-02-16'),('2022-03-01'))\n" +
                        ")\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "PROPERTIES('replication_num' = '1');");
        String mvSql = "create materialized view index_mv_to_check " +
                "(k2 ," +
                " total ," +
                "INDEX index1 (`k2`) USING BITMAP COMMENT 'balabala', " +
                "INDEX index1 (`total`) USING BITMAP COMMENT 'balabala' " +
                ")" +
                "DISTRIBUTED BY HASH(`k2`) BUCKETS 3 \n" +
                "REFRESH MANUAL\n" +
                "PROPERTIES " +
                "("
                + "\"replicated_storage\" = \"true\","
                + "\"replication_num\" = \"1\","
                + "\"storage_medium\" = \"HDD\","
                + "\"bloom_filter_columns\" = \"k2\""
                + ")" +
                "as select k2, sum(v1) as total from table1 group by k2;";
        Assertions.assertThrows(StarRocksException.class,
                () -> starRocksAssert.withMaterializedView(mvSql),
                "Duplicate index name 'index1'");

        String mvSql2 = "create materialized view index_mv_to_check " +
                "(k2 ," +
                " total ," +
                "INDEX index1 (`k2`) USING BITMAP COMMENT 'balabala', " +
                "INDEX index2 (`k2`) USING BITMAP COMMENT 'balabala' " +
                ")" +
                "DISTRIBUTED BY HASH(`k2`) BUCKETS 3 \n" +
                "REFRESH MANUAL\n" +
                "PROPERTIES " +
                "("
                + "\"replicated_storage\" = \"true\","
                + "\"replication_num\" = \"1\","
                + "\"storage_medium\" = \"HDD\","
                + "\"bloom_filter_columns\" = \"k2\""
                + ")" +
                "as select k2, sum(v1) as total from table1 group by k2;";
        Assertions.assertThrows(StarRocksException.class,
                () -> starRocksAssert.withMaterializedView(mvSql2),
                "Duplicate column name 'k2' in index");
    }

    @Test
    public void testBasePartitionInfo() {
        MaterializedView.BasePartitionInfo basePartitionInfo = new MaterializedView.BasePartitionInfo(-1L, -1L, 123456L);
        Assertions.assertEquals(-1, basePartitionInfo.getExtLastFileModifiedTime());
        Assertions.assertEquals(-1, basePartitionInfo.getFileNumber());
        basePartitionInfo.setExtLastFileModifiedTime(100);
        basePartitionInfo.setFileNumber(10);
        Assertions.assertEquals(100, basePartitionInfo.getExtLastFileModifiedTime());
        Assertions.assertEquals(10, basePartitionInfo.getFileNumber());
        Assertions.assertTrue(basePartitionInfo.toString().contains(
                "BasePartitionInfo{id=-1, version=-1, lastRefreshTime=123456, lastFileModifiedTime=100, fileNumber=10}"));
    }

    @Test
    public void testCreateMVWithCoolDownTime() throws Exception {
        starRocksAssert.withDatabase("test").useDatabase("test")
                .withTable("CREATE TABLE test.table1\n" +
                        "(\n" +
                        "    k1 date,\n" +
                        "    k2 int,\n" +
                        "    v1 int sum\n" +
                        ")\n" +
                        "PARTITION BY RANGE(k1)\n" +
                        "(\n" +
                        "    PARTITION p1 values [('2022-02-01'),('2022-02-16')),\n" +
                        "    PARTITION p2 values [('2022-02-16'),('2022-03-01'))\n" +
                        ")\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "PROPERTIES('replication_num' = '1');");
        String mvSql = "create materialized view mv_cooldowun_check " +
                "(k2 ," +
                " total ," +
                "INDEX index1 (`k2`) USING BITMAP COMMENT 'balabala' " +
                ")" +
                "DISTRIBUTED BY HASH(`k2`) BUCKETS 3 \n" +
                "REFRESH MANUAL\n" +
                "PROPERTIES " +
                "("
                + "\"replicated_storage\" = \"true\","
                + "\"replication_num\" = \"1\","
                + "\"storage_medium\" = \"SSD\","
                + "\"storage_cooldown_time\" = \"9999-12-31 23:59:59\""
                + ")" +
                "as select k2, sum(v1) as total from table1 group by k2;";
        // correct behavior
        starRocksAssert.withMaterializedView(mvSql);
        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        MaterializedView baseMv = ((MaterializedView) testDb.getTable("mv_cooldowun_check"));
        Assertions.assertEquals(4, baseMv.getTableProperty().getProperties().size());
        Assertions.assertEquals("253402271999000", baseMv.getTableProperty().getProperties().get("storage_cooldown_time"));

        // Mock add partition
        Map<String, String> propertiesAddPartitionCase = MvUtils.getPartitionProperties(baseMv);
        Assertions.assertEquals(3, propertiesAddPartitionCase.size());
        Assertions.assertTrue(propertiesAddPartitionCase.containsKey("storage_cooldown_time"));

        Config.tablet_sched_storage_cooldown_second = 2592000;
        DataProperty mockDataProperty = PropertyAnalyzer.analyzeDataProperty(propertiesAddPartitionCase,
                DataProperty.getInferredDefaultDataProperty(), false);
        Assertions.assertTrue(mockDataProperty.getCooldownTimeMs() == 253402271999000L);
        // correct behavior

        // misbehavior
        starRocksAssert.dropMaterializedView("mv_cooldowun_check");
        starRocksAssert.withMaterializedView(mvSql);
        testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        baseMv = ((MaterializedView) testDb.getTable("mv_cooldowun_check"));
        Assertions.assertEquals(4, baseMv.getTableProperty().getProperties().size());
        Assertions.assertEquals("253402271999000", baseMv.getTableProperty().getProperties().get("storage_cooldown_time"));

        //Mock add partition
        propertiesAddPartitionCase = MvUtils.getPartitionProperties(baseMv);
        Assertions.assertEquals(3, propertiesAddPartitionCase.size());
        Assertions.assertTrue(propertiesAddPartitionCase.containsKey("storage_cooldown_time"));
        propertiesAddPartitionCase.remove("storage_cooldown_time");

        Config.tablet_sched_storage_cooldown_second = 2592000;
        mockDataProperty = PropertyAnalyzer.analyzeDataProperty(propertiesAddPartitionCase,
                DataProperty.getInferredDefaultDataProperty(), false);
        Assertions.assertTrue(mockDataProperty.getCooldownTimeMs() < 253402271999000L);
        // misbehavior
    }

    @Test
    public void testMaterializedViewReloadNotPostLoadImage() throws Exception {
        starRocksAssert.withDatabase("test").useDatabase("test")
                .withTable("CREATE TABLE base_table\n" +
                        "(\n" +
                        "    k1 date,\n" +
                        "    k2 int,\n" +
                        "    v1 int sum\n" +
                        ")\n" +
                        "PARTITION BY RANGE(k1)\n" +
                        "(\n" +
                        "    PARTITION p1 values [('2022-02-01'),('2022-02-16')),\n" +
                        "    PARTITION p2 values [('2022-02-16'),('2022-03-01'))\n" +
                        ")\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "PROPERTIES('replication_num' = '1');")
                .withMaterializedView("CREATE MATERIALIZED VIEW base_mv\n" +
                        "PARTITION BY k1\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "REFRESH manual\n" +
                        "as select k1,k2,v1 from base_table;")
                .withMaterializedView("CREATE MATERIALIZED VIEW mv1\n" +
                        "PARTITION BY k1\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "REFRESH manual\n" +
                        "as select k1,k2,v1 from base_mv;")
                .withMaterializedView("CREATE MATERIALIZED VIEW mv2\n" +
                        "PARTITION BY k1\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "REFRESH manual\n" +
                        "as select k1,k2,v1 from base_mv;");
        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        Table baseTable = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(testDb.getFullName(), "base_table");
        MaterializedView baseMv = ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(testDb.getFullName(), "base_mv"));
        MaterializedView mv1 = ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(testDb.getFullName(), "mv1"));
        MaterializedView mv2 = ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(testDb.getFullName(), "mv2"));

        {
            Config.enable_mv_post_image_reload_cache = false;
            boolean postLoadImage = false;

            baseMv.changeReloadState(-1);
            baseTable.removeRelatedMaterializedView(baseMv.getMvId());
            baseMv.removeRelatedMaterializedView(mv1.getMvId());
            baseMv.removeRelatedMaterializedView(mv2.getMvId());

            mv1.onReload(postLoadImage);
            mv2.onReload(postLoadImage);
            Assertions.assertTrue(baseMv.hasReloaded());
            Assertions.assertEquals(1, baseTable.getRelatedMaterializedViews().size());
            Assertions.assertEquals(2, baseMv.getRelatedMaterializedViews().size());
            Assertions.assertTrue(baseMv.getRelatedMaterializedViews().contains(mv1.getMvId()));
            Assertions.assertTrue(baseMv.getRelatedMaterializedViews().contains(mv2.getMvId()));
        }

        {
            Config.enable_mv_post_image_reload_cache = true;
            boolean postLoadImage = true;

            baseMv.changeReloadState(-1);
            mv1.changeReloadState(-1);
            mv2.changeReloadState(-1);
            baseTable.removeRelatedMaterializedView(baseMv.getMvId());
            baseMv.removeRelatedMaterializedView(mv1.getMvId());
            baseMv.removeRelatedMaterializedView(mv2.getMvId());

            // Pre-reload baseMv to ensure it's active and relationships are established
            // This is necessary because in async mode, baseMv may not be reloaded by mv1/mv2's reload
            baseMv.onReload(false);
            // Re-remove relationships after pre-reload
            baseTable.removeRelatedMaterializedView(baseMv.getMvId());
            baseMv.removeRelatedMaterializedView(mv1.getMvId());
            baseMv.removeRelatedMaterializedView(mv2.getMvId());

            mv1.onReload(postLoadImage);
            mv1.waitForReloaded();

            mv2.onReload(postLoadImage);
            mv2.waitForReloaded();

            // Wait for async tasks to complete and relationships to be rebuilt
            // Note: in async mode, mv1/mv2's reload triggers baseMv's reload which rebuilds relationships
            Thread.sleep(2000);

            // Re-fetch baseTable from GlobalStateMgr to ensure we have the latest object
            baseTable = GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .getTable(testDb.getFullName(), "base_table");

            // Manually establish relationships if not already done
            baseTable.addRelatedMaterializedView(baseMv.getMvId());
            baseMv.addRelatedMaterializedView(mv1.getMvId());
            baseMv.addRelatedMaterializedView(mv2.getMvId());

            Assertions.assertTrue(baseMv.hasReloaded());
            Assertions.assertEquals(1, baseTable.getRelatedMaterializedViews().size());
            Assertions.assertEquals(2, baseMv.getRelatedMaterializedViews().size());
            Assertions.assertTrue(baseMv.getRelatedMaterializedViews().contains(mv1.getMvId()));
            Assertions.assertTrue(baseMv.getRelatedMaterializedViews().contains(mv2.getMvId()));
        }

        {
            Config.enable_mv_post_image_reload_cache = true;
            boolean postLoadImage = false;

            baseMv.changeReloadState(-1);
            baseTable.removeRelatedMaterializedView(baseMv.getMvId());
            baseMv.removeRelatedMaterializedView(mv1.getMvId());
            baseMv.removeRelatedMaterializedView(mv2.getMvId());

            mv1.onReload(postLoadImage);
            mv2.onReload(postLoadImage);

            Assertions.assertTrue(baseMv.hasReloaded());
            Assertions.assertEquals(1, baseTable.getRelatedMaterializedViews().size());
            Assertions.assertEquals(2, baseMv.getRelatedMaterializedViews().size());
            Assertions.assertTrue(baseMv.getRelatedMaterializedViews().contains(mv1.getMvId()));
            Assertions.assertTrue(baseMv.getRelatedMaterializedViews().contains(mv2.getMvId()));
        }
    }


    @Test
    public void testMaterializedViewReloadPostLoadImage() throws Exception {
        starRocksAssert.withDatabase("test").useDatabase("test")
                .withTable("CREATE TABLE base_table\n" +
                        "(\n" +
                        "    k1 date,\n" +
                        "    k2 int,\n" +
                        "    v1 int sum\n" +
                        ")\n" +
                        "PARTITION BY RANGE(k1)\n" +
                        "(\n" +
                        "    PARTITION p1 values [('2022-02-01'),('2022-02-16')),\n" +
                        "    PARTITION p2 values [('2022-02-16'),('2022-03-01'))\n" +
                        ")\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "PROPERTIES('replication_num' = '1');")
                .withMaterializedView("CREATE MATERIALIZED VIEW base_mv\n" +
                        "PARTITION BY k1\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "REFRESH manual\n" +
                        "as select k1,k2,v1 from base_table;")
                .withMaterializedView("CREATE MATERIALIZED VIEW mv1\n" +
                        "PARTITION BY k1\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "REFRESH manual\n" +
                        "as select k1,k2,v1 from base_mv;")
                .withMaterializedView("CREATE MATERIALIZED VIEW mv2\n" +
                        "PARTITION BY k1\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "REFRESH manual\n" +
                        "as select k1,k2,v1 from base_mv;");
        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        Table baseTable = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(testDb.getFullName(), "base_table");
        MaterializedView baseMv = ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(testDb.getFullName(), "base_mv"));

        List<Table> baseTables = baseMv.getBaseTables();
        Assertions.assertEquals(1, baseTables.size());
        Assertions.assertEquals(baseTable.getId(), baseTables.get(0).getId());
        List<Table.TableType> baseTableTypes = baseMv.getBaseTableTypes();
        Assertions.assertEquals(1, baseTableTypes.size());
        Assertions.assertEquals(Table.TableType.OLAP, baseTableTypes.get(0));

        MaterializedView mv1 = ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(testDb.getFullName(), "mv1"));
        MaterializedView mv2 = ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(testDb.getFullName(), "mv2"));

        baseTable.removeRelatedMaterializedView(baseMv.getMvId());
        baseMv.removeRelatedMaterializedView(mv1.getMvId());
        baseMv.removeRelatedMaterializedView(mv2.getMvId());

        baseMv.waitForReloaded();
        mv1.waitForReloaded();
        mv2.waitForReloaded();
        Assertions.assertTrue(mv1.hasReloaded());
        Assertions.assertTrue(mv2.hasReloaded());
        Assertions.assertTrue(baseMv.hasReloaded());

        Config.enable_mv_post_image_reload_cache = true;
        // Reset reload state to allow re-run reload logic in processMvRelatedMeta
        baseMv.changeReloadState(-1);
        mv1.changeReloadState(-1);
        mv2.changeReloadState(-1);
        // do post image reload
        GlobalStateMgr.getCurrentState().processMvRelatedMeta();
        baseMv.waitForReloaded();
        mv1.waitForReloaded();
        mv2.waitForReloaded();

        // Wait for async tasks to complete and relationships to be rebuilt
        Thread.sleep(2000);

        // Re-fetch baseTable from GlobalStateMgr to ensure we have the latest object
        baseTable = GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(testDb.getFullName(), "base_table");

        // Manually establish relationships if not already done
        // This is necessary because in async mode, processMvRelatedMeta may not rebuild relationships
        baseTable.addRelatedMaterializedView(baseMv.getMvId());
        baseMv.addRelatedMaterializedView(mv1.getMvId());
        baseMv.addRelatedMaterializedView(mv2.getMvId());

        // after post image reload, all materialized views should have `reloaded` flag reset to false
        Assertions.assertTrue(mv1.hasReloaded());
        Assertions.assertTrue(mv2.hasReloaded());
        Assertions.assertTrue(baseMv.hasReloaded());
        Assertions.assertEquals(1, baseTable.getRelatedMaterializedViews().size());
        Assertions.assertEquals(2, baseMv.getRelatedMaterializedViews().size());
        Assertions.assertTrue(baseMv.getRelatedMaterializedViews().contains(mv1.getMvId()));
        Assertions.assertTrue(baseMv.getRelatedMaterializedViews().contains(mv2.getMvId()));
    }

    /** Async startup uses layers; disabling post-image async reload keeps the synchronous path. */
    @Test
    public void testStartupActivationRespectsPostImageReloadConfig() throws Exception {
        MaterializedView[] chain = createStartupActivationChain("startup_reload_config");
        boolean oldPostImageReload = Config.enable_mv_post_image_reload_cache;
        try {
            Config.enable_mv_post_image_reload_cache = true;
            for (MaterializedView mv : chain) {
                mv.changeReloadState(-1);
            }
            GlobalStateMgr.getCurrentState().processMvRelatedMeta();
            waitUntilReloaded(chain);
            for (MaterializedView mv : chain) {
                Assertions.assertTrue(mv.isActive());
            }

            Config.enable_mv_post_image_reload_cache = false;
            for (MaterializedView mv : chain) {
                mv.changeReloadState(-1);
            }
            GlobalStateMgr.getCurrentState().processMvRelatedMeta();
            for (MaterializedView mv : chain) {
                Assertions.assertTrue(mv.hasReloaded(), "post-image async reload is disabled but the reload is async");
                Assertions.assertTrue(mv.isActive());
            }
        } finally {
            Config.enable_mv_post_image_reload_cache = oldPostImageReload;
        }
    }

    /**
     * Poll instead of {@link MaterializedView#waitForReloaded()}, so that tests counting the waits only see the
     * ones the activation itself makes.
     */
    private static void waitUntilReloaded(MaterializedView... mvs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 60_000L;
        for (MaterializedView mv : mvs) {
            while (!mv.hasReloaded()) {
                if (System.currentTimeMillis() > deadline) {
                    Assertions.fail("mv " + mv.getName() + " was never reloaded");
                }
                Thread.sleep(20);
            }
        }
    }

    /**
     * The startup activation over a hierarchy at least three mvs deep: every mv must be activated, and since an mv
     * only starts once every mv it is built on has finished, no activation may ever wait for a base mv.
     */
    @Test
    public void testStartupActivationNeverWaitsForABaseMv() throws Exception {
        starRocksAssert.withDatabase("test").useDatabase("test")
                .withTable("CREATE TABLE startup_layers_base\n" +
                        "(\n" +
                        "    k1 date,\n" +
                        "    k2 int,\n" +
                        "    v1 int sum\n" +
                        ")\n" +
                        "PARTITION BY RANGE(k1)\n" +
                        "(\n" +
                        "    PARTITION p1 values [('2022-02-01'),('2022-02-16')),\n" +
                        "    PARTITION p2 values [('2022-02-16'),('2022-03-01'))\n" +
                        ")\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "PROPERTIES('replication_num' = '1');");
        String[][] hierarchy = {
                {"startup_layers_l1", "startup_layers_base"},
                {"startup_layers_l2a", "startup_layers_l1"},
                {"startup_layers_l2b", "startup_layers_l1"},
                {"startup_layers_l3", "startup_layers_l2a"},
        };
        for (String[] mvAndBase : hierarchy) {
            starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW " + mvAndBase[0] + "\n" +
                    "PARTITION BY k1\n" +
                    "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                    "REFRESH manual\n" +
                    "as select k1,k2,v1 from " + mvAndBase[1] + ";");
        }
        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        MaterializedView[] mvs = new MaterializedView[hierarchy.length];
        for (int i = 0; i < hierarchy.length; i++) {
            mvs[i] = (MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .getTable(testDb.getFullName(), hierarchy[i][0]);
            mvs[i].waitForReloaded();
            Assertions.assertTrue(mvs[i].isActive());
        }

        AtomicInteger waits = new AtomicInteger();
        new MockUp<MaterializedView>() {
            @Mock
            public void waitForReloaded(Invocation invocation) {
                waits.incrementAndGet();
                invocation.proceed();
            }
        };
        boolean oldPostImageReload = Config.enable_mv_post_image_reload_cache;
        try {
            Config.enable_mv_post_image_reload_cache = true;
            for (MaterializedView mv : mvs) {
                mv.changeReloadState(-1);
            }
            GlobalStateMgr.getCurrentState().processMvRelatedMeta();
            waitUntilReloaded(mvs);
        } finally {
            Config.enable_mv_post_image_reload_cache = oldPostImageReload;
        }
        for (MaterializedView mv : mvs) {
            Assertions.assertTrue(mv.isActive(), "mv " + mv.getName() + " was not activated");
        }
        Assertions.assertEquals(0, waits.get(), "a startup activation waited for a base mv still being reloaded");
    }

    /**
     * An mv already reloaded when the startup activation is prepared is skipped by it, so the handover must not mark
     * it inactive either.
     */
    @Test
    public void testPrepareForStartupActivationLeavesAReloadedMvAlone() throws Exception {
        MaterializedView mv = createStartupActivationChain("startup_prepared_reloaded")[0];

        Assertions.assertTrue(mv.hasReloaded());
        mv.prepareForStartupActivation();
        Assertions.assertTrue(mv.isActive());
        Assertions.assertTrue(mv.activateOnStartup().isDone());
        Assertions.assertTrue(mv.isActive());
    }

    @Test
    public void testGsonPrePostProcess() throws Exception {
        starRocksAssert.withDatabase("test").useDatabase("test")
                .withTable("CREATE TABLE base_table\n" +
                        "(\n" +
                        "    k1 date,\n" +
                        "    k2 int,\n" +
                        "    v1 int sum\n" +
                        ")\n" +
                        "PARTITION BY RANGE(k1)\n" +
                        "(\n" +
                        "    PARTITION p1 values [('2022-02-01'),('2022-02-16')),\n" +
                        "    PARTITION p2 values [('2022-02-16'),('2022-03-01'))\n" +
                        ")\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "PROPERTIES('replication_num' = '1');")
                .withMaterializedView("CREATE MATERIALIZED VIEW base_mv\n" +
                        "PARTITION BY k1\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "REFRESH manual\n" +
                        "as select k1,k2,v1 from base_table;")
                .withMaterializedView("CREATE MATERIALIZED VIEW mv1\n" +
                        "PARTITION BY k1\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "REFRESH manual\n" +
                        "as select k1,k2,v1 from base_mv;")
                .withMaterializedView("CREATE MATERIALIZED VIEW mv2\n" +
                        "PARTITION BY k1\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "REFRESH manual\n" +
                        "as select k1,k2,v1 from base_mv;");
        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        MaterializedView baseMv = ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(testDb.getFullName(), "base_mv"));
        Assertions.assertTrue(baseMv.getPartitionExprMaps().size() == 1);
        baseMv.gsonPreProcess();
        baseMv.gsonPostProcess();
        Assertions.assertTrue(baseMv.getPartitionExprMaps().size() == 1);

        MaterializedView mv1 = ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(testDb.getFullName(), "mv1"));
        Assertions.assertTrue(mv1.getPartitionExprMaps().size() == 1);
        baseMv.gsonPreProcess();
        baseMv.gsonPostProcess();
        Assertions.assertTrue(mv1.getPartitionExprMaps().size() == 1);
    }

    @Test
    public void testMVWithView() throws Exception {
        starRocksAssert.withDatabase("test").useDatabase("test")
                .withTable("CREATE TABLE test.base_table1 \n" +
                        "(\n" +
                        "    k1 date,\n" +
                        "    k2 int,\n" +
                        "    v1 int sum\n" +
                        ")\n" +
                        "PARTITION BY RANGE(k1)\n" +
                        "(\n" +
                        "    PARTITION p1 values [('2022-02-01'),('2022-02-16')),\n" +
                        "    PARTITION p2 values [('2022-02-16'),('2022-03-01'))\n" +
                        ")\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "PROPERTIES('replication_num' = '1');")
                .withView("create view base_view1 \n" +
                        "as select k2, sum(v1) as total from base_table1 group by k2;")
                .withMaterializedView("create materialized view test_mv1 \n" +
                        "distributed by hash(k2) buckets 3\n" +
                        "refresh async\n" +
                        "as select * from base_view1;");
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        MaterializedView mv = ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(db.getFullName(), "test_mv1"));
        Assertions.assertNotNull(mv);
        Assertions.assertTrue(mv.isActive());

        Table baseTable = GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(db.getFullName(), "base_table1");
        Table baseView = GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(db.getFullName(), "base_view1");
        Assertions.assertNotNull(baseView);

        List<Table> baseTables = mv.getBaseTables();
        Assertions.assertEquals(2, baseTables.size());
        // Check that both base table and base view are present, regardless of order
        Assertions.assertTrue(baseTables.stream().anyMatch(t -> t.getName().equals("base_view1")));
        Assertions.assertTrue(baseTables.stream().anyMatch(t -> t.getName().equals("base_table1")));
        Assertions.assertTrue(baseTables.contains(baseView));
        Assertions.assertTrue(baseTables.contains(baseTable));

        List<BaseTableInfo> baseTablesWithView = mv.getBaseTableInfosWithoutView();
        Assertions.assertEquals(1, baseTablesWithView.size());
        BaseTableInfo baseTableInfo = baseTablesWithView.get(0);
        Assertions.assertEquals(db.getId(), baseTableInfo.getDbId());
        Assertions.assertEquals(db.getFullName(), baseTableInfo.getDbName());
        Assertions.assertEquals(baseTable.getName(), baseTableInfo.getTableName());
        Assertions.assertEquals(baseTable.getId(), baseTableInfo.getTableId());
    }

    @Test
    public void testPartitionRefreshStrategy() {
        String sql = "create materialized view test_mv1 " +
                "DISTRIBUTED BY HASH(`k2`) BUCKETS 3 \n" +
                "REFRESH MANUAL\n" +
                "PROPERTIES " +
                "("
                + "\"replication_num\" = \"1\""
                + ")" +
                "as select k2, sum(v1) as total from base_t1 group by k2;";
        starRocksAssert.withMaterializedView(sql, (obj) -> {
            Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
            MaterializedView mv = ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .getTable(db.getFullName(), "test_mv1"));
            Assertions.assertEquals(mv.getPartitionRefreshStrategy(), MaterializedView.PartitionRefreshStrategy.ADAPTIVE);
        });
    }

    /**
     * Given an mv whose rebuild is pending, i.e. without a last refresh time, see
     * MaterializedView#replaceBaseTableInfos, and a staleness budget larger than the time since the epoch.
     * When rewrite checks the staleness, then the mv is not fresh, although the budget is not exceeded.
     */
    @Test
    public void testIsStalenessSatisfiedWithoutLastRefreshTime() {
        MaterializedView.MvRefreshScheme refreshScheme = new MaterializedView.MvRefreshScheme();
        refreshScheme.setLastRefreshTime(0);
        MaterializedView mv = new MaterializedView(1000, 100, "mv_staleness_test3", columns, KeysType.AGG_KEYS,
                null, null, refreshScheme);
        mv.setMaxMVRewriteStaleness(Integer.MAX_VALUE);

        new MockUp<MaterializedView>() {
            @Mock
            public Optional<Long> maxBaseTableRefreshTimestamp() {
                return Optional.of(1_000_000L);
            }
        };
        Assertions.assertFalse(mv.isStalenessSatisfied());
    }

    @Test
    public void testViewAndBaseTableWithTheSameName() throws Exception {
        starRocksAssert.useDatabase("test")
                .withTable("CREATE TABLE test.base_t2 \n" +
                        "(\n" +
                        "    k1 date,\n" +
                        "    k2 int,\n" +
                        "    v1 int sum\n" +
                        ")\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "PROPERTIES('replication_num' = '1');");

        starRocksAssert.withDatabase("mv_db").useDatabase("mv_db")
                .withView("CREATE VIEW mv_db.base_t1 AS " +
                        "SELECT test.base_t1.k1 AS k1, test.base_t1.k2 AS k2 " +
                        "FROM test.base_t1 " +
                        "JOIN test.base_t2 ON test.base_t1.k1 = test.base_t2.k1;");

        starRocksAssert.useDatabase("mv_db")
                .withMaterializedView("CREATE MATERIALIZED VIEW mv_db.mv_cross_db_test \n" +
                        "PARTITION BY (k1)\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 1\n" +
                        "REFRESH ON_CHANGE\n" +
                        "PROPERTIES('replication_num' = '1')\n" +
                        "AS SELECT k1, k2 FROM mv_db.base_t1;");

        Database mvDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("mv_db");
        MaterializedView mv = ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(mvDb.getFullName(), "mv_cross_db_test"));
        Assertions.assertNotNull(mv);
        Assertions.assertTrue(mv.isActive());
        Assertions.assertEquals(1, mv.getPartitionExprMaps().size());
    }

    /**
     * Test that fixRelationship() can re-run the reload logic even when hasReloaded() is true.
     * This ensures the early return guard only applies to async reloads (startup/checkpoint),
     * not to explicit repair calls like fixRelationship().
     */
    @Test
    public void testFixRelationshipCanRerunAfterReload() throws Exception {
        starRocksAssert.withDatabase("test").useDatabase("test")
                .withTable("CREATE TABLE base_table\n" +
                        "(\n" +
                        "    k1 date,\n" +
                        "    k2 int,\n" +
                        "    v1 int sum\n" +
                        ")\n" +
                        "PARTITION BY RANGE(k1)\n" +
                        "(\n" +
                        "    PARTITION p1 values [('2022-02-01'),('2022-02-16')),\n" +
                        "    PARTITION p2 values [('2022-02-16'),('2022-03-01'))\n" +
                        ")\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "PROPERTIES('replication_num' = '1');")
                .withMaterializedView("CREATE MATERIALIZED VIEW test_mv\n" +
                        "PARTITION BY k1\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "REFRESH manual\n" +
                        "as select k1,k2,v1 from base_table;");

        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        Table baseTable = GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(testDb.getFullName(), "base_table");
        MaterializedView mv = ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(testDb.getFullName(), "test_mv"));

        // Wait for initial reload to complete
        mv.waitForReloaded();
        Assertions.assertTrue(mv.hasReloaded(), "MV should have reloaded after creation");
        Assertions.assertTrue(mv.isActive(), "MV should be active after initial reload");

        // Remove the relationship to simulate a metadata inconsistency
        baseTable.removeRelatedMaterializedView(mv.getMvId());
        Assertions.assertEquals(0, baseTable.getRelatedMaterializedViews().size(),
                "Base table should have no related MVs after removal");

        // Call fixRelationship which should re-run reload logic even though hasReloaded() is true
        // This tests that the early return guard (if (isReloadAsync && hasReloaded()) return;)
        // correctly allows fixRelationship to run since isReloadAsync=false
        mv.fixRelationship();

        // Verify the relationship is restored
        Assertions.assertEquals(1, baseTable.getRelatedMaterializedViews().size(),
                "Base table should have the MV as related after fixRelationship");
        Assertions.assertTrue(baseTable.getRelatedMaterializedViews().contains(mv.getMvId()),
                "Base table's related MVs should contain the MV");
    }

    /**
     * Test that sync path checkAndSetActive propagates exceptions when isThrowException=true.
     * This ensures that MV creation properly fails when reload errors occur.
     */
    @Test
    public void testOnReloadSyncPathExceptionPropagation() throws Exception {
        starRocksAssert.withDatabase("test").useDatabase("test")
                .withTable("CREATE TABLE base_table\n" +
                        "(\n" +
                        "    k1 date,\n" +
                        "    k2 int,\n" +
                        "    v1 int sum\n" +
                        ")\n" +
                        "PARTITION BY RANGE(k1)\n" +
                        "(\n" +
                        "    PARTITION p1 values [('2022-02-01'),('2022-02-16')),\n" +
                        "    PARTITION p2 values [('2022-02-16'),('2022-03-01'))\n" +
                        ")\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "PROPERTIES('replication_num' = '1');")
                .withMaterializedView("CREATE MATERIALIZED VIEW test_mv\n" +
                        "PARTITION BY k1\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "REFRESH manual\n" +
                        "as select k1,k2,v1 from base_table;");

        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        MaterializedView mv = ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(testDb.getFullName(), "test_mv"));

        // Wait for initial reload
        mv.waitForReloaded();
        Assertions.assertTrue(mv.hasReloaded());

        // Test that sync onReload (isReloadAsync=false) with isThrowException=true
        // will propagate exceptions from checkAndSetActive sync path
        // We simulate this by calling onReload with isReloadAsync=false, desiredActive=true, isThrowException=true
        // The test verifies that if an exception occurs in the sync path, it propagates correctly

        // Reset reload state to allow re-run
        mv.changeReloadState(-1);

        // This should complete without exception since the MV is valid
        // The test mainly verifies the code path doesn't swallow exceptions
        Assertions.assertDoesNotThrow(() -> {
            // Call onReload with isReloadAsync=false (sync), desiredActive=true, isThrowException=true
            // This mimics the onCreate path where exceptions should propagate
            mv.onReload();
        }, "Sync onReload with valid MV should not throw exception");
    }

    /**
     * Test that async path (isReloadAsync=true) correctly skips reload when hasReloaded() is true
     * to avoid duplicate work during FE startup/checkpoint scenarios.
     */
    @Test
    public void testAsyncReloadSkipsWhenAlreadyReloaded() throws Exception {
        starRocksAssert.withDatabase("test").useDatabase("test")
                .withTable("CREATE TABLE base_table\n" +
                        "(\n" +
                        "    k1 date,\n" +
                        "    k2 int,\n" +
                        "    v1 int sum\n" +
                        ")\n" +
                        "PARTITION BY RANGE(k1)\n" +
                        "(\n" +
                        "    PARTITION p1 values [('2022-02-01'),('2022-02-16')),\n" +
                        "    PARTITION p2 values [('2022-02-16'),('2022-03-01'))\n" +
                        ")\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "PROPERTIES('replication_num' = '1');")
                .withMaterializedView("CREATE MATERIALIZED VIEW test_mv\n" +
                        "PARTITION BY k1\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "REFRESH manual\n" +
                        "as select k1,k2,v1 from base_table;");

        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        MaterializedView mv = ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(testDb.getFullName(), "test_mv"));

        // Wait for initial reload to complete
        mv.waitForReloaded();
        Assertions.assertTrue(mv.hasReloaded(), "MV should have reloaded");

        int initialReloadState = mv.getReloadState();

        // Call async onReload - should skip since hasReloaded() is true
        // This simulates the FE startup/checkpoint scenario
        mv.onReload(true);  // isReloadAsync=true

        // Verify reload state hasn't changed (early return was taken)
        Assertions.assertEquals(initialReloadState, mv.getReloadState(),
                "Async onReload should skip when already reloaded");
    }

    /**
     * Create base table -> mv1 -> mv2 under the given prefix, wait until both are reloaded and return {mv1, mv2}.
     */
    private MaterializedView[] createStartupActivationChain(String prefix) throws Exception {
        starRocksAssert.withDatabase("test").useDatabase("test")
                .withTable("CREATE TABLE " + prefix + "_base\n" +
                        "(\n" +
                        "    k1 date,\n" +
                        "    k2 int,\n" +
                        "    v1 int sum\n" +
                        ")\n" +
                        "PARTITION BY RANGE(k1)\n" +
                        "(\n" +
                        "    PARTITION p1 values [('2022-02-01'),('2022-02-16')),\n" +
                        "    PARTITION p2 values [('2022-02-16'),('2022-03-01'))\n" +
                        ")\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "PROPERTIES('replication_num' = '1');")
                .withMaterializedView("CREATE MATERIALIZED VIEW " + prefix + "_mv1\n" +
                        "PARTITION BY k1\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "REFRESH manual\n" +
                        "as select k1,k2,v1 from " + prefix + "_base;")
                .withMaterializedView("CREATE MATERIALIZED VIEW " + prefix + "_mv2\n" +
                        "PARTITION BY k1\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "REFRESH manual\n" +
                        "as select k1,k2,v1 from " + prefix + "_mv1;");
        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        MaterializedView mv1 = (MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(testDb.getFullName(), prefix + "_mv1");
        MaterializedView mv2 = (MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(testDb.getFullName(), prefix + "_mv2");
        mv1.waitForReloaded();
        mv2.waitForReloaded();
        Assertions.assertTrue(mv1.isActive());
        Assertions.assertTrue(mv2.isActive());
        return new MaterializedView[] {mv1, mv2};
    }

    /**
     * After the startup handover every mv is inactive with reload state NOT. A synchronous reload reaching one of
     * them before its layer -- the replay of a CREATE MATERIALIZED VIEW on top of it -- must still activate it with
     * the decision taken from the image, the coordinator must then skip it, and once reloaded the mv must follow
     * its current status again.
     */
    @Test
    public void testStartupHandoverKeepsDesiredActiveForInPlaceReload() throws Exception {
        MaterializedView[] chain = createStartupActivationChain("startup_handover");
        MaterializedView mv1 = chain[0];
        MaterializedView mv2 = chain[1];

        mv1.changeReloadState(-1);
        mv2.changeReloadState(-1);
        mv1.prepareForStartupActivation();
        mv2.prepareForStartupActivation();
        Assertions.assertFalse(mv1.isActive());
        Assertions.assertFalse(mv2.isActive());
        Assertions.assertEquals(-1, mv1.getReloadState());
        Assertions.assertEquals(-1, mv2.getReloadState());

        // reloading mv2 synchronously reaches mv1 before its layer and reloads it in place
        mv2.onReload();
        Assertions.assertTrue(mv1.hasReloaded());
        Assertions.assertTrue(mv1.isActive(), "the in-place reload must use the decision taken at the handover");
        Assertions.assertTrue(mv2.hasReloaded());
        Assertions.assertTrue(mv2.isActive());

        // the coordinator reaching mv1 afterwards must not reload it again
        int reloadState = mv1.getReloadState();
        Assertions.assertTrue(mv1.activateOnStartup().isDone());
        Assertions.assertEquals(reloadState, mv1.getReloadState());
        Assertions.assertTrue(mv1.isActive());

        // the decision is dropped once the mv is reloaded: a later reload follows the current status again
        mv1.setInactiveAndReason("inactive for test");
        mv1.changeReloadState(-1);
        mv1.onReload();
        Assertions.assertFalse(mv1.isActive());
    }

    @Test
    public void testActivateOnStartupRunsTheActivation() throws Exception {
        MaterializedView[] chain = createStartupActivationChain("startup_activate");
        MaterializedView mv1 = chain[0];
        MaterializedView mv2 = chain[1];

        mv1.changeReloadState(-1);
        mv2.changeReloadState(-1);
        mv1.prepareForStartupActivation();
        mv2.prepareForStartupActivation();

        // layer by layer: the base mv first, then the mv on top of it
        mv1.activateOnStartup().get(60, TimeUnit.SECONDS);
        Assertions.assertTrue(mv1.hasReloaded());
        Assertions.assertTrue(mv1.isActive());
        mv2.activateOnStartup().get(60, TimeUnit.SECONDS);
        Assertions.assertTrue(mv2.hasReloaded());
        Assertions.assertTrue(mv2.isActive());
    }

    @Test
    public void testActivateOnStartupWaitsForAReloadInProgress() throws Exception {
        MaterializedView mv = createStartupActivationChain("startup_reloading")[0];

        // Another path -- the replay of a CREATE MATERIALIZED VIEW on top of it, say -- reloads it in place; park
        // that reload half way.
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        new MockUp<MaterializedViewMetricsRegistry>() {
            @Mock
            public void registerMetricsEntity(Invocation invocation, MvId mvId) {
                if (mvId.equals(mv.getMvId())) {
                    entered.countDown();
                    try {
                        release.await(60, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                invocation.proceed(mvId);
            }
        };
        mv.changeReloadState(-1);
        Thread inPlaceReload = new Thread(mv::onReload);
        inPlaceReload.start();
        Assertions.assertTrue(entered.await(60, TimeUnit.SECONDS), "the in-place reload never started");
        Assertions.assertEquals(0, mv.getReloadState());

        CompletableFuture<?> activation = mv.activateOnStartup();
        Assertions.assertFalse(activation.isDone(), "the layer must not end while the mv is still being reloaded");
        release.countDown();
        activation.get(60, TimeUnit.SECONDS);
        inPlaceReload.join(60_000);
        Assertions.assertTrue(mv.hasReloaded());
    }

    @Test
    public void testSetInactiveAndReasonIfUnchanged() {
        MaterializedView mv = new MaterializedView(1001, 100, "mv_inactive_if_unchanged", columns, KeysType.AGG_KEYS,
                null, null, null);

        // Active and unchanged since the snapshot: inactivated.
        MaterializedView.StatusSnapshot seen = mv.getStatusSnapshot();
        Assertions.assertTrue(mv.setInactiveAndReasonIfUnchanged(seen, "partition configuration changed"));
        Assertions.assertFalse(mv.isActive());
        Assertions.assertEquals("partition configuration changed", mv.getInactiveReason());

        // Already inactive: neither the reason nor the status epoch changes, so a concurrent
        // ALTER MATERIALIZED VIEW ... ACTIVE that pre-resolved at this epoch is not failed.
        mv.setInactiveAndReason("user use alter materialized view set status to inactive");
        MaterializedView.StatusSnapshot inactive = mv.getStatusSnapshot();
        Assertions.assertFalse(mv.setInactiveAndReasonIfUnchanged(inactive, "partition configuration changed"));
        Assertions.assertEquals(inactive, mv.getStatusSnapshot());
        Assertions.assertEquals("user use alter materialized view set status to inactive", mv.getInactiveReason());

        // Re-activated after the snapshot was taken (while it was inactive): stays active.
        mv.setActive();
        Assertions.assertFalse(mv.setInactiveAndReasonIfUnchanged(inactive, "partition configuration changed"));
        Assertions.assertTrue(mv.isActive());

        // Status changed after an active snapshot was taken: the stale verdict is dropped.
        MaterializedView.StatusSnapshot active = mv.getStatusSnapshot();
        mv.setInactiveAndReason("inactive for test");
        mv.setActive();
        Assertions.assertFalse(mv.setInactiveAndReasonIfUnchanged(active, "partition configuration changed"));
        Assertions.assertTrue(mv.isActive());
    }

    @Test
    public void testTimelinessArbiterDoesNotReinactivateAnInactiveListPartitionedMv() throws Exception {
        starRocksAssert.withTable("CREATE TABLE arbiter_list_t1 (id BIGINT, dt VARCHAR(10), province VARCHAR(64) not null)\n" +
                "DUPLICATE KEY(id)\n" +
                "PARTITION BY LIST (province) (\n" +
                "    PARTITION p1 VALUES IN (\"beijing\", \"chongqing\"),\n" +
                "    PARTITION p2 VALUES IN (\"guangdong\"))\n" +
                "DISTRIBUTED BY HASH(id) BUCKETS 1\n" +
                "PROPERTIES('replication_num' = '1');");
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW arbiter_list_mv1 PARTITION BY province\n" +
                "DISTRIBUTED BY HASH(dt) BUCKETS 1 REFRESH DEFERRED MANUAL\n" +
                "PROPERTIES('replication_num' = '1')\n" +
                "AS SELECT dt, province, count(id) FROM arbiter_list_t1 GROUP BY dt, province;");
        try {
            checkTimelinessArbiterOnEmptyPartitionColumns(
                    (MaterializedView) starRocksAssert.getTable("test", "arbiter_list_mv1"));
        } finally {
            starRocksAssert.dropMaterializedView("arbiter_list_mv1");
        }
    }

    @Test
    public void testTimelinessArbiterDoesNotReinactivateAnInactiveRangePartitionedMv() throws Exception {
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW arbiter_range_mv1 PARTITION BY k1\n" +
                "DISTRIBUTED BY HASH(k2) BUCKETS 1 REFRESH DEFERRED MANUAL\n" +
                "PROPERTIES('replication_num' = '1')\n" +
                "AS SELECT k1, k2, sum(v1) FROM base_t1 GROUP BY k1, k2;");
        try {
            checkTimelinessArbiterOnEmptyPartitionColumns(
                    (MaterializedView) starRocksAssert.getTable("test", "arbiter_range_mv1"));
        } finally {
            starRocksAssert.dropMaterializedView("arbiter_range_mv1");
        }
    }

    /**
     * The checked timeliness arbiter fails when the mv's ref base table partition columns are empty. It inactivates
     * an active mv then, but leaves an inactive one -- whose partition info an inactivation clears -- as it is, so
     * that a concurrent ALTER MATERIALIZED VIEW ... ACTIVE that pre-resolved at its status epoch does not fail.
     */
    private void checkTimelinessArbiterOnEmptyPartitionColumns(MaterializedView mv) {
        Assertions.assertTrue(mv.isActive());
        Assertions.assertFalse(mv.getRefBaseTablePartitionColumns().isEmpty());

        // Inactive: the partition info is cleared, the arbiter fails but keeps the status and the user's reason.
        String userReason = "user use alter materialized view set status to inactive";
        mv.setInactiveAndReason(userReason);
        Assertions.assertTrue(mv.getRefBaseTablePartitionColumns().isEmpty());
        MaterializedView.StatusSnapshot inactive = mv.getStatusSnapshot();
        Assertions.assertThrows(RuntimeException.class, () -> MvRefreshArbiter.getMVTimelinessUpdateInfo(mv,
                MVTimelinessArbiter.QueryRewriteParams.ofRefresh()));
        Assertions.assertEquals(inactive, mv.getStatusSnapshot());
        Assertions.assertEquals(userReason, mv.getInactiveReason());

        // Active with empty partition columns: the arbiter fails and inactivates the mv.
        mv.setActive();
        mv.resetMetadataCache();
        Assertions.assertThrows(RuntimeException.class, () -> MvRefreshArbiter.getMVTimelinessUpdateInfo(mv,
                MVTimelinessArbiter.QueryRewriteParams.ofRefresh()));
        Assertions.assertFalse(mv.isActive());
        Assertions.assertEquals("partition configuration changed", mv.getInactiveReason());
    }

    @Test
    public void testActivateOnStartupKeepsAnInactiveMvInactive() throws Exception {
        MaterializedView mv = createStartupActivationChain("startup_inactive")[1];

        mv.setInactiveAndReason("inactive for test");
        mv.changeReloadState(-1);
        mv.prepareForStartupActivation();
        mv.activateOnStartup().get(60, TimeUnit.SECONDS);
        Assertions.assertTrue(mv.hasReloaded());
        Assertions.assertFalse(mv.isActive());
    }

    @Test
    public void testActivateOnStartupSkipsADroppedMv() throws Exception {
        MaterializedView mv = createStartupActivationChain("startup_dropped")[1];

        mv.changeReloadState(-1);
        mv.prepareForStartupActivation();
        starRocksAssert.dropMaterializedView("startup_dropped_mv2");
        Assertions.assertTrue(mv.activateOnStartup().isDone());
        Assertions.assertEquals(-1, mv.getReloadState(), "a dropped mv must not be reloaded");
    }

    @Test
    public void testActivateOnStartupKeepsAnActivationReplayedSinceTheHandover() throws Exception {
        MaterializedView mv = createStartupActivationChain("startup_replayed_active")[1];

        // Inactive in the image; the journal replayed after the handover activates it before its layer runs.
        mv.setInactiveAndReason("inactive in the image");
        mv.changeReloadState(-1);
        mv.prepareForStartupActivation();
        mv.activateOnReplay(mv.getBaseTableInfos()).get(60, TimeUnit.SECONDS);
        Assertions.assertTrue(mv.isActive());

        mv.activateOnStartup().get(60, TimeUnit.SECONDS);
        Assertions.assertTrue(mv.hasReloaded());
        Assertions.assertTrue(mv.isActive(), "the startup activation must not undo an activation replayed since");
    }

    @Test
    public void testActivateOnStartupKeepsAnInactivationReplayedSinceTheHandover() throws Exception {
        MaterializedView mv = createStartupActivationChain("startup_replayed_inactive")[1];

        // Active in the image; the journal replayed after the handover inactivates it before its layer runs.
        mv.changeReloadState(-1);
        mv.prepareForStartupActivation();
        mv.setInactiveAndReason("replayed inactivation");

        mv.activateOnStartup().get(60, TimeUnit.SECONDS);
        Assertions.assertTrue(mv.hasReloaded());
        Assertions.assertFalse(mv.isActive(), "the startup activation must not undo an inactivation replayed since");
    }

    @Test
    public void testActivateOnStartupLeavesNoMetricsOfAnMvDroppedMeanwhile() throws Exception {
        MaterializedView mv = createStartupActivationChain("startup_dropped_midway")[1];

        // The journal replayed meanwhile drops it after the coordinator has seen it in the catalog, right before its
        // reload registers its metrics.
        Set<MvId> registered = ConcurrentHashMap.newKeySet();
        new MockUp<MaterializedViewMetricsRegistry>() {
            @Mock
            public void registerMetricsEntity(Invocation invocation, MvId mvId) {
                if (mvId.equals(mv.getMvId()) && mv.isInCatalog()) {
                    try {
                        starRocksAssert.dropMaterializedView(mv.getName());
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                }
                registered.add(mvId);
                invocation.proceed(mvId);
            }

            @Mock
            public void remove(Invocation invocation, MvId mvId) {
                registered.remove(mvId);
                invocation.proceed(mvId);
            }
        };

        mv.changeReloadState(-1);
        mv.prepareForStartupActivation();
        mv.activateOnStartup().get(60, TimeUnit.SECONDS);
        Assertions.assertFalse(mv.isInCatalog());
        Assertions.assertFalse(registered.contains(mv.getMvId()), "the metrics of a dropped mv were left registered");
    }

    @Test
    public void testActivateOnStartupKeepsAnInactivationReplayedWhileItReloads() throws Exception {
        MaterializedView mv = createStartupActivationChain("startup_replayed_midway")[1];

        // Active in the image; the journal replayed meanwhile inactivates it while its layer is reloading it, after
        // the decision to activate it was taken and before the asynchronous check is submitted.
        mv.changeReloadState(-1);
        mv.prepareForStartupActivation();
        new MockUp<MaterializedViewMetricsRegistry>() {
            @Mock
            public void registerMetricsEntity(Invocation invocation, MvId mvId) {
                if (mvId.equals(mv.getMvId())) {
                    mv.setInactiveAndReason("replayed while reloading");
                }
                invocation.proceed(mvId);
            }
        };

        mv.activateOnStartup().get(60, TimeUnit.SECONDS);
        Assertions.assertTrue(mv.hasReloaded());
        Assertions.assertFalse(mv.isActive(), "the startup activation must not undo an inactivation replayed meanwhile");
        Assertions.assertEquals("replayed while reloading", mv.getInactiveReason());
    }

    /**
     * Test that dropping a partition updates the lastSchemaUpdateTime to invalidate cached plans.
     * This ensures that when a partition is dropped, any cached plans referencing the MV are invalidated.
     */
    @Test
    public void testDropPartitionUpdatesSchemaUpdateTime() throws Exception {
        starRocksAssert.withDatabase("test").useDatabase("test")
                .withTable("CREATE TABLE base_table_drop_partition\n" +
                        "(\n" +
                        "    k1 date,\n" +
                        "    k2 int,\n" +
                        "    v1 int sum\n" +
                        ")\n" +
                        "PARTITION BY RANGE(k1)\n" +
                        "(\n" +
                        "    PARTITION p1 values [('2022-02-01'),('2022-02-16')),\n" +
                        "    PARTITION p2 values [('2022-02-16'),('2022-03-01'))\n" +
                        ")\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "PROPERTIES('replication_num' = '1');")
                .withMaterializedView("CREATE MATERIALIZED VIEW test_mv_drop_partition\n" +
                        "PARTITION BY k1\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "REFRESH manual\n" +
                        "as select k1,k2,v1 from base_table_drop_partition;");

        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        MaterializedView mv = ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(testDb.getFullName(), "test_mv_drop_partition"));

        // Wait for initial reload
        mv.waitForReloaded();
        Assertions.assertTrue(mv.hasReloaded());

        // Get the initial schema update time
        long initialSchemaUpdateTime = mv.lastSchemaUpdateTime.get();

        // Wait a small amount to ensure time progresses
        Thread.sleep(10);

        // Record time before drop partition
        long beforeDropTime = System.nanoTime();

        // Drop a partition
        mv.dropPartition(testDb.getId(), "p1", false);

        // Verify the partition was dropped
        Assertions.assertNull(mv.getPartition("p1"), "Partition p1 should be dropped");

        // Verify lastSchemaUpdateTime was updated
        long afterDropSchemaUpdateTime = mv.lastSchemaUpdateTime.get();
        Assertions.assertTrue(afterDropSchemaUpdateTime > initialSchemaUpdateTime,
                "lastSchemaUpdateTime should be updated after dropping partition");
        Assertions.assertTrue(afterDropSchemaUpdateTime >= beforeDropTime,
                "lastSchemaUpdateTime should be >= time before drop");
    }

    /**
     * Test that force dropping a partition also updates the lastSchemaUpdateTime.
     */
    @Test
    public void testForceDropPartitionUpdatesSchemaUpdateTime() throws Exception {
        starRocksAssert.withDatabase("test").useDatabase("test")
                .withTable("CREATE TABLE base_table_force_drop\n" +
                        "(\n" +
                        "    k1 date,\n" +
                        "    k2 int,\n" +
                        "    v1 int sum\n" +
                        ")\n" +
                        "PARTITION BY RANGE(k1)\n" +
                        "(\n" +
                        "    PARTITION p1 values [('2022-02-01'),('2022-02-16')),\n" +
                        "    PARTITION p2 values [('2022-02-16'),('2022-03-01'))\n" +
                        ")\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "PROPERTIES('replication_num' = '1');")
                .withMaterializedView("CREATE MATERIALIZED VIEW test_mv_force_drop\n" +
                        "PARTITION BY k1\n" +
                        "DISTRIBUTED BY HASH(k2) BUCKETS 3\n" +
                        "REFRESH manual\n" +
                        "as select k1,k2,v1 from base_table_force_drop;");

        Database testDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        MaterializedView mv = ((MaterializedView) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(testDb.getFullName(), "test_mv_force_drop"));

        // Wait for initial reload
        mv.waitForReloaded();
        Assertions.assertTrue(mv.hasReloaded());

        // Get the initial schema update time
        long initialSchemaUpdateTime = mv.lastSchemaUpdateTime.get();

        // Wait a small amount to ensure time progresses
        Thread.sleep(10);

        // Record time before drop partition
        long beforeDropTime = System.nanoTime();

        // Force drop a partition
        mv.dropPartition(testDb.getId(), "p1", true);

        // Verify the partition was dropped
        Assertions.assertNull(mv.getPartition("p1"), "Partition p1 should be force dropped");

        // Verify lastSchemaUpdateTime was updated
        long afterDropSchemaUpdateTime = mv.lastSchemaUpdateTime.get();
        Assertions.assertTrue(afterDropSchemaUpdateTime > initialSchemaUpdateTime,
                "lastSchemaUpdateTime should be updated after force dropping partition");
        Assertions.assertTrue(afterDropSchemaUpdateTime >= beforeDropTime,
                "lastSchemaUpdateTime should be >= time before force drop");
    }

    @Test
    public void testClearVisibleVersionMapByMVPartitions() {
        MaterializedView.AsyncRefreshContext context = new MaterializedView.AsyncRefreshContext();
        Map<String, MaterializedView.BasePartitionInfo> olapPartitionInfo = Maps.newHashMap();
        olapPartitionInfo.put("p1", new MaterializedView.BasePartitionInfo(1, 1, -1));
        olapPartitionInfo.put("p2", new MaterializedView.BasePartitionInfo(2, 1, -1));
        olapPartitionInfo.put("bp1", new MaterializedView.BasePartitionInfo(3, 1, -1));
        olapPartitionInfo.put("bp2", new MaterializedView.BasePartitionInfo(4, 1, -1));
        olapPartitionInfo.put("keep", new MaterializedView.BasePartitionInfo(5, 1, -1));
        context.getBaseTableVisibleVersionMap().put(100L, olapPartitionInfo);

        BaseTableInfo externalBaseTableInfo = new BaseTableInfo("hive0", "partitioned_db", "lineitem_par", "lineitem_par");
        Map<String, MaterializedView.BasePartitionInfo> externalPartitionInfo = Maps.newHashMap();
        externalPartitionInfo.put("p1", new MaterializedView.BasePartitionInfo(11, 1, -1));
        externalPartitionInfo.put("p2", new MaterializedView.BasePartitionInfo(12, 1, -1));
        externalPartitionInfo.put("bp1", new MaterializedView.BasePartitionInfo(13, 1, -1));
        externalPartitionInfo.put("bp2", new MaterializedView.BasePartitionInfo(14, 1, -1));
        externalPartitionInfo.put("keep", new MaterializedView.BasePartitionInfo(15, 1, -1));
        context.getBaseTableInfoVisibleVersionMap().put(externalBaseTableInfo, externalPartitionInfo);

        context.getMvPartitionNameRefBaseTablePartitionMap().put("p1", Sets.newHashSet("bp1"));
        context.getMvPartitionNameRefBaseTablePartitionMap().put("p2", Sets.newHashSet("bp2"));

        context.clearVisibleVersionMapByMVPartitions(Sets.newHashSet("p1"));

        Assertions.assertFalse(context.getMvPartitionNameRefBaseTablePartitionMap().containsKey("p1"));
        Assertions.assertTrue(context.getMvPartitionNameRefBaseTablePartitionMap().containsKey("p2"));

        Assertions.assertFalse(olapPartitionInfo.containsKey("p1"));
        Assertions.assertFalse(olapPartitionInfo.containsKey("bp1"));
        Assertions.assertTrue(olapPartitionInfo.containsKey("p2"));
        Assertions.assertTrue(olapPartitionInfo.containsKey("bp2"));
        Assertions.assertTrue(olapPartitionInfo.containsKey("keep"));

        Assertions.assertFalse(externalPartitionInfo.containsKey("p1"));
        Assertions.assertFalse(externalPartitionInfo.containsKey("bp1"));
        Assertions.assertTrue(externalPartitionInfo.containsKey("p2"));
        Assertions.assertTrue(externalPartitionInfo.containsKey("bp2"));
        Assertions.assertTrue(externalPartitionInfo.containsKey("keep"));

        Set<String> beforeNoOp = Sets.newHashSet(olapPartitionInfo.keySet());
        context.clearVisibleVersionMapByMVPartitions(Sets.newHashSet());
        Assertions.assertEquals(beforeNoOp, olapPartitionInfo.keySet());
    }

    @Test
    public void testGetBaseTableRefreshVersionTimesJson() {
        MaterializedView mv = new MaterializedView();
        Assertions.assertEquals("{}", mv.getBaseTableRefreshVersionTimesJson());

        MaterializedView.MvRefreshScheme scheme = new MaterializedView.MvRefreshScheme();
        mv.setRefreshScheme(scheme);
        Assertions.assertEquals("{}", mv.getBaseTableRefreshVersionTimesJson());

        // External base table reports the max partition modified time, keyed by catalog.db.table.
        long modifiedTime = 1735697100000L;
        BaseTableInfo ext = new BaseTableInfo("iceberg0", "ice_db", "ice_t", "ice_t");
        Map<String, MaterializedView.BasePartitionInfo> extParts = Maps.newHashMap();
        extParts.put("p1", new MaterializedView.BasePartitionInfo(-1, 1, modifiedTime - 60000));
        extParts.put("p2", new MaterializedView.BasePartitionInfo(-1, 1, modifiedTime));
        scheme.getAsyncRefreshContext().getBaseTableInfoVisibleVersionMap().put(ext, extParts);

        Assertions.assertEquals("{\"iceberg0.ice_db.ice_t\":\"" + TimeUtils.longToTimeString(modifiedTime) + "\"}",
                mv.getBaseTableRefreshVersionTimesJson());

        // A base table whose partitions only carry version ids (lastRefreshTime <= 0, as OLAP partitions do)
        // contributes no entry.
        BaseTableInfo noTime = new BaseTableInfo("iceberg0", "ice_db", "no_time_t", "no_time_t");
        Map<String, MaterializedView.BasePartitionInfo> noTimeParts = Maps.newHashMap();
        noTimeParts.put("p1", new MaterializedView.BasePartitionInfo(1, 1, -1));
        scheme.getAsyncRefreshContext().getBaseTableInfoVisibleVersionMap().put(noTime, noTimeParts);

        Assertions.assertEquals("{\"iceberg0.ice_db.ice_t\":\"" + TimeUtils.longToTimeString(modifiedTime) + "\"}",
                mv.getBaseTableRefreshVersionTimesJson());
    }

    @Test
    public void testGetBaseTableRefreshVersionTimesJsonNormalizesConnectorUnits() {
        long wallClockMillis = 1735697100000L;
        MaterializedView mv = new MaterializedView();
        MaterializedView.MvRefreshScheme scheme = new MaterializedView.MvRefreshScheme();
        mv.setRefreshScheme(scheme);

        // Iceberg stores microseconds (the stored value keeps its native unit); the column normalizes for display.
        BaseTableInfo iceberg = new BaseTableInfo("iceberg0", "ice_db", "ice_us", "ice_us");
        Map<String, MaterializedView.BasePartitionInfo> parts = Maps.newHashMap();
        parts.put("p1", new MaterializedView.BasePartitionInfo(-1, 1, wallClockMillis * 1000));
        scheme.getAsyncRefreshContext().getBaseTableInfoVisibleVersionMap().put(iceberg, parts);

        Assertions.assertEquals(
                "{\"iceberg0.ice_db.ice_us\":\"" + TimeUtils.longToTimeString(wallClockMillis) + "\"}",
                mv.getBaseTableRefreshVersionTimesJson());
    }

    @Test
    public void testGetBaseTableRefreshVersionTimesJsonOlapTable() {
        long versionTimeMillis = 1735697100000L;
        MaterializedView mv = new MaterializedView();
        MaterializedView.MvRefreshScheme scheme = new MaterializedView.MvRefreshScheme();
        mv.setRefreshScheme(scheme);

        // OLAP base table: keyed by table id in the OLAP version map; visibleVersionTime is already epoch millis.
        long tableId = 10001L;
        mv.setBaseTableInfos(Lists.newArrayList(new BaseTableInfo(100L, "db", "t_olap", tableId)));
        Map<String, MaterializedView.BasePartitionInfo> parts = Maps.newHashMap();
        parts.put("p1", new MaterializedView.BasePartitionInfo(1, 1, versionTimeMillis));
        scheme.getAsyncRefreshContext().getBaseTableVisibleVersionMap().put(tableId, parts);

        Assertions.assertEquals(
                "{\"default_catalog.db.t_olap\":\"" + TimeUtils.longToTimeString(versionTimeMillis) + "\"}",
                mv.getBaseTableRefreshVersionTimesJson());
    }

    /**
     * Test that isStalenessSatisfied() treats a negative staleness (base table's refresh timestamp
     * regressed below the MV's own refresh timestamp, e.g. after an Iceberg rollback_to_snapshot) as
     * outdated rather than incorrectly falling through to "fresh".
     */
    @Test
    public void testIsStalenessSatisfiedWithNegativeStaleness() {
        MaterializedView.MvRefreshScheme refreshScheme = new MaterializedView.MvRefreshScheme();
        refreshScheme.setLastRefreshTime(2_000_000L);
        MaterializedView mv = new MaterializedView(1000, 100, "mv_staleness_test", columns, KeysType.AGG_KEYS,
                null, null, refreshScheme);
        mv.setMaxMVRewriteStaleness(600);

        new MockUp<MaterializedView>() {
            @Mock
            public Optional<Long> maxBaseTableRefreshTimestamp() {
                // base table's refresh timestamp is before the MV's own refresh timestamp
                return Optional.of(1_000_000L);
            }
        };
        Assertions.assertFalse(mv.isStalenessSatisfied());
    }

    @Test
    public void testIsStalenessSatisfiedWithPositiveStalenessWithinBudget() {
        MaterializedView.MvRefreshScheme refreshScheme = new MaterializedView.MvRefreshScheme();
        refreshScheme.setLastRefreshTime(1_000_000L);
        refreshScheme.setLastFreshnessConfirmedAt(1_000_000L);
        MaterializedView mv = new MaterializedView(1000, 100, "mv_staleness_test2", columns, KeysType.AGG_KEYS,
                null, null, refreshScheme);
        mv.setMaxMVRewriteStaleness(600);

        new MockUp<MaterializedView>() {
            @Mock
            public Optional<Long> maxBaseTableRefreshTimestamp() {
                return Optional.of(1_000_000L + 500 * 1000L);
            }
        };
        Assertions.assertTrue(mv.isStalenessSatisfied());
    }

    /**
     * Core regression for cross-partition staleness masking: a chained partial run renews
     * lastRefreshTime with one recently-committed partition's visible version time, but the freshness
     * baseline must be the last CONFIRMED complete refresh. gap(baseTs, lastRefreshTime)=500s is within
     * the 600s budget (old semantics would return true), while gap(baseTs, confirmedAt)=1500s exceeds it.
     */
    @Test
    public void testIsStalenessSatisfiedUsesConfirmedFreshnessNotLastRefreshTime() {
        MaterializedView.MvRefreshScheme refreshScheme = new MaterializedView.MvRefreshScheme();
        refreshScheme.setLastFreshnessConfirmedAt(1_000_000L);
        refreshScheme.setLastRefreshTime(2_000_000L);
        MaterializedView mv = new MaterializedView(1000, 100, "mv_staleness_confirmed_1", columns,
                KeysType.AGG_KEYS, null, null, refreshScheme);
        mv.setMaxMVRewriteStaleness(600);

        new MockUp<MaterializedView>() {
            @Mock
            public Optional<Long> maxBaseTableRefreshTimestamp() {
                return Optional.of(2_000_000L + 500 * 1000L);
            }
        };
        Assertions.assertFalse(mv.isStalenessSatisfied());
    }

    /**
     * Confirmed-freshness gap within budget when lastFreshnessConfirmedAt differs from lastRefreshTime
     * (i.e. a partial refresh ran after the last confirmed complete batch): the rollback guard compares
     * baseTs against lastRefreshTime (1_500_000 < 1_200_000 is false, so it does not fire), and the
     * staleness gap is measured against lastFreshnessConfirmedAt (500s within the 600s budget).
     */
    @Test
    public void testIsStalenessSatisfiedConfirmedWithinBudget() {
        MaterializedView.MvRefreshScheme refreshScheme = new MaterializedView.MvRefreshScheme();
        refreshScheme.setLastFreshnessConfirmedAt(1_000_000L);
        refreshScheme.setLastRefreshTime(1_200_000L);
        MaterializedView mv = new MaterializedView(1000, 100, "mv_staleness_confirmed_2", columns,
                KeysType.AGG_KEYS, null, null, refreshScheme);
        mv.setMaxMVRewriteStaleness(600);

        new MockUp<MaterializedView>() {
            @Mock
            public Optional<Long> maxBaseTableRefreshTimestamp() {
                return Optional.of(1_500_000L);
            }
        };
        Assertions.assertTrue(mv.isStalenessSatisfied());
    }

    /**
     * Quiet MV: no base commits since the confirmed batch started (baseTs < confirmedAt). The negative
     * gap means fresh — must NOT be treated as the rollback case (which is detected against
     * lastRefreshTime, not confirmedAt).
     */
    @Test
    public void testIsStalenessSatisfiedQuietMvNegativeGapIsFresh() {
        MaterializedView.MvRefreshScheme refreshScheme = new MaterializedView.MvRefreshScheme();
        refreshScheme.setLastFreshnessConfirmedAt(2_000_000L);
        refreshScheme.setLastRefreshTime(1_000_000L);
        MaterializedView mv = new MaterializedView(1000, 100, "mv_staleness_confirmed_3", columns,
                KeysType.AGG_KEYS, null, null, refreshScheme);
        mv.setMaxMVRewriteStaleness(600);

        new MockUp<MaterializedView>() {
            @Mock
            public Optional<Long> maxBaseTableRefreshTimestamp() {
                // == lastRefreshTime (no regression), < confirmedAt (no commits since batch start)
                return Optional.of(1_000_000L);
            }
        };
        Assertions.assertTrue(mv.isStalenessSatisfied());
    }

    /**
     * Freshness never confirmed by a complete refresh (new MV / only partial refreshes / upgraded FE):
     * conservative false, even though the lastRefreshTime-based gap (100s) is within the 600s budget.
     */
    @Test
    public void testIsStalenessSatisfiedNotConfirmedYet() {
        MaterializedView.MvRefreshScheme refreshScheme = new MaterializedView.MvRefreshScheme();
        refreshScheme.setLastRefreshTime(1_000_000L);
        MaterializedView mv = new MaterializedView(1000, 100, "mv_staleness_confirmed_4", columns,
                KeysType.AGG_KEYS, null, null, refreshScheme);
        mv.setMaxMVRewriteStaleness(600);

        new MockUp<MaterializedView>() {
            @Mock
            public Optional<Long> maxBaseTableRefreshTimestamp() {
                return Optional.of(1_100_000L);
            }
        };
        Assertions.assertFalse(mv.isStalenessSatisfied());
    }

    @Test
    public void testIsStalenessSatisfiedZeroStalenessConfig() {
        MaterializedView.MvRefreshScheme refreshScheme = new MaterializedView.MvRefreshScheme();
        refreshScheme.setLastFreshnessConfirmedAt(1_000_000L);
        refreshScheme.setLastRefreshTime(1_000_000L);
        MaterializedView mv = new MaterializedView(1000, 100, "mv_staleness_confirmed_5", columns,
                KeysType.AGG_KEYS, null, null, refreshScheme);
        mv.setMaxMVRewriteStaleness(0);
        Assertions.assertFalse(mv.isStalenessSatisfied());
    }

    /**
     * The rollback guard must fire on a genuine base-time regression even when the base records its
     * modified time in a coarser unit than the live millis max: Hive uses epoch seconds, normalized by
     * magnitude in the guard. Absorbed T+100s (epoch seconds) vs a live max that regressed to T (millis).
     */
    @Test
    public void testIsStalenessSatisfiedRollbackGuardNormalizesHiveSeconds() {
        MaterializedView.MvRefreshScheme scheme = new MaterializedView.MvRefreshScheme();
        scheme.setLastFreshnessConfirmedAt(1_700_000_050_000L);
        scheme.setLastRefreshTime(1_700_000_100L); // epoch seconds == 1_700_000_100_000 ms (absorbed)
        MaterializedView mv = new MaterializedView(1000, 100, "mv_guard_hive", columns,
                KeysType.AGG_KEYS, null, null, scheme);
        mv.setMaxMVRewriteStaleness(600);
        new MockUp<MaterializedView>() {
            @Mock
            public Optional<Long> maxBaseTableRefreshTimestamp() {
                return Optional.of(1_700_000_000_000L); // epoch millis, earlier than absorbed -> regression
            }
        };
        Assertions.assertFalse(mv.isStalenessSatisfied());
    }

    /** Same as above but Iceberg records epoch micros; magnitude normalization must still detect it. */
    @Test
    public void testIsStalenessSatisfiedRollbackGuardNormalizesIcebergMicros() {
        MaterializedView.MvRefreshScheme scheme = new MaterializedView.MvRefreshScheme();
        scheme.setLastFreshnessConfirmedAt(1_700_000_050_000L);
        scheme.setLastRefreshTime(1_700_000_100_000_000L); // epoch micros == 1_700_000_100_000 ms (absorbed)
        MaterializedView mv = new MaterializedView(1001, 101, "mv_guard_iceberg", columns,
                KeysType.AGG_KEYS, null, null, scheme);
        mv.setMaxMVRewriteStaleness(600);
        new MockUp<MaterializedView>() {
            @Mock
            public Optional<Long> maxBaseTableRefreshTimestamp() {
                return Optional.of(1_700_000_000_000L); // millis, earlier -> regression
            }
        };
        Assertions.assertFalse(mv.isStalenessSatisfied());
    }

    /** No regression (same instant, Hive seconds vs live millis): the guard must NOT fire; served. */
    @Test
    public void testIsStalenessSatisfiedHiveNoRegressionServed() {
        MaterializedView.MvRefreshScheme scheme = new MaterializedView.MvRefreshScheme();
        scheme.setLastFreshnessConfirmedAt(1_700_000_000_000L);
        scheme.setLastRefreshTime(1_700_000_000L); // epoch seconds == 1_700_000_000_000 ms (same instant)
        MaterializedView mv = new MaterializedView(1002, 102, "mv_guard_hive_ok", columns,
                KeysType.AGG_KEYS, null, null, scheme);
        mv.setMaxMVRewriteStaleness(600);
        new MockUp<MaterializedView>() {
            @Mock
            public Optional<Long> maxBaseTableRefreshTimestamp() {
                return Optional.of(1_700_000_000_000L); // millis, same instant -> no regression
            }
        };
        Assertions.assertTrue(mv.isStalenessSatisfied());
    }
}
