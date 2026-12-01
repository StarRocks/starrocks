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
package com.starrocks.sql.common;

import com.google.common.collect.Lists;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.ColumnId;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.MaterializedIndexMeta;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.system.SystemId;
import com.starrocks.catalog.system.SystemTable;
import com.starrocks.common.Config;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.LocalMetastore;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.thrift.TSchemaTableType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.StringType;
import com.starrocks.type.StructField;
import com.starrocks.type.StructType;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class MetaUtilTest {

    private static ConnectContext connectContext;
    private static StarRocksAssert starRocksAssert;

    @BeforeAll
    public static void beforeClass() throws Exception {
        Config.alter_scheduler_interval_millisecond = 1;
        UtFrameUtils.createMinStarRocksCluster();

        // create connect context
        connectContext = UtFrameUtils.createDefaultCtx();
        starRocksAssert = new StarRocksAssert(connectContext);
        String dbName = "test";
        starRocksAssert.withDatabase(dbName).useDatabase(dbName);

        connectContext.getSessionVariable().setMaxTransformReorderJoins(8);
        connectContext.getSessionVariable().setOptimizerExecuteTimeout(30000);
        connectContext.getSessionVariable().setEnableReplicationJoin(false);

        starRocksAssert.withTable("CREATE TABLE `t0` (\n" +
                "  `v1` bigint NULL COMMENT \"\",\n" +
                "  `v2` bigint NULL COMMENT \"\",\n" +
                "  `v3` bigint NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`v1`, `v2`, v3)\n" +
                "DISTRIBUTED BY HASH(`v1`) BUCKETS 3\n" +
                "PROPERTIES (\n" +
                "\"replication_num\" = \"1\",\n" +
                "\"in_memory\" = \"false\"\n" +
                ");");
    }

    @Test
    public void testIsPartitionExist() {
        Database database = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(database.getFullName(), "t0");
        List<Partition> partitionList = new ArrayList<>(table.getPartitions());
        Assertions.assertFalse(MetaUtils.isPartitionExist(GlobalStateMgr.getCurrentState(),
                -1, -1, -1));
        Assertions.assertFalse(MetaUtils.isPartitionExist(GlobalStateMgr.getCurrentState(),
                database.getId(), -1, -1));
        Assertions.assertFalse(MetaUtils.isPartitionExist(GlobalStateMgr.getCurrentState(),
                database.getId(), table.getId(), -1));
        Assertions.assertTrue(MetaUtils.isPartitionExist(GlobalStateMgr.getCurrentState(),
                database.getId(), table.getId(), partitionList.get(0).getId()));
    }

    @Test
    public void testIsPhysicalPartitionExist() {
        Database database = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(database.getFullName(), "t0");
        List<PhysicalPartition> partitionList = new ArrayList<>(table.getPhysicalPartitions());
        Assertions.assertFalse(MetaUtils.isPhysicalPartitionExist(GlobalStateMgr.getCurrentState(),
                -1, -1, -1));
        Assertions.assertFalse(MetaUtils.isPhysicalPartitionExist(GlobalStateMgr.getCurrentState(),
                database.getId(), -1, -1));
        Assertions.assertFalse(MetaUtils.isPhysicalPartitionExist(GlobalStateMgr.getCurrentState(),
                database.getId(), table.getId(), -1));
        Assertions.assertTrue(MetaUtils.isPhysicalPartitionExist(GlobalStateMgr.getCurrentState(),
                database.getId(), table.getId(), partitionList.get(0).getId()));
    }

    @Test
    public void testGetColumnsByColumnIds() {
        Column columnA = new Column("a", IntegerType.INT);
        Column columnB = new Column("b", StringType.STRING);
        Column columnC = new Column("c", new StructType(Lists.newArrayList(new StructField("f1", IntegerType.INT))));
        Map<ColumnId, Column> schema = MetaUtils.buildIdToColumn(Lists.newArrayList(columnA, columnB, columnC));

        Assertions.assertEquals(columnA,
                MetaUtils.getColumnsByColumnIds(schema, Lists.newArrayList(ColumnId.create("a"))).get(0));
        Assertions.assertEquals(columnB,
                MetaUtils.getColumnsByColumnIds(schema, Lists.newArrayList(ColumnId.create("b"))).get(0));
        Assertions.assertEquals(columnC,
                MetaUtils.getColumnsByColumnIds(schema, Lists.newArrayList(ColumnId.create("c"))).get(0));
    }

    @Test
    public void testGetColumnNamesByColumnIds() {
        Column columnA = new Column("a", IntegerType.INT);
        Column columnB = new Column("b", StringType.STRING);
        Column columnC = new Column("c", new StructType(Lists.newArrayList(new StructField("f1", IntegerType.INT))));
        Map<ColumnId, Column> schema = MetaUtils.buildIdToColumn(Lists.newArrayList(columnA, columnB, columnC));

        Assertions.assertEquals("a",
                MetaUtils.getColumnNamesByColumnIds(schema, Lists.newArrayList(ColumnId.create("a"))).get(0));
        Assertions.assertEquals("b",
                MetaUtils.getColumnNamesByColumnIds(schema, Lists.newArrayList(ColumnId.create("b"))).get(0));
        Assertions.assertEquals("c",
                MetaUtils.getColumnNamesByColumnIds(schema, Lists.newArrayList(ColumnId.create("c"))).get(0));
    }

    @Test
    public void testGetColumnIdsByColumnNames() {
        Column columnA = new Column("a", IntegerType.INT);
        Column columnB = new Column("b", StringType.STRING);
        Column columnC = new Column("c", new StructType(Lists.newArrayList(new StructField("f1", IntegerType.INT))));

        OlapTable olapTable = new OlapTable(1111L, "t1", Lists.newArrayList(columnA, columnB, columnC),
                KeysType.AGG_KEYS, null, null);

        Assertions.assertEquals(ColumnId.create("a"),
                MetaUtils.getColumnIdsByColumnNames(olapTable, Lists.newArrayList("a")).get(0));
        Assertions.assertEquals(ColumnId.create("b"),
                MetaUtils.getColumnIdsByColumnNames(olapTable, Lists.newArrayList("b")).get(0));
        Assertions.assertEquals(ColumnId.create("c"),
                MetaUtils.getColumnIdsByColumnNames(olapTable, Lists.newArrayList("c")).get(0));
    }

    @Test
    public void testGetRangeDistributionColumnsPerIndex() {
        // Mirror the ColocateChecker E1 fix: each visible MaterializedIndex must resolve to its
        // OWN sort key, not the base index's. A rollup/MV with a shorter sort-key arity would
        // otherwise feed RangeColocateScanDispatch boundaries the rollup's tablets can never
        // align against, livelocking the colocate alignment iteration.
        Column keyOne = new Column("k1", IntegerType.INT, true);
        Column keyTwo = new Column("k2", IntegerType.INT, true);
        Column valueOne = new Column("v1", IntegerType.INT, false);
        long baseIndexId = 1000L;
        long rollupIndexId = 1001L;

        List<Column> baseSchema = Lists.newArrayList(keyOne, keyTwo, valueOne);
        MaterializedIndexMeta baseMeta = mock(MaterializedIndexMeta.class);
        when(baseMeta.getSchema()).thenReturn(baseSchema);
        when(baseMeta.getSortKeyIdxes()).thenReturn(Lists.newArrayList(0, 1));

        // Rollup has its own schema where k1 is the only sort-key column (and its own index 0).
        List<Column> rollupSchema = Lists.newArrayList(keyOne, valueOne);
        MaterializedIndexMeta rollupMeta = mock(MaterializedIndexMeta.class);
        when(rollupMeta.getSchema()).thenReturn(rollupSchema);
        when(rollupMeta.getSortKeyIdxes()).thenReturn(Lists.newArrayList(0));

        OlapTable olapTable = mock(OlapTable.class);
        when(olapTable.getBaseIndexMetaId()).thenReturn(baseIndexId);
        when(olapTable.getIndexMetaByMetaId(baseIndexId)).thenReturn(baseMeta);
        when(olapTable.getIndexMetaByMetaId(rollupIndexId)).thenReturn(rollupMeta);
        when(olapTable.getBaseSchema()).thenReturn(baseSchema);

        // Per-index resolution returns each index's own sort-key columns.
        List<Column> baseSortKey = MetaUtils.getRangeDistributionColumns(olapTable, baseIndexId);
        Assertions.assertEquals(2, baseSortKey.size());
        Assertions.assertEquals("k1", baseSortKey.get(0).getName());
        Assertions.assertEquals("k2", baseSortKey.get(1).getName());

        List<Column> rollupSortKey = MetaUtils.getRangeDistributionColumns(olapTable, rollupIndexId);
        Assertions.assertEquals(1, rollupSortKey.size());
        Assertions.assertEquals("k1", rollupSortKey.get(0).getName());

        // Default overload (no index id) delegates to the base index.
        List<Column> defaultSortKey = MetaUtils.getRangeDistributionColumns(olapTable);
        Assertions.assertEquals(baseSortKey, defaultSortKey);
    }

    @Test
    public void testGetRangeDistributionColumnsRejectsUnknownIndexMetaId() {
        // The per-index overload must throw rather than silently fall back to the base index
        // when a caller passes a stale id from a dropped rollup. ColocateChecker catches and
        // logs around the call site so the checker degrades gracefully, but the contract here
        // is "no such index meta → fail loudly".
        OlapTable olapTable = mock(OlapTable.class);
        when(olapTable.getName()).thenReturn("t1");
        when(olapTable.getIndexMetaByMetaId(9999L)).thenReturn(null);

        IllegalArgumentException thrown = Assertions.assertThrows(IllegalArgumentException.class,
                () -> MetaUtils.getRangeDistributionColumns(olapTable, 9999L));
        Assertions.assertTrue(thrown.getMessage().contains("9999"));
        Assertions.assertTrue(thrown.getMessage().contains("t1"));
    }

    @Test
    public void testPrimaryKeyRangeColumnsAreIndependentFromSortKey() {
        Column pk = new Column("pk", IntegerType.INT, true);
        pk.setIsKey(true);
        Column orderBy = new Column("ts", IntegerType.INT, false);
        MaterializedIndexMeta meta = mock(MaterializedIndexMeta.class);
        when(meta.getSchema()).thenReturn(Lists.newArrayList(pk, orderBy));
        when(meta.getKeysType()).thenReturn(KeysType.PRIMARY_KEYS);
        when(meta.getSortKeyIdxes()).thenReturn(Lists.newArrayList(1));

        OlapTable table = mock(OlapTable.class);
        when(table.getIndexMetaByMetaId(1000L)).thenReturn(meta);
        when(table.isRangeDistribution()).thenReturn(true);

        Assertions.assertTrue(MetaUtils.hasSeparateSortKey(table, 1000L));
        Assertions.assertEquals(List.of(pk), MetaUtils.getRangeDistributionColumns(table, 1000L));
        Assertions.assertEquals(List.of(orderBy), MetaUtils.getPhysicalSortKeyColumns(table, 1000L));
    }

    /**
     * The same index meta on a HASH-distributed table. That shape -- a primary-key table with an ORDER BY
     * of its own -- has been supported all along and routes by its distribution columns, so the sort key
     * is still the answer for it. The range test lives inside the predicate precisely so that a caller
     * cannot reach the primary-key answer here by forgetting to ask.
     */
    @Test
    public void testHashDistributedPrimaryKeyKeepsItsSortKey() {
        Column pk = new Column("pk", IntegerType.INT, true);
        pk.setIsKey(true);
        Column orderBy = new Column("ts", IntegerType.INT, false);
        MaterializedIndexMeta meta = mock(MaterializedIndexMeta.class);
        when(meta.getSchema()).thenReturn(Lists.newArrayList(pk, orderBy));
        when(meta.getKeysType()).thenReturn(KeysType.PRIMARY_KEYS);
        when(meta.getSortKeyIdxes()).thenReturn(Lists.newArrayList(1));

        OlapTable table = mock(OlapTable.class);
        when(table.getIndexMetaByMetaId(1000L)).thenReturn(meta);
        when(table.isRangeDistribution()).thenReturn(false);

        Assertions.assertFalse(MetaUtils.hasSeparateSortKey(table, 1000L),
                "a hash-distributed primary-key table must not be treated as the range ORDER BY != PK shape");
        Assertions.assertEquals(List.of(orderBy), MetaUtils.getRangeDistributionColumns(table, 1000L),
                "its routing columns must stay the sort key, not the primary key");
        Assertions.assertEquals(List.of(orderBy), MetaUtils.getPhysicalSortKeyColumns(table, 1000L));
    }

    private static SystemTable systemTableWithId(long id) {
        return new SystemTable(id, "system_table_with_a_user_table_id", Table.TableType.SCHEMA,
                SystemTable.builder().column("K", IntegerType.BIGINT).build(),
                TSchemaTableType.SCH_TABLE_BOOKMARK_SUMMARY);
    }

    @Test
    public void testLookupDbIdByTableSkipsSystemTableWithItsId() throws Exception {
        starRocksAssert.withTable("CREATE TABLE test.t_system_table_id (k1 int) DUPLICATE KEY(k1) " +
                "DISTRIBUTED BY HASH(k1) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable("test", "t_system_table_id");
        long tableId = table.getId();
        SystemTable systemTable = systemTableWithId(tableId);

        // The ids of some system tables (SystemIdEPack) are in the range of user table ids. Look information_schema up
        // first, holding a system table with the id of the user table.
        new MockUp<LocalMetastore>() {
            @Mock
            public List<Long> getDbIds() {
                return Lists.newArrayList(SystemId.INFORMATION_SCHEMA_DB_ID, db.getId());
            }

            @Mock
            public Table getTable(Invocation invocation, Long dbId, Long id) {
                if (dbId == SystemId.INFORMATION_SCHEMA_DB_ID && id == tableId) {
                    return systemTable;
                }
                return invocation.proceed(dbId, id);
            }
        };

        // A query copy of the table is not the object the database holds, and knows no database yet.
        OlapTable copy = new OlapTable();
        Locker locker = new Locker();
        locker.lockTableWithIntensiveDbLock(db.getId(), tableId, LockType.READ);
        try {
            table.copyOnlyForQuery(copy);
        } finally {
            locker.unLockTableWithIntensiveDbLock(db.getId(), tableId, LockType.READ);
        }
        Assertions.assertTrue(copy.mayGetDatabaseId().isEmpty());
        Assertions.assertEquals(db.getId(), MetaUtils.lookupDbIdByTable(copy));

        Assertions.assertTrue(table.mayGetDatabaseId().isEmpty());
        Assertions.assertEquals(db.getId(), MetaUtils.lookupDbIdByTable(table));
    }
}
