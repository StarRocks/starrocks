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

import com.github.benmanes.caffeine.cache.AsyncLoadingCache;
import com.google.common.collect.ImmutableMap;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.optimizer.base.ColumnIdentifier;
import com.starrocks.sql.optimizer.statistics.CacheDictManager;
import com.starrocks.sql.optimizer.statistics.ColumnDict;
import com.starrocks.type.JsonType;
import com.starrocks.type.VarcharType;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Expectations;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

public class CacheDictManagerTest {
    @Test
    public void test() {
        CacheDictManager manager = new CacheDictManager();
        new Expectations(manager) {
            {
                manager.getGlobalDict(anyLong, ColumnId.create("val"));
                result = Optional.empty();
            }
        };
        manager.getGlobalDict(1, ColumnId.create("val"));
    }

    /**
     * The dict lookup finds the scanned table's database on the table itself, which the analyzer records on every
     * table it resolves, including the base table of a view in another database; the databases the statement names
     * are only the fallback for a table without one.
     */
    @Test
    public void testHasGlobalDictFindsTheDatabaseOfTheScannedTable() throws Exception {
        UtFrameUtils.setUpForPersistTest();
        try {
            ConnectContext context = UtFrameUtils.createDefaultCtx();
            context.setThreadLocalInfo();
            Database db = new Database(30001L, "dict_db");
            GlobalStateMgr.getCurrentState().getLocalMetastore().unprotectCreateDb(db);
            Column c1 = new Column("c1", VarcharType.VARCHAR);
            OlapTable table = new OlapTable(30002L, "dict_t", List.of(c1), KeysType.DUP_KEYS,
                    new SinglePartitionInfo(), new RandomDistributionInfo(1));
            db.registerTableUnlocked(table);

            CacheDictManager manager = new CacheDictManager();
            ColumnIdentifier column = new ColumnIdentifier(table.getId(), c1.getColumnId());
            ColumnDict dict = new ColumnDict(
                    ImmutableMap.of(ByteBuffer.wrap("a".getBytes(StandardCharsets.UTF_8)), 1), Long.MAX_VALUE);
            AsyncLoadingCache<ColumnIdentifier, Optional<ColumnDict>> cache =
                    Deencapsulation.getField(manager, "dictStatistics");
            cache.put(column, CompletableFuture.completedFuture(Optional.of(dict)));

            // No database recorded on the table, and none named by the statement: nothing to find it in.
            context.setCurrentSqlDbIds(Set.of());
            Assertions.assertFalse(manager.hasGlobalDict(table, c1.getColumnId(), 0));
            // Named by the statement: the fallback finds it.
            context.setCurrentSqlDbIds(Set.of(db.getId()));
            Assertions.assertTrue(manager.hasGlobalDict(table, c1.getColumnId(), 0));
            // Recorded on the table: found whatever the statement names.
            context.setCurrentSqlDbIds(Set.of());
            table.maySetDatabaseId(db.getId());
            Assertions.assertTrue(manager.hasGlobalDict(table, c1.getColumnId(), 0));
        } finally {
            UtFrameUtils.tearDownForPersisTest();
        }
    }

    /**
     * Adding a never-loaded partition must not make the table's dicts look out of date: it holds no rows, so it adds
     * no value. Its first load must still advance the dict version, so a dict collected before it is not used.
     */
    @Test
    public void testNeverLoadedPartitionDoesNotAdvanceTheDictVersion() throws Exception {
        UtFrameUtils.setUpForPersistTest();
        try {
            ConnectContext context = UtFrameUtils.createDefaultCtx();
            context.setThreadLocalInfo();
            Database db = new Database(30011L, "dict_version_db");
            GlobalStateMgr.getCurrentState().getLocalMetastore().unprotectCreateDb(db);
            Column c1 = new Column("c1", VarcharType.VARCHAR);
            RandomDistributionInfo distributionInfo = new RandomDistributionInfo(1);
            OlapTable table = new OlapTable(30012L, "dict_version_t", List.of(c1), KeysType.DUP_KEYS,
                    new SinglePartitionInfo(), distributionInfo);
            db.registerTableUnlocked(table);
            table.maySetDatabaseId(db.getId());
            // Only never-loaded partitions: no data, version 0.
            Assertions.assertEquals(0L, table.getGlobalDictVersionTime());

            Partition loaded = new Partition(30013L, 30014L, "p1",
                    new MaterializedIndex(30015L, MaterializedIndex.IndexState.NORMAL), distributionInfo);
            loaded.getDefaultPhysicalPartition().setVisibleVersion(PhysicalPartition.PARTITION_INIT_VERSION + 1, 1000L);
            table.addPartition(loaded);
            Assertions.assertEquals(1000L, table.getGlobalDictVersionTime());

            CacheDictManager manager = new CacheDictManager();
            ColumnIdentifier column = new ColumnIdentifier(table.getId(), c1.getColumnId());
            ColumnDict dict = new ColumnDict(ImmutableMap.of(ByteBuffer.wrap("a".getBytes(StandardCharsets.UTF_8)), 1),
                    table.getGlobalDictVersionTime());
            AsyncLoadingCache<ColumnIdentifier, Optional<ColumnDict>> cache =
                    Deencapsulation.getField(manager, "dictStatistics");
            cache.put(column, CompletableFuture.completedFuture(Optional.of(dict)));
            Assertions.assertTrue(manager.hasGlobalDict(table, c1.getColumnId(), table.getGlobalDictVersionTime()));

            // A new empty partition, created after the last load: the dict stays valid and is not reloaded.
            Partition empty = new Partition(30016L, 30017L, "p2",
                    new MaterializedIndex(30018L, MaterializedIndex.IndexState.NORMAL), distributionInfo);
            empty.getDefaultPhysicalPartition().setVisibleVersion(PhysicalPartition.PARTITION_INIT_VERSION, 5000L);
            table.addPartition(empty);
            Assertions.assertEquals(1000L, table.getGlobalDictVersionTime());
            Assertions.assertTrue(manager.hasGlobalDict(table, c1.getColumnId(), table.getGlobalDictVersionTime()));
            Assertions.assertSame(dict, cache.synchronous().getIfPresent(column).orElseThrow());

            // Its first load moves it to version 2: the dict version advances and the old dict is not used.
            empty.getDefaultPhysicalPartition().setVisibleVersion(PhysicalPartition.PARTITION_INIT_VERSION + 1, 6000L);
            Assertions.assertEquals(6000L, table.getGlobalDictVersionTime());
            Assertions.assertFalse(manager.hasGlobalDict(table, c1.getColumnId(), table.getGlobalDictVersionTime()));
        } finally {
            UtFrameUtils.tearDownForPersisTest();
        }
    }

    /**
     * A partition that already holds data and comes back into the table (RECOVER PARTITION, RESTORE, a temporary
     * partition replacing a formal one) keeps the visible version time of its last load, so the dict version check
     * cannot tell that a dict collected after it was dropped lacks its values. Adding it drops the table's dicts,
     * JSON subfield dicts included. A newly created, never loaded partition adds no value and leaves them in place.
     */
    @Test
    public void testAddingALoadedPartitionDropsTheDicts() {
        Column c1 = new Column("c1", VarcharType.VARCHAR);
        Column j1 = new Column("j1", JsonType.JSON);
        OlapTable table = new OlapTable(30101L, "dict_recover_t", List.of(c1, j1), KeysType.DUP_KEYS,
                new SinglePartitionInfo(), new RandomDistributionInfo(1));
        AsyncLoadingCache<ColumnIdentifier, Optional<ColumnDict>> cache =
                Deencapsulation.getField(CacheDictManager.getInstance(), "dictStatistics");
        ColumnIdentifier column = new ColumnIdentifier(table.getId(), c1.getColumnId());
        ColumnIdentifier jsonField = new ColumnIdentifier(table.getId(), ColumnId.create("j1.f1"));
        try {
            putDict(cache, column);
            putDict(cache, jsonField);

            // Created by ADD PARTITION or dynamic partitioning: still at the init version, so the dicts stay.
            Partition created = new Partition(30102L, 30103L, "p_created", new MaterializedIndex(), null);
            table.addPartition(created);
            Assertions.assertTrue(cache.asMap().containsKey(column));
            Assertions.assertTrue(cache.asMap().containsKey(jsonField));

            // Recovered with the data of an earlier load: the dicts may lack its values.
            Partition recovered = new Partition(30104L, 30105L, "p_recovered", new MaterializedIndex(), null);
            recovered.getDefaultPhysicalPartition().updateVisibleVersion(
                    PhysicalPartition.PARTITION_INIT_VERSION + 1, 1000L);
            table.addPartition(recovered);
            Assertions.assertFalse(cache.asMap().containsKey(column));
            Assertions.assertFalse(cache.asMap().containsKey(jsonField));
        } finally {
            cache.synchronous().invalidate(column);
            cache.synchronous().invalidate(jsonField);
        }
    }

    /**
     * An external OLAP table rebuilds every partition through addPartition on each meta sync, so it must not drop
     * its dicts there: a load into the source table already makes them out of date through the version check.
     */
    @Test
    public void testExternalOlapTableMetaSyncKeepsTheDicts() {
        Column c1 = new Column("c1", VarcharType.VARCHAR);
        ExternalOlapTable table = new ExternalOlapTable();
        table.setId(30201L);
        table.setNewFullSchema(List.of(c1));
        AsyncLoadingCache<ColumnIdentifier, Optional<ColumnDict>> cache =
                Deencapsulation.getField(CacheDictManager.getInstance(), "dictStatistics");
        ColumnIdentifier column = new ColumnIdentifier(table.getId(), c1.getColumnId());
        try {
            putDict(cache, column);
            Partition synced = new Partition(30202L, 30203L, "p_synced", new MaterializedIndex(), null);
            synced.getDefaultPhysicalPartition().updateVisibleVersion(
                    PhysicalPartition.PARTITION_INIT_VERSION + 1, 1000L);
            table.addPartition(synced);
            Assertions.assertTrue(cache.asMap().containsKey(column));
        } finally {
            cache.synchronous().invalidate(column);
        }
    }

    private static void putDict(AsyncLoadingCache<ColumnIdentifier, Optional<ColumnDict>> cache,
                                ColumnIdentifier column) {
        ColumnDict dict = new ColumnDict(
                ImmutableMap.of(ByteBuffer.wrap("a".getBytes(StandardCharsets.UTF_8)), 1), Long.MAX_VALUE);
        cache.put(column, CompletableFuture.completedFuture(Optional.of(dict)));
    }
}
