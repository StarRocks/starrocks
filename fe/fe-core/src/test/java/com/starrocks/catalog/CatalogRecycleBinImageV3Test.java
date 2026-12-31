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

import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.lake.DataCacheInfo;
import com.starrocks.lake.RecycleLakeListPartitionInfo;
import com.starrocks.lake.RecycleLakeRangePartitionInfo;
import com.starrocks.lake.RecycleLakeUnPartitionInfo;
import com.starrocks.persist.image.CatalogEquivalenceRules;
import com.starrocks.persist.image.GsonEquivalence;
import com.starrocks.persist.image.ImageReaderV3;
import com.starrocks.persist.image.ImageWriterV3;
import com.starrocks.persist.image.ProtoInstanceAssertions;
import com.starrocks.persist.image.SectionId;
import com.starrocks.persist.image.SectionWriter;
import com.starrocks.persist.proto.CatalogRecycleBinPB;
import com.starrocks.persist.proto.IndexEntryPB;
import com.starrocks.persist.proto.RecyclePartitionInfoPB;
import com.starrocks.persist.proto.RecycleRangePartitionInfoPB;
import com.starrocks.persist.proto.RecycleTableInfoPB;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.LocalMetastore;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.thrift.TStorageType;
import com.starrocks.type.IntegerType;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/**
 * The recycle bin sections: a recycle bin saved as a v3 image and loaded back is equivalent to the same bin
 * put through the v2 image, record by record.
 */
public class CatalogRecycleBinImageV3Test {
    private static final String DB = "recycle_bin_v3";
    private static final String EMPTY_DB = "recycle_bin_v3_empty";
    private static final String FORCE_DROPPED_DB = "recycle_bin_v3_forced";

    /** The partition of a RecyclePartitionInfo, compared on its own with the partition rules. */
    private static final Set<String> PARTITION_SUBTREE = ImmutableSet.of("^\\$\\.partition$");

    private static ConnectContext connectContext;
    private static StarRocksAssert starRocksAssert;

    @TempDir
    Path tempDir;

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        connectContext = UtFrameUtils.createDefaultCtx();
        starRocksAssert = new StarRocksAssert(connectContext);
        starRocksAssert.withDatabase(DB).useDatabase(DB);
        starRocksAssert.withTable("CREATE TABLE range_tbl (dt date, k1 int, v1 bigint) DUPLICATE KEY(dt, k1)"
                + " PARTITION BY RANGE(dt) (PARTITION p1 VALUES LESS THAN ('2024-01-01'),"
                + " PARTITION p2 VALUES LESS THAN ('2025-01-01'), PARTITION p3 VALUES LESS THAN ('2026-01-01'))"
                + " DISTRIBUTED BY HASH(k1) BUCKETS 2 PROPERTIES ('replication_num' = '1')");
        starRocksAssert.alterTable("ALTER TABLE range_tbl ADD TEMPORARY PARTITION tp1"
                + " VALUES [('2026-01-01'), ('2027-01-01'))");
        starRocksAssert.withTable("CREATE TABLE list_tbl (id bigint, city varchar(20), v1 int) DUPLICATE KEY(id, city)"
                + " PARTITION BY LIST (city) (PARTITION p_bj VALUES IN ('beijing'),"
                + " PARTITION p_sh VALUES IN ('shanghai', 'suzhou'))"
                + " DISTRIBUTED BY HASH(id) BUCKETS 2 PROPERTIES ('replication_num' = '1')");
        starRocksAssert.withTable("CREATE TABLE single_tbl (id bigint, v1 int) DUPLICATE KEY(id)"
                + " DISTRIBUTED BY HASH(id) BUCKETS 2 PROPERTIES ('replication_num' = '1')");
        starRocksAssert.withTable("CREATE TABLE single_tbl2 (id bigint, v1 int) DUPLICATE KEY(id)"
                + " DISTRIBUTED BY HASH(id) BUCKETS 2 PROPERTIES ('replication_num' = '1')");
        starRocksAssert.withView("CREATE VIEW v1 AS SELECT k1, v1 FROM range_tbl");
        starRocksAssert.withDatabase(EMPTY_DB);
        starRocksAssert.withDatabase(FORCE_DROPPED_DB);
    }

    /**
     * A bin holding the live catalog objects, the way the drop paths would hand them over. It is a fresh instance
     * rather than the cluster's: its daemon is not running, so nothing is erased between the two saves.
     */
    private static CatalogRecycleBin newFilledBin() {
        LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
        Database db = metastore.getDb(DB);
        OlapTable rangeTable = (OlapTable) db.getTable("range_tbl");
        OlapTable listTable = (OlapTable) db.getTable("list_tbl");
        OlapTable singleTable = (OlapTable) db.getTable("single_tbl");
        OlapTable singleTable2 = (OlapTable) db.getTable("single_tbl2");
        Table view = db.getTable("v1");
        CatalogRecycleBin bin = new CatalogRecycleBin();

        // Databases are recycled empty, with the names of the tables recycled before them.
        bin.recycleDatabase(metastore.getDb(EMPTY_DB), Sets.newHashSet("t1", "t2"), true);
        bin.recycleDatabase(metastore.getDb(FORCE_DROPPED_DB), Sets.newHashSet(), false);

        // An OlapTable with formal and temporary partitions, a view, and a table dropped beyond recovery.
        bin.recycleTable(db.getId(), rangeTable, true);
        bin.recycleTable(db.getId(), view, true);
        bin.recycleTable(db.getId(), singleTable2, false);

        // The six partition classes: the shared-nothing three as OlapTable builds them, the lake three by hand, with
        // the optional fields set on some.
        RecyclePartitionInfo range = rangeTable.buildRecyclePartitionInfo(db.getId(), rangeTable.getPartition("p1"));
        range.setRetentionPeriod(3600);
        bin.recyclePartition(range);
        RecyclePartitionInfo list = listTable.buildRecyclePartitionInfo(db.getId(), listTable.getPartition("p_bj"));
        list.setFromTableDeletion(true);
        bin.recyclePartition(list);
        bin.recyclePartition(singleTable.buildRecyclePartitionInfo(db.getId(),
                singleTable.getPartitions().iterator().next()));

        Partition p2 = rangeTable.getPartition("p2");
        RangePartitionInfo rangePartitionInfo = (RangePartitionInfo) rangeTable.getPartitionInfo();
        bin.recyclePartition(new RecycleLakeRangePartitionInfo(db.getId(), rangeTable.getId(), p2,
                rangePartitionInfo.getRange(p2.getId()), rangePartitionInfo.getDataProperty(p2.getId()),
                rangePartitionInfo.getReplicationNum(p2.getId()), new DataCacheInfo(true, false)));
        Partition pSh = listTable.getPartition("p_sh");
        RecyclePartitionInfo lakeList = new RecycleLakeListPartitionInfo(db.getId(), listTable.getId(), pSh,
                listTable.getPartitionInfo().getDataProperty(pSh.getId()),
                listTable.getPartitionInfo().getReplicationNum(pSh.getId()), new DataCacheInfo(true, true));
        lakeList.setRetentionPeriod(60);
        lakeList.setFromTableDeletion(true);
        bin.recyclePartition(lakeList);
        Partition single2 = singleTable2.getPartitions().iterator().next();
        bin.recyclePartition(new RecycleLakeUnPartitionInfo(db.getId(), singleTable2.getId(), single2,
                singleTable2.getPartitionInfo().getDataProperty(single2.getId()),
                singleTable2.getPartitionInfo().getReplicationNum(single2.getId()), null));

        // A materialized index parked by a reshard.
        PhysicalPartition physicalPartition = rangeTable.getPartition("p3").getDefaultPhysicalPartition();
        bin.recycleMaterializedIndex(new RecycleMaterializedIndexInfo(db.getId(), rangeTable.getId(),
                physicalPartition.getId(), physicalPartition.getLatestBaseIndex().getId()));
        return bin;
    }

    private static List<String> sortedRows(List<List<String>> rows) {
        List<String> sorted = new ArrayList<>();
        for (List<String> row : rows) {
            sorted.add(String.join("\t", row));
        }
        Collections.sort(sorted);
        return sorted;
    }

    @Test
    public void testEmptyListsStillWriteAllSections() throws Exception {
        Path file = tempDir.resolve("empty.image");
        CatalogRecycleBin source = new CatalogRecycleBin();
        try (ImageWriterV3 writer = new ImageWriterV3(Files.newOutputStream(file), 1)) {
            source.save(writer);
            writer.finish();
        }
        CatalogRecycleBin loaded = new CatalogRecycleBin();
        try (ImageReaderV3 reader = new ImageReaderV3(file)) {
            Assertions.assertEquals(4, reader.sections().size());
            Assertions.assertTrue(reader.sections().stream().allMatch(section -> section.getNumEntries() == 0));
            reader.load(loaded.getImageV3Loaders());
        }
        Assertions.assertTrue(loaded.getCatalogRecycleBinInfo().isEmpty());
    }

    @Test
    public void testLegacyNullRangeStillRequiresItsEncodedPayload() throws Exception {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB);
        OlapTable table = (OlapTable) db.getTable("range_tbl");
        RecycleRangePartitionInfo source = new RecycleRangePartitionInfo(db.getId(), table.getId(),
                table.getPartition("p1"), null, DataProperty.DEFAULT_DATA_PROPERTY, (short) 1, null);
        RecyclePartitionInfoPB pb = source.toProto();
        Assertions.assertTrue(pb.getRange().hasRange());
        Assertions.assertNull(RecyclePartitionInfo.fromProto(pb).getRange());
        Assertions.assertThrows(IllegalArgumentException.class, () -> RecyclePartitionInfo.fromProto(pb.toBuilder()
                .setRange(RecycleRangePartitionInfoPB.getDefaultInstance()).build()));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> RecyclePartitionInfo.fromProto(pb.toBuilder().clearRange().build()));
    }

    @Test
    public void testRecycledTemporaryTableStaysUnrecoverableAndOutOfNameLookup() throws Exception {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB);
        OlapTable regular = (OlapTable) db.getTable("single_tbl");
        Column col = new Column("id", IntegerType.BIGINT);
        SinglePartitionInfo info = new SinglePartitionInfo();
        HashDistributionInfo dist = new HashDistributionInfo(1, List.of(col));
        OlapTable temp = new OlapTable(990001L, regular.getName(), List.of(col), KeysType.DUP_KEYS, info, dist);
        temp.setSessionId(UUID.randomUUID());
        temp.setBaseIndexMetaId(990002L);
        temp.setIndexMeta(990002L, regular.getName(), List.of(col), 0, 0, (short) 1, TStorageType.COLUMN,
                KeysType.DUP_KEYS);

        CatalogRecycleBin live = new CatalogRecycleBin();
        live.recycleTable(db.getId(), regular, true);
        live.recycleTable(db.getId(), temp, true);

        UtFrameUtils.PseudoImage v2Image = new UtFrameUtils.PseudoImage();
        live.save(v2Image.getImageWriter());
        CatalogRecycleBin v2Loaded = new CatalogRecycleBin();
        v2Loaded.load(v2Image.getMetaBlockReader());

        Path file = tempDir.resolve("temp_table_recycle.image");
        try (OutputStream os = Files.newOutputStream(file);
                ImageWriterV3 writer = new ImageWriterV3(os, 1)) {
            live.save(writer);
            writer.finish();
        }
        CatalogRecycleBin v3Loaded = new CatalogRecycleBin();
        try (ImageReaderV3 reader = new ImageReaderV3(file)) {
            reader.load(v3Loaded.getImageV3Loaders());
        }

        // Also verify an older V3 record that erroneously stored recoverable=true for a temporary table.
        Path legacyFile = tempDir.resolve("legacy_temp_table_recycle.image");
        try (OutputStream os = Files.newOutputStream(legacyFile);
                ImageWriterV3 writer = new ImageWriterV3(os, 1)) {
            try (SectionWriter section = writer.beginSection(SectionId.CATALOG_RECYCLE_BIN_DB)) {
                section.writeManager(CatalogRecycleBinPB.getDefaultInstance());
            }
            try (SectionWriter section = writer.beginSection(SectionId.CATALOG_RECYCLE_BIN_TABLE)) {
                section.writeEntry(RecycleTableInfoPB.newBuilder().setDbId(db.getId())
                        .setTable(regular.toProto()).setRecoverable(true).build());
                section.writeEntry(RecycleTableInfoPB.newBuilder().setDbId(db.getId())
                        .setTable(temp.toProto()).setRecoverable(true).build());
            }
            try (SectionWriter section = writer.beginSection(SectionId.CATALOG_RECYCLE_BIN_PARTITION)) {
                // empty
            }
            try (SectionWriter section = writer.beginSection(SectionId.CATALOG_RECYCLE_BIN_INDEX)) {
                // empty
            }
            writer.finish();
        }
        CatalogRecycleBin legacyV3Loaded = new CatalogRecycleBin();
        try (ImageReaderV3 reader = new ImageReaderV3(legacyFile)) {
            reader.load(legacyV3Loaded.getImageV3Loaders());
        }

        for (CatalogRecycleBin loaded : List.of(v2Loaded, v3Loaded, legacyV3Loaded)) {
            Assertions.assertTrue(loaded.isTableRecoverable(db.getId(), regular.getId()));
            Assertions.assertFalse(loaded.isTableRecoverable(db.getId(), temp.getId()));
            Assertions.assertNotNull(loaded.getTable(db.getId(), regular.getId()));
            Assertions.assertNotNull(loaded.getTable(db.getId(), temp.getId()));
            com.google.common.collect.Table<Long, String, CatalogRecycleBin.RecycleTableInfo> byName =
                    Deencapsulation.getField(loaded, "nameToTableInfo");
            Assertions.assertEquals(1, byName.row(db.getId()).size());
            Assertions.assertEquals(regular.getId(), byName.get(db.getId(), regular.getName()).getTable().getId());
        }
    }

    @Test
    public void testV3ImageMatchesV2() throws Exception {
        CatalogRecycleBin live = newFilledBin();
        Assertions.assertEquals(2, live.getRecycleDatabaseNum());
        Assertions.assertEquals(3, live.getRecycleTableNum());
        Assertions.assertEquals(6, live.getRecyclePartitionNum());
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB);
        List<Long> tableIds = new ArrayList<>();
        for (Table table : live.getTables(db.getId())) {
            tableIds.add(table.getId());
        }
        List<Long> partitionIds = new ArrayList<>();
        for (List<String> row : live.getCatalogRecycleBinInfo()) {
            if (row.get(0).equals("Partition")) {
                partitionIds.add(Long.parseLong(row.get(4)));
            }
        }
        Assertions.assertEquals(6, partitionIds.size());
        long indexId = ((OlapTable) db.getTable("range_tbl")).getPartition("p3").getDefaultPhysicalPartition()
                .getLatestBaseIndex().getId();

        // reference: the v2 image round trip
        UtFrameUtils.PseudoImage v2Image = new UtFrameUtils.PseudoImage();
        live.save(v2Image.getImageWriter());
        CatalogRecycleBin v2Loaded = new CatalogRecycleBin();
        v2Loaded.load(v2Image.getMetaBlockReader());

        // the v3 image round trip
        Path file = tempDir.resolve("recycle_bin.image");
        try (OutputStream os = Files.newOutputStream(file);
                ImageWriterV3 writer = new ImageWriterV3(os, 1)) {
            live.save(writer);
            writer.finish();
        }
        CatalogRecycleBin v3Loaded = new CatalogRecycleBin();
        try (ImageReaderV3 reader = new ImageReaderV3(file)) {
            List<IndexEntryPB> sections = reader.sections();
            Assertions.assertEquals(List.of(SectionId.CATALOG_RECYCLE_BIN_DB.getValue(),
                            SectionId.CATALOG_RECYCLE_BIN_TABLE.getValue(),
                            SectionId.CATALOG_RECYCLE_BIN_PARTITION.getValue(),
                            SectionId.CATALOG_RECYCLE_BIN_INDEX.getValue()),
                    sections.stream().map(IndexEntryPB::getType).toList());
            Assertions.assertEquals(List.of(2L, 3L, 6L, 1L),
                    sections.stream().map(IndexEntryPB::getNumEntries).toList());
            reader.load(v3Loaded.getImageV3Loaders());
        }

        // The live bin is the anchor for both loads, so a step shared by the two loads cannot hide a fault. What SHOW
        // CATALOG RECYCLE BIN reports (kinds, names, ids, recycle times) is the same in all three.
        List<String> liveRows = sortedRows(live.getCatalogRecycleBinInfo());
        Assertions.assertEquals(11, liveRows.size());
        Assertions.assertEquals(liveRows, sortedRows(v2Loaded.getCatalogRecycleBinInfo()));
        Assertions.assertEquals(liveRows, sortedRows(v3Loaded.getCatalogRecycleBinInfo()));

        // The databases, table names and recoverability included.
        Assertions.assertEquals(2, v3Loaded.getRecycleDatabaseNum());
        for (long dbId : live.getAllDbIds()) {
            CatalogRecycleBin.RecycleDatabaseInfo liveInfo = live.getRecycleDatabaseInfo(dbId);
            Assertions.assertNotNull(v3Loaded.getRecycleDatabaseInfo(dbId));
            GsonEquivalence.assertEquivalent(liveInfo, v2Loaded.getRecycleDatabaseInfo(dbId));
            GsonEquivalence.assertEquivalent(liveInfo, v3Loaded.getRecycleDatabaseInfo(dbId));
        }

        // The tables, partitions included, the record's own fields, and the lookups the load rebuilds.
        Assertions.assertEquals(3, v3Loaded.getRecycleTableNum());
        for (long tableId : tableIds) {
            CatalogRecycleBin.RecycleTableInfo liveInfo = live.getRecycleTableInfo(tableId);
            for (CatalogRecycleBin loaded : List.of(v2Loaded, v3Loaded)) {
                CatalogRecycleBin.RecycleTableInfo info = loaded.getRecycleTableInfo(tableId);
                Assertions.assertNotNull(info);
                Assertions.assertEquals(liveInfo.getDbId(), info.getDbId());
                Assertions.assertEquals(liveInfo.isRecoverable(), info.isRecoverable());
                Assertions.assertEquals(liveInfo.getTable().getClass(), info.getTable().getClass());
                GsonEquivalence.assertEquivalent(liveInfo.getTable(), info.getTable(),
                        CatalogEquivalenceRules.LIVE_TABLE_FIELDS, CatalogEquivalenceRules.UNORDERED_PATHS);
                Assertions.assertSame(info.getTable(), loaded.getTable(info.getDbId(), tableId));
                Assertions.assertEquals(liveInfo.isRecoverable(), loaded.isTableRecoverable(info.getDbId(), tableId));
                Assertions.assertEquals(live.getTables(info.getDbId()).size(), loaded.getTables(info.getDbId()).size());
            }
        }
        OlapTable v3Range = (OlapTable) v3Loaded.getTable(db.getId(), db.getTable("range_tbl").getId());
        Assertions.assertEquals(3, v3Range.getPartitions().size());
        Assertions.assertEquals(1, v3Range.getTempPartitions().size());
        Assertions.assertNotNull(v3Range.getPartition("p1"));
        Assertions.assertEquals("tp1", v3Range.getTempPartitions().iterator().next().getName());
        Assertions.assertTrue(v3Loaded.getTable(db.getId(), db.getTable("v1").getId()) instanceof View);
        Assertions.assertFalse(v3Loaded.isTableRecoverable(db.getId(), db.getTable("single_tbl2").getId()));

        // The partitions: the concrete class, the record's own fields, the partition itself and the physical
        // partition index the load rebuilds.
        Assertions.assertEquals(6, v3Loaded.getRecyclePartitionNum());
        Set<Class<?>> classes = new HashSet<>();
        for (long partitionId : partitionIds) {
            RecyclePartitionInfo liveInfo = live.getRecyclePartitionInfo(partitionId);
            ProtoInstanceAssertions.assertInstances(liveInfo.toProto());
            classes.add(liveInfo.getClass());
            for (CatalogRecycleBin loaded : List.of(v2Loaded, v3Loaded)) {
                RecyclePartitionInfo info = loaded.getRecyclePartitionInfo(partitionId);
                Assertions.assertNotNull(info);
                Assertions.assertEquals(liveInfo.getClass(), info.getClass());
                GsonEquivalence.assertEquivalent(liveInfo, info, PARTITION_SUBTREE, Collections.emptySet());
                GsonEquivalence.assertEquivalent(liveInfo.getPartition(), info.getPartition(),
                        CatalogEquivalenceRules.LIVE_TABLE_FIELDS, Collections.emptySet());
                Assertions.assertEquals(liveInfo.getRange(), info.getRange());
                Assertions.assertEquals(liveInfo.getRetentionPeriod(), info.getRetentionPeriod());
                Assertions.assertEquals(liveInfo.isFromTableDeletion(), info.isFromTableDeletion());
                Assertions.assertEquals(liveInfo.isRecoverable(), info.isRecoverable());
                for (PhysicalPartition physicalPartition : info.getPartition().getSubPartitions()) {
                    Assertions.assertSame(physicalPartition, loaded.getPhysicalPartition(physicalPartition.getId()));
                }
            }
        }
        Assertions.assertEquals(ImmutableSet.of(RecycleRangePartitionInfo.class, RecycleLakeRangePartitionInfo.class,
                RecycleListPartitionInfo.class, RecycleLakeListPartitionInfo.class, RecycleUnPartitionInfo.class,
                RecycleLakeUnPartitionInfo.class), classes);

        // The materialized index and its recycle time.
        Assertions.assertTrue(v3Loaded.isMaterializedIndexRecycled(indexId));
        Assertions.assertTrue(v3Loaded.isContainedInidToRecycleTime(indexId));
        GsonEquivalence.assertEquivalent(live.getRecycleMaterializedIndexInfo(indexId),
                v2Loaded.getRecycleMaterializedIndexInfo(indexId));
        GsonEquivalence.assertEquivalent(live.getRecycleMaterializedIndexInfo(indexId),
                v3Loaded.getRecycleMaterializedIndexInfo(indexId));
    }
}
