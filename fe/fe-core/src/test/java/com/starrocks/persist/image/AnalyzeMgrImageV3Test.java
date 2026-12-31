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

package com.starrocks.persist.image;

import com.google.protobuf.Message;
import com.starrocks.persist.proto.AnalyzeJobPB;
import com.starrocks.persist.proto.AnalyzeMgrPB;
import com.starrocks.persist.proto.AnalyzeStatusPB;
import com.starrocks.persist.proto.BasicStatsMetaPB;
import com.starrocks.persist.proto.ExternalBasicStatsMetaPB;
import com.starrocks.persist.proto.ExternalHistogramStatsMetaPB;
import com.starrocks.persist.proto.HistogramStatsMetaPB;
import com.starrocks.persist.proto.IndexEntryPB;
import com.starrocks.persist.proto.MultiColumnStatsMetaPB;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.statistic.AnalyzeMgr;
import com.starrocks.statistic.AnalyzeStatus;
import com.starrocks.statistic.ColumnStatsMeta;
import com.starrocks.statistic.ExternalBasicStatsMeta;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mockito;

import java.nio.file.Path;
import java.time.DateTimeException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class AnalyzeMgrImageV3Test {
    @TempDir
    Path dir;

    static AnalyzeMgr populated() {
        AnalyzeMgr source = new AnalyzeMgr();
        source.replayAddAnalyzeJob(AnalyzeJobProtoTest.job(false, 1));
        source.replayAddAnalyzeJob(AnalyzeJobProtoTest.job(true, 2));
        source.replayAddAnalyzeStatus(AnalyzeStatusProtoTest.status(false, 3));
        source.replayAddAnalyzeStatus(AnalyzeStatusProtoTest.status(true, 4));
        source.replayAddBasicStatsMeta(StatsMetaProtoTest.basic(20));
        source.replayAddHistogramStatsMeta(StatsMetaProtoTest.histogram());
        source.replayAddExternalBasicStatsMeta(StatsMetaProtoTest.externalBasic());
        source.replayAddExternalHistogramStatsMeta(StatsMetaProtoTest.externalHistogram());
        source.replayAddMultiColumnStatsMeta(StatsMetaProtoTest.multiColumn());
        return source;
    }

    static void equivalent(AnalyzeMgr expected, AnalyzeMgr actual) {
        LoadImageTestSupport.assertMaps(expected, actual, "analyzeJobMap", "analyzeStatusMap",
                "basicStatsMetaMap", "histogramStatsMetaMap", "externalBasicStatsMetaMap",
                "externalHistogramStatsMetaMap", "multiColumnStatsMetaMap");
    }

    private Path sections(AnalyzeMgrPB manager, List<? extends Message> entries) throws Exception {
        Map<Class<?>, SectionId> sectionMap = new LinkedHashMap<>();
        sectionMap.put(AnalyzeJobPB.class, SectionId.ANALYZE_JOB);
        sectionMap.put(AnalyzeStatusPB.class, SectionId.ANALYZE_STATUS);
        sectionMap.put(BasicStatsMetaPB.class, SectionId.ANALYZE_BASIC_STATS);
        sectionMap.put(HistogramStatsMetaPB.class, SectionId.ANALYZE_HISTOGRAM_STATS);
        sectionMap.put(ExternalBasicStatsMetaPB.class, SectionId.ANALYZE_EXTERNAL_BASIC_STATS);
        sectionMap.put(ExternalHistogramStatsMetaPB.class, SectionId.ANALYZE_EXTERNAL_HISTOGRAM_STATS);
        sectionMap.put(MultiColumnStatsMetaPB.class, SectionId.ANALYZE_MULTI_COLUMN_STATS);
        for (Message entry : entries) {
            assertTrue(sectionMap.containsKey(entry.getClass()));
        }
        return LoadImageTestSupport.save(dir, writer -> {
            boolean first = true;
            for (Map.Entry<Class<?>, SectionId> section : sectionMap.entrySet()) {
                try (SectionWriter out = writer.beginSection(section.getValue())) {
                    if (first) {
                        out.writeManager(manager);
                        first = false;
                    }
                    for (Message entry : entries) {
                        if (entry.getClass() == section.getKey()) {
                            out.writeEntry(entry);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testSevenCollectionsMatchV2() throws Exception {
        GlobalStateMgr global = LoadImageTestSupport.global();
        AnalyzeMgr source = populated();
        AnalyzeMgr v2 = new AnalyzeMgr();
        LoadImageTestSupport.v2(source::save, v2::load);
        AnalyzeMgr loaded = new AnalyzeMgr();
        Path file = LoadImageTestSupport.save(dir, source::save);
        List<IndexEntryPB> sections = LoadImageTestSupport.load(file, loaded.getImageV3Loaders());
        equivalent(v2, loaded);
        assertEquals(List.of(2L, 2L, 1L, 1L, 1L, 1L, 1L),
                sections.stream().map(IndexEntryPB::getNumEntries).toList());
        assertEquals(12666, loaded.getBasicStatsMetaMap().get(20L).getTotalRows());
        assertEquals(1, loaded.getMultiColumnStatsMetaMap().size());
        assertEquals(Set.of(2, 4), loaded.getMultiColumnStatsMetaMap().values().iterator().next().getColumnIds());
        assertEquals("hive.db.table.123", loaded.getExternalHistogramStatsMetaMap()
                .values().iterator().next().getTableUUID());
        Mockito.verifyNoInteractions(global.getEditLog());
    }

    @Test
    public void testExternalSampleEstimatesSurviveImageRecovery() throws Exception {
        LoadImageTestSupport.global();
        AnalyzeMgr source = new AnalyzeMgr();
        ExternalBasicStatsMeta stats = StatsMetaProtoTest.externalBasic();
        ColumnStatsMeta column = stats.getColumnStatsMeta("a");
        column.setSampleNdvEstimate(211.25);
        column.setSampleRowCountEstimate(1000.5);
        column.setSampleNullCountEstimate(75.125);
        column.setRemainingPartitionCount(7);
        source.replayAddExternalBasicStatsMeta(stats);

        AnalyzeMgr v2 = new AnalyzeMgr();
        LoadImageTestSupport.v2(source::save, v2::load);
        assertExternalSampleEstimates(v2);
        Path file = LoadImageTestSupport.save(dir, source::save);
        AnalyzeMgr v3 = new AnalyzeMgr();
        LoadImageTestSupport.load(file, v3.getImageV3Loaders());
        assertExternalSampleEstimates(v3);
    }

    private static void assertExternalSampleEstimates(AnalyzeMgr loaded) {
        ColumnStatsMeta column = loaded.getExternalBasicStatsMetaMap().values().iterator().next().getColumnStatsMeta("a");
        assertEquals(211.25, column.getSampleNdvEstimate());
        assertEquals(1000.5, column.getSampleRowCountEstimate());
        assertEquals(75.125, column.getSampleNullCountEstimate());
        assertEquals(7, column.getRemainingPartitionCount());
        assertFalse(column.isSampleExtendable(10));
        assertTrue(column.isSampleExtendable(0));
    }

    @Test
    public void testEmptySection() throws Exception {
        AnalyzeMgr source = new AnalyzeMgr();
        AnalyzeMgr loaded = new AnalyzeMgr();
        List<IndexEntryPB> sections = LoadImageTestSupport.load(
                LoadImageTestSupport.save(dir, source::save), loaded.getImageV3Loaders());
        equivalent(source, loaded);
        assertEquals(7, sections.size());
        assertTrue(sections.stream().allMatch(section -> section.getNumEntries() == 0));
    }

    @Test
    public void testStatusDeduplicationMatchesV2() throws Exception {
        AnalyzeMgr source = populated();
        AnalyzeStatus status = source.getAnalyzeStatusMap().get(3L);
        source.getAnalyzeStatusMap().put(300L, status);
        AnalyzeMgr v2 = new AnalyzeMgr();
        LoadImageTestSupport.v2(source::save, v2::load);
        AnalyzeMgr loaded = new AnalyzeMgr();
        List<IndexEntryPB> sections = LoadImageTestSupport.load(
                LoadImageTestSupport.save(dir, source::save), loaded.getImageV3Loaders());
        equivalent(v2, loaded);
        assertEquals(Set.of(3L, 4L), loaded.getAnalyzeStatusMap().keySet());
        assertEquals(List.of(2L, 2L, 1L, 1L, 1L, 1L, 1L),
                sections.stream().map(IndexEntryPB::getNumEntries).toList());
    }

    @Test
    public void testLargeStatisticsCollectionIsFlat() throws Exception {
        AnalyzeMgr source = new AnalyzeMgr();
        for (int i = 0; i < 1024; i++) {
            source.replayAddBasicStatsMeta(StatsMetaProtoTest.basic(1000 + i));
        }
        AnalyzeMgr loaded = new AnalyzeMgr();
        List<IndexEntryPB> sections = LoadImageTestSupport.load(
                LoadImageTestSupport.save(dir, source::save), loaded.getImageV3Loaders());
        assertEquals(List.of(0L, 0L, 1024L, 0L, 0L, 0L, 0L),
                sections.stream().map(IndexEntryPB::getNumEntries).toList());
        assertEquals(1024, loaded.getBasicStatsMetaMap().size());
        for (long id : List.of(1000L, 1512L, 2023L)) {
            assertEquals(12666, loaded.getBasicStatsMetaMap().get(id).getTotalRows());
            assertEquals(23, loaded.getBasicStatsMetaMap().get(id).getAnalyzedColumns().get("a").getAllPartitionSize());
        }
    }

    @Test
    public void testRecordGroupsKeepV2SaveOrder() throws Exception {
        Path file = LoadImageTestSupport.save(dir, populated()::save);
        AnalyzeMgr loaded = new AnalyzeMgr();
        List<IndexEntryPB> sections = LoadImageTestSupport.load(file, loaded.getImageV3Loaders());
        assertEquals(List.of(160, 161, 162, 163, 164, 165, 166),
                sections.stream().map(IndexEntryPB::getType).toList());
        AnalyzeMgr baseline = new AnalyzeMgr();
        LoadImageTestSupport.v2(populated()::save, baseline::load);
        equivalent(baseline, loaded);
    }

    @Test
    public void testMalformedEntry() throws Exception {
        Path invalid = sections(AnalyzeMgrPB.getDefaultInstance(), List.of(AnalyzeJobPB.getDefaultInstance()));
        assertThrows(ImageFormatException.class, () -> LoadImageTestSupport.load(invalid, new AnalyzeMgr().getImageV3Loaders()));

        var job = AnalyzeJobProtoTest.job(false, 7).toProto();
        var unknown = job.toBuilder().setCore(job.getCore().toBuilder().setTypeValue(999)).build();
        var following = AnalyzeJobProtoTest.job(false, 8).toProto();
        Path file = sections(AnalyzeMgrPB.getDefaultInstance(), List.of(unknown, following));
        AnalyzeMgr loaded = new AnalyzeMgr();
        LoadImageTestSupport.load(file, loaded.getImageV3Loaders());
        assertEquals(List.of(8L), loaded.getAllNativeAnalyzeJobList().stream().map(j -> j.getId()).toList());
    }

    @Test
    public void testUnknownStatsTypesAreSkippedAndCorruptTimesAreRejected() throws Exception {
        var badType = StatsMetaProtoTest.basic(21).toProto().toBuilder().setTypeValue(902).build();
        var badTime = StatsMetaProtoTest.basic(22).toProto().toBuilder().setUpdateTime(Long.MAX_VALUE).build();
        var usable = StatsMetaProtoTest.basic(23).toProto().toBuilder();
        var columns = usable.getColumnStatsMetaMap().toBuilder();
        columns.putValues("future", columns.getValuesOrThrow("a").toBuilder().setTypeValue(903).build());
        var image = sections(AnalyzeMgrPB.getDefaultInstance(),
                List.of(badType, usable.setColumnStatsMetaMap(columns).build()));
        AnalyzeMgr restored = new AnalyzeMgr();
        LoadImageTestSupport.load(image, restored.getImageV3Loaders());
        assertEquals(1, restored.getBasicStatsMetaMap().size());
        var table = restored.getBasicStatsMetaMap().values().iterator().next();
        assertEquals(23L, table.getTableId());
        assertTrue(table.getAnalyzedColumns().containsKey("a"));
        assertFalse(table.getAnalyzedColumns().containsKey("future"));
        assertNotNull(table.getColumnStatsString());

        var corrupt = sections(AnalyzeMgrPB.getDefaultInstance(), List.of(badTime));
        assertThrows(DateTimeException.class, () -> LoadImageTestSupport.load(corrupt, restored.getImageV3Loaders()));
    }
}
