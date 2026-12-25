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

import com.starrocks.common.tvr.TvrVersionRange;
import com.starrocks.persist.gson.SubtypeNotFoundException;
import com.starrocks.persist.proto.AsyncRefreshContextPB;
import com.starrocks.persist.proto.BasePartitionInfoPB;
import com.starrocks.persist.proto.BaseTableInfoPB;
import com.starrocks.persist.proto.DistributionInfoPB;
import com.starrocks.persist.proto.ExternalTableInfoPB;
import com.starrocks.persist.proto.MaterializedIndexMetaPB;
import com.starrocks.persist.proto.MaterializedViewCorePB;
import com.starrocks.persist.proto.MetaObjectPB;
import com.starrocks.persist.proto.MvRefreshSchemePB;
import com.starrocks.persist.proto.OlapTableCorePB;
import com.starrocks.persist.proto.PartitionInfoPB;
import com.starrocks.persist.proto.TableNamePB;
import com.starrocks.persist.proto.TablePB;
import com.starrocks.persist.proto.TablePropertyPB;
import com.starrocks.persist.proto.TvrVersionRangePB;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CatalogImageFieldDefaultsTest {

    @Test
    void tableSettingsRespectConfigurationAndExplicitZeros() throws Exception {
        OlapTable table = new OlapTable();
        table.fillFromOlapCoreProto(OlapTableCorePB.getDefaultInstance());
        assertEquals(-1, table.getBaseIndexMetaId());
        assertEquals(-1, table.getMaxColUniqueId());
        assertEquals(-1, table.getMaxIndexId());
        table.fillFromOlapCoreProto(OlapTableCorePB.newBuilder()
                .setBaseIndexMetaId(0).setMaxColUniqueId(0).setMaxIndexId(0).build());
        assertEquals(0, table.getBaseIndexMetaId());
        assertEquals(0, table.getMaxColUniqueId());
        assertEquals(0, table.getMaxIndexId());
        TablePropertyPB defaults = TableProperty.fromProto(TablePropertyPB.getDefaultInstance()).toProto();
        assertEquals(-1, defaults.getCompressionLevel());
        assertEquals(-1, defaults.getTableQueryTimeout());
        assertEquals(5, defaults.getLakeCompactionMaxParallel());
        assertTrue(defaults.getEnableStatisticCollectOnFirstLoad());
        TablePropertyPB explicit = TableProperty.fromProto(TablePropertyPB.newBuilder().setCompressionLevel(0)
                .setTableQueryTimeout(0).setLakeCompactionMaxParallel(0).setEnableStatisticCollectOnFirstLoad(false)
                .build()).toProto();
        assertEquals(0, explicit.getCompressionLevel());
        assertEquals(0, explicit.getTableQueryTimeout());
        assertEquals(0, explicit.getLakeCompactionMaxParallel());
        assertTrue(explicit.hasEnableStatisticCollectOnFirstLoad());
        assertFalse(explicit.getEnableStatisticCollectOnFirstLoad());
    }

    @Test
    void refreshAndExternalTableSettingsDistinguishMissingFromZero() {
        var mv = new MaterializedView();
        mv.fillFromMaterializedViewCoreProto(MaterializedViewCorePB.getDefaultInstance());
        assertTrue(mv.isActive());
        mv.fillFromMaterializedViewCoreProto(MaterializedViewCorePB.newBuilder().setActive(false)
                .setCurrentRefreshModeValue(987).build());
        assertFalse(mv.isActive());
        assertEquals(MaterializedView.RefreshMode.PCT, mv.getCurrentRefreshMode());
        var scheme = MaterializedView.MvRefreshScheme.fromProto(MvRefreshSchemePB.newBuilder()
                .setTypeValue(987).setMomentValue(987).build());
        assertEquals(MaterializedView.RefreshMoment.IMMEDIATE, scheme.getMoment());
        assertEquals(MaterializedViewRefreshType.ASYNC, scheme.getType());
        assertTrue(MaterializedView.AsyncRefreshContext.fromProto(AsyncRefreshContextPB.getDefaultInstance())
                .getStartTime() > 0);
        assertEquals(0, MaterializedView.AsyncRefreshContext.fromProto(AsyncRefreshContextPB.newBuilder()
                .setStartTime(0).build()).getStartTime());
        var base = MaterializedView.BasePartitionInfo.fromProto(BasePartitionInfoPB.getDefaultInstance());
        assertEquals(-1, base.getFileNumber());
        assertEquals(-1, base.getExtLastFileModifiedTime());
        base = MaterializedView.BasePartitionInfo.fromProto(BasePartitionInfoPB.newBuilder()
                .setFileNumber(0).setExtLastFileModifiedTime(0).build());
        assertEquals(0, base.getFileNumber());
        assertEquals(0, base.getExtLastFileModifiedTime());
        var remote = ExternalOlapTable.ExternalTableInfo.fromProto(ExternalTableInfoPB.newBuilder()
                .setTableTypeValue(987).build());
        assertEquals(Table.TableType.OLAP, remote.getTableType());
        assertEquals(-1, remote.getDbId());
        assertEquals(-1, remote.getTableId());
        BaseTableInfo external = BaseTableInfo.fromProto(BaseTableInfoPB.getDefaultInstance());
        assertEquals(-1, external.getDbId());
        assertEquals(-1, external.getTableId());
        external = BaseTableInfo.fromProto(BaseTableInfoPB.newBuilder().setDbId(0).setTableId(0).build());
        assertEquals(0, external.getDbId());
        assertEquals(0, external.getTableId());
    }

    @Test
    void nullableIndexListsAndExplicitScalarsSurviveRewriting() {
        MaterializedIndexMeta empty = MaterializedIndexMeta.fromProto(MaterializedIndexMetaPB.getDefaultInstance());
        assertNull(empty.getSortKeyIdxes());
        assertNull(empty.getSortKeyUniqueIds());
        empty.setSortKeyIdxes(List.of());
        empty.setSortKeyUniqueIds(Arrays.asList(0, null, 4));
        empty.setSyncMvRequiredTxnId(0);
        MaterializedIndexMetaPB saved = empty.toProto();
        assertTrue(saved.hasSortKeyIdxes());
        assertEquals(0, saved.getSortKeyIdxes().getValuesCount());
        assertEquals(List.of(0, 4), saved.getSortKeyUniqueIds().getValuesList());
        assertTrue(saved.hasSyncMvRequiredTxnId());
        assertEquals(0, saved.getSyncMvRequiredTxnId());
    }

    @Test
    void anOutOfRangeShortKeyCountPreservesTheModelDefault() {
        MaterializedIndexMeta defaults = MaterializedIndexMeta.fromProto(MaterializedIndexMetaPB.getDefaultInstance());
        MaterializedIndexMeta restored = MaterializedIndexMeta.fromProto(MaterializedIndexMetaPB.newBuilder()
                .setShortKeyColumnCount(Short.MAX_VALUE + 1).build());
        assertEquals(defaults.getShortKeyColumnCount(), restored.getShortKeyColumnCount());
        assertEquals(Short.MAX_VALUE, MaterializedIndexMeta.fromProto(MaterializedIndexMetaPB.newBuilder()
                .setShortKeyColumnCount(Short.MAX_VALUE).build()).getShortKeyColumnCount());
    }

    @Test
    void missingMetaSentinelsAndExplicitZeroRoundTrip() {
        MetaObject metadata = new MetaObject();
        metadata.fillFromMetaObjectProto(MetaObjectPB.getDefaultInstance());
        assertEquals(-1L, metadata.toMetaObjectProto().getSignature());
        assertEquals(-1L, metadata.getLastCheckTime());
        MetaObjectPB zero = MetaObjectPB.newBuilder().setSignature(0L).setLastCheckTime(0L).build();
        metadata.fillFromMetaObjectProto(zero);
        assertEquals(zero, metadata.toMetaObjectProto());
    }

    @Test
    void tableNameKeepsTheDistinctionBetweenAbsentAndEmptyParts() {
        TableNamePB absent = TableName.fromProto(TableNamePB.getDefaultInstance()).toProto();
        assertFalse(absent.hasDb());
        assertFalse(absent.hasTbl());
        TableNamePB explicitEmpty = TableNamePB.newBuilder().setDb("").setTbl("").build();
        assertEquals(explicitEmpty, TableName.fromProto(explicitEmpty).toProto());
    }

    @Test
    void absentAndUnknownDiscriminatorsIdentifyTheMissingSubtype() {
        for (int number : List.of(0, 999)) {
            assertThrows(SubtypeNotFoundException.class, () ->
                    Table.fromProto(TablePB.newBuilder().setKindValue(number).build()));
            assertThrows(SubtypeNotFoundException.class, () ->
                    PartitionInfo.fromProto(PartitionInfoPB.newBuilder().setKindValue(number).build()));
            assertThrows(SubtypeNotFoundException.class, () ->
                    DistributionInfo.fromProto(DistributionInfoPB.newBuilder().setKindValue(number).build()));
            assertThrows(SubtypeNotFoundException.class, () ->
                    TvrVersionRange.fromProto(TvrVersionRangePB.newBuilder().setKindValue(number).build()));
        }
    }
}
