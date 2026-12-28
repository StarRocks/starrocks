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

package com.starrocks.statistic;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.DeltaLakeTable;
import com.starrocks.catalog.HiveTable;
import com.starrocks.catalog.HudiTable;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.OdpsTable;
import com.starrocks.catalog.PaimonTable;
import com.starrocks.catalog.Table;
import com.starrocks.connector.iceberg.TableTestBase;
import org.apache.iceberg.PartitionSpec;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;

import static com.starrocks.type.IntegerType.INT;

// What each table format answers to the questions of the statistics collection. A new external table type gets the
// defaults: it is not analyzable until it says so.
public class ExternalStatsCollectTraitsTest extends TableTestBase {

    private static <T extends Table> T table(Class<T> clazz, Table.TableType type) {
        T table = Mockito.mock(clazz, Mockito.CALLS_REAL_METHODS);
        table.setType(type);
        return table;
    }

    private static List<Table> externalTables() {
        return List.of(table(HiveTable.class, Table.TableType.HIVE), table(HudiTable.class, Table.TableType.HUDI),
                table(IcebergTable.class, Table.TableType.ICEBERG), table(OdpsTable.class, Table.TableType.ODPS),
                table(DeltaLakeTable.class, Table.TableType.DELTALAKE),
                table(PaimonTable.class, Table.TableType.PAIMON));
    }

    @Test
    public void testTableCapabilities() {
        Set<Table.TableType> preimages = EnumSet.of(Table.TableType.HIVE, Table.TableType.HUDI);
        for (Table table : externalTables()) {
            Assertions.assertTrue(table.isAnalyzableExternalTable(), table.getType().name());
            Assertions.assertEquals(preimages.contains(table.getType()), table.recordsPartitionPreimagePieces(),
                    table.getType().name());
        }
        for (Table.TableType type : List.of(Table.TableType.JDBC, Table.TableType.KUDU, Table.TableType.OLAP)) {
            Assertions.assertFalse(new Table(type).isAnalyzableExternalTable(), type.name());
            Assertions.assertFalse(new Table(type).recordsPartitionPreimagePieces(), type.name());
        }
    }

    // What a table declares has to hold together, whatever the connector: a new connector is checked by adding it to
    // externalTables().
    @Test
    public void testCapabilitiesAreConsistent() {
        for (Table table : externalTables()) {
            String type = table.getType().name();
            if (table.capsStatisticsScans()) {
                Assertions.assertTrue(table.isAnalyzableExternalTable(), type);
                Assertions.assertTrue(table.supportsHistogramStatistics(), type);
            }
            if (ExternalStatsCollectTraits.build(table).canCapCollectionScans()) {
                Assertions.assertTrue(table.capsStatisticsScans() || !table.supportsHistogramStatistics(), type);
            }
        }
    }

    // Hive and Paimon do not provide the partition row counts a capped read is scaled back by; only Iceberg has
    // exact ones.
    @Test
    public void testCollectTraits() {
        for (Table table : externalTables()) {
            ExternalStatsCollectTraits traits = ExternalStatsCollectTraits.build(table);
            Assertions.assertEquals(!table.isHiveTable() && !table.isPaimonTable(),
                    traits.canCapCollectionScans(), table.getType().name());
            if (!table.isIcebergTable()) {
                Assertions.assertNull(traits.exactPartitionRowCounts(List.of("p=1")), table.getType().name());
            }
            if (!table.isDeltalakeTable()) {
                Assertions.assertSame(table, traits.reloadAfterRefresh("c", "db"), table.getType().name());
            }
        }
    }

    @Test
    public void testIcebergPartitionValueColumns() {
        IcebergTable table = new IcebergTable(1, "t", "iceberg_catalog", "resource", "iceberg_db", "t", "",
                Lists.newArrayList(new Column("k1", INT), new Column("k2", INT)), mockedNativeTableB,
                Maps.newHashMap());
        Assertions.assertEquals(List.of("k2"), ExternalStatsCollectTraits.build(table).partitionValueColumns());

        PartitionSpec spec = PartitionSpec.builderFor(mockedNativeTableB.schema()).bucket("k1", 4).identity("k2").build();
        IcebergTable transformed = Mockito.spy(table);
        Mockito.doReturn(spec).when(transformed).getReadSpec();
        Assertions.assertEquals(Arrays.asList(null, "k2"),
                ExternalStatsCollectTraits.build(transformed).partitionValueColumns());
    }
}
