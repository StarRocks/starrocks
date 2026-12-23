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

package com.starrocks.connector.iceberg;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.analysis.SlotDescriptor;
import com.starrocks.analysis.SlotId;
import com.starrocks.analysis.TupleDescriptor;
import com.starrocks.analysis.TupleId;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.connector.RemoteFileInfoDefaultSource;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.planner.PartitionIdGenerator;
import com.starrocks.qe.ConnectContext;
import com.starrocks.thrift.TIcebergTable;
import com.starrocks.thrift.TScanRangeLocations;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;

// Reads of an Iceberg table partitioned by a field nested in a struct column: the nested partition field is
// ignored (no pruning on it), the top-level ones keep working, and writes are rejected.
public class IcebergNestedPartitionTest extends TableTestBase {
    private static final Schema NESTED_SCHEMA = new Schema(
            required(1, "id", Types.IntegerType.get()),
            optional(2, "s", Types.StructType.of(
                    required(3, "a", Types.IntegerType.get()),
                    optional(4, "b", Types.StringType.get()))));

    // identity on a top-level column, identity and bucket on nested fields
    private static final PartitionSpec NESTED_SPEC = PartitionSpec.builderFor(NESTED_SCHEMA)
            .identity("id").identity("s.a").bucket("s.b", 4).build();

    private static final DataFile NESTED_FILE = DataFiles.builder(NESTED_SPEC)
            .withPath("/path/to/data-nested.parquet")
            .withFileSizeInBytes(10)
            .withPartitionPath("id=1/s.a=7/s.b_bucket=2")
            .withRecordCount(1)
            .build();

    private IcebergTable newTable(String name) {
        TestTables.TestTable nativeTable = create(NESTED_SCHEMA, NESTED_SPEC, name, 2);
        nativeTable.newFastAppend().appendFile(NESTED_FILE).commit();
        List<Column> schema = IcebergApiConverter.toFullSchemas(nativeTable.schema());
        return new IcebergTable(1, "iceberg_table", "iceberg_catalog", "resource", "db", "table", "",
                schema, nativeTable, Maps.newHashMap());
    }

    @Test
    public void testPartitionColumnsSkipNestedSource() {
        IcebergTable table = newTable("nested_meta");

        Assertions.assertTrue(table.isPartitioned());
        Assertions.assertEquals(List.of("id"), table.getPartitionColumnNames());
        Assertions.assertEquals(List.of("id"),
                table.getPartitionColumnsIncludeTransformed().stream()
                        .map(Column::getName).collect(Collectors.toList()));
        Assertions.assertTrue(table.getBucketProperties().isEmpty());
    }

    @Test
    public void testToThriftSkipsNestedSource() {
        IcebergTable table = newTable("nested_thrift");

        // used to fail with "Cannot find column s.a"
        TIcebergTable thrift = table.toThrift(Lists.newArrayList()).getIcebergTable();
        Assertions.assertEquals(List.of("id"), thrift.getPartition_column_names());
        Assertions.assertEquals(1, thrift.getPartition_info().size());
        Assertions.assertEquals("id", thrift.getPartition_info().get(0).getSource_column_name());
    }

    @Test
    public void testScanRangesWithNestedSource() throws Exception {
        ConnectContext prevCtx = ConnectContext.get();
        new ConnectContext().setThreadLocalInfo();
        try {
            IcebergTable table = newTable("nested_scan");

            TupleDescriptor desc = new TupleDescriptor(new TupleId(1));
            for (Column column : table.getFullSchema()) {
                SlotDescriptor slot = new SlotDescriptor(new SlotId(desc.getSlots().size() + 1), desc);
                slot.setType(column.getType());
                slot.setColumn(column);
                desc.addSlot(slot);
            }
            IcebergConnectorScanRangeSource source = new IcebergConnectorScanRangeSource(table,
                    RemoteFileInfoDefaultSource.EMPTY, IcebergMORParams.EMPTY, desc, Optional.empty(),
                    PartitionIdGenerator.of(), false, false);
            FileScanTask task = Lists.newArrayList(table.getNativeTable().newScan().planFiles()).get(0);
            List<TScanRangeLocations> ranges = source.toScanRanges(task);
            Assertions.assertEquals(1, ranges.size());
            // only the top-level identity column takes its value from the partition
            Assertions.assertEquals(List.of(desc.getColumnSlot("id").getId().asInt()),
                    ranges.get(0).getScan_range().getHdfs_scan_range().getIdentity_partition_slot_ids());
        } finally {
            if (prevCtx == null) {
                ConnectContext.remove();
            } else {
                prevCtx.setThreadLocalInfo();
            }
        }
    }

    @Test
    public void testWriteRejectsNestedSource() {
        StarRocksConnectorException e = Assertions.assertThrows(StarRocksConnectorException.class,
                () -> IcebergApiConverter.checkPartitionTransformsWritable(NESTED_SPEC));
        Assertions.assertTrue(e.getMessage().contains("nested column"), e.getMessage());

        PartitionSpec topLevelOnly = PartitionSpec.builderFor(NESTED_SCHEMA).identity("id").build();
        IcebergApiConverter.checkPartitionTransformsWritable(topLevelOnly);

        // a V1 table keeps a dropped partition field as void, which writes null and needs no source value
        PartitionSpec voidNested = PartitionSpec.builderFor(NESTED_SCHEMA).identity("id").alwaysNull("s.a").build();
        IcebergApiConverter.checkPartitionTransformsWritable(voidNested);
    }

    // The nested field comes first: a partition name holds its value at index 0, where the partition columns hold id.
    @Test
    public void testNestedFieldFirstSkipsNestedSource() {
        PartitionSpec nestedFirst = PartitionSpec.builderFor(NESTED_SCHEMA).identity("s.a").identity("id").build();
        TestTables.TestTable nativeTable = create(NESTED_SCHEMA, nestedFirst, "nested_first", 2);
        List<Column> schema = IcebergApiConverter.toFullSchemas(nativeTable.schema());
        IcebergTable table = new IcebergTable(1, "iceberg_table", "iceberg_catalog", "resource", "db", "table", "",
                schema, nativeTable, Maps.newHashMap());
        Assertions.assertEquals(List.of("id"), table.getPartitionColumnNames());
        TIcebergTable thrift = table.toThrift(Lists.newArrayList()).getIcebergTable();
        Assertions.assertEquals(1, thrift.getPartition_info().size());
        Assertions.assertEquals("id", thrift.getPartition_info().get(0).getSource_column_name());
    }
}
