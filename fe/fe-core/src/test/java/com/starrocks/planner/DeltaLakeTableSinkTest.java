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

package com.starrocks.planner;

import com.starrocks.catalog.Column;
import com.starrocks.catalog.DeltaLakeTable;
import com.starrocks.connector.delta.DeltaLakeSinkExtra;
import com.starrocks.credential.CloudConfiguration;
import com.starrocks.qe.SessionVariable;
import com.starrocks.thrift.TCompressionType;
import com.starrocks.thrift.TDataSink;
import com.starrocks.thrift.TDataSinkType;
import com.starrocks.thrift.TDeltaLakeTableSink;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.type.IntegerType;
import com.starrocks.type.VarcharType;
import io.delta.kernel.Snapshot;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class DeltaLakeTableSinkTest {
    private static DeltaLakeTable table(String location, List<String> partitionColumns) {
        DeltaLakeTable table = Mockito.mock(DeltaLakeTable.class);
        Mockito.when(table.getCatalogName()).thenReturn("delta0");
        Mockito.when(table.getCatalogDBName()).thenReturn("db");
        Mockito.when(table.getCatalogTableName()).thenReturn("t");
        Mockito.when(table.getTableLocation()).thenReturn(location);
        Mockito.when(table.getPartitionColumnNames()).thenReturn(partitionColumns);
        return table;
    }

    // the sink's columns: the data columns, then the partition columns
    private static final List<Column> SINK_COLUMNS = List.of(
            new Column("id", IntegerType.INT), new Column("name", VarcharType.VARCHAR),
            new Column("dt", VarcharType.VARCHAR), new Column("region", VarcharType.VARCHAR));

    private static DeltaLakeTableSink sink(DeltaLakeTable table, SessionVariable variable, DeltaLakeSinkExtra extra) {
        return new DeltaLakeTableSink(table, new TupleDescriptor(new TupleId(3)), SINK_COLUMNS, List.of("id", "name"),
                variable, Mockito.mock(CloudConfiguration.class), extra);
    }

    @Test
    public void testToThrift() {
        DeltaLakeSinkExtra extra = new DeltaLakeSinkExtra("delta0", "db", "t", "s3://bucket/t", null, null);
        DeltaLakeTableSink sink = sink(table("s3://bucket/t/", List.of("dt", "region")), new SessionVariable(), extra);

        TDataSink tDataSink = sink.toThrift();
        assertEquals(TDataSinkType.DELTA_LAKE_TABLE_SINK, tDataSink.getType());
        TDeltaLakeTableSink thrift = tDataSink.getDelta_lake_table_sink();
        assertEquals(3, thrift.getTuple_id());
        // no trailing slash
        assertEquals("s3://bucket/t", thrift.getLocation());
        assertEquals(List.of("id", "name"), thrift.getData_column_names());
        assertEquals(List.of("dt", "region"), thrift.getPartition_column_names());
        assertEquals(List.of("id", "name"), thrift.getStats_column_names());
        // "uncompressed" is the session default: the sink writes snappy
        assertEquals(TCompressionType.SNAPPY, thrift.getCompression_type());
        assertTrue(thrift.getTarget_max_file_size() > 0);
        assertTrue(thrift.isSetCloud_configuration());
        assertSame(extra, sink.getSinkExtra());
    }

    @Test
    public void testSessionCodecIsUsed() {
        SessionVariable variable = new SessionVariable();
        variable.setConnectorSinkCompressionCodec("zstd");
        TDeltaLakeTableSink thrift = sink(table("s3://bucket/t", List.of("dt", "region")), variable, null)
                .toThrift().getDelta_lake_table_sink();
        assertEquals(TCompressionType.ZSTD, thrift.getCompression_type());
        assertEquals(1024L * 1024 * 1024, thrift.getTarget_max_file_size());
    }

    @Test
    public void testTableCodecIsTheDefault() {
        DeltaLakeTable table = table("s3://bucket/t", List.of("dt", "region"));
        Snapshot snapshot = Mockito.mock(Snapshot.class);
        Mockito.when(table.getDeltaSnapshot()).thenReturn(snapshot);
        Mockito.when(snapshot.getTableProperties()).thenReturn(Map.of("delta.parquet.compression.codec", "ZSTD"));
        assertEquals(TCompressionType.ZSTD,
                sink(table, new SessionVariable(), null).toThrift().getDelta_lake_table_sink().getCompression_type());

        Mockito.when(snapshot.getTableProperties()).thenReturn(Map.of("delta.parquet.compression.codec", "lz4"));
        assertEquals(TCompressionType.SNAPPY,
                sink(table, new SessionVariable(), null).toThrift().getDelta_lake_table_sink().getCompression_type());
    }

    @Test
    public void testUnpartitionedTableHasNoPartitionColumns() {
        DeltaLakeTableSink sink = new DeltaLakeTableSink(table("s3://bucket/t", List.of()),
                new TupleDescriptor(new TupleId(0)), SINK_COLUMNS.subList(0, 2), List.of("id"), new SessionVariable(),
                Mockito.mock(CloudConfiguration.class), null);
        TDeltaLakeTableSink thrift = sink.toThrift().getDelta_lake_table_sink();
        assertEquals(List.of("id", "name"), thrift.getData_column_names());
        assertTrue(thrift.getPartition_column_names().isEmpty());
    }

    @Test
    public void testExplain() {
        String explain = sink(table("s3://bucket/t", List.of("dt", "region")), new SessionVariable(), null)
                .getExplainString("  ", TExplainLevel.NORMAL);
        assertTrue(explain.contains("DeltaLake TABLE SINK"), explain);
        assertTrue(explain.contains("TABLE: delta0.db.t"), explain);
        assertTrue(explain.contains("LOCATION: s3://bucket/t"), explain);
        assertFalse(explain.contains("null"), explain);
    }
}
