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

package com.starrocks.connector.delta;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.thrift.TDeltaLakeColumnStats;
import com.starrocks.thrift.TDeltaLakeDataFile;
import com.starrocks.thrift.TDeltaLakePartitionValue;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.expressions.Literal;
import io.delta.kernel.statistics.DataFileStatistics;
import io.delta.kernel.types.BooleanType;
import io.delta.kernel.types.ByteType;
import io.delta.kernel.types.DateType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.DoubleType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.ShortType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import io.delta.kernel.types.TimestampNTZType;
import io.delta.kernel.utils.DataFileStatus;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class DeltaLakeCommitFilesTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static final StructType SCHEMA = new StructType()
            .add("id", IntegerType.INTEGER)
            .add("name", StringType.STRING)
            .add("amount", new DecimalType(10, 2))
            .add("score", DoubleType.DOUBLE)
            .add("dt", DateType.DATE)
            .add("region", StringType.STRING);

    private static TDeltaLakePartitionValue value(String name, String text) {
        TDeltaLakePartitionValue value = new TDeltaLakePartitionValue();
        value.setName(name);
        value.setIs_null(text == null);
        if (text != null) {
            value.setValue(text);
        }
        return value;
    }

    private static TDeltaLakeColumnStats stats(String name, Long nullCount, String min, String max) {
        TDeltaLakeColumnStats stats = new TDeltaLakeColumnStats();
        stats.setName(name);
        if (nullCount != null) {
            stats.setNull_count(nullCount);
        }
        if (min != null) {
            stats.setMin_value(min);
        }
        if (max != null) {
            stats.setMax_value(max);
        }
        return stats;
    }

    private static TDeltaLakeDataFile file(String path, long rows, List<TDeltaLakePartitionValue> partitions,
                                           List<TDeltaLakeColumnStats> columnStats) {
        TDeltaLakeDataFile file = new TDeltaLakeDataFile();
        file.setPath(path);
        file.setFile_size_in_bytes(1000 + rows);
        file.setRecord_count(rows);
        if (partitions != null) {
            file.setPartition_values(partitions);
        }
        if (columnStats != null) {
            file.setColumn_stats(columnStats);
        }
        return file;
    }

    @Test
    public void testFilesAreGroupedByPartitionValues() {
        List<TDeltaLakeDataFile> files = List.of(
                file("dt=2024-01-02/region=eu/a.parquet", 3,
                        List.of(value("dt", "2024-01-02"), value("region", "eu")), null),
                file("dt=2024-01-02/region=eu/b.parquet", 4,
                        List.of(value("dt", "2024-01-02"), value("region", "eu")), null),
                file("dt=2024-01-03/region=__HIVE_DEFAULT_PARTITION__/c.parquet", 5,
                        List.of(value("dt", "2024-01-03"), value("region", null)), null),
                // an empty string is reported as null: the same partition as the file above
                file("dt=2024-01-03/region=__HIVE_DEFAULT_PARTITION__/d.parquet", 6,
                        List.of(value("DT", "2024-01-03"), value("region", null)), null));

        List<DeltaLakeCommitFiles.FileGroup> groups = DeltaLakeCommitFiles.group(files, SCHEMA,
                List.of("dt", "region"), 1234L);
        assertEquals(2, groups.size());

        DeltaLakeCommitFiles.FileGroup first = groups.get(0);
        assertEquals(2, first.getFiles().size());
        assertEquals((int) java.time.LocalDate.of(2024, 1, 2).toEpochDay(),
                first.getPartitionValues().get("dt").getValue());
        assertEquals("eu", first.getPartitionValues().get("region").getValue());
        DataFileStatus status = first.getFiles().get(0);
        assertEquals("dt=2024-01-02/region=eu/a.parquet", status.getPath());
        assertEquals(1003L, status.getSize());
        assertEquals(1234L, status.getModificationTime());
        assertEquals(3L, status.getStatistics().get().getNumRecords());

        DeltaLakeCommitFiles.FileGroup second = groups.get(1);
        assertEquals(2, second.getFiles().size());
        assertNull(second.getPartitionValues().get("region").getValue());
        assertEquals(StringType.STRING, second.getPartitionValues().get("region").getDataType());
    }

    @Test
    public void testUnpartitionedFilesFormOneGroup() {
        List<DeltaLakeCommitFiles.FileGroup> groups = DeltaLakeCommitFiles.group(
                List.of(file("a.parquet", 1, null, null), file("b.parquet", 2, null, null)), SCHEMA, List.of(), 1L);
        assertEquals(1, groups.size());
        assertTrue(groups.get(0).getPartitionValues().isEmpty());
        assertEquals(2, groups.get(0).getFiles().size());
    }

    @Test
    public void testPathIsHandedToKernelAsReportedAndNotEncoded() {
        // Kernel makes the relative path of the add action a URI path: the space and the percent sign are encoded
        // there, so that the log holds a%20b and 100%25. See DeltaLakeCommitterTest for the log entry.
        List<DeltaLakeCommitFiles.FileGroup> groups = DeltaLakeCommitFiles.group(
                List.of(file("region=a b/100%25.parquet", 1, List.of(value("region", "a b")), null)), SCHEMA,
                List.of("region"), 1L);
        assertEquals("region=a b/100%25.parquet", groups.get(0).getFiles().get(0).getPath());
    }

    @Test
    public void testPartitionLiteralsByType() {
        assertEquals(7, DeltaLakeCommitFiles.partitionLiteral(IntegerType.INTEGER, "7", "c").getValue());
        assertEquals(-7L, DeltaLakeCommitFiles.partitionLiteral(LongType.LONG, "-7", "c").getValue());
        assertEquals((short) 5, DeltaLakeCommitFiles.partitionLiteral(ShortType.SHORT, "5", "c").getValue());
        assertEquals((byte) 5, DeltaLakeCommitFiles.partitionLiteral(ByteType.BYTE, "5", "c").getValue());
        assertEquals(true, DeltaLakeCommitFiles.partitionLiteral(BooleanType.BOOLEAN, "true", "c").getValue());
        assertEquals("a=b", DeltaLakeCommitFiles.partitionLiteral(StringType.STRING, "a=b", "c").getValue());
        assertEquals(19724, DeltaLakeCommitFiles.partitionLiteral(DateType.DATE, "2024-01-02", "c").getValue());
        assertEquals(new BigDecimal("12.50"),
                DeltaLakeCommitFiles.partitionLiteral(new DecimalType(5, 2), "12.50", "c").getValue());
        assertEquals(1704164645123456L, DeltaLakeCommitFiles.partitionLiteral(TimestampNTZType.TIMESTAMP_NTZ,
                "2024-01-02 03:04:05.123456", "c").getValue());
        assertEquals(1704164645000000L, DeltaLakeCommitFiles.partitionLiteral(TimestampNTZType.TIMESTAMP_NTZ,
                "2024-01-02 03:04:05", "c").getValue());
    }

    @Test
    public void testPartitionValuesThatCannotBeWrittenFailTheCommit() {
        for (String text : new String[] {"seven", "", "7.5"}) {
            StarRocksConnectorException e = assertThrows(StarRocksConnectorException.class,
                    () -> DeltaLakeCommitFiles.partitionLiteral(IntegerType.INTEGER, text, "id"));
            assertTrue(e.getMessage().contains("partition column id"), e.getMessage());
        }
        assertThrows(StarRocksConnectorException.class,
                () -> DeltaLakeCommitFiles.partitionLiteral(BooleanType.BOOLEAN, "yes", "c"));
        assertThrows(StarRocksConnectorException.class,
                () -> DeltaLakeCommitFiles.partitionLiteral(DateType.DATE, "01/02/2024", "c"));
        // a decimal text that does not have the column's scale is not rounded
        assertThrows(StarRocksConnectorException.class,
                () -> DeltaLakeCommitFiles.partitionLiteral(new DecimalType(5, 2), "12.505", "c"));
        // the types the sink does not partition by
        assertThrows(StarRocksConnectorException.class,
                () -> DeltaLakeCommitFiles.partitionLiteral(DoubleType.DOUBLE, "1.5", "c"));
    }

    @Test
    public void testFileWithoutAPartitionValueOrPathIsRejected() {
        StarRocksConnectorException missing = assertThrows(StarRocksConnectorException.class,
                () -> DeltaLakeCommitFiles.group(List.of(file("a.parquet", 1, List.of(value("dt", "2024-01-02")), null)),
                        SCHEMA, List.of("dt", "region"), 1L));
        assertTrue(missing.getMessage().contains("region"));
        assertThrows(StarRocksConnectorException.class,
                () -> DeltaLakeCommitFiles.group(List.of(file("", 1, null, null)), SCHEMA, List.of(), 1L));
    }

    private static JsonNode statsJson(TDeltaLakeDataFile file, List<String> partitions) throws Exception {
        DataFileStatistics statistics = DeltaLakeCommitFiles.statistics(file, SCHEMA, partitions).get();
        return MAPPER.readTree(statistics.serializeAsJson(SCHEMA));
    }

    @Test
    public void testStatisticsCarryRowCountNullCountsAndBounds() throws Exception {
        TDeltaLakeDataFile file = file("a.parquet", 3, null, List.of(
                stats("id", 1L, "-5", "42"),
                stats("amount", 0L, "1.50", "99.99"),
                stats("dt", 0L, "2024-01-01", "2024-02-01"),
                // a string longer than the bound limit: the backend reports no max
                stats("name", 2L, "abc", null),
                // a double has a null count and no bounds
                stats("score", 1L, null, null)));
        JsonNode json = statsJson(file, List.of());

        assertEquals(3, json.get("numRecords").asInt());
        assertEquals(1, json.get("nullCount").get("id").asInt());
        assertEquals(2, json.get("nullCount").get("name").asInt());
        assertEquals(1, json.get("nullCount").get("score").asInt());
        assertEquals(-5, json.get("minValues").get("id").asInt());
        assertEquals(42, json.get("maxValues").get("id").asInt());
        assertEquals(0, new BigDecimal("1.50").compareTo(new BigDecimal(json.get("minValues").get("amount").asText())));
        assertEquals(0, new BigDecimal("99.99").compareTo(
                new BigDecimal(json.get("maxValues").get("amount").asText())));
        assertEquals("2024-01-01", json.get("minValues").get("dt").asText());
        assertEquals("2024-02-01", json.get("maxValues").get("dt").asText());
        assertEquals("abc", json.get("minValues").get("name").asText());
        assertFalse(json.get("maxValues").has("name"));
        assertFalse(json.get("minValues").has("score"));
        assertFalse(json.get("maxValues").has("score"));
    }

    @Test
    public void testStatisticsLeaveOutWhatIsNotExactlyKnown() throws Exception {
        TDeltaLakeDataFile file = file("a.parquet", 2, List.of(value("region", "eu")), List.of(
                stats("id", 0L, "not a number", "7"),
                // partition columns and columns that are not in the table have no statistics
                stats("region", 0L, "eu", "eu"),
                stats("gone", 0L, "1", "2"),
                // a decimal bound that does not have the column's scale is dropped, not rounded
                stats("amount", 0L, "1.505", "2.00")));
        JsonNode json = statsJson(file, List.of("region"));

        assertEquals(2, json.get("numRecords").asInt());
        assertFalse(json.get("minValues").has("id"));
        assertEquals(7, json.get("maxValues").get("id").asInt());
        assertFalse(json.get("nullCount").has("region"));
        assertFalse(json.get("nullCount").has("gone"));
        assertFalse(json.get("minValues").has("amount"));
        assertTrue(json.get("maxValues").has("amount"));
    }

    @Test
    public void testStatisticsWithoutColumnStatsHaveTheRowCount() throws Exception {
        List<Column> none = new ArrayList<>();
        DataFileStatistics statistics = DeltaLakeCommitFiles.statistics(file("a.parquet", 9, null, null), SCHEMA,
                List.of()).get();
        assertEquals(9L, statistics.getNumRecords());
        assertEquals(none, new ArrayList<>(statistics.getMinValues().keySet()));
        assertEquals(none, new ArrayList<>(statistics.getNullCount().keySet()));
        assertEquals(Literal.ofLong(1).getValue(), 1L);
    }

    @Test
    public void testPhysicalPathIsUnderTheTableLocation() {
        assertEquals("s3://bucket/t/dt=2024-01-02/a.parquet",
                DeltaLakeCommitFiles.physicalPath("s3://bucket/t", "dt=2024-01-02/a.parquet"));
        assertEquals("s3://bucket/t/a%3Ab/a.parquet", DeltaLakeCommitFiles.physicalPath("s3://bucket/t/", "a%3Ab/a.parquet"));
        for (String path : new String[] {null, "", "/etc/passwd", "../other/a.parquet", "a/../../b.parquet",
                "s3://elsewhere/a.parquet"}) {
            assertThrows(StarRocksConnectorException.class, () -> DeltaLakeCommitFiles.physicalPath("s3://bucket/t", path),
                    String.valueOf(path));
        }
    }
    @Test
    public void testYearZeroTimestampNtzPartitionValueIsRefused() {
        // Kernel records year 0 as year 1, so the value would read back changed.
        assertThrows(StarRocksConnectorException.class, () -> DeltaLakeCommitFiles.partitionLiteral(
                TimestampNTZType.TIMESTAMP_NTZ, "0000-01-01 00:00:00", "ts"));
        assertEquals(-62135596800000000L, DeltaLakeCommitFiles.partitionLiteral(
                TimestampNTZType.TIMESTAMP_NTZ, "0001-01-01 00:00:00", "ts").getValue());
    }
}
