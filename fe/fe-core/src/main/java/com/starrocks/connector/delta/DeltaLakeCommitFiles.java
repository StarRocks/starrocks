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

import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.thrift.TDeltaLakeColumnStats;
import com.starrocks.thrift.TDeltaLakeDataFile;
import com.starrocks.thrift.TDeltaLakePartitionValue;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.expressions.Literal;
import io.delta.kernel.statistics.DataFileStatistics;
import io.delta.kernel.types.BooleanType;
import io.delta.kernel.types.ByteType;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.DateType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.ShortType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.types.TimestampNTZType;
import io.delta.kernel.utils.DataFileStatus;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

/**
 * Turns the data files the backend sink reports into what Kernel's {@code Transaction.generateAppendActions} takes: the
 * files grouped by partition, each with its partition values as {@link Literal}s and its statistics.
 *
 * <p>The backend reports typed text (see {@code TDeltaLakeDataFile}); Kernel serializes the literals into the log as the
 * Delta protocol requires, and URI-encodes the relative path, so nothing here encodes. A statistic is written only
 * when it is exactly known: a bound that does not parse, or has a type the backend does not report bounds for, is
 * left out, and a reader treats a missing bound as unknown.
 */
public final class DeltaLakeCommitFiles {
    private static final Logger LOG = LogManager.getLogger(DeltaLakeCommitFiles.class);

    /** The files of one partition, with the partition values Kernel needs to generate their actions. */
    public static final class FileGroup {
        private final Map<String, Literal> partitionValues;
        private final List<DataFileStatus> files = new ArrayList<>();

        FileGroup(Map<String, Literal> partitionValues) {
            this.partitionValues = partitionValues;
        }

        public Map<String, Literal> getPartitionValues() {
            return partitionValues;
        }

        public List<DataFileStatus> getFiles() {
            return files;
        }
    }

    private DeltaLakeCommitFiles() {
    }

    /**
     * The path of a reported data file under the table location, as it is stored (not URI-encoded). Refuses a path
     * that could leave the table location, because the files at these paths are deleted when a statement fails.
     */
    static String physicalPath(String tableLocation, String relativePath) {
        if (relativePath == null || relativePath.isEmpty() || relativePath.startsWith("/")
                || relativePath.contains("://") || Arrays.asList(relativePath.split("/")).contains("..")) {
            throw new StarRocksConnectorException("Unexpected Delta Lake data file path '%s'", relativePath);
        }
        String root = tableLocation.endsWith("/") ? tableLocation.substring(0, tableLocation.length() - 1)
                : tableLocation;
        return root + "/" + relativePath;
    }

    /**
     * Groups the reported files by their partition values.
     *
     * @param partitionColumns the table's partition columns, as they are named in the schema
     * @param modificationTime the time recorded as the modification time of every file
     */
    public static List<FileGroup> group(List<TDeltaLakeDataFile> files, StructType schema,
                                        List<String> partitionColumns, long modificationTime) {
        Map<List<String>, FileGroup> groups = new LinkedHashMap<>();
        for (TDeltaLakeDataFile file : files) {
            if (file.getPath() == null || file.getPath().isEmpty()) {
                throw new StarRocksConnectorException("A Delta Lake data file was reported without a path");
            }
            List<String> key = new ArrayList<>();
            Map<String, Literal> values = partitionValues(file, schema, partitionColumns, key);
            FileGroup group = groups.computeIfAbsent(key, k -> new FileGroup(values));
            group.files.add(new DataFileStatus(file.getPath(), file.getFile_size_in_bytes(), modificationTime,
                    statistics(file, schema, partitionColumns)));
        }
        return new ArrayList<>(groups.values());
    }

    /** The partition values of a file as literals keyed by the table's column names; {@code key} gets their texts. */
    static Map<String, Literal> partitionValues(TDeltaLakeDataFile file, StructType schema,
                                                List<String> partitionColumns, List<String> key) {
        Map<String, TDeltaLakePartitionValue> reported = new HashMap<>();
        if (file.getPartition_values() != null) {
            for (TDeltaLakePartitionValue value : file.getPartition_values()) {
                reported.put(value.getName().toLowerCase(Locale.ROOT), value);
            }
        }
        Map<String, Literal> literals = new LinkedHashMap<>();
        for (String column : partitionColumns) {
            TDeltaLakePartitionValue value = reported.get(column.toLowerCase(Locale.ROOT));
            if (value == null) {
                throw new StarRocksConnectorException(
                        "The Delta Lake data file %s has no value for the partition column %s",
                        file.getPath(), column);
            }
            DataType type = fieldOf(schema, column).getDataType();
            boolean isNull = value.isIs_null() || !value.isSetValue();
            key.add(isNull ? null : value.getValue());
            literals.put(column, isNull ? Literal.ofNull(type) : partitionLiteral(type, value.getValue(), column));
        }
        return literals;
    }

    /** The literal of a partition value's text. Throws for a value or a type that cannot be written. */
    static Literal partitionLiteral(DataType type, String text, String column) {
        try {
            if (type instanceof BooleanType) {
                if (!"true".equals(text) && !"false".equals(text)) {
                    throw new IllegalArgumentException("not a boolean");
                }
                return Literal.ofBoolean(Boolean.parseBoolean(text));
            }
            if (type instanceof TimestampNTZType) {
                // Kernel formats the value with the year of the era, so year 0 would be recorded as year 1.
                if (text.startsWith("0000-")) {
                    throw new IllegalArgumentException("year 0 cannot be recorded");
                }
                return Literal.ofTimestampNtz(micros(text));
            }
            Literal literal = literal(type, text);
            if (literal == null) {
                throw new IllegalArgumentException("unsupported partition column type " + type);
            }
            return literal;
        } catch (RuntimeException e) {
            throw new StarRocksConnectorException("Cannot use '%s' as a value of the Delta Lake partition column %s "
                    + "(%s): %s", text, column, type, e.getMessage());
        }
    }

    // Integers, decimals, dates and strings: the types that are both partition values and bounds. Null for others.
    private static Literal literal(DataType type, String text) {
        if (type instanceof StringType) {
            return Literal.ofString(text);
        } else if (type instanceof ByteType) {
            return Literal.ofByte(Byte.parseByte(text));
        } else if (type instanceof ShortType) {
            return Literal.ofShort(Short.parseShort(text));
        } else if (type instanceof IntegerType) {
            return Literal.ofInt(Integer.parseInt(text));
        } else if (type instanceof LongType) {
            return Literal.ofLong(Long.parseLong(text));
        } else if (type instanceof DateType) {
            return Literal.ofDate((int) LocalDate.parse(text).toEpochDay());
        } else if (type instanceof DecimalType decimal) {
            return Literal.ofDecimal(new BigDecimal(text).setScale(decimal.getScale(), RoundingMode.UNNECESSARY),
                    decimal.getPrecision(), decimal.getScale());
        }
        return null;
    }

    // "yyyy-MM-dd HH:mm:ss[.ffffff]", a wall clock that is read as is (TIMESTAMP_NTZ), as microseconds since the epoch.
    private static long micros(String text) {
        Instant instant = LocalDateTime.parse(text.trim().replace(' ', 'T')).toInstant(ZoneOffset.UTC);
        return Math.addExact(Math.multiplyExact(instant.getEpochSecond(), 1_000_000L), instant.getNano() / 1_000);
    }

    /**
     * The statistics of a file: its row count always, and for each top-level data column the backend reported, the
     * null count and the bounds that parse.
     */
    static Optional<DataFileStatistics> statistics(TDeltaLakeDataFile file, StructType schema,
                                                   List<String> partitionColumns) {
        Map<Column, Literal> minValues = new LinkedHashMap<>();
        Map<Column, Literal> maxValues = new LinkedHashMap<>();
        Map<Column, Long> nullCounts = new LinkedHashMap<>();
        if (file.getColumn_stats() != null) {
            for (TDeltaLakeColumnStats stats : file.getColumn_stats()) {
                StructField field = findField(schema, stats.getName());
                if (field == null || !DeltaLakeWriteLayout.isPrimitive(field.getDataType())
                        || partitionColumns.stream().anyMatch(name -> name.equalsIgnoreCase(field.getName()))) {
                    continue;
                }
                Column column = new Column(field.getName());
                if (stats.isSetNull_count()) {
                    nullCounts.put(column, stats.getNull_count());
                }
                putBound(minValues, column, field.getDataType(), stats.isSetMin_value() ? stats.getMin_value() : null);
                putBound(maxValues, column, field.getDataType(), stats.isSetMax_value() ? stats.getMax_value() : null);
            }
        }
        return Optional.of(new DataFileStatistics(file.getRecord_count(), minValues, maxValues, nullCounts,
                Optional.empty()));
    }

    private static void putBound(Map<Column, Literal> bounds, Column column, DataType type, String text) {
        if (text == null) {
            return;
        }
        try {
            // No bound for boolean, float, double, binary or timestamp columns: the backend does not report them.
            Literal literal = literal(type, text);
            if (literal != null) {
                bounds.put(column, literal);
            }
        } catch (RuntimeException e) {
            LOG.warn("Leaving out the unparsable bound '{}' of the Delta Lake column {}", text, column, e);
        }
    }

    private static StructField findField(StructType schema, String name) {
        for (StructField field : schema.fields()) {
            if (field.getName().equalsIgnoreCase(name)) {
                return field;
            }
        }
        return null;
    }

    private static StructField fieldOf(StructType schema, String name) {
        StructField field = findField(schema, name);
        if (field == null) {
            throw new StarRocksConnectorException("The partition column %s is not in the Delta Lake table schema",
                    name);
        }
        return field;
    }
}
