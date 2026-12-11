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

import com.google.common.base.Preconditions;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.DeltaLakePartitionKey;
import com.starrocks.catalog.DeltaLakeTable;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.ast.expression.LiteralExprFactory;
import com.starrocks.sql.ast.expression.NullLiteral;
import com.starrocks.type.Type;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.types.TimestampType;

import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * The partition values and paths of the files of one Delta Lake scan, read as the Delta protocol writes them in
 * {@code add.partitionValues} and {@code add.path}.
 */
final class DeltaScanFiles {
    private static final DateTimeFormatter WALL_CLOCK = DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss.SSSSSS");

    private final DeltaLakeTable table;
    // Per partition column: whether it is a TIMESTAMP (an instant, not NTZ) column; null when there is none.
    private final boolean[] instantPartitionColumns;
    // The session zone, captured here: scan ranges can be produced later on a thread without a ConnectContext.
    private final ZoneId sessionZone;

    DeltaScanFiles(DeltaLakeTable table) {
        this.table = table;
        this.instantPartitionColumns = instantPartitionColumns(table);
        this.sessionZone = instantPartitionColumns == null ? null : TimeUtils.getTimeZone().toZoneId();
    }

    /** The partition key of a file, from its {@code add.partitionValues}. */
    PartitionKey partitionKey(FileScanTask fileScanTask) throws AnalysisException {
        List<String> partitionValues = new ArrayList<>();
        List<String> partitionColumnNames = table.getPartitionColumnNames();
        for (int i = 0; i < partitionColumnNames.size(); i++) {
            String column = partitionColumnNames.get(i);
            String value = fileScanTask.getPartitionValues().get(column);
            if (instantPartitionColumns != null && instantPartitionColumns[i]) {
                value = toSessionWallClock(value, sessionZone, column);
            }
            partitionValues.add(value);
        }
        return partitionKeyFromLog(partitionValues, table.getPartitionColumns());
    }

    /**
     * Decodes {@code add.path}, a URI path: only %-escapes are decoded and a '+' stays literal. Spark writes the
     * partition value 'a+b' as the directory {@code p=a+b}; {@code URLDecoder} alone would turn it into 'a b'.
     */
    static String decodePath(String path) {
        return URLDecoder.decode(path.replace("+", "%2B"), StandardCharsets.UTF_8);
    }

    /**
     * The partition key of raw {@code add.partitionValues}, where a NULL value is null or "" (the protocol treats
     * both as NULL) and any other string, including 'null', is a value. Partition names keep "null" as their NULL
     * marker, so they still go through {@code DeltaLakePartitionTraits.createPartitionKey}.
     */
    static PartitionKey partitionKeyFromLog(List<String> values, List<Column> columns) throws AnalysisException {
        Preconditions.checkState(values.size() == columns.size(),
                "columns size is %s, but values size is %s", columns.size(), values.size());
        PartitionKey partitionKey = new DeltaLakePartitionKey();
        for (int i = 0; i < values.size(); i++) {
            String rawValue = values.get(i);
            Type type = columns.get(i).getType();
            LiteralExpr exprValue;
            if (rawValue == null || rawValue.isEmpty()) {
                partitionKey.setNullPartitionValue(DeltaLakeTable.PARTITION_NULL_VALUE);
                exprValue = NullLiteral.create(type);
            } else {
                exprValue = LiteralExprFactory.create(rawValue, type);
            }
            partitionKey.pushColumn(exprValue, type.getPrimitiveType());
        }
        return partitionKey;
    }

    /**
     * A TIMESTAMP partition value is either the standard form {@code yyyy-MM-dd HH:mm:ss[.ffffff]}, which Delta-Spark
     * casts in the session zone and so reads as the same wall clock in every session, or an ISO-8601 instant
     * ({@code ...T...Z}, as Databricks writes it). The latter is returned as its wall clock in the session zone,
     * like a TIMESTAMP data column; any other value is returned unchanged.
     */
    static String toSessionWallClock(String value, ZoneId zone, String column) {
        if (value == null || value.indexOf('T') < 0) {
            return value;
        }
        Instant instant = parseInstant(value);
        if (instant == null) {
            // not an instant: keep it, Delta Kernel falls back to the standard form for it as well
            return value;
        }
        LocalDateTime local = LocalDateTime.ofInstant(instant, zone);
        if (local.getYear() < 0 || local.getYear() > 9999) {
            throw new StarRocksConnectorException("The value '%s' of TIMESTAMP partition column %s is %s in time zone"
                    + " %s, outside the DATETIME range 0000-01-01 to 9999-12-31", value, column, local, zone);
        }
        return local.format(WALL_CLOCK);
    }

    /** The instant of an ISO-8601 TIMESTAMP partition value, or null for the standard form. */
    static Instant parseInstant(String value) {
        if (value.indexOf('T') < 0) {
            return null;
        }
        try {
            // ISO_INSTANT accepts any offset (...Z, ...+02:00) since JDK 12
            return Instant.parse(value);
        } catch (DateTimeException e) {
            return null;
        }
    }

    private static boolean[] instantPartitionColumns(DeltaLakeTable table) {
        List<String> partitionColumnNames = table.getPartitionColumnNames();
        if (partitionColumnNames.isEmpty()) {
            return null;
        }
        StructType schema = table.getDeltaMetadata().getSchema();
        if (schema == null) {
            return null;
        }
        // Delta Kernel lower-cases partition column names; the schema keeps their case.
        Map<String, DataType> types = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        for (StructField field : schema.fields()) {
            types.put(field.getName(), field.getDataType());
        }
        boolean[] result = new boolean[partitionColumnNames.size()];
        boolean any = false;
        for (int i = 0; i < result.length; i++) {
            result[i] = types.get(partitionColumnNames.get(i)) instanceof TimestampType;
            any |= result[i];
        }
        return any ? result : null;
    }
}
