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

import com.starrocks.catalog.Column;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.Table;
import com.starrocks.common.AnalysisException;
import com.starrocks.connector.PartitionUtil;
import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.ast.expression.LiteralExprFactory;
import com.starrocks.sql.ast.expression.NullLiteral;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.ast.expression.VarBinaryLiteral;
import com.starrocks.type.IntegerType;
import com.starrocks.type.StringType;
import com.starrocks.type.Type;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.transforms.Transform;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.ByteBuffers;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Per-data-file shuffle key of Iceberg UPDATE / MERGE INTO, filled by the scan like {@code _file}: every row of one
 * file gets the same key, so all deletes of the file reach one sink driver, unless a salt spreads its segments.
 */
public final class IcebergFileShuffleKey {
    public static final String FILE_SPEC_ID = "$file_spec_id";
    public static final String FILE_PARTITION_VALUE_PREFIX = "$file_partition_value_";
    public static final String FILE_OLD_PARTITION_KEY = "$file_old_partition_key";

    private final IcebergTable table;
    private final List<KeyField> keyFields;

    // one per scan: the key fields depend on the table only
    public IcebergFileShuffleKey(IcebergTable table) {
        this.table = table;
        this.keyFields = keyFields(table);
    }

    public static boolean isFileShuffleKeyColumn(String name, Schema schema) {
        return isFileShuffleKeyName(name) && schema.caseInsensitiveFindField(name) == null;
    }

    public static boolean isFileShuffleKeyName(String name) {
        return name.equalsIgnoreCase(FILE_SPEC_ID) || name.equalsIgnoreCase(FILE_OLD_PARTITION_KEY)
                || name.toLowerCase().startsWith(FILE_PARTITION_VALUE_PREFIX);
    }

    /**
     * Key columns an UPDATE / MERGE INTO reads, empty if it does not shuffle by data file. A partitioned table does
     * with salt buckets, or 0 for the planner to decide them: without them the key spreads a partition no more than the
     * partition shuffle does. Nor does one that has a column named like the key.
     */
    public static List<Column> buildRowDeltaKeyColumns(IcebergTable table, SessionVariable sessionVariable) {
        boolean shuffleByFile = table.isPartitioned() && sessionVariable.getIcebergRowDeltaSaltBuckets() != 1
                && table.getNativeTable().schema().columns().stream().noneMatch(field -> isFileShuffleKeyName(field.name()));
        return shuffleByFile ? buildKeyColumns(table) : List.of();
    }

    /**
     * Key columns of the current spec. A partition value column has the type the insert side computes for the
     * field ({@code IcebergSinkShuffleSpec.buildPartitionTransformShuffleColumns}), so both sides hash alike.
     */
    public static List<Column> buildKeyColumns(IcebergTable table) {
        List<Column> columns = new ArrayList<>();
        columns.add(new Column(FILE_SPEC_ID, IntegerType.INT, true));
        for (KeyField keyField : keyFields(table)) {
            columns.add(new Column(FILE_PARTITION_VALUE_PREFIX + keyField.index, keyField.type, true));
        }
        columns.add(new Column(FILE_OLD_PARTITION_KEY, StringType.STRING, true));
        Schema schema = table.getNativeTable().schema();
        for (Column column : columns) {
            if (schema.caseInsensitiveFindField(column.getName()) != null) {
                throw new SemanticException("Column name %s of Iceberg table %s is reserved for UPDATE and MERGE INTO",
                        column.getName(), table.getName());
            }
        }
        return columns;
    }

    /**
     * Key values of one data file. A file of an older spec gets NULL partition values and its own partition path (its
     * file path if that spec is unpartitioned), which tells it apart from a current-spec file whose values are NULL.
     */
    public Map<String, LiteralExpr> buildKeyValues(ContentFile<?> file) throws AnalysisException {
        org.apache.iceberg.Table nativeTable = table.getNativeTable();
        boolean currentSpec = file.specId() == nativeTable.spec().specId();
        StructLike partition = file.partition();

        Map<String, LiteralExpr> values = new LinkedHashMap<>();
        values.put(FILE_SPEC_ID, LiteralExprFactory.create(String.valueOf(file.specId()), IntegerType.INT));
        for (KeyField keyField : keyFields) {
            Object partitionValue = currentSpec ? partitionValue(partition, keyField) : null;
            values.put(FILE_PARTITION_VALUE_PREFIX + keyField.index,
                    partitionValue == null ? NullLiteral.create(keyField.type) : toLiteral(keyField, partitionValue));
        }
        LiteralExpr oldPartitionKey = NullLiteral.create(StringType.STRING);
        if (!currentSpec) {
            // the files of an older unpartitioned spec would all share one key, so each is keyed by its path instead
            PartitionSpec fileSpec = nativeTable.specs().get(file.specId());
            oldPartitionKey = new StringLiteral(
                    fileSpec.isUnpartitioned() ? file.location() : fileSpec.partitionToPath(partition));
        }
        values.put(FILE_OLD_PARTITION_KEY, oldPartitionKey);
        return values;
    }

    // a file cached before an int -> long or float -> double promotion still holds the narrow value
    private static Object partitionValue(StructLike partition, KeyField keyField) {
        Object value = partition.get(keyField.index, Object.class);
        if (value instanceof Integer number && keyField.javaClass == Long.class) {
            return number.longValue();
        }
        if (value instanceof Float number && keyField.javaClass == Double.class) {
            return number.doubleValue();
        }
        return value;
    }

    private static LiteralExpr toLiteral(KeyField keyField, Object partitionValue) throws AnalysisException {
        switch (keyField.transform) {
            case YEAR:
            case MONTH:
            case DAY:
            case HOUR:
            case BUCKET:
                return LiteralExprFactory.create(String.valueOf(partitionValue), keyField.type);
            default:
                // identity or truncate: the value has the source column's type
                org.apache.iceberg.types.Type sourceType = keyField.sourceType;
                if (sourceType.typeId() == org.apache.iceberg.types.Type.TypeID.BINARY) {
                    // the human string of a binary value is base64, which a VARBINARY literal would keep as text
                    return new VarBinaryLiteral(ByteBuffers.toByteArray((ByteBuffer) partitionValue));
                }
                String humanString;
                if (sourceType.equals(Types.TimestampType.withZone())) {
                    humanString = IcebergUtil.timestampTzPartitionValueToLocalString((Long) partitionValue);
                } else {
                    // partitionValue was read as this transform's result class
                    @SuppressWarnings("unchecked")
                    Transform<?, Object> transform = (Transform<?, Object>) keyField.field.transform();
                    humanString = transform.toHumanString(sourceType, partitionValue);
                }
                return PartitionUtil.createPartitionKey(List.of(humanString),
                        List.of(new Column(keyField.field.name(), keyField.type, true)), Table.TableType.ICEBERG)
                        .getKeys().get(0);
        }
    }

    // Out of the key on both sides: a dropped source, a type StarRocks cannot read (fixed maps to an unknown type),
    // and TIME, which has no literal (IcebergConnectorScanRangeSource reads a TIME partition column from the file)
    public static boolean skipsSourceColumn(Column sourceColumn) {
        return sourceColumn == null || sourceColumn.getType().isUnknown() || sourceColumn.getType().isTime();
    }

    // The fields of the current spec in the key: the same ones the insert side shuffles on
    private static List<KeyField> keyFields(IcebergTable table) {
        org.apache.iceberg.Table nativeTable = table.getNativeTable();
        PartitionSpec spec = nativeTable.spec();
        org.apache.iceberg.Schema schema = nativeTable.schema();
        List<KeyField> keyFields = new ArrayList<>();
        for (int i = 0; i < spec.fields().size(); i++) {
            PartitionField field = spec.fields().get(i);
            IcebergPartitionTransform transform = IcebergPartitionTransform.fromString(field.transform().toString());
            // a V1 void field whose source column was dropped has no source column name
            String sourceName = schema.findColumnName(field.sourceId());
            Column sourceColumn = sourceName == null ? null : table.getColumn(sourceName);
            if (transform == IcebergPartitionTransform.UNKNOWN || skipsSourceColumn(sourceColumn)) {
                continue;
            }
            Type type = switch (transform) {
                case YEAR, MONTH, DAY, HOUR -> IntegerType.BIGINT;
                case BUCKET -> IntegerType.INT;
                default -> sourceColumn.getType();
            };
            org.apache.iceberg.types.Type sourceType = schema.findType(field.sourceId());
            Class<?> javaClass = field.transform().getResultType(sourceType).typeId().javaClass();
            keyFields.add(new KeyField(i, field, transform, sourceType, javaClass, type));
        }
        return keyFields;
    }

    // javaClass: the class a partition tuple returns the field's value as (ByteBuffer for binary)
    private record KeyField(int index, PartitionField field, IcebergPartitionTransform transform,
                            org.apache.iceberg.types.Type sourceType, Class<?> javaClass, Type type) {
    }
}
