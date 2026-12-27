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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.connector.CatalogConnector;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.credential.CloudConfiguration;
import com.starrocks.credential.CloudConfigurationFactory;
import com.starrocks.credential.CloudType;
import com.starrocks.planner.SlotDescriptor;
import com.starrocks.qe.SessionVariable;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.thrift.TCompressionType;
import com.starrocks.thrift.TExprMinMaxValue;
import com.starrocks.thrift.TExprNodeType;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.GenericManifestFile;
import org.apache.iceberg.InternalData;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.LocationUtil;
import org.apache.iceberg.util.PropertyUtil;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.zone.ZoneOffsetTransition;
import java.time.zone.ZoneRules;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import static com.starrocks.sql.ast.OutFileClause.PARQUET_COMPRESSION_TYPE_MAP;

public final class IcebergUtil {
    private static final Logger LOG = LogManager.getLogger(IcebergUtil.class);

    // Fallback target file size when neither the Iceberg table property
    // `write.target-file-size-bytes` nor the session variable
    // `connector_sink_target_max_file_size` is set. Kept at 1 GiB to preserve
    // StarRocks' historical default; Iceberg's own default is 512 MiB.
    static final long DEFAULT_TARGET_FILE_SIZE_BYTES = 1024L * 1024 * 1024;

    // Iceberg 1.12.0 does not export these TableProperties constants yet.
    public static final String PARQUET_COLUMN_COMPRESSION_CODEC_PREFIX =
            "write.parquet.compression-codec.column.";
    public static final String PARQUET_COLUMN_COMPRESSION_LEVEL_PREFIX =
            "write.parquet.compression-level.column.";

    /** Returns an explicitly configured positive Parquet writer size, or null when absent. */
    public static Integer getPositiveIntProperty(Map<String, String> properties, String key) {
        String value = properties.get(key);
        if (value == null) {
            return null;
        }
        try {
            int size = Integer.parseInt(value);
            Preconditions.checkArgument(size > 0, "%s must be a positive 32-bit byte count: %s", key, value);
            return size;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(key + " must be a positive 32-bit byte count: " + value, e);
        }
    }

    /** Returns the configured data-file Parquet compression level, or null when absent. */
    public static Integer getParquetCompressionLevel(Map<String, String> properties, String codec) {
        String value = properties.get(TableProperties.PARQUET_COMPRESSION_LEVEL);
        if (value == null) {
            return null;
        }
        return parseParquetCompressionLevel(TableProperties.PARQUET_COMPRESSION_LEVEL, value, codec);
    }

    /**
     * True when {@code properties} contains any Iceberg per-column Parquet compression keys.
     * Callers should only resolve {@code Table.schema()} when this is true, so mocks and
     * tables whose {@code ops} are unset do not NPE on {@code schema()}.
     */
    public static boolean hasParquetColumnCompressionProperties(Map<String, String> properties) {
        if (properties == null || properties.isEmpty()) {
            return false;
        }
        for (String key : properties.keySet()) {
            if (key != null && (key.startsWith(PARQUET_COLUMN_COMPRESSION_CODEC_PREFIX)
                    || key.startsWith(PARQUET_COLUMN_COMPRESSION_LEVEL_PREFIX))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Per-column Iceberg codec overrides keyed by the Parquet leaf path StarRocks writes.
     * Unknown or non-primitive names are skipped with a warning, matching Iceberg's writer.
     */
    public static Map<String, TCompressionType> getParquetColumnCompressionCodecs(Map<String, String> properties) {
        return getParquetColumnCompressionCodecs(properties, null);
    }

    public static Map<String, TCompressionType> getParquetColumnCompressionCodecs(Map<String, String> properties,
                                                                                  Schema schema) {
        Map<String, TCompressionType> result = new HashMap<>();
        if (properties == null || properties.isEmpty()) {
            return result;
        }
        for (Map.Entry<String, String> entry :
                PropertyUtil.propertiesWithPrefix(properties, PARQUET_COLUMN_COMPRESSION_CODEC_PREFIX).entrySet()) {
            String column = entry.getKey();
            String parquetPath = parquetPathForColumnOverride(schema, column, "compression");
            if (parquetPath == null) {
                continue;
            }
            String value = entry.getValue();
            TCompressionType codec = value == null ? null
                    : PARQUET_COMPRESSION_TYPE_MAP.get(value.toLowerCase(Locale.ROOT));
            Preconditions.checkArgument(codec != null && codec != TCompressionType.ZLIB,
                    "write.parquet.compression-codec.column.%s has unsupported codec: %s", column, value);
            result.put(parquetPath, codec);
        }
        return result;
    }

    /**
     * Per-column Iceberg compression-level overrides after Iceberg's codec/level fallback:
     * if a column overrides the codec but not the level, apply table-wide
     * {@code write.parquet.compression-level} only when that codec equals the table codec;
     * otherwise leave the column level unset so the overriding codec's default is used.
     */
    public static Map<String, Integer> getParquetColumnCompressionLevels(Map<String, String> properties,
                                                                         String tableCodec, Integer tableLevel) {
        return getParquetColumnCompressionLevels(properties, tableCodec, tableLevel, null);
    }

    public static Map<String, Integer> getParquetColumnCompressionLevels(Map<String, String> properties,
                                                                         String tableCodec, Integer tableLevel,
                                                                         Schema schema) {
        Map<String, Integer> result = new HashMap<>();
        if (properties == null || properties.isEmpty()) {
            return result;
        }
        Map<String, TCompressionType> columnCodecs = getParquetColumnCompressionCodecs(properties, schema);
        TCompressionType tableCompression = tableCodec == null ? null
                : PARQUET_COMPRESSION_TYPE_MAP.get(tableCodec.toLowerCase(Locale.ROOT));
        for (Map.Entry<String, String> entry :
                PropertyUtil.propertiesWithPrefix(properties, PARQUET_COLUMN_COMPRESSION_LEVEL_PREFIX).entrySet()) {
            String column = entry.getKey();
            String parquetPath = parquetPathForColumnOverride(schema, column, "compression");
            if (parquetPath == null) {
                continue;
            }
            TCompressionType effective = columnCodecs.getOrDefault(parquetPath, tableCompression);
            String effectiveCodecName = effective != null ? parquetCompressionCodecName(effective) : tableCodec;
            result.put(parquetPath, parseParquetCompressionLevel(
                    PARQUET_COLUMN_COMPRESSION_LEVEL_PREFIX + column, entry.getValue(), effectiveCodecName));
        }
        if (tableLevel == null || tableCompression == null) {
            return result;
        }
        for (Map.Entry<String, TCompressionType> entry : columnCodecs.entrySet()) {
            if (result.containsKey(entry.getKey())) {
                continue;
            }
            if (entry.getValue() == tableCompression) {
                result.put(entry.getKey(), tableLevel);
            }
        }
        return result;
    }

    /** Returns an explicit Iceberg Parquet data-page version, or null when absent. */
    public static String getParquetDataPageVersion(Map<String, String> properties) {
        String value = properties.get("write.parquet.page-version");
        if (value == null) {
            return null;
        }
        Preconditions.checkArgument("v1".equalsIgnoreCase(value) || "v2".equalsIgnoreCase(value),
                "write.parquet.page-version must be v1 or v2: %s", value);
        return value.toLowerCase(Locale.ROOT);
    }

    private static int parseParquetCompressionLevel(String property, String value, String codec) {
        final int level;
        try {
            level = Integer.parseInt(value);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(property + " must be an integer: " + value, e);
        }
        String normalized = codec == null ? "" : codec.toLowerCase(Locale.ROOT);
        boolean supported;
        switch (normalized) {
            case "zstd":
                supported = level >= -131072 && level <= 22;
                break;
            case "gzip":
                supported = level >= -1 && level <= 9;
                break;
            case "brotli":
                supported = level >= 0 && level <= 11;
                break;
            default:
                throw new IllegalArgumentException(property + " is unsupported for codec " + codec);
        }
        Preconditions.checkArgument(supported, "%s %s is invalid for codec %s", property, value, codec);
        return level;
    }

    /**
     * Maps an Iceberg column name ({@code items.element}, {@code attrs.value}) to the Parquet
     * leaf path StarRocks writes ({@code items.list.element}, {@code attrs.key_value.value}).
     * Returns null when the name is empty, unknown, or not a primitive leaf.
     */
    @VisibleForTesting
    public static String parquetPathForIcebergColumn(Schema schema, String icebergColumn) {
        if (icebergColumn == null || icebergColumn.isEmpty()) {
            return null;
        }
        if (schema == null) {
            return icebergColumn;
        }
        Map<String, String> paths = new HashMap<>();
        collectParquetLeafPaths(schema.asStruct(), "", "", paths);
        return paths.get(icebergColumn);
    }

    private static String parquetPathForColumnOverride(Schema schema, String column, String kind) {
        if (column == null || column.isEmpty()) {
            return null;
        }
        String parquetPath = parquetPathForIcebergColumn(schema, column);
        if (parquetPath == null) {
            LOG.warn("Skipping per-column Parquet {} config for missing or non-primitive field: {}", kind, column);
        }
        return parquetPath;
    }

    private static void collectParquetLeafPaths(Types.StructType struct, String icebergPrefix, String parquetPrefix,
                                                Map<String, String> paths) {
        for (Types.NestedField field : struct.fields()) {
            String icebergPath = icebergPrefix.isEmpty() ? field.name() : icebergPrefix + "." + field.name();
            String parquetPath = parquetPrefix.isEmpty() ? field.name() : parquetPrefix + "." + field.name();
            collectParquetLeafPaths(field.type(), icebergPath, parquetPath, paths);
        }
    }

    private static void collectParquetLeafPaths(Type type, String icebergPath, String parquetPath,
                                                Map<String, String> paths) {
        if (type.isPrimitiveType()) {
            paths.put(icebergPath, parquetPath);
            return;
        }
        if (type.isStructType()) {
            collectParquetLeafPaths(type.asStructType(), icebergPath, parquetPath, paths);
            return;
        }
        if (type.isListType()) {
            Types.ListType list = type.asListType();
            String elementName = list.fields().get(0).name();
            collectParquetLeafPaths(list.elementType(), icebergPath + "." + elementName,
                    parquetPath + ".list." + elementName, paths);
            return;
        }
        if (type.isMapType()) {
            Types.MapType map = type.asMapType();
            collectParquetLeafPaths(map.keyType(), icebergPath + "." + map.fields().get(0).name(),
                    parquetPath + ".key_value.key", paths);
            collectParquetLeafPaths(map.valueType(), icebergPath + "." + map.fields().get(1).name(),
                    parquetPath + ".key_value.value", paths);
        }
    }

    private static String parquetCompressionCodecName(TCompressionType codec) {
        switch (codec) {
            case SNAPPY:
                return "snappy";
            case GZIP:
                return "gzip";
            case BROTLI:
                return "brotli";
            case ZSTD:
                return "zstd";
            case LZ4:
                return "lz4";
            case NO_COMPRESSION:
                return "uncompressed";
            case ZLIB:
                return "zlib";
            default:
                return codec.name().toLowerCase(Locale.ROOT);
        }
    }

    // Iceberg 1.12.0 has no TableProperties constant for this prefix; keep the Iceberg string.
    public static final String PARQUET_DICT_ENCODING_ENABLED_COLUMN_PREFIX =
            "write.parquet.dict-encoding-enabled.column.";
    // StarRocks-specific; Iceberg defines no value-encoding property.
    public static final String PARQUET_ENCODING_COLUMN_PREFIX = "write.parquet.encoding.column.";

    private static final Set<String> PARQUET_VALUE_ENCODINGS = Set.of(
            "PLAIN",
            "DELTA_BINARY_PACKED",
            "DELTA_LENGTH_BYTE_ARRAY",
            "DELTA_BYTE_ARRAY",
            "BYTE_STREAM_SPLIT");

    /** True when properties override Parquet dictionary or value encoding for any column. */
    public static boolean hasParquetColumnEncodingProperties(Map<String, String> properties) {
        if (properties == null || properties.isEmpty()) {
            return false;
        }
        for (String key : properties.keySet()) {
            if (key.startsWith(PARQUET_DICT_ENCODING_ENABLED_COLUMN_PREFIX)
                    || key.startsWith(PARQUET_ENCODING_COLUMN_PREFIX)) {
                return true;
            }
        }
        return false;
    }

    /** Returns per-column dictionary flags, or null when none are set. */
    public static Map<String, Boolean> getParquetColumnDictEncodingEnabled(Map<String, String> properties) {
        return getParquetColumnDictEncodingEnabled(properties, null);
    }

    public static Map<String, Boolean> getParquetColumnDictEncodingEnabled(Map<String, String> properties,
                                                                          Schema schema) {
        Map<String, Boolean> result = new HashMap<>();
        for (Map.Entry<String, String> entry : properties.entrySet()) {
            if (!entry.getKey().startsWith(PARQUET_DICT_ENCODING_ENABLED_COLUMN_PREFIX)) {
                continue;
            }
            String column = entry.getKey().substring(PARQUET_DICT_ENCODING_ENABLED_COLUMN_PREFIX.length());
            Preconditions.checkArgument(!column.isEmpty(),
                    "write.parquet.dict-encoding-enabled.column. requires a column name");
            String parquetPath = resolveParquetColumnPath(column, schema, entry.getKey());
            result.put(parquetPath, parseTrueFalse(entry.getKey(), entry.getValue()));
        }
        return result.isEmpty() ? null : result;
    }

    /** Returns per-column Parquet value encodings, or null when none are set. */
    public static Map<String, String> getParquetColumnEncoding(Map<String, String> properties) {
        return getParquetColumnEncoding(properties, null);
    }

    public static Map<String, String> getParquetColumnEncoding(Map<String, String> properties, Schema schema) {
        Map<String, String> result = new HashMap<>();
        for (Map.Entry<String, String> entry : properties.entrySet()) {
            if (!entry.getKey().startsWith(PARQUET_ENCODING_COLUMN_PREFIX)) {
                continue;
            }
            String column = entry.getKey().substring(PARQUET_ENCODING_COLUMN_PREFIX.length());
            Preconditions.checkArgument(!column.isEmpty(),
                    "write.parquet.encoding.column. requires a column name");
            String parquetPath = resolveParquetColumnPath(column, schema, entry.getKey());
            String encoding = parseParquetValueEncoding(entry.getKey(), entry.getValue());
            if (schema != null) {
                checkEncodingCompatible(column, encoding, schema.findField(column));
            }
            result.put(parquetPath, encoding);
        }
        return result.isEmpty() ? null : result;
    }

    /**
     * Arrow applies a chosen encoding only when dictionary encoding is off. A set encoding
     * therefore disables the dictionary for that column (encoding wins over an explicit true).
     */
    public static Map<String, Boolean> mergeParquetColumnDictEncodingEnabled(Map<String, Boolean> dictEnabled,
                                                                            Map<String, String> encodings) {
        if ((dictEnabled == null || dictEnabled.isEmpty()) && (encodings == null || encodings.isEmpty())) {
            return null;
        }
        Map<String, Boolean> merged = new HashMap<>();
        if (dictEnabled != null) {
            merged.putAll(dictEnabled);
        }
        if (encodings != null) {
            for (String column : encodings.keySet()) {
                merged.put(column, Boolean.FALSE);
            }
        }
        return merged;
    }

    private static boolean parseTrueFalse(String key, String value) {
        if (value != null && "true".equalsIgnoreCase(value.trim())) {
            return true;
        }
        if (value != null && "false".equalsIgnoreCase(value.trim())) {
            return false;
        }
        throw new IllegalArgumentException(key + " must be true or false: " + value);
    }

    private static String parseParquetValueEncoding(String key, String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(key + " must be PLAIN, DELTA_BINARY_PACKED, "
                    + "DELTA_LENGTH_BYTE_ARRAY, DELTA_BYTE_ARRAY, or BYTE_STREAM_SPLIT: " + value);
        }
        String encoding = value.trim().toUpperCase(Locale.ROOT);
        Preconditions.checkArgument(PARQUET_VALUE_ENCODINGS.contains(encoding),
                "%s must be PLAIN, DELTA_BINARY_PACKED, DELTA_LENGTH_BYTE_ARRAY, "
                        + "DELTA_BYTE_ARRAY, or BYTE_STREAM_SPLIT: %s", key, value);
        return encoding;
    }

    private static String resolveParquetColumnPath(String column, Schema schema, String key) {
        if (schema == null || schema.columns() == null || schema.columns().isEmpty()) {
            return column;
        }
        String parquetPath = parquetPathForIcebergColumn(schema, column);
        if (parquetPath == null) {
            throw new IllegalArgumentException(key + " refers to unknown or non-primitive column: " + column);
        }
        return parquetPath;
    }

    /**
     * Maps an Iceberg column name ({@code items.element}, {@code attrs.value}) to the Parquet
     * leaf path StarRocks writes ({@code items.list.element}, {@code attrs.key_value.value}).
     */
    static String parquetPathForIcebergColumn(Schema schema, String icebergColumn) {
        if (icebergColumn == null || icebergColumn.isEmpty() || schema == null) {
            return icebergColumn;
        }
        Map<String, String> paths = new HashMap<>();
        collectParquetLeafPaths(schema.asStruct(), "", "", paths);
        return paths.get(icebergColumn);
    }

    private static void collectParquetLeafPaths(Types.StructType struct, String icebergPrefix, String parquetPrefix,
                                                Map<String, String> paths) {
        for (Types.NestedField field : struct.fields()) {
            String icebergPath = icebergPrefix.isEmpty() ? field.name() : icebergPrefix + "." + field.name();
            String parquetPath = parquetPrefix.isEmpty() ? field.name() : parquetPrefix + "." + field.name();
            collectParquetLeafPaths(field.type(), icebergPath, parquetPath, paths);
        }
    }

    private static void collectParquetLeafPaths(Type type, String icebergPath, String parquetPath,
                                                Map<String, String> paths) {
        if (type.isPrimitiveType()) {
            paths.put(icebergPath, parquetPath);
            return;
        }
        if (type.isStructType()) {
            collectParquetLeafPaths(type.asStructType(), icebergPath, parquetPath, paths);
            return;
        }
        if (type.isListType()) {
            Types.ListType list = type.asListType();
            String elementName = list.fields().get(0).name();
            collectParquetLeafPaths(list.elementType(), icebergPath + "." + elementName,
                    parquetPath + ".list." + elementName, paths);
            return;
        }
        if (type.isMapType()) {
            Types.MapType map = type.asMapType();
            collectParquetLeafPaths(map.keyType(), icebergPath + "." + map.fields().get(0).name(),
                    parquetPath + ".key_value.key", paths);
            collectParquetLeafPaths(map.valueType(), icebergPath + "." + map.fields().get(1).name(),
                    parquetPath + ".key_value.value", paths);
        }
    }

    private static void checkEncodingCompatible(String column, String encoding, Types.NestedField field) {
        if (field == null) {
            return;
        }
        Type type = field.type();
        if (!type.isPrimitiveType()) {
            throw new IllegalArgumentException("write.parquet.encoding.column." + column + "=" + encoding
                    + " is not valid for a non-primitive column");
        }
        Type.TypeID id = type.typeId();
        boolean supported = switch (encoding) {
            case "PLAIN" -> true;
            case "DELTA_BINARY_PACKED" -> id == Type.TypeID.INTEGER || id == Type.TypeID.LONG
                    || id == Type.TypeID.DATE || id == Type.TypeID.TIME
                    || id == Type.TypeID.TIMESTAMP || id == Type.TypeID.TIMESTAMP_NANO
                    || (id == Type.TypeID.DECIMAL && ((Types.DecimalType) type).precision() <= 18);
            case "DELTA_LENGTH_BYTE_ARRAY", "DELTA_BYTE_ARRAY" ->
                    id == Type.TypeID.STRING || id == Type.TypeID.BINARY;
            case "BYTE_STREAM_SPLIT" -> id == Type.TypeID.FLOAT || id == Type.TypeID.DOUBLE;
            default -> false;
        };
        Preconditions.checkArgument(supported,
                "write.parquet.encoding.column.%s=%s is not valid for type %s", column, encoding, type);
    }

    public static String fileName(String path) {
        return path.substring(path.lastIndexOf('/') + 1);
    }

    private static final Schema MANIFEST_PROJECTION =
            ManifestFile.schema().select(
                    "manifest_path",
                    "manifest_length",
                    "content",
                    "partition_spec_id",
                    "added_snapshot_id",
                    "deleted_data_files_count");

    /**
     * Streams the manifest files of a snapshot. When the snapshot has a manifest list file,
     * reads it directly (AVRO) with a narrow projection instead of materializing the full
     * manifest list via snapshot.allManifests(); otherwise falls back to allManifests().
     * Aligned with Iceberg FileCleanupStrategy.readManifests().
     */
    public static CloseableIterable<ManifestFile> readManifests(Snapshot snapshot, FileIO fileIO) {
        if (snapshot.manifestListLocation() != null) {
            return InternalData.read(
                            FileFormat.AVRO, fileIO.newInputFile(snapshot.manifestListLocation()))
                    .setRootType(GenericManifestFile.class)
                    .project(MANIFEST_PROJECTION)
                    .reuseContainers()
                    .build();
        } else {
            return CloseableIterable.withNoopClose(snapshot.allManifests(fileIO));
        }
    }

    public static class MinMaxValue {
        Object minValue;
        Object maxValue;
        long nullValueCount;
        long valueCount;

        private boolean toThrift(SlotDescriptor slot, TExprMinMaxValue texpr) {
            texpr.setHas_null((nullValueCount > 0));
            texpr.setAll_null((valueCount == nullValueCount));
            if (valueCount == nullValueCount) {
                texpr.setType(TExprNodeType.NULL_LITERAL);
                return true;
            }
            if (minValue == null || maxValue == null) {
                return false;
            }
            switch (slot.getType().getPrimitiveType()) {
                case BOOLEAN:
                    texpr.setType(TExprNodeType.BOOL_LITERAL);
                    texpr.setMin_int_value((Boolean) minValue ? 1 : 0);
                    texpr.setMax_int_value((Boolean) maxValue ? 1 : 0);
                    break;
                case TINYINT:
                case SMALLINT:
                case INT:
                case DATE:
                    texpr.setType(TExprNodeType.INT_LITERAL);
                    texpr.setMin_int_value((Integer) minValue);
                    texpr.setMax_int_value((Integer) maxValue);
                    break;
                case BIGINT:
                case TIME:
                case DATETIME:
                    texpr.setType(TExprNodeType.INT_LITERAL);
                    if (minValue instanceof Integer) {
                        texpr.setMin_int_value(((Integer) minValue).longValue());
                    } else {
                        texpr.setMin_int_value((Long) minValue);
                    }
                    if (maxValue instanceof Integer) {
                        texpr.setMax_int_value(((Integer) maxValue).longValue());
                    } else {
                        texpr.setMax_int_value((Long) maxValue);
                    }
                    break;
                case FLOAT:
                    texpr.setType(TExprNodeType.FLOAT_LITERAL);
                    texpr.setMin_float_value((Float) minValue);
                    texpr.setMax_float_value((Float) maxValue);
                    break;
                case DOUBLE:
                    texpr.setType(TExprNodeType.FLOAT_LITERAL);
                    texpr.setMin_float_value((Double) minValue);
                    texpr.setMax_float_value((Double) maxValue);
                    break;
                default:
                    // Unsupported type for min/max optimization
                    return false;
            }
            return true;
        }

        public void toThrift(Map<Integer, TExprMinMaxValue> tExprMinMaxValueMap, SlotDescriptor slot) {
            TExprMinMaxValue texpr = new TExprMinMaxValue();
            if (toThrift(slot, texpr)) {
                tExprMinMaxValueMap.put(slot.getId().asInt(), texpr);
            }
        }
    }

    private static final Set<Type.TypeID> MIN_MAX_SUPPORTED_TYPES = Set.of(
            // TODO(yanz): to support more types.
            // datetime and timestamp: need to consider timezone.
            // decimal: need to consider precision and scale.
            // binary: min/max is not accurate for binary type.
            Type.TypeID.BOOLEAN,
            Type.TypeID.INTEGER,
            Type.TypeID.LONG,
            Type.TypeID.FLOAT,
            Type.TypeID.DOUBLE,
            Type.TypeID.DATE,
            Type.TypeID.TIME,
            Type.TypeID.TIMESTAMP
    );

    @VisibleForTesting
    public static Map<Integer, MinMaxValue> parseMinMaxValueBySlots(Schema schema,
                                                                    Map<Integer, ByteBuffer> lowerBounds,
                                                                    Map<Integer, ByteBuffer> upperBounds,
                                                                    Map<Integer, Long> nullValueCounts,
                                                                    Map<Integer, Long> valueCounts,
                                                                    List<SlotDescriptor> slots) {
        return parseMinMaxValueBySlots(schema, lowerBounds, upperBounds, nullValueCounts, valueCounts, slots, false);
    }

    // `widenTimestampTz`: give a timestamp with time zone bounds that surely contain every value of the file in the
    // session time zone, for skipping the file, instead of the endpoint conversion the min/max optimization uses.
    @VisibleForTesting
    public static Map<Integer, MinMaxValue> parseMinMaxValueBySlots(Schema schema,
                                                                    Map<Integer, ByteBuffer> lowerBounds,
                                                                    Map<Integer, ByteBuffer> upperBounds,
                                                                    Map<Integer, Long> nullValueCounts,
                                                                    Map<Integer, Long> valueCounts,
                                                                    List<SlotDescriptor> slots,
                                                                    boolean widenTimestampTz) {

        Preconditions.checkArgument(nullValueCounts != null && valueCounts != null,
                "nullValueCounts and valueCounts cannot be null");
        lowerBounds = lowerBounds == null ? Map.of() : lowerBounds;
        upperBounds = upperBounds == null ? Map.of() : upperBounds;
        Map<Integer, MinMaxValue> minMaxValues = new HashMap<>();
        for (SlotDescriptor slot : slots) {
            // has to be a scalar type
            if (!slot.getType().isScalarType()) {
                continue;
            }
            Types.NestedField field = schema.findField(slot.getColumn().getName());
            if (field == null) {
                continue;
            }
            Type type = field.type();
            // Skip unsupported types
            if (!MIN_MAX_SUPPORTED_TYPES.contains(type.typeId())) {
                continue;
            }
            if (!nullValueCounts.containsKey(field.fieldId()) || !valueCounts.containsKey(field.fieldId())) {
                continue;
            }
            // BE substitutes min/max only when it does not read the file at all; once one column must be read,
            // substituting the others per batch is wrong, so give up the whole file.
            if (isPromotedDateBound(type, lowerBounds.get(field.fieldId())) ||
                    isPromotedDateBound(type, upperBounds.get(field.fieldId()))) {
                return new HashMap<>();
            }
            // create the min/max value object to put into map
            MinMaxValue minMaxValue = new MinMaxValue();
            minMaxValues.put(field.fieldId(), minMaxValue);
            minMaxValue.nullValueCount = nullValueCounts.get(field.fieldId());
            minMaxValue.valueCount = valueCounts.get(field.fieldId());
            // parse lower and upper bounds
            Object low = Conversions.fromByteBuffer(field.type(), lowerBounds.get(field.fieldId()));
            Object high = Conversions.fromByteBuffer(field.type(), upperBounds.get(field.fieldId()));
            minMaxValue.minValue = low;
            minMaxValue.maxValue = high;
            if (type.typeId() == Type.TypeID.TIMESTAMP) {
                Types.TimestampType timestampType = (Types.TimestampType) type;
                if (timestampType.shouldAdjustToUTC() && low instanceof Long && high instanceof Long) {
                    // Iceberg TIMESTAMP WITH TIME ZONE stores instants in UTC, while StarRocks compares DATETIME
                    // values in the session timezone, so we convert file-level bounds into session-local micros
                    // before sending them to BE.
                    if (widenTimestampTz) {
                        long[] bounds = widenedSessionTzBounds((Long) low, (Long) high);
                        minMaxValue.minValue = bounds[0];
                        minMaxValue.maxValue = bounds[1];
                    } else {
                        // The min/max optimization answers MIN/MAX with these values, so they must be exact.
                        // UTC->local is not monotonic across a DST fall-back: give up the whole file there, as
                        // for a promoted date bound above.
                        if (!sessionTzEndpointsExact((Long) low, (Long) high)) {
                            return new HashMap<>();
                        }
                        minMaxValue.minValue = adjustTimestampMicrosToSessionTz((Long) low);
                        minMaxValue.maxValue = adjustTimestampMicrosToSessionTz((Long) high);
                    }
                }
            }
        }
        return minMaxValues;
    }

    // A date column promoted to timestamp (Iceberg v3) keeps 4-byte day-count bounds in files written before the
    // promotion. Conversions.fromByteBuffer reads such a buffer as microseconds, giving values near 1970, so
    // callers drop these bounds.
    public static boolean isPromotedDateBound(Type type, ByteBuffer bound) {
        return bound != null && bound.remaining() < 8 &&
                (type.typeId() == Type.TypeID.TIMESTAMP || type.typeId() == Type.TypeID.TIMESTAMP_NANO);
    }

    // Session-local micros of a UTC instant are the instant plus the zone offset then. The offset may change inside
    // the file's range (DST, rule changes), where UTC->local is not monotonic, so no local value of the file is below
    // low + the least offset in force over [low, high], nor above high + the greatest. A fixed offset is exact.
    private static final long MAX_ZONE_OFFSET_MICROS = ZoneOffset.MAX.getTotalSeconds() * 1_000_000L;
    // a range crossing more transitions (centuries of DST) takes the widest offset any zone can have instead
    private static final int MAX_OFFSET_TRANSITIONS = 1024;

    @VisibleForTesting
    static long[] widenedSessionTzBounds(long lowMicros, long highMicros) {
        ZoneRules rules = TimeUtils.getTimeZone().toZoneId().getRules();
        Instant low = microsToInstant(lowMicros);
        Instant high = microsToInstant(highMicros);
        long minOffset = Math.min(rules.getOffset(low).getTotalSeconds(), rules.getOffset(high).getTotalSeconds());
        long maxOffset = Math.max(rules.getOffset(low).getTotalSeconds(), rules.getOffset(high).getTotalSeconds());
        int transitions = 0;
        for (ZoneOffsetTransition t = rules.nextTransition(low); t != null && !t.getInstant().isAfter(high);
                t = rules.nextTransition(t.getInstant())) {
            if (++transitions > MAX_OFFSET_TRANSITIONS) {
                return new long[] {saturatedAdd(lowMicros, -MAX_ZONE_OFFSET_MICROS),
                        saturatedAdd(highMicros, MAX_ZONE_OFFSET_MICROS)};
            }
            minOffset = Math.min(minOffset, t.getOffsetAfter().getTotalSeconds());
            maxOffset = Math.max(maxOffset, t.getOffsetAfter().getTotalSeconds());
        }
        return new long[] {saturatedAdd(lowMicros, minOffset * 1_000_000L),
                saturatedAdd(highMicros, maxOffset * 1_000_000L)};
    }

    private static Instant microsToInstant(long micros) {
        return Instant.ofEpochSecond(Math.floorDiv(micros, 1_000_000L), Math.floorMod(micros, 1_000_000L) * 1000L);
    }

    private static long saturatedAdd(long a, long b) {
        long sum = a + b;
        // overflow only when both operands share a sign the sum does not
        if (((a ^ sum) & (b ^ sum)) < 0) {
            return a < 0 ? Long.MIN_VALUE : Long.MAX_VALUE;
        }
        return sum;
    }

    /**
     * Whether the session-local times of {@code low} and {@code high} are the local min and max of every instant in
     * [low, high]. UTC->local only steps back at a backward offset shift (a DST fall-back): a value just after the
     * shift may read below local(low), or one just before it above local(high), only when the shift lies within its
     * own size of that end, so only the transitions within the widest offset of either end are checked.
     */
    @VisibleForTesting
    static boolean sessionTzEndpointsExact(long lowMicros, long highMicros) {
        ZoneRules rules = TimeUtils.getTimeZone().toZoneId().getRules();
        if (rules.isFixedOffset()) {
            return true;
        }
        long localLow = adjustTimestampMicrosToSessionTz(lowMicros);
        long localHigh = adjustTimestampMicrosToSessionTz(highMicros);
        Instant low = microsToInstant(lowMicros);
        Instant high = microsToInstant(highMicros);
        long window = ZoneOffset.MAX.getTotalSeconds();
        Instant highWindow = high.minusSeconds(window);
        for (Instant from : List.of(low, highWindow.isAfter(low) ? highWindow : low)) {
            Instant until = from.plusSeconds(window).isBefore(high) ? from.plusSeconds(window) : high;
            for (ZoneOffsetTransition t = rules.nextTransition(from); t != null && !t.getInstant().isAfter(until);
                    t = rules.nextTransition(t.getInstant())) {
                if (!t.isOverlap()) {
                    continue;
                }
                long at = t.getInstant().getEpochSecond() * 1_000_000L;
                // the least local time after the shift, and the bound of those before it
                if (at + t.getOffsetAfter().getTotalSeconds() * 1_000_000L < localLow
                        || at + t.getOffsetBefore().getTotalSeconds() * 1_000_000L > localHigh) {
                    return false;
                }
            }
        }
        return true;
    }

    private static long adjustTimestampMicrosToSessionTz(long micros) {
        long seconds = Math.floorDiv(micros, 1_000_000L);
        long microsRemainder = Math.floorMod(micros, 1_000_000L);
        int nanos = (int) (microsRemainder * 1000L);
        ZoneId zoneId = TimeUtils.getTimeZone().toZoneId();
        ZoneOffset offset = zoneId.getRules().getOffset(Instant.ofEpochSecond(seconds, nanos));
        return micros + offset.getTotalSeconds() * 1_000_000L;
    }

    public static Map<Integer, TExprMinMaxValue> toThriftMinMaxValueBySlots(Schema schema,
                                                                            Map<Integer, ByteBuffer> lowerBounds,
                                                                            Map<Integer, ByteBuffer> upperBounds,
                                                                            Map<Integer, Long> nullValueCounts,
                                                                            Map<Integer, Long> valueCounts,
                                                                            List<SlotDescriptor> slots) {
        return toThriftMinMaxValueBySlots(schema, lowerBounds, upperBounds, nullValueCounts, valueCounts, slots, false);
    }

    public static Map<Integer, TExprMinMaxValue> toThriftMinMaxValueBySlots(Schema schema,
                                                                            Map<Integer, ByteBuffer> lowerBounds,
                                                                            Map<Integer, ByteBuffer> upperBounds,
                                                                            Map<Integer, Long> nullValueCounts,
                                                                            Map<Integer, Long> valueCounts,
                                                                            List<SlotDescriptor> slots,
                                                                            boolean widenTimestampTz) {
        Map<Integer, TExprMinMaxValue> result = new HashMap<>();
        Map<Integer, MinMaxValue> minMaxValues = parseMinMaxValueBySlots(schema, lowerBounds, upperBounds,
                nullValueCounts, valueCounts, slots, widenTimestampTz);
        for (SlotDescriptor slot : slots) {
            Types.NestedField field = schema.findField(slot.getColumn().getName());
            if (field == null) {
                continue;
            }
            int fieldId = field.fieldId();
            MinMaxValue minMaxValue = minMaxValues.get(fieldId);
            if (minMaxValue == null) {
                continue; // No min/max value for this slot
            }
            minMaxValue.toThrift(result, slot);
        }
        return result;
    }

    public static String tableDataLocation(Table table) {
        Preconditions.checkArgument(table != null, "table is null");
        String tableLocation = table.location();
        return table.properties().getOrDefault(TableProperties.WRITE_DATA_LOCATION,
                String.format("%s/data", LocationUtil.stripTrailingSlash(tableLocation)));
    }

    /**
     * Resolve the target max file size for an Iceberg sink. Priority:
     *   1. Table property `write.target-file-size-bytes` (Iceberg standard)
     *   2. Session variable `connector_sink_target_max_file_size` (when &gt; 0)
     *   3. {@link #DEFAULT_TARGET_FILE_SIZE_BYTES}
     * Unparseable property values are skipped with a WARN log so a misconfigured
     * table never breaks DML; the next source in the chain is used instead.
     */
    public static long resolveTargetMaxFileSize(Table nativeTable, SessionVariable sessionVariable) {
        Preconditions.checkArgument(nativeTable != null, "nativeTable is null");
        String raw = nativeTable.properties().get(TableProperties.WRITE_TARGET_FILE_SIZE_BYTES);
        if (raw != null) {
            try {
                long parsed = Long.parseLong(raw.trim());
                if (parsed > 0) {
                    return parsed;
                }
                LOG.warn("Iceberg table property {}={} is not positive; falling back to session/default",
                        TableProperties.WRITE_TARGET_FILE_SIZE_BYTES, raw);
            } catch (NumberFormatException e) {
                LOG.warn("Iceberg table property {}={} is not a valid long; falling back to session/default",
                        TableProperties.WRITE_TARGET_FILE_SIZE_BYTES, raw);
            }
        }
        if (sessionVariable != null && sessionVariable.getConnectorSinkTargetMaxFileSize() > 0) {
            return sessionVariable.getConnectorSinkTargetMaxFileSize();
        }
        return DEFAULT_TARGET_FILE_SIZE_BYTES;
    }

    public static CloudConfiguration getVendedCloudConfiguration(String catalogName, IcebergTable icebergTable) {
        CatalogConnector connector = GlobalStateMgr.getCurrentState().getConnectorMgr().getConnector(catalogName);
        Preconditions.checkState(connector != null,
                String.format("connector of catalog %s should not be null", catalogName));

        // Try to get vended credentials from loadTable response
        CloudConfiguration vendedCredentialsCloudConfiguration = CloudConfigurationFactory.
                buildCloudConfigurationForVendedCredentials(icebergTable.getNativeTable().io().properties(),
                        icebergTable.getNativeTable().location());
        if (vendedCredentialsCloudConfiguration.getCloudType() != CloudType.DEFAULT) {
            return vendedCredentialsCloudConfiguration;
        }

        // Try to get credentials from catalog config (/v1/config response).
        // This is used as fallback when STS is unavailable (e.g., Apache Polaris without STS).
        CloudConfiguration catalogConfigCloudConfiguration = CloudConfigurationFactory.
                buildCloudConfigurationForVendedCredentials(connector.getMetadata().getCatalogProperties(),
                        icebergTable.getNativeTable().location());
        if (catalogConfigCloudConfiguration.getCloudType() != CloudType.DEFAULT) {
            return catalogConfigCloudConfiguration;
        }

        // Fall back to user-provided catalog credentials
        CloudConfiguration cloudConfiguration = connector.getMetadata().getCloudConfiguration();
        Preconditions.checkState(cloudConfiguration != null,
                String.format("cloudConfiguration of catalog %s should not be null", catalogName));
        return cloudConfiguration;
    }

    // DELETE / UPDATE / MERGE read the target rows' _file and _pos, which the parquet and ORC scanners produce. The
    // ORC scanner does not produce the v3 row lineage columns, so a scan that reads them needs parquet data files.
    public static void checkFileFormatSupportedDelete(FileScanTask fileScanTask, boolean usedForDelete,
                                                      boolean readsRowLineage) {
        if (!usedForDelete) {
            return;
        }
        FileFormat format = fileScanTask.file().format();
        if (format == FileFormat.PARQUET || (format == FileFormat.ORC && !readsRowLineage)) {
            return;
        }
        String location = fileScanTask.file().location();
        if (format == FileFormat.ORC) {
            throw new StarRocksConnectorException(
                    "Iceberg row lineage is not supported on ORC data files yet. Found ORC format file: " + location);
        }
        throw new StarRocksConnectorException(String.format("Delete operations on Iceberg tables are only supported " +
                "for Parquet and ORC format files. Found %s format file: %s", format, location));
    }
}
