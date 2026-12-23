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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.Lists;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.IcebergView;
import com.starrocks.common.DdlException;
import com.starrocks.common.FeConstants;
import com.starrocks.common.Pair;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.connector.ConnectorViewDefinition;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.hive.RemoteFileInputFormat;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.ListPartitionDesc;
import com.starrocks.sql.ast.OrderByElement;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.thrift.TIcebergColumnStats;
import com.starrocks.thrift.TIcebergDataFile;
import com.starrocks.thrift.TIcebergGeoKind;
import com.starrocks.thrift.TIcebergGeoMetadata;
import com.starrocks.thrift.TIcebergSchema;
import com.starrocks.thrift.TIcebergSchemaField;
import com.starrocks.type.ArrayType;
import com.starrocks.type.FloatType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.MapType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.ScalarType;
import com.starrocks.type.StringType;
import com.starrocks.type.StructField;
import com.starrocks.type.StructType;
import com.starrocks.type.Type;
import com.starrocks.type.UnknownType;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.MetricsModes;
import org.apache.iceberg.MetricsUtil;
import org.apache.iceberg.NullOrder;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.Literal;
import org.apache.iceberg.expressions.ManifestEvaluator;
import org.apache.iceberg.expressions.Projections;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.transforms.PartitionSpecVisitor;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.BinaryUtil;
import org.apache.iceberg.util.DateTimeUtil;
import org.apache.iceberg.util.UnicodeUtil;
import org.apache.iceberg.view.SQLViewRepresentation;
import org.apache.iceberg.view.View;
import org.apache.iceberg.view.ViewVersion;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.starrocks.connector.ColumnTypeConverter.fromIcebergType;
import static com.starrocks.connector.ConnectorTableId.CONNECTOR_ID_GENERATOR;
import static com.starrocks.connector.iceberg.IcebergCatalogProperties.ICEBERG_CATALOG_TYPE;
import static com.starrocks.connector.iceberg.IcebergMetadata.COMPRESSION_CODEC;
import static com.starrocks.connector.iceberg.IcebergMetadata.FILE_FORMAT;
import static com.starrocks.server.CatalogMgr.ResourceMappingCatalog.toResourceName;
import static java.lang.String.format;
import static org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap.copyOf;
import static org.apache.iceberg.view.ViewProperties.COMMENT;

public class IcebergApiConverter {
    private static final Logger LOG = LogManager.getLogger(IcebergApiConverter.class);
    private static final ObjectMapper NAME_MAPPING_READER = new ObjectMapper();
    public static final String PARTITION_NULL_VALUE = "null";
    public static final String IDENTIFIER_FIELDS = "identifier-fields";
    private static final Pattern ICEBERG_BUCKET_PATTERN = Pattern.compile("bucket\\[(\\d+)]");
    private static final Pattern ICEBERG_TRUNCATE_PATTERN = Pattern.compile("truncate\\[(\\d+)]");
    private static final int FAKE_FIELD_ID = -1;
    private static final List<String> DATA_FILE_FORMATS = List.of("parquet", "orc", "avro");
    // the names Iceberg's parquet writer parses; SR's own aliases zlib and none are not among them
    private static final List<String> PARQUET_CODECS =
            List.of("uncompressed", "snappy", "gzip", "lzo", "brotli", "lz4", "zstd", "lz4_raw");

    public static IcebergTable toIcebergTable(Table nativeTbl, String catalogName, String remoteDbName,
                                              String remoteTableName, String nativeCatalogType) {
        IcebergTable.Builder tableBuilder = IcebergTable.builder()
                .setId(CONNECTOR_ID_GENERATOR.getNextId().asLong())
                .setSrTableName(remoteTableName)
                .setCatalogName(catalogName)
                .setResourceName(toResourceName(catalogName, "iceberg"))
                .setCatalogDBName(remoteDbName)
                .setCatalogTableName(remoteTableName)
                .setComment(nativeTbl.properties().getOrDefault("comment", ""))
                .setNativeTable(nativeTbl)
                .setFullSchema(toFullSchemas(nativeTbl.schema(), nativeTbl))
                .setIcebergProperties(toIcebergProps(
                        nativeTbl.properties() != null ? Optional.of(copyOf(nativeTbl.properties())) : Optional.empty(),
                        nativeCatalogType));

        return tableBuilder.build();
    }

    public static Schema toIcebergApiSchema(List<Column> columns) {
        List<Types.NestedField> icebergColumns = new ArrayList<>();
        for (Column column : columns) {
            if (column.getName().startsWith(FeConstants.GENERATED_PARTITION_COLUMN_PREFIX)) {
                //do not record this aux column into iceberg meta
                continue;
            }
            int index = icebergColumns.size();
            org.apache.iceberg.types.Type type = toIcebergColumnType(column.getType());
            String colComment = StringUtils.defaultIfBlank(column.getComment(), null);
            Types.NestedField.Builder fieldBuilder = Types.NestedField.builder()
                    .withId(index)
                    .isOptional(column.isAllowNull())
                    .withName(column.getName())
                    .ofType(type)
                    .withDoc(colComment);
            Literal<?> defaultLiteral = toIcebergDefaultLiteral(column, type);
            if (defaultLiteral != null) {
                fieldBuilder.withInitialDefault(defaultLiteral);
                fieldBuilder.withWriteDefault(defaultLiteral);
            }
            icebergColumns.add(fieldBuilder.build());
        }

        org.apache.iceberg.types.Type icebergSchema = Types.StructType.of(icebergColumns);
        AtomicInteger nextFieldId = new AtomicInteger(1);
        icebergSchema = TypeUtil.assignFreshIds(icebergSchema, nextFieldId::getAndIncrement);
        return new Schema(icebergSchema.asStructType().fields());
    }

    // Resolves comma-separated top-level column names into the schema's identifier fields; Iceberg validates each.
    public static Schema withIdentifierFields(Schema schema, String identifierFields) throws DdlException {
        Set<Integer> fieldIds = resolveIdentifierFieldIds(schema, identifierFields);
        try {
            return new Schema(schema.columns(), fieldIds);
        } catch (IllegalArgumentException e) {
            throw new DdlException(e.getMessage(), e);
        }
    }

    private static Set<Integer> resolveIdentifierFieldIds(Schema schema, String identifierFields) throws DdlException {
        Set<Integer> fieldIds = new LinkedHashSet<>();
        for (String name : identifierFields.split(",")) {
            String colName = name.trim();
            if (colName.isEmpty()) {
                continue;
            }
            Types.NestedField field = schema.columns().stream()
                    .filter(f -> f.name().equalsIgnoreCase(colName)).findFirst().orElse(null);
            if (field == null) {
                throw new DdlException("Unknown column '" + colName + "' in property " + IDENTIFIER_FIELDS);
            }
            if (!fieldIds.add(field.fieldId())) {
                throw new DdlException("Duplicate column '" + colName + "' in property " + IDENTIFIER_FIELDS);
            }
        }
        if (fieldIds.isEmpty()) {
            throw new DdlException("Property " + IDENTIFIER_FIELDS + " must name at least one column");
        }
        return fieldIds;
    }

    // Inverse of withIdentifierFields, for SHOW CREATE TABLE. Null when there are none, or when the property would
    // not resolve back to the same fields (nested identifiers set by other engines, names with commas, padding or
    // case collisions), so replaying the DDL never fails or picks other columns.
    public static String toIdentifierFieldsProperty(Schema schema) {
        Set<Integer> ids = schema.identifierFieldIds();
        if (ids.isEmpty()) {
            return null;
        }
        String property = ids.stream().sorted().map(schema::findColumnName).collect(Collectors.joining(","));
        try {
            return resolveIdentifierFieldIds(schema, property).equals(ids) ? property : null;
        } catch (DdlException e) {
            return null;
        }
    }

    public static SortOrder toIcebergSortOrder(Schema schema, List<OrderByElement> orderByElements) throws DdlException {
        if (orderByElements == null) {
            return null;
        }

        Set<String> addedSortKey = new HashSet<>();
        SortOrder.Builder builder = SortOrder.builderFor(schema);
        for (OrderByElement orderByElement : orderByElements) {
            Expr expr = orderByElement.getExpr();
            String columnName = expr instanceof SlotRef ? ((SlotRef) expr).getColumnName() : null;
            Preconditions.checkNotNull(columnName);
            NullOrder nullOrder = orderByElement.getNullsFirstParam() ? NullOrder.NULLS_FIRST : NullOrder.NULLS_LAST;
            if (orderByElement.getIsAsc()) {
                builder.asc(columnName, nullOrder);
            } else {
                builder.desc(columnName, nullOrder);
            }
            if (!addedSortKey.add(columnName)) {
                throw new DdlException("Duplicate sort key column " + columnName + " is not allowed.");
            }
        }

        SortOrder sortOrder = null;
        try {
            sortOrder = builder.build();
        } catch (Exception e) {
            throw new StarRocksConnectorException("Fail to build Iceberg sortOrder, msg: %s", e.getMessage());
        }
        return sortOrder;
    }

    // TODO(stephen): support iceberg transform partition like `partition by day(dt)`
    public static PartitionSpec parsePartitionFields(Schema schema, ListPartitionDesc desc) {
        PartitionSpec.Builder builder = PartitionSpec.builderFor(schema);
        if (desc == null) {
            return builder.build();
        }
        int idx = 0;
        for (String colName : desc.getPartitionColNames()) {
            if (colName.startsWith(FeConstants.GENERATED_PARTITION_COLUMN_PREFIX)) {
                Expr partExpr = desc.getPartitionExprs().get(idx++);
                if (partExpr instanceof FunctionCallExpr) {
                    String fn = ((FunctionCallExpr) partExpr).getFunctionName();
                    Expr child = ((FunctionCallExpr) partExpr).getChild(0);
                    if (child instanceof SlotRef) {
                        colName = ((SlotRef) child).getColumnName();
                        if (fn.equalsIgnoreCase("year")) {
                            builder.year(colName);
                        } else if (fn.equalsIgnoreCase("month")) {
                            builder.month(colName);
                        } else if (fn.equalsIgnoreCase("day")) {
                            builder.day(colName);
                        } else if (fn.equalsIgnoreCase("hour")) {
                            builder.hour(colName);
                        } else if (fn.equalsIgnoreCase("void")) {
                            builder.alwaysNull(colName); 
                            // not supported for V2 format
                        } else if (fn.equalsIgnoreCase("identity")) {
                            builder.identity(colName); 
                        } else if (fn.equalsIgnoreCase("truncate")) {
                            IntLiteral w = (IntLiteral) ((FunctionCallExpr) partExpr).getChild(1);
                            builder.truncate(colName, (int) w.getValue());
                        } else if (fn.equalsIgnoreCase("bucket")) {
                            IntLiteral w = (IntLiteral) ((FunctionCallExpr) partExpr).getChild(1);
                            builder.bucket(colName, (int) w.getValue());
                        } else {
                            throw new SemanticException(
                                    "Unsupported partition transform %s for column %s", fn, colName);
                        }
                    } else {
                        throw new SemanticException("Unsupported partition transform %s for arguments", fn);
                    }
                } else {
                    throw new SemanticException("Unsupported partition definition");
                }
            } else if (schema.findField(colName) == null) {
                throw new SemanticException("Column %s not found in schema", colName);
            } else {
                builder.identity(colName);
            }
        }
        return builder.build();
    }

    public static org.apache.iceberg.types.Type toIcebergColumnType(Type type) {
        if (type.isScalarType()) {
            PrimitiveType primitiveType = type.getPrimitiveType();

            switch (primitiveType) {
                case BOOLEAN:
                    return Types.BooleanType.get();
                case TINYINT:
                case SMALLINT:
                case INT:
                    return Types.IntegerType.get();
                case BIGINT:
                    return Types.LongType.get();
                case FLOAT:
                    return Types.FloatType.get();
                case DOUBLE:
                    return Types.DoubleType.get();
                case DATE:
                    return Types.DateType.get();
                case DATETIME:
                    return Types.TimestampType.withoutZone();
                case VARCHAR:
                case CHAR:
                    return Types.StringType.get();
                case VARBINARY:
                    return Types.BinaryType.get();
                case DECIMAL32:
                case DECIMAL64:
                case DECIMAL128:
                    ScalarType scalarType = (ScalarType) type;
                    return Types.DecimalType.of(scalarType.getScalarPrecision(), scalarType.getScalarScale());
                case TIME:
                    return Types.TimeType.get();
                case VARIANT:
                    return Types.VariantType.get();
                default:
                    throw new StarRocksConnectorException("Unsupported primitive column type %s", primitiveType);
            }
        }

        // handle complex type
        // it's ok to use FAKE_FIELD_ID here because TypeUtil.assignFreshIds will assign ground-truth ids later.
        if (type.isArrayType()) {
            ArrayType arrayType = (ArrayType) type;
            return Types.ListType.ofOptional(FAKE_FIELD_ID, toIcebergColumnType(arrayType.getItemType()));
        }

        if (type.isMapType()) {
            MapType mapType = (MapType) type;
            return Types.MapType.ofOptional(FAKE_FIELD_ID, FAKE_FIELD_ID, toIcebergColumnType(mapType.getKeyType()),
                    toIcebergColumnType(mapType.getValueType()));
        }

        if (type.isStructType()) {
            StructType structType = (StructType) type;
            List<Types.NestedField> fields = new ArrayList<>();
            for (StructField structField : structType.getFields()) {
                org.apache.iceberg.types.Type subtype = toIcebergColumnType(structField.getType());
                Types.NestedField field = Types.NestedField.of(
                        FAKE_FIELD_ID, true, structField.getName(), subtype, structField.getComment());
                fields.add(field);
            }
            return Types.StructType.of(fields);
        }

        throw new StarRocksConnectorException("Unsupported complex column type %s", type);
    }

    private static void addMetaColumns(List<Column> fullSchema) {
        Column column = new Column(IcebergTable.FILE_PATH, StringType.STRING, true);
        column.setIsHidden(true);
        fullSchema.add(column);

        column = new Column(IcebergTable.ROW_POSITION, IntegerType.BIGINT, true);
        column.setIsHidden(true);
        fullSchema.add(column);

        column = new Column(IcebergTable.SAMPLE_WEIGHT, FloatType.DOUBLE, true);
        column.setIsHidden(true);
        fullSchema.add(column);
    }

    public static List<Column> toFullSchemas(Schema schema, Table table) {
        List<Column> fullSchema = toFullSchemas(schema);
        if (table instanceof BaseTable) {
            addMetaColumns(fullSchema);
            if (((BaseTable) table).operations().current().formatVersion() >= 3) {
                boolean hasRowId = fullSchema.stream().anyMatch(column -> column.getName().equals(IcebergTable.ROW_ID));
                if (!hasRowId) {
                    Column column = new Column(IcebergTable.ROW_ID, IntegerType.BIGINT, true);
                    column.setIsHidden(true);
                    fullSchema.add(column);
                }
                boolean hasLastUpdatedSequenceNumber = fullSchema.stream()
                        .anyMatch(column -> column.getName().equals(IcebergTable.LAST_UPDATED_SEQUENCE_NUMBER));
                if (!hasLastUpdatedSequenceNumber) {
                    Column column = new Column(IcebergTable.LAST_UPDATED_SEQUENCE_NUMBER, IntegerType.BIGINT, true);
                    column.setIsHidden(true);
                    fullSchema.add(column);
                }
            }
        }
        return fullSchema;
    }

    public static List<Column> toFullSchemas(Schema schema) {
        List<Column> fullSchema = Lists.newArrayList();
        List<Types.NestedField> columns;
        try {
            columns = schema.columns();
        } catch (NullPointerException e) {
            throw new StarRocksConnectorException(e.getMessage());
        }

        for (Types.NestedField field : columns) {
            Type srType;
            try {
                srType = fromIcebergType(field.type());
            } catch (InternalError | Exception e) {
                LOG.error("Failed to convert iceberg type {}", field.type().toString(), e);
                srType = UnknownType.UNKNOWN_TYPE;
            }
            Column column = new Column(field.name(), srType, field.isOptional());
            column.setComment(field.doc());
            // The column default is what INSERT writes for an omitted column: only the write-default. Without
            // one, the spec writes NULL; the initial-default only fills older data files on read.
            String writeDefault = toWriteDefaultValueString(field);
            if (writeDefault != null) {
                column.setDefaultValue(writeDefault);
            }
            fullSchema.add(column);
        }
        return fullSchema;
    }

    public static String toInitialDefaultValueString(Types.NestedField field) {
        return toDefaultValueString(field, false);
    }

    private static final DateTimeFormatter READ_DEFAULT_DATETIME_FORMATTER =
            // uuuu is the proleptic year: yyyy (year of era) would print year 0 as 0001.
            DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss.SSSSSS");

    // The initial-default sent to BE to fill a column or subfield missing from a data file. BE reads a
    // TIMESTAMPTZ value from a file in the session time zone, so its default is formatted in that zone too.
    // Call it only when the plan is built, not for a cached schema.
    public static String toReadInitialDefaultValueString(Types.NestedField field) {
        if (field.type() instanceof Types.TimestampType timestampType && timestampType.shouldAdjustToUTC() &&
                field.initialDefault() != null) {
            long micros = ((Number) field.initialDefault()).longValue();
            return DateTimeUtil.timestamptzFromMicros(micros)
                    .atZoneSameInstant(TimeUtils.getTimeZone().toZoneId())
                    .format(READ_DEFAULT_DATETIME_FORMATTER);
        }
        return toInitialDefaultValueString(field);
    }


    public static String toWriteDefaultValueString(Types.NestedField field) {
        return toDefaultValueString(field, true);
    }

    public static String getWriteDefaultValue(Schema schema, String columnName) {
        Types.NestedField field = findFieldIgnoreCase(schema, columnName);
        if (field == null) {
            return null;
        }
        return toWriteDefaultValueString(field);
    }

    public static String resolveInsertDefaultValue(com.starrocks.catalog.Table targetTable,
                                                   Column targetColumn,
                                                   ConnectContext session) {
        if (targetTable instanceof IcebergTable icebergTable && targetColumn.getType().isDatetime()
                && icebergTable.getNativeTable() != null && icebergTable.getNativeTable().schema() != null) {
            ZoneId zoneId = session != null && session.getSessionVariable() != null
                    ? TimeUtils.getOrSystemTimeZone(session.getSessionVariable().getTimeZone()).toZoneId()
                    : TimeUtils.getTimeZone().toZoneId();
            String sessionWriteDefault = getSessionTimestamptzWriteDefaultValue(
                    icebergTable.getNativeTable().schema(), targetColumn.getName(), zoneId);
            if (sessionWriteDefault != null) {
                return sessionWriteDefault;
            }
        }
        return targetColumn.calculatedDefaultValue();
    }

    // Returns the write-default for a TIMESTAMPTZ column formatted in the session time zone at plan time,
    // or null if the column is not a TIMESTAMPTZ with a write-default. BE converts TIMESTAMPTZ values from
    // the session time zone to UTC on write, so plan-time defaults must be in session local time without
    // mutating the session-independent cached schema.
    public static String getSessionTimestamptzWriteDefaultValue(Schema schema, String columnName, ZoneId sessionZoneId) {
        if (schema == null || columnName == null || sessionZoneId == null) {
            return null;
        }
        Types.NestedField field = findFieldIgnoreCase(schema, columnName);
        if (field == null || !(field.type() instanceof Types.TimestampType timestampType) ||
                !timestampType.shouldAdjustToUTC() || field.writeDefault() == null) {
            return null;
        }
        long micros = ((Number) field.writeDefault()).longValue();
        ZonedDateTime sessionTime = DateTimeUtil.timestamptzFromMicros(micros).atZoneSameInstant(sessionZoneId);
        int year = sessionTime.getYear();
        if (year < 0 || year > 9999) {
            throw new SemanticException(String.format(
                    "Cannot materialize Iceberg timestamptz write-default '%s' for column '%s' in session " +
                            "time zone '%s' because it falls outside StarRocks DATETIME range",
                    DateTimeUtil.timestamptzFromMicros(micros), columnName, sessionZoneId.getId()));
        }
        // StarRocks DATETIME carries no timezone offset, and the BE Parquet writer resolves repeated
        // DST-overlap civil times to their earlier ("pre") instant. Reject a default whose original instant
        // was the later overlap occurrence rather than silently shifting it on write.
        if (!sessionTime.withEarlierOffsetAtOverlap().equals(sessionTime)) {
            throw new SemanticException(String.format(
                    "Cannot materialize Iceberg timestamptz write-default '%s' for column '%s' in session " +
                            "time zone '%s' because it falls in the second occurrence of a DST fall-back overlap",
                    DateTimeUtil.timestamptzFromMicros(micros), columnName, sessionZoneId.getId()));
        }
        return sessionTime.format(READ_DEFAULT_DATETIME_FORMATTER);
    }

    private static Types.NestedField findFieldIgnoreCase(Schema schema, String columnName) {
        Types.NestedField field = schema.findField(columnName);
        if (field != null) {
            return field;
        }
        return schema.columns().stream()
                .filter(col -> col.name().equalsIgnoreCase(columnName))
                .findFirst()
                .orElse(null);
    }

    public static Literal<?> toIcebergDefaultLiteral(Column column, org.apache.iceberg.types.Type icebergType) {
        Column.DefaultValueType defaultValueType = column.getDefaultValueType();
        if (defaultValueType == Column.DefaultValueType.NULL) {
            return null;
        }
        if (defaultValueType == Column.DefaultValueType.VARY) {
            throw new StarRocksConnectorException(
                    "Unsupported iceberg default expression for column %s: %s",
                    column.getName(),
                    column.getDefaultExpr().toSql());
        }

        String defaultValue = column.calculatedDefaultValue();
        if (defaultValue == null && column.getDefaultExpr() != null && !column.getDefaultExpr().hasExprObject()) {
            defaultValue = column.getDefaultExpr().getExpr();
        }
        if (defaultValue == null) {
            throw new StarRocksConnectorException("Unsupported iceberg default value for column %s", column.getName());
        }

        try {
            PrimitiveType primitiveType = column.getType().getPrimitiveType();
            Literal<?> literal;
            switch (primitiveType) {
                case BOOLEAN:
                    if ("1".equals(defaultValue) || "true".equalsIgnoreCase(defaultValue)) {
                        literal = Literal.of(true).to(icebergType);
                    } else if ("0".equals(defaultValue) || "false".equalsIgnoreCase(defaultValue)) {
                        literal = Literal.of(false).to(icebergType);
                    } else {
                        throw new StarRocksConnectorException("Invalid boolean default value '%s' for column %s",
                                defaultValue, column.getName());
                    }
                    break;
                case TINYINT:
                case SMALLINT:
                case INT:
                    literal = Literal.of(Integer.parseInt(defaultValue)).to(icebergType);
                    break;
                case BIGINT:
                    literal = Literal.of(Long.parseLong(defaultValue)).to(icebergType);
                    break;
                case FLOAT:
                    literal = Literal.of(Float.parseFloat(defaultValue)).to(icebergType);
                    break;
                case DOUBLE:
                    literal = Literal.of(Double.parseDouble(defaultValue)).to(icebergType);
                    break;
                case DECIMAL32:
                case DECIMAL64:
                case DECIMAL128:
                case DECIMAL256:
                    literal = Literal.of(new BigDecimal(defaultValue)).to(icebergType);
                    break;
                case CHAR:
                case VARCHAR:
                    literal = Literal.of(defaultValue).to(icebergType);
                    break;
                case DATE:
                case TIME:
                    literal = Literal.of(defaultValue).to(icebergType);
                    break;
                case DATETIME:
                    String timestampValue = defaultValue.contains("T") ? defaultValue : defaultValue.replace(' ', 'T');
                    literal = Literal.of(timestampValue).to(icebergType);
                    break;
                default:
                    throw new StarRocksConnectorException("Unsupported iceberg default type %s for column %s",
                            primitiveType, column.getName());
            }
            if (literal == null) {
                throw new StarRocksConnectorException(
                        "Unsupported iceberg default value '%s' for column %s", defaultValue, column.getName());
            }
            return literal;
        } catch (RuntimeException e) {
            throw new StarRocksConnectorException(
                    String.format("Failed to convert default value '%s' for column %s", defaultValue, column.getName()), e);
        }
    }

    private static String toDefaultValueString(Types.NestedField field, boolean useWriteDefault) {
        Object defaultValue;
        if (useWriteDefault) {
            if (field.writeDefaultLiteral() == null) {
                return null;
            }
            defaultValue = field.writeDefault();
        } else {
            if (field.initialDefaultLiteral() == null) {
                return null;
            }
            defaultValue = field.initialDefault();
        }
        if (defaultValue == null) {
            return null;
        }
        try {
            switch (field.type().typeId()) {
                case BOOLEAN:
                    return Boolean.TRUE.equals(defaultValue) ? "1" : "0";
                case INTEGER:
                case LONG:
                case FLOAT:
                case DOUBLE:
                case DECIMAL:
                case STRING:
                case UUID:
                    return defaultValue.toString();
                case BINARY:
                    // BE parses a VARBINARY default from the raw bytes of the thrift string, which only
                    // round-trips through a Java String when the bytes are valid UTF-8.
                    return StandardCharsets.UTF_8.newDecoder()
                            .decode(((ByteBuffer) defaultValue).duplicate()).toString();
                case DATE:
                    return DateTimeUtil.daysToIsoDate(((Number) defaultValue).intValue());
                case TIME:
                    return DateTimeUtil.microsToIsoTime(((Number) defaultValue).longValue());
                case TIMESTAMP:
                    Types.TimestampType timestampType = (Types.TimestampType) field.type();
                    long micros = ((Number) defaultValue).longValue();
                    return (timestampType.shouldAdjustToUTC()
                            ? DateTimeUtil.timestamptzFromMicros(micros).toLocalDateTime()
                            : DateTimeUtil.timestampFromMicros(micros)).toString().replace('T', ' ');
                default:
                    return null;
            }
        } catch (RuntimeException | CharacterCodingException e) {
            LOG.warn("Failed to convert {} default value for iceberg field {}",
                    useWriteDefault ? "write" : "initial", field.name(), e);
            return null;
        }
    }

    public static Map<String, String> toIcebergProps(Optional<Map<String, String>> properties, String nativeCatalogType) {
        AtomicReference<Map<String, String>> options = new AtomicReference<>();
        properties.ifPresentOrElse(value -> {
            options.set(new HashMap<>(value));
        },
                () -> options.set(new HashMap<>()));

        options.get().put(ICEBERG_CATALOG_TYPE, nativeCatalogType);
        return options.get();
    }

    public static RemoteFileInputFormat getHdfsFileFormat(FileFormat format) {
        switch (format) {
            case ORC:
                return RemoteFileInputFormat.ORC;
            case PARQUET:
                return RemoteFileInputFormat.PARQUET;
            default:
                throw new StarRocksConnectorException("Unexpected file format: " + format);
        }
    }

    public static TIcebergSchema getTIcebergSchema(Schema schema) {
        Types.StructType rootType = schema.asStruct();
        TIcebergSchema tIcebergSchema = new TIcebergSchema();
        List<TIcebergSchemaField> fields = new ArrayList<>(rootType.fields().size());
        for (Types.NestedField nestedField : rootType.fields()) {
            fields.add(getTIcebergSchemaField(nestedField));
        }
        tIcebergSchema.setFields(fields);
        return tIcebergSchema;
    }

    // Older names of the top-level columns from the table's name mapping (schema.name-mapping.default). A data file
    // without field ids may store a renamed column under one of them; the scan reads it from there when the file has
    // no column of the current name.
    public static void setMappedNames(TIcebergSchema tIcebergSchema, Map<String, String> tableProperties) {
        String mappingJson = tableProperties.get(TableProperties.DEFAULT_NAME_MAPPING);
        if (mappingJson == null) {
            return;
        }
        // Read the top-level entries only: NameMappingParser indexes every nested name path, which grows with the
        // product of the names at each level.
        Map<Integer, List<String>> idToNames = new HashMap<>();
        try {
            JsonNode root = NAME_MAPPING_READER.readTree(mappingJson);
            if (root == null || !root.isArray()) {
                throw new IllegalArgumentException("not a JSON array");
            }
            for (JsonNode entry : root) {
                JsonNode id = entry.get("field-id");
                JsonNode names = entry.get("names");
                if (id == null || !id.canConvertToInt() || names == null || !names.isArray()) {
                    continue;
                }
                List<String> nameList = new ArrayList<>();
                for (JsonNode name : names) {
                    nameList.add(name.asText());
                }
                idToNames.put(id.asInt(), nameList);
            }
        } catch (Exception e) {
            LOG.warn("Failed to parse iceberg name mapping {}", mappingJson, e);
            return;
        }
        for (TIcebergSchemaField field : tIcebergSchema.getFields()) {
            List<String> names = idToNames.get(field.getField_id());
            if (names == null) {
                continue;
            }
            List<String> olderNames = names.stream()
                    .filter(name -> !name.equals(field.getName()))
                    .sorted()
                    .toList();
            if (!olderNames.isEmpty()) {
                field.setMapped_names(olderNames);
            }
        }
    }

    private static TIcebergSchemaField getTIcebergSchemaField(Types.NestedField nestedField) {
        TIcebergSchemaField tIcebergSchemaField = new TIcebergSchemaField();
        tIcebergSchemaField.setField_id(nestedField.fieldId());
        tIcebergSchemaField.setName(nestedField.name());
        tIcebergSchemaField.setIs_optional(nestedField.isOptional());
        String initialDefault = toReadInitialDefaultValueString(nestedField);
        if (initialDefault != null) {
            tIcebergSchemaField.setInitial_default(initialDefault);
        }
        if (nestedField.type().typeId() == org.apache.iceberg.types.Type.TypeID.TIMESTAMP) {
            Types.TimestampType timestampType = (Types.TimestampType) nestedField.type();
            if (timestampType.shouldAdjustToUTC()) {
                tIcebergSchemaField.setIs_adjusted_to_utc(true);
            }
        }
        // Preserve external semantics independently of SQL type conversion.
        // Do not infer these parameters from WKB or map these fields to VARBINARY.
        if (nestedField.type().typeId() == org.apache.iceberg.types.Type.TypeID.GEOGRAPHY) {
            Types.GeographyType geography = (Types.GeographyType) nestedField.type();
            tIcebergSchemaField.setGeo_metadata(new TIcebergGeoMetadata()
                    .setKind(TIcebergGeoKind.GEOGRAPHY).setCrs(geography.crs() == null ? "OGC:CRS84" : geography.crs())
                    .setEdge_algorithm(geography.algorithm() == null ? "SPHERICAL" : geography.algorithm().name()));
        } else if (nestedField.type().typeId() == org.apache.iceberg.types.Type.TypeID.GEOMETRY) {
            Types.GeometryType geometry = (Types.GeometryType) nestedField.type();
            tIcebergSchemaField.setGeo_metadata(new TIcebergGeoMetadata()
                    .setKind(TIcebergGeoKind.GEOMETRY).setCrs(geometry.crs() == null ? "OGC:CRS84" : geometry.crs())
                    .setEdge_algorithm("PLANAR"));
        }
        if (nestedField.type().isNestedType()) {
            List<TIcebergSchemaField> children = new ArrayList<>(nestedField.type().asNestedType().fields().size());
            for (Types.NestedField child : nestedField.type().asNestedType().fields()) {
                children.add(getTIcebergSchemaField(child));
            }
            tIcebergSchemaField.setChildren(children);
        }
        return tIcebergSchemaField;
    }

    public static void reverseBuffer(ByteBuffer buf) {
        if (buf == null || buf.remaining() <= 1) {
            return; // nothing to reverse
        }
        int lo = buf.position();
        int hi = buf.limit() - 1;

        while (lo < hi) {
            byte bLo = buf.get(lo);
            byte bHi = buf.get(hi);
            buf.put(lo, bHi);
            buf.put(hi, bLo);
            lo++;
            hi--;
        }
    }

    // Iceberg spec (Appendix D, single-value serialization) requires a decimal bound to be the unscaled
    // value as two's-complement big-endian binary using the minimum number of bytes. BE always emits a
    // fixed-width buffer (4/8 bytes for decimal32/64, or the Parquet FIXED_LEN_BYTE_ARRAY width for
    // decimal128), so re-encode it here to the minimal form. `new BigInteger(bytes)` interprets its input
    // as big-endian two's-complement of any length, and `toByteArray()` returns the canonical minimal form.
    private static ByteBuffer trimDecimalBound(ByteBuffer buf) {
        if (buf == null || buf.remaining() == 0) {
            return buf;
        }
        byte[] bytes = new byte[buf.remaining()];
        buf.duplicate().get(bytes);
        return ByteBuffer.wrap(new BigInteger(bytes).toByteArray());
    }

    public static Metrics buildDataFileMetrics(TIcebergDataFile dataFile, org.apache.iceberg.Table nativeTable) {
        Map<Integer, Long> columnSizes = new HashMap<>();
        Map<Integer, Long> valueCounts = new HashMap<>();
        Map<Integer, Long> nullValueCounts = new HashMap<>();
        Map<Integer, ByteBuffer> lowerBounds = new HashMap<>();
        Map<Integer, ByteBuffer> upperBounds = new HashMap<>();
        if (dataFile.isSetColumn_stats()) {
            TIcebergColumnStats stats = dataFile.column_stats;
            if (stats.isSetColumn_sizes()) {
                columnSizes = stats.column_sizes;
            }
            if (stats.isSetValue_counts()) {
                valueCounts = stats.value_counts;
            }
            if (stats.isSetNull_value_counts()) {
                nullValueCounts = stats.null_value_counts;
            }
            if (stats.isSetLower_bounds()) {
                lowerBounds = stats.lower_bounds;
            }
            if (stats.isSetUpper_bounds()) {
                upperBounds = stats.upper_bounds;
            }
        }

        if (dataFile.getFormat().equalsIgnoreCase("PARQUET")) {
            // https://apache.googlesource.com/parquet-format/+/HEAD/LogicalTypes.md
            // the decimal128/uuid data sinked with physical type fixed_len_byte_array will be stored as big endian
            // decimal64/32 are sinked with physical type int as little endian
            // iceberg data file's upper/lower bound treat decimal/uuid's byte buffer as big endian.
            // BE reports bounds for every Parquet leaf column it wrote, including fields nested in structs, so each
            // bound's field is looked up by id; walking only the top-level columns left nested decimal32/64 bounds
            // little-endian, which readers decode as wrong values and may use to skip files that do match.
            Schema schema = nativeTable.schema();
            Set<Integer> boundFieldIds = new HashSet<>(lowerBounds.keySet());
            boundFieldIds.addAll(upperBounds.keySet());
            for (int fieldId : boundFieldIds) {
                if (!(schema.findType(fieldId) instanceof Types.DecimalType decimalType)) {
                    continue;
                }
                if (decimalType.precision() <= 18) {
                    //change to BigEndian
                    reverseBuffer(lowerBounds.get(fieldId));
                    reverseBuffer(upperBounds.get(fieldId));
                }
                // Trim the fixed-width buffer down to the spec-mandated minimum-length encoding, regardless
                // of precision -- strict Iceberg REST catalogs (e.g. Unity Catalog) reject non-minimal bounds.
                lowerBounds.computeIfPresent(fieldId, (id, buf) -> trimDecimalBound(buf));
                upperBounds.computeIfPresent(fieldId, (id, buf) -> trimDecimalBound(buf));
            }
        }

        return new Metrics(dataFile.record_count, columnSizes, valueCounts,
                nullValueCounts, null, lowerBounds, upperBounds);
    }

    /**
     * Applies the table's write.metadata.metrics.* config to the metrics of a data file SR wrote, the same way an
     * Iceberg writer does (ParquetUtil footer metrics):
     * - none: drop every stat of the column, column size included
     * - counts: keep column size and value/null/nan counts, drop the bounds
     * - truncate(n): truncate STRING and BINARY/FIXED bounds to n; a max that cannot be truncated is dropped
     * - full: unchanged
     * The config follows the Iceberg table properties: write.metadata.metrics.default (truncate(16) when unset),
     * write.metadata.metrics.column.<col>, and write.metadata.metrics.max-inferred-column-defaults (100), past
     * which columns get none unless a default is set. MetricsConfig.forTable resolves all of them.
     * Only for data files: position delete files need their file_path bounds, so they keep their stats.
     */
    public static Metrics applyWriteMetricsConfig(Metrics metrics, org.apache.iceberg.Table nativeTable) {
        if (metrics == null) {
            return metrics;
        }
        Schema schema = nativeTable.schema();
        MetricsConfig config = MetricsConfig.forTable(nativeTable);
        Map<Integer, MetricsModes.MetricsMode> modes = new HashMap<>();
        Function<Integer, MetricsModes.MetricsMode> modeOf =
                fieldId -> modes.computeIfAbsent(fieldId, id -> MetricsUtil.metricsMode(schema, config, id));

        Map<Integer, Long> columnSizes = filterCounts(metrics.columnSizes(), modeOf);
        Map<Integer, Long> valueCounts = filterCounts(metrics.valueCounts(), modeOf);
        Map<Integer, Long> nullValueCounts = filterCounts(metrics.nullValueCounts(), modeOf);
        Map<Integer, Long> nanValueCounts = filterCounts(metrics.nanValueCounts(), modeOf);
        Map<Integer, ByteBuffer> lowerBounds = filterBounds(metrics.lowerBounds(), schema, modeOf, true);
        Map<Integer, ByteBuffer> upperBounds = filterBounds(metrics.upperBounds(), schema, modeOf, false);
        return new Metrics(metrics.recordCount(), columnSizes, valueCounts, nullValueCounts, nanValueCounts,
                lowerBounds, upperBounds);
    }

    private static Map<Integer, Long> filterCounts(Map<Integer, Long> counts,
                                                   Function<Integer, MetricsModes.MetricsMode> modeOf) {
        if (counts == null) {
            return null;
        }
        Map<Integer, Long> result = new HashMap<>();
        counts.forEach((fieldId, value) -> {
            if (modeOf.apply(fieldId) != MetricsModes.None.get()) {
                result.put(fieldId, value);
            }
        });
        return result;
    }

    private static Map<Integer, ByteBuffer> filterBounds(Map<Integer, ByteBuffer> bounds, Schema schema,
                                                         Function<Integer, MetricsModes.MetricsMode> modeOf,
                                                         boolean isLower) {
        if (bounds == null) {
            return null;
        }
        Map<Integer, ByteBuffer> result = new HashMap<>();
        bounds.forEach((fieldId, value) -> {
            MetricsModes.MetricsMode mode = modeOf.apply(fieldId);
            if (mode == MetricsModes.None.get() || mode == MetricsModes.Counts.get()) {
                return;
            }
            ByteBuffer bound = value;
            if (mode instanceof MetricsModes.Truncate && value != null) {
                Types.NestedField field = schema.findField(fieldId);
                bound = field == null ? value :
                        truncateBound(field.type(), value, ((MetricsModes.Truncate) mode).length(), isLower);
            }
            if (bound != null) {
                result.put(fieldId, bound);
            }
        });
        return result;
    }

    // Returns null when the bound cannot be truncated (an upper bound with no larger prefix, or a string bound
    // that is not valid UTF-8); the bound is then dropped.
    private static ByteBuffer truncateBound(org.apache.iceberg.types.Type type, ByteBuffer bound, int length,
                                            boolean isLower) {
        switch (type.typeId()) {
            case STRING: {
                String str;
                try {
                    str = StandardCharsets.UTF_8.newDecoder().decode(bound.duplicate()).toString();
                } catch (CharacterCodingException e) {
                    // BE reports the raw bytes of a string column; a bound that is not valid UTF-8 cannot be
                    // truncated as a string, so drop it instead of failing the commit.
                    return null;
                }
                String truncated = isLower ? UnicodeUtil.truncateStringMin(str, length) :
                        UnicodeUtil.truncateStringMax(str, length);
                return truncated == null ? null : Conversions.toByteBuffer(Types.StringType.get(), truncated);
            }
            case FIXED:
            case BINARY:
                return isLower ? BinaryUtil.truncateBinaryMin(bound, length) :
                        BinaryUtil.truncateBinaryMax(bound, length);
            default:
                return bound;
        }
    }

    private static void setFormatProperties(ImmutableMap.Builder<String, String> tableProperties,
                                         String fileFormat, String compressionCodec) {
        String format = "parquet";
        String compressionKey = TableProperties.PARQUET_COMPRESSION;
        if ("avro".equalsIgnoreCase(fileFormat)) {
            format = "avro";
            compressionKey = TableProperties.AVRO_COMPRESSION;
        } else if ("orc".equalsIgnoreCase(fileFormat)) {
            format = "orc";
            compressionKey = TableProperties.ORC_COMPRESSION;
        } else if (fileFormat != null && !"parquet".equalsIgnoreCase(fileFormat)) {
            throw new IllegalArgumentException("Unsupported format in USING: " + fileFormat);
        }
        tableProperties.put(TableProperties.DEFAULT_FILE_FORMAT, format);
        if (compressionCodec != null) {
            tableProperties.put(compressionKey, compressionCodec);
        }
    }

    private static void setCompressionProperties(ImmutableMap.Builder<String, String> tableProperties,
                                             String fileFormat, String compressionCodec) {
        if ("parquet".equalsIgnoreCase(fileFormat)) {
            tableProperties.put(TableProperties.PARQUET_COMPRESSION, compressionCodec);
        } else if ("avro".equalsIgnoreCase(fileFormat)) {
            tableProperties.put(TableProperties.AVRO_COMPRESSION, compressionCodec);
        } else if ("orc".equalsIgnoreCase(fileFormat)) {
            tableProperties.put(TableProperties.ORC_COMPRESSION, compressionCodec);
        }
    }

    // These values are stored in the table metadata for every engine, so they must be ones Iceberg itself accepts.
    public static void checkWriteProperty(String key, String value) {
        switch (key) {
            case TableProperties.DEFAULT_FILE_FORMAT:
                checkOneOf(key, value, DATA_FILE_FORMATS);
                break;
            case TableProperties.PARQUET_COMPRESSION:
            case TableProperties.DELETE_PARQUET_COMPRESSION:
                checkOneOf(key, value, PARQUET_CODECS);
                break;
            case TableProperties.WRITE_TARGET_FILE_SIZE_BYTES:
                // parsed as Iceberg's PropertyUtil.propertyAsLong does, without trimming
                long size;
                try {
                    size = Long.parseLong(value);
                } catch (NumberFormatException e) {
                    size = 0;
                }
                if (size <= 0) {
                    throw new StarRocksConnectorException("Invalid value '%s' for property '%s', expected a positive integer",
                            value, key);
                }
                break;
            default:
        }
    }

    private static void checkOneOf(String key, String value, List<String> allowed) {
        if (!allowed.contains(value.toLowerCase(Locale.ROOT))) {
            throw new StarRocksConnectorException("Unsupported value '%s' for property '%s', supported: %s",
                    value, key, String.join(", ", allowed));
        }
    }

    public static Map<String, String> rebuildCreateTableProperties(Map<String, String> createProperties) {
        ImmutableMap.Builder<String, String> tableProperties = ImmutableMap.builder();
        createProperties.entrySet().forEach(tableProperties::put);
        // the alias codec follows the alias format, else the native default format
        String fileFormat = createProperties.getOrDefault(FILE_FORMAT, createProperties.getOrDefault(
                TableProperties.DEFAULT_FILE_FORMAT, TableProperties.DEFAULT_FILE_FORMAT_DEFAULT));
        String compressionCodec = createProperties.get(COMPRESSION_CODEC);

        if (!createProperties.containsKey(TableProperties.DEFAULT_FILE_FORMAT)) {
            setFormatProperties(tableProperties, fileFormat, compressionCodec);
        } else if (compressionCodec != null) {
            setCompressionProperties(tableProperties, fileFormat, compressionCodec);
        }

        if (!createProperties.containsKey(TableProperties.FORMAT_VERSION)) {
            tableProperties.put(TableProperties.FORMAT_VERSION, "2");
        }

        return tableProperties.build();
    }

    public static List<ManifestFile> filterManifests(List<ManifestFile> manifests,
                                               org.apache.iceberg.Table table, Expression filter) {
        return filterManifests(manifests, table.specs(), filter);
    }

    public static List<ManifestFile> filterManifests(List<ManifestFile> manifests,
                                               Map<Integer, PartitionSpec> specsById, Expression filter) {
        Map<Integer, ManifestEvaluator> evalCache = specCache(specsById, filter);

        return manifests.stream()
                .filter(manifest -> manifest.hasAddedFiles() || manifest.hasExistingFiles())
                .filter(manifest -> evalCache.get(manifest.partitionSpecId()).eval(manifest))
                .collect(Collectors.toList());
    }

    private static Map<Integer, ManifestEvaluator> specCache(Map<Integer, PartitionSpec> specsById, Expression filter) {
        Map<Integer, ManifestEvaluator> cache = new ConcurrentHashMap<>();

        for (Map.Entry<Integer, PartitionSpec> entry : specsById.entrySet()) {
            Integer spedId = entry.getKey();
            PartitionSpec spec = entry.getValue();

            ManifestEvaluator evaluator;
            try {
                Expression projection = Projections.inclusive(spec, false).project(filter);
                evaluator = ManifestEvaluator.forPartitionFilter(projection, spec, false);
            } catch (ValidationException e) {
                // Cannot evaluate the filter against this spec's schema; skip manifest pruning for it.
                evaluator = ManifestEvaluator.forPartitionFilter(Expressions.alwaysTrue(), spec, false);
            }

            cache.put(spedId, evaluator);
        }
        return cache;
    }

    public static boolean mayHaveEqualityDeletes(Snapshot snapshot) {
        String count = snapshot.summary().get(SnapshotSummary.TOTAL_EQ_DELETES_PROP);
        return count == null || !count.equals("0");
    }

    public static IcebergView toView(String catalogName, String dbName, View icebergView) {
        SQLViewRepresentation sqlView = icebergView.sqlFor("starrocks");
        String comment = icebergView.properties().get(COMMENT);
        List<Column> columns = toFullSchemas(icebergView.schema());
        ViewVersion currentVersion = icebergView.currentVersion();
        String defaultCatalogName = currentVersion.defaultCatalog();
        Namespace defaultNamespace = currentVersion.defaultNamespace();
        String defaultDbName = defaultNamespace == null || defaultNamespace.isEmpty()
                ? dbName : defaultNamespace.level(0);
        String viewName = icebergView.name();
        String location = icebergView.location();
        IcebergView view = new IcebergView(CONNECTOR_ID_GENERATOR.getNextId().asLong(), catalogName, dbName, viewName,
                columns, sqlView.sql(), defaultCatalogName, defaultDbName, location, new HashMap<>(icebergView.properties()));
        view.setComment(comment);
        return view;
    }

    public static List<String> toPartitionFields(PartitionSpec spec, Boolean withTransfomPrefix) {
        return toPartitionFields(spec, spec.schema(), withTransfomPrefix);
    }

    // Resolve partition source column names against the given schema instead of the spec's own
    // (current) schema, so time-travel reads can pass a snapshot schema.
    public static List<String> toPartitionFields(PartitionSpec spec, Schema schema, Boolean withTransfomPrefix) {
        return spec.fields().stream()
                .map(field -> toPartitionField(schema, field, withTransfomPrefix))
                .collect(toImmutableList());
    }

    public static List<Pair<Integer, Integer>> getBucketSourceIdWithBucketNum(PartitionSpec spec) {
        return PartitionSpecVisitor.visit(spec, new BucketPartitionSpecVisitor()).stream()
                .filter(Objects::nonNull)
                .collect(Collectors.toList());
    }

    private static class BucketPartitionSpecVisitor
            implements PartitionSpecVisitor<Pair<Integer, Integer>> {
        @Override
        public Pair<Integer, Integer> identity(int fieldId, String sourceName, int sourceId) {
            return null;
        }

        @Override
        public Pair<Integer, Integer> bucket(
                int fieldId, String sourceName, int sourceId, int numBuckets) {
            return new Pair<>(sourceId, numBuckets);
        }

        @Override
        public Pair<Integer, Integer> truncate(
                int fieldId, String sourceName, int sourceId, int width) {
            return null;
        }

        @Override
        public Pair<Integer, Integer> year(int fieldId, String sourceName, int sourceId) {
            return null;
        }

        @Override
        public Pair<Integer, Integer> month(int fieldId, String sourceName, int sourceId) {
            return null;
        }

        @Override
        public Pair<Integer, Integer> day(int fieldId, String sourceName, int sourceId) {
            return null;
        }

        @Override
        public Pair<Integer, Integer> hour(int fieldId, String sourceName, int sourceId) {
            return null;
        }

        @Override
        public Pair<Integer, Integer> alwaysNull(int fieldId, String sourceName, int sourceId) {
            return null;
        }

        @Override
        public Pair<Integer, Integer> unknown(
                int fieldId, String sourceName, int sourceId, String transform) {
            return null;
        }
    }

    public static String toPartitionField(PartitionSpec spec, PartitionField field, Boolean withTransfomPrefix) {
        return toPartitionField(spec.schema(), field, withTransfomPrefix);
    }

    // True when toPartitionField can express this field's transform. Per the Iceberg spec, a reader
    // ignores a partition field whose transform it does not know (no pruning on it, no error).
    public static boolean isKnownPartitionTransform(PartitionField field) {
        String transform = field.transform().toString();
        switch (transform) {
            case "identity":
            case "year":
            case "month":
            case "day":
            case "hour":
            case "void":
                return true;
        }
        return ICEBERG_BUCKET_PATTERN.matcher(transform).matches() ||
                ICEBERG_TRUNCATE_PATTERN.matcher(transform).matches();
    }

    // True when the field's source is a top-level column of the schema. A source nested in a struct (identity(s.a))
    // is no column of its own in StarRocks, so a read ignores the field (no pruning on it, the scan reads the value
    // from the data file) and a write rejects the spec (checkPartitionTransformsWritable). The scan does not fill a
    // nested identity source from partition metadata, as it does a top-level one: only an imported file (Hive
    // migrate, add_files) leaves an identity source out, and those take their partition columns from the top level.
    public static boolean hasTopLevelPartitionSource(Schema schema, PartitionField field) {
        return schema.asStruct().field(field.sourceId()) != null;
    }

    // A writer cannot compute the partition tuple of a field whose transform it does not know, nor of a field whose
    // source is nested in a struct column.
    public static void checkPartitionTransformsWritable(PartitionSpec spec) {
        for (PartitionField field : spec.fields()) {
            if (!isKnownPartitionTransform(field)) {
                throw new StarRocksConnectorException("Unsupported partition transform: " + field);
            }
            // a void field (V1 keeps a dropped field as void, its source column may be gone) writes null
            if (!field.transform().isVoid() && !hasTopLevelPartitionSource(spec.schema(), field)) {
                throw new StarRocksConnectorException("Unsupported partition field on a nested column: " + field);
            }
        }
    }

    public static String toPartitionField(Schema schema, PartitionField field, Boolean withTransfomPrefix) {
        String name = schema.findColumnName(field.sourceId());
        String escapedName =  "`" + name + "`";
        String transform = field.transform().toString();
        String prefix = withTransfomPrefix ? FeConstants.ICEBERG_TRANSFORM_EXPRESSION_PREFIX : "";
        boolean isTimestampWithZone = withTransfomPrefix &&
                Types.TimestampType.withZone().equals(schema.findType(field.sourceId()));
        String tzPrefix = isTimestampWithZone ? "timestamptz_" : "";

        switch (transform) {
            case "identity":
                return isTimestampWithZone ? prefix + format("timestamptz_identity(%s)", escapedName) : escapedName;
            case "year":
            case "month":
            case "day":
            case "hour":
                return prefix + format("%s%s(%s)", tzPrefix, transform, escapedName);
            case "void":
                return prefix + format("%s(%s)", transform, escapedName);
        }

        Matcher matcher = ICEBERG_BUCKET_PATTERN.matcher(transform);
        if (matcher.matches()) {
            return prefix + format("%sbucket(%s, %s)", tzPrefix, escapedName, matcher.group(1));
        }

        matcher = ICEBERG_TRUNCATE_PATTERN.matcher(transform);
        if (matcher.matches()) {
            return prefix + format("truncate(%s, %s)", escapedName, matcher.group(1));
        }

        // An unknown transform is shown as is (SHOW CREATE TABLE, ALTER TABLE lookups). Reads skip it
        // (readSchemaPartitionFields) and writes reject it (checkPartitionTransformsWritable).
        return prefix + format("%s(%s)", transform, escapedName);
    }

    public static List<StructField> getPartitionColumns(List<PartitionField> fields, Schema schema) {
        if (fields.isEmpty()) {
            return Lists.newArrayList();
        }

        List<StructField> partitionColumns = Lists.newArrayList();
        for (PartitionField field : fields) {
            Type srType;
            org.apache.iceberg.types.Type icebergType = field.transform().getResultType(schema.findType(field.sourceId()));
            try {
                srType = fromIcebergType(icebergType);
            } catch (InternalError | Exception e) {
                LOG.error("Failed to convert iceberg type {}", icebergType, e);
                throw new StarRocksConnectorException("Failed to convert iceberg type %s", icebergType);
            }
            StructField column = new StructField(field.name(), srType);
            partitionColumns.add(column);
        }
        return partitionColumns;
    }

    public static Namespace convertDbNameToNamespace(String dbName) {
        return Namespace.of(dbName.split("\\."));
    }

    public static Map<String, String> buildViewProperties(ConnectorViewDefinition definition, String catalogName) {
        ConnectContext connectContext = ConnectContext.get();
        if (connectContext == null) {
            throw new StarRocksConnectorException("not found connect context when building iceberg view properties");
        }

        String queryId = connectContext.getQueryId().toString();

        Map<String, String> properties = new HashMap<>();
        if (!Strings.isNullOrEmpty(definition.getComment())) {
            properties.put(IcebergMetadata.COMMENT, definition.getComment());
        }
        if (!MapUtils.isEmpty(definition.getProperties())) {
            properties.putAll(definition.getProperties());
        }
        properties.put("queryId", queryId);
        properties.put("starrocksCatalog", catalogName);
        properties.put("starrocksVersion", GlobalStateMgr.getCurrentState().getNodeMgr().getMySelf().getFeVersion());

        return properties;
    }
}
