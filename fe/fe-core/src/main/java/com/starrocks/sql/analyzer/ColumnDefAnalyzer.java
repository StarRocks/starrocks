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

package com.starrocks.sql.analyzer;

import com.google.api.client.util.Lists;
import com.google.common.base.Preconditions;
import com.google.common.collect.Sets;
import com.google.gson.internal.Streams;
import com.google.gson.stream.JsonReader;
import com.starrocks.catalog.AggregateFunction;
import com.starrocks.catalog.Function;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.ast.AggregateType;
import com.starrocks.sql.ast.ColumnDef;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.ast.expression.ArrayExpr;
import com.starrocks.sql.ast.expression.CastExpr;
import com.starrocks.sql.ast.expression.DecimalLiteral;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprCastFunction;
import com.starrocks.sql.ast.expression.ExprToSql;
import com.starrocks.sql.ast.expression.FloatLiteral;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.FunctionParams;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.ast.expression.LiteralExprFactory;
import com.starrocks.sql.ast.expression.MapExpr;
import com.starrocks.sql.ast.expression.MaxLiteral;
import com.starrocks.sql.ast.expression.NullLiteral;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.ast.expression.TypeDef;
import com.starrocks.sql.common.TypeManager;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.type.AggStateDesc;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.ScalarType;
import com.starrocks.type.Type;
import com.starrocks.type.TypeFactory;

import java.io.StringReader;
import java.util.List;
import java.util.Set;

import static com.starrocks.catalog.DefaultExpr.isValidDefaultFunction;

public class ColumnDefAnalyzer {
    public static final String ADDED_NATIVE_GEO_REQUIRES_NULLABLE = "Added native GEO value columns must be nullable";

    private static final Set<String> CHARSET_NAMES;

    static {
        CHARSET_NAMES = Sets.newHashSet();
        CHARSET_NAMES.add("utf8");
        CHARSET_NAMES.add("gbk");
    }

    static void validateNativeGeoColumn(ColumnDef column, boolean internalOlap, KeysType keysType,
                                        boolean allowAggregateKeys) {
        if (!internalOlap) {
            throw new SemanticException("Native GEO columns require an internal OLAP table", column.getPos());
        }
        if (keysType != KeysType.DUP_KEYS && (!allowAggregateKeys || keysType != KeysType.AGG_KEYS)) {
            throw new SemanticException(allowAggregateKeys
                    ? "Native GEO columns require a DUPLICATE KEY or AGGREGATE KEY table"
                    : "Native GEO columns require a DUPLICATE KEY table", column.getPos());
        }
        if (column.isGeneratedColumn()) {
            throw new SemanticException("Generated columns cannot have a native GEO type", column.getPos());
        }
        boolean aggregateValue = keysType == KeysType.AGG_KEYS && !column.isKey();
        AggregateType aggregateType = column.getAggregateType();
        if (aggregateValue && aggregateType != AggregateType.REPLACE && aggregateType != AggregateType.REPLACE_IF_NOT_NULL) {
            throw new SemanticException("Native GEO columns in AGGREGATE KEY tables require REPLACE or REPLACE_IF_NOT_NULL",
                    column.getPos());
        }
        // Check the declaration before analyze() sets REPLACE_IF_NOT_NULL columns nullable.
        if (aggregateValue && !column.isAllowNull()) {
            throw new SemanticException("Native GEO value columns in AGGREGATE KEY tables must be nullable", column.getPos());
        }
        ColumnDef.DefaultValueDef defaultValue = column.getDefaultValueDef();
        if (defaultValue.isSet && defaultValue != ColumnDef.DefaultValueDef.NULL_DEFAULT_VALUE) {
            throw new SemanticException("Native GEO columns only support DEFAULT NULL", column.getPos());
        }
    }

    public static void analyze(ColumnDef columnDef, boolean isOlap) throws AnalysisException {
        analyze(columnDef, isOlap, false);
    }

    static void analyze(ColumnDef columnDef, boolean isOlap, boolean allowNativeGeo) throws AnalysisException {
        final String name = columnDef.getName();
        final TypeDef typeDef = columnDef.getTypeDef();
        final Boolean isPartitionColumn = columnDef.isPartitionColumn();

        columnDef.setCharsetName(columnDef.getCharsetName().toLowerCase());
        final String charsetName = columnDef.getCharsetName();

        final AggregateType aggregateType = columnDef.getAggregateType();
        final AggStateDesc aggStateDesc = columnDef.getAggStateDesc();
        final boolean isKey = columnDef.isKey();
        final boolean isAllowNull = columnDef.isAllowNull();
        final ColumnDef.DefaultValueDef defaultValueDef = columnDef.getDefaultValueDef();
        final String defaultCharset = columnDef.getDefaultCharset();

        if (name == null || typeDef == null) {
            throw new AnalysisException("No column name or column type in column definition");
        }
        FeNameFormat.checkColumnName(name, isPartitionColumn);
        if (isOlap) {
            FeNameFormat.checkVirtualColumnNameNotUsed(name);
        }

        // When string type length is not assigned, it needs to be assigned to 1.
        if (typeDef.getType().isScalarType()) {
            final ScalarType targetType = (ScalarType) typeDef.getType();
            if (targetType.getPrimitiveType().isStringType()) {
                if (targetType.getLength() <= 0) {
                    targetType.setLength(1);
                }
            } else {
                // if character setting is not for varchar type, Display unsupported information to the user
                if (!defaultCharset.equalsIgnoreCase(charsetName)) {
                    throw new AnalysisException(
                            "character setting is only supported for type varchar in column definition");
                }
            }
        }

        if (!CHARSET_NAMES.contains(charsetName)) {
            throw new AnalysisException("Unknown charset name: " + charsetName);
        }

        // be is not supported yet,so Display unsupported information to the user
        if (!charsetName.equals(defaultCharset)) {
            throw new AnalysisException("charset name " + charsetName + " is not supported yet in column definition");
        }

        // Materialize the documented default 1MB length only for explicit SQL column
        // definitions on OLAP tables. Derived columns (CTAS/MV/internal) and agg-state
        // columns must keep their original VARBINARY semantics.
        if (isOlap && columnDef.isExplicitSqlType() && aggStateDesc == null && typeDef.getType().isScalarType()) {
            ScalarType scalarType = (ScalarType) typeDef.getType();
            if (scalarType.getPrimitiveType() == PrimitiveType.VARBINARY && scalarType.getLength() < 0) {
                typeDef.setType(TypeFactory.createVarbinary(TypeFactory.getOlapMaxVarcharLength()));
            }
        }

        if (aggregateType == AggregateType.SUM) {
            // For the decimal type we extend to decimal128 to avoid overflow
            typeDef.setType(extendedPrecision(typeDef.getType(), Config.enable_legacy_compatibility_for_replication));
        }

        TypeDefAnalyzer.analyze(typeDef, true, allowNativeGeo);

        Type type = typeDef.getType();

        // VARIANT is only an internal representation for reading external catalogs (e.g. Iceberg);
        // it has no native storage write path, so an OLAP column containing VARIANT -- at the top
        // level or nested inside ARRAY/MAP/STRUCT -- is accepted by DDL but aborts the BE on the
        // first insert. ChunkFactory::column_from_field recurses into sub-fields and
        // field_type_dispatch_column still hits its default LOG(FATAL) for TYPE_VARIANT, so a nested
        // VARIANT crashes the node just like a top-level one. Reject any contained VARIANT at DDL for
        // native tables; external engines keep using it for reads (their schema does not go through
        // this OLAP column validation).
        if (isOlap && type.containsVariant()) {
            throw new AnalysisException(
                    String.format("VARIANT is not supported as a column type for OLAP tables: column '%s'", name));
        }

        if (isKey && isOlap && !type.canDistributedBy()) {
            if (type.isFloatingPointType()) {
                throw new AnalysisException(
                        String.format("Invalid data type of key column '%s': '%s', use decimal instead", name, type));
            } else {
                throw new AnalysisException(String.format("Invalid data type of key column '%s': '%s'", name, type));
            }
        }

        // A column is a key column if and only if isKey is true.
        // aggregateType == null does not mean that this is a key column,
        // because when creating a UNIQUE KEY table, aggregateType is implicit.
        if (aggregateType != null && aggregateType != AggregateType.NONE) {
            if (isKey) {
                throw new AnalysisException(
                        String.format("Cannot specify aggregate function '%s' for key column '%s'", aggregateType,
                                name));
            }
            if (!AggregateTypeAnalyzer.checkCompatibility(aggregateType, type)) {
                throw new AnalysisException(
                        String.format("Invalid aggregate function '%s' for '%s'", aggregateType, name));
            }
            // check agg_state_desc
            if (aggregateType == AggregateType.AGG_STATE_UNION) {
                if (aggStateDesc == null) {
                    throw new AnalysisException(
                            String.format("Invalid aggregate function '%s' for '%s'", aggregateType, name));
                }
                // Ensure agg_state_desc is compatible with type
                AggregateFunction aggFunc = getAggregateFunction(aggStateDesc);
                if (aggFunc == null) {
                    throw new AnalysisException(
                            String.format("Invalid aggregate function '%s' for '%s': aggregate function is not found",
                                    aggregateType, name));
                }
                if (!aggFunc.getIntermediateTypeOrReturnType().isFullyCompatible(type)) {
                    throw new AnalysisException(
                            String.format("Invalid aggregate function '%s' for '%s': return type is not compatible, colunm " +
                                            "type: %s, return type: %s",
                                    aggregateType, name, type, aggFunc.getReturnType()));
                }
            }
        } else if (type.isBitmapType() || type.isHllType() || type.isPercentile()) {
            throw new AnalysisException(String.format("No aggregate function specified for '%s'", name));
        }

        if (aggStateDesc != null) {
            if (defaultValueDef.isSet) {
                throw new AnalysisException(String.format("Invalid default value for '%s'", name));
            }
            // not set default value
        }

        if (aggregateType == AggregateType.REPLACE_IF_NOT_NULL) {
            // If aggregate type is REPLACE_IF_NOT_NULL, we set it nullable.
            // If default value is not set, we set it NULL
            columnDef.setAllowNull(true);
        }

        if (!isAllowNull && defaultValueDef == ColumnDef.DefaultValueDef.NULL_DEFAULT_VALUE) {
            throw new AnalysisException(String.format("Invalid default value for '%s'", name));
        }

        if (defaultValueDef.isSet && defaultValueDef.expr != null) {
            try {
                Expr validatedExpr = validateDefaultValue(type, defaultValueDef.expr);
                if (validatedExpr != defaultValueDef.expr) {
                    defaultValueDef.expr = validatedExpr;
                }
            } catch (AnalysisException e) {
                throw new AnalysisException(String.format("Invalid default value for '%s': %s", name, e.getMessage()));
            }
        }
    }

    /**
     * @return associated analyzed aggregate function
     * @throws AnalysisException: when the aggregate function is not found or not an aggregate function
     */
    public static AggregateFunction getAggregateFunction(AggStateDesc aggStateDesc) throws AnalysisException {
        List<Type> argTypes = aggStateDesc.getArgTypes();
        String functionName = aggStateDesc.getFunctionName();
        FunctionParams params = new FunctionParams(false, Lists.newArrayList());
        Type[] argumentTypes = argTypes.toArray(Type[]::new);
        Boolean[] isArgumentConstants = argTypes.stream().map(x -> false).toArray(Boolean[]::new);
        Function result = FunctionAnalyzer.getAnalyzedAggregateFunction(ConnectContext.get(),
                functionName, params, argumentTypes, isArgumentConstants, NodePosition.ZERO);
        if (result == null) {
            throw new AnalysisException(String.format("AggStateType function %s with input %s not found", functionName,
                    argTypes));
        }
        if (!(result instanceof AggregateFunction)) {
            throw new AnalysisException(String.format("AggStateType function %s with input %s found but not an aggregate " +
                    "function", functionName, argTypes));
        }
        return (AggregateFunction) result;
    }

    public static Type extendedPrecision(Type type, boolean legacyCompatible) {
        if (legacyCompatible) {
            return type;
        }

        if (type.isDecimalV3()) {
            return TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL128, 38, ((ScalarType) type).getScalarScale());
        }
        return type;
    }

    public static Expr validateDefaultValue(Type type, Expr defaultExpr) throws AnalysisException {
        if (defaultExpr instanceof StringLiteral) {
            String defaultValue = ((StringLiteral) defaultExpr).getValue();
            Preconditions.checkNotNull(defaultValue);
            // For complex types with string literals, they should be handled as expressions
            if (type.isComplexType()) {
                throw new AnalysisException(
                        String.format("Default value for complex type '%s' requires expression syntax (e.g., [], map{}, row())",
                                type));
            }
            ScalarType scalarType = (ScalarType) type;
            // check if default value is valid. if not, some literal constructor will throw AnalysisException
            PrimitiveType primitiveType = scalarType.getPrimitiveType();
            switch (primitiveType) {
                case TINYINT:
                case SMALLINT:
                case INT:
                case BIGINT, LARGEINT, DATE, DATETIME, BOOLEAN:
                    LiteralExprFactory.create(defaultValue, scalarType);
                    break;
                case FLOAT:
                    FloatLiteral floatLiteral = (FloatLiteral) LiteralExprFactory.create(defaultValue, scalarType);
                    if (floatLiteral.getType().isDouble()) {
                        throw new AnalysisException("Default value will loose precision: " + defaultValue);
                    }
                case DOUBLE:
                    LiteralExprFactory.create(defaultValue, scalarType);
                    break;
                case DECIMALV2:
                case DECIMAL32:
                case DECIMAL64:
                case DECIMAL128:
                case DECIMAL256:
                    DecimalLiteral decimalLiteral = (DecimalLiteral) LiteralExprFactory.create(defaultValue, scalarType);
                    decimalLiteral.checkPrecisionAndScale(scalarType,
                            scalarType.getScalarPrecision(), scalarType.getScalarScale());
                    break;
                case CHAR:
                case VARCHAR:
                    if (defaultValue.length() > scalarType.getLength()) {
                        throw new AnalysisException("Default value is too long: " + defaultValue);
                    }
                    break;
                case HLL:
                case BITMAP:
                case VARBINARY:
                    // HLL, BITMAP and VARBINARY only support empty string "" as default value
                    // Empty string creates: empty HLL object, empty BITMAP object, or 0-byte binary data
                    if (!defaultValue.isEmpty()) {
                        throw new AnalysisException(
                                String.format("Type '%s' only supports empty string \"\" as default value", type));
                    }
                    break;
                case JSON:
                    try (JsonReader reader = new JsonReader(new StringReader(defaultValue))) {
                        // Strict mode: reject non-standard JSON
                        reader.setLenient(false);
                        Streams.parse(reader);
                    } catch (Exception e) {
                        throw new AnalysisException(
                                String.format("Invalid JSON format for default value: %s. Error: %s",
                                        defaultValue, e.getMessage()));
                    }
                    break;
                default:
                    throw new AnalysisException(String.format("Cannot add default value for type '%s'", type));
            }
        } else if (defaultExpr instanceof FunctionCallExpr) {
            FunctionCallExpr functionCallExpr = (FunctionCallExpr) defaultExpr;
            String functionName = functionCallExpr.getFunctionName();
            // for struct type default value
            if ("row".equalsIgnoreCase(functionName)) {
                return validateComplexTypeDefaultValue(type, defaultExpr, false);
            }

            boolean supported = isValidDefaultFunction(functionName + "()");

            if (!supported) {
                throw new AnalysisException(
                        String.format("Default expr for function %s is not supported", functionName));
            }

            // default function current_timestamp currently only support DATETIME type.
            if (FunctionSet.NOW.equalsIgnoreCase(functionName) && type.getPrimitiveType() != PrimitiveType.DATETIME) {
                throw new AnalysisException(String.format("Default function now() for type %s is not supported", type));
            }
            // default function uuid currently only support VARCHAR type.
            if (FunctionSet.UUID.equalsIgnoreCase(functionName) && type.getPrimitiveType() != PrimitiveType.VARCHAR) {
                throw new AnalysisException(String.format("Default function uuid() for type %s is not supported", type));
            }
            if (FunctionSet.UUID.equalsIgnoreCase(functionName) && type.getColumnSize() < 36) {
                throw new AnalysisException("Varchar type length must be greater than 36 for uuid function");
            }
            // default function uuid_numeric currently only support LARGE INT type.
            if (FunctionSet.UUID_NUMERIC.equalsIgnoreCase(functionName) &&
                    type.getPrimitiveType() != PrimitiveType.LARGEINT) {
                throw new AnalysisException(String.format("Default function uuid_numeric() for type %s is not supported",
                        type));
            }
        } else if (defaultExpr instanceof NullLiteral) {
            // nothing to check
        } else if (defaultExpr instanceof ArrayExpr || defaultExpr instanceof MapExpr) {
            return validateComplexTypeDefaultValue(type, defaultExpr, false);
        } else {
            throw new AnalysisException(String.format("Unsupported expr %s for default value", defaultExpr));
        }

        return defaultExpr;
    }

    public static Expr validateComplexTypeDefaultValue(Type columnType, Expr defaultExpr,
                                                       boolean allowOuterCast)
            throws AnalysisException {
        validateComplexTypeDefaultExpressionForm(defaultExpr, allowOuterCast);

        try {
            ExpressionAnalyzer.analyzeExpressionIgnoreSlot(defaultExpr, ConnectContext.get());
        } catch (Exception e) {
            throw new AnalysisException(
                    "Failed to analyze default value expression: " + e.getMessage(), e);
        }

        Type exprType = defaultExpr.getType();
        if (exprType == null) {
            throw new AnalysisException("Cannot determine type of default value expression");
        }

        AnalyzerUtils.replaceNullTypeInExprTree(defaultExpr);
        exprType = defaultExpr.getType();

        if (!TypeManager.canCastTo(exprType, columnType)) {
            throw new AnalysisException(
                    String.format("Default value type %s cannot be cast to column type %s",
                            exprType, columnType));
        }

        if (!exprType.equals(columnType)) {
            return ExprCastFunction.uncheckedCastTo(defaultExpr, columnType);
        }

        return defaultExpr;
    }

    private static void validateComplexTypeDefaultExpressionForm(Expr expr, boolean allowOuterCast)
            throws AnalysisException {
        if (expr instanceof CastExpr castExpr) {
            if (allowOuterCast) {
                validateComplexTypeDefaultExpressionForm(castExpr.getChild(0), true);
                return;
            } else {
                throw new AnalysisException(
                        "CAST expression is not allowed in complex type default value. " +
                                "Type conversion will be handled automatically. " +
                                "Expression: " + ExprToSql.toSql(expr));
            }
        }

        // TODO(stephen): support null default value on subfield
        if (expr instanceof NullLiteral || expr instanceof MaxLiteral) {
            throw new AnalysisException(
                    "NULL literal is not supported in complex type default value. " +
                            "Only constant expressions (literals, arrays, maps, and row()) are allowed.");
        }

        if (expr instanceof LiteralExpr) {
            return;
        }

        if (expr instanceof ArrayExpr arrayExpr) {
            for (Expr child : arrayExpr.getChildren()) {
                validateComplexTypeDefaultExpressionForm(child, allowOuterCast);
            }
            return;
        }

        if (expr instanceof MapExpr mapExpr) {
            for (Expr child : mapExpr.getChildren()) {
                validateComplexTypeDefaultExpressionForm(child, allowOuterCast);
            }
            return;
        }

        if (expr instanceof FunctionCallExpr funcExpr) {
            String funcName = funcExpr.getFnName().toString();

            if (!"row".equalsIgnoreCase(funcName)) {
                throw new AnalysisException(
                        String.format("Function '%s' is not supported in complex type default value. " +
                                        "Only constant expressions (literals, arrays, maps, and row()) are allowed.",
                                funcName));
            }

            for (Expr child : funcExpr.getChildren()) {
                validateComplexTypeDefaultExpressionForm(child, allowOuterCast);
            }
            return;
        }

        throw new AnalysisException(
                String.format("Expression type '%s' is not supported in complex type default value. " +
                        "Only constant expressions (literals, arrays, maps, and row()) are allowed. " +
                        "Expression: %s", expr.getClass().getSimpleName(), ExprToSql.toSql(expr)));
    }

}
