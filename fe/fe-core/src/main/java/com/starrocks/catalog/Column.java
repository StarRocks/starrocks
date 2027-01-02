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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/catalog/Column.java

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package com.starrocks.catalog;

import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.gson.annotations.SerializedName;
import com.starrocks.alter.SchemaChangeHandler;
import com.starrocks.common.CaseSensibility;
import com.starrocks.common.DdlException;
import com.starrocks.common.FeConstants;
import com.starrocks.common.io.Writable;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.persist.ColumnIdExpr;
import com.starrocks.persist.ExpressionSerializedObject;
import com.starrocks.persist.gson.GsonPostProcessable;
import com.starrocks.persist.gson.GsonPreProcessable;
import com.starrocks.persist.image.ProtoEnums;
import com.starrocks.persist.proto.ColumnListPB;
import com.starrocks.persist.proto.ColumnPB;
import com.starrocks.planner.expression.ExprToThrift;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.analyzer.AstToSQLBuilder;
import com.starrocks.sql.analyzer.ColumnDefAnalyzer;
import com.starrocks.sql.ast.AggregateType;
import com.starrocks.sql.ast.ColumnDef;
import com.starrocks.sql.ast.IndexDef;
import com.starrocks.sql.ast.expression.ArrayExpr;
import com.starrocks.sql.ast.expression.CastExpr;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprToSql;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.MapExpr;
import com.starrocks.sql.ast.expression.NullLiteral;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.ast.expression.TypeDef;
import com.starrocks.thrift.TAggStateDesc;
import com.starrocks.thrift.TAggregationType;
import com.starrocks.thrift.TColumn;
import com.starrocks.type.AggStateDesc;
import com.starrocks.type.NullType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.ScalarType;
import com.starrocks.type.Type;
import com.starrocks.type.TypeProtoConverter;
import com.starrocks.type.TypeSerializer;
import org.apache.commons.lang.StringEscapeUtils;
import org.apache.commons.text.translate.UnicodeUnescaper;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import static com.starrocks.catalog.DefaultExpr.isEmptyDefaultTimeFunction;
import static com.starrocks.catalog.DefaultExpr.isValidDefaultTimeFunction;
import static com.starrocks.common.util.DateUtils.DATE_TIME_FORMATTER;

/**
 * This class represents the column-related metadata.
 */
public class Column implements Writable, GsonPreProcessable, GsonPostProcessable {
    private static final Logger LOG = LogManager.getLogger(Column.class);

    public static final String CAN_NOT_CHANGE_DEFAULT_VALUE = "Can not change default value";
    public static final int COLUMN_UNIQUE_ID_INIT_VALUE = -1;

    // logical name, rename will change this name.
    @SerializedName(value = "name")
    private String name;

    // For OLAP Table and its sub classes:
    // When column is created, columnId is same to name.
    // If the column name is changed, the value of name will be updated to the new column name,
    // and the value of columnId remains unchanged.
    //
    // For other tables: columnId is same to name.
    //
    // All references to Column should use columnId instead of name.
    @SerializedName(value = "columnId")
    private ColumnId columnId;
    @SerializedName(value = "uniqueId")
    private int uniqueId;

    @SerializedName(value = "type")
    private Type type;
    // column is key: aggregate type is null
    // column is not key and has no aggregate type: aggregate type is none
    // column is not key and has aggregate type: aggregate type is name of aggregate function.
    @SerializedName(value = "aggregationType")
    private AggregateType aggregationType;
    // aggStateDesc is used for common aggregate function state with intermediate result type in aggregate key model.
    // if aggregationType is AGG_STATE_UNION, aggStateDesc should not be null.
    @SerializedName("aggStateDesc")
    protected AggStateDesc aggStateDesc = null;

    // if isAggregationTypeImplicit is true, the actual aggregation type will not be shown in show create table
    // the key type of table is duplicate or unique: the isAggregationTypeImplicit of value columns are true
    // other cases: the isAggregationTypeImplicit is false
    @SerializedName(value = "isAggregationTypeImplicit")
    private boolean isAggregationTypeImplicit;
    @SerializedName(value = "isKey")
    private boolean isKey;
    @SerializedName(value = "isAllowNull")
    private boolean isAllowNull;
    @SerializedName(value = "isAutoIncrement")
    private boolean isAutoIncrement;
    @SerializedName(value = "defaultValue")
    private String defaultValue;
    // this handle function like now() or simple expression
    @SerializedName(value = "defaultExpr")
    private DefaultExpr defaultExpr;
    @SerializedName(value = "comment")
    private String comment;
    // Define expr may exist in two forms, one is analyzed, and the other is not analyzed.
    // Currently, analyzed define expr is only used when creating materialized views, so the define expr in RollupJob must be
    // analyzed.
    // In other cases, such as define expr in `MaterializedIndexMeta`, it may not be analyzed after being relayed.
    private Expr defineExpr; // use to define column in materialize view
    // physicalName is used to store the physical name of the column in the storage layer.
    // for example, the physical name of a column in a parquet file.
    // used in delta lake column mapping name mode
    @SerializedName(value = "physicalName")
    private String physicalName;

    @SerializedName(value = "materializedColumnExpr")
    private ExpressionSerializedObject generatedColumnExprSerialized;
    private ColumnIdExpr generatedColumnExpr;
    // Missing in legacy metadata: do not infer trusted origin from a user-controlled name.
    @SerializedName("internalGeneratedPartitionColumn")
    private boolean internalGeneratedPartitionColumn = false;
    // Whether this column is a hidden column, hidden columns are used to store some internal data(eg: _ROW_ID).
    @SerializedName(value = "isHidden")
    private boolean isHidden = false;
    // Whether this column is a virtual column, virtual columns are computed during query execution (eg: _tablet_id_).
    // Virtual columns are not persisted and only exist during query analysis and planning.
    private transient boolean isVirtual = false;

    // Indicates whether this column supports meta scan.
    private transient boolean isSupportMetaScan = true;

    // The timestamp when this column is created, the unit should be the same as
    // PhysicalPartition#visibleVersionTime, which is milliseconds by default.
    @SerializedName(value = "createdTime")
    private long createdTime = -1;

    // Only for persist
    public Column() {
        this.name = "";
        this.type = NullType.NULL;
        this.isAggregationTypeImplicit = false;
        this.isKey = false;
        this.uniqueId = -1;
    }

    public Column(String name, Type dataType) {
        this(name, dataType, false, null, null, false, null, "", COLUMN_UNIQUE_ID_INIT_VALUE);
        Preconditions.checkArgument(dataType.isValid());
    }

    public Column(String name, Type dataType, boolean isAllowNull) {
        this(name, dataType, false, null, null, isAllowNull, null, "", COLUMN_UNIQUE_ID_INIT_VALUE);
        Preconditions.checkArgument(dataType.isValid());
    }

    public Column(String name, Type dataType, boolean isAllowNull, String comment) {
        this(name, dataType, false, null, null, isAllowNull, null, comment, COLUMN_UNIQUE_ID_INIT_VALUE);
        Preconditions.checkArgument(dataType.isValid());
    }

    public Column(String name, Type type, boolean isKey, AggregateType aggregateType, String defaultValue,
                  String comment) {
        this(name, type, isKey, aggregateType, null, false,
                new ColumnDef.DefaultValueDef(true, new StringLiteral(defaultValue)), comment,
                COLUMN_UNIQUE_ID_INIT_VALUE);
    }

    public Column(String name, Type type, boolean isKey, AggregateType aggregateType,
                  ColumnDef.DefaultValueDef defaultValue,
                  String comment) {
        this(name, type, isKey, aggregateType, null, false, defaultValue, comment,
                COLUMN_UNIQUE_ID_INIT_VALUE);
    }

    public Column(String name, Type type, boolean isKey, AggregateType aggregateType, boolean isAllowNull,
                  ColumnDef.DefaultValueDef defaultValueDef, String comment) {
        this(name, type, isKey, aggregateType, null, isAllowNull, defaultValueDef, comment,
                COLUMN_UNIQUE_ID_INIT_VALUE);
    }

    public Column(String name, Type type, boolean isKey, AggregateType aggregateType, AggStateDesc aggStateDesc,
                  boolean isAllowNull, ColumnDef.DefaultValueDef defaultValueDef, String comment, int columnUniqId) {
        this(name, type, isKey, aggregateType, aggStateDesc, isAllowNull, defaultValueDef, comment, columnUniqId, "");
    }

    public Column(String name, Type type, boolean isKey, AggregateType aggregateType, AggStateDesc aggStateDesc,
                  boolean isAllowNull, ColumnDef.DefaultValueDef defaultValueDef, String comment, int columnUniqId,
                  String physicalName) {
        this(name, type, isKey, aggregateType, aggStateDesc, isAllowNull, defaultValueDef, comment,
                columnUniqId, physicalName, false);
    }

    public Column(String name, Type type, boolean isKey, AggregateType aggregateType, AggStateDesc aggStateDesc,
                  boolean isAllowNull, ColumnDef.DefaultValueDef defaultValueDef, String comment, int columnUniqId,
                  String physicalName, boolean internalGeneratedPartitionColumn) {
        this.internalGeneratedPartitionColumn = internalGeneratedPartitionColumn;
        this.name = name;
        if (this.name == null) {
            this.name = "";
        }
        this.columnId = ColumnId.create(this.name);
        this.type = type;
        if (this.type == null) {
            this.type = NullType.NULL;
        }
        Preconditions.checkArgument(this.type.isComplexType() ||
                this.type.getPrimitiveType() != PrimitiveType.INVALID_TYPE);

        this.aggregationType = aggregateType;
        if (aggregateType != null && aggregateType == AggregateType.AGG_STATE_UNION) {
            Preconditions.checkArgument(aggStateDesc != null, "aggStateDesc should not be null if " +
                    "aggregation type is AGG_STATE_UNION");
        }
        this.aggStateDesc = aggStateDesc;
        // Aggregate-state metadata belongs to this column, even when the input type is a shared primitive
        // or comes from another column (for example, a view over a synchronous MV).
        if (aggStateDesc != null || this.type.getAggStateDesc() != null) {
            this.type = this.type.clone();
        }
        this.type.setAggStateDesc(aggStateDesc);

        this.isAggregationTypeImplicit = false;
        this.isKey = isKey;
        this.isAllowNull = isAllowNull;
        if (defaultValueDef != null) {
            if (defaultValueDef.expr instanceof StringLiteral) {
                String value = ((StringLiteral) defaultValueDef.expr).getValue();
                if (type != null && type.getPrimitiveType() == PrimitiveType.BOOLEAN) {
                    if (value.equalsIgnoreCase("true")) {
                        this.defaultValue = "1";
                    } else if (value.equalsIgnoreCase("false")) {
                        this.defaultValue = "0";
                    } else {
                        this.defaultValue = value;
                    }
                } else {
                    this.defaultValue = value;
                }
            } else if (defaultValueDef.expr instanceof NullLiteral) {
                // for default value is null or default value is not set the defaultExpr = null
                this.defaultExpr = null;
            } else {
                boolean isExprObject = isComplexTypeExpression(defaultValueDef.expr);
                if (isExprObject) {
                    this.defaultExpr = new DefaultExpr(defaultValueDef.expr);
                } else {
                    this.defaultExpr = new DefaultExpr(ExprToSql.toSql(defaultValueDef.expr), defaultValueDef.hasArguments);
                }
            }
        }
        this.isAutoIncrement = false;
        this.comment = comment;
        this.generatedColumnExpr = null;
        this.uniqueId = columnUniqId;
        this.physicalName = physicalName;
        this.createdTime = System.currentTimeMillis();
    }

    public Column(Column column) {
        this.name = column.getName();
        this.columnId = column.getColumnId();
        this.aggStateDesc = column.aggStateDesc;
        this.type = column.type;
        if (column.aggStateDesc != null || this.type.getAggStateDesc() != null) {
            this.type = this.type.clone();
        }
        this.type.setAggStateDesc(column.aggStateDesc);
        this.aggregationType = column.getAggregationType();
        this.isAggregationTypeImplicit = column.isAggregationTypeImplicit();
        this.isKey = column.isKey();
        this.isAllowNull = column.isAllowNull();
        this.defaultValue = column.getDefaultValue();
        this.comment = column.getComment();
        this.defineExpr = column.getDefineExpr();
        this.defaultExpr = column.defaultExpr;
        Preconditions.checkArgument(this.type.isComplexType() ||
                this.type.getPrimitiveType() != PrimitiveType.INVALID_TYPE);
        this.uniqueId = column.getUniqueId();
        this.generatedColumnExpr = column.generatedColumnExpr;
        this.internalGeneratedPartitionColumn = column.internalGeneratedPartitionColumn;
        this.isHidden = column.isHidden;
        this.createdTime = column.createdTime;
    }

    public Column deepCopy() {
        Column col = new Column(this);
        col.setIsAutoIncrement(this.isAutoIncrement);
        Type newType = type.clone();
        col.setType(newType);
        return col;
    }

    public ColumnDef toColumnDef(Table table) {
        ColumnDef.DefaultValueDef defaultValueDef;
        if (defaultValue != null) {
            defaultValueDef = new ColumnDef.DefaultValueDef(true, new StringLiteral(defaultValue));
        } else {
            if (defaultExpr != null) {
                defaultValueDef = new ColumnDef.DefaultValueDef(true, defaultExpr.obtainExpr());
            } else {
                defaultValueDef = new ColumnDef.DefaultValueDef(false, null);
            }
        }
        return ColumnDef.fromColumn(name, new TypeDef(type), isKey, aggregationType, aggStateDesc, isAllowNull,
                defaultValueDef, isAutoIncrement,
                generatedColumnExpr != null ? generatedColumnExpr.convertToColumnNameExpr(table.getIdToColumn()) : null,
                comment, isInternalGeneratedPartitionColumn());
    }

    public void setName(String newName) {
        this.name = newName;
    }

    public String getName() {
        return this.name;
    }

    public String getNameWithoutPrefix(String prefix, String name) {
        if (name.startsWith(prefix)) {
            return name.substring(prefix.length());
        }
        return name;
    }

    public boolean isNameWithPrefix(String prefix) {
        return this.name.startsWith(prefix);
    }

    /**
     * Structural classification for existing callers and display compatibility. A reserved name
     * does not establish trusted provenance; permission checks must use
     * {@link #isInternalGeneratedPartitionColumn()}.
     */
    public boolean isGeneratedPartitionColumn() {
        return isGeneratedColumn() && isNameWithPrefix(FeConstants.GENERATED_PARTITION_COLUMN_PREFIX);
    }

    /**
     * A generated partition column created by the partition-expression materializer. User columns
     * and legacy metadata without this persisted provenance cannot acquire internal privileges.
     */
    public boolean isInternalGeneratedPartitionColumn() {
        return internalGeneratedPartitionColumn && isGeneratedColumn();
    }

    public void setIsKey(boolean isKey) {
        this.isKey = isKey;
    }

    public boolean isKey() {
        return this.isKey;
    }

    public PrimitiveType getPrimitiveType() {
        return type.getPrimitiveType();
    }

    public void setType(Type type) {
        this.type = type;
    }

    public Type getType() {
        return type;
    }

    public int getStrLen() {
        return ((ScalarType) type).getLength();
    }

    public int getPrecision() {
        return ((ScalarType) type).getScalarPrecision();
    }

    public int getScale() {
        return ((ScalarType) type).getScalarScale();
    }

    public AggregateType getAggregationType() {
        return this.aggregationType;
    }

    public boolean isAggregated() {
        return aggregationType != null && aggregationType != AggregateType.NONE;
    }

    public boolean isAggregationTypeImplicit() {
        return this.isAggregationTypeImplicit;
    }

    public void setAggregationType(AggregateType aggregationType, boolean isAggregationTypeImplicit) {
        this.aggregationType = aggregationType;
        this.isAggregationTypeImplicit = isAggregationTypeImplicit;
    }

    public void setAggregationTypeImplicit(boolean isAggregationTypeImplicit) {
        this.isAggregationTypeImplicit = isAggregationTypeImplicit;
    }

    public boolean isAllowNull() {
        return isAllowNull;
    }

    public boolean isAutoIncrement() {
        return isAutoIncrement;
    }

    public void setIsAllowNull(boolean isAllowNull) {
        this.isAllowNull = isAllowNull;
    }

    public void setIsAutoIncrement(boolean isAutoIncrement) {
        this.isAutoIncrement = isAutoIncrement;
    }

    public DefaultExpr getDefaultExpr() {
        return defaultExpr;
    }

    public void setDefaultValue(String defaultValue) {
        this.defaultValue = defaultValue;
    }

    public String getDefaultValue() {
        if (this.defaultValue == null && this.defaultExpr != null && this.defaultExpr.hasExprObject()) {
            return this.defaultExpr.toSql();
        }
        return this.defaultValue;
    }

    public void setComment(String comment) {
        this.comment = comment;
    }

    public String getComment() {
        return comment;
    }

    // Attention: cause the remove escape character in parser phase, when you want to print the
    // comment, you need add the escape character back
    public String getDisplayComment() {
        return CatalogUtils.addEscapeCharacter(comment);
    }

    public boolean isGeneratedColumn() {
        return generatedColumnExpr != null;
    }

    public boolean isVisible() {
        return !isHidden;
    }

    public boolean isHidden() {
        return isHidden;
    }

    public void setIsHidden(boolean hidden) {
        isHidden = hidden;
    }

    public boolean isVirtual() {
        return isVirtual;
    }

    public void setIsVirtual(boolean virtual) {
        isVirtual = virtual;
    }

    public boolean isSupportMetaScan() {
        return isSupportMetaScan;
    }

    public void setIsSupportMetaScan(boolean supportMetaScan) {
        isSupportMetaScan = supportMetaScan;
    }

    public boolean isShadowColumn() {
        return this.name.startsWith(SchemaChangeHandler.SHADOW_NAME_PREFIX);
    }

    public long getCreatedTime() {
        return createdTime;
    }

    public int getOlapColumnIndexSize() {
        PrimitiveType type = this.getPrimitiveType();
        if (type == PrimitiveType.CHAR) {
            return getStrLen();
        } else {
            return type.getOlapColumnIndexSize();
        }
    }

    public TColumn toThrift() {
        TColumn tColumn = new TColumn();
        tColumn.setColumn_name(this.columnId.getId());
        tColumn.setIndex_len(this.getOlapColumnIndexSize());
        tColumn.setType_desc(TypeSerializer.toThrift(this.type));
        if (null != this.aggregationType) {
            tColumn.setAggregation_type(toThrift(aggregationType));
        }
        if (null != this.aggStateDesc) {
            TAggStateDesc tAggStateDesc = TypeSerializer.toThrift(this.aggStateDesc);
            tColumn.setAgg_state_desc(tAggStateDesc);
        }
        tColumn.setIs_key(this.isKey);
        tColumn.setIs_allow_null(this.isAllowNull);
        tColumn.setIs_auto_increment(this.isAutoIncrement);
        if (this.defaultExpr != null && this.defaultExpr.getExprObject() != null) {
            tColumn.setDefault_expr(ExprToThrift.treeToThrift(this.defaultExpr.getExprObject()));
        } else if (this.defaultValue != null) {
            tColumn.setDefault_value(this.defaultValue);
        }

        // The define expr does not need to be serialized here for now.
        // At present, only serialized(analyzed) define expr is directly used when creating a materialized view.
        // It will not be used here, but through another structure `TAlterMaterializedViewParam`.

        // scalar type or nested type
        // If this field is set, column_type will be ignored.
        tColumn.setType_desc(TypeSerializer.toThrift(type));
        tColumn.setCol_unique_id(uniqueId);

        return tColumn;
    }

    public TAggregationType toThrift(AggregateType aggregateType) {
        switch (aggregateType) {
            case SUM:
                return TAggregationType.SUM;
            case MAX:
                return TAggregationType.MAX;
            case MIN:
                return TAggregationType.MIN;
            case REPLACE:
                return TAggregationType.REPLACE;
            case REPLACE_IF_NOT_NULL:
                return TAggregationType.REPLACE_IF_NOT_NULL;
            case NONE:
                return TAggregationType.NONE;
            case HLL_UNION:
                return TAggregationType.HLL_UNION;
            case BITMAP_UNION:
                return TAggregationType.BITMAP_UNION;
            case PERCENTILE_UNION:
                return TAggregationType.PERCENTILE_UNION;
            case AGG_STATE_UNION:
                return TAggregationType.AGG_STATE_UNION;
            default:
                return null;
        }
    }

    public void checkSchemaChangeAllowed(Column other) throws DdlException {
        if (other.isGeneratedColumn()) {
            return;
        }

        if (Strings.isNullOrEmpty(other.name)) {
            throw new DdlException("Dest column name is empty");
        }

        if (!SchemaChangeTypeCompatibility.isSchemaChangeAllowed(type, other.type)) {
            throw new DdlException("Can not change " + getType() + " to " + other.getType());
        }

        if (this.aggregationType != other.aggregationType) {
            throw new DdlException("Can not change aggregation type");
        }
        if (this.aggStateDesc != null && !this.aggStateDesc.equals(other.aggStateDesc)) {
            throw new DdlException("Can not change aggregation state desc type");
        }

        if (this.isAllowNull && !other.isAllowNull) {
            throw new DdlException("Can not change from nullable to non-nullable");
        }

        // Adding a default value to a column without a default value is not supported
        if (!this.isSameDefaultValue(other)) {
            throw new DdlException(CAN_NOT_CHANGE_DEFAULT_VALUE);
        }

        if ((getPrimitiveType() == PrimitiveType.VARCHAR && other.getPrimitiveType() == PrimitiveType.VARCHAR)
                || (getPrimitiveType() == PrimitiveType.CHAR && other.getPrimitiveType() == PrimitiveType.VARCHAR)
                || (getPrimitiveType() == PrimitiveType.CHAR && other.getPrimitiveType() == PrimitiveType.CHAR)) {
            if (getStrLen() > other.getStrLen()) {
                throw new DdlException("Cannot shorten string length");
            }
        }
        if (getPrimitiveType().isJsonType() && other.getPrimitiveType().isCharFamily()) {
            if (other.getStrLen() < getPrimitiveType().getTypeSize()) {
                throw new DdlException("JSON needs minimum length of " + getPrimitiveType().getTypeSize());
            }
        }
    }

    private boolean isSameDefaultValue(Column other) {

        DefaultValueType thisDefaultValueType = this.getDefaultValueType();
        DefaultValueType otherDefaultValueType = other.getDefaultValueType();

        if (thisDefaultValueType != otherDefaultValueType) {
            return false;
        }

        if (thisDefaultValueType == DefaultValueType.VARY) {
            return this.getDefaultExpr().getExpr().equalsIgnoreCase(other.getDefaultExpr().getExpr());
        } else if (this.getDefaultValueType() == DefaultValueType.CONST) {
            if (this.getDefaultValue() != null && other.getDefaultValue() != null) {
                return this.getDefaultValue().equals(other.getDefaultValue());
            } else if (this.getDefaultExpr() != null && other.getDefaultExpr() != null) {
                return this.getDefaultExpr().getExpr().equalsIgnoreCase(other.getDefaultExpr().getExpr());
            } else {
                return false;
            }
        }
        return true;
    }

    public boolean nameEquals(String otherColName, boolean ignorePrefix) {
        if (CaseSensibility.COLUMN.getCaseSensibility()) {
            if (!ignorePrefix) {
                return name.equals(otherColName);
            } else {
                return removeNamePrefix(name).equals(removeNamePrefix(otherColName));
            }
        } else {
            if (!ignorePrefix) {
                return name.equalsIgnoreCase(otherColName);
            } else {
                return removeNamePrefix(name).equalsIgnoreCase(removeNamePrefix(otherColName));
            }
        }
    }

    public static String removeNamePrefix(String colName) {
        if (colName.startsWith(SchemaChangeHandler.SHADOW_NAME_PREFIX)) {
            return colName.substring(SchemaChangeHandler.SHADOW_NAME_PREFIX.length());
        }
        return colName;
    }

    public Expr getDefineExpr() {
        return defineExpr;
    }

    public void setDefineExpr(Expr expr) {
        defineExpr = expr;
    }

    public Expr getGeneratedColumnExpr(Map<ColumnId, Column> idToColumn) {
        if (generatedColumnExpr == null) {
            return null;
        }
        Expr expr = generatedColumnExpr.convertToColumnNameExpr(idToColumn).clone();
        expr.setType(type);
        return expr;
    }

    public Expr getGeneratedColumnExpr(List<Column> schema) {
        if (generatedColumnExpr == null) {
            return null;
        }
        Expr res = generatedColumnExpr.convertToColumnNameExpr(schema).clone();
        res.setType(type);
        return res;
    }

    /**
     * The generated-column expression as stored, shared and read-only: its column names may be stale after a rename.
     * For a reader that needs no column names; others use {@link #getGeneratedColumnExpr(Map)}.
     */
    public Expr getStoredGeneratedColumnExpr() {
        return generatedColumnExpr == null ? null : generatedColumnExpr.getExpr();
    }

    public void setGeneratedColumnExpr(ColumnIdExpr expr) {
        generatedColumnExpr = expr;
    }

    public List<SlotRef> getRefColumns() {
        List<SlotRef> slots = new ArrayList<>();
        if (defineExpr == null) {
            return null;
        } else {
            defineExpr.collect(SlotRef.class, slots);
            return slots;
        }
    }

    public List<SlotRef> getGeneratedColumnRef(Map<ColumnId, Column> idToColumn) {
        List<SlotRef> slots = new ArrayList<>();
        if (generatedColumnExpr == null) {
            return null;
        } else {
            generatedColumnExpr.convertToColumnNameExpr(idToColumn).collect(SlotRef.class, slots);
            return slots;
        }
    }

    public String toSql(Map<ColumnId, Column> idToColumn) {
        StringBuilder sb = new StringBuilder();
        sb.append("`").append(name).append("` ");
        String typeStr = type.toSql();
        sb.append(typeStr).append(" ");
        if (isAggregated() && !isAggregationTypeImplicit) {
            if (aggregationType == AggregateType.AGG_STATE_UNION) {
                sb.append(aggStateDesc.toSql()).append(" ");
            } else {
                sb.append(aggregationType.name()).append(" ");
            }
        }
        if (isAllowNull) {
            sb.append("NULL ");
        } else {
            sb.append("NOT NULL ");
        }
        if (defaultExpr == null && isAutoIncrement) {
            sb.append("AUTO_INCREMENT ");
        } else if (defaultExpr != null) {
            if (defaultExpr.hasExprObject()) {
                sb.append("DEFAULT ").append(defaultExpr.toSql()).append(" ");
            } else if (isValidDefaultTimeFunction(defaultExpr.getExpr())) {
                // compatible with mysql
                if (defaultExpr.hasArgs()) {
                    sb.append("DEFAULT ").append(defaultExpr.getExpr()).append(" ");
                } else {
                    sb.append("DEFAULT ").append("CURRENT_TIMESTAMP").append(" ");
                }
            } else {
                sb.append("DEFAULT ").append("(").append(defaultExpr.getExpr()).append(") ");
            }
        } else if (defaultValue != null && !type.isOnlyMetricType()) {
            sb.append("DEFAULT \"").append(new UnicodeUnescaper().translate(StringEscapeUtils.escapeJava(defaultValue)))
                    .append("\" ");
        } else if (isGeneratedColumn()) {
            String generatedColumnSql;
            if (idToColumn != null) {
                generatedColumnSql = AstToSQLBuilder.toSQL(generatedColumnExpr.convertToColumnNameExpr(idToColumn));
            } else {
                generatedColumnSql = generatedColumnExpr.toSql();
            }
            sb.append("AS ").append(generatedColumnSql).append(" ");
        }
        sb.append("COMMENT \"").append(getDisplayComment()).append("\"");

        return sb.toString();
    }

    public enum DefaultValueType {
        NULL,       // default value is not set or default value is null
        CONST,      // const expr e.g. default "1" or [1, 2, 3]
        VARY        // variable expr e.g. uuid() function
    }

    public DefaultValueType getDefaultValueType() {
        if (defaultExpr != null) {
            if (isEmptyDefaultTimeFunction(defaultExpr)) {
                return DefaultValueType.CONST;
            } else if (defaultExpr.hasExprObject()) {
                return DefaultValueType.CONST;
            } else {
                return DefaultValueType.VARY;
            }
        } else if (defaultValue != null) {
            return DefaultValueType.CONST;
        }
        return DefaultValueType.NULL;
    }

    // if the column have a default value or default expr can be calculated like now(). return calculated value
    // else for a batch of every row different like uuid(). return null
    // consistency requires ConnectContext.get() != null to assurance
    // This function is only used to a const default value like "-1" or now().
    // If the default value is uuid(), this function is not suitable.
    public String calculatedDefaultValue() {
        if (defaultExpr != null) {
            if (isEmptyDefaultTimeFunction(defaultExpr)) {
                // current transaction time
                if (ConnectContext.get() != null) {
                    LocalDateTime localDateTime = Instant.ofEpochMilli(ConnectContext.get().getStartTime())
                            .atZone(TimeUtils.getTimeZone().toZoneId()).toLocalDateTime();
                    return localDateTime.format(DATE_TIME_FORMATTER);
                } else {
                    // should not run up here
                    return LocalDateTime.now().format(DATE_TIME_FORMATTER);
                }
            }
        }

        if (defaultValue != null) {
            return defaultValue;
        }

        return null;
    }

    // if the column have a default value or default expr can be calculated like now(). return calculated value
    // else for a batch of every row different like uuid(). return null
    // require specify currentTimestamp. this will get the default value of the incoming time
    // base on the incoming time
    // This function is only used to a const default value like "-1" or now().
    // If the default value is uuid(), this function is not suitable.
    public String calculatedDefaultValueWithTime(long currentTimestamp) {
        if (defaultExpr != null) {
            if (isEmptyDefaultTimeFunction(defaultExpr)) {
                LocalDateTime localDateTime = Instant.ofEpochMilli(currentTimestamp)
                        .atZone(TimeUtils.getTimeZone().toZoneId()).toLocalDateTime();
                return localDateTime.format(DATE_TIME_FORMATTER);
            } else if (defaultExpr.hasExprObject()) {
                // For expr object type default expressions, return null
                // The actual default value will be evaluated in BE from TExpr
                return null;
            }
        }

        if (defaultValue != null) {
            return defaultValue;
        }

        return null;
    }

    public String getMetaDefaultValue(List<String> extras) {
        // Generator expressions must win over any materialized defaultValue: schema-change paths freeze
        // ALTER-time into defaultValue so BE can backfill existing rows, but metadata callers (DESCRIBE,
        // information_schema.columns) must still report the generator, not the frozen literal.
        if (defaultExpr != null && isEmptyDefaultTimeFunction(defaultExpr)) {
            if (extras != null) {
                extras.add("DEFAULT_GENERATED");
            }
            return "CURRENT_TIMESTAMP";
        }
        if (defaultValue != null) {
            return defaultValue;
        }
        if (defaultExpr != null) {
            if (defaultExpr.hasExprObject()) {
                return defaultExpr.toSql();
            }
            if (extras != null) {
                extras.add("DEFAULT_GENERATED");
            }
            return defaultExpr.getExpr();
        }
        return null;
    }

    public String toSqlWithoutAggregateTypeName(Map<ColumnId, Column> idToColumn) {
        StringBuilder sb = new StringBuilder();
        sb.append("`").append(name).append("` ");
        String typeStr = type.toSql();
        sb.append(typeStr).append(" ");
        if (isAllowNull) {
            sb.append("NULL ");
        } else {
            sb.append("NOT NULL ");
        }
        if (defaultExpr == null) {
            if (isAutoIncrement) {
                sb.append("AUTO_INCREMENT ");
            }
            if (defaultValue != null && !type.isOnlyMetricType()) {
                sb.append("DEFAULT \"").append(new UnicodeUnescaper().translate(StringEscapeUtils.escapeJava(defaultValue)))
                        .append("\" ");
            }
        } else {
            if (defaultExpr.hasExprObject()) {
                sb.append("DEFAULT ").append(defaultExpr.toSql()).append(" ");
            } else if (isValidDefaultTimeFunction(defaultExpr.getExpr())) {
                // compatible with mysql
                if (defaultExpr.hasArgs()) {
                    sb.append("DEFAULT ").append(defaultExpr.getExpr()).append(" ");
                } else {
                    sb.append("DEFAULT ").append("CURRENT_TIMESTAMP").append(" ");
                }
            } else {
                sb.append("DEFAULT ").append("(").append(defaultExpr.getExpr()).append(") ");
            }
        }
        if (isGeneratedColumn()) {
            String generatedColumnSql;
            if (idToColumn != null) {
                generatedColumnSql = AstToSQLBuilder.toSQL(generatedColumnExpr.convertToColumnNameExpr(idToColumn));
            } else {
                generatedColumnSql = generatedColumnExpr.toSql();
            }
            sb.append("AS ").append(generatedColumnSql).append(" ");
        }
        sb.append("COMMENT \"").append(getDisplayComment()).append("\"");

        return sb.toString();
    }

    @Override
    public String toString() {
        return toSql(null);
    }

    @Override
    public int hashCode() {
        return Objects.hash(this.columnId.getId().toLowerCase(), this.type);
    }

    @Override
    public boolean equals(Object obj) {
        if (!equalsIgnoreComment(obj)) {
            return false;
        }

        Column other = (Column) obj;
        return comment == null ? other.comment == null : comment.equals(other.getComment());
    }

    public boolean equalsIgnoreComment(Object obj) {
        if (obj == this) {
            return true;
        }
        if (!(obj instanceof Column)) {
            return false;
        }

        Column other = (Column) obj;

        if (!this.name.equalsIgnoreCase(other.getName())) {
            return false;
        }
        if (!this.getType().equals(other.getType())) {
            return false;
        }
        if (this.internalGeneratedPartitionColumn != other.internalGeneratedPartitionColumn) {
            return false;
        }
        if (this.aggregationType != other.getAggregationType()) {
            return false;
        }
        if (this.aggStateDesc != null && !this.aggStateDesc.equals(other.aggStateDesc)) {
            return false;
        }
        if (this.isAggregationTypeImplicit != other.isAggregationTypeImplicit()) {
            return false;
        }
        if (this.isKey != other.isKey()) {
            return false;
        }
        if (this.isAllowNull != other.isAllowNull) {
            return false;
        }
        if (!this.isSameDefaultValue(other)) {
            return false;
        }
        if (this.isGeneratedColumn() != other.isGeneratedColumn()) {
            return false;
        }
        if (this.isGeneratedColumn() &&
                !this.generatedColumnExpr.equals(other.generatedColumnExpr)) {
            return false;
        }
        return this.isHidden == other.isHidden();
    }

    /**
     * Whether {@code other} differs from this column in {@link #isKey()} only -- i.e. a pure keyness
     * flip. Every other column attribute that {@link #equals(Object)} considers must be identical,
     * except: the comment is intentionally ignored (a comment change is not a keyness flip but must
     * not block one either), and the aggregation type is compared keyness-tolerantly so that the
     * null vs NONE artifact a key/value distinction carries is not treated as a real change. A real
     * aggregation function (e.g. an AGG value column carrying SUM) therefore is NOT a keyness flip.
     *
     * <p>Maintenance: this attribute list must stay in sync with the column's compatibility checks
     * (the fields {@link #equals(Object)} considers). If a new column attribute is added there but not
     * here, a MODIFY COLUMN that changes only that new attribute would be misclassified as a pure
     * keyness flip and routed to the range rewrite, bypassing finalAnalyze's compatibility validation.
     */
    public boolean differsOnlyInKeyness(Column other) {
        if (other == null) {
            return false;
        }
        if (!this.name.equalsIgnoreCase(other.getName())) {
            return false;
        }
        if (!this.getType().equals(other.getType())) {
            return false;
        }
        if (this.internalGeneratedPartitionColumn != other.internalGeneratedPartitionColumn) {
            return false;
        }
        if (!(this.aggregationType == other.aggregationType ||
                (AggregateType.isNullOrNone(this.aggregationType) &&
                        AggregateType.isNullOrNone(other.getAggregationType())))) {
            return false;
        }
        if (this.aggStateDesc != null && !this.aggStateDesc.equals(other.aggStateDesc)) {
            return false;
        }
        if (this.isAllowNull != other.isAllowNull) {
            return false;
        }
        if (!this.isSameDefaultValue(other)) {
            return false;
        }
        if (this.isGeneratedColumn() != other.isGeneratedColumn()) {
            return false;
        }
        if (this.isGeneratedColumn() &&
                !this.generatedColumnExpr.equals(other.generatedColumnExpr)) {
            return false;
        }
        if (this.isAutoIncrement != other.isAutoIncrement) {
            return false;
        }
        return this.isHidden == other.isHidden();
    }

    /**
     * Whether {@code other} differs from this column in {@link #getType()} ONLY -- i.e. a pure type
     * change. Every other column attribute {@link #equals(Object)} considers must be identical,
     * including {@link #isKey()} (keyness unchanged), except the comment (ignored, as in
     * {@link #differsOnlyInKeyness}). The type is intentionally NOT compared here; the caller decides
     * whether the type change is an allowed conversion (e.g. an order-preserving integer widen).
     *
     * <p>Maintenance: like {@link #differsOnlyInKeyness}, this attribute list must stay in sync with
     * the column's compatibility checks (the fields {@link #equals(Object)} considers). If a new
     * attribute is added there but not here, a MODIFY COLUMN that changes only that new attribute
     * would be misclassified as a pure type change.
     */
    public boolean differsOnlyInType(Column other) {
        if (other == null) {
            return false;
        }
        if (!this.name.equalsIgnoreCase(other.getName())) {
            return false;
        }
        if (this.isKey != other.isKey) {
            return false;
        }
        if (this.internalGeneratedPartitionColumn != other.internalGeneratedPartitionColumn) {
            return false;
        }
        if (!(this.aggregationType == other.aggregationType ||
                (AggregateType.isNullOrNone(this.aggregationType) &&
                        AggregateType.isNullOrNone(other.getAggregationType())))) {
            return false;
        }
        if (this.aggStateDesc != null && !this.aggStateDesc.equals(other.aggStateDesc)) {
            return false;
        }
        if (this.isAllowNull != other.isAllowNull) {
            return false;
        }
        if (!this.isSameDefaultValue(other)) {
            return false;
        }
        if (this.isGeneratedColumn() != other.isGeneratedColumn()) {
            return false;
        }
        if (this.isGeneratedColumn() &&
                !this.generatedColumnExpr.equals(other.generatedColumnExpr)) {
            return false;
        }
        if (this.isAutoIncrement != other.isAutoIncrement) {
            return false;
        }
        return this.isHidden == other.isHidden();
    }

    public boolean isSchemaCompatible(Column other) {
        if (!this.name.equalsIgnoreCase(other.getName())) {
            return false;
        }
        if (!this.getType().equals(other.getType())) {
            return false;
        }
        if (this.internalGeneratedPartitionColumn != other.internalGeneratedPartitionColumn) {
            return false;
        }
        if (!(aggregationType == other.aggregationType || (AggregateType.isNullOrNone(aggregationType) &&
                AggregateType.isNullOrNone(other.getAggregationType())))) {
            return false;
        }
        if (this.aggStateDesc != null && !this.aggStateDesc.equals(other.aggStateDesc)) {
            return false;
        }
        if (this.isAggregationTypeImplicit != other.isAggregationTypeImplicit()) {
            return false;
        }
        if (this.isKey != other.isKey()) {
            return false;
        }
        if (this.isAllowNull != other.isAllowNull) {
            return false;
        }
        return true;
    }

    public String generatedColumnExprToString() {
        if (generatedColumnExprSerialized != null && generatedColumnExprSerialized.getExpressionSql() != null) {
            return generatedColumnExprSerialized.deserialize().toSql();
        }
        return null;
    }

    @Override
    public void gsonPostProcess() throws IOException {
        if (generatedColumnExprSerialized != null && generatedColumnExprSerialized.getExpressionSql() != null) {
            generatedColumnExpr = generatedColumnExprSerialized.deserialize();
        }
        rebuildTransientState();
    }

    /**
     * Derives the in-memory state that is not persisted from the fields that are. Shared by the GSON hook and
     * {@link #fromProto}.
     */
    private void rebuildTransientState() {
        if (columnId == null || Strings.isNullOrEmpty(columnId.getId())) {
            columnId = ColumnId.create(name);
        }
        if (this.aggStateDesc != null) {
            this.type.setAggStateDesc(this.aggStateDesc);
        }
        if (defaultExpr != null && defaultExpr.hasExprObject() && defaultExpr.getExprObject() != null) {
            try {
                Expr validatedExpr = ColumnDefAnalyzer.validateComplexTypeDefaultValue(
                        type, defaultExpr.getExprObject(), true);
                defaultExpr.setExprObject(validatedExpr);
            } catch (Exception e) {
                LOG.warn("Failed to re-validate complex default expression for column {}: {}", name, e.getMessage());
            }
        }
    }

    @Override
    public void gsonPreProcess() throws IOException {
        if (generatedColumnExpr != null) {
            generatedColumnExprSerialized = ExpressionSerializedObject.create(generatedColumnExpr);
        }
    }

    public ColumnPB toProto() {
        ColumnPB.Builder builder = ColumnPB.newBuilder()
                .setUniqueId(uniqueId)
                .setIsAggregationTypeImplicit(isAggregationTypeImplicit)
                .setIsKey(isKey)
                .setIsAllowNull(isAllowNull)
                .setIsAutoIncrement(isAutoIncrement)
                .setIsHidden(isHidden)
                .setCreatedTime(createdTime);
        if (name != null) {
            builder.setName(name);
        }
        if (type != null) {
            builder.setType(TypeProtoConverter.toProto(type));
        }
        if (columnId != null && columnId.getId() != null) {
            builder.setColumnId(columnId.getId());
        }
        if (aggregationType != null) {
            builder.setAggregationType(ProtoEnums.toProto(aggregationType, ColumnPB.AggregateType.class));
        }
        if (aggStateDesc != null) {
            builder.setAggStateDesc(TypeProtoConverter.toProto(aggStateDesc));
        }
        if (defaultValue != null) {
            builder.setDefaultValue(defaultValue);
        }
        if (defaultExpr != null) {
            builder.setDefaultExpr(defaultExpr.toProto());
        }
        if (comment != null) {
            builder.setComment(comment);
        }
        if (physicalName != null) {
            builder.setPhysicalName(physicalName);
        }
        // Same rule as gsonPreProcess: the live expression wins over the serialized form it was loaded from.
        ExpressionSerializedObject generated = generatedColumnExpr != null
                ? ExpressionSerializedObject.create(generatedColumnExpr) : generatedColumnExprSerialized;
        if (generated != null && generated.getExpressionSql() != null) {
            builder.setGeneratedColumnExpr(generated.getExpressionSql());
        }
        return builder.build();
    }

    public static Column fromProto(ColumnPB pb) {
        Column column = new Column();
        column.name = pb.getName();
        if (pb.hasColumnId()) {
            column.columnId = ColumnId.create(pb.getColumnId());
        }
        if (pb.hasUniqueId()) {
            column.uniqueId = pb.getUniqueId();
        }
        if (pb.hasType()) {
            column.type = TypeProtoConverter.fromProto(pb.getType());
        } else {
            LOG.warn("Missing type for image column {}", column.name);
        }
        if (pb.hasAggregationType()) {
            column.aggregationType = ProtoEnums.fromProto(pb.getAggregationType(), pb.getAggregationTypeValue(),
                    AggregateType.class, column.aggregationType);
        }
        // A missing column type leaves the shared NullType singleton in place.
        if (pb.hasType() && pb.hasAggStateDesc()) {
            column.aggStateDesc = TypeProtoConverter.fromProto(pb.getAggStateDesc());
        }
        if (pb.hasIsAggregationTypeImplicit()) {
            column.isAggregationTypeImplicit = pb.getIsAggregationTypeImplicit();
        }
        if (pb.hasIsKey()) {
            column.isKey = pb.getIsKey();
        }
        if (pb.hasIsAllowNull()) {
            column.isAllowNull = pb.getIsAllowNull();
        }
        if (pb.hasIsAutoIncrement()) {
            column.isAutoIncrement = pb.getIsAutoIncrement();
        }
        if (pb.hasDefaultValue()) {
            column.defaultValue = pb.getDefaultValue();
        }
        if (pb.hasDefaultExpr()) {
            column.defaultExpr = DefaultExpr.fromProto(pb.getDefaultExpr());
        }
        if (pb.hasComment()) {
            column.comment = pb.getComment();
        }
        if (pb.hasPhysicalName()) {
            column.physicalName = pb.getPhysicalName();
        }
        if (pb.hasGeneratedColumnExpr()) {
            column.generatedColumnExprSerialized = new ExpressionSerializedObject(pb.getGeneratedColumnExpr());
            try {
                column.generatedColumnExpr = column.generatedColumnExprSerialized.deserialize();
            } catch (RuntimeException e) {
                LOG.warn("Failed to restore generated expression for column {}", column.name, e);
            }
        }
        if (pb.hasIsHidden()) {
            column.isHidden = pb.getIsHidden();
        }
        if (pb.hasCreatedTime()) {
            column.createdTime = pb.getCreatedTime();
        }
        column.rebuildTransientState();
        return column;
    }

    public ColumnId getColumnId() {
        return columnId;
    }

    public void setColumnId(ColumnId cId) {
        this.columnId = ColumnId.create(cId.getId());
    }

    public void setUniqueId(int colUniqueId) {
        this.uniqueId = colUniqueId;
    }

    public int getUniqueId() {
        return this.uniqueId;
    }

    public String getPhysicalName() {
        return physicalName;
    }

    // return max unique id of all fields
    public int getMaxUniqueId() {
        return Math.max(this.uniqueId, type.getMaxUniqueId());
    }

    public void setIndexFlag(TColumn tColumn, List<Index> indexes, Set<ColumnId> bfColumns,
                             Set<ColumnId> zstdCompressionColumns, Map<ColumnId, Integer> zstdCompressionPageSizes) {
        for (Index index : indexes) {
            if (index.getIndexType() == IndexDef.IndexType.BITMAP) {
                List<ColumnId> columns = index.getColumns();
                if (tColumn.getColumn_name().equalsIgnoreCase(columns.get(0).getId())) {
                    tColumn.setHas_bitmap_index(true);
                }
            }
        }
        if (bfColumns != null && bfColumns.contains(this.columnId)) {
            tColumn.setIs_bloom_filter_column(true);
        }
        if (zstdCompressionColumns != null && zstdCompressionColumns.contains(this.columnId)) {
            tColumn.setUse_zstd_compression(true);
            // the page size travels with the flag: a writer that gets the flag without it
            // compresses the column with ZSTD at the default page size, which is not what
            // the table asked for.
            Integer pageSize = zstdCompressionPageSizes == null ? null : zstdCompressionPageSizes.get(this.columnId);
            if (pageSize != null && pageSize > 0) {
                tColumn.setZstd_compression_page_size(pageSize);
            }
        }
    }

    public AggStateDesc getAggStateDesc() {
        return this.aggStateDesc;
    }

    private static boolean isComplexTypeExpression(Expr expr) {
        Expr unwrapped = expr;
        if (expr instanceof CastExpr) {
            unwrapped = expr.getChild(0);
        }

        if (unwrapped instanceof ArrayExpr || unwrapped instanceof MapExpr) {
            return true;
        }

        if (unwrapped instanceof FunctionCallExpr) {
            String functionName = ((FunctionCallExpr) unwrapped).getFunctionName();
            return "row".equalsIgnoreCase(functionName);
        }
        return false;
    }

    /** Image v3 form of a list of columns that can be null: the wrapper keeps the null / empty distinction. */
    public static ColumnListPB toListProto(List<Column> columns) {
        ColumnListPB.Builder builder = ColumnListPB.newBuilder();
        for (Column column : columns) {
            builder.addColumns(column.toProto());
        }
        return builder.build();
    }

    public static List<Column> fromListProto(ColumnListPB pb) {
        List<Column> columns = new ArrayList<>(pb.getColumnsCount());
        for (ColumnPB column : pb.getColumnsList()) {
            columns.add(fromProto(column));
        }
        return columns;
    }
}
