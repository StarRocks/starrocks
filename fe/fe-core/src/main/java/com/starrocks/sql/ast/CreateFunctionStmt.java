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

package com.starrocks.sql.ast;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSortedMap;
import com.starrocks.catalog.Function;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.TypeDef;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.type.PrimitiveType;

import java.util.HashMap;
import java.util.Map;

// create a user define function
public class CreateFunctionStmt extends DdlStmt {
    public static final String FILE_KEY = "file";
    public static final String SYMBOL_KEY = "symbol";
    public static final String MD5_CHECKSUM = "md5";
    public static final String TYPE_KEY = "type";
    public static final String ISOLATION_KEY = "isolation";
    public static final String ISOLATION_SHARED = "shared";
    public static final String ISOLATION_ISOLATED = "isolated";
    // "strict" = "true": a NULL argument makes the result NULL without calling the function (RETURNS NULL ON NULL
    // INPUT in the SQL standard). Only for scalar UDFs; false is the default.
    public static final String STRICT_KEY = "strict";
    // For Python UDFs: connect to this user-provided Arrow Flight worker service URL instead of
    // spawning a local worker. The user runs and isolates that worker service themselves.
    public static final String SERVICE_URL_KEY = "service_url";
    public static final String INTERMEDIATE_KEY = "intermediate";
    public static final String TYPE_STARROCKS_JAR = "StarrocksJar";
    public static final String TYPE_STARROCKS_PYTHON = "Python";
    public static final String TYPE_STARROCKS_WASM = "Wasm";
    public static final String EVAL_METHOD_NAME = "evaluate";
    public static final String CREATE_METHOD_NAME = "create";
    public static final String DESTROY_METHOD_NAME = "destroy";
    public static final String SERIALIZE_METHOD_NAME = "serialize";
    public static final String UPDATE_METHOD_NAME = "update";
    public static final String MERGE_METHOD_NAME = "merge";
    public static final String FINALIZE_METHOD_NAME = "finalize";
    public static final String STATE_CLASS_NAME = "State";
    public static final String SERIALIZE_LENGTH_METHOD_NAME = "serializeLength";
    public static final String RETURN_FIELD_NAME = "Return";
    public static final String WINDOW_UPDATE_METHOD_NAME = "windowUpdate";
    public static final String IS_ANALYTIC_NAME = "analytic";
    public static final String PROCESS_METHOD_NAME = "process";
    public static final String INPUT_TYPE = "input";
    // Values for the INPUT_TYPE property.
    public static final String INPUT_TYPE_SCALAR = "scalar";
    public static final String INPUT_TYPE_ARROW = "arrow";

    private final FunctionRef functionRef;
    private final boolean isAggregate;
    private final boolean isTable;
    private final FunctionArgsDef argsDef;
    private final TypeDef returnType;
    private final Map<String, String> properties;
    private String content;
    private final boolean shouldReplaceIfExists;
    private final boolean createIfNotExists;

    private Expr expr;

    // needed item set after analyzed
    private Function function;

    private static final ImmutableMap<PrimitiveType, Class<?>> PRIMITIVE_TYPE_TO_JAVA_CLASS_TYPE =
            new ImmutableMap.Builder<PrimitiveType, Class<?>>()
                    .put(PrimitiveType.BOOLEAN, Boolean.class)
                    .put(PrimitiveType.TINYINT, Byte.class)
                    .put(PrimitiveType.SMALLINT, Short.class)
                    .put(PrimitiveType.INT, Integer.class)
                    .put(PrimitiveType.FLOAT, Float.class)
                    .put(PrimitiveType.DOUBLE, Double.class)
                    .put(PrimitiveType.BIGINT, Long.class)
                    .put(PrimitiveType.CHAR, String.class)
                    .put(PrimitiveType.VARCHAR, String.class)
                    .put(PrimitiveType.DECIMAL32, java.math.BigDecimal.class)
                    .put(PrimitiveType.DECIMAL64, java.math.BigDecimal.class)
                    .put(PrimitiveType.DECIMAL128, java.math.BigDecimal.class)
                    .put(PrimitiveType.DECIMAL256, java.math.BigDecimal.class)
                    .build();

    public CreateFunctionStmt(String functionType,
                              FunctionRef functionRef,
                              FunctionArgsDef argsDef,
                              TypeDef returnType,
                              Map<String, String> properties,
                              String content,
                              boolean shouldReplaceIfExists,
                              boolean createIfNotExists) {
        this(functionType,
                functionRef,
                argsDef,
                returnType,
                properties,
                content,
                shouldReplaceIfExists,
                createIfNotExists,
                NodePosition.ZERO
        );
    }

    public CreateFunctionStmt(String functionType, FunctionRef functionRef, FunctionArgsDef argsDef,
                              TypeDef returnType, Map<String, String> properties, String content,
                              boolean shouldReplaceIfExists, boolean createIfNotExists, NodePosition pos) {
        super(pos);
        this.functionRef = functionRef;
        this.isAggregate = functionType.equalsIgnoreCase("AGGREGATE");
        this.isTable = functionType.equalsIgnoreCase("TABLE");
        this.argsDef = argsDef;
        this.returnType = returnType;
        this.content = content;
        this.shouldReplaceIfExists = shouldReplaceIfExists;
        this.createIfNotExists = createIfNotExists;
        if (properties == null) {
            this.properties = ImmutableSortedMap.of();
        } else {
            Map<String, String> lowerCaseProperties = new HashMap<>();
            for (Map.Entry<String, String> entry : properties.entrySet()) {
                lowerCaseProperties.put(entry.getKey().toLowerCase(), entry.getValue());
            }

            this.properties = ImmutableSortedMap.copyOf(lowerCaseProperties, String.CASE_INSENSITIVE_ORDER);
        }
    }

    public CreateFunctionStmt(String functionType, FunctionRef functionRef, FunctionArgsDef argsDef, Expr expr,
                              boolean shouldReplaceIfExists, boolean createIfNotExists, NodePosition pos) {
        super(pos);
        this.functionRef = functionRef;
        this.isAggregate = functionType.equalsIgnoreCase("AGGREGATE");
        this.isTable = functionType.equalsIgnoreCase("TABLE");
        this.argsDef = argsDef;
        this.returnType = null;
        this.expr = expr;
        this.shouldReplaceIfExists = shouldReplaceIfExists;
        this.createIfNotExists = createIfNotExists;
        this.properties = ImmutableSortedMap.of();
    }

    public boolean isBuildFunctionMode() {
        return this.expr != null;
    }

    public boolean isUdfFunctionMode() {
        return this.expr == null && (content != null || !properties.isEmpty());
    }

    public Expr getExpr() {
        return expr;
    }

    public FunctionRef getFunctionRef() {
        return functionRef;
    }

    public Function getFunction() {
        return function;
    }

    public boolean isScalar() {
        return !isTable() && !isAggregate();
    }

    public boolean isTable() {
        return isTable;
    }

    public boolean isAggregate() {
        return isAggregate;
    }

    public FunctionArgsDef getArgsDef() {
        return argsDef;
    }

    public TypeDef getReturnType() {
        return returnType;
    }

    public Map<String, String> getProperties() {
        return properties;
    }

    public String getLangType() {
        return properties.get(TYPE_KEY);
    }

    public String getContent() {
        return content;
    }

    public void setFunction(Function function) {
        this.function = function;
    }

    public boolean shouldReplaceIfExists() {
        return shouldReplaceIfExists;
    }

    public boolean createIfNotExists() {
        return createIfNotExists;
    }

    @Override
    public <R, C> R accept(AstVisitor<R, C> visitor, C context) {
        return ((AstVisitorExtendInterface<R, C>) visitor).visitCreateFunctionStatement(this, context);
    }
}
