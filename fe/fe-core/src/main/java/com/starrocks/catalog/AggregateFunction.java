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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/catalog/AggregateFunction.java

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

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.gson.Gson;
import com.google.gson.annotations.SerializedName;
import com.starrocks.credential.CloudConfiguration;
import com.starrocks.persist.proto.AggregateFunctionPB;
import com.starrocks.persist.proto.FunctionPB;
import com.starrocks.sql.ast.CreateFunctionStmt;
import com.starrocks.sql.ast.HdfsURI;
import com.starrocks.thrift.TAggregateFunction;
import com.starrocks.thrift.TFunction;
import com.starrocks.thrift.TFunctionBinaryType;
import com.starrocks.type.Type;
import com.starrocks.type.TypeProtoConverter;
import com.starrocks.type.TypeSerializer;
import org.apache.logging.log4j.util.Strings;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Internal representation of an aggregate function.
 * TODO: Create separate AnalyticFunction class
 */
public class AggregateFunction extends Function {
    // Set if different from retType_, null otherwise.
    @SerializedName(value = "intermediateType")
    private Type intermediateType;

    // The name inside the binary at location_ that contains this particular
    // function. e.g. org.example.MyUdf.class.
    @SerializedName(value = "symbolName")
    private String symbolName;

    // If true, this aggregate function should ignore distinct.
    // e.g. min(distinct col) == min(col).
    // TODO: currently it is not possible for user functions to specify this. We should
    // extend the create aggregate function stmt to allow additional metadata like this.
    @SerializedName(value = "ignoresDistinct")
    private boolean ignoresDistinct;

    // True if this function can appear within an analytic expr (fn() OVER(...)).
    // TODO: Instead of manually setting this flag for all builtin aggregate functions
    // we should identify this property from the function itself (e.g., based on which
    // functions of the UDA API are implemented).
    // Currently, there is no reliable way of doing that.
    @SerializedName(value = "isAnalyticFn")
    private boolean isAnalyticFn;

    // True if this function can be used for aggregation (without an OVER() clause).
    @SerializedName(value = "isAggregateFn")
    private boolean isAggregateFn;

    // True if this function returns a non-null value on an empty input. It is used
    // primarily during the equal of scalar subqueries.
    // TODO: Instead of manually setting this flag, we should identify this
    // property from the function itself (e.g. evaluating the function on an
    // empty input in BE).
    @SerializedName(value = "returnsNonNullOnEmpty")
    private boolean returnsNonNullOnEmpty;

    @SerializedName(value = "isolated")
    private boolean isolationType = true;

    public List<Boolean> getIsAscOrder() {
        return isAscOrder;
    }

    public void setIsAscOrder(List<Boolean> isAscOrder) {
        this.isAscOrder = isAscOrder;
    }

    private List<Boolean> isAscOrder;

    public List<Boolean> getNullsFirst() {
        return nullsFirst;
    }

    public void setNullsFirst(List<Boolean> nullsFirst) {
        this.nullsFirst = nullsFirst;
    }

    // True if "NULLS FIRST", false if "NULLS LAST", null if not specified.
    private List<Boolean> nullsFirst;

    private boolean isDistinct = false;

    public boolean isDistinct() {
        return isDistinct;
    }

    public void setIsDistinct(boolean isDistinct) {
        this.isDistinct = isDistinct;
    }

    public void setIsolationType(boolean isolationType) {
        this.isolationType = isolationType;
    }

    public boolean getIsolationType() {
        return this.isolationType;
    }

    // only used for serialization
    protected AggregateFunction() {
    }

    @Override
    protected void fillProtoVariant(FunctionPB.Builder builder) {
        AggregateFunctionPB.Builder aggregate = AggregateFunctionPB.newBuilder()
                .setIgnoresDistinct(ignoresDistinct)
                .setIsAnalyticFn(isAnalyticFn)
                .setIsAggregateFn(isAggregateFn)
                .setReturnsNonNullOnEmpty(returnsNonNullOnEmpty)
                .setIsolated(isolationType);
        if (intermediateType != null) {
            aggregate.setIntermediateType(TypeProtoConverter.toProto(intermediateType));
        }
        if (symbolName != null) {
            aggregate.setSymbolName(symbolName);
        }
        builder.setKind(FunctionPB.Kind.AGGREGATE).setAggregate(aggregate);
    }

    void fillFromVariantProto(AggregateFunctionPB pb) {
        if (pb.hasIntermediateType()) {
            intermediateType = TypeProtoConverter.fromProto(pb.getIntermediateType());
        }
        if (pb.hasSymbolName()) {
            symbolName = pb.getSymbolName();
        }
        if (pb.hasIgnoresDistinct()) {
            ignoresDistinct = pb.getIgnoresDistinct();
        }
        if (pb.hasIsAnalyticFn()) {
            isAnalyticFn = pb.getIsAnalyticFn();
        }
        if (pb.hasIsAggregateFn()) {
            isAggregateFn = pb.getIsAggregateFn();
        }
        if (pb.hasReturnsNonNullOnEmpty()) {
            returnsNonNullOnEmpty = pb.getReturnsNonNullOnEmpty();
        }
        if (pb.hasIsolated()) {
            isolationType = pb.getIsolated();
        }
    }

    public AggregateFunction(FunctionName fnName, List<Type> argTypes,
                             Type retType, Type intermediateType, boolean hasVarArgs) {
        this(fnName, argTypes, retType, intermediateType, hasVarArgs, false);
    }

    public AggregateFunction(FunctionName fnName, List<Type> argTypes, Type retType, Type intermediateType,
                             boolean hasVarArgs, boolean isAnalyticFn) {
        super(fnName, argTypes, retType, hasVarArgs);
        this.intermediateType =
                (intermediateType != null && intermediateType.equals(retType)) ? null : intermediateType;
        this.isAnalyticFn = isAnalyticFn;
        this.ignoresDistinct = false;
        this.isAggregateFn = true;
        this.returnsNonNullOnEmpty = false;
    }

    public static AggregateFunction createBuiltin(String name,
                                                  List<Type> argTypes, Type retType, Type intermediateType,
                                                  boolean ignoresDistinct,
                                                  boolean isAnalyticFn,
                                                  boolean returnsNonNullOnEmpty) {
        return createBuiltin(name, argTypes, retType, intermediateType, false, ignoresDistinct, isAnalyticFn,
                returnsNonNullOnEmpty);
    }


    public static AggregateFunction createBuiltin(String name,
                                                  List<Type> argTypes, Type retType, Type intermediateType,
                                                  boolean hasVarArgs, boolean ignoresDistinct,
                                                  boolean isAnalyticFn,
                                                  boolean returnsNonNullOnEmpty) {
        AggregateFunction fn = new AggregateFunction(new FunctionName(name),
                argTypes, retType, intermediateType, hasVarArgs);
        fn.setBinaryType(TFunctionBinaryType.BUILTIN);
        fn.ignoresDistinct = ignoresDistinct;
        fn.isAnalyticFn = isAnalyticFn;
        fn.isAggregateFn = true;
        fn.returnsNonNullOnEmpty = returnsNonNullOnEmpty;
        return fn;
    }

    public static AggregateFunction createAnalyticBuiltin(String name,
                                                          List<Type> argTypes, Type retType, Type intermediateType) {
        return createAnalyticBuiltin(name, argTypes, retType, intermediateType, true);
    }

    public static AggregateFunction createAnalyticBuiltin(String name,
                                                          List<Type> argTypes, Type retType, Type intermediateType,
                                                          boolean isUserVisible) {
        AggregateFunction fn = new AggregateFunction(new FunctionName(name),
                argTypes, retType, intermediateType, false);
        fn.setBinaryType(TFunctionBinaryType.BUILTIN);
        fn.ignoresDistinct = false;
        fn.isAnalyticFn = true;
        fn.isAggregateFn = false;
        fn.returnsNonNullOnEmpty = false;
        fn.setUserVisible(isUserVisible);
        return fn;
    }

    // Used to create UDAF
    public AggregateFunction(FunctionName fnName, Type[] argTypes,
                             Type retType, boolean hasVarArgs, Type intermediateType, String location) {
        super(fnName, argTypes, retType, hasVarArgs);
        this.setLocation(new HdfsURI(location));
        this.intermediateType = (intermediateType.equals(retType)) ? null : intermediateType;
        ignoresDistinct = false;
        isAnalyticFn = true;
        isAggregateFn = true;
        returnsNonNullOnEmpty = false;
    }

    public AggregateFunction(AggregateFunction other) {
        super(other);
        intermediateType = other.intermediateType;
        ignoresDistinct = other.ignoresDistinct;
        isAnalyticFn = other.isAnalyticFn;
        isAggregateFn = other.isAggregateFn;
        returnsNonNullOnEmpty = other.returnsNonNullOnEmpty;
        symbolName = other.symbolName;
        isAscOrder = other.isAscOrder;
        nullsFirst = other.nullsFirst;
        isDistinct = other.isDistinct;
        isolationType = other.isolationType;
    }

    /**
     * Returns a new instance of this aggregate function with new argument types and return type which is used for
     * original function's argument types are psedo types.
     */
    public AggregateFunction withNewTypes(List<Type> newArgTypes, Type newRetType) {
        AggregateFunction newFn = new AggregateFunction(this.getFunctionName(), newArgTypes, newRetType,
                this.getIntermediateType(), this.hasVarArgs());
        newFn.setFunctionId(this.getFunctionId());
        newFn.setChecksum(this.getChecksum());
        newFn.setBinaryType(this.getBinaryType());
        newFn.setHasVarArgs(this.hasVarArgs());
        newFn.setId(this.getId());
        newFn.setUserVisible(this.isUserVisible());
        newFn.setAggStateDesc(this.getAggStateDesc());
        newFn.setisAnalyticFn(this.isAnalyticFn());
        newFn.setIsolationType(this.getIsolationType());
        return newFn;
    }

    public String getSymbolName() {
        return symbolName == null ? Strings.EMPTY : symbolName;
    }

    public static class AggregateFunctionBuilder {
        TFunctionBinaryType binaryType;
        FunctionName name;
        Type[] argTypes;
        Type retType;
        boolean hasVarArgs;
        boolean isAnalyticFn;
        Type intermediateType;
        String objectFile;
        String symbolName;
        CloudConfiguration cloudConfiguration;
        private boolean isolationType = true;
        private String inputType;

        private AggregateFunctionBuilder(TFunctionBinaryType binaryType) {
            this.binaryType = binaryType;
        }

        public static AggregateFunctionBuilder createUdfBuilder(TFunctionBinaryType binaryType) {
            return new AggregateFunctionBuilder(binaryType);
        }

        public AggregateFunctionBuilder name(FunctionName name) {
            this.name = name;
            return this;
        }

        public AggregateFunctionBuilder argsType(Type[] argTypes) {
            this.argTypes = argTypes;
            return this;
        }

        public AggregateFunctionBuilder retType(Type type) {
            this.retType = type;
            return this;
        }

        public AggregateFunctionBuilder hasVarArgs(boolean hasVarArgs) {
            this.hasVarArgs = hasVarArgs;
            return this;
        }

        public AggregateFunctionBuilder isAnalyticFn(boolean isAnalyticFn) {
            this.isAnalyticFn = isAnalyticFn;
            return this;
        }

        public AggregateFunctionBuilder intermediateType(Type type) {
            this.intermediateType = type;
            return this;
        }

        public AggregateFunctionBuilder objectFile(String objectFile) {
            this.objectFile = objectFile;
            return this;
        }

        public AggregateFunctionBuilder symbolName(String symbolName) {
            this.symbolName = symbolName;
            return this;
        }

        public AggregateFunctionBuilder cloudConfiguration(CloudConfiguration cloudConfiguration) {
            this.cloudConfiguration = cloudConfiguration;
            return this;
        }

        public AggregateFunctionBuilder setIsolationType(boolean isolationType) {
            this.isolationType = isolationType;
            return this;
        }

        public AggregateFunctionBuilder inputType(String inputType) {
            this.inputType = inputType;
            return this;
        }

        public void setIntermediateType(Type intermediateType) {
            this.intermediateType = intermediateType;
        }

        public AggregateFunction build() {
            AggregateFunction fn =
                    new AggregateFunction(name, Lists.newArrayList(argTypes), retType, intermediateType, hasVarArgs,
                            isAnalyticFn);
            fn.setBinaryType(binaryType);
            fn.symbolName = symbolName;
            fn.setLocation(new HdfsURI(objectFile));
            fn.setCloudConfiguration(cloudConfiguration);
            fn.setIsolationType(isolationType);
            fn.setInputType(inputType);
            return fn;
        }
    }

    public boolean isAggregateFn() {
        return isAggregateFn;
    }

    public boolean isAnalyticFn() {
        return isAnalyticFn;
    }

    public void setisAnalyticFn(boolean isAnalyticFn) {
        this.isAnalyticFn = isAnalyticFn;
    }

    public boolean returnsNonNullOnEmpty() {
        return returnsNonNullOnEmpty;
    }

    /**
     * Returns the intermediate type of this aggregate function or null
     * if it is identical to the return type.
     */
    public Type getIntermediateType() {
        return intermediateType;
    }

    public void setIntermediateType(Type t) {
        intermediateType = t;
    }

    public Type getIntermediateTypeOrReturnType() {
        return intermediateType == null ? getReturnType() : intermediateType;
    }

    @Override
    public String toSql(boolean ifNotExists) {
        StringBuilder sb = new StringBuilder();
        appendCreateHeader(sb, "AGGREGATE", ifNotExists);
        sb.append(signatureString()).append("\n")
                .append("RETURNS ").append(getReturnType()).append("\n");

        Map<String, String> props = synthesizePropertiesFromFields();
        appendPropertiesBlock(sb, props);
        return sb.toString();
    }

    private Map<String, String> synthesizePropertiesFromFields() {
        Map<String, String> props = new LinkedHashMap<>();
        String typeStr = binaryTypeToPropertyValue(getBinaryType());
        if (typeStr != null) {
            props.put(CreateFunctionStmt.TYPE_KEY, typeStr);
        }
        if (getLocation() != null) {
            props.put(CreateFunctionStmt.FILE_KEY, getLocation().toString());
        }
        if (!Strings.isEmpty(getSymbolName())) {
            props.put(CreateFunctionStmt.SYMBOL_KEY, getSymbolName());
        }
        if (intermediateType != null) {
            props.put(CreateFunctionStmt.INTERMEDIATE_KEY, intermediateType.toSql());
        }
        // Default isolation is isolated (true); only emit when explicitly shared.
        if (!isolationType) {
            props.put(CreateFunctionStmt.ISOLATION_KEY, CreateFunctionStmt.ISOLATION_SHARED);
        }
        if (isAnalyticFn) {
            props.put(CreateFunctionStmt.IS_ANALYTIC_NAME, "true");
        }
        if (!Strings.isEmpty(getInputType())) {
            props.put(CreateFunctionStmt.INPUT_TYPE, getInputType());
        }
        addStrictProperty(props);
        return props;
    }

    @Override
    public boolean equals(Object obj) {
        if (!(obj instanceof AggregateFunction)) {
            return false;
        }
        AggregateFunction agg = (AggregateFunction) obj;

        return Objects.equals(intermediateType, agg.intermediateType) && ignoresDistinct == agg.ignoresDistinct &&
                isAnalyticFn == agg.isAnalyticFn && isAggregateFn == agg.isAggregateFn &&
                returnsNonNullOnEmpty == agg.returnsNonNullOnEmpty && Objects.equals(symbolName, agg.symbolName)
                && isDistinct == agg.isDistinct && Objects.equals(nullsFirst, agg.getNullsFirst()) &&
                Objects.equals(isAscOrder, agg.getIsAscOrder()) && isolationType == agg.isolationType
                && super.equals(obj);
    }

    @Override
    public TFunction toThrift() {
        TFunction fn = super.toThrift();
        TAggregateFunction aggFn = new TAggregateFunction();
        aggFn.setIs_analytic_only_fn(isAnalyticFn && !isAggregateFn);
        if (intermediateType != null) {
            aggFn.setIntermediate_type(TypeSerializer.toThrift(intermediateType));
        } else {
            aggFn.setIntermediate_type(TypeSerializer.toThrift(getReturnType()));
        }
        if (isAscOrder != null && !isAscOrder.isEmpty()) {
            aggFn.setIs_asc_order(isAscOrder);
        }
        if (nullsFirst != null && !nullsFirst.isEmpty()) {
            aggFn.setNulls_first(nullsFirst);
        }
        aggFn.setIs_distinct(isDistinct);
        fn.setIsolated(isolationType);

        aggFn.setSymbol(getSymbolName());
        fn.setAggregate_fn(aggFn);
        return fn;
    }




    @Override
    public String getProperties() {
        Map<String, String> properties = Maps.newHashMap();
        properties.put("fid", getFunctionId() + "");
        properties.put(CreateFunctionStmt.FILE_KEY, getLocation() == null ? "" : getLocation().toString());
        properties.put(CreateFunctionStmt.MD5_CHECKSUM, checksum);
        properties.put(CreateFunctionStmt.SYMBOL_KEY, symbolName == null ? "" : symbolName);
        properties.put(CreateFunctionStmt.TYPE_KEY, getBinaryType().name());
        // isolationType defaults to true (isolated); surface it so users can tell whether the
        // function was created with isolation = "shared".
        properties.put(CreateFunctionStmt.ISOLATION_KEY,
                isolationType ? CreateFunctionStmt.ISOLATION_ISOLATED : CreateFunctionStmt.ISOLATION_SHARED);
        addStrictProperty(properties);
        return new Gson().toJson(properties);
    }

    @Override
    public Function copy() {
        return new AggregateFunction(this);
    }
}

