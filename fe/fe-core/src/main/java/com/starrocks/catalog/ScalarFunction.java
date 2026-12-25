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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/catalog/ScalarFunction.java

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

import com.google.common.collect.Maps;
import com.google.gson.Gson;
import com.google.gson.annotations.SerializedName;
import com.starrocks.credential.CloudConfiguration;
import com.starrocks.persist.proto.FunctionPB;
import com.starrocks.persist.proto.ScalarFunctionPB;
import com.starrocks.sql.ast.CreateFunctionStmt;
import com.starrocks.sql.ast.HdfsURI;
import com.starrocks.thrift.TFunction;
import com.starrocks.thrift.TFunctionBinaryType;
import com.starrocks.thrift.TScalarFunction;
import com.starrocks.type.Type;
import org.apache.logging.log4j.util.Strings;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Internal representation of a scalar function.
 */
public class ScalarFunction extends Function {
    // The name inside the binary at location_ that contains this particular
    // function. e.g. org.example.MyUdf.class.
    @SerializedName(value = "symbolName")
    private String symbolName;
    @SerializedName(value = "prepareFnSymbol")
    private String prepareFnSymbol;
    @SerializedName(value = "closeFnSymbol")
    private String closeFnSymbol;
    // isolated/shared
    @SerializedName(value = "isolated")
    private boolean isolationType = true;
    @SerializedName(value = "content")
    private String content;
    // For Python UDFs: user-provided Arrow Flight worker service URL. When set, the BE connects to
    // this external worker instead of spawning a local one. The user owns its lifecycle/isolation.
    @SerializedName(value = "serviceUrl")
    private String serviceUrl;

    // Only used for serialization
    protected ScalarFunction() {
    }

    public ScalarFunction(
            FunctionName fnName, Type[] argTypes, Type retType, boolean hasVarArgs) {
        super(fnName, argTypes, retType, hasVarArgs);
    }

    public ScalarFunction(
            FunctionName fnName, List<Type> argTypes, Type retType, boolean hasVarArgs) {
        super(fnName, argTypes, retType, hasVarArgs);
    }

    public ScalarFunction(FunctionName fnName, List<Type> argTypes,
                          Type retType, HdfsURI location, String symbolName, String initFnSymbol,
                          String closeFnSymbol) {
        super(fnName, argTypes, retType, false);
        setLocation(location);
        setSymbolName(symbolName);
        setPrepareFnSymbol(initFnSymbol);
        setCloseFnSymbol(closeFnSymbol);
    }

    public ScalarFunction(long fid, FunctionName name, List<Type> argTypes, Type retType, boolean hasVarArgs) {
        super(fid, name, argTypes, retType, hasVarArgs);
    }

    public ScalarFunction(ScalarFunction other) {
        super(other);
        symbolName = other.symbolName;
        prepareFnSymbol = other.prepareFnSymbol;
        closeFnSymbol = other.closeFnSymbol;
        isolationType = other.isolationType;
        content = other.content;
        serviceUrl = other.serviceUrl;
    }

    @Override
    protected void fillProtoVariant(FunctionPB.Builder builder) {
        ScalarFunctionPB.Builder scalar = ScalarFunctionPB.newBuilder().setIsolated(isolationType);
        if (symbolName != null) {
            scalar.setSymbolName(symbolName);
        }
        if (prepareFnSymbol != null) {
            scalar.setPrepareFnSymbol(prepareFnSymbol);
        }
        if (closeFnSymbol != null) {
            scalar.setCloseFnSymbol(closeFnSymbol);
        }
        if (content != null) {
            scalar.setContent(content);
        }
        if (serviceUrl != null) {
            scalar.setServiceUrl(serviceUrl);
        }
        builder.setKind(FunctionPB.Kind.SCALAR).setScalar(scalar);
    }

    void fillFromVariantProto(ScalarFunctionPB pb) {
        if (pb.hasSymbolName()) {
            symbolName = pb.getSymbolName();
        }
        if (pb.hasPrepareFnSymbol()) {
            prepareFnSymbol = pb.getPrepareFnSymbol();
        }
        if (pb.hasCloseFnSymbol()) {
            closeFnSymbol = pb.getCloseFnSymbol();
        }
        if (pb.hasIsolated()) {
            isolationType = pb.getIsolated();
        }
        if (pb.hasContent()) {
            content = pb.getContent();
        }
        if (pb.hasServiceUrl()) {
            serviceUrl = pb.getServiceUrl();
        }
    }

    public static ScalarFunction createVectorizedBuiltin(long fid,
                                                         String name, List<Type> argTypes,
                                                         boolean hasVarArgs, Type retType) {
        ScalarFunction fn = new ScalarFunction(fid, new FunctionName(name), argTypes, retType, hasVarArgs);
        fn.setBinaryType(TFunctionBinaryType.BUILTIN);
        fn.setUserVisible(true);
        return fn;
    }

    /**
     * Creates a builtin scalar operator function. This is a helper that wraps a few steps
     * into one call.
     * TODO: this needs to be kept in sync with what generates the be operator
     * implementations. (gen_functions.py). Is there a better way to coordinate this.
     */
    public static ScalarFunction createBuiltinOperator(
            String name, ArrayList<Type> argTypes, Type retType) {
        return createBuiltinOperator(name, Strings.EMPTY, argTypes, retType);
    }

    public static ScalarFunction createBuiltinOperator(
            String name, String symbol, ArrayList<Type> argTypes, Type retType) {
        return createBuiltin(name, symbol, argTypes, false, retType, false);
    }

    public static ScalarFunction createBuiltin(
            String name, String symbol, ArrayList<Type> argTypes,
            boolean hasVarArgs, Type retType, boolean userVisible) {
        ScalarFunction fn = new ScalarFunction(
                new FunctionName(name), argTypes, retType, hasVarArgs);
        fn.setBinaryType(TFunctionBinaryType.BUILTIN);
        fn.setUserVisible(userVisible);
        fn.symbolName = symbol;
        return fn;
    }

    public static ScalarFunction createUdf(
            FunctionName name, Type[] args,
            Type returnType, boolean isVariadic,
            TFunctionBinaryType binaryType,
            String objectFile, String symbol, String prepareFnSymbol, String closeFnSymbol, boolean isolationType,
            CloudConfiguration cloudConfiguration) {
        ScalarFunction fn = new ScalarFunction(name, args, returnType, isVariadic);
        fn.setBinaryType(binaryType);
        fn.setUserVisible(true);
        fn.symbolName = symbol;
        fn.prepareFnSymbol = prepareFnSymbol;
        fn.closeFnSymbol = closeFnSymbol;
        fn.setIsolationType(isolationType);
        fn.setLocation(new HdfsURI(objectFile));
        fn.setCloudConfiguration(cloudConfiguration);
        return fn;
    }

    public static ScalarFunction createUdf(
            FunctionName name, Type[] args,
            Type returnType, boolean isVariadic,
            TFunctionBinaryType binaryType,
            String objectFile, String symbol, String prepareFnSymbol, String closeFnSymbol,
            CloudConfiguration cloudConfiguration) {
        return createUdf(name, args, returnType, isVariadic, binaryType, objectFile,
                symbol, prepareFnSymbol, closeFnSymbol, true, cloudConfiguration);
    }

    /**
     * Returns a new instance of this aggregate function with new argument types and return type which is used for
     * original function's argument types are psedo types.
     */
    public ScalarFunction withNewTypes(List<Type> newArgTypes, Type newRetType) {
        ScalarFunction newFn = new ScalarFunction(this.getFunctionName(), newArgTypes, newRetType,
                this.getLocation(), this.getSymbolName(), this.getPrepareFnSymbol(),
                this.getCloseFnSymbol());
        newFn.setFunctionId(this.getFunctionId());
        newFn.setChecksum(this.getChecksum());
        newFn.setBinaryType(this.getBinaryType());
        newFn.setHasVarArgs(this.hasVarArgs());
        newFn.setId(this.getId());
        newFn.setUserVisible(this.isUserVisible());
        newFn.setAggStateDesc(this.getAggStateDesc());
        newFn.setArgNames(this.getArgNames() == null ? null : Arrays.asList(this.getArgNames()));
        newFn.setDefaultNamedArgs(this.getDefaultNamedArgs());
        return newFn;
    }

    public void setSymbolName(String s) {
        symbolName = s;
    }

    public void setPrepareFnSymbol(String s) {
        prepareFnSymbol = s;
    }

    public void setCloseFnSymbol(String s) {
        closeFnSymbol = s;
    }

    public String getSymbolName() {
        return symbolName == null ? Strings.EMPTY : symbolName;
    }

    public String getPrepareFnSymbol() {
        return prepareFnSymbol;
    }

    public String getCloseFnSymbol() {
        return closeFnSymbol;
    }

    public boolean getIsolationType() {
        return isolationType;
    }

    public void setIsolationType(boolean isolationType) {
        this.isolationType = isolationType;
    }

    public void setContent(String content) {
        this.content = content;
    }

    public void setServiceUrl(String serviceUrl) {
        this.serviceUrl = serviceUrl;
    }

    public String getServiceUrl() {
        return serviceUrl;
    }

    @Override
    public String toSql(boolean ifNotExists) {
        StringBuilder sb = new StringBuilder();
        appendCreateHeader(sb, "", ifNotExists);
        sb.append(signatureString()).append("\n")
                .append("RETURNS ").append(getReturnType()).append("\n");

        Map<String, String> props = synthesizePropertiesFromFields();
        appendPropertiesBlock(sb, props);

        if (content != null) {
            // $$ ... $$ matches the inlineFunction grammar (ATTACHMENT token)
            // so the emitted statement round-trips through CREATE FUNCTION.
            sb.append("AS $$\n").append(content).append("\n$$\n");
        }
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
        if (!Strings.isEmpty(getInputType())) {
            props.put(CreateFunctionStmt.INPUT_TYPE, getInputType());
        }
        if (!Strings.isEmpty(getServiceUrl())) {
            props.put(CreateFunctionStmt.SERVICE_URL_KEY, getServiceUrl());
        }
        // Default isolation is isolated (true); only emit the property when explicitly shared.
        if (!isolationType) {
            props.put(CreateFunctionStmt.ISOLATION_KEY, CreateFunctionStmt.ISOLATION_SHARED);
        }
        // Not strict is the default; only emit the property when strict.
        if (isStrict()) {
            props.put(CreateFunctionStmt.STRICT_KEY, "true");
        }
        return props;
    }

    @Override
    public TFunction toThrift() {
        TFunction fn = super.toThrift();
        TScalarFunction scalarFunction = new TScalarFunction();
        scalarFunction.setSymbol(getSymbolName());
        if (prepareFnSymbol != null) {
            scalarFunction.setPrepare_fn_symbol(prepareFnSymbol);
        }
        if (closeFnSymbol != null) {
            scalarFunction.setClose_fn_symbol(closeFnSymbol);
        }
        fn.setScalar_fn(scalarFunction);
        fn.setIsolated(isolationType);
        if (content != null) {
            fn.setContent(content);
        }
        if (serviceUrl != null) {
            fn.setService_url(serviceUrl);
        }
        return fn;
    }




    @Override
    public String getProperties() {
        Map<String, String> properties = Maps.newHashMap();
        properties.put("fid", getFunctionId() + "");
        properties.put(CreateFunctionStmt.FILE_KEY, getLocation() == null ? "" : getLocation().toString());
        properties.put(CreateFunctionStmt.MD5_CHECKSUM, checksum);
        properties.put(CreateFunctionStmt.SYMBOL_KEY, getSymbolName());
        properties.put(CreateFunctionStmt.TYPE_KEY, getBinaryType().name());
        // isolationType defaults to true (isolated); surface it so users can tell whether the
        // function was created with isolation = "shared".
        properties.put(CreateFunctionStmt.ISOLATION_KEY,
                isolationType ? CreateFunctionStmt.ISOLATION_ISOLATED : CreateFunctionStmt.ISOLATION_SHARED);
        if (isStrict()) {
            properties.put(CreateFunctionStmt.STRICT_KEY, "true");
        }
        return new Gson().toJson(properties);
    }

    @Override
    public Function copy() {
        return new ScalarFunction(this);
    }

    public static class ScalarFunctionBuilder {
        TFunctionBinaryType binaryType;
        FunctionName name;
        Type[] argTypes;
        Type retType;
        boolean hasVarArgs;
        String objectFile;
        String symbolName;
        boolean isolation;
        String inputType;
        String content;
        String serviceUrl;

        private ScalarFunctionBuilder(TFunctionBinaryType binaryType) {
            this.binaryType = binaryType;
        }

        public static ScalarFunction.ScalarFunctionBuilder createUdfBuilder(TFunctionBinaryType binaryType) {
            return new ScalarFunction.ScalarFunctionBuilder(binaryType);
        }

        public ScalarFunction.ScalarFunctionBuilder name(FunctionName name) {
            this.name = name;
            return this;
        }

        public ScalarFunction.ScalarFunctionBuilder argsType(Type[] argTypes) {
            this.argTypes = argTypes;
            return this;
        }

        public ScalarFunction.ScalarFunctionBuilder retType(Type type) {
            this.retType = type;
            return this;
        }

        public ScalarFunction.ScalarFunctionBuilder hasVarArgs(boolean hasVarArgs) {
            this.hasVarArgs = hasVarArgs;
            return this;
        }

        public ScalarFunction.ScalarFunctionBuilder objectFile(String objectFile) {
            this.objectFile = objectFile;
            return this;
        }

        public ScalarFunction.ScalarFunctionBuilder symbolName(String symbolName) {
            this.symbolName = symbolName;
            return this;
        }

        public ScalarFunction.ScalarFunctionBuilder isolation(boolean isolation) {
            this.isolation = isolation;
            return this;
        }

        public ScalarFunction.ScalarFunctionBuilder inputType(String inputType) {
            this.inputType = inputType;
            return this;
        }

        public ScalarFunction.ScalarFunctionBuilder content(String content) {
            this.content = content;
            return this;
        }

        public ScalarFunction.ScalarFunctionBuilder serviceUrl(String serviceUrl) {
            this.serviceUrl = serviceUrl;
            return this;
        }

        public ScalarFunction build() {
            ScalarFunction scalarFunction = new ScalarFunction(name, argTypes, retType, hasVarArgs);
            scalarFunction.setBinaryType(binaryType);
            scalarFunction.setSymbolName(symbolName);
            scalarFunction.setIsolationType(isolation);
            scalarFunction.setInputType(inputType);
            scalarFunction.setContent(content);
            scalarFunction.setServiceUrl(serviceUrl);
            if (objectFile != null) {
                scalarFunction.setLocation(new HdfsURI(objectFile));
            }
            return scalarFunction;
        }
    }
}
