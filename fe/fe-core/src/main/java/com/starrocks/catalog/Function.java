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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/catalog/Function.java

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

import com.google.common.base.Joiner;
import com.google.common.base.Objects;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.gson.Gson;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.gson.annotations.SerializedName;
import com.starrocks.common.Pair;
import com.starrocks.common.io.Writable;
import com.starrocks.common.util.CredentialMask;
import com.starrocks.common.util.PrintableMap;
import com.starrocks.connector.hadoop.HadoopExt;
import com.starrocks.credential.CloudConfiguration;
import com.starrocks.credential.CloudConfigurationFactory;
import com.starrocks.credential.CloudType;
import com.starrocks.persist.gson.GsonPostProcessable;
import com.starrocks.persist.image.ProtoEnums;
import com.starrocks.persist.image.ProtoKinds;
import com.starrocks.persist.image.ProtoMaps;
import com.starrocks.persist.proto.CloudConfigurationPB;
import com.starrocks.persist.proto.FunctionCorePB;
import com.starrocks.persist.proto.FunctionPB;
import com.starrocks.persist.proto.HdfsURIPB;
import com.starrocks.persist.proto.StringListPB;
import com.starrocks.sql.ast.CreateFunctionStmt;
import com.starrocks.sql.ast.HdfsURI;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.common.TypeManager;
import com.starrocks.thrift.TCloudConfiguration;
import com.starrocks.thrift.TFunction;
import com.starrocks.thrift.TFunctionBinaryType;
import com.starrocks.thrift.TTypeDesc;
import com.starrocks.type.AggStateDesc;
import com.starrocks.type.InvalidType;
import com.starrocks.type.Type;
import com.starrocks.type.TypeProtoConverter;
import com.starrocks.type.TypeSerializer;
import org.apache.commons.lang.ArrayUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Vector;
import java.util.function.BiFunction;
import java.util.stream.Collectors;

/**
 * Base class for all functions.
 */
public class Function implements Writable, GsonPostProcessable {
    private static final Logger LOG = LogManager.getLogger(Function.class);
    private static final String MASKED_LOCATION = "***";

    // Enum for how to compare function signatures.
    // For decimal types, the type in the function can be a wildcard, i.e. decimal(*,*).
    // The wildcard can *only* exist as function type, the caller will always be a
    // fully specified decimal.
    // For the purposes of function type resolution, decimal(*,*) will match exactly
    // with any fully specified decimal (i.e. fn(decimal(*,*)) matches identically for
    // the call to fn(decimal(1,0)).
    public enum CompareMode {
        // Two signatures are identical if the number of arguments and their types match
        // exactly and either both signatures are varargs or neither.
        IS_IDENTICAL,

        // Two signatures are indistinguishable if there is no way to tell them apart
        // when matching a particular instantiation. That is, their fixed arguments
        // match exactly and the remaining varargs have the same type.
        // e.g. fn(int, int, int) and fn(int...)
        // Argument types that are NULL are ignored when doing this comparison.
        // e.g. fn(NULL, int) is indistinguishable from fn(int, int)
        IS_INDISTINGUISHABLE,

        // X is a supertype of Y if Y.arg[i] can be strictly implicitly cast to X.arg[i]. If
        /// X has vargs, the remaining arguments of Y must be strictly implicitly castable
        // to the var arg type. The key property this provides is that X can be used in place
        // of Y. e.g. fn(int, double, string...) is a supertype of fn(tinyint, float, string,
        // string)
        IS_SUPERTYPE_OF,

        // Nonstrict supertypes broaden the definition of supertype to accept implicit casts
        // of arguments that may result in loss of precision - e.g. decimal to float.
        IS_NONSTRICT_SUPERTYPE_OF,
    }

    // for vectorized engine, function-id
    @SerializedName(value = "fid")
    protected long functionId;

    @SerializedName(value = "name")
    private FunctionName name;

    @SerializedName(value = "retType")
    private Type retType;

    // Array of parameter types.  empty array if this function does not have parameters.
    @SerializedName(value = "argTypes")
    private Type[] argTypes;

    @SerializedName(value = "argNames")
    private String[] argNames;

    // If true, this function has variable arguments.
    // TODO: we don't currently support varargs with no fixed types. i.e. fn(...)
    @SerializedName(value = "hasVarArgs")
    private boolean hasVarArgs;

    // If true (default), this function is called directly by the user. For operators,
    // this is false. If false, it also means the function is not visible from
    // 'show functions'.
    @SerializedName(value = "userVisible")
    private boolean userVisible;

    @SerializedName(value = "binaryType")
    private TFunctionBinaryType binaryType;

    // Absolute path in HDFS for the binary that contains this function.
    // e.g. /udfs/udfs.jar
    @SerializedName(value = "location")
    private HdfsURI location;

    // library's checksum to make sure all backends use one library to serve user's request
    @SerializedName(value = "checksum")
    protected String checksum = "";

    // aggStateDesc is used for combinator to generate the nested aggregated function.
    @SerializedName(value = "aggStateDesc")
    protected AggStateDesc aggStateDesc;

    // Function id, every function has a unique id. Now all built-in functions' id is 0
    private long id = 0;
    // User specified function name e.g. "Add"

    private boolean isPolymorphic = false;

    // If low cardinality string column with global dict, for some string functions,
    // we could evaluate the function only with the dict content, not all string column data.
    private boolean couldApplyDictOptimize = false;

    private boolean isNullable = true;

    private Vector<Pair<String, Expr>> defaultArgExprs;

    private boolean isMetaFunction = false;

    // The old cloud_configuration JSON contained only {}, because CloudConfiguration's fields are
    // excluded by Gson. Keep it only to identify functions persisted by the old format.
    @SerializedName(value = "cloud_configuration")
    private CloudConfiguration legacyCloudConfiguration;

    @SerializedName(value = "cloud_configuration_properties")
    private Map<String, String> cloudConfigurationProperties;

    private CloudConfiguration cloudConfiguration;

    // Input format passed to the BE ("arrow" for vectorized UDFs; null = the default per-row path).
    // See TFunction.input_type and CreateFunctionStmt.INPUT_TYPE.
    @SerializedName(value = "inputType")
    private String inputType;

    // A UDF created with "strict" = "true" (RETURNS NULL ON NULL INPUT in the SQL standard): a NULL argument makes the
    // result NULL. The BE does not call the function for such a row, and the optimizer folds a call with a NULL
    // constant argument to NULL.
    @SerializedName(value = "strict")
    private boolean strict = false;

    // Only used for serialization
    protected Function() {
    }

    public Function(FunctionName name, Type[] argTypes, Type retType, boolean varArgs) {
        this(0, name, argTypes, retType, varArgs);
    }

    public Function(FunctionName name, Type[] argTypes, String[] argNames, Type retType, boolean varArgs) {
        this(0, name, argTypes, argNames, retType, varArgs);
    }

    public Function(FunctionName name, List<Type> args, Type retType, boolean varArgs) {
        this(0, name, args, retType, varArgs);
    }

    public Function(long id, FunctionName name, Type[] argTypes, Type retType, boolean hasVarArgs) {
        this.id = id;
        this.functionId = id;
        this.name = name;
        this.hasVarArgs = hasVarArgs;
        if (argTypes == null) {
            this.argTypes = new Type[0];
        } else {
            this.argTypes = argTypes;
        }
        this.retType = retType;
        this.isPolymorphic = Arrays.stream(this.argTypes).anyMatch(Type::isPseudoType);
    }

    public Function(long id, FunctionName name, Type[] argTypes, String[] argNames, Type retType, boolean hasVarArgs) {
        this.id = id;
        this.functionId = id;
        this.name = name;
        this.hasVarArgs = hasVarArgs;
        if (argTypes == null) {
            this.argTypes = new Type[0];
        } else {
            this.argTypes = argTypes;
        }
        this.argNames = argNames;
        this.retType = retType;
        this.isPolymorphic = Arrays.stream(this.argTypes).anyMatch(Type::isPseudoType);
    }

    public Function(long id, FunctionName name, List<Type> argTypes, Type retType, boolean hasVarArgs) {
        this.id = id;
        this.functionId = id;
        this.name = name;
        this.hasVarArgs = hasVarArgs;
        if (argTypes == null) {
            this.argTypes = new Type[0];
        } else {
            this.argTypes = argTypes.toArray(new Type[0]);
        }
        this.retType = retType;
        this.isPolymorphic = Arrays.stream(this.argTypes).anyMatch(Type::isPseudoType);
    }

    // copy constructor
    public Function(Function other) {
        id = other.id;
        name = other.name;
        retType = other.retType;
        argTypes = Arrays.copyOf(other.argTypes, other.argTypes.length);
        argNames = other.argNames;
        defaultArgExprs = other.defaultArgExprs;
        hasVarArgs = other.hasVarArgs;
        userVisible = other.userVisible;
        location = other.location;
        binaryType = other.binaryType;
        checksum = other.checksum;
        functionId = other.functionId;
        isPolymorphic = other.isPolymorphic;
        couldApplyDictOptimize = other.couldApplyDictOptimize;
        isNullable = other.isNullable;
        isMetaFunction = other.isMetaFunction;
        aggStateDesc = other.aggStateDesc;
        inputType = other.inputType;
        strict = other.strict;
        legacyCloudConfiguration = other.legacyCloudConfiguration;
        cloudConfigurationProperties = other.cloudConfigurationProperties == null ? null
                : new HashMap<>(other.cloudConfigurationProperties);
        cloudConfiguration = other.cloudConfiguration;
    }

    /**
     * Image v3 form: the base-class fields go into the core message, the concrete class fills its variant.
     */
    public FunctionPB toProto() {
        FunctionPB.Builder builder = FunctionPB.newBuilder().setCore(toCoreProto());
        fillProtoVariant(builder);
        return builder.build();
    }

    /** Sets the kind and the variant message of the concrete class. Only the persistable subclasses override it. */
    protected void fillProtoVariant(FunctionPB.Builder builder) {
        throw new IllegalStateException("function class " + getClass().getName() + " cannot be persisted");
    }

    public static Function fromProto(FunctionPB pb) {
        ProtoKinds.checkKnown(pb.getKind(), pb.getKindValue());
        Function function;
        switch (pb.getKind()) {
            case SCALAR: {
                ScalarFunction scalarFunction = new ScalarFunction();
                if (pb.hasScalar()) {
                    scalarFunction.fillFromVariantProto(pb.getScalar());
                } else {
                    LOG.warn("Missing scalar function payload in image");
                }
                function = scalarFunction;
                break;
            }
            case AGGREGATE: {
                AggregateFunction aggregateFunction = new AggregateFunction();
                if (pb.hasAggregate()) {
                    aggregateFunction.fillFromVariantProto(pb.getAggregate());
                } else {
                    LOG.warn("Missing aggregate function payload in image");
                }
                function = aggregateFunction;
                break;
            }
            case TABLE: {
                TableFunction tableFunction = new TableFunction();
                if (pb.hasTable()) {
                    tableFunction.fillFromVariantProto(pb.getTable());
                } else {
                    LOG.warn("Missing table function payload in image");
                }
                function = tableFunction;
                break;
            }
            case SQL:
                if (pb.hasSql()) {
                    function = SqlFunction.fromVariantProto(pb.getSql());
                } else {
                    LOG.warn("Missing SQL function payload in image");
                    function = new SqlFunction(null, null, null, null, null);
                }
                break;
            default:
                throw ProtoKinds.unknown(pb.getKind(), pb.getKindValue());
        }
        if (pb.hasCore()) {
            function.fillFromCoreProto(pb.getCore());
        } else {
            LOG.warn("Missing core for {} function in image", pb.getKind());
        }
        return function;
    }

    private FunctionCorePB toCoreProto() {
        FunctionCorePB.Builder builder = FunctionCorePB.newBuilder()
                .setFid(functionId)
                .setHasVarArgs(hasVarArgs)
                .setUserVisible(userVisible);
        if (name != null) {
            builder.setName(name.toProto());
        }
        if (retType != null) {
            builder.setRetType(TypeProtoConverter.toProto(retType));
        }
        if (argTypes != null) {
            for (Type argType : argTypes) {
                if (argType != null) {
                    builder.addArgTypes(TypeProtoConverter.toProto(argType));
                }
            }
        }
        if (argNames != null) {
            StringListPB.Builder names = StringListPB.newBuilder();
            for (String argName : argNames) {
                if (argName != null) {
                    names.addValues(argName);
                }
            }
            builder.setArgNames(names);
        }
        if (binaryType != null) {
            builder.setBinaryType(ProtoEnums.toProto(binaryType, FunctionCorePB.BinaryType.class));
        }
        if (location != null) {
            HdfsURIPB.Builder uri = HdfsURIPB.newBuilder();
            if (location.getLocation() != null) {
                uri.setLocation(location.getLocation());
            }
            builder.setLocation(uri);
        }
        if (checksum != null) {
            builder.setChecksum(checksum);
        }
        if (aggStateDesc != null) {
            builder.setAggStateDesc(TypeProtoConverter.toProto(aggStateDesc));
        }
        if (legacyCloudConfiguration != null) {
            builder.setCloudConfiguration(CloudConfigurationPB.getDefaultInstance());
        }
        if (cloudConfigurationProperties != null) {
            builder.setCloudConfigurationProperties(ProtoMaps.toStringMapProto(cloudConfigurationProperties));
        }
        if (inputType != null) {
            builder.setInputType(inputType);
        }
        if (strict) {
            builder.setStrict(true);
        }
        return builder.build();
    }

    private void fillFromCoreProto(FunctionCorePB pb) {
        functionId = pb.getFid();
        if (pb.hasName()) {
            name = FunctionName.fromProto(pb.getName());
        } else {
            LOG.warn("Missing name for image function {}", functionId);
        }
        if (pb.hasRetType()) {
            retType = TypeProtoConverter.fromProto(pb.getRetType());
        } else {
            LOG.warn("Missing return type for image function {}", name);
        }
        argTypes = new Type[pb.getArgTypesCount()];
        for (int i = 0; i < argTypes.length; i++) {
            argTypes[i] = TypeProtoConverter.fromProto(pb.getArgTypes(i));
        }
        if (pb.hasArgNames()) {
            List<String> names = pb.getArgNames().getValuesList();
            if (names.isEmpty() || names.size() == argTypes.length) {
                argNames = names.toArray(new String[0]);
            } else {
                LOG.warn("Ignoring {} argument names for image function {} with {} argument types",
                        names.size(), name, argTypes.length);
            }
        }
        if (pb.hasHasVarArgs()) {
            hasVarArgs = pb.getHasVarArgs();
        }
        if (pb.hasUserVisible()) {
            userVisible = pb.getUserVisible();
        }
        if (pb.hasBinaryType()) {
            binaryType = ProtoEnums.fromProto(pb.getBinaryType(), pb.getBinaryTypeValue(), TFunctionBinaryType.class, binaryType);
        }
        if (pb.hasLocation()) {
            location = new HdfsURI(pb.getLocation().getLocation());
        }
        if (pb.hasChecksum()) {
            checksum = pb.getChecksum();
        }
        if (pb.hasAggStateDesc()) {
            aggStateDesc = TypeProtoConverter.fromProto(pb.getAggStateDesc());
        }
        if (pb.hasCloudConfiguration()) {
            legacyCloudConfiguration = new CloudConfiguration();
        }
        if (pb.hasCloudConfigurationProperties()) {
            cloudConfigurationProperties = ProtoMaps.fromStringMapProto(pb.getCloudConfigurationProperties());
        }
        if (pb.hasInputType()) {
            inputType = pb.getInputType();
        }
        if (pb.hasStrict()) {
            strict = pb.getStrict();
        }
        gsonPostProcess();
    }

    public void setInputType(String inputType) {
        this.inputType = inputType;
    }

    public String getInputType() {
        return inputType;
    }

    public void setStrict(boolean strict) {
        this.strict = strict;
    }

    public boolean isStrict() {
        return strict;
    }

    // Puts "strict" = "true" in `properties` for a strict function. Not strict is the default and is left out.
    protected void addStrictProperty(Map<String, String> properties) {
        if (strict) {
            properties.put(CreateFunctionStmt.STRICT_KEY, "true");
        }
    }

    public FunctionName getFunctionName() {
        return name;
    }

    public String functionName() {
        return name.getFunction();
    }

    public String dbName() {
        return name.getDb();
    }

    public Type getReturnType() {
        return retType;
    }

    public Type[] getArgs() {
        return argTypes;
    }

    public String[] getArgNames() {
        return argNames;
    }

    public boolean hasNamedArg() {
        return argNames != null && argNames.length > 0;
    }

    // Returns the number of arguments to this function.
    public int getNumArgs() {
        return argTypes.length;
    }

    public HdfsURI getLocation() {
        return location;
    }

    public void setLocation(HdfsURI loc) {
        location = loc;
    }

    public CloudConfiguration getCloudConfiguration() {
        return cloudConfiguration;
    }

    public void setCloudConfiguration(CloudConfiguration cloudConfiguration) {
        this.cloudConfiguration = cloudConfiguration;
        if (cloudConfiguration == null) {
            cloudConfigurationProperties = null;
            return;
        }
        TCloudConfiguration thrift = new TCloudConfiguration();
        cloudConfiguration.toThrift(thrift);
        cloudConfigurationProperties = new HashMap<>(thrift.getCloud_properties());
        // This is derived from the other properties and can contain credentials in a second form.
        cloudConfigurationProperties.remove(HadoopExt.HADOOP_CLOUD_CONFIGURATION_STRING);
    }

    @Override
    public void gsonPostProcess() {
        if (cloudConfigurationProperties != null) {
            cloudConfiguration = null;
            try {
                CloudConfiguration restored =
                        CloudConfigurationFactory.buildCloudConfigurationForStorage(cloudConfigurationProperties);
                if (restored != null && restored.getCloudType() != CloudType.DEFAULT) {
                    cloudConfiguration = restored;
                    return;
                }
            } catch (RuntimeException e) {
                // A malformed function must not prevent the FE from loading its image or edit log.
            }
            LOG.warn("Cannot restore cloud configuration for UDF {}; recreate the function before using it", name);
        }
    }

    public TFunctionBinaryType getBinaryType() {
        return binaryType;
    }

    public void setBinaryType(TFunctionBinaryType type) {
        binaryType = type;
    }

    public boolean isAI() {
        return binaryType == TFunctionBinaryType.AI;
    }

    public void setArgNames(List<String> names) {
        if (names != null) {
            argNames = names.toArray(new String[0]);
            Preconditions.checkState(argNames.length == argTypes.length);
        }
    }

    public void setDefaultNamedArgs(Vector<Pair<String, Expr>> defaultArgExprs) {
        this.defaultArgExprs = defaultArgExprs;
    }

    public Vector<Pair<String, Expr>> getDefaultNamedArgs() {
        return defaultArgExprs;
    }

    public List<Expr> getLastDefaultsFromN(int n) {
        if (defaultArgExprs == null || n >= argTypes.length || n < getRequiredArgNum()) {
            return null;
        }
        return defaultArgExprs.subList(n - getRequiredArgNum(), defaultArgExprs.size()).
                stream().map(x -> x.second).collect(Collectors.toList());
    }

    public Expr getDefaultNamedExpr(String argName) {
        if (defaultArgExprs == null) {
            return null;
        }
        for (Pair<String, Expr> arg : defaultArgExprs) {
            if (arg.first.equals(argName)) {
                return arg.second;
            }
        }
        return null;
    }

    public int getRequiredArgNum() {
        return argTypes.length - (defaultArgExprs == null ? 0 : defaultArgExprs.size());
    }

    public boolean hasVarArgs() {
        return hasVarArgs;
    }

    public boolean isUserVisible() {
        return userVisible;
    }

    public void setUserVisible(boolean userVisible) {
        this.userVisible = userVisible;
    }

    // TODO: It's dangerous to change this directly because it may change the global function state.
    // Make sure you use a copy of the global function.
    public void setArgsType(Type[] newTypes) {
        argTypes = newTypes;
    }

    public Type getVarArgsType() {
        if (!hasVarArgs) {
            return InvalidType.INVALID;
        }
        Preconditions.checkState(argTypes.length > 0);
        return argTypes[argTypes.length - 1];
    }

    public boolean isPolymorphic() {
        return isPolymorphic;
    }

    public void setPolymorphic(boolean isPolymorphic) {
        this.isPolymorphic = isPolymorphic;
    }

    public boolean isMetaFunction() {
        return isMetaFunction;
    }

    public void setMetaFunction(boolean metaFunction) {
        isMetaFunction = metaFunction;
    }

    public long getFunctionId() {
        return functionId;
    }

    public void setFunctionId(long functionId) {
        this.functionId = functionId;
    }

    public void setHasVarArgs(boolean v) {
        hasVarArgs = v;
    }

    public void setId(long id) {
        this.id = id;
    }

    public long getId() {
        return id;
    }

    public void setChecksum(String checksum) {
        this.checksum = checksum;
    }

    public String getChecksum() {
        return checksum;
    }

    // TODO: It's dangerous to change this directly because it may change the global function state.
    // Make sure you use a copy of the global function.
    public void setRetType(Type retType) {
        this.retType = retType;
    }

    // TODO(cmy): Currently we judge whether it is UDF by wheter the 'location' is set.
    // Maybe we should use a separate variable to identify,
    // but additional variables need to modify the persistence information.
    public boolean isUdf() {
        return location != null;
    }

    // Returns a string with the signature in human readable format:
    // FnName(argtype1, argtyp2).  e.g. Add(int, int)
    public String signatureString() {
        StringBuilder sb = new StringBuilder();
        sb.append(name.getFunction()).append("(").append(Joiner.on(", ").join(argTypes));
        if (hasVarArgs) {
            sb.append("...");
        }
        sb.append(")");
        return sb.toString();
    }

    public boolean isNullable() {
        return isNullable;
    }

    public void setIsNullable(boolean isNullable) {
        this.isNullable = isNullable;
    }

    public boolean isCouldApplyDictOptimize() {
        return couldApplyDictOptimize;
    }

    public void setCouldApplyDictOptimize(boolean couldApplyDictOptimize) {
        this.couldApplyDictOptimize = couldApplyDictOptimize;
    }

    public AggStateDesc getAggStateDesc() {
        return aggStateDesc;
    }

    public void setAggStateDesc(AggStateDesc aggStateDesc) {
        this.aggStateDesc = aggStateDesc;
    }

    public void setFunctionName(FunctionName name) {
        this.name = name;
    }

    // Compares this to 'other' for mode.
    public boolean compare(Function other, CompareMode mode) {
        switch (mode) {
            case IS_IDENTICAL:
                return isIdentical(other);
            case IS_INDISTINGUISHABLE:
                return isIndistinguishable(other);
            case IS_SUPERTYPE_OF:
                return isSubtype(other);
            case IS_NONSTRICT_SUPERTYPE_OF:
                return isAssignCompatible(other);
            default:
                Preconditions.checkState(false);
                return false;
        }
    }

    private boolean compareNamedArguments(Function other, int start, BiFunction<Type, Type, Boolean> notMatch) {
        if (!this.hasNamedArg() || other.argNames.length > this.argNames.length ||
                other.hasVarArgs || this.hasVarArgs) {
            return false;
        }
        boolean[] mask = new boolean[other.argTypes.length];
        for (int i = start; i < this.argTypes.length; ++i) {
            boolean found = false;
            for (int j = start; j < other.argTypes.length && !found; ++j) {
                if (!mask[j] && this.argNames[i].equals(other.argNames[j])) {
                    if (notMatch.apply(other.argTypes[j], argTypes[i])) {
                        return false;
                    }
                    found = true;
                    mask[j] = true;
                }
            }
            if (!found) {
                // not default
                if (this.getDefaultNamedExpr(this.argNames[i]) == null) {
                    return false;
                }
            }
        }
        // Every supplied name must belong to this overload, even when its other parameters have defaults.
        for (int i = start; i < mask.length; i++) {
            if (!mask[i]) {
                return false;
            }
        }
        return true;
    }

    private boolean comparePositionalArguments(Function other, int start, BiFunction<Type, Type, Boolean> notMatch) {
        if (other.argTypes.length > this.argTypes.length ||
                other.hasVarArgs || this.hasVarArgs || other.argTypes.length < getRequiredArgNum()) {
            return false;
        }
        for (int i = start; i < other.argTypes.length; ++i) {
            if (notMatch.apply(other.argTypes[i], argTypes[i])) {
                return false;
            }
        }
        return true;
    }

    /**
     * Returns true if 'this' is a supertype of 'other'. Each argument in other must
     * be implicitly castable to the matching argument in this.
     * TODO: look into how we resolve implicitly castable functions. Is there a rule
     * for "most" compatible or maybe return an error if it is ambiguous?
     */
    private boolean isSubtype(Function other) {
        int startArgIndex = 0;
        String functionName = other.getFunctionName().getFunction();
        // If function first arg must be boolean, we don't check it.
        if (functionName.equalsIgnoreCase("if")) {
            startArgIndex = 1;
        }
        if (other.hasNamedArg()) {
            return compareNamedArguments(other, startArgIndex,
                    (Type ot, Type m) -> !ot.matchesType(m) && !TypeManager.isImplicitlyCastable(ot, m, true));
        } else if (this.defaultArgExprs != null && !other.hasVarArgs) {
            // positional args with defaults in table functions
            return comparePositionalArguments(other, startArgIndex,
                    (Type ot, Type m) -> !ot.matchesType(m) && !TypeManager.isImplicitlyCastable(ot, m, true));
        } else {
            if (!this.hasVarArgs && other.argTypes.length != this.argTypes.length) {
                return false;
            }
            if (this.hasVarArgs && other.argTypes.length < this.argTypes.length) {
                return false;
            }
            for (int i = startArgIndex; i < this.argTypes.length; ++i) {
                // Normally, if type A matches type B, then A and B must be implicitly castable,
                // but if one of the types is pseudotype, this rule does not hold anymore, so here
                // we check type match first.
                if (other.argTypes[i].matchesType(this.argTypes[i])) {
                    continue;
                }
                if (!TypeManager.isImplicitlyCastable(other.argTypes[i], this.argTypes[i], true)) {
                    return false;
                }
            }

            // Check trailing varargs.
            if (this.hasVarArgs) {
                for (int i = this.argTypes.length; i < other.argTypes.length; ++i) {
                    if (other.argTypes[i].matchesType(getVarArgsType())) {
                        continue;
                    }
                    if (!TypeManager.isImplicitlyCastable(other.argTypes[i], getVarArgsType(), true)) {
                        return false;
                    }
                }
            }
        }
        return true;
    }

    // return true if 'this' is assign-compatible from 'other'.
    // Each argument in 'other' must be assign-compatible to the matching argument in 'this'.
    private boolean isAssignCompatible(Function other) {
        if (other.hasNamedArg()) {
            return compareNamedArguments(other, 0,
                    (Type ot, Type m) -> !ot.matchesType(m) && !TypeManager.canCastTo(ot, m));
        } else if (this.defaultArgExprs != null && !other.hasVarArgs) {
            // positional args with defaults in table functions
            return comparePositionalArguments(other, 0,
                    (Type ot, Type m) -> !ot.matchesType(m) && !TypeManager.canCastTo(ot, m));
        } else {
            if (!this.hasVarArgs && other.argTypes.length != this.argTypes.length) {
                return false;
            }
            if (this.hasVarArgs && other.argTypes.length < this.argTypes.length) {
                return false;
            }
            for (int i = 0; i < this.argTypes.length; ++i) {
                if (other.argTypes[i].matchesType(this.argTypes[i])) {
                    continue;
                }
                if (!TypeManager.canCastTo(other.argTypes[i], argTypes[i])) {
                    return false;
                }
            }
            // Check trailing varargs.
            if (this.hasVarArgs) {
                for (int i = this.argTypes.length; i < other.argTypes.length; ++i) {
                    if (other.argTypes[i].matchesType(getVarArgsType())) {
                        continue;
                    }
                    if (!TypeManager.canCastTo(other.argTypes[i], getVarArgsType())) {
                        return false;
                    }
                }
            }
        }
        return true;
    }

    private boolean isIdentical(Function o) {
        if (!o.name.equals(name)) {
            return false;
        }
        if (o.argTypes.length != this.argTypes.length) {
            return false;
        }
        if (o.hasVarArgs != this.hasVarArgs) {
            return false;
        }

        if (o.hasNamedArg()) {
            return compareNamedArguments(o, 0,
                    (Type ot, Type m) -> !ot.matchesType(m));
        } else if (this.defaultArgExprs != null && !o.hasVarArgs) { // positional args with defaults in table functions
            return comparePositionalArguments(o, 0,
                    (Type ot, Type m) -> !ot.matchesType(m));
        } else {
            for (int i = 0; i < this.argTypes.length; ++i) {
                if (!o.argTypes[i].matchesType(this.argTypes[i])) {
                    return false;
                }
            }
        }
        return true;
    }

    private boolean isIndistinguishable(Function o) {
        if (!o.name.equals(name)) {
            return false;
        }
        int minArgs = Math.min(o.argTypes.length, this.argTypes.length);
        // The first fully specified args must be identical.
        if (o.hasNamedArg()) {
            return compareNamedArguments(o, 0,
                    (Type ot, Type m) -> !ot.isNull() && !m.isNull() && !ot.matchesType(m));
        } else if (this.defaultArgExprs != null && !o.hasVarArgs) { // positional args with defaults in table functions
            return comparePositionalArguments(o, 0,
                    (Type ot, Type m) -> !ot.isNull() && !m.isNull() && !ot.matchesType(m));
        } else {
            for (int i = 0; i < minArgs; ++i) {
                if (o.argTypes[i].isNull() || this.argTypes[i].isNull()) {
                    continue;
                }
                if (!o.argTypes[i].matchesType(this.argTypes[i])) {
                    return false;
                }
            }
            if (o.argTypes.length == this.argTypes.length) {
                return true;
            }

            if (o.hasVarArgs && this.hasVarArgs) {
                if (!o.getVarArgsType().matchesType(this.getVarArgsType())) {
                    return false;
                }
                if (this.getNumArgs() > o.getNumArgs()) {
                    for (int i = minArgs; i < this.getNumArgs(); ++i) {
                        if (this.argTypes[i].isNull()) {
                            continue;
                        }
                        if (!this.argTypes[i].matchesType(o.getVarArgsType())) {
                            return false;
                        }
                    }
                } else {
                    for (int i = minArgs; i < o.getNumArgs(); ++i) {
                        if (o.argTypes[i].isNull()) {
                            continue;
                        }
                        if (!o.argTypes[i].matchesType(this.getVarArgsType())) {
                            return false;
                        }
                    }
                }
                return true;
            } else if (o.hasVarArgs) {
                // o has var args so check the remaining arguments from this
                if (o.getNumArgs() > minArgs) {
                    return false;
                }
                for (int i = minArgs; i < this.getNumArgs(); ++i) {
                    if (this.argTypes[i].isNull()) {
                        continue;
                    }
                    if (!this.argTypes[i].matchesType(o.getVarArgsType())) {
                        return false;
                    }
                }
                return true;
            } else if (this.hasVarArgs) {
                // this has var args so check the remaining arguments from s
                if (this.getNumArgs() > minArgs) {
                    return false;
                }
                for (int i = minArgs; i < o.getNumArgs(); ++i) {
                    if (o.argTypes[i].isNull()) {
                        continue;
                    }
                    if (!o.argTypes[i].matchesType(this.getVarArgsType())) {
                        return false;
                    }
                }
                return true;
            } else {
                // Neither has var args and the lengths don't match
                return false;
            }
        }
    }

    private static final Map<String, String> ACTUAL_NAMES = ImmutableMap.<String, String>builder()
            .put(FunctionSet.MAX_BY, FunctionSet.MAX_BY_V2)
            .put(FunctionSet.MIN_BY, FunctionSet.MIN_BY_V2)
            .build();

    public static String rectifyFunctionName(String s) {
        return Optional.ofNullable(ACTUAL_NAMES.get(s)).orElseGet(() -> {
            Optional<String> optSuffix = Optional.empty();
            if (s.endsWith(FunctionSet.STATE_SUFFIX)) {
                optSuffix = Optional.of(FunctionSet.STATE_SUFFIX);
            } else if (s.endsWith(FunctionSet.AGG_STATE_MERGE_SUFFIX)) {
                optSuffix = Optional.of(FunctionSet.AGG_STATE_MERGE_SUFFIX);
            } else if (s.endsWith(FunctionSet.AGG_STATE_UNION_SUFFIX)) {
                optSuffix = Optional.of(FunctionSet.AGG_STATE_UNION_SUFFIX);
            } else if (s.endsWith(FunctionSet.AGG_STATE_IF_SUFFIX)) {
                optSuffix = Optional.of(FunctionSet.AGG_STATE_IF_SUFFIX);
            } else if (s.endsWith(FunctionSet.AGG_STATE_COMBINE_SUFFIX)) {
                optSuffix = Optional.of(FunctionSet.AGG_STATE_COMBINE_SUFFIX);
            } else if (s.endsWith(FunctionSet.STATE_UNION_SUFFIX)) {
                optSuffix = Optional.of(FunctionSet.STATE_UNION_SUFFIX);
            } else if (s.endsWith(FunctionSet.STATE_MERGE_SUFFIX)) {
                optSuffix = Optional.of(FunctionSet.STATE_MERGE_SUFFIX);
            }
            if (optSuffix.isEmpty()) {
                return s;
            } else {
                String suffix = optSuffix.get();
                String prefix = s.substring(0, s.length() - suffix.length());
                return Optional.ofNullable(ACTUAL_NAMES.get(prefix))
                        .map(actualName -> actualName + suffix)
                        .orElse(s);
            }
        });
    }

    public TFunction toThrift() {
        if (cloudConfiguration == null) {
            if (legacyCloudConfiguration != null) {
                throw new IllegalStateException("UDF cloud configuration was saved in an unsupported format; "
                        + "recreate the function");
            }
            if (cloudConfigurationProperties != null) {
                throw new IllegalStateException("UDF cloud configuration could not be restored from persisted properties; "
                        + "recreate the function");
            }
        }
        TFunction fn = new TFunction();
        fn.setName(name.toThrift());
        fn.setBinary_type(binaryType);
        if (location != null) {
            fn.setHdfs_location(location.toString());
        }
        if (cloudConfiguration != null) {
            TCloudConfiguration tCloudConfiguration = new TCloudConfiguration();
            cloudConfiguration.toThrift(tCloudConfiguration);
            fn.setCloud_configuration(tCloudConfiguration);
        }
        ArrayList<TTypeDesc> result = Lists.newArrayList();
        for (Type t : argTypes) {
            result.add(TypeSerializer.toThrift(t));
        }
        fn.setArg_types(result);

        fn.setRet_type(TypeSerializer.toThrift(getReturnType()));
        fn.setHas_var_args(hasVarArgs);
        fn.setId(id);
        fn.setFid(functionId);
        if (!checksum.isEmpty()) {
            fn.setChecksum(checksum);
        }
        if (aggStateDesc != null) {
            fn.setAgg_state_desc(TypeSerializer.toThrift(aggStateDesc));
        }
        if (inputType != null) {
            fn.setInput_type(inputType);
        }
        if (strict) {
            fn.setStrict(true);
        }
        fn.setCould_apply_dict_optimize(couldApplyDictOptimize);
        return fn;
    }

    // Child classes must override this function.
    public String toSql(boolean ifNotExists) {
        return "";
    }

    protected void appendCreateHeader(StringBuilder sb, String functionTypeKeyword, boolean ifNotExists) {
        boolean isGlobal = getFunctionName().isGlobalFunction();
        sb.append("CREATE ");
        if (isGlobal) {
            sb.append("GLOBAL ");
        }
        if (functionTypeKeyword != null && !functionTypeKeyword.isEmpty()) {
            sb.append(functionTypeKeyword).append(" ");
        }
        sb.append("FUNCTION ");
        if (ifNotExists) {
            sb.append("IF NOT EXISTS ");
        }
        if (!isGlobal) {
            sb.append(dbName()).append(".");
        }
    }

    protected static void appendPropertiesBlock(StringBuilder sb, Map<String, String> props) {
        if (props == null || props.isEmpty()) {
            return;
        }
        sb.append("PROPERTIES (\n")
                .append(new PrintableMap<>(props, "=", true, true, true))
                .append("\n)\n");
    }

    protected static String binaryTypeToPropertyValue(TFunctionBinaryType type) {
        if (type == null) {
            return null;
        }
        switch (type) {
            case SRJAR:
                return CreateFunctionStmt.TYPE_STARROCKS_JAR;
            case PYTHON:
                return CreateFunctionStmt.TYPE_STARROCKS_PYTHON;
            case WASM:
                return CreateFunctionStmt.TYPE_STARROCKS_WASM;
            default:
                return null;
        }
    }

    public static Function getFunction(List<Function> fns, Function desc, CompareMode mode) {
        if (fns == null) {
            return null;
        }
        // First check for identical
        for (Function f : fns) {
            if (f.compare(desc, Function.CompareMode.IS_IDENTICAL)) {
                return f;
            }
        }
        if (mode == Function.CompareMode.IS_IDENTICAL) {
            return null;
        }

        // Next check for indistinguishable
        for (Function f : fns) {
            if (f.compare(desc, Function.CompareMode.IS_INDISTINGUISHABLE)) {
                return f;
            }
        }
        if (mode == Function.CompareMode.IS_INDISTINGUISHABLE) {
            return null;
        }

        // Next check for strict supertypes
        for (Function f : fns) {
            if (f.compare(desc, Function.CompareMode.IS_SUPERTYPE_OF)) {
                return f;
            }
        }
        if (mode == Function.CompareMode.IS_SUPERTYPE_OF) {
            return null;
        }
        // Finally check for non-strict supertypes
        for (Function f : fns) {
            if (f.compare(desc, Function.CompareMode.IS_NONSTRICT_SUPERTYPE_OF)) {
                return f;
            }
        }
        return null;
    }

    enum FunctionType {
        ORIGIN(0),
        SCALAR(1),
        AGGREGATE(2),
        TABLE(3),
        UNSUPPORTED(-1);

        private int code;

        FunctionType(int code) {
            this.code = code;
        }

        public int getCode() {
            return code;
        }

        public static FunctionType fromCode(int code) {
            switch (code) {
                case 0:
                    return ORIGIN;
                case 1:
                    return SCALAR;
                case 2:
                    return AGGREGATE;
                case 3:
                    return TABLE;
                default:
                    return UNSUPPORTED;
            }
        }
    }

    public String getSignature() {
        StringBuilder sb = new StringBuilder();
        sb.append(name.getFunction()).append("(");
        for (int i = 0; i < argTypes.length; ++i) {
            if (i != 0) {
                sb.append(',');
            }
            sb.append(argTypes[i].getPrimitiveType().toString());
        }
        if (hasVarArgs) {
            sb.append(", ...");
        }
        sb.append(")");
        return sb.toString();
    }

    public String getProperties() {
        return "";
    }

    public String getProperties(boolean hideLocation) {
        if (!hideLocation) {
            return getProperties();
        }

        String properties = getProperties();
        if (properties == null || properties.isEmpty()) {
            return properties;
        }

        try {
            JsonObject propertyObject = JsonParser.parseString(properties).getAsJsonObject();
            if (propertyObject.has(CreateFunctionStmt.FILE_KEY)) {
                propertyObject.addProperty(CreateFunctionStmt.FILE_KEY, CredentialMask.SHORT);
            }
            if (propertyObject.has("object_file")) {
                propertyObject.addProperty("object_file", CredentialMask.SHORT);
            }
            return new Gson().toJson(propertyObject);
        } catch (RuntimeException e) {
            return properties;
        }
    }

    public List<Comparable> getInfo(boolean isVerbose) {
        return getInfo(isVerbose, false);
    }

    public List<Comparable> getInfo(boolean isVerbose, boolean hideLocation) {
        List<Comparable> row = Lists.newArrayList();
        if (isVerbose) {
            // signature
            row.add(getSignature());
            // return type
            row.add(getReturnType().getPrimitiveType().toString());
            // function type
            // intermediate type
            if (this instanceof ScalarFunction) {
                row.add("Scalar");
                row.add("NULL");
            } else if (this instanceof AggregateFunction) {
                row.add("Aggregate");
                AggregateFunction aggFunc = (AggregateFunction) this;
                Type intermediateType = aggFunc.getIntermediateType();
                if (intermediateType != null) {
                    row.add(intermediateType.getPrimitiveType().toString());
                } else {
                    row.add("NULL");
                }
            } else if (this instanceof SqlFunction) {
                row.add("SQL");
                row.add("NULL");
            } else {
                row.add("Table");
                row.add("NULL");
            }
            // property
            row.add(getProperties(hideLocation));
        } else {
            row.add(functionName());
        }
        return row;
    }

    @Override
    public int hashCode() {
        return Objects.hashCode(name, hasVarArgs, argTypes.length);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        return obj != null && obj.getClass() == this.getClass() && isIdentical((Function) obj);
    }

    // just shallow copy
    public Function copy() {
        return new Function(this);
    }

    public Function updateArgType(Type[] newTypes) {
        if (!ArrayUtils.isEquals(argTypes, newTypes)) {
            Function newFunc = copy();
            newFunc.setArgsType(newTypes);
            return newFunc;
        }

        return this;
    }
}
