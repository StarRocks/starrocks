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

package com.starrocks.type;

import com.google.common.base.Objects;
import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.gson.annotations.SerializedName;

import java.util.List;

/**
 * AggStateDesc is used to get the aggregate function which's used for common aggregate function state.
 * Aggregate function's state needs to find the associated aggregate function, to get the aggregate function,
 * we need to know the function name, return type, argument types and result nullable.
 */
public class AggStateDesc {
    private static final boolean DEFAULT_RESULT_NULLABLE = true;

    // aggregate function's name
    @SerializedName(value = "functionName")
    private final String functionName;
    // aggregate function's argument types
    @SerializedName(value = "argTypes")
    private final List<Type> argTypes;
    // aggregate function's return type
    @SerializedName(value = "returnType")
    private final Type returnType;
    // aggregate function's result nullable
    @SerializedName(value = "resultNullable")
    private final Boolean resultNullable;

    public AggStateDesc(String functionName,
                        Type returnType,
                        List<Type> argTypes,
                        boolean resultNullable) {
        Preconditions.checkNotNull(functionName, "functionName should not be null");
        Preconditions.checkNotNull(returnType, "returnType should not be null");
        Preconditions.checkNotNull(argTypes, "argTypes should not be null");
        this.functionName = functionName;
        this.returnType = returnType;
        this.argTypes = argTypes;
        this.resultNullable = resultNullable;
    }

    AggStateDesc(String functionName, Type returnType, List<Type> argTypes) {
        this(functionName, returnType, argTypes, isAggFuncResultNullable(functionName));
    }

    public static boolean isAggFuncResultNullable(String functionName) {
        // To be more compatible, always set result nullable to true here. This may decrease the performance of runtime
        // but can be more compatible with different aggregate functions and inputs.
        // this.resultNullable = !FunctionSet.alwaysReturnNonNullableFunctions.contains(functionName);
        if ("count".equalsIgnoreCase(functionName)) {
            return false;
        }
        return DEFAULT_RESULT_NULLABLE;
    }

    public List<Type> getArgTypes() {
        return argTypes;
    }

    public Type getReturnType() {
        return returnType;
    }

    public Boolean getResultNullable() {
        return resultNullable;
    }

    public String getFunctionName() {
        return functionName;
    }

    @Override
    public int hashCode() {
        return Objects.hashCode(functionName, argTypes, returnType, resultNullable);
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof AggStateDesc)) {
            return false;
        }
        AggStateDesc other = (AggStateDesc) o;
        // result nullable
        if (resultNullable != other.resultNullable) {
            return false;
        }
        // func name
        if (!functionName.equalsIgnoreCase(other.functionName)) {
            return false;
        }
        // return type
        if (!returnType.equals(other.returnType)) {
            return false;
        }
        // arg types
        int subTypeNumber = argTypes.size();
        if (subTypeNumber != other.argTypes.size()) {
            return false;
        }
        for (int i = 0; i < subTypeNumber; i++) {
            if (!argTypes.get(i).equals(other.argTypes.get(i))) {
                return false;
            }
        }
        return true;
    }

    public AggStateDesc clone() {
        return new AggStateDesc(functionName, returnType, Lists.newArrayList(argTypes), resultNullable);
    }

    @Override
    public String toString() {
        return toSql();
    }

    public String toSql() {
        StringBuilder sb = new StringBuilder();
        sb.append(functionName).append("(");
        for (int i = 0; i < argTypes.size(); i++) {
            if (i > 0) {
                sb.append(", ");
            }
            sb.append(argTypes.get(i).toSql());
        }
        sb.append(")");
        return sb.toString();
    }
}