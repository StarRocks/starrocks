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

import com.google.common.base.Joiner;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableSortedSet;
import com.starrocks.catalog.AggregateFunction;
import com.starrocks.catalog.Function;
import com.starrocks.catalog.FunctionName;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.ScalarFunction;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.ast.expression.ArithmeticExpr;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.FunctionParams;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.common.TypeManager;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.type.ArrayType;
import com.starrocks.type.BooleanType;
import com.starrocks.type.DecimalType;
import com.starrocks.type.FloatType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.InvalidType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.ScalarType;
import com.starrocks.type.Type;
import com.starrocks.type.TypeFactory;
import com.starrocks.type.VarbinaryType;
import com.starrocks.type.VarcharType;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.starrocks.catalog.Function.CompareMode.IS_NONSTRICT_SUPERTYPE_OF;

public class DecimalV3FunctionAnalyzer {
    public static final Set<String> DECIMAL_UNARY_FUNCTION_SET =
            new ImmutableSortedSet.Builder<>(String::compareTo)
                    .add(FunctionSet.ABS).add(FunctionSet.POSITIVE).add(FunctionSet.NEGATIVE)
                    .add(FunctionSet.MONEY_FORMAT).add(FunctionSet.MATERIALIZE).build();

    public static final Set<String> DECIMAL_IDENTICAL_TYPE_FUNCTION_SET =
            new ImmutableSortedSet.Builder<>(String::compareTo)
                    .add(FunctionSet.LEAST).add(FunctionSet.GREATEST).add(FunctionSet.NULLIF)
                    .add(FunctionSet.IFNULL).add(FunctionSet.COALESCE).add(FunctionSet.MOD)
                    .add(FunctionSet.ICEBERG_TRANSFORM_TRUNCATE).add(FunctionSet.ICEBERG_TRANSFORM_BUCKET).build();

    // For array agg functions, its return type should be arrayed of input type.
    public static final Set<String> DECIMAL_ARRAY_AGG_FUNCTION_SAME_TYPE =
            new ImmutableSortedSet.Builder<>(String::compareTo)
                    .add(FunctionSet.ARRAY_AGG)
                    .add(FunctionSet.ARRAY_AGG_DISTINCT)
                    .build();

    public static final Set<String> DECIMAL_AGG_FUNCTION_SAME_TYPE =
            new ImmutableSortedSet.Builder<>(String::compareTo)
                    .add(FunctionSet.MAX).add(FunctionSet.MIN)
                    .add(FunctionSet.LEAD).add(FunctionSet.LAG)
                    .add(FunctionSet.FIRST_VALUE).add(FunctionSet.LAST_VALUE)
                    .add(FunctionSet.ANY_VALUE)
                    .add(FunctionSet.ANY_VALUE)
                    .add(FunctionSet.APPROX_TOP_K)
                    .add(FunctionSet.HISTOGRAM)
                    .add(FunctionSet.HISTOGRAM_HLL_NDV)
                    .add(FunctionSet.ARRAY_UNIQUE_AGG) // array_unique_agg(array<decimal>) -> array<decimal>
                    .addAll(DECIMAL_ARRAY_AGG_FUNCTION_SAME_TYPE)
                    .build();

    public static final Set<String> DECIMAL_AGG_FUNCTION_WIDER_TYPE =
            new ImmutableSortedSet.Builder<>(String::compareTo)
                    .add(FunctionSet.COUNT).add(FunctionSet.SUM)
                    .add(FunctionSet.MULTI_DISTINCT_SUM).add(FunctionSet.AVG).add(FunctionSet.VARIANCE)
                    .add(FunctionSet.VARIANCE_POP).add(FunctionSet.VAR_POP).add(FunctionSet.VARIANCE_SAMP)
                    .add(FunctionSet.VAR_SAMP).add(FunctionSet.STD).add(FunctionSet.STDDEV).add(FunctionSet.STDDEV_POP)
                    .add(FunctionSet.STDDEV_SAMP).build();

    public static final Set<String> DECIMAL_AGG_VARIANCE_STDDEV_TYPE =
            new ImmutableSortedSet.Builder<>(String::compareTo)
                    .add(FunctionSet.VARIANCE).add(FunctionSet.VARIANCE_POP).add(FunctionSet.VAR_POP)
                    .add(FunctionSet.VARIANCE_SAMP).add(FunctionSet.VAR_SAMP).add(FunctionSet.STD)
                    .add(FunctionSet.STDDEV).add(FunctionSet.STDDEV_POP).add(FunctionSet.STDDEV_SAMP).build();

    public static final Set<String> DECIMAL_SUM_FUNCTION_TYPE =
            new ImmutableSortedSet.Builder<>(String::compareTo).add(FunctionSet.SUM)
                    .add(FunctionSet.MULTI_DISTINCT_SUM).build();

    private static final ScalarType DECIMAL128P38S0 = TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL128, 38, 0);
    private static final ScalarType DECIMAL256P76S0 = TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL256, 76, 0);

    // For decimal32/64/128/256 types, normalize argType's scale and precision
    private static Type[] normalizeDecimalArgTypes(final Type[] argTypes, String fnName) {
        if (argTypes == null || argTypes.length == 0) {
            return argTypes;
        }

        if (DECIMAL_IDENTICAL_TYPE_FUNCTION_SET.contains(fnName) || fnName.equalsIgnoreCase(FunctionSet.IF)) {
            boolean isIfFunc = fnName.equals(FunctionSet.IF);
            int commonTypeStartIdx = isIfFunc ? 1 : 0;
            if (Arrays.stream(argTypes, commonTypeStartIdx, argTypes.length).noneMatch(Type::isDecimalV3)) {
                return argTypes;
            }
            Type commonType = TypeManager.getCommonType(argTypes, commonTypeStartIdx, argTypes.length);
            Type[] newArgType = new Type[argTypes.length];
            newArgType[0] = isIfFunc ? BooleanType.BOOLEAN : argTypes[0];
            Arrays.fill(newArgType, commonTypeStartIdx, argTypes.length, commonType);
            return newArgType;
        }

        if (FunctionSet.ARRAY_INTERSECT.equalsIgnoreCase(fnName) || FunctionSet.ARRAY_CONCAT.equalsIgnoreCase(fnName)) {
            Type[] childTypes = Arrays.stream(argTypes).map(a -> {
                if (a.isArrayType()) {
                    return ((ArrayType) a).getItemType();
                } else {
                    return a;
                }
            }).toArray(Type[]::new);
            Preconditions.checkState(Arrays.stream(childTypes).anyMatch(Type::isDecimalV3));
            Type commonType = new ArrayType(TypeManager.getCommonType(childTypes, 0, childTypes.length));
            return Arrays.stream(argTypes).map(t -> commonType).toArray(Type[]::new);
        }

        if (FunctionSet.ARRAYS_OVERLAP.equalsIgnoreCase(fnName) ||
                FunctionSet.ARRAY_CONTAINS_ALL.equalsIgnoreCase(fnName) ||
                FunctionSet.ARRAY_CONTAINS_SEQ.equalsIgnoreCase(fnName)) {
            Preconditions.checkState(argTypes.length == 2);
            Type[] childTypes = Arrays.stream(argTypes).map(a -> {
                if (a.isArrayType()) {
                    return ((ArrayType) a).getItemType();
                } else {
                    return a;
                }
            }).toArray(Type[]::new);
            ArrayType commonType = new ArrayType(TypeManager.getAssignmentCompatibleType(childTypes[0], childTypes[1], false));
            return new Type[] {commonType, commonType};
        }
        if (FunctionSet.ARRAY_CONTAINS.equalsIgnoreCase(fnName) || FunctionSet.ARRAY_POSITION.equalsIgnoreCase(fnName)) {
            Preconditions.checkState(argTypes.length == 2);
            Type[] childTypes = Arrays.stream(argTypes).map(a -> {
                if (a.isArrayType()) {
                    return ((ArrayType) a).getItemType();
                } else {
                    return a;
                }
            }).toArray(Type[]::new);
            Type commonType = TypeManager.getAssignmentCompatibleType(childTypes[0], childTypes[1], false);
            ArrayType arrayType = new ArrayType(commonType);
            return new Type[] {arrayType, commonType};
        }

        return argTypes;
    }

    public static Function getFunctionOfRound(FunctionCallExpr node, Function fn, List<Type> argumentTypes) {
        return getFunctionOfRound(node.getParams(), fn, argumentTypes);
    }

    private static Function getFunctionOfRound(FunctionParams params, Function fn, List<Type> argumentTypes) {
        final Type firstArgType = argumentTypes.get(0);
        final Expr secondArg;
        // For unary round, round(x) <==> round(x, 0)
        if (argumentTypes.size() == 1) {
            secondArg = new IntLiteral(0);
        } else {
            secondArg = params.exprs().get(1);
        }

        // Double version of truncate
        if (!firstArgType.isDecimalV3()) {
            return fn;
        }

        // For simplicity, we use decimal128(38, ?) as return type, or decimal256(76, ?) for a decimal256 argument,
        // so we only need to figure out the scale
        final int originalScale = ((ScalarType) firstArgType).getScalarScale();
        final PrimitiveType returnPrimitiveType =
                firstArgType.isDecimal256() ? PrimitiveType.DECIMAL256 : PrimitiveType.DECIMAL128;
        final int returnPrecision = PrimitiveType.getMaxPrecisionOfDecimal(returnPrimitiveType);
        final int returnScale;
        final Type returnType;

        if (secondArg instanceof IntLiteral) {
            final int expectedScale = (int) ((IntLiteral) secondArg).getValue();

            // If scale expand, we use the maximum precision as the result's precision
            // Invalid expectedScale, modify it to lower bounder
            // Scale reduce
            if (expectedScale > originalScale) {
                // truncate(0.1, 10000) is treated as truncate(0.1, 38), type of result is decimal128(38, 38)
                returnScale = Math.min(expectedScale, returnPrecision);
            } else {
                returnScale = Math.max(expectedScale, 0);
            }
            returnType = createType(returnPrimitiveType, -1, returnPrecision, returnScale);
        } else if (ExprUtils.containsSlotRef(secondArg)) {
            returnScale = originalScale;
            returnType = createType(returnPrimitiveType, -1, returnPrecision, returnScale);
        } else {
            return ExprUtils.getBuiltinFunction(fn.getFunctionName().getFunction(),
                    new Type[] {FloatType.DOUBLE, IntegerType.INT},
                    Function.CompareMode.IS_NONSTRICT_SUPERTYPE_OF);
        }

        ScalarFunction newFn = new ScalarFunction(fn.getFunctionName(), argumentTypes, returnType,
                fn.getLocation(), ((ScalarFunction) fn).getSymbolName(),
                ((ScalarFunction) fn).getPrepareFnSymbol(),
                ((ScalarFunction) fn).getCloseFnSymbol());
        newFn.setFunctionId(fn.getFunctionId());
        newFn.setChecksum(fn.getChecksum());
        newFn.setBinaryType(fn.getBinaryType());
        newFn.setHasVarArgs(fn.hasVarArgs());
        newFn.setId(fn.getId());
        newFn.setUserVisible(fn.isUserVisible());

        return newFn;
    }

    /**
     * Create a scalar type with specified parameters.
     *
     * @param type      the primitive type
     * @param len       length for CHAR/VARCHAR types
     * @param precision precision for DECIMAL types
     * @param scale     scale for DECIMAL types
     * @return the created ScalarType
     */
    private static ScalarType createType(PrimitiveType type, int len, int precision, int scale) {
        return switch (type) {
            case CHAR -> TypeFactory.createCharType(len);
            case VARCHAR -> TypeFactory.createVarcharType(len);
            case VARBINARY -> TypeFactory.createVarbinary(len);
            case DECIMALV2 -> TypeFactory.createDecimalV2Type(precision, scale);
            case DECIMAL32, DECIMAL64, DECIMAL128, DECIMAL256 -> TypeFactory.createDecimalV3Type(type, precision, scale);
            default -> TypeFactory.createType(type);
        };
    }

    public static AggregateFunction rectifyAggregationFunction(AggregateFunction fn, Type argType, Type returnType) {
        if (argType.isDecimalV2() || argType.isDecimalV3()) {
            if (fn.functionName().equals(FunctionSet.COUNT) || fn.functionName().equals(FunctionSet.COUNT_IF)) {
                // count & count_if function return type always bigint
                returnType = fn.getReturnType();
            } else if (fn.functionName().equals(FunctionSet.AVG)) {
                // avg on decimal complies with Snowflake-style
                // avg actual processed like sum()/count(), it also has a risk of overflow if the scale is too large,
                // so we limit the maximum scale for this case
                int scale = ((ScalarType) argType).getScalarScale();
                ScalarType rhsType = argType.isDecimal256() ? DECIMAL256P76S0 : DECIMAL128P38S0;

                if (argType.isDecimal256() && scale > 36) {
                    argType = TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL256, 76, 36);
                } else if (!argType.isDecimal256() && scale > 18) {
                    argType = TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL128, 38, 18);
                }

                final ArithmeticExpr.TypeTriple triple =
                        getReturnTypeOfDecimal(ArithmeticExpr.Operator.DIVIDE, (ScalarType) argType, rhsType);
                returnType = triple.returnType;
            } else if (fn.functionName().equals(FunctionSet.APPROX_TOP_K)) {
                returnType = FunctionSet.APPROX_TOP_N_RET_TYPE_BUILDER.apply(argType);
            } else if (DECIMAL_AGG_VARIANCE_STDDEV_TYPE.contains(fn.functionName())) {
                returnType = argType;
            } else if (argType.isDecimalV3() && DECIMAL_SUM_FUNCTION_TYPE.contains(fn.functionName())) {
                // For decimal aggregation sum, there is a risk of overflow if the scale is too large,
                // so we limit the maximum scale for this case
                int scale = ((ScalarType) argType).getScalarScale();
                if (argType.isDecimal256() && scale > 36) {
                    argType = TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL256, 76, 36);
                    returnType = argType;
                } else if (!argType.isDecimal256() && scale > 18) {
                    argType = TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL128, 38, 18);
                    returnType = argType;
                }
            } else if (DECIMAL_ARRAY_AGG_FUNCTION_SAME_TYPE.contains(fn.functionName())) {
                // array_agg and array_agg_distinct return type is the same as the input type
                returnType = new ArrayType(argType);
            }
        }

        Type[] decimalTypes = new Type[fn.getNumArgs()];
        Arrays.fill(decimalTypes, argType);
        Type[] args = replaceArgDecimalType(fn.getArgs(), decimalTypes);

        AggregateFunction newFn = (AggregateFunction) fn.copy();
        newFn.setArgsType(args);
        newFn.setRetType(returnType);
        return newFn;
    }

    // This function is used to convert the sum(distinct) function to the multi_distinct_sum function in
    // optimizing phase and PlanFragment building phase.
    // Decimal types of multi_distinct_sum must be rectified because the function signature registered in
    // FunctionSet contains wildcard decimal types which is invalid in BE, so it is forbidden to be used
    // without decimal type rectification.
    public static Function convertSumToMultiDistinctSum(Function sumFn, Type argType) {
        AggregateFunction fn = (AggregateFunction) ExprUtils.getBuiltinFunction(FunctionSet.MULTI_DISTINCT_SUM,
                new Type[] {argType},
                IS_NONSTRICT_SUPERTYPE_OF);
        Preconditions.checkArgument(fn != null);
        // Only rectify decimal typed functions.
        if (!argType.isDecimalV3()) {
            return fn;
        }
        ScalarType decimalType;
        if (argType.isDecimal256()) {
            decimalType = TypeFactory.createDecimalV3NarrowestType(76, ((ScalarType) argType).getScalarScale());
        } else {
            decimalType = TypeFactory.createDecimalV3NarrowestType(38, ((ScalarType) argType).getScalarScale());
        }
        AggregateFunction newFn = new AggregateFunction(
                fn.getFunctionName(), Arrays.asList(sumFn.getArgs()), decimalType,
                fn.getIntermediateType(), fn.hasVarArgs());

        newFn.setFunctionId(fn.getFunctionId());
        newFn.setChecksum(fn.getChecksum());
        newFn.setBinaryType(fn.getBinaryType());
        newFn.setHasVarArgs(fn.hasVarArgs());
        newFn.setId(fn.getId());
        newFn.setUserVisible(fn.isUserVisible());
        newFn.setisAnalyticFn(fn.isAnalyticFn());
        return newFn;
    }

    // When converting avg(distinct) into sum(distinct)/count(distinct), invoke this function to
    // rectify the sum function(is_distinct flag is on) that contains wildcard decimal types.
    public static Function rectifySumDistinct(Function sumFn, Type argType) {
        if (!argType.isDecimalV3()) {
            return sumFn;
        }
        ScalarType decimalType = (ScalarType) argType;
        AggregateFunction fn = (AggregateFunction) sumFn;
        ScalarType retType;
        // TODO(stephen): support auto scale up decimal precision
        if (argType.isDecimal256()) {
            retType = TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL256, 76, decimalType.getScalarScale());
        } else {
            retType = TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL128, 38, decimalType.getScalarScale());
        }
        AggregateFunction newFn = new AggregateFunction(
                fn.getFunctionName(), Collections.singletonList(decimalType), retType,
                fn.getIntermediateType(), fn.hasVarArgs());
        newFn.setFunctionId(fn.getFunctionId());
        newFn.setChecksum(fn.getChecksum());
        newFn.setBinaryType(fn.getBinaryType());
        newFn.setHasVarArgs(fn.hasVarArgs());
        newFn.setId(fn.getId());
        newFn.setUserVisible(fn.isUserVisible());
        newFn.setisAnalyticFn(fn.isAnalyticFn());
        return newFn;
    }

    public static boolean argumentTypeContainDecimalV3(String fnName, Type[] argumentTypes) {
        if (FunctionSet.DECIMAL_ROUND_FUNCTIONS.contains(fnName)) {
            return true;
        }

        if (FunctionSet.ARRAY_CONTAINS.equalsIgnoreCase(fnName) ||
                FunctionSet.ARRAY_POSITION.equalsIgnoreCase(fnName)) {
            if (argumentTypes.length != 2) {
                return false;
            }
            // An untyped NULL is admitted as the array argument; treat it like an array so a decimal
            // element goes through decimal rectification instead of keeping wildcard decimal arg types.
            if (argumentTypes[0].isArrayType()) {
                return ((ArrayType) argumentTypes[0]).getItemType().isDecimalV3() || argumentTypes[1].isDecimalV3();
            }
            return argumentTypes[0].isNull() && argumentTypes[1].isDecimalV3();
        }

        if (Arrays.stream(argumentTypes).anyMatch(Type::isDecimalV3)) {
            return true;
        }

        // check array child type
        return Arrays.stream(argumentTypes).filter(Type::isArrayType).map(t -> (ArrayType) t)
                .anyMatch(t -> t.getItemType().isDecimalV3());
    }

    // Multi parameters decimalV2 function will match decimalV3 function, and doesn't set decimalV3 precision&scale.
    // like that, user input may: array_slice(decimalV2, tinyint), sr always match array_slice(decimalV3, bigint),
    // because array_slice(decimalV2, tinyint) can't match array_slice(decimalV2, bigint) in IS_IDENTICAL mode, but
    // only match array_slice(decimalV3, bigint) in IS_NONSTRICT_SUPERTYPE_OF mode (decimalV3 function is higher
    // than decimalV2 function).
    public static boolean argumentTypeContainDecimalV2(String fnName, Type[] argumentTypes) {
        if (!FunctionSet.ARRAY_SLICE.equals(fnName)) {
            return false;
        }

        if (Arrays.stream(argumentTypes).anyMatch(Type::isDecimalV2)) {
            return true;
        }

        // check array child type
        return Arrays.stream(argumentTypes).filter(Type::isArrayType).map(t -> (ArrayType) t)
                .anyMatch(t -> t.getItemType().isDecimalV2());
    }

    public static Function getDecimalV2Function(String fnName, Type[] argumentTypes) {
        argumentTypes = normalizeDecimalArgTypes(argumentTypes, fnName);

        if (FunctionSet.ARRAY_SLICE.equals(fnName)) {
            Type[] clone = Arrays.copyOf(argumentTypes, argumentTypes.length);
            for (int i = 1; i < clone.length; i++) {
                clone[i] = IntegerType.BIGINT;
            }

            argumentTypes = clone;
        }

        return ExprUtils.getBuiltinFunction(fnName, argumentTypes, Function.CompareMode.IS_NONSTRICT_SUPERTYPE_OF);
    }

    public static Function getDecimalV3Function(ConnectContext session,
                                                FunctionCallExpr node,
                                                Type[] argumentTypes) {
        return getDecimalV3Function(session, node.getFunctionName(), node.getParams(),
                argumentTypes, node.getPos());
    }

    public static Function getDecimalV3Function(ConnectContext session,
                                                String fnName,
                                                FunctionParams params,
                                                Type[] argumentTypes,
                                                NodePosition pos) {
        if (FunctionSet.VARIANCE_FUNCTIONS.contains(fnName)) {
            // When decimal values are too small, the stddev and variance alogrithm of decimal-version do not
            // work incorrectly. because we use decimal128(38,9) multiplication in this algorithm,
            // decimal128(38,9) * decimal128(38,9) produces a result of decimal128(38,9). if two numbers are
            // too small, for an example, 0.000000001 * 0.000000001 produces 0.000000000, so the algorithm
            // can not work. Because of this reason, stddev and variance on very small decimal numbers always
            // yields a zero, so we use double instead of decimal128(38,9) to compute stddev and variance of
            // decimal types.
            Type[] doubleArgTypes = Stream.of(argumentTypes).map(t -> FloatType.DOUBLE).toArray(Type[]::new);
            return ExprUtils.getBuiltinFunction(fnName, doubleArgTypes, Function.CompareMode.IS_NONSTRICT_SUPERTYPE_OF);
        }

        // modify search argument types
        final Type[] originArgumentTypes = argumentTypes;
        argumentTypes = normalizeDecimalArgTypes(argumentTypes, fnName);
        Function fn = ExprUtils.getBuiltinFunction(fnName, argumentTypes, Function.CompareMode.IS_NONSTRICT_SUPERTYPE_OF);

        if (fn == null) {
            fn = AnalyzerUtils.getUdfFunction(session, new FunctionName(fnName), argumentTypes);
        }

        if (fn == null) {
            // Report the types the user wrote: when the arguments have no common type, the normalized ones are all
            // the INVALID_TYPE placeholder.
            String msg = String.format("No matching function with signature: %s(%s).", fnName,
                    (params != null && params.isStar()) ? "*" : Joiner.on(", ")
                            .join(Arrays.stream(originArgumentTypes).map(Type::toSql).collect(Collectors.toList())));
            throw new SemanticException(msg, pos);
        }

        Function newFn = fn;
        // The widening rewriting has something to do only when the aggregated argument is itself a decimal.
        // count(array<decimal(10,2)>) reaches this method only because argumentTypeContainDecimalV3 also
        // matches an ARRAY whose *item* type is decimal, and there is no decimal to widen. Leave the resolved
        // builtin alone, exactly as count(array<int>) does - it never enters this method at all.
        boolean sameTypeAgg = DECIMAL_AGG_FUNCTION_SAME_TYPE.contains(fnName);
        boolean widerTypeAgg = DECIMAL_AGG_FUNCTION_WIDER_TYPE.contains(fnName) && argumentTypes[0].isDecimalV3();
        if (sameTypeAgg || widerTypeAgg) {
            Type commonType = InvalidType.INVALID;
            if (FunctionSet.HISTOGRAM.equals(fnName) || FunctionSet.HISTOGRAM_HLL_NDV.equals(fnName)) {
                commonType = VarcharType.VARCHAR;
            } else if (sameTypeAgg) {
                commonType = argumentTypes[0];
            } else {
                ScalarType argScalarType = (ScalarType) argumentTypes[0];
                int precision;
                if (argScalarType.isDecimal256()) {
                    precision = PrimitiveType.getMaxPrecisionOfDecimal(PrimitiveType.DECIMAL256);
                } else {
                    precision = PrimitiveType.getMaxPrecisionOfDecimal(PrimitiveType.DECIMAL128);
                }

                int scale = argScalarType.getScalarScale();
                // TODO(by satanson): Maybe accumulating narrower decimal types to wider decimal types directly w/o
                //  casting the narrower type to the wider type is sound and efficient.
                PrimitiveType commonPrimitiveType = argScalarType.isDecimal256() ? PrimitiveType.DECIMAL256 :
                        PrimitiveType.DECIMAL128;
                commonType = TypeFactory.createDecimalV3Type(commonPrimitiveType, precision, scale);

            }

            // The entry condition is exactly the union of the cases above, so one of them always assigned a
            // type; for the same-type case its validity comes from the builtin having matched at all. An
            // INVALID one used to reach the plan and surface much later as "slot type shouldn't be invalid".
            Preconditions.checkState(commonType.isValid(),
                    "decimalv3 rewriting produced no common type for %s", fnName);

            Type argType = argumentTypes[0];
            // stddev/variance always use decimal128(38,9) to computing result.
            if (DECIMAL_AGG_VARIANCE_STDDEV_TYPE.contains(fnName) && argType.isDecimalV3()) {
                argType = TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL128, 38, 9);
            }
            newFn = DecimalV3FunctionAnalyzer
                    .rectifyAggregationFunction((AggregateFunction) fn, argType, commonType);
        } else if (FunctionSet.MAX_BY.equals(fnName) || FunctionSet.MIN_BY.equals(fnName)) {
            Type returnType = argumentTypes[0];
            Type[] argTypes = replaceArgDecimalType(fn.getArgs(), argumentTypes);
            newFn = fn.copy();
            newFn.setArgsType(argTypes);
            newFn.setRetType(returnType);
            ((AggregateFunction) newFn).setIntermediateType(VarbinaryType.VARBINARY);
        } else if (DECIMAL_UNARY_FUNCTION_SET.contains(fnName)) {
            Type commonType = argumentTypes[0];
            Type returnType = fn.getReturnType();
            // Decimal v3 function return type maybe need change
            if (returnType.isDecimalV3() && commonType.isValid()) {
                returnType = commonType;
            }

            Type[] argTypes = replaceArgDecimalType(fn.getArgs(), argumentTypes);
            newFn = fn.copy();
            newFn.setArgsType(argTypes);
            newFn.setRetType(returnType);
        } else if (DECIMAL_IDENTICAL_TYPE_FUNCTION_SET.contains(fnName) || FunctionSet.IF.equals(fnName)) {
            int commonTypeStartIdx = fnName.equalsIgnoreCase("if") ? 1 : 0;
            Type commonType = argumentTypes[commonTypeStartIdx];
            Type returnType = fn.getReturnType();
            // Decimal v3 function return type maybe need change
            if (returnType.isDecimalV3() && commonType.isValid()) {
                returnType = commonType;
            }

            Type[] argTypes = replaceArgDecimalType(fn.getArgs(), argumentTypes);
            newFn = fn.copy();
            newFn.setRetType(returnType);
            newFn.setArgsType(argTypes);
        } else if (FunctionSet.DECIMAL_ROUND_FUNCTIONS.contains(fnName)) {
            // Decimal version of truncate/round/round_up_to may change the scale, we need to calculate the scale of the return type
            // And we need to downgrade to double version if second param is neither int literal nor SlotRef expression
            // A DECIMAL256 argument keeps its own width, the others are computed in DECIMAL128.
            Function roundFn = fn;
            if (argumentTypes[0].isDecimal256() && !fn.getArgs()[0].isDecimal256()) {
                // A scale that needs a cast, a BIGINT column for example, is matched by the first overload that
                // accepts it, which is the DECIMAL128 one: take the DECIMAL256 overload of the same signature.
                Type[] decimal256Args = Arrays.copyOf(fn.getArgs(), fn.getArgs().length);
                decimal256Args[0] = DecimalType.DECIMAL256;
                roundFn = ExprUtils.getBuiltinFunction(fnName, decimal256Args, Function.CompareMode.IS_IDENTICAL);
                Preconditions.checkState(roundFn != null, "no DECIMAL256 overload of %s", fnName);
            }
            Type commonType = argumentTypes[0].isDecimalV3() ?
                    TypeFactory.createDecimalV3Type(
                            argumentTypes[0].isDecimal256() ? PrimitiveType.DECIMAL256 : PrimitiveType.DECIMAL128,
                            argumentTypes[0].getPrecision(), ((ScalarType) argumentTypes[0]).getScalarScale()) :
                    DecimalType.DEFAULT_DECIMAL128;
            List<Type> argTypes = Arrays.stream(roundFn.getArgs()).map(t -> t.isDecimalV3() ? commonType : t)
                    .collect(Collectors.toList());
            newFn = getFunctionOfRound(params, roundFn, argTypes);
        } else if (FunctionSet.ARRAY_DECIMAL_FUNCTIONS.contains(fnName)) {
            newFn = getArrayDecimalFunction(fn, argumentTypes);
        }

        if (newFn != null) {
            Preconditions.checkState(newFn.getNumArgs() == fn.getNumArgs());
        }
        return newFn;
    }

    private static Type[] replaceArgDecimalType(Type[] originTypes, Type[] normalizedTypes) {
        Preconditions.checkState(originTypes.length <= normalizedTypes.length);
        Type[] result = new Type[originTypes.length];
        for (int i = 0; i < originTypes.length; i++) {
            if (originTypes[i].isDecimalV3()) {
                result[i] = normalizedTypes[i];
            } else {
                result[i] = originTypes[i];
            }
        }
        return result;
    }

    private static Function getArrayDecimalFunction(Function fn, Type[] argumentTypes) {
        Function newFn = fn.copy();
        Preconditions.checkState(argumentTypes.length > 0);

        // Check if the first argument contains DECIMAL256 type and disable array functions for it
        if (argumentTypes[0] instanceof ArrayType) {
            Type itemType = ((ArrayType) argumentTypes[0]).getItemType();
            if (itemType.isDecimal256()) {
                throw new SemanticException(String.format(
                        "Array function '%s' is not supported for DECIMAL256 type", fn.functionName()));
            }
        }

        switch (fn.functionName()) {
            case FunctionSet.ARRAY_DISTINCT:
            case FunctionSet.ARRAY_SORT:
            case FunctionSet.ARRAY_SORT_LAMBDA:
            case FunctionSet.ARRAY_INTERSECT:
            case FunctionSet.ARRAY_CONCAT: {
                newFn.setArgsType(new Type[] {argumentTypes[0]});
                newFn.setRetType(argumentTypes[0]);
                return newFn;
            }
            case FunctionSet.REVERSE: {
                // reverse() supports both VARCHAR and array arguments.
                // Only apply array-decimal type fixup when the argument is actually an array;
                // for scalar decimal arguments the matched reverse(VARCHAR) is kept as-is so
                // that ImplicitCastRule inserts the required cast(decimal -> VARCHAR).
                if (argumentTypes[0].isArrayType()) {
                    newFn.setArgsType(new Type[] {argumentTypes[0]});
                    newFn.setRetType(argumentTypes[0]);
                }
                return newFn;
            }
            case FunctionSet.ARRAY_MAX:
            case FunctionSet.ARRAY_MIN: {
                Type decimalType = ((ArrayType) argumentTypes[0]).getItemType();
                newFn.setArgsType(argumentTypes);
                newFn.setRetType(decimalType);
                return newFn;
            }
            case FunctionSet.ARRAY_SUM:
            case FunctionSet.ARRAY_AVG: {
                ScalarType decimalType = (ScalarType) ((ArrayType) argumentTypes[0]).getItemType();
                int precision = PrimitiveType.getMaxPrecisionOfDecimal(PrimitiveType.DECIMAL128);
                int scale = decimalType.getScalarScale();
                ScalarType retType = TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL128, precision, scale);
                newFn.setArgsType(new Type[] {new ArrayType(decimalType)});
                if (FunctionSet.ARRAY_AVG.equals(fn.functionName())) {
                    // avg on decimal complies with Snowflake-style
                    ArithmeticExpr.TypeTriple triple =
                            getReturnTypeOfDecimal(ArithmeticExpr.Operator.DIVIDE, decimalType,
                                    DECIMAL128P38S0);
                    retType = triple.returnType;
                    Preconditions.checkState(PrimitiveType.DECIMAL128.equals(retType.getPrimitiveType()));
                    newFn.setArgsType(argumentTypes);
                } else if (FunctionSet.ARRAY_SUM.equals(fn.functionName()) && retType.getScalarScale() > 18) {
                    retType = TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL128, 38, 18);
                    newFn.setArgsType(new Type[] {new ArrayType(retType)});
                }
                newFn.setRetType(retType);
                return newFn;
            }
            case FunctionSet.ARRAY_DIFFERENCE: {
                ScalarType decimalType = (ScalarType) ((ArrayType) argumentTypes[0]).getItemType();
                ArithmeticExpr.TypeTriple triple =
                        getReturnTypeOfDecimal(ArithmeticExpr.Operator.SUBTRACT, decimalType,
                                decimalType);
                newFn.setArgsType(argumentTypes);
                newFn.setRetType(new ArrayType(triple.returnType));
                return newFn;
            }
            case FunctionSet.ARRAYS_OVERLAP:
            case FunctionSet.ARRAY_CONTAINS_ALL:
            case FunctionSet.ARRAY_CONTAINS_SEQ: {
                newFn.setArgsType(argumentTypes);
                return newFn;
            }
            case FunctionSet.ARRAY_SLICE: {
                newFn.setRetType(argumentTypes[0]);
                return newFn;
            }
            case FunctionSet.ARRAY_CONTAINS:
            case FunctionSet.ARRAY_POSITION: {
                newFn.setArgsType(argumentTypes);
                return newFn;
            }
            default:
                return fn;
        }
    }

    public static ArithmeticExpr.TypeTriple getReturnTypeOfDecimal(ArithmeticExpr.Operator op,
                                                                   ScalarType lhsType,
                                                                   ScalarType rhsType) throws SemanticException {
        Preconditions.checkState(lhsType.isDecimalV3() && rhsType.isDecimalV3(),
                "Types of lhs and rhs must be DecimalV3");
        final PrimitiveType lhsPtype = lhsType.getPrimitiveType();
        final PrimitiveType rhsPtype = rhsType.getPrimitiveType();
        final int lhsPrecision = lhsType.getPrecision();
        final int rhsPrecision = rhsType.getPrecision();
        final int lhsScale = lhsType.getScalarScale();
        final int rhsScale = rhsType.getScalarScale();

        // get the wider decimal type
        PrimitiveType widerType = PrimitiveType.getWiderDecimalV3Type(lhsPtype, rhsPtype);
        // compute arithmetic expr use decimal64 for both decimal32 and decimal64
        widerType = PrimitiveType.getWiderDecimalV3Type(widerType, PrimitiveType.DECIMAL64);
        int maxPrecision = PrimitiveType.getMaxPrecisionOfDecimal(widerType);

        ArithmeticExpr.TypeTriple result = new ArithmeticExpr.TypeTriple();
        result.lhsTargetType = TypeFactory.createDecimalV3Type(widerType, maxPrecision, lhsScale);
        result.rhsTargetType = TypeFactory.createDecimalV3Type(widerType, maxPrecision, rhsScale);
        int returnScale = 0;
        int returnPrecision = 0;
        switch (op) {
            case ADD:
            case SUBTRACT:
                getAddSubReturnTypeOfDecimal(result, lhsType, rhsType);
                return result;
            case MOD:
                returnScale = Math.max(lhsScale, rhsScale);
                break;
            case MULTIPLY:
                returnScale = lhsScale + rhsScale;
                returnPrecision = lhsPrecision + rhsPrecision;
                PrimitiveType defaultMaxDecimalType = PrimitiveType.DECIMAL128;
                // TODO(stephen): support auto scale up decimal precision
                if (result.lhsTargetType.isDecimal256() || result.rhsTargetType.isDecimal256()) {
                    defaultMaxDecimalType = PrimitiveType.DECIMAL256;
                }
                final int maxDecimalPrecision = PrimitiveType.getMaxPrecisionOfDecimal(defaultMaxDecimalType);
                if (returnPrecision <= maxDecimalPrecision) {
                    // returnPrecision <= 38, result never overflows, use the narrowest decimal type that can holds the result.
                    // for examples:
                    // decimal32(4,3) * decimal32(4,3) => decimal32(8,6);
                    // decimal64(15,3) * decimal32(9,4) => decimal128(24,7).
                    PrimitiveType commonPtype =
                            TypeFactory.createDecimalV3NarrowestType(returnPrecision, returnScale).getPrimitiveType();
                    // TODO(stephen): support auto scale up decimal precision
                    if (defaultMaxDecimalType == PrimitiveType.DECIMAL128 && commonPtype == PrimitiveType.DECIMAL256) {
                        commonPtype = PrimitiveType.DECIMAL128;
                    }

                    // a common type shall never be narrower than type of lhs and rhs
                    commonPtype = PrimitiveType.getWiderDecimalV3Type(commonPtype, lhsPtype);
                    commonPtype = PrimitiveType.getWiderDecimalV3Type(commonPtype, rhsPtype);
                    result.returnType = TypeFactory.createDecimalV3Type(commonPtype, returnPrecision, returnScale);
                    result.lhsTargetType = TypeFactory.createDecimalV3Type(commonPtype, lhsPrecision, lhsScale);
                    result.rhsTargetType = TypeFactory.createDecimalV3Type(commonPtype, rhsPrecision, rhsScale);
                    return result;
                } else if (returnScale <= maxDecimalPrecision) {
                    ConnectContext connectContext = ConnectContext.get();
                    if (connectContext != null && connectContext.getSessionVariable().isDecimalOverflowToDouble()) {
                        // Convert to double when precision overflow and session variable is enabled
                        result.returnType = FloatType.DOUBLE;
                        result.lhsTargetType = FloatType.DOUBLE;
                        result.rhsTargetType = FloatType.DOUBLE;
                        return result;
                    }
                    // returnPrecision > maxDecimalPrecision(38 or 76) and returnScale <= maxDecimalPrecision,
                    // the multiplication is computable but the result maybe overflow,
                    // so use decimal128 or decimal256 arithmetic and adopt maximum decimal precision(38) or precision(76)
                    // as precision of the result.
                    // for examples:
                    // decimal128(23,5) * decimal64(18,4) => decimal128(38, 9).
                    // TODO(stephen): support auto scale up decimal precision
                    result.returnType =
                            TypeFactory.createDecimalV3Type(defaultMaxDecimalType, maxDecimalPrecision, returnScale);
                    result.lhsTargetType =
                            TypeFactory.createDecimalV3Type(defaultMaxDecimalType, lhsPrecision, lhsScale);
                    result.rhsTargetType =
                            TypeFactory.createDecimalV3Type(defaultMaxDecimalType, rhsPrecision, rhsScale);
                    return result;
                } else {
                    // returnScale > 38, so it is cannot be represented as decimal.
                    throw new SemanticException(
                            String.format(
                                    "Return scale(%d) exceeds maximum value(%d), please cast decimal type to low-precision one",
                                    returnScale, maxDecimalPrecision));
                }

            case INT_DIVIDE:
            case DIVIDE:
                if (lhsScale <= 6) {
                    returnScale = lhsScale + 6;
                } else if (lhsScale <= 12) {
                    returnScale = 12;
                } else {
                    returnScale = lhsScale;
                }
                widerType = PrimitiveType.DECIMAL128;
                // TODO(stephen): support auto scale up decimal precision
                if (result.lhsTargetType.isDecimal256() || result.rhsTargetType.isDecimal256()) {
                    widerType = PrimitiveType.DECIMAL256;
                }

                maxPrecision = PrimitiveType.getMaxPrecisionOfDecimal(widerType);
                result.lhsTargetType = TypeFactory.createDecimalV3Type(widerType, maxPrecision, lhsScale);
                result.rhsTargetType = TypeFactory.createDecimalV3Type(widerType, maxPrecision, rhsScale);
                int adjustedScale = returnScale + rhsScale;
                if (adjustedScale > maxPrecision) {
                    throw new SemanticException(
                            String.format(
                                    "Dividend fails to adjust scale to %d that exceeds maximum value(%d)",
                                    adjustedScale,
                                    maxPrecision));
                }
                break;
            case BITAND:
            case BITOR:
            case BITXOR:
            case BIT_SHIFT_LEFT:
            case BIT_SHIFT_RIGHT:
            case BIT_SHIFT_RIGHT_LOGICAL:
                result.lhsTargetType = IntegerType.BIGINT;
                result.rhsTargetType = IntegerType.BIGINT;
                result.returnType = IntegerType.BIGINT;
                return result;
            default:
                Preconditions.checkState(false, "DecimalV3 only support operators: +-*/%&|^");
        }
        result.returnType = op == ArithmeticExpr.Operator.INT_DIVIDE ? IntegerType.BIGINT :
                TypeFactory.createDecimalV3Type(widerType, maxPrecision, returnScale);
        return result;
    }

    // cast int128 into decimal128(38, 0).
    // cast int64(including narrower integer types) into decimal64(18, 0).
    // cast float32 into decimal64(18,6).
    // cast float64 into decimal128(38,9).
    // other types, throw an error to indicates an explicit cast is required
    private static Type nonDecimalToDecimal(Type type) {
        Preconditions.checkState(!type.isDecimalV3(), "Type of rhs may not be DecimalV3");
        if (type.isLargeIntType()) {
            return DecimalType.DECIMAL128_INT;
        } else if (type.isBigint()) {
            return DecimalType.DECIMAL64_INT;
        } else if (type.isIntegerType() || type.isBoolean()) {
            return DecimalType.DECIMAL32_INT;
        } else if (type.isDecimalV2()) {
            return DecimalType.DEFAULT_DECIMAL128;
        } else if (type.isNull() || type.isFloatingPointType() || type.isStringType()) {
            return DecimalType.DECIMAL_ZERO;
        } else {
            Preconditions.checkState(false,
                    "Implicit casting for decimal arithmetic operations only support integer/float/boolean/null");
            return InvalidType.INVALID;
        }
    }

    // For decimal addition, to avoid overflow, we adopt this scaling strategy:
    // as much as possible to ensure correctness
    // result precision is maximum integer part width + maximum fractional part width + 1
    // This can be fully guaranteed correctness in case of sufficient precision
    public static void getAddSubReturnTypeOfDecimal(ArithmeticExpr.TypeTriple triple, ScalarType lhsType, ScalarType rhsType) {
        final int lhsPrecision = lhsType.getPrecision();
        final int rhsPrecision = rhsType.getPrecision();
        final int lhsScale = lhsType.getScalarScale();
        final int rhsScale = rhsType.getScalarScale();

        int maxRetPrecision = 38;
        // TODO(stephen): support auto scale up decimal precision
        if (triple.lhsTargetType.isDecimal256() || triple.rhsTargetType.isDecimal256()) {
            maxRetPrecision = 76;
        }
        // decimal(p1, s1) + decimal(p2, s2)
        // result type = decimal(max(p1 - s1, p2 - s2) + max(s1, s2) + 1, max(s1, s2))
        int maxIntLength = Math.max(lhsPrecision - lhsScale, rhsPrecision - rhsScale);
        int retPrecision = maxIntLength + Math.max(lhsScale, rhsScale) + 1;
        int retScale = Math.max(lhsScale, rhsScale);
        // precision
        retPrecision = Math.min(retPrecision, maxRetPrecision);
        PrimitiveType decimalType = PrimitiveType.getDecimalPrimitiveType(retPrecision);
        decimalType = PrimitiveType.getWiderDecimalV3Type(decimalType, lhsType.getPrimitiveType());
        decimalType = PrimitiveType.getWiderDecimalV3Type(decimalType, rhsType.getPrimitiveType());

        triple.lhsTargetType = TypeFactory.createDecimalV3Type(decimalType, retPrecision, lhsScale);
        triple.rhsTargetType = TypeFactory.createDecimalV3Type(decimalType, retPrecision, rhsScale);
        triple.returnType = TypeFactory.createDecimalV3Type(decimalType, retPrecision, retScale);
    }

    private static ArithmeticExpr.TypeTriple rewriteDecimalDecimalOperation(ArithmeticExpr expr) {
        final Type lhsOriginType = expr.getChild(0).getType();
        final Type rhsOriginType = expr.getChild(1).getType();

        Type lhsTargetType = lhsOriginType;
        Type rhsTargetType = rhsOriginType;

        if (!lhsTargetType.isDecimalV3()) {
            lhsTargetType = nonDecimalToDecimal(lhsTargetType);
        }
        if (!rhsTargetType.isDecimalV3()) {
            rhsTargetType = nonDecimalToDecimal(rhsTargetType);
        }
        return getReturnTypeOfDecimal(expr.getOp(), (ScalarType) lhsTargetType, (ScalarType) rhsTargetType);
    }

    private static ArithmeticExpr.TypeTriple rewriteDecimalFloatingPointOperation() {
        ArithmeticExpr.TypeTriple typeTriple = new ArithmeticExpr.TypeTriple();
        typeTriple.lhsTargetType = FloatType.DOUBLE;
        typeTriple.rhsTargetType = FloatType.DOUBLE;
        typeTriple.returnType = FloatType.DOUBLE;
        return typeTriple;
    }

    private static boolean hasFloatingPointOrStringType(Expr expr) {
        Type lhsType = expr.getChild(0).getType();
        Type rhsType = expr.getChild(1).getType();
        return lhsType.isFloatingPointType() || lhsType.isStringType() || rhsType.isFloatingPointType() ||
                rhsType.isStringType();
    }

    private static boolean resultTypeIsBigInt(ArithmeticExpr expr) {
        return switch (expr.getOp()) {
            case BITAND, BITOR, BITXOR, BITNOT, INT_DIVIDE, BIT_SHIFT_LEFT, BIT_SHIFT_RIGHT, BIT_SHIFT_RIGHT_LOGICAL -> true;
            default -> false;
        };
    }

    public static ArithmeticExpr.TypeTriple rewriteDecimalOperation(ArithmeticExpr expr) {
        if (hasFloatingPointOrStringType(expr) && !resultTypeIsBigInt(expr)) {
            return rewriteDecimalFloatingPointOperation();
        } else {
            return rewriteDecimalDecimalOperation(expr);
        }
    }
}
