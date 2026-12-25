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

import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.starrocks.catalog.AggregateFunction;
import com.starrocks.catalog.Function;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.ScalarFunction;
import com.starrocks.catalog.TableFunction;
import com.starrocks.sql.common.TypeManager;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.type.AnyArrayType;
import com.starrocks.type.AnyElementType;
import com.starrocks.type.AnyGeographyType;
import com.starrocks.type.AnyGeometryType;
import com.starrocks.type.AnyMapType;
import com.starrocks.type.AnyStructType;
import com.starrocks.type.ArrayType;
import com.starrocks.type.BooleanType;
import com.starrocks.type.FloatType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.MapType;
import com.starrocks.type.ScalarType;
import com.starrocks.type.StructField;
import com.starrocks.type.StructType;
import com.starrocks.type.Type;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static com.starrocks.sql.analyzer.AnalyzerUtils.replaceNullType2Boolean;

public class PolymorphicFunctionAnalyzer {
    private static final Logger LOGGER = LogManager.getLogger(PolymorphicFunctionAnalyzer.class);

    private static Function newScalarFunction(ScalarFunction fn, List<Type> newArgTypes, Type newRetType) {
        return fn.withNewTypes(newArgTypes, newRetType);
    }

    private static Function newAggregateFunction(AggregateFunction fn, List<Type> newArgTypes, Type newRetType) {
        return fn.withNewTypes(newArgTypes, newRetType);
    }

    // only works for null into array[null]/map{null:null}/struct(null)
    private static Type[] resolveArgTypes(Function fn, Type[] inputArgTypes) {
        // Use inputArgTypes length, because function may be a variable arguments
        Type[] resolvedTypes = Arrays.copyOf(inputArgTypes, inputArgTypes.length);
        Type[] argsTypes = fn.getArgs();

        int size = Math.max(argsTypes.length, inputArgTypes.length);
        for (int i = 0; i < size; ++i) {
            Type declType = i >= argsTypes.length ? argsTypes[argsTypes.length - 1] : argsTypes[i];
            Type inputType = inputArgTypes[i];

            // A wildcard decimal declaration (map_agg's key) has no precision or scale; take them from the input,
            // or the deduced return type hands the BE a decimal of precision -1.
            if (declType.isDecimalV3() && ((ScalarType) declType).isWildcardDecimal() && inputType.isDecimalV3()) {
                resolvedTypes[i] = inputType;
                continue;
            }

            // If declaration type is not a pseudo type, use it.
            if (!declType.isPseudoType()) {
                resolvedTypes[i] = declType;
                continue;
            }

            // for complex type, change NULL into Array[NULL]/Map[NULL:NULL]/Struct(NULL)
            if (declType instanceof AnyArrayType) {
                resolvedTypes[i] = inputType.isNull() ? new ArrayType(inputType) : inputType;
            } else if (declType instanceof AnyMapType) {
                resolvedTypes[i] = inputType.isNull() ? new MapType(inputType, inputType) : inputType;
            } else if (declType instanceof AnyStructType) {
                resolvedTypes[i] = inputType.isNull() ? new StructType(Lists.newArrayList(inputType)) : inputType;
            } else {
                resolvedTypes[i] = inputType;
            }

        }
        return resolvedTypes;
    }

    private static Function resolveByReplacingInputs(Function fn, Type[] inputArgTypes) {
        Type[] resolvedArgTypes = resolveArgTypes(fn, inputArgTypes);
        resolvedArgTypes = AnalyzerUtils.replaceNullTypes2Booleans(resolvedArgTypes);
        if (fn instanceof ScalarFunction) {
            return newScalarFunction((ScalarFunction) fn, Arrays.asList(resolvedArgTypes), fn.getReturnType());
        }
        if (fn instanceof AggregateFunction) {
            return newAggregateFunction((AggregateFunction) fn, Arrays.asList(resolvedArgTypes), fn.getReturnType());
        }
        return null;
    }

    private static class MapKeysDeduce implements java.util.function.Function<Type[], Type> {
        @Override
        public Type apply(Type[] types) {
            MapType mapType = (MapType) types[0];
            return new ArrayType(mapType.getKeyType());
        }
    }

    private static class MapValuesDeduce implements java.util.function.Function<Type[], Type> {
        @Override
        public Type apply(Type[] types) {
            MapType mapType = (MapType) types[0];
            return new ArrayType(mapType.getValueType());
        }
    }

    private static class MapEntriesDeduce implements java.util.function.Function<Type[], Type> {
        @Override
        public Type apply(Type[] types) {
            MapType mapType = (MapType) types[0];
            // Return ARRAY<STRUCT<key_type, value_type>>
            // Create named struct fields with "key" and "value" as field names
            List<StructField> structFields = Arrays.asList(
                    new StructField("key", mapType.getKeyType()),
                    new StructField("value", mapType.getValueType())
            );
            StructType structType = new StructType(structFields, true);
            return new ArrayType(structType);
        }
    }

    private static class MapFilterDeduce implements java.util.function.Function<Type[], Type> {
        @Override
        public Type apply(Type[] types) {
            MapType mapType = (MapType) types[0];
            return new MapType(mapType.getKeyType(), mapType.getValueType());
        }
    }

    private static class MapFromArraysDeduce implements java.util.function.Function<Type[], Type> {
        @Override
        public Type apply(Type[] types) {
            ArrayType keyArrayType = (ArrayType) types[0];
            ArrayType valueArrayType = (ArrayType) types[1];
            return new MapType(keyArrayType.getItemType(), valueArrayType.getItemType());
        }
    }

    // map_from_entries(array<struct<k, v>>) -> map<k, v>. A NULL or an empty array, whose item type is NULL, gives
    // map<NULL, NULL>.
    private static class MapFromEntriesDeduce implements java.util.function.Function<Type[], Type> {
        @Override
        public Type apply(Type[] types) {
            Type itemType = types[0] instanceof ArrayType ? ((ArrayType) types[0]).getItemType() : types[0];
            if (itemType.isNull()) {
                return new MapType(itemType, itemType);
            }
            if (!(itemType instanceof StructType) || ((StructType) itemType).getFields().size() != 2) {
                throw new SemanticException("The argument must be an array of structs with two fields, " +
                        "the key and the value, but it is " + types[0] + ".");
            }
            List<StructField> fields = ((StructType) itemType).getFields();
            return new MapType(fields.get(0).getType(), fields.get(1).getType());
        }
    }

    // map_apply/array_map(lambda of function, map/array) -> return type of lambda
    private static class LambdaDeduce implements java.util.function.Function<Type[], Type> {
        @Override
        public Type apply(Type[] types) {
            // fake return type, the real return type is from the right part lambda expression of lambda functions.
            return types[1];
        }
    }

    private static class DistinctMapKeysDeduce implements java.util.function.Function<Type[], Type> {
        @Override
        public Type apply(Type[] types) {
            return types[0];
        }
    }

    private static class IfDeduce implements java.util.function.Function<Type[], Type> {
        @Override
        public Type apply(Type[] types) {
            Type commonType = TypeManager.getCommonSuperType(types[1], types[2]);
            types[1] = commonType;
            types[2] = commonType;
            return commonType;
        }
    }

    private static class RowDeduce implements java.util.function.Function<Type[], Type> {
        @Override
        public Type apply(Type[] types) {
            return new StructType(Arrays.asList(types));
        }
    }

    private static class CommonDeduce implements java.util.function.Function<Type[], Type> {
        @Override
        public Type apply(Type[] types) {
            Type commonType = TypeManager.getCommonSuperType(Arrays.asList(types));
            Arrays.fill(types, commonType);
            return commonType;
        }
    }

    private static class ArrayAggStateDeduce implements java.util.function.Function<Type[], Type> {
        @Override
        public Type apply(Type[] types) {
            return FunctionAnalyzer.getArrayAggGroupConcatIntermediateType(FunctionSet.ARRAY_AGG,
                    types, ImmutableList.of()).second;
        }
    }

    private static class ArrayAggMergeDeduce implements java.util.function.Function<Type[], Type> {
        @Override
        public Type apply(Type[] types) {
            Type type0 = types[0];
            Preconditions.checkArgument(type0 instanceof StructType);
            StructType structType = (StructType) type0;
            StructField field0 = structType.getField(0);
            return field0.getType();
        }
    }

    private static class MapAggDeduce implements java.util.function.Function<Type[], Type> {
        @Override
        public Type apply(Type[] types) {
            return new MapType(types[0], types[1]);
        }
    }

    private static class SumMapDeduce implements java.util.function.Function<Type[], Type> {
        @Override
        public Type apply(Type[] types) {
            MapType mapType = (MapType) types[0];
            Type k = mapType.getKeyType();
            Type v = mapType.getValueType();
            boolean allScalarKv = k.isScalarType() && v.isScalarType();
            if (!allScalarKv) {
                throw new SemanticException("sum_map only support scalar KV");
            }
            if (v.isDecimalOfAnyVersion() || v.isStringType() || v.isDateType() || v.isGeoType()) {
                throw new SemanticException("sum_map unsupported value type:" + v);
            }
            if (v.isIntegerType() || v.isBoolean()) {
                v = IntegerType.BIGINT;
            } else if (v.isFloatingPointType()) {
                v = FloatType.DOUBLE;
            }
            return new MapType(k, v);
        }
    }

    private static class ArraysZipDeduce implements java.util.function.Function<Type[], Type> {
        @Override
        public Type apply(Type[] types) {
            // Get element types from all input arrays
            List<StructField> structFields = new ArrayList<>();
            for (int i = 0; i < types.length; i++) {
                if (types[i] instanceof ArrayType) {
                    ArrayType arrayType = (ArrayType) types[i];
                    // Field name is col1, col2, col3...
                    String fieldName = "col" + (i + 1);
                    structFields.add(new StructField(fieldName, arrayType.getItemType()));
                }
            }
            // Return ARRAY<STRUCT<col1:type1, col2:type2, ...>>
            StructType structType = new StructType(structFields, true);
            return new ArrayType(structType);
        }
    }

    private static final ImmutableMap<String, java.util.function.Function<Type[], Type>> DEDUCE_RETURN_TYPE_FUNCTIONS
            = ImmutableMap.<String, java.util.function.Function<Type[], Type>>builder()
            .put(FunctionSet.MAP_KEYS, new MapKeysDeduce())
            .put(FunctionSet.MAP_VALUES, new MapValuesDeduce())
            .put(FunctionSet.MAP_ENTRIES, new MapEntriesDeduce())
            .put(FunctionSet.MAP_FROM_ARRAYS, new MapFromArraysDeduce())
            .put(FunctionSet.MAP_FROM_ENTRIES, new MapFromEntriesDeduce())
            .put(FunctionSet.ROW, new RowDeduce())
            .put(FunctionSet.MAP_APPLY, new LambdaDeduce())
            .put(FunctionSet.ARRAY_MAP, new LambdaDeduce())
            .put(FunctionSet.MAP_FILTER, new MapFilterDeduce())
            .put(FunctionSet.DISTINCT_MAP_KEYS, new DistinctMapKeysDeduce())
            .put(FunctionSet.MAP_CONCAT, new CommonDeduce())
            .put(FunctionSet.IF, new IfDeduce())
            .put(FunctionSet.IFNULL, new CommonDeduce())
            .put(FunctionSet.NULLIF, new CommonDeduce())
            .put(FunctionSet.COALESCE, new CommonDeduce())
            // it's mock, need handle it in expressionAnalyzer
            .put(FunctionSet.NAMED_STRUCT, new RowDeduce())
            // min/max by functions
            .put(FunctionSet.MAX_BY, types -> types[0])
            .put(FunctionSet.MIN_BY, types -> types[0])
            .put(FunctionSet.getAggStateName(FunctionSet.MAX_BY), types -> types[0])
            .put(FunctionSet.getAggStateUnionName(FunctionSet.MAX_BY), types -> types[0])
            .put(FunctionSet.getAggStateMergeName(FunctionSet.MAX_BY), types -> types[0])
            .put(FunctionSet.getAggStateIfName(FunctionSet.MAX_BY), types -> types[0])
            .put(FunctionSet.getStateUnionName(FunctionSet.MAX_BY), types -> types[0])
            .put(FunctionSet.getStateMergeName(FunctionSet.MAX_BY), types -> types[0])
            .put(FunctionSet.getAggStateCombineName(FunctionSet.MAX_BY), types -> types[0])
            .put(FunctionSet.getAggStateName(FunctionSet.MIN_BY), types -> types[0])
            .put(FunctionSet.getAggStateUnionName(FunctionSet.MIN_BY), types -> types[0])
            .put(FunctionSet.getAggStateMergeName(FunctionSet.MIN_BY), types -> types[0])
            .put(FunctionSet.getAggStateIfName(FunctionSet.MIN_BY), types -> types[0])
            .put(FunctionSet.getStateUnionName(FunctionSet.MIN_BY), types -> types[0])
            .put(FunctionSet.getStateMergeName(FunctionSet.MIN_BY), types -> types[0])
            .put(FunctionSet.getAggStateCombineName(FunctionSet.MIN_BY), types -> types[0])
            .put(FunctionSet.ANY_VALUE, types -> types[0])
            // any_value functions
            .put(FunctionSet.getAggStateName(FunctionSet.ANY_VALUE), types -> types[0])
            .put(FunctionSet.getAggStateUnionName(FunctionSet.ANY_VALUE), types -> types[0])
            .put(FunctionSet.getAggStateMergeName(FunctionSet.ANY_VALUE), types -> types[0])
            .put(FunctionSet.getAggStateIfName(FunctionSet.ANY_VALUE), types -> types[0])
            .put(FunctionSet.getStateUnionName(FunctionSet.ANY_VALUE), types -> types[0])
            .put(FunctionSet.getStateMergeName(FunctionSet.ANY_VALUE), types -> types[0])
            .put(FunctionSet.getAggStateCombineName(FunctionSet.ANY_VALUE), types -> types[0])
            // array functions
            .put(FunctionSet.getAggStateName(FunctionSet.ARRAY_AGG), new ArrayAggStateDeduce())
            .put(FunctionSet.getAggStateUnionName(FunctionSet.ARRAY_AGG), types -> types[0])
            .put(FunctionSet.getAggStateMergeName(FunctionSet.ARRAY_AGG), new ArrayAggMergeDeduce())
            .put(FunctionSet.getAggStateIfName(FunctionSet.ARRAY_AGG), types -> types[0])
            .put(FunctionSet.getStateMergeName(FunctionSet.ARRAY_AGG), new ArrayAggMergeDeduce())
            .put(FunctionSet.getStateUnionName(FunctionSet.ARRAY_AGG), types -> types[0])
            .put(FunctionSet.getAggStateCombineName(FunctionSet.ARRAY_AGG), types -> types[0])
            .put(FunctionSet.MAP_AGG, new MapAggDeduce())
            .put(FunctionSet.SUM_MAP, new SumMapDeduce())
            // array functions
            .put(FunctionSet.ARRAYS_ZIP, new ArraysZipDeduce())
            .build();

    private static Function resolveByDeducingReturnType(Function fn, Type[] inputArgTypes) {
        java.util.function.Function<Type[], Type> deduce = DEDUCE_RETURN_TYPE_FUNCTIONS.get(fn.functionName());
        if (deduce == null) {
            return null;
        }

        Type[] resolvedArgTypes = resolveArgTypes(fn, inputArgTypes);
        Type newRetType;
        try {
            newRetType = deduce.apply(resolvedArgTypes);
        } catch (SemanticException e) {
            String errMsg = e.getMessage();
            if (!Strings.isNullOrEmpty(fn.functionName())) {
                errMsg = errMsg.substring(0, errMsg.length() - 1) + " in the function [" + fn.functionName() + "]";
            }
            throw  new SemanticException(errMsg);
        }

        checkMapKeyType(newRetType);

        // change null type into boolean type
        resolvedArgTypes = AnalyzerUtils.replaceNullTypes2Booleans(resolvedArgTypes);
        newRetType = replaceNullType2Boolean(newRetType);

        if (fn instanceof ScalarFunction) {
            return newScalarFunction((ScalarFunction) fn, Arrays.asList(resolvedArgTypes), newRetType);
        }
        if (fn instanceof AggregateFunction) {
            return newAggregateFunction((AggregateFunction) fn, Arrays.asList(resolvedArgTypes), newRetType);
        }
        return null;
    }

    static void checkMapKeyType(Type type) {
        checkMapKeyType(type, NodePosition.ZERO);
    }

    static void checkMapKeyType(Type type, NodePosition pos) {
        if (type.isMapType()) {
            MapType map = (MapType) type;
            if (containsUnsupportedMapKeyType(map.getKeyType())) {
                throw new SemanticException("Map key doesn't support type: " + map.getKeyType(), pos);
            }
            checkMapKeyType(map.getValueType(), pos);
        } else if (type.isArrayType()) {
            checkMapKeyType(((ArrayType) type).getItemType(), pos);
        } else if (type.isStructType()) {
            for (StructField field : ((StructType) type).getFields()) {
                checkMapKeyType(field.getType(), pos);
            }
        }
    }

    // MAP keys are hashed and compared for lookups and duplicate-key removal, so every part of a key needs a real
    // equality. GEO has none. BITMAP, HLL and PERCENTILE columns have no comparison on the BE either: every pair
    // of values compares equal, so such a key would make lookups and deduplication silently return wrong results.
    private static boolean containsUnsupportedMapKeyType(Type type) {
        if (type.isGeoType() || type.isOnlyMetricType()) {
            return true;
        }
        if (type.isArrayType()) {
            return containsUnsupportedMapKeyType(((ArrayType) type).getItemType());
        }
        if (type.isMapType()) {
            MapType map = (MapType) type;
            return containsUnsupportedMapKeyType(map.getKeyType()) || containsUnsupportedMapKeyType(map.getValueType());
        }
        if (type.isStructType()) {
            return ((StructType) type).getFields().stream().anyMatch(f -> containsUnsupportedMapKeyType(f.getType()));
        }
        return false;
    }

    private static Function resolvePolymorphicArrayFunction(Function fn, Type[] inputArgTypes) {
        // for some special array function, they have ANY_ARRAY/ANY_ELEMENT in arguments, should align type
        String fnName = fn.getFunctionName().getFunction();
        if (FunctionSet.ARRAY_CONTAINS.equalsIgnoreCase(fnName) ||
                FunctionSet.ARRAY_POSITION.equalsIgnoreCase(fnName))  {
            // An untyped NULL is a valid ANY_ARRAY argument -- ExpressionAnalyzer admits it explicitly
            // for these functions -- and reaches this point as NullType, so it cannot be cast directly.
            // Normalize it the same way resolveArgTypes does for pseudo-type positions; that path only
            // covers functions with a single pseudo-type argument, so it never sees these two.
            Type arrayArgType = inputArgTypes[0].isNull() ? new ArrayType(inputArgTypes[0]) : inputArgTypes[0];
            Type elementType = ((ArrayType) arrayArgType).getItemType();
            Type commonType = TypeManager.getCommonSuperType(elementType, inputArgTypes[1]);
            if (commonType == null) {
                return null;
            }
            return newScalarFunction((ScalarFunction) fn,
                    Arrays.asList(new ArrayType(commonType), commonType), fn.getReturnType());
        }
        return null;
    }

    /**
     * Inspired by <a href="https://github.com/postgres/postgres/blob/master/src/backend/parser/parse_coerce.c#L1934">...</a>
     * <p>
     * Make sure a polymorphic function is legally callable, and deduce actual argument and result types.
     * <p>
     * If any polymorphic pseudotype is used in a function's arguments or return type, we make sure the
     * actual data types are consistent with each other.
     * 1) If return type is ANYELEMENT, and any argument is ANYELEMENT, use the
     * argument's actual type as the function's return type.
     * 2) If return type is ANYARRAY, and any argument is ANYARRAY, use the
     * argument's actual type as the function's return type.
     * 3) Otherwise, if return type is ANYELEMENT or ANYARRAY, and there is
     * at least one ANYELEMENT, ANYARRAY input, deduce the return type from those inputs, or return null
     * if we can't.
     * </p>
     * <p>
     * Like PostgreSQL, two pseudo-types of special interest are ANY_ARRAY and ANY_ELEMENT, which are collectively
     * called polymorphic types. Any function declared using these types is said to be a polymorphic function.
     * A polymorphic function can operate on many different data types, with the specific data type(s) being
     * determined by the data types actually passed to it in a particular call.
     * <p>
     * Polymorphic arguments and results are tied to each other and are resolved to a specific data type when a
     * query calling a polymorphic function is parsed. Each position (either argument or return value) declared
     * as ANY_ELEMENT is allowed to have any specific actual data type, but in any given call they must all be
     * the same actual type. Each position declared as ANY_ARRAY can have any array data type, but similarly they
     * must all be the same type. Furthermore, if there are positions declared ANY_ARRAY and others declared
     * ANY_ELEMENT, the actual array type in the ANY_ARRAY positions must be an array whose elements are the same
     * type appearing in the ANY_ELEMENT positions.
     * <p>
     * Thus, when more than one argument position is declared with a polymorphic type, the net effect is that only
     * certain combinations of actual argument types are allowed. For example, a function declared as
     * equal(ANY_ELEMENT, ANY_ELEMENT) will take any two input values, so long as they are of the same data type.
     * <p>
     * When the return value of a function is declared as a polymorphic type, there must be at least one argument
     * position that is also polymorphic, and the actual data type supplied as the argument determines the actual
     * result type for that call. For example, if there were not already an array subscripting mechanism, one
     * could define a function that implements subscripting as subscript(ANY_ARRAY, INT) returns ANY_ELEMENT. This
     * declaration constrains the actual first argument to be an array type, and allows the parser to infer the
     * correct result type from the actual first argument's type.
     * </p>
     */
    public static Function generatePolymorphicFunction(Function fn, Type[] paramTypes) {
        if (!fn.isPolymorphic()) {
            return fn;
        }
        Type retType = fn.getReturnType();
        Type[] declTypes = fn.getArgs();
        Function resolvedFunction;

        long numPseudoArgs = Arrays.stream(declTypes).filter(Type::isPseudoType).count();
        // resolve single pseudo type parameter, example: int array_length(ANY_ARRAY)
        if (!retType.isPseudoType() && numPseudoArgs == 1) {
            resolvedFunction = resolveByReplacingInputs(fn, paramTypes);
            if (resolvedFunction != null) {
                return resolvedFunction;
            }
        }
        // deduce by special function
        resolvedFunction = resolveByDeducingReturnType(fn, paramTypes);
        if (resolvedFunction != null) {
            return resolvedFunction;
        }

        resolvedFunction = resolvePolymorphicArrayFunction(fn, paramTypes);
        if (resolvedFunction != null) {
            return resolvedFunction;
        }

        // common deduce
        ArrayType typeArray;
        Type typeElement;

        List<Type> allRealElementType = Lists.newArrayList();
        int size = fn.hasVarArgs() ? paramTypes.length : declTypes.length;
        for (int i = 0; i < size; i++) {
            Type declType = i >= declTypes.length ? fn.getVarArgsType() : declTypes[i];
            Type realType = paramTypes[i];
            if (declType instanceof AnyArrayType) {
                if (realType.isNull()) {
                    continue;
                }
                Preconditions.checkState(realType.isArrayType());
                allRealElementType.add(((ArrayType) realType).getItemType());
            } else if (declType instanceof AnyElementType) {
                if (realType.isNull()) {
                    continue;
                }
                allRealElementType.add(realType);
            } else if (declType instanceof AnyGeographyType) {
                if (realType.isNull()) {
                    continue;
                }
                allRealElementType.add(realType);
            } else if (declType instanceof AnyGeometryType) {
                if (realType.isNull()) {
                    continue;
                }
                allRealElementType.add(realType);
            }
        }

        if (!allRealElementType.isEmpty()) {
            Type commonType = allRealElementType.get(0);
            // For ARRAY_SORTBY and ARRAY_SORT_LAMBDA, use the Type of the first AnyArray as the return value,
            // Rather than the Common Type of all AnyArray Types
            if (!FunctionSet.ARRAY_SORTBY.equals(fn.functionName()) &&
                    !FunctionSet.ARRAY_SORT_LAMBDA.equals(fn.functionName())) {
                for (int i = 1; i < allRealElementType.size(); i++) {
                    Type nextType = allRealElementType.get(i);
                    if ((commonType instanceof AnyGeographyType || commonType instanceof AnyGeometryType) &&
                            commonType.matchesType(nextType)) {
                        commonType = nextType;
                        continue;
                    }
                    if ((nextType instanceof AnyGeographyType || nextType instanceof AnyGeometryType) &&
                            nextType.matchesType(commonType)) {
                        continue;
                    }
                    commonType = TypeManager.getCommonSuperType(commonType, nextType);
                    if (commonType == null) {
                        LOGGER.warn("could not determine polymorphic type because input has non-match types");
                        return null;
                    }
                }
            }
            commonType = replaceNullType2Boolean(commonType);
            typeArray = new ArrayType(commonType);
            typeElement = commonType;
        } else {
            typeElement = BooleanType.BOOLEAN;
            typeArray = new ArrayType(BooleanType.BOOLEAN);
        }

        if (retType instanceof AnyArrayType) {
            retType = typeArray;
        } else if (retType instanceof AnyElementType) {
            retType = typeElement;
        } else if (retType instanceof AnyGeographyType) {
            retType = typeElement;
        } else if (retType instanceof AnyGeometryType) {
            retType = typeElement;
        } else {
            Preconditions.checkState(fn instanceof TableFunction || !retType.isPseudoType());
        }

        Type[] realTypes = new Type[declTypes.length];
        for (int i = 0; i < declTypes.length; i++) {
            if (declTypes[i] instanceof AnyArrayType) {
                realTypes[i] = typeArray;
            } else if (declTypes[i] instanceof AnyElementType) {
                realTypes[i] = typeElement;
            } else if (declTypes[i] instanceof AnyGeographyType) {
                realTypes[i] = typeElement;
            } else if (declTypes[i] instanceof AnyGeometryType) {
                realTypes[i] = typeElement;
            } else {
                realTypes[i] = declTypes[i];
            }
        }

        if (fn instanceof ScalarFunction) {
            return newScalarFunction((ScalarFunction) fn, Arrays.asList(realTypes), retType);
        }
        if (fn instanceof AggregateFunction) {
            return newAggregateFunction((AggregateFunction) fn, Arrays.asList(realTypes), retType);
        }
        if (fn instanceof TableFunction) {
            // Because unnest is a variadic function, and the types of multiple parameters may be inconsistent,
            // the current SR variadic function parsing can only support variadic parameters of the same type.
            // The unnest is treated specially here, and the type of the child is directly used as the unnest function type.
            if (fn.functionName().equals("unnest")) {
                List<Type> realTableFnRetTypes = new ArrayList<>();
                for (Type paramType : paramTypes) {
                    if (!paramType.isArrayType()) {
                        return null;
                    }
                    Type t = ((ArrayType) paramType).getItemType();
                    realTableFnRetTypes.add(t);
                }
                return new TableFunction(fn.getFunctionName(), ((TableFunction) fn).getDefaultColumnNames(),
                        Arrays.asList(paramTypes), realTableFnRetTypes);
            }

            TableFunction tableFunction = (TableFunction) fn;
            List<Type> tableFnRetTypes = tableFunction.getTableFnReturnTypes();
            List<Type> realTableFnRetTypes = new ArrayList<>();
            for (Type t : tableFnRetTypes) {
                if (t instanceof AnyArrayType) {
                    realTableFnRetTypes.add(typeArray);
                } else if (t instanceof AnyElementType) {
                    realTableFnRetTypes.add(typeElement);
                } else {
                    assert !retType.isPseudoType();
                    realTableFnRetTypes.add(t);
                }
            }

            return new TableFunction(fn.getFunctionName(), ((TableFunction) fn).getDefaultColumnNames(),
                    Arrays.asList(realTypes), realTableFnRetTypes);
        }
        LOGGER.error("polymorphic function has unknown type: {}", fn);
        return null;
    }
}
