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

package com.starrocks.sql.optimizer.rule.tree.lowcardinality;

import com.google.common.base.Preconditions;
import com.google.common.collect.Maps;
import com.starrocks.catalog.AggregateFunction;
import com.starrocks.catalog.Function;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.base.ColumnRefSet;
import com.starrocks.sql.optimizer.operator.Operator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.CollectionElementOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.DictMappingOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.BaseScalarOperatorShuttle;
import com.starrocks.sql.optimizer.statistics.ColumnDict;
import com.starrocks.type.ArrayType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.Type;

import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.starrocks.sql.optimizer.rule.tree.lowcardinality.DecodeCollector.LOW_CARD_ARRAY_FUNCTIONS;
import static com.starrocks.sql.optimizer.rule.tree.lowcardinality.DecodeCollector.LOW_CARD_WINDOW_FUNCTIONS;

/*
 * DecodeContext is used to store the information needed for decoding
 * 1. Record the original string column information(Expressions, Define) used for low cardinality
 * 2. Record the global dictionary
 * 3. Generate new dictionary column:
 *  a. Generate corresponding dictionary ref based on the string ref
 *  b. Generate the define expression of global dictionary column
 *  c. Rewrite string expressions
 *  d. Rewrite string aggregate expressions
 *  e. Generate the global dictionary expression
 */
class DecodeContext {
    private final ColumnRefFactory factory;

    // Global DictCache
    // string ColumnRefId -> ColumnDict
    Map<Integer, ColumnDict> stringRefToDicts = Maps.newHashMap();

    // all support dict string columns
    Set<Integer> allStringColumns = new LinkedHashSet<>();

    // string column -> define expression
    // e.g.
    // Project Node:
    // | a : upper(c)
    // | b : b
    // a is string column, upper(b) is his define
    // b is string column, b is his define
    Map<Integer, ScalarOperator> stringRefToDefineExprMap = Maps.newHashMap();

    // string column -> all relation expression
    // e.g.
    // select upper(a) from t0 where lower(a) = 'tt'
    // a is string column
    // upper(a), lower(a) is relation expression
    Map<Integer, List<ScalarOperator>> stringExprsMap = Maps.newHashMap();

    // all string aggregate expressions
    Map<Integer, List<CallOperator>> stringAggregateExprs = Maps.newHashMap();

    Map<Integer, ColumnRefSet> aggIdToSupportColumns = Maps.newHashMap();

    // The string columns used by the operator
    // IdentityHashMap: use object == object, operator equals is not enough
    Map<Operator, DecodeInfo> operatorDecodeInfo = Maps.newIdentityHashMap();

    // global dict expressions
    Map<Integer, ScalarOperator> globalDictsExpr = Maps.newHashMap();

    Map<ColumnRefOperator, ColumnRefOperator> stringRefToDictRefMap = Maps.newHashMap();

    Map<ColumnRefOperator, ScalarOperator> dictRefToDefineExprMap = Maps.newHashMap();

    Map<ScalarOperator, ScalarOperator> stringExprToDictExprMap = Maps.newHashMap();

    DecodeContext(ColumnRefFactory factory) {
        this.factory = factory;
    }

    public void initRewriteExpressions() {
        rewriteStringRefToDictRef();
        rewriteGlobalDict();
        rewriteStringExpressions();
        rewriteStringAggregations();
    }

    private ColumnRefOperator getUseStringRef(ScalarOperator operator) {
        if (operator.isColumnRef()) {
            return (ColumnRefOperator) operator;
        }
        List<ColumnRefOperator> useStringRefs = operator.getColumnRefs();
        if (useStringRefs.isEmpty()) {
            return null;
        }
        Preconditions.checkState(useStringRefs.stream().distinct().count() == 1);
        return useStringRefs.get(0);
    }

    private void rewriteStringRefToDictRef() {
        // rewrite string column to dict column
        DictExprRewrite exprRewriter = new DictExprRewrite();
        for (Integer stringId : allStringColumns) {
            if (!stringRefToDefineExprMap.containsKey(stringId)) {
                continue;
            }
            ColumnRefOperator stringRef = factory.getColumnRef(stringId);
            ColumnRefOperator dictRef = createNewDictColumn(stringRef);
            stringRefToDictRefMap.put(stringRef, dictRef);
            stringExprToDictExprMap.put(stringRef, exprRewriter.decode(dictRef, stringRef, stringRef));
        }

        // rewrite string column define expression
        for (Integer stringId : stringRefToDefineExprMap.keySet()) {
            ScalarOperator stringDefineExpr = stringRefToDefineExprMap.get(stringId);
            ColumnRefOperator stringRef = factory.getColumnRef(stringId);
            ColumnRefOperator dictRef = stringRefToDictRefMap.get(stringRef);

            // may be a: b (just rename in projection)
            ColumnRefOperator useStringRef;
            if (stringDefineExpr.isColumnRef()) {
                useStringRef = (ColumnRefOperator) stringDefineExpr;
            } else {
                List<ColumnRefOperator> useStringRefs = stringDefineExpr.getColumnRefs();
                Preconditions.checkState(useStringRefs.stream().distinct().count() == 1);
                useStringRef = useStringRefs.get(0);
            }
            // return type is dict
            ScalarOperator dictExpr = exprRewriter.define(dictRef.getType(), useStringRef, stringDefineExpr);
            dictRefToDefineExprMap.put(dictRef, dictExpr);
        }
    }

    private void rewriteGlobalDict() {
        for (Integer stringId : stringRefToDefineExprMap.keySet()) {
            if (stringRefToDicts.containsKey(stringId)) {
                continue;
            }

            // rewrite global dict expression
            // rewrite to dictMapping(originDictColumn, fold_expression)
            // e.g. A : upper(B)
            //      B : lower(C)
            // decode A: dictMapping(B, upper(B)) -> dictMapping(C, upper(lower(C)))
            ColumnRefOperator dictRef = stringRefToDictRefMap.get(factory.getColumnRef(stringId));
            ScalarOperator stringDefineExpr = stringRefToDefineExprMap.get(stringId);

            // Folding through a column is only valid when that column's codes are the codes of the
            // column we fold onto. BE derives a dictionary by evaluating the define expression over
            // the input dictionary, then de-duplicating and sorting the results (codes 1..n). So a
            // column defined by a real expression (B : lower(C)) has its own code space that is not
            // C's, and folding A through it (dictMapping(C, upper(lower(C)))) makes the fragment that
            // receives B's codes (e.g. across an exchange, after a distinct aggregation) look them up
            // in a mapping built for C's codes: the values no longer line up ("Dict Decode failed").
            // Stop the fold at such a column and define A over B's dictionary instead. Only columns
            // whose define reduces to a plain column reference (aliases, min/max, array element, ...)
            // share the code space of their source and stay foldable.
            ColumnRefOperator useStringRef = getUseStringRef(stringDefineExpr);
            int stopStringId = useStringRef != null && hasOwnDictCodes(useStringRef.getId())
                    ? useStringRef.getId() : -1;
            ScalarOperator defineExpr = stringDefineExpr.accept(new GlobalDictRewriter(stopStringId), null);
            List<ColumnRefOperator> defineUsedStringRef = defineExpr.getColumnRefs();
            Preconditions.checkState(!defineUsedStringRef.isEmpty());

            ColumnRefOperator defineUsedDictRef = stringRefToDictRefMap.get(defineUsedStringRef.get(0));
            ScalarOperator globalDictExpr = new DictMappingOperator(defineUsedDictRef, defineExpr, dictRef.getType());
            globalDictsExpr.put(dictRef.getId(), globalDictExpr);
        }
    }

    // Whether the string column's dictionary codes are its own (built by BE from a define
    // expression) rather than the codes of the base column it is ultimately derived from.
    private boolean hasOwnDictCodes(int stringId) {
        if (stringRefToDicts.containsKey(stringId) || !stringRefToDefineExprMap.containsKey(stringId)) {
            return false;
        }
        ScalarOperator folded = stringRefToDefineExprMap.get(stringId).accept(new GlobalDictRewriter(-1), null);
        return !folded.isColumnRef();
    }

    private void rewriteStringExpressions() {
        // rewrite string expression
        DictExprRewrite exprRewriter = new DictExprRewrite();
        for (Integer stringId : stringExprsMap.keySet()) {
            ColumnRefOperator stringRef = factory.getColumnRef(stringId);
            ColumnRefOperator dictRef = stringRefToDictRefMap.get(stringRef);
            for (ScalarOperator stringExpr : stringExprsMap.getOrDefault(stringId, Collections.emptyList())) {
                if (stringExprToDictExprMap.containsKey(stringExpr)) {
                    continue;
                }
                // return type is string, different as define expression
                ScalarOperator dictExpr = exprRewriter.decode(dictRef, stringRef, stringExpr);
                stringExprToDictExprMap.put(stringExpr, dictExpr);
            }
        }
    }

    private void rewriteStringAggregations() {
        // rewrite string aggregate expression
        AggregateRewriter rewriter = new AggregateRewriter();
        stringAggregateExprs.forEach((aggId, aggFns) -> {
            ColumnRefSet supportColumns = aggIdToSupportColumns.get(aggId);
            Preconditions.checkNotNull(supportColumns);
            rewriter.setSupportColumns(supportColumns);
            for (CallOperator aggFn : aggFns) {
                CallOperator new1stAggFn = (CallOperator) (aggFn.accept(rewriter, null));
                stringExprToDictExprMap.put(aggFn, new1stAggFn);
            }
        });
    }

    // create a new dictionary column and assign the same property except for the type and column id
    // the input column maybe a dictionary column or a string column
    private ColumnRefOperator createNewDictColumn(ColumnRefOperator column) {
        if (column.getType().isArrayType()) {
            return factory.create(column.getName(), ArrayType.ARRAY_INT, column.isNullable());
        } else {
            return factory.create(column.getName(), IntegerType.INT, column.isNullable());
        }
    }

    // define mode: means the result column is dict, DictExpr should return int/array<int> type
    // decode mode: means the result column is string, DictExpr should return string/array<string> type
    private class DictExprRewrite extends BaseScalarOperatorShuttle {
        // to mark special array expression: array_min/array_max/array[x]
        // their return type is string, but use low cardinality optimization, we need execute them first
        private Optional<ScalarOperator> array2StringAnchor;

        public ScalarOperator decode(ColumnRefOperator useDictRef, ColumnRefOperator useStringRef,
                                     ScalarOperator expression) {
            if (useStringRef.getType().isVarchar()) {
                return new DictMappingOperator(useDictRef, expression.clone(), expression.getType());
            }

            Preconditions.checkState(ArrayType.ARRAY_VARCHAR.matchesType(useStringRef.getType()));
            array2StringAnchor = Optional.empty();
            ScalarOperator result = expression.accept(this, null);
            if (result.isColumnRef() && array2StringAnchor.isEmpty()) {
                // decode array-column-ref
                return new DictMappingOperator(useDictRef, result, expression.getType());
            } else if (result instanceof CallOperator &&
                    (FunctionSet.ARRAY_LENGTH.equalsIgnoreCase(((CallOperator) result).getFnName()) ||
                            FunctionSet.CARDINALITY.equalsIgnoreCase(((CallOperator) result).getFnName()))) {
                Preconditions.checkState(array2StringAnchor.isEmpty());
                return result;
            }
            result = processArrayAnchor(result);
            return new DictMappingOperator(expression.getType(), useDictRef, result, array2StringAnchor.get());
        }

        public ScalarOperator define(Type type, ColumnRefOperator useStringRef, ScalarOperator expression) {
            ColumnRefOperator useDictRef = stringRefToDictRefMap.get(useStringRef);
            if (useStringRef.getType().isVarchar()) {
                return new DictMappingOperator(useDictRef, expression.clone(), useDictRef.getType());
            }
            Preconditions.checkState(ArrayType.ARRAY_VARCHAR.matchesType(useStringRef.getType()));
            array2StringAnchor = Optional.empty();
            ScalarOperator result = expression.accept(this, null);

            if (array2StringAnchor.isPresent()) {
                if (!result.isColumnRef()) {
                    // e.g. upper(array_column[0])), need define string-expr by dict-expr
                    return new DictMappingOperator(type, useDictRef, result, array2StringAnchor.get());
                } else {
                    // e.g. array_column[0], need define to string
                    return array2StringAnchor.get();
                }
            }

            return result;
        }

        // array rewrite
        @Override
        public ScalarOperator visitVariableReference(ColumnRefOperator variable, Void context) {
            return stringRefToDictRefMap.getOrDefault(variable, variable);
        }

        @Override
        public ScalarOperator visitCall(CallOperator call, Void context) {
            if (!isSupportedArrayFunction(call)) {
                return super.visitCall(call, context);
            }
            boolean[] hasChange = new boolean[1];
            List<ScalarOperator> newChildren = visitList(call.getChildren(), hasChange);
            if (!hasChange[0]) {
                return call;
            }

            Type[] argTypes = newChildren.stream().map(ScalarOperator::getType).toArray(Type[]::new);
            Function arrayFn = ExprUtils.getBuiltinFunction(call.getFnName(), argTypes,
                    Function.CompareMode.IS_SUPERTYPE_OF);
            ScalarOperator result = new CallOperator(call.getFnName(), arrayFn.getReturnType(), newChildren, arrayFn);

            if (FunctionSet.ARRAY_MAX.equalsIgnoreCase(call.getFnName()) ||
                    FunctionSet.ARRAY_MIN.equalsIgnoreCase(call.getFnName())) {
                return processArrayAnchor(result);
            }
            return result;
        }

        @Override
        public ScalarOperator visitCollectionElement(CollectionElementOperator collectionElementOp, Void context) {
            boolean[] hasChange = new boolean[1];
            List<ScalarOperator> newChildren = visitList(collectionElementOp.getChildren(), hasChange);
            if (!hasChange[0]) {
                return collectionElementOp;
            }
            Preconditions.checkState(newChildren.get(0).getType().isArrayType());
            ScalarOperator result = new CollectionElementOperator(((ArrayType) newChildren.get(0)
                    .getType()).getItemType(), newChildren.get(0), newChildren.get(1), collectionElementOp.isCheckOutOfBounds());

            return processArrayAnchor(result);
        }

        private ScalarOperator processArrayAnchor(ScalarOperator expr) {
            if (array2StringAnchor.isPresent() && !array2StringAnchor.get().equals(expr)) {
                return expr;
            }

            // e.g. DictExpr(useDictColumn, array_distinct(array_column)[0])
            // we need compute array_distinct(x)[0] first, then decode to string on the result
            array2StringAnchor = Optional.of(expr);
            // mock use column ref, only type is used, ScalarOperatorToExpr will rewrite it
            // @todo: rewrite ScalarOperatorToExpr process when v1 is deprecated
            List<ColumnRefOperator> usedColumns = expr.getColumnRefs();
            Preconditions.checkState(!usedColumns.isEmpty());
            ColumnRefOperator usedRef = usedColumns.get(0);
            return new ColumnRefOperator(usedRef.getId(), expr.getType(), usedRef.getName(), usedRef.isNullable());
        }
    }

    private class AggregateRewriter extends BaseScalarOperatorShuttle {
        private ColumnRefSet supportColumns;

        @Override
        public ScalarOperator visitVariableReference(ColumnRefOperator variable, Void ignore) {
            return supportColumns.contains(variable) ?
                    stringRefToDictRefMap.getOrDefault(variable, variable) : variable;
<<<<<<< HEAD
=======
        }

        AggregateFunction buildAggregateFunction(AggregateFunction fn, List<ScalarOperator> newChildren,
                                                 List<ScalarOperator> originalChildren) {
            final List<Type> argTypes;
            final Type intermediateType;
            final Type returnType;
            if (FunctionSet.ARRAY_AGG.equals(fn.functionName())) {
                ScalarOperator child = originalChildren.get(0);
                if (child.getType().matchesType(fn.getReturnType())
                        || child.getType().matchesType(fn.getIntermediateTypeOrReturnType())) {
                    argTypes = Lists.newArrayList();
                    Map<String, ColumnRefOperator> fieldMapping = getFieldUseStringRefMap(originalChildren.get(0));
                    Preconditions.checkNotNull(fieldMapping);
                    for (int i = 0; i < fn.getNumArgs(); ++i) {
                        argTypes.add(fieldMapping.containsKey("col" + (i + 1)) ? getDictifiedType(fn.getArgs()[i])
                                : fn.getArgs()[i]);
                    }
                } else {
                    argTypes = newChildren.stream().map(ScalarOperator::getType).toList();
                }
                intermediateType = new StructType(argTypes.stream().map(t -> (Type) new ArrayType(t)).toList());
                returnType = new ArrayType(argTypes.get(0));
            } else if (FunctionSet.ANY_VALUE.equals(fn.functionName())) {
                returnType = intermediateType = newChildren.get(0).getType();
                argTypes = List.of(newChildren.get(0).getType());
            } else {
                argTypes = Lists.newArrayListWithCapacity(fn.getNumArgs());
                for (int i = 0; i < fn.getNumArgs(); ++i) {
                    argTypes.add(getDictifiedType(fn.getArgs()[i]));
                }
                returnType = getDictifiedType(fn.getReturnType());
                intermediateType = getDictifiedType(fn.getIntermediateType());
            }
            AggregateFunction newFn = (AggregateFunction) fn.copy();
            Preconditions.checkState(argTypes.size() == fn.getNumArgs(),
                    "argTypes size %s doesn't match numArgs %s for function %s",
                    argTypes.size(), fn.getNumArgs(), fn.functionName());
            newFn.setArgsType(argTypes.toArray(Type[]::new));
            newFn.setIntermediateType(intermediateType);
            newFn.setRetType(returnType);
            return newFn;
>>>>>>> 069ceb1 ([BugFix] Fixing partial dictification in aggregates which accept multiple dictified inputs (#71987))
        }

        @Override
        public ScalarOperator visitCall(CallOperator call, Void ignore) {
            boolean[] hasChange = new boolean[1];
            List<ScalarOperator> newChildren = visitList(call.getChildren(), hasChange);

            if (call.getFunction() instanceof AggregateFunction) {
                Type argType = newChildren.get(0).getType().isArrayType() ? new ArrayType(IntegerType.INT) : IntegerType.INT;
                Type[] argTypes = new Type[] {argType};
                Function fn = ExprUtils.getBuiltinFunction(call.getFnName(), argTypes, Function.CompareMode.IS_SUPERTYPE_OF);
                // min/max function: will rewrite all stage, return type is dict type
                if (FunctionSet.MAX.equals(call.getFnName()) || FunctionSet.MIN.equals(call.getFnName())) {
                    return new CallOperator(call.getFnName(), fn.getReturnType(), newChildren, fn,
                            call.isDistinct(), call.isRemovedDistinct());
                } else if (FunctionSet.COUNT.equals(call.getFnName()) ||
                        FunctionSet.MULTI_DISTINCT_COUNT.equals(call.getFnName()) ||
                        FunctionSet.APPROX_COUNT_DISTINCT.equals(call.getFnName())) {
                    // count, count_distinct, approx_count_distinct:
                    // return type don't update
                    return new CallOperator(call.getFnName(), call.getType(), newChildren, fn,
                            call.isDistinct(), call.isRemovedDistinct());
                } else if (LOW_CARD_WINDOW_FUNCTIONS.contains(call.getFnName())) {
                    CallOperator newCall = new CallOperator(call.getFnName(), fn.getReturnType(), newChildren, fn,
                            call.isDistinct(), call.isRemovedDistinct());
                    //encoded window functions should set ignore null flag
                    newCall.setIgnoreNulls(call.getIgnoreNulls());
                    return newCall;
                }
            }

            if (!hasChange[0]) {
                return call;
            }

            Type[] argTypes = new Type[newChildren.size()];
            for (int i = 0; i < newChildren.size(); i++) {
                argTypes[i] = newChildren.get(i).getType();
            }
            Function fn = ExprUtils.getBuiltinFunction(call.getFnName(), argTypes, Function.CompareMode.IS_SUPERTYPE_OF);
            return new CallOperator(call.getFnName(), fn.getReturnType(), newChildren, fn,
                    call.isDistinct(), call.isRemovedDistinct());
        }

        void setSupportColumns(ColumnRefSet supportColumns) {
            this.supportColumns = supportColumns;
        }
    }

    private class GlobalDictRewriter extends BaseScalarOperatorShuttle {
        // string column at which folding stops: it is kept as the dict mapping's input column
        // instead of being replaced by its own define expression (-1: fold down to the base column)
        private final int stopStringId;

        GlobalDictRewriter(int stopStringId) {
            this.stopStringId = stopStringId;
        }

        @Override
        public ScalarOperator visitVariableReference(ColumnRefOperator variable, Void ignore) {
            // string dict expression use origin string column
            ScalarOperator define = stringRefToDefineExprMap.get(variable.getId());
            if (variable.getId() == stopStringId
                    || (define.isColumnRef() && variable.getId() == ((ColumnRefOperator) define).getId())) {
                // mock to string column
                return new ColumnRefOperator(variable.getId(), variable.getType(), variable.getName(),
                        variable.isNullable());
            }
            ScalarOperator result = define.accept(this, null);
            if (result.isColumnRef() && result.getType().isArrayType() && variable.getType().isStringType()) {
                // This is result of an unnest operator on an ARRAY<VARCHAR>, we replace the type with INT so that
                // backend doesn't get confused when creating dictionaries.
                ColumnRefOperator ref = result.cast();
                return new ColumnRefOperator(ref.getId(), IntegerType.INT, ref.getName(), ref.isNullable());
            }
            return result;
        }

        @Override
        public ScalarOperator visitCollectionElement(CollectionElementOperator collectionElementOp, Void context) {
            return collectionElementOp.getChild(0).accept(this, context);
        }

        @Override
        public ScalarOperator visitCall(CallOperator call, Void context) {
            if (call.getFunction() instanceof AggregateFunction) {
                return call.getChild(0).accept(this, context);
            }
            if (isSupportedArrayFunction(call)) {
                return call.getChild(0).accept(this, context);
            }
            return super.visitCall(call, context);
        }
    }

    private boolean isSupportedArrayFunction(CallOperator call) {
        // Array Function may has same name with String Function
        return LOW_CARD_ARRAY_FUNCTIONS.contains(call.getFnName()) &&
                Arrays.stream(call.getFunction().getArgs()).anyMatch(Type::isArrayType);
    }
}
