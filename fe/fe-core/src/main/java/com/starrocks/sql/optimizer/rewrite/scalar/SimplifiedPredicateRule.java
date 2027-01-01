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

package com.starrocks.sql.optimizer.rewrite.scalar;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.starrocks.catalog.Function;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.ScalarFunction;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.CaseWhenOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.LambdaFunctionOperator;
import com.starrocks.sql.optimizer.operator.scalar.LargeInPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.LikePredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.operator.scalar.SubqueryOperator;
import com.starrocks.sql.optimizer.rewrite.EliminateNegationsRewriter;
import com.starrocks.sql.optimizer.rewrite.ScalarOperatorRewriteContext;
import com.starrocks.sql.spm.SPMFunctions;
import com.starrocks.thrift.TFunctionBinaryType;
import com.starrocks.type.BooleanType;
import com.starrocks.type.CharType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.Type;
import com.starrocks.type.VarcharType;
import org.apache.commons.lang.StringUtils;
import org.apache.commons.lang.text.StrTokenizer;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

public class SimplifiedPredicateRule extends BottomUpScalarOperatorRewriteRule {
    // The {add, sub} functions of each time unit. Only calls of the same unit are merged.
    private static final List<List<String>> TIME_FN_UNITS = ImmutableList.of(
            ImmutableList.of(FunctionSet.YEARS_ADD, FunctionSet.YEARS_SUB),
            ImmutableList.of(FunctionSet.QUARTERS_ADD, FunctionSet.QUARTERS_SUB),
            ImmutableList.of(FunctionSet.MONTHS_ADD, FunctionSet.MONTHS_SUB),
            ImmutableList.of(FunctionSet.WEEKS_ADD, FunctionSet.WEEKS_SUB),
            ImmutableList.of(FunctionSet.DAYS_ADD, FunctionSet.DAYS_SUB),
            ImmutableList.of(FunctionSet.HOURS_ADD, FunctionSet.HOURS_SUB),
            ImmutableList.of(FunctionSet.MINUTES_ADD, FunctionSet.MINUTES_SUB),
            ImmutableList.of(FunctionSet.SECONDS_ADD, FunctionSet.SECONDS_SUB),
            ImmutableList.of(FunctionSet.MILLISECONDS_ADD, FunctionSet.MILLISECONDS_SUB),
            ImmutableList.of(FunctionSet.MICROSECONDS_ADD, FunctionSet.MICROSECONDS_SUB),
            ImmutableList.of(FunctionSet.DATE_ADD, FunctionSet.DATE_SUB));
    // Each time function and the {add, sub} functions of its unit
    private static final Map<String, List<String>> TIME_FNS = TIME_FN_UNITS.stream()
            .flatMap(unit -> unit.stream().map(fn -> Map.entry(fn, unit)))
            .collect(ImmutableMap.toImmutableMap(Map.Entry::getKey, Map.Entry::getValue));
    // years, quarters and months clamp to the month end, so they do not compose
    private static final Set<String> MONTH_BASED_TIME_FNS = ImmutableSet.of(FunctionSet.YEARS_ADD,
            FunctionSet.YEARS_SUB, FunctionSet.QUARTERS_ADD, FunctionSet.QUARTERS_SUB, FunctionSet.MONTHS_ADD,
            FunctionSet.MONTHS_SUB);

    private static final EliminateNegationsRewriter ELIMINATE_NEGATIONS_REWRITER = new EliminateNegationsRewriter();

    @Override
    public ScalarOperator visitCaseWhenOperator(CaseWhenOperator operator, ScalarOperatorRewriteContext context) {
        ScalarOperator result = simplifiedCaseWhenConstClause(operator);
        if (!(result instanceof CaseWhenOperator)) {
            return result;
        }
        return simplifiedCaseWhenToIfFunction((CaseWhenOperator) result);

    }

    // Trans one case when to if function, if function fast than case-when in BE
    // example:
    // case xx when 1 then 2 end => if (xx = 1, 2, NULL)
    ScalarOperator simplifiedCaseWhenToIfFunction(CaseWhenOperator operator) {
        if (operator.getWhenClauseSize() != 1) {
            return operator;
        }

        List<ScalarOperator> args = Lists.newArrayList();
        if (operator.hasCase()) {
            args.add(new BinaryPredicateOperator(BinaryType.EQ, operator.getCaseClause(),
                    operator.getWhenClause(0)));
        } else {
            args.add(operator.getWhenClause(0));
        }

        args.add(operator.getThenClause(0));

        if (operator.hasElse()) {
            args.add(operator.getElseClause());
        } else {
            args.add(ConstantOperator.createNull(operator.getType()));
        }

        Type[] argTypes = args.stream().map(ScalarOperator::getType).toArray(Type[]::new);
        Function fn = ExprUtils.getBuiltinFunction(FunctionSet.IF, argTypes, Function.CompareMode.IS_IDENTICAL);

        if (fn == null) {
            return operator;
        }
        if (operator.getChildren().stream().anyMatch(s -> s.getType().isDecimalV3())) {
            Function decimalFn = ScalarFunction.createVectorizedBuiltin(fn.getId(), fn.getFunctionName().getFunction(),
                    Arrays.stream(argTypes).collect(Collectors.toList()), fn.hasVarArgs(), operator.getType());
            decimalFn.setCouldApplyDictOptimize(fn.isCouldApplyDictOptimize());
            return new CallOperator(FunctionSet.IF, operator.getType(), args, decimalFn);
        }

        return new CallOperator(FunctionSet.IF, operator.getType(), args, fn);
    }

    ScalarOperator simplifiedCaseWhenConstClause(CaseWhenOperator operator) {
        // 0. if all result is same, direct return
        if (operator.hasElse()) {
            Set<ScalarOperator> result = Sets.newHashSet();
            for (int i = 0; i < operator.getWhenClauseSize(); i++) {
                result.add(operator.getThenClause(i));
            }
            result.add(operator.getElseClause());

            if (result.size() == 1) {
                return operator.getElseClause();
            }
        }

        // 1. check caseClause
        ConstantOperator caseOp;
        if (operator.hasCase()) {
            if (!operator.getCaseClause().isConstantRef()) {
                return operator;
            }

            caseOp = (ConstantOperator) operator.getCaseClause();
        } else {
            caseOp = ConstantOperator.createBoolean(true);
        }

        // 2. return if caseClause is NullLiteral
        if (caseOp.isNull()) {
            if (operator.hasElse()) {
                return operator.getElseClause();
            }

            return ConstantOperator.createNull(operator.getType());
        }

        // 3. caseClause is constant, remove not equals when/Then Clause or return directly when equals
        Set<Integer> removeArgumentsSet = Sets.newHashSet();
        int whenStart = operator.getWhenStart();
        boolean allWhenClausConstant = true;
        for (int i = 0; i < operator.getWhenClauseSize(); ++i) {
            if (!operator.getWhenClause(i).isConstantRef()) {
                allWhenClausConstant = false;
                break;
            }
        }

        for (int i = 0; i < operator.getWhenClauseSize(); ++i) {
            if (operator.getWhenClause(i).isConstantRef()) {
                ConstantOperator when = (ConstantOperator) operator.getWhenClause(i);

                if (0 == caseOp.compareTo(when)) {
                    // only when all when clause is constant or first when equals, return directly
                    if (allWhenClausConstant || i == 0) {
                        return operator.getThenClause(i);
                    }
                } else {
                    // record argument index that should be removed.
                    removeArgumentsSet.add(2 * i + whenStart);
                    removeArgumentsSet.add(2 * i + whenStart + 1);
                }
            }
        }

        // If the operator has constant WHEN TRUE, the following WHEN/ELSE is meaningless
        // E.g. CASE WHEN random() > 1 THEN 1 WHEN TRUE THEN 2 ELSE 10 END
        // ---> CASE WHEN random() > 1 THEN 1 ELSE 2 END
        // A WHEN TRUE only always matches when the case value is TRUE: CASE FALSE WHEN TRUE ... never takes it
        for (int i = 0; caseOp.isConstantTrue() && i < operator.getWhenClauseSize(); ++i) {
            if (operator.getWhenClause(i).isConstantTrue()) {
                for (int j = i; j < operator.getWhenClauseSize(); j++) {
                    removeArgumentsSet.add(2 * j + whenStart);
                    removeArgumentsSet.add(2 * j + whenStart + 1);
                }
                if (operator.hasElse()) {
                    operator.removeElseClause();
                }
                operator.addElseClause(operator.getThenClause(i));
                break;
            }
        }

        operator.removeArguments(removeArgumentsSet);

        // 4. if when isn't constant, return direct
        for (int i = 0; i < operator.getWhenClauseSize(); i++) {
            if (!operator.getWhenClause(i).isConstantRef()) {
                return operator;
            }
        }

        if (operator.hasElse()) {
            return operator.getElseClause();
        }

        return ConstantOperator.createNull(operator.getType());
    }

    //
    // Simplified Compound Predicate
    //
    // example:
    //        Compound(And)
    //        /      \
    //      true      false
    //
    // After rule:
    //         false
    //
    // example:
    //        Binary(or)
    //        /      \
    // A(Column)      true
    //
    // After rule:
    //          true
    //
    @Override
    public ScalarOperator visitCompoundPredicate(CompoundPredicateOperator predicate,
                                                 ScalarOperatorRewriteContext context) {
        // collect constant
        List<ConstantOperator> constantChildren = predicate.getChildren().stream().filter(ScalarOperator::isConstantRef)
                .map(d -> (ConstantOperator) d).collect(Collectors.toList());

        switch (predicate.getCompoundType()) {
            case AND: {
                if (constantChildren.stream().anyMatch(d -> (!d.isNull() && !d.getBoolean()))) {
                    // any false
                    return ConstantOperator.createBoolean(false);
                } else if (constantChildren.size() == 1) {
                    if (constantChildren.get(0).isNull()) {
                        // xxx and null
                        return predicate;
                    }

                    // (true and xxx)/(xxx and true)
                    ScalarOperator c0 = predicate.getChild(0);
                    if (c0.isConstantRef() && ((ConstantOperator) c0).getBoolean()) {
                        return predicate.getChild(1);
                    }

                    return predicate.getChild(0);
                } else if (constantChildren.size() == 2) {
                    if (constantChildren.stream().anyMatch(ConstantOperator::isNull)) {
                        // (true and null) or (null and null)
                        return ConstantOperator.createNull(BooleanType.BOOLEAN);
                    }
                    // true and true
                    return ConstantOperator.createBoolean(true);
                }

                return predicate;
            }
            case OR: {
                if (constantChildren.stream().anyMatch(d -> (!d.isNull() && d.getBoolean()))) {
                    // any true
                    return ConstantOperator.createBoolean(true);
                } else if (constantChildren.size() == 1) {
                    if (constantChildren.get(0).isNull()) {
                        // xxx or null
                        return predicate;
                    }

                    // (false or xxx)/(xxx or false)
                    ScalarOperator c0 = predicate.getChild(0);
                    if (c0.isConstantRef() && !((ConstantOperator) c0).getBoolean()) {
                        return predicate.getChild(1);
                    }

                    return predicate.getChild(0);
                } else if (constantChildren.size() == 2) {
                    if (constantChildren.stream().anyMatch(ConstantOperator::isNull)) {
                        // (false or null) or (null or null)
                        return ConstantOperator.createNull(BooleanType.BOOLEAN);
                    }
                    // false or false
                    return ConstantOperator.createBoolean(false);
                }

                return predicate;
            }
            case NOT: {
                ScalarOperator child = predicate.getChild(0);
                ScalarOperator result = child.accept(ELIMINATE_NEGATIONS_REWRITER, null);
                if (null == result) {
                    return predicate;
                }

                return result;
            }
        }

        return predicate;
    }

    //
    // example: a in ('xxxx')
    //
    // after: a = 'xxxx'
    //
    @Override
    public ScalarOperator visitInPredicate(InPredicateOperator predicate, ScalarOperatorRewriteContext context) {
        if (predicate.isSubquery()) {
            return predicate;
        }
        if (predicate.getChildren().size() != 2) {
            return predicate;
        }

        if (predicate.getChild(1) instanceof SubqueryOperator) {
            return predicate;
        }

        if (SPMFunctions.isSPMFunctions(predicate)) {
            return predicate;
        }

        // like a in ("xxxx");
        if (predicate.isNotIn()) {
            return new BinaryPredicateOperator(BinaryType.NE, predicate.getChildren());
        } else {
            return new BinaryPredicateOperator(BinaryType.EQ, predicate.getChildren());
        }
    }

    @Override
    public ScalarOperator visitLargeInPredicate(LargeInPredicateOperator predicate, ScalarOperatorRewriteContext context) {
        return predicate;
    }

    // Simplify the comparison result of the same column
    // eg a >= a with not nullable transform to true constant;
    @Override
    public ScalarOperator visitBinaryPredicate(BinaryPredicateOperator predicate,
                                               ScalarOperatorRewriteContext context) {
        ScalarOperator left = predicate.getChild(0);
        ScalarOperator right = predicate.getChild(1);
        if (left.isVariable() && left.equals(right)) {
            if (predicate.getBinaryType().equals(BinaryType.EQ_FOR_NULL)) {
                return ConstantOperator.createBoolean(true);
            }
        }

        if (predicate.getBinaryType().isEqual() && left.isConstantRef() && right.getType().isBoolean()) {
            ConstantOperator constantOperator = (ConstantOperator) left;
            if (constantOperator.isTrue()) {
                return right;
            }
        } else if (predicate.getBinaryType().isEqual() && left.getType().isBoolean() && right.isConstantRef()) {
            ConstantOperator constantOperator = (ConstantOperator) right;
            if (constantOperator.isTrue()) {
                return left;
            }
        }

        return predicate;
    }

    @Override
    public ScalarOperator visitCall(CallOperator call, ScalarOperatorRewriteContext context) {
        if (FunctionSet.IF.equalsIgnoreCase(call.getFnName())) {
            return ifCall(call);
        } else if (FunctionSet.IFNULL.equalsIgnoreCase(call.getFnName())) {
            return ifNull(call);
        } else if (FunctionSet.ARRAY_MAP.equals(call.getFnName())) {
            return arrayMap(call);
        } else if (TIME_FNS.containsKey(call.getFnName())) {
            return simplifiedTimeFns(call);
        } else if (FunctionSet.DATE_TRUNC.equalsIgnoreCase(call.getFnName())) {
            return simplifiedDateTrunc(call);
        } else if (FunctionSet.COALESCE.equalsIgnoreCase(call.getFnName())) {
            return simplifiedCoalesce(call);
        } else if (FunctionSet.JSON_QUERY.equalsIgnoreCase(call.getFnName())) {
            return simplifiedJsonQuery(call);
        } else if (FunctionSet.HOUR.equalsIgnoreCase(call.getFnName())) {
            return simplifiedHourFromUnixTime(call);
        } else if (FunctionSet.TIMESTAMP.equalsIgnoreCase(call.getFnName())) {
            return simplifiedTimestamp(call);
        }
        return call;
    }

    @Override
    public ScalarOperator visitLikePredicateOperator(LikePredicateOperator predicate,
                                                     ScalarOperatorRewriteContext context) {
        // make sure is like, not regexp
        if (predicate.getLikeType() != LikePredicateOperator.LikeType.LIKE) {
            return predicate;
        }

        ScalarOperator rightOp = predicate.getChild(1);

        // make sure is constant column ref
        if (!rightOp.isConstantRef()) {
            return predicate;
        }

        // make sure is string literal
        if (rightOp.getType() != VarcharType.VARCHAR && rightOp.getType() != CharType.CHAR) {
            return predicate;
        }

        // make sure it didn't contain '%', '_', or '\' (LIKE escape character)
        String likeString =  ((ConstantOperator) predicate.getChild(1)).getVarchar();
        if (likeString.contains("%") || likeString.contains("_") || likeString.contains("\\")) {
            return predicate;
        }

        return new BinaryPredicateOperator(BinaryType.EQ, predicate.getChild(0), rightOp);
    }

    // reduce `date_sub(date_add(x, 1), 2)` -> `date_sub(x, 1)`
    private ScalarOperator simplifiedTimeFns(CallOperator call) {
        List<String> unit = TIME_FNS.get(call.getFnName());
        if (!call.getChild(1).isConstantRef() || !IntegerType.INT.equals(call.getChild(1).getType())) {
            return call;
        }
        if (!(call.getChild(0) instanceof CallOperator)) {
            return call;
        }

        CallOperator child = call.getChild(0).cast();
        // the amounts add up only if they are of the same unit, as in seconds_add(seconds_add(x, 1), 2) but not in
        // seconds_add(milliseconds_add(x, 1), 2)
        if (!unit.equals(TIME_FNS.get(child.getFnName()))) {
            return call;
        }
        if (!child.getChild(1).isConstantRef() || !IntegerType.INT.equals(child.getChild(1).getType())) {
            return call;
        }

        ConstantOperator l1 = call.getChild(1).cast();
        ConstantOperator l2 = call.getChild(0).getChild(1).cast();

        if (l1.isNull() || l2.isNull()) {
            return ConstantOperator.createNull(call.getType());
        }
        // years/quarters/months clamp to the month end, so they do not compose:
        // months_add(months_add('2024-01-31', 1), 1) = '2024-03-29' but months_add('2024-01-31', 2) = '2024-03-31'
        if (MONTH_BASED_TIME_FNS.contains(call.getFnName())) {
            return call;
        }

        int i1 = call.getFnName().contains("add") ? l1.getInt() : l1.getInt() * -1;
        int i2 = child.getFnName().contains("add") ? l2.getInt() : l2.getInt() * -1;

        int result = i1 + i2;
        ConstantOperator interval = ConstantOperator.createInt(Math.abs(result));

        if (result != 0) {
            String fnName = result < 0 ? unit.get(1) : unit.get(0);
            Function newFn = ExprUtils.getBuiltinFunction(fnName, call.getFunction().getArgs(),
                    Function.CompareMode.IS_SUPERTYPE_OF);
            return new CallOperator(fnName, call.getType(), Lists.newArrayList(child.getChild(0), interval), newFn);
        } else {
            return child.getChild(0);
        }
    }

    private ScalarOperator simplifiedDateTrunc(CallOperator call) {
        if (!call.getType().isDate() || !call.getChild(0).isConstantRef()) {
            return call;
        }
        ConstantOperator child = call.getChild(0).cast();
        if ("day".equalsIgnoreCase(child.toString())) {
            return call.getChild(1);
        }
        return call;
    }

    private ScalarOperator simplifiedCoalesce(CallOperator call) {
        return simplifiedCoalesce(call, false);
    }

    public static ScalarOperator simplifiedCoalesce(CallOperator call, boolean asFilter) {
        ScalarOperator first = call.getChild(0);

        // Find first not null arg.
        int i = 1;
        while (i < call.getChildren().size()) {
            ScalarOperator child = call.getChild(i);
            if (!ConstantOperator.NULL.equals(child)) {
                break;
            }
            i++;
        }

        // All args from 1 to end is null
        // coalesce(x, null, null, ...) equals to x.
        if (i >= call.getChildren().size()) {
            return first;
        }

        if (asFilter) {
            // coalesce(x, false)/coalesce(x, null, ..., false) equals to x.
            ScalarOperator notNull = call.getChild(i);
            if (ConstantOperator.FALSE.equals(notNull)) {
                return first;
            }
        }

        return call;
    }

    // Reduce array_map whose lambda functions is trivial
    // e.g. array_map((x,y)->x, arr1,arr2) is reduced to arr1
    private static ScalarOperator arrayMap(CallOperator call) {
        int index = ((LambdaFunctionOperator) call.getChild(0)).canReduce();
        if (index > 0) {
            return call.getChild(index);
        }
        return call;
    }

    private static ScalarOperator ifNull(CallOperator call) {
        if (!call.getChild(0).isConstantRef()) {
            return call;
        }

        return ((ConstantOperator) call.getChild(0)).isNull() ? call.getChild(1) : call.getChild(0);
    }

    private static ScalarOperator ifCall(CallOperator call) {
        if (!call.getChild(0).isConstantRef()) {
            return call;
        }

        return ((ConstantOperator) call.getChild(0)).getBoolean() ? call.getChild(1) : call.getChild(2);
    }

    // fold json_query
    // e.g. json_query(json_query(json_query(k1, '$.a'), '$.b'), '$.c') => json_query(k1, '$.a.b.c')
    private static ScalarOperator simplifiedJsonQuery(CallOperator call) {
        if (!(call.getChild(0) instanceof CallOperator)) {
            return call;
        }
        CallOperator child = call.getChild(0).cast();
        if (!FunctionSet.JSON_QUERY.equalsIgnoreCase(child.getFnName())) {
            return call;
        }

        if (!child.getChild(1).isConstantRef() || !call.getChild(1).isConstantRef()) {
            return call;
        }

        String path1 = ((ConstantOperator) child.getChild(1)).getVarchar();
        String path2 = ((ConstantOperator) call.getChild(1)).getVarchar();

        if (StringUtils.isBlank(path2) || StringUtils.contains(path2, "..") ||
                StringUtils.countMatches(path2, "\"") % 2 != 0) {
            // .. is recursive search in json path, not supported
            // unpaired quota char
            return call;
        }

        StrTokenizer tokenizer = new StrTokenizer(path2, '.', '"');
        String[] result = tokenizer.getTokenArray();
        int skip = result.length >= 1 && "$".equalsIgnoreCase(result[0]) ? 1 : 0;
        path2 = Arrays.stream(result).skip(skip).collect(Collectors.joining("."));
        String mergePath = path1 + (StringUtils.isBlank(path2) ? "" : "." + path2);
        return new CallOperator(child.getFnName(), call.getType(), Lists.newArrayList(child.getChild(0),
                ConstantOperator.createVarchar(mergePath)), child.getFunction());
    }

    // Returns the argument of `call` if it is a direct call of `fnName`, looking through an implicit cast only.
    // Any other function or explicit cast in between may change the value, so it must not be skipped.
    private static CallOperator directCallArgument(CallOperator call, String fnName) {
        ScalarOperator arg = call.getChild(0);
        if (arg instanceof CastOperator && ((CastOperator) arg).isImplicit()) {
            arg = arg.getChild(0);
        }
        if (arg instanceof CallOperator && ((CallOperator) arg).getFnName().equalsIgnoreCase(fnName)) {
            return (CallOperator) arg;
        }
        return null;
    }

    private static boolean canRewriteToDatetimeInput(ScalarOperator arg) {
        // Inspect the source of an implicit integer widening, but keep the BIGINT cast in the plan.
        if (arg instanceof CastOperator && ((CastOperator) arg).isImplicit() &&
                arg.getType().isBigint() && arg.getChild(0).getType().isIntegerType()) {
            arg = arg.getChild(0);
        }
        if (arg.isColumnRef()) {
            return true;
        }
        // Only accept a computed input if it is the bounded result of the built-in unix_timestamp.
        if (!(arg instanceof CallOperator)) {
            return false;
        }
        Function fn = ((CallOperator) arg).getFunction();
        return fn != null && !fn.isUdf() && FunctionSet.UNIX_TIMESTAMP.equalsIgnoreCase(fn.functionName());
    }

    // Simplify hour(from_unixtime(ts)) and eligible hour(to_datetime(ts[, scale])) calls.
    // Only a direct argument of hour() qualifies: hour(convert_tz(from_unixtime(ts), 'UTC', 'Asia/Seoul')) must keep
    // the convert_tz.
    private static ScalarOperator simplifiedHourFromUnixTime(CallOperator call) {
        if (call.getChildren().size() != 1) {
            return call;
        }

        // Case 1: hour(from_unixtime(ts)) -> hour_from_unixtime(ts)
        CallOperator fromUnixTime = directCallArgument(call, FunctionSet.FROM_UNIXTIME);
        if (fromUnixTime != null) {
            // Keep original behavior: only succeeds when argument list matches hour_from_unixtime signature
            Type[] argTypes = fromUnixTime.getChildren().stream().map(ScalarOperator::getType).toArray(Type[]::new);
            Function fn =
                    ExprUtils.getBuiltinFunction(FunctionSet.HOUR_FROM_UNIXTIME, argTypes,
                            Function.CompareMode.IS_IDENTICAL);
            if (fn == null) {
                return call;
            }
            return new CallOperator(FunctionSet.HOUR_FROM_UNIXTIME, call.getType(), fromUnixTime.getChildren(), fn);
        }

        // Case 2: hour(to_datetime(ts[, scale])) -> hour_from_unixtime(seconds)
        CallOperator toDatetime = directCallArgument(call, FunctionSet.TO_DATETIME);
        if (toDatetime != null) {
            List<ScalarOperator> args = toDatetime.getChildren();
            if (args.size() != 1 && args.size() != 2) {
                return call;
            }
            ScalarOperator tsArg = args.get(0);
            // Arithmetic can exceed the range of hour_from_unixtime, and dividing a negative
            // subsecond timestamp can truncate it to zero. Check before converting to seconds.
            if (!canRewriteToDatetimeInput(tsArg)) {
                return call;
            }

            ScalarOperator unixtimeArgForHour = tsArg;
            if (args.size() == 2) {
                ScalarOperator scaleOp = args.get(1);
                if (!(scaleOp instanceof ConstantOperator)) {
                    return call;
                }
                ConstantOperator scale = (ConstantOperator) scaleOp;
                if (!IntegerType.INT.equals(scale.getType()) || scale.isNull()) {
                    return call;
                }
                int scaleVal = scale.getInt();
                if (scaleVal == 3) {
                    // milliseconds -> seconds
                    unixtimeArgForHour = new CallOperator(FunctionSet.DIVIDE, IntegerType.BIGINT,
                            Lists.newArrayList(tsArg, ConstantOperator.createInt(1000)), null);
                } else if (scaleVal == 6) {
                    // microseconds -> seconds
                    unixtimeArgForHour = new CallOperator(FunctionSet.DIVIDE, IntegerType.BIGINT,
                            Lists.newArrayList(tsArg, ConstantOperator.createInt(1_000_000)), null);
                } else if (scaleVal != 0) {
                    return call;
                }
            }

            // Build hour_from_unixtime(...) with the converted unix time argument
            Type[] argTypes = new Type[] { unixtimeArgForHour.getType() };
            Function fn =
                    ExprUtils.getBuiltinFunction(FunctionSet.HOUR_FROM_UNIXTIME, argTypes, Function.CompareMode.IS_IDENTICAL);

            if (fn == null) {
                return call;
            }

            return new CallOperator(FunctionSet.HOUR_FROM_UNIXTIME, call.getType(),
                    Lists.newArrayList(unixtimeArgForHour), fn);
        }

        return call;
    }

    private static ScalarOperator simplifiedTimestamp(CallOperator call) {
        Function fn = call.getFunction();
        if (!(fn instanceof ScalarFunction)
                || fn.getBinaryType() != TFunctionBinaryType.BUILTIN
                || !FunctionSet.TIMESTAMP.equalsIgnoreCase(fn.functionName())
                || fn.hasVarArgs()
                || fn.getNumArgs() != 1
                || !fn.getArgs()[0].isDatetime()
                || !fn.getReturnType().isDatetime()
                || call.getChildren().size() != 1
                || !call.getType().isDatetime()
                || !call.getChild(0).getType().isDatetime()
                || call.getChild(0) instanceof CastOperator) {
            return call;
        }
        // Keep casts behind TIMESTAMP: connector predicate conversion may otherwise compare raw input values.
        return call.getChild(0);
    }
}
