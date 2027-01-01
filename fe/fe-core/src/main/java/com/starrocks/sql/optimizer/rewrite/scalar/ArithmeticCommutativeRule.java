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

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.starrocks.catalog.Function;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.operator.OperatorType;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.ScalarOperatorEvaluator;
import com.starrocks.sql.optimizer.rewrite.ScalarOperatorRewriteContext;
import com.starrocks.type.IntegerType;

import java.math.BigInteger;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.starrocks.sql.optimizer.operator.scalar.ScalarOperatorUtil.findArithmeticFunction;

public class ArithmeticCommutativeRule extends BottomUpScalarOperatorRewriteRule {
    // Don't support DIVIDE, because DIVIDE will use double type, Double is not efficient and will lose precision
    // Don't support years/months add/sub: they clamp to the month end, so they are not invertible, e.g.
    // months_add(c, 1) = '2024-02-29' holds for c in 2024-01-29..31, not only for months_sub('2024-02-29', 1)
    private static final Map<String, String> LEFT_COMMUTATIVE_MAP = ImmutableMap.<String, String>builder()
            .put(FunctionSet.ADD, FunctionSet.SUBTRACT)
            .put(FunctionSet.SUBTRACT, FunctionSet.ADD)
            .put(FunctionSet.DIVIDE, FunctionSet.MULTIPLY)
            .put(FunctionSet.DAYS_ADD, FunctionSet.DAYS_SUB)
            .put(FunctionSet.DAYS_SUB, FunctionSet.DAYS_ADD)
            .put(FunctionSet.ADDDATE, FunctionSet.SUBDATE)
            .put(FunctionSet.SUBDATE, FunctionSet.ADDDATE)
            .put(FunctionSet.DATE_ADD, FunctionSet.DATE_SUB)
            .put(FunctionSet.DATE_SUB, FunctionSet.DATE_ADD)
            .build();

    private static final Set<String> DAY_SHIFT_FUNCTIONS = ImmutableSet.of(FunctionSet.DAYS_ADD, FunctionSet.DAYS_SUB,
            FunctionSet.ADDDATE, FunctionSet.SUBDATE, FunctionSet.DATE_ADD, FunctionSet.DATE_SUB);

    private static final Map<String, String> RIGHT_COMMUTATIVE_MAP = ImmutableMap.<String, String>builder()
            .put(FunctionSet.ADD, FunctionSet.SUBTRACT)
            .put(FunctionSet.SUBTRACT, FunctionSet.SUBTRACT)
            .build();

    @Override
    public ScalarOperator visitBinaryPredicate(BinaryPredicateOperator predicate,
                                               ScalarOperatorRewriteContext context) {
        // Has been normalize, variable must be right
        if (!predicate.getChild(1).isConstant() || !OperatorType.CALL.equals(predicate.getChild(0).getOpType())) {
            return predicate;
        }

        // Only handle expression like `Variable * Constant = Constant`
        CallOperator call = (CallOperator) predicate.getChild(0);
        if (call.getChildren().size() != 2 || null == call.getFunction() ||
                call.getFunction().getReturnType().isDecimalOfAnyVersion()) {
            return predicate;
        }

        ScalarOperator s1 = call.getChild(0);
        ScalarOperator s2 = call.getChild(1);
        ScalarOperator result = predicate.getChild(1);
        String functionName = call.getFunction().getFunctionName().toString();

        if (s1.isVariable() && s2.isConstant()) {
            if (!LEFT_COMMUTATIVE_MAP.containsKey(functionName)) {
                return predicate;
            }
            if (s2.isConstantNull() && predicate.getBinaryType() == BinaryType.EQ_FOR_NULL) {
                return predicate;
            }
            // x / 0 is NULL for every x, so it can't become x = r * 0
            if (FunctionSet.DIVIDE.equalsIgnoreCase(functionName) && isZeroLiteral(s2)) {
                return predicate;
            }
            String fnName = LEFT_COMMUTATIVE_MAP.get(functionName);
            Function fn = findArithmeticFunction(call, fnName);
            CallOperator n = new CallOperator(fnName, fn.getReturnType(), Lists.newArrayList(result, s2), fn);
            // The shifted constant is NULL outside [0000-01-01, 9999-12-31], which would reject every row:
            // days_sub(c, 1) <= '9999-12-31' must not become c <= NULL
            if (DAY_SHIFT_FUNCTIONS.contains(fnName) && !result.isConstantNull() && !s2.isConstantNull()
                    && ScalarOperatorEvaluator.INSTANCE.evaluation(n) instanceof ConstantOperator shifted
                    && shifted.isNull()) {
                return predicate;
            }
            if (overflows(n)) {
                return predicate;
            }
            // Negative numbers need to be swapped binary children
            if (FunctionSet.MULTIPLY.equalsIgnoreCase(fnName) && predicate.getBinaryType().isRange()) {
                if (s2.isConstantRef()) {
                    return s2.toString().startsWith("-") ?
                            new BinaryPredicateOperator(predicate.getBinaryType(), n, s1) :
                            new BinaryPredicateOperator(predicate.getBinaryType(), s1, n);
                } else {
                    // can't sure is negative number
                    return predicate;
                }
            }
            return new BinaryPredicateOperator(predicate.getBinaryType(), s1, n);
        } else if (s1.isConstant() && s2.isVariable()) {
            if (!RIGHT_COMMUTATIVE_MAP.containsKey(functionName)) {
                return predicate;
            }
            if (s1.isConstantNull() && predicate.getBinaryType() == BinaryType.EQ_FOR_NULL) {
                return predicate;
            }
            String fnName = RIGHT_COMMUTATIVE_MAP.get(functionName);
            Function fn = findArithmeticFunction(call, fnName);

            if (fnName.equalsIgnoreCase(call.getFunction().getFunctionName().toString())) {
                CallOperator n = new CallOperator(fnName, call.getType(), Lists.newArrayList(s1, result), fn);
                if (overflows(n)) {
                    return predicate;
                }
                return new BinaryPredicateOperator(predicate.getBinaryType(), n, s2);
            } else {
                CallOperator n = new CallOperator(fnName, call.getType(), Lists.newArrayList(result, s1), fn);
                if (overflows(n)) {
                    return predicate;
                }
                return new BinaryPredicateOperator(predicate.getBinaryType(), s2, n);
            }
        }

        return predicate;
    }

    // The BE wraps an integer around on overflow: v - 1 < 9223372036854775807 must not become
    // v < 9223372036854775807 + 1, which rejects every row
    private static boolean overflows(CallOperator shifted) {
        String fnName = shifted.getFnName();
        boolean isAdd = FunctionSet.ADD.equalsIgnoreCase(fnName);
        if ((!isAdd && !FunctionSet.SUBTRACT.equalsIgnoreCase(fnName)) || !shifted.getType().isFixedPointType()) {
            return false;
        }
        Optional<BigInteger> lhs = integerLiteral(shifted.getChild(0));
        Optional<BigInteger> rhs = integerLiteral(shifted.getChild(1));
        if (lhs.isEmpty() || rhs.isEmpty()) {
            return false;
        }
        BigInteger value = isAdd ? lhs.get().add(rhs.get()) : lhs.get().subtract(rhs.get());
        // bitLength() leaves the sign bit out
        return value.bitLength() >= shifted.getType().getTypeSize() * Byte.SIZE;
    }

    private static Optional<BigInteger> integerLiteral(ScalarOperator operator) {
        if (!operator.isConstantRef() || operator.isConstantNull() || !operator.getType().isFixedPointType()) {
            return Optional.empty();
        }
        return ((ConstantOperator) operator).castTo(IntegerType.LARGEINT).map(ConstantOperator::getLargeInt);
    }

    private static boolean isZeroLiteral(ScalarOperator operator) {
        if (!operator.isConstantRef() || operator.isConstantNull()) {
            return false;
        }
        ConstantOperator constant = (ConstantOperator) operator;
        // primitive comparison, so -0.0 counts as zero too
        if (constant.getType().isDouble()) {
            return constant.getDouble() == 0.0;
        }
        if (constant.getType().isFloat()) {
            return constant.getFloat() == 0.0f;
        }
        return constant.isZero();
    }
}
