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
package com.starrocks.sql.optimizer.rule.transformation.materialization.equivalent;

import com.google.common.collect.ImmutableSet;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.ScalarOperatorFunctions;

import java.util.Set;

import static com.starrocks.sql.common.TimeUnitUtils.DATE_TRUNC_SUPPORTED_TIME_MAP;
import static com.starrocks.sql.common.TimeUnitUtils.WEEK;

public class DateTruncEquivalent extends IPredicateRewriteEquivalent {
    public static final DateTruncEquivalent INSTANCE = new DateTruncEquivalent();

    public DateTruncEquivalent() {}

    /**
     * TODO: we can support this later.
     * Change date_trunc('month', dt) to col = '2023-12-01' will get a wrong result.
     * MV       : select date_trunc('day', dt) as dt from t
     * Query1   : select date_trunc('month, dt) from t dt = '2023-11-01'
     * -- cannot be rewritten, rewrite  result will be wrong
     * Rewritten: select date_trunc('month, dt) from t where date_trunc('month', dt) = '2023-11-01'
     *
     * Query2   : select date_trunc('month, dt) from t where dt between '2023-11-01' and '2023-12-01'
     * -- cannot be rewritten, dt='2023-12-01' doesn't match with date_trunc('month', dt)= '2023-11-01'
     * Rewritten : select date_trunc('month, dt) from t where date_trunc('month', dt) between '2023-11-01' and '2023-12-01'
     */
    private static Set<BinaryType> SUPPORTED_BINARY_TYPES = ImmutableSet.of(
            BinaryType.GE,
            BinaryType.GT,
            BinaryType.LT
    );

    public static boolean isSupportedBinaryType(BinaryType binaryType) {
        return SUPPORTED_BINARY_TYPES.contains(binaryType);
    }

    @Override
    public boolean isEquivalent(ScalarOperator op1, ConstantOperator op2) {
        if (!(op1 instanceof CallOperator)) {
            return false;
        }
        CallOperator func = (CallOperator) op1;
        if (!checkDateTrucFunc(func)) {
            return false;
        }
        if (!(op1.getChild(0) instanceof ConstantOperator)) {
            return false;
        }
        ConstantOperator sliced = ScalarOperatorFunctions.dateTrunc(
                ((ConstantOperator) op1.getChild(0)),
                op2);
        return sliced.equals(op2);
    }

    private boolean checkDateTrucFunc(CallOperator func) {
        if (!func.getFnName().equals(FunctionSet.DATE_TRUNC)) {
            return false;
        }
        // only can rewrite dt = date_trunc('day', col) to dt = date(col)
        if (!func.getChild(0).isConstant()) {
            return false;
        }
        if (!func.getChild(1).isColumnRef()) {
            return false;
        }
        return true;
    }

    @Override
    public RewriteEquivalentContext prepare(ScalarOperator input) {
        if (input == null || !(input instanceof CallOperator)) {
            return null;
        }
        CallOperator func = (CallOperator) input;
        if (!checkDateTrucFunc(func)) {
            return null;
        }
        return new RewriteEquivalentContext(func.getChild(1), input);
    }

    @Override
    public ScalarOperator rewrite(RewriteEquivalentContext eqContext,
                                  EquivalentShuttleContext shuttleContext,
                                  ColumnRefOperator replace,
                                  ScalarOperator newInput) {
        if (newInput instanceof BinaryPredicateOperator) {
            ScalarOperator left = newInput.getChild(0);
            ScalarOperator right = newInput.getChild(1);

            if (!right.isConstantRef() || !left.equals(eqContext.getEquivalent())) {
                return null;
            }
            BinaryPredicateOperator predicate = (BinaryPredicateOperator) newInput.clone();
            // ds >= '2020-01-01' and ds <= '2020-01-31' => ds >= '2020-01-01' and ds < '2020-02-01'
            if (left.getType().isDate() && predicate.getBinaryType() == BinaryType.LE && right.getType().isDate()) {
                ConstantOperator nextDay =
                        ScalarOperatorFunctions.daysAdd((ConstantOperator) right, ConstantOperator.createInt(1));
                if (nextDay.isNull()) {
                    return null;
                }
                predicate.setBinaryType(BinaryType.LT);
                // days_add returns a DATETIME. Keep the bound a DATE like the column: in a projection, e.g.
                // min(dt BETWEEN ...), no implicit cast is added afterwards and a DATE column compared with a
                // DATETIME constant evaluates wrongly (RB-1416).
                right = ConstantOperator.createDate(nextDay.getDatetime());
                predicate.setChild(1, right);
            }
            if (!isEquivalent(eqContext.getInput(), (ConstantOperator) right)) {
                return null;
            }
            if (!isSupportedBinaryType(predicate.getBinaryType())) {
                return null;
            }
            predicate.setChild(0, replace);
            return predicate;
        } else if (newInput instanceof CallOperator) {
            // only in rollup aggregate, `date_trunc('day', dt) as dt` can be rewritten to `date_trunc('month', dt)`
            if (!shuttleContext.isRollup()) {
                return null;
            }
            CallOperator newCall = (CallOperator) newInput;
            if (!checkDateTrucFunc(newCall)) {
                return null;
            }
            CallOperator oldCall = (CallOperator) eqContext.getInput();
            ConstantOperator oldChild0 = (ConstantOperator) oldCall.getChild(0);
            // ensure col ref is the same in date_trunc
            if (!newCall.getChild(1).equals(oldCall.getChild(1))) {
                return null;
            }
            ConstantOperator newChild0 = (ConstantOperator) newCall.getChild(0);
            if (!DATE_TRUNC_SUPPORTED_TIME_MAP.containsKey(oldChild0.getVarchar()) ||
                    !DATE_TRUNC_SUPPORTED_TIME_MAP.containsKey(newChild0.getVarchar())) {
                // only can rewrite date_trunc('day', col) to date_trunc('month', col)
                return null;
            }
            int oldTimeUnit = DATE_TRUNC_SUPPORTED_TIME_MAP.get(oldChild0.getVarchar());
            int newTimeUnit = DATE_TRUNC_SUPPORTED_TIME_MAP.get(newChild0.getVarchar());
            if (oldTimeUnit > newTimeUnit) {
                return null;
            }
            // 'week' buckets do not nest inside larger calendar units: a week that straddles a
            // month/quarter/year boundary is split across two of them, so a week-grain value
            // cannot be rolled up to a coarser unit without mis-bucketing those rows.
            // DATE_TRUNC_SUPPORTED_TIME_MAP ranks WEEK(5) between DAY(4) and MONTH(6), which
            // would otherwise admit this invalid rollup (the sibling TIME_MAP omits week for the
            // same reason). Finer-than-week units (day/hour/...) do nest inside a week, so
            // day->week etc. stay allowed; only week rolled up to a different unit is rejected.
            if (WEEK.equalsIgnoreCase(oldChild0.getVarchar()) && oldTimeUnit != newTimeUnit) {
                return null;
            }
            CallOperator rewritten = (CallOperator) newCall.clone();
            rewritten.setChild(1, replace);
            return rewritten;
        }
        return null;
    }
}
