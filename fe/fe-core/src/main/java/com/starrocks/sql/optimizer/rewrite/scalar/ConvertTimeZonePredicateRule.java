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

import com.google.common.collect.Lists;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.sql.optimizer.operator.OperatorType;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.ScalarOperatorRewriteContext;

import java.time.DateTimeException;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.time.zone.ZoneRules;
import java.util.List;

/**
 * e.g.
 * select * from t where convert_tz(__time, '+08:00', '+09:00') > '2025-11-21 10:00:00'
 * ->
 * select * from t where __time > convert_tz('2025-11-21 10:00:00', '+09:00', '+08:00')
 *
 * <p>The rewrite folds the offset between the two time zones into a single constant, so it is only
 * valid when that offset does not depend on the value of the row. Zones observing daylight saving
 * time have a value dependent offset, and are therefore left untouched.
 */
public class ConvertTimeZonePredicateRule extends TopDownScalarOperatorRewriteRule {

    private static final long STABILITY_PROBE_DAYS = 730;
    private static final long PROBE_STEP_DAYS = 30;

    @Override
    public ScalarOperator visitBinaryPredicate(BinaryPredicateOperator predicate,
                                               ScalarOperatorRewriteContext context) {
        if (!predicate.getChild(1).isConstant()
                || !OperatorType.CALL.equals(predicate.getChild(0).getOpType())) {
            return predicate;
        }

        CallOperator call = (CallOperator) predicate.getChild(0);
        if (!call.getFnName().equals(FunctionSet.CONVERT_TZ) || call.getChildren().size() != 3) {
            return predicate;
        }
        ScalarOperator fromTimeZone = call.getChild(1);
        ScalarOperator toTimeZone = call.getChild(2);
        if (!fromTimeZone.isConstant() || !toTimeZone.isConstant()) {
            return predicate;
        }
        if (!isOffsetStable((ConstantOperator) fromTimeZone) || !isOffsetStable((ConstantOperator) toTimeZone)) {
            return predicate;
        }

        ScalarOperator column = call.getChild(0);
        ScalarOperator constant = predicate.getChild(1);

        List<ScalarOperator> newArgs = Lists.newArrayList(constant, toTimeZone, fromTimeZone);
        CallOperator newCall =
                new CallOperator(FunctionSet.CONVERT_TZ, call.getType(), newArgs, call.getFunction());

        return new BinaryPredicateOperator(predicate.getBinaryType(), column, newCall);
    }

    /**
     * Returns whether the offset of the given time zone is stable over time, i.e. whether it can be
     * treated as a constant shift. This mirrors the DST-free zone set the backend uses to build its
     * precomputed offset cache (see be/src/util/timezone.dat). A zone qualifies when
     * <ul>
     *     <li>it has no recurring daylight saving rules, and</li>
     *     <li>its offset is constant over a window around the current time, which rejects zones that
     *     shift on an irregular schedule. Africa/Casablanca for instance has no recurring rule yet
     *     falls back to UTC+0 during Ramadan.</li>
     * </ul>
     * Fixed offset formats such as {@code +08:00} or {@code GMT+08:00} always qualify.
     */
    private static boolean isOffsetStable(ConstantOperator timeZone) {
        if (timeZone.isNull() || !timeZone.getType().isStringType()) {
            return false;
        }
        try {
            ZoneRules rules = ZoneId.of(timeZone.getVarchar()).getRules();
            if (!rules.getTransitionRules().isEmpty()) {
                return false;
            }
            // Probe two years back and two years ahead: irregular transitions such as the Ramadan
            // switch of Africa/Casablanca are only encoded as plain transitions, never as a rule.
            Instant start = Instant.now().minus(STABILITY_PROBE_DAYS, ChronoUnit.DAYS);
            ZoneOffset reference = rules.getOffset(start);
            for (long day = PROBE_STEP_DAYS; day <= 2 * STABILITY_PROBE_DAYS; day += PROBE_STEP_DAYS) {
                if (!rules.getOffset(start.plus(day, ChronoUnit.DAYS)).equals(reference)) {
                    return false;
                }
            }
            return true;
        } catch (DateTimeException e) {
            // Unknown or ambiguous zone id (e.g. the short id "CST"): play it safe and skip the rewrite.
            return false;
        }
    }
}
