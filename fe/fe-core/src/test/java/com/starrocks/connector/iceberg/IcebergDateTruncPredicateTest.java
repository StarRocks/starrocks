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

package com.starrocks.connector.iceberg;

import com.starrocks.catalog.FunctionSet;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.type.DateType;
import com.starrocks.type.VarcharType;
import mockit.Mock;
import mockit.MockUp;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.expressions.Evaluator;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.TimeZone;

public class IcebergDateTruncPredicateTest {
    private static final ColumnRefOperator TS = new ColumnRefOperator(1, DateType.DATETIME, "ts", true);
    private static final Schema TIMESTAMP_SCHEMA = new Schema(
            Types.NestedField.optional(1, "ts", Types.TimestampType.withoutZone()));
    private static final Schema TIMESTAMPTZ_SCHEMA = new Schema(
            Types.NestedField.optional(1, "ts", Types.TimestampType.withZone()));
    private final ScalarOperatorToIcebergExpr converter = new ScalarOperatorToIcebergExpr();

    @Test
    public void testTimestampDayRangeAndMicrosecondBoundaries() {
        withSessionZone("Asia/Shanghai", () -> {
            LocalDateTime day = LocalDateTime.of(2026, 10, 28, 0, 0);
            ScalarOperator predicate = dayPredicate(TS, "day", day);
            Expression expression = convert(predicate, TIMESTAMP_SCHEMA);
            // A timestamp without zone must not depend on the session time zone.
            assertDayRange(expression, TIMESTAMP_SCHEMA, day, ZoneOffset.UTC);
            // The range only prunes files; metadata-only deletion must keep the original row predicate.
            Assertions.assertNull(converter.convertStrict(List.of(predicate),
                    new ScalarOperatorToIcebergExpr.IcebergContext(TIMESTAMP_SCHEMA.asStruct())));
        });
    }

    @Test
    public void testMissingSessionKeepsTimestampWithZoneResidual() {
        // A fixed server-default zone cannot stand in for the missing query session's zone.
        new MockUp<TimeUtils>() {
            @Mock
            public TimeZone getTimeZone() {
                return TimeZone.getTimeZone("UTC");
            }
        };
        ConnectContext previous = ConnectContext.get();
        ConnectContext.remove();
        try {
            LocalDateTime day = LocalDateTime.of(2026, 10, 28, 0, 0);
            assertResidual(dayPredicate(TS, "day", day), TIMESTAMPTZ_SCHEMA);
            // Timestamps without a zone are interpreted in UTC and do not need a query session.
            assertDayRange(convert(dayPredicate(TS, "day", day), TIMESTAMP_SCHEMA),
                    TIMESTAMP_SCHEMA, day, ZoneOffset.UTC);
        } finally {
            if (previous == null) {
                ConnectContext.remove();
            } else {
                previous.setThreadLocalInfo();
            }
        }
    }

    @Test
    public void testTimestampWithZoneUsesSessionTimeZone() {
        for (String zone : List.of("UTC", "+05:30", "+08:00")) {
            withSessionZone(zone, () -> {
                LocalDateTime day = LocalDateTime.of(2026, 10, 28, 0, 0);
                assertDayRange(convert(dayPredicate(TS, "DAY", day), TIMESTAMPTZ_SCHEMA),
                        TIMESTAMPTZ_SCHEMA, day, ZoneId.of(zone));
            });
        }
    }

    @Test
    public void testTimestampWithZoneDaylightSavingTransitionsRemainResidual() {
        ZoneId zone = ZoneId.of("America/Los_Angeles");
        withSessionZone(zone.getId(), () -> {
            for (LocalDateTime day : List.of(LocalDateTime.of(2026, 3, 8, 0, 0),
                    LocalDateTime.of(2026, 11, 1, 0, 0))) {
                // The FE cannot tell whether a BE uses the current fixed offset (fast Parquet mode)
                // or the date's true offset. Keep both 23-hour and 25-hour days residual.
                assertResidual(dayPredicate(TS, "day", day), TIMESTAMPTZ_SCHEMA);
            }
        });
    }

    @Test
    public void testTimestampRangeOutsideNanosecondEpochRange() {
        for (LocalDateTime day : List.of(LocalDateTime.of(1600, 1, 1, 0, 0),
                LocalDateTime.of(9999, 12, 30, 0, 0))) {
            assertDayRange(convert(dayPredicate(TS, "day", day), TIMESTAMP_SCHEMA),
                    TIMESTAMP_SCHEMA, day, ZoneOffset.UTC);
        }
    }

    @Test
    public void testNullAndNonMidnightConstantsRemainResidual() {
        ScalarOperator call = dateTrunc(TS, "day");
        assertResidual(new BinaryPredicateOperator(BinaryType.EQ, call, ConstantOperator.createNull(DateType.DATETIME)),
                TIMESTAMP_SCHEMA);
        assertResidual(new BinaryPredicateOperator(BinaryType.EQ, call,
                ConstantOperator.createDatetime(LocalDateTime.of(2026, 10, 28, 0, 0, 1))), TIMESTAMP_SCHEMA);
        assertResidual(new BinaryPredicateOperator(BinaryType.EQ, call,
                ConstantOperator.createDatetime(LocalDateTime.of(2026, 10, 28, 0, 0, 0, 1000))), TIMESTAMP_SCHEMA);
        assertResidual(new BinaryPredicateOperator(BinaryType.EQ, call, ConstantOperator.createVarchar("2026-10-28")),
                TIMESTAMP_SCHEMA);
    }

    @Test
    public void testOtherUnitsComparisonsAndCastsRemainResidual() {
        LocalDateTime day = LocalDateTime.of(2026, 10, 28, 0, 0);
        assertResidual(dayPredicate(TS, "month", day), TIMESTAMP_SCHEMA);
        for (BinaryType type : List.of(BinaryType.NE, BinaryType.GE, BinaryType.GT, BinaryType.LE, BinaryType.LT)) {
            assertResidual(new BinaryPredicateOperator(type, dateTrunc(TS, "day"),
                    ConstantOperator.createDatetime(day)), TIMESTAMP_SCHEMA);
        }
        ColumnRefOperator text = new ColumnRefOperator(2, VarcharType.VARCHAR, "text", true);
        Schema textSchema = new Schema(Types.NestedField.optional(2, "text", Types.StringType.get()));
        assertResidual(dayPredicate(new CastOperator(DateType.DATETIME, text), "day", day), textSchema);
        assertResidual(dayPredicate(new CastOperator(DateType.DATETIME, new CastOperator(DateType.DATE, TS)),
                "day", day), TIMESTAMP_SCHEMA);
        assertResidual(dayPredicate(TS, "day", day),
                new Schema(Types.NestedField.optional(1, "ts", Types.DateType.get())));
    }

    @Test
    public void testMidnightTimeZoneTransitionsRemainResidual() {
        // Midnight is nonexistent in Sao Paulo on this day; avoid depending on ambiguity-resolution rules.
        withSessionZone("America/Sao_Paulo", () -> assertResidual(
                dayPredicate(TS, "day", LocalDateTime.of(2018, 11, 4, 0, 0)), TIMESTAMPTZ_SCHEMA));
        // Midnight occurs twice in Havana on this day.
        withSessionZone("America/Havana", () -> assertResidual(
                dayPredicate(TS, "day", LocalDateTime.of(2020, 11, 1, 0, 0)), TIMESTAMPTZ_SCHEMA));
    }

    @Test
    public void testConjunctionDisjunctionAndNot() {
        LocalDateTime firstDay = LocalDateTime.of(2026, 10, 28, 0, 0);
        ScalarOperator first = dayPredicate(TS, "day", firstDay);
        ScalarOperator second = dayPredicate(TS, "day", firstDay.plusDays(1));
        for (CompoundPredicateOperator.CompoundType type : List.of(CompoundPredicateOperator.CompoundType.AND,
                CompoundPredicateOperator.CompoundType.OR)) {
            Expression left = convert(first, TIMESTAMP_SCHEMA);
            Expression right = convert(second, TIMESTAMP_SCHEMA);
            Expression expected = type == CompoundPredicateOperator.CompoundType.AND
                    ? Expressions.and(left, right) : Expressions.or(left, right);
            Expression actual = convert(new CompoundPredicateOperator(type, first, second), TIMESTAMP_SCHEMA);
            Assertions.assertEquals(expected.toString(), actual.toString());
        }
        // Keep NOT residual rather than interpreting SQL UNKNOWN as a match in Iceberg's two-valued logic.
        assertResidual(new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.NOT, first), TIMESTAMP_SCHEMA);
    }

    private static ScalarOperator dateTrunc(ScalarOperator column, String unit) {
        return new CallOperator(FunctionSet.DATE_TRUNC, DateType.DATETIME,
                List.of(ConstantOperator.createVarchar(unit), column));
    }

    private static ScalarOperator dayPredicate(ScalarOperator column, String unit, LocalDateTime value) {
        return new BinaryPredicateOperator(BinaryType.EQ, dateTrunc(column, unit), ConstantOperator.createDatetime(value));
    }

    private Expression convert(ScalarOperator predicate, Schema schema) {
        return converter.convert(List.of(predicate), new ScalarOperatorToIcebergExpr.IcebergContext(schema.asStruct()));
    }

    private void assertResidual(ScalarOperator predicate, Schema schema) {
        Assertions.assertEquals(Expression.Operation.TRUE, convert(predicate, schema).op());
        Assertions.assertNull(converter.convertStrict(List.of(predicate),
                new ScalarOperatorToIcebergExpr.IcebergContext(schema.asStruct())));
    }

    private void assertDayRange(Expression expression, Schema schema, LocalDateTime day, ZoneId zone) {
        long lower = micros(day, zone);
        long upper = micros(day.plusDays(1), zone);
        Expression expected = Expressions.and(Expressions.greaterThanOrEqual("ts", lower), Expressions.lessThan("ts", upper));
        Assertions.assertEquals(expected.toString(), expression.toString());
        Evaluator evaluator = new Evaluator(schema.asStruct(), expression);
        Assertions.assertFalse(evaluator.eval(row(lower - 1)));
        Assertions.assertTrue(evaluator.eval(row(lower)));
        Assertions.assertTrue(evaluator.eval(row(upper - 1)));
        Assertions.assertFalse(evaluator.eval(row(upper)));
        Assertions.assertFalse(evaluator.eval(row(null)));
    }

    private static long micros(LocalDateTime value, ZoneId zone) {
        return Math.addExact(Math.multiplyExact(value.atZone(zone).toEpochSecond(), 1_000_000L), value.getNano() / 1000);
    }

    private static StructLike row(Long value) {
        return new StructLike() {
            @Override
            public int size() {
                return 1;
            }

            @Override
            public <T> T get(int pos, Class<T> javaClass) {
                return javaClass.cast(value);
            }

            @Override
            public <T> void set(int pos, T v) {
                throw new UnsupportedOperationException();
            }
        };
    }

    private static void withSessionZone(String zone, Runnable action) {
        ConnectContext previous = ConnectContext.get();
        ConnectContext context = new ConnectContext();
        context.getSessionVariable().setTimeZone(zone);
        context.setThreadLocalInfo();
        try {
            action.run();
        } finally {
            if (previous == null) {
                ConnectContext.remove();
            } else {
                previous.setThreadLocalInfo();
            }
        }
    }
}
