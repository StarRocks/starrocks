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

import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.scalar.FoldConstantsRule;
import com.starrocks.type.DateType;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.expressions.Evaluator;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.InclusiveMetricsEvaluator;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;

public class IcebergTimestampCastPredicateTest {
    private static final ColumnRefOperator TS = new ColumnRefOperator(1, DateType.DATETIME, "ts", true);
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.optional(1, "ts", Types.TimestampType.withoutZone()));
    private final FoldConstantsRule fold = new FoldConstantsRule();
    private final ScalarOperatorToIcebergExpr converter = new ScalarOperatorToIcebergExpr();

    @Test
    public void testSpaceSeparatedOffsetBoundsReachIceberg() {
        for (String offset : List.of("+00:00", "+05:30", "-07:00")) {
            LocalDateTime lower = LocalDateTime.of(2026, 10, 20, 8, 42, 44, 205260000);
            LocalDateTime upper = lower.plusDays(14);
            long lowerMicros = micros(lower);
            long upperMicros = micros(upper);
            ScalarOperator lowerValue = foldedTimestamp("2026-10-20 08:42:44.205260" + offset);
            ScalarOperator upperValue = foldedTimestamp("2026-11-03 08:42:44.205260" + offset);
            Assertions.assertEquals(ConstantOperator.createDatetime(lower), lowerValue);
            Assertions.assertEquals(ConstantOperator.createDatetime(upper), upperValue);
            Expression actual = converter.convert(List.of(
                    new BinaryPredicateOperator(BinaryType.GE, TS, lowerValue),
                    new BinaryPredicateOperator(BinaryType.LE, TS, upperValue)),
                    new ScalarOperatorToIcebergExpr.IcebergContext(SCHEMA.asStruct()));
            Expression expected = Expressions.and(Expressions.greaterThanOrEqual("ts", lowerMicros),
                    Expressions.lessThanOrEqual("ts", upperMicros));
            Assertions.assertEquals(expected.toString(), actual.toString(), offset);
            Evaluator evaluator = new Evaluator(SCHEMA.asStruct(), actual);
            Assertions.assertFalse(evaluator.eval(row(lowerMicros - 1)), offset);
            Assertions.assertTrue(evaluator.eval(row(lowerMicros)), offset);
            Assertions.assertTrue(evaluator.eval(row(upperMicros)), offset);
            Assertions.assertFalse(evaluator.eval(row(upperMicros + 1)), offset);
        }
    }

    @Test
    public void testUnsupportedTimestampCastRemainsResidual() {
        for (String value : List.of("2026-02-30 08:42:44.205260+00:00",
                "+02026-10-20 08:42:44.205260+00:00",
                "2026-10-20 08:42:44.205260+19:00", "2026-10-20 08:42:44.205260+00:00junk",
                "2026-10-20 08:42:44.2052601+00:00")) {
            CastOperator cast = new CastOperator(DateType.DATETIME, ConstantOperator.createVarchar(value));
            ScalarOperator result = fold.apply(cast, null);
            Assertions.assertEquals(cast, result, value);
            Expression actual = converter.convert(List.of(new BinaryPredicateOperator(BinaryType.GE, TS, result)),
                    new ScalarOperatorToIcebergExpr.IcebergContext(SCHEMA.asStruct()));
            Assertions.assertEquals(Expression.Operation.TRUE, actual.op(), value);
        }
    }

    @Test
    public void testFoldedBoundsPruneUnpartitionedDataFiles() {
        for (String sessionZone : List.of("UTC", "+05:30")) {
            withSessionZone(sessionZone, () -> {
                for (Types.TimestampType type : List.of(Types.TimestampType.withoutZone(),
                        Types.TimestampType.withZone())) {
                    Schema schema = new Schema(Types.NestedField.optional(1, "ts", type));
                    ZoneId zone = type.shouldAdjustToUTC() ? ZoneId.of(sessionZone) : ZoneOffset.UTC;
                    LocalDateTime lower = LocalDateTime.of(2026, 10, 20, 8, 42, 44, 205260000);
                    long lowerMicros = lower.atZone(zone).toEpochSecond() * 1_000_000L + lower.getNano() / 1000;
                    long upperMicros = lowerMicros + 14L * 24 * 60 * 60 * 1_000_000;
                    DataFile before = dataFile("before", type, lowerMicros - 10, lowerMicros - 1);
                    DataFile after = dataFile("after", type, upperMicros + 1, upperMicros + 10);
                    DataFile atLower = dataFile("at-lower", type, lowerMicros, lowerMicros);
                    DataFile atUpper = dataFile("at-upper", type, upperMicros, upperMicros);
                    DataFile withoutStats = DataFiles.builder(PartitionSpec.unpartitioned())
                            .withPath("/without-stats.parquet").withFormat(FileFormat.PARQUET)
                            .withFileSizeInBytes(1024).withRecordCount(10).build();
                    for (String offset : List.of("+00:00", "+05:30", "-07:00")) {
                        CastOperator lowerCast = timestampCast("2026-10-20 08:42:44.205260" + offset);
                        CastOperator upperCast = timestampCast("2026-11-03 08:42:44.205260" + offset);
                        ScalarOperatorToIcebergExpr.IcebergContext context =
                                new ScalarOperatorToIcebergExpr.IcebergContext(schema.asStruct());
                        // Before folding, the residual CAST cannot reach the SDK and every file is retained.
                        Expression residual = converter.convert(List.of(
                                new BinaryPredicateOperator(BinaryType.GE, TS, lowerCast),
                                new BinaryPredicateOperator(BinaryType.LE, TS, upperCast)), context);
                        Assertions.assertEquals(Expression.Operation.TRUE, residual.op());
                        Assertions.assertTrue(new InclusiveMetricsEvaluator(schema, residual).eval(before));
                        Expression pushed = converter.convert(List.of(
                                new BinaryPredicateOperator(BinaryType.GE, TS, fold.apply(lowerCast, null)),
                                new BinaryPredicateOperator(BinaryType.LE, TS, fold.apply(upperCast, null))), context);
                        InclusiveMetricsEvaluator evaluator = new InclusiveMetricsEvaluator(schema, pushed);
                        Assertions.assertFalse(evaluator.eval(before), pushed.toString());
                        Assertions.assertFalse(evaluator.eval(after), pushed.toString());
                        Assertions.assertTrue(evaluator.eval(atLower), pushed.toString());
                        Assertions.assertTrue(evaluator.eval(atUpper), pushed.toString());
                        Assertions.assertTrue(evaluator.eval(withoutStats), pushed.toString());
                    }
                }
            });
        }
    }

    private ScalarOperator foldedTimestamp(String value) {
        return fold.apply(timestampCast(value), null);
    }

    private static CastOperator timestampCast(String value) {
        return new CastOperator(DateType.DATETIME, ConstantOperator.createVarchar(value));
    }

    private static DataFile dataFile(String name, Types.TimestampType type, long lower, long upper) {
        return DataFiles.builder(PartitionSpec.unpartitioned())
                .withPath("/" + name + ".parquet").withFormat(FileFormat.PARQUET).withFileSizeInBytes(1024)
                .withMetrics(new Metrics(10L, null, Map.of(1, 10L), Map.of(1, 0L), null,
                        Map.of(1, Conversions.toByteBuffer(type, lower)), Map.of(1, Conversions.toByteBuffer(type, upper))))
                .build();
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

    private static long micros(LocalDateTime value) {
        return value.toEpochSecond(ZoneOffset.UTC) * 1_000_000L + value.getNano() / 1000;
    }

    private static StructLike row(long value) {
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
}
