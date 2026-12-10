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

import com.starrocks.catalog.Function;
import com.starrocks.catalog.FunctionName;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.connector.iceberg.cost.IcebergMetricsReporter;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.ast.expression.DateLiteral;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.thrift.TFunctionBinaryType;
import com.starrocks.type.DateType;
import com.starrocks.type.FloatType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.VarcharType;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.expressions.Evaluator;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.UnboundPredicate;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

public class IcebergFromUnixTimePredicateTest {
    private static final ColumnRefOperator VERSION = new ColumnRefOperator(1, IntegerType.BIGINT, "version", true);
    private static final Schema SCHEMA = new Schema(Types.NestedField.optional(1, "version", Types.LongType.get()));
    private static final ColumnRefOperator INT_VERSION = new ColumnRefOperator(1, IntegerType.INT, "version", true);
    private static final Schema INT_SCHEMA =
            new Schema(Types.NestedField.optional(1, "version", Types.IntegerType.get()));
    private static final List<BinaryType> OPS =
            List.of(BinaryType.GT, BinaryType.GE, BinaryType.LT, BinaryType.LE, BinaryType.EQ);
    @TempDir
    public File temporary;

    private final ScalarOperatorToIcebergExpr converter = new ScalarOperatorToIcebergExpr();

    @BeforeEach
    public void setUp() {
        new ConnectContext().setThreadLocalInfo();
        ConnectContext.get().getSessionVariable().setTimeZone("UTC");
    }

    @AfterEach
    public void tearDown() {
        ConnectContext.remove();
    }

    @Test
    public void testCustomerWindow() {
        ScalarOperator lower = comparison(BinaryType.GE, fromUnixTime(VERSION), datetime("2026-10-19T00:00:00"));
        ScalarOperator upper = comparison(BinaryType.LT, fromUnixTime(VERSION), datetime("2026-11-18T00:00:00"));
        ScalarOperator predicate = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.AND, lower, upper);
        String residual = predicate.toString();
        Expression actual = convert(predicate);
        Expression expected = Expressions.and(Expressions.greaterThanOrEqual("version", 1792368000L),
                Expressions.lessThan("version", 1794960000L));
        Assertions.assertEquals(expected.toString(), actual.toString());
        Evaluator evaluator = new Evaluator(SCHEMA.asStruct(), actual);
        Assertions.assertFalse(evaluator.eval(row(1792367999L)));
        Assertions.assertTrue(evaluator.eval(row(1792368000L)));
        Assertions.assertTrue(evaluator.eval(row(1794959999L)));
        Assertions.assertFalse(evaluator.eval(row(1794960000L)));
        Assertions.assertFalse(evaluator.eval(row(null)));
        Assertions.assertEquals(residual, predicate.toString());
    }

    @Test
    public void testSecondAndFractionalBoundariesInFixedZones() {
        for (String zone : List.of("UTC", "+05:30", "-05:30", "+08:00")) {
            ConnectContext.get().getSessionVariable().setTimeZone(zone);
            for (int nanos : List.of(0, 1000, 999999000)) {
                for (long seconds : List.of(-1L, 0L, 1L, 1792368000L, (long) Integer.MAX_VALUE,
                        (long) Integer.MAX_VALUE + 1, TimeUtils.MAX_UNIX_TIMESTAMP)) {
                    LocalDateTime boundary = LocalDateTime.ofInstant(Instant.ofEpochSecond(seconds, nanos), ZoneId.of(zone));
                    for (BinaryType op : OPS) {
                        ScalarOperator value = ConstantOperator.createDatetime(boundary);
                        ScalarOperator predicate = comparison(op, fromUnixTime(VERSION), value);
                        Expression expression = convert(predicate);
                        Expression reversed = convert(comparison(op.commutative(), value, fromUnixTime(VERSION)));
                        Assertions.assertEquals(expression.toString(), reversed.toString());
                        if (op == BinaryType.EQ && nanos != 0) {
                            Assertions.assertEquals(Expression.Operation.TRUE, expression.op());
                            continue;
                        }
                        Assertions.assertNotEquals(Expression.Operation.TRUE, expression.op());
                        Evaluator evaluator = new Evaluator(SCHEMA.asStruct(), expression);
                        for (Long epoch : List.of(seconds - 1, seconds, seconds + 1, 0L, TimeUtils.MAX_UNIX_TIMESTAMP,
                                TimeUtils.MAX_UNIX_TIMESTAMP + 1, Long.MIN_VALUE, Long.MAX_VALUE)) {
                            // Independent BE reference: invalid epochs are NULL; valid epochs use the session zone.
                            boolean included = evaluator.eval(row(epoch));
                            if (epoch < 0 || epoch > TimeUtils.MAX_UNIX_TIMESTAMP) {
                                continue;
                            }
                            LocalDateTime output = LocalDateTime.ofInstant(Instant.ofEpochSecond(epoch), ZoneId.of(zone));
                            boolean matches = compare(op, output.compareTo(boundary));
                            Assertions.assertEquals(matches, included,
                                    zone + " " + op + " " + boundary + " epoch=" + epoch);
                        }
                        // Iceberg may retain NULLs in a range superset; the original BE predicate rejects them.
                        evaluator.eval(row(null));
                    }
                }
            }
        }
    }

    @Test
    public void testSubMicrosecondBoundsRemainResidual() {
        for (int nanos : List.of(1, 999, 1001, 999999999)) {
            LocalDateTime boundary = LocalDateTime.of(2026, 11, 18, 0, 0, 0, nanos);
            // The BE receives a DateLiteral with microsecond precision, not the optimizer's raw nanos.
            DateLiteral serialized = new DateLiteral(boundary, DateType.DATETIME);
            Assertions.assertEquals(nanos / 1000, serialized.getMicrosecond());
            for (BinaryType op : OPS) {
                ScalarOperator value = ConstantOperator.createDatetime(boundary);
                assertResidual(comparison(op, fromUnixTime(VERSION), value));
                assertResidual(comparison(op.commutative(), value, fromUnixTime(VERSION)));
            }
        }
    }

    @Test
    public void testNamedZonesWithTransitionsRemainResidual() {
        for (String zone : List.of("America/Los_Angeles", "Europe/London", "Asia/Shanghai", "Asia/Kolkata")) {
            ConnectContext.get().getSessionVariable().setTimeZone(zone);
            for (String boundary : List.of("2026-03-08T02:30:00", "2026-11-01T01:30:00", "2026-11-18T00:00:00")) {
                for (BinaryType op : OPS) {
                    assertResidual(comparison(op, fromUnixTime(VERSION), datetime(boundary)));
                }
            }
        }
    }

    @Test
    public void testUnsupportedOperatorsAndConstantTypes() {
        ScalarOperator operand = fromUnixTime(VERSION);
        for (BinaryType op : List.of(BinaryType.NE, BinaryType.EQ_FOR_NULL)) {
            assertResidual(comparison(op, operand, datetime("2026-11-18T00:00:00")));
        }
        for (ScalarOperator value : List.of(ConstantOperator.createNull(DateType.DATETIME),
                ConstantOperator.createVarchar("2026-11-18 00:00:00"),
                ConstantOperator.createDate(LocalDateTime.of(2026, 11, 18, 0, 0)), ConstantOperator.createBigint(1794960000L))) {
            assertResidual(comparison(BinaryType.GE, operand, value));
        }
    }

    @Test
    public void testOnlySingleArgumentBuiltinAndDatetimeCast() {
        ScalarOperator value = datetime("2026-11-18T00:00:00");
        CallOperator call = call(VERSION);
        assertResidual(comparison(BinaryType.GE, call, value));
        assertResidual(comparison(BinaryType.GE, new CastOperator(DateType.DATE, call), value));
        assertResidual(comparison(BinaryType.GE, new CastOperator(DateType.DATETIME,
                new CastOperator(DateType.DATE, call)), value));
        CallOperator unresolved = new CallOperator(FunctionSet.FROM_UNIXTIME, VarcharType.VARCHAR, List.of(VERSION));
        assertResidual(comparison(BinaryType.GE, new CastOperator(DateType.DATETIME, unresolved), value));
        call.getFunction().setBinaryType(TFunctionBinaryType.SRJAR);
        assertResidual(comparison(BinaryType.GE, new CastOperator(DateType.DATETIME, call), value));
        for (String name : List.of(FunctionSet.FROM_UNIXTIME, FunctionSet.FROM_UNIXTIME_MS, "convert_tz")) {
            CallOperator other = new CallOperator(name, VarcharType.VARCHAR,
                    List.of(VERSION, ConstantOperator.createVarchar("%Y-%m-%d")), call(VERSION).getFunction());
            assertResidual(comparison(BinaryType.GE, new CastOperator(DateType.DATETIME, other), value));
        }
        CallOperator withZone = new CallOperator(FunctionSet.FROM_UNIXTIME, VarcharType.VARCHAR,
                List.of(VERSION, ConstantOperator.createVarchar("%Y-%m-%d"), ConstantOperator.createVarchar("UTC")),
                call(VERSION).getFunction());
        assertResidual(comparison(BinaryType.GE, new CastOperator(DateType.DATETIME, withZone), value));
        CallOperator milliseconds = new CallOperator(FunctionSet.FROM_UNIXTIME_MS, VarcharType.VARCHAR,
                List.of(VERSION), call(VERSION).getFunction());
        assertResidual(comparison(BinaryType.GE, new CastOperator(DateType.DATETIME, milliseconds), value));
    }

    @Test
    public void testInputCastsAndNonLongSchemaRemainResidual() {
        ScalarOperator value = datetime("2026-11-18T00:00:00");
        ColumnRefOperator integer = new ColumnRefOperator(1, IntegerType.INT, "version", true);
        ColumnRefOperator floating = new ColumnRefOperator(1, FloatType.DOUBLE, "version", true);
        for (ScalarOperator input : List.of(integer, floating, new CastOperator(IntegerType.BIGINT, integer),
                new CastOperator(IntegerType.BIGINT, VERSION))) {
            assertResidual(comparison(BinaryType.GE, fromUnixTime(input), value));
        }
        for (org.apache.iceberg.types.Type type : List.of(Types.IntegerType.get(), Types.StringType.get(),
                Types.TimestampType.withZone(), Types.TimestampType.withoutZone(), Types.DateType.get())) {
            Schema schema = new Schema(Types.NestedField.optional(1, "version", type));
            Assertions.assertEquals(Expression.Operation.TRUE, converter.convert(List.of(
                    comparison(BinaryType.GE, fromUnixTime(VERSION), value)),
                    new ScalarOperatorToIcebergExpr.IcebergContext(schema.asStruct())).op());
        }
        Schema missing = new Schema(Types.NestedField.optional(2, "other", Types.LongType.get()));
        Assertions.assertEquals(Expression.Operation.TRUE, converter.convert(List.of(
                comparison(BinaryType.GE, fromUnixTime(VERSION), value)),
                new ScalarOperatorToIcebergExpr.IcebergContext(missing.asStruct())).op());
    }

    @Test
    public void testSessionSwitchStrictAndNotGuards() {
        ScalarOperator predicate = comparison(BinaryType.GE, fromUnixTime(VERSION), datetime("2026-11-18T00:00:00"));
        Assertions.assertNull(converter.convertStrict(List.of(predicate), context()));
        Assertions.assertEquals(Expression.Operation.TRUE, converter.convert(List.of(predicate),
                new ScalarOperatorToIcebergExpr.IcebergContext(SCHEMA.asStruct(), true, false)).op());
        assertResidual(new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.NOT, predicate));
        ConnectContext.get().getSessionVariable().setEnableIcebergFunctionPredicatePruning(false);
        assertResidual(predicate);
        ConnectContext.remove();
        assertResidual(predicate);
    }

    @Test
    public void testAndOrFallbackPreservesUnsupportedBranches() {
        ScalarOperator supported = comparison(BinaryType.GE, fromUnixTime(VERSION), datetime("2026-11-18T00:00:00"));
        ScalarOperator unsupported = comparison(BinaryType.NE, fromUnixTime(VERSION), datetime("2026-11-18T00:00:00"));
        assertResidual(new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR, supported, unsupported));
        Assertions.assertEquals(convert(supported).toString(), convert(new CompoundPredicateOperator(
                CompoundPredicateOperator.CompoundType.AND, supported, unsupported)).toString());
        ScalarOperator earlier = comparison(BinaryType.LT, fromUnixTime(VERSION), datetime("2026-10-19T00:00:00"));
        Assertions.assertEquals(Expressions.or(convert(supported), convert(earlier)).toString(), convert(
                new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR, supported, earlier)).toString());
    }

    @Test
    public void testSdkPlanFilesPrunesAcrossPartitionTransformsAndReportsMetrics() throws Exception {
        ScalarOperator predicate = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.AND,
                comparison(BinaryType.GE, fromUnixTime(VERSION), datetime("2026-10-19T00:00:00")),
                comparison(BinaryType.LT, fromUnixTime(VERSION), datetime("2026-11-18T00:00:00")));
        Expression filter = convert(predicate);
        List<PartitionSpec> specs = List.of(PartitionSpec.unpartitioned(),
                PartitionSpec.builderFor(SCHEMA).identity("version").build(),
                PartitionSpec.builderFor(SCHEMA).truncate("version", 10).build(),
                PartitionSpec.builderFor(SCHEMA).bucket("version", 4).build());
        for (int i = 0; i < specs.size(); i++) {
            PartitionSpec spec = specs.get(i);
            IcebergMetricsReporter reporter = new IcebergMetricsReporter();
            Table table = TestTables.create(new File(temporary, "spec-" + i), temporary.getName() + "-" + i,
                    SCHEMA, spec, SortOrder.unsorted(), 2, reporter);
            AppendFiles append = table.newAppend();
            for (Long epoch : Arrays.asList(-1L, 0L, 1792367999L, 1792368000L, 1794959999L, 1794960000L,
                    TimeUtils.MAX_UNIX_TIMESTAMP, Long.MAX_VALUE, null)) {
                GenericRecord record = GenericRecord.create(SCHEMA);
                record.setField("version", epoch);
                PartitionKey key = new PartitionKey(spec, SCHEMA);
                key.partition(record);
                append.appendFile(DataFiles.builder(spec).withPath("/epoch-" + epoch + ".parquet")
                        .withPartition(key).withFileSizeInBytes(10)
                        .withMetrics(new Metrics(1L, null, Map.of(1, 1L), Map.of(1, epoch == null ? 1L : 0L), null,
                                epoch == null ? Map.of() : Map.of(1, Conversions.toByteBuffer(Types.LongType.get(), epoch)),
                                epoch == null ? Map.of() : Map.of(1, Conversions.toByteBuffer(Types.LongType.get(), epoch))))
                        .build());
            }
            append.commit();
            Assertions.assertEquals(9, plannedPaths(table, Expressions.alwaysTrue()).size());
            Assertions.assertEquals(List.of("/epoch-1792368000.parquet", "/epoch-1794959999.parquet"),
                    plannedPaths(table, filter));
            Assertions.assertEquals(2L, reporter.getScanReport().scanMetrics().resultDataFiles().value());
            // ScanReport sanitizes literals; verify the range and column without exposing those literals.
            String reported = reporter.getScanReport().filter().toString();
            Assertions.assertTrue(reported.contains("version"), reported);
            Assertions.assertTrue(reported.contains(">="), reported);
            Assertions.assertTrue(reported.contains("<"), reported);
            if (spec.isUnpartitioned()) {
                Assertions.assertEquals(7L, reporter.getScanReport().scanMetrics().skippedDataFiles().value());
            }
            ConnectContext.get().getSessionVariable().setEnableIcebergFunctionPredicatePruning(false);
            Assertions.assertEquals(9, plannedPaths(table, convert(predicate)).size());
            ConnectContext.get().getSessionVariable().setEnableIcebergFunctionPredicatePruning(true);
        }
    }

    @Test
    public void testIntColumnCustomerWindow() {
        ScalarOperator predicate = and(
                comparison(BinaryType.GE, fromUnixTime(INT_VERSION), datetime("2026-10-19T00:00:00")),
                comparison(BinaryType.LT, fromUnixTime(INT_VERSION), datetime("2026-11-18T00:00:00")));
        String residual = predicate.toString();
        Expression actual = convert(predicate, INT_SCHEMA);
        Expression expected = Expressions.and(Expressions.greaterThanOrEqual("version", 1792368000),
                Expressions.lessThan("version", 1794960000));
        Assertions.assertEquals(expected.toString(), actual.toString());
        assertIntegerLiterals(actual);
        Evaluator evaluator = new Evaluator(INT_SCHEMA.asStruct(), actual);
        Assertions.assertFalse(evaluator.eval(row(1792367999)));
        Assertions.assertTrue(evaluator.eval(row(1792368000)));
        Assertions.assertTrue(evaluator.eval(row(1794873600)));
        Assertions.assertTrue(evaluator.eval(row(1794959999)));
        Assertions.assertFalse(evaluator.eval(row(1794960000)));
        Assertions.assertFalse(evaluator.eval(row(Integer.MAX_VALUE)));
        Assertions.assertFalse(evaluator.eval(row(null)));
        Assertions.assertEquals(residual, predicate.toString());
    }

    @Test
    public void testIntColumnSecondAndFractionalBoundariesInFixedZones() {
        for (String zone : List.of("UTC", "+05:30", "-05:30", "+08:00")) {
            ConnectContext.get().getSessionVariable().setTimeZone(zone);
            for (int nanos : List.of(0, 1000, 999999000)) {
                for (long seconds : List.of((long) Integer.MIN_VALUE, -1L, 0L, 1L, 1792368000L, 1794873600L,
                        Integer.MAX_VALUE - 1L, (long) Integer.MAX_VALUE)) {
                    LocalDateTime boundary = LocalDateTime.ofInstant(Instant.ofEpochSecond(seconds, nanos), ZoneId.of(zone));
                    for (BinaryType op : OPS) {
                        ScalarOperator value = ConstantOperator.createDatetime(boundary);
                        Expression expression = convert(comparison(op, fromUnixTime(INT_VERSION), value), INT_SCHEMA);
                        Expression reversed = convert(comparison(op.commutative(), value, fromUnixTime(INT_VERSION)),
                                INT_SCHEMA);
                        Assertions.assertEquals(expression.toString(), reversed.toString());
                        if (op == BinaryType.EQ && nanos != 0) {
                            Assertions.assertEquals(Expression.Operation.TRUE, expression.op());
                            continue;
                        }
                        Assertions.assertNotEquals(Expression.Operation.TRUE, expression.op());
                        assertIntegerLiterals(expression);
                        Evaluator evaluator = new Evaluator(INT_SCHEMA.asStruct(), expression);
                        for (long candidate : List.of(seconds - 1, seconds, seconds + 1, -1L, 0L,
                                (long) Integer.MIN_VALUE, (long) Integer.MAX_VALUE)) {
                            if (candidate < Integer.MIN_VALUE || candidate > Integer.MAX_VALUE) {
                                continue;
                            }
                            int epoch = (int) candidate;
                            boolean included = evaluator.eval(row(epoch));
                            // Independent BE reference: negative INT epochs are NULL; the rest use the session zone.
                            if (epoch < 0) {
                                continue;
                            }
                            LocalDateTime output = LocalDateTime.ofInstant(Instant.ofEpochSecond(epoch), ZoneId.of(zone));
                            Assertions.assertEquals(compare(op, output.compareTo(boundary)), included,
                                    zone + " " + op + " " + boundary + " epoch=" + epoch);
                        }
                    }
                }
            }
        }
    }

    @Test
    public void testIntBoundOutsideIntRangeLeavesOnlyThatSideResidual() {
        for (String zone : List.of("UTC", "+05:30", "-05:30")) {
            ConnectContext.get().getSessionVariable().setTimeZone(zone);
            for (long seconds : List.of(Integer.MIN_VALUE - 1L, Integer.MIN_VALUE - 86400L * 365,
                    Integer.MAX_VALUE + 1L, Integer.MAX_VALUE + 86400L * 365)) {
                for (int nanos : List.of(0, 1000, 999999000)) {
                    LocalDateTime boundary = LocalDateTime.ofInstant(Instant.ofEpochSecond(seconds, nanos), ZoneId.of(zone));
                    ScalarOperator value = ConstantOperator.createDatetime(boundary);
                    for (BinaryType op : OPS) {
                        assertResidual(comparison(op, fromUnixTime(INT_VERSION), value), INT_SCHEMA);
                        assertResidual(comparison(op.commutative(), value, fromUnixTime(INT_VERSION)), INT_SCHEMA);
                        if (op != BinaryType.EQ || nanos == 0) {
                            // BIGINT keeps pushing the same bound.
                            Assertions.assertNotEquals(Expression.Operation.TRUE,
                                    convert(comparison(op, fromUnixTime(VERSION), value)).op());
                        }
                    }
                }
            }
        }
        ConnectContext.get().getSessionVariable().setTimeZone("UTC");
        ScalarOperator lower = comparison(BinaryType.GE, fromUnixTime(INT_VERSION), datetime("2026-10-19T00:00:00"));
        ScalarOperator upper = comparison(BinaryType.LT, fromUnixTime(INT_VERSION), datetime("2026-11-18T00:00:00"));
        // Later than 2038-01-19 03:14:07 UTC: only the upper side stays residual.
        ScalarOperator lateUpper = comparison(BinaryType.LT, fromUnixTime(INT_VERSION), datetime("2038-01-19T03:14:08"));
        Assertions.assertEquals(Expressions.greaterThanOrEqual("version", 1792368000).toString(),
                convert(and(lower, lateUpper), INT_SCHEMA).toString());
        // Earlier than 1901-12-13 20:45:52 UTC: only the lower side stays residual.
        ScalarOperator earlyLower = comparison(BinaryType.GE, fromUnixTime(INT_VERSION), datetime("1901-12-13T20:45:51"));
        Assertions.assertEquals(Expressions.lessThan("version", 1794960000).toString(),
                convert(and(earlyLower, upper), INT_SCHEMA).toString());
        assertResidual(and(earlyLower, lateUpper), INT_SCHEMA);
        // The last representable second on each side is still pushed.
        Expression maxBound = convert(comparison(BinaryType.LE, fromUnixTime(INT_VERSION),
                datetime("2038-01-19T03:14:07")), INT_SCHEMA);
        Assertions.assertEquals(Expressions.lessThanOrEqual("version", Integer.MAX_VALUE).toString(), maxBound.toString());
        assertIntegerLiterals(maxBound);
        Expression minBound = convert(comparison(BinaryType.GE, fromUnixTime(INT_VERSION),
                datetime("1901-12-13T20:45:52")), INT_SCHEMA);
        Assertions.assertEquals(Expressions.greaterThanOrEqual("version", Integer.MIN_VALUE).toString(),
                minBound.toString());
        assertIntegerLiterals(minBound);
    }

    @Test
    public void testIntAndBigintRequireMatchingIcebergType() {
        ScalarOperator value = datetime("2026-11-18T00:00:00");
        // An INT column over an Iceberg long, and a BIGINT column over an Iceberg int.
        assertResidual(comparison(BinaryType.GE, fromUnixTime(INT_VERSION), value), SCHEMA);
        assertResidual(comparison(BinaryType.GE, fromUnixTime(VERSION), value), INT_SCHEMA);
        for (org.apache.iceberg.types.Type type : List.of(Types.StringType.get(), Types.TimestampType.withZone(),
                Types.TimestampType.withoutZone(), Types.DateType.get())) {
            assertResidual(comparison(BinaryType.GE, fromUnixTime(INT_VERSION), value),
                    new Schema(Types.NestedField.optional(1, "version", type)));
        }
        assertResidual(comparison(BinaryType.GE, fromUnixTime(INT_VERSION), value),
                new Schema(Types.NestedField.optional(2, "other", Types.IntegerType.get())));
        // Narrower integers and casts are not bare INT columns.
        ColumnRefOperator smallint = new ColumnRefOperator(1, IntegerType.SMALLINT, "version", true);
        ColumnRefOperator tinyint = new ColumnRefOperator(1, IntegerType.TINYINT, "version", true);
        for (ScalarOperator input : List.of(smallint, tinyint, new CastOperator(IntegerType.INT, smallint),
                new CastOperator(IntegerType.INT, INT_VERSION))) {
            assertResidual(comparison(BinaryType.GE, fromUnixTime(input), value), INT_SCHEMA);
        }
    }

    @Test
    public void testIntColumnKeepsBigintGuards() {
        ScalarOperator predicate = comparison(BinaryType.GE, fromUnixTime(INT_VERSION), datetime("2026-11-18T00:00:00"));
        Assertions.assertNotEquals(Expression.Operation.TRUE, convert(predicate, INT_SCHEMA).op());
        Assertions.assertNull(converter.convertStrict(List.of(predicate), context(INT_SCHEMA)));
        assertResidual(new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.NOT, predicate), INT_SCHEMA);
        for (BinaryType op : List.of(BinaryType.NE, BinaryType.EQ_FOR_NULL)) {
            assertResidual(comparison(op, fromUnixTime(INT_VERSION), datetime("2026-11-18T00:00:00")), INT_SCHEMA);
        }
        for (int nanos : List.of(1, 999, 1001)) {
            assertResidual(comparison(BinaryType.GE, fromUnixTime(INT_VERSION),
                    ConstantOperator.createDatetime(LocalDateTime.of(2026, 11, 18, 0, 0, 0, nanos))), INT_SCHEMA);
        }
        CallOperator udf = call(INT_VERSION);
        udf.getFunction().setBinaryType(TFunctionBinaryType.SRJAR);
        assertResidual(comparison(BinaryType.GE, new CastOperator(DateType.DATETIME, udf),
                datetime("2026-11-18T00:00:00")), INT_SCHEMA);
        for (String zone : List.of("America/Los_Angeles", "Europe/London", "Asia/Shanghai")) {
            ConnectContext.get().getSessionVariable().setTimeZone(zone);
            assertResidual(predicate, INT_SCHEMA);
        }
        ConnectContext.get().getSessionVariable().setTimeZone("UTC");
        ConnectContext.get().getSessionVariable().setEnableIcebergFunctionPredicatePruning(false);
        assertResidual(predicate, INT_SCHEMA);
    }

    @Test
    public void testIntColumnSdkPlanFilesPrunesAndReportsMetrics() throws Exception {
        ScalarOperator lower = comparison(BinaryType.GE, fromUnixTime(INT_VERSION), datetime("2026-10-19T00:00:00"));
        ScalarOperator predicate = and(lower,
                comparison(BinaryType.LT, fromUnixTime(INT_VERSION), datetime("2026-11-18T00:00:00")));
        ScalarOperator lowerOnly = and(lower,
                comparison(BinaryType.LT, fromUnixTime(INT_VERSION), datetime("2038-01-20T00:00:00")));
        List<PartitionSpec> specs = List.of(PartitionSpec.unpartitioned(),
                PartitionSpec.builderFor(INT_SCHEMA).identity("version").build(),
                PartitionSpec.builderFor(INT_SCHEMA).truncate("version", 10).build(),
                PartitionSpec.builderFor(INT_SCHEMA).bucket("version", 4).build());
        for (int i = 0; i < specs.size(); i++) {
            PartitionSpec spec = specs.get(i);
            IcebergMetricsReporter reporter = new IcebergMetricsReporter();
            Table table = TestTables.create(new File(temporary, "int-spec-" + i), temporary.getName() + "-int-" + i,
                    INT_SCHEMA, spec, SortOrder.unsorted(), 2, reporter);
            AppendFiles append = table.newAppend();
            for (Integer epoch : Arrays.asList(Integer.MIN_VALUE, -1, 0, 1792367999, 1792368000, 1794959999,
                    1794960000, Integer.MAX_VALUE, null)) {
                GenericRecord record = GenericRecord.create(INT_SCHEMA);
                record.setField("version", epoch);
                PartitionKey key = new PartitionKey(spec, INT_SCHEMA);
                key.partition(record);
                append.appendFile(DataFiles.builder(spec).withPath("/epoch-" + epoch + ".parquet")
                        .withPartition(key).withFileSizeInBytes(10)
                        .withMetrics(new Metrics(1L, null, Map.of(1, 1L), Map.of(1, epoch == null ? 1L : 0L), null,
                                epoch == null ? Map.of() : Map.of(1, Conversions.toByteBuffer(Types.IntegerType.get(), epoch)),
                                epoch == null ? Map.of() : Map.of(1, Conversions.toByteBuffer(Types.IntegerType.get(), epoch))))
                        .build());
            }
            append.commit();
            Assertions.assertEquals(9, plannedPaths(table, Expressions.alwaysTrue()).size());
            Assertions.assertEquals(List.of("/epoch-1792368000.parquet", "/epoch-1794959999.parquet"),
                    plannedPaths(table, convert(predicate, INT_SCHEMA)));
            Assertions.assertEquals(2L, reporter.getScanReport().scanMetrics().resultDataFiles().value());
            if (spec.isUnpartitioned()) {
                Assertions.assertEquals(7L, reporter.getScanReport().scanMetrics().skippedDataFiles().value());
            }
            // An upper bound past the int range stays residual; the lower bound still prunes.
            Assertions.assertEquals(List.of("/epoch-1792368000.parquet", "/epoch-1794959999.parquet",
                    "/epoch-1794960000.parquet", "/epoch-" + Integer.MAX_VALUE + ".parquet"),
                    plannedPaths(table, convert(lowerOnly, INT_SCHEMA)));
            ConnectContext.get().getSessionVariable().setEnableIcebergFunctionPredicatePruning(false);
            Assertions.assertEquals(9, plannedPaths(table, convert(predicate, INT_SCHEMA)).size());
            ConnectContext.get().getSessionVariable().setEnableIcebergFunctionPredicatePruning(true);
        }
    }

    private static List<String> plannedPaths(Table table, Expression filter) throws Exception {
        List<String> paths = new ArrayList<>();
        try (CloseableIterable<FileScanTask> tasks = table.newScan().filter(filter).planFiles()) {
            for (FileScanTask task : tasks) {
                paths.add(task.file().path().toString());
            }
        }
        paths.sort(String::compareTo);
        return paths;
    }

    private static boolean compare(BinaryType op, int comparison) {
        return switch (op) {
            case EQ -> comparison == 0;
            case GT -> comparison > 0;
            case GE -> comparison >= 0;
            case LT -> comparison < 0;
            case LE -> comparison <= 0;
            default -> false;
        };
    }

    private static CallOperator call(ScalarOperator input) {
        Function fn = new Function(new FunctionName(FunctionSet.FROM_UNIXTIME), List.of(input.getType()),
                VarcharType.VARCHAR, false);
        fn.setBinaryType(TFunctionBinaryType.BUILTIN);
        return new CallOperator(FunctionSet.FROM_UNIXTIME, VarcharType.VARCHAR, List.of(input), fn);
    }

    private static ScalarOperator fromUnixTime(ScalarOperator input) {
        return new CastOperator(DateType.DATETIME, call(input));
    }

    private static ScalarOperator datetime(String value) {
        return ConstantOperator.createDatetime(LocalDateTime.parse(value));
    }

    private static ScalarOperator comparison(BinaryType op, ScalarOperator left, ScalarOperator right) {
        return new BinaryPredicateOperator(op, left, right);
    }

    private static ScalarOperator and(ScalarOperator left, ScalarOperator right) {
        return new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.AND, left, right);
    }

    private Expression convert(ScalarOperator predicate) {
        return convert(predicate, SCHEMA);
    }

    private Expression convert(ScalarOperator predicate, Schema schema) {
        return converter.convert(List.of(predicate), context(schema));
    }

    private static ScalarOperatorToIcebergExpr.IcebergContext context() {
        return context(SCHEMA);
    }

    private static ScalarOperatorToIcebergExpr.IcebergContext context(Schema schema) {
        return new ScalarOperatorToIcebergExpr.IcebergContext(schema.asStruct());
    }

    private void assertResidual(ScalarOperator predicate) {
        assertResidual(predicate, SCHEMA);
    }

    private void assertResidual(ScalarOperator predicate, Schema schema) {
        Assertions.assertEquals(Expression.Operation.TRUE, convert(predicate, schema).op());
        Assertions.assertNull(converter.convertStrict(List.of(predicate), context(schema)));
    }

    /**
     * Every literal pushed for an INT column is an Integer, never a Long that Iceberg would have to narrow.
     */
    private static void assertIntegerLiterals(Expression expression) {
        if (expression instanceof org.apache.iceberg.expressions.And and) {
            assertIntegerLiterals(and.left());
            assertIntegerLiterals(and.right());
            return;
        }
        Assertions.assertInstanceOf(UnboundPredicate.class, expression, expression.toString());
        Object literal = ((UnboundPredicate<?>) expression).literal().value();
        Assertions.assertInstanceOf(Integer.class, literal, expression.toString());
    }

    private static StructLike row(Object value) {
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
            public <T> void set(int pos, T value) {
                throw new UnsupportedOperationException();
            }
        };
    }
}
