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
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.type.DateType;
import com.starrocks.type.IntegerType;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionSpecParser;
import org.apache.iceberg.Schema;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class IcebergManifestRowFractionTest {
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.optional(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "ts", Types.TimestampType.withoutZone()),
            Types.NestedField.optional(3, "name", Types.StringType.get()));

    private static int day(String date) {
        return (int) LocalDate.parse(date).toEpochDay();
    }

    // A manifest of spec 0 whose partition fields span [lower, upper] each; null bounds give no summary.
    private static ManifestFile manifest(PartitionSpec spec, Object[]... bounds) {
        List<ManifestFile.PartitionFieldSummary> summaries = new ArrayList<>();
        List<Types.NestedField> types = spec.partitionType().fields();
        for (int i = 0; i < bounds.length; i++) {
            Type type = types.get(i).type();
            ManifestFile.PartitionFieldSummary summary = Mockito.mock(ManifestFile.PartitionFieldSummary.class);
            if (bounds[i] != null) {
                Mockito.when(summary.lowerBound()).thenReturn(Conversions.toByteBuffer(type, bounds[i][0]));
                Mockito.when(summary.upperBound()).thenReturn(Conversions.toByteBuffer(type, bounds[i][1]));
            }
            summaries.add(summary);
        }
        ManifestFile manifest = Mockito.mock(ManifestFile.class);
        Mockito.when(manifest.partitionSpecId()).thenReturn(spec.specId());
        Mockito.when(manifest.partitions()).thenReturn(summaries);
        return manifest;
    }

    private static double fraction(PartitionSpec spec, Expression filter, ManifestFile manifest) {
        return new IcebergManifestRowFraction(Map.of(spec.specId(), spec), filter).fraction(manifest);
    }

    @Test
    public void testDayRangeTakesItsShareOfTheManifestDays() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).day("ts").build();
        // 120 days in one manifest
        ManifestFile manifest = manifest(spec, new Object[] {day("2026-07-01"), day("2026-10-28")});

        Assertions.assertEquals(7.0 / 120, fraction(spec,
                Expressions.greaterThanOrEqual("ts", "2026-10-22T00:00:00"), manifest), 1e-9);
        Assertions.assertEquals(1.0 / 120, fraction(spec,
                Expressions.greaterThanOrEqual("ts", "2026-10-28T00:00:00"), manifest), 1e-9);
        // a bound inside a day counts that whole day
        Assertions.assertEquals(2.0 / 120, fraction(spec, Expressions.and(
                Expressions.greaterThan("ts", "2026-10-26T12:00:00"),
                Expressions.lessThan("ts", "2026-10-28T00:00:00")), manifest), 1e-9);
        // a range covering the manifest keeps all of it
        Assertions.assertEquals(1.0, fraction(spec,
                Expressions.greaterThanOrEqual("ts", "2026-01-01T00:00:00"), manifest), 1e-9);
    }

    @Test
    public void testAManifestOfOneDayIsKeptWhole() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).day("ts").build();
        ManifestFile today = manifest(spec, new Object[] {day("2026-10-28"), day("2026-10-28")});
        Assertions.assertEquals(1.0, fraction(spec,
                Expressions.greaterThanOrEqual("ts", "2026-10-28T00:00:00"), today), 1e-9);
    }

    @Test
    public void testIdentityFieldsAreNotExtrapolated() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("id").day("ts").build();
        ManifestFile manifest = manifest(spec, new Object[] {1, 100},
                new Object[] {day("2026-10-01"), day("2026-10-10")});

        // sparse identity values: the value range width is not a partition count
        Assertions.assertEquals(1.0, fraction(spec, Expressions.equal("id", 7), manifest), 1e-9);
        Assertions.assertEquals(1.0, fraction(spec, Expressions.and(Expressions.greaterThanOrEqual("id", 7),
                Expressions.lessThanOrEqual("id", 7)), manifest), 1e-9);
        // only the day field narrows the share
        Assertions.assertEquals(5.0 / 10, fraction(spec, Expressions.and(Expressions.equal("id", 7),
                Expressions.greaterThanOrEqual("ts", "2026-10-06T00:00:00")), manifest), 1e-9);

        PartitionSpec identityTs = PartitionSpec.builderFor(SCHEMA).identity("ts").build();
        ManifestFile tsManifest = manifest(identityTs, new Object[] {0L, 99L * 86_400_000_000L});
        Assertions.assertEquals(1.0, fraction(identityTs, Expressions.equal("ts", "1970-01-05T00:00:00"),
                tsManifest), 1e-9);
    }

    @Test
    public void testSetPredicatesKeepTheWholeManifest() {
        PartitionSpec day = PartitionSpec.builderFor(SCHEMA).day("ts").build();
        ManifestFile dayManifest = manifest(day, new Object[] {day("2026-07-01"), day("2026-10-28")});
        Assertions.assertEquals(1.0, fraction(day, Expressions.in("ts", "2026-10-22T00:00:00",
                "2026-10-25T00:00:00"), dayManifest), 1e-9);
        Assertions.assertEquals(1.0, fraction(day, Expressions.notIn("ts", "2026-10-22T00:00:00"), dayManifest),
                1e-9);

        PartitionSpec identity = PartitionSpec.builderFor(SCHEMA).identity("id").build();
        ManifestFile idManifest = manifest(identity, new Object[] {1, 100});
        Assertions.assertEquals(1.0, fraction(identity, Expressions.in("id", 1, 2, 3), idManifest), 1e-9);
        Assertions.assertEquals(1.0, fraction(identity, Expressions.notIn("id", 1, 2), idManifest), 1e-9);

        PartitionSpec bucket = PartitionSpec.builderFor(SCHEMA).bucket("id", 16).build();
        ManifestFile bucketManifest = manifest(bucket, new Object[] {0, 15});
        Assertions.assertEquals(1.0, fraction(bucket, Expressions.in("id", 1, 2, 3), bucketManifest), 1e-9);
    }

    @Test
    public void testUnorderedOrUnboundedKeepsTheWholeManifest() {
        PartitionSpec bucket = PartitionSpec.builderFor(SCHEMA).bucket("id", 16).build();
        ManifestFile bucketManifest = manifest(bucket, new Object[] {0, 15});
        Assertions.assertEquals(1.0, fraction(bucket, Expressions.equal("id", 7), bucketManifest), 1e-9);

        PartitionSpec name = PartitionSpec.builderFor(SCHEMA).identity("name").build();
        ManifestFile nameManifest = manifest(name, new Object[] {"a", "z"});
        Assertions.assertEquals(1.0, fraction(name, Expressions.equal("name", "k"), nameManifest), 1e-9);

        PartitionSpec day = PartitionSpec.builderFor(SCHEMA).day("ts").build();
        // no summary bounds
        Assertions.assertEquals(1.0, fraction(day, Expressions.greaterThanOrEqual("ts", "2026-10-22T00:00:00"),
                manifest(day, (Object[]) null)), 1e-9);
        // a predicate on another column, an OR, or no predicate
        ManifestFile dayManifest = manifest(day, new Object[] {day("2026-07-01"), day("2026-10-28")});
        Assertions.assertEquals(1.0, fraction(day, Expressions.equal("id", 7), dayManifest), 1e-9);
        Assertions.assertEquals(1.0, fraction(day, Expressions.or(
                Expressions.greaterThanOrEqual("ts", "2026-10-22T00:00:00"), Expressions.equal("id", 7)),
                dayManifest), 1e-9);
        Assertions.assertEquals(1.0, fraction(day, Expressions.alwaysTrue(), dayManifest), 1e-9);
    }

    @Test
    public void testFieldsOfOneSourceColumnTakeTheNarrowestShare() {
        // year(ts) and day(ts) bound the same rows: their shares do not multiply. Iceberg's builder rejects such a
        // spec, but metadata written without that check parses.
        PartitionSpec spec = PartitionSpecParser.fromJson(SCHEMA, "{\"spec-id\": 0, \"fields\": ["
                + "{\"name\": \"ts_year\", \"transform\": \"year\", \"source-id\": 2, \"field-id\": 1000},"
                + "{\"name\": \"ts_day\", \"transform\": \"day\", \"source-id\": 2, \"field-id\": 1001}]}");
        ManifestFile manifest = manifest(spec, new Object[] {56, 56},
                new Object[] {day("2026-07-01"), day("2026-10-28")});
        Assertions.assertEquals(7.0 / 120, fraction(spec,
                Expressions.greaterThanOrEqual("ts", "2026-10-22T00:00:00"), manifest), 1e-9);
    }

    @Test
    public void testAColumnNotOrderedInEverySpecIsNotExtrapolated() {
        PartitionSpec day = PartitionSpec.builderFor(SCHEMA).withSpecId(0).day("ts").build();
        PartitionSpec bucket = PartitionSpec.builderFor(SCHEMA).withSpecId(1).bucket("id", 16).build();
        Map<Integer, PartitionSpec> specs = new HashMap<>();
        specs.put(0, day);
        specs.put(1, bucket);
        ManifestFile manifest = manifest(day, new Object[] {day("2026-07-01"), day("2026-10-28")});
        Assertions.assertEquals(1.0, new IcebergManifestRowFraction(specs,
                Expressions.greaterThanOrEqual("ts", "2026-10-22T00:00:00")).fraction(manifest), 1e-9);
    }

    @Test
    public void testOnlyBareColumnRangeComparisonsAreExtrapolated() {
        ColumnRefOperator id = new ColumnRefOperator(1, IntegerType.INT, "id", true);
        ConstantOperator seven = ConstantOperator.createInt(7);
        for (BinaryType type : List.of(BinaryType.LT, BinaryType.LE, BinaryType.GT, BinaryType.GE)) {
            Assertions.assertTrue(IcebergManifestRowFraction.isRangeComparison(
                    new BinaryPredicateOperator(type, id, seven)), type.toString());
        }
        Assertions.assertFalse(IcebergManifestRowFraction.isRangeComparison(
                new BinaryPredicateOperator(BinaryType.EQ, id, seven)));
        // a function of the column, e.g. year(ts) = 2025, keeps its own selectivity
        CallOperator year = new CallOperator("year", IntegerType.INT, List.of(id));
        Assertions.assertFalse(IcebergManifestRowFraction.isRangeComparison(
                new BinaryPredicateOperator(BinaryType.GE, year, seven)));
    }

    @Test
    public void testExtrapolatedFilterConvertsEachRangeStrictly() {
        ConnectContext ctx = new ConnectContext();
        ctx.getSessionVariable().setTimeZone("America/New_York");
        ctx.setThreadLocalInfo();
        try {
            assertStrictRanges();
        } finally {
            ConnectContext.remove();
        }
    }

    private static void assertStrictRanges() {
        Schema schema = new Schema(Types.NestedField.optional(3, "tz", Types.TimestampType.withZone()));
        ScalarOperatorToIcebergExpr.IcebergContext context =
                new ScalarOperatorToIcebergExpr.IcebergContext(schema.asStruct());
        ColumnRefOperator tz = new ColumnRefOperator(3, DateType.DATETIME, "tz", true);
        // 01:30 on 2024-11-03 happens twice in New York: the strict conversion the optimizer uses to drop the range
        // rejects it, so it does not narrow the row count either
        ScalarOperator ambiguous = new BinaryPredicateOperator(BinaryType.GE, tz,
                ConstantOperator.createDatetime(LocalDateTime.of(2024, 11, 3, 1, 30)));
        ScalarOperator plain = new BinaryPredicateOperator(BinaryType.LT, tz,
                ConstantOperator.createDatetime(LocalDateTime.of(2024, 11, 10, 0, 0)));
        ScalarOperator equality = new BinaryPredicateOperator(BinaryType.EQ, tz,
                ConstantOperator.createDatetime(LocalDateTime.of(2024, 11, 5, 0, 0)));
        Assertions.assertNull(IcebergManifestRowFraction.extrapolatedFilter(List.of(ambiguous), context));
        Assertions.assertNull(IcebergManifestRowFraction.extrapolatedFilter(List.of(equality), context));
        Expression mixed = IcebergManifestRowFraction.extrapolatedFilter(List.of(ambiguous, plain, equality), context);
        Assertions.assertEquals(new ScalarOperatorToIcebergExpr().convertStrict(List.of(plain), context).toString(),
                mixed.toString());
    }
}
