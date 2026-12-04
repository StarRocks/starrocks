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

package com.starrocks.sql.plan;

import com.starrocks.connector.iceberg.ScalarOperatorToIcebergExpr;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.physical.PhysicalScanOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.InclusiveMetricsEvaluator;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

public class IcebergPredicateSqlTest extends PlanTestBase {
    @Test
    public void testTrinoTimestampCastBoundsReachIceberg() throws Exception {
        String previousDialect = connectContext.getSessionVariable().getSqlDialect();
        starRocksAssert.withTable("CREATE TABLE timestamp_cast_predicate (ts DATETIME) "
                + "DUPLICATE KEY(ts) DISTRIBUTED BY HASH(ts) BUCKETS 1 PROPERTIES ('replication_num'='1')");
        try {
            connectContext.getSessionVariable().setSqlDialect("trino");
            Schema schema = new Schema(Types.NestedField.optional(1, "ts", Types.TimestampType.withoutZone()));
            LocalDateTime lower = LocalDateTime.of(2026, 10, 20, 8, 42, 44, 205260000);
            long lowerMicros = lower.toEpochSecond(ZoneOffset.UTC) * 1_000_000L + lower.getNano() / 1000;
            long upperMicros = lowerMicros + 14L * 24 * 60 * 60 * 1_000_000;
            for (String offset : new String[] {"+00:00", "+05:30", "-07:00"}) {
                String sql = "SELECT * FROM timestamp_cast_predicate WHERE ts BETWEEN "
                        + "CAST('2026-10-20 08:42:44.205260" + offset + "' AS TIMESTAMP) AND "
                        + "CAST('2026-11-03 08:42:44.205260" + offset + "' AS TIMESTAMP)";
                ScalarOperator predicate = scanPredicate(getExecPlan("EXPLAIN " + sql).getPhysicalPlan());
                Assertions.assertNotNull(predicate);
                Assertions.assertFalse(predicate.toString().contains("cast"), predicate.toString());
                Expression actual = new ScalarOperatorToIcebergExpr().convert(Utils.extractConjuncts(predicate),
                        new ScalarOperatorToIcebergExpr.IcebergContext(schema.asStruct()));
                Assertions.assertEquals(Expression.Operation.AND, actual.op(), offset);
                String filter = actual.toString();
                Assertions.assertTrue(filter.contains(Expressions.greaterThanOrEqual("ts", lowerMicros).toString()), filter);
                Assertions.assertTrue(filter.contains(Expressions.lessThanOrEqual("ts", upperMicros).toString()), filter);
            }
        } finally {
            connectContext.getSessionVariable().setSqlDialect(previousDialect);
            starRocksAssert.dropTable("timestamp_cast_predicate");
        }
    }

    @Test
    public void testTrinoUtcTimestampComparisonsReachIceberg() throws Exception {
        String previousDialect = connectContext.getSessionVariable().getSqlDialect();
        starRocksAssert.withTable("CREATE TABLE utc_timestamp_cast_predicate (ts DATETIME) "
                + "DUPLICATE KEY(ts) DISTRIBUTED BY HASH(ts) BUCKETS 1 PROPERTIES ('replication_num'='1')");
        try {
            connectContext.getSessionVariable().setSqlDialect("trino");
            Schema schema = new Schema(Types.NestedField.optional(1, "ts", Types.TimestampType.withoutZone()));
            for (String targetType : new String[] {"TIMESTAMP", "TIMESTAMP(6)"}) {
                LocalDateTime lower = LocalDateTime.of(2026, 10, 22, 12, 0, 5,
                        targetType.equals("TIMESTAMP") ? 0 : 205260000);
                long lowerMicros = lower.toEpochSecond(ZoneOffset.UTC) * 1_000_000L + lower.getNano() / 1000;
                long upperMicros = lowerMicros + 2_000_000L;
                String lowerCast = "CAST('" + lower.toString().replace('T', ' ') + " UTC' AS " + targetType + ")";
                String upperCast = "CAST('" + lower.plusSeconds(2).toString().replace('T', ' ')
                        + " UTC' AS " + targetType + ")";
                String[] predicates = {"ts < " + lowerCast, "ts <= " + lowerCast, "ts > " + lowerCast,
                        "ts >= " + lowerCast, "ts = " + lowerCast, "ts BETWEEN " + lowerCast + " AND " + upperCast};
                Expression[] expected = {Expressions.lessThan("ts", lowerMicros),
                        Expressions.lessThanOrEqual("ts", lowerMicros), Expressions.greaterThan("ts", lowerMicros),
                        Expressions.greaterThanOrEqual("ts", lowerMicros), Expressions.equal("ts", lowerMicros),
                        Expressions.and(Expressions.greaterThanOrEqual("ts", lowerMicros),
                                Expressions.lessThanOrEqual("ts", upperMicros))};
                for (int i = 0; i < predicates.length; i++) {
                    ScalarOperator predicate = scanPredicate(getExecPlan(
                            "EXPLAIN SELECT * FROM utc_timestamp_cast_predicate WHERE " + predicates[i]).getPhysicalPlan());
                    Assertions.assertNotNull(predicate);
                    Assertions.assertFalse(predicate.toString().contains("cast"), predicate.toString());
                    Expression actual = new ScalarOperatorToIcebergExpr().convert(Utils.extractConjuncts(predicate),
                            new ScalarOperatorToIcebergExpr.IcebergContext(schema.asStruct()));
                    // AND predicates may be reordered by the optimizer, so compare each conjunct independently.
                    String filter = actual.toString();
                    if (i == predicates.length - 1) {
                        Assertions.assertTrue(filter.contains(Expressions.greaterThanOrEqual("ts", lowerMicros).toString()),
                                filter);
                        Assertions.assertTrue(filter.contains(Expressions.lessThanOrEqual("ts", upperMicros).toString()),
                                filter);
                    } else {
                        Assertions.assertTrue(filter.contains(expected[i].toString()), filter);
                    }
                }
            }
        } finally {
            connectContext.getSessionVariable().setSqlDialect(previousDialect);
            starRocksAssert.dropTable("utc_timestamp_cast_predicate");
        }
    }

    @Test
    public void testComplexLikePrefixReachesIcebergWithoutReplacingResidual() throws Exception {
        String previousDialect = connectContext.getSessionVariable().getSqlDialect();
        boolean previousPruning = connectContext.getSessionVariable().isEnableIcebergFunctionPredicatePruning();
        starRocksAssert.withTable("CREATE TABLE complex_like_predicate (s VARCHAR(512)) "
                + "DUPLICATE KEY(s) DISTRIBUTED BY HASH(s) BUCKETS 1 PROPERTIES ('replication_num'='1')");
        try {
            connectContext.getSessionVariable().setSqlDialect("trino");
            connectContext.getSessionVariable().setEnableIcebergFunctionPredicatePruning(true);
            Schema schema = new Schema(Types.NestedField.optional(1, "s", Types.StringType.get()));
            String[][] cases = { {"www.example.test/travel/link?ref=%target=%", "www.example.test/travel/link?ref="},
                    {"Mozilla/%ScriptShell/%", "Mozilla/"}, {"verify-account-%.test", "verify-account-"},
                    {"中文😀%后缀%", "中文😀"}, {"abc%%tail%", "abc"}};
            for (String[] entry : cases) {
                ScalarOperator predicate = scanPredicate(getExecPlan("SELECT * FROM complex_like_predicate WHERE s LIKE '"
                        + entry[0] + "'").getPhysicalPlan());
                Assertions.assertNotNull(predicate);
                Assertions.assertTrue(predicate.toString().contains(entry[0]), predicate.toString());
                String before = predicate.toString();
                Expression actual = new ScalarOperatorToIcebergExpr().convert(Utils.extractConjuncts(predicate),
                        new ScalarOperatorToIcebergExpr.IcebergContext(schema.asStruct()));
                Assertions.assertEquals(Expressions.startsWith("s", entry[1]).toString(), actual.toString());
                Assertions.assertEquals(before, predicate.toString(), "Preserve the full residual after simplification");
            }
        } finally {
            connectContext.getSessionVariable().setSqlDialect(previousDialect);
            connectContext.getSessionVariable().setEnableIcebergFunctionPredicatePruning(previousPruning);
            starRocksAssert.dropTable("complex_like_predicate");
        }
    }

    @Test
    public void testSimplifiedBooleanPredicateReachesIceberg() throws Exception {
        String previousDialect = connectContext.getSessionVariable().getSqlDialect();
        starRocksAssert.withTable("CREATE TABLE boolean_iceberg_predicate (id INT, flag BOOLEAN) "
                + "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num'='1')");
        try {
            connectContext.getSessionVariable().setSqlDialect("trino");
            Schema schema = new Schema(Types.NestedField.optional(1, "id", Types.IntegerType.get()),
                    Types.NestedField.optional(2, "flag", Types.BooleanType.get()));
            for (String sqlPredicate : new String[] {"flag = TRUE", "flag"}) {
                ScalarOperator predicate = scanPredicate(getExecPlan("EXPLAIN SELECT * FROM boolean_iceberg_predicate WHERE "
                        + sqlPredicate).getPhysicalPlan());
                Assertions.assertInstanceOf(ColumnRefOperator.class, predicate);
                Expression actual = new ScalarOperatorToIcebergExpr().convert(Utils.extractConjuncts(predicate),
                        new ScalarOperatorToIcebergExpr.IcebergContext(schema.asStruct()));
                Assertions.assertEquals(Expressions.equal("flag", true).toString(), actual.toString());
                // Conversion must not remove the scan's residual predicate.
                Assertions.assertEquals("flag", ((ColumnRefOperator) predicate)
                        .getName());
            }
        } finally {
            connectContext.getSessionVariable().setSqlDialect(previousDialect);
            starRocksAssert.dropTable("boolean_iceberg_predicate");
        }
    }

    @Test
    public void testTrinoVarcharMultiValueNotInRangesReachIceberg() throws Exception {
        String previousDialect = connectContext.getSessionVariable().getSqlDialect();
        starRocksAssert.withTable("CREATE TABLE exclusion_iceberg_predicate (id INT, s VARCHAR(100)) "
                + "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num'='1')");
        try {
            connectContext.getSessionVariable().setSqlDialect("trino");
            Schema schema = new Schema(Types.NestedField.optional(1, "id", Types.IntegerType.get()),
                    Types.NestedField.optional(2, "s", Types.StringType.get()));
            String[] supported = {"s NOT IN ('a', 'c')",
                    "s NOT IN ('a','b','c','d','e','f','g','h','i','j','k','l')"};
            for (int i = 0; i < supported.length; i++) {
                ScalarOperator predicate = scanPredicate(getExecPlan("EXPLAIN SELECT * FROM exclusion_iceberg_predicate WHERE "
                        + supported[i]).getPhysicalPlan());
                Assertions.assertNotNull(predicate);
                Expression actual = new ScalarOperatorToIcebergExpr().convert(Utils.extractConjuncts(predicate),
                        new ScalarOperatorToIcebergExpr.IcebergContext(schema.asStruct()));
                Assertions.assertEquals(i == 0 ? 2 : 12, countComparisons(actual, Expression.Operation.LT));
                Assertions.assertEquals(i == 0 ? 2 : 12, countComparisons(actual, Expression.Operation.GT));
                Assertions.assertNotNull(predicate); // Keep the original scan residual.
            }
            for (String singleton : new String[] {"s NOT IN ('a')", "s <> 'a'", "s != 'a'", "id <> 1"}) {
                ScalarOperator predicate = scanPredicate(getExecPlan("EXPLAIN SELECT * FROM exclusion_iceberg_predicate WHERE "
                        + singleton).getPhysicalPlan());
                Expression actual = new ScalarOperatorToIcebergExpr().convert(Utils.extractConjuncts(predicate),
                        new ScalarOperatorToIcebergExpr.IcebergContext(schema.asStruct()));
                Assertions.assertEquals(1, countComparisons(actual, Expression.Operation.LT), singleton);
                Assertions.assertEquals(1, countComparisons(actual, Expression.Operation.GT), singleton);
            }
        } finally {
            connectContext.getSessionVariable().setSqlDialect(previousDialect);
            starRocksAssert.dropTable("exclusion_iceberg_predicate");
        }
    }

    @Test
    public void testTrinoIntegerNotInRangesReachIcebergWithoutChangingResidual() throws Exception {
        String previousDialect = connectContext.getSessionVariable().getSqlDialect();
        starRocksAssert.withTable("CREATE TABLE integer_exclusion_predicate (id INT, n BIGINT) "
                + "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num'='1')");
        try {
            connectContext.getSessionVariable().setSqlDialect("trino");
            Schema schema = new Schema(Types.NestedField.optional(1, "id", Types.IntegerType.get()),
                    Types.NestedField.optional(2, "n", Types.LongType.get()));
            String policy29 = IntStream.range(0, 29).mapToObj(Integer::toString).collect(Collectors.joining(","));
            String company20 = IntStream.range(0, 20).mapToObj(i -> Long.toString(9007199254740993L + i * 2L))
                    .collect(Collectors.joining(","));
            String[] supported = {"id NOT IN (1,3)", "n NOT IN (1,9007199254740993)",
                    "id NOT IN (" + policy29 + ")", "n NOT IN (" + company20 + ")",
                    "id NOT IN (-2147483648,2147483647)",
                    "n NOT IN (-9223372036854775808,9223372036854775807)"};
            int[] counts = {2, 2, 29, 20, 2, 2};
            for (int i = 0; i < supported.length; i++) {
                ScalarOperator predicate = scanPredicate(getExecPlan("SELECT * FROM integer_exclusion_predicate WHERE "
                        + supported[i]).getPhysicalPlan());
                Assertions.assertNotNull(predicate);
                String before = predicate.toString();
                Expression actual = new ScalarOperatorToIcebergExpr().convert(Utils.extractConjuncts(predicate),
                        new ScalarOperatorToIcebergExpr.IcebergContext(schema.asStruct()));
                Assertions.assertEquals(counts[i], countComparisons(actual, Expression.Operation.LT), supported[i]);
                Assertions.assertEquals(counts[i], countComparisons(actual, Expression.Operation.GT), supported[i]);
                Assertions.assertEquals(before, predicate.toString(), "Preserve the original CN scan predicate");
            }
            String overLimit = IntStream.range(0, 33).mapToObj(Integer::toString).collect(Collectors.joining(","));
            ScalarOperator predicate = scanPredicate(getExecPlan("SELECT * FROM integer_exclusion_predicate WHERE id NOT IN ("
                    + overLimit + ")").getPhysicalPlan());
            Expression fallback = new ScalarOperatorToIcebergExpr().convert(Utils.extractConjuncts(predicate),
                    new ScalarOperatorToIcebergExpr.IcebergContext(schema.asStruct()));
            Assertions.assertEquals(0, countComparisons(fallback, Expression.Operation.LT));
        } finally {
            connectContext.getSessionVariable().setSqlDialect(previousDialect);
            starRocksAssert.dropTable("integer_exclusion_predicate");
        }
    }

    private static int countComparisons(Expression expression, Expression.Operation operation) {
        if (expression instanceof org.apache.iceberg.expressions.And and) {
            return countComparisons(and.left(), operation) + countComparisons(and.right(), operation);
        }
        if (expression instanceof org.apache.iceberg.expressions.Or or) {
            return countComparisons(or.left(), operation) + countComparisons(or.right(), operation);
        }
        return expression.op() == operation ? 1 : 0;
    }

    @Test
    public void testTrinoDateOnlyUtcSqlBoundsPruneFiles() throws Exception {
        String previousDialect = connectContext.getSessionVariable().getSqlDialect();
        String previousZone = connectContext.getSessionVariable().getTimeZone();
        starRocksAssert.withTable("CREATE TABLE date_only_utc_predicate (ts DATETIME) "
                + "DUPLICATE KEY(ts) DISTRIBUTED BY HASH(ts) BUCKETS 1 PROPERTIES ('replication_num'='1')");
        try {
            connectContext.getSessionVariable().setSqlDialect("trino");
            for (String sessionZone : List.of("UTC", "Asia/Kolkata", "+08:00", "America/Los_Angeles")) {
                connectContext.getSessionVariable().setTimeZone(sessionZone);
                for (String target : List.of("TIMESTAMP", "TIMESTAMP(6)")) {
                    ScalarOperator predicate = scanPredicate(getExecPlan("EXPLAIN SELECT * FROM date_only_utc_predicate "
                            + "WHERE ts >= CAST('2026-10-27 UTC' AS " + target + ") "
                            + "AND ts < CAST('2026-11-03 UTC' AS " + target + ")").getPhysicalPlan());
                    Assertions.assertNotNull(predicate);
                    Assertions.assertFalse(predicate.toString().contains("cast"), predicate.toString());
                    String residual = predicate.toString();
                    for (Types.TimestampType type : List.of(Types.TimestampType.withoutZone(),
                            Types.TimestampType.withZone())) {
                        Schema schema = new Schema(Types.NestedField.optional(1, "ts", type));
                        ZoneId zone = type.shouldAdjustToUTC() ? ZoneId.of(sessionZone) : ZoneOffset.UTC;
                        long lower = LocalDateTime.of(2026, 10, 27, 0, 0).atZone(zone).toEpochSecond() * 1_000_000L;
                        long upper = LocalDateTime.of(2026, 11, 3, 0, 0).atZone(zone).toEpochSecond() * 1_000_000L;
                        Expression actual = new ScalarOperatorToIcebergExpr().convert(Utils.extractConjuncts(predicate),
                                new ScalarOperatorToIcebergExpr.IcebergContext(schema.asStruct()));
                        String filter = actual.toString();
                        Assertions.assertTrue(filter.contains(Expressions.greaterThanOrEqual("ts", lower).toString()),
                                filter);
                        Assertions.assertTrue(filter.contains(Expressions.lessThan("ts", upper).toString()), filter);
                        InclusiveMetricsEvaluator evaluator = new InclusiveMetricsEvaluator(schema, actual);
                        Assertions.assertFalse(evaluator.eval(timestampPointFile(type, lower - 1)));
                        Assertions.assertTrue(evaluator.eval(timestampPointFile(type, lower)));
                        Assertions.assertTrue(evaluator.eval(timestampPointFile(type, upper - 1)));
                        Assertions.assertFalse(evaluator.eval(timestampPointFile(type, upper)));
                        DataFile missing = DataFiles.builder(PartitionSpec.unpartitioned()).withPath("/missing.parquet")
                                .withFormat(FileFormat.PARQUET).withFileSizeInBytes(10).withRecordCount(1).build();
                        Assertions.assertTrue(evaluator.eval(missing));
                        Assertions.assertEquals(residual, predicate.toString(), "Keep CN comparisons after SDK conversion");
                    }
                }
            }
        } finally {
            connectContext.getSessionVariable().setSqlDialect(previousDialect);
            connectContext.getSessionVariable().setTimeZone(previousZone);
            starRocksAssert.dropTable("date_only_utc_predicate");
        }
    }

    @Test
    public void testTrinoDateOnlyUtcBoundsSurviveOtherResidualPredicates() throws Exception {
        String previousDialect = connectContext.getSessionVariable().getSqlDialect();
        starRocksAssert.withTable("CREATE TABLE date_utc_source (event_timestamp DATETIME, "
                + "service_hostname VARCHAR(256), flags BIGINT) DUPLICATE KEY(event_timestamp) "
                + "DISTRIBUTED BY HASH(event_timestamp) BUCKETS 1 PROPERTIES ('replication_num'='1')");
        try {
            connectContext.getSessionVariable().setSqlDialect("trino");
            ScalarOperator predicate = scanPredicate(getExecPlan("EXPLAIN SELECT service_hostname, COUNT(*) txn "
                    + "FROM date_utc_source WHERE event_timestamp >= CAST('2026-10-27 UTC' AS TIMESTAMP) "
                    + "AND event_timestamp < CAST('2026-11-03 UTC' AS TIMESTAMP) "
                    + "AND (service_hostname LIKE '%.example.test' OR service_hostname LIKE 'example.test') "
                    + "AND bitwise_and(flags,4096)=0 GROUP BY service_hostname ORDER BY txn DESC OFFSET 0 LIMIT 40000")
                    .getPhysicalPlan());
            Assertions.assertNotNull(predicate);
            String residual = predicate.toString();
            Assertions.assertFalse(residual.contains("cast"), residual);
            Assertions.assertTrue(residual.contains("service_hostname"), residual);
            Assertions.assertTrue(residual.contains("flags"), residual);
            Schema schema = new Schema(Types.NestedField.optional(1, "event_timestamp", Types.TimestampType.withoutZone()),
                    Types.NestedField.optional(2, "service_hostname", Types.StringType.get()),
                    Types.NestedField.optional(3, "flags", Types.LongType.get()));
            Expression actual = new ScalarOperatorToIcebergExpr().convert(Utils.extractConjuncts(predicate),
                    new ScalarOperatorToIcebergExpr.IcebergContext(schema.asStruct()));
            String filter = actual.toString();
            Assertions.assertTrue(filter.contains(Expressions.greaterThanOrEqual("event_timestamp",
                    LocalDateTime.of(2026, 10, 27, 0, 0).toEpochSecond(ZoneOffset.UTC) * 1_000_000L).toString()), filter);
            Assertions.assertTrue(filter.contains(Expressions.lessThan("event_timestamp",
                    LocalDateTime.of(2026, 11, 3, 0, 0).toEpochSecond(ZoneOffset.UTC) * 1_000_000L).toString()), filter);
            Assertions.assertEquals(residual, predicate.toString());
        } finally {
            connectContext.getSessionVariable().setSqlDialect(previousDialect);
            starRocksAssert.dropTable("date_utc_source");
        }
    }

    private static DataFile timestampPointFile(Types.TimestampType type, long value) {
        return DataFiles.builder(PartitionSpec.unpartitioned()).withPath("/point-" + value + ".parquet")
                .withFormat(FileFormat.PARQUET).withFileSizeInBytes(10)
                .withMetrics(new Metrics(1L, null, Map.of(1, 1L), Map.of(1, 0L), null,
                        Map.of(1, Conversions.toByteBuffer(type, value)), Map.of(1, Conversions.toByteBuffer(type, value))))
                .build();
    }

    @Test
    public void testTrinoSingletonNotInAndNotEqualReachIceberg() throws Exception {
        String previousDialect = connectContext.getSessionVariable().getSqlDialect();
        starRocksAssert.withTable("CREATE TABLE singleton_exclusion_predicate (id INT, n BIGINT, s VARCHAR(512)) "
                + "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num'='1')");
        try {
            connectContext.getSessionVariable().setSqlDialect("trino");
            Schema schema = new Schema(Types.NestedField.optional(1, "id", Types.IntegerType.get()),
                    Types.NestedField.optional(2, "n", Types.LongType.get()),
                    Types.NestedField.optional(3, "s", Types.StringType.get()));
            String[][] cases = { {"s", "'NA'"}, {"s", "''"}, {"s", "'中😀'"},
                    {"id", "2"}, {"id", "-2147483648"}, {"id", "2147483647"},
                    {"n", "9007199254740993"}, {"n", "-9223372036854775808"}, {"n", "9223372036854775807"}};
            for (String[] entry : cases) {
                for (String comparison : new String[] {entry[0] + " NOT IN (" + entry[1] + ")",
                        entry[0] + " <> " + entry[1], entry[0] + " != " + entry[1]}) {
                    ScalarOperator predicate = scanPredicate(getExecPlan("EXPLAIN SELECT * FROM singleton_exclusion_predicate "
                            + "WHERE " + comparison).getPhysicalPlan());
                    Assertions.assertNotNull(predicate);
                    String before = predicate.toString();
                    Expression filter = new ScalarOperatorToIcebergExpr().convert(Utils.extractConjuncts(predicate),
                            new ScalarOperatorToIcebergExpr.IcebergContext(schema.asStruct()));
                    Assertions.assertEquals(1, countComparisons(filter, Expression.Operation.LT), comparison);
                    Assertions.assertEquals(1, countComparisons(filter, Expression.Operation.GT), comparison);
                    Assertions.assertEquals(before, predicate.toString(), "Original CN predicate must remain intact");
                }
            }
        } finally {
            connectContext.getSessionVariable().setSqlDialect(previousDialect);
            starRocksAssert.dropTable("singleton_exclusion_predicate");
        }
    }

    @Test
    public void testTrinoUnderscoreOrReachesIcebergWithoutReplacingResidual() throws Exception {
        String previousDialect = connectContext.getSessionVariable().getSqlDialect();
        boolean previousPruning = connectContext.getSessionVariable().isEnableIcebergFunctionPredicatePruning();
        starRocksAssert.withTable("CREATE TABLE underscore_like_predicate (s VARCHAR(512)) "
                + "DUPLICATE KEY(s) DISTRIBUTED BY HASH(s) BUCKETS 1 PROPERTIES ('replication_num'='1')");
        try {
            connectContext.getSessionVariable().setSqlDialect("trino");
            connectContext.getSessionVariable().setEnableIcebergFunctionPredicatePruning(true);
            Schema schema = new Schema(Types.NestedField.optional(1, "s", Types.StringType.get()));
            ScalarOperator predicate = scanPredicate(getExecPlan("SELECT * FROM underscore_like_predicate WHERE "
                    + "s LIKE 'MISCELLANEOUS_%' OR s LIKE 'NEWLY_%'").getPhysicalPlan());
            String residual = predicate.toString();
            Assertions.assertTrue(residual.contains("REGEXP") && residual.contains("MISCELLANEOUS..*")
                    && residual.contains("NEWLY..*"), residual);
            Expression actual = new ScalarOperatorToIcebergExpr().convert(Utils.extractConjuncts(predicate),
                    new ScalarOperatorToIcebergExpr.IcebergContext(schema.asStruct()));
            Assertions.assertEquals(Expressions.or(Expressions.startsWith("s", "MISCELLANEOUS"),
                    Expressions.startsWith("s", "NEWLY")).toString(), actual.toString());
            InclusiveMetricsEvaluator files = new InclusiveMetricsEvaluator(schema, actual);
            String[] values = {"MISCELLANEOUS", "MISCELLANEOUSX", "MISCELLANEOUS😀", "MISCELLANEOUS_X",
                    "NEWLY_a", "NEWLY_b", "aaa", "zzz", null};
            int selected = 0;
            for (String value : values) {
                Map<Integer, java.nio.ByteBuffer> bounds = value == null ? null
                        : Map.of(1, Conversions.toByteBuffer(Types.StringType.get(), value));
                if (files.eval(DataFiles.builder(PartitionSpec.unpartitioned()).withPath("/bounds.parquet")
                        .withFileSizeInBytes(64).withMetrics(new Metrics(1L, null, Map.of(1, 1L),
                                Map.of(1, value == null ? 1L : 0L), null, bounds, bounds)).build())) {
                    selected++;
                }
            }
            Assertions.assertEquals(6, selected, "Two safe prefix branches retain six of nine synthetic files");
            Assertions.assertEquals(residual, predicate.toString());
            Assertions.assertNotNull(getExecPlan("SELECT lower(s), lower(s) LIKE 'abc_%' "
                    + "FROM underscore_like_predicate").getPhysicalPlan(),
                    "A shared expression must not make rewritten LIKE children immutable");
            ScalarOperator escaped = scanPredicate(getExecPlan("EXPLAIN SELECT * FROM underscore_like_predicate "
                    + "WHERE s LIKE 'abc#_%' ESCAPE '#'").getPhysicalPlan());
            Assertions.assertEquals(Expressions.alwaysTrue(), new ScalarOperatorToIcebergExpr().convert(
                    Utils.extractConjuncts(escaped), new ScalarOperatorToIcebergExpr.IcebergContext(schema.asStruct())),
                    "An explicit escape was not carried by the old two-child LIKE representation");
        } finally {
            connectContext.getSessionVariable().setSqlDialect(previousDialect);
            connectContext.getSessionVariable().setEnableIcebergFunctionPredicatePruning(previousPruning);
            starRocksAssert.dropTable("underscore_like_predicate");
        }
    }

    @Test
    public void testTrinoOrNotEqualRangesPreserveBranchesAndResidual() throws Exception {
        String previousDialect = connectContext.getSessionVariable().getSqlDialect();
        starRocksAssert.withTable("CREATE TABLE or_ne_iceberg_predicate (id INT, s VARCHAR(100), n BIGINT) "
                + "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num'='1')");
        try {
            connectContext.getSessionVariable().setSqlDialect("trino");
            Schema schema = new Schema(Types.NestedField.optional(1, "id", Types.IntegerType.get()),
                    Types.NestedField.optional(2, "s", Types.StringType.get()),
                    Types.NestedField.optional(3, "n", Types.LongType.get()));
            String[] predicates = {"s <> 'None' OR s IS NULL", "s != 'None' OR id = 7",
                    "s NOT IN ('None') OR id = 7", "'None' <> s OR id = 7", "s NOT LIKE 'None' OR id = 7",
                    "id != 2 OR s = 'ok'", "n <> 9007199254740993 OR n IS NULL",
                    "(s <> 'None' OR id = 7) AND (n <> 9 OR n IS NULL)"};
            for (String sqlPredicate : predicates) {
                ScalarOperator predicate = scanPredicate(getExecPlan("SELECT * FROM or_ne_iceberg_predicate WHERE "
                        + sqlPredicate).getPhysicalPlan());
                Assertions.assertNotNull(predicate);
                String before = predicate.toString();
                Expression actual = new ScalarOperatorToIcebergExpr().convert(Utils.extractConjuncts(predicate),
                        new ScalarOperatorToIcebergExpr.IcebergContext(schema.asStruct()));
                Assertions.assertTrue(countComparisons(actual, Expression.Operation.LT) > 0,
                        sqlPredicate + ": " + actual);
                Assertions.assertEquals(before, predicate.toString(), "Preserve the CN predicate: " + sqlPredicate);
            }
        } finally {
            connectContext.getSessionVariable().setSqlDialect(previousDialect);
            starRocksAssert.dropTable("or_ne_iceberg_predicate");
        }
    }

    @Test
    public void testTrinoIntegralScientificPredicatesReachIceberg() throws Exception {
        String previousDialect = connectContext.getSessionVariable().getSqlDialect();
        try {
            connectContext.getSessionVariable().setSqlDialect("trino");
            // Use the existing BIGINT fixture to exercise parsing and the full scalar rewrite pipeline.
            // Then convert its optimized scan predicate with the same Iceberg LONG column types.
            OptExpression plan = getExecPlan("SELECT * FROM t0 WHERE v1 = 8.094E4 "
                    + "AND v2 IN (2.1E1, 2.3E1, 2.5E1, 3.2E1, 5.9E1) AND v3 > 0E0").getPhysicalPlan();
            ScalarOperator predicate = scanPredicate(plan);
            Assertions.assertNotNull(predicate);
            Assertions.assertFalse(predicate.toString().contains("cast"), predicate.toString());
            Schema schema = new Schema(Types.NestedField.optional(1, "v1", Types.LongType.get()),
                    Types.NestedField.optional(2, "v2", Types.LongType.get()),
                    Types.NestedField.optional(3, "v3", Types.LongType.get()));
            Expression actual = new ScalarOperatorToIcebergExpr().convert(Utils.extractConjuncts(predicate),
                    new ScalarOperatorToIcebergExpr.IcebergContext(schema.asStruct()));
            String filter = actual.toString();
            Assertions.assertTrue(filter.contains(Expressions.equal("v1", 80940L).toString()), filter);
            Assertions.assertTrue(filter.contains(Expressions.in("v2", 21L, 23L, 25L, 32L, 59L).toString()), filter);
            Assertions.assertTrue(filter.contains(Expressions.greaterThan("v3", 0L).toString()), filter);
        } finally {
            connectContext.getSessionVariable().setSqlDialect(previousDialect);
        }
    }

    private static ScalarOperator scanPredicate(OptExpression expression) {
        if (expression.getOp() instanceof PhysicalScanOperator scan) {
            return scan.getPredicate();
        }
        for (OptExpression input : expression.getInputs()) {
            ScalarOperator result = scanPredicate(input);
            if (result != null) {
                return result;
            }
        }
        return null;
    }

    @Test
    public void testTrinoUnderscoreOrReachesIcebergWithoutReplacingResidual() throws Exception {
        String previousDialect = connectContext.getSessionVariable().getSqlDialect();
        boolean previousPruning = connectContext.getSessionVariable().isEnableIcebergFunctionPredicatePruning();
        starRocksAssert.withTable("CREATE TABLE underscore_like_predicate (s VARCHAR(512)) "
                + "DUPLICATE KEY(s) DISTRIBUTED BY HASH(s) BUCKETS 1 PROPERTIES ('replication_num'='1')");
        try {
            connectContext.getSessionVariable().setSqlDialect("trino");
            connectContext.getSessionVariable().setEnableIcebergFunctionPredicatePruning(true);
            Schema schema = new Schema(Types.NestedField.optional(1, "s", Types.StringType.get()));
            ScalarOperator predicate = scanPredicate(getExecPlan("SELECT * FROM underscore_like_predicate WHERE "
                    + "s LIKE 'MISCELLANEOUS_%' OR s LIKE 'NEWLY_%'").getPhysicalPlan());
            String residual = predicate.toString();
            Assertions.assertTrue(residual.contains("REGEXP") && residual.contains("MISCELLANEOUS..*")
                    && residual.contains("NEWLY..*"), residual);
            Expression actual = new ScalarOperatorToIcebergExpr().convert(Utils.extractConjuncts(predicate),
                    new ScalarOperatorToIcebergExpr.IcebergContext(schema.asStruct()));
            Assertions.assertEquals(Expressions.or(Expressions.startsWith("s", "MISCELLANEOUS"),
                    Expressions.startsWith("s", "NEWLY")).toString(), actual.toString());
            InclusiveMetricsEvaluator files = new InclusiveMetricsEvaluator(schema, actual);
            String[] values = {"MISCELLANEOUS", "MISCELLANEOUSX", "MISCELLANEOUS😀", "MISCELLANEOUS_X",
                    "NEWLY_a", "NEWLY_b", "aaa", "zzz", null};
            int selected = 0;
            for (String value : values) {
                Map<Integer, java.nio.ByteBuffer> bounds = value == null ? null
                        : Map.of(1, Conversions.toByteBuffer(Types.StringType.get(), value));
                if (files.eval(DataFiles.builder(PartitionSpec.unpartitioned()).withPath("/bounds.parquet")
                        .withFileSizeInBytes(64).withMetrics(new Metrics(1L, null, Map.of(1, 1L),
                                Map.of(1, value == null ? 1L : 0L), null, bounds, bounds)).build())) {
                    selected++;
                }
            }
            Assertions.assertEquals(6, selected, "Two safe prefix branches retain six of nine synthetic files");
            Assertions.assertEquals(residual, predicate.toString());
            Assertions.assertNotNull(getExecPlan("SELECT lower(s), lower(s) LIKE 'abc_%' "
                    + "FROM underscore_like_predicate").getPhysicalPlan(),
                    "A shared expression must not make rewritten LIKE children immutable");
            ScalarOperator escaped = scanPredicate(getExecPlan("EXPLAIN SELECT * FROM underscore_like_predicate "
                    + "WHERE s LIKE 'abc#_%' ESCAPE '#'").getPhysicalPlan());
            Assertions.assertEquals(Expressions.alwaysTrue(), new ScalarOperatorToIcebergExpr().convert(
                    Utils.extractConjuncts(escaped), new ScalarOperatorToIcebergExpr.IcebergContext(schema.asStruct())),
                    "An explicit escape was not carried by the old two-child LIKE representation");
        } finally {
            connectContext.getSessionVariable().setSqlDialect(previousDialect);
            connectContext.getSessionVariable().setEnableIcebergFunctionPredicatePruning(previousPruning);
            starRocksAssert.dropTable("underscore_like_predicate");
        }
    }

    @Test
    public void testTrinoFromUnixTimeCustomerWindowReachesIceberg() throws Exception {
        String previousDialect = connectContext.getSessionVariable().getSqlDialect();
        String previousZone = connectContext.getSessionVariable().getTimeZone();
        starRocksAssert.withTable("CREATE TABLE unix_time_predicate (version BIGINT, cloud VARCHAR(20), company INT) "
                + "DUPLICATE KEY(version) DISTRIBUTED BY HASH(version) BUCKETS 1 PROPERTIES ('replication_num'='1')");
        try {
            connectContext.getSessionVariable().setSqlDialect("trino");
            Schema schema = new Schema(Types.NestedField.optional(1, "version", Types.LongType.get()),
                    Types.NestedField.optional(2, "cloud", Types.StringType.get()),
                    Types.NestedField.optional(3, "company", Types.IntegerType.get()));
            // Freeze only current_timestamp; retain the customer's DATE_TRUNC / AT TIME ZONE / CAST shape.
            String now = "TIMESTAMP '2026-11-18 07:44:56 UTC'";
            String lower = "CAST(DATE_TRUNC('DAY', " + now + " AT TIME ZONE 'UTC' - INTERVAL '30' DAY) AS TIMESTAMP)";
            String upper = "CAST(DATE_TRUNC('DAY', " + now + " AT TIME ZONE 'UTC') AS TIMESTAMP)";
            for (String sessionZone : List.of("UTC", "+05:30", "-05:30", "America/Los_Angeles")) {
                connectContext.getSessionVariable().setTimeZone(sessionZone);
                String sql = "EXPLAIN SELECT MAX(version) FROM unix_time_predicate WHERE from_unixtime(version) >= "
                        + lower + " AND from_unixtime(version) < " + upper + " AND cloud = 'lab' AND company = 7";
                ScalarOperator predicate = scanPredicate(getExecPlan(sql).getPhysicalPlan());
                Assertions.assertNotNull(predicate);
                String residual = predicate.toString();
                Assertions.assertTrue(residual.contains("cast(from_unixtime("), residual);
                Expression actual = new ScalarOperatorToIcebergExpr().convert(Utils.extractConjuncts(predicate),
                        new ScalarOperatorToIcebergExpr.IcebergContext(schema.asStruct()));
                String filter = actual.toString();
                Assertions.assertTrue(filter.contains(Expressions.equal("cloud", "lab").toString()), filter);
                Assertions.assertTrue(filter.contains(Expressions.equal("company", 7).toString()), filter);
                if (ZoneId.of(sessionZone).getRules().isFixedOffset()) {
                    long lowerEpoch = LocalDateTime.of(2026, 10, 19, 0, 0).atZone(ZoneId.of(sessionZone)).toEpochSecond();
                    long upperEpoch = LocalDateTime.of(2026, 11, 18, 0, 0).atZone(ZoneId.of(sessionZone)).toEpochSecond();
                    Assertions.assertTrue(filter.contains(Expressions.greaterThanOrEqual("version", lowerEpoch).toString()),
                            filter);
                    Assertions.assertTrue(filter.contains(Expressions.lessThan("version", upperEpoch).toString()), filter);
                } else {
                    Assertions.assertFalse(filter.contains("version"), filter);
                }
                Assertions.assertEquals(residual, predicate.toString(), "Keep FROM_UNIXTIME as the scan residual");
            }
        } finally {
            connectContext.getSessionVariable().setSqlDialect(previousDialect);
            connectContext.getSessionVariable().setTimeZone(previousZone);
            starRocksAssert.dropTable("unix_time_predicate");
        }
    }

    @Test
    public void testTrinoFromUnixTimeCustomerWindowOnIntColumnReachesIceberg() throws Exception {
        String previousDialect = connectContext.getSessionVariable().getSqlDialect();
        String previousZone = connectContext.getSessionVariable().getTimeZone();
        starRocksAssert.withTable("CREATE TABLE unix_time_int_predicate (version INT, cloud VARCHAR(20), company INT) "
                + "DUPLICATE KEY(version) DISTRIBUTED BY HASH(version) BUCKETS 1 PROPERTIES ('replication_num'='1')");
        try {
            connectContext.getSessionVariable().setSqlDialect("trino");
            // The customer's version column is an Iceberg int, read through the INT overload of FROM_UNIXTIME.
            Schema schema = new Schema(Types.NestedField.optional(1, "version", Types.IntegerType.get()),
                    Types.NestedField.optional(2, "cloud", Types.StringType.get()),
                    Types.NestedField.optional(3, "company", Types.IntegerType.get()));
            String window = "from_unixtime(version) >= CAST(DATE_TRUNC('DAY', %1$s AT TIME ZONE 'UTC' - INTERVAL '30' DAY) "
                    + "AS TIMESTAMP) AND from_unixtime(version) < CAST(DATE_TRUNC('DAY', %1$s AT TIME ZONE 'UTC') AS TIMESTAMP)";
            // Freeze only current_timestamp; retain the customer's DATE_TRUNC / AT TIME ZONE / CAST shape.
            String frozen = String.format(window, "TIMESTAMP '2026-11-18 07:44:56 UTC'");
            for (String sessionZone : List.of("UTC", "+05:30", "America/Los_Angeles")) {
                connectContext.getSessionVariable().setTimeZone(sessionZone);
                String filter = intWindowFilter(frozen, schema);
                if (ZoneId.of(sessionZone).getRules().isFixedOffset()) {
                    int lowerEpoch = (int) LocalDateTime.of(2026, 10, 19, 0, 0).atZone(ZoneId.of(sessionZone)).toEpochSecond();
                    int upperEpoch = (int) LocalDateTime.of(2026, 11, 18, 0, 0).atZone(ZoneId.of(sessionZone)).toEpochSecond();
                    Assertions.assertTrue(filter.contains(Expressions.greaterThanOrEqual("version", lowerEpoch).toString()),
                            filter);
                    Assertions.assertTrue(filter.contains(Expressions.lessThan("version", upperEpoch).toString()), filter);
                } else {
                    Assertions.assertFalse(filter.contains("version"), filter);
                }
            }
            // The verbatim customer text: current_timestamp folds to constant day boundaries during planning.
            connectContext.getSessionVariable().setTimeZone("UTC");
            LocalDate before = LocalDate.now(ZoneOffset.UTC);
            String filter = intWindowFilter(String.format(window, "current_timestamp"), schema);
            LocalDate after = LocalDate.now(ZoneOffset.UTC);
            Assertions.assertTrue(containsIntDayWindow(filter, before) || containsIntDayWindow(filter, after), filter);
        } finally {
            connectContext.getSessionVariable().setSqlDialect(previousDialect);
            connectContext.getSessionVariable().setTimeZone(previousZone);
            starRocksAssert.dropTable("unix_time_int_predicate");
        }
    }

    private String intWindowFilter(String window, Schema schema) throws Exception {
        String sql = "EXPLAIN SELECT MAX(version) FROM unix_time_int_predicate WHERE " + window
                + " AND cloud = 'lab' AND company = 7";
        ScalarOperator predicate = scanPredicate(getExecPlan(sql).getPhysicalPlan());
        Assertions.assertNotNull(predicate);
        String residual = predicate.toString();
        // FROM_UNIXTIME reads the INT column directly, without a widening cast.
        Assertions.assertTrue(residual.contains("cast(from_unixtime(1: version) as datetime)"), residual);
        Expression actual = new ScalarOperatorToIcebergExpr().convert(Utils.extractConjuncts(predicate),
                new ScalarOperatorToIcebergExpr.IcebergContext(schema.asStruct()));
        String filter = actual.toString();
        Assertions.assertTrue(filter.contains(Expressions.equal("cloud", "lab").toString()), filter);
        Assertions.assertTrue(filter.contains(Expressions.equal("company", 7).toString()), filter);
        Assertions.assertEquals(residual, predicate.toString(), "Keep FROM_UNIXTIME as the scan residual");
        return filter;
    }

    private static boolean containsIntDayWindow(String filter, LocalDate today) {
        int lowerEpoch = (int) today.minusDays(30).atStartOfDay(ZoneOffset.UTC).toEpochSecond();
        int upperEpoch = (int) today.atStartOfDay(ZoneOffset.UTC).toEpochSecond();
        return filter.contains(Expressions.greaterThanOrEqual("version", lowerEpoch).toString())
                && filter.contains(Expressions.lessThan("version", upperEpoch).toString());
    }
}
