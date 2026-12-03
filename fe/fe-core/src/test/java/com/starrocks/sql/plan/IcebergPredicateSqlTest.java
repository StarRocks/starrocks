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
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import org.apache.iceberg.Schema;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;

public class IcebergPredicateSqlTest extends PlanTestBase {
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
}
