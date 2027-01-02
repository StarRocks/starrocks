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

import com.google.common.collect.Range;
import com.starrocks.catalog.ExpressionRangePartitionInfo;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.catalog.RangePartitionInfo;
import com.starrocks.common.FeConstants;
import com.starrocks.sql.ast.expression.DateLiteral;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.operator.physical.PhysicalFilterOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalOlapScanOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.BaseScalarOperatorShuttle;
import com.starrocks.sql.optimizer.rewrite.ScalarOperatorRewriter;
import com.starrocks.type.Type;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Checks partition pruning and the removal of the scan predicates that pruning covers against an unpartitioned
 * twin of each table. A random WHERE clause is planned on both tables. Then, for every candidate row, the rows that
 * the partitioned plan returns must be exactly the rows that the twin returns:
 *
 * <ul>
 *   <li>a row of a partition that was pruned away must not satisfy the twin's predicate;</li>
 *   <li>a row of a selected partition must satisfy the partitioned scan's remaining predicate exactly when it
 *       satisfies the twin's predicate. A predicate dropped from the scan that still rejected some row of the
 *       selected partitions shows up here, NULL partition values included.</li>
 * </ul>
 *
 * A row is evaluated by binding its values into a scan predicate and folding it to a constant. Candidate values
 * sit on and next to each partition bound (one microsecond off for DATETIME), so the check reaches the edges
 * where the coverage arguments of the pruner differ.
 */
public class PartitionPredicateEliminationPropertyTest extends PlanTestBase {
    private static final int CASES_PER_TABLE = Integer.getInteger("partition.predicate.property.cases", 100);
    private static final long SEED = Long.getLong("partition.predicate.property.seed", 20261221L);
    private static final long MAXVALUE = Long.MAX_VALUE;

    private enum PType {
        INT("INT"), BIGINT("BIGINT"), DATE("DATE"), DATETIME("DATETIME"),
        // A VARCHAR column that holds 'yyyy-MM-dd' strings, partitioned by str2date. Its ordinal is the epoch day.
        DATE_STRING("VARCHAR(20)");

        final String sql;

        PType(String sql) {
            this.sql = sql;
        }
    }

    // Values are kept as ordinals: the number itself for integers, the epoch day for DATE and the epoch
    // microsecond for DATETIME. One step of an ordinal is the smallest step of the type.
    //
    // bounds are the values that matter for the layout: the upper bounds of a LESS THAN layout, or the
    // partition edges of an expression layout. partitionBy is the clause of an expression layout, null for
    // LESS THAN.
    private record TableDef(String name, PType type, boolean nullable, boolean distributedByPartitionColumn,
                            List<Long> bounds, String partitionBy) {
        String twin() {
            return name + "_flat";
        }
    }

    // The partitions of a created table, read back from its RangePartitionInfo and sorted, as [lower, upper)
    // ordinals. Long.MIN_VALUE and Long.MAX_VALUE stand for the open ends.
    private record Layout(List<Long> lowers, List<Long> uppers, Map<Long, Integer> idToIndex) {
        // Index of the partition that holds the value, -1 if no partition does. NULL goes to the partition
        // that starts at the type's minimum, as a LESS THAN layout places it.
        int partitionOf(Long value) {
            for (int i = 0; i < lowers.size(); i++) {
                if (value == null ? lowers.get(i) == Long.MIN_VALUE
                        : lowers.get(i) <= value && value < uppers.get(i)) {
                    return i;
                }
            }
            return -1;
        }
    }

    private static final List<TableDef> TABLES = new ArrayList<>();
    private static final Map<String, Layout> LAYOUTS = new HashMap<>();
    private static final List<String> OPS = List.of("=", "<", "<=", ">", ">=", "!=", "<=>");
    private static final List<Long> OTHER_CONSTANTS = List.of(-1L, 0L, 1L, 7L, 100L);

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        FeConstants.runningUnitTest = true;

        List<Long> intBounds = List.of(0L, 100L, 200L, 1000L, MAXVALUE);
        List<Long> bigintBounds = List.of(-100L, 0L, 5000L);
        List<Long> dateBounds = List.of(day("2020-01-01"), day("2020-02-01"), day("2020-03-01"), day("2021-01-01"));
        List<Long> datetimeBounds = List.of(micros("2020-01-01 00:00:00"), micros("2020-01-02 00:00:00"),
                micros("2020-01-02 12:00:00"), micros("2020-02-01 00:00:00"), MAXVALUE);
        for (boolean nullable : new boolean[] {true, false}) {
            String suffix = nullable ? "_n" : "_nn";
            TABLES.add(new TableDef("pp_int" + suffix, PType.INT, nullable, false, intBounds, null));
            TABLES.add(new TableDef("pp_bigint" + suffix, PType.BIGINT, nullable, false, bigintBounds, null));
            TABLES.add(new TableDef("pp_date" + suffix, PType.DATE, nullable, false, dateBounds, null));
            TABLES.add(new TableDef("pp_datetime" + suffix, PType.DATETIME, nullable, false, datetimeBounds, null));
        }
        TABLES.add(new TableDef("pp_date_dist", PType.DATE, true, true, dateBounds, null));
        // Expression partitions: the partition values are date_trunc of the column.
        TABLES.add(new TableDef("pp_datetime_day_expr", PType.DATETIME, false, false,
                List.of(micros("2020-01-01 00:00:00"), micros("2020-01-02 00:00:00"), micros("2020-01-03 00:00:00"),
                        micros("2020-01-04 00:00:00")),
                "date_trunc('day', `p`) (START ('2020-01-01') END ('2020-01-04') EVERY (INTERVAL 1 DAY))"));
        TABLES.add(new TableDef("pp_datetime_month_expr", PType.DATETIME, false, false,
                List.of(micros("2020-01-01 00:00:00"), micros("2020-02-01 00:00:00"), micros("2020-03-01 00:00:00"),
                        micros("2020-04-01 00:00:00")),
                "date_trunc('month', `p`) (START ('2020-01-01') END ('2020-04-01') EVERY (INTERVAL 1 MONTH))"));
        TABLES.add(new TableDef("pp_date_month_expr", PType.DATE, false, false,
                List.of(day("2020-01-01"), day("2020-02-01"), day("2020-03-01"), day("2020-04-01")),
                "date_trunc('month', `p`) (START ('2020-01-01') END ('2020-04-01') EVERY (INTERVAL 1 MONTH))"));
        TABLES.add(new TableDef("pp_datetime_hour_expr", PType.DATETIME, false, false,
                List.of(micros("2020-01-01 00:00:00"), micros("2020-01-01 01:00:00"), micros("2020-01-01 02:00:00"),
                        micros("2020-01-01 03:00:00")),
                "date_trunc('hour', `p`) (START ('2020-01-01 00:00:00') END ('2020-01-01 03:00:00') "
                        + "EVERY (INTERVAL 1 HOUR))"));
        // A NULL partition value goes to the partition of the type's minimum, which automatic partitioning
        // creates as [0000-01-01, the next unit) once such a row is loaded.
        TABLES.add(new TableDef("pp_datetime_day_expr_n", PType.DATETIME, true, false,
                List.of(micros("0000-01-01 00:00:00"), micros("0000-01-02 00:00:00"), micros("2020-01-01 00:00:00"),
                        micros("2020-01-02 00:00:00"), micros("2020-01-03 00:00:00"), micros("2020-01-04 00:00:00")),
                "date_trunc('day', `p`) (START ('0000-01-01') END ('0000-01-02') EVERY (INTERVAL 1 DAY), "
                        + "START ('2020-01-01') END ('2020-01-04') EVERY (INTERVAL 1 DAY))"));
        TABLES.add(new TableDef("pp_date_month_expr_n", PType.DATE, true, false,
                List.of(day("0000-01-01"), day("0000-02-01"), day("2020-01-01"), day("2020-02-01"),
                        day("2020-03-01"), day("2020-04-01")),
                "date_trunc('month', `p`) (START ('0000-01-01') END ('0000-02-01') EVERY (INTERVAL 1 MONTH), "
                        + "START ('2020-01-01') END ('2020-04-01') EVERY (INTERVAL 1 MONTH))"));
        TABLES.add(new TableDef("pp_str2date", PType.DATE_STRING, false, false,
                List.of(day("2020-01-01"), day("2020-01-02"), day("2020-01-03"), day("2020-01-04")),
                "RANGE(str2date(`p`, '%Y-%m-%d')) (START ('2020-01-01') END ('2020-01-04') EVERY (INTERVAL 1 DAY))"));

        for (TableDef t : TABLES) {
            starRocksAssert.withTable(createTable(t, true));
            starRocksAssert.withTable(createTable(t, false));
            LAYOUTS.put(t.name(), readLayout(t));
        }
    }

    private static Layout readLayout(TableDef t) throws Exception {
        OlapTable table = (OlapTable) starRocksAssert.getTable("test", t.name());
        RangePartitionInfo info = (RangePartitionInfo) table.getPartitionInfo();
        List<Map.Entry<Long, Range<PartitionKey>>> ranges = new ArrayList<>(info.getIdToRange(false).entrySet());
        // The shadow partition of automatic partitioning holds no rows.
        ranges.removeIf(e -> table.getPartition(e.getKey()).getName()
                .startsWith(ExpressionRangePartitionInfo.SHADOW_PARTITION_PREFIX));
        ranges.sort(Comparator.comparing(e -> e.getValue().lowerEndpoint()));
        List<Long> lowers = new ArrayList<>();
        List<Long> uppers = new ArrayList<>();
        Map<Long, Integer> idToIndex = new HashMap<>();
        for (Map.Entry<Long, Range<PartitionKey>> e : ranges) {
            idToIndex.put(e.getKey(), lowers.size());
            lowers.add(ordinal(t.type(), e.getValue().lowerEndpoint()));
            uppers.add(ordinal(t.type(), e.getValue().upperEndpoint()));
        }
        return new Layout(lowers, uppers, idToIndex);
    }

    private static long ordinal(PType type, PartitionKey key) throws Exception {
        // The lower bound of a LESS THAN layout's first partition is the type's minimum, the key that NULL sorts as.
        if (key.compareTo(PartitionKey.createInfinityPartitionKeyWithType(key.getTypes(), false)) <= 0) {
            return Long.MIN_VALUE;
        }
        if (key.isMaxValue()) {
            return MAXVALUE;
        }
        LiteralExpr literal = key.getKeys().get(0);
        if (literal instanceof DateLiteral date) {
            LocalDateTime value = LocalDateTime.of((int) date.getYear(), (int) date.getMonth(), (int) date.getDay(),
                    (int) date.getHour(), (int) date.getMinute(), (int) date.getSecond(),
                    (int) date.getMicrosecond() * 1000);
            return type == PType.DATE || type == PType.DATE_STRING ? value.toLocalDate().toEpochDay()
                    : value.toEpochSecond(ZoneOffset.UTC) * 1_000_000L + date.getMicrosecond();
        }
        if (literal instanceof IntLiteral integer) {
            return integer.getLongValue();
        }
        throw new IllegalStateException("unexpected partition key " + key);
    }

    private static String createTable(TableDef t, boolean partitioned) {
        StringBuilder sb = new StringBuilder();
        sb.append("CREATE TABLE `").append(partitioned ? t.name() : t.twin()).append("` (\n")
                .append("  `k1` INT NOT NULL,\n")
                .append("  `p` ").append(t.type().sql).append(t.nullable() ? " NULL" : " NOT NULL").append(",\n")
                .append("  `v1` INT NULL\n")
                .append(") DUPLICATE KEY(`k1`, `p`)\n");
        if (partitioned && t.partitionBy() != null) {
            sb.append("PARTITION BY ").append(t.partitionBy()).append("\n");
        } else if (partitioned) {
            sb.append("PARTITION BY RANGE(`p`) (\n");
            for (int i = 0; i < t.bounds().size(); i++) {
                long bound = t.bounds().get(i);
                sb.append(i == 0 ? "" : ",\n").append("  PARTITION p").append(i).append(" VALUES LESS THAN ");
                sb.append(bound == MAXVALUE ? "MAXVALUE" : "(\"" + rawLiteral(t.type(), bound) + "\")");
            }
            sb.append("\n)\n");
        }
        sb.append("DISTRIBUTED BY HASH(`").append(t.distributedByPartitionColumn() && partitioned ? "p" : "k1")
                .append("`) BUCKETS 3\nPROPERTIES (\"replication_num\" = \"1\");");
        return sb.toString();
    }

    @Test
    public void testPlanReturnsTheRowsOfTheUnpartitionedTwin() throws Exception {
        Random random = new Random(SEED);
        List<String> failures = new ArrayList<>();
        int checkedCases = 0;
        int skippedCases = 0;
        for (TableDef t : TABLES) {
            List<Long> pool = partitionValuePool(t);
            for (int i = 0; i < CASES_PER_TABLE && failures.size() < 20; i++) {
                String where = randomWhere(t, pool, random);
                if (checkCase(t, pool, where, failures)) {
                    checkedCases++;
                } else {
                    skippedCases++;
                }
            }
        }
        assertTrue(failures.isEmpty(), failures.size() + " failure(s), seed " + SEED + ", checked " + checkedCases
                + ", skipped " + skippedCases + ":\n" + String.join("\n\n", failures));
        // The generator must keep producing plans that the check understands.
        assertTrue(skippedCases * 10 < checkedCases + skippedCases,
                "too many skipped cases: " + skippedCases + " of " + (checkedCases + skippedCases));
    }

    // Returns false when the plan has a shape the check does not model (a filter above the scan).
    private boolean checkCase(TableDef t, List<Long> pool, String where, List<String> failures) throws Exception {
        String partitionedSql = "select * from " + t.name() + " where " + where;
        String twinSql = "select * from " + t.twin() + " where " + where;
        List<PhysicalOlapScanOperator> scans = new ArrayList<>();
        List<PhysicalOlapScanOperator> twinScans = new ArrayList<>();
        if (!collectScans(getExecPlan(twinSql).getPhysicalPlan(), twinScans)) {
            return false;
        }
        // The twin plans the clause, so the partitioned table must plan it too.
        OptExpression partitionedPlan;
        try {
            partitionedPlan = getExecPlan(partitionedSql).getPhysicalPlan();
        } catch (Exception e) {
            failures.add(partitionedSql + "\n  fails to plan, while the twin plans it: " + e);
            return true;
        }
        if (!collectScans(partitionedPlan, scans)) {
            return false;
        }

        Layout layout = LAYOUTS.get(t.name());
        List<Set<Integer>> selected = new ArrayList<>();
        for (PhysicalOlapScanOperator scan : scans) {
            Set<Integer> indexes = new TreeSet<>();
            for (Long id : scan.getSelectedPartitionId()) {
                Integer index = layout.idToIndex().get(id);
                if (index != null) {
                    indexes.add(index);
                }
            }
            selected.add(indexes);
        }

        boolean refsK1 = where.contains("k1");
        boolean refsV1 = where.contains("v1");
        List<Long> pValues = new ArrayList<>(pool);
        if (t.nullable()) {
            pValues.add(null);
        }
        List<Long> k1Values = refsK1 ? withNeighbours(OTHER_CONSTANTS, false) : List.of(0L);
        List<Long> v1Values = refsV1 ? withNeighbours(OTHER_CONSTANTS, true) : List.of(0L);

        for (Long p : pValues) {
            int partition = layout.partitionOf(p);
            if (partition < 0) {
                continue;
            }
            for (Long k1 : k1Values) {
                for (Long v1 : v1Values) {
                    Map<String, Long> row = new HashMap<>();
                    row.put("k1", k1);
                    row.put("p", p);
                    row.put("v1", v1);

                    boolean expected = false;
                    for (PhysicalOlapScanOperator twinScan : twinScans) {
                        expected |= isTrue(twinScan.getPredicate(), row);
                    }
                    boolean actual = false;
                    for (int s = 0; s < scans.size(); s++) {
                        if (selected.get(s).contains(partition) && isTrue(scans.get(s).getPredicate(), row)) {
                            actual = true;
                        }
                    }
                    if (expected != actual) {
                        failures.add(describe(t, partitionedSql, row, partition, expected, scans, selected));
                        return true;
                    }
                }
            }
        }
        return true;
    }

    private static String describe(TableDef t, String sql, Map<String, Long> row, int partition, boolean expected,
                                   List<PhysicalOlapScanOperator> scans, List<Set<Integer>> selected) {
        StringBuilder sb = new StringBuilder();
        sb.append(sql).append("\n  row: k1=").append(row.get("k1"))
                .append(", p=").append(row.get("p") == null ? "NULL" : rawLiteral(t.type(), row.get("p")))
                .append(", v1=").append(row.get("v1")).append(" (partition p").append(partition).append(")")
                .append(expected ? "\n  the twin returns it, the partitioned plan does not"
                        : "\n  the partitioned plan returns it, the twin does not");
        for (int s = 0; s < scans.size(); s++) {
            PhysicalOlapScanOperator scan = scans.get(s);
            sb.append("\n  scan: partitions=").append(selected.get(s))
                    .append(", predicate=").append(scan.getPredicate())
                    .append(", dropped=").append(scan.getPrunedPartitionPredicates());
        }
        return sb.toString();
    }

    private static boolean collectScans(OptExpression expression, List<PhysicalOlapScanOperator> scans) {
        if (expression.getOp() instanceof PhysicalFilterOperator) {
            return false;
        }
        if (expression.getOp() instanceof PhysicalOlapScanOperator scan) {
            scans.add(scan);
        }
        for (OptExpression input : expression.getInputs()) {
            if (!collectScans(input, scans)) {
                return false;
            }
        }
        return true;
    }

    // SQL semantics: a row passes a predicate only if the predicate is TRUE, not NULL.
    private static boolean isTrue(ScalarOperator predicate, Map<String, Long> row) {
        if (predicate == null) {
            return true;
        }
        ScalarOperator bound = predicate.clone().accept(new BaseScalarOperatorShuttle() {
            @Override
            public ScalarOperator visitVariableReference(ColumnRefOperator variable, Void context) {
                String name = variable.getName().toLowerCase();
                if (!row.containsKey(name)) {
                    throw new IllegalStateException("no value for " + variable + " in " + predicate);
                }
                return constant(variable.getType(), row.get(name));
            }
        }, null);
        ScalarOperator value = new ScalarOperatorRewriter().rewrite(bound, ScalarOperatorRewriter.DEFAULT_REWRITE_RULES);
        if (!(value instanceof ConstantOperator constant)) {
            throw new IllegalStateException("cannot fold " + bound + " (from " + predicate + ") to a constant: " + value);
        }
        return !constant.isNull() && constant.getType().isBoolean() && constant.getBoolean();
    }

    private static ConstantOperator constant(Type type, Long value) {
        if (value == null) {
            return ConstantOperator.createNull(type);
        }
        if (type.isDate()) {
            return ConstantOperator.createDate(LocalDate.ofEpochDay(value).atStartOfDay());
        }
        if (type.isStringType()) {
            return ConstantOperator.createVarchar(LocalDate.ofEpochDay(value).toString());
        }
        if (type.isDatetime()) {
            return ConstantOperator.createDatetime(toDateTime(value));
        }
        if (type.isBigint()) {
            return ConstantOperator.createBigint(value);
        }
        if (type.isInt()) {
            return ConstantOperator.createInt(Math.toIntExact(value));
        }
        throw new IllegalStateException("unexpected column type " + type);
    }

    // Values on and next to every partition bound, below the first bound and above the last finite one.
    private static List<Long> partitionValuePool(TableDef t) {
        Set<Long> values = new TreeSet<>();
        long second = t.type() == PType.DATETIME ? 1_000_000L : 1L;
        long far = t.type() == PType.DATETIME ? 86_400_000_000L * 40 : 400L;
        List<Long> finite = t.bounds().stream().filter(b -> b != MAXVALUE).toList();
        for (long b : finite) {
            for (long d : new long[] {-second, -1, 0, 1, second}) {
                values.add(b + d);
            }
        }
        values.add(finite.get(0) - far);
        values.add(finite.get(finite.size() - 1) + far);
        long min = switch (t.type()) {
            case DATE, DATE_STRING -> day("0000-01-01");
            case DATETIME -> micros("0000-01-01 00:00:00");
            default -> Long.MIN_VALUE;
        };
        values.removeIf(v -> v < min);
        return new ArrayList<>(values);
    }

    private static List<Long> withNeighbours(List<Long> constants, boolean withNull) {
        Set<Long> values = new TreeSet<>();
        for (long c : constants) {
            values.add(c - 1);
            values.add(c);
            values.add(c + 1);
        }
        List<Long> result = new ArrayList<>(values);
        if (withNull) {
            result.add(null);
        }
        return result;
    }

    // ---------------------------------------------------------------------------------------------------------
    // WHERE clause generator
    // ---------------------------------------------------------------------------------------------------------

    private static String randomWhere(TableDef t, List<Long> pool, Random random) {
        int atoms = 1 + random.nextInt(3);
        List<String> conjuncts = new ArrayList<>();
        for (int i = 0; i < atoms; i++) {
            int kind = random.nextInt(10);
            String atom;
            if (kind < 6) {
                atom = partitionColumnAtom(t, pool, random);
            } else if (kind < 8) {
                atom = otherColumnAtom(random);
            } else if (kind < 9) {
                atom = "(" + randomAtom(t, pool, random) + " OR " + randomAtom(t, pool, random) + ")";
            } else {
                atom = "NOT (" + randomAtom(t, pool, random) + ")";
            }
            conjuncts.add(atom);
        }
        return String.join(" AND ", conjuncts);
    }

    private static String randomAtom(TableDef t, List<Long> pool, Random random) {
        return random.nextInt(3) < 2 ? partitionColumnAtom(t, pool, random) : otherColumnAtom(random);
    }

    private static String otherColumnAtom(Random random) {
        String column = random.nextBoolean() ? "v1" : "k1";
        int kind = random.nextInt(6);
        if (kind == 0) {
            return column + (random.nextBoolean() ? " IS NULL" : " IS NOT NULL");
        }
        return column + " " + pick(OPS, random) + " " + pick(OTHER_CONSTANTS, random);
    }

    private static String partitionColumnAtom(TableDef t, List<Long> pool, Random random) {
        String c1 = literal(t.type(), pick(pool, random));
        String c2 = literal(t.type(), pick(pool, random));
        switch (random.nextInt(12)) {
            case 0:
                return "p IN (" + c1 + ", " + c2 + ")";
            case 1:
                return "p NOT IN (" + c1 + ", " + c2 + ")";
            case 2:
                return random.nextBoolean() ? "p IS NULL" : "p IS NOT NULL";
            case 3:
                return "p BETWEEN " + c1 + " AND " + c2;
            case 4:
                return "ifnull(p, " + c1 + ") " + pick(OPS, random) + " " + c2;
            case 5:
                return mismatchedTypeAtom(t, pick(pool, random), random);
            default:
                return "p " + pick(OPS, random) + " " + c1;
        }
    }

    // Predicates whose column or constant side is not of the partition column's type.
    private static String mismatchedTypeAtom(TableDef t, long value, Random random) {
        String op = pick(OPS, random);
        switch (t.type()) {
            case INT:
            case BIGINT:
                switch (random.nextInt(4)) {
                    case 0:
                        return "p " + op + " " + value + ".5";
                    case 1:
                        return "cast(p as largeint) " + op + " " + value;
                    case 2:
                        return "p + 1 " + op + " " + value;
                    default:
                        return "cast(p as string) " + op + " '" + value + "'";
                }
            case DATE:
                switch (random.nextInt(3)) {
                    case 0:
                        return "p " + op + " '" + rawLiteral(PType.DATE, value) + " 00:00:01'";
                    case 1:
                        return "cast(p as datetime) " + op + " '" + rawLiteral(PType.DATE, value) + " 12:00:00'";
                    default:
                        return "p " + op + " date_add(" + literal(PType.DATE, value) + ", 1)";
                }
            case DATE_STRING:
                // Not generated yet: a string bound with a time part, as in p < '2020-01-03 00:00:00'. On a
                // str2date partition it either fails to plan (NumberFormatException) or prunes away the partition
                // of '2020-01-03', which compares below that bound as a string. Both are known and fixed apart.
                return random.nextBoolean()
                        ? "str2date(p, '%Y-%m-%d') " + op + " '" + rawLiteral(PType.DATE, value) + "'"
                        : "cast(p as date) " + op + " '" + rawLiteral(PType.DATE, value) + "'";
            case DATETIME:
                switch (random.nextInt(3)) {
                    case 0:
                        return "p " + op + " '" + toDateTime(value).toLocalDate() + "'";
                    case 1:
                        return "date(p) " + op + " '" + toDateTime(value).toLocalDate() + "'";
                    default:
                        return "date_trunc('day', p) " + op + " " + literal(PType.DATETIME, value);
                }
            default:
                throw new IllegalStateException();
        }
    }

    private static <T> T pick(List<T> values, Random random) {
        return values.get(random.nextInt(values.size()));
    }

    // ---------------------------------------------------------------------------------------------------------
    // Ordinals
    // ---------------------------------------------------------------------------------------------------------

    private static final DateTimeFormatter MICROS_FORMAT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS");

    private static long day(String date) {
        return LocalDate.parse(date).toEpochDay();
    }

    private static long micros(String dateTime) {
        LocalDateTime value = LocalDateTime.parse(dateTime.replace(' ', 'T'));
        return value.toEpochSecond(ZoneOffset.UTC) * 1_000_000L + value.getNano() / 1000;
    }

    private static LocalDateTime toDateTime(long micros) {
        return LocalDateTime.ofEpochSecond(Math.floorDiv(micros, 1_000_000L),
                (int) Math.floorMod(micros, 1_000_000L) * 1000, ZoneOffset.UTC);
    }

    private static String rawLiteral(PType type, long value) {
        switch (type) {
            case DATE:
            case DATE_STRING:
                return LocalDate.ofEpochDay(value).toString();
            case DATETIME:
                return MICROS_FORMAT.format(toDateTime(value));
            default:
                return Long.toString(value);
        }
    }

    private static String literal(PType type, long value) {
        return type == PType.INT || type == PType.BIGINT ? rawLiteral(type, value) : "'" + rawLiteral(type, value) + "'";
    }
}
