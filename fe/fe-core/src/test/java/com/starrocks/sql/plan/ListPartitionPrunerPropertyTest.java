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

import com.starrocks.catalog.ListPartitionInfo;
import com.starrocks.common.FeConstants;
import com.starrocks.sql.ast.expression.DateLiteral;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.physical.PhysicalFilterOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalOlapScanOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.BaseScalarOperatorShuttle;
import com.starrocks.sql.optimizer.rewrite.ExternalScanPredicates;
import com.starrocks.sql.optimizer.rewrite.FunctionPreimage;
import com.starrocks.sql.optimizer.rewrite.ScalarOperatorRewriter;
import com.starrocks.sql.optimizer.rule.transformation.ListPartitionPruner;
import com.starrocks.type.DateType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.Type;
import com.starrocks.type.VarcharType;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentNavigableMap;
import java.util.concurrent.ConcurrentSkipListMap;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Checks {@link ListPartitionPruner} as an external (Hive) scan uses it, against the partition values themselves.
 * <p>
 * A random WHERE clause over the partition columns is planned on an unpartitioned table, which gives the conjuncts as
 * the optimizer hands them to a scan. They are pruned over random Hive-style partitions: one value per column, NULL
 * included, and strings that a CAST does not convert. The pruner runs with and without partition expression pruning.
 * Each conjunct is then folded on the values of every partition, as the backend would evaluate it on the partition's
 * rows, and the pruner's answers must hold:
 *
 * <ul>
 *   <li>a pruned partition: the conjuncts together are not TRUE on it;</li>
 *   <li>a conjunct not in {@link ListPartitionPruner#getNoEvalConjuncts()} is not sent to the backend, so it must be
 *       TRUE on every selected partition;</li>
 *   <li>a conjunct the statistics take as applied exactly (not inexact, and evaluated or fully applied, as in
 *       ScanAppliedConjuncts) must also be TRUE on every selected partition;</li>
 *   <li>with {@link ListPartitionPruner#isKeptByExactConjuncts()}, every partition on which those conjuncts are all
 *       TRUE is selected.</li>
 * </ul>
 * With partition expression pruning on, the pruner is also given the function preimages, as Hive scans get them by
 * default. The pruning is checked against the scan's conjuncts alone.
 * <p>
 * The same clause is also pruned over OLAP-style LIST partitions with several value tuples each. An OLAP scan keeps
 * its conjuncts, so there only the pruning is checked.
 * <p>
 * A conjunct that does not fold to a constant on some partition leaves that partition unchecked.
 */
public class ListPartitionPrunerPropertyTest extends PlanTestBase {
    private static final int CASES = Integer.getInteger("list.partition.property.cases", 2000);
    private static final long SEED = Long.getLong("list.partition.property.seed", 20261222L);

    private static final List<String> STRINGS =
            List.of("1", "2", "10", "01", "-1", "abc", "", "2024-01-01", "2024-01-02", "a", "b");
    private static final List<Integer> INTS = List.of(-1, 0, 1, 2, 10);
    private static final List<LocalDate> DATES = List.of(LocalDate.of(2023, 12, 31), LocalDate.of(2024, 1, 1),
            LocalDate.of(2024, 1, 2), LocalDate.of(2024, 2, 1));
    private static final List<String> OPS = List.of("=", "<", "<=", ">", ">=", "!=", "<=>");

    private static final Map<String, Integer> SKIPS = new TreeMap<>();

    private enum Verdict { TRUE, FALSE, NULL, UNKNOWN }

    // One Hive partition: a value per partition column, null for the NULL partition value.
    private record Partition(String s, Integer i, LocalDate d) {
    }

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        FeConstants.runningUnitTest = true;
        connectContext.getSessionVariable().setEnableHiveFunctionPredicatePruning(true);
        starRocksAssert.withTable("CREATE TABLE lpp_t (k1 INT NOT NULL, p_s VARCHAR(20) NULL, p_i INT NULL, "
                + "p_d DATE NULL) DUPLICATE KEY(k1) DISTRIBUTED BY HASH(k1) BUCKETS 1 "
                + "PROPERTIES ('replication_num' = '1')");
    }

    @Test
    public void testPrunerAnswersHoldOnThePartitionValues() throws Exception {
        Random random = new Random(SEED);
        List<String> failures = new ArrayList<>();
        int checked = 0;
        int skipped = 0;
        int[] unknown = {0};
        for (int c = 0; c < CASES && failures.size() < 30; c++) {
            String where = randomWhere(random);
            List<Partition> partitions = randomPartitions(random);
            List<ScalarOperator> conjuncts = planConjuncts(where);
            if (conjuncts == null) {
                skipped++;
                continue;
            }
            checked++;
            String failure = null;
            for (boolean expressionPruning : new boolean[] {false, true}) {
                if (failure == null) {
                    failure = checkCase(where, conjuncts, partitions, expressionPruning, unknown);
                }
            }
            if (failure == null) {
                failure = checkMultiValueCase(where, conjuncts, randomMultiValuePartitions(random), unknown);
            }
            if (failure != null) {
                failures.add(failure);
            }
        }
        System.out.printf("ListPartitionPrunerPropertyTest: seed %d, %d cases checked, %d skipped, "
                + "%d (conjunct, partition) pairs did not fold%n", SEED, checked, skipped, unknown[0]);
        System.out.println("ListPartitionPrunerPropertyTest skips: " + SKIPS);
        assertTrue(failures.isEmpty(), failures.size() + " failure(s), seed " + SEED + ", checked " + checked
                + ":\n" + String.join("\n\n", failures));
    }

    // The conjuncts on partition columns of the scan, or null when the clause does not plan to a single scan.
    private List<ScalarOperator> planConjuncts(String where) throws Exception {
        OptExpression plan;
        try {
            plan = getExecPlan("select * from lpp_t where " + where).getPhysicalPlan();
        } catch (Exception e) {
            SKIPS.merge("plan error: " + e.getClass().getSimpleName() + " " + String.valueOf(e.getMessage())
                    .replaceAll("[0-9]+", "N").substring(0, Math.min(60, String.valueOf(e.getMessage()).length())),
                    1, Integer::sum);
            return null;
        }
        // A Hive scan takes every conjunct; an OLAP plan may keep some in a filter above the scan.
        List<PhysicalOlapScanOperator> scans = new ArrayList<>();
        List<ScalarOperator> predicates = new ArrayList<>();
        collectPredicates(plan, scans, predicates);
        if (scans.size() != 1) {
            SKIPS.merge("scans=" + scans.size(), 1, Integer::sum);
            return null;
        }
        List<ScalarOperator> conjuncts = new ArrayList<>();
        for (ScalarOperator conjunct : predicates.stream().flatMap(p -> Utils.extractConjuncts(p).stream()).toList()) {
            // As OptExternalPartitionPruner#classifyConjuncts: a conjunct on partition columns only.
            List<ColumnRefOperator> refs = Utils.extractColumnRef(conjunct);
            if (!refs.isEmpty() && refs.stream().allMatch(ref -> ref.getName().startsWith("p_"))) {
                conjuncts.add(conjunct);
            }
        }
        if (conjuncts.isEmpty()) {
            SKIPS.merge("no partition conjunct", 1, Integer::sum);
            return null;
        }
        return conjuncts;
    }

    private static void collectPredicates(OptExpression expression, List<PhysicalOlapScanOperator> scans,
                                          List<ScalarOperator> predicates) {
        if (expression.getOp() instanceof PhysicalOlapScanOperator scan) {
            scans.add(scan);
        }
        if (expression.getOp() instanceof PhysicalFilterOperator
                || expression.getOp() instanceof PhysicalOlapScanOperator) {
            if (expression.getOp().getPredicate() != null) {
                predicates.add(expression.getOp().getPredicate());
            }
        }
        for (OptExpression input : expression.getInputs()) {
            collectPredicates(input, scans, predicates);
        }
    }

    private String checkCase(String where, List<ScalarOperator> scanConjuncts, List<Partition> partitions,
                             boolean expressionPruning, int[] unknown) throws Exception {
        Map<String, ColumnRefOperator> refs = new HashMap<>();
        for (ScalarOperator conjunct : scanConjuncts) {
            for (ColumnRefOperator ref : Utils.extractColumnRef(conjunct)) {
                refs.put(ref.getName(), ref);
            }
        }
        // Every partition column is known to the pruner, referenced or not.
        Map<ColumnRefOperator, ConcurrentNavigableMap<LiteralExpr, Set<Long>>> values = new HashMap<>();
        Map<ColumnRefOperator, Set<Long>> nulls = new HashMap<>();
        List<ColumnRefOperator> columns = partitionColumns(refs);
        for (ColumnRefOperator column : columns) {
            values.put(column, new ConcurrentSkipListMap<>());
            nulls.put(column, new HashSet<>());
        }
        for (int id = 0; id < partitions.size(); id++) {
            Partition partition = partitions.get(id);
            for (ColumnRefOperator column : columns) {
                LiteralExpr literal = literal(column.getName(), partition);
                if (literal == null) {
                    nulls.get(column).add((long) id);
                } else {
                    values.get(column).computeIfAbsent(literal, k -> new HashSet<>()).add((long) id);
                }
            }
        }

        // With function pruning on, which is the default for Hive, OptExternalPartitionPruner also hands the pruner
        // the preimages of function conjuncts (year(p) = 2024 gives a range on p). They prune but are never evaluated
        // on rows, so whether a partition may be pruned is decided by the scan's own conjuncts alone.
        List<ScalarOperator> conjuncts = new ArrayList<>(scanConjuncts);
        if (expressionPruning) {
            Set<ColumnRefOperator> columnSet = new HashSet<>(columns);
            FunctionPreimage.ColumnResolver resolver = (operand, kind) -> kind == FunctionPreimage.Kind.TEMPORAL
                    && operand instanceof ColumnRefOperator ref && columnSet.contains(ref);
            for (ScalarOperator preimage : ExternalScanPredicates.forPartitionPruning(
                    ExternalScanPredicates.Connector.HIVE, scanConjuncts, resolver, columnSet)) {
                List<ColumnRefOperator> preimageRefs = Utils.extractColumnRef(preimage);
                if (!preimageRefs.isEmpty() && columnSet.containsAll(preimageRefs)) {
                    conjuncts.add(preimage);
                }
            }
        }
        int scanConjunctCount = scanConjuncts.size();

        ListPartitionPruner pruner = new ListPartitionPruner(values, nulls, new ArrayList<>(conjuncts), null);
        if (expressionPruning) {
            pruner.enablePartitionExpressionPruning();
        }
        List<Long> pruned = pruner.prune();
        Set<Long> selected = new HashSet<>();
        for (long id = 0; id < partitions.size(); id++) {
            if (pruned == null || pruned.contains(id)) {
                selected.add(id);
            }
        }
        List<ScalarOperator> noEval = pruner.getNoEvalConjuncts();
        List<ScalarOperator> inexact = pruner.getInexactPruningConjuncts();
        List<ScalarOperator> fullyApplied = pruner.getFullyAppliedExpressionConjuncts();

        // verdicts[conjunct][partition]
        Verdict[][] verdicts = new Verdict[conjuncts.size()][partitions.size()];
        for (int c = 0; c < conjuncts.size(); c++) {
            for (int p = 0; p < partitions.size(); p++) {
                verdicts[c][p] = evaluate(conjuncts.get(c), binding(columns, partitions.get(p)));
                if (verdicts[c][p] == Verdict.UNKNOWN) {
                    unknown[0]++;
                }
            }
        }

        for (int p = 0; p < partitions.size(); p++) {
            if (!selected.contains((long) p)) {
                boolean allTrue = true;
                for (int c = 0; c < scanConjunctCount; c++) {
                    allTrue &= verdicts[c][p] == Verdict.TRUE;
                }
                if (allTrue) {
                    return describe("pruned a partition on which every conjunct of the scan is TRUE", where, conjuncts,
                            partitions, p, -1, verdicts, selected, pruner, expressionPruning);
                }
            }
        }
        List<Integer> exact = new ArrayList<>();
        for (int c = 0; c < conjuncts.size(); c++) {
            ScalarOperator conjunct = conjuncts.get(c);
            boolean evaluated = !noEval.contains(conjunct);
            boolean applied = !inexact.contains(conjunct) && (evaluated || fullyApplied.contains(conjunct));
            if (applied && !conjunct.isFromPredicateRangeDerive()) {
                exact.add(c);
            }
            for (int p = 0; p < partitions.size(); p++) {
                if (!selected.contains((long) p)) {
                    continue;
                }
                Verdict verdict = verdicts[c][p];
                if (verdict != Verdict.FALSE && verdict != Verdict.NULL) {
                    continue;
                }
                if (evaluated) {
                    return describe("does not send to the backend a conjunct that is " + verdict
                                    + " on a selected partition", where, conjuncts, partitions, p, c, verdicts,
                            selected, pruner, expressionPruning);
                }
                if (applied) {
                    return describe("takes as applied exactly a conjunct that is " + verdict
                                    + " on a selected partition", where, conjuncts, partitions, p, c, verdicts,
                            selected, pruner, expressionPruning);
                }
            }
        }
        if (pruner.isKeptByExactConjuncts()) {
            for (int p = 0; p < partitions.size(); p++) {
                if (selected.contains((long) p)) {
                    continue;
                }
                boolean allTrue = true;
                for (int c : exact) {
                    allTrue &= verdicts[c][p] == Verdict.TRUE;
                }
                if (allTrue) {
                    return describe("says the exact conjuncts keep the selected partitions, but they are all TRUE "
                                    + "on a pruned one", where, conjuncts, partitions, p, -1, verdicts, selected,
                            pruner, expressionPruning);
                }
            }
        }
        return null;
    }

    /**
     * An OLAP LIST partitioned table: a partition holds several value tuples, and its rows have one of them. The
     * conjuncts stay on the OLAP scan whatever the pruner says, so only the pruning is checked: no tuple of a pruned
     * partition makes every conjunct TRUE.
     */
    private String checkMultiValueCase(String where, List<ScalarOperator> conjuncts, List<List<Partition>> partitions,
                                       int[] unknown) throws Exception {
        Map<String, ColumnRefOperator> refs = new HashMap<>();
        for (ScalarOperator conjunct : conjuncts) {
            for (ColumnRefOperator ref : Utils.extractColumnRef(conjunct)) {
                refs.put(ref.getName(), ref);
            }
        }
        Map<ColumnRefOperator, ConcurrentNavigableMap<LiteralExpr, Set<Long>>> values = new HashMap<>();
        Map<ColumnRefOperator, Set<Long>> nulls = new HashMap<>();
        List<ColumnRefOperator> columns = partitionColumns(refs);
        for (ColumnRefOperator column : columns) {
            values.put(column, new ConcurrentSkipListMap<>());
            nulls.put(column, new HashSet<>());
        }
        for (int id = 0; id < partitions.size(); id++) {
            for (Partition tuple : partitions.get(id)) {
                for (ColumnRefOperator column : columns) {
                    LiteralExpr literal = literal(column.getName(), tuple);
                    if (literal == null) {
                        nulls.get(column).add((long) id);
                    } else {
                        values.get(column).computeIfAbsent(literal, k -> new HashSet<>()).add((long) id);
                    }
                }
            }
        }
        // As an OLAP table's ListPartitionInfo answers it: a partition with one value tuple.
        ListPartitionInfo partitionInfo = new ListPartitionInfo() {
            @Override
            public boolean isSingleValuePartition(long id) {
                return partitions.get((int) id).size() == 1;
            }
        };
        ListPartitionPruner pruner =
                new ListPartitionPruner(values, nulls, new ArrayList<>(conjuncts), null, partitionInfo);
        List<Long> pruned = pruner.prune();
        if (pruned == null) {
            return null;
        }
        for (int p = 0; p < partitions.size(); p++) {
            if (pruned.contains((long) p)) {
                continue;
            }
            for (Partition tuple : partitions.get(p)) {
                boolean allTrue = true;
                StringBuilder verdicts = new StringBuilder();
                for (ScalarOperator conjunct : conjuncts) {
                    Verdict verdict = evaluate(conjunct, binding(columns, tuple));
                    if (verdict == Verdict.UNKNOWN) {
                        unknown[0]++;
                    }
                    allTrue &= verdict == Verdict.TRUE;
                    verdicts.append("\n    ").append(conjunct).append(" -> ").append(verdict);
                }
                if (allTrue) {
                    StringBuilder sb = new StringBuilder();
                    sb.append("WHERE ").append(where)
                            .append("\n  the pruner pruned a multi-value partition with a tuple on which every "
                                    + "conjunct is TRUE")
                            .append("\n  partition ").append(p).append(":");
                    for (Partition t : partitions.get(p)) {
                        sb.append(" (").append(show(t)).append(")");
                    }
                    sb.append("\n  tuple: ").append(show(tuple)).append("\n  conjuncts:").append(verdicts)
                            .append("\n  selected ").append(pruned.size()).append(" of ").append(partitions.size());
                    return sb.toString();
                }
            }
        }
        return null;
    }

    private static List<ColumnRefOperator> partitionColumns(Map<String, ColumnRefOperator> referenced) {
        // Unreferenced partition columns get ids that the conjuncts do not use.
        List<ColumnRefOperator> columns = new ArrayList<>();
        int nextId = 1000;
        for (String name : List.of("p_s", "p_i", "p_d")) {
            ColumnRefOperator ref = referenced.get(name);
            if (ref == null) {
                Type type = name.equals("p_s") ? VarcharType.VARCHAR
                        : name.equals("p_i") ? IntegerType.INT : DateType.DATE;
                ref = new ColumnRefOperator(nextId++, type, name, true);
            }
            columns.add(ref);
        }
        return columns;
    }

    private static LiteralExpr literal(String column, Partition partition) throws Exception {
        return switch (column) {
            case "p_s" -> partition.s() == null ? null : new StringLiteral(partition.s());
            case "p_i" -> partition.i() == null ? null : new IntLiteral(partition.i(), IntegerType.INT);
            default -> partition.d() == null ? null
                    : new DateLiteral(partition.d().getYear(), partition.d().getMonthValue(),
                    partition.d().getDayOfMonth());
        };
    }

    private static Map<ColumnRefOperator, ConstantOperator> binding(List<ColumnRefOperator> columns,
                                                                     Partition partition) {
        Map<ColumnRefOperator, ConstantOperator> binding = new HashMap<>();
        for (ColumnRefOperator column : columns) {
            ConstantOperator value = switch (column.getName()) {
                case "p_s" -> partition.s() == null ? null : ConstantOperator.createVarchar(partition.s());
                case "p_i" -> partition.i() == null ? null : ConstantOperator.createInt(partition.i());
                default -> partition.d() == null ? null
                        : ConstantOperator.createDate(partition.d().atStartOfDay());
            };
            binding.put(column, value == null ? ConstantOperator.createNull(column.getType()) : value);
        }
        return binding;
    }

    // The conjunct on one partition's values, as the backend evaluates it on the partition's rows.
    private static Verdict evaluate(ScalarOperator conjunct, Map<ColumnRefOperator, ConstantOperator> binding) {
        ScalarOperator bound = conjunct.clone().accept(new BaseScalarOperatorShuttle() {
            @Override
            public ScalarOperator visitVariableReference(ColumnRefOperator variable, Void context) {
                ConstantOperator value = binding.get(variable);
                if (value == null) {
                    throw new IllegalStateException("no value for " + variable + " in " + conjunct);
                }
                return value;
            }
        }, null);
        ScalarOperatorRewriter rewriter = new ScalarOperatorRewriter();
        for (int round = 0; round < 8 && !(bound instanceof ConstantOperator); round++) {
            bound = rewriter.rewrite(bound, ScalarOperatorRewriter.DEFAULT_REWRITE_RULES);
            ScalarOperator nulled = bound.accept(CAST_FAILURE_TO_NULL, null);
            if (nulled == bound) {
                break;
            }
            bound = nulled;
        }
        if (!(bound instanceof ConstantOperator constant)) {
            return Verdict.UNKNOWN;
        }
        if (constant.isNull()) {
            return Verdict.NULL;
        }
        if (!constant.getType().isBoolean()) {
            return Verdict.UNKNOWN;
        }
        return constant.getBoolean() ? Verdict.TRUE : Verdict.FALSE;
    }

    // FoldConstantsRule keeps a CAST it cannot fold. The backend turns a string that does not convert to a number or
    // a date into NULL.
    private static final BaseScalarOperatorShuttle CAST_FAILURE_TO_NULL = new BaseScalarOperatorShuttle() {
        @Override
        public ScalarOperator visitCastOperator(CastOperator operator, Void context) {
            ScalarOperator rewritten = super.visitCastOperator(operator, context);
            if (rewritten instanceof CastOperator cast && cast.getChild(0) instanceof ConstantOperator child
                    && !child.isNull() && child.getType().isStringType()
                    && (cast.getType().isNumericType() || cast.getType().isDateType())) {
                Optional<ConstantOperator> value = cast.isImplicit() ? child.castTo(cast.getType())
                        : child.castToExplicitly(cast.getType());
                if (value.isEmpty()) {
                    return ConstantOperator.createNull(cast.getType());
                }
            }
            return rewritten;
        }
    };

    private static String describe(String problem, String where, List<ScalarOperator> conjuncts,
                                   List<Partition> partitions, int partition, int conjunct, Verdict[][] verdicts,
                                   Set<Long> selected, ListPartitionPruner pruner, boolean expressionPruning) {
        StringBuilder sb = new StringBuilder();
        sb.append("WHERE ").append(where)
                .append("\n  the pruner ").append(problem)
                .append(expressionPruning ? " (partition expression pruning on)" : "")
                .append("\n  partition ").append(partition).append(": ").append(show(partitions.get(partition)));
        if (conjunct >= 0) {
            sb.append("\n  conjunct: ").append(conjuncts.get(conjunct));
        }
        sb.append("\n  conjuncts:");
        for (int c = 0; c < conjuncts.size(); c++) {
            sb.append("\n    ").append(conjuncts.get(c)).append(" -> ").append(verdicts[c][partition]);
        }
        sb.append("\n  (a conjunct the WHERE clause does not have is a preimage the pruner was given)");
        sb.append("\n  selected ").append(selected.size())
                .append(" of ").append(partitions.size())
                .append(", noEval=").append(pruner.getNoEvalConjuncts())
                .append(", inexact=").append(pruner.getInexactPruningConjuncts())
                .append(", fullyApplied=").append(pruner.getFullyAppliedExpressionConjuncts())
                .append(", keptByExact=").append(pruner.isKeptByExactConjuncts());
        return sb.toString();
    }

    private static String show(Partition partition) {
        return "p_s=" + (partition.s() == null ? "NULL" : "'" + partition.s() + "'")
                + ", p_i=" + (partition.i() == null ? "NULL" : partition.i())
                + ", p_d=" + (partition.d() == null ? "NULL" : partition.d());
    }

    private static List<Partition> randomPartitions(Random random) {
        Set<Partition> partitions = new LinkedHashSet<>();
        int count = 6 + random.nextInt(10);
        for (int n = 0; n < count * 3 && partitions.size() < count; n++) {
            partitions.add(new Partition(
                    random.nextInt(7) == 0 ? null : pick(STRINGS, random),
                    random.nextInt(7) == 0 ? null : pick(INTS, random),
                    random.nextInt(7) == 0 ? null : pick(DATES, random)));
        }
        return new ArrayList<>(partitions);
    }

    private static List<List<Partition>> randomMultiValuePartitions(Random random) {
        List<List<Partition>> partitions = new ArrayList<>();
        int count = 3 + random.nextInt(6);
        for (int n = 0; n < count; n++) {
            List<Partition> tuples = new ArrayList<>();
            int size = 1 + random.nextInt(3);
            for (Partition tuple : randomPartitions(random)) {
                if (tuples.size() < size) {
                    tuples.add(tuple);
                }
            }
            partitions.add(tuples);
        }
        return partitions;
    }

    private static String randomWhere(Random random) {
        int parts = 1 + random.nextInt(3);
        List<String> conjuncts = new ArrayList<>();
        for (int n = 0; n < parts; n++) {
            conjuncts.add(randomPredicate(random, 2));
        }
        return String.join(" AND ", conjuncts);
    }

    private static String randomPredicate(Random random, int depth) {
        int kind = depth == 0 ? 0 : random.nextInt(10);
        if (kind == 7) {
            return "NOT (" + randomPredicate(random, depth - 1) + ")";
        }
        if (kind == 8) {
            return "(" + randomPredicate(random, depth - 1) + " OR " + randomPredicate(random, depth - 1) + ")";
        }
        if (kind == 9) {
            return "(" + randomPredicate(random, depth - 1) + " AND " + randomPredicate(random, depth - 1) + ")";
        }
        return switch (random.nextInt(4)) {
            case 0 -> stringAtom(random);
            case 1 -> intAtom(random);
            case 2 -> dateAtom(random);
            default -> multiColumnAtom(random);
        };
    }

    private static String stringAtom(Random random) {
        String s = "'" + pick(STRINGS, random) + "'";
        int n = pick(INTS, random);
        String d = "'" + pick(DATES, random) + "'";
        String op = pick(OPS, random);
        return switch (random.nextInt(19)) {
            case 0 -> "p_s " + op + " " + s;
            case 1 -> "p_s " + op + " " + n;
            case 2 -> "cast(p_s as int) " + op + " " + n;
            case 3 -> "cast(p_s as int) is not null";
            case 4 -> "cast(p_s as int) is null";
            case 5 -> "cast(p_s as date) " + op + " " + d;
            case 6 -> "cast(p_s as date) is not null";
            case 7 -> "p_s is null";
            case 8 -> "p_s is not null";
            case 9 -> "p_s in (" + s + ", '" + pick(STRINGS, random) + "')";
            case 10 -> "p_s not in (" + s + ", '" + pick(STRINGS, random) + "')";
            case 11 -> "substr(p_s, 1, 1) = '" + pick(List.of("1", "a", "2", "-"), random) + "'";
            case 12 -> "concat(p_s, 'x') = '" + pick(STRINGS, random) + "x'";
            case 13 -> "ifnull(p_s, 'z') " + op + " " + pick(List.of("'z'", s), random);
            case 14 -> "length(p_s) " + op + " " + pick(List.of(0, 1, 2, 10), random);
            case 15 -> "p_s like '" + pick(List.of("1%", "a%", "%", "2024%"), random) + "'";
            case 16 -> "cast(p_s as char(1)) = '" + pick(List.of("1", "a", "2"), random) + "'";
            case 17 -> "cast(p_s as int) in (" + n + ", " + pick(INTS, random) + ")";
            default -> "cast(p_s as bigint) " + op + " " + n;
        };
    }

    private static String intAtom(Random random) {
        int n = pick(INTS, random);
        String op = pick(OPS, random);
        return switch (random.nextInt(15)) {
            case 0 -> "p_i " + op + " " + n;
            case 1 -> "p_i " + op + " '" + n + "'";
            case 2 -> "p_i " + op + " " + pick(List.of("1.5", "0.5", "-0.5", "1.0"), random);
            case 3 -> "p_i in (" + n + ", " + pick(INTS, random) + ")";
            case 4 -> "p_i not in (" + n + ", " + pick(INTS, random) + ")";
            case 5 -> "p_i between " + n + " and " + pick(INTS, random);
            case 6 -> "p_i + 1 " + op + " " + n;
            case 7 -> "cast(p_i as string) = '" + pick(STRINGS, random) + "'";
            case 8 -> "abs(p_i) " + op + " " + n;
            case 9 -> "p_i is null";
            case 10 -> "p_i is not null";
            case 11 -> "ifnull(p_i, 0) " + op + " " + n;
            case 12 -> "p_i % 2 = " + pick(List.of(0, 1, -1), random);
            case 13 -> "p_i in ('" + n + "', 'abc')";
            default -> "cast(p_i as varchar) " + op + " '" + pick(STRINGS, random) + "'";
        };
    }

    private static String dateAtom(Random random) {
        String d = "'" + pick(DATES, random) + "'";
        String op = pick(OPS, random);
        return switch (random.nextInt(13)) {
            case 0 -> "p_d " + op + " " + d;
            case 1 -> "p_d " + op + " '" + pick(DATES, random) + " " + pick(List.of("00:00:00", "00:00:01",
                    "23:59:59"), random) + "'";
            case 2 -> "year(p_d) " + op + " " + pick(List.of(2023, 2024), random);
            case 3 -> "month(p_d) " + op + " " + pick(List.of(1, 2, 12), random);
            case 4 -> "date_trunc('month', p_d) " + op + " " + d;
            case 5 -> "cast(p_d as string) = " + d;
            case 6 -> "p_d in (" + d + ", '" + pick(DATES, random) + "')";
            case 7 -> "p_d between " + d + " and '" + pick(DATES, random) + "'";
            case 8 -> "date_add(p_d, 1) " + op + " " + d;
            case 9 -> "p_d is null";
            case 10 -> "datediff(p_d, '2024-01-01') " + op + " " + pick(List.of(0, 1, -1, 31), random);
            case 11 -> "p_d not in (" + d + ")";
            default -> "p_d " + op + " " + pick(List.of("'abc'", "'2024-01-01x'", "20240101"), random);
        };
    }

    private static String multiColumnAtom(Random random) {
        return switch (random.nextInt(5)) {
            case 0 -> "p_i = cast(p_s as int)";
            case 1 -> "p_i + length(p_s) " + pick(OPS, random) + " " + pick(INTS, random);
            case 2 -> "concat(p_s, cast(p_i as string)) = '" + pick(STRINGS, random) + pick(INTS, random) + "'";
            case 3 -> "(p_i = " + pick(INTS, random) + " OR p_s = '" + pick(STRINGS, random) + "')";
            default -> "(p_d = '" + pick(DATES, random) + "' OR cast(p_s as int) is not null)";
        };
    }

    private static <T> T pick(List<T> values, Random random) {
        return values.get(random.nextInt(values.size()));
    }
}
