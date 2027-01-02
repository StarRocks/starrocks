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

import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.common.FeConstants;
import com.starrocks.common.tvr.TvrTableSnapshot;
import com.starrocks.connector.GetRemoteFilesParams;
import com.starrocks.connector.HdfsEnvironment;
import com.starrocks.connector.RemoteFileInfo;
import com.starrocks.connector.iceberg.hive.IcebergHiveCatalog;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.physical.PhysicalFilterOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalOlapScanOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.LikePredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.BaseScalarOperatorShuttle;
import com.starrocks.sql.optimizer.rewrite.ScalarOperatorRewriter;
import com.starrocks.sql.plan.PlanTestBase;
import com.starrocks.type.DateType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.VarcharType;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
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
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static com.starrocks.connector.iceberg.IcebergCatalogProperties.HIVE_METASTORE_URIS;
import static com.starrocks.connector.iceberg.IcebergCatalogProperties.ICEBERG_CATALOG_TYPE;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Checks the file pruning of an Iceberg scan over identity partitions, and the metadata-only DELETE, against the
 * partition values themselves.
 * <p>
 * A random WHERE clause over the partition columns is planned on an unpartitioned OLAP table with the same columns,
 * which gives the conjuncts as the optimizer hands them to a scan. A real Iceberg table is created with one data file
 * per random partition, NULL values and strings that a CAST does not convert included. Each conjunct is then folded on
 * the values of every partition, as the backend evaluates it on the rows of the file, and:
 *
 * <ul>
 *   <li>a file {@link IcebergMetadata#getRemoteFiles} leaves out: the conjuncts together are not TRUE on its
 *       partition (the pushed Iceberg expression, its function preimages and the residual evaluated on partition
 *       values together must not drop a matching file);</li>
 *   <li>when {@link IcebergMetadata#canDeleteUsingMetadata} accepts the clause as a DELETE predicate,
 *       {@link IcebergMetadata#executeMetadataDelete} removes exactly the files on whose partition the clause is TRUE:
 *       a file removed for a partition it is not TRUE on loses rows, a file kept for a partition it is TRUE on keeps
 *       rows the DELETE should have removed.</li>
 * </ul>
 * Both run with Iceberg function predicate pruning off and on.
 * <p>
 * A metadata delete with a LIKE fails in Iceberg when a p_s partition value is NULL; it must then remove nothing.
 * <p>
 * A conjunct that does not fold to a constant on some partition leaves that partition unchecked.
 */
public class IcebergPartitionPruningPropertyTest extends PlanTestBase {
    private static final int CASES = Integer.getInteger("iceberg.partition.property.cases", 300);
    private static final long SEED = Long.getLong("iceberg.partition.property.seed", 20261229L);

    private static final String CATALOG_NAME = "iceberg_catalog";
    private static final List<String> STRINGS =
            List.of("1", "2", "10", "01", "-1", "abc", "", "2024-01-01", "2024-01-02", "a", "b");
    private static final List<Integer> INTS = List.of(-1, 0, 1, 2, 10);
    private static final List<LocalDate> DATES = List.of(LocalDate.of(2023, 12, 31), LocalDate.of(2024, 1, 1),
            LocalDate.of(2024, 1, 2), LocalDate.of(2024, 2, 1));
    private static final List<String> OPS = List.of("=", "<", "<=", ">", ">=", "!=", "<=>");

    private static final Schema SCHEMA = new Schema(
            Types.NestedField.optional(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "p_s", Types.StringType.get()),
            Types.NestedField.optional(3, "p_i", Types.IntegerType.get()),
            Types.NestedField.optional(4, "p_d", Types.DateType.get()));
    private static final PartitionSpec SPEC =
            PartitionSpec.builderFor(SCHEMA).identity("p_s").identity("p_i").identity("p_d").build();
    private static final List<Column> COLUMNS = List.of(new Column("id", IntegerType.INT),
            new Column("p_s", VarcharType.VARCHAR), new Column("p_i", IntegerType.INT),
            new Column("p_d", DateType.DATE));

    private static final Map<String, Integer> SKIPS = new TreeMap<>();
    private static ExecutorService executor;

    @TempDir
    static File temporary;

    private enum Verdict { TRUE, FALSE, NULL, UNKNOWN }

    // One partition: a value per partition column, null for the NULL partition value.
    private record Partition(String s, Integer i, LocalDate d) {
    }

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        FeConstants.runningUnitTest = true;
        executor = Executors.newSingleThreadExecutor();
        starRocksAssert.withTable("CREATE TABLE ipp_t (id INT NULL, p_s STRING NULL, p_i INT NULL, "
                + "p_d DATE NULL) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 "
                + "PROPERTIES ('replication_num' = '1')");
    }

    @AfterAll
    public static void afterClass() {
        executor.shutdownNow();
    }

    @Test
    public void testPruningAndMetadataDeleteHoldOnThePartitionValues() throws Exception {
        Random random = new Random(SEED);
        List<String> failures = new ArrayList<>();
        int checked = 0;
        int skipped = 0;
        int[] deletes = {0};
        int[] unknown = {0};
        boolean saved = connectContext.getSessionVariable().isEnableIcebergFunctionPredicatePruning();
        try {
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
                for (boolean functionPruning : new boolean[] {false, true}) {
                    if (failure == null) {
                        connectContext.getSessionVariable().setEnableIcebergFunctionPredicatePruning(functionPruning);
                        failure = checkCase(c, where, conjuncts, partitions, functionPruning, deletes, unknown);
                    }
                }
                if (failure != null) {
                    failures.add(failure);
                }
            }
        } finally {
            connectContext.getSessionVariable().setEnableIcebergFunctionPredicatePruning(saved);
        }
        System.out.printf("IcebergPartitionPruningPropertyTest: seed %d, %d cases checked, %d skipped, "
                + "%d metadata deletes, %d (conjunct, partition) pairs did not fold%n",
                SEED, checked, skipped, deletes[0], unknown[0]);
        System.out.println("IcebergPartitionPruningPropertyTest skips: " + SKIPS);
        assertTrue(failures.isEmpty(), failures.size() + " failure(s), seed " + SEED + ", checked " + checked
                + ":\n" + String.join("\n\n", failures));
    }

    // The conjuncts on partition columns of the scan, or null when the clause does not plan to a single scan.
    private List<ScalarOperator> planConjuncts(String where) throws Exception {
        OptExpression plan;
        try {
            plan = getExecPlan("select * from ipp_t where " + where).getPhysicalPlan();
        } catch (Exception e) {
            String message = String.valueOf(e.getMessage());
            SKIPS.merge("plan error: " + e.getClass().getSimpleName() + " "
                    + message.replaceAll("[0-9]+", "N").substring(0, Math.min(60, message.length())), 1, Integer::sum);
            return null;
        }
        List<PhysicalOlapScanOperator> scans = new ArrayList<>();
        List<ScalarOperator> predicates = new ArrayList<>();
        collectPredicates(plan, scans, predicates);
        if (scans.size() != 1) {
            SKIPS.merge("scans=" + scans.size(), 1, Integer::sum);
            return null;
        }
        List<ScalarOperator> conjuncts = new ArrayList<>();
        for (ScalarOperator predicate : predicates) {
            for (ScalarOperator conjunct : Utils.extractConjuncts(predicate)) {
                List<ColumnRefOperator> refs = Utils.extractColumnRef(conjunct);
                if (!refs.isEmpty() && refs.stream().allMatch(ref -> ref.getName().startsWith("p_"))) {
                    conjuncts.add(conjunct);
                }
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
        if ((expression.getOp() instanceof PhysicalFilterOperator
                || expression.getOp() instanceof PhysicalOlapScanOperator)
                && expression.getOp().getPredicate() != null) {
            predicates.add(expression.getOp().getPredicate());
        }
        for (OptExpression input : expression.getInputs()) {
            collectPredicates(input, scans, predicates);
        }
    }

    private String checkCase(int caseId, String where, List<ScalarOperator> conjuncts, List<Partition> partitions,
                             boolean functionPruning, int[] deletes, int[] unknown) throws Exception {
        Map<String, ColumnRefOperator> refs = new HashMap<>();
        for (ScalarOperator conjunct : conjuncts) {
            for (ColumnRefOperator ref : Utils.extractColumnRef(conjunct)) {
                refs.put(ref.getName(), ref);
            }
        }
        // verdicts[c][p]: conjunct c on partition p; all[p]: the conjuncts together
        Verdict[][] verdicts = new Verdict[conjuncts.size()][partitions.size()];
        Verdict[] all = new Verdict[partitions.size()];
        for (int p = 0; p < partitions.size(); p++) {
            Map<ColumnRefOperator, ConstantOperator> binding = binding(refs.values(), partitions.get(p));
            all[p] = Verdict.TRUE;
            for (int c = 0; c < conjuncts.size(); c++) {
                verdicts[c][p] = evaluate(conjuncts.get(c), binding);
                all[p] = and(all[p], verdicts[c][p]);
            }
            if (all[p] == Verdict.UNKNOWN) {
                unknown[0]++;
            }
        }

        ScalarOperator predicate = Utils.compoundAnd(conjuncts);
        String tableName = "ipp_" + caseId + (functionPruning ? "_f" : "");
        TestTables.TestTable nativeTable = createTable(tableName, partitions);
        IcebergMetadata metadata = newMetadata();
        IcebergTable table = icebergTable(nativeTable);

        Set<String> kept = new HashSet<>();
        List<RemoteFileInfo> files = metadata.getRemoteFiles(table, GetRemoteFilesParams.newBuilder()
                .setTableVersionRange(TvrTableSnapshot.of(Optional.of(nativeTable.currentSnapshot().snapshotId())))
                .setPredicate(predicate).setFieldNames(Lists.newArrayList()).build());
        for (RemoteFileInfo file : files) {
            kept.add(((IcebergRemoteFileInfo) file).getFileScanTask().file().location());
        }
        for (int p = 0; p < partitions.size(); p++) {
            if (all[p] == Verdict.TRUE && !kept.contains(path(p))) {
                return describe("scan pruned the file of a partition the conjuncts are TRUE on", where, conjuncts,
                        partitions, p, verdicts, all, functionPruning, kept);
            }
        }

        if (!metadata.canDeleteUsingMetadata(table, predicate)) {
            return null;
        }
        deletes[0]++;
        try {
            metadata.executeMetadataDelete(table, predicate, connectContext);
        } catch (Exception e) {
            if (hasLike(predicate) && partitions.stream().anyMatch(partition -> partition.s() == null)) {
                SKIPS.merge("metadata delete with LIKE on a NULL partition", 1, Integer::sum);
                nativeTable.refresh();
                try (CloseableIterable<FileScanTask> tasks = nativeTable.newScan().planFiles()) {
                    return Iterables.size(tasks) == partitions.size() ? null
                            : describe("failed metadata delete removed files", where, conjuncts, partitions, -1,
                            verdicts, all, functionPruning, kept);
                }
            }
            return describe("metadata delete was accepted but failed: " + e.getMessage(), where, conjuncts,
                    partitions, -1, verdicts, all, functionPruning, kept);
        }
        nativeTable.refresh();
        Set<String> remaining = new HashSet<>();
        try (CloseableIterable<FileScanTask> tasks = nativeTable.newScan().planFiles()) {
            for (FileScanTask task : tasks) {
                remaining.add(task.file().location());
            }
        }
        for (int p = 0; p < partitions.size(); p++) {
            if (all[p] == Verdict.UNKNOWN) {
                continue;
            }
            boolean removed = !remaining.contains(path(p));
            if (removed && all[p] != Verdict.TRUE) {
                return describe("metadata delete removed the file of a partition the predicate is " + all[p] + " on",
                        where, conjuncts, partitions, p, verdicts, all, functionPruning, remaining);
            }
            if (!removed && all[p] == Verdict.TRUE) {
                return describe("metadata delete kept the file of a partition the predicate is TRUE on", where,
                        conjuncts, partitions, p, verdicts, all, functionPruning, remaining);
            }
        }
        return null;
    }

    private static boolean hasLike(ScalarOperator operator) {
        return operator instanceof LikePredicateOperator
                || operator.getChildren().stream().anyMatch(IcebergPartitionPruningPropertyTest::hasLike);
    }

    private static TestTables.TestTable createTable(String name, List<Partition> partitions) {
        TestTables.TestTable table = TestTables.create(temporary, name, SCHEMA, SPEC, 2);
        var append = table.newAppend();
        for (int p = 0; p < partitions.size(); p++) {
            Partition partition = partitions.get(p);
            PartitionData data = new PartitionData(SPEC.partitionType());
            data.set(0, partition.s());
            data.set(1, partition.i());
            data.set(2, partition.d() == null ? null : (int) partition.d().toEpochDay());
            DataFile file = DataFiles.builder(SPEC).withPath(path(p)).withFileSizeInBytes(100)
                    .withRecordCount(10).withPartition(data).build();
            append.appendFile(file);
        }
        append.commit();
        table.refresh();
        return table;
    }

    private static String path(int partition) {
        return "/ipp/data-" + partition + ".parquet";
    }

    private static IcebergMetadata newMetadata() {
        Map<String, String> config = new HashMap<>();
        // a metastore that does not exist: the tables are not loaded through the catalog
        config.put(HIVE_METASTORE_URIS, "thrift://188.122.12.1:8732");
        config.put(ICEBERG_CATALOG_TYPE, "hive");
        IcebergHiveCatalog catalog = new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), config);
        return new IcebergMetadata(CATALOG_NAME, new HdfsEnvironment(), catalog, executor,
                new IcebergCatalogProperties(config));
    }

    private static IcebergTable icebergTable(TestTables.TestTable nativeTable) {
        return new IcebergTable(1, "ipp", CATALOG_NAME, "resource_name", "iceberg_db", nativeTable.name(), "",
                new ArrayList<>(COLUMNS), nativeTable, Maps.newHashMap());
    }

    private static Map<ColumnRefOperator, ConstantOperator> binding(Iterable<ColumnRefOperator> columns,
                                                                     Partition partition) {
        Map<ColumnRefOperator, ConstantOperator> binding = new HashMap<>();
        for (ColumnRefOperator column : columns) {
            ConstantOperator value = switch (column.getName()) {
                case "p_s" -> partition.s() == null ? null : ConstantOperator.createVarchar(partition.s());
                case "p_i" -> partition.i() == null ? null : ConstantOperator.createInt(partition.i());
                default -> partition.d() == null ? null : ConstantOperator.createDate(partition.d().atStartOfDay());
            };
            binding.put(column, value == null ? ConstantOperator.createNull(column.getType()) : value);
        }
        return binding;
    }

    private static Verdict and(Verdict left, Verdict right) {
        if (left == Verdict.FALSE || right == Verdict.FALSE) {
            return Verdict.FALSE;
        }
        if (left == Verdict.UNKNOWN || right == Verdict.UNKNOWN) {
            return Verdict.UNKNOWN;
        }
        if (left == Verdict.NULL || right == Verdict.NULL) {
            return Verdict.NULL;
        }
        return Verdict.TRUE;
    }

    // The conjunct on one partition's values, as the backend evaluates it on the rows of the partition's file.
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
                                   List<Partition> partitions, int partition, Verdict[][] verdicts, Verdict[] all,
                                   boolean functionPruning, Set<String> files) {
        StringBuilder sb = new StringBuilder();
        sb.append("WHERE ").append(where).append("\n  ").append(problem)
                .append(functionPruning ? " (function predicate pruning on)" : "");
        if (partition >= 0) {
            sb.append("\n  partition ").append(partition).append(": ").append(show(partitions.get(partition)));
            sb.append("\n  conjuncts:");
            for (int c = 0; c < conjuncts.size(); c++) {
                sb.append("\n    ").append(conjuncts.get(c)).append(" -> ").append(verdicts[c][partition]);
            }
        } else {
            sb.append("\n  conjuncts: ").append(conjuncts);
        }
        sb.append("\n  partitions:");
        for (int p = 0; p < partitions.size(); p++) {
            sb.append("\n    ").append(p).append(": ").append(show(partitions.get(p))).append(" -> ").append(all[p])
                    .append(files.contains(path(p)) ? "" : " (file gone)");
        }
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
        return switch (random.nextInt(21)) {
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
            case 15 -> "p_s like '" + pick(List.of("1%", "a%", "%", "2024%", "_", "2024-01-0_"), random) + "'";
            case 16 -> "cast(p_s as char(1)) = '" + pick(List.of("1", "a", "2"), random) + "'";
            case 17 -> "cast(p_s as int) in (" + n + ", " + pick(INTS, random) + ")";
            case 18 -> "cast(p_s as datetime) " + op + " '" + pick(DATES, random) + " 00:00:00'";
            case 19 -> "starts_with(p_s, '" + pick(List.of("1", "a", "2024", ""), random) + "')";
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
        return switch (random.nextInt(14)) {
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
            case 12 -> "date_format(p_d, '%Y-%m') = '" + pick(List.of("2024-01", "2023-12", "2024-02"), random) + "'";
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
