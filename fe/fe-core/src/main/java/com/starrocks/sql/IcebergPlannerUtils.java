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

package com.starrocks.sql;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.connector.iceberg.IcebergMORParams;
import com.starrocks.connector.iceberg.IcebergMetadata;
import com.starrocks.connector.iceberg.IcebergRowDeltaSalt;
import com.starrocks.connector.iceberg.ScalarOperatorToIcebergExpr;
import com.starrocks.planner.ExchangeNode;
import com.starrocks.planner.IcebergScanNode;
import com.starrocks.planner.PlanFragment;
import com.starrocks.planner.PlanNode;
import com.starrocks.planner.SlotId;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.ast.QueryRelation;
import com.starrocks.sql.ast.expression.ArithmeticExpr;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.SlotRef;
<<<<<<< HEAD
=======
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.OptimizerFactory;
import com.starrocks.sql.optimizer.OptimizerOptions;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.base.ColumnRefSet;
>>>>>>> f6c998e35f7 ([Enhancement][RB-3341] Spread an Iceberg V2 UPDATE or MERGE INTO of few partitions over more sink drivers (#75929))
import com.starrocks.sql.optimizer.base.DistributionProperty;
import com.starrocks.sql.optimizer.base.DistributionSpec;
import com.starrocks.sql.optimizer.base.HashDistributionDesc;
import com.starrocks.sql.optimizer.base.PhysicalPropertySet;
<<<<<<< HEAD
=======
import com.starrocks.sql.optimizer.operator.logical.LogicalApplyOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalFilterOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalJoinOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalProjectOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalScanOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.CaseWhenOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
>>>>>>> f6c998e35f7 ([Enhancement][RB-3341] Spread an Iceberg V2 UPDATE or MERGE INTO of few partitions over more sink drivers (#75929))
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
<<<<<<< HEAD
import com.starrocks.sql.plan.ExecPlan;
=======
import com.starrocks.sql.optimizer.rewrite.ScalarOperatorRewriter;
import com.starrocks.sql.optimizer.transformer.LogicalPlan;
import com.starrocks.sql.optimizer.transformer.RelationTransformer;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.system.BackendResourceStat;
import com.starrocks.type.FloatType;
import com.starrocks.type.Type;
import com.starrocks.type.VarcharType;
import org.apache.iceberg.PartitionSpec;
>>>>>>> f6c998e35f7 ([Enhancement][RB-3341] Spread an Iceberg V2 UPDATE or MERGE INTO of few partitions over more sink drivers (#75929))

import java.util.Collections;
<<<<<<< HEAD
import java.util.List;
=======
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
>>>>>>> f6c998e35f7 ([Enhancement][RB-3341] Spread an Iceberg V2 UPDATE or MERGE INTO of few partitions over more sink drivers (#75929))
import java.util.stream.Collectors;

/**
 * Shared utilities for Iceberg DML planners (DeletePlanner, UpdatePlanner, future MergePlanner).
 */
public class IcebergPlannerUtils {
    // The local exchange below the sink buffers up to local_exchange_buffer_mem_limit_per_driver for each of them.
    private static final int MAX_FILE_SHUFFLE_FRAGMENT_DOP = 32;
    // of ExecEnv::calc_pipeline_sink_dop in the BE
    private static final int MAX_DEFAULT_SINK_DOP = 64;

    public static PhysicalPropertySet createShuffleProperty(IcebergTable icebergTable,
                                                             List<ColumnRefOperator> outputColumns) {
        List<String> names = outputColumns.stream()
                .map(ColumnRefOperator::getName)
                .collect(Collectors.toList());
        return createShuffleProperty(icebergTable, outputColumns, names);
    }

    /**
     * Overload that matches partition columns by explicit column names rather than
     * ColumnRefOperator.getName(). Needed for MERGE INTO where CASE expressions cause
     * ColumnRefFactory to assign generic names like "case", losing the original column name.
     *
     * @param outputColumnNames the column names from the Analyzer's SELECT list aliases
     */
    public static PhysicalPropertySet createShuffleProperty(IcebergTable icebergTable,
                                                             List<ColumnRefOperator> outputColumns,
                                                             List<String> outputColumnNames) {
        Preconditions.checkArgument(outputColumns.size() == outputColumnNames.size(),
                "output columns size %s does not match output column names size %s",
                outputColumns.size(), outputColumnNames.size());
        if (!icebergTable.isPartitioned()) {
            return new PhysicalPropertySet();
        }

        List<String> partitionColNames = icebergTable.getPartitionColumnNames();
        List<Integer> partitionColumnIds = Lists.newArrayList();
        for (String partCol : partitionColNames) {
            for (int i = 0; i < outputColumnNames.size(); i++) {
                if (outputColumnNames.get(i).equalsIgnoreCase(partCol)) {
                    partitionColumnIds.add(outputColumns.get(i).getId());
                    break;
                }
            }
        }

        if (partitionColumnIds.isEmpty()) {
            return new PhysicalPropertySet();
        }

        return createHashShuffleProperty(partitionColumnIds);
    }

    /**
     * Builds a required property that hash-distributes the plan output by the given
     * optimizer column ids.
     */
    private static PhysicalPropertySet createHashShuffleProperty(List<Integer> columnIds) {
        Preconditions.checkArgument(!columnIds.isEmpty(), "shuffle column ids must not be empty");
        HashDistributionDesc distributionDesc = new HashDistributionDesc(
                columnIds, HashDistributionDesc.SourceType.SHUFFLE_AGG);
        DistributionProperty distributionProperty = DistributionProperty.createProperty(
                DistributionSpec.createHashDistributionSpec(distributionDesc));
        return new PhysicalPropertySet(distributionProperty);
    }

<<<<<<< HEAD
=======
    // sinkColumns: [_file, _pos, data..., file shuffle..., op_code]; the BE hashes the file shuffle columns in its
    // local exchange and does not write them. partitionSpread: the shuffle can send the rows of one partition to all
    // sink drivers. A salt of _file does not count, since its buckets bound the drivers of a partition.
    public record FileShufflePlan(OptExpression root, List<ColumnRefOperator> sinkColumns,
                                  List<String> sinkColumnNames, int fileShuffleColumnCount, boolean partitionSpread,
                                  ColumnRefSet requiredColumns, PhysicalPropertySet requiredProperty) {
    }

    // The sink output name of file shuffle column i
    static final String FILE_SHUFFLE_COLUMN_PREFIX = "$file_shuffle_";

    public static boolean hasFileShuffleKey(IcebergTable icebergTable, List<String> outputColumnNames) {
        org.apache.iceberg.Schema schema = icebergTable.getNativeTable().schema();
        return outputColumnNames.stream().anyMatch(name -> IcebergFileShuffleKey.isFileShuffleKeyColumn(name, schema));
    }

    // The rows of a row delta whose _file is NULL
    public enum NullFileRows {
        NONE,   // UPDATE
        NO_OP,  // MERGE INTO without NOT MATCHED: the source rows no clause matches, which the sink drops
        INSERT  // MERGE INTO with NOT MATCHED
    }

    /**
     * Shuffles an Iceberg UPDATE / MERGE INTO by data file, so the deletes of a file, or of a segment of a V2 one, reach
     * one sink driver (V3 allows one deletion vector per file) and a salt can spread a partition over several: takes the
     * file shuffle key out of the data part of the sink output and hands the hash columns to the sink as file shuffle
     * columns, so the BE shuffles by the same between its drivers. Hash key: the file shuffle key plus an optional salt
     * of {@code _file} and the segment; a MERGE insert row (NULL {@code _file}) takes the insert side's partition values
     * and, on a V2 table, a salt of their source columns, a no-op one a random salt. A table whose key has no partition
     * value hashes {@code _file}, plus a random number for NULL-_file rows. A V2 table the planner decides not to salt
     * drops the key and shuffles by partition.
     *
     * @param outputColumnNames matched by name, since MERGE data columns are CASE expressions
     * @param nullFileRows      NONE for UPDATE; a MERGE INTO, whose output ends with op_code, has NO_OP or INSERT
     * @param query             what root was transformed from
     */
    public static FileShufflePlan prepareFileShuffle(IcebergTable icebergTable, OptExpression root,
                                                     List<ColumnRefOperator> outputColumns,
                                                     List<String> outputColumnNames, NullFileRows nullFileRows,
                                                     ColumnRefFactory columnRefFactory, QueryRelation query,
                                                     ConnectContext session) {
        Preconditions.checkArgument(outputColumns.size() == outputColumnNames.size(),
                "output columns size %s does not match output column names size %s",
                outputColumns.size(), outputColumnNames.size());
        org.apache.iceberg.Schema schema = icebergTable.getNativeTable().schema();
        List<ColumnRefOperator> sinkColumns = new ArrayList<>();
        List<String> sinkColumnNames = new ArrayList<>();
        ColumnRefOperator specIdRef = null;
        ColumnRefOperator oldPartitionKeyRef = null;
        List<ColumnRefOperator> partitionValueRefs = new ArrayList<>();
        ColumnRefOperator fileRef = null;
        ColumnRefOperator posRef = null;
        for (int i = 0; i < outputColumns.size(); i++) {
            String name = outputColumnNames.get(i);
            ColumnRefOperator column = outputColumns.get(i);
            if (!IcebergFileShuffleKey.isFileShuffleKeyColumn(name, schema)) {
                sinkColumns.add(column);
                sinkColumnNames.add(name);
                if (name.equalsIgnoreCase(IcebergTable.FILE_PATH)) {
                    fileRef = column;
                } else if (name.equalsIgnoreCase(IcebergTable.ROW_POSITION)) {
                    posRef = column;
                }
            } else if (name.equalsIgnoreCase(IcebergFileShuffleKey.FILE_SPEC_ID)) {
                specIdRef = column;
            } else if (name.equalsIgnoreCase(IcebergFileShuffleKey.FILE_OLD_PARTITION_KEY)) {
                oldPartitionKeyRef = column;
            } else {
                // in the order of the spec fields, as the analyzer appends them
                partitionValueRefs.add(column);
            }
        }
        Preconditions.checkState(fileRef != null && posRef != null && specIdRef != null && oldPartitionKeyRef != null,
                "the output of an Iceberg row delta misses _file, _pos or the file shuffle key: %s", outputColumnNames);

        SessionVariable sessionVariable = session.getSessionVariable();
        boolean isV3 = icebergTable.getFormatVersion() >= 3;
        boolean withInsertRows = nullFileRows == NullFileRows.INSERT;
        boolean spreadInsertRows = withInsertRows && sessionVariable.isEnableIcebergMergeInsertSpread();
        boolean partitionSpread = partitionValueRefs.isEmpty() || spreadInsertRows;
        int saltBuckets = sessionVariable.getIcebergRowDeltaSaltBuckets();
        long segmentRows = 0;
        if (saltBuckets == 0 && !isV3) {
            TargetFilter filter = new TargetFilter();
            collectTargetFilter(root, fileRef, filter);
            if (nullFileRows != NullFileRows.NONE) {
                // the last column of a MERGE INTO is the op code: the conditions of its WHEN clauses leave rows out too
                filter.columns.addAll(filter.tableColumnsOf(sinkColumns.get(sinkColumns.size() - 1).getUsedColumns()));
                filter.columns.remove(IcebergTable.FILE_PATH);
            }
            // the sink has a driver per core by default, more than the fragment that feeds it, but not with partitionSpread
            int drivers = sessionVariable.getPipelineSinkDop();
            if (drivers <= 0) {
                drivers = partitionSpread ? DmlPlannerUtils.getSinkFragmentDop(session)
                        : Math.min(MAX_DEFAULT_SINK_DOP, BackendResourceStat.getInstance().getAvgNumCoresOfBe(
                                session.getCurrentComputeResource().getWarehouseId()));
            }
            IcebergRowDeltaSalt.Salt salt = IcebergRowDeltaSalt.decide(icebergTable, filter.conjuncts, filter.joined,
                    filter.columns, session.getQueryExecNodeNumber(), drivers,
                    () -> estimateRows(query, nullFileRows != NullFileRows.NONE, session));
            saltBuckets = salt.buckets();
            segmentRows = salt.segmentRows();
            if (saltBuckets == 1) {
                // the plan of a table without the key: UPDATE matches the partition columns by column ref, MERGE by name
                return new FileShufflePlan(root, sinkColumns, sinkColumnNames, 0, false, new ColumnRefSet(sinkColumns),
                        nullFileRows == NullFileRows.NONE ? createShuffleProperty(icebergTable, sinkColumns)
                                : createShuffleProperty(icebergTable, sinkColumns, sinkColumnNames));
            }
        }

        // The planner decides on a salt only without them, and a V3 scan lists the files it reads.
        boolean olderSpecFiles = !isV3 && sessionVariable.getIcebergRowDeltaSaltBuckets() > 1
                && readsOlderSpecFiles(icebergTable, root, fileRef);

        // a V3 data file has a single deletion vector, which one driver has to write
        if (sessionVariable.getIcebergRowDeltaSegmentRows() > 0 && !isV3) {
            segmentRows = sessionVariable.getIcebergRowDeltaSegmentRows();
        }

        List<ScalarOperator> shuffleExprs = new ArrayList<>();
        Map<ColumnRefOperator, ScalarOperator> projection = new HashMap<>();
        ColumnRefSet insertSourceColumns = new ColumnRefSet();
        if (partitionValueRefs.isEmpty()) {
            shuffleExprs.add(fileRef);
            if (nullFileRows != NullFileRows.NONE) {
                shuffleExprs.add(ifInsertRow(fileRef, randCall(), ConstantOperator.createDouble(0)));
            }
        } else {
            if (!withInsertRows) {
                shuffleExprs.add(specIdRef);
                shuffleExprs.addAll(partitionValueRefs);
            } else {
                shuffleExprs.add(ifInsertRow(fileRef,
                        ConstantOperator.createInt(icebergTable.getNativeTable().spec().specId()), specIdRef));
                Pair<List<Integer>, Map<ColumnRefOperator, ScalarOperator>> insertSide =
                        IcebergSinkShuffleSpec.buildPartitionTransformShuffleColumns(icebergTable,
                                sourceColumnName -> resolveSourceColumn(icebergTable, sourceColumnName,
                                        outputColumns, outputColumnNames), columnRefFactory);
                // both sides skip the same spec fields, so they line up field by field
                Preconditions.checkState(insertSide.first.size() == partitionValueRefs.size(),
                        "insert side has %s partition shuffle columns, file side %s",
                        insertSide.first.size(), partitionValueRefs.size());
                for (int i = 0; i < partitionValueRefs.size(); i++) {
                    ColumnRefOperator fileValue = partitionValueRefs.get(i);
                    ColumnRefOperator insertColumn = columnRefFactory.getColumnRef(insertSide.first.get(i));
                    // same value domain (a string's declared length may differ); the CASE casts to the file side
                    Preconditions.checkState(insertColumn.getType().matchesType(fileValue.getType()),
                            "partition shuffle column %s is %s on the insert side but %s on the file side",
                            i, insertColumn.getType(), fileValue.getType());
                    // inline the transform: it cannot be a column of the same projection as this CASE
                    ScalarOperator insertValue = insertSide.second.getOrDefault(insertColumn, insertColumn);
                    insertSourceColumns.union(insertValue.getUsedColumns());
                    shuffleExprs.add(ifInsertRow(fileRef, insertValue, fileValue));
                }
            }
            shuffleExprs.add(oldPartitionKeyRef);
            boolean insertSpread = nullFileRows == NullFileRows.NO_OP || spreadInsertRows;
            if (saltBuckets > 1 || insertSpread) {
                // pmod(murmur_hash3_32(_file, _pos DIV segmentRows), k): the rows of a segment get the same salt
                ScalarOperator[] segment = segmentRows == 0 ? new ScalarOperator[] {fileRef}
                        : new ScalarOperator[] {fileRef, new CastOperator(VarcharType.VARCHAR,
                                call(ArithmeticExpr.Operator.INT_DIVIDE.getName(), posRef,
                                        ConstantOperator.createBigint(segmentRows)))};
                ScalarOperator fileSalt = saltBuckets > 1 ? hashSalt(saltBuckets, segment)
                        : ConstantOperator.createBigint(0);
                if (insertSpread) {
                    fileSalt = saltBuckets > 1 ? new CastOperator(FloatType.DOUBLE, fileSalt)
                            : ConstantOperator.createDouble(0);
                }
                if (nullFileRows == NullFileRows.NONE) {
                    shuffleExprs.add(fileSalt);
                } else if (insertSpread) {
                    // rand() per row, as for an unpartitioned table
                    shuffleExprs.add(ifInsertRow(fileRef, randCall(), fileSalt));
                } else if (isV3) {
                    shuffleExprs.add(ifInsertRow(fileRef, ConstantOperator.createBigint(0), fileSalt));
                } else {
                    // The partition shuffle hashes the source columns of a partition between the nodes. As many salts
                    // of them give the inserted rows of a partition no more writers, so no more new files, than that.
                    // The hash of a NULL is NULL, whatever the other columns are.
                    ScalarOperator[] sources = insertSourceColumns.getColumnRefOperators(columnRefFactory).stream()
                            .map(column -> call(FunctionSet.COALESCE, new CastOperator(VarcharType.VARCHAR, column),
                                    ConstantOperator.createVarchar("")))
                            .toArray(ScalarOperator[]::new);
                    shuffleExprs.add(ifInsertRow(fileRef,
                            hashSalt(session.getQueryExecNodeNumber(), sources), fileSalt));
                }
            }
        }

        ColumnRefSet requiredColumns = new ColumnRefSet(sinkColumns);
        List<Integer> shuffleColumnIds = new ArrayList<>();
        List<ColumnRefOperator> fileShuffleColumns = new ArrayList<>();
        ScalarOperatorRewriter rewriter = new ScalarOperatorRewriter();
        for (ScalarOperator shuffleExpr : shuffleExprs) {
            ColumnRefOperator shuffleColumn;
            if (shuffleExpr instanceof ColumnRefOperator columnRef) {
                shuffleColumn = columnRef;
            } else {
                ScalarOperator typed = rewriter.rewrite(shuffleExpr, ScalarOperatorRewriter.DEFAULT_TYPE_CAST_RULE);
                shuffleColumn = columnRefFactory.create("iceberg_file_shuffle", typed.getType(), true);
                projection.put(shuffleColumn, typed);
            }
            shuffleColumnIds.add(shuffleColumn.getId());
            requiredColumns.union(shuffleColumn.getId());
            fileShuffleColumns.add(shuffleColumn);
        }
        // the file shuffle columns go right before MERGE's trailing op_code, or last for UPDATE
        int fileShuffleAt = sinkColumns.size();
        if (nullFileRows != NullFileRows.NONE) {
            fileShuffleAt--;
            Preconditions.checkState(MergeIntoPlanner.OP_CODE_COLUMN_NAME.equals(sinkColumnNames.get(fileShuffleAt)),
                    "the output of an Iceberg MERGE INTO must end with op_code: %s", sinkColumnNames);
        }
        for (int i = 0; i < fileShuffleColumns.size(); i++) {
            sinkColumns.add(fileShuffleAt + i, fileShuffleColumns.get(i));
            sinkColumnNames.add(fileShuffleAt + i, FILE_SHUFFLE_COLUMN_PREFIX + i);
        }
        if (!projection.isEmpty()) {
            for (ColumnRefOperator column : outputColumns) {
                projection.put(column, column);
            }
            root = OptExpression.create(new LogicalProjectOperator(projection), root);
        }
        return new FileShufflePlan(root, sinkColumns, sinkColumnNames, fileShuffleColumns.size(),
                partitionSpread || olderSpecFiles, requiredColumns,
                createHashShuffleProperty(shuffleColumnIds));
    }

    // The rows the optimizer expects the statement to write, infinity if it cannot tell. Only applies the rewrite rules, to
    // a plan of its own as they change it in place, and does not search for the best plan.
    private static double estimateRows(QueryRelation query, boolean isMerge, ConnectContext session) {
        ColumnRefFactory columnRefFactory = new ColumnRefFactory();
        LogicalPlan plan = new RelationTransformer(columnRefFactory, session).transform(query);
        OptExpression input = plan.getRoot();
        ColumnRefSet conditionColumns = new ColumnRefSet();
        if (isMerge) {
            // the rows no clause matches reach the sink, which drops them
            ScalarOperator opCode = ((LogicalProjectOperator) input.getOp()).getColumnRefMap()
                    .get(plan.getOutputColumn().get(plan.getOutputColumn().size() - 1));
            input = OptExpression.create(input.getOp(), OptExpression.create(
                    new LogicalFilterOperator(matchesAnyClause(opCode, conditionColumns)), input.getInputs()));
        }
        OptimizerContext context =
                OptimizerFactory.initContext(session, columnRefFactory, OptimizerOptions.newRuleBaseOpt());
        OptExpression root = OptimizerFactory.create(context).optimize(input, new PhysicalPropertySet(),
                new ColumnRefSet(plan.getOutputColumn()));
        Utils.calculateStatistics(root, context);
        if (root.getStatistics() != null && hasColumnWithoutStatistics(root, conditionColumns)) {
            // the estimate of such a condition is a guess that may be far too low: count every row
            return estimateRows(query, false, session);
        }
        return root.getStatistics() == null || joinsWithoutStatistics(root) ? Double.POSITIVE_INFINITY
                : root.getStatistics().getOutputRowCount();
    }

    // The condition of the rows of a MERGE INTO that a WHEN clause matches, from those of its op code. Not op_code != NO_OP:
    // the optimizer takes the values of a CASE as equally frequent. Adds the columns the conditions of the clauses use.
    private static ScalarOperator matchesAnyClause(ScalarOperator opCode, ColumnRefSet conditionColumns) {
        if (opCode.isConstantRef()) {
            return ConstantOperator.FALSE; // no condition can be met: NO_OP is what is left of the CASE
        }
        List<List<ScalarOperator>> clauses = new ArrayList<>();
        // _file IS [NOT] NULL, then the condition of the clause
        if (opCode instanceof CaseWhenOperator caseWhen) {
            for (int i = 0; i < caseWhen.getWhenClauseSize(); i++) {
                clauses.add(Utils.extractConjuncts(caseWhen.getWhenClause(i)));
            }
        } else {
            // the CASE of a single clause has become an IF
            clauses.add(Utils.extractConjuncts(opCode.getChild(0)));
        }
        boolean insertsRows = clauses.stream().anyMatch(clause -> checksNull(clause, false));
        List<ScalarOperator> matches = new ArrayList<>();
        for (List<ScalarOperator> clause : clauses) {
            List<ScalarOperator> condition = clause.subList(1, clause.size());
            condition.forEach(conjunct -> conditionColumns.union(conjunct.getUsedColumns()));
            if (insertsRows && checksNull(clause, true)) {
                // Without _file IS NOT NULL, whose estimate is a rough one: MATCHED and NOT MATCHED add up to every row.
                matches.add(condition.isEmpty() ? ConstantOperator.TRUE : Utils.compoundAnd(condition));
            } else {
                matches.add(Utils.compoundAnd(clause));
            }
        }
        return Utils.compoundOr(matches);
    }

    private static boolean checksNull(List<ScalarOperator> clause, boolean isNotNull) {
        return clause.get(0) instanceof IsNullPredicateOperator isNull && isNull.isNotNull() == isNotNull;
    }

    private static boolean hasColumnWithoutStatistics(OptExpression node, ColumnRefSet columns) {
        return node.getStatistics().getColumnStatistics().entrySet().stream()
                .anyMatch(entry -> columns.contains(entry.getKey()) && entry.getValue().isUnknown())
                || node.getInputs().stream().anyMatch(input -> hasColumnWithoutStatistics(input, columns));
    }

    // Whether the estimated rows of a join are a guess, as a column it compares has no statistics.
    private static boolean joinsWithoutStatistics(OptExpression node) {
        if (node.getOp() instanceof LogicalJoinOperator join && join.getOnPredicate() != null
                && join.getOnPredicate().getColumnRefs().stream().anyMatch(column -> node.getInputs().stream()
                .map(input -> input.getStatistics().getColumnStatistics().get(column))
                .allMatch(statistic -> statistic == null || statistic.isUnknown()))) {
            return true;
        }
        return node.getInputs().stream().anyMatch(IcebergPlannerUtils::joinsWithoutStatistics);
    }

    // Whether the snapshot of the target table that the statement reads has data files of an older partition spec, which
    // spread the current partitions as in scansOlderSpecFiles. The scan of the target table is the one that reads fileRef.
    private static boolean readsOlderSpecFiles(IcebergTable icebergTable, OptExpression node, ColumnRefOperator fileRef) {
        if (node.getOp() instanceof LogicalScanOperator scan) {
            if (!scan.getColRefToColumnMetaMap().containsKey(fileRef) || scan.getTvrVersionRange().isEmpty()) {
                return false;
            }
            Map<Integer, PartitionSpec> specs =
                    IcebergMetadata.getSnapshotSpecs(icebergTable, scan.getTvrVersionRange().end().get());
            int currentSpecId = icebergTable.getNativeTable().spec().specId();
            return specs != null && specs.keySet().stream().anyMatch(specId -> specId != currentSpecId);
        }
        return node.getInputs().stream().anyMatch(input -> readsOlderSpecFiles(icebergTable, input, fileRef));
    }

    // How a statement filters the scan of its target table.
    private static final class TargetFilter {
        // by the columns of the table alone
        private final List<ScalarOperator> conjuncts = new ArrayList<>();
        // also by a join or a subquery
        private boolean joined;
        // the columns of the table that all of these use, and the WHEN clauses of a MERGE INTO
        private final Set<String> columns = new HashSet<>();
        // the columns of the table that a column ref is computed from, by its id
        private final Map<Integer, Set<String>> tableColumns = new HashMap<>();

        private Set<String> tableColumnsOf(ColumnRefSet refs) {
            return refs.getStream().flatMap(id -> tableColumns.getOrDefault(id, Set.of()).stream())
                    .collect(Collectors.toSet());
        }
    }

    // Collects the filter of the scan of the target table, the one that reads fileRef. Returns the columns of that scan,
    // null if it is not under the node.
    private static ColumnRefSet collectTargetFilter(OptExpression node, ColumnRefOperator fileRef, TargetFilter filter) {
        if (node.getOp() instanceof LogicalScanOperator scan) {
            if (!scan.getColRefToColumnMetaMap().containsKey(fileRef)) {
                return null;
            }
            scan.getColRefToColumnMetaMap().forEach((ref, column) ->
                    filter.tableColumns.put(ref.getId(), Set.of(column.getName())));
            return new ColumnRefSet(scan.getColRefToColumnMetaMap().keySet());
        }
        for (int i = 0; i < node.arity(); i++) {
            ColumnRefSet targetRefs = collectTargetFilter(node.inputAt(i), fileRef, filter);
            if (targetRefs == null) {
                continue;
            }
            ScalarOperator predicate = null;
            if (node.getOp() instanceof LogicalFilterOperator logicalFilter) {
                predicate = logicalFilter.getPredicate();
            } else if (node.getOp() instanceof LogicalJoinOperator join && (join.getJoinType().isInnerJoin()
                    || (join.getJoinType().isLeftOuterJoin() && i == 1))) {
                filter.joined = true;
                predicate = join.getOnPredicate();
            } else if (node.getOp() instanceof LogicalApplyOperator apply) {
                ColumnRefSet refs = new ColumnRefSet(apply.getCorrelationColumnRefs());
                refs.union(apply.getSubqueryOperator().getUsedColumns());
                if (apply.isUseSemiAnti()) {
                    filter.joined = true;
                    filter.columns.addAll(filter.tableColumnsOf(refs));
                } else {
                    // a condition above may use it
                    filter.tableColumns.put(apply.getOutput().getId(), filter.tableColumnsOf(refs));
                }
            } else if (node.getOp() instanceof LogicalProjectOperator project) {
                project.getColumnRefMap().forEach((ref, value) ->
                        filter.tableColumns.put(ref.getId(), filter.tableColumnsOf(value.getUsedColumns())));
            }
            if (predicate != null) {
                // a copy: the rewriter changes the operator in place
                for (ScalarOperator conjunct : Utils.extractConjuncts(new ScalarOperatorRewriter().rewrite(
                        predicate.clone(), ScalarOperatorRewriter.DEFAULT_REWRITE_SCAN_PREDICATE_RULES))) {
                    filter.columns.addAll(filter.tableColumnsOf(conjunct.getUsedColumns()));
                    if (targetRefs.containsAll(conjunct.getUsedColumns())) {
                        filter.conjuncts.add(conjunct);
                    } else {
                        filter.joined = true;
                    }
                }
            }
            return targetRefs;
        }
        return null;
    }

    // null for a source column the key skips, as IcebergFileShuffleKey does
    private static ColumnRefOperator resolveSourceColumn(IcebergTable icebergTable, String sourceColumnName,
                                                         List<ColumnRefOperator> outputColumns,
                                                         List<String> outputColumnNames) {
        Column column = icebergTable.getColumn(sourceColumnName);
        if (IcebergFileShuffleKey.skipsSourceColumn(column)) {
            return null;
        }
        for (int i = 0; i < outputColumnNames.size(); i++) {
            if (outputColumnNames.get(i).equalsIgnoreCase(sourceColumnName)) {
                return outputColumns.get(i);
            }
        }
        return null;
    }

    // Each call builds its own predicate: rewrite rules change operators in place, so CASEs must not share one
    private static CaseWhenOperator ifInsertRow(ColumnRefOperator fileRef, ScalarOperator insertRowValue,
                                                ScalarOperator fileRowValue) {
        return new CaseWhenOperator(fileRowValue.getType(), null, fileRowValue,
                Lists.newArrayList(new IsNullPredicateOperator(fileRef), insertRowValue));
    }

    private static CallOperator randCall() {
        Function fn = ExprUtils.getBuiltinFunction(FunctionSet.RAND, new Type[] {},
                Function.CompareMode.IS_NONSTRICT_SUPERTYPE_OF);
        return new CallOperator(FunctionSet.RAND, fn.getReturnType(), Lists.newArrayList(), fn);
    }

    private static CallOperator hashSalt(int buckets, ScalarOperator... args) {
        return call(FunctionSet.PMOD, call(FunctionSet.MURMUR_HASH3_32, args), ConstantOperator.createBigint(buckets));
    }

    private static CallOperator call(String name, ScalarOperator... args) {
        Type[] argTypes = Arrays.stream(args).map(ScalarOperator::getType).toArray(Type[]::new);
        Function fn = ExprUtils.getBuiltinFunction(name, argTypes, Function.CompareMode.IS_NONSTRICT_SUPERTYPE_OF);
        Preconditions.checkState(fn != null, "no builtin function %s%s", name, Arrays.toString(argTypes));
        return new CallOperator(name, fn.getReturnType(), Lists.newArrayList(args), fn);
    }

>>>>>>> f6c998e35f7 ([Enhancement][RB-3341] Spread an Iceberg V2 UPDATE or MERGE INTO of few partitions over more sink drivers (#75929))
    /**
     * Extracts the base snapshot id frozen at plan time from the IcebergScanNode that
     * scans {@code targetTable}. The plan may contain scans for other Iceberg tables
     * (e.g. {@code DELETE FROM t WHERE id IN (SELECT id FROM other_iceberg)}); using a
     * source table's snapshot id with RowDelta.validateFromSnapshot is either rejected by
     * Iceberg (snapshot not in the target's history) or silently validates against the
     * wrong window.
     * <p>
     * Returns null when no scan over {@code targetTable} exists or the table had no
     * snapshot when planned.
     */
    public static Long extractBaseSnapshotId(ExecPlan execPlan, IcebergTable targetTable) {
        IcebergScanNode scanNode = findScanNodeFor(execPlan, targetTable);
        return scanNode == null ? null : scanNode.getBaseSnapshotId().orElse(null);
    }

    /**
     * Finds the {@link IcebergScanNode} in {@code execPlan} that reads {@code targetTable},
     * matched by {@link IcebergTable#equals(Object)} — never by {@link IcebergTable#getId()},
     * a synthetic id minted fresh on every external-table resolution, so the separately
     * resolved DML target and scan-node table always differ in id.
     * <p>
     * A self-referential DML scans the target table more than once; among identity-equal
     * candidates, the DML target is the scan producing the output row-locator slots
     * ({@code _file}/{@code _pos} at output positions 0/1). When those slots cannot be resolved,
     * falls back to the first scan that projects row locators ({@link IcebergScanNode#isUsedForDelete()}),
     * then to the first match.
     * <p>
     * Equality-delete scans are never candidates: their synthetic table carries the target's
     * identity, but they read delete files and plan no data files. Under the equality-delete
     * rewrite the row locators come out of a UNION and cannot be resolved, so the fallback
     * must land on one of the two data scans, which share the same planning result, and not on
     * a same-table subquery scan (possibly of another snapshot) that happens to come first.
     */
    private static IcebergScanNode findScanNodeFor(ExecPlan execPlan, IcebergTable targetTable) {
        if (execPlan == null || execPlan.getScanNodes() == null || targetTable == null) {
            return null;
        }
        List<IcebergScanNode> candidates = Lists.newArrayList();
        for (PlanNode node : execPlan.getScanNodes()) {
            if (node instanceof IcebergScanNode scanNode
                    && !isEqualityDeleteScan(scanNode)
                    && scanNode.getIcebergTable().equals(targetTable)) {
                candidates.add(scanNode);
            }
        }
        if (candidates.size() <= 1) {
            return candidates.isEmpty() ? null : candidates.get(0);
        }
        IcebergScanNode rowLocatorProducer = findRowLocatorProducingScan(execPlan, candidates);
        if (rowLocatorProducer != null) {
            return rowLocatorProducer;
        }
        return candidates.stream()
                .filter(IcebergScanNode::isUsedForDelete)
                .findFirst()
                .orElse(candidates.get(0));
    }

    private static boolean isEqualityDeleteScan(IcebergScanNode scanNode) {
        IcebergMORParams morParams = scanNode.getMORParams();
        return morParams != null && morParams.getScanTaskType() == IcebergMORParams.ScanTaskType.EQ_DELETE;
    }

    /**
     * Returns the candidate scan whose tuple produces both output row-locator slots
     * ({@code _file} at output position 0, {@code _pos} at position 1), or null when the
     * slots cannot be resolved or no candidate produces them.
     */
    private static IcebergScanNode findRowLocatorProducingScan(ExecPlan execPlan,
                                                               List<IcebergScanNode> candidates) {
        List<Expr> outputExprs = execPlan.getOutputExprs();
        if (outputExprs == null || outputExprs.size() < 2) {
            return null;
        }
        SlotId fileSlotId = tryExtractSlotId(outputExprs.get(0));
        SlotId posSlotId = tryExtractSlotId(outputExprs.get(1));
        if (fileSlotId == null || posSlotId == null) {
            return null;
        }
        for (IcebergScanNode scanNode : candidates) {
            var slotIds = scanNode.getSlotIds(execPlan.getDescTbl());
            if (slotIds.contains(fileSlotId.asInt()) && slotIds.contains(posSlotId.asInt())) {
                return scanNode;
            }
        }
        return null;
    }

    /**
     * Extracts the single slot id referenced by {@code expr}, unwrapping trivial casts;
     * null when the expression does not reduce to exactly one slot. Shared with
     * {@link MergeIntoPlanner}'s row-locator extraction.
     */
    static SlotId tryExtractSlotId(Expr expr) {
        if (expr instanceof SlotRef slotRef) {
            return slotRef.getSlotId();
        }
        List<SlotRef> slotRefs = Lists.newArrayList();
        expr.collect(SlotRef.class, slotRefs);
        return slotRefs.size() == 1 ? slotRefs.get(0).getSlotId() : null;
    }

    /**
     * Builds the Iceberg conflict-detection filter from the scan node that targets
     * {@code targetTable}. Selecting any other Iceberg scan in the plan would produce a
     * filter whose column references and schema do not match the target's, leading to
     * spurious conflicts or invalid expressions on the Iceberg side.
     */
    public static org.apache.iceberg.expressions.Expression buildIcebergFilterExpr(ExecPlan execPlan,
                                                                                     IcebergTable targetTable) {
        IcebergScanNode scanNode = findScanNodeFor(execPlan, targetTable);
        if (scanNode == null) {
            return null;
        }

        ScalarOperator predicate = scanNode.getIcebergJobPlanningPredicate();
        org.apache.iceberg.Schema nativeSchema = scanNode.getIcebergTable().getNativeTable().schema();
        if (predicate == null || nativeSchema == null) {
            return null;
        }

        ScalarOperatorToIcebergExpr.IcebergContext icebergContext =
                new ScalarOperatorToIcebergExpr.IcebergContext(nativeSchema.asStruct());
        return new ScalarOperatorToIcebergExpr().convert(Collections.singletonList(predicate), icebergContext);
    }

    /**
     * Turns spill on for a statement that writes through a connector sink, when enable_connector_sink_spill is set.
     * It must be called before the plan is optimized and built: spill changes what the optimizer may assume
     * (e.g. join output order) and whether fragments may use runtime adaptive DOP. The session variable is
     * cloned first, so the change only applies to this statement; StmtExecutor restores the original afterwards.
     */
    public static void enableConnectorSinkSpill(ConnectContext session) {
        if (!session.getSessionVariable().isEnableConnectorSinkSpill()) {
            return;
        }
        SessionVariable sv = (SessionVariable) session.getSessionVariable().clone();
        session.setSessionVariable(sv);
        sv.setEnableSpill(true);
        if (sv.getConnectorSinkSpillMemLimitThreshold() < sv.getSpillMemLimitThreshold()) {
            sv.setSpillMemLimitThreshold(sv.getConnectorSinkSpillMemLimitThreshold());
        }
    }

    public static void configureIcebergSinkPipeline(ExecPlan execPlan, ConnectContext session,
                                                     boolean canUsePipeline) {
        DmlPlannerUtils.configureSinkPipeline(execPlan, session, canUsePipeline,
                PlanFragment::setHasIcebergTableSink, false);
    }

    /**
     * If a salt spreads a V2 table, a few senders and a few receivers of the local exchange below the sink would hold
     * back the drivers of the sink. If the fragment only receives the rows, it gets a driver per core as well, up to
     * {@link #MAX_FILE_SHUFFLE_FRAGMENT_DOP}. The variables that set a DOP win. Not with partitionSpread: the sink then
     * has the DOP of the fragment, and more drivers write more small files.
     */
    public static void configureRowDeltaSinkPipeline(ExecPlan execPlan, ConnectContext session, boolean canUsePipeline,
                                                     IcebergTable icebergTable, int fileShuffleColumnCount,
                                                     boolean partitionSpread) {
        configureIcebergSinkPipeline(execPlan, session, canUsePipeline);
        PlanFragment sinkFragment = execPlan.getFragments().get(0);
        SessionVariable sv = session.getSessionVariable();
        // a V3 table has the columns without a salt too
        if (!canUsePipeline || fileShuffleColumnCount == 0 || icebergTable.getFormatVersion() >= 3 || partitionSpread
                || !(sinkFragment.getPlanRoot() instanceof ExchangeNode) || !sv.getEnableAdaptiveSinkDop()
                || sv.getPipelineDop() > 0 || sv.getPipelineSinkDop() > 0) {
            return;
        }
        int dop = Math.max(1, Math.min(MAX_FILE_SHUFFLE_FRAGMENT_DOP, BackendResourceStat.getInstance()
                .getAvgNumCoresOfBe(session.getCurrentComputeResource().getWarehouseId())));
        sinkFragment.setPipelineDop(sv.getMaxPipelineDop() > 0 ? Math.min(dop, sv.getMaxPipelineDop()) : dop);
    }
}
