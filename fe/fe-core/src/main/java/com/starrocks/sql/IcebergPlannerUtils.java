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
import com.starrocks.connector.iceberg.ScalarOperatorToIcebergExpr;
import com.starrocks.planner.IcebergScanNode;
import com.starrocks.planner.PlanFragment;
import com.starrocks.planner.PlanNode;
import com.starrocks.planner.SlotId;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.optimizer.base.DistributionProperty;
import com.starrocks.sql.optimizer.base.DistributionSpec;
import com.starrocks.sql.optimizer.base.HashDistributionDesc;
import com.starrocks.sql.optimizer.base.PhysicalPropertySet;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.plan.ExecPlan;

import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Shared utilities for Iceberg DML planners (DeletePlanner, UpdatePlanner, future MergePlanner).
 */
public class IcebergPlannerUtils {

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
     * Shuffles an Iceberg V3 UPDATE / MERGE INTO by data file, so each file gets one deletion vector: takes the file
     * shuffle key out of the data part of the sink output and hands the hash columns to the sink as file shuffle
     * columns, so the BE keeps a file's rows on one driver too. Hash key: the file shuffle key plus an optional
     * {@code _file} salt; a MERGE insert row (NULL {@code _file}) takes the insert side's partition values, a no-op one
     * a random salt. A table whose key has no partition value hashes {@code _file}, plus a random number for NULL-_file
     * rows.
     *
     * @param outputColumnNames matched by name, since MERGE data columns are CASE expressions
     * @param nullFileRows      NONE for UPDATE; a MERGE INTO, whose output ends with op_code, has NO_OP or INSERT
     */
    public static FileShufflePlan prepareFileShuffle(IcebergTable icebergTable, OptExpression root,
                                                     List<ColumnRefOperator> outputColumns,
                                                     List<String> outputColumnNames, NullFileRows nullFileRows,
                                                     ColumnRefFactory columnRefFactory,
                                                     SessionVariable sessionVariable) {
        Preconditions.checkArgument(outputColumns.size() == outputColumnNames.size(),
                "output columns size %s does not match output column names size %s",
                outputColumns.size(), outputColumnNames.size());
        // The analyzer adds the key only to a V3 table, and a format version never goes down.
        Preconditions.checkState(icebergTable.getFormatVersion() >= 3,
                "the file shuffle key is only for an Iceberg V3 table, but %s is format version %s",
                icebergTable.getName(), icebergTable.getFormatVersion());
        org.apache.iceberg.Schema schema = icebergTable.getNativeTable().schema();
        List<ColumnRefOperator> sinkColumns = new ArrayList<>();
        List<String> sinkColumnNames = new ArrayList<>();
        ColumnRefOperator specIdRef = null;
        ColumnRefOperator oldPartitionKeyRef = null;
        List<ColumnRefOperator> partitionValueRefs = new ArrayList<>();
        ColumnRefOperator fileRef = null;
        for (int i = 0; i < outputColumns.size(); i++) {
            String name = outputColumnNames.get(i);
            ColumnRefOperator column = outputColumns.get(i);
            if (!IcebergFileShuffleKey.isFileShuffleKeyColumn(name, schema)) {
                sinkColumns.add(column);
                sinkColumnNames.add(name);
                if (name.equalsIgnoreCase(IcebergTable.FILE_PATH)) {
                    fileRef = column;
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
        Preconditions.checkState(fileRef != null && specIdRef != null && oldPartitionKeyRef != null,
                "the output of an Iceberg V3 row delta misses _file or the file shuffle key: %s", outputColumnNames);

        List<ScalarOperator> shuffleExprs = new ArrayList<>();
        Map<ColumnRefOperator, ScalarOperator> projection = new HashMap<>();
        boolean withInsertRows = nullFileRows == NullFileRows.INSERT;
        boolean spreadInsertRows = withInsertRows && sessionVariable.isEnableIcebergMergeInsertSpread();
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
                    shuffleExprs.add(ifInsertRow(fileRef, insertValue, fileValue));
                }
            }
            shuffleExprs.add(oldPartitionKeyRef);
            int saltBuckets = sessionVariable.getIcebergRowDeltaSaltBuckets();
            boolean insertSpread = nullFileRows == NullFileRows.NO_OP || spreadInsertRows;
            if (saltBuckets > 1 || insertSpread) {
                // pmod(murmur_hash3_32(_file), k): every row of a file gets the same salt
                ScalarOperator fileSalt = saltBuckets > 1 ? call(FunctionSet.PMOD,
                        call(FunctionSet.MURMUR_HASH3_32, fileRef), ConstantOperator.createBigint(saltBuckets))
                        : ConstantOperator.createBigint(0);
                // A NULL-_file row has no file to stay with: an insert row takes salt 0, or rand() per row as for an
                // unpartitioned table; a no-op row always rand(). A salt of a few values (one per worker) would not
                // do: the shuffle hashes it onto workers x DOP drivers, and its values can all land on one driver.
                ScalarOperator insertSalt = ConstantOperator.createBigint(0);
                if (insertSpread) {
                    insertSalt = randCall();
                    fileSalt = saltBuckets > 1 ? new CastOperator(FloatType.DOUBLE, fileSalt)
                            : ConstantOperator.createDouble(0);
                }
                shuffleExprs.add(nullFileRows == NullFileRows.NONE ? fileSalt
                        : ifInsertRow(fileRef, insertSalt, fileSalt));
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
                    "the output of an Iceberg V3 MERGE INTO must end with op_code: %s", sinkColumnNames);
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
                partitionValueRefs.isEmpty() || spreadInsertRows, requiredColumns,
                createHashShuffleProperty(shuffleColumnIds));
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

    private static CallOperator call(String name, ScalarOperator... args) {
        Type[] argTypes = Arrays.stream(args).map(ScalarOperator::getType).toArray(Type[]::new);
        Function fn = ExprUtils.getBuiltinFunction(name, argTypes, Function.CompareMode.IS_NONSTRICT_SUPERTYPE_OF);
        Preconditions.checkState(fn != null, "no builtin function %s%s", name, Arrays.toString(argTypes));
        return new CallOperator(name, fn.getReturnType(), Lists.newArrayList(args), fn);
    }

>>>>>>> 243113a5b85 ([Enhancement][RB-3337] Write partitioned Iceberg UPDATE and MERGE INTO with the sink DOP of an INSERT (#75889))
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

    /**
     * Whether the scan of a V3 UPDATE / MERGE INTO target reads data files of an older partition spec. The rows of these
     * shuffle by the file's old partition, or by its path if that spec was unpartitioned, so those of one current
     * partition can go to all sink drivers.
     */
    static boolean scansOlderSpecFiles(IcebergScanNode targetScan) {
        int currentSpecId = targetScan.getIcebergTable().getNativeTable().spec().specId();
        return targetScan.getPlannedDataFiles().values().stream().anyMatch(file -> file.specId() != currentSpecId);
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
}
