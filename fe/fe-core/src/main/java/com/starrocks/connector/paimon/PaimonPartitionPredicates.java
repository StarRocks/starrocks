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

package com.starrocks.connector.paimon;

import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.ExternalScanPredicates;
import com.starrocks.sql.optimizer.rewrite.FunctionPreimage;
import com.starrocks.sql.optimizer.rewrite.PartitionExpressionEvaluator;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeChecks;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.types.RowType;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;

/**
 * Function-predicate pruning for a Paimon scan, under {@code enable_paimon_function_predicate_pruning}. The Paimon
 * predicate converter only takes plain comparisons on a column, so a predicate on a function of a column prunes
 * nothing by itself. Two things are added:
 * <ul>
 *   <li>the column preimages of function predicates ({@code year(dt) = 2024} -> a range on {@code dt}, see
 *       {@link FunctionPreimage}), converted next to the scan's own predicates so Paimon prunes partitions and files
 *       with them;</li>
 *   <li>the conjuncts over partition columns the converter drops, e.g. {@code concat(y, m, d) = '20260901'}, folded
 *       per split partition (see {@link PartitionExpressionEvaluator}) to drop splits that cannot match.</li>
 * </ul>
 * Both only prune: the original predicate is still evaluated on the rows.
 */
public final class PaimonPartitionPredicates {
    private static final Logger LOG = LogManager.getLogger(PaimonPartitionPredicates.class);
    // the precision the backend reads a TIMESTAMP with (microseconds)
    private static final int MAX_TIMESTAMP_PRECISION = 6;

    private PaimonPartitionPredicates() {
    }

    /**
     * The column predicates implied by the function predicates among {@code conjuncts}, on columns of {@code table}.
     */
    public static List<ScalarOperator> preimages(Table table, List<ScalarOperator> conjuncts) {
        return ExternalScanPredicates.forFileSkipping(ExternalScanPredicates.Connector.PAIMON, conjuncts,
                preimageResolver(table));
    }

    /**
     * The preimages among {@link #preimages} that come from several conjuncts together, with those conjuncts.
     */
    public static List<ExternalScanPredicates.JointPreimage> jointPreimages(Table table,
                                                                            List<ScalarOperator> conjuncts) {
        return ExternalScanPredicates.jointForFileSkipping(ExternalScanPredicates.Connector.PAIMON, conjuncts,
                preimageResolver(table));
    }

    private static FunctionPreimage.ColumnResolver preimageResolver(Table table) {
        RowType rowType = table.rowType();
        return (operand, kind) -> {
            if (!(operand instanceof ColumnRefOperator ref)) {
                return false;
            }
            DataType type = fieldType(rowType, ref.getName());
            if (type == null) {
                return false;
            }
            DataTypeRoot root = type.getTypeRoot();
            // A TIMESTAMP above microsecond precision is truncated to microseconds when read through JNI, so a
            // range derived from the stored value could exclude a row that matches as read. A CHAR value is
            // stored padded and may be read unpadded (ORC), so it is not used either.
            return switch (kind) {
                case TEMPORAL -> root == DataTypeRoot.DATE || (root == DataTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE
                        && DataTypeChecks.getPrecision(type) <= MAX_TIMESTAMP_PRECISION);
                case STRING -> root == DataTypeRoot.VARCHAR;
            };
        };
    }

    /**
     * The conjuncts to fold per split partition: those over partition columns whose value binds to a typed constant
     * (see {@link #bindable}) that the native converter drops ({@code converted} is false) and whose FE folding
     * agrees with the backend ({@link PartitionExpressionEvaluator#isFoldSafe}).
     */
    public static List<ScalarOperator> partitionResidual(Table table, List<ScalarOperator> conjuncts,
                                                         Predicate<ScalarOperator> converted) {
        if (table.partitionKeys().isEmpty()
                || !ExternalScanPredicates.isFunctionPruningEnabled(ExternalScanPredicates.Connector.PAIMON)) {
            return List.of();
        }
        Set<String> partitionColumns = new HashSet<>();
        for (String key : table.partitionKeys()) {
            DataType type = fieldType(table.rowType(), key);
            if (type != null && bindable(type)) {
                partitionColumns.add(key.toLowerCase(Locale.ROOT));
            }
        }
        List<ScalarOperator> residual = new ArrayList<>();
        for (ScalarOperator conjunct : conjuncts) {
            try {
                if (ExternalScanPredicates.isPartitionExpressionResidual(conjunct, partitionColumns, converted)
                        && PartitionExpressionEvaluator.isFoldSafe(conjunct)) {
                    residual.add(conjunct);
                }
            } catch (RuntimeException e) {
                LOG.debug("failed to classify Paimon partition expression {}", conjunct, e);
            }
        }
        return residual;
    }

    /**
     * {@code splits} without those whose partition cannot satisfy {@code residual}. A split without a partition row
     * (not a data split), a NULL partition value or a value that does not bind keeps the split.
     */
    public static List<Split> pruneSplits(Table table, List<Split> splits, List<ScalarOperator> residual) {
        if (residual.isEmpty() || splits.isEmpty()) {
            return splits;
        }
        List<String> partitionKeys = table.partitionKeys();
        RowType partitionType = table.rowType().project(partitionKeys);
        // a partition is folded once, however many splits it has
        Map<BinaryRow, Boolean> mayMatchByPartition = new HashMap<>();
        List<Split> result = new ArrayList<>(splits.size());
        for (Split split : splits) {
            Optional<BinaryRow> partition = PaimonSplitUtils.getDataSplit(split).map(s -> s.partition());
            if (partition.isEmpty() || mayMatchByPartition.computeIfAbsent(partition.get(),
                    row -> mayMatch(residual, partitionKeys, partitionType, row))) {
                result.add(split);
            }
        }
        if (result.size() < splits.size()) {
            LOG.debug("pruned {} of {} Paimon splits by partition expressions {}", splits.size() - result.size(),
                    splits.size(), residual);
        }
        return result;
    }

    private static boolean mayMatch(List<ScalarOperator> residual, List<String> partitionKeys, RowType partitionType,
                                    BinaryRow row) {
        Map<String, ConstantOperator> values = new HashMap<>();
        try {
            for (int i = 0; i < partitionKeys.size(); i++) {
                if (row.isNullAt(i)) {
                    continue;
                }
                DataType type = partitionType.getTypeAt(i);
                ConstantOperator value = toConstant(type, InternalRow.createFieldGetter(type, i).getFieldOrNull(row));
                if (value != null) {
                    values.put(partitionKeys.get(i).toLowerCase(Locale.ROOT), value);
                }
            }
        } catch (RuntimeException e) {
            LOG.debug("failed to read Paimon partition row {}, keep the split", row, e);
            return true;
        }
        for (ScalarOperator conjunct : residual) {
            Map<ColumnRefOperator, ConstantOperator> binding = new HashMap<>();
            for (ColumnRefOperator ref : conjunct.getColumnRefs()) {
                ConstantOperator value = PartitionExpressionEvaluator.asType(
                        values.get(ref.getName().toLowerCase(Locale.ROOT)), ref.getType());
                if (value != null) {
                    binding.put(ref, value);
                }
            }
            if (!PartitionExpressionEvaluator.mayMatch(conjunct, binding)) {
                return false;
            }
        }
        return true;
    }

    // VARCHAR, integer and DATE partition values bind to a typed constant; others do not: e.g. TIMESTAMP, DECIMAL, or
    // CHAR, whose partition value is stored padded but may be read unpadded (ORC).
    private static boolean bindable(DataType type) {
        return switch (type.getTypeRoot()) {
            case VARCHAR, TINYINT, SMALLINT, INTEGER, BIGINT, DATE -> true;
            default -> false;
        };
    }

    // The value of a partition field of `type` as a constant; null for a NULL value or a type that does not bind.
    static ConstantOperator toConstant(DataType type, Object value) {
        if (value == null || !bindable(type)) {
            return null;
        }
        return switch (type.getTypeRoot()) {
            case VARCHAR -> ConstantOperator.createVarchar(((BinaryString) value).toString());
            case TINYINT -> ConstantOperator.createTinyInt((Byte) value);
            case SMALLINT -> ConstantOperator.createSmallInt((Short) value);
            case INTEGER -> ConstantOperator.createInt((Integer) value);
            case BIGINT -> ConstantOperator.createBigint((Long) value);
            // a DATE is stored as days since the epoch
            case DATE -> ConstantOperator.createDate(LocalDate.ofEpochDay((Integer) value).atStartOfDay());
            default -> null;
        };
    }

    private static DataType fieldType(RowType rowType, String name) {
        int index = rowType.getFieldIndex(name);
        return index < 0 ? null : rowType.getTypeAt(index);
    }
}
