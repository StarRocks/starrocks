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

package com.starrocks.sql.optimizer.rewrite;

import com.starrocks.catalog.Column;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;

/**
 * The connector-agnostic normalization of an external table scan's conjuncts before a connector maps them onto its
 * own pruning:
 * <ul>
 *   <li>which conjuncts may be pushed to a native engine at all ({@link #splitStringPartitionCast});</li>
 *   <li>the plain {@code column op constant} predicates implied by function predicates ({@link FunctionPreimage}),
 *   per pruning level: file skipping ({@link #forFileSkipping}), partition pruning ({@link #forPartitionPruning})
 *   and BE row-group pruning ({@link #forBeConjuncts}).</li>
 * </ul>
 * Derived predicates are supersets of the conjuncts they came from and are used for pruning only, never in the
 * optimizer's predicate, so the selectivity of a conjunct is not counted twice. Deriving them never fails a query:
 * an unexpected error derives nothing.
 */
public final class ExternalScanPredicates {
    private static final Logger LOG = LogManager.getLogger(ExternalScanPredicates.class);

    private ExternalScanPredicates() {
    }

    /**
     * A connector with function-predicate pruning, and the session switch that enables it.
     */
    public enum Connector {
        ICEBERG(SessionVariable::isEnableIcebergFunctionPredicatePruning),
        DELTA_LAKE(SessionVariable::isEnableDeltaLakeFunctionPredicatePruning),
        HIVE(SessionVariable::isEnableHiveFunctionPredicatePruning),
        FLUSS(SessionVariable::isEnableFlussFunctionPredicatePruning),
        PAIMON(SessionVariable::isEnablePaimonFunctionPredicatePruning);

        private final Predicate<SessionVariable> enabled;

        Connector(Predicate<SessionVariable> enabled) {
            this.enabled = enabled;
        }
    }

    /**
     * Whether function preimages are enabled for {@code connector} in the current session. Without a session (e.g. a
     * metadata-prefetch thread) neither the switch nor the session time zone is known, so nothing is derived.
     */
    public static boolean isFunctionPruningEnabled(Connector connector) {
        ConnectContext connectContext = ConnectContext.get();
        return connectContext != null && connector.enabled.test(connectContext.getSessionVariable());
    }

    /**
     * Temporal preimages on the scan's own columns ({@code colRefToColumn}), the columns the BE and a partition
     * pruner see.
     */
    public static FunctionPreimage.ColumnResolver scanTemporalColumns(Map<ColumnRefOperator, Column> colRefToColumn) {
        return (operand, kind) -> kind == FunctionPreimage.Kind.TEMPORAL
                && operand instanceof ColumnRefOperator ref && colRefToColumn.containsKey(ref);
    }

    /**
     * Predicates to push to a native engine next to {@code conjuncts}, to skip files on partition values and file
     * statistics. Disjunctions (the ranges of an IN list) are kept: they are not evaluated on rows.
     */
    public static List<ScalarOperator> forFileSkipping(Connector connector, List<ScalarOperator> conjuncts,
                                                       FunctionPreimage.ColumnResolver resolver) {
        if (conjuncts.isEmpty() || !isFunctionPruningEnabled(connector)) {
            return List.of();
        }
        try {
            return FunctionPreimage.deriveColumnPredicates(conjuncts, resolver);
        } catch (RuntimeException e) {
            LOG.debug("failed to derive {} file-skipping preimages", connector, e);
            return List.of();
        }
    }

    /**
     * Predicates to classify with the scan's conjuncts for partition pruning: those on partition columns prune
     * partitions, the others go to the BE. A disjunction is kept only on {@code partitionColumns} alone, so no OR is
     * evaluated on every row (see {@link FunctionPreimage#deriveRangePredicates}).
     */
    public static List<ScalarOperator> forPartitionPruning(Connector connector, List<ScalarOperator> conjuncts,
                                                           FunctionPreimage.ColumnResolver resolver,
                                                           Set<ColumnRefOperator> partitionColumns) {
        List<ScalarOperator> result = new ArrayList<>();
        for (ScalarOperator predicate : forFileSkipping(connector, conjuncts, resolver)) {
            if (!FunctionPreimage.isDisjunction(predicate)
                    || partitionColumns.containsAll(Utils.extractColumnRef(predicate))) {
                result.add(predicate);
            }
        }
        return result;
    }

    /**
     * A preimage of several conjuncts together ({@link FunctionPreimage#deriveJoint}), split into conjuncts.
     */
    public record JointPreimage(List<ScalarOperator> inputs, List<ScalarOperator> pieces) {
    }

    /**
     * The preimages among {@link #forFileSkipping} that come from several conjuncts together, with the conjuncts
     * they come from: the statistics replace those conjuncts as a group.
     */
    public static List<JointPreimage> jointForFileSkipping(Connector connector, List<ScalarOperator> conjuncts,
                                                           FunctionPreimage.ColumnResolver resolver) {
        if (conjuncts.isEmpty() || !isFunctionPruningEnabled(connector)) {
            return List.of();
        }
        try {
            List<JointPreimage> result = new ArrayList<>();
            for (FunctionPreimage.Joint joint : FunctionPreimage.deriveJoint(conjuncts, resolver)) {
                result.add(new JointPreimage(joint.inputs(), Utils.extractConjuncts(joint.preimage())));
            }
            return result;
        } catch (RuntimeException e) {
            LOG.debug("failed to derive {} joint preimages", connector, e);
            return List.of();
        }
    }

    /**
     * The preimages among {@link #forPartitionPruning} that come from several conjuncts together, with the conjuncts
     * they come from; one with a disjunction the partition pruning leaves out is left out too.
     */
    public static List<JointPreimage> jointForPartitionPruning(Connector connector, List<ScalarOperator> conjuncts,
                                                               FunctionPreimage.ColumnResolver resolver,
                                                               Set<ColumnRefOperator> partitionColumns) {
        return jointForFileSkipping(connector, conjuncts, resolver).stream()
                .filter(joint -> joint.pieces().stream().allMatch(piece -> !FunctionPreimage.isDisjunction(piece)
                        || partitionColumns.containsAll(Utils.extractColumnRef(piece))))
                .toList();
    }

    /**
     * Predicates to add to the BE scan conjuncts, so the BE prunes row groups (it only does so on a bare column);
     * without disjunctions, see {@link FunctionPreimage#deriveRangePredicates}.
     */
    public static List<ScalarOperator> forBeConjuncts(Connector connector, List<ScalarOperator> conjuncts,
                                                      FunctionPreimage.ColumnResolver resolver) {
        if (conjuncts.isEmpty() || !isFunctionPruningEnabled(connector)) {
            return List.of();
        }
        try {
            return FunctionPreimage.deriveRangePredicates(conjuncts, resolver);
        } catch (RuntimeException e) {
            LOG.debug("failed to derive {} scan preimages", connector, e);
            return List.of();
        }
    }

    // ------------------------------------------------------------------------------------------------------------
    // string partition columns compared with a temporal value
    // ------------------------------------------------------------------------------------------------------------

    /**
     * A conjunct "contains a string-to-temporal cast" if somewhere in it a string column is wrapped in a cast to
     * a temporal type, e.g. {@code CAST(<string col> AS DATETIME)}. Native pushdown unwraps such casts and then
     * compares in the STRING domain, which over-prunes, so these conjuncts must not be pushed.
     */
    public static boolean containsStringToTemporalCast(ScalarOperator operator) {
        if (operator instanceof CastOperator) {
            ScalarOperator child = operator.getChild(0);
            if (child instanceof ColumnRefOperator && child.getType().isStringType()
                    && (operator.getType().isDate() || operator.getType().isDatetime())) {
                return true;
            }
        }
        for (ScalarOperator child : operator.getChildren()) {
            if (containsStringToTemporalCast(child)) {
                return true;
            }
        }
        return false;
    }

    // ------------------------------------------------------------------------------------------------------------
    // the conjuncts a partition-pruned row count includes
    // ------------------------------------------------------------------------------------------------------------

    /**
     * Whether {@code conjunct} references only the given partition columns (lower-cased), and at least one: pruning by
     * partition values then keeps exactly the rows that satisfy it, once it is converted whole.
     */
    public static boolean onlyOnColumns(ScalarOperator conjunct, Set<String> lowerCaseColumns) {
        List<ColumnRefOperator> refs = conjunct.getColumnRefs();
        return !refs.isEmpty() && refs.stream()
                .allMatch(ref -> lowerCaseColumns.contains(ref.getName().toLowerCase(Locale.ROOT)));
    }

    /**
     * Whether a native converter turns {@code conjunct} into a predicate with nothing dropped. A converter may push
     * only the side of an AND that converts (AND(a, b) implies a, so pruning stays correct), at any depth: the
     * conjunct then converts to a weaker predicate, and the rows it keeps are not those of the conjunct. So every AND
     * and OR in it must convert both sides. A NOT is taken as converted: the converters convert nothing in part under
     * a NOT.
     *
     * @param converts whether the converter converts an expression (at the top level, outside a NOT)
     */
    public static boolean convertsWhole(ScalarOperator conjunct, Predicate<ScalarOperator> converts) {
        if (!converts.test(conjunct)) {
            return false;
        }
        if (conjunct instanceof CompoundPredicateOperator compound && !compound.isNot()) {
            return convertsWhole(compound.getChild(0), converts) && convertsWhole(compound.getChild(1), converts);
        }
        return true;
    }

    private static boolean allColumnsAreIdentityStringPartition(ScalarOperator conjunct,
                                                                Set<String> identityStringPartitionColumns) {
        List<ColumnRefOperator> refs = conjunct.getColumnRefs();
        if (refs.isEmpty()) {
            return false;
        }
        for (ColumnRefOperator ref : refs) {
            if (!identityStringPartitionColumns.contains(ref.getName().toLowerCase(Locale.ROOT))) {
                return false;
            }
        }
        return true;
    }

    /**
     * Classifies conjuncts for a connector that pushes predicates to a native engine. When a query compares a STRING
     * partition column with a DATE/DATETIME value, coercion wraps the column in a cast, e.g.
     * {@code CAST(c AS DATETIME) = '2020-06-14 00:00:00'}; native pushdown would unwrap the cast and compare strings,
     * which never matches a {@code 'yyyy-MM-dd'} partition value and prunes every file.
     * <ul>
     *   <li>no string-to-temporal cast -> {@code pushable} (pushed to the native engine as usual);</li>
     *   <li>has such a cast and every referenced column is an identity string partition column -> {@code residual}
     *       (not pushed; evaluated against partition values, see
     *       {@link com.starrocks.connector.PartitionCastPredicatePruner});</li>
     *   <li>has such a cast but references a non-(identity string partition) column - e.g. a data column or a
     *       mixed OR - is dropped from both: not pushed (so the native engine cannot over-prune in the string
     *       domain) and not residual (it cannot be evaluated from partition values alone). Correctness is kept by
     *       the backend filter; only that conjunct's native pruning is given up.</li>
     * </ul>
     * {@code identityStringPartitionColumns} may be passed in any case; membership is case-insensitive.
     */
    public static PartitionResidual splitStringPartitionCast(List<ScalarOperator> conjuncts,
                                                             Set<String> identityStringPartitionColumns) {
        // Normalize to lower case here so callers need not pre-normalize the set.
        Set<String> normalizedPartitionColumns = new HashSet<>();
        for (String name : identityStringPartitionColumns) {
            normalizedPartitionColumns.add(name.toLowerCase(Locale.ROOT));
        }
        List<ScalarOperator> pushable = new ArrayList<>();
        List<ScalarOperator> residual = new ArrayList<>();
        for (ScalarOperator conjunct : conjuncts) {
            if (!containsStringToTemporalCast(conjunct)) {
                pushable.add(conjunct);
            } else if (allColumnsAreIdentityStringPartition(conjunct, normalizedPartitionColumns)) {
                residual.add(conjunct);
            }
            // else: contains a string-to-temporal cast that cannot be evaluated against partition values;
            // drop it from pushdown to avoid unsound native pruning (the backend filter still applies it).
        }
        return new PartitionResidual(pushable, residual);
    }

    // ------------------------------------------------------------------------------------------------------------
    // expressions over identity partition columns the native engine cannot evaluate
    // ------------------------------------------------------------------------------------------------------------

    /**
     * As {@link #splitStringPartitionCast}, and with function pruning enabled for {@code connector} also adds to
     * {@code residual} every pushable conjunct that {@link #isPartitionExpressionResidual is a partition expression
     * residual}, e.g. {@code CAST(concat(year, month, day) AS INT) = 20260901} on identity partition columns
     * {@code year, month, day}. The native converter drops such a conjunct, so without the residual no file is pruned
     * by it. These conjuncts stay in {@code pushable} as well, so the predicate pushed to the native engine is the
     * same as with {@link #splitStringPartitionCast}; the residual only drops files on top of it.
     *
     * @param identityPartitionColumns identity partition columns whose partition value can be bound to a typed
     *                                 constant (see {@link com.starrocks.connector.PartitionCastPredicatePruner
     *                                 #isBindableType}), lower-cased.
     * @param nativelyConverted        whether the native engine prunes with the conjunct by itself.
     */
    public static PartitionResidual splitPartitionResidual(Connector connector, List<ScalarOperator> conjuncts,
                                                           Set<String> identityStringPartitionColumns,
                                                           Set<String> identityPartitionColumns,
                                                           Predicate<ScalarOperator> nativelyConverted) {
        PartitionResidual split = splitStringPartitionCast(conjuncts, identityStringPartitionColumns);
        if (identityPartitionColumns.isEmpty() || !isFunctionPruningEnabled(connector)) {
            return split;
        }
        List<ScalarOperator> residual = new ArrayList<>(split.residual);
        for (ScalarOperator conjunct : split.pushable) {
            try {
                if (isPartitionExpressionResidual(conjunct, identityPartitionColumns, nativelyConverted)) {
                    residual.add(conjunct);
                }
            } catch (RuntimeException e) {
                // the residual only adds pruning: a conjunct that cannot be classified is just not used for it
                LOG.debug("failed to classify {} partition expression residual {}", connector, conjunct, e);
            }
        }
        return residual.size() == split.residual.size() ? split : new PartitionResidual(split.pushable, residual);
    }

    /**
     * Whether {@code conjunct} is evaluated against each file's partition values by
     * {@link #splitPartitionResidual}: every column it references is in {@code identityPartitionColumns} (lower-cased),
     * it is deterministic (it is folded once per partition value, not per row), its folding does not read session
     * state (see {@link PartitionExpressionEvaluator#isEvaluable}), and the native engine does not prune with it by itself
     * ({@code nativelyConverted} is false).
     */
    public static boolean isPartitionExpressionResidual(ScalarOperator conjunct, Set<String> identityPartitionColumns,
                                                        Predicate<ScalarOperator> nativelyConverted) {
        return PartitionExpressionEvaluator.isEvaluable(conjunct, identityPartitionColumns)
                && !nativelyConverted.test(conjunct);
    }

    /**
     * Result of {@link #splitStringPartitionCast} or {@link #splitPartitionResidual}. A residual conjunct may also be
     * in {@code pushable} (see {@link #splitPartitionResidual}).
     */
    public static class PartitionResidual {
        public final List<ScalarOperator> pushable;
        public final List<ScalarOperator> residual;

        public PartitionResidual(List<ScalarOperator> pushable, List<ScalarOperator> residual) {
            this.pushable = pushable;
            this.residual = residual;
        }

        public boolean hasResidual() {
            return !residual.isEmpty();
        }
    }
}
