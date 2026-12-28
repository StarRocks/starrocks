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

import com.starrocks.catalog.Function;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.CaseWhenOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.scalar.BottomUpScalarOperatorRewriteRule;
import com.starrocks.sql.optimizer.rewrite.scalar.FoldConstantsRule;
import com.starrocks.sql.optimizer.rewrite.scalar.ScalarOperatorRewriteRule;
import com.starrocks.type.BooleanType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.Type;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import java.util.regex.Pattern;

/**
 * Evaluates a conjunct that references only partition columns against one partition's values, so a partition (or a
 * file) whose values cannot satisfy it is pruned, whatever expression the conjunct is: e.g.
 * {@code CAST(concat(year, month, day) AS INT) = 20260901}, {@code p % 2 = 0} or {@code p1 + p2 = 3}.
 *
 * <p>The conjunct is folded with each referenced column bound to the partition's value as a constant of the column's
 * type, using the FE constant folding (the same semantics as the backend filter). Pruning is conservative: only a
 * definite {@code false} or {@code NULL} drops the partition; anything indeterminate (a NULL partition value the
 * conjunct does not propagate, see {@link #propagatesNull}, a value that does not bind, a fold that does not reach a
 * constant, a fold error) keeps it. The conjunct must still be evaluated by the backend on the kept rows.
 *
 * <p>{@link #mayMatch} drops a partition only for a conjunct whose FE folding is known to agree with the backend
 * ({@link #isFoldSafe}): an allow-list of operators, functions and casts, over ASCII strings only. Any other
 * expression (e.g. a regular expression, URL parsing, FLOAT, DECIMAL or LARGEINT arithmetic, a TIME value) keeps every
 * partition, since a folding that differs from the backend would drop rows. Once the partition values are bound, the
 * inputs the two sides parse differently must also be in a form both read alike (see boundInputsAgree).
 *
 * <p>Connector agnostic: the callers bind the values (a Hive partition key, a Delta Lake / Iceberg file's partition
 * tuple, ...).
 */
public final class PartitionExpressionEvaluator {
    private static final Logger LOG = LogManager.getLogger(PartitionExpressionEvaluator.class);

    // Functions whose FE folding reads the session (time zone, sql_mode) or the JVM time zone. The conjunct may be
    // folded on a thread without the query's ConnectContext (e.g. a remote file source pulled while scan ranges are
    // deployed), where the FE falls back to the global default and could fold differently from the backend.
    private static final Set<String> SESSION_DEPENDENT_FUNCTIONS = Set.of(
            "from_unixtime", "from_unixtime_ms", "unix_timestamp", "to_datetime", "jodatime_format",
            "str_to_date", "str2date", "current_timezone", "now", "current_timestamp", "localtime",
            "localtimestamp", "curdate", "current_date", "curtime", "current_time", "utc_timestamp");

    // Functions whose FE folding is known to agree with the backend on ASCII strings and on integer, DOUBLE, DATE and
    // DATETIME values. Not listed: anything whose FE implementation differs, e.g. regexp_* (Java regex vs RE2),
    // url_extract_parameter (key decoding), date_format/str_to_date (pattern handling).
    private static final Set<String> FOLD_SAFE_FUNCTIONS = Set.of(
            "add", "subtract", "multiply", "divide", "int_divide", "mod", "negative", "abs",
            "concat", "concat_ws", "substr", "substring", "left", "right",
            "length", "char_length", "character_length", "trim", "ltrim", "rtrim", "lpad", "rpad", "reverse",
            "starts_with", "ends_with",
            "year", "month", "day", "dayofmonth", "quarter", "to_date", "date",
            "if", "ifnull", "coalesce", "nullif");

    // The FE converts the case with the JVM's default locale (e.g. 'I' lowers to a dotless i in tr_TR), the backend
    // converts ASCII letters only: lower/upper are fold-safe only where the locale maps the ASCII letters alike.
    private static final Set<String> CASE_FUNCTIONS = Set.of("lower", "upper", "lcase", "ucase");
    private static final boolean ASCII_CASE_MAPPING = isAsciiCaseMapping();

    // String functions with integer position/length arguments, see boundInputsAgree.
    private static final Set<String> STRING_POSITION_FUNCTIONS = Set.of(
            "substr", "substring", "left", "right", "lpad", "rpad");
    private static final long MAX_STRING_POSITION = 1L << 20;
    private static final Pattern INTEGER_PATTERN = Pattern.compile("[+-]?[0-9]{1,18}");
    private static final Pattern DATE_PATTERN = Pattern.compile("[0-9]{4}-[0-9]{2}-[0-9]{2}|[0-9]{8}");

    private PartitionExpressionEvaluator() {
    }

    /**
     * Whether {@code conjunct} can be evaluated per partition: it references at least one column, every column it
     * references is a partition column ({@code isPartitionColumn}), it is deterministic (it is folded once per
     * partition value, not per row), and its folding does not read session state.
     */
    public static boolean isEvaluable(ScalarOperator conjunct, Predicate<ColumnRefOperator> isPartitionColumn) {
        List<ColumnRefOperator> refs = conjunct.getColumnRefs();
        if (refs.isEmpty()) {
            return false;
        }
        for (ColumnRefOperator ref : refs) {
            if (!isPartitionColumn.test(ref)) {
                return false;
            }
        }
        return !Utils.hasNonDeterministicFunc(conjunct) && !callsSessionDependentFunction(conjunct);
    }

    /**
     * As {@link #isEvaluable(ScalarOperator, Predicate)}, with the partition columns given by lower-cased name.
     */
    public static boolean isEvaluable(ScalarOperator conjunct, Set<String> partitionColumnNames) {
        return isEvaluable(conjunct, ref -> partitionColumnNames.contains(ref.getName().toLowerCase(Locale.ROOT)));
    }

    /**
     * Folds {@code conjunct} with its column references replaced by {@code binding}. Returns {@code false} for a
     * definite {@code false} or {@code NULL} (a WHERE conjunct keeps no row then), {@code true} for a definite
     * {@code true}, and {@code null} when it does not fold to a constant (including any folding error).
     */
    public static Boolean fold(ScalarOperator conjunct, Map<ColumnRefOperator, ? extends ScalarOperator> binding) {
        try {
            return foldBound(new ReplaceColumnRefRewriter(binding).rewrite(conjunct));
        } catch (Exception e) {
            // a strict cast parse failure or any other folding issue: indeterminate
            LOG.debug("partition expression not foldable: {}", conjunct, e);
            return null;
        }
    }

    private static Boolean foldBound(ScalarOperator bound) {
        ScalarOperator folded = foldConstants(bound);
        if (folded instanceof ConstantOperator constant) {
            if (constant.isNull()) {
                return false;
            }
            if (constant.getType().isBoolean()) {
                return constant.getBoolean();
            }
        }
        return null;
    }

    // FoldConstantsRule leaves AND / OR / NOT alone, so e.g. p = 'a' OR p = 'b' would never reach a constant.
    private static final List<ScalarOperatorRewriteRule> FOLD_RULES =
            List.of(new FoldConstantsRule(), new FoldConstantCompoundRule());

    // Folds a copy: the rewriter replaces folded children in place.
    private static ScalarOperator foldConstants(ScalarOperator operator) {
        return new ScalarOperatorRewriter().rewrite(operator.clone(), FOLD_RULES);
    }

    // Folds an AND / OR / NOT whose children are all constants, with SQL three-valued logic.
    private static final class FoldConstantCompoundRule extends BottomUpScalarOperatorRewriteRule {
        @Override
        public ScalarOperator visitCompoundPredicate(CompoundPredicateOperator predicate,
                                                     ScalarOperatorRewriteContext context) {
            List<Boolean> values = new ArrayList<>();
            for (ScalarOperator child : predicate.getChildren()) {
                if (!(child instanceof ConstantOperator constant)
                        || !(constant.isNull() || constant.getType().isBoolean())) {
                    return predicate;
                }
                values.add(constant.isNull() ? null : constant.getBoolean());
            }
            Boolean result;
            if (predicate.isNot()) {
                result = values.get(0) == null ? null : !values.get(0);
            } else {
                // AND: a FALSE decides it, OR: a TRUE decides it; else a NULL makes it NULL
                boolean decisive = !predicate.isAnd();
                if (values.contains(decisive)) {
                    result = decisive;
                } else {
                    result = values.contains(null) ? null : !decisive;
                }
            }
            return result == null ? ConstantOperator.createNull(BooleanType.BOOLEAN)
                    : ConstantOperator.createBoolean(result);
        }
    }

    /**
     * Whether a partition whose column values are {@code binding} may satisfy {@code conjunct}: {@code false} only
     * when the conjunct is {@link #isFoldSafe fold-safe}, every reference is bound to a value without a non-ASCII
     * character, and the conjunct folds to a definite {@code false} or {@code NULL}.
     *
     * <p>A non-ASCII string keeps the partition: the FE string functions can differ from the backend on it, e.g.
     * {@code substr} counts UTF-16 code units where the backend counts UTF-8 characters, and {@code lower}/{@code
     * upper} convert Unicode letters where the backend converts only ASCII ones by default
     * ({@code lower_upper_support_utf8}).
     */
    public static boolean mayMatch(ScalarOperator conjunct, Map<ColumnRefOperator, ConstantOperator> binding) {
        Boolean result = evaluate(conjunct, binding);
        return result == null || result;
    }

    /**
     * The definite result of {@code conjunct} for a partition whose column values are {@code binding}: {@code true}
     * when every row of the partition satisfies it, {@code false} when none does, and {@code null} when it is
     * indeterminate under the conditions of {@link #mayMatch}.
     */
    public static Boolean evaluate(ScalarOperator conjunct, Map<ColumnRefOperator, ConstantOperator> binding) {
        ConstantOperator result = evaluateConstant(conjunct, binding);
        return result == null ? null : !result.isNull() && result.getBoolean();
    }

    /**
     * As {@link #evaluate}, but telling a SQL {@code NULL} result apart: the folded BOOLEAN constant, possibly
     * {@code NULL}; {@code null} when it is indeterminate.
     */
    public static ConstantOperator evaluateConstant(ScalarOperator conjunct,
                                                    Map<ColumnRefOperator, ConstantOperator> binding) {
        if (!isFoldSafe(conjunct)) {
            return null;
        }
        boolean bindsNull = false;
        for (ColumnRefOperator ref : conjunct.getColumnRefs()) {
            ConstantOperator value = binding.get(ref);
            if (value == null || hasNonAsciiString(value)) {
                return null;
            }
            bindsNull |= value.isNull();
        }
        if (bindsNull && !propagatesNull(conjunct)) {
            return null;
        }
        try {
            ScalarOperator bound = new ReplaceColumnRefRewriter(binding).rewrite(conjunct);
            if (!boundInputsAgree(bound)) {
                return null;
            }
            ScalarOperator folded = foldConstants(bound);
            return folded instanceof ConstantOperator constant && (constant.isNull() || constant.getType().isBoolean())
                    ? constant : null;
        } catch (Exception e) {
            LOG.debug("partition expression not foldable: {}", conjunct, e);
            return null;
        }
    }

    /**
     * Whether the inputs the FE and the backend parse differently are, once the partition values are bound, in a form
     * both read alike: a string cast to an integer must be a plain decimal integer and a string cast to a DATE must
     * be {@code yyyy-MM-dd} or {@code yyyyMMdd} (the FE trims control characters and applies a time zone suffix, the
     * backend rejects or ignores them), and an integer argument of a string function must stay far from the int
     * range (the FE overflows computing {@code substr(p, 2, 2147483647)}).
     */
    private static boolean boundInputsAgree(ScalarOperator operator) {
        // descendants first: an inner input must be checked as bound, not as folded by an enclosing check
        for (ScalarOperator child : operator.getChildren()) {
            if (!boundInputsAgree(child)) {
                return false;
            }
        }
        if (operator instanceof CastOperator cast && cast.getChild(0).getType().isStringType()
                && (cast.getType().isFixedPointType() || cast.getType().isDate())) {
            ScalarOperator input = foldConstants(cast.getChild(0));
            if (!(input instanceof ConstantOperator constant)) {
                return false;
            }
            if (!constant.isNull()) {
                String value = constant.getVarchar();
                boolean plain = cast.getType().isDate()
                        ? DATE_PATTERN.matcher(value).matches() : INTEGER_PATTERN.matcher(value).matches();
                if (!plain) {
                    return false;
                }
            }
        } else if (operator instanceof CallOperator call
                && STRING_POSITION_FUNCTIONS.contains(call.getFnName().toLowerCase(Locale.ROOT))) {
            for (ScalarOperator child : call.getChildren()) {
                if (child.getType().isFixedPointType()) {
                    ScalarOperator arg = foldConstants(child);
                    if (!(arg instanceof ConstantOperator constant)) {
                        return false;
                    }
                    if (!constant.isNull() && Math.abs(constant.castTo(IntegerType.BIGINT).map(
                            ConstantOperator::getBigint).orElse(Long.MAX_VALUE)) > MAX_STRING_POSITION) {
                        return false;
                    }
                }
            }
        }
        return true;
    }

    /**
     * Whether a NULL column value may be bound in {@code operator}: every function in it returns NULL for any NULL
     * argument, on both sides. Functions with their own NULL handling (if, coalesce, concat_ws, ...) and CASE are
     * excluded, as their FE folding of a NULL argument is not checked against the backend. Comparisons, IN, IS NULL
     * and AND/OR/NOT follow the SQL three-valued logic.
     */
    public static boolean propagatesNull(ScalarOperator operator) {
        if (operator instanceof CaseWhenOperator) {
            return false;
        }
        // a cast is a CallOperator without a function; a NULL casts to NULL
        if (operator instanceof CallOperator call && !(operator instanceof CastOperator)) {
            Function fn = call.getFunction();
            if (fn == null || fn.isUdf() || GlobalStateMgr.getCurrentState()
                    .isNotAlwaysNullResultWithNullParamFunction(fn.getFunctionName().getFunction())) {
                return false;
            }
        }
        return operator.getChildren().stream().allMatch(PartitionExpressionEvaluator::propagatesNull);
    }

    /**
     * {@code value} as a constant of {@code type}, the type of the column it is bound to, or null when it does not
     * convert (which keeps the partition). String values bind to any string type as they are.
     */
    public static ConstantOperator asType(ConstantOperator value, Type type) {
        if (value == null || value.isNull()) {
            return null;
        }
        if (value.getType().equals(type) || (value.getType().isStringType() && type.isStringType())) {
            return value;
        }
        try {
            return value.castTo(type).orElse(null);
        } catch (RuntimeException e) {
            LOG.debug("partition value {} does not bind as {}", value, type, e);
            return null;
        }
    }

    /**
     * Whether the FE folding of {@code conjunct} agrees with the backend: it is built only from column references,
     * constants without a non-ASCII string, comparison/IN/IS NULL/AND/OR/NOT/CASE, the {@link #FOLD_SAFE_FUNCTIONS},
     * and the casts of {@link #isFoldSafeCast}; and no value in it is a FLOAT, DECIMAL or TIME.
     */
    public static boolean isFoldSafe(ScalarOperator operator) {
        if (!isFoldSafeType(operator.getType())) {
            return false;
        }
        if (operator instanceof ColumnRefOperator) {
            return true;
        }
        if (operator instanceof ConstantOperator) {
            return !hasNonAsciiString(operator);
        }
        if (operator instanceof CastOperator cast) {
            if (!isFoldSafeCast(cast.getChild(0).getType(), cast.getType())) {
                return false;
            }
        } else if (operator instanceof CallOperator call) {
            String name = call.getFnName().toLowerCase(Locale.ROOT);
            if (!FOLD_SAFE_FUNCTIONS.contains(name) && !(ASCII_CASE_MAPPING && CASE_FUNCTIONS.contains(name))) {
                return false;
            }
        } else if (!(operator instanceof BinaryPredicateOperator || operator instanceof InPredicateOperator
                || operator instanceof IsNullPredicateOperator || operator instanceof CompoundPredicateOperator
                || operator instanceof CaseWhenOperator)) {
            return false;
        }
        for (ScalarOperator child : operator.getChildren()) {
            if (!isFoldSafe(child)) {
                return false;
            }
        }
        return true;
    }

    // FLOAT is held as a double in the FE but parsed as single precision by the backend; DECIMAL and TIME folding is
    // not checked against the backend (a TIME cast to DATETIME takes the FE's current date).
    private static boolean isFoldSafeType(Type type) {
        return type.isNull() || type.isBoolean() || isFoldSafeInteger(type) || type.isDouble() || type.isStringType()
                || type.isDate() || type.isDatetime();
    }

    // LARGEINT is excluded: the FE computes it as an unbounded BigInteger, the backend wraps on overflow.
    private static boolean isFoldSafeInteger(Type type) {
        return type.isFixedPointType() && !type.isLargeint();
    }

    private static boolean isAsciiCaseMapping() {
        for (char c = 'a'; c <= 'z'; c++) {
            String lower = String.valueOf(c);
            String upper = String.valueOf((char) (c - 'a' + 'A'));
            if (!upper.toLowerCase(Locale.getDefault()).equals(lower)
                    || !lower.toUpperCase(Locale.getDefault()).equals(upper)) {
                return false;
            }
        }
        return true;
    }

    // A cast both sides convert alike, see also boundInputsAgree. Not allowed: a string to DATETIME (a time zone
    // suffix is applied by the FE and ignored by the backend) or to DOUBLE (Java also reads "1d" or hexadecimal), a
    // DATETIME or DOUBLE to a string (formatting), a DOUBLE or DATE to an integer.
    private static boolean isFoldSafeCast(Type from, Type to) {
        if (from.isNull()) {
            return true;
        }
        if (to.isStringType()) {
            return from.isStringType() || isFoldSafeInteger(from) || from.isBoolean() || from.isDate();
        }
        if (isFoldSafeInteger(to)) {
            return from.isStringType() || isFoldSafeInteger(from) || from.isBoolean();
        }
        if (to.isDouble()) {
            return isFoldSafeInteger(from);
        }
        if (to.isDate()) {
            return from.isStringType() || from.isDate() || from.isDatetime();
        }
        if (to.isDatetime()) {
            return from.isDate() || from.isDatetime();
        }
        if (to.isBoolean()) {
            return from.isBoolean() || isFoldSafeInteger(from);
        }
        return false;
    }

    private static boolean hasNonAsciiString(ScalarOperator operator) {
        if (operator instanceof ConstantOperator constant) {
            if (constant.isNull() || !constant.getType().isStringType()) {
                return false;
            }
            String value = constant.getVarchar();
            for (int i = 0; i < value.length(); i++) {
                if (value.charAt(i) > 0x7F) {
                    return true;
                }
            }
            return false;
        }
        for (ScalarOperator child : operator.getChildren()) {
            if (hasNonAsciiString(child)) {
                return true;
            }
        }
        return false;
    }

    private static boolean callsSessionDependentFunction(ScalarOperator operator) {
        if (operator instanceof CallOperator call
                && SESSION_DEPENDENT_FUNCTIONS.contains(call.getFnName().toLowerCase(Locale.ROOT))) {
            return true;
        }
        for (ScalarOperator child : operator.getChildren()) {
            if (callsSessionDependentFunction(child)) {
                return true;
            }
        }
        return false;
    }
}
