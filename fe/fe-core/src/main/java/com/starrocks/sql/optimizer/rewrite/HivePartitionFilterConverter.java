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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableSet;
import com.starrocks.catalog.Column;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.logical.LogicalScanOperator;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.type.ScalarType;
import com.starrocks.type.Type;
import com.starrocks.type.TypeFactory;
import org.apache.hadoop.hive.common.FileUtils;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * Converts strictly safe Hive partition predicates to the filter syntax accepted by
 * Hive Metastore {@code get_partitions_by_filter}.
 *
 * <p>Scope is intentionally restricted to non-derived top-level conjuncts over {@code STRING}
 * partition columns built from {@code =}, {@code IN}, {@code AND}, and {@code OR} (where each
 * pushed top-level conjunct converts wholly, with no partial {@code AND} dropping inside
 * {@code OR}). This guarantees both that HMS DirectSQL / JDO / collation differences can never
 * silently drop matching partitions, and that every HMS-pushed conjunct corresponds to an exact
 * partition conjunct in {@code ScanOperatorPredicates} / {@code ScanAppliedConjuncts}.
 * Any extra partitions returned due to case-insensitive collations are still pruned by
 * StarRocks FE {@code ListPartitionPruner}.
 */
public final class HivePartitionFilterConverter {
    // Hive Filter.g Identifier requires a leading letter or digit; require a leading ASCII letter so
    // identifiers starting with '_' or digits are never rejected by HMS lexing.
    private static final Pattern HIVE_IDENTIFIER = Pattern.compile("[A-Za-z][A-Za-z0-9_]*");
    // Case-insensitive keyword tokens in Hive Metastore Filter.g that cannot be used as unquoted identifiers.
    private static final Set<String> HIVE_FILTER_RESERVED_KEYWORDS = ImmutableSet.of(
            "and", "or", "not", "like", "in", "between", "const", "struct");
    // Cap total atomic equality predicates emitted into a single HMS filter string (including expanded IN items)
    // to avoid excessive Filter.g parser/stack overhead on HMS.
    static final int MAX_FILTER_PREDICATES = 256;

    static final class ConversionResult {
        private final String expression;
        private final List<ScalarOperator> pushedConjuncts;

        private ConversionResult(String expression, List<ScalarOperator> pushedConjuncts) {
            this.expression = expression;
            this.pushedConjuncts = Collections.unmodifiableList(pushedConjuncts);
        }

        String getExpression() {
            return expression;
        }

        List<ScalarOperator> getPushedConjuncts() {
            return pushedConjuncts;
        }
    }

    private static final class ConvertedFilter {
        private final String expression;
        private final int predicateCount;

        private ConvertedFilter(String expression, int predicateCount) {
            this.expression = expression;
            this.predicateCount = predicateCount;
        }
    }

    private HivePartitionFilterConverter() {
    }

    static Optional<ConversionResult> convertWithConjuncts(LogicalScanOperator operator, List<Column> partitionColumns,
                                                           ScalarOperator predicate) {
        if (predicate == null || partitionColumns.isEmpty()) {
            return Optional.empty();
        }

        Map<ColumnRefOperator, Column> partitionColumnMap = new HashMap<>();
        for (Column partitionColumn : partitionColumns) {
            if (isSupportedPartitionColumn(partitionColumn)) {
                partitionColumnMap.put(operator.getColumnReference(partitionColumn), partitionColumn);
            }
        }
        if (partitionColumnMap.isEmpty()) {
            return Optional.empty();
        }
        return convertTopLevel(predicate, partitionColumnMap);
    }

    @VisibleForTesting
    static Optional<String> convert(ScalarOperator predicate, Map<ColumnRefOperator, Column> partitionColumnMap) {
        return convertTopLevel(predicate, partitionColumnMap).map(ConversionResult::getExpression);
    }

    private static Optional<ConversionResult> convertTopLevel(ScalarOperator predicate,
                                                              Map<ColumnRefOperator, Column> partitionColumnMap) {
        if (predicate == null || partitionColumnMap.isEmpty()) {
            return Optional.empty();
        }

        List<String> convertedExpressions = new ArrayList<>();
        List<ScalarOperator> pushedConjuncts = new ArrayList<>();
        int remaining = MAX_FILTER_PREDICATES;
        for (ScalarOperator conjunct : Utils.extractConjuncts(predicate)) {
            if (remaining <= 0) {
                break;
            }
            // Skip ranges derived only to prune: ScanAppliedConjuncts excludes them from accepted conjuncts
            // and relies on ListPartitionPruner detecting whether they narrowed the exact-conjunct partition set.
            if (conjunct.isFromPredicateRangeDerive()) {
                continue;
            }
            Optional<ConvertedFilter> converted = convertWhole(conjunct, partitionColumnMap, remaining);
            if (converted.isPresent()) {
                convertedExpressions.add(converted.get().expression);
                pushedConjuncts.add(conjunct);
                remaining -= converted.get().predicateCount;
            }
        }

        if (convertedExpressions.isEmpty()) {
            return Optional.empty();
        }
        String expression = convertedExpressions.size() == 1
                ? convertedExpressions.get(0)
                : convertedExpressions.stream().collect(Collectors.joining(" and ", "(", ")"));
        return Optional.of(new ConversionResult(expression, pushedConjuncts));
    }

    private static Optional<ConvertedFilter> convertWhole(ScalarOperator predicate,
                                                          Map<ColumnRefOperator, Column> partitionColumnMap,
                                                          int maxPredicates) {
        if (predicate == null || partitionColumnMap.isEmpty() || maxPredicates <= 0
                || predicate.isFromPredicateRangeDerive()) {
            return Optional.empty();
        }
        if (predicate instanceof BinaryPredicateOperator) {
            return convertBinaryPredicate((BinaryPredicateOperator) predicate, partitionColumnMap);
        }
        if (predicate instanceof InPredicateOperator) {
            return convertInPredicate((InPredicateOperator) predicate, partitionColumnMap, maxPredicates);
        }
        if (predicate instanceof CompoundPredicateOperator) {
            return convertCompoundPredicate((CompoundPredicateOperator) predicate, partitionColumnMap, maxPredicates);
        }
        return Optional.empty();
    }

    private static Optional<ConvertedFilter> convertBinaryPredicate(
            BinaryPredicateOperator predicate, Map<ColumnRefOperator, Column> partitionColumnMap) {
        if (predicate.getBinaryType() != BinaryType.EQ) {
            return Optional.empty();
        }

        // Match ListPartitionPruner#evalBinaryPredicate (column = constant) so every pushed conjunct is
        // evaluated locally as an exact partition conjunct.
        ScalarOperator left = predicate.getChild(0);
        ScalarOperator right = predicate.getChild(1);
        if (!(left instanceof ColumnRefOperator) || !(right instanceof ConstantOperator)) {
            return Optional.empty();
        }
        ColumnRefOperator columnRef = (ColumnRefOperator) left;
        ConstantOperator constant = (ConstantOperator) right;

        Column column = partitionColumnMap.get(columnRef);
        if (!isSupportedPartitionColumn(column) || constant.isNull()) {
            return Optional.empty();
        }

        return formatStringLiteral(column.getType(), constant)
                .map(literal -> new ConvertedFilter(column.getName() + " = " + literal, 1));
    }

    private static Optional<ConvertedFilter> convertInPredicate(
            InPredicateOperator predicate, Map<ColumnRefOperator, Column> partitionColumnMap, int maxPredicates) {
        if (predicate.isNotIn() || !(predicate.getChild(0) instanceof ColumnRefOperator)) {
            return Optional.empty();
        }

        Column column = partitionColumnMap.get((ColumnRefOperator) predicate.getChild(0));
        if (!isSupportedPartitionColumn(column)) {
            return Optional.empty();
        }

        Set<String> literals = new LinkedHashSet<>();
        for (ScalarOperator child : predicate.getListChildren()) {
            if (!(child instanceof ConstantOperator) || ((ConstantOperator) child).isNull()) {
                return Optional.empty();
            }
            Optional<String> literal = formatStringLiteral(column.getType(), (ConstantOperator) child);
            if (literal.isEmpty()) {
                return Optional.empty();
            }
            if (literals.add(literal.get()) && literals.size() > maxPredicates) {
                return Optional.empty();
            }
        }
        if (literals.isEmpty()) {
            return Optional.empty();
        }
        if (literals.size() == 1) {
            String singleLiteral = literals.iterator().next();
            return Optional.of(new ConvertedFilter(column.getName() + " = " + singleLiteral, 1));
        }

        String expression = literals.stream()
                .map(literal -> column.getName() + " = " + literal)
                .collect(Collectors.joining(" or ", "(", ")"));
        return Optional.of(new ConvertedFilter(expression, literals.size()));
    }

    private static Optional<ConvertedFilter> convertCompoundPredicate(
            CompoundPredicateOperator predicate, Map<ColumnRefOperator, Column> partitionColumnMap, int maxPredicates) {
        if (predicate.isNot()) {
            return Optional.empty();
        }

        // Inside a top-level conjunct (e.g. an OR or an AND nested under OR), every child must convert wholly.
        // Allowing partial AND dropping inside OR (such as `(p = 'a' AND c > 1) OR p = 'b'`) would pre-filter
        // HMS partitions using a predicate that is not in ScanOperatorPredicates#partitionConjuncts, breaking
        // ScanAppliedConjuncts#prunedPartitions.
        List<String> convertedChildren = new ArrayList<>();
        int remaining = maxPredicates;
        int totalPredicates = 0;
        for (ScalarOperator child : predicate.getChildren()) {
            if (remaining <= 0) {
                return Optional.empty();
            }
            Optional<ConvertedFilter> converted = convertWhole(child, partitionColumnMap, remaining);
            if (converted.isEmpty()) {
                return Optional.empty();
            }
            convertedChildren.add(converted.get().expression);
            totalPredicates += converted.get().predicateCount;
            remaining -= converted.get().predicateCount;
        }

        if (convertedChildren.isEmpty()) {
            return Optional.empty();
        }
        if (convertedChildren.size() == 1) {
            return Optional.of(new ConvertedFilter(convertedChildren.get(0), totalPredicates));
        }

        String separator = predicate.isAnd() ? " and " : " or ";
        String expression = convertedChildren.stream()
                .collect(Collectors.joining(separator, "(", ")"));
        return Optional.of(new ConvertedFilter(expression, totalPredicates));
    }

    private static boolean isSupportedPartitionColumn(Column column) {
        if (column == null || !isHiveStringType(column.getType())) {
            return false;
        }
        String name = column.getName();
        return HIVE_IDENTIFIER.matcher(name).matches()
                && !HIVE_FILTER_RESERVED_KEYWORDS.contains(name.toLowerCase(Locale.ROOT));
    }

    // HMS get_partitions_by_filter (both DirectSQL and JDO) strictly accepts Hive STRING partition columns,
    // rejecting CHAR(n) and bounded VARCHAR(n) with MetaException. In ColumnTypeConverter#fromHiveType,
    // Hive STRING maps to VarcharType(CATALOG_MAX_VARCHAR_LENGTH), while Hive VARCHAR(n) (n <= 65535) maps to
    // VarcharType(min(n * 4, CATALOG_MAX_VARCHAR_LENGTH)) (<= 262140) and CHAR(n) maps to CharType(n).
    private static boolean isHiveStringType(Type type) {
        return type != null && type.isVarchar()
                && (type.isWildcardVarchar()
                || ((ScalarType) type).getLength() >= TypeFactory.CATALOG_MAX_VARCHAR_LENGTH);
    }

    private static Optional<String> formatStringLiteral(Type partitionType, ConstantOperator constant) {
        if (!isHiveStringType(partitionType)
                || !constant.getType().isStringType()
                || !(constant.getValue() instanceof String)) {
            return Optional.empty();
        }
        return quoteStringLiteral((String) constant.getValue());
    }

    private static Optional<String> quoteStringLiteral(String value) {
        // Decline empty strings and any literal containing characters escaped by Hive's FileUtils#escapePathName
        // (control chars, quotes, backslashes, and partition-path delimiters such as '/', ':', '=', '%', '#').
        // This guarantees identical matching across HMS DirectSQL (raw PART_KEY_VAL) and JDO (escaped PART_NAME)
        // paths without risking silently dropped partitions.
        if (value.isEmpty() || !value.equals(FileUtils.escapePathName(value))) {
            return Optional.empty();
        }
        return Optional.of("\"" + value + "\"");
    }
}
