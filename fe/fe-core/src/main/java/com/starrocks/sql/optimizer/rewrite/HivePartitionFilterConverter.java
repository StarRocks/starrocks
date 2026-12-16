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
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.operator.logical.LogicalScanOperator;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.type.Type;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * Converts strictly safe Hive partition predicates to the filter syntax accepted by
 * Hive Metastore {@code get_partitions_by_filter}.
 *
 * <p>Scope is intentionally restricted to {@code STRING} partition columns with {@code =},
 * {@code IN}, partial {@code AND}, and {@code OR} (only when every branch converts) so HMS
 * DirectSQL / JDO / collation differences can never silently drop matching partitions.
 * Any extra partitions returned due to case-insensitive collations are still pruned by
 * StarRocks FE {@code ListPartitionPruner}.
 */
public final class HivePartitionFilterConverter {
    private static final Pattern HIVE_IDENTIFIER = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");

    private HivePartitionFilterConverter() {
    }

    public static Optional<String> convert(LogicalScanOperator operator, List<Column> partitionColumns,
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
        return convert(predicate, partitionColumnMap);
    }

    static Optional<String> convert(ScalarOperator predicate, Map<ColumnRefOperator, Column> partitionColumnMap) {
        if (predicate == null || partitionColumnMap.isEmpty()) {
            return Optional.empty();
        }
        if (predicate instanceof BinaryPredicateOperator) {
            return convertBinaryPredicate((BinaryPredicateOperator) predicate, partitionColumnMap);
        }
        if (predicate instanceof InPredicateOperator) {
            return convertInPredicate((InPredicateOperator) predicate, partitionColumnMap);
        }
        if (predicate instanceof CompoundPredicateOperator) {
            return convertCompoundPredicate((CompoundPredicateOperator) predicate, partitionColumnMap);
        }
        return Optional.empty();
    }

    private static Optional<String> convertBinaryPredicate(
            BinaryPredicateOperator predicate, Map<ColumnRefOperator, Column> partitionColumnMap) {
        if (predicate.getBinaryType() != BinaryType.EQ) {
            return Optional.empty();
        }

        ScalarOperator left = predicate.getChild(0);
        ScalarOperator right = predicate.getChild(1);
        ColumnRefOperator columnRef;
        ConstantOperator constant;
        if (left instanceof ColumnRefOperator && right instanceof ConstantOperator) {
            columnRef = (ColumnRefOperator) left;
            constant = (ConstantOperator) right;
        } else if (left instanceof ConstantOperator && right instanceof ColumnRefOperator) {
            columnRef = (ColumnRefOperator) right;
            constant = (ConstantOperator) left;
        } else {
            return Optional.empty();
        }

        Column column = partitionColumnMap.get(columnRef);
        if (!isSupportedPartitionColumn(column) || constant.isNull()) {
            return Optional.empty();
        }

        return formatStringLiteral(column.getType(), constant)
                .map(literal -> column.getName() + " = " + literal);
    }

    private static Optional<String> convertInPredicate(
            InPredicateOperator predicate, Map<ColumnRefOperator, Column> partitionColumnMap) {
        if (predicate.isNotIn() || !(predicate.getChild(0) instanceof ColumnRefOperator)) {
            return Optional.empty();
        }

        Column column = partitionColumnMap.get((ColumnRefOperator) predicate.getChild(0));
        if (!isSupportedPartitionColumn(column)) {
            return Optional.empty();
        }

        List<String> literals = new ArrayList<>();
        for (ScalarOperator child : predicate.getListChildren()) {
            if (!(child instanceof ConstantOperator) || ((ConstantOperator) child).isNull()) {
                return Optional.empty();
            }
            Optional<String> literal = formatStringLiteral(column.getType(), (ConstantOperator) child);
            if (literal.isEmpty()) {
                return Optional.empty();
            }
            literals.add(literal.get());
        }
        if (literals.isEmpty()) {
            return Optional.empty();
        }
        if (literals.size() == 1) {
            return Optional.of(column.getName() + " = " + literals.get(0));
        }

        return Optional.of(literals.stream()
                .map(literal -> column.getName() + " = " + literal)
                .collect(Collectors.joining(" or ", "(", ")")));
    }

    private static Optional<String> convertCompoundPredicate(
            CompoundPredicateOperator predicate, Map<ColumnRefOperator, Column> partitionColumnMap) {
        if (predicate.isNot()) {
            return Optional.empty();
        }

        List<String> convertedChildren = new ArrayList<>();
        for (ScalarOperator child : predicate.getChildren()) {
            Optional<String> converted = convert(child, partitionColumnMap);
            if (converted.isPresent()) {
                convertedChildren.add(converted.get());
            } else if (predicate.isOr()) {
                return Optional.empty();
            }
        }

        if (convertedChildren.isEmpty()) {
            return Optional.empty();
        }
        if (convertedChildren.size() == 1) {
            return Optional.of(convertedChildren.get(0));
        }

        String separator = predicate.isAnd() ? " and " : " or ";
        return Optional.of(convertedChildren.stream()
                .collect(Collectors.joining(separator, "(", ")")));
    }

    private static boolean isSupportedPartitionColumn(Column column) {
        return column != null
                && column.getType().isStringType()
                && HIVE_IDENTIFIER.matcher(column.getName()).matches();
    }

    private static Optional<String> formatStringLiteral(Type partitionType, ConstantOperator constant) {
        if (!partitionType.isStringType()
                || !constant.getType().isStringType()
                || !(constant.getValue() instanceof String)) {
            return Optional.empty();
        }
        return quoteStringLiteral((String) constant.getValue());
    }

    private static Optional<String> quoteStringLiteral(String value) {
        // HMS filter literals treat backslashes as escape characters (with inconsistent unescaping
        // across DirectSQL and JDO) and cannot safely embed raw newlines or NUL bytes. Declining
        // pushdown falls back to FE ListPartitionPruner without risking silently dropped partitions.
        for (int i = 0; i < value.length(); i++) {
            char ch = value.charAt(i);
            if (ch == '\\' || ch == '\r' || ch == '\n' || ch == '\0') {
                return Optional.empty();
            }
        }
        if (value.indexOf('"') < 0) {
            return Optional.of("\"" + value + "\"");
        }
        if (value.indexOf('\'') < 0) {
            return Optional.of("'" + value + "'");
        }
        return Optional.empty();
    }
}
