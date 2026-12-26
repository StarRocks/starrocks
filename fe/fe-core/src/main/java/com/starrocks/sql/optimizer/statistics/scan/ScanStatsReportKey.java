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

package com.starrocks.sql.optimizer.statistics.scan;

import com.starrocks.sql.ExpressionPrinter;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Keys a file-level statistics collection by its predicate, and maps the conjuncts a cached result reports onto the
 * conjuncts of the scan that reuses it. Columns are rendered by name, so another scan of the table (a self-join) that
 * filters alike renders alike; every AND / OR / NOT is grouped, so that two predicate trees that only group alike (the
 * operators' toString drops the grouping) never share a key. Names and string constants carry their length, as both
 * are printed unescaped and could otherwise run into the punctuation around them.
 */
public final class ScanStatsReportKey {
    private static final ExpressionPrinter<Void> PRINTER = new ExpressionPrinter<>() {
        @Override
        public String visitCompoundPredicate(CompoundPredicateOperator predicate, Void context) {
            return predicate.getCompoundType() + "(" + predicate.getChildren().stream()
                    .map(child -> print(child, context)).collect(Collectors.joining(", ")) + ")";
        }

        @Override
        public String visitVariableReference(ColumnRefOperator variable, Void context) {
            return variable.getName().length() + ":" + variable.getName();
        }

        @Override
        public String visitConstant(ConstantOperator literal, Void context) {
            if (!literal.getType().isStringType()) {
                return super.visitConstant(literal, context);
            }
            if (literal.isNull()) {
                return "NULL";
            }
            String value = String.valueOf(literal.getValue());
            return value.length() + ":'" + value + "'";
        }
    };

    private ScanStatsReportKey() {
    }

    /** The predicate rendered with its columns by name; empty for none. */
    public static String print(ScalarOperator predicate) {
        return predicate == null ? "" : PRINTER.print(predicate);
    }

    /**
     * The {@code reported} conjuncts of a collection, each replaced by the one of {@code conjuncts} rendered alike;
     * null when one of them is not there, so the collection is not reused for this scan.
     */
    public static List<ScalarOperator> onConjuncts(List<ScalarOperator> reported, List<ScalarOperator> conjuncts) {
        Map<String, ScalarOperator> byKey = new HashMap<>();
        conjuncts.forEach(conjunct -> byKey.putIfAbsent(print(conjunct), conjunct));
        List<ScalarOperator> mapped = new ArrayList<>(reported.size());
        for (ScalarOperator conjunct : reported) {
            ScalarOperator own = byKey.get(print(conjunct));
            if (own == null) {
                return null;
            }
            mapped.add(own);
        }
        return mapped;
    }
}
