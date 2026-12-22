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


package com.starrocks.sql.optimizer.transformer;

import com.starrocks.catalog.Column;
import com.starrocks.catalog.Index;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Table;
import com.starrocks.common.InvertedIndexParams;
import com.starrocks.sql.analyzer.IndexAnalyzer;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.IndexDef;
import com.starrocks.sql.ast.expression.MatchExpr;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.MatchExprOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;

import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Function;

/**
 * The properties of the GIN index a MATCH reads, which let the BE evaluate the MATCH row by row with the
 * index's tokenizer wherever the scan cannot answer it from the index.
 */
public final class MatchGinProperties {
    private MatchGinProperties() {
    }

    /**
     * Returns the properties of the GIN index on {@code column} of {@code table}. A column without a GIN index can
     * never answer a MATCH, and an untokenized index holds no phrase, so those are rejected.
     */
    public static Map<String, String> resolve(MatchExpr.MatchOperator matchOperator, Table table, Column column) {
        if (table instanceof OlapTable) {
            List<Index> indexes = ((OlapTable) table).getIndexes();
            if (indexes != null) {
                for (Index index : indexes) {
                    if (index.getIndexType() == IndexDef.IndexType.GIN && index.getColumns().stream()
                            .anyMatch(id -> id.equalsIgnoreCase(column.getColumnId()))) {
                        Map<String, String> properties =
                                index.getProperties() == null ? Map.of() : Map.copyOf(index.getProperties());
                        if (matchOperator == MatchExpr.MatchOperator.MATCH_PHRASE && isUntokenized(properties)) {
                            // The index keeps each value as one term, so it holds no phrase to match.
                            throw new SemanticException("MATCH_PHRASE requires a GIN index with a parser on column '"
                                    + column.getName() + "'");
                        }
                        return properties;
                    }
                }
            }
        }
        throw new SemanticException("MATCH requires a GIN index on column '" + column.getName() + "'");
    }

    /**
     * Gives every MATCH in {@code predicate} that has no index properties yet, and matches a column of this scan,
     * the properties of that column's GIN index. A MATCH on a column not traced to a base column while planning,
     * e.g. a UNION output, gets no properties then; once pushed down to a scan, its column is known.
     */
    public static ScalarOperator bindToScan(ScalarOperator predicate, Table table,
                                            Map<ColumnRefOperator, Column> scanColumns) {
        return bind(predicate, match -> {
            Column column = scanColumns.get((ColumnRefOperator) match.getChild(0));
            return column == null ? null : resolve(match.getMatchOperator(), table, column);
        });
    }

    /**
     * Gives every MATCH in {@code scalar} that reads a column and has no index properties yet the properties
     * {@code resolver} returns for it; a MATCH it returns null for is left as it is. Returns {@code scalar} itself
     * when nothing changes, otherwise a copy: the original may be shared with other plans.
     */
    public static ScalarOperator bind(ScalarOperator scalar,
                                      Function<MatchExprOperator, Map<String, String>> resolver) {
        if (scalar instanceof MatchExprOperator) {
            MatchExprOperator match = (MatchExprOperator) scalar;
            if (match.getGinProperties() != null || !(match.getChild(0) instanceof ColumnRefOperator)) {
                return scalar;
            }
            Map<String, String> properties = resolver.apply(match);
            if (properties == null) {
                return scalar;
            }
            return new MatchExprOperator(match.getMatchOperator(), properties, match.getChild(0), match.getChild(1));
        }
        ScalarOperator result = scalar;
        for (int i = 0; i < scalar.getChildren().size(); i++) {
            ScalarOperator child = scalar.getChild(i);
            ScalarOperator bound = bind(child, resolver);
            if (bound != child) {
                if (result == scalar) {
                    result = scalar.clone();
                }
                result.setChild(i, bound);
            }
        }
        return result;
    }

    /**
     * Returns whether two GIN indexes tokenize text the same way, i.e. have the same properties (keys compared
     * ignoring case), so a MATCH over values from both can be evaluated with either.
     */
    public static boolean sameIndex(Map<String, String> a, Map<String, String> b) {
        return normalize(a).equals(normalize(b));
    }

    private static Map<String, String> normalize(Map<String, String> properties) {
        Map<String, String> normalized = new TreeMap<>();
        properties.forEach((key, value) -> normalized.put(key.toLowerCase(Locale.ROOT), value));
        return normalized;
    }

    private static boolean isUntokenized(Map<String, String> ginProperties) {
        for (Map.Entry<String, String> entry : ginProperties.entrySet()) {
            if (entry.getKey().equalsIgnoreCase(InvertedIndexParams.IndexParamsKey.PARSER.name())) {
                return entry.getValue().equalsIgnoreCase(IndexAnalyzer.INVERTED_INDEX_PARSER_NONE);
            }
        }
        return true;
    }
}
