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

package com.starrocks.planner;

import com.google.common.base.Preconditions;
import com.google.common.collect.Sets;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.StringVariant;
import com.starrocks.catalog.Tablet;
import com.starrocks.catalog.TabletRange;
import com.starrocks.catalog.Tuple;
import com.starrocks.catalog.Variant;
import com.starrocks.common.Config;
import com.starrocks.common.Range;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.ast.expression.NullLiteral;
import com.starrocks.sql.ast.expression.VarBinaryLiteral;
import com.starrocks.type.Type;

import java.time.DateTimeException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.NavigableMap;
import java.util.Set;
import java.util.TreeMap;

public class RangeDistributionPruner implements DistributionPruner {
    // tablets in range order; unused (empty) when degradeToFullScan is true
    private final TreeMap<Range<Tuple>, Long> tabletInOrder;
    // all tablet ids captured from the input, in input order; used as the full-scan fallback result
    private final List<Long> allTabletIds;
    // true when a captured tablet range's arity doesn't match rangeDistributionColumns; a concurrent
    // metadata-only flip can transiently mix old-arity and new-arity tablet ranges, so we fall back to
    // scanning every tablet instead of asserting or silently dropping tablets. Also true when the ranges
    // are not an ordered chain of non-empty, non-overlapping ranges.
    private final boolean degradeToFullScan;
    // range distribution columns
    private final List<Column> rangeDistributionColumns;
    // distribution column filters
    private final Map<String, PartitionColumnFilter> distributionColumnFilters;

    public RangeDistributionPruner(List<Tablet> tabletsInOrder,
                                   List<Column> rangeDistributionColumns,
                                   Map<String, PartitionColumnFilter> distributionColumnFilters) {
        this.rangeDistributionColumns = rangeDistributionColumns;
        this.distributionColumnFilters = distributionColumnFilters;

        // Single pass: capture each tablet's id and range (never call Tablet#getRange() twice) and check
        // its arity in the same iteration, adding the id BEFORE the arity check and never breaking on a
        // mismatch (only flag `degrade`). So a concurrent flip can't swap the range reference between
        // capture and use, and a mismatch found partway through never truncates the id list already
        // captured. The TreeMap is built only after the loop completes.
        List<Long> ids = new ArrayList<>(tabletsInOrder.size());
        List<Range<Tuple>> ranges = new ArrayList<>(tabletsInOrder.size());
        boolean degrade = false;
        for (Tablet tablet : tabletsInOrder) {
            TabletRange tabletRange = tablet.getRange();
            Preconditions.checkState(tabletRange != null && tabletRange.getRange() != null, "Tablet range is null");
            Range<Tuple> range = tabletRange.getRange();
            ids.add(tablet.getId());
            ranges.add(range);

            if (!range.isAll()) {
                int rangeColumnCount = 0;
                if (!range.isMinimum()) {
                    rangeColumnCount = range.getLowerBound().getValues().size();
                } else if (!range.isMaximum()) {
                    rangeColumnCount = range.getUpperBound().getValues().size();
                }
                if (rangeColumnCount != rangeDistributionColumns.size()) {
                    degrade = true;
                }
            }
        }

        TreeMap<Range<Tuple>, Long> tree = new TreeMap<>();
        if (!degrade) {
            for (int i = 0; i < ids.size(); i++) {
                tree.put(ranges.get(i), ids.get(i));
            }
            // Ranges stored by older releases can be reversed or overlap when a lossy split cut changed their order.
            // Such a layout cannot be searched, so read every tablet.
            if (tree.size() != ids.size() || !isOrderedChain(tree.keySet())) {
                degrade = true;
                tree.clear();
            }
        }
        this.allTabletIds = ids;
        this.degradeToFullScan = degrade;
        this.tabletInOrder = tree;
    }

    // Whether every range is non-empty and lies wholly below the next one.
    private static boolean isOrderedChain(Collection<Range<Tuple>> rangesInOrder) {
        Range<Tuple> prev = null;
        for (Range<Tuple> range : rangesInOrder) {
            if (!range.isMinimum() && !range.isMaximum()) {
                int cmp = range.getLowerBound().compareTo(range.getUpperBound());
                if (cmp > 0 || (cmp == 0 && !(range.isLowerBoundIncluded() && range.isUpperBoundIncluded()))) {
                    return false;
                }
            }
            if (prev != null && !prev.isLessThan(range)) {
                return false;
            }
            prev = range;
        }
        return true;
    }

    @Override
    public Collection<Long> prune() {
        if (degradeToFullScan) {
            return new ArrayList<>(allTabletIds);
        }

        if (distributionColumnFilters == null || distributionColumnFilters.isEmpty() ||
            (tabletInOrder.size() == 1 && tabletInOrder.firstEntry().getKey().isAll())) {
            return new ArrayList<>(tabletInOrder.values());
        }

        List<List<Variant>> lowerValuesList = new ArrayList<>();
        List<List<Variant>> upperValuesList = new ArrayList<>();

        List<List<Boolean>> lowerValuesInclusiveList = new ArrayList<>();
        List<List<Boolean>> upperValuesInclusiveList = new ArrayList<>();

        int complex = 1;
        // Tables whose sort key mixes VARBINARY with CHAR/VARCHAR keep the pruning they had before VARBINARY filters
        // existed: CHAR/VARCHAR comparison treats a value and the same value followed by NUL bytes as equal, so such
        // a column is not combined with a VARBINARY value filter in one prefix.
        boolean prefixHasStringKey = false;
        boolean prefixHasVarBinaryValue = false;
        for (int columnIdx = 0; columnIdx < rangeDistributionColumns.size(); columnIdx++) {
            Column column = rangeDistributionColumns.get(columnIdx);
            PartitionColumnFilter filter = distributionColumnFilters.get(column.getName());
            // No filter / function call on this column => prune range by the prefix keys
            if (filter == null || filter.isFromFunctionCall()) {
                break;
            }
            boolean stringKey = column.getType().isStringType();
            boolean varBinaryValue = column.getType().isBinaryType() && filter.hasVarBinaryLiteral();
            if ((stringKey && prefixHasVarBinaryValue) || (varBinaryValue && prefixHasStringKey)) {
                break;
            }
            // Older releases decoded a split boundary chosen by the BE as UTF-8 text and replaced invalid bytes with
            // U+FFFD, so such a stored bound differs from the BE's and rows between the two can sit in either tablet.
            // The two cuts agree on the earlier columns, so prune on those only. A genuine U+FFFD only costs pruning.
            if ((stringKey || column.getType().isBinaryType()) && hasReplacementCharacterBound(columnIdx)) {
                break;
            }

            List<Variant> lowerValues = new ArrayList<>();
            List<Variant> upperValues = new ArrayList<>();
            List<Boolean> lowerValuesInclusive = new ArrayList<>();
            List<Boolean> upperValuesInclusive = new ArrayList<>();

            Variant colMin = null;
            Variant colMax = null;
            try {
                // 1. IN predicate literals (point queries)
                List<LiteralExpr> inPredicateLiterals = filter.getInPredicateLiterals();
                if (inPredicateLiterals != null && !inPredicateLiterals.isEmpty()) {
                    for (LiteralExpr expr : inPredicateLiterals) {
                        // A NULL entry in an IN list never matches any row (SQL three-valued logic), so
                        // it selects no tablets -- skip it. This also avoids parsing the literal "NULL"
                        // as the column type.
                        if (expr instanceof NullLiteral) {
                            continue;
                        }
                        Variant v = toVariant(column.getType(), expr);
                        lowerValues.add(v);
                        upperValues.add(v);
                        lowerValuesInclusive.add(true);
                        upperValuesInclusive.add(true);
                    }
                }

                // 2. Range bounds (>, >=, <, <=, BETWEEN, =)
                LiteralExpr lowerBound = filter.getLowerBound();
                if (lowerBound != null) {
                    colMin = toVariant(column.getType(), lowerBound);
                }

                LiteralExpr upperBound = filter.getUpperBound();
                if (upperBound != null) {
                    colMax = toVariant(column.getType(), upperBound);
                }
            } catch (IllegalArgumentException | DateTimeException e) {
                // A value the column type cannot hold or parse, such as 257 in CAST(tinyint_col AS INT) IN (1, 257),
                // cannot be compared with the stored bounds, so prune on the earlier columns only.
                break;
            }

            // 3. Fill unbounded sides with type-wide min/max
            boolean hasRangeBound = colMin != null || colMax != null;
            if (colMin == null) {
                colMin = Variant.minVariant(column.getType());
            }
            if (colMax == null) {
                colMax = Variant.maxVariant(column.getType());
            }
            if (hasRangeBound) {
                lowerValues.add(colMin);
                upperValues.add(colMax);
                lowerValuesInclusive.add(filter.lowerBoundInclusive);
                upperValuesInclusive.add(filter.upperBoundInclusive);
            } else if (lowerValues.isEmpty() && upperValues.isEmpty()) {
                // no any predicate on this column => prune range by the prefix keys
                break;
            }

            complex = complex * lowerValues.size();
            if (complex > Config.max_distribution_pruner_recursion_depth) {
                // prevent combinatorial explosion, early stop
                break;
            }
            lowerValuesList.add(lowerValues);
            upperValuesList.add(upperValues);
            lowerValuesInclusiveList.add(lowerValuesInclusive);
            upperValuesInclusiveList.add(upperValuesInclusive);
            prefixHasStringKey |= stringKey;
            prefixHasVarBinaryValue |= varBinaryValue;
        }

        // fast path: no range pruning is needed
        if (lowerValuesList.isEmpty() && upperValuesList.isEmpty()) {
            return new ArrayList<>(tabletInOrder.values());
        }

        List<Variant> currentLowerValue = new ArrayList<>();
        List<Variant> currentUpperValue = new ArrayList<>();
        List<Boolean> currentLowerValueInclusive = new ArrayList<>();
        List<Boolean> currentUpperValueInclusive = new ArrayList<>();
        return prune(0, lowerValuesList, upperValuesList, lowerValuesInclusiveList, upperValuesInclusiveList,
                     currentLowerValue, currentUpperValue, currentLowerValueInclusive, currentUpperValueInclusive);
    }

    // Prune logic here is very similar to the one in RangePartitionPruner. Basically, it transaform sql range predicates
    // into Range<Tuple> and then use binary search to find the overlapping tablets. But this transformation is not equivalent
    // to the sql range predicates, for example: 1 <= c1 <= 2 AND 10 <= c2 <= 20 is subset of (1, 10) <= (c1, c2) <= (2, 20)
    // But for simplicity, we still use the transformation to prune the tablets here and optimize it later.
    // TODO: optimize the pruning logic by Skip-Scan
    private Collection<Long> prune(int columnIdx, List<List<Variant>> lowerValuesList,
                                   List<List<Variant>> upperValuesList,
                                   List<List<Boolean>> lowerValuesInclusiveList,
                                   List<List<Boolean>> upperValuesInclusiveList,
                                   List<Variant> currentLowerValue,
                                   List<Variant> currentUpperValue,
                                   List<Boolean> currentLowerValueInclusive,
                                   List<Boolean> currentUpperValueInclusive) {
        // lowerValuesList / upperValuesList size may less than rangeDistributionColumns size
        if (columnIdx == lowerValuesList.size()) {
            int prefixKeyLength = columnIdx;
            // Fill remaining columns with [-inf, +inf] to ensure the query range matches the tablet range length
            for (int i = prefixKeyLength; i < rangeDistributionColumns.size(); i++) {
                Column col = rangeDistributionColumns.get(i);
                currentLowerValue.add(Variant.minVariant(col.getType()));
                currentUpperValue.add(Variant.maxVariant(col.getType()));
                // Fill remaining columns with inclusive to ensure the filling values do not affect the judgement of
                // inclusive flag of the query range
                currentLowerValueInclusive.add(true);
                currentUpperValueInclusive.add(true);
            }

            Tuple lowerTuple = new Tuple(currentLowerValue);
            Tuple upperTuple = new Tuple(currentUpperValue);
            boolean lowerInclusive = currentLowerValueInclusive.stream().allMatch(Boolean::booleanValue);
            boolean upperInclusive = currentUpperValueInclusive.stream().allMatch(Boolean::booleanValue);
            Range<Tuple> queryRange = Range.of(lowerTuple, upperTuple, lowerInclusive, upperInclusive);

            Set<Long> result = Sets.newHashSet();
            NavigableMap<Range<Tuple>, Long> subMap;
            Entry<Range<Tuple>, Long> lower = tabletInOrder.lowerEntry(queryRange);
            Entry<Range<Tuple>, Long> upper = tabletInOrder.higherEntry(queryRange);

            if (lower == null && upper == null) {
                subMap = tabletInOrder;
            } else if (lower != null && upper != null) {
                subMap = tabletInOrder.subMap(lower.getKey(), false, upper.getKey(), false);
            } else if (lower != null) {
                subMap = tabletInOrder.tailMap(lower.getKey(), false);
            } else {
                subMap = tabletInOrder.headMap(upper.getKey(), false);
            }

            if (subMap != null && !subMap.isEmpty()) {
                result.addAll(subMap.values());
            }

            for (int i = prefixKeyLength; i < rangeDistributionColumns.size(); i++) {
                currentLowerValue.remove(currentLowerValue.size() - 1);
                currentUpperValue.remove(currentUpperValue.size() - 1);
                currentLowerValueInclusive.remove(currentLowerValueInclusive.size() - 1);
                currentUpperValueInclusive.remove(currentUpperValueInclusive.size() - 1);
            }

            return result;
        }

        List<Variant> candidateLowerValues = lowerValuesList.get(columnIdx);
        List<Variant> candidateUpperValues = upperValuesList.get(columnIdx);
        Set<Long> resultSet = Sets.newHashSet();
        for (int i = 0; i < candidateLowerValues.size(); i++) {
            currentLowerValue.add(candidateLowerValues.get(i));
            currentUpperValue.add(candidateUpperValues.get(i));
            currentLowerValueInclusive.add(lowerValuesInclusiveList.get(columnIdx).get(i));
            currentUpperValueInclusive.add(upperValuesInclusiveList.get(columnIdx).get(i));
            resultSet.addAll(prune(columnIdx + 1,
                    lowerValuesList, upperValuesList,
                    lowerValuesInclusiveList, upperValuesInclusiveList,
                    currentLowerValue, currentUpperValue,
                    currentLowerValueInclusive, currentUpperValueInclusive));
            currentLowerValueInclusive.remove(currentLowerValueInclusive.size() - 1);
            currentUpperValueInclusive.remove(currentUpperValueInclusive.size() - 1);
            currentLowerValue.remove(currentLowerValue.size() - 1);
            currentUpperValue.remove(currentUpperValue.size() - 1);

            if (resultSet.size() >= tabletInOrder.size()) {
                break;
            }
        }
        return resultSet;
    }

    private boolean hasReplacementCharacterBound(int columnIdx) {
        for (Range<Tuple> range : tabletInOrder.keySet()) {
            if ((!range.isMinimum() && hasReplacementCharacter(range.getLowerBound(), columnIdx))
                    || (!range.isMaximum() && hasReplacementCharacter(range.getUpperBound(), columnIdx))) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasReplacementCharacter(Tuple bound, int columnIdx) {
        List<Variant> values = bound.getValues();
        return columnIdx < values.size() && values.get(columnIdx) instanceof StringVariant value
                && value.containsReplacementCharacter();
    }

    // Convert a range-bound literal to a Variant. An IS NULL predicate reaches the pruner as a
    // NullLiteral bound whose getStringValue() is the string "NULL". A NULL sort-key value is encoded
    // as NullVariant, which sorts as the smallest real value (matching the BE null-first key
    // encoding), so a NULL bound must compare as NullVariant -- passing "NULL" to Variant.of() would
    // parse it as the column type and throw for numeric/date types. A VARBINARY literal carries its
    // value as bytes; its string form is hex text, so build the Variant from the bytes.
    private static Variant toVariant(Type type, LiteralExpr literal) {
        if (literal instanceof NullLiteral) {
            return Variant.nullVariant(type);
        }
        if (literal instanceof VarBinaryLiteral) {
            return Variant.of(type, ((VarBinaryLiteral) literal).getValue());
        }
        return Variant.of(type, literal.getStringValue());
    }
}
