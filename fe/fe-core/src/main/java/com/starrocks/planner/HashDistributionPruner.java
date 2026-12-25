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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/planner/HashDistributionPruner.java

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package com.starrocks.planner;

import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.starrocks.catalog.Column;
import com.starrocks.common.Config;
import com.starrocks.connector.PartitionUtil;
import com.starrocks.sql.ast.expression.InPredicate;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.ast.expression.SlotRef;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;

/*
 * Prune the distribution by distribution columns' predicate, recursively.
 * It only supports binary equal predicate and in predicate with AND combination.
 * For example:
 *      where a = 1 and b in (2,3,4) and c in (5,6,7)
 *      a/b/c are distribution columns
 *
 * the config 'max_distribution_pruner_recursion_depth' will limit the max recursion depth of pruning.
 * the recursion depth is calculated by the product of element number of all predicates.
 * The above example's depth is 9(= 1 * 3 * 3)
 *
 * If depth is larger than 'max_distribution_pruner_recursion_depth', all buckets will be return without pruning.
 */
public class HashDistributionPruner implements DistributionPruner {
    private static final Logger LOG = LogManager.getLogger(HashDistributionPruner.class);

    // tablet ids in order
    private final List<Long> tabletIdsInOrder;
    // distribution columns
    private final List<Column> distributionColumns;
    // distribution column filters
    private final Map<String, PartitionColumnFilter> distributionColumnFilters;

    public HashDistributionPruner(List<Long> tabletIdsInOrder, List<Column> distributionColumns,
                                  Map<String, PartitionColumnFilter> distributionColumnFilters) {
        this.tabletIdsInOrder = tabletIdsInOrder;
        this.distributionColumns = distributionColumns;
        this.distributionColumnFilters = distributionColumnFilters;
    }

    // columnId: which column to compute
    // hashKey: the key which to compute hash value
    public Collection<Long> prune(int columnId, HashDistributionKey hashKey, int complex) {
        if (columnId == distributionColumns.size()) {
            // compute Hash Key
            long hashValue = hashKey.getHashValue();
            return Lists.newArrayList(tabletIdsInOrder.get((int) ((hashValue & 0xffffffff) % tabletIdsInOrder.size())));
        }
        Column keyColumn = distributionColumns.get(columnId);
        PartitionColumnFilter filter = distributionColumnFilters.get(keyColumn.getName());
        if (null == filter) {
            // no filter in this column, no partition Key
            // return all subPartition, should return physical buckets
            return tabletIdsInOrder;
        }

        List<LiteralExpr> inPredicateLiterals = filter.getInPredicateLiterals();
        if (null == inPredicateLiterals ||
                inPredicateLiterals.size() * complex > Config.max_distribution_pruner_recursion_depth) {
            LiteralExpr lowerBound = filter.getLowerBound();
            LiteralExpr upperBound = filter.getUpperBound();
            // equal one value
            if (filter.lowerBoundInclusive && filter.upperBoundInclusive
                    && lowerBound != null && upperBound != null
                    && 0 == lowerBound.compareLiteral(upperBound)
                    && !filter.isFromFunctionCall()) {
                try {
                    boolean isConvertToDate = PartitionUtil.isConvertToDate(keyColumn.getType(), lowerBound.getType());
                    hashKey.pushColumn(filter.getLowerBound(isConvertToDate), keyColumn.getType());
                    Collection<Long> result = prune(columnId + 1, hashKey, complex);
                    hashKey.popColumn();
                    return result;
                } catch (Exception e) {
                    LOG.warn("Prune distribution key {} with predicate {} failed:", keyColumn, filter, e);
                    return tabletIdsInOrder;
                }
            }
            // return all SubPartition
            return tabletIdsInOrder;
        }

        InPredicate inPredicate = filter.getInPredicate();
        if ((null != inPredicate && !(inPredicate.getChild(0) instanceof SlotRef))
                || filter.isInPredicateFromFunctionCall()) {
            // return all SubPartition
            return tabletIdsInOrder;
        }

        Set<Long> resultSet = Sets.newHashSet();
        int inElementNum = inPredicateLiterals.size();
        int newComplex = inElementNum * complex;
        for (LiteralExpr expr : inPredicateLiterals) {
            hashKey.pushColumn(expr, keyColumn.getType());
            Collection<Long> subList = prune(columnId + 1, hashKey, newComplex);
            resultSet.addAll(subList);
            hashKey.popColumn();
            if (resultSet.size() >= tabletIdsInOrder.size()) {
                break;
            }
        }
        return resultSet;
    }

    public Collection<Long> prune() {
        // Tables whose distribution key mixes VARBINARY with CHAR/VARCHAR keep the pruning they had before VARBINARY
        // filters existed: the load path hashes CHAR values before cutting them at NUL, and CHAR/VARCHAR comparison treats
        // a value and the same value followed by NUL bytes as equal, so a VARBINARY value filter reads every bucket.
        boolean hasStringKey = false;
        boolean hasVarBinaryValue = false;
        for (Column column : distributionColumns) {
            PartitionColumnFilter filter = distributionColumnFilters.get(column.getName());
            hasStringKey |= column.getType().isStringType();
            hasVarBinaryValue |= column.getType().isBinaryType() && filter != null && filter.hasVarBinaryLiteral();
        }
        if (hasStringKey && hasVarBinaryValue) {
            return tabletIdsInOrder;
        }
        HashDistributionKey hashKey = new HashDistributionKey();
        return prune(0, hashKey, 1);
    }
}
