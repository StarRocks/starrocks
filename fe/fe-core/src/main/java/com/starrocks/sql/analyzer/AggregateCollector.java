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

package com.starrocks.sql.analyzer;

import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.SlotRef;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Collects the same aggregate calls, in the same order, as
 * {@code TreeNode.collect(expressions, ExprUtils.isAggregatePredicate(), list)}, but checks a call for duplicates only
 * against the earlier calls of its bucket instead of all of them. Equal calls always share a bucket: the same function
 * name, the same number of arguments and, for each argument that is a plain {@link SlotRef} without a descriptor, the
 * same column name up to case. Other arguments do not narrow the bucket, because some of them equal an argument of
 * another class (literals) or of another name (a SlotRef subclass). Two slots with descriptors are equal by slot id
 * whatever their names, so once one shows up every call is bucketed by function name alone. A bucket that grows, such
 * as the one of SUM(get_json_double(c.COUNTERS, '$.k1')) ... SUM(get_json_double(c.COUNTERS, '$.k6000')), is
 * indexed by a hash consistent with equals, see {@link ExprEqualsIndex}.
 */
final class AggregateCollector {
    private final List<FunctionCallExpr> aggregates = new ArrayList<>();
    private final Map<String, ExprEqualsIndex> buckets = new HashMap<>();
    private final int indexFrom;
    private boolean bucketByNameOnly = false;

    private AggregateCollector(int indexFrom) {
        this.indexFrom = indexFrom;
    }

    static List<FunctionCallExpr> collect(List<Expr> expressions) {
        return collect(expressions, ExprEqualsIndex.INDEX_FROM);
    }

    // indexFrom: how many calls a bucket holds before it is indexed by hash; tests use small values.
    static List<FunctionCallExpr> collect(List<Expr> expressions, int indexFrom) {
        AggregateCollector collector = new AggregateCollector(indexFrom);
        expressions.forEach(collector::visit);
        return collector.aggregates;
    }

    private void visit(Expr expression) {
        if (ExprUtils.isAggregate(expression)) {
            FunctionCallExpr call = (FunctionCallExpr) expression;
            if (!bucketByNameOnly && hasSlotWithDescriptor(call)) {
                rebucketByNameOnly();
            }
            if (bucket(call).addIfAbsent(call)) {
                aggregates.add(call);
                return;
            }
        }
        for (Expr child : expression.getChildren()) {
            visit(child);
        }
    }

    private ExprEqualsIndex bucket(FunctionCallExpr call) {
        return buckets.computeIfAbsent(bucketKey(call), k -> new ExprEqualsIndex(indexFrom));
    }

    private void rebucketByNameOnly() {
        bucketByNameOnly = true;
        buckets.clear();
        for (FunctionCallExpr collected : aggregates) {
            bucket(collected).add(collected);
        }
    }

    private static boolean hasSlotWithDescriptor(FunctionCallExpr call) {
        return call.getChildren().stream().anyMatch(child -> child instanceof SlotRef slot && slot.getDesc() != null);
    }

    private String bucketKey(FunctionCallExpr call) {
        String name = call.getFnName().toString();
        if (bucketByNameOnly) {
            return name;
        }
        StringBuilder key = new StringBuilder(name);
        for (Expr child : call.getChildren()) {
            key.append('|');
            if (child.getClass() == SlotRef.class && ((SlotRef) child).getColName() != null) {
                // Folded the way equalsIgnoreCase matches; toLowerCase or toUpperCase alone would split equal names.
                ((SlotRef) child).getColName().codePoints().forEach(
                        c -> key.appendCodePoint(Character.toLowerCase(Character.toUpperCase(c))));
            }
        }
        return key.toString();
    }
}
