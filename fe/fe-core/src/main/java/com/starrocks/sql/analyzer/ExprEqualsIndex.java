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

import com.starrocks.sql.ast.expression.ArithmeticExpr;
import com.starrocks.sql.ast.expression.ArrowExpr;
import com.starrocks.sql.ast.expression.BinaryPredicate;
import com.starrocks.sql.ast.expression.CaseExpr;
import com.starrocks.sql.ast.expression.CastExpr;
import com.starrocks.sql.ast.expression.CollectionElementExpr;
import com.starrocks.sql.ast.expression.CompoundPredicate;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.InPredicate;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.ast.expression.IsNullPredicate;
import com.starrocks.sql.ast.expression.LikePredicate;
import com.starrocks.sql.ast.expression.NullLiteral;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.ast.expression.SubfieldExpr;
import com.starrocks.sql.ast.expression.TimestampArithmeticExpr;
import com.starrocks.type.Type;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * The calls of one {@link AggregateCollector} bucket: expressions, none equal to one added before it, in the order
 * they were added. {@link #addIfAbsent} looks for an equal one the way List.contains does: it calls
 * {@code node.equals(added)} in the order they were added and stops at the first equal one.
 *
 * <p>Calls whose arguments are expressions rather than plain columns share a bucket: all of
 * SUM(get_json_double(c.COUNTERS, '$.k1')) ... SUM(get_json_double(c.COUNTERS, '$.k6000')) do, and List.contains
 * compares N of them N * N / 2 times, 18 million equals calls for these 6,000. So once a bucket holds
 * {@link #INDEX_FROM} nodes, a node is compared only with the added nodes that have the same {@link #hash}, plus the
 * ones it cannot hash, still in the order they were added. These are some of the comparisons List.contains makes, in
 * its order, and they stop at the same node, so an equals that throws for some pair (CastExpr does for an explicit
 * and an implicit cast) cannot fail a query here that List.contains analyzes. Below that it is List.contains, so a
 * bucket of a few calls pays nothing.
 */
final class ExprEqualsIndex {
    // The hash of an expression that hash() does not know how to hash. A real hash that happens to take this value
    // only makes that expression compare with every added node, which gives the same result.
    static final long NO_HASH = Long.MIN_VALUE;

    // Until a bucket holds this many nodes, it is scanned as with List.contains: a bucket of a few calls runs the old
    // code, and the scans of a larger one add at most INDEX_FROM^2 / 2 equals calls.
    static final int INDEX_FROM = 32;

    // Classes whose equals is "same class, equal own fields (from equalsWithoutChild), equal children (from
    // Expr.equals)": the class and the children's hashes are a hash consistent with it.
    private static final Set<Class<? extends Expr>> HASHED_BY_CLASS_AND_CHILDREN = Set.of(
            ArithmeticExpr.class, ArrowExpr.class, BinaryPredicate.class, CaseExpr.class, CastExpr.class,
            CollectionElementExpr.class, CompoundPredicate.class, InPredicate.class, IsNullPredicate.class,
            LikePredicate.class, TimestampArithmeticExpr.class);

    // An added node and its position in nodes.
    private record Added(int position, Expr node) {
    }

    private final List<Expr> nodes = new ArrayList<>();
    private final int indexFrom;
    // null until nodes holds indexFrom nodes; each list is in the order the nodes were added
    private Map<Long, List<Added>> hashed;
    private List<Added> unhashed;

    // indexFrom: how many nodes are added before they are indexed by hash; tests use small values.
    ExprEqualsIndex(int indexFrom) {
        this.indexFrom = indexFrom;
        indexIfLarge();
    }

    /**
     * Adds node unless a node equal to it was added before, as {@code if (!nodes.contains(node)) nodes.add(node)}
     * does, and returns whether it was added.
     */
    boolean addIfAbsent(Expr node) {
        if (hashed == null) {
            if (nodes.contains(node)) {
                return false;
            }
            add(node);
            return true;
        }
        long hash = hash(node);
        if (hash == NO_HASH ? nodes.contains(node) : containsEqual(hashed.get(hash), node)) {
            return false;
        }
        put(new Added(nodes.size(), node), hash);
        nodes.add(node);
        return true;
    }

    // Adds node without looking for an equal one.
    void add(Expr node) {
        if (hashed != null) {
            put(new Added(nodes.size(), node), hash(node));
        }
        nodes.add(node);
        indexIfLarge();
    }

    private void indexIfLarge() {
        if (hashed == null && nodes.size() >= indexFrom) {
            hashed = new HashMap<>();
            unhashed = new ArrayList<>();
            for (int i = 0; i < nodes.size(); i++) {
                put(new Added(i, nodes.get(i)), hash(nodes.get(i)));
            }
        }
    }

    private void put(Added added, long hash) {
        if (hash == NO_HASH) {
            unhashed.add(added);
        } else {
            hashed.computeIfAbsent(hash, h -> new ArrayList<>(1)).add(added);
        }
    }

    // Calls node.equals(added), the direction nodes.contains(node) calls it in, on the nodes of sameHash and of
    // unhashed merged by position.
    private boolean containsEqual(List<Added> sameHash, Expr node) {
        int i = 0;
        int j = 0;
        int sameHashSize = sameHash == null ? 0 : sameHash.size();
        while (i < sameHashSize || j < unhashed.size()) {
            Added next;
            if (j == unhashed.size()
                    || (i < sameHashSize && sameHash.get(i).position() < unhashed.get(j).position())) {
                next = sameHash.get(i++);
            } else {
                next = unhashed.get(j++);
            }
            if (node.equals(next.node())) {
                return true;
            }
        }
        return false;
    }

    /**
     * A hash consistent with {@link Expr#equals}: two expressions that are equal get the same hash, unless one of them
     * gets {@link #NO_HASH}. Expr.hashCode is not: it includes the type, which equals does not compare, and
     * SlotRef.hashCode uses the slot id or the label while equals compares the column name. Only the classes whose
     * equals this method follows get a hash; an expression with any other class in its tree gets NO_HASH.
     */
    static long hash(Expr expr) {
        long hash = ownHash(expr);
        if (hash == NO_HASH) {
            return NO_HASH;
        }
        for (Expr child : expr.getChildren()) {
            long childHash = child == null ? NO_HASH : hash(child);
            if (childHash == NO_HASH) {
                return NO_HASH;
            }
            hash = hash * 31 + childHash;
        }
        return hash;
    }

    // The hash of what the class's equalsWithoutChild compares, or NO_HASH.
    private static long ownHash(Expr expr) {
        Class<? extends Expr> cls = expr.getClass();
        if (cls == FunctionCallExpr.class) {
            FunctionCallExpr call = (FunctionCallExpr) expr;
            if (call.getFnRef() == null || call.getFnName() == null || call.getParams() == null) {
                return NO_HASH;
            }
            // equalsWithoutChild finds two names equal only if their dot-joined strings are, and compares isDistinct.
            return classHash(cls) + call.getFnName().toString().hashCode() * 2L + (call.isDistinct() ? 1 : 0);
        }
        if (cls == SlotRef.class) {
            SlotRef slot = (SlotRef) expr;
            // Two refs that have slot descriptors are equal by slot id, whatever their names; other refs by name.
            if (slot.getDesc() != null) {
                return NO_HASH;
            }
            String column = slot.getColumnName();
            return column == null ? classHash(cls) : classHash(cls) + ignoreCaseHash(column);
        }
        if (cls == StringLiteral.class) {
            // LiteralExpr.equalsWithoutChild only lets a string-typed literal be equal to another string-typed one.
            String value = ((StringLiteral) expr).getValue();
            if (!isStringType(expr.getType()) || value == null) {
                return NO_HASH;
            }
            return classHash(cls) + utf8HashBeforeNul(value);
        }
        if (cls == IntLiteral.class) {
            // IntLiteral.compareLiteral compares with a StringLiteral by its text, so keep string-typed ones out; any
            // other IntLiteral can only be equal to a hashed literal that is an IntLiteral of the same value.
            if (expr.getType() == null || isStringType(expr.getType())) {
                return NO_HASH;
            }
            return classHash(cls) + Long.hashCode(((IntLiteral) expr).getValue());
        }
        if (cls == NullLiteral.class) {
            // A NullLiteral is equal only to a NullLiteral.
            return classHash(cls);
        }
        if (cls == SubfieldExpr.class) {
            // equalsWithoutChild compares the field names and copyFlag; aggregates over the fields of one struct differ
            // only there.
            SubfieldExpr subfield = (SubfieldExpr) expr;
            return classHash(cls) + Objects.hashCode(subfield.getFieldNames()) * 2L + (subfield.isCopyFlag() ? 1 : 0);
        }
        if (HASHED_BY_CLASS_AND_CHILDREN.contains(cls)) {
            return classHash(cls);
        }
        return NO_HASH;
    }

    private static long classHash(Class<?> cls) {
        return cls.getName().hashCode() * 0x9E3779B97F4A7C15L;
    }

    private static boolean isStringType(Type type) {
        return type != null && type.isStringType();
    }

    // SlotRef compares column names with String.equalsIgnoreCase. Two names it finds equal have the same length, and at
    // each position either two surrogates, which it compares as code points (no case mapping links a supplementary code
    // point to a BMP one), or two chars c with the same toLowerCase(toUpperCase(c)), the test it applies to a char (the
    // Kelvin sign and 'k' both give 'k'). So that value per char, and one constant for every surrogate, hash equal names
    // alike.
    private static long ignoreCaseHash(String name) {
        long hash = 1;
        for (int i = 0; i < name.length(); i++) {
            char c = name.charAt(i);
            hash = hash * 31 + (Character.isSurrogate(c) ? Character.MIN_SURROGATE
                    : Character.toLowerCase(Character.toUpperCase(c)));
        }
        return hash;
    }

    // StringLiteral.compareLiteral compares the UTF-8 bytes (where an unpaired surrogate becomes '?'), and when either
    // literal is a CHAR one also finds two strings equal when the longer one has a 0x00 byte right where the shorter
    // one ends. Equal strings then have the same bytes before their first 0x00 byte, so only those are hashed.
    private static long utf8HashBeforeNul(String value) {
        long hash = 1;
        for (byte b : value.getBytes(StandardCharsets.UTF_8)) {
            if (b == 0) {
                break;
            }
            hash = hash * 31 + b;
        }
        return hash;
    }
}
