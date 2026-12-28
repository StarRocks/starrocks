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

import com.starrocks.catalog.TableName;
import com.starrocks.planner.SlotDescriptor;
import com.starrocks.planner.SlotId;
import com.starrocks.sql.ast.expression.ArithmeticExpr;
import com.starrocks.sql.ast.expression.ArrowExpr;
import com.starrocks.sql.ast.expression.BinaryPredicate;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.ast.expression.CaseExpr;
import com.starrocks.sql.ast.expression.CaseWhenClause;
import com.starrocks.sql.ast.expression.CastExpr;
import com.starrocks.sql.ast.expression.CollectionElementExpr;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.FloatLiteral;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.FunctionParams;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.ast.expression.LargeIntLiteral;
import com.starrocks.sql.ast.expression.NullLiteral;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.ast.expression.SubfieldExpr;
import com.starrocks.sql.ast.expression.TypeDef;
import com.starrocks.type.FloatType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.Type;
import com.starrocks.type.TypeFactory;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;

import static com.starrocks.sql.analyzer.ExprEqualsIndex.NO_HASH;

public class ExprEqualsIndexTest {
    private static SlotRef column(String table, String name) {
        return new SlotRef(table == null ? null : new TableName(null, table), name);
    }

    private static FunctionCallExpr call(String name, Expr... args) {
        return new FunctionCallExpr(name, List.of(args));
    }

    private static FunctionCallExpr distinctCall(String name, Expr... args) {
        return new FunctionCallExpr(name, new FunctionParams(true, List.of(args)));
    }

    // The shape of the aggregates of a wide INSERT: SUM(get_json_double(c.COUNTERS, '$.key')).
    private static FunctionCallExpr jsonAggregate(String function, String counters, String key) {
        return call(function, call("get_json_double", column("c", counters), new StringLiteral("$." + key)));
    }

    private static Expr add(Expr left, Expr right) {
        return new ArithmeticExpr(ArithmeticExpr.Operator.ADD, left, right);
    }

    private static Expr caseWhen(Expr column, long value, Expr then) {
        return new CaseExpr(null, List.of(new CaseWhenClause(
                new BinaryPredicate(BinaryType.EQ, column, new IntLiteral(value)), then)), new NullLiteral());
    }

    private static SlotRef columnWithSlot(int slotId, String name) {
        return new SlotRef(new SlotDescriptor(new SlotId(slotId), name, IntegerType.BIGINT, true));
    }

    // The JSON arrow form of the same aggregate: SUM(CAST(c.COUNTERS -> '$.key' AS DOUBLE)).
    private static FunctionCallExpr arrowAggregate(String key) {
        return call("sum", new CastExpr(new TypeDef(FloatType.DOUBLE),
                new ArrowExpr(column("c", "COUNTERS"), new StringLiteral("$." + key))));
    }

    private static FunctionCallExpr subfieldAggregate(String field) {
        return call("sum", new SubfieldExpr(column(null, "st"), List.of(field)));
    }

    private static Expr element(Expr collection, Expr subscript) {
        return new CollectionElementExpr(collection, subscript, false);
    }

    private static Expr explicitIntCast(Expr expr) {
        return new CastExpr(new TypeDef(IntegerType.INT), expr);
    }

    private static FunctionCallExpr typed(FunctionCallExpr expr, Type type) {
        expr.setType(type);
        return expr;
    }

    // Select items with every kind of duplicate: equal by equals but built apart, equal across literal classes, equal
    // with different types or hashCodes, and nodes this class cannot hash.
    private static List<Expr> selectItems() {
        List<Expr> items = new ArrayList<>();
        items.add(call("sum", column(null, "a")));
        items.add(call("sum", column(null, "A")));                       // = sum(a): column names ignore case
        items.add(call("sum", column(null, "b")));
        items.add(call("max", column(null, "a")));
        items.add(call("count", column(null, "a")));
        items.add(distinctCall("count", column(null, "a")));               // != count(a)
        items.add(distinctCall("count", column(null, "a")));
        items.add(jsonAggregate("sum", "COUNTERS", "k1"));
        items.add(jsonAggregate("sum", "COUNTERS", "k2"));
        items.add(jsonAggregate("max", "COUNTERS", "k1"));
        items.add(jsonAggregate("sum", "COUNTERS", "k1"));
        items.add(jsonAggregate("sum", "counters", "k1"));                 // = sum(... c.COUNTERS ...)
        items.add(call("sum", new StringLiteral("abc")));
        // = sum('abc'): compareLiteral stops at 0x00 when either literal is a CHAR one; a VARCHAR compares every byte
        items.add(call("sum", new StringLiteral("abc\u0000z", TypeFactory.createCharType(5))));
        items.add(call("sum", new StringLiteral("abcz")));
        items.add(call("sum", new LargeIntLiteral("1")));                  // not hashed
        items.add(call("sum", new IntLiteral(1)));                         // = sum(LARGEINT 1)
        items.add(call("sum", new IntLiteral(2)));
        items.add(call("sum", new LargeIntLiteral("2")));                  // = sum(2)
        items.add(call("sum", new FloatLiteral(1.5)));                     // not hashed
        items.add(call("sum", new FloatLiteral(1.5)));
        items.add(call("sum", add(column(null, "a"), new IntLiteral(1))));
        items.add(call("sum", add(column(null, "a"), new IntLiteral(2))));
        items.add(call("sum", add(column(null, "A"), new IntLiteral(1))));
        items.add(call("sum", caseWhen(column(null, "d"), 3600, column(null, "a"))));
        items.add(call("sum", caseWhen(column(null, "d"), 900, column(null, "a"))));
        items.add(call("sum", caseWhen(column(null, "d"), 3600, column(null, "a"))));
        items.add(call("sum", columnWithSlot(7, "a")));                    // = sum(a) by name; not hashed
        items.add(call("sum", columnWithSlot(7, "x")));                    // = the previous one (slot id), != sum(a)
        items.add(call("sum", column(null, "K")));                    // KELVIN SIGN, equalsIgnoreCase("k")
        items.add(call("sum", column(null, "k")));
        items.add(typed(call("min", column(null, "a")), IntegerType.BIGINT));
        items.add(typed(call("min", column(null, "a")), FloatType.DOUBLE)); // equal, but hashCode differs
        items.add(add(call("sum", column(null, "a")), call("max", column(null, "b"))));
        items.add(call("abs", call("sum", column(null, "b"))));
        items.add(column(null, "a"));
        items.add(arrowAggregate("k1"));
        items.add(arrowAggregate("k2"));
        items.add(arrowAggregate("k1"));
        items.add(subfieldAggregate("a"));
        items.add(subfieldAggregate("b"));                                 // != sum(st.a): another field
        items.add(subfieldAggregate("a"));
        items.add(call("sum", column(null, "Σ")));                    // GREEK CAPITAL LETTER SIGMA
        items.add(call("sum", column(null, "σ")));                    // GREEK SMALL LETTER SIGMA, equal ignoring case
        items.add(call("sum", column(null, "ς")));                    // GREEK SMALL LETTER FINAL SIGMA, equal too
        return items;
    }

    // What a bucket did with a plain list: add each node unless the list contains an equal one.
    private static List<Expr> listAdd(List<Expr> nodes) {
        List<Expr> added = new ArrayList<>();
        for (Expr node : nodes) {
            if (!added.contains(node)) {
                added.add(node);
            }
        }
        return added;
    }

    // Indexes the added nodes from the indexFrom-th on, so that small inputs exercise the hash index too.
    private static List<Expr> indexAdd(List<Expr> nodes, int indexFrom) {
        ExprEqualsIndex index = new ExprEqualsIndex(indexFrom);
        List<Expr> added = new ArrayList<>();
        for (Expr node : nodes) {
            if (index.addIfAbsent(node)) {
                added.add(node);
            }
        }
        return added;
    }

    private static void assertSameNodes(List<? extends Expr> expected, List<? extends Expr> actual) {
        Assertions.assertEquals(expected.size(), actual.size());
        for (int i = 0; i < expected.size(); i++) {
            Assertions.assertSame(expected.get(i), actual.get(i), "at " + i);
        }
    }

    @Test
    public void testSameResultAsListContains() {
        List<Expr> items = selectItems();
        // Also every node of every item: column refs, literals and the calls inside other calls.
        List<Expr> allNodes = new ArrayList<>();
        for (Expr item : items) {
            item.collectAll(e -> true, allNodes);
        }
        Random random = new Random(20261210);
        for (List<Expr> nodes : List.of(items, allNodes)) {
            List<List<Expr>> orders = new ArrayList<>();
            orders.add(nodes);
            List<Expr> reversed = new ArrayList<>(nodes);
            Collections.reverse(reversed);
            orders.add(reversed);
            for (int i = 0; i < 20; i++) {
                List<Expr> shuffled = new ArrayList<>(nodes);
                Collections.shuffle(shuffled, random);
                orders.add(shuffled);
            }
            for (List<Expr> order : orders) {
                for (int indexFrom : new int[] {0, 1, 5, ExprEqualsIndex.INDEX_FROM}) {
                    assertSameNodes(listAdd(order), indexAdd(order, indexFrom));
                }
            }
        }
    }

    @Test
    public void testDuplicatesMergeAndDistinctOnesStay() {
        List<Expr> items = selectItems();
        // The first occurrence of each distinct item, in order. sum(x) by slot 7 is not equal to sum(a), and the
        // sum(a) by slot 7 it is equal to was not added.
        List<Expr> expected = List.of(items.get(0), items.get(2), items.get(3), items.get(4), items.get(5),
                items.get(7), items.get(8), items.get(9), items.get(12), items.get(14), items.get(15), items.get(17),
                items.get(19), items.get(21), items.get(22), items.get(24), items.get(25), items.get(28),
                items.get(29), items.get(31), items.get(33), items.get(34), items.get(35), items.get(36),
                items.get(37), items.get(39), items.get(40), items.get(42));
        for (int indexFrom : new int[] {0, ExprEqualsIndex.INDEX_FROM}) {
            assertSameNodes(expected, indexAdd(items, indexFrom));
        }

        // add() takes a node without looking for an equal one, and later lookups find it.
        for (int indexFrom : new int[] {0, 1, ExprEqualsIndex.INDEX_FROM}) {
            ExprEqualsIndex index = new ExprEqualsIndex(indexFrom);
            index.add(items.get(0));
            index.add(items.get(7));
            Assertions.assertFalse(index.addIfAbsent(items.get(1)));
            Assertions.assertFalse(index.addIfAbsent(items.get(11)));
            Assertions.assertTrue(index.addIfAbsent(items.get(2)));
        }
    }

    @Test
    public void testHashIsConsistentWithEquals() {
        List<Expr> nodes = new ArrayList<>();
        for (Expr item : selectItems()) {
            item.collectAll(e -> true, nodes);
        }
        for (Expr x : nodes) {
            for (Expr y : nodes) {
                if (x.equals(y) && ExprEqualsIndex.hash(x) != NO_HASH && ExprEqualsIndex.hash(y) != NO_HASH) {
                    Assertions.assertEquals(ExprEqualsIndex.hash(x), ExprEqualsIndex.hash(y), () -> x + " vs " + y);
                }
            }
        }

        // The shapes of wide aggregate queries get a hash ...
        Assertions.assertNotEquals(NO_HASH, ExprEqualsIndex.hash(jsonAggregate("sum", "COUNTERS", "k1")));
        Assertions.assertNotEquals(ExprEqualsIndex.hash(jsonAggregate("sum", "COUNTERS", "k1")),
                ExprEqualsIndex.hash(jsonAggregate("sum", "COUNTERS", "k2")));
        Assertions.assertNotEquals(ExprEqualsIndex.hash(jsonAggregate("sum", "COUNTERS", "k1")),
                ExprEqualsIndex.hash(jsonAggregate("max", "COUNTERS", "k1")));
        Assertions.assertNotEquals(NO_HASH, ExprEqualsIndex.hash(call("sum", add(column("h", "x"), column("h", "y")))));
        Assertions.assertNotEquals(NO_HASH, ExprEqualsIndex.hash(call("sum", caseWhen(column("c", "d"), 900,
                column("c", "a")))));
        Assertions.assertNotEquals(NO_HASH, ExprEqualsIndex.hash(arrowAggregate("k1")));
        Assertions.assertNotEquals(ExprEqualsIndex.hash(arrowAggregate("k1")),
                ExprEqualsIndex.hash(arrowAggregate("k2")));
        Assertions.assertNotEquals(NO_HASH, ExprEqualsIndex.hash(subfieldAggregate("a")));
        Assertions.assertNotEquals(ExprEqualsIndex.hash(subfieldAggregate("a")),
                ExprEqualsIndex.hash(subfieldAggregate("b")));
        // Column names hash the way equalsIgnoreCase compares them, non-ASCII ones too.
        Assertions.assertEquals(ExprEqualsIndex.hash(column(null, "k")),
                ExprEqualsIndex.hash(column(null, "K")));                               // KELVIN SIGN
        String cjk = "指标";                                                       // two CJK characters
        Assertions.assertNotEquals(NO_HASH, ExprEqualsIndex.hash(jsonAggregate("sum", cjk, "k1")));
        Assertions.assertNotEquals(ExprEqualsIndex.hash(jsonAggregate("sum", cjk, "k1")),
                ExprEqualsIndex.hash(jsonAggregate("sum", cjk, "k2")));
        // ... and the nodes whose equality does not follow from what hash() looks at do not.
        Assertions.assertEquals(NO_HASH, ExprEqualsIndex.hash(new LargeIntLiteral("1")));
        Assertions.assertEquals(NO_HASH, ExprEqualsIndex.hash(new FloatLiteral(1.5)));
        Assertions.assertEquals(NO_HASH, ExprEqualsIndex.hash(columnWithSlot(1, "a")));
        Assertions.assertEquals(NO_HASH, ExprEqualsIndex.hash(call("sum", new FloatLiteral(1.5))));
    }

    @Test
    public void testComparesInTheOrderOfListContains() {
        // CastExpr.equalsWithoutChild throws when an explicit CAST is compared with an implicit one. List.contains never
        // compares the third SUM below with the second: it meets the first, which is equal by column name, before. The
        // first gets no hash (its ref has a slot descriptor), so comparing within the hash bucket first would reach the
        // second.
        List<Expr> nodes = new ArrayList<>();
        for (int i = 0; i < ExprEqualsIndex.INDEX_FROM; i++) {
            nodes.add(call("sum", column(null, "c" + i)));
        }
        nodes.add(call("sum", element(columnWithSlot(7, "k"), explicitIntCast(column(null, "s")))));
        nodes.add(call("sum", element(column(null, "k"), new CastExpr(IntegerType.INT, column(null, "s")))));
        nodes.add(call("sum", element(column(null, "k"), explicitIntCast(column(null, "s")))));
        List<Expr> expected = listAdd(nodes);
        Assertions.assertEquals(ExprEqualsIndex.INDEX_FROM + 2, expected.size());
        for (int indexFrom : new int[] {0, 1, ExprEqualsIndex.INDEX_FROM}) {
            assertSameNodes(expected, indexAdd(nodes, indexFrom));
        }
    }

    @Test
    public void testManyNodesAreAddedInLinearTime() {
        // 20,000 calls of one bucket, then each of them again: a plain list makes about 400 million equals calls here.
        int count = 20_000;
        List<Expr> nodes = new ArrayList<>();
        for (int round = 0; round < 2; round++) {
            for (int i = 0; i < count; i++) {
                nodes.add(jsonAggregate("sum", "COUNTERS", "k" + i));
            }
        }
        long start = System.nanoTime();
        List<Expr> added = indexAdd(nodes, ExprEqualsIndex.INDEX_FROM);
        long elapsedMs = (System.nanoTime() - start) / 1_000_000;
        assertSameNodes(nodes.subList(0, count), added);
        Assertions.assertTrue(elapsedMs < 10_000, "adding took " + elapsedMs + " ms");

        // Same result as a plain list on a size it can still do quickly.
        List<Expr> fewer = new ArrayList<>(nodes.subList(0, 1_000));
        fewer.addAll(nodes.subList(count, count + 1_000));
        assertSameNodes(listAdd(fewer), indexAdd(fewer, ExprEqualsIndex.INDEX_FROM));
    }
}
