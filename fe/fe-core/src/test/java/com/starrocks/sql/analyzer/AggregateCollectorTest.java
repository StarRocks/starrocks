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

import com.starrocks.catalog.AggregateFunction;
import com.starrocks.catalog.FunctionName;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.ScalarFunction;
import com.starrocks.planner.SlotDescriptor;
import com.starrocks.planner.SlotId;
import com.starrocks.sql.ast.FunctionRef;
import com.starrocks.sql.ast.QualifiedName;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.TreeNode;
import com.starrocks.sql.ast.expression.ArithmeticExpr;
import com.starrocks.sql.ast.expression.CastExpr;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprToSql;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.FunctionParams;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.ast.expression.LargeIntLiteral;
import com.starrocks.sql.ast.expression.LargeStringLiteral;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.type.FloatType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.VarcharType;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class AggregateCollectorTest {
    private static final AggregateFunction SUM = AggregateFunction.createBuiltin(FunctionSet.SUM,
            List.of(IntegerType.BIGINT), IntegerType.BIGINT, IntegerType.BIGINT, false, true, false);
    private static final AggregateFunction MAX = AggregateFunction.createBuiltin(FunctionSet.MAX,
            List.of(IntegerType.BIGINT), IntegerType.BIGINT, IntegerType.BIGINT, true, true, false);
    private static final AggregateFunction COUNT = AggregateFunction.createBuiltin(FunctionSet.COUNT,
            List.of(IntegerType.BIGINT), IntegerType.BIGINT, IntegerType.BIGINT, false, true, true);
    // An analyzed call has its function: the collector asks every call it visits whether it is an aggregate.
    private static final ScalarFunction GET_JSON_DOUBLE = new ScalarFunction(new FunctionName("get_json_double"),
            List.of(VarcharType.VARCHAR, VarcharType.VARCHAR), FloatType.DOUBLE, false);

    // equalsIgnoreCase matches dotless i and final sigma unlike toLowerCase, and the Kelvin sign unlike toUpperCase.
    private static final String DOTLESS_I = String.valueOf((char) 0x0131);
    private static final String SMALL_SIGMA = String.valueOf((char) 0x03C3);
    private static final String CAPITAL_SIGMA = String.valueOf((char) 0x03A3);
    private static final String FINAL_SIGMA = String.valueOf((char) 0x03C2);
    private static final String KELVIN_SIGN = String.valueOf((char) 0x212A);
    private static final String[] COLUMN_NAMES = {"a", "A", "b", "B", "i", "I", DOTLESS_I, SMALL_SIGMA, CAPITAL_SIGMA,
            FINAL_SIGMA, "k", "K", KELVIN_SIGN};

    private static final SlotDescriptor SLOT_1_AS_X = new SlotDescriptor(new SlotId(1), "x", IntegerType.BIGINT, true);
    private static final SlotDescriptor SLOT_1_AS_Y = new SlotDescriptor(new SlotId(1), "y", IntegerType.BIGINT, true);
    private static final SlotDescriptor SLOT_2_AS_X = new SlotDescriptor(new SlotId(2), "x", IntegerType.BIGINT, true);

    // A slot whose equality ignores its column name, so its name must not pick the bucket.
    private static final class FieldSlotRef extends SlotRef {
        private final Object field;

        FieldSlotRef(Object field, String name) {
            super(null, name);
            this.field = field;
        }

        @Override
        public boolean equalsWithoutChild(Object other) {
            return other instanceof FieldSlotRef reference && field == reference.field;
        }

        @Override
        public int hashCode() {
            return System.identityHashCode(field);
        }
    }

    @BeforeAll
    public static void beforeClass() throws Exception {
        AnalyzeTestUtil.init();
    }

    private static FunctionCallExpr aggregate(String name, boolean distinct, Expr... args) {
        FunctionCallExpr call = new FunctionCallExpr(name, new FunctionParams(distinct, List.of(args)));
        String baseName = name.substring(name.lastIndexOf('.') + 1);
        call.setFn(switch (baseName) {
            case FunctionSet.SUM -> SUM;
            case FunctionSet.MAX -> MAX;
            case FunctionSet.COUNT -> COUNT;
            default -> throw new IllegalArgumentException(name);
        });
        return call;
    }

    private static FunctionCallExpr sum(Expr arg) {
        return aggregate(FunctionSet.SUM, false, arg);
    }

    private static FunctionCallExpr countStar() {
        FunctionCallExpr call = new FunctionCallExpr(FunctionSet.COUNT, FunctionParams.createStarParam());
        call.setFn(COUNT);
        return call;
    }

    private static SlotRef column(String name) {
        return new SlotRef(null, name);
    }

    private static Expr plusOne(Expr expr) {
        return new ArithmeticExpr(ArithmeticExpr.Operator.ADD, expr, new IntLiteral(1));
    }

    private static List<FunctionCallExpr> assertSameAsTreeNodeCollect(List<Expr> expressions) {
        List<FunctionCallExpr> expected = new ArrayList<>();
        TreeNode.collect(expressions, ExprUtils.isAggregatePredicate(), expected);
        List<FunctionCallExpr> actual = AggregateCollector.collect(expressions);
        assertSameCalls(expected, actual);
        // Index every bucket by hash from its first, second or third call on too, so each case checks that lookup.
        for (int indexFrom = 0; indexFrom <= 2; indexFrom++) {
            assertSameCalls(expected, AggregateCollector.collect(expressions, indexFrom));
        }
        return actual;
    }

    private static void assertSameCalls(List<FunctionCallExpr> expected, List<FunctionCallExpr> actual) {
        assertEquals(expected.size(), actual.size(), () -> "expected " + expected + " but got " + actual);
        for (int i = 0; i < expected.size(); i++) {
            assertSame(expected.get(i), actual.get(i), "aggregate #" + i);
        }
    }

    @Test
    public void testColumnNamesDifferingInCase() {
        List<FunctionCallExpr> collected = assertSameAsTreeNodeCollect(List.of(
                sum(column("A")), sum(column("a")), sum(column(DOTLESS_I)), sum(column("I")), sum(column("i")),
                sum(column(SMALL_SIGMA)), sum(column(FINAL_SIGMA)), sum(column(CAPITAL_SIGMA)), sum(column(KELVIN_SIGN)),
                sum(column("k"))));
        assertEquals(4, collected.size());
    }

    @Test
    public void testAggregateAlsoUsedInsideExpression() {
        List<FunctionCallExpr> collected = assertSameAsTreeNodeCollect(List.of(
                sum(column("a")), plusOne(sum(column("a"))), plusOne(sum(column("b")))));
        assertEquals(2, collected.size());
    }

    @Test
    public void testDuplicateAggregatesNestedInOneExpression() {
        Expr nested = new ArithmeticExpr(ArithmeticExpr.Operator.ADD, sum(column("a")),
                new ArithmeticExpr(ArithmeticExpr.Operator.MULTIPLY, sum(column("A")), new IntLiteral(2)));
        assertEquals(1, assertSameAsTreeNodeCollect(List.of(nested)).size());
    }

    @Test
    public void testDuplicateAggregateIsSearchedForInnerAggregates() {
        FunctionCallExpr inner = aggregate(FunctionSet.COUNT, false, column("b"));
        List<FunctionCallExpr> collected = assertSameAsTreeNodeCollect(List.of(
                sum(aggregate(FunctionSet.COUNT, false, column("b"))), sum(inner)));
        assertEquals(2, collected.size());
        assertSame(inner, collected.get(1));
    }

    @Test
    public void testDistinctAndNonDistinct() {
        List<FunctionCallExpr> collected = assertSameAsTreeNodeCollect(List.of(
                aggregate(FunctionSet.COUNT, false, column("a")), aggregate(FunctionSet.COUNT, true, column("a")),
                aggregate(FunctionSet.COUNT, true, column("A")), aggregate(FunctionSet.COUNT, false, column("A"))));
        assertEquals(2, collected.size());
    }

    @Test
    public void testCountStarAndCountOne() {
        List<FunctionCallExpr> collected = assertSameAsTreeNodeCollect(List.of(
                countStar(), aggregate(FunctionSet.COUNT, false, new IntLiteral(1)), countStar(),
                aggregate(FunctionSet.COUNT, false, new IntLiteral(1))));
        assertEquals(2, collected.size());
    }

    @Test
    public void testSlotsWithDescriptorsEqualBySlotIdWhateverTheirNames() {
        List<FunctionCallExpr> collected = assertSameAsTreeNodeCollect(List.of(
                sum(column("a")), sum(new SlotRef(SLOT_1_AS_X)), sum(new SlotRef(SLOT_1_AS_Y)),
                sum(new SlotRef(SLOT_2_AS_X)), sum(column("X")), sum(column("y")), sum(column("A"))));
        assertEquals(4, collected.size());
    }

    @Test
    public void testSlotWithDescriptorMatchingEarlierSlotByName() {
        List<FunctionCallExpr> collected = assertSameAsTreeNodeCollect(List.of(
                sum(column("X")), sum(column("b")), sum(new SlotRef(SLOT_1_AS_X)), sum(new SlotRef(SLOT_1_AS_Y))));
        assertEquals(3, collected.size());
    }

    @Test
    public void testSlotRefSubclassesEqualByFieldWhateverTheirNames() {
        Object field = new Object();
        Object otherField = new Object();
        List<FunctionCallExpr> collected = assertSameAsTreeNodeCollect(List.of(
                sum(new FieldSlotRef(field, "f")), sum(new FieldSlotRef(field, "g")),
                sum(new FieldSlotRef(otherField, "f")), sum(column("f"))));
        assertEquals(3, collected.size());
    }

    @Test
    public void testDatabaseQualifiedFunctionNames() {
        FunctionCallExpr qualified = aggregate("db1.sum", false, column("a"));
        FunctionCallExpr dottedOnePart = new FunctionCallExpr(
                new FunctionRef(QualifiedName.of("db1.sum"), null, NodePosition.ZERO),
                new FunctionParams(false, List.of(column("A"))));
        dottedOnePart.setFn(SUM);
        List<FunctionCallExpr> collected = assertSameAsTreeNodeCollect(List.of(
                sum(column("a")), qualified, aggregate("db1.sum", false, column("A")), dottedOnePart,
                aggregate("db2.sum", false, column("a"))));
        assertEquals(3, collected.size());
    }

    @Test
    public void testArgumentsThatAreNotSlots() {
        List<FunctionCallExpr> collected = assertSameAsTreeNodeCollect(List.of(
                sum(new IntLiteral(1)), sum(new IntLiteral(2)), sum(new IntLiteral(1)),
                sum(new CastExpr(IntegerType.BIGINT, column("a"))), sum(new CastExpr(IntegerType.BIGINT, column("A"))),
                sum(new CastExpr(IntegerType.BIGINT, column("b")))));
        assertEquals(4, collected.size());
    }

    @Test
    public void testEqualLiteralsOfDifferentClasses() {
        List<FunctionCallExpr> collected = assertSameAsTreeNodeCollect(List.of(
                sum(new IntLiteral(1)), sum(new LargeIntLiteral("1")), sum(new LargeIntLiteral("2")),
                sum(new StringLiteral("x")), sum(new LargeStringLiteral("x", NodePosition.ZERO)),
                aggregate(FunctionSet.COUNT, true, column("a"), new LargeIntLiteral("1")),
                aggregate(FunctionSet.COUNT, true, column("A"), new IntLiteral(1))));
        assertEquals(4, collected.size());
    }

    @Test
    public void testWideCallsOverExpressionsAreCollectedInLinearTime() {
        // The aggregates of a wide INSERT take get_json_double(c.COUNTERS, '$.<key>'), so all the calls of
        // one function share a bucket, and its hash index keeps them from being compared pairwise. 20,000 calls, then
        // each of them again: comparing pairwise within the buckets makes about 130 million equals calls here.
        int count = 20_000;
        String[] functions = {FunctionSet.SUM, FunctionSet.MAX, FunctionSet.COUNT};
        List<Expr> expressions = new ArrayList<>();
        for (int round = 0; round < 2; round++) {
            for (int i = 0; i < count; i++) {
                FunctionCallExpr counter = new FunctionCallExpr("get_json_double",
                        List.of(column("COUNTERS"), new StringLiteral("$.k" + i)));
                counter.setFn(GET_JSON_DOUBLE);
                expressions.add(aggregate(functions[i % functions.length], false, counter));
            }
        }
        long start = System.nanoTime();
        List<FunctionCallExpr> collected = AggregateCollector.collect(expressions);
        long elapsedMs = (System.nanoTime() - start) / 1_000_000;
        assertEquals(count, collected.size());
        for (int i = 0; i < count; i++) {
            assertSame(expressions.get(i), collected.get(i), "aggregate #" + i);
        }
        assertTrue(elapsedMs < 10_000, "collecting took " + elapsedMs + " ms");

        // The same as TreeNode.collect on a size it can still do quickly.
        List<Expr> fewer = new ArrayList<>(expressions.subList(0, 1_000));
        fewer.addAll(expressions.subList(count, count + 1_000));
        assertSameAsTreeNodeCollect(fewer);
    }

    @Test
    public void testRandomExpressionsMatchTreeNodeCollect() {
        Random random = new Random(20261210L);
        for (int round = 0; round < 2000; round++) {
            boolean withDescriptors = round % 2 == 0;
            List<Expr> expressions = new ArrayList<>();
            int count = 1 + random.nextInt(12);
            for (int i = 0; i < count; i++) {
                expressions.add(randomExpression(random, 0, withDescriptors));
            }
            assertSameAsTreeNodeCollect(expressions);
        }
    }

    private static Expr randomExpression(Random random, int depth, boolean withDescriptors) {
        int choice = random.nextInt(depth >= 3 ? 2 : 5);
        return switch (choice) {
            case 0 -> randomArgument(random, withDescriptors);
            case 1, 2 -> randomAggregate(random, depth, withDescriptors);
            case 3 -> new ArithmeticExpr(ArithmeticExpr.Operator.ADD, randomExpression(random, depth + 1, withDescriptors),
                    randomExpression(random, depth + 1, withDescriptors));
            default -> new CastExpr(IntegerType.BIGINT, randomExpression(random, depth + 1, withDescriptors));
        };
    }

    private static FunctionCallExpr randomAggregate(Random random, int depth, boolean withDescriptors) {
        String[] names = {FunctionSet.SUM, FunctionSet.MAX, FunctionSet.COUNT, "db1.sum"};
        String name = names[random.nextInt(names.length)];
        if (name.equals(FunctionSet.COUNT) && random.nextInt(4) == 0) {
            return countStar();
        }
        int argCount = 1 + random.nextInt(2);
        Expr[] args = new Expr[argCount];
        for (int i = 0; i < argCount; i++) {
            args[i] = random.nextInt(5) == 0
                    ? randomExpression(random, depth + 1, withDescriptors)
                    : randomArgument(random, withDescriptors);
        }
        return aggregate(name, random.nextInt(4) == 0, args);
    }

    private static Expr randomArgument(Random random, boolean withDescriptors) {
        int choice = random.nextInt(withDescriptors ? 5 : 4);
        return switch (choice) {
            case 0, 1 -> column(COLUMN_NAMES[random.nextInt(COLUMN_NAMES.length)]);
            case 2 -> random.nextBoolean()
                    ? new IntLiteral(random.nextInt(2))
                    : new LargeIntLiteral(String.valueOf(random.nextInt(2)));
            case 3 -> new CastExpr(IntegerType.BIGINT, column(COLUMN_NAMES[random.nextInt(COLUMN_NAMES.length)]));
            default -> new SlotRef(new SlotDescriptor[] {SLOT_1_AS_X, SLOT_1_AS_Y, SLOT_2_AS_X}[random.nextInt(3)]);
        };
    }

    @Test
    public void testAnalyzedSelectDedupesAggregatesAcrossOutputAndOrderBy() {
        QueryStatement statement = (QueryStatement) AnalyzeTestUtil.analyzeSuccess(
                "select v3, sum(v1), SUM(V1) + 1, sum(V2) * sum(v2), count(*), count(1), count(distinct v1), " +
                        "count(V1) from t0 group by v3 having sum(v1) > 0 order by sum(V2), max(v1), count(*)");
        SelectRelation select = (SelectRelation) statement.getQueryRelation();
        assertEquals(List.of("sum(`test`.`t0`.`v1`)", "sum(`test`.`t0`.`V2`)", "count(*)", "count(1)",
                        "count(DISTINCT `test`.`t0`.`v1`)", "count(`test`.`t0`.`V1`)", "max(`test`.`t0`.`v1`)"),
                select.getAggregate().stream().map(ExprToSql::toSql).toList());

        List<Expr> outputAndOrderBy = new ArrayList<>(select.getOutputExpression());
        outputAndOrderBy.addAll(select.getOrderByExpressions());
        assertSameAsTreeNodeCollect(outputAndOrderBy);
    }

    @Test
    public void testAnalyzedSelectDedupesEqualLiteralsOfDifferentClasses() {
        QueryStatement statement = (QueryStatement) AnalyzeTestUtil.analyzeSuccess(
                "select count(distinct v1, 20200101000000), count(distinct v1, date '2020-01-01') from t0");
        SelectRelation select = (SelectRelation) statement.getQueryRelation();
        assertEquals(1, select.getAggregate().size());
        assertSameAsTreeNodeCollect(select.getOutputExpression());
    }

    @Test
    public void testFunctionNameEqualityMatchesComparingDottedNames() {
        List<String[]> names = List.of(new String[] {"sum"}, new String[] {"SUM"}, new String[] {"db1", "sum"},
                new String[] {"db1.sum"}, new String[] {"db1", "SUM"}, new String[] {"db2", "sum"});
        for (String[] left : names) {
            for (String[] right : names) {
                FunctionCallExpr leftCall = namedSum(left);
                FunctionCallExpr rightCall = namedSum(right);
                boolean sameDottedName = String.join(".", left).equals(String.join(".", right));
                assertEquals(sameDottedName, leftCall.equals(rightCall), String.join(".", left) + " vs " +
                        String.join(".", right));
                if (sameDottedName) {
                    assertEquals(leftCall.hashCode(), rightCall.hashCode());
                }
            }
        }
    }

    private static FunctionCallExpr namedSum(String[] nameParts) {
        FunctionCallExpr call = new FunctionCallExpr(
                new FunctionRef(QualifiedName.of(nameParts), null, NodePosition.ZERO),
                new FunctionParams(false, List.of(column("a"))));
        call.setFn(SUM);
        return call;
    }
}
