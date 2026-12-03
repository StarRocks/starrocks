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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.common.Config;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.operator.Projection;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.CaseWhenOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
<<<<<<< HEAD
=======
import com.starrocks.sql.optimizer.operator.scalar.LikePredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.MatchExprOperator;
>>>>>>> 44021e58cc3... [Enhancement][RB-1653] Prune underscore LIKE prefixes through consolidation (#69814)
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rule.tree.exprreuse.ScalarOperatorsReuse;
import com.starrocks.type.BooleanType;
import com.starrocks.type.FloatType;
import com.starrocks.type.IntegerType;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

public class ScalarOperatorsReuseTest {
    private static final Logger LOG = LogManager.getLogger(ScalarOperatorsReuseTest.class);

    private ColumnRefFactory columnRefFactory;

    @BeforeEach
    public void init() {
        columnRefFactory = new ColumnRefFactory();
    }

    @Test
    public void testTwoAdd() {
        ColumnRefOperator column1 = columnRefFactory.create("t1", IntegerType.INT, true);

        CallOperator add1 = new CallOperator("add", IntegerType.INT,
                Lists.newArrayList(column1, ConstantOperator.createInt(2)));

        CallOperator add2 = new CallOperator("add", IntegerType.INT,
                Lists.newArrayList(add1, ConstantOperator.createInt(3)));

        List<ScalarOperator> oldOperators = Lists.newArrayList(add1, add2);

        List<ScalarOperator> newOperators = ScalarOperatorsReuse.rewriteOperators(oldOperators, columnRefFactory);

        add2.setChild(0, columnRefFactory.getColumnRef(2));
        List<ScalarOperator> exceptResult = Lists.newArrayList(
                columnRefFactory.getColumnRef(2),
                add2);

        assertEquals(exceptResult, newOperators);
    }

    @Test
<<<<<<< HEAD
=======
    public void testReusedLikeProjectionKeepsMutableChildren() {
        ColumnRefOperator input = columnRefFactory.create("s", StringType.STRING, true);
        CallOperator lower = new CallOperator("lower", StringType.STRING, List.of(input));
        LikePredicateOperator like = new LikePredicateOperator(LikePredicateOperator.LikeType.LIKE,
                lower, ConstantOperator.createVarchar("abc_%"));
        ColumnRefOperator lowered = columnRefFactory.create("lowered", StringType.STRING, true);
        ColumnRefOperator matches = columnRefFactory.create("matches", BooleanType.BOOLEAN, true);
        Projection result = ScalarOperatorsReuse.rewriteProjectionOrLambdaExpr(
                new Projection(Map.of(lowered, lower, matches, like)), columnRefFactory, false);
        assertFalse(result.getCommonSubOperatorMap().isEmpty());
        LikePredicateOperator rewritten = (LikePredicateOperator) result.getColumnRefMap().get(matches);
        rewritten.setChild(0, rewritten.getChild(0).clone());
        assertTrue(rewritten.getChild(0).isColumnRef());
    }

    @Test
    public void testMatchOperatorsReuseOnlyIdenticalOperatorKinds() {
        ColumnRefOperator column = columnRefFactory.create("content", StringType.STRING, true);
        ConstantOperator query = ConstantOperator.createVarchar("foo bar");
        MatchExprOperator match1 = new MatchExprOperator(MatchExpr.MatchOperator.MATCH, column, query);
        MatchExprOperator match2 = new MatchExprOperator(MatchExpr.MatchOperator.MATCH, column, query);
        MatchExprOperator any1 = new MatchExprOperator(MatchExpr.MatchOperator.MATCH_ANY, column, query);
        MatchExprOperator any2 = new MatchExprOperator(MatchExpr.MatchOperator.MATCH_ANY, column, query);
        MatchExprOperator all1 = new MatchExprOperator(MatchExpr.MatchOperator.MATCH_ALL, column, query);
        MatchExprOperator all2 = new MatchExprOperator(MatchExpr.MatchOperator.MATCH_ALL, column, query);

        Map<Integer, Map<ScalarOperator, ColumnRefOperator>> common =
                ScalarOperatorsReuse.collectCommonSubScalarOperators(
                        null, ImmutableList.of(match1, match2, any1, any2, all1, all2), columnRefFactory);
        Set<MatchExpr.MatchOperator> commonOperators = common.values().stream()
                .flatMap(level -> level.keySet().stream())
                .filter(MatchExprOperator.class::isInstance)
                .map(operator -> ((MatchExprOperator) operator).getMatchOperator())
                .collect(Collectors.toSet());

        assertEquals(Set.of(MatchExpr.MatchOperator.values()), commonOperators);
    }

    @Test
>>>>>>> 44021e58cc3... [Enhancement][RB-1653] Prune underscore LIKE prefixes through consolidation (#69814)
    public void testThreeAdd() {
        ColumnRefOperator column1 = columnRefFactory.create("t1", IntegerType.INT, true);
        ColumnRefOperator column2 = columnRefFactory.create("t2", IntegerType.INT, true);

        CallOperator add1 = new CallOperator("add", IntegerType.INT,
                Lists.newArrayList(column1, column2));

        CallOperator add2 = new CallOperator("add", IntegerType.INT,
                Lists.newArrayList(add1, ConstantOperator.createInt(3)));

        CallOperator add3 = new CallOperator("add", IntegerType.INT,
                Lists.newArrayList(add2, ConstantOperator.createInt(1)));

        List<ScalarOperator> oldOperators = Lists.newArrayList(add1, add2, add3);

        List<ScalarOperator> newOperators = ScalarOperatorsReuse.rewriteOperators(oldOperators, columnRefFactory);

        add3.setChild(0, columnRefFactory.getColumnRef(4));
        List<ScalarOperator> exceptResult = Lists.newArrayList(
                columnRefFactory.getColumnRef(3),
                columnRefFactory.getColumnRef(4),
                add3);

        assertEquals(exceptResult, newOperators);
    }

    @Test
    public void testNoRedundantCommonScalarOperators() {
        ColumnRefOperator column1 = columnRefFactory.create("t1", IntegerType.INT, true);
        ColumnRefOperator column2 = columnRefFactory.create("t2", IntegerType.INT, true);
        ColumnRefOperator column3 = columnRefFactory.create("t3", IntegerType.INT, true);

        CallOperator add1 = new CallOperator("add", IntegerType.INT,
                Lists.newArrayList(column1, ConstantOperator.createInt(1)));

        CallOperator add2 = new CallOperator("add", IntegerType.INT,
                Lists.newArrayList(add1, column2));

        CallOperator add3 = new CallOperator("add", IntegerType.INT,
                Lists.newArrayList(add2, column3));

        CallOperator multi = new CallOperator("multi", IntegerType.INT,
                Lists.newArrayList(add3, ConstantOperator.createInt(2)));

        List<ScalarOperator> oldOperators = Lists.newArrayList(add1, add3, multi);

        Map<Integer, Map<ScalarOperator, ColumnRefOperator>> commonSubScalarOperators =
                ScalarOperatorsReuse.collectCommonSubScalarOperators(null, oldOperators, columnRefFactory);

        // FixMe(kks): This case could improve
        assertEquals(commonSubScalarOperators.size(), 3);
    }

    @Test
    public void testCollectCommonScalarOperators() {
        ColumnRefOperator column1 = columnRefFactory.create("a", IntegerType.INT, true);
        ColumnRefOperator column2 = columnRefFactory.create("b", IntegerType.INT, true);
        ColumnRefOperator column3 = columnRefFactory.create("c", IntegerType.INT, true);
        ColumnRefOperator column4 = columnRefFactory.create("d", IntegerType.INT, true);

        CallOperator addAB = new CallOperator("add", IntegerType.INT,
                Lists.newArrayList(column1, column2));

        CallOperator addABC = new CallOperator("add", IntegerType.INT,
                Lists.newArrayList(addAB, column3));

        CallOperator addBC = new CallOperator("add", IntegerType.INT,
                Lists.newArrayList(column2, column3));

        CallOperator addBCD = new CallOperator("add", IntegerType.INT,
                Lists.newArrayList(addBC, column4));

        List<ScalarOperator> oldOperators = Lists.newArrayList(addABC, addBCD);

        Map<Integer, Map<ScalarOperator, ColumnRefOperator>> commonSubScalarOperators =
                ScalarOperatorsReuse.collectCommonSubScalarOperators(null, oldOperators, columnRefFactory);

        // FixMe(kks): could we improve this case?
        assertTrue(commonSubScalarOperators.isEmpty());
    }

    @Test
    public void testNonDeterministicFuncCommonUsed() {
        ColumnRefOperator column1 = columnRefFactory.create("t1", IntegerType.INT, true);
        ColumnRefOperator column2 = columnRefFactory.create("t2", IntegerType.INT, true);
        ColumnRefOperator column3 = columnRefFactory.create("t3", IntegerType.INT, true);

        CallOperator add1 = new CallOperator("add", IntegerType.INT,
                Lists.newArrayList(column1, new CallOperator(FunctionSet.RANDOM, FloatType.DOUBLE, Lists.newArrayList())));

        CallOperator add2 = new CallOperator("add", IntegerType.INT,
                Lists.newArrayList(add1, column2));

        CallOperator add3 = new CallOperator("add", IntegerType.INT,
                Lists.newArrayList(add2, column3));

        CallOperator add4 = new CallOperator("add", IntegerType.INT,
                Lists.newArrayList(add3, ConstantOperator.createInt(1)));

        Map<Integer, Map<ScalarOperator, ColumnRefOperator>> commonSubScalarOperators =
                ScalarOperatorsReuse.collectCommonSubScalarOperators(null, ImmutableList.of(add1, add2, add3, add4),
                        columnRefFactory);
        assertFalse(commonSubScalarOperators.isEmpty());
    }

    @Test
    public void testNonDeterministicFuncNotCommonUsed() {
        ColumnRefOperator column1 = columnRefFactory.create("t1", IntegerType.INT, true);
        ColumnRefOperator column2 = columnRefFactory.create("t2", IntegerType.INT, true);
        ColumnRefOperator column3 = columnRefFactory.create("t3", IntegerType.INT, true);

        CallOperator add1 = new CallOperator("add", IntegerType.INT,
                Lists.newArrayList(column1, ConstantOperator.createInt(1)));

        CallOperator add2 = new CallOperator("add", IntegerType.INT,
                Lists.newArrayList(add1, column2));

        CallOperator add3 = new CallOperator("add", IntegerType.INT,
                Lists.newArrayList(add2, new CallOperator(FunctionSet.RANDOM, FloatType.DOUBLE, Lists.newArrayList())));

        CallOperator add4 = new CallOperator("add", IntegerType.INT,
                Lists.newArrayList(add3, column3));

        Map<Integer, Map<ScalarOperator, ColumnRefOperator>> commonSubScalarOperators =
                ScalarOperatorsReuse.collectCommonSubScalarOperators(null, ImmutableList.of(add1, add2, add3, add4),
                        columnRefFactory);
        assertEquals(3, commonSubScalarOperators.size());
    }

    @Test
    public void testLambdaFunctionWithoutLambdaArguments() {
        ColumnRefOperator column1 = columnRefFactory.create("t1", IntegerType.INT, true);
        ColumnRefOperator arg = columnRefFactory.create("x", IntegerType.INT, true, true);


        CallOperator multi = new CallOperator("multi", IntegerType.INT,
                Lists.newArrayList(column1, ConstantOperator.createInt(2)));

        CallOperator multi1 = new CallOperator("multi", IntegerType.INT,
                Lists.newArrayList(column1, ConstantOperator.createInt(2)));

        CallOperator add1 = new CallOperator("add", IntegerType.INT,
                Lists.newArrayList(multi, multi1));

        CallOperator add2 = new CallOperator("add", IntegerType.INT,
                Lists.newArrayList(add1, arg));
        // x-> t1 * 2 + t1 *2 + x
        List<ScalarOperator> oldOperators = Lists.newArrayList(add2);

        // reuse lambda argument non-related sub expressions : t1*2
        Map<Integer, Map<ScalarOperator, ColumnRefOperator>> commonSubScalarOperators =
                ScalarOperatorsReuse.collectCommonSubScalarOperators(null, oldOperators, columnRefFactory);
        assertEquals(commonSubScalarOperators.size(), 1);
    }

    @Test
    public void testLambdaFunctionScalarOperatorsWithLambdaArguments() {
        ColumnRefOperator column1 = columnRefFactory.create("t1", IntegerType.INT, true);
        ColumnRefOperator arg = columnRefFactory.create("x", IntegerType.INT, true, true);


        CallOperator multi = new CallOperator("multi", IntegerType.INT,
                Lists.newArrayList(arg, ConstantOperator.createInt(2)));

        CallOperator multi1 = new CallOperator("multi", IntegerType.INT,
                Lists.newArrayList(arg, ConstantOperator.createInt(2)));

        CallOperator add1 = new CallOperator("add", IntegerType.INT,
                Lists.newArrayList(multi, multi1));

        CallOperator add2 = new CallOperator("add", IntegerType.INT,
                Lists.newArrayList(add1, column1));
        // x-> x * 2 + x *2 + t1
        List<ScalarOperator> oldOperators = Lists.newArrayList(add2);

        // reuse lambda argument related sub expressions : x*2
        Map<Integer, Map<ScalarOperator, ColumnRefOperator>> commonSubScalarOperators =
                ScalarOperatorsReuse.collectCommonSubScalarOperators(null, oldOperators, columnRefFactory);
        assertEquals(commonSubScalarOperators.size(), 1);

    }

    private ScalarOperator generateCompoundPredicateOperator(ColumnRefOperator columnRefOperator,
                                                             int orNum) {
        ScalarOperator result = columnRefOperator;
        for (int i = 0; i < orNum; i++) {
            result = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR,
                    result, ConstantOperator.createInt(i));
        }
        return result;
    }

    @Test
    public void testScalarOperatorDepth() {
        ColumnRefOperator column1 = columnRefFactory.create("t1", IntegerType.INT, true);
        ColumnRefOperator column2 = columnRefFactory.create("t2", IntegerType.INT, true);
        ScalarOperator or1 = generateCompoundPredicateOperator(column1, Config.max_scalar_operator_optimize_depth - 1);
        ScalarOperator or2 = generateCompoundPredicateOperator(column2, Config.max_scalar_operator_optimize_depth - 1);
        assertEquals(0, column1.getDepth());
        assertEquals(0, column2.getDepth());
        assertEquals(Config.max_scalar_operator_optimize_depth - 1, or1.getDepth());
        assertEquals(Config.max_scalar_operator_optimize_depth - 1, or2.getDepth());

        ColumnRefOperator arg = columnRefFactory.create("x", IntegerType.INT, true, true);
        assertEquals(0, arg.getDepth());
        CallOperator multi = new CallOperator("multi", IntegerType.INT,
                Lists.newArrayList(arg, ConstantOperator.createInt(2)));
        assertEquals(1, multi.getDepth());

        CallOperator multi1 = new CallOperator("multi", IntegerType.INT,
                Lists.newArrayList(arg, ConstantOperator.createInt(2)));
        assertEquals(1, multi1.getDepth());
        CallOperator add1 = new CallOperator("add", IntegerType.INT,
                Lists.newArrayList(multi, multi1));
        assertEquals(2, add1.getDepth());

        CallOperator add3 = new CallOperator("add", IntegerType.INT,
                Lists.newArrayList(multi, or1));
        assertEquals(Config.max_scalar_operator_optimize_depth, add3.getDepth());
    }

    @Test
    public void testScalarOperatorIncrDepth() {
        ColumnRefOperator column1 = columnRefFactory.create("t1", IntegerType.INT, true);
        assertEquals(0, column1.getDepth());

        ColumnRefOperator column2 = columnRefFactory.create("t2", IntegerType.INT, true);
        assertEquals(0, column1.getDepth());

        // mock construct
        column1.incrDepth(column2);
        assertEquals(1, column1.getDepth());

        column1.incrDepth(column2, column2);
        assertEquals(2, column1.getDepth());

        column1.incrDepth(ImmutableList.of(column2, column2));
        assertEquals(3, column1.getDepth());
    }

    @Test
    public void testCaseWhenWithTooManyChildren1() {
        final int prev = Config.max_scalar_operator_flat_children;
        Config.max_scalar_operator_flat_children = 0;
        ColumnRefOperator column1 = columnRefFactory.create("t1", IntegerType.INT, true);
        ColumnRefOperator column2 = columnRefFactory.create("t2", IntegerType.INT, true);
        ScalarOperator or1 = generateCompoundPredicateOperator(column1, Config.max_scalar_operator_optimize_depth - 1);
        ScalarOperator or2 = generateCompoundPredicateOperator(column2, Config.max_scalar_operator_optimize_depth - 1);

        CaseWhenOperator cwo1 = new CaseWhenOperator(IntegerType.INT, or1, ConstantOperator.createInt(0),
                Lists.newArrayList(or1, ConstantOperator.createInt(0), or2, ConstantOperator.createInt(1)));
        CaseWhenOperator cwo2 = new CaseWhenOperator(IntegerType.INT, or1, ConstantOperator.createInt(0),
                Lists.newArrayList(or1, ConstantOperator.createInt(2), or2, ConstantOperator.createInt(3)));

        List<ScalarOperator> oldOperators = Lists.newArrayList(cwo1, cwo2);
        List<ScalarOperator> newOperators = ScalarOperatorsReuse.rewriteOperators(oldOperators, columnRefFactory);
        assertEquals(newOperators.size(), 2);

        Map<Integer, Map<ScalarOperator, ColumnRefOperator>> commonSubScalarOperators =
                ScalarOperatorsReuse.collectCommonSubScalarOperators(null, oldOperators, columnRefFactory);
        assertEquals(0, commonSubScalarOperators.size());
        Config.max_scalar_operator_flat_children = prev;
    }

    @Test
    public void testReuseCommutativeCompoundPredicates() {
        // Regression test: when two distinct OperatorIds (different child group order, e.g.
        // `a AND b` vs `b AND a`) both qualify as common subexpressions, their rewritten
        // ScalarOperators are considered equal by CompoundPredicateOperator#equals (which
        // normalizes child order). The previous ImmutableMap.Builder put failed with
        // "Multiple entries with same key".
        ColumnRefOperator c1 = columnRefFactory.create("c1", IntegerType.INT, true);
        ColumnRefOperator c2 = columnRefFactory.create("c2", IntegerType.INT, true);

        BinaryPredicateOperator a = new BinaryPredicateOperator(BinaryType.GT, c1, ConstantOperator.createInt(1));
        BinaryPredicateOperator b = new BinaryPredicateOperator(BinaryType.GT, c2, ConstantOperator.createInt(2));

        // Two copies of `a AND b` and two copies of `b AND a` — each pair makes its own OperatorId
        // qualify as duplicated/common at the same depth.
        CompoundPredicateOperator andAB1 =
                new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.AND, a, b);
        CompoundPredicateOperator andAB2 =
                new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.AND, a, b);
        CompoundPredicateOperator andBA1 =
                new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.AND, b, a);
        CompoundPredicateOperator andBA2 =
                new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.AND, b, a);

        List<ScalarOperator> oldOperators = Lists.newArrayList(andAB1, andAB2, andBA1, andBA2);
        // Should not throw IllegalArgumentException("Multiple entries with same key").
        List<ScalarOperator> newOperators = ScalarOperatorsReuse.rewriteOperators(oldOperators, columnRefFactory);
        assertEquals(4, newOperators.size());
    }

    @Test
    public void testCaseWhenWithTooManyChildren2() {
        final int prev = Config.max_scalar_operator_flat_children;
        Config.max_scalar_operator_flat_children = 0;
        ColumnRefOperator column1 = columnRefFactory.create("t1", IntegerType.INT, true);
        ColumnRefOperator column2 = columnRefFactory.create("t2", IntegerType.INT, true);
        ScalarOperator or1 = generateCompoundPredicateOperator(column1, 2000);
        ScalarOperator or2 = generateCompoundPredicateOperator(column2, 2000);

        CaseWhenOperator cwo1 = new CaseWhenOperator(IntegerType.INT, or1, ConstantOperator.createInt(0),
                Lists.newArrayList(or1, ConstantOperator.createInt(0), or2, ConstantOperator.createInt(1)));
        CaseWhenOperator cwo2 = new CaseWhenOperator(IntegerType.INT, or1, ConstantOperator.createInt(0),
                Lists.newArrayList(or1, ConstantOperator.createInt(2), or2, ConstantOperator.createInt(3)));

        List<ScalarOperator> oldOperators = Lists.newArrayList(cwo1, cwo2);
        try {
            List<ScalarOperator> newOperators = ScalarOperatorsReuse.rewriteOperators(oldOperators, columnRefFactory);
            assertEquals(newOperators.size(), 2);
            for (int i = 0; i < newOperators.size(); i++) {
                assertTrue(newOperators.get(i).equals(oldOperators.get(i)));
            }
        } catch (Exception e) {
            fail();
        }
        Config.max_scalar_operator_flat_children = prev;
    }
}
