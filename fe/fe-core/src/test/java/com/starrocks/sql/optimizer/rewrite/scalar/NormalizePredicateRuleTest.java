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

package com.starrocks.sql.optimizer.rewrite.scalar;

import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.operator.OperatorType;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.ScalarOperatorRewriteContext;
import com.starrocks.sql.optimizer.rewrite.ScalarOperatorRewriter;
import com.starrocks.type.IntegerType;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class NormalizePredicateRuleTest {
    @Test
    public void testRule() {
        NormalizePredicateRule rule = new NormalizePredicateRule();
        ScalarOperatorRewriteContext context = new ScalarOperatorRewriteContext();

        BinaryPredicateOperator bpo = new BinaryPredicateOperator(BinaryType.EQ,
                new ColumnRefOperator(1, IntegerType.INT, "test", true),
                ConstantOperator.createInt(1));

        ScalarOperator result = rule.apply(bpo, context);

        assertEquals(bpo, result);
        assertEquals(OperatorType.VARIABLE, result.getChild(0).getOpType());
        assertEquals(OperatorType.CONSTANT, result.getChild(1).getOpType());
    }

    @Test
    public void testRule1() {
        NormalizePredicateRule rule = new NormalizePredicateRule();
        ScalarOperatorRewriteContext context = new ScalarOperatorRewriteContext();

        BinaryPredicateOperator bpo = new BinaryPredicateOperator(BinaryType.EQ,
                ConstantOperator.createInt(1),
                new ColumnRefOperator(1, IntegerType.INT, "test", true));

        ScalarOperator result = rule.apply(bpo, context);

        assertNotEquals(bpo, result);
        assertEquals(OperatorType.VARIABLE, result.getChild(0).getOpType());
        assertEquals(OperatorType.CONSTANT, result.getChild(1).getOpType());
    }

    @Test
    public void testRule2() {
        NormalizePredicateRule rule = new NormalizePredicateRule();
        ScalarOperatorRewriteContext context = new ScalarOperatorRewriteContext();

        BinaryPredicateOperator bpo = new BinaryPredicateOperator(BinaryType.EQ,
                ConstantOperator.createInt(1),
                ConstantOperator.createInt(2));

        ScalarOperator result = rule.apply(bpo, context);

        assertEquals(bpo, result);
    }

    @Test
    public void testInPredicate() {
        NormalizePredicateRule rule = new NormalizePredicateRule();
        ScalarOperatorRewriteContext context = new ScalarOperatorRewriteContext();

        InPredicateOperator inOp = new InPredicateOperator(
                ConstantOperator.createInt(1),
                new ColumnRefOperator(0, IntegerType.INT, "col1", true)
        );

        ScalarOperator result = rule.apply(inOp, context);
        BinaryPredicateOperator eqOp = new BinaryPredicateOperator(BinaryType.EQ,
                ConstantOperator.createInt(1),
                new ColumnRefOperator(0, IntegerType.INT, "col1", true)
        );

        assertEquals(eqOp, result);
    }

    @Test
    public void testCompound() {
        ScalarOperator root = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR,
                new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR,
                        new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.AND,
                                ConstantOperator.createBoolean(true),
                                ConstantOperator.createBoolean(true)),
                        new BinaryPredicateOperator(BinaryType.EQ,
                                ConstantOperator.createInt(1),
                                new ColumnRefOperator(1, IntegerType.INT, "test1", true))),
                new BinaryPredicateOperator(BinaryType.EQ,
                        ConstantOperator.createInt(1),
                        new ColumnRefOperator(1, IntegerType.INT, "test1", true)));

        ScalarOperatorRewriter operatorRewriter = new ScalarOperatorRewriter();
        ScalarOperator result = operatorRewriter
                .rewrite(root, Lists.newArrayList(new NormalizePredicateRule(), new SimplifiedPredicateRule()));

        assertTrue(result.isConstantTrue());
    }

    // `a IN (b, c, ...)` becomes a tree of ORs that the rewriter does not visit again. All its leaves must survive
    // when a duplicate elsewhere in the tree makes the rule rebuild it.
    @Test
    public void testInColumnsWithDuplicatePredicate() {
        ColumnRefOperator k = new ColumnRefOperator(100, IntegerType.INT, "k", true);
        for (int size = 2; size <= 9; size++) {
            for (boolean isNotIn : new boolean[] {false, true}) {
                CompoundPredicateOperator.CompoundType type = isNotIn ? CompoundPredicateOperator.CompoundType.AND :
                        CompoundPredicateOperator.CompoundType.OR;
                List<ScalarOperator> args = Lists.newArrayList();
                for (int i = 0; i <= size; i++) {
                    args.add(new ColumnRefOperator(i, IntegerType.INT, "c" + i, true));
                }
                ScalarOperator single = new BinaryPredicateOperator(BinaryType.EQ, k, ConstantOperator.createInt(1));

                ScalarOperator onlyIn = rewriteNormalize(new InPredicateOperator(isNotIn, args));
                assertEquals(size, leaves(onlyIn, type).size());

                ScalarOperator oneMore = rewriteNormalize(new CompoundPredicateOperator(type,
                        new InPredicateOperator(isNotIn, args), single));
                assertEquals(size + 1, leaves(oneMore, type).size());

                ScalarOperator duplicate = rewriteNormalize(new CompoundPredicateOperator(type,
                        new CompoundPredicateOperator(type, new InPredicateOperator(isNotIn, args), single),
                        single.clone()));
                assertEquals(size + 1, leaves(duplicate, type).size());
                assertEquals(Sets.newHashSet(leaves(oneMore, type)), Sets.newHashSet(leaves(duplicate, type)));

                ScalarOperator twice = rewriteNormalize(new CompoundPredicateOperator(type,
                        new InPredicateOperator(isNotIn, args), new InPredicateOperator(isNotIn, args)));
                assertEquals(size, leaves(twice, type).size());
            }
        }
    }

    private static ScalarOperator rewriteNormalize(ScalarOperator predicate) {
        return new ScalarOperatorRewriter().rewrite(predicate, Lists.newArrayList(new NormalizePredicateRule()));
    }

    private static List<ScalarOperator> leaves(ScalarOperator op, CompoundPredicateOperator.CompoundType type) {
        if (op instanceof CompoundPredicateOperator compound && compound.getCompoundType() == type) {
            List<ScalarOperator> result = Lists.newArrayList();
            op.getChildren().forEach(child -> result.addAll(leaves(child, type)));
            return result;
        }
        return Lists.newArrayList(op);
    }

    @Test
    public void testCompound1() {

        InPredicateOperator inOp = new InPredicateOperator(
                true,
                ConstantOperator.createInt(1),
                new ColumnRefOperator(0, IntegerType.INT, "col1", true),
                new ColumnRefOperator(0, IntegerType.INT, "col1", true)
        );

        CompoundPredicateOperator compoundPredicateOperator =
                new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.AND, inOp,
                        new BinaryPredicateOperator(BinaryType.GE,
                                ConstantOperator.createInt(1),
                                new ColumnRefOperator(1, IntegerType.INT, "test1", true))
                );

        ScalarOperatorRewriter operatorRewriter = new ScalarOperatorRewriter();
        operatorRewriter.rewrite(compoundPredicateOperator, Lists.newArrayList(new NormalizePredicateRule()));
    }

    @Test
    public void testCompound2() {
        InPredicateOperator inOp = new InPredicateOperator(
                false,
                ConstantOperator.createInt(1063),
                new ColumnRefOperator(0, IntegerType.INT, "col1", false),
                new ColumnRefOperator(1, IntegerType.INT, "col2", false),
                new ColumnRefOperator(2, IntegerType.INT, "col3", false),
                new ColumnRefOperator(3, IntegerType.INT, "col4", false)
        );

        ScalarOperatorRewriter operatorRewriter = new ScalarOperatorRewriter();
        operatorRewriter.rewrite(inOp, Lists.newArrayList(new NormalizePredicateRule()));
    }
}