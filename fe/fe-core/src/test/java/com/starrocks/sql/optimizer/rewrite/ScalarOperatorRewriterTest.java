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

import com.google.common.base.Preconditions;
import com.google.common.base.Supplier;
import com.google.common.collect.Lists;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.OperatorType;
import com.starrocks.sql.optimizer.operator.scalar.BetweenPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.DictMappingOperator;
import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.scalar.ImplicitCastRule;
import com.starrocks.sql.optimizer.rewrite.scalar.MvNormalizePredicateRule;
import com.starrocks.sql.optimizer.rewrite.scalar.NegateFilterShuttle;
import com.starrocks.sql.optimizer.rewrite.scalar.NormalizePredicateRule;
import com.starrocks.sql.optimizer.rewrite.scalar.ReduceCastRule;
import com.starrocks.sql.optimizer.rewrite.scalar.SimplifiedPredicateRule;
import com.starrocks.type.BooleanType;
import com.starrocks.type.DateType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.VarcharType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ScalarOperatorRewriterTest {

    @Test
    public void testRewrite() {
        ScalarOperator root = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR,
                new BetweenPredicateOperator(false, new ColumnRefOperator(3, IntegerType.INT, "test3", true),
                        new ColumnRefOperator(4, IntegerType.INT, "test4", true),
                        new ColumnRefOperator(5, IntegerType.INT, "test5", true)),
                new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.AND,
                        new BinaryPredicateOperator(BinaryType.EQ,
                                ConstantOperator.createInt(1),
                                new ColumnRefOperator(1, IntegerType.INT, "test1", true)),
                        new BinaryPredicateOperator(BinaryType.EQ,
                                ConstantOperator.createInt(1),
                                new ColumnRefOperator(2, IntegerType.INT, "test2", true))
                ));

        ScalarOperatorRewriter operatorRewriter = new ScalarOperatorRewriter();
        ScalarOperator result = operatorRewriter
                .rewrite(root, Lists.newArrayList(new NormalizePredicateRule(), new SimplifiedPredicateRule()));

        assertEquals(root, result);
        assertEquals(OperatorType.COMPOUND, result.getChild(0).getOpType());
        assertTrue(result.getChild(0) instanceof CompoundPredicateOperator);
        assertEquals(CompoundPredicateOperator.CompoundType.AND,
                ((CompoundPredicateOperator) result.getChild(0)).getCompoundType());

        assertEquals(OperatorType.BINARY, result.getChild(0).getChild(0).getOpType());
        assertEquals(OperatorType.BINARY, result.getChild(0).getChild(1).getOpType());

        assertEquals(OperatorType.COMPOUND, result.getChild(1).getOpType());
        assertEquals(OperatorType.BINARY, result.getChild(1).getChild(0).getOpType());
        assertEquals(OperatorType.VARIABLE, result.getChild(1).getChild(0).getChild(0).getOpType());
        assertEquals(OperatorType.CONSTANT, result.getChild(1).getChild(0).getChild(1).getOpType());

        assertEquals(OperatorType.BINARY, result.getChild(1).getChild(1).getOpType());
        assertEquals(OperatorType.VARIABLE, result.getChild(1).getChild(1).getChild(0).getOpType());
        assertEquals(OperatorType.CONSTANT, result.getChild(1).getChild(1).getChild(1).getOpType());
    }

    @Test
    public void testRewrite2() {
        ScalarOperator root = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR,
                new BinaryPredicateOperator(BinaryType.EQ,
                        ConstantOperator.createInt(1),
                        new ColumnRefOperator(0, VarcharType.VARCHAR, "test0", true)),
                new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.AND,
                        new BinaryPredicateOperator(BinaryType.EQ,
                                ConstantOperator.createInt(1),
                                new ColumnRefOperator(1, IntegerType.BIGINT, "test1", true)),
                        new CastOperator(BooleanType.BOOLEAN, ConstantOperator.createNull(IntegerType.BIGINT))));

        ScalarOperatorRewriter operatorRewriter = new ScalarOperatorRewriter();
        ScalarOperator result = operatorRewriter.rewrite(root,
                Lists.newArrayList(new NormalizePredicateRule(), new ImplicitCastRule(), new ReduceCastRule()));

        assertEquals(root, result);
        assertEquals(OperatorType.BINARY, result.getChild(0).getOpType());
        assertEquals(OperatorType.VARIABLE, result.getChild(0).getChild(0).getOpType());
        assertEquals(OperatorType.CALL, result.getChild(0).getChild(1).getOpType());

        assertEquals(VarcharType.VARCHAR.getPrimitiveType(), result.getChild(0).getChild(0).getType().getPrimitiveType());
        assertEquals(VarcharType.VARCHAR.getPrimitiveType(), result.getChild(0).getChild(1).getType().getPrimitiveType());

        assertEquals(OperatorType.COMPOUND, result.getChild(1).getOpType());
        assertEquals(OperatorType.BINARY, result.getChild(1).getChild(0).getOpType());
        assertEquals(OperatorType.VARIABLE, result.getChild(1).getChild(0).getChild(0).getOpType());
        assertEquals(OperatorType.CONSTANT, result.getChild(1).getChild(0).getChild(1).getOpType());

        assertEquals(OperatorType.CALL, result.getChild(1).getChild(1).getOpType());
        assertEquals(BooleanType.BOOLEAN, result.getChild(1).getChild(1).getType());
    }

    @Test
    public void testRewrite3() {
        ConstantOperator constFalse = ConstantOperator.FALSE;
        assertEquals(ConstantOperator.TRUE, NegateFilterShuttle.getInstance().negateFilter(constFalse));
        constFalse = ConstantOperator.TRUE;
        assertEquals(ConstantOperator.FALSE, NegateFilterShuttle.getInstance().negateFilter(constFalse));
        constFalse = ConstantOperator.NULL;
        assertEquals(new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.NOT, constFalse),
                NegateFilterShuttle.getInstance().negateFilter(constFalse));
    }

    @Test
    public void testNormalizePredicate() {
        // b > a => a < b
        {
            BinaryPredicateOperator op = new BinaryPredicateOperator(BinaryType.GT,
                    new ColumnRefOperator(0, VarcharType.VARCHAR, "b", true),
                    new ColumnRefOperator(1, IntegerType.BIGINT, "a", true)
            );

            ScalarOperatorRewriter operatorRewriter = new ScalarOperatorRewriter();
            ScalarOperator result = operatorRewriter.rewrite(op, Lists.newArrayList(new MvNormalizePredicateRule()));

            Assertions.assertEquals("1: a < 0: b", result.toString());
        }

        // b:101 > b:2 => b:2 < b:101
        {
            BinaryPredicateOperator op = new BinaryPredicateOperator(BinaryType.GT,
                    new ColumnRefOperator(101, VarcharType.VARCHAR, "b", true),
                    new ColumnRefOperator(2, IntegerType.BIGINT, "b", true)
            );

            ScalarOperatorRewriter operatorRewriter = new ScalarOperatorRewriter();
            ScalarOperator result = operatorRewriter.rewrite(op, Lists.newArrayList(new MvNormalizePredicateRule()));

            Assertions.assertEquals("2: b < 101: b", result.toString());
        }
    }

    @Test
    public void testNormalizeIsNull() {
        ColumnRefOperator column1 = new ColumnRefOperator(0, IntegerType.INT, "test0", false);
        IsNullPredicateOperator isnotNull = new IsNullPredicateOperator(true, column1);
        // MV rewrite canonicalizes predicates that are not bound to a scan, where the declared
        // nullability is not reliable (outer join null-extended side), so keep the predicate.
        ScalarOperator rewritten = new ScalarOperatorRewriter()
                .rewrite(isnotNull, ScalarOperatorRewriter.MV_SCALAR_REWRITE_RULES);
        Assertions.assertEquals(isnotNull, rewritten);

        ScalarOperator rewritten2 = new ScalarOperatorRewriter()
                .rewrite(isnotNull, ScalarOperatorRewriter.DEFAULT_REWRITE_SCAN_PREDICATE_RULES);
        Assertions.assertEquals(ConstantOperator.TRUE, rewritten2);
    }

    @Test
    public void testRangeExtract() {
        Supplier<ScalarOperator> predicate1Maker = () -> {
            ColumnRefOperator col1 = new ColumnRefOperator(1, DateType.DATE, "dt", false);
            CallOperator call = new CallOperator(FunctionSet.DATE_TRUNC, DateType.DATE,
                    Arrays.asList(ConstantOperator.createVarchar("YEAR"), col1));
            return new BinaryPredicateOperator(BinaryType.EQ, call, ConstantOperator.createDate(
                    LocalDateTime.of(2024, 1, 1, 0, 0, 0)));
        };

        Supplier<ScalarOperator> predicate2Maker = () -> {
            ColumnRefOperator col2 = new ColumnRefOperator(2, VarcharType.VARCHAR, "mode", false);
            return new BinaryPredicateOperator(BinaryType.EQ, col2, ConstantOperator.createVarchar("Buzz"));
        };

        ScalarOperator predicate1 = Utils.compoundAnd(predicate1Maker.get(), predicate2Maker.get());
        ScalarOperator predicate2 = Utils.compoundAnd(predicate1Maker.get(), predicate2Maker.get());
        ScalarOperator predicates = Utils.compoundAnd(predicate1, predicate2);

        ScalarRangePredicateExtractor rangeExtractor = new ScalarRangePredicateExtractor();
        ScalarOperator result = rangeExtractor.rewriteOnlyColumn(Utils.compoundAnd(Utils.extractConjuncts(predicates)
                .stream().map(rangeExtractor::rewriteOnlyColumn).collect(Collectors.toList())));
        Preconditions.checkState(result != null);
        String expect = "date_trunc(YEAR, 1: dt) = 2024-01-01 AND 2: mode = Buzz";
        String actual = result.toString();
        Assertions.assertEquals(expect, actual, actual);
    }

    // v > v AND v > 1 AND v IS NULL: the self comparison must not let the derived `v > 1` stand in for all three
    // conjuncts, which dropped `v > v` and `v IS NULL` and kept rows the filter rejects.
    @Test
    public void testRangeExtractSelfComparison() {
        for (BinaryType selfOp : new BinaryType[] {BinaryType.GT, BinaryType.GE, BinaryType.LT}) {
            ColumnRefOperator v = new ColumnRefOperator(1, IntegerType.INT, "v", false);
            ScalarOperator self = new BinaryPredicateOperator(selfOp, v, v);
            ScalarOperator range = new BinaryPredicateOperator(BinaryType.GT, v, ConstantOperator.createInt(1));
            ScalarOperator isNull = new IsNullPredicateOperator(false, v);
            ScalarOperator predicate = Utils.compoundAnd(self, range, isNull);

            ScalarOperator result = new ScalarRangePredicateExtractor().rewriteAll(predicate);
            List<ScalarOperator> conjuncts = Utils.extractConjuncts(result);
            Assertions.assertTrue(conjuncts.contains(self), result.toString());
            Assertions.assertTrue(conjuncts.contains(isNull), result.toString());
            Assertions.assertTrue(conjuncts.contains(range), result.toString());
        }
    }

    @Test
    public void testRangeExtractSingleValueRange() {
        ColumnRefOperator v = new ColumnRefOperator(1, IntegerType.INT, "v", false);
        ColumnRefOperator w = new ColumnRefOperator(2, IntegerType.INT, "w", false);
        ScalarRangePredicateExtractor rangeExtractor = new ScalarRangePredicateExtractor();

        // [2, 2] holds one value
        ScalarOperator point = Utils.compoundAnd(
                new BinaryPredicateOperator(BinaryType.GE, v, ConstantOperator.createInt(2)),
                new BinaryPredicateOperator(BinaryType.LE, v, ConstantOperator.createInt(2)));
        Assertions.assertEquals("1: v = 2", rangeExtractor.rewriteOnlyColumn(point).toString());

        // with a conjunct on another column the equality is added next to the range
        ScalarOperator pointAndOther = Utils.compoundAnd(point,
                new BinaryPredicateOperator(BinaryType.GT, w, ConstantOperator.createInt(0)));
        Assertions.assertTrue(Utils.extractConjuncts(rangeExtractor.rewriteOnlyColumn(pointAndOther))
                .contains(new BinaryPredicateOperator(BinaryType.EQ, v, ConstantOperator.createInt(2))));

        // [2, 3] and (2, 3] stay ranges
        ScalarOperator range = Utils.compoundAnd(
                new BinaryPredicateOperator(BinaryType.GE, v, ConstantOperator.createInt(2)),
                new BinaryPredicateOperator(BinaryType.LE, v, ConstantOperator.createInt(3)));
        Assertions.assertEquals("1: v >= 2 AND 1: v <= 3", rangeExtractor.rewriteOnlyColumn(range).toString());
        ScalarOperator open = Utils.compoundAnd(
                new BinaryPredicateOperator(BinaryType.GT, v, ConstantOperator.createInt(2)),
                new BinaryPredicateOperator(BinaryType.LE, v, ConstantOperator.createInt(3)));
        Assertions.assertEquals("1: v > 2 AND 1: v <= 3", rangeExtractor.rewriteOnlyColumn(open).toString());
    }

    @Test
    public void testDictMappingBothSidesInfiniteLoop() {
        ColumnRefOperator dictColumn1 = new ColumnRefOperator(21, IntegerType.INT, "FIO_MANAGER_DICT", false);
        ColumnRefOperator dictColumn2 = new ColumnRefOperator(24, IntegerType.INT, "MANAGER_DRBP_DICT", false);

        ColumnRefOperator originColumn1 = new ColumnRefOperator(10, VarcharType.VARCHAR, "FIO_MANAGER", true);
        ColumnRefOperator originColumn2 = new ColumnRefOperator(4, VarcharType.VARCHAR, "MANAGER_DRBP", true);

        CallOperator upperCall1 = new CallOperator(FunctionSet.UPPER, VarcharType.VARCHAR,
                Lists.newArrayList(originColumn1));
        CallOperator upperCall2 = new CallOperator(FunctionSet.UPPER, VarcharType.VARCHAR,
                Lists.newArrayList(originColumn2));

        DictMappingOperator dictMapping1 = new DictMappingOperator(dictColumn1, upperCall1, IntegerType.INT);
        DictMappingOperator dictMapping2 = new DictMappingOperator(dictColumn2, upperCall2, IntegerType.INT);

        BinaryPredicateOperator predicate = new BinaryPredicateOperator(BinaryType.NE, dictMapping1, dictMapping2);

        ScalarOperatorRewriter operatorRewriter = new ScalarOperatorRewriter();
        ScalarOperator result = operatorRewriter.rewrite(predicate,
                ScalarOperatorRewriter.DEFAULT_REWRITE_SCAN_PREDICATE_RULES);
        Assertions.assertEquals(predicate, result);

    }

    @Test
    public void testUuidBothSidesNoInfiniteLoop() {
        CallOperator uuid1 = new CallOperator(FunctionSet.UUID, VarcharType.VARCHAR, Lists.newArrayList());
        CallOperator uuid2 = new CallOperator(FunctionSet.UUID, VarcharType.VARCHAR, Lists.newArrayList());
        BinaryPredicateOperator predicate = new BinaryPredicateOperator(BinaryType.NE, uuid1, uuid2);

        ScalarOperatorRewriter operatorRewriter = new ScalarOperatorRewriter();
        ScalarOperator result = operatorRewriter.rewrite(predicate,
                ScalarOperatorRewriter.DEFAULT_REWRITE_SCAN_PREDICATE_RULES);
        Assertions.assertEquals(predicate, result);
    }
}
