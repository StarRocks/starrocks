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

package com.starrocks.sql.optimizer.rule.transformation.materialization;

import com.google.common.collect.Lists;
import com.google.common.collect.Range;
import com.google.common.collect.TreeRangeSet;
import com.starrocks.analysis.BinaryType;
import com.starrocks.catalog.FunctionSet;
<<<<<<< HEAD
import com.starrocks.catalog.ScalarType;
import com.starrocks.catalog.Type;
=======
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.Utils;
>>>>>>> 02e66a8 ([BugFix] Keep ColumnRangePredicate.toScalarOperator from consuming its own ranges (#82341))
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.List;

public class ColumnRangePredicateTest {

    @Test
    public void testCastDate() {
        {
            ColumnRefOperator columnRef = new ColumnRefOperator(1, Type.VARCHAR, "dt", true);
            CastOperator dateOp = new CastOperator(Type.DATE, columnRef);
            LocalDateTime lowerDt = LocalDateTime.of(2023, 1, 1, 0, 0);
            ConstantOperator lowerConstant = ConstantOperator.createDate(lowerDt);
            LocalDateTime upperDt = LocalDateTime.of(2023, 10, 1, 0, 0);
            ConstantOperator upperConstant = ConstantOperator.createDate(upperDt);
            Range<ConstantOperator> range = Range.atLeast(lowerConstant);
            range = range.intersection(Range.atMost(upperConstant));
            TreeRangeSet<ConstantOperator> rangeSet = TreeRangeSet.create();
            rangeSet.add(range);

            ColumnRangePredicate columnRangePredicate = new ColumnRangePredicate(dateOp, rangeSet);
            List<ColumnRangePredicate> results = columnRangePredicate.getEquivalentRangePredicates();
            Assertions.assertEquals(2, results.size());
            List<Range> ranges1 = Lists.newArrayList(results.get(0).getColumnRanges().asRanges());
            Assertions.assertEquals("2023-01-01", ((ConstantOperator) ranges1.get(0).lowerEndpoint()).getVarchar());
            List<Range> ranges2 = Lists.newArrayList(results.get(1).getColumnRanges().asRanges());
            Assertions.assertEquals("20230101", ((ConstantOperator) ranges2.get(0).lowerEndpoint()).getVarchar());

            ConstantOperator low = ConstantOperator.createVarchar("20230101");
            ConstantOperator up = ConstantOperator.createVarchar("20231001");
            Range<ConstantOperator> r = Range.atLeast(low);
            r = r.intersection(Range.atMost(up));
            TreeRangeSet<ConstantOperator> rs = TreeRangeSet.create();
            rs.add(r);
            ColumnRangePredicate result = new ColumnRangePredicate(columnRef, rs);
            ScalarOperator ret = columnRangePredicate.simplify(result);
            Assertions.assertEquals(ConstantOperator.TRUE, ret);
        }

        {
            ColumnRefOperator columnRef = new ColumnRefOperator(1, Type.VARCHAR, "dt", true);
            CastOperator dateOp = new CastOperator(Type.DATE, columnRef);
            LocalDateTime upperDt = LocalDateTime.of(2023, 10, 1, 0, 0);
            ConstantOperator upperConstant = ConstantOperator.createDate(upperDt);
            Range<ConstantOperator> range = Range.atMost(upperConstant);
            TreeRangeSet<ConstantOperator> rangeSet = TreeRangeSet.create();
            rangeSet.add(range);

            ColumnRangePredicate columnRangePredicate = new ColumnRangePredicate(dateOp, rangeSet);
            List<ColumnRangePredicate> results = columnRangePredicate.getEquivalentRangePredicates();
            Assertions.assertEquals(2, results.size());
            List<Range> ranges1 = Lists.newArrayList(results.get(0).getColumnRanges().asRanges());
            Assertions.assertEquals("2023-10-01", ((ConstantOperator) ranges1.get(0).upperEndpoint()).getVarchar());
            List<Range> ranges2 = Lists.newArrayList(results.get(1).getColumnRanges().asRanges());
            Assertions.assertEquals("20231001", ((ConstantOperator) ranges2.get(0).upperEndpoint()).getVarchar());

            ConstantOperator up = ConstantOperator.createVarchar("2023-10-01");
            Range<ConstantOperator> r = Range.atMost(up);
            TreeRangeSet<ConstantOperator> rs = TreeRangeSet.create();
            rs.add(r);
            ColumnRangePredicate result = new ColumnRangePredicate(columnRef, rs);
            ScalarOperator ret = columnRangePredicate.simplify(result);
            Assertions.assertEquals(ConstantOperator.TRUE, ret);
        }

        {
            ColumnRefOperator columnRef = new ColumnRefOperator(1, Type.VARCHAR, "dt", true);
            CastOperator dateOp = new CastOperator(Type.DATE, columnRef);
            LocalDateTime lowerDt = LocalDateTime.of(2023, 1, 1, 0, 0);
            ConstantOperator lowerConstant = ConstantOperator.createDate(lowerDt);
            Range<ConstantOperator> range = Range.atLeast(lowerConstant);
            TreeRangeSet<ConstantOperator> rangeSet = TreeRangeSet.create();
            rangeSet.add(range);

            ColumnRangePredicate columnRangePredicate = new ColumnRangePredicate(dateOp, rangeSet);
            List<ColumnRangePredicate> results = columnRangePredicate.getEquivalentRangePredicates();
            Assertions.assertEquals(2, results.size());
            List<Range> ranges1 = Lists.newArrayList(results.get(0).getColumnRanges().asRanges());
            Assertions.assertEquals("2023-01-01", ((ConstantOperator) ranges1.get(0).lowerEndpoint()).getVarchar());
            List<Range> ranges2 = Lists.newArrayList(results.get(1).getColumnRanges().asRanges());
            Assertions.assertEquals("20230101", ((ConstantOperator) ranges2.get(0).lowerEndpoint()).getVarchar());

            ConstantOperator low = ConstantOperator.createVarchar("20230101");
            Range<ConstantOperator> r = Range.atLeast(low);
            TreeRangeSet<ConstantOperator> rs = TreeRangeSet.create();
            rs.add(r);
            ColumnRangePredicate result = new ColumnRangePredicate(columnRef, rs);
            ScalarOperator ret = columnRangePredicate.simplify(result);
            Assertions.assertEquals(ConstantOperator.TRUE, ret);
        }
    }

    @Test
    public void testStr2Date() {
        {
            ColumnRefOperator columnRef = new ColumnRefOperator(1, Type.VARCHAR, "dt", true);
            ConstantOperator format = ConstantOperator.createVarchar("%Y-%m-%d");
            List<ScalarOperator> args = Lists.newArrayList(columnRef, format);
            CallOperator call = new CallOperator(FunctionSet.STR2DATE, Type.DATE, args);
            LocalDateTime lowerDt = LocalDateTime.of(2023, 1, 1, 0, 0);
            ConstantOperator lowerConstant = ConstantOperator.createDate(lowerDt);
            LocalDateTime upperDt = LocalDateTime.of(2023, 10, 1, 0, 0);
            ConstantOperator upperConstant = ConstantOperator.createDate(upperDt);
            Range<ConstantOperator> range = Range.atLeast(lowerConstant);
            range = range.intersection(Range.atMost(upperConstant));
            TreeRangeSet<ConstantOperator> rangeSet = TreeRangeSet.create();
            rangeSet.add(range);

            ColumnRangePredicate columnRangePredicate = new ColumnRangePredicate(call, rangeSet);
            List<ColumnRangePredicate> results = columnRangePredicate.getEquivalentRangePredicates();
            Assertions.assertEquals(2, results.size());
            List<Range> ranges1 = Lists.newArrayList(results.get(0).getColumnRanges().asRanges());
            Assertions.assertEquals("2023-01-01", ((ConstantOperator) ranges1.get(0).lowerEndpoint()).getVarchar());
            List<Range> ranges2 = Lists.newArrayList(results.get(1).getColumnRanges().asRanges());
            Assertions.assertEquals("20230101", ((ConstantOperator) ranges2.get(0).lowerEndpoint()).getVarchar());

            ConstantOperator low = ConstantOperator.createVarchar("20230101");
            ConstantOperator up = ConstantOperator.createVarchar("20231001");
            Range<ConstantOperator> r = Range.atLeast(low);
            r = r.intersection(Range.atMost(up));
            TreeRangeSet<ConstantOperator> rs = TreeRangeSet.create();
            rs.add(r);
            ColumnRangePredicate result = new ColumnRangePredicate(columnRef, rs);
            ScalarOperator ret = columnRangePredicate.simplify(result);
            Assertions.assertEquals(ConstantOperator.TRUE, ret);
        }

        {
            ColumnRefOperator columnRef = new ColumnRefOperator(1, Type.VARCHAR, "dt", true);
            ConstantOperator format = ConstantOperator.createVarchar("%Y-%m-%d");
            List<ScalarOperator> args = Lists.newArrayList(columnRef, format);
            CallOperator call = new CallOperator(FunctionSet.STR2DATE, Type.DATE, args);
            LocalDateTime upperDt = LocalDateTime.of(2023, 10, 1, 0, 0);
            ConstantOperator upperConstant = ConstantOperator.createDate(upperDt);
            Range<ConstantOperator> range = Range.atMost(upperConstant);
            TreeRangeSet<ConstantOperator> rangeSet = TreeRangeSet.create();
            rangeSet.add(range);

            ColumnRangePredicate columnRangePredicate = new ColumnRangePredicate(call, rangeSet);
            List<ColumnRangePredicate> results = columnRangePredicate.getEquivalentRangePredicates();
            Assertions.assertEquals(2, results.size());
            List<Range> ranges1 = Lists.newArrayList(results.get(0).getColumnRanges().asRanges());
            Assertions.assertEquals("2023-10-01", ((ConstantOperator) ranges1.get(0).upperEndpoint()).getVarchar());
            List<Range> ranges2 = Lists.newArrayList(results.get(1).getColumnRanges().asRanges());
            Assertions.assertEquals("20231001", ((ConstantOperator) ranges2.get(0).upperEndpoint()).getVarchar());

            ConstantOperator up = ConstantOperator.createVarchar("2023-10-01");
            Range<ConstantOperator> r = Range.atMost(up);
            TreeRangeSet<ConstantOperator> rs = TreeRangeSet.create();
            rs.add(r);
            ColumnRangePredicate result = new ColumnRangePredicate(columnRef, rs);
            ScalarOperator ret = columnRangePredicate.simplify(result);
            Assertions.assertEquals(ConstantOperator.TRUE, ret);
        }

        {
            ColumnRefOperator columnRef = new ColumnRefOperator(1, Type.VARCHAR, "dt", true);
            ConstantOperator format = ConstantOperator.createVarchar("%Y-%m-%d");
            List<ScalarOperator> args = Lists.newArrayList(columnRef, format);
            CallOperator call = new CallOperator(FunctionSet.STR2DATE, Type.DATE, args);
            LocalDateTime lowerDt = LocalDateTime.of(2023, 1, 1, 0, 0);
            ConstantOperator lowerConstant = ConstantOperator.createDate(lowerDt);
            Range<ConstantOperator> range = Range.atLeast(lowerConstant);
            TreeRangeSet<ConstantOperator> rangeSet = TreeRangeSet.create();
            rangeSet.add(range);

            ColumnRangePredicate columnRangePredicate = new ColumnRangePredicate(call, rangeSet);
            List<ColumnRangePredicate> results = columnRangePredicate.getEquivalentRangePredicates();
            Assertions.assertEquals(2, results.size());
            List<Range> ranges1 = Lists.newArrayList(results.get(0).getColumnRanges().asRanges());
            Assertions.assertEquals("2023-01-01", ((ConstantOperator) ranges1.get(0).lowerEndpoint()).getVarchar());
            List<Range> ranges2 = Lists.newArrayList(results.get(1).getColumnRanges().asRanges());
            Assertions.assertEquals("20230101", ((ConstantOperator) ranges2.get(0).lowerEndpoint()).getVarchar());

            ConstantOperator low = ConstantOperator.createVarchar("20230101");
            Range<ConstantOperator> r = Range.atLeast(low);
            TreeRangeSet<ConstantOperator> rs = TreeRangeSet.create();
            rs.add(r);
            ColumnRangePredicate result = new ColumnRangePredicate(columnRef, rs);
            ScalarOperator ret = columnRangePredicate.simplify(result);
            Assertions.assertEquals(ConstantOperator.TRUE, ret);
        }
    }

    @Test
    public void testNonCanonicalBigintRangePredicate() {
        ColumnRefOperator columnRef = new ColumnRefOperator(1, Type.BIGINT, "col", true);
        ConstantOperator maxValue = ConstantOperator.createBigint(9223372036854775807L);
        BinaryPredicateOperator pred = new BinaryPredicateOperator(BinaryType.GT, columnRef, maxValue);
        PredicateExtractor extractor = new PredicateExtractor();
        PredicateExtractor.PredicateExtractorContext context = new PredicateExtractor.PredicateExtractorContext();
        RangePredicate rangePredicate = extractor.visitBinaryPredicate(pred, context);
        String s  = rangePredicate.toScalarOperator().toString();
        Assertions.assertEquals("1: col > 9223372036854775807", s, s);
    }

    @Test
    public void testRangeOnExpressionDiffersFromRangeOnItsColumn() {
        ColumnRefOperator columnRef = new ColumnRefOperator(1, Type.VARCHAR, "c", true);
        CastOperator prefix = new CastOperator(ScalarType.createCharType(2), columnRef);
        TreeRangeSet<ConstantOperator> rangeSet = TreeRangeSet.create();
        rangeSet.add(Range.singleton(ConstantOperator.createVarchar("ab")));

        ColumnRangePredicate onPrefix = new ColumnRangePredicate(prefix, rangeSet);
        ColumnRangePredicate onColumn = new ColumnRangePredicate(columnRef, rangeSet);
        Assertions.assertNotEquals(onPrefix, onColumn);
        // cast(c as char(2)) = 'ab' does not imply c = 'ab', nor the other way round
        Assertions.assertNotEquals(ConstantOperator.TRUE, onColumn.simplify(onPrefix));
        Assertions.assertNotEquals(ConstantOperator.TRUE, onPrefix.simplify(onColumn));

        ColumnRangePredicate onSamePrefix = new ColumnRangePredicate(prefix.clone(), rangeSet);
        Assertions.assertEquals(onPrefix, onSamePrefix);
        Assertions.assertEquals(onPrefix.hashCode(), onSamePrefix.hashCode());
        Assertions.assertEquals(ConstantOperator.TRUE, onSamePrefix.simplify(onPrefix));
    }

    @Test
    public void testToScalarOperatorDoesNotConsumeInRanges() {
        ColumnRefOperator k1 = new ColumnRefOperator(1, VarcharType.VARCHAR, "k1", true);
        ColumnRefOperator k2 = new ColumnRefOperator(2, IntegerType.INT, "k2", true);
        TreeRangeSet<ConstantOperator> intRanges = TreeRangeSet.create();
        intRanges.add(Range.singleton(ConstantOperator.createInt(1)));
        intRanges.add(Range.singleton(ConstantOperator.createInt(3)));

        for (ColumnRangePredicate predicate : List.of(points(k1, "a", "b"), new ColumnRangePredicate(k2, intRanges))) {
            ScalarOperator first = predicate.toScalarOperator();
            ScalarOperator second = predicate.toScalarOperator();

            Assertions.assertEquals(first, second);
            Assertions.assertEquals(2, predicate.getColumnRanges().asRanges().size());
        }
    }

    // simplify() renders the AND branch twice: on its own, then again when rebuilding the OR.
    @Test
    public void testSimplifyKeepsInRangeInsideOrBranch() {
        ColumnRefOperator k1 = new ColumnRefOperator(1, VarcharType.VARCHAR, "k1", true);
        ColumnRefOperator k2 = new ColumnRefOperator(2, VarcharType.VARCHAR, "k2", true);
        ColumnRefOperator k3 = new ColumnRefOperator(3, VarcharType.VARCHAR, "k3", true);
        ColumnRefOperator dt = new ColumnRefOperator(4, DateType.DATE, "dt", true);

        AndRangePredicate conjunction = new AndRangePredicate(
                Lists.<RangePredicate>newArrayList(points(k2, "x"), points(k3, "a", "b")));
        OrRangePredicate disjunction = new OrRangePredicate(
                Lists.<RangePredicate>newArrayList(conjunction, points(k1, "a", "b", "c")));

        TreeRangeSet<ConstantOperator> dtRange = TreeRangeSet.create();
        dtRange.add(Range.closed(ConstantOperator.createDate(LocalDateTime.of(2024, 1, 1, 0, 0)),
                ConstantOperator.createDate(LocalDateTime.of(2024, 1, 28, 0, 0))));
        AndRangePredicate query = new AndRangePredicate(
                Lists.<RangePredicate>newArrayList(disjunction, new ColumnRangePredicate(dt, dtRange)));

        ScalarOperator compensation = query.simplify(new ColumnRangePredicate(dt, TreeRangeSet.create(dtRange)));

        Assertions.assertNotNull(compensation);
        Assertions.assertTrue(Utils.collect(compensation, ColumnRefOperator.class).contains(k3),
                compensation.toString());
    }

    private static ColumnRangePredicate points(ColumnRefOperator column, String... values) {
        TreeRangeSet<ConstantOperator> rangeSet = TreeRangeSet.create();
        for (String value : values) {
            rangeSet.add(Range.singleton(ConstantOperator.createVarchar(value)));
        }
        return new ColumnRangePredicate(column, rangeSet);
    }
}
