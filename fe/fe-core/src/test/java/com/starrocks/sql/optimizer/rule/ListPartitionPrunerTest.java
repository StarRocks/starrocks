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

package com.starrocks.sql.optimizer.rule;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Function;
import com.starrocks.catalog.HiveTable;
import com.starrocks.catalog.ListPartitionInfo;
import com.starrocks.common.AnalysisException;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SqlModeHelper;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.ast.expression.DateLiteral;
import com.starrocks.sql.ast.expression.DecimalLiteral;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.Operator;
import com.starrocks.sql.optimizer.operator.logical.LogicalHiveScanOperator;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.OptExternalPartitionPruner;
import com.starrocks.sql.optimizer.rule.transformation.ListPartitionPruner;
import com.starrocks.type.CharType;
import com.starrocks.type.DateType;
import com.starrocks.type.FloatType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.StringType;
import com.starrocks.type.Type;
import com.starrocks.type.TypeFactory;
import com.starrocks.type.VarcharType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentNavigableMap;
import java.util.concurrent.ConcurrentSkipListMap;

public class ListPartitionPrunerTest {
    private Map<ColumnRefOperator, ConcurrentNavigableMap<LiteralExpr, Set<Long>>> columnToPartitionValuesMap;
    private Map<ColumnRefOperator, Set<Long>> columnToNullPartitions;
    private List<ScalarOperator> conjuncts;
    private ColumnRefOperator dateColumn;
    private ColumnRefOperator intColumn;
    private ColumnRefOperator stringColumn;
    private ListPartitionPruner pruner;

    @BeforeEach
    public void setUp() throws AnalysisException {
        // date_col=2021-01-01/int_col=0   0
        // date_col=2021-01-01/int_col=1   1
        // date_col=2021-01-01/int_col=2   2
        // date_col=2021-01-02/int_col=0   3
        // date_col=2021-01-02/int_col=1   4
        // date_col=2021-01-02/int_col=2   5
        // date_col=2021-01-03/int_col=0   6
        // date_col=2021-01-03/int_col=1   7
        // date_col=2021-01-03/int_col=2   8
        // date_col=null/int_col=null      9
        dateColumn = new ColumnRefOperator(1, DateType.DATE, "date_col", true);
        intColumn = new ColumnRefOperator(2, IntegerType.INT, "int_col", true);

        // column -> partition values
        columnToPartitionValuesMap = Maps.newConcurrentMap();
        ConcurrentNavigableMap<LiteralExpr, Set<Long>> datePartitionValuesMap = new ConcurrentSkipListMap<>();
        columnToPartitionValuesMap.put(dateColumn, datePartitionValuesMap);
        datePartitionValuesMap.put(new DateLiteral(2021, 1, 1), Sets.newHashSet(0L, 1L, 2L));
        datePartitionValuesMap.put(new DateLiteral(2021, 1, 2), Sets.newHashSet(3L, 4L, 5L));
        datePartitionValuesMap.put(new DateLiteral(2021, 1, 3), Sets.newHashSet(6L, 7L, 8L));
        ConcurrentNavigableMap<LiteralExpr, Set<Long>> intPartitionValuesMap = new ConcurrentSkipListMap<>();
        columnToPartitionValuesMap.put(intColumn, intPartitionValuesMap);
        intPartitionValuesMap.put(new IntLiteral(0, IntegerType.INT), Sets.newHashSet(0L, 3L, 6L));
        intPartitionValuesMap.put(new IntLiteral(1, IntegerType.INT), Sets.newHashSet(1L, 4L, 7L));
        intPartitionValuesMap.put(new IntLiteral(2, IntegerType.INT), Sets.newHashSet(2L, 5L, 8L));

        // column -> null partitions
        columnToNullPartitions = Maps.newHashMap();
        columnToNullPartitions.put(dateColumn, Sets.newHashSet(9L));
        columnToNullPartitions.put(intColumn, Sets.newHashSet(9L));

        conjuncts = Lists.newArrayList();
        pruner = new ListPartitionPruner(columnToPartitionValuesMap, columnToNullPartitions, conjuncts, null, null);
    }

    @Test
    public void testDoubleInWithNegativeZeroAndWideIntegers() throws AnalysisException {
        ColumnRefOperator id = new ColumnRefOperator(1, IntegerType.BIGINT, "id", false);
        ConcurrentNavigableMap<LiteralExpr, Set<Long>> values = new ConcurrentSkipListMap<>();
        values.put(new IntLiteral(0, IntegerType.BIGINT), Set.of(1L));
        values.put(new IntLiteral(1L << 53, IntegerType.BIGINT), Set.of(2L));
        values.put(new IntLiteral((1L << 53) + 1, IntegerType.BIGINT), Set.of(3L));
        values.put(new IntLiteral(1, IntegerType.BIGINT), Set.of(4L));
        ScalarOperator predicate = new InPredicateOperator(new CastOperator(FloatType.DOUBLE, id, true),
                ConstantOperator.createDouble(0x1.0p53), ConstantOperator.createDouble(-0.0));
        ListPartitionPruner listPruner = new ListPartitionPruner(Map.of(id, values), Map.of(id, Set.of()),
                List.of(predicate), null);
        Assertions.assertEquals(Set.of(1L, 2L, 3L), Set.copyOf(listPruner.prune()));
    }

    @Test
    public void testPositiveZeroLowerBound() throws AnalysisException {
        Assertions.assertEquals(Set.of(1L, 2L), pruneZeroRange("0", "-1", BinaryType.GE, 0.0));
        Assertions.assertEquals(Set.of(), pruneZeroRange("0", "-1", BinaryType.GT, 0.0));
    }

    @Test
    public void testNegativeZeroUpperBound() throws AnalysisException {
        Assertions.assertEquals(Set.of(1L, 2L), pruneZeroRange("+0", "1", BinaryType.LE, -0.0));
        Assertions.assertEquals(Set.of(), pruneZeroRange("+0", "1", BinaryType.LT, -0.0));
    }

    private Set<Long> pruneZeroRange(String positiveZero, String other, BinaryType type, double bound)
            throws AnalysisException {
        ColumnRefOperator column = new ColumnRefOperator(1, VarcharType.VARCHAR, "s", false);
        ConcurrentNavigableMap<LiteralExpr, Set<Long>> values = new ConcurrentSkipListMap<>();
        values.put(new StringLiteral("-0"), Set.of(1L));
        // String order determines which zero survives as the cast key: "+0" < "-0" < "0".
        values.put(new StringLiteral(positiveZero), Set.of(2L));
        values.put(new StringLiteral(other), Set.of(3L));
        ScalarOperator predicate = new BinaryPredicateOperator(type, new CastOperator(FloatType.DOUBLE, column),
                ConstantOperator.createDouble(bound));
        ListPartitionPruner listPruner = new ListPartitionPruner(Map.of(column, values), Map.of(column, Set.of()),
                List.of(predicate), null);
        return Set.copyOf(listPruner.prune());
    }

    private ListPartitionPruner charPruner(ScalarOperator predicate) {
        ConcurrentNavigableMap<LiteralExpr, Set<Long>> values = new ConcurrentSkipListMap<>();
        values.put(new StringLiteral("hello world"), Sets.newHashSet(1L));
        values.put(new StringLiteral("hi"), Sets.newHashSet(2L));
        return new ListPartitionPruner(Map.of(stringColumn, values), Map.of(stringColumn, Set.of(3L)),
                List.of(predicate), null);
    }

    @Test
    public void testTruncatingCharPredicatesRemainForExecution() throws AnalysisException {
        stringColumn = new ColumnRefOperator(3, VarcharType.VARCHAR, "s", true);
        CastOperator cast = new CastOperator(new CharType(5), stringColumn);
        List<ScalarOperator> predicates = Lists.newArrayList();
        for (BinaryType type : List.of(BinaryType.EQ, BinaryType.EQ_FOR_NULL, BinaryType.NE,
                BinaryType.LT, BinaryType.LE, BinaryType.GT, BinaryType.GE)) {
            predicates.add(new BinaryPredicateOperator(type, cast, ConstantOperator.createVarchar("hello")));
        }
        predicates.add(new InPredicateOperator(cast, ConstantOperator.createVarchar("hello")));
        predicates.add(new InPredicateOperator(true, cast, ConstantOperator.createVarchar("hello")));
        predicates.add(new IsNullPredicateOperator(cast));
        predicates.add(new BinaryPredicateOperator(BinaryType.EQ, stringColumn,
                new CastOperator(new CharType(5), ConstantOperator.createVarchar("hello world"))));
        for (ScalarOperator predicate : predicates) {
            ListPartitionPruner charPruner = charPruner(predicate);
            Assertions.assertNull(charPruner.prune(), predicate.toString());
            Assertions.assertEquals(List.of(predicate), charPruner.getNoEvalConjuncts());
            Assertions.assertFalse(ListPartitionPruner.canPruneWithConjunct(predicate));
        }
    }

    @Test
    public void testDecimalPrecisionCastPredicatesRemainForExecution() throws AnalysisException {
        // A cast to DECIMAL(3, 0) turns 9999 into NULL, so the IS NULL is true in partition 1, which holds no NULL
        ColumnRefOperator bigintColumn = new ColumnRefOperator(4, IntegerType.BIGINT, "k", true);
        ConcurrentNavigableMap<LiteralExpr, Set<Long>> values = new ConcurrentSkipListMap<>();
        values.put(new IntLiteral(9999, IntegerType.BIGINT), Sets.newHashSet(1L));
        values.put(new IntLiteral(999, IntegerType.BIGINT), Sets.newHashSet(2L));
        Type decimal3 = TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL32, 3, 0);
        ScalarOperator isNull = new IsNullPredicateOperator(new CastOperator(decimal3, bigintColumn));
        ListPartitionPruner decimalPruner = new ListPartitionPruner(Map.of(bigintColumn, values),
                Map.of(bigintColumn, Set.of(3L)), List.of(isNull), null);
        Assertions.assertNull(decimalPruner.prune());
        Assertions.assertEquals(List.of(isNull), decimalPruner.getNoEvalConjuncts());
        Assertions.assertFalse(ListPartitionPruner.canPruneWithConjunct(isNull));

        // A comparison of the cast column follows the precision check on the partition values, so it prunes
        // (testDecimalPrecisionCastPrunesValuesPastPrecisionAsNull); one on a cast constant doesn't
        ConstantOperator decimal999 = ConstantOperator.createDecimal(new BigDecimal("999"), decimal3);
        ScalarOperator explicitEq = BinaryPredicateOperator.eq(new CastOperator(decimal3, bigintColumn), decimal999);
        Assertions.assertTrue(ListPartitionPruner.canPruneWithConjunct(explicitEq));
        ScalarOperator castConstant = BinaryPredicateOperator.eq(bigintColumn,
                new CastOperator(decimal3, ConstantOperator.createBigint(9999)));
        Assertions.assertFalse(ListPartitionPruner.canPruneWithConjunct(castConstant));
    }

    @Test
    public void testDecimalPrecisionCastPrunesValuesPastPrecisionAsNull() throws AnalysisException {
        // An explicit cast to DECIMAL(3, 0) turns 9999 (partition 1) into NULL, so partition 1 is pruned as the NULL
        // partition 4 is, and the predicate is exact
        ColumnRefOperator bigintColumn = new ColumnRefOperator(4, IntegerType.BIGINT, "k", true);
        Type decimal3 = decimal3();
        ScalarOperator cast = new CastOperator(decimal3, bigintColumn);

        ScalarOperator eq = BinaryPredicateOperator.eq(cast, decimal3("999"));
        ScalarOperator gt = BinaryPredicateOperator.gt(cast, decimal3("0"));
        ScalarOperator ne = BinaryPredicateOperator.ne(cast, decimal3("5"));
        ScalarOperator in = new InPredicateOperator(false, cast, decimal3("999"), decimal3("5"));
        ScalarOperator eqForNull = new BinaryPredicateOperator(BinaryType.EQ_FOR_NULL, cast,
                ConstantOperator.createNull(decimal3));
        Map<ScalarOperator, Set<Long>> expected = Map.of(eq, Set.of(2L), gt, Set.of(2L, 3L), ne, Set.of(2L),
                in, Set.of(2L, 3L), eqForNull, Set.of(1L, 4L));
        for (Map.Entry<ScalarOperator, Set<Long>> entry : expected.entrySet()) {
            ListPartitionPruner p = bigintPruner(bigintColumn, entry.getKey());
            Assertions.assertEquals(entry.getValue(), new HashSet<>(p.prune()), entry.getKey().toString());
            Assertions.assertTrue(p.getNoEvalConjuncts().isEmpty(), entry.getKey().toString());
        }

        // An implicit cast keeps 9999, as does an explicit one with the check turned off
        ScalarOperator implicitGt = BinaryPredicateOperator.gt(new CastOperator(decimal3, bigintColumn, true),
                decimal3("0"));
        Assertions.assertEquals(Set.of(1L, 2L, 3L), new HashSet<>(bigintPruner(bigintColumn, implicitGt).prune()));
        ConnectContext context = new ConnectContext();
        context.setThreadLocalInfo();
        try {
            context.getSessionVariable().setEnableDecimalCastPrecisionCheck(false);
            Assertions.assertEquals(Set.of(1L, 2L, 3L), new HashSet<>(bigintPruner(bigintColumn, gt).prune()));
            context.getSessionVariable().setEnableDecimalCastPrecisionCheck(true);

            // With ERROR_IF_OVERFLOW the BE raises an error for 9999: partition 1 is kept, and so is the predicate
            context.getSessionVariable().setSqlMode(SqlModeHelper.MODE_ERROR_IF_OVERFLOW);
            ListPartitionPruner errorPruner = bigintPruner(bigintColumn, gt);
            Assertions.assertEquals(Set.of(1L, 2L, 3L), new HashSet<>(errorPruner.prune()));
            Assertions.assertEquals(List.of(gt), errorPruner.getNoEvalConjuncts());
        } finally {
            ConnectContext.remove();
        }

        // The BE rounds a DOUBLE by its binary value, which the partition values don't follow: no pruning
        ColumnRefOperator doubleColumn = new ColumnRefOperator(5, FloatType.DOUBLE, "d", true);
        ScalarOperator doubleGt = BinaryPredicateOperator.gt(new CastOperator(decimal3, doubleColumn),
                decimal3("0"));
        Assertions.assertFalse(ListPartitionPruner.canPruneWithConjunct(doubleGt));
    }

    private static Type decimal3() {
        return TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL32, 3, 0);
    }

    private static ConstantOperator decimal3(String value) {
        return ConstantOperator.createDecimal(new BigDecimal(value), decimal3());
    }

    // k = 9999 in partition 1, 999 in 2, 5 in 3 and NULL in 4
    private static ListPartitionPruner bigintPruner(ColumnRefOperator bigintColumn, ScalarOperator conjunct) {
        ConcurrentNavigableMap<LiteralExpr, Set<Long>> values = new ConcurrentSkipListMap<>();
        values.put(new IntLiteral(9999, IntegerType.BIGINT), Sets.newHashSet(1L));
        values.put(new IntLiteral(999, IntegerType.BIGINT), Sets.newHashSet(2L));
        values.put(new IntLiteral(5, IntegerType.BIGINT), Sets.newHashSet(3L));
        return new ListPartitionPruner(Map.of(bigintColumn, values), Map.of(bigintColumn, Set.of(4L)),
                List.of(conjunct), null);
    }

    @Test
    public void testCharCastFallbackComposesWithAndOr() throws AnalysisException {
        stringColumn = new ColumnRefOperator(3, VarcharType.VARCHAR, "s", true);
        ScalarOperator truncating = new BinaryPredicateOperator(BinaryType.EQ,
                new CastOperator(new CharType(5), stringColumn), ConstantOperator.createVarchar("hello"));
        ScalarOperator plain = new BinaryPredicateOperator(BinaryType.EQ, stringColumn,
                ConstantOperator.createVarchar("hello world"));
        ScalarOperator and = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.AND, truncating, plain);
        ListPartitionPruner andPruner = charPruner(and);
        Assertions.assertEquals(List.of(1L), andPruner.prune());
        Assertions.assertEquals(List.of(and), andPruner.getNoEvalConjuncts());
        ScalarOperator or = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR, truncating, plain);
        ListPartitionPruner orPruner = charPruner(or);
        Assertions.assertNull(orPruner.prune());
        Assertions.assertEquals(List.of(or), orPruner.getNoEvalConjuncts());

        ScalarOperator implicit = new BinaryPredicateOperator(BinaryType.EQ,
                new CastOperator(new CharType(5), stringColumn, true), ConstantOperator.createVarchar("hello world"));
        Assertions.assertEquals(List.of(1L), charPruner(implicit).prune());
        ScalarOperator wildcard = new BinaryPredicateOperator(BinaryType.EQ,
                new CastOperator(CharType.CHAR, stringColumn), ConstantOperator.createVarchar("hello world"));
        Assertions.assertEquals(List.of(1L), charPruner(wildcard).prune());
    }

    @Test
    public void testCastIsNullKeepsPartitionsWithValuesTheCastTurnsIntoNull() throws AnalysisException {
        // CAST(city AS INT) IS NULL holds for 'bj' as well as for NULL, so it cannot be pruned to the NULL
        // partitions the way city IS NULL is (RB-1188)
        ColumnRefOperator city = new ColumnRefOperator(1, StringType.STRING, "city", true);
        ConcurrentNavigableMap<LiteralExpr, Set<Long>> values = new ConcurrentSkipListMap<>();
        values.put(new StringLiteral("bj"), Sets.newHashSet(1L));
        values.put(new StringLiteral("sz"), Sets.newHashSet(2L));
        values.put(new StringLiteral("10"), Sets.newHashSet(3L));
        Map<ColumnRefOperator, Set<Long>> nullPartitions = Map.of(city, Set.of(4L));
        List<ScalarOperator> conjuncts = Lists.newArrayList();
        ListPartitionPruner pruner = new ListPartitionPruner(Map.of(city, values), nullPartitions, conjuncts, null);

        conjuncts.add(new IsNullPredicateOperator(new CastOperator(IntegerType.INT, city)));
        Assertions.assertNull(pruner.prune());

        // the bare column still prunes to the NULL partition
        conjuncts.clear();
        conjuncts.add(new IsNullPredicateOperator(city));
        Assertions.assertEquals(Lists.newArrayList(4L), pruner.prune());

        // IS NOT NULL keeps all partitions with a non-NULL value, with or without the cast
        conjuncts.clear();
        conjuncts.add(new IsNullPredicateOperator(true, new CastOperator(IntegerType.INT, city)));
        Assertions.assertEquals(Lists.newArrayList(1L, 2L, 3L), pruner.prune());

        // the statistics drop a conjunct from the estimate of a LIST table only when it prunes, so the cast form,
        // alone or inside AND / OR, stays in the estimate
        ScalarOperator castIsNull = new IsNullPredicateOperator(new CastOperator(IntegerType.INT, city));
        ScalarOperator cityIsNull = new IsNullPredicateOperator(city);
        Assertions.assertFalse(ListPartitionPruner.canPruneWithConjunct(castIsNull));
        Assertions.assertFalse(ListPartitionPruner.canPruneWithConjunct(Utils.compoundOr(castIsNull, cityIsNull)));
        Assertions.assertFalse(ListPartitionPruner.canPruneWithConjunct(Utils.compoundAnd(castIsNull, cityIsNull)));
        Assertions.assertTrue(ListPartitionPruner.canPruneWithConjunct(cityIsNull));
        Assertions.assertTrue(ListPartitionPruner.canPruneWithConjunct(
                new IsNullPredicateOperator(true, new CastOperator(IntegerType.INT, city))));
    }

    @Test
    public void testUnconvertedPartitionKeepsPredicateForExecution() throws AnalysisException {
        // Partition 1 ('hello') cannot be converted to INT, so it is kept. Its rows have not been checked, so the
        // predicate must stay in noEvalConjuncts; external scans only evaluate those at runtime.
        stringColumn = new ColumnRefOperator(3, VarcharType.VARCHAR, "s", true);
        CastOperator castToInt = new CastOperator(IntegerType.INT, stringColumn);
        ScalarOperator eq = new BinaryPredicateOperator(BinaryType.EQ, castToInt, ConstantOperator.createInt(1));
        ScalarOperator in = new InPredicateOperator(castToInt, ConstantOperator.createInt(3),
                ConstantOperator.createInt(4));
        ScalarOperator plain = new BinaryPredicateOperator(BinaryType.EQ, stringColumn,
                ConstantOperator.createVarchar("3"));
        ScalarOperator and = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.AND, eq,
                new BinaryPredicateOperator(BinaryType.EQ, stringColumn, ConstantOperator.createVarchar("1")));
        ScalarOperator or = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR, eq, plain);

        Map<ScalarOperator, Set<Long>> expected = new LinkedHashMap<>();
        expected.put(eq, Set.of(1L, 2L));
        expected.put(in, Set.of(1L, 3L));
        expected.put(and, Set.of(2L));
        expected.put(or, Set.of(1L, 2L, 3L));
        for (Map.Entry<ScalarOperator, Set<Long>> entry : expected.entrySet()) {
            ListPartitionPruner pruner = uncastablePruner(entry.getKey());
            Assertions.assertEquals(entry.getValue(), new HashSet<>(pruner.prune()), entry.getKey().toString());
            Assertions.assertEquals(List.of(entry.getKey()), pruner.getNoEvalConjuncts(), entry.getKey().toString());
        }

        // Without a CAST every partition value is compared exactly; nothing is left for execution.
        ListPartitionPruner plainPruner = uncastablePruner(plain);
        Assertions.assertEquals(List.of(3L), plainPruner.prune());
        Assertions.assertTrue(plainPruner.getNoEvalConjuncts().isEmpty());
    }

    @Test
    public void testInexactPruningConjuncts() throws AnalysisException {
        // A conjunct that narrows the partitions but keeps some it could not decide is recorded as inexact: the kept
        // partitions hold a superset of its rows, so statistics counting them do not hold its row count.
        stringColumn = new ColumnRefOperator(3, VarcharType.VARCHAR, "s", true);
        CastOperator castToInt = new CastOperator(IntegerType.INT, stringColumn);
        ScalarOperator eq = new BinaryPredicateOperator(BinaryType.EQ, castToInt, ConstantOperator.createInt(1));
        ScalarOperator plain = new BinaryPredicateOperator(BinaryType.EQ, stringColumn,
                ConstantOperator.createVarchar("3"));
        ScalarOperator or = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR, eq, plain);
        for (ScalarOperator conjunct : List.of(eq, or)) {
            ListPartitionPruner pruner = uncastablePruner(conjunct);
            pruner.prune();
            Assertions.assertEquals(List.of(conjunct), pruner.getInexactPruningConjuncts(), conjunct.toString());
        }

        // an OR of two exact branches is exact
        ScalarOperator exactOr = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR, plain,
                new BinaryPredicateOperator(BinaryType.EQ, stringColumn, ConstantOperator.createVarchar("1")));
        ListPartitionPruner exactPruner = uncastablePruner(exactOr);
        Assertions.assertEquals(Set.of(2L, 3L), new HashSet<>(exactPruner.prune()));
        Assertions.assertTrue(exactPruner.getNoEvalConjuncts().isEmpty());
        Assertions.assertTrue(exactPruner.getInexactPruningConjuncts().isEmpty());

        // CAST(s AS INT) IS NOT NULL prunes only the NULL partitions, keeping 'hello' whose cast is NULL, so it is
        // inexact and stays for execution, alone or inside AND / OR
        ScalarOperator castIsNotNull = new IsNullPredicateOperator(true, castToInt);
        ScalarOperator castIsNotNullAnd = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.AND,
                castIsNotNull, new BinaryPredicateOperator(BinaryType.NE, stringColumn,
                ConstantOperator.createVarchar("1")));
        ScalarOperator castIsNotNullOr = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR,
                castIsNotNull, plain);
        for (ScalarOperator conjunct : List.of(castIsNotNull, castIsNotNullAnd, castIsNotNullOr)) {
            ListPartitionPruner notNullPruner = new ListPartitionPruner(
                    Map.of(stringColumn, uncastableValues()), Map.of(stringColumn, Set.of(4L)), List.of(conjunct),
                    null);
            List<Long> pruned = notNullPruner.prune();
            Assertions.assertNotNull(pruned, conjunct.toString());
            Assertions.assertFalse(pruned.contains(4L), conjunct.toString());
            Assertions.assertEquals(List.of(conjunct), notNullPruner.getInexactPruningConjuncts(), conjunct.toString());
            Assertions.assertEquals(List.of(conjunct), notNullPruner.getNoEvalConjuncts(), conjunct.toString());
        }
        // the bare column IS NOT NULL is exact
        ListPartitionPruner bareNotNullPruner = new ListPartitionPruner(
                Map.of(stringColumn, uncastableValues()), Map.of(stringColumn, Set.of(4L)),
                List.of(new IsNullPredicateOperator(true, stringColumn)), null);
        Assertions.assertEquals(Set.of(1L, 2L, 3L), new HashSet<>(bareNotNullPruner.prune()));
        Assertions.assertTrue(bareNotNullPruner.getNoEvalConjuncts().isEmpty());
        Assertions.assertTrue(bareNotNullPruner.getInexactPruningConjuncts().isEmpty());

        // a conjunct the pruner does not evaluate does not narrow the partitions
        ScalarOperator not = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.NOT, plain);
        ListPartitionPruner notPruner = uncastablePruner(not);
        Assertions.assertNull(notPruner.prune());
        Assertions.assertEquals(List.of(not), notPruner.getNoEvalConjuncts());
        Assertions.assertTrue(notPruner.getInexactPruningConjuncts().isEmpty());
    }

    @Test
    public void testKeptByExactConjuncts() throws AnalysisException {
        // Whether the exact conjuncts alone keep the selected partitions: an inexact conjunct or a range derived only
        // to prune blocks them only when it removed a partition they keep.
        stringColumn = new ColumnRefOperator(3, VarcharType.VARCHAR, "s", true);
        ScalarOperator castEq = new BinaryPredicateOperator(BinaryType.EQ,
                new CastOperator(IntegerType.INT, stringColumn), ConstantOperator.createInt(1));
        ScalarOperator eqOne = new BinaryPredicateOperator(BinaryType.EQ, stringColumn,
                ConstantOperator.createVarchar("1"));
        ScalarOperator eqThree = new BinaryPredicateOperator(BinaryType.EQ, stringColumn,
                ConstantOperator.createVarchar("3"));
        ScalarOperator exactOr = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR, eqOne,
                eqThree);

        // CAST(s AS INT) = 1 keeps 'hello' and '1'; with s = '1' it removes no partition s = '1' keeps
        ListPartitionPruner redundant = stringPruner(List.of(castEq, eqOne));
        Assertions.assertEquals(List.of(2L), redundant.prune());
        Assertions.assertEquals(List.of(castEq), redundant.getInexactPruningConjuncts());
        Assertions.assertTrue(redundant.isKeptByExactConjuncts());

        // alone it removes '3'
        ListPartitionPruner alone = stringPruner(List.of(castEq));
        Assertions.assertEquals(Set.of(1L, 2L), new HashSet<>(alone.prune()));
        Assertions.assertFalse(alone.isKeptByExactConjuncts());

        // with the OR of '1' and '3' it removes '3', whichever comes first
        for (List<ScalarOperator> conjuncts : List.of(List.of(castEq, exactOr), List.of(exactOr, castEq))) {
            ListPartitionPruner narrowing = stringPruner(conjuncts);
            Assertions.assertEquals(List.of(2L), narrowing.prune());
            Assertions.assertFalse(narrowing.isKeptByExactConjuncts(), conjuncts.toString());
        }

        // a range derived from the OR removes nothing the OR keeps, but one narrower than it does
        ScalarOperator derived = new InPredicateOperator(stringColumn, ConstantOperator.createVarchar("1"),
                ConstantOperator.createVarchar("3"));
        derived.setFromPredicateRangeDerive(true);
        ListPartitionPruner derivedPruner = stringPruner(List.of(exactOr, derived));
        Assertions.assertEquals(Set.of(2L, 3L), new HashSet<>(derivedPruner.prune()));
        Assertions.assertTrue(derivedPruner.isKeptByExactConjuncts());

        ScalarOperator narrower = new InPredicateOperator(stringColumn, ConstantOperator.createVarchar("1"));
        narrower.setFromPredicateRangeDerive(true);
        ListPartitionPruner narrowerPruner = stringPruner(List.of(exactOr, narrower));
        Assertions.assertEquals(List.of(2L), narrowerPruner.prune());
        Assertions.assertFalse(narrowerPruner.isKeptByExactConjuncts());
    }

    private ListPartitionPruner stringPruner(List<ScalarOperator> conjuncts) {
        return new ListPartitionPruner(Map.of(stringColumn, uncastableValues()), Map.of(stringColumn, Set.of()),
                new ArrayList<>(conjuncts), null);
    }

    private static ConcurrentNavigableMap<LiteralExpr, Set<Long>> uncastableValues() {
        ConcurrentNavigableMap<LiteralExpr, Set<Long>> values = new ConcurrentSkipListMap<>();
        values.put(new StringLiteral("hello"), Sets.newHashSet(1L));
        values.put(new StringLiteral("1"), Sets.newHashSet(2L));
        values.put(new StringLiteral("3"), Sets.newHashSet(3L));
        return values;
    }

    private ListPartitionPruner uncastablePruner(ScalarOperator predicate) {
        ConcurrentNavigableMap<LiteralExpr, Set<Long>> values = new ConcurrentSkipListMap<>();
        values.put(new StringLiteral("hello"), Sets.newHashSet(1L));
        values.put(new StringLiteral("1"), Sets.newHashSet(2L));
        values.put(new StringLiteral("3"), Sets.newHashSet(3L));
        return new ListPartitionPruner(Map.of(stringColumn, values), Map.of(stringColumn, Set.of()),
                List.of(predicate), null);
    }

    @Test
    public void testEmptyConjunctsOrPartitionColumns() throws AnalysisException {
        conjuncts.clear();
        Assertions.assertEquals(null, pruner.prune());
        columnToPartitionValuesMap.clear();
        columnToNullPartitions.clear();
        Assertions.assertEquals(null, pruner.prune());
    }

    @Test
    public void testBinaryPredicate() throws AnalysisException {
        // date_col = "2021-01-01"
        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.EQ, dateColumn,
                ConstantOperator.createDate(LocalDateTime.of(2021, 1, 1, 0, 0, 0))));
        Assertions.assertEquals(Lists.newArrayList(0L, 1L, 2L), pruner.prune());
        // date_col < "2021-01-02"
        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.LT, dateColumn,
                ConstantOperator.createDate(LocalDateTime.of(2021, 1, 2, 0, 0, 0))));
        Assertions.assertEquals(Lists.newArrayList(0L, 1L, 2L), pruner.prune());
        // date_col >= "2021-01-03" and date_col <= "2021-01-03"
        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.GE, dateColumn,
                ConstantOperator.createDate(LocalDateTime.of(2021, 1, 3, 0, 0, 0))));
        conjuncts.add(new BinaryPredicateOperator(BinaryType.LE, dateColumn,
                ConstantOperator.createDate(LocalDateTime.of(2021, 1, 3, 0, 0, 0))));
        Assertions.assertEquals(Lists.newArrayList(6L, 7L, 8L), pruner.prune());
        // date_col > "2021-01-03"
        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.GT, dateColumn,
                ConstantOperator.createDate(LocalDateTime.of(2021, 1, 3, 0, 0, 0))));
        Assertions.assertEquals(Lists.newArrayList(), pruner.prune());
        // date_col <= "2020-12-31"
        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.LE, dateColumn,
                ConstantOperator.createDate(LocalDateTime.of(2020, 12, 31, 0, 0, 0))));
        Assertions.assertEquals(Lists.newArrayList(), pruner.prune());

        // int_col = 0
        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.EQ, intColumn,
                ConstantOperator.createInt(0)));
        Assertions.assertEquals(Lists.newArrayList(0L, 3L, 6L), pruner.prune());
        // int_col >= 1
        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.GE, intColumn,
                ConstantOperator.createInt(1)));
        Assertions.assertEquals(Lists.newArrayList(1L, 2L, 4L, 5L, 7L, 8L), pruner.prune());
        // int_col < 0
        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.LT, intColumn,
                ConstantOperator.createInt(0)));
        Assertions.assertEquals(Lists.newArrayList(), pruner.prune());
        // int_col >= 4
        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.GE, intColumn,
                ConstantOperator.createInt(4)));
        Assertions.assertEquals(Lists.newArrayList(), pruner.prune());

        // date_col >= "2021-01-02" and int_col < 2
        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.GE, dateColumn,
                ConstantOperator.createDate(LocalDateTime.of(2021, 1, 2, 0, 0, 0))));
        conjuncts.add(new BinaryPredicateOperator(BinaryType.LT, intColumn,
                ConstantOperator.createInt(2)));
        Assertions.assertEquals(Lists.newArrayList(3L, 4L, 6L, 7L), pruner.prune());
    }

    @Test
    public void testExternalTableBinaryPredicate() throws AnalysisException {
        // string_col=2021-01-01   1
        // string_col=2021-01-02   2
        // string_col=2021-01-03   3
        // string_col=2021-01-04   4

        ColumnRefOperator stringColumn = new ColumnRefOperator(1, StringType.STRING, "string_col", true);

        // column -> partition values
        Map<ColumnRefOperator, ConcurrentNavigableMap<LiteralExpr, Set<Long>>> columnToPartitionValuesMap =
                Maps.newHashMap();
        ConcurrentNavigableMap<LiteralExpr, Set<Long>> stringPartitionValuesMap = new ConcurrentSkipListMap<>();
        columnToPartitionValuesMap.put(stringColumn, stringPartitionValuesMap);
        stringPartitionValuesMap.put(new StringLiteral("2021-01-01"), Sets.newHashSet(1L));
        stringPartitionValuesMap.put(new StringLiteral("2021-01-02"), Sets.newHashSet(2L));
        stringPartitionValuesMap.put(new StringLiteral("2021-01-03"), Sets.newHashSet(3L));
        stringPartitionValuesMap.put(new StringLiteral("2021-01-04"), Sets.newHashSet(4L));

        Map<ColumnRefOperator, Set<Long>> columnToNullPartitions = Maps.newHashMap();
        columnToNullPartitions.put(stringColumn, Sets.newHashSet(9L));

        List<ScalarOperator> conjuncts = Lists.newArrayList();
        ListPartitionPruner pruner =
                new ListPartitionPruner(columnToPartitionValuesMap, columnToNullPartitions, conjuncts, null);
        conjuncts.clear();
        conjuncts.add(
                new BinaryPredicateOperator(BinaryType.EQ, stringColumn, ConstantOperator.createVarchar("2021-01-02")));
        Assertions.assertEquals(Lists.newArrayList(2L), pruner.prune());

        conjuncts.clear();
        conjuncts.add(
                new BinaryPredicateOperator(BinaryType.GE, stringColumn, ConstantOperator.createVarchar("2021-01-02")));
        Assertions.assertEquals(Lists.newArrayList(2L, 3L, 4L), pruner.prune());

        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.LT, new CastOperator(DateType.DATE, stringColumn),
                ConstantOperator.createDate(LocalDateTime.of(2021, 1, 3, 0, 0, 0))));
        Assertions.assertEquals(Lists.newArrayList(1L, 2L), pruner.prune());

        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.GE, new CastOperator(DateType.DATE, stringColumn),
                ConstantOperator.createDate(LocalDateTime.of(2021, 1, 4, 0, 0, 0))));
        Assertions.assertEquals(Lists.newArrayList(4L), pruner.prune());

        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.EQ, new CastOperator(DateType.DATE, stringColumn),
                ConstantOperator.createDate(LocalDateTime.of(2021, 1, 1, 0, 0, 0))));
        Assertions.assertEquals(Lists.newArrayList(1L), pruner.prune());
    }

    @Test
    public void testExternalTableBinaryPredicate2() throws AnalysisException {
        // string_col=01   1
        // string_col=02   2
        // string_col=03   3
        // string_col=1   4
        // string_col=10   5
        // string_col=11   6
        // string_col=12   7
        // string_col=21   8

        ColumnRefOperator stringColumn = new ColumnRefOperator(1, StringType.STRING, "string_col", true);

        // column -> partition values
        Map<ColumnRefOperator, ConcurrentNavigableMap<LiteralExpr, Set<Long>>> columnToPartitionValuesMap =
                Maps.newConcurrentMap();
        ConcurrentNavigableMap<LiteralExpr, Set<Long>> stringPartitionValuesMap = new ConcurrentSkipListMap<>();
        columnToPartitionValuesMap.put(stringColumn, stringPartitionValuesMap);
        stringPartitionValuesMap.put(new StringLiteral("01"), Sets.newHashSet(1L));
        stringPartitionValuesMap.put(new StringLiteral("02"), Sets.newHashSet(2L));
        stringPartitionValuesMap.put(new StringLiteral("03"), Sets.newHashSet(3L));
        stringPartitionValuesMap.put(new StringLiteral("1"), Sets.newHashSet(4L));
        stringPartitionValuesMap.put(new StringLiteral("10"), Sets.newHashSet(5L));
        stringPartitionValuesMap.put(new StringLiteral("11"), Sets.newHashSet(6L));
        stringPartitionValuesMap.put(new StringLiteral("12"), Sets.newHashSet(7L));
        stringPartitionValuesMap.put(new StringLiteral("21"), Sets.newHashSet(8L));

        Map<ColumnRefOperator, Set<Long>> columnToNullPartitions = Maps.newHashMap();
        columnToNullPartitions.put(stringColumn, Sets.newHashSet(9L));

        List<ScalarOperator> conjuncts = Lists.newArrayList();
        ListPartitionPruner pruner =
                new ListPartitionPruner(columnToPartitionValuesMap, columnToNullPartitions, conjuncts, null);
        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.EQ, stringColumn, ConstantOperator.createVarchar("01")));
        Assertions.assertEquals(Lists.newArrayList(1L), pruner.prune());

        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.EQ, stringColumn, ConstantOperator.createVarchar("1")));
        Assertions.assertEquals(Lists.newArrayList(4L), pruner.prune());

        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.GE, stringColumn, ConstantOperator.createVarchar("03")));
        Assertions.assertEquals(Lists.newArrayList(3L, 4L, 5L, 6L, 7L, 8L), pruner.prune());

        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.LT, stringColumn, ConstantOperator.createVarchar("03")));
        Assertions.assertEquals(Lists.newArrayList(1L, 2L), pruner.prune());

        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.EQ, new CastOperator(IntegerType.INT, stringColumn),
                ConstantOperator.createInt(1)));
        Assertions.assertEquals(Lists.newArrayList(1L, 4L), pruner.prune());

        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.GT, new CastOperator(IntegerType.INT, stringColumn),
                ConstantOperator.createInt(3)));
        Assertions.assertEquals(Lists.newArrayList(5L, 6L, 7L, 8L), pruner.prune());

        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.LT, new CastOperator(IntegerType.INT, stringColumn),
                ConstantOperator.createInt(3)));
        Assertions.assertEquals(Lists.newArrayList(1L, 2L, 4L), pruner.prune());
    }

    @Test
    public void testExternalTableBinaryPredicate3() throws AnalysisException {
        // int_col=1   1
        // int_col=2   2
        // int_col=3   3
        // int_col=10   4
        // int_col=11   5
        // int_col=12   6
        // int_col=20   7
        // int_col=21   8

        ColumnRefOperator intColumn = new ColumnRefOperator(1, IntegerType.INT, "int_col", true);

        // column -> partition values
        Map<ColumnRefOperator, ConcurrentNavigableMap<LiteralExpr, Set<Long>>> columnToPartitionValuesMap =
                Maps.newHashMap();
        ConcurrentNavigableMap<LiteralExpr, Set<Long>> intPartitionValuesMap = new ConcurrentSkipListMap<>();
        columnToPartitionValuesMap.put(intColumn, intPartitionValuesMap);
        intPartitionValuesMap.put(new IntLiteral(1), Sets.newHashSet(1L));
        intPartitionValuesMap.put(new IntLiteral(2), Sets.newHashSet(2L));
        intPartitionValuesMap.put(new IntLiteral(3), Sets.newHashSet(3L));
        intPartitionValuesMap.put(new IntLiteral(10), Sets.newHashSet(4L));
        intPartitionValuesMap.put(new IntLiteral(11), Sets.newHashSet(5L));
        intPartitionValuesMap.put(new IntLiteral(12), Sets.newHashSet(6L));
        intPartitionValuesMap.put(new IntLiteral(20), Sets.newHashSet(7L));
        intPartitionValuesMap.put(new IntLiteral(21), Sets.newHashSet(8L));

        Map<ColumnRefOperator, Set<Long>> columnToNullPartitions = Maps.newHashMap();
        columnToNullPartitions.put(intColumn, Sets.newHashSet(9L));

        List<ScalarOperator> conjuncts = Lists.newArrayList();
        ListPartitionPruner pruner =
                new ListPartitionPruner(columnToPartitionValuesMap, columnToNullPartitions, conjuncts, null);
        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.EQ, intColumn, ConstantOperator.createInt(1)));
        Assertions.assertEquals(Lists.newArrayList(1L), pruner.prune());

        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.GE, intColumn, ConstantOperator.createInt(3)));
        Assertions.assertEquals(Lists.newArrayList(3L, 4L, 5L, 6L, 7L, 8L), pruner.prune());

        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.LT, intColumn, ConstantOperator.createInt(3)));
        Assertions.assertEquals(Lists.newArrayList(1L, 2L), pruner.prune());

        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.EQ, new CastOperator(StringType.STRING, intColumn),
                ConstantOperator.createVarchar("1")));
        Assertions.assertEquals(Lists.newArrayList(1L), pruner.prune());

        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.GT, new CastOperator(StringType.STRING, intColumn),
                ConstantOperator.createVarchar("3")));
        Assertions.assertEquals(Lists.newArrayList(), pruner.prune());

        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.LT, new CastOperator(StringType.STRING, intColumn),
                ConstantOperator.createVarchar("2")));
        Assertions.assertEquals(Lists.newArrayList(1L, 4L, 5L, 6L), pruner.prune());
    }

    @Test
    public void testExternalTableBinaryPredicate4() throws AnalysisException {
        // int_col=20210101   1
        // int_col=20210102   2
        // int_col=20210103   3
        // int_col=20210104   4

        ColumnRefOperator intColumn = new ColumnRefOperator(1, IntegerType.INT, "int_col", true);

        // column -> partition values
        Map<ColumnRefOperator, ConcurrentNavigableMap<LiteralExpr, Set<Long>>> columnToPartitionValuesMap =
                Maps.newHashMap();
        ConcurrentNavigableMap<LiteralExpr, Set<Long>> intPartitionValuesMap = new ConcurrentSkipListMap<>();
        columnToPartitionValuesMap.put(intColumn, intPartitionValuesMap);
        intPartitionValuesMap.put(new IntLiteral(20210101), Sets.newHashSet(1L));
        intPartitionValuesMap.put(new IntLiteral(20210102), Sets.newHashSet(2L));
        intPartitionValuesMap.put(new IntLiteral(20210103), Sets.newHashSet(3L));
        intPartitionValuesMap.put(new IntLiteral(20210104), Sets.newHashSet(4L));

        Map<ColumnRefOperator, Set<Long>> columnToNullPartitions = Maps.newHashMap();
        columnToNullPartitions.put(intColumn, Sets.newHashSet(9L));

        List<ScalarOperator> conjuncts = Lists.newArrayList();
        ListPartitionPruner pruner =
                new ListPartitionPruner(columnToPartitionValuesMap, columnToNullPartitions, conjuncts, null);

        conjuncts.clear();
        conjuncts.add(
                new BinaryPredicateOperator(BinaryType.EQ, intColumn,
                        new CastOperator(IntegerType.INT, ConstantOperator.createDate(
                                LocalDateTime.of(2021, 1, 2, 0, 0, 0)))));
        Assertions.assertEquals(Lists.newArrayList(2L), pruner.prune());

        conjuncts.clear();
        conjuncts.add(
                new BinaryPredicateOperator(BinaryType.GE, intColumn,
                        new CastOperator(IntegerType.INT, ConstantOperator.createDate(
                                LocalDateTime.of(2021, 1, 2, 0, 0, 0)))));
        Assertions.assertEquals(Lists.newArrayList(2L, 3L, 4L), pruner.prune());

        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.LT, intColumn,
                new CastOperator(IntegerType.INT, ConstantOperator.createDate(
                        LocalDateTime.of(2021, 1, 2, 0, 0, 0)))));
        Assertions.assertEquals(Lists.newArrayList(1L), pruner.prune());

        conjuncts.clear();
        conjuncts.add(
                new BinaryPredicateOperator(BinaryType.EQ, new CastOperator(FloatType.DOUBLE, intColumn),
                        new CastOperator(FloatType.DOUBLE, ConstantOperator.createDate(
                                LocalDateTime.of(2021, 1, 2, 0, 0, 0)))));
        Assertions.assertEquals(Lists.newArrayList(2L), pruner.prune());

        conjuncts.clear();
        conjuncts.add(
                new BinaryPredicateOperator(BinaryType.GE, new CastOperator(FloatType.DOUBLE, intColumn),
                        new CastOperator(FloatType.DOUBLE, ConstantOperator.createDate(
                                LocalDateTime.of(2021, 1, 2, 0, 0, 0)))));
        Assertions.assertEquals(Lists.newArrayList(2L, 3L, 4L), pruner.prune());

        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.LT, new CastOperator(FloatType.DOUBLE, intColumn),
                new CastOperator(FloatType.DOUBLE, ConstantOperator.createDate(
                        LocalDateTime.of(2021, 1, 2, 0, 0, 0)))));
        Assertions.assertEquals(Lists.newArrayList(1L), pruner.prune());
    }

    @Test
    public void testExternalTableBinaryPredicateWithException() throws AnalysisException {
        // string_col="01"   1
        // string_col="02"  2
        // string_col="03"   3

        ColumnRefOperator stringColumn = new ColumnRefOperator(1, StringType.STRING, "string_col", true);

        // column -> partition values
        Map<ColumnRefOperator, ConcurrentNavigableMap<LiteralExpr, Set<Long>>> columnToPartitionValuesMap =
                Maps.newConcurrentMap();
        ConcurrentNavigableMap<LiteralExpr, Set<Long>> stringPartitionValuesMap = new ConcurrentSkipListMap<>();
        columnToPartitionValuesMap.put(stringColumn, stringPartitionValuesMap);
        stringPartitionValuesMap.put(new StringLiteral("01"), Sets.newHashSet(1L));
        stringPartitionValuesMap.put(new StringLiteral("02"), Sets.newHashSet(2L));
        stringPartitionValuesMap.put(new StringLiteral("03"), Sets.newHashSet(3L));

        Map<ColumnRefOperator, Set<Long>> columnToNullPartitions = Maps.newHashMap();
        columnToNullPartitions.put(stringColumn, Sets.newHashSet(9L));

        List<ScalarOperator> conjuncts = Lists.newArrayList();
        ListPartitionPruner pruner =
                new ListPartitionPruner(columnToPartitionValuesMap, columnToNullPartitions, conjuncts, null);
        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.EQ, new CastOperator(IntegerType.INT, stringColumn),
                new CastOperator(IntegerType.INT, ConstantOperator.createVarchar("1.23"))));
        Assertions.assertNull(pruner.prune());
    }

    @Test
    public void testStringCastInPredicate() throws AnalysisException {
        // string_col="1"   1
        // string_col="2"  2
        // string_col="3"   3

        ColumnRefOperator stringColumn = new ColumnRefOperator(1, StringType.STRING, "string_col", true);

        // column -> partition values
        Map<ColumnRefOperator, ConcurrentNavigableMap<LiteralExpr, Set<Long>>> columnToPartitionValuesMap =
                Maps.newConcurrentMap();
        ConcurrentNavigableMap<LiteralExpr, Set<Long>> stringPartitionValuesMap = new ConcurrentSkipListMap<>();
        columnToPartitionValuesMap.put(stringColumn, stringPartitionValuesMap);
        stringPartitionValuesMap.put(new StringLiteral("1"), Sets.newHashSet(1L));
        stringPartitionValuesMap.put(new StringLiteral("2"), Sets.newHashSet(2L));
        stringPartitionValuesMap.put(new StringLiteral("3"), Sets.newHashSet(3L));

        Map<ColumnRefOperator, Set<Long>> columnToNullPartitions = Maps.newHashMap();
        columnToNullPartitions.put(stringColumn, Sets.newHashSet(9L));

        List<ScalarOperator> conjuncts = Lists.newArrayList();
        ListPartitionPruner pruner =
                new ListPartitionPruner(columnToPartitionValuesMap, columnToNullPartitions, conjuncts, null);
        conjuncts.clear();
        conjuncts.add(new InPredicateOperator(new CastOperator(IntegerType.INT, stringColumn),
                ConstantOperator.createInt(2),
                ConstantOperator.createInt(3)));
        Assertions.assertEquals(2, pruner.prune().size());
    }

    @Test
    public void testSpecifyPartition() throws AnalysisException {
        // 2 partition columns
        // int_col1=0/int_col2=10    0
        // int_col1=0/int_col2=11    1
        // int_col1=1/int_col2=10    2
        intColumn = new ColumnRefOperator(2, IntegerType.INT, "int_col", true);
        ColumnRefOperator intCol1 = new ColumnRefOperator(3, IntegerType.INT, "int_col1", true);
        ColumnRefOperator intCol2 = new ColumnRefOperator(4, IntegerType.INT, "int_col2", true);

        // column -> partition values
        columnToPartitionValuesMap = Maps.newHashMap();
        ConcurrentNavigableMap<LiteralExpr, Set<Long>> intPartitionValuesMap1 = new ConcurrentSkipListMap<>();
        columnToPartitionValuesMap.put(intCol1, intPartitionValuesMap1);
        intPartitionValuesMap1.put(new IntLiteral(0, IntegerType.INT), Sets.newHashSet(0L, 1L));
        intPartitionValuesMap1.put(new IntLiteral(1, IntegerType.INT), Sets.newHashSet(2L));
        ConcurrentNavigableMap<LiteralExpr, Set<Long>> intPartitionValuesMap2 = new ConcurrentSkipListMap<>();
        columnToPartitionValuesMap.put(intCol2, intPartitionValuesMap2);
        intPartitionValuesMap2.put(new IntLiteral(10, IntegerType.INT), Sets.newHashSet(0L, 2L));
        intPartitionValuesMap2.put(new IntLiteral(11, IntegerType.INT), Sets.newHashSet(1L));

        // column -> null partitions
        columnToNullPartitions = Maps.newHashMap();
        columnToNullPartitions.put(intCol1, Sets.newHashSet());
        columnToNullPartitions.put(intCol2, Sets.newHashSet());

        List<Long> specifyPartition = Lists.newArrayList(2L);
        conjuncts = Lists.newArrayList();
        pruner = new ListPartitionPruner(columnToPartitionValuesMap, columnToNullPartitions, conjuncts,
                specifyPartition);
        List<Long> prune = pruner.prune();
        Assertions.assertNotNull(prune);
        Assertions.assertEquals(prune.get(0), (Long) 2L);
    }

    @Test
    public void testComplexBinaryPredicate() throws AnalysisException {
        // 2 partition columns
        // int_col1=0/int_col2=10    0
        // int_col1=0/int_col2=11    1
        // int_col1=1/int_col2=10    2
        intColumn = new ColumnRefOperator(2, IntegerType.INT, "int_col", true);
        ColumnRefOperator intCol1 = new ColumnRefOperator(3, IntegerType.INT, "int_col1", true);
        ColumnRefOperator intCol2 = new ColumnRefOperator(4, IntegerType.INT, "int_col2", true);
        ColumnRefOperator intColNotPart = new ColumnRefOperator(5, IntegerType.INT, "int_col_not_part", true);

        // column -> partition values
        columnToPartitionValuesMap = Maps.newHashMap();
        ConcurrentNavigableMap<LiteralExpr, Set<Long>> intPartitionValuesMap1 = new ConcurrentSkipListMap<>();
        columnToPartitionValuesMap.put(intCol1, intPartitionValuesMap1);
        intPartitionValuesMap1.put(new IntLiteral(0, IntegerType.INT), Sets.newHashSet(0L, 1L));
        intPartitionValuesMap1.put(new IntLiteral(1, IntegerType.INT), Sets.newHashSet(2L));
        ConcurrentNavigableMap<LiteralExpr, Set<Long>> intPartitionValuesMap2 = new ConcurrentSkipListMap<>();
        columnToPartitionValuesMap.put(intCol2, intPartitionValuesMap2);
        intPartitionValuesMap2.put(new IntLiteral(10, IntegerType.INT), Sets.newHashSet(0L, 2L));
        intPartitionValuesMap2.put(new IntLiteral(11, IntegerType.INT), Sets.newHashSet(1L));

        // column -> null partitions
        columnToNullPartitions = Maps.newHashMap();
        columnToNullPartitions.put(intCol1, Sets.newHashSet());
        columnToNullPartitions.put(intCol2, Sets.newHashSet());

        conjuncts = Lists.newArrayList();
        pruner = new ListPartitionPruner(columnToPartitionValuesMap, columnToNullPartitions, conjuncts, null);

        // int_col1 + int_col2 = 10
        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(
                BinaryType.EQ,
                new CallOperator("add", IntegerType.BIGINT, Lists.newArrayList(intCol1, intCol2)),
                ConstantOperator.createInt(10)));
        Assertions.assertEquals(null, pruner.prune());
        // check not eval conjuncts
        List<ScalarOperator> notEvalConjuncts = pruner.getNoEvalConjuncts();
        Assertions.assertEquals(1, notEvalConjuncts.size());
        Assertions.assertEquals(conjuncts.get(0), notEvalConjuncts.get(0));

        // int_col2 + 1 = 11
        conjuncts.clear();
        notEvalConjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(
                BinaryType.EQ,
                new CallOperator("add", IntegerType.BIGINT, Lists.newArrayList(intCol2, ConstantOperator.createInt(1))),
                ConstantOperator.createInt(11)));
        Assertions.assertEquals(null, pruner.prune());
        // check not eval conjuncts
        notEvalConjuncts = pruner.getNoEvalConjuncts();
        Assertions.assertEquals(1, notEvalConjuncts.size());
        Assertions.assertEquals(conjuncts.get(0), notEvalConjuncts.get(0));

        // int_col2 = 10 and int_col_not_part = 0
        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.EQ,
                Lists.newArrayList(intCol2, ConstantOperator.createInt(10))));
        conjuncts.add(new BinaryPredicateOperator(BinaryType.EQ, intColNotPart,
                ConstantOperator.createInt(0)));
        Assertions.assertEquals(Lists.newArrayList(0L, 2L), pruner.prune());
    }

    @Test
    public void testInPredicate() throws AnalysisException {
        // date_col in ("2021-01-01")
        conjuncts.clear();
        conjuncts.add(new InPredicateOperator(dateColumn,
                ConstantOperator.createDate(LocalDateTime.of(2021, 1, 1, 0, 0, 0))));
        Assertions.assertEquals(Lists.newArrayList(0L, 1L, 2L), pruner.prune());
        // date_col in ("2021-01-02", "2021-01-03")
        conjuncts.clear();
        conjuncts.add(new InPredicateOperator(dateColumn,
                ConstantOperator.createDate(LocalDateTime.of(2021, 1, 2, 0, 0, 0)),
                ConstantOperator.createDate(LocalDateTime.of(2021, 1, 3, 0, 0, 0))));
        Assertions.assertEquals(Lists.newArrayList(3L, 4L, 5L, 6L, 7L, 8L), pruner.prune());
        // date_col in ("2021-01-03", "2021-01-04")
        conjuncts.clear();
        conjuncts.add(new InPredicateOperator(false, Lists.newArrayList(dateColumn,
                ConstantOperator.createDate(LocalDateTime.of(2021, 1, 3, 0, 0, 0)),
                ConstantOperator.createDate(LocalDateTime.of(2021, 1, 4, 0, 0, 0)))));
        Assertions.assertEquals(Lists.newArrayList(6L, 7L, 8L), pruner.prune());
        // date_col in ("2021-01-04")
        conjuncts.clear();
        conjuncts.add(new InPredicateOperator(false, Lists.newArrayList(dateColumn,
                ConstantOperator.createDate(LocalDateTime.of(2021, 1, 4, 0, 0, 0)))));
        Assertions.assertEquals(Lists.newArrayList(), pruner.prune());

        // int_col in (0)
        conjuncts.clear();
        conjuncts.add(new InPredicateOperator(false, Lists.newArrayList(intColumn, ConstantOperator.createInt(0))));
        Assertions.assertEquals(Lists.newArrayList(0L, 3L, 6L), pruner.prune());
        // int_col in (1, 2)
        conjuncts.clear();
        conjuncts.add(new InPredicateOperator(false,
                Lists.newArrayList(intColumn, ConstantOperator.createInt(1), ConstantOperator.createInt(2))));
        Assertions.assertEquals(Lists.newArrayList(1L, 2L, 4L, 5L, 7L, 8L), pruner.prune());
        // int_col not in (1, 2)
        conjuncts.clear();
        conjuncts.add(new InPredicateOperator(true,
                Lists.newArrayList(intColumn, ConstantOperator.createInt(1), ConstantOperator.createInt(2))));
        Assertions.assertEquals(Lists.newArrayList(0L, 3L, 6L), pruner.prune());
    }

    @Test
    public void testNullRejectingPredicatesKeepMixedNullPartition() throws AnalysisException {
        // city=beijing,null   0   (multi-value partition that merely contains NULL)
        // city=shanghai       1
        // city=null           2   (NULL-only partition)
        ColumnRefOperator city = new ColumnRefOperator(1, VarcharType.VARCHAR, "city", true);
        ConcurrentNavigableMap<LiteralExpr, Set<Long>> cityValues = new ConcurrentSkipListMap<>();
        cityValues.put(new StringLiteral("beijing"), Sets.newHashSet(0L));
        cityValues.put(new StringLiteral("shanghai"), Sets.newHashSet(1L));
        Map<ColumnRefOperator, ConcurrentNavigableMap<LiteralExpr, Set<Long>>> valuesMap = Maps.newHashMap();
        valuesMap.put(city, cityValues);
        Map<ColumnRefOperator, Set<Long>> nullPartitions = Maps.newHashMap();
        nullPartitions.put(city, Sets.newHashSet(0L, 2L));
        ListPartitionInfo listPartitionInfo = new ListPartitionInfo();
        listPartitionInfo.setValues(0L, Lists.newArrayList("beijing", "NULL"));
        listPartitionInfo.setValues(1L, Lists.newArrayList("shanghai"));
        listPartitionInfo.setValues(2L, Lists.newArrayList("NULL"));
        List<ScalarOperator> predicates = Lists.newArrayList();
        ListPartitionPruner mixedPruner =
                new ListPartitionPruner(valuesMap, nullPartitions, predicates, null, listPartitionInfo);

        // city is not null: only the NULL-only partition can go, the mixed one still holds beijing rows.
        predicates.add(new IsNullPredicateOperator(true, city));
        Assertions.assertEquals(Lists.newArrayList(0L, 1L), sorted(mixedPruner.prune()));

        // city is null: both partitions holding NULL stay.
        predicates.clear();
        predicates.add(new IsNullPredicateOperator(false, city));
        Assertions.assertEquals(Lists.newArrayList(0L, 2L), sorted(mixedPruner.prune()));

        // city != 'shanghai': drops the single-value shanghai partition and the NULL-only one.
        predicates.clear();
        predicates.add(new BinaryPredicateOperator(BinaryType.NE, city, ConstantOperator.createVarchar("shanghai")));
        Assertions.assertEquals(Lists.newArrayList(0L), sorted(mixedPruner.prune()));

        // city not in ('shanghai'): same shape as !=.
        predicates.clear();
        predicates.add(new InPredicateOperator(true, city, ConstantOperator.createVarchar("shanghai")));
        Assertions.assertEquals(Lists.newArrayList(0L), sorted(mixedPruner.prune()));
    }

    private static List<Long> sorted(List<Long> partitions) {
        List<Long> copy = Lists.newArrayList(partitions);
        copy.sort(null);
        return copy;
    }

    @Test
    public void testIsNullPredicate() throws AnalysisException {
        List<Long> notNullPartitions = Lists.newArrayList(0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L);

        // date_col is null
        conjuncts.clear();
        conjuncts.add(new IsNullPredicateOperator(false, dateColumn));
        Assertions.assertEquals(Lists.newArrayList(9L), pruner.prune());

        // date_col is not null
        conjuncts.clear();
        conjuncts.add(new IsNullPredicateOperator(true, dateColumn));
        Assertions.assertEquals(notNullPartitions, pruner.prune());

        // int_col is null
        conjuncts.clear();
        conjuncts.add(new IsNullPredicateOperator(false, intColumn));
        Assertions.assertEquals(Lists.newArrayList(9L), pruner.prune());

        // int_col is not null
        conjuncts.clear();
        conjuncts.add(new IsNullPredicateOperator(true, intColumn));
        Assertions.assertEquals(notNullPartitions, pruner.prune());
    }

    @Test
    public void testCompoundPredicate() throws AnalysisException {
        // date_col = "2021-01-01" or int_col = 2
        conjuncts.clear();
        conjuncts.add(new CompoundPredicateOperator(
                CompoundPredicateOperator.CompoundType.OR,
                new BinaryPredicateOperator(BinaryType.EQ, dateColumn,
                        ConstantOperator.createDate(LocalDateTime.of(2021, 1, 1, 0, 0, 0))),
                new BinaryPredicateOperator(BinaryType.EQ, intColumn,
                        ConstantOperator.createInt(2))));
        Assertions.assertEquals(Lists.newArrayList(0L, 1L, 2L, 5L, 8L), pruner.prune());

        // date_col > "2021-01-02" or int_col is null
        conjuncts.clear();
        conjuncts.add(new CompoundPredicateOperator(
                CompoundPredicateOperator.CompoundType.OR,
                new BinaryPredicateOperator(BinaryType.GT, dateColumn,
                        ConstantOperator.createDate(LocalDateTime.of(2021, 1, 2, 0, 0, 0))),
                new IsNullPredicateOperator(false, intColumn)));
        Assertions.assertEquals(Lists.newArrayList(6L, 7L, 8L, 9L), pruner.prune());

        // date_col < "2021-01-02" or (int_col is null or int_col in (0))
        conjuncts.clear();
        conjuncts.add(new CompoundPredicateOperator(
                CompoundPredicateOperator.CompoundType.OR,
                new BinaryPredicateOperator(BinaryType.LT, dateColumn,
                        ConstantOperator.createDate(LocalDateTime.of(2021, 1, 2, 0, 0, 0))),
                new CompoundPredicateOperator(
                        CompoundPredicateOperator.CompoundType.OR,
                        new IsNullPredicateOperator(false, intColumn),
                        new InPredicateOperator(false, Lists.newArrayList(intColumn, ConstantOperator.createInt(0)))
                )));
        Assertions.assertEquals(Lists.newArrayList(0L, 1L, 2L, 3L, 6L, 9L), pruner.prune());

        // date_col != "2021-01-02" and int_col is not null
        conjuncts.clear();
        conjuncts.add(new CompoundPredicateOperator(
                CompoundPredicateOperator.CompoundType.AND,
                new BinaryPredicateOperator(BinaryType.NE, dateColumn,
                        ConstantOperator.createDate(LocalDateTime.of(2021, 1, 2, 0, 0, 0))),
                new IsNullPredicateOperator(true, intColumn)));
        Assertions.assertEquals(Lists.newArrayList(0L, 1L, 2L, 6L, 7L, 8L), pruner.prune());
    }

    @Test
    public void testGetEffectivePartitionPredicate() {
        Column dateCol = new Column("date_col", DateType.DATE);
        Column intCol = new Column("int_col", IntegerType.INT);

        Map<Column, ColumnRefOperator> columnMetaToColRefMap = Maps.newHashMap();
        columnMetaToColRefMap.put(dateCol, dateColumn);
        columnMetaToColRefMap.put(intCol, intColumn);

        LogicalHiveScanOperator scanOperator = new LogicalHiveScanOperator(new HiveTable(), Maps.newHashMap(),
                columnMetaToColRefMap, Operator.DEFAULT_LIMIT, null);

        conjuncts.clear();
        conjuncts.add(new CompoundPredicateOperator(
                CompoundPredicateOperator.CompoundType.AND,
                new BinaryPredicateOperator(BinaryType.NE, dateColumn,
                        ConstantOperator.createDate(LocalDateTime.of(2021, 1, 2, 0, 0, 0))),
                new IsNullPredicateOperator(true, intColumn)));

        List<Optional<ScalarOperator>> result = OptExternalPartitionPruner.getEffectivePartitionPredicate(scanOperator,
                ImmutableList.of(dateCol, intCol), Utils.compoundAnd(conjuncts));
        Assertions.assertEquals(2, result.size());
    }

    @Test
    public void testCastTypePredicate() throws AnalysisException {
        // date_col = "2021-01-01"
        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.EQ,
                new CastOperator(DateType.DATETIME, dateColumn),
                ConstantOperator.createDatetime(LocalDateTime.of(2021, 1, 1, 0, 0, 0))));
        Assertions.assertEquals(Lists.newArrayList(0L, 1L, 2L), pruner.prune());
        // date_col < "2021-01-02"
        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.LT,
                new CastOperator(DateType.DATETIME, dateColumn),
                ConstantOperator.createDatetime(LocalDateTime.of(2021, 1, 2, 0, 0, 0))));
        Assertions.assertEquals(Lists.newArrayList(0L, 1L, 2L), pruner.prune());
        // date_col >= "2021-01-03" and date_col <= "2021-01-03"
        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.GE,
                new CastOperator(DateType.DATETIME, dateColumn),
                ConstantOperator.createDatetime(LocalDateTime.of(2021, 1, 3, 0, 0, 0))));
        conjuncts.add(new BinaryPredicateOperator(BinaryType.LE,
                new CastOperator(DateType.DATETIME, dateColumn),
                ConstantOperator.createDatetime(LocalDateTime.of(2021, 1, 3, 0, 0, 0))));
        Assertions.assertEquals(Lists.newArrayList(6L, 7L, 8L), pruner.prune());
        // date_col > "2021-01-03"
        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.GT,
                new CastOperator(DateType.DATETIME, dateColumn),
                ConstantOperator.createDatetime(LocalDateTime.of(2021, 1, 3, 0, 0, 0))));
        Assertions.assertEquals(Lists.newArrayList(), pruner.prune());
        // date_col <= "2020-12-31"
        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.LE,
                new CastOperator(DateType.DATETIME, dateColumn),
                ConstantOperator.createDatetime(LocalDateTime.of(2020, 12, 31, 0, 0, 0))));
        Assertions.assertEquals(Lists.newArrayList(), pruner.prune());

        conjuncts.clear();
        conjuncts.add(new InPredicateOperator(new CastOperator(DateType.DATETIME, dateColumn),
                ConstantOperator.createDatetime(LocalDateTime.of(2021, 1, 1, 0, 0, 0))));
        Assertions.assertEquals(Lists.newArrayList(0L, 1L, 2L), pruner.prune());
        // date_col in ("2021-01-02", "2021-01-03")
        conjuncts.clear();
        conjuncts.add(new InPredicateOperator(new CastOperator(DateType.DATETIME, dateColumn),
                ConstantOperator.createDatetime(LocalDateTime.of(2021, 1, 2, 0, 0, 0)),
                ConstantOperator.createDatetime(LocalDateTime.of(2021, 1, 3, 0, 0, 0))));
        Assertions.assertEquals(Lists.newArrayList(3L, 4L, 5L, 6L, 7L, 8L), pruner.prune());
        // date_col in ("2021-01-03", "2021-01-04")
        conjuncts.clear();
        conjuncts.add(new InPredicateOperator(false, Lists.newArrayList(new CastOperator(DateType.DATETIME, dateColumn),
                ConstantOperator.createDatetime(LocalDateTime.of(2021, 1, 3, 0, 0, 0)),
                ConstantOperator.createDatetime(LocalDateTime.of(2021, 1, 4, 0, 0, 0)))));
        Assertions.assertEquals(Lists.newArrayList(6L, 7L, 8L), pruner.prune());
        // date_col in ("2021-01-04")
        conjuncts.clear();
        conjuncts.add(new InPredicateOperator(false, Lists.newArrayList(new CastOperator(DateType.DATETIME, dateColumn),
                ConstantOperator.createDatetime(LocalDateTime.of(2021, 1, 4, 0, 0, 0)))));
        Assertions.assertEquals(Lists.newArrayList(), pruner.prune());

    }

    @Test
    public void testBinaryPredicateWithEmptyPartition() throws AnalysisException {
        ColumnRefOperator operator = new ColumnRefOperator(5, VarcharType.VARCHAR, "ds", true);
        columnToPartitionValuesMap = Maps.newHashMap();
        columnToPartitionValuesMap.put(operator, new ConcurrentSkipListMap<>());
        columnToNullPartitions = new HashMap<>();
        columnToNullPartitions.put(operator, new HashSet<>());
        conjuncts = Lists.newArrayList();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.GT, intColumn,
                ConstantOperator.createInt(1000)));
        pruner = new ListPartitionPruner(columnToPartitionValuesMap, columnToNullPartitions, conjuncts, null);
        Assertions.assertNull(pruner.prune());
    }

    @Test
    public void testInPredicateWithEmptyPartition() throws AnalysisException {
        ColumnRefOperator operator = new ColumnRefOperator(5, VarcharType.VARCHAR, "ds", true);
        columnToPartitionValuesMap = Maps.newHashMap();
        columnToPartitionValuesMap.put(operator, new ConcurrentSkipListMap<>());
        columnToNullPartitions = new HashMap<>();
        columnToNullPartitions.put(operator, new HashSet<>());
        conjuncts = Lists.newArrayList();
        conjuncts.add(new InPredicateOperator(false,
                Lists.newArrayList(intColumn, ConstantOperator.createInt(1000), ConstantOperator.createInt(2000))));
        pruner = new ListPartitionPruner(columnToPartitionValuesMap, columnToNullPartitions, conjuncts, null);
        Assertions.assertNull(pruner.prune());
    }

    @Test
    public void testNormalizePartitionValueMapForHiveDecimalKeys() {
        // Partition column has DECIMAL(10, 2) type while Hive metastore still reports raw literal strings.
        ColumnRefOperator decimalColumnRef =
                new ColumnRefOperator(6, TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL64, 10, 2),
                        "decimal_col", true);
        DecimalLiteral literalOne = new DecimalLiteral("1.234");
        literalOne.setType(decimalColumnRef.getType());
        DecimalLiteral literalTwo = new DecimalLiteral("1.555");
        literalTwo.setType(decimalColumnRef.getType());
        ConcurrentNavigableMap<LiteralExpr, Set<Long>> decimalPartitionValues = new ConcurrentSkipListMap<>();
        decimalPartitionValues.put(literalOne, Sets.newHashSet(1L));
        decimalPartitionValues.put(literalTwo, Sets.newHashSet(2L));
        Map<ColumnRefOperator, ConcurrentNavigableMap<LiteralExpr, Set<Long>>> columnToPartitions = Maps.newHashMap();
        columnToPartitions.put(decimalColumnRef, decimalPartitionValues);
        Map<ColumnRefOperator, Set<Long>> columnToNulls = Maps.newHashMap();
        columnToNulls.put(decimalColumnRef, Sets.newHashSet());
        ListPartitionPruner decimalPruner =
                new ListPartitionPruner(columnToPartitions, columnToNulls, Lists.newArrayList(), null);
        Column decimalColumnMeta = new Column("decimal_col", decimalColumnRef.getType());
        Map<ColumnRefOperator, Column> colRefToColumn = Maps.newHashMap();
        colRefToColumn.put(decimalColumnRef, decimalColumnMeta);
        Map<Column, ColumnRefOperator> columnMetaToColRef = Maps.newHashMap();
        columnMetaToColRef.put(decimalColumnMeta, decimalColumnRef);
        LogicalHiveScanOperator scanOperator = new LogicalHiveScanOperator(new HiveTable(),
                colRefToColumn, columnMetaToColRef, Operator.DEFAULT_LIMIT, null);
        decimalPruner.setScanOperator(scanOperator);
        ConcurrentNavigableMap<LiteralExpr, Set<Long>> normalized =
                decimalPruner.normalizePartitionValueMap(decimalPartitionValues);
        Assertions.assertEquals(2, normalized.size());
        LiteralExpr normalizedKey = normalized.firstKey();
        Assertions.assertEquals("1.23", normalizedKey.getStringValue());
        Assertions.assertEquals("1.56", normalized.lastKey().getStringValue());
        Assertions.assertEquals(Sets.newHashSet(1L), normalized.get(normalizedKey));
        Assertions.assertEquals(Sets.newHashSet(2L), normalized.get(normalized.lastKey()));
    }

    @Test
    public void testHiveNonDecimalPartitionValuesAreNotCopied() throws AnalysisException {
        ColumnRefOperator hourKey = new ColumnRefOperator(7, VarcharType.VARCHAR, "hour_key", true);
        ConcurrentNavigableMap<LiteralExpr, Set<Long>> values = new ConcurrentSkipListMap<>();
        for (long i = 0; i < 5; i++) {
            values.put(new StringLiteral("2025-01-11 0" + i + ":00:00"), Sets.newHashSet(i));
        }
        Column column = new Column("hour_key", hourKey.getType());
        LogicalHiveScanOperator scanOperator = new LogicalHiveScanOperator(new HiveTable(),
                Map.of(hourKey, column), Map.of(column, hourKey), Operator.DEFAULT_LIMIT, null);
        ScalarOperator lower = new BinaryPredicateOperator(BinaryType.GE, hourKey,
                ConstantOperator.createVarchar("2025-01-11 01:00:00"));
        ScalarOperator upper = new BinaryPredicateOperator(BinaryType.LE, hourKey,
                ConstantOperator.createVarchar("2025-01-11 03:00:00"));
        ScalarOperator in = new InPredicateOperator(false, hourKey,
                ConstantOperator.createVarchar("2025-01-11 02:00:00"),
                ConstantOperator.createVarchar("2025-01-11 04:00:00"));
        ListPartitionPruner hivePruner = new ListPartitionPruner(Map.of(hourKey, values), Map.of(hourKey, Set.of()),
                Lists.newArrayList(lower, upper, in), null);
        hivePruner.setScanOperator(scanOperator);

        Assertions.assertSame(values, hivePruner.normalizePartitionValueMap(values));
        ConcurrentNavigableMap<LiteralExpr, Set<Long>> empty = new ConcurrentSkipListMap<>();
        Assertions.assertSame(empty, hivePruner.normalizePartitionValueMap(empty));

        Assertions.assertEquals(List.of(2L), hivePruner.prune());
        // the pruning reads the shared map and does not change it
        Assertions.assertEquals(5, values.size());
        values.values().forEach(partitions -> Assertions.assertEquals(1, partitions.size()));
    }

    private static CallOperator fn(String name, Type returnType, ScalarOperator... args) {
        Type[] argTypes = Arrays.stream(args).map(ScalarOperator::getType).toArray(Type[]::new);
        Function function = ExprUtils.getBuiltinFunction(name, argTypes, Function.CompareMode.IS_IDENTICAL);
        Assertions.assertNotNull(function, name);
        return new CallOperator(name, returnType, Lists.newArrayList(args), function);
    }

    @Test
    public void testPartitionExpressionPruning() throws AnalysisException {
        // int_col + 1 = 2: the value maps cannot evaluate it, the expression pruning folds it per partition value
        ScalarOperator addOne = new BinaryPredicateOperator(BinaryType.EQ,
                fn("add", IntegerType.BIGINT, new CastOperator(IntegerType.BIGINT, intColumn),
                        ConstantOperator.createBigint(1)),
                ConstantOperator.createBigint(2));
        conjuncts.add(addOne);
        Assertions.assertNull(pruner.prune());
        Assertions.assertEquals(List.of(addOne), pruner.getNoEvalConjuncts());

        pruner = new ListPartitionPruner(columnToPartitionValuesMap, columnToNullPartitions, conjuncts, null, null);
        pruner.enablePartitionExpressionPruning();
        // NULL + 1 = 2 is NULL, so the NULL partition 9 is pruned too; the conjunct still goes to the scan
        Assertions.assertEquals(Sets.newHashSet(1L, 4L, 7L), new HashSet<>(pruner.prune()));
        Assertions.assertEquals(List.of(addOne), pruner.getNoEvalConjuncts());
        Assertions.assertEquals(List.of(addOne), pruner.getFullyAppliedExpressionConjuncts());

        // coalesce does not propagate NULL: the NULL partition 9 is kept, undecided
        Function coalesceFn = ExprUtils.getBuiltinFunction("coalesce", new Type[] {IntegerType.INT},
                Function.CompareMode.IS_NONSTRICT_SUPERTYPE_OF);
        Assertions.assertNotNull(coalesceFn);
        ScalarOperator coalesce = new BinaryPredicateOperator(BinaryType.EQ,
                fn("add", IntegerType.BIGINT, new CastOperator(IntegerType.BIGINT,
                        new CallOperator("coalesce", IntegerType.INT,
                                Lists.newArrayList(intColumn, ConstantOperator.createInt(5)), coalesceFn)),
                        ConstantOperator.createBigint(1)),
                ConstantOperator.createBigint(2));
        conjuncts.clear();
        conjuncts.add(coalesce);
        pruner = new ListPartitionPruner(columnToPartitionValuesMap, columnToNullPartitions, conjuncts, null, null);
        pruner.enablePartitionExpressionPruning();
        Assertions.assertEquals(Sets.newHashSet(1L, 4L, 7L, 9L), new HashSet<>(pruner.prune()));
        Assertions.assertTrue(pruner.getFullyAppliedExpressionConjuncts().isEmpty());

        // two partition columns: int_col = day(date_col) - 1, and intersected with a value-map conjunct
        ScalarOperator twoColumns = new BinaryPredicateOperator(BinaryType.EQ,
                new CastOperator(IntegerType.BIGINT, intColumn),
                fn("subtract", IntegerType.BIGINT,
                        new CastOperator(IntegerType.BIGINT, fn("day", IntegerType.TINYINT, dateColumn)),
                        ConstantOperator.createBigint(1)));
        ScalarOperator dateGe = new BinaryPredicateOperator(BinaryType.GE, dateColumn,
                ConstantOperator.createDate(LocalDateTime.of(2021, 1, 2, 0, 0)));
        conjuncts.clear();
        conjuncts.add(twoColumns);
        conjuncts.add(dateGe);
        pruner = new ListPartitionPruner(columnToPartitionValuesMap, columnToNullPartitions, conjuncts, null, null);
        pruner.enablePartitionExpressionPruning();
        // (2021-01-01, 0) = 0, (2021-01-02, 1) = 4, (2021-01-03, 2) = 8; date_col >= 2021-01-02 drops 0 and 9
        Assertions.assertEquals(Sets.newHashSet(4L, 8L), new HashSet<>(pruner.prune()));
        Assertions.assertEquals(List.of(twoColumns), pruner.getNoEvalConjuncts());
        // every candidate folded to a definite result: the kept partitions hold exactly the conjunct's rows
        Assertions.assertEquals(List.of(twoColumns), pruner.getFullyAppliedExpressionConjuncts());

        // a value that does not bind to the column type keeps its partition
        ColumnRefOperator city = new ColumnRefOperator(3, IntegerType.INT, "city", true);
        ConcurrentNavigableMap<LiteralExpr, Set<Long>> values = new ConcurrentSkipListMap<>();
        values.put(new StringLiteral("1"), Sets.newHashSet(1L));
        values.put(new StringLiteral("2"), Sets.newHashSet(2L));
        values.put(new StringLiteral("bj"), Sets.newHashSet(3L));
        ScalarOperator cityPlusOne = new BinaryPredicateOperator(BinaryType.EQ,
                fn("add", IntegerType.BIGINT, new CastOperator(IntegerType.BIGINT, city),
                        ConstantOperator.createBigint(1)),
                ConstantOperator.createBigint(2));
        ListPartitionPruner cityPruner = new ListPartitionPruner(Map.of(city, values), Map.of(city, Set.of()),
                Lists.newArrayList(cityPlusOne), null);
        cityPruner.enablePartitionExpressionPruning();
        Assertions.assertEquals(Sets.newHashSet(1L, 3L), new HashSet<>(cityPruner.prune()));
        Assertions.assertTrue(cityPruner.getFullyAppliedExpressionConjuncts().isEmpty());

        // the expression is folded only over the partitions the value maps kept: none here
        ScalarOperator dateGeFuture = new BinaryPredicateOperator(BinaryType.GE, dateColumn,
                ConstantOperator.createDate(LocalDateTime.of(2030, 1, 1, 0, 0)));
        conjuncts.clear();
        conjuncts.add(addOne);
        conjuncts.add(dateGeFuture);
        pruner = new ListPartitionPruner(columnToPartitionValuesMap, columnToNullPartitions, conjuncts, null, null);
        pruner.enablePartitionExpressionPruning();
        Assertions.assertTrue(pruner.prune().isEmpty());
        Assertions.assertEquals(List.of(addOne), pruner.getNoEvalConjuncts());

        // a function whose folding may differ from the backend prunes nothing
        ScalarOperator regex = new BinaryPredicateOperator(BinaryType.EQ,
                fn("regexp_replace", VarcharType.VARCHAR, new CastOperator(VarcharType.VARCHAR, intColumn),
                        ConstantOperator.createVarchar("1|10"), ConstantOperator.createVarchar("x")),
                ConstantOperator.createVarchar("x"));
        conjuncts.clear();
        conjuncts.add(regex);
        pruner = new ListPartitionPruner(columnToPartitionValuesMap, columnToNullPartitions, conjuncts, null, null);
        pruner.enablePartitionExpressionPruning();
        Assertions.assertNull(pruner.prune());
        Assertions.assertTrue(pruner.getFullyAppliedExpressionConjuncts().isEmpty());
    }

    // Whether an expression conjunct applied exactly is decided on the partitions finally selected: a partition it
    // cannot decide (several values) but another conjunct removes does not make it inexact, in either order.
    @Test
    public void testPartitionExpressionExactnessIndependentOfOrder() throws AnalysisException {
        ColumnRefOperator a = new ColumnRefOperator(11, IntegerType.INT, "a", true);
        ColumnRefOperator b = new ColumnRefOperator(12, IntegerType.INT, "b", true);
        // partitions (a, b): 1 = (1, 1), 2 = (2, 2), 3 = (NULL or 7, 5), undecided on a
        ConcurrentNavigableMap<LiteralExpr, Set<Long>> aValues = new ConcurrentSkipListMap<>();
        aValues.put(new IntLiteral(1, IntegerType.INT), Sets.newHashSet(1L));
        aValues.put(new IntLiteral(2, IntegerType.INT), Sets.newHashSet(2L));
        aValues.put(new IntLiteral(7, IntegerType.INT), Sets.newHashSet(3L));
        ConcurrentNavigableMap<LiteralExpr, Set<Long>> bValues = new ConcurrentSkipListMap<>();
        bValues.put(new IntLiteral(1, IntegerType.INT), Sets.newHashSet(1L));
        bValues.put(new IntLiteral(2, IntegerType.INT), Sets.newHashSet(2L));
        bValues.put(new IntLiteral(5, IntegerType.INT), Sets.newHashSet(3L));
        Map<ColumnRefOperator, ConcurrentNavigableMap<LiteralExpr, Set<Long>>> valueMaps = Map.of(a, aValues, b, bValues);
        Map<ColumnRefOperator, Set<Long>> nullPartitions = Map.of(a, Set.of(3L), b, Set.of());

        // a + 1 < 3 keeps 1 and the undecided 3; b + 1 = 2 keeps only 1
        ScalarOperator onA = new BinaryPredicateOperator(BinaryType.LT,
                fn("add", IntegerType.BIGINT, new CastOperator(IntegerType.BIGINT, a), ConstantOperator.createBigint(1)),
                ConstantOperator.createBigint(3));
        ScalarOperator onB = new BinaryPredicateOperator(BinaryType.EQ,
                fn("add", IntegerType.BIGINT, new CastOperator(IntegerType.BIGINT, b), ConstantOperator.createBigint(1)),
                ConstantOperator.createBigint(2));
        for (List<ScalarOperator> order : List.of(List.of(onA, onB), List.of(onB, onA))) {
            ListPartitionPruner orderedPruner =
                    new ListPartitionPruner(valueMaps, nullPartitions, Lists.newArrayList(order), null);
            orderedPruner.enablePartitionExpressionPruning();
            Assertions.assertEquals(List.of(1L), orderedPruner.prune());
            Assertions.assertEquals(Set.of(onA, onB), new HashSet<>(orderedPruner.getFullyAppliedExpressionConjuncts()));
            Assertions.assertTrue(orderedPruner.getInexactPruningConjuncts().isEmpty());
            Assertions.assertTrue(orderedPruner.isKeptByExactConjuncts());
        }

        // b + 1 > 2 keeps 2 and 3, so the undecided partition stays: a + 1 < 3 did not apply exactly and removed 2
        ScalarOperator onBGt = new BinaryPredicateOperator(BinaryType.GT,
                fn("add", IntegerType.BIGINT, new CastOperator(IntegerType.BIGINT, b), ConstantOperator.createBigint(1)),
                ConstantOperator.createBigint(2));
        ListPartitionPruner keptPruner =
                new ListPartitionPruner(valueMaps, nullPartitions, Lists.newArrayList(onA, onBGt), null);
        keptPruner.enablePartitionExpressionPruning();
        Assertions.assertEquals(List.of(3L), keptPruner.prune());
        Assertions.assertEquals(List.of(onBGt), keptPruner.getFullyAppliedExpressionConjuncts());
        Assertions.assertEquals(List.of(onA), keptPruner.getInexactPruningConjuncts());
        Assertions.assertFalse(keptPruner.isKeptByExactConjuncts());
    }
}
