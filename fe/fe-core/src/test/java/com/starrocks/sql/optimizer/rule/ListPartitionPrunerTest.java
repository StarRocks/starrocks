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
import com.starrocks.analysis.BinaryType;
import com.starrocks.analysis.DateLiteral;
import com.starrocks.analysis.IntLiteral;
import com.starrocks.analysis.LiteralExpr;
import com.starrocks.analysis.StringLiteral;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.HiveTable;
import com.starrocks.catalog.ListPartitionInfo;
import com.starrocks.catalog.ScalarType;
import com.starrocks.catalog.Type;
import com.starrocks.common.AnalysisException;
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
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.HashSet;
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
        dateColumn = new ColumnRefOperator(1, Type.DATE, "date_col", true);
        intColumn = new ColumnRefOperator(2, Type.INT, "int_col", true);

        // column -> partition values
        columnToPartitionValuesMap = Maps.newConcurrentMap();
        ConcurrentNavigableMap<LiteralExpr, Set<Long>> datePartitionValuesMap = new ConcurrentSkipListMap<>();
        columnToPartitionValuesMap.put(dateColumn, datePartitionValuesMap);
        datePartitionValuesMap.put(new DateLiteral(2021, 1, 1), Sets.newHashSet(0L, 1L, 2L));
        datePartitionValuesMap.put(new DateLiteral(2021, 1, 2), Sets.newHashSet(3L, 4L, 5L));
        datePartitionValuesMap.put(new DateLiteral(2021, 1, 3), Sets.newHashSet(6L, 7L, 8L));
        ConcurrentNavigableMap<LiteralExpr, Set<Long>> intPartitionValuesMap = new ConcurrentSkipListMap<>();
        columnToPartitionValuesMap.put(intColumn, intPartitionValuesMap);
        intPartitionValuesMap.put(new IntLiteral(0, Type.INT), Sets.newHashSet(0L, 3L, 6L));
        intPartitionValuesMap.put(new IntLiteral(1, Type.INT), Sets.newHashSet(1L, 4L, 7L));
        intPartitionValuesMap.put(new IntLiteral(2, Type.INT), Sets.newHashSet(2L, 5L, 8L));

        // column -> null partitions
        columnToNullPartitions = Maps.newHashMap();
        columnToNullPartitions.put(dateColumn, Sets.newHashSet(9L));
        columnToNullPartitions.put(intColumn, Sets.newHashSet(9L));

        conjuncts = Lists.newArrayList();
        pruner = new ListPartitionPruner(columnToPartitionValuesMap, columnToNullPartitions, conjuncts, null, null);
    }

    @Test
    public void testDoubleInWithNegativeZeroAndWideIntegers() throws AnalysisException {
        ColumnRefOperator id = new ColumnRefOperator(1, Type.BIGINT, "id", false);
        ConcurrentNavigableMap<LiteralExpr, Set<Long>> values = new ConcurrentSkipListMap<>();
        values.put(new IntLiteral(0, Type.BIGINT), Set.of(1L));
        values.put(new IntLiteral(1L << 53, Type.BIGINT), Set.of(2L));
        values.put(new IntLiteral((1L << 53) + 1, Type.BIGINT), Set.of(3L));
        values.put(new IntLiteral(1, Type.BIGINT), Set.of(4L));
        ScalarOperator predicate = new InPredicateOperator(new CastOperator(Type.DOUBLE, id, true),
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
        ColumnRefOperator column = new ColumnRefOperator(1, Type.VARCHAR, "s", false);
        ConcurrentNavigableMap<LiteralExpr, Set<Long>> values = new ConcurrentSkipListMap<>();
        values.put(new StringLiteral("-0"), Set.of(1L));
        // String order determines which zero survives as the cast key: "+0" < "-0" < "0".
        values.put(new StringLiteral(positiveZero), Set.of(2L));
        values.put(new StringLiteral(other), Set.of(3L));
        ScalarOperator predicate = new BinaryPredicateOperator(type, new CastOperator(Type.DOUBLE, column),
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
        stringColumn = new ColumnRefOperator(3, Type.VARCHAR, "s", true);
        CastOperator cast = new CastOperator(ScalarType.createCharType(5), stringColumn);
        List<ScalarOperator> predicates = Lists.newArrayList();
        for (BinaryType type : List.of(BinaryType.EQ, BinaryType.EQ_FOR_NULL, BinaryType.NE,
                BinaryType.LT, BinaryType.LE, BinaryType.GT, BinaryType.GE)) {
            predicates.add(new BinaryPredicateOperator(type, cast, ConstantOperator.createVarchar("hello")));
        }
        predicates.add(new InPredicateOperator(cast, ConstantOperator.createVarchar("hello")));
        predicates.add(new InPredicateOperator(true, cast, ConstantOperator.createVarchar("hello")));
        predicates.add(new IsNullPredicateOperator(cast));
        predicates.add(new BinaryPredicateOperator(BinaryType.EQ, stringColumn,
                new CastOperator(ScalarType.createCharType(5), ConstantOperator.createVarchar("hello world"))));
        for (ScalarOperator predicate : predicates) {
            ListPartitionPruner charPruner = charPruner(predicate);
            Assertions.assertNull(charPruner.prune(), predicate.toString());
            Assertions.assertEquals(List.of(predicate), charPruner.getNoEvalConjuncts());
            Assertions.assertFalse(ListPartitionPruner.canPruneWithConjunct(predicate));
        }
    }

    @Test
    public void testCharCastFallbackComposesWithAndOr() throws AnalysisException {
        stringColumn = new ColumnRefOperator(3, Type.VARCHAR, "s", true);
        ScalarOperator truncating = new BinaryPredicateOperator(BinaryType.EQ,
                new CastOperator(ScalarType.createCharType(5), stringColumn), ConstantOperator.createVarchar("hello"));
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
                new CastOperator(ScalarType.createCharType(5), stringColumn, true),
                ConstantOperator.createVarchar("hello world"));
        Assertions.assertEquals(List.of(1L), charPruner(implicit).prune());
        ScalarOperator wildcard = new BinaryPredicateOperator(BinaryType.EQ,
                new CastOperator(Type.CHAR, stringColumn), ConstantOperator.createVarchar("hello world"));
        Assertions.assertEquals(List.of(1L), charPruner(wildcard).prune());
    }

    @Test
    public void testCastIsNotNullStaysForExecution() throws AnalysisException {
        // CAST(s AS INT) IS NOT NULL prunes only the NULL partition and keeps 'abc' whose cast is NULL, so the
        // predicate must stay in noEvalConjuncts to be evaluated on the kept partitions, alone or inside AND / OR.
        stringColumn = new ColumnRefOperator(3, Type.VARCHAR, "s", true);
        ConcurrentNavigableMap<LiteralExpr, Set<Long>> values = new ConcurrentSkipListMap<>();
        values.put(new StringLiteral("1"), Sets.newHashSet(1L));
        values.put(new StringLiteral("2"), Sets.newHashSet(2L));
        values.put(new StringLiteral("abc"), Sets.newHashSet(3L));
        Map<ColumnRefOperator, Set<Long>> nullPartitions = Map.of(stringColumn, Set.of(4L));
        ScalarOperator castIsNotNull = new IsNullPredicateOperator(true, new CastOperator(Type.INT, stringColumn));
        ScalarOperator plain = new BinaryPredicateOperator(BinaryType.EQ, stringColumn,
                ConstantOperator.createVarchar("2"));
        ScalarOperator and = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.AND,
                castIsNotNull, plain);
        ScalarOperator or = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR,
                castIsNotNull, plain);

        for (ScalarOperator conjunct : List.of(castIsNotNull, and, or)) {
            ListPartitionPruner pruner = new ListPartitionPruner(
                    Map.of(stringColumn, values), nullPartitions, Lists.newArrayList(conjunct), null);
            List<Long> pruned = pruner.prune();
            Assertions.assertNotNull(pruned, conjunct.toString());
            Assertions.assertFalse(pruned.contains(4L), conjunct.toString());
            Assertions.assertEquals(List.of(conjunct), pruner.getNoEvalConjuncts(), conjunct.toString());
        }

        // the bare column IS NOT NULL prunes to the non-NULL partitions and needs no evaluation
        ListPartitionPruner barePruner = new ListPartitionPruner(
                Map.of(stringColumn, values), nullPartitions,
                Lists.newArrayList(new IsNullPredicateOperator(true, stringColumn)), null);
        Assertions.assertEquals(Set.of(1L, 2L, 3L), new HashSet<>(barePruner.prune()));
        Assertions.assertTrue(barePruner.getNoEvalConjuncts().isEmpty());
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

        ColumnRefOperator stringColumn = new ColumnRefOperator(1, Type.STRING, "string_col", true);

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
        conjuncts.add(new BinaryPredicateOperator(BinaryType.LT, new CastOperator(Type.DATE, stringColumn),
                ConstantOperator.createDate(LocalDateTime.of(2021, 1, 3, 0, 0, 0))));
        Assertions.assertEquals(Lists.newArrayList(1L, 2L), pruner.prune());

        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.GE, new CastOperator(Type.DATE, stringColumn),
                ConstantOperator.createDate(LocalDateTime.of(2021, 1, 4, 0, 0, 0))));
        Assertions.assertEquals(Lists.newArrayList(4L), pruner.prune());

        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.EQ, new CastOperator(Type.DATE, stringColumn),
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

        ColumnRefOperator stringColumn = new ColumnRefOperator(1, Type.STRING, "string_col", true);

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
        conjuncts.add(new BinaryPredicateOperator(BinaryType.EQ, new CastOperator(Type.INT, stringColumn),
                ConstantOperator.createInt(1)));
        Assertions.assertEquals(Lists.newArrayList(1L, 4L), pruner.prune());

        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.GT, new CastOperator(Type.INT, stringColumn),
                ConstantOperator.createInt(3)));
        Assertions.assertEquals(Lists.newArrayList(5L, 6L, 7L, 8L), pruner.prune());

        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.LT, new CastOperator(Type.INT, stringColumn),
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

        ColumnRefOperator intColumn = new ColumnRefOperator(1, Type.INT, "int_col", true);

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
        conjuncts.add(new BinaryPredicateOperator(BinaryType.EQ, new CastOperator(Type.STRING, intColumn),
                ConstantOperator.createVarchar("1")));
        Assertions.assertEquals(Lists.newArrayList(1L), pruner.prune());

        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.GT, new CastOperator(Type.STRING, intColumn),
                ConstantOperator.createVarchar("3")));
        Assertions.assertEquals(Lists.newArrayList(), pruner.prune());

        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.LT, new CastOperator(Type.STRING, intColumn),
                ConstantOperator.createVarchar("2")));
        Assertions.assertEquals(Lists.newArrayList(1L, 4L, 5L, 6L), pruner.prune());
    }

    @Test
    public void testExternalTableBinaryPredicate4() throws AnalysisException {
        // int_col=20210101   1
        // int_col=20210102   2
        // int_col=20210103   3
        // int_col=20210104   4

        ColumnRefOperator intColumn = new ColumnRefOperator(1, Type.INT, "int_col", true);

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
                        new CastOperator(Type.INT, ConstantOperator.createDate(
                                LocalDateTime.of(2021, 1, 2, 0, 0, 0)))));
        Assertions.assertEquals(Lists.newArrayList(2L), pruner.prune());

        conjuncts.clear();
        conjuncts.add(
                new BinaryPredicateOperator(BinaryType.GE, intColumn,
                        new CastOperator(Type.INT, ConstantOperator.createDate(
                                LocalDateTime.of(2021, 1, 2, 0, 0, 0)))));
        Assertions.assertEquals(Lists.newArrayList(2L, 3L, 4L), pruner.prune());

        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.LT, intColumn,
                new CastOperator(Type.INT, ConstantOperator.createDate(
                        LocalDateTime.of(2021, 1, 2, 0, 0, 0)))));
        Assertions.assertEquals(Lists.newArrayList(1L), pruner.prune());

        conjuncts.clear();
        conjuncts.add(
                new BinaryPredicateOperator(BinaryType.EQ, new CastOperator(Type.DOUBLE, intColumn),
                        new CastOperator(Type.DOUBLE, ConstantOperator.createDate(
                                LocalDateTime.of(2021, 1, 2, 0, 0, 0)))));
        Assertions.assertEquals(Lists.newArrayList(2L), pruner.prune());

        conjuncts.clear();
        conjuncts.add(
                new BinaryPredicateOperator(BinaryType.GE, new CastOperator(Type.DOUBLE, intColumn),
                        new CastOperator(Type.DOUBLE, ConstantOperator.createDate(
                                LocalDateTime.of(2021, 1, 2, 0, 0, 0)))));
        Assertions.assertEquals(Lists.newArrayList(2L, 3L, 4L), pruner.prune());

        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.LT, new CastOperator(Type.DOUBLE, intColumn),
                new CastOperator(Type.DOUBLE, ConstantOperator.createDate(
                        LocalDateTime.of(2021, 1, 2, 0, 0, 0)))));
        Assertions.assertEquals(Lists.newArrayList(1L), pruner.prune());
    }

    @Test
    public void testExternalTableBinaryPredicateWithException() throws AnalysisException {
        // string_col="01"   1
        // string_col="02"  2
        // string_col="03"   3

        ColumnRefOperator stringColumn = new ColumnRefOperator(1, Type.STRING, "string_col", true);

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
        conjuncts.add(new BinaryPredicateOperator(BinaryType.EQ, new CastOperator(Type.INT, stringColumn),
                new CastOperator(Type.INT, ConstantOperator.createVarchar("1.23"))));
        Assertions.assertNull(pruner.prune());
    }

    @Test
    public void testStringCastInPredicate() throws AnalysisException {
        // string_col="1"   1
        // string_col="2"  2
        // string_col="3"   3

        ColumnRefOperator stringColumn = new ColumnRefOperator(1, Type.STRING, "string_col", true);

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
        conjuncts.add(new InPredicateOperator(new CastOperator(Type.INT, stringColumn),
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
        intColumn = new ColumnRefOperator(2, Type.INT, "int_col", true);
        ColumnRefOperator intCol1 = new ColumnRefOperator(3, Type.INT, "int_col1", true);
        ColumnRefOperator intCol2 = new ColumnRefOperator(4, Type.INT, "int_col2", true);
        ColumnRefOperator intColNotPart = new ColumnRefOperator(5, Type.INT, "int_col_not_part", true);

        // column -> partition values
        columnToPartitionValuesMap = Maps.newHashMap();
        ConcurrentNavigableMap<LiteralExpr, Set<Long>> intPartitionValuesMap1 = new ConcurrentSkipListMap<>();
        columnToPartitionValuesMap.put(intCol1, intPartitionValuesMap1);
        intPartitionValuesMap1.put(new IntLiteral(0, Type.INT), Sets.newHashSet(0L, 1L));
        intPartitionValuesMap1.put(new IntLiteral(1, Type.INT), Sets.newHashSet(2L));
        ConcurrentNavigableMap<LiteralExpr, Set<Long>> intPartitionValuesMap2 = new ConcurrentSkipListMap<>();
        columnToPartitionValuesMap.put(intCol2, intPartitionValuesMap2);
        intPartitionValuesMap2.put(new IntLiteral(10, Type.INT), Sets.newHashSet(0L, 2L));
        intPartitionValuesMap2.put(new IntLiteral(11, Type.INT), Sets.newHashSet(1L));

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
        intColumn = new ColumnRefOperator(2, Type.INT, "int_col", true);
        ColumnRefOperator intCol1 = new ColumnRefOperator(3, Type.INT, "int_col1", true);
        ColumnRefOperator intCol2 = new ColumnRefOperator(4, Type.INT, "int_col2", true);
        ColumnRefOperator intColNotPart = new ColumnRefOperator(5, Type.INT, "int_col_not_part", true);

        // column -> partition values
        columnToPartitionValuesMap = Maps.newHashMap();
        ConcurrentNavigableMap<LiteralExpr, Set<Long>> intPartitionValuesMap1 = new ConcurrentSkipListMap<>();
        columnToPartitionValuesMap.put(intCol1, intPartitionValuesMap1);
        intPartitionValuesMap1.put(new IntLiteral(0, Type.INT), Sets.newHashSet(0L, 1L));
        intPartitionValuesMap1.put(new IntLiteral(1, Type.INT), Sets.newHashSet(2L));
        ConcurrentNavigableMap<LiteralExpr, Set<Long>> intPartitionValuesMap2 = new ConcurrentSkipListMap<>();
        columnToPartitionValuesMap.put(intCol2, intPartitionValuesMap2);
        intPartitionValuesMap2.put(new IntLiteral(10, Type.INT), Sets.newHashSet(0L, 2L));
        intPartitionValuesMap2.put(new IntLiteral(11, Type.INT), Sets.newHashSet(1L));

        // column -> null partitions
        columnToNullPartitions = Maps.newHashMap();
        columnToNullPartitions.put(intCol1, Sets.newHashSet());
        columnToNullPartitions.put(intCol2, Sets.newHashSet());

        Set<Long> allPartitions = Sets.newHashSet(0L, 1L, 2L);
        conjuncts = Lists.newArrayList();
        pruner = new ListPartitionPruner(columnToPartitionValuesMap, columnToNullPartitions, conjuncts, null);

        // int_col1 + int_col2 = 10
        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(
                BinaryType.EQ,
                new CallOperator("add", Type.BIGINT, Lists.newArrayList(intCol1, intCol2)),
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
                new CallOperator("add", Type.BIGINT, Lists.newArrayList(intCol2, ConstantOperator.createInt(1))),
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
        ColumnRefOperator city = new ColumnRefOperator(1, Type.VARCHAR, "city", true);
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
        Column dateCol = new Column("date_col", Type.DATE);
        Column intCol = new Column("int_col", Type.INT);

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
                new CastOperator(Type.DATETIME, dateColumn),
                ConstantOperator.createDatetime(LocalDateTime.of(2021, 1, 1, 0, 0, 0))));
        Assertions.assertEquals(Lists.newArrayList(0L, 1L, 2L), pruner.prune());
        // date_col < "2021-01-02"
        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.LT,
                new CastOperator(Type.DATETIME, dateColumn),
                ConstantOperator.createDatetime(LocalDateTime.of(2021, 1, 2, 0, 0, 0))));
        Assertions.assertEquals(Lists.newArrayList(0L, 1L, 2L), pruner.prune());
        // date_col >= "2021-01-03" and date_col <= "2021-01-03"
        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.GE,
                new CastOperator(Type.DATETIME, dateColumn),
                ConstantOperator.createDatetime(LocalDateTime.of(2021, 1, 3, 0, 0, 0))));
        conjuncts.add(new BinaryPredicateOperator(BinaryType.LE,
                new CastOperator(Type.DATETIME, dateColumn),
                ConstantOperator.createDatetime(LocalDateTime.of(2021, 1, 3, 0, 0, 0))));
        Assertions.assertEquals(Lists.newArrayList(6L, 7L, 8L), pruner.prune());
        // date_col > "2021-01-03"
        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.GT,
                new CastOperator(Type.DATETIME, dateColumn),
                ConstantOperator.createDatetime(LocalDateTime.of(2021, 1, 3, 0, 0, 0))));
        Assertions.assertEquals(Lists.newArrayList(), pruner.prune());
        // date_col <= "2020-12-31"
        conjuncts.clear();
        conjuncts.add(new BinaryPredicateOperator(BinaryType.LE,
                new CastOperator(Type.DATETIME, dateColumn),
                ConstantOperator.createDatetime(LocalDateTime.of(2020, 12, 31, 0, 0, 0))));
        Assertions.assertEquals(Lists.newArrayList(), pruner.prune());

        conjuncts.clear();
        conjuncts.add(new InPredicateOperator(new CastOperator(Type.DATETIME, dateColumn),
                ConstantOperator.createDatetime(LocalDateTime.of(2021, 1, 1, 0, 0, 0))));
        Assertions.assertEquals(Lists.newArrayList(0L, 1L, 2L), pruner.prune());
        // date_col in ("2021-01-02", "2021-01-03")
        conjuncts.clear();
        conjuncts.add(new InPredicateOperator(new CastOperator(Type.DATETIME, dateColumn),
                ConstantOperator.createDatetime(LocalDateTime.of(2021, 1, 2, 0, 0, 0)),
                ConstantOperator.createDatetime(LocalDateTime.of(2021, 1, 3, 0, 0, 0))));
        Assertions.assertEquals(Lists.newArrayList(3L, 4L, 5L, 6L, 7L, 8L), pruner.prune());
        // date_col in ("2021-01-03", "2021-01-04")
        conjuncts.clear();
        conjuncts.add(new InPredicateOperator(false, Lists.newArrayList(new CastOperator(Type.DATETIME, dateColumn),
                ConstantOperator.createDatetime(LocalDateTime.of(2021, 1, 3, 0, 0, 0)),
                ConstantOperator.createDatetime(LocalDateTime.of(2021, 1, 4, 0, 0, 0)))));
        Assertions.assertEquals(Lists.newArrayList(6L, 7L, 8L), pruner.prune());
        // date_col in ("2021-01-04")
        conjuncts.clear();
        conjuncts.add(new InPredicateOperator(false, Lists.newArrayList(new CastOperator(Type.DATETIME, dateColumn),
                ConstantOperator.createDatetime(LocalDateTime.of(2021, 1, 4, 0, 0, 0)))));
        Assertions.assertEquals(Lists.newArrayList(), pruner.prune());

    }

    @Test
    public void testBinaryPredicateWithEmptyPartition() throws AnalysisException {
        ColumnRefOperator operator = new ColumnRefOperator(5, Type.VARCHAR, "ds", true);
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
        ColumnRefOperator operator = new ColumnRefOperator(5, Type.VARCHAR, "ds", true);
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
}
