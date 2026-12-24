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

package com.starrocks.connector;

import com.google.common.collect.Lists;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
<<<<<<< HEAD
=======
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
>>>>>>> f22855b ([BugFix] Fix Iceberg metadata DELETE with an OR of casts and prune LIST partitions by expressions (#88184))
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.ExternalScanPredicates;
import com.starrocks.sql.optimizer.rewrite.ExternalScanPredicates.PartitionResidual;
import com.starrocks.type.DateType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.VarcharType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class PartitionCastPredicatePrunerTest {

    private final ColumnRefOperator strPartCol = new ColumnRefOperator(1, VarcharType.VARCHAR, "c2", true);
    private final ColumnRefOperator dateCol = new ColumnRefOperator(2, DateType.DATE, "d", true);
    private final ColumnRefOperator intCol = new ColumnRefOperator(3, IntegerType.INT, "id", true);

    private ConstantOperator datetime(String v) {
        // v like "2020-06-14 00:00:00"
        String[] parts = v.split("[ :-]");
        return ConstantOperator.createDatetime(LocalDateTime.of(
                Integer.parseInt(parts[0]), Integer.parseInt(parts[1]), Integer.parseInt(parts[2]),
                Integer.parseInt(parts[3]), Integer.parseInt(parts[4]), Integer.parseInt(parts[5])));
    }

    private BinaryPredicateOperator eq(ScalarOperator left, ScalarOperator right) {
        return new BinaryPredicateOperator(BinaryType.EQ, left, right);
    }

    private CastOperator castTo(ColumnRefOperator col, DateType type) {
        return new CastOperator(type, col);
    }

    private Set<String> partitionColumns(String... names) {
        return new HashSet<>(Arrays.asList(names));
    }

    @Test
    public void testContainsStringToTemporalCast() {
        // CAST(<string col> AS DATETIME/DATE) -> true
        Assertions.assertTrue(ExternalScanPredicates.containsStringToTemporalCast(
                eq(castTo(strPartCol, DateType.DATETIME), datetime("2020-06-14 00:00:00"))));
        Assertions.assertTrue(ExternalScanPredicates.containsStringToTemporalCast(
                eq(castTo(strPartCol, DateType.DATE), ConstantOperator.createVarchar("2020-06-14"))));

        // CAST on a DATE column (not a string) -> false; DATE->DATETIME is native-safe.
        Assertions.assertFalse(ExternalScanPredicates.containsStringToTemporalCast(
                eq(castTo(dateCol, DateType.DATETIME), datetime("2020-06-14 00:00:00"))));

        // bare string column, no cast -> false
        Assertions.assertFalse(ExternalScanPredicates.containsStringToTemporalCast(
                eq(strPartCol, ConstantOperator.createVarchar("2020-06-14"))));

        // nested inside OR -> found by recursion
        ScalarOperator or = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR,
                eq(castTo(strPartCol, DateType.DATETIME), datetime("2020-06-14 00:00:00")),
                eq(intCol, ConstantOperator.createInt(5)));
        Assertions.assertTrue(ExternalScanPredicates.containsStringToTemporalCast(or));
    }

    @Test
    public void testSplitResidualPushableDropped() {
        Set<String> partCols = partitionColumns("c2");

        // pure-partition cast -> residual
        ScalarOperator residualConjunct = eq(castTo(strPartCol, DateType.DATETIME), datetime("2020-06-14 00:00:00"));
        // no cast -> pushable
        ScalarOperator pushableConjunct = eq(strPartCol, ConstantOperator.createVarchar("2020-06-14"));
        // cast but references a non-partition column (mixed OR) -> dropped (neither pushed nor residual)
        ScalarOperator mixedOr = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR,
                eq(castTo(strPartCol, DateType.DATETIME), datetime("2020-06-14 00:00:00")),
                eq(intCol, ConstantOperator.createInt(5)));

        PartitionResidual result = ExternalScanPredicates.splitStringPartitionCast(
                Lists.newArrayList(residualConjunct, pushableConjunct, mixedOr), partCols);

        Assertions.assertEquals(1, result.residual.size());
        Assertions.assertSame(residualConjunct, result.residual.get(0));
        Assertions.assertEquals(1, result.pushable.size());
        Assertions.assertSame(pushableConjunct, result.pushable.get(0));
        Assertions.assertTrue(result.hasResidual());
        // mixedOr is in neither list
        Assertions.assertFalse(result.pushable.contains(mixedOr));
        Assertions.assertFalse(result.residual.contains(mixedOr));
    }

    @Test
    public void testSplitDataColumnCastDropped() {
        // A string data column (not in the partition set) with a temporal cast is dropped, not pushed.
        ColumnRefOperator strDataCol = new ColumnRefOperator(4, VarcharType.VARCHAR, "s", true);
        ScalarOperator conjunct = eq(castTo(strDataCol, DateType.DATETIME), datetime("2020-06-14 00:00:00"));

        PartitionResidual result = ExternalScanPredicates.splitStringPartitionCast(
                Lists.newArrayList(conjunct), partitionColumns("c2"));

        Assertions.assertTrue(result.pushable.isEmpty());
        Assertions.assertTrue(result.residual.isEmpty());
    }

    @Test
    public void testSplitPartitionColumnsCaseInsensitive() {
        // The column ref is "c2"; the partition set is passed upper-cased. split() must still classify it as
        // residual (membership is case-insensitive; callers need not pre-normalize).
        ScalarOperator conjunct = eq(castTo(strPartCol, DateType.DATETIME), datetime("2020-06-14 00:00:00"));
        PartitionResidual result = ExternalScanPredicates.splitStringPartitionCast(
                Lists.newArrayList(conjunct), partitionColumns("C2"));
        Assertions.assertEquals(1, result.residual.size());
        Assertions.assertTrue(result.pushable.isEmpty());
    }

    @Test
    public void testPurePartitionOrIsResidual() {
        Set<String> partCols = partitionColumns("c2");
        ScalarOperator or = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR,
                eq(castTo(strPartCol, DateType.DATETIME), datetime("2020-06-14 00:00:00")),
                eq(castTo(strPartCol, DateType.DATETIME), datetime("2020-06-15 00:00:00")));

        PartitionResidual result = ExternalScanPredicates.splitStringPartitionCast(Lists.newArrayList(or), partCols);
        Assertions.assertEquals(1, result.residual.size());
        Assertions.assertTrue(result.pushable.isEmpty());
    }

    @Test
    public void testPartitionMayMatch() {
        List<ScalarOperator> residual = Lists.newArrayList(
                eq(castTo(strPartCol, DateType.DATETIME), datetime("2020-06-14 00:00:00")));

        // partition value casts to the constant -> keep
        Assertions.assertTrue(PartitionCastPredicatePruner.partitionMayMatch(
                residual, singletonMap("c2", "2020-06-14")));
        // case-insensitive column name lookup
        Assertions.assertTrue(PartitionCastPredicatePruner.partitionMayMatch(
                residual, singletonMap("C2", "2020-06-14")));

        // partition value does not match -> prune
        Assertions.assertFalse(PartitionCastPredicatePruner.partitionMayMatch(
                residual, singletonMap("c2", "2020-06-15")));
    }

    @Test
    public void testPartitionMayMatchConservativeKeep() {
        List<ScalarOperator> residual = Lists.newArrayList(
                eq(castTo(strPartCol, DateType.DATETIME), datetime("2020-06-14 00:00:00")));

        // empty residual -> keep
        Assertions.assertTrue(PartitionCastPredicatePruner.partitionMayMatch(
                Collections.emptyList(), singletonMap("c2", "2020-06-15")));

        // unparseable partition value (strict parse fails) -> conservatively keep
        Assertions.assertTrue(PartitionCastPredicatePruner.partitionMayMatch(
                residual, singletonMap("c2", "not-a-date")));

        // partition value missing for the referenced column -> unbound -> conservatively keep
        Assertions.assertTrue(PartitionCastPredicatePruner.partitionMayMatch(
                residual, singletonMap("other", "2020-06-14")));

        // the string 'null' may stand for NULL -> conservatively keep
        Assertions.assertTrue(PartitionCastPredicatePruner.partitionMayMatch(residual, singletonMap("c2", "null")));
    }

    @Test
    public void testNullPartitionValue() {
        ScalarOperator castEq = eq(castTo(strPartCol, DateType.DATETIME), datetime("2020-06-14 00:00:00"));
        // CAST(NULL AS DATETIME) = <ts> is NULL -> prune
        Assertions.assertFalse(PartitionCastPredicatePruner.partitionMayMatch(List.of(castEq),
                singletonMap("c2", null)));
        ScalarOperator castIsNull = new IsNullPredicateOperator(castTo(strPartCol, DateType.DATETIME));
        Assertions.assertTrue(PartitionCastPredicatePruner.partitionMayMatch(List.of(castIsNull),
                singletonMap("c2", null)));
        // NULL OR TRUE keeps, NOT NULL prunes
        ScalarOperator or = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR, castEq, castIsNull);
        Assertions.assertTrue(PartitionCastPredicatePruner.partitionMayMatch(List.of(or), singletonMap("c2", null)));
        ScalarOperator not = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.NOT, castEq);
        Assertions.assertFalse(PartitionCastPredicatePruner.partitionMayMatch(List.of(not), singletonMap("c2", null)));

        // a function that does not propagate NULL keeps the file of the NULL value only
        Function coalesceFn = ExprUtils.getBuiltinFunction(FunctionSet.COALESCE, new Type[] {VarcharType.VARCHAR},
                Function.CompareMode.IS_NONSTRICT_SUPERTYPE_OF);
        ScalarOperator coalesce = eq(new CallOperator(FunctionSet.COALESCE, VarcharType.VARCHAR,
                Lists.newArrayList(strPartCol, ConstantOperator.createVarchar("x")), coalesceFn),
                ConstantOperator.createVarchar("y"));
        Assertions.assertTrue(PartitionCastPredicatePruner.partitionMayMatch(List.of(coalesce),
                singletonMap("c2", null)));
        Assertions.assertFalse(PartitionCastPredicatePruner.partitionMayMatch(List.of(coalesce),
                singletonMap("c2", "z")));
    }

    @Test
    public void testDisjunctionIsDecided() {
        ScalarOperator or = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR,
                eq(castTo(strPartCol, DateType.DATETIME), datetime("2020-06-14 00:00:00")),
                eq(castTo(strPartCol, DateType.DATETIME), datetime("2020-06-15 00:00:00")));
        // a metadata DELETE drops the files of both values, and only those
        Assertions.assertTrue(PartitionCastPredicatePruner.partitionDefinitelyMatches(List.of(or),
                singletonMap("c2", "2020-06-14")));
        Assertions.assertTrue(PartitionCastPredicatePruner.partitionDefinitelyMatches(List.of(or),
                singletonMap("c2", "2020-06-15")));
        Assertions.assertFalse(PartitionCastPredicatePruner.partitionDefinitelyMatches(List.of(or),
                singletonMap("c2", "2020-06-16")));
        Assertions.assertFalse(PartitionCastPredicatePruner.partitionMayMatch(List.of(or),
                singletonMap("c2", "2020-06-16")));
    }

    @Test
    public void testResidualMatcherFoldsOncePerReferencedTuple() {
        PartitionCastPredicatePruner.ResidualMatcher matcher = new PartitionCastPredicatePruner.ResidualMatcher(
                List.of(eq(castTo(strPartCol, DateType.DATETIME), datetime("2020-06-14 00:00:00"))));
        for (int i = 0; i < 10; i++) {
            // "other" is not referenced: it does not split the cached tuples
            Assertions.assertTrue(matcher.mayMatch(Map.of("C2", "2020-06-14", "other", String.valueOf(i))));
            Assertions.assertFalse(matcher.mayMatch(Map.of("c2", "2020-06-15", "other", String.valueOf(i))));
        }
        Assertions.assertEquals(2, matcher.cachedTuples());
        // a NULL value and an unknown one are different tuples
        Assertions.assertFalse(matcher.mayMatch(singletonMap("c2", null)));
        Assertions.assertTrue(matcher.mayMatch(Map.of("other", "1")));
        Assertions.assertEquals(4, matcher.cachedTuples());
    }

    @Test
    public void testDisjunctionThatFoldsUnlikeTheBackendIsUndecided() {
        ColumnRefOperator q = new ColumnRefOperator(4, VarcharType.VARCHAR, "q", true);
        Function lowerFn = ExprUtils.getBuiltinFunction(FunctionSet.LOWER, new Type[] {VarcharType.VARCHAR},
                Function.CompareMode.IS_IDENTICAL);
        Assertions.assertNotNull(lowerFn);
        ScalarOperator cast = eq(castTo(strPartCol, DateType.DATETIME), datetime("2020-06-14 00:00:00"));
        ScalarOperator lowerEqA = eq(new CallOperator(FunctionSet.LOWER, VarcharType.VARCHAR, Lists.newArrayList(q),
                lowerFn), ConstantOperator.createVarchar("a"));
        ScalarOperator lowerEqUmlaut = eq(new CallOperator(FunctionSet.LOWER, VarcharType.VARCHAR,
                Lists.newArrayList(q), lowerFn), ConstantOperator.createVarchar("ä"));
        CompoundPredicateOperator.CompoundType or = CompoundPredicateOperator.CompoundType.OR;

        // the backend lowers ASCII letters only, so no row of the partition matches
        List<ScalarOperator> umlaut = List.of(new CompoundPredicateOperator(or, cast, lowerEqUmlaut));
        Map<String, String> values = new HashMap<>(Map.of("c2", "2020-06-15", "q", "Ä"));
        Assertions.assertFalse(PartitionCastPredicatePruner.isDecidable(umlaut.get(0)));
        Assertions.assertFalse(PartitionCastPredicatePruner.partitionDefinitelyMatches(umlaut, values));
        Assertions.assertTrue(PartitionCastPredicatePruner.partitionMayMatch(umlaut, values));

        // an ASCII value is lowered alike
        List<ScalarOperator> ascii = List.of(new CompoundPredicateOperator(or, cast, lowerEqA));
        Assertions.assertTrue(PartitionCastPredicatePruner.isDecidable(ascii.get(0)));
        values.put("q", "A");
        Assertions.assertTrue(PartitionCastPredicatePruner.partitionDefinitelyMatches(ascii, values));
        values.put("q", "B");
        Assertions.assertFalse(PartitionCastPredicatePruner.partitionMayMatch(ascii, values));

        // a time zone suffix is applied by the FE and ignored by the backend
        values.put("c2", "2020-06-14 00:00:00+00:00");
        Assertions.assertFalse(PartitionCastPredicatePruner.partitionDefinitelyMatches(ascii, values));
        Assertions.assertTrue(PartitionCastPredicatePruner.partitionMayMatch(ascii, values));
    }

    @Test
    public void testPartitionDefinitelyMatches() {
        List<ScalarOperator> residual = Lists.newArrayList(
                eq(castTo(strPartCol, DateType.DATETIME), datetime("2020-06-14 00:00:00")));

        // partition value casts to the constant -> definite match (safe to delete this partition)
        Assertions.assertTrue(PartitionCastPredicatePruner.partitionDefinitelyMatches(
                residual, singletonMap("c2", "2020-06-14")));
        // case-insensitive column name lookup
        Assertions.assertTrue(PartitionCastPredicatePruner.partitionDefinitelyMatches(
                residual, singletonMap("C2", "2020-06-14")));

        // definitely false -> not a match
        Assertions.assertFalse(PartitionCastPredicatePruner.partitionDefinitelyMatches(
                residual, singletonMap("c2", "2020-06-15")));
        // unbound reference -> indeterminate -> NOT a definite match (must not delete)
        Assertions.assertFalse(PartitionCastPredicatePruner.partitionDefinitelyMatches(
                residual, singletonMap("other", "2020-06-14")));
        // unparseable partition value -> indeterminate -> NOT a definite match (must not delete)
        Assertions.assertFalse(PartitionCastPredicatePruner.partitionDefinitelyMatches(
                residual, singletonMap("c2", "not-a-date")));
        // null partition value -> unbound -> NOT a definite match
        Map<String, String> withNull = new HashMap<>();
        withNull.put("c2", null);
        Assertions.assertFalse(PartitionCastPredicatePruner.partitionDefinitelyMatches(residual, withNull));

        // a non-ASCII constant elsewhere in the conjunct does not make a matching file indeterminate: a metadata
        // DELETE must still drop it
        List<ScalarOperator> withNonAscii = Lists.newArrayList(
                eq(castTo(strPartCol, DateType.DATETIME), datetime("2020-06-14 00:00:00")),
                new BinaryPredicateOperator(BinaryType.NE, strPartCol, ConstantOperator.createVarchar("é")));
        Assertions.assertTrue(PartitionCastPredicatePruner.partitionDefinitelyMatches(
                withNonAscii, singletonMap("c2", "2020-06-14")));
    }

    private LocalDateTime dt(int y, int m, int d) {
        return LocalDateTime.of(y, m, d, 0, 0, 0);
    }

    private Map<String, LocalDateTime[]> range(String col, LocalDateTime lo, LocalDateTime hi) {
        Map<String, LocalDateTime[]> map = new HashMap<>();
        map.put(col, new LocalDateTime[] {lo, hi});
        return map;
    }

    private boolean mayMatch(ScalarOperator conjunct, Map<String, LocalDateTime[]> ranges) {
        return PartitionCastPredicatePruner.rangeMayMatch(Lists.newArrayList(conjunct), ranges);
    }

    @Test
    public void testRangeMayMatchEquality() {
        ScalarOperator eqConj = eq(castTo(strPartCol, DateType.DATETIME), datetime("2020-06-14 00:00:00"));
        // single-value range == the value / range contains the value -> may match
        Assertions.assertTrue(mayMatch(eqConj, range("c2", dt(2020, 6, 14), dt(2020, 6, 14))));
        Assertions.assertTrue(mayMatch(eqConj, range("c2", dt(2020, 6, 10), dt(2020, 6, 20))));
        // value above / below the range -> prune
        Assertions.assertFalse(mayMatch(eqConj, range("c2", dt(2020, 6, 15), dt(2020, 6, 20))));
        Assertions.assertFalse(mayMatch(eqConj, range("c2", dt(2020, 1, 1), dt(2020, 6, 13))));
    }

    @Test
    public void testRangeMayMatchRangeComparison() {
        // CAST(c2 AS DATETIME) >= '2020-06-15'
        ScalarOperator geConj = new BinaryPredicateOperator(BinaryType.GE,
                castTo(strPartCol, DateType.DATETIME), datetime("2020-06-15 00:00:00"));
        Assertions.assertTrue(mayMatch(geConj, range("c2", dt(2020, 6, 10), dt(2020, 6, 20))));
        // whole range below the bound -> prune
        Assertions.assertFalse(mayMatch(geConj, range("c2", dt(2020, 1, 1), dt(2020, 6, 10))));
    }

    @Test
    public void testRangeMayMatchConservativeKeep() {
        ScalarOperator eqConj = eq(castTo(strPartCol, DateType.DATETIME), datetime("2020-06-14 00:00:00"));
        // no range known for the referenced column -> keep
        Assertions.assertTrue(mayMatch(eqConj, range("other", dt(2020, 1, 1), dt(2020, 1, 1))));
        // non-binary conjunct (OR) -> keep
        ScalarOperator or = new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR, eqConj, eqConj);
        Assertions.assertTrue(mayMatch(or, range("c2", dt(2020, 1, 1), dt(2020, 1, 1))));
        // inverted range (lo > hi) -> treat as unknown and keep, so pruning stays a safe over-estimate.
        // Without the guard the EQ check would collapse to an empty interval and wrongly prune.
        Assertions.assertTrue(mayMatch(eqConj, range("c2", dt(2020, 12, 1), dt(2020, 1, 1))));
    }

    @Test
    public void testRangeMayMatchDateCastConservative() {
        // CAST(c2 AS DATE) compares with day-truncation semantics; range pruning uses full LocalDateTimes,
        // so a DATE cast must be conservatively kept. A noon bound [12:00,12:00] compared as full datetime
        // against the midnight constant would falsely prune, but the row's date still matches.
        LocalDateTime noon = LocalDateTime.of(2020, 6, 14, 12, 0);
        ScalarOperator dateEq = eq(castTo(strPartCol, DateType.DATE), datetime("2020-06-14 00:00:00"));
        Assertions.assertTrue(mayMatch(dateEq, range("c2", noon, noon)));
        // Sanity: the guard is DATE-specific. A DATETIME cast still range-prunes (12:00 != midnight).
        ScalarOperator dtEq = eq(castTo(strPartCol, DateType.DATETIME), datetime("2020-06-14 00:00:00"));
        Assertions.assertFalse(mayMatch(dtEq, range("c2", noon, noon)));
    }

    @Test
    public void testIsRangePrunable() {
        Assertions.assertTrue(PartitionCastPredicatePruner.isRangePrunable(
                eq(castTo(strPartCol, DateType.DATETIME), datetime("2020-06-14 00:00:00"))));
        Assertions.assertTrue(PartitionCastPredicatePruner.isRangePrunable(new BinaryPredicateOperator(BinaryType.LT,
                castTo(strPartCol, DateType.DATETIME), datetime("2020-06-14 00:00:00"))));
        // shapes rangeMayMatch always keeps: a DATE cast, !=, a non-constant right side, a non-binary conjunct
        Assertions.assertFalse(PartitionCastPredicatePruner.isRangePrunable(
                eq(castTo(strPartCol, DateType.DATE), datetime("2020-06-14 00:00:00"))));
        Assertions.assertFalse(PartitionCastPredicatePruner.isRangePrunable(new BinaryPredicateOperator(BinaryType.NE,
                castTo(strPartCol, DateType.DATETIME), datetime("2020-06-14 00:00:00"))));
        Assertions.assertFalse(PartitionCastPredicatePruner.isRangePrunable(
                eq(castTo(strPartCol, DateType.DATETIME), castTo(strPartCol, DateType.DATETIME))));
        ScalarOperator eqConj = eq(castTo(strPartCol, DateType.DATETIME), datetime("2020-06-14 00:00:00"));
        Assertions.assertFalse(PartitionCastPredicatePruner.isRangePrunable(
                new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR, eqConj, eqConj)));
    }

<<<<<<< HEAD
=======
    @Test
    public void testTypedPartitionValueBinding() {
        ColumnRefOperator bigintCol = new ColumnRefOperator(5, IntegerType.BIGINT, "b", true);
        // an INT partition column compares as a number: 10 > 9, though '10' < '9' as strings
        ScalarOperator intGt = new BinaryPredicateOperator(BinaryType.GT, intCol, ConstantOperator.createInt(9));
        Assertions.assertTrue(PartitionCastPredicatePruner.partitionMayMatch(List.of(intGt), singletonMap("id", "10")));
        Assertions.assertFalse(PartitionCastPredicatePruner.partitionMayMatch(List.of(intGt), singletonMap("id", "8")));
        Assertions.assertTrue(PartitionCastPredicatePruner.partitionDefinitelyMatches(List.of(intGt),
                singletonMap("id", "10")));
        // a value that does not parse keeps the file and is never a definite match; NULL > 9 is NULL
        Assertions.assertTrue(PartitionCastPredicatePruner.partitionMayMatch(List.of(intGt), singletonMap("id", "x")));
        Assertions.assertFalse(PartitionCastPredicatePruner.partitionMayMatch(List.of(intGt), singletonMap("id", null)));
        Assertions.assertFalse(PartitionCastPredicatePruner.partitionDefinitelyMatches(List.of(intGt),
                singletonMap("id", "x")));
        ScalarOperator bigintEq = eq(bigintCol, ConstantOperator.createBigint(4000000000L));
        Assertions.assertTrue(PartitionCastPredicatePruner.partitionMayMatch(List.of(bigintEq),
                singletonMap("b", "4000000000")));
        Assertions.assertFalse(PartitionCastPredicatePruner.partitionMayMatch(List.of(bigintEq),
                singletonMap("b", "4000000001")));

        // a DATE partition column binds its yyyy-MM-dd value
        ScalarOperator dateEq = eq(dateCol, ConstantOperator.createDate(LocalDateTime.of(2026, 9, 1, 0, 0)));
        Assertions.assertTrue(PartitionCastPredicatePruner.partitionMayMatch(List.of(dateEq),
                singletonMap("d", "2026-09-01")));
        Assertions.assertFalse(PartitionCastPredicatePruner.partitionMayMatch(List.of(dateEq),
                singletonMap("d", "2026-09-02")));
        Assertions.assertTrue(PartitionCastPredicatePruner.partitionMayMatch(List.of(dateEq),
                singletonMap("d", "20260902")));

        // a column of another type is not bound: the file is kept
        ColumnRefOperator datetimeCol = new ColumnRefOperator(6, DateType.DATETIME, "ts", true);
        ScalarOperator datetimeEq = eq(datetimeCol, datetime("2026-09-01 00:00:00"));
        Assertions.assertTrue(PartitionCastPredicatePruner.partitionMayMatch(List.of(datetimeEq),
                singletonMap("ts", "2026-09-02 00:00:00")));

        Assertions.assertTrue(PartitionCastPredicatePruner.isBindableType(VarcharType.VARCHAR));
        Assertions.assertTrue(PartitionCastPredicatePruner.isBindableType(IntegerType.INT));
        Assertions.assertTrue(PartitionCastPredicatePruner.isBindableType(DateType.DATE));
        Assertions.assertFalse(PartitionCastPredicatePruner.isBindableType(DateType.DATETIME));
        Assertions.assertFalse(PartitionCastPredicatePruner.isBindableType(IntegerType.LARGEINT));
    }

    @Test
    public void testFunctionOverSeveralPartitionColumns() {
        ColumnRefOperator year = new ColumnRefOperator(7, VarcharType.VARCHAR, "year", true);
        ColumnRefOperator month = new ColumnRefOperator(8, VarcharType.VARCHAR, "month", true);
        ColumnRefOperator day = new ColumnRefOperator(9, VarcharType.VARCHAR, "day", true);
        Function concatFn = ExprUtils.getBuiltinFunction(FunctionSet.CONCAT, new Type[] {VarcharType.VARCHAR},
                Function.CompareMode.IS_NONSTRICT_SUPERTYPE_OF);
        Assertions.assertNotNull(concatFn);
        // CAST(concat(year, month, day) AS INT) = 20260901
        ScalarOperator concatCast = eq(new CastOperator(IntegerType.INT,
                        new CallOperator(FunctionSet.CONCAT, VarcharType.VARCHAR, List.of(year, month, day), concatFn)),
                ConstantOperator.createInt(20260901));
        Map<String, String> match = new HashMap<>(Map.of("year", "2026", "month", "09", "day", "01"));
        Map<String, String> other = new HashMap<>(Map.of("year", "2026", "month", "09", "day", "02"));
        Assertions.assertTrue(PartitionCastPredicatePruner.partitionMayMatch(List.of(concatCast), match));
        Assertions.assertFalse(PartitionCastPredicatePruner.partitionMayMatch(List.of(concatCast), other));
        Assertions.assertTrue(PartitionCastPredicatePruner.partitionDefinitelyMatches(List.of(concatCast), match));

        // the value 'null' stands for a NULL partition (a scanner reads it as NULL): kept, never a definite match
        Map<String, String> nullString = new HashMap<>(Map.of("year", "2026", "month", "09", "day", "null"));
        Assertions.assertTrue(PartitionCastPredicatePruner.partitionMayMatch(List.of(concatCast), nullString));
        Assertions.assertFalse(PartitionCastPredicatePruner.partitionDefinitelyMatches(List.of(concatCast),
                nullString));
        ScalarOperator concatEq = eq(new CallOperator(FunctionSet.CONCAT, VarcharType.VARCHAR, List.of(year, day),
                concatFn), ConstantOperator.createVarchar("x"));
        Assertions.assertTrue(PartitionCastPredicatePruner.partitionMayMatch(List.of(concatEq),
                new HashMap<>(Map.of("year", "2026", "day", "null"))));

        // a column without a value is unknown: kept. A NULL value makes the concat NULL: pruned, never a definite match
        Map<String, String> nullDay = new HashMap<>(Map.of("year", "2026", "month", "09"));
        Assertions.assertTrue(PartitionCastPredicatePruner.partitionMayMatch(List.of(concatCast), nullDay));
        nullDay.put("day", null);
        Assertions.assertFalse(PartitionCastPredicatePruner.partitionMayMatch(List.of(concatCast), nullDay));
        Assertions.assertFalse(PartitionCastPredicatePruner.partitionDefinitelyMatches(List.of(concatCast), nullDay));

        // concat(year, '-', month, '-', day) IN ('2026-09-01', '2026-10-01')
        ScalarOperator concatIn = new InPredicateOperator(false,
                new CallOperator(FunctionSet.CONCAT, VarcharType.VARCHAR,
                        List.of(year, ConstantOperator.createVarchar("-"), month, ConstantOperator.createVarchar("-"),
                                day), concatFn),
                ConstantOperator.createVarchar("2026-09-01"), ConstantOperator.createVarchar("2026-10-01"));
        Assertions.assertTrue(PartitionCastPredicatePruner.partitionMayMatch(List.of(concatIn), match));
        Assertions.assertFalse(PartitionCastPredicatePruner.partitionMayMatch(List.of(concatIn), other));
    }

>>>>>>> f22855b ([BugFix] Fix Iceberg metadata DELETE with an OR of casts and prune LIST partitions by expressions (#88184))
    private Map<String, String> singletonMap(String k, String v) {
        Map<String, String> map = new HashMap<>();
        map.put(k, v);
        return map;
    }
}