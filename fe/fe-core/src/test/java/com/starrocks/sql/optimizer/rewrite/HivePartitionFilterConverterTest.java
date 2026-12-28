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

import com.google.common.collect.ImmutableMap;
import com.starrocks.catalog.Column;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.type.DateType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.Type;
import com.starrocks.type.TypeFactory;
import com.starrocks.type.VarcharType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public class HivePartitionFilterConverterTest {
    private final ColumnRefOperator dateStrRef = new ColumnRefOperator(1, VarcharType.VARCHAR, "s_date", true);
    private final ColumnRefOperator pidIntRef = new ColumnRefOperator(2, IntegerType.INT, "u_pid", true);
    private final ColumnRefOperator eventStrRef = new ColumnRefOperator(3, VarcharType.VARCHAR, "b_event", true);
    private final ColumnRefOperator nonPartStrRef = new ColumnRefOperator(4, VarcharType.VARCHAR, "u_id", true);
    private final ColumnRefOperator realDateRef = new ColumnRefOperator(5, DateType.DATE, "d_date", true);
    private final ColumnRefOperator badIdentRef = new ColumnRefOperator(6, VarcharType.VARCHAR, "bad-name", true);
    private final ColumnRefOperator leadingUnderscoreRef = new ColumnRefOperator(7, VarcharType.VARCHAR, "_dt", true);
    private final ColumnRefOperator keywordAndRef = new ColumnRefOperator(8, VarcharType.VARCHAR, "and", true);
    private final ColumnRefOperator keywordUpperOrRef = new ColumnRefOperator(9, VarcharType.VARCHAR, "OR", true);
    private final ColumnRefOperator keywordStructRef = new ColumnRefOperator(10, VarcharType.VARCHAR, "Struct", true);
    private final Type hiveStringType = TypeFactory.createDefaultCatalogString();
    private final Type charPartType = TypeFactory.createCharType(10);
    private final Type boundedVarcharPartType = TypeFactory.createVarcharType(64);
    private final Type maxHiveVarcharPartType = TypeFactory.createVarcharType(65535 * 4);
    private final ColumnRefOperator catalogStringRef = new ColumnRefOperator(11, hiveStringType, "p_str", true);
    private final ColumnRefOperator charPartRef = new ColumnRefOperator(12, charPartType, "p_char", true);
    private final ColumnRefOperator boundedVarcharRef =
            new ColumnRefOperator(13, boundedVarcharPartType, "p_varchar", true);
    private final ColumnRefOperator maxHiveVarcharRef =
            new ColumnRefOperator(14, maxHiveVarcharPartType, "p_varchar_max", true);

    private final Map<ColumnRefOperator, Column> partitionColumns = ImmutableMap.<ColumnRefOperator, Column>builder()
            .put(dateStrRef, new Column("s_date", VarcharType.VARCHAR))
            .put(pidIntRef, new Column("u_pid", IntegerType.INT))
            .put(eventStrRef, new Column("b_event", VarcharType.VARCHAR))
            .put(realDateRef, new Column("d_date", DateType.DATE))
            .put(badIdentRef, new Column("bad-name", VarcharType.VARCHAR))
            .put(leadingUnderscoreRef, new Column("_dt", VarcharType.VARCHAR))
            .put(keywordAndRef, new Column("and", VarcharType.VARCHAR))
            .put(keywordUpperOrRef, new Column("OR", VarcharType.VARCHAR))
            .put(keywordStructRef, new Column("Struct", VarcharType.VARCHAR))
            .put(catalogStringRef, new Column("p_str", hiveStringType))
            .put(charPartRef, new Column("p_char", charPartType))
            .put(boundedVarcharRef, new Column("p_varchar", boundedVarcharPartType))
            .put(maxHiveVarcharRef, new Column("p_varchar_max", maxHiveVarcharPartType))
            .build();

    @Test
    public void testConvertStringEqualityAndIn() {
        Assertions.assertEquals(
                Optional.of("s_date = \"2026-05-25\""),
                HivePartitionFilterConverter.convert(
                        BinaryPredicateOperator.eq(dateStrRef, ConstantOperator.createVarchar("2026-05-25")),
                        partitionColumns));

        // Unnormalized constant = column equality is declined to match ListPartitionPruner#evalBinaryPredicate
        Assertions.assertTrue(HivePartitionFilterConverter.convert(
                BinaryPredicateOperator.eq(ConstantOperator.createVarchar("2026-05-25"), dateStrRef),
                partitionColumns).isEmpty());

        // Single-element IN simplifies to equality
        Assertions.assertEquals(
                Optional.of("b_event = \"app_create\""),
                HivePartitionFilterConverter.convert(
                        new InPredicateOperator(false, eventStrRef, ConstantOperator.createVarchar("app_create")),
                        partitionColumns));

        // Multi-element IN
        Assertions.assertEquals(
                Optional.of("(b_event = \"app_create\" or b_event = \"app_timer\")"),
                HivePartitionFilterConverter.convert(
                        new InPredicateOperator(false, eventStrRef,
                                ConstantOperator.createVarchar("app_create"),
                                ConstantOperator.createVarchar("app_timer")),
                        partitionColumns));
    }

    @Test
    public void testRejectsRangeNotEqualAndNonStringPartitionColumns() {
        // != and range predicates on STRING are excluded
        Assertions.assertTrue(HivePartitionFilterConverter.convert(
                BinaryPredicateOperator.ne(dateStrRef, ConstantOperator.createVarchar("2026-05-25")),
                partitionColumns).isEmpty());
        Assertions.assertTrue(HivePartitionFilterConverter.convert(
                BinaryPredicateOperator.ge(dateStrRef, ConstantOperator.createVarchar("2026-05-25")),
                partitionColumns).isEmpty());
        Assertions.assertTrue(HivePartitionFilterConverter.convert(
                BinaryPredicateOperator.lt(dateStrRef, ConstantOperator.createVarchar("2026-05-26")),
                partitionColumns).isEmpty());

        // Hive STRING (VarcharType(CATALOG_MAX_VARCHAR_LENGTH)) is accepted
        Assertions.assertEquals(
                Optional.of("p_str = \"2026-05-25\""),
                HivePartitionFilterConverter.convert(
                        BinaryPredicateOperator.eq(catalogStringRef, ConstantOperator.createVarchar("2026-05-25")),
                        partitionColumns));

        // Hive CHAR(n) and bounded VARCHAR(n) partition columns are rejected (HMS only accepts STRING)
        Assertions.assertTrue(HivePartitionFilterConverter.convert(
                BinaryPredicateOperator.eq(charPartRef, ConstantOperator.createVarchar("abc")),
                partitionColumns).isEmpty());
        Assertions.assertTrue(HivePartitionFilterConverter.convert(
                new InPredicateOperator(false, charPartRef,
                        ConstantOperator.createVarchar("a"), ConstantOperator.createVarchar("b")),
                partitionColumns).isEmpty());
        Assertions.assertTrue(HivePartitionFilterConverter.convert(
                BinaryPredicateOperator.eq(boundedVarcharRef, ConstantOperator.createVarchar("abc")),
                partitionColumns).isEmpty());
        Assertions.assertTrue(HivePartitionFilterConverter.convert(
                BinaryPredicateOperator.eq(maxHiveVarcharRef, ConstantOperator.createVarchar("abc")),
                partitionColumns).isEmpty());

        // INT and DATE partition columns are excluded
        Assertions.assertTrue(HivePartitionFilterConverter.convert(
                BinaryPredicateOperator.eq(pidIntRef, ConstantOperator.createInt(3091)),
                partitionColumns).isEmpty());
        Assertions.assertTrue(HivePartitionFilterConverter.convert(
                new InPredicateOperator(false, pidIntRef,
                        ConstantOperator.createInt(1), ConstantOperator.createInt(2)),
                partitionColumns).isEmpty());
        Assertions.assertTrue(HivePartitionFilterConverter.convert(
                BinaryPredicateOperator.eq(
                        realDateRef, ConstantOperator.createDate(LocalDateTime.of(2026, 5, 25, 0, 0))),
                partitionColumns).isEmpty());

        // NOT, NOT IN, NULL constants, and unsupported Hive identifiers are excluded
        Assertions.assertTrue(HivePartitionFilterConverter.convert(
                new InPredicateOperator(true, eventStrRef, ConstantOperator.createVarchar("app_create")),
                partitionColumns).isEmpty());
        Assertions.assertTrue(HivePartitionFilterConverter.convert(
                new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.NOT,
                        BinaryPredicateOperator.eq(dateStrRef, ConstantOperator.createVarchar("2026-05-25"))),
                partitionColumns).isEmpty());
        Assertions.assertTrue(HivePartitionFilterConverter.convert(
                BinaryPredicateOperator.eq(dateStrRef, ConstantOperator.createNull(VarcharType.VARCHAR)),
                partitionColumns).isEmpty());
        Assertions.assertTrue(HivePartitionFilterConverter.convert(
                BinaryPredicateOperator.eq(badIdentRef, ConstantOperator.createVarchar("v")),
                partitionColumns).isEmpty());
        // Leading underscore and Hive Filter.g reserved keywords (case-insensitive) are excluded
        Assertions.assertTrue(HivePartitionFilterConverter.convert(
                BinaryPredicateOperator.eq(leadingUnderscoreRef, ConstantOperator.createVarchar("2026-05-25")),
                partitionColumns).isEmpty());
        Assertions.assertTrue(HivePartitionFilterConverter.convert(
                BinaryPredicateOperator.eq(keywordAndRef, ConstantOperator.createVarchar("v")),
                partitionColumns).isEmpty());
        Assertions.assertTrue(HivePartitionFilterConverter.convert(
                BinaryPredicateOperator.eq(keywordUpperOrRef, ConstantOperator.createVarchar("v")),
                partitionColumns).isEmpty());
        Assertions.assertTrue(HivePartitionFilterConverter.convert(
                BinaryPredicateOperator.eq(keywordStructRef, ConstantOperator.createVarchar("v")),
                partitionColumns).isEmpty());
    }

    @Test
    public void testPartialAndAndStrictOr() {
        // Partial AND converts supported STRING predicates and drops unsupported INT/range/!=/non-partition conjuncts
        ScalarOperator partialAnd = Utils.compoundAnd(
                BinaryPredicateOperator.ge(dateStrRef, ConstantOperator.createVarchar("2026-05-25")),
                BinaryPredicateOperator.eq(pidIntRef, ConstantOperator.createInt(3091)),
                new InPredicateOperator(false, eventStrRef,
                        ConstantOperator.createVarchar("app_create"),
                        ConstantOperator.createVarchar("app_timer")),
                BinaryPredicateOperator.ne(nonPartStrRef, ConstantOperator.createVarchar("")));

        Assertions.assertEquals(
                Optional.of("(b_event = \"app_create\" or b_event = \"app_timer\")"),
                HivePartitionFilterConverter.convert(partialAnd, partitionColumns));

        // Compound OR + AND across STRING columns when all OR branches convert
        ScalarOperator validOrAnd = new CompoundPredicateOperator(
                CompoundPredicateOperator.CompoundType.AND,
                new CompoundPredicateOperator(
                        CompoundPredicateOperator.CompoundType.OR,
                        BinaryPredicateOperator.eq(dateStrRef, ConstantOperator.createVarchar("2026-05-25")),
                        BinaryPredicateOperator.eq(dateStrRef, ConstantOperator.createVarchar("2026-05-26"))),
                BinaryPredicateOperator.eq(eventStrRef, ConstantOperator.createVarchar("app_create")));

        Assertions.assertEquals(
                Optional.of("((s_date = \"2026-05-25\" or s_date = \"2026-05-26\") and b_event = \"app_create\")"),
                HivePartitionFilterConverter.convert(validOrAnd, partitionColumns));

        // OR fails if any branch is non-partition, INT, or range
        Assertions.assertTrue(HivePartitionFilterConverter.convert(
                new CompoundPredicateOperator(
                        CompoundPredicateOperator.CompoundType.OR,
                        BinaryPredicateOperator.eq(dateStrRef, ConstantOperator.createVarchar("2026-05-25")),
                        BinaryPredicateOperator.eq(nonPartStrRef, ConstantOperator.createVarchar("user1"))),
                partitionColumns).isEmpty());
        Assertions.assertTrue(HivePartitionFilterConverter.convert(
                new CompoundPredicateOperator(
                        CompoundPredicateOperator.CompoundType.OR,
                        BinaryPredicateOperator.eq(dateStrRef, ConstantOperator.createVarchar("2026-05-25")),
                        BinaryPredicateOperator.eq(pidIntRef, ConstantOperator.createInt(1))),
                partitionColumns).isEmpty());

        // Partial AND dropping is forbidden inside OR (preserves ScanAppliedConjuncts#prunedPartitions contract)
        ScalarOperator partialAndInsideOrNonPart = new CompoundPredicateOperator(
                CompoundPredicateOperator.CompoundType.OR,
                new CompoundPredicateOperator(
                        CompoundPredicateOperator.CompoundType.AND,
                        BinaryPredicateOperator.eq(dateStrRef, ConstantOperator.createVarchar("2026-05-25")),
                        BinaryPredicateOperator.eq(nonPartStrRef, ConstantOperator.createVarchar("user1"))),
                BinaryPredicateOperator.eq(dateStrRef, ConstantOperator.createVarchar("2026-05-26")));
        Assertions.assertTrue(
                HivePartitionFilterConverter.convert(partialAndInsideOrNonPart, partitionColumns).isEmpty());

        ScalarOperator partialAndInsideOrIntPart = new CompoundPredicateOperator(
                CompoundPredicateOperator.CompoundType.OR,
                new CompoundPredicateOperator(
                        CompoundPredicateOperator.CompoundType.AND,
                        BinaryPredicateOperator.eq(dateStrRef, ConstantOperator.createVarchar("2026-05-25")),
                        BinaryPredicateOperator.eq(pidIntRef, ConstantOperator.createInt(1))),
                BinaryPredicateOperator.eq(dateStrRef, ConstantOperator.createVarchar("2026-05-26")));
        Assertions.assertTrue(
                HivePartitionFilterConverter.convert(partialAndInsideOrIntPart, partitionColumns).isEmpty());

        // Wholly convertible AND inside OR over STRING partition columns still converts
        ScalarOperator wholeAndInsideOr = new CompoundPredicateOperator(
                CompoundPredicateOperator.CompoundType.OR,
                new CompoundPredicateOperator(
                        CompoundPredicateOperator.CompoundType.AND,
                        BinaryPredicateOperator.eq(dateStrRef, ConstantOperator.createVarchar("2026-05-25")),
                        BinaryPredicateOperator.eq(eventStrRef, ConstantOperator.createVarchar("app_create"))),
                new CompoundPredicateOperator(
                        CompoundPredicateOperator.CompoundType.AND,
                        BinaryPredicateOperator.eq(dateStrRef, ConstantOperator.createVarchar("2026-05-26")),
                        BinaryPredicateOperator.eq(eventStrRef, ConstantOperator.createVarchar("app_timer"))));
        Assertions.assertEquals(
                Optional.of("((s_date = \"2026-05-25\" and b_event = \"app_create\") or "
                        + "(s_date = \"2026-05-26\" and b_event = \"app_timer\"))"),
                HivePartitionFilterConverter.convert(wholeAndInsideOr, partitionColumns));

        // Top-level AND still pushes sibling exact conjunct alongside a declined mixed-OR conjunct
        ScalarOperator topLevelAndWithDeclinedOr = new CompoundPredicateOperator(
                CompoundPredicateOperator.CompoundType.AND,
                partialAndInsideOrNonPart,
                new InPredicateOperator(false, eventStrRef,
                        ConstantOperator.createVarchar("app_create"),
                        ConstantOperator.createVarchar("app_timer")));
        Assertions.assertEquals(
                Optional.of("(b_event = \"app_create\" or b_event = \"app_timer\")"),
                HivePartitionFilterConverter.convert(topLevelAndWithDeclinedOr, partitionColumns));

        // Derived range conjuncts (isFromPredicateRangeDerive) are skipped so ScanAppliedConjuncts stays exact
        InPredicateOperator derivedIn = new InPredicateOperator(false, dateStrRef,
                ConstantOperator.createVarchar("2026-05-25"),
                ConstantOperator.createVarchar("2026-05-26"));
        derivedIn.setFromPredicateRangeDerive(true);
        Assertions.assertTrue(HivePartitionFilterConverter.convert(derivedIn, partitionColumns).isEmpty());

        ScalarOperator derivedWithExactSibling = new CompoundPredicateOperator(
                CompoundPredicateOperator.CompoundType.AND,
                derivedIn,
                BinaryPredicateOperator.eq(eventStrRef, ConstantOperator.createVarchar("app_create")));
        Assertions.assertEquals(
                Optional.of("b_event = \"app_create\""),
                HivePartitionFilterConverter.convert(derivedWithExactSibling, partitionColumns));
    }

    @Test
    public void testStringLiteralQuotingAndEscapeRejection() {
        // Safe non-ASCII and space literals convert cleanly
        Assertions.assertEquals(
                Optional.of("b_event = \"us-east-1 prod\""),
                HivePartitionFilterConverter.convert(
                        BinaryPredicateOperator.eq(eventStrRef, ConstantOperator.createVarchar("us-east-1 prod")),
                        partitionColumns));
        Assertions.assertEquals(
                Optional.of("b_event = \"中文\""),
                HivePartitionFilterConverter.convert(
                        BinaryPredicateOperator.eq(eventStrRef, ConstantOperator.createVarchar("中文")),
                        partitionColumns));

        // Empty strings, quotes, backslashes, control chars, and Hive partition-path escape characters
        // (escaped differently on DirectSQL vs JDO paths) are declined
        for (String unsafe : List.of("", "say \"hi\"", "it's", "a\"b'c", "2026-05-25\\", "line1\nline2",
                "a/b", "a:b", "a=b", "a%b", "a#b", "a*b", "a?b", "a[0]", "a{1}")) {
            Assertions.assertTrue(HivePartitionFilterConverter.convert(
                    BinaryPredicateOperator.eq(eventStrRef, ConstantOperator.createVarchar(unsafe)),
                    partitionColumns).isEmpty(), "Expected unsafe literal to be declined: " + unsafe);
        }

        ScalarOperator backslashEq = BinaryPredicateOperator.eq(
                dateStrRef, ConstantOperator.createVarchar("2026-05-25\\"));
        Assertions.assertTrue(HivePartitionFilterConverter.convert(
                new InPredicateOperator(false, dateStrRef,
                        ConstantOperator.createVarchar("2026-05-25"),
                        ConstantOperator.createVarchar("2026-05-26/01")),
                partitionColumns).isEmpty());

        ScalarOperator safeEq = BinaryPredicateOperator.eq(
                eventStrRef, ConstantOperator.createVarchar("app_create"));
        Assertions.assertEquals(
                Optional.of("b_event = \"app_create\""),
                HivePartitionFilterConverter.convert(
                        new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.AND, safeEq, backslashEq),
                        partitionColumns));
        Assertions.assertTrue(HivePartitionFilterConverter.convert(
                new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR, safeEq, backslashEq),
                partitionColumns).isEmpty());
    }

    @Test
    public void testInDeduplicationAndPredicateCountCap() {
        // Duplicate IN values are deduplicated and single-distinct IN simplifies to equality
        Assertions.assertEquals(
                Optional.of("b_event = \"app_create\""),
                HivePartitionFilterConverter.convert(
                        new InPredicateOperator(false, eventStrRef,
                                ConstantOperator.createVarchar("app_create"),
                                ConstantOperator.createVarchar("app_create")),
                        partitionColumns));
        Assertions.assertEquals(
                Optional.of("(b_event = \"app_create\" or b_event = \"app_timer\")"),
                HivePartitionFilterConverter.convert(
                        new InPredicateOperator(false, eventStrRef,
                                ConstantOperator.createVarchar("app_create"),
                                ConstantOperator.createVarchar("app_timer"),
                                ConstantOperator.createVarchar("app_create")),
                        partitionColumns));

        int cap = HivePartitionFilterConverter.MAX_FILTER_PREDICATES;
        // Exact cap of distinct IN values (plus duplicates) succeeds
        List<ScalarOperator> atCapChildren = new ArrayList<>();
        atCapChildren.add(eventStrRef);
        for (int i = 0; i < cap; i++) {
            atCapChildren.add(ConstantOperator.createVarchar("v" + i));
        }
        atCapChildren.add(ConstantOperator.createVarchar("v0"));
        InPredicateOperator atCapIn = new InPredicateOperator(false, atCapChildren);
        Assertions.assertTrue(HivePartitionFilterConverter.convert(atCapIn, partitionColumns).isPresent());

        // Exceeding cap returns Optional.empty()
        List<ScalarOperator> overCapChildren = new ArrayList<>(atCapChildren);
        overCapChildren.add(ConstantOperator.createVarchar("v" + cap));
        InPredicateOperator overCapIn = new InPredicateOperator(false, overCapChildren);
        Assertions.assertTrue(HivePartitionFilterConverter.convert(overCapIn, partitionColumns).isEmpty());

        // Partial AND keeps smaller predicate when sibling IN exceeds cap
        ScalarOperator safeEq = BinaryPredicateOperator.eq(dateStrRef, ConstantOperator.createVarchar("2026-05-25"));
        Assertions.assertEquals(
                Optional.of("s_date = \"2026-05-25\""),
                HivePartitionFilterConverter.convert(
                        new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.AND, overCapIn, safeEq),
                        partitionColumns));

        // Partial AND stops adding conjuncts once total predicate budget is exhausted
        Assertions.assertEquals(
                HivePartitionFilterConverter.convert(atCapIn, partitionColumns),
                HivePartitionFilterConverter.convert(
                        new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.AND, atCapIn, safeEq),
                        partitionColumns));

        // OR rejects the entire predicate when combined branches exceed the total predicate budget
        Assertions.assertTrue(HivePartitionFilterConverter.convert(
                new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR, atCapIn, safeEq),
                partitionColumns).isEmpty());

        // AND of two INs whose sum exceeds cap keeps the first bounded conjunct
        List<ScalarOperator> halfPlusChildren = new ArrayList<>();
        halfPlusChildren.add(dateStrRef);
        for (int i = 0; i < cap / 2 + 1; i++) {
            halfPlusChildren.add(ConstantOperator.createVarchar("d" + i));
        }
        InPredicateOperator halfPlusDateIn = new InPredicateOperator(false, halfPlusChildren);
        List<ScalarOperator> halfPlusEventChildren = new ArrayList<>();
        halfPlusEventChildren.add(eventStrRef);
        for (int i = 0; i < cap / 2 + 1; i++) {
            halfPlusEventChildren.add(ConstantOperator.createVarchar("e" + i));
        }
        InPredicateOperator halfPlusEventIn = new InPredicateOperator(false, halfPlusEventChildren);

        Assertions.assertEquals(
                HivePartitionFilterConverter.convert(halfPlusDateIn, partitionColumns),
                HivePartitionFilterConverter.convert(
                        new CompoundPredicateOperator(
                                CompoundPredicateOperator.CompoundType.AND, halfPlusDateIn, halfPlusEventIn),
                        partitionColumns));
        Assertions.assertTrue(HivePartitionFilterConverter.convert(
                new CompoundPredicateOperator(
                        CompoundPredicateOperator.CompoundType.OR, halfPlusDateIn, halfPlusEventIn),
                partitionColumns).isEmpty());
    }
}
