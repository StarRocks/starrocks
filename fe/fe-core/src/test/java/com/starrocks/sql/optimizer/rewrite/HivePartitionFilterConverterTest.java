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
import com.google.common.collect.Lists;
import com.starrocks.catalog.Column;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.type.DateType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.VarcharType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.Map;
import java.util.Optional;

public class HivePartitionFilterConverterTest {
    private final ColumnRefOperator dateStrRef = new ColumnRefOperator(1, VarcharType.VARCHAR, "s_date", true);
    private final ColumnRefOperator pidIntRef = new ColumnRefOperator(2, IntegerType.INT, "u_pid", true);
    private final ColumnRefOperator eventStrRef = new ColumnRefOperator(3, VarcharType.VARCHAR, "b_event", true);
    private final ColumnRefOperator nonPartStrRef = new ColumnRefOperator(4, VarcharType.VARCHAR, "u_id", true);
    private final ColumnRefOperator realDateRef = new ColumnRefOperator(5, DateType.DATE, "d_date", true);
    private final ColumnRefOperator badIdentRef = new ColumnRefOperator(6, VarcharType.VARCHAR, "bad-name", true);

    private final Map<ColumnRefOperator, Column> partitionColumns = ImmutableMap.of(
            dateStrRef, new Column("s_date", VarcharType.VARCHAR),
            pidIntRef, new Column("u_pid", IntegerType.INT),
            eventStrRef, new Column("b_event", VarcharType.VARCHAR),
            realDateRef, new Column("d_date", DateType.DATE),
            badIdentRef, new Column("bad-name", VarcharType.VARCHAR));

    @Test
    public void testConvertStringEqualityAndIn() {
        Assertions.assertEquals(
                Optional.of("s_date = \"2026-05-25\""),
                HivePartitionFilterConverter.convert(
                        BinaryPredicateOperator.eq(dateStrRef, ConstantOperator.createVarchar("2026-05-25")),
                        partitionColumns));

        // Commuted constant = column equality
        Assertions.assertEquals(
                Optional.of("s_date = \"2026-05-25\""),
                HivePartitionFilterConverter.convert(
                        BinaryPredicateOperator.eq(ConstantOperator.createVarchar("2026-05-25"), dateStrRef),
                        partitionColumns));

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
    }

    @Test
    public void testPartialAndAndStrictOr() {
        // Partial AND converts supported STRING predicates and drops unsupported INT/range/!=/non-partition conjuncts
        ScalarOperator partialAnd = new CompoundPredicateOperator(
                CompoundPredicateOperator.CompoundType.AND,
                Lists.newArrayList(
                        BinaryPredicateOperator.ge(dateStrRef, ConstantOperator.createVarchar("2026-05-25")),
                        BinaryPredicateOperator.eq(pidIntRef, ConstantOperator.createInt(3091)),
                        new InPredicateOperator(false, eventStrRef,
                                ConstantOperator.createVarchar("app_create"),
                                ConstantOperator.createVarchar("app_timer")),
                        BinaryPredicateOperator.ne(nonPartStrRef, ConstantOperator.createVarchar(""))));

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
    }

    @Test
    public void testStringLiteralQuotingAndEscapeRejection() {
        // Double quote inside literal falls back to single-quoted HMS literal
        Assertions.assertEquals(
                Optional.of("b_event = 'say \"hi\"'"),
                HivePartitionFilterConverter.convert(
                        BinaryPredicateOperator.eq(eventStrRef, ConstantOperator.createVarchar("say \"hi\"")),
                        partitionColumns));

        // Literal containing both single and double quotes is declined
        Assertions.assertTrue(HivePartitionFilterConverter.convert(
                BinaryPredicateOperator.eq(eventStrRef, ConstantOperator.createVarchar("a\"b'c")),
                partitionColumns).isEmpty());

        // Backslash and control-char literals are declined (and reject an entire IN or OR, but allow partial AND)
        ScalarOperator backslashEq = BinaryPredicateOperator.eq(
                dateStrRef, ConstantOperator.createVarchar("2026-05-25\\"));
        Assertions.assertTrue(HivePartitionFilterConverter.convert(backslashEq, partitionColumns).isEmpty());

        Assertions.assertTrue(HivePartitionFilterConverter.convert(
                BinaryPredicateOperator.eq(dateStrRef, ConstantOperator.createVarchar("line1\nline2")),
                partitionColumns).isEmpty());

        Assertions.assertTrue(HivePartitionFilterConverter.convert(
                new InPredicateOperator(false, dateStrRef,
                        ConstantOperator.createVarchar("2026-05-25"),
                        ConstantOperator.createVarchar("2026-05-26\\")),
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
}
