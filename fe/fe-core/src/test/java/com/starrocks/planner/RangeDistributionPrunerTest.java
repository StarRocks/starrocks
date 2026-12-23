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

package com.starrocks.planner;

import com.baidu.bjf.remoting.protobuf.Codec;
import com.baidu.bjf.remoting.protobuf.ProtobufProxy;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.protobuf.CodedOutputStream;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.LocalTablet;
import com.starrocks.catalog.StringVariant;
import com.starrocks.catalog.Tablet;
import com.starrocks.catalog.TabletRange;
import com.starrocks.catalog.Tuple;
import com.starrocks.catalog.Variant;
import com.starrocks.common.Config;
import com.starrocks.common.Range;
import com.starrocks.proto.TabletRangePB;
import com.starrocks.proto.TuplePB;
import com.starrocks.proto.VariantPB;
import com.starrocks.proto.VariantTypePB;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.ast.expression.NullLiteral;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.ast.expression.VarBinaryLiteral;
import com.starrocks.type.BooleanType;
import com.starrocks.type.DateType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.TypeSerializer;
import com.starrocks.type.VarbinaryType;
import com.starrocks.type.VarcharType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

public class RangeDistributionPrunerTest {

    @Test
    public void testSingleColumnEqualityPrune() {
        Column k1 = new Column("k1", IntegerType.INT, false);

        List<Tablet> tablets = Lists.newArrayList();
        tablets.add(createTablet(1L, "0", "9", k1));
        tablets.add(createTablet(2L, "10", "19", k1));
        tablets.add(createTablet(3L, "20", "29", k1));

        PartitionColumnFilter filter = new PartitionColumnFilter();
        filter.setLowerBound(new StringLiteral("15"), true);
        filter.setUpperBound(new StringLiteral("15"), true);

        Map<String, PartitionColumnFilter> filters = Maps.newHashMap();
        filters.put("k1", filter);

        RangeDistributionPruner pruner =
                new RangeDistributionPruner(tablets, Lists.newArrayList(k1), filters);

        Collection<Long> result = pruner.prune();
        Assertions.assertEquals(Collections.singleton(2L), new HashSet<>(result));
    }

    @Test
    public void testNoFilterReturnsAllTablets() {
        Column k1 = new Column("k1", IntegerType.INT, false);

        List<Tablet> tablets = Lists.newArrayList();
        tablets.add(createTablet(1L, "0", "9", k1));
        tablets.add(createTablet(2L, "10", "19", k1));
        tablets.add(createTablet(3L, "20", "29", k1));

        RangeDistributionPruner pruner =
                new RangeDistributionPruner(tablets, Lists.newArrayList(k1), Maps.newHashMap());

        Collection<Long> result = pruner.prune();
        Assertions.assertEquals(
                new HashSet<>(Lists.newArrayList(1L, 2L, 3L)),
                new HashSet<>(result));
    }

    @Test
    public void testInPredicatePrune() {
        Column k1 = new Column("k1", IntegerType.INT, false);

        List<Tablet> tablets = Lists.newArrayList();
        tablets.add(createTablet(1L, "0", "9", k1));
        tablets.add(createTablet(2L, "10", "19", k1));
        tablets.add(createTablet(3L, "20", "29", k1));

        PartitionColumnFilter filter = new PartitionColumnFilter();
        List<LiteralExpr> inValues = Lists.newArrayList();
        inValues.add(new StringLiteral("5"));   // tablet 1
        inValues.add(new StringLiteral("25"));  // tablet 3
        filter.setInPredicateLiterals(inValues);

        Map<String, PartitionColumnFilter> filters = Maps.newHashMap();
        filters.put("k1", filter);

        RangeDistributionPruner pruner =
                new RangeDistributionPruner(tablets, Lists.newArrayList(k1), filters);

        Collection<Long> result = pruner.prune();
        Assertions.assertEquals(
                new HashSet<>(Lists.newArrayList(1L, 3L)),
                new HashSet<>(result));
    }

    @Test
    public void testTwoColumnsDateAndIntWithInAndRange() {
        Column dateCol = new Column("d", DateType.DATE, false);
        Column intCol = new Column("k", IntegerType.INT, false);
        List<Column> columns = Lists.newArrayList(dateCol, intCol);

        List<Tablet> tablets = Lists.newArrayList();
        // d = 2024-01-01/02/03/04, k in [0, 99]
        tablets.add(createTablet(1L, Lists.newArrayList("2024-01-01", "0"),
                Lists.newArrayList("2024-01-01", "99"), columns));
        tablets.add(createTablet(2L, Lists.newArrayList("2024-01-02", "0"),
                Lists.newArrayList("2024-01-02", "99"), columns));
        tablets.add(createTablet(3L, Lists.newArrayList("2024-01-03", "0"),
                Lists.newArrayList("2024-01-03", "99"), columns));
        tablets.add(createTablet(4L, Lists.newArrayList("2024-01-04", "0"),
                Lists.newArrayList("2024-01-04", "99"), columns));

        // d in ('2024-01-02', '2024-01-03')
        PartitionColumnFilter dFilter = new PartitionColumnFilter();
        List<LiteralExpr> dInValues = Lists.newArrayList();
        dInValues.add(new StringLiteral("2024-01-02"));
        dInValues.add(new StringLiteral("2024-01-03"));
        dFilter.setInPredicateLiterals(dInValues);

        // and k between 50 and 150
        PartitionColumnFilter kFilter = new PartitionColumnFilter();
        kFilter.setLowerBound(new StringLiteral("50"), true);
        kFilter.setUpperBound(new StringLiteral("150"), true);

        Map<String, PartitionColumnFilter> filters = Maps.newHashMap();
        filters.put("d", dFilter);
        filters.put("k", kFilter);

        RangeDistributionPruner pruner =
                new RangeDistributionPruner(tablets, columns, filters);

        Set<Long> result = pruner.prune().stream().collect(Collectors.toSet());
        Assertions.assertEquals(
                new HashSet<>(Lists.newArrayList(2L, 3L)),
                result);
    }

    @Test
    public void testTwoColumnsStringAndBooleanInPredicate() {
        Column flagCol = new Column("flag", BooleanType.BOOLEAN, false);
        Column nameCol = new Column("name", VarcharType.VARCHAR, false);
        List<Column> columns = Lists.newArrayList(flagCol, nameCol);

        List<Tablet> tablets = Lists.newArrayList();
        // tablet 1: flag = false, name in ['a', 'z']
        tablets.add(createTablet(1L, Lists.newArrayList("false", "a"),
                Lists.newArrayList("false", "z"), columns));
        // tablet 2: flag = true, name in ['a', 'z']
        tablets.add(createTablet(2L, Lists.newArrayList("true", "a"),
                Lists.newArrayList("true", "z"), columns));

        // flag in (true)
        PartitionColumnFilter flagFilter = new PartitionColumnFilter();
        List<LiteralExpr> flagInValues = Lists.newArrayList();
        flagInValues.add(new StringLiteral("true"));
        flagFilter.setInPredicateLiterals(flagInValues);

        // name in ('p', 'q')
        PartitionColumnFilter nameFilter = new PartitionColumnFilter();
        List<LiteralExpr> nameInValues = Lists.newArrayList();
        nameInValues.add(new StringLiteral("p"));
        nameInValues.add(new StringLiteral("q"));
        nameFilter.setInPredicateLiterals(nameInValues);

        Map<String, PartitionColumnFilter> filters = Maps.newHashMap();
        filters.put("flag", flagFilter);
        filters.put("name", nameFilter);

        RangeDistributionPruner pruner =
                new RangeDistributionPruner(tablets, columns, filters);

        Set<Long> result = pruner.prune().stream().collect(Collectors.toSet());
        Assertions.assertEquals(Collections.singleton(2L), result);
    }

    @Test
    public void testPrefixFilterStopsOnMissingSecondColumnFilter() {
        Column dateCol = new Column("d", DateType.DATE, false);
        Column intCol = new Column("k", IntegerType.INT, false);
        List<Column> columns = Lists.newArrayList(dateCol, intCol);

        List<Tablet> tablets = Lists.newArrayList();
        tablets.add(createTablet(1L, Lists.newArrayList("2024-01-01", "0"),
                Lists.newArrayList("2024-01-01", "99"), columns));
        tablets.add(createTablet(2L, Lists.newArrayList("2024-01-02", "0"),
                Lists.newArrayList("2024-01-02", "99"), columns));
        tablets.add(createTablet(3L, Lists.newArrayList("2024-01-03", "0"),
                Lists.newArrayList("2024-01-03", "99"), columns));
        tablets.add(createTablet(4L, Lists.newArrayList("2024-01-04", "0"),
                Lists.newArrayList("2024-01-04", "99"), columns));

        // Only filter on first column d between '2024-01-02' and '2024-01-03'
        PartitionColumnFilter dFilter = new PartitionColumnFilter();
        dFilter.setLowerBound(new StringLiteral("2024-01-02"), true);
        dFilter.setUpperBound(new StringLiteral("2024-01-03"), true);

        Map<String, PartitionColumnFilter> filters = Maps.newHashMap();
        filters.put("d", dFilter);

        RangeDistributionPruner pruner =
                new RangeDistributionPruner(tablets, columns, filters);

        Set<Long> result = pruner.prune().stream().collect(Collectors.toSet());
        Assertions.assertEquals(
                new HashSet<>(Lists.newArrayList(2L, 3L)),
                result);
    }

    @Test
    public void testSingleColumnDatetimeLowerAndUpperBound() {
        Column dt = new Column("dt", DateType.DATETIME, false);

        List<Tablet> tablets = Lists.newArrayList();
        tablets.add(createTablet(1L, "2024-01-01 00:00:00",
                "2024-01-01 23:59:59.999999", dt));
        tablets.add(createTablet(2L, "2024-01-02 00:00:00",
                "2024-01-02 23:59:59.999999", dt));
        tablets.add(createTablet(3L, "2024-01-03 00:00:00",
                "2024-01-03 23:59:59.999999", dt));

        // dt >= '2024-01-02'
        PartitionColumnFilter lowerOnly = new PartitionColumnFilter();
        lowerOnly.setLowerBound(new StringLiteral("2024-01-02 00:00:00"), true);

        Map<String, PartitionColumnFilter> filters = Maps.newHashMap();
        filters.put("dt", lowerOnly);

        RangeDistributionPruner lowerPruner =
                new RangeDistributionPruner(tablets, Lists.newArrayList(dt), filters);
        Set<Long> lowerResult = lowerPruner.prune().stream().collect(Collectors.toSet());
        Assertions.assertEquals(
                new HashSet<>(Lists.newArrayList(2L, 3L)),
                lowerResult);

        // dt <= '2024-01-02 23:59:59.999999'
        PartitionColumnFilter upperOnly = new PartitionColumnFilter();
        upperOnly.setUpperBound(new StringLiteral("2024-01-02 23:59:59.999999"), true);

        Map<String, PartitionColumnFilter> filters2 = Maps.newHashMap();
        filters2.put("dt", upperOnly);

        RangeDistributionPruner upperPruner =
                new RangeDistributionPruner(tablets, Lists.newArrayList(dt), filters2);
        Set<Long> upperResult = upperPruner.prune().stream().collect(Collectors.toSet());
        Assertions.assertEquals(
                new HashSet<>(Lists.newArrayList(1L, 2L)),
                upperResult);
    }

    @Test
    public void testEarlyStopNoPruningWhenComplexTooLarge() {
        Column x = new Column("x", IntegerType.INT, false);
        Column y = new Column("y", IntegerType.INT, false);
        List<Column> columns = Lists.newArrayList(x, y);

        // tablets cover x in {0,1,2}, y in {0,1}
        List<Tablet> tablets = Lists.newArrayList();
        tablets.add(createTablet(1L, Lists.newArrayList("0", "0"),
                Lists.newArrayList("0", "0"), columns));
        tablets.add(createTablet(2L, Lists.newArrayList("0", "1"),
                Lists.newArrayList("0", "1"), columns));
        tablets.add(createTablet(3L, Lists.newArrayList("1", "0"),
                Lists.newArrayList("1", "0"), columns));
        tablets.add(createTablet(4L, Lists.newArrayList("1", "1"),
                Lists.newArrayList("1", "1"), columns));
        tablets.add(createTablet(5L, Lists.newArrayList("2", "0"),
                Lists.newArrayList("2", "0"), columns));
        tablets.add(createTablet(6L, Lists.newArrayList("2", "1"),
                Lists.newArrayList("2", "1"), columns));

        PartitionColumnFilter xFilter = new PartitionColumnFilter();
        List<LiteralExpr> xInValues = Lists.newArrayList();
        xInValues.add(new StringLiteral("0"));
        xInValues.add(new StringLiteral("1"));
        xInValues.add(new StringLiteral("2"));
        xInValues.add(new StringLiteral("3"));
        xInValues.add(new StringLiteral("4"));
        xFilter.setInPredicateLiterals(xInValues);

        PartitionColumnFilter yFilter = new PartitionColumnFilter();
        List<LiteralExpr> yInValues = Lists.newArrayList();
        yInValues.add(new StringLiteral("0"));
        yInValues.add(new StringLiteral("1"));
        yInValues.add(new StringLiteral("2"));
        yInValues.add(new StringLiteral("3"));
        yInValues.add(new StringLiteral("4"));
        yFilter.setInPredicateLiterals(yInValues);

        Map<String, PartitionColumnFilter> filters = Maps.newHashMap();
        filters.put("x", xFilter);
        filters.put("y", yFilter);

        int oldDepth = Config.max_distribution_pruner_recursion_depth;
        try {
            // 5 (x) * 5 (y) = 25 > 3, so pruning should early-stop and return all tablets
            Config.max_distribution_pruner_recursion_depth = 3;
            RangeDistributionPruner pruner =
                    new RangeDistributionPruner(tablets, columns, filters);
            Set<Long> result = pruner.prune().stream().collect(Collectors.toSet());
            Assertions.assertEquals(
                    new HashSet<>(Lists.newArrayList(1L, 2L, 3L, 4L, 5L, 6L)),
                    result);
        } finally {
            Config.max_distribution_pruner_recursion_depth = oldDepth;
        }
    }

    @Test
    public void testEarlyStopUsesPrefixColumnsOnly() {
        Column x = new Column("x", IntegerType.INT, false);
        Column y = new Column("y", IntegerType.INT, false);
        List<Column> columns = Lists.newArrayList(x, y);

        // tablets cover x in {0,1,2}, y in {0,1}
        List<Tablet> tablets = Lists.newArrayList();
        tablets.add(createTablet(1L, Lists.newArrayList("0", "0"),
                Lists.newArrayList("0", "0"), columns));
        tablets.add(createTablet(2L, Lists.newArrayList("0", "1"),
                Lists.newArrayList("0", "1"), columns));
        tablets.add(createTablet(3L, Lists.newArrayList("1", "0"),
                Lists.newArrayList("1", "0"), columns));
        tablets.add(createTablet(4L, Lists.newArrayList("1", "1"),
                Lists.newArrayList("1", "1"), columns));
        tablets.add(createTablet(5L, Lists.newArrayList("2", "0"),
                Lists.newArrayList("2", "0"), columns));
        tablets.add(createTablet(6L, Lists.newArrayList("2", "1"),
                Lists.newArrayList("2", "1"), columns));

        PartitionColumnFilter xFilter = new PartitionColumnFilter();
        List<LiteralExpr> xInValues = Lists.newArrayList();
        xInValues.add(new StringLiteral("0"));
        xInValues.add(new StringLiteral("1"));
        xFilter.setInPredicateLiterals(xInValues);

        PartitionColumnFilter yFilter = new PartitionColumnFilter();
        List<LiteralExpr> yInValues = Lists.newArrayList();
        yInValues.add(new StringLiteral("0"));
        yInValues.add(new StringLiteral("1"));
        yInValues.add(new StringLiteral("2"));
        yInValues.add(new StringLiteral("3"));
        yFilter.setInPredicateLiterals(yInValues);

        Map<String, PartitionColumnFilter> filters = Maps.newHashMap();
        filters.put("x", xFilter);
        filters.put("y", yFilter);

        int oldDepth = Config.max_distribution_pruner_recursion_depth;
        try {
            // 2 (x) * 4 (y) = 8 > 5, so only first column x is used for pruning
            Config.max_distribution_pruner_recursion_depth = 5;

            RangeDistributionPruner prunerWithEarlyStop =
                    new RangeDistributionPruner(tablets, columns, filters);
            Set<Long> resultWithEarlyStop =
                    prunerWithEarlyStop.prune().stream().collect(Collectors.toSet());

            Map<String, PartitionColumnFilter> prefixFilters = Maps.newHashMap();
            prefixFilters.put("x", xFilter);
            RangeDistributionPruner prefixOnlyPruner =
                    new RangeDistributionPruner(tablets, columns, prefixFilters);
            Set<Long> prefixResult =
                    prefixOnlyPruner.prune().stream().collect(Collectors.toSet());

            Assertions.assertEquals(prefixResult, resultWithEarlyStop);
        } finally {
            Config.max_distribution_pruner_recursion_depth = oldDepth;
        }
    }

    @Test
    public void testInclusiveAggregationPrunesBoundaryTabletWhenAnyColumnExclusive() {
        Column x = new Column("x", IntegerType.INT, false);
        Column y = new Column("y", IntegerType.INT, false);
        List<Column> columns = Lists.newArrayList(x, y);

        // Single tablet whose key range is exactly [(0,0), (0,0)]
        List<Tablet> tablets = Lists.newArrayList();
        tablets.add(createTablet(1L, Lists.newArrayList("0", "0"),
                Lists.newArrayList("0", "0"), columns));

        // Column x has open bounds (0,0) so both lower and upper are exclusive.
        PartitionColumnFilter xFilter = new PartitionColumnFilter();
        xFilter.setLowerBound(new StringLiteral("0"), false);
        xFilter.setUpperBound(new StringLiteral("0"), false);

        // Column y has closed bounds [0,0], so both lower and upper are inclusive.
        PartitionColumnFilter yFilter = new PartitionColumnFilter();
        yFilter.setLowerBound(new StringLiteral("0"), true);
        yFilter.setUpperBound(new StringLiteral("0"), true);

        Map<String, PartitionColumnFilter> filters = Maps.newHashMap();
        filters.put("x", xFilter);
        filters.put("y", yFilter);

        RangeDistributionPruner pruner =
                new RangeDistributionPruner(tablets, columns, filters);

        Set<Long> result = pruner.prune().stream().collect(Collectors.toSet());

        // Now we use allMatch for inclusive flag, so if any column is exclusive, the whole
        // tuple range boundary is exclusive. Since x is exclusive, the boundary tablet is pruned.
        Assertions.assertTrue(result.isEmpty());
    }

    @Test
    public void testBinarySearchLowerAndUpperBothNull() {
        Column k1 = new Column("k1", IntegerType.INT, false);
        List<Tablet> tablets = Lists.newArrayList();
        tablets.add(createTablet(1L, "10", "20", k1));
        tablets.add(createTablet(2L, "21", "30", k1));

        // query range [-inf, +inf] should make lower and upper entries both null
        PartitionColumnFilter filter = new PartitionColumnFilter();
        // no bounds set => defaults to min/max
        Map<String, PartitionColumnFilter> filters = Maps.newHashMap();
        filters.put("k1", filter);

        RangeDistributionPruner pruner = new RangeDistributionPruner(tablets, Lists.newArrayList(k1), filters);
        Collection<Long> result = pruner.prune();
        Assertions.assertEquals(new HashSet<>(Lists.newArrayList(1L, 2L)), new HashSet<>(result));
    }

    @Test
    public void testBinarySearchLowerNullUpperExists() {
        Column k1 = new Column("k1", IntegerType.INT, false);
        List<Tablet> tablets = Lists.newArrayList();
        tablets.add(createTablet(1L, "10", "20", k1));
        tablets.add(createTablet(2L, "30", "40", k1));
        tablets.add(createTablet(3L, "50", "60", k1));

        // query range [5, 35]
        // lowerEntry (strictly < [5,35]) is null
        // higherEntry (strictly > [5,35]) is Tablet 3 [50, 60]
        // overlap should be {1, 2}
        PartitionColumnFilter filter = new PartitionColumnFilter();
        filter.setLowerBound(new StringLiteral("5"), true);
        filter.setUpperBound(new StringLiteral("35"), true);

        Map<String, PartitionColumnFilter> filters = Maps.newHashMap();
        filters.put("k1", filter);

        RangeDistributionPruner pruner = new RangeDistributionPruner(tablets, Lists.newArrayList(k1), filters);
        Collection<Long> result = pruner.prune();
        Assertions.assertEquals(new HashSet<>(Lists.newArrayList(1L, 2L)), new HashSet<>(result));
    }

    @Test
    public void testBinarySearchLowerExistsUpperNull() {
        Column k1 = new Column("k1", IntegerType.INT, false);
        List<Tablet> tablets = Lists.newArrayList();
        tablets.add(createTablet(1L, "10", "20", k1));
        tablets.add(createTablet(2L, "30", "40", k1));
        tablets.add(createTablet(3L, "50", "60", k1));

        // query range [35, 100]
        // lowerEntry (strictly < [35,100]) is Tablet 1 [10, 20]
        // higherEntry (strictly > [35,100]) is null
        // overlap should be {2, 3}
        PartitionColumnFilter filter = new PartitionColumnFilter();
        filter.setLowerBound(new StringLiteral("35"), true);
        filter.setUpperBound(new StringLiteral("100"), true);

        Map<String, PartitionColumnFilter> filters = Maps.newHashMap();
        filters.put("k1", filter);

        RangeDistributionPruner pruner = new RangeDistributionPruner(tablets, Lists.newArrayList(k1), filters);
        Collection<Long> result = pruner.prune();
        Assertions.assertEquals(new HashSet<>(Lists.newArrayList(2L, 3L)), new HashSet<>(result));
    }

    @Test
    public void testBinarySearchLowerAndUpperBothExist() {
        Column k1 = new Column("k1", IntegerType.INT, false);
        List<Tablet> tablets = Lists.newArrayList();
        tablets.add(createTablet(1L, "10", "20", k1));
        tablets.add(createTablet(2L, "30", "40", k1));
        tablets.add(createTablet(3L, "50", "60", k1));
        tablets.add(createTablet(4L, "70", "80", k1));

        // query range [35, 55]
        // lowerEntry (< [35,55]) is Tablet 1 [10, 20]
        // higherEntry (> [35,55]) is Tablet 4 [70, 80]
        // subMap(T1, T4) should return {2, 3}
        PartitionColumnFilter filter = new PartitionColumnFilter();
        filter.setLowerBound(new StringLiteral("35"), true);
        filter.setUpperBound(new StringLiteral("55"), true);

        Map<String, PartitionColumnFilter> filters = Maps.newHashMap();
        filters.put("k1", filter);

        RangeDistributionPruner pruner = new RangeDistributionPruner(tablets, Lists.newArrayList(k1), filters);
        Collection<Long> result = pruner.prune();
        Assertions.assertEquals(new HashSet<>(Lists.newArrayList(2L, 3L)), new HashSet<>(result));
    }

    @Test
    public void testConstructorThrowsWhenRangeIsNull() {
        Column k1 = new Column("k1", IntegerType.INT, false);
        LocalTablet tablet = new LocalTablet(1L);
        tablet.setRange(null); // Ensure range is null

        Assertions.assertThrows(IllegalStateException.class, () -> {
            new RangeDistributionPruner(Lists.newArrayList(tablet), Lists.newArrayList(k1), Maps.newHashMap());
        });
    }

    @Test
    public void testSingleColumnNonAsciiEqualityPrune() {
        Column k = new Column("k", VarcharType.VARCHAR, false);

        List<Tablet> tablets = Lists.newArrayList();
        // Unsigned byte order: a < b < c < d < m < é (é's first UTF-8 byte 0xC3 > ASCII 'm' 0x6D).
        // Tablet 3 spans an ASCII lower bound to a non-ASCII upper bound; [m, é] is a valid
        // ascending range ONLY under unsigned bytes. The old signed compare ranks é below every
        // ASCII byte, inverting that range so RangeDistributionPruner's TreeMap lookup drops it.
        tablets.add(createTablet(1L, "a", "b", k));
        tablets.add(createTablet(2L, "c", "d", k));
        tablets.add(createTablet(3L, "m", "é", k));

        PartitionColumnFilter filter = new PartitionColumnFilter();
        filter.setLowerBound(new StringLiteral("é"), true);
        filter.setUpperBound(new StringLiteral("é"), true);
        Map<String, PartitionColumnFilter> filters = Maps.newHashMap();
        filters.put("k", filter);

        RangeDistributionPruner pruner =
                new RangeDistributionPruner(tablets, Lists.newArrayList(k), filters);

        // "é" lies in tablet 3's [m, é] under unsigned bytes, so only tablet 3 matches. The old
        // signed-byte compare inverts that range and orders every tablet above the query, so the
        // pruner returns empty (misses tablet 3) -- this assertion is the RED/GREEN guard.
        Assertions.assertEquals(Collections.singleton(3L), new HashSet<>(pruner.prune()));
    }

    @Test
    public void testArityMismatchOnFirstTabletReturnsAllTabletsNotPrefix() {
        Column k1 = new Column("k1", IntegerType.INT, false);

        List<Tablet> tablets = Lists.newArrayList();
        // Tablet 1's range has 2 columns while rangeDistributionColumns only has 1: arity mismatch.
        tablets.add(createTablet(1L, Lists.newArrayList("0", "0"), Lists.newArrayList("9", "9"),
                Lists.newArrayList(k1, k1)));
        tablets.add(createTablet(2L, "10", "19", k1));
        tablets.add(createTablet(3L, "20", "29", k1));

        PartitionColumnFilter filter = new PartitionColumnFilter();
        filter.setLowerBound(new StringLiteral("15"), true);
        filter.setUpperBound(new StringLiteral("15"), true);
        Map<String, PartitionColumnFilter> filters = Maps.newHashMap();
        filters.put("k1", filter);

        RangeDistributionPruner pruner =
                new RangeDistributionPruner(tablets, Lists.newArrayList(k1), filters);

        Collection<Long> result = pruner.prune();
        Assertions.assertEquals(
                new HashSet<>(Lists.newArrayList(1L, 2L, 3L)),
                new HashSet<>(result));
    }

    @Test
    public void testArityMismatchOnMiddleTabletReturnsAllTablets() {
        Column k1 = new Column("k1", IntegerType.INT, false);

        List<Tablet> tablets = Lists.newArrayList();
        tablets.add(createTablet(1L, "0", "9", k1));
        // Tablet 2 (middle) has a 2-column range while rangeDistributionColumns only has 1: arity mismatch.
        tablets.add(createTablet(2L, Lists.newArrayList("10", "10"), Lists.newArrayList("19", "19"),
                Lists.newArrayList(k1, k1)));
        tablets.add(createTablet(3L, "20", "29", k1));

        PartitionColumnFilter filter = new PartitionColumnFilter();
        filter.setLowerBound(new StringLiteral("25"), true);
        filter.setUpperBound(new StringLiteral("25"), true);
        Map<String, PartitionColumnFilter> filters = Maps.newHashMap();
        filters.put("k1", filter);

        RangeDistributionPruner pruner =
                new RangeDistributionPruner(tablets, Lists.newArrayList(k1), filters);

        Collection<Long> result = pruner.prune();
        Assertions.assertEquals(
                new HashSet<>(Lists.newArrayList(1L, 2L, 3L)),
                new HashSet<>(result));
    }

    @Test
    public void testCaptureRangeOnceIgnoresDifferentReferenceOnSecondCall() {
        Column k1 = new Column("k1", IntegerType.INT, false);

        Tablet mockedTablet = Mockito.mock(Tablet.class);
        Mockito.when(mockedTablet.getId()).thenReturn(1L);
        TabletRange firstSnapshot = new TabletRange(Range.of(
                new Tuple(Lists.newArrayList(Variant.of(k1.getType(), "0"))),
                new Tuple(Lists.newArrayList(Variant.of(k1.getType(), "9"))),
                true, true));
        // Every call after the first returns null: if the pruner ever re-fetches the range instead of
        // using its first captured snapshot, this would surface as a crash rather than a wrong result.
        Mockito.when(mockedTablet.getRange()).thenReturn(firstSnapshot, (TabletRange) null);

        PartitionColumnFilter filter = new PartitionColumnFilter();
        filter.setLowerBound(new StringLiteral("5"), true);
        filter.setUpperBound(new StringLiteral("5"), true);
        Map<String, PartitionColumnFilter> filters = Maps.newHashMap();
        filters.put("k1", filter);

        RangeDistributionPruner pruner =
                new RangeDistributionPruner(Lists.newArrayList(mockedTablet), Lists.newArrayList(k1), filters);

        Collection<Long> result = pruner.prune();
        Assertions.assertEquals(Collections.singleton(1L), new HashSet<>(result));
    }

    @Test
    public void testIsNullSelectsFirstTablet() {
        // #11612: a nullable sort key split into (-inf, 50) and [50, +inf). A NULL sort-key value is
        // encoded as NullVariant, which sorts as the smallest real value (Min < Null < normal), so
        // NULL rows are contained in the range that starts at -inf -- here the first tablet. Before
        // the fix, WHERE k1 IS NULL threw IllegalArgumentException("Invalid int value: NULL") here.
        Column k1 = new Column("k1", IntegerType.INT, true);
        List<Tablet> tablets = Lists.newArrayList(
                createTabletOpenBounds(1L, null, "50", k1),
                createTabletOpenBounds(2L, "50", null, k1));

        PartitionColumnFilter filter = new PartitionColumnFilter();
        filter.setLowerBound(new NullLiteral(), true);
        filter.setUpperBound(new NullLiteral(), true);
        Map<String, PartitionColumnFilter> filters = Maps.newHashMap();
        filters.put("k1", filter);

        RangeDistributionPruner pruner =
                new RangeDistributionPruner(tablets, Lists.newArrayList(k1), filters);

        Collection<Long> result = pruner.prune();
        Assertions.assertEquals(Collections.singleton(1L), new HashSet<>(result));
    }

    @Test
    public void testCompositeLeadingIsNullSelectsFirstTablet() {
        // Two-column sort key (k1, k2) split into (-inf, (10,100)) and [(10,100), +inf). k1 IS NULL:
        // NULL sorts before any real k1, so the matching rows are contained in the first tablet
        // (range starts at -inf). The pruner fills the unconstrained trailing column k2 with
        // [-inf, +inf], giving query bounds (NULL, min)..(NULL, max), which overlaps only the first.
        Column k1 = new Column("k1", IntegerType.INT, true);
        Column k2 = new Column("k2", IntegerType.INT, false);
        List<Column> cols = Lists.newArrayList(k1, k2);

        Tuple boundary = new Tuple(Lists.newArrayList(
                Variant.of(k1.getType(), "10"), Variant.of(k2.getType(), "100")));
        LocalTablet first = new LocalTablet(1L);
        first.setRange(new TabletRange(Range.of((Tuple) null, boundary, false, false)));
        LocalTablet second = new LocalTablet(2L);
        second.setRange(new TabletRange(Range.of(boundary, (Tuple) null, true, false)));
        List<Tablet> tablets = Lists.newArrayList(first, second);

        PartitionColumnFilter k1Filter = new PartitionColumnFilter();
        k1Filter.setLowerBound(new NullLiteral(), true);
        k1Filter.setUpperBound(new NullLiteral(), true);
        Map<String, PartitionColumnFilter> filters = Maps.newHashMap();
        filters.put("k1", k1Filter);

        RangeDistributionPruner pruner = new RangeDistributionPruner(tablets, cols, filters);
        Collection<Long> result = pruner.prune();
        Assertions.assertEquals(Collections.singleton(1L), new HashSet<>(result));
    }

    @Test
    public void testInPredicateWithNullLiteral() {
        // WHERE k1 IN (55, NULL): under SQL three-valued logic the NULL entry never matches, so it
        // is ignored; only 55 -> tablet [50, +inf). Must not crash parsing "NULL" as INT.
        Column k1 = new Column("k1", IntegerType.INT, true);
        List<Tablet> tablets = Lists.newArrayList(
                createTabletOpenBounds(1L, null, "50", k1),
                createTabletOpenBounds(2L, "50", null, k1));

        PartitionColumnFilter filter = new PartitionColumnFilter();
        List<LiteralExpr> inValues = Lists.newArrayList();
        inValues.add(new StringLiteral("55"));
        inValues.add(new NullLiteral());
        filter.setInPredicateLiterals(inValues);
        Map<String, PartitionColumnFilter> filters = Maps.newHashMap();
        filters.put("k1", filter);

        RangeDistributionPruner pruner =
                new RangeDistributionPruner(tablets, Lists.newArrayList(k1), filters);

        Set<Long> result = pruner.prune().stream().collect(Collectors.toSet());
        Assertions.assertEquals(Collections.singleton(2L), result);
    }

    // Tablet 1 = (-inf, boundary) and tablet 2 = [boundary, +inf), with the boundary decoded from wire bytes the
    // way a compute node's split result reaches FE; return the tablets matching an equality filter on the probe.
    private Set<Long> pruneSplitAtWireBoundary(byte[] boundary, String probe) throws Exception {
        Column k = new Column("k", VarcharType.VARCHAR, false);

        TabletRangePB lowerPb = new TabletRangePB();
        lowerPb.upperBound = tuplePBFromWire(boundary);
        lowerPb.upperBoundIncluded = false;
        TabletRangePB upperPb = new TabletRangePB();
        upperPb.lowerBound = tuplePBFromWire(boundary);
        upperPb.lowerBoundIncluded = true;
        LocalTablet tablet1 = new LocalTablet(1L);
        tablet1.setRange(TabletRange.fromProto(lowerPb));
        LocalTablet tablet2 = new LocalTablet(2L);
        tablet2.setRange(TabletRange.fromProto(upperPb));

        PartitionColumnFilter filter = new PartitionColumnFilter();
        filter.setLowerBound(new StringLiteral(probe), true);
        filter.setUpperBound(new StringLiteral(probe), true);
        Map<String, PartitionColumnFilter> filters = Maps.newHashMap();
        filters.put("k", filter);

        RangeDistributionPruner pruner = new RangeDistributionPruner(
                Lists.newArrayList(tablet1, tablet2), Lists.newArrayList(k), filters);
        return new HashSet<>(pruner.prune());
    }

    // Wire bytes of a VariantPB as the compute node writes them: type, variant_type and the value as raw bytes in
    // field 2, decoded by the protobuf codec FE uses, so the value never passes through a String.
    public static TuplePB tuplePBFromWire(byte[] raw) throws Exception {
        Codec<VariantPB> codec = ProtobufProxy.create(VariantPB.class);
        VariantPB typeOnly = new VariantPB();
        typeOnly.type = TypeSerializer.toProtobuf(VarcharType.VARCHAR);
        typeOnly.variantType = VariantTypePB.NORMAL_VALUE;
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        CodedOutputStream coded = CodedOutputStream.newInstance(out);
        coded.writeRawBytes(codec.encode(typeOnly));
        coded.writeByteArray(2, raw);
        coded.flush();
        TuplePB tuple = new TuplePB();
        tuple.values = List.of(codec.decode(out.toByteArray()));
        return tuple;
    }

    private static byte[] concat(String prefix, int repeat, int... tail) {
        byte[] head = prefix.repeat(repeat).getBytes(StandardCharsets.UTF_8);
        byte[] bytes = Arrays.copyOf(head, head.length + tail.length);
        for (int i = 0; i < tail.length; i++) {
            bytes[head.length + i] = (byte) tail[i];
        }
        return bytes;
    }

    // The boundary 'p' x 10, C3 A9, FF is not valid UTF-8. The probe is above 'p' x 10, C3 A9 and below FF at the
    // next byte, so it belongs to tablet 1 under unsigned byte order; lossy decoding would turn the boundary into
    // "pppppppppp" + "é" + U+FFFD and put the probe in tablet 2.
    @Test
    public void testPruneWithBoundaryThatIsNotValidUtf8() throws Exception {
        byte[] boundary = concat("p", 10, 0xC3, 0xA9, 0xFF);
        String probe = "pppppppppp" + "é😀";
        Assertions.assertTrue(Arrays.compareUnsigned(probe.getBytes(StandardCharsets.UTF_8), boundary) < 0);
        Assertions.assertEquals(Collections.singleton(1L), pruneSplitAtWireBoundary(boundary, probe));
    }

    // The boundary 'p' x 35, C3 ends in a truncated multi-byte sequence; the probe extends it with a valid
    // continuation byte and sorts above it.
    @Test
    public void testPruneWithBoundaryTruncatedInsideAMultiByteCharacter() throws Exception {
        byte[] boundary = concat("p", 35, 0xC3);
        String probe = "p".repeat(35) + "é";
        Assertions.assertTrue(Arrays.compareUnsigned(probe.getBytes(StandardCharsets.UTF_8), boundary) > 0);
        Assertions.assertEquals(Collections.singleton(2L), pruneSplitAtWireBoundary(boundary, probe));
    }

    @Test
    public void testPruneWithValidNonAsciiBoundaryFromTheWire() throws Exception {
        byte[] boundary = concat("p", 10, 0xC3, 0xA9);
        Assertions.assertEquals(Collections.singleton(1L), pruneSplitAtWireBoundary(boundary, "a"));
        Assertions.assertEquals(Collections.singleton(2L),
                pruneSplitAtWireBoundary(boundary, new String(boundary, StandardCharsets.UTF_8)));
    }

    @Test
    public void testPruneVarBinaryKey() {
        Column k = new Column("k", VarbinaryType.VARBINARY, false);
        byte[] b80 = {(byte) 0x80};
        byte[] bFF00 = {(byte) 0xFF, 0x00};
        // tablet 1 = (-inf, 0x80), tablet 2 = [0x80, 0xFF00), tablet 3 = [0xFF00, +inf)
        LocalTablet t1 = new LocalTablet(1L);
        t1.setRange(new TabletRange(Range.of((Tuple) null, varBinaryTuple(b80), false, false)));
        LocalTablet t2 = new LocalTablet(2L);
        t2.setRange(new TabletRange(Range.of(varBinaryTuple(b80), varBinaryTuple(bFF00), true, false)));
        LocalTablet t3 = new LocalTablet(3L);
        t3.setRange(new TabletRange(Range.of(varBinaryTuple(bFF00), (Tuple) null, true, false)));
        List<Tablet> tablets = Lists.newArrayList(t1, t2, t3);

        Assertions.assertEquals(Set.of(2L), pruneVarBinary(tablets, k, point(0x80)));
        Assertions.assertEquals(Set.of(1L), pruneVarBinary(tablets, k, point(0x7F, 0xFF)));
        Assertions.assertEquals(Set.of(2L), pruneVarBinary(tablets, k, point(0xFF)));
        Assertions.assertEquals(Set.of(3L), pruneVarBinary(tablets, k, point(0xFF, 0x00)));
        Assertions.assertEquals(Set.of(1L), pruneVarBinary(tablets, k, point()));

        PartitionColumnFilter in = new PartitionColumnFilter();
        in.setInPredicateLiterals(Lists.newArrayList(binLit(0x00), binLit(0xFF, 0x01)));
        Assertions.assertEquals(Set.of(1L, 3L), pruneVarBinary(tablets, k, in));
        PartitionColumnFilter inWithNull = new PartitionColumnFilter();
        inWithNull.setInPredicateLiterals(Lists.newArrayList(new NullLiteral(), binLit(0x80)));
        Assertions.assertEquals(Set.of(2L), pruneVarBinary(tablets, k, inWithNull));

        PartitionColumnFilter gt = new PartitionColumnFilter();
        gt.setLowerBound(binLit(0x80), false);
        Assertions.assertEquals(Set.of(2L, 3L), pruneVarBinary(tablets, k, gt));
        PartitionColumnFilter gtLe = new PartitionColumnFilter();
        gtLe.setLowerBound(binLit(0x80), false);
        gtLe.setUpperBound(binLit(0xFF), true);
        Assertions.assertEquals(Set.of(2L), pruneVarBinary(tablets, k, gtLe));
        PartitionColumnFilter ge = new PartitionColumnFilter();
        ge.setLowerBound(binLit(0xFE), true);
        Assertions.assertEquals(Set.of(2L, 3L), pruneVarBinary(tablets, k, ge));
        PartitionColumnFilter lt = new PartitionColumnFilter();
        lt.setUpperBound(binLit(0x80), false);
        Assertions.assertEquals(Set.of(1L), pruneVarBinary(tablets, k, lt));
    }

    // Older releases stored a split boundary chosen by the BE with U+FFFD (EF BF BD) in place of bytes that were not
    // valid UTF-8, so rows between the stored bound and the BE's can sit in either tablet.
    @Test
    public void testLegacyReplacementBoundStopsPruning() {
        Column k = new Column("k", VarbinaryType.VARBINARY, false);
        byte[] lossy = bytes(0xEF, 0xBF, 0xBD, 0x41);
        Assertions.assertEquals(Set.of(1L, 2L), pruneVarBinary(chain(varBinaryTuple(lossy)), k, point(0x90)));
        Assertions.assertEquals(Set.of(1L), pruneVarBinary(chain(varBinaryTuple(bytes(0xEE, 0x41))), k, point(0x90)));

        // Column b is lossy because one of its stored components is, so only a prunes.
        Column a = new Column("a", IntegerType.INT, false);
        Column b = new Column("b", VarbinaryType.VARBINARY, false);
        List<Column> ab = Lists.newArrayList(a, b);
        List<Tablet> abTablets = chain(
                tuple(Variant.of(IntegerType.INT, "5"), Variant.of(VarbinaryType.VARBINARY, lossy)),
                tuple(Variant.of(IntegerType.INT, "9"), Variant.of(VarbinaryType.VARBINARY, bytes())));
        Assertions.assertEquals(Set.of(1L, 2L), prune(abTablets, ab, Map.of("a", textPoint("5"), "b", point(0x90))));
        Assertions.assertEquals(Set.of(2L, 3L), prune(abTablets, ab, Map.of("a", textPoint("9"), "b", point(0x01))));
        Assertions.assertEquals(Set.of(2L), prune(abTablets, ab, Map.of("a", textPoint("7"))));

        // A lossy VARCHAR component stops pruning from that column on.
        String fffd = "\uFFFD"; // U+FFFD, the replacement character
        Column s = new Column("s", VarcharType.VARCHAR, false);
        Column i = new Column("i", IntegerType.INT, false);
        List<Column> si = Lists.newArrayList(s, i);
        List<Tablet> lossyText = chain(tuple(Variant.of(VarcharType.VARCHAR, fffd), Variant.of(IntegerType.INT, "5")));
        Assertions.assertEquals(Set.of(1L, 2L), prune(lossyText, si, Map.of("s", textPoint(fffd), "i", textPoint("9"))));
        List<Tablet> plainText = chain(tuple(Variant.of(VarcharType.VARCHAR, "x"), Variant.of(IntegerType.INT, "5")));
        Assertions.assertEquals(Set.of(2L), prune(plainText, si, Map.of("s", textPoint("x"), "i", textPoint("9"))));
        List<Tablet> lossyTextOnly = chain(tuple(Variant.of(VarcharType.VARCHAR, fffd + "A")));
        Assertions.assertEquals(Set.of(1L, 2L),
                prune(lossyTextOnly, Lists.newArrayList(s), Map.of("s", textPoint(fffd + "B"))));

        // Reversed or overlapping stored ranges cannot be searched, so every tablet is read.
        List<Tablet> reversedMiddle = chain(varBinaryTuple(bytes(0xEF, 0xBF, 0xBD)), varBinaryTuple(bytes(0xC2, 0x80)));
        Assertions.assertEquals(Set.of(1L, 2L, 3L), prune(reversedMiddle, Lists.newArrayList(k), Map.of()));
        Assertions.assertEquals(Set.of(1L, 2L, 3L), pruneVarBinary(reversedMiddle, k, point(0x90)));
        List<Tablet> repeatedCuts = chain(varBinaryTuple(bytes(0x00)), varBinaryTuple(bytes(0x01)),
                varBinaryTuple(bytes(0x00)), varBinaryTuple(bytes(0x01)));
        Set<Long> allFive = Set.of(1L, 2L, 3L, 4L, 5L);
        Assertions.assertEquals(allFive, prune(repeatedCuts, Lists.newArrayList(k), Map.of()));
        Assertions.assertEquals(allFive, pruneVarBinary(repeatedCuts, k, point(0x90)));
        Assertions.assertEquals(allFive, pruneVarBinary(repeatedCuts, k, point(0x00)));
        List<Tablet> wellFormed = chain(varBinaryTuple(bytes(0x00)), varBinaryTuple(bytes(0x01)));
        Assertions.assertEquals(Set.of(2L), pruneVarBinary(wellFormed, k, point(0x00)));

        Assertions.assertTrue(holdsReplacementCharacter(0xEF, 0xBF, 0xBD, 0x41));
        Assertions.assertTrue(holdsReplacementCharacter(0x41, 0xEF, 0xBF, 0xBD, 0x42));
        Assertions.assertTrue(holdsReplacementCharacter(0x41, 0xEF, 0xBF, 0xBD));
        Assertions.assertFalse(holdsReplacementCharacter(0xEF, 0xBF));
        Assertions.assertFalse(holdsReplacementCharacter(0xBF, 0xBD));
        Assertions.assertFalse(holdsReplacementCharacter());
        Assertions.assertFalse(holdsReplacementCharacter('a', 'b', 'c'));
    }

    // A VARBINARY value filter and a CHAR/VARCHAR column never prune together: pruning stops before whichever comes
    // second, as it did before VARBINARY filters existed.
    @Test
    public void testVarbinaryNotCombinedWithStringKeys() {
        Column s = new Column("s", VarcharType.VARCHAR, true);
        Column b = new Column("b", VarbinaryType.VARBINARY, true);
        List<Tablet> sb = chain(tuple(Variant.of(VarcharType.VARCHAR, "a"), Variant.of(VarbinaryType.VARBINARY, bytes(0x78))));
        Assertions.assertEquals(Set.of(1L, 2L),
                prune(sb, Lists.newArrayList(s, b), Map.of("s", textPoint("a"), "b", point(0x78))));
        // A NULL-only filter holds no VARBINARY value, so both columns prune as before.
        PartitionColumnFilter isNull = new PartitionColumnFilter();
        isNull.setLowerBound(new NullLiteral(), true);
        isNull.setUpperBound(new NullLiteral(), true);
        Assertions.assertEquals(Set.of(1L),
                prune(sb, Lists.newArrayList(s, b), Map.of("s", textPoint("a"), "b", isNull)));

        List<Tablet> bs = chain(
                tuple(Variant.of(VarbinaryType.VARBINARY, bytes(0x10)), Variant.of(VarcharType.VARCHAR, "m")),
                tuple(Variant.of(VarbinaryType.VARBINARY, bytes(0x20)), Variant.of(VarcharType.VARCHAR, "")));
        Assertions.assertEquals(Set.of(1L, 2L),
                prune(bs, Lists.newArrayList(b, s), Map.of("b", point(0x10), "s", textPoint("z"))));
    }

    @Test
    public void testValueOutsideColumnTypeStopsPruning() {
        // CAST(id AS INT) IN (1, 257) on a TINYINT column keeps the INT literals, and 257 does not fit TINYINT.
        Column id = new Column("id", IntegerType.TINYINT, true);
        PartitionColumnFilter in = new PartitionColumnFilter();
        in.setInPredicateLiterals(
                Lists.newArrayList(new IntLiteral(1, IntegerType.INT), new IntLiteral(257, IntegerType.INT)));
        List<Tablet> byId = chain(tuple(Variant.of(IntegerType.TINYINT, "10")));
        Assertions.assertEquals(Set.of(1L, 2L), prune(byId, List.of(id), Map.of("id", in)));

        Column b = new Column("b", VarbinaryType.VARBINARY, true);
        List<Tablet> byBinaryThenId = chain(
                tuple(Variant.of(VarbinaryType.VARBINARY, bytes(0x10)), Variant.of(IntegerType.TINYINT, "10")),
                tuple(Variant.of(VarbinaryType.VARBINARY, bytes(0x20)), Variant.of(IntegerType.TINYINT, "0")));
        Assertions.assertEquals(Set.of(1L, 2L),
                prune(byBinaryThenId, Lists.newArrayList(b, id), Map.of("b", point(0x10), "id", in)));

        // 2024-01-01 printed with Arabic-Indic digits, as String.format writes a date under such a format locale.
        Column d = new Column("d", DateType.DATE, true);
        PartitionColumnFilter localizedDate = textPoint("٢٠٢٤-٠١-٠١");
        List<Tablet> byBinaryThenDate = chain(
                tuple(Variant.of(VarbinaryType.VARBINARY, bytes(0x10)), Variant.of(DateType.DATE, "2024-01-01")),
                tuple(Variant.of(VarbinaryType.VARBINARY, bytes(0x20)), Variant.of(DateType.DATE, "2024-01-01")));
        Assertions.assertEquals(Set.of(1L, 2L),
                prune(byBinaryThenDate, Lists.newArrayList(b, d), Map.of("b", point(0x10), "d", localizedDate)));
    }

    private static boolean holdsReplacementCharacter(int... values) {
        return new StringVariant(VarbinaryType.VARBINARY, bytes(values)).containsReplacementCharacter();
    }

    // Tablets 1..n+1 = (-inf, c1), [c1, c2), ..., [cn, +inf) for the cuts c1..cn.
    private static List<Tablet> chain(Tuple... cuts) {
        List<Tablet> tablets = Lists.newArrayList();
        for (int i = 0; i <= cuts.length; i++) {
            Tuple lower = i == 0 ? null : cuts[i - 1];
            Tuple upper = i == cuts.length ? null : cuts[i];
            LocalTablet tablet = new LocalTablet(i + 1);
            tablet.setRange(new TabletRange(Range.of(lower, upper, lower != null, false)));
            tablets.add(tablet);
        }
        return tablets;
    }

    private static Tuple tuple(Variant... values) {
        return new Tuple(Lists.newArrayList(values));
    }

    private static PartitionColumnFilter textPoint(String value) {
        PartitionColumnFilter filter = new PartitionColumnFilter();
        filter.setLowerBound(new StringLiteral(value), true);
        filter.setUpperBound(new StringLiteral(value), true);
        return filter;
    }

    private static Set<Long> prune(List<Tablet> tablets, List<Column> columns,
                                   Map<String, PartitionColumnFilter> filters) {
        return new HashSet<>(new RangeDistributionPruner(tablets, columns, filters).prune());
    }

    private static byte[] bytes(int... values) {
        byte[] bytes = new byte[values.length];
        for (int i = 0; i < values.length; i++) {
            bytes[i] = (byte) values[i];
        }
        return bytes;
    }

    private static VarBinaryLiteral binLit(int... values) {
        return new VarBinaryLiteral(bytes(values));
    }

    private static PartitionColumnFilter point(int... values) {
        PartitionColumnFilter filter = new PartitionColumnFilter();
        filter.setLowerBound(binLit(values), true);
        filter.setUpperBound(binLit(values), true);
        return filter;
    }

    private static Tuple varBinaryTuple(byte[] bytes) {
        return new Tuple(Lists.newArrayList(Variant.of(VarbinaryType.VARBINARY, bytes)));
    }

    private static Set<Long> pruneVarBinary(List<Tablet> tablets, Column column, PartitionColumnFilter filter) {
        return prune(tablets, List.of(column), Map.of(column.getName(), filter));
    }

    // Build a tablet with optional open (infinite) bounds: a null lower/upper string means -inf/+inf,
    // matching how a split builds the first tablet (-inf, c1) and the last tablet [c_{n-1}, +inf).
    private Tablet createTabletOpenBounds(long id, String lower, String upper, Column column) {
        LocalTablet tablet = new LocalTablet(id);
        Tuple lowerTuple = lower == null ? null : new Tuple(Lists.newArrayList(Variant.of(column.getType(), lower)));
        Tuple upperTuple = upper == null ? null : new Tuple(Lists.newArrayList(Variant.of(column.getType(), upper)));
        tablet.setRange(new TabletRange(Range.of(lowerTuple, upperTuple, lower != null, false)));
        return tablet;
    }

    private Tablet createTablet(long id, String lower, String upper, Column column) {
        LocalTablet tablet = new LocalTablet(id);
        List<Variant> lowerValues = Lists.newArrayList(Variant.of(column.getType(), lower));
        List<Variant> upperValues = Lists.newArrayList(Variant.of(column.getType(), upper));
        Tuple lowerTuple = new Tuple(lowerValues);
        Tuple upperTuple = new Tuple(upperValues);
        tablet.setRange(new TabletRange(Range.of(lowerTuple, upperTuple, true, true)));
        return tablet;
    }

    private Tablet createTablet(long id, List<String> lower, List<String> upper, List<Column> columns) {
        LocalTablet tablet = new LocalTablet(id);
        List<Variant> lowerValues = Lists.newArrayList();
        List<Variant> upperValues = Lists.newArrayList();
        for (int i = 0; i < columns.size(); i++) {
            lowerValues.add(Variant.of(columns.get(i).getType(), lower.get(i)));
            upperValues.add(Variant.of(columns.get(i).getType(), upper.get(i)));
        }
        Tuple lowerTuple = new Tuple(lowerValues);
        Tuple upperTuple = new Tuple(upperValues);
        tablet.setRange(new TabletRange(Range.of(lowerTuple, upperTuple, true, true)));
        return tablet;
    }
}


