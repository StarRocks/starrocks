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

import com.starrocks.catalog.OlapTable;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.Set;

// The BE orders strings by UTF-8 bytes, i.e. by code point: '，' (U+FF0C) < '😀' (U+1F600) < '𠀀' (U+20000).
public class StringConstantCodePointOrderTest extends MaterializedViewTestBase {

    @BeforeAll
    public static void beforeClass() throws Exception {
        MaterializedViewTestBase.beforeClass();
        starRocksAssert.withTable("CREATE TABLE str_order_base (k int, s varchar(20)) DUPLICATE KEY(k) " +
                "DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')");
    }

    @Test
    public void testFoldStringComparison() throws Exception {
        String plan = getFragmentPlan("select '，' < '😀', '，' > '😀'");
        assertContains(plan, "<slot 2> : TRUE", "<slot 3> : FALSE");
    }

    @Test
    public void testFoldSubstringCountsCharacters() throws Exception {
        String plan = getFragmentPlan("select substr('😀a', 2, 1)");
        assertContains(plan, "<slot 2> : 'a'");
    }

    @Test
    public void testDropPartitionsWhereDropsOnlyMatchingPartitions() throws Exception {
        starRocksAssert.withTable("CREATE TABLE str_order_list (region varchar(20), v int) DUPLICATE KEY(region) " +
                "PARTITION BY LIST(region) (PARTITION p_fullwidth VALUES IN ('，'), " +
                "PARTITION p_emoji VALUES IN ('😀'), PARTITION p_a VALUES IN ('a')) " +
                "DISTRIBUTED BY HASH(v) BUCKETS 1 PROPERTIES('replication_num'='1')");
        starRocksAssert.alterTable("ALTER TABLE str_order_list DROP PARTITIONS WHERE region >= '😀'");
        OlapTable table = (OlapTable) starRocksAssert.getTable(MATERIALIZED_DB_NAME, "str_order_list");
        Assertions.assertEquals(Set.of("p_fullwidth", "p_a"), table.getPartitionNames());
    }

    @Test
    public void testDropPartitionsWhereSubstring() throws Exception {
        // substr('😀a', 2, 1) is 'a', below '，'; substr('a，', 2, 1) is '，'; substr('😀😀', 2, 1) is '😀', above '，'
        starRocksAssert.withTable("CREATE TABLE str_order_substr (region varchar(20), v int) DUPLICATE KEY(region) " +
                "PARTITION BY LIST(region) (PARTITION p_emoji_a VALUES IN ('😀a'), " +
                "PARTITION p_a_fullwidth VALUES IN ('a，'), PARTITION p_emoji_emoji VALUES IN ('😀😀')) " +
                "DISTRIBUTED BY HASH(v) BUCKETS 1 PROPERTIES('replication_num'='1')");
        starRocksAssert.alterTable("ALTER TABLE str_order_substr DROP PARTITIONS WHERE substr(region, 2, 1) >= '，'");
        OlapTable table = (OlapTable) starRocksAssert.getTable(MATERIALIZED_DB_NAME, "str_order_substr");
        Assertions.assertEquals(Set.of("p_emoji_a"), table.getPartitionNames());
    }

    @Test
    public void testMinMaxConjunctsOfStringInList() throws Exception {
        String plan = getFragmentPlan(
                "select * from hive0.partitioned_db.t1 where par_col = 1 and c2 in ('，', '😀')");
        assertContains(plan, "2: c2 >= '，'", "2: c2 <= '😀'");
    }

    @Test
    public void testJoinPredicateFromStringInList() throws Exception {
        String plan = getFragmentPlan("select l.s, r.s from str_order_base l join str_order_base r " +
                "on l.s < r.s where l.s in ('，', '😀')");
        assertContains(plan, "4: s >= '，'");
        assertNotContains(plan, "s >= '😀'");
    }

    @Test
    public void testMvRangeDoesNotContainSmallerString() {
        // the MV keeps s > '😀' only; '，' sorts below it, so the query cannot read the MV
        testRewriteNonmatch("select k, s from str_order_base where s > '😀'",
                "select k, s from str_order_base where s = '，'");
        testRewriteOK("select k, s from str_order_base where s > '😀'",
                "select k, s from str_order_base where s = '𠀀'");
    }

    @Test
    public void testMvCompensationKeepsStringRange() {
        testRewriteOK("select k, s from str_order_base",
                "select k, s from str_order_base where s between '，' and '😀'")
                .contains("s >= '，'")
                .contains("s <= '😀'")
                .notContain("EMPTYSET");
    }
}
