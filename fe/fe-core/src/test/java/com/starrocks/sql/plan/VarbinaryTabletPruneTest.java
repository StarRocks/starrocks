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

package com.starrocks.sql.plan;

import com.google.common.collect.Lists;
import com.google.common.collect.Range;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.planner.PartitionColumnFilter;
import com.starrocks.planner.RangePartitionPruner;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.ast.expression.VarBinaryLiteral;
import com.starrocks.type.IntegerType;
import com.starrocks.type.PrimitiveType;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.zip.CRC32;

public class VarbinaryTabletPruneTest extends PlanTestBase {

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        starRocksAssert.withTable("create table t_vb_hash (vb varbinary, v int) duplicate key(vb) " +
                "distributed by hash(vb) buckets 8 properties('replication_num'='1')");
        starRocksAssert.withTable("create table t_vb_hash2 (id int, vb varbinary, v int) duplicate key(id) " +
                "distributed by hash(id, vb) buckets 8 properties('replication_num'='1')");
    }

    @Test
    public void testHashBucketPrunedForVarbinary() throws Exception {
        // The optimizer drops partitions that hold no data before it prunes tablets.
        new MockUp<Partition>() {
            @Mock
            public boolean hasData() {
                return true;
            }
        };
        // It also skips the sub-partitions that were never loaded when it selects tablets.
        new MockUp<PhysicalPartition>() {
            @Mock
            public boolean hasStorageData() {
                return true;
            }
        };

        List<Long> tablets = tabletIdsInOrder("t_vb_hash");
        String plan = getFragmentPlan("select * from t_vb_hash where vb = X'DEADBEEF'");
        Assertions.assertTrue(plan.contains("tabletRatio=1/8"), plan);
        Assertions.assertEquals(Set.of(tablets.get(bucket((byte) 0xDE, (byte) 0xAD, (byte) 0xBE, (byte) 0xEF))),
                scannedTablets(plan));

        // The BE hashes an INT key as its 4 little-endian bytes, then the VARBINARY key's bytes.
        List<Long> tablets2 = tabletIdsInOrder("t_vb_hash2");
        plan = getFragmentPlan("select * from t_vb_hash2 where id = 3 and vb = X''");
        Assertions.assertTrue(plan.contains("tabletRatio=1/8"), plan);
        Assertions.assertEquals(Set.of(tablets2.get(bucket(intBytes(3)))), scannedTablets(plan));

        int abc = bucket(concat(intBytes(5), new byte[] {0x61, 0x62, 0x63}));
        int deadBeef = bucket(concat(intBytes(5), new byte[] {(byte) 0xDE, (byte) 0xAD, (byte) 0xBE, (byte) 0xEF}));
        Assertions.assertNotEquals(abc, deadBeef);
        plan = getFragmentPlan("select * from t_vb_hash2 where id = 5 and vb in (X'616263', X'DEADBEEF')");
        Assertions.assertTrue(plan.contains("tabletRatio=2/8"), plan);
        Assertions.assertEquals(Set.of(tablets2.get(abc), tablets2.get(deadBeef)), scannedTablets(plan));
    }

    // date_trunc('day', dt) IN (...) holds for every dt in those days, not only for the listed values, so it selects
    // partitions but no buckets.
    @Test
    public void testInOnPartitionExpressionKeepsAllBuckets() throws Exception {
        new MockUp<Partition>() {
            @Mock
            public boolean hasData() {
                return true;
            }
        };
        // It also skips the sub-partitions that were never loaded when it selects tablets.
        new MockUp<PhysicalPartition>() {
            @Mock
            public boolean hasStorageData() {
                return true;
            }
        };
        starRocksAssert.withTable("create table t_vb_daily (dt datetime not null, vb varbinary, id int) " +
                "duplicate key(dt) partition by date_trunc('day', dt) (" +
                "start ('2024-01-01') end ('2024-01-04') every (interval 1 day)) " +
                "distributed by hash(dt, vb) buckets 8 properties('replication_num'='1')");
        starRocksAssert.withTable("create table t_int_daily (dt datetime not null, id int) " +
                "duplicate key(dt) partition by date_trunc('day', dt) (" +
                "start ('2024-01-01') end ('2024-01-04') every (interval 1 day)) " +
                "distributed by hash(dt, id) buckets 8 properties('replication_num'='1')");

        String plan = getFragmentPlan("select * from t_vb_daily where vb = X'10' " +
                "and date_trunc('day', dt) in ('2024-01-01', '2024-01-02')");
        Assertions.assertTrue(plan.contains("partitions=2/3") && plan.contains("tabletRatio=16/16"), plan);
        plan = getFragmentPlan("select * from t_int_daily where id = 5 " +
                "and date_trunc('day', dt) in ('2024-01-01', '2024-01-02')");
        Assertions.assertTrue(plan.contains("partitions=2/3") && plan.contains("tabletRatio=16/16"), plan);

        // An integer cast keeps the listed values, so it still selects their buckets.
        List<Long> tablets = tabletIdsInOrder("t_vb_hash2");
        plan = getFragmentPlan("select * from t_vb_hash2 where cast(id as bigint) in (1, 3) and vb = X''");
        Assertions.assertTrue(plan.contains("CAST(1: id AS BIGINT) IN (1, 3)"), plan);
        Assertions.assertEquals(Set.of(tablets.get(bucket(intBytes(1))), tablets.get(bucket(intBytes(3)))),
                scannedTablets(plan));

        // A comparison on a cast of the column does not stop the column's own IN list from selecting buckets.
        plan = getFragmentPlan("select * from t_vb_hash2 where id in (1, 3) and cast(id as tinyint) > 0 and vb = X''");
        Assertions.assertTrue(plan.contains("CAST(1: id AS TINYINT) > 0"), plan);
        Assertions.assertEquals(Set.of(tablets.get(bucket(intBytes(1))), tablets.get(bucket(intBytes(3)))),
                scannedTablets(plan));
    }

    // A cast partition expression on a VARBINARY column gives an integer partition key, which the filter's bytes do not
    // compare with, so the filter selects every partition.
    @Test
    public void testRangePartitionIgnoresVarbinaryFilter() throws Exception {
        List<Column> columns = Lists.newArrayList(new Column("vb", IntegerType.BIGINT));
        PartitionKey ten = new PartitionKey();
        ten.pushColumn(new IntLiteral(10, IntegerType.BIGINT), PrimitiveType.BIGINT);
        Map<Long, Range<PartitionKey>> ranges = Map.of(
                1L, Range.closedOpen(PartitionKey.createInfinityPartitionKey(columns, false), ten),
                2L, Range.closedOpen(ten, PartitionKey.createInfinityPartitionKey(columns, true)));

        PartitionColumnFilter point = new PartitionColumnFilter();
        point.setLowerBound(new VarBinaryLiteral(new byte[] {0x05}), true);
        point.setUpperBound(new VarBinaryLiteral(new byte[] {0x05}), true);
        PartitionColumnFilter in = new PartitionColumnFilter();
        in.setInPredicateLiterals(Lists.newArrayList(new VarBinaryLiteral(new byte[] {0x05})));

        Assertions.assertEquals(Set.of(1L, 2L),
                new HashSet<>(new RangePartitionPruner(ranges, columns, Map.of("vb", point)).prune()));
        Assertions.assertEquals(Set.of(1L, 2L),
                new HashSet<>(new RangePartitionPruner(ranges, columns, Map.of("vb", in)).prune()));
    }

    private List<Long> tabletIdsInOrder(String table) {
        Partition partition = getOlapTable(table).getPartitions().iterator().next();
        return partition.getDefaultPhysicalPartition().getQueryableBaseIndex().getTabletIdsInOrder();
    }

    private static Set<Long> scannedTablets(String plan) {
        Matcher matcher = Pattern.compile("tabletList=([0-9,]+)").matcher(plan);
        Assertions.assertTrue(matcher.find(), plan);
        return Arrays.stream(matcher.group(1).split(",")).map(Long::valueOf).collect(Collectors.toSet());
    }

    private static int bucket(byte... bytes) {
        CRC32 crc = new CRC32();
        crc.update(bytes, 0, bytes.length);
        return (int) ((crc.getValue() & 0xffffffffL) % 8);
    }

    private static byte[] intBytes(int value) {
        return ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(value).array();
    }

    private static byte[] concat(byte[] head, byte[] tail) {
        byte[] bytes = Arrays.copyOf(head, head.length + tail.length);
        System.arraycopy(tail, 0, bytes, head.length, tail.length);
        return bytes;
    }
}
