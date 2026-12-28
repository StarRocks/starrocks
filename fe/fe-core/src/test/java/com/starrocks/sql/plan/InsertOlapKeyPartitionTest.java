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

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

// INSERT INTO an OLAP table with PARTITION (column = value) passed the analyzer and then failed in the BE on an
// empty partition list. It is rejected during analysis, as PARTITION (column = value) is when reading a table.
public class InsertOlapKeyPartitionTest extends PlanTestBase {

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        starRocksAssert.withTable("CREATE TABLE t_insert_key_part (d DATE NOT NULL, k INT NULL) " +
                "DUPLICATE KEY(d) PARTITION BY RANGE (d) (" +
                "PARTITION p2024_01 VALUES [('2024-01-01'), ('2024-02-01')), " +
                "PARTITION p2024_02 VALUES [('2024-02-01'), ('2024-03-01'))) " +
                "DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        starRocksAssert.withTable("CREATE TABLE t_insert_key_auto (d VARCHAR(20) NOT NULL, k INT NULL) " +
                "DUPLICATE KEY(d) PARTITION BY (d) " +
                "DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
    }

    @Test
    public void testKeyFormRejected() {
        String[] sqls = {
                "insert into t_insert_key_part partition (d = '2024-01-15') values ('2024-01-15', 9)",
                "insert into t_insert_key_part partition (d = '2024-01-15') select '2024-01-15', 9",
                "insert overwrite t_insert_key_part partition (d = '2024-01-15') values ('2024-01-15', 9)",
        };
        for (String sql : sqls) {
            Exception e = Assertions.assertThrows(Exception.class, () -> getFragmentPlan(sql), sql);
            assertContains(e.getMessage(), "PARTITION (column = value) is not supported when inserting into " +
                    "table 't_insert_key_part'; specify partition names, as in PARTITION (p1)");
        }
    }

    @Test
    public void testAutomaticPartitionTable() throws Exception {
        // INSERT OVERWRITE creates the partition from the values, so it keeps working.
        String plan = getFragmentPlan(
                "insert overwrite t_insert_key_auto partition (d = '2024-01-15') values ('2024-01-15', 9)");
        assertContains(plan, "OLAP TABLE SINK");

        String sql = "insert into t_insert_key_auto partition (d = '2024-01-15') values ('2024-01-15', 9)";
        Exception e = Assertions.assertThrows(Exception.class, () -> getFragmentPlan(sql), sql);
        assertContains(e.getMessage(), "PARTITION (column = value) is not supported when inserting into " +
                "table 't_insert_key_auto'");
    }

    @Test
    public void testPartitionNamesStillWork() throws Exception {
        String plan = getFragmentPlan("insert into t_insert_key_part partition (p2024_01) values ('2024-01-16', 2)");
        assertContains(plan, "OLAP TABLE SINK");
    }
}
