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

import com.starrocks.utframe.StarRocksAssert;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

public class SimpleCaseComplexTypeTest extends PlanTestBase {

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        StarRocksAssert starRocksAssert = new StarRocksAssert(connectContext);
        starRocksAssert.withTable("create table t_case_cx(" +
                "id INT, a ARRAY<INT>, m MAP<INT,INT>, s STRUCT<x INT, y INT>) " +
                "duplicate key(id) distributed by hash(id) buckets 1 " +
                "properties('replication_num'='1');");
    }

    // The CASE node names the type of its case value in child_type, which has no value for ARRAY / MAP / STRUCT, so
    // the BE got INVALID_TYPE and failed with "node_type: 4". Such a CASE also sends the full type in child_type_desc.
    @Test
    public void testSimpleCaseOnComplexValue() throws Exception {
        String[] sqls = {
                "select case a when [1,2] then 'x' when [3] then 'y' end from t_case_cx",
                "select case m when map{1:2} then 'x' when map{3:4} then 'y' else 'z' end from t_case_cx",
                "select case s when row(1,2) then 'x' when row(3,4) then 'y' end from t_case_cx",
                "select case a when a then 'x' when [3] then 'y' end from t_case_cx",
                "select case id is null when a then 'x' when [1] then 'y' end from t_case_cx",
                "select count(*) from t_case_cx where (case a when [1,2] then 1 when [3] then 2 else 0 end) > 0",
        };
        for (String sql : sqls) {
            String thrift = getThriftPlan(sql);
            assertContains(thrift, "node_type:CASE_EXPR");
            assertContains(thrift, "child_type_desc:TTypeDesc");
        }

        String sql = "select case a when [1,2] then 'x' when [3] then 'y' end from t_case_cx";
        assertContains(getFragmentPlan(sql), "CASE 2: a WHEN [1,2] THEN 'x' WHEN [3] THEN 'y' END");
        // child_type stays INVALID_TYPE, so a BE that does not read child_type_desc rejects the CASE as before
        String thrift = getThriftPlan(sql);
        assertContains(thrift, "child_type:INVALID_TYPE");
        assertContains(thrift, "child_type_desc:TTypeDesc(types:[TTypeNode(type:ARRAY");
    }

    @Test
    public void testScalarSimpleCaseUnchanged() throws Exception {
        String sql = "select case id when 1 then 'x' when 2 then 'y' end from t_case_cx";
        assertContains(getFragmentPlan(sql), "CASE 1: id WHEN 1 THEN 'x' WHEN 2 THEN 'y' END");
        String thrift = getThriftPlan(sql);
        assertContains(thrift, "child_type:INT");
        assertNotContains(thrift, "child_type_desc");
    }
}
