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

import com.starrocks.sql.parser.ParsingException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class StructDottedFieldNameTest extends PlanTestBase {

    // A dotted STRUCT field name (STRUCT<a.b INT>) leaked a raw NullPointerException
    @Test
    public void testDottedStructFieldName() {
        String[] sqls = {
                "select cast(null as struct<a.b int>)",
                "select cast(null as struct<x int, a.b int>)",
                "select cast(null as array<struct<a.b.c int>>)",
        };
        for (String sql : sqls) {
            ParsingException e = Assertions.assertThrows(ParsingException.class, () -> getFragmentPlan(sql), sql);
            assertContains(e.getMessage(), "must be a single identifier");
        }
    }

    @Test
    public void testQuotedDottedStructFieldName() throws Exception {
        // EXPLAIN avoids the view round trip, whose type serialization drops field-name quotes on 4.0.
        assertContains(getFragmentPlan("explain select cast(null as struct<`a.b` int>)"), "RESULT SINK");
    }
}
