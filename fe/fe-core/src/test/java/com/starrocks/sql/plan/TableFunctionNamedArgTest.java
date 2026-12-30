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

import com.starrocks.sql.analyzer.SemanticException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class TableFunctionNamedArgTest extends PlanTestBase {

    // A repeated named argument of a table function failed with a bare IllegalStateException
    // ("Unknown error") instead of the "duplicate parameter" error of the scalar path
    @Test
    public void testDuplicateNamedArgument() {
        String[][] cases = {
                {"select * from table(generate_series(start => 1, start => 2, `end` => 3)) t", "start"},
                {"select * from table(generate_series(start => 1, `end` => 3, `end` => 5)) t", "end"},
                {"select * from table(generate_series(start => 1, `end` => 3, step => 1, step => 2)) t", "step"},
        };
        for (String[] c : cases) {
            SemanticException e = Assertions.assertThrows(SemanticException.class, () -> getFragmentPlan(c[0]), c[0]);
            assertContains(e.getMessage(), "generate_series() duplicate parameter '" + c[1] + "'");
        }
    }

    @Test
    public void testNamedArguments() throws Exception {
        assertContains(getFragmentPlan("select * from table(generate_series(start => 1, `end` => 3)) t"),
                "TableValueFunction");
        assertContains(getFragmentPlan("select * from table(generate_series(`end` => 9, start => 1, step => 2)) t"),
                "TableValueFunction");
    }
}
