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
import org.junit.jupiter.api.Test;

/**
 * The ODBC escape {fn ...} cast the function to FunctionCallExpr, but database(), user(), current_user()
 * and the other information functions are parsed into InformationFunction, so they failed with a
 * ClassCastException. They must still go through the ODBC function whitelist.
 */
public class OdbcEscapeFunctionTest extends PlanTestBase {

    @Test
    public void testOdbcEscapeInformationFunctions() throws Exception {
        String plan = getFragmentPlan("select {fn database()}, {fn user()}, {fn current_user()}, {fn current_user}");
        assertContains(plan, "RESULT SINK");
        // a regular function still goes through the ODBC mapping
        plan = getFragmentPlan("select {fn ucase('a')}, {fn truncate(1.25, 1)}");
        assertContains(plan, "ucase('a')");
        assertContains(plan, "truncate(1.25, 1)");
    }

    @Test
    public void testOdbcEscapeRejectsFunctionsOutsideWhitelist() {
        String[] sqls = {
                "select {fn schema()}",
                "select {fn catalog()}",
                "select {fn current_role()}",
                "select {fn connection_id()}",
                "select {fn date_format(now(), '%Y')}",
        };
        for (String sql : sqls) {
            Exception e = Assertions.assertThrows(Exception.class, () -> getFragmentPlan(sql), sql);
            Assertions.assertTrue(e.getMessage().contains("Invalid odbc scalar function"),
                    sql + ": " + e.getMessage());
        }
    }
}
