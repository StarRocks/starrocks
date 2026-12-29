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

package com.starrocks.sql.parser;

import com.starrocks.qe.SessionVariable;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class OdbcEscapeNonFunctionTest {

    private static void parse(String sql) {
        SqlParser.parse(sql, new SessionVariable());
    }

    @Test
    void testFunctionParsedIntoPredicate() {
        ParsingException e = Assertions.assertThrows(ParsingException.class,
                () -> parse("select {fn isnull(v1)} from t0"));
        Assertions.assertTrue(e.getMessage().contains("Invalid odbc scalar function 'v1 IS NULL'"), e.getMessage());
        e = Assertions.assertThrows(ParsingException.class,
                () -> parse("select {fn isnull(v1)} not match_any array_map((x, y) -> x + y, [1], [2]) from t0"));
        Assertions.assertTrue(e.getMessage().contains("Invalid odbc scalar function"), e.getMessage());
    }

    @Test
    void testOdbcFunctions() {
        parse("select {fn ucase(v1)}, {fn abs(v1)}, {fn database()} from t0");
        ParsingException e = Assertions.assertThrows(ParsingException.class,
                () -> parse("select {fn md5(v1)} from t0"));
        Assertions.assertTrue(e.getMessage().contains("Invalid odbc scalar function"), e.getMessage());
    }
}
