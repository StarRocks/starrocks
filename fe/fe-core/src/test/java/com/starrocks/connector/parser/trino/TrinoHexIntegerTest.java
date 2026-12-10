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

package com.starrocks.connector.parser.trino;

import io.trino.sql.parser.ParsingException;
import io.trino.sql.tree.LongLiteral;
import io.trino.sql.tree.Query;
import io.trino.sql.tree.QuerySpecification;
import io.trino.sql.tree.SingleColumn;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class TrinoHexIntegerTest {
    private long value(String expression) {
        Query query = (Query) TrinoParser.parse("SELECT " + expression);
        QuerySpecification body = (QuerySpecification) query.getQueryBody();
        return ((LongLiteral) ((SingleColumn) body.getSelect().getSelectItems().get(0)).getExpression()).getValue();
    }

    @Test
    public void testHexadecimalIntegers() {
        Assertions.assertEquals(63, value("0x3F"));
        Assertions.assertEquals(63, value("0X3f"));
        Assertions.assertEquals(63, value("0x_3F"));
        Assertions.assertEquals(63, value("0x3_F"));
        Assertions.assertEquals(0, value("0x000"));
        Assertions.assertEquals(63, value("0x" + "0".repeat(16384) + "3F"));
        Assertions.assertEquals(Long.MAX_VALUE, value("0x7fff_ffff_ffff_ffff"));
        Assertions.assertEquals(Long.MIN_VALUE, value("-0x8000000000000000"));
        Assertions.assertEquals(Long.MIN_VALUE, value("- /* sign */ 0x8000000000000000"));
    }

    @Test
    public void testInvalidTokensAndOverflow() {
        for (String expression : new String[] {"0x", "0x_", "0x3__F", "0x3F_", "0xFG", "0x3Fz",
                "0x8000000000000000", "0xffffffffffffffff", "-0x8000000000000001", "-(0x8000000000000000)"}) {
            Assertions.assertThrows(ParsingException.class, () -> TrinoParser.parse("SELECT " + expression), expression);
        }
    }

    @Test
    public void testNonNumericLexemesRemainUnchanged() {
        String sql = "SELECT '0x3F', \"0x3F\", X'3F', U&'0x3F', col0x3F, 0x3F /* 0xFF */ -- 0xAB\n";
        String printed = TrinoParser.parse(sql).toString();
        Assertions.assertTrue(printed.contains("'0x3F'"));
        Assertions.assertTrue(printed.contains("\"0x3F\""));
        Assertions.assertTrue(printed.contains("X'3F'"));
        Assertions.assertTrue(printed.contains("col0x3F"));
        Assertions.assertTrue(printed.contains("63"));
    }

    @Test
    public void testOriginalLocationsAndMultipleStatements() {
        ParsingException error = Assertions.assertThrows(ParsingException.class,
                () -> TrinoParser.parse("SELECT 0x3F,\n       )"));
        Assertions.assertEquals(2, error.getLineNumber());
        Assertions.assertEquals(8, error.getColumnNumber());
        Assertions.assertDoesNotThrow(() -> TrinoParserUtils.toStatement(
                "SELECT from_utf8(to_utf8('a'), 0x3F)", 0));
    }
}
