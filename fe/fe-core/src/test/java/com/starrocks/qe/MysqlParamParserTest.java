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

package com.starrocks.qe;

import com.starrocks.common.AnalysisException;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.type.PrimitiveType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;

public class MysqlParamParserTest {
    private static final int UNSIGNED = 0x8000;

    // `raw` is what the client puts on the wire, in the little-endian width of the type.
    private static LiteralExpr parseInteger(int typeCode, int width, long raw) throws AnalysisException {
        ByteBuffer data = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN);
        data.putLong(raw);
        data.flip();
        data.limit(width);
        LiteralExpr literal = MysqlParamParser.createLiteral(typeCode, data);
        Assertions.assertEquals(0, data.remaining());
        return literal;
    }

    @ParameterizedTest
    @CsvSource({
            // type code, width, wire value, expected value, expected type
            "1, 1, 1, 1, SMALLINT",
            "1, 1, -1, 255, SMALLINT",
            "2, 2, 1, 1, INT",
            "2, 2, -1, 65535, INT",
            "3, 4, 1, 1, BIGINT",
            "3, 4, -1, 4294967295, BIGINT",
            "8, 8, 1, 1, BIGINT",
            "8, 8, 9223372036854775807, 9223372036854775807, BIGINT",
            "8, 8, -1, 18446744073709551615, LARGEINT",
    })
    public void testUnsignedInteger(int typeCode, int width, long raw, String value, PrimitiveType type)
            throws Exception {
        LiteralExpr literal = parseInteger(typeCode | UNSIGNED, width, raw);
        Assertions.assertEquals(value, literal.getStringValue());
        Assertions.assertEquals(type, literal.getType().getPrimitiveType());
    }

    @ParameterizedTest
    @CsvSource({
            "1, 1, -1, TINYINT",
            "2, 2, -1, SMALLINT",
            "2, 2, -32768, SMALLINT",
            "2, 2, 32767, SMALLINT",
            "3, 4, -1, INT",
            "8, 8, -1, BIGINT",
    })
    public void testSignedInteger(int typeCode, int width, long raw, PrimitiveType type) throws Exception {
        LiteralExpr literal = parseInteger(typeCode, width, raw);
        Assertions.assertEquals(String.valueOf(raw), literal.getStringValue());
        Assertions.assertEquals(type, literal.getType().getPrimitiveType());
    }

    @Test
    public void testUnsignedFlagOnNonIntegerType() throws Exception {
        ByteBuffer data = ByteBuffer.wrap(new byte[] {3, 'a', 'b', 'c'}).order(ByteOrder.LITTLE_ENDIAN);
        Assertions.assertEquals("abc", MysqlParamParser.createLiteral(253 | UNSIGNED, data).getStringValue());
    }

    @Test
    public void testUnknownTypeStillFails() {
        AnalysisException e = Assertions.assertThrows(AnalysisException.class,
                () -> MysqlParamParser.createLiteral(99 | UNSIGNED, ByteBuffer.allocate(8)));
        Assertions.assertTrue(e.getMessage().contains("unknown mysql type code"), e.getMessage());
    }
}
