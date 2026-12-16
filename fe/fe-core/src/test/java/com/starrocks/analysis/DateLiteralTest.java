// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package com.starrocks.analysis;

import com.starrocks.catalog.Type;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.util.DateUtils;
import com.starrocks.sql.parser.ParsingException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;

public class DateLiteralTest {

    @Test
    public void testSerializationWithMicroseconds() throws Exception {
        String[] values = {
                "2026-09-09 13:50:32.313000",
                "2026-09-09 14:30:06.957000",
                "2026-09-09 13:50:32.000001",
                "2026-09-09 13:50:32.000064",
                "2026-09-09 13:50:32",
                "0000-01-01 00:00:00",
                "9999-12-31 23:59:59.999999"
        };
        for (String value : values) {
            DateLiteral original = new DateLiteral(value, Type.DATETIME);
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            original.write(new DataOutputStream(bytes));
            DateLiteral restored = DateLiteral.read(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
            Assertions.assertEquals(original.getType(), restored.getType(), value);
            Assertions.assertEquals(original.toLocalDateTime(), restored.toLocalDateTime(), value);
        }

        DateLiteral date = new DateLiteral("2026-09-09", Type.DATE);
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        date.write(new DataOutputStream(bytes));
        DateLiteral restored = DateLiteral.read(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
        Assertions.assertEquals(Type.DATE, restored.getType());
        Assertions.assertEquals(date.toLocalDateTime(), restored.toLocalDateTime());
    }

    @Test
    public void TwoDigitYear() {
        boolean hasException = false;
        try {
            DateLiteral literal = new DateLiteral("1997-10-07", Type.DATE);
            Assertions.assertEquals(1997, literal.getYear());

            DateLiteral literal2 = new DateLiteral("97-10-07", Type.DATE);
            Assertions.assertEquals(1997, literal2.getYear());

            DateLiteral literal3 = new DateLiteral("0097-10-07", Type.DATE);
            Assertions.assertEquals(97, literal3.getYear());

            DateLiteral literal4 = new DateLiteral("99-10-07", Type.DATE);
            Assertions.assertEquals(1999, literal4.getYear());

            DateLiteral literal5 = new DateLiteral("70-10-07", Type.DATE);
            Assertions.assertEquals(1970, literal5.getYear());

            DateLiteral literal6 = new DateLiteral("69-10-07", Type.DATE);
            Assertions.assertEquals(2069, literal6.getYear());

            DateLiteral literal7 = new DateLiteral("00-10-07", Type.DATE);
            Assertions.assertEquals(2000, literal7.getYear());

        } catch (AnalysisException e) {
            e.printStackTrace();
            hasException = true;
        }
        Assertions.assertFalse(hasException);
    }

    @Test
    public void uncheckedCastTo() {
        boolean hasException = false;
        try {
            DateLiteral literal = new DateLiteral("1997-10-07", Type.DATE);
            Expr castToExpr = literal.uncheckedCastTo(Type.DATETIME);
            Assertions.assertTrue(castToExpr instanceof DateLiteral);
            Assertions.assertEquals(castToExpr.type, Type.DATETIME);

            DateLiteral literal2 = new DateLiteral("1997-10-07 12:23:23", Type.DATETIME);
            Expr castToExpr2 = literal2.uncheckedCastTo(Type.DATETIME);
            Assertions.assertTrue(castToExpr2 instanceof DateLiteral);
        } catch (AnalysisException e) {
            e.printStackTrace();
            hasException = true;
        }
        Assertions.assertFalse(hasException);
    }

    @Test
    public void testCompareLiteralMicro() throws ParsingException {
        DateLiteral thisEqual = createDateLiteral("2026-10-08 08:30:18.282585", Type.DATETIME);
        DateLiteral otherEqual = createDateLiteral("2026-10-08 08:30:18.282585", Type.DATETIME);
        Assertions.assertEquals(0, thisEqual.compareLiteral(otherEqual));

        DateLiteral thisLess = createDateLiteral("2026-10-08 08:30:18.282585", Type.DATETIME);
        DateLiteral otherLess = createDateLiteral("2026-10-08 08:30:18.282586", Type.DATETIME);
        Assertions.assertEquals(-1, thisLess.compareLiteral(otherLess));

        DateLiteral thisGreater = createDateLiteral("2026-10-08 08:30:18.282586", Type.DATETIME);
        DateLiteral otherGreater = createDateLiteral("2026-10-08 08:30:18.282585", Type.DATETIME);
        Assertions.assertEquals(1, thisGreater.compareLiteral(otherGreater));

        DateLiteral thisLessSec = createDateLiteral("2026-10-08 08:30:17.282585", Type.DATETIME);
        DateLiteral otherLessSec = createDateLiteral("2026-10-08 08:30:18.282585", Type.DATETIME);
        Assertions.assertEquals(-1, thisLessSec.compareLiteral(otherLessSec));

        DateLiteral thisGreaterSec = createDateLiteral("2026-10-08 08:30:18.282586", Type.DATETIME);
        DateLiteral otherGreaterSec = createDateLiteral("2026-10-08 08:30:17.282585", Type.DATETIME);
        Assertions.assertEquals(1, thisGreaterSec.compareLiteral(otherGreaterSec));
    }

    @Test
    public void testCompareLiteralMili() throws ParsingException {
        DateLiteral thisEqual = createDateLiteral("2026-10-08 08:30:18.000282", Type.DATETIME);
        DateLiteral otherEqual = createDateLiteral("2026-10-08 08:30:18.000282", Type.DATETIME);
        Assertions.assertEquals(0, thisEqual.compareLiteral(otherEqual));

        DateLiteral thisLess = createDateLiteral("2026-10-08 08:30:18.000282", Type.DATETIME);
        DateLiteral otherLess = createDateLiteral("2026-10-08 08:30:18.000283", Type.DATETIME);
        Assertions.assertEquals(-1, thisLess.compareLiteral(otherLess));

        DateLiteral thisGreater = createDateLiteral("2026-10-08 08:30:18.000283", Type.DATETIME);
        DateLiteral otherGreater = createDateLiteral("2026-10-08 08:30:18.000282", Type.DATETIME);
        Assertions.assertEquals(1, thisGreater.compareLiteral(otherGreater));
    }

    @Test
    public void testCompareLiteralLongOnly() throws ParsingException {
        DateLiteral thisEqual = createDateLiteral("2026-10-08 08:30:18", Type.DATETIME);
        DateLiteral otherEqual = createDateLiteral("2026-10-08 08:30:18", Type.DATETIME);
        Assertions.assertEquals(0, thisEqual.compareLiteral(otherEqual));

        DateLiteral thisLess = createDateLiteral("2026-10-08 08:30:18", Type.DATETIME);
        DateLiteral otherLess = createDateLiteral("2026-10-08 08:30:19", Type.DATETIME);
        Assertions.assertEquals(-1, thisLess.compareLiteral(otherLess));

        DateLiteral thisGreater = createDateLiteral("2026-10-08 08:30:19", Type.DATETIME);
        DateLiteral otherGreater = createDateLiteral("2026-10-08 08:30:18", Type.DATETIME);
        Assertions.assertEquals(1, thisGreater.compareLiteral(otherGreater));
    }

    @Test
    public void testCompareLiteralNonDate() throws AnalysisException {
        DateLiteral thisEqual = new DateLiteral(0, 0, 0, 0, 0, 0, 0);
        LiteralExpr otherEqual = new IntLiteral(0);
        Assertions.assertEquals(0, thisEqual.compareLiteral(otherEqual));

        DateLiteral thisLess = new DateLiteral(0, 0, 0, 0, 0, 3, 0);
        LiteralExpr otherLess = new IntLiteral(5);
        Assertions.assertEquals(-1, thisLess.compareLiteral(otherLess));

        DateLiteral thisGreater = new DateLiteral(0, 0, 0, 0, 0, 10, 0);
        LiteralExpr otherGreater = new IntLiteral(5);
        Assertions.assertEquals(1, thisGreater.compareLiteral(otherGreater));

        LiteralExpr otherFloat = new FloatLiteral(0.5, Type.DOUBLE);
        Assertions.assertEquals(thisEqual.getLongValue(), otherFloat.getLongValue());
        Assertions.assertNotEquals(thisEqual.getDoubleValue(), otherFloat.getDoubleValue(), 0.0);
        Assertions.assertEquals(-1, thisEqual.compareLiteral(otherFloat));
    }

    private DateLiteral createDateLiteral(String value, Type type) throws ParsingException {
        try {
            return new DateLiteral(DateUtils.parseStrictDateTime(value), type);
        } catch (Exception e) {
            throw new ParsingException("Invalid date literal: " + value, e);
        }
    }
}
