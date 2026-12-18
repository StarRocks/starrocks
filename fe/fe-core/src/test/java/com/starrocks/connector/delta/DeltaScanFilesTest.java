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

package com.starrocks.connector.delta;

import com.starrocks.catalog.Column;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.partitiontraits.DeltaLakePartitionTraits;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.ast.expression.NullLiteral;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.type.IntegerType;
import com.starrocks.type.StringType;
import com.starrocks.type.Type;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.ZoneId;
import java.util.Arrays;
import java.util.List;

public class DeltaScanFilesTest {

    private static Column column(Type type) {
        return new Column("p", type);
    }

    // The Delta protocol writes a NULL partition value as null or ""; the string 'null' is a value.
    @Test
    public void testOnlyNullAndEmptyValuesAreNull() throws Exception {
        PartitionKey key = DeltaScanFiles.partitionKeyFromLog(Arrays.asList(null, "null", "", "a"),
                List.of(column(StringType.STRING), column(StringType.STRING), column(StringType.STRING),
                        column(StringType.STRING)));

        List<LiteralExpr> keys = key.getKeys();
        Assertions.assertInstanceOf(NullLiteral.class, keys.get(0));
        Assertions.assertInstanceOf(StringLiteral.class, keys.get(1));
        Assertions.assertEquals("null", keys.get(1).getStringValue());
        Assertions.assertInstanceOf(NullLiteral.class, keys.get(2));
        Assertions.assertEquals("a", keys.get(3).getStringValue());
    }

    @Test
    public void testEmptyValueOfANonStringColumnIsNull() throws Exception {
        PartitionKey key = DeltaScanFiles.partitionKeyFromLog(
                List.of("", "7"), List.of(column(IntegerType.INT), column(IntegerType.INT)));

        Assertions.assertInstanceOf(NullLiteral.class, key.getKeys().get(0));
        Assertions.assertEquals(7L, key.getKeys().get(1).getLongValue());
    }

    // Partition names keep "null" as their NULL marker, so the name path is unchanged.
    @Test
    public void testPartitionNameNullMarkerStaysNull() throws Exception {
        PartitionKey key = new DeltaLakePartitionTraits().createPartitionKey(List.of("null"),
                List.of(column(IntegerType.INT)));

        Assertions.assertInstanceOf(NullLiteral.class, key.getKeys().get(0));
    }

    @Test
    public void testDecodePathKeepsPlusLiteral() {
        // Spark writes p=a+b unescaped for the value 'a+b'; %-escapes are still decoded.
        Assertions.assertEquals("/p=a+b/part-0.parquet",
                DeltaScanFiles.decodePath("/p=a+b/part-0.parquet"));
        Assertions.assertEquals("/p=a b:c/part-0.parquet",
                DeltaScanFiles.decodePath("/p=a%20b%3Ac/part-0.parquet"));
    }

    @Test
    public void testToSessionWallClock() {
        ZoneId shanghai = ZoneId.of("Asia/Shanghai");
        Assertions.assertEquals("2024-03-31 09:30:00.123456",
                DeltaScanFiles.toSessionWallClock("2024-03-31T01:30:00.123456Z", shanghai, "p"));
        Assertions.assertEquals("2024-03-31 09:30:00.000000",
                DeltaScanFiles.toSessionWallClock("2024-03-31T02:30:00+01:00", shanghai, "p"));
        // DST: 2024-03-31 01:30Z is 03:30 in Berlin
        Assertions.assertEquals("2024-03-31 03:30:00.000000", DeltaScanFiles.toSessionWallClock(
                "2024-03-31T01:30:00Z", ZoneId.of("Europe/Berlin"), "p"));
        // the standard form is a wall clock in every session
        Assertions.assertEquals("2024-03-31 01:30:00",
                DeltaScanFiles.toSessionWallClock("2024-03-31 01:30:00", shanghai, "p"));
        Assertions.assertNull(DeltaScanFiles.toSessionWallClock(null, shanghai, "p"));
        Assertions.assertEquals("", DeltaScanFiles.toSessionWallClock("", shanghai, "p"));
        // the DATETIME range starts at year 0000; New York is UTC-4:56:02 before 1883
        Assertions.assertEquals("0000-12-31 19:03:58.000000", DeltaScanFiles
                .toSessionWallClock("0001-01-01T00:00:00Z", ZoneId.of("America/New_York"), "p"));
        Assertions.assertThrows(StarRocksConnectorException.class, () -> DeltaScanFiles
                .toSessionWallClock("0000-01-01T00:00:00Z", ZoneId.of("America/New_York"), "p"));
    }

    @Test
    public void testParseInstant() {
        Assertions.assertEquals(Instant.parse("2024-03-31T01:30:00Z"),
                DeltaScanFiles.parseInstant("2024-03-31T01:30:00.000000Z"));
        Assertions.assertNull(DeltaScanFiles.parseInstant("2024-03-31 01:30:00"));
        Assertions.assertNull(DeltaScanFiles.parseInstant("2024-03-31T01:30:00"));
    }
}
