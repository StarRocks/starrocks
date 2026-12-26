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

package com.starrocks.odps.reader;

import com.aliyun.odps.data.SimpleStruct;
import com.aliyun.odps.type.StructTypeInfo;
import com.aliyun.odps.type.TypeInfoFactory;
import com.starrocks.jni.connector.ColumnType;
import com.starrocks.jni.connector.ColumnValue;
import org.junit.jupiter.api.Test;

import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class OdpsColumnValueTest {
    @Test
    void testSessionTimeZone() {
        Instant instant = Instant.parse("2024-01-01T00:00:00.123456Z");
        for (String zone : List.of("+08:00", "Asia/Shanghai")) {
            OdpsColumnValue value = new OdpsColumnValue(instant, TypeInfoFactory.DATETIME, OdpsSplitScanner.parseTimeZone(zone));
            assertEquals(LocalDateTime.parse("2024-01-01T08:00:00.123456"), value.getDateTime(ColumnType.TypeValue.DATETIME));
        }
        OdpsColumnValue utc = new OdpsColumnValue(instant, TypeInfoFactory.DATETIME, OdpsSplitScanner.parseTimeZone("UTC"));
        assertEquals(LocalDateTime.parse("2024-01-01T00:00:00.123456"), utc.getDateTime(ColumnType.TypeValue.DATETIME));
    }

    @Test
    void testRegionAndFixedOffsetDifferDuringHistoricalDaylightSavingTime() {
        Instant summer = Instant.parse("1990-07-01T00:00:00Z");
        ZoneId shanghai = OdpsSplitScanner.parseTimeZone("Asia/Shanghai");
        ZoneId fixed = OdpsSplitScanner.parseTimeZone("+08:00");
        assertEquals(LocalDateTime.of(1990, 7, 1, 9, 0), LocalDateTime.ofInstant(summer, shanghai));
        assertEquals(LocalDateTime.of(1990, 7, 1, 8, 0), LocalDateTime.ofInstant(summer, fixed));
    }

    @Test
    void testDaylightSavingTransition() {
        ZoneId zone = OdpsSplitScanner.parseTimeZone("America/Los_Angeles");
        Instant transition = Instant.parse("2024-03-10T10:00:00Z");
        OdpsColumnValue before = new OdpsColumnValue(transition.minusSeconds(1), TypeInfoFactory.TIMESTAMP, zone);
        OdpsColumnValue after = new OdpsColumnValue(transition, TypeInfoFactory.TIMESTAMP, zone);
        assertEquals(LocalDateTime.parse("2024-03-10T01:59:59"), before.getDateTime(ColumnType.TypeValue.DATETIME));
        assertEquals(LocalDateTime.parse("2024-03-10T03:00:00"), after.getDateTime(ColumnType.TypeValue.DATETIME));
    }

    @Test
    void testNestedValuesInheritSessionTimeZone() {
        StructTypeInfo type = TypeInfoFactory.getStructTypeInfo(List.of("events"), List.of(
                TypeInfoFactory.getArrayTypeInfo(TypeInfoFactory.getMapTypeInfo(TypeInfoFactory.TIMESTAMP,
                        TypeInfoFactory.DATETIME))));
        SimpleStruct row = new SimpleStruct(type, List.of(List.of(Map.of(Instant.EPOCH, Instant.EPOCH.plusSeconds(1)))));
        OdpsColumnValue value = new OdpsColumnValue(row, type, OdpsSplitScanner.parseTimeZone("-05:00"));
        List<ColumnValue> fields = new ArrayList<>();
        List<ColumnValue> elements = new ArrayList<>();
        List<ColumnValue> keys = new ArrayList<>();
        List<ColumnValue> values = new ArrayList<>();
        value.unpackStruct(List.of(0), fields);
        fields.get(0).unpackArray(elements);
        elements.get(0).unpackMap(keys, values);
        assertEquals(LocalDateTime.parse("1969-12-31T19:00:00"), keys.get(0).getDateTime(ColumnType.TypeValue.DATETIME));
        assertEquals(LocalDateTime.parse("1969-12-31T19:00:01"), values.get(0).getDateTime(ColumnType.TypeValue.DATETIME));
    }

    @Test
    void testMissingAndInvalidTimeZone() {
        assertEquals(ZoneId.systemDefault(), OdpsSplitScanner.parseTimeZone(null));
        assertEquals(ZoneId.systemDefault(), OdpsSplitScanner.parseTimeZone(""));
        assertThrows(DateTimeException.class, () -> OdpsSplitScanner.parseTimeZone("Invalid/Zone"));
    }
}
