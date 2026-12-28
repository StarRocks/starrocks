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

package com.starrocks.hive.reader;

import com.starrocks.jni.connector.ColumnType;
import org.apache.hadoop.hive.common.type.Timestamp;
import org.apache.hadoop.hive.serde2.io.TimestampWritableV2;
import org.apache.hadoop.hive.serde2.lazy.LazyTimestamp;
import org.apache.hadoop.hive.serde2.lazy.objectinspector.primitive.LazyPrimitiveObjectInspectorFactory;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.PrimitiveObjectInspectorFactory;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;

public class TestHiveColumnValue {
    @Test
    public void testTimestampKeepsFraction() {
        String text = "2023-01-01 00:00:00.123456";
        LocalDateTime expected = LocalDateTime.of(2023, 1, 1, 0, 0, 0, 123456000);
        TimestampWritableV2 writable = new TimestampWritableV2(Timestamp.valueOf(text));

        HiveColumnValue value = new HiveColumnValue(
                PrimitiveObjectInspectorFactory.writableTimestampObjectInspector, writable, "UTC");
        Assertions.assertEquals(expected, value.getDateTime(ColumnType.TypeValue.DATETIME));

        // text based formats
        LazyTimestamp lazy = new LazyTimestamp(LazyPrimitiveObjectInspectorFactory.LAZY_TIMESTAMP_OBJECT_INSPECTOR);
        lazy.getWritableObject().set(Timestamp.valueOf(text));
        value = new HiveColumnValue(LazyPrimitiveObjectInspectorFactory.LAZY_TIMESTAMP_OBJECT_INSPECTOR, lazy, "UTC");
        Assertions.assertEquals(expected, value.getDateTime(ColumnType.TypeValue.DATETIME));
    }
}
