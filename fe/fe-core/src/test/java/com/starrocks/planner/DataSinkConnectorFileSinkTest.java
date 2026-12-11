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

package com.starrocks.planner;

import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class DataSinkConnectorFileSinkTest {
    private static boolean isConnectorFileSink(Class<? extends DataSink> clazz) {
        return Mockito.mock(clazz, Mockito.CALLS_REAL_METHODS).isConnectorFileSink();
    }

    @Test
    public void testConnectorFileSinks() {
        // The sinks FragmentInstance#getTableSinkDop listed by class before isConnectorFileSink() existed.
        assertTrue(isConnectorFileSink(IcebergTableSink.class));
        assertTrue(isConnectorFileSink(IcebergDeleteSink.class));
        assertTrue(isConnectorFileSink(HiveTableSink.class));
        assertTrue(isConnectorFileSink(TableFunctionTableSink.class));

        assertFalse(isConnectorFileSink(IcebergRowDeltaSink.class));
        assertFalse(isConnectorFileSink(PaimonTableSink.class));
        assertFalse(isConnectorFileSink(OlapTableSink.class));
        assertFalse(isConnectorFileSink(MysqlTableSink.class));
        assertFalse(isConnectorFileSink(BlackHoleTableSink.class));
        assertFalse(isConnectorFileSink(SchemaTableSink.class));
    }
}
