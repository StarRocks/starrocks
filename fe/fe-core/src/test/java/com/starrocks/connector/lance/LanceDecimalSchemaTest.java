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

package com.starrocks.connector.lance;

import com.starrocks.common.Config;
import com.starrocks.type.ArrayType;
import com.starrocks.type.Type;
import com.starrocks.type.TypeFactory;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;

public class LanceDecimalSchemaTest {
    @Test
    public void testDecimalScaleMatchesPhysicalRepresentation() {
        boolean original = Config.enable_decimal_v3;
        try {
            for (boolean decimalV3 : List.of(false, true)) {
                Config.enable_decimal_v3 = decimalV3;
                for (int scale : List.of(9, 10)) {
                    String decimal = """
                            {"name":"amount","nullable":true,
                             "type":{"name":"decimal","bitWidth":128,"precision":10,"scale":%d}}
                            """.formatted(scale);
                    for (String field : List.of(decimal,
                            "{\"name\":\"amounts\",\"nullable\":true,\"type\":{\"name\":\"list\"},\"children\":["
                                    + decimal + "]}")) {
                        var schema = com.google.gson.JsonParser.parseString("{\"fields\":[" + field + "]}")
                                .getAsJsonObject();
                        if (!decimalV3 && scale > 9) {
                            var error = Assertions.assertThrows(
                                    com.starrocks.connector.exception.StarRocksConnectorException.class,
                                    () -> LanceApiConverter.fromSchema(schema));
                            Assertions.assertTrue(error.getMessage().contains("DecimalV2's maximum of 9"));
                        } else {
                            Type actual = LanceApiConverter.fromSchema(schema).get(0).getType();
                            if (actual.isArrayType()) {
                                actual = ((ArrayType) actual).getItemType();
                            }
                            Assertions.assertEquals(TypeFactory.createUnifiedDecimalType(10, scale), actual);
                        }
                    }
                }
            }
        } finally {
            Config.enable_decimal_v3 = original;
        }
    }
    @Test
    public void testLegacyDecimalIntegerRangeIncludingNestedFields() {
        boolean original = Config.enable_decimal_v3;
        try {
            for (boolean decimalV3 : List.of(false, true)) {
                Config.enable_decimal_v3 = decimalV3;
                for (int precision : List.of(18, 19, 27, 28, 31, 38)) {
                    for (int scale : List.of(0, 9)) {
                        String decimal = """
                                {"name":"amount","nullable":true,
                                 "type":{"name":"decimal","bitWidth":128,"precision":%d,"scale":%d}}
                                """.formatted(precision, scale);
                        for (String field : List.of(decimal,
                                "{\"name\":\"amounts\",\"nullable\":true,\"type\":{\"name\":\"list\"},\"children\":["
                                        + decimal + "]}",
                                "{\"name\":\"record\",\"nullable\":true,\"type\":{\"name\":\"struct\"},\"children\":["
                                        + decimal + "]}")) {
                            var schema = com.google.gson.JsonParser.parseString("{\"fields\":[" + field + "]}")
                                    .getAsJsonObject();
                            if (!decimalV3 && precision - scale > 18) {
                                Assertions.assertThrows(com.starrocks.connector.exception.StarRocksConnectorException.class,
                                        () -> LanceApiConverter.fromSchema(schema));
                            } else {
                                Assertions.assertDoesNotThrow(() -> LanceApiConverter.fromSchema(schema));
                            }
                        }
                    }
                }
                if (decimalV3) {
                    Assertions.assertEquals(TypeFactory.createUnifiedDecimalType(20, 0),
                            LanceApiConverter.parseType("uint64"));
                } else {
                    Assertions.assertThrows(com.starrocks.connector.exception.StarRocksConnectorException.class,
                            () -> LanceApiConverter.parseType("uint64"));
                }
            }
        } finally {
            Config.enable_decimal_v3 = original;
        }
    }

}
