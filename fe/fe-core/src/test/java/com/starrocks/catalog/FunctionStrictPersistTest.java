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

package com.starrocks.catalog;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.persist.proto.FunctionPB;
import com.starrocks.thrift.TFunctionBinaryType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.Type;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

// "strict" = "true" is stored as Function.strict: in the journal (JSON), in the image (FunctionPB), in SHOW CREATE
// FUNCTION, and in the TFunction sent to the BE.
public class FunctionStrictPersistTest {
    private static ScalarFunction newUdf(boolean strict) {
        ScalarFunction function = ScalarFunction.createUdf(new FunctionName("db", "add_one"),
                new Type[] {IntegerType.BIGINT}, IntegerType.BIGINT, false, TFunctionBinaryType.SRJAR,
                "http://host/udf.jar", "example.AddOne", "", "", null);
        function.setStrict(strict);
        return function;
    }

    @Test
    public void testJournalRoundTrip() {
        for (boolean strict : new boolean[] {false, true}) {
            Function restored = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(newUdf(strict)), Function.class);
            Assertions.assertInstanceOf(ScalarFunction.class, restored);
            Assertions.assertEquals(strict, restored.isStrict());
        }
    }

    @Test
    public void testJournalEntryWithoutTheFieldIsNotStrict() {
        JsonObject json = JsonParser.parseString(GsonUtils.GSON.toJson(newUdf(true))).getAsJsonObject();
        Assertions.assertTrue(json.has("strict"));
        json.remove("strict");
        Function restored = GsonUtils.GSON.fromJson(json, Function.class);
        Assertions.assertFalse(restored.isStrict());
    }

    @Test
    public void testImageRoundTrip() {
        FunctionPB strict = newUdf(true).toProto();
        Assertions.assertTrue(strict.getCore().getStrict());
        Assertions.assertTrue(Function.fromProto(strict).isStrict());

        // The default is not written, and an image without the field reads as not strict.
        FunctionPB notStrict = newUdf(false).toProto();
        Assertions.assertFalse(notStrict.getCore().hasStrict());
        Assertions.assertFalse(Function.fromProto(notStrict).isStrict());
    }

    @Test
    public void testCopyKeepsIt() {
        Assertions.assertTrue(newUdf(true).copy().isStrict());
        Assertions.assertFalse(newUdf(false).copy().isStrict());
    }

    @Test
    public void testSentToTheBackend() {
        Assertions.assertTrue(newUdf(true).toThrift().isStrict());
        Assertions.assertFalse(newUdf(false).toThrift().isSetStrict());
    }

    @Test
    public void testShownByShowFunctions() {
        Assertions.assertTrue(newUdf(true).toSql(false).contains("\"strict\" = \"true\""), newUdf(true).toSql(false));
        Assertions.assertFalse(newUdf(false).toSql(false).contains("strict"), newUdf(false).toSql(false));
        Assertions.assertTrue(newUdf(true).getProperties().contains("\"strict\":\"true\""), newUdf(true).getProperties());
        Assertions.assertFalse(newUdf(false).getProperties().contains("strict"), newUdf(false).getProperties());
    }
}
