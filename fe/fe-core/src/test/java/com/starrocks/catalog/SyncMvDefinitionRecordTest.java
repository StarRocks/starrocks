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

import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.type.AggStateDesc;
import com.starrocks.type.ArrayType;
import com.starrocks.type.CharType;
import com.starrocks.type.DecimalType;
import com.starrocks.type.FloatType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.MapType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.StructField;
import com.starrocks.type.StructType;
import com.starrocks.type.Type;
import com.starrocks.type.VarbinaryType;
import com.starrocks.type.VarcharType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class SyncMvDefinitionRecordTest {

    @Test
    public void testRecordedTypeScalars() {
        Assertions.assertEquals("INT", SyncMvDefinitionRecord.recordedType(IntegerType.INT));
        Assertions.assertEquals("VARCHAR", SyncMvDefinitionRecord.recordedType(new VarcharType(10)));
        Assertions.assertEquals("VARCHAR", SyncMvDefinitionRecord.recordedType(new VarcharType(65533)));
        Assertions.assertEquals("CHAR", SyncMvDefinitionRecord.recordedType(new CharType(3)));
        Assertions.assertEquals("DECIMAL64(18,2)",
                SyncMvDefinitionRecord.recordedType(new DecimalType(PrimitiveType.DECIMAL64, 18, 2)));
        Assertions.assertEquals("DECIMAL128(38,2)",
                SyncMvDefinitionRecord.recordedType(new DecimalType(PrimitiveType.DECIMAL128, 38, 2)));
        Assertions.assertEquals("DOUBLE", SyncMvDefinitionRecord.recordedType(FloatType.DOUBLE));
    }

    @Test
    public void testRecordedTypeNested() {
        Assertions.assertEquals("ARRAY<VARCHAR>",
                SyncMvDefinitionRecord.recordedType(new ArrayType(new VarcharType(5))));
        Assertions.assertEquals("MAP<INT,DECIMAL32(9,3)>",
                SyncMvDefinitionRecord.recordedType(
                        new MapType(IntegerType.INT, new DecimalType(PrimitiveType.DECIMAL32, 9, 3))));
        ArrayList<StructField> fields = new ArrayList<>();
        fields.add(new StructField("a", IntegerType.INT));
        fields.add(new StructField("b", new VarcharType(3)));
        Assertions.assertEquals("STRUCT<a INT,b VARCHAR>",
                SyncMvDefinitionRecord.recordedType(new StructType(fields)));
    }

    @Test
    public void testRecordedTypeAggState() {
        Type type = VarbinaryType.VARBINARY.clone();
        type.setAggStateDesc(new AggStateDesc("sum", IntegerType.BIGINT, List.of(IntegerType.INT), true));
        Assertions.assertEquals("VARBINARY|sum(INT)->BIGINT nullable", SyncMvDefinitionRecord.recordedType(type));

        Type notNullable = VarbinaryType.VARBINARY.clone();
        notNullable.setAggStateDesc(new AggStateDesc("sum", IntegerType.BIGINT, List.of(IntegerType.INT), false));
        Assertions.assertEquals("VARBINARY|sum(INT)->BIGINT", SyncMvDefinitionRecord.recordedType(notNullable));
    }

    @Test
    public void testCaptureAndLookup() {
        Column key = new Column("k", IntegerType.INT);
        Column mv = new Column("mv_x", IntegerType.INT);
        IntLiteral expr = new IntLiteral(1);
        expr.setType(IntegerType.INT);
        mv.setDefineExpr(expr);

        SyncMvDefinitionRecord record = SyncMvDefinitionRecord.capture(7L, List.of(key, mv));
        Assertions.assertEquals(7L, record.getSqlMode());
        Assertions.assertEquals("INT", record.getResultType("MV_X"));
        Assertions.assertEquals("INT", record.getResultType("__starrocks_shadow_mv_x"));
        Assertions.assertNull(record.getResultType("k"));
    }

    @Test
    public void testGsonRoundTrip() {
        SyncMvDefinitionRecord record = new SyncMvDefinitionRecord(5L, Map.of("Mv_X", "DECIMAL128(38,2)"));
        String json = GsonUtils.GSON.toJson(record);
        Assertions.assertTrue(json.contains("\"sqlMode\""));
        Assertions.assertTrue(json.contains("\"resultTypes\""));
        SyncMvDefinitionRecord copy = GsonUtils.GSON.fromJson(json, SyncMvDefinitionRecord.class);
        Assertions.assertEquals(5L, copy.getSqlMode());
        Assertions.assertEquals("DECIMAL128(38,2)", copy.getResultType("mv_x"));
    }
}
