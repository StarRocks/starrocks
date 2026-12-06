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

package com.starrocks.type;

import com.baidu.bjf.remoting.protobuf.ProtobufProxy;
import com.starrocks.catalog.Column;
import com.starrocks.mysql.MysqlCodec;
import com.starrocks.mysql.MysqlColType;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.proto.PTypeDesc;
import com.starrocks.sql.common.TypeManager;
import com.starrocks.thrift.TPrimitiveType;
import com.starrocks.thrift.TTypeDesc;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class TimestampTzTypeTest {
    private static final Type TSTZ = TimestampTzType.TIMESTAMPTZ;

    @Test
    public void testPrimitiveType() {
        assertEquals(PrimitiveType.TIMESTAMPTZ, TSTZ.getPrimitiveType());
        assertTrue(TSTZ.isTimestampTzType());
        assertTrue(PrimitiveType.TIMESTAMPTZ.isTimestampTzType());
        assertEquals(16, PrimitiveType.TIMESTAMPTZ.getTypeSize());
        assertFalse(PrimitiveType.TIMESTAMPTZ.isDateType());
        assertFalse(TSTZ.isDateType());
        assertEquals("timestamptz", TSTZ.toSql());
        assertSame(TSTZ, TypeFactory.createType(PrimitiveType.TIMESTAMPTZ));
    }

    @Test
    public void testSerialization() throws Exception {
        assertEquals(TPrimitiveType.TIMESTAMPTZ, TypeSerializer.toThrift(PrimitiveType.TIMESTAMPTZ));
        assertEquals(PrimitiveType.TIMESTAMPTZ, TypeDeserializer.fromThrift(TPrimitiveType.TIMESTAMPTZ));

        TTypeDesc thrift = TypeSerializer.toThrift(TSTZ);
        assertEquals(TPrimitiveType.TIMESTAMPTZ, thrift.types.get(0).scalar_type.type);
        assertEquals(TSTZ, TypeDeserializer.fromThrift(thrift));

        var codec = ProtobufProxy.create(PTypeDesc.class);
        PTypeDesc protobuf = codec.decode(codec.encode(TypeSerializer.toProtobuf(TSTZ)));
        assertEquals(TSTZ, TypeDeserializer.fromProtobuf(protobuf));

        Type nested = new ArrayType(new StructType(List.of(TSTZ)));
        assertEquals(nested, TypeDeserializer.fromThrift(TypeSerializer.toThrift(nested)));

        assertEquals(TSTZ, GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(TSTZ, Type.class), Type.class));
    }

    @Test
    public void testNotYetSupportedOperations() {
        // No storage yet.
        assertFalse(((ScalarType) TSTZ).isSupported());
        // Values compare by instant, but the BE does not hash them that way yet.
        assertFalse(TSTZ.canJoinOn());
        assertFalse(TSTZ.canGroupBy());
        assertFalse(TSTZ.canOrderBy());
        assertFalse(TSTZ.canPartitionBy());
        assertFalse(TSTZ.canDistinct());
        assertFalse(TSTZ.canStatistic());
        assertFalse(TSTZ.canDistributedBy());
        assertFalse(TSTZ.canBeWindowFunctionArgumentTypes());
        assertFalse(TSTZ.canApplyToNumeric());
        assertFalse(TSTZ.supportBloomFilter());
        assertFalse(TSTZ.supportZoneMap());
    }

    @Test
    public void testNoCompatibleTypes() {
        // TypeCompatibilityMatrix's static checks must accept the new type.
        assertEquals(TSTZ, TypeManager.getAssignmentCompatibleType(TSTZ, TSTZ, false));
        for (Type other : List.of(DateType.DATETIME, DateType.DATE, VarcharType.VARCHAR, IntegerType.BIGINT)) {
            assertTrue(TypeManager.getAssignmentCompatibleType(TSTZ, other, false).isInvalid(), other.toSql());
            assertTrue(TypeManager.getAssignmentCompatibleType(other, TSTZ, false).isInvalid(), other.toSql());
            assertTrue(TypeManager.getCompatibleTypeForBinary(false, TSTZ, other).isInvalid(), other.toSql());
        }
        assertFalse(PrimitiveType.isImplicitCast(PrimitiveType.DATETIME, PrimitiveType.TIMESTAMPTZ));
        assertFalse(PrimitiveType.isImplicitCast(PrimitiveType.TIMESTAMPTZ, PrimitiveType.DATETIME));
    }

    @Test
    public void testMysqlResultMetadata() {
        // The BE sends values as text: "2024-08-19 01:36:41 Asia/Tokyo".
        assertEquals(MysqlColType.MYSQL_TYPE_STRING, MysqlCodec.toMysqlType(PrimitiveType.TIMESTAMPTZ));
        assertEquals(64, MysqlCodec.getMysqlResultSetFieldLength(TSTZ));
        assertEquals(MysqlCodec.getMysqlResultSetFieldCharsetIndex(VarcharType.VARCHAR),
                MysqlCodec.getMysqlResultSetFieldCharsetIndex(TSTZ));
    }

    @Test
    public void testColumnJson() {
        Column column = new Column("ts", TSTZ);
        Column restored = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(column), Column.class);
        assertEquals(TSTZ, restored.getType());
    }
}
