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

package com.starrocks.persist.image;

import com.starrocks.catalog.StringVariant;
import com.starrocks.catalog.TabletRangeProtoConverter;
import com.starrocks.catalog.Variant;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.persist.proto.VariantPB;
import com.starrocks.type.BooleanType;
import com.starrocks.type.DateType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.Type;
import com.starrocks.type.TypeFactory;
import com.starrocks.type.TypeProtoConverter;
import com.starrocks.type.VarcharType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static com.starrocks.persist.image.ProtoInstanceAssertions.assertInstances;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class TabletRangeProtoConverterTest {
    static Stream<Arguments> types() {
        return Stream.of(
                Arguments.of(BooleanType.BOOLEAN, "true"),
                Arguments.of(IntegerType.INT, "10"),
                Arguments.of(IntegerType.LARGEINT, "170141183460469231731687303715884105727"),
                Arguments.of(TypeFactory.createVarcharType(32), "boundary"),
                Arguments.of(DateType.DATETIME, "2024-01-02 03:04:05"),
                Arguments.of(TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL64, 18, 4), "123.4567"));
    }

    @ParameterizedTest(name = "{0}: preserve sentinel types and ordering")
    @MethodSource("types")
    public void testSentinelsMatchV2(Type type, String normalValue) throws Exception {
        Variant ordinary = Variant.of(type, normalValue);
        List<Variant> source = List.of(Variant.minVariant(type), Variant.nullVariant(type),
                ordinary, Variant.maxVariant(type));
        List<Variant> restored = new ArrayList<>();
        for (Variant value : source) {
            Variant v2 = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(value, Variant.class), Variant.class);
            VariantPB pb = assertInstances(TabletRangeProtoConverter.toProto(value));
            Variant v3 = TabletRangeProtoConverter.fromProto(VariantPB.parseFrom(pb.toByteArray()));
            assertEquals(value.getClass(), v2.getClass());
            assertEquals(value.getClass(), v3.getClass());
            assertEquals(type, v3.getType());
            assertEquals(value, v2);
            assertEquals(value, v3);
            if (value != ordinary) {
                assertEquals(VariantPB.InstanceCase.INSTANCE_NOT_SET, pb.getInstanceCase());
            }
            restored.add(v3);
        }
        // MIN < NULL < ordinary values < MAX, including comparisons across concrete variant classes.
        for (int i = 0; i < restored.size(); i++) {
            for (int j = 0; j < restored.size(); j++) {
                assertEquals(Integer.compare(i, j), Integer.signum(restored.get(i).compareTo(restored.get(j))));
                assertEquals(Integer.compare(i, j),
                        Integer.signum(Variant.compatibleCompare(restored.get(i), restored.get(j))));
            }
        }
    }

    @Test
    public void testAbsentScalarPayloadIsDistinctFromNullSentinel() throws Exception {
        for (VariantPB.Kind kind : List.of(VariantPB.Kind.STRING, VariantPB.Kind.BOOL, VariantPB.Kind.INT,
                VariantPB.Kind.LARGE_INT, VariantPB.Kind.DATE, VariantPB.Kind.DECIMAL, VariantPB.Kind.STRING_BYTES)) {
            VariantPB missing = VariantPB.newBuilder().setKind(kind)
                    .setType(TypeProtoConverter.toProto(IntegerType.INT)).build();
            assertThrows(IllegalArgumentException.class, () -> TabletRangeProtoConverter.fromProto(missing));
        }
        VariantPB sentinel = assertInstances(TabletRangeProtoConverter.toProto(Variant.nullVariant(VarcharType.VARCHAR)));
        assertEquals(VariantPB.InstanceCase.INSTANCE_NOT_SET, sentinel.getInstanceCase());
        Variant restoredSentinel = TabletRangeProtoConverter.fromProto(VariantPB.parseFrom(sentinel.toByteArray()));
        assertEquals(Variant.nullVariant(VarcharType.VARCHAR), restoredSentinel);
    }

    @Test
    public void testLegacyTextKeepsItsWireRepresentation() throws Exception {
        VariantPB legacy = VariantPB.newBuilder().setKind(VariantPB.Kind.STRING)
                .setType(TypeProtoConverter.toProto(VarcharType.VARCHAR)).setStringValue("é\0雪").build();
        Variant restored = TabletRangeProtoConverter.fromProto(VariantPB.parseFrom(legacy.toByteArray()));
        assertEquals("é\0雪", restored.getStringValue());
        assertArrayEquals(legacy.toByteArray(), TabletRangeProtoConverter.toProto(restored).toByteArray());
    }

    @Test
    public void testRawStringBytesAndMissingPayload() throws Exception {
        byte[] boundary = {(byte) 0xc3, 0, (byte) 0xff};
        Variant source = new StringVariant(VarcharType.VARCHAR, boundary);
        VariantPB record = assertInstances(TabletRangeProtoConverter.toProto(source));
        assertEquals(VariantPB.Kind.STRING_BYTES, record.getKind());
        assertArrayEquals(boundary, record.getStringBytes().toByteArray());
        Variant restored = TabletRangeProtoConverter.fromProto(VariantPB.parseFrom(record.toByteArray()));
        assertEquals(VarcharType.VARCHAR, restored.getType());
        assertArrayEquals(boundary, restored.getBytesValue());
        assertThrows(IllegalArgumentException.class,
                () -> TabletRangeProtoConverter.fromProto(record.toBuilder().clearStringBytes().build()));
    }

    @Test
    public void testMissingIntegerTypeRejectsTheRange() {
        VariantPB raw = VariantPB.newBuilder().setKind(VariantPB.Kind.INT).setIntValue(7).build();
        assertThrows(IllegalArgumentException.class, () -> TabletRangeProtoConverter.fromProto(raw));
    }
}
