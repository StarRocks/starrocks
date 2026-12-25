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

import com.google.common.collect.Maps;
import com.starrocks.persist.proto.StringMapPB;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.BiConsumer;

/**
 * Helpers for copying Java maps into proto map fields.
 */
public final class ProtoMaps {
    private ProtoMaps() {
    }

    /**
     * Copies entries with protobuf-compatible keys and values in iteration order. Gson also omits null-valued
     * entries from a V2 image.
     */
    public static <K, V> Map<K, V> withoutNullValues(Map<K, V> map) {
        Map<K, V> result = new LinkedHashMap<>(map == null ? 0 : map.size());
        forEachNonNull(map, result::put);
        return result;
    }

    public static <K, V> void forEachNonNull(Map<K, V> map, BiConsumer<? super K, ? super V> consumer) {
        if (map != null) {
            map.forEach((key, value) -> {
                if (key != null && value != null) {
                    consumer.accept(key, value);
                }
            });
        }
    }

    /** A Java string map as its wrapper message; a null value is dropped, a proto map cannot hold one. */
    public static StringMapPB toStringMapProto(Map<String, String> map) {
        StringMapPB.Builder builder = StringMapPB.newBuilder();
        forEachNonNull(map, builder::putValues);
        return builder.build();
    }

    public static Map<String, String> fromStringMapProto(StringMapPB pb) {
        return Maps.newHashMap(pb.getValuesMap());
    }
}
