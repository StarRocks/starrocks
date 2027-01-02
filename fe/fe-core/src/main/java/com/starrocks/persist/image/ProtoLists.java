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

import com.google.common.collect.Iterables;
import com.starrocks.persist.proto.Int32ListPB;
import com.starrocks.persist.proto.Int64ListPB;
import com.starrocks.persist.proto.NullableInt64ListPB;
import com.starrocks.persist.proto.NullableInt64PB;
import com.starrocks.persist.proto.StringListPB;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/** Helpers for nullable image lists. A present wrapper preserves an explicitly empty collection. */
public final class ProtoLists {
    private ProtoLists() {
    }

    public static <T> Iterable<T> nonNullValues(Collection<T> values) {
        return values == null ? Collections.emptyList() : Iterables.filter(values, Objects::nonNull);
    }

    public static Int32ListPB int32List(Collection<Integer> values) {
        return Int32ListPB.newBuilder().addAllValues(nonNullValues(values)).build();
    }

    public static List<Integer> toIntegers(Int32ListPB pb) {
        return new ArrayList<>(pb.getValuesList());
    }

    public static Int64ListPB int64List(Collection<Long> values) {
        return Int64ListPB.newBuilder().addAllValues(nonNullValues(values)).build();
    }

    public static List<Long> toLongs(Int64ListPB pb) {
        return new ArrayList<>(pb.getValuesList());
    }

    public static NullableInt64ListPB nullableInt64List(Collection<Long> values) {
        NullableInt64ListPB.Builder builder = NullableInt64ListPB.newBuilder();
        if (values != null) {
            for (Long value : values) {
                NullableInt64PB.Builder item = NullableInt64PB.newBuilder();
                if (value != null) {
                    item.setValue(value);
                }
                builder.addValues(item);
            }
        }
        return builder.build();
    }

    public static List<Long> toNullableLongs(NullableInt64ListPB pb) {
        List<Long> values = new ArrayList<>(pb.getValuesCount());
        for (NullableInt64PB item : pb.getValuesList()) {
            values.add(item.hasValue() ? item.getValue() : null);
        }
        return values;
    }

    public static StringListPB stringList(Collection<String> values) {
        return StringListPB.newBuilder().addAllValues(nonNullValues(values)).build();
    }

    public static List<String> toStrings(StringListPB pb) {
        return new ArrayList<>(pb.getValuesList());
    }
}
