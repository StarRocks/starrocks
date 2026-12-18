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

package com.starrocks.persist.gson.internal;

import com.google.gson.Gson;
import com.google.gson.JsonParseException;
import com.google.gson.TypeAdapter;
import com.google.gson.TypeAdapterFactory;
import com.google.gson.reflect.TypeToken;
import com.google.gson.stream.JsonReader;
import com.google.gson.stream.JsonWriter;
import com.starrocks.type.GeoType;
import com.starrocks.type.GeoTypeDescriptor;

import java.io.IOException;
import java.util.Objects;

public final class GeoTypeAdapterFactory implements TypeAdapterFactory {
    @Override
    public <T> TypeAdapter<T> create(Gson gson, TypeToken<T> type) {
        if (type.getRawType() != GeoType.class) {
            return null;
        }
        TypeAdapter<T> delegate = gson.getDelegateAdapter(this, type);
        return new TypeAdapter<T>() {
            @Override
            public void write(JsonWriter out, T value) throws IOException {
                delegate.write(out, value);
            }

            @Override
            public T read(JsonReader in) throws IOException {
                T value = delegate.read(in);
                GeoType geo = (GeoType) value;
                // Gson fills these fields without running either constructor.
                try {
                    GeoTypeDescriptor descriptor = Objects.requireNonNull(geo.getGeoDescriptor(), "Missing GEO descriptor");
                    Objects.requireNonNull(geo.getPrimitiveType(), "Missing GEO primitive");
                    Objects.requireNonNull(descriptor.logicalType(), "Missing GEO logicalType");
                    Objects.requireNonNull(descriptor.edgeAlgorithm(), "Missing GEO edgeAlgorithm");
                    Objects.requireNonNull(descriptor.crs(), "Missing GEO crs");
                    descriptor.validate(geo.getPrimitiveType());
                } catch (IllegalArgumentException | NullPointerException e) {
                    throw new JsonParseException("Invalid GeoType metadata: " + e.getMessage(), e);
                }
                return value;
            }
        }.nullSafe();
    }
}
