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

import com.google.gson.JsonDeserializationContext;
import com.google.gson.JsonDeserializer;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParseException;
import com.starrocks.type.GeoType;
import com.starrocks.type.GeoTypeDescriptor;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.ScalarType;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Objects;

/**
 * Restores {@link GeoType} through its constructor, which GSON's reflective adapter bypasses, so that metadata read
 * back is validated and its CRS canonicalized like a newly created type.
 * <p>
 * An incomplete or conflicting descriptor must not stop the FE from loading its metadata: the column falls back to a
 * plain {@link ScalarType} without a descriptor, as in {@code TypeProtoConverter}. The next image no longer contains
 * the rejected descriptor, so the warning carries the original JSON.
 */
public class GeoTypeDeserializer implements JsonDeserializer<ScalarType> {
    private static final Logger LOG = LogManager.getLogger(GeoTypeDeserializer.class);

    @Override
    public ScalarType deserialize(JsonElement jsonElement, java.lang.reflect.Type type,
                                  JsonDeserializationContext context) throws JsonParseException {
        JsonObject json = jsonElement.getAsJsonObject();
        PrimitiveType primitive = context.deserialize(json.get("type"), PrimitiveType.class);
        // GSON fills the descriptor without running its constructor either.
        GeoTypeDescriptor stored = context.deserialize(json.get("geo"), GeoTypeDescriptor.class);
        try {
            Objects.requireNonNull(stored, "missing GEO descriptor");
            return new GeoType(primitive, new GeoTypeDescriptor(
                    stored.logicalType(), stored.edgeAlgorithm(), stored.crs(), stored.srid()));
        } catch (IllegalArgumentException | NullPointerException e) {
            LOG.warn("Invalid GEO type in metadata, restoring the scalar type: {}", json, e);
            return new ScalarType(primitive == null ? PrimitiveType.INVALID_TYPE : primitive);
        }
    }
}
