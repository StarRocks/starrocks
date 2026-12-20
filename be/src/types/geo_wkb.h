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

#pragma once

#include <cstddef>
#include <cstdint>

#include "base/coding.h"
#include "base/string/slice.h"
#include "common/statusor.h"
#include "gen_cpp/types.pb.h"

namespace starrocks {

// Values match the OGC Simple Features WKB geometry type numbers.
enum class WkbGeometryType : uint32_t {
    POINT = 1,
    LINESTRING = 2,
    POLYGON = 3,
    MULTIPOINT = 4,
    MULTILINESTRING = 5,
    MULTIPOLYGON = 6,
    GEOMETRYCOLLECTION = 7,
};

// The numeric code of a base geometry type, without ISO Z/M offsets.
constexpr uint32_t wkb_type_code(WkbGeometryType type) {
    return static_cast<uint32_t>(type);
}

// True when code is one of the seven OGC base geometry types, without ISO Z/M offsets.
constexpr bool is_wkb_geometry_type(uint32_t code) {
    return code >= static_cast<uint32_t>(WkbGeometryType::POINT) &&
           code <= static_cast<uint32_t>(WkbGeometryType::GEOMETRYCOLLECTION);
}

// The type code follows the one-byte byte order (0 big endian, 1 little endian).
constexpr size_t kWkbTypeOffset = sizeof(uint8_t);
// Every ISO WKB geometry starts with this header: the byte-order byte and the uint32 type code.
constexpr size_t kWkbHeaderSize = kWkbTypeOffset + sizeof(uint32_t);
// An ISO XY POINT is the header followed by two doubles.
constexpr size_t kWkbXyPointSize = kWkbHeaderSize + 2 * sizeof(double);

// True when wkb has the size and header of an ISO XY POINT in either byte order. inspect_geo_wkb accepts
// every such payload, including POINT EMPTY (an all-NaN pair). Coordinate values are not checked.
inline bool is_iso_xy_point(Slice wkb) {
    if (wkb.size != kWkbXyPointSize) return false;
    const auto* type = reinterpret_cast<const uint8_t*>(wkb.data) + kWkbTypeOffset;
    constexpr uint32_t kPoint = wkb_type_code(WkbGeometryType::POINT);
    return (wkb.data[0] == 1 && decode_fixed32_le(type) == kPoint) ||
           (wkb.data[0] == 0 && decode_fixed32_be(type) == kPoint);
}

// Limits apply to one structural scan, independently of producer-validation metadata.
struct GeoWkbLimits {
    size_t max_bytes = 64 * 1024 * 1024;
    uint32_t max_depth = 64;
    uint32_t max_components = 1'000'000;
    uint32_t max_coordinates = 1'000'000;
};

// No pointers into the input and no decoded coordinate arrays. Safe to retain by value.
struct GeoWkbInfo {
    WkbGeometryType geometry_type{}; // Without ISO Z/M offsets; 0 only before inspection.
    GeoDimensionPB dimension = GEO_DIMENSION_UNKNOWN;
    uint32_t components = 0;  // Geometries plus polygon rings.
    uint32_t coordinates = 0; // Includes the NaN tuple representing POINT EMPTY.
    bool empty = true;
};

// Read ISO WKB without normalizing it. Supports both byte orders and XY/Z/M/ZM.
// This checks structure, not topology, CRS, coordinate ranges or compute capability.
// EWKB flags/SRID are deliberately not accepted here: conversion belongs to SQL boundaries.
// Allocation-free; recursion is capped at 64 even if a caller supplies a larger limit.
StatusOr<GeoWkbInfo> inspect_geo_wkb(Slice wkb, const GeoWkbLimits& limits = {});

// A structural check with the default limits needs no coordinate decoding for an ISO XY POINT.
inline Status validate_geo_wkb_structure(Slice wkb) {
    constexpr size_t kTypeOffset = sizeof(uint8_t); // ISO byte order is one byte.
    constexpr size_t kPointSize = kTypeOffset + sizeof(uint32_t) + 2 * sizeof(double);
    constexpr auto kPointType = static_cast<uint32_t>(WkbGeometryType::POINT);
    constexpr GeoWkbLimits kLimits;
    // The fast path is only correct if inspect_geo_wkb accepts every such POINT under the default limits.
    static_assert(kLimits.max_bytes >= kPointSize && kLimits.max_depth >= 1 && kLimits.max_components >= 1 &&
                          kLimits.max_coordinates >= 1,
                  "the default GeoWkbLimits must admit an ISO XY POINT");
    if (wkb.size == kPointSize) {
        const auto* type = reinterpret_cast<const uint8_t*>(wkb.data) + kTypeOffset;
        if ((wkb.data[0] == 1 && decode_fixed32_le(type) == kPointType) ||
            (wkb.data[0] == 0 && decode_fixed32_be(type) == kPointType)) {
            return Status::OK();
        }
    }
    return inspect_geo_wkb(wkb, kLimits).status();
}

} // namespace starrocks
