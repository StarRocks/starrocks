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

#include "types/geo_wkb.h"

#include <gtest/gtest.h>

#include <bit>
#include <limits>
#include <string>
#include <vector>

#include "geo/wkb.h"

namespace starrocks {
namespace {

void u32(std::string& out, uint32_t value, bool little) {
    for (int i = 0; i < 4; ++i) out.push_back(char(value >> (8 * (little ? i : 3 - i))));
}
void f64(std::string& out, double value, bool little) {
    auto bits = std::bit_cast<uint64_t>(value);
    for (int i = 0; i < 8; ++i) out.push_back(char(bits >> (8 * (little ? i : 7 - i))));
}
std::string header(uint32_t type, bool little) {
    std::string out(1, char(little));
    u32(out, type, little);
    return out;
}
std::string shape(uint32_t type, uint32_t dimension, bool little, bool empty = false) {
    auto out = header(type + dimension * 1000, little);
    auto tuple = [&] {
        const uint32_t width = 2 + (dimension == 3 ? 2 : dimension != 0);
        for (uint32_t i = 0; i < width; ++i)
            f64(out, empty ? std::numeric_limits<double>::quiet_NaN() : double(i + 1), little);
    };
    if (type == 1) {
        tuple();
    } else if (type == 2) {
        u32(out, empty ? 0 : 2, little);
        if (!empty) {
            tuple();
            tuple();
        }
    } else if (type == 3) {
        u32(out, empty ? 0 : 1, little);
        if (!empty) {
            u32(out, 4, little);
            for (int i = 0; i < 4; ++i) tuple();
        }
    } else {
        u32(out, empty ? 0 : 1, little);
        if (!empty) out += shape(type == 7 ? 6 : type - 3, dimension, !little);
    }
    return out;
}

TEST(GeoWkbTest, AllFamiliesDimensionsAndByteOrders) {
    const GeoDimensionPB dims[] = {GEO_DIMENSION_XY, GEO_DIMENSION_XYZ, GEO_DIMENSION_XYM, GEO_DIMENSION_XYZM};
    for (bool little : {false, true}) {
        for (uint32_t dimension = 0; dimension < 4; ++dimension) {
            for (uint32_t type = 1; type <= 7; ++type) {
                for (bool empty : {false, true}) {
                    auto bytes = shape(type, dimension, little, empty);
                    const auto original = bytes;
                    auto result = inspect_geo_wkb(Slice(bytes));
                    ASSERT_TRUE(result.ok()) << result.status();
                    EXPECT_EQ(type, result->geometry_type);
                    EXPECT_EQ(dims[dimension], result->dimension);
                    EXPECT_EQ(empty, result->empty);
                    EXPECT_EQ(original, bytes);
                }
            }
        }
    }
}

TEST(GeoWkbTest, EveryTruncationIsRejected) {
    for (uint32_t type = 1; type <= 7; ++type) {
        for (bool little : {false, true}) {
            auto bytes = shape(type, 3, little);
            for (size_t end = 0; end < bytes.size(); ++end)
                EXPECT_FALSE(inspect_geo_wkb(Slice(bytes.data(), end)).ok()) << type << " " << end;
        }
    }
    EXPECT_FALSE(inspect_geo_wkb(Slice()).ok());
}

TEST(GeoWkbTest, DeclaredCountsNeedTheirBytes) {
    // A count is checked against the remaining bytes before any iteration, so a huge declared count fails at once.
    for (uint32_t type = 2; type <= 7; ++type) {
        auto bytes = header(type, true);
        u32(bytes, UINT32_MAX, true);
        EXPECT_FALSE(inspect_geo_wkb(Slice(bytes)).ok());
    }
    auto line = shape(2, 3, true);
    EXPECT_TRUE(inspect_geo_wkb(Slice(line)).ok());
    EXPECT_FALSE(inspect_geo_wkb(Slice(line.data(), line.size() - 1)).ok());
    auto polygon = shape(3, 0, true);
    auto info = inspect_geo_wkb(Slice(polygon));
    ASSERT_TRUE(info.ok());
    EXPECT_EQ(2, info->components); // The polygon and its ring.
}

TEST(GeoWkbTest, HardStackBound) {
    auto bytes = shape(1, 0, true);
    for (uint32_t depth = 2; depth <= 34; ++depth) {
        auto outer = header(7, true);
        u32(outer, 1, true);
        bytes = outer + bytes;
        auto info = inspect_geo_wkb(Slice(bytes));
        EXPECT_EQ(depth <= 33, info.ok());
        WkbGeometry decoded;
        const auto decoded_status =
                WkbCodec::parse_wkb(Slice(bytes), &decoded, WkbCoordinateSemantics::GEOMETRY_CARTESIAN);
        EXPECT_EQ(info.ok(), decoded_status.ok());
        if (!info.ok()) {
            EXPECT_EQ("WKB nesting limit exceeded", info.status().message());
        }
    }
}

TEST(GeoWkbTest, InvalidHeadersChildrenAndTrailingBytes) {
    auto point = shape(1, 0, true);
    point[0] = 2;
    EXPECT_FALSE(inspect_geo_wkb(Slice(point)).ok());
    for (uint32_t code : {0u, 8u, 4001u, 0x80000001u, 0x20000001u}) {
        auto bytes = header(code, true);
        EXPECT_FALSE(inspect_geo_wkb(Slice(bytes)).ok());
    }
    auto multi = header(4, true);
    u32(multi, 1, true);
    EXPECT_FALSE(inspect_geo_wkb(Slice(multi + shape(2, 0, true))).ok());
    EXPECT_FALSE(inspect_geo_wkb(Slice(multi + shape(1, 1, true))).ok());
    auto bytes = shape(1, 0, true) + "x";
    EXPECT_FALSE(inspect_geo_wkb(Slice(bytes)).ok());
}

TEST(GeoWkbTest, EmptyChildrenAndMixedCollection) {
    auto collection = header(7, true);
    u32(collection, 2, true);
    auto bytes = collection + shape(1, 0, false, true) + shape(3, 0, true, true);
    auto info = inspect_geo_wkb(Slice(bytes));
    ASSERT_TRUE(info.ok());
    EXPECT_TRUE(info->empty);
    EXPECT_EQ(3, info->components);
    bytes = collection + shape(1, 0, false) + shape(2, 2, true);
    info = inspect_geo_wkb(Slice(bytes));
    ASSERT_TRUE(info.ok());
    EXPECT_FALSE(info->empty);
    EXPECT_EQ(GEO_DIMENSION_MIXED, info->dimension);
    EXPECT_EQ(3, info->coordinates);
}

TEST(GeoWkbTest, ResultOutlivesInput) {
    auto info = [] {
        auto bytes = shape(3, 1, false);
        return inspect_geo_wkb(Slice(bytes));
    }();
    ASSERT_TRUE(info.ok());
    EXPECT_EQ(3, info->geometry_type);
    EXPECT_EQ(4, info->coordinates);
    EXPECT_EQ(GEO_DIMENSION_XYZ, info->dimension);
}

TEST(GeoWkbTest, HostileBuffersStayLinearInSize) {
    uint32_t state = 0x9e3779b9;
    for (size_t attempt = 0; attempt < 4096; ++attempt) {
        auto bytes = shape(1 + attempt % 7, attempt % 4, attempt % 2);
        for (size_t i = attempt % 3; i < bytes.size(); i += 7) {
            state = state * 1664525 + 1013904223;
            bytes[i] = char(state >> 24);
        }
        auto info = inspect_geo_wkb(Slice(bytes));
        if (info.ok()) {
            // Every component needs at least a 4-byte count or header, and every coordinate at least 16 bytes.
            EXPECT_LE(info->components, bytes.size() / 4);
            EXPECT_LE(info->coordinates, bytes.size() / 16);
            EXPECT_GE(info->geometry_type, 1);
            EXPECT_LE(info->geometry_type, 7);
        }
    }
}

} // namespace
} // namespace starrocks
