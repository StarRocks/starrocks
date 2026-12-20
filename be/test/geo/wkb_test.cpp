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

#include "geo/wkb.h"

#include <gtest/gtest.h>

#include <cstdint>
#include <cstring>
#include <limits>
#include <random>
#include <string>
#include <utility>
#include <vector>

namespace starrocks {
namespace {

std::string from_hex(const std::string& hex) {
    auto value = [](char digit) -> uint8_t {
        if (digit >= '0' && digit <= '9') {
            return digit - '0';
        }
        if (digit >= 'a' && digit <= 'f') {
            return digit - 'a' + 10;
        }
        return digit - 'A' + 10;
    };

    EXPECT_EQ(0, hex.size() % 2);
    std::string bytes;
    bytes.reserve(hex.size() / 2);
    for (size_t i = 0; i + 1 < hex.size(); i += 2) {
        bytes.push_back(static_cast<char>((value(hex[i]) << 4) | value(hex[i + 1])));
    }
    return bytes;
}

void append_uint32_little_endian(uint32_t value, std::string* output) {
    for (size_t i = 0; i < sizeof(uint32_t); ++i) {
        output->push_back(static_cast<char>((value >> (i * 8)) & 0xff));
    }
}

void append_collection_header(uint32_t count, std::string* output) {
    output->push_back(1);
    append_uint32_little_endian(static_cast<uint32_t>(WkbGeometryType::GEOMETRYCOLLECTION), output);
    append_uint32_little_endian(count, output);
}

TEST(WkbCodecTest, ValidatesCrs84CoordinateBounds) {
    for (double longitude : {-180.0, 180.0}) {
        for (double latitude : {-90.0, 90.0}) {
            EXPECT_TRUE(is_valid_crs84_coordinate(longitude, latitude));
        }
    }
    EXPECT_TRUE(is_valid_crs84_coordinate(0, 0));
    EXPECT_FALSE(is_valid_crs84_coordinate(180.0000001, 0));
    EXPECT_FALSE(is_valid_crs84_coordinate(0, -90.0000001));
    const double infinity = std::numeric_limits<double>::infinity();
    for (double invalid : {std::numeric_limits<double>::quiet_NaN(), infinity, -infinity}) {
        EXPECT_FALSE(is_valid_crs84_coordinate(invalid, 0));
        EXPECT_FALSE(is_valid_crs84_coordinate(0, invalid));
    }
}

TEST(WkbCodecTest, RoundTripsAllSupportedGeometryTypes) {
    const std::vector<std::pair<std::string, std::string>> cases = {
            {"point (30.1 10.25)", "POINT (30.1 10.25)"},
            {"POINT (+1 -2)", "POINT (1 -2)"},
            {"LINESTRING(30 10,10 30,40 40)", "LINESTRING (30 10, 10 30, 40 40)"},
            {"POLYGON((30 10,40 40,20 40,10 20,30 10),(20 20,25 20,25 25,20 20))",
             "POLYGON ((30 10, 40 40, 20 40, 10 20, 30 10), (20 20, 25 20, 25 25, 20 20))"},
            {"MULTIPOINT(10 40,(40 30),20 20,30 10)", "MULTIPOINT ((10 40), (40 30), (20 20), (30 10))"},
            {"MULTILINESTRING((10 10,20 20,10 40),(40 40,30 30,40 20,30 10))",
             "MULTILINESTRING ((10 10, 20 20, 10 40), (40 40, 30 30, 40 20, 30 10))"},
            {"MULTIPOLYGON(((30 20,45 40,10 40,30 20)))", "MULTIPOLYGON (((30 20, 45 40, 10 40, 30 20)))"},
            {"GEOMETRYCOLLECTION(POINT(4 6),LINESTRING(4 6,7 10))",
             "GEOMETRYCOLLECTION (POINT (4 6), LINESTRING (4 6, 7 10))"},
    };

    for (const auto& [input, expected] : cases) {
        WkbGeometry geometry;
        Status status = WkbCodec::parse_wkt(input, &geometry);
        ASSERT_TRUE(status.ok()) << input << ": " << status.to_string();

        std::string wkb;
        status = WkbCodec::to_wkb(geometry, &wkb);
        ASSERT_TRUE(status.ok()) << status.to_string();

        WkbGeometry decoded;
        status = WkbCodec::parse_wkb(Slice(wkb), &decoded);
        ASSERT_TRUE(status.ok()) << status.to_string();

        std::string normalized;
        status = WkbCodec::to_wkt(decoded, &normalized);
        ASSERT_TRUE(status.ok()) << status.to_string();
        EXPECT_EQ(expected, normalized);
    }
}

TEST(WkbCodecTest, RoundTripsEmptyGeometries) {
    const std::vector<std::string> cases = {
            "POINT EMPTY",
            "LINESTRING EMPTY",
            "POLYGON EMPTY",
            "MULTIPOINT EMPTY",
            "MULTILINESTRING EMPTY",
            "MULTIPOLYGON EMPTY",
            "GEOMETRYCOLLECTION EMPTY",
    };

    for (const auto& input : cases) {
        WkbGeometry geometry;
        Status status = WkbCodec::parse_wkt(input, &geometry);
        ASSERT_TRUE(status.ok()) << input << ": " << status.to_string();
        EXPECT_TRUE(geometry.empty);

        std::string wkb;
        ASSERT_TRUE(WkbCodec::to_wkb(geometry, &wkb).ok());

        WkbGeometry decoded;
        ASSERT_TRUE(WkbCodec::parse_wkb(Slice(wkb), &decoded).ok());
        std::string normalized;
        ASSERT_TRUE(WkbCodec::to_wkt(decoded, &normalized).ok());
        EXPECT_EQ(input, normalized);
    }
}

TEST(WkbCodecTest, AcceptsBothByteOrdersAndWritesCanonicalLittleEndian) {
    const std::string little_endian = from_hex("0101000000000000000000f03f0000000000000040");
    const std::string big_endian = from_hex("00000000013ff00000000000004000000000000000");

    for (const auto& input : {little_endian, big_endian}) {
        WkbGeometry geometry;
        Status status = WkbCodec::parse_wkb(Slice(input), &geometry);
        ASSERT_TRUE(status.ok()) << status.to_string();
        ASSERT_EQ(WkbGeometryType::POINT, geometry.type);
        ASSERT_EQ(1, geometry.coordinates.size());
        EXPECT_DOUBLE_EQ(1.0, geometry.coordinates[0].x);
        EXPECT_DOUBLE_EQ(2.0, geometry.coordinates[0].y);

        std::string canonical;
        ASSERT_TRUE(WkbCodec::to_wkb(geometry, &canonical).ok());
        EXPECT_EQ(little_endian, canonical);
    }
}

TEST(WkbCodecTest, CanonicalWriterPreservesFiniteDoubleBits) {
    const std::vector<std::pair<std::string, std::string>> cases = {
            // Signed zero and the smallest positive/negative subnormal values.
            {"010100000000000000000000800000000000000000", "010100000000000000000000800000000000000000"},
            {"000000000100000000000000018000000000000001", "010100000001000000000000000100000000000080"},
            // The largest finite Cartesian coordinates must not be rounded or narrowed.
            {"00000000017fefffffffffffffffefffffffffffff", "0101000000ffffffffffffef7fffffffffffffefff"},
    };
    for (const auto& [input_hex, expected_hex] : cases) {
        const auto input = from_hex(input_hex);
        WkbGeometry geometry;
        const auto status = WkbCodec::parse_wkb(Slice(input), &geometry, WkbCoordinateSemantics::GEOMETRY_CARTESIAN);
        ASSERT_TRUE(status.ok()) << status.to_string();

        std::string canonical;
        ASSERT_TRUE(WkbCodec::to_wkb(geometry, &canonical, WkbCoordinateSemantics::GEOMETRY_CARTESIAN).ok());
        EXPECT_EQ(from_hex(expected_hex), canonical);
    }
}

TEST(WkbCodecTest, CanonicalWriterNormalizesEmptyPointNanPayloads) {
    const std::string expected = from_hex("0101000000000000000000f87f000000000000f87f");
    const std::vector<std::string> inputs = {
            "0101000000010000000000f87f020000000000f8ff", // Signed quiet NaNs with payloads.
            "0101000000010000000000f07f010000000000f0ff", // Signed signaling NaNs.
            "00000000017ff8000000000001fff8000000000002", // Big-endian quiet NaNs.
            "00000000017ff0000000000001fff0000000000001", // Big-endian signaling NaNs.
    };
    for (const auto& input_hex : inputs) {
        const auto input = from_hex(input_hex);
        WkbGeometry geometry;
        ASSERT_TRUE(WkbCodec::parse_wkb(Slice(input), &geometry).ok());
        ASSERT_TRUE(geometry.empty);
        std::string canonical;
        ASSERT_TRUE(WkbCodec::to_wkb(geometry, &canonical).ok());
        EXPECT_EQ(expected, canonical);
    }
}

TEST(WkbCodecTest, CanonicalWriterPreservesMultiByteCounts) {
    WkbGeometry polygon;
    polygon.type = WkbGeometryType::POLYGON;
    polygon.rings.emplace_back(257, WkbCoordinate{1.0, -2.0});
    std::string expected = from_hex("01030000000100000001010000");
    const std::string point = from_hex("000000000000f03f00000000000000c0");
    for (size_t i = 0; i < 257; ++i) {
        expected.append(point);
    }
    std::string canonical;
    ASSERT_TRUE(WkbCodec::to_wkb(polygon, &canonical).ok());
    EXPECT_EQ(expected, canonical);

    WkbGeometry empty_point;
    empty_point.empty = true;
    WkbGeometry collection;
    collection.type = WkbGeometryType::GEOMETRYCOLLECTION;
    collection.children.assign(256, empty_point);
    expected = from_hex("010700000000010000");
    const std::string empty = from_hex("0101000000000000000000f87f000000000000f87f");
    for (size_t i = 0; i < 256; ++i) {
        expected.append(empty);
    }
    ASSERT_TRUE(WkbCodec::to_wkb(collection, &canonical).ok());
    EXPECT_EQ(expected, canonical);
}

TEST(WkbCodecTest, SupportsEmptyChildrenInMultiGeometries) {
    const std::vector<std::string> cases = {
            "MULTIPOINT (EMPTY, (1 2))",
            "MULTILINESTRING (EMPTY, (1 2, 3 4))",
            "MULTIPOLYGON (EMPTY, ((0 0, 1 0, 1 1, 0 0)))",
            "GEOMETRYCOLLECTION (POINT EMPTY, LINESTRING EMPTY)",
    };

    for (const auto& input : cases) {
        WkbGeometry geometry;
        Status status = WkbCodec::parse_wkt(input, &geometry);
        ASSERT_TRUE(status.ok()) << input << ": " << status.to_string();

        std::string wkb;
        ASSERT_TRUE(WkbCodec::to_wkb(geometry, &wkb).ok());
        WkbGeometry decoded;
        ASSERT_TRUE(WkbCodec::parse_wkb(Slice(wkb), &decoded).ok());

        std::string normalized;
        ASSERT_TRUE(WkbCodec::to_wkt(decoded, &normalized).ok());
        EXPECT_EQ(input, normalized);
    }
}

TEST(WkbCodecTest, RoundTripsManyEmptyPointsWithinSharedElementBudget) {
    constexpr size_t kEmptyPoints = 600'000;
    std::string input = "MULTIPOINT (";
    input.reserve(input.size() + kEmptyPoints * 7);
    for (size_t i = 0; i < kEmptyPoints; ++i) {
        if (i != 0) {
            input.append(", ");
        }
        input.append("EMPTY");
    }
    input.push_back(')');

    WkbGeometry geometry;
    Status status = WkbCodec::parse_wkt(input, &geometry);
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_EQ(kEmptyPoints, geometry.children.size());

    std::string wkb;
    ASSERT_TRUE(WkbCodec::to_wkb(geometry, &wkb).ok());
    constexpr size_t kCollectionHeaderSize = sizeof(uint8_t) + 2 * sizeof(uint32_t);
    constexpr size_t kEmptyPointWkbSize = sizeof(uint8_t) + sizeof(uint32_t) + 2 * sizeof(double);
    EXPECT_EQ(kCollectionHeaderSize + kEmptyPoints * kEmptyPointWkbSize, wkb.size());

    geometry = WkbGeometry();
    WkbGeometry decoded;
    status = WkbCodec::parse_wkb(Slice(wkb), &decoded);
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_EQ(kEmptyPoints, decoded.children.size());
    EXPECT_TRUE(decoded.children.front().empty);
    EXPECT_TRUE(decoded.children.back().empty);
}

TEST(WkbCodecTest, NestedChildDeclarationsFailOnTheirFirstChild) {
    // Declared counts reserve nothing ahead, so a nested declaration that fits the remaining bytes fails on the
    // first child it cannot read instead of allocating for all of them.
    constexpr uint32_t kInnerChildren = 999'999;
    constexpr size_t kMinimumChildWkbSize = sizeof(uint8_t) + sizeof(uint32_t) + sizeof(uint32_t);
    std::string input;
    append_collection_header(2, &input);
    append_collection_header(kInnerChildren, &input);
    input.resize(input.size() + kInnerChildren * kMinimumChildWkbSize);

    WkbGeometry geometry;
    Status status = WkbCodec::parse_wkb(Slice(input), &geometry);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(std::string::npos, status.to_string().find("unsupported geometry type"));
}

TEST(WkbCodecTest, RoundTripsMoreThanOneMillionCoordinates) {
    // Above the element cap the codec used to apply, which inspect_geo_wkb never enforced on writes.
    constexpr uint32_t kPoints = 1'000'001;
    std::string input;
    input.reserve(1 + 2 * sizeof(uint32_t) + size_t(kPoints) * 2 * sizeof(double));
    input.push_back(1);
    append_uint32_little_endian(static_cast<uint32_t>(WkbGeometryType::LINESTRING), &input);
    append_uint32_little_endian(kPoints, &input);
    for (uint32_t i = 0; i < kPoints; ++i) {
        for (double value : {double(i % 360) - 180, double(i % 180) - 90}) {
            uint64_t bits;
            memcpy(&bits, &value, sizeof(bits));
            for (size_t b = 0; b < sizeof(bits); ++b) input.push_back(static_cast<char>(bits >> (8 * b)));
        }
    }

    WkbGeometry geometry;
    Status status = WkbCodec::parse_wkb(Slice(input), &geometry);
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_EQ(kPoints, geometry.coordinates.size());
    std::string output;
    ASSERT_TRUE(WkbCodec::to_wkb(geometry, &output).ok());
    EXPECT_EQ(input, output);
}

TEST(WkbCodecTest, RejectsMalformedWkt) {
    const std::vector<std::string> cases = {
            "",                                   // no type
            "POINT (1-2)",                        // ordinates need whitespace
            "POINT Z (1 2 3)",                    // dimensional coordinates are not in phase one
            "POINT (NaN 2)",                      // non-finite coordinate
            "POINT (0x1p1 2)",                    // hexadecimal floating point is not OGC WKT
            "POINT (1e 2)",                       // exponent requires at least one digit
            "LINESTRING (1 2)",                   // too few vertices
            "POLYGON ((0 0, 1 0, 1 1, 0 1))",     // ring is not closed
            "MULTIPOINT (LINESTRING (0 0, 1 1))", // wrong child syntax
            "SRID=4326;POINT (1 2)",              // EWKT is deliberately deferred
            "POINT (1 2) trailing",               // trailing input
    };

    for (const auto& input : cases) {
        WkbGeometry geometry;
        EXPECT_FALSE(WkbCodec::parse_wkt(input, &geometry).ok()) << input;
    }
}

TEST(WkbCodecTest, RejectsCoordinatesOutsideCrs84Bounds) {
    for (const auto& input : {"POINT (180.0001 0)", "POINT (-180.0001 0)", "POINT (0 90.0001)", "POINT (0 -90.0001)"}) {
        WkbGeometry geometry;
        EXPECT_FALSE(WkbCodec::parse_wkt(input, &geometry).ok()) << input;
    }

    WkbGeometry geometry;
    const std::string longitude = from_hex("01010000000000000000a066400000000000000000");
    EXPECT_FALSE(WkbCodec::parse_wkb(Slice(longitude), &geometry).ok());
}

TEST(WkbCodecTest, RejectsMalformedWkb) {
    const std::vector<std::string> cases = {
            "",
            from_hex("02"),                                           // invalid byte order
            from_hex("0101000000000000000000f03f"),                   // truncated POINT
            from_hex("0101000020"),                                   // EWKB SRID flag
            from_hex("010200000041420f00"),                           // coordinate count exceeds input size
            from_hex("010300000040420f00"),                           // polygon ring count exceeds input size
            from_hex("010700000040420f00"),                           // collection count exceeds input size
            from_hex("010400000001000000010200000000000000"),         // MULTIPOINT containing LINESTRING EMPTY
            from_hex("0101000000000000000000f03f000000000000004000"), // trailing byte
    };

    for (const auto& input : cases) {
        WkbGeometry geometry;
        EXPECT_FALSE(WkbCodec::parse_wkb(Slice(input), &geometry).ok());
    }
}

TEST(WkbCodecTest, RejectsExcessiveCollectionNesting) {
    std::string input;
    for (size_t i = 0; i < 34; ++i) {
        input.append("GEOMETRYCOLLECTION(");
    }
    input.append("POINT(1 2)");
    for (size_t i = 0; i < 34; ++i) {
        input.push_back(')');
    }

    WkbGeometry geometry;
    EXPECT_FALSE(WkbCodec::parse_wkt(input, &geometry).ok());
}

TEST(WkbCodecTest, DeterministicMalformedInputFuzz) {
    std::mt19937_64 random(20260831);
    for (size_t iteration = 0; iteration < 5000; ++iteration) {
        std::string input(random() % 128, '\0');
        for (char& byte : input) {
            byte = static_cast<char>(random());
        }

        WkbGeometry geometry;
        if (!WkbCodec::parse_wkb(Slice(input), &geometry).ok()) {
            continue;
        }

        std::string canonical_wkb;
        ASSERT_TRUE(WkbCodec::to_wkb(geometry, &canonical_wkb).ok());
        WkbGeometry reparsed;
        ASSERT_TRUE(WkbCodec::parse_wkb(Slice(canonical_wkb), &reparsed).ok());
        std::string original_wkt;
        std::string reparsed_wkt;
        ASSERT_TRUE(WkbCodec::to_wkt(geometry, &original_wkt).ok());
        ASSERT_TRUE(WkbCodec::to_wkt(reparsed, &reparsed_wkt).ok());
        EXPECT_EQ(original_wkt, reparsed_wkt);
    }
}

} // namespace
} // namespace starrocks
