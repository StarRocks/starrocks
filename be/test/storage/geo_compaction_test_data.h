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

#include <algorithm>
#include <array>
#include <string>
#include <string_view>

#include "base/testutil/assert.h"
#include "column/chunk.h"
#include "column/chunk_factory.h"
#include "column/column_helper.h"
#include "column/geo_column.h"
#include "column/nullable_column.h"
#include "geo/wkb.h"
#include "storage/tablet_schema.h"
#include "storage_primitive/chunk_iterator.h"

namespace starrocks {

class GeoCompactionTestData {
public:
    static constexpr int kRowsets = 4;
    static constexpr int kSegmentsPerRowset = 2;
    static constexpr int kRowsPerSegment = 6;
    static constexpr int kRows = kRowsets * kSegmentsPerRowset * kRowsPerSegment;
    static constexpr int kUniqueKeys = 8;
    static constexpr int kWritesPerSegment = 3;
    static constexpr int kUniqueRows = kUniqueKeys + 1;
    static constexpr int kMaxUniqueChunkRows = 2 * kUniqueKeys + 1;

    void init(TabletSchemaPB* schema, KeysType keys_type = DUP_KEYS) {
        const bool unique = keys_type == UNIQUE_KEYS;
        const int columns = 2 + kDescriptors.size() - (unique ? 0 : 1);
        schema->set_keys_type(keys_type);
        schema->set_num_short_key_columns(1);
        schema->set_num_rows_per_row_block(1024);
        schema->set_next_column_unique_id(columns + (unique ? kUniqueUidBase : 0));
        for (int i = 0; i < columns; ++i) {
            auto* col = schema->add_column();
            col->set_unique_id(i + (unique ? kUniqueUidBase : 0));
            col->set_name("c" + std::to_string(i));
            col->set_is_key(i == 0);
            col->set_is_nullable(i >= 2 && (!unique || i < 5));
            col->set_aggregation(unique && i != 0 ? "REPLACE" : "NONE");
            if (i < 2) {
                col->set_type("INT");
                col->set_length(sizeof(int32_t));
                col->set_index_length(sizeof(int32_t));
            } else {
                col->set_type(kDescriptors[i - 2].logical_type == GEO_LOGICAL_TYPE_GEOGRAPHY ? "GEOGRAPHY"
                                                                                             : "GEOMETRY");
                *col->mutable_geo() = kDescriptors[i - 2].to_protobuf();
            }
        }

        constexpr std::string_view wkt[] = {"POINT (1 2)",
                                            "LINESTRING (0 0, 1 1)",
                                            "POLYGON ((0 0, 4 0, 4 4, 0 0))",
                                            "MULTIPOINT ((1 2), (3 4))",
                                            "MULTILINESTRING ((1 2, 3 4))",
                                            "MULTIPOLYGON (((0 0, 4 0, 4 4, 0 0)))",
                                            "GEOMETRYCOLLECTION (POINT EMPTY, POINT (1 2))",
                                            "LINESTRING EMPTY"};
        for (size_t i = 0; i < std::size(wkt); ++i) {
            WkbGeometry geometry;
            ASSERT_OK(WkbCodec::parse_wkt(wkt[i], &geometry));
            ASSERT_OK(WkbCodec::to_wkb(geometry, &_wkb[i]));
        }
        // Big-endian POINT (1 0). Leave its byte order intact when writing.
        _wkb[8].resize(21);
        _wkb[8][4] = 1;
        _wkb[8][5] = 0x3f;
        _wkb[8][6] = static_cast<char>(0xf0);
        WkbGeometry line;
        line.type = WkbGeometryType::LINESTRING;
        // Its WKB exceeds the 64 KiB default data page.
        for (int i = 0; i < 4096; ++i) {
            line.coordinates.push_back({(i % 161) * 0.25, (i % 181) * 0.25});
        }
        ASSERT_OK(WkbCodec::to_wkb(line, &_wkb[9]));
        if (unique) {
            ASSERT_NO_FATAL_FAILURE(init_unique_wkb(line));
        }
    }

    ChunkUniquePtr make_chunk(const Schema& schema, int rowset, int segment) const {
        auto chunk = ChunkFactory::new_chunk(schema, kRowsPerSegment);
        for (int row = 0; row < kRowsPerSegment; ++row) {
            const int32_t id = rowset + (segment * kRowsPerSegment + row) * kRowsets;
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Datum(id));
            chunk->get_column_raw_ptr_by_index(1)->append_datum(Datum(id * 17));
            for (size_t i = 0; i < schema.num_fields() - 2; ++i) {
                const auto* value = wkb(id, i);
                chunk->get_column_raw_ptr_by_index(i + 2)->append_datum(value ? Datum(Slice(*value)) : Datum());
            }
        }
        return chunk;
    }

    void check_rows(ChunkIterator* reader, const Schema& schema) const {
        auto chunk = ChunkFactory::new_chunk(schema, kRowsPerSegment);
        std::array<bool, kRows> seen{};
        for (auto status = reader->get_next(chunk.get()); !status.is_end_of_file();
             chunk->reset(), status = reader->get_next(chunk.get())) {
            ASSERT_OK(status);
            for (size_t row = 0; row < chunk->num_rows(); ++row) {
                const int32_t id = chunk->get_column_raw_ptr_by_index(0)->get(row).get_int32();
                ASSERT_GE(id, 0);
                ASSERT_LT(id, kRows);
                ASSERT_FALSE(seen[id]) << id;
                seen[id] = true;
                ASSERT_EQ(id * 17, chunk->get_column_raw_ptr_by_index(1)->get(row).get_int32());
                for (size_t i = 0; i < schema.num_fields() - 2; ++i) {
                    SCOPED_TRACE(id);
                    SCOPED_TRACE(i);
                    ASSERT_EQ(i == 0 ? TYPE_GEOGRAPHY : TYPE_GEOMETRY, schema.field(i + 2)->type()->type());
                    const auto* nullable =
                            dynamic_cast<const NullableColumn*>(chunk->get_column_raw_ptr_by_index(i + 2));
                    ASSERT_NE(nullptr, nullable);
                    const auto* geo = dynamic_cast<const GeoColumn*>(nullable->data_column_raw_ptr());
                    ASSERT_NE(nullptr, geo);
                    ASSERT_EQ(GeoColumnDescriptor{kDescriptors[i]}, geo->descriptor());
                    const auto* value = wkb(id, i);
                    ASSERT_EQ(value == nullptr, nullable->is_null(row));
                    if (value != nullptr) {
                        ASSERT_EQ(Slice(*value), geo->get_wkb(row));
                    }
                }
            }
        }
        ASSERT_TRUE(std::all_of(seen.begin(), seen.end(), [](bool present) { return present; }));
    }

    std::array<ChunkUniquePtr, 2> make_unique_chunks(const Schema& schema, int rowset, int segment) const {
        const int first = (rowset * kSegmentsPerRowset + segment) * kWritesPerSegment + 1;
        std::array chunks{ChunkFactory::new_chunk(schema, kUniqueRows),
                          ChunkFactory::new_chunk(schema, kMaxUniqueChunkRows)};
        // The first version is in its own chunk. The next chunk contains two versions of each key.
        for (int version = first; version < first + kWritesPerSegment; ++version) {
            auto& chunk = chunks[version != first];
            for (int key = 0; key < kUniqueKeys + (version == kWritesPerSegment); ++key) {
                chunk->get_column_raw_ptr_by_index(0)->append_datum(Datum(key));
                chunk->get_column_raw_ptr_by_index(1)->append_datum(Datum(version));
                for (size_t i = 0; i < kDescriptors.size(); ++i) {
                    const auto* value = unique_wkb(key, version, i);
                    chunk->get_column_raw_ptr_by_index(i + 2)->append_datum(value ? Datum(Slice(*value)) : Datum());
                }
            }
        }
        return chunks;
    }

    void check_unique_rows(ChunkIterator* reader, const Schema& schema, bool skip_aggregation = false) const {
        ASSERT_EQ(kDescriptors.size() + 2, schema.num_fields());
        for (size_t i = 0; i < schema.num_fields(); ++i) {
            const auto& field = schema.field(i);
            ASSERT_EQ(i, field->id());
            ASSERT_EQ(static_cast<ColumnUID>(kUniqueUidBase + i), field->uid());
            ASSERT_EQ(i == 0 ? STORAGE_AGGREGATE_NONE : STORAGE_AGGREGATE_REPLACE, field->aggregate_method());
        }
        auto chunk = ChunkFactory::new_chunk(schema, reader->chunk_size());
        std::array<std::array<bool, kUniqueRows>, kUniqueVersions + 1> seen{};
        int rows = 0;
        auto status = reader->get_next(chunk.get());
        for (; status.ok(); chunk->reset(), status = reader->get_next(chunk.get())) {
            for (size_t row = 0; row < chunk->num_rows(); ++row) {
                const int key = chunk->get_column_raw_ptr_by_index(0)->get(row).get_int32();
                const int version = chunk->get_column_raw_ptr_by_index(1)->get(row).get_int32();
                SCOPED_TRACE(testing::Message()
                             << "key=" << key << ", version=" << version << ", skip=" << skip_aggregation);
                ASSERT_GE(key, 0);
                ASSERT_LT(key, kUniqueRows);
                ASSERT_GE(version, kWritesPerSegment);
                ASSERT_LE(version, kUniqueVersions);
                ASSERT_EQ(0, version % kWritesPerSegment);
                if (!skip_aggregation || key == kUniqueKeys) {
                    EXPECT_EQ(key == kUniqueKeys ? kWritesPerSegment : kUniqueVersions, version);
                }
                ASSERT_FALSE(seen[version][key]);
                seen[version][key] = true;
                ++rows;
                for (size_t i = 0; i < kDescriptors.size(); ++i) {
                    SCOPED_TRACE(i);
                    const auto& field = schema.field(i + 2);
                    const bool is_geography = kDescriptors[i].logical_type == GEO_LOGICAL_TYPE_GEOGRAPHY;
                    EXPECT_EQ(is_geography ? TYPE_GEOGRAPHY : TYPE_GEOMETRY, field->type()->type());
                    const auto* column = chunk->get_column_raw_ptr_by_index(i + 2);
                    ASSERT_EQ(i < 3, field->is_nullable());
                    ASSERT_EQ(field->is_nullable(), column->is_nullable());
                    const auto* geo = dynamic_cast<const GeoColumn*>(ColumnHelper::get_data_column(column));
                    ASSERT_NE(nullptr, geo);
                    EXPECT_EQ(GeoColumnDescriptor{kDescriptors[i]}, geo->descriptor());
                    const auto* expected = unique_wkb(key, version, i);
                    EXPECT_EQ(expected == nullptr, column->is_null(row));
                    if (expected != nullptr) {
                        EXPECT_EQ(Slice(*expected), geo->get_wkb(row));
                    }
                }
            }
        }
        EXPECT_TRUE(status.is_end_of_file()) << status;
        const int versions = skip_aggregation ? kRowsets * kSegmentsPerRowset : 1;
        EXPECT_EQ(kUniqueKeys * versions + 1, rows);
    }

private:
    static constexpr int kUniqueVersions = kRowsets * kSegmentsPerRowset * kWritesPerSegment;
    enum UniqueValue { kPoint, kLine, kBigEndianPoint, kLargeLine, kEmpty, kNull };

    void init_unique_wkb(WkbGeometry& large_line) {
        WkbGeometry point;
        point.coordinates.push_back({0, 2});
        WkbGeometry line;
        line.type = WkbGeometryType::LINESTRING;
        line.coordinates = {{0, 0}, {1, 1}};
        // All non-empty nullable payloads carry the version as their first X coordinate.
        constexpr size_t point_x_offset = 1 + sizeof(uint32_t); // Byte order and type precede X.
        for (int version = 1; version <= kUniqueVersions; ++version) {
            const auto x = static_cast<double>(version);
            auto& wkb = _unique_wkb[version - 1];
            point.coordinates.front().x = x;
            ASSERT_OK(WkbCodec::to_wkb(point, &wkb[kPoint]));
            wkb[kBigEndianPoint] = _wkb[8];
            const auto x_bytes = wkb[kPoint].begin() + point_x_offset;
            std::reverse_copy(x_bytes, x_bytes + sizeof(double), wkb[kBigEndianPoint].begin() + point_x_offset);
            if (version % 2 == 0) {
                line.coordinates.front().x = x;
                large_line.coordinates.front().x = x;
                ASSERT_OK(WkbCodec::to_wkb(line, &wkb[kLine]));
                ASSERT_OK(WkbCodec::to_wkb(large_line, &wkb[kLargeLine]));
            }
        }
    }

    const std::string* unique_wkb(int key, int version, size_t column) const {
        if (column >= 3) {
            return &_wkb[(key + version + column) % _wkb.size()];
        }
        // Parity selects the transition, while the version selects the non-empty bytes.
        constexpr UniqueValue values[kUniqueKeys][2] = {
                {kPoint, kBigEndianPoint}, {kBigEndianPoint, kNull}, {kNull, kLargeLine}, {kPoint, kEmpty},
                {kEmpty, kLine},           {kNull, kEmpty},          {kEmpty, kNull},     {kNull, kNull}};
        const auto index = values[(key + column) % kUniqueKeys][version % 2 == 0];
        if (index == kNull) {
            return nullptr;
        }
        return index == kEmpty ? &_wkb[7] : &_unique_wkb[version - 1][index];
    }

    const std::string* wkb(int id, size_t column) const {
        const size_t index = (id + 3 * column) % (_wkb.size() + 1);
        return index == _wkb.size() ? nullptr : &_wkb[index];
    }

    static constexpr int kUniqueUidBase = 10;
    const std::array<GeoTypeDescriptor, 5> kDescriptors{{
            {GEO_LOGICAL_TYPE_GEOGRAPHY, GEO_EDGE_ALGORITHM_SPHERICAL, "OGC:CRS84", 4326},
            {GEO_LOGICAL_TYPE_GEOMETRY, GEO_EDGE_ALGORITHM_PLANAR, "EPSG:3857", 3857},
            {GEO_LOGICAL_TYPE_GEOMETRY, GEO_EDGE_ALGORITHM_PLANAR, "EPSG:03857", 3857},
            {GEO_LOGICAL_TYPE_GEOMETRY, GEO_EDGE_ALGORITHM_PLANAR, "LOCAL:CITY", std::nullopt},
            {GEO_LOGICAL_TYPE_GEOGRAPHY, GEO_EDGE_ALGORITHM_SPHERICAL, "OGC:CRS84", 4326},
    }};
    std::array<std::string, 10> _wkb;
    std::array<std::array<std::string, kEmpty>, kUniqueVersions> _unique_wkb;
};

} // namespace starrocks
