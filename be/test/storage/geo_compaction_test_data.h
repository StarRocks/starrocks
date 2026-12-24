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

    void init(TabletSchemaPB* schema) {
        schema->set_keys_type(DUP_KEYS);
        schema->set_num_short_key_columns(1);
        schema->set_num_rows_per_row_block(1024);
        schema->set_next_column_unique_id(2 + kDescriptors.size());
        for (int i = 0; i < 2 + kDescriptors.size(); ++i) {
            auto* col = schema->add_column();
            col->set_unique_id(i);
            col->set_name("c" + std::to_string(i));
            col->set_is_key(i == 0);
            col->set_is_nullable(i >= 2);
            col->set_aggregation("NONE");
            if (i < 2) {
                col->set_type("INT");
                col->set_length(sizeof(int32_t));
                col->set_index_length(sizeof(int32_t));
            } else {
                col->set_type(i == 2 ? "GEOGRAPHY" : "GEOMETRY");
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
    }

    ChunkUniquePtr make_chunk(const Schema& schema, int rowset, int segment) const {
        auto chunk = ChunkFactory::new_chunk(schema, kRowsPerSegment);
        for (int row = 0; row < kRowsPerSegment; ++row) {
            const int32_t id = rowset + (segment * kRowsPerSegment + row) * kRowsets;
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Datum(id));
            chunk->get_column_raw_ptr_by_index(1)->append_datum(Datum(id * 17));
            for (size_t i = 0; i < kDescriptors.size(); ++i) {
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
                for (size_t i = 0; i < kDescriptors.size(); ++i) {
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

private:
    const std::string* wkb(int id, size_t column) const {
        const size_t index = (id + 3 * column) % (_wkb.size() + 1);
        return index == _wkb.size() ? nullptr : &_wkb[index];
    }

    const std::array<GeoTypeDescriptor, 4> kDescriptors{{
            {GEO_LOGICAL_TYPE_GEOGRAPHY, GEO_EDGE_ALGORITHM_SPHERICAL, "OGC:CRS84", 4326},
            {GEO_LOGICAL_TYPE_GEOMETRY, GEO_EDGE_ALGORITHM_PLANAR, "EPSG:3857", 3857},
            {GEO_LOGICAL_TYPE_GEOMETRY, GEO_EDGE_ALGORITHM_PLANAR, "EPSG:03857", 3857},
            {GEO_LOGICAL_TYPE_GEOMETRY, GEO_EDGE_ALGORITHM_PLANAR, "LOCAL:CITY", std::nullopt},
    }};
    std::array<std::string, 10> _wkb;
};

} // namespace starrocks
