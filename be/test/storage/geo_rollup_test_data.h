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
#include <optional>

#include "base/testutil/assert.h"
#include "column/chunk_factory.h"
#include "column/column_helper.h"
#include "column/geo_column.h"
#include "gen_cpp/AgentService_types.h"
#include "geo/wkb.h"
#include "runtime/descriptor_helper.h"
#include "storage/tablet_schema.h"
#include "storage_primitive/chunk_iterator.h"

namespace starrocks {

class GeoRollupTestData {
public:
    static constexpr int kChunkRows = 2;
    static constexpr int kChunksPerRowset = 2;
    static constexpr int kRowsPerRowset = kChunkRows * kChunksPerRowset;
    static constexpr int kHistory = 3;
    static constexpr int kRows = (kHistory + 1) * kRowsPerRowset;

    void init() {
        for (int row = 0; row < kRows; ++row) {
            for (int col = 0; col < kGeo.size(); ++col) {
                if (row == 0 && col == 0) {
                    continue; // SQL NULL in nullable geography.
                }
                const double x = row * kGeo.size() + col + 1;
                WkbGeometry geometry;
                const bool line = col == 1 || (row == 3 && col == 3);
                geometry.type = line ? WkbGeometryType::LINESTRING : WkbGeometryType::POINT;
                if (row == 1 && col == 1) {
                    geometry.empty = true;
                } else {
                    const int points = line ? (col == 3 ? 4096 : 2) : 1;
                    for (int i = 0; i < points; ++i) {
                        geometry.coordinates.push_back({x, i / 64.0});
                    }
                }
                auto& bytes = _wkb[row][col].emplace();
                ASSERT_OK(WkbCodec::to_wkb(geometry, &bytes));
                if (row == 2 && col == 2) {
                    // Convert the POINT header and its two IEEE doubles to big endian.
                    bytes[0] = 0;
                    auto x_bytes = bytes.begin() + 1 + sizeof(uint32_t);
                    std::reverse(bytes.begin() + 1, x_bytes);
                    std::reverse(x_bytes, x_bytes + sizeof(double));
                    std::reverse(x_bytes + sizeof(double), bytes.end());
                }
            }
        }
    }

    TTabletSchema schema(int64_t id, bool rollup) const {
        TTabletSchema result;
        result.__set_id(id);
        result.__set_schema_version(0);
        result.__set_keys_type(TKeysType::DUP_KEYS);
        result.__set_storage_type(TStorageType::COLUMN);
        result.__set_short_key_column_count(rollup ? 1 : 2);
        for (int i = 0; i < (rollup ? kTarget.size() : kNames.size()); ++i) {
            const int src = rollup ? kTarget[i] : i;
            TColumn column;
            column.__set_column_name(kNames[src]);
            column.__set_col_unique_id(kFirstUid + src);
            column.__set_type_desc(type(src).to_thrift());
            column.__set_is_key(src < 2);
            column.__set_is_allow_null(nullable(src));
            column.__set_aggregation_type(TAggregationType::NONE);
            result.columns.push_back(std::move(column));
        }
        return result;
    }

    void set_rollup_request(TAlterTabletReqV2* req) const {
        TDescriptorTableBuilder table;
        TTupleDescriptorBuilder tuple;
        for (int i = 0; i < kNames.size(); ++i) {
            tuple.add_slot(TSlotDescriptorBuilder()
                                   .type(type(i))
                                   .column_name(kNames[i])
                                   .column_pos(i)
                                   .nullable(nullable(i))
                                   .build());
        }
        tuple.build(&table);
        req->__set_desc_tbl(table.desc_tbl());
        req->__set_alter_job_type(TAlterJobType::ROLLUP);
        req->__set_query_options(TQueryOptions());
        req->__set_query_globals(TQueryGlobals());
        std::vector<std::string> selected;
        for (int column : kTarget) {
            selected.emplace_back(kNames[column]);
        }
        req->__set_base_table_column_names(selected);
    }

    ChunkUniquePtr chunk(const Schema& schema, int first) const {
        auto chunk = ChunkFactory::new_chunk(schema, kChunkRows);
        for (size_t i = 0; i < schema.num_fields(); ++i) {
            const int src = schema.field(i)->uid() - kFirstUid;
            for (int row = first; row < first + kChunkRows; ++row) {
                chunk->get_column_raw_ptr_by_index(i)->append_datum(value(row, src));
            }
        }
        return chunk;
    }

    void check(ChunkIterator* reader, const TabletSchema& tablet_schema, bool rollup, int rows) const {
        const auto schema = tablet_schema.schema();
        ASSERT_EQ(DUP_KEYS, tablet_schema.keys_type());
        ASSERT_EQ(rollup ? kTarget.size() : kNames.size(), schema->num_fields());
        for (size_t i = 0; i < schema->num_fields(); ++i) {
            const int src = rollup ? kTarget[i] : i;
            const auto& column = tablet_schema.column(i);
            ASSERT_EQ(kNames[src], column.name());
            ASSERT_EQ(kFirstUid + src, column.unique_id());
            ASSERT_EQ(nullable(src), column.is_nullable());
            ASSERT_EQ(type(src).type, column.type());
            if (src >= kFirstGeo) {
                ASSERT_NE(nullptr, column.geo_descriptor());
                ASSERT_EQ(kGeo[src - kFirstGeo], *column.geo_descriptor());
            }
        }

        auto out = ChunkFactory::new_chunk(*schema, kChunkRows);
        std::array<bool, kRows> seen{};
        int count = 0;
        for (auto status = reader->get_next(out.get()); !status.is_end_of_file();
             out->reset(), status = reader->get_next(out.get())) {
            ASSERT_OK(status);
            for (int row = 0; row < out->num_rows(); ++row) {
                const int marker = out->get_column_raw_ptr_by_index(rollup ? 3 : 2)->get(row).get_int32();
                SCOPED_TRACE(marker);
                ASSERT_GE(marker, 0);
                ASSERT_LT(marker, rows);
                ASSERT_FALSE(seen[marker]);
                seen[marker] = true;
                ++count;
                for (int col = 0; col < out->num_columns(); ++col) {
                    const int src = rollup ? kTarget[col] : col;
                    const auto* actual = out->get_column_raw_ptr_by_index(col);
                    const auto expected = value(marker, src);
                    SCOPED_TRACE(kNames[src]);
                    ASSERT_EQ(nullable(src), actual->is_nullable());
                    ASSERT_EQ(expected.is_null(), actual->is_null(row));
                    if (src < kFirstGeo) {
                        ASSERT_EQ(expected.get_int32(), actual->get(row).get_int32());
                    } else {
                        const auto* geo = dynamic_cast<const GeoColumn*>(ColumnHelper::get_data_column(actual));
                        ASSERT_NE(nullptr, geo);
                        ASSERT_EQ(GeoColumnDescriptor{kGeo[src - kFirstGeo]}, geo->descriptor());
                        if (!expected.is_null()) {
                            ASSERT_EQ(expected.get_slice(), geo->get_wkb(row));
                        }
                    }
                }
            }
        }
        ASSERT_EQ(rows, count);
    }

private:
    static constexpr int kFirstUid = 10;
    static constexpr int kFirstGeo = 4;
    inline static constexpr std::array kNames{"id", "category", "marker", "unused", "g", "p", "required_g", "custom_p"};
    inline static constexpr std::array kTarget{0, 5, 7, 2, 4, 6};
    inline static const std::array<GeoTypeDescriptor, 4> kGeo{{
            {GEO_LOGICAL_TYPE_GEOGRAPHY, GEO_EDGE_ALGORITHM_SPHERICAL, "OGC:CRS84", 4326},
            {GEO_LOGICAL_TYPE_GEOMETRY, GEO_EDGE_ALGORITHM_PLANAR, "EPSG:03857", 3857},
            {GEO_LOGICAL_TYPE_GEOGRAPHY, GEO_EDGE_ALGORITHM_SPHERICAL, "OGC:CRS84", 4326},
            {GEO_LOGICAL_TYPE_GEOMETRY, GEO_EDGE_ALGORITHM_PLANAR, "LOCAL:CITY", std::nullopt},
    }};

    static bool nullable(int src) { return src >= kFirstGeo && src != 6; }

    static TypeDescriptor type(int src) {
        if (src < kFirstGeo) {
            return TypeDescriptor(TYPE_INT);
        }
        const auto& geo = kGeo[src - kFirstGeo];
        return TypeDescriptor::create_geo_type(src == 4 || src == 6 ? TYPE_GEOGRAPHY : TYPE_GEOMETRY, geo);
    }

    Datum value(int row, int src) const {
        if (src < kFirstGeo) {
            const int32_t scalars[] = {1, 2, row, row + 100};
            return Datum(scalars[src]);
        }
        const auto& wkb = _wkb[row][src - kFirstGeo];
        return wkb ? Datum(Slice(*wkb)) : Datum();
    }

    std::array<std::array<std::optional<std::string>, kGeo.size()>, kRows> _wkb;
};

} // namespace starrocks
