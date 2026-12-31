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
#include <bit>
#include <vector>

#include "base/testutil/assert.h"
#include "column/chunk_factory.h"
#include "column/column_helper.h"
#include "column/geo_column.h"
#include "gutil/endian.h"
#include "runtime/descriptors.h"
#include "storage/tablet_schema.h"

namespace starrocks {

class PrimaryKeyGeoTestData {
public:
    struct Row {
        int32_t key;
        int32_t marker;
        int32_t write_id;
    };
    using Batches = std::vector<std::vector<Row>>;
    using Expected = std::vector<Row>;

    static constexpr int kScalarColumns = 3;
    static constexpr int kColumns = kScalarColumns + 5;
    static constexpr int kLastWriteVersion = 11;
    static constexpr Row kReinserted{1, 9, 18};
    static constexpr Row kUpdated{1, 10, 19};

    TypeDescriptor type(int i) const {
        if (i < kScalarColumns) return TypeDescriptor(TYPE_INT);
        const auto& descriptor = kGeo[i - kScalarColumns];
        const auto kind = descriptor.logical_type == GEO_LOGICAL_TYPE_GEOGRAPHY ? TYPE_GEOGRAPHY : TYPE_GEOMETRY;
        return TypeDescriptor::create_geo_type(kind, descriptor);
    }

    std::vector<TColumn> columns() const {
        std::vector<TColumn> result;
        for (int i = 0; i < kColumns; ++i) {
            auto& column = result.emplace_back();
            column.column_name = "c" + std::to_string(i);
            column.__set_col_unique_id(i);
            column.__set_is_key(i == 0);
            column.__set_is_allow_null(nullable(i));
            column.__set_type_desc(type(i).to_thrift());
            column.__set_aggregation_type(i == 0 ? TAggregationType::NONE : TAggregationType::REPLACE);
        }
        return result;
    }

    std::vector<SlotDescriptor> slots() const {
        std::vector<SlotDescriptor> result;
        for (int i = 0; i < kColumns; ++i) result.emplace_back(i, "c" + std::to_string(i), type(i));
        result.emplace_back(kColumns, "__op", TypeDescriptor(TYPE_TINYINT));
        return result;
    }

    ChunkUniquePtr chunk(const Schema& schema, const std::vector<Row>& rows, bool deleting) const {
        auto chunk = ChunkFactory::new_chunk(schema, rows.size());
        auto ops = Int8Column::create();
        for (const auto& row : rows) {
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Datum(row.key));
            chunk->get_column_raw_ptr_by_index(1)->append_datum(Datum(row.marker));
            chunk->get_column_raw_ptr_by_index(2)->append_datum(Datum(row.marker * 101 - row.key));
            for (int i = kScalarColumns; i < kColumns; ++i) {
                PointWkb point;
                const auto bytes = wkb(row, i, point);
                chunk->get_column_raw_ptr_by_index(i)->append_datum(bytes.empty() ? Datum() : Datum(bytes));
            }
            ops->append(deleting ? TOpType::DELETE : TOpType::UPSERT);
        }
        for (int i = 0; i < kColumns; ++i) chunk->set_slot_id_to_index(i, i);
        chunk->append_column(std::move(ops), kColumns);
        return chunk;
    }

    void check_schema(const TabletSchema& schema) const {
        ASSERT_EQ(kColumns, schema.num_columns());
        for (int i = kScalarColumns; i < kColumns; ++i) {
            const auto& column = schema.column(i);
            ASSERT_EQ(i, column.unique_id());
            ASSERT_EQ(nullable(i), column.is_nullable());
            ASSERT_EQ(type(i).type, column.type());
            ASSERT_NE(nullptr, column.geo_descriptor());
            EXPECT_EQ(kGeo[i - kScalarColumns], *column.geo_descriptor());
        }
    }

    void check_rows(const Chunk& chunk, const Expected& expected) const {
        ASSERT_EQ(expected.size(), chunk.num_rows());
        std::array<bool, 5> seen{}; // The history has at most five visible keys.
        for (size_t row = 0; row < chunk.num_rows(); ++row) {
            const int32_t key = chunk.get_column_raw_ptr_by_index(0)->get(row).get_int32();
            SCOPED_TRACE(key);
            const auto it = std::ranges::find(expected, key, &Row::key);
            ASSERT_NE(expected.end(), it);
            const auto index = it - expected.begin();
            ASSERT_FALSE(seen[index]);
            seen[index] = true;
            const int marker = it->marker;
            EXPECT_EQ(marker, chunk.get_column_raw_ptr_by_index(1)->get(row).get_int32());
            EXPECT_EQ(marker * 101 - key, chunk.get_column_raw_ptr_by_index(2)->get(row).get_int32());
            for (int i = kScalarColumns; i < kColumns; ++i) {
                const auto* column = chunk.get_column_raw_ptr_by_index(i);
                PointWkb point;
                const auto bytes = wkb(*it, i, point);
                ASSERT_EQ(nullable(i), column->is_nullable());
                EXPECT_EQ(bytes.empty(), column->is_null(row));
                const auto* geo = dynamic_cast<const GeoColumn*>(ColumnHelper::get_data_column(column));
                ASSERT_NE(nullptr, geo);
                EXPECT_EQ(GeoColumnDescriptor{kGeo[i - kScalarColumns]}, geo->descriptor());
                if (!bytes.empty()) {
                    EXPECT_EQ(bytes, geo->get_wkb(row));
                }
            }
        }
    }

    static Expected final_rows(Row first) { return {first, kInitial2, kV3Key3, kV3Key4, kV3Key5}; }

    template <class Publish, class Read>
    void write_history(Publish publish, Read read) const {
        const Expected initial = {{1, 1, 1}, kInitial2};
        ASSERT_NO_FATAL_FAILURE(publish(2, {initial}, false));
        ASSERT_NO_FATAL_FAILURE(read(2, initial));
        // The first two batches share a MemTable. The third starts a new segment.
        constexpr Row v3_winner{1, 2, 10};
        ASSERT_NO_FATAL_FAILURE(publish(
                3, {{{1, 4, 3}, {1, 5, 4}, {4, 2, 5}, kV3Key4, {5, 9, 7}}, {{1, 3, 8}, kV3Key5}, {v3_winner, kV3Key3}},
                false));
        ASSERT_NO_FATAL_FAILURE(read(3, final_rows(v3_winner)));
        constexpr Row before_delete{1, 8, 17};
        constexpr Row updates[] = {{1, 3, 12}, {1, 4, 13}, {1, 5, 14}, {1, 6, 15}, {1, 7, 16}, before_delete};
        for (const auto& row : updates) {
            ASSERT_NO_FATAL_FAILURE(publish(row.marker + 1, {{row}}, false));
            ASSERT_NO_FATAL_FAILURE(read(row.marker + 1, final_rows(row)));
        }
        ASSERT_NO_FATAL_FAILURE(publish(10, {{before_delete}}, true));
        auto deleted = final_rows(before_delete);
        deleted.erase(deleted.begin());
        ASSERT_NO_FATAL_FAILURE(read(10, deleted));
        ASSERT_NO_FATAL_FAILURE(read(9, final_rows(before_delete)));
        ASSERT_NO_FATAL_FAILURE(publish(kLastWriteVersion, {{kReinserted}}, false));
        ASSERT_NO_FATAL_FAILURE(read(kLastWriteVersion, final_rows(kReinserted)));
        ASSERT_NO_FATAL_FAILURE(read(2, initial));
    }

private:
    static constexpr Row kInitial2{2, 9, 2};
    static constexpr Row kV3Key4{4, 7, 6};
    static constexpr Row kV3Key5{5, 4, 9};
    static constexpr Row kV3Key3{3, 10, 11};

    static bool nullable(int i) { return i == kScalarColumns || i == kScalarColumns + 1; }

    // ISO WKB POINT contains an endian byte, a uint32 type and two doubles.
    static constexpr size_t kXOffset = 1 + sizeof(uint32_t);
    using PointWkb = std::array<char, kXOffset + 2 * sizeof(double)>;

    static Slice wkb(const Row& row, int i, PointWkb& point) {
        enum Value { L, B, E, N }; // Little-endian POINT, big-endian POINT, LINESTRING EMPTY, SQL NULL.
        // Rows follow write_id order. Preserve NULL/EMPTY transitions and make the
        // targeted duplicate and neighbor writes differ in every column.
        constexpr Value values[][kColumns - kScalarColumns] = {
                {L, N, B, L, E}, {L, E, E, B, L},                                                    // V2
                {L, N, B, L, E}, {E, B, L, L, B}, {B, L, L, E, B}, {E, L, B, L, E}, {L, B, E, B, L}, // V3, chunk 1
                {N, E, E, B, L}, {L, N, B, L, E},                                                    // V3, chunk 2
                {B, L, L, E, B}, {B, L, B, L, E},                                                    // V3, chunk 3
                {N, E, E, B, L}, {L, N, B, L, E}, {E, E, L, E, B},                                   // V4–V6
                {N, B, E, B, L}, {E, L, B, L, E}, {B, B, L, E, B},                                   // V7–V9
                {L, N, L, B, L}, {B, L, B, L, B}, // Reinsert, post-compaction UPSERT
        };
        const auto value = values[row.write_id - 1][i - kScalarColumns];
        if (value == N) return {};
        if (value == E) {
            static constexpr char empty[] = "\x01\x02\x00\x00\x00\x00\x00\x00\x00";
            return {empty, sizeof(empty) - 1};
        }
        const auto x = std::bit_cast<uint64_t>(static_cast<double>(row.write_id));
        const auto y = std::bit_cast<uint64_t>(static_cast<double>(row.key));
        if (value == L) {
            point[0] = 1;
            LittleEndian::Store32(point.data() + 1, 1);
            LittleEndian::Store64(point.data() + kXOffset, x);
            LittleEndian::Store64(point.data() + kXOffset + sizeof(double), y);
        } else {
            point[0] = 0;
            BigEndian::Store32(point.data() + 1, 1);
            BigEndian::Store64(point.data() + kXOffset, x);
            BigEndian::Store64(point.data() + kXOffset + sizeof(double), y);
        }
        return {point.data(), point.size()};
    }

    const std::array<GeoTypeDescriptor, 5> kGeo{{
            {GEO_LOGICAL_TYPE_GEOGRAPHY, GEO_EDGE_ALGORITHM_SPHERICAL, "OGC:CRS84", 4326},
            {GEO_LOGICAL_TYPE_GEOMETRY, GEO_EDGE_ALGORITHM_PLANAR, "EPSG:03857", 3857},
            {GEO_LOGICAL_TYPE_GEOMETRY, GEO_EDGE_ALGORITHM_PLANAR, "EPSG:3857", 3857},
            {GEO_LOGICAL_TYPE_GEOMETRY, GEO_EDGE_ALGORITHM_PLANAR, "LOCAL:CITY", std::nullopt},
            {GEO_LOGICAL_TYPE_GEOGRAPHY, GEO_EDGE_ALGORITHM_SPHERICAL, "OGC:CRS84", 4326},
    }};
};

} // namespace starrocks
