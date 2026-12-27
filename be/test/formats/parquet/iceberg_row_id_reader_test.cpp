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

#include "formats/parquet/iceberg_row_id_reader.h"

#include <gtest/gtest.h>

#include "base/testutil/assert.h"
#include "column/column_helper.h"
#include "common/object_pool.h"
#include "formats/parquet/column_reader.h"
#include "formats/parquet/scalar_column_reader.h"
#include "storage_primitive/column_predicate_factory.h"
#include "storage_primitive/range.h"
#include "types/datum.h"

namespace starrocks::parquet {

class IcebergRowIdReaderTest : public testing::Test {
protected:
    void SetUp() override {}
    void TearDown() override {}

    ObjectPool _pool;
};

class MockNullPhysicalReader : public ColumnReader {
public:
    MockNullPhysicalReader() : ColumnReader(nullptr) {}

    Status prepare() override { return Status::OK(); }

    Status read_range(const Range<uint64_t>& range, const Filter* filter, ColumnPtr& dst) override {
        for (uint64_t i = range.begin(); i < range.end(); ++i) {
            dst->as_mutable_raw_ptr()->append_datum(kNullDatum);
        }
        return Status::OK();
    }

    void get_levels(level_t** def_levels, level_t** rep_levels, size_t* num_levels) override {}
    void set_need_parse_levels(bool need_parse_levels) override {}
    void collect_column_io_range(std::vector<SharedBufferedInputStream::IORange>* ranges, int64_t* end_offset,
                                 ColumnIOTypeFlags types, bool active) override {}
    void select_offset_index(const SparseRange<uint64_t>& range, const uint64_t rg_first_row) override {}
};

class MockPredicatePhysicalReader : public ColumnReader {
public:
    MockPredicatePhysicalReader() : ColumnReader(nullptr) {}

    Status prepare() override { return Status::OK(); }

    Status read_range(const Range<uint64_t>& range, const Filter* filter, ColumnPtr& dst) override {
        return Status::OK();
    }

    StatusOr<bool> row_group_zone_map_filter(const std::vector<const ColumnPredicate*>& predicates,
                                             CompoundNodeType pred_relation, const uint64_t rg_first_row,
                                             const uint64_t rg_num_rows) const override {
        return true;
    }

    StatusOr<bool> page_index_zone_map_filter(const std::vector<const ColumnPredicate*>& predicates,
                                              SparseRange<uint64_t>* row_ranges, CompoundNodeType pred_relation,
                                              const uint64_t rg_first_row, const uint64_t rg_num_rows) override {
        row_ranges->add(Range<uint64_t>(3, 7));
        return true;
    }

    void get_levels(level_t** def_levels, level_t** rep_levels, size_t* num_levels) override {}
    void set_need_parse_levels(bool need_parse_levels) override {}
    void collect_column_io_range(std::vector<SharedBufferedInputStream::IORange>* ranges, int64_t* end_offset,
                                 ColumnIOTypeFlags types, bool active) override {}
    void select_offset_index(const SparseRange<uint64_t>& range, const uint64_t rg_first_row) override {}
};

class MockPhysicalReaderWithNullCount final : public MockPredicatePhysicalReader {
public:
    explicit MockPhysicalReaderWithNullCount(int64_t null_count) {
        _chunk.meta_data.statistics.__set_null_count(null_count);
        _chunk.meta_data.__isset.statistics = true;
    }

    const tparquet::ColumnChunk* get_chunk_metadata() const override { return &_chunk; }

private:
    tparquet::ColumnChunk _chunk;
};

// ==================== Basic read_range tests ====================

TEST_F(IcebergRowIdReaderTest, TestReadRangeWithoutFilter) {
    IcebergRowIdReader reader(1000);
    ASSERT_TRUE(reader.prepare().ok());

    Range<uint64_t> range(0, 5);
    ColumnPtr column = ColumnHelper::create_column(TYPE_BIGINT_DESC, false);

    ASSERT_TRUE(reader.read_range(range, nullptr, column).ok());
    ASSERT_EQ(column->size(), 5);
    for (int i = 0; i < 5; i++) {
        ASSERT_EQ(column->get(i).get_int64(), 1000 + i);
    }
}

TEST_F(IcebergRowIdReaderTest, TestReadRangeIgnoresFilter) {
    // IcebergRowIdReader ignores filter and outputs all rows (consistent with other reserved
    // column readers). The caller applies chunk->filter_range() uniformly afterwards.
    IcebergRowIdReader reader(500);
    ASSERT_TRUE(reader.prepare().ok());

    Range<uint64_t> range(0, 5);
    Filter filter = {true, false, true, false, true};

    ColumnPtr column = ColumnHelper::create_column(TYPE_BIGINT_DESC, false);

    ASSERT_TRUE(reader.read_range(range, &filter, column).ok());
    // All 5 rows should be output regardless of filter
    ASSERT_EQ(column->size(), 5);
    for (int i = 0; i < 5; i++) {
        ASSERT_EQ(column->get(i).get_int64(), 500 + i);
    }
}

TEST_F(IcebergRowIdReaderTest, TestReadRangeWithOffset) {
    // Simulate reading from a row group that doesn't start at row 0
    IcebergRowIdReader reader(1000);
    ASSERT_TRUE(reader.prepare().ok());

    // Range [10, 15) means rows 10..14 within the row group
    Range<uint64_t> range(10, 15);
    ColumnPtr column = ColumnHelper::create_column(TYPE_BIGINT_DESC, false);

    ASSERT_TRUE(reader.read_range(range, nullptr, column).ok());
    ASSERT_EQ(column->size(), 5);
    for (int i = 0; i < 5; i++) {
        ASSERT_EQ(column->get(i).get_int64(), 1010 + i);
    }
}

TEST_F(IcebergRowIdReaderTest, TestReadEmptyRange) {
    IcebergRowIdReader reader(0);
    ASSERT_TRUE(reader.prepare().ok());

    Range<uint64_t> range(5, 5);
    ColumnPtr column = ColumnHelper::create_column(TYPE_BIGINT_DESC, false);

    ASSERT_TRUE(reader.read_range(range, nullptr, column).ok());
    ASSERT_EQ(column->size(), 0);
}

TEST_F(IcebergRowIdReaderTest, TestFillDstColumn) {
    IcebergRowIdReader reader(100);
    ASSERT_TRUE(reader.prepare().ok());

    Range<uint64_t> range(0, 3);
    ColumnPtr src = ColumnHelper::create_column(TYPE_BIGINT_DESC, false);
    ASSERT_TRUE(reader.read_range(range, nullptr, src).ok());

    ColumnPtr dst = ColumnHelper::create_column(TYPE_BIGINT_DESC, false);
    ASSERT_TRUE(reader.fill_dst_column(dst, src).ok());
    ASSERT_EQ("[100, 101, 102]", dst->debug_string());
}

// ==================== No-op method tests ====================

TEST_F(IcebergRowIdReaderTest, TestNoOpMethods) {
    IcebergRowIdReader reader(0);
    ASSERT_TRUE(reader.prepare().ok());

    level_t* def_levels = nullptr;
    level_t* rep_levels = nullptr;
    size_t num_levels = 0;
    reader.get_levels(&def_levels, &rep_levels, &num_levels);
    reader.set_need_parse_levels(true);

    std::vector<SharedBufferedInputStream::IORange> ranges;
    int64_t end_offset = 0;
    reader.collect_column_io_range(&ranges, &end_offset, ColumnIOType::PAGES, true);
    ASSERT_TRUE(ranges.empty());

    SparseRange<uint64_t> sparse_range;
    reader.select_offset_index(sparse_range, 100);
}

// ==================== Zone map filter tests ====================

TEST_F(IcebergRowIdReaderTest, TestRowGroupZoneMapFilterEQ) {
    // first_row_id=1000, row_group starts at row 0, 100 rows
    // zone map: [1000, 1099]
    IcebergRowIdReader reader(1000);

    TypeInfoPtr type_info = get_type_info(LogicalType::TYPE_BIGINT);

    // EQ predicate matching within range
    Datum eq_val(static_cast<int64_t>(1050));
    ColumnPredicate* eq_pred = _pool.add(new_column_eq_predicate_from_datum(type_info, 0, eq_val));
    std::vector<const ColumnPredicate*> predicates = {eq_pred};

    auto result = reader.row_group_zone_map_filter(predicates, CompoundNodeType::AND, 0, 100);
    ASSERT_TRUE(result.ok());
    // Should NOT be filtered out (predicate falls within zone map)
    ASSERT_FALSE(result.value());
}

TEST_F(IcebergRowIdReaderTest, TestRowGroupZoneMapFilterOutOfRange) {
    IcebergRowIdReader reader(1000);

    TypeInfoPtr type_info = get_type_info(LogicalType::TYPE_BIGINT);

    // EQ predicate outside range: row_ids are [1000,1099], predicate is 2000
    Datum eq_val(static_cast<int64_t>(2000));
    ColumnPredicate* eq_pred = _pool.add(new_column_eq_predicate_from_datum(type_info, 0, eq_val));
    std::vector<const ColumnPredicate*> predicates = {eq_pred};

    auto result = reader.row_group_zone_map_filter(predicates, CompoundNodeType::AND, 0, 100);
    ASSERT_TRUE(result.ok());
    // Should be filtered out
    ASSERT_TRUE(result.value());
}

// ==================== Page index zone map filter tests ====================

TEST_F(IcebergRowIdReaderTest, TestPageIndexFilterEQ) {
    IcebergRowIdReader reader(1000);

    TypeInfoPtr type_info = get_type_info(LogicalType::TYPE_BIGINT);

    // EQ _row_id = 1005
    Datum eq_val(static_cast<int64_t>(1005));
    ColumnPredicate* eq_pred = _pool.add(new_column_eq_predicate_from_datum(type_info, 0, eq_val));
    std::vector<const ColumnPredicate*> predicates = {eq_pred};

    SparseRange<uint64_t> row_ranges;
    auto result = reader.page_index_zone_map_filter(predicates, &row_ranges, CompoundNodeType::AND, 0, 100);
    ASSERT_TRUE(result.ok());
    ASSERT_TRUE(result.value());
    // Should produce a single range [5, 6)
    ASSERT_EQ(row_ranges.size(), 1);
    ASSERT_EQ(row_ranges[0].begin(), 5);
    ASSERT_EQ(row_ranges[0].end(), 6);
}

TEST_F(IcebergRowIdReaderTest, TestPageIndexFilterGE) {
    IcebergRowIdReader reader(1000);

    TypeInfoPtr type_info = get_type_info(LogicalType::TYPE_BIGINT);

    // GE _row_id >= 1090
    Datum ge_val(static_cast<int64_t>(1090));
    ColumnPredicate* ge_pred = _pool.add(new_column_ge_predicate_from_datum(type_info, 0, ge_val));
    std::vector<const ColumnPredicate*> predicates = {ge_pred};

    SparseRange<uint64_t> row_ranges;
    auto result = reader.page_index_zone_map_filter(predicates, &row_ranges, CompoundNodeType::AND, 0, 100);
    ASSERT_TRUE(result.ok());
    ASSERT_TRUE(result.value());
    // Should produce range [90, 100)
    ASSERT_EQ(row_ranges.size(), 1);
    ASSERT_EQ(row_ranges[0].begin(), 90);
    ASSERT_EQ(row_ranges[0].end(), 100);
}

TEST_F(IcebergRowIdReaderTest, TestPageIndexFilterLT) {
    IcebergRowIdReader reader(1000);

    TypeInfoPtr type_info = get_type_info(LogicalType::TYPE_BIGINT);

    // LT _row_id < 1003
    Datum lt_val(static_cast<int64_t>(1003));
    ColumnPredicate* lt_pred = _pool.add(new_column_lt_predicate_from_datum(type_info, 0, lt_val));
    std::vector<const ColumnPredicate*> predicates = {lt_pred};

    SparseRange<uint64_t> row_ranges;
    auto result = reader.page_index_zone_map_filter(predicates, &row_ranges, CompoundNodeType::AND, 0, 100);
    ASSERT_TRUE(result.ok());
    ASSERT_TRUE(result.value());
    // Should produce range [0, 3)
    ASSERT_EQ(row_ranges.size(), 1);
    ASSERT_EQ(row_ranges[0].begin(), 0);
    ASSERT_EQ(row_ranges[0].end(), 3);
}

TEST_F(IcebergRowIdReaderTest, TestPageIndexFilterNoFilteringWhenAllRowsMatch) {
    IcebergRowIdReader reader(1000);

    TypeInfoPtr type_info = get_type_info(LogicalType::TYPE_BIGINT);

    // GE _row_id >= 0 — all rows match, no filtering possible
    Datum ge_val(static_cast<int64_t>(0));
    ColumnPredicate* ge_pred = _pool.add(new_column_ge_predicate_from_datum(type_info, 0, ge_val));
    std::vector<const ColumnPredicate*> predicates = {ge_pred};

    SparseRange<uint64_t> row_ranges;
    auto result = reader.page_index_zone_map_filter(predicates, &row_ranges, CompoundNodeType::AND, 0, 100);
    ASSERT_TRUE(result.ok());
    // Returns false when all rows match (no filtering benefit)
    ASSERT_FALSE(result.value());
}

TEST_F(IcebergRowIdReaderTest, TestPageIndexFilterAND) {
    IcebergRowIdReader reader(1000);

    TypeInfoPtr type_info = get_type_info(LogicalType::TYPE_BIGINT);

    // AND: _row_id >= 1010 AND _row_id < 1020
    Datum ge_val(static_cast<int64_t>(1010));
    ColumnPredicate* ge_pred = _pool.add(new_column_ge_predicate_from_datum(type_info, 0, ge_val));
    Datum lt_val(static_cast<int64_t>(1020));
    ColumnPredicate* lt_pred = _pool.add(new_column_lt_predicate_from_datum(type_info, 0, lt_val));
    std::vector<const ColumnPredicate*> predicates = {ge_pred, lt_pred};

    SparseRange<uint64_t> row_ranges;
    auto result = reader.page_index_zone_map_filter(predicates, &row_ranges, CompoundNodeType::AND, 0, 100);
    ASSERT_TRUE(result.ok());
    ASSERT_TRUE(result.value());
    // Should produce range [10, 20)
    ASSERT_EQ(row_ranges.size(), 1);
    ASSERT_EQ(row_ranges[0].begin(), 10);
    ASSERT_EQ(row_ranges[0].end(), 20);
}

TEST_F(IcebergRowIdReaderTest, TestPageIndexFilterOR) {
    IcebergRowIdReader reader(1000);

    TypeInfoPtr type_info = get_type_info(LogicalType::TYPE_BIGINT);

    // OR: _row_id = 1005 OR _row_id = 1010
    Datum val1(static_cast<int64_t>(1005));
    ColumnPredicate* eq1 = _pool.add(new_column_eq_predicate_from_datum(type_info, 0, val1));
    Datum val2(static_cast<int64_t>(1010));
    ColumnPredicate* eq2 = _pool.add(new_column_eq_predicate_from_datum(type_info, 0, val2));
    std::vector<const ColumnPredicate*> predicates = {eq1, eq2};

    SparseRange<uint64_t> row_ranges;
    auto result = reader.page_index_zone_map_filter(predicates, &row_ranges, CompoundNodeType::OR, 0, 100);
    ASSERT_TRUE(result.ok());
    ASSERT_TRUE(result.value());
    // Should produce two ranges: [5, 6) and [10, 11)
    ASSERT_EQ(row_ranges.size(), 2);
    ASSERT_EQ(row_ranges[0].begin(), 5);
    ASSERT_EQ(row_ranges[0].end(), 6);
    ASSERT_EQ(row_ranges[1].begin(), 10);
    ASSERT_EQ(row_ranges[1].end(), 11);
}

TEST_F(IcebergRowIdReaderTest, TestPageIndexFilterIsNull) {
    IcebergRowIdReader reader(1000);

    TypeInfoPtr type_info = get_type_info(LogicalType::TYPE_BIGINT);

    // IS NULL: _row_id is never null, so no rows match -> AND with empty range = empty
    ColumnPredicate* is_null = _pool.add(new_column_null_predicate(type_info, 0, true));
    std::vector<const ColumnPredicate*> predicates = {is_null};

    SparseRange<uint64_t> row_ranges;
    auto result = reader.page_index_zone_map_filter(predicates, &row_ranges, CompoundNodeType::AND, 0, 100);
    ASSERT_TRUE(result.ok());
    // Empty intersection means filtering happened, but no rows left
    ASSERT_TRUE(result.value());
    ASSERT_TRUE(row_ranges.empty());
}

TEST_F(IcebergRowIdReaderTest, TestPageIndexFilterIsNotNull) {
    IcebergRowIdReader reader(1000);

    TypeInfoPtr type_info = get_type_info(LogicalType::TYPE_BIGINT);

    // IS NOT NULL: all rows match for _row_id
    ColumnPredicate* is_not_null = _pool.add(new_column_null_predicate(type_info, 0, false));
    std::vector<const ColumnPredicate*> predicates = {is_not_null};

    SparseRange<uint64_t> row_ranges;
    auto result = reader.page_index_zone_map_filter(predicates, &row_ranges, CompoundNodeType::AND, 0, 100);
    ASSERT_TRUE(result.ok());
    // All rows match, no filtering benefit
    ASSERT_FALSE(result.value());
}

// ==================== Row lineage fallback readers ====================

TEST_F(IcebergRowIdReaderTest, TestRowIdReaderWithoutFirstRowIdReturnsNull) {
    IcebergRowIdReader reader(std::nullopt);
    ASSERT_TRUE(reader.prepare().ok());

    Range<uint64_t> range(0, 5);
    ColumnPtr column = ColumnHelper::create_column(TYPE_BIGINT_DESC, true);

    ASSERT_TRUE(reader.read_range(range, nullptr, column).ok());
    ASSERT_EQ(column->size(), 5);
    for (int i = 0; i < 5; i++) {
        ASSERT_TRUE(column->get(i).is_null());
    }
}

TEST_F(IcebergRowIdReaderTest, TestRowIdPredicateFiltersDelegateWhenFallbackCannotChangeValues) {
    IcebergRowIdReader reader(std::make_unique<MockPredicatePhysicalReader>(), std::nullopt);
    ASSERT_TRUE(reader.prepare().ok());

    TypeInfoPtr type_info = get_type_info(LogicalType::TYPE_BIGINT);
    Datum eq_val(static_cast<int64_t>(10));
    ColumnPredicate* eq_pred = _pool.add(new_column_eq_predicate_from_datum(type_info, 0, eq_val));
    std::vector<const ColumnPredicate*> predicates = {eq_pred};

    auto row_group = reader.row_group_zone_map_filter(predicates, CompoundNodeType::AND, 0, 10);
    ASSERT_TRUE(row_group.ok());
    ASSERT_TRUE(row_group.value());

    SparseRange<uint64_t> row_ranges;
    auto page_index = reader.page_index_zone_map_filter(predicates, &row_ranges, CompoundNodeType::AND, 0, 10);
    ASSERT_TRUE(page_index.ok());
    ASSERT_TRUE(page_index.value());
    ASSERT_EQ(1, row_ranges.size());
    ASSERT_EQ(3, row_ranges[0].begin());
    ASSERT_EQ(7, row_ranges[0].end());
}

TEST_F(IcebergRowIdReaderTest, TestRowIdPredicateFiltersStayConservativeWhenFallbackCanChangeValues) {
    IcebergRowIdReader reader(std::make_unique<MockPredicatePhysicalReader>(), 100);
    ASSERT_TRUE(reader.prepare().ok());

    TypeInfoPtr type_info = get_type_info(LogicalType::TYPE_BIGINT);
    Datum eq_val(static_cast<int64_t>(10));
    ColumnPredicate* eq_pred = _pool.add(new_column_eq_predicate_from_datum(type_info, 0, eq_val));
    std::vector<const ColumnPredicate*> predicates = {eq_pred};

    auto row_group = reader.row_group_zone_map_filter(predicates, CompoundNodeType::AND, 0, 10);
    ASSERT_TRUE(row_group.ok());
    ASSERT_FALSE(row_group.value());

    SparseRange<uint64_t> row_ranges;
    auto page_index = reader.page_index_zone_map_filter(predicates, &row_ranges, CompoundNodeType::AND, 0, 10);
    ASSERT_TRUE(page_index.ok());
    ASSERT_FALSE(page_index.value());
    ASSERT_TRUE(row_ranges.empty());
}

TEST_F(IcebergRowIdReaderTest, TestPredicateFiltersDelegateOnlyWhenPhysicalColumnHasNoNull) {
    TypeInfoPtr type_info = get_type_info(LogicalType::TYPE_BIGINT);
    Datum eq_val(static_cast<int64_t>(10));
    ColumnPredicate* eq_pred = _pool.add(new_column_eq_predicate_from_datum(type_info, 0, eq_val));
    std::vector<const ColumnPredicate*> predicates = {eq_pred};

    for (int64_t null_count : {0, 1}) {
        const bool can_prune = null_count == 0;
        IcebergRowIdReader row_id_reader(std::make_unique<MockPhysicalReaderWithNullCount>(null_count), 100);
        IcebergLastUpdatedSequenceNumberReader seq_reader(std::make_unique<MockPhysicalReaderWithNullCount>(null_count),
                                                          true, Datum(static_cast<int64_t>(42)));
        for (ColumnReader* reader : std::vector<ColumnReader*>{&row_id_reader, &seq_reader}) {
            auto row_group = reader->row_group_zone_map_filter(predicates, CompoundNodeType::AND, 0, 10);
            ASSERT_TRUE(row_group.ok());
            ASSERT_EQ(can_prune, row_group.value());

            SparseRange<uint64_t> row_ranges;
            auto page_index = reader->page_index_zone_map_filter(predicates, &row_ranges, CompoundNodeType::AND, 0, 10);
            ASSERT_TRUE(page_index.ok());
            ASSERT_EQ(can_prune, page_index.value());
            ASSERT_EQ(can_prune, !row_ranges.empty());
        }
    }
}

TEST_F(IcebergRowIdReaderTest, TestSequenceNumberReaderWithoutPhysicalColumnUsesFallbackValue) {
    IcebergLastUpdatedSequenceNumberReader reader(Datum(static_cast<int64_t>(42)));
    ASSERT_TRUE(reader.prepare().ok());

    Range<uint64_t> range(0, 5);
    ColumnPtr column = ColumnHelper::create_column(TYPE_BIGINT_DESC, true);

    ASSERT_TRUE(reader.read_range(range, nullptr, column).ok());
    ASSERT_EQ(column->size(), 5);
    for (int i = 0; i < 5; i++) {
        ASSERT_EQ(column->get(i).get_int64(), 42);
    }
}

TEST_F(IcebergRowIdReaderTest, TestSequenceNumberReaderWithoutFallbackReturnsNull) {
    IcebergLastUpdatedSequenceNumberReader reader(kNullDatum);
    ASSERT_TRUE(reader.prepare().ok());

    Range<uint64_t> range(0, 4);
    ColumnPtr column = ColumnHelper::create_column(TYPE_BIGINT_DESC, true);

    ASSERT_TRUE(reader.read_range(range, nullptr, column).ok());
    ASSERT_EQ(column->size(), 4);
    for (size_t i = 0; i < column->size(); i++) {
        ASSERT_TRUE(column->get(i).is_null());
    }
}

TEST_F(IcebergRowIdReaderTest, TestSequenceNumberPredicateFiltersDelegateWhenFallbackCannotChangeValues) {
    IcebergLastUpdatedSequenceNumberReader reader(std::make_unique<MockPredicatePhysicalReader>(), false, kNullDatum);
    ASSERT_TRUE(reader.prepare().ok());

    TypeInfoPtr type_info = get_type_info(LogicalType::TYPE_BIGINT);
    Datum eq_val(static_cast<int64_t>(10));
    ColumnPredicate* eq_pred = _pool.add(new_column_eq_predicate_from_datum(type_info, 0, eq_val));
    std::vector<const ColumnPredicate*> predicates = {eq_pred};

    auto row_group = reader.row_group_zone_map_filter(predicates, CompoundNodeType::AND, 0, 10);
    ASSERT_TRUE(row_group.ok());
    ASSERT_TRUE(row_group.value());

    SparseRange<uint64_t> row_ranges;
    auto page_index = reader.page_index_zone_map_filter(predicates, &row_ranges, CompoundNodeType::AND, 0, 10);
    ASSERT_TRUE(page_index.ok());
    ASSERT_TRUE(page_index.value());
    ASSERT_EQ(1, row_ranges.size());
    ASSERT_EQ(3, row_ranges[0].begin());
    ASSERT_EQ(7, row_ranges[0].end());
}

TEST_F(IcebergRowIdReaderTest, TestSequenceNumberPredicateFiltersStayConservativeWhenFallbackCanChangeValues) {
    IcebergLastUpdatedSequenceNumberReader reader(std::make_unique<MockPredicatePhysicalReader>(), true,
                                                  Datum(static_cast<int64_t>(99)));
    ASSERT_TRUE(reader.prepare().ok());

    TypeInfoPtr type_info = get_type_info(LogicalType::TYPE_BIGINT);
    Datum eq_val(static_cast<int64_t>(10));
    ColumnPredicate* eq_pred = _pool.add(new_column_eq_predicate_from_datum(type_info, 0, eq_val));
    std::vector<const ColumnPredicate*> predicates = {eq_pred};

    auto row_group = reader.row_group_zone_map_filter(predicates, CompoundNodeType::AND, 0, 10);
    ASSERT_TRUE(row_group.ok());
    ASSERT_FALSE(row_group.value());

    SparseRange<uint64_t> row_ranges;
    auto page_index = reader.page_index_zone_map_filter(predicates, &row_ranges, CompoundNodeType::AND, 0, 10);
    ASSERT_TRUE(page_index.ok());
    ASSERT_FALSE(page_index.value());
    ASSERT_TRUE(row_ranges.empty());
}

TEST_F(IcebergRowIdReaderTest, TestSequenceNumberReaderWithFilter) {
    IcebergLastUpdatedSequenceNumberReader reader(Datum(static_cast<int64_t>(99)));
    ASSERT_TRUE(reader.prepare().ok());

    Range<uint64_t> range(0, 4);
    Filter filter = {true, false, true, false};

    ColumnPtr column = ColumnHelper::create_column(TYPE_BIGINT_DESC, true);

    ASSERT_TRUE(reader.read_range(range, &filter, column).ok());
    // Reserved field readers fill all rows in range; caller applies filter afterwards.
    ASSERT_EQ(column->size(), 4);
    for (size_t i = 0; i < column->size(); i++) {
        ASSERT_EQ(column->get(i).get_int64(), 99);
    }
}

// ==================== Simulating post-compaction scenario ====================
// After compaction, _row_id and _last_updated_sequence_number are physical columns.
// This is handled by the standard parquet ColumnReader (created via _create_reserved_iceberg_column_reader).
// Here we verify the fallback readers produce distinct per-row values (IcebergRowIdReader)
// vs. constant values (FixedValueColumnReader).

TEST_F(IcebergRowIdReaderTest, TestRowIdReaderVsFixedValueDifferentBehavior) {
    // IcebergRowIdReader: generates distinct row_id per row (first_row_id + position)
    IcebergRowIdReader row_id_reader(5000);
    ASSERT_TRUE(row_id_reader.prepare().ok());

    Range<uint64_t> range(0, 3);
    ColumnPtr row_id_col = ColumnHelper::create_column(TYPE_BIGINT_DESC, false);
    ASSERT_TRUE(row_id_reader.read_range(range, nullptr, row_id_col).ok());

    // FixedValueColumnReader: returns the same value for every row
    auto seq_reader = std::make_unique<FixedValueColumnReader>(Datum(static_cast<int64_t>(10)));
    ASSERT_TRUE(seq_reader->prepare().ok());

    ColumnPtr seq_col = ColumnHelper::create_column(TYPE_BIGINT_DESC, true);
    ASSERT_TRUE(seq_reader->read_range(range, nullptr, seq_col).ok());

    ASSERT_EQ(row_id_col->size(), 3);
    ASSERT_EQ(seq_col->size(), 3);

    // Row IDs should be distinct and increasing
    ASSERT_EQ(row_id_col->get(0).get_int64(), 5000);
    ASSERT_EQ(row_id_col->get(1).get_int64(), 5001);
    ASSERT_EQ(row_id_col->get(2).get_int64(), 5002);

    // Sequence numbers should all be the same (file-level constant)
    ASSERT_EQ(seq_col->get(0).get_int64(), 10);
    ASSERT_EQ(seq_col->get(1).get_int64(), 10);
    ASSERT_EQ(seq_col->get(2).get_int64(), 10);
}

// ==================== Large first_row_id (post-compaction) ====================

TEST_F(IcebergRowIdReaderTest, TestLargeFirstRowId) {
    // After compaction, first_row_id can be very large
    int64_t large_first_row_id = 1000000000000LL;
    IcebergRowIdReader reader(large_first_row_id);
    ASSERT_TRUE(reader.prepare().ok());

    Range<uint64_t> range(0, 3);
    ColumnPtr column = ColumnHelper::create_column(TYPE_BIGINT_DESC, false);
    ASSERT_TRUE(reader.read_range(range, nullptr, column).ok());

    ASSERT_EQ(column->size(), 3);
    ASSERT_EQ(column->get(0).get_int64(), large_first_row_id);
    ASSERT_EQ(column->get(1).get_int64(), large_first_row_id + 1);
    ASSERT_EQ(column->get(2).get_int64(), large_first_row_id + 2);
}

TEST_F(IcebergRowIdReaderTest, TestNullPhysicalRowIdFallsBackToInheritance) {
    IcebergRowIdReader reader(std::make_unique<MockNullPhysicalReader>(), std::optional<int64_t>(500));
    ASSERT_TRUE(reader.prepare().ok());

    Range<uint64_t> range(0, 3);
    ColumnPtr column = ColumnHelper::create_column(TYPE_BIGINT_DESC, true);
    ASSERT_TRUE(reader.read_range(range, nullptr, column).ok());

    ASSERT_EQ("[500, 501, 502]", column->debug_string());
}

TEST_F(IcebergRowIdReaderTest, TestNullPhysicalSequenceNumberFallsBackToInheritance) {
    IcebergLastUpdatedSequenceNumberReader reader(std::make_unique<MockNullPhysicalReader>(), true,
                                                  Datum(static_cast<int64_t>(42)));
    ASSERT_TRUE(reader.prepare().ok());

    Range<uint64_t> range(0, 3);
    ColumnPtr column = ColumnHelper::create_column(TYPE_BIGINT_DESC, true);
    ASSERT_TRUE(reader.read_range(range, nullptr, column).ok());

    ASSERT_EQ("[42, 42, 42]", column->debug_string());
}

TEST_F(IcebergRowIdReaderTest, TestLocateRowsWithoutPhysicalColumn) {
    IcebergRowIdReader reader(std::optional<int64_t>(100));
    SparseRange<int64_t> wanted;
    wanted.add(Range<int64_t>(90, 102));
    wanted.add(Range<int64_t>(105, 106));
    wanted.add(Range<int64_t>(108, 200));
    SparseRange<uint64_t> rows;
    rows.add(Range<uint64_t>(1, 6));
    rows.add(Range<uint64_t>(7, 10));

    ASSIGN_OR_ASSERT_FAIL(auto located, reader.locate_rows(wanted, rows, 4));
    ASSERT_EQ("([1,2), [5,6), [8,10))", located.to_string());

    ColumnPtr column = ColumnHelper::create_column(TYPE_BIGINT_DESC, true);
    ASSERT_OK(reader.read_range(Range<uint64_t>(8, 10), nullptr, column));
    ASSERT_EQ("[108, 109]", column->debug_string());
    // A row that was not located is an error, not a wrong value.
    ASSERT_FALSE(reader.read_range(Range<uint64_t>(5, 7), nullptr, column).ok());
}

TEST_F(IcebergRowIdReaderTest, TestLocateRowsWithNullPhysicalColumn) {
    SparseRange<int64_t> wanted(501, 503);
    SparseRange<uint64_t> rows(0, 10);
    {
        IcebergRowIdReader reader(std::make_unique<MockNullPhysicalReader>(), std::optional<int64_t>(500));
        ASSIGN_OR_ASSERT_FAIL(auto located, reader.locate_rows(wanted, rows, 4));
        ASSERT_EQ("([1,3))", located.to_string());
    }
    {
        // Too wide for the bitmap: the binary search must agree.
        SparseRange<int64_t> wide = wanted;
        wide.add(Range<int64_t>(1LL << 40, (1LL << 40) + 1));
        IcebergRowIdReader reader(std::make_unique<MockNullPhysicalReader>(), std::optional<int64_t>(500));
        ASSIGN_OR_ASSERT_FAIL(auto located, reader.locate_rows(wide, rows, 4));
        ASSERT_EQ("([1,3))", located.to_string());
    }
    {
        // No id can be inherited, so a NULL matches nothing.
        IcebergRowIdReader reader(std::make_unique<MockNullPhysicalReader>(), std::nullopt);
        ASSIGN_OR_ASSERT_FAIL(auto located, reader.locate_rows(wanted, rows, 4));
        ASSERT_TRUE(located.empty());
    }
}

} // namespace starrocks::parquet
