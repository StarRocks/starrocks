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

#include "storage_primitive/merge_iterator.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <memory>
#include <new>
#include <stdexcept>
#include <thread>
#include <utility>
#include <vector>

#include "base/testutil/sync_point.h"
#include "base/utility/defer_op.h"
#include "column/chunk_factory.h"
#include "column/fixed_length_column.h"
#include "column/schema.h"
#include "common/config_compaction_fwd.h"
#include "common/config_exec_fwd.h"
#include "common/config_storage_fwd.h"
#include "common/system/cpu_info.h"
#include "storage_primitive/projection_iterator.h"
#include "storage_primitive/storage_stats.h"
#include "storage_primitive/union_iterator.h"
#include "storage_primitive/vector_chunk_iterator.h"

namespace starrocks {

// The parallel prefill tests exercise the compaction opt-in; everything else stays a plain merge.
static const MergeIteratorOptions kCompactionMerge{.compaction_merge = true};

template <typename T>
static inline std::string to_string(const std::vector<T>& v) {
    std::stringstream ss;
    for (T n : v) {
        ss << n << ",";
    }
    std::string s = ss.str();
    s.pop_back();
    return s;
}

class MergeIteratorTest : public testing::Test {
protected:
    void SetUp() override {
        auto f = std::make_shared<Field>(0, "c1", get_type_info(TYPE_INT), false);
        f->set_is_key(true);
        _schema = Schema(std::vector<FieldPtr>{f});
    }

    void TearDown() override {}

    Schema _schema;
};

// NOLINTNEXTLINE
TEST_F(MergeIteratorTest, heap_merge_overlapping) {
    std::vector<int32_t> v1{1, 1, 2, 3, 4, 5};
    std::vector<int32_t> v2{10, 11, 13, 15, 15, 16, 17};
    std::vector<int32_t> v3{12, 13, 14, 18, 19};
    auto sub1 = std::make_shared<VectorChunkIterator>(_schema, COL_INT(v1));
    auto sub2 = std::make_shared<VectorChunkIterator>(_schema, COL_INT(v2));
    auto sub3 = std::make_shared<VectorChunkIterator>(_schema, COL_INT(v3));

    std::vector<RowSourceMask> source_masks;

    auto iter = new_heap_merge_iterator(std::vector<ChunkIteratorPtr>{sub1, sub2, sub3});
    ASSERT_TRUE(iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS).ok());

    std::vector<int32_t> expected;
    expected.insert(expected.end(), v1.begin(), v1.end());
    expected.insert(expected.end(), v2.begin(), v2.end());
    expected.insert(expected.end(), v3.begin(), v3.end());
    std::sort(expected.begin(), expected.end());

    std::vector<int32_t> real;
    ChunkPtr chunk = ChunkFactory::new_chunk(iter->schema(), config::vector_chunk_size);
    while (iter->get_next(chunk.get(), &source_masks).ok()) {
        ColumnPtr& c = chunk->get_column_by_index(0);
        for (size_t i = 0; i < c->size(); i++) {
            real.push_back(c->get(i).get_int32());
        }
        chunk->reset();
    }
    ASSERT_EQ(expected.size(), real.size());
    for (size_t i = 0; i < expected.size(); i++) {
        EXPECT_EQ(expected[i], real[i]);
    }
    chunk->reset();
    ASSERT_TRUE(iter->get_next(chunk.get(), &source_masks).is_end_of_file());

    // check source masks
    std::vector<uint16_t> expected_sources{0, 0, 0, 0, 0, 0, 1, 1, 2, 1, 2, 2, 1, 1, 1, 1, 2, 2};
    for (size_t i = 0; i < expected_sources.size(); i++) {
        EXPECT_EQ(expected_sources[i], source_masks.at(i).get_source_num());
    }
}

// NOLINTNEXTLINE
TEST_F(MergeIteratorTest, heap_merge_no_overlapping) {
    std::vector<int32_t> v1{1, 1, 2, 3, 4, 5};
    std::vector<int32_t> v2{6, 7, 8, 9, 10, 11, 12};
    std::vector<int32_t> v3{13, 14, 15, 16, 17};
    auto sub1 = std::make_shared<VectorChunkIterator>(_schema, COL_INT(v1));
    auto sub2 = std::make_shared<VectorChunkIterator>(_schema, COL_INT(v2));
    auto sub3 = std::make_shared<VectorChunkIterator>(_schema, COL_INT(v3));

    auto iter = new_heap_merge_iterator(std::vector<ChunkIteratorPtr>{sub1, sub2, sub3});
    ASSERT_TRUE(iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS).ok());

    std::vector<int32_t> expected;
    expected.insert(expected.end(), v1.begin(), v1.end());
    expected.insert(expected.end(), v2.begin(), v2.end());
    expected.insert(expected.end(), v3.begin(), v3.end());
    std::sort(expected.begin(), expected.end());

    std::vector<int32_t> real;
    ChunkPtr chunk = ChunkFactory::new_chunk(iter->schema(), config::vector_chunk_size);
    while (iter->get_next(chunk.get()).ok()) {
        ColumnPtr& c = chunk->get_column_by_index(0);
        for (size_t i = 0; i < c->size(); i++) {
            real.push_back(c->get(i).get_int32());
        }
        chunk->reset();
    }
    ASSERT_EQ(expected.size(), real.size());
    for (size_t i = 0; i < expected.size(); i++) {
        EXPECT_EQ(expected[i], real[i]);
    }
    ASSERT_TRUE(iter->get_next(chunk.get()).is_end_of_file());
}

// NOLINTNEXTLINE
TEST_F(MergeIteratorTest, merge_one) {
    auto sub1 = std::make_shared<VectorChunkIterator>(_schema, COL_INT({1, 1, 2, 3, 4, 5}));
    auto iter = new_heap_merge_iterator(std::vector<ChunkIteratorPtr>{sub1});
    ASSERT_TRUE(iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS).ok());

    auto get_row = [](const ChunkPtr& chunk, size_t row) -> int32_t {
        auto c = FixedLengthColumn<int32_t>::dynamic_pointer_cast(chunk->get_column_by_index(0));
        return c->get_data()[row];
    };

    ChunkPtr chunk = ChunkFactory::new_chunk(iter->schema(), config::vector_chunk_size);
    Status st = iter->get_next(chunk.get());
    ASSERT_TRUE(st.ok());
    ASSERT_EQ(6U, chunk->num_rows());
    EXPECT_EQ(1, get_row(chunk, 0));
    EXPECT_EQ(1, get_row(chunk, 1));
    EXPECT_EQ(2, get_row(chunk, 2));
    EXPECT_EQ(3, get_row(chunk, 3));
    EXPECT_EQ(4, get_row(chunk, 4));
    EXPECT_EQ(5, get_row(chunk, 5));

    st = iter->get_next(chunk.get());
    ASSERT_TRUE(st.is_end_of_file());
}

// NOLINTNEXTLINE
TEST_F(MergeIteratorTest, test_issue_DSDB_2715) {
    auto sub1 = std::make_shared<VectorChunkIterator>(_schema, COL_INT({1, 1, 2, 3, 4, 5}));
    auto sub2 = std::make_shared<VectorChunkIterator>(_schema, COL_INT({1, 1, 2, 3, 4, 5}));
    auto iter = new_heap_merge_iterator(std::vector<ChunkIteratorPtr>{sub1, sub2});
    ASSERT_TRUE(iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS).ok());

    iter->close();
}

// NOLINTNEXTLINE
TEST_F(MergeIteratorTest, test_issue_6167) {
    std::vector<ChunkIteratorPtr> subs;
    int chunk_size = 4096;
    for (int i = 0; i < chunk_size; i++) {
        subs.push_back(std::make_shared<VectorChunkIterator>(_schema, COL_INT({1, 1, 1, 3, 4, 5})));
    }
    auto iter = new_heap_merge_iterator(subs);

    auto get_row = [](const ChunkPtr& chunk, size_t row) -> int32_t {
        auto c = FixedLengthColumn<int32_t>::dynamic_pointer_cast(chunk->get_column_by_index(0));
        return c->get_data()[row];
    };

    ChunkPtr chunk = ChunkFactory::new_chunk(iter->schema(), chunk_size);
    Status st = iter->get_next(chunk.get());
    ASSERT_TRUE(st.ok());
    ASSERT_EQ(chunk_size, chunk->num_rows());
    for (int i = 0; i < chunk_size; i++) {
        EXPECT_EQ(1, get_row(chunk, 1));
    }
    chunk->reset();
    st = iter->get_next(chunk.get());
    ASSERT_TRUE(st.ok());
    ASSERT_EQ(chunk_size, chunk->num_rows());
    for (int i = 0; i < chunk_size; i++) {
        EXPECT_EQ(1, get_row(chunk, 1));
    }
    chunk->reset();
    st = iter->get_next(chunk.get());
    ASSERT_TRUE(st.ok());
    ASSERT_EQ(chunk_size, chunk->num_rows());
    for (int i = 0; i < chunk_size; i++) {
        EXPECT_EQ(1, get_row(chunk, 1));
    }
    chunk->reset();
    st = iter->get_next(chunk.get());
    ASSERT_TRUE(st.ok());
    ASSERT_EQ(chunk_size, chunk->num_rows());
    for (int i = 0; i < chunk_size; i++) {
        EXPECT_EQ(3, get_row(chunk, 1));
    }
    chunk->reset();
    st = iter->get_next(chunk.get());
    ASSERT_TRUE(st.ok());
    ASSERT_EQ(chunk_size, chunk->num_rows());
    for (int i = 0; i < chunk_size; i++) {
        EXPECT_EQ(4, get_row(chunk, 1));
    }
    chunk->reset();
    st = iter->get_next(chunk.get());
    ASSERT_TRUE(st.ok());
    ASSERT_EQ(chunk_size, chunk->num_rows());
    for (int i = 0; i < chunk_size; i++) {
        EXPECT_EQ(5, get_row(chunk, 1));
    }
    chunk->reset();
    st = iter->get_next(chunk.get());
    ASSERT_TRUE(st.is_end_of_file());
}

// Many children whose keys interleave row by row, refilled every few rows, with one key that all of them share:
// every heap pop moves a single row, and equal keys come out in child order.
// NOLINTNEXTLINE
TEST_F(MergeIteratorTest, heap_merge_interleaved_children_with_ties) {
    constexpr int kChildren = 8;
    constexpr int kRowsPerChild = 100;
    constexpr int kTieKey = 1000000;
    std::vector<ChunkIteratorPtr> subs;
    for (int c = 0; c < kChildren; c++) {
        std::vector<int32_t> v;
        for (int i = 0; i < kRowsPerChild; i++) {
            v.push_back(c + i * kChildren);
        }
        v.push_back(kTieKey);
        auto sub = std::make_shared<VectorChunkIterator>(_schema, COL_INT(v));
        sub->chunk_size(7);
        subs.push_back(sub);
    }
    auto iter = new_heap_merge_iterator(subs);
    ASSERT_TRUE(iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS).ok());

    std::vector<int32_t> real;
    std::vector<RowSourceMask> source_masks;
    ChunkPtr chunk = ChunkFactory::new_chunk(iter->schema(), 64);
    while (iter->get_next(chunk.get(), &source_masks).ok()) {
        ColumnPtr& col = chunk->get_column_by_index(0);
        for (size_t i = 0; i < col->size(); i++) {
            real.push_back(col->get(i).get_int32());
        }
        chunk->reset();
    }
    ASSERT_EQ(kChildren * (kRowsPerChild + 1), real.size());
    ASSERT_EQ(real.size(), source_masks.size());
    for (int i = 0; i < kChildren * kRowsPerChild; i++) {
        EXPECT_EQ(i, real[i]);
        EXPECT_EQ(i % kChildren, source_masks[i].get_source_num());
    }
    for (int c = 0; c < kChildren; c++) {
        EXPECT_EQ(kTieKey, real[kChildren * kRowsPerChild + c]);
        EXPECT_EQ(c, source_masks[kChildren * kRowsPerChild + c].get_source_num());
    }
}

// The rows are ordered by the schema's sort key, here the second column, not by the key prefix.
// NOLINTNEXTLINE
TEST_F(MergeIteratorTest, heap_merge_by_sort_key_columns) {
    auto f1 = std::make_shared<Field>(0, "c1", get_type_info(TYPE_INT), false);
    auto f2 = std::make_shared<Field>(1, "c2", get_type_info(TYPE_INT), false);
    f1->set_is_key(true);
    f2->set_is_key(true);
    Schema schema(std::vector<FieldPtr>{f1, f2}, DUP_KEYS, std::vector<ColumnId>{1});
    auto sub1 = std::make_shared<VectorChunkIterator>(schema, COL_INT({5, 3, 9}), COL_INT({1, 4, 7}));
    auto sub2 = std::make_shared<VectorChunkIterator>(schema, COL_INT({1, 8, 2}), COL_INT({2, 3, 9}));
    auto iter = new_heap_merge_iterator(std::vector<ChunkIteratorPtr>{sub1, sub2});
    ASSERT_TRUE(iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS).ok());

    std::vector<int32_t> c1;
    std::vector<int32_t> c2;
    ChunkPtr chunk = ChunkFactory::new_chunk(iter->schema(), 1024);
    while (iter->get_next(chunk.get()).ok()) {
        for (size_t i = 0; i < chunk->num_rows(); i++) {
            c1.push_back(chunk->get_column_by_index(0)->get(i).get_int32());
            c2.push_back(chunk->get_column_by_index(1)->get(i).get_int32());
        }
        chunk->reset();
    }
    EXPECT_EQ("1,2,3,4,7,9", to_string(c2));
    EXPECT_EQ("5,1,8,3,9,2", to_string(c1));
}

// With a merge condition, rows of equal keys are ordered by the condition column (the first column after the keys),
// then by child order.
// NOLINTNEXTLINE
TEST_F(MergeIteratorTest, heap_merge_with_merge_condition) {
    auto f1 = std::make_shared<Field>(0, "c1", get_type_info(TYPE_INT), false);
    auto f2 = std::make_shared<Field>(1, "c2", get_type_info(TYPE_INT), false);
    f1->set_is_key(true);
    Schema schema(std::vector<FieldPtr>{f1, f2});
    auto sub1 = std::make_shared<VectorChunkIterator>(schema, COL_INT({1, 2}), COL_INT({30, 10}));
    auto sub2 = std::make_shared<VectorChunkIterator>(schema, COL_INT({1, 2}), COL_INT({20, 10}));
    auto sub3 = std::make_shared<VectorChunkIterator>(schema, COL_INT({1}), COL_INT({10}));
    auto iter = new_heap_merge_iterator(std::vector<ChunkIteratorPtr>{sub1, sub2, sub3}, std::string("c2"));
    ASSERT_TRUE(iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS).ok());

    std::vector<int32_t> c1;
    std::vector<int32_t> c2;
    std::vector<RowSourceMask> source_masks;
    ChunkPtr chunk = ChunkFactory::new_chunk(iter->schema(), 1024);
    while (iter->get_next(chunk.get(), &source_masks).ok()) {
        for (size_t i = 0; i < chunk->num_rows(); i++) {
            c1.push_back(chunk->get_column_by_index(0)->get(i).get_int32());
            c2.push_back(chunk->get_column_by_index(1)->get(i).get_int32());
        }
        chunk->reset();
    }
    EXPECT_EQ("1,1,1,2,2", to_string(c1));
    EXPECT_EQ("10,20,30,10,10", to_string(c2));
    std::vector<int> sources;
    for (const auto& m : source_masks) {
        sources.push_back(m.get_source_num());
    }
    EXPECT_EQ("2,1,0,0,1", to_string(sources));
}

// Children interleaving row by row make every output chunk of many one-row runs, which are copied column by column
// with typed gathers: a nullable column and a string column must come out exactly as the rows were picked.
// NOLINTNEXTLINE
TEST_F(MergeIteratorTest, heap_merge_gathers_nullable_and_string_columns) {
    auto k = std::make_shared<Field>(0, "k", get_type_info(TYPE_INT), false);
    auto v = std::make_shared<Field>(1, "v", get_type_info(TYPE_INT), true);
    auto s = std::make_shared<Field>(2, "s", get_type_info(TYPE_VARCHAR), false);
    k->set_is_key(true);
    Schema schema(std::vector<FieldPtr>{k, v, s});

    constexpr int kChildren = 3;
    constexpr int kRowsPerChild = 50;
    std::vector<std::vector<std::string>> strings(kChildren);
    std::vector<ChunkIteratorPtr> subs;
    for (int c = 0; c < kChildren; c++) {
        std::vector<int32_t> keys;
        Datums values;
        for (int i = 0; i < kRowsPerChild; i++) {
            int key = c + i * kChildren;
            keys.push_back(key);
            values.emplace_back(key % 4 == 0 ? Datum() : Datum(static_cast<int32_t>(key * 10)));
            strings[c].push_back("s" + std::to_string(key));
        }
        auto sub = std::make_shared<VectorChunkIterator>(schema, COL_INT(keys), values, COL_VARCHAR(strings[c]));
        sub->chunk_size(16);
        subs.push_back(sub);
    }
    auto iter = new_heap_merge_iterator(subs);
    ASSERT_TRUE(iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS).ok());

    int expected = 0;
    ChunkPtr chunk = ChunkFactory::new_chunk(iter->schema(), 32);
    while (iter->get_next(chunk.get()).ok()) {
        for (size_t i = 0; i < chunk->num_rows(); i++, expected++) {
            ASSERT_EQ(expected, chunk->get_column_by_index(0)->get(i).get_int32());
            if (expected % 4 == 0) {
                ASSERT_TRUE(chunk->get_column_by_index(1)->is_null(i));
            } else {
                ASSERT_EQ(expected * 10, chunk->get_column_by_index(1)->get(i).get_int32());
            }
            ASSERT_EQ("s" + std::to_string(expected), chunk->get_column_by_index(2)->get(i).get_slice().to_string());
        }
        chunk->reset();
    }
    ASSERT_EQ(kChildren * kRowsPerChild, expected);
}

// Short interleaved runs over a column of long strings: the int column takes the gathers, the string column (well over
// 64 bytes a row) is appended run by run. Both stay in pick order. The first child runs out early, so later flushes
// happen with an exhausted (closed) child.
// NOLINTNEXTLINE
TEST_F(MergeIteratorTest, heap_merge_appends_long_strings_run_by_run) {
    auto k = std::make_shared<Field>(0, "k", get_type_info(TYPE_INT), false);
    auto s = std::make_shared<Field>(1, "s", get_type_info(TYPE_VARCHAR), false);
    k->set_is_key(true);
    Schema schema(std::vector<FieldPtr>{k, s});

    constexpr int kChildren = 3;
    constexpr int kRowsPerChild = 40;
    constexpr int kShortChildRows = 10;
    auto long_string = [](int key) {
        return std::string(200, static_cast<char>('a' + key % 26)) + std::to_string(key);
    };
    std::vector<int32_t> all_keys;
    // COL_VARCHAR keeps slices into these strings, so they must outlive the iterators.
    std::vector<std::vector<std::string>> strings(kChildren);
    std::vector<ChunkIteratorPtr> subs;
    for (int c = 0; c < kChildren; c++) {
        std::vector<int32_t> keys;
        for (int i = 0; i < (c == 0 ? kShortChildRows : kRowsPerChild); i++) {
            int key = c + i * kChildren;
            keys.push_back(key);
            all_keys.push_back(key);
            strings[c].push_back(long_string(key));
        }
        auto sub = std::make_shared<VectorChunkIterator>(schema, COL_INT(keys), COL_VARCHAR(strings[c]));
        sub->chunk_size(16);
        subs.push_back(sub);
    }
    auto iter = new_heap_merge_iterator(subs);
    ASSERT_TRUE(iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS).ok());

    std::sort(all_keys.begin(), all_keys.end());
    size_t n = 0;
    ChunkPtr chunk = ChunkFactory::new_chunk(iter->schema(), 32);
    while (iter->get_next(chunk.get()).ok()) {
        for (size_t i = 0; i < chunk->num_rows(); i++, n++) {
            ASSERT_LT(n, all_keys.size());
            ASSERT_EQ(all_keys[n], chunk->get_column_by_index(0)->get(i).get_int32());
            ASSERT_EQ(long_string(all_keys[n]), chunk->get_column_by_index(1)->get(i).get_slice().to_string());
        }
        chunk->reset();
    }
    ASSERT_EQ(all_keys.size(), n);
}

// Long runs (children covering separate key ranges in blocks) are appended run by run; the result is the same.
// NOLINTNEXTLINE
TEST_F(MergeIteratorTest, heap_merge_long_runs) {
    std::vector<ChunkIteratorPtr> subs;
    constexpr int kBlock = 20;
    for (int c = 0; c < 2; c++) {
        std::vector<int32_t> v;
        for (int b = 0; b < 5; b++) {
            for (int i = 0; i < kBlock; i++) {
                v.push_back((b * 2 + c) * kBlock + i);
            }
        }
        auto sub = std::make_shared<VectorChunkIterator>(_schema, COL_INT(v));
        sub->chunk_size(64);
        subs.push_back(sub);
    }
    auto iter = new_heap_merge_iterator(subs);
    ASSERT_TRUE(iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS).ok());
    std::vector<int32_t> real;
    std::vector<RowSourceMask> source_masks;
    ChunkPtr chunk = ChunkFactory::new_chunk(iter->schema(), 128);
    while (iter->get_next(chunk.get(), &source_masks).ok()) {
        for (size_t i = 0; i < chunk->num_rows(); i++) {
            real.push_back(chunk->get_column_by_index(0)->get(i).get_int32());
        }
        chunk->reset();
    }
    ASSERT_EQ(200, real.size());
    ASSERT_EQ(real.size(), source_masks.size());
    for (int i = 0; i < 200; i++) {
        EXPECT_EQ(i, real[i]);
        EXPECT_EQ((i / kBlock) % 2, source_masks[i].get_source_num());
    }
}

// NOLINTNEXTLINE
// The parallel prefill must be indistinguishable from the serial one: the same rows, in the same
// order, with the same source masks. Children get a small chunk size, so the merge runs dry on them
// repeatedly and refills them on its own thread after the prefill.
class MergeParallelPrefillTest : public MergeIteratorTest {
protected:
    void SetUp() override {
        MergeIteratorTest::SetUp();
        CpuInfo::init(); // The focused test binary does not run the BE bootstrap before creating threads.
        _saved_parallel = config::enable_compaction_parallel_merge_init;
    }
    void TearDown() override {
        config::enable_compaction_parallel_merge_init = _saved_parallel;
        MergeIteratorTest::TearDown();
    }

    // Five inputs whose key ranges overlap in different ways: fully disjoint, interleaved, and
    // duplicated across inputs, so the merge switches between them instead of draining one.
    static std::vector<std::vector<int32_t>> inputs() {
        std::vector<std::vector<int32_t>> vs(5);
        for (int i = 0; i < 200; i++) {
            vs[0].push_back(i * 4);
            vs[1].push_back(i * 4 + 1);
            vs[2].push_back(i * 2);
            vs[3].push_back(i);
            vs[4].push_back(500 + i);
        }
        return vs;
    }

    std::vector<ChunkIteratorPtr> children() const {
        std::vector<ChunkIteratorPtr> subs;
        for (const auto& v : inputs()) {
            auto sub = std::make_shared<VectorChunkIterator>(_schema, COL_INT(v));
            sub->chunk_size(7); // force many refills
            subs.push_back(sub);
        }
        return subs;
    }

    struct Output {
        std::vector<int32_t> rows;
        std::vector<uint16_t> sources;
    };

    Output run_heap(bool parallel) {
        config::enable_compaction_parallel_merge_init = parallel;
        auto iter = new_heap_merge_iterator(children(), kCompactionMerge);
        EXPECT_TRUE(iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS).ok());
        return drain(iter);
    }

    Output run_mask(bool parallel, const std::vector<uint16_t>& sources) {
        config::enable_compaction_parallel_merge_init = parallel;
        std::vector<RowSourceMask> masks;
        masks.reserve(sources.size());
        for (uint16_t s : sources) {
            masks.emplace_back(RowSourceMask(s, false));
        }
        // A fresh id per call: the buffer is backed by a file named after it.
        RowSourceMaskBuffer mask_buffer(_next_mask_id++, config::storage_root_path);
        EXPECT_TRUE(mask_buffer.write(masks).ok());
        EXPECT_TRUE(mask_buffer.flush().ok());
        EXPECT_TRUE(mask_buffer.flip_to_read().ok());
        auto iter = new_mask_merge_iterator(children(), &mask_buffer, nullptr, kCompactionMerge);
        EXPECT_TRUE(iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS).ok());
        return drain(iter);
    }

    static Output drain(const ChunkIteratorPtr& iter) {
        Output out;
        std::vector<RowSourceMask> masks;
        ChunkPtr chunk = ChunkFactory::new_chunk(iter->schema(), config::vector_chunk_size);
        while (iter->get_next(chunk.get(), &masks).ok()) {
            ColumnPtr& c = chunk->get_column_by_index(0);
            for (size_t i = 0; i < c->size(); i++) {
                out.rows.push_back(c->get(i).get_int32());
            }
            chunk->reset();
        }
        for (auto& m : masks) {
            out.sources.push_back(m.get_source_num());
        }
        return out;
    }

    bool _saved_parallel = false;
    int64_t _next_mask_id = 1000;
};

// NOLINTNEXTLINE
TEST_F(MergeParallelPrefillTest, heap_merge_matches_serial) {
    const Output baseline = run_heap(false);
    ASSERT_FALSE(baseline.rows.empty());
    ASSERT_TRUE(std::is_sorted(baseline.rows.begin(), baseline.rows.end()));

    const Output got = run_heap(true);
    EXPECT_EQ(baseline.rows, got.rows);
    EXPECT_EQ(baseline.sources, got.sources);
}

// NOLINTNEXTLINE
TEST_F(MergeParallelPrefillTest, mask_merge_matches_serial) {
    // Vertical compaction feeds the mask merge the sources the key group produced.
    const std::vector<uint16_t> sources = run_heap(false).sources;
    ASSERT_FALSE(sources.empty());

    const Output baseline = run_mask(false, sources);
    ASSERT_FALSE(baseline.rows.empty());
    EXPECT_EQ(baseline.rows, run_mask(true, sources).rows);
}

// Records the thread of a child's first and last reads. The parallel prefill moves exactly the
// first read off the merge thread; every refill stays on it.
class ReadThreadIterator final : public ChunkIterator {
public:
    ReadThreadIterator(Schema schema, const std::vector<int32_t>& rows)
            : ChunkIterator(schema, 7), _inner(std::make_shared<VectorChunkIterator>(schema, COL_INT(rows))) {
        _inner->chunk_size(7);
    }

    void close() override { _inner->close(); }

    // Read by the test only after the merge returned, which orders it after every read.
    std::thread::id first_read_thread;
    std::thread::id last_read_thread;

protected:
    Status do_get_next(Chunk* chunk) override {
        if (_reads++ == 0) {
            first_read_thread = std::this_thread::get_id();
        }
        last_read_thread = std::this_thread::get_id();
        return _inner->get_next(chunk);
    }

private:
    std::shared_ptr<VectorChunkIterator> _inner;
    int _reads = 0;
};

// NOLINTNEXTLINE
TEST_F(MergeParallelPrefillTest, only_compaction_merges_read_on_the_pool) {
    const Output baseline = run_heap(false);
    config::enable_compaction_parallel_merge_init = true;
    for (bool compaction : {false, true}) {
        std::vector<std::shared_ptr<ReadThreadIterator>> leaves;
        std::vector<ChunkIteratorPtr> subs;
        for (const auto& v : inputs()) {
            leaves.push_back(std::make_shared<ReadThreadIterator>(_schema, v));
            subs.push_back(leaves.back());
        }
        auto iter = new_heap_merge_iterator(subs, MergeIteratorOptions{.compaction_merge = compaction});
        ASSERT_TRUE(iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS).ok());
        const Output got = drain(iter);
        EXPECT_EQ(baseline.rows, got.rows) << "compaction=" << compaction;
        EXPECT_EQ(baseline.sources, got.sources) << "compaction=" << compaction;
        for (const auto& leaf : leaves) {
            EXPECT_EQ(compaction, leaf->first_read_thread != std::this_thread::get_id());
            EXPECT_EQ(std::this_thread::get_id(), leaf->last_read_thread);
        }
    }
}

// NOLINTNEXTLINE
TEST_F(MergeParallelPrefillTest, refused_submission_reads_inline) {
    const Output baseline = run_heap(false);
    config::enable_compaction_parallel_merge_init = true;
    auto* sync = SyncPoint::GetInstance();
    sync->SetCallBack("ThreadPool::do_submit:1", [](void* arg) { *static_cast<int64_t*>(arg) = 0; });
    sync->EnableProcessing();
    DeferOp disable([&]() {
        sync->DisableProcessing();
        sync->ClearAllCallBacks();
    });

    std::vector<std::shared_ptr<ReadThreadIterator>> leaves;
    std::vector<ChunkIteratorPtr> subs;
    for (const auto& v : inputs()) {
        leaves.push_back(std::make_shared<ReadThreadIterator>(_schema, v));
        subs.push_back(leaves.back());
    }
    auto iter = new_heap_merge_iterator(subs, kCompactionMerge);
    ASSERT_TRUE(iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS).ok());
    const Output got = drain(iter);
    sync->DisableProcessing();
    EXPECT_EQ(baseline.rows, got.rows);
    EXPECT_EQ(baseline.sources, got.sources);
    for (const auto& leaf : leaves) {
        EXPECT_EQ(std::this_thread::get_id(), leaf->first_read_thread);
    }
}

// NOLINTNEXTLINE
TEST_F(MergeParallelPrefillTest, throwing_submission_reads_inline) {
    const Output baseline = run_heap(false);
    config::enable_compaction_parallel_merge_init = true;
    auto* sync = SyncPoint::GetInstance();
    // What a std::bad_alloc from the pool's queue looks like: the submission throws and accepts nothing.
    sync->SetCallBack("ThreadPool::do_submit:before_push_entry", [](void*) { throw std::bad_alloc(); });
    sync->EnableProcessing();
    DeferOp disable([&]() {
        sync->DisableProcessing();
        sync->ClearAllCallBacks();
    });

    std::vector<std::shared_ptr<ReadThreadIterator>> leaves;
    std::vector<ChunkIteratorPtr> subs;
    for (const auto& v : inputs()) {
        leaves.push_back(std::make_shared<ReadThreadIterator>(_schema, v));
        subs.push_back(leaves.back());
    }
    auto iter = new_heap_merge_iterator(subs, kCompactionMerge);
    ASSERT_TRUE(iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS).ok());
    const Output got = drain(iter);
    sync->DisableProcessing();
    EXPECT_EQ(baseline.rows, got.rows);
    EXPECT_EQ(baseline.sources, got.sources);
    for (const auto& leaf : leaves) {
        EXPECT_EQ(std::this_thread::get_id(), leaf->first_read_thread);
    }
}

class StatisticsIterator final : public ChunkIterator {
public:
    StatisticsIterator(Schema schema, const std::vector<int32_t>& rows, OlapReaderStatistics* stats)
            : ChunkIterator(schema, 4),
              _inner(std::make_shared<VectorChunkIterator>(schema, COL_INT(rows))),
              _stats(stats) {
        _inner->chunk_size(4);
    }

    OlapReaderStatistics* set_read_stats(OlapReaderStatistics* stats) override { return std::exchange(_stats, stats); }
    OlapReaderStatistics* read_stats() const { return _stats; }

    void close() override {
        _stats->compressed_bytes_read_remote += 17;
        _inner->close();
        ++closed;
    }

    // Throws from this read (1-based); 0 never throws.
    int throw_on_read = 0;
    bool throw_bad_alloc = false;
    std::atomic<int> closed{0};
    std::atomic<int64_t> delivered{0};

protected:
    Status do_get_next(Chunk* chunk) override {
        if (++_reads == throw_on_read) {
            if (throw_bad_alloc) {
                throw std::bad_alloc();
            }
            throw std::runtime_error("injected read failure");
        }
        auto status = _inner->get_next(chunk);
        _stats->raw_rows_read += chunk->num_rows();
        _stats->rows_del_filtered += 2 * chunk->num_rows();
        _stats->flat_json_hits["$.shared"] += 3 * chunk->num_rows();
        delivered += chunk->num_rows();
        return status;
    }

private:
    std::shared_ptr<VectorChunkIterator> _inner;
    OlapReaderStatistics* _stats;
    int _reads = 0;
};

// NOLINTNEXTLINE
TEST_F(MergeParallelPrefillTest, parallel_child_stats_preserve_progress_and_union_close) {
    config::enable_compaction_parallel_merge_init = true;
    OlapReaderStatistics stats;
    stats.rows_del_filtered = 7; // counters produced before the iterator is installed survive
    std::vector<ChunkIteratorPtr> children;
    std::vector<std::shared_ptr<StatisticsIterator>> leaves;
    RuntimeProfile::Counter scan_time(TUnit::TIME_NS);
    for (int source = 0; source < 2; ++source) {
        std::vector<int32_t> rows;
        for (int row = 0; row < 24; ++row) rows.push_back(row * 2 + source);
        auto empty = std::make_shared<StatisticsIterator>(_schema, std::vector<int32_t>{}, &stats);
        auto live = std::make_shared<StatisticsIterator>(_schema, rows, &stats);
        leaves.insert(leaves.end(), {empty, live});
        // The empty first segment closes inside UnionIterator on a pool thread. Its final IO
        // counters must stay private too, and its EOF must not discard the live segment.
        auto child = new_union_iterator({empty, live});
        children.push_back(timed_chunk_iterator(new_projection_iterator(_schema, child), &scan_time));
    }
    auto iter = new_heap_merge_iterator(children, kCompactionMerge);
    ASSERT_TRUE(iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS).ok());
    auto chunk = ChunkFactory::new_chunk(_schema, 0);
    ASSERT_TRUE(iter->get_next(chunk.get()).ok());
    EXPECT_GT(stats.raw_rows_read, 0);
    EXPECT_NE(leaves[0]->read_stats(), &stats);
    EXPECT_EQ(leaves[0]->read_stats(), leaves[1]->read_stats());
    EXPECT_NE(leaves[0]->read_stats(), leaves[2]->read_stats());
    int64_t rows = chunk->num_rows();
    Status status;
    for (;;) {
        chunk->reset();
        status = iter->get_next(chunk.get());
        if (!status.ok()) break;
        rows += chunk->num_rows();
    }
    ASSERT_TRUE(status.is_end_of_file()) << status;
    iter->close();
    EXPECT_EQ(48, rows);
    EXPECT_EQ(48, stats.raw_rows_read);
    EXPECT_EQ(7 + 2 * 48, stats.rows_del_filtered);
    EXPECT_EQ(3 * 48, stats.flat_json_hits["$.shared"]);
    EXPECT_EQ(4 * 17, stats.compressed_bytes_read_remote);
    for (const auto& leaf : leaves) EXPECT_EQ(1, leaf->closed.load());
}

// NOLINTNEXTLINE
TEST_F(MergeParallelPrefillTest, early_close_flushes_child_stats) {
    config::enable_compaction_parallel_merge_init = true;
    OlapReaderStatistics stats;
    const auto vs = inputs();
    auto left = std::make_shared<StatisticsIterator>(_schema, vs[0], &stats);
    auto right = std::make_shared<StatisticsIterator>(_schema, vs[1], &stats);
    auto iter = new_heap_merge_iterator({left, right}, kCompactionMerge);
    ASSERT_TRUE(iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS).ok());
    auto chunk = ChunkFactory::new_chunk(_schema, 0);
    ASSERT_TRUE(iter->get_next(chunk.get()).ok());
    iter->close();
    const auto rows_read = left->delivered.load() + right->delivered.load();
    EXPECT_EQ(rows_read, stats.raw_rows_read);
    EXPECT_EQ(2 * rows_read, stats.rows_del_filtered);
    EXPECT_EQ(3 * rows_read, stats.flat_json_hits["$.shared"]);
    EXPECT_EQ(2 * 17, stats.compressed_bytes_read_remote);
}

// NOLINTNEXTLINE
TEST_F(MergeParallelPrefillTest, parallel_read_exception_is_an_error) {
    config::enable_compaction_parallel_merge_init = true;
    for (bool bad_alloc : {true, false}) {
        OlapReaderStatistics stats;
        const auto vs = inputs();
        auto left = std::make_shared<StatisticsIterator>(_schema, vs[0], &stats);
        auto right = std::make_shared<StatisticsIterator>(_schema, vs[1], &stats);
        left->throw_on_read = 1;
        left->throw_bad_alloc = bad_alloc;
        auto iter = new_heap_merge_iterator({left, right}, kCompactionMerge);
        ASSERT_TRUE(iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS).ok());
        auto chunk = ChunkFactory::new_chunk(_schema, 0);
        const auto status = iter->get_next(chunk.get());
        if (bad_alloc) {
            EXPECT_TRUE(status.is_mem_limit_exceeded()) << status;
        } else {
            EXPECT_EQ(TStatusCode::RUNTIME_ERROR, status.code()) << status;
            EXPECT_NE(std::string::npos, status.to_string().find("injected read failure"));
        }
        iter->close();
        EXPECT_EQ(1, left->closed.load());
        EXPECT_EQ(1, right->closed.load());
    }
}

// NOLINTNEXTLINE
TEST_F(MergeParallelPrefillTest, inline_read_exception_is_an_error) {
    config::enable_compaction_parallel_merge_init = true;
    auto* sync = SyncPoint::GetInstance();
    // The pool refuses every task, so every child is read inline on the merge thread.
    sync->SetCallBack("ThreadPool::do_submit:1", [](void* arg) { *static_cast<int64_t*>(arg) = 0; });
    sync->EnableProcessing();
    DeferOp disable([&]() {
        sync->DisableProcessing();
        sync->ClearAllCallBacks();
    });
    for (bool bad_alloc : {true, false}) {
        OlapReaderStatistics stats;
        const auto vs = inputs();
        auto left = std::make_shared<StatisticsIterator>(_schema, vs[0], &stats);
        auto right = std::make_shared<StatisticsIterator>(_schema, vs[1], &stats);
        left->throw_on_read = 1;
        left->throw_bad_alloc = bad_alloc;
        auto iter = new_heap_merge_iterator({left, right}, kCompactionMerge);
        ASSERT_TRUE(iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS).ok());
        auto chunk = ChunkFactory::new_chunk(_schema, 0);
        const auto status = iter->get_next(chunk.get());
        if (bad_alloc) {
            EXPECT_TRUE(status.is_mem_limit_exceeded()) << status;
        } else {
            EXPECT_EQ(TStatusCode::RUNTIME_ERROR, status.code()) << status;
            EXPECT_NE(std::string::npos, status.to_string().find("injected read failure"));
        }
        iter->close();
        EXPECT_EQ(1, left->closed.load());
        EXPECT_EQ(1, right->closed.load());
    }
}

class ErrorIterator final : public ChunkIterator {
public:
    ErrorIterator(Schema schema, Status error) : ChunkIterator(std::move(schema), 4), _error(std::move(error)) {}

    void close() override {}

protected:
    Status do_get_next(Chunk* chunk) override { return _error; }

private:
    Status _error;
};

// NOLINTNEXTLINE
TEST_F(MergeParallelPrefillTest, read_errors_surface_in_child_order) {
    const auto vs = inputs();
    for (bool parallel : {false, true}) {
        config::enable_compaction_parallel_merge_init = parallel;
        std::vector<ChunkIteratorPtr> subs;
        subs.push_back(std::make_shared<VectorChunkIterator>(_schema, COL_INT(vs[0])));
        subs.push_back(std::make_shared<ErrorIterator>(_schema, Status::IOError("first error")));
        subs.push_back(std::make_shared<VectorChunkIterator>(_schema, COL_INT(vs[1])));
        subs.push_back(std::make_shared<ErrorIterator>(_schema, Status::Corruption("second error")));
        auto iter = new_heap_merge_iterator(subs, kCompactionMerge);
        ASSERT_TRUE(iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS).ok());
        auto chunk = ChunkFactory::new_chunk(_schema, 0);
        const auto status = iter->get_next(chunk.get());
        EXPECT_TRUE(status.is_io_error()) << "parallel=" << parallel << " " << status;
        EXPECT_NE(std::string::npos, status.to_string().find("first error")) << status;
    }
}

// Counts the first reads running at once. Each holds its slot for a while, so reads that are
// allowed to overlap do.
class ConcurrentReadIterator final : public ChunkIterator {
public:
    ConcurrentReadIterator(Schema schema, const std::vector<int32_t>& rows, std::atomic<int>* running,
                           std::atomic<int>* peak)
            : ChunkIterator(schema, 7),
              _inner(std::make_shared<VectorChunkIterator>(schema, COL_INT(rows))),
              _running(running),
              _peak(peak) {
        _inner->chunk_size(7);
    }

    void close() override { _inner->close(); }

protected:
    Status do_get_next(Chunk* chunk) override {
        if (_reads++ == 0) {
            const int now = ++*_running;
            int peak = _peak->load();
            while (peak < now && !_peak->compare_exchange_weak(peak, now)) {
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
            --*_running;
        }
        return _inner->get_next(chunk);
    }

private:
    std::shared_ptr<VectorChunkIterator> _inner;
    std::atomic<int>* _running;
    std::atomic<int>* _peak;
    int _reads = 0;
};

// NOLINTNEXTLINE
TEST_F(MergeParallelPrefillTest, inflight_reads_stay_within_pool_threads) {
    const Output baseline = run_heap(false);
    const int32_t saved_threads = config::compaction_parallel_merge_init_threads;
    const int32_t saved_pool_threads = config::compaction_parallel_merge_init_pool_threads;
    DeferOp restore([&]() {
        config::compaction_parallel_merge_init_threads = saved_threads;
        config::compaction_parallel_merge_init_pool_threads = saved_pool_threads;
    });
    // The node-wide limit set below the per-merge one still bounds the reads of a single merge.
    config::enable_compaction_parallel_merge_init = true;
    config::compaction_parallel_merge_init_threads = 16;
    config::compaction_parallel_merge_init_pool_threads = 2;

    std::atomic<int> running{0};
    std::atomic<int> peak{0};
    std::vector<ChunkIteratorPtr> subs;
    for (const auto& v : inputs()) {
        subs.push_back(std::make_shared<ConcurrentReadIterator>(_schema, v, &running, &peak));
    }
    auto iter = new_heap_merge_iterator(subs, kCompactionMerge);
    ASSERT_TRUE(iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS).ok());
    const Output got = drain(iter);
    EXPECT_EQ(baseline.rows, got.rows);
    EXPECT_EQ(baseline.sources, got.sources);
    EXPECT_GE(peak.load(), 1);
    EXPECT_LE(peak.load(), 2);
}

// Counts the children whose first read started. That read takes 20 ms.
class SlowFirstReadIterator final : public ChunkIterator {
public:
    SlowFirstReadIterator(Schema schema, const std::vector<int32_t>& rows, std::atomic<int>* started)
            : ChunkIterator(schema, 7),
              _inner(std::make_shared<VectorChunkIterator>(schema, COL_INT(rows))),
              _started(started) {
        _inner->chunk_size(7);
    }

    void close() override { _inner->close(); }

protected:
    Status do_get_next(Chunk* chunk) override {
        if (_reads++ == 0) {
            ++*_started;
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
        return _inner->get_next(chunk);
    }

private:
    std::shared_ptr<VectorChunkIterator> _inner;
    std::atomic<int>* _started;
    int _reads = 0;
};

// NOLINTNEXTLINE
TEST_F(MergeParallelPrefillTest, failed_read_stops_further_reads) {
    const int32_t saved_threads = config::compaction_parallel_merge_init_threads;
    DeferOp restore([&]() { config::compaction_parallel_merge_init_threads = saved_threads; });
    config::enable_compaction_parallel_merge_init = true;
    config::compaction_parallel_merge_init_threads = 2;

    // The first child fails at once, while reading the 31 others two at a time takes over 300 ms, so
    // the failure is known long before they could all be read.
    constexpr int kChildren = 32;
    std::atomic<int> started{0};
    const auto vs = inputs();
    std::vector<ChunkIteratorPtr> subs;
    subs.push_back(std::make_shared<ErrorIterator>(_schema, Status::IOError("first child failed")));
    for (int i = 1; i < kChildren; i++) {
        subs.push_back(std::make_shared<SlowFirstReadIterator>(_schema, vs[i % vs.size()], &started));
    }
    auto iter = new_heap_merge_iterator(subs, kCompactionMerge);
    ASSERT_TRUE(iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS).ok());
    auto chunk = ChunkFactory::new_chunk(_schema, 0);
    const auto status = iter->get_next(chunk.get());
    EXPECT_TRUE(status.is_io_error()) << status;
    EXPECT_NE(std::string::npos, status.to_string().find("first child failed")) << status;
    // The serial path reads none of them; the parallel one reads only those submitted before the
    // failure was seen.
    EXPECT_LT(started.load(), kChildren - 1);
}

// NOLINTNEXTLINE
TEST_F(MergeIteratorTest, mask_merge) {
    std::vector<int32_t> v1{1, 1, 2, 3, 4, 5};
    std::vector<int32_t> v2{10, 11, 13, 15, 15, 16, 17};
    std::vector<int32_t> v3{12, 13, 14, 18, 19};
    auto sub1 = std::make_shared<VectorChunkIterator>(_schema, COL_INT(v1));
    auto sub2 = std::make_shared<VectorChunkIterator>(_schema, COL_INT(v2));
    auto sub3 = std::make_shared<VectorChunkIterator>(_schema, COL_INT(v3));

    std::vector<RowSourceMask> source_masks;
    std::vector<uint16_t> expected_sources{0, 0, 0, 0, 0, 0, 1, 1, 2, 1, 2, 2, 1, 1, 1, 1, 2, 2};
    for (unsigned short expected_source : expected_sources) {
        source_masks.emplace_back(RowSourceMask(expected_source, false));
    }
    RowSourceMaskBuffer mask_buffer(0, config::storage_root_path);
    mask_buffer.write(source_masks);
    mask_buffer.flush();
    mask_buffer.flip_to_read();
    source_masks.clear();

    auto iter = new_mask_merge_iterator(std::vector<ChunkIteratorPtr>{sub1, sub2, sub3}, &mask_buffer);
    ASSERT_TRUE(iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS).ok());

    std::vector<int32_t> expected;
    expected.insert(expected.end(), v1.begin(), v1.end());
    expected.insert(expected.end(), v2.begin(), v2.end());
    expected.insert(expected.end(), v3.begin(), v3.end());
    std::sort(expected.begin(), expected.end());

    std::vector<int32_t> real;
    ChunkPtr chunk = ChunkFactory::new_chunk(iter->schema(), config::vector_chunk_size);
    while (iter->get_next(chunk.get(), &source_masks).ok()) {
        ColumnPtr& c = chunk->get_column_by_index(0);
        for (size_t i = 0; i < c->size(); i++) {
            real.push_back(c->get(i).get_int32());
        }
        chunk->reset();
    }
    ASSERT_EQ(expected.size(), real.size());
    for (size_t i = 0; i < expected.size(); i++) {
        ASSERT_EQ(expected[i], real[i]);
    }
    chunk->reset();
    ASSERT_TRUE(iter->get_next(chunk.get(), &source_masks).is_end_of_file());

    // check source masks
    for (size_t i = 0; i < expected_sources.size(); i++) {
        ASSERT_EQ(expected_sources[i], source_masks.at(i).get_source_num());
    }
}

TEST_F(MergeIteratorTest, mask_merge_boundary_test) {
    std::vector<int32_t> v1;
    std::vector<int32_t> v2;
    std::vector<int32_t> v3;
    std::vector<int32_t> v4;
    std::vector<int32_t> expected;
    std::vector<RowSourceMask> source_masks;
    std::vector<uint16_t> expected_sources;

    for (int i = 0; i < 2048; i++) {
        v1.push_back(0);
        expected.push_back(0);
        expected_sources.push_back(0);
    }

    for (int i = 0; i < 4096; i++) {
        v2.push_back(1);
        expected.push_back(1);
        expected_sources.push_back(1);
    }

    for (int i = 0; i < 1024; i++) {
        v1.push_back(2);
        expected.push_back(2);
        expected_sources.push_back(0);
    }

    for (int i = 0; i < 1000; i++) {
        v3.push_back(3);
        expected.push_back(3);
        expected_sources.push_back(2);
    }

    for (int i = 0; i < 1024; i++) {
        v1.push_back(4);
        expected.push_back(4);
        expected_sources.push_back(0);
    }

    for (int i = 0; i < 2000; i++) {
        v3.push_back(5);
        expected.push_back(5);
        expected_sources.push_back(2);
    }

    for (int i = 0; i < 4096; i++) {
        v4.push_back(6);
        expected.push_back(6);
        expected_sources.push_back(3);
    }

    for (unsigned short expected_source : expected_sources) {
        source_masks.emplace_back(RowSourceMask(expected_source, false));
    }

    auto sub1 = std::make_shared<VectorChunkIterator>(_schema, COL_INT(v1));
    auto sub2 = std::make_shared<VectorChunkIterator>(_schema, COL_INT(v2));
    auto sub3 = std::make_shared<VectorChunkIterator>(_schema, COL_INT(v3));
    auto sub4 = std::make_shared<VectorChunkIterator>(_schema, COL_INT(v4));
    RowSourceMaskBuffer mask_buffer(0, config::storage_root_path);
    mask_buffer.write(source_masks);
    mask_buffer.flush();
    mask_buffer.flip_to_read();
    source_masks.clear();

    auto iter = new_mask_merge_iterator(std::vector<ChunkIteratorPtr>{sub1, sub2, sub3, sub4}, &mask_buffer);
    ASSERT_TRUE(iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS).ok());

    std::vector<int32_t> real;
    ChunkPtr chunk = ChunkFactory::new_chunk(iter->schema(), config::vector_chunk_size);
    while (iter->get_next(chunk.get(), &source_masks).ok()) {
        ColumnPtr& c = chunk->get_column_by_index(0);
        for (size_t i = 0; i < c->size(); i++) {
            real.push_back(c->get(i).get_int32());
        }
        chunk->reset();
    }
    ASSERT_EQ(expected.size(), real.size());
    for (size_t i = 0; i < expected.size(); i++) {
        ASSERT_EQ(expected[i], real[i]);
    }
    chunk->reset();
    ASSERT_TRUE(iter->get_next(chunk.get(), &source_masks).is_end_of_file());

    // check source masks
    for (size_t i = 0; i < expected_sources.size(); i++) {
        ASSERT_EQ(expected_sources[i], source_masks.at(i).get_source_num());
    }
}

TEST_F(MergeIteratorTest, mask_merge_with_selection) {
    auto sub1 = std::make_shared<VectorChunkIterator>(_schema, COL_INT(std::vector<int32_t>{1, 3, 5}));
    auto sub2 = std::make_shared<VectorChunkIterator>(_schema, COL_INT(std::vector<int32_t>{2, 4, 6}));

    std::vector<RowSourceMask> source_masks;
    for (uint16_t source : std::vector<uint16_t>{0, 1, 0, 1, 0, 1}) {
        source_masks.emplace_back(source, false);
    }
    std::vector<RowSourceMask> selections;
    for (uint16_t selected : std::vector<uint16_t>{0, 1, 1, 0, 0, 1}) {
        selections.emplace_back(selected, false);
    }

    RowSourceMaskBuffer mask_buffer(0, config::storage_root_path);
    ASSERT_TRUE(mask_buffer.write(source_masks).ok());
    ASSERT_TRUE(mask_buffer.flush().ok());
    ASSERT_TRUE(mask_buffer.flip_to_read().ok());
    RowSourceMaskBuffer selection_buffer(0, config::storage_root_path);
    ASSERT_TRUE(selection_buffer.write(selections).ok());
    ASSERT_TRUE(selection_buffer.flush().ok());
    ASSERT_TRUE(selection_buffer.flip_to_read().ok());

    auto iter = new_mask_merge_iterator(std::vector<ChunkIteratorPtr>{sub1, sub2}, &mask_buffer, &selection_buffer);
    ASSERT_TRUE(iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS).ok());

    std::vector<int32_t> actual;
    auto chunk = ChunkFactory::new_chunk(iter->schema(), config::vector_chunk_size);
    while (iter->get_next(chunk.get()).ok()) {
        const auto& column = chunk->get_column_by_index(0);
        for (size_t i = 0; i < column->size(); ++i) {
            actual.push_back(column->get(i).get_int32());
        }
        chunk->reset();
    }
    EXPECT_EQ((std::vector<int32_t>{2, 3, 6}), actual);
}

// Regression for the branch the mixed-selection case above cannot reach. With every row selected,
// max_same_source_count equals the whole chunk, so do_get_next takes the `swap_chunk` shortcut and
// returns `fill(child)` -- the call that also observes the child's EOF. MaskMergeIterator::fill
// swallows that EOF and returns OK, so the swapped rows must still be delivered on this call and the
// EOF must surface only on the next one. Getting that wrong silently truncates the last chunk of an
// UNSHARE rewrite.
TEST_F(MergeIteratorTest, mask_merge_single_child_all_selected_defers_eof) {
    auto sub = std::make_shared<VectorChunkIterator>(_schema, COL_INT(std::vector<int32_t>{1, 2, 3, 4}));
    std::vector<RowSourceMask> source_masks(4, RowSourceMask{0, false});
    std::vector<RowSourceMask> selections(4, RowSourceMask{1, false});

    RowSourceMaskBuffer mask_buffer(0, config::storage_root_path);
    ASSERT_TRUE(mask_buffer.write(source_masks).ok());
    ASSERT_TRUE(mask_buffer.flush().ok());
    ASSERT_TRUE(mask_buffer.flip_to_read().ok());
    RowSourceMaskBuffer selection_buffer(0, config::storage_root_path);
    ASSERT_TRUE(selection_buffer.write(selections).ok());
    ASSERT_TRUE(selection_buffer.flush().ok());
    ASSERT_TRUE(selection_buffer.flip_to_read().ok());

    auto iter = new_mask_merge_iterator(std::vector<ChunkIteratorPtr>{sub}, &mask_buffer, &selection_buffer);
    ASSERT_TRUE(iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS).ok());

    auto chunk = ChunkFactory::new_chunk(iter->schema(), config::vector_chunk_size);
    auto st = iter->get_next(chunk.get());
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_EQ(4, chunk->num_rows()) << "the whole-chunk swap must deliver its rows, not drop them with the EOF";
    for (int i = 0; i < 4; ++i) {
        EXPECT_EQ(i + 1, chunk->get_column_by_index(0)->get(i).get_int32());
    }

    chunk->reset();
    ASSERT_TRUE(iter->get_next(chunk.get()).is_end_of_file()) << "EOF belongs to the call after the last rows";
    EXPECT_EQ(0, chunk->num_rows());
}

// The two buffers are read in lockstep, one entry per row. If they disagree on how many rows remain,
// the merge would silently pair a row with another row's verdict, so it must fail instead. This is
// the check on entry; the one below covers the same disagreement discovered mid-skip.
TEST_F(MergeIteratorTest, mask_merge_rejects_selection_shorter_than_mask) {
    auto sub = std::make_shared<VectorChunkIterator>(_schema, COL_INT(std::vector<int32_t>{1, 2, 3, 4}));
    std::vector<RowSourceMask> source_masks(4, RowSourceMask{0, false});
    std::vector<RowSourceMask> selections(2, RowSourceMask{1, false}); // two rows short

    RowSourceMaskBuffer mask_buffer(0, config::storage_root_path);
    ASSERT_TRUE(mask_buffer.write(source_masks).ok());
    ASSERT_TRUE(mask_buffer.flush().ok());
    ASSERT_TRUE(mask_buffer.flip_to_read().ok());
    RowSourceMaskBuffer selection_buffer(0, config::storage_root_path);
    ASSERT_TRUE(selection_buffer.write(selections).ok());
    ASSERT_TRUE(selection_buffer.flush().ok());
    ASSERT_TRUE(selection_buffer.flip_to_read().ok());

    auto iter = new_mask_merge_iterator(std::vector<ChunkIteratorPtr>{sub}, &mask_buffer, &selection_buffer);
    ASSERT_TRUE(iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS).ok());
    auto chunk = ChunkFactory::new_chunk(iter->schema(), config::vector_chunk_size);

    Status st = Status::OK();
    for (int i = 0; i < 4 && st.ok(); ++i) {
        chunk->reset();
        st = iter->get_next(chunk.get());
        if (st.is_end_of_file()) break;
    }
    ASSERT_FALSE(st.ok()) << "a truncated selection stream must not merge silently";
    EXPECT_TRUE(st.message().find("different lengths") != std::string::npos) << st.to_string();
}

// Every row unselected: the skip path runs to the end of the chunk, and the iterator must report EOF
// rather than emit an empty chunk as if it were data.
TEST_F(MergeIteratorTest, mask_merge_all_rows_unselected_yields_eof) {
    auto sub = std::make_shared<VectorChunkIterator>(_schema, COL_INT(std::vector<int32_t>{1, 2, 3, 4}));
    std::vector<RowSourceMask> source_masks(4, RowSourceMask{0, false});
    std::vector<RowSourceMask> selections(4, RowSourceMask{0, false});

    RowSourceMaskBuffer mask_buffer(0, config::storage_root_path);
    ASSERT_TRUE(mask_buffer.write(source_masks).ok());
    ASSERT_TRUE(mask_buffer.flush().ok());
    ASSERT_TRUE(mask_buffer.flip_to_read().ok());
    RowSourceMaskBuffer selection_buffer(0, config::storage_root_path);
    ASSERT_TRUE(selection_buffer.write(selections).ok());
    ASSERT_TRUE(selection_buffer.flush().ok());
    ASSERT_TRUE(selection_buffer.flip_to_read().ok());

    auto iter = new_mask_merge_iterator(std::vector<ChunkIteratorPtr>{sub}, &mask_buffer, &selection_buffer);
    ASSERT_TRUE(iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS).ok());
    auto chunk = ChunkFactory::new_chunk(iter->schema(), config::vector_chunk_size);
    auto st = iter->get_next(chunk.get());
    ASSERT_TRUE(st.is_end_of_file()) << st.to_string();
    EXPECT_EQ(0, chunk->num_rows());
}

// The unselected rows sit at the END of the chunk, so the skip loop is what exhausts it. The rows
// before them must still come out, and the exhaustion must not be mistaken for a failure.
TEST_F(MergeIteratorTest, mask_merge_trailing_unselected_rows_still_emit_the_prefix) {
    auto sub = std::make_shared<VectorChunkIterator>(_schema, COL_INT(std::vector<int32_t>{1, 2, 3, 4}));
    std::vector<RowSourceMask> source_masks(4, RowSourceMask{0, false});
    std::vector<RowSourceMask> selections{RowSourceMask{1, false}, RowSourceMask{1, false}, RowSourceMask{0, false},
                                          RowSourceMask{0, false}};

    RowSourceMaskBuffer mask_buffer(0, config::storage_root_path);
    ASSERT_TRUE(mask_buffer.write(source_masks).ok());
    ASSERT_TRUE(mask_buffer.flush().ok());
    ASSERT_TRUE(mask_buffer.flip_to_read().ok());
    RowSourceMaskBuffer selection_buffer(0, config::storage_root_path);
    ASSERT_TRUE(selection_buffer.write(selections).ok());
    ASSERT_TRUE(selection_buffer.flush().ok());
    ASSERT_TRUE(selection_buffer.flip_to_read().ok());

    auto iter = new_mask_merge_iterator(std::vector<ChunkIteratorPtr>{sub}, &mask_buffer, &selection_buffer);
    ASSERT_TRUE(iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS).ok());
    auto chunk = ChunkFactory::new_chunk(iter->schema(), config::vector_chunk_size);
    ASSERT_TRUE(iter->get_next(chunk.get()).ok());
    ASSERT_EQ(2, chunk->num_rows());
    EXPECT_EQ(1, chunk->get_column_by_index(0)->get(0).get_int32());
    EXPECT_EQ(2, chunk->get_column_by_index(0)->get(1).get_int32());

    chunk->reset();
    EXPECT_TRUE(iter->get_next(chunk.get()).is_end_of_file());
}

TEST_F(MergeIteratorTest, mask_merge_single_child_with_selection) {
    auto sub = std::make_shared<VectorChunkIterator>(_schema, COL_INT(std::vector<int32_t>{1, 2, 3, 4}));
    std::vector<RowSourceMask> source_masks(4, RowSourceMask{0, false});
    std::vector<RowSourceMask> selections{RowSourceMask{0, false}, RowSourceMask{1, false}, RowSourceMask{0, false},
                                          RowSourceMask{1, false}};

    RowSourceMaskBuffer mask_buffer(0, config::storage_root_path);
    ASSERT_TRUE(mask_buffer.write(source_masks).ok());
    ASSERT_TRUE(mask_buffer.flush().ok());
    ASSERT_TRUE(mask_buffer.flip_to_read().ok());
    RowSourceMaskBuffer selection_buffer(0, config::storage_root_path);
    ASSERT_TRUE(selection_buffer.write(selections).ok());
    ASSERT_TRUE(selection_buffer.flush().ok());
    ASSERT_TRUE(selection_buffer.flip_to_read().ok());

    auto iter = new_mask_merge_iterator(std::vector<ChunkIteratorPtr>{sub}, &mask_buffer, &selection_buffer);
    ASSERT_TRUE(iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS).ok());
    auto chunk = ChunkFactory::new_chunk(iter->schema(), config::vector_chunk_size);
    ASSERT_TRUE(iter->get_next(chunk.get()).ok());
    ASSERT_EQ(2, chunk->num_rows());
    EXPECT_EQ(2, chunk->get_column_by_index(0)->get(0).get_int32());
    EXPECT_EQ(4, chunk->get_column_by_index(0)->get(1).get_int32());
}

TEST_F(MergeIteratorTest, mask_merge_exhausted_iterator) {
    std::vector<int32_t> v1{1, 2}; // Only 2 elements
    std::vector<int32_t> v2{10, 11};
    auto sub1 = std::make_shared<VectorChunkIterator>(_schema, COL_INT(v1));
    auto sub2 = std::make_shared<VectorChunkIterator>(_schema, COL_INT(v2));

    std::vector<RowSourceMask> source_masks;
    // Request 3 elements from source 0, but it only has 2 elements.
    // This matches the exhausted iterator scenario that caused nullptr dereference.
    std::vector<uint16_t> expected_sources{0, 0, 0, 1, 1};
    for (unsigned short expected_source : expected_sources) {
        source_masks.emplace_back(RowSourceMask(expected_source, false));
    }
    RowSourceMaskBuffer mask_buffer(0, config::storage_root_path);
    mask_buffer.write(source_masks);
    mask_buffer.flush();
    mask_buffer.flip_to_read();
    source_masks.clear();

    auto iter = new_mask_merge_iterator(std::vector<ChunkIteratorPtr>{sub1, sub2}, &mask_buffer);
    ASSERT_TRUE(iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS).ok());

    ChunkPtr chunk = ChunkFactory::new_chunk(iter->schema(), config::vector_chunk_size);
    Status st;
    while (true) {
        chunk->reset();
        st = iter->get_next(chunk.get(), &source_masks);
        if (!st.ok()) {
            break;
        }
    }
    // Should return InternalError instead of crashing
    ASSERT_FALSE(st.ok());
    ASSERT_TRUE(st.is_internal_error());
    ASSERT_TRUE(st.message().find("child iterator is exhausted") != std::string::npos);
}

} // namespace starrocks
