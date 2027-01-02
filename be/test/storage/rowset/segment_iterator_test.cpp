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

#include "storage/rowset/segment_iterator.h"

#include <fmt/core.h>

#include <algorithm>
#include <atomic>
#include <cmath>
#include <memory>
#include <string>
#include <unordered_map>

#include "column/column_helper.h"
#include "common/config.h"
#include "common/object_pool.h"
#include "fs/fs_memory.h"
#include "gen_cpp/tablet_schema.pb.h"
#include "gtest/gtest.h"
#include "runtime/global_dict/types.h"
#include "runtime/global_dict/types_fwd_decl.h"
#include "storage/chunk_helper.h"
#include "storage/column_predicate_rewriter.h"
#include "storage/delta_column_group.h"
#include "storage/olap_common.h"
#include "storage/rowset/column_iterator.h"
#include "storage/rowset/segment.h"
#include "storage/rowset/segment_options.h"
#include "storage/rowset/segment_writer.h"
#include "storage/runtime_filter_predicate.h"
#include "storage/tablet_schema_helper.h"
#include "testutil/assert.h"
#include "types/logical_type.h"
#include "util/defer_op.h"

namespace starrocks {

class SegmentIteratorTest : public ::testing::Test {
public:
    void SetUp() override {
        _fs = std::make_shared<MemoryFileSystem>();
        ASSERT_TRUE(_fs->create_dir(kSegmentDir).ok());
    }

    void TearDown() override {}

    const std::string kSegmentDir = "/segment_test";
    std::shared_ptr<MemoryFileSystem> _fs = nullptr;
};

namespace test {
struct TabletSchemaBuilder {
private:
    std::vector<ColumnPB> _column_pbs;
    ColumnPB _create_pb(int32_t id, const std::string& name, bool nullable, LogicalType type, bool key) {
        ColumnPB col;

        col.set_unique_id(id);
        col.set_name(name);
        col.set_is_key(key);
        col.set_is_nullable(nullable);

        if (type == TYPE_INT) {
            col.set_type("INT");
            col.set_length(4);
            col.set_index_length(4);
        } else if (type == TYPE_VARCHAR) {
            col.set_type("VARCHAR");
            col.set_length(128);
            col.set_index_length(16);
        } else if (type == TYPE_CHAR) {
            col.set_type("CHAR");
            col.set_length(20);
            col.set_index_length(20);
        }

        col.set_default_value("0");
        col.set_aggregation("NONE");
        col.set_is_bf_column(false);
        col.set_has_bitmap_index(false);
        return col;
    }

public:
    TabletSchemaBuilder& create(int32_t id, bool nullable, LogicalType type, bool key = false) {
        if (type == TYPE_INT) {
            _column_pbs.emplace_back(_create_pb(id, std::to_string(id), nullable, type, key));
        } else if (type == TYPE_VARCHAR) {
            _column_pbs.emplace_back(_create_pb(id, std::to_string(id), nullable, type, key));
        } else if (type == TYPE_CHAR) {
            _column_pbs.emplace_back(_create_pb(id, std::to_string(id), nullable, type, key));
        } else {
            __builtin_unreachable();
        }
        return *this;
    }
    TabletSchemaBuilder& set_length(size_t length) {
        _column_pbs.back().set_length(length);
        return *this;
    }
    TabletSchemaBuilder& set_bitmap_index() {
        _column_pbs.back().set_has_bitmap_index(true);
        return *this;
    }

    std::unique_ptr<TabletSchema> build() { return TabletSchemaHelper::create_tablet_schema(_column_pbs); }
};

struct TabletDataBuilder {
    TabletDataBuilder(SegmentWriter& writer_, std::shared_ptr<TabletSchema> schema, size_t chunk_size_,
                      size_t num_rows_)
            : writer(writer_), _schema(std::move(schema)), chunk_size(chunk_size_), num_rows(num_rows_) {}

    template <class Provider>
    Status append(int32_t idx, Provider&& provider) {
        std::vector<uint32_t> column_indexes = {static_cast<unsigned int>(idx)};

        RETURN_IF_ERROR(writer.init(column_indexes, true));

        auto schema = ChunkHelper::convert_schema(_schema, column_indexes);
        auto chunk = ChunkHelper::new_chunk(schema, chunk_size);
        for (auto i = 0; i < num_rows % chunk_size; ++i) {
            chunk->reset();
            auto cols = chunk->columns();
            for (auto j = 0; j < chunk_size && i * chunk_size + j < num_rows; ++j) {
                cols[0]->as_mutable_ptr()->append_datum(provider(static_cast<int32_t>(i * chunk_size + j)));
            }
            RETURN_IF_ERROR(writer.append_chunk(*chunk));
        }

        RETURN_IF_ERROR(writer.finalize_columns(&index_size));
        return Status::OK();
    }

    Status finalize_footer() { return writer.finalize_footer(&file_size); }

private:
    SegmentWriter& writer;
    std::shared_ptr<TabletSchema> _schema;
    const size_t chunk_size;
    const size_t num_rows;

    uint64_t file_size = 0;
    uint64_t index_size = 0;
};

struct VecSchemaBuilder {
    VecSchemaBuilder& add(int32_t id, const std::string& name, LogicalType type, bool nullable = false) {
        auto f = std::make_shared<Field>(id, name, type, -1, -1, nullable);
        f->set_uid(id);
        vec_schema.append(f);
        return *this;
    }
    Schema build() { return std::move(vec_schema); }

private:
    Schema vec_schema;
};

// Writes |chunk| (already populated with all of |tablet_schema|'s columns, in order)
// as a single-shot segment (has_key=true) under |path| on |fs|, then opens and returns
// the resulting Segment.
inline std::shared_ptr<Segment> write_and_open_segment(const std::shared_ptr<FileSystem>& fs, const std::string& path,
                                                       const std::shared_ptr<TabletSchema>& tablet_schema,
                                                       const Chunk& chunk, size_t num_rows_per_block) {
    ASSIGN_OR_ABORT(auto wfile, fs->new_writable_file(path));
    SegmentWriterOptions opts;
    opts.num_rows_per_block = num_rows_per_block;
    SegmentWriter writer(std::move(wfile), 0, tablet_schema, opts);
    CHECK_OK(writer.init(true));
    CHECK_OK(writer.append_chunk(chunk));
    uint64_t file_size = 0;
    uint64_t index_size = 0;
    uint64_t footer_position = 0;
    CHECK_OK(writer.finalize(&file_size, &index_size, &footer_position));
    ASSIGN_OR_ABORT(auto segment, Segment::open(fs, FileInfo{path}, 0, tablet_schema));
    return segment;
}
} // namespace test

// This case is only triggered by dictionary inconsistencies.
// NOLINTNEXTLINE
TEST_F(SegmentIteratorTest, TestGlobalDictNotSuperSetWithUnusedColumn) {
    using namespace starrocks::test;

    std::string file_name = kSegmentDir + "/low_card_cols_unused_column";
    ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));
    SegmentWriterOptions opts;
    opts.num_rows_per_block = 10;
    TabletSchemaBuilder builder;
    std::shared_ptr<TabletSchema> tablet_schema = builder.create(1, false, TYPE_INT, true)
                                                          .create(2, false, TYPE_VARCHAR)
                                                          .create(3, false, TYPE_INT)
                                                          .create(4, false, TYPE_INT)
                                                          .create(5, false, TYPE_VARCHAR)
                                                          .build();
    SegmentWriter writer(std::move(wfile), 0, tablet_schema, opts);

    const int32_t chunk_size = config::vector_chunk_size;
    const size_t num_rows = 10000;

    auto i32_provider = [](int32_t i) { return i; };
    std::vector<std::string> values(64);
    for (int i = 0; i < values.size(); ++i) {
        values[i] = fmt::format("prefix-{}", i);
    }
    auto slice_provider = [&values](int32_t i) { return Slice(values[i % values.size()]); };

    // tablet data builder
    TabletDataBuilder segment_data_builder(writer, tablet_schema, chunk_size, num_rows);
    ASSERT_OK(segment_data_builder.append(0, i32_provider));
    ASSERT_OK(segment_data_builder.append(1, slice_provider));
    ASSERT_OK(segment_data_builder.append(2, i32_provider));
    ASSERT_OK(segment_data_builder.append(3, i32_provider));
    ASSERT_OK(segment_data_builder.append(4, slice_provider));
    ASSERT_OK(segment_data_builder.finalize_footer());

    //
    auto segment = *Segment::open(_fs, FileInfo{file_name}, 0, tablet_schema);
    ASSERT_EQ(segment->num_rows(), num_rows);

    SegmentReadOptions seg_options;
    OlapReaderStatistics stats;
    seg_options.fs = _fs;
    seg_options.stats = &stats;
    VecSchemaBuilder schema_builder;
    schema_builder.add(0, "c0", TYPE_INT)
            .add(1, "c1", TYPE_VARCHAR)
            .add(2, "c2", TYPE_INT)
            .add(3, "c3", TYPE_INT)
            .add(4, "c4", TYPE_VARCHAR);
    auto vec_schema = schema_builder.build();
    ObjectPool pool;
    SegmentReadOptions seg_opts;
    seg_opts.fs = _fs;
    seg_opts.stats = &stats;

    //
    ColumnIdToGlobalDictMap dict_map;
    GlobalDictMap g_dict1;
    GlobalDictMap g_dict2;
    for (int i = 0; i < values.size() - 1; ++i) {
        g_dict1[Slice(values[i])] = i;
        g_dict2[Slice(values[i])] = i;
    }
    g_dict2[Slice(values[values.size() - 1])] = values.size() - 1;
    dict_map[1] = &g_dict1;
    dict_map[4] = &g_dict2;
    seg_opts.global_dictmaps = &dict_map;
    seg_opts.tablet_schema = tablet_schema;

    std::unique_ptr<ColumnPredicate> predicate;
    predicate.reset(new_column_ge_predicate(get_type_info(TYPE_VARCHAR), 1, "prefix"));
    PredicateAndNode pred_root;
    pred_root.add_child(PredicateColumnNode{predicate.get()});
    seg_opts.pred_tree = PredicateTree::create(std::move(pred_root));

    auto chunk_iter = new_segment_iterator(segment, vec_schema, seg_opts);
    ASSERT_OK(chunk_iter->init_encoded_schema(dict_map));
    std::unordered_set<uint32_t> set;
    set.insert(1);
    ASSERT_OK(chunk_iter->init_output_schema(set));

    auto res_chunk = ChunkHelper::new_chunk(chunk_iter->output_schema(), chunk_size);

    ASSERT_OK(chunk_iter->get_next(res_chunk.get()));
    res_chunk->reset();
    ASSERT_OK(chunk_iter->get_next(res_chunk.get()));
    res_chunk->reset();
    ASSERT_OK(chunk_iter->get_next(res_chunk.get()));
    res_chunk->reset();
}

// NOLINTNEXTLINE
TEST_F(SegmentIteratorTest, TestGlobalDictNoLocalDictWithUnusedColumn) {
    // prepare dict data
    const int slice_num = 2;
    std::vector<std::string> values;
    const int overflow_sz = 1024 * 1024 + 10; // 1M
    for (int i = 0; i < slice_num; ++i) {
        std::string bigstr;
        bigstr.reserve(overflow_sz);
        for (int j = 0; j < overflow_sz; ++j) {
            bigstr.push_back(j);
        }
        bigstr.push_back(i);
        values.emplace_back(std::move(bigstr));
    }

    std::sort(values.begin(), values.end());

    std::vector<Slice> data_strs;
    for (const auto& data : values) {
        data_strs.emplace_back(data);
    }

    using namespace starrocks::test;

    std::string file_name = kSegmentDir + "/no_dict_unused_column";
    ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));
    TabletSchemaBuilder builder;
    std::shared_ptr<TabletSchema> tablet_schema = builder.create(1, false, TYPE_INT, true)
                                                          .create(2, false, TYPE_VARCHAR)
                                                          .set_length(overflow_sz + 10)
                                                          .build();

    SegmentWriterOptions opts;
    opts.num_rows_per_block = 1024;
    SegmentWriter writer(std::move(wfile), 0, tablet_schema, opts);

    int32_t chunk_size = config::vector_chunk_size;
    size_t num_rows = slice_num;

    auto i32_provider = [](int32_t i) { return i; };
    auto slice_provider = [&data_strs](int32_t i) { return data_strs[i % data_strs.size()]; };

    // tablet data builder
    TabletDataBuilder segment_data_builder(writer, tablet_schema, chunk_size, num_rows);
    ASSERT_OK(segment_data_builder.append(0, i32_provider));
    ASSERT_OK(segment_data_builder.append(1, slice_provider));
    ASSERT_OK(segment_data_builder.finalize_footer());

    auto segment = *Segment::open(_fs, FileInfo{file_name}, 0, tablet_schema);
    ASSERT_EQ(segment->num_rows(), num_rows);

    SegmentReadOptions seg_options;
    OlapReaderStatistics stats;
    seg_options.fs = _fs;
    seg_options.stats = &stats;
    seg_options.tablet_schema = tablet_schema;

    ColumnIteratorOptions iter_opts;
    ASSIGN_OR_ABORT(auto read_file, _fs->new_random_access_file(segment->file_name()));
    iter_opts.stats = &stats;
    iter_opts.use_page_cache = false;
    iter_opts.read_file = read_file.get();
    iter_opts.check_dict_encoding = true;
    iter_opts.reader_type = READER_QUERY;

    ASSIGN_OR_ABORT(auto scalar_iter, segment->new_column_iterator(tablet_schema->column(1), nullptr));
    ASSERT_OK(scalar_iter->init(iter_opts));
    ASSERT_FALSE(scalar_iter->all_page_dict_encoded());

    VecSchemaBuilder schema_builder;
    schema_builder.add(0, "c0", TYPE_INT).add(1, "c1", TYPE_VARCHAR);
    auto vec_schema = schema_builder.build();

    ObjectPool pool;
    SegmentReadOptions seg_opts;
    seg_opts.fs = _fs;
    seg_opts.stats = &stats;
    seg_opts.tablet_schema = tablet_schema;

    ColumnIdToGlobalDictMap dict_map;
    GlobalDictMap g_dict;
    for (int i = 0; i < slice_num; ++i) {
        g_dict[Slice(values[i])] = i;
    }
    dict_map[1] = &g_dict;

    seg_opts.global_dictmaps = &dict_map;
    std::unique_ptr<ColumnPredicate> predicate;
    predicate.reset(new_column_ge_predicate(get_type_info(TYPE_VARCHAR), 1, values[0].c_str()));
    PredicateAndNode pred_root;
    pred_root.add_child(PredicateColumnNode{predicate.get()});
    seg_opts.pred_tree = PredicateTree::create(std::move(pred_root));

    auto chunk_iter = new_segment_iterator(segment, vec_schema, seg_opts);
    ASSERT_OK(chunk_iter->init_encoded_schema(dict_map));
    std::unordered_set<uint32_t> set;
    set.insert(1);
    ASSERT_OK(chunk_iter->init_output_schema(set));

    auto res_chunk = ChunkHelper::new_chunk(chunk_iter->output_schema(), chunk_size);

    ASSERT_OK(chunk_iter->get_next(res_chunk.get()));
    res_chunk->reset();
}

// Regression test for an out-of-bounds read in `SegmentIterator::_switch_context`.
//
// Shape of the crash seen in production (4.0.12, SIGSEGV @0x0 with the PC in
// `_switch_context`): a string column carries a global dictionary that cannot be
// mapped onto the segment's local dictionary (the pages are not all dict-encoded),
// so `_has_force_dict_encode` is set and the final-chunk schema is rebuilt from
// `_encoded_schema`. That rebuild walks every field of `_encoded_schema` while
// indexing `output_schema()` with a cursor that is never bounds-checked. As soon as
// the LAST output field has been matched, every remaining encoded field reads
// `output_schema().field(num_output_fields)` -- one past the end of the output
// schema's field vector. `Schema::field()` only DCHECKs the index, so a RELEASE
// binary dereferences whatever the read returns; a zeroed slot yields a null
// FieldPtr and `->id()` faults at address 0.
//
// The trailing column here (`c2`) is predicate-only, i.e. exactly what
// filter_unused_columns prunes from the output on a query like
// `SELECT c0, c1 FROM t WHERE c2 >= '...'`.
TEST_F(SegmentIteratorTest, TestForceGlobalDictEncodeWithTrailingUnusedColumn) {
    // Two values big enough to overflow the dict page builder, so the column ends up
    // with no usable local dictionary while a global dictionary still exists for it.
    const int slice_num = 2;
    const int overflow_sz = 1024 * 1024 + 10; // 1M
    std::vector<std::string> values;
    for (int i = 0; i < slice_num; ++i) {
        std::string bigstr;
        bigstr.reserve(overflow_sz);
        for (int j = 0; j < overflow_sz; ++j) {
            bigstr.push_back(j);
        }
        bigstr.push_back(i);
        values.emplace_back(std::move(bigstr));
    }
    std::sort(values.begin(), values.end());

    std::vector<Slice> data_strs;
    for (const auto& data : values) {
        data_strs.emplace_back(data);
    }

    using namespace starrocks::test;

    std::string file_name = kSegmentDir + "/force_encode_trailing_unused_column";
    ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));
    TabletSchemaBuilder builder;
    std::shared_ptr<TabletSchema> tablet_schema = builder.create(1, false, TYPE_INT, true)
                                                          .create(2, false, TYPE_VARCHAR)
                                                          .create(3, false, TYPE_VARCHAR)
                                                          .set_length(overflow_sz + 10)
                                                          .build();

    SegmentWriterOptions opts;
    opts.num_rows_per_block = 1024;
    SegmentWriter writer(std::move(wfile), 0, tablet_schema, opts);

    const int32_t chunk_size = config::vector_chunk_size;
    const size_t num_rows = slice_num;

    std::vector<std::string> small_values{"aaa", "bbb"};
    auto i32_provider = [](int32_t i) { return i; };
    auto small_slice_provider = [&small_values](int32_t i) { return Slice(small_values[i % small_values.size()]); };
    auto big_slice_provider = [&data_strs](int32_t i) { return data_strs[i % data_strs.size()]; };

    TabletDataBuilder segment_data_builder(writer, tablet_schema, chunk_size, num_rows);
    ASSERT_OK(segment_data_builder.append(0, i32_provider));
    ASSERT_OK(segment_data_builder.append(1, small_slice_provider));
    ASSERT_OK(segment_data_builder.append(2, big_slice_provider));
    ASSERT_OK(segment_data_builder.finalize_footer());

    auto segment = *Segment::open(_fs, FileInfo{file_name}, 0, tablet_schema);
    ASSERT_EQ(segment->num_rows(), num_rows);

    OlapReaderStatistics stats;

    // The trailing column must have no local dictionary, otherwise the global dict is
    // applied directly and `_has_force_dict_encode` stays false.
    ColumnIteratorOptions iter_opts;
    ASSIGN_OR_ABORT(auto read_file, _fs->new_random_access_file(segment->file_name()));
    iter_opts.stats = &stats;
    iter_opts.use_page_cache = false;
    iter_opts.read_file = read_file.get();
    iter_opts.check_dict_encoding = true;
    iter_opts.reader_type = READER_QUERY;
    ASSIGN_OR_ABORT(auto scalar_iter, segment->new_column_iterator(tablet_schema->column(2), nullptr));
    ASSERT_OK(scalar_iter->init(iter_opts));
    ASSERT_FALSE(scalar_iter->all_page_dict_encoded());

    VecSchemaBuilder schema_builder;
    schema_builder.add(0, "c0", TYPE_INT).add(1, "c1", TYPE_VARCHAR).add(2, "c2", TYPE_VARCHAR);
    auto vec_schema = schema_builder.build();

    SegmentReadOptions seg_opts;
    seg_opts.fs = _fs;
    seg_opts.stats = &stats;
    seg_opts.tablet_schema = tablet_schema;

    ColumnIdToGlobalDictMap dict_map;
    GlobalDictMap g_dict;
    for (int i = 0; i < slice_num; ++i) {
        g_dict[Slice(values[i])] = i;
    }
    dict_map[2] = &g_dict;
    seg_opts.global_dictmaps = &dict_map;

    // Every scanned column carries a pushed-down predicate. That keeps `new_segment_iterator()` on
    // the branch that hands the schema to the iterator AS IS -- with fewer predicate columns than
    // fields it would instead `reorder_schema()` the predicate columns to the front and wrap the
    // iterator in a projection, which moves the unused column away from the tail and hides the bug.
    std::unique_ptr<ColumnPredicate> pred_c0(new_column_ge_predicate(get_type_info(TYPE_INT), 0, "0"));
    std::unique_ptr<ColumnPredicate> pred_c1(new_column_ge_predicate(get_type_info(TYPE_VARCHAR), 1, "a"));
    std::unique_ptr<ColumnPredicate> pred_c2(
            new_column_ge_predicate(get_type_info(TYPE_VARCHAR), 2, values[0].c_str()));
    PredicateAndNode pred_root;
    pred_root.add_child(PredicateColumnNode{pred_c0.get()});
    pred_root.add_child(PredicateColumnNode{pred_c1.get()});
    pred_root.add_child(PredicateColumnNode{pred_c2.get()});
    seg_opts.pred_tree = PredicateTree::create(std::move(pred_root));

    auto chunk_iter = new_segment_iterator(segment, vec_schema, seg_opts);
    ASSERT_OK(chunk_iter->init_encoded_schema(dict_map));
    // c2 is used by the pushed-down predicate only -- pruned from the output, and it is
    // the last field of the schema.
    std::unordered_set<uint32_t> unused_output_column_ids{2};
    ASSERT_OK(chunk_iter->init_output_schema(unused_output_column_ids));
    ASSERT_EQ(2, chunk_iter->output_schema().num_fields());

    auto res_chunk = ChunkHelper::new_chunk(chunk_iter->output_schema(), chunk_size);
    ASSERT_OK(chunk_iter->get_next(res_chunk.get()));

    ASSERT_EQ(2, res_chunk->num_columns());
    ASSERT_EQ(num_rows, res_chunk->num_rows());
    const auto& c0 = res_chunk->get_column_by_index(0);
    const auto& c1 = res_chunk->get_column_by_index(1);
    for (size_t i = 0; i < num_rows; ++i) {
        EXPECT_EQ(static_cast<int32_t>(i), c0->get(i).get_int32());
        EXPECT_EQ(small_values[i % small_values.size()], c1->get(i).get_slice().to_string());
    }
    res_chunk->reset();
}

TEST_F(SegmentIteratorTest, CancelDuringFilteredRefill) {
    using namespace starrocks::test;

    // Cancel *inside* get_next, after the first real read of the filtered tail. A check only at
    // the entry to get_next cannot see this request until the entire tail has been consumed.
    class CancelOnReject final : public ColumnPredicate {
    public:
        CancelOnReject() : ColumnPredicate(get_type_info(TYPE_INT), 1) {}

        Status evaluate(const Column* col, uint8_t* selection, uint16_t from, uint16_t to) const override {
            const auto& values = down_cast<const Int32Column*>(col)->get_data();
            for (auto i = from; i < to; ++i) {
                selection[i] = values[i] == 1;
            }
            if (from < to && !selection[from]) {
                cancelled.store(true, std::memory_order_release);
            }
            return Status::OK();
        }
        Status evaluate_and(const Column*, uint8_t*, uint16_t, uint16_t) const override {
            return Status::NotSupported("single predicate only");
        }
        Status evaluate_or(const Column*, uint8_t*, uint16_t, uint16_t) const override {
            return Status::NotSupported("single predicate only");
        }
        bool can_vectorized() const override { return true; }
        PredicateType type() const override { return PredicateType::kEQ; }
        Status convert_to(const ColumnPredicate**, const TypeInfoPtr&, ObjectPool*) const override {
            return Status::NotSupported("no conversion needed");
        }

        mutable std::atomic<bool> cancelled{false};
    };

    constexpr int kBatch = 32;
    constexpr int kRows = 8 * kBatch;
    TabletSchemaBuilder builder;
    std::shared_ptr<TabletSchema> schema = builder.create(1, false, TYPE_INT, true).create(2, false, TYPE_INT).build();
    auto data = ChunkHelper::new_chunk(ChunkHelper::convert_schema(schema), kRows);
    for (int32_t i = 0; i < kRows; ++i) {
        data->get_column_by_index(0)->as_mutable_ptr()->append_datum(Datum(i));
        data->get_column_by_index(1)->as_mutable_ptr()->append_datum(Datum(int32_t{i < kBatch ? 1 : 0}));
    }
    const auto file_name = kSegmentDir + "/cancel_filtered_tail";
    ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));
    SegmentWriterOptions writer_opts;
    writer_opts.num_rows_per_block = kBatch;
    SegmentWriter writer(std::move(wfile), 0, schema, writer_opts);
    ASSERT_OK(writer.init());
    ASSERT_OK(writer.append_chunk(*data));
    uint64_t file_size = 0;
    uint64_t index_size = 0;
    uint64_t footer_position = 0;
    ASSERT_OK(writer.finalize(&file_size, &index_size, &footer_position));
    ASSIGN_OR_ABORT(auto segment, Segment::open(_fs, FileInfo{file_name}, 0, schema));
    ASSERT_EQ(kRows, segment->num_rows());

    // Let the iterator initialize and deliver one full batch. The rest of the segment matches nothing.
    auto old_ratio = config::late_materialization_ratio;
    auto old_threshold = config::predicate_sampling_trigger_selectivity_threshold;
    DeferOp restore([&] {
        config::late_materialization_ratio = old_ratio;
        config::predicate_sampling_trigger_selectivity_threshold = old_threshold;
    });
    // Disable adaptive sampling so the first batch is the same size in both modes.
    config::predicate_sampling_trigger_selectivity_threshold = 1.0;
    for (int mode : {0, 1, 2}) {
        SCOPED_TRACE(mode);
        const bool cancel = mode != 0;
        const bool late = mode == 2;
        config::late_materialization_ratio = late ? 1000 : 0;
        CancelOnReject pred;
        PredicateAndNode root;
        root.add_child(PredicateColumnNode{&pred});
        OlapReaderStatistics stats;
        SegmentReadOptions opts;
        opts.fs = _fs;
        opts.tablet_schema = schema;
        opts.stats = &stats;
        opts.chunk_size = kBatch;
        opts.enable_predicate_col_late_materialize = late;
        opts.is_cancelled = cancel ? &pred.cancelled : nullptr;
        opts.pred_tree = PredicateTree::create(std::move(root));
        auto iter = new_segment_iterator(segment, ChunkHelper::convert_schema(schema), opts);
        DeferOp close([&] { iter->close(); });
        ASSERT_OK(iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS));
        ASSERT_OK(iter->init_output_schema({}));
        auto result = ChunkHelper::new_chunk(iter->output_schema(), kBatch);
        ASSERT_OK(iter->get_next(result.get()));
        ASSERT_EQ(kBatch, result->num_rows());
        ASSERT_EQ(kBatch, stats.raw_rows_read);

        result->reset();
        ASSERT_FALSE(pred.cancelled.load());
        auto status = iter->get_next(result.get());
        ASSERT_TRUE(pred.cancelled.load());
        EXPECT_TRUE(cancel ? status.is_cancelled() : status.is_end_of_file()) << status;
        EXPECT_EQ(cancel ? 2 * kBatch : kRows, stats.raw_rows_read);
    }
}

// Verify predicate late materialization keeps non-predicate columns correct.
TEST_F(SegmentIteratorTest, TestPredicateLateMaterializationMaterializesRestColumns) {
    using namespace starrocks::test;

    // Force late materialization always on for determinism.
    auto prev_ratio = config::late_materialization_ratio;
    config::late_materialization_ratio = 1000;
    DeferOp reset_ratio([&]() { config::late_materialization_ratio = prev_ratio; });

    std::string file_name = kSegmentDir + "/predicate_late_materialize_all";
    ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));

    TabletSchemaBuilder builder;
    std::shared_ptr<TabletSchema> tablet_schema = builder.create(1, false, TYPE_INT, true)
                                                          .create(2, false, TYPE_INT, false)
                                                          .create(3, false, TYPE_INT, false)
                                                          .build();

    SegmentWriterOptions opts;
    opts.num_rows_per_block = 32;
    SegmentWriter writer(std::move(wfile), 0, tablet_schema, opts);

    const int32_t chunk_size = 64;
    const size_t num_rows = 50;

    auto c0_provider = [](int32_t i) { return i; };
    auto c1_provider = [](int32_t i) { return i % 10; };   // predicate column
    auto c2_provider = [](int32_t i) { return 1000 + i; }; // late materialized column

    TabletDataBuilder data_builder(writer, tablet_schema, chunk_size, num_rows);
    ASSERT_OK(data_builder.append(0, c0_provider));
    ASSERT_OK(data_builder.append(1, c1_provider));
    ASSERT_OK(data_builder.append(2, c2_provider));
    ASSERT_OK(data_builder.finalize_footer());

    auto segment = *Segment::open(_fs, FileInfo{file_name}, 0, tablet_schema);
    ASSERT_EQ(segment->num_rows(), num_rows);

    VecSchemaBuilder schema_builder;
    // ids must be ordinal, keep contiguous from 0
    schema_builder.add(0, "c0", TYPE_INT).add(1, "c1", TYPE_INT).add(2, "c2", TYPE_INT);
    auto vec_schema = schema_builder.build();

    std::unique_ptr<ColumnPredicate> predicate(new_column_eq_predicate(get_type_info(TYPE_INT), 1, "5"));
    PredicateAndNode pred_root;
    pred_root.add_child(PredicateColumnNode{predicate.get()});

    SegmentReadOptions seg_opts;
    OlapReaderStatistics stats;
    seg_opts.fs = _fs;
    seg_opts.stats = &stats;
    seg_opts.tablet_schema = tablet_schema;
    seg_opts.enable_predicate_col_late_materialize = true;
    seg_opts.pred_tree = PredicateTree::create(std::move(pred_root));

    auto chunk_iter = new_segment_iterator(segment, vec_schema, seg_opts);
    ASSERT_OK(chunk_iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS));
    ASSERT_OK(chunk_iter->init_output_schema(std::unordered_set<uint32_t>()));

    auto res_chunk = ChunkHelper::new_chunk(chunk_iter->output_schema(), config::vector_chunk_size);
    ASSERT_OK(chunk_iter->get_next(res_chunk.get()));
    ASSERT_EQ(res_chunk->num_rows(), 5); // rows where c1 == 5

    auto c0_col = ColumnHelper::cast_to_raw<TYPE_INT>(res_chunk->get_column_by_index(0));
    auto c1_col = ColumnHelper::cast_to_raw<TYPE_INT>(res_chunk->get_column_by_index(1));
    auto c2_col = ColumnHelper::cast_to_raw<TYPE_INT>(res_chunk->get_column_by_index(2));
    for (size_t i = 0; i < res_chunk->num_rows(); ++i) {
        ASSERT_EQ(c1_col->get_data()[i], 5);
        ASSERT_EQ(c2_col->get_data()[i] - c0_col->get_data()[i], 1000);
    }

    res_chunk->reset();
    ASSERT_TRUE(chunk_iter->get_next(res_chunk.get()).is_end_of_file());
}

// Verify `_only_output_one_predicate_col_with_filter_push_down` fast path.
TEST_F(SegmentIteratorTest, TestPredicateLateMaterializationSingleColumnPushdown) {
    using namespace starrocks::test;

    std::string file_name = kSegmentDir + "/predicate_late_materialize_pushdown";
    ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));

    TabletSchemaBuilder builder;
    std::shared_ptr<TabletSchema> tablet_schema = builder.create(1, false, TYPE_VARCHAR, true).set_length(16).build();

    SegmentWriterOptions opts;
    opts.num_rows_per_block = 32;
    SegmentWriter writer(std::move(wfile), 0, tablet_schema, opts);

    const int32_t chunk_size = 64;
    const size_t num_rows = 100;
    std::string keep = "keep";
    std::string drop = "drop";
    auto val_provider = [&](int32_t i) { return Slice(i < 50 ? keep : drop); };

    TabletDataBuilder data_builder(writer, tablet_schema, chunk_size, num_rows);
    ASSERT_OK(data_builder.append(0, val_provider));
    ASSERT_OK(data_builder.finalize_footer());

    auto segment = *Segment::open(_fs, FileInfo{file_name}, 0, tablet_schema);
    ASSERT_EQ(segment->num_rows(), num_rows);

    VecSchemaBuilder schema_builder;
    schema_builder.add(0, "c0", TYPE_VARCHAR);
    auto vec_schema = schema_builder.build();

    std::unique_ptr<ColumnPredicate> predicate(new_column_eq_predicate(get_type_info(TYPE_VARCHAR), 0, keep.c_str()));
    PredicateAndNode pred_root;
    pred_root.add_child(PredicateColumnNode{predicate.get()});

    SegmentReadOptions seg_opts;
    OlapReaderStatistics stats;
    seg_opts.fs = _fs;
    seg_opts.stats = &stats;
    seg_opts.tablet_schema = tablet_schema;
    seg_opts.enable_predicate_col_late_materialize = true;
    seg_opts.pred_tree = PredicateTree::create(std::move(pred_root));

    auto chunk_iter = new_segment_iterator(segment, vec_schema, seg_opts);
    ASSERT_OK(chunk_iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS));
    ASSERT_OK(chunk_iter->init_output_schema(std::unordered_set<uint32_t>()));

    auto res_chunk = ChunkHelper::new_chunk(chunk_iter->output_schema(), config::vector_chunk_size);
    size_t total = 0;
    while (true) {
        res_chunk->reset();
        auto st = chunk_iter->get_next(res_chunk.get());
        if (st.is_end_of_file()) break;
        ASSERT_OK(st);
        total += res_chunk->num_rows();
        auto col = ColumnHelper::cast_to_raw<TYPE_VARCHAR>(res_chunk->get_column_by_index(0));
        for (size_t i = 0; i < res_chunk->num_rows(); ++i) {
            ASSERT_EQ(col->get_slice(i), Slice(keep));
        }
    }
    ASSERT_EQ(total, 50);
    ASSERT_GE(stats.rows_vec_cond_filtered, 50);
}

// NOLINTNEXTLINE
TEST_F(SegmentIteratorTest, TestGlobalDictNotSuperSet) {
    using namespace starrocks::test;

    std::string file_name = kSegmentDir + "/low_card_cols";
    ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));
    SegmentWriterOptions opts;
    opts.num_rows_per_block = 10;
    TabletSchemaBuilder builder;
    std::shared_ptr<TabletSchema> tablet_schema =
            builder.create(1, false, TYPE_INT, true).create(2, false, TYPE_VARCHAR).build();
    SegmentWriter writer(std::move(wfile), 0, tablet_schema, opts);

    const int32_t chunk_size = config::vector_chunk_size;
    const size_t num_rows = 10000;

    const int slice_num = 64;
    std::string prefix = "lowcard-";
    std::vector<std::string> values;
    for (int i = 0; i < slice_num; ++i) {
        values.push_back(prefix + std::to_string(i));
    }

    std::sort(values.begin(), values.end());

    std::vector<Slice> data_strs;
    for (const auto& data : values) {
        data_strs.emplace_back(data);
    }

    auto i32_provider = [](int32_t i) { return i; };
    auto slice_provider = [&data_strs](int32_t i) { return data_strs[i % data_strs.size()]; };

    // tablet data builder
    TabletDataBuilder segment_data_builder(writer, tablet_schema, chunk_size, num_rows);
    ASSERT_OK(segment_data_builder.append(0, i32_provider));
    ASSERT_OK(segment_data_builder.append(1, slice_provider));
    ASSERT_OK(segment_data_builder.finalize_footer());

    auto segment = *Segment::open(_fs, FileInfo{file_name}, 0, tablet_schema);
    ASSERT_EQ(segment->num_rows(), num_rows);

    SegmentReadOptions seg_options;
    OlapReaderStatistics stats;
    seg_options.fs = _fs;
    seg_options.stats = &stats;

    VecSchemaBuilder schema_builder;
    schema_builder.add(0, "c0", TYPE_INT).add(1, "c1", TYPE_VARCHAR);
    auto vec_schema = schema_builder.build();

    ObjectPool pool;
    SegmentReadOptions seg_opts;
    seg_opts.fs = _fs;
    seg_opts.stats = &stats;

    auto* con = pool.add(new ConjunctivePredicates());
    auto type_varchar = get_type_info(TYPE_VARCHAR);
    con->add(pool.add(new_column_ge_predicate(type_varchar, 1, Slice(values[8]))));
    seg_opts.delete_predicates.add(*con);

    ColumnIdToGlobalDictMap dict_map;
    GlobalDictMap g_dict;
    for (int i = 0; i < 8; ++i) {
        g_dict[Slice(values[i])] = i;
    }
    dict_map[1] = &g_dict;

    seg_opts.global_dictmaps = &dict_map;

    auto chunk_iter = new_segment_iterator(segment, vec_schema, seg_opts);
    ASSERT_OK(chunk_iter->init_encoded_schema(dict_map));
    ASSERT_OK(chunk_iter->init_output_schema(std::unordered_set<uint32_t>()));

    auto res_chunk = ChunkHelper::new_chunk(chunk_iter->output_schema(), chunk_size);

    ASSERT_OK(chunk_iter->get_next(res_chunk.get()));
    res_chunk->reset();
    ASSERT_OK(chunk_iter->get_next(res_chunk.get()));
    res_chunk->reset();
    ASSERT_OK(chunk_iter->get_next(res_chunk.get()));
    res_chunk->reset();
}

// NOLINTNEXTLINE
TEST_F(SegmentIteratorTest, TestGlobalDictNoLocalDict) {
    // prepare dict data
    const int slice_num = 2;
    std::vector<std::string> values;
    const int overflow_sz = 1024 * 1024 + 10; // 1M
    for (int i = 0; i < slice_num; ++i) {
        std::string bigstr;
        bigstr.reserve(overflow_sz);
        for (int j = 0; j < overflow_sz; ++j) {
            bigstr.push_back(j);
        }
        bigstr.push_back(i);
        values.emplace_back(bigstr);
    }

    std::sort(values.begin(), values.end());

    std::vector<Slice> data_strs;
    for (const auto& data : values) {
        data_strs.emplace_back(data);
    }

    using namespace starrocks::test;

    std::string file_name = kSegmentDir + "/no_dict";
    ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));
    TabletSchemaBuilder builder;
    std::shared_ptr<TabletSchema> tablet_schema = builder.create(1, false, TYPE_INT, true)
                                                          .create(2, false, TYPE_VARCHAR)
                                                          .set_length(overflow_sz + 10)
                                                          .build();

    SegmentWriterOptions opts;
    opts.num_rows_per_block = 1024;
    SegmentWriter writer(std::move(wfile), 0, tablet_schema, opts);

    int32_t chunk_size = config::vector_chunk_size;
    size_t num_rows = slice_num;

    auto i32_provider = [](int32_t i) { return i; };
    auto slice_provider = [&data_strs](int32_t i) { return data_strs[i % data_strs.size()]; };

    // tablet data builder
    TabletDataBuilder segment_data_builder(writer, tablet_schema, chunk_size, num_rows);
    ASSERT_OK(segment_data_builder.append(0, i32_provider));
    ASSERT_OK(segment_data_builder.append(1, slice_provider));
    ASSERT_OK(segment_data_builder.finalize_footer());

    auto segment = *Segment::open(_fs, FileInfo{file_name}, 0, tablet_schema);
    ASSERT_EQ(segment->num_rows(), num_rows);

    SegmentReadOptions seg_options;
    OlapReaderStatistics stats;
    seg_options.fs = _fs;
    seg_options.stats = &stats;

    ColumnIteratorOptions iter_opts;
    ASSIGN_OR_ABORT(auto read_file, _fs->new_random_access_file(segment->file_name()));
    iter_opts.stats = &stats;
    iter_opts.use_page_cache = false;
    iter_opts.read_file = read_file.get();
    iter_opts.check_dict_encoding = true;
    iter_opts.reader_type = READER_QUERY;
    ASSIGN_OR_ABORT(auto scalar_iter, segment->new_column_iterator(tablet_schema->column(1), nullptr));
    ASSERT_OK(scalar_iter->init(iter_opts));
    ASSERT_FALSE(scalar_iter->all_page_dict_encoded());

    VecSchemaBuilder schema_builder;
    schema_builder.add(0, "c0", TYPE_INT).add(1, "c1", TYPE_VARCHAR);
    auto vec_schema = schema_builder.build();

    ObjectPool pool;
    SegmentReadOptions seg_opts;
    seg_opts.fs = _fs;
    seg_opts.stats = &stats;

    ColumnIdToGlobalDictMap dict_map;
    GlobalDictMap g_dict;
    for (int i = 0; i < slice_num; ++i) {
        g_dict[Slice(values[i])] = i;
    }
    dict_map[1] = &g_dict;

    seg_opts.global_dictmaps = &dict_map;

    auto chunk_iter = new_segment_iterator(segment, vec_schema, seg_opts);
    ASSERT_TRUE(chunk_iter->init_encoded_schema(dict_map).ok());
    ASSERT_OK(chunk_iter->init_output_schema(std::unordered_set<uint32_t>()));

    auto res_chunk = ChunkHelper::new_chunk(chunk_iter->output_schema(), chunk_size);

    ASSERT_OK(chunk_iter->get_next(res_chunk.get()));
    res_chunk->reset();
}

TEST_F(SegmentIteratorTest, testBasicColumnHashIsCongruentFilter) {
    const int slice_num = 6;
    std::vector<std::string> values;
    const int overflow_sz = 32;
    for (int i = 0; i < slice_num; ++i) {
        std::string bigstr;
        bigstr.reserve(overflow_sz);
        for (int j = 0; j < overflow_sz; ++j) {
            bigstr.push_back(j);
        }
        bigstr.push_back(i);
        values.emplace_back(std::move(bigstr));
    }

    std::sort(values.begin(), values.end());

    std::vector<Slice> data_strs;
    for (const auto& data : values) {
        data_strs.emplace_back(data);
    }

    using namespace starrocks::test;

    std::string file_name = kSegmentDir + "/basic_column_hash_is_congruent_filter";
    ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));
    TabletSchemaBuilder builder;
    std::shared_ptr<TabletSchema> tablet_schema = builder.create(1, false, TYPE_VARCHAR, true)
                                                          .set_length(2048)
                                                          .create(2, false, TYPE_VARCHAR, false)
                                                          .set_length(2048)
                                                          .build();
    SegmentWriterOptions opts;
    opts.num_rows_per_block = 1024;
    SegmentWriter writer(std::move(wfile), 0, tablet_schema, opts);

    int32_t chunk_size = config::vector_chunk_size;
    size_t num_rows = slice_num;

    auto slice_provider = [&data_strs](int32_t i) { return data_strs[i % data_strs.size()]; };

    // tablet data builder
    TabletDataBuilder segment_data_builder(writer, tablet_schema, chunk_size, num_rows);
    ASSERT_OK(segment_data_builder.append(0, slice_provider));
    ASSERT_OK(segment_data_builder.append(1, slice_provider));
    ASSERT_OK(segment_data_builder.finalize_footer());

    auto segment = *Segment::open(_fs, FileInfo{file_name}, 0, tablet_schema);
    ASSERT_EQ(segment->num_rows(), num_rows);

    SegmentReadOptions seg_options;
    OlapReaderStatistics stats;
    seg_options.fs = _fs;
    seg_options.stats = &stats;

    ColumnIdToGlobalDictMap dict_map;
    GlobalDictMap g_dict;
    for (int i = 0; i < slice_num; ++i) {
        g_dict[Slice(values[i])] = i;
    }
    dict_map[1] = &g_dict;
    seg_options.global_dictmaps = &dict_map;

    VecSchemaBuilder schema_builder;
    schema_builder.add(0, "c0", TYPE_VARCHAR).add(1, "c1", TYPE_VARCHAR);
    auto vec_schema = schema_builder.build();

    auto chunk_iter = new_segment_iterator(segment, vec_schema, seg_options);
    int num_columns = 2;
    ASSERT_OK(chunk_iter->init_output_schema(std::unordered_set<uint32_t>()));

    auto res_chunk = ChunkHelper::new_chunk(chunk_iter->output_schema(), chunk_size);
    ASSERT_OK(chunk_iter->get_next(res_chunk.get()));
    ASSERT_TRUE(res_chunk->num_rows() == 6);
    ASSERT_TRUE(res_chunk->num_columns() == num_columns);
}

// Test CHAR column storage with VARCHAR predicate zone map filtering after fast schema evolution
TEST_F(SegmentIteratorTest, testCharToVarcharZoneMapFilter) {
    // Create tablet schema with CHAR column
    std::shared_ptr<TabletSchema> tablet_schema = test::TabletSchemaBuilder()
                                                          .create(0, false, TYPE_INT, true)  // Primary key column
                                                          .create(1, false, TYPE_CHAR, true) // CHAR column
                                                          .build();

    // Create test data with CHAR values
    std::vector<std::string> char_values = {"abc", "def", "ghi", "jkl"};

    // Build segment using TabletDataBuilder pattern
    std::string file_name = kSegmentDir + "/char_to_varchar_zone_map_test";
    ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));
    SegmentWriterOptions opts;
    opts.num_rows_per_block = 2; // Expect two data blocks
    SegmentWriter writer(std::move(wfile), 0, tablet_schema, opts);

    // Write all key columns together first
    std::vector<uint32_t> key_column_indexes{0, 1};
    ASSERT_OK(writer.init(key_column_indexes, true));

    auto schema = ChunkHelper::convert_schema(tablet_schema, key_column_indexes);
    auto chunk = ChunkHelper::new_chunk(schema, 1024);

    // Add data rows - create providers for each column
    auto int_provider = [](int32_t i) { return Datum(i); };
    auto char_provider = [&char_values](int32_t i) { return Datum(Slice(char_values[i])); };

    // Fill the chunk with data
    chunk->reset();
    auto cols = chunk->columns();
    for (int i = 0; i < 4; ++i) {
        cols[0]->as_mutable_ptr()->append_datum(int_provider(i));
        cols[1]->as_mutable_ptr()->append_datum(char_provider(i));
    }
    ASSERT_OK(writer.append_chunk(*chunk));

    uint64_t index_size = 0;
    ASSERT_OK(writer.finalize_columns(&index_size));

    uint64_t file_size = 0;
    ASSERT_OK(writer.finalize_footer(&file_size));

    auto segment = *Segment::open(_fs, FileInfo{file_name}, 0, tablet_schema);
    ASSERT_EQ(segment->num_rows(), 4);

    // Create VARCHAR query schema
    test::VecSchemaBuilder schema_builder;
    schema_builder.add(0, "c0", TYPE_INT).add(1, "c1", TYPE_VARCHAR);
    auto vec_schema = schema_builder.build();

    // Create TabletSchema for query with VARCHAR column (schema evolution from CHAR to VARCHAR)
    test::TabletSchemaBuilder query_schema_builder;
    std::shared_ptr<TabletSchema> query_tablet_schema =
            query_schema_builder.create(0, false, TYPE_INT, true).create(1, false, TYPE_VARCHAR, true).build();

    // Test 1: VARCHAR predicate that should match CHAR data
    {
        SegmentReadOptions seg_opts;
        seg_opts.fs = _fs;
        OlapReaderStatistics stats;
        seg_opts.stats = &stats;
        seg_opts.tablet_schema = query_tablet_schema;

        ObjectPool pool;
        auto type_varchar = get_type_info(TYPE_VARCHAR);
        auto predicate = pool.add(new_column_eq_predicate(type_varchar, 1, "abc"));
        PredicateAndNode pred_root;
        pred_root.add_child(PredicateColumnNode{predicate});
        seg_opts.pred_tree = PredicateTree::create(std::move(pred_root));

        // Set up zone map predicate tree for zone map filtering
        ASSERT_OK(ZonemapPredicatesRewriter::rewrite_predicate_tree(&pool, seg_opts.pred_tree,
                                                                    seg_opts.pred_tree_for_zone_map));

        auto chunk_iter_res = segment->new_iterator(vec_schema, seg_opts);
        ASSERT_OK(chunk_iter_res.status());
        const auto& chunk_iter = chunk_iter_res.value();
        ASSERT_OK(chunk_iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS));

        auto res_chunk = ChunkHelper::new_chunk(chunk_iter->schema(), 1024);
        ASSERT_OK(chunk_iter->get_next(res_chunk.get()));

        // Should return exactly one row: c0=0, c1="abc"
        ASSERT_EQ(res_chunk->num_rows(), 1);
        auto int_col = ColumnHelper::cast_to_raw<TYPE_INT>(res_chunk->get_column_by_index(0));
        auto varchar_col = ColumnHelper::cast_to_raw<TYPE_VARCHAR>(res_chunk->get_column_by_index(1));
        ASSERT_EQ(int_col->get_data()[0], 0);
        ASSERT_EQ(varchar_col->get_slice(0), Slice("abc"));

        // Should be no more data
        res_chunk->reset();
        ASSERT_TRUE(chunk_iter->get_next(res_chunk.get()).is_end_of_file());
        ASSERT_EQ(0, stats.segment_stats_filtered);
        ASSERT_EQ(0, stats.rows_stats_filtered);
    }

    // Test 2: VARCHAR predicate that should not match any CHAR data which is filtered by segment-level zonemap index
    {
        SegmentReadOptions seg_opts;
        seg_opts.fs = _fs;
        OlapReaderStatistics stats;
        seg_opts.stats = &stats;
        seg_opts.tablet_schema = query_tablet_schema;

        ObjectPool pool;
        auto type_varchar = get_type_info(TYPE_VARCHAR);
        auto predicate = pool.add(new_column_eq_predicate(type_varchar, 1, "xyz"));
        PredicateAndNode pred_root;
        pred_root.add_child(PredicateColumnNode{predicate});
        seg_opts.pred_tree = PredicateTree::create(std::move(pred_root));

        // Set up zone map predicate tree for zone map filtering
        ASSERT_OK(ZonemapPredicatesRewriter::rewrite_predicate_tree(&pool, seg_opts.pred_tree,
                                                                    seg_opts.pred_tree_for_zone_map));

        auto chunk_iter_res = segment->new_iterator(vec_schema, seg_opts);
        ASSERT_TRUE(chunk_iter_res.status().is_end_of_file());
        ASSERT_EQ(4, stats.segment_stats_filtered);
        ASSERT_EQ(0, stats.rows_stats_filtered);
    }

    // Test 3: VARCHAR predicate that should not match any CHAR data which is filtered by page-level zonemap
    {
        SegmentReadOptions seg_opts;
        seg_opts.fs = _fs;
        OlapReaderStatistics stats;
        seg_opts.stats = &stats;
        seg_opts.tablet_schema = query_tablet_schema;

        ObjectPool pool;
        auto type_varchar = get_type_info(TYPE_VARCHAR);
        auto predicate = pool.add(new_column_eq_predicate(type_varchar, 1, "aa"));
        PredicateAndNode pred_root;
        pred_root.add_child(PredicateColumnNode{predicate});
        seg_opts.pred_tree = PredicateTree::create(std::move(pred_root));

        // Set up zone map predicate tree for zone map filtering
        ASSERT_OK(ZonemapPredicatesRewriter::rewrite_predicate_tree(&pool, seg_opts.pred_tree,
                                                                    seg_opts.pred_tree_for_zone_map));

        config::enable_index_segment_level_zonemap_filter = false;
        DeferOp op([&]() { config::enable_index_segment_level_zonemap_filter = true; });
        auto chunk_iter_res = segment->new_iterator(vec_schema, seg_opts);
        ASSERT_OK(chunk_iter_res.status());
        const auto& chunk_iter = chunk_iter_res.value();
        ASSERT_OK(chunk_iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS));
        auto res_chunk = ChunkHelper::new_chunk(chunk_iter->schema(), 1024);
        auto status = chunk_iter->get_next(res_chunk.get());
        ASSERT_TRUE(status.is_end_of_file());
        ASSERT_EQ(res_chunk->num_rows(), 0);
        ASSERT_EQ(0, stats.segment_stats_filtered);
        ASSERT_EQ(4, stats.rows_stats_filtered);
    }

    // Test 4: VARCHAR range predicate
    {
        SegmentReadOptions seg_opts;
        seg_opts.fs = _fs;
        OlapReaderStatistics stats;
        seg_opts.stats = &stats;
        seg_opts.tablet_schema = query_tablet_schema;

        ObjectPool pool;
        auto type_varchar = get_type_info(TYPE_VARCHAR);
        auto predicate1 = pool.add(new_column_ge_predicate(type_varchar, 1, "def"));
        auto predicate2 = pool.add(new_column_le_predicate(type_varchar, 1, "ghi"));
        PredicateAndNode pred_root;
        pred_root.add_child(PredicateColumnNode{predicate1});
        pred_root.add_child(PredicateColumnNode{predicate2});
        seg_opts.pred_tree = PredicateTree::create(std::move(pred_root));

        // Set up zone map predicate tree for zone map filtering
        ASSERT_OK(ZonemapPredicatesRewriter::rewrite_predicate_tree(&pool, seg_opts.pred_tree,
                                                                    seg_opts.pred_tree_for_zone_map));

        auto chunk_iter_res = segment->new_iterator(vec_schema, seg_opts);
        ASSERT_OK(chunk_iter_res.status());
        const auto& chunk_iter = chunk_iter_res.value();
        ASSERT_OK(chunk_iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS));

        auto res_chunk = ChunkHelper::new_chunk(chunk_iter->schema(), 1024);
        ASSERT_OK(chunk_iter->get_next(res_chunk.get()));

        // Should return two rows: c0=1,2 with c1="def","ghi"
        ASSERT_EQ(res_chunk->num_rows(), 2);
        auto int_col = down_cast<const Int32Column*>(res_chunk->get_column_raw_ptr_by_index(0));
        auto varchar_col = down_cast<const BinaryColumn*>(res_chunk->get_column_raw_ptr_by_index(1));
        ASSERT_EQ(int_col->get_data()[0], 1);
        ASSERT_EQ(int_col->get_data()[1], 2);
        ASSERT_EQ(varchar_col->get_slice(0), Slice("def"));
        ASSERT_EQ(varchar_col->get_slice(1), Slice("ghi"));
        ASSERT_EQ(0, stats.segment_stats_filtered);
        ASSERT_EQ(0, stats.rows_stats_filtered);
    }
}

// (c1 = 1 AND (c2 IN (1, 2))) OR (c1 = 2 AND c2 = 3), with bitmap indexes on c1 and c2. The inner OR fails the
// bitmap selectivity gate (2 of 10 c2 values) while both AND chains pass it, so the outer OR is used and the second
// chain is fully erased. The residual must still keep that chain, or row 3001 (c1 = 2, c2 = 3) is lost.
TEST_F(SegmentIteratorTest, BitmapIndexKeepsPartiallyErasedOr) {
    using namespace starrocks::test;

    std::shared_ptr<TabletSchema> tablet_schema = TabletSchemaBuilder()
                                                          .create(0, false, TYPE_INT, true)
                                                          .create(1, false, TYPE_INT, false)
                                                          .set_bitmap_index()
                                                          .create(2, false, TYPE_INT, false)
                                                          .set_bitmap_index()
                                                          .build();

    auto chunk = ChunkHelper::new_chunk(ChunkHelper::convert_schema(tablet_schema), 4096);
    auto append_row = [&](int32_t id, int32_t c1, int32_t c2) {
        chunk->get_column_by_index(0)->as_mutable_ptr()->append_datum(Datum(id));
        chunk->get_column_by_index(1)->as_mutable_ptr()->append_datum(Datum(c1));
        chunk->get_column_by_index(2)->as_mutable_ptr()->append_datum(Datum(c2));
    };
    for (int32_t i = 0; i < 3000; i++) {
        append_row(i, 1000 + i, i % 10);
    }
    append_row(3000, 1, 1);
    append_row(3001, 2, 3);
    append_row(3002, 1, 3);
    append_row(3003, 2, 1);

    const std::string file_name = kSegmentDir + "/bitmap_index_partially_erased_or";
    ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));
    SegmentWriterOptions writer_opts;
    writer_opts.num_rows_per_block = 1024;
    SegmentWriter writer(std::move(wfile), 0, tablet_schema, writer_opts);
    ASSERT_OK(writer.init());
    ASSERT_OK(writer.append_chunk(*chunk));
    uint64_t file_size = 0;
    uint64_t index_size = 0;
    uint64_t footer_position = 0;
    ASSERT_OK(writer.finalize(&file_size, &index_size, &footer_position));
    ASSIGN_OR_ABORT(auto segment, Segment::open(_fs, FileInfo{file_name}, 0, tablet_schema));

    auto vec_schema = VecSchemaBuilder().add(0, "c0", TYPE_INT).add(1, "c1", TYPE_INT).add(2, "c2", TYPE_INT).build();

    const auto type_int = get_type_info(TYPE_INT);
    std::unique_ptr<ColumnPredicate> c1_eq_1(new_column_eq_predicate(type_int, 1, "1"));
    std::unique_ptr<ColumnPredicate> c2_in_1_2(new_column_in_predicate(type_int, 2, {"1", "2"}));
    std::unique_ptr<ColumnPredicate> c1_eq_2(new_column_eq_predicate(type_int, 1, "2"));
    std::unique_ptr<ColumnPredicate> c2_eq_3(new_column_eq_predicate(type_int, 2, "3"));

    PredicateOrNode inner_or;
    inner_or.add_child(PredicateColumnNode{c2_in_1_2.get()});
    PredicateAndNode chain1;
    chain1.add_child(PredicateColumnNode{c1_eq_1.get()});
    chain1.add_child(std::move(inner_or));
    PredicateAndNode chain2;
    chain2.add_child(PredicateColumnNode{c1_eq_2.get()});
    chain2.add_child(PredicateColumnNode{c2_eq_3.get()});
    PredicateOrNode outer_or;
    outer_or.add_child(std::move(chain1));
    outer_or.add_child(std::move(chain2));
    PredicateAndNode pred_root;
    pred_root.add_child(std::move(outer_or));

    SegmentReadOptions seg_opts;
    OlapReaderStatistics stats;
    seg_opts.fs = _fs;
    seg_opts.stats = &stats;
    seg_opts.tablet_schema = tablet_schema;
    seg_opts.pred_tree = PredicateTree::create(std::move(pred_root));

    auto chunk_iter = new_segment_iterator(segment, vec_schema, seg_opts);
    ASSERT_OK(chunk_iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS));
    ASSERT_OK(chunk_iter->init_output_schema(std::unordered_set<uint32_t>()));

    std::vector<int32_t> ids;
    auto res_chunk = ChunkHelper::new_chunk(chunk_iter->output_schema(), config::vector_chunk_size);
    while (true) {
        res_chunk->reset();
        auto st = chunk_iter->get_next(res_chunk.get());
        if (st.is_end_of_file()) {
            break;
        }
        ASSERT_OK(st);
        auto id_col = ColumnHelper::cast_to_raw<TYPE_INT>(res_chunk->get_column_by_index(0));
        for (size_t i = 0; i < res_chunk->num_rows(); i++) {
            ids.push_back(id_col->get_data()[i]);
        }
    }

    ASSERT_EQ(3001, stats.rows_bitmap_index_filtered);
    ASSERT_EQ((std::vector<int32_t>{3000, 3001}), ids);
}

// A predicate looks a CHAR value up zero-padded to the column's length, in the dictionary and in the indexes. A partial
// update hands the writer values that it read back from a segment, which come without the padding: they must be found
// as well.
TEST_F(SegmentIteratorTest, CharValuesAppendedWithoutPaddingAreFound) {
    using namespace starrocks::test;

    // Use the bitmap index whatever its selectivity: it is otherwise skipped for a dictionary of a few values.
    const int16_t saved_ratio = config::bitmap_max_filter_ratio;
    const bool saved_check = config::enable_check_string_lengths;
    config::bitmap_max_filter_ratio = 1000;
    config::enable_check_string_lengths = true;
    DeferOp restore([&] {
        config::bitmap_max_filter_ratio = saved_ratio;
        config::enable_check_string_lengths = saved_check;
    });

    // Column 2 holds the same values as column 1 and has a bitmap index.
    std::shared_ptr<TabletSchema> tablet_schema = TabletSchemaBuilder()
                                                          .create(0, false, TYPE_INT, true)
                                                          .create(1, true, TYPE_CHAR)
                                                          .create(2, true, TYPE_CHAR)
                                                          .set_bitmap_index()
                                                          .build();
    const size_t length = tablet_schema->column(1).length();
    constexpr int32_t kRows = 10000;

    // The rows take |values| in turn. With |last_is_null| the last one is NULL, over the bytes of the value.
    auto make_chunk = [&](const std::vector<std::string>& values, bool last_is_null) {
        auto chunk = ChunkHelper::new_chunk(ChunkHelper::convert_schema(tablet_schema), kRows);
        for (int32_t i = 0; i < kRows; i++) {
            const size_t v = i % values.size();
            chunk->get_column_by_index(0)->as_mutable_ptr()->append_datum(Datum(i));
            for (size_t c : {1, 2}) {
                auto column = chunk->get_column_by_index(c)->as_mutable_ptr();
                column->append_datum(Datum(Slice(values[v])));
                if (last_is_null && v + 1 == values.size()) {
                    EXPECT_TRUE(column->set_null(i));
                }
            }
        }
        return chunk;
    };

    auto vec_schema = VecSchemaBuilder()
                              .add(0, "c0", TYPE_INT)
                              .add(1, "c1", TYPE_CHAR, true)
                              .add(2, "c2", TYPE_CHAR, true)
                              .build();
    // |values[v]| is found in every row that took it, and only there.
    auto expect_found = [&](const std::shared_ptr<Segment>& segment, const std::vector<std::string>& values, size_t v) {
        for (ColumnId cid : {1, 2}) {
            SCOPED_TRACE(fmt::format("column {}, value '{}'", cid, values[v]));
            std::unique_ptr<ColumnPredicate> pred(
                    new_column_eq_predicate(get_type_info(TYPE_CHAR), cid, Slice(values[v])));
            pred->padding_zeros(length);
            PredicateAndNode root;
            root.add_child(PredicateColumnNode{pred.get()});

            SegmentReadOptions seg_opts;
            OlapReaderStatistics stats;
            seg_opts.fs = _fs;
            seg_opts.stats = &stats;
            seg_opts.tablet_schema = tablet_schema;
            seg_opts.pred_tree = PredicateTree::create(std::move(root));
            auto chunk_iter = new_segment_iterator(segment, vec_schema, seg_opts);
            ASSERT_OK(chunk_iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS));
            ASSERT_OK(chunk_iter->init_output_schema(std::unordered_set<uint32_t>()));

            size_t rows_found = 0;
            auto res_chunk = ChunkHelper::new_chunk(chunk_iter->output_schema(), config::vector_chunk_size);
            while (true) {
                res_chunk->reset();
                auto st = chunk_iter->get_next(res_chunk.get());
                if (st.is_end_of_file()) {
                    break;
                }
                ASSERT_OK(st);
                for (size_t i = 0; i < res_chunk->num_rows(); i++) {
                    ASSERT_EQ(v, res_chunk->get_column_by_index(0)->get(i).get_int32() % values.size());
                    ASSERT_EQ(values[v], res_chunk->get_column_by_index(cid)->get(i).get_slice().to_string());
                }
                rows_found += res_chunk->num_rows();
            }
            EXPECT_EQ(kRows / values.size(), rows_found);
            EXPECT_EQ(cid == 2, stats.rows_bitmap_index_filtered > 0);
        }
    };

    // The fourth value is as wide as the column. The last row of five is NULL, over bytes that an expression may leave
    // there: with them the column takes as many bytes as if every value were padded.
    std::vector<std::string> values{"paid", "", "open", std::string(length, 'x')};
    values.emplace_back(4 * length - values[0].size() - values[2].size(), 'z');
    auto segment = write_and_open_segment(_fs, kSegmentDir + "/char_without_padding", tablet_schema,
                                          *make_chunk(values, true), 1024);
    for (size_t v = 0; v + 1 < values.size(); v++) {
        ASSERT_NO_FATAL_FAILURE(expect_found(segment, values, v));
    }

    // The padding does not cut a value that is too long for the column: the write still fails. In the second chunk the
    // long value takes the bytes that the short one lacks: together they take as many as two padded values, and the
    // writer does not see that a value lacks its padding.
    const std::vector<std::string> with_longer_value{"paid", std::string(2 * length - 4, 'y')};
    const std::vector<std::vector<std::string>> too_long{{"paid", std::string(length + 1, 'y')}, with_longer_value};
    for (size_t i = 0; i < too_long.size(); i++) {
        SCOPED_TRACE(fmt::format("a value of {} bytes", too_long[i][1].size()));
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(fmt::format("{}/char_too_long_{}", kSegmentDir, i)));
        SegmentWriter writer(std::move(wfile), 0, tablet_schema, SegmentWriterOptions{});
        ASSERT_OK(writer.init(true));
        auto st = writer.append_chunk(*make_chunk(too_long[i], false));
        EXPECT_TRUE(st.is_invalid_argument()) << st;
    }

    // Without the length check the second chunk is written, and the short value must be padded. The long values take more
    // bytes than padded ones: the batches of the padding end by their bytes, before they have their rows.
    config::enable_check_string_lengths = false;
    segment = write_and_open_segment(_fs, kSegmentDir + "/char_with_longer_value", tablet_schema,
                                     *make_chunk(with_longer_value, false), 1024);
    ASSERT_NO_FATAL_FAILURE(expect_found(segment, with_longer_value, 0));
}

// A `.cols` segment is opened by every scan and never cached, so its footer read has to follow the
// caller's cache options and report to the caller's statistics. Opening it with default options made
// the read skip the local data cache fill and left it out of the scan's IO statistics.
TEST_F(SegmentIteratorTest, DcgSegmentOpenFollowsCallerIOOptionsAndStats) {
    using namespace starrocks::test;

    class ReadStatsStream : public io::SeekableInputStreamWrapper {
    public:
        explicit ReadStatsStream(std::unique_ptr<RandomAccessFile> file)
                : io::SeekableInputStreamWrapper(std::move(file)) {}

        io::IoStatsSnapshot get_io_stats_snapshot() const override {
            return {.bytes_read_remote = 256, .io_count_remote = 3, .io_ns_read_remote = 2000};
        }
    };
    class RecordingFileSystem : public MemoryFileSystem {
    public:
        StatusOr<std::unique_ptr<RandomAccessFile>> new_random_access_file(const RandomAccessFileOptions& opts,
                                                                           const std::string& path) override {
            skip_fill_by_path[path].push_back(opts.skip_fill_local_cache);
            ASSIGN_OR_RETURN(auto file, MemoryFileSystem::new_random_access_file(opts, path));
            return std::make_unique<RandomAccessFile>(std::make_shared<ReadStatsStream>(std::move(file)), path);
        }

        // One entry per open of the path, in order.
        std::unordered_map<std::string, std::vector<bool>> skip_fill_by_path;
    };
    // Serves one delta column group that moves column uid 2 into `update.cols`.
    class OneDcgLoader : public DeltaColumnGroupLoader {
    public:
        Status load(const TabletSegmentId& tsid, int64_t version, DeltaColumnGroupList* pdcgs) override {
            return _load(pdcgs);
        }
        Status load(int64_t tablet_id, RowsetId rowsetid, uint32_t segment_id, int64_t version,
                    DeltaColumnGroupList* pdcgs) override {
            return _load(pdcgs);
        }

    private:
        static Status _load(DeltaColumnGroupList* pdcgs) {
            auto dcg = std::make_shared<DeltaColumnGroup>();
            dcg->init(1, {{2}}, {"update.cols"});
            pdcgs->push_back(std::move(dcg));
            return Status::OK();
        }
    };

    auto fs = std::make_shared<RecordingFileSystem>();
    ASSERT_OK(fs->create_dir("/dcg"));
    TabletSchemaBuilder builder;
    std::shared_ptr<TabletSchema> tablet_schema =
            builder.create(1, false, TYPE_INT, true).create(2, false, TYPE_INT).build();
    // The second column holds i * |factor|, so a scan shows which file it read the column from.
    auto write_segment = [&](const std::string& path, int32_t factor) {
        ASSIGN_OR_ABORT(auto wfile, fs->new_writable_file(path));
        SegmentWriter writer(std::move(wfile), 0, tablet_schema, SegmentWriterOptions{});
        TabletDataBuilder data(writer, tablet_schema, config::vector_chunk_size, 100);
        ASSERT_OK(data.append(0, [](int32_t i) { return i; }));
        ASSERT_OK(data.append(1, [factor](int32_t i) { return i * factor; }));
        ASSERT_OK(data.finalize_footer());
    };
    const std::string segment_path = "/dcg/seg.dat";
    const std::string cols_path = "/dcg/update.cols";
    ASSERT_NO_FATAL_FAILURE(write_segment(segment_path, 2));
    ASSERT_NO_FATAL_FAILURE(write_segment(cols_path, 3));

    auto segment = std::make_shared<Segment>(fs, FileInfo{segment_path}, 0, tablet_schema, nullptr);
    ASSERT_OK(segment->open(nullptr, nullptr, LakeIOOptions{}));
    DeltaColumnGroup dcg;
    dcg.init(1, {{2}}, {"update.cols"});

    // The caller asks for the cache to be filled: the footer read must not skip the fill, and it is
    // added to the caller's statistics.
    LakeIOOptions fill_opts;
    fill_opts.fill_data_cache = true;
    OlapReaderStatistics stats;
    ASSIGN_OR_ABORT(auto filled, segment->new_dcg_segment(dcg, 0, tablet_schema, fill_opts, &stats));
    EXPECT_EQ(100, filled->num_rows());
    ASSERT_EQ(1, fs->skip_fill_by_path[cols_path].size());
    EXPECT_FALSE(fs->skip_fill_by_path[cols_path].back());
    EXPECT_EQ(1, stats.segments_read_count);
    EXPECT_EQ(3, stats.io_count_remote);
    EXPECT_EQ(3, stats.io_count);
    EXPECT_EQ(256, stats.compressed_bytes_read_remote);
    EXPECT_EQ(2000, stats.io_ns_remote);
    EXPECT_GT(stats.io_ns, 0);

    // A caller that does not want the cache filled keeps that behavior.
    LakeIOOptions no_fill_opts;
    no_fill_opts.fill_data_cache = false;
    ASSIGN_OR_ABORT(auto not_filled, segment->new_dcg_segment(dcg, 0, tablet_schema, no_fill_opts));
    EXPECT_EQ(100, not_filled->num_rows());
    EXPECT_TRUE(fs->skip_fill_by_path[cols_path].back());

    // The scan path: SegmentIterator has to hand its own cache options and statistics to the `.cols`
    // open. It opens the file twice, once for the footer and once to read the column, and neither
    // open may skip the cache fill.
    fs->skip_fill_by_path.clear();
    OlapReaderStatistics scan_stats;
    SegmentReadOptions seg_opts;
    seg_opts.fs = fs;
    seg_opts.stats = &scan_stats;
    seg_opts.tablet_schema = tablet_schema;
    seg_opts.dcg_loader = std::make_shared<OneDcgLoader>();
    seg_opts.lake_io_opts.fill_data_cache = true;
    auto scan_schema = ChunkHelper::convert_schema(tablet_schema);
    auto chunk_iter = new_segment_iterator(segment, scan_schema, seg_opts);
    auto chunk = ChunkHelper::new_chunk(scan_schema, config::vector_chunk_size);
    ASSERT_OK(chunk_iter->get_next(chunk.get()));
    ASSERT_EQ(100, chunk->num_rows());
    // The column came from the `.cols` file, not from the base segment.
    EXPECT_EQ(3 * 7, chunk->get_column_by_index(1)->get(7).get_int32());
    chunk_iter->close();

    const auto& cols_opens = fs->skip_fill_by_path[cols_path];
    ASSERT_EQ(2, cols_opens.size());
    EXPECT_FALSE(cols_opens[0]);
    EXPECT_FALSE(cols_opens[1]);
    // The base segment was opened above without statistics, so the one segment counted here is the
    // `.cols` segment the scan opened.
    EXPECT_EQ(1, scan_stats.segments_read_count);
}

// Predicate late materialization orders the predicate columns by evaluate time per filtered-out row.
TEST(PredicateColumnOrderScoreTest, CheapPredicateBeforeSlightlyMoreSelectiveExpensiveOne) {
    // SSB Q2.2: s_region = 'ASIA' is a cheap equality keeping 20% of the rows; the p_brand range becomes two large
    // IN lists (a hash lookup per row each) and keeps 0.8%. Selectivity alone would put p_brand first.
    const double cheap = predicate_column_order_score(/*evaluate_ns=*/2000, /*selectivity=*/0.2);
    const double expensive = predicate_column_order_score(/*evaluate_ns=*/20000, /*selectivity=*/0.008);
    EXPECT_LT(cheap, expensive);

    // At the same cost the more selective predicate still goes first.
    EXPECT_LT(predicate_column_order_score(5000, 0.01), predicate_column_order_score(5000, 0.5));
    // A much more selective predicate wins over a slightly cheaper one.
    EXPECT_LT(predicate_column_order_score(3000, 0.001), predicate_column_order_score(2000, 0.9));
}

TEST(PredicateColumnOrderScoreTest, EdgeCases) {
    // A predicate that filters nothing goes last, whatever it costs.
    EXPECT_TRUE(std::isinf(predicate_column_order_score(1, 1.0)));
    EXPECT_LT(predicate_column_order_score(1e9, 0.99), predicate_column_order_score(1, 1.0));
    // A predicate that filters everything is ranked by its cost alone.
    EXPECT_DOUBLE_EQ(1000, predicate_column_order_score(1000, 0.0));
    // A zero measured time (below the clock's resolution) still keeps the selectivity order.
    EXPECT_LT(predicate_column_order_score(0, 0.1), predicate_column_order_score(0, 0.5));
}

} // namespace starrocks
