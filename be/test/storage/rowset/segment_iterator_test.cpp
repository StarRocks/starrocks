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
#include <set>
#include <string>
#include <unordered_map>

#include "base/testutil/assert.h"
#include "base/utility/defer_op.h"
#include "column/chunk_factory.h"
#include "column/column_helper.h"
#include "column/datum_tuple.h"
#include "column/global_dict/types.h"
#include "column/global_dict/types_fwd_decl.h"
#include "common/config_exec_fwd.h"
#include "common/config_rowset_fwd.h"
#include "common/config_scan_io_fwd.h"
#include "common/object_pool.h"
#include "compute_env/runtime_range_pruner.hpp"
#include "exec_primitive/runtime_filter/runtime_filter_probe.h"
#include "exprs/expr_context.h"
#include "exprs/expr_executor.h"
#include "exprs/expr_factory.h"
#include "fs/fs.h"
#include "fs/fs_factory.h"
#include "fs/fs_memory.h"
#include "fs/remote_read_context.h"
#include "gen_cpp/RuntimeFilter_types.h"
#include "gen_cpp/tablet_schema.pb.h"
#include "gtest/gtest.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state.h"
#include "storage/chunk_helper.h"
#include "storage/column_predicate_rewriter.h"
#include "storage/delta_column_group.h"
#include "storage/index/inverted/inverted_index_common.h"
#include "storage/olap_common.h"
#include "storage/options.h"
#include "storage/predicate_parser.h"
#include "storage/rowset/column_iterator.h"
#include "storage/rowset/column_reader.h"
#include "storage/rowset/segment.h"
#include "storage/rowset/segment_options.h"
#include "storage/rowset/segment_writer.h"
#include "storage/runtime_filter_predicate.h"
#include "storage/seek_range.h"
#include "storage/seek_tuple.h"
#include "storage/tablet_schema_helper.h"
#include "storage_primitive/column_expr_predicate.h"
#include "storage_primitive/zone_map_detail.h"
#include "testutil/exprs_test_helper.h"
#include "types/logical_type.h"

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
        } else if (type == TYPE_BIGINT) {
            col.set_type("BIGINT");
            col.set_length(8);
            col.set_index_length(8);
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
        } else if (type == TYPE_BIGINT) {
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
        auto chunk = ChunkFactory::new_chunk(schema, chunk_size);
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

// DUP table whose ORDER BY leads with a VARCHAR column while the only key column is INT. A split
// hands the segment iterator a tablet range in key-column (INT) space, but the segment's rows are
// ordered by the sort key, so the two are not comparable.
inline std::shared_ptr<TabletSchema> make_varchar_leading_sortkey_schema() {
    TabletSchemaPB pb;
    pb.set_keys_type(DUP_KEYS);
    pb.set_num_short_key_columns(1);
    pb.set_next_column_unique_id(4);
    auto* k1 = pb.add_column();
    k1->set_unique_id(1);
    k1->set_name("k1");
    k1->set_type("INT");
    k1->set_is_key(true);
    k1->set_is_nullable(false);
    k1->set_length(4);
    k1->set_index_length(4);
    k1->set_aggregation("NONE");
    auto* s2 = pb.add_column();
    s2->set_unique_id(2);
    s2->set_name("s2");
    s2->set_type("VARCHAR");
    s2->set_is_key(false);
    s2->set_is_nullable(false);
    s2->set_length(16);
    s2->set_index_length(16);
    s2->set_aggregation("NONE");
    auto* v3 = pb.add_column();
    v3->set_unique_id(3);
    v3->set_name("v3");
    v3->set_type("INT");
    v3->set_is_key(false);
    v3->set_is_nullable(false);
    v3->set_length(4);
    v3->set_index_length(4);
    v3->set_aggregation("NONE");
    // ORDER BY (s2, k1): leading sort column is the VARCHAR, not the INT key column.
    pb.add_sort_key_idxes(1);
    pb.add_sort_key_idxes(0);
    return std::make_shared<TabletSchema>(pb);
}

// Same shape, but a primary-key table: PRIMARY KEY(k1) ORDER BY(s2, k1). This is the combination
// whose tablet range lives in a different space than the segment's row order.
inline std::shared_ptr<TabletSchema> make_pk_varchar_sortkey_schema() {
    TabletSchemaPB pb;
    pb.set_keys_type(PRIMARY_KEYS);
    pb.set_num_short_key_columns(1);
    pb.set_next_column_unique_id(4);
    auto* k1 = pb.add_column();
    k1->set_unique_id(1);
    k1->set_name("k1");
    k1->set_type("INT");
    k1->set_is_key(true);
    k1->set_is_nullable(false);
    k1->set_length(4);
    k1->set_index_length(4);
    k1->set_aggregation("NONE");
    auto* s2 = pb.add_column();
    s2->set_unique_id(2);
    s2->set_name("s2");
    s2->set_type("VARCHAR");
    s2->set_is_key(false);
    s2->set_is_nullable(false);
    s2->set_length(16);
    s2->set_index_length(16);
    s2->set_aggregation("REPLACE");
    auto* v3 = pb.add_column();
    v3->set_unique_id(3);
    v3->set_name("v3");
    v3->set_type("INT");
    v3->set_is_key(false);
    v3->set_is_nullable(false);
    v3->set_length(4);
    v3->set_index_length(4);
    v3->set_aggregation("REPLACE");
    pb.add_sort_key_idxes(1);
    pb.add_sort_key_idxes(0);
    return std::make_shared<TabletSchema>(pb);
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

    auto res_chunk = ChunkFactory::new_chunk(chunk_iter->output_schema(), chunk_size);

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

    auto res_chunk = ChunkFactory::new_chunk(chunk_iter->output_schema(), chunk_size);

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

    auto res_chunk = ChunkFactory::new_chunk(chunk_iter->output_schema(), chunk_size);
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

// The chunk source keeps delete-predicate columns out of the unused set; bypassing it must fail the scan
// loudly rather than evaluate the delete filter against a column that is not in the outgoing chunk.
TEST_F(SegmentIteratorTest, TestDeletePredicateColumnPrunedFromOutputFails) {
    using namespace starrocks::test;

    std::string file_name = kSegmentDir + "/delete_predicate_on_pruned_output_column";
    ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));
    TabletSchemaBuilder builder;
    std::shared_ptr<TabletSchema> tablet_schema =
            builder.create(1, false, TYPE_INT, true).create(2, false, TYPE_INT).create(3, false, TYPE_VARCHAR).build();

    SegmentWriterOptions opts;
    opts.num_rows_per_block = 32;
    SegmentWriter writer(std::move(wfile), 0, tablet_schema, opts);

    const int32_t chunk_size = 64;
    const size_t num_rows = 40;
    const std::string kKeep = "keep";
    const std::string kDeleted = "zdel";

    auto c0_provider = [](int32_t i) { return i; };
    auto c1_provider = [](int32_t i) { return i * 10; };
    // Odd rows carry the value the delete predicate matches, so exactly half the rows must disappear.
    auto c2_provider = [&](int32_t i) { return Slice(i % 2 == 0 ? kKeep : kDeleted); };

    TabletDataBuilder data_builder(writer, tablet_schema, chunk_size, num_rows);
    ASSERT_OK(data_builder.append(0, c0_provider));
    ASSERT_OK(data_builder.append(1, c1_provider));
    ASSERT_OK(data_builder.append(2, c2_provider));
    ASSERT_OK(data_builder.finalize_footer());

    auto segment = *Segment::open(_fs, FileInfo{file_name}, 0, tablet_schema);
    ASSERT_EQ(segment->num_rows(), num_rows);

    VecSchemaBuilder schema_builder;
    schema_builder.add(0, "c0", TYPE_INT).add(1, "c1", TYPE_INT).add(2, "c2", TYPE_VARCHAR);
    auto vec_schema = schema_builder.build();

    ObjectPool pool;
    SegmentReadOptions seg_opts;
    OlapReaderStatistics stats;
    seg_opts.fs = _fs;
    seg_opts.stats = &stats;
    seg_opts.tablet_schema = tablet_schema;

    // Every scanned column carries a predicate, so the schema reaches the iterator as is: with fewer
    // predicate columns `new_segment_iterator()` reorders it and wraps a projection that hides the pruning.
    std::unique_ptr<ColumnPredicate> pred_c0(new_column_ge_predicate(get_type_info(TYPE_INT), 0, "0"));
    std::unique_ptr<ColumnPredicate> pred_c1(new_column_ge_predicate(get_type_info(TYPE_INT), 1, "0"));
    std::unique_ptr<ColumnPredicate> pred_c2(new_column_ge_predicate(get_type_info(TYPE_VARCHAR), 2, kKeep.c_str()));
    PredicateAndNode pred_root;
    pred_root.add_child(PredicateColumnNode{pred_c0.get()});
    pred_root.add_child(PredicateColumnNode{pred_c1.get()});
    pred_root.add_child(PredicateColumnNode{pred_c2.get()});
    seg_opts.pred_tree = PredicateTree::create(std::move(pred_root));

    // DELETE FROM t WHERE c2 = 'zdel'
    auto* del_pred = pool.add(new ConjunctivePredicates());
    del_pred->add(pool.add(new_column_eq_predicate(get_type_info(TYPE_VARCHAR), 2, kDeleted.c_str())));
    seg_opts.delete_predicates.add(*del_pred);

    auto chunk_iter = new_segment_iterator(segment, vec_schema, seg_opts);
    ASSERT_OK(chunk_iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS));
    // c2 is a predicate-only column, so filter_unused_columns would prune it from the output on its own.
    std::unordered_set<uint32_t> unused_output_column_ids{2};
    ASSERT_OK(chunk_iter->init_output_schema(unused_output_column_ids));
    ASSERT_EQ(2, chunk_iter->output_schema().num_fields());

    auto res_chunk = ChunkFactory::new_chunk(chunk_iter->output_schema(), chunk_size);
    auto st = chunk_iter->get_next(res_chunk.get());
    ASSERT_FALSE(st.ok());
    ASSERT_TRUE(st.is_internal_error()) << st.to_string();
    ASSERT_NE(std::string::npos, st.to_string().find("missing from the output schema")) << st.to_string();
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
    auto data = ChunkFactory::new_chunk(ChunkHelper::convert_schema(schema), kRows);
    for (int32_t i = 0; i < kRows; ++i) {
        data->get_column_by_index(0)->as_mutable_ptr()->append_datum(Datum(i));
        data->get_column_by_index(1)->as_mutable_ptr()->append_datum(Datum(int32_t{i < kBatch ? 1 : 0}));
    }
    auto segment = write_and_open_segment(_fs, kSegmentDir + "/cancel_filtered_tail", schema, *data, kBatch);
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
        auto result = ChunkFactory::new_chunk(iter->output_schema(), kBatch);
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

    auto res_chunk = ChunkFactory::new_chunk(chunk_iter->output_schema(), config::vector_chunk_size);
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

// A lookup by key that finds no rows in a segment opens only the key column. When it finds rows, the key column it
// opened is still read through a decoder by late materialization, also by an iterator reused after a lookup that
// found none.
TEST_F(SegmentIteratorTest, KeyRangesWithoutRowsOpenOnlyKeyColumns) {
    using namespace starrocks::test;

    auto prev_ratio = config::late_materialization_ratio;
    config::late_materialization_ratio = 1000;
    DeferOp reset_ratio([&]() { config::late_materialization_ratio = prev_ratio; });

    TabletSchemaBuilder builder;
    std::shared_ptr<TabletSchema> tablet_schema = builder.create(1, false, TYPE_INT, true)
                                                          .create(2, false, TYPE_INT, false)
                                                          .create(3, false, TYPE_INT, false)
                                                          .build();
    const int32_t chunk_size = 64;
    const int32_t num_rows = 200;
    auto chunk = ChunkFactory::new_chunk(ChunkHelper::convert_schema(tablet_schema), num_rows);
    for (int32_t i = 0; i < num_rows; ++i) {
        chunk->get_column_by_index(0)->as_mutable_ptr()->append_datum(Datum(2 * i)); // even keys only
        chunk->get_column_by_index(1)->as_mutable_ptr()->append_datum(Datum(i % 10));
        chunk->get_column_by_index(2)->as_mutable_ptr()->append_datum(Datum(1000 + i));
    }
    auto segment = write_and_open_segment(_fs, kSegmentDir + "/key_ranges_without_rows", tablet_schema, *chunk, 32);
    ASSERT_EQ(static_cast<uint32_t>(num_rows), segment->num_rows());

    auto key_field = std::make_shared<Field>(0, "c0", TYPE_INT, -1, -1, false);
    key_field->set_uid(0);
    key_field->set_is_key(true);
    key_field->set_short_key_length(4);
    Schema key_schema({key_field});
    auto point_ranges = [&](const std::vector<int32_t>& keys) {
        std::vector<SeekRange> ranges;
        for (int32_t k : keys) {
            ranges.emplace_back(SeekTuple(key_schema, {Datum(k)}), SeekTuple(key_schema, {Datum(k)}));
            ranges.back().set_inclusive_lower(true);
            ranges.back().set_inclusive_upper(true);
        }
        return ranges;
    };

    VecSchemaBuilder schema_builder;
    schema_builder.add(0, "c0", TYPE_INT).add(1, "c1", TYPE_INT).add(2, "c2", TYPE_INT);
    auto vec_schema = schema_builder.build();
    // The predicate is on c1, so c0 and c2 are late materialized.
    std::unique_ptr<ColumnPredicate> predicate(new_column_lt_predicate(get_type_info(TYPE_INT), 1, "5"));
    auto make_opts = [&](const std::vector<SeekRange>& ranges, OlapReaderStatistics* stats) {
        PredicateAndNode pred_root;
        pred_root.add_child(PredicateColumnNode{predicate.get()});
        SegmentReadOptions o;
        o.fs = _fs;
        o.stats = stats;
        o.tablet_schema = tablet_schema;
        o.chunk_size = chunk_size;
        o.ranges = ranges;
        o.enable_predicate_col_late_materialize = true;
        o.pred_tree = PredicateTree::create(std::move(pred_root));
        return o;
    };
    // Returns the (c0, c1, c2) rows of a scan.
    auto drain = [&](const ChunkIteratorPtr& it, bool init_schemas) {
        if (init_schemas) {
            CHECK_OK(it->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS));
            CHECK_OK(it->init_output_schema(std::unordered_set<uint32_t>()));
        }
        std::vector<std::vector<int32_t>> rows;
        auto chunk = ChunkFactory::new_chunk(it->output_schema(), chunk_size);
        while (true) {
            chunk->reset();
            auto st = it->get_next(chunk.get());
            if (st.is_end_of_file()) {
                break;
            }
            CHECK_OK(st);
            for (size_t i = 0; i < chunk->num_rows(); ++i) {
                std::vector<int32_t> row;
                for (int32_t c = 0; c < 3; ++c) {
                    row.push_back(chunk->get_column_by_id(c)->get(i).get_int32());
                }
                rows.push_back(std::move(row));
            }
        }
        return rows;
    };
    // Keys 22 and 104 are rows 11 and 52 (c1 = 1, 2); key 10 is row 5 (c1 = 5, filtered out); odd keys are absent.
    const std::vector<std::vector<int32_t>> expected{{22, 1, 1011}, {104, 2, 1052}};

    // No rows: only the key column is opened.
    {
        OlapReaderStatistics stats;
        auto iter = new_segment_iterator(segment, vec_schema, make_opts(point_ranges({51, 99, 301}), &stats));
        ASSERT_TRUE(drain(iter, true).empty());
        iter->close();
        ASSERT_EQ(segment->column(0)->num_data_pages(), stats.total_columns_data_page_count);
    }
    // Rows found: every column is opened, and c0 is read through its decoder.
    {
        OlapReaderStatistics stats;
        auto iter = new_segment_iterator(segment, vec_schema, make_opts(point_ranges({10, 22, 51, 104}), &stats));
        ASSERT_EQ(expected, drain(iter, true));
        iter->close();
        int64_t all_pages = 0;
        for (size_t c = 0; c < 3; ++c) {
            all_pages += segment->column(c)->num_data_pages();
        }
        ASSERT_EQ(all_pages, stats.total_columns_data_page_count);
    }
    // A reused iterator whose first lookup found no rows.
    {
        OlapReaderStatistics stats;
        ChunkIteratorPtr reusable_slot;
        ASSIGN_OR_ABORT(auto iter1,
                        segment->new_reusable_iterator(vec_schema, vec_schema, make_opts(point_ranges({51}), &stats),
                                                       &reusable_slot));
        ASSERT_TRUE(drain(iter1, false).empty());
        iter1->close();
        void* underlying = reusable_slot.get();
        ASSIGN_OR_ABORT(auto iter2,
                        segment->new_reusable_iterator(vec_schema, vec_schema,
                                                       make_opts(point_ranges({10, 22, 104}), &stats), &reusable_slot));
        ASSERT_EQ(underlying, reusable_slot.get());
        ASSERT_EQ(expected, drain(iter2, false));
        iter2->close();
    }
}

// Opening the key column for the key lookup first keeps the predicate on a low cardinality column rewritten into dict
// codes.
TEST_F(SegmentIteratorTest, KeyRangesKeepDictCodePredicates) {
    using namespace starrocks::test;

    TabletSchemaBuilder builder;
    std::shared_ptr<TabletSchema> tablet_schema =
            builder.create(1, false, TYPE_INT, true).create(2, false, TYPE_VARCHAR).build();
    const int32_t num_rows = 200;
    std::vector<std::string> values;
    for (int i = 0; i < 8; ++i) {
        values.push_back("lowcard-" + std::to_string(i));
    }
    auto chunk = ChunkFactory::new_chunk(ChunkHelper::convert_schema(tablet_schema), num_rows);
    for (int32_t i = 0; i < num_rows; ++i) {
        chunk->get_column_by_index(0)->as_mutable_ptr()->append_datum(Datum(2 * i));
        chunk->get_column_by_index(1)->as_mutable_ptr()->append_datum(Datum(Slice(values[i % 8])));
    }
    auto segment = write_and_open_segment(_fs, kSegmentDir + "/key_ranges_dict_code", tablet_schema, *chunk, 32);

    auto key_field = std::make_shared<Field>(0, "c0", TYPE_INT, -1, -1, false);
    key_field->set_uid(0);
    key_field->set_is_key(true);
    key_field->set_short_key_length(4);
    Schema key_schema({key_field});
    std::vector<SeekRange> ranges;
    // Keys 6, 22 and 54 are rows 3, 11 and 27, which hold values[3]; key 10 is row 5; key 101 is absent.
    for (int32_t k : {6, 10, 22, 54, 101}) {
        ranges.emplace_back(SeekTuple(key_schema, {Datum(k)}), SeekTuple(key_schema, {Datum(k)}));
        ranges.back().set_inclusive_lower(true);
        ranges.back().set_inclusive_upper(true);
    }

    VecSchemaBuilder schema_builder;
    schema_builder.add(0, "c0", TYPE_INT).add(1, "c1", TYPE_VARCHAR);
    auto vec_schema = schema_builder.build();
    std::unique_ptr<ColumnPredicate> predicate(
            new_column_eq_predicate(get_type_info(TYPE_VARCHAR), 1, Slice(values[3])));
    PredicateAndNode pred_root;
    pred_root.add_child(PredicateColumnNode{predicate.get()});
    OlapReaderStatistics stats;
    SegmentReadOptions seg_opts;
    seg_opts.fs = _fs;
    seg_opts.stats = &stats;
    seg_opts.tablet_schema = tablet_schema;
    seg_opts.ranges = ranges;
    seg_opts.pred_tree = PredicateTree::create(std::move(pred_root));

    auto iter = new_segment_iterator(segment, vec_schema, seg_opts);
    ASSERT_OK(iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS));
    ASSERT_OK(iter->init_output_schema(std::unordered_set<uint32_t>()));
    std::vector<std::pair<int32_t, std::string>> rows;
    auto res = ChunkFactory::new_chunk(iter->output_schema(), config::vector_chunk_size);
    while (true) {
        res->reset();
        auto st = iter->get_next(res.get());
        if (st.is_end_of_file()) {
            break;
        }
        ASSERT_OK(st);
        for (size_t i = 0; i < res->num_rows(); ++i) {
            rows.emplace_back(res->get_column_by_id(0)->get(i).get_int32(),
                              res->get_column_by_id(1)->get(i).get_slice().to_string());
        }
    }
    iter->close();
    const std::vector<std::pair<int32_t, std::string>> expected{{6, values[3]}, {22, values[3]}, {54, values[3]}};
    ASSERT_EQ(expected, rows);
    // The predicate column is read as dict codes and decoded for the output.
    ASSERT_GT(stats.decode_dict_count, 0);
}

// An iterator reused after a lookup by key that found no rows checks again that its open key column is not dict
// encoded, so a predicate on that column is not read as dict codes.
TEST_F(SegmentIteratorTest, ReusedIteratorRechecksDictEncodingOfKeyColumn) {
    using namespace starrocks::test;

    TabletSchemaBuilder builder;
    std::shared_ptr<TabletSchema> tablet_schema =
            builder.create(1, false, TYPE_VARCHAR, true).create(2, false, TYPE_INT).build();
    // Distinct keys are written in plain encoding.
    const int32_t num_rows = 400;
    auto key_of = [](int32_t i) { return fmt::format("key-{:05d}", i); };
    auto chunk = ChunkFactory::new_chunk(ChunkHelper::convert_schema(tablet_schema), num_rows);
    for (int32_t i = 0; i < num_rows; ++i) {
        const std::string key = key_of(2 * i);
        chunk->get_column_by_index(0)->as_mutable_ptr()->append_datum(Datum(Slice(key)));
        chunk->get_column_by_index(1)->as_mutable_ptr()->append_datum(Datum(i));
    }
    auto segment = write_and_open_segment(_fs, kSegmentDir + "/reused_plain_key", tablet_schema, *chunk, 32);
    ASSERT_FALSE(segment->column(0)->all_dict_encoded());

    auto key_field = std::make_shared<Field>(0, "c0", TYPE_VARCHAR, -1, -1, false);
    key_field->set_uid(0);
    key_field->set_is_key(true);
    key_field->set_short_key_length(16);
    Schema key_schema({key_field});
    // The seek tuples point into these.
    const std::vector<std::string> absent_keys{key_of(51)};
    const std::vector<std::string> present_keys{key_of(10), key_of(22)};
    auto point_ranges = [&](const std::vector<std::string>& keys) {
        std::vector<SeekRange> ranges;
        for (const std::string& key : keys) {
            ranges.emplace_back(SeekTuple(key_schema, {Datum(Slice(key))}), SeekTuple(key_schema, {Datum(Slice(key))}));
            ranges.back().set_inclusive_lower(true);
            ranges.back().set_inclusive_upper(true);
        }
        return ranges;
    };

    VecSchemaBuilder schema_builder;
    schema_builder.add(0, "c0", TYPE_VARCHAR).add(1, "c1", TYPE_INT);
    auto vec_schema = schema_builder.build();
    std::unique_ptr<ColumnPredicate> predicate(new_column_ge_predicate(get_type_info(TYPE_VARCHAR), 0, "key-"));
    OlapReaderStatistics stats;
    auto make_opts = [&](const std::vector<SeekRange>& ranges) {
        PredicateAndNode pred_root;
        pred_root.add_child(PredicateColumnNode{predicate.get()});
        SegmentReadOptions o;
        o.fs = _fs;
        o.stats = &stats;
        o.tablet_schema = tablet_schema;
        o.ranges = ranges;
        o.pred_tree = PredicateTree::create(std::move(pred_root));
        return o;
    };
    auto drain = [&](const ChunkIteratorPtr& it) {
        std::vector<std::pair<std::string, int32_t>> rows;
        auto res = ChunkFactory::new_chunk(it->output_schema(), config::vector_chunk_size);
        while (true) {
            res->reset();
            auto st = it->get_next(res.get());
            if (st.is_end_of_file()) {
                break;
            }
            CHECK_OK(st);
            for (size_t i = 0; i < res->num_rows(); ++i) {
                rows.emplace_back(res->get_column_by_id(0)->get(i).get_slice().to_string(),
                                  res->get_column_by_id(1)->get(i).get_int32());
            }
        }
        return rows;
    };

    ChunkIteratorPtr reusable_slot;
    // Odd keys are absent.
    ASSIGN_OR_ABORT(auto iter1, segment->new_reusable_iterator(vec_schema, vec_schema,
                                                               make_opts(point_ranges(absent_keys)), &reusable_slot));
    ASSERT_TRUE(drain(iter1).empty());
    iter1->close();
    void* underlying = reusable_slot.get();
    ASSIGN_OR_ABORT(auto iter2, segment->new_reusable_iterator(vec_schema, vec_schema,
                                                               make_opts(point_ranges(present_keys)), &reusable_slot));
    ASSERT_EQ(underlying, reusable_slot.get());
    const std::vector<std::pair<std::string, int32_t>> expected{{key_of(10), 5}, {key_of(22), 11}};
    ASSERT_EQ(expected, drain(iter2));
    iter2->close();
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

    auto res_chunk = ChunkFactory::new_chunk(chunk_iter->output_schema(), config::vector_chunk_size);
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

    auto res_chunk = ChunkFactory::new_chunk(chunk_iter->output_schema(), chunk_size);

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

    auto res_chunk = ChunkFactory::new_chunk(chunk_iter->output_schema(), chunk_size);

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

    auto res_chunk = ChunkFactory::new_chunk(chunk_iter->output_schema(), chunk_size);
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
    auto chunk = ChunkFactory::new_chunk(schema, 1024);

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

        auto res_chunk = ChunkFactory::new_chunk(chunk_iter->schema(), 1024);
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
        auto res_chunk = ChunkFactory::new_chunk(chunk_iter->schema(), 1024);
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

        auto res_chunk = ChunkFactory::new_chunk(chunk_iter->schema(), 1024);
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
// Expression predicates over (c0 INT, c1 INT, c2 VARCHAR) for the zone map tree that ZonemapPredicatesRewriter builds.
class ZoneMapTreeTest : public SegmentIteratorTest {
public:
    void SetUp() override {
        SegmentIteratorTest::SetUp();
        _state.init_instance_mem_tracker();
        TDescriptorTableBuilder table_builder;
        TTupleDescriptorBuilder tuple_builder;
        tuple_builder.add_slot(
                TSlotDescriptorBuilder().type(TYPE_INT).column_name("c0").column_pos(0).nullable(false).build());
        tuple_builder.add_slot(
                TSlotDescriptorBuilder().type(TYPE_INT).column_name("c1").column_pos(1).nullable(false).build());
        tuple_builder.add_slot(
                TSlotDescriptorBuilder().string_type(64).column_name("c2").column_pos(2).nullable(false).build());
        tuple_builder.build(&table_builder);
        DescriptorTbl* tbl = nullptr;
        ASSERT_OK(DescriptorTbl::create(&_state, &_pool, table_builder.desc_tbl(), &tbl, /*chunk_size=*/4096));
        _slots = tbl->get_tuple_descriptor(0)->slots();
    }

protected:
    // `c<cid> = value` as an expression predicate. With monotonic operands it has a zone map rewrite (`>=` and `<=`)
    // even if the `=` itself is not monotonic.
    const ColumnPredicate* int_eq_expr(ColumnId cid, int32_t value, bool monotonic) {
        return int_eq_expr(cid, value, monotonic, monotonic);
    }
    const ColumnPredicate* int_eq_expr(ColumnId cid, int32_t value, bool monotonic, bool operands_monotonic) {
        TExpr t_expr;
        t_expr.nodes.emplace_back(ExprsTestHelper::create_binary_pred_node(TPrimitiveType::INT, TExprOpcode::EQ));
        t_expr.nodes.emplace_back(ExprsTestHelper::create_slot_expr_node_t<TYPE_INT>(0, _slots[cid]->id(), false));
        t_expr.nodes.emplace_back(ExprsTestHelper::create_literal<TYPE_INT, int32_t>(value, false));
        for (auto& node : t_expr.nodes) {
            node.__set_is_monotonic(operands_monotonic);
        }
        t_expr.nodes[0].__set_is_monotonic(monotonic);
        return make_expr_pred(t_expr, TYPE_INT, cid);
    }

    // `[NOT] c2 <op> 'error'`, `op` one of the MATCH operators.
    const ColumnPredicate* match_expr(bool monotonic, TExprOpcode::type op = TExprOpcode::MATCH, bool negate = false) {
        TExprNode match;
        match.node_type = TExprNodeType::MATCH_EXPR;
        match.__set_opcode(op);
        match.type = gen_type_desc(TPrimitiveType::BOOLEAN);
        match.num_children = 2;
        match.is_nullable = false;
        TExprNode literal;
        literal.node_type = TExprNodeType::STRING_LITERAL;
        literal.type = gen_type_desc(TPrimitiveType::VARCHAR);
        literal.num_children = 0;
        TStringLiteral string_literal;
        string_literal.value = "error";
        literal.__set_string_literal(string_literal);
        literal.is_nullable = false;
        TExpr t_expr;
        if (negate) {
            TExprNode not_node;
            not_node.node_type = TExprNodeType::COMPOUND_PRED;
            not_node.__set_opcode(TExprOpcode::COMPOUND_NOT);
            not_node.type = gen_type_desc(TPrimitiveType::BOOLEAN);
            not_node.num_children = 1;
            not_node.is_nullable = false;
            t_expr.nodes.emplace_back(not_node);
        }
        t_expr.nodes.emplace_back(match);
        t_expr.nodes.emplace_back(ExprsTestHelper::create_slot_expr_node_t<TYPE_VARCHAR>(0, _slots[2]->id(), false));
        t_expr.nodes.emplace_back(literal);
        for (auto& node : t_expr.nodes) {
            node.__set_is_monotonic(monotonic);
        }
        return make_expr_pred(t_expr, TYPE_VARCHAR, 2);
    }

    const ColumnPredicate* make_expr_pred(const TExpr& t_expr, LogicalType type, ColumnId cid) {
        std::vector<ExprContext*> ctxs;
        CHECK_OK(ExprFactory::create_expr_trees(&_pool, std::vector<TExpr>{t_expr}, &ctxs, &_state));
        CHECK_OK(ExprExecutor::prepare(ctxs, &_state));
        CHECK_OK(ExprExecutor::open(ctxs, &_state));
        ASSIGN_OR_ABORT(ColumnExprPredicate * pred, ColumnExprPredicate::make_column_expr_predicate(
                                                            get_type_info(type), cid, &_state, ctxs[0], _slots[cid]));
        return _pool.add(pred);
    }

    const ColumnPredicate* int_pred(ColumnPredicate* pred) { return _pool.add(pred); }

    PredicateTree zone_map_tree(const PredicateTree& tree) {
        PredicateTree zone_map_tree;
        CHECK_OK(ZonemapPredicatesRewriter::rewrite_predicate_tree(&_pool, tree, zone_map_tree));
        return zone_map_tree;
    }

    RuntimeState _state;
    ObjectPool _pool;
    std::vector<SlotDescriptor*> _slots;
};

// The index reads exactly the rows of a MATCH, negated or not; for a MATCH_PHRASE it reads only the rows holding every
// term of the phrase, which the scan must still check. A predicate that is not a MATCH is answered exactly.
TEST_F(ZoneMapTreeTest, InvertedIndexAnswer) {
    for (bool negate : {false, true}) {
        for (auto op : {TExprOpcode::MATCH, TExprOpcode::MATCH_ANY, TExprOpcode::MATCH_ALL}) {
            EXPECT_EQ(InvertedIndexAnswer::kExact, match_expr(false, op, negate)->inverted_index_answer(nullptr))
                    << "op=" << op << " negate=" << negate;
        }
        EXPECT_EQ(InvertedIndexAnswer::kCandidates,
                  match_expr(false, TExprOpcode::MATCH_PHRASE, negate)->inverted_index_answer(nullptr))
                << "negate=" << negate;
    }
    EXPECT_EQ(InvertedIndexAnswer::kExact, int_eq_expr(0, 1, false)->inverted_index_answer(nullptr));
    const auto* eq = _pool.add(new_column_eq_predicate(get_type_info(TYPE_VARCHAR), 2, "error"));
    EXPECT_EQ(InvertedIndexAnswer::kExact, eq->inverted_index_answer(nullptr));
}

TEST_F(ZoneMapTreeTest, TokenizedGinRequiresMatch) {
    TabletIndex index;
    const auto* eq = _pool.add(new_column_eq_predicate(get_type_info(TYPE_VARCHAR), 2, "error"));
    EXPECT_TRUE(Segment::can_use_builtin_inverted_index(index, {eq}));

    index.add_index_properties(INVERTED_INDEX_PARSER_KEY, "English");
    EXPECT_FALSE(Segment::can_use_builtin_inverted_index(index, {eq}));
    EXPECT_FALSE(Segment::can_use_builtin_inverted_index(index, {int_eq_expr(0, 1, false)}));
    const auto* match = match_expr(false);
    EXPECT_TRUE(Segment::can_use_builtin_inverted_index(index, {match}));
    EXPECT_TRUE(Segment::can_use_builtin_inverted_index(index, {eq, match}));
}

// A MATCH keeps every page whatever the zone map holds: not monotonic, it is not evaluated; monotonic, evaluating it
// on min/max fails. So leaving it out of the zone map tree changes no result.
TEST_F(ZoneMapTreeTest, MatchKeepsEveryPage) {
    for (bool monotonic : {false, true}) {
        const auto* match = match_expr(monotonic);
        ASSERT_TRUE(down_cast<const ColumnExprPredicate*>(match)->is_match_expr());
        EXPECT_TRUE(match->zone_map_filter(ZoneMapDetail(Datum(Slice("a")), Datum(Slice("b")))));
        EXPECT_TRUE(match->zone_map_filter(ZoneMapDetail(Datum(Slice("x")), Datum(Slice("z")))));
    }
}

// Under an AND, a MATCH and a non-monotonic expression without a rewrite are dropped; the rest stay.
TEST_F(ZoneMapTreeTest, AndDropsLeavesNoZoneMapCanFilter) {
    const auto type_int = get_type_info(TYPE_INT);
    PredicateAndNode root;
    root.add_child(PredicateColumnNode{int_pred(new_column_ge_predicate(type_int, 0, "1"))});
    root.add_child(PredicateColumnNode{match_expr(false)});
    root.add_child(PredicateColumnNode{match_expr(true)});
    root.add_child(PredicateColumnNode{int_eq_expr(1, 5, /*monotonic=*/false)});
    auto tree = PredicateTree::create(std::move(root));

    auto zm_tree = zone_map_tree(tree);
    EXPECT_EQ((std::unordered_set<ColumnId>{0}), zm_tree.column_ids());
    EXPECT_EQ(1, zm_tree.size());
}

// A monotonic expression, or a non-monotonic `=` with monotonic operands, is kept (rewritten into `>=` and `<=`): a zone
// map can drop pages for it.
TEST_F(ZoneMapTreeTest, KeepsExpressionsAZoneMapCanFilter) {
    for (bool monotonic : {true, false}) {
        const auto* eq =
                down_cast<const ColumnExprPredicate*>(int_eq_expr(1, 5, monotonic, /*operands_monotonic=*/true));
        EXPECT_TRUE(eq->has_zone_map_rewrite());
        PredicateAndNode root;
        root.add_child(PredicateColumnNode{eq});
        auto tree = PredicateTree::create(std::move(root));

        auto zm_tree = zone_map_tree(tree);
        EXPECT_EQ((std::unordered_set<ColumnId>{1}), zm_tree.column_ids());
        EXPECT_EQ(2, zm_tree.size());
    }
    EXPECT_FALSE(down_cast<const ColumnExprPredicate*>(int_eq_expr(1, 5, /*monotonic=*/false))->has_zone_map_rewrite());
    EXPECT_FALSE(down_cast<const ColumnExprPredicate*>(match_expr(true))->has_zone_map_rewrite());
}

// An OR holding a MATCH keeps every page, so it is dropped whole. Dropping only the MATCH would leave `c1 = 5`, which
// would wrongly drop the pages where only the MATCH holds.
TEST_F(ZoneMapTreeTest, OrHoldingMatchIsDroppedWhole) {
    const auto type_int = get_type_info(TYPE_INT);
    PredicateOrNode match_or;
    match_or.add_child(PredicateColumnNode{match_expr(false)});
    match_or.add_child(PredicateColumnNode{int_pred(new_column_eq_predicate(type_int, 1, "5"))});
    PredicateOrNode plain_or;
    plain_or.add_child(PredicateColumnNode{int_pred(new_column_eq_predicate(type_int, 1, "6"))});
    plain_or.add_child(PredicateColumnNode{int_pred(new_column_eq_predicate(type_int, 1, "7"))});
    PredicateAndNode root;
    root.add_child(PredicateColumnNode{int_pred(new_column_ge_predicate(type_int, 0, "1"))});
    root.add_child(std::move(match_or));
    root.add_child(std::move(plain_or));
    auto tree = PredicateTree::create(std::move(root));

    auto zm_tree = zone_map_tree(tree);
    EXPECT_EQ((std::unordered_set<ColumnId>{0, 1}), zm_tree.column_ids());
    // c0 >= 1, and c1 = 6 OR c1 = 7.
    EXPECT_EQ(3, zm_tree.size());
    ASSERT_EQ(1, zm_tree.root().compound_children().size());
    EXPECT_EQ(2, zm_tree.root().compound_children()[0].num_children());
}

// Nesting: an AND keeps every page only if all its children do, and an OR if any child does.
TEST_F(ZoneMapTreeTest, NestedAndOr) {
    const auto type_int = get_type_info(TYPE_INT);
    {
        // OR(AND(MATCH, non-monotonic), c0 = 1): the inner AND keeps every page, so the OR does too.
        PredicateAndNode useless_and;
        useless_and.add_child(PredicateColumnNode{match_expr(false)});
        useless_and.add_child(PredicateColumnNode{int_eq_expr(1, 5, /*monotonic=*/false)});
        PredicateOrNode outer_or;
        outer_or.add_child(std::move(useless_and));
        outer_or.add_child(PredicateColumnNode{int_pred(new_column_eq_predicate(type_int, 0, "1"))});
        PredicateAndNode root;
        root.add_child(std::move(outer_or));
        auto tree = PredicateTree::create(std::move(root));

        EXPECT_TRUE(zone_map_tree(tree).empty());
    }
    {
        // OR(AND(MATCH, c1 = 5), c0 = 1): `c1 = 5` can drop a page for the inner AND, so the OR stays, without the MATCH.
        PredicateAndNode inner_and;
        inner_and.add_child(PredicateColumnNode{match_expr(false)});
        inner_and.add_child(PredicateColumnNode{int_pred(new_column_eq_predicate(type_int, 1, "5"))});
        PredicateOrNode outer_or;
        outer_or.add_child(std::move(inner_and));
        outer_or.add_child(PredicateColumnNode{int_pred(new_column_eq_predicate(type_int, 0, "1"))});
        PredicateAndNode root;
        root.add_child(std::move(outer_or));
        auto tree = PredicateTree::create(std::move(root));

        auto zm_tree = zone_map_tree(tree);
        EXPECT_EQ((std::unordered_set<ColumnId>{0, 1}), zm_tree.column_ids());
        EXPECT_EQ(2, zm_tree.size());
    }
    {
        // A root that keeps every page leaves an empty tree.
        PredicateAndNode root;
        root.add_child(PredicateColumnNode{match_expr(true)});
        auto tree = PredicateTree::create(std::move(root));

        EXPECT_TRUE(zone_map_tree(tree).empty());
    }
}

// Reading a segment with the zone map tree returns the same rows as reading without one: the dropped OR never dropped a
// page, and `c0 >= 2048` still drops the pages below it.
TEST_F(ZoneMapTreeTest, DroppedOrKeepsScanResult) {
    using namespace starrocks::test;

    // Small data pages, so that c0's zone maps can drop some of them.
    const auto saved_page_size = config::data_page_size;
    config::data_page_size = 4096;
    DeferOp restore([&] { config::data_page_size = saved_page_size; });

    std::shared_ptr<TabletSchema> tablet_schema =
            TabletSchemaBuilder().create(0, false, TYPE_INT, true).create(1, false, TYPE_INT, false).build();
    auto chunk = ChunkFactory::new_chunk(ChunkHelper::convert_schema(tablet_schema), 4096);
    for (int32_t i = 0; i < 4096; i++) {
        chunk->get_column_by_index(0)->as_mutable_ptr()->append_datum(Datum(i));
        chunk->get_column_by_index(1)->as_mutable_ptr()->append_datum(Datum(i % 1024));
    }
    auto segment = write_and_open_segment(_fs, kSegmentDir + "/zone_map_tree_dropped_or", tablet_schema, *chunk, 1024);
    auto vec_schema = VecSchemaBuilder().add(0, "c0", TYPE_INT).add(1, "c1", TYPE_INT).build();

    auto make_tree = [&]() {
        const auto type_int = get_type_info(TYPE_INT);
        // c0 >= 2048 AND (c1 = 5 [not monotonic] OR c0 = 3000)
        PredicateOrNode or_node;
        or_node.add_child(PredicateColumnNode{int_eq_expr(1, 5, /*monotonic=*/false)});
        or_node.add_child(PredicateColumnNode{int_pred(new_column_eq_predicate(type_int, 0, "3000"))});
        PredicateAndNode root;
        root.add_child(PredicateColumnNode{int_pred(new_column_ge_predicate(type_int, 0, "2048"))});
        root.add_child(std::move(or_node));
        return PredicateTree::create(std::move(root));
    };

    auto scan = [&](bool use_zone_map, OlapReaderStatistics* stats) {
        SegmentReadOptions seg_opts;
        seg_opts.fs = _fs;
        seg_opts.stats = stats;
        seg_opts.tablet_schema = tablet_schema;
        seg_opts.pred_tree = make_tree();
        if (use_zone_map) {
            seg_opts.pred_tree_for_zone_map = zone_map_tree(seg_opts.pred_tree);
            EXPECT_EQ((std::unordered_set<ColumnId>{0}), seg_opts.pred_tree_for_zone_map.column_ids());
        }
        auto chunk_iter = new_segment_iterator(segment, vec_schema, seg_opts);
        CHECK_OK(chunk_iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS));
        CHECK_OK(chunk_iter->init_output_schema(std::unordered_set<uint32_t>()));
        std::vector<int32_t> ids;
        auto res_chunk = ChunkFactory::new_chunk(chunk_iter->output_schema(), config::vector_chunk_size);
        while (true) {
            res_chunk->reset();
            auto st = chunk_iter->get_next(res_chunk.get());
            if (st.is_end_of_file()) {
                break;
            }
            CHECK_OK(st);
            auto id_col = ColumnHelper::cast_to_raw<TYPE_INT>(res_chunk->get_column_by_index(0));
            for (size_t i = 0; i < res_chunk->num_rows(); i++) {
                ids.push_back(id_col->get_data()[i]);
            }
        }
        return ids;
    };

    const std::vector<int32_t> expected{2053, 3000, 3077};
    OlapReaderStatistics no_zone_map_stats;
    EXPECT_EQ(expected, scan(false, &no_zone_map_stats));
    EXPECT_EQ(0, no_zone_map_stats.rows_stats_filtered);
    OlapReaderStatistics zone_map_stats;
    EXPECT_EQ(expected, scan(true, &zone_map_stats));
    EXPECT_GT(zone_map_stats.rows_stats_filtered, 0);
    EXPECT_LE(zone_map_stats.rows_stats_filtered, 2048);
}

TEST_F(SegmentIteratorTest, BitmapIndexKeepsPartiallyErasedOr) {
    using namespace starrocks::test;

    std::shared_ptr<TabletSchema> tablet_schema = TabletSchemaBuilder()
                                                          .create(0, false, TYPE_INT, true)
                                                          .create(1, false, TYPE_INT, false)
                                                          .set_bitmap_index()
                                                          .create(2, false, TYPE_INT, false)
                                                          .set_bitmap_index()
                                                          .build();

    auto chunk = ChunkFactory::new_chunk(ChunkHelper::convert_schema(tablet_schema), 4096);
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

    auto segment =
            write_and_open_segment(_fs, kSegmentDir + "/bitmap_index_partially_erased_or", tablet_schema, *chunk, 1024);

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
    auto res_chunk = ChunkFactory::new_chunk(chunk_iter->output_schema(), config::vector_chunk_size);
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

// The bitmap index roots a ColumnReader keeps from the footer are the pages loading the bitmap index reads, and stay
// set after the index is loaded (which releases its meta). A column without a bitmap index has none.
TEST_F(SegmentIteratorTest, ColumnReaderKeepsBitmapIndexRootPages) {
    using namespace starrocks::test;

    std::shared_ptr<TabletSchema> tablet_schema = TabletSchemaBuilder()
                                                          .create(0, false, TYPE_INT, true)
                                                          .create(1, false, TYPE_INT, false)
                                                          .set_bitmap_index()
                                                          .build();
    auto chunk = ChunkFactory::new_chunk(ChunkHelper::convert_schema(tablet_schema), 4096);
    for (int32_t i = 0; i < 100000; i++) {
        chunk->get_column_by_index(0)->as_mutable_ptr()->append_datum(Datum(i));
        chunk->get_column_by_index(1)->as_mutable_ptr()->append_datum(Datum(i * 7));
    }
    auto segment = write_and_open_segment(_fs, kSegmentDir + "/bitmap_index_root_pages", tablet_schema, *chunk, 4096);

    const ColumnReader* plain = segment->column(0);
    EXPECT_EQ(0, plain->index_root_pages().bitmap_dict_value.size);
    EXPECT_EQ(0, plain->index_root_pages().bitmap_ordinal.size);
    EXPECT_FALSE(plain->has_loaded_bitmap_index());

    const ColumnReader* indexed = segment->column(1);
    const auto roots = indexed->index_root_pages();
    EXPECT_GT(roots.bitmap_dict_value.size, 0);
    EXPECT_GT(roots.bitmap_ordinal.size, 0);
    EXPECT_NE(roots.bitmap_dict_value.offset, roots.bitmap_ordinal.offset);
    EXPECT_FALSE(indexed->has_loaded_bitmap_index());

    // Loading the index reads both roots.
    ASSIGN_OR_ABORT(auto file, _fs->new_random_access_file(segment->file_name()));
    OlapReaderStatistics stats;
    IndexReadOptions opts;
    opts.read_file = file.get();
    opts.stats = &stats;
    opts.use_page_cache = false;
    BitmapIndexIterator* raw = nullptr;
    ASSERT_OK(const_cast<ColumnReader*>(indexed)->new_bitmap_index_iterator(opts, &raw));
    std::unique_ptr<BitmapIndexIterator> iter(raw);
    ASSERT_NE(nullptr, iter);
    EXPECT_TRUE(indexed->has_loaded_bitmap_index());
    EXPECT_EQ(roots.bitmap_dict_value.offset, indexed->index_root_pages().bitmap_dict_value.offset);
    EXPECT_EQ(roots.bitmap_dict_value.size, indexed->index_root_pages().bitmap_dict_value.size);
    EXPECT_EQ(roots.bitmap_ordinal.offset, indexed->index_root_pages().bitmap_ordinal.offset);
    EXPECT_EQ(roots.bitmap_ordinal.size, indexed->index_root_pages().bitmap_ordinal.size);
}

// Tests for dict_lookup_batch optimization: large IN predicate on dict-encoded VARCHAR column.
// The hash-based batch lookup (kDictLookupHashThreshold=100) is exercised when either
// dict_size >= 100 or the IN list has >= 100 values.

// Helper to extract the integer suffix from a formatted test value like "value_042" or "v_042".
static int _extract_idx(Slice s, size_t prefix_len) {
    return std::stoi(std::string(s.data + prefix_len, s.size - prefix_len));
}

// IN predicate with large value list on dict-encoded VARCHAR column.
// dict_size=128 >= 100 and IN list=150 >= 100, triggering the hash-based batch lookup.
TEST_F(SegmentIteratorTest, TestDictLookupBatchInListLarge) {
    using namespace starrocks::test;

    const int num_distinct = 128;
    const int num_in_dict = 80;
    const int num_not_in_dict = 70;
    const size_t num_rows = 10000;

    std::vector<std::string> values(num_distinct);
    for (int i = 0; i < num_distinct; ++i) {
        values[i] = fmt::format("value_{:03d}", i);
    }
    auto slice_provider = [&](int32_t i) { return Slice(values[i % num_distinct]); };

    std::string file_name = kSegmentDir + "/dict_lookup_batch_inlist_large";
    ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));

    TabletSchemaBuilder builder;
    std::shared_ptr<TabletSchema> tablet_schema = builder.create(1, false, TYPE_VARCHAR).set_length(32).build();

    SegmentWriterOptions opts;
    opts.num_rows_per_block = 10;
    SegmentWriter writer(std::move(wfile), 0, tablet_schema, opts);

    const int32_t chunk_size = config::vector_chunk_size;
    TabletDataBuilder data_builder(writer, tablet_schema, chunk_size, num_rows);
    ASSERT_OK(data_builder.append(0, slice_provider));
    ASSERT_OK(data_builder.finalize_footer());

    auto segment = *Segment::open(_fs, FileInfo{file_name}, 0, tablet_schema);
    ASSERT_EQ(segment->num_rows(), num_rows);

    VecSchemaBuilder schema_builder;
    schema_builder.add(0, "c0", TYPE_VARCHAR);
    auto vec_schema = schema_builder.build();

    ObjectPool pool;
    std::vector<std::string> in_values;
    for (int i = 0; i < num_in_dict; ++i) {
        in_values.push_back(values[i]); // "value_000" to "value_079"
    }
    for (int i = 0; i < num_not_in_dict; ++i) {
        in_values.push_back(fmt::format("not_in_dict_{:03d}", i));
    }

    auto* predicate = pool.add(new_column_in_predicate(get_type_info(TYPE_VARCHAR), 0, in_values));
    PredicateAndNode pred_root;
    pred_root.add_child(PredicateColumnNode{predicate});

    SegmentReadOptions seg_opts;
    OlapReaderStatistics stats;
    seg_opts.fs = _fs;
    seg_opts.stats = &stats;
    seg_opts.tablet_schema = tablet_schema;
    seg_opts.pred_tree = PredicateTree::create(std::move(pred_root));

    auto chunk_iter = new_segment_iterator(segment, vec_schema, seg_opts);
    ASSERT_OK(chunk_iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS));
    ASSERT_OK(chunk_iter->init_output_schema(std::unordered_set<uint32_t>()));

    auto res_chunk = ChunkFactory::new_chunk(chunk_iter->output_schema(), chunk_size);
    size_t total = 0;
    while (true) {
        res_chunk->reset();
        auto st = chunk_iter->get_next(res_chunk.get());
        if (st.is_end_of_file()) break;
        ASSERT_OK(st);
        size_t n = res_chunk->num_rows();
        total += n;
        auto* col = down_cast<const BinaryColumn*>(res_chunk->get_column_raw_ptr_by_index(0));
        for (size_t i = 0; i < n; ++i) {
            Slice s = col->get_slice(i);
            ASSERT_TRUE(s.starts_with(Slice("value_"))) << "Unexpected value: " << s.to_string();
            int idx = _extract_idx(s, 6);
            ASSERT_LT(idx, num_in_dict) << "v=" << s.to_string() << " idx=" << idx;
        }
    }

    // Distribution of 10000 rows / 128 distinct: first 16 values appear 79 times, rest 78.
    // Matching values 0-79: 16*79 + 64*78 = 1264 + 4992 = 6256
    ASSERT_EQ(total, 6256);
}

// NOT IN predicate with large value list on dict-encoded VARCHAR column.
TEST_F(SegmentIteratorTest, TestDictLookupBatchNotInListLarge) {
    using namespace starrocks::test;

    const int num_distinct = 128;
    const int num_excluded = 80;
    const size_t num_rows = 10000;

    std::vector<std::string> values(num_distinct);
    for (int i = 0; i < num_distinct; ++i) {
        values[i] = fmt::format("value_{:03d}", i);
    }
    auto slice_provider = [&](int32_t i) { return Slice(values[i % num_distinct]); };

    std::string file_name = kSegmentDir + "/dict_lookup_batch_notinlist_large";
    ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));

    TabletSchemaBuilder builder;
    std::shared_ptr<TabletSchema> tablet_schema = builder.create(1, false, TYPE_VARCHAR).set_length(32).build();

    SegmentWriterOptions opts;
    opts.num_rows_per_block = 10;
    SegmentWriter writer(std::move(wfile), 0, tablet_schema, opts);

    const int32_t chunk_size = config::vector_chunk_size;
    TabletDataBuilder data_builder(writer, tablet_schema, chunk_size, num_rows);
    ASSERT_OK(data_builder.append(0, slice_provider));
    ASSERT_OK(data_builder.finalize_footer());

    auto segment = *Segment::open(_fs, FileInfo{file_name}, 0, tablet_schema);
    ASSERT_EQ(segment->num_rows(), num_rows);

    VecSchemaBuilder schema_builder;
    schema_builder.add(0, "c0", TYPE_VARCHAR);
    auto vec_schema = schema_builder.build();

    ObjectPool pool;
    std::vector<std::string> not_in_values;
    for (int i = 0; i < num_excluded; ++i) {
        not_in_values.push_back(values[i]);
    }
    for (int i = 0; i < 70; ++i) {
        not_in_values.push_back(fmt::format("not_in_dict_{:03d}", i));
    }

    auto* predicate = pool.add(new_column_not_in_predicate(get_type_info(TYPE_VARCHAR), 0, not_in_values));
    PredicateAndNode pred_root;
    pred_root.add_child(PredicateColumnNode{predicate});

    SegmentReadOptions seg_opts;
    OlapReaderStatistics stats;
    seg_opts.fs = _fs;
    seg_opts.stats = &stats;
    seg_opts.tablet_schema = tablet_schema;
    seg_opts.pred_tree = PredicateTree::create(std::move(pred_root));

    auto chunk_iter = new_segment_iterator(segment, vec_schema, seg_opts);
    ASSERT_OK(chunk_iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS));
    ASSERT_OK(chunk_iter->init_output_schema(std::unordered_set<uint32_t>()));

    auto res_chunk = ChunkFactory::new_chunk(chunk_iter->output_schema(), chunk_size);
    size_t total = 0;
    while (true) {
        res_chunk->reset();
        auto st = chunk_iter->get_next(res_chunk.get());
        if (st.is_end_of_file()) break;
        ASSERT_OK(st);
        size_t n = res_chunk->num_rows();
        total += n;
        auto* col = down_cast<const BinaryColumn*>(res_chunk->get_column_raw_ptr_by_index(0));
        for (size_t i = 0; i < n; ++i) {
            Slice s = col->get_slice(i);
            ASSERT_TRUE(s.starts_with(Slice("value_"))) << "Unexpected value: " << s.to_string();
            int idx = _extract_idx(s, 6);
            ASSERT_GE(idx, num_excluded) << "v=" << s.to_string() << " idx=" << idx << " should be excluded by NOT IN";
        }
    }
    // Excluded values 0-79: 16*79 + 64*78 = 6256 excluded. Remaining: 10000-6256 = 3744
    ASSERT_EQ(total, 3744);
}

// Small IN list below the batch threshold (max(64,10) < 100): falls back to per-element dict_lookup.
TEST_F(SegmentIteratorTest, TestDictLookupBatchInListSmall) {
    using namespace starrocks::test;

    const int num_distinct = 64;
    const int num_in_dict = 8;
    const size_t num_rows = 5000;

    std::vector<std::string> values(num_distinct);
    for (int i = 0; i < num_distinct; ++i) {
        values[i] = fmt::format("v_{:03d}", i);
    }
    auto slice_provider = [&](int32_t i) { return Slice(values[i % num_distinct]); };

    std::string file_name = kSegmentDir + "/dict_lookup_batch_inlist_small";
    ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));

    TabletSchemaBuilder builder;
    std::shared_ptr<TabletSchema> tablet_schema = builder.create(1, false, TYPE_VARCHAR).set_length(32).build();

    SegmentWriterOptions opts;
    opts.num_rows_per_block = 10;
    SegmentWriter writer(std::move(wfile), 0, tablet_schema, opts);

    const int32_t chunk_size = config::vector_chunk_size;
    TabletDataBuilder data_builder(writer, tablet_schema, chunk_size, num_rows);
    ASSERT_OK(data_builder.append(0, slice_provider));
    ASSERT_OK(data_builder.finalize_footer());

    auto segment = *Segment::open(_fs, FileInfo{file_name}, 0, tablet_schema);
    ASSERT_EQ(segment->num_rows(), num_rows);

    VecSchemaBuilder schema_builder;
    schema_builder.add(0, "c0", TYPE_VARCHAR);
    auto vec_schema = schema_builder.build();

    ObjectPool pool;
    std::vector<std::string> in_values;
    for (int i = 0; i < num_in_dict; ++i) {
        in_values.push_back(values[i]);
    }
    in_values.push_back("not_in_dict_a");
    in_values.push_back("not_in_dict_b");

    auto* predicate = pool.add(new_column_in_predicate(get_type_info(TYPE_VARCHAR), 0, in_values));
    PredicateAndNode pred_root;
    pred_root.add_child(PredicateColumnNode{predicate});

    SegmentReadOptions seg_opts;
    OlapReaderStatistics stats;
    seg_opts.fs = _fs;
    seg_opts.stats = &stats;
    seg_opts.tablet_schema = tablet_schema;
    seg_opts.pred_tree = PredicateTree::create(std::move(pred_root));

    auto chunk_iter = new_segment_iterator(segment, vec_schema, seg_opts);
    ASSERT_OK(chunk_iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS));
    ASSERT_OK(chunk_iter->init_output_schema(std::unordered_set<uint32_t>()));

    auto res_chunk = ChunkFactory::new_chunk(chunk_iter->output_schema(), chunk_size);
    size_t total = 0;
    while (true) {
        res_chunk->reset();
        auto st = chunk_iter->get_next(res_chunk.get());
        if (st.is_end_of_file()) break;
        ASSERT_OK(st);
        size_t n = res_chunk->num_rows();
        total += n;
        auto* col = down_cast<const BinaryColumn*>(res_chunk->get_column_raw_ptr_by_index(0));
        for (size_t i = 0; i < n; ++i) {
            int idx = _extract_idx(col->get_slice(i), 2);
            ASSERT_LT(idx, num_in_dict) << "Unexpected v=" << col->get_slice(i).to_string();
        }
    }
    // 5000/64 = 78 rem 8. Values 0-7 each appear 79 times. 8*79 = 632
    ASSERT_EQ(total, 632);
}

// IN predicate where no values match the dictionary -> ALWAYS_FALSE.
TEST_F(SegmentIteratorTest, TestDictLookupBatchInListAlwaysFalse) {
    using namespace starrocks::test;

    const int num_distinct = 20;
    const size_t num_rows = 1000;

    std::vector<std::string> values(num_distinct);
    for (int i = 0; i < num_distinct; ++i) {
        values[i] = fmt::format("v_{:03d}", i);
    }
    auto slice_provider = [&](int32_t i) { return Slice(values[i % num_distinct]); };

    std::string file_name = kSegmentDir + "/dict_lookup_batch_inlist_false";
    ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));

    TabletSchemaBuilder builder;
    std::shared_ptr<TabletSchema> tablet_schema = builder.create(1, false, TYPE_VARCHAR).set_length(32).build();

    SegmentWriterOptions opts;
    opts.num_rows_per_block = 10;
    SegmentWriter writer(std::move(wfile), 0, tablet_schema, opts);

    const int32_t chunk_size = config::vector_chunk_size;
    TabletDataBuilder data_builder(writer, tablet_schema, chunk_size, num_rows);
    ASSERT_OK(data_builder.append(0, slice_provider));
    ASSERT_OK(data_builder.finalize_footer());

    auto segment = *Segment::open(_fs, FileInfo{file_name}, 0, tablet_schema);
    ASSERT_EQ(segment->num_rows(), num_rows);

    VecSchemaBuilder schema_builder;
    schema_builder.add(0, "c0", TYPE_VARCHAR);
    auto vec_schema = schema_builder.build();

    ObjectPool pool;
    std::vector<std::string> in_values;
    for (int i = 0; i < 150; ++i) {
        in_values.push_back(fmt::format("not_found_{:03d}", i));
    }

    auto* predicate = pool.add(new_column_in_predicate(get_type_info(TYPE_VARCHAR), 0, in_values));
    PredicateAndNode pred_root;
    pred_root.add_child(PredicateColumnNode{predicate});

    SegmentReadOptions seg_opts;
    OlapReaderStatistics stats;
    seg_opts.fs = _fs;
    seg_opts.stats = &stats;
    seg_opts.tablet_schema = tablet_schema;
    seg_opts.pred_tree = PredicateTree::create(std::move(pred_root));

    auto chunk_iter = new_segment_iterator(segment, vec_schema, seg_opts);
    ASSERT_OK(chunk_iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS));
    ASSERT_OK(chunk_iter->init_output_schema(std::unordered_set<uint32_t>()));

    auto res_chunk = ChunkFactory::new_chunk(chunk_iter->output_schema(), chunk_size);
    auto st = chunk_iter->get_next(res_chunk.get());
    ASSERT_TRUE(st.is_end_of_file());
    ASSERT_EQ(res_chunk->num_rows(), 0);
}

// NOT IN predicate where no values match dictionary (non-nullable column) -> ALWAYS_TRUE.
TEST_F(SegmentIteratorTest, TestDictLookupBatchNotInListAlwaysTrue) {
    using namespace starrocks::test;

    const int num_distinct = 20;
    const size_t num_rows = 1000;

    std::vector<std::string> values(num_distinct);
    for (int i = 0; i < num_distinct; ++i) {
        values[i] = fmt::format("v_{:03d}", i);
    }
    auto slice_provider = [&](int32_t i) { return Slice(values[i % num_distinct]); };

    std::string file_name = kSegmentDir + "/dict_lookup_batch_notinlist_true";
    ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));

    TabletSchemaBuilder builder;
    std::shared_ptr<TabletSchema> tablet_schema = builder.create(1, false, TYPE_VARCHAR).set_length(32).build();

    SegmentWriterOptions opts;
    opts.num_rows_per_block = 10;
    SegmentWriter writer(std::move(wfile), 0, tablet_schema, opts);

    const int32_t chunk_size = config::vector_chunk_size;
    TabletDataBuilder data_builder(writer, tablet_schema, chunk_size, num_rows);
    ASSERT_OK(data_builder.append(0, slice_provider));
    ASSERT_OK(data_builder.finalize_footer());

    auto segment = *Segment::open(_fs, FileInfo{file_name}, 0, tablet_schema);
    ASSERT_EQ(segment->num_rows(), num_rows);

    VecSchemaBuilder schema_builder;
    schema_builder.add(0, "c0", TYPE_VARCHAR);
    auto vec_schema = schema_builder.build();

    ObjectPool pool;
    std::vector<std::string> not_in_values;
    for (int i = 0; i < 150; ++i) {
        not_in_values.push_back(fmt::format("not_found_{:03d}", i));
    }

    auto* predicate = pool.add(new_column_not_in_predicate(get_type_info(TYPE_VARCHAR), 0, not_in_values));
    PredicateAndNode pred_root;
    pred_root.add_child(PredicateColumnNode{predicate});

    SegmentReadOptions seg_opts;
    OlapReaderStatistics stats;
    seg_opts.fs = _fs;
    seg_opts.stats = &stats;
    seg_opts.tablet_schema = tablet_schema;
    seg_opts.pred_tree = PredicateTree::create(std::move(pred_root));

    auto chunk_iter = new_segment_iterator(segment, vec_schema, seg_opts);
    ASSERT_OK(chunk_iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS));
    ASSERT_OK(chunk_iter->init_output_schema(std::unordered_set<uint32_t>()));

    auto res_chunk = ChunkFactory::new_chunk(chunk_iter->output_schema(), chunk_size);
    size_t total = 0;
    while (true) {
        res_chunk->reset();
        auto st = chunk_iter->get_next(res_chunk.get());
        if (st.is_end_of_file()) break;
        ASSERT_OK(st);
        total += res_chunk->num_rows();
    }
    ASSERT_EQ(total, num_rows);
}

// Duplicate values in IN list should be handled correctly (dedup by dict code).
TEST_F(SegmentIteratorTest, TestDictLookupBatchDuplicateValues) {
    using namespace starrocks::test;

    const int num_distinct = 50;
    const size_t num_rows = 2000;

    std::vector<std::string> values(num_distinct);
    for (int i = 0; i < num_distinct; ++i) {
        values[i] = fmt::format("v_{:03d}", i);
    }
    auto slice_provider = [&](int32_t i) { return Slice(values[i % num_distinct]); };

    std::string file_name = kSegmentDir + "/dict_lookup_batch_duplicates";
    ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));

    TabletSchemaBuilder builder;
    std::shared_ptr<TabletSchema> tablet_schema = builder.create(1, false, TYPE_VARCHAR).set_length(32).build();

    SegmentWriterOptions opts;
    opts.num_rows_per_block = 10;
    SegmentWriter writer(std::move(wfile), 0, tablet_schema, opts);

    const int32_t chunk_size = config::vector_chunk_size;
    TabletDataBuilder data_builder(writer, tablet_schema, chunk_size, num_rows);
    ASSERT_OK(data_builder.append(0, slice_provider));
    ASSERT_OK(data_builder.finalize_footer());

    auto segment = *Segment::open(_fs, FileInfo{file_name}, 0, tablet_schema);
    ASSERT_EQ(segment->num_rows(), num_rows);

    VecSchemaBuilder schema_builder;
    schema_builder.add(0, "c0", TYPE_VARCHAR);
    auto vec_schema = schema_builder.build();

    ObjectPool pool;
    // Duplicates: v_000 appears 5 times, v_001 appears 3 times
    std::vector<std::string> in_values;
    for (int i = 0; i < 5; ++i) in_values.push_back(values[0]);
    for (int i = 0; i < 3; ++i) in_values.push_back(values[1]);
    for (int i = 2; i < 10; ++i) in_values.push_back(values[i]);
    for (int i = 0; i < 100; ++i) in_values.push_back(fmt::format("nf_{:03d}", i));

    auto* predicate = pool.add(new_column_in_predicate(get_type_info(TYPE_VARCHAR), 0, in_values));
    PredicateAndNode pred_root;
    pred_root.add_child(PredicateColumnNode{predicate});

    SegmentReadOptions seg_opts;
    OlapReaderStatistics stats;
    seg_opts.fs = _fs;
    seg_opts.stats = &stats;
    seg_opts.tablet_schema = tablet_schema;
    seg_opts.pred_tree = PredicateTree::create(std::move(pred_root));

    auto chunk_iter = new_segment_iterator(segment, vec_schema, seg_opts);
    ASSERT_OK(chunk_iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS));
    ASSERT_OK(chunk_iter->init_output_schema(std::unordered_set<uint32_t>()));

    auto res_chunk = ChunkFactory::new_chunk(chunk_iter->output_schema(), chunk_size);
    size_t total = 0;
    while (true) {
        res_chunk->reset();
        auto st = chunk_iter->get_next(res_chunk.get());
        if (st.is_end_of_file()) break;
        ASSERT_OK(st);
        size_t n = res_chunk->num_rows();
        total += n;
        auto* col = down_cast<const BinaryColumn*>(res_chunk->get_column_raw_ptr_by_index(0));
        for (size_t i = 0; i < n; ++i) {
            int idx = _extract_idx(col->get_slice(i), 2);
            ASSERT_LT(idx, 10) << "Unexpected v=" << col->get_slice(i).to_string();
        }
    }
    // 2000/50 = 40 each. 10 matching values -> 400
    ASSERT_EQ(total, 400);
}

// Verifies the reusable-segment-iterator path: a single underlying SegmentIterator, kept in a
// caller-owned slot, is driven for two independent scans. The second scan must go through
// reset_for_reuse() (not rebuild a fresh iterator) and still return the full result set.
TEST_F(SegmentIteratorTest, ReuseSegmentIteratorAcrossScans) {
    using namespace starrocks::test;

    std::string file_name = kSegmentDir + "/reusable_iterator";
    ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));
    SegmentWriterOptions opts;
    opts.num_rows_per_block = 10;
    TabletSchemaBuilder builder;
    std::shared_ptr<TabletSchema> tablet_schema =
            builder.create(1, false, TYPE_INT, true).create(2, false, TYPE_INT).build();
    SegmentWriter writer(std::move(wfile), 0, tablet_schema, opts);

    const int32_t chunk_size = config::vector_chunk_size;
    const size_t num_rows = 100;
    auto key_provider = [](int32_t i) { return i; };
    auto val_provider = [](int32_t i) { return i * 2; };
    TabletDataBuilder segment_data_builder(writer, tablet_schema, chunk_size, num_rows);
    ASSERT_OK(segment_data_builder.append(0, key_provider));
    ASSERT_OK(segment_data_builder.append(1, val_provider));
    ASSERT_OK(segment_data_builder.finalize_footer());

    auto segment = *Segment::open(_fs, FileInfo{file_name}, 0, tablet_schema);
    ASSERT_EQ(segment->num_rows(), num_rows);

    OlapReaderStatistics stats;
    VecSchemaBuilder schema_builder;
    schema_builder.add(0, "c0", TYPE_INT).add(1, "c1", TYPE_INT);
    auto vec_schema = schema_builder.build();

    auto make_opts = [&]() {
        SegmentReadOptions o;
        o.fs = _fs;
        o.stats = &stats;
        o.chunk_size = chunk_size;
        return o;
    };
    auto drain = [&](const ChunkIteratorPtr& it) -> size_t {
        auto chunk = ChunkFactory::new_chunk(it->output_schema(), chunk_size);
        size_t total = 0;
        while (true) {
            chunk->reset();
            auto st = it->get_next(chunk.get());
            if (st.is_end_of_file()) {
                break;
            }
            CHECK_OK(st);
            total += chunk->num_rows();
        }
        return total;
    };

    // Empty slot -> the first call builds the underlying SegmentIterator and stores it in the slot.
    ChunkIteratorPtr reusable_slot;
    ASSIGN_OR_ABORT(auto iter1, segment->new_reusable_iterator(vec_schema, vec_schema, make_opts(), &reusable_slot));
    ASSERT_NE(nullptr, reusable_slot.get());
    void* underlying = reusable_slot.get();
    ASSERT_EQ(num_rows, drain(iter1));
    // NonClosingChunkIterator: closing the returned iterator must NOT tear down the reused iterator.
    iter1->close();

    // Second scan reuses the same slot: new_reusable_iterator takes the reset_for_reuse() branch,
    // so the SAME underlying SegmentIterator instance re-drives the scan and returns all rows again.
    ASSIGN_OR_ABORT(auto iter2, segment->new_reusable_iterator(vec_schema, vec_schema, make_opts(), &reusable_slot));
    ASSERT_EQ(underlying, reusable_slot.get()) << "expected the slot's iterator to be reused, not rebuilt";
    ASSERT_EQ(num_rows, drain(iter2));
    iter2->close();

    // Third scan reuses the slot with a precomputed scan range (as the prepared-split seed supplies one).
    // This exercises SegmentReadStateCache + _apply_precomputed_scan_range: the reused iterator applies the
    // narrowed range instead of re-pruning, so it returns exactly the precomputed subset.
    const size_t precomputed_rows = 50;
    auto precomputed = std::make_shared<SparseRange<>>();
    precomputed->add(Range<rowid_t>(0, precomputed_rows));
    auto opts3 = make_opts();
    opts3.read_state_cache.scan_range = precomputed; // borrowed during the scan; must outlive iter3
    ASSIGN_OR_ABORT(auto iter3, segment->new_reusable_iterator(vec_schema, vec_schema, opts3, &reusable_slot));
    ASSERT_EQ(underlying, reusable_slot.get());
    ASSERT_EQ(precomputed_rows, drain(iter3));
    iter3->close();
}

// A reused iterator must not prune a column for the previous scan's inverted-index result. The first scan lets
// the index answer `c1 = 'b'`, erases the predicate and prunes c1, which is not an output column. The second scan
// reuses the iterator with a precomputed range: it skips the inverted-index stage and keeps the predicate, so it
// must read c1 again to evaluate it.
TEST_F(SegmentIteratorTest, ReusedIteratorDoesNotKeepInvertedIndexPrunedColumns) {
    using namespace starrocks::test;

    TabletSchemaPB pb;
    pb.set_keys_type(DUP_KEYS);
    pb.set_num_short_key_columns(1);
    pb.set_next_column_unique_id(2);
    auto* key = pb.add_column();
    key->set_unique_id(0);
    key->set_name("c0");
    key->set_type("INT");
    key->set_is_key(true);
    key->set_is_nullable(false);
    key->set_length(4);
    key->set_index_length(4);
    auto* value = pb.add_column();
    value->set_unique_id(1);
    value->set_name("c1");
    value->set_type("VARCHAR");
    value->set_is_key(false);
    value->set_is_nullable(false);
    value->set_length(32);
    auto* index = pb.add_table_indices();
    index->set_index_id(100);
    index->set_index_name("gin_c1");
    index->set_index_type(GIN);
    index->add_col_unique_id(1);
    index->set_index_properties(R"({"common_properties":{")" + INVERTED_IMP_KEY + R"(":")" + TYPE_BUILTIN + R"("}})");
    auto tablet_schema = std::make_shared<TabletSchema>(pb);

    const int32_t num_rows = 100;
    auto chunk = ChunkFactory::new_chunk(ChunkHelper::convert_schema(tablet_schema), num_rows);
    for (int32_t i = 0; i < num_rows; ++i) {
        chunk->get_column_by_index(0)->as_mutable_ptr()->append_datum(Datum(i));
        chunk->get_column_by_index(1)->as_mutable_ptr()->append_datum(Datum(Slice(i % 4 == 0 ? "b" : "a")));
    }
    auto segment = write_and_open_segment(_fs, kSegmentDir + "/reused_gin_pruned_column", tablet_schema, *chunk, 32);

    VecSchemaBuilder read_builder;
    read_builder.add(0, "c0", TYPE_INT).add(1, "c1", TYPE_VARCHAR);
    auto read_schema = read_builder.build();
    VecSchemaBuilder output_builder;
    output_builder.add(0, "c0", TYPE_INT);
    auto output_schema = output_builder.build();

    std::unique_ptr<ColumnPredicate> predicate(new_column_eq_predicate(get_type_info(TYPE_VARCHAR), 1, "b"));
    OlapReaderStatistics stats;
    auto make_opts = [&]() {
        PredicateAndNode pred_root;
        pred_root.add_child(PredicateColumnNode{predicate.get()});
        SegmentReadOptions o;
        o.fs = _fs;
        o.stats = &stats;
        o.tablet_schema = tablet_schema;
        o.pred_tree = PredicateTree::create(std::move(pred_root));
        o.enable_gin_filter = true;
        o.prune_column_after_index_filter = true;
        return o;
    };
    auto drain = [&](const ChunkIteratorPtr& it) {
        std::vector<int32_t> keys;
        auto res = ChunkFactory::new_chunk(it->output_schema(), config::vector_chunk_size);
        while (true) {
            res->reset();
            auto st = it->get_next(res.get());
            if (st.is_end_of_file()) {
                break;
            }
            CHECK_OK(st);
            for (size_t i = 0; i < res->num_rows(); ++i) {
                keys.push_back(res->get_column_by_id(0)->get(i).get_int32());
            }
        }
        return keys;
    };
    std::vector<int32_t> expected;
    for (int32_t i = 0; i < num_rows; i += 4) {
        expected.push_back(i);
    }

    ChunkIteratorPtr reusable_slot;
    ASSIGN_OR_ABORT(auto iter1,
                    segment->new_reusable_iterator(read_schema, output_schema, make_opts(), &reusable_slot));
    ASSERT_EQ(expected, drain(iter1));
    ASSERT_GT(stats.rows_gin_filtered, 0) << "the first scan must be answered by the inverted index";
    iter1->close();
    void* underlying = reusable_slot.get();

    auto precomputed = std::make_shared<SparseRange<>>();
    precomputed->add(Range<rowid_t>(0, num_rows));
    auto opts2 = make_opts();
    opts2.read_state_cache.scan_range = precomputed; // borrowed during the scan; must outlive iter2
    ASSIGN_OR_ABORT(auto iter2, segment->new_reusable_iterator(read_schema, output_schema, opts2, &reusable_slot));
    ASSERT_EQ(underlying, reusable_slot.get());
    ASSERT_EQ(expected, drain(iter2));
    iter2->close();
}

// A reused iterator keeps its column files open across the scans it serves, and their statistics are cumulative. Each
// flush -- at the end of a scan, when the slot is rebuilt, at close -- adds only what was read since the last one, so
// every scan reports its own IO and nothing is counted twice. The column files, opened lazily on the first read, are
// attributed to the work that built the iterator when the options carry no remote read context.
TEST_F(SegmentIteratorTest, ReusedIteratorFlushesStreamStatsOnce) {
    using namespace starrocks::test;

    // The cumulative counters every stream reports, relative to what was reported when it was opened.
    static int64_t g_reported = 0;
    class CumulativeStatsStream : public io::SeekableInputStreamWrapper {
    public:
        explicit CumulativeStatsStream(std::unique_ptr<RandomAccessFile> file)
                : io::SeekableInputStreamWrapper(std::move(file)), _base(g_reported) {}

        StatusOr<std::unique_ptr<io::NumericStatistics>> get_numeric_statistics() override {
            auto stats = std::make_unique<io::NumericStatistics>();
            const int64_t v = g_reported - _base;
            stats->append(kBytesReadRemote, v);
            stats->append(kIOCountRemote, v / 10);
            stats->append(kIONsReadRemote, 1000 * v);
            stats->append(kRemoteQueueWaitNs, 20 * v);
            stats->append(kRemoteFillWaitNs, 30 * v);
            stats->append(kRemoteFillJoins, v / 50);
            return stats;
        }

    private:
        const int64_t _base;
    };
    class CumulativeStatsFileSystem : public MemoryFileSystem {
    public:
        using MemoryFileSystem::new_random_access_file;
        StatusOr<std::unique_ptr<RandomAccessFile>> new_random_access_file(const RandomAccessFileOptions& opts,
                                                                           const std::string& path) override {
            ++opened;
            opened_with.push_back(opts.remote_read);
            ASSIGN_OR_RETURN(auto file, MemoryFileSystem::new_random_access_file(opts, path));
            return std::make_unique<RandomAccessFile>(std::make_shared<CumulativeStatsStream>(std::move(file)), path);
        }
        int opened = 0;
        std::vector<RemoteReadContext> opened_with;
    };

    auto fs = std::make_shared<CumulativeStatsFileSystem>();
    const std::string file_name = "/reused_iterator_stats.dat";
    ASSIGN_OR_ABORT(auto wfile, fs->new_writable_file(file_name));
    TabletSchemaBuilder builder;
    std::shared_ptr<TabletSchema> tablet_schema =
            builder.create(1, false, TYPE_INT, true).create(2, false, TYPE_INT).build();
    SegmentWriter writer(std::move(wfile), 0, tablet_schema, SegmentWriterOptions{});
    const int32_t chunk_size = config::vector_chunk_size;
    TabletDataBuilder data(writer, tablet_schema, chunk_size, 100);
    ASSERT_OK(data.append(0, [](int32_t i) { return i; }));
    ASSERT_OK(data.append(1, [](int32_t i) { return i * 2; }));
    ASSERT_OK(data.finalize_footer());
    auto segment = *Segment::open(fs, FileInfo{file_name}, 0, tablet_schema);

    VecSchemaBuilder schema_builder;
    schema_builder.add(0, "c0", TYPE_INT).add(1, "c1", TYPE_INT);
    auto vec_schema = schema_builder.build();
    OlapReaderStatistics stats;
    SegmentReadOptions read_opts;
    read_opts.fs = fs;
    read_opts.stats = &stats;
    read_opts.chunk_size = chunk_size;
    auto drain = [&](const ChunkIteratorPtr& it) {
        auto chunk = ChunkFactory::new_chunk(it->output_schema(), chunk_size);
        while (true) {
            chunk->reset();
            auto st = it->get_next(chunk.get());
            if (st.is_end_of_file()) {
                break;
            }
            CHECK_OK(st);
        }
    };

    g_reported = 0;
    fs->opened_with.clear();
    const auto query = RemoteReadContext::for_query(3, 4, 5, 6);
    ChunkIteratorPtr slot;
    ChunkIteratorPtr scan;
    {
        ScopedRemoteReadContext scope(query);
        ASSIGN_OR_ABORT(scan, segment->new_reusable_iterator(vec_schema, vec_schema, read_opts, &slot));
    }
    // The column files are opened here, outside the scope that built the iterator.
    drain(scan);
    scan->close();
    const int opened = fs->opened;
    ASSERT_GT(opened, 0);
    ASSERT_FALSE(fs->opened_with.empty());
    for (const auto& ctx : fs->opened_with) {
        EXPECT_TRUE(ctx.is_set);
        EXPECT_EQ(RemoteReadContext::Workload::QUERY, ctx.workload);
        EXPECT_EQ(query.group_id, ctx.group_id);
        EXPECT_EQ(query.group_config_version, ctx.group_config_version);
        EXPECT_EQ(query.flow_id, ctx.flow_id);
    }

    // End of the first scan. Only the column files report through the iterator, one per column.
    g_reported = 100;
    flush_segment_iterator_io_stats(slot.get());
    const int64_t files = stats.compressed_bytes_read_remote / 100;
    ASSERT_EQ(2, files);
    EXPECT_EQ(100 * files, stats.compressed_bytes_read_remote);
    EXPECT_EQ(10 * files, stats.io_count_remote);
    EXPECT_EQ(100000 * files, stats.io_ns_remote);
    EXPECT_EQ(2000 * files, stats.remote_io_queue_wait_ns);
    EXPECT_EQ(3000 * files, stats.remote_io_fill_wait_ns);
    EXPECT_EQ(2 * files, stats.remote_io_fill_joins);
    // A second flush with nothing read in between adds nothing.
    flush_segment_iterator_io_stats(slot.get());
    EXPECT_EQ(100 * files, stats.compressed_bytes_read_remote);

    // The second scan reuses the iterator and its files; the scan's statistics start from zero, as
    // LakeDataSource::release_for_reuse() resets them after reporting.
    stats = OlapReaderStatistics();
    ASSIGN_OR_ABORT(scan, segment->new_reusable_iterator(vec_schema, vec_schema, read_opts, &slot));
    drain(scan);
    scan->close();
    ASSERT_EQ(opened, fs->opened);
    g_reported = 150;
    flush_segment_iterator_io_stats(slot.get());
    EXPECT_EQ(50 * files, stats.compressed_bytes_read_remote);
    EXPECT_EQ(5 * files, stats.io_count_remote);

    // close() reports only the rest.
    g_reported = 170;
    slot->close();
    EXPECT_EQ(70 * files, stats.compressed_bytes_read_remote);
    EXPECT_EQ(7 * files, stats.io_count_remote);
    EXPECT_EQ(70000 * files, stats.io_ns_remote);
    EXPECT_EQ(1400 * files, stats.remote_io_queue_wait_ns);
    EXPECT_EQ(2100 * files, stats.remote_io_fill_wait_ns);
    // flush_segment_iterator_io_stats() ignores an iterator that is not a segment iterator.
    flush_segment_iterator_io_stats(scan.get());

    // An iterator that is not reused is never flushed before close(), which adds all its files read.
    stats = OlapReaderStatistics();
    auto plain = segment->new_iterator(vec_schema, read_opts);
    ASSERT_OK(plain.status());
    drain(*plain);
    g_reported = 230;
    (*plain)->close();
    EXPECT_EQ(60 * files, stats.compressed_bytes_read_remote);
    EXPECT_EQ(6 * files, stats.io_count_remote);
}

// Reusing a slot whose predicate column layout differs from the first scan must rebuild the underlying
// iterator, not reset it: the stored schema was reordered (predicate columns first) for the first scan, and
// reusing that stale ordering would mis-map predicate columns. Here scan 1 filters c1 and scan 2 filters c2,
// so the reorder differs; the slot must be rebuilt and each scan must return its own correct row count.
TEST_F(SegmentIteratorTest, ReuseRebuildsWhenPredicateLayoutChanges) {
    using namespace starrocks::test;

    std::string file_name = kSegmentDir + "/reusable_pred_layout";
    ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));
    SegmentWriterOptions opts;
    opts.num_rows_per_block = 10;
    TabletSchemaBuilder builder;
    std::shared_ptr<TabletSchema> tablet_schema =
            builder.create(1, false, TYPE_INT, true).create(2, false, TYPE_INT).create(3, false, TYPE_INT).build();
    SegmentWriter writer(std::move(wfile), 0, tablet_schema, opts);

    const int32_t chunk_size = config::vector_chunk_size;
    const size_t num_rows = 100;
    auto k_provider = [](int32_t i) { return i; };       // c0 key: 0..99
    auto c1_provider = [](int32_t i) { return i % 10; }; // c1 == 5 -> 10 rows
    auto c2_provider = [](int32_t i) { return i % 20; }; // c2 == 7 -> 5 rows
    TabletDataBuilder segment_data_builder(writer, tablet_schema, chunk_size, num_rows);
    ASSERT_OK(segment_data_builder.append(0, k_provider));
    ASSERT_OK(segment_data_builder.append(1, c1_provider));
    ASSERT_OK(segment_data_builder.append(2, c2_provider));
    ASSERT_OK(segment_data_builder.finalize_footer());

    auto segment = *Segment::open(_fs, FileInfo{file_name}, 0, tablet_schema);
    ASSERT_EQ(segment->num_rows(), num_rows);

    OlapReaderStatistics stats;
    VecSchemaBuilder schema_builder;
    schema_builder.add(0, "c0", TYPE_INT).add(1, "c1", TYPE_INT).add(2, "c2", TYPE_INT);
    auto vec_schema = schema_builder.build();

    // Predicate on a single (non-key) column, so reorder_schema() moves it to the front and the schema
    // ordering depends on which column is filtered.
    auto make_pred_opts = [&](ColumnId cid, const std::string& value, std::unique_ptr<ColumnPredicate>& holder) {
        holder.reset(new_column_eq_predicate(get_type_info(TYPE_INT), cid, value));
        PredicateAndNode root;
        root.add_child(PredicateColumnNode{holder.get()});
        SegmentReadOptions o;
        o.fs = _fs;
        o.stats = &stats;
        o.chunk_size = chunk_size;
        o.enable_predicate_col_late_materialize = true;
        o.pred_tree = PredicateTree::create(std::move(root));
        return o;
    };
    auto drain = [&](const ChunkIteratorPtr& it) -> size_t {
        CHECK_OK(it->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS));
        CHECK_OK(it->init_output_schema(std::unordered_set<uint32_t>()));
        auto chunk = ChunkFactory::new_chunk(it->output_schema(), chunk_size);
        size_t total = 0;
        while (true) {
            chunk->reset();
            auto st = it->get_next(chunk.get());
            if (st.is_end_of_file()) {
                break;
            }
            CHECK_OK(st);
            total += chunk->num_rows();
        }
        return total;
    };

    ChunkIteratorPtr reusable_slot;

    // First scan filters c1 -> reorder_schema puts c1 first.
    std::unique_ptr<ColumnPredicate> pred_c1;
    auto opts_c1 = make_pred_opts(1, "5", pred_c1);
    ASSIGN_OR_ABORT(auto iter_c1, segment->new_reusable_iterator(vec_schema, vec_schema, opts_c1, &reusable_slot));
    void* first_slot = reusable_slot.get();
    ASSERT_NE(nullptr, first_slot);
    ASSERT_EQ(10u, drain(iter_c1));
    iter_c1->close();

    // Second scan filters c2: the predicate layout no longer matches the stored schema, so the slot must be
    // rebuilt (different underlying iterator) and still return c2's correct row count.
    std::unique_ptr<ColumnPredicate> pred_c2;
    auto opts_c2 = make_pred_opts(2, "7", pred_c2);
    ASSIGN_OR_ABORT(auto iter_c2, segment->new_reusable_iterator(vec_schema, vec_schema, opts_c2, &reusable_slot));
    ASSERT_NE(first_slot, reusable_slot.get()) << "predicate layout changed -> slot must be rebuilt";
    ASSERT_EQ(5u, drain(iter_c2));
    iter_c2->close();
}

// Directly exercises the exported seed/rowid helpers used by the lake prepared-split seed path:
// get_prepared_pruned_row_ranges (seed pruning), block_aligned_rowid_range_from_seek_ranges and
// segment_seek_ranges_to_rowid_ranges (key-range -> rowid-range resolution), for both the empty-range
// fast paths and a non-empty key range that drives the block-aligned bound lookups.
TEST_F(SegmentIteratorTest, PreparedRowRangeAndSeekHelpers) {
    using namespace starrocks::test;

    // block_aligned_rowid_range_from_seek_ranges / segment_seek_ranges_to_rowid_ranges re-derive the
    // FileSystem from the segment's stored path via FileSystemFactory::CreateSharedFromString, so the
    // segment must live on a real (posix) path -- the in-memory MemoryFileSystem the other cases use is
    // invisible to the derived posix fs. Write it under a private temp dir and clean it up.
    const std::string dir = "/tmp/sr_prepared_row_range_helpers";
    const std::string file_name = dir + "/seg.dat";
    ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString(file_name));
    (void)fs->delete_dir_recursive(dir);
    ASSERT_OK(fs->create_dir_recursive(dir));
    DeferOp cleanup([&] { (void)fs->delete_dir_recursive(dir); });

    TabletSchemaBuilder builder;
    std::shared_ptr<TabletSchema> tablet_schema =
            builder.create(1, false, TYPE_INT, true).create(2, false, TYPE_INT).build();
    const size_t num_rows = 100;
    auto written_schema = ChunkHelper::convert_schema(tablet_schema);
    auto chunk = ChunkFactory::new_chunk(written_schema, num_rows);
    for (int32_t row = 0; row < num_rows; ++row) {
        chunk->get_column_by_index(0)->as_mutable_ptr()->append_datum(Datum(row));
        chunk->get_column_by_index(1)->as_mutable_ptr()->append_datum(Datum(row * 2));
    }
    auto segment = write_and_open_segment(fs, file_name, tablet_schema, *chunk, 10);
    ASSERT_EQ(segment->num_rows(), num_rows);

    OlapReaderStatistics stats;
    VecSchemaBuilder schema_builder;
    schema_builder.add(0, "c0", TYPE_INT).add(1, "c1", TYPE_INT);
    auto vec_schema = schema_builder.build();

    // get_prepared_pruned_row_ranges: no predicate -> the seed pruning keeps every row.
    {
        SegmentReadOptions o;
        o.fs = fs;
        o.stats = &stats;
        o.chunk_size = config::vector_chunk_size;
        o.tablet_schema = tablet_schema;
        ASSIGN_OR_ABORT(auto pruned, get_prepared_pruned_row_ranges(segment, vec_schema, o));
        ASSERT_EQ(num_rows, pruned.span_size());
    }

    // Empty-range fast paths: no key bounds -> both helpers cover the whole segment without an index lookup.
    ASSIGN_OR_ABORT(auto full_block_range, block_aligned_rowid_range_from_seek_ranges(segment.get(), {}));
    ASSERT_EQ(num_rows, full_block_range.span_size());
    ASSIGN_OR_ABORT(auto empty_rowid_ranges, segment_seek_ranges_to_rowid_ranges(segment, {}, LakeIOOptions{}));
    ASSERT_TRUE(empty_rowid_ranges.empty());

    // A non-empty key range [10, 50) on the key column drives the short-key bound lookups.
    // block_aligned_rowid_range_from_seek_ranges requires the index to be loaded first (per its contract);
    // segment_seek_ranges_to_rowid_ranges loads it internally.
    LakeIOOptions io_opts{.fill_data_cache = false};
    ASSERT_OK(segment->load_index());
    // The SeekTuple key column must carry the segment's short-key length (INT index_length = 4). Without it
    // short_key_encode emits only a marker byte and every bound collapses to the same block (empty window).
    auto key_field = std::make_shared<Field>(0, "c0", TYPE_INT, -1, -1, false);
    key_field->set_uid(0);
    key_field->set_is_key(true);
    key_field->set_short_key_length(4);
    Schema key_schema({key_field});
    std::vector<SeekRange> seek_ranges;
    seek_ranges.emplace_back(SeekTuple(key_schema, {Datum(10)}), SeekTuple(key_schema, {Datum(50)}));
    seek_ranges.back().set_inclusive_lower(true);

    // The block-aligned window is a non-empty subset of the segment (keys 10..49 live in blocks of 10 rows).
    ASSIGN_OR_ABORT(auto block_range, block_aligned_rowid_range_from_seek_ranges(segment.get(), seek_ranges));
    ASSERT_GT(block_range.span_size(), 0u);
    ASSERT_LE(block_range.span_size(), num_rows);

    // One resolved rowid range per input SeekRange.
    ASSIGN_OR_ABORT(auto rowid_ranges, segment_seek_ranges_to_rowid_ranges(segment, seek_ranges, io_opts));
    ASSERT_EQ(1u, rowid_ranges.size());
    ASSERT_TRUE(rowid_ranges.front().has_value());
    EXPECT_EQ(Range<>(10, 50), *rowid_ranges.front());
}

// A stream-provided IO snapshot must reach the footer and short-key index statistics exactly once,
// including both the local and remote parts. MemoryFileSystem itself does not report an IO breakdown.
TEST_F(SegmentIteratorTest, FooterAndIndexReadsReportStreamStatsOnce) {
    using namespace starrocks::test;

    class ReadStatsStream : public io::SeekableInputStreamWrapper {
    public:
        explicit ReadStatsStream(std::unique_ptr<RandomAccessFile> file)
                : io::SeekableInputStreamWrapper(std::move(file)) {}

        io::IoStatsSnapshot get_io_stats_snapshot() const override {
            return {.bytes_read_local_disk = 128,
                    .bytes_read_remote = 256,
                    .io_count_local_disk = 2,
                    .io_count_remote = 3,
                    .io_ns_read_local_disk = 1000,
                    .io_ns_read_remote = 2000,
                    .remote_queue_wait_ns = 400,
                    .remote_fill_wait_ns = 500,
                    .remote_fill_joins = 1};
        }
    };
    class ReadStatsFileSystem : public MemoryFileSystem {
    public:
        StatusOr<std::unique_ptr<RandomAccessFile>> new_random_access_file(const RandomAccessFileOptions& opts,
                                                                           const std::string& path) override {
            ASSIGN_OR_RETURN(auto file, MemoryFileSystem::new_random_access_file(opts, path));
            return std::make_unique<RandomAccessFile>(std::make_shared<ReadStatsStream>(std::move(file)), path);
        }
    };

    auto fs = std::make_shared<ReadStatsFileSystem>();
    const std::string file_name = "/prepare_read_stats.dat";
    ASSIGN_OR_ABORT(auto wfile, fs->new_writable_file(file_name));
    TabletSchemaBuilder builder;
    std::shared_ptr<TabletSchema> tablet_schema =
            builder.create(1, false, TYPE_INT, true).create(2, false, TYPE_INT).build();
    SegmentWriter writer(std::move(wfile), 0, tablet_schema, SegmentWriterOptions{});
    TabletDataBuilder data(writer, tablet_schema, config::vector_chunk_size, 100);
    ASSERT_OK(data.append(0, [](int32_t i) { return i; }));
    ASSERT_OK(data.append(1, [](int32_t i) { return i * 2; }));
    ASSERT_OK(data.finalize_footer());
    auto segment = std::make_shared<Segment>(fs, FileInfo{file_name}, 0, tablet_schema, nullptr);

    auto expect_stream_stats = [](const OlapReaderStatistics& stats) {
        EXPECT_EQ(128, stats.compressed_bytes_read_local_disk);
        EXPECT_EQ(256, stats.compressed_bytes_read_remote);
        EXPECT_EQ(384, stats.compressed_bytes_read);
        EXPECT_EQ(2, stats.io_count_local_disk);
        EXPECT_EQ(3, stats.io_count_remote);
        EXPECT_EQ(5, stats.io_count);
        EXPECT_EQ(1000, stats.io_ns_read_local_disk);
        EXPECT_EQ(2000, stats.io_ns_remote);
        EXPECT_GT(stats.io_ns, 0);
        // The remote read scheduler's waits of footer and index reads reach the scan statistics too.
        EXPECT_EQ(400, stats.remote_io_queue_wait_ns);
        EXPECT_EQ(500, stats.remote_io_fill_wait_ns);
        EXPECT_EQ(1, stats.remote_io_fill_joins);
    };
    LakeIOOptions io_opts;
    io_opts.use_page_cache = false;
    OlapReaderStatistics footer_stats;
    ASSERT_OK(segment->open(nullptr, nullptr, io_opts, &footer_stats));
    EXPECT_EQ(1, footer_stats.segments_opened);
    EXPECT_EQ(100, segment->num_rows());
    expect_stream_stats(footer_stats);
    OlapReaderStatistics index_stats;
    ASSERT_OK(segment->load_index(io_opts, &index_stats));
    EXPECT_EQ(0, index_stats.segments_opened);
    EXPECT_EQ(1, index_stats.io_count_request);
    expect_stream_stats(index_stats);

    OlapReaderStatistics repeated_stats;
    ASSERT_OK(segment->open(nullptr, nullptr, io_opts, &repeated_stats));
    ASSERT_OK(segment->load_index(io_opts, &repeated_stats));
    EXPECT_EQ(0, repeated_stats.segments_opened);
    EXPECT_EQ(0, repeated_stats.io_count);
    EXPECT_EQ(0, repeated_stats.compressed_bytes_read);
    EXPECT_EQ(0, repeated_stats.io_ns);
    EXPECT_EQ(0, repeated_stats.io_count_request);
    EXPECT_EQ(0, repeated_stats.remote_io_queue_wait_ns);

    // Corrupt real footer/index bytes after writing a valid segment. Reads before the parse error
    // still reach the caller; an unsuccessful footer open must not count as an opened segment.
    ASSIGN_OR_ABORT(auto original_file, fs->new_random_access_file(RandomAccessFileOptions{}, file_name));
    ASSIGN_OR_ABORT(auto original_bytes, original_file->read_all());
    SegmentFooterPB original_footer;
    ASSERT_TRUE(Segment::parse_segment_footer(original_file.get(), &original_footer, nullptr, nullptr).ok());
    auto write_corrupt_file = [&](const std::string& path, size_t offset) {
        std::string bytes = original_bytes;
        ASSERT_LT(offset, bytes.size());
        bytes[offset] ^= 1;
        ASSIGN_OR_ABORT(auto file, fs->new_writable_file(path));
        ASSERT_OK(file->append(Slice(bytes)));
        ASSERT_OK(file->close());
    };
    const std::string bad_footer_path = "/bad_prepare_footer.dat";
    ASSERT_NO_FATAL_FAILURE(write_corrupt_file(bad_footer_path, original_bytes.size() - 1));
    auto bad_footer = std::make_shared<Segment>(fs, FileInfo{bad_footer_path}, 0, tablet_schema, nullptr);
    OlapReaderStatistics failed_footer_stats;
    EXPECT_TRUE(bad_footer->open(nullptr, nullptr, io_opts, &failed_footer_stats).is_corruption());
    EXPECT_EQ(0, failed_footer_stats.segments_opened);
    expect_stream_stats(failed_footer_stats);

    const std::string bad_index_path = "/bad_prepare_index.dat";
    ASSERT_NO_FATAL_FAILURE(write_corrupt_file(bad_index_path, original_footer.short_key_index_page().offset()));
    auto bad_index = std::make_shared<Segment>(fs, FileInfo{bad_index_path}, 0, tablet_schema, nullptr);
    ASSERT_OK(bad_index->open(nullptr, nullptr, io_opts));
    OlapReaderStatistics failed_index_stats;
    EXPECT_TRUE(bad_index->load_index(io_opts, &failed_index_stats).is_corruption());
    EXPECT_EQ(1, failed_index_stats.io_count_request);
    expect_stream_stats(failed_index_stats);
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
    EXPECT_EQ(1, stats.segments_opened);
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
    auto chunk = ChunkFactory::new_chunk(scan_schema, config::vector_chunk_size);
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
    EXPECT_EQ(1, scan_stats.segments_opened);
}

// load_index and segment_seek_ranges_to_rowid_ranges report their reads to the statistics they are given:
// the short key index page to the call that loads it, the key column pages to the range resolution.
TEST_F(SegmentIteratorTest, IndexLoadAndSeekRangeResolutionReportTheirReads) {
    using namespace starrocks::test;

    // segment_seek_ranges_to_rowid_ranges derives its FileSystem from the segment path, so the segment
    // has to live on a real (posix) path.
    const std::string dir = "/tmp/sr_index_load_and_seek_reads";
    const std::string file_name = dir + "/seg.dat";
    ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString(file_name));
    (void)fs->delete_dir_recursive(dir);
    ASSERT_OK(fs->create_dir_recursive(dir));
    DeferOp cleanup([&] { (void)fs->delete_dir_recursive(dir); });

    TabletSchemaBuilder builder;
    std::shared_ptr<TabletSchema> tablet_schema =
            builder.create(1, false, TYPE_INT, true).create(2, false, TYPE_INT).build();
    const size_t num_rows = 100;
    auto write_schema = ChunkHelper::convert_schema(tablet_schema);
    auto chunk = ChunkFactory::new_chunk(write_schema, num_rows);
    for (int32_t i = 0; i < num_rows; ++i) {
        chunk->get_column_by_index(0)->as_mutable_ptr()->append_datum(Datum(i));
        chunk->get_column_by_index(1)->as_mutable_ptr()->append_datum(Datum(i * 2));
    }
    // Write both columns together so each short-key index entry describes the same row.
    auto segment = write_and_open_segment(fs, file_name, tablet_schema, *chunk, 10);
    ASSERT_EQ(num_rows, segment->num_rows());

    // Only the call that loads the index reads its page.
    OlapReaderStatistics index_stats;
    ASSERT_OK(segment->load_index(LakeIOOptions{}, &index_stats));
    EXPECT_EQ(1, index_stats.total_pages_num);
    EXPECT_EQ(1, index_stats.io_count_request);
    EXPECT_GT(index_stats.compressed_bytes_read_request, 0);
    EXPECT_GT(index_stats.io_ns, 0);
    OlapReaderStatistics reload_stats;
    ASSERT_OK(segment->load_index(LakeIOOptions{}, &reload_stats));
    EXPECT_EQ(0, reload_stats.total_pages_num);
    EXPECT_EQ(0, reload_stats.io_count_request);

    Schema key_schema(std::vector<FieldPtr>{write_schema.field(0)});
    std::vector<SeekRange> seek_ranges;
    seek_ranges.emplace_back(SeekTuple(key_schema, {Datum(10)}), SeekTuple(key_schema, {Datum(50)}));
    seek_ranges.back().set_inclusive_lower(true);

    // The exact bounds are found by reading the key column.
    OlapReaderStatistics seek_stats;
    ASSIGN_OR_ABORT(auto rowid_ranges,
                    segment_seek_ranges_to_rowid_ranges(segment, seek_ranges, LakeIOOptions{}, &seek_stats));
    ASSERT_EQ(1u, rowid_ranges.size());
    ASSERT_TRUE(rowid_ranges[0].has_value());
    EXPECT_EQ(10, rowid_ranges[0]->begin());
    EXPECT_EQ(50, rowid_ranges[0]->end());
    EXPECT_GT(seek_stats.io_count_request, 0);
    EXPECT_GT(seek_stats.compressed_bytes_read_request, 0);
    EXPECT_GT(seek_stats.io_ns, 0);
}

// A primary-key tablet's range is expressed over its key columns. When the sort key is separate,
// the segment is not ordered that way, so the range cannot be turned into a rowid interval --
// feeding it to the short-key binary search compares an INT datum against a VARCHAR sort column and
// throws bad_variant_access out of the scan, which on the publish path aborts the BE. The iterator
// must skip the narrowing and return every row instead.
TEST_F(SegmentIteratorTest, tablet_range_skipped_when_pk_sort_key_is_separate) {
    using namespace starrocks::test;
    constexpr int64_t kNumRows = 100;
    constexpr uint32_t kRowsPerBlock = 10;

    auto schema = make_pk_varchar_sortkey_schema();
    ASSERT_TRUE(schema->has_separate_sort_key());

    auto write_schema = ChunkHelper::convert_schema(schema);
    auto chunk = ChunkFactory::new_chunk(write_schema, kNumRows);
    auto cols = chunk->columns();
    for (int64_t i = 0; i < kNumRows; ++i) {
        // Rows are appended in sort-key order (s2 ascending); k1 runs the other way, so no rowid
        // interval matches a k1 range.
        cols[0]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(kNumRows - i)));
        cols[1]->as_mutable_ptr()->append_datum(Datum(Slice(fmt::format("s{}", 1000000 + i))));
        cols[2]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(0)));
    }
    auto segment =
            write_and_open_segment(_fs, kSegmentDir + "/separate_sortkey_range.dat", schema, *chunk, kRowsPerBlock);

    auto read_schema = ChunkHelper::convert_schema(schema);
    Schema key_schema(std::vector<FieldPtr>{read_schema.field(0)});

    SegmentReadOptions seg_opts;
    seg_opts.fs = _fs;
    OlapReaderStatistics stats;
    seg_opts.stats = &stats;
    seg_opts.tablet_schema = schema;
    // The range is over k1, the key column -- the space a split's tablet range lives in.
    seg_opts.tablet_range = SeekRange(SeekTuple(key_schema, {Datum(1)}), SeekTuple(key_schema, {Datum(5)}));
    seg_opts.tablet_range->set_inclusive_lower(true);

    ASSIGN_OR_ABORT(auto iter, segment->new_iterator(read_schema, seg_opts));
    ASSERT_OK(iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS));

    int64_t total = 0;
    while (true) {
        auto out = ChunkFactory::new_chunk(iter->schema(), kRowsPerBlock);
        auto st = iter->get_next(out.get());
        if (st.is_end_of_file()) break;
        ASSERT_OK(st);
        total += out->num_rows();
    }
    // Not narrowed: the whole segment is scanned, and nothing threw.
    ASSERT_EQ(kNumRows, total);
}

// The counterpart: a duplicate-key tablet encodes its range over the sort key itself, so the
// narrowing stays well-defined there and must keep happening. Range distribution allows a DUP table
// any ORDER BY, so this shape is not hypothetical.
TEST_F(SegmentIteratorTest, tablet_range_still_narrows_without_primary_key) {
    using namespace starrocks::test;
    constexpr int64_t kNumRows = 100;
    constexpr uint32_t kRowsPerBlock = 10;

    auto schema = make_varchar_leading_sortkey_schema();
    ASSERT_TRUE(schema->has_separate_sort_key());
    ASSERT_NE(KeysType::PRIMARY_KEYS, schema->keys_type());

    auto write_schema = ChunkHelper::convert_schema(schema);
    auto chunk = ChunkFactory::new_chunk(write_schema, kNumRows);
    auto cols = chunk->columns();
    for (int64_t i = 0; i < kNumRows; ++i) {
        cols[0]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(kNumRows - i)));
        cols[1]->as_mutable_ptr()->append_datum(Datum(Slice(fmt::format("s{}", 1000000 + i))));
        cols[2]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(0)));
    }
    auto segment = write_and_open_segment(_fs, kSegmentDir + "/dup_sortkey_range.dat", schema, *chunk, kRowsPerBlock);

    auto read_schema = ChunkHelper::convert_schema(schema);
    // The range is over s2, the leading sort column -- the space a non-PK tablet range lives in.
    Schema sort_key_schema;
    sort_key_schema.append_sort_key_idx(1);
    sort_key_schema.append(read_schema.field(1));

    SegmentReadOptions seg_opts;
    seg_opts.fs = _fs;
    OlapReaderStatistics stats;
    seg_opts.stats = &stats;
    seg_opts.tablet_schema = schema;
    const std::string lower = "s1000000";
    const std::string upper = fmt::format("s{}", 1000000 + kNumRows / 2);
    seg_opts.tablet_range = SeekRange(SeekTuple(sort_key_schema, {Datum(Slice(lower))}),
                                      SeekTuple(sort_key_schema, {Datum(Slice(upper))}));
    seg_opts.tablet_range->set_inclusive_lower(true);

    ASSIGN_OR_ABORT(auto iter, segment->new_iterator(read_schema, seg_opts));
    ASSERT_OK(iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS));

    int64_t total = 0;
    while (true) {
        auto out = ChunkFactory::new_chunk(iter->schema(), kRowsPerBlock);
        auto st = iter->get_next(out.get());
        if (st.is_end_of_file()) break;
        ASSERT_OK(st);
        total += out->num_rows();
    }
    ASSERT_LT(total, kNumRows);
}

namespace {

class GroupedCountingStream : public io::SeekableInputStreamWrapper {
public:
    GroupedCountingStream(std::unique_ptr<RandomAccessFile> file, int64_t* bytes)
            : SeekableInputStreamWrapper(std::move(file)), _bytes(bytes) {}
    Status read_at_fully(int64_t offset, void* out, int64_t count) override {
        RETURN_IF_ERROR(SeekableInputStreamWrapper::read_at_fully(offset, out, count));
        *_bytes += count;
        return Status::OK();
    }
    StatusOr<int64_t> read_at(int64_t offset, void* out, int64_t count) override {
        ASSIGN_OR_RETURN(auto n, SeekableInputStreamWrapper::read_at(offset, out, count));
        *_bytes += n;
        return n;
    }

private:
    int64_t* _bytes;
};

class GroupedCountingFileSystem : public MemoryFileSystem {
public:
    StatusOr<std::unique_ptr<RandomAccessFile>> new_random_access_file(const RandomAccessFileOptions& opts,
                                                                       const std::string& path) override {
        ASSIGN_OR_RETURN(auto file, MemoryFileSystem::new_random_access_file(opts, path));
        auto stream = std::make_shared<GroupedCountingStream>(std::move(file), &bytes);
        return std::make_unique<RandomAccessFile>(std::move(stream), path);
    }
    int64_t bytes = 0;
};

SeekRange grouped_test_range(const Schema& schema, int64_t lo, int64_t hi) {
    Schema key_schema(std::vector<FieldPtr>{schema.field(0)});
    SeekRange result(SeekTuple(key_schema, {Datum(lo)}), SeekTuple(key_schema, {Datum(hi)}));
    result.set_inclusive_lower(true);
    return result;
}

std::vector<int64_t> grouped_read_keys(const ChunkIteratorPtr& iterator) {
    std::vector<int64_t> keys;
    auto chunk = ChunkFactory::new_chunk(iterator->schema(), 128);
    while (true) {
        chunk->reset();
        auto status = iterator->get_next(chunk.get());
        if (status.is_end_of_file()) break;
        CHECK_OK(status);
        for (size_t i = 0; i < chunk->num_rows(); ++i) keys.push_back(chunk->get(i)[0].get_int64());
    }
    iterator->close();
    return keys;
}

} // namespace

TEST_F(SegmentIteratorTest, GroupedTaskIntersectsQueryUnionAndPhysicalRange) {
    auto schema =
            std::shared_ptr<TabletSchema>(test::TabletSchemaBuilder().create(0, false, TYPE_BIGINT, true).build());
    auto read_schema = ChunkHelper::convert_schema(schema);
    auto chunk = ChunkFactory::new_chunk(read_schema, 20);
    for (int64_t i = 0; i < 10; ++i) {
        chunk->get_column_by_index(0)->as_mutable_ptr()->append_datum(Datum(i));
        chunk->get_column_by_index(0)->as_mutable_ptr()->append_datum(Datum(i));
    }
    auto segment = test::write_and_open_segment(_fs, kSegmentDir + "/grouped", schema, *chunk, 2);
    OlapReaderStatistics stats;
    SegmentReadOptions opts;
    opts.fs = _fs;
    opts.stats = &stats;
    opts.ranges = {grouped_test_range(read_schema, 0, 3), grouped_test_range(read_schema, 6, 10)};
    opts.tablet_range = grouped_test_range(read_schema, 2, 8);
    opts.task_range = grouped_test_range(read_schema, 1, 7);
    ASSIGN_OR_ABORT(auto iter, segment->new_iterator(read_schema, opts));
    EXPECT_EQ((std::vector<int64_t>{2, 2, 6, 6}), grouped_read_keys(iter));
    opts.task_range = grouped_test_range(read_schema, 3, 6);
    ASSIGN_OR_ABORT(iter, segment->new_iterator(read_schema, opts));
    EXPECT_TRUE(grouped_read_keys(iter).empty());
    opts.task_range.reset();
    ASSIGN_OR_ABORT(iter, segment->new_iterator(read_schema, opts));
    EXPECT_EQ((std::vector<int64_t>{2, 2, 6, 6, 7, 7}), grouped_read_keys(iter));
}

TEST_F(SegmentIteratorTest, GroupedTaskRejectsPreparedCacheAndReuse) {
    auto schema =
            std::shared_ptr<TabletSchema>(test::TabletSchemaBuilder().create(0, false, TYPE_BIGINT, true).build());
    auto read_schema = ChunkHelper::convert_schema(schema);
    auto chunk = ChunkFactory::new_chunk(read_schema, 10);
    for (int64_t i = 0; i < 10; ++i) chunk->get_column_by_index(0)->as_mutable_ptr()->append_datum(Datum(i));
    auto segment = test::write_and_open_segment(_fs, kSegmentDir + "/grouped_reuse", schema, *chunk, 2);
    OlapReaderStatistics stats;
    SegmentReadOptions opts;
    opts.fs = _fs;
    opts.stats = &stats;
    ChunkIteratorPtr slot;
    ASSIGN_OR_ABORT(auto plain, segment->new_reusable_iterator(read_schema, read_schema, opts, &slot));
    EXPECT_EQ(10, grouped_read_keys(plain).size());
    opts.task_range = grouped_test_range(read_schema, 1, 5);
    auto reused = segment->new_reusable_iterator(read_schema, read_schema, opts, &slot);
    EXPECT_TRUE(reused.status().is_not_supported()) << reused.status();
    slot->close();
    opts.read_state_cache.scan_range = std::make_shared<SparseRange<>>(Range<>(0, 10));
    ASSIGN_OR_ABORT(auto cached, segment->new_iterator(read_schema, opts));
    chunk->reset();
    auto status = cached->get_next(chunk.get());
    EXPECT_TRUE(status.is_not_supported()) << status;
    cached->close();
    EXPECT_TRUE(get_prepared_pruned_row_ranges(segment, read_schema, opts).status().is_not_supported());
}

// The filesystem counts real data/index reads: a row-correct full-scan-then-filter would still
// read almost a full file per clip. Boundary pages may overlap and are measured, not forbidden.
TEST_F(SegmentIteratorTest, GroupedTaskReadsClippedPagesInsteadOfRepeatedFullSegments) {
    auto fs = std::make_shared<GroupedCountingFileSystem>();
    ASSERT_OK(fs->create_dir(kSegmentDir));
    const auto saved_page_size = config::data_page_size;
    config::data_page_size = 1024;
    DeferOp restore([&] { config::data_page_size = saved_page_size; });
    auto schema = std::shared_ptr<TabletSchema>(
            test::TabletSchemaBuilder().create(0, false, TYPE_BIGINT, true).create(1, false, TYPE_BIGINT).build());
    auto read_schema = ChunkHelper::convert_schema(schema);
    constexpr int64_t n = 32768;
    auto chunk = ChunkFactory::new_chunk(read_schema, n);
    for (int64_t i = 0; i < n; ++i) {
        chunk->get_column_by_index(0)->as_mutable_ptr()->append_datum(Datum(i));
        chunk->get_column_by_index(1)->as_mutable_ptr()->append_datum(Datum(int64_t(i * 1234567891011LL)));
    }
    auto segment = test::write_and_open_segment(fs, kSegmentDir + "/grouped_io", schema, *chunk, 128);
    OlapReaderStatistics stats;
    SegmentReadOptions opts;
    opts.fs = fs;
    opts.stats = &stats;
    opts.use_page_cache = false;
    fs->bytes = 0;
    ASSIGN_OR_ABORT(auto all, segment->new_iterator(read_schema, opts));
    EXPECT_EQ(n, grouped_read_keys(all).size());
    const auto full_bytes = fs->bytes;
    ASSERT_GT(full_bytes, 0);
    fs->bytes = 0;
    std::vector<int64_t> actual;
    for (int64_t i = 0; i < 4; ++i) {
        opts.task_range = grouped_test_range(read_schema, i * n / 4, (i + 1) * n / 4);
        ASSIGN_OR_ABORT(auto iter, segment->new_iterator(read_schema, opts));
        auto keys = grouped_read_keys(iter);
        ASSERT_EQ(n / 4, keys.size());
        EXPECT_EQ(i * n / 4, keys.front());
        EXPECT_EQ((i + 1) * n / 4 - 1, keys.back());
        actual.insert(actual.end(), keys.begin(), keys.end());
    }
    ASSERT_EQ(n, actual.size());
    for (int64_t i = 0; i < n; ++i) ASSERT_EQ(i, actual[i]);
    RecordProperty("ordinary_read_bytes", full_bytes);
    RecordProperty("four_clip_read_bytes", fs->bytes);
    EXPECT_LT(fs->bytes, full_bytes * 2) << "Allow boundary/index overhead, reject four full reads";
}

// A grouped physical child must not read global boundary pages outside its rowid window.
TEST_F(SegmentIteratorTest, GroupedRowidChildrenAvoidDisjointBoundaryPageReads) {
    auto fs = std::make_shared<GroupedCountingFileSystem>();
    ASSERT_OK(fs->create_dir(kSegmentDir));
    const auto saved_page_size = config::data_page_size;
    config::data_page_size = 1024;
    DeferOp restore([&] { config::data_page_size = saved_page_size; });
    auto schema =
            std::shared_ptr<TabletSchema>(test::TabletSchemaBuilder().create(0, false, TYPE_BIGINT, true).build());
    auto read_schema = ChunkHelper::convert_schema(schema);
    constexpr int64_t n = 8192;
    auto chunk = ChunkFactory::new_chunk(read_schema, n);
    for (int64_t i = 0; i < n; ++i) chunk->get_column_by_index(0)->as_mutable_ptr()->append_datum(Datum(i));
    auto segment = test::write_and_open_segment(fs, kSegmentDir + "/grouped_rowid_io", schema, *chunk, 32);
    ASSERT_OK(segment->load_index());
    for (const auto& window : {Range<>(512, 640), Range<>(6400, 6528)}) {
        OlapReaderStatistics stats;
        SegmentReadOptions opts;
        opts.fs = fs;
        opts.stats = &stats;
        opts.use_page_cache = false;
        opts.rowid_range_option = std::make_shared<SparseRange<>>(window);
        // Prime reusable column/index state only at the child's own page, not at either clip boundary.
        ASSIGN_OR_ABORT(auto prime, segment->new_iterator(read_schema, opts));
        ASSERT_EQ(128, grouped_read_keys(prime).size());
        opts.tablet_range = grouped_test_range(read_schema, 2048, 4096);
        opts.task_range = grouped_test_range(read_schema, 2200, 3800);
        fs->bytes = 0;
        ASSIGN_OR_ABORT(auto child, segment->new_iterator(read_schema, opts));
        EXPECT_TRUE(grouped_read_keys(child).empty());
        EXPECT_EQ(0, fs->bytes) << "Short-key bounds already prove that this child is outside both clips";
    }
}

TEST_F(SegmentIteratorTest, GroupedRowidChildrenPreserveSparseQueryAndOwnershipIntersection) {
    auto schema = std::shared_ptr<TabletSchema>(
            test::TabletSchemaBuilder().create(0, false, TYPE_BIGINT, true).create(1, false, TYPE_BIGINT).build());
    auto read_schema = ChunkHelper::convert_schema(schema);
    auto chunk = ChunkFactory::new_chunk(read_schema, 128);
    for (int64_t row = 0; row < 128; ++row) {
        chunk->get_column_by_index(0)->as_mutable_ptr()->append_datum(Datum(row / 4));
        chunk->get_column_by_index(1)->as_mutable_ptr()->append_datum(Datum(row));
    }
    auto segment = test::write_and_open_segment(_fs, kSegmentDir + "/grouped_rowid_sparse", schema, *chunk, 4);
    OlapReaderStatistics stats;
    SegmentReadOptions opts;
    opts.fs = _fs;
    opts.stats = &stats;
    opts.use_page_cache = false;
    opts.rowid_range_option =
            std::make_shared<SparseRange<>>(std::initializer_list<Range<>>{{16, 48}, {60, 78}, {82, 96}});
    opts.ranges = {grouped_test_range(read_schema, 18, 32), grouped_test_range(read_schema, 0, 10)};
    opts.tablet_range = grouped_test_range(read_schema, 8, 21);
    opts.task_range = grouped_test_range(read_schema, 9, 22);
    auto read_rows = [&] {
        ASSIGN_OR_ABORT(auto iterator, segment->new_iterator(read_schema, opts));
        auto out = ChunkFactory::new_chunk(iterator->schema(), 128);
        std::vector<int64_t> rows;
        while (true) {
            out->reset();
            auto status = iterator->get_next(out.get());
            if (status.is_end_of_file()) break;
            CHECK_OK(status);
            for (size_t i = 0; i < out->num_rows(); ++i) rows.push_back(out->get(i)[1].get_int64());
        }
        iterator->close();
        std::sort(rows.begin(), rows.end());
        return rows;
    };
    EXPECT_EQ((std::vector<int64_t>{36, 37, 38, 39, 72, 73, 74, 75, 76, 77, 82, 83}), read_rows());
    // Reversed sparse ranges still need a conservative envelope for exact ownership seeks.
    opts.rowid_range_option->split_and_reverse(opts.rowid_range_option->size(), 128);
    OlapReaderStatistics reverse_stats;
    auto reverse_opts = opts;
    reverse_opts.stats = &reverse_stats;
    // OSS initializes on the first read. Keep each batch within one sparse range.
    reverse_opts.chunk_size = 1;
    ASSIGN_OR_ABORT(auto reversed, segment->new_iterator(read_schema, reverse_opts));
    auto reversed_chunk = ChunkFactory::new_chunk(read_schema, 1);
    std::vector<int64_t> reversed_rows;
    while (true) {
        reversed_chunk->reset();
        auto status = reversed->get_next(reversed_chunk.get());
        if (status.is_end_of_file()) break;
        ASSERT_OK(status);
        ASSERT_EQ(1, reversed_chunk->num_rows());
        reversed_rows.push_back(reversed_chunk->get(0)[1].get_int64());
    }
    std::sort(reversed_rows.begin(), reversed_rows.end());
    EXPECT_EQ((std::vector<int64_t>{36, 37, 38, 39, 72, 73, 74, 75, 76, 77, 82, 83}), reversed_rows);
    EXPECT_EQ(44, reverse_stats.rows_after_key_range);
    reversed->close();

    opts.ranges.clear();
    opts.rowid_range_option = std::make_shared<SparseRange<>>(Range<>(19, 25));
    opts.tablet_range = grouped_test_range(read_schema, 0, 32);
    opts.task_range = grouped_test_range(read_schema, 5, 6);
    opts.task_range->set_inclusive_lower(false);
    opts.task_range->set_inclusive_upper(true);
    EXPECT_EQ((std::vector<int64_t>{24}), read_rows());
    opts.task_range = grouped_test_range(read_schema, 4, 5);
    opts.task_range->set_inclusive_upper(true);
    EXPECT_EQ((std::vector<int64_t>{19, 20, 21, 22, 23}), read_rows());

    opts.task_range = SeekRange(SeekTuple(), grouped_test_range(read_schema, 0, 5).upper());
    EXPECT_EQ((std::vector<int64_t>{19}), read_rows());
    opts.task_range = SeekRange(grouped_test_range(read_schema, 6, 7).lower(), SeekTuple());
    opts.task_range->set_inclusive_lower(true);
    EXPECT_EQ((std::vector<int64_t>{24}), read_rows());
    opts.rowid_range_option = std::make_shared<SparseRange<>>();
    EXPECT_TRUE(read_rows().empty());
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

namespace {

// Records, for every file opened, the read buffer asked for and the pages read through the file, and fails the reads
// that cover the byte at `fail_read_at`.
class BufferRecordingFileSystem final : public MemoryFileSystem {
public:
    struct Open {
        int64_t buffer_size = 0;
        // (offset, size) of every positioned read; PageIO reads a page in one.
        std::vector<std::pair<int64_t, int64_t>> reads;
    };

    using MemoryFileSystem::new_random_access_file;
    StatusOr<std::unique_ptr<RandomAccessFile>> new_random_access_file(const RandomAccessFileOptions& opts,
                                                                       const std::string& path) override {
        ASSIGN_OR_RETURN(auto file, MemoryFileSystem::new_random_access_file(opts, path));
        auto open = std::make_shared<Open>();
        open->buffer_size = opts.buffer_size;
        opens.push_back(open);
        auto stream = std::make_shared<RecordingStream>(std::move(file), std::move(open), &fail_read_at);
        return std::make_unique<RandomAccessFile>(std::move(stream), path);
    }

    std::vector<std::shared_ptr<Open>> opens;
    // The offset of a byte no read may cover; -1 for none.
    int64_t fail_read_at = -1;

private:
    class RecordingStream final : public io::SeekableInputStreamWrapper {
    public:
        RecordingStream(std::unique_ptr<RandomAccessFile> file, std::shared_ptr<Open> open, const int64_t* fail_read_at)
                : SeekableInputStreamWrapper(std::move(file)), _open(std::move(open)), _fail_read_at(fail_read_at) {}
        Status read_at_fully(int64_t offset, void* out, int64_t count) override {
            RETURN_IF_ERROR(_record(offset, count));
            return SeekableInputStreamWrapper::read_at_fully(offset, out, count);
        }
        StatusOr<int64_t> read_at(int64_t offset, void* out, int64_t count) override {
            RETURN_IF_ERROR(_record(offset, count));
            return SeekableInputStreamWrapper::read_at(offset, out, count);
        }

    private:
        Status _record(int64_t offset, int64_t count) {
            _open->reads.emplace_back(offset, count);
            if (offset <= *_fail_read_at && *_fail_read_at < offset + count) {
                return Status::IOError(fmt::format("injected read error at {}", *_fail_read_at));
            }
            return Status::OK();
        }

        std::shared_ptr<Open> _open;
        const int64_t* _fail_read_at;
    };
};

// The ordinal index pages of `reader` and of its sub readers, leaving out those that are a column's only data page.
void collect_ordinal_index_pages(const ColumnReader* reader, std::set<std::pair<int64_t, int64_t>>* pages) {
    const auto& roots = reader->index_root_pages();
    if (roots.ordinal.size > 0 && !roots.ordinal_root_is_data) {
        pages->emplace(roots.ordinal.offset, roots.ordinal.size);
    }
    if (reader->sub_readers() != nullptr) {
        for (const auto& sub_reader : *reader->sub_readers()) {
            collect_ordinal_index_pages(sub_reader.get(), pages);
        }
    }
}

// Reads every row of `segment` through `read_schema` as a compaction pass does, each column stream opened with
// `buffer_size`, and hands each row to `check`.
template <typename Check>
Status read_segment_rows(const std::shared_ptr<Segment>& segment, const std::shared_ptr<FileSystem>& fs,
                         const TabletSchemaSPtr& read_schema, int64_t buffer_size, const Check& check,
                         int32_t* num_rows) {
    OlapReaderStatistics stats;
    SegmentReadOptions opts;
    opts.fs = fs;
    opts.stats = &stats;
    opts.use_page_cache = false;
    opts.tablet_schema = read_schema;
    opts.lake_io_opts.buffer_size = buffer_size;
    ASSIGN_OR_RETURN(auto iter, segment->new_iterator(ChunkHelper::convert_schema(read_schema), opts));
    DeferOp close_iter([&] { iter->close(); });
    RETURN_IF_ERROR(iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS));
    auto out = ChunkFactory::new_chunk(iter->schema(), 128);
    *num_rows = 0;
    while (true) {
        out->reset();
        auto st = iter->get_next(out.get());
        if (st.is_end_of_file()) {
            return Status::OK();
        }
        RETURN_IF_ERROR(st);
        for (size_t r = 0; r < out->num_rows(); ++r) {
            check((*num_rows)++, out->get(r));
        }
    }
}

} // namespace

// A compaction pass sizes one read buffer for every column stream it opens (LakeIOOptions::buffer_size), and when the
// data cache does not hold the file a stream fetches a whole buffer at each miss. So each stream gets no more than the
// pages of its column. A column without sub columns has its ordinal index read through a file of its own, never
// through its stream. A column with sub columns whose ordinal indexes are not loaded yet keeps the whole buffer and
// loads them through its stream, where one fetch takes adjacent index pages; once they are loaded, its stream gets no
// more than its pages either. A full read goes through every page of a column, so the pages a stream read add up to
// what its buffer may hold.
TEST_F(SegmentIteratorTest, ColumnStreamBufferIsCutToColumnPages) {
    auto fs = std::make_shared<BufferRecordingFileSystem>();
    ASSERT_OK(fs->create_dir(kSegmentDir));
    // Small pages, so that a few thousand rows give every column several of them.
    const auto saved_page_size = config::data_page_size;
    config::data_page_size = 1024;
    DeferOp restore([&] { config::data_page_size = saved_page_size; });

    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(DUP_KEYS);
    schema_pb.set_num_short_key_columns(1);
    schema_pb.set_next_column_unique_id(6);
    auto add_column = [&](int32_t uid, const std::string& name, const std::string& type, bool nullable,
                          int32_t length) {
        auto* column = schema_pb.add_column();
        column->set_unique_id(uid);
        column->set_name(name);
        column->set_type(type);
        column->set_is_key(uid == 0);
        column->set_is_nullable(nullable);
        column->set_length(length);
        if (uid == 0) {
            column->set_index_length(length);
        }
        column->set_aggregation("NONE");
        return column;
    };
    add_column(0, "k", "INT", false, 4);
    add_column(1, "v_bigint", "BIGINT", true, 8);
    // Dictionary encoded: the dictionary page is read after the first data page.
    add_column(2, "v_varchar", "VARCHAR", true, 64);
    auto* element = add_column(3, "v_array", "ARRAY", true, 24)->add_children_columns();
    element->set_unique_id(4);
    element->set_name("element");
    element->set_type("INT");
    element->set_is_key(false);
    element->set_is_nullable(true);
    element->set_length(4);
    element->set_aggregation("NONE");
    auto write_schema = TabletSchema::create(schema_pb);
    // Added after the segment was written, so it is read as its default value.
    add_column(5, "v_added", "INT", true, 4)->set_default_value("7");
    auto read_schema = TabletSchema::create(schema_pb);

    std::vector<std::string> words;
    for (int i = 0; i < 64; ++i) {
        words.push_back("word_" + std::to_string(i));
    }
    auto bigint_of = [](int32_t i) { return i % 7 == 0 ? Datum() : Datum(int64_t{i} * 1000003); };
    auto varchar_of = [&](int32_t i) { return i % 11 == 0 ? Datum() : Datum(Slice(words[i % words.size()])); };
    auto array_of = [](int32_t i) {
        if (i % 13 == 0) {
            return Datum();
        }
        DatumArray elements;
        for (int32_t e = 0; e < i % 4; ++e) {
            elements.emplace_back(Datum(i + e));
        }
        return Datum(elements);
    };
    auto check_row = [&](int32_t row, const DatumTuple& values) {
        ASSERT_EQ(row, values[0].get_int32());
        const auto bigint = bigint_of(row);
        ASSERT_EQ(bigint.is_null(), values[1].is_null());
        if (!bigint.is_null()) {
            ASSERT_EQ(bigint.get_int64(), values[1].get_int64());
        }
        const auto varchar = varchar_of(row);
        ASSERT_EQ(varchar.is_null(), values[2].is_null());
        if (!varchar.is_null()) {
            ASSERT_EQ(varchar.get_slice(), values[2].get_slice());
        }
        const auto array = array_of(row);
        ASSERT_EQ(array.is_null(), values[3].is_null());
        if (!array.is_null()) {
            ASSERT_EQ(array.get_array().size(), values[3].get_array().size());
            for (size_t e = 0; e < array.get_array().size(); ++e) {
                ASSERT_EQ(array.get_array()[e].get_int32(), values[3].get_array()[e].get_int32());
            }
        }
        ASSERT_EQ(7, values[4].get_int32());
    };

    // One data page per column, then several.
    for (int32_t num_rows : {50, 2000}) {
        SCOPED_TRACE(num_rows);
        const std::string path = kSegmentDir + "/stream_buffer_" + std::to_string(num_rows);
        auto chunk = ChunkFactory::new_chunk(ChunkHelper::convert_schema(write_schema), num_rows);
        for (int32_t i = 0; i < num_rows; ++i) {
            chunk->get_column_by_index(0)->as_mutable_ptr()->append_datum(Datum(i));
            chunk->get_column_by_index(1)->as_mutable_ptr()->append_datum(bigint_of(i));
            chunk->get_column_by_index(2)->as_mutable_ptr()->append_datum(varchar_of(i));
            chunk->get_column_by_index(3)->as_mutable_ptr()->append_datum(array_of(i));
        }
        (void)test::write_and_open_segment(fs, path, write_schema, *chunk, 128);

        for (int64_t buffer_size : {int64_t{1} << 20, int64_t{4096}, int64_t{-1}}) {
            SCOPED_TRACE(buffer_size);
            // Fresh column readers, none of whose ordinal indexes is loaded yet.
            ASSIGN_OR_ABORT(auto segment, Segment::open(fs, FileInfo{path}, 0, write_schema));
            std::set<std::pair<int64_t, int64_t>> scalar_index_pages;
            for (int32_t uid = 0; uid < 3; ++uid) {
                collect_ordinal_index_pages(segment->column_with_uid(uid), &scalar_index_pages);
            }
            std::set<std::pair<int64_t, int64_t>> array_index_pages;
            collect_ordinal_index_pages(segment->column_with_uid(3), &array_index_pages);
            // With a single data page, a column's ordinal index is made from the footer.
            ASSERT_EQ(num_rows > 50, !scalar_index_pages.empty());
            ASSERT_EQ(num_rows > 50, !array_index_pages.empty());
            ASSERT_EQ(scalar_index_pages.empty(), segment->column_with_uid(0)->read_footprint().has_value());
            ASSERT_EQ(array_index_pages.empty(), segment->column_with_uid(3)->read_footprint().has_value());

            // The first read finds no ordinal index of the segment loaded, the second finds all of them loaded.
            for (bool loaded : {false, true}) {
                SCOPED_TRACE(loaded);
                fs->opens.clear();
                int32_t rows_read = 0;
                ASSERT_OK(read_segment_rows(segment, fs, read_schema, buffer_size, check_row, &rows_read));
                ASSERT_EQ(num_rows, rows_read);

                if (buffer_size <= 0) {
                    // A read that sizes no buffer opens one file per column, each with that size, as before.
                    EXPECT_EQ(5u, fs->opens.size());
                    for (const auto& open : fs->opens) {
                        EXPECT_EQ(buffer_size, open->buffer_size);
                    }
                    continue;
                }
                int64_t column_streams = 0;
                int64_t default_streams = 0;
                int64_t index_files = 0;
                int64_t whole_buffer_streams = 0;
                for (const auto& open : fs->opens) {
                    const std::set<std::pair<int64_t, int64_t>> pages(open->reads.begin(), open->reads.end());
                    if (open->buffer_size == 0) {
                        if (pages.empty()) {
                            ++default_streams;
                        } else {
                            // Read page by page: the ordinal index of each column without sub columns once, and
                            // nothing else.
                            ++index_files;
                            EXPECT_EQ(scalar_index_pages, pages);
                            EXPECT_EQ(pages.size(), open->reads.size());
                        }
                        continue;
                    }
                    ++column_streams;
                    int64_t page_bytes = 0;
                    size_t array_index_reads = 0;
                    for (const auto& page : pages) {
                        EXPECT_EQ(0u, scalar_index_pages.count(page)) << "ordinal index read at " << page.first;
                        if (array_index_pages.count(page) > 0) {
                            ++array_index_reads;
                        } else {
                            page_bytes += page.second;
                        }
                    }
                    if (array_index_reads > 0) {
                        // The stream of the ARRAY column, through which its iterator loaded the ordinal indexes of
                        // all the sub columns: the whole buffer.
                        ++whole_buffer_streams;
                        EXPECT_EQ(array_index_pages.size(), array_index_reads);
                        EXPECT_EQ(buffer_size, open->buffer_size);
                    } else {
                        EXPECT_EQ(std::min(buffer_size, page_bytes), open->buffer_size);
                    }
                }
                EXPECT_EQ(4, column_streams);
                EXPECT_EQ(1, default_streams);
                const bool first_multi_page_read = !loaded && num_rows > 50;
                EXPECT_EQ(first_multi_page_read ? 1 : 0, index_files);
                EXPECT_EQ(first_multi_page_read ? 1 : 0, whole_buffer_streams);
                EXPECT_TRUE(segment->column_with_uid(0)->read_footprint().has_value());
                EXPECT_TRUE(segment->column_with_uid(3)->read_footprint().has_value());
            }
        }
    }
}

// A field dropped from a STRUCT column (fast schema evolution) stays in the segments written before, and a read
// through the new schema skips it. Sizing the stream buffer of the column leaves the ordinal index of the dropped
// field unread too, so a read error there does not fail a read -- a compaction -- that does not need the field. A read
// error in the ordinal index of a field the read needs still fails it.
TEST_F(SegmentIteratorTest, ColumnStreamBufferLeavesDroppedStructFieldUnread) {
    auto fs = std::make_shared<BufferRecordingFileSystem>();
    ASSERT_OK(fs->create_dir(kSegmentDir));
    // Small pages, so that each field has several of them and an ordinal index page of its own.
    const auto saved_page_size = config::data_page_size;
    config::data_page_size = 1024;
    DeferOp restore([&] { config::data_page_size = saved_page_size; });

    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(DUP_KEYS);
    schema_pb.set_num_short_key_columns(1);
    schema_pb.set_next_column_unique_id(4);
    auto* key = schema_pb.add_column();
    key->set_unique_id(0);
    key->set_name("k");
    key->set_type("INT");
    key->set_is_key(true);
    key->set_is_nullable(false);
    key->set_length(4);
    key->set_index_length(4);
    key->set_aggregation("NONE");
    auto* s = schema_pb.add_column();
    s->set_unique_id(1);
    s->set_name("s");
    s->set_type("STRUCT");
    s->set_is_key(false);
    s->set_is_nullable(true);
    s->set_aggregation("NONE");
    for (const auto& [uid, name] : {std::pair<int32_t, std::string>{2, "a"}, std::pair<int32_t, std::string>{3, "b"}}) {
        auto* field = s->add_children_columns();
        field->set_unique_id(uid);
        field->set_name(name);
        field->set_type("INT");
        field->set_is_key(false);
        field->set_is_nullable(true);
        field->set_length(4);
        field->set_aggregation("NONE");
    }
    auto write_schema = TabletSchema::create(schema_pb);
    // ALTER TABLE ... MODIFY COLUMN s DROP FIELD b
    s->mutable_children_columns()->RemoveLast();
    auto read_schema = TabletSchema::create(schema_pb);

    const int32_t num_rows = 2000;
    auto chunk = ChunkFactory::new_chunk(ChunkHelper::convert_schema(write_schema), num_rows);
    for (int32_t i = 0; i < num_rows; ++i) {
        chunk->get_column_by_index(0)->as_mutable_ptr()->append_datum(Datum(i));
        chunk->get_column_by_index(1)->as_mutable_ptr()->append_datum(Datum(DatumStruct{Datum(i * 3), Datum(i * 5)}));
    }
    const std::string path = kSegmentDir + "/dropped_struct_field";
    (void)test::write_and_open_segment(fs, path, write_schema, *chunk, 128);

    // The offsets of the ordinal index pages of a and b.
    int64_t field_index_offsets[2];
    {
        ASSIGN_OR_ABORT(auto segment, Segment::open(fs, FileInfo{path}, 0, write_schema));
        const auto* sub_readers = segment->column_with_uid(1)->sub_readers();
        // a, b and the null flags of the STRUCT.
        ASSERT_EQ(3u, sub_readers->size());
        for (int f = 0; f < 2; ++f) {
            const auto& roots = (*sub_readers)[f]->index_root_pages();
            ASSERT_FALSE(roots.ordinal_root_is_data);
            field_index_offsets[f] = roots.ordinal.offset;
        }
    }

    for (int failing_field : {1, 0}) {
        SCOPED_TRACE(failing_field);
        // Fresh column readers, as a compaction opens an input segment with the schema it was written with.
        ASSIGN_OR_ABORT(auto segment, Segment::open(fs, FileInfo{path}, 0, write_schema));
        fs->opens.clear();
        fs->fail_read_at = field_index_offsets[failing_field];
        DeferOp no_more_failures([&] { fs->fail_read_at = -1; });
        int32_t rows_read = 0;
        auto st = read_segment_rows(
                segment, fs, read_schema, int64_t{1} << 20,
                [&](int32_t row, const DatumTuple& values) {
                    ASSERT_EQ(row, values[0].get_int32());
                    ASSERT_FALSE(values[1].is_null());
                    ASSERT_EQ(1u, values[1].get_struct().size());
                    ASSERT_EQ(row * 3, values[1].get_struct()[0].get_int32());
                },
                &rows_read);
        if (failing_field == 0) {
            EXPECT_FALSE(st.ok());
            continue;
        }
        ASSERT_OK(st);
        EXPECT_EQ(num_rows, rows_read);
        for (const auto& open : fs->opens) {
            for (const auto& [offset, size] : open->reads) {
                EXPECT_FALSE(offset <= field_index_offsets[1] && field_index_offsets[1] < offset + size)
                        << "ordinal index of the dropped field read at " << offset;
            }
        }
    }
}

TEST_F(SegmentIteratorTest, DictColumnRuntimeFilterPredicateVersionRefresh) {
    ObjectPool pool;
    auto dict_words = BinaryColumn::create();
    dict_words->append(Slice(""));
    dict_words->append(Slice("m_word"));
    dict_words->append(Slice("z_word"));

    auto* rf = MinMaxRuntimeFilter<TYPE_VARCHAR>::create_with_range<false>(&pool, Slice("z_word"), true, false);
    ASSERT_NE(rf, nullptr);
    EXPECT_EQ(rf->rf_version(), 0);

    DictColumnRuntimeFilterPredicate pred(0, dict_words, rf, /*is_nullable=*/false);
    ASSERT_OK(pred.init());
    EXPECT_FALSE(pred.is_always_false());
    ASSERT_EQ(pred._dict_codes_selection.size(), 3);
    EXPECT_EQ(pred._dict_codes_selection[0], 1);
    EXPECT_EQ(pred._dict_codes_selection[1], 1);
    EXPECT_EQ(pred._dict_codes_selection[2], 1);

    auto* narrower = MinMaxRuntimeFilter<TYPE_VARCHAR>::create_with_range<false>(&pool, Slice("a_word"), true, false);
    rf->intersect(narrower);
    EXPECT_GT(rf->rf_version(), 0);

    ASSERT_OK(pred.refresh_if_updated());
    EXPECT_FALSE(pred.is_always_false());
    ASSERT_EQ(pred._dict_codes_selection.size(), 3);
    EXPECT_EQ(pred._dict_codes_selection[0], 1);
    EXPECT_EQ(pred._dict_codes_selection[1], 0);
    EXPECT_EQ(pred._dict_codes_selection[2], 0);
}

TEST_F(SegmentIteratorTest, DictColumnRuntimeFilterStaticMaskAndNullableSemantics) {
    ObjectPool pool;
    auto dict_words = BinaryColumn::create();
    dict_words->append(Slice(""));
    dict_words->append(Slice("m_word"));
    dict_words->append(Slice("z_word"));

    auto* rf = MinMaxRuntimeFilter<TYPE_VARCHAR>::create_with_range<false>(&pool, Slice("z_word"), true, false);
    DictColumnRuntimeFilterPredicate pred(0, dict_words, rf, /*is_nullable=*/false);
    // Static dict mask representing `SearchPhrase <> ''` (excludes code 0 = "").
    Filter static_mask = {0, 1, 1};
    pred.set_static_dict_mask(static_mask, /*is_nullable=*/false);
    ASSERT_OK(pred.init());
    EXPECT_FALSE(pred.is_always_false());
    ASSERT_EQ(pred._dict_codes_selection.size(), 3);
    EXPECT_EQ(pred._dict_codes_selection[0], 0);
    EXPECT_EQ(pred._dict_codes_selection[1], 1);
    EXPECT_EQ(pred._dict_codes_selection[2], 1);

    // Tighten RF to <= "a_word" (has_null == false).
    // RF alone matches code 0 (""), and static_mask matches codes {1, 2}, so their intersection is [0, 0, 0].
    auto* narrower = MinMaxRuntimeFilter<TYPE_VARCHAR>::create_with_range<false>(&pool, Slice("a_word"), true, false);
    rf->intersect(narrower);
    ASSERT_OK(pred.refresh_if_updated());
    EXPECT_TRUE(pred.is_always_false());
    EXPECT_EQ(pred._dict_codes_selection[0], 0);
    EXPECT_EQ(pred._dict_codes_selection[1], 0);
    EXPECT_EQ(pred._dict_codes_selection[2], 0);

    auto code_col = Int32Column::create();
    code_col->append(0);
    code_col->append(1);
    code_col->append(2);
    Filter sel = {1, 1, 1};
    ASSERT_OK(pred.evaluate(code_col.get(), sel.data(), 0, 3));
    EXPECT_EQ(sel[0], 0);
    EXPECT_EQ(sel[1], 0);
    EXPECT_EQ(sel[2], 0);

    // Nullable column with rf->insert_null() (rf->has_null() == true):
    // Even when 0 dictionary words survive [0, 0, 0], is_always_false() MUST be false because NULL rows pass.
    auto* null_rf = MinMaxRuntimeFilter<TYPE_VARCHAR>::create_with_range<false>(&pool, Slice("a_word"), true, true);
    ASSERT_TRUE(null_rf->has_null());
    DictColumnRuntimeFilterPredicate nullable_pred(0, dict_words, null_rf, /*is_nullable=*/true);
    nullable_pred.set_static_dict_mask(static_mask, /*is_nullable=*/true);
    ASSERT_OK(nullable_pred.init());
    EXPECT_FALSE(nullable_pred.is_always_false());

    auto nullable_codes = Int32Column::create();
    nullable_codes->append(0);
    nullable_codes->append(1);
    nullable_codes->append(0); // backing code for NULL row
    auto null_map = NullColumn::create();
    null_map->append(0);
    null_map->append(0);
    null_map->append(1);
    auto nullable_col = NullableColumn::create(std::move(nullable_codes), std::move(null_map));

    Filter nullable_sel = {1, 1, 1};
    ASSERT_OK(nullable_pred.evaluate(nullable_col.get(), nullable_sel.data(), 0, 3));
    EXPECT_EQ(nullable_sel[0], 0);
    EXPECT_EQ(nullable_sel[1], 0);
    EXPECT_EQ(nullable_sel[2], 1);

    // End-to-end ColumnPredicateRewriter -> RuntimeFilterPredicatesRewriter static mask propagation
    // on a NULLABLE schema column with null-rejecting static predicate `c0 != ""` and `null_rf->has_null() == true`:
    using namespace starrocks::test;
    std::string file_name = kSegmentDir + "/dict_rf_rewriter_static_mask";
    ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));
    TabletSchemaBuilder builder;
    std::shared_ptr<TabletSchema> tablet_schema =
            builder.create(1, /*is_nullable=*/true, TYPE_VARCHAR).set_length(32).build();
    SegmentWriterOptions writer_opts;
    writer_opts.num_rows_per_block = 10;
    SegmentWriter writer(std::move(wfile), 0, tablet_schema, writer_opts);
    const std::vector<std::string> seg_words = {"", "m_word", "z_word"};
    TabletDataBuilder data_builder(writer, tablet_schema, 32, 30);
    ASSERT_OK(data_builder.append(0, [&](int32_t i) { return Slice(seg_words[i % seg_words.size()]); }));
    ASSERT_OK(data_builder.finalize_footer());

    auto segment = *Segment::open(_fs, FileInfo{file_name}, 0, tablet_schema);
    ASSIGN_OR_ABORT(auto col_iter, segment->new_column_iterator(tablet_schema->column(0), nullptr));
    ASSIGN_OR_ABORT(auto rfile, _fs->new_random_access_file(file_name));
    OlapReaderStatistics stats;
    ColumnIteratorOptions iter_opts;
    iter_opts.read_file = rfile.get();
    iter_opts.stats = &stats;
    iter_opts.check_dict_encoding = true;
    iter_opts.is_nullable = true;
    ASSERT_OK(col_iter->init(iter_opts));
    ASSERT_TRUE(col_iter->all_page_dict_encoded());

    std::vector<std::unique_ptr<ColumnIterator>> col_iters;
    col_iters.emplace_back(std::move(col_iter));
    VecSchemaBuilder schema_builder;
    schema_builder.add(0, "c0", TYPE_VARCHAR, /*nullable=*/true);
    auto vec_schema = schema_builder.build();
    std::vector<uint8_t> need_rewrite = {1};
    SparseRange<> scan_range(0, 30);

    // 1. When ColumnPredicateRewriter is invoked without runtime filter predicates (rf_preds == nullptr),
    // it must skip static dictionary-mask construction completely.
    {
        auto* ne_empty_no_rf = pool.add(new_column_ne_predicate(get_type_info(TYPE_VARCHAR), 0, ""));
        PredicateAndNode pred_root_no_rf;
        pred_root_no_rf.add_child(PredicateColumnNode{ne_empty_no_rf});
        PredicateTree pred_tree_no_rf = PredicateTree::create(std::move(pred_root_no_rf));

        ColumnPredicateRewriter pred_rewriter_no_rf(col_iters, vec_schema, need_rewrite, 1, scan_range);
        ASSERT_OK(pred_rewriter_no_rf.rewrite_predicate(&pool, pred_tree_no_rf));

        RuntimeFilterProbeDescriptor rf_desc_no_consumer;
        rf_desc_no_consumer.set_runtime_filter(null_rf);
        RuntimeFilterPredicates rf_preds_no_consumer;
        rf_preds_no_consumer.add_predicate(pool.add(new RuntimeFilterPredicate(&rf_desc_no_consumer, 0)));
        ASSERT_OK(RuntimeFilterPredicatesRewriter::rewrite(&pool, rf_preds_no_consumer, col_iters, vec_schema));
        ASSERT_OK(rf_preds_no_consumer.refresh_dict_filters());
        EXPECT_FALSE(rf_preds_no_consumer.has_always_false_dict_filter());
    }

    // 2. When ColumnPredicateRewriter is provided &rf_preds targeting c0, it constructs the static mask
    // and propagates it to DictColumnRuntimeFilterPredicate.
    auto* ne_empty = pool.add(new_column_ne_predicate(get_type_info(TYPE_VARCHAR), 0, ""));
    PredicateAndNode pred_root;
    pred_root.add_child(PredicateColumnNode{ne_empty});
    PredicateTree pred_tree = PredicateTree::create(std::move(pred_root));

    RuntimeFilterProbeDescriptor rf_desc;
    rf_desc.set_runtime_filter(null_rf); // null_rf is <= "a_word" with has_null() == true (ORDER BY ASC NULLS FIRST)
    RuntimeFilterPredicates rf_preds;
    rf_preds.add_predicate(pool.add(new RuntimeFilterPredicate(&rf_desc, 0)));

    ColumnPredicateRewriter pred_rewriter(col_iters, vec_schema, need_rewrite, 1, scan_range, &rf_preds);
    ASSERT_OK(pred_rewriter.rewrite_predicate(&pool, pred_tree));

    ASSERT_OK(RuntimeFilterPredicatesRewriter::rewrite(&pool, rf_preds, col_iters, vec_schema));
    ASSERT_OK(rf_preds.refresh_dict_filters());
    EXPECT_TRUE(rf_preds.has_always_false_dict_filter());
}

TEST_F(SegmentIteratorTest, TopNDictBoundsSegmentPruneTest) {
    using namespace starrocks::test;
    ObjectPool pool;

    std::string file_name = kSegmentDir + "/topn_dict_bounds_prune";
    TabletSchemaBuilder schema_builder;
    std::shared_ptr<TabletSchema> tablet_schema = schema_builder.create(1, /*nullable=*/true, TYPE_VARCHAR)
                                                          .set_length(32)
                                                          .create(2, /*nullable=*/false, TYPE_INT)
                                                          .build();
    Schema full_schema = ChunkHelper::convert_schema(tablet_schema);
    auto write_chunk = ChunkFactory::new_chunk(full_schema, 1000);
    const std::vector<std::string> non_empty_words = {"m_0", "m_1", "z_0"};
    for (int i = 0; i < 1000; ++i) {
        if (i == 500) {
            write_chunk->get_column_by_index(0)->as_mutable_ptr()->append_nulls(1);
        } else if (i > 500 && i < 510) {
            write_chunk->get_column_by_index(0)->as_mutable_ptr()->append_datum(Datum(Slice("")));
        } else {
            write_chunk->get_column_by_index(0)->as_mutable_ptr()->append_datum(
                    Datum(Slice(non_empty_words[i % non_empty_words.size()])));
        }
        write_chunk->get_column_by_index(1)->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
    }
    auto segment = write_and_open_segment(_fs, file_name, tablet_schema, *write_chunk, 1000);

    OlapReaderStatistics stats;
    SegmentReadOptions seg_opts;
    seg_opts.fs = _fs;
    seg_opts.stats = &stats;
    seg_opts.tablet_schema = tablet_schema;
    seg_opts.chunk_size = 100;
    seg_opts.enable_join_runtime_filter_pushdown = true;

    auto* ne_empty = pool.add(new_column_ne_predicate(get_type_info(TYPE_VARCHAR), 0, ""));
    PredicateAndNode pred_root;
    pred_root.add_child(PredicateColumnNode{ne_empty});
    seg_opts.pred_tree = PredicateTree::create(std::move(pred_root));

    // Use need_null = true (simulating ORDER BY c0 ASC NULLS FIRST LIMIT N) on a nullable column with NULL rows.
    // Because static predicate `c0 != ""` rejects NULLs, the whole segment must still be pruned!
    auto* rf = MinMaxRuntimeFilter<TYPE_VARCHAR>::create_with_range<false>(&pool, Slice("a_9"), true, true);
    ASSERT_TRUE(rf->has_null());
    RuntimeFilterProbeDescriptor rf_desc;
    rf_desc.set_runtime_filter(rf);
    seg_opts.runtime_filter_preds.add_predicate(pool.add(new RuntimeFilterPredicate(&rf_desc, 0)));

    ASSIGN_OR_ABORT(auto iter, segment->new_iterator(full_schema, seg_opts));
    auto read_chunk = ChunkFactory::new_chunk(full_schema, 100);
    Status st = iter->get_next(read_chunk.get());
    EXPECT_TRUE(st.is_end_of_file()) << st;
    EXPECT_EQ(stats.blocks_load, 0);
    EXPECT_EQ(stats.raw_rows_read, 0);
    EXPECT_EQ(stats.decode_dict_count, 0);
    EXPECT_EQ(stats.runtime_stats_filtered, 1000);
    iter->close();
}

TEST_F(SegmentIteratorTest, TopNDictBoundsVersionUpdateTest) {
    using namespace starrocks::test;
    ObjectPool pool;

    std::string file_name = kSegmentDir + "/topn_dict_bounds_version_update";
    TabletSchemaBuilder schema_builder;
    std::shared_ptr<TabletSchema> tablet_schema = schema_builder.create(1, /*nullable=*/false, TYPE_VARCHAR)
                                                          .set_length(32)
                                                          .create(2, /*nullable=*/false, TYPE_INT)
                                                          .build();
    Schema full_schema = ChunkHelper::convert_schema(tablet_schema);
    auto write_chunk = ChunkFactory::new_chunk(full_schema, 1000);
    const std::vector<std::string> non_empty_words = {"m_0", "m_1", "z_0"};
    for (int i = 0; i < 1000; ++i) {
        if (i >= 500 && i < 510) {
            write_chunk->get_column_by_index(0)->as_mutable_ptr()->append_datum(Datum(Slice("")));
        } else {
            write_chunk->get_column_by_index(0)->as_mutable_ptr()->append_datum(
                    Datum(Slice(non_empty_words[i % non_empty_words.size()])));
        }
        write_chunk->get_column_by_index(1)->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
    }
    auto segment = write_and_open_segment(_fs, file_name, tablet_schema, *write_chunk, 1000);

    OlapReaderStatistics stats;
    SegmentReadOptions seg_opts;
    seg_opts.fs = _fs;
    seg_opts.stats = &stats;
    seg_opts.tablet_schema = tablet_schema;
    seg_opts.chunk_size = 100;
    seg_opts.enable_join_runtime_filter_pushdown = true;

    auto* ne_empty = pool.add(new_column_ne_predicate(get_type_info(TYPE_VARCHAR), 0, ""));
    PredicateAndNode pred_root;
    pred_root.add_child(PredicateColumnNode{ne_empty});
    seg_opts.pred_tree = PredicateTree::create(std::move(pred_root));

    auto* rf = MinMaxRuntimeFilter<TYPE_VARCHAR>::create_with_range<false>(&pool, Slice("z_9"), true, false);
    RuntimeFilterProbeDescriptor rf_desc;
    rf_desc.set_runtime_filter(rf);
    seg_opts.runtime_filter_preds.add_predicate(pool.add(new RuntimeFilterPredicate(&rf_desc, 0)));

    ASSIGN_OR_ABORT(auto iter, segment->new_iterator(full_schema, seg_opts));
    auto read_chunk = ChunkFactory::new_chunk(full_schema, 100);
    ASSERT_OK(iter->get_next(read_chunk.get()));
    EXPECT_EQ(read_chunk->num_rows(), 100);
    EXPECT_EQ(stats.raw_rows_read, 100);

    // Tighten RF mid-scan to <= "a_9": intersection with c0 <> '' leaves 0 valid dict words.
    auto* narrower = MinMaxRuntimeFilter<TYPE_VARCHAR>::create_with_range<false>(&pool, Slice("a_9"), true, false);
    rf->intersect(narrower);
    EXPECT_GT(rf->rf_version(), 0);

    read_chunk->reset();
    Status st = iter->get_next(read_chunk.get());
    EXPECT_TRUE(st.is_end_of_file()) << st;
    EXPECT_EQ(stats.raw_rows_read, 100);
    EXPECT_EQ(stats.runtime_stats_filtered, 900);
    iter->close();
}

TEST_F(SegmentIteratorTest, TopNRfOnlySortColumnAndZoneMapUpdateTest) {
    using namespace starrocks::test;
    ObjectPool pool;
    RuntimeState runtime_state;

    int32_t old_data_page_size = config::data_page_size;
    config::data_page_size = 400;
    DeferOp restore_page_size([&] { config::data_page_size = old_data_page_size; });

    std::string file_name = kSegmentDir + "/topn_rf_only_sort_col_zonemap";
    TabletSchemaBuilder schema_builder;
    // Column 0 (id=1, name="1"): SearchPhrase (TYPE_VARCHAR, dict-encoded)
    // Column 1 (id=2, name="2"): EventTime (TYPE_INT, non-dict, 100 rows per page = 10 pages)
    std::shared_ptr<TabletSchema> tablet_schema = schema_builder.create(1, /*nullable=*/false, TYPE_VARCHAR)
                                                          .set_length(32)
                                                          .create(2, /*nullable=*/false, TYPE_INT)
                                                          .build();
    Schema full_schema = ChunkHelper::convert_schema(tablet_schema);
    auto write_chunk = ChunkFactory::new_chunk(full_schema, 1000);
    for (int i = 0; i < 1000; ++i) {
        std::string phrase = "phrase_" + std::to_string(i % 50);
        write_chunk->get_column_by_index(0)->as_mutable_ptr()->append_datum(Datum(Slice(phrase)));
        write_chunk->get_column_by_index(1)->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
    }
    auto segment = write_and_open_segment(_fs, file_name, tablet_schema, *write_chunk, 100);

    auto make_int_rf_desc = [&](MinMaxRuntimeFilter<TYPE_INT>* rf) {
        TRuntimeFilterDescription desc;
        desc.__set_filter_id(1);
        desc.__set_has_remote_targets(false);
        desc.__set_build_plan_node_id(0);
        desc.__set_build_join_mode(TRuntimeFilterBuildJoinMode::BROADCAST);
        desc.__set_filter_type(TRuntimeFilterBuildType::TOPN_FILTER);
        desc.__isset.plan_node_id_to_target_expr = true;
        desc.plan_node_id_to_target_expr.emplace(0, ExprsTestHelper::create_column_ref_t_expr<TYPE_INT>(1, false));
        auto* rf_desc = pool.add(new RuntimeFilterProbeDescriptor());
        CHECK_OK(rf_desc->init(&pool, desc, 0, &runtime_state));
        rf_desc->set_runtime_filter(rf);
        return rf_desc;
    };

    SlotDescriptor slot_c1(1, "2", TYPE_INT_DESC);
    OlapPredicateParser pred_parser(tablet_schema);

    // Case 1: ClickBench Q25 shape: c0 != "" AND PlaceHolderPredicate(c1) + MinMaxRuntimeFilter(c1 <= 25).
    // ZoneMap prunes pages 1..9 (900 rows) at segment init, and row-level RF filters rows 26..99 on page 0.
    {
        OlapReaderStatistics stats;
        SegmentReadOptions seg_opts;
        seg_opts.fs = _fs;
        seg_opts.stats = &stats;
        seg_opts.tablet_schema = tablet_schema;
        seg_opts.chunk_size = 100;
        seg_opts.enable_join_runtime_filter_pushdown = true;

        auto* ne_empty = pool.add(new_column_ne_predicate(get_type_info(TYPE_VARCHAR), 0, ""));
        auto* placeholder_c1 = pool.add(new_column_placeholder_predicate(get_type_info(TYPE_INT), 1));
        PredicateAndNode pred_root;
        pred_root.add_child(PredicateColumnNode{ne_empty});
        pred_root.add_child(PredicateColumnNode{placeholder_c1});
        seg_opts.pred_tree = PredicateTree::create(std::move(pred_root));

        auto* rf = MinMaxRuntimeFilter<TYPE_INT>::create_with_range<false>(&pool, 25, true, false);
        auto* rf_desc = make_int_rf_desc(rf);
        seg_opts.runtime_filter_preds.add_predicate(pool.add(new RuntimeFilterPredicate(rf_desc, 1)));

        UnarrivedRuntimeFilterList unarrived_rfs;
        unarrived_rfs.add_unarrived_rf(rf_desc, &slot_c1, -1);
        seg_opts.runtime_range_pruner = RuntimeScanRangePruner(&pred_parser, unarrived_rfs);

        ASSIGN_OR_ABORT(auto iter, segment->new_iterator(full_schema, seg_opts));
        auto read_chunk = ChunkFactory::new_chunk(full_schema, 100);
        size_t total_rows = 0;
        while (true) {
            read_chunk->reset();
            Status st = iter->get_next(read_chunk.get());
            if (st.is_end_of_file()) {
                break;
            }
            ASSERT_OK(st);
            for (size_t r = 0; r < read_chunk->num_rows(); ++r) {
                EXPECT_EQ(read_chunk->get(r)[1].get_int32(), static_cast<int32_t>(total_rows + r));
            }
            total_rows += read_chunk->num_rows();
        }
        EXPECT_EQ(total_rows, 26);
        EXPECT_EQ(stats.runtime_stats_filtered, 900);
        EXPECT_EQ(stats.raw_rows_read, 100);
        EXPECT_EQ(stats.decode_dict_count, 26);
        iter->close();
    }

    // Case 2: RF-only column where ONLY PlaceHolderPredicate(c1) is in pred_tree (so _non_expr_pred_tree is
    // empty after _init_column_predicates strips kPlaceHolder). Using chunk_size = 10 exercises both
    // _sample_predicate_columns (chunk 0) and _predicate_evaluate_late_materialize_read_first_column (chunks 1..2)
    // when late_mat=true, and _predicate_evaluate_without_late_materialize + _filter_by_non_expr_predicates when
    // late_mat=false.
    for (bool late_mat : {false, true}) {
        OlapReaderStatistics stats;
        SegmentReadOptions seg_opts;
        seg_opts.fs = _fs;
        seg_opts.stats = &stats;
        seg_opts.tablet_schema = tablet_schema;
        seg_opts.chunk_size = 10;
        seg_opts.enable_join_runtime_filter_pushdown = true;
        seg_opts.enable_predicate_col_late_materialize = late_mat;

        auto* placeholder_c1 = pool.add(new_column_placeholder_predicate(get_type_info(TYPE_INT), 1));
        PredicateAndNode pred_root;
        pred_root.add_child(PredicateColumnNode{placeholder_c1});
        seg_opts.pred_tree = PredicateTree::create(std::move(pred_root));

        auto* rf = MinMaxRuntimeFilter<TYPE_INT>::create_with_range<false>(&pool, 25, true, false);
        auto* rf_desc = make_int_rf_desc(rf);
        seg_opts.runtime_filter_preds.add_predicate(pool.add(new RuntimeFilterPredicate(rf_desc, 1)));

        UnarrivedRuntimeFilterList unarrived_rfs;
        unarrived_rfs.add_unarrived_rf(rf_desc, &slot_c1, -1);
        seg_opts.runtime_range_pruner = RuntimeScanRangePruner(&pred_parser, unarrived_rfs);

        ASSIGN_OR_ABORT(auto iter, segment->new_iterator(full_schema, seg_opts));
        auto read_chunk = ChunkFactory::new_chunk(full_schema, 10);
        size_t total_rows = 0;
        while (true) {
            read_chunk->reset();
            Status st = iter->get_next(read_chunk.get());
            if (st.is_end_of_file()) {
                break;
            }
            ASSERT_OK(st);
            total_rows += read_chunk->num_rows();
        }
        EXPECT_EQ(total_rows, 26) << "late_mat=" << late_mat;
        EXPECT_EQ(stats.runtime_stats_filtered, 900) << "late_mat=" << late_mat;
        EXPECT_EQ(stats.raw_rows_read, 100) << "late_mat=" << late_mat;
        EXPECT_EQ(stats.late_materialize_rows, 10) << "late_mat=" << late_mat;
        iter->close();
    }

    // Case 3: Mid-scan RF arrival prunes remaining pages via ZoneMap.
    {
        OlapReaderStatistics stats;
        SegmentReadOptions seg_opts;
        seg_opts.fs = _fs;
        seg_opts.stats = &stats;
        seg_opts.tablet_schema = tablet_schema;
        seg_opts.chunk_size = 50;
        seg_opts.enable_join_runtime_filter_pushdown = true;

        auto* ne_empty = pool.add(new_column_ne_predicate(get_type_info(TYPE_VARCHAR), 0, ""));
        auto* placeholder_c1 = pool.add(new_column_placeholder_predicate(get_type_info(TYPE_INT), 1));
        PredicateAndNode pred_root;
        pred_root.add_child(PredicateColumnNode{ne_empty});
        pred_root.add_child(PredicateColumnNode{placeholder_c1});
        seg_opts.pred_tree = PredicateTree::create(std::move(pred_root));

        auto* rf_desc = make_int_rf_desc(nullptr);
        seg_opts.runtime_filter_preds.add_predicate(pool.add(new RuntimeFilterPredicate(rf_desc, 1)));

        UnarrivedRuntimeFilterList unarrived_rfs;
        unarrived_rfs.add_unarrived_rf(rf_desc, &slot_c1, -1);
        seg_opts.runtime_range_pruner = RuntimeScanRangePruner(&pred_parser, unarrived_rfs);

        ASSIGN_OR_ABORT(auto iter, segment->new_iterator(full_schema, seg_opts));
        auto read_chunk = ChunkFactory::new_chunk(full_schema, 50);
        ASSERT_OK(iter->get_next(read_chunk.get()));
        EXPECT_EQ(read_chunk->num_rows(), 50);
        EXPECT_EQ(stats.runtime_stats_filtered, 0);

        // Now RF c1 <= 150 arrives mid-scan: pages 2..9 (rows 200..999, 800 rows) are pruned via ZoneMap.
        auto* rf_150 = MinMaxRuntimeFilter<TYPE_INT>::create_with_range<false>(&pool, 150, true, false);
        rf_desc->set_runtime_filter(rf_150);

        size_t total_rows = 50;
        while (true) {
            read_chunk->reset();
            Status st = iter->get_next(read_chunk.get());
            if (st.is_end_of_file()) {
                break;
            }
            ASSERT_OK(st);
            total_rows += read_chunk->num_rows();
        }
        EXPECT_EQ(total_rows, 151);
        EXPECT_EQ(stats.runtime_stats_filtered, 800);
        EXPECT_EQ(stats.raw_rows_read, 200);
        iter->close();
    }
}

TEST_F(SegmentIteratorTest, TopNLateMaterializationPruneTest) {
    using namespace starrocks::test;
    ObjectPool pool;
    RuntimeState runtime_state;

    int32_t old_data_page_size = config::data_page_size;
    config::data_page_size = 400;
    DeferOp restore_page_size([&] { config::data_page_size = old_data_page_size; });

    std::string file_name = kSegmentDir + "/topn_late_mat_prune";
    TabletSchemaBuilder schema_builder;
    // Column 0 (id=1, name="1"): SearchPhrase (TYPE_VARCHAR, dict-encoded)
    // Column 1 (id=2, name="2"): sort column (TYPE_INT, 0..999)
    // Column 2 (id=3, name="3"): unpredicated lazy payload column (TYPE_VARCHAR)
    std::shared_ptr<TabletSchema> tablet_schema = schema_builder.create(1, /*nullable=*/false, TYPE_VARCHAR)
                                                          .set_length(32)
                                                          .create(2, /*nullable=*/false, TYPE_INT)
                                                          .create(3, /*nullable=*/false, TYPE_VARCHAR)
                                                          .set_length(64)
                                                          .build();
    Schema full_schema = ChunkHelper::convert_schema(tablet_schema);
    auto write_chunk = ChunkFactory::new_chunk(full_schema, 1000);
    for (int i = 0; i < 1000; ++i) {
        std::string phrase;
        if (i % 100 == 0) {
            phrase = "";
        } else {
            phrase = (i % 2 == 0 ? "m_" : "z_") + std::to_string(i % 25);
        }
        std::string payload = "payload_" + std::to_string(i);
        write_chunk->get_column_by_index(0)->as_mutable_ptr()->append_datum(Datum(Slice(phrase)));
        write_chunk->get_column_by_index(1)->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
        write_chunk->get_column_by_index(2)->as_mutable_ptr()->append_datum(Datum(Slice(payload)));
    }
    auto segment = write_and_open_segment(_fs, file_name, tablet_schema, *write_chunk, 100);

    auto make_int_rf_desc = [&](MinMaxRuntimeFilter<TYPE_INT>* rf) {
        TRuntimeFilterDescription desc;
        desc.__set_filter_id(1);
        desc.__set_has_remote_targets(false);
        desc.__set_build_plan_node_id(0);
        desc.__set_build_join_mode(TRuntimeFilterBuildJoinMode::BROADCAST);
        desc.__set_filter_type(TRuntimeFilterBuildType::TOPN_FILTER);
        desc.__isset.plan_node_id_to_target_expr = true;
        desc.plan_node_id_to_target_expr.emplace(0, ExprsTestHelper::create_column_ref_t_expr<TYPE_INT>(1, false));
        auto* rf_desc = pool.add(new RuntimeFilterProbeDescriptor());
        CHECK_OK(rf_desc->init(&pool, desc, 0, &runtime_state));
        rf_desc->set_runtime_filter(rf);
        return rf_desc;
    };

    SlotDescriptor slot_c1(1, "2", TYPE_INT_DESC);
    OlapPredicateParser pred_parser(tablet_schema);

    // Subcase A: c0 != "" static predicate + c1 MinMaxRuntimeFilter (<= 15) with PlaceHolderPredicate on c1
    // and enable_predicate_col_late_materialize = true.
    // Pages 1..9 (900 rows) are pruned via ZoneMap; row 0 has c0 == "" and rows 16..99 fail c1 <= 15 (85 rows
    // filtered in page 0); only 15 rows (1..15) survive into _finish_late_materialization for c2.
    {
        OlapReaderStatistics stats;
        SegmentReadOptions seg_opts;
        seg_opts.fs = _fs;
        seg_opts.stats = &stats;
        seg_opts.tablet_schema = tablet_schema;
        seg_opts.chunk_size = 100;
        seg_opts.enable_join_runtime_filter_pushdown = true;
        seg_opts.enable_predicate_col_late_materialize = true;

        auto* ne_empty = pool.add(new_column_ne_predicate(get_type_info(TYPE_VARCHAR), 0, ""));
        auto* placeholder_c1 = pool.add(new_column_placeholder_predicate(get_type_info(TYPE_INT), 1));
        PredicateAndNode pred_root;
        pred_root.add_child(PredicateColumnNode{ne_empty});
        pred_root.add_child(PredicateColumnNode{placeholder_c1});
        seg_opts.pred_tree = PredicateTree::create(std::move(pred_root));

        auto* rf = MinMaxRuntimeFilter<TYPE_INT>::create_with_range<false>(&pool, 15, true, false);
        auto* rf_desc = make_int_rf_desc(rf);
        seg_opts.runtime_filter_preds.add_predicate(pool.add(new RuntimeFilterPredicate(rf_desc, 1)));

        UnarrivedRuntimeFilterList unarrived_rfs;
        unarrived_rfs.add_unarrived_rf(rf_desc, &slot_c1, -1);
        seg_opts.runtime_range_pruner = RuntimeScanRangePruner(&pred_parser, unarrived_rfs);

        ASSIGN_OR_ABORT(auto iter, segment->new_iterator(full_schema, seg_opts));
        auto read_chunk = ChunkFactory::new_chunk(full_schema, 100);
        size_t total_rows = 0;
        while (true) {
            read_chunk->reset();
            Status st = iter->get_next(read_chunk.get());
            if (st.is_end_of_file()) {
                break;
            }
            ASSERT_OK(st);
            for (size_t r = 0; r < read_chunk->num_rows(); ++r) {
                int32_t expected_id = static_cast<int32_t>(total_rows + r + 1);
                EXPECT_EQ(read_chunk->get(r)[1].get_int32(), expected_id);
                EXPECT_EQ(read_chunk->get(r)[2].get_slice().to_string(), "payload_" + std::to_string(expected_id));
            }
            total_rows += read_chunk->num_rows();
        }
        EXPECT_EQ(total_rows, 15);
        EXPECT_EQ(stats.runtime_stats_filtered, 900);
        EXPECT_EQ(stats.rows_vec_cond_filtered, 85);
        EXPECT_EQ(stats.late_materialize_rows, 15);
        iter->close();
    }

    // Subcase B: c0's MinMaxRuntimeFilter (<= "b_000") makes DictColumnRuntimeFilterPredicate::is_always_false()
    // true when intersected with static predicate c0 != "". 0 rows returned, all 1000 rows pruned before page I/O.
    {
        OlapReaderStatistics stats;
        SegmentReadOptions seg_opts;
        seg_opts.fs = _fs;
        seg_opts.stats = &stats;
        seg_opts.tablet_schema = tablet_schema;
        seg_opts.chunk_size = 100;
        seg_opts.enable_join_runtime_filter_pushdown = true;
        seg_opts.enable_predicate_col_late_materialize = true;

        auto* ne_empty = pool.add(new_column_ne_predicate(get_type_info(TYPE_VARCHAR), 0, ""));
        PredicateAndNode pred_root;
        pred_root.add_child(PredicateColumnNode{ne_empty});
        seg_opts.pred_tree = PredicateTree::create(std::move(pred_root));

        auto* rf = MinMaxRuntimeFilter<TYPE_VARCHAR>::create_with_range<false>(&pool, Slice("b_000"), true, false);
        RuntimeFilterProbeDescriptor rf_desc_c0;
        rf_desc_c0.set_runtime_filter(rf);
        seg_opts.runtime_filter_preds.add_predicate(pool.add(new RuntimeFilterPredicate(&rf_desc_c0, 0)));

        ASSIGN_OR_ABORT(auto iter, segment->new_iterator(full_schema, seg_opts));
        auto read_chunk = ChunkFactory::new_chunk(full_schema, 100);
        Status st = iter->get_next(read_chunk.get());
        EXPECT_TRUE(st.is_end_of_file()) << st;
        EXPECT_EQ(read_chunk->num_rows(), 0);
        EXPECT_EQ(stats.runtime_stats_filtered, 1000);
        EXPECT_EQ(stats.raw_rows_read, 0);
        EXPECT_EQ(stats.late_materialize_rows, 0);
        iter->close();
    }

    // Subcase C: Storage kill-switch disabled (seg_opts.enable_join_runtime_filter_pushdown = false).
    // Runtime filter predicates are ignored at the storage layer and all 990 rows matching c0 != "" are returned.
    {
        OlapReaderStatistics stats;
        SegmentReadOptions seg_opts;
        seg_opts.fs = _fs;
        seg_opts.stats = &stats;
        seg_opts.tablet_schema = tablet_schema;
        seg_opts.chunk_size = 100;
        seg_opts.enable_join_runtime_filter_pushdown = false;
        seg_opts.enable_predicate_col_late_materialize = true;

        auto* ne_empty = pool.add(new_column_ne_predicate(get_type_info(TYPE_VARCHAR), 0, ""));
        PredicateAndNode pred_root;
        pred_root.add_child(PredicateColumnNode{ne_empty});
        seg_opts.pred_tree = PredicateTree::create(std::move(pred_root));

        auto* rf = MinMaxRuntimeFilter<TYPE_VARCHAR>::create_with_range<false>(&pool, Slice("b_000"), true, false);
        RuntimeFilterProbeDescriptor rf_desc_c0;
        rf_desc_c0.set_runtime_filter(rf);
        seg_opts.runtime_filter_preds.add_predicate(pool.add(new RuntimeFilterPredicate(&rf_desc_c0, 0)));

        ASSIGN_OR_ABORT(auto iter, segment->new_iterator(full_schema, seg_opts));
        auto read_chunk = ChunkFactory::new_chunk(full_schema, 100);
        size_t total_rows = 0;
        while (true) {
            read_chunk->reset();
            Status st = iter->get_next(read_chunk.get());
            if (st.is_end_of_file()) {
                break;
            }
            ASSERT_OK(st);
            total_rows += read_chunk->num_rows();
        }
        EXPECT_EQ(total_rows, 990);
        EXPECT_EQ(stats.runtime_stats_filtered, 0);
        iter->close();
    }
}

TEST_F(SegmentIteratorTest, TopNPlainVarcharRuntimeFilterPruneTest) {
    using namespace starrocks::test;
    ObjectPool pool;
    RuntimeState runtime_state;

    int32_t old_data_page_size = config::data_page_size;
    config::data_page_size = 256;
    DeferOp restore_page_size([&] { config::data_page_size = old_data_page_size; });

    std::string file_name = kSegmentDir + "/topn_plain_varchar_prune";
    TabletSchemaBuilder schema_builder;
    // Column 0 (id=1, name="1"): high-cardinality VARCHAR (plain/mixed-encoded across pages)
    // Column 1 (id=2, name="2"): nullable high-cardinality VARCHAR
    // Column 2 (id=3, name="3"): lazy payload column (TYPE_INT)
    std::shared_ptr<TabletSchema> tablet_schema = schema_builder.create(1, /*nullable=*/false, TYPE_VARCHAR)
                                                          .set_length(64)
                                                          .create(2, /*nullable=*/true, TYPE_VARCHAR)
                                                          .set_length(64)
                                                          .create(3, /*nullable=*/false, TYPE_INT)
                                                          .build();
    Schema full_schema = ChunkHelper::convert_schema(tablet_schema);
    auto write_chunk = ChunkFactory::new_chunk(full_schema, 1000);
    for (int i = 0; i < 1000; ++i) {
        // Interleave "a_..." and "z_..." within every page so page ZoneMaps span ["a_...", "z_..."]
        // and cannot prune whole pages when the Top-N bound tightens to <= "b_000", forcing row-level
        // RuntimeFilterPredicate::evaluate on plain-encoded BinaryColumn data.
        char buf[64];
        snprintf(buf, sizeof(buf), "%s_%04d_unique_suffix_%04d", (i % 2 == 0 ? "a" : "z"), i, i * 17);
        write_chunk->get_column_by_index(0)->as_mutable_ptr()->append_datum(Datum(Slice(buf)));
        if (i % 10 == 0) {
            write_chunk->get_column_by_index(1)->as_mutable_ptr()->append_nulls(1);
        } else {
            write_chunk->get_column_by_index(1)->as_mutable_ptr()->append_datum(Datum(Slice(buf)));
        }
        write_chunk->get_column_by_index(2)->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
    }
    auto segment = write_and_open_segment(_fs, file_name, tablet_schema, *write_chunk, 100);

    // 1. Direct unit test of both RuntimeFilterPredicate::evaluate overloads (selection uint8_t* and branchless
    // uint16_t*) on non-null and nullable BinaryColumn with MinMaxRuntimeFilter<TYPE_VARCHAR>.
    {
        auto* rf = MinMaxRuntimeFilter<TYPE_VARCHAR>::create_with_range<false>(&pool, Slice("b_0000"), true, false);
        RuntimeFilterProbeDescriptor rf_desc;
        rf_desc.set_runtime_filter(rf);

        RuntimeFilterPredicate pred_c0(&rf_desc, 0);
        ASSERT_TRUE(pred_c0.init(0));
        RuntimeFilterPredicate pred_c1(&rf_desc, 1);
        ASSERT_TRUE(pred_c1.init(0));

        // Selection vector (uint8_t*) overload on non-null and nullable BinaryColumn
        std::vector<uint8_t> sel_c0(100, 1);
        ASSERT_OK(pred_c0.evaluate(write_chunk.get(), sel_c0.data(), 0, 100));
        EXPECT_EQ(SIMD::count_nonzero(sel_c0), 50); // Only even rows ("a_...") <= "b_0000"

        std::vector<uint8_t> sel_c1(100, 1);
        ASSERT_OK(pred_c1.evaluate(write_chunk.get(), sel_c1.data(), 0, 100));
        EXPECT_EQ(SIMD::count_nonzero(sel_c1), 40); // Even rows except multiples of 10 which are NULL

        // Branchless (uint16_t*) overload on non-null and nullable BinaryColumn
        std::vector<uint16_t> idx_in(100);
        std::vector<uint16_t> idx_out(100);
        for (uint16_t i = 0; i < 100; ++i) idx_in[i] = i;
        ASSIGN_OR_ABORT(uint16_t out_c0, pred_c0.evaluate(write_chunk.get(), idx_in.data(), 100, idx_out.data()));
        EXPECT_EQ(out_c0, 50);
        ASSIGN_OR_ABORT(uint16_t out_c1, pred_c1.evaluate(write_chunk.get(), idx_in.data(), 100, idx_out.data()));
        EXPECT_EQ(out_c1, 40);
    }

    // 2. End-to-end SegmentIterator scan on plain-encoded VARCHAR with mid-scan Top-N tightening and late
    // materialization of payload column c2.
    {
        TRuntimeFilterDescription desc;
        desc.__set_filter_id(1);
        desc.__set_has_remote_targets(false);
        desc.__set_build_plan_node_id(0);
        desc.__set_build_join_mode(TRuntimeFilterBuildJoinMode::BROADCAST);
        desc.__set_filter_type(TRuntimeFilterBuildType::TOPN_FILTER);
        desc.__isset.plan_node_id_to_target_expr = true;
        desc.plan_node_id_to_target_expr.emplace(0, ExprsTestHelper::create_column_ref_t_expr<TYPE_VARCHAR>(0, false));
        auto* rf_desc = pool.add(new RuntimeFilterProbeDescriptor());
        ASSERT_OK(rf_desc->init(&pool, desc, 0, &runtime_state));

        auto* rf = MinMaxRuntimeFilter<TYPE_VARCHAR>::create_with_range<false>(&pool, Slice("z_9999"), true, false);
        rf_desc->set_runtime_filter(rf);

        OlapReaderStatistics stats;
        SegmentReadOptions seg_opts;
        seg_opts.fs = _fs;
        seg_opts.stats = &stats;
        seg_opts.tablet_schema = tablet_schema;
        seg_opts.chunk_size = 100;
        seg_opts.enable_join_runtime_filter_pushdown = true;
        seg_opts.enable_predicate_col_late_materialize = true;

        auto* placeholder_c0 = pool.add(new_column_placeholder_predicate(get_type_info(TYPE_VARCHAR), 0));
        PredicateAndNode pred_root;
        pred_root.add_child(PredicateColumnNode{placeholder_c0});
        seg_opts.pred_tree = PredicateTree::create(std::move(pred_root));
        seg_opts.runtime_filter_preds.add_predicate(pool.add(new RuntimeFilterPredicate(rf_desc, 0)));

        ASSIGN_OR_ABORT(auto iter, segment->new_iterator(full_schema, seg_opts));
        auto read_chunk = ChunkFactory::new_chunk(full_schema, 100);
        // Chunk 0 (first 100 rows): bound is "z_9999", all 100 rows pass.
        ASSERT_OK(iter->get_next(read_chunk.get()));
        EXPECT_EQ(read_chunk->num_rows(), 100);

        // Tighten Top-N bound mid-scan to <= "b_0000": for the remaining 900 rows (100..999), only the 450
        // even-indexed "a_..." rows should pass and be late-materialized for column c2.
        rf->update_min_max<false>(Slice("b_0000"));

        size_t remaining_rows = 0;
        while (true) {
            read_chunk->reset();
            Status st = iter->get_next(read_chunk.get());
            if (st.is_end_of_file()) {
                break;
            }
            ASSERT_OK(st);
            for (size_t r = 0; r < read_chunk->num_rows(); ++r) {
                EXPECT_LE(read_chunk->get(r)[0].get_slice(), Slice("b_0000"));
                EXPECT_EQ(read_chunk->get(r)[2].get_int32() % 2, 0);
            }
            remaining_rows += read_chunk->num_rows();
        }
        EXPECT_EQ(remaining_rows, 450);
        EXPECT_EQ(stats.rows_vec_cond_filtered, 450);
        iter->close();

        // Also verify late materialization in the initial sampling chunk when the tightened bound (<= "b_0000")
        // is active from chunk 0: only the 50 matching rows in chunk 0 (instead of all 100) are late-materialized
        // for lazy payload columns c1 and c2, and 500 rows total are filtered across the segment.
        OlapReaderStatistics stats_late;
        seg_opts.stats = &stats_late;
        ASSIGN_OR_ABORT(auto iter_late, segment->new_iterator(full_schema, seg_opts));
        size_t total_late_rows = 0;
        while (true) {
            read_chunk->reset();
            Status st = iter_late->get_next(read_chunk.get());
            if (st.is_end_of_file()) {
                break;
            }
            ASSERT_OK(st);
            total_late_rows += read_chunk->num_rows();
        }
        EXPECT_EQ(total_late_rows, 500);
        EXPECT_EQ(stats_late.rows_vec_cond_filtered, 500);
        EXPECT_EQ(stats_late.late_materialize_rows, 50);
        iter_late->close();
    }
}

TEST_F(SegmentIteratorTest, TopNAndHighSelectivityJoinRuntimeFilterTest) {
    using namespace starrocks::test;
    ObjectPool pool;
    RuntimeState runtime_state;

    int32_t old_sample_rows = config::rf_sample_rows;
    int32_t old_sample_ratio = config::rf_sample_ratio;
    config::rf_sample_rows = 10;
    config::rf_sample_ratio = 100;
    DeferOp restore_rf_cfg([&] {
        config::rf_sample_rows = old_sample_rows;
        config::rf_sample_ratio = old_sample_ratio;
    });

    TabletSchemaBuilder schema_builder;
    std::shared_ptr<TabletSchema> tablet_schema =
            schema_builder.create(1, /*nullable=*/false, TYPE_INT).create(2, /*nullable=*/false, TYPE_INT).build();
    Schema full_schema = ChunkHelper::convert_schema(tablet_schema);

    auto make_rf_desc = [&](int filter_id, TRuntimeFilterBuildType::type filter_type, MinMaxRuntimeFilter<TYPE_INT>* rf,
                            SlotId slot_id) {
        TRuntimeFilterDescription desc;
        desc.__set_filter_id(filter_id);
        desc.__set_has_remote_targets(false);
        desc.__set_build_plan_node_id(0);
        desc.__set_build_join_mode(TRuntimeFilterBuildJoinMode::BROADCAST);
        desc.__set_filter_type(filter_type);
        desc.__isset.plan_node_id_to_target_expr = true;
        desc.plan_node_id_to_target_expr.emplace(0,
                                                 ExprsTestHelper::create_column_ref_t_expr<TYPE_INT>(slot_id, false));
        auto* rf_desc = pool.add(new RuntimeFilterProbeDescriptor());
        CHECK_OK(rf_desc->init(&pool, desc, 0, &runtime_state));
        rf_desc->set_runtime_filter(rf);
        return rf_desc;
    };

    // Join RF on c0 filters >= 95% of rows during SAMPLE (only c0 == 0 passes out of 0..99).
    // Top-N RF on c1 starts loose (c1 <= 1000, 0% filtered during SAMPLE), then tightens to c1 < 0 before NORMAL.
    auto* join_rf = MinMaxRuntimeFilter<TYPE_INT>::create_with_range<false>(&pool, 0, true, false);
    auto* join_desc = make_rf_desc(1, TRuntimeFilterBuildType::JOIN_FILTER, join_rf, 0);

    auto* topn_rf = MinMaxRuntimeFilter<TYPE_INT>::create_with_range<false>(&pool, 1000, true, false);
    auto* topn_desc = make_rf_desc(2, TRuntimeFilterBuildType::TOPN_FILTER, topn_rf, 1);

    RuntimeFilterPredicates rf_preds;
    rf_preds.add_predicate(pool.add(new RuntimeFilterPredicate(join_desc, 0)));
    rf_preds.add_predicate(pool.add(new RuntimeFilterPredicate(topn_desc, 1)));

    auto chunk = ChunkFactory::new_chunk(full_schema, 100);
    for (int i = 0; i < 100; ++i) {
        chunk->get_column_by_index(0)->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
        chunk->get_column_by_index(1)->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
    }

    // 1st evaluation (SAMPLE): join_rf filters 99/100 rows (filter_ratio = 0.99 >= 0.95), topn_rf filters 0/100 rows.
    // _sample_rows (100) >= rf_sample_rows (10), transitioning rf_preds into NORMAL mode.
    std::vector<uint8_t> sel1(100, 1);
    ASSERT_OK(rf_preds.evaluate(chunk.get(), sel1.data(), 0, 100));
    EXPECT_EQ(SIMD::count_nonzero(sel1), 1);

    // Tighten topn_rf to c1 <= -1 so that even row 0 (where c0 == 0, c1 == 0) is rejected by topn_rf.
    topn_rf->update_min_max<false>(-1);

    // 2nd evaluation (NORMAL mode): even though join_rf had filter_ratio = 0.99 >= 0.95 during SAMPLE,
    // topn_rf MUST still be evaluated in NORMAL mode and filter out row 0.
    std::vector<uint8_t> sel2(100, 1);
    ASSERT_OK(rf_preds.evaluate(chunk.get(), sel2.data(), 0, 100));
    EXPECT_EQ(SIMD::count_nonzero(sel2), 0);

    // 3. Two Top-N filters with equal sampled selectivity (both filter_ratio == 0.0 during SAMPLE)
    // must both be retained in _selectivity_map so that when the second Top-N filter tightens before
    // NORMAL mode, it still filters rows.
    {
        auto* topn_rf0 = MinMaxRuntimeFilter<TYPE_INT>::create_with_range<false>(&pool, 1000, true, false);
        auto* topn_desc0 = make_rf_desc(3, TRuntimeFilterBuildType::TOPN_FILTER, topn_rf0, 0);
        auto* topn_rf1 = MinMaxRuntimeFilter<TYPE_INT>::create_with_range<false>(&pool, 1000, true, false);
        auto* topn_desc1 = make_rf_desc(4, TRuntimeFilterBuildType::TOPN_FILTER, topn_rf1, 1);

        RuntimeFilterPredicates multi_topn_preds;
        multi_topn_preds.add_predicate(pool.add(new RuntimeFilterPredicate(topn_desc0, 0)));
        multi_topn_preds.add_predicate(pool.add(new RuntimeFilterPredicate(topn_desc1, 1)));

        // SAMPLE mode: both filters pass all 100 rows (filter_ratio == 0.0 for both).
        std::vector<uint8_t> sel_sample(100, 1);
        ASSERT_OK(multi_topn_preds.evaluate(chunk.get(), sel_sample.data(), 0, 100));
        EXPECT_EQ(SIMD::count_nonzero(sel_sample), 100);

        // Tighten the second Top-N filter to c1 <= 9 before NORMAL mode.
        topn_rf1->update_min_max<false>(9);

        std::vector<uint8_t> sel_normal(100, 1);
        ASSERT_OK(multi_topn_preds.evaluate(chunk.get(), sel_normal.data(), 0, 100));
        EXPECT_EQ(SIMD::count_nonzero(sel_normal), 10);
    }

    // 4. When _enable_predicate_col_late_materialize is active and every column in _predicate_order has
    // only kPlaceHolder / index-filter-only predicates and no active row-level runtime filters,
    // _sample_predicate_columns() must not filter the chunk using an uninitialized _selection buffer.
    {
        const std::string file_name = kSegmentDir + "/sample_placeholder_only_late_materialize";
        DeferOp defer([&] { (void)_fs->delete_file(file_name); });

        TabletSchemaBuilder seg_schema_builder;
        std::shared_ptr<TabletSchema> seg_tablet_schema = seg_schema_builder.create(1, /*nullable=*/false, TYPE_INT)
                                                                  .create(2, /*nullable=*/false, TYPE_INT)
                                                                  .create(3, /*nullable=*/false, TYPE_INT)
                                                                  .build();
        Schema seg_schema = ChunkHelper::convert_schema(seg_tablet_schema);
        auto write_chunk = ChunkFactory::new_chunk(seg_schema, 200);
        for (int i = 0; i < 200; ++i) {
            write_chunk->get_column_by_index(0)->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
            write_chunk->get_column_by_index(1)->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i + 1000)));
            write_chunk->get_column_by_index(2)->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i + 2000)));
        }
        auto segment = write_and_open_segment(_fs, file_name, seg_tablet_schema, *write_chunk, 100);

        OlapReaderStatistics stats;
        SegmentReadOptions seg_opts;
        seg_opts.fs = _fs;
        seg_opts.stats = &stats;
        seg_opts.tablet_schema = seg_tablet_schema;
        seg_opts.chunk_size = 100;
        seg_opts.enable_join_runtime_filter_pushdown = true;
        seg_opts.enable_predicate_col_late_materialize = true;

        // c0 and c1 have only kPlaceHolder / index-only predicates and no runtime_filter_preds, while c2 is lazy.
        auto* placeholder_c0 = pool.add(new_column_placeholder_predicate(get_type_info(TYPE_INT), 0));
        auto* index_only_c1 = pool.add(new_column_ge_predicate(get_type_info(TYPE_INT), 1, "0"));
        index_only_c1->set_index_filter_only(true);
        PredicateAndNode pred_root;
        pred_root.add_child(PredicateColumnNode{placeholder_c0});
        pred_root.add_child(PredicateColumnNode{index_only_c1});
        seg_opts.pred_tree = PredicateTree::create(std::move(pred_root));

        ASSIGN_OR_ABORT(auto iter, segment->new_iterator(seg_schema, seg_opts));
        auto read_chunk = ChunkFactory::new_chunk(seg_schema, 100);
        size_t total_rows = 0;
        while (true) {
            read_chunk->reset();
            Status st = iter->get_next(read_chunk.get());
            if (st.is_end_of_file()) {
                break;
            }
            ASSERT_OK(st);
            total_rows += read_chunk->num_rows();
        }
        EXPECT_EQ(total_rows, 200);
        EXPECT_EQ(stats.rows_vec_cond_filtered, 0);
        iter->close();
    }
}

TEST_F(SegmentIteratorTest, RuntimeFilterPredicatesFastPathTest) {
    using namespace starrocks::test;
    ObjectPool pool;

    auto dict_words = BinaryColumn::create();
    dict_words->append(Slice("a_word"));
    dict_words->append(Slice("z_word"));

    auto* str_rf = MinMaxRuntimeFilter<TYPE_VARCHAR>::create_with_range<false>(&pool, Slice("m_word"), true, false);
    RuntimeFilterProbeDescriptor str_rf_desc;
    str_rf_desc.set_runtime_filter(str_rf);

    auto* int_rf = MinMaxRuntimeFilter<TYPE_INT>::create_with_range<false>(&pool, 100, true, false);
    RuntimeFilterProbeDescriptor int_rf_desc;
    int_rf_desc.set_runtime_filter(int_rf);

    RuntimeFilterPredicate base_pred(&int_rf_desc, 1);
    DictColumnRuntimeFilterPredicate dict_pred(0, dict_words, str_rf, /*is_nullable=*/false);
    EXPECT_FALSE(base_pred.is_dict_filter());
    EXPECT_TRUE(dict_pred.is_dict_filter());

    RuntimeFilterPredicates rf_preds;
    EXPECT_FALSE(rf_preds.has_dict_filters());

    rf_preds.add_predicate(&base_pred);
    EXPECT_FALSE(rf_preds.has_dict_filters());
    ASSERT_OK(rf_preds.refresh_dict_filters());
    EXPECT_FALSE(rf_preds.has_always_false_dict_filter());

    rf_preds.add_predicate(&dict_pred);
    EXPECT_TRUE(rf_preds.has_dict_filters());
    ASSERT_OK(rf_preds.refresh_dict_filters());
    EXPECT_FALSE(rf_preds.has_always_false_dict_filter());

    // Also verify RuntimeFilterPredicatesRewriter::rewrite sets has_dict_filters() only when a column is
    // dictionary-encoded.
    std::string file_name = kSegmentDir + "/rf_fast_path_rewriter_test";
    DeferOp defer([&] { (void)_fs->delete_file(file_name); });
    TabletSchemaBuilder schema_builder;
    std::shared_ptr<TabletSchema> tablet_schema = schema_builder.create(1, /*nullable=*/false, TYPE_VARCHAR)
                                                          .set_length(32)
                                                          .create(2, /*nullable=*/false, TYPE_INT)
                                                          .build();
    Schema full_schema = ChunkHelper::convert_schema(tablet_schema);
    auto write_chunk = ChunkFactory::new_chunk(full_schema, 30);
    for (int i = 0; i < 30; ++i) {
        write_chunk->get_column_by_index(0)->as_mutable_ptr()->append_datum(
                Datum(Slice(i % 2 == 0 ? "a_word" : "z_word")));
        write_chunk->get_column_by_index(1)->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
    }
    auto segment = write_and_open_segment(_fs, file_name, tablet_schema, *write_chunk, 30);

    ASSIGN_OR_ABORT(auto col_iter0, segment->new_column_iterator(tablet_schema->column(0), nullptr));
    ASSIGN_OR_ABORT(auto col_iter1, segment->new_column_iterator(tablet_schema->column(1), nullptr));
    ASSIGN_OR_ABORT(auto rfile0, _fs->new_random_access_file(file_name));
    ASSIGN_OR_ABORT(auto rfile1, _fs->new_random_access_file(file_name));
    OlapReaderStatistics stats;
    ColumnIteratorOptions iter_opts0;
    iter_opts0.read_file = rfile0.get();
    iter_opts0.stats = &stats;
    iter_opts0.check_dict_encoding = true;
    ASSERT_OK(col_iter0->init(iter_opts0));
    ColumnIteratorOptions iter_opts1;
    iter_opts1.read_file = rfile1.get();
    iter_opts1.stats = &stats;
    iter_opts1.check_dict_encoding = false;
    ASSERT_OK(col_iter1->init(iter_opts1));

    std::vector<std::unique_ptr<ColumnIterator>> col_iters;
    col_iters.emplace_back(std::move(col_iter0));
    col_iters.emplace_back(std::move(col_iter1));

    // Non-dict INT runtime filter remains has_dict_filters() == false after rewrite.
    RuntimeFilterPredicates int_only_preds;
    int_only_preds.add_predicate(pool.add(new RuntimeFilterPredicate(&int_rf_desc, 1)));
    ASSERT_OK(RuntimeFilterPredicatesRewriter::rewrite(&pool, int_only_preds, col_iters, full_schema));
    EXPECT_FALSE(int_only_preds.has_dict_filters());

    // Dict VARCHAR runtime filter transitions to has_dict_filters() == true after rewrite.
    RuntimeFilterPredicates dict_rewritten_preds;
    dict_rewritten_preds.add_predicate(pool.add(new RuntimeFilterPredicate(&str_rf_desc, 0)));
    EXPECT_FALSE(dict_rewritten_preds.has_dict_filters());
    ASSERT_OK(RuntimeFilterPredicatesRewriter::rewrite(&pool, dict_rewritten_preds, col_iters, full_schema));
    EXPECT_TRUE(dict_rewritten_preds.has_dict_filters());
}

TEST_F(SegmentIteratorTest, SegmentIteratorDictFilterFastPathDeduplicationTest) {
    using namespace starrocks::test;
    ObjectPool pool;

    class CountingDictRuntimeFilterPredicate final : public DictColumnRuntimeFilterPredicate {
    public:
        CountingDictRuntimeFilterPredicate(ColumnId cid, const ColumnPtr& dict_words, const RuntimeFilter* rf,
                                           bool is_nullable, size_t* refresh_count)
                : DictColumnRuntimeFilterPredicate(cid, dict_words, rf, is_nullable), _refresh_count(refresh_count) {}

        Status refresh_if_updated(int32_t driver_sequence = -1, int64_t* rf_eval_timer_ns = nullptr) override {
            if (_refresh_count != nullptr) {
                ++(*_refresh_count);
            }
            return DictColumnRuntimeFilterPredicate::refresh_if_updated(driver_sequence, rf_eval_timer_ns);
        }

    private:
        size_t* _refresh_count = nullptr;
    };

    std::string file_name = kSegmentDir + "/seg_iter_dict_rf_fast_path_dedup";
    DeferOp defer([&] { (void)_fs->delete_file(file_name); });

    TabletSchemaBuilder schema_builder;
    std::shared_ptr<TabletSchema> tablet_schema = schema_builder.create(1, /*nullable=*/false, TYPE_VARCHAR)
                                                          .set_length(32)
                                                          .create(2, /*nullable=*/false, TYPE_INT)
                                                          .build();
    Schema full_schema = ChunkHelper::convert_schema(tablet_schema);
    auto write_chunk = ChunkFactory::new_chunk(full_schema, 100);
    for (int i = 0; i < 100; ++i) {
        write_chunk->get_column_by_index(0)->as_mutable_ptr()->append_datum(
                Datum(Slice(i % 2 == 0 ? "a_word" : "z_word")));
        write_chunk->get_column_by_index(1)->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i % 2)));
    }
    auto segment = write_and_open_segment(_fs, file_name, tablet_schema, *write_chunk, 100);

    auto dict_words = BinaryColumn::create();
    dict_words->append(Slice("a_word"));
    dict_words->append(Slice("z_word"));

    auto* str_rf = MinMaxRuntimeFilter<TYPE_VARCHAR>::create_with_range<false>(&pool, Slice("z_word"), true, false);

    // 1. When enable_join_runtime_filter_pushdown == false, refresh_if_updated() must be called 0 times.
    {
        size_t refresh_count = 0;
        OlapReaderStatistics stats;
        SegmentReadOptions seg_opts;
        seg_opts.fs = _fs;
        seg_opts.stats = &stats;
        seg_opts.tablet_schema = tablet_schema;
        seg_opts.chunk_size = 100;
        seg_opts.enable_join_runtime_filter_pushdown = false;
        seg_opts.runtime_filter_preds.add_predicate(
                pool.add(new CountingDictRuntimeFilterPredicate(1, dict_words, str_rf, false, &refresh_count)));

        ASSIGN_OR_ABORT(auto iter, segment->new_iterator(full_schema, seg_opts));
        auto read_chunk = ChunkFactory::new_chunk(full_schema, 100);
        ASSERT_OK(iter->get_next(read_chunk.get()));
        EXPECT_EQ(read_chunk->num_rows(), 100);
        EXPECT_EQ(refresh_count, 0u);
        iter->close();
    }

    // 2. When enable_join_runtime_filter_pushdown == true, reading a single 100-row chunk must not execute
    // redundant back-to-back _prune_by_dict_runtime_filter_bounds() calls at chunk_start == 0.
    {
        size_t refresh_count = 0;
        OlapReaderStatistics stats;
        SegmentReadOptions seg_opts;
        seg_opts.fs = _fs;
        seg_opts.stats = &stats;
        seg_opts.tablet_schema = tablet_schema;
        seg_opts.chunk_size = 100;
        seg_opts.enable_join_runtime_filter_pushdown = true;
        seg_opts.enable_predicate_col_late_materialize = false;

        auto* ne_empty = pool.add(new_column_ne_predicate(get_type_info(TYPE_VARCHAR), 0, ""));
        auto* placeholder_c1 = pool.add(new_column_placeholder_predicate(get_type_info(TYPE_INT), 1));
        PredicateAndNode pred_root;
        pred_root.add_child(PredicateColumnNode{ne_empty});
        pred_root.add_child(PredicateColumnNode{placeholder_c1});
        seg_opts.pred_tree = PredicateTree::create(std::move(pred_root));
        seg_opts.runtime_filter_preds.add_predicate(
                pool.add(new CountingDictRuntimeFilterPredicate(1, dict_words, str_rf, false, &refresh_count)));

        ASSIGN_OR_ABORT(auto iter, segment->new_iterator(full_schema, seg_opts));
        auto read_chunk = ChunkFactory::new_chunk(full_schema, 100);
        ASSERT_OK(iter->get_next(read_chunk.get()));
        EXPECT_EQ(read_chunk->num_rows(), 100);
        EXPECT_GT(refresh_count, 0u);
        EXPECT_LE(refresh_count, 4u);
        iter->close();
    }

    // 3. Reusable segment iterator: transitioning from a scan with a dictionary RF to a scan without RFs
    // resets _has_dict_runtime_filters and returns all 100 rows.
    {
        ChunkIteratorPtr reusable_slot;
        auto* prune_all_rf =
                MinMaxRuntimeFilter<TYPE_VARCHAR>::create_with_range<false>(&pool, Slice("0_none"), true, false);
        RuntimeFilterProbeDescriptor prune_all_desc;
        prune_all_desc.set_runtime_filter(prune_all_rf);
        auto* placeholder_c0 = pool.add(new_column_placeholder_predicate(get_type_info(TYPE_VARCHAR), 0));

        OlapReaderStatistics stats1;
        SegmentReadOptions opts1;
        opts1.fs = _fs;
        opts1.stats = &stats1;
        opts1.tablet_schema = tablet_schema;
        opts1.chunk_size = 100;
        opts1.enable_join_runtime_filter_pushdown = true;
        PredicateAndNode pred_root1;
        pred_root1.add_child(PredicateColumnNode{placeholder_c0});
        opts1.pred_tree = PredicateTree::create(std::move(pred_root1));
        opts1.runtime_filter_preds.add_predicate(pool.add(new RuntimeFilterPredicate(&prune_all_desc, 0)));

        ASSIGN_OR_ABORT(auto iter1,
                        new_reusable_segment_iterator(segment, full_schema, full_schema, opts1, &reusable_slot));
        auto read_chunk = ChunkFactory::new_chunk(full_schema, 100);
        Status st1 = iter1->get_next(read_chunk.get());
        EXPECT_TRUE(st1.is_end_of_file()) << st1;
        EXPECT_EQ(stats1.runtime_stats_filtered, 100);
        iter1->close();

        // Reuse the same slot with no runtime filters.
        OlapReaderStatistics stats2;
        SegmentReadOptions opts2;
        opts2.fs = _fs;
        opts2.stats = &stats2;
        opts2.tablet_schema = tablet_schema;
        opts2.chunk_size = 100;
        opts2.enable_join_runtime_filter_pushdown = true;
        PredicateAndNode pred_root2;
        pred_root2.add_child(PredicateColumnNode{placeholder_c0});
        opts2.pred_tree = PredicateTree::create(std::move(pred_root2));

        ASSIGN_OR_ABORT(auto iter2,
                        new_reusable_segment_iterator(segment, full_schema, full_schema, opts2, &reusable_slot));
        read_chunk->reset();
        ASSERT_OK(iter2->get_next(read_chunk.get()));
        EXPECT_EQ(read_chunk->num_rows(), 100);
        iter2->close();
        reusable_slot->close();
    }
}

TEST_F(SegmentIteratorTest, NonTopNScanThroughputBenchmark) {
    using namespace starrocks::test;
    ObjectPool pool;

    constexpr size_t kNumRows = 50000;
    constexpr size_t kChunkSize = 4096;
    constexpr int kIterations = 7;

    std::string file_name = kSegmentDir + "/non_topn_scan_throughput_bench";
    DeferOp defer([&] { (void)_fs->delete_file(file_name); });

    TabletSchemaBuilder schema_builder;
    std::shared_ptr<TabletSchema> tablet_schema = schema_builder.create(1, /*nullable=*/false, TYPE_VARCHAR)
                                                          .set_length(32)
                                                          .create(2, /*nullable=*/false, TYPE_INT)
                                                          .create(3, /*nullable=*/false, TYPE_BIGINT)
                                                          .build();
    Schema full_schema = ChunkHelper::convert_schema(tablet_schema);
    auto write_chunk = ChunkFactory::new_chunk(full_schema, kNumRows);
    static constexpr const char* kDictVals[4] = {"alpha", "bravo", "charlie", "delta"};
    for (size_t i = 0; i < kNumRows; ++i) {
        write_chunk->get_column_by_index(0)->as_mutable_ptr()->append_datum(Datum(Slice(kDictVals[i & 3])));
        write_chunk->get_column_by_index(1)->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
        write_chunk->get_column_by_index(2)->as_mutable_ptr()->append_datum(Datum(static_cast<int64_t>(i * 10)));
    }
    auto segment = write_and_open_segment(_fs, file_name, tablet_schema, *write_chunk, kNumRows);

    auto run_scan_once = [&](bool enable_rf_pushdown, uint64_t* elapsed_ns_out) -> size_t {
        OlapReaderStatistics stats;
        SegmentReadOptions seg_opts;
        seg_opts.fs = _fs;
        seg_opts.stats = &stats;
        seg_opts.tablet_schema = tablet_schema;
        seg_opts.chunk_size = kChunkSize;
        seg_opts.enable_join_runtime_filter_pushdown = enable_rf_pushdown;
        seg_opts.enable_predicate_col_late_materialize = true;

        auto* ne_pred = pool.add(new_column_ne_predicate(get_type_info(TYPE_VARCHAR), 0, "none"));
        auto* ge_pred = pool.add(new_column_ge_predicate(get_type_info(TYPE_INT), 1, "0"));
        PredicateAndNode pred_root;
        pred_root.add_child(PredicateColumnNode{ne_pred});
        pred_root.add_child(PredicateColumnNode{ge_pred});
        seg_opts.pred_tree = PredicateTree::create(std::move(pred_root));

        MonotonicStopWatch sw;
        sw.start();
        ASSIGN_OR_ABORT(auto iter, segment->new_iterator(full_schema, seg_opts));
        auto read_chunk = ChunkFactory::new_chunk(full_schema, kChunkSize);
        size_t rows = 0;
        while (true) {
            read_chunk->reset();
            Status st = iter->get_next(read_chunk.get());
            if (st.is_end_of_file()) {
                break;
            }
            CHECK(st.ok()) << st;
            rows += read_chunk->num_rows();
        }
        iter->close();
        *elapsed_ns_out = sw.elapsed_time();
        EXPECT_EQ(stats.runtime_stats_filtered, 0);
        return rows;
    };

    // Warm up page cache and instruction cache for both paths.
    uint64_t warmup_ns = 0;
    EXPECT_EQ(run_scan_once(false, &warmup_ns), kNumRows);
    EXPECT_EQ(run_scan_once(true, &warmup_ns), kNumRows);

    std::vector<uint64_t> disabled_samples_ns;
    std::vector<uint64_t> enabled_samples_ns;
    disabled_samples_ns.reserve(kIterations);
    enabled_samples_ns.reserve(kIterations);

    for (int i = 0; i < kIterations; ++i) {
        uint64_t ns_disabled = 0;
        uint64_t ns_enabled = 0;
        EXPECT_EQ(run_scan_once(false, &ns_disabled), kNumRows);
        EXPECT_EQ(run_scan_once(true, &ns_enabled), kNumRows);
        disabled_samples_ns.push_back(ns_disabled);
        enabled_samples_ns.push_back(ns_enabled);
    }

    std::sort(disabled_samples_ns.begin(), disabled_samples_ns.end());
    std::sort(enabled_samples_ns.begin(), enabled_samples_ns.end());
    const uint64_t median_disabled_ns = disabled_samples_ns[kIterations / 2];
    const uint64_t median_enabled_ns = enabled_samples_ns[kIterations / 2];
    const double disabled_mrows_per_sec =
            median_disabled_ns > 0 ? (static_cast<double>(kNumRows) * 1e3 / median_disabled_ns) : 0.0;
    const double enabled_mrows_per_sec =
            median_enabled_ns > 0 ? (static_cast<double>(kNumRows) * 1e3 / median_enabled_ns) : 0.0;

    LOG(INFO) << "NonTopNScanThroughputBenchmark (rows=" << kNumRows << "): "
              << "rf_pushdown=false median=" << median_disabled_ns << " ns (" << disabled_mrows_per_sec << " Mrows/s), "
              << "rf_pushdown=true median=" << median_enabled_ns << " ns (" << enabled_mrows_per_sec << " Mrows/s)";

    EXPECT_GT(median_disabled_ns, 0u);
    EXPECT_GT(median_enabled_ns, 0u);
}

TEST_F(SegmentIteratorTest, DictRuntimeFilterRefreshTimingAttributionTest) {
    using namespace starrocks::test;
    ObjectPool pool;

    std::string file_name = kSegmentDir + "/dict_rf_refresh_timing_attribution";
    DeferOp defer([&] { (void)_fs->delete_file(file_name); });

    TabletSchemaBuilder schema_builder;
    std::shared_ptr<TabletSchema> tablet_schema = schema_builder.create(1, /*nullable=*/false, TYPE_VARCHAR)
                                                          .set_length(32)
                                                          .create(2, /*nullable=*/false, TYPE_INT)
                                                          .build();
    Schema full_schema = ChunkHelper::convert_schema(tablet_schema);
    auto write_chunk = ChunkFactory::new_chunk(full_schema, 100);
    for (int i = 0; i < 100; ++i) {
        write_chunk->get_column_by_index(0)->as_mutable_ptr()->append_datum(
                Datum(Slice(i % 2 == 0 ? "m_word" : "z_word")));
        write_chunk->get_column_by_index(1)->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
    }
    auto segment = write_and_open_segment(_fs, file_name, tablet_schema, *write_chunk, 100);

    // 1. Eager segment-level pruning via _prune_by_dict_runtime_filter_bounds() must attribute
    // dictionary evaluation (_recompute_selection) to stats.rf_cond_evaluate_ns even though
    // row-level evaluate() is never entered.
    {
        auto* str_rf =
                MinMaxRuntimeFilter<TYPE_VARCHAR>::create_with_range<false>(&pool, Slice("a_cutoff"), true, false);
        RuntimeFilterProbeDescriptor rf_desc;
        rf_desc.set_runtime_filter(str_rf);
        auto* placeholder_c0 = pool.add(new_column_placeholder_predicate(get_type_info(TYPE_VARCHAR), 0));

        OlapReaderStatistics stats;
        SegmentReadOptions seg_opts;
        seg_opts.fs = _fs;
        seg_opts.stats = &stats;
        seg_opts.tablet_schema = tablet_schema;
        seg_opts.chunk_size = 50;
        seg_opts.enable_join_runtime_filter_pushdown = true;
        PredicateAndNode pred_root;
        pred_root.add_child(PredicateColumnNode{placeholder_c0});
        seg_opts.pred_tree = PredicateTree::create(std::move(pred_root));
        seg_opts.runtime_filter_preds.add_predicate(pool.add(new RuntimeFilterPredicate(&rf_desc, 0)));

        ASSIGN_OR_ABORT(auto iter, segment->new_iterator(full_schema, seg_opts));
        auto read_chunk = ChunkFactory::new_chunk(full_schema, 50);
        Status st = iter->get_next(read_chunk.get());
        EXPECT_TRUE(st.is_end_of_file()) << st;
        EXPECT_EQ(stats.runtime_stats_filtered, 100);
        EXPECT_GT(stats.rf_cond_evaluate_ns, 0);
        iter->close();
    }

    // 2. Mid-scan Top-N update before the second do_get_next() that prunes the remaining rows
    // must also increase stats.rf_cond_evaluate_ns on the second get_next() call.
    {
        auto* str_rf = MinMaxRuntimeFilter<TYPE_VARCHAR>::create_with_range<false>(&pool, Slice("z_word"), true, false);
        RuntimeFilterProbeDescriptor rf_desc;
        rf_desc.set_runtime_filter(str_rf);
        auto* placeholder_c0 = pool.add(new_column_placeholder_predicate(get_type_info(TYPE_VARCHAR), 0));

        OlapReaderStatistics stats;
        SegmentReadOptions seg_opts;
        seg_opts.fs = _fs;
        seg_opts.stats = &stats;
        seg_opts.tablet_schema = tablet_schema;
        seg_opts.chunk_size = 50;
        seg_opts.enable_join_runtime_filter_pushdown = true;
        PredicateAndNode pred_root;
        pred_root.add_child(PredicateColumnNode{placeholder_c0});
        seg_opts.pred_tree = PredicateTree::create(std::move(pred_root));
        seg_opts.runtime_filter_preds.add_predicate(pool.add(new RuntimeFilterPredicate(&rf_desc, 0)));

        ASSIGN_OR_ABORT(auto iter, segment->new_iterator(full_schema, seg_opts));
        auto read_chunk = ChunkFactory::new_chunk(full_schema, 50);
        ASSERT_OK(iter->get_next(read_chunk.get()));
        EXPECT_EQ(read_chunk->num_rows(), 50);
        const int64_t rf_ns_after_first_chunk = stats.rf_cond_evaluate_ns;
        EXPECT_GT(rf_ns_after_first_chunk, 0);

        // Tighten Top-N bound so all dictionary words become false before the second chunk is read.
        str_rf->update_min_max<false>(Slice("a_cutoff"));
        read_chunk->reset();
        Status st = iter->get_next(read_chunk.get());
        EXPECT_TRUE(st.is_end_of_file()) << st;
        EXPECT_EQ(stats.runtime_stats_filtered, 50);
        EXPECT_GT(stats.rf_cond_evaluate_ns, rf_ns_after_first_chunk);
        iter->close();
    }
}

TEST_F(SegmentIteratorTest, DescendingTopNSliceMaxValueSentinelUnboundedTest) {
    ObjectPool pool;

    // 65,536 0xff bytes is 1 byte longer than Slice::max_value() (65,535 0xff bytes),
    // so Slice(large_ff) > Slice::max_value().
    const std::string large_ff(65536, '\xff');
    ASSERT_GT(Slice(large_ff), Slice::max_value());

    // A descending Top-N filter (ORDER BY s DESC LIMIT k) sets the lower bound (_min = "a")
    // while leaving _max at Slice::max_value() with _right_close_interval = true.
    auto* desc_topn_rf = MinMaxRuntimeFilter<TYPE_VARCHAR>::create_with_range<true>(&pool, Slice("a"), true, false);
    RuntimeFilterProbeDescriptor rf_desc;
    rf_desc.set_runtime_filter(desc_topn_rf);

    auto col = BinaryColumn::create();
    col->append(Slice("0_below"));
    col->append(Slice("b_mid"));
    col->append(Slice(large_ff));

    Chunk chunk;
    chunk.append_column(col, 0, true);

    // 1. Selection vector evaluation (apply_slice_minmax_selection)
    {
        RuntimeFilterPredicate pred(&rf_desc, 0);
        ASSERT_TRUE(pred.init(-1));
        std::vector<uint8_t> selection = {1, 1, 1};
        ASSERT_OK(pred.evaluate(&chunk, selection.data(), 0, 3));
        EXPECT_EQ(selection[0], 0);
        EXPECT_EQ(selection[1], 1);
        EXPECT_EQ(selection[2], 1);
    }

    // 2. Branchless index evaluation (apply_slice_minmax_branchless)
    {
        RuntimeFilterPredicate pred(&rf_desc, 0);
        ASSERT_TRUE(pred.init(-1));
        uint16_t sel[3] = {0, 1, 2};
        uint16_t target_sel[3] = {0, 0, 0};
        ASSIGN_OR_ABORT(uint16_t new_size, pred.evaluate(&chunk, sel, 3, target_sel));
        ASSERT_EQ(new_size, 2);
        EXPECT_EQ(target_sel[0], 1);
        EXPECT_EQ(target_sel[1], 2);
    }

    // 3. Dictionary mask recomputation (DictColumnRuntimeFilterPredicate::_recompute_selection)
    {
        DictColumnRuntimeFilterPredicate dict_pred(0, col, desc_topn_rf, false);
        ASSERT_OK(dict_pred.init());
        EXPECT_FALSE(dict_pred.is_always_false());
        ASSERT_EQ(dict_pred._dict_codes_selection.size(), 3u);
        EXPECT_EQ(dict_pred._dict_codes_selection[0], 0);
        EXPECT_EQ(dict_pred._dict_codes_selection[1], 1);
        EXPECT_EQ(dict_pred._dict_codes_selection[2], 1);
    }
}

} // namespace starrocks
