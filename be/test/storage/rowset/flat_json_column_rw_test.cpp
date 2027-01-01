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

#include <gtest/gtest.h>
#include <lz4/lz4.h>
#include <velocypack/vpack.h>

#include <algorithm>
#include <iostream>
#include <map>
#include <memory>
#include <vector>

#include "base/testutil/assert.h"
#include "base/testutil/parallel_test.h"
#include "base/testutil/sync_point.h"
#include "base/utility/defer_op.h"
#include "column/chunk_factory.h"
#include "column/column_access_path.h"
#include "column/column_helper.h"
#include "column/fixed_length_column.h"
#include "column/json_column.h"
#include "column/nullable_column.h"
#include "column/vectorized_fwd.h"
#include "common/config_json_flat_fwd.h"
#include "common/config_scan_io_fwd.h"
#include "common/statusor.h"
#include "fs/fs.h"
#include "fs/fs_memory.h"
#include "gen_cpp/PlanNodes_types.h"
#include "gutil/casts.h"
#include "storage/chunk_helper.h"
#include "storage/flat_json_metrics.h"
#include "storage/olap_common.h"
#include "storage/rowset/column_iterator.h"
#include "storage/rowset/column_reader.h"
#include "storage/rowset/column_writer.h"
#include "storage/rowset/json_column_iterator.h"
#include "storage/rowset/segment.h"
#include "storage/rowset/segment_options.h"
#include "storage/rowset/segment_writer.h"
#include "storage/tablet_schema_helper.h"
#include "storage/types.h"
#include "storage_primitive/aggregate_type.h"
#include "storage_primitive/chunk_iterator.h"
#include "storage_primitive/flat_json_config.h"
#include "testutil/global_dict_test_helper.h"
#include "types/json_value.h"
#include "types/logical_type.h"

namespace starrocks {

// NOLINTNEXTLINE
static const std::string TEST_DIR = "/flat_json_column_rw_test";

namespace {

class TestJsonColumnIterator final : public ColumnIterator {
public:
    explicit TestJsonColumnIterator(MutableColumnPtr source) : _source(std::move(source)) {}

    Status seek_to_first() override {
        _current = 0;
        return Status::OK();
    }

    Status seek_to_ordinal(ordinal_t ord) override {
        _current = std::min<size_t>(static_cast<size_t>(ord), _source->size());
        return Status::OK();
    }

    ordinal_t num_rows() const override { return _source->size(); }

    Status next_batch(size_t* n, Column* dst) override {
        size_t rows = std::min(*n, _source->size() - _current);
        dst->append(*_source, _current, rows);
        _current += rows;
        *n = rows;
        return Status::OK();
    }

    ordinal_t get_current_ordinal() const override { return static_cast<ordinal_t>(_current); }

private:
    MutableColumnPtr _source;
    size_t _current = 0;
};

} // namespace

class FlatJsonColumnRWTest : public testing::Test {
public:
    FlatJsonColumnRWTest() = default;

    ~FlatJsonColumnRWTest() override = default;

protected:
    void SetUp() override {
        config::enable_json_flat_complex_type = true;
        _meta = std::make_shared<ColumnMetaPB>();
        config::json_flat_sparsity_factor = 0.9;
    }

    void TearDown() override {
        config::enable_json_flat_complex_type = false;
        config::json_flat_null_factor = 0.3;
    }

    std::shared_ptr<Segment> create_dummy_segment(const std::shared_ptr<FileSystem>& fs, const std::string& fname) {
        return std::make_shared<Segment>(fs, FileInfo{fname}, 1, _dummy_segment_schema, nullptr);
    }

    void test_json(ColumnWriterOptions& writer_opts, const std::string& case_file, MutableColumnPtr& write_col,
                   MutableColumnPtr& read_col, ColumnAccessPath* path) {
        auto fs = std::make_shared<MemoryFileSystem>();
        ASSERT_TRUE(fs->create_dir(TEST_DIR).ok());

        TabletColumn json_tablet_column = create_with_default_value<TYPE_JSON>("");
        TypeInfoPtr type_info = get_type_info(json_tablet_column);

        const std::string fname = TEST_DIR + case_file;
        auto segment = create_dummy_segment(fs, fname);

        // write data
        {
            ASSIGN_OR_ABORT(auto wfile, fs->new_writable_file(fname));

            writer_opts.meta = _meta.get();
            writer_opts.meta->set_column_id(0);
            writer_opts.meta->set_unique_id(0);
            writer_opts.meta->set_type(TYPE_JSON);
            writer_opts.meta->set_length(0);
            writer_opts.meta->set_encoding(DEFAULT_ENCODING);
            writer_opts.meta->set_compression(starrocks::LZ4_FRAME);
            writer_opts.meta->set_is_nullable(write_col->is_nullable());
            writer_opts.need_zone_map = false;

            ASSIGN_OR_ABORT(auto writer, ColumnWriter::create(writer_opts, &json_tablet_column, wfile.get()));
            ASSERT_OK(writer->init());

            ASSERT_TRUE(writer->append(*write_col).ok());

            ASSERT_TRUE(writer->finish().ok());
            ASSERT_TRUE(writer->write_data().ok());
            ASSERT_TRUE(writer->write_ordinal_index().ok());

            // close the file
            ASSERT_TRUE(wfile->close().ok());
        }

        auto res = ColumnReader::create(_meta.get(), segment.get(), nullptr);
        ASSERT_TRUE(res.ok());
        auto reader = std::move(res).value();

        {
            ASSIGN_OR_ABORT(auto iter, reader->new_iterator(path));
            ASSIGN_OR_ABORT(auto read_file, fs->new_random_access_file(fname));

            ColumnIteratorOptions iter_opts;
            OlapReaderStatistics stats;
            iter_opts.stats = &stats;
            iter_opts.read_file = read_file.get();
            ASSERT_TRUE(iter->init(iter_opts).ok());

            // sequence read
            auto st = iter->seek_to_first();
            ASSERT_TRUE(st.ok()) << st.to_string();

            size_t rows_read = write_col->size();
            st = iter->next_batch(&rows_read, read_col.get());
            ASSERT_TRUE(st.ok());
        }
    }

    MutableColumnPtr create_json(const std::vector<std::string>& jsons, bool is_nullable) {
        auto json_col = JsonColumn::create();
        auto null_col = NullColumn::create();
        auto* json_column = down_cast<JsonColumn*>(json_col.get());
        for (auto& json : jsons) {
            if ("NULL" != json) {
                ASSIGN_OR_ABORT(auto jv, JsonValue::parse(json));
                json_column->append(&jv);
            } else {
                json_column->append_default();
            }
            null_col->append("NULL" == json);
        }

        if (is_nullable) {
            return NullableColumn::create(std::move(json_col), std::move(null_col));
        }
        return json_col;
    }

protected:
    std::shared_ptr<TabletSchema> _dummy_segment_schema;
    std::shared_ptr<ColumnMetaPB> _meta;
    MemPool _mem_pool;
};

TEST_F(FlatJsonColumnRWTest, testNormalJson) {
    MutableColumnPtr write_col = JsonColumn::create();
    auto* json_col = down_cast<JsonColumn*>(write_col.get());

    ASSIGN_OR_ABORT(auto jv1, JsonValue::parse("{\"a\": 1, \"b\": 21}"));
    ASSIGN_OR_ABORT(auto jv2, JsonValue::parse("{\"a\": 2, \"b\": 22}"));
    ASSIGN_OR_ABORT(auto jv3, JsonValue::parse("{\"a\": 3, \"b\": 23}"));
    ASSIGN_OR_ABORT(auto jv4, JsonValue::parse("{\"a\": 4, \"b\": 24}"));
    ASSIGN_OR_ABORT(auto jv5, JsonValue::parse("{\"a\": 5, \"b\": 25}"));

    json_col->append(&jv1);
    json_col->append(&jv2);
    json_col->append(&jv3);
    json_col->append(&jv4);
    json_col->append(&jv5);

    MutableColumnPtr read_col = JsonColumn::create();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = false;
    test_json(writer_opts, "/test_flat_json_rw1.data", write_col, read_col, nullptr);

    auto* read_json = down_cast<JsonColumn*>(read_col.get());
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_json->size());
    EXPECT_EQ(0, read_json->get_flat_fields().size());
    EXPECT_EQ("{\"a\": 1, \"b\": 21}", read_json->debug_item(0));
    EXPECT_EQ("{\"a\": 4, \"b\": 24}", read_json->debug_item(3));
}

TEST_F(FlatJsonColumnRWTest, testNormalJsonWithPath) {
    MutableColumnPtr write_col = JsonColumn::create();
    auto* json_col = down_cast<JsonColumn*>(write_col.get());

    ASSIGN_OR_ABORT(auto jv1, JsonValue::parse("{\"a\": 1, \"b\": 21}"));
    ASSIGN_OR_ABORT(auto jv2, JsonValue::parse("{\"a\": 2, \"b\": 22}"));
    ASSIGN_OR_ABORT(auto jv3, JsonValue::parse("{\"a\": 3, \"b\": 23}"));
    ASSIGN_OR_ABORT(auto jv4, JsonValue::parse("{\"a\": 4, \"b\": 24}"));
    ASSIGN_OR_ABORT(auto jv5, JsonValue::parse("{\"a\": 5, \"b\": 25}"));

    json_col->append(&jv1);
    json_col->append(&jv2);
    json_col->append(&jv3);
    json_col->append(&jv4);
    json_col->append(&jv5);

    ASSIGN_OR_ABORT(auto root_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root", 0));
    ASSIGN_OR_ABORT(auto f1_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root.a", 0));
    ASSIGN_OR_ABORT(auto f2_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root.b", 0));
    root_path->children().emplace_back(std::move(f1_path));
    root_path->children().emplace_back(std::move(f2_path));

    MutableColumnPtr read_col = JsonColumn::create();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = false;
    test_json(writer_opts, "/test_flat_json_rw1.data", write_col, read_col, root_path.get());

    auto* read_json = down_cast<JsonColumn*>(read_col.get());
    EXPECT_TRUE(read_json->is_flat_json());
    EXPECT_EQ(5, read_json->size());
    EXPECT_EQ(2, read_json->get_flat_fields().size());
    EXPECT_EQ("{a: 1, b: 21}", read_json->debug_item(0));
    EXPECT_EQ("{a: 4, b: 24}", read_json->debug_item(3));
}

TEST_F(FlatJsonColumnRWTest, testJsonExtractIteratorUsesLocalRuntimeState) {
    MutableColumnPtr source = JsonColumn::create();
    auto* json_col = down_cast<JsonColumn*>(source.get());
    ASSIGN_OR_ABORT(auto jv1, JsonValue::parse("{\"a\": 1, \"b\": 21}"));
    ASSIGN_OR_ABORT(auto jv2, JsonValue::parse("{\"a\": 2, \"b\": 22}"));
    json_col->append(&jv1);
    json_col->append(&jv2);

    ASSIGN_OR_ABORT(auto iter, create_json_extract_iterator(std::make_unique<TestJsonColumnIterator>(std::move(source)),
                                                            false, "a", LogicalType::TYPE_BIGINT));

    ColumnIteratorOptions iter_opts;
    OlapReaderStatistics stats;
    iter_opts.stats = &stats;
    ASSERT_OK(iter->init(iter_opts));

    auto result = Int64Column::create();
    size_t rows_read = 2;
    ASSERT_OK(iter->next_batch(&rows_read, result.get()));

    ASSERT_EQ(2, rows_read);
    ASSERT_EQ(2, result->size());
    EXPECT_EQ(1, result->get_data()[0]);
    EXPECT_EQ(2, result->get_data()[1]);
    EXPECT_EQ(1, stats.extract_json_hits["$.a"]);
}

TEST_F(FlatJsonColumnRWTest, testNormalFlatJsonWithPath) {
    MutableColumnPtr write_col = JsonColumn::create();
    auto* json_col = down_cast<JsonColumn*>(write_col.get());

    ASSIGN_OR_ABORT(auto jv1, JsonValue::parse("{\"a\": 1, \"b\": 21}"));
    ASSIGN_OR_ABORT(auto jv2, JsonValue::parse("{\"a\": 2, \"b\": 22}"));
    ASSIGN_OR_ABORT(auto jv3, JsonValue::parse("{\"a\": 3, \"b\": 23}"));
    ASSIGN_OR_ABORT(auto jv4, JsonValue::parse("{\"a\": 4, \"b\": 24}"));
    ASSIGN_OR_ABORT(auto jv5, JsonValue::parse("{\"a\": 5, \"b\": 25}"));

    json_col->append(&jv1);
    json_col->append(&jv2);
    json_col->append(&jv3);
    json_col->append(&jv4);
    json_col->append(&jv5);

    ASSIGN_OR_ABORT(auto root_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root", 0));
    ASSIGN_OR_ABORT(auto f1_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root.a", 0));
    ASSIGN_OR_ABORT(auto f2_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root.b", 0));
    root_path->children().emplace_back(std::move(f1_path));
    root_path->children().emplace_back(std::move(f2_path));

    MutableColumnPtr read_col = JsonColumn::create();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, "/test_flat_json_rw1.data", write_col, read_col, root_path.get());

    auto* read_json = down_cast<JsonColumn*>(read_col.get());
    EXPECT_TRUE(read_json->is_flat_json());
    EXPECT_EQ(5, read_json->size());
    ASSERT_EQ(2, read_json->get_flat_fields().size());
    EXPECT_EQ("{a: 1, b: 21}", read_json->debug_item(0));
    EXPECT_EQ("{a: 4, b: 24}", read_json->debug_item(3));

    EXPECT_EQ("3", read_json->get_flat_field("a")->debug_item(2));
}

TEST_F(FlatJsonColumnRWTest, testNormalFlatJsonWithoutPath) {
    MutableColumnPtr write_col = JsonColumn::create();
    auto* json_col = down_cast<JsonColumn*>(write_col.get());

    ASSIGN_OR_ABORT(auto jv1, JsonValue::parse("{\"a\": 1, \"b\": 21}"));
    ASSIGN_OR_ABORT(auto jv2, JsonValue::parse("{\"a\": 2, \"b\": 22}"));
    ASSIGN_OR_ABORT(auto jv3, JsonValue::parse("{\"a\": 3, \"b\": 23}"));
    ASSIGN_OR_ABORT(auto jv4, JsonValue::parse("{\"a\": 4, \"b\": 24}"));
    ASSIGN_OR_ABORT(auto jv5, JsonValue::parse("{\"a\": 5, \"b\": 25}"));

    json_col->append(&jv1);
    json_col->append(&jv2);
    json_col->append(&jv3);
    json_col->append(&jv4);
    json_col->append(&jv5);

    MutableColumnPtr read_col = JsonColumn::create();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, "/test_flat_json_rw1.data", write_col, read_col, nullptr);

    auto* read_json = down_cast<JsonColumn*>(read_col.get());
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_json->size());
    ASSERT_EQ(0, read_json->get_flat_fields().size());
    EXPECT_EQ("{\"a\": 1, \"b\": 21}", read_json->debug_item(0));
    EXPECT_EQ("{\"a\": 4, \"b\": 24}", read_json->debug_item(3));
}

TEST_F(FlatJsonColumnRWTest, testWriteFallbackIsCountedAndLogged) {
    // The write path undoes the flattening in place -- sub-writers dropped, is_flat cleared, children
    // removed -- and then writes the column as plain JSON. Nothing about the finished segment says it was
    // meant to be flat, and flat_json_segment_write_total was already incremented on the way in, so it
    // counts this as a flat segment write. Without a counter of its own the fallback is invisible.
    int32_t old_limit = config::olap_string_max_length;
    config::olap_string_max_length = 64;
    DeferOp reset_limit([&]() { config::olap_string_max_length = old_limit; });

    MutableColumnPtr write_col = JsonColumn::create();
    auto* json_col = down_cast<JsonColumn*>(write_col.get());
    std::string oversized(200, 'n');
    ASSIGN_OR_ABORT(auto jv1, JsonValue::parse(R"({"a": 1, "s": "s1"})"));
    ASSIGN_OR_ABORT(auto jv2, JsonValue::parse(R"({"a": 2, "s": "s2"})"));
    ASSIGN_OR_ABORT(auto jv3, JsonValue::parse(R"({"a": 3, "s": "s3"})"));
    ASSIGN_OR_ABORT(auto jv4, JsonValue::parse(R"({"a": 4, "s": "s4"})"));
    ASSIGN_OR_ABORT(auto jv5, JsonValue::parse(R"({"a": 5, "s": ")" + oversized + R"("})"));
    json_col->append(&jv1);
    json_col->append(&jv2);
    json_col->append(&jv3);
    json_col->append(&jv4);
    json_col->append(&jv5);

    int64_t before = FlatJsonMetrics::instance()->flat_json_write_fallback_total.value();

    MutableColumnPtr read_col = JsonColumn::create();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, "/test_flat_json_write_fallback.data", write_col, read_col, nullptr);

    EXPECT_EQ(before + 1, FlatJsonMetrics::instance()->flat_json_write_fallback_total.value());
    EXPECT_FALSE(_meta->json_meta().is_flat());
    auto* read_json = down_cast<JsonColumn*>(read_col.get());
    EXPECT_EQ(5, read_json->size());
    EXPECT_EQ(R"({"a": 1, "s": "s1"})", read_json->debug_item(0));
    EXPECT_EQ(R"({"a": 4, "s": "s4"})", read_json->debug_item(3));
}

TEST_F(FlatJsonColumnRWTest, testWriteDoesNotFallbackOnMemoryPressure) {
    for (const Status& injected : {Status::MemoryAllocFailed("page compression"), Status::MemoryLimitExceeded("oom")}) {
        auto fs = std::make_shared<MemoryFileSystem>();
        ASSERT_TRUE(fs->create_dir(TEST_DIR).ok());
        TabletColumn json_tablet_column = create_with_default_value<TYPE_JSON>("");
        ASSIGN_OR_ABORT(auto wfile, fs->new_writable_file(TEST_DIR + "/test_flat_json_write_mem_err.data"));

        _meta = std::make_shared<ColumnMetaPB>();
        ColumnWriterOptions writer_opts;
        writer_opts.meta = _meta.get();
        writer_opts.meta->set_column_id(0);
        writer_opts.meta->set_unique_id(0);
        writer_opts.meta->set_type(TYPE_JSON);
        writer_opts.meta->set_length(0);
        writer_opts.meta->set_encoding(DEFAULT_ENCODING);
        writer_opts.meta->set_compression(starrocks::LZ4_FRAME);
        writer_opts.meta->set_is_nullable(false);
        writer_opts.need_zone_map = false;
        writer_opts.need_flat = true;

        ASSIGN_OR_ABORT(auto writer, ColumnWriter::create(writer_opts, &json_tablet_column, wfile.get()));
        ASSERT_OK(writer->init());

        MutableColumnPtr write_col = JsonColumn::create();
        auto* json_col = down_cast<JsonColumn*>(write_col.get());
        for (int i = 1; i <= 5; ++i) {
            ASSIGN_OR_ABORT(auto jv, JsonValue::parse(fmt::format(R"({{"a": {}, "s": "s{}"}})", i, i)));
            json_col->append(&jv);
        }
        ASSERT_OK(writer->append(*write_col));

        auto* sync = SyncPoint::GetInstance();
        sync->SetCallBack("FlatJsonColumnWriter::_write_flat_column:inject_error",
                          [&](void* arg) { *static_cast<Status*>(arg) = injected; });
        sync->EnableProcessing();
        DeferOp clear_sync([&] {
            sync->DisableProcessing();
            sync->ClearCallBack("FlatJsonColumnWriter::_write_flat_column:inject_error");
        });

        int64_t before = FlatJsonMetrics::instance()->flat_json_write_fallback_total.value();
        Status st = writer->finish();
        EXPECT_EQ(injected.code(), st.code()) << st;
        EXPECT_EQ(before, FlatJsonMetrics::instance()->flat_json_write_fallback_total.value());
    }
}

TEST_F(FlatJsonColumnRWTest, testNothingWorthFlatteningIsNotAFallback) {
    // Every row carries a different key, so each path is present in 1 of 5 rows -- below
    // json_flat_sparsity_factory -- and the deriver returns nothing. That reaches finish() through the
    // same failure branch as a real fallback, and counting or warning about it would fire on ordinary
    // tables of unstructured documents, which is exactly the noise that makes a warning worthless.
    MutableColumnPtr write_col = JsonColumn::create();
    auto* json_col = down_cast<JsonColumn*>(write_col.get());
    ASSIGN_OR_ABORT(auto jv1, JsonValue::parse(R"({"k1": 1})"));
    ASSIGN_OR_ABORT(auto jv2, JsonValue::parse(R"({"k2": 2})"));
    ASSIGN_OR_ABORT(auto jv3, JsonValue::parse(R"({"k3": 3})"));
    ASSIGN_OR_ABORT(auto jv4, JsonValue::parse(R"({"k4": 4})"));
    ASSIGN_OR_ABORT(auto jv5, JsonValue::parse(R"({"k5": 5})"));
    json_col->append(&jv1);
    json_col->append(&jv2);
    json_col->append(&jv3);
    json_col->append(&jv4);
    json_col->append(&jv5);

    int64_t before = FlatJsonMetrics::instance()->flat_json_write_fallback_total.value();

    MutableColumnPtr read_col = JsonColumn::create();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, "/test_flat_json_no_paths.data", write_col, read_col, nullptr);

    EXPECT_EQ(before, FlatJsonMetrics::instance()->flat_json_write_fallback_total.value());
    EXPECT_FALSE(_meta->json_meta().is_flat());
    auto* read_json = down_cast<JsonColumn*>(read_col.get());
    EXPECT_EQ(5, read_json->size());
    EXPECT_EQ(R"({"k1": 1})", read_json->debug_item(0));
}

TEST_F(FlatJsonColumnRWTest, testNullNormalFlatJson) {
    config::json_flat_null_factor = 0.4;
    MutableColumnPtr write_col = JsonColumn::create();
    auto* json_col = down_cast<JsonColumn*>(write_col.get());

    ASSIGN_OR_ABORT(auto jv1, JsonValue::parse("{\"a\": 1, \"b\": 21}"));
    ASSIGN_OR_ABORT(auto jv2, JsonValue::parse("{\"a\": 2, \"b\": 22}"));
    ASSIGN_OR_ABORT(auto jv3, JsonValue::parse("{\"a\": 3, \"b\": 23}"));
    ASSIGN_OR_ABORT(auto jv4, JsonValue::parse("{\"a\": 4, \"b\": 24}"));
    ASSIGN_OR_ABORT(auto jv5, JsonValue::parse("{\"a\": 5, \"b\": 25}"));

    json_col->append(&jv1);
    json_col->append(&jv2);
    json_col->append(&jv3);
    json_col->append(&jv4);
    json_col->append(&jv5);

    auto null_col = NullColumn::create();
    null_col->append(1);
    null_col->append(1);
    null_col->append(1);
    null_col->append(1);
    null_col->append(0);

    MutableColumnPtr write_nl_col = NullableColumn::create(std::move(write_col), std::move(null_col));

    ASSIGN_OR_ABORT(auto root_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root", 0));
    ASSIGN_OR_ABORT(auto f1_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root.a", 0));
    ASSIGN_OR_ABORT(auto f2_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root.b", 0));
    root_path->children().emplace_back(std::move(f1_path));
    root_path->children().emplace_back(std::move(f2_path));

    MutableColumnPtr read_col = NullableColumn::create(JsonColumn::create(), NullColumn::create());
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, "/test_flat_json_rw2.data", write_nl_col, read_col, root_path.get());

    auto* read_json = down_cast<const JsonColumn*>(down_cast<NullableColumn*>(read_col.get())->data_column().get());
    EXPECT_TRUE(read_json->is_flat_json());
    EXPECT_EQ(5, read_col->size());
    EXPECT_EQ("NULL", read_col->debug_item(0));
    EXPECT_EQ("{a: 5, b: 25}", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnRWTest, tesArrayFlatJson) {
    MutableColumnPtr write_col = JsonColumn::create();
    auto* json_col = down_cast<JsonColumn*>(write_col.get());

    ASSIGN_OR_ABORT(auto jv1, JsonValue::parse(R"([{"a": 1}, {"b": 21}] )"));
    ASSIGN_OR_ABORT(auto jv2, JsonValue::parse("{\"a\": 2, \"b\": 22}"));
    ASSIGN_OR_ABORT(auto jv3, JsonValue::parse("{\"a\": 3, \"b\": 23}"));
    ASSIGN_OR_ABORT(auto jv4, JsonValue::parse("{\"a\": 4, \"b\": 24}"));
    ASSIGN_OR_ABORT(auto jv5, JsonValue::parse("{\"a\": 5, \"b\": 25}"));

    json_col->append(&jv1);
    json_col->append(&jv2);
    json_col->append(&jv3);
    json_col->append(&jv4);
    json_col->append(&jv5);

    ASSIGN_OR_ABORT(auto root_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root", 0));
    ASSIGN_OR_ABORT(auto f1_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root.a", 0));
    ASSIGN_OR_ABORT(auto f2_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root.b", 0));
    root_path->children().emplace_back(std::move(f1_path));
    root_path->children().emplace_back(std::move(f2_path));

    MutableColumnPtr read_col = JsonColumn::create();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, "/test_flat_json_rw3.data", write_col, read_col, root_path.get());

    auto* read_json = down_cast<JsonColumn*>(read_col.get());
    EXPECT_TRUE(read_json->is_flat_json());
    EXPECT_EQ(5, read_json->size());
    ASSERT_EQ(2, read_json->get_flat_fields().size());
    EXPECT_EQ("{a: NULL, b: NULL}", read_json->debug_item(0));
    EXPECT_EQ("{a: 4, b: 24}", read_json->debug_item(3));
}

TEST_F(FlatJsonColumnRWTest, testEmptyFlatObject) {
    MutableColumnPtr write_col = JsonColumn::create();
    auto* json_col = down_cast<JsonColumn*>(write_col.get());

    ASSIGN_OR_ABORT(auto jv1, JsonValue::parse(R"("" )"));
    ASSIGN_OR_ABORT(auto jv2, JsonValue::parse("{\"a\": 2, \"b\": 22}"));
    ASSIGN_OR_ABORT(auto jv3, JsonValue::parse("{\"a\": 3, \"b\": 23}"));
    ASSIGN_OR_ABORT(auto jv4, JsonValue::parse("{\"a\": 4, \"b\": 24}"));
    ASSIGN_OR_ABORT(auto jv5, JsonValue::parse("{\"a\": 5, \"b\": 25}"));

    json_col->append(&jv1);
    json_col->append(&jv2);
    json_col->append(&jv3);
    json_col->append(&jv4);
    json_col->append(&jv5);

    ASSIGN_OR_ABORT(auto root_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root", 0));
    ASSIGN_OR_ABORT(auto f1_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root.a", 0));
    ASSIGN_OR_ABORT(auto f2_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root.b", 0));
    root_path->children().emplace_back(std::move(f1_path));
    root_path->children().emplace_back(std::move(f2_path));

    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;

    MutableColumnPtr read_col = JsonColumn::create();
    test_json(writer_opts, "/test_flat_json_rw4.data", write_col, read_col, root_path.get());

    auto* read_json = down_cast<JsonColumn*>(read_col.get());
    EXPECT_TRUE(read_json->is_flat_json());
    EXPECT_EQ(5, read_json->size());
    ASSERT_EQ(2, read_json->get_flat_fields().size());
    EXPECT_EQ("{a: NULL, b: NULL}", read_json->debug_item(0));
    EXPECT_EQ("{a: 4, b: 24}", read_json->debug_item(3));
}

TEST_F(FlatJsonColumnRWTest, testMergeRemainFlatJson) {
    MutableColumnPtr write_col = JsonColumn::create();
    auto* json_col = down_cast<JsonColumn*>(write_col.get());

    ASSIGN_OR_ABORT(auto jv1, JsonValue::parse(R"({"a": 1, "b": 21, "c": 31})"));
    ASSIGN_OR_ABORT(auto jv2, JsonValue::parse(R"({"a": 2, "b": 22, "d": 32})"));
    ASSIGN_OR_ABORT(auto jv3, JsonValue::parse(R"({"a": 3, "b": 23, "e": [1,2,3]})"));
    ASSIGN_OR_ABORT(auto jv4, JsonValue::parse(R"({"a": 4, "b": 24, "g": {"x": 1}})"));
    ASSIGN_OR_ABORT(auto jv5, JsonValue::parse(R"({"a": 5, "b": 25})"));

    json_col->append(&jv1);
    json_col->append(&jv2);
    json_col->append(&jv3);
    json_col->append(&jv4);
    json_col->append(&jv5);

    MutableColumnPtr read_col = JsonColumn::create();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, "/test_flat_json_rw2.data", write_col, read_col, nullptr);

    EXPECT_EQ(3, writer_opts.meta->children_columns_size());
    EXPECT_TRUE(writer_opts.meta->json_meta().is_flat());
    EXPECT_TRUE(writer_opts.meta->json_meta().has_remain());
    EXPECT_EQ("a", writer_opts.meta->children_columns(0).name());
    EXPECT_EQ("b", writer_opts.meta->children_columns(1).name());
    EXPECT_EQ("remain", writer_opts.meta->children_columns(2).name());

    auto* read_json = down_cast<JsonColumn*>(read_col.get());
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_col->size());
    EXPECT_EQ(R"({"a": 1, "b": 21, "c": 31})", read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 2, "b": 22, "d": 32})", read_col->debug_item(1));
    EXPECT_EQ(R"({"a": 3, "b": 23, "e": [1, 2, 3]})", read_col->debug_item(2));
    EXPECT_EQ(R"({"a": 4, "b": 24, "g": {"x": 1}})", read_col->debug_item(3));
    EXPECT_EQ(R"({"a": 5, "b": 25})", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnRWTest, testMergeRemainFlatJsonWithConfig) {
    MutableColumnPtr write_col = JsonColumn::create();
    auto* json_col = down_cast<JsonColumn*>(write_col.get());

    ASSIGN_OR_ABORT(auto jv1, JsonValue::parse(R"({"a": 1, "b": 21, "c": 31})"));
    ASSIGN_OR_ABORT(auto jv2, JsonValue::parse(R"({"a": 2, "b": 22, "d": 32})"));
    ASSIGN_OR_ABORT(auto jv3, JsonValue::parse(R"({"a": 3, "b": 23, "e": [1,2,3]})"));
    ASSIGN_OR_ABORT(auto jv4, JsonValue::parse(R"({"a": 4, "b": 24, "g": {"x": 1}})"));
    ASSIGN_OR_ABORT(auto jv5, JsonValue::parse(R"({"a": 5, "b": 25})"));

    json_col->append(&jv1);
    json_col->append(&jv2);
    json_col->append(&jv3);
    json_col->append(&jv4);
    json_col->append(&jv5);

    MutableColumnPtr read_col = JsonColumn::create();
    ColumnWriterOptions writer_opts;
    FlatJsonConfig config;
    writer_opts.need_flat = true;
    writer_opts.flat_json_config = &config;
    test_json(writer_opts, "/test_flat_json_rw2.data", write_col, read_col, nullptr);

    EXPECT_EQ(3, writer_opts.meta->children_columns_size());
    EXPECT_TRUE(writer_opts.meta->json_meta().is_flat());
    EXPECT_TRUE(writer_opts.meta->json_meta().has_remain());
    EXPECT_EQ("a", writer_opts.meta->children_columns(0).name());
    EXPECT_EQ("b", writer_opts.meta->children_columns(1).name());
    EXPECT_EQ("remain", writer_opts.meta->children_columns(2).name());

    auto* read_json = down_cast<JsonColumn*>(read_col.get());
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_col->size());
    EXPECT_EQ(R"({"a": 1, "b": 21, "c": 31})", read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 2, "b": 22, "d": 32})", read_col->debug_item(1));
    EXPECT_EQ(R"({"a": 3, "b": 23, "e": [1, 2, 3]})", read_col->debug_item(2));
    EXPECT_EQ(R"({"a": 4, "b": 24, "g": {"x": 1}})", read_col->debug_item(3));
    EXPECT_EQ(R"({"a": 5, "b": 25})", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnRWTest, testMergeRemainFlatJson2) {
    MutableColumnPtr write_col = JsonColumn::create();
    auto* json_col = down_cast<JsonColumn*>(write_col.get());
    std::vector<std::string> json = {
            R"({"a": 1, "b": {"b1": 22, "b2": {"b3": "abc"}, "b4": 1}, "c": 31})",
            R"({"a": 2, "b": {"b1": 23, "b2": {"b3": "efg"}, "b4": [1, 2, 3]}, "d": 32})",
            R"({"a": 3, "b": {"b1": 24, "b2": {"b3": "xyz"}, "b4": {"b5": 1}}, "e": [1, 2, 3]})",
            R"({"a": 4, "b": {"b1": 25, "b2": {"b3": "qwe"}, "b4": {"b7": 2}}, "g": {"x": 1}})",
            R"({"a": 5, "b": {"b1": 26, "b2": {"b3": "sdf"}, "b4": 23}})"};

    for (auto& x : json) {
        ASSIGN_OR_ABORT(auto jv, JsonValue::parse(x));
        json_col->append(jv);
    }

    MutableColumnPtr read_col = JsonColumn::create();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, "/test_flat_json_rw2.data", write_col, read_col, nullptr);

    EXPECT_EQ(5, writer_opts.meta->children_columns_size());
    EXPECT_TRUE(writer_opts.meta->json_meta().is_flat());
    EXPECT_TRUE(writer_opts.meta->json_meta().has_remain());
    EXPECT_EQ("a", writer_opts.meta->children_columns(0).name());
    EXPECT_EQ("b.b1", writer_opts.meta->children_columns(1).name());
    EXPECT_EQ("b.b2.b3", writer_opts.meta->children_columns(2).name());
    EXPECT_EQ("b.b4", writer_opts.meta->children_columns(3).name());
    EXPECT_EQ("remain", writer_opts.meta->children_columns(4).name());

    auto* read_json = down_cast<JsonColumn*>(read_col.get());
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_col->size());

    for (size_t i = 0; i < json.size(); i++) {
        EXPECT_EQ(json[i], read_col->debug_item(i));
    }
}

TEST_F(FlatJsonColumnRWTest, testMergeMiddleRemainFlatJson) {
    MutableColumnPtr write_col = JsonColumn::create();
    auto* json_col = down_cast<JsonColumn*>(write_col.get());

    ASSIGN_OR_ABORT(auto jv1, JsonValue::parse(R"({"a": 1, "b": 21, "c": 31})"));
    ASSIGN_OR_ABORT(auto jv2, JsonValue::parse(R"({"a": 2, "b": 22, "d": 32})"));
    ASSIGN_OR_ABORT(auto jv3, JsonValue::parse(R"({"a": 3, "b": 23, "e": [1,2,3]})"));
    ASSIGN_OR_ABORT(auto jv4, JsonValue::parse(R"({"a": 4, "b": 24, "g": {"x": 1}})"));
    ASSIGN_OR_ABORT(auto jv5, JsonValue::parse(R"({"a": 5, "b": 25})"));

    json_col->append(&jv1);
    json_col->append(&jv2);
    json_col->append(&jv3);
    json_col->append(&jv4);
    json_col->append(&jv5);

    ASSIGN_OR_ABORT(auto root_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root", 0));
    ASSIGN_OR_ABORT(auto f1_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root.a", 0));
    ASSIGN_OR_ABORT(auto f2_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root.c", 0));
    root_path->children().emplace_back(std::move(f1_path));
    root_path->children().emplace_back(std::move(f2_path));

    MutableColumnPtr read_col = JsonColumn::create();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, "/test_flat_json_rw2.data", write_col, read_col, root_path.get());

    auto* read_json = down_cast<JsonColumn*>(read_col.get());

    EXPECT_EQ(3, writer_opts.meta->children_columns_size());
    EXPECT_TRUE(writer_opts.meta->json_meta().is_flat());
    EXPECT_TRUE(writer_opts.meta->json_meta().has_remain());
    EXPECT_EQ("a", writer_opts.meta->children_columns(0).name());
    EXPECT_EQ("b", writer_opts.meta->children_columns(1).name());
    EXPECT_EQ("remain", writer_opts.meta->children_columns(2).name());

    EXPECT_TRUE(read_json->is_flat_json());
    EXPECT_EQ(5, read_col->size());
    EXPECT_EQ("{a: 1, c: 31}", read_col->debug_item(0));
    EXPECT_EQ("{a: 2, c: NULL}", read_col->debug_item(1));
    EXPECT_EQ("{a: 3, c: NULL}", read_col->debug_item(2));
    EXPECT_EQ("{a: 4, c: NULL}", read_col->debug_item(3));
    EXPECT_EQ("{a: 5, c: NULL}", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnRWTest, testMergeMiddleRemainFlatJson2) {
    config::json_flat_null_factor = 0.4;
    MutableColumnPtr write_col = JsonColumn::create();
    auto* json_col = down_cast<JsonColumn*>(write_col.get());
    std::vector<std::string> json = {
            R"({"a": 1, "b": {"b1": 22, "b2": {"b3": "abc"}, "b4": 1}, "c": 31})",
            R"({"a": 2, "b": {"b1": 23, "b2": {"b3": "efg"}, "b4": [1, 2, 3]}, "d": 32})",
            R"({"a": 3, "b": {"b1": 24, "b2": {"b3": "xyz"}, "b4": {"b5": 1}}, "e": [1, 2, 3]})",
            R"({"a": 4, "b": {"b1": 25, "b2": {"b3": "qwe"}, "b4": {"b7": 2}}, "g": {"x": 1}})",
            R"({"a": 5, "b": {"b1": 26, "b2": {"b3": "sdf"}, "b4": 23}})"};

    for (auto& x : json) {
        ASSIGN_OR_ABORT(auto jv, JsonValue::parse(x));
        json_col->append(jv);
    }

    MutableColumnPtr read_col = JsonColumn::create();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, "/test_flat_json_rw2.data", write_col, read_col, nullptr);

    EXPECT_EQ(5, writer_opts.meta->children_columns_size());
    EXPECT_TRUE(writer_opts.meta->json_meta().is_flat());
    EXPECT_TRUE(writer_opts.meta->json_meta().has_remain());
    EXPECT_EQ("a", writer_opts.meta->children_columns(0).name());
    EXPECT_EQ("b.b1", writer_opts.meta->children_columns(1).name());
    EXPECT_EQ("b.b2.b3", writer_opts.meta->children_columns(2).name());
    EXPECT_EQ("b.b4", writer_opts.meta->children_columns(3).name());
    EXPECT_EQ("remain", writer_opts.meta->children_columns(4).name());

    auto* read_json = down_cast<JsonColumn*>(read_col.get());
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_col->size());
    for (size_t i = 0; i < json.size(); i++) {
        EXPECT_EQ(json[i], read_col->debug_item(i));
    }
}

TEST_F(FlatJsonColumnRWTest, testMergeMiddleRemainFlatJson2WithConfig) {
    FlatJsonConfig config;
    config.set_flat_json_null_factor(0.4);
    MutableColumnPtr write_col = JsonColumn::create();
    auto* json_col = down_cast<JsonColumn*>(write_col.get());
    std::vector<std::string> json = {
            R"({"a": 1, "b": {"b1": 22, "b2": {"b3": "abc"}, "b4": 1}, "c": 31})",
            R"({"a": 2, "b": {"b1": 23, "b2": {"b3": "efg"}, "b4": [1, 2, 3]}, "d": 32})",
            R"({"a": 3, "b": {"b1": 24, "b2": {"b3": "xyz"}, "b4": {"b5": 1}}, "e": [1, 2, 3]})",
            R"({"a": 4, "b": {"b1": 25, "b2": {"b3": "qwe"}, "b4": {"b7": 2}}, "g": {"x": 1}})",
            R"({"a": 5, "b": {"b1": 26, "b2": {"b3": "sdf"}, "b4": 23}})"};

    for (auto& x : json) {
        ASSIGN_OR_ABORT(auto jv, JsonValue::parse(x));
        json_col->append(jv);
    }

    MutableColumnPtr read_col = JsonColumn::create();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    writer_opts.flat_json_config = &config;
    test_json(writer_opts, "/test_flat_json_rw2.data", write_col, read_col, nullptr);

    EXPECT_EQ(5, writer_opts.meta->children_columns_size());
    EXPECT_TRUE(writer_opts.meta->json_meta().is_flat());
    EXPECT_TRUE(writer_opts.meta->json_meta().has_remain());
    EXPECT_EQ("a", writer_opts.meta->children_columns(0).name());
    EXPECT_EQ("b.b1", writer_opts.meta->children_columns(1).name());
    EXPECT_EQ("b.b2.b3", writer_opts.meta->children_columns(2).name());
    EXPECT_EQ("b.b4", writer_opts.meta->children_columns(3).name());
    EXPECT_EQ("remain", writer_opts.meta->children_columns(4).name());

    auto* read_json = down_cast<JsonColumn*>(read_col.get());
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_col->size());
    for (size_t i = 0; i < json.size(); i++) {
        EXPECT_EQ(json[i], read_col->debug_item(i));
    }
}

TEST_F(FlatJsonColumnRWTest, testMergeMiddleRemainFlatJson3) {
    config::json_flat_null_factor = 0.4;
    MutableColumnPtr write_col = JsonColumn::create();
    auto* json_col = down_cast<JsonColumn*>(write_col.get());
    std::vector<std::string> json = {
            R"({"a": 1, "b": {"b1": 22, "b2": {"b3": "abc", "c1": {"c2": "a", "ce": 1},"bc": 1}, "b4": 1}})",
            R"({"a": 2, "b": {"b1": 23, "b2": {"b3": "efg", "c1": {"c2": "b", "cd": 2},"bd": 2}, "b4": [1, 2, 3]}})",
            R"({"a": 3, "b": {"b1": 24, "b2": {"b3": "xyz", "c1": {"c2": "c", "cf": 3},"be": 3}, "b4": {"b5": 1}}})",
            R"({"a": 4, "b": {"b1": 25, "b2": {"b3": "qwe", "c1": {"c2": "d", "cg": 4},"bf": 4}, "b4": {"b7": 2}}})",
            R"({"a": 5, "b": {"b1": 26, "b2": {"b3": "sdf", "c1": {"c2": "e", "ch": 5},"bg": 5}, "b4": 23}})"};

    for (auto& x : json) {
        ASSIGN_OR_ABORT(auto jv, JsonValue::parse(x));
        json_col->append(jv);
    }

    ASSIGN_OR_ABORT(auto root_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root", 0));
    ASSIGN_OR_ABORT(auto b_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root.b", 0));
    ASSIGN_OR_ABORT(auto b2_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root.b.b2", 0));

    b_path->children().emplace_back(std::move(b2_path));
    root_path->children().emplace_back(std::move(b_path));

    MutableColumnPtr read_col = JsonColumn::create();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, "/test_flat_json_rw2.data", write_col, read_col, root_path.get());

    EXPECT_EQ(6, writer_opts.meta->children_columns_size());
    EXPECT_TRUE(writer_opts.meta->json_meta().is_flat());
    EXPECT_TRUE(writer_opts.meta->json_meta().has_remain());
    EXPECT_EQ("a", writer_opts.meta->children_columns(0).name());
    EXPECT_EQ("b.b1", writer_opts.meta->children_columns(1).name());
    EXPECT_EQ("b.b2.b3", writer_opts.meta->children_columns(2).name());
    EXPECT_EQ("b.b2.c1.c2", writer_opts.meta->children_columns(3).name());
    EXPECT_EQ("b.b4", writer_opts.meta->children_columns(4).name());
    EXPECT_EQ("remain", writer_opts.meta->children_columns(5).name());

    auto* read_json = down_cast<JsonColumn*>(read_col.get());
    EXPECT_TRUE(read_json->is_flat_json());
    EXPECT_EQ(5, read_col->size());
    EXPECT_EQ(R"({b.b2: {"b3": "abc", "bc": 1, "c1": {"c2": "a", "ce": 1}}})", read_col->debug_item(0));
    EXPECT_EQ(R"({b.b2: {"b3": "efg", "bd": 2, "c1": {"c2": "b", "cd": 2}}})", read_col->debug_item(1));
    EXPECT_EQ(R"({b.b2: {"b3": "xyz", "be": 3, "c1": {"c2": "c", "cf": 3}}})", read_col->debug_item(2));
    EXPECT_EQ(R"({b.b2: {"b3": "qwe", "bf": 4, "c1": {"c2": "d", "cg": 4}}})", read_col->debug_item(3));
    EXPECT_EQ(R"({b.b2: {"b3": "sdf", "bg": 5, "c1": {"c2": "e", "ch": 5}}})", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnRWTest, testMergeMiddleRemainFlatJson3WithConfig) {
    FlatJsonConfig config;
    config.set_flat_json_null_factor(0.4);
    MutableColumnPtr write_col = JsonColumn::create();
    auto* json_col = down_cast<JsonColumn*>(write_col.get());
    std::vector<std::string> json = {
            R"({"a": 1, "b": {"b1": 22, "b2": {"b3": "abc", "c1": {"c2": "a", "ce": 1},"bc": 1}, "b4": 1}})",
            R"({"a": 2, "b": {"b1": 23, "b2": {"b3": "efg", "c1": {"c2": "b", "cd": 2},"bd": 2}, "b4": [1, 2, 3]}})",
            R"({"a": 3, "b": {"b1": 24, "b2": {"b3": "xyz", "c1": {"c2": "c", "cf": 3},"be": 3}, "b4": {"b5": 1}}})",
            R"({"a": 4, "b": {"b1": 25, "b2": {"b3": "qwe", "c1": {"c2": "d", "cg": 4},"bf": 4}, "b4": {"b7": 2}}})",
            R"({"a": 5, "b": {"b1": 26, "b2": {"b3": "sdf", "c1": {"c2": "e", "ch": 5},"bg": 5}, "b4": 23}})"};

    for (auto& x : json) {
        ASSIGN_OR_ABORT(auto jv, JsonValue::parse(x));
        json_col->append(jv);
    }

    ASSIGN_OR_ABORT(auto root_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root", 0));
    ASSIGN_OR_ABORT(auto b_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root.b", 0));
    ASSIGN_OR_ABORT(auto b2_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root.b.b2", 0));

    b_path->children().emplace_back(std::move(b2_path));
    root_path->children().emplace_back(std::move(b_path));

    MutableColumnPtr read_col = JsonColumn::create();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    writer_opts.flat_json_config = &config;
    test_json(writer_opts, "/test_flat_json_rw2.data", write_col, read_col, root_path.get());

    EXPECT_EQ(6, writer_opts.meta->children_columns_size());
    EXPECT_TRUE(writer_opts.meta->json_meta().is_flat());
    EXPECT_TRUE(writer_opts.meta->json_meta().has_remain());
    EXPECT_EQ("a", writer_opts.meta->children_columns(0).name());
    EXPECT_EQ("b.b1", writer_opts.meta->children_columns(1).name());
    EXPECT_EQ("b.b2.b3", writer_opts.meta->children_columns(2).name());
    EXPECT_EQ("b.b2.c1.c2", writer_opts.meta->children_columns(3).name());
    EXPECT_EQ("b.b4", writer_opts.meta->children_columns(4).name());
    EXPECT_EQ("remain", writer_opts.meta->children_columns(5).name());

    auto* read_json = down_cast<JsonColumn*>(read_col.get());
    EXPECT_TRUE(read_json->is_flat_json());
    EXPECT_EQ(5, read_col->size());
    EXPECT_EQ(R"({b.b2: {"b3": "abc", "bc": 1, "c1": {"c2": "a", "ce": 1}}})", read_col->debug_item(0));
    EXPECT_EQ(R"({b.b2: {"b3": "efg", "bd": 2, "c1": {"c2": "b", "cd": 2}}})", read_col->debug_item(1));
    EXPECT_EQ(R"({b.b2: {"b3": "xyz", "be": 3, "c1": {"c2": "c", "cf": 3}}})", read_col->debug_item(2));
    EXPECT_EQ(R"({b.b2: {"b3": "qwe", "bf": 4, "c1": {"c2": "d", "cg": 4}}})", read_col->debug_item(3));
    EXPECT_EQ(R"({b.b2: {"b3": "sdf", "bg": 5, "c1": {"c2": "e", "ch": 5}}})", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnRWTest, testDeepFlatJson) {
    MutableColumnPtr write_col = JsonColumn::create();
    auto* json_col = down_cast<JsonColumn*>(write_col.get());
    std::vector<std::string> json = {
            R"({"a": 1, "b": {"b1": 22, "b2": {"b3": "abc"}, "b4": 1}, "c": 31})",
            R"({"a": 2, "b": {"b1": 23, "b2": {"b3": "efg"}, "b4": [1,2,3]}, "d": 32})",
            R"({"a": 3, "b": {"b1": 24, "b2": {"b3": "xyz"}, "b4": {"b5": 1}}, "e": [1,2,3]})",
            R"({"a": 4, "b": {"b1": 25, "b2": {"b3": "qwe"}, "b4": {"b7": 2}}, "g": {"x": 1}})",
            R"({"a": 5, "b": {"b1": 26, "b2": {"b3": "sdf"}, "b4": 23}})"};

    for (auto& x : json) {
        ASSIGN_OR_ABORT(auto jv, JsonValue::parse(x));
        json_col->append(jv);
    }

    ASSIGN_OR_ABORT(auto root, ColumnAccessPath::create(TAccessPathType::FIELD, "root", 0));
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "b.b4.b5");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "b.b2.b3");

    MutableColumnPtr read_col = JsonColumn::create();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, "/test_flat_json_rw2.data", write_col, read_col, root.get());

    EXPECT_EQ(5, writer_opts.meta->children_columns_size());
    EXPECT_TRUE(writer_opts.meta->json_meta().is_flat());
    EXPECT_TRUE(writer_opts.meta->json_meta().has_remain());
    EXPECT_EQ("a", writer_opts.meta->children_columns(0).name());
    EXPECT_EQ("b.b1", writer_opts.meta->children_columns(1).name());
    EXPECT_EQ("b.b2.b3", writer_opts.meta->children_columns(2).name());
    EXPECT_EQ("b.b4", writer_opts.meta->children_columns(3).name());
    EXPECT_EQ("remain", writer_opts.meta->children_columns(4).name());

    auto* read_json = down_cast<JsonColumn*>(read_col.get());
    EXPECT_TRUE(read_json->is_flat_json());
    EXPECT_EQ(5, read_col->size());
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: "abc"})", read_col->debug_item(0));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: "efg"})", read_col->debug_item(1));
    EXPECT_EQ(R"({b.b4.b5: 1, b.b2.b3: "xyz"})", read_col->debug_item(2));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: "qwe"})", read_col->debug_item(3));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: "sdf"})", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnRWTest, testHyperFlatJson) {
    config::json_flat_null_factor = 0.4;
    config::json_flat_sparsity_factor = 0.5;

    MutableColumnPtr write_col = JsonColumn::create();
    auto* json_col = down_cast<JsonColumn*>(write_col.get());
    std::vector<std::string> json = {
            R"({"a": 1, "gg": "te1", "ff": {"f1": "985"}, "b": {"b1": 22, "b2": {"b3": "abc", "c1": {"c2": "a", "ce": 1},"bc": 1}, "b4": 1}})",
            R"({"a": 2, "gg": "te2", "ff": {"f1": "984"}, "b": {"b1": 23, "b2": {"b3": "efg", "c1": {"c2": "b", "cd": 2},"bd": 2}, "b4": [1, 2, 3]}})",
            R"({"a": 3, "gg": "te3", "ff": {"f1": "983"}, "b": {"b1": 24, "b2": {"b3": "xyz", "c1": {"c2": "c", "cf": 3},"be": 3}, "b4": {"b5": 1}}})",
            R"({"a": 4, "gg": "te4", "ff": 781, "b": {"b1": 25, "b2": {"b3": "qwe", "c1": {"c2": "d", "cg": 4},"bf": 4}, "b4": {"b7": 2}}})",
            R"({"a": 5, "gg": "te5", "ff": 782, "b": {"b1": 26, "b2": {"b3": "sdf", "c1": {"c2": "e", "ch": 5},"bg": 5}, "b4": 23}})"};

    for (auto& x : json) {
        ASSIGN_OR_ABORT(auto jv, JsonValue::parse(x));
        json_col->append(jv);
    }

    ASSIGN_OR_ABORT(auto root, ColumnAccessPath::create(TAccessPathType::FIELD, "root", 0));
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "b.b4.b5");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "b.b2.b3");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "a");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "ff.f1");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "gg.g1");

    MutableColumnPtr read_col = JsonColumn::create();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, "/test_flat_json_rw2.data", write_col, read_col, root.get());

    int index = 0;
    EXPECT_EQ(8, writer_opts.meta->children_columns_size());
    EXPECT_TRUE(writer_opts.meta->json_meta().is_flat());
    EXPECT_TRUE(writer_opts.meta->json_meta().has_remain());
    EXPECT_EQ("a", writer_opts.meta->children_columns(index++).name());
    EXPECT_EQ("b.b1", writer_opts.meta->children_columns(index++).name());
    EXPECT_EQ("b.b2.b3", writer_opts.meta->children_columns(index++).name());
    EXPECT_EQ("b.b2.c1.c2", writer_opts.meta->children_columns(index++).name());
    EXPECT_EQ("b.b4", writer_opts.meta->children_columns(index++).name());
    EXPECT_EQ("ff", writer_opts.meta->children_columns(index++).name());
    EXPECT_EQ("gg", writer_opts.meta->children_columns(index++).name());
    EXPECT_EQ("remain", writer_opts.meta->children_columns(index++).name());

    auto* read_json = down_cast<JsonColumn*>(read_col.get());
    EXPECT_TRUE(read_json->is_flat_json());
    EXPECT_EQ(5, read_col->size());
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: "abc", a: 1, ff.f1: "985", gg.g1: NULL})", read_col->debug_item(0));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: "efg", a: 2, ff.f1: "984", gg.g1: NULL})", read_col->debug_item(1));
    EXPECT_EQ(R"({b.b4.b5: 1, b.b2.b3: "xyz", a: 3, ff.f1: "983", gg.g1: NULL})", read_col->debug_item(2));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: "qwe", a: 4, ff.f1: NULL, gg.g1: NULL})", read_col->debug_item(3));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: "sdf", a: 5, ff.f1: NULL, gg.g1: NULL})", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnRWTest, testHyperFlatJsonWithConfig) {
    FlatJsonConfig config;
    config.set_flat_json_null_factor(0.4);
    config.set_flat_json_sparsity_factor(0.5);
    MutableColumnPtr write_col = JsonColumn::create();
    auto* json_col = down_cast<JsonColumn*>(write_col.get());
    std::vector<std::string> json = {
            R"({"a": 1, "gg": "te1", "ff": {"f1": "985"}, "b": {"b1": 22, "b2": {"b3": "abc", "c1": {"c2": "a", "ce": 1},"bc": 1}, "b4": 1}})",
            R"({"a": 2, "gg": "te2", "ff": {"f1": "984"}, "b": {"b1": 23, "b2": {"b3": "efg", "c1": {"c2": "b", "cd": 2},"bd": 2}, "b4": [1, 2, 3]}})",
            R"({"a": 3, "gg": "te3", "ff": {"f1": "983"}, "b": {"b1": 24, "b2": {"b3": "xyz", "c1": {"c2": "c", "cf": 3},"be": 3}, "b4": {"b5": 1}}})",
            R"({"a": 4, "gg": "te4", "ff": 781, "b": {"b1": 25, "b2": {"b3": "qwe", "c1": {"c2": "d", "cg": 4},"bf": 4}, "b4": {"b7": 2}}})",
            R"({"a": 5, "gg": "te5", "ff": 782, "b": {"b1": 26, "b2": {"b3": "sdf", "c1": {"c2": "e", "ch": 5},"bg": 5}, "b4": 23}})"};

    for (auto& x : json) {
        ASSIGN_OR_ABORT(auto jv, JsonValue::parse(x));
        json_col->append(jv);
    }

    ASSIGN_OR_ABORT(auto root, ColumnAccessPath::create(TAccessPathType::FIELD, "root", 0));
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "b.b4.b5");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "b.b2.b3");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "a");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "ff.f1");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "gg.g1");

    MutableColumnPtr read_col = JsonColumn::create();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    writer_opts.flat_json_config = &config;
    test_json(writer_opts, "/test_flat_json_rw2.data", write_col, read_col, root.get());

    int index = 0;
    EXPECT_EQ(8, writer_opts.meta->children_columns_size());
    EXPECT_TRUE(writer_opts.meta->json_meta().is_flat());
    EXPECT_TRUE(writer_opts.meta->json_meta().has_remain());
    EXPECT_EQ("a", writer_opts.meta->children_columns(index++).name());
    EXPECT_EQ("b.b1", writer_opts.meta->children_columns(index++).name());
    EXPECT_EQ("b.b2.b3", writer_opts.meta->children_columns(index++).name());
    EXPECT_EQ("b.b2.c1.c2", writer_opts.meta->children_columns(index++).name());
    EXPECT_EQ("b.b4", writer_opts.meta->children_columns(index++).name());
    EXPECT_EQ("ff", writer_opts.meta->children_columns(index++).name());
    EXPECT_EQ("gg", writer_opts.meta->children_columns(index++).name());
    EXPECT_EQ("remain", writer_opts.meta->children_columns(index++).name());

    index = 0;
    EXPECT_EQ(EncodingTypePB::PLAIN_ENCODING, writer_opts.meta->encoding());
    EXPECT_EQ(EncodingTypePB::BIT_SHUFFLE, writer_opts.meta->children_columns(index++).encoding());
    EXPECT_EQ(EncodingTypePB::BIT_SHUFFLE, writer_opts.meta->children_columns(index++).encoding());
    EXPECT_EQ(EncodingTypePB::DICT_ENCODING, writer_opts.meta->children_columns(index++).encoding());
    EXPECT_EQ(EncodingTypePB::DICT_ENCODING, writer_opts.meta->children_columns(index++).encoding());
    EXPECT_EQ(EncodingTypePB::DICT_ENCODING, writer_opts.meta->children_columns(index++).encoding());
    EXPECT_EQ(EncodingTypePB::DICT_ENCODING, writer_opts.meta->children_columns(index++).encoding());
    EXPECT_EQ(EncodingTypePB::DICT_ENCODING, writer_opts.meta->children_columns(index++).encoding());
    EXPECT_EQ(EncodingTypePB::PLAIN_ENCODING, writer_opts.meta->children_columns(index++).encoding());

    auto* read_json = down_cast<JsonColumn*>(read_col.get());
    EXPECT_TRUE(read_json->is_flat_json());
    EXPECT_EQ(5, read_col->size());
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: "abc", a: 1, ff.f1: "985", gg.g1: NULL})", read_col->debug_item(0));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: "efg", a: 2, ff.f1: "984", gg.g1: NULL})", read_col->debug_item(1));
    EXPECT_EQ(R"({b.b4.b5: 1, b.b2.b3: "xyz", a: 3, ff.f1: "983", gg.g1: NULL})", read_col->debug_item(2));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: "qwe", a: 4, ff.f1: NULL, gg.g1: NULL})", read_col->debug_item(3));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: "sdf", a: 5, ff.f1: NULL, gg.g1: NULL})", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnRWTest, testMergeRemainJson) {
    MutableColumnPtr write_col = JsonColumn::create();
    auto* json_col = down_cast<JsonColumn*>(write_col.get());

    ASSIGN_OR_ABORT(auto jv1, JsonValue::parse(R"({"a": 1, "b": 21, "c": 31})"));
    ASSIGN_OR_ABORT(auto jv2, JsonValue::parse(R"({"a": 2, "b": 22, "d": 32})"));
    ASSIGN_OR_ABORT(auto jv3, JsonValue::parse(R"({"a": 3, "b": 23, "e": [1,2,3]})"));
    ASSIGN_OR_ABORT(auto jv4, JsonValue::parse(R"({"a": 4, "b": 24, "g": {"x": 1}})"));
    ASSIGN_OR_ABORT(auto jv5, JsonValue::parse(R"({"a": 5, "b": 25})"));

    json_col->append(&jv1);
    json_col->append(&jv2);
    json_col->append(&jv3);
    json_col->append(&jv4);
    json_col->append(&jv5);

    MutableColumnPtr read_col = JsonColumn::create();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = false;
    test_json(writer_opts, "/test_flat_json_rw2.data", write_col, read_col, nullptr);

    EXPECT_EQ(0, writer_opts.meta->children_columns_size());
    EXPECT_FALSE(writer_opts.meta->json_meta().is_flat());
    EXPECT_FALSE(writer_opts.meta->json_meta().has_remain());

    auto* read_json = down_cast<JsonColumn*>(read_col.get());
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_col->size());
    EXPECT_EQ(R"({"a": 1, "b": 21, "c": 31})", read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 2, "b": 22, "d": 32})", read_col->debug_item(1));
    EXPECT_EQ(R"({"a": 3, "b": 23, "e": [1, 2, 3]})", read_col->debug_item(2));
    EXPECT_EQ(R"({"a": 4, "b": 24, "g": {"x": 1}})", read_col->debug_item(3));
    EXPECT_EQ(R"({"a": 5, "b": 25})", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnRWTest, testMergeMiddleRemainJson) {
    MutableColumnPtr write_col = JsonColumn::create();
    auto* json_col = down_cast<JsonColumn*>(write_col.get());

    ASSIGN_OR_ABORT(auto jv1, JsonValue::parse(R"({"a": 1, "b": 21, "c": 31})"));
    ASSIGN_OR_ABORT(auto jv2, JsonValue::parse(R"({"a": 2, "b": 22, "d": 32})"));
    ASSIGN_OR_ABORT(auto jv3, JsonValue::parse(R"({"a": 3, "b": 23, "e": [1,2,3]})"));
    ASSIGN_OR_ABORT(auto jv4, JsonValue::parse(R"({"a": 4, "b": 24, "g": {"x": 1}})"));
    ASSIGN_OR_ABORT(auto jv5, JsonValue::parse(R"({"a": 5, "b": 25})"));

    json_col->append(&jv1);
    json_col->append(&jv2);
    json_col->append(&jv3);
    json_col->append(&jv4);
    json_col->append(&jv5);

    ASSIGN_OR_ABORT(auto root_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root", 0));
    ASSIGN_OR_ABORT(auto f1_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root.a", 0));
    ASSIGN_OR_ABORT(auto f2_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root.c", 0));
    root_path->children().emplace_back(std::move(f1_path));
    root_path->children().emplace_back(std::move(f2_path));

    MutableColumnPtr read_col = JsonColumn::create();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = false;
    test_json(writer_opts, "/test_flat_json_rw2.data", write_col, read_col, root_path.get());

    EXPECT_EQ(0, writer_opts.meta->children_columns_size());
    EXPECT_FALSE(writer_opts.meta->json_meta().is_flat());
    EXPECT_FALSE(writer_opts.meta->json_meta().has_remain());

    auto* read_json = down_cast<JsonColumn*>(read_col.get());

    EXPECT_TRUE(read_json->is_flat_json());
    EXPECT_EQ(5, read_col->size());
    EXPECT_EQ("{a: 1, c: 31}", read_col->debug_item(0));
    EXPECT_EQ("{a: 2, c: NULL}", read_col->debug_item(1));
    EXPECT_EQ("{a: 3, c: NULL}", read_col->debug_item(2));
    EXPECT_EQ("{a: 4, c: NULL}", read_col->debug_item(3));
    EXPECT_EQ("{a: 5, c: NULL}", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnRWTest, testMergeMiddleRemainJson2) {
    config::json_flat_null_factor = 0.4;
    MutableColumnPtr write_col = JsonColumn::create();
    auto* json_col = down_cast<JsonColumn*>(write_col.get());
    std::vector<std::string> json = {
            R"({"a": 1, "b": {"b1": 22, "b2": {"b3": "abc", "c1": {"c2": "a", "ce": 1},"bc": 1}, "b4": 1}})",
            R"({"a": 2, "b": {"b1": 23, "b2": {"b3": "efg", "c1": {"c2": "b", "cd": 2},"bd": 2}, "b4": [1, 2, 3]}})",
            R"({"a": 3, "b": {"b1": 24, "b2": {"b3": "xyz", "c1": {"c2": "c", "cf": 3},"be": 3}, "b4": {"b5": 1}}})",
            R"({"a": 4, "b": {"b1": 25, "b2": {"b3": "qwe", "c1": {"c2": "d", "cg": 4},"bf": 4}, "b4": {"b7": 2}}})",
            R"({"a": 5, "b": {"b1": 26, "b2": {"b3": "sdf", "c1": {"c2": "e", "ch": 5},"bg": 5}, "b4": 23}})"};

    for (auto& x : json) {
        ASSIGN_OR_ABORT(auto jv, JsonValue::parse(x));
        json_col->append(jv);
    }

    ASSIGN_OR_ABORT(auto root_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root", 0));
    ASSIGN_OR_ABORT(auto b_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root.b", 0));
    ASSIGN_OR_ABORT(auto b2_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root.b.b2", 0));

    b_path->children().emplace_back(std::move(b2_path));
    root_path->children().emplace_back(std::move(b_path));

    MutableColumnPtr read_col = JsonColumn::create();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = false;
    test_json(writer_opts, "/test_flat_json_rw2.data", write_col, read_col, root_path.get());

    EXPECT_EQ(0, writer_opts.meta->children_columns_size());
    EXPECT_FALSE(writer_opts.meta->json_meta().is_flat());
    EXPECT_FALSE(writer_opts.meta->json_meta().has_remain());

    auto* read_json = down_cast<JsonColumn*>(read_col.get());
    EXPECT_TRUE(read_json->is_flat_json());
    EXPECT_EQ(5, read_col->size());
    EXPECT_EQ(R"({b.b2: {"b3": "abc", "bc": 1, "c1": {"c2": "a", "ce": 1}}})", read_col->debug_item(0));
    EXPECT_EQ(R"({b.b2: {"b3": "efg", "bd": 2, "c1": {"c2": "b", "cd": 2}}})", read_col->debug_item(1));
    EXPECT_EQ(R"({b.b2: {"b3": "xyz", "be": 3, "c1": {"c2": "c", "cf": 3}}})", read_col->debug_item(2));
    EXPECT_EQ(R"({b.b2: {"b3": "qwe", "bf": 4, "c1": {"c2": "d", "cg": 4}}})", read_col->debug_item(3));
    EXPECT_EQ(R"({b.b2: {"b3": "sdf", "bg": 5, "c1": {"c2": "e", "ch": 5}}})", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnRWTest, testMergeMiddleRemainJson2WithConfig) {
    FlatJsonConfig config;
    config.set_flat_json_null_factor(0.4);
    MutableColumnPtr write_col = JsonColumn::create();
    auto* json_col = down_cast<JsonColumn*>(write_col.get());
    std::vector<std::string> json = {
            R"({"a": 1, "b": {"b1": 22, "b2": {"b3": "abc", "c1": {"c2": "a", "ce": 1},"bc": 1}, "b4": 1}})",
            R"({"a": 2, "b": {"b1": 23, "b2": {"b3": "efg", "c1": {"c2": "b", "cd": 2},"bd": 2}, "b4": [1, 2, 3]}})",
            R"({"a": 3, "b": {"b1": 24, "b2": {"b3": "xyz", "c1": {"c2": "c", "cf": 3},"be": 3}, "b4": {"b5": 1}}})",
            R"({"a": 4, "b": {"b1": 25, "b2": {"b3": "qwe", "c1": {"c2": "d", "cg": 4},"bf": 4}, "b4": {"b7": 2}}})",
            R"({"a": 5, "b": {"b1": 26, "b2": {"b3": "sdf", "c1": {"c2": "e", "ch": 5},"bg": 5}, "b4": 23}})"};

    for (auto& x : json) {
        ASSIGN_OR_ABORT(auto jv, JsonValue::parse(x));
        json_col->append(jv);
    }

    ASSIGN_OR_ABORT(auto root_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root", 0));
    ASSIGN_OR_ABORT(auto b_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root.b", 0));
    ASSIGN_OR_ABORT(auto b2_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root.b.b2", 0));

    b_path->children().emplace_back(std::move(b2_path));
    root_path->children().emplace_back(std::move(b_path));

    MutableColumnPtr read_col = JsonColumn::create();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = false;
    test_json(writer_opts, "/test_flat_json_rw2.data", write_col, read_col, root_path.get());

    EXPECT_EQ(0, writer_opts.meta->children_columns_size());
    EXPECT_FALSE(writer_opts.meta->json_meta().is_flat());
    EXPECT_FALSE(writer_opts.meta->json_meta().has_remain());

    auto* read_json = down_cast<JsonColumn*>(read_col.get());
    EXPECT_TRUE(read_json->is_flat_json());
    EXPECT_EQ(5, read_col->size());
    EXPECT_EQ(R"({b.b2: {"b3": "abc", "bc": 1, "c1": {"c2": "a", "ce": 1}}})", read_col->debug_item(0));
    EXPECT_EQ(R"({b.b2: {"b3": "efg", "bd": 2, "c1": {"c2": "b", "cd": 2}}})", read_col->debug_item(1));
    EXPECT_EQ(R"({b.b2: {"b3": "xyz", "be": 3, "c1": {"c2": "c", "cf": 3}}})", read_col->debug_item(2));
    EXPECT_EQ(R"({b.b2: {"b3": "qwe", "bf": 4, "c1": {"c2": "d", "cg": 4}}})", read_col->debug_item(3));
    EXPECT_EQ(R"({b.b2: {"b3": "sdf", "bg": 5, "c1": {"c2": "e", "ch": 5}}})", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnRWTest, testDeepJson) {
    MutableColumnPtr write_col = JsonColumn::create();
    auto* json_col = down_cast<JsonColumn*>(write_col.get());
    std::vector<std::string> json = {
            R"({"a": 1, "b": {"b1": 22, "b2": {"b3": "abc"}, "b4": 1}, "c": 31})",
            R"({"a": 2, "b": {"b1": 23, "b2": {"b3": "efg"}, "b4": [1,2,3]}, "d": 32})",
            R"({"a": 3, "b": {"b1": 24, "b2": {"b3": "xyz"}, "b4": {"b5": 1}}, "e": [1,2,3]})",
            R"({"a": 4, "b": {"b1": 25, "b2": {"b3": "qwe"}, "b4": {"b7": 2}}, "g": {"x": 1}})",
            R"({"a": 5, "b": {"b1": 26, "b2": {"b3": "sdf"}, "b4": 23}})"};

    for (auto& x : json) {
        ASSIGN_OR_ABORT(auto jv, JsonValue::parse(x));
        json_col->append(jv);
    }

    ASSIGN_OR_ABORT(auto root, ColumnAccessPath::create(TAccessPathType::FIELD, "root", 0));
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "b.b4.b5");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "b.b2.b3");

    MutableColumnPtr read_col = JsonColumn::create();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = false;
    test_json(writer_opts, "/test_flat_json_rw2.data", write_col, read_col, root.get());

    EXPECT_EQ(0, writer_opts.meta->children_columns_size());
    EXPECT_FALSE(writer_opts.meta->json_meta().is_flat());
    EXPECT_FALSE(writer_opts.meta->json_meta().has_remain());

    auto* read_json = down_cast<JsonColumn*>(read_col.get());
    EXPECT_TRUE(read_json->is_flat_json());
    EXPECT_EQ(5, read_col->size());
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: "abc"})", read_col->debug_item(0));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: "efg"})", read_col->debug_item(1));
    EXPECT_EQ(R"({b.b4.b5: 1, b.b2.b3: "xyz"})", read_col->debug_item(2));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: "qwe"})", read_col->debug_item(3));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: "sdf"})", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnRWTest, testHyperJson) {
    config::json_flat_null_factor = 0.4;
    config::json_flat_sparsity_factor = 0.5;

    MutableColumnPtr write_col = JsonColumn::create();
    auto* json_col = down_cast<JsonColumn*>(write_col.get());
    std::vector<std::string> json = {
            R"({"a": 1, "gg": "te1", "ff": {"f1": "985"}, "b": {"b1": 22, "b2": {"b3": "abc", "c1": {"c2": "a", "ce": 1},"bc": 1}, "b4": 1}})",
            R"({"a": 2, "gg": "te2", "ff": {"f1": "984"}, "b": {"b1": 23, "b2": {"b3": "efg", "c1": {"c2": "b", "cd": 2},"bd": 2}, "b4": [1, 2, 3]}})",
            R"({"a": 3, "gg": "te3", "ff": {"f1": "983"}, "b": {"b1": 24, "b2": {"b3": "xyz", "c1": {"c2": "c", "cf": 3},"be": 3}, "b4": {"b5": 1}}})",
            R"({"a": 4, "gg": "te4", "ff": 781, "b": {"b1": 25, "b2": {"b3": "qwe", "c1": {"c2": "d", "cg": 4},"bf": 4}, "b4": {"b7": 2}}})",
            R"({"a": 5, "gg": "te5", "ff": 782, "b": {"b1": 26, "b2": {"b3": "sdf", "c1": {"c2": "e", "ch": 5},"bg": 5}, "b4": 23}})"};

    for (auto& x : json) {
        ASSIGN_OR_ABORT(auto jv, JsonValue::parse(x));
        json_col->append(jv);
    }

    ASSIGN_OR_ABORT(auto root, ColumnAccessPath::create(TAccessPathType::FIELD, "root", 0));
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "b.b4.b5");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "b.b2.b3");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "a");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "ff.f1");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "gg.g1");

    MutableColumnPtr read_col = JsonColumn::create();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = false;
    test_json(writer_opts, "/test_flat_json_rw2.data", write_col, read_col, root.get());

    EXPECT_EQ(0, writer_opts.meta->children_columns_size());
    EXPECT_FALSE(writer_opts.meta->json_meta().is_flat());
    EXPECT_FALSE(writer_opts.meta->json_meta().has_remain());

    auto* read_json = down_cast<JsonColumn*>(read_col.get());
    EXPECT_TRUE(read_json->is_flat_json());
    EXPECT_EQ(5, read_col->size());
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: "abc", a: 1, ff.f1: "985", gg.g1: NULL})", read_col->debug_item(0));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: "efg", a: 2, ff.f1: "984", gg.g1: NULL})", read_col->debug_item(1));
    EXPECT_EQ(R"({b.b4.b5: 1, b.b2.b3: "xyz", a: 3, ff.f1: "983", gg.g1: NULL})", read_col->debug_item(2));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: "qwe", a: 4, ff.f1: NULL, gg.g1: NULL})", read_col->debug_item(3));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: "sdf", a: 5, ff.f1: NULL, gg.g1: NULL})", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnRWTest, testHyperJsonWithConfig) {
    FlatJsonConfig config;
    config.set_flat_json_null_factor(0.4);
    config.set_flat_json_sparsity_factor(0.5);

    MutableColumnPtr write_col = JsonColumn::create();
    auto* json_col = down_cast<JsonColumn*>(write_col.get());
    std::vector<std::string> json = {
            R"({"a": 1, "gg": "te1", "ff": {"f1": "985"}, "b": {"b1": 22, "b2": {"b3": "abc", "c1": {"c2": "a", "ce": 1},"bc": 1}, "b4": 1}})",
            R"({"a": 2, "gg": "te2", "ff": {"f1": "984"}, "b": {"b1": 23, "b2": {"b3": "efg", "c1": {"c2": "b", "cd": 2},"bd": 2}, "b4": [1, 2, 3]}})",
            R"({"a": 3, "gg": "te3", "ff": {"f1": "983"}, "b": {"b1": 24, "b2": {"b3": "xyz", "c1": {"c2": "c", "cf": 3},"be": 3}, "b4": {"b5": 1}}})",
            R"({"a": 4, "gg": "te4", "ff": 781, "b": {"b1": 25, "b2": {"b3": "qwe", "c1": {"c2": "d", "cg": 4},"bf": 4}, "b4": {"b7": 2}}})",
            R"({"a": 5, "gg": "te5", "ff": 782, "b": {"b1": 26, "b2": {"b3": "sdf", "c1": {"c2": "e", "ch": 5},"bg": 5}, "b4": 23}})"};

    for (auto& x : json) {
        ASSIGN_OR_ABORT(auto jv, JsonValue::parse(x));
        json_col->append(jv);
    }

    ASSIGN_OR_ABORT(auto root, ColumnAccessPath::create(TAccessPathType::FIELD, "root", 0));
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "b.b4.b5");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "b.b2.b3");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "a");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "ff.f1");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "gg.g1");

    MutableColumnPtr read_col = JsonColumn::create();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = false;
    writer_opts.flat_json_config = &config;
    test_json(writer_opts, "/test_flat_json_rw2.data", write_col, read_col, root.get());

    EXPECT_EQ(0, writer_opts.meta->children_columns_size());
    EXPECT_FALSE(writer_opts.meta->json_meta().is_flat());
    EXPECT_FALSE(writer_opts.meta->json_meta().has_remain());

    auto* read_json = down_cast<JsonColumn*>(read_col.get());
    EXPECT_TRUE(read_json->is_flat_json());
    EXPECT_EQ(5, read_col->size());
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: "abc", a: 1, ff.f1: "985", gg.g1: NULL})", read_col->debug_item(0));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: "efg", a: 2, ff.f1: "984", gg.g1: NULL})", read_col->debug_item(1));
    EXPECT_EQ(R"({b.b4.b5: 1, b.b2.b3: "xyz", a: 3, ff.f1: "983", gg.g1: NULL})", read_col->debug_item(2));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: "qwe", a: 4, ff.f1: NULL, gg.g1: NULL})", read_col->debug_item(3));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: "sdf", a: 5, ff.f1: NULL, gg.g1: NULL})", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnRWTest, testHyperNoCastTypeJson) {
    config::json_flat_null_factor = 0.4;
    config::json_flat_sparsity_factor = 0.5;

    MutableColumnPtr write_col = JsonColumn::create();
    auto* json_col = down_cast<JsonColumn*>(write_col.get());
    std::vector<std::string> json = {
            R"({"a": 1, "gg": "te1", "ff": {"f1": "985"}, "b": {"b1": 22, "b2": {"b3": "abc", "c1": {"c2": "a", "ce": 1},"bc": 1}, "b4": 1}})",
            R"({"a": 2, "gg": "te2", "ff": {"f1": "984"}, "b": {"b1": 23, "b2": {"b3": "efg", "c1": {"c2": "b", "cd": 2},"bd": 2}, "b4": [1, 2, 3]}})",
            R"({"a": 3, "gg": "te3", "ff": {"f1": "983"}, "b": {"b1": 24, "b2": {"b3": "xyz", "c1": {"c2": "c", "cf": 3},"be": 3}, "b4": {"b5": 1}}})",
            R"({"a": 4, "gg": "te4", "ff": 781, "b": {"b1": 25, "b2": {"b3": "qwe", "c1": {"c2": "d", "cg": 4},"bf": 4}, "b4": {"b7": 2}}})",
            R"({"a": 5, "gg": "te5", "ff": 782, "b": {"b1": 26, "b2": {"b3": "sdf", "c1": {"c2": "e", "ch": 5},"bg": 5}, "b4": 23}})"};

    for (auto& x : json) {
        ASSIGN_OR_ABORT(auto jv, JsonValue::parse(x));
        json_col->append(jv);
    }

    ASSIGN_OR_ABORT(auto root, ColumnAccessPath::create(TAccessPathType::FIELD, "root", 0));
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_BIGINT, "b.b4.b5");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_VARCHAR, "b.b2.b3");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_BIGINT, "a");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "ff.f1");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_VARCHAR, "gg.g1");

    MutableColumnPtr read_col = JsonColumn::create();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, "/test_flat_json_rw2.data", write_col, read_col, root.get());

    auto* read_json = down_cast<JsonColumn*>(read_col.get());
    EXPECT_TRUE(read_json->is_flat_json());
    EXPECT_EQ(5, read_col->size());
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: 'abc', a: 1, ff.f1: "985", gg.g1: NULL})", read_col->debug_item(0));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: 'efg', a: 2, ff.f1: "984", gg.g1: NULL})", read_col->debug_item(1));
    EXPECT_EQ(R"({b.b4.b5: 1, b.b2.b3: 'xyz', a: 3, ff.f1: "983", gg.g1: NULL})", read_col->debug_item(2));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: 'qwe', a: 4, ff.f1: NULL, gg.g1: NULL})", read_col->debug_item(3));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: 'sdf', a: 5, ff.f1: NULL, gg.g1: NULL})", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnRWTest, testHyperNoCastTypeJsonWithConfig) {
    FlatJsonConfig config;
    config.set_flat_json_null_factor(0.4);
    config.set_flat_json_sparsity_factor(0.5);

    MutableColumnPtr write_col = JsonColumn::create();
    auto* json_col = down_cast<JsonColumn*>(write_col.get());
    std::vector<std::string> json = {
            R"({"a": 1, "gg": "te1", "ff": {"f1": "985"}, "b": {"b1": 22, "b2": {"b3": "abc", "c1": {"c2": "a", "ce": 1},"bc": 1}, "b4": 1}})",
            R"({"a": 2, "gg": "te2", "ff": {"f1": "984"}, "b": {"b1": 23, "b2": {"b3": "efg", "c1": {"c2": "b", "cd": 2},"bd": 2}, "b4": [1, 2, 3]}})",
            R"({"a": 3, "gg": "te3", "ff": {"f1": "983"}, "b": {"b1": 24, "b2": {"b3": "xyz", "c1": {"c2": "c", "cf": 3},"be": 3}, "b4": {"b5": 1}}})",
            R"({"a": 4, "gg": "te4", "ff": 781, "b": {"b1": 25, "b2": {"b3": "qwe", "c1": {"c2": "d", "cg": 4},"bf": 4}, "b4": {"b7": 2}}})",
            R"({"a": 5, "gg": "te5", "ff": 782, "b": {"b1": 26, "b2": {"b3": "sdf", "c1": {"c2": "e", "ch": 5},"bg": 5}, "b4": 23}})"};

    for (auto& x : json) {
        ASSIGN_OR_ABORT(auto jv, JsonValue::parse(x));
        json_col->append(jv);
    }

    ASSIGN_OR_ABORT(auto root, ColumnAccessPath::create(TAccessPathType::FIELD, "root", 0));
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_BIGINT, "b.b4.b5");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_VARCHAR, "b.b2.b3");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_BIGINT, "a");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "ff.f1");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_VARCHAR, "gg.g1");

    MutableColumnPtr read_col = JsonColumn::create();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    writer_opts.flat_json_config = &config;
    test_json(writer_opts, "/test_flat_json_rw2.data", write_col, read_col, root.get());

    auto* read_json = down_cast<JsonColumn*>(read_col.get());
    EXPECT_TRUE(read_json->is_flat_json());
    EXPECT_EQ(5, read_col->size());
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: 'abc', a: 1, ff.f1: "985", gg.g1: NULL})", read_col->debug_item(0));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: 'efg', a: 2, ff.f1: "984", gg.g1: NULL})", read_col->debug_item(1));
    EXPECT_EQ(R"({b.b4.b5: 1, b.b2.b3: 'xyz', a: 3, ff.f1: "983", gg.g1: NULL})", read_col->debug_item(2));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: 'qwe', a: 4, ff.f1: NULL, gg.g1: NULL})", read_col->debug_item(3));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: 'sdf', a: 5, ff.f1: NULL, gg.g1: NULL})", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnRWTest, testHyperCastTypeJson) {
    config::json_flat_null_factor = 0.4;
    config::json_flat_sparsity_factor = 0.5;

    MutableColumnPtr write_col = JsonColumn::create();
    auto* json_col = down_cast<JsonColumn*>(write_col.get());
    std::vector<std::string> json = {
            R"({"a": 1, "gg": "te1", "ff": {"f1": "985"}, "b": {"b1": 22, "b2": {"b3": "abc", "c1": {"c2": "a", "ce": 1},"bc": 1}, "b4": 1}})",
            R"({"a": 2, "gg": "te2", "ff": {"f1": "984"}, "b": {"b1": 23, "b2": {"b3": "efg", "c1": {"c2": "b", "cd": 2},"bd": 2}, "b4": [1, 2, 3]}})",
            R"({"a": 3, "gg": "te3", "ff": {"f1": "983"}, "b": {"b1": 24, "b2": {"b3": "xyz", "c1": {"c2": "c", "cf": 3},"be": 3}, "b4": {"b5": 1}}})",
            R"({"a": 4, "gg": "te4", "ff": 781, "b": {"b1": 25, "b2": {"b3": "qwe", "c1": {"c2": "d", "cg": 4},"bf": 4}, "b4": {"b7": 2}}})",
            R"({"a": 5, "gg": "te5", "ff": 782, "b": {"b1": 26, "b2": {"b3": "sdf", "c1": {"c2": "e", "ch": 5},"bg": 5}, "b4": 23}})"};

    for (auto& x : json) {
        ASSIGN_OR_ABORT(auto jv, JsonValue::parse(x));
        json_col->append(jv);
    }

    ASSIGN_OR_ABORT(auto root, ColumnAccessPath::create(TAccessPathType::FIELD, "root", 0));
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_DOUBLE, "b.b4.b5");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_BIGINT, "b.b2");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_VARCHAR, "a");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_BIGINT, "ff.f1");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "gg.g1");

    MutableColumnPtr read_col = JsonColumn::create();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, "/test_flat_json_rw2.data", write_col, read_col, root.get());

    auto* read_json = down_cast<JsonColumn*>(read_col.get());
    EXPECT_TRUE(read_json->is_flat_json());
    EXPECT_EQ(5, read_col->size());
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2: NULL, a: '1', ff.f1: 985, gg.g1: NULL})", read_col->debug_item(0));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2: NULL, a: '2', ff.f1: 984, gg.g1: NULL})", read_col->debug_item(1));
    EXPECT_EQ(R"({b.b4.b5: 1, b.b2: NULL, a: '3', ff.f1: 983, gg.g1: NULL})", read_col->debug_item(2));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2: NULL, a: '4', ff.f1: NULL, gg.g1: NULL})", read_col->debug_item(3));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2: NULL, a: '5', ff.f1: NULL, gg.g1: NULL})", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnRWTest, testHyperCastTypeJsonWithConfig) {
    FlatJsonConfig config;
    config.set_flat_json_null_factor(0.4);
    config.set_flat_json_sparsity_factor(0.5);

    MutableColumnPtr write_col = JsonColumn::create();
    auto* json_col = down_cast<JsonColumn*>(write_col.get());
    std::vector<std::string> json = {
            R"({"a": 1, "gg": "te1", "ff": {"f1": "985"}, "b": {"b1": 22, "b2": {"b3": "abc", "c1": {"c2": "a", "ce": 1},"bc": 1}, "b4": 1}})",
            R"({"a": 2, "gg": "te2", "ff": {"f1": "984"}, "b": {"b1": 23, "b2": {"b3": "efg", "c1": {"c2": "b", "cd": 2},"bd": 2}, "b4": [1, 2, 3]}})",
            R"({"a": 3, "gg": "te3", "ff": {"f1": "983"}, "b": {"b1": 24, "b2": {"b3": "xyz", "c1": {"c2": "c", "cf": 3},"be": 3}, "b4": {"b5": 1}}})",
            R"({"a": 4, "gg": "te4", "ff": 781, "b": {"b1": 25, "b2": {"b3": "qwe", "c1": {"c2": "d", "cg": 4},"bf": 4}, "b4": {"b7": 2}}})",
            R"({"a": 5, "gg": "te5", "ff": 782, "b": {"b1": 26, "b2": {"b3": "sdf", "c1": {"c2": "e", "ch": 5},"bg": 5}, "b4": 23}})"};

    for (auto& x : json) {
        ASSIGN_OR_ABORT(auto jv, JsonValue::parse(x));
        json_col->append(jv);
    }

    ASSIGN_OR_ABORT(auto root, ColumnAccessPath::create(TAccessPathType::FIELD, "root", 0));
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_DOUBLE, "b.b4.b5");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_BIGINT, "b.b2");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_VARCHAR, "a");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_BIGINT, "ff.f1");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "gg.g1");

    MutableColumnPtr read_col = JsonColumn::create();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    writer_opts.flat_json_config = &config;
    test_json(writer_opts, "/test_flat_json_rw2.data", write_col, read_col, root.get());

    auto* read_json = down_cast<JsonColumn*>(read_col.get());
    EXPECT_TRUE(read_json->is_flat_json());
    EXPECT_EQ(5, read_col->size());
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2: NULL, a: '1', ff.f1: 985, gg.g1: NULL})", read_col->debug_item(0));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2: NULL, a: '2', ff.f1: 984, gg.g1: NULL})", read_col->debug_item(1));
    EXPECT_EQ(R"({b.b4.b5: 1, b.b2: NULL, a: '3', ff.f1: 983, gg.g1: NULL})", read_col->debug_item(2));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2: NULL, a: '4', ff.f1: NULL, gg.g1: NULL})", read_col->debug_item(3));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2: NULL, a: '5', ff.f1: NULL, gg.g1: NULL})", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnRWTest, testHyperCastTypeJson2) {
    config::json_flat_null_factor = 0.4;
    config::json_flat_sparsity_factor = 0.5;

    MutableColumnPtr write_col = JsonColumn::create();
    auto* json_col = down_cast<JsonColumn*>(write_col.get());
    std::vector<std::string> json = {
            R"({"a": 1, "gg": "te1", "ff": {"f1": "985"}, "b": {"b1": 22, "b2": {"b3": "abc", "c1": {"c2": "a", "ce": 1},"bc": 1}, "b4": 1}})",
            R"({"a": 2, "gg": "te2", "ff": {"f1": "984"}, "b": {"b1": 23, "b2": {"b3": "efg", "c1": {"c2": "b", "cd": 2},"bd": 2}, "b4": [1, 2, 3]}})",
            R"({"a": 3, "gg": "te3", "ff": {"f1": "983"}, "b": {"b1": 24, "b2": {"b3": "xyz", "c1": {"c2": "c", "cf": 3},"be": 3}, "b4": {"b5": 1}}})",
            R"({"a": 4, "gg": "te4", "ff": 781, "b": {"b1": 25, "b2": {"b3": "qwe", "c1": {"c2": "d", "cg": 4},"bf": 4}, "b4": {"b7": 2}}})",
            R"({"a": 5, "gg": "te5", "ff": 782, "b": {"b1": 26, "b2": {"b3": "sdf", "c1": {"c2": "e", "ch": 5},"bg": 5}, "b4": 23}})"};

    for (auto& x : json) {
        ASSIGN_OR_ABORT(auto jv, JsonValue::parse(x));
        json_col->append(jv);
    }

    ASSIGN_OR_ABORT(auto root, ColumnAccessPath::create(TAccessPathType::FIELD, "root", 0));
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_DOUBLE, "b.b4.b5");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_VARCHAR, "b.b2");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_VARCHAR, "a");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_BIGINT, "ff.f1");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "gg.g1");

    MutableColumnPtr read_col = JsonColumn::create();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, "/test_flat_json_rw2.data", write_col, read_col, root.get());

    auto* read_json = down_cast<JsonColumn*>(read_col.get());
    EXPECT_TRUE(read_json->is_flat_json());
    EXPECT_EQ(5, read_col->size());
    EXPECT_EQ(
            R"({b.b4.b5: NULL, b.b2: '{"b3": "abc", "bc": 1, "c1": {"c2": "a", "ce": 1}}', a: '1', ff.f1: 985, gg.g1: NULL})",
            read_col->debug_item(0));
    EXPECT_EQ(
            R"({b.b4.b5: NULL, b.b2: '{"b3": "efg", "bd": 2, "c1": {"c2": "b", "cd": 2}}', a: '2', ff.f1: 984, gg.g1: NULL})",
            read_col->debug_item(1));
    EXPECT_EQ(
            R"({b.b4.b5: 1, b.b2: '{"b3": "xyz", "be": 3, "c1": {"c2": "c", "cf": 3}}', a: '3', ff.f1: 983, gg.g1: NULL})",
            read_col->debug_item(2));
    EXPECT_EQ(
            R"({b.b4.b5: NULL, b.b2: '{"b3": "qwe", "bf": 4, "c1": {"c2": "d", "cg": 4}}', a: '4', ff.f1: NULL, gg.g1: NULL})",
            read_col->debug_item(3));
    EXPECT_EQ(
            R"({b.b4.b5: NULL, b.b2: '{"b3": "sdf", "bg": 5, "c1": {"c2": "e", "ch": 5}}', a: '5', ff.f1: NULL, gg.g1: NULL})",
            read_col->debug_item(4));
}

TEST_F(FlatJsonColumnRWTest, testMergeRemainNullFlatJson) {
    config::json_flat_null_factor = 1;
    config::json_flat_sparsity_factor = 0.4;
    // clang-format off
    std::vector<std::string> jsons = {
        R"({"a": 1, "b": 21, "c": 31})",
        R"({"a": 2, "b": 22, "d": 32})",
        R"({"a": 3, "b": 23, "e": [1,2,3]})",
        R"({"a": 4, "b": 24, "g": {"x": 1}})",
        R"(NULL)"
    };
    // clang-format on
    auto write_col = create_json(jsons, true);
    MutableColumnPtr read_col = write_col->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, "/test_flat_json_rw2.data", write_col, read_col, nullptr);

    EXPECT_EQ(4, writer_opts.meta->children_columns_size());
    EXPECT_TRUE(writer_opts.meta->json_meta().is_flat());
    EXPECT_TRUE(writer_opts.meta->json_meta().has_remain());
    EXPECT_EQ("nulls", writer_opts.meta->children_columns(0).name());
    EXPECT_EQ("a", writer_opts.meta->children_columns(1).name());
    EXPECT_EQ("b", writer_opts.meta->children_columns(2).name());
    EXPECT_EQ("remain", writer_opts.meta->children_columns(3).name());

    auto* read_json = down_cast<const JsonColumn*>(down_cast<NullableColumn*>(read_col.get())->data_column().get());
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_col->size());
    EXPECT_EQ(R"({"a": 1, "b": 21, "c": 31})", read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 2, "b": 22, "d": 32})", read_col->debug_item(1));
    EXPECT_EQ(R"({"a": 3, "b": 23, "e": [1, 2, 3]})", read_col->debug_item(2));
    EXPECT_EQ(R"({"a": 4, "b": 24, "g": {"x": 1}})", read_col->debug_item(3));
    EXPECT_EQ(R"(NULL)", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnRWTest, testMergeRemainNullFlatJson1) {
    config::json_flat_null_factor = 0;
    config::json_flat_sparsity_factor = 0.4;
    // clang-format off
    std::vector<std::string> jsons = {
        R"({"a": 1, "b": 21, "c": 31})",
        R"({"a": 2, "b": 22, "d": 32})",
        R"({"a": 3, "b": 23, "e": [1,2,3]})",
        R"({})",
        R"(NULL)"
    };
    // clang-format on
    auto write_col = create_json(jsons, true);
    MutableColumnPtr read_col = write_col->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, "/test_flat_json_rw2.data", write_col, read_col, nullptr);

    EXPECT_EQ(0, writer_opts.meta->children_columns_size());
    EXPECT_FALSE(writer_opts.meta->json_meta().is_flat());
    EXPECT_FALSE(writer_opts.meta->json_meta().has_remain());

    auto* read_json = down_cast<const JsonColumn*>(down_cast<NullableColumn*>(read_col.get())->data_column().get());
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_col->size());
    EXPECT_EQ(R"({"a": 1, "b": 21, "c": 31})", read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 2, "b": 22, "d": 32})", read_col->debug_item(1));
    EXPECT_EQ(R"({"a": 3, "b": 23, "e": [1, 2, 3]})", read_col->debug_item(2));
    EXPECT_EQ(R"({})", read_col->debug_item(3));
    EXPECT_EQ(R"(NULL)", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnRWTest, testMergeRemainNullFlatJson2) {
    config::json_flat_null_factor = 1;
    config::json_flat_sparsity_factor = 0.4;

    std::vector<std::string> jsons = {
            R"({"a": 1, "b": {"b1": 22, "b2": {"b3": "abc"}, "b4": 1}, "c": 31})",
            R"({"a": 2, "b": {"b1": 23, "b2": {"b3": "efg"}, "b4": [1, 2, 3]}, "d": 32})",
            R"({"a": 3, "b": {"b1": 24, "b2": {"b3": "xyz"}, "b4": {"b5": 1}}, "e": [1, 2, 3]})", R"(NULL)",
            R"({"a": 5, "b": {}})"};
    auto write_col = create_json(jsons, true);
    MutableColumnPtr read_col = write_col->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, "/test_flat_json_rw2.data", write_col, read_col, nullptr);

    EXPECT_EQ(6, writer_opts.meta->children_columns_size());
    EXPECT_TRUE(writer_opts.meta->json_meta().is_flat());
    EXPECT_TRUE(writer_opts.meta->json_meta().has_remain());
    EXPECT_EQ("nulls", writer_opts.meta->children_columns(0).name());
    EXPECT_EQ("a", writer_opts.meta->children_columns(1).name());
    EXPECT_EQ("b.b1", writer_opts.meta->children_columns(2).name());
    EXPECT_EQ("b.b2.b3", writer_opts.meta->children_columns(3).name());
    EXPECT_EQ("b.b4", writer_opts.meta->children_columns(4).name());
    EXPECT_EQ("remain", writer_opts.meta->children_columns(5).name());

    auto* read_json = down_cast<const JsonColumn*>(down_cast<NullableColumn*>(read_col.get())->data_column().get());
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_col->size());

    for (size_t i = 0; i < jsons.size(); i++) {
        EXPECT_EQ(jsons[i], read_col->debug_item(i));
    }
}

TEST_F(FlatJsonColumnRWTest, testMergeMiddleRemainNullFlatJson) {
    config::json_flat_null_factor = 1;
    config::json_flat_sparsity_factor = 0.4;

    // clang-format off
    std::vector<std::string> jsons = {
        R"({"a": 1, "b": 21, "c": 31})",
        R"({"a": 2, "b": 22, "d": 32})",
        R"({"a": 3, "b": 23, "e": [1,2,3]})",
        R"({"a": 4, "b": 24, "g": {"x": 1}})",
        R"({})"
    };
    // clang-format on
    MutableColumnPtr write_col = create_json(jsons, true);

    ASSIGN_OR_ABORT(auto root_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root", 0));
    ASSIGN_OR_ABORT(auto f1_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root.a", 0));
    ASSIGN_OR_ABORT(auto f2_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root.c", 0));
    root_path->children().emplace_back(std::move(f1_path));
    root_path->children().emplace_back(std::move(f2_path));

    MutableColumnPtr read_col = write_col->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, "/test_flat_json_rw2.data", write_col, read_col, root_path.get());

    auto* read_json = down_cast<const JsonColumn*>(down_cast<NullableColumn*>(read_col.get())->data_column().get());

    EXPECT_EQ(4, writer_opts.meta->children_columns_size());
    EXPECT_TRUE(writer_opts.meta->json_meta().is_flat());
    EXPECT_TRUE(writer_opts.meta->json_meta().has_remain());
    EXPECT_EQ("nulls", writer_opts.meta->children_columns(0).name());
    EXPECT_EQ("a", writer_opts.meta->children_columns(1).name());
    EXPECT_EQ("b", writer_opts.meta->children_columns(2).name());
    EXPECT_EQ("remain", writer_opts.meta->children_columns(3).name());

    EXPECT_TRUE(read_json->is_flat_json());
    EXPECT_EQ(5, read_col->size());
    EXPECT_EQ("{a: 1, c: 31}", read_col->debug_item(0));
    EXPECT_EQ("{a: 2, c: NULL}", read_col->debug_item(1));
    EXPECT_EQ("{a: 3, c: NULL}", read_col->debug_item(2));
    EXPECT_EQ("{a: 4, c: NULL}", read_col->debug_item(3));
    EXPECT_EQ("{a: NULL, c: NULL}", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnRWTest, testMergeMiddleRemainNullFlatJson2) {
    config::json_flat_null_factor = 1;
    config::json_flat_sparsity_factor = 0.4;
    std::vector<std::string> json = {
            R"({"a": 1, "b": {"b1": 22, "b2": {"b3": "abc"}, "b4": 1}, "c": 31})",
            R"({"a": 2, "b": {"b1": 23, "b2": {"b3": "efg"}, "b4": [1, 2, 3]}, "d": 32})",
            R"({"a": 3, "b": {"b1": 24, "b2": {"b3": "xyz"}, "b4": {"b5": 1}}, "e": [1, 2, 3]})", R"(NULL)", R"(NULL)"};
    MutableColumnPtr write_col = create_json(json, true);

    MutableColumnPtr read_col = write_col->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, "/test_flat_json_rw2.data", write_col, read_col, nullptr);

    EXPECT_EQ(6, writer_opts.meta->children_columns_size());
    EXPECT_TRUE(writer_opts.meta->json_meta().is_flat());
    EXPECT_TRUE(writer_opts.meta->json_meta().has_remain());
    EXPECT_EQ("nulls", writer_opts.meta->children_columns(0).name());
    EXPECT_EQ("a", writer_opts.meta->children_columns(1).name());
    EXPECT_EQ("b.b1", writer_opts.meta->children_columns(2).name());
    EXPECT_EQ("b.b2.b3", writer_opts.meta->children_columns(3).name());
    EXPECT_EQ("b.b4", writer_opts.meta->children_columns(4).name());
    EXPECT_EQ("remain", writer_opts.meta->children_columns(5).name());

    auto* read_json = down_cast<const JsonColumn*>(down_cast<NullableColumn*>(read_col.get())->data_column().get());
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_col->size());
    for (size_t i = 0; i < json.size(); i++) {
        EXPECT_EQ(json[i], read_col->debug_item(i));
    }
}

TEST_F(FlatJsonColumnRWTest, testMergeMiddleRemainNullFlatJson3) {
    config::json_flat_null_factor = 1;
    config::json_flat_sparsity_factor = 0.4;
    std::vector<std::string> json = {
            R"({"a": 1, "b": {"b1": 22, "b2": {"b3": "abc", "c1": {"c2": "a", "ce": 1},"bc": 1}, "b4": 1}})",
            R"({"a": 2, "b": {"b1": 23, "b2": {"b3": "efg", "c1": {"c2": "b", "cd": 2},"bd": 2}, "b4": [1, 2, 3]}})",
            R"({"a": 3, "b": {"b1": 24, "b2": {"b3": "xyz", "c1": {"c2": "c", "cf": 3},"be": 3}, "b4": {"b5": 1}}})",
            R"({"a": 4, "b": {"b1": 25, "b2": {"b3": "qwe", "c1": {"c2": "d", "cg": 4},"bf": 4}, "b4": {"b7": 2}}})",
            R"({"a": 5, "b": {"b1": 26, "b2": {"b3": "sdf", "c1": {"c2": "e", "ch": 5},"bg": 5}, "b4": 23}})"};
    MutableColumnPtr write_col = create_json(json, true);

    ASSIGN_OR_ABORT(auto root_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root", 0));
    ASSIGN_OR_ABORT(auto b_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root.b", 0));
    ASSIGN_OR_ABORT(auto b2_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root.b.b2", 0));

    b_path->children().emplace_back(std::move(b2_path));
    root_path->children().emplace_back(std::move(b_path));

    MutableColumnPtr read_col = write_col->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, "/test_flat_json_rw2.data", write_col, read_col, root_path.get());

    EXPECT_EQ(7, writer_opts.meta->children_columns_size());
    EXPECT_TRUE(writer_opts.meta->json_meta().is_flat());
    EXPECT_TRUE(writer_opts.meta->json_meta().has_remain());
    EXPECT_EQ("nulls", writer_opts.meta->children_columns(0).name());
    EXPECT_EQ("a", writer_opts.meta->children_columns(1).name());
    EXPECT_EQ("b.b1", writer_opts.meta->children_columns(2).name());
    EXPECT_EQ("b.b2.b3", writer_opts.meta->children_columns(3).name());
    EXPECT_EQ("b.b2.c1.c2", writer_opts.meta->children_columns(4).name());
    EXPECT_EQ("b.b4", writer_opts.meta->children_columns(5).name());
    EXPECT_EQ("remain", writer_opts.meta->children_columns(6).name());

    auto* read_json = down_cast<const JsonColumn*>(down_cast<NullableColumn*>(read_col.get())->data_column().get());
    EXPECT_TRUE(read_json->is_flat_json());
    EXPECT_EQ(5, read_col->size());
    EXPECT_EQ(R"({b.b2: {"b3": "abc", "bc": 1, "c1": {"c2": "a", "ce": 1}}})", read_col->debug_item(0));
    EXPECT_EQ(R"({b.b2: {"b3": "efg", "bd": 2, "c1": {"c2": "b", "cd": 2}}})", read_col->debug_item(1));
    EXPECT_EQ(R"({b.b2: {"b3": "xyz", "be": 3, "c1": {"c2": "c", "cf": 3}}})", read_col->debug_item(2));
    EXPECT_EQ(R"({b.b2: {"b3": "qwe", "bf": 4, "c1": {"c2": "d", "cg": 4}}})", read_col->debug_item(3));
    EXPECT_EQ(R"({b.b2: {"b3": "sdf", "bg": 5, "c1": {"c2": "e", "ch": 5}}})", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnRWTest, testDeepNullFlatJson) {
    config::json_flat_null_factor = 1;
    config::json_flat_sparsity_factor = 0.4;

    std::vector<std::string> json = {R"({"a": 1, "b": {"b1": 22, "b2": {"b3": "abc"}, "b4": 1}, "c": 31})",
                                     R"({"a": 2, "b": {"b1": 23, "b2": {"b3": "efg"}, "b4": [1,2,3]}, "d": 32})",
                                     R"({"a": 3, "b": {"b1": 24, "b2": {"b3": "xyz"}, "b4": {"b5": 1}}, "e": [1,2,3]})",
                                     R"(NULL)", R"({"a": 5, "b": {"b1": 26, "b2": {}, "b4": 23}})"};

    MutableColumnPtr write_col = create_json(json, true);
    ASSIGN_OR_ABORT(auto root, ColumnAccessPath::create(TAccessPathType::FIELD, "root", 0));
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "b.b4.b5");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "b.b2.b3");

    MutableColumnPtr read_col = write_col->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, "/test_flat_json_rw2.data", write_col, read_col, root.get());

    EXPECT_EQ(6, writer_opts.meta->children_columns_size());
    EXPECT_TRUE(writer_opts.meta->json_meta().is_flat());
    EXPECT_TRUE(writer_opts.meta->json_meta().has_remain());
    EXPECT_EQ("nulls", writer_opts.meta->children_columns(0).name());
    EXPECT_EQ("a", writer_opts.meta->children_columns(1).name());
    EXPECT_EQ("b.b1", writer_opts.meta->children_columns(2).name());
    EXPECT_EQ("b.b2.b3", writer_opts.meta->children_columns(3).name());
    EXPECT_EQ("b.b4", writer_opts.meta->children_columns(4).name());
    EXPECT_EQ("remain", writer_opts.meta->children_columns(5).name());

    auto* read_json = down_cast<const JsonColumn*>(down_cast<NullableColumn*>(read_col.get())->data_column().get());
    EXPECT_TRUE(read_json->is_flat_json());
    EXPECT_EQ(5, read_col->size());
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: "abc"})", read_col->debug_item(0));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: "efg"})", read_col->debug_item(1));
    EXPECT_EQ(R"({b.b4.b5: 1, b.b2.b3: "xyz"})", read_col->debug_item(2));
    EXPECT_EQ(R"(NULL)", read_col->debug_item(3));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: NULL})", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnRWTest, testHyperNullFlatJson) {
    config::json_flat_null_factor = 1;
    config::json_flat_sparsity_factor = 0.4;

    std::vector<std::string> json = {
            R"({"a": 1, "gg": "te1", "ff": {"f1": "985"}, "b": {"b1": 22, "b2": {"b3": "abc", "c1": {"c2": "a", "ce": 1},"bc": 1}, "b4": 1}})",
            R"({"a": 2, "gg": "te2", "ff": {"f1": "984"}, "b": {"b1": 23, "b2": {"b3": "efg", "c1": {"c2": "b", "cd": 2},"bd": 2}, "b4": [1, 2, 3]}})",
            R"({"a": 3, "gg": "te3", "ff": {"f1": "983"}, "b": {"b1": 24, "b2": {"b3": "xyz", "c1": {"c2": "c", "cf": 3},"be": 3}, "b4": {"b5": 1}}})",
            R"({"a": 4, "gg": "te4", "ff": 781, "b": {"b1": 25, "b2": {"b3": "qwe", "c1": {"c2": "d", "cg": 4},"bf": 4}, "b4": {"b7": 2}}})",
            R"(NULL)"};
    MutableColumnPtr write_col = create_json(json, true);

    ASSIGN_OR_ABORT(auto root, ColumnAccessPath::create(TAccessPathType::FIELD, "root", 0));
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_DOUBLE, "b.b4.b5");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_VARCHAR, "b.b2");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_VARCHAR, "a");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_BIGINT, "ff.f1");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "gg.g1");

    MutableColumnPtr read_col = write_col->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, "/test_flat_json_rw2.data", write_col, read_col, root.get());

    EXPECT_EQ(9, writer_opts.meta->children_columns_size());
    EXPECT_TRUE(writer_opts.meta->json_meta().is_flat());
    EXPECT_TRUE(writer_opts.meta->json_meta().has_remain());
    int index = 0;
    EXPECT_EQ("nulls", writer_opts.meta->children_columns(index++).name());
    EXPECT_EQ("a", writer_opts.meta->children_columns(index++).name());
    EXPECT_EQ("b.b1", writer_opts.meta->children_columns(index++).name());
    EXPECT_EQ("b.b2.b3", writer_opts.meta->children_columns(index++).name());
    EXPECT_EQ("b.b2.c1.c2", writer_opts.meta->children_columns(index++).name());
    EXPECT_EQ("b.b4", writer_opts.meta->children_columns(index++).name());
    EXPECT_EQ("ff", writer_opts.meta->children_columns(index++).name());
    EXPECT_EQ("gg", writer_opts.meta->children_columns(index++).name());
    EXPECT_EQ("remain", writer_opts.meta->children_columns(index++).name());

    auto* read_json = down_cast<JsonColumn*>(down_cast<NullableColumn*>(read_col.get())->data_column_raw_ptr());
    EXPECT_TRUE(read_json->is_flat_json());
    EXPECT_EQ(5, read_col->size());
    EXPECT_EQ(
            R"({b.b4.b5: NULL, b.b2: '{"b3": "abc", "bc": 1, "c1": {"c2": "a", "ce": 1}}', a: '1', ff.f1: 985, gg.g1: NULL})",
            read_col->debug_item(0));
    EXPECT_EQ(
            R"({b.b4.b5: NULL, b.b2: '{"b3": "efg", "bd": 2, "c1": {"c2": "b", "cd": 2}}', a: '2', ff.f1: 984, gg.g1: NULL})",
            read_col->debug_item(1));
    EXPECT_EQ(
            R"({b.b4.b5: 1, b.b2: '{"b3": "xyz", "be": 3, "c1": {"c2": "c", "cf": 3}}', a: '3', ff.f1: 983, gg.g1: NULL})",
            read_col->debug_item(2));
    EXPECT_EQ(
            R"({b.b4.b5: NULL, b.b2: '{"b3": "qwe", "bf": 4, "c1": {"c2": "d", "cg": 4}}', a: '4', ff.f1: NULL, gg.g1: NULL})",
            read_col->debug_item(3));
    EXPECT_EQ(R"(NULL)", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnRWTest, testMergeRemainNullJson) {
    config::json_flat_null_factor = 1;
    config::json_flat_sparsity_factor = 0.4;

    // clang-format off
    std::vector<std::string> jsons = {
            R"({"a": 1, "b": 21, "c": 31})",
            R"({"a": 2, "b": 22, "d": 32})",
            R"({"a": 3, "b": 23, "e": [1,2,3]})",
            R"({})",
            R"(NULL)"
    };
    // clang-format on
    MutableColumnPtr write_col = create_json(jsons, true);

    MutableColumnPtr read_col = write_col->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = false;
    test_json(writer_opts, "/test_flat_json_rw2.data", write_col, read_col, nullptr);

    EXPECT_EQ(0, writer_opts.meta->children_columns_size());
    EXPECT_FALSE(writer_opts.meta->json_meta().is_flat());
    EXPECT_FALSE(writer_opts.meta->json_meta().has_remain());

    auto* read_json = down_cast<const JsonColumn*>(down_cast<NullableColumn*>(read_col.get())->data_column().get());
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_col->size());
    EXPECT_EQ(R"({"a": 1, "b": 21, "c": 31})", read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 2, "b": 22, "d": 32})", read_col->debug_item(1));
    EXPECT_EQ(R"({"a": 3, "b": 23, "e": [1, 2, 3]})", read_col->debug_item(2));
    EXPECT_EQ(R"({})", read_col->debug_item(3));
    EXPECT_EQ(R"(NULL)", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnRWTest, testMergeMiddleRemainNullJson) {
    config::json_flat_null_factor = 1;
    config::json_flat_sparsity_factor = 0.4;

    // clang-format off
    std::vector<std::string> jsons = {
            R"({"a": 1, "b": 21, "c": 31})",
            R"({"a": 2, "b": 22, "d": 32})",
            R"({"a": 3, "b": 23, "e": [1,2,3]})",
            R"({})",
            R"(NULL)"
    };
    // clang-format on
    MutableColumnPtr write_col = create_json(jsons, true);

    ASSIGN_OR_ABORT(auto root_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root", 0));
    ASSIGN_OR_ABORT(auto f1_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root.a", 0));
    ASSIGN_OR_ABORT(auto f2_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root.c", 0));
    root_path->children().emplace_back(std::move(f1_path));
    root_path->children().emplace_back(std::move(f2_path));

    MutableColumnPtr read_col = write_col->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = false;
    test_json(writer_opts, "/test_flat_json_rw2.data", write_col, read_col, root_path.get());

    EXPECT_EQ(0, writer_opts.meta->children_columns_size());
    EXPECT_FALSE(writer_opts.meta->json_meta().is_flat());
    EXPECT_FALSE(writer_opts.meta->json_meta().has_remain());

    auto* read_json = down_cast<JsonColumn*>(down_cast<NullableColumn*>(read_col.get())->data_column_raw_ptr());

    EXPECT_TRUE(read_json->is_flat_json());
    EXPECT_EQ(5, read_col->size());
    EXPECT_EQ("{a: 1, c: 31}", read_col->debug_item(0));
    EXPECT_EQ("{a: 2, c: NULL}", read_col->debug_item(1));
    EXPECT_EQ("{a: 3, c: NULL}", read_col->debug_item(2));
    EXPECT_EQ("{a: NULL, c: NULL}", read_col->debug_item(3));
    EXPECT_EQ("NULL", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnRWTest, testMergeMiddleRemainNullJson2) {
    config::json_flat_null_factor = 1;
    config::json_flat_sparsity_factor = 0.4;

    std::vector<std::string> json = {
            R"({"a": 1, "b": {"b1": 22, "b2": {"b3": "abc", "c1": {"c2": "a", "ce": 1},"bc": 1}, "b4": 1}})",
            R"({"a": 2, "b": {"b1": 23, "b2": {"b3": "efg", "c1": {"c2": "b", "cd": 2},"bd": 2}, "b4": [1, 2, 3]}})",
            R"({"a": 3, "b": {"b1": 24, "b2": {"b3": "xyz", "c1": {"c2": "c", "cf": 3},"be": 3}, "b4": {"b5": 1}}})",
            R"({})", R"(NULL)"};

    MutableColumnPtr write_col = create_json(json, true);

    ASSIGN_OR_ABORT(auto root_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root", 0));
    ASSIGN_OR_ABORT(auto b_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root.b", 0));
    ASSIGN_OR_ABORT(auto b2_path, ColumnAccessPath::create(TAccessPathType::FIELD, "root.b.b2", 0));

    b_path->children().emplace_back(std::move(b2_path));
    root_path->children().emplace_back(std::move(b_path));

    MutableColumnPtr read_col = write_col->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = false;
    test_json(writer_opts, "/test_flat_json_rw2.data", write_col, read_col, root_path.get());

    EXPECT_EQ(0, writer_opts.meta->children_columns_size());
    EXPECT_FALSE(writer_opts.meta->json_meta().is_flat());
    EXPECT_FALSE(writer_opts.meta->json_meta().has_remain());

    auto* read_json = down_cast<JsonColumn*>(down_cast<NullableColumn*>(read_col.get())->data_column_raw_ptr());
    EXPECT_TRUE(read_json->is_flat_json());
    EXPECT_EQ(5, read_col->size());
    EXPECT_EQ(R"({b.b2: {"b3": "abc", "bc": 1, "c1": {"c2": "a", "ce": 1}}})", read_col->debug_item(0));
    EXPECT_EQ(R"({b.b2: {"b3": "efg", "bd": 2, "c1": {"c2": "b", "cd": 2}}})", read_col->debug_item(1));
    EXPECT_EQ(R"({b.b2: {"b3": "xyz", "be": 3, "c1": {"c2": "c", "cf": 3}}})", read_col->debug_item(2));
    EXPECT_EQ(R"({b.b2: NULL})", read_col->debug_item(3));
    EXPECT_EQ(R"(NULL)", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnRWTest, testDeepNullJson) {
    config::json_flat_null_factor = 1;
    config::json_flat_sparsity_factor = 0.4;

    std::vector<std::string> json = {R"({"a": 1, "b": {"b1": 22, "b2": {"b3": "abc"}, "b4": 1}, "c": 31})",
                                     R"({"a": 2, "b": {"b1": 23, "b2": {"b3": "efg"}, "b4": [1,2,3]}, "d": 32})",
                                     R"({"a": 3, "b": {"b1": 24, "b2": {"b3": "xyz"}, "b4": {"b5": 1}}, "e": [1,2,3]})",
                                     R"({"a": 4, "b": {}, "g": {"x": 1}})", R"(NULL)"};

    MutableColumnPtr write_col = create_json(json, true);

    ASSIGN_OR_ABORT(auto root, ColumnAccessPath::create(TAccessPathType::FIELD, "root", 0));
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "b.b4.b5");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "b.b2.b3");

    MutableColumnPtr read_col = write_col->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = false;
    test_json(writer_opts, "/test_flat_json_rw2.data", write_col, read_col, root.get());

    EXPECT_EQ(0, writer_opts.meta->children_columns_size());
    EXPECT_FALSE(writer_opts.meta->json_meta().is_flat());
    EXPECT_FALSE(writer_opts.meta->json_meta().has_remain());

    auto* read_json = down_cast<JsonColumn*>(down_cast<NullableColumn*>(read_col.get())->data_column_raw_ptr());
    EXPECT_TRUE(read_json->is_flat_json());
    EXPECT_EQ(5, read_col->size());
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: "abc"})", read_col->debug_item(0));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: "efg"})", read_col->debug_item(1));
    EXPECT_EQ(R"({b.b4.b5: 1, b.b2.b3: "xyz"})", read_col->debug_item(2));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: NULL})", read_col->debug_item(3));
    EXPECT_EQ(R"(NULL)", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnRWTest, testHyperNullJson) {
    config::json_flat_null_factor = 1;
    config::json_flat_sparsity_factor = 0.4;

    std::vector<std::string> json = {
            R"({"a": 1, "gg": "te1", "ff": {"f1": "985"}, "b": {"b1": 22, "b2": {"b3": "abc", "c1": {"c2": "a", "ce": 1},"bc": 1}, "b4": 1}})",
            R"({"a": 2, "gg": "te2", "ff": {"f1": "984"}, "b": {"b1": 23, "b2": {"b3": "efg", "c1": {"c2": "b", "cd": 2},"bd": 2}, "b4": [1, 2, 3]}})",
            R"({"a": 3, "gg": "te3", "ff": {"f1": "983"}, "b": {"b1": 24, "b2": {"b3": "xyz", "c1": {"c2": "c", "cf": 3},"be": 3}, "b4": {"b5": 1}}})",
            R"({"a": 4, "gg": "te4", "ff": 781, "b": {"b1": 25, "b2": {"b3": "qwe", "c1": {"c2": "d", "cg": 4},"bf": 4}, "b4": {"b7": 2}}})",
            R"(NULL)"};

    auto write_col = create_json(json, true);

    ASSIGN_OR_ABORT(auto root, ColumnAccessPath::create(TAccessPathType::FIELD, "root", 0));
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "b.b4.b5");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "b.b2.b3");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "a");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "ff.f1");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "gg.g1");

    MutableColumnPtr read_col = write_col->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = false;
    test_json(writer_opts, "/test_flat_json_rw2.data", write_col, read_col, root.get());

    EXPECT_EQ(0, writer_opts.meta->children_columns_size());
    EXPECT_FALSE(writer_opts.meta->json_meta().is_flat());
    EXPECT_FALSE(writer_opts.meta->json_meta().has_remain());

    auto* read_json = down_cast<JsonColumn*>(down_cast<NullableColumn*>(read_col.get())->data_column_raw_ptr());
    EXPECT_TRUE(read_json->is_flat_json());
    EXPECT_EQ(5, read_col->size());
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: "abc", a: 1, ff.f1: "985", gg.g1: NULL})", read_col->debug_item(0));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: "efg", a: 2, ff.f1: "984", gg.g1: NULL})", read_col->debug_item(1));
    EXPECT_EQ(R"({b.b4.b5: 1, b.b2.b3: "xyz", a: 3, ff.f1: "983", gg.g1: NULL})", read_col->debug_item(2));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: "qwe", a: 4, ff.f1: NULL, gg.g1: NULL})", read_col->debug_item(3));
    EXPECT_EQ(R"(NULL)", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnRWTest, testHyperNullJson2) {
    config::json_flat_null_factor = 0;
    config::json_flat_sparsity_factor = 0.4;

    std::vector<std::string> json = {
            R"({"a": 1, "gg": "te1", "ff": {"f1": "985"}, "b": {"b1": 22, "b2": {"b3": "abc", "c1": {"c2": "a", "ce": 1},"bc": 1}, "b4": 1}})",
            R"({"a": 2, "gg": "te2", "ff": {"f1": "984"}, "b": {"b1": 23, "b2": {"b3": "efg", "c1": {"c2": "b", "cd": 2},"bd": 2}, "b4": [1, 2, 3]}})",
            R"({"a": 3, "gg": "te3", "ff": {"f1": "983"}, "b": {"b1": 24, "b2": {"b3": "xyz", "c1": {"c2": "c", "cf": 3},"be": 3}, "b4": {"b5": 1}}})",
            R"({"a": 4, "gg": "te4", "ff": 781, "b": {"b1": 25, "b2": {"b3": "qwe", "c1": {"c2": "d", "cg": 4},"bf": 4}, "b4": {"b7": 2}}})",
            R"(NULL)"};

    auto write_col = create_json(json, true);

    ASSIGN_OR_ABORT(auto root, ColumnAccessPath::create(TAccessPathType::FIELD, "root", 0));
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "b.b4.b5");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "b.b2.b3");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "a");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "ff.f1");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "gg.g1");

    MutableColumnPtr read_col = write_col->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, "/test_flat_json_rw2.data", write_col, read_col, root.get());

    EXPECT_EQ(0, writer_opts.meta->children_columns_size());
    EXPECT_FALSE(writer_opts.meta->json_meta().is_flat());
    EXPECT_FALSE(writer_opts.meta->json_meta().has_remain());

    auto* read_json = down_cast<JsonColumn*>(down_cast<NullableColumn*>(read_col.get())->data_column_raw_ptr());
    EXPECT_TRUE(read_json->is_flat_json());
    EXPECT_EQ(5, read_col->size());
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: "abc", a: 1, ff.f1: "985", gg.g1: NULL})", read_col->debug_item(0));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: "efg", a: 2, ff.f1: "984", gg.g1: NULL})", read_col->debug_item(1));
    EXPECT_EQ(R"({b.b4.b5: 1, b.b2.b3: "xyz", a: 3, ff.f1: "983", gg.g1: NULL})", read_col->debug_item(2));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: "qwe", a: 4, ff.f1: NULL, gg.g1: NULL})", read_col->debug_item(3));
    EXPECT_EQ(R"(NULL)", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnRWTest, testHyperNoCastTypeNullJson) {
    config::json_flat_null_factor = 1;
    config::json_flat_sparsity_factor = 0.4;

    std::vector<std::string> json = {
            R"({"a": 1, "gg": "te1", "ff": {"f1": "985"}, "b": {"b1": 22, "b2": {"b3": "abc", "c1": {"c2": "a", "ce": 1},"bc": 1}, "b4": 1}})",
            R"({"a": 2, "gg": "te2", "ff": {"f1": "984"}, "b": {"b1": 23, "b2": {"b3": "efg", "c1": {"c2": "b", "cd": 2},"bd": 2}, "b4": [1, 2, 3]}})",
            R"({"a": 3, "gg": "te3", "ff": {"f1": "983"}, "b": {"b1": 24, "b2": {"b3": "xyz", "c1": {"c2": "c", "cf": 3},"be": 3}, "b4": {"b5": 1}}})",
            R"({"a": 4, "gg": "te4", "ff": 781, "b": {"b1": 25, "b2": {}, "b4": {"b7": 2}}})", R"(NULL)"};

    MutableColumnPtr write_col = create_json(json, true);

    ASSIGN_OR_ABORT(auto root, ColumnAccessPath::create(TAccessPathType::FIELD, "root", 0));
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_BIGINT, "b.b4.b5");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_VARCHAR, "b.b2.b3");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_BIGINT, "a");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "ff.f1");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_VARCHAR, "gg.g1");

    MutableColumnPtr read_col = write_col->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, "/test_flat_json_rw2.data", write_col, read_col, root.get());

    auto* read_json = down_cast<JsonColumn*>(down_cast<NullableColumn*>(read_col.get())->data_column_raw_ptr());
    EXPECT_TRUE(read_json->is_flat_json());
    EXPECT_EQ(5, read_col->size());
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: 'abc', a: 1, ff.f1: "985", gg.g1: NULL})", read_col->debug_item(0));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: 'efg', a: 2, ff.f1: "984", gg.g1: NULL})", read_col->debug_item(1));
    EXPECT_EQ(R"({b.b4.b5: 1, b.b2.b3: 'xyz', a: 3, ff.f1: "983", gg.g1: NULL})", read_col->debug_item(2));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2.b3: NULL, a: 4, ff.f1: NULL, gg.g1: NULL})", read_col->debug_item(3));
    EXPECT_EQ(R"(NULL)", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnRWTest, testHyperCastTypeNullJson) {
    config::json_flat_null_factor = 1;
    config::json_flat_sparsity_factor = 0.4;

    std::vector<std::string> json = {
            R"({"a": 1, "gg": "te1", "ff": {"f1": "985"}, "b": {"b1": 22, "b2": {"b3": "abc", "c1": {"c2": "a", "ce": 1},"bc": 1}, "b4": 1}})",
            R"({"a": 2, "gg": "te2", "ff": {"f1": "984"}, "b": {"b1": 23, "b2": {"b3": "efg", "c1": {"c2": "b", "cd": 2},"bd": 2}, "b4": [1, 2, 3]}})",
            R"({"a": 3, "gg": "te3", "ff": {"f1": "983"}, "b": {"b1": 24, "b2": {"b3": "xyz", "c1": {"c2": "c", "cf": 3},"be": 3}, "b4": {"b5": 1}}})",
            R"({"a": 4, "gg": "te4", "ff": 781, "b": {}})", R"(NULL)"};
    MutableColumnPtr write_col = create_json(json, true);

    ASSIGN_OR_ABORT(auto root, ColumnAccessPath::create(TAccessPathType::FIELD, "root", 0));
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_DOUBLE, "b.b4.b5");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_BIGINT, "b.b2");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_VARCHAR, "a");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_BIGINT, "ff.f1");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "gg.g1");

    MutableColumnPtr read_col = write_col->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, "/test_flat_json_rw2.data", write_col, read_col, root.get());

    auto* read_json = down_cast<JsonColumn*>(down_cast<NullableColumn*>(read_col.get())->data_column_raw_ptr());
    EXPECT_TRUE(read_json->is_flat_json());
    EXPECT_EQ(5, read_col->size());
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2: NULL, a: '1', ff.f1: 985, gg.g1: NULL})", read_col->debug_item(0));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2: NULL, a: '2', ff.f1: 984, gg.g1: NULL})", read_col->debug_item(1));
    EXPECT_EQ(R"({b.b4.b5: 1, b.b2: NULL, a: '3', ff.f1: 983, gg.g1: NULL})", read_col->debug_item(2));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2: NULL, a: '4', ff.f1: NULL, gg.g1: NULL})", read_col->debug_item(3));
    EXPECT_EQ(R"(NULL)", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnRWTest, testHyperCastTypeNullJson2) {
    config::json_flat_null_factor = 1;
    config::json_flat_sparsity_factor = 0.4;

    std::vector<std::string> json = {
            R"({"a": 1, "gg": "te1", "ff": {"f1": "985"}, "b": {"b1": 22, "b2": {"b3": "abc", "c1": {"c2": "a", "ce": 1},"bc": 1}, "b4": 1}})",
            R"({"a": 2, "gg": "te2", "ff": {"f1": "984"}, "b": {"b1": 23, "b2": {"b3": "efg", "c1": {"c2": "b", "cd": 2},"bd": 2}, "b4": [1, 2, 3]}})",
            R"({"a": 3, "gg": "te3", "ff": {"f1": "983"}, "b": {"b1": 24, "b2": {"b3": "xyz", "c1": {"c2": "c", "cf": 3},"be": 3}, "b4": {"b5": 1}}})",
            R"({"a": 4, "gg": "te4", "ff": 781, "b": {}})", R"(NULL)"};
    MutableColumnPtr write_col = create_json(json, true);

    ASSIGN_OR_ABORT(auto root, ColumnAccessPath::create(TAccessPathType::FIELD, "root", 0));
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_DOUBLE, "b.b4.b5");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_VARCHAR, "b.b2");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_VARCHAR, "a");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_BIGINT, "ff.f1");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "gg.g1");

    MutableColumnPtr read_col = write_col->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, "/test_flat_json_rw2.data", write_col, read_col, root.get());

    auto* read_json = down_cast<JsonColumn*>(down_cast<NullableColumn*>(read_col.get())->data_column_raw_ptr());
    EXPECT_TRUE(read_json->is_flat_json());
    EXPECT_EQ(5, read_col->size());
    EXPECT_EQ(
            R"({b.b4.b5: NULL, b.b2: '{"b3": "abc", "bc": 1, "c1": {"c2": "a", "ce": 1}}', a: '1', ff.f1: 985, gg.g1: NULL})",
            read_col->debug_item(0));
    EXPECT_EQ(
            R"({b.b4.b5: NULL, b.b2: '{"b3": "efg", "bd": 2, "c1": {"c2": "b", "cd": 2}}', a: '2', ff.f1: 984, gg.g1: NULL})",
            read_col->debug_item(1));
    EXPECT_EQ(
            R"({b.b4.b5: 1, b.b2: '{"b3": "xyz", "be": 3, "c1": {"c2": "c", "cf": 3}}', a: '3', ff.f1: 983, gg.g1: NULL})",
            read_col->debug_item(2));
    EXPECT_EQ(R"({b.b4.b5: NULL, b.b2: NULL, a: '4', ff.f1: NULL, gg.g1: NULL})", read_col->debug_item(3));
    EXPECT_EQ(R"(NULL)", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnRWTest, testHyperDeepFlatternJson) {
    config::json_flat_null_factor = 0.4;
    config::json_flat_sparsity_factor = 0.5;

    MutableColumnPtr write_col = JsonColumn::create();
    auto* json_col = down_cast<JsonColumn*>(write_col.get());
    std::vector<std::string> json = {R"({"a": 1, "gg": "te1", "ff": {"f1": [{"e2": 1, "e3": 2}, 2, 3]}})",
                                     R"({"a": 2, "gg": "te2", "ff": 780})", R"({"a": 3, "gg": "te3", "ff": 781})",
                                     R"({"a": 5, "gg": "te5", "ff": 782})"};

    for (auto& x : json) {
        ASSIGN_OR_ABORT(auto jv, JsonValue::parse(x));
        json_col->append(jv);
    }

    ASSIGN_OR_ABORT(auto root, ColumnAccessPath::create(TAccessPathType::FIELD, "root", 0));
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "ff.f1");

    MutableColumnPtr read_col = JsonColumn::create();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, "/test_flat_json_rw2.data", write_col, read_col, root.get());

    auto* read_json = down_cast<JsonColumn*>(read_col.get());
    EXPECT_TRUE(read_json->is_flat_json());
    EXPECT_EQ(4, read_col->size());
    EXPECT_EQ(R"({ff.f1: [{"e2": 1, "e3": 2}, 2, 3]})", read_col->debug_item(0));
    EXPECT_EQ(R"({ff.f1: NULL})", read_col->debug_item(3));
}

TEST_F(FlatJsonColumnRWTest, testGetIORangeVec) {
    MutableColumnPtr write_col = JsonColumn::create();
    auto* json_col = down_cast<JsonColumn*>(write_col.get());

    ASSIGN_OR_ABORT(auto jv1, JsonValue::parse("{\"a\": 1, \"b\": 21}"));
    ASSIGN_OR_ABORT(auto jv2, JsonValue::parse("{\"a\": 2, \"b\": 22}"));
    ASSIGN_OR_ABORT(auto jv3, JsonValue::parse("{\"a\": 3, \"b\": 23}"));
    ASSIGN_OR_ABORT(auto jv4, JsonValue::parse("{\"a\": 4, \"b\": 24}"));
    ASSIGN_OR_ABORT(auto jv5, JsonValue::parse("{\"a\": 5, \"b\": 25}"));

    json_col->append(&jv1);
    json_col->append(&jv2);
    json_col->append(&jv3);
    json_col->append(&jv4);
    json_col->append(&jv5);

    MutableColumnPtr read_col = JsonColumn::create();
    ColumnWriterOptions writer_opts;

    auto fs = std::make_shared<MemoryFileSystem>();
    ASSERT_TRUE(fs->create_dir(TEST_DIR).ok());

    TabletColumn json_tablet_column = create_with_default_value<TYPE_JSON>("");
    TypeInfoPtr type_info = get_type_info(json_tablet_column);

    const std::string fname = TEST_DIR + "/test_flat_json_rw1.data";
    auto segment = create_dummy_segment(fs, fname);

    // write data
    {
        ASSIGN_OR_ABORT(auto wfile, fs->new_writable_file(fname));

        writer_opts.meta = _meta.get();
        writer_opts.meta->set_column_id(0);
        writer_opts.meta->set_unique_id(0);
        writer_opts.meta->set_type(TYPE_JSON);
        writer_opts.meta->set_length(0);
        writer_opts.meta->set_encoding(DEFAULT_ENCODING);
        writer_opts.meta->set_compression(starrocks::LZ4_FRAME);
        writer_opts.meta->set_is_nullable(write_col->is_nullable());
        writer_opts.need_zone_map = false;

        ASSIGN_OR_ABORT(auto writer, ColumnWriter::create(writer_opts, &json_tablet_column, wfile.get()));
        ASSERT_OK(writer->init());

        ASSERT_TRUE(writer->append(*write_col).ok());

        ASSERT_TRUE(writer->finish().ok());
        ASSERT_TRUE(writer->write_data().ok());
        ASSERT_TRUE(writer->write_ordinal_index().ok());

        // close the file
        ASSERT_TRUE(wfile->close().ok());
    }

    auto res = ColumnReader::create(_meta.get(), segment.get(), nullptr);
    ASSERT_TRUE(res.ok());
    auto reader = std::move(res).value();

    ASSIGN_OR_ABORT(auto iter, reader->new_iterator(nullptr));
    ASSIGN_OR_ABORT(auto read_file, fs->new_random_access_file(fname));

    ColumnIteratorOptions iter_opts;
    OlapReaderStatistics stats;
    iter_opts.stats = &stats;
    iter_opts.read_file = read_file.get();
    ASSERT_TRUE(iter->init(iter_opts).ok());

    SparseRange<> range;
    range.add(Range<>(0, write_col->size()));
    auto status_or = iter->get_io_range_vec(range, read_col.get());
    ASSERT_TRUE(status_or.ok());
    ASSERT_EQ((*status_or).size(), 1);
}

GROUP_SLOW_TEST_F(FlatJsonColumnRWTest, testJsonColumnCompression) {
    constexpr size_t num_rows = 16 * 4096; // Generate several MBs of data
    // Construct JSON objects with the same schema
    auto col = ChunkFactory::column_from_field_type(TYPE_JSON, true);
    col->reserve(num_rows);
    std::string json_strings;
    std::vector<std::string> kind_dict = {"commit", "rebase", "merge"};
    std::vector<std::string> op_dict = {"create", "update", "delete"};
    std::vector<std::string> coll_dict = {"app.bsky.graph.follow", "app.bsky.feed.post", "app.bsky.actor.profile"};
    std::vector<std::string> type_dict = {"app.bsky.graph.follow", "app.bsky.feed.post", "app.bsky.actor.profile"};
    for (size_t i = 0; i < num_rows; ++i) {
        // Generate random strings
        auto rand_str = [](size_t len) {
            static const char charset[] = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
            std::string s;
            s.reserve(len);
            for (size_t j = 0; j < len; ++j) s += charset[rand() % (sizeof(charset) - 1)];
            return s;
        };
        std::string cid = rand_str(24);
        std::string rev = rand_str(12);
        std::string rkey = rand_str(12);
        std::string did = "did:plc:" + rand_str(20);
        std::string subject = "did:plc:" + rand_str(20);
        int64_t time_us = 1700000000000000LL + rand() % 10000000000000LL;
        std::string create_at;
        {
            starrocks::DateTimeValue dtv;
            ASSERT_TRUE(dtv.from_unixtime(time_us / 1000000, cctz::utc_time_zone()));
            create_at.resize(64);
            char* end = dtv.to_string(create_at.data());
            create_at.resize(end - create_at.data() - 1); // it's c-style string with ending \0
        }

        const std::string& op = op_dict[rand() % op_dict.size()];
        const std::string& coll = coll_dict[rand() % coll_dict.size()];
        const std::string& type = type_dict[rand() % type_dict.size()];
        std::string s = strings::Substitute(
                R"( {"commit":{"cid":"$0","collection":"$1","operation":"$2","record":{"type":"$3","createdAt":"$4","subject":"$5"},"rev":"$6","rkey":"$7"},"did":"$8","time_us":$9 } )",
                cid, coll, op, type, create_at, subject, rev, rkey, did, time_us);

        auto stv = JsonValue::parse(Slice(s));
        ASSERT_TRUE(stv.ok());

        // concat to the buffer
        json_strings += s;
        // append to the column
        col->append_datum(Datum(&stv.value()));
    }
    std::cout << "[JSON] string size: " << json_strings.size() << " bytes\n";
    std::cout << "[JSON] in-memory size: " << col->byte_size() << " bytes\n";

    // Compress the JSON string
    {
        size_t max_dst_size = LZ4_compressBound(json_strings.size());
        std::vector<char> compressed(max_dst_size);
        int compressed_size = LZ4_compress_default(reinterpret_cast<const char*>(json_strings.data()),
                                                   compressed.data(), json_strings.size(), max_dst_size);
        ASSERT_GT(compressed_size, 0);
        std::cout << "[JSON] json_string compressed size: " << compressed_size << " bytes\n";
    }

    // Directly compress the in-memory JSON data using lz4
    {
        // Get the raw data pointer and length
        size_t raw_size = 0;
        std::string serialize_buffer;
        for (int i = 0; i < col->size(); i++) {
            size_t ser_size = col->serialize_size(i);
            size_t end = serialize_buffer.size();
            serialize_buffer.resize(serialize_buffer.size() + ser_size);
            raw_size += col->serialize(i, (uint8_t*)serialize_buffer.data() + end);
        }
        std::cout << "[JSON] serialized size " << raw_size << " bytes\n";

        if (raw_size > 0) {
            // Allocate a sufficiently large buffer
            size_t max_dst_size = LZ4_compressBound(raw_size);
            ASSERT_GT(max_dst_size, 0);
            std::vector<char> compressed(max_dst_size);
            int compressed_size = LZ4_compress_default(reinterpret_cast<const char*>(serialize_buffer.data()),
                                                       compressed.data(), serialize_buffer.size(), max_dst_size);
            ASSERT_GT(compressed_size, 0);
            std::cout << "[JSON] serialized compressed size: " << compressed_size << " bytes\n";
        }
    }

    // Write two copies: uncompressed and LZ4 compressed
    auto fs = std::make_shared<MemoryFileSystem>();
    ASSERT_TRUE(fs->create_dir(TEST_DIR).ok());
    std::string fname_nocomp = TEST_DIR + "/test_json_nocomp.data";
    std::string fname_lz4 = TEST_DIR + "/test_json_lz4.data";
    TabletColumn column(STORAGE_AGGREGATE_NONE, TYPE_JSON);
    struct Params {
        CompressionTypePB compression;
        std::string file_name;
        bool need_flat;
    };

    std::vector<Params> params = {
            {NO_COMPRESSION, fname_lz4, false},   {LZ4_FRAME, fname_lz4, false}, {ZSTD, fname_lz4, false},
            {NO_COMPRESSION, fname_nocomp, true}, {LZ4_FRAME, fname_lz4, true},  {ZSTD, fname_lz4, true},
    };
    for (auto& param : params) {
        fs->delete_file(param.file_name).ok();
        ASSIGN_OR_ABORT(auto wfile, fs->new_writable_file(param.file_name));
        ColumnWriterOptions writer_opts;
        ColumnMetaPB meta;
        writer_opts.page_format = 2;
        writer_opts.meta = &meta;
        writer_opts.meta->set_column_id(0);
        writer_opts.meta->set_unique_id(0);
        writer_opts.meta->set_type(TYPE_JSON);
        writer_opts.meta->set_length(0);
        writer_opts.meta->set_encoding(DEFAULT_ENCODING);
        writer_opts.meta->set_compression(param.compression);
        writer_opts.meta->set_is_nullable(true);
        writer_opts.meta->set_compression_level(3);
        writer_opts.need_flat = param.need_flat;
        writer_opts.need_zone_map = false;
        writer_opts.need_speculate_encoding = false;
        ASSIGN_OR_ABORT(auto writer, ColumnWriter::create(writer_opts, &column, wfile.get()));
        ASSERT_OK(writer->init());
        ASSERT_TRUE(writer->append(*col).ok());
        ASSERT_TRUE(writer->finish().ok());
        ASSERT_TRUE(writer->write_data().ok());
        ASSERT_TRUE(writer->write_ordinal_index().ok());
        ASSERT_TRUE(wfile->close().ok());
        std::cout << "[JSON] "
                  << "compression=" << CompressionTypePB_Name(param.compression) << " need_flat=" << param.need_flat
                  << " file size: " << wfile->size() << " bytes\n";
    }
}

TEST_F(FlatJsonColumnRWTest, testSegmentWriterIteratorWithMixedDataTypes) {
    const std::string kJsonColumnName = "json_col";
    TabletSchemaPB schema_pb;
    {
        ColumnPB* json_column = schema_pb.add_column();
        json_column->set_unique_id(0);
        json_column->set_name(kJsonColumnName);
        json_column->set_type("json");
        json_column->set_is_nullable(true);
    }
    auto tablet_schema = TabletSchema::create(schema_pb);

    std::vector<std::string> json_strings = {
            R"({
            "id": 1001,
            "name": "Alice",
            "age": 25,
            "salary": 50000.50,
            "is_active": true,
            "tags": ["engineer", "python", "data"],
            "address": {
                "city": "Beijing",
                "country": "China",
                "postal_code": "100000"
            },
            "skills": null,
            "projects": [
                {"name": "Project A", "duration": 6},
                {"name": "Project B", "duration": 12}
            ],
            "unique1": 123
        })",
            R"({
            "id": 1002,
            "name": "Bob",
            "age": 30,
            "salary": 75000.75,
            "is_active": false,
            "tags": ["manager", "leadership"],
            "address": {
                "city": "Shanghai",
                "country": "China",
                "postal_code": "200000"
            },
            "skills": ["Java", "Spring", "MySQL"],
            "projects": [],
            "unique2": "123"
        })",
            R"({
            "id": 1003,
            "name": "Charlie",
            "age": 28,
            "salary": 60000.25,
            "is_active": true,
            "tags": ["designer", "ui", "ux"],
            "address": null,
            "skills": ["Figma", "Sketch", "Photoshop"],
            "projects": [
                {"name": "Website Redesign", "duration": 8, "completed": true}
            ],
            "unique3": 123.0
        })"};

    std::string file_name = TEST_DIR + "/test_json_segment.data";
    auto fs = std::make_shared<MemoryFileSystem>();
    ASSERT_TRUE(fs->create_dir(TEST_DIR).ok());

    {
        // write the segment data
        SegmentWriterOptions opts;
        opts.flat_json_config = std::make_shared<FlatJsonConfig>();
        opts.flat_json_config->set_flat_json_enabled(true);
        ASSIGN_OR_ABORT(auto wfile, fs->new_writable_file(file_name));
        auto segment_writer = std::make_unique<SegmentWriter>(std::move(wfile), 0, tablet_schema, opts);
        ASSERT_OK(segment_writer->init());

        auto json_column = JsonColumn::create();

        for (const auto& json_str : json_strings) {
            JsonValue json_value;
            ASSERT_OK(JsonValue::parse(json_str, &json_value));
            json_column->append(&json_value);
        }

        SchemaPtr chunk_schema = std::make_shared<Schema>(tablet_schema->schema());
        auto chunk = std::make_shared<Chunk>(Columns{json_column}, chunk_schema);
        ASSERT_OK(segment_writer->append_chunk(*chunk));
        uint64_t index_size, segment_file_size;
        ASSERT_OK(segment_writer->finalize_columns(&index_size));
        ASSERT_OK(segment_writer->finalize_footer(&segment_file_size));
    }

    {
        // read and validate the segment data
        auto segment = *Segment::open(fs, FileInfo{file_name}, 0, tablet_schema);
        OlapReaderStatistics stats;
        SegmentReadOptions read_opts;
        read_opts.fs = fs;
        read_opts.tablet_schema = tablet_schema;
        read_opts.stats = &stats;
        ASSIGN_OR_ABORT(auto segment_iterator, segment->new_iterator(*tablet_schema->schema(), read_opts));

        auto read_chunk = std::make_shared<Chunk>();
        read_chunk->append_column(ColumnHelper::create_column(TypeDescriptor::create_json_type(), true), 0);

        ASSERT_OK(segment_iterator->get_next(read_chunk.get()));
        ASSERT_EQ(read_chunk->num_rows(), json_strings.size());

        auto read_json_column = read_chunk->get_column_by_index(0);
        for (size_t i = 0; i < json_strings.size(); ++i) {
            auto json_datum = read_json_column->get(i);

            const JsonValue* read_json = json_datum.get_json();
            JsonValue expected_json;
            ASSERT_OK(JsonValue::parse(json_strings[i], &expected_json));
            ASSERT_EQ(read_json->to_string().value(), expected_json.to_string().value());
        }

        read_chunk->reset();
        ASSERT_TRUE(segment_iterator->get_next(read_chunk.get()).is_end_of_file());
    }

    {
        // read specific column
        auto segment = *Segment::open(fs, FileInfo{file_name}, 0, tablet_schema);
        OlapReaderStatistics stats;
        SegmentReadOptions read_opts;
        read_opts.fs = fs;
        read_opts.tablet_schema = tablet_schema;
        read_opts.stats = &stats;

        OlapReaderStatistics reader_stats;
        ColumnIteratorOptions column_opts;
        column_opts.stats = &reader_stats;

        ASSIGN_OR_ABORT(auto read_file, fs->new_random_access_file(file_name));
        column_opts.read_file = read_file.get();

        // clang-format off
        std::vector<std::tuple<std::string, LogicalType, std::string>> fields = {

            // extract from the FlatJSON.remain
            {"unique1", TYPE_BIGINT, "[123, NULL, NULL]"},
            {"unique1", TYPE_DOUBLE, "[123, NULL, NULL]"},
            {"unique1", TYPE_BOOLEAN, "[1, NULL, NULL]"},
            {"unique1", TYPE_VARCHAR, "['123', NULL, NULL]"},
            {"unique2", TYPE_BIGINT, "[NULL, 123, NULL]"},
            {"unique3", TYPE_VARCHAR, "[NULL, NULL, '123']"},
            {"unique3", TYPE_BIGINT, "[NULL, NULL, 123]"},
            {"unique3", TYPE_BOOLEAN, "[NULL, NULL, 1]"},
            // non-existent
            {"unique4", TYPE_BIGINT, "[NULL, NULL, NULL]"},

            // flatten columns
            {"id", TYPE_BIGINT, "[1001, 1002, 1003]"},
            {"id", TYPE_DOUBLE, "[1001, 1002, 1003]"},
            {"id", TYPE_VARCHAR, "['1001', '1002', '1003']"},
            
            {"name", TYPE_VARCHAR, R"(['Alice', 'Bob', 'Charlie'])"},
            {"name", TYPE_BIGINT, R"([NULL, NULL, NULL])"},
            
            {"age", TYPE_BIGINT, "[25, 30, 28]"},

            {"salary", TYPE_DOUBLE, "[50000.5, 75000.8, 60000.2]"},
            {"salary", TYPE_BIGINT, "[50000, 75000, 60000]"},
            {"salary", TYPE_VARCHAR, "['50000.5', '75000.75', '60000.25']"},

            {"is_active", TYPE_BOOLEAN, "[1, 0, 1]"},
            {"is_active", TYPE_BIGINT, "[1, 0, 1]"},
            {"is_active", TYPE_VARCHAR, "['true', 'false', 'true']"},

            {"address.city", TYPE_VARCHAR, "['Beijing', 'Shanghai', NULL]"},
            {"address.country", TYPE_VARCHAR, "['China', 'China', NULL]"},
            {"address.postal_code", TYPE_BIGINT, "[100000, 200000, NULL]"},
        };
        // clang-format on

        int index = 0;
        for (const auto& [field_name, field_type, result] : fields) {
            std::cerr << "running test case " << index++ << std::endl;
            ASSIGN_OR_ABORT(auto path, ColumnAccessPath::create(TAccessPathType::FIELD, "$", 0));
            ColumnAccessPath::insert_json_path(path.get(), field_type, field_name);
            // ASSERT_EQ(kJsonColumnName + "." + field_name, path->full_path());
            ASSERT_EQ("$." + field_name, path->linear_path());

            TabletColumn col(STORAGE_AGGREGATE_NONE, field_type, true);
            col.set_unique_id(123);
            col.set_extended_info(std::make_unique<ExtendedColumnInfo>(path.get(), 0));

            ASSIGN_OR_ABORT(auto column_iter, segment->new_column_iterator_or_default(col, path.get()));
            ASSERT_OK(column_iter->init(column_opts));
            ASSERT_OK(column_iter->seek_to_first());
            size_t count = 3;
            auto column = ColumnHelper::create_column(TypeDescriptor(field_type), true);
            ASSERT_OK(column_iter->next_batch(&count, column.get()));
            ASSERT_EQ(column->size(), json_strings.size());
            ASSERT_EQ(result, column->debug_string()) << fmt::format("field={} type={}", field_name, field_type);
        }
    }
}

// A path the flattener stores as a VARCHAR sub-column holds JSON strings. Reading it through a JSON-typed
// extended column must hand those strings back as JSON strings -- one that reads like JSON text included --
// and must not cast the sub-column to JSON, which parses such a string into an object. Numeric sub-columns read
// as JSON keep their numbers. (Every row holds every path: a sparse path or a JSON null would keep it out of
// the scalar sub-columns this test is about.)
TEST_F(FlatJsonColumnRWTest, testJsonTypedExtendedColumnOverScalarSubColumns) {
    TabletSchemaPB schema_pb;
    {
        ColumnPB* json_column = schema_pb.add_column();
        json_column->set_unique_id(0);
        json_column->set_name("json_col");
        json_column->set_type("json");
        json_column->set_is_nullable(true);
    }
    auto tablet_schema = TabletSchema::create(schema_pb);

    std::vector<std::string> json_strings = {
            R"({"s": "{\"a\":1}", "n": 1, "d": 1.5})",
            R"({"s": "[1,2]", "n": -2, "d": 2.5})",
            R"({"s": "plain", "n": 3, "d": 3.5})",
            R"({"s": "", "n": 4, "d": 4.5})",
    };

    std::string file_name = TEST_DIR + "/test_json_typed_extended_column.data";
    auto fs = std::make_shared<MemoryFileSystem>();
    ASSERT_TRUE(fs->create_dir(TEST_DIR).ok());
    {
        SegmentWriterOptions opts;
        opts.flat_json_config = std::make_shared<FlatJsonConfig>();
        opts.flat_json_config->set_flat_json_enabled(true);
        ASSIGN_OR_ABORT(auto wfile, fs->new_writable_file(file_name));
        auto segment_writer = std::make_unique<SegmentWriter>(std::move(wfile), 0, tablet_schema, opts);
        ASSERT_OK(segment_writer->init());
        auto json_column = JsonColumn::create();
        for (const auto& json_str : json_strings) {
            JsonValue json_value;
            ASSERT_OK(JsonValue::parse(json_str, &json_value));
            json_column->append(&json_value);
        }
        SchemaPtr chunk_schema = std::make_shared<Schema>(tablet_schema->schema());
        auto chunk = std::make_shared<Chunk>(Columns{json_column}, chunk_schema);
        ASSERT_OK(segment_writer->append_chunk(*chunk));
        uint64_t index_size, segment_file_size;
        ASSERT_OK(segment_writer->finalize_columns(&index_size));
        ASSERT_OK(segment_writer->finalize_footer(&segment_file_size));
    }

    ASSIGN_OR_ABORT(auto segment, Segment::open(fs, FileInfo{file_name}, 0, tablet_schema));
    {
        // The shape this test needs: every path is a scalar sub-column. Assert it so the test fails loudly if
        // the flattener changes instead of silently no longer reaching the conversion.
        const auto* reader = segment->column_with_uid(0);
        ASSERT_TRUE(reader != nullptr);
        ASSERT_TRUE(reader->is_flat_json());
        std::map<std::string, LogicalType> types;
        for (const auto& sub : *reader->sub_readers()) {
            types[sub->name()] = sub->column_type();
        }
        ASSERT_EQ(TYPE_VARCHAR, types["s"]);
        ASSERT_EQ(TYPE_BIGINT, types["n"]);
        ASSERT_EQ(TYPE_DOUBLE, types["d"]);
    }

    OlapReaderStatistics reader_stats;
    ColumnIteratorOptions column_opts;
    column_opts.stats = &reader_stats;
    ASSIGN_OR_ABORT(auto read_file, fs->new_random_access_file(file_name));
    column_opts.read_file = read_file.get();

    auto read_as_json = [&](const std::string& field) -> MutableColumnPtr {
        ASSIGN_OR_ABORT(auto path, ColumnAccessPath::create(TAccessPathType::FIELD, "$", 0));
        ColumnAccessPath::insert_json_path(path.get(), TYPE_JSON, field);
        TabletColumn col(STORAGE_AGGREGATE_NONE, TYPE_JSON, true);
        col.set_unique_id(123);
        col.set_extended_info(std::make_unique<ExtendedColumnInfo>(path.get(), 0));
        ASSIGN_OR_ABORT(auto column_iter, segment->new_column_iterator_or_default(col, path.get()));
        CHECK_OK(column_iter->init(column_opts));
        CHECK_OK(column_iter->seek_to_first());
        size_t count = json_strings.size();
        auto column = ColumnHelper::create_column(TypeDescriptor::create_json_type(), true);
        CHECK_OK(column_iter->next_batch(&count, column.get()));
        CHECK_EQ(json_strings.size(), column->size());
        return column;
    };

    {
        auto column = read_as_json("s");
        const std::vector<std::string> expected{R"({"a":1})", "[1,2]", "plain", ""};
        for (size_t i = 0; i < expected.size(); ++i) {
            vpack::Slice slice = column->get(i).get_json()->to_vslice();
            EXPECT_TRUE(slice.isString()) << "row " << i << ": " << column->get(i).get_json()->to_string_uncheck();
            if (slice.isString()) {
                EXPECT_EQ(expected[i], slice.copyString());
            }
        }
    }
    {
        auto column = read_as_json("n");
        const std::vector<int64_t> expected{1, -2, 3, 4};
        for (size_t i = 0; i < expected.size(); ++i) {
            vpack::Slice slice = column->get(i).get_json()->to_vslice();
            ASSERT_TRUE(slice.isInteger()) << "row " << i;
            EXPECT_EQ(expected[i], slice.getInt());
        }
    }
    {
        auto column = read_as_json("d");
        const std::vector<double> expected{1.5, 2.5, 3.5, 4.5};
        for (size_t i = 0; i < expected.size(); ++i) {
            vpack::Slice slice = column->get(i).get_json()->to_vslice();
            ASSERT_TRUE(slice.isDouble()) << "row " << i;
            EXPECT_EQ(expected[i], slice.getDouble());
        }
    }
}

TEST_F(FlatJsonColumnRWTest, test_json_global_dict) {
    // Test JSON global dictionary functionality
    auto fs = std::make_shared<MemoryFileSystem>();
    const std::string file_name = "/tmp/test_json_global_dict.dat";
    ASSERT_TRUE(fs->create_dir("/tmp/").ok());

    // Prepare test data with repeated JSON values to trigger dictionary encoding
    std::vector<std::string> json_strings = {
            R"({"name": "Alice", "age": 30, "city": "Beijing"})",
            R"({"name": "Bob", "age": 25, "city": "Shanghai"})",
            R"({"name": "Alice", "age": 35, "city": "Beijing"})", // repeated name and city
            R"({"name": "Charlie", "age": 28, "city": "Guangzhou"})",
            R"({"name": "Bob", "age": 30, "city": "Shanghai"})",  // repeated name and city
            R"({"name": "Alice", "age": 40, "city": "Beijing"})", // repeated name and city
    };
    TabletSchemaPB tablet_schema_pb;
    auto* column_pb = tablet_schema_pb.add_column();
    column_pb->set_name("test_json");
    column_pb->set_type("JSON");
    column_pb->set_is_key(false);
    column_pb->set_is_nullable(true);
    column_pb->set_unique_id(0);
    auto tablet_schema = TabletSchema::create(tablet_schema_pb);
    SchemaPtr chunk_schema = std::make_shared<Schema>(tablet_schema->schema());
    TabletColumn json_tablet_column = create_with_default_value<TYPE_JSON>("");

    auto write_data = [tablet_schema](std::unique_ptr<WritableFile> wfile, const std::vector<std::string>& json_strings,
                                      const SegmentWriterOptions& opts, std::unique_ptr<SegmentWriter>* out_writer) {
        auto writer = std::make_unique<SegmentWriter>(std::move(wfile), 0, tablet_schema, opts);
        ASSERT_OK(writer->init());

        auto json_column = ColumnHelper::create_column(TypeDescriptor::create_json_type(), true);
        SchemaPtr chunk_schema = std::make_shared<Schema>(tablet_schema->schema());
        auto chunk = std::make_shared<Chunk>(Columns{json_column}, chunk_schema);

        // Add JSON data to chunk
        for (const auto& json_str : json_strings) {
            JsonValue json_value;
            ASSERT_OK(JsonValue::parse(json_str, &json_value));
            json_column->append_datum(Datum(&json_value));
        }

        ASSERT_OK(writer->append_chunk(*chunk));

        uint64_t index_size = 0;
        uint64_t footer_position = 0;
        ASSERT_OK(writer->finalize_columns(&index_size));
        ASSERT_OK(writer->finalize_footer(&footer_position));
        *out_writer = std::move(writer);
    };

    // Write data with global dictionary
    {
        // Create global dictionary for sub-columns
        GlobalDictByNameMaps global_dicts = PaddedGlobalDictBuilder::build_by_name(
                &_mem_pool, {{"test_json.name", {{"Alice", 0}, {"Bob", 1}, {"Charlie", 2}}},
                             {"test_json.city", {{"Beijing", 0}, {"Shanghai", 1}, {"Guangzhou", 2}}}});

        SegmentWriterOptions opts;
        opts.global_dicts = &global_dicts;
        opts.flat_json_config = std::make_shared<FlatJsonConfig>();
        opts.flat_json_config->set_flat_json_enabled(true);
        ASSIGN_OR_ABORT(auto wfile, fs->new_writable_file(file_name));

        auto json_column = ColumnHelper::create_column(TypeDescriptor::create_json_type(), true);
        auto chunk = std::make_shared<Chunk>(Columns{json_column}, chunk_schema);

        // Add JSON data to chunk
        for (const auto& json_str : json_strings) {
            JsonValue json_value;
            ASSERT_OK(JsonValue::parse(json_str, &json_value));
            json_column->append_datum(Datum(&json_value));
        }

        std::unique_ptr<SegmentWriter> writer;
        write_data(std::move(wfile), json_strings, opts, &writer);

        // Check global dictionary validity
        const auto& dict_valid_info = writer->global_dict_columns_valid_info();
        ASSERT_TRUE(dict_valid_info.count("test_json.name") > 0);
        ASSERT_TRUE(dict_valid_info.at("test_json.name")); // Should be valid
        ASSERT_TRUE(dict_valid_info.count("test_json.city") > 0);
        ASSERT_TRUE(dict_valid_info.at("test_json.city")); // Should be valid
    }

    // Another batch of JSON strings with different values
    std::vector<std::string> json_strings2 = {
            R"({"name": "David", "age": 22, "city": "Shenzhen"})", R"({"name": "Eve", "age": 29, "city": "Hangzhou"})",
            R"({"name": "Frank", "age": 33, "city": "Chengdu"})",  R"({"name": "Grace", "age": 27, "city": "Wuhan"})",
            R"({"name": "Heidi", "age": 31, "city": "Nanjing"})",  R"({"name": "Ivan", "age": 26, "city": "Suzhou"})"};

    // Test with invalid global dictionary (missing values)
    {
        ASSIGN_OR_ABORT(auto wfile2, fs->new_writable_file(file_name + "_invalid"));

        // Create incomplete dictionary that doesn't contain all values
        GlobalDictByNameMaps invalid_global_dicts =
                PaddedGlobalDictBuilder::build_by_name(&_mem_pool, {{"test_json.name", {{"Alice", 0}, {"Bob", 1}}}});

        SegmentWriterOptions seg_opts;
        seg_opts.global_dicts = &invalid_global_dicts;
        seg_opts.flat_json_config = std::make_shared<FlatJsonConfig>();
        seg_opts.flat_json_config->set_flat_json_enabled(true);

        auto json_column = ColumnHelper::create_column(TypeDescriptor::create_json_type(), true);
        auto chunk = std::make_shared<Chunk>(Columns{json_column}, chunk_schema);

        // Add JSON data to chunk
        for (const auto& json_str : json_strings2) {
            JsonValue json_value;
            ASSERT_OK(JsonValue::parse(json_str, &json_value));
            json_column->append_datum(Datum(&json_value));
        }

        std::unique_ptr<SegmentWriter> writer;
        write_data(std::move(wfile2), json_strings2, seg_opts, &writer);

        const auto& dict_valid_info = writer->global_dict_columns_valid_info();
        ASSERT_TRUE(dict_valid_info.count("test_json.city") > 0);
        ASSERT_FALSE(dict_valid_info.at("test_json.city")); // Should be invalid
    }
    // Clean up test files
    ASSERT_OK(fs->delete_file(file_name));
    ASSERT_OK(fs->delete_file(file_name + "_invalid"));

    // Test case 1: Generate JSON data with same fields but different data types
    std::vector<std::string> json_strings_different_types = {
            R"({"name": "Alice", "age": 30, "city": "Beijing"})",
            R"({"name": "Bob", "age": "25", "city": "Shanghai"})", // age is string instead of number
            R"({"name": "Charlie", "age": 28, "city": "Guangzhou"})",
            R"({"name": "David", "age": 35.5, "city": "Shenzhen"})", // age is float instead of integer
            R"({"name": "Eve", "age": 29, "city": 12345})",          // city is number instead of string
            R"({"name": "Frank", "age": 33, "city": "Chengdu"})"};

    // Test with global dictionary that expects consistent data types
    {
        ASSIGN_OR_ABORT(auto wfile3, fs->new_writable_file(file_name + "_different_types"));

        // Create global dictionary expecting consistent data types
        GlobalDictByNameMaps type_consistent_global_dicts = PaddedGlobalDictBuilder::build_by_name(
                &_mem_pool,
                {{"test_json.name", {{"Alice", 0}, {"Bob", 1}, {"Charlie", 2}, {"David", 3}, {"Eve", 4}, {"Frank", 5}}},
                 {"test_json.age",
                  {{"30", 0}, {"25", 1}, {"28", 2}, {"35", 3}, {"29", 4}, {"33", 5}}}, // All as strings
                 {"test_json.city",
                  {{"Beijing", 0}, {"Shanghai", 1}, {"Guangzhou", 2}, {"Shenzhen", 3}, {"Chengdu", 4}}}});

        SegmentWriterOptions seg_opts3;
        seg_opts3.global_dicts = &type_consistent_global_dicts;
        seg_opts3.flat_json_config = std::make_shared<FlatJsonConfig>();
        seg_opts3.flat_json_config->set_flat_json_enabled(true);

        auto json_column = ColumnHelper::create_column(TypeDescriptor::create_json_type(), true);
        auto chunk = std::make_shared<Chunk>(Columns{json_column}, chunk_schema);

        // Add JSON data with different data types to chunk
        for (const auto& json_str : json_strings_different_types) {
            JsonValue json_value;
            ASSERT_OK(JsonValue::parse(json_str, &json_value));
            json_column->append_datum(Datum(&json_value));
        }

        std::unique_ptr<SegmentWriter> writer;
        write_data(std::move(wfile3), json_strings_different_types, seg_opts3, &writer);

        // Check that dictionaries are invalidated due to data type inconsistencies
        const auto& dict_valid_info = writer->global_dict_columns_valid_info();
        ASSERT_TRUE(dict_valid_info.count("test_json.name") > 0);
        ASSERT_TRUE(dict_valid_info.at("test_json.name")); // Name should still be valid (all strings)
        ASSERT_TRUE(dict_valid_info.count("test_json.age") > 0);
        ASSERT_FALSE(dict_valid_info.at("test_json.age")); // Age should be invalid (mixed types)
        ASSERT_TRUE(dict_valid_info.count("test_json.city") > 0);
        ASSERT_FALSE(dict_valid_info.at("test_json.city")); // City should be invalid (mixed types)
    }

    // Test case 2: Verify dict invalidation with more complex type mismatches
    std::vector<std::string> json_strings_complex_types = {
            R"({"user": {"id": 1001, "name": "Alice", "active": true, "score": 95.5}})",
            R"({"user": {"id": [1,2,3], "name": "Bob", "active": "yes", "score": 88}})", // id is array, active is string, score is int
            R"({"user": {"id": 1003, "name": "Charlie", "active": false, "score": 92.0}})",
            R"({"user": {"id": 1004, "name": "David", "active": 1, "score": "85.5"}})", // active is number, score is string
            R"({"user": {"id": 1005, "name": {"nick": "murphy"}, "active": true, "score": 90}})" // score is int, name is object
    };

    {
        ASSIGN_OR_ABORT(auto wfile4, fs->new_writable_file(file_name + "_complex_types"));

        // Create global dictionary for nested fields
        GlobalDictByNameMaps complex_global_dicts = PaddedGlobalDictBuilder::build_by_name(
                &_mem_pool,
                {{"test_json.user.id", {{"1001", 0}, {"1002", 1}, {"1003", 2}, {"1004", 3}, {"1005", 4}}},
                 {"test_json.user.name", {{"Alice", 0}, {"Bob", 1}, {"Charlie", 2}, {"David", 3}, {"Eve", 4}}},
                 {"test_json.user.active", {{"true", 0}, {"false", 1}}},
                 {"test_json.user.score", {{"95.5", 0}, {"88", 1}, {"92.0", 2}, {"85.5", 3}, {"90", 4}}}});

        SegmentWriterOptions seg_opts4;
        seg_opts4.global_dicts = &complex_global_dicts;
        seg_opts4.flat_json_config = std::make_shared<FlatJsonConfig>();
        seg_opts4.flat_json_config->set_flat_json_enabled(true);

        auto json_column = ColumnHelper::create_column(TypeDescriptor::create_json_type(), true);
        auto chunk = std::make_shared<Chunk>(Columns{json_column}, chunk_schema);

        // Add JSON data with complex type mismatches to chunk
        for (const auto& json_str : json_strings_complex_types) {
            JsonValue json_value;
            ASSERT_OK(JsonValue::parse(json_str, &json_value));
            json_column->append_datum(Datum(&json_value));
        }

        std::unique_ptr<SegmentWriter> writer;
        write_data(std::move(wfile4), json_strings_complex_types, seg_opts4, &writer);

        // Check that dictionaries are invalidated due to complex type mismatches
        const auto& dict_valid_info = writer->global_dict_columns_valid_info();
        ASSERT_TRUE(dict_valid_info.count("test_json.user.name") > 0);
        ASSERT_FALSE(dict_valid_info.at("test_json.user.name")); // Name should be invalid(mixed object/string)
        ASSERT_TRUE(dict_valid_info.count("test_json.user.id") > 0);
        ASSERT_FALSE(dict_valid_info.at("test_json.user.id")); // ID should be invalid (mixed int/string)
        ASSERT_TRUE(dict_valid_info.count("test_json.user.active") > 0);
        ASSERT_FALSE(
                dict_valid_info.at("test_json.user.active")); // Active should be invalid (mixed bool/string/number)
        ASSERT_TRUE(dict_valid_info.count("test_json.user.score") > 0);
        ASSERT_FALSE(dict_valid_info.at("test_json.user.score")); // Score should be invalid (mixed float/int/string)
    }

    // Clean up additional test files
    ASSERT_OK(fs->delete_file(file_name + "_different_types"));
    ASSERT_OK(fs->delete_file(file_name + "_complex_types"));
}

// What this pins: use_zstd_compression on a JSON column reaches the flat sub-columns, so one of
// them actually builds a compression dictionary. (It does NOT pin the child metas inheriting
// compression_level: get_block_compression_codec falls back to a default ZSTD instance for an
// out-of-range level rather than returning null, so that line could be removed and this test
// would still pass.)
TEST_F(FlatJsonColumnRWTest, testZstdCompressionOnFlatJson) {
    auto fs = std::make_shared<MemoryFileSystem>();
    ASSERT_TRUE(fs->create_dir(TEST_DIR).ok());
    const std::string fname = TEST_DIR + "/test_e4_zstd_compression_dict_flat_json.data";
    auto segment = create_dummy_segment(fs, fname);

    // Rows with a stable extractable "role" and a large per-row "content" string
    // (~2KB) so whichever sub-column (or the remain blob) holds it is a PLAIN
    // string past the compression-dict sample gate. The row count is what makes the
    // dictionary reachable at all: one page is sampled and the next eight are the trial,
    // all nine written without it, so the column has to run well past ten 64KB pages --
    // 900 x ~2KB is about 27 of them, rather than the ten a smaller corpus would land on.
    const int N = 900;
    auto write_col = JsonColumn::create();
    auto* json_col = down_cast<JsonColumn*>(write_col.get());
    for (int i = 0; i < N; i++) {
        std::string filler;
        for (int k = 0; k < 40; k++) {
            filler += "shared scaffolding tokens that repeat across rows ";
        }
        std::string raw =
                std::string("{\"role\":\"assistant\",\"content\":\"msg ") + std::to_string(i) + " " + filler + "\"}";
        ASSIGN_OR_ABORT(auto jv, JsonValue::parse(raw));
        json_col->append(&jv);
    }

    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    writer_opts.use_zstd_compression = true; // enable compression dict
    // Whether a dictionary pays on this corpus is not what this test is about, and the answer
    // moves with the filler; the decision itself is covered by the
    // zstd_compression_dict_{dropped,kept}_when_it_*pay* cases. A negative threshold keeps it
    // regardless -- and asserts, in passing, that the parent's threshold reaches the children.
    writer_opts.zstd_compression_dict_min_gain = -1.0;

    TabletColumn json_tablet_column = create_with_default_value<TYPE_JSON>("");
    {
        ASSIGN_OR_ABORT(auto wfile, fs->new_writable_file(fname));
        writer_opts.meta = _meta.get();
        writer_opts.meta->set_column_id(0);
        writer_opts.meta->set_unique_id(0);
        writer_opts.meta->set_type(TYPE_JSON);
        writer_opts.meta->set_length(0);
        writer_opts.meta->set_encoding(DEFAULT_ENCODING);
        writer_opts.meta->set_compression(starrocks::ZSTD); // compression dict requires ZSTD
        // Mimic segment_writer, which stamps the table compression_level (default
        // -1), so the flat-JSON child metas inherit a real level instead of the proto
        // default 0 -- the propagation this test guards.
        writer_opts.meta->set_compression_level(-1);
        writer_opts.meta->set_is_nullable(false);

        ASSIGN_OR_ABORT(auto writer, ColumnWriter::create(writer_opts, &json_tablet_column, wfile.get()));
        ASSERT_OK(writer->init());
        ASSERT_TRUE(writer->append(*write_col).ok());
        ASSERT_TRUE(writer->finish().ok());
        ASSERT_TRUE(writer->write_data().ok());
        ASSERT_TRUE(writer->write_ordinal_index().ok());
        ASSERT_TRUE(wfile->close().ok());
    }

    // compression dict built a compression dictionary somewhere for this JSON column -- either on the
    // top-level blob (non-flat fallback) or on a flat string/JSON sub-column.
    bool has_dict = _meta->has_zstd_compression_dict_page() && _meta->zstd_compression_dict_page().size() > 0;
    for (int i = 0; i < _meta->children_columns_size() && !has_dict; i++) {
        const auto& child = _meta->children_columns(i);
        if (child.has_zstd_compression_dict_page() && child.zstd_compression_dict_page().size() > 0) {
            has_dict = true;
        }
    }
    ASSERT_TRUE(has_dict)
            << "compression dict built no compression dictionary for the JSON column (top-level or any sub-column)";

    // Roundtrip: read every row back.
    {
        ASSIGN_OR_ABORT(auto reader, ColumnReader::create(_meta.get(), segment.get(), nullptr));
        ASSIGN_OR_ABORT(auto iter, reader->new_iterator());
        ASSIGN_OR_ABORT(auto read_file, fs->new_random_access_file(fname));
        ColumnIteratorOptions iter_opts;
        OlapReaderStatistics stats;
        iter_opts.stats = &stats;
        iter_opts.read_file = read_file.get();
        ASSERT_OK(iter->init(iter_opts));
        ASSERT_OK(iter->seek_to_first());
        auto read_col = JsonColumn::create();
        size_t rows_read = N;
        ASSERT_OK(iter->next_batch(&rows_read, read_col.get()));
        ASSERT_EQ(static_cast<size_t>(N), read_col->size());
    }
}

// Regression for reading a JSON subfield whose INTERMEDIATE level is stored as a JSON sub-column.
//
// JsonPathDeriver::_dfs_finalize() stores a node as one JSON sub-column as soon as the node carries
// both object and scalar values inside the same segment, so a single row holding `{"a": 4}` next to
// rows holding `{"a":{"b":{"c":..,"d":..}}}` collapses the whole subtree into the sub-column "a" of
// type JSON. The descendants then live INSIDE that sub-column -- they are not in remain -- while the
// remain bloom filter only ever learns the DIRECT children of the collapsed node ("b"), never the
// leaves ("c"/"d"). Segment::_new_extended_column_iterator() used to read the bloom miss as "this
// segment has no such field" and hand back an all-NULL iterator, so every typed read of `a.b.c` /
// `a.b.d` silently produced NULL although `select j` still showed the value on disk. That is not
// only a projection returning NULL: the same iterator feeds predicates, joins, sorts, aggregates and
// DELETE, so rows disappear from WHERE, sums come out short and a DELETE reports success while
// leaving matching rows behind.
TEST_F(FlatJsonColumnRWTest, testDeepFieldUnderJsonAncestorSubColumn) {
    const std::string kJsonColumnName = "json_col";
    TabletSchemaPB schema_pb;
    {
        ColumnPB* json_column = schema_pb.add_column();
        json_column->set_unique_id(0);
        json_column->set_name(kJsonColumnName);
        json_column->set_type("json");
        json_column->set_is_nullable(true);
    }
    auto tablet_schema = TabletSchema::create(schema_pb);

    // Row 4 is the odd one out: its "a" is a scalar, which makes the flattener keep the whole "a"
    // subtree in a single JSON sub-column instead of flattening "a.b.c" / "a.b.d".
    // "o" stays a normal intermediate node (only "o.inner" is stored) and "p" a normal scalar leaf.
    std::vector<std::string> json_strings = {R"({"a": {"b": {"c": 1, "d": 2}}, "k": 1, "o": {"inner": 1}, "p": 1})",
                                             R"({"a": {"b": {"c": 2, "d": 4}}, "k": 2, "o": {"inner": 2}, "p": 2})",
                                             R"({"a": {"b": {"c": 3, "d": 6}}, "k": 3, "o": {"inner": 3}, "p": 3})",
                                             R"({"a": 4, "k": 4, "o": {"inner": 4}, "p": 4})",
                                             R"({"a": {"b": {"c": 5, "d": 10}}, "k": 5, "o": {"inner": 5}, "p": 5})",
                                             R"({"a": {"b": {"c": 6, "d": 12}}, "k": 6, "o": {"inner": 6}, "p": 6})"};

    std::string file_name = TEST_DIR + "/test_json_ancestor_subcolumn.data";
    auto fs = std::make_shared<MemoryFileSystem>();
    ASSERT_TRUE(fs->create_dir(TEST_DIR).ok());

    {
        SegmentWriterOptions opts;
        opts.flat_json_config = std::make_shared<FlatJsonConfig>();
        opts.flat_json_config->set_flat_json_enabled(true);
        ASSIGN_OR_ABORT(auto wfile, fs->new_writable_file(file_name));
        auto segment_writer = std::make_unique<SegmentWriter>(std::move(wfile), 0, tablet_schema, opts);
        ASSERT_OK(segment_writer->init());

        auto json_column = JsonColumn::create();
        for (const auto& json_str : json_strings) {
            JsonValue json_value;
            ASSERT_OK(JsonValue::parse(json_str, &json_value));
            json_column->append(&json_value);
        }

        SchemaPtr chunk_schema = std::make_shared<Schema>(tablet_schema->schema());
        auto chunk = std::make_shared<Chunk>(Columns{json_column}, chunk_schema);
        ASSERT_OK(segment_writer->append_chunk(*chunk));
        uint64_t index_size, segment_file_size;
        ASSERT_OK(segment_writer->finalize_columns(&index_size));
        ASSERT_OK(segment_writer->finalize_footer(&segment_file_size));
    }

    ASSIGN_OR_ABORT(auto segment, Segment::open(fs, FileInfo{file_name}, 0, tablet_schema));

    {
        // The shape this regression needs: "a" is one JSON sub-column, its descendants are NOT
        // sub-columns of their own. Assert it so the test fails loudly if the flattener changes,
        // instead of silently no longer reproducing the bug.
        const auto* reader = segment->column_with_uid(0);
        ASSERT_TRUE(reader != nullptr);
        ASSERT_TRUE(reader->is_flat_json());
        auto [begin, end] = reader->user_sub_reader_range();
        std::vector<std::string> names;
        LogicalType a_type = TYPE_NONE;
        for (size_t i = begin; i < end; ++i) {
            const auto& sub = (*reader->sub_readers())[i];
            names.emplace_back(sub->name());
            if (sub->name() == "a") {
                a_type = sub->column_type();
            }
        }
        ASSERT_EQ(std::vector<std::string>({"a", "k", "o.inner", "p"}), names);
        ASSERT_EQ(TYPE_JSON, a_type);
    }

    {
        // The whole column still reads back intact -- the data is on disk, only the subfield read
        // path was wrong, which is why no re-import is needed to recover from this bug.
        OlapReaderStatistics stats;
        SegmentReadOptions read_opts;
        read_opts.fs = fs;
        read_opts.tablet_schema = tablet_schema;
        read_opts.stats = &stats;
        ASSIGN_OR_ABORT(auto segment_iterator, segment->new_iterator(*tablet_schema->schema(), read_opts));

        auto read_chunk = std::make_shared<Chunk>();
        read_chunk->append_column(ColumnHelper::create_column(TypeDescriptor::create_json_type(), true), 0);
        ASSERT_OK(segment_iterator->get_next(read_chunk.get()));
        ASSERT_EQ(read_chunk->num_rows(), json_strings.size());
        auto read_json_column = read_chunk->get_column_by_index(0);
        for (size_t i = 0; i < json_strings.size(); ++i) {
            JsonValue expected_json;
            ASSERT_OK(JsonValue::parse(json_strings[i], &expected_json));
            ASSERT_EQ(expected_json.to_string().value(), read_json_column->get(i).get_json()->to_string().value());
        }
    }

    {
        OlapReaderStatistics reader_stats;
        ColumnIteratorOptions column_opts;
        column_opts.stats = &reader_stats;
        ASSIGN_OR_ABORT(auto read_file, fs->new_random_access_file(file_name));
        column_opts.read_file = read_file.get();

        // clang-format off
        std::vector<std::tuple<std::string, LogicalType, std::string>> fields = {
            // THE BUG: two levels below the JSON sub-column "a". The leaf name never reaches the
            // remain bloom filter, so these used to come back all-NULL.
            {"a.b.d", TYPE_BIGINT, "[2, 4, 6, NULL, 10, 12]"},
            {"a.b.c", TYPE_BIGINT, "[1, 2, 3, NULL, 5, 6]"},
            {"a.b.c", TYPE_VARCHAR, "['1', '2', '3', NULL, '5', '6']"},
            // a leaf that really is absent, below the same JSON ancestor: NULL is the right answer
            {"a.b.zz", TYPE_BIGINT, "[NULL, NULL, NULL, NULL, NULL, NULL]"},

            // GUARD, opposite direction (#75764): an intermediate node whose descendants ARE
            // flattened ("o.inner") must still be rebuilt from them rather than reported absent.
            {"o", TYPE_VARCHAR, R"(['{"inner": 1}', '{"inner": 2}', '{"inner": 3}', '{"inner": 4}', '{"inner": 5}', '{"inner": 6}'])"},
            {"o.inner", TYPE_BIGINT, "[1, 2, 3, 4, 5, 6]"},
            // GUARD: a plain flattened leaf is unaffected
            {"k", TYPE_BIGINT, "[1, 2, 3, 4, 5, 6]"},
            // GUARD: the ancestor sub-column is a SCALAR ("p" is a BIGINT sub-column), so it cannot
            // hold "p.q" -- the fast NULL path must stay.
            {"p.q", TYPE_BIGINT, "[NULL, NULL, NULL, NULL, NULL, NULL]"},
            // GUARD: a field that exists nowhere keeps the fast NULL path
            {"nope", TYPE_BIGINT, "[NULL, NULL, NULL, NULL, NULL, NULL]"},
            // GUARD: path-segment boundary -- the sub-column "a" is not an ancestor of "ab.c"
            {"ab.c", TYPE_BIGINT, "[NULL, NULL, NULL, NULL, NULL, NULL]"},
        };
        // clang-format on

        for (const auto& [field_name, field_type, expected] : fields) {
            ASSIGN_OR_ABORT(auto path, ColumnAccessPath::create(TAccessPathType::FIELD, "$", 0));
            ColumnAccessPath::insert_json_path(path.get(), field_type, field_name);
            ASSERT_EQ("$." + field_name, path->linear_path());

            TabletColumn col(STORAGE_AGGREGATE_NONE, field_type, true);
            col.set_unique_id(123);
            col.set_extended_info(std::make_unique<ExtendedColumnInfo>(path.get(), 0));

            ASSIGN_OR_ABORT(auto column_iter, segment->new_column_iterator_or_default(col, path.get()));
            ASSERT_OK(column_iter->init(column_opts));
            ASSERT_OK(column_iter->seek_to_first());
            size_t count = json_strings.size();
            auto column = ColumnHelper::create_column(TypeDescriptor(field_type), true);
            ASSERT_OK(column_iter->next_batch(&count, column.get()));
            ASSERT_EQ(json_strings.size(), column->size());
            // EXPECT, not ASSERT: report every field in one run instead of stopping at the first
            EXPECT_EQ(expected, column->debug_string())
                    << fmt::format("field={} type={}", field_name, logical_type_to_string(field_type));
        }
    }
}

// flat_json.zero.null.slots travels in TFlatJsonConfig and FlatJsonConfigPB. A config that does not carry it -- from an
// FE, a tablet meta or a tablet metadata written before the property existed -- means false.
TEST(FlatJsonConfigZeroNullSlotsTest, round_trip_and_default) {
    TFlatJsonConfig old_thrift;
    old_thrift.__set_flat_json_enable(true);
    FlatJsonConfig from_old_thrift;
    from_old_thrift.set_zero_null_slots(true);
    from_old_thrift.update(old_thrift);
    ASSERT_FALSE(from_old_thrift.zero_null_slots());

    TFlatJsonConfig thrift = old_thrift;
    thrift.__set_zero_null_slots(true);
    FlatJsonConfig from_thrift;
    from_thrift.update(thrift);
    ASSERT_TRUE(from_thrift.zero_null_slots());

    FlatJsonConfigPB pb;
    from_thrift.to_pb(&pb);
    ASSERT_TRUE(pb.has_zero_null_slots());
    ASSERT_TRUE(pb.zero_null_slots());
    FlatJsonConfig from_pb;
    from_pb.update(pb);
    ASSERT_TRUE(from_pb.zero_null_slots());

    FlatJsonConfigPB old_pb;
    old_pb.set_flat_json_enable(true);
    FlatJsonConfig from_old_pb;
    from_old_pb.set_zero_null_slots(true);
    from_old_pb.update(old_pb);
    ASSERT_FALSE(from_old_pb.zero_null_slots());

    FlatJsonConfig updated;
    updated.update(from_pb);
    ASSERT_TRUE(updated.zero_null_slots());
    FlatJsonConfig assigned;
    assigned = from_pb;
    ASSERT_TRUE(assigned.zero_null_slots());
    FlatJsonConfig copied(from_pb);
    ASSERT_TRUE(copied.zero_null_slots());

    // Left at the default, the config serializes byte for byte as one written before the field existed, so tablet
    // merge, which compares the serialized configs of its source tablets, sees the two as the same.
    FlatJsonConfig by_default(true, 0.25, 0.75, 12);
    ASSERT_FALSE(by_default.zero_null_slots());
    FlatJsonConfigPB default_pb;
    by_default.to_pb(&default_pb);
    ASSERT_FALSE(default_pb.has_zero_null_slots());
    FlatJsonConfigPB written_before;
    written_before.set_flat_json_enable(true);
    written_before.set_flat_json_null_factor(0.25);
    written_before.set_flat_json_sparsity_factor(0.75);
    written_before.set_flat_json_max_column_max(12);
    written_before.set_version(0);
    ASSERT_EQ(written_before.SerializeAsString(), default_pb.SerializeAsString());

    // Written over a message that held true, a config back at the default leaves no field behind.
    FlatJsonConfigPB reused;
    from_thrift.to_pb(&reused);
    ASSERT_TRUE(reused.has_zero_null_slots());
    by_default.to_pb(&reused);
    ASSERT_FALSE(reused.has_zero_null_slots());
    ASSERT_EQ(written_before.SerializeAsString(), reused.SerializeAsString());
}

} // namespace starrocks
