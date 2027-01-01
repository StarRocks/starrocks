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

#include <algorithm>
#include <functional>
#include <memory>
#include <numeric>
#include <set>
#include <string>
#include <vector>

#include "base/failpoint/fail_point.h"
#include "base/testutil/assert.h"
#include "base/testutil/sync_point.h"
#include "base/utility/defer_op.h"
#include "column/column_access_path.h"
#include "column/column_helper.h"
#include "column/flat_json/json_flat_path.h"
#include "column/flat_json/json_flattener.h"
#include "column/json_column.h"
#include "column/nullable_column.h"
#include "column/vectorized_fwd.h"
#include "common/config_compaction_fwd.h"
#include "common/config_json_flat_fwd.h"
#include "common/config_scan_io_fwd.h"
#include "common/statusor.h"
#include "fs/fs_memory.h"
#include "gen_cpp/PlanNodes_types.h"
#include "gutil/casts.h"
#include "storage/chunk_helper.h"
#include "storage/flat_json_metrics.h"
#include "storage/json_path_deriver.h"
#include "storage/rowset/column_iterator.h"
#include "storage/rowset/column_reader.h"
#include "storage/rowset/column_writer.h"
#include "storage/rowset/json_column_iterator.h"
#include "storage/rowset/segment.h"
#include "storage/tablet_schema_helper.h"
#include "storage/types.h"
#include "types/json_value.h"
#include "types/logical_type.h"

namespace starrocks {

// NOLINTNEXTLINE
static const std::string TEST_DIR = "/flat_json_column_rw_test";

class FlatJsonColumnCompactTest : public testing::Test {
public:
    FlatJsonColumnCompactTest() = default;

    ~FlatJsonColumnCompactTest() override = default;

protected:
    void SetUp() override {
        config::enable_json_flat_complex_type = true;
        _meta.reset(new ColumnMetaPB());
        config::json_flat_sparsity_factor = 0.9;
    }

    void TearDown() override { config::enable_json_flat_complex_type = false; }

    std::shared_ptr<Segment> create_dummy_segment(const std::shared_ptr<FileSystem>& fs, const std::string& fname) {
        return std::make_shared<Segment>(fs, FileInfo{fname}, 1, _dummy_segment_schema, nullptr);
    }

    MutableColumnPtr normal_json(const std::string& json, bool is_nullable) {
        auto json_col = JsonColumn::create();
        auto* json_column = down_cast<JsonColumn*>(json_col.get());
        if ("NULL" != json) {
            ASSIGN_OR_ABORT(auto jv, JsonValue::parse(json));
            json_column->append(&jv);
        } else {
            json_column->append(JsonValue());
        }

        if (is_nullable) {
            auto null_col = NullColumn::create();
            null_col->append("NULL" == json);
            return NullableColumn::create(std::move(json_col), std::move(null_col));
        }
        return json_col;
    }

    MutableColumnPtr flat_json(const std::string& json, bool is_nullable) {
        auto json_col = JsonColumn::create();
        if ("NULL" != json) {
            auto flat_col = JsonColumn::create();
            auto* flat_column = down_cast<JsonColumn*>(flat_col.get());
            ASSIGN_OR_ABORT(auto jv, JsonValue::parse(json));
            flat_column->append(&jv);

            JsonPathDeriver deriver;
            deriver.derived({flat_column});
            JsonFlattener flattener(deriver.flat_paths(), deriver.flat_types(), deriver.has_remain_json());
            flattener.flatten(flat_column);
            json_col->set_flat_columns(deriver.flat_paths(), deriver.flat_types(), flattener.mutable_result());
        } else {
            return normal_json("NULL", is_nullable);
        }

        if (is_nullable) {
            auto null_col = NullColumn::create();
            null_col->append("NULL" == json);
            return NullableColumn::create(std::move(json_col), std::move(null_col));
        }
        return json_col;
    }

    MutableColumnPtr more_flat_json(const std::vector<std::string>& jsons, bool is_nullable) {
        auto json_col = JsonColumn::create();

        auto flat_col = JsonColumn::create();
        auto* flat_column = down_cast<JsonColumn*>(flat_col.get());
        auto null_col = NullColumn::create();

        for (const auto& json : jsons) {
            if ("NULL" != json) {
                ASSIGN_OR_ABORT(auto jv, JsonValue::parse(json));
                flat_column->append(&jv);
            } else {
                flat_column->append_default();
            }
            null_col->append("NULL" == json);
        }

        JsonPathDeriver deriver;
        deriver.derived({flat_column});
        JsonFlattener flattener(deriver.flat_paths(), deriver.flat_types(), deriver.has_remain_json());
        flattener.flatten(flat_column);
        json_col->set_flat_columns(deriver.flat_paths(), deriver.flat_types(), flattener.mutable_result());

        if (is_nullable) {
            return NullableColumn::create(std::move(json_col), std::move(null_col));
        }
        return json_col;
    }

    void test_json(ColumnWriterOptions& writer_opts, MutableColumns& jsons, MutableColumnPtr& read_col,
                   ColumnAccessPath* path = nullptr) {
        auto fs = std::make_shared<MemoryFileSystem>();
        ASSERT_TRUE(fs->create_dir(TEST_DIR).ok());

        TabletColumn json_tablet_column = create_with_default_value<TYPE_JSON>("");
        TypeInfoPtr type_info = get_type_info(json_tablet_column);

        const std::string fname = TEST_DIR + "/test_flat_json_compact1.data";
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
            writer_opts.meta->set_is_nullable(jsons[0]->is_nullable());
            writer_opts.need_zone_map = false;
            writer_opts.is_compaction = true;

            ASSIGN_OR_ABORT(auto writer, ColumnWriter::create(writer_opts, &json_tablet_column, wfile.get()));
            ASSERT_OK(writer->init());

            for (auto& json : jsons) {
                ASSERT_TRUE(writer->append(*json).ok());
            }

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

            size_t rows_read = 0;
            std::for_each(jsons.begin(), jsons.end(), [&](MutableColumnPtr& json) { rows_read += json->size(); });
            st = iter->next_batch(&rows_read, read_col.get());
            ASSERT_TRUE(st.ok());
        }
    }

    void test_compact_path(MutableColumns& jsons, JsonPathDeriver* deriver) {
        auto fs = std::make_shared<MemoryFileSystem>();
        ASSERT_TRUE(fs->create_dir(TEST_DIR).ok());

        TabletColumn json_tablet_column = create_with_default_value<TYPE_JSON>("");
        TypeInfoPtr type_info = get_type_info(json_tablet_column);

        std::vector<std::shared_ptr<Segment>> segments;
        std::vector<std::unique_ptr<ColumnReader>> unique_readers;
        std::vector<const ColumnReader*> readers;
        for (size_t k = 0; k < jsons.size(); k++) {
            const std::string fname = TEST_DIR + fmt::format("/test_flat_json_compact{}.data", k);
            auto segment = create_dummy_segment(fs, fname);
            segments.emplace_back(segment);
            ASSIGN_OR_ABORT(auto wfile, fs->new_writable_file(fname));
            // write data
            ColumnWriterOptions writer_opts;
            writer_opts.need_flat = true;
            ColumnMetaPB column_meta;
            writer_opts.meta = &column_meta;
            writer_opts.meta->set_column_id(0);
            writer_opts.meta->set_unique_id(0);
            writer_opts.meta->set_type(TYPE_JSON);
            writer_opts.meta->set_length(0);
            writer_opts.meta->set_encoding(DEFAULT_ENCODING);
            writer_opts.meta->set_compression(starrocks::LZ4_FRAME);
            writer_opts.meta->set_is_nullable(jsons[0]->is_nullable());
            writer_opts.need_zone_map = false;
            writer_opts.is_compaction = true;

            ASSIGN_OR_ABORT(auto writer, ColumnWriter::create(writer_opts, &json_tablet_column, wfile.get()));
            ASSERT_OK(writer->init());
            ASSERT_TRUE(writer->append(*jsons[k]).ok());

            ASSERT_TRUE(writer->finish().ok());
            ASSERT_TRUE(writer->write_data().ok());
            ASSERT_TRUE(writer->write_ordinal_index().ok());

            // mock segment rows
            segment->set_num_rows(jsons[k]->size());

            // close the file
            ASSERT_TRUE(wfile->close().ok());

            auto res = ColumnReader::create(&column_meta, segment.get(), nullptr);
            ASSERT_TRUE(res.ok());
            auto reader = std::move(res).value();
            unique_readers.emplace_back(std::move(reader));
            readers.emplace_back(unique_readers.back().get());
        }
        deriver->derived(readers);
    }

    JsonColumn* get_json_column(MutableColumnPtr& col) {
        if (col->is_nullable()) {
            return down_cast<JsonColumn*>(down_cast<NullableColumn*>(col.get())->data_column_raw_ptr());
        }
        return down_cast<JsonColumn*>(col.get());
    }

    MutableColumns to_mutable_columns(Columns&& columns) {
        return ColumnHelper::to_mutable_columns(std::move(columns));
    }

    // One written segment plus everything needed to read it back.
    struct SegmentHandle {
        std::shared_ptr<MemoryFileSystem> fs;
        std::string fname;
        std::shared_ptr<Segment> segment;
        std::shared_ptr<ColumnMetaPB> meta;
        std::unique_ptr<ColumnReader> reader;
        size_t num_rows = 0;
    };

    // Write one JSON segment from `jsons`; segment nullability follows jsons[0]->is_nullable().
    SegmentHandle write_segment(MutableColumns& jsons, bool need_flat, const std::string& fname,
                                bool is_compaction = true, bool simulate_legacy_root_footprint = false,
                                size_t json_columns_in_segment = 1) {
        SegmentHandle handle;
        handle.fs = std::make_shared<MemoryFileSystem>();
        EXPECT_TRUE(handle.fs->create_dir(TEST_DIR).ok());
        handle.fname = TEST_DIR + fname;
        handle.meta = std::make_shared<ColumnMetaPB>();
        handle.segment = create_dummy_segment(handle.fs, handle.fname);

        TabletColumn json_tablet_column = create_with_default_value<TYPE_JSON>("");

        ASSIGN_OR_ABORT(auto wfile, handle.fs->new_writable_file(handle.fname));
        ColumnWriterOptions writer_opts;
        writer_opts.need_flat = need_flat;
        writer_opts.meta = handle.meta.get();
        writer_opts.meta->set_column_id(0);
        writer_opts.meta->set_unique_id(0);
        writer_opts.meta->set_type(TYPE_JSON);
        writer_opts.meta->set_length(0);
        writer_opts.meta->set_encoding(DEFAULT_ENCODING);
        writer_opts.meta->set_compression(starrocks::LZ4_FRAME);
        writer_opts.meta->set_is_nullable(jsons[0]->is_nullable());
        writer_opts.need_zone_map = false;
        writer_opts.is_compaction = is_compaction;
        writer_opts.json_columns_in_segment = json_columns_in_segment;

        ASSIGN_OR_ABORT(auto writer, ColumnWriter::create(writer_opts, &json_tablet_column, wfile.get()));
        EXPECT_OK(writer->init());
        for (auto& json : jsons) {
            EXPECT_TRUE(writer->append(*json).ok());
            handle.num_rows += json->size();
        }
        EXPECT_TRUE(writer->finish().ok());
        EXPECT_TRUE(writer->write_data().ok());
        EXPECT_TRUE(writer->write_ordinal_index().ok());
        // Loads write zone maps; compaction derives BIGINT value ranges from them.
        EXPECT_TRUE(writer->write_zone_map().ok());
        EXPECT_TRUE(wfile->close().ok());

        if (simulate_legacy_root_footprint) {
            handle.meta->set_total_mem_footprint(0);
        }
        handle.segment->set_num_rows(handle.num_rows);
        auto res = ColumnReader::create(handle.meta.get(), handle.segment.get(), nullptr);
        EXPECT_TRUE(res.ok());
        handle.reader = std::move(res).value();
        return handle;
    }

    enum class ReadMode { kBatch, kRange, kByRowid };

    // Read the whole segment into `dst` through one of the three iterator read paths.
    // With `path == nullptr` a flat segment is read through JsonMergeIterator; with a
    // from-compaction access path it is read through JsonFlatColumnIterator.
    Status read_segment(const SegmentHandle& handle, ReadMode mode, Column* dst, ColumnAccessPath* path = nullptr) {
        ASSIGN_OR_RETURN(auto iter, handle.reader->new_iterator(path));
        ASSIGN_OR_RETURN(auto read_file, handle.fs->new_random_access_file(handle.fname));

        ColumnIteratorOptions iter_opts;
        OlapReaderStatistics stats;
        iter_opts.stats = &stats;
        iter_opts.read_file = read_file.get();
        RETURN_IF_ERROR(iter->init(iter_opts));
        RETURN_IF_ERROR(iter->seek_to_first());

        switch (mode) {
        case ReadMode::kBatch: {
            size_t n = handle.num_rows;
            return iter->next_batch(&n, dst);
        }
        case ReadMode::kRange: {
            SparseRange<> range;
            range.add(Range<>(0, static_cast<rowid_t>(handle.num_rows)));
            return iter->next_batch(range, dst);
        }
        case ReadMode::kByRowid: {
            std::vector<rowid_t> rowids(handle.num_rows);
            std::iota(rowids.begin(), rowids.end(), 0);
            return iter->fetch_values_by_rowid(rowids.data(), rowids.size(), dst);
        }
        }
        return Status::OK();
    }

private:
    std::shared_ptr<TabletSchema> _dummy_segment_schema;
    std::shared_ptr<ColumnMetaPB> _meta;
};

TEST_F(FlatJsonColumnCompactTest, testFlatJsonRootTotalMemFootprint) {
    MutableColumns jsons = to_mutable_columns({
            normal_json(R"({"session_id": "session-1", "messages": [{"content": "first message"}]})", false),
            normal_json(R"({"session_id": "session-2", "messages": [{"content": "second message"}]})", false),
    });

    for (bool is_compaction : {false, true}) {
        auto handle = write_segment(jsons, /*need_flat=*/true,
                                    is_compaction ? "/compaction_flat_json_total_mem_footprint.data"
                                                  : "/load_flat_json_total_mem_footprint.data",
                                    is_compaction);
        ASSERT_TRUE(handle.meta->json_meta().is_flat());
        ASSERT_GT(handle.meta->children_columns_size(), 0);

        uint64_t child_mem_footprint = 0;
        for (const auto& child : handle.meta->children_columns()) {
            child_mem_footprint += child.total_mem_footprint();
        }
        ASSERT_GT(child_mem_footprint, 0);
        EXPECT_EQ(child_mem_footprint, handle.meta->total_mem_footprint());
        EXPECT_EQ(handle.meta->total_mem_footprint(), handle.reader->total_mem_footprint());
    }
}

TEST_F(FlatJsonColumnCompactTest, testLegacyFlatJsonRootTotalMemFootprintFallback) {
    MutableColumns jsons = to_mutable_columns({
            normal_json(R"({"session_id": "session-1", "messages": [{"content": "first message"}]})", false),
            normal_json(R"({"session_id": "session-2", "messages": [{"content": "second message"}]})", false),
    });

    auto handle = write_segment(jsons, /*need_flat=*/true, "/legacy_flat_json_total_mem_footprint.data",
                                /*is_compaction=*/true, /*simulate_legacy_root_footprint=*/true);
    ASSERT_TRUE(handle.meta->json_meta().is_flat());
    ASSERT_EQ(0, handle.meta->total_mem_footprint());
    ASSERT_TRUE(handle.reader->is_flat_json());
    ASSERT_NE(nullptr, handle.reader->sub_readers());

    uint64_t child_mem_footprint = 0;
    for (const auto& child : *handle.reader->sub_readers()) {
        child_mem_footprint += child->total_mem_footprint();
    }
    ASSERT_GT(child_mem_footprint, 0);
    EXPECT_EQ(child_mem_footprint, handle.reader->total_mem_footprint());
}

TEST_F(FlatJsonColumnCompactTest, testJsonCompactToJson) {
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
            normal_json(R"({"a": 1, "b": 21})", false),
            normal_json(R"({"a": 2, "b": 22})", false),
            normal_json(R"({"a": 3, "b": 23})", false),
            normal_json(R"({"a": 4, "b": 24})", false),
            normal_json(R"({"a": 5, "b": 25})", false)
    });
    // clang-format on

    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = false;
    test_json(writer_opts, jsons, read_col);

    auto* read_json = get_json_column(read_col);
    EXPECT_FALSE(_meta->json_meta().is_flat());
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_json->size());
    EXPECT_EQ(0, read_json->flat_column_paths().size());
    for (size_t i = 0; i < jsons.size(); i++) {
        EXPECT_EQ(jsons[i]->debug_item(0), read_col->debug_item(i));
    }
}

TEST_F(FlatJsonColumnCompactTest, testNullJsonCompactToJson) {
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
            normal_json(R"({"a": 1, "b": 21})", true),
            normal_json(R"({"a": 2, "b": 22})", true),
            normal_json(R"({"a": 3, "b": 23})", true),
            normal_json(R"({"a": 4, "b": 24})", true),
            normal_json(R"(NULL)", true)
    });
    // clang-format on

    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = false;
    test_json(writer_opts, jsons, read_col);

    auto* read_json = get_json_column(read_col);
    EXPECT_FALSE(_meta->json_meta().is_flat());
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_json->size());
    EXPECT_EQ(0, read_json->flat_column_paths().size());
    for (size_t i = 0; i < jsons.size(); i++) {
        EXPECT_EQ(jsons[i]->debug_item(0), read_col->debug_item(i));
    }
}

TEST_F(FlatJsonColumnCompactTest, testFlatJsonCompactToJson) {
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
            flat_json(R"({"a": 1, "b": 21})", false),
            flat_json(R"({"a": 2, "b": 22})", false),
            flat_json(R"({"a": 3, "b": 23})", false),
            flat_json(R"({"a": 4, "b": 24})", false),
            flat_json(R"({"a": 5, "b": 25})", false),
    });
    // clang-format on

    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = false;
    test_json(writer_opts, jsons, read_col);

    EXPECT_FALSE(_meta->json_meta().is_flat());
    auto* read_json = get_json_column(read_col);
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_json->size());
    EXPECT_EQ(0, read_json->flat_column_paths().size());
    EXPECT_EQ(R"({"a": 1, "b": 21})", read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 2, "b": 22})", read_col->debug_item(1));
    EXPECT_EQ(R"({"a": 3, "b": 23})", read_col->debug_item(2));
    EXPECT_EQ(R"({"a": 4, "b": 24})", read_col->debug_item(3));
    EXPECT_EQ(R"({"a": 5, "b": 25})", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnCompactTest, testUniformInputSchemasAreNotASchemaChange) {
    // pre_col is null until the first flat input and check_is_same_schema() answers false for null, so
    // the first input always looked like a change. That made flat_json_compaction_schema_change_total
    // count "this compaction had a flat input" rather than "the inputs disagreed about the shape" --
    // every compaction of a flat column reported at least one change, which is the opposite of a signal.
    int64_t before = FlatJsonMetrics::instance()->flat_json_compaction_schema_change_total.value();

    // clang-format off
    MutableColumns jsons = to_mutable_columns({
            flat_json(R"({"a": 1, "b": 21})", false),
            flat_json(R"({"a": 2, "b": 22})", false),
            flat_json(R"({"a": 3, "b": 23})", false),
    });
    // clang-format on

    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, jsons, read_col);

    EXPECT_EQ(before, FlatJsonMetrics::instance()->flat_json_compaction_schema_change_total.value());
    // Without this the test passes when nothing was flattened at all and the branch never ran.
    EXPECT_TRUE(_meta->json_meta().is_flat());
    EXPECT_EQ(3, read_col->size());
}

TEST_F(FlatJsonColumnCompactTest, testDifferingInputSchemaIsStillCounted) {
    // The other half of the same fix: a genuine disagreement between input segments must still count,
    // once per differing input, so the counter keeps answering "how much form drift is there".
    int64_t before = FlatJsonMetrics::instance()->flat_json_compaction_schema_change_total.value();

    // Both shapes have to clear the deriver's sparsity gate or nothing is extracted at all and the
    // compaction takes the plain-merge path, where this code never runs -- three rows with one odd one
    // out produced exactly that, a test that asserted nothing.
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
            flat_json(R"({"a": 1, "b": 21})", false),
            flat_json(R"({"a": 2, "b": 22})", false),
            flat_json(R"({"a": 3, "b": 23})", false),
            flat_json(R"({"a": 4, "c": 24})", false),
            flat_json(R"({"a": 5, "c": 25})", false),
            flat_json(R"({"a": 6, "c": 26})", false),
    });
    // clang-format on

    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, jsons, read_col);

    // One change, at the fourth input: the first three agree, and the first is not a change.
    EXPECT_EQ(before + 1, FlatJsonMetrics::instance()->flat_json_compaction_schema_change_total.value());
    EXPECT_TRUE(_meta->json_meta().is_flat());
    EXPECT_EQ(6, read_col->size());
}

TEST_F(FlatJsonColumnCompactTest, testFlatJsonCompactToJsonWithConfig) {
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
        flat_json(R"({"a": 1, "b": 21})", false),
        flat_json(R"({"a": 2, "b": 22})", false),
        flat_json(R"({"a": 3, "b": 23})", false),
        flat_json(R"({"a": 4, "b": 24})", false),
        flat_json(R"({"a": 5, "b": 25})", false),
});
    // clang-format on

    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    FlatJsonConfig config;
    writer_opts.need_flat = false;
    writer_opts.flat_json_config = &config;
    test_json(writer_opts, jsons, read_col);

    EXPECT_FALSE(_meta->json_meta().is_flat());
    auto* read_json = get_json_column(read_col);
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_json->size());
    EXPECT_EQ(0, read_json->flat_column_paths().size());
    EXPECT_EQ(R"({"a": 1, "b": 21})", read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 2, "b": 22})", read_col->debug_item(1));
    EXPECT_EQ(R"({"a": 3, "b": 23})", read_col->debug_item(2));
    EXPECT_EQ(R"({"a": 4, "b": 24})", read_col->debug_item(3));
    EXPECT_EQ(R"({"a": 5, "b": 25})", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnCompactTest, testFlatJsonCompactToJson2) {
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
            flat_json(R"({"a": 1, "b": 21})", false),
            flat_json(R"({"a": 2, "b": 22})", false),
            flat_json(R"({"a": 3, "b": 23, "c": 33})", false),
            flat_json(R"({"a": 4, "b": 24, "c": 34})", false),
            flat_json(R"({"a": 5, "b": 25, "c": 35})", false),
    });
    // clang-format on

    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = false;
    test_json(writer_opts, jsons, read_col);

    auto* read_json = get_json_column(read_col);
    EXPECT_FALSE(_meta->json_meta().is_flat());
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_json->size());
    EXPECT_EQ(0, read_json->flat_column_paths().size());

    EXPECT_EQ(R"({"a": 1, "b": 21})", read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 2, "b": 22})", read_col->debug_item(1));
    EXPECT_EQ(R"({"a": 3, "b": 23, "c": 33})", read_col->debug_item(2));
    EXPECT_EQ(R"({"a": 4, "b": 24, "c": 34})", read_col->debug_item(3));
    EXPECT_EQ(R"({"a": 5, "b": 25, "c": 35})", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnCompactTest, testFlatJsonCompactToJson3) {
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
            flat_json(R"({"a": 1, "b": 21, "g": {}})", false),
            flat_json(R"({"a": 2, "b": 22, "k": "abc"})", false),
            flat_json(R"({"a": 3, "b": 23, "c": 33})", false),
            flat_json(R"({"a": 4, "b": 24, "d": 34})", false),
            flat_json(R"({"a": 5, "b": 25, "e": 35})", false),
    });
    // clang-format on

    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = false;
    test_json(writer_opts, jsons, read_col);

    auto* read_json = get_json_column(read_col);
    EXPECT_FALSE(_meta->json_meta().is_flat());
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_json->size());
    EXPECT_EQ(0, read_json->flat_column_paths().size());

    EXPECT_EQ(R"({"a": 1, "b": 21, "g": {}})", read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 2, "b": 22, "k": "abc"})", read_col->debug_item(1));
    EXPECT_EQ(R"({"a": 3, "b": 23, "c": 33})", read_col->debug_item(2));
    EXPECT_EQ(R"({"a": 4, "b": 24, "d": 34})", read_col->debug_item(3));
    EXPECT_EQ(R"({"a": 5, "b": 25, "e": 35})", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnCompactTest, testFlatJsonCompactToJson4) {
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
            flat_json(R"({"a": 1, "b": 21, "b1": {"b2": 1, "b3": {"b4": "ab1", "b5": [1, 2, 3]}}, "g": {}})", false),
            flat_json(R"({"a": 2, "b": 22, "b1": {"b2": 2, "b3": {"b4": "ab2", "b5": {}}}, "k": "abc"})", false),
            flat_json(R"({"a": 3, "b": 23, "b1": {"b2": 3, "b3": {"b4": "ab3", "b5": "a"}}, "c": 33})", false),
            flat_json(R"({"a": 4, "b": 24, "b1": {"b2": 4, "b3": {"b4": "ab4", "b5": 1}}, "d": 34})", false),
            flat_json(R"({"a": 5, "b": 25, "b1": {"b2": 5, "b3": {"b4": "ab5", "b5": false}}, "e": 35})", false),
    });
    // clang-format on

    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = false;
    test_json(writer_opts, jsons, read_col);

    auto* read_json = get_json_column(read_col);
    EXPECT_FALSE(_meta->json_meta().is_flat());

    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_json->size());
    EXPECT_EQ(0, read_json->flat_column_paths().size());

    EXPECT_EQ(R"({"a": 1, "b": 21, "b1": {"b2": 1, "b3": {"b4": "ab1", "b5": [1, 2, 3]}}, "g": {}})",
              read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 2, "b": 22, "b1": {"b2": 2, "b3": {"b4": "ab2", "b5": {}}}, "k": "abc"})",
              read_col->debug_item(1));
    EXPECT_EQ(R"({"a": 3, "b": 23, "b1": {"b2": 3, "b3": {"b4": "ab3", "b5": "a"}}, "c": 33})",
              read_col->debug_item(2));
    EXPECT_EQ(R"({"a": 4, "b": 24, "b1": {"b2": 4, "b3": {"b4": "ab4", "b5": 1}}, "d": 34})", read_col->debug_item(3));
    EXPECT_EQ(R"({"a": 5, "b": 25, "b1": {"b2": 5, "b3": {"b4": "ab5", "b5": false}}, "e": 35})",
              read_col->debug_item(4));
}

TEST_F(FlatJsonColumnCompactTest, testHyperJsonCompactToJson) {
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
            flat_json(R"({"a": 1, "b": 21, "b1": {"b2": 1, "b3": {"b4": "ab1", "b5": [1, 2, 3]}}, "g": {}})", false),
            flat_json(R"({"a": 2, "b": 22, "b1": {"b2": 2, "b3": {"b4": "ab2", "b5": {}}}, "k": "abc"})", false),
            normal_json(R"({"a": 3, "b": 23, "b1": {"b2": 3, "b3": {"b4": "ab3", "b5": "a"}}, "c": 33})", false),
            normal_json(R"({"a": 4, "b": 24, "b1": {"b2": 4, "b3": {"b4": "ab4", "b5": 1}}, "d": 34})", false),
            normal_json(R"({"a": 5, "b": 25, "b1": {"b2": 5, "b3": {"b4": "ab5", "b5": false}}, "e": 35})", false),
    });
    // clang-format on

    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = false;
    test_json(writer_opts, jsons, read_col);

    auto* read_json = get_json_column(read_col);
    EXPECT_FALSE(_meta->json_meta().is_flat());

    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_json->size());
    EXPECT_EQ(0, read_json->flat_column_paths().size());

    EXPECT_EQ(R"({"a": 1, "b": 21, "b1": {"b2": 1, "b3": {"b4": "ab1", "b5": [1, 2, 3]}}, "g": {}})",
              read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 2, "b": 22, "b1": {"b2": 2, "b3": {"b4": "ab2", "b5": {}}}, "k": "abc"})",
              read_col->debug_item(1));
    for (size_t i = 2; i < jsons.size(); i++) {
        EXPECT_EQ(jsons[i]->debug_item(0), read_col->debug_item(i));
    }
}

TEST_F(FlatJsonColumnCompactTest, testNullFlatJsonCompactToJson) {
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
            flat_json(R"({"a": 1, "b": 21})", true),
            flat_json(R"({"a": 2, "b": 22})", true),
            flat_json(R"({"a": 3, "b": 23})", true),
            flat_json(R"({"a": 4, "b": 24})", true),
            flat_json(R"(NULL)", true),
    });
    // clang-format on

    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = false;
    test_json(writer_opts, jsons, read_col);

    auto* read_json = get_json_column(read_col);
    EXPECT_FALSE(_meta->json_meta().is_flat());

    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_json->size());
    EXPECT_EQ(0, read_json->flat_column_paths().size());
    EXPECT_EQ(R"({"a": 1, "b": 21})", read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 2, "b": 22})", read_col->debug_item(1));
    EXPECT_EQ(R"({"a": 3, "b": 23})", read_col->debug_item(2));
    EXPECT_EQ(R"({"a": 4, "b": 24})", read_col->debug_item(3));
    EXPECT_EQ(R"(NULL)", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnCompactTest, testNullFlatJsonCompactToJsonWithConfig) {
    // clang-format off
    Columns imm_jsons = {
        flat_json(R"({"a": 1, "b": 21})", true),
        flat_json(R"({"a": 2, "b": 22})", true),
        flat_json(R"({"a": 3, "b": 23})", true),
        flat_json(R"({"a": 4, "b": 24})", true),
        flat_json(R"(NULL)", true),
};
    // clang-format on

    MutableColumns jsons = ColumnHelper::to_mutable_columns(std::move(imm_jsons));
    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    FlatJsonConfig config;
    writer_opts.need_flat = false;
    writer_opts.flat_json_config = &config;
    test_json(writer_opts, jsons, read_col);

    auto* read_json = get_json_column(read_col);
    EXPECT_FALSE(_meta->json_meta().is_flat());

    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_json->size());
    EXPECT_EQ(0, read_json->flat_column_paths().size());
    EXPECT_EQ(R"({"a": 1, "b": 21})", read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 2, "b": 22})", read_col->debug_item(1));
    EXPECT_EQ(R"({"a": 3, "b": 23})", read_col->debug_item(2));
    EXPECT_EQ(R"({"a": 4, "b": 24})", read_col->debug_item(3));
    EXPECT_EQ(R"(NULL)", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnCompactTest, testNullFlatJsonCompactToJson2) {
    // clang-format off
    Columns imm_jsons = {
            flat_json(R"({"a": 1, "b": 21})", true),
            flat_json(R"({"a": 2, "b": 22})", true),
            flat_json(R"({"a": 3, "b": 23, "c": 33})", true),
            flat_json(R"({"a": 4, "b": 24, "c": 34})", true),
            flat_json(R"(NULL)", true),
    };
    // clang-format on

    MutableColumns jsons = ColumnHelper::to_mutable_columns(std::move(imm_jsons));
    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = false;
    test_json(writer_opts, jsons, read_col);

    auto* read_json = get_json_column(read_col);
    EXPECT_FALSE(_meta->json_meta().is_flat());
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_json->size());
    EXPECT_EQ(0, read_json->flat_column_paths().size());

    EXPECT_EQ(R"({"a": 1, "b": 21})", read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 2, "b": 22})", read_col->debug_item(1));
    EXPECT_EQ(R"({"a": 3, "b": 23, "c": 33})", read_col->debug_item(2));
    EXPECT_EQ(R"({"a": 4, "b": 24, "c": 34})", read_col->debug_item(3));
    EXPECT_EQ(R"(NULL)", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnCompactTest, testNullFlatJsonCompactToJson3) {
    // clang-format off
    Columns imm_jsons = {
            flat_json(R"({"a": 1, "b": 21, "g": {}})", true),
            flat_json(R"({"a": 2, "b": 22, "k": "abc"})", true),
            flat_json(R"({"a": 3, "b": 23, "c": 33})", true),
            flat_json(R"({"a": 4, "b": 24, "d": 34})", true),
            flat_json(R"(NULL)", true),
    };
    // clang-format on

    MutableColumns jsons = ColumnHelper::to_mutable_columns(std::move(imm_jsons));
    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = false;
    test_json(writer_opts, jsons, read_col);

    auto* read_json = get_json_column(read_col);
    EXPECT_FALSE(_meta->json_meta().is_flat());
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_json->size());
    EXPECT_EQ(0, read_json->flat_column_paths().size());
    EXPECT_EQ(R"({"a": 1, "b": 21, "g": {}})", read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 2, "b": 22, "k": "abc"})", read_col->debug_item(1));
    EXPECT_EQ(R"({"a": 3, "b": 23, "c": 33})", read_col->debug_item(2));
    EXPECT_EQ(R"({"a": 4, "b": 24, "d": 34})", read_col->debug_item(3));
    EXPECT_EQ(R"(NULL)", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnCompactTest, testNullFlatJsonCompactToJson4) {
    // clang-format off
    Columns imm_jsons = {
            flat_json(R"({"a": 1, "b": 21, "b1": {"b2": 1, "b3": {"b4": "ab1", "b5": [1, 2, 3]}}, "g": {}})", true),
            flat_json(R"({"a": 2, "b": 22, "b1": {"b2": 2, "b3": {"b4": "ab2", "b5": {}}}, "k": "abc"})", true),
            flat_json(R"({"a": 3, "b": 23, "b1": {"b2": 3, "b3": {"b4": "ab3", "b5": "a"}}, "c": 33})", true),
            flat_json(R"({"a": 4, "b": 24, "b1": {"b2": 4, "b3": {"b4": "ab4", "b5": 1}}, "d": 34})", true),
            flat_json(R"(NULL)", true),
    };
    // clang-format on

    MutableColumns jsons = ColumnHelper::to_mutable_columns(std::move(imm_jsons));
    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = false;
    test_json(writer_opts, jsons, read_col);

    auto* read_json = get_json_column(read_col);
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_json->size());
    EXPECT_EQ(0, read_json->flat_column_paths().size());

    EXPECT_EQ(R"({"a": 1, "b": 21, "b1": {"b2": 1, "b3": {"b4": "ab1", "b5": [1, 2, 3]}}, "g": {}})",
              read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 2, "b": 22, "b1": {"b2": 2, "b3": {"b4": "ab2", "b5": {}}}, "k": "abc"})",
              read_col->debug_item(1));
    EXPECT_EQ(R"({"a": 3, "b": 23, "b1": {"b2": 3, "b3": {"b4": "ab3", "b5": "a"}}, "c": 33})",
              read_col->debug_item(2));
    EXPECT_EQ(R"({"a": 4, "b": 24, "b1": {"b2": 4, "b3": {"b4": "ab4", "b5": 1}}, "d": 34})", read_col->debug_item(3));
    EXPECT_EQ(R"(NULL)", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnCompactTest, testNullHyperJsonCompactToJson) {
    // clang-format off
    Columns imm_jsons = {
            flat_json(R"({"a": 1, "b": 21, "b1": {"b2": 1, "b3": {"b4": "ab1", "b5": [1, 2, 3]}}, "g": {}})", true),
            flat_json(R"({"a": 2, "b": 22, "b1": {"b2": 2, "b3": {"b4": "ab2", "b5": {}}}, "k": "abc"})", true),
            normal_json(R"({"a": 3, "b": 23, "b1": {"b2": 3, "b3": {"b4": "ab3", "b5": "a"}}, "c": 33})", true),
            normal_json(R"({"a": 4, "b": 24, "b1": {"b2": 4, "b3": {"b4": "ab4", "b5": 1}}, "d": 34})", true),
            normal_json(R"({"a": 5, "b": 25, "b1": {"b2": 5, "b3": {"b4": "ab5", "b5": false}}, "e": 35})", true),
    };
    // clang-format on

    MutableColumns jsons = ColumnHelper::to_mutable_columns(std::move(imm_jsons));
    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = false;
    test_json(writer_opts, jsons, read_col);
    EXPECT_FALSE(_meta->json_meta().is_flat());

    auto* read_json = get_json_column(read_col);
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_json->size());
    EXPECT_EQ(0, read_json->flat_column_paths().size());

    EXPECT_EQ(R"({"a": 1, "b": 21, "b1": {"b2": 1, "b3": {"b4": "ab1", "b5": [1, 2, 3]}}, "g": {}})",
              read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 2, "b": 22, "b1": {"b2": 2, "b3": {"b4": "ab2", "b5": {}}}, "k": "abc"})",
              read_col->debug_item(1));
    for (size_t i = 2; i < jsons.size(); i++) {
        EXPECT_EQ(jsons[i]->debug_item(0), read_col->debug_item(i));
    }
}

TEST_F(FlatJsonColumnCompactTest, testJsonCompactToFlatJson) {
    // clang-format off
    Columns imm_jsons = {
            normal_json(R"({"a": 1, "b": 21})", false),
            normal_json(R"({"a": 2, "b": 22})", false),
            normal_json(R"({"a": 3, "b": 23})", false),
            normal_json(R"({"a": 4, "b": 24})", false),
            normal_json(R"({"a": 5, "b": 25})", false)
    };
    // clang-format on

    MutableColumns jsons = ColumnHelper::to_mutable_columns(std::move(imm_jsons));
    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, jsons, read_col);
    EXPECT_TRUE(_meta->json_meta().is_flat());
    EXPECT_FALSE(_meta->json_meta().has_remain());
    EXPECT_EQ(2, _meta->children_columns_size());

    auto* read_json = get_json_column(read_col);
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_json->size());
    EXPECT_EQ(0, read_json->flat_column_paths().size());
    EXPECT_EQ(R"({"a": 1, "b": 21})", read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 2, "b": 22})", read_col->debug_item(1));
    EXPECT_EQ(R"({"a": 3, "b": 23})", read_col->debug_item(2));
    EXPECT_EQ(R"({"a": 4, "b": 24})", read_col->debug_item(3));
    EXPECT_EQ(R"({"a": 5, "b": 25})", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnCompactTest, testNullJsonCompactToFlatJson) {
    config::json_flat_null_factor = 0.1;
    // clang-format off
    Columns imm_jsons = {
            normal_json(R"({"a": 1, "b": 21})", true),
            normal_json(R"({"a": 2, "b": 22})", true),
            normal_json(R"({"a": 3, "b": 23})", true),
            normal_json(R"({"a": 4, "b": 24})", true),
            normal_json(R"(NULL)", true)
    };
    // clang-format on

    MutableColumns jsons = ColumnHelper::to_mutable_columns(std::move(imm_jsons));
    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, jsons, read_col);
    EXPECT_FALSE(_meta->json_meta().is_flat());
    EXPECT_FALSE(_meta->json_meta().has_remain());

    auto* read_json = get_json_column(read_col);
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_json->size());
    EXPECT_EQ(0, read_json->flat_column_paths().size());
    EXPECT_EQ(R"({"a": 1, "b": 21})", read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 2, "b": 22})", read_col->debug_item(1));
    EXPECT_EQ(R"({"a": 3, "b": 23})", read_col->debug_item(2));
    EXPECT_EQ(R"({"a": 4, "b": 24})", read_col->debug_item(3));
    EXPECT_EQ(R"(NULL)", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnCompactTest, testNullJsonCompactToFlatJsonWithConfig) {
    FlatJsonConfig config;
    config.set_flat_json_null_factor(0.1);
    // clang-format off
    Columns imm_jsons = {
            normal_json(R"({"a": 1, "b": 21})", true),
            normal_json(R"({"a": 2, "b": 22})", true),
            normal_json(R"({"a": 3, "b": 23})", true),
            normal_json(R"({"a": 4, "b": 24})", true),
            normal_json(R"(NULL)", true)
    };
    // clang-format on

    MutableColumns jsons = ColumnHelper::to_mutable_columns(std::move(imm_jsons));
    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    writer_opts.flat_json_config = &config;

    test_json(writer_opts, jsons, read_col);
    EXPECT_FALSE(_meta->json_meta().is_flat());
    EXPECT_FALSE(_meta->json_meta().has_remain());

    auto* read_json = get_json_column(read_col);
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_json->size());
    EXPECT_EQ(0, read_json->flat_column_paths().size());
    EXPECT_EQ(R"({"a": 1, "b": 21})", read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 2, "b": 22})", read_col->debug_item(1));
    EXPECT_EQ(R"({"a": 3, "b": 23})", read_col->debug_item(2));
    EXPECT_EQ(R"({"a": 4, "b": 24})", read_col->debug_item(3));
    EXPECT_EQ(R"(NULL)", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnCompactTest, testFlatJsonCompactToFlatJson) {
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
            flat_json(R"({"a": 1, "b": 21})", false),
            flat_json(R"({"a": 2, "b": 22})", false),
            flat_json(R"({"a": 3, "b": 23})", false),
            flat_json(R"({"a": 4, "b": 24})", false),
            flat_json(R"({"a": 5, "b": 25})", false),
    });
    // clang-format on
    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, jsons, read_col);
    EXPECT_TRUE(_meta->json_meta().is_flat());
    EXPECT_FALSE(_meta->json_meta().has_remain());
    EXPECT_EQ(2, _meta->children_columns_size());

    auto* read_json = get_json_column(read_col);
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_json->size());
    EXPECT_EQ(0, read_json->flat_column_paths().size());
    EXPECT_EQ(R"({"a": 1, "b": 21})", read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 2, "b": 22})", read_col->debug_item(1));
    EXPECT_EQ(R"({"a": 3, "b": 23})", read_col->debug_item(2));
    EXPECT_EQ(R"({"a": 4, "b": 24})", read_col->debug_item(3));
    EXPECT_EQ(R"({"a": 5, "b": 25})", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnCompactTest, testFlatJsonCompactToFlatJsonWithConfig) {
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
        flat_json(R"({"a": 1, "b": 21})", false),
        flat_json(R"({"a": 2, "b": 22})", false),
        flat_json(R"({"a": 3, "b": 23})", false),
        flat_json(R"({"a": 4, "b": 24})", false),
        flat_json(R"({"a": 5, "b": 25})", false),
});
    // clang-format on

    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    FlatJsonConfig config;
    writer_opts.need_flat = true;
    writer_opts.flat_json_config = &config;

    test_json(writer_opts, jsons, read_col);
    EXPECT_TRUE(_meta->json_meta().is_flat());
    EXPECT_FALSE(_meta->json_meta().has_remain());
    EXPECT_EQ(2, _meta->children_columns_size());

    auto* read_json = get_json_column(read_col);
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_json->size());
    EXPECT_EQ(0, read_json->flat_column_paths().size());
    EXPECT_EQ(R"({"a": 1, "b": 21})", read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 2, "b": 22})", read_col->debug_item(1));
    EXPECT_EQ(R"({"a": 3, "b": 23})", read_col->debug_item(2));
    EXPECT_EQ(R"({"a": 4, "b": 24})", read_col->debug_item(3));
    EXPECT_EQ(R"({"a": 5, "b": 25})", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnCompactTest, testFlatJsonCompactToFlatJson2) {
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
            flat_json(R"({"a": 1, "b": 21})", false),
            flat_json(R"({"a": 2, "b": 22})", false),
            flat_json(R"({"a": 3, "b": 23, "c": 33})", false),
            flat_json(R"({"a": 4, "b": 24, "c": 34})", false),
            flat_json(R"({"a": 5, "b": 25, "c": 35})", false),
    });
    // clang-format on

    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, jsons, read_col);
    EXPECT_TRUE(_meta->json_meta().is_flat());
    EXPECT_TRUE(_meta->json_meta().has_remain());
    EXPECT_EQ(3, _meta->children_columns_size());

    auto* read_json = get_json_column(read_col);
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_json->size());
    EXPECT_EQ(0, read_json->flat_column_paths().size());
    EXPECT_EQ(R"({"a": 1, "b": 21})", read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 2, "b": 22})", read_col->debug_item(1));
    EXPECT_EQ(R"({"a": 3, "b": 23, "c": 33})", read_col->debug_item(2));
    EXPECT_EQ(R"({"a": 4, "b": 24, "c": 34})", read_col->debug_item(3));
    EXPECT_EQ(R"({"a": 5, "b": 25, "c": 35})", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnCompactTest, testFlatJsonCompactToFlatJson3) {
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
            flat_json(R"({"a": 1, "b": 21, "g": {}})", false),
            flat_json(R"({"a": 2, "b": 22, "k": "abc"})", false),
            flat_json(R"({"a": 3, "b": 23, "c": 33})", false),
            flat_json(R"({"a": 4, "b": 24, "d": 34})", false),
            flat_json(R"({"a": 5, "b": 25, "e": 35})", false),
    });
    // clang-format on

    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, jsons, read_col);
    EXPECT_TRUE(_meta->json_meta().is_flat());
    EXPECT_TRUE(_meta->json_meta().has_remain());
    EXPECT_EQ(3, _meta->children_columns_size());

    auto* read_json = get_json_column(read_col);
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_json->size());
    EXPECT_EQ(0, read_json->flat_column_paths().size());
    EXPECT_EQ(R"({"a": 1, "b": 21, "g": {}})", read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 2, "b": 22, "k": "abc"})", read_col->debug_item(1));
    EXPECT_EQ(R"({"a": 3, "b": 23, "c": 33})", read_col->debug_item(2));
    EXPECT_EQ(R"({"a": 4, "b": 24, "d": 34})", read_col->debug_item(3));
    EXPECT_EQ(R"({"a": 5, "b": 25, "e": 35})", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnCompactTest, testFlatJsonCompactToFlatJson4) {
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
            flat_json(R"({"a": 1, "b": 21, "b1": {"b2": 1, "b3": {"b4": "ab1", "b5": [1, 2, 3]}}, "g": {}})", false),
            flat_json(R"({"a": 2, "b": 22, "b1": {"b2": 2, "b3": {"b4": "ab2", "b5": {}}}, "k": "abc"})", false),
            flat_json(R"({"a": 3, "b": 23, "b1": {"b2": 3, "b3": {"b4": "ab3", "b5": "a"}}, "c": 33})", false),
            flat_json(R"({"a": 4, "b": 24, "b1": {"b2": 4, "b3": {"b4": "ab4", "b5": 1}}, "d": 34})", false),
            flat_json(R"({"a": 5, "b": 25, "b1": {"b2": 5, "b3": {"b4": "ab5", "b5": false}}, "e": 35})", false),
    });
    // clang-format on

    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, jsons, read_col);
    EXPECT_TRUE(_meta->json_meta().is_flat());
    EXPECT_TRUE(_meta->json_meta().has_remain());
    EXPECT_EQ(6, _meta->children_columns_size());
    EXPECT_EQ("b1.b2", _meta->children_columns(2).name());
    EXPECT_EQ("b1.b3.b4", _meta->children_columns(3).name());
    EXPECT_EQ("b1.b3.b5", _meta->children_columns(4).name());
    EXPECT_EQ("remain", _meta->children_columns(5).name());

    auto* read_json = get_json_column(read_col);
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_json->size());
    EXPECT_EQ(0, read_json->flat_column_paths().size());
    EXPECT_EQ(R"({"a": 1, "b": 21, "b1": {"b2": 1, "b3": {"b4": "ab1", "b5": [1, 2, 3]}}, "g": {}})",
              read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 2, "b": 22, "b1": {"b2": 2, "b3": {"b4": "ab2", "b5": {}}}, "k": "abc"})",
              read_col->debug_item(1));
    EXPECT_EQ(R"({"a": 3, "b": 23, "b1": {"b2": 3, "b3": {"b4": "ab3", "b5": "a"}}, "c": 33})",
              read_col->debug_item(2));
    EXPECT_EQ(R"({"a": 4, "b": 24, "b1": {"b2": 4, "b3": {"b4": "ab4", "b5": 1}}, "d": 34})", read_col->debug_item(3));
    EXPECT_EQ(R"({"a": 5, "b": 25, "b1": {"b2": 5, "b3": {"b4": "ab5", "b5": false}}, "e": 35})",
              read_col->debug_item(4));
}

TEST_F(FlatJsonColumnCompactTest, testHyperJsonCompactToFlatJson) {
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
            flat_json(R"({"a": 1, "b": 21, "b1": {"b2": 1, "b3": {"b4": "ab1", "b5": [1, 2, 3]}}, "g": {}})", false),
            flat_json(R"({"a": 2, "b": 22, "b1": {"b2": 2, "b3": {"b4": "ab2", "b5": {}}}, "k": "abc"})", false),
            normal_json(R"({"a": 3, "b": 23, "b1": {"b2": 3, "b3": {"b4": "ab3", "b5": "a"}}, "c": 33})", false),
            normal_json(R"({"a": 4, "b": 24, "b1": {"b2": 4, "b3": {"b4": "ab4", "b5": 1}}, "d": 34})", false),
            normal_json(R"({"a": 5, "b": 25, "b1": {"b2": 5, "b3": {"b4": "ab5", "b5": false}}, "e": 35})", false),
    });
    // clang-format on

    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, jsons, read_col);
    EXPECT_TRUE(_meta->json_meta().is_flat());
    EXPECT_TRUE(_meta->json_meta().has_remain());
    EXPECT_EQ(6, _meta->children_columns_size());
    EXPECT_EQ("b1.b2", _meta->children_columns(2).name());
    EXPECT_EQ("b1.b3.b4", _meta->children_columns(3).name());
    EXPECT_EQ("b1.b3.b5", _meta->children_columns(4).name());
    EXPECT_EQ("remain", _meta->children_columns(5).name());

    auto* read_json = get_json_column(read_col);
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_json->size());
    EXPECT_EQ(0, read_json->flat_column_paths().size());
    EXPECT_EQ(R"({"a": 1, "b": 21, "b1": {"b2": 1, "b3": {"b4": "ab1", "b5": [1, 2, 3]}}, "g": {}})",
              read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 2, "b": 22, "b1": {"b2": 2, "b3": {"b4": "ab2", "b5": {}}}, "k": "abc"})",
              read_col->debug_item(1));
    for (size_t i = 2; i < jsons.size(); i++) {
        EXPECT_EQ(jsons[i]->debug_item(0), read_col->debug_item(i));
    }
}

TEST_F(FlatJsonColumnCompactTest, testNullFlatJsonCompactToFlatJson) {
    config::json_flat_null_factor = 1;
    config::json_flat_sparsity_factor = 0.7;
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
            flat_json(R"({"a": 1, "b": 21})", true),
            flat_json(R"({"a": 2, "b": 22})", true),
            flat_json(R"({"a": 3, "b": 23})", true),
            flat_json(R"({"a": 4, "b": 24})", true),
            flat_json(R"(NULL)", true),
    });
    // clang-format on

    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, jsons, read_col);
    EXPECT_TRUE(_meta->json_meta().is_flat());
    EXPECT_FALSE(_meta->json_meta().has_remain());
    EXPECT_EQ(3, _meta->children_columns_size());

    auto* read_json = get_json_column(read_col);
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_json->size());
    EXPECT_EQ(0, read_json->flat_column_paths().size());
    EXPECT_EQ(R"({"a": 1, "b": 21})", read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 2, "b": 22})", read_col->debug_item(1));
    EXPECT_EQ(R"({"a": 3, "b": 23})", read_col->debug_item(2));
    EXPECT_EQ(R"({"a": 4, "b": 24})", read_col->debug_item(3));
    EXPECT_EQ(R"(NULL)", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnCompactTest, testNullFlatJsonCompactToFlatJsonWithConfig) {
    FlatJsonConfig config;
    config.set_flat_json_null_factor(1);
    config.set_flat_json_sparsity_factor(0.7);
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
        flat_json(R"({"a": 1, "b": 21})", true),
        flat_json(R"({"a": 2, "b": 22})", true),
        flat_json(R"({"a": 3, "b": 23})", true),
        flat_json(R"({"a": 4, "b": 24})", true),
        flat_json(R"(NULL)", true),
});
    // clang-format on

    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    writer_opts.flat_json_config = &config;

    test_json(writer_opts, jsons, read_col);
    EXPECT_TRUE(_meta->json_meta().is_flat());
    EXPECT_FALSE(_meta->json_meta().has_remain());
    EXPECT_EQ(3, _meta->children_columns_size());

    auto* read_json = get_json_column(read_col);
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_json->size());
    EXPECT_EQ(0, read_json->flat_column_paths().size());
    EXPECT_EQ(R"({"a": 1, "b": 21})", read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 2, "b": 22})", read_col->debug_item(1));
    EXPECT_EQ(R"({"a": 3, "b": 23})", read_col->debug_item(2));
    EXPECT_EQ(R"({"a": 4, "b": 24})", read_col->debug_item(3));
    EXPECT_EQ(R"(NULL)", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnCompactTest, testNullFlatJsonCompactToFlatJson2) {
    config::json_flat_null_factor = 1;
    config::json_flat_sparsity_factor = 0.7;
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
            flat_json(R"({"a": 1, "b": 21})", true),
            flat_json(R"({"a": 2, "b": 22})", true),
            flat_json(R"({"a": 3, "b": 23, "c": 33})", true),
            flat_json(R"({"a": 4, "b": 24, "c": 34})", true),
            flat_json(R"(NULL)", true),
    });
    // clang-format on

    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, jsons, read_col);
    EXPECT_TRUE(_meta->json_meta().is_flat());
    EXPECT_TRUE(_meta->json_meta().has_remain());
    EXPECT_EQ(4, _meta->children_columns_size());

    auto* read_json = get_json_column(read_col);
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_json->size());
    EXPECT_EQ(0, read_json->flat_column_paths().size());
    EXPECT_EQ(R"({"a": 1, "b": 21})", read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 2, "b": 22})", read_col->debug_item(1));
    EXPECT_EQ(R"({"a": 3, "b": 23, "c": 33})", read_col->debug_item(2));
    EXPECT_EQ(R"({"a": 4, "b": 24, "c": 34})", read_col->debug_item(3));
    EXPECT_EQ(R"(NULL)", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnCompactTest, testNullFlatJsonCompactToFlatJson2WithConfig) {
    FlatJsonConfig config;
    config.set_flat_json_null_factor(1);
    config.set_flat_json_sparsity_factor(0.7);
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
        flat_json(R"({"a": 1, "b": 21})", true),
        flat_json(R"({"a": 2, "b": 22})", true),
        flat_json(R"({"a": 3, "b": 23, "c": 33})", true),
        flat_json(R"({"a": 4, "b": 24, "c": 34})", true),
        flat_json(R"(NULL)", true),
});
    // clang-format on

    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    writer_opts.flat_json_config = &config;

    test_json(writer_opts, jsons, read_col);
    EXPECT_TRUE(_meta->json_meta().is_flat());
    EXPECT_TRUE(_meta->json_meta().has_remain());
    EXPECT_EQ(4, _meta->children_columns_size());

    auto* read_json = get_json_column(read_col);
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_json->size());
    EXPECT_EQ(0, read_json->flat_column_paths().size());
    EXPECT_EQ(R"({"a": 1, "b": 21})", read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 2, "b": 22})", read_col->debug_item(1));
    EXPECT_EQ(R"({"a": 3, "b": 23, "c": 33})", read_col->debug_item(2));
    EXPECT_EQ(R"({"a": 4, "b": 24, "c": 34})", read_col->debug_item(3));
    EXPECT_EQ(R"(NULL)", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnCompactTest, testNullFlatJsonCompactToFlatJson3) {
    config::json_flat_null_factor = 1;
    config::json_flat_sparsity_factor = 0.7;
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
            flat_json(R"({"a": 1, "b": 21, "g": {}})", true),
            flat_json(R"({"a": 2, "b": 22, "k": "abc"})", true),
            flat_json(R"({"a": 3, "b": 23, "c": 33})", true),
            flat_json(R"({"a": 4, "b": 24, "d": 34})", true),
            flat_json(R"(NULL)", true),
    });
    // clang-format on

    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, jsons, read_col);

    EXPECT_TRUE(_meta->json_meta().is_flat());
    EXPECT_TRUE(_meta->json_meta().has_remain());
    EXPECT_EQ(4, _meta->children_columns_size());

    auto* read_json = get_json_column(read_col);
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_json->size());
    EXPECT_EQ(0, read_json->flat_column_paths().size());
    EXPECT_EQ(R"({"a": 1, "b": 21, "g": {}})", read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 2, "b": 22, "k": "abc"})", read_col->debug_item(1));
    EXPECT_EQ(R"({"a": 3, "b": 23, "c": 33})", read_col->debug_item(2));
    EXPECT_EQ(R"({"a": 4, "b": 24, "d": 34})", read_col->debug_item(3));
    EXPECT_EQ(R"(NULL)", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnCompactTest, testNullFlatJsonCompactToFlatJson4) {
    config::json_flat_null_factor = 1;
    config::json_flat_sparsity_factor = 0.7;
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
            flat_json(R"({"a": 1, "b": 21, "b1": {"b2": 1, "b3": {"b4": "ab1", "b5": [1, 2, 3]}}, "g": {}})", true),
            flat_json(R"({"a": 2, "b": 22, "b1": {"b2": 2, "b3": {"b4": "ab2", "b5": {}}}, "k": "abc"})", true),
            flat_json(R"({"a": 3, "b": 23, "b1": {"b2": 3, "b3": {"b4": "ab3", "b5": "a"}}, "c": 33})", true),
            flat_json(R"({"a": 4, "b": 24, "b1": {"b2": 4, "b3": {"b4": "ab4", "b5": 1}}, "d": 34})", true),
            flat_json(R"(NULL)", true),
    });
    // clang-format on

    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, jsons, read_col);
    EXPECT_TRUE(_meta->json_meta().is_flat());
    EXPECT_TRUE(_meta->json_meta().has_remain());
    EXPECT_EQ(7, _meta->children_columns_size());
    EXPECT_EQ("nulls", _meta->children_columns(0).name());
    EXPECT_EQ("b1.b2", _meta->children_columns(3).name());
    EXPECT_EQ("b1.b3.b4", _meta->children_columns(4).name());
    EXPECT_EQ("b1.b3.b5", _meta->children_columns(5).name());
    EXPECT_EQ("remain", _meta->children_columns(6).name());

    auto* read_json = get_json_column(read_col);
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_json->size());
    EXPECT_EQ(0, read_json->flat_column_paths().size());
    EXPECT_EQ(R"({"a": 1, "b": 21, "b1": {"b2": 1, "b3": {"b4": "ab1", "b5": [1, 2, 3]}}, "g": {}})",
              read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 2, "b": 22, "b1": {"b2": 2, "b3": {"b4": "ab2", "b5": {}}}, "k": "abc"})",
              read_col->debug_item(1));
    EXPECT_EQ(R"({"a": 3, "b": 23, "b1": {"b2": 3, "b3": {"b4": "ab3", "b5": "a"}}, "c": 33})",
              read_col->debug_item(2));
    EXPECT_EQ(R"({"a": 4, "b": 24, "b1": {"b2": 4, "b3": {"b4": "ab4", "b5": 1}}, "d": 34})", read_col->debug_item(3));
    EXPECT_EQ(R"(NULL)", read_col->debug_item(4));
}

TEST_F(FlatJsonColumnCompactTest, testNullHyperJsonCompactToFlatJson) {
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
            flat_json(R"({"a": 1, "b": 21, "b1": {"b2": 1, "b3": {"b4": "ab1", "b5": [1, 2, 3]}}, "g": {}})", true),
            flat_json(R"({"a": 2, "b": 22, "b1": {"b2": 2, "b3": {"b4": "ab2", "b5": {}}}, "k": "abc"})", true),
            normal_json(R"({"a": 3, "b": 23, "b1": {"b2": 3, "b3": {"b4": "ab3", "b5": "a"}}, "c": 33})", true),
            normal_json(R"({"a": 4, "b": 24, "b1": {"b2": 4, "b3": {"b4": "ab4", "b5": 1}}, "d": 34})", true),
            normal_json(R"({"a": 5, "b": 25, "b1": {"b2": 5, "b3": {"b4": "ab5", "b5": false}}, "e": 35})", true),
    });
    // clang-format on

    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, jsons, read_col);
    EXPECT_TRUE(_meta->json_meta().is_flat());
    EXPECT_TRUE(_meta->json_meta().has_remain());
    EXPECT_EQ(7, _meta->children_columns_size());
    EXPECT_EQ("nulls", _meta->children_columns(0).name());
    EXPECT_EQ("b1.b2", _meta->children_columns(3).name());
    EXPECT_EQ("b1.b3.b4", _meta->children_columns(4).name());
    EXPECT_EQ("b1.b3.b5", _meta->children_columns(5).name());
    EXPECT_EQ("remain", _meta->children_columns(6).name());

    auto* read_json = get_json_column(read_col);
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_json->size());
    EXPECT_EQ(0, read_json->flat_column_paths().size());
    EXPECT_EQ(R"({"a": 1, "b": 21, "b1": {"b2": 1, "b3": {"b4": "ab1", "b5": [1, 2, 3]}}, "g": {}})",
              read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 2, "b": 22, "b1": {"b2": 2, "b3": {"b4": "ab2", "b5": {}}}, "k": "abc"})",
              read_col->debug_item(1));
    for (size_t i = 2; i < jsons.size(); i++) {
        EXPECT_EQ(jsons[i]->debug_item(0), read_col->debug_item(i));
    }
}

TEST_F(FlatJsonColumnCompactTest, testNullHyperJsonCompactToFlatJson2) {
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
            flat_json(R"({"a": 1,            "b1": {"b2": 1, "b3": {"b4": "ab1", "b5": [1, 2, 3]}}, "g": {}})", true),
            flat_json(R"({"a": 2,            "b1": {"b2": 2, "b3": {"b4": "ab2", "b5": {}}}, "k": "abc"})", true),
            normal_json(R"({"a": 3,          "b1": {"b2": 3, "b3": {"b4": "ab3", "b5": "a"}}, "c": 33})", true),
            normal_json(R"({"a": 4,          "b1": {"b2": 4, "b3": {"b4": "ab4", "b5": 1}}, "d": 34})", true),
            normal_json(R"({"a": 5, "b": 25, "b1": {"b2": 5, "b3": {"b4": "ab5", "b5": false}}, "e": 35})", true),
    });
    // clang-format on

    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, jsons, read_col);
    EXPECT_TRUE(_meta->json_meta().is_flat());
    EXPECT_TRUE(_meta->json_meta().has_remain());
    EXPECT_EQ(6, _meta->children_columns_size());
    EXPECT_EQ("nulls", _meta->children_columns(0).name());
    EXPECT_EQ("b1.b2", _meta->children_columns(2).name());
    EXPECT_EQ("b1.b3.b4", _meta->children_columns(3).name());
    EXPECT_EQ("b1.b3.b5", _meta->children_columns(4).name());
    EXPECT_EQ("remain", _meta->children_columns(5).name());

    auto* read_json = get_json_column(read_col);
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_json->size());
    EXPECT_EQ(0, read_json->flat_column_paths().size());
    EXPECT_EQ(R"({"a": 1, "b1": {"b2": 1, "b3": {"b4": "ab1", "b5": [1, 2, 3]}}, "g": {}})", read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 2, "b1": {"b2": 2, "b3": {"b4": "ab2", "b5": {}}}, "k": "abc"})", read_col->debug_item(1));
    for (size_t i = 2; i < jsons.size(); i++) {
        EXPECT_EQ(jsons[i]->debug_item(0), read_col->debug_item(i));
    }
}

TEST_F(FlatJsonColumnCompactTest, testNullHyperJsonCompactToFlatJson3) {
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
            flat_json(R"({"a": 1,                   "b1": {"b2": 1, "b3": {"b4": "ab1", "b5": [1, 2, 3]}}, "g": {}})", true),
            flat_json(R"({"a": 2,                   "b1": {"b2": 2, "b3": {"b4": 123, "b5": {}}}, "k": "abc"})", true),
            normal_json(R"({"a": 3,                 "b1": {"b2": 3, "b3": {"b4": "ab3", "b5": "a"}}, "c": 33})", true),
            normal_json(R"({"a": 4, "b": [7, 8, 9], "b1": {"b2": 4, "b3": {"b4": 234, "b5": 1}}, "d": 34})", true),
            normal_json(R"({"a": 5, "b": 25,        "b1": {"b2": 5, "b3": {"b4": "ab5", "b5": false}}, "e": 35})", true),
    });
    // clang-format on

    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, jsons, read_col);
    EXPECT_TRUE(_meta->json_meta().is_flat());
    EXPECT_TRUE(_meta->json_meta().has_remain());
    EXPECT_EQ(6, _meta->children_columns_size());
    EXPECT_EQ("b1.b2", _meta->children_columns(2).name());
    EXPECT_EQ("b1.b3.b4", _meta->children_columns(3).name());
    EXPECT_EQ("b1.b3.b5", _meta->children_columns(4).name());
    EXPECT_EQ("remain", _meta->children_columns(5).name());

    auto* read_json = get_json_column(read_col);
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(5, read_json->size());
    EXPECT_EQ(0, read_json->flat_column_paths().size());
    EXPECT_EQ(R"({"a": 1, "b1": {"b2": 1, "b3": {"b4": "ab1", "b5": [1, 2, 3]}}, "g": {}})", read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 2, "b1": {"b2": 2, "b3": {"b4": 123, "b5": {}}}, "k": "abc"})", read_col->debug_item(1));
    for (size_t i = 2; i < jsons.size(); i++) {
        EXPECT_EQ(jsons[i]->debug_item(0), read_col->debug_item(i));
    }
}

TEST_F(FlatJsonColumnCompactTest, testNullHyperJsonCompactToFlatJson4) {
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
            flat_json(R"({"a": 1,                   "b1": {"b2": 1, "b3": {"b4": "ab1", "b5": [1, 2, 3]}}, "g": {}})", true),
            flat_json(R"({"a": 2,                   "b1": {"b2": 2, "b3": {"b4": 123, "b5": {}}}, "k": "abc"})", true),
            normal_json(R"({"a": 3,                 "b1": {"b2": 3, "b3": "abc"}, "c": 33})", true),
            normal_json(R"({"a": 4, "b": [6, 5, 4], "b1": {"b2": 4, "b3": 123}, "d": 34})", true),
            normal_json(R"({"a": 5, "b": 25,        "b1": {"b2": 5, "b3": {"b4": "ab5", "b5": false}}, "e": 35})", true),
    });
    // clang-format on
    JsonPathDeriver deriver;
    test_compact_path(jsons, &deriver);

    EXPECT_EQ(2, deriver.flat_paths().size());
    EXPECT_EQ(R"([a(BIGINT), b1.b2(BIGINT)])",
              JsonFlatPath::debug_flat_json(deriver.flat_paths(), deriver.flat_types(), deriver.has_remain_json()));
}

// Compaction derives its read layout from the input segments' metadata. With complex types left
// out of flattening (the default), the scalar sub-columns must still count as base-typed, or no path
// survives and every flat input is merged back into whole JSON just to be flattened again.
TEST_F(FlatJsonColumnCompactTest, testCompactPathKeepsScalarSubColumnsWithoutComplexType) {
    config::enable_json_flat_complex_type = false;
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
            flat_json(R"({"a": 1, "b": "x1", "c": [1, 2]})", false),
            flat_json(R"({"a": 2, "b": "x2", "c": [3]})", false),
            flat_json(R"({"a": 3, "b": "x3", "c": []})", false),
    });
    // clang-format on
    JsonPathDeriver deriver;
    test_compact_path(jsons, &deriver);

    // The array-valued "c" stays in remain, as it does when flattening from data.
    EXPECT_EQ(R"([a(BIGINT), b(VARCHAR)])",
              JsonFlatPath::debug_flat_json(deriver.flat_paths(), deriver.flat_types(), deriver.has_remain_json()));
}

TEST_F(FlatJsonColumnCompactTest, testHyperJsonCompactToFlatJsonRemain) {
    config::json_flat_sparsity_factor = 0.6;
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
        more_flat_json({
            R"({"a": 11, "b": "abc1", "c": 11})",
            R"({"a": 12, "b": "abc2", "f": 12})",
            R"({"a": 13, "b": "abc3", "e": 13})",
        }, true),
        more_flat_json({
            R"({"a": 21, "b": "efg1", "c": 21})",
            R"({"a": 22, "b": "efg2", "c": 22})",
            R"({"a": 23, "b": "efg3", "c": 23})",
            R"({"a": 24, "b": "efg4", "c": 24})",
            R"({"a": 25, "b": "efg5", "c": 25})",
            R"({"a": 26, "b": "efg6", "c": 26})",
            R"({"a": 27, "b": "efg7", "c": 27})",
            R"({"a": 28, "b": "efg8", "c": 28})",
            R"({"a": 29, "b": "efg9", "c": 29})",
            R"({"a": 20, "b": "qwe1", "c": 20})",
            R"({"a": 31, "b": "qwe2", "c": 30})",
            R"({"a": 32, "b": "qwe3", "c": 31})",
            R"({"a": 33, "b": "qwe4", "c": 32})",
        }, true),
        more_flat_json({
            R"({"a": 31, "b": "xwy1", "x": 31})",
            R"({"a": 32, "b": "xwy2", "x": 32})",
            R"({"a": 33, "b": "xwy3", "x": 33})",
            R"({"a": 34, "b": "xwy4", "x": 34})",
            R"({"a": 35, "b": "xwy5", "x": 35})",
        }, true),
    });
    // clang-format on

    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, jsons, read_col);

    EXPECT_TRUE(_meta->json_meta().is_flat());
    EXPECT_TRUE(_meta->json_meta().has_remain());
    EXPECT_EQ(5, _meta->children_columns_size());
    EXPECT_EQ("nulls", _meta->children_columns(0).name());
    EXPECT_EQ("a", _meta->children_columns(1).name());
    EXPECT_EQ("c", _meta->children_columns(3).name());
    EXPECT_EQ("remain", _meta->children_columns(4).name());

    EXPECT_EQ(R"({"a": 11, "b": "abc1", "c": 11})", read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 12, "b": "abc2", "f": 12})", read_col->debug_item(1));
    EXPECT_EQ(R"({"a": 25, "b": "efg5", "c": 25})", read_col->debug_item(7));
    EXPECT_EQ(R"({"a": 33, "b": "qwe4", "c": 32})", read_col->debug_item(15));
    EXPECT_EQ(R"({"a": 33, "b": "xwy3", "x": 33})", read_col->debug_item(18));
}

TEST_F(FlatJsonColumnCompactTest, testHyperJsonCompactToFlatJsonRemain3) {
    config::json_flat_sparsity_factor = 0.6;
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
        more_flat_json({
            R"({"a": 11, "b": "abc1", "c": {"d": 21, "e": 211}})",
            R"({"a": 12, "b": "abc2", "c": {"d": 22, "e": 221}})",
            R"({"a": 13, "b": "abc3", "c": {"d": 23, "e": 231}})",
        }, true),
        more_flat_json({
             R"({"a": 21, "b": "efg1", "c": "c21"})",
             R"({"a": 22, "b": "efg2", "c": "c22"})",
             R"({"a": 23, "b": "efg3", "c": "c23"})",
             R"({"a": 24, "b": "efg4", "c": "c24"})",
             R"({"a": 25, "b": "efg5", "c": "c25"})",
             R"({"a": 26, "b": "efg6", "c": "c26"})",
             R"({"a": 27, "b": "efg7", "c": "c27"})",
             R"({"a": 28, "b": "efg8", "c": "c28"})",
             R"({"a": 29, "b": "efg9", "c": "c29"})",
             R"({"a": 20, "b": "qwe1", "c": "c20"})",
            R"({"a": 31, "b": "qwe2", "c": "c30"})",
            R"({"a": 32, "b": "qwe3", "c": "c31"})",
            R"({"a": 33, "b": "qwe4", "c": "c32"})",
        }, true),
        more_flat_json({
            R"({"a": 31, "b": "xwy1", "c": "d31"})",
            R"({"a": 32, "b": "xwy2", "c": "d32"})",
            R"({"a": 33, "b": "xwy3", "c": "d33"})",
            R"({"a": 34, "b": "xwy4", "c": "d34"})",
            R"({"a": 35, "b": "xwy5", "c": "d35"})",
        }, true),
    });
    // clang-format on
    JsonPathDeriver deriver;
    test_compact_path(jsons, &deriver);

    EXPECT_EQ(2, deriver.flat_paths().size());
    EXPECT_EQ(R"([a(BIGINT), b(VARCHAR)])",
              JsonFlatPath::debug_flat_json(deriver.flat_paths(), deriver.flat_types(), deriver.has_remain_json()));
}

TEST_F(FlatJsonColumnCompactTest, testHyperJsonCompactToFlatJsonRemainRead) {
    config::json_flat_sparsity_factor = 0.6;
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
        more_flat_json({
            R"({"a": 11, "b": "abc1", "c": 11})",
            R"({"a": 12, "b": "abc2", "f": 12})",
            R"({"a": 13, "b": "abc3", "e": 13})",
        }, true),
        more_flat_json({
            R"({"a": 21, "b": "efg1", "c": 21})",
            R"({"a": 22, "b": "efg2", "c": 22})",
            R"({"a": 23, "b": "efg3", "c": 23})",
            R"({"a": 24, "b": "efg4", "c": 24})",
            R"({"a": 25, "b": "efg5", "c": 25})",
            R"({"a": 26, "b": "efg6", "c": 26})",
            R"({"a": 27, "b": "efg7", "c": 27})",
            R"({"a": 28, "b": "efg8", "c": 28})",
            R"({"a": 29, "b": "efg9", "c": 29})",
            R"({"a": 20, "b": "qwe1", "c": 20})",
            R"({"a": 31, "b": "qwe2", "c": 30})",
            R"({"a": 32, "b": "qwe3", "c": 31})",
            R"({"a": 33, "b": "qwe4", "c": 32})",
        }, true),
        more_flat_json({
            R"({"a": 31, "b": "xwy1", "x": 31})",
            R"({"a": 32, "b": "xwy2", "x": 32})",
            R"({"a": 33, "b": "xwy3", "x": 33})",
            R"({"a": 34, "b": "xwy4", "x": 34})",
            R"({"a": 35, "b": "xwy5", "x": 35})",
        }, true),
    });
    // clang-format on

    ASSIGN_OR_ABORT(auto root, ColumnAccessPath::create(TAccessPathType::FIELD, "root", 0));
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_BIGINT, "c");

    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, jsons, read_col, root.get());

    EXPECT_EQ(5, _meta->children_columns_size());
    EXPECT_EQ("nulls", _meta->children_columns(0).name());
    EXPECT_EQ("a", _meta->children_columns(1).name());
    EXPECT_EQ("c", _meta->children_columns(3).name());
    EXPECT_EQ("remain", _meta->children_columns(4).name());

    EXPECT_EQ(R"({c: 11})", read_col->debug_item(0));
    EXPECT_EQ(R"({c: NULL})", read_col->debug_item(1));
    EXPECT_EQ(R"({c: 25})", read_col->debug_item(7));
    EXPECT_EQ(R"({c: 32})", read_col->debug_item(15));
    EXPECT_EQ(R"({c: NULL})", read_col->debug_item(18));
}

TEST_F(FlatJsonColumnCompactTest, testHyperJsonCompactToFlatJsonRemainReadPaths) {
    config::json_flat_sparsity_factor = 0.6;
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
        more_flat_json({
            R"({"a": 11, "b": "abc1", "c": {"d": 21, "e": 211}})",
            R"({"a": 12, "b": "abc2", "c": {"d": 22, "e": 221}})",
            R"({"a": 13, "b": "abc3", "c": {"d": 23, "e": 231}})",
        }, true),
        more_flat_json({
             R"({"a": 21, "b": "efg1", "c": "c21"})",
             R"({"a": 22, "b": "efg2", "c": "c22"})",
             R"({"a": 23, "b": "efg3", "c": "c23"})",
             R"({"a": 24, "b": "efg4", "c": "c24"})",
             R"({"a": 25, "b": "efg5", "c": "c25"})",
             R"({"a": 26, "b": "efg6", "c": "c26"})",
             R"({"a": 27, "b": "efg7", "c": "c27"})",
             R"({"a": 28, "b": "efg8", "c": "c28"})",
             R"({"a": 29, "b": "efg9", "c": "c29"})",
             R"({"a": 20, "b": "qwe1", "c": "c20"})",
            R"({"a": 31, "b": "qwe2", "c": "c30"})",
            R"({"a": 32, "b": "qwe3", "c": "c31"})",
            R"({"a": 33, "b": "qwe4", "c": "c32"})",
        }, true),
        more_flat_json({
            R"({"a": 31, "b": "xwy1", "c": "d31"})",
            R"({"a": 32, "b": "xwy2", "c": "d32"})",
            R"({"a": 33, "b": "xwy3", "c": "d33"})",
            R"({"a": 34, "b": "xwy4", "c": "d34"})",
            R"({"a": 35, "b": "xwy5", "c": "d35"})",
        }, true),
    });
    // clang-format on
    JsonPathDeriver deriver;
    test_compact_path(jsons, &deriver);
    EXPECT_EQ(2, deriver.flat_paths().size());
    EXPECT_EQ(R"([a(BIGINT), b(VARCHAR)])",
              JsonFlatPath::debug_flat_json(deriver.flat_paths(), deriver.flat_types(), deriver.has_remain_json()));
}

TEST_F(FlatJsonColumnCompactTest, testHyperJsonCompactPaths) {
    config::json_flat_sparsity_factor = 0.6;
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
        more_flat_json({
            R"({"a": 11, "b": "abc1", "c": 11})",
            R"({"a": 12, "b": "abc2", "f": 12})",
            R"({"a": 13, "b": "abc3", "e": 13})",
        }, true),
        more_flat_json({
            R"({"a": 21, "b": "efg1", "c": 21})",
            R"({"a": 22, "b": "efg2", "c": 22})",
            R"({"a": 23, "b": "efg3", "c": 23})",
            R"({"a": 24, "b": "efg4", "c": 24})",
            R"({"a": 25, "b": "efg5", "c": 25})",
            R"({"a": 26, "b": "efg6", "c": 26})",
            R"({"a": 27, "b": "efg7", "c": 27})",
            R"({"a": 28, "b": "efg8", "c": 28})",
            R"({"a": 29, "b": "efg9", "c": 29})",
            R"({"a": 20, "b": "qwe1", "c": 20})",
            R"({"a": 31, "b": "qwe2", "c": 30})",
            R"({"a": 32, "b": "qwe3", "c": 31})",
            R"({"a": 33, "b": "qwe4", "c": 32})",
        }, true),
        more_flat_json({
            R"({"a": 31, "b": "xwy1", "x": 31})",
            R"({"a": 32, "b": "xwy2", "x": 32})",
            R"({"a": 33, "b": "xwy3", "x": 33})",
            R"({"a": 34, "b": "xwy4", "x": 34})",
            R"({"a": 35, "b": "xwy5", "x": 35})",
        }, true),
    });
    // clang-format on

    // Only the paths every input holds as a sub-column.
    {
        const bool saved = config::enable_compaction_flat_json_partial_paths;
        config::enable_compaction_flat_json_partial_paths = false;
        DeferOp restore([&]() { config::enable_compaction_flat_json_partial_paths = saved; });
        JsonPathDeriver deriver;
        test_compact_path(jsons, &deriver);

        EXPECT_EQ(2, deriver.flat_paths().size());
        EXPECT_EQ(R"([a(BIGINT), b(VARCHAR)])",
                  JsonFlatPath::debug_flat_json(deriver.flat_paths(), deriver.flat_types(), deriver.has_remain_json()));
    }
    // Also the paths enough rows hold as a sub-column, typed JSON where an input without the sub-column has a remain.
    JsonPathDeriver deriver;
    test_compact_path(jsons, &deriver);

    EXPECT_EQ(3, deriver.flat_paths().size());
    EXPECT_EQ(R"([a(BIGINT), b(VARCHAR), c(JSON)])",
              JsonFlatPath::debug_flat_json(deriver.flat_paths(), deriver.flat_types(), deriver.has_remain_json()));
}

TEST_F(FlatJsonColumnCompactTest, testHyperJsonCompactPathsWithConfig) {
    FlatJsonConfig config;
    config.set_flat_json_sparsity_factor(0.6);
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
        more_flat_json({
            R"({"a": 11, "b": "abc1", "c": 11})",
            R"({"a": 12, "b": "abc2", "f": 12})",
            R"({"a": 13, "b": "abc3", "e": 13})",
        }, true),
        more_flat_json({
            R"({"a": 21, "b": "efg1", "c": 21})",
            R"({"a": 22, "b": "efg2", "c": 22})",
            R"({"a": 23, "b": "efg3", "c": 23})",
            R"({"a": 24, "b": "efg4", "c": 24})",
            R"({"a": 25, "b": "efg5", "c": 25})",
            R"({"a": 26, "b": "efg6", "c": 26})",
            R"({"a": 27, "b": "efg7", "c": 27})",
            R"({"a": 28, "b": "efg8", "c": 28})",
            R"({"a": 29, "b": "efg9", "c": 29})",
            R"({"a": 20, "b": "qwe1", "c": 20})",
            R"({"a": 31, "b": "qwe2", "c": 30})",
            R"({"a": 32, "b": "qwe3", "c": 31})",
            R"({"a": 33, "b": "qwe4", "c": 32})",
        }, true),
        more_flat_json({
            R"({"a": 31, "b": "xwy1", "x": 31})",
            R"({"a": 32, "b": "xwy2", "x": 32})",
            R"({"a": 33, "b": "xwy3", "x": 33})",
            R"({"a": 34, "b": "xwy4", "x": 34})",
            R"({"a": 35, "b": "xwy5", "x": 35})",
        }, true),
    });
    // clang-format on

    // Only the paths every input holds as a sub-column.
    {
        const bool saved = config::enable_compaction_flat_json_partial_paths;
        config::enable_compaction_flat_json_partial_paths = false;
        DeferOp restore([&]() { config::enable_compaction_flat_json_partial_paths = saved; });
        JsonPathDeriver deriver;
        deriver.init_flat_json_config(&config);
        test_compact_path(jsons, &deriver);

        EXPECT_EQ(2, deriver.flat_paths().size());
        EXPECT_EQ(R"([a(BIGINT), b(VARCHAR)])",
                  JsonFlatPath::debug_flat_json(deriver.flat_paths(), deriver.flat_types(), deriver.has_remain_json()));
    }
    // Also the paths enough rows hold as a sub-column, typed JSON where an input without the sub-column has a remain.
    JsonPathDeriver deriver;
    deriver.init_flat_json_config(&config);
    test_compact_path(jsons, &deriver);

    EXPECT_EQ(3, deriver.flat_paths().size());
    EXPECT_EQ(R"([a(BIGINT), b(VARCHAR), c(JSON)])",
              JsonFlatPath::debug_flat_json(deriver.flat_paths(), deriver.flat_types(), deriver.has_remain_json()));
}

TEST_F(FlatJsonColumnCompactTest, testHyperJsonCompactPaths2) {
    config::json_flat_sparsity_factor = 0.6;
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
        more_flat_json({
            R"({"a": 11, "b": "abc1", "c": 11})",
            R"({"a": 12, "b": "abc2", "c": 12})",
            R"({"a": 13, "b": "abc3", "c": 13})",
        }, true),
        more_flat_json({
             R"({"a": 21, "b": "efg1", "c": {"d": 21, "e": 211}})",
             R"({"a": 22, "b": "efg2", "c": {"d": 22, "e": 221}})",
             R"({"a": 23, "b": "efg3", "c": {"d": 23, "e": 231}})",
             R"({"a": 24, "b": "efg4", "c": {"d": 24, "e": 241}})",
             R"({"a": 25, "b": "efg5", "c": {"d": 25, "e": 251}})",
             R"({"a": 26, "b": "efg6", "c": {"d": 26, "e": 261}})",
             R"({"a": 27, "b": "efg7", "c": {"d": 27, "e": 271}})",
             R"({"a": 28, "b": "efg8", "c": {"d": 28, "e": 281}})",
             R"({"a": 29, "b": "efg9", "c": {"d": 29, "e": 291}})",
             R"({"a": 20, "b": "qwe1", "c": {"d": 20, "e": 201}})",
            R"({"a": 31, "b": "qwe2", "c": {"d": 30, "e": 301}})",
            R"({"a": 32, "b": "qwe3", "c": {"d": 31, "e": 311}})",
            R"({"a": 33, "b": "qwe4", "c": {"d": 32, "e": 321}})",
        }, true),
        more_flat_json({
            R"({"a": 31, "b": "xwy1", "c": {"d": 31, "e": 311, "f": 312}})",
            R"({"a": 32, "b": "xwy2", "c": {"d": 32, "e": 321, "f": 322}})",
            R"({"a": 33, "b": "xwy3", "c": {"d": 33, "e": 331, "f": 332}})",
            R"({"a": 34, "b": "xwy4", "c": {"d": 34, "e": 341, "f": 342}})",
            R"({"a": 35, "b": "xwy5", "c": {"d": 35, "e": 351, "f": 352}})",
        }, true),
    });
    // clang-format on

    JsonPathDeriver deriver;
    test_compact_path(jsons, &deriver);

    EXPECT_EQ(2, deriver.flat_paths().size());
    EXPECT_EQ(R"([a(BIGINT), b(VARCHAR)])",
              JsonFlatPath::debug_flat_json(deriver.flat_paths(), deriver.flat_types(), deriver.has_remain_json()));
}

TEST_F(FlatJsonColumnCompactTest, testHyperJsonCompactPaths3) {
    config::json_flat_sparsity_factor = 0.6;
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
        more_flat_json({
            R"({"a": 11, "b": "abc1", "c": {"d": 21, "e": 211}})",
            R"({"a": 12, "b": "abc2", "c": {"d": 22, "e": 221}})",
            R"({"a": 13, "b": "abc3", "c": {"d": 23, "e": 231}})",
        }, true),
        more_flat_json({
             R"({"a": 21, "b": "efg1", "c": "c21"})",
             R"({"a": 22, "b": "efg2", "c": "c22"})",
             R"({"a": 23, "b": "efg3", "c": "c23"})",
             R"({"a": 24, "b": "efg4", "c": "c24"})",
             R"({"a": 25, "b": "efg5", "c": "c25"})",
             R"({"a": 26, "b": "efg6", "c": "c26"})",
             R"({"a": 27, "b": "efg7", "c": "c27"})",
             R"({"a": 28, "b": "efg8", "c": "c28"})",
             R"({"a": 29, "b": "efg9", "c": "c29"})",
             R"({"a": 20, "b": "qwe1", "c": "c20"})",
            R"({"a": 31, "b": "qwe2", "c": "c30"})",
            R"({"a": 32, "b": "qwe3", "c": "c31"})",
            R"({"a": 33, "b": "qwe4", "c": "c32"})",
        }, true),
        more_flat_json({
            R"({"a": 31, "b": "xwy1", "c": "d31"})",
            R"({"a": 32, "b": "xwy2", "c": "d32"})",
            R"({"a": 33, "b": "xwy3", "c": "d33"})",
            R"({"a": 34, "b": "xwy4", "c": "d34"})",
            R"({"a": 35, "b": "xwy5", "c": "d35"})",
        }, true),
    });
    // clang-format on

    JsonPathDeriver deriver;
    test_compact_path(jsons, &deriver);

    EXPECT_EQ(2, deriver.flat_paths().size());
    EXPECT_EQ(R"([a(BIGINT), b(VARCHAR)])",
              JsonFlatPath::debug_flat_json(deriver.flat_paths(), deriver.flat_types(), deriver.has_remain_json()));
}

TEST_F(FlatJsonColumnCompactTest, testHyperJsonCompactRemainLevel) {
    config::json_flat_sparsity_factor = 0.6;
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
        more_flat_json({
            R"({"a": 11, "b": "abc1", "c": {"d": 21, "e": 211}, "f4": {"m": 141, "n": 341}})",
            R"({"a": 12, "b": "abc2", "c": {"d": 22, "e": 221}, "f4": {"m": 142, "n": 342}})",
            R"({"a": 13, "b": "abc3", "c": {"d": 23, "e": 231}, "f4": {"m": 143, "n": 343}})",
        }, true),
        more_flat_json({
            R"({"a": 14, "b": "xwy4", "c": {"d": 24, "e": 241}, "g4": {"x": 143, "y": 434}})",
            R"({"a": 15, "b": "xwy5", "c": {"d": 25, "e": 251}, "g5": {"x": 153, "y": 435}})",
            R"({"a": 16, "b": "xwy6", "c": {"d": 26, "e": 261}, "g6": {"x": 163, "y": 436}})",
            R"({"a": 17, "b": "xwy7", "c": {"d": 27, "e": 271}, "g7": {"x": 173, "y": 437}})",
            R"({"a": 18, "b": "xwy8", "c": {"d": 28, "e": 281}, "g8": {"x": 183, "y": 438}})",
            R"({"a": 19, "b": "xwy9", "c": {"d": 29, "e": 291}, "g9": {"x": 193, "y": 439}})",
            R"({"a": 10, "b": "xwy0", "c": {"d": 20, "e": 201}, "g0": {"x": 103, "y": 430}})",
        }, true),
        more_flat_json({
             R"({"a": 20, "b": "qwe1", "c": {"d": 30, "e": 301}, "f4": {"m": 540, "n": 240}})",
             R"({"a": 21, "b": "efg1", "c": {"d": 31, "e": 311}, "f4": {"m": 541, "n": 241}})",
             R"({"a": 22, "b": "efg2", "c": {"d": 32, "e": 321}, "f4": {"m": 542, "n": 242}})",
             R"({"a": 23, "b": "efg3", "c": {"d": 33, "e": 331}, "f4": {"m": 543, "n": 243}})",
             R"({"a": 24, "b": "efg4", "c": {"d": 34, "e": 341}, "f4": {"m": 544, "n": 244}})",
             R"({"a": 25, "b": "efg5", "c": {"d": 35, "e": 351}, "f4": {"m": 545, "n": 245}})",
             R"({"a": 26, "b": "efg6", "c": {"d": 36, "e": 361}, "f4": {"m": 546, "n": 246}})",
             R"({"a": 27, "b": "efg7", "c": {"d": 37, "e": 371}, "f4": {"m": 547, "n": 247}})",
             R"({"a": 28, "b": "efg8", "c": {"d": 38, "e": 381}, "f4": {"m": 548, "n": 248}})",
             R"({"a": 29, "b": "efg9", "c": {"d": 39, "e": 391}, "f4": {"m": 549, "n": 249}})",
        }, true),
    });
    // clang-format on

    // Only the paths every input holds as a sub-column.
    {
        const bool saved = config::enable_compaction_flat_json_partial_paths;
        config::enable_compaction_flat_json_partial_paths = false;
        DeferOp restore([&]() { config::enable_compaction_flat_json_partial_paths = saved; });
        JsonPathDeriver deriver;
        test_compact_path(jsons, &deriver);

        EXPECT_EQ(4, deriver.flat_paths().size());
        EXPECT_EQ(R"([a(BIGINT), b(VARCHAR), c.d(BIGINT), c.e(BIGINT)])",
                  JsonFlatPath::debug_flat_json(deriver.flat_paths(), deriver.flat_types(), deriver.has_remain_json()));
    }
    // Also the paths enough rows hold as a sub-column, typed JSON where an input without the sub-column has a remain.
    JsonPathDeriver deriver;
    test_compact_path(jsons, &deriver);

    EXPECT_EQ(6, deriver.flat_paths().size());
    EXPECT_EQ(R"([a(BIGINT), b(VARCHAR), c.d(BIGINT), c.e(BIGINT), f4.m(JSON), f4.n(JSON)])",
              JsonFlatPath::debug_flat_json(deriver.flat_paths(), deriver.flat_types(), deriver.has_remain_json()));

    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, jsons, read_col, nullptr);

    EXPECT_EQ(R"({"a": 11, "b": "abc1", "c": {"d": 21, "e": 211}, "f4": {"m": 141, "n": 341}})",
              read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 18, "b": "xwy8", "c": {"d": 28, "e": 281}, "g8": {"x": 183, "y": 438}})",
              read_col->debug_item(7));
    EXPECT_EQ(R"({"a": 28, "b": "efg8", "c": {"d": 38, "e": 381}, "f4": {"m": 548, "n": 248}})",
              read_col->debug_item(18));
}

TEST_F(FlatJsonColumnCompactTest, testHyperJsonCompactRemainLevelWithConfig) {
    FlatJsonConfig config;
    config.set_flat_json_sparsity_factor(0.6);
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
        more_flat_json({
            R"({"a": 11, "b": "abc1", "c": {"d": 21, "e": 211}, "f4": {"m": 141, "n": 341}})",
            R"({"a": 12, "b": "abc2", "c": {"d": 22, "e": 221}, "f4": {"m": 142, "n": 342}})",
            R"({"a": 13, "b": "abc3", "c": {"d": 23, "e": 231}, "f4": {"m": 143, "n": 343}})",
        }, true),
        more_flat_json({
            R"({"a": 14, "b": "xwy4", "c": {"d": 24, "e": 241}, "g4": {"x": 143, "y": 434}})",
            R"({"a": 15, "b": "xwy5", "c": {"d": 25, "e": 251}, "g5": {"x": 153, "y": 435}})",
            R"({"a": 16, "b": "xwy6", "c": {"d": 26, "e": 261}, "g6": {"x": 163, "y": 436}})",
            R"({"a": 17, "b": "xwy7", "c": {"d": 27, "e": 271}, "g7": {"x": 173, "y": 437}})",
            R"({"a": 18, "b": "xwy8", "c": {"d": 28, "e": 281}, "g8": {"x": 183, "y": 438}})",
            R"({"a": 19, "b": "xwy9", "c": {"d": 29, "e": 291}, "g9": {"x": 193, "y": 439}})",
            R"({"a": 10, "b": "xwy0", "c": {"d": 20, "e": 201}, "g0": {"x": 103, "y": 430}})",
        }, true),
        more_flat_json({
             R"({"a": 20, "b": "qwe1", "c": {"d": 30, "e": 301}, "f4": {"m": 540, "n": 240}})",
             R"({"a": 21, "b": "efg1", "c": {"d": 31, "e": 311}, "f4": {"m": 541, "n": 241}})",
             R"({"a": 22, "b": "efg2", "c": {"d": 32, "e": 321}, "f4": {"m": 542, "n": 242}})",
             R"({"a": 23, "b": "efg3", "c": {"d": 33, "e": 331}, "f4": {"m": 543, "n": 243}})",
             R"({"a": 24, "b": "efg4", "c": {"d": 34, "e": 341}, "f4": {"m": 544, "n": 244}})",
             R"({"a": 25, "b": "efg5", "c": {"d": 35, "e": 351}, "f4": {"m": 545, "n": 245}})",
             R"({"a": 26, "b": "efg6", "c": {"d": 36, "e": 361}, "f4": {"m": 546, "n": 246}})",
             R"({"a": 27, "b": "efg7", "c": {"d": 37, "e": 371}, "f4": {"m": 547, "n": 247}})",
             R"({"a": 28, "b": "efg8", "c": {"d": 38, "e": 381}, "f4": {"m": 548, "n": 248}})",
             R"({"a": 29, "b": "efg9", "c": {"d": 39, "e": 391}, "f4": {"m": 549, "n": 249}})",
        }, true),
    });
    // clang-format on

    // Only the paths every input holds as a sub-column.
    {
        const bool saved = config::enable_compaction_flat_json_partial_paths;
        config::enable_compaction_flat_json_partial_paths = false;
        DeferOp restore([&]() { config::enable_compaction_flat_json_partial_paths = saved; });
        JsonPathDeriver deriver;
        deriver.init_flat_json_config(&config);
        test_compact_path(jsons, &deriver);

        EXPECT_EQ(4, deriver.flat_paths().size());
        EXPECT_EQ(R"([a(BIGINT), b(VARCHAR), c.d(BIGINT), c.e(BIGINT)])",
                  JsonFlatPath::debug_flat_json(deriver.flat_paths(), deriver.flat_types(), deriver.has_remain_json()));
    }
    // Also the paths enough rows hold as a sub-column, typed JSON where an input without the sub-column has a remain.
    JsonPathDeriver deriver;
    deriver.init_flat_json_config(&config);
    test_compact_path(jsons, &deriver);

    EXPECT_EQ(6, deriver.flat_paths().size());
    EXPECT_EQ(R"([a(BIGINT), b(VARCHAR), c.d(BIGINT), c.e(BIGINT), f4.m(JSON), f4.n(JSON)])",
              JsonFlatPath::debug_flat_json(deriver.flat_paths(), deriver.flat_types(), deriver.has_remain_json()));

    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    writer_opts.flat_json_config = &config;

    test_json(writer_opts, jsons, read_col, nullptr);

    EXPECT_EQ(R"({"a": 11, "b": "abc1", "c": {"d": 21, "e": 211}, "f4": {"m": 141, "n": 341}})",
              read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 18, "b": "xwy8", "c": {"d": 28, "e": 281}, "g8": {"x": 183, "y": 438}})",
              read_col->debug_item(7));
    EXPECT_EQ(R"({"a": 28, "b": "efg8", "c": {"d": 38, "e": 381}, "f4": {"m": 548, "n": 248}})",
              read_col->debug_item(18));
}

// Regression for the NOT NULL -> nullable flat-JSON compaction crash.
//
// A JSON column relaxed from NOT NULL to nullable via metadata-only fast schema evolution leaves old
// segments physically NOT NULL (no null sub-stream -> reader builds _null_iter == nullptr) while the
// compaction output column is nullable (null_column != nullptr). The merge read path used to CHECK that
// the two nullabilities matched and aborted (SIGABRT). It must instead synthesize an all-not-null null
// column, because a NOT NULL segment by construction contains no null values.
TEST_F(FlatJsonColumnCompactTest, CompactJsonNotNullToNullableSchemaEvolution) {
    // clang-format off
    // Non-nullable inputs -> segment is written NOT NULL (no null stream).
    MutableColumns jsons = to_mutable_columns({
            normal_json(R"({"a": 1, "b": 21})", false),
            normal_json(R"({"a": 2, "b": 22})", false),
            normal_json(R"({"a": 3, "b": 23})", false),
            normal_json(R"({"a": 4, "b": 24})", false),
            normal_json(R"({"a": 5, "b": 25})", false),
    });
    // clang-format on

    auto handle = write_segment(jsons, /*need_flat=*/true, "/notnull_to_nullable.data");
    // Segment was stored flat and NOT NULL.
    EXPECT_TRUE(handle.meta->json_meta().is_flat());
    EXPECT_FALSE(handle.meta->is_nullable());

    // All three read paths carry the fix; compaction uses the SparseRange overload in production.
    for (auto mode : {ReadMode::kBatch, ReadMode::kRange, ReadMode::kByRowid}) {
        // Output column relaxed to nullable, as compaction sees it after the ALTER.
        MutableColumnPtr col = NullableColumn::create(JsonColumn::create(), NullColumn::create());
        auto st = read_segment(handle, mode, col.get());
        ASSERT_TRUE(st.ok()) << "mode=" << static_cast<int>(mode) << " " << st.to_string();

        auto* nullable = down_cast<NullableColumn*>(col.get());
        ASSERT_EQ(5, nullable->size()) << "mode=" << static_cast<int>(mode);
        // Synthesized null bytes are all 0 (not-null) and the column reports no nulls.
        EXPECT_FALSE(nullable->has_null());
        const auto& null_data = nullable->null_column()->get_data();
        ASSERT_EQ(5, null_data.size());
        for (size_t i = 0; i < null_data.size(); i++) {
            EXPECT_EQ(0, null_data[i]) << "mode=" << static_cast<int>(mode) << " row " << i;
        }
        // JSON values read back correctly.
        EXPECT_EQ(R"({"a": 1, "b": 21})", col->debug_item(0));
        EXPECT_EQ(R"({"a": 2, "b": 22})", col->debug_item(1));
        EXPECT_EQ(R"({"a": 3, "b": 23})", col->debug_item(2));
        EXPECT_EQ(R"({"a": 4, "b": 24})", col->debug_item(3));
        EXPECT_EQ(R"({"a": 5, "b": 25})", col->debug_item(4));
    }
}

// Compaction merges segments of mixed physical nullability into one nullable output after the
// NOT NULL -> nullable ALTER: old segments have no null stream, new ones do. Reading them
// sequentially into the same output also exercises the backfill with a non-empty destination
// (the `before` offset), which a single-segment read cannot catch.
TEST_F(FlatJsonColumnCompactTest, CompactJsonMixedNullabilitySegments) {
    // clang-format off
    MutableColumns not_null_a = to_mutable_columns({
            normal_json(R"({"a": 1, "b": 21})", false),
            normal_json(R"({"a": 2, "b": 22})", false),
            normal_json(R"({"a": 3, "b": 23})", false),
    });
    MutableColumns nullable_b = to_mutable_columns({
            normal_json(R"({"a": 4, "b": 24})", true),
            normal_json(R"({"a": 5, "b": 25})", true),
            normal_json(R"({"a": 6, "b": 26})", true),
            normal_json(R"({"a": 7, "b": 27})", true),
            normal_json(R"(NULL)", true),
    });
    MutableColumns not_null_c = to_mutable_columns({
            normal_json(R"({"a": 8, "b": 28})", false),
            normal_json(R"({"a": 9, "b": 29})", false),
            normal_json(R"({"a": 10, "b": 30})", false),
    });
    // clang-format on

    auto handle_a = write_segment(not_null_a, /*need_flat=*/true, "/mixed_a.data");
    auto handle_b = write_segment(nullable_b, /*need_flat=*/true, "/mixed_b.data");
    auto handle_c = write_segment(not_null_c, /*need_flat=*/true, "/mixed_c.data");
    EXPECT_FALSE(handle_a.meta->is_nullable());
    EXPECT_TRUE(handle_b.meta->is_nullable());
    EXPECT_FALSE(handle_c.meta->is_nullable());

    MutableColumnPtr col = NullableColumn::create(JsonColumn::create(), NullColumn::create());
    ASSERT_OK(read_segment(handle_a, ReadMode::kBatch, col.get())); // backfill with empty dst
    ASSERT_OK(read_segment(handle_b, ReadMode::kBatch, col.get())); // regular null-stream read
    ASSERT_OK(read_segment(handle_c, ReadMode::kBatch, col.get())); // backfill with non-empty dst

    auto* nullable = down_cast<NullableColumn*>(col.get());
    ASSERT_EQ(11, nullable->size());
    EXPECT_TRUE(nullable->has_null());
    const auto& null_data = nullable->null_column()->get_data();
    ASSERT_EQ(11, null_data.size());
    for (size_t i = 0; i < null_data.size(); i++) {
        EXPECT_EQ(i == 7 ? 1 : 0, null_data[i]) << "row " << i;
    }
    EXPECT_EQ(R"({"a": 1, "b": 21})", col->debug_item(0));
    EXPECT_EQ(R"({"a": 4, "b": 24})", col->debug_item(3));
    EXPECT_EQ(R"(NULL)", col->debug_item(7));
    EXPECT_EQ(R"({"a": 8, "b": 28})", col->debug_item(8));
    EXPECT_EQ(R"({"a": 10, "b": 30})", col->debug_item(10));
}

// The inverse mismatch -- a segment with a null stream read into a non-nullable output -- cannot be
// satisfied and used to abort on the same CHECK. It must fail with InternalError instead of
// crashing the process.
TEST_F(FlatJsonColumnCompactTest, CompactJsonNullableSegmentToNonNullableOutputError) {
    // clang-format off
    // 1 NULL out of 5 rows (20%) stays under the default json_flat_null_factor, so the segment is
    // written flat with a null stream.
    MutableColumns jsons = to_mutable_columns({
            normal_json(R"({"a": 1, "b": 21})", true),
            normal_json(R"({"a": 2, "b": 22})", true),
            normal_json(R"({"a": 3, "b": 23})", true),
            normal_json(R"({"a": 4, "b": 24})", true),
            normal_json(R"(NULL)", true),
    });
    // clang-format on

    auto handle = write_segment(jsons, /*need_flat=*/true, "/nullable_to_notnull.data");
    EXPECT_TRUE(handle.meta->json_meta().is_flat());
    EXPECT_TRUE(handle.meta->is_nullable());

    for (auto mode : {ReadMode::kBatch, ReadMode::kRange, ReadMode::kByRowid}) {
        MutableColumnPtr col = JsonColumn::create();
        auto st = read_segment(handle, mode, col.get());
        ASSERT_FALSE(st.ok()) << "mode=" << static_cast<int>(mode);
        EXPECT_TRUE(st.is_internal_error()) << "mode=" << static_cast<int>(mode) << " " << st.to_string();
    }
}

// Same NOT NULL -> nullable schema-evolution scenario as above, but read through
// JsonFlatColumnIterator (compaction access path) instead of JsonMergeIterator.
TEST_F(FlatJsonColumnCompactTest, CompactJsonNotNullToNullableSchemaEvolutionWithPaths) {
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
            normal_json(R"({"a": 1, "b": 21})", false),
            normal_json(R"({"a": 2, "b": 22})", false),
            normal_json(R"({"a": 3, "b": 23})", false),
            normal_json(R"({"a": 4, "b": 24})", false),
            normal_json(R"({"a": 5, "b": 25})", false),
    });
    // clang-format on

    auto handle = write_segment(jsons, /*need_flat=*/true, "/notnull_to_nullable_paths.data");
    EXPECT_TRUE(handle.meta->json_meta().is_flat());
    EXPECT_FALSE(handle.meta->is_nullable());

    ASSIGN_OR_ABORT(auto root, ColumnAccessPath::create(TAccessPathType::FIELD, "root", 0));
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "a");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "b");
    root->set_from_compaction(true);

    for (auto mode : {ReadMode::kBatch, ReadMode::kRange, ReadMode::kByRowid}) {
        MutableColumnPtr col = NullableColumn::create(JsonColumn::create(), NullColumn::create());
        auto st = read_segment(handle, mode, col.get(), root.get());
        ASSERT_TRUE(st.ok()) << "mode=" << static_cast<int>(mode) << " " << st.to_string();

        auto* nullable = down_cast<NullableColumn*>(col.get());
        ASSERT_EQ(5, nullable->size()) << "mode=" << static_cast<int>(mode);
        EXPECT_FALSE(nullable->has_null());
        const auto& null_data = nullable->null_column()->get_data();
        ASSERT_EQ(5, null_data.size());
        for (size_t i = 0; i < null_data.size(); i++) {
            EXPECT_EQ(0, null_data[i]) << "mode=" << static_cast<int>(mode) << " row " << i;
        }
        // Values survive the flat read; row 0 carries a=1, row 4 carries a=5.
        EXPECT_NE(std::string::npos, col->debug_item(0).find("a: 1")) << col->debug_item(0);
        EXPECT_NE(std::string::npos, col->debug_item(4).find("a: 5")) << col->debug_item(4);
    }
}

// Past the streaming threshold a segment whose buffered chunks all share one flat layout stops
// buffering: it adopts that layout and writes every chunk as it arrives. The output must read back
// exactly like the buffered path's, with or without a null column.
TEST_F(FlatJsonColumnCompactTest, testUniformFlatJsonCompactionStreams) {
    const int64_t saved_mem_limit = config::compaction_memory_limit_per_worker;
    DeferOp restore([&]() { config::compaction_memory_limit_per_worker = saved_mem_limit; });
    // Threshold limit/8 = 1 byte: streaming starts with the first chunk.
    config::compaction_memory_limit_per_worker = 8;

    for (bool nullable : {false, true}) {
        _meta.reset(new ColumnMetaPB());
        // clang-format off
        MutableColumns jsons = to_mutable_columns({
                more_flat_json({R"({"a": 1, "b": 21})", R"({"a": 2, "b": 22})"}, nullable),
                more_flat_json({R"({"a": 3, "b": 23})", R"({"a": 4, "b": 24})"}, nullable),
                more_flat_json({R"({"a": 6, "b": 26})", R"({"a": 5, "b": 25})"}, nullable),
        });
        // clang-format on
        if (nullable) {
            // Null the last row after flattening, so every chunk still derives the same layout.
            auto* last = down_cast<NullableColumn*>(jsons[2].get());
            last->null_column_data()[1] = 1;
            last->update_has_null();
        }
        const int64_t streamed_before = FlatJsonMetrics::instance()->flat_json_compaction_streaming_total.value();

        MutableColumnPtr read_col = jsons[0]->clone_empty();
        ColumnWriterOptions writer_opts;
        writer_opts.need_flat = true;
        test_json(writer_opts, jsons, read_col);

        EXPECT_EQ(streamed_before + 1, FlatJsonMetrics::instance()->flat_json_compaction_streaming_total.value());
        EXPECT_TRUE(_meta->json_meta().is_flat());
        EXPECT_FALSE(_meta->json_meta().has_remain());
        EXPECT_FALSE(_meta->json_meta().has_remain_filter());
        // "nulls" first for a nullable column, then the two paths.
        ASSERT_EQ(nullable ? 3 : 2, _meta->children_columns_size());
        EXPECT_EQ("a", _meta->children_columns(nullable ? 1 : 0).name());
        EXPECT_EQ("b", _meta->children_columns(nullable ? 2 : 1).name());

        ASSERT_EQ(6, read_col->size()) << "nullable=" << nullable;
        EXPECT_EQ(R"({"a": 1, "b": 21})", read_col->debug_item(0));
        EXPECT_EQ(R"({"a": 2, "b": 22})", read_col->debug_item(1));
        EXPECT_EQ(R"({"a": 3, "b": 23})", read_col->debug_item(2));
        EXPECT_EQ(R"({"a": 4, "b": 24})", read_col->debug_item(3));
        EXPECT_EQ(R"({"a": 6, "b": 26})", read_col->debug_item(4));
        EXPECT_EQ(nullable ? "NULL" : R"({"a": 5, "b": 25})", read_col->debug_item(5));
    }
}

// Chunks with different layouts are never streamed: below the threshold they are buffered and
// re-derived as before, and once streaming has started a layout change stops the compaction instead
// of being written into sub-columns of another path.
TEST_F(FlatJsonColumnCompactTest, testFlatJsonCompactionStreamingRejectsLayoutChange) {
    const int64_t saved_mem_limit = config::compaction_memory_limit_per_worker;
    DeferOp restore([&]() { config::compaction_memory_limit_per_worker = saved_mem_limit; });
    config::compaction_memory_limit_per_worker = 8;

    auto fs = std::make_shared<MemoryFileSystem>();
    ASSERT_TRUE(fs->create_dir(TEST_DIR).ok());
    TabletColumn json_tablet_column = create_with_default_value<TYPE_JSON>("");
    ASSIGN_OR_ABORT(auto wfile, fs->new_writable_file(TEST_DIR + "/streaming_layout_change.data"));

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
    writer_opts.is_compaction = true;
    ASSIGN_OR_ABORT(auto writer, ColumnWriter::create(writer_opts, &json_tablet_column, wfile.get()));
    ASSERT_OK(writer->init());

    ASSERT_OK(writer->append(*more_flat_json({R"({"a": 1, "b": 21})"}, false)));
    auto st = writer->append(*more_flat_json({R"({"a": 2, "b": 22, "c": 32})"}, false));
    ASSERT_FALSE(st.ok());
    EXPECT_TRUE(st.is_internal_error()) << st.to_string();
}

// A chunk trading a named path for a remain column has as many columns as the streamed layout: [a, b]
// without remain against [a] with remain. Matching on the column count alone would write that remain
// JSON into b's sub-column, so the remain column and the named paths are checked separately.
TEST_F(FlatJsonColumnCompactTest, testFlatJsonCompactionStreamingRejectsPathTradedForRemain) {
    const int64_t saved_mem_limit = config::compaction_memory_limit_per_worker;
    DeferOp restore([&]() { config::compaction_memory_limit_per_worker = saved_mem_limit; });
    config::compaction_memory_limit_per_worker = 8;

    auto fs = std::make_shared<MemoryFileSystem>();
    ASSERT_TRUE(fs->create_dir(TEST_DIR).ok());
    TabletColumn json_tablet_column = create_with_default_value<TYPE_JSON>("");
    ASSIGN_OR_ABORT(auto wfile, fs->new_writable_file(TEST_DIR + "/streaming_path_for_remain.data"));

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
    writer_opts.is_compaction = true;
    ASSIGN_OR_ABORT(auto writer, ColumnWriter::create(writer_opts, &json_tablet_column, wfile.get()));
    ASSERT_OK(writer->init());

    // Streams with [a, b] and no remain.
    ASSERT_OK(writer->append(*more_flat_json({R"({"a": 1, "b": 21})"}, false)));
    // [a] with a remain column: x and y are each in half of the rows, below the 0.9 sparsity factor.
    auto traded = more_flat_json({R"({"a": 2, "x": 1})", R"({"a": 3, "y": 2})"}, false);
    const auto* traded_json = down_cast<const JsonColumn*>(traded.get());
    ASSERT_EQ(std::vector<std::string>{"a"}, traded_json->flat_column_paths());
    ASSERT_TRUE(traded_json->has_remain());

    auto st = writer->append(*traded);
    ASSERT_FALSE(st.ok());
    EXPECT_TRUE(st.is_internal_error()) << st.to_string();
}

// A flat chunk with only a remain column never starts streaming: it is buffered and re-derived, and a
// segment without any extractable path is written as plain JSON, as without streaming.
TEST_F(FlatJsonColumnCompactTest, testRemainOnlyFlatJsonCompactionIsNotStreamed) {
    const int64_t saved_mem_limit = config::compaction_memory_limit_per_worker;
    DeferOp restore([&]() { config::compaction_memory_limit_per_worker = saved_mem_limit; });
    config::compaction_memory_limit_per_worker = 8;

    // A flat column whose whole content is in the remain column, without any named path.
    auto remain = JsonColumn::create();
    for (const auto* text : {R"({"x": 1})", R"({"y": 2})"}) {
        ASSIGN_OR_ABORT(auto jv, JsonValue::parse(text));
        remain->append(&jv);
    }
    auto flat = JsonColumn::create();
    MutableColumns flat_columns;
    flat_columns.emplace_back(std::move(remain));
    flat->set_flat_columns({}, {}, std::move(flat_columns));
    MutableColumns jsons;
    jsons.emplace_back(std::move(flat));
    const auto* remain_only = down_cast<const JsonColumn*>(jsons[0].get());
    ASSERT_TRUE(remain_only->is_flat_json());
    ASSERT_TRUE(remain_only->flat_column_paths().empty());
    ASSERT_TRUE(remain_only->has_remain());
    const int64_t streamed_before = FlatJsonMetrics::instance()->flat_json_compaction_streaming_total.value();

    MutableColumnPtr read_col = JsonColumn::create();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, jsons, read_col);

    EXPECT_EQ(streamed_before, FlatJsonMetrics::instance()->flat_json_compaction_streaming_total.value());
    EXPECT_FALSE(_meta->json_meta().is_flat());
    ASSERT_EQ(2, read_col->size());
    EXPECT_EQ(R"({"x": 1})", read_col->debug_item(0));
    EXPECT_EQ(R"({"y": 2})", read_col->debug_item(1));
}

// Inverse mismatch through JsonFlatColumnIterator: nullable flat segment into a
// non-nullable output must fail with InternalError instead of crashing.
TEST_F(FlatJsonColumnCompactTest, CompactJsonNullableToNonNullableOutputErrorWithPaths) {
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
            normal_json(R"({"a": 1, "b": 21})", true),
            normal_json(R"({"a": 2, "b": 22})", true),
            normal_json(R"({"a": 3, "b": 23})", true),
            normal_json(R"({"a": 4, "b": 24})", true),
            normal_json(R"(NULL)", true),
    });
    // clang-format on

    auto handle = write_segment(jsons, /*need_flat=*/true, "/nullable_to_notnull_paths.data");
    EXPECT_TRUE(handle.meta->json_meta().is_flat());
    EXPECT_TRUE(handle.meta->is_nullable());

    ASSIGN_OR_ABORT(auto root, ColumnAccessPath::create(TAccessPathType::FIELD, "root", 0));
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "a");
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "b");
    root->set_from_compaction(true);

    for (auto mode : {ReadMode::kBatch, ReadMode::kRange, ReadMode::kByRowid}) {
        MutableColumnPtr col = JsonColumn::create();
        auto st = read_segment(handle, mode, col.get(), root.get());
        ASSERT_FALSE(st.ok()) << "mode=" << static_cast<int>(mode);
        EXPECT_TRUE(st.is_internal_error()) << "mode=" << static_cast<int>(mode) << " " << st.to_string();
    }
}
// Compaction reads flat inputs through a layout derived from their sub-columns' metadata, casting each source
// sub-column to the derived type. Segments that flattened the same path to different types must still come out
// of compaction with every value unchanged: past INT64_MAX, negative next to unsigned, past 2^53 next to doubles,
// and strings that look like JSON text next to numbers. A numeric mix that a numeric type holds exactly keeps
// that type, so the path stays flattened.
// Without a zone map (json_flat_create_zonemap=false, or segments written before it) a BIGINT sub-column's range is
// unknown, so it is taken as the whole BIGINT range: met with DOUBLE it no longer fits exactly and the path is read as
// JSON, where the same data with a zone map stays DOUBLE. Values are kept either way.
TEST_F(FlatJsonColumnCompactTest, testCompactionReadLayoutWithoutZoneMap) {
    config::enable_json_flat_complex_type = false;
    config::json_flat_sparsity_factor = 0.3;
    const bool saved_zonemap = config::json_flat_create_zonemap;
    DeferOp restore([&]() { config::json_flat_create_zonemap = saved_zonemap; });
    const std::vector<std::vector<std::string>> segments = {{R"({"a": 5, "k": 1})", R"({"a": -3, "k": 2})"},
                                                            {R"({"a": 1.5, "k": 3})"}};
    for (bool zonemap : {true, false}) {
        SCOPED_TRACE(zonemap ? "zone map" : "no zone map");
        config::json_flat_create_zonemap = zonemap;
        std::vector<std::string> expected;
        std::vector<SegmentHandle> handles;
        for (size_t k = 0; k < segments.size(); k++) {
            MutableColumns cols;
            for (const auto& json : segments[k]) {
                cols.emplace_back(normal_json(json, false));
                expected.emplace_back(json);
            }
            handles.emplace_back(write_segment(cols, true, fmt::format("/zonemap_{}_{}.data", zonemap, k), false));
        }
        std::vector<const ColumnReader*> readers;
        for (auto& h : handles) {
            readers.emplace_back(h.reader.get());
        }
        JsonPathDeriver deriver;
        deriver.derived(readers);
        const auto& paths = deriver.flat_paths();
        auto it = std::find(paths.begin(), paths.end(), "a");
        ASSERT_NE(paths.end(), it) << JsonFlatPath::debug_flat_json(paths, deriver.flat_types(), true);
        EXPECT_EQ(zonemap ? TYPE_DOUBLE : TYPE_JSON, deriver.flat_types()[it - paths.begin()]);

        ASSIGN_OR_ABORT(auto root, ColumnAccessPath::create(TAccessPathType::ROOT, "root", 0));
        for (size_t j = 0; j < paths.size(); j++) {
            ColumnAccessPath::insert_json_path(root.get(), deriver.flat_types()[j], paths[j]);
        }
        root->set_from_compaction(true);
        MutableColumns chunks;
        for (auto& h : handles) {
            MutableColumnPtr col = JsonColumn::create();
            ASSERT_OK(read_segment(h, ReadMode::kBatch, col.get(), root.get()));
            chunks.emplace_back(std::move(col));
        }
        auto out = write_segment(chunks, true, fmt::format("/zonemap_{}_out.data", zonemap));
        MutableColumnPtr col = JsonColumn::create();
        ASSERT_OK(read_segment(out, ReadMode::kBatch, col.get()));
        ASSERT_EQ(expected.size(), col->size());
        auto* json_col = get_json_column(col);
        for (size_t row = 0; row < expected.size(); row++) {
            ASSIGN_OR_ABORT(auto want, JsonValue::parse(expected[row]));
            EXPECT_EQ(0, want.compare(*json_col->get_object(row)))
                    << "row " << row << ": want " << expected[row] << ", got " << col->debug_item(row);
        }
    }
}

TEST_F(FlatJsonColumnCompactTest, testCompactionReadLayoutKeepsValuesAcrossSegmentTypes) {
    config::enable_json_flat_complex_type = false;
    config::json_flat_sparsity_factor = 0.3;

    struct Case {
        std::string name;
        std::vector<std::vector<std::string>> segments;
        LogicalType expected_type; // derived type of "a"; TYPE_UNKNOWN: not checked
    };
    // clang-format off
    std::vector<Case> cases = {
        {"largeint", {{R"({"a": 18446744073709551615, "k": 1})", R"({"a": 18446744073709551614, "k": 2})"},
                      {R"({"a": 18446744073709551613, "k": 3})"}}, TYPE_LARGEINT},
        {"varchar_vs_bigint", {{R"({"a": "[oops", "k": 1})", R"({"a": "[1, 2]", "k": 2})",
                                R"({"a": "{\"x\": 1}", "k": 3})", R"({"a": "\"q\"", "k": 4})"},
                               {R"({"a": 5, "k": 5})"}}, TYPE_JSON},
        {"bigint_vs_largeint", {{R"({"a": -3, "k": 1})"}, {R"({"a": 18446744073709551615, "k": 2})"}}, TYPE_JSON},
        {"bigint_vs_double", {{R"({"a": 9007199254740993, "k": 1})"}, {R"({"a": 1.5, "k": 2})"}}, TYPE_JSON},
        {"null_vs_bigint", {{R"({"a": null, "k": 1})"}, {R"({"a": 7, "k": 2})"}}, TYPE_UNKNOWN},
        // Exact in DOUBLE: stays a DOUBLE sub-column through the compaction.
        {"small_bigint_vs_double", {{R"({"a": 5, "k": 1})", R"({"a": -9007199254740992, "k": 2})"},
                                    {R"({"a": 1.5, "k": 3})"}}, TYPE_DOUBLE},
    };
    // clang-format on

    for (const auto& c : cases) {
        SCOPED_TRACE(c.name);
        std::vector<std::string> expected;
        std::vector<SegmentHandle> handles;
        for (size_t k = 0; k < c.segments.size(); k++) {
            MutableColumns cols;
            for (const auto& json : c.segments[k]) {
                cols.emplace_back(normal_json(json, false));
                expected.emplace_back(json);
            }
            handles.emplace_back(write_segment(cols, /*need_flat=*/true, fmt::format("/{}_{}.data", c.name, k),
                                               /*is_compaction=*/false));
            ASSERT_TRUE(handles.back().meta->json_meta().is_flat());
        }

        // Derive the read layout the way TabletReader does for a compaction of flat inputs.
        std::vector<const ColumnReader*> readers;
        for (auto& h : handles) {
            readers.emplace_back(h.reader.get());
        }
        JsonPathDeriver deriver;
        deriver.derived(readers);
        const auto& paths = deriver.flat_paths();
        if (c.expected_type != TYPE_UNKNOWN) {
            auto it = std::find(paths.begin(), paths.end(), "a");
            ASSERT_NE(paths.end(), it) << JsonFlatPath::debug_flat_json(paths, deriver.flat_types(), true);
            EXPECT_EQ(c.expected_type, deriver.flat_types()[it - paths.begin()]);
        }

        ASSIGN_OR_ABORT(auto root, ColumnAccessPath::create(TAccessPathType::ROOT, "root", 0));
        for (size_t j = 0; j < paths.size(); j++) {
            ColumnAccessPath::insert_json_path(root.get(), deriver.flat_types()[j], paths[j]);
        }
        root->set_from_compaction(true);

        MutableColumns flat_chunks;
        for (auto& h : handles) {
            MutableColumnPtr col = JsonColumn::create();
            ASSERT_OK(read_segment(h, ReadMode::kBatch, col.get(), root.get()));
            flat_chunks.emplace_back(std::move(col));
        }

        // Write the compaction output, then read it back as whole JSON.
        _meta.reset(new ColumnMetaPB());
        MutableColumnPtr read_col = JsonColumn::create();
        ColumnWriterOptions writer_opts;
        writer_opts.need_flat = true;
        test_json(writer_opts, flat_chunks, read_col);

        if (c.expected_type == TYPE_DOUBLE) {
            // The output segment keeps the path flattened rather than moving it to the remain column.
            bool flattened = false;
            for (const auto& child : _meta->children_columns()) {
                flattened |= child.name() == "a" && child.type() == TYPE_DOUBLE;
            }
            EXPECT_TRUE(flattened) << _meta->ShortDebugString();
        }

        ASSERT_EQ(expected.size(), read_col->size());
        auto* json_col = get_json_column(read_col);
        for (size_t row = 0; row < expected.size(); row++) {
            ASSIGN_OR_ABORT(auto want, JsonValue::parse(expected[row]));
            EXPECT_EQ(0, want.compare(*json_col->get_object(row)))
                    << "row " << row << ": want " << expected[row] << ", got " << read_col->debug_item(row);
        }
    }
}
// A query that extracts a path as JSON from a VARCHAR sub-column (json_length(j->'$.a'), j->'$.a[0]') must get
// each string back as a JSON string, not parsed as JSON text.
TEST_F(FlatJsonColumnCompactTest, testReadVarcharSubColumnAsJsonKeepsStrings) {
    const bool saved_lazy = config::enable_lazy_dynamic_flat_json;
    DeferOp restore([&]() { config::enable_lazy_dynamic_flat_json = saved_lazy; });
    config::enable_lazy_dynamic_flat_json = false;

    const std::vector<std::string> strings = {"[1, 2]", "[oops", R"({"x": 1})", R"("q")", "plain"};
    MutableColumns cols;
    for (const auto& str : strings) {
        vpack::Builder builder;
        builder.openObject();
        builder.add("a", vpack::Value(str));
        builder.add("k", vpack::Value(1));
        builder.close();
        cols.emplace_back(normal_json(JsonValue(builder.slice()).to_string_uncheck(), false));
    }
    auto handle = write_segment(cols, /*need_flat=*/true, "/read_varchar_as_json.data", /*is_compaction=*/false);
    ASSERT_TRUE(handle.meta->json_meta().is_flat());

    ASSIGN_OR_ABORT(auto root, ColumnAccessPath::create(TAccessPathType::ROOT, "root", 0));
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_JSON, "a");

    for (auto mode : {ReadMode::kBatch, ReadMode::kRange, ReadMode::kByRowid}) {
        MutableColumnPtr col = JsonColumn::create();
        ASSERT_OK(read_segment(handle, mode, col.get(), root.get()));
        auto* json_col = down_cast<JsonColumn*>(col.get());
        ASSERT_TRUE(json_col->is_flat_json());
        const auto& a = json_col->get_flat_field("a");
        ASSERT_EQ(strings.size(), a->size());
        const auto* a_json =
                down_cast<const JsonColumn*>(down_cast<const NullableColumn*>(a.get())->data_column().get());
        for (size_t row = 0; row < strings.size(); row++) {
            ASSERT_FALSE(a->is_null(row)) << "mode=" << static_cast<int>(mode) << " row " << row;
            EXPECT_EQ(0, JsonValue::from_string(strings[row]).compare(*a_json->get_object(row)))
                    << "mode=" << static_cast<int>(mode) << " row " << row << ": "
                    << a_json->get_object(row)->to_string_uncheck();
        }
    }
}
// A compaction of flat and whole-JSON inputs reads the whole-JSON ones into the flat inputs' layout typed JSON
// (TabletReader::init_compaction_column_paths), so it streams; every value survives, and the value stats of the
// JSON sub-columns let the next compaction type the paths by their values.
TEST_F(FlatJsonColumnCompactTest, testMixedInputsStreamExactValuesAndRefineNextCompaction) {
    config::enable_json_flat_complex_type = false;
    config::json_flat_sparsity_factor = 0.3;
    const int64_t saved_mem_limit = config::compaction_memory_limit_per_worker;
    DeferOp restore([&]() { config::compaction_memory_limit_per_worker = saved_mem_limit; });

    // A flat segment written by a load, and a whole-JSON one written before flat JSON was enabled. The whole-JSON
    // rows put other types at the flat paths, repeat keys and carry keys outside the layout.
    const std::vector<std::string> flat_rows = {R"({"a": 1, "k": 1, "s": "x"})", R"({"a": 2, "k": 2, "s": "y"})"};
    const std::vector<std::string> plain_rows = {
            R"({"a": 3, "a": 4, "k": 3, "s": "z"})",
            R"({"a": "str", "extra": {"q": 1}, "k": 4, "s": 5})",
            R"({"k": 5})",
            R"({"a": null, "k": 6, "s": [1, 2]})",
            R"({"a": 18446744073709551615, "k": 7, "s": "w"})",
    };
    const std::set<size_t> repeated_rows = {2};
    std::vector<std::string> expected = flat_rows;
    expected.insert(expected.end(), plain_rows.begin(), plain_rows.end());

    auto check = [&](const SegmentHandle& h) {
        MutableColumnPtr col = JsonColumn::create();
        ASSERT_OK(read_segment(h, ReadMode::kBatch, col.get()));
        ASSERT_EQ(expected.size(), col->size());
        auto* json_col = get_json_column(col);
        for (size_t row = 0; row < expected.size(); row++) {
            ASSIGN_OR_ABORT(auto want, JsonValue::parse(expected[row]));
            if (repeated_rows.contains(row)) {
                EXPECT_EQ(want.to_string_uncheck(), json_col->get_object(row)->to_string_uncheck()) << "row " << row;
            } else {
                EXPECT_EQ(0, want.compare(*json_col->get_object(row)))
                        << "row " << row << ": want " << expected[row] << ", got " << col->debug_item(row);
            }
        }
    };
    auto read_with_layout = [&](std::vector<SegmentHandle*> inputs, const std::vector<std::string>& paths,
                                const std::vector<LogicalType>& types, MutableColumns* chunks) {
        ASSIGN_OR_ABORT(auto root, ColumnAccessPath::create(TAccessPathType::ROOT, "root", 0));
        for (size_t j = 0; j < paths.size(); j++) {
            ColumnAccessPath::insert_json_path(root.get(), types[j], paths[j]);
        }
        root->set_from_compaction(true);
        for (auto* h : inputs) {
            MutableColumnPtr col = JsonColumn::create();
            ASSERT_OK(read_segment(*h, ReadMode::kBatch, col.get(), root.get()));
            auto* json_col = get_json_column(col);
            ASSERT_TRUE(json_col->is_flat_json());
            ASSERT_EQ(paths, json_col->flat_column_paths());
            chunks->emplace_back(std::move(col));
        }
    };

    MutableColumns flat_cols;
    for (const auto& json : flat_rows) {
        flat_cols.emplace_back(normal_json(json, false));
    }
    auto flat = write_segment(flat_cols, /*need_flat=*/true, "/mixed_flat.data", /*is_compaction=*/false);
    ASSERT_TRUE(flat.meta->json_meta().is_flat());
    MutableColumns plain_cols;
    for (const auto& json : plain_rows) {
        plain_cols.emplace_back(normal_json(json, false));
    }
    auto plain = write_segment(plain_cols, /*need_flat=*/false, "/mixed_plain.data", /*is_compaction=*/false);
    ASSERT_FALSE(plain.meta->json_meta().is_flat());

    // The layout TabletReader derives for mixed inputs: the flat inputs' paths, typed JSON.
    JsonPathDeriver deriver;
    deriver.derived(std::vector<const ColumnReader*>{flat.reader.get()});
    const std::vector<std::string> paths = deriver.flat_paths();
    ASSERT_EQ((std::vector<std::string>{"a", "k", "s"}), paths);
    std::vector<LogicalType> types(paths.size(), TYPE_JSON);

    MutableColumns chunks;
    read_with_layout({&flat, &plain}, paths, types, &chunks);

    // Written as it arrives, not buffered.
    config::compaction_memory_limit_per_worker = 8;
    const int64_t streamed_before = FlatJsonMetrics::instance()->flat_json_compaction_streaming_total.value();
    auto out = write_segment(chunks, /*need_flat=*/true, "/mixed_out.data");
    EXPECT_EQ(streamed_before + 1, FlatJsonMetrics::instance()->flat_json_compaction_streaming_total.value());
    ASSERT_TRUE(out.meta->json_meta().is_flat());
    size_t with_stats = 0;
    for (const auto& child : out.meta->children_columns()) {
        if (child.type() == TYPE_JSON && child.name() != "remain") {
            EXPECT_TRUE(child.json_meta().has_value_stats()) << child.name();
            with_stats += child.json_meta().has_value_stats();
        }
    }
    EXPECT_EQ(3, with_stats);
    check(out);

    // The next compaction types the paths by the values the stats describe: "k" holds only integers.
    JsonPathDeriver next;
    next.derived(std::vector<const ColumnReader*>{out.reader.get()});
    auto k = std::find(next.flat_paths().begin(), next.flat_paths().end(), "k");
    ASSERT_NE(next.flat_paths().end(), k) << JsonFlatPath::debug_flat_json(next.flat_paths(), next.flat_types(), true);
    EXPECT_EQ(TYPE_BIGINT, next.flat_types()[k - next.flat_paths().begin()]);
    auto a = std::find(next.flat_paths().begin(), next.flat_paths().end(), "a");
    if (a != next.flat_paths().end()) {
        EXPECT_EQ(TYPE_JSON, next.flat_types()[a - next.flat_paths().begin()]);
    }

    MutableColumns next_chunks;
    read_with_layout({&out}, next.flat_paths(), next.flat_types(), &next_chunks);
    config::compaction_memory_limit_per_worker = saved_mem_limit;
    auto refined = write_segment(next_chunks, /*need_flat=*/true, "/mixed_refined.data");
    bool k_bigint = false;
    for (const auto& child : refined.meta->children_columns()) {
        k_bigint |= child.name() == "k" && child.type() == TYPE_BIGINT;
    }
    EXPECT_TRUE(k_bigint) << refined.meta->ShortDebugString();
    check(refined);
}

// The buffer threshold counts the memory the buffered chunks hold, not only their serialized JSON: small values in
// JSON-typed sub-columns cost far more as JsonValues than their bytes, and buffering stopped too late.
TEST_F(FlatJsonColumnCompactTest, testStreamingThresholdCountsJsonValueMemory) {
    const int64_t saved_mem_limit = config::compaction_memory_limit_per_worker;
    DeferOp restore([&]() { config::compaction_memory_limit_per_worker = saved_mem_limit; });

    // Flat chunks with one JSON-typed path holding one-byte values.
    constexpr size_t kRows = 4096;
    auto make_chunk = [&]() {
        auto data = JsonColumn::create();
        auto nulls = NullColumn::create();
        for (size_t i = 0; i < kRows; i++) {
            JsonValue jv = JsonValue::from_int(static_cast<int64_t>(i % 10));
            data->append(&jv);
            nulls->append(0);
        }
        auto json = JsonColumn::create();
        MutableColumns fields;
        fields.emplace_back(NullableColumn::create(std::move(data), std::move(nulls)));
        json->set_flat_columns({"a"}, {TYPE_JSON}, std::move(fields));
        return json;
    };
    auto probe = make_chunk();
    const size_t bytes = static_cast<const Column&>(*probe).byte_size();
    const size_t memory = probe->memory_usage();
    ASSERT_LT(bytes * 4, memory);

    // A threshold between the two: reached by the memory of two chunks, not by their bytes.
    config::compaction_memory_limit_per_worker = static_cast<int64_t>(memory * 3 / 2 * 8);
    MutableColumns chunks;
    for (int i = 0; i < 3; i++) {
        chunks.emplace_back(make_chunk());
    }
    const int64_t streamed_before = FlatJsonMetrics::instance()->flat_json_compaction_streaming_total.value();
    auto out = write_segment(chunks, /*need_flat=*/true, "/threshold_out.data");
    EXPECT_EQ(streamed_before + 1, FlatJsonMetrics::instance()->flat_json_compaction_streaming_total.value());
    ASSERT_TRUE(out.meta->json_meta().is_flat());
    MutableColumnPtr col = JsonColumn::create();
    ASSERT_OK(read_segment(out, ReadMode::kBatch, col.get()));
    ASSERT_EQ(3 * kRows, col->size());
    EXPECT_EQ(R"({"a": 7})", col->debug_item(7));
}

// A path that only some inputs hold as a sub-column stays a sub-column of a compaction output when enough rows hold
// it: typed as before when the other inputs cannot hold it (no remain), JSON when they may hold it in their remain.
// It used to go to the remain, where no later compaction derived from metadata could find it again.
TEST_F(FlatJsonColumnCompactTest, testCompactionKeepsPathOnlySomeInputsFlatten) {
    config::enable_json_flat_complex_type = false;
    config::json_flat_sparsity_factor = 0.3;
    const int64_t saved_mem_limit = config::compaction_memory_limit_per_worker;
    const bool saved_partial = config::enable_compaction_flat_json_partial_paths;
    DeferOp restore([&]() {
        config::compaction_memory_limit_per_worker = saved_mem_limit;
        config::enable_compaction_flat_json_partial_paths = saved_partial;
    });
    constexpr int64_t kRows = 1000;
    struct Case {
        std::string name;
        std::function<std::string(int64_t)> first;  // documents of the first input
        std::function<std::string(int64_t)> second; // documents of the second input
        bool partial_paths;
        std::string path;
        LogicalType expected; // TYPE_UNKNOWN: the path is not a sub-column of the output
    };
    std::vector<Case> cases = {
            {"key the first input lacks", [](int64_t g) { return fmt::format(R"({{"id":{}}})", g); },
             [](int64_t g) { return fmt::format(R"({{"id":{},"k":{}}})", g, g * 7); }, true, "k", TYPE_BIGINT},
            {"key the first input keeps in its remain",
             [](int64_t g) {
                 return g % 10 == 0 ? fmt::format(R"({{"id":{},"k":"s{}"}})", g, g) : fmt::format(R"({{"id":{}}})", g);
             },
             [](int64_t g) { return fmt::format(R"({{"id":{},"k":{}}})", g, g * 7); }, true, "k", TYPE_JSON},
            {"prefix held by the other input", [](int64_t g) { return fmt::format(R"({{"id":{},"a":{}}})", g, g); },
             [](int64_t g) { return fmt::format(R"({{"id":{},"a":{{"b":{}}}}})", g, g); }, true, "a.b", TYPE_UNKNOWN},
            {"partial paths off", [](int64_t g) { return fmt::format(R"({{"id":{}}})", g); },
             [](int64_t g) { return fmt::format(R"({{"id":{},"k":{}}})", g, g * 7); }, false, "k", TYPE_UNKNOWN},
    };
    for (const auto& c : cases) {
        SCOPED_TRACE(c.name);
        config::enable_compaction_flat_json_partial_paths = c.partial_paths;
        config::compaction_memory_limit_per_worker = saved_mem_limit;
        std::vector<std::string> expected;
        auto load = [&](const std::function<std::string(int64_t)>& doc, int64_t from, const std::string& fname) {
            MutableColumns cols;
            auto json = JsonColumn::create();
            for (int64_t g = from; g < from + kRows; g++) {
                expected.emplace_back(doc(g));
                ASSIGN_OR_ABORT(auto jv, JsonValue::parse(expected.back()));
                json->append(&jv);
            }
            cols.emplace_back(std::move(json));
            return write_segment(cols, true, fname, false);
        };
        auto first = load(c.first, 0, "/partial_first.data");
        auto second = load(c.second, kRows, "/partial_second.data");
        ASSERT_TRUE(first.meta->json_meta().is_flat());
        ASSERT_TRUE(second.meta->json_meta().is_flat());

        JsonPathDeriver deriver;
        deriver.derived(std::vector<const ColumnReader*>{first.reader.get(), second.reader.get()});
        const auto& paths = deriver.flat_paths();
        auto it = std::find(paths.begin(), paths.end(), c.path);
        if (c.expected == TYPE_UNKNOWN) {
            EXPECT_EQ(paths.end(), it) << JsonFlatPath::debug_flat_json(paths, deriver.flat_types(), true);
        } else {
            ASSERT_NE(paths.end(), it) << JsonFlatPath::debug_flat_json(paths, deriver.flat_types(), true);
            EXPECT_EQ(c.expected, deriver.flat_types()[it - paths.begin()]);
        }

        ASSIGN_OR_ABORT(auto root, ColumnAccessPath::create(TAccessPathType::ROOT, "root", 0));
        for (size_t j = 0; j < paths.size(); j++) {
            ColumnAccessPath::insert_json_path(root.get(), deriver.flat_types()[j], paths[j]);
        }
        root->set_from_compaction(true);
        MutableColumns chunks;
        for (auto* h : {&first, &second}) {
            MutableColumnPtr col = JsonColumn::create();
            ASSERT_OK(read_segment(*h, ReadMode::kBatch, col.get(), root.get()));
            chunks.emplace_back(std::move(col));
        }
        config::compaction_memory_limit_per_worker = 8; // stream with the layout read
        auto out = write_segment(chunks, true, "/partial_out.data");
        bool sub_column = false;
        for (const auto& child : out.meta->children_columns()) {
            sub_column |= child.name() == c.path;
        }
        EXPECT_EQ(c.expected != TYPE_UNKNOWN, sub_column) << out.meta->ShortDebugString();

        MutableColumnPtr col = JsonColumn::create();
        ASSERT_OK(read_segment(out, ReadMode::kBatch, col.get()));
        ASSERT_EQ(expected.size(), col->size());
        auto* json_col = get_json_column(col);
        for (size_t row = 0; row < expected.size(); row++) {
            ASSIGN_OR_ABORT(auto want, JsonValue::parse(expected[row]));
            EXPECT_EQ(0, want.compare(*json_col->get_object(row)))
                    << "row " << row << ": want " << expected[row] << ", got " << col->debug_item(row);
        }
    }
}

// The buffer budget is shared by the JSON columns a segment writer writes together, so N columns buffer N x T at most.
TEST_F(FlatJsonColumnCompactTest, testStreamingThresholdIsSharedByTheJsonColumns) {
    const int64_t saved_mem_limit = config::compaction_memory_limit_per_worker;
    DeferOp restore([&]() { config::compaction_memory_limit_per_worker = saved_mem_limit; });
    constexpr size_t kRows = 4096;
    auto make_chunk = [&]() {
        auto data = JsonColumn::create();
        auto nulls = NullColumn::create();
        for (size_t i = 0; i < kRows; i++) {
            JsonValue jv = JsonValue::from_int(static_cast<int64_t>(i));
            data->append(&jv);
            nulls->append(0);
        }
        auto json = JsonColumn::create();
        MutableColumns fields;
        fields.emplace_back(NullableColumn::create(std::move(data), std::move(nulls)));
        json->set_flat_columns({"a"}, {TYPE_JSON}, std::move(fields));
        return json;
    };
    const size_t memory = make_chunk()->memory_usage();
    // Three chunks stay under the budget of one column and exceed half of it.
    config::compaction_memory_limit_per_worker = static_cast<int64_t>(memory * 7 / 2 * 8);
    for (size_t json_columns : {1, 2}) {
        MutableColumns chunks;
        for (int i = 0; i < 3; i++) {
            chunks.emplace_back(make_chunk());
        }
        const int64_t streamed_before = FlatJsonMetrics::instance()->flat_json_compaction_streaming_total.value();
        auto out = write_segment(chunks, true, fmt::format("/shared_budget_{}.data", json_columns), true, false,
                                 json_columns);
        EXPECT_EQ(streamed_before + (json_columns == 2 ? 1 : 0),
                  FlatJsonMetrics::instance()->flat_json_compaction_streaming_total.value())
                << json_columns << " JSON columns";
        MutableColumnPtr col = JsonColumn::create();
        ASSERT_OK(read_segment(out, ReadMode::kBatch, col.get()));
        ASSERT_EQ(3 * kRows, col->size());
        EXPECT_EQ(R"({"a": 7})", col->debug_item(7));
    }
}

// A flat input holding "a" as a sub-column and whole-JSON rows holding an object at "a" cannot both be read into a
// layout with "a.b" (HyperJsonTransformer maps whole sub-columns): the data-derived layout leaves "a" to the remain.
TEST_F(FlatJsonColumnCompactTest, testDataDerivedLayoutLeavesPrefixConflictToRemain) {
    config::enable_json_flat_complex_type = false;
    config::json_flat_sparsity_factor = 0.3;
    std::vector<std::string> expected;
    std::vector<std::string> flat_docs;
    for (int i = 0; i < 10; i++) {
        flat_docs.emplace_back(fmt::format(R"({{"a": {}, "k": {}}})", i, i));
    }
    expected.insert(expected.end(), flat_docs.begin(), flat_docs.end());
    MutableColumns chunks;
    chunks.emplace_back(more_flat_json(flat_docs, false));
    ASSERT_EQ((std::vector<std::string>{"a", "k"}), get_json_column(chunks.back())->flat_column_paths());
    for (int i = 10; i < 40; i++) {
        expected.emplace_back(fmt::format(R"({{"a": {{"b": {}}}, "k": {}}})", i, i));
        chunks.emplace_back(normal_json(expected.back(), false));
    }
    auto out = write_segment(chunks, true, "/prefix_conflict_out.data");
    for (const auto& child : out.meta->children_columns()) {
        EXPECT_NE("a", child.name());
        EXPECT_NE("a.b", child.name());
    }
    MutableColumnPtr col = JsonColumn::create();
    ASSERT_OK(read_segment(out, ReadMode::kBatch, col.get()));
    ASSERT_EQ(expected.size(), col->size());
    auto* json_col = get_json_column(col);
    for (size_t row = 0; row < expected.size(); row++) {
        ASSIGN_OR_ABORT(auto want, JsonValue::parse(expected[row]));
        EXPECT_EQ(0, want.compare(*json_col->get_object(row)))
                << "row " << row << ": want " << expected[row] << ", got " << col->debug_item(row);
    }
}

// Value stats come from segment metadata; type bits that are not a value of the type lattice (another writer, or a
// damaged footer) are read as JSON instead of failing the derivation.
TEST_F(FlatJsonColumnCompactTest, testValueStatsWithUnknownTypeBitsReadAsJson) {
    config::enable_json_flat_complex_type = false;
    const int64_t saved_mem_limit = config::compaction_memory_limit_per_worker;
    DeferOp restore([&]() { config::compaction_memory_limit_per_worker = saved_mem_limit; });
    config::compaction_memory_limit_per_worker = 8;
    MutableColumns chunks;
    // A flat chunk whose "a" is JSON-typed, as a mixed compaction writes it.
    auto data = JsonColumn::create();
    auto nulls = NullColumn::create();
    for (int i = 0; i < 8; i++) {
        JsonValue jv = JsonValue::from_int(i);
        data->append(&jv);
        nulls->append(0);
    }
    auto json = JsonColumn::create();
    MutableColumns fields;
    fields.emplace_back(NullableColumn::create(std::move(data), std::move(nulls)));
    json->set_flat_columns({"a"}, {TYPE_JSON}, std::move(fields));
    chunks.emplace_back(std::move(json));
    auto out = write_segment(chunks, true, "/bad_stats.data");
    ASSERT_EQ(1, out.meta->children_columns_size());
    ASSERT_TRUE(out.meta->children_columns(0).json_meta().has_value_stats());
    const auto* stats = (*out.reader->sub_readers())[0]->json_value_stats();
    ASSERT_NE(nullptr, stats);
    const_cast<JsonValueStatsPB*>(stats)->set_json_type(5);
    JsonPathDeriver deriver;
    deriver.derived(std::vector<const ColumnReader*>{out.reader.get()});
    auto it = std::find(deriver.flat_paths().begin(), deriver.flat_paths().end(), "a");
    if (it != deriver.flat_paths().end()) {
        EXPECT_EQ(TYPE_JSON, deriver.flat_types()[it - deriver.flat_paths().begin()]);
    }
}

// Without one flat layout to stream with, a segment outgrowing the buffer is written as whole JSON from then on.
TEST_F(FlatJsonColumnCompactTest, testCompactionWritesWholeJsonPastBufferWithoutFlatLayout) {
    const int64_t saved_mem_limit = config::compaction_memory_limit_per_worker;
    DeferOp restore([&]() { config::compaction_memory_limit_per_worker = saved_mem_limit; });
    config::compaction_memory_limit_per_worker = 8;

    const std::vector<std::string> rows = {R"({"a": 1, "b": "x"})", R"({"a": 2, "a": 3})", R"({"c": [1]})",
                                           R"({"a": 4, "b": "y"})"};
    MutableColumns chunks;
    chunks.emplace_back(normal_json(rows[0], true));
    chunks.emplace_back(normal_json(rows[1], true));
    chunks.emplace_back(normal_json("NULL", true));
    chunks.emplace_back(flat_json(rows[2], true));
    chunks.emplace_back(more_flat_json({rows[3]}, true));

    const int64_t fallback_before = FlatJsonMetrics::instance()->flat_json_compaction_plain_fallback_total.value();
    auto out = write_segment(chunks, /*need_flat=*/true, "/plain_fallback_out.data");
    EXPECT_EQ(fallback_before + 1, FlatJsonMetrics::instance()->flat_json_compaction_plain_fallback_total.value());
    EXPECT_FALSE(out.meta->json_meta().is_flat());
    EXPECT_EQ(0, out.meta->children_columns_size());

    MutableColumnPtr col = NullableColumn::create(JsonColumn::create(), NullColumn::create());
    ASSERT_OK(read_segment(out, ReadMode::kBatch, col.get()));
    ASSERT_EQ(5, col->size());
    EXPECT_EQ(R"({"a": 1, "b": "x"})", col->debug_item(0));
    EXPECT_EQ(R"({"a": 2, "a": 3})", col->debug_item(1));
    EXPECT_EQ("NULL", col->debug_item(2));
    EXPECT_EQ(R"({"c": [1]})", col->debug_item(3));
    EXPECT_EQ(R"({"a": 4, "b": "y"})", col->debug_item(4));
}

// A compaction can flatten the paths below a key that another input keeps in its remain (partial paths): the paths of
// one input's objects become sub-columns, and the other input's values of the key stay in the remain, which a
// streaming compaction writes as the reader gives it. get_json_int(c, '$.q') must read those values from the remain.
TEST_F(FlatJsonColumnCompactTest, testReadKeyWithPathsBelowAndValuesInRemain) {
    const int64_t saved_mem_limit = config::compaction_memory_limit_per_worker;
    DeferOp restore([&]() { config::compaction_memory_limit_per_worker = saved_mem_limit; });
    // Threshold limit/8 = 1 byte: streaming starts with the first chunk and keeps the layout of the chunks.
    config::compaction_memory_limit_per_worker = 8;

    // The layout the compaction reader gives every chunk: q.6 and q.7, the paths of an input whose q held objects,
    // and the remain, which keeps the q of an input whose q held numbers.
    const std::vector<std::string> paths = {"q.6", "q.7"};
    const std::vector<LogicalType> types = {TYPE_JSON, TYPE_JSON};
    auto read_layout = [&](const std::vector<std::string>& rows) -> MutableColumnPtr {
        auto source = JsonColumn::create();
        for (const auto& row : rows) {
            ASSIGN_OR_ABORT(auto jv, JsonValue::parse(row));
            source->append(&jv);
        }
        JsonFlattener flattener(paths, types, true);
        flattener.flatten(source.get());
        auto json_col = JsonColumn::create();
        json_col->set_flat_columns(paths, types, flattener.mutable_result());
        return json_col;
    };
    MutableColumns jsons;
    jsons.emplace_back(read_layout({R"({"id": 1, "q": {"6": 15893, "7": 22485}})", R"({"id": 2, "q": {"6": 50}})"}));
    jsons.emplace_back(read_layout({R"({"id": 3, "q": 0})", R"({"id": 4, "q": 7})"}));

    auto handle = write_segment(jsons, /*need_flat=*/true, "/key_with_paths_below_and_values_in_remain.data");
    ASSERT_TRUE(handle.meta->json_meta().is_flat());
    ASSERT_TRUE(handle.meta->json_meta().has_remain());
    ASSERT_EQ(3, handle.meta->children_columns_size());
    EXPECT_EQ("q.6", handle.meta->children_columns(0).name());
    EXPECT_EQ("q.7", handle.meta->children_columns(1).name());
    EXPECT_EQ("remain", handle.meta->children_columns(2).name());

    ASSIGN_OR_ABORT(auto root, ColumnAccessPath::create(TAccessPathType::FIELD, "root", 0));
    ColumnAccessPath::insert_json_path(root.get(), LogicalType::TYPE_BIGINT, "q");
    for (auto mode : {ReadMode::kBatch, ReadMode::kRange, ReadMode::kByRowid}) {
        MutableColumnPtr col = JsonColumn::create();
        ASSERT_OK(read_segment(handle, mode, col.get(), root.get()));
        ASSERT_EQ(4, col->size()) << "mode=" << static_cast<int>(mode);
        EXPECT_EQ("{q: NULL}", col->debug_item(0)) << "mode=" << static_cast<int>(mode);
        EXPECT_EQ("{q: NULL}", col->debug_item(1)) << "mode=" << static_cast<int>(mode);
        EXPECT_EQ("{q: 0}", col->debug_item(2)) << "mode=" << static_cast<int>(mode);
        EXPECT_EQ("{q: 7}", col->debug_item(3)) << "mode=" << static_cast<int>(mode);
    }
}

TEST_F(FlatJsonColumnCompactTest, testCompactFallsBackWhenSubfieldExceedsStringLimit) {
    // A subfield longer than config::olap_string_max_length is survivable at load time --
    // FlatJsonColumnWriter::finish() catches the failure and writes the column as plain JSON -- but
    // compaction propagated the error instead, so every later compaction of that tablet failed
    // forever on data the load path had already accepted.
    //
    // The oversized value sits in the LAST source column deliberately. The earlier columns are
    // flattened and written before the failure, so a fallback added without also moving the source
    // release out of the flatten loop would re-write only what was left and silently drop their rows.
    int32_t old_limit = config::olap_string_max_length;
    config::olap_string_max_length = 64;
    DeferOp reset_limit([&]() { config::olap_string_max_length = old_limit; });

    std::string oversized(200, 'x');
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
            normal_json(R"({"a": 1, "s": "s1"})", false),
            normal_json(R"({"a": 2, "s": "s2"})", false),
            normal_json(fmt::format(R"({{"a": 3, "s": "{}"}})", oversized), false),
    });
    // clang-format on

    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, jsons, read_col);

    // Fell back to plain JSON rather than failing the compaction.
    EXPECT_FALSE(_meta->json_meta().is_flat());
    EXPECT_EQ(0, _meta->children_columns_size());
    auto* read_json = get_json_column(read_col);
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(0, read_json->flat_column_paths().size());
    // Every row survives, including the two written before the failure.
    EXPECT_EQ(3, read_json->size());
    EXPECT_EQ(R"({"a": 1, "s": "s1"})", read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 2, "s": "s2"})", read_col->debug_item(1));
    EXPECT_EQ(fmt::format(R"({{"a": 3, "s": "{}"}})", oversized), read_col->debug_item(2));
}

TEST_F(FlatJsonColumnCompactTest, testCompactFallsBackWhenFlatSubfieldExceedsStringLimit) {
    // Same defect reached from already-flat input, which is what a real tablet looks like once flat
    // json has been on for a while: compaction re-derives the paths and re-flattens, so it walks
    // straight back into the length check that the original load had sidestepped.
    int32_t old_limit = config::olap_string_max_length;
    config::olap_string_max_length = 64;
    DeferOp reset_limit([&]() { config::olap_string_max_length = old_limit; });

    std::string oversized(200, 'y');
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
            flat_json(R"({"a": 1, "s": "s1"})", false),
            flat_json(R"({"a": 2, "s": "s2"})", false),
            flat_json(fmt::format(R"({{"a": 3, "s": "{}"}})", oversized), false),
    });
    // clang-format on

    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, jsons, read_col);

    EXPECT_FALSE(_meta->json_meta().is_flat());
    auto* read_json = get_json_column(read_col);
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(3, read_json->size());
    EXPECT_EQ(R"({"a": 1, "s": "s1"})", read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 2, "s": "s2"})", read_col->debug_item(1));
}

TEST_F(FlatJsonColumnCompactTest, testCompactFallsBackWhenFirstColumnExceedsStringLimit) {
    // The mirror of the two tests above: here the very first source column is the one that fails, so
    // no sub-writer has received anything yet when the fallback runs. It has to produce the same
    // plain-JSON column either way -- the fallback cannot assume it is cleaning up after a partial
    // write, nor that there was one.
    int32_t old_limit = config::olap_string_max_length;
    config::olap_string_max_length = 64;
    DeferOp reset_limit([&]() { config::olap_string_max_length = old_limit; });

    std::string oversized(200, 'z');
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
            normal_json(fmt::format(R"({{"a": 1, "s": "{}"}})", oversized), false),
            normal_json(R"({"a": 2, "s": "s2"})", false),
            normal_json(R"({"a": 3, "s": "s3"})", false),
    });
    // clang-format on

    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, jsons, read_col);

    EXPECT_FALSE(_meta->json_meta().is_flat());
    EXPECT_EQ(0, _meta->children_columns_size());
    auto* read_json = get_json_column(read_col);
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(3, read_json->size());
    EXPECT_EQ(R"({"a": 2, "s": "s2"})", read_col->debug_item(1));
    EXPECT_EQ(R"({"a": 3, "s": "s3"})", read_col->debug_item(2));
}

TEST_F(FlatJsonColumnCompactTest, testNullableCompactFallsBackWhenSubfieldExceedsStringLimit) {
    // _flatten_columns() prepends a reconstructed null column to _flat_columns for nullable columns,
    // so the fallback has to unwind one more piece of state than in the non-nullable case. The NULL
    // row must survive as NULL rather than as an empty or defaulted document.
    int32_t old_limit = config::olap_string_max_length;
    config::olap_string_max_length = 64;
    DeferOp reset_limit([&]() { config::olap_string_max_length = old_limit; });

    std::string oversized(200, 'n');
    // One NULL in five rows, not one in three: JsonPathDeriver::check_null_factor rejects the whole
    // column once nulls exceed config::json_flat_null_factor (0.3), which would abandon flattening
    // before it ever reached the length check and leave this test asserting nothing.
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
            normal_json(R"({"a": 1, "s": "s1"})", true),
            normal_json(R"(NULL)", true),
            normal_json(R"({"a": 3, "s": "s3"})", true),
            normal_json(R"({"a": 4, "s": "s4"})", true),
            normal_json(fmt::format(R"({{"a": 5, "s": "{}"}})", oversized), true),
    });
    // clang-format on

    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, jsons, read_col);

    EXPECT_FALSE(_meta->json_meta().is_flat());
    EXPECT_EQ(5, read_col->size());
    EXPECT_FALSE(read_col->is_null(0));
    EXPECT_TRUE(read_col->is_null(1));
    EXPECT_FALSE(read_col->is_null(2));
    EXPECT_EQ(R"({"a": 1, "s": "s1"})", read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 3, "s": "s3"})", read_col->debug_item(2));
    EXPECT_EQ(R"({"a": 4, "s": "s4"})", read_col->debug_item(3));
}

TEST_F(FlatJsonColumnCompactTest, testMixedFlatAndPlainCompactFallsBack) {
    // What a real tablet looks like once flat json has been on for a while and one load fell back:
    // some input segments are flat, some are plain. The two take different routes through
    // _flatten_columns() -- JsonFlattener vs HyperJsonTransformer -- and both have to end up in the
    // same plain-JSON output when the write fails.
    int32_t old_limit = config::olap_string_max_length;
    config::olap_string_max_length = 64;
    DeferOp reset_limit([&]() { config::olap_string_max_length = old_limit; });

    std::string oversized(200, 'm');
    // clang-format off
    MutableColumns jsons = to_mutable_columns({
            flat_json(R"({"a": 1, "s": "s1"})", false),
            normal_json(R"({"a": 2, "s": "s2"})", false),
            flat_json(R"({"a": 3, "s": "s3"})", false),
            normal_json(fmt::format(R"({{"a": 4, "s": "{}"}})", oversized), false),
    });
    // clang-format on

    MutableColumnPtr read_col = jsons[1]->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, jsons, read_col);

    EXPECT_FALSE(_meta->json_meta().is_flat());
    auto* read_json = get_json_column(read_col);
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(4, read_json->size());
    EXPECT_EQ(R"({"a": 1, "s": "s1"})", read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 2, "s": "s2"})", read_col->debug_item(1));
    EXPECT_EQ(R"({"a": 3, "s": "s3"})", read_col->debug_item(2));
}

TEST_F(FlatJsonColumnCompactTest, testCompactFallsBackOnAnyWriteFailure) {
    // The string-length check is only the failure this was reported for. Drive the same fallback
    // through the flat_json_write_column_fail injection point instead, so the test says what the fix
    // actually promises: any failure to write the flat sub-columns leaves a readable plain-JSON
    // column rather than a compaction that can never succeed.
    PFailPointTriggerMode trigger_mode;
    auto* fp = starrocks::failpoint::FailPointRegistry::GetInstance()->get("flat_json_write_column_fail");
    ASSERT_NE(nullptr, fp);
    trigger_mode.set_mode(FailPointTriggerModeType::ENABLE);
    fp->setMode(trigger_mode);
    DeferOp disable_fp([&]() {
        PFailPointTriggerMode off;
        off.set_mode(FailPointTriggerModeType::DISABLE);
        fp->setMode(off);
    });

    // clang-format off
    MutableColumns jsons = to_mutable_columns({
            normal_json(R"({"a": 1, "b": 21})", false),
            normal_json(R"({"a": 2, "b": 22})", false),
            normal_json(R"({"a": 3, "b": 23})", false),
    });
    // clang-format on

    int64_t fallbacks_before = FlatJsonMetrics::instance()->flat_json_compaction_fallback_total.value();

    MutableColumnPtr read_col = jsons[0]->clone_empty();
    ColumnWriterOptions writer_opts;
    writer_opts.need_flat = true;
    test_json(writer_opts, jsons, read_col);

    // The fallback is otherwise invisible -- the compaction succeeds and the column just quietly
    // stops being flat -- so the counter is the only thing an operator can see.
    EXPECT_EQ(fallbacks_before + 1, FlatJsonMetrics::instance()->flat_json_compaction_fallback_total.value());
    EXPECT_FALSE(_meta->json_meta().is_flat());
    EXPECT_EQ(0, _meta->children_columns_size());
    auto* read_json = get_json_column(read_col);
    EXPECT_FALSE(read_json->is_flat_json());
    EXPECT_EQ(3, read_json->size());
    EXPECT_EQ(R"({"a": 1, "b": 21})", read_col->debug_item(0));
    EXPECT_EQ(R"({"a": 2, "b": 22})", read_col->debug_item(1));
    EXPECT_EQ(R"({"a": 3, "b": 23})", read_col->debug_item(2));
}

TEST_F(FlatJsonColumnCompactTest, testCompactDoesNotFallbackOnMemoryPressure) {
    for (const Status& injected : {Status::MemoryAllocFailed("page compression"), Status::MemoryLimitExceeded("oom")}) {
        auto fs = std::make_shared<MemoryFileSystem>();
        ASSERT_TRUE(fs->create_dir(TEST_DIR).ok());
        TabletColumn json_tablet_column = create_with_default_value<TYPE_JSON>("");
        ASSIGN_OR_ABORT(auto wfile, fs->new_writable_file(TEST_DIR + "/test_flat_json_compact_mem_err.data"));

        _meta.reset(new ColumnMetaPB());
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
        writer_opts.is_compaction = true;

        ASSIGN_OR_ABORT(auto writer, ColumnWriter::create(writer_opts, &json_tablet_column, wfile.get()));
        ASSERT_OK(writer->init());

        // clang-format off
        MutableColumns jsons = to_mutable_columns({
                normal_json(R"({"a": 1, "b": 21})", false),
                normal_json(R"({"a": 2, "b": 22})", false),
                normal_json(R"({"a": 3, "b": 23})", false),
        });
        // clang-format on
        for (auto& json : jsons) {
            ASSERT_OK(writer->append(*json));
        }

        auto* sync = SyncPoint::GetInstance();
        sync->SetCallBack("FlatJsonColumnWriter::_write_flat_column:inject_error",
                          [&](void* arg) { *static_cast<Status*>(arg) = injected; });
        sync->EnableProcessing();
        DeferOp clear_sync([&] {
            sync->DisableProcessing();
            sync->ClearCallBack("FlatJsonColumnWriter::_write_flat_column:inject_error");
        });

        int64_t fallbacks_before = FlatJsonMetrics::instance()->flat_json_compaction_fallback_total.value();
        Status st = writer->finish();
        EXPECT_EQ(injected.code(), st.code()) << st;
        EXPECT_EQ(fallbacks_before, FlatJsonMetrics::instance()->flat_json_compaction_fallback_total.value());
    }
}

} // namespace starrocks
