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

#include <chrono>
#include <cmath>
#include <deque>
#include <functional>
#include <future>
#include <random>
#include <thread>

#ifdef WITH_TENANN
#include <tenann/common/error.h>

#include "storage/index/vector/vector_index_file_reader.h"
#endif

#include "base/testutil/assert.h"
#include "base/testutil/sync_point.h"
#include "base/utility/defer_op.h"
#include "column/array_column.h"
#include "column/chunk.h"
#include "column/chunk_factory.h"
#include "column/column_helper.h"
#include "column/fixed_length_column.h"
#include "column/global_dict/config.h"
#include "column/global_dict/types_fwd_decl.h"
#include "column/nullable_column.h"
#include "common/config_rowset_fwd.h"
#include "common/config_vector_index_fwd.h"
#include "common/object_pool.h"
#include "compute_env/runtime_range_pruner.hpp"
#include "exec_primitive/runtime_filter/runtime_filter_probe.h"
#include "exprs/expr_context.h"
#include "exprs/expr_executor.h"
#include "exprs/expr_factory.h"
#include "fs/fs_factory.h"
#include "fs/fs_memory.h"
#include "gen_cpp/RuntimeFilter_types.h"
#include "gen_cpp/tablet_schema.pb.h"
#include "gutil/casts.h"
#include "gutil/walltime.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors.h"
#include "runtime/mem_pool.h"
#include "runtime/mem_tracker.h"
#include "runtime/runtime_filter.h"
#include "runtime/runtime_state.h"
#include "storage/chunk_helper.h"
#include "storage/column_predicate_rewriter.h"
#include "storage/del_vector.h"
#include "storage/index/index_descriptor.h"
#include "storage/index/inverted/inverted_index_common.h"
#include "storage/index/vector/tenann/del_id_filter.h"
#include "storage/index/vector/vector_index_cache.h"
#include "storage/index/vector/vector_index_file_footer.h"
#include "storage/index/vector/vector_index_reader.h"
#include "storage/index/vector/vector_index_reader_factory.h"
#include "storage/index/vector/vector_index_writer.h"
#include "storage/lake/filenames.h"
#include "storage/predicate_parser.h"
#include "storage/rowset/bitmap_index_reader.h"
#include "storage/rowset/bitmap_index_writer.h"
#include "storage/rowset/column_iterator.h"
#include "storage/rowset/segment.h"
#include "storage/rowset/segment_iterator.h"
#include "storage/rowset/segment_options.h"
#include "storage/rowset/segment_writer.h"
#include "storage/rowset/vector_index_evaluator.h"
#include "storage/storage_env.h"
#include "storage/tablet_schema.h"
#include "storage/tablet_schema_helper.h"
#include "storage_primitive/column_expr_predicate.h"
#include "storage_primitive/column_predicate.h"
#include "storage_primitive/conjunctive_predicates.h"
#include "storage_primitive/disjunctive_predicates.h"
#include "storage_primitive/predicate_tree/predicate_tree.h"
#include "storage_primitive/roaring2range.h"
#include "storage_primitive/schema_helper.h"
#include "storage_primitive/storage_stats.h"
#include "storage_primitive/vector_search_option.h"
#include "testutil/exprs_test_helper.h"
#include "testutil/global_dict_test_helper.h"
#include "types/logical_type.h"

namespace starrocks {

class VectorIndexSearchTest : public testing::Test {
public:
    VectorIndexSearchTest() = default;

protected:
    void SetUp() override {
        srand(GetCurrentTimeMicros());
        CHECK_OK(fs::remove_all(test_vector_index_dir));
        CHECK_OK(fs::create_directories(test_vector_index_dir));
        ASSIGN_OR_ABORT(_fs, FileSystemFactory::CreateSharedFromString(test_vector_index_dir));
#ifdef WITH_TENANN
        _cache_tracker = std::make_unique<MemTracker>(-1, "vector_index_search_test");
        _reader_cache = std::make_unique<VectorIndexCache>(/*capacity=*/64 * 1024 * 1024, _cache_tracker.get());
#endif
    }

    void TearDown() override {
#ifdef WITH_TENANN
        _reader_cache.reset();
        _cache_tracker.reset();
#endif
        fs::remove_all(test_vector_index_dir);
    }

    std::shared_ptr<FileSystem> _fs;
    const std::string test_vector_index_dir = "vector_search_test";
    const std::string vector_index_name = "vector_index.vi";
    const std::string empty_index_name = "empty_index.vi";

#ifdef WITH_TENANN
    std::unique_ptr<MemTracker> _cache_tracker;
    std::unique_ptr<VectorIndexCache> _reader_cache;
#endif

    std::shared_ptr<TabletIndex> prepare_tablet_index() {
        std::shared_ptr<TabletIndex> tablet_index = std::make_shared<TabletIndex>();
        TabletIndexPB index_pb;
        index_pb.set_index_id(0);
        index_pb.set_index_name("test_index");
        index_pb.set_index_type(IndexType::VECTOR);
        index_pb.add_col_unique_id(1);
        tablet_index->init_from_pb(index_pb);
        return tablet_index;
    }

    void append_test_data(VectorIndexWriter* vector_index_writer) {
        auto element = FixedLengthColumn<float>::create();
        element->append(1);
        element->append(2);
        element->append(3);
        auto null_column = NullColumn::create(element->size(), 0);
        auto nullable_column = NullableColumn::create(std::move(element), std::move(null_column));
        auto offsets = UInt32Column::create();
        offsets->append(0);
        offsets->append(3);
        for (int i = 0; i < 10; i++) {
            auto e = FixedLengthColumn<float>::create();
            e->append(i + 1.1);
            e->append(i + 2.2);
            e->append(i + 3.3);
            nullable_column->append(*e, 0, e->size());
            offsets->append((i + 2) * 3);
        }

        auto array_column = ArrayColumn::create(std::move(nullable_column), std::move(offsets));
        CHECK_OK(vector_index_writer->append(*array_column));
        ASSERT_EQ(vector_index_writer->size(), 11);
    }

    // Threshold met: a real .vi file lands at `path`.
    void write_vector_index(const std::string& path, const std::shared_ptr<TabletIndex>& tablet_index) {
        DeferOp op([&] { ASSERT_TRUE(fs::path_exist(path)); });

        std::unique_ptr<VectorIndexWriter> vector_index_writer;
        VectorIndexWriter::create(tablet_index, path, true, &vector_index_writer);
        CHECK_OK(vector_index_writer->init());

        append_test_data(vector_index_writer.get());

        uint64_t size = 0;
        CHECK_OK(vector_index_writer->finish(&size));

        ASSERT_GT(size, 0);
    }

    // Threshold not met: finish() short-circuits and no .vi file is produced.
    void write_vector_index_below_threshold(const std::string& path, const std::shared_ptr<TabletIndex>& tablet_index) {
        std::unique_ptr<VectorIndexWriter> vector_index_writer;
        VectorIndexWriter::create(tablet_index, path, true, &vector_index_writer);
        CHECK_OK(vector_index_writer->init());

        append_test_data(vector_index_writer.get());

        uint64_t size = 0;
        CHECK_OK(vector_index_writer->finish(&size));

        ASSERT_EQ(size, 0);
        ASSERT_FALSE(fs::path_exist(path));
    }
};

TEST_F(VectorIndexSearchTest, test_search_vector_index) {
    auto tablet_index = prepare_tablet_index();
    tablet_index->add_common_properties("index_type", "hnsw");
    tablet_index->add_common_properties("dim", "3");
    tablet_index->add_common_properties("is_vector_normed", "false");
    tablet_index->add_common_properties("metric_type", "l2_distance");
    // Force the writer to build the index immediately rather than wait for the
    // default (config_vector_index_default_build_threshold) row count. Without
    // this the 11 rows below would fall under the threshold and finish() would
    // short-circuit without producing a file the search test below depends on.
    tablet_index->add_common_properties("index_build_threshold", "0");
    tablet_index->add_index_properties("efconstruction", "40");
    tablet_index->add_index_properties("m", "16");
    tablet_index->add_search_properties("efsearch", "40");

    auto index_path = test_vector_index_dir + "/" + vector_index_name;
    write_vector_index(index_path, tablet_index);

#ifdef WITH_TENANN
    try {
        const auto& empty_meta = std::map<std::string, std::string>{};
        FileInfo vi_file{.path = index_path};
        VectorIndexReaderFactory factory(*_reader_cache);
        OlapReaderStatistics stats;
        ASSIGN_OR_ABORT(auto init_result, factory.create_and_init(vi_file, tablet_index, empty_meta, {.stats = stats}));
        ASSERT_EQ(VectorIndexReaderInitResult::kReady, init_result.state);
        ASSERT_NE(nullptr, init_result.reader);
        auto ann_reader = std::move(init_result.reader);

        constexpr int kTopK = 1;
        Status st;
        // tenann::AnnSearcher::AnnSearch writes into caller-owned output buffers; the
        // vectors must be sized to at least k before the call so .data() is non-null.
        std::vector<int64_t> result_ids(kTopK);
        std::vector<float> result_distances(kTopK);
        Roaring no_rows;
        DelIdFilter del_id_filter(&no_rows);
        std::vector<float> query_vector = {1.0f, 2.0f, 3.0f};
        tenann::PrimitiveSeqView query_view =
                tenann::PrimitiveSeqView{.data = reinterpret_cast<uint8_t*>(query_vector.data()),
                                         .size = static_cast<uint32_t>(3),
                                         .elem_type = tenann::PrimitiveType::kFloatType};

        st = ann_reader->search(query_view, kTopK, result_ids.data(),
                                reinterpret_cast<uint8_t*>(result_distances.data()), &del_id_filter);
        CHECK_OK(st);
        ASSERT_EQ(result_ids.size(), kTopK);
    } catch (tenann::Error& e) {
        LOG(WARNING) << e.what();
    }
#endif
}

// HNSW + sq8 quantizer: build a real quantized .vi and search it. The query path is the same as
// the non-quantized index (the quantizer is a build/meta-time property); this pins that a quantized
// HNSW index builds and is searchable. The lossy index distance it returns is what the FE refine
// path (enable_vector_index_refine) re-ranks exactly on the full-precision vectors above the scan.
TEST_F(VectorIndexSearchTest, test_search_hnsw_quantizer_sq8) {
    auto tablet_index = prepare_tablet_index();
    tablet_index->add_common_properties("index_type", "hnsw");
    tablet_index->add_common_properties("dim", "3");
    tablet_index->add_common_properties("is_vector_normed", "false");
    tablet_index->add_common_properties("metric_type", "l2_distance");
    tablet_index->add_common_properties("index_build_threshold", "0");
    tablet_index->add_index_properties("efconstruction", "40");
    tablet_index->add_index_properties("m", "16");
    tablet_index->add_index_properties("quantizer", "sq8"); // non-flat -> quantized index
    tablet_index->add_search_properties("efsearch", "40");

    auto index_path = test_vector_index_dir + "/hnsw_sq8_index.vi";
    write_vector_index(index_path, tablet_index);

#ifdef WITH_TENANN
    try {
        const auto& empty_meta = std::map<std::string, std::string>{};
        FileInfo vi_file{.path = index_path};
        VectorIndexReaderFactory factory(*_reader_cache);
        OlapReaderStatistics stats;
        ASSIGN_OR_ABORT(auto init_result, factory.create_and_init(vi_file, tablet_index, empty_meta, {.stats = stats}));
        ASSERT_EQ(VectorIndexReaderInitResult::kReady, init_result.state);
        ASSERT_NE(nullptr, init_result.reader);
        auto ann_reader = std::move(init_result.reader);

        constexpr int kTopK = 1;
        std::vector<int64_t> result_ids(kTopK);
        std::vector<float> result_distances(kTopK);
        Roaring no_rows;
        DelIdFilter del_id_filter(&no_rows);
        std::vector<float> query_vector = {1.0f, 2.0f, 3.0f};
        tenann::PrimitiveSeqView query_view =
                tenann::PrimitiveSeqView{.data = reinterpret_cast<uint8_t*>(query_vector.data()),
                                         .size = static_cast<uint32_t>(3),
                                         .elem_type = tenann::PrimitiveType::kFloatType};

        auto st = ann_reader->search(query_view, kTopK, result_ids.data(),
                                     reinterpret_cast<uint8_t*>(result_distances.data()), &del_id_filter);
        CHECK_OK(st);
        ASSERT_EQ(result_ids.size(), kTopK);
    } catch (tenann::Error& e) {
        LOG(WARNING) << e.what();
    }
#endif
}

// IVFPQ + threshold not met: VectorIndexWriter::finish() short-circuits and no .vi
// file is produced. Reader-side, VectorIndexReaderFactory::create_and_init maps the
// missing file to the segment_iterator brute-force fallback.
TEST_F(VectorIndexSearchTest, test_select_empty_mark) {
    config::config_vector_index_default_build_threshold = 100;
    auto tablet_index = prepare_tablet_index();

    tablet_index->add_common_properties("index_type", "ivfpq");
    tablet_index->add_common_properties("dim", "3");
    tablet_index->add_common_properties("is_vector_normed", "false");
    tablet_index->add_common_properties("metric_type", "l2_distance");
    // ivfpq requires these in index_properties for tenann meta validation
    // (CRITICAL_CHECK_AND_GET in get_vector_meta). The values are not
    // exercised here — the test only verifies the empty-mark path returns
    // NotSupported, but get_vector_meta() runs before that and still
    // requires these keys to be present.
    tablet_index->add_index_properties("nlist", "1");
    tablet_index->add_index_properties("nbits", "8");
    tablet_index->add_index_properties("m_ivfpq", "3");

    auto index_path = test_vector_index_dir + "/" + empty_index_name;
    write_vector_index_below_threshold(index_path, tablet_index);
}

#ifdef WITH_TENANN

// ==================== VectorIndexFileReader direct tests ====================
// VectorIndexFileReader bridges StarRocks RandomAccessFile into TenANN's
// IndexFileReader interface, enabling TenANN to read .vi files from any
// StarRocks-supported FS (S3/HDFS/OSS). The class is otherwise only
// exercised indirectly by TenANNReader::init_searcher; these tests pin
// down its behavior without spinning up an ANN index.

namespace {
constexpr std::string_view kTestPayload = "0123456789ABCDEF";
constexpr int64_t kTestPayloadSize = static_cast<int64_t>(kTestPayload.size());
constexpr std::string_view kTestFilename = "/memory_index.vi";

std::unique_ptr<VectorIndexFileReader> make_reader(std::string_view payload, std::string_view name = kTestFilename) {
    auto fs = std::make_shared<MemoryFileSystem>();
    CHECK_OK(fs->append_file(std::string(name), Slice(payload)));
    auto reader = VectorIndexFileReader::open(
            FileInfo{.path = std::string(name), .size = static_cast<int64_t>(payload.size()), .fs = std::move(fs)});
    CHECK_OK(reader.status());
    return std::move(reader).value();
}
} // namespace

TEST_F(VectorIndexSearchTest, vector_index_file_reader_basic_read_advances_position) {
    auto reader = make_reader(kTestPayload);

    char buf[8] = {};
    int64_t n = reader->Read(buf, 4);
    ASSERT_EQ(n, 4);
    EXPECT_EQ(std::string_view(buf, 4), "0123");

    // Position should have advanced; the next Read continues from offset 4.
    n = reader->Read(buf, 4);
    ASSERT_EQ(n, 4);
    EXPECT_EQ(std::string_view(buf, 4), "4567");
}

TEST_F(VectorIndexSearchTest, vector_index_file_reader_read_at_does_not_change_position) {
    auto reader = make_reader(kTestPayload);

    char buf[8] = {};
    int64_t n = reader->ReadAt(8, buf, 4);
    ASSERT_EQ(n, 4);
    EXPECT_EQ(std::string_view(buf, 4), "89AB");

    // ReadAt is independent of the streaming position cursor; a subsequent
    // Read should still start at offset 0.
    n = reader->Read(buf, 4);
    ASSERT_EQ(n, 4);
    EXPECT_EQ(std::string_view(buf, 4), "0123");
}

TEST_F(VectorIndexSearchTest, vector_index_file_reader_seek_then_read) {
    auto reader = make_reader(kTestPayload);

    reader->Seek(10);
    char buf[8] = {};
    int64_t n = reader->Read(buf, 4);
    ASSERT_EQ(n, 4);
    EXPECT_EQ(std::string_view(buf, 4), "ABCD");
}

TEST_F(VectorIndexSearchTest, vector_index_file_reader_get_size_and_filename) {
    auto reader = make_reader(kTestPayload, "/abc.vi");
    EXPECT_EQ(reader->GetSize(), kTestPayloadSize);
    EXPECT_EQ(reader->filename(), "/abc.vi");
}

TEST_F(VectorIndexSearchTest, vector_index_file_reader_read_past_eof_returns_minus_one) {
    auto reader = make_reader(kTestPayload);

    char buf[64] = {};
    // Reading more bytes than exist surfaces as -1 (Read uses read_at_fully
    // which fails when count exceeds the available bytes from the offset).
    int64_t n = reader->Read(buf, kTestPayloadSize + 4);
    EXPECT_EQ(n, -1);

    // Same expectation for ReadAt past EOF.
    int64_t m = reader->ReadAt(kTestPayloadSize - 2, buf, 8);
    EXPECT_EQ(m, -1);
}

// create_and_init must read from the local filesystem when vi_file.fs is null.
// Build a real HNSW index on local disk, pass a FileInfo without a FileSystem,
// and confirm the call reaches the local success path (returns OK, NOT NotSupported).
TEST_F(VectorIndexSearchTest, factory_create_and_init_null_fs_uses_injected_cache) {
    auto tablet_index = prepare_tablet_index();
    tablet_index->add_common_properties("index_type", "hnsw");
    tablet_index->add_common_properties("dim", "3");
    tablet_index->add_common_properties("is_vector_normed", "false");
    tablet_index->add_common_properties("metric_type", "l2_distance");
    tablet_index->add_index_properties("efconstruction", "40");
    tablet_index->add_index_properties("m", "16");
    tablet_index->add_search_properties("efsearch", "40");

    config::config_vector_index_default_build_threshold = 1;
    auto ann_path = test_vector_index_dir + "/null_fs_delegate_hnsw.vi";
    write_vector_index(ann_path, tablet_index);

    auto* saved_cache = tenann::GetGlobalIndexCache();
    tenann::SetGlobalIndexCache(nullptr);
    DeferOp restore_cache([&] { tenann::SetGlobalIndexCache(saved_cache); });

    try {
        const auto empty_query_params = std::map<std::string, std::string>{};
        FileInfo vi_file{.path = ann_path};
        VectorIndexReaderFactory factory(*_reader_cache);
        OlapReaderStatistics stats;
        ASSIGN_OR_ABORT(auto result,
                        factory.create_and_init(vi_file, tablet_index, empty_query_params, {.stats = stats}));
        EXPECT_EQ(VectorIndexReaderInitResult::kReady, result.state);
        EXPECT_NE(nullptr, result.reader);
    } catch (tenann::Error& e) {
        LOG(WARNING) << e.what();
    }
}

// Opens like the starlet filesystem: no existence check, so a missing object only fails once it is accessed.
class LazyOpenFileSystem : public MemoryFileSystem {
public:
    using MemoryFileSystem::new_random_access_file;
    StatusOr<std::unique_ptr<RandomAccessFile>> new_random_access_file(const RandomAccessFileOptions& opts,
                                                                       const std::string& path) override {
        return new_random_access_file(opts, FileInfo{.path = path});
    }
    StatusOr<std::unique_ptr<RandomAccessFile>> new_random_access_file(const RandomAccessFileOptions& opts,
                                                                       const FileInfo& info) override {
        return RandomAccessFile::from(std::make_unique<MissingObjectStream>(info.path), info.path, false,
                                      FileEncryptionInfo());
    }

private:
    class MissingObjectStream : public io::SeekableInputStream {
    public:
        explicit MissingObjectStream(std::string path) : _path(std::move(path)) {}
        StatusOr<int64_t> read(void* data, int64_t count) override { return not_found(); }
        Status seek(int64_t position) override { return not_found(); }
        StatusOr<int64_t> position() override { return 0; }
        StatusOr<int64_t> get_size() override { return not_found(); }

    private:
        Status not_found() const { return Status::NotFound(_path + " does not exist"); }
        std::string _path;
    };
};

// An async-build segment is queried before its .vi lands. On an object store the open succeeds and the
// NotFound only shows up when the size is read; the factory must fall back to brute force, not fail.
TEST_F(VectorIndexSearchTest, factory_falls_back_when_lazily_opened_vi_is_missing) {
    auto tablet_index = prepare_tablet_index();
    tablet_index->add_common_properties("index_type", "hnsw");
    tablet_index->add_common_properties("dim", "3");
    tablet_index->add_common_properties("is_vector_normed", "false");
    tablet_index->add_common_properties("metric_type", "l2_distance");
    tablet_index->add_index_properties("efconstruction", "40");
    tablet_index->add_index_properties("m", "16");

    FileInfo vi_file{.path = "/not_built_yet.vi", .fs = std::make_shared<LazyOpenFileSystem>()};
    VectorIndexReaderFactory factory(*_reader_cache);
    OlapReaderStatistics stats;
    ASSIGN_OR_ABORT(auto result, factory.create_and_init(vi_file, tablet_index, {}, {.stats = stats}));
    EXPECT_EQ(VectorIndexReaderInitResult::kFallback, result.state);
    EXPECT_EQ(nullptr, result.reader);
}

// A .vi written before the footer existed -- the same index bytes without it -- loads and returns the same rows as one
// with it, which is also what a version that predates the footer does with a .vi that has one. An empty .vi, one too
// short for an index, or one whose footer does not match its size, is incomplete: the factory falls back to brute
// force without loading it (StarRocksTest#12734).
TEST_F(VectorIndexSearchTest, factory_loads_vi_with_or_without_footer_and_skips_an_incomplete_one) {
    auto tablet_index = prepare_tablet_index();
    tablet_index->add_common_properties("index_type", "hnsw");
    tablet_index->add_common_properties("dim", "3");
    tablet_index->add_common_properties("is_vector_normed", "false");
    tablet_index->add_common_properties("metric_type", "l2_distance");
    tablet_index->add_common_properties("index_build_threshold", "0");
    tablet_index->add_index_properties("efconstruction", "40");
    tablet_index->add_index_properties("m", "16");

    const auto with_footer = test_vector_index_dir + "/with_footer.vi";
    write_vector_index(with_footer, tablet_index);
    ASSIGN_OR_ABORT(auto full_file, _fs->new_random_access_file(with_footer));
    ASSIGN_OR_ABORT(auto full_bytes, full_file->read_all());
    ASSERT_GT(full_bytes.size(), VectorIndexFileFooter::kSize);
    const size_t content_length = full_bytes.size() - VectorIndexFileFooter::kSize;
    auto write_file = [&](const std::string& path, const std::string& bytes) {
        ASSIGN_OR_ABORT(auto wf, _fs->new_writable_file(path));
        ASSERT_OK(wf->append(bytes));
        ASSERT_OK(wf->close());
    };
    const auto without_footer = test_vector_index_dir + "/without_footer.vi";
    write_file(without_footer, full_bytes.substr(0, content_length));
    // One content byte short, footer kept: the footer no longer matches the size. And an empty .vi.
    const auto incomplete = test_vector_index_dir + "/incomplete.vi";
    write_file(incomplete, full_bytes.substr(0, content_length - 1) + full_bytes.substr(content_length));
    const auto empty = test_vector_index_dir + "/empty.vi";
    write_file(empty, "");
    const auto too_short = test_vector_index_dir + "/too_short.vi";
    write_file(too_short, full_bytes.substr(0, 6));

    const bool saved_async_load = config::enable_vector_index_cache_async_load_on_miss;
    config::enable_vector_index_cache_async_load_on_miss = false;
    DeferOp restore_config([&] { config::enable_vector_index_cache_async_load_on_miss = saved_async_load; });
    VectorIndexReaderFactory factory(*_reader_cache);

    std::vector<float> query = {1.0f, 2.0f, 3.0f};
    tenann::PrimitiveSeqView query_view{.data = reinterpret_cast<uint8_t*>(query.data()),
                                        .size = 3,
                                        .elem_type = tenann::PrimitiveType::kFloatType};
    std::vector<std::vector<int64_t>> ids;
    for (const auto& path : {with_footer, without_footer}) {
        OlapReaderStatistics stats;
        ASSIGN_OR_ABORT(auto result,
                        factory.create_and_init(FileInfo{.path = path, .fs = _fs}, tablet_index, {}, {.stats = stats}));
        ASSERT_EQ(VectorIndexReaderInitResult::kReady, result.state) << path;
        ASSERT_NE(nullptr, result.reader) << path;
        std::vector<int64_t> row_ids(3);
        std::vector<float> distances(3);
        ASSERT_OK(result.reader->search(query_view, 3, row_ids.data(), reinterpret_cast<uint8_t*>(distances.data())));
        ids.push_back(row_ids);
    }
    EXPECT_EQ(ids[0], ids[1]);

    for (const auto& path : {incomplete, empty, too_short}) {
        OlapReaderStatistics stats;
        ASSIGN_OR_ABORT(auto result,
                        factory.create_and_init(FileInfo{.path = path, .fs = _fs}, tablet_index, {}, {.stats = stats}));
        EXPECT_EQ(VectorIndexReaderInitResult::kFallback, result.state) << path;
        EXPECT_EQ(nullptr, result.reader) << path;
        EXPECT_EQ(0, stats.vector_index_cache_miss_count) << "loaded an incomplete .vi: " << path;
    }
}

// probe() opens a .vi it does not find in the cache only for its size; the footer, at the end of the file, is read by
// load(), so a query that does not search the index never reads it. An incomplete .vi passes probe() and falls back in
// load() without being loaded.
TEST_F(VectorIndexSearchTest, probe_leaves_the_footer_check_to_load) {
    auto tablet_index = prepare_tablet_index();
    tablet_index->add_common_properties("index_type", "hnsw");
    tablet_index->add_common_properties("dim", "3");
    tablet_index->add_common_properties("is_vector_normed", "false");
    tablet_index->add_common_properties("metric_type", "l2_distance");
    tablet_index->add_common_properties("index_build_threshold", "0");
    tablet_index->add_index_properties("efconstruction", "40");
    tablet_index->add_index_properties("m", "16");

    const auto complete = test_vector_index_dir + "/probe_complete.vi";
    write_vector_index(complete, tablet_index);
    ASSIGN_OR_ABORT(auto full_file, _fs->new_random_access_file(complete));
    ASSIGN_OR_ABORT(auto full_bytes, full_file->read_all());
    ASSERT_GT(full_bytes.size(), VectorIndexFileFooter::kSize);
    const size_t content_length = full_bytes.size() - VectorIndexFileFooter::kSize;
    // One content byte short, footer kept: the footer no longer matches the size.
    const auto incomplete = test_vector_index_dir + "/probe_incomplete.vi";
    {
        ASSIGN_OR_ABORT(auto wf, _fs->new_writable_file(incomplete));
        ASSERT_OK(wf->append(full_bytes.substr(0, content_length - 1) + full_bytes.substr(content_length)));
        ASSERT_OK(wf->close());
    }

    const bool saved_async_load = config::enable_vector_index_cache_async_load_on_miss;
    config::enable_vector_index_cache_async_load_on_miss = false;
    DeferOp restore_config([&] { config::enable_vector_index_cache_async_load_on_miss = saved_async_load; });
    int footer_checks = 0;
    SyncPoint::GetInstance()->SetCallBack("VectorIndexReaderFactory::check_vector_index_file",
                                          [&](void*) { ++footer_checks; });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp clear_sync_point([] {
        SyncPoint::GetInstance()->ClearCallBack("VectorIndexReaderFactory::check_vector_index_file");
        SyncPoint::GetInstance()->DisableProcessing();
    });
    VectorIndexReaderFactory factory(*_reader_cache);

    for (const auto& [path, usable] : {std::pair{complete, true}, std::pair{incomplete, false}}) {
        footer_checks = 0;
        OlapReaderStatistics stats;
        ASSIGN_OR_ABORT(auto probed,
                        factory.probe(FileInfo{.path = path, .fs = _fs}, tablet_index, {}, {.stats = stats}));
        ASSERT_TRUE(probed.pending.has_value()) << path;
        EXPECT_EQ(0, footer_checks) << "probe() read the footer: " << path;

        ASSIGN_OR_ABORT(auto loaded, factory.load(std::move(*probed.pending), stats));
        EXPECT_EQ(1, footer_checks) << path;
        if (usable) {
            EXPECT_EQ(VectorIndexReaderInitResult::kReady, loaded.state);
            EXPECT_NE(nullptr, loaded.reader);
            EXPECT_EQ(1, stats.vector_index_cache_miss_count);
        } else {
            EXPECT_EQ(VectorIndexReaderInitResult::kFallback, loaded.state);
            EXPECT_EQ(nullptr, loaded.reader);
            EXPECT_EQ(0, stats.vector_index_cache_miss_count) << "loaded an incomplete .vi";
        }
    }
}

TEST_F(VectorIndexSearchTest, reports_index_load_timing_and_query_cache_hit_miss) {
    auto tablet_index = prepare_tablet_index();
    tablet_index->add_common_properties("index_type", "hnsw");
    tablet_index->add_common_properties("dim", "3");
    tablet_index->add_common_properties("is_vector_normed", "false");
    tablet_index->add_common_properties("metric_type", "l2_distance");
    tablet_index->add_common_properties("index_build_threshold", "0");
    tablet_index->add_index_properties("efconstruction", "40");
    tablet_index->add_index_properties("m", "16");
    tablet_index->add_search_properties("efsearch", "40");

    const auto index_path = test_vector_index_dir + "/profile_stats_hnsw.vi";
    write_vector_index(index_path, tablet_index);
    const auto empty_query_params = std::map<std::string, std::string>{};

    MemTracker cache_tracker(-1, "vector_index_profile_test");
    VectorIndexCache cache(/*capacity=*/64 * 1024 * 1024, &cache_tracker);
    VectorIndexReaderFactory factory(cache);
    const bool saved_async_load = config::enable_vector_index_cache_async_load_on_miss;
    config::enable_vector_index_cache_async_load_on_miss = false;
    DeferOp restore_config([&] { config::enable_vector_index_cache_async_load_on_miss = saved_async_load; });

    OlapReaderStatistics cold_stats;
    FileInfo cold_vi_file{.path = index_path, .fs = _fs};
    ASSIGN_OR_ABORT(auto cold_result, factory.create_and_init(cold_vi_file, tablet_index, empty_query_params,
                                                              VectorIndexReaderInitOptions{.stats = cold_stats}));
    ASSERT_EQ(VectorIndexReaderInitResult::kReady, cold_result.state);
    ASSERT_NE(nullptr, cold_result.reader);
    EXPECT_EQ(0, cold_stats.vector_index_cache_hit_count);
    EXPECT_EQ(1, cold_stats.vector_index_cache_miss_count);
    EXPECT_GT(cold_stats.vector_index_cache_lookup_ns, 0);
    EXPECT_GT(cold_stats.vector_index_file_open_ns, 0);
    EXPECT_GT(cold_stats.vector_index_read_file_ns, 0);
    EXPECT_GT(cold_stats.vector_index_init_index_ns, 0);
    EXPECT_GT(cold_stats.vector_index_searcher_init_ns, 0);

    OlapReaderStatistics warm_stats;
    FileInfo warm_vi_file{.path = index_path, .fs = _fs};
    ASSIGN_OR_ABORT(auto warm_result, factory.create_and_init(warm_vi_file, tablet_index, empty_query_params,
                                                              VectorIndexReaderInitOptions{.stats = warm_stats}));
    ASSERT_EQ(VectorIndexReaderInitResult::kReady, warm_result.state);
    ASSERT_NE(nullptr, warm_result.reader);
    EXPECT_EQ(1, warm_stats.vector_index_cache_hit_count);
    EXPECT_EQ(0, warm_stats.vector_index_cache_miss_count);
    EXPECT_GT(warm_stats.vector_index_cache_lookup_ns, 0);
    EXPECT_EQ(0, warm_stats.vector_index_file_open_ns);
    EXPECT_EQ(0, warm_stats.vector_index_read_file_ns);
    EXPECT_EQ(0, warm_stats.vector_index_init_index_ns);
    EXPECT_GT(warm_stats.vector_index_searcher_init_ns, 0);
}

TEST_F(VectorIndexSearchTest, async_cache_miss_falls_back_then_next_reader_uses_loaded_index) {
    auto tablet_index = prepare_tablet_index();
    tablet_index->add_common_properties("index_type", "hnsw");
    tablet_index->add_common_properties("dim", "3");
    tablet_index->add_common_properties("is_vector_normed", "false");
    tablet_index->add_common_properties("metric_type", "l2_distance");
    tablet_index->add_common_properties("index_build_threshold", "0");
    tablet_index->add_index_properties("efconstruction", "40");
    tablet_index->add_index_properties("m", "16");
    tablet_index->add_search_properties("efsearch", "40");

    const auto index_path = test_vector_index_dir + "/async_cache_miss_hnsw.vi";
    write_vector_index(index_path, tablet_index);
    const auto empty_query_params = std::map<std::string, std::string>{};

    MemTracker cache_tracker(-1, "vector_index_async_query_test");
    VectorIndexCache cache(/*capacity=*/64 * 1024 * 1024, &cache_tracker);
    ASSERT_OK(cache.init_async_load_pool(/*num_threads=*/1, /*max_queue_size=*/4096));

    VectorIndexReaderFactory factory(cache);
    const bool saved_async_load = config::enable_vector_index_cache_async_load_on_miss;
    config::enable_vector_index_cache_async_load_on_miss = true;
    DeferOp restore_config([&] { config::enable_vector_index_cache_async_load_on_miss = saved_async_load; });

    OlapReaderStatistics cold_stats;
    FileInfo cold_vi_file{.path = index_path, .fs = _fs};
    ASSIGN_OR_ABORT(auto cold_result, factory.create_and_init(cold_vi_file, tablet_index, empty_query_params,
                                                              VectorIndexReaderInitOptions{.stats = cold_stats}));
    EXPECT_EQ(VectorIndexReaderInitResult::kFallback, cold_result.state);
    EXPECT_EQ(nullptr, cold_result.reader);
    EXPECT_EQ(0, cold_stats.vector_index_cache_hit_count);
    EXPECT_EQ(1, cold_stats.vector_index_cache_miss_count);

    bool cache_ready = false;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (std::chrono::steady_clock::now() < deadline) {
        auto probe = cache.ProbeForQuery(tenann::CacheKey(index_path));
        if (probe.state == VectorIndexCacheProbeState::kReady) {
            cache_ready = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    ASSERT_TRUE(cache_ready) << "background vector index load did not publish READY";

    OlapReaderStatistics warm_stats;
    FileInfo warm_vi_file{.path = index_path, .fs = _fs};
    ASSIGN_OR_ABORT(auto warm_result, factory.create_and_init(warm_vi_file, tablet_index, empty_query_params,
                                                              VectorIndexReaderInitOptions{.stats = warm_stats}));
    EXPECT_EQ(VectorIndexReaderInitResult::kReady, warm_result.state);
    EXPECT_NE(nullptr, warm_result.reader);
    EXPECT_EQ(1, warm_stats.vector_index_cache_hit_count);
    EXPECT_EQ(0, warm_stats.vector_index_cache_miss_count);
    EXPECT_EQ(0, warm_stats.vector_index_file_open_ns);
}

TEST_F(VectorIndexSearchTest, async_ineligible_queries_load_index_synchronously) {
    auto tablet_index = prepare_tablet_index();
    tablet_index->add_common_properties("index_type", "hnsw");
    tablet_index->add_common_properties("dim", "3");
    tablet_index->add_common_properties("is_vector_normed", "false");
    tablet_index->add_common_properties("metric_type", "l2_distance");
    tablet_index->add_common_properties("index_build_threshold", "0");
    tablet_index->add_index_properties("efconstruction", "40");
    tablet_index->add_index_properties("m", "16");
    tablet_index->add_search_properties("efsearch", "40");

    const auto index_path = test_vector_index_dir + "/async_ineligible_hnsw.vi";
    write_vector_index(index_path, tablet_index);
    const auto empty_query_params = std::map<std::string, std::string>{};

    const bool saved_async_load = config::enable_vector_index_cache_async_load_on_miss;
    config::enable_vector_index_cache_async_load_on_miss = true;
    DeferOp restore_config([&] { config::enable_vector_index_cache_async_load_on_miss = saved_async_load; });

    auto verify_sync_load = [&](size_t capacity, bool refine_distance) {
        MemTracker cache_tracker(-1, "vector_index_async_ineligible_test");
        VectorIndexCache cache(capacity, &cache_tracker);
        ASSERT_OK(cache.init_async_load_pool(/*num_threads=*/1, /*max_queue_size=*/4096));
        VectorIndexReaderFactory factory(cache);

        OlapReaderStatistics stats;
        FileInfo vi_file{.path = index_path, .fs = _fs};
        ASSIGN_OR_ABORT(auto result,
                        factory.create_and_init(
                                vi_file, tablet_index, empty_query_params,
                                VectorIndexReaderInitOptions{.refine_distance = refine_distance, .stats = stats}));
        EXPECT_EQ(VectorIndexReaderInitResult::kReady, result.state);
        EXPECT_NE(nullptr, result.reader);
        EXPECT_EQ(1, stats.vector_index_cache_miss_count);
        EXPECT_EQ(VectorIndexCacheProbeState::kReady, cache.ProbeForQuery(tenann::CacheKey(index_path)).state);
    };

    verify_sync_load(/*capacity=*/0, /*refine_distance=*/false);
    verify_sync_load(/*capacity=*/64 * 1024 * 1024, /*refine_distance=*/true);
}

#endif // WITH_TENANN

// ==================== Brute-force fallback tests ====================
// Test SegmentIterator brute-force fallback when .vi file is missing.
// This covers: _prepare_vector_index, _setup_brute_force_fallback,
// _init_ann_reader fallback path, and _compute_brute_force_distances.

class BruteForceVectorFallbackTest : public testing::Test {
protected:
    void SetUp() override {
        _fs = std::make_shared<MemoryFileSystem>();
        ASSERT_TRUE(_fs->create_dir(kSegmentDir).ok());
    }

    const std::string kSegmentDir = "/brute_force_vector_test";
    std::shared_ptr<MemoryFileSystem> _fs;

    // Build a TabletSchema with: id(BIGINT key) + vector(ARRAY<FLOAT>), no vector index.
    // Used for writing segments.
    std::shared_ptr<TabletSchema> build_write_schema() {
        TabletSchemaPB schema_pb;
        schema_pb.set_keys_type(DUP_KEYS);
        schema_pb.set_next_column_unique_id(3);

        auto* col0 = schema_pb.add_column();
        col0->set_unique_id(0);
        col0->set_name("id");
        col0->set_type("BIGINT");
        col0->set_is_key(true);
        col0->set_is_nullable(false);
        col0->set_length(8);
        col0->set_index_length(8);
        col0->set_aggregation("NONE");

        auto* col1 = schema_pb.add_column();
        col1->set_unique_id(1);
        col1->set_name("vector");
        col1->set_type("ARRAY");
        col1->set_is_key(false);
        col1->set_is_nullable(false);
        col1->set_length(24);
        col1->set_aggregation("NONE");
        auto* child = col1->add_children_columns();
        child->set_unique_id(2);
        child->set_name("element");
        child->set_type("FLOAT");
        child->set_is_key(false);
        child->set_is_nullable(true);
        child->set_length(4);
        child->set_aggregation("NONE");

        return TabletSchema::create(schema_pb);
    }

    // Build a TabletSchema identical to write_schema but WITH vector index.
    // Used for reading — simulates the real table schema that has a vector index.
    std::shared_ptr<TabletSchema> build_read_schema_with_vector_index() {
        TabletSchemaPB schema_pb;
        schema_pb.set_keys_type(DUP_KEYS);
        schema_pb.set_next_column_unique_id(3);

        auto* col0 = schema_pb.add_column();
        col0->set_unique_id(0);
        col0->set_name("id");
        col0->set_type("BIGINT");
        col0->set_is_key(true);
        col0->set_is_nullable(false);
        col0->set_length(8);
        col0->set_index_length(8);
        col0->set_aggregation("NONE");

        auto* col1 = schema_pb.add_column();
        col1->set_unique_id(1);
        col1->set_name("vector");
        col1->set_type("ARRAY");
        col1->set_is_key(false);
        col1->set_is_nullable(false);
        col1->set_length(24);
        col1->set_aggregation("NONE");
        auto* child = col1->add_children_columns();
        child->set_unique_id(2);
        child->set_name("element");
        child->set_type("FLOAT");
        child->set_is_key(false);
        child->set_is_nullable(true);
        child->set_length(4);
        child->set_aggregation("NONE");

        auto* idx = schema_pb.add_table_indices();
        idx->set_index_id(100);
        idx->set_index_name("vector_index");
        idx->set_index_type(IndexType::VECTOR);
        idx->add_col_unique_id(1);
        std::string props =
                R"({"common_properties":{"index_type":"hnsw","dim":"3","metric_type":"l2_distance","is_vector_normed":"false"},"index_properties":{"efconstruction":"40","m":"16"},"search_properties":{"efsearch":"40"}})";
        idx->set_index_properties(props);

        return TabletSchema::create(schema_pb);
    }

    // Write a segment WITHOUT vector index. The .vi file won't exist.
    StatusOr<std::shared_ptr<Segment>> write_segment(const std::vector<int64_t>& ids,
                                                     const std::vector<std::vector<float>>& vectors,
                                                     std::shared_ptr<TabletSchema> read_schema = nullptr) {
        auto write_schema = build_write_schema();
        std::string file_name = kSegmentDir + "/test_segment.dat";
        ASSIGN_OR_RETURN(auto wfile, _fs->new_writable_file(file_name));

        SegmentWriterOptions opts;
        opts.num_rows_per_block = 100;
        SegmentWriter writer(std::move(wfile), 0, write_schema, opts);

        auto chunk = ChunkFactory::new_chunk(ChunkHelper::convert_schema(write_schema), ids.size());
        for (auto id : ids) {
            chunk->columns()[0]->as_mutable_ptr()->append_datum(Datum(id));
        }
        for (const auto& vec : vectors) {
            DatumArray arr;
            for (float v : vec) {
                arr.emplace_back(Datum(v));
            }
            chunk->columns()[1]->as_mutable_ptr()->append_datum(Datum(arr));
        }

        RETURN_IF_ERROR(writer.init());
        RETURN_IF_ERROR(writer.append_chunk(*chunk));
        uint64_t seg_size = 0, index_size = 0, footer_pos = 0;
        RETURN_IF_ERROR(writer.finalize(&seg_size, &index_size, &footer_pos));

        // Open with the supplied read schema (or the default vector-index schema) so
        // _setup_brute_force_fallback sees the metric_type the test wants to exercise.
        if (read_schema == nullptr) {
            read_schema = build_read_schema_with_vector_index();
        }
        return Segment::open(_fs, FileInfo{file_name}, 0, read_schema);
    }
};

// Test: segment written without a .vi file, SegmentIterator with use_vector_index=true.
//
// This exercises the runtime-NotFound branch of the fallback: the segment footer's
// vector_index_storage_type is unset (the writer in OSS only sets STANDALONE when
// a .vi was produced and never explicitly emits NONE), so Segment::skip_vector_index()
// is false and _prepare_vector_index is a no-op. Instead, _init_ann_reader tries to
// open the .vi file via VectorIndexReaderFactory::create_and_init, gets a fallback
// result at runtime, and routes through _setup_brute_force_fallback. The footer-hint
// short-circuit in _prepare_vector_index is intentionally untested here — covering
// it would require a writer that emits VECTOR_INDEX_STORAGE_NONE in the footer.
TEST_F(BruteForceVectorFallbackTest, test_brute_force_l2_distance_fallback) {
    std::vector<int64_t> ids = {1, 2, 3};
    std::vector<std::vector<float>> vectors = {
            {1.0f, 2.0f, 3.0f},
            {4.0f, 5.0f, 6.0f},
            {0.0f, 0.0f, 0.0f},
    };
    ASSIGN_OR_ABORT(auto segment, write_segment(ids, vectors));
    // Confirm we are exercising the runtime-NotFound path, not the footer-hint
    // path — without this, a future writer change that emits NONE in the footer
    // would silently switch which fallback branch this test covers.
    ASSERT_FALSE(segment->skip_vector_index());

    auto schema = build_read_schema_with_vector_index();

    // Set up SegmentReadOptions with vector search enabled
    OlapReaderStatistics stats;
    SegmentReadOptions seg_opts;
    seg_opts.fs = _fs;
    seg_opts.stats = &stats;
    seg_opts.tablet_schema = schema;

    auto vector_search_opt = std::make_shared<VectorSearchOption>();
    vector_search_opt->use_vector_index = true;
    vector_search_opt->query_vector = {1.0f, 1.0f, 1.0f};
    vector_search_opt->k = 3;
    vector_search_opt->k_factor = 1.0;
    vector_search_opt->vector_distance_column_name = "__vector_approx_l2_distance";
    // vector_column_id will be set to num_columns (virtual column), matching the FE rewrite behavior
    vector_search_opt->vector_column_id = schema->num_columns();
    vector_search_opt->vector_slot_id = 100; // arbitrary slot id
    vector_search_opt->refine_distance = false;
    vector_search_opt->vector_range = -1.0;
    vector_search_opt->result_order = 0;
    vector_search_opt->pq_refine_factor = 1.0;

    seg_opts.use_vector_index = true;
    seg_opts.vector_search_option = vector_search_opt;

    // Build read schema: only the id column (vector column pruned by FE, as in real scenario)
    Schema read_schema;
    auto id_field = std::make_shared<Field>(0, "id", get_type_info(TYPE_BIGINT), false);
    id_field->set_uid(0);
    read_schema.append(id_field);

    auto chunk_iter = new_segment_iterator(segment, read_schema, seg_opts);
    ASSERT_TRUE(chunk_iter != nullptr);

    // Simulate the production caller (TabletReader / OlapChunkSource): freeze the
    // output schema BEFORE the iterator's lazy _init runs. Brute-force fallback's
    // late _schema mutation must not be expected to flow into output_schema —
    // _do_get_next sources the vector column from _dict_chunk instead of the
    // (possibly pruned) final chunk.
    ASSERT_OK(chunk_iter->init_output_schema({}));

    // The output schema includes the distance virtual column appended by brute-force path
    auto chunk = ChunkFactory::new_chunk(chunk_iter->output_schema(), 1024);
    std::vector<uint32_t> rowids;
    auto st = chunk_iter->get_next(chunk.get(), &rowids);

    // ChunkIterator::get_next contract: EOF implies empty chunk. Require OK so a
    // regression that returns EOF immediately can't make this test pass with zero
    // rows.
    ASSERT_OK(st);
    ASSERT_EQ(chunk->num_rows(), 3);

    // FE pruned the vector column, so chunk only has [id, distance].
    ASSERT_EQ(chunk->num_columns(), 2);

    // Validate the actual L2 distances for query [1, 1, 1]:
    //   Row 0 (id=1, vec=[1,2,3]): (0)^2 + (-1)^2 + (-2)^2 = 5
    //   Row 1 (id=2, vec=[4,5,6]): (-3)^2 + (-4)^2 + (-5)^2 = 50
    //   Row 2 (id=3, vec=[0,0,0]): 1 + 1 + 1 = 3
    auto dist_col = chunk->get_column_by_slot_id(vector_search_opt->vector_slot_id);
    ASSERT_NE(dist_col, nullptr);
    const auto* distances = down_cast<const FloatColumn*>(dist_col.get());
    ASSERT_EQ(distances->size(), 3);
    EXPECT_FLOAT_EQ(distances->get_data()[0], 5.0f);
    EXPECT_FLOAT_EQ(distances->get_data()[1], 50.0f);
    EXPECT_FLOAT_EQ(distances->get_data()[2], 3.0f);

    chunk_iter->close();
}

// Test: same missing-.vi segment as above, but refine_distance = true. The refine path recomputes
// the exact distance from the full-precision vectors ABOVE the scan, so the segment iterator must
// NOT set up the brute-force fallback. Contrast with test_brute_force_l2_distance_fallback (same
// setup, refine_distance = false), which appends a [id, distance] output: here no distance column
// is synthesized -- the iterator returns the raw read-schema rows for the upper layer to refine.
TEST_F(BruteForceVectorFallbackTest, test_refine_distance_missing_vi_skips_brute_fallback) {
    std::vector<int64_t> ids = {1, 2, 3};
    std::vector<std::vector<float>> vectors = {
            {1.0f, 2.0f, 3.0f},
            {4.0f, 5.0f, 6.0f},
            {0.0f, 0.0f, 0.0f},
    };
    ASSIGN_OR_ABORT(auto segment, write_segment(ids, vectors));
    ASSERT_FALSE(segment->skip_vector_index());

    auto schema = build_read_schema_with_vector_index();

    OlapReaderStatistics stats;
    SegmentReadOptions seg_opts;
    seg_opts.fs = _fs;
    seg_opts.stats = &stats;
    seg_opts.tablet_schema = schema;

    auto vector_search_opt = std::make_shared<VectorSearchOption>();
    vector_search_opt->use_vector_index = true;
    vector_search_opt->query_vector = {1.0f, 1.0f, 1.0f};
    vector_search_opt->k = 3;
    vector_search_opt->k_factor = 1.0;
    vector_search_opt->vector_distance_column_name = "__vector_approx_l2_distance";
    vector_search_opt->vector_column_id = schema->num_columns();
    vector_search_opt->vector_slot_id = 100;
    vector_search_opt->refine_distance = true; // refine path: no BE-produced distance column
    vector_search_opt->vector_range = -1.0;
    vector_search_opt->result_order = 0;
    vector_search_opt->pq_refine_factor = 1.0;

    seg_opts.use_vector_index = true;
    seg_opts.vector_search_option = vector_search_opt;

    // Read only the id column. On the trust path the brute fallback would still append a distance
    // column; on the refine path it must not, so the output stays exactly the read schema.
    Schema read_schema;
    auto id_field = std::make_shared<Field>(0, "id", get_type_info(TYPE_BIGINT), false);
    id_field->set_uid(0);
    read_schema.append(id_field);

    auto chunk_iter = new_segment_iterator(segment, read_schema, seg_opts);
    ASSERT_TRUE(chunk_iter != nullptr);
    ASSERT_OK(chunk_iter->init_output_schema({}));

    auto chunk = ChunkFactory::new_chunk(chunk_iter->output_schema(), 1024);
    std::vector<uint32_t> rowids;
    auto st = chunk_iter->get_next(chunk.get(), &rowids);
    ASSERT_OK(st);
    ASSERT_EQ(chunk->num_rows(), 3);

    // No brute-force fallback was set up, so no distance column was appended: output is id only,
    // and the distance slot is absent (the refine path produces no BE-side distance column).
    ASSERT_EQ(chunk->num_columns(), 1);
    ASSERT_FALSE(chunk->is_slot_exist(vector_search_opt->vector_slot_id));

    chunk_iter->close();
}

// Test: when vector column is already in read schema (not pruned),
// _setup_brute_force_fallback should find it without adding a duplicate.
TEST_F(BruteForceVectorFallbackTest, test_brute_force_vector_column_not_pruned) {
    std::vector<int64_t> ids = {1, 2};
    std::vector<std::vector<float>> vectors = {
            {1.0f, 0.0f, 0.0f},
            {0.0f, 1.0f, 0.0f},
    };
    ASSIGN_OR_ABORT(auto segment, write_segment(ids, vectors));

    auto schema = build_read_schema_with_vector_index();

    OlapReaderStatistics stats;
    SegmentReadOptions seg_opts;
    seg_opts.fs = _fs;
    seg_opts.stats = &stats;
    seg_opts.tablet_schema = schema;

    auto vector_search_opt = std::make_shared<VectorSearchOption>();
    vector_search_opt->use_vector_index = true;
    vector_search_opt->query_vector = {1.0f, 0.0f, 0.0f};
    vector_search_opt->k = 2;
    vector_search_opt->k_factor = 1.0;
    vector_search_opt->vector_distance_column_name = "__vector_approx_l2_distance";
    vector_search_opt->vector_column_id = schema->num_columns();
    vector_search_opt->vector_slot_id = 200;
    vector_search_opt->refine_distance = false;
    vector_search_opt->vector_range = -1.0;
    vector_search_opt->result_order = 0;
    vector_search_opt->pq_refine_factor = 1.0;

    seg_opts.use_vector_index = true;
    seg_opts.vector_search_option = vector_search_opt;

    // Build read schema including both id and vector columns (not pruned)
    Schema read_schema;
    auto id_field = std::make_shared<Field>(0, "id", get_type_info(TYPE_BIGINT), false);
    id_field->set_uid(0);
    read_schema.append(id_field);

    // Add vector column to schema (simulating the case where FE doesn't prune it)
    auto vec_field = std::make_shared<Field>(StorageSchemaHelper::convert_field(1, schema->column(1)));
    read_schema.append(vec_field);

    auto chunk_iter = new_segment_iterator(segment, read_schema, seg_opts);
    ASSERT_TRUE(chunk_iter != nullptr);

    auto chunk = ChunkFactory::new_chunk(chunk_iter->output_schema(), 1024);
    std::vector<uint32_t> rowids;
    auto st = chunk_iter->get_next(chunk.get(), &rowids);

    ASSERT_OK(st);
    ASSERT_EQ(chunk->num_rows(), 2);
    // The vector column was already in read_schema, so _setup_brute_force_fallback
    // must reuse it instead of appending a duplicate. Final chunk should be exactly
    // [id, vector, distance] — three columns, with no second vector column.
    ASSERT_EQ(chunk->num_columns(), 3);

    chunk_iter->close();
}

// Test: brute-force fallback with vector_range filter.
// Rows with distance > vector_range should be filtered out.
TEST_F(BruteForceVectorFallbackTest, test_brute_force_with_vector_range_filter) {
    std::vector<int64_t> ids = {1, 2, 3, 4};
    std::vector<std::vector<float>> vectors = {
            {1.0f, 0.0f, 0.0f}, // L2 dist to query [1,1,1] = 0+1+1 = 2
            {0.0f, 0.0f, 0.0f}, // L2 dist = 1+1+1 = 3
            {1.0f, 1.0f, 1.0f}, // L2 dist = 0
            {5.0f, 5.0f, 5.0f}, // L2 dist = 16+16+16 = 48
    };
    ASSIGN_OR_ABORT(auto segment, write_segment(ids, vectors));

    auto schema = build_read_schema_with_vector_index();

    OlapReaderStatistics stats;
    SegmentReadOptions seg_opts;
    seg_opts.fs = _fs;
    seg_opts.stats = &stats;
    seg_opts.tablet_schema = schema;

    auto vector_search_opt = std::make_shared<VectorSearchOption>();
    vector_search_opt->use_vector_index = true;
    vector_search_opt->query_vector = {1.0f, 1.0f, 1.0f};
    vector_search_opt->k = 4;
    vector_search_opt->k_factor = 1.0;
    vector_search_opt->vector_distance_column_name = "__vector_approx_l2_distance";
    vector_search_opt->vector_column_id = schema->num_columns();
    vector_search_opt->vector_slot_id = 300;
    vector_search_opt->refine_distance = false;
    // Set vector_range = 3.0: only rows with L2 distance <= 3.0 should pass
    // Row 1 (dist=2): pass, Row 2 (dist=3): pass, Row 3 (dist=0): pass, Row 4 (dist=48): filtered
    vector_search_opt->vector_range = 3.0;
    vector_search_opt->result_order = 0; // 0 = ASC, 1 = DESC (L2 ASC: keep dist <= range)
    vector_search_opt->pq_refine_factor = 1.0;

    seg_opts.use_vector_index = true;
    seg_opts.vector_search_option = vector_search_opt;

    Schema read_schema;
    auto id_field = std::make_shared<Field>(0, "id", get_type_info(TYPE_BIGINT), false);
    id_field->set_uid(0);
    read_schema.append(id_field);

    auto chunk_iter = new_segment_iterator(segment, read_schema, seg_opts);
    ASSERT_TRUE(chunk_iter != nullptr);

    auto chunk = ChunkFactory::new_chunk(chunk_iter->output_schema(), 1024);
    std::vector<uint32_t> rowids;
    auto st = chunk_iter->get_next(chunk.get(), &rowids);

    ASSERT_OK(st);
    // Vectors are appended in input order. With vector_range = 3.0 and
    // ascending result_order, the brute-force fallback keeps rows whose
    // L2 distance from query [1,1,1] is <= 3.0:
    //   Row 0 (id=1, vec=[1,0,0]): dist = 0+1+1 = 2  -> keep
    //   Row 1 (id=2, vec=[0,0,0]): dist = 1+1+1 = 3  -> keep
    //   Row 2 (id=3, vec=[1,1,1]): dist = 0          -> keep
    //   Row 3 (id=4, vec=[5,5,5]): dist = 16+16+16=48 -> filter out
    // The fallback only filters in place; it does not re-sort, so the
    // surviving rows stay in input order.
    ASSERT_EQ(chunk->num_rows(), 3);
    auto id_col = chunk->get_column_by_index(0);
    const auto* ids_out = down_cast<const Int64Column*>(id_col.get());
    ASSERT_EQ(ids_out->size(), 3);
    EXPECT_EQ(ids_out->get_data()[0], 1);
    EXPECT_EQ(ids_out->get_data()[1], 2);
    EXPECT_EQ(ids_out->get_data()[2], 3);

    chunk_iter->close();
}

namespace {
// Build a read-time TabletSchema with a vector index whose metric_type is the
// argument. Mirrors BruteForceVectorFallbackTest::build_read_schema_with_vector_index
// but lets the caller swap the metric to exercise the cosine / l2 / unsupported
// branches in _setup_brute_force_fallback.
std::shared_ptr<TabletSchema> build_read_schema_with_metric(const std::string& metric) {
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(DUP_KEYS);
    schema_pb.set_next_column_unique_id(3);

    auto* col0 = schema_pb.add_column();
    col0->set_unique_id(0);
    col0->set_name("id");
    col0->set_type("BIGINT");
    col0->set_is_key(true);
    col0->set_is_nullable(false);
    col0->set_length(8);
    col0->set_index_length(8);
    col0->set_aggregation("NONE");

    auto* col1 = schema_pb.add_column();
    col1->set_unique_id(1);
    col1->set_name("vector");
    col1->set_type("ARRAY");
    col1->set_is_key(false);
    col1->set_is_nullable(false);
    col1->set_length(24);
    col1->set_aggregation("NONE");
    auto* child = col1->add_children_columns();
    child->set_unique_id(2);
    child->set_name("element");
    child->set_type("FLOAT");
    child->set_is_key(false);
    child->set_is_nullable(true);
    child->set_length(4);
    child->set_aggregation("NONE");

    auto* idx = schema_pb.add_table_indices();
    idx->set_index_id(100);
    idx->set_index_name("vector_index");
    idx->set_index_type(IndexType::VECTOR);
    idx->add_col_unique_id(1);
    std::string props =
            R"({"common_properties":{"index_type":"hnsw","dim":"3","metric_type":")" + metric +
            R"(","is_vector_normed":"false"},"index_properties":{"efconstruction":"40","m":"16"},"search_properties":{"efsearch":"40"}})";
    idx->set_index_properties(props);
    return TabletSchema::create(schema_pb);
}

VectorSearchOptionPtr make_vector_search_opt(int slot_id, int num_columns, const std::vector<float>& query) {
    auto opt = std::make_shared<VectorSearchOption>();
    opt->use_vector_index = true;
    opt->query_vector = query;
    opt->k = 10;
    opt->k_factor = 1.0;
    opt->vector_distance_column_name = "__vector_approx_l2_distance";
    opt->vector_column_id = num_columns;
    opt->vector_slot_id = slot_id;
    opt->refine_distance = false;
    opt->vector_range = -1.0;
    opt->result_order = 0;
    opt->pq_refine_factor = 1.0;
    return opt;
}
} // namespace

// Cosine similarity path covers metric resolution in _setup_brute_force_fallback and the cosine
// branch of _compute_brute_force_distances (query_norm precompute + per-row dot/norm_v).
TEST_F(BruteForceVectorFallbackTest, test_brute_force_cosine_similarity) {
    std::vector<int64_t> ids = {1, 2, 3};
    std::vector<std::vector<float>> vectors = {
            {1.0f, 0.0f, 0.0f},
            {0.0f, 1.0f, 0.0f},
            {1.0f, 1.0f, 1.0f},
    };
    auto schema = build_read_schema_with_metric("cosine_similarity");
    ASSIGN_OR_ABORT(auto segment, write_segment(ids, vectors, schema));
    OlapReaderStatistics stats;
    SegmentReadOptions seg_opts;
    seg_opts.fs = _fs;
    seg_opts.stats = &stats;
    seg_opts.tablet_schema = schema;
    auto opt = make_vector_search_opt(/*slot_id=*/100, schema->num_columns(), {1.0f, 0.0f, 0.0f});
    seg_opts.use_vector_index = true;
    seg_opts.vector_search_option = opt;

    Schema read_schema;
    auto id_field = std::make_shared<Field>(0, "id", get_type_info(TYPE_BIGINT), false);
    id_field->set_uid(0);
    read_schema.append(id_field);

    auto chunk_iter = new_segment_iterator(segment, read_schema, seg_opts);
    ASSERT_OK(chunk_iter->init_output_schema({}));
    auto chunk = ChunkFactory::new_chunk(chunk_iter->output_schema(), 1024);
    std::vector<uint32_t> rowids;
    ASSERT_OK(chunk_iter->get_next(chunk.get(), &rowids));
    ASSERT_EQ(chunk->num_rows(), 3);

    // Query [1, 0, 0] (norm = 1):
    //   Row 0 [1,0,0]: dot = 1, |v| = 1, cosine = 1.0
    //   Row 1 [0,1,0]: dot = 0, |v| = 1, cosine = 0.0
    //   Row 2 [1,1,1]: dot = 1, |v| = sqrt(3), cosine = 1/sqrt(3)
    auto dist_col = chunk->get_column_by_slot_id(opt->vector_slot_id);
    ASSERT_NE(dist_col, nullptr);
    const auto* distances = down_cast<const FloatColumn*>(dist_col.get());
    ASSERT_EQ(distances->size(), 3);
    EXPECT_FLOAT_EQ(distances->get_data()[0], 1.0f);
    EXPECT_FLOAT_EQ(distances->get_data()[1], 0.0f);
    EXPECT_NEAR(distances->get_data()[2], 1.0f / std::sqrt(3.0f), 1e-6);

    chunk_iter->close();
}

TEST_F(BruteForceVectorFallbackTest, test_brute_force_inner_product) {
    std::vector<int64_t> ids = {1, 2, 3};
    std::vector<std::vector<float>> vectors = {
            {10.0f, 0.0f, 0.0f},
            {1.0f, 1.0f, 0.0f},
            {-1.0f, 0.0f, 0.0f},
    };
    auto schema = build_read_schema_with_metric("inner_product");
    ASSIGN_OR_ABORT(auto segment, write_segment(ids, vectors, schema));
    OlapReaderStatistics stats;
    SegmentReadOptions seg_opts;
    seg_opts.fs = _fs;
    seg_opts.stats = &stats;
    seg_opts.tablet_schema = schema;
    auto opt = make_vector_search_opt(/*slot_id=*/100, schema->num_columns(), {2.0f, 0.0f, 0.0f});
    opt->vector_distance_column_name = "__vector_approx_inner_product";
    opt->result_order = 1;
    opt->vector_range = -1.0;
    opt->has_vector_range = true;
    seg_opts.use_vector_index = true;
    seg_opts.vector_search_option = opt;

    Schema read_schema;
    auto id_field = std::make_shared<Field>(0, "id", get_type_info(TYPE_BIGINT), false);
    id_field->set_uid(0);
    read_schema.append(id_field);

    auto chunk_iter = new_segment_iterator(segment, read_schema, seg_opts);
    ASSERT_OK(chunk_iter->init_output_schema({}));
    auto chunk = ChunkFactory::new_chunk(chunk_iter->output_schema(), 1024);
    std::vector<uint32_t> rowids;
    ASSERT_OK(chunk_iter->get_next(chunk.get(), &rowids));
    ASSERT_EQ(chunk->num_rows(), 2);

    auto scores = chunk->get_column_by_slot_id(opt->vector_slot_id);
    ASSERT_NE(scores, nullptr);
    const auto* values = down_cast<const FloatColumn*>(scores.get());
    ASSERT_EQ(values->size(), 2);
    EXPECT_FLOAT_EQ(values->get_data()[0], 20.0f);
    EXPECT_FLOAT_EQ(values->get_data()[1], 2.0f);

    chunk_iter->close();
}

// Dim mismatch covers the LOG_EVERY_N warning + truncated calc_dim path in
// _compute_brute_force_distances, plus the early-return when the array has zero
// elements (offsets[i+1] == offsets[i] -> calc_dim = 0 -> distance == 0).
TEST_F(BruteForceVectorFallbackTest, test_brute_force_dim_mismatch_truncates) {
    std::vector<int64_t> ids = {1, 2};
    std::vector<std::vector<float>> vectors = {
            {1.0f, 1.0f},             // dim 2, query is dim 3 -> truncate to 2
            {1.0f, 1.0f, 1.0f, 1.0f}, // dim 4, truncate to 3
    };
    ASSIGN_OR_ABORT(auto segment, write_segment(ids, vectors));

    auto schema = build_read_schema_with_vector_index();
    OlapReaderStatistics stats;
    SegmentReadOptions seg_opts;
    seg_opts.fs = _fs;
    seg_opts.stats = &stats;
    seg_opts.tablet_schema = schema;
    auto opt = make_vector_search_opt(/*slot_id=*/100, schema->num_columns(), {1.0f, 1.0f, 1.0f});
    seg_opts.use_vector_index = true;
    seg_opts.vector_search_option = opt;

    Schema read_schema;
    auto id_field = std::make_shared<Field>(0, "id", get_type_info(TYPE_BIGINT), false);
    id_field->set_uid(0);
    read_schema.append(id_field);

    auto chunk_iter = new_segment_iterator(segment, read_schema, seg_opts);
    ASSERT_OK(chunk_iter->init_output_schema({}));
    auto chunk = ChunkFactory::new_chunk(chunk_iter->output_schema(), 1024);
    std::vector<uint32_t> rowids;
    ASSERT_OK(chunk_iter->get_next(chunk.get(), &rowids));
    ASSERT_EQ(chunk->num_rows(), 2);

    // Row 0: dim=2 vs query=3 -> calc_dim=2 -> dist = (1-1)^2 + (1-1)^2 = 0
    // Row 1: dim=4 vs query=3 -> calc_dim=3 -> dist = (1-1)^2 + (1-1)^2 + (1-1)^2 = 0
    auto dist_col = chunk->get_column_by_slot_id(opt->vector_slot_id);
    ASSERT_NE(dist_col, nullptr);
    const auto* distances = down_cast<const FloatColumn*>(dist_col.get());
    ASSERT_EQ(distances->size(), 2);
    EXPECT_FLOAT_EQ(distances->get_data()[0], 0.0f);
    EXPECT_FLOAT_EQ(distances->get_data()[1], 0.0f);
    chunk_iter->close();
}

// Production-shape test for the defensive ladder in _compute_brute_force_distances:
// FE plan pruned v from the read schema (lazy-mat HNSW + SELECT id), and .vi is
// missing, so _setup_brute_force_fallback re-adds v to BE's _schema; v lives in
// _dict_chunk only, not in the output chunk. The lookup must take the _dict_chunk
// branch and never return InternalError.
TEST_F(BruteForceVectorFallbackTest, test_brute_force_with_lazy_mat_pruned_embedding) {
    std::vector<int64_t> ids = {1, 2, 3};
    std::vector<std::vector<float>> vectors = {
            {0.0f, 0.0f, 0.0f}, // dist to [1,1,1] = 3
            {1.0f, 1.0f, 1.0f}, // dist to [1,1,1] = 0
            {2.0f, 2.0f, 2.0f}, // dist to [1,1,1] = 3
    };
    ASSIGN_OR_ABORT(auto segment, write_segment(ids, vectors));

    // Confirm the segment has a real .vi expectation (footer does NOT skip_vector_index);
    // the brute-force path here is the runtime-NotFound branch, not the footer-hint
    // branch. This pins down which fallback we're testing.
    ASSERT_FALSE(segment->skip_vector_index());

    auto schema = build_read_schema_with_vector_index();
    OlapReaderStatistics stats;
    SegmentReadOptions seg_opts;
    seg_opts.fs = _fs;
    seg_opts.stats = &stats;
    seg_opts.tablet_schema = schema;
    auto opt = make_vector_search_opt(/*slot_id=*/100, schema->num_columns(), {1.0f, 1.0f, 1.0f});
    seg_opts.use_vector_index = true;
    seg_opts.vector_search_option = opt;

    // Read schema with ONLY id — this models the FE plan after lazy-mat has pruned
    // the embedding column from the scan output (HNSW + SELECT id pattern). The
    // vector column does NOT appear in the read schema we hand to the iterator.
    Schema lazy_mat_read_schema;
    auto id_field = std::make_shared<Field>(0, "id", get_type_info(TYPE_BIGINT), false);
    id_field->set_uid(0);
    lazy_mat_read_schema.append(id_field);

    auto chunk_iter = new_segment_iterator(segment, lazy_mat_read_schema, seg_opts);
    // Freeze the output schema BEFORE the iterator's lazy init runs. This is the
    // production shape: TabletReader / OlapChunkSource pins output_schema early,
    // so _setup_brute_force_fallback's late _schema mutation cannot flow back into
    // the output chunk — exactly the condition under which the defensive ladder
    // matters.
    ASSERT_OK(chunk_iter->init_output_schema({}));

    auto chunk = ChunkFactory::new_chunk(chunk_iter->output_schema(), 1024);
    std::vector<uint32_t> rowids;
    auto st = chunk_iter->get_next(chunk.get(), &rowids);

    // Must NOT be the defensive InternalError branch — the brute-force path's
    // _dict_chunk must have the embedding column for the distance computation
    // to succeed. A regression that leaves _dict_chunk without v would surface
    // as a non-OK status here.
    ASSERT_OK(st);

    ASSERT_EQ(chunk->num_rows(), 3);

    // Critical: the output chunk has ONLY id + distance, NOT the embedding.
    // The embedding was read into _dict_chunk internally, consumed by the distance
    // kernel, and dropped before emit. A regression that propagates v to the
    // output (e.g. removes the FE-pruned schema's restriction) would fail here.
    ASSERT_EQ(chunk->num_columns(), 2);

    // L2 distances against [1,1,1]:
    //   id=1 vec=[0,0,0] -> 1+1+1 = 3
    //   id=2 vec=[1,1,1] -> 0
    //   id=3 vec=[2,2,2] -> 1+1+1 = 3
    auto dist_col = chunk->get_column_by_slot_id(opt->vector_slot_id);
    ASSERT_NE(dist_col, nullptr);
    const auto* distances = down_cast<const FloatColumn*>(dist_col.get());
    ASSERT_EQ(distances->size(), 3);
    EXPECT_FLOAT_EQ(distances->get_data()[0], 3.0f);
    EXPECT_FLOAT_EQ(distances->get_data()[1], 0.0f);
    EXPECT_FLOAT_EQ(distances->get_data()[2], 3.0f);

    chunk_iter->close();
}

// Direct unit tests for resolve_brute_force_vector_column. The "missing in both" branch is
// unreachable from production iteration (use_brute_force=true together with FE-pruned output
// implies _setup_brute_force_fallback added v to _schema, so _dict_chunk holds it), so the
// resolver's defensive InternalError is covered here instead — both to lift coverage and to
// pin the corruption guard against future regressions in the iterator.
namespace {

ChunkPtr make_chunk_with_cid(ColumnId cid) {
    ChunkPtr chunk = std::make_shared<Chunk>();
    ColumnPtr col = Int32Column::create();
    chunk->append_column(col, cid, /*is_column_id=*/true);
    return chunk;
}

} // namespace

TEST(ResolveBruteForceVectorColumnTest, prefers_output_chunk_when_present) {
    // Both chunks carry cid=7. Production semantics: when FE keeps v eager, _build_final_chunk
    // swaps v into the output chunk and the resolver must take that copy (not _dict_chunk's).
    auto chunk = make_chunk_with_cid(7);
    auto dict_chunk = make_chunk_with_cid(7);
    ASSIGN_OR_ABORT(auto col, resolve_brute_force_vector_column(chunk.get(), dict_chunk.get(), 7));
    EXPECT_EQ(col.get(), chunk->get_column_by_id(7).get());
    EXPECT_NE(col.get(), dict_chunk->get_column_by_id(7).get());
}

TEST(ResolveBruteForceVectorColumnTest, falls_back_to_dict_chunk_when_pruned_from_output) {
    // Output chunk does not carry v (FE pruned it after lazy-mat), _dict_chunk does (BE
    // re-added v in _setup_brute_force_fallback). Resolver must take the _dict_chunk copy.
    ChunkPtr chunk = std::make_shared<Chunk>();
    auto dict_chunk = make_chunk_with_cid(7);
    ASSIGN_OR_ABORT(auto col, resolve_brute_force_vector_column(chunk.get(), dict_chunk.get(), 7));
    EXPECT_EQ(col.get(), dict_chunk->get_column_by_id(7).get());
}

TEST(ResolveBruteForceVectorColumnTest, internal_error_when_missing_in_both) {
    // Both chunks lack the cid. Defensive branch must return InternalError rather than
    // letting Chunk::get_column_by_id default-insert and return _columns[0].
    ChunkPtr chunk = std::make_shared<Chunk>();
    ChunkPtr dict_chunk = std::make_shared<Chunk>();
    auto st = resolve_brute_force_vector_column(chunk.get(), dict_chunk.get(), 42);
    ASSERT_FALSE(st.ok());
    EXPECT_TRUE(st.status().is_internal_error());
    EXPECT_NE(st.status().to_string().find("vector column 42 missing"), std::string::npos);
    EXPECT_NE(st.status().to_string().find("late-materialization"), std::string::npos);
}

TEST(ResolveBruteForceVectorColumnTest, internal_error_when_dict_chunk_is_null) {
    // _context->_dict_chunk is a ChunkPtr; .get() returns nullptr if it was never set up.
    // Resolver must not dereference and must take the InternalError path.
    ChunkPtr chunk = std::make_shared<Chunk>();
    auto st = resolve_brute_force_vector_column(chunk.get(), /*dict_chunk=*/nullptr, 42);
    ASSERT_FALSE(st.ok());
    EXPECT_TRUE(st.status().is_internal_error());
}

static PredicateTree single_node_tree(ColumnPredicate* pred) {
    PredicateAndNode root;
    root.add_child(PredicateColumnNode(pred));
    return PredicateTree::create(std::move(root));
}
// Two-branch OR wrapped in the AND root (callers keep predicate ownership).
static PredicateTree or_tree(ColumnPredicate* a, ColumnPredicate* b) {
    PredicateOrNode or_node;
    or_node.add_child(PredicateColumnNode(a));
    or_node.add_child(PredicateColumnNode(b));
    PredicateAndNode root;
    root.add_child(std::move(or_node));
    return PredicateTree::create(std::move(root));
}

// ---------------------------------------------------------------------------------------------------
// Direct unit tests for evaluate_pred_tree_to_bitmap (segment_iterator.h). No vector index involved;
// runs without WITH_TENANN. The 100k-row segment matters: a full-range candidate spans 25 read
// batches and several data pages -- coverage the one-batch 8-row ANN fixtures cannot provide.
// ---------------------------------------------------------------------------------------------------
class EvaluatePredTreeBitmapTest : public testing::Test {
protected:
    static constexpr uint32_t kRows = 100000;

    void SetUp() override {
        CHECK_OK(fs::remove_all(kDir));
        CHECK_OK(fs::create_directories(kDir));
        ASSIGN_OR_ABORT(_fs, FileSystemFactory::CreateSharedFromString(kDir));

        TabletSchemaPB pb;
        pb.set_keys_type(DUP_KEYS);
        pb.set_next_column_unique_id(4);
        auto* c0 = pb.add_column();
        c0->set_unique_id(0);
        c0->set_name("id");
        c0->set_type("BIGINT");
        c0->set_is_key(true);
        c0->set_is_nullable(false);
        c0->set_length(8);
        c0->set_index_length(8);
        c0->set_aggregation("NONE");
        for (int i = 1; i <= 2; i++) {
            auto* c = pb.add_column();
            c->set_unique_id(i);
            c->set_name(i == 1 ? "c1" : "c2");
            c->set_type("INT");
            c->set_is_key(false);
            c->set_is_nullable(false);
            c->set_length(4);
            c->set_index_length(4);
            c->set_aggregation("NONE");
        }
        auto* c3 = pb.add_column();
        c3->set_unique_id(3);
        c3->set_name("c3");
        c3->set_type("VARCHAR");
        c3->set_is_key(false);
        c3->set_is_nullable(false);
        c3->set_length(8);
        c3->set_aggregation("NONE");
        _tablet_schema = TabletSchema::create(pb);

        // id = i, c1 = i (monotonic -> expected sets are exact ranges), c2 = i % 7,
        // c3 = "w" + (i % 7) (low-cardinality string -> every page dict-encoded).
        std::string seg_file = kDir + "/seg.dat";
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(seg_file));
        SegmentWriterOptions wopts;
        SegmentWriter writer(std::move(wfile), 0, _tablet_schema, wopts);
        ASSERT_OK(writer.init());
        for (uint32_t start = 0; start < kRows; start += 4096) {
            const uint32_t n = std::min<uint32_t>(4096, kRows - start);
            auto chunk = ChunkFactory::new_chunk(ChunkHelper::convert_schema(_tablet_schema), n);
            for (uint32_t i = start; i < start + n; i++) {
                chunk->columns()[0]->as_mutable_ptr()->append_datum(Datum(static_cast<int64_t>(i)));
                chunk->columns()[1]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
                chunk->columns()[2]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i % 7)));
                const std::string w = "w" + std::to_string(i % 7);
                chunk->columns()[3]->as_mutable_ptr()->append_datum(Datum(Slice(w)));
            }
            ASSERT_OK(writer.append_chunk(*chunk));
        }
        uint64_t seg_sz = 0, idx_sz = 0, footer = 0;
        ASSERT_OK(writer.finalize(&seg_sz, &idx_sz, &footer));
        ASSIGN_OR_ABORT(_segment, Segment::open(_fs, FileInfo{seg_file}, 0, _tablet_schema));
        ASSIGN_OR_ABORT(_read_file, _fs->new_random_access_file(seg_file));

        // Initialized column iterators for the predicate columns, indexed by cid; the id column
        // entry stays null on purpose (non-predicate columns may be null per the contract). The
        // string column checks dict encoding so all_page_dict_encoded()/dict_lookup() work.
        _iters_by_cid.resize(4);
        for (int cid = 1; cid <= 3; cid++) {
            ASSIGN_OR_ABORT(auto it, _segment->new_column_iterator(_tablet_schema->column(cid), nullptr));
            ColumnIteratorOptions iter_opts;
            iter_opts.stats = &_stats;
            iter_opts.read_file = _read_file.get();
            iter_opts.use_page_cache = false;
            iter_opts.check_dict_encoding = (cid == 3);
            ASSERT_OK(it->init(iter_opts));
            _iters_by_cid[cid] = std::move(it);
        }
        ASSERT_TRUE(_iters_by_cid[3]->all_page_dict_encoded());

        // Schema holding ONLY the predicate columns (field->id() == cid) -- also verifies the
        // function does not require non-predicate columns to be present.
        auto f1 = std::make_shared<Field>(1, "c1", get_type_info(TYPE_INT), false);
        f1->set_uid(1);
        auto f2 = std::make_shared<Field>(2, "c2", get_type_info(TYPE_INT), false);
        f2->set_uid(2);
        auto f3 = std::make_shared<Field>(3, "c3", get_type_info(TYPE_VARCHAR), false);
        f3->set_uid(3);
        _schema.append(f1);
        _schema.append(f2);
        _schema.append(f3);
    }
    void TearDown() override { (void)fs::remove_all(kDir); }

    static roaring::Roaring full_range() {
        roaring::Roaring r;
        r.addRange(0, kRows);
        return r;
    }

    const std::string kDir = "evaluate_pred_tree_bitmap_test";
    std::shared_ptr<FileSystem> _fs;
    std::shared_ptr<TabletSchema> _tablet_schema;
    std::shared_ptr<Segment> _segment;
    std::unique_ptr<RandomAccessFile> _read_file;
    OlapReaderStatistics _stats;
    std::vector<std::unique_ptr<ColumnIterator>> _iters_by_cid;
    Schema _schema;
};

TEST_F(EvaluatePredTreeBitmapTest, ge_predicate_across_batches) {
    // Full-range candidate = 25 read+evaluate batches over several data pages; the tail-of-file
    // predicate makes any per-batch seek/bookkeeping slip shift the result set -> exact-set compare.
    std::unique_ptr<ColumnPredicate> pred(new_column_ge_predicate(get_type_info(TYPE_INT), 1, "99000"));
    ASSIGN_OR_ABORT(auto got, evaluate_pred_tree_to_bitmap(single_node_tree(pred.get()), _schema, _iters_by_cid,
                                                           nullptr, full_range()));
    roaring::Roaring expect;
    expect.addRange(99000, kRows);
    EXPECT_EQ(expect.cardinality(), got.cardinality());
    EXPECT_TRUE(expect == got);
}

TEST_F(EvaluatePredTreeBitmapTest, or_tree_evaluated_whole) {
    // An OR compound must be evaluated as a WHOLE tree (a per-column immediate map drops it). The two
    // branches select the first and the last batch of the file.
    std::unique_ptr<ColumnPredicate> lt(new_column_lt_predicate(get_type_info(TYPE_INT), 1, "50"));
    std::unique_ptr<ColumnPredicate> ge(new_column_ge_predicate(get_type_info(TYPE_INT), 1, "99950"));
    ASSIGN_OR_ABORT(auto got, evaluate_pred_tree_to_bitmap(or_tree(lt.get(), ge.get()), _schema, _iters_by_cid, nullptr,
                                                           full_range()));
    roaring::Roaring expect;
    expect.addRange(0, 50);
    expect.addRange(99950, kRows);
    EXPECT_EQ(expect.cardinality(), got.cardinality());
    EXPECT_TRUE(expect == got);
}

TEST_F(EvaluatePredTreeBitmapTest, cross_column_and) {
    // Two predicate columns read per batch into one cid-keyed chunk: c1 >= 50000 AND c2 == 3.
    std::unique_ptr<ColumnPredicate> ge(new_column_ge_predicate(get_type_info(TYPE_INT), 1, "50000"));
    std::unique_ptr<ColumnPredicate> eq(new_column_eq_predicate(get_type_info(TYPE_INT), 2, "3"));
    PredicateAndNode root;
    root.add_child(PredicateColumnNode(ge.get()));
    root.add_child(PredicateColumnNode(eq.get()));
    ASSIGN_OR_ABORT(auto got, evaluate_pred_tree_to_bitmap(PredicateTree::create(std::move(root)), _schema,
                                                           _iters_by_cid, nullptr, full_range()));
    roaring::Roaring expect;
    for (uint32_t i = 50000; i < kRows; i++) {
        if (i % 7 == 3) {
            expect.add(i);
        }
    }
    EXPECT_EQ(expect.cardinality(), got.cardinality());
    EXPECT_TRUE(expect == got);
}

TEST_F(EvaluatePredTreeBitmapTest, scattered_candidate_ranges) {
    // A discontiguous candidate becomes multiple SparseRange ranges, each with its own seek and a
    // short (bn << 4096) read; the values straddle the batch size and page boundaries.
    roaring::Roaring candidate;
    for (uint32_t v : {7u, 4095u, 4096u, 4097u, 65535u, 65536u, 99999u}) {
        candidate.add(v);
    }
    std::unique_ptr<ColumnPredicate> pred(new_column_ge_predicate(get_type_info(TYPE_INT), 1, "4096"));
    ASSIGN_OR_ABORT(auto got, evaluate_pred_tree_to_bitmap(single_node_tree(pred.get()), _schema, _iters_by_cid,
                                                           nullptr, candidate));
    roaring::Roaring expect;
    for (uint32_t v : {4096u, 4097u, 65535u, 65536u, 99999u}) {
        expect.add(v);
    }
    EXPECT_EQ(expect.cardinality(), got.cardinality());
    EXPECT_TRUE(expect == got);
}

TEST_F(EvaluatePredTreeBitmapTest, fragmented_candidate_bridges_short_gaps) {
    // A scattered delete vector: about half the rows gone in runs and gaps of a few rows, plus one 10000-row gap.
    // Batches read across the short gaps; the rows a predicate matches inside them must not reach the result, on the
    // non-expression path (bridged), the expression path (not bridged) and the two combined.
    roaring::Roaring candidate;
    uint32_t seed = 1;
    for (uint32_t i = 0; i < kRows; i++) {
        seed = seed * 1103515245u + 12345u;
        if (((seed >> 16) & 1) && (i < 30000 || i >= 40000)) {
            candidate.add(i);
        }
    }
    roaring::Roaring expect_eq;
    roaring::Roaring expect_and;
    for (uint32_t v : candidate) {
        if (v % 7 == 3) {
            expect_eq.add(v);
            if (v >= 50000) {
                expect_and.add(v);
            }
        }
    }

    std::unique_ptr<ColumnPredicate> eq(new_column_eq_predicate(get_type_info(TYPE_INT), 2, "3"));
    ASSIGN_OR_ABORT(auto got_eq, evaluate_pred_tree_to_bitmap(single_node_tree(eq.get()), _schema, _iters_by_cid,
                                                              nullptr, candidate));
    EXPECT_TRUE(expect_eq == got_eq);

    // `c2 = 3` as an expression predicate, the form a pushed-down LIKE or function call takes: it selects the same
    // rows as `eq`, but its tree is not bridged.
    RuntimeState state;
    state.init_instance_mem_tracker();
    ObjectPool pool;
    TDescriptorTableBuilder table_builder;
    TTupleDescriptorBuilder tuple_builder;
    TSlotDescriptorBuilder slot_builder;
    tuple_builder.add_slot(slot_builder.type(TYPE_INT).column_name("c2").column_pos(0).nullable(false).build());
    tuple_builder.build(&table_builder);
    DescriptorTbl* tbl = nullptr;
    ASSERT_OK(DescriptorTbl::create(&state, &pool, table_builder.desc_tbl(), &tbl, /*chunk_size=*/4096));
    SlotDescriptor* slot = tbl->get_tuple_descriptor(0)->slots()[0];
    TExpr t_expr;
    t_expr.nodes.emplace_back(ExprsTestHelper::create_binary_pred_node(TPrimitiveType::INT, TExprOpcode::EQ));
    t_expr.nodes.emplace_back(ExprsTestHelper::create_slot_expr_node_t<TYPE_INT>(0, slot->id(), false));
    t_expr.nodes.emplace_back(ExprsTestHelper::create_literal<TYPE_INT, int32_t>(3, false));
    std::vector<ExprContext*> ctxs;
    ASSERT_OK(ExprFactory::create_expr_trees(&pool, std::vector<TExpr>{t_expr}, &ctxs, &state));
    ASSERT_OK(ExprExecutor::prepare(ctxs, &state));
    ASSERT_OK(ExprExecutor::open(ctxs, &state));
    ASSIGN_OR_ABORT(ColumnExprPredicate * raw_eq_expr,
                    ColumnExprPredicate::make_column_expr_predicate(get_type_info(TYPE_INT), /*column_id=*/2, &state,
                                                                    ctxs[0], slot));
    std::unique_ptr<ColumnPredicate> eq_expr(raw_eq_expr);
    ASSERT_TRUE(eq_expr->is_expr_predicate());

    ASSIGN_OR_ABORT(auto got_expr, evaluate_pred_tree_to_bitmap(single_node_tree(eq_expr.get()), _schema, _iters_by_cid,
                                                                nullptr, candidate));
    EXPECT_TRUE(expect_eq == got_expr);

    std::unique_ptr<ColumnPredicate> ge(new_column_ge_predicate(get_type_info(TYPE_INT), 1, "50000"));
    PredicateAndNode root;
    root.add_child(PredicateColumnNode(ge.get()));
    root.add_child(PredicateColumnNode(eq_expr.get()));
    ASSIGN_OR_ABORT(auto got_and, evaluate_pred_tree_to_bitmap(PredicateTree::create(std::move(root)), _schema,
                                                               _iters_by_cid, nullptr, candidate));
    EXPECT_TRUE(expect_and == got_and);
}

TEST_F(EvaluatePredTreeBitmapTest, empty_tree_returns_candidate) {
    roaring::Roaring candidate;
    for (uint32_t v : {5u, 100u, 4242u}) {
        candidate.add(v);
    }
    PredicateTree empty_tree;
    ASSIGN_OR_ABORT(auto got, evaluate_pred_tree_to_bitmap(empty_tree, _schema, _iters_by_cid, nullptr, candidate));
    EXPECT_TRUE(candidate == got);
}

TEST_F(EvaluatePredTreeBitmapTest, unreadable_predicate_column_is_error) {
    // Exactness backstop: a predicate column the segment cannot read must be a hard error, never a
    // silent skip (a skipped column widens the bitmap and a downstream k-limit under-returns).
    // Arm 1: cid absent from BOTH the schema and the iterators.
    std::unique_ptr<ColumnPredicate> p9(new_column_ge_predicate(get_type_info(TYPE_INT), 9, "1"));
    auto st9 = evaluate_pred_tree_to_bitmap(single_node_tree(p9.get()), _schema, _iters_by_cid, nullptr, full_range());
    ASSERT_FALSE(st9.ok());
    EXPECT_TRUE(st9.status().is_internal_error());
    EXPECT_NE(st9.status().to_string().find("not readable"), std::string::npos);

    // Arm 2: cid present in the schema but with a null iterator (the id column, cid 0).
    Schema schema_with_id = _schema;
    auto f0 = std::make_shared<Field>(0, "id", get_type_info(TYPE_BIGINT), false);
    f0->set_uid(0);
    schema_with_id.append(f0);
    std::unique_ptr<ColumnPredicate> p0(new_column_ge_predicate(get_type_info(TYPE_BIGINT), 0, "1"));
    auto st0 = evaluate_pred_tree_to_bitmap(single_node_tree(p0.get()), schema_with_id, _iters_by_cid, nullptr,
                                            full_range());
    ASSERT_FALSE(st0.ok());
    EXPECT_TRUE(st0.status().is_internal_error());
}

TEST_F(EvaluatePredTreeBitmapTest, fallback_rowids_published_per_batch) {
    // The buffer inverted-index fallback predicates resolve chunk rows through: resized and filled
    // with the batch's contiguous segment rowids before every evaluate call.
    std::unique_ptr<ColumnPredicate> pred(new_column_ge_predicate(get_type_info(TYPE_INT), 1, "0"));

    // Single batch: pre-filled garbage must be fully overwritten.
    roaring::Roaring one_batch;
    one_batch.addRange(2000, 2100);
    std::vector<rowid_t> buf = {999, 999};
    ASSIGN_OR_ABORT(auto got1, evaluate_pred_tree_to_bitmap(single_node_tree(pred.get()), _schema, _iters_by_cid, &buf,
                                                            one_batch));
    EXPECT_EQ(100u, got1.cardinality());
    ASSERT_EQ(100u, buf.size());
    EXPECT_EQ(2000u, buf.front());
    EXPECT_EQ(2099u, buf.back());

    // Two batches (4096 + 10): the buffer reflects the LAST batch afterwards -- the per-batch
    // overwrite contract the fallback depends on.
    roaring::Roaring two_batches;
    two_batches.addRange(0, 4106);
    ASSIGN_OR_ABORT(auto got2, evaluate_pred_tree_to_bitmap(single_node_tree(pred.get()), _schema, _iters_by_cid, &buf,
                                                            two_batches));
    EXPECT_EQ(4106u, got2.cardinality());
    ASSERT_EQ(10u, buf.size());
    EXPECT_EQ(4096u, buf.front());
    EXPECT_EQ(4105u, buf.back());
}

TEST_F(EvaluatePredTreeBitmapTest, dict_code_predicate_equals_value_evaluation) {
    // The ColumnPredicateRewriter turns a string predicate on an all-page-dict-encoded column into a
    // dict-code predicate; evaluating the rewritten tree with the dict-code candidates flagged must
    // select exactly the rows the original value predicate selects, across all 25 batches.
    std::unique_ptr<ColumnPredicate> value_pred(new_column_eq_predicate(get_type_info(TYPE_VARCHAR), 3, "w3"));
    ASSIGN_OR_ABORT(auto by_value, evaluate_pred_tree_to_bitmap(single_node_tree(value_pred.get()), _schema,
                                                                _iters_by_cid, nullptr, full_range()));

    std::unique_ptr<ColumnPredicate> to_rewrite(new_column_eq_predicate(get_type_info(TYPE_VARCHAR), 3, "w3"));
    PredicateTree tree = single_node_tree(to_rewrite.get());
    std::vector<uint8_t> need_rewrite(4, 0);
    need_rewrite[3] = 1;
    SparseRange<> scan_range(0, kRows);
    ObjectPool pool;
    ColumnPredicateRewriter rewriter(_iters_by_cid, _schema, need_rewrite, /*column_size=*/3, scan_range);
    ASSERT_OK(rewriter.rewrite_predicate(&pool, tree));

    ASSIGN_OR_ABORT(auto by_code,
                    evaluate_pred_tree_to_bitmap(tree, _schema, _iters_by_cid, nullptr, full_range(), &need_rewrite));
    EXPECT_EQ(by_value.cardinality(), kRows / 7 + (3 < kRows % 7 ? 1 : 0));
    EXPECT_TRUE(by_value == by_code);
}

TEST_F(EvaluatePredTreeBitmapTest, dict_code_mixed_with_plain_column) {
    // A rewritten string column and a plain INT column in the same tree: only the flagged column
    // switches to code reading; the INT predicate keeps the value path.
    std::unique_ptr<ColumnPredicate> ge(new_column_ge_predicate(get_type_info(TYPE_INT), 1, "99990"));
    std::unique_ptr<ColumnPredicate> eq(new_column_eq_predicate(get_type_info(TYPE_VARCHAR), 3, "w3"));
    PredicateAndNode root;
    root.add_child(PredicateColumnNode(ge.get()));
    root.add_child(PredicateColumnNode(eq.get()));
    PredicateTree tree = PredicateTree::create(std::move(root));
    std::vector<uint8_t> need_rewrite(4, 0);
    need_rewrite[3] = 1;
    SparseRange<> scan_range(0, kRows);
    ObjectPool pool;
    ColumnPredicateRewriter rewriter(_iters_by_cid, _schema, need_rewrite, /*column_size=*/3, scan_range);
    ASSERT_OK(rewriter.rewrite_predicate(&pool, tree));

    ASSIGN_OR_ABORT(auto got,
                    evaluate_pred_tree_to_bitmap(tree, _schema, _iters_by_cid, nullptr, full_range(), &need_rewrite));
    roaring::Roaring expect;
    for (uint32_t i = 99990; i < kRows; i++) {
        if (i % 7 == 3) {
            expect.add(i);
        }
    }
    EXPECT_TRUE(expect == got);
}

// Repro for the index-only-expr / dict-code mismatch. AddIndexOnlyPredicateRule marks an
// ngram_search call index_filter_only and adds it as a `<call> >= 0` expr predicate on the scan; the
// ColumnPredicateRewriter deliberately leaves index_filter_only expr predicates in their original
// (string) form (RewritePredicateTreeVisitor short-circuits on is_index_filter_only && expr). When
// the same column is low-cardinality dict-encoded it is also flagged for dict-code reading
// (need_rewrite[cid]=1), so evaluate_pred_tree_to_bitmap reads it as INT codes and hands those codes
// to the string-typed expr -> a type mismatch.
//
// The read loop never hits this because _init_column_predicates strips index_filter_only predicates
// (IndexOnlyPredicateChecker) -- but that runs AFTER the vector stage, so the residual bitmap sees
// the full tree. Correct behavior: an index_filter_only predicate is already applied by the index
// filter stage (its effect is in the candidate) and must NOT be re-evaluated here, so the residual
// bitmap equals the candidate unchanged.
TEST_F(EvaluatePredTreeBitmapTest, index_only_expr_predicate_not_evaluated_against_dict_codes) {
    RuntimeState state;
    state.init_instance_mem_tracker();
    ObjectPool pool;

    // A VARCHAR slot the expr's SLOT_REF binds to.
    TDescriptorTableBuilder table_builder;
    TTupleDescriptorBuilder tuple_builder;
    TSlotDescriptorBuilder slot_builder;
    tuple_builder.add_slot(slot_builder.string_type(8).column_name("c3").column_pos(0).nullable(false).build());
    tuple_builder.build(&table_builder);
    DescriptorTbl* tbl = nullptr;
    ASSERT_OK(DescriptorTbl::create(&state, &pool, table_builder.desc_tbl(), &tbl, /*chunk_size=*/4096));
    TupleDescriptor* tuple_desc = tbl->get_tuple_descriptor(0);
    SlotDescriptor* slot = tuple_desc->slots()[0];

    // Expr tree for `c3 == 'w3'` in prefix order: BINARY_PRED(EQ) -> SLOT_REF(c3), STRING_LITERAL('w3').
    std::vector<TExprNode> nodes;
    nodes.emplace_back(ExprsTestHelper::create_binary_pred_node(TPrimitiveType::VARCHAR, TExprOpcode::EQ));
    TExprNode slot_ref;
    slot_ref.node_type = TExprNodeType::SLOT_REF;
    slot_ref.type = gen_type_desc(TPrimitiveType::VARCHAR);
    slot_ref.num_children = 0;
    TSlotRef t_slot_ref;
    t_slot_ref.slot_id = slot->id();
    t_slot_ref.tuple_id = 0;
    slot_ref.__set_slot_ref(t_slot_ref);
    slot_ref.is_nullable = false;
    nodes.emplace_back(slot_ref);
    TExprNode literal;
    literal.node_type = TExprNodeType::STRING_LITERAL;
    literal.type = gen_type_desc(TPrimitiveType::VARCHAR);
    literal.num_children = 0;
    TStringLiteral string_literal;
    string_literal.value = "w3";
    literal.__set_string_literal(string_literal);
    literal.is_nullable = false;
    nodes.emplace_back(literal);
    TExpr t_expr;
    t_expr.nodes = std::move(nodes);

    std::vector<ExprContext*> ctxs;
    ASSERT_OK(ExprFactory::create_expr_trees(&pool, std::vector<TExpr>{t_expr}, &ctxs, &state));
    ASSERT_OK(ExprExecutor::prepare(ctxs, &state));
    ASSERT_OK(ExprExecutor::open(ctxs, &state));

    ASSIGN_OR_ABORT(ColumnExprPredicate * raw_expr_pred,
                    ColumnExprPredicate::make_column_expr_predicate(get_type_info(TYPE_VARCHAR), /*column_id=*/3,
                                                                    &state, ctxs[0], slot));
    std::unique_ptr<ColumnPredicate> expr_pred(raw_expr_pred);
    expr_pred->set_index_filter_only(true);
    ASSERT_TRUE(expr_pred->is_expr_predicate());
    ASSERT_TRUE(expr_pred->is_index_filter_only());

    // Run the rewriter exactly as the segment iterator does: c3 is flagged, but an index_filter_only
    // expr predicate is left UNCHANGED (still a string-typed expr).
    PredicateTree tree = single_node_tree(expr_pred.get());
    std::vector<uint8_t> need_rewrite(4, 0);
    need_rewrite[3] = 1;
    SparseRange<> scan_range(0, kRows);
    ObjectPool rewrite_pool;
    ColumnPredicateRewriter rewriter(_iters_by_cid, _schema, need_rewrite, /*column_size=*/3, scan_range);
    ASSERT_OK(rewriter.rewrite_predicate(&rewrite_pool, tree));

    // c3 is read as INT dict codes (need_rewrite[3]=1 && all_page_dict_encoded), then fed to the
    // string-typed `c3 == 'w3'` expr. The index_filter_only predicate must be ignored, so the
    // residual bitmap must equal the candidate (all rows).
    ASSIGN_OR_ABORT(auto got,
                    evaluate_pred_tree_to_bitmap(tree, _schema, _iters_by_cid, nullptr, full_range(), &need_rewrite));
    EXPECT_EQ(got.cardinality(), kRows);
}

// Direct unit tests for evaluate_delete_survivors_to_bitmap, reusing the EvaluatePredTreeBitmapTest
// fixture (100k rows, c1 = i, c2 = i % 7, iterators for c1/c2/c3). The expected survivor set is derived
// arithmetically per case, an oracle independent of the helper's own evaluation path.

TEST_F(EvaluatePredTreeBitmapTest, delete_survivors_single_condition) {
    // Delete rows where c2 == 3 (i % 7 == 3). Survivors from the full range keep every other row.
    DisjunctivePredicates del;
    ConjunctivePredicates conj;
    std::unique_ptr<ColumnPredicate> eq(new_column_eq_predicate(get_type_info(TYPE_INT), 2, "3"));
    conj.add(eq.get());
    del.add(conj);

    ASSIGN_OR_ABORT(auto got, evaluate_delete_survivors_to_bitmap(del, _schema, _iters_by_cid, full_range()));
    roaring::Roaring expect;
    for (uint32_t i = 0; i < kRows; i++) {
        if (i % 7 != 3) {
            expect.add(i);
        }
    }
    EXPECT_EQ(expect.cardinality(), got.cardinality());
    EXPECT_TRUE(expect == got);
}

TEST_F(EvaluatePredTreeBitmapTest, delete_survivors_disjunction_of_two_conditions) {
    // Two independent delete statements ORed: delete (c2 == 3) OR (c1 >= 99990). A row survives only
    // if it matches NEITHER. Spans multiple batches and two columns.
    DisjunctivePredicates del;
    std::unique_ptr<ColumnPredicate> eq(new_column_eq_predicate(get_type_info(TYPE_INT), 2, "3"));
    std::unique_ptr<ColumnPredicate> ge(new_column_ge_predicate(get_type_info(TYPE_INT), 1, "99990"));
    ConjunctivePredicates c_eq;
    c_eq.add(eq.get());
    ConjunctivePredicates c_ge;
    c_ge.add(ge.get());
    del.add(c_eq);
    del.add(c_ge);

    // A scattered candidate (not the whole segment) to exercise the pre-narrowed call shape.
    roaring::Roaring candidate;
    candidate.addRange(0, 100);
    candidate.addRange(99980, kRows);
    ASSIGN_OR_ABORT(auto got, evaluate_delete_survivors_to_bitmap(del, _schema, _iters_by_cid, candidate));
    roaring::Roaring expect;
    for (auto it = candidate.begin(); it != candidate.end(); ++it) {
        const uint32_t i = *it;
        if (!(i % 7 == 3 || i >= 99990)) {
            expect.add(i);
        }
    }
    EXPECT_EQ(expect.cardinality(), got.cardinality());
    EXPECT_TRUE(expect == got);
}

TEST_F(EvaluatePredTreeBitmapTest, delete_survivors_empty_predicates_returns_candidate) {
    DisjunctivePredicates del; // empty
    roaring::Roaring candidate;
    for (uint32_t v : {5u, 100u, 4242u, 99999u}) {
        candidate.add(v);
    }
    ASSIGN_OR_ABORT(auto got, evaluate_delete_survivors_to_bitmap(del, _schema, _iters_by_cid, candidate));
    EXPECT_TRUE(candidate == got);
}

TEST_F(EvaluatePredTreeBitmapTest, delete_survivors_unreadable_column_is_error) {
    // A delete column the segment cannot read is a hard error, never a silent skip (a skipped delete
    // widens the survivor set and lets a downstream top-k under-return).
    DisjunctivePredicates del;
    ConjunctivePredicates conj;
    std::unique_ptr<ColumnPredicate> eq(new_column_ge_predicate(get_type_info(TYPE_INT), 9, "1"));
    conj.add(eq.get());
    del.add(conj);
    auto st = evaluate_delete_survivors_to_bitmap(del, _schema, _iters_by_cid, full_range());
    ASSERT_FALSE(st.ok());
    EXPECT_TRUE(st.status().is_internal_error());
    EXPECT_NE(st.status().to_string().find("not readable"), std::string::npos);
}

#ifdef WITH_TENANN
// Validates the residual-predicate PRE-filter in SegmentIterator::_get_row_ranges_by_vector_index:
// with a real HNSW .vi present (use_vector_index=true), a scalar predicate on a column WITHOUT an exact
// index must be early-evaluated into the ANN candidate, so the returned top-k contains ONLY matching rows.
// Data: 8 rows, vec_i=[i,0,0,0], filter_col=i, query=[0,0,0,0] (L2 dist = i^2), predicate filter_col>=4.
//   - WITH pre-filter (this change): k=3 nearest among {4,5,6,7} = rows 4,5,6.
//   - WITHOUT it (post-filter): ANN picks rows 0,1,2 (filter<4) -> filtered out -> 0 rows (the bug).
class VectorResidualPrefilterTest : public testing::Test {
protected:
    void SetUp() override {
        _saved_topk_underfill_fallback = config::enable_vector_index_topk_underfill_fallback;
        config::enable_vector_index_topk_underfill_fallback = true;
        CHECK_OK(fs::remove_all(kDir));
        CHECK_OK(fs::create_directories(kDir));
        ASSIGN_OR_ABORT(_fs, FileSystemFactory::CreateSharedFromString(kDir));
    }
    void TearDown() override {
        config::enable_vector_index_topk_underfill_fallback = _saved_topk_underfill_fallback;
        (void)fs::remove_all(kDir);
    }

    const std::string kDir = "vector_residual_prefilter_test";
    static constexpr int64_t kIndexId = 100;
    std::shared_ptr<FileSystem> _fs;
    bool _saved_topk_underfill_fallback = false;
    MemPool _mem_pool;

    TabletSchemaPB base_schema_pb() {
        TabletSchemaPB pb;
        pb.set_keys_type(DUP_KEYS);
        pb.set_next_column_unique_id(5);
        auto* c0 = pb.add_column();
        c0->set_unique_id(0);
        c0->set_name("id");
        c0->set_type("BIGINT");
        c0->set_is_key(true);
        c0->set_is_nullable(false);
        c0->set_length(8);
        c0->set_index_length(8);
        c0->set_aggregation("NONE");
        auto* c1 = pb.add_column();
        c1->set_unique_id(1);
        c1->set_name("vector");
        c1->set_type("ARRAY");
        c1->set_is_key(false);
        c1->set_is_nullable(false);
        c1->set_length(24);
        c1->set_aggregation("NONE");
        auto* child = c1->add_children_columns();
        child->set_unique_id(2);
        child->set_name("element");
        child->set_type("FLOAT");
        child->set_is_key(false);
        child->set_is_nullable(true);
        child->set_length(4);
        child->set_aggregation("NONE");
        auto* c3 = pb.add_column();
        c3->set_unique_id(3);
        c3->set_name("filter_col");
        c3->set_type("INT");
        c3->set_is_key(false);
        c3->set_is_nullable(false);
        c3->set_length(4);
        c3->set_index_length(4);
        c3->set_aggregation("NONE");
        auto* c4 = pb.add_column();
        c4->set_unique_id(4);
        c4->set_name("tag");
        c4->set_type("VARCHAR");
        c4->set_is_key(false);
        c4->set_is_nullable(false);
        c4->set_length(8);
        c4->set_aggregation("NONE");
        return pb;
    }
    // Builtin GIN (parser none) on the tag column (uid 4): an equality predicate on tag is resolved by the
    // index in _apply_inverted_index and erased from pred_tree.
    static void add_tag_gin_index(TabletSchemaPB* pb) {
        TabletIndex props;
        props.add_common_properties(INVERTED_IMP_KEY, TYPE_BUILTIN);
        props.add_index_properties(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_NONE);
        auto* idx = pb->add_table_indices();
        idx->set_index_id(kIndexId + 1);
        idx->set_index_name("tag_gin");
        idx->set_index_type(IndexType::GIN);
        idx->add_col_unique_id(4);
        idx->set_index_properties(props.properties_to_json());
    }
    std::shared_ptr<TabletSchema> write_schema(bool tag_gin_index = false) {
        auto pb = base_schema_pb();
        if (tag_gin_index) {
            add_tag_gin_index(&pb);
        }
        return TabletSchema::create(pb);
    }
    std::shared_ptr<TabletSchema> read_schema_with_index(const std::string& metric = "l2_distance",
                                                         bool tag_gin_index = false) {
        auto pb = base_schema_pb();
        if (tag_gin_index) {
            add_tag_gin_index(&pb);
        }
        auto* idx = pb.add_table_indices();
        idx->set_index_id(kIndexId);
        idx->set_index_name("vector_index");
        idx->set_index_type(IndexType::VECTOR);
        idx->add_col_unique_id(1);
        idx->set_index_properties(
                R"({"common_properties":{"index_type":"hnsw","dim":"4","metric_type":")" + metric +
                R"(","is_vector_normed":"false"},)"
                R"("index_properties":{"efconstruction":"40","m":"16"},"search_properties":{"efsearch":"40"}})");
        return TabletSchema::create(pb);
    }
    ColumnPtr make_array_column(const std::vector<std::vector<float>>& vecs) {
        auto elem = FixedLengthColumn<float>::create();
        auto nulls = NullColumn::create();
        auto offsets = UInt32Column::create();
        offsets->append(0);
        uint32_t off = 0;
        for (const auto& v : vecs) {
            for (float f : v) {
                elem->append(f);
                nulls->append(0);
            }
            off += v.size();
            offsets->append(off);
        }
        auto nullable = NullableColumn::create(std::move(elem), std::move(nulls));
        return ArrayColumn::create(std::move(nullable), std::move(offsets));
    }

    // Optional knobs for run_residual_case; the defaults reproduce the original l2 fixture
    // (vecs[i] = {i,0,0,0}, all-zero query).
    struct ResidualCaseConfig {
        std::string metric = "l2_distance";
        std::vector<std::vector<float>> vecs; // empty -> default {i, 0, 0, 0}
        std::vector<float> query = {0.f, 0.f, 0.f, 0.f};
<<<<<<< HEAD
        double vector_range = -1.0;       // >= 0 makes it a range query (l2: keep dist <= range)
        int result_order = 0;             // 0 = ascending (l2), 1 = descending (cosine)
        int min_filter_col = 4;           // every returned row must satisfy filter_col >= this
        double k_factor = 1.0;            // multiplies k; fractional values can truncate k to 0 (must clamp to 1)
        bool build_vi = true;             // false: leave the .vi missing -> runtime brute-force fallback
        bool shared_data = false;         // use the cloud-native .vi path and Segment FileSystem
        bool with_tag_column = false;     // include the dict-encoded VARCHAR tag column in the read schema
        bool tag_global_dict = false;     // activate a global dictionary on tag (cid 3) so _rewrite_predicates
                                          // rewrites a delete predicate on tag into a global-dict-code predicate
        bool with_runtime_filter = false; // register an (unarrived) pushdown RF -> must route to BRUTE
        bool tag_gin_index = false;       // build a builtin GIN on tag and enable GIN filtering
=======
        double vector_range = -1.0;           // >= 0 makes it a range query (l2: keep dist <= range)
        int result_order = 0;                 // 0 = ascending (l2), 1 = descending (cosine)
        int min_filter_col = 4;               // every returned row must satisfy filter_col >= this
        double k_factor = 1.0;                // multiplies k; fractional values can truncate k to 0 (must clamp to 1)
        bool build_vi = true;                 // false: leave the .vi missing -> runtime brute-force fallback
        bool shared_data = false;             // use the cloud-native .vi path and Segment FileSystem
        bool with_tag_column = false;         // include the dict-encoded VARCHAR tag column in the read schema
        bool tag_global_dict = false;         // activate a global dictionary on tag (cid 3) so _rewrite_predicates
                                              // rewrites a delete predicate on tag into a global-dict-code predicate
        bool with_runtime_filter = false;     // register an (unarrived) pushdown RF -> must route to BRUTE
        bool tag_gin_index = false;           // build a builtin GIN on tag and enable GIN filtering for the scan
        bool topk_underfill_rescan = false;   // the per-query count-gate switch (TVectorSearchOptions)
        bool refine_distance = false;         // refine path: the TopN above the scan recomputes the distance
        bool filter_col_bitmap_index = false; // build a bitmap index on filter_col
        SparseRangePtr rowid_range; // when set, the scan reads only these rowids (seg_opts.rowid_range_option)
>>>>>>> e2b7b8cefed... [BugFix][RB-2745] Keep the exact vector paths for selective filters when refine is on (#75022)
        // Storage delete predicates (DELETE ... WHERE on a DUP table). When set, they must be pre-applied
        // before the ANN top-k narrowing, so the search ranks live rows only. Empty -> no delete.
        DisjunctivePredicates delete_predicates;
        // Primary-key delete vector: when set, the segment is read as a primary-key segment whose delete vector
        // holds these rowids. Empty -> no delete vector.
        std::vector<uint32_t> deleted_rowids;
        // Runs after the .vi is written and before the scan, with the .vi path (the vector index cache key).
        std::function<void(const std::string& vi_path)> before_scan;
    };

    struct ResidualCaseResult {
        std::vector<int64_t> ids;
        std::vector<float> distances; // appended ANN distance column values, when present
        int64_t load_ns = -1;
        int64_t vector_stage_ns = -1;
        int64_t search_ns = -1;
        int64_t raw_rows_read = -1;
        int64_t del_pruned = -1;       // rows the delete-predicate zone-map prune skipped from row-level eval
        int64_t del_filtered = -1;     // rows the delete pre-apply actually removed (rows_del_filtered)
        int64_t gin_filtered = -1;     // rows the inverted index removed from the scan range (rows_gin_filtered)
        int64_t bitmap_filtered = -1;  // rows the bitmap index removed from the scan range (rows_bitmap_index_filtered)
        int64_t del_vec_filtered = -1; // rows the delete vector removed (rows_del_vec_filtered)
        int64_t vector_filtered = -1;  // live rows the vector stage removed (rows_vector_index_filtered)
        int64_t cache_hit = -1;        // the scan found the index in the vector index cache
        int64_t cache_miss = -1;       // the scan read the .vi, or timed out waiting for another reader of it
        int64_t index_read_ns = -1;    // time reading the .vi; 0 when the scan never read it
    };

    // Hands every segment the same delete vector.
    class FixedDelvecLoader final : public DelvecLoader {
    public:
        explicit FixedDelvecLoader(std::vector<uint32_t> rowids) : _rowids(std::move(rowids)) {}
        Status load(const TabletSegmentId&, int64_t version, DelVectorPtr* pdelvec) override {
            auto dv = std::make_shared<DelVector>();
            dv->init(version, _rowids.data(), _rowids.size());
            *pdelvec = dv;
            return Status::OK();
        }

    private:
        std::vector<uint32_t> _rowids;
    };

    // L2 and cosine disagree on this data: row 6 is cosine-best (1.0) but l2-worst; row 7 ~0.707.
    static ResidualCaseConfig cosine_disagreement_cfg() {
        ResidualCaseConfig cfg;
        cfg.metric = "cosine_similarity";
        cfg.query = {1.f, 0.f, 0.f, 0.f};
        cfg.vecs.resize(8);
        for (int i = 0; i < 6; i++) {
            cfg.vecs[i] = {1.f, static_cast<float>(i + 2), 0.f, 0.f}; // non-zero, pairwise-distinct angles
        }
        cfg.vecs[6] = {100.f, 0.f, 0.f, 0.f};
        cfg.vecs[7] = {1.f, 1.f, 0.f, 0.f};
        return cfg;
    }

    // Runs the residual-predicate ANN query and asserts the top-k contains only matching rows.
    void run_residual_case(PredicateTree pred_tree, bool above_predicate, ResidualCaseResult* result,
                           bool pred_col_late_mat = false, const ResidualCaseConfig* cfg_in = nullptr) {
        const ResidualCaseConfig default_cfg;
        const ResidualCaseConfig& cfg = cfg_in != nullptr ? *cfg_in : default_cfg;
        const int N = 8;
        std::vector<int64_t> ids(N);
        std::vector<std::vector<float>> vecs(N);
        std::vector<int32_t> filt(N);
        for (int i = 0; i < N; i++) {
            ids[i] = i;
            vecs[i] = cfg.vecs.empty() ? std::vector<float>{static_cast<float>(i), 0.f, 0.f, 0.f} : cfg.vecs[i];
            filt[i] = i;
        }

        // write segment (id, vector, filter_col)
        auto wschema = write_schema(cfg.tag_gin_index);
        std::string seg_file = kDir + "/seg.dat";
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(seg_file));
        SegmentWriterOptions wopts;
        SegmentWriter writer(std::move(wfile), 0, wschema, wopts);
        auto chunk = ChunkFactory::new_chunk(ChunkHelper::convert_schema(wschema), N);
        for (int i = 0; i < N; i++) chunk->columns()[0]->as_mutable_ptr()->append_datum(Datum(ids[i]));
        for (int i = 0; i < N; i++) {
            DatumArray a;
            for (float f : vecs[i]) a.emplace_back(Datum(f));
            chunk->columns()[1]->as_mutable_ptr()->append_datum(Datum(a));
        }
        for (int i = 0; i < N; i++) chunk->columns()[2]->as_mutable_ptr()->append_datum(Datum(filt[i]));
        // tag: low-cardinality dict-encoded VARCHAR; "red" for rows 0..3, "blue" for rows 4..7.
        for (int i = 0; i < N; i++) {
            const std::string tag = i < 4 ? "red" : "blue";
            chunk->columns()[3]->as_mutable_ptr()->append_datum(Datum(Slice(tag)));
        }
        ASSERT_OK(writer.init());
        ASSERT_OK(writer.append_chunk(*chunk));
        uint64_t seg_sz = 0, idx_sz = 0, footer = 0;
        ASSERT_OK(writer.finalize(&seg_sz, &idx_sz, &footer));
        auto rschema = read_schema_with_index(cfg.metric, cfg.tag_gin_index);
        ASSIGN_OR_ABORT(auto segment, Segment::open(_fs, FileInfo{seg_file}, 0, rschema));

        // Unique rowset id per test: the TenANN index cache is process-global and keyed by index
        // path; a shared path would serve a stale cached index to later tests (even one whose .vi
        // was deliberately not built).
        static std::atomic<int64_t> rid_seq{2};
        RowsetId rid;
        rid.init(rid_seq.fetch_add(1));
        constexpr int64_t kOwnerTabletId = 12345;
        std::string vi_path =
                cfg.shared_data ? lake::gen_vector_index_path_from_segment_path(seg_file, kOwnerTabletId, kIndexId)
                                : IndexDescriptor::vector_index_file_path(kDir, rid.to_string(), 0, kIndexId);
        if (cfg.build_vi) {
            auto tablet_index = std::make_shared<TabletIndex>();
            TabletIndexPB ipb;
            ipb.set_index_id(kIndexId);
            ipb.set_index_name("vector_index");
            ipb.set_index_type(IndexType::VECTOR);
            ipb.add_col_unique_id(1);
            tablet_index->init_from_pb(ipb);
            tablet_index->add_common_properties("index_type", "hnsw");
            tablet_index->add_common_properties("dim", "4");
            tablet_index->add_common_properties("is_vector_normed", "false");
            tablet_index->add_common_properties("metric_type", cfg.metric);
            tablet_index->add_common_properties("index_build_threshold", "0");
            tablet_index->add_index_properties("efconstruction", "40");
            tablet_index->add_index_properties("m", "16");
            tablet_index->add_search_properties("efsearch", "40");
            std::unique_ptr<VectorIndexWriter> viw;
            VectorIndexWriter::create(tablet_index, vi_path, true, &viw);
            ASSERT_OK(viw->init());
            ASSERT_OK(viw->append(*make_array_column(vecs)));
            uint64_t sz = 0;
            ASSERT_OK(viw->finish(&sz));
            ASSERT_GT(sz, 0);
        }
        ASSERT_EQ(cfg.build_vi, fs::path_exist(vi_path));
        if (cfg.before_scan) {
            cfg.before_scan(vi_path);
        }

        // run SegmentIterator: ANN query [0,0,0,0], k=3, residual predicate filter_col >= 4
        OlapReaderStatistics stats;
        SegmentReadOptions seg_opts;
        seg_opts.fs = _fs;
        seg_opts.stats = &stats;
        seg_opts.tablet_schema = rschema;
        seg_opts.rowset_path = kDir;
        seg_opts.rowsetid = rid;
        if (cfg.shared_data) {
            seg_opts.belonged_to_cloud_native = true;
            seg_opts.segment_vector_index_uid = kOwnerTabletId;
        }

        auto vs = std::make_shared<VectorSearchOption>();
        vs->use_vector_index = true;
        vs->query_vector = cfg.query;
        vs->k = 3;
        vs->k_factor = cfg.k_factor;
        vs->vector_distance_column_name = "__vector_approx_l2_distance";
        vs->vector_column_id = rschema->num_columns();
        vs->vector_slot_id = 100;
<<<<<<< HEAD
        vs->refine_distance = false;
=======
        vs->refine_distance = cfg.refine_distance;
        vs->topk_underfill_rescan = cfg.topk_underfill_rescan;
>>>>>>> e2b7b8cefed... [BugFix][RB-2745] Keep the exact vector paths for selective filters when refine is on (#75022)
        vs->vector_range = cfg.vector_range;
        vs->result_order = cfg.result_order;
        vs->pq_refine_factor = 1.0;
        seg_opts.use_vector_index = true;
        seg_opts.vector_search_option = vs;
        seg_opts.has_predicate_above_iterator = above_predicate;
        seg_opts.enable_predicate_col_late_materialize = pred_col_late_mat;
        seg_opts.pred_tree = std::move(pred_tree);
        seg_opts.delete_predicates = cfg.delete_predicates;
        if (!cfg.deleted_rowids.empty()) {
            seg_opts.is_primary_keys = true;
            seg_opts.version = 1;
            seg_opts.delvec_loader = std::make_shared<FixedDelvecLoader>(cfg.deleted_rowids);
        }
        seg_opts.enable_gin_filter = cfg.tag_gin_index;

        // Activate a global dictionary on the tag column (cid 3) when requested, so _rewrite_predicates
        // rewrites a delete predicate on tag into a global-dict-code (INT) predicate. The maps must outlive
        // the synchronous iterator run below.
        GlobalDictMap tag_global_dict = PaddedGlobalDictBuilder::build(&_mem_pool, {{"red", 1}, {"blue", 2}});
        ColumnIdToGlobalDictMap tag_dictmaps;
        if (cfg.tag_global_dict) {
            tag_dictmaps.emplace(3, &tag_global_dict);
            seg_opts.global_dictmaps = &tag_dictmaps;
        }

        // Optionally register an (unarrived) pushdown runtime filter. A runtime filter post-filters the
        // top-k above the per-segment search, so PRE would under-return -- its presence must route AUTO
        // to exact BRUTE. Unarrived means the read loop's update_range_if_arrived is a no-op, so this
        // only flips the has_runtime_filters() signal. These locals outlive the iterator run below.
        ObjectPool rf_pool;
        RuntimeState rf_state;
        OlapPredicateParser rf_parser(rschema);
        SlotDescriptor rf_slot(0, "filter_col", TYPE_INT_DESC);
        std::shared_ptr<RuntimeFilterProbeDescriptor> rf_desc;
        UnarrivedRuntimeFilterList rf_list;
        RuntimeScanRangePruner rf_pruner;
        if (cfg.with_runtime_filter) {
            TRuntimeFilterDescription rfd;
            rfd.__set_filter_id(1);
            rfd.__set_has_remote_targets(false);
            rfd.__set_build_plan_node_id(0);
            rfd.__set_build_join_mode(TRuntimeFilterBuildJoinMode::BROADCAST);
            rfd.__set_filter_type(TRuntimeFilterBuildType::TOPN_FILTER);
            TExpr col_ref = ExprsTestHelper::create_column_ref_t_expr<TYPE_INT>(3, true);
            rfd.__isset.plan_node_id_to_target_expr = true;
            rfd.plan_node_id_to_target_expr.emplace(0, col_ref);
            rf_desc = std::make_shared<RuntimeFilterProbeDescriptor>();
            ASSERT_OK(rf_desc->init(&rf_pool, rfd, 0, &rf_state));
            rf_list.add_unarrived_rf(rf_desc.get(), &rf_slot, 1);
            rf_pruner = RuntimeScanRangePruner(&rf_parser, rf_list);
            ASSERT_TRUE(rf_pruner.has_runtime_filters());
            seg_opts.enable_join_runtime_filter_pushdown = true;
            seg_opts.runtime_range_pruner = rf_pruner;
        }

        // output id + filter_col so we can assert the predicate held on every returned row
        Schema read_schema;
        auto idf = std::make_shared<Field>(0, "id", get_type_info(TYPE_BIGINT), false);
        idf->set_uid(0);
        read_schema.append(idf);
        auto ff = std::make_shared<Field>(2, "filter_col", get_type_info(TYPE_INT), false);
        ff->set_uid(3);
        read_schema.append(ff);
        if (cfg.with_tag_column) {
            auto tf = std::make_shared<Field>(3, "tag", get_type_info(TYPE_VARCHAR), false);
            tf->set_uid(4);
            read_schema.append(tf);
        }

        auto it = new_segment_iterator(segment, read_schema, seg_opts);
        ASSERT_TRUE(it != nullptr);
        ASSERT_OK(it->init_output_schema({}));
        auto out = ChunkFactory::new_chunk(it->output_schema(), 16);
        auto st = it->get_next(out.get());
        ASSERT_TRUE(st.ok() || st.is_end_of_file()) << "get_next status: " << st.to_string();

        // Output-chunk integrity: every column must be exactly num_rows long. A short column is the
        // chunk-level signature of the crash an upstream ProjectOperator would hit (ColumnRef on a
        // shorter-than-num_rows column) -- e.g. the post-read ANN distance column appended out of sync
        // with a residual-filtered, multi-output-column read.
        for (size_t c = 0; c < out->num_columns(); c++) {
            ASSERT_EQ(out->get_column_by_index(c)->size(), out->num_rows())
                    << "output chunk column " << c << " size != num_rows (" << out->num_rows() << ")";
        }

        // Correctness (all paths): every returned row satisfies the residual predicate (filter_col>=4).
        // Returns the returned ids (ascending -- rows are emitted in rowid order) so each test asserts the
        // exact set. PRE returns the k=3 nearest matching {4,5,6}; brute (no upstream TopN in this UT)
        // returns ALL matching {4,5,6,7}. Without the filter the ANN would pick rows 0,1,2 (filter_col<4).
        const auto* idcol = down_cast<const Int64Column*>(out->get_column_by_index(0).get());
        const auto* fcol = down_cast<const Int32Column*>(out->get_column_by_index(1).get());
        std::vector<int64_t> got;
        for (size_t i = 0; i < out->num_rows(); i++) {
            EXPECT_GE(fcol->get_data()[i], cfg.min_filter_col) << "returned row violates the residual predicate";
            got.push_back(idcol->get_data()[i]);
        }
        // The ANN distance column is appended to the output chunk after the declared output columns.
        // Expose its values so metric regressions (cosine scored as L2) are visible: ids alone cannot
        // catch them when every candidate is returned anyway.
        if (out->num_columns() == read_schema.num_fields() + 1) {
            const auto* dcol = down_cast<const FloatColumn*>(out->get_column_by_index(read_schema.num_fields()).get());
            result->distances.assign(dcol->get_data().begin(), dcol->get_data().end());
        }
        it->close();
        result->ids = got;
        result->load_ns = stats.vector_index_load_ns;
        result->vector_stage_ns = stats.get_row_ranges_by_vector_index_timer;
        // vector_search_timer accumulates ONLY inside the ANN search block; it stays exactly 0 when the
        // cardinality short-circuit skipped the search (a deterministic marker, not a timing assertion).
        result->search_ns = stats.vector_search_timer;
        // raw_rows_read accumulates ONLY in the read loop's _read (the residual-bitmap evaluation reads
        // through raw column iterators and does not count) -- so it equals the number of rows the read
        // loop actually fetched: the deterministic marker for brute pre-narrowing.
        result->raw_rows_read = static_cast<int64_t>(stats.raw_rows_read);
        result->del_pruned = stats.rows_del_predicate_zone_map_pruned;
        result->del_filtered = stats.rows_del_filtered;
        result->gin_filtered = stats.rows_gin_filtered;
        result->bitmap_filtered = stats.rows_bitmap_index_filtered;
        result->del_vec_filtered = stats.rows_del_vec_filtered;
        result->vector_filtered = stats.rows_vector_index_filtered;
        result->cache_hit = stats.vector_index_cache_hit_count;
        result->cache_miss = stats.vector_index_cache_miss_count;
        result->index_read_ns = stats.vector_index_read_file_ns;
    }
};

// Builds an AND(pred_tree) holding a single column predicate `filter_col >= 4`. The caller owns
// `pred` (the tree stores a raw pointer), so it must outlive the run_residual_case() call.
static PredicateTree make_ge4_tree(std::unique_ptr<ColumnPredicate>& pred) {
    pred.reset(new_column_ge_predicate(get_type_info(TYPE_INT), 2, "4"));
    return single_node_tree(pred.get());
}

TEST_F(VectorResidualPrefilterTest, residual_predicate_prefilters_ann) {
    // filter_col >= 4 (single column, immediate). default config, no above-iterator predicate -> PRE
    // (filtered ANN). Returns exactly the k=3 nearest matching rows; id 7 (matching but farther) is
    // dropped by the segment-level k-limit.
    std::unique_ptr<ColumnPredicate> pred;
    ResidualCaseResult res;
    run_residual_case(make_ge4_tree(pred), /*above_predicate=*/false, &res);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{4, 5, 6}));
    // The .vi is new to the cache: the search the four candidates need reads it.
    EXPECT_GT(res.search_ns, 0);
    EXPECT_EQ(res.cache_miss, 1);
    EXPECT_GT(res.index_read_ns, 0);
}

TEST_F(VectorResidualPrefilterTest, shared_data_ann_uses_segment_filesystem) {
    ResidualCaseConfig cfg;
    cfg.shared_data = true;
    std::unique_ptr<ColumnPredicate> pred;
    ResidualCaseResult res;
    run_residual_case(make_ge4_tree(pred), /*above_predicate=*/false, &res, /*pred_col_late_mat=*/false, &cfg);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{4, 5, 6}));
}

TEST_F(VectorResidualPrefilterTest, delete_predicate_preapplied_before_ann_topk) {
    // No residual predicate (pure ANN top-k), but a delete predicate removes the rows the search ranks
    // first. vecs[i] = {i,0,0,0}, query [0,0,0,0] -> dist = i^2, so k=3 nearest are 0,1,2; delete id < 2.
    // Fixed: the search ranks live rows only -> {2,3,4}. Buggy: it picks {0,1,2}, the read loop drops the
    // deleted 0,1 afterwards, and only {2} comes back (under-return).
    std::unique_ptr<ColumnPredicate> del_pred(new_column_lt_predicate(get_type_info(TYPE_BIGINT), 0, "2"));
    ResidualCaseConfig cfg;
    cfg.min_filter_col = 0; // no residual constraint on filter_col; assert only the returned id set
    ConjunctivePredicates conj;
    conj.add(del_pred.get());
    cfg.delete_predicates.add(conj);

    ResidualCaseResult res;
    run_residual_case(PredicateTree{}, /*above_predicate=*/false, &res, /*pred_col_late_mat=*/false, &cfg);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{2, 3, 4})) << "deleted rows must not starve live rows in the top-k";
    // The pre-apply removed rows 0 and 1; they must be attributed to rows_del_filtered (DeleteFilterRows in
    // the profile) even though the read loop's per-chunk delete filter is skipped on this path.
    EXPECT_EQ(res.del_filtered, 2) << "delete pre-apply must count the rows it removed";
}

TEST_F(VectorResidualPrefilterTest, delete_preapplied_short_circuit_bounds_topk) {
    // Pure ANN (no residual) + a delete predicate removing ids < 4 -> live set {4,5,6,7}, cardinality 4.
    // _apply_del_predicate folds the survivors into _scan_range and the vector stage treats them as
    // pre-narrowed, so the sparse-ratio gate (0.5*8 = 4) fires and rescans exactly. The rescan must return
    // the k=3 nearest LIVE rows {4,5,6}: not all 4 live rows (bounded-k), and not the nearer deleted rows
    // {0,1,2,3} (deletes pre-applied). Exercises both new paths together.
    double saved = config::vector_index_brute_selectivity_threshold;
    config::vector_index_brute_selectivity_threshold = 0.5;
    DeferOp restore([&] { config::vector_index_brute_selectivity_threshold = saved; });

    std::unique_ptr<ColumnPredicate> del_pred(new_column_lt_predicate(get_type_info(TYPE_BIGINT), 0, "4"));
    ResidualCaseConfig cfg;
    cfg.min_filter_col = 0; // no residual constraint; assert only the returned id set
    ConjunctivePredicates conj;
    conj.add(del_pred.get());
    cfg.delete_predicates.add(conj);

    ResidualCaseResult res;
    run_residual_case(PredicateTree{}, /*above_predicate=*/false, &res, /*pred_col_late_mat=*/false, &cfg);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{4, 5, 6})) << "rescan must bound to the k nearest live rows";
    EXPECT_EQ(res.search_ns, 0) << "sparse-ratio gate should have short-circuited the search";
}

// Primary-key deletes are excluded from the vector candidates before ANN searches or exact scoring.
// vecs[i] = {i,0,0,0}, query [0,0,0,0] -> dist = i^2, k = 3.
TEST_F(VectorResidualPrefilterTest, delete_vector_excluded_from_ann_topk) {
    // The two nearest rows are deleted: the top-3 is the three nearest live rows, not {0,1,2} minus deletes.
    ResidualCaseConfig cfg;
    cfg.min_filter_col = 0;
    cfg.deleted_rowids = {0, 1};
    ResidualCaseResult res;
    run_residual_case(PredicateTree{}, /*above_predicate=*/false, &res, /*pred_col_late_mat=*/false, &cfg);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{2, 3, 4}));
    EXPECT_EQ(res.distances, (std::vector<float>{4.f, 9.f, 16.f}));
    EXPECT_EQ(res.del_vec_filtered, 2);
}

TEST_F(VectorResidualPrefilterTest, delete_vector_with_residual_predicate) {
    // filter_col >= 4 matches {4..7}; row 4 is deleted, so the residual runs over live rows only and the
    // top-3 is {5,6,7}.
    std::unique_ptr<ColumnPredicate> pred;
    ResidualCaseConfig cfg;
    cfg.deleted_rowids = {4};
    ResidualCaseResult res;
    run_residual_case(make_ge4_tree(pred), /*above_predicate=*/false, &res, /*pred_col_late_mat=*/false, &cfg);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{5, 6, 7}));
    EXPECT_EQ(res.del_vec_filtered, 1);
    EXPECT_EQ(res.vector_filtered, 4) << "the residual drops live rows {0,1,2,3}";
}

TEST_F(VectorResidualPrefilterTest, delete_vector_removes_every_residual_match) {
    // Every row matching filter_col >= 4 is deleted: nothing to search, nothing returned.
    std::unique_ptr<ColumnPredicate> pred;
    ResidualCaseConfig cfg;
    cfg.deleted_rowids = {4, 5, 6, 7};
    ResidualCaseResult res;
    run_residual_case(make_ge4_tree(pred), /*above_predicate=*/false, &res, /*pred_col_late_mat=*/false, &cfg);
    EXPECT_TRUE(res.ids.empty());
}

TEST_F(VectorResidualPrefilterTest, delete_vector_with_k_live_rows) {
    // A probed index must still accept deferred deletes. The k live rows are scored without loading the .vi.
    const bool saved_defer_deletes = config::apply_del_vec_after_all_index_filter;
    config::apply_del_vec_after_all_index_filter = true;
    DeferOp restore([&] { config::apply_del_vec_after_all_index_filter = saved_defer_deletes; });
    ResidualCaseConfig cfg;
    cfg.min_filter_col = 0;
    cfg.deleted_rowids = {0, 1, 2, 3, 4};
    ResidualCaseResult res;
    run_residual_case(PredicateTree{}, /*above_predicate=*/false, &res, /*pred_col_late_mat=*/false, &cfg);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{5, 6, 7}));
    EXPECT_EQ(res.del_vec_filtered, 5);
    EXPECT_EQ(res.search_ns, 0);
    EXPECT_EQ(res.cache_miss, 0);
    EXPECT_EQ(res.index_read_ns, 0);
}

TEST_F(VectorResidualPrefilterTest, delete_vector_range_search) {
    // dist = i^2 <= 9 keeps {0,1,2,3}; row 1 is deleted.
    ResidualCaseConfig cfg;
    cfg.min_filter_col = 0;
    cfg.vector_range = 9.0;
    cfg.deleted_rowids = {1};
    ResidualCaseResult res;
    run_residual_case(PredicateTree{}, /*above_predicate=*/false, &res, /*pred_col_late_mat=*/false, &cfg);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{0, 2, 3}));
    EXPECT_EQ(res.distances, (std::vector<float>{0.f, 4.f, 9.f}));
}

TEST_F(VectorResidualPrefilterTest, delete_vector_brute_force_fallback) {
    // No .vi: brute force reads every row of the scan range, so the delete vector is applied to it first. It
    // returns every live row with its distance (the TopN above the scan cuts k), and never a deleted one.
    ResidualCaseConfig cfg;
    cfg.min_filter_col = 0;
    cfg.build_vi = false;
    cfg.deleted_rowids = {0, 1};
    ResidualCaseResult res;
    run_residual_case(PredicateTree{}, /*above_predicate=*/false, &res, /*pred_col_late_mat=*/false, &cfg);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{2, 3, 4, 5, 6, 7}));
    EXPECT_EQ(res.del_vec_filtered, 2);
}

TEST_F(VectorResidualPrefilterTest, delete_on_global_dict_column_preapplied) {
    // #1 regression. With a global dictionary on the low-cardinality VARCHAR tag column, _rewrite_predicates
    // rewrites a delete predicate on tag into a global-dict-code (INT) predicate. If deletes were applied
    // AFTER that rewrite (the bug), the INT predicate would be evaluated against the raw string column and
    // crash / mis-filter. _apply_del_predicate runs BEFORE the rewrite, on the original string predicate, so
    // it must never crash and must produce the correct survivors. tag='red' on rows 0..3 -> deletes 0..3 ->
    // live {4,5,6,7}; k=3 nearest live -> {4,5,6}.
    std::unique_ptr<ColumnPredicate> del_pred(new_column_eq_predicate(get_type_info(TYPE_VARCHAR), 3, "red"));
    ResidualCaseConfig cfg;
    cfg.min_filter_col = 0;
    cfg.with_tag_column = true;
    cfg.tag_global_dict = true;
    ConjunctivePredicates conj;
    conj.add(del_pred.get());
    cfg.delete_predicates.add(conj);

    ResidualCaseResult res;
    run_residual_case(PredicateTree{}, /*above_predicate=*/false, &res, /*pred_col_late_mat=*/false, &cfg);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{4, 5, 6}))
            << "global-dict delete column must be pre-applied on raw values, not crash on a dict-code predicate";
}

TEST_F(VectorResidualPrefilterTest, delete_zone_map_prunes_scan) {
    // #B (zone-map page prune). A delete predicate whose value is outside the id column's zone map
    // (id >= 1000; ids are 0..7) matches nothing, so the prune skips the row-level delete evaluation for the
    // whole page: every row survives with zero eval reads (del_pruned == 8), and the ANN top-k is unaffected
    // -> {0,1,2}. Distinguishes "pruned the scan" from "scanned all and found nothing to delete".
    std::unique_ptr<ColumnPredicate> del_pred(new_column_ge_predicate(get_type_info(TYPE_BIGINT), 0, "1000"));
    ResidualCaseConfig cfg;
    cfg.min_filter_col = 0;
    ConjunctivePredicates conj;
    conj.add(del_pred.get());
    cfg.delete_predicates.add(conj);

    ResidualCaseResult res;
    run_residual_case(PredicateTree{}, /*above_predicate=*/false, &res, /*pred_col_late_mat=*/false, &cfg);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{0, 1, 2}));
    EXPECT_EQ(res.del_pruned, 8) << "zone map must prune the whole page from the row-level delete scan";
    EXPECT_EQ(res.del_filtered, 0) << "nothing was deleted, so no rows are attributed to rows_del_filtered";
}

TEST_F(VectorResidualPrefilterTest, delete_multi_column_conjunct_preapplied) {
    // #B safety. A multi-column conjunct delete (id < 6 AND tag = 'blue'). The per-column zone-map prune is a
    // conservative superset (it ORs the columns), but the row-level eval applies the real AND, so only rows
    // matching BOTH are deleted: id<6 = {0..5}, tag='blue' = {4..7}, AND = {4,5}. Live = {0,1,2,3,6,7};
    // k=3 nearest -> {0,1,2}. (If the conjunct were mistakenly widened to OR, everything would be deleted.)
    std::unique_ptr<ColumnPredicate> id_lt6(new_column_lt_predicate(get_type_info(TYPE_BIGINT), 0, "6"));
    std::unique_ptr<ColumnPredicate> tag_blue(new_column_eq_predicate(get_type_info(TYPE_VARCHAR), 3, "blue"));
    ResidualCaseConfig cfg;
    cfg.min_filter_col = 0;
    cfg.with_tag_column = true;
    ConjunctivePredicates conj;
    conj.add(id_lt6.get());
    conj.add(tag_blue.get());
    cfg.delete_predicates.add(conj);

    ResidualCaseResult res;
    run_residual_case(PredicateTree{}, /*above_predicate=*/false, &res, /*pred_col_late_mat=*/false, &cfg);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{0, 1, 2}))
            << "multi-column conjunct must delete only rows matching all its columns";
}

TEST_F(VectorResidualPrefilterTest, fractional_k_factor_clamps_k_to_one) {
    // k * k_factor truncates to 0 here (3 * 0.3 = 0.9 -> 0); the ctor clamps k to >= 1 so the search still
    // returns the single nearest row instead of an empty result. Pure ANN, no residual/delete.
    ResidualCaseConfig cfg;
    cfg.min_filter_col = 0;
    cfg.k_factor = 0.3;
    ResidualCaseResult res;
    run_residual_case(PredicateTree{}, /*above_predicate=*/false, &res, /*pred_col_late_mat=*/false, &cfg);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{0})) << "clamped k=1 must return the nearest row, not an empty set";
}

TEST_F(VectorResidualPrefilterTest, residual_above_predicate_routes_to_brute_when_fallback_enabled) {
    // A predicate is evaluated above the iterator -> the resolver must route to exact brute-force
    // when the underfill fallback is enabled: a segment-level ANN k-limit would under-return. Brute
    // returns ALL matching rows {4,5,6,7}; PRE would return only {4,5,6}. Brute pre-narrowing must
    // confine the read loop to the 4 surviving rows (raw_rows_read), not the full 8-row segment.
    std::unique_ptr<ColumnPredicate> pred;
    ResidualCaseResult res;
    run_residual_case(make_ge4_tree(pred), /*above_predicate=*/true, &res);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{4, 5, 6, 7}));
    EXPECT_EQ(res.raw_rows_read, 4) << "brute read loop was not narrowed to the residual survivors";
    EXPECT_EQ(res.search_ns, 0) << "above-iterator predicate should have routed to brute-force";
}

TEST_F(VectorResidualPrefilterTest, above_predicate_allows_ann_when_fallback_disabled) {
    config::enable_vector_index_topk_underfill_fallback = false;

    ResidualCaseConfig cfg;
    cfg.min_filter_col = 0;
    ResidualCaseResult res;
    run_residual_case(PredicateTree{}, /*above_predicate=*/true, &res, /*pred_col_late_mat=*/false, &cfg);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{0, 1, 2}));
    EXPECT_GT(res.search_ns, 0) << "disabled underfill fallback should allow ANN with an above-iterator predicate";
}

TEST_F(VectorResidualPrefilterTest, residual_runtime_filter_routes_to_brute_when_fallback_enabled) {
    // A runtime filter is evaluated above the per-segment top-k search, so even though
    // `filter_col >= 4` is a plain in-iterator residual (which alone would PRE-filter), the presence of
    // a runtime filter must route AUTO to exact BRUTE when the underfill fallback is enabled -- and brute
    // must still pre-narrow the read loop by the residual. Markers: brute returns ALL matching rows
    // {4,5,6,7} (PRE would return the k=3 nearest {4,5,6}), and the read loop touches only the 4 residual
    // survivors, not the full 8-row segment.
    std::unique_ptr<ColumnPredicate> pred;
    ResidualCaseResult res;
    ResidualCaseConfig cfg;
    cfg.with_runtime_filter = true;
    run_residual_case(make_ge4_tree(pred), /*above_predicate=*/false, &res, /*pred_col_late_mat=*/false, &cfg);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{4, 5, 6, 7})) << "a runtime filter must route AUTO to BRUTE, not PRE";
    EXPECT_EQ(res.raw_rows_read, 4) << "brute read loop was not narrowed by the residual under a runtime filter";
    EXPECT_EQ(res.search_ns, 0) << "runtime filter should have routed to brute-force";
}

TEST_F(VectorResidualPrefilterTest, runtime_filter_allows_ann_when_fallback_disabled) {
    config::enable_vector_index_topk_underfill_fallback = false;

    std::unique_ptr<ColumnPredicate> pred;
    ResidualCaseResult res;
    ResidualCaseConfig cfg;
    cfg.with_runtime_filter = true;
    run_residual_case(make_ge4_tree(pred), /*above_predicate=*/false, &res, /*pred_col_late_mat=*/false, &cfg);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{4, 5, 6}));
    EXPECT_GT(res.search_ns, 0) << "disabled underfill fallback should allow ANN with a runtime filter";
}

TEST_F(VectorResidualPrefilterTest, residual_or_predicate_prefilters_ann) {
    // filter_col = 4 OR filter_col = 6 -- an OR compound, NOT present in the immediate-column map.
    // The whole-tree bitmap must evaluate it; the old immediate-map path ignores the OR, so the ANN
    // top-k (rows 0,1,2) post-filters to nothing (the Gap2 under-return). Matching rows are {4,6};
    // PRE returns both (k=3, only 2 match).
    std::unique_ptr<ColumnPredicate> eq4(new_column_eq_predicate(get_type_info(TYPE_INT), 2, "4"));
    std::unique_ptr<ColumnPredicate> eq6(new_column_eq_predicate(get_type_info(TYPE_INT), 2, "6"));
    ResidualCaseResult res;
    run_residual_case(or_tree(eq4.get(), eq6.get()), /*above_predicate=*/false, &res);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{4, 6}));
}

TEST_F(VectorResidualPrefilterTest, residual_with_predicate_col_late_materialize) {
    // Reproduces the cluster SIGSEGV: a residual predicate + predicate-column late materialization
    // (enable_predicate_col_late_materialize -- set from query_options on a real cluster, default-off in
    // UTs, which is why earlier UTs missed this) + a multi-output-column read (id + filter_col). The ANN
    // distance column is appended after the read; on this path the output chunk ends up mis-sized and an
    // upstream ColumnRef dereferences a short column. Expect no crash, every column == num_rows, and the
    // k=3 nearest matching rows {4,5,6}.
    std::unique_ptr<ColumnPredicate> pred;
    ResidualCaseResult res;
    run_residual_case(make_ge4_tree(pred), /*above_predicate=*/false, &res, /*pred_col_late_mat=*/true);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{4, 5, 6}));
    EXPECT_GT(res.load_ns, 0);
    EXPECT_GT(res.vector_stage_ns, 0);
}

// `filter_col >= <value>` variant of make_ge4_tree, for the short-circuit cardinality cases.
static PredicateTree make_ge_tree(std::unique_ptr<ColumnPredicate>& pred, const char* value) {
    pred.reset(new_column_ge_predicate(get_type_info(TYPE_INT), 2, value));
    return single_node_tree(pred.get());
}

// `tag = / != <value>` on the dict-encoded VARCHAR tag column (cid 3) -- the residual shape the
// ColumnPredicateRewriter rewrites into a dict-code predicate before the vector stage.
static PredicateTree make_tag_tree(std::unique_ptr<ColumnPredicate>& pred, bool eq, const char* value) {
    pred.reset(eq ? new_column_eq_predicate(get_type_info(TYPE_VARCHAR), 3, value)
                  : new_column_ne_predicate(get_type_info(TYPE_VARCHAR), 3, value));
    return single_node_tree(pred.get());
}

TEST_F(VectorResidualPrefilterTest, exact_rescan_nonfinite_distance_ranked_worst) {
    // filter_col >= 6 -> candidates {6,7}, cardinality 2 <= k -> short-circuit exact rescan through
    // _brute_force_distance_column. Row 6's huge component makes its squared L2 distance overflow to +Inf --
    // a non-finite distance that would poison the raw-float top-k heap. The guard maps it to the sentinel so
    // every returned distance is finite. (A finite-but-huge value is used instead of NaN so the .vi build,
    // which indexes every row, does not have to tolerate NaN; the short-circuit bypasses the HNSW search.)
    ResidualCaseResult res;
    ResidualCaseConfig cfg;
    cfg.vecs.assign(8, {});
    for (int i = 0; i < 8; i++) {
        cfg.vecs[i] = {static_cast<float>(i), 0.f, 0.f, 0.f};
    }
    cfg.vecs[6] = {1e20f, 0.f, 0.f, 0.f}; // (1e20)^2 = 1e40 > FLT_MAX -> Inf distance
    std::unique_ptr<ColumnPredicate> pred;
    run_residual_case(make_ge_tree(pred, "6"), /*above_predicate=*/false, &res, /*pred_col_late_mat=*/false, &cfg);
    EXPECT_EQ(res.search_ns, 0) << "cardinality <= k must short-circuit into the exact rescan";
    ASSERT_FALSE(res.distances.empty());
    for (float d : res.distances) {
        EXPECT_TRUE(std::isfinite(d)) << "a non-finite distance leaked into the exact-rescan result";
    }
}

TEST_F(VectorResidualPrefilterTest, cardinality_below_k_short_circuits_search) {
    // filter_col >= 6 -> candidate bitmap {6,7}, cardinality 2 < k=3. A top-k over <= k candidates must
    // return every candidate, so the filtered ANN search is a logical no-op: the short-circuit gate
    // skips it and scores the candidates exactly. Expect all candidates and NO search issued
    // (vector_search_timer accumulates only inside the search block -> exactly 0 when skipped).
    std::unique_ptr<ColumnPredicate> pred;
    ResidualCaseResult res;
    run_residual_case(make_ge_tree(pred, "6"), /*above_predicate=*/false, &res);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{6, 7}));
    EXPECT_EQ(res.search_ns, 0) << "filtered ANN search ran despite cardinality < k";
    // Probed before the filters, the index is never read for candidates scored exactly.
    EXPECT_EQ(res.cache_hit, 0);
    EXPECT_EQ(res.cache_miss, 0) << "the .vi was read although the candidates were scored exactly";
    EXPECT_EQ(res.index_read_ns, 0);
}

TEST_F(VectorResidualPrefilterTest, refine_scores_candidates_below_k_exactly) {
    // RB-2745: same 2 candidates {6,7}, with refine on. A filtered search over them can return fewer (truncated
    // to none here) and refine only re-ranks what the scan returns, so they must be scored exactly as without
    // refine. The underfill rescan is off so that it cannot hide the miss.
    config::enable_vector_index_topk_underfill_fallback = false;
    TruncateAnnResult truncate(0);
    ResidualCaseConfig cfg;
    cfg.refine_distance = true;
    std::unique_ptr<ColumnPredicate> pred;
    ResidualCaseResult res;
    run_residual_case(make_ge_tree(pred, "6"), /*above_predicate=*/false, &res, /*pred_col_late_mat=*/false, &cfg);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{6, 7}));
    EXPECT_EQ(res.search_ns, 0) << "refine ran the filtered search over fewer candidates than k";
    EXPECT_TRUE(res.distances.empty()) << "refine must not append the BE distance column";
}

TEST_F(VectorResidualPrefilterTest, refine_above_predicate_reads_without_index_when_fallback_enabled) {
    // A predicate above the iterator can drop the per-segment top-k {0,1,2}. With the underfill fallback on, refine
    // must read every row without the index and leave the top-k to the TopN above, which recomputes the distance
    // after that predicate.
    ResidualCaseConfig cfg;
    cfg.refine_distance = true;
    cfg.min_filter_col = 0;
    ResidualCaseResult res;
    run_residual_case(PredicateTree{}, /*above_predicate=*/true, &res, /*pred_col_late_mat=*/false, &cfg);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{0, 1, 2, 3, 4, 5, 6, 7}));
    EXPECT_EQ(res.search_ns, 0) << "refine searched the index although rows are dropped above the iterator";
}

TEST_F(VectorResidualPrefilterTest, refine_above_predicate_with_residual_reads_matching_rows_without_index) {
    // Same, with a residual on the iterator: the read still applies it, and returns every matching row instead of
    // the filtered top-k {4,5,6}.
    ResidualCaseConfig cfg;
    cfg.refine_distance = true;
    std::unique_ptr<ColumnPredicate> pred;
    ResidualCaseResult res;
    run_residual_case(make_ge4_tree(pred), /*above_predicate=*/true, &res, /*pred_col_late_mat=*/false, &cfg);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{4, 5, 6, 7}));
    EXPECT_EQ(res.search_ns, 0);
}

TEST_F(VectorResidualPrefilterTest, refine_above_predicate_keeps_ann_when_fallback_disabled) {
    config::enable_vector_index_topk_underfill_fallback = false;
    ResidualCaseConfig cfg;
    cfg.refine_distance = true;
    cfg.min_filter_col = 0;
    ResidualCaseResult res;
    run_residual_case(PredicateTree{}, /*above_predicate=*/true, &res, /*pred_col_late_mat=*/false, &cfg);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{0, 1, 2}));
    EXPECT_GT(res.search_ns, 0);
}

TEST_F(VectorResidualPrefilterTest, exact_rescan_uses_contiguous_array_read) {
    int size_reads = 0;
    int sparse_reads = 0;
    SyncPoint::GetInstance()->SetCallBack("ArrayColumnIterator::next_batch:size", [&](void*) { ++size_reads; });
    SyncPoint::GetInstance()->SetCallBack("ArrayColumnIterator::next_batch:sparse", [&](void*) { ++sparse_reads; });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp cleanup([] {
        SyncPoint::GetInstance()->ClearCallBack("ArrayColumnIterator::next_batch:size");
        SyncPoint::GetInstance()->ClearCallBack("ArrayColumnIterator::next_batch:sparse");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    std::unique_ptr<ColumnPredicate> pred;
    ResidualCaseResult res;
    run_residual_case(make_ge_tree(pred, "6"), /*above_predicate=*/false, &res);

    EXPECT_EQ(res.ids, (std::vector<int64_t>{6, 7}));
    EXPECT_EQ(res.search_ns, 0) << "cardinality short-circuit did not reach exact rescan";
    EXPECT_EQ(size_reads, 1) << "exact rescan must preserve the array iterator's 64-bit element ordinal";
    EXPECT_EQ(sparse_reads, 0) << "sparse array reads truncate flattened element ordinals to rowid_t";
}

TEST_F(VectorResidualPrefilterTest, cardinality_equal_k_short_circuits_search) {
    // Boundary: filter_col >= 5 -> cardinality 3 == k=3. The gate is <=, so the search is still a no-op
    // (all 3 candidates must be returned) and must be skipped.
    std::unique_ptr<ColumnPredicate> pred;
    ResidualCaseResult res;
    run_residual_case(make_ge_tree(pred, "5"), /*above_predicate=*/false, &res);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{5, 6, 7}));
    EXPECT_EQ(res.search_ns, 0) << "filtered ANN search ran despite cardinality == k";
}

TEST_F(VectorResidualPrefilterTest, sparse_ratio_short_circuits_search) {
    // Ratio leg: threshold 0.5 over the 8-row segment allows up to 4 candidates. filter_col >= 4 ->
    // cardinality 4 > k=3 (the <=k leg does NOT fire) but 4 <= 0.5*8 -> the ratio leg skips the search.
    // The exact rescan bounds its result to the k=3 nearest {4,5,6} (matching the HNSW path's per-segment
    // k contract, and bounding the rescan's memory); the upstream TopN cuts to k anyway. It is NOT all 4
    // candidates. Both are exact for the rows returned.
    double saved = config::vector_index_brute_selectivity_threshold;
    config::vector_index_brute_selectivity_threshold = 0.5;
    DeferOp restore([&] { config::vector_index_brute_selectivity_threshold = saved; });
    std::unique_ptr<ColumnPredicate> pred;
    ResidualCaseResult res;
    run_residual_case(make_ge_tree(pred, "4"), /*above_predicate=*/false, &res);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{4, 5, 6}));
    EXPECT_EQ(res.search_ns, 0) << "filtered ANN search ran despite ratio gate";
}

TEST_F(VectorResidualPrefilterTest, gin_narrowed_scope_short_circuits_search) {
    // tag = 'blue' is resolved by the GIN index on tag and erased from pred_tree, so the vector stage sees
    // an empty pred_tree over a range already narrowed to {4,5,6,7}. That range must still count as
    // pre-narrowed: with threshold 0.5 over 8 rows, cardinality 4 <= 4 fires the ratio leg and the
    // candidates are scored exactly. Before the fix the empty pred_tree made the stage treat the range as
    // unfiltered and run the filtered HNSW search, which can under-return on a sparse range.
    double saved = config::vector_index_brute_selectivity_threshold;
    config::vector_index_brute_selectivity_threshold = 0.5;
    DeferOp restore([&] { config::vector_index_brute_selectivity_threshold = saved; });
    ResidualCaseConfig cfg;
    cfg.with_tag_column = true;
    cfg.tag_gin_index = true;
    std::unique_ptr<ColumnPredicate> pred;
    ResidualCaseResult res;
    run_residual_case(make_tag_tree(pred, /*eq=*/true, "blue"), /*above_predicate=*/false, &res,
                      /*pred_col_late_mat=*/false, &cfg);
    EXPECT_EQ(res.gin_filtered, 4) << "the GIN index must have resolved tag = 'blue', not the residual path";
    EXPECT_EQ(res.ids, (std::vector<int64_t>{4, 5, 6}));
    EXPECT_EQ(res.search_ns, 0) << "a GIN-narrowed range was not treated as pre-narrowed";
    EXPECT_EQ(res.cache_miss, 0) << "the .vi was read although the candidates were scored exactly";
    EXPECT_EQ(res.index_read_ns, 0);
}

TEST_F(VectorResidualPrefilterTest, index_load_wait_timeout_scores_candidates_exactly) {
    // Another reader holds this .vi in loading when the scan probes it. The probe does not wait; the search the
    // four candidates need does, times out, and the candidates are scored exactly instead.
    auto* cache = StorageEnv::GetInstance()->vector_index_cache();
    ASSERT_NE(nullptr, cache);
    const int32_t saved_timeout = config::vector_index_cache_loading_wait_timeout_ms;
    config::vector_index_cache_loading_wait_timeout_ms = 50;
    DeferOp restore([&] { config::vector_index_cache_loading_wait_timeout_ms = saved_timeout; });

    std::promise<void> loading;
    std::promise<void> release;
    std::shared_future<void> released = release.get_future().share();
    std::thread other_reader;
    DeferOp join([&] {
        release.set_value();
        if (other_reader.joinable()) {
            other_reader.join();
        }
    });
    ResidualCaseConfig cfg;
    cfg.before_scan = [&](const std::string& vi_path) {
        other_reader = std::thread([&, vi_path] {
            // The loader fails once released, which leaves the entry empty again.
            auto r = cache->GetOrCreateForQuery(
                    tenann::CacheKey(vi_path),
                    [&]() -> tenann::IndexRef {
                        loading.set_value();
                        released.wait();
                        return nullptr;
                    },
                    /*wait_for_loading=*/true);
            (void)r;
        });
        loading.get_future().wait();
    };
    std::unique_ptr<ColumnPredicate> pred;
    ResidualCaseResult res;
    run_residual_case(make_ge4_tree(pred), /*above_predicate=*/false, &res, /*pred_col_late_mat=*/false, &cfg);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{4, 5, 6}));
    EXPECT_EQ(res.search_ns, 0) << "the search ran without the index";
    EXPECT_EQ(res.cache_miss, 1);
    EXPECT_EQ(res.index_read_ns, 0);
}

TEST_F(VectorResidualPrefilterTest, index_load_wait_timeout_range_search_scores_segment_exactly) {
    // No filter narrows the candidates: when the wait for another reader of the .vi times out, every row of the
    // segment is scored exactly and the radius still applies. dist = i^2 <= 9 keeps {0,1,2,3}.
    auto* cache = StorageEnv::GetInstance()->vector_index_cache();
    ASSERT_NE(nullptr, cache);
    const int32_t saved_timeout = config::vector_index_cache_loading_wait_timeout_ms;
    config::vector_index_cache_loading_wait_timeout_ms = 50;
    DeferOp restore([&] { config::vector_index_cache_loading_wait_timeout_ms = saved_timeout; });

    std::promise<void> loading;
    std::promise<void> release;
    std::shared_future<void> released = release.get_future().share();
    std::thread other_reader;
    DeferOp join([&] {
        release.set_value();
        if (other_reader.joinable()) {
            other_reader.join();
        }
    });
    ResidualCaseConfig cfg;
    cfg.min_filter_col = 0;
    cfg.vector_range = 9.0;
    cfg.before_scan = [&](const std::string& vi_path) {
        other_reader = std::thread([&, vi_path] {
            auto r = cache->GetOrCreateForQuery(
                    tenann::CacheKey(vi_path),
                    [&]() -> tenann::IndexRef {
                        loading.set_value();
                        released.wait();
                        return nullptr;
                    },
                    /*wait_for_loading=*/true);
            (void)r;
        });
        loading.get_future().wait();
    };
    ResidualCaseResult res;
    run_residual_case(PredicateTree{}, /*above_predicate=*/false, &res, /*pred_col_late_mat=*/false, &cfg);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{0, 1, 2, 3}));
    EXPECT_EQ(res.distances, (std::vector<float>{0.f, 1.f, 4.f, 9.f}));
    EXPECT_EQ(res.search_ns, 0) << "the search ran without the index";
    EXPECT_EQ(res.cache_miss, 1);
    EXPECT_EQ(res.index_read_ns, 0);
}

// Cuts one content byte from the .vi and keeps its footer, which then no longer matches the size: an incomplete .vi.
static void make_vector_index_file_incomplete(const std::shared_ptr<FileSystem>& fs, const std::string& vi_path) {
    ASSIGN_OR_ABORT(auto file, fs->new_random_access_file(vi_path));
    ASSIGN_OR_ABORT(auto bytes, file->read_all());
    ASSERT_GT(bytes.size(), VectorIndexFileFooter::kSize);
    const size_t content_length = bytes.size() - VectorIndexFileFooter::kSize;
    WritableFileOptions opts{.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE};
    ASSIGN_OR_ABORT(auto wf, fs->new_writable_file(opts, vi_path));
    ASSERT_OK(wf->append(bytes.substr(0, content_length - 1) + bytes.substr(content_length)));
    ASSERT_OK(wf->close());
}

TEST_F(VectorResidualPrefilterTest, incomplete_index_unread_when_candidates_are_scored_exactly) {
    // filter_col >= 6 leaves 2 <= k candidates: they are scored exactly and the .vi, footer included, is never read.
    int footer_checks = 0;
    SyncPoint::GetInstance()->SetCallBack("VectorIndexReaderFactory::check_vector_index_file",
                                          [&](void*) { ++footer_checks; });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp cleanup([] {
        SyncPoint::GetInstance()->ClearCallBack("VectorIndexReaderFactory::check_vector_index_file");
        SyncPoint::GetInstance()->DisableProcessing();
    });
    ResidualCaseConfig cfg;
    cfg.before_scan = [&](const std::string& vi_path) { make_vector_index_file_incomplete(_fs, vi_path); };
    std::unique_ptr<ColumnPredicate> pred;
    ResidualCaseResult res;
    run_residual_case(make_ge_tree(pred, "6"), /*above_predicate=*/false, &res, /*pred_col_late_mat=*/false, &cfg);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{6, 7}));
    EXPECT_EQ(res.search_ns, 0);
    EXPECT_EQ(footer_checks, 0) << "the footer was read although the search was skipped";
    EXPECT_EQ(res.cache_miss, 0);
    EXPECT_EQ(res.index_read_ns, 0);
}

TEST_F(VectorResidualPrefilterTest, incomplete_index_found_by_search_scores_candidates_exactly) {
    // filter_col >= 4 leaves 4 > k candidates, so the search needs the index: its footer shows the .vi is incomplete,
    // the index is not loaded, and the candidates are scored exactly instead.
    int footer_checks = 0;
    SyncPoint::GetInstance()->SetCallBack("VectorIndexReaderFactory::check_vector_index_file",
                                          [&](void*) { ++footer_checks; });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp cleanup([] {
        SyncPoint::GetInstance()->ClearCallBack("VectorIndexReaderFactory::check_vector_index_file");
        SyncPoint::GetInstance()->DisableProcessing();
    });
    ResidualCaseConfig cfg;
    cfg.before_scan = [&](const std::string& vi_path) { make_vector_index_file_incomplete(_fs, vi_path); };
    std::unique_ptr<ColumnPredicate> pred;
    ResidualCaseResult res;
    run_residual_case(make_ge4_tree(pred), /*above_predicate=*/false, &res, /*pred_col_late_mat=*/false, &cfg);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{4, 5, 6}));
    EXPECT_EQ(res.search_ns, 0) << "the search ran without the index";
    EXPECT_EQ(footer_checks, 1);
    EXPECT_EQ(res.cache_miss, 0) << "loaded an incomplete .vi";
    EXPECT_EQ(res.index_read_ns, 0);
}

TEST_F(VectorResidualPrefilterTest, cosine_metric_survives_exact_rescan) {
    // Regression for the PRE-path metric bug: the logical metric used to be initialized ONLY by
    // _setup_brute_force_fallback (the BRUTE route), so the exact-rescan paths reached from PRE (the
    // cardinality short-circuit and the under-return count gate) scored a cosine index as L2.
    //
    // The data makes L2 and cosine DISAGREE so the wrong metric cannot hide:
    //   row 6 = [100,0,0,0]: huge-norm, parallel to the query -> cosine 1.0 (best), l2^2 9801 (worst)
    //   row 7 = [1,1,0,0]:   cosine 1/sqrt(2) ~ 0.707, l2^2 1
    // filter_col >= 6 -> bitmap {6,7}, cardinality 2 < k=3 -> short-circuit -> exact rescan. The
    // appended distance column must carry cosine similarities; with the bug it carried 9801 and 1.
    ResidualCaseConfig cfg = cosine_disagreement_cfg();

    std::unique_ptr<ColumnPredicate> pred;
    ResidualCaseResult res;
    run_residual_case(make_ge_tree(pred, "6"), /*above_predicate=*/false, &res, /*pred_col_late_mat=*/false, &cfg);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{6, 7}));
    EXPECT_EQ(res.search_ns, 0) << "short-circuit did not fire";
    ASSERT_EQ(res.distances.size(), 2u);
    EXPECT_NEAR(res.distances[0], 1.0f, 1e-4) << "row 6 must score cosine 1.0, not l2 9801";
    EXPECT_NEAR(res.distances[1], 1.0f / std::sqrt(2.0f), 1e-4) << "row 7 must score cosine ~0.707, not l2 1";
}

TEST_F(VectorResidualPrefilterTest, above_gate_runs_search_path) {
    // Anti-overfire regression: filter_col >= 4 -> cardinality 4 > k=3, and the default ratio threshold
    // (0.01 -> 0.08 rows on this 8-row segment) cannot fire. The filtered ANN search must actually run
    // (timer > 0) and keep the segment-level k-limit: the k=3 nearest matching rows, not all 4.
    std::unique_ptr<ColumnPredicate> pred;
    ResidualCaseResult res;
    run_residual_case(make_ge_tree(pred, "4"), /*above_predicate=*/false, &res);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{4, 5, 6}));
    EXPECT_GT(res.search_ns, 0) << "short-circuit gate fired above both thresholds";
}

TEST_F(VectorResidualPrefilterTest, range_short_circuit_applies_radius_cut) {
    // Range query: bitmap {5,6,7} <= k short-circuits; the rescan itself must cut rows outside
    // vector_range=36 (nothing downstream re-checks the radius): keep 5 (dist 25) and 6 (36,
    // inclusive bound), drop 7 (49).
    ResidualCaseConfig cfg;
    cfg.vector_range = 36.0;
    std::unique_ptr<ColumnPredicate> pred;
    ResidualCaseResult res;
    run_residual_case(make_ge_tree(pred, "5"), /*above_predicate=*/false, &res, /*pred_col_late_mat=*/false, &cfg);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{5, 6}));
    EXPECT_EQ(res.search_ns, 0) << "short-circuit did not fire";
    ASSERT_EQ(res.distances.size(), 2u);
    EXPECT_FLOAT_EQ(res.distances[0], 25.0f);
    EXPECT_FLOAT_EQ(res.distances[1], 36.0f);
}

TEST_F(VectorResidualPrefilterTest, range_short_circuit_cosine_keeps_ge_threshold) {
    // Cosine range query: the radius semantics flip (descending keeps similarity >= range).
    // filter_col >= 6 -> bitmap {6,7} -> short-circuit; vector_range=0.9 must keep only row 6.
    ResidualCaseConfig cfg = cosine_disagreement_cfg();
    cfg.vector_range = 0.9;
    cfg.result_order = 1;

    std::unique_ptr<ColumnPredicate> pred;
    ResidualCaseResult res;
    run_residual_case(make_ge_tree(pred, "6"), /*above_predicate=*/false, &res, /*pred_col_late_mat=*/false, &cfg);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{6}));
    EXPECT_EQ(res.search_ns, 0) << "short-circuit did not fire";
    ASSERT_EQ(res.distances.size(), 1u);
    EXPECT_NEAR(res.distances[0], 1.0f, 1e-4);
}

TEST_F(VectorResidualPrefilterTest, range_short_circuit_can_cut_all_candidates) {
    // The radius can cut the whole candidate set: filter_col >= 6 -> bitmap {6,7} (dist 36, 49),
    // vector_range=10 -> zero survivors. The empty publication must read back as zero rows, not an
    // error (and not the uncut candidate set).
    ResidualCaseConfig cfg;
    cfg.vector_range = 10.0;
    std::unique_ptr<ColumnPredicate> pred;
    ResidualCaseResult res;
    run_residual_case(make_ge_tree(pred, "6"), /*above_predicate=*/false, &res, /*pred_col_late_mat=*/false, &cfg);
    EXPECT_TRUE(res.ids.empty()) << "out-of-radius candidates leaked into the result";
    EXPECT_EQ(res.search_ns, 0) << "short-circuit did not fire";
}

TEST_F(VectorResidualPrefilterTest, range_above_gates_runs_range_search) {
    // Anti-overfire twin for range queries: filter_col >= 4 -> cardinality 4 > k=3 and the default
    // ratio threshold cannot fire, so the real (filtered) RangeSearch must run and enforce the
    // radius itself: candidates {4,5,6,7} with dist {16,25,36,49}, vector_range=36 -> {4,5,6}.
    ResidualCaseConfig cfg;
    cfg.vector_range = 36.0;
    std::unique_ptr<ColumnPredicate> pred;
    ResidualCaseResult res;
    run_residual_case(make_ge_tree(pred, "4"), /*above_predicate=*/false, &res, /*pred_col_late_mat=*/false, &cfg);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{4, 5, 6}));
    EXPECT_GT(res.search_ns, 0) << "short-circuit gate fired above both thresholds";
}

TEST_F(VectorResidualPrefilterTest, scattered_candidates_rescan_exact_distances) {
    // The rescan reads candidates per contiguous rowid range and must seek before every batch.
    // filter_col < 2 OR filter_col >= 7 -> three discrete ranges {0,1} and {7}, cardinality 3 <= k=3
    // -> short-circuit. A missing/wrong seek surfaces as a wrong distance value, so assert the exact
    // distances (0, 1, 49), not just the id set.
    std::unique_ptr<ColumnPredicate> lt2(new_column_lt_predicate(get_type_info(TYPE_INT), 2, "2"));
    std::unique_ptr<ColumnPredicate> ge7(new_column_ge_predicate(get_type_info(TYPE_INT), 2, "7"));

    ResidualCaseConfig cfg;
    cfg.min_filter_col = 0; // rows 0 and 1 are legitimate matches of the OR residual
    ResidualCaseResult res;
    run_residual_case(or_tree(lt2.get(), ge7.get()), /*above_predicate=*/false, &res, /*pred_col_late_mat=*/false,
                      &cfg);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{0, 1, 7}));
    EXPECT_EQ(res.search_ns, 0) << "short-circuit did not fire";
    ASSERT_EQ(res.distances.size(), 3u);
    EXPECT_FLOAT_EQ(res.distances[0], 0.0f);
    EXPECT_FLOAT_EQ(res.distances[1], 1.0f);
    EXPECT_FLOAT_EQ(res.distances[2], 49.0f);
}

TEST_F(VectorResidualPrefilterTest, brute_narrow_or_residual_exact_distances) {
    // OR compound residual under brute: pre-narrowing must evaluate the WHOLE tree (the immediate-
    // column map cannot represent an OR) and the narrowed read spans two discrete rowid ranges, so
    // assert the exact distances -- a wrong seek surfaces as a wrong value, not a wrong count.
    std::unique_ptr<ColumnPredicate> eq4(new_column_eq_predicate(get_type_info(TYPE_INT), 2, "4"));
    std::unique_ptr<ColumnPredicate> eq6(new_column_eq_predicate(get_type_info(TYPE_INT), 2, "6"));
    ResidualCaseResult res;
    run_residual_case(or_tree(eq4.get(), eq6.get()), /*above_predicate=*/true, &res);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{4, 6}));
    EXPECT_EQ(res.raw_rows_read, 2) << "OR residual was not narrowed";
    ASSERT_EQ(res.distances.size(), 2u);
    EXPECT_FLOAT_EQ(res.distances[0], 16.0f);
    EXPECT_FLOAT_EQ(res.distances[1], 36.0f);
}

TEST_F(VectorResidualPrefilterTest, brute_narrow_empty_residual_returns_zero_rows) {
    // Residual matches nothing -> the narrowed scan range is empty -> the read loop must perform
    // ZERO row reads and the iterator must end cleanly (no error, no rows).
    std::unique_ptr<ColumnPredicate> pred;
    ResidualCaseResult res;
    run_residual_case(make_ge_tree(pred, "100"), /*above_predicate=*/true, &res);
    EXPECT_TRUE(res.ids.empty());
    EXPECT_EQ(res.raw_rows_read, 0) << "empty residual must short out the read loop entirely";
}

TEST_F(VectorResidualPrefilterTest, brute_narrow_full_match_residual) {
    // Residual matches every row -> narrowing is a no-op and must not lose rows.
    ResidualCaseConfig cfg;
    cfg.min_filter_col = 0;
    std::unique_ptr<ColumnPredicate> pred;
    ResidualCaseResult res;
    run_residual_case(make_ge_tree(pred, "0"), /*above_predicate=*/true, &res, /*pred_col_late_mat=*/false, &cfg);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{0, 1, 2, 3, 4, 5, 6, 7}));
    EXPECT_EQ(res.raw_rows_read, 8);
}

TEST_F(VectorResidualPrefilterTest, brute_narrow_with_vector_range) {
    // Brute range query: pre-narrowing feeds the read loop only the residual survivors {4,5,6,7}
    // (raw_rows_read == 4), then the chunk-level radius filter keeps dist <= 36 -> {4,5,6}.
    ResidualCaseConfig cfg;
    cfg.vector_range = 36.0;
    std::unique_ptr<ColumnPredicate> pred;
    ResidualCaseResult res;
    run_residual_case(make_ge4_tree(pred), /*above_predicate=*/true, &res, /*pred_col_late_mat=*/false, &cfg);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{4, 5, 6}));
    EXPECT_EQ(res.raw_rows_read, 4) << "radius filtering happens after the read; narrowing is by residual only";
    ASSERT_EQ(res.distances.size(), 3u);
    EXPECT_FLOAT_EQ(res.distances[0], 16.0f);
    EXPECT_FLOAT_EQ(res.distances[1], 25.0f);
    EXPECT_FLOAT_EQ(res.distances[2], 36.0f);
}

TEST_F(VectorResidualPrefilterTest, brute_narrow_cosine_metric) {
    // Narrowed brute on a cosine index must still score with the cosine kernel (the metric is
    // resolved by _setup_brute_force_fallback; narrowing must not bypass that initialization).
    ResidualCaseConfig cfg = cosine_disagreement_cfg();
    std::unique_ptr<ColumnPredicate> pred;
    ResidualCaseResult res;
    run_residual_case(make_ge_tree(pred, "6"), /*above_predicate=*/true, &res, /*pred_col_late_mat=*/false, &cfg);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{6, 7}));
    EXPECT_EQ(res.raw_rows_read, 2);
    ASSERT_EQ(res.distances.size(), 2u);
    EXPECT_NEAR(res.distances[0], 1.0f, 1e-4) << "row 6 must score cosine 1.0, not l2";
    EXPECT_NEAR(res.distances[1], 1.0f / std::sqrt(2.0f), 1e-4) << "row 7 must score cosine ~0.707, not l2";
}

TEST_F(VectorResidualPrefilterTest, vi_missing_fallback_brute_narrows) {
    // The runtime degradation path (.vi missing -> _setup_brute_force_fallback, no resolver involved)
    // must narrow exactly like resolver-driven brute: only the residual survivors are read.
    ResidualCaseConfig cfg;
    cfg.build_vi = false;
    std::unique_ptr<ColumnPredicate> pred;
    ResidualCaseResult res;
    run_residual_case(make_ge4_tree(pred), /*above_predicate=*/false, &res, /*pred_col_late_mat=*/false, &cfg);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{4, 5, 6, 7}));
    EXPECT_EQ(res.raw_rows_read, 4) << "fallback brute (.vi missing) was not narrowed";
}

TEST_F(VectorResidualPrefilterTest, dict_residual_prefilters_ann) {
    // tag is a low-cardinality dict-encoded VARCHAR, so the rewrite stage (ahead of the vector stage)
    // turns tag='blue' into a dict-code predicate and the residual bitmap must read codes. A broken
    // code path cannot hide: an int code predicate mis-evaluates against a value column.
    ResidualCaseConfig cfg;
    cfg.with_tag_column = true;
    std::unique_ptr<ColumnPredicate> pred;
    ResidualCaseResult res;
    run_residual_case(make_tag_tree(pred, /*eq=*/true, "blue"), /*above_predicate=*/false, &res,
                      /*pred_col_late_mat=*/false, &cfg);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{4, 5, 6})); // PRE k-limit over matching rows {4..7}
}

TEST_F(VectorResidualPrefilterTest, dict_residual_brute_narrowed) {
    // Brute (above-iterator predicate) with the dict-coded residual: pre-narrowing must evaluate the
    // code predicate and confine the read loop to the 4 matching rows.
    ResidualCaseConfig cfg;
    cfg.with_tag_column = true;
    std::unique_ptr<ColumnPredicate> pred;
    ResidualCaseResult res;
    run_residual_case(make_tag_tree(pred, /*eq=*/true, "blue"), /*above_predicate=*/true, &res,
                      /*pred_col_late_mat=*/false, &cfg);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{4, 5, 6, 7}));
    EXPECT_EQ(res.raw_rows_read, 4) << "dict-coded residual was not pre-narrowed";
}

TEST_F(VectorResidualPrefilterTest, dict_residual_absent_word_collapses_to_empty) {
    // The rewriter resolves tag='green' against the segment dict, finds no code, and collapses to
    // ALWAYS_FALSE -- emptying the scan range before the vector stage even runs.
    ResidualCaseConfig cfg;
    cfg.with_tag_column = true;
    std::unique_ptr<ColumnPredicate> pred;
    ResidualCaseResult res;
    run_residual_case(make_tag_tree(pred, /*eq=*/true, "green"), /*above_predicate=*/false, &res,
                      /*pred_col_late_mat=*/false, &cfg);
    EXPECT_TRUE(res.ids.empty());
    EXPECT_EQ(res.raw_rows_read, 0);
    EXPECT_EQ(res.search_ns, 0) << "ALWAYS_FALSE collapse must short out the ANN search";
}

TEST_F(VectorResidualPrefilterTest, dict_residual_ne_absent_word_collapses_to_match_all) {
    // tag != 'green' on a non-nullable column with no such dict word -> ALWAYS_TRUE: the tree is
    // emptied before the vector stage, leaving a plain ANN top-k.
    ResidualCaseConfig cfg;
    cfg.with_tag_column = true;
    cfg.min_filter_col = 0;
    std::unique_ptr<ColumnPredicate> pred;
    ResidualCaseResult res;
    run_residual_case(make_tag_tree(pred, /*eq=*/false, "green"), /*above_predicate=*/false, &res,
                      /*pred_col_late_mat=*/false, &cfg);
    EXPECT_EQ(res.ids, (std::vector<int64_t>{0, 1, 2}));
}

#endif // WITH_TENANN

} // namespace starrocks
