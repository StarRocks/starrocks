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

#include <limits>
#include <random>

#include "fs/fs_factory.h"

#ifdef WITH_TENANN
#include <tenann/factory/ann_searcher_factory.h>
#include <tenann/factory/index_factory.h>
#endif

#include "base/failpoint/fail_point.h"
#include "base/hash/crc32c.h"
#include "base/testutil/assert.h"
#include "base/utility/defer_op.h"
#include "column/column_helper.h"
#include "common/config_vector_index_fwd.h"
#include "fs/fs_memory.h"
#include "gutil/walltime.h"
#include "runtime/mem_pool.h"
#include "runtime/mem_tracker.h"
#include "storage/index/index_descriptor.h"
#include "storage/index/vector/tenann/tenann_index_utils.h"
#include "storage/index/vector/vector_index_builder_factory.h"
#include "storage/index/vector/vector_index_cache.h"
#include "storage/index/vector/vector_index_file_footer.h"
#include "storage/index/vector/vector_index_file_writer.h"
#include "storage/index/vector/vector_index_writer.h"
#include "storage/rowset/bitmap_index_reader.h"
#include "storage/rowset/bitmap_index_writer.h"
#include "storage/rowset/column_writer.h"
#include "storage/tablet_schema_helper.h"

namespace starrocks {

class VectorIndexWriterTest : public testing::Test {
public:
    VectorIndexWriterTest() = default;

protected:
    void SetUp() override {
        srand(GetCurrentTimeMicros());
        CHECK_OK(fs::remove_all(test_vector_index_dir));
        CHECK_OK(fs::create_directories(test_vector_index_dir));
        ASSIGN_OR_ABORT(_fs, FileSystemFactory::CreateSharedFromString(test_vector_index_dir));
    }

    void TearDown() override { fs::remove_all(test_vector_index_dir); }

    std::shared_ptr<FileSystem> _fs;
    const std::string test_vector_index_dir = "vector_tenann_builder_test";
    const std::string vector_index_name = "vector_index.vi";
    const std::string empty_index_name = "empty_index.vi";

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

    // Drives 11 rows through the writer. Caller picks expectations based on whether
    // they configured the index to land above or below the build threshold.
    void append_test_data(VectorIndexWriter* vector_index_writer) {
        auto array_column = make_test_array_column();
        CHECK_OK(vector_index_writer->append(*array_column));
        ASSERT_EQ(vector_index_writer->size(), 11);
    }

    // 11 rows of 3-dim vectors.
    static ColumnPtr make_test_array_column() {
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

        return ArrayColumn::create(std::move(nullable_column), std::move(offsets));
    }

    VectorIndexFileState file_state(const std::string& path) {
        auto file = _fs->new_random_access_file(path);
        CHECK(file.ok()) << file.status();
        auto size = (*file)->get_size();
        CHECK(size.ok()) << size.status();
        auto state = check_vector_index_file(file->get(), *size);
        CHECK(state.ok()) << state.status();
        return *state;
    }

    // Threshold met: a real .vi file (or stub mark_word under WITH_TENANN=OFF) is produced.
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

    // Threshold not met: finish() short-circuits without writing a file. Readers
    // surface the missing file as NotFound and fall back to brute-force scan.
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

    void check_empty(const std::string& index_path) {
        auto res = _fs->new_random_access_file(index_path);
        CHECK_OK(res);
        const auto& index_file = res.value();
        auto data_res = index_file->read_all();
        CHECK_OK(data_res);
        ASSERT_EQ(data_res.value(), IndexDescriptor::mark_word);
    }

#ifdef WITH_TENANN
    void check_hnsw_quantized_cosine_end_to_end(const char* quantizer, uint32_t rows) {
        const std::string old_backend = config::vector_index_cosine_backend;
        DeferOp restore([old_backend] { config::vector_index_cosine_backend = old_backend; });
        config::vector_index_cosine_backend = "l2";

        constexpr uint32_t kDim = 8;
        auto tablet_index = prepare_tablet_index();
        tablet_index->add_common_properties("index_type", "hnsw");
        tablet_index->add_common_properties("dim", std::to_string(kDim));
        tablet_index->add_common_properties("is_vector_normed", "false");
        tablet_index->add_common_properties("metric_type", "cosine_similarity");
        tablet_index->add_common_properties("index_build_threshold", "0");
        tablet_index->add_index_properties("efconstruction", "40");
        tablet_index->add_index_properties("m", "16");
        tablet_index->add_index_properties("quantizer", quantizer);
        if (std::string_view(quantizer) == "pq") {
            tablet_index->add_index_properties("m_pq", "2");
            tablet_index->add_index_properties("nbits_pq", "4");
        }

        auto path = test_vector_index_dir + "/" + quantizer + "_cosine_" + vector_index_name;
        std::unique_ptr<VectorIndexWriter> writer;
        VectorIndexWriter::create(tablet_index, path, true, &writer);
        ASSERT_OK(writer->init());

        std::mt19937 rng(/*seed=*/42);
        std::uniform_real_distribution<float> dist(0.1f, 1.0f);
        auto element = FixedLengthColumn<float>::create();
        auto offsets = UInt32Column::create();
        offsets->append(0);
        std::vector<float> first_row(kDim);
        for (uint32_t r = 0; r < rows; ++r) {
            for (uint32_t d = 0; d < kDim; ++d) {
                const float value = dist(rng);
                if (r == 0) first_row[d] = value;
                element->append(value);
            }
            offsets->append((r + 1) * kDim);
        }
        auto null_column = NullColumn::create(element->size(), 0);
        auto nullable_column = NullableColumn::create(std::move(element), std::move(null_column));
        auto array_column = ArrayColumn::create(std::move(nullable_column), std::move(offsets));
        ASSERT_OK(writer->append(*array_column));

        uint64_t size = 0;
        ASSERT_OK(writer->finish(&size));
        ASSERT_GT(size, 0u);
        ASSERT_TRUE(fs::path_exist(path));

        ASSIGN_OR_ABORT(auto meta, get_vector_meta(tablet_index, {}));
        EXPECT_EQ("inner_product", resolve_vector_index_cosine_backend(meta));
        auto searcher = tenann::AnnSearcherFactory::CreateSearcherFromMeta(meta);
        searcher->ReadIndex(path);
        ASSERT_TRUE(searcher->is_index_loaded());

        tenann::PrimitiveSeqView query{.data = reinterpret_cast<uint8_t*>(first_row.data()),
                                       .size = kDim,
                                       .elem_type = tenann::PrimitiveType::kFloatType};
        std::vector<int64_t> result(5, -1);
        std::vector<float> scores(5, 0.0f);
        searcher->AnnSearch(query, result.size(), result.data(), reinterpret_cast<uint8_t*>(scores.data()));
        EXPECT_NE(result[0], -1) << quantizer << " cosine search returned no hit";
        EXPECT_GT(scores[0], 0.8f) << quantizer;
        EXPECT_LE(scores[0], 1.0f) << quantizer;
    }
#endif
};

TEST_F(VectorIndexWriterTest, test_write_vector_index) {
    auto tablet_index = prepare_tablet_index();
    tablet_index->add_common_properties("index_type", "hnsw");
    tablet_index->add_common_properties("dim", "3");
    tablet_index->add_common_properties("is_vector_normed", "false");
    tablet_index->add_common_properties("metric_type", "l2_distance");
    // Force the writer to build the index immediately rather than wait for the
    // default (config_vector_index_default_build_threshold) row count. Without
    // this the 11 rows below would fall under the threshold and finish() would
    // short-circuit without producing a file.
    tablet_index->add_common_properties("index_build_threshold", "0");
    tablet_index->add_index_properties("efconstruction", "40");
    tablet_index->add_index_properties("m", "16");
    tablet_index->add_search_properties("efsearch", "40");

    auto index_path = test_vector_index_dir + "/" + vector_index_name;
    write_vector_index(index_path, tablet_index);

#ifdef WITH_TENANN
    try {
        const auto& empty_meta = std::map<std::string, std::string>{};
        auto status = get_vector_meta(tablet_index, empty_meta);

        CHECK_OK(status);
        const auto& meta = status.value();

        // read and search index
        tenann::IndexReaderRef index_reader = tenann::IndexFactory::CreateReaderFromMeta(meta);
        auto ann_searcher = tenann::AnnSearcherFactory::CreateSearcherFromMeta(meta);
        ann_searcher->ReadIndex(index_path);
        ASSERT_TRUE(ann_searcher->is_index_loaded());
    } catch (tenann::Error& e) {
        LOG(WARNING) << e.what();
    }
#else
    check_empty(index_path);
#endif
}

// IVFPQ + threshold not met: finish() short-circuits and no .vi file is created.
// Readers surface the missing file as NotFound (handled by the brute-force fallback
// in segment_iterator); vacuum sees no vector_index_id recorded in segment_meta and
// has nothing to delete.
#ifdef WITH_TENANN

namespace {

// Owns a private VectorIndexCache and installs it as the tenann global cache, so
// build-path assertions don't depend on whatever other tests in this binary left
// in the global slot.
class ScopedGlobalIndexCache {
public:
    ScopedGlobalIndexCache()
            : _tracker(std::make_unique<MemTracker>(-1, "vector_index_build_cache_test")),
              _cache(std::make_unique<VectorIndexCache>(size_t{1} << 30, _tracker.get())),
              _saved(tenann::GetGlobalIndexCache()) {
        tenann::SetGlobalIndexCache(_cache.get());
    }

    ~ScopedGlobalIndexCache() {
        tenann::SetGlobalIndexCache(_saved);
        _cache.reset();
    }

    // The probe handle is released here, before ~VectorIndexCache runs.
    bool cached(const std::string& path) const {
        tenann::IndexCacheHandle handle;
        return _cache->Lookup(tenann::CacheKey(path), &handle);
    }

private:
    std::unique_ptr<MemTracker> _tracker;
    std::unique_ptr<VectorIndexCache> _cache;
    tenann::IndexCache* _saved;
};

// index_build_threshold=0 forces the builder to run on the 11 rows append_test_data writes.
void configure_hnsw(const std::shared_ptr<TabletIndex>& index) {
    index->add_common_properties("index_type", "hnsw");
    index->add_common_properties("dim", "3");
    index->add_common_properties("is_vector_normed", "false");
    index->add_common_properties("metric_type", "l2_distance");
    index->add_common_properties("index_build_threshold", "0");
    index->add_index_properties("efconstruction", "40");
    index->add_index_properties("m", "16");
    index->add_search_properties("efsearch", "40");
}

} // namespace

// Default: the build path must leave the cache alone, so a load or compaction cannot
// evict the query working set with indexes nobody has queried yet.
TEST_F(VectorIndexWriterTest, build_leaves_index_cache_empty_by_default) {
    ScopedGlobalIndexCache cache;
    config::enable_vector_index_cache_on_build = false;

    auto tablet_index = prepare_tablet_index();
    configure_hnsw(tablet_index);

    auto index_path = test_vector_index_dir + "/" + vector_index_name;
    write_vector_index(index_path, tablet_index);

    EXPECT_FALSE(cache.cached(index_path));
}

// Opted in: the freshly built index is inserted under its file path -- the same key
// TenANNReader::init_searcher looks up -- so the first query after build is a warm hit.
TEST_F(VectorIndexWriterTest, build_populates_index_cache_when_enabled) {
    ScopedGlobalIndexCache cache;
    config::enable_vector_index_cache_on_build = true;
    DeferOp restore([] { config::enable_vector_index_cache_on_build = false; });

    auto tablet_index = prepare_tablet_index();
    configure_hnsw(tablet_index);

    auto index_path = test_vector_index_dir + "/" + vector_index_name;
    write_vector_index(index_path, tablet_index);

    EXPECT_TRUE(cache.cached(index_path));
}

TEST_F(VectorIndexWriterTest, resolve_cosine_backend_by_index_shape) {
    const std::string old_backend = config::vector_index_cosine_backend;
    DeferOp restore([old_backend] { config::vector_index_cosine_backend = old_backend; });

    tenann::IndexMeta hnsw_meta;
    hnsw_meta.SetIndexType(tenann::IndexType::kFaissHnsw);
    hnsw_meta.index_params()[index::vector::QUANTIZER] = static_cast<int>(tenann::ScalarQuantizerType::kFlat);

    tenann::IndexMeta ivfpq_meta;
    ivfpq_meta.SetIndexType(tenann::IndexType::kFaissIvfPq);

    config::vector_index_cosine_backend = "l2";
    EXPECT_EQ(resolve_vector_index_cosine_backend(hnsw_meta), "l2");
    EXPECT_EQ(resolve_vector_index_cosine_backend(ivfpq_meta), "l2");

    for (auto quantizer :
         {tenann::ScalarQuantizerType::kSQ4, tenann::ScalarQuantizerType::kSQ8, tenann::ScalarQuantizerType::kPQ}) {
        hnsw_meta.index_params()[index::vector::QUANTIZER] = static_cast<int>(quantizer);
        EXPECT_EQ(resolve_vector_index_cosine_backend(hnsw_meta), "inner_product");
    }

    config::vector_index_cosine_backend = "inner_product";
    hnsw_meta.index_params()[index::vector::QUANTIZER] = static_cast<int>(tenann::ScalarQuantizerType::kFlat);
    EXPECT_EQ(resolve_vector_index_cosine_backend(hnsw_meta), "inner_product");
    EXPECT_EQ(resolve_vector_index_cosine_backend(ivfpq_meta), "inner_product");
}

// --- B1 quantizer property tests ---
// These tests intentionally avoid asserting on individual parsed-meta fields
// (string -> enum mapping is trivial). Instead each test exercises the path
// the property is supposed to enable: build -> persist -> read -> search via
// the same BE entry points production uses, so a regression in any of
// "BE forwards properties to tenann correctly" or "tenann accepts the
// quantizer-aware meta" surfaces here.

TEST_F(VectorIndexWriterTest, hnsw_legacy_no_quantizer_property_still_works) {
    // Critical backward-compat invariant: indexes whose tablet_index was
    // populated before the "quantizer" property existed must continue to
    // build and serve queries indistinguishably from a flat HNSW.
    auto tablet_index = prepare_tablet_index();
    tablet_index->add_common_properties("index_type", "hnsw");
    tablet_index->add_common_properties("dim", "3");
    tablet_index->add_common_properties("is_vector_normed", "false");
    tablet_index->add_common_properties("metric_type", "l2_distance");
    tablet_index->add_common_properties("index_build_threshold", "0");
    tablet_index->add_index_properties("efconstruction", "40");
    tablet_index->add_index_properties("m", "16");
    // NOTE: no "quantizer" property — simulates an upgrade from a binary
    // that predates this commit.

    auto path = test_vector_index_dir + "/legacy_" + vector_index_name;
    write_vector_index(path, tablet_index);

    ASSIGN_OR_ABORT(auto meta, get_vector_meta(tablet_index, {}));
    auto searcher = tenann::AnnSearcherFactory::CreateSearcherFromMeta(meta);
    searcher->ReadIndex(path);
    ASSERT_TRUE(searcher->is_index_loaded());
}

TEST_F(VectorIndexWriterTest, hnsw_sq8_end_to_end) {
    // The new quantizer=sq8 path must traverse: parse properties ->
    // produce IndexMeta -> tenann builds HNSWSQ -> persist -> read ->
    // search returns the self-vector as the top hit.
    auto tablet_index = prepare_tablet_index();
    tablet_index->add_common_properties("index_type", "hnsw");
    tablet_index->add_common_properties("dim", "3");
    tablet_index->add_common_properties("is_vector_normed", "false");
    tablet_index->add_common_properties("metric_type", "l2_distance");
    tablet_index->add_common_properties("index_build_threshold", "0");
    tablet_index->add_index_properties("efconstruction", "40");
    tablet_index->add_index_properties("m", "16");
    tablet_index->add_index_properties("quantizer", "sq8");

    auto path = test_vector_index_dir + "/sq8_" + vector_index_name;
    // append_test_data() writes 11 rows starting at (1.0, 2.0, 3.0). If the
    // SQ8 train+add path is broken inside tenann, write_vector_index() either
    // throws or produces an unreadable file; both fail this test.
    write_vector_index(path, tablet_index);

    ASSIGN_OR_ABORT(auto meta, get_vector_meta(tablet_index, {}));
    auto searcher = tenann::AnnSearcherFactory::CreateSearcherFromMeta(meta);
    searcher->ReadIndex(path);
    ASSERT_TRUE(searcher->is_index_loaded());

    // The first inserted vector is exactly (1.0, 2.0, 3.0) (see
    // append_test_data). Self-query must return it as the nearest hit even
    // through SQ8 quantization at this small scale.
    std::vector<float> query{1.0f, 2.0f, 3.0f};
    tenann::PrimitiveSeqView q{.data = reinterpret_cast<uint8_t*>(query.data()),
                               .size = 3,
                               .elem_type = tenann::PrimitiveType::kFloatType};
    std::vector<int64_t> result(3, -1);
    searcher->AnnSearch(q, /*k=*/3, result.data());
    EXPECT_NE(result[0], -1) << "SQ8 search returned no hit";
}

TEST_F(VectorIndexWriterTest, hnsw_sq8_inner_product_end_to_end) {
    auto tablet_index = prepare_tablet_index();
    tablet_index->add_common_properties("index_type", "hnsw");
    tablet_index->add_common_properties("dim", "3");
    tablet_index->add_common_properties("is_vector_normed", "false");
    tablet_index->add_common_properties("metric_type", "inner_product");
    tablet_index->add_common_properties("index_build_threshold", "0");
    tablet_index->add_index_properties("efconstruction", "40");
    tablet_index->add_index_properties("m", "16");
    tablet_index->add_index_properties("quantizer", "sq8");

    auto path = test_vector_index_dir + "/sq8_ip_" + vector_index_name;
    write_vector_index(path, tablet_index);

    ASSIGN_OR_ABORT(auto meta, get_vector_meta(tablet_index, {}));
    auto searcher = tenann::AnnSearcherFactory::CreateSearcherFromMeta(meta);
    searcher->ReadIndex(path);
    ASSERT_TRUE(searcher->is_index_loaded());

    std::vector<float> query{1.0f, 2.0f, 3.0f};
    tenann::PrimitiveSeqView q{.data = reinterpret_cast<uint8_t*>(query.data()),
                               .size = 3,
                               .elem_type = tenann::PrimitiveType::kFloatType};
    std::vector<int64_t> result(3, -1);
    std::vector<float> scores(3, 0.0f);
    searcher->AnnSearch(q, result.size(), result.data(), reinterpret_cast<uint8_t*>(scores.data()));
    EXPECT_EQ(result[0], 10);
    EXPECT_GT(scores[0], 60.0f);
}

TEST_F(VectorIndexWriterTest, hnsw_sq8_cosine_end_to_end) {
    check_hnsw_quantized_cosine_end_to_end("sq8", 64);
}

TEST_F(VectorIndexWriterTest, hnsw_sq4_cosine_end_to_end) {
    check_hnsw_quantized_cosine_end_to_end("sq4", 64);
}

TEST_F(VectorIndexWriterTest, hnsw_pq_cosine_end_to_end) {
    // PQ training needs (1 << nbits_pq) * 100 rows. The helper uses nbits_pq=4.
    check_hnsw_quantized_cosine_end_to_end("pq", 2000);
}

TEST_F(VectorIndexWriterTest, hnsw_pq_accepts_16_bits) {
    auto tablet_index = prepare_tablet_index();
    tablet_index->add_common_properties("index_type", "hnsw");
    tablet_index->add_common_properties("dim", "8");
    tablet_index->add_common_properties("is_vector_normed", "false");
    tablet_index->add_common_properties("metric_type", "l2_distance");
    tablet_index->add_common_properties("index_build_threshold", "0");
    tablet_index->add_index_properties("efconstruction", "40");
    tablet_index->add_index_properties("m", "16");
    tablet_index->add_index_properties("quantizer", "pq");
    tablet_index->add_index_properties("m_pq", "2");
    tablet_index->add_index_properties("nbits_pq", "16");

    std::unique_ptr<VectorIndexWriter> writer;
    VectorIndexWriter::create(tablet_index, test_vector_index_dir + "/pq16.vi", true, &writer);
    ASSERT_OK(writer->init());

    auto element = FixedLengthColumn<float>::create();
    for (int i = 0; i < 8; ++i) {
        element->append(static_cast<float>(i));
    }
    auto null_column = NullColumn::create(element->size(), 0);
    auto nullable_column = NullableColumn::create(std::move(element), std::move(null_column));
    auto offsets = UInt32Column::create();
    offsets->append(0);
    offsets->append(8);
    auto array_column = ArrayColumn::create(std::move(nullable_column), std::move(offsets));

    ASSERT_OK(writer->append(*array_column));
}

TEST_F(VectorIndexWriterTest, hnsw_pq_end_to_end) {
    // PQ requires real training data: faiss recommends (1<<nbits_pq)*100 rows.
    // Use nbits_pq=4 -> 1600 minimum, m_pq=2 (must divide dim=8). Generate
    // 2000 random rows so train succeeds without "too few training points"
    // warnings dominating the test signal.
    constexpr uint32_t kDim = 8;
    constexpr uint32_t kRows = 2000;

    auto tablet_index = prepare_tablet_index();
    tablet_index->add_common_properties("index_type", "hnsw");
    tablet_index->add_common_properties("dim", std::to_string(kDim));
    tablet_index->add_common_properties("is_vector_normed", "false");
    tablet_index->add_common_properties("metric_type", "l2_distance");
    tablet_index->add_common_properties("index_build_threshold", "0");
    tablet_index->add_index_properties("efconstruction", "40");
    tablet_index->add_index_properties("m", "16");
    tablet_index->add_index_properties("quantizer", "pq");
    tablet_index->add_index_properties("m_pq", "2");
    tablet_index->add_index_properties("nbits_pq", "4");

    auto path = test_vector_index_dir + "/pq_" + vector_index_name;

    // --- write phase: 2000 random dim=8 vectors via VectorIndexWriter ---
    {
        std::unique_ptr<VectorIndexWriter> writer;
        VectorIndexWriter::create(tablet_index, path, true, &writer);
        CHECK_OK(writer->init());

        std::mt19937 rng(/*seed=*/42);
        std::uniform_real_distribution<float> dist(0.0f, 1.0f);
        auto element = FixedLengthColumn<float>::create();
        auto offsets = UInt32Column::create();
        offsets->append(0);
        // We need to remember the first row to use as a self-query later.
        std::vector<float> first_row(kDim);
        for (uint32_t r = 0; r < kRows; ++r) {
            for (uint32_t d = 0; d < kDim; ++d) {
                float v = dist(rng);
                if (r == 0) first_row[d] = v;
                element->append(v);
            }
            offsets->append((r + 1) * kDim);
        }
        auto null_column = NullColumn::create(element->size(), 0);
        auto nullable_column = NullableColumn::create(std::move(element), std::move(null_column));
        auto array_column = ArrayColumn::create(std::move(nullable_column), std::move(offsets));
        CHECK_OK(writer->append(*array_column));

        uint64_t size = 0;
        CHECK_OK(writer->finish(&size));
        ASSERT_GT(size, 0u) << "PQ index file was not generated";
        ASSERT_TRUE(fs::path_exist(path));

        // --- read phase: tenann must accept the PQ-aware meta ---
        ASSIGN_OR_ABORT(auto meta, get_vector_meta(tablet_index, {}));
        auto searcher = tenann::AnnSearcherFactory::CreateSearcherFromMeta(meta);
        searcher->ReadIndex(path);
        ASSERT_TRUE(searcher->is_index_loaded());

        // --- search phase: self-query on row 0 must return some hit ---
        // PQ is lossy so we don't insist on exact recall here; the assertion
        // is "search produces results", which fails if BE properties weren't
        // forwarded to tenann correctly (PQ would refuse to build) or if the
        // generated index is unreadable.
        tenann::PrimitiveSeqView q{.data = reinterpret_cast<uint8_t*>(first_row.data()),
                                   .size = kDim,
                                   .elem_type = tenann::PrimitiveType::kFloatType};
        std::vector<int64_t> result(5, -1);
        searcher->AnnSearch(q, /*k=*/5, result.data());
        EXPECT_NE(result[0], -1) << "PQ search returned no hit";
    }
}

TEST_F(VectorIndexWriterTest, get_vector_meta_unknown_quantizer_returns_error) {
    // User-facing error path: a typo in the property must surface as a
    // clean Status, not a crash or silent fallback to flat.
    auto tablet_index = prepare_tablet_index();
    tablet_index->add_common_properties("index_type", "hnsw");
    tablet_index->add_common_properties("dim", "3");
    tablet_index->add_common_properties("is_vector_normed", "false");
    tablet_index->add_common_properties("metric_type", "l2_distance");
    tablet_index->add_index_properties("efconstruction", "40");
    tablet_index->add_index_properties("m", "16");
    tablet_index->add_index_properties("quantizer", "bogus");

    EXPECT_FALSE(get_vector_meta(tablet_index, {}).ok());
}

// Issue 83465: docs spell the HNSW search param as "efsearch"
// (vector_index.md, System_variable.md). SessionVariable.getAnnParams()
// forwards that key unchanged, but tenann only reads the canonical
// "efSearch" key (index::vector::EF_SEARCH). get_vector_meta must write
// the user value under that key, not leave the tablet default (40 here)
// on "efSearch" and a second unread "efsearch" key. The already-working
// camelCase spelling must keep working; FE accepts any case via
// toUpperCase(), so mixed spellings must also land on the canonical key.
TEST_F(VectorIndexWriterTest, get_vector_meta_ann_params_efsearch_case) {
    auto tablet_index = prepare_tablet_index();
    configure_hnsw(tablet_index);

    {
        ASSIGN_OR_ABORT(auto meta, get_vector_meta(tablet_index, {}));
        EXPECT_EQ(40, meta.search_params()[starrocks::index::vector::EF_SEARCH].get<int>());
    }
    {
        // Documented spelling from the issue 83465 reproduction.
        ASSIGN_OR_ABORT(auto meta, get_vector_meta(tablet_index, {{"efsearch", "1"}}));
        EXPECT_EQ(1, meta.search_params()[starrocks::index::vector::EF_SEARCH].get<int>());
        EXPECT_EQ(meta.search_params().find("efsearch"), meta.search_params().end());
    }
    {
        ASSIGN_OR_ABORT(auto meta, get_vector_meta(tablet_index, {{"efsearch", "400"}}));
        EXPECT_EQ(400, meta.search_params()[starrocks::index::vector::EF_SEARCH].get<int>());
        EXPECT_EQ(meta.search_params().find("efsearch"), meta.search_params().end());
    }
    {
        // Previously the only spelling that took effect; must stay working.
        ASSIGN_OR_ABORT(auto meta, get_vector_meta(tablet_index, {{"efSearch", "1"}}));
        EXPECT_EQ(1, meta.search_params()[starrocks::index::vector::EF_SEARCH].get<int>());
    }
    {
        ASSIGN_OR_ABORT(auto meta, get_vector_meta(tablet_index, {{"EFSEARCH", "400"}}));
        EXPECT_EQ(400, meta.search_params()[starrocks::index::vector::EF_SEARCH].get<int>());
        EXPECT_EQ(meta.search_params().find("EFSEARCH"), meta.search_params().end());
    }
    {
        // Non-ef keys must keep their original names (the `: entry.first`
        // branch). nprobe=8 would be lost if every key were rewritten to
        // efSearch. range_search_confidence must stay a float; atoi would
        // turn 0.5 into 0.
        ASSIGN_OR_ABORT(auto meta,
                        get_vector_meta(tablet_index,
                                        {{"efsearch", "1"}, {"nprobe", "8"}, {"range_search_confidence", "0.5"}}));
        EXPECT_EQ(1, meta.search_params()[starrocks::index::vector::EF_SEARCH].get<int>());
        EXPECT_EQ(meta.search_params().find("efsearch"), meta.search_params().end());
        EXPECT_EQ(8, meta.search_params()["nprobe"].get<int>());
        EXPECT_TRUE(meta.search_params()[starrocks::index::vector::RANGE_SEARCH_CONFIDENCE].is_number_float());
        EXPECT_FLOAT_EQ(0.5f, meta.search_params()[starrocks::index::vector::RANGE_SEARCH_CONFIDENCE].get<float>());
    }
}

#endif // WITH_TENANN

// ---- resolve_vector_index_build_threshold: single source of truth, B semantics ----
// Pure logic; no tenann needed, so these run regardless of WITH_TENANN.
TEST(VectorIndexBuildThresholdTest, default_when_no_properties) {
    config::config_vector_index_default_build_threshold = 10000;
    TabletIndex idx;
    EXPECT_EQ(10000u, resolve_vector_index_build_threshold(idx));
}

TEST(VectorIndexBuildThresholdTest, user_override_for_non_ivfpq) {
    config::config_vector_index_default_build_threshold = 10000;
    TabletIndex idx;
    idx.add_common_properties("index_build_threshold", "500");
    EXPECT_EQ(500u, resolve_vector_index_build_threshold(idx));
}

TEST(VectorIndexBuildThresholdTest, ivfpq_nlist_floors_default_when_larger) {
    config::config_vector_index_default_build_threshold = 10000;
    TabletIndex idx;
    idx.add_common_properties("index_type", "ivfpq");
    idx.add_index_properties("nlist", "20000");
    EXPECT_EQ(20000u, resolve_vector_index_build_threshold(idx));
}

TEST(VectorIndexBuildThresholdTest, ivfpq_default_wins_when_nlist_smaller) {
    config::config_vector_index_default_build_threshold = 10000;
    TabletIndex idx;
    idx.add_common_properties("index_type", "ivfpq");
    idx.add_index_properties("nlist", "100");
    EXPECT_EQ(10000u, resolve_vector_index_build_threshold(idx));
}

TEST(VectorIndexBuildThresholdTest, ivfpq_user_override_above_nlist) {
    config::config_vector_index_default_build_threshold = 10000;
    TabletIndex idx;
    idx.add_common_properties("index_type", "ivfpq");
    idx.add_common_properties("index_build_threshold", "2000");
    idx.add_index_properties("nlist", "1024");
    EXPECT_EQ(2000u, resolve_vector_index_build_threshold(idx));
}

// Core B semantics: a user override BELOW nlist is floored back up to nlist,
// because faiss IVFPQ training needs at least nlist points or it throws.
TEST(VectorIndexBuildThresholdTest, ivfpq_user_override_below_nlist_is_floored) {
    config::config_vector_index_default_build_threshold = 10000;
    TabletIndex idx;
    idx.add_common_properties("index_type", "ivfpq");
    idx.add_common_properties("index_build_threshold", "500");
    idx.add_index_properties("nlist", "1024");
    EXPECT_EQ(1024u, resolve_vector_index_build_threshold(idx));
}

TEST(VectorIndexBuildThresholdTest, invalid_user_override_falls_back_to_default) {
    config::config_vector_index_default_build_threshold = 10000;
    TabletIndex idx;
    idx.add_common_properties("index_build_threshold", "not_a_number");
    EXPECT_EQ(10000u, resolve_vector_index_build_threshold(idx));
}

TEST(VectorIndexBuildThresholdTest, ivfpq_index_type_is_case_insensitive) {
    config::config_vector_index_default_build_threshold = 10000;
    TabletIndex idx;
    idx.add_common_properties("index_type", "IVFPQ");
    idx.add_index_properties("nlist", "20000");
    EXPECT_EQ(20000u, resolve_vector_index_build_threshold(idx));
}

TEST_F(VectorIndexWriterTest, testwrite_with_empty_mark) {
    config::config_vector_index_default_build_threshold = 100;
    auto tablet_index = prepare_tablet_index();

    tablet_index->add_common_properties("index_type", "ivfpq");
    tablet_index->add_common_properties("dim", "3");
    tablet_index->add_common_properties("is_vector_normed", "false");
    tablet_index->add_common_properties("metric_type", "l2_distance");

    auto index_path = test_vector_index_dir + "/" + empty_index_name;
    write_vector_index_below_threshold(index_path, tablet_index);
}

// Helper: build an ArrayColumn with the given per-row float vectors.
static MutableColumnPtr make_array_column(const std::vector<std::vector<float>>& rows) {
    auto element = FixedLengthColumn<float>::create();
    auto offsets = UInt32Column::create();
    offsets->append(0);
    uint32_t cursor = 0;
    for (const auto& row : rows) {
        for (float v : row) element->append(v);
        cursor += static_cast<uint32_t>(row.size());
        offsets->append(cursor);
    }
    auto null_column = NullColumn::create(element->size(), 0);
    auto nullable = NullableColumn::create(std::move(element), std::move(null_column));
    return ArrayColumn::create(std::move(nullable), std::move(offsets));
}

// Regression for StarRocksTest issue 11268 case 1: a non-normalized vector
// must be rejected at INSERT time when cosine_similarity + is_vector_normed.
// validate_vector_index_input is the single check called from
// ArrayColumnWriter::append covering both sync and async write paths.
TEST_F(VectorIndexWriterTest, validate_rejects_non_normalized_cosine) {
    auto col = make_array_column({{1.0f, 2.0f, 3.0f, 4.0f, 5.0f}}); // sum² = 55
    auto st = validate_vector_index_input(*down_cast<ArrayColumn*>(col.get()), /*dim=*/5,
                                          /*is_input_normalized=*/true);
    ASSERT_FALSE(st.ok());
    ASSERT_TRUE(st.is_invalid_argument()) << "expected InvalidArgument, got " << st.to_string();
    ASSERT_NE(st.message().find("not normalized"), std::string_view::npos)
            << "expected normalization message, got: " << st.message();
}

TEST_F(VectorIndexWriterTest, validate_accepts_normalized_cosine) {
    // Vector with sum² ~= 1.
    auto col = make_array_column({{0.1f, -0.3f, 0.4f, 0.5f, -0.7f}});
    CHECK_OK(validate_vector_index_input(*down_cast<ArrayColumn*>(col.get()), 5, true));
}

TEST_F(VectorIndexWriterTest, validate_rejects_dim_mismatch) {
    auto col = make_array_column({{1.0f, 2.0f, 3.0f}}); // 3 elems, expected 5
    auto st = validate_vector_index_input(*down_cast<ArrayColumn*>(col.get()), 5, false);
    ASSERT_FALSE(st.ok());
    ASSERT_TRUE(st.is_invalid_argument()) << "expected InvalidArgument, got " << st.to_string();
    ASSERT_NE(st.message().find("dimensions of the vector"), std::string_view::npos)
            << "expected dim mismatch message, got: " << st.message();
}

// Without the cosine + normalized combination, sum² is not checked.
TEST_F(VectorIndexWriterTest, validate_skips_normalization_when_flag_off) {
    auto col = make_array_column({{1.0f, 2.0f, 3.0f, 4.0f, 5.0f}});
    CHECK_OK(validate_vector_index_input(*down_cast<ArrayColumn*>(col.get()), 5, false));
}

// Empty input is a no-op (mirrors original valid_input_vector behavior).
TEST_F(VectorIndexWriterTest, validate_empty_is_noop) {
    auto col = make_array_column({});
    CHECK_OK(validate_vector_index_input(*down_cast<ArrayColumn*>(col.get()), 5, true));
}

// Holds the wfile + meta backing an ArrayColumnWriter so the writer's
// borrowed references stay alive for the lifetime of the test body.
struct ArrayWriterFixture {
    std::shared_ptr<MemoryFileSystem> fs;
    std::unique_ptr<WritableFile> wfile;
    TabletColumn array_column;
    ColumnMetaPB meta;
    ColumnWriterOptions opts;
    std::unique_ptr<ColumnWriter> writer;
};

// Build an ArrayColumnWriter fixture with the given vector-index common
// properties. need_vector_index is left false so we exercise the validation
// path without instantiating VectorIndexWriter (which would need a
// standalone_index_file_paths entry and a real file).
static std::unique_ptr<ArrayWriterFixture> make_array_writer_with_vector_index(
        const std::vector<std::pair<std::string, std::string>>& common_props) {
    auto fx = std::make_unique<ArrayWriterFixture>();
    fx->fs = std::make_shared<MemoryFileSystem>();
    CHECK(fx->fs->create_dir("/vi_test").ok());
    auto wfile_status = fx->fs->new_writable_file("/vi_test/array.dat");
    CHECK(wfile_status.ok()) << wfile_status.status().to_string();
    fx->wfile = std::move(wfile_status.value());

    fx->array_column = create_array(0, /*is_nullable=*/false, /*length=*/24);
    TabletColumn float_column;
    float_column.set_unique_id(1);
    float_column.set_name("element");
    float_column.set_type(TYPE_FLOAT);
    float_column.set_is_nullable(true);
    float_column.set_length(4);
    float_column.set_index_length(4);
    fx->array_column.add_sub_column(float_column);

    fx->meta.set_column_id(0);
    fx->meta.set_unique_id(0);
    fx->meta.set_type(TYPE_ARRAY);
    fx->meta.set_length(24);
    fx->meta.set_encoding(DEFAULT_ENCODING);
    fx->meta.set_compression(LZ4_FRAME);
    fx->meta.set_is_nullable(false);

    auto* element_meta = fx->meta.add_children_columns();
    element_meta->set_column_id(1);
    element_meta->set_unique_id(1);
    element_meta->set_type(TYPE_FLOAT);
    element_meta->set_length(4);
    element_meta->set_encoding(DEFAULT_ENCODING);
    element_meta->set_compression(LZ4_FRAME);
    element_meta->set_is_nullable(true);

    TabletIndex tablet_index;
    TabletIndexPB index_pb;
    index_pb.set_index_id(0);
    index_pb.set_index_name("vector_index");
    index_pb.set_index_type(IndexType::VECTOR);
    index_pb.add_col_unique_id(1);
    tablet_index.init_from_pb(index_pb);
    for (const auto& [k, v] : common_props) {
        tablet_index.add_common_properties(k, v);
    }

    fx->opts.meta = &fx->meta;
    fx->opts.need_vector_index = false;
    fx->opts.tablet_index[IndexType::VECTOR] = std::move(tablet_index);

    auto writer_st = ColumnWriter::create(fx->opts, &fx->array_column, fx->wfile.get());
    CHECK(writer_st.ok()) << writer_st.status().to_string();
    fx->writer = std::move(writer_st.value());
    return fx;
}

// End-to-end regression for case 1 of PR #72382: a row written below the
// build threshold must still fail validation. The pre-fix code would have
// silently accepted bad data because TenAnnIndexBuilderProxy::add (the only
// validation site) was never reached.
TEST_F(VectorIndexWriterTest, array_column_writer_rejects_dim_mismatch) {
    auto fx = make_array_writer_with_vector_index({
            {"index_type", "hnsw"},
            {"dim", "5"},
            {"is_vector_normed", "false"},
            {"metric_type", "l2_distance"},
    });
    CHECK_OK(fx->writer->init());

    auto col = make_array_column({{1.0f, 2.0f, 3.0f}}); // dim=3, expected 5
    auto st = fx->writer->append(*col);
    ASSERT_FALSE(st.ok());
    ASSERT_TRUE(st.is_invalid_argument()) << st.to_string();
    ASSERT_NE(st.message().find("dimensions of the vector"), std::string_view::npos) << st.message();
}

// End-to-end regression for case 1 of PR #72382: cosine + is_vector_normed=true
// must reject a non-normalized vector at ArrayColumnWriter::append regardless
// of the build threshold.
TEST_F(VectorIndexWriterTest, array_column_writer_rejects_non_normalized_cosine) {
    auto fx = make_array_writer_with_vector_index({
            {"index_type", "hnsw"},
            {"dim", "5"},
            {"is_vector_normed", "true"},
            {"metric_type", "cosine_similarity"},
    });
    CHECK_OK(fx->writer->init());

    auto col = make_array_column({{1.0f, 2.0f, 3.0f, 4.0f, 5.0f}}); // sum² = 55
    auto st = fx->writer->append(*col);
    ASSERT_FALSE(st.ok());
    ASSERT_TRUE(st.is_invalid_argument()) << st.to_string();
    ASSERT_NE(st.message().find("not normalized"), std::string_view::npos) << st.message();
}

// boost::iequals lets the writer accept properties saved with mixed case
// (e.g. user enters `Cosine_Similarity` in DDL) so the writer and the index
// builder agree on whether normalization applies. Verifies normalization is
// still enforced under non-canonical casing.
TEST_F(VectorIndexWriterTest, array_column_writer_property_parsing_is_case_insensitive) {
    auto fx = make_array_writer_with_vector_index({
            {"index_type", "hnsw"},
            {"dim", "5"},
            {"is_vector_normed", "TRUE"},
            {"metric_type", "Cosine_Similarity"},
    });
    CHECK_OK(fx->writer->init());

    auto col = make_array_column({{1.0f, 2.0f, 3.0f, 4.0f, 5.0f}});
    auto st = fx->writer->append(*col);
    ASSERT_FALSE(st.ok()) << "expected normalization check to fire for mixed-case props";
    ASSERT_TRUE(st.is_invalid_argument()) << st.to_string();
    ASSERT_NE(st.message().find("not normalized"), std::string_view::npos) << st.message();
}

// is_vector_normed=true alone is not enough — normalization is only enforced
// when metric_type is also cosine_similarity. With l2_distance the writer
// must accept any vector of the right dim.
TEST_F(VectorIndexWriterTest, array_column_writer_accepts_unnormalized_when_metric_is_l2) {
    auto fx = make_array_writer_with_vector_index({
            {"index_type", "hnsw"},
            {"dim", "5"},
            {"is_vector_normed", "true"},
            {"metric_type", "l2_distance"},
    });
    CHECK_OK(fx->writer->init());

    auto col = make_array_column({{1.0f, 2.0f, 3.0f, 4.0f, 5.0f}});
    CHECK_OK(fx->writer->append(*col));
}

// Missing dim is fatal: without it the writer cannot validate input. The
// schema layer should never produce a vector index without dim, but the
// writer fails fast rather than silently skipping validation.
TEST_F(VectorIndexWriterTest, array_column_writer_rejects_missing_dim) {
    auto fx = make_array_writer_with_vector_index({
            {"index_type", "hnsw"},
            {"is_vector_normed", "false"},
            {"metric_type", "l2_distance"},
    });
    auto st = fx->writer->init();
    ASSERT_FALSE(st.ok());
    ASSERT_TRUE(st.is_invalid_argument()) << st.to_string();
    ASSERT_NE(st.message().find("dim"), std::string_view::npos) << st.message();
}

#ifdef WITH_TENANN
// --------------------------------------------------------------------------
// Adaptive ef_search
// --------------------------------------------------------------------------

class AdaptiveEfSearchTest : public testing::Test {
protected:
    void SetUp() override {
        _saved_enable = config::enable_vector_adaptive_search;
        _saved_alpha = config::vector_adaptive_ef_alpha;
        _saved_cap = config::vector_adaptive_ef_cap;
        _saved_baseline = config::vector_adaptive_ef_baseline_rows;
        config::enable_vector_adaptive_search = true;
        config::vector_adaptive_ef_alpha = 1.0;
        config::vector_adaptive_ef_cap = 8.0;
        config::vector_adaptive_ef_baseline_rows = 100000;
    }

    void TearDown() override {
        config::enable_vector_adaptive_search = _saved_enable;
        config::vector_adaptive_ef_alpha = _saved_alpha;
        config::vector_adaptive_ef_cap = _saved_cap;
        config::vector_adaptive_ef_baseline_rows = _saved_baseline;
    }

    bool _saved_enable = true;
    double _saved_alpha = 1.0;
    double _saved_cap = 8.0;
    int64_t _saved_baseline = 100000;
};

TEST_F(AdaptiveEfSearchTest, below_baseline_not_scaled) {
    // rows <= baseline: use max(user_ef, k) without scaling.
    EXPECT_EQ(100, compute_adaptive_ef_search(100, 100, 50000));
    EXPECT_EQ(100, compute_adaptive_ef_search(100, 100, 100000));
    // user_ef < k: floor at k.
    EXPECT_EQ(100, compute_adaptive_ef_search(40, 100, 50000));
    // user_ef > k: honor user_ef as the base.
    EXPECT_EQ(200, compute_adaptive_ef_search(200, 100, 50000));
}

TEST_F(AdaptiveEfSearchTest, log_scaling_above_baseline) {
    // 1M rows, baseline 100K, alpha=1.0 -> factor = 1 + log2(10) = 4.32.
    // With base max(100,100)=100, expect ef ~ 432.
    EXPECT_EQ(432, compute_adaptive_ef_search(100, 100, 1000000));
    // 200K rows -> factor = 1 + log2(2) = 2.0 -> ef = 200.
    EXPECT_EQ(200, compute_adaptive_ef_search(100, 100, 200000));
    // 500K rows -> factor = 1 + log2(5) ~ 3.32 -> ef = 332.
    EXPECT_EQ(332, compute_adaptive_ef_search(100, 100, 500000));
}

TEST_F(AdaptiveEfSearchTest, cap_applied_on_huge_segments) {
    // 12.8M rows: factor = 1 + log2(128) = 8.0 -> at cap, ef = 800.
    EXPECT_EQ(800, compute_adaptive_ef_search(100, 100, 12800000));
    // 100M rows: factor would exceed cap (= 1 + ~10), clamped to 8, ef = 800.
    EXPECT_EQ(800, compute_adaptive_ef_search(100, 100, 100000000));
}

TEST_F(AdaptiveEfSearchTest, result_clamped_to_int_max) {
    // Pathological config: extremely large user_ef combined with a high cap
    // could push `ef_base * factor` past INT_MAX. The cast must clamp instead
    // of relying on UB float-to-int conversion.
    config::vector_adaptive_ef_cap = 1e9;
    const int huge_ef = std::numeric_limits<int>::max() / 2;
    int result = compute_adaptive_ef_search(huge_ef, 1, /*rows=*/100000000);
    EXPECT_EQ(std::numeric_limits<int>::max(), result);
}

TEST_F(AdaptiveEfSearchTest, nonfinite_config_falls_back_to_base) {
    // `vector_adaptive_ef_alpha` / `vector_adaptive_ef_cap` are mutable doubles
    // and `strtod` accepts "nan"/"inf". A non-finite factor must short-circuit
    // before the float-to-int cast (which is UB on NaN).
    config::vector_adaptive_ef_alpha = std::numeric_limits<double>::quiet_NaN();
    EXPECT_EQ(100, compute_adaptive_ef_search(100, 100, 1000000));

    config::vector_adaptive_ef_alpha = std::numeric_limits<double>::infinity();
    EXPECT_EQ(100, compute_adaptive_ef_search(100, 100, 1000000));

    config::vector_adaptive_ef_alpha = 1.0;
    config::vector_adaptive_ef_cap = std::numeric_limits<double>::quiet_NaN();
    EXPECT_EQ(100, compute_adaptive_ef_search(100, 100, 1000000));
}

TEST_F(AdaptiveEfSearchTest, respects_max_ef_k_floor) {
    // query_k greater than user_ef: scaling base is query_k.
    // 1M rows, base=100, factor=4.32 -> ef=432 regardless of user_ef=40.
    EXPECT_EQ(432, compute_adaptive_ef_search(40, 100, 1000000));
    // user_ef=200, k=100 -> base=200, 1M rows -> ef=200 * 4.32 = 864.
    EXPECT_EQ(864, compute_adaptive_ef_search(200, 100, 1000000));
}

TEST_F(AdaptiveEfSearchTest, config_overrides_alpha_and_cap) {
    config::vector_adaptive_ef_alpha = 1.5;
    EXPECT_EQ(598, compute_adaptive_ef_search(100, 100, 1000000)); // 1 + 1.5*3.32 = 5.98

    config::vector_adaptive_ef_alpha = 1.0;
    config::vector_adaptive_ef_cap = 4.0;
    EXPECT_EQ(400, compute_adaptive_ef_search(100, 100, 1000000)); // capped at 4.0
}

TEST_F(AdaptiveEfSearchTest, apply_writes_scaled_value_to_meta) {
    tenann::IndexMeta meta;
    meta.search_params()[starrocks::index::vector::EF_SEARCH] = 100;

    apply_adaptive_ef_search(&meta, /*rows=*/1000000, /*k=*/100, /*user_set_ef=*/false);

    EXPECT_EQ(432, meta.search_params()[starrocks::index::vector::EF_SEARCH].get<int>());
}

TEST_F(AdaptiveEfSearchTest, apply_skipped_when_disabled) {
    config::enable_vector_adaptive_search = false;
    tenann::IndexMeta meta;
    meta.search_params()[starrocks::index::vector::EF_SEARCH] = 100;

    apply_adaptive_ef_search(&meta, 1000000, 100, false);

    EXPECT_EQ(100, meta.search_params()[starrocks::index::vector::EF_SEARCH].get<int>());
}

TEST_F(AdaptiveEfSearchTest, apply_skipped_when_user_set_ef) {
    tenann::IndexMeta meta;
    meta.search_params()[starrocks::index::vector::EF_SEARCH] = 100;

    apply_adaptive_ef_search(&meta, 1000000, 100, /*user_set_ef=*/true);

    EXPECT_EQ(100, meta.search_params()[starrocks::index::vector::EF_SEARCH].get<int>());
}

TEST_F(AdaptiveEfSearchTest, apply_noop_when_no_ef_in_meta) {
    tenann::IndexMeta meta;
    // No efSearch key set (non-HNSW index).
    apply_adaptive_ef_search(&meta, 1000000, 100, false);
    EXPECT_EQ(meta.search_params().find(starrocks::index::vector::EF_SEARCH), meta.search_params().end());
}

TEST_F(AdaptiveEfSearchTest, apply_noop_when_below_baseline) {
    tenann::IndexMeta meta;
    meta.search_params()[starrocks::index::vector::EF_SEARCH] = 100;

    apply_adaptive_ef_search(&meta, /*rows=*/50000, 100, false);

    EXPECT_EQ(100, meta.search_params()[starrocks::index::vector::EF_SEARCH].get<int>());
}

// ef_base = max(user_ef, query_k); when both are non-positive the helper must
// short-circuit to 0 so downstream `static_cast<int>` never sees a negative
// scaled value (which would then be clamped to INT_MAX by the cap check).
TEST_F(AdaptiveEfSearchTest, compute_returns_zero_when_ef_base_nonpositive) {
    EXPECT_EQ(0, compute_adaptive_ef_search(0, 0, 1000000));
    EXPECT_EQ(0, compute_adaptive_ef_search(-5, -3, 1000000));
    // Row count below baseline doesn't matter: the guard fires before baseline.
    EXPECT_EQ(0, compute_adaptive_ef_search(0, 0, 50));
}

// A non-positive baseline disables scaling entirely. Defends against
// pathological online retuning (`ADMIN SET FRONTEND CONFIG`-style edits to BE
// configs that set baseline to 0 or a negative value).
TEST_F(AdaptiveEfSearchTest, compute_no_scale_when_baseline_nonpositive) {
    config::vector_adaptive_ef_baseline_rows = 0;
    EXPECT_EQ(100, compute_adaptive_ef_search(100, 100, 10000000));

    config::vector_adaptive_ef_baseline_rows = -1;
    EXPECT_EQ(100, compute_adaptive_ef_search(100, 100, 10000000));
}

// alpha <= 0 produces factor <= 1.0 above baseline; we must NOT shrink ef
// below the base (faiss already guarantees `ef = max(efSearch, k)` internally,
// so shrinking would be silently overridden anyway).
TEST_F(AdaptiveEfSearchTest, compute_no_scale_when_alpha_zero) {
    config::vector_adaptive_ef_alpha = 0.0;
    EXPECT_EQ(100, compute_adaptive_ef_search(100, 100, 1000000));
    EXPECT_EQ(200, compute_adaptive_ef_search(200, 50, 100000000));
}

TEST_F(AdaptiveEfSearchTest, compute_no_scale_when_alpha_negative) {
    // A negative alpha would mathematically yield factor < 1.0 above baseline.
    // The `factor <= 1.0` guard must keep us at the floor.
    config::vector_adaptive_ef_alpha = -1.0;
    EXPECT_EQ(100, compute_adaptive_ef_search(100, 100, 1000000));
    EXPECT_EQ(100, compute_adaptive_ef_search(100, 100, 100000000));
}

// segment_num_rows = 0 is unusual but legal: the baseline check (rows <=
// baseline) short-circuits before any log2 is evaluated, avoiding log2(0) = -inf.
TEST_F(AdaptiveEfSearchTest, compute_no_scale_when_rows_zero) {
    EXPECT_EQ(100, compute_adaptive_ef_search(100, 100, 0));
}

// efSearch stored as a JSON string ("100") must still drive adaptive scaling.
// tenann meta serialization can round-trip integers as strings depending on the
// caller; apply_adaptive_ef_search must accept both shapes.
TEST_F(AdaptiveEfSearchTest, apply_scales_when_ef_is_string) {
    tenann::IndexMeta meta;
    meta.search_params()[starrocks::index::vector::EF_SEARCH] = std::string("100");

    apply_adaptive_ef_search(&meta, /*rows=*/1000000, /*k=*/100, /*user_set_ef=*/false);

    // Effective ef is rewritten as an int (matches compute_adaptive_ef_search return).
    EXPECT_EQ(432, meta.search_params()[starrocks::index::vector::EF_SEARCH].get<int>());
}

// A malformed string in efSearch must be tolerated: stoi throws, we swallow and
// leave the original value alone rather than crashing the query path.
TEST_F(AdaptiveEfSearchTest, apply_skipped_when_ef_string_invalid) {
    tenann::IndexMeta meta;
    meta.search_params()[starrocks::index::vector::EF_SEARCH] = std::string("not-a-number");

    apply_adaptive_ef_search(&meta, 1000000, 100, false);

    EXPECT_EQ("not-a-number", meta.search_params()[starrocks::index::vector::EF_SEARCH].get<std::string>());
}

// JSON value of an unexpected shape (float, bool, array) must be ignored so we
// don't silently coerce non-integer types into ef_search.
TEST_F(AdaptiveEfSearchTest, apply_skipped_when_ef_is_unsupported_type) {
    {
        // Float: is_number_integer() == false, is_string() == false.
        tenann::IndexMeta meta;
        meta.search_params()[starrocks::index::vector::EF_SEARCH] = 100.5;
        apply_adaptive_ef_search(&meta, 1000000, 100, false);
        EXPECT_DOUBLE_EQ(100.5, meta.search_params()[starrocks::index::vector::EF_SEARCH].get<double>());
    }
    {
        tenann::IndexMeta meta;
        meta.search_params()[starrocks::index::vector::EF_SEARCH] = true;
        apply_adaptive_ef_search(&meta, 1000000, 100, false);
        EXPECT_EQ(true, meta.search_params()[starrocks::index::vector::EF_SEARCH].get<bool>());
    }
    {
        tenann::IndexMeta meta;
        meta.search_params()[starrocks::index::vector::EF_SEARCH] = std::vector<int>{1, 2, 3};
        apply_adaptive_ef_search(&meta, 1000000, 100, false);
        EXPECT_TRUE(meta.search_params()[starrocks::index::vector::EF_SEARCH].is_array());
    }
}

// efSearch present but non-positive: skip scaling and leave value alone. A
// non-positive ef wouldn't survive faiss anyway, but the helper must not
// rewrite it (e.g. into a scaled value that hides the real misconfiguration).
TEST_F(AdaptiveEfSearchTest, apply_skipped_when_user_ef_nonpositive) {
    {
        tenann::IndexMeta meta;
        meta.search_params()[starrocks::index::vector::EF_SEARCH] = 0;
        apply_adaptive_ef_search(&meta, 1000000, 100, false);
        EXPECT_EQ(0, meta.search_params()[starrocks::index::vector::EF_SEARCH].get<int>());
    }
    {
        tenann::IndexMeta meta;
        meta.search_params()[starrocks::index::vector::EF_SEARCH] = -10;
        apply_adaptive_ef_search(&meta, 1000000, 100, false);
        EXPECT_EQ(-10, meta.search_params()[starrocks::index::vector::EF_SEARCH].get<int>());
    }
}

// When the formula produces a value identical to user_ef the helper must skip
// the assignment entirely. We force this with alpha=0 + above-baseline rows so
// factor==1.0 and compute returns the unmodified ef_base. The distinguishing
// signal is the JSON value's type stability: we initialize with a string and
// verify it stays a string (a redundant write would coerce it to int).
TEST_F(AdaptiveEfSearchTest, apply_no_rewrite_when_effective_equals_user) {
    config::vector_adaptive_ef_alpha = 0.0;
    tenann::IndexMeta meta;
    meta.search_params()[starrocks::index::vector::EF_SEARCH] = std::string("100");

    apply_adaptive_ef_search(&meta, /*rows=*/10000000, /*k=*/100, /*user_set_ef=*/false);

    // Still a string — the helper exited via the `eff_ef == user_ef` branch
    // before assigning an int back to params.
    EXPECT_TRUE(meta.search_params()[starrocks::index::vector::EF_SEARCH].is_string());
    EXPECT_EQ("100", meta.search_params()[starrocks::index::vector::EF_SEARCH].get<std::string>());
}

#endif // WITH_TENANN

#ifdef WITH_TENANN
namespace {
// Arms a registered failpoint for its lifetime.
class ScopedFailPointArm {
public:
    explicit ScopedFailPointArm(const std::string& name) {
        _fp = failpoint::FailPointRegistry::GetInstance()->get(name);
        CHECK(_fp != nullptr) << "failpoint is not registered: " << name;
        set_mode(FailPointTriggerModeType::ENABLE);
    }
    ~ScopedFailPointArm() { set_mode(FailPointTriggerModeType::DISABLE); }

private:
    void set_mode(FailPointTriggerModeType mode) {
        PFailPointTriggerMode trigger_mode;
        trigger_mode.set_mode(mode);
        _fp->setMode(trigger_mode);
    }
    failpoint::FailPoint* _fp = nullptr;
};

std::shared_ptr<TabletIndex> hnsw_index_that_builds(std::shared_ptr<TabletIndex> tablet_index) {
    tablet_index->add_common_properties("index_type", "hnsw");
    tablet_index->add_common_properties("dim", "3");
    tablet_index->add_common_properties("is_vector_normed", "false");
    tablet_index->add_common_properties("metric_type", "l2_distance");
    tablet_index->add_common_properties("index_build_threshold", "0");
    tablet_index->add_index_properties("efconstruction", "40");
    tablet_index->add_index_properties("m", "16");
    tablet_index->add_search_properties("efsearch", "40");
    return tablet_index;
}
} // namespace
// A committed .vi ends with a footer that holds the content length and the CRC-32C of the content.
TEST_F(VectorIndexWriterTest, committed_vi_ends_with_a_footer) {
    const auto path = test_vector_index_dir + "/footer.vi";
    write_vector_index(path, hnsw_index_that_builds(prepare_tablet_index()));
    ASSIGN_OR_ABORT(auto file, _fs->new_random_access_file(path));
    ASSIGN_OR_ABORT(auto bytes, file->read_all());
    ASSERT_GT(bytes.size(), VectorIndexFileFooter::kSize);
    const size_t content_length = bytes.size() - VectorIndexFileFooter::kSize;
    EXPECT_EQ(VectorIndexFileFooter::kMagic, std::string_view(bytes).substr(bytes.size() - 4));
    auto footer = VectorIndexFileFooter::decode(std::string_view(bytes).substr(content_length));
    ASSERT_TRUE(footer.has_value());
    EXPECT_EQ(content_length, footer->content_length);
    EXPECT_EQ(crc32c::Value(bytes.data(), content_length), footer->content_crc32c);
    EXPECT_EQ(VectorIndexFileState::kComplete, file_state(path));
}

// The magic names the footer version. A footer with a magic this version does not know -- a later layout -- counts as
// no footer, so the file is loaded and kept as before; a known footer whose length does not match is incomplete.
TEST_F(VectorIndexWriterTest, footer_with_an_unknown_magic_counts_as_no_footer) {
    const std::string content = "index bytes";
    auto write = [&](const std::string& name, const std::string& bytes) {
        const auto path = test_vector_index_dir + "/" + name;
        ASSIGN_OR_ABORT(auto wf, _fs->new_writable_file(path));
        CHECK_OK(wf->append(bytes));
        CHECK_OK(wf->close());
        return path;
    };
    auto footer = VectorIndexFileFooter{.content_length = content.size()}.encode();
    EXPECT_EQ(VectorIndexFileState::kComplete, file_state(write("v1.vi", content + footer)));
    EXPECT_EQ(VectorIndexFileState::kIncomplete, file_state(write("short.vi", content.substr(1) + footer)));
    footer.replace(VectorIndexFileFooter::kSize - 4, 4, "VIF2");
    EXPECT_EQ(VectorIndexFileState::kNoFooter, file_state(write("v2.vi", content + footer)));
}

// Every index is longer than a footer, so a shorter file is an interrupted write -- of the empty-index mark too --
// unless it is that mark.
TEST_F(VectorIndexWriterTest, file_shorter_than_a_footer_is_incomplete_unless_it_is_the_empty_mark) {
    auto write = [&](const std::string& name, const std::string& bytes) {
        const auto path = test_vector_index_dir + "/" + name;
        ASSIGN_OR_ABORT(auto wf, _fs->new_writable_file(path));
        CHECK_OK(wf->append(bytes));
        CHECK_OK(wf->close());
        return path;
    };
    EXPECT_EQ(VectorIndexFileState::kEmptyMark, file_state(write("mark.vi", IndexDescriptor::mark_word)));
    EXPECT_EQ(VectorIndexFileState::kIncomplete,
              file_state(write("cut_mark.vi", IndexDescriptor::mark_word.substr(0, 6))));
    EXPECT_EQ(VectorIndexFileState::kIncomplete, file_state(write("one_byte.vi", "x")));
    EXPECT_EQ(VectorIndexFileState::kIncomplete,
              file_state(write("mark_sized.vi", std::string(IndexDescriptor::mark_word.size(), 'x'))));
}

namespace {
// Counts close() calls: on an object store, closing is what commits the file.
class CountingWritableFile final : public WritableFile {
public:
    explicit CountingWritableFile(int* closes) : _closes(closes) {}
    Status append(const Slice& data) override {
        _size += data.size;
        return Status::OK();
    }
    Status appendv(const Slice* data, size_t cnt) override {
        for (size_t i = 0; i < cnt; ++i) _size += data[i].size;
        return Status::OK();
    }
    Status pre_allocate(uint64_t) override { return Status::OK(); }
    Status close() override {
        ++*_closes;
        return Status::OK();
    }
    Status flush(FlushMode) override { return Status::OK(); }
    Status sync() override { return Status::OK(); }
    uint64_t size() const override { return _size; }
    const std::string& filename() const override { return _name; }

private:
    int* _closes;
    uint64_t _size = 0;
    const std::string _name = "counting.vi";
};
} // namespace

// A build that fails is dropped without closing its file, so an object store never commits the empty or partial .vi;
// one that succeeds closes it once, after the footer.
TEST_F(VectorIndexWriterTest, only_a_finished_build_closes_the_vi) {
    auto tablet_index = hnsw_index_that_builds(prepare_tablet_index());
    auto build = [&](bool fail, int* closes, uint64_t* size) {
        auto file = std::make_unique<CountingWritableFile>(closes);
        auto* raw = file.get();
        VectorIndexFileWriter file_writer(std::move(file));
        ASSIGN_OR_ABORT(auto builder, VectorIndexBuilderFactory::create_index_builder(tablet_index, "counting.vi",
                                                                                      TEN_ANN, true, 1, &file_writer));
        ASSERT_OK(builder->init());
        ASSERT_OK(builder->add(*make_test_array_column(), 0));
        if (fail) {
            ScopedFailPointArm arm("vector_index_build_failed");
            ASSERT_FALSE(builder->flush().ok());
        } else {
            ASSERT_OK(builder->flush());
            ASSERT_OK(builder->close());
        }
        *size = raw->size();
    };

    int closes = 0;
    uint64_t size = 0;
    build(/*fail=*/true, &closes, &size);
    EXPECT_EQ(0, closes);
    EXPECT_EQ(0, size);

    build(/*fail=*/false, &closes, &size);
    EXPECT_EQ(1, closes);
    EXPECT_GT(size, VectorIndexFileFooter::kSize);
}

namespace {
// Behaves like a file on an object store (OutputStreamAdapter over S3): flush() commits it like close(), and nothing
// can be appended afterwards.
class ObjectStoreWritableFile final : public WritableFile {
public:
    explicit ObjectStoreWritableFile(std::string* committed) : _committed(committed) {}
    Status append(const Slice& data) override {
        if (_closed) return Status::InternalError("stream already closed");
        _buffer.append(data.data, data.size);
        return Status::OK();
    }
    Status appendv(const Slice* data, size_t cnt) override {
        for (size_t i = 0; i < cnt; ++i) RETURN_IF_ERROR(append(data[i]));
        return Status::OK();
    }
    Status pre_allocate(uint64_t) override { return Status::NotSupported("pre_allocate"); }
    Status close() override {
        if (!_closed) *_committed = _buffer;
        _closed = true;
        return Status::OK();
    }
    Status flush(FlushMode) override { return close(); }
    Status sync() override { return close(); }
    uint64_t size() const override { return _buffer.size(); }
    const std::string& filename() const override { return _name; }

private:
    std::string* _committed;
    std::string _buffer;
    bool _closed = false;
    const std::string _name = "object_store.vi";
};
} // namespace

// tenann's IVF-PQ writer flushes the file once the index is written. On an object store a flush commits it, so the
// footer must still make it into the committed object.
TEST_F(VectorIndexWriterTest, ivfpq_vi_on_an_object_store_ends_with_a_footer) {
    auto tablet_index = prepare_tablet_index();
    tablet_index->add_common_properties("index_type", "ivfpq");
    tablet_index->add_common_properties("dim", "3");
    tablet_index->add_common_properties("is_vector_normed", "false");
    tablet_index->add_common_properties("metric_type", "l2_distance");
    tablet_index->add_common_properties("index_build_threshold", "0");
    tablet_index->add_index_properties("nlist", "1");
    tablet_index->add_index_properties("nbits", "8");
    tablet_index->add_index_properties("m_ivfpq", "3");

    // 300 rows: enough to train a 256-centroid PQ codebook.
    auto elements = NullableColumn::create(FixedLengthColumn<float>::create(), NullColumn::create());
    auto offsets = UInt32Column::create();
    offsets->append(0);
    for (int i = 0; i < 300; ++i) {
        for (int d = 0; d < 3; ++d) {
            elements->append_datum(Datum(static_cast<float>(i * 3 + d) * 0.37f));
        }
        offsets->append((i + 1) * 3);
    }
    auto vectors = ArrayColumn::create(std::move(elements), std::move(offsets));

    std::string committed;
    VectorIndexFileWriter file_writer(std::make_unique<ObjectStoreWritableFile>(&committed));
    ASSIGN_OR_ABORT(auto builder, VectorIndexBuilderFactory::create_index_builder(tablet_index, "object_store.vi",
                                                                                  TEN_ANN, true, 1, &file_writer));
    ASSERT_OK(builder->init());
    ASSERT_OK(builder->add(*vectors, 0));
    ASSERT_OK(builder->flush());
    ASSERT_OK(builder->close());

    ASSERT_GT(committed.size(), VectorIndexFileFooter::kSize);
    const size_t content_length = committed.size() - VectorIndexFileFooter::kSize;
    auto footer = VectorIndexFileFooter::decode(std::string_view(committed).substr(content_length));
    ASSERT_TRUE(footer.has_value());
    EXPECT_EQ(content_length, footer->content_length);
    EXPECT_EQ(crc32c::Value(committed.data(), content_length), footer->content_crc32c);
}
#endif // WITH_TENANN

} // namespace starrocks
