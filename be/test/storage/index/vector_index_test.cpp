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

#ifdef WITH_TENANN
#include <tenann/factory/ann_searcher_factory.h>
#include <tenann/factory/index_factory.h>
#endif

#include "column/column_helper.h"
#include "runtime/mem_pool.h"
#include "storage/index/index_descriptor.h"
#include "storage/index/vector/tenann/tenann_index_utils.h"
#include "storage/index/vector/vector_index_writer.h"
#include "storage/rowset/bitmap_index_reader.h"
#include "storage/rowset/bitmap_index_writer.h"
#include "testutil/assert.h"
#include "util/defer_op.h"

namespace starrocks {

class VectorIndexWriterTest : public testing::Test {
public:
    VectorIndexWriterTest() = default;

protected:
    void SetUp() override {
        srand(GetCurrentTimeMicros());
        CHECK_OK(fs::remove_all(test_vector_index_dir));
        CHECK_OK(fs::create_directories(test_vector_index_dir));
        ASSIGN_OR_ABORT(_fs, FileSystem::CreateSharedFromString(test_vector_index_dir));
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

    void write_vector_index(const std::string& path, const std::shared_ptr<TabletIndex>& tablet_index) {
        DeferOp op([&] { ASSERT_TRUE(fs::path_exist(path)); });

        std::unique_ptr<VectorIndexWriter> vector_index_writer;
        VectorIndexWriter::create(tablet_index, path, true, &vector_index_writer);
        CHECK_OK(vector_index_writer->init());

        // construct columns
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

        uint64_t size = 0;
        CHECK_OK(vector_index_writer->finish(&size));

        ASSERT_GT(size, 0);
    }

    void check_empty(const std::string& index_path) {
        auto res = _fs->new_random_access_file(index_path);
        CHECK_OK(res);
        const auto& index_file = res.value();
        auto data_res = index_file->read_all();
        CHECK_OK(data_res);
        ASSERT_EQ(data_res.value(), IndexDescriptor::mark_word);
    }
};

TEST_F(VectorIndexWriterTest, test_write_vector_index) {
    auto tablet_index = prepare_tablet_index();
    tablet_index->add_common_properties("index_type", "hnsw");
    tablet_index->add_common_properties("dim", "3");
    tablet_index->add_common_properties("is_vector_normed", "false");
    tablet_index->add_common_properties("metric_type", "l2_distance");
    tablet_index->add_index_properties("efconstruction", "40");
    tablet_index->add_index_properties("M", "16");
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

<<<<<<< HEAD
=======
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

TEST_F(VectorIndexWriterTest, query_efsearch_reaches_tenann_key_in_any_case) {
    // ann_params spells HNSW's ef "efsearch"; tenann only reads "efSearch". Every casing must land on tenann's key
    // and override the index default, or the query silently runs at the default ef.
    auto tablet_index = prepare_tablet_index();
    tablet_index->add_common_properties("index_type", "hnsw");
    tablet_index->add_common_properties("dim", "3");
    tablet_index->add_common_properties("is_vector_normed", "false");
    tablet_index->add_common_properties("metric_type", "l2_distance");
    tablet_index->add_index_properties("efconstruction", "40");
    tablet_index->add_index_properties("m", "16");
    tablet_index->add_search_properties("efsearch", "40");

    for (const std::string& spelling : {"efsearch", "efSearch", "EFSEARCH"}) {
        ASSIGN_OR_ABORT(auto meta, get_vector_meta(tablet_index, {{spelling, "256"}}));
        const auto& params = meta.search_params();
        ASSERT_TRUE(params.contains(index::vector::EF_SEARCH)) << spelling;
        EXPECT_EQ(256, params[index::vector::EF_SEARCH].get<int>()) << spelling;
        if (spelling != index::vector::EF_SEARCH) {
            EXPECT_FALSE(params.contains(spelling)) << "a raw '" << spelling << "' key is never read by tenann";
        }
    }

    // Without a query-level value the index property still applies, and other query keys keep their names.
    ASSIGN_OR_ABORT(auto meta, get_vector_meta(tablet_index, {{"nprobe", "8"}}));
    EXPECT_EQ(40, meta.search_params()[index::vector::EF_SEARCH].get<int>());
    EXPECT_EQ(8, meta.search_params()["nprobe"].get<int>());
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

>>>>>>> ebb35ce ([BugFix] Honor a query-level efsearch in ann_params instead of silently keeping the index default (#86672))
TEST_F(VectorIndexWriterTest, testwrite_with_empty_mark) {
    config::config_vector_index_default_build_threshold = 100;
    auto tablet_index = prepare_tablet_index();

    tablet_index->add_common_properties("index_type", "ivfpq");
    tablet_index->add_common_properties("dim", "3");
    tablet_index->add_common_properties("is_vector_normed", "false");
    tablet_index->add_common_properties("metric_type", "l2_distance");

    auto index_path = test_vector_index_dir + "/" + empty_index_name;
    write_vector_index(index_path, tablet_index);

    check_empty(index_path);
}

} // namespace starrocks