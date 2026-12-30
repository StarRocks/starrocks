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

#include "connector/hive/paimon/paimon_global_index_scanner.h"

#include <paimon/global_index/bitmap_scored_global_index_result.h>
#include <thrift/protocol/TCompactProtocol.h>
#include <thrift/transport/TBufferTransports.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <future>
#include <latch>
#include <limits>
#include <numeric>
#include <set>
#include <string_view>

#include "base/coding.h"
#include "base/testutil/assert.h"
#include "base/utility/defer_op.h"
#include "column/chunk.h"
#include "common/runtime_profile.h"
#include "connector/hive/hive_connector.h"
#include "connector/hive/paimon/paimon_global_index_ann.h"
#include "connector/paimon/paimon_global_index_test_util.h"
#include "formats/parquet/parquet_test_util/util.h"
#include "fs/fs_memory.h"
#include "runtime/current_thread.h"
#include "runtime/runtime_state.h"

namespace starrocks {
using namespace paimon_global_index_test;

struct TestGlobalIndexTask {
    TPaimonGlobalIndexScanRange range;
    TPaimonGlobalIndexRequest request;
};

class PaimonGlobalIndexScannerTestAccessor {
public:
    static Status parse(const TestGlobalIndexTask& task) {
        rapidjson::Document predicate;
        return PaimonGlobalIndexScanner::_parse_request(task.range, &task.request, &predicate);
    }
    static Status parse_raw(const TPaimonGlobalIndexScanRange& range, const TPaimonGlobalIndexRequest* request) {
        rapidjson::Document predicate;
        return PaimonGlobalIndexScanner::_parse_request(range, request, &predicate);
    }
    static Status reparse(PaimonGlobalIndexScanner* scanner) { return scanner->_parse_request(); }
    static bool has_reader(PaimonGlobalIndexScanner* scanner, int32_t id) { return scanner->_readers.contains(id); }
    static void set_reader(PaimonGlobalIndexScanner* scanner, int32_t id,
                           std::shared_ptr<paimon::GlobalIndexReader> reader) {
        scanner->_readers[id] = std::move(reader);
    }
    static std::shared_ptr<paimon::GlobalIndexReader> reader(PaimonGlobalIndexScanner* scanner, int32_t id) {
        return scanner->_readers.at(id);
    }
    static std::shared_ptr<PaimonFileSystem> file_system(PaimonGlobalIndexScanner* scanner) {
        return scanner->_paimon_file_system;
    }
    static bool has_resources(const PaimonGlobalIndexScanner& scanner) {
        return scanner._operation || scanner._memory_pool || scanner._paimon_file_system || !scanner._readers.empty();
    }
};

namespace {
std::string empty_key_metadata() {
    // Two empty key bounds followed by the SDK's flags byte.
    return std::string(9, '\0');
}

TPaimonGlobalIndexFieldBinding make_field_binding(int32_t field_id, const std::string& field_type = "int") {
    TPaimonGlobalIndexFieldBinding binding;
    binding.__set_field_id(field_id);
    binding.__set_field_type(field_type);
    return binding;
}

std::string encode_f32_le(std::initializer_list<float> values) {
    std::string bytes;
    bytes.reserve(values.size() * sizeof(float));
    for (float value : values) {
        uint32_t bits = 0;
        std::memcpy(&bits, &value, sizeof(bits));
        for (int i = 0; i < 4; ++i) {
            bytes.push_back(static_cast<char>((bits >> (8 * i)) & 0xff));
        }
    }
    return bytes;
}

TestGlobalIndexTask valid_range() {
    TPaimonGlobalIndexFile file;
    file.__set_field_id(17);
    file.__set_path("/index/segment.btree");
    file.__set_file_size(128);
    file.__set_row_range_from(100);
    file.__set_row_range_to(103);
    file.__set_metadata(empty_key_metadata());

    TPaimonGlobalIndexRequest req;
    req.__set_version(6);
    req.__set_result_bytes_limit(1048576);
    req.__set_kind(TPaimonGlobalIndexRequestKind::SCALAR);
    req.__set_predicate_json(R"({"o":"b","b":"EQ","c":[{"o":"cr","t":"int","n":"k"},{"o":"co","t":"int","v":10}]})");
    req.__set_indexes({{"k", make_field_binding(17)}});

    TPaimonGlobalIndexScanRange range;
    range.__set_shard_id(3);
    range.__set_range_from(100);
    range.__set_range_to(103);
    range.__set_index_files({file});
    return TestGlobalIndexTask{.range = std::move(range), .request = std::move(req)};
}

TestGlobalIndexTask valid_ann_range() {
    auto task = valid_range();
    task.range.index_files[0].__set_metadata(
            R"({"index.dimension":"4","index.type":"diskann","distance.metric":"l2","encoding.type":"rawf32"})");

    TPaimonGlobalIndexVectorQuery vector;
    vector.__set_field_id(17);
    vector.__set_field_name("vec");
    vector.__set_metric_type(TPaimonVectorMetricType::L2_DISTANCE);
    vector.__set_query_vector_f32_le(encode_f32_le({300.0f, 6.0f, 3.0f, 1.0f}));
    vector.__set_k(5);

    TPaimonGlobalIndexRequest req;
    req.__set_version(6);
    req.__set_result_bytes_limit(64);
    req.__set_kind(TPaimonGlobalIndexRequestKind::ANN);
    req.__set_vector(vector);
    task.request = std::move(req);
    return task;
}

TestGlobalIndexTask valid_filtered_ann_range(bool scalar = true) {
    auto task = valid_ann_range();
    task.range.index_files[0].__set_field_id(18);
    task.request.vector.__set_field_id(18);
    if (scalar) {
        auto scalar_task = valid_range();
        task.range.index_files.push_back(scalar_task.range.index_files[0]);
        task.request.__set_predicate_json(scalar_task.request.predicate_json);
        task.request.__set_indexes(scalar_task.request.indexes);
    }
    return task;
}

class FakeScoredResult final : public paimon::BitmapScoredGlobalIndexResult {
public:
    explicit FakeScoredResult(std::vector<std::pair<int64_t, float>> hits)
            : paimon::BitmapScoredGlobalIndexResult(paimon::RoaringBitmap64(), {}), _hits(std::move(hits)) {}
    class Iterator final : public paimon::ScoredGlobalIndexResult::ScoredIterator {
    public:
        explicit Iterator(std::vector<std::pair<int64_t, float>> hits) : _hits(std::move(hits)) {}
        bool HasNext() const override { return _cursor < _hits.size(); }
        std::pair<int64_t, float> NextWithScore() override { return _hits[_cursor++]; }

    private:
        std::vector<std::pair<int64_t, float>> _hits;
        size_t _cursor = 0;
    };
    paimon::Result<std::unique_ptr<paimon::ScoredGlobalIndexResult::ScoredIterator>> CreateScoredIterator()
            const override {
        return std::unique_ptr<paimon::ScoredGlobalIndexResult::ScoredIterator>(new Iterator(_hits));
    }

private:
    std::vector<std::pair<int64_t, float>> _hits;
};

void expect_rows(const std::shared_ptr<paimon::GlobalIndexResult>& result, const std::vector<int64_t>& expected) {
    auto iterator = result->CreateIterator();
    ASSERT_TRUE(iterator.ok()) << iterator.status().ToString();
    std::vector<int64_t> actual;
    while (iterator.value()->HasNext()) actual.push_back(iterator.value()->Next());
    EXPECT_EQ(expected, actual);
}

class RecordingFileSystem : public MemoryFileSystem {
public:
    StatusOr<std::unique_ptr<RandomAccessFile>> new_random_access_file(const RandomAccessFileOptions& options,
                                                                       const std::string& path) override {
        opened_paths.emplace_back(path);
        if (on_open) on_open();
        return FileSystem::Default()->new_random_access_file(options, path);
    }
    std::vector<std::string> opened_paths;
    std::function<void()> on_open;
};
} // namespace

TEST(PaimonFilteredAnnRequestTest, AcceptsOptionalScalarFiltersWithOverlappingScalarFiles) {
    EXPECT_OK(PaimonGlobalIndexScannerTestAccessor::parse(valid_filtered_ann_range()));
    auto task = valid_filtered_ann_range(false);
    EXPECT_OK(PaimonGlobalIndexScannerTestAccessor::parse(task));
    auto scalar = valid_filtered_ann_range();
    task.request.__set_predicate_json(scalar.request.predicate_json);
    task.request.__set_indexes(scalar.request.indexes);
    task.range.index_files.push_back(valid_range().range.index_files[0]);
    task.range.index_files[1].__set_row_range_from(99);
    task.range.index_files[1].__set_row_range_to(101);
    auto tail = task.range.index_files[1];
    tail.__set_row_range_from(102);
    tail.__set_row_range_to(110);
    task.range.index_files.push_back(tail);
    EXPECT_OK(PaimonGlobalIndexScannerTestAccessor::parse(task));
}

TEST(PaimonFilteredAnnRequestTest, RejectsIncompleteScalarAndUnboundFiles) {
    for (int change = 0; change < 10; ++change) {
        auto task = valid_filtered_ann_range();
        if (change == 0) task.request.__isset.predicate_json = false;
        if (change == 1) task.request.__isset.indexes = false;
        if (change == 2) task.range.index_files.pop_back();
        if (change == 3) task.range.index_files[1].__set_field_id(19);
        if (change == 4) task.request.indexes["k"].__set_field_type("array<float>");
        if (change == 5) task.request.indexes["k"].__isset.field_type = false;
        if (change == 6) task.request.indexes["k"].__set_field_id(18);
        if (change == 7) task.request.__set_predicate_json("");
        if (change == 8) task.request.__set_predicate_json("[]");
        if (change == 9) task.request.__set_indexes({});
        EXPECT_TRUE(PaimonGlobalIndexScannerTestAccessor::parse(task).is_invalid_argument());
    }
    auto task = valid_filtered_ann_range(false);
    task.range.index_files.push_back(valid_range().range.index_files[0]);
    EXPECT_TRUE(PaimonGlobalIndexScannerTestAccessor::parse(task).is_invalid_argument());
}

TEST(PaimonFilteredAnnCandidateTest, CompressesConsecutiveGlobalIdsAndMapsLocalOffsetExactlyOnce) {
    paimon_global_index::AnnCandidateRanges membership(nullptr, 256, 511);
    EXPECT_TRUE(membership.is_dense());
    EXPECT_TRUE(membership.empty());
    EXPECT_EQ(uint64_t{0}, membership.count());
    for (int64_t id : {297, 298, 299, 302, 305}) EXPECT_OK(membership.add(id));
    EXPECT_EQ(uint64_t{5}, membership.count());
    EXPECT_FALSE(membership.empty());
    EXPECT_TRUE(membership.allows_local(41, 256, 511));
    EXPECT_TRUE(membership.allows_local(43, 256, 511));
    EXPECT_TRUE(membership.allows_local(46, 256, 511));
    EXPECT_FALSE(membership.allows_local(44, 256, 511)); // nearest row 300 is excluded
    EXPECT_FALSE(membership.allows_local(47, 256, 511)); // candidate gap
    EXPECT_FALSE(membership.allows_local(-1, 256, 511));
    EXPECT_FALSE(membership.allows_local(256, 256, 511));
    EXPECT_FALSE(membership.allows_local(299, 256, 511)); // global IDs must not be offset twice
    EXPECT_FALSE(membership.allows_local(41, 257, 511));  // mismatched shard bounds
    EXPECT_FALSE(membership.add(305).ok());
    EXPECT_FALSE(membership.add(301).ok());
    EXPECT_FALSE(membership.add(255).ok());
    EXPECT_FALSE(membership.add(512).ok());
    EXPECT_EQ(uint64_t{5}, membership.count());
}

TEST(PaimonFilteredAnnCandidateTest, SupportsDenseSparseCandidatesBeyondLegacyRangeCap) {
    constexpr int64_t kFrom = 1000;
    constexpr int64_t kTo = 250999; // 250,000 rows
    constexpr int64_t kSparseCount = 100000;
    paimon_global_index::AnnCandidateRanges membership(nullptr, kFrom, kTo);
    ASSERT_TRUE(membership.is_dense());
    EXPECT_EQ(uint64_t{0}, membership.count());
    for (int64_t i = 0; i < kSparseCount; ++i) {
        ASSERT_OK(membership.add(kFrom + 2 * i));
    }
    EXPECT_FALSE(membership.empty());
    EXPECT_EQ(static_cast<uint64_t>(kSparseCount), membership.count());
    for (int64_t i = 0; i < kSparseCount; i += 997) {
        EXPECT_TRUE(membership.allows_local(2 * i, kFrom, kTo));
        EXPECT_FALSE(membership.allows_local(2 * i + 1, kFrom, kTo));
    }
    EXPECT_TRUE(membership.allows_local(2 * (kSparseCount - 1), kFrom, kTo));
    EXPECT_FALSE(membership.allows_local(2 * kSparseCount, kFrom, kTo));
    EXPECT_FALSE(membership.add(kFrom + 2 * (kSparseCount - 1)).ok());
    EXPECT_FALSE(membership.add(kFrom).ok());
    EXPECT_FALSE(membership.add(kFrom - 1).ok());
    EXPECT_FALSE(membership.add(kTo + 1).ok());
    EXPECT_EQ(static_cast<uint64_t>(kSparseCount), membership.count());
}

TEST(PaimonFilteredAnnCandidateTest, BoundsSparseCandidateMemoryForWideFallbackSegments) {
    constexpr int64_t kWideFrom = 0;
    constexpr int64_t kWideTo = static_cast<int64_t>(paimon_global_index::AnnCandidateRanges::kMaxDenseSegmentRows);
    paimon_global_index::AnnCandidateRanges membership(nullptr, kWideFrom, kWideTo);
    ASSERT_FALSE(membership.is_dense());
    EXPECT_EQ(uint64_t{0}, membership.count());
    for (size_t i = 0; i < paimon_global_index::AnnCandidateRanges::MAX_RANGES; ++i) {
        ASSERT_OK(membership.add(static_cast<int64_t>(2 * i)));
    }
    EXPECT_EQ(static_cast<uint64_t>(paimon_global_index::AnnCandidateRanges::MAX_RANGES), membership.count());
    EXPECT_TRUE(membership.allows_local(0, kWideFrom, kWideTo));
    EXPECT_FALSE(membership.allows_local(1, kWideFrom, kWideTo));
    EXPECT_TRUE(membership.allows_local(
            static_cast<int64_t>(2 * (paimon_global_index::AnnCandidateRanges::MAX_RANGES - 1)), kWideFrom, kWideTo));
    EXPECT_TRUE(membership.add(static_cast<int64_t>(2 * paimon_global_index::AnnCandidateRanges::MAX_RANGES))
                        .is_mem_limit_exceeded());
    EXPECT_EQ(static_cast<uint64_t>(paimon_global_index::AnnCandidateRanges::MAX_RANGES), membership.count());
    for (int64_t invalid_id : {int64_t{-1}, kWideTo + 1, int64_t{0}}) {
        EXPECT_FALSE(membership.add(invalid_id).ok());
        EXPECT_EQ(static_cast<uint64_t>(paimon_global_index::AnnCandidateRanges::MAX_RANGES), membership.count());
    }
}

TEST(PaimonGlobalIndexAnnRequestTest, AcceptsUnifiedV6ScalarAndAnnMetrics) {
    EXPECT_OK(PaimonGlobalIndexScannerTestAccessor::parse(valid_range()));
    EXPECT_OK(PaimonGlobalIndexScannerTestAccessor::parse(valid_ann_range()));
    auto task = valid_ann_range();
    task.range.index_files[0].__set_metadata(
            R"({"index.dimension":"4","index.type":"bruteforce","distance.metric":"l2","encoding.type":"rawf32"})");
    EXPECT_OK(PaimonGlobalIndexScannerTestAccessor::parse(task));
    for (const auto& [metric_type, metric_name] :
         {std::pair{TPaimonVectorMetricType::COSINE_SIMILARITY, "cosine"},
          std::pair{TPaimonVectorMetricType::INNER_PRODUCT, "inner_product"}}) {
        task = valid_ann_range();
        task.request.vector.__set_metric_type(metric_type);
        task.range.index_files[0].__set_metadata(
                std::string(
                        R"({"index.dimension":"4","index.type":"bruteforce","encoding.type":"rawf32","distance.metric":")") +
                metric_name + R"("})");
        EXPECT_OK(PaimonGlobalIndexScannerTestAccessor::parse(task));
    }
}

TEST(PaimonGlobalIndexAnnRequestTest, BoundsDiskAnnSearchWindowForSmallAndLargeTopK) {
    EXPECT_EQ(128, paimon_global_index::ann_diskann_search_list_size(5, 256));
    EXPECT_EQ(64, paimon_global_index::ann_diskann_search_list_size(5, 64));
    EXPECT_EQ(300, paimon_global_index::ann_diskann_search_list_size(200, 1024));
    EXPECT_EQ(200, paimon_global_index::ann_diskann_search_list_size(200, 200));
}

TEST(PaimonGlobalIndexAnnRequestTest, RejectsMalformedVectorAndMixedProtocols) {
    std::vector<std::function<void(TestGlobalIndexTask&)>> changes = {
            [](auto& r) { r.request.__set_kind(static_cast<TPaimonGlobalIndexRequestKind::type>(2)); },
            [](auto& r) { r.request.__isset.kind = false; },
            [](auto& r) { r.request.__set_predicate_json("{}"); },
            [](auto& r) {
                r.request.__set_indexes({{"k", make_field_binding(18)}});
            },
            [](auto& r) { r.request.__isset.vector = false; },
            [](auto& r) { r.request.vector.__set_field_id(-1); },
            [](auto& r) { r.request.vector.__set_field_name(""); },
            [](auto& r) { r.request.vector.__set_field_name(std::string("vec\0bad", 7)); },
            [](auto& r) { r.request.vector.__isset.metric_type = false; },
            [](auto& r) { r.request.vector.__set_metric_type(static_cast<TPaimonVectorMetricType::type>(99)); },
            [](auto& r) { r.request.vector.__set_k(0); },
            [](auto& r) { r.request.vector.__set_k(std::numeric_limits<int32_t>::max()); },
            [](auto& r) { r.request.vector.query_vector_f32_le.clear(); },
            [](auto& r) { r.request.vector.query_vector_f32_le.assign(3, '\0'); },
            [](auto& r) { r.request.vector.query_vector_f32_le.assign(5, '\0'); },
            [](auto& r) {
                r.request.vector.__set_query_vector_f32_le(
                        encode_f32_le({std::numeric_limits<float>::quiet_NaN(), 1.0f, 2.0f, 3.0f}));
            },
            [](auto& r) {
                r.request.vector.__set_query_vector_f32_le(
                        encode_f32_le({std::numeric_limits<float>::infinity(), 1.0f, 2.0f, 3.0f}));
            },
            [](auto& r) { r.request.__set_result_bytes_limit(63); }};
    for (size_t i = 0; i < changes.size(); ++i) {
        SCOPED_TRACE(i);
        auto task = valid_ann_range();
        changes[i](task);
        EXPECT_TRUE(PaimonGlobalIndexScannerTestAccessor::parse(task).is_invalid_argument());
    }
    auto task = valid_ann_range();
    task.request.vector.query_vector_f32_le.resize(4097 * sizeof(float), '\0');
    EXPECT_TRUE(PaimonGlobalIndexScannerTestAccessor::parse(task).is_invalid_argument());
}

TEST(PaimonGlobalIndexAnnRequestTest, RequiresOneExactFileAndMatchingOriginalMetadata) {
    for (int change = 0; change < 6; ++change) {
        auto task = valid_ann_range();
        if (change == 0) task.range.index_files.push_back(task.range.index_files[0]);
        if (change == 1) task.range.index_files[0].__set_field_id(18);
        if (change == 2) task.range.index_files[0].__isset.field_id = false;
        if (change == 3) task.range.index_files[0].__set_row_range_from(99);
        if (change == 4) task.range.index_files[0].__set_row_range_to(104);
        if (change == 5) task.range.index_files[0].__isset.metadata = false;
        EXPECT_TRUE(PaimonGlobalIndexScannerTestAccessor::parse(task).is_invalid_argument());
    }
    for (const char* metadata :
         {"null", "{}", "{", R"({"index.dimension":4})",
          R"({"index.dimension":"3","index.type":"diskann","distance.metric":"l2","encoding.type":"rawf32"})",
          R"({"index.dimension":"4","index.type":"ivf","distance.metric":"l2","encoding.type":"rawf32"})",
          R"({"index.dimension":"4","index.type":"diskann","distance.metric":"cosine","encoding.type":"rawf32"})",
          R"({"index.dimension":"4","index.type":"diskann","distance.metric":"l2","encoding.type":"sq8"})",
          R"({"index.dimension":"4","index.type":"diskann","distance.metric":"l2","encoding.type":"rawf32","extension.build.tag.tag_schema":"[]"})",
          R"({"index.dimension":"4","index.dimension":"4","index.type":"diskann","distance.metric":"l2","encoding.type":"rawf32"})"}) {
        auto task = valid_ann_range();
        task.range.index_files[0].__set_metadata(metadata);
        EXPECT_TRUE(PaimonGlobalIndexScannerTestAccessor::parse(task).is_invalid_argument());
    }
}

TEST(PaimonGlobalIndexAnnResultTest, EncodesOffsetsScoresAndEmptyResultInLittleEndian) {
    auto check = [] { return Status::OK(); };
    auto result = std::make_shared<FakeScoredResult>(
            std::vector<std::pair<int64_t, float>>{{44, 0}, {43, 3}, {42, 12}, {41, 27}, {46, 33}});
    auto encoded = paimon_global_index::serialize_ann_result(result, 5, 256, 511, false, 64, check);
    ASSERT_TRUE(encoded.ok()) << encoded.status();
    ASSERT_EQ(64, encoded->size());
    auto read_le = [&](size_t offset, size_t length) {
        uint64_t value = 0;
        for (size_t i = 0; i < length; ++i) value |= uint64_t(uint8_t((*encoded)[offset + i])) << (8 * i);
        return value;
    };
    EXPECT_EQ(5, read_le(0, 4));
    const int64_t ids[] = {300, 299, 298, 297, 302};
    const float scores[] = {0, 3, 12, 27, 33};
    for (size_t i = 0; i < 5; ++i) {
        EXPECT_EQ(ids[i], read_le(4 + 12 * i, 8));
        uint32_t bits = read_le(12 + 12 * i, 4);
        float score;
        std::memcpy(&score, &bits, sizeof(score));
        EXPECT_EQ(scores[i], score);
    }
    auto empty = std::make_shared<FakeScoredResult>(std::vector<std::pair<int64_t, float>>{});
    auto encoded_empty = paimon_global_index::serialize_ann_result(empty, 5, 256, 511, false, 64, check);
    ASSERT_TRUE(encoded_empty.ok());
    EXPECT_EQ(std::string(4, '\0'), *encoded_empty);
    auto ip = paimon_global_index::serialize_ann_result(result, 5, 256, 511, true, 64, check);
    ASSERT_TRUE(ip.ok());
    // Largest inner product comes first, and is represented as a negative score.
    EXPECT_EQ(char(46), (*ip)[4]);
    EXPECT_EQ(char(1), (*ip)[5]);
    uint32_t minus33;
    const float expected = -33;
    std::memcpy(&minus33, &expected, sizeof(expected));
    for (int i = 0; i < 4; ++i) EXPECT_EQ(uint8_t(minus33 >> (8 * i)), uint8_t((*ip)[12 + i]));
}

TEST(PaimonGlobalIndexAnnResultTest, RejectsBrokenProviderResultsAndPropagatesCancellation) {
    auto check = [] { return Status::OK(); };
    for (auto hits :
         std::vector<std::vector<std::pair<int64_t, float>>>{{{-1, 1}},
                                                             {{256, 1}},
                                                             {{1, std::numeric_limits<float>::infinity()}},
                                                             {{1, std::numeric_limits<float>::quiet_NaN()}},
                                                             {{1, 2}, {1, 3}},
                                                             {{0, 1}, {1, 2}, {2, 3}, {3, 4}, {4, 5}, {5, 6}}}) {
        auto result = std::make_shared<FakeScoredResult>(std::move(hits));
        EXPECT_FALSE(paimon_global_index::serialize_ann_result(result, 5, 256, 511, false, 64, check).ok());
    }
    auto result = std::make_shared<FakeScoredResult>(std::vector<std::pair<int64_t, float>>{{1, 2}});
    EXPECT_FALSE(paimon_global_index::serialize_ann_result(nullptr, 5, 256, 511, false, 64, check).ok());
    EXPECT_FALSE(paimon_global_index::serialize_ann_result(result, 5, 256, 511, false, 63, check).ok());
    auto cancelled = paimon_global_index::serialize_ann_result(result, 5, 256, 511, false, 64,
                                                               [] { return Status::Cancelled("ANN cancelled"); });
    EXPECT_TRUE(cancelled.status().is_cancelled());
}

TEST(PaimonGlobalIndexRequestTest, AcceptsSnapshotBoundFilesAndThriftRoundTrip) {
    for (const auto& task :
         {valid_range(), valid_ann_range(), valid_filtered_ann_range(true), valid_filtered_ann_range(false)}) {
        EXPECT_OK(PaimonGlobalIndexScannerTestAccessor::parse(task));
        auto transport = std::make_shared<apache::thrift::transport::TMemoryBuffer>();
        apache::thrift::protocol::TCompactProtocol protocol(transport);
        task.range.write(&protocol);
        task.request.write(&protocol);
        TestGlobalIndexTask decoded;
        decoded.range.read(&protocol);
        decoded.request.read(&protocol);
        EXPECT_EQ(task.range, decoded.range);
        EXPECT_EQ(task.request, decoded.request);
        EXPECT_OK(PaimonGlobalIndexScannerTestAccessor::parse(decoded));
    }
}

TEST(PaimonGlobalIndexRequestTest, EstimatesMemoryFromIndexFileBytesInsteadOfRowIdRange) {
    auto task = valid_range();
    THdfsScanNode scan_node;
    scan_node.__set_paimon_global_index_request(task.request);
    connector::HiveDataSourceProvider provider(0, scan_node);
    constexpr int64_t file_bytes = 32 * 1024 * 1024;
    task.range.__set_range_to(1000000000000L);
    THdfsScanRange range;
    range.__set_file_length(file_bytes);
    range.__set_length(file_bytes);
    range.__set_paimon_global_index_scan_range(task.range);
    TScanRangeParams params;
    params.scan_range.__set_hdfs_scan_range(range);
    provider.prepare_scan_ranges({params});
    int64_t min_bytes = 0;
    int64_t max_bytes = 0;
    provider.default_data_source_mem_bytes(&min_bytes, &max_bytes);
    EXPECT_EQ(file_bytes * 3 / 2, min_bytes);
    EXPECT_EQ(min_bytes, max_bytes);
}

TEST(PaimonGlobalIndexRequestTest, RejectsMissingRequiredFieldsAndOldProtocols) {
    std::vector<std::function<void(TPaimonGlobalIndexScanRange&)>> changes = {
            [](auto& r) { r.__isset.shard_id = false; }, [](auto& r) { r.__isset.range_from = false; },
            [](auto& r) { r.__isset.range_to = false; }, [](auto& r) { r.__isset.index_files = false; }};
    for (size_t i = 0; i < changes.size(); ++i) {
        SCOPED_TRACE(i);
        auto task = valid_range();
        changes[i](task.range);
        EXPECT_TRUE(PaimonGlobalIndexScannerTestAccessor::parse(task).is_invalid_argument());
    }
    auto missing_node_request = valid_range();
    EXPECT_TRUE(
            PaimonGlobalIndexScannerTestAccessor::parse_raw(missing_node_request.range, nullptr).is_invalid_argument());
    for (int version : {0, 4, 5, 7}) {
        auto task = valid_range();
        task.request.__set_version(version);
        EXPECT_TRUE(PaimonGlobalIndexScannerTestAccessor::parse(task).is_invalid_argument());
    }
}

TEST(PaimonGlobalIndexRequestTest, RejectsInvalidShardBoundsAndIdentity) {
    std::vector<std::function<void(TPaimonGlobalIndexScanRange&)>> changes = {
            [](auto& r) { r.__set_shard_id(-1); }, [](auto& r) { r.__set_range_from(-1); },
            [](auto& r) { r.__set_range_to(99); },
            [](auto& r) { r.__set_range_to(std::numeric_limits<int64_t>::max()); }};
    for (size_t i = 0; i < changes.size(); ++i) {
        SCOPED_TRACE(i);
        auto task = valid_range();
        changes[i](task.range);
        EXPECT_TRUE(PaimonGlobalIndexScannerTestAccessor::parse(task).is_invalid_argument());
    }
}

TEST(PaimonGlobalIndexRequestTest, AcceptsLargestRepresentableExclusiveUpperBound) {
    auto task = valid_range();
    task.range.__set_range_from(std::numeric_limits<int64_t>::max() - 2);
    task.range.__set_range_to(std::numeric_limits<int64_t>::max() - 1);
    task.range.index_files[0].__set_row_range_from(task.range.range_from);
    task.range.index_files[0].__set_row_range_to(task.range.range_to);
    EXPECT_OK(PaimonGlobalIndexScannerTestAccessor::parse(task));
}

TEST(PaimonGlobalIndexRequestTest, RejectsMalformedAndInconsistentEnvelopes) {
    for (const char* json : {"", "[1]", "null", "{"}) {
        auto task = valid_range();
        task.request.__set_predicate_json(json);
        EXPECT_TRUE(PaimonGlobalIndexScannerTestAccessor::parse(task).is_invalid_argument());
    }
    std::vector<std::function<void(TPaimonGlobalIndexRequest&)>> changes = {
            [](auto& req) { req.__isset.version = false; },
            [](auto& req) { req.__isset.predicate_json = false; },
            [](auto& req) { req.__isset.indexes = false; },
            [](auto& req) { req.__isset.kind = false; },
            [](auto& req) { req.__isset.result_bytes_limit = false; },
            [](auto& req) { req.__set_version(-1); },
            [](auto& req) { req.__set_result_bytes_limit(-1); },
            [](auto& req) { req.__set_version(5); },
            [](auto& req) { req.__set_kind(static_cast<TPaimonGlobalIndexRequestKind::type>(99)); },
            [](auto& req) { req.__set_vector(valid_ann_range().request.vector); }};
    for (size_t i = 0; i < changes.size(); ++i) {
        SCOPED_TRACE(i);
        auto task = valid_range();
        changes[i](task.request);
        EXPECT_TRUE(PaimonGlobalIndexScannerTestAccessor::parse(task).is_invalid_argument());
    }
}

TEST(PaimonGlobalIndexRequestTest, RejectsInvalidBindingsAndResultBudgets) {
    std::vector<std::function<void(TPaimonGlobalIndexRequest&)>> changes = {
            [](auto& req) { req.indexes.clear(); },
            [](auto& req) {
                req.indexes = {{"", make_field_binding(17)}};
            },
            [](auto& req) { req.indexes["k"].__isset.field_id = false; },
            [](auto& req) { req.indexes["k"].__set_field_id(-1); },
            [](auto& req) { req.indexes["k"].__set_field_id(18); },
            [](auto& req) { req.indexes["k"].__isset.field_type = false; },
            [](auto& req) { req.indexes["k"].__set_field_type("float"); },
            [](auto& req) { req.__set_result_bytes_limit(0); },
            [](auto& req) { req.__set_result_bytes_limit(1024 * 1024 + 1); }};
    for (size_t i = 0; i < changes.size(); ++i) {
        SCOPED_TRACE(i);
        auto task = valid_range();
        changes[i](task.request);
        EXPECT_TRUE(PaimonGlobalIndexScannerTestAccessor::parse(task).is_invalid_argument());
    }
}

TEST(PaimonGlobalIndexRequestTest, RejectsMissingAndInvalidFileDescriptors) {
    std::vector<std::function<void(TPaimonGlobalIndexFile&)>> missing = {
            [](auto& f) { f.__isset.field_id = false; },     [](auto& f) { f.__isset.path = false; },
            [](auto& f) { f.__isset.file_size = false; },    [](auto& f) { f.__isset.row_range_from = false; },
            [](auto& f) { f.__isset.row_range_to = false; }, [](auto& f) { f.__isset.metadata = false; }};
    for (size_t i = 0; i < missing.size(); ++i) {
        SCOPED_TRACE(i);
        auto task = valid_range();
        missing[i](task.range.index_files[0]);
        EXPECT_TRUE(PaimonGlobalIndexScannerTestAccessor::parse(task).is_invalid_argument());
    }
    std::vector<std::function<void(TPaimonGlobalIndexFile&)>> changes = {[](auto& f) { f.__set_field_id(-1); },
                                                                         [](auto& f) { f.__set_field_id(99); },
                                                                         [](auto& f) { f.__set_path(""); },
                                                                         [](auto& f) { f.__set_file_size(0); },
                                                                         [](auto& f) { f.__set_row_range_from(-1); },
                                                                         [](auto& f) { f.__set_row_range_from(104); },
                                                                         [](auto& f) { f.__set_row_range_to(99); },
                                                                         [](auto& f) { f.__set_row_range_to(std::numeric_limits<int64_t>::max()); },
                                                                         [](auto& f) { f.__set_metadata(""); }};
    for (size_t i = 0; i < changes.size(); ++i) {
        SCOPED_TRACE(i);
        auto task = valid_range();
        changes[i](task.range.index_files[0]);
        EXPECT_TRUE(PaimonGlobalIndexScannerTestAccessor::parse(task).is_invalid_argument());
    }
    auto task = valid_range();
    task.range.index_files.clear();
    EXPECT_TRUE(PaimonGlobalIndexScannerTestAccessor::parse(task).is_invalid_argument());
}

TEST(PaimonGlobalIndexRequestTest, RejectsUnboundFileEvenWhenAllBindingsHaveFiles) {
    auto task = valid_range();
    auto extra = task.range.index_files.front();
    extra.__set_field_id(99);
    task.range.index_files.push_back(extra);
    EXPECT_TRUE(PaimonGlobalIndexScannerTestAccessor::parse(task).is_invalid_argument());
}

TEST(PaimonGlobalIndexRequestTest, AcceptsLargePredicateNearCompactTransportBoundary) {
    for (auto task : {valid_range(), valid_filtered_ann_range()}) {
        task.request.indexes.at("k").__set_field_type("string");
        std::string json = R"({"o":"ip","ng":false,"c":[{"o":"cr","t":"string","n":"k"})";
        for (int i = 0; i < 1000; ++i) {
            json += R"(,{"o":"co","t":"string","v":")" + std::to_string(i) + std::string(29, 'x') + R"("})";
        }
        json += "]}";
        task.request.__set_predicate_json(json);
        auto transport = std::make_shared<apache::thrift::transport::TMemoryBuffer>();
        apache::thrift::protocol::TCompactProtocol protocol(transport);
        task.request.write(&protocol);
        // Match the near-64 KiB request that used to fail the BE's approximate size check.
        ASSERT_LT(transport->available_read(), 65530);
        json.insert(json.size() - 4, 65530 - transport->available_read(), 'x');
        task.request.__set_predicate_json(json);
        transport->resetBuffer();
        task.request.write(&protocol);
        ASSERT_EQ(65530, transport->available_read());
        ASSERT_LE(json.size(), 64 * 1024);
        TPaimonGlobalIndexRequest decoded;
        decoded.read(&protocol);
        task.request = std::move(decoded);
        EXPECT_OK(PaimonGlobalIndexScannerTestAccessor::parse(task));
    }
}

TEST(PaimonGlobalIndexRequestTest, RejectsOversizedRequestNames) {
    auto task = valid_range();
    task.request.__set_indexes({{std::string(96 * 1024 + 1, 'x'), make_field_binding(17)}});
    EXPECT_TRUE(PaimonGlobalIndexScannerTestAccessor::parse(task).is_invalid_argument());

    task = valid_range();
    auto extra = task.range.index_files.front();
    extra.__set_field_id(18);
    task.range.index_files.push_back(extra);
    task.request.__set_indexes({{std::string(60 * 1024, 'x'), make_field_binding(17)},
                                {std::string(60 * 1024, 'y'), make_field_binding(18)}});
    EXPECT_TRUE(PaimonGlobalIndexScannerTestAccessor::parse(task).is_invalid_argument());

    task = valid_ann_range();
    task.request.vector.__set_field_name(std::string(96 * 1024 + 1, 'x'));
    EXPECT_TRUE(PaimonGlobalIndexScannerTestAccessor::parse(task).is_invalid_argument());
}

TEST(PaimonGlobalIndexRequestTest, RejectsOversizedRequestsAndAggregateFilePayloads) {
    auto task = valid_range();
    task.request.predicate_json.append(64 * 1024, ' ');
    EXPECT_TRUE(PaimonGlobalIndexScannerTestAccessor::parse(task).is_invalid_argument());
    task = valid_range();
    task.range.index_files.resize(65537, task.range.index_files[0]);
    EXPECT_TRUE(PaimonGlobalIndexScannerTestAccessor::parse(task).is_invalid_argument());
    task = valid_range();
    task.range.index_files[0].path.assign(1024 * 1024, 'a');
    EXPECT_TRUE(PaimonGlobalIndexScannerTestAccessor::parse(task).is_invalid_argument());
}

class RecordingAnnReader final : public paimon::GlobalIndexReader {
public:
    explicit RecordingAnnReader(std::shared_ptr<paimon::ScoredGlobalIndexResult> result) : _scored(std::move(result)) {}

    paimon::Result<std::shared_ptr<paimon::GlobalIndexResult>> VisitIsNotNull() override { return unsupported(); }
    paimon::Result<std::shared_ptr<paimon::GlobalIndexResult>> VisitIsNull() override { return unsupported(); }
    paimon::Result<std::shared_ptr<paimon::GlobalIndexResult>> VisitEqual(const paimon::Literal&) override {
        return unsupported();
    }
    paimon::Result<std::shared_ptr<paimon::GlobalIndexResult>> VisitNotEqual(const paimon::Literal&) override {
        return unsupported();
    }
    paimon::Result<std::shared_ptr<paimon::GlobalIndexResult>> VisitLessThan(const paimon::Literal&) override {
        return unsupported();
    }
    paimon::Result<std::shared_ptr<paimon::GlobalIndexResult>> VisitLessOrEqual(const paimon::Literal&) override {
        return unsupported();
    }
    paimon::Result<std::shared_ptr<paimon::GlobalIndexResult>> VisitGreaterThan(const paimon::Literal&) override {
        return unsupported();
    }
    paimon::Result<std::shared_ptr<paimon::GlobalIndexResult>> VisitGreaterOrEqual(const paimon::Literal&) override {
        return unsupported();
    }
    paimon::Result<std::shared_ptr<paimon::GlobalIndexResult>> VisitIn(const std::vector<paimon::Literal>&) override {
        return unsupported();
    }
    paimon::Result<std::shared_ptr<paimon::GlobalIndexResult>> VisitNotIn(
            const std::vector<paimon::Literal>&) override {
        return unsupported();
    }
    paimon::Result<std::shared_ptr<paimon::GlobalIndexResult>> VisitStartsWith(const paimon::Literal&) override {
        return unsupported();
    }
    paimon::Result<std::shared_ptr<paimon::GlobalIndexResult>> VisitEndsWith(const paimon::Literal&) override {
        return unsupported();
    }
    paimon::Result<std::shared_ptr<paimon::GlobalIndexResult>> VisitContains(const paimon::Literal&) override {
        return unsupported();
    }
    paimon::Result<std::shared_ptr<paimon::GlobalIndexResult>> VisitLike(const paimon::Literal&) override {
        return unsupported();
    }
    paimon::Result<std::shared_ptr<paimon::ScoredGlobalIndexResult>> VisitVectorSearch(
            const std::shared_ptr<paimon::VectorSearch>& search) override {
        last_search = search;
        if (on_search) on_search();
        if (on_vector_search) on_vector_search(*search);
        if (!_status.ok()) return _status;
        return _scored;
    }
    paimon::Result<std::shared_ptr<paimon::ScoredGlobalIndexResult>> VisitFullTextSearch(
            const std::shared_ptr<paimon::FullTextSearch>&) override {
        return paimon::Status::Invalid("unused full-text search");
    }
    bool IsThreadSafe() const override { return true; }
    std::string GetIndexType() const override { return "fake"; }

    void fail_with(paimon::Status status) { _status = std::move(status); }

    std::shared_ptr<paimon::VectorSearch> last_search;
    std::function<void()> on_search;
    std::function<void(const paimon::VectorSearch&)> on_vector_search;

private:
    std::shared_ptr<paimon::ScoredGlobalIndexResult> _scored;
    paimon::Result<std::shared_ptr<paimon::GlobalIndexResult>> unsupported() {
        return paimon::Status::Invalid("Unexpected scalar lookup in ANN test");
    }
    paimon::Status _status;
};

class PaimonGlobalIndexScannerTest : public ::testing::Test {
protected:
    void SetUp() override {
        ASSERT_NE(nullptr, dlopen("libpaimon_local_file_system.so", RTLD_NOW | RTLD_LOCAL));
        ASSERT_NE(nullptr, dlopen("libpaimon_global_index.so", RTLD_NOW | RTLD_LOCAL));
        _root = std::filesystem::temp_directory_path() / "sr-global-index-XXXXXX";
        ASSERT_NE(nullptr, mkdtemp(_root.data()));
        auto fs = paimon::FileSystemFactory::Get("local", _root, {});
        ASSERT_TRUE(fs.ok()) << fs.status().ToString();
        _files = std::make_shared<NativeIndexFiles>(std::move(fs).value(), _root);
        _state.init_mem_trackers(TUniqueId());
        set_task(valid_range());
        request().index_files.clear();
        ASSERT_NO_FATAL_FAILURE(add_segment(17, "k", 100, {-5, 10, 10, 20}));
        ASSERT_FALSE(request().index_files.empty());
        _context.scan_range = &_range;
        _context.table_specific.paimon_global_index_request = &_node_request;
        _context.fs = &_source;
        parquet::Utils::SlotDesc slots[] = {{"shard_id", TYPE_BIGINT_DESC, 1},
                                            {"index_result", TYPE_VARBINARY_DESC, 2},
                                            {"unused", TYPE_INT_DESC, 3},
                                            {""}};
        auto* tuple = parquet::Utils::create_tuple_descriptor(&_state, &_pool, slots);
        _context.materialize_slots = tuple->slots();
        ASSERT_OK(_scanner.init(&_state, &_context));
    }
    void TearDown() override {
        _scanner.do_close(&_state);
        _files.reset();
        if (!_root.empty()) std::filesystem::remove_all(_root);
    }
    void add_segment(int32_t field_id, const std::string& name, int64_t from, const std::vector<int32_t>& values) {
        auto indexer = paimon::GlobalIndexerFactory::Get("btree", {});
        ASSERT_TRUE(indexer.ok()) << indexer.status().ToString();
        // The BTree writer requires sorted keys; keep each key's original local row ID.
        std::vector<int64_t> local_ids(values.size());
        std::iota(local_ids.begin(), local_ids.end(), 0);
        std::stable_sort(local_ids.begin(), local_ids.end(),
                         [&](int64_t a, int64_t b) { return values[a] < values[b]; });
        arrow::Int32Builder builder;
        for (int64_t id : local_ids) ASSERT_TRUE(builder.Append(values[id]).ok());
        auto array = builder.Finish();
        ASSERT_TRUE(array.ok());
        write_segment(*indexer.value(), field_id, name, from, array.ValueOrDie(), std::move(local_ids));
    }
    void write_segment(const paimon::GlobalIndexer& indexer, int32_t field_id, const std::string& name, int64_t from,
                       const std::shared_ptr<arrow::Array>& array, std::vector<int64_t> local_ids) {
        auto field = arrow::field(name, array->type());
        auto schema = arrow::schema({field});
        ArrowSchema exported{};
        ASSERT_TRUE(arrow::ExportSchema(*schema, &exported).ok());
        DeferOp release([&] {
            if (exported.release) exported.release(&exported);
        });
        auto writer = indexer.CreateWriter(name, &exported, _files, paimon::GetDefaultPool());
        ASSERT_TRUE(writer.ok()) << writer.status().ToString();
        auto batch = arrow::StructArray::Make({array}, {field});
        ASSERT_TRUE(batch.ok());
        ArrowArray exported_batch{};
        ASSERT_TRUE(arrow::ExportArray(*batch.ValueOrDie(), &exported_batch).ok());
        DeferOp release_batch([&] {
            if (exported_batch.release) exported_batch.release(&exported_batch);
        });
        auto status = writer.value()->AddBatch(&exported_batch, std::move(local_ids));
        ASSERT_TRUE(status.ok()) << status.ToString();
        auto metas = writer.value()->Finish();
        ASSERT_TRUE(metas.ok()) << metas.status().ToString();
        for (const auto& meta : metas.value()) {
            TPaimonGlobalIndexFile file;
            file.__set_field_id(field_id);
            file.__set_path(meta.file_path);
            file.__set_file_size(meta.file_size);
            file.__set_row_range_from(from);
            file.__set_row_range_to(from + array->length() - 1);
            ASSERT_NE(nullptr, meta.metadata);
            file.__set_metadata(std::string(meta.metadata->data(), meta.metadata->size()));
            request().index_files.emplace_back(std::move(file));
        }
    }
    void prepare_filtered_segments() {
        set_task(valid_filtered_ann_range());
        request().index_files.resize(1);
        ASSERT_NO_FATAL_FAILURE(add_segment(17, "k", 98, {10, 20, 10, 20}));
        ASSERT_NO_FATAL_FAILURE(add_segment(17, "k", 102, {10, 20, 10, 20}));
    }
    void set_task(const TestGlobalIndexTask& task) {
        _range.__set_paimon_global_index_scan_range(task.range);
        _node_request = task.request;
    }
    TPaimonGlobalIndexScanRange& request() { return _range.paimon_global_index_scan_range; }
    TPaimonGlobalIndexRequest& node_request() { return _node_request; }
    Status next(ChunkPtr* chunk) { return _scanner.do_get_next(&_state, chunk); }
    void expect_chunk_rows(const ChunkPtr& chunk, const std::vector<int64_t>& rows) {
        ASSERT_EQ(1, chunk->num_rows());
        EXPECT_EQ(3, chunk->get_column_by_slot_id(1)->get(0).get_int64());
        auto bytes = chunk->get_column_by_slot_id(2)->get(0).get_slice();
        auto result = paimon::GlobalIndexResult::Deserialize(bytes.data, bytes.size, paimon::GetDefaultPool());
        ASSERT_TRUE(result.ok()) << result.status().ToString();
        expect_rows(result.value(), rows);
        EXPECT_TRUE(chunk->get_column_by_slot_id(3)->is_null(0));
    }
    void inject_result(std::shared_ptr<paimon::GlobalIndexResult> result) {
        PaimonGlobalIndexScannerTestAccessor::set_reader(&_scanner, 17,
                                                         std::make_shared<FakeGlobalIndexReader>(std::move(result)));
    }
    std::string _root;
    std::shared_ptr<NativeIndexFiles> _files;
    RuntimeState _state{TUniqueId(), TQueryOptions(), TQueryGlobals(), static_cast<ExecEnv*>(nullptr)};
    ObjectPool _pool;
    RecordingFileSystem _source;
    THdfsScanRange _range;
    TPaimonGlobalIndexRequest _node_request;
    HdfsScannerContext _context;
    PaimonGlobalIndexScanner _scanner;
};

TEST_F(PaimonGlobalIndexScannerTest, RejectsInvalidNodeRequestBeforeOpeningFiles) {
    node_request().__set_version(4);
    EXPECT_TRUE(_scanner.do_open(&_state).is_invalid_argument());
    EXPECT_TRUE(_source.opened_paths.empty());
    EXPECT_FALSE(PaimonGlobalIndexScannerTestAccessor::has_resources(_scanner));
}

TEST_F(PaimonGlobalIndexScannerTest, RejectsUnsupportedVersionsWithoutOpeningAnnFiles) {
    // A protocol rejection is not a rolling-upgrade success. Both a legacy FE
    // request and a future FE request must fail before the optional plugin or I/O.
    for (int version : {0, 4, 5, 7, std::numeric_limits<int32_t>::max()}) {
        SCOPED_TRACE(version);
        set_task(valid_ann_range());
        node_request().__set_version(version);
        auto status = _scanner.do_open(&_state);
        EXPECT_TRUE(status.is_invalid_argument()) << status;
        EXPECT_NE(std::string::npos, status.message().find("protocol version"));
        EXPECT_TRUE(_source.opened_paths.empty());
        EXPECT_FALSE(PaimonGlobalIndexScannerTestAccessor::has_resources(_scanner));
        _scanner.do_close(&_state);
    }
}

TEST_F(PaimonGlobalIndexScannerTest, ConcurrentAnnBudgetRejectionsReleaseResources) {
    constexpr int kScanners = 8;
    MemTracker parent(-1, "ANN pool");
    auto tracker = std::make_shared<MemTracker>(4096, "shared ANN query", &parent);
    tracker->consume(3072);
    DeferOp release([&] { tracker->release(3072); });

    struct ProbeResult {
        bool mem_limit_exceeded;
        bool ann_budget_checked;
        bool no_io;
        bool no_resources;
    };
    std::latch start(kScanners);
    std::vector<std::future<ProbeResult>> workers;
    // A failed launch or worker setup must not strand peers at the latch while future destructors join them.
    workers.reserve(kScanners);
    CancelableDefer release_unlaunched([&] { start.count_down(kScanners - workers.size()); });
    for (int i = 0; i < kScanners; ++i) {
        workers.push_back(std::async(std::launch::async, [&] {
            CancelableDefer release_unready([&] { start.count_down(); });
            RuntimeState state{TUniqueId(), TQueryOptions(), TQueryGlobals(), static_cast<ExecEnv*>(nullptr)};
            state.init_mem_trackers(tracker);
            auto task = valid_ann_range();
            task.range.index_files[0].__set_file_size(2048);
            task.range.index_files[0].__set_metadata(
                    R"({"index.dimension":"4","index.type":"bruteforce","distance.metric":"l2","encoding.type":"rawf32"})");
            THdfsScanRange range;
            range.__set_paimon_global_index_scan_range(task.range);
            RecordingFileSystem source;
            HdfsScannerContext context;
            context.scan_range = &range;
            context.table_specific.paimon_global_index_request = &task.request;
            context.fs = &source;
            context.materialize_slots = _context.materialize_slots;
            release_unready.cancel();
            start.arrive_and_wait();
            // Destroy the scanner and its error Status under the same tracker that charged them.
            // Return only flags so no owning Status escapes this scope.
            SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(tracker.get());
            PaimonGlobalIndexScanner scanner;
            auto status = scanner.init(&state, &context);
            if (status.ok()) status = scanner.do_open(&state);
            scanner.do_close(&state);
            const bool ann_budget_checked =
                    status.message().find("bruteforce index requires 2048 bytes") != std::string_view::npos;
            return ProbeResult{status.is_mem_limit_exceeded(), ann_budget_checked, source.opened_paths.empty(),
                               !PaimonGlobalIndexScannerTestAccessor::has_resources(scanner)};
        }));
    }
    release_unlaunched.cancel();
    for (auto& worker : workers) {
        const auto result = worker.get();
        EXPECT_TRUE(result.mem_limit_exceeded);
        EXPECT_TRUE(result.ann_budget_checked);
        EXPECT_TRUE(result.no_io);
        EXPECT_TRUE(result.no_resources);
    }
    // try_consume must roll back every failed probe, including the ancestor tracker.
    EXPECT_EQ(3072, tracker->consumption());
    EXPECT_EQ(3072, parent.consumption());
}

TEST_F(PaimonGlobalIndexScannerTest, RejectsV5ScanRangeWithoutNodeRequestBeforeOpeningFiles) {
    request().__set_deprecated_protocol_version(5);
    request().__set_deprecated_table_path("/table");
    request().__set_deprecated_snapshot_id(7);
    request().index_files.front().__set_deprecated_field_type("int");
    request().__set_deprecated_query_json(
            R"({"version":5,"snapshotId":7,"schemaId":1,"schemaTimeMillis":1000,"resultBytesLimit":1048576,)"
            R"("tablePath":"/table","branch":"main","indexes":{"k":{"fieldId":17,"provider":"btree"}},)"
            R"("predicate":{"o":"b","b":"EQ","c":[{"o":"cr","t":"int","n":"k"},{"o":"co","t":"int","v":10}]}})");
    _context.table_specific.paimon_global_index_request = nullptr;
    EXPECT_TRUE(_scanner.do_open(&_state).is_invalid_argument());
    EXPECT_TRUE(_source.opened_paths.empty());
    EXPECT_FALSE(PaimonGlobalIndexScannerTestAccessor::has_resources(_scanner));
}

// Open the scalar scanner to establish its normal operation and memory lifetime,
// then replace only its validated request and SDK reader with an ANN test double.
TEST_F(PaimonGlobalIndexScannerTest, EmitsAnnScoresAndForwardsSearchOptions) {
    ASSERT_OK(_scanner.do_open(&_state));
    set_task(valid_ann_range());
    ASSERT_OK(PaimonGlobalIndexScannerTestAccessor::reparse(&_scanner));
    auto result = std::make_shared<FakeScoredResult>(std::vector<std::pair<int64_t, float>>{{3, 9}, {1, 2}});
    auto reader = std::make_shared<RecordingAnnReader>(result);
    PaimonGlobalIndexScannerTestAccessor::set_reader(&_scanner, 17, reader);
    ChunkPtr chunk = std::make_shared<Chunk>();
    ASSERT_OK(next(&chunk));
    ASSERT_NE(nullptr, reader->last_search);
    const auto& search = *reader->last_search;
    EXPECT_EQ("vec", search.field_name);
    EXPECT_EQ(4, search.limit);
    EXPECT_EQ((std::vector<float>{300, 6, 3, 1}), search.query);
    EXPECT_EQ(paimon::VectorSearch::DistanceType::EUCLIDEAN, search.distance_type);
    EXPECT_FALSE(search.pre_filter);
    EXPECT_EQ(nullptr, search.predicate);
    EXPECT_EQ("1", search.options.at("lumina.search.parallel_number"));
    EXPECT_NE(search.options.end(), search.options.find("lumina.diskann.search.list_size"));
    auto expected =
            paimon_global_index::serialize_ann_result(result, 5, 100, 103, false, 64, [] { return Status::OK(); });
    ASSERT_TRUE(expected.ok());
    ASSERT_EQ(1, chunk->num_rows());
    EXPECT_EQ(3, chunk->get_column_by_slot_id(1)->get(0).get_int64());
    auto bytes = chunk->get_column_by_slot_id(2)->get(0).get_slice();
    EXPECT_EQ(*expected, std::string(bytes.data, bytes.size));
    EXPECT_TRUE(next(&chunk).is_end_of_file());
}

TEST_F(PaimonGlobalIndexScannerTest, ForwardsAnnCosineAndInnerProductMetrics) {
    ASSERT_OK(_scanner.do_open(&_state));
    for (const auto& [metric_type, metric_name] :
         {std::pair{TPaimonVectorMetricType::COSINE_SIMILARITY, "cosine"},
          std::pair{TPaimonVectorMetricType::INNER_PRODUCT, "inner_product"}}) {
        set_task(valid_ann_range());
        node_request().vector.__set_metric_type(metric_type);
        request().index_files[0].__set_metadata(
                std::string(R"({"index.dimension":"4","index.type":"bruteforce","distance.metric":")") + metric_name +
                R"(","encoding.type":"rawf32"})");
        ASSERT_OK(PaimonGlobalIndexScannerTestAccessor::reparse(&_scanner));
        auto reader = std::make_shared<RecordingAnnReader>(nullptr);
        PaimonGlobalIndexScannerTestAccessor::set_reader(&_scanner, 17, reader);
        ChunkPtr chunk = std::make_shared<Chunk>();
        auto status = next(&chunk);
        EXPECT_TRUE(status.is_internal_error());
        EXPECT_NE(std::string::npos, status.message().find("null scored result"));
        ASSERT_NE(nullptr, reader->last_search);
        EXPECT_EQ(metric_type == TPaimonVectorMetricType::COSINE_SIMILARITY
                          ? paimon::VectorSearch::DistanceType::COSINE
                          : paimon::VectorSearch::DistanceType::INNER_PRODUCT,
                  reader->last_search->distance_type);
        EXPECT_EQ(reader->last_search->options.end(),
                  reader->last_search->options.find("lumina.diskann.search.list_size"));
    }
}

TEST_F(PaimonGlobalIndexScannerTest, EmitsCosineAndInnerProductAnnResultsWithNegativeInnerProducts) {
    ASSERT_OK(_scanner.do_open(&_state));
    auto decode_hits = [](Slice bytes) {
        auto read_le = [&](size_t offset, size_t length) {
            uint64_t value = 0;
            for (size_t i = 0; i < length; ++i) value |= uint64_t(uint8_t(bytes.data[offset + i])) << (8 * i);
            return value;
        };
        std::vector<std::pair<int64_t, float>> hits;
        const size_t count = static_cast<size_t>(read_le(0, 4));
        for (size_t i = 0; i < count; ++i) {
            const auto id = static_cast<int64_t>(read_le(4 + 12 * i, 8));
            const auto bits = static_cast<uint32_t>(read_le(12 + 12 * i, 4));
            float score = 0;
            std::memcpy(&score, &bits, sizeof(score));
            hits.emplace_back(id, score);
        }
        return hits;
    };

    // Cosine: smaller distance first, tie-break by smaller global row ID.
    set_task(valid_ann_range());
    node_request().vector.__set_metric_type(TPaimonVectorMetricType::COSINE_SIMILARITY);
    request().index_files[0].__set_metadata(
            R"({"index.dimension":"4","index.type":"bruteforce","distance.metric":"cosine","encoding.type":"rawf32"})");
    ASSERT_OK(PaimonGlobalIndexScannerTestAccessor::reparse(&_scanner));
    auto cosine_reader = std::make_shared<RecordingAnnReader>(std::make_shared<FakeScoredResult>(
            std::vector<std::pair<int64_t, float>>{{3, 0.25f}, {1, 0.25f}, {2, 0.0f}}));
    PaimonGlobalIndexScannerTestAccessor::set_reader(&_scanner, 17, cosine_reader);
    ChunkPtr chunk = std::make_shared<Chunk>();
    ASSERT_OK(next(&chunk));
    auto cosine_hits = decode_hits(chunk->get_column_by_slot_id(2)->get(0).get_slice());
    ASSERT_EQ(3, cosine_hits.size());
    EXPECT_EQ((std::pair<int64_t, float>{102, 0.0f}), cosine_hits[0]);
    EXPECT_EQ((std::pair<int64_t, float>{101, 0.25f}), cosine_hits[1]);
    EXPECT_EQ((std::pair<int64_t, float>{103, 0.25f}), cosine_hits[2]);

    // Inner product: largest raw inner product (positive, zero, negative) comes first after negation.
    _scanner.do_close(&_state);
    ASSERT_OK(_scanner.init(&_state, &_context));
    set_task(valid_range());
    request().index_files.clear();
    ASSERT_NO_FATAL_FAILURE(add_segment(17, "k", 100, {-5, 10, 10, 20}));
    ASSERT_OK(_scanner.do_open(&_state));
    set_task(valid_ann_range());
    node_request().vector.__set_metric_type(TPaimonVectorMetricType::INNER_PRODUCT);
    request().index_files[0].__set_metadata(R"({"index.dimension":"4","index.type":"bruteforce",)"
                                            R"("distance.metric":"inner_product","encoding.type":"rawf32"})");
    ASSERT_OK(PaimonGlobalIndexScannerTestAccessor::reparse(&_scanner));
    auto ip_reader = std::make_shared<RecordingAnnReader>(std::make_shared<FakeScoredResult>(
            std::vector<std::pair<int64_t, float>>{{0, -5.0f}, {1, 0.0f}, {2, 3.5f}, {3, 10.0f}}));
    PaimonGlobalIndexScannerTestAccessor::set_reader(&_scanner, 17, ip_reader);
    ChunkPtr ip_chunk = std::make_shared<Chunk>();
    ASSERT_OK(next(&ip_chunk));
    auto ip_hits = decode_hits(ip_chunk->get_column_by_slot_id(2)->get(0).get_slice());
    ASSERT_EQ(4, ip_hits.size());
    EXPECT_EQ((std::pair<int64_t, float>{103, -10.0f}), ip_hits[0]);
    EXPECT_EQ((std::pair<int64_t, float>{102, -3.5f}), ip_hits[1]);
    EXPECT_EQ(101, ip_hits[2].first);
    EXPECT_FLOAT_EQ(0.0f, ip_hits[2].second);
    EXPECT_EQ((std::pair<int64_t, float>{100, 5.0f}), ip_hits[3]);
}

TEST_F(PaimonGlobalIndexScannerTest, RejectsBruteforceAnnOpenWhenFileSizeExceedsMemTrackerHeadroom) {
    set_task(valid_ann_range());
    request().index_files[0].__set_file_size(2048);
    request().index_files[0].__set_metadata(
            R"({"index.dimension":"4","index.type":"bruteforce","distance.metric":"l2","encoding.type":"rawf32"})");

    // Direct query MemTracker limit smaller than bruteforce file_size.
    {
        RuntimeState limited{TUniqueId(), TQueryOptions(), TQueryGlobals(), static_cast<ExecEnv*>(nullptr)};
        auto query_tracker = std::make_shared<MemTracker>(1024, "ann query");
        limited.init_mem_trackers(query_tracker);
        EXPECT_TRUE(_scanner.do_open(&limited).is_mem_limit_exceeded());
        EXPECT_TRUE(_source.opened_paths.empty());
        EXPECT_FALSE(PaimonGlobalIndexScannerTestAccessor::has_reader(&_scanner, 17));
        _scanner.do_close(&limited);
    }

    // Ancestor MemTracker limit smaller than bruteforce file_size while query tracker is unlimited.
    {
        MemTracker parent_tracker(1024, "ann parent");
        auto unlimited_query_tracker = std::make_shared<MemTracker>(-1, "ann unlimited query", &parent_tracker);
        RuntimeState inherited{TUniqueId(), TQueryOptions(), TQueryGlobals(), static_cast<ExecEnv*>(nullptr)};
        inherited.init_mem_trackers(unlimited_query_tracker);
        EXPECT_TRUE(_scanner.do_open(&inherited).is_mem_limit_exceeded());
        EXPECT_TRUE(_source.opened_paths.empty());
        EXPECT_FALSE(PaimonGlobalIndexScannerTestAccessor::has_reader(&_scanner, 17));
        _scanner.do_close(&inherited);
    }

    // DiskANN requires search-window working-set headroom (not merely 1 byte).
    {
        request().index_files[0].__set_metadata(
                R"({"index.dimension":"4","index.type":"diskann","distance.metric":"l2","encoding.type":"rawf32"})");
        RuntimeState limited{TUniqueId(), TQueryOptions(), TQueryGlobals(), static_cast<ExecEnv*>(nullptr)};
        auto query_tracker = std::make_shared<MemTracker>(1024, "ann diskann query");
        limited.init_mem_trackers(query_tracker);
        query_tracker->consume(960); // 64 bytes left < DiskANN 4-row * (4*4 + 64) = 320-byte working set
        DeferOp release_exact([&] { query_tracker->release(960); });
        EXPECT_TRUE(_scanner.do_open(&limited).is_mem_limit_exceeded());
        EXPECT_TRUE(_source.opened_paths.empty());
        EXPECT_FALSE(PaimonGlobalIndexScannerTestAccessor::has_reader(&_scanner, 17));
        _scanner.do_close(&limited);
    }
}

// Partition-only ANN arrives with the selected vector file and no BE filter.
TEST_F(PaimonGlobalIndexScannerTest, RejectsPartitionSelectedAnnCancellationBeforeOpeningReader) {
    set_task(valid_filtered_ann_range(false));
    _state.set_is_cancelled(true);
    EXPECT_TRUE(_scanner.do_open(&_state).is_cancelled());
    EXPECT_TRUE(_source.opened_paths.empty());
    EXPECT_FALSE(PaimonGlobalIndexScannerTestAccessor::has_resources(_scanner));
}

TEST_F(PaimonGlobalIndexScannerTest, PartitionSelectedAnnOpensVectorReaderDuringOpen) {
    set_task(valid_filtered_ann_range(false));
    request().index_files[0].__set_file_size(2048);
    request().index_files[0].__set_metadata(
            R"({"index.dimension":"4","index.type":"bruteforce","distance.metric":"l2","encoding.type":"rawf32"})");
    RuntimeState limited{TUniqueId(), TQueryOptions(), TQueryGlobals(), static_cast<ExecEnv*>(nullptr)};
    auto tracker = std::make_shared<MemTracker>(1024, "partition ann query");
    limited.init_mem_trackers(tracker);
    EXPECT_TRUE(_scanner.do_open(&limited).is_mem_limit_exceeded());
    EXPECT_TRUE(_source.opened_paths.empty());
    _scanner.do_close(&limited);
}

TEST_F(PaimonGlobalIndexScannerTest, ShortCircuitsPreFilterAndCancelsFilteredAnnSearchMidExecution) {
    ASSERT_NO_FATAL_FAILURE(prepare_filtered_segments());
    ASSERT_OK(_scanner.do_open(&_state));
    auto reader = std::make_shared<RecordingAnnReader>(
            std::make_shared<FakeScoredResult>(std::vector<std::pair<int64_t, float>>{{0, 1.0f}}));
    int first_false_call = -1;
    int true_after_cancel_stop = 0;
    reader->on_vector_search = [&](const paimon::VectorSearch& search) {
        ASSERT_TRUE(search.pre_filter);
        ASSERT_TRUE(search.pre_filter(0)); // call #1 before cancellation
        _state.set_is_cancelled(true);
        for (int call = 2; call <= 2048; ++call) {
            const bool allowed = search.pre_filter(0);
            if (!allowed && first_false_call < 0) {
                first_false_call = call;
            } else if (allowed && first_false_call >= 0) {
                ++true_after_cancel_stop;
            }
        }
    };
    PaimonGlobalIndexScannerTestAccessor::set_reader(&_scanner, 18, reader);
    ChunkPtr chunk = std::make_shared<Chunk>();
    EXPECT_TRUE(next(&chunk).is_cancelled());
    EXPECT_EQ(0, chunk->num_rows());
    EXPECT_EQ(1024, first_false_call);
    EXPECT_EQ(0, true_after_cancel_stop);
}

TEST_F(PaimonGlobalIndexScannerTest, RejectsFilteredAnnWhenScalarBTreeSkipsPruning) {
    ASSERT_NO_FATAL_FAILURE(prepare_filtered_segments());
    ASSERT_OK(_scanner.do_open(&_state));
    auto ann_reader = std::make_shared<RecordingAnnReader>(
            std::make_shared<FakeScoredResult>(std::vector<std::pair<int64_t, float>>{{0, 1.0f}}));
    auto skipped = std::make_shared<FakeGlobalIndexReader>(result_from_ranges({{0, 1}}));
    skipped->set_return_null(true);
    PaimonGlobalIndexScannerTestAccessor::set_reader(&_scanner, 17, skipped);
    PaimonGlobalIndexScannerTestAccessor::set_reader(&_scanner, 18, ann_reader);

    // Single unpruned scalar predicate must abort filtered ANN instead of widening candidates.
    ChunkPtr chunk = std::make_shared<Chunk>();
    EXPECT_TRUE(next(&chunk).is_not_supported());
    EXPECT_EQ(0, chunk->num_rows());
    EXPECT_EQ(nullptr, ann_reader->last_search);

    // Any unpruned segment in a multi-segment BTree column must also abort filtered ANN.
    auto segmented = std::make_shared<paimon_global_index::SegmentedIndexReader>();
    segmented->add(std::make_shared<FakeGlobalIndexReader>(result_from_ranges({{0, 1}})), 98);
    segmented->add(skipped, 102);
    PaimonGlobalIndexScannerTestAccessor::set_reader(&_scanner, 17, segmented);
    ChunkPtr seg_chunk = std::make_shared<Chunk>();
    EXPECT_TRUE(next(&seg_chunk).is_not_supported());
    EXPECT_EQ(0, seg_chunk->num_rows());
    EXPECT_EQ(nullptr, ann_reader->last_search);

    // Compound AND(unpruned_col, pruned_col) must reject before merging rather than swallowing nullptr.
    ASSERT_NO_FATAL_FAILURE(add_segment(19, "v", 100, {1, 2, 3, 2}));
    node_request().indexes.emplace("v", make_field_binding(19));
    node_request().__set_predicate_json(R"({"o":"cp","ct":"AND","c":[
        {"o":"b","b":"GT","c":[{"o":"cr","t":"int","n":"k"},{"o":"co","t":"int","v":5}]},
        {"o":"b","b":"EQ","c":[{"o":"cr","t":"int","n":"v"},{"o":"co","t":"int","v":2}]}]})");
    PaimonGlobalIndexScanner and_scanner;
    ASSERT_OK(and_scanner.init(&_state, &_context));
    DeferOp close_and_scanner([&] { and_scanner.do_close(&_state); });
    ASSERT_OK(and_scanner.do_open(&_state));
    PaimonGlobalIndexScannerTestAccessor::set_reader(&and_scanner, 17, skipped);
    PaimonGlobalIndexScannerTestAccessor::set_reader(&and_scanner, 18, ann_reader);
    ChunkPtr and_chunk = std::make_shared<Chunk>();
    EXPECT_TRUE(and_scanner.do_get_next(&_state, &and_chunk).is_not_supported());
    EXPECT_EQ(0, and_chunk->num_rows());
    EXPECT_EQ(nullptr, ann_reader->last_search);
}

TEST_F(PaimonGlobalIndexScannerTest, PropagatesAnnReaderFailure) {
    ASSERT_OK(_scanner.do_open(&_state));
    set_task(valid_ann_range());
    ASSERT_OK(PaimonGlobalIndexScannerTestAccessor::reparse(&_scanner));
    auto reader = std::make_shared<RecordingAnnReader>(nullptr);
    reader->fail_with(paimon::Status::Invalid("ANN provider failed"));
    PaimonGlobalIndexScannerTestAccessor::set_reader(&_scanner, 17, reader);
    ChunkPtr chunk = std::make_shared<Chunk>();
    auto status = next(&chunk);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(std::string::npos, status.message().find("ANN provider failed"));
}

TEST_F(PaimonGlobalIndexScannerTest, ObservesCancellationAfterAnnReaderReturns) {
    ASSERT_OK(_scanner.do_open(&_state));
    set_task(valid_ann_range());
    ASSERT_OK(PaimonGlobalIndexScannerTestAccessor::reparse(&_scanner));
    auto reader = std::make_shared<RecordingAnnReader>(
            std::make_shared<FakeScoredResult>(std::vector<std::pair<int64_t, float>>{{1, 2}}));
    reader->on_search = [&] { _state.set_is_cancelled(true); };
    PaimonGlobalIndexScannerTestAccessor::set_reader(&_scanner, 17, reader);
    ChunkPtr chunk = std::make_shared<Chunk>();
    EXPECT_TRUE(next(&chunk).is_cancelled());
}

TEST_F(PaimonGlobalIndexScannerTest, CancellingOneAnnRangeDoesNotCancelAnotherRange) {
    ASSERT_OK(_scanner.do_open(&_state));
    // These RuntimeStates represent independent queries. Cancelling one query
    // must not poison another query's scanner or its SDK callbacks.
    RuntimeState other_state{TUniqueId(), TQueryOptions(), TQueryGlobals(), static_cast<ExecEnv*>(nullptr)};
    other_state.init_mem_trackers(TUniqueId());
    RecordingFileSystem other_source;
    auto other_range = _range;
    HdfsScannerContext other_context;
    other_context.fs = &other_source;
    other_context.scan_range = &other_range;
    other_context.table_specific.paimon_global_index_request = &_node_request;
    other_context.materialize_slots = _context.materialize_slots;
    PaimonGlobalIndexScanner other;
    ASSERT_OK(other.init(&other_state, &other_context));
    DeferOp close_other([&] { other.do_close(&other_state); });
    ASSERT_OK(other.do_open(&other_state));

    set_task(valid_ann_range());
    other_range.__set_paimon_global_index_scan_range(request());
    ASSERT_OK(PaimonGlobalIndexScannerTestAccessor::reparse(&_scanner));
    ASSERT_OK(PaimonGlobalIndexScannerTestAccessor::reparse(&other));
    auto result = std::make_shared<FakeScoredResult>(std::vector<std::pair<int64_t, float>>{{2, 1}});
    auto cancelled_reader = std::make_shared<RecordingAnnReader>(result);
    auto live_reader = std::make_shared<RecordingAnnReader>(result);
    PaimonGlobalIndexScannerTestAccessor::set_reader(&_scanner, 17, cancelled_reader);
    PaimonGlobalIndexScannerTestAccessor::set_reader(&other, 17, live_reader);
    auto cancelled_adapter = PaimonGlobalIndexScannerTestAccessor::file_system(&_scanner);
    _state.set_is_cancelled(true);
    ChunkPtr cancelled_chunk = std::make_shared<Chunk>();
    EXPECT_TRUE(next(&cancelled_chunk).is_cancelled());
    EXPECT_EQ(0, cancelled_chunk->num_rows());
    _scanner.do_close(&_state);
    EXPECT_TRUE(cancelled_adapter->Open(request().index_files[0].path).status().IsCancelled());
    EXPECT_EQ(nullptr, cancelled_reader->last_search);

    ChunkPtr live_chunk = std::make_shared<Chunk>();
    ASSERT_OK(other.do_get_next(&other_state, &live_chunk));
    ASSERT_EQ(1, live_chunk->num_rows());
    auto bytes = live_chunk->get_column_by_slot_id(2)->get(0).get_slice();
    ASSERT_EQ(16, bytes.size);
    const auto* data = reinterpret_cast<const uint8_t*>(bytes.data);
    EXPECT_EQ(1, decode_fixed32_le(data));
    EXPECT_EQ(102, decode_fixed64_le(data + 4));
    EXPECT_NE(nullptr, live_reader->last_search);
    EXPECT_TRUE(other.do_get_next(&other_state, &live_chunk).is_end_of_file());
}

TEST_F(PaimonGlobalIndexScannerTest, FiltersNonemptyCandidatesAcrossDifferentSegmentBoundaries) {
    ASSERT_NO_FATAL_FAILURE(prepare_filtered_segments());
    ASSERT_OK(_scanner.do_open(&_state));
    auto result = std::make_shared<FakeScoredResult>(std::vector<std::pair<int64_t, float>>{{0, 2}, {2, 1}});
    auto reader = std::make_shared<RecordingAnnReader>(result);
    PaimonGlobalIndexScannerTestAccessor::set_reader(&_scanner, 18, reader);
    ChunkPtr chunk = std::make_shared<Chunk>();
    ASSERT_OK(next(&chunk));
    ASSERT_NE(nullptr, reader->last_search);
    const auto& search = *reader->last_search;
    ASSERT_TRUE(search.pre_filter);
    EXPECT_EQ(4, search.limit);
    EXPECT_FALSE(search.pre_filter(-1));
    EXPECT_TRUE(search.pre_filter(0));
    EXPECT_FALSE(search.pre_filter(1));
    EXPECT_TRUE(search.pre_filter(2));
    EXPECT_FALSE(search.pre_filter(3));
    EXPECT_FALSE(search.pre_filter(4));
    ASSERT_EQ(1, chunk->num_rows());
    EXPECT_EQ(3, chunk->get_column_by_slot_id(1)->get(0).get_int64());
    const auto bytes = chunk->get_column_by_slot_id(2)->get(0).get_slice();
    auto expected =
            paimon_global_index::serialize_ann_result(result, 5, 100, 103, false, 64, [] { return Status::OK(); });
    ASSERT_TRUE(expected.ok());
    EXPECT_EQ(*expected, std::string(bytes.data, bytes.size));
    ASSERT_EQ(28, bytes.size);
    EXPECT_EQ(102, static_cast<unsigned char>(bytes.data[4]));
    EXPECT_EQ(100, static_cast<unsigned char>(bytes.data[16]));
    EXPECT_TRUE(next(&chunk).is_end_of_file());
}

TEST_F(PaimonGlobalIndexScannerTest, RejectsEmptyAnnResultForNonemptyScalarCandidates) {
    ASSERT_NO_FATAL_FAILURE(prepare_filtered_segments());
    // With k below the two eligible rows, even one result is required.
    node_request().vector.__set_k(1);
    ASSERT_OK(_scanner.do_open(&_state));
    auto reader = std::make_shared<RecordingAnnReader>(
            std::make_shared<FakeScoredResult>(std::vector<std::pair<int64_t, float>>{}));
    PaimonGlobalIndexScannerTestAccessor::set_reader(&_scanner, 18, reader);
    ChunkPtr chunk = std::make_shared<Chunk>();
    auto status = next(&chunk);
    ASSERT_TRUE(status.is_not_supported()) << status;
    EXPECT_NE(std::string::npos, status.message().find("Filtered Paimon ANN returned"));
    EXPECT_EQ(0, chunk->num_rows());
    ASSERT_NE(nullptr, reader->last_search);
    ASSERT_TRUE(reader->last_search->pre_filter);
    EXPECT_TRUE(reader->last_search->pre_filter(0));
    EXPECT_TRUE(reader->last_search->pre_filter(2));
}

TEST_F(PaimonGlobalIndexScannerTest, RejectsUnderfilledAnnResultWithoutEmittingPartialRows) {
    ASSERT_NO_FATAL_FAILURE(prepare_filtered_segments());
    ASSERT_OK(_scanner.do_open(&_state));
    // The four-row segment has only two eligible rows. Both are required.
    auto reader = std::make_shared<RecordingAnnReader>(
            std::make_shared<FakeScoredResult>(std::vector<std::pair<int64_t, float>>{{0, 1}}));
    PaimonGlobalIndexScannerTestAccessor::set_reader(&_scanner, 18, reader);
    ChunkPtr chunk = std::make_shared<Chunk>();
    auto status = next(&chunk);
    ASSERT_TRUE(status.is_not_supported()) << status;
    EXPECT_NE(std::string::npos, status.message().find("Filtered Paimon ANN returned"));
    EXPECT_EQ(0, chunk->num_rows());
    ASSERT_NE(nullptr, reader->last_search);
    ASSERT_TRUE(reader->last_search->pre_filter);
    EXPECT_TRUE(reader->last_search->pre_filter(0));
    EXPECT_TRUE(reader->last_search->pre_filter(2));
}

TEST_F(PaimonGlobalIndexScannerTest, FilteredDiskAnnExcludesNearestVectors) {
    // Loading the plugin registers its factory for the lifetime of the test process.
    if (dlopen("libpaimon_lumina_index.so", RTLD_NOW | RTLD_LOCAL) == nullptr) {
        const std::string error = dlerror();
        if (const char* required = std::getenv("STARROCKS_REQUIRE_PAIMON_LUMINA");
            required != nullptr && std::string_view(required) == "1") {
            FAIL() << "Required Lumina runtime could not be loaded: " << error;
        }
        if (error.starts_with("libpaimon_lumina_index.so:") && error.find("No such file") != std::string::npos) {
            GTEST_SKIP() << error;
        }
        FAIL() << error;
    }
    constexpr int kRows = 4096;
    constexpr int kEligible = 1024;
    constexpr int kTopK = 10;
    auto task = valid_filtered_ann_range();
    task.range.index_files.clear();
    task.range.__set_range_to(task.range.range_from + kRows - 1);
    task.request.vector.__set_query_vector_f32_le(encode_f32_le({1, 0}));
    task.request.vector.__set_k(kTopK);
    task.request.__set_result_bytes_limit(4 + 12 * kTopK);
    set_task(task);

    auto indexer = paimon::GlobalIndexerFactory::Get("lumina", {{"lumina.index.type", "diskann"},
                                                                {"lumina.index.dimension", "2"},
                                                                {"lumina.diskann.build.thread_count", "1"},
                                                                {"lumina.distance.metric", "l2"},
                                                                {"lumina.encoding.type", "rawf32"}});
    ASSERT_TRUE(indexer.ok()) << indexer.status().ToString();
    ASSERT_NE(nullptr, indexer.value());
    // Query the top of a 64x64 grid but only admit the bottom 16 rows through the BTree.
    auto coords = std::make_shared<arrow::FloatBuilder>();
    arrow::ListBuilder vectors(arrow::default_memory_pool(), coords);
    std::vector<int64_t> ids(kRows);
    std::iota(ids.begin(), ids.end(), 0);
    for (int i = 0; i < kRows; ++i) {
        ASSERT_TRUE(vectors.Append().ok());
        ASSERT_TRUE(coords->Append(i % 64).ok());
        ASSERT_TRUE(coords->Append(i / 64).ok());
    }
    auto array = vectors.Finish();
    ASSERT_TRUE(array.ok());
    ASSERT_NO_FATAL_FAILURE(
            write_segment(*indexer.value(), 18, "vec", request().range_from, array.ValueOrDie(), std::move(ids)));
    std::vector<int32_t> keys(kRows, 0);
    std::fill(keys.end() - kEligible, keys.end(), 10);
    ASSERT_NO_FATAL_FAILURE(add_segment(17, "k", request().range_from, keys));

    ASSERT_OK(_scanner.do_open(&_state));
    ChunkPtr chunk = std::make_shared<Chunk>();
    auto status = next(&chunk);
    // A provider that reaches all k hits is also correct. Never accept a successful short bitmap.
    if (status.ok()) {
        ASSERT_EQ(1, chunk->num_rows());
        const auto bytes = chunk->get_column_by_slot_id(2)->get(0).get_slice();
        ASSERT_EQ(4 + 12 * kTopK, bytes.size);
        const auto* data = reinterpret_cast<const uint8_t*>(bytes.data);
        ASSERT_EQ(kTopK, decode_fixed32_le(data));
        std::set<uint64_t> hits;
        for (int i = 0; i < kTopK; ++i) {
            const auto id = decode_fixed64_le(data + 4 + 12 * i);
            EXPECT_GE(id, request().range_from + kRows - kEligible);
            EXPECT_LE(id, request().range_to);
            EXPECT_TRUE(hits.insert(id).second);
        }
        EXPECT_TRUE(next(&chunk).is_end_of_file());
    } else {
        ASSERT_TRUE(status.is_not_supported()) << status.to_string();
        EXPECT_NE(std::string::npos, status.message().find("expected 10 (k=10, eligible=1024)")) << status;
        EXPECT_EQ(0, chunk->num_rows());
    }
}

TEST_F(PaimonGlobalIndexScannerTest, BruteforceLuminaReturnsExactFilteredRows) {
    if (dlopen("libpaimon_lumina_index.so", RTLD_NOW | RTLD_LOCAL) == nullptr) {
        const std::string error = dlerror();
        if (const char* required = std::getenv("STARROCKS_REQUIRE_PAIMON_LUMINA");
            required != nullptr && std::string_view(required) == "1") {
            FAIL() << "Required Lumina runtime could not be loaded: " << error;
        }
        if (error.starts_with("libpaimon_lumina_index.so:") && error.find("No such file") != std::string::npos) {
            GTEST_SKIP() << error;
        }
        FAIL() << error;
    }
    constexpr int kRows = 8;
    constexpr int kTopK = 3;
    // The three nearest rows are ineligible. Among five eligible rows, neither row-ID order
    // nor taking the first three filter hits gives the nearest three to [10, 0].
    constexpr float kCoordinates[kRows] = {10, 9, 11, 1, 13, 14, 25, 15};
    auto task = valid_filtered_ann_range();
    task.range.index_files.clear();
    task.range.__set_range_to(task.range.range_from + kRows - 1);
    task.request.vector.__set_query_vector_f32_le(encode_f32_le({10, 0}));
    task.request.vector.__set_k(kTopK);
    task.request.__set_result_bytes_limit(4 + 12 * kTopK);
    set_task(task);

    auto indexer = paimon::GlobalIndexerFactory::Get("lumina", {{"lumina.index.type", "bruteforce"},
                                                                {"lumina.index.dimension", "2"},
                                                                {"lumina.distance.metric", "l2"},
                                                                {"lumina.encoding.type", "rawf32"}});
    ASSERT_TRUE(indexer.ok()) << indexer.status().ToString();
    ASSERT_NE(nullptr, indexer.value());
    auto coordinates = std::make_shared<arrow::FloatBuilder>();
    arrow::ListBuilder vectors(arrow::default_memory_pool(), coordinates);
    std::vector<int64_t> ids(kRows);
    std::iota(ids.begin(), ids.end(), 0);
    for (int i = 0; i < kRows; ++i) {
        ASSERT_TRUE(vectors.Append().ok());
        ASSERT_TRUE(coordinates->Append(kCoordinates[i]).ok());
        ASSERT_TRUE(coordinates->Append(0).ok());
    }
    auto array = vectors.Finish();
    ASSERT_TRUE(array.ok());
    ASSERT_NO_FATAL_FAILURE(
            write_segment(*indexer.value(), 18, "vec", request().range_from, array.ValueOrDie(), std::move(ids)));
    ASSERT_NO_FATAL_FAILURE(add_segment(17, "k", request().range_from, {0, 0, 0, 10, 10, 10, 10, 10}));

    // A real plugin must execute the exact prefilter and retrieve the nearest three eligible rows.
    // Unlike the DiskANN underfill guard, NotSupported is not success here.
    ASSERT_OK(_scanner.do_open(&_state));
    ChunkPtr chunk = std::make_shared<Chunk>();
    ASSERT_OK(next(&chunk));
    ASSERT_EQ(1, chunk->num_rows());
    const auto bytes = chunk->get_column_by_slot_id(2)->get(0).get_slice();
    ASSERT_EQ(4 + 12 * kTopK, bytes.size);
    const auto* data = reinterpret_cast<const uint8_t*>(bytes.data);
    ASSERT_EQ(kTopK, decode_fixed32_le(data));
    std::set<uint64_t> hits;
    for (int i = 0; i < kTopK; ++i) {
        EXPECT_TRUE(hits.insert(decode_fixed64_le(data + 4 + 12 * i)).second);
    }
    EXPECT_EQ((std::set<uint64_t>{104, 105, 107}), hits);
    EXPECT_TRUE(next(&chunk).is_end_of_file());
    _scanner.do_close(&_state);
    EXPECT_FALSE(PaimonGlobalIndexScannerTestAccessor::has_resources(_scanner));
}

TEST_F(PaimonGlobalIndexScannerTest, RejectsProviderRowsOutsideNonemptyScalarCandidates) {
    ASSERT_NO_FATAL_FAILURE(prepare_filtered_segments());
    ASSERT_OK(_scanner.do_open(&_state));
    auto reader = std::make_shared<RecordingAnnReader>(
            std::make_shared<FakeScoredResult>(std::vector<std::pair<int64_t, float>>{{0, 1}, {1, 2}}));
    PaimonGlobalIndexScannerTestAccessor::set_reader(&_scanner, 18, reader);
    ChunkPtr chunk = std::make_shared<Chunk>();
    const auto status = next(&chunk);
    EXPECT_TRUE(status.is_internal_error());
    EXPECT_NE(std::string::npos, status.message().find("outside the scalar candidates"));
    ASSERT_NE(nullptr, reader->last_search);
    ASSERT_TRUE(reader->last_search->pre_filter);
    EXPECT_TRUE(reader->last_search->pre_filter(0));
    EXPECT_FALSE(reader->last_search->pre_filter(1));
    EXPECT_EQ(0, chunk->num_rows());
}

TEST_F(PaimonGlobalIndexScannerTest, EmptyFilteredCandidatesSkipOpeningLuminaAndEmitCompletion) {
    ASSERT_OK(_scanner.do_open(&_state));
    const auto scalar_files = request().index_files;
    set_task(valid_filtered_ann_range());
    request().index_files.resize(1);
    request().index_files.insert(request().index_files.end(), scalar_files.begin(), scalar_files.end());
    ASSERT_OK(PaimonGlobalIndexScannerTestAccessor::reparse(&_scanner));
    inject_result(result_from_ranges({}));
    const auto opens_before = _source.opened_paths.size();
    ChunkPtr chunk = std::make_shared<Chunk>();
    ASSERT_OK(next(&chunk));
    ASSERT_EQ(1, chunk->num_rows());
    const auto bytes = chunk->get_column_by_slot_id(2)->get(0).get_slice();
    EXPECT_EQ(std::string(4, '\0'), std::string(bytes.data, bytes.size));
    EXPECT_EQ(opens_before, _source.opened_paths.size());
    EXPECT_FALSE(PaimonGlobalIndexScannerTestAccessor::has_reader(&_scanner, 18));
    EXPECT_TRUE(next(&chunk).is_end_of_file());
}

TEST_F(PaimonGlobalIndexScannerTest, ReadsOnlySelectedFilesEmitsBinaryBitmapAndStopsAfterOneRow) {
    ASSERT_OK(_scanner.do_open(&_state));
    ChunkPtr chunk = std::make_shared<Chunk>();
    ASSERT_OK(next(&chunk));
    expect_chunk_rows(chunk, {101, 102});
    EXPECT_TRUE(next(&chunk).is_end_of_file());
    ASSERT_FALSE(_source.opened_paths.empty());
    std::set<std::string> selected;
    for (const auto& file : request().index_files) selected.insert(file.path);
    for (const auto& path : _source.opened_paths) EXPECT_TRUE(selected.contains(path)) << path;
    EXPECT_GT(_scanner.estimated_mem_usage(), 0);
    RuntimeProfile profile("index");
    HdfsScannerProfile counters;
    counters.runtime_profile = &profile;
    _scanner.do_update_counter(&counters);
    for (const char* name : {"OpenTime", "EvaluateTime", "SerializeTime", "AppIOCount", "AppIOBytes",
                             "FileSystemIOCount", "FileSystemIOBytes"}) {
        ASSERT_NE(nullptr, profile.get_counter(name)) << name;
        EXPECT_GT(profile.get_counter(name)->value(), 0) << name;
    }
    for (const char* cache_counter : {"DataCacheReadCount", "DataCacheReadBytes", "DataCacheWriteBytes"}) {
        ASSERT_NE(nullptr, profile.get_counter(cache_counter)) << cache_counter;
    }
    EXPECT_EQ(chunk->get_column_by_slot_id(2)->get(0).get_slice().size,
              profile.get_counter("SerializedBytes")->value());
    _scanner.do_close(&_state);
    RuntimeProfile closed_profile("closed");
    counters.runtime_profile = &closed_profile;
    _scanner.do_update_counter(&counters);
    EXPECT_EQ(profile.get_counter("AppIOBytes")->value(), closed_profile.get_counter("AppIOBytes")->value());
    EXPECT_EQ(profile.get_counter("FileSystemIOBytes")->value(),
              closed_profile.get_counter("FileSystemIOBytes")->value());
    EXPECT_FALSE(PaimonGlobalIndexScannerTestAccessor::has_resources(_scanner));
    EXPECT_EQ(0, _scanner.estimated_mem_usage());
    _scanner.do_close(&_state);
}

TEST_F(PaimonGlobalIndexScannerTest, OffsetsSegmentsBeforeMergingAndClipsToShard) {
    ASSERT_NO_FATAL_FAILURE(add_segment(17, "k", 104, {10, 20, 10, 30}));
    request().__set_range_from(102);
    request().__set_range_to(105);
    ASSERT_OK(_scanner.do_open(&_state));
    ChunkPtr chunk = std::make_shared<Chunk>();
    ASSERT_OK(next(&chunk));
    expect_chunk_rows(chunk, {102, 104});
}

TEST_F(PaimonGlobalIndexScannerTest, IntersectsColumnsWithDifferentSegmentBoundaries) {
    ASSERT_NO_FATAL_FAILURE(add_segment(18, "v", 101, {10, 30, 10}));
    node_request().indexes.emplace("v", make_field_binding(18));
    node_request().__set_predicate_json(R"({"o":"cp","ct":"AND","c":[
        {"o":"b","b":"EQ","c":[{"o":"cr","t":"int","n":"k"},{"o":"co","t":"int","v":10}]},
        {"o":"b","b":"EQ","c":[{"o":"cr","t":"int","n":"v"},{"o":"co","t":"int","v":10}]}]})");
    ASSERT_OK(_scanner.do_open(&_state));
    ChunkPtr chunk = std::make_shared<Chunk>();
    ASSERT_OK(next(&chunk));
    expect_chunk_rows(chunk, {101});
}

TEST_F(PaimonGlobalIndexScannerTest, EmitsAnEmptyBitmapForNoMatches) {
    node_request().__set_predicate_json(
            R"({"o":"b","b":"EQ","c":[{"o":"cr","t":"int","n":"k"},{"o":"co","t":"int","v":99}]})");
    ASSERT_OK(_scanner.do_open(&_state));
    ChunkPtr chunk = std::make_shared<Chunk>();
    ASSERT_OK(next(&chunk));
    expect_chunk_rows(chunk, {});
}

TEST_F(PaimonGlobalIndexScannerTest, EnforcesResultBudgetWithoutEmittingPartialRows) {
    node_request().__set_result_bytes_limit(1);
    ASSERT_OK(_scanner.do_open(&_state));
    ChunkPtr chunk = std::make_shared<Chunk>();
    EXPECT_TRUE(next(&chunk).is_mem_limit_exceeded());
    EXPECT_EQ(0, chunk->num_rows());
}

TEST_F(PaimonGlobalIndexScannerTest, RejectsInconsistentFieldTypesAndMissingFileSystem) {
    node_request().indexes.emplace("other", make_field_binding(17, "bigint"));
    auto status = _scanner.do_open(&_state);
    EXPECT_TRUE(status.is_invalid_argument()) << status;
    _scanner.do_close(&_state);
    node_request().indexes.erase("other");
    _context.fs = nullptr;
    EXPECT_TRUE(_scanner.do_open(&_state).is_internal_error());
}

TEST_F(PaimonGlobalIndexScannerTest, ReportsMissingIndexFileAndRetainsIoErrorCause) {
    request().index_files[0].path += ".missing";
    ChunkPtr chunk = std::make_shared<Chunk>();
    auto status = _scanner.do_open(&_state);
    if (status.ok()) status = next(&chunk);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(std::string::npos, status.message().find("missing")) << status;
    EXPECT_EQ(0, chunk->num_rows());
}

TEST_F(PaimonGlobalIndexScannerTest, RejectsCancellationBeforeOpenAndBeforeEvaluation) {
    _state.set_is_cancelled(true);
    EXPECT_TRUE(_scanner.do_open(&_state).is_cancelled());
    EXPECT_FALSE(PaimonGlobalIndexScannerTestAccessor::has_resources(_scanner));
    _state.set_is_cancelled(false);
    ASSERT_OK(_scanner.do_open(&_state));
    _state.set_is_cancelled(true);
    ChunkPtr chunk = std::make_shared<Chunk>();
    EXPECT_TRUE(next(&chunk).is_cancelled());
    EXPECT_EQ(0, chunk->num_rows());
}

TEST_F(PaimonGlobalIndexScannerTest, PreservesCancellationDuringLazyMaterialization) {
    ASSERT_OK(_scanner.do_open(&_state));
    for (bool fail : {false, true}) {
        _state.set_is_cancelled(false);
        bool materialized = false;
        inject_result(
                std::make_shared<paimon::BitmapGlobalIndexResult>([&]() -> paimon::Result<paimon::RoaringBitmap64> {
                    materialized = true;
                    _state.set_is_cancelled(true);
                    if (fail) return paimon::Status::IOError("read failed after cancellation");
                    return paimon::RoaringBitmap64();
                }));
        ChunkPtr chunk = std::make_shared<Chunk>();
        EXPECT_TRUE(next(&chunk).is_cancelled());
        EXPECT_TRUE(materialized);
        EXPECT_EQ(0, chunk->num_rows());
    }
}

TEST_F(PaimonGlobalIndexScannerTest, ReportsLazySerializationFailureAndReaderFailure) {
    ASSERT_OK(_scanner.do_open(&_state));
    inject_result(std::make_shared<paimon::BitmapGlobalIndexResult>([]() -> paimon::Result<paimon::RoaringBitmap64> {
        return paimon::Status::IOError("injected lazy read failure");
    }));
    ChunkPtr chunk = std::make_shared<Chunk>();
    auto status = next(&chunk);
    EXPECT_TRUE(status.is_internal_error()) << status;
    EXPECT_NE(std::string::npos, status.message().find("injected lazy read failure"));
    EXPECT_EQ(0, chunk->num_rows());
    auto reader = std::make_shared<FakeGlobalIndexReader>(result_from_ranges({{100, 101}}));
    reader->fail_with(paimon::Status::IOError("injected reader failure"));
    PaimonGlobalIndexScannerTestAccessor::set_reader(&_scanner, 17, reader);
    status = next(&chunk);
    EXPECT_TRUE(status.is_internal_error());
    EXPECT_NE(std::string::npos, status.message().find("injected reader failure"));
}

TEST_F(PaimonGlobalIndexScannerTest, FallsBackToFullShardRangeWhenReaderSkipsPruning) {
    ASSERT_OK(_scanner.do_open(&_state));
    auto skipped = std::make_shared<FakeGlobalIndexReader>(result_from_ranges({{100, 101}}));
    skipped->set_return_null(true);
    PaimonGlobalIndexScannerTestAccessor::set_reader(&_scanner, 17, skipped);
    ChunkPtr chunk = std::make_shared<Chunk>();
    ASSERT_OK(next(&chunk));
    expect_chunk_rows(chunk, {100, 101, 102, 103});

    // AND(skipped_col, pruned_col) keeps the pruned column's result.
    ASSERT_NO_FATAL_FAILURE(add_segment(18, "v", 100, {1, 2, 3, 2}));
    node_request().indexes.emplace("v", make_field_binding(18));
    node_request().__set_predicate_json(R"({"o":"cp","ct":"AND","c":[
        {"o":"b","b":"GT","c":[{"o":"cr","t":"int","n":"k"},{"o":"co","t":"int","v":5}]},
        {"o":"b","b":"EQ","c":[{"o":"cr","t":"int","n":"v"},{"o":"co","t":"int","v":2}]}]})");
    PaimonGlobalIndexScanner and_scanner;
    ASSERT_OK(and_scanner.init(&_state, &_context));
    DeferOp close_and_scanner([&] { and_scanner.do_close(&_state); });
    ASSERT_OK(and_scanner.do_open(&_state));
    PaimonGlobalIndexScannerTestAccessor::set_reader(&and_scanner, 17, skipped);
    ChunkPtr and_chunk = std::make_shared<Chunk>();
    ASSERT_OK(and_scanner.do_get_next(&_state, &and_chunk));
    expect_chunk_rows(and_chunk, {101, 103});

    // Real paimon-cpp 0.4.0 BTreeGlobalIndexer configured with fallback-scan-max-size=0B returns
    // OK + nullptr on range scans; verify SegmentedIndexReader + evaluator propagate it cleanly.
    auto disabled_fallback_indexer =
            paimon::GlobalIndexerFactory::Get("btree", {{"btree-index.fallback-scan-max-size", "0B"}});
    ASSERT_TRUE(disabled_fallback_indexer.ok()) << disabled_fallback_indexer.status().ToString();
    const auto& file = request().index_files[0];
    auto meta_bytes = std::make_shared<paimon::Bytes>(file.metadata, paimon::GetDefaultPool().get());
    std::vector<paimon::GlobalIndexIOMeta> metas{{file.path, file.file_size, -1, meta_bytes}};
    auto real_reader = paimon_global_index::create_segment_reader(*disabled_fallback_indexer.value(), "k", "int",
                                                                  _files, metas, 4, paimon::GetDefaultPool());
    ASSERT_TRUE(real_reader.ok()) << real_reader.status().ToString();
    auto segmented = std::make_shared<paimon_global_index::SegmentedIndexReader>();
    segmented->add(std::move(real_reader).value(), 100);
    PaimonGlobalIndexEvaluator evaluator(
            [&](std::string_view) -> StatusOr<std::shared_ptr<paimon::GlobalIndexReader>> { return segmented; },
            [](std::string_view) -> StatusOr<std::string> { return "int"; });
    auto gt_pred = parse_json(R"({"o":"b","b":"GT","c":[{"o":"cr","t":"int","n":"k"},{"o":"co","t":"int","v":5}]})");
    auto eval_result = evaluator.evaluate(gt_pred);
    ASSERT_TRUE(eval_result.ok()) << eval_result.status();
    EXPECT_EQ(nullptr, eval_result.value());
}

TEST_F(PaimonGlobalIndexScannerTest, RejectsUnboundPredicateColumns) {
    node_request().__set_predicate_json(
            R"({"o":"b","b":"EQ","c":[{"o":"cr","t":"int","n":"missing"},{"o":"co","t":"int","v":10}]})");
    ASSERT_OK(_scanner.do_open(&_state));
    ChunkPtr chunk = std::make_shared<Chunk>();
    auto status = next(&chunk);
    EXPECT_TRUE(status.is_invalid_argument());
    EXPECT_NE(std::string::npos, status.message().find("binding"));
    EXPECT_EQ(0, chunk->num_rows());
}

TEST_F(PaimonGlobalIndexScannerTest, PreservesQueryMemoryLimitFailureBeforeOpeningFiles) {
    RuntimeState limited{TUniqueId(), TQueryOptions(), TQueryGlobals(), static_cast<ExecEnv*>(nullptr)};
    auto tracker = std::make_shared<MemTracker>(1, "index query");
    limited.init_mem_trackers(tracker);
    tracker->consume(2);
    DeferOp restore([&] { tracker->release(2); });
    EXPECT_TRUE(_scanner.do_open(&limited).is_mem_limit_exceeded());
    EXPECT_TRUE(_source.opened_paths.empty());
    EXPECT_FALSE(PaimonGlobalIndexScannerTestAccessor::has_resources(_scanner));
}

TEST_F(PaimonGlobalIndexScannerTest, ClosingOneRangeDoesNotInvalidateAnotherRange) {
    ASSERT_OK(_scanner.do_open(&_state));
    RecordingFileSystem other_source;
    auto other_range = _range;
    other_range.paimon_global_index_scan_range.__set_range_from(102);
    HdfsScannerContext other_context;
    other_context.fs = &other_source;
    other_context.scan_range = &other_range;
    other_context.table_specific.paimon_global_index_request = &_node_request;
    other_context.materialize_slots = _context.materialize_slots;
    PaimonGlobalIndexScanner other;
    ASSERT_OK(other.init(&_state, &other_context));
    DeferOp close_other([&] { other.do_close(&_state); });
    ASSERT_OK(other.do_open(&_state));
    auto retained = PaimonGlobalIndexScannerTestAccessor::file_system(&_scanner);
    _scanner.do_close(&_state);
    const auto old_opens = _source.opened_paths.size();
    EXPECT_TRUE(retained->Open(request().index_files[0].path).status().IsCancelled());
    ChunkPtr chunk = std::make_shared<Chunk>();
    ASSERT_OK(other.do_get_next(&_state, &chunk));
    expect_chunk_rows(chunk, {102});
    EXPECT_EQ(old_opens, _source.opened_paths.size());
    EXPECT_FALSE(other_source.opened_paths.empty());
}

TEST_F(PaimonGlobalIndexScannerTest, RetainedCallbackDoesNotAccessDestroyedRangeContext) {
    auto source = std::make_unique<RecordingFileSystem>();
    auto state = std::make_unique<RuntimeState>(TUniqueId(), TQueryOptions(), TQueryGlobals(),
                                                static_cast<ExecEnv*>(nullptr));
    state->init_mem_trackers(TUniqueId());
    std::weak_ptr<MemTracker> owner = state->query_mem_tracker_ptr();
    _context.fs = source.get();
    ASSERT_OK(_scanner.do_open(state.get()));
    auto retained = PaimonGlobalIndexScannerTestAccessor::file_system(&_scanner);
    _scanner.do_close(state.get());
    state.reset();
    source.reset();
    EXPECT_FALSE(owner.expired());
    EXPECT_TRUE(retained->Open(request().index_files[0].path).status().IsCancelled());
    retained.reset();
    EXPECT_TRUE(owner.expired());
}

TEST_F(PaimonGlobalIndexScannerTest, WaitsForInflightOpenBeforeFinishingOperation) {
    ASSERT_OK(_scanner.do_open(&_state));
    auto adapter = PaimonGlobalIndexScannerTestAccessor::file_system(&_scanner);
    auto sdk_reader = PaimonGlobalIndexScannerTestAccessor::reader(&_scanner, 17);
    std::promise<void> started;
    auto opened = started.get_future().share();
    std::promise<void> release;
    auto released = release.get_future();
    std::atomic<bool> first_open{true};
    _source.on_open = [&] {
        if (first_open.exchange(false)) {
            started.set_value();
            released.wait();
        }
    };
    std::thread worker;
    inject_result(std::make_shared<paimon::BitmapGlobalIndexResult>([&]() -> paimon::Result<paimon::RoaringBitmap64> {
        worker = std::thread([&] {
            // Use the SDK file reader so Open holds the operation lease. After Open returns,
            // finishing evaluation may cancel any remaining reads on this worker.
            auto result = sdk_reader->VisitEqual(paimon::Literal(10));
            if (result.ok()) (void)result.value()->ToRanges();
        });
        if (opened.wait_for(std::chrono::seconds(10)) != std::future_status::ready) {
            return paimon::Status::IOError("SDK worker did not enter Open");
        }
        return paimon::RoaringBitmap64();
    }));
    ChunkPtr chunk = std::make_shared<Chunk>();
    auto finished = std::async(std::launch::async, [&] { return next(&chunk); });
    const auto ready = opened.wait_for(std::chrono::seconds(10));
    if (ready == std::future_status::ready) {
        EXPECT_EQ(std::future_status::timeout, finished.wait_for(std::chrono::milliseconds(20)));
    }
    release.set_value();
    auto status = finished.get();
    if (worker.joinable()) worker.join();
    _source.on_open = {};
    ASSERT_EQ(std::future_status::ready, ready);
    ASSERT_OK(status);
    EXPECT_TRUE(adapter->Open(request().index_files[0].path).status().IsCancelled());
}

} // namespace starrocks
