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

#pragma once

#include <fmt/format.h>
#include <paimon/global_index/global_index_result.h>
#include <rapidjson/document.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <functional>
#include <iterator>
#include <limits>
#include <memory>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "base/coding.h"
#include "base/statusor.h"
#include "connector/hive/paimon/paimon_query_allocator.h"
#include "gen_cpp/PlanNodes_types.h"

namespace starrocks::paimon_global_index {

inline int64_t ann_diskann_search_list_size(int32_t k, int64_t segment_rows) {
    // Small SQL limits still need a traversal window to find neighbors in the graph.
    return std::min(segment_rows, std::max<int64_t>(128, (3LL * k + 1) / 2));
}

inline bool ann_string(const rapidjson::Value& value, const char* key, std::string_view expected) {
    return value.HasMember(key) && value[key].IsString() &&
           std::string_view(value[key].GetString(), value[key].GetStringLength()) == expected;
}

inline std::string_view lumina_metric_name(TPaimonVectorMetricType::type metric_type) {
    switch (metric_type) {
    case TPaimonVectorMetricType::L2_DISTANCE:
        return "l2";
    case TPaimonVectorMetricType::COSINE_SIMILARITY:
        return "cosine";
    case TPaimonVectorMetricType::INNER_PRODUCT:
        return "inner_product";
    default:
        return {};
    }
}

inline StatusOr<std::vector<float>> decode_query_vector_f32_le(std::string_view bytes) {
    if (bytes.empty() || (bytes.size() % sizeof(float)) != 0 || (bytes.size() / sizeof(float)) > 4096) {
        return Status::InvalidArgument("Invalid Paimon ANN query vector byte length");
    }
    const size_t dim = bytes.size() / sizeof(float);
    std::vector<float> values(dim);
    for (size_t i = 0; i < dim; ++i) {
        const auto* p = reinterpret_cast<const uint8_t*>(bytes.data() + i * sizeof(float));
        const uint32_t bits = static_cast<uint32_t>(p[0]) | (static_cast<uint32_t>(p[1]) << 8) |
                              (static_cast<uint32_t>(p[2]) << 16) | (static_cast<uint32_t>(p[3]) << 24);
        float value = 0.0f;
        static_assert(sizeof(bits) == sizeof(value));
        std::memcpy(&value, &bits, sizeof(value));
        if (!std::isfinite(value)) {
            return Status::InvalidArgument("Paimon ANN query must contain finite float32 values");
        }
        values[i] = value;
    }
    return values;
}

inline StatusOr<std::vector<float>> validate_and_decode_ann_vector(const TPaimonGlobalIndexRequest& request) {
    if (!request.__isset.kind) {
        return Status::InvalidArgument("Missing Paimon ANN request kind");
    }
    if (request.kind != TPaimonGlobalIndexRequestKind::ANN ||
        request.__isset.predicate_json != request.__isset.indexes || !request.__isset.vector) {
        return Status::InvalidArgument("Invalid Paimon ANN filter envelope");
    }
    const auto& vector = request.vector;
    if (!vector.__isset.field_id || vector.field_id < 0 || !vector.__isset.field_name || vector.field_name.empty() ||
        vector.field_name.find('\0') != std::string::npos || !vector.__isset.metric_type ||
        lumina_metric_name(vector.metric_type).empty() || !vector.__isset.k || vector.k <= 0 ||
        !vector.__isset.query_vector_f32_le) {
        return Status::InvalidArgument("Invalid Paimon ANN vector binding");
    }
    if (4 + 12LL * vector.k > request.result_bytes_limit) {
        return Status::InvalidArgument("Paimon ANN TopN exceeds the FE collection budget");
    }
    return decode_query_vector_f32_le(vector.query_vector_f32_le);
}

// Query-bound immutable membership used concurrently by SDK search workers.
// Segments up to kMaxDenseSegmentRows use a segment-local dense bitset for O(1)
// lookups without hitting a sparse range cliff; ultra-wide segments fall back to
// compressed disjoint ranges with an explicit range budget.
class AnnCandidateRanges {
public:
    static constexpr uint64_t kMaxDenseSegmentRows = 67'108'864ULL; // 64M rows -> 8 MiB max bitset
    static constexpr size_t MAX_RANGES = 65536;

    AnnCandidateRanges(std::shared_ptr<MemTracker> tracker, int64_t from, int64_t to)
            : _from(from),
              _to(to),
              _valid_bounds(from >= 0 && to >= from && to < std::numeric_limits<int64_t>::max()),
              _segment_rows(_valid_bounds ? static_cast<uint64_t>(to - from) + 1ULL : 0ULL),
              _dense(_valid_bounds && _segment_rows <= kMaxDenseSegmentRows),
              _bits(PaimonQueryAllocator<uint64_t>(tracker)),
              _ranges(PaimonQueryAllocator<std::pair<int64_t, int64_t>>(std::move(tracker))) {}

    Status add(int64_t id) {
        if (!_valid_bounds || id < _from || id > _to) {
            return Status::InternalError("ANN scalar candidate outside shard");
        }
        if (!empty() && id <= _last_id) {
            return Status::InternalError("ANN scalar candidates must be distinct, ascending global row IDs");
        }
        if (_dense) {
            if (_bits.empty()) {
                _bits.assign(static_cast<size_t>((_segment_rows + 63ULL) / 64ULL), 0ULL);
            }
            const uint64_t local = static_cast<uint64_t>(id - _from);
            _bits[static_cast<size_t>(local >> 6)] |= (1ULL << (local & 63ULL));
        } else {
            if (!_ranges.empty() && _ranges.back().second != std::numeric_limits<int64_t>::max() &&
                id == _ranges.back().second + 1) {
                _ranges.back().second = id;
            } else {
                if (_ranges.size() == MAX_RANGES) {
                    return Status::MemoryLimitExceeded("ANN candidate range budget exceeded");
                }
                _ranges.emplace_back(id, id);
            }
        }
        _last_id = id;
        ++_count;
        return Status::OK();
    }

    uint64_t count() const { return _count; }
    bool empty() const { return _count == 0; }
    bool is_dense() const { return _dense; }

    bool allows_local(int64_t local, int64_t from, int64_t to) const {
        if (empty() || !_valid_bounds || from != _from || to != _to || local < 0 || local > to - from) {
            return false;
        }
        if (_dense) {
            const uint64_t offset = static_cast<uint64_t>(local);
            return (_bits[static_cast<size_t>(offset >> 6)] & (1ULL << (offset & 63ULL))) != 0;
        }
        const int64_t global = from + local;
        auto next = std::upper_bound(_ranges.begin(), _ranges.end(), global,
                                     [](int64_t id, const auto& range) { return id < range.first; });
        return next != _ranges.begin() && global <= std::prev(next)->second;
    }

private:
    int64_t _from = 0;
    int64_t _to = -1;
    bool _valid_bounds = false;
    uint64_t _segment_rows = 0;
    bool _dense = false;
    uint64_t _count = 0;
    int64_t _last_id = -1;
    std::vector<uint64_t, PaimonQueryAllocator<uint64_t>> _bits;
    std::vector<std::pair<int64_t, int64_t>, PaimonQueryAllocator<std::pair<int64_t, int64_t>>> _ranges;
};

struct ParsedAnnMetadata {
    bool is_diskann = false;
    int32_t dimension = 0;
};

// Preserve original metadata bytes. These checks bound the public SDK parser and
// reject provider configurations outside the initial unfiltered ANN contract.
inline StatusOr<ParsedAnnMetadata> parse_and_validate_ann_metadata(std::string_view bytes,
                                                                   const TPaimonGlobalIndexVectorQuery& vector) {
    if (bytes.empty() || bytes.size() > 64 * 1024) {
        return Status::InvalidArgument("Invalid Paimon ANN metadata size");
    }
    if (!vector.__isset.query_vector_f32_le || vector.query_vector_f32_le.empty() ||
        (vector.query_vector_f32_le.size() % sizeof(float)) != 0) {
        return Status::InvalidArgument("Invalid Paimon ANN query vector byte length");
    }
    const size_t query_dim = vector.query_vector_f32_le.size() / sizeof(float);
    rapidjson::Document metadata;
    if (metadata.Parse(bytes.data(), bytes.size()).HasParseError() || !metadata.IsObject()) {
        return Status::InvalidArgument("Invalid Paimon ANN metadata JSON");
    }
    std::set<std::string_view> keys;
    for (const auto& member : metadata.GetObject()) {
        std::string_view key(member.name.GetString(), member.name.GetStringLength());
        if (!member.value.IsString() || !keys.insert(key).second || key.starts_with("extension.build.tag.") ||
            key == "extension.search_with_tag") {
            return Status::InvalidArgument("Unsupported Paimon ANN metadata options");
        }
    }
    const std::string_view metric_name = lumina_metric_name(vector.metric_type);
    const bool is_bruteforce = ann_string(metadata, "index.type", "bruteforce");
    const bool is_diskann = ann_string(metadata, "index.type", "diskann");
    if (metric_name.empty() || !ann_string(metadata, "index.dimension", std::to_string(query_dim)) ||
        !(is_bruteforce || is_diskann) || !ann_string(metadata, "distance.metric", metric_name) ||
        !ann_string(metadata, "encoding.type", "rawf32")) {
        return Status::InvalidArgument("Paimon ANN metadata does not match the vector request");
    }
    return ParsedAnnMetadata{.is_diskann = is_diskann, .dimension = static_cast<int32_t>(query_dim)};
}

inline StatusOr<std::string> serialize_ann_result(const std::shared_ptr<paimon::ScoredGlobalIndexResult>& result,
                                                  int32_t k, int64_t from, int64_t to, bool inner_product,
                                                  int64_t byte_limit, const std::function<Status()>& check,
                                                  const AnnCandidateRanges* membership = nullptr) {
    if (result == nullptr) return Status::InternalError("Paimon ANN returned a null scored result");
    if (k <= 0 || from < 0 || to < from || to == std::numeric_limits<int64_t>::max() || 4 + 12LL * k > byte_limit) {
        return Status::InvalidArgument("Invalid Paimon ANN result bounds");
    }
    auto iterator = result->CreateScoredIterator();
    if (!iterator.ok()) return Status::InternalError(iterator.status().ToString());
    if (iterator.value() == nullptr) return Status::InternalError("Paimon ANN returned a null scored iterator");
    // The FE selects the global Top-K by score and row ID, regardless of the order within each shard.
    const uint64_t limit = std::min<int64_t>(k, to - from + 1);
    const auto expected = membership == nullptr ? limit : std::min(limit, membership->count());
    std::string bytes(sizeof(uint32_t), '\0');
    bytes.reserve(4 + 12 * expected);
    std::set<int64_t> ids;
    while (iterator.value()->HasNext()) {
        RETURN_IF_ERROR(check());
        auto [local, score] = iterator.value()->NextWithScore();
        if (ids.size() >= limit || local < 0 || local > to - from || !std::isfinite(score) ||
            !ids.insert(local).second) {
            return Status::InternalError("Invalid Paimon ANN scored row");
        }
        if (membership != nullptr && !membership->allows_local(local, from, to)) {
            return Status::InternalError("ANN provider returned a row outside the scalar candidates");
        }
        put_fixed64_le(&bytes, from + local);
        put_fixed32_le(&bytes, std::bit_cast<uint32_t>(inner_product ? -score : score));
    }
    RETURN_IF_ERROR(check());
    // A filtered graph search can succeed with too few hits. The final Top-N cannot recover missing candidates.
    if (membership != nullptr && ids.size() < expected) {
        return Status::NotSupported(fmt::format("Filtered Paimon ANN returned {} hits, expected {} (k={}, eligible={})",
                                                ids.size(), expected, limit, membership->count()));
    }
    encode_fixed32_le(reinterpret_cast<uint8_t*>(bytes.data()), static_cast<uint32_t>(ids.size()));
    return bytes;
}

} // namespace starrocks::paimon_global_index
