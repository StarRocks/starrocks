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

#include <fmt/format.h>
#include <paimon/global_index/bitmap_global_index_result.h>
#include <paimon/global_index/bitmap_scored_global_index_result.h>
#include <paimon/global_index/global_indexer.h>
#include <paimon/global_index/global_indexer_factory.h>
#include <paimon/global_index/io/global_index_file_reader.h>
#include <paimon/predicate/vector_search.h>
#include <paimon/utils/range.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <functional>
#include <limits>
#include <map>
#include <mutex>
#include <set>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include "base/utility/defer_op.h"
#include "column/chunk.h"
#include "column/column_helper.h"
#include "connector/hive/paimon/paimon_global_index_ann.h"
#include "connector/hive/paimon/paimon_global_index_evaluator.h"
#include "connector/hive/paimon/paimon_global_index_reader.h"
#include "connector/hive/paimon/tracked_paimon_memory_pool.h"
#include "runtime/runtime_state.h"
#include "types/datum.h"

namespace starrocks {
namespace {

using paimon_global_index::arrow_key_format;
using paimon_global_index::SegmentedIndexReader;
using paimon_global_index::valid_btree_metadata;

constexpr int32_t kProtocolVersion = 6;
constexpr size_t kMaxRequestBytes = 64 * 1024;
// Match the FE's cumulative UTF-8 budget for table paths and column names.
constexpr size_t kMaxRequestNameBytes = 96 * 1024;
constexpr size_t kMaxTaskPayloadBytes = 1024 * 1024;
constexpr std::string_view kIndexResultColumn = "index_result";

Status paimon_error(std::string_view operation, const paimon::Status& status) {
    return Status::InternalError(fmt::format("Paimon Global Index {} failed: {}", operation, status.ToString()));
}

Status check_query_state(RuntimeState* runtime_state) {
    RETURN_IF_CANCELLED(runtime_state);
    RETURN_IF_ERROR(runtime_state->check_query_state("Paimon Global Index scan"));
    return runtime_state->check_mem_limit("Paimon Global Index scan");
}

bool is_ann_request(const TPaimonGlobalIndexRequest& request) {
    return request.kind == TPaimonGlobalIndexRequestKind::ANN;
}

int64_t estimate_ann_required_mem_bytes(bool is_diskann, const TPaimonGlobalIndexFile& file, int32_t dim, int32_t k) {
    if (!is_diskann) {
        return std::max<int64_t>(1, file.file_size);
    }
    const int64_t segment_rows = std::max<int64_t>(1, file.row_range_to - file.row_range_from + 1);
    const int64_t list_size = paimon_global_index::ann_diskann_search_list_size(k, segment_rows);
    const int64_t per_candidate_bytes =
            static_cast<int64_t>(std::max<int32_t>(1, dim)) * static_cast<int64_t>(sizeof(float)) + 64;
    const int64_t working_set = list_size * per_candidate_bytes;
    return std::max<int64_t>(1, std::min<int64_t>(file.file_size, working_set));
}

Status check_ann_mem_headroom(RuntimeState* runtime_state, bool is_diskann, const TPaimonGlobalIndexFile& file,
                              int32_t dim, int32_t k) {
    RETURN_IF_ERROR(check_query_state(runtime_state));
    const int64_t required_bytes = estimate_ann_required_mem_bytes(is_diskann, file, dim, k);
    const auto query_tracker = runtime_state->query_mem_tracker_ptr();
    MemTracker* start = runtime_state->instance_mem_tracker() != nullptr ? runtime_state->instance_mem_tracker()
                                                                         : query_tracker.get();
    if (start == nullptr) {
        return Status::OK();
    }
    MemTracker* exceeded = start->try_consume(required_bytes);
    if (exceeded != nullptr) {
        const int64_t used = std::max<int64_t>(0, exceeded->consumption());
        return Status::MemoryLimitExceeded(fmt::format(
                "Paimon Lumina {} index requires {} bytes, exceeding memory tracker '{}' limit ({} / {} "
                "bytes)",
                is_diskann ? "diskann" : "bruteforce", required_bytes, exceeded->label(), used, exceeded->limit()));
    }
    start->release(required_bytes);
    return Status::OK();
}

struct AnnPreFilterCancelState {
    std::atomic<bool> stopped{false};
    std::atomic<uint32_t> calls{0};
    std::mutex mutex;
    Status status;
};

int64_t monotonic_nanos() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch())
            .count();
}

void update_paimon_io_profile(RuntimeProfile* profile, const PaimonFileSystemStats::Snapshot& stats) {
    constexpr const char* kSection = "PaimonGlobalIndexFileSystem";
    ADD_COUNTER(profile, kSection, TUnit::NONE);
    auto update = [&](const char* name, TUnit::type unit, int64_t value) {
        auto* counter = ADD_CHILD_COUNTER(profile, name, unit, kSection);
        COUNTER_UPDATE(counter, value);
    };
    update("AppIOCount", TUnit::UNIT, stats.app_io_count());
    update("AppIOBytes", TUnit::BYTES, stats.app_io_bytes());
    update("AppIOTime", TUnit::TIME_NS, stats.app_io_ns());
    update("FileSystemIOCount", TUnit::UNIT, stats.fs_io_count);
    update("FileSystemIOBytes", TUnit::BYTES, stats.fs_io_bytes);
    update("FileSystemIOTime", TUnit::TIME_NS, stats.fs_io_ns);
    update("DataCacheReadCount", TUnit::UNIT, stats.datacache.read_block_cache_count);
    update("DataCacheReadBytes", TUnit::BYTES, stats.datacache.read_block_cache_bytes);
    update("DataCacheMemReadBytes", TUnit::BYTES, stats.datacache.read_mem_cache_bytes);
    update("DataCacheDiskReadBytes", TUnit::BYTES, stats.datacache.read_disk_cache_bytes);
    update("DataCacheWriteBytes", TUnit::BYTES, stats.datacache.write_block_cache_bytes);
    update("DataCacheReadTime", TUnit::TIME_NS, stats.datacache.read_block_cache_ns);
    update("DataCacheWriteTime", TUnit::TIME_NS, stats.datacache.write_block_cache_ns);
}

// A range-local adapter. Only files selected by FE can be opened; it never
// discovers a snapshot, schema or manifest through the SDK.
class IndexFileReader final : public paimon::GlobalIndexFileReader {
public:
    using Open = std::function<paimon::Result<std::unique_ptr<paimon::InputStream>>(const std::string&)>;
    explicit IndexFileReader(Open open) : _open(std::move(open)) {}
    paimon::Result<std::unique_ptr<paimon::InputStream>> GetInputStream(const std::string& path) const override {
        return _open(path);
    }

private:
    Open _open;
};

} // namespace

// Stream callbacks may retain this lease, but never the scanner or RuntimeState.
// File opens hold the lease until Open returns, so finishing an operation also
// waits for in-flight opens before the range's ObjectPool can release its FS.
// Already opened streams own their files and cancel late reads through check().
struct PaimonGlobalIndexOperation {
    void start(RuntimeState* state) {
        std::lock_guard lock(mutex);
        runtime_state = state;
    }
    void finish() {
        std::lock_guard lock(mutex);
        runtime_state = nullptr;
    }
    Status check_status() {
        std::lock_guard lock(mutex);
        if (runtime_state == nullptr) return Status::Cancelled("Paimon Global Index operation has finished");
        return check_query_state(runtime_state);
    }
    paimon::Status check() {
        auto status = check_status();
        return status.ok() ? paimon::Status::OK() : paimon::Status::Cancelled(status.to_string());
    }
    template <class Open>
    paimon::Result<std::unique_ptr<paimon::InputStream>> open(Open&& open_file) {
        std::lock_guard lock(mutex);
        if (runtime_state == nullptr) return paimon::Status::Cancelled("Paimon Global Index operation has finished");
        return open_file();
    }
    // Open invokes the adapter's query-state callback on the same thread.
    std::recursive_mutex mutex;
    RuntimeState* runtime_state = nullptr;
};

PaimonGlobalIndexScanner::PaimonGlobalIndexScanner() = default;
PaimonGlobalIndexScanner::~PaimonGlobalIndexScanner() = default;

Status PaimonGlobalIndexScanner::do_init(RuntimeState*, const HdfsScannerContext&) {
    _emitted = false;
    return Status::OK();
}

Status PaimonGlobalIndexScanner::do_open(RuntimeState* runtime_state) {
    const int64_t start_ns = monotonic_nanos();
    DeferOp record_time([&] { _open_ns += monotonic_nanos() - start_ns; });
    RETURN_IF_ERROR(check_query_state(runtime_state));
    RETURN_IF_ERROR(_parse_request());
    if (_scanner_ctx->fs == nullptr) return Status::InternalError("Paimon Global Index scanner has no file system");
    const auto tracker = runtime_state->query_mem_tracker_ptr();
    SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(tracker.get());
    _operation =
            std::allocate_shared<PaimonGlobalIndexOperation>(PaimonQueryAllocator<PaimonGlobalIndexOperation>(tracker));
    _operation->start(runtime_state);
    DeferOp finish([&] { _operation->finish(); });
    _memory_pool = std::allocate_shared<TrackedPaimonMemoryPool>(PaimonQueryAllocator<TrackedPaimonMemoryPool>(tracker),
                                                                 tracker.get());
    _paimon_file_system = std::allocate_shared<PaimonFileSystem>(
            PaimonQueryAllocator<PaimonFileSystem>(tracker), _scanner_ctx->fs, _scanner_ctx->datacache_options,
            [operation = _operation] { return operation->check(); }, tracker);
    const auto& scan_range = _scanner_ctx->scan_range->paimon_global_index_scan_range;
    const auto& request = *_request;
    const bool ann = is_ann_request(request);
    if (ann && !request.__isset.predicate_json) {
        return _open_vector_reader(runtime_state);
    }
    auto file_reader = std::allocate_shared<IndexFileReader>(
            PaimonQueryAllocator<IndexFileReader>(tracker),
            [operation = _operation, fs = _paimon_file_system](const std::string& path) {
                return operation->open([&] { return fs->Open(path); });
            });
    const auto& files = scan_range.index_files;
    using Group = std::tuple<int32_t, int64_t, int64_t>;
    std::map<Group, std::vector<paimon::GlobalIndexIOMeta>> groups;
    for (size_t i = ann ? 1 : 0; i < files.size(); ++i) {
        const auto& file = files[i];
        auto metadata = std::allocate_shared<paimon::Bytes>(PaimonQueryAllocator<paimon::Bytes>(tracker), file.metadata,
                                                            _memory_pool.get());
        groups[{file.field_id, file.row_range_from, file.row_range_to}].emplace_back(file.path, file.file_size,
                                                                                     /*row_count=*/-1, metadata);
    }
    for (const auto& [column_name, binding] : request.indexes) {
        const int32_t field_id = binding.field_id;
        auto composite =
                std::allocate_shared<SegmentedIndexReader>(PaimonQueryAllocator<SegmentedIndexReader>(tracker));
        auto indexer = paimon::GlobalIndexerFactory::Get("btree", {});
        if (!indexer.ok()) return paimon_error("indexer creation", indexer.status());
        if (indexer.value() == nullptr) return Status::NotSupported("Paimon BTree indexer is unavailable");
        for (const auto& [group, metas] : groups) {
            const auto [group_field_id, first_row, last_row] = group;
            if (group_field_id != field_id) continue;
            RETURN_IF_ERROR(check_query_state(runtime_state));
            auto reader = paimon_global_index::create_segment_reader(*indexer.value(), column_name, binding.field_type,
                                                                     file_reader, metas, last_row - first_row + 1,
                                                                     _memory_pool);
            if (!reader.ok()) return paimon_error("file reader creation", reader.status());
            if (reader.value() == nullptr) return Status::InternalError("Paimon BTree file reader is unavailable");
            composite->add(std::move(reader).value(), first_row);
        }
        _readers.emplace(field_id, std::move(composite));
    }
    return check_query_state(runtime_state);
}

Status PaimonGlobalIndexScanner::_open_vector_reader(RuntimeState* runtime_state) {
    const auto& scan_range = _scanner_ctx->scan_range->paimon_global_index_scan_range;
    const auto& request = *_request;
    const auto& file = scan_range.index_files[0];
    const auto& vector = request.vector;
    RETURN_IF_ERROR(check_ann_mem_headroom(runtime_state, _ann_is_diskann, file,
                                           static_cast<int32_t>(_decoded_query_vector.size()), vector.k));
    const auto tracker = runtime_state->query_mem_tracker_ptr();
    auto file_reader = std::allocate_shared<IndexFileReader>(
            PaimonQueryAllocator<IndexFileReader>(tracker),
            [operation = _operation, fs = _paimon_file_system](const std::string& path) {
                return operation->open([&] { return fs->Open(path); });
            });
    auto metadata = std::allocate_shared<paimon::Bytes>(PaimonQueryAllocator<paimon::Bytes>(tracker), file.metadata,
                                                        _memory_pool.get());
    std::map<std::string, std::string> options = {
            {"lumina.distance.metric", std::string(paimon_global_index::lumina_metric_name(vector.metric_type))},
            {"lumina.encoding.type", "rawf32"}};
    auto indexer = paimon::GlobalIndexerFactory::Get("lumina", options);
    if (!indexer.ok()) return paimon_error("Lumina indexer creation", indexer.status());
    if (indexer.value() == nullptr) return Status::NotSupported("Paimon Lumina indexer is unavailable");
    const int64_t segment_rows = file.row_range_to - file.row_range_from + 1;
    auto reader = paimon_global_index::create_segment_reader(
            *indexer.value(), vector.field_name, "array<float>", file_reader,
            {paimon::GlobalIndexIOMeta(file.path, file.file_size, segment_rows, metadata)}, segment_rows, _memory_pool);
    if (!reader.ok()) return paimon_error("Lumina file reader creation", reader.status());
    if (reader.value() == nullptr) return Status::InternalError("Paimon Lumina file reader is unavailable");
    _readers.emplace(file.field_id, std::move(reader).value());
    return check_query_state(runtime_state);
}

Status PaimonGlobalIndexScanner::do_get_next(RuntimeState* runtime_state, ChunkPtr* chunk) {
    if (_emitted) {
        return Status::EndOfFile("Paimon Global Index shard is exhausted");
    }

    RETURN_IF_ERROR(check_query_state(runtime_state));
    SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(runtime_state->query_mem_tracker_ptr().get());
    _operation->start(runtime_state);
    DeferOp finish_operation([&] { _operation->finish(); });

    const auto& range = _scanner_ctx->scan_range->paimon_global_index_scan_range;
    if (_request == nullptr) {
        return Status::InvalidArgument("Missing Paimon Global Index node request");
    }
    const auto& request = *_request;
    if (is_ann_request(request)) {
        const int64_t evaluate_start_ns = monotonic_nanos();
        auto evaluated = _evaluate_vector(runtime_state);
        _evaluate_ns = monotonic_nanos() - evaluate_start_ns;
        ASSIGN_OR_RETURN(auto result, std::move(evaluated));
        const int64_t serialize_start_ns = monotonic_nanos();
        auto serialized = paimon_global_index::serialize_ann_result(
                result, request.vector.k, range.range_from, range.range_to,
                request.vector.metric_type == TPaimonVectorMetricType::INNER_PRODUCT, request.result_bytes_limit,
                [&] { return check_query_state(runtime_state); });
        _serialize_ns = monotonic_nanos() - serialize_start_ns;
        ASSIGN_OR_RETURN(auto bytes, std::move(serialized));
        _serialized_bytes = bytes.size();
        return _emit_result(Slice(bytes.data(), bytes.size()), chunk);
    }

    const int64_t evaluate_start_ns = monotonic_nanos();
    auto evaluated = _evaluate(runtime_state);
    _evaluate_ns = monotonic_nanos() - evaluate_start_ns;
    RETURN_IF_ERROR(check_query_state(runtime_state));
    ASSIGN_OR_RETURN(std::shared_ptr<paimon::GlobalIndexResult> result, std::move(evaluated));

    // Serialize materializes the lazy bitmap. The file-system callback stops subsequent I/O;
    // SDK CPU-only traversal remains cooperative only at these serialization boundaries.
    const int64_t serialize_start_ns = monotonic_nanos();
    auto serialized = paimon::GlobalIndexResult::Serialize(result, _memory_pool);
    _serialize_ns = monotonic_nanos() - serialize_start_ns;
    RETURN_IF_ERROR(check_query_state(runtime_state));
    if (!serialized.ok()) {
        return paimon_error("result serialization", serialized.status());
    }
    auto bytes = std::move(serialized).value();
    _serialized_bytes = static_cast<int64_t>(bytes->size());
    if (!request.__isset.result_bytes_limit || request.result_bytes_limit <= 0 ||
        _serialized_bytes > std::min<int64_t>(1024 * 1024, request.result_bytes_limit)) {
        return Status::MemoryLimitExceeded("Paimon Global Index result exceeds the FE collection budget");
    }

    return _emit_result(Slice(bytes->data(), bytes->size()), chunk);
}

Status PaimonGlobalIndexScanner::_emit_result(Slice bytes, ChunkPtr* chunk) {
    for (const SlotDescriptor* slot : _scanner_ctx->materialize_slots) {
        MutableColumnPtr column = ColumnHelper::create_column(slot->type(), true);
        if (slot->col_name() == "shard_id") {
            column->append_datum(
                    Datum(static_cast<int64_t>(_scanner_ctx->scan_range->paimon_global_index_scan_range.shard_id)));
        } else if (slot->col_name() == kIndexResultColumn) {
            column->append_datum(Datum(bytes));
        } else {
            column->append_default();
        }
        (*chunk)->append_or_update_column(std::move(column), slot->id());
    }
    (*chunk)->set_num_rows(1);
    _emitted = true;
    return Status::OK();
}

void PaimonGlobalIndexScanner::do_close(RuntimeState*) noexcept {
    if (_operation != nullptr) _operation->finish();
    _readers.clear();
    _decoded_query_vector.clear();
    if (_paimon_file_system != nullptr) _io_stats = _paimon_file_system->get_stats();
    _paimon_file_system.reset();
    _memory_pool.reset();
    _operation.reset();
    _request = nullptr;
    _legacy_request.reset();
}

void PaimonGlobalIndexScanner::do_update_counter(HdfsScannerProfile* profile) {
    if (profile->runtime_profile == nullptr) {
        return;
    }
    constexpr const char* kSection = "PaimonGlobalIndex";
    ADD_COUNTER(profile->runtime_profile, kSection, TUnit::NONE);
    auto update = [&](const char* name, TUnit::type unit, int64_t value) {
        auto* counter = ADD_CHILD_COUNTER(profile->runtime_profile, name, unit, kSection);
        COUNTER_UPDATE(counter, value);
    };
    update("OpenTime", TUnit::TIME_NS, _open_ns);
    update("EvaluateTime", TUnit::TIME_NS, _evaluate_ns);
    update("SerializeTime", TUnit::TIME_NS, _serialize_ns);
    update("SerializedBytes", TUnit::BYTES, _serialized_bytes);

    update_paimon_io_profile(profile->runtime_profile,
                             _paimon_file_system != nullptr ? _paimon_file_system->get_stats() : _io_stats);
}

int64_t PaimonGlobalIndexScanner::estimated_mem_usage() const {
    return _memory_pool == nullptr ? 0 : static_cast<int64_t>(_memory_pool->MaxMemoryUsage());
}

// v5 FEs send a scalar request on each shard. Normalize only the envelope and bindings;
// the predicate stays in the scanner's document and shares the v6 scalar evaluator.
static Status decode_legacy_request(const TPaimonGlobalIndexScanRange& range, TPaimonGlobalIndexRequest* request,
                                    rapidjson::Document* predicate) {
    if (!range.__isset.deprecated_protocol_version || range.deprecated_protocol_version != 5 ||
        !range.__isset.deprecated_query_json || range.deprecated_query_json.size() > kMaxRequestBytes ||
        !range.__isset.deprecated_table_path || !range.__isset.deprecated_snapshot_id) {
        return Status::InvalidArgument("Missing or unsupported Paimon Global Index v5 request");
    }

    rapidjson::Document doc;
    const auto& json = range.deprecated_query_json;
    if (doc.Parse<rapidjson::kParseIterativeFlag>(json.data(), json.size()).HasParseError() || !doc.IsObject()) {
        return Status::InvalidArgument("Invalid Paimon Global Index v5 JSON");
    }
    auto matches = [](const rapidjson::Value& value, std::string_view expected) {
        return value.IsString() && std::string_view(value.GetString(), value.GetStringLength()) == expected;
    };
    if (!doc.HasMember("version") || !doc["version"].IsInt() || doc["version"].GetInt() != 5 ||
        !doc.HasMember("snapshotId") || !doc["snapshotId"].IsInt64() ||
        doc["snapshotId"].GetInt64() != range.deprecated_snapshot_id || !doc.HasMember("tablePath") ||
        !matches(doc["tablePath"], range.deprecated_table_path) || !doc.HasMember("branch") ||
        !matches(doc["branch"], "main") || !doc.HasMember("schemaId") || !doc["schemaId"].IsInt64() ||
        !doc.HasMember("schemaTimeMillis") || !doc["schemaTimeMillis"].IsInt64() ||
        !doc.HasMember("resultBytesLimit") || !doc["resultBytesLimit"].IsInt64() || !doc.HasMember("predicate") ||
        !doc["predicate"].IsObject() || !doc.HasMember("indexes") || !doc["indexes"].IsObject()) {
        return Status::InvalidArgument("Inconsistent Paimon Global Index v5 request");
    }

    std::map<int32_t, std::string> types;
    for (const auto& file : range.index_files) {
        if (!file.__isset.field_id || !file.__isset.deprecated_field_type ||
            arrow_key_format(file.deprecated_field_type) == nullptr) {
            return Status::InvalidArgument("Invalid Paimon Global Index v5 key type");
        }
        auto [it, inserted] = types.emplace(file.field_id, file.deprecated_field_type);
        if (!inserted && it->second != file.deprecated_field_type) {
            return Status::InvalidArgument("Conflicting Paimon Global Index v5 key types");
        }
    }

    std::map<std::string, TPaimonGlobalIndexFieldBinding> indexes;
    for (const auto& member : doc["indexes"].GetObject()) {
        const auto& value = member.value;
        if (!value.IsObject() || !value.HasMember("provider") || !matches(value["provider"], "btree") ||
            !value.HasMember("fieldId") || !value["fieldId"].IsInt()) {
            return Status::InvalidArgument("Invalid Paimon Global Index v5 field binding");
        }
        int32_t id = value["fieldId"].GetInt();
        auto type = types.find(id);
        auto [it, inserted] = indexes.try_emplace(std::string(member.name.GetString(), member.name.GetStringLength()));
        if (!inserted || type == types.end()) {
            return Status::InvalidArgument("Duplicate or unbound Paimon Global Index v5 field");
        }
        it->second.__set_field_id(id);
        it->second.__set_field_type(type->second);
    }
    request->__set_version(kProtocolVersion);
    request->__set_kind(TPaimonGlobalIndexRequestKind::SCALAR);
    request->__set_snapshot_id(range.deprecated_snapshot_id);
    request->__set_table_path(range.deprecated_table_path);
    request->__set_schema_id(doc["schemaId"].GetInt64());
    request->__set_schema_time_millis(doc["schemaTimeMillis"].GetInt64());
    request->__set_result_bytes_limit(doc["resultBytesLimit"].GetInt64());
    request->__set_indexes(indexes);
    // Move the predicate and its allocator together, without a JSON round trip.
    rapidjson::Value root;
    root.Swap(doc["predicate"]);
    static_cast<rapidjson::Value&>(doc).Swap(root);
    predicate->Swap(doc);
    return Status::OK();
}

Status PaimonGlobalIndexScanner::_parse_request() {
    const auto& range = _scanner_ctx->scan_range->paimon_global_index_scan_range;
    const auto* node_request = _scanner_ctx->table_specific.paimon_global_index_request;
    std::unique_ptr<TPaimonGlobalIndexRequest> legacy;
    if (node_request == nullptr) {
        legacy = std::make_unique<TPaimonGlobalIndexRequest>();
    }
    RETURN_IF_ERROR(
            _parse_request(range, node_request, &_predicate, &_ann_is_diskann, &_decoded_query_vector, legacy.get()));
    _legacy_request = std::move(legacy);
    _request = node_request != nullptr ? node_request : _legacy_request.get();
    return Status::OK();
}

Status PaimonGlobalIndexScanner::_parse_request(const TPaimonGlobalIndexScanRange& scan_range,
                                                const TPaimonGlobalIndexRequest* request_ptr,
                                                rapidjson::Document* predicate, bool* ann_is_diskann,
                                                std::vector<float>* decoded_query_vector,
                                                TPaimonGlobalIndexRequest* legacy_request) {
    if (ann_is_diskann != nullptr) *ann_is_diskann = false;
    if (decoded_query_vector != nullptr) decoded_query_vector->clear();
    if (!scan_range.__isset.shard_id || !scan_range.__isset.range_from || !scan_range.__isset.range_to ||
        !scan_range.__isset.index_files || scan_range.index_files.empty()) {
        return Status::InvalidArgument("Incomplete Paimon Global Index scan range");
    }
    // Paimon adds one to the inclusive upper bound when creating a bitmap.
    if (scan_range.shard_id < 0 || scan_range.range_from < 0 || scan_range.range_to < scan_range.range_from ||
        scan_range.range_to == std::numeric_limits<int64_t>::max()) {
        return Status::InvalidArgument(
                fmt::format("Invalid Paimon Global Index shard [{}, {}]", scan_range.range_from, scan_range.range_to));
    }
    if (scan_range.index_files.size() > 65536) {
        return Status::InvalidArgument("Oversized Paimon Global Index task");
    }
    // Never try the legacy decoder for a malformed node-level request.
    const bool legacy = request_ptr == nullptr;
    if (legacy) {
        if (legacy_request == nullptr) return Status::InvalidArgument("Missing Paimon Global Index node request");
        RETURN_IF_ERROR(decode_legacy_request(scan_range, legacy_request, predicate));
        request_ptr = legacy_request;
    }
    const auto& request = *request_ptr;
    if (!request.__isset.version || request.version != kProtocolVersion) {
        return Status::InvalidArgument(
                fmt::format("Unsupported Paimon Global Index protocol version {}", request.version));
    }
    if (!request.__isset.snapshot_id || request.snapshot_id < 0 || !request.__isset.schema_id ||
        request.schema_id < 0 || !request.__isset.schema_time_millis || request.schema_time_millis < 0 ||
        !request.__isset.table_path || request.table_path.empty() || request.table_path.size() > kMaxRequestNameBytes ||
        !request.__isset.kind) {
        return Status::InvalidArgument("Inconsistent Paimon Global Index request envelope");
    }
    if (!request.__isset.result_bytes_limit || request.result_bytes_limit <= 0 ||
        request.result_bytes_limit > 1024 * 1024) {
        return Status::InvalidArgument("Invalid Paimon Global Index result limit");
    }

    size_t remaining_name_bytes = kMaxRequestNameBytes - request.table_path.size();
    const bool ann = is_ann_request(request);
    if (!ann && (request.kind != TPaimonGlobalIndexRequestKind::SCALAR || request.__isset.vector)) {
        return Status::InvalidArgument("Invalid Paimon scalar Global Index request kind");
    }
    if (ann) {
        ASSIGN_OR_RETURN(auto decoded, paimon_global_index::validate_and_decode_ann_vector(request));
        if (request.vector.field_name.size() > remaining_name_bytes) {
            return Status::InvalidArgument("Oversized Paimon Global Index vector field name");
        }
        remaining_name_bytes -= request.vector.field_name.size();
        if (!request.__isset.predicate_json && scan_range.index_files.size() != 1) {
            return Status::InvalidArgument("Paimon unfiltered ANN requires one complete index file per shard");
        }
        const auto& file = scan_range.index_files[0];
        if (!file.__isset.field_id || !file.__isset.path || !file.__isset.file_size || !file.__isset.row_range_from ||
            !file.__isset.row_range_to || !file.__isset.metadata || file.field_id != request.vector.field_id ||
            file.path.empty() || file.path.size() > kMaxRequestBytes || file.file_size <= 0 ||
            file.row_range_from != scan_range.range_from || file.row_range_to != scan_range.range_to) {
            return Status::InvalidArgument("Invalid Paimon ANN file descriptor");
        }
        ASSIGN_OR_RETURN(auto parsed_meta,
                         paimon_global_index::parse_and_validate_ann_metadata(file.metadata, request.vector));
        if (ann_is_diskann != nullptr) *ann_is_diskann = parsed_meta.is_diskann;
        if (decoded_query_vector != nullptr) *decoded_query_vector = std::move(decoded);
        if (!request.__isset.predicate_json) {
            *predicate = rapidjson::Document();
            return Status::OK();
        }
    }

    if (!request.__isset.indexes || request.indexes.empty() || request.indexes.size() > 4096) {
        return Status::InvalidArgument("Invalid Paimon scalar Global Index request");
    }
    if (!legacy && (!request.__isset.predicate_json || request.predicate_json.size() > kMaxRequestBytes ||
                    predicate->Parse(request.predicate_json.data(), request.predicate_json.size()).HasParseError() ||
                    !predicate->IsObject())) {
        return Status::InvalidArgument("Invalid Paimon Global Index predicate JSON");
    }
    std::set<int32_t> bound_fields;
    for (const auto& [column_name, binding] : request.indexes) {
        if (column_name.empty() || column_name.size() > remaining_name_bytes || !binding.__isset.field_id ||
            binding.field_id < 0 || !binding.__isset.field_type || arrow_key_format(binding.field_type) == nullptr ||
            !bound_fields.insert(binding.field_id).second) {
            return Status::InvalidArgument("Invalid Paimon Global Index field binding");
        }
        remaining_name_bytes -= column_name.size();
        if (ann && binding.field_id == request.vector.field_id) {
            return Status::InvalidArgument("ANN vector and scalar fields must be distinct");
        }
    }
    size_t payload_bytes = 128 + (legacy ? scan_range.deprecated_query_json.size() : 0);
    std::set<int32_t> fields;
    const size_t scalar_start = ann ? 1 : 0;
    if (scalar_start != 0) {
        const auto& vector_file = scan_range.index_files[0];
        payload_bytes += vector_file.path.size() + vector_file.metadata.size() + 128;
    }
    for (size_t i = scalar_start; i < scan_range.index_files.size(); ++i) {
        const auto& file = scan_range.index_files[i];
        if (!file.__isset.field_id || !file.__isset.path || !file.__isset.file_size || !file.__isset.row_range_from ||
            !file.__isset.row_range_to || !file.__isset.metadata || file.field_id < 0 || file.path.empty() ||
            file.file_size <= 0 || file.row_range_from < 0 || file.row_range_to < file.row_range_from ||
            file.row_range_to == std::numeric_limits<int64_t>::max() || file.row_range_from > scan_range.range_to ||
            file.row_range_to < scan_range.range_from || !valid_btree_metadata(file.metadata) ||
            !bound_fields.contains(file.field_id)) {
            return Status::InvalidArgument("Invalid Paimon Global Index file descriptor");
        }
        payload_bytes += file.path.size() + file.metadata.size() + 128;
        if (legacy) payload_bytes += file.deprecated_field_type.size();
        if (payload_bytes > kMaxTaskPayloadBytes) {
            return Status::InvalidArgument("Oversized Paimon Global Index task");
        }
        fields.insert(file.field_id);
    }
    for (const auto& [column_name, binding] : request.indexes) {
        if (!fields.contains(binding.field_id)) {
            return Status::InvalidArgument("Missing Paimon Global Index files for a predicate column");
        }
    }
    return Status::OK();
}

StatusOr<std::shared_ptr<paimon::ScoredGlobalIndexResult>> PaimonGlobalIndexScanner::_evaluate_vector(
        RuntimeState* runtime_state) {
    RETURN_IF_ERROR(check_query_state(runtime_state));
    const auto& scan_range = _scanner_ctx->scan_range->paimon_global_index_scan_range;
    const auto& request = *_request;
    const auto& vector = request.vector;
    paimon::VectorSearch::PreFilter pre_filter;
    std::shared_ptr<const paimon_global_index::AnnCandidateRanges> membership;
    std::shared_ptr<AnnPreFilterCancelState> cancel_state;
    if (request.__isset.predicate_json) {
        ASSIGN_OR_RETURN(auto scalar, _evaluate(runtime_state, /*require_exact=*/true));
        const auto tracker = runtime_state->query_mem_tracker_ptr();
        auto candidates = std::allocate_shared<paimon_global_index::AnnCandidateRanges>(
                PaimonQueryAllocator<paimon_global_index::AnnCandidateRanges>(tracker), tracker, scan_range.range_from,
                scan_range.range_to);
        auto iterator = scalar->CreateIterator();
        if (!iterator.ok()) return paimon_error("ANN scalar candidate iteration", iterator.status());
        if (iterator.value() == nullptr) return Status::InternalError("Null ANN scalar candidate iterator");
        while (iterator.value()->HasNext()) {
            RETURN_IF_ERROR(check_query_state(runtime_state));
            const auto id = iterator.value()->Next();
            RETURN_IF_ERROR(candidates->add(id));
        }
        if (candidates->empty()) {
            return std::shared_ptr<paimon::ScoredGlobalIndexResult>(
                    std::allocate_shared<paimon::BitmapScoredGlobalIndexResult>(
                            PaimonQueryAllocator<paimon::BitmapScoredGlobalIndexResult>(tracker),
                            paimon::RoaringBitmap64(), std::vector<float>()));
        }
        membership = std::move(candidates);
        cancel_state =
                std::allocate_shared<AnnPreFilterCancelState>(PaimonQueryAllocator<AnnPreFilterCancelState>(tracker));
        pre_filter = [membership, cancel_state, operation = _operation, from = scan_range.range_from,
                      to = scan_range.range_to](int64_t local) -> bool {
            if (cancel_state->stopped.load(std::memory_order_relaxed)) {
                return false;
            }
            if (((cancel_state->calls.fetch_add(1, std::memory_order_relaxed) + 1U) & 0x3ffU) == 0U) {
                try {
                    auto status = operation->check_status();
                    if (!status.ok()) {
                        std::lock_guard lock(cancel_state->mutex);
                        if (cancel_state->status.ok()) {
                            cancel_state->status = std::move(status);
                        }
                        cancel_state->stopped.store(true, std::memory_order_release);
                        return false;
                    }
                } catch (...) {
                    cancel_state->stopped.store(true, std::memory_order_release);
                    return false;
                }
            }
            return membership->allows_local(local, from, to);
        };
    }
    auto found = _readers.find(vector.field_id);
    if (found == _readers.end()) {
        RETURN_IF_ERROR(_open_vector_reader(runtime_state));
        found = _readers.find(vector.field_id);
    }
    const auto& file = scan_range.index_files[0];
    RETURN_IF_ERROR(check_ann_mem_headroom(runtime_state, _ann_is_diskann, file,
                                           static_cast<int32_t>(_decoded_query_vector.size()), vector.k));
    const int64_t segment_rows = scan_range.range_to - scan_range.range_from + 1;
    const auto k = static_cast<int32_t>(std::min<int64_t>(vector.k, segment_rows));
    std::map<std::string, std::string> options = {{"lumina.search.parallel_number", "1"}};
    if (_ann_is_diskann) {
        options["lumina.diskann.search.list_size"] =
                std::to_string(paimon_global_index::ann_diskann_search_list_size(k, segment_rows));
    }
    using Distance = paimon::VectorSearch::DistanceType;
    const auto distance = vector.metric_type == TPaimonVectorMetricType::L2_DISTANCE
                                  ? Distance::EUCLIDEAN
                                  : vector.metric_type == TPaimonVectorMetricType::COSINE_SIMILARITY
                                            ? Distance::COSINE
                                            : Distance::INNER_PRODUCT;
    auto result = found->second->VisitVectorSearch(std::make_shared<paimon::VectorSearch>(
            vector.field_name, k, _decoded_query_vector, pre_filter, nullptr, distance, options));
    RETURN_IF_ERROR(check_query_state(runtime_state));
    if (cancel_state != nullptr && cancel_state->stopped.load(std::memory_order_acquire)) {
        std::lock_guard lock(cancel_state->mutex);
        return cancel_state->status.ok() ? Status::Cancelled("Paimon ANN search stopped") : cancel_state->status;
    }
    if (!result.ok()) return paimon_error("ANN vector search", result.status());
    if (membership != nullptr && result.value() != nullptr) {
        auto iterator = result.value()->CreateScoredIterator();
        if (!iterator.ok()) return paimon_error("ANN filtered result iteration", iterator.status());
        if (iterator.value() == nullptr) return Status::InternalError("Null filtered ANN scored iterator");
        int32_t count = 0;
        while (iterator.value()->HasNext()) {
            RETURN_IF_ERROR(check_query_state(runtime_state));
            if (++count > k || !membership->allows_local(iterator.value()->NextWithScore().first, scan_range.range_from,
                                                         scan_range.range_to)) {
                return Status::InternalError("ANN provider returned a row outside the scalar candidates");
            }
        }
        // A filtered graph search can succeed with too few hits. Reject the shard before its bitmap
        // discards candidates that the final Top-N cannot recover.
        const auto expected = std::min<uint64_t>(k, membership->count());
        if (static_cast<uint64_t>(count) < expected) {
            return Status::NotSupported(
                    fmt::format("Filtered Paimon ANN returned {} hits, expected {} (k={}, eligible={})", count,
                                expected, k, membership->count()));
        }
    }
    return std::move(result).value();
}

StatusOr<std::shared_ptr<paimon::GlobalIndexResult>> PaimonGlobalIndexScanner::_evaluate(RuntimeState* runtime_state,
                                                                                         bool require_exact) {
    RETURN_IF_ERROR(check_query_state(runtime_state));
    const auto& scan_range = _scanner_ctx->scan_range->paimon_global_index_scan_range;
    std::vector<paimon::Range> ranges = {paimon::Range(scan_range.range_from, scan_range.range_to)};
    const auto& indexes = _request->indexes;
    auto reader_getter = [&](std::string_view column_name) -> StatusOr<std::shared_ptr<paimon::GlobalIndexReader>> {
        auto it = indexes.find(std::string(column_name));
        if (it == indexes.end()) return Status::InvalidArgument("Missing Paimon Global Index column binding");
        auto reader = _readers.find(it->second.field_id);
        if (reader == _readers.end()) return Status::InvalidArgument("Missing Paimon Global Index file reader");
        RETURN_IF_ERROR(check_query_state(runtime_state));
        return reader->second;
    };
    auto type_getter = [&](std::string_view column_name) -> StatusOr<std::string> {
        auto it = indexes.find(std::string(column_name));
        if (it == indexes.end()) return Status::InvalidArgument("Missing Paimon Global Index column binding");
        return it->second.field_type;
    };
    PaimonGlobalIndexEvaluator evaluator(std::move(reader_getter), std::move(type_getter), require_exact);
    auto evaluated = evaluator.evaluate(_predicate);
    RETURN_IF_ERROR(check_query_state(runtime_state));
    ASSIGN_OR_RETURN(std::shared_ptr<paimon::GlobalIndexResult> result, std::move(evaluated));
    if (result == nullptr) {
        if (require_exact) {
            return Status::NotSupported(
                    "Paimon Global Index predicate could not be evaluated exactly for ANN prefiltering");
        }
        // Unpruned predicate (e.g., large BTree fallback scan skipped by paimon-cpp 0.4.0):
        // treat all rows in this shard as candidates rather than failing the distributed task.
        // In paimon_global_index_mode='auto', FE catches index collection budget overflows
        // (PaimonGlobalIndexCollectJob cardinality/byte limits) and falls back to an unindexed scan;
        // explicit 'distributed' mode stays bounded by FE's collection budget before BE evaluation.
        return paimon::BitmapGlobalIndexResult::FromRanges(ranges);
    }
    // Reader ranges prune index files, but may still return rows outside this shard.
    // Clip before serialization so intersected per-column file boundaries do not
    // duplicate candidate rows across distributed shards.
    auto clipped = result->And(paimon::BitmapGlobalIndexResult::FromRanges(ranges));
    if (!clipped.ok()) {
        return paimon_error("shard result clipping", clipped.status());
    }
    return std::move(clipped).value();
}

} // namespace starrocks
