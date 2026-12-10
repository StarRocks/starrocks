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
using paimon_global_index::valid_btree_metadata;
using paimon_global_index::SegmentedIndexReader;

constexpr int32_t kProtocolVersion = 5;
constexpr int32_t kAnnProtocolVersion = 6;
constexpr std::string_view kIndexResultColumn = "index_result";

Status paimon_error(std::string_view operation, const paimon::Status& status) {
    return Status::InternalError(fmt::format("Paimon Global Index {} failed: {}", operation, status.ToString()));
}

Status check_query_state(RuntimeState* runtime_state) {
    RETURN_IF_CANCELLED(runtime_state);
    RETURN_IF_ERROR(runtime_state->check_query_state("Paimon Global Index scan"));
    return runtime_state->check_mem_limit("Paimon Global Index scan");
}

Status check_ann_open_mem_headroom(RuntimeState* runtime_state, const TPaimonGlobalIndexFile& file) {
    RETURN_IF_ERROR(check_query_state(runtime_state));
    rapidjson::Document metadata;
    metadata.Parse(file.metadata.data(), file.metadata.size());
    const bool is_bruteforce = paimon_global_index::ann_string(metadata, "index.type", "bruteforce");
    const int64_t required_bytes = is_bruteforce ? file.file_size : 1;
    const auto query_tracker = runtime_state->query_mem_tracker_ptr();
    const MemTracker* start = runtime_state->instance_mem_tracker() != nullptr ? runtime_state->instance_mem_tracker()
                                                                               : query_tracker.get();
    for (const MemTracker* cur = start; cur != nullptr; cur = cur->parent()) {
        const int64_t limit = cur->limit();
        if (limit < 0) continue;
        const int64_t used = std::max<int64_t>(0, cur->consumption());
        if (used > limit || required_bytes > limit - used) {
            return Status::MemoryLimitExceeded(fmt::format(
                    "Paimon Lumina {} index open requires {} bytes, exceeding memory tracker '{}' limit ({} / {} "
                    "bytes)",
                    is_bruteforce ? "bruteforce" : "diskann", required_bytes, cur->label(), used, limit));
        }
    }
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
    const bool ann = _request["version"].GetInt() == kAnnProtocolVersion;
    if (ann && !paimon_global_index::ann_string(_request, "kind", "filtered_top_n")) {
        return _open_vector_reader(runtime_state);
    }
    if (ann && !_request.HasMember("predicate")) return check_query_state(runtime_state);
    auto file_reader = std::allocate_shared<IndexFileReader>(
            PaimonQueryAllocator<IndexFileReader>(tracker),
            [operation = _operation, fs = _paimon_file_system](const std::string& path) {
                return operation->open([&] { return fs->Open(path); });
            });
    const auto& files = _scanner_ctx->scan_range->paimon_global_index_scan_range.index_files;
    using Group = std::tuple<int32_t, int64_t, int64_t>;
    std::map<Group, std::vector<paimon::GlobalIndexIOMeta>> groups;
    for (size_t i = ann ? 1 : 0; i < files.size(); ++i) {
        const auto& file = files[i];
        auto [it, inserted] = _field_types.emplace(file.field_id, file.field_type);
        if (!inserted && it->second != file.field_type) {
            return Status::InvalidArgument("Inconsistent Paimon Global Index key types");
        }
        auto metadata = std::allocate_shared<paimon::Bytes>(PaimonQueryAllocator<paimon::Bytes>(tracker), file.metadata,
                                                            _memory_pool.get());
        groups[{file.field_id, file.row_range_from, file.row_range_to}].emplace_back(file.path, file.file_size,
                                                                                     /*row_count=*/-1, metadata);
    }
    for (const auto& member : _request["indexes"].GetObject()) {
        const int32_t field_id = member.value["fieldId"].GetInt();
        auto composite =
                std::allocate_shared<SegmentedIndexReader>(PaimonQueryAllocator<SegmentedIndexReader>(tracker));
        auto indexer = paimon::GlobalIndexerFactory::Get("btree", {});
        if (!indexer.ok()) return paimon_error("indexer creation", indexer.status());
        if (indexer.value() == nullptr) return Status::NotSupported("Paimon BTree indexer is unavailable");
        for (const auto& [group, metas] : groups) {
            const auto [group_field_id, first_row, last_row] = group;
            if (group_field_id != field_id) continue;
            RETURN_IF_ERROR(check_query_state(runtime_state));
            auto reader = paimon_global_index::create_segment_reader(*indexer.value(), member.name.GetString(),
                                                                     _field_types.at(field_id), file_reader, metas,
                                                                     last_row - first_row + 1, _memory_pool);
            if (!reader.ok()) return paimon_error("file reader creation", reader.status());
            if (reader.value() == nullptr) return Status::InternalError("Paimon BTree file reader is unavailable");
            composite->add(std::move(reader).value(), first_row);
        }
        _readers.emplace(field_id, std::move(composite));
    }
    return check_query_state(runtime_state);
}

Status PaimonGlobalIndexScanner::_open_vector_reader(RuntimeState* runtime_state) {
    const auto& file = _scanner_ctx->scan_range->paimon_global_index_scan_range.index_files[0];
    RETURN_IF_ERROR(check_ann_open_mem_headroom(runtime_state, file));
    const auto tracker = runtime_state->query_mem_tracker_ptr();
    auto file_reader = std::allocate_shared<IndexFileReader>(
            PaimonQueryAllocator<IndexFileReader>(tracker),
            [operation = _operation, fs = _paimon_file_system](const std::string& path) {
                return operation->open([&] { return fs->Open(path); });
            });
    const auto& vector = _request["vector"];
    auto metadata = std::allocate_shared<paimon::Bytes>(PaimonQueryAllocator<paimon::Bytes>(tracker), file.metadata,
                                                        _memory_pool.get());
    std::map<std::string, std::string> options = {{"lumina.distance.metric", vector["metric"].GetString()},
                                                  {"lumina.encoding.type", "rawf32"}};
    auto indexer = paimon::GlobalIndexerFactory::Get("lumina", options);
    if (!indexer.ok()) return paimon_error("Lumina indexer creation", indexer.status());
    if (indexer.value() == nullptr) return Status::NotSupported("Paimon Lumina indexer is unavailable");
    const int64_t segment_rows = file.row_range_to - file.row_range_from + 1;
    auto reader = paimon_global_index::create_segment_reader(
            *indexer.value(), vector["fieldName"].GetString(), "array<float>", file_reader,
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

    if (_request["version"].GetInt() == kAnnProtocolVersion) {
        const int64_t evaluate_start_ns = monotonic_nanos();
        auto evaluated = _evaluate_vector(runtime_state);
        _evaluate_ns = monotonic_nanos() - evaluate_start_ns;
        ASSIGN_OR_RETURN(auto result, std::move(evaluated));
        const int64_t serialize_start_ns = monotonic_nanos();
        const auto& range = _scanner_ctx->scan_range->paimon_global_index_scan_range;
        auto serialized = paimon_global_index::serialize_ann_result(
                result, _request["vector"]["k"].GetInt(), range.range_from, range.range_to,
                paimon_global_index::ann_string(_request["vector"], "metric", "inner_product"),
                _request["resultBytesLimit"].GetInt64(), [&] { return check_query_state(runtime_state); });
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
    if (!_request.HasMember("resultBytesLimit") || !_request["resultBytesLimit"].IsInt64() ||
        _request["resultBytesLimit"].GetInt64() <= 0 ||
        _serialized_bytes > std::min<int64_t>(1024 * 1024, _request["resultBytesLimit"].GetInt64())) {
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
    if (_paimon_file_system != nullptr) _io_stats = _paimon_file_system->get_stats();
    _paimon_file_system.reset();
    _memory_pool.reset();
    _operation.reset();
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

Status PaimonGlobalIndexScanner::_parse_request() {
    const auto& scan_range = _scanner_ctx->scan_range->paimon_global_index_scan_range;
    return _parse_request(scan_range, &_request);
}

Status PaimonGlobalIndexScanner::_parse_request(const TPaimonGlobalIndexScanRange& scan_range,
                                                rapidjson::Document* request) {
    if (!scan_range.__isset.protocol_version || !scan_range.__isset.shard_id || !scan_range.__isset.range_from ||
        !scan_range.__isset.range_to || !scan_range.__isset.query_json || !scan_range.__isset.table_path ||
        !scan_range.__isset.snapshot_id || !scan_range.__isset.index_files || scan_range.index_files.empty()) {
        return Status::InvalidArgument("Incomplete Paimon Global Index scan range");
    }
    if (scan_range.protocol_version != kProtocolVersion && scan_range.protocol_version != kAnnProtocolVersion) {
        return Status::InvalidArgument(
                fmt::format("Unsupported Paimon Global Index protocol version {}", scan_range.protocol_version));
    }
    // Paimon adds one to the inclusive upper bound when creating a bitmap.
    if (scan_range.shard_id < 0 || scan_range.snapshot_id < 0 || scan_range.table_path.empty() ||
        scan_range.range_from < 0 || scan_range.range_to < scan_range.range_from ||
        scan_range.range_to == std::numeric_limits<int64_t>::max()) {
        return Status::InvalidArgument(
                fmt::format("Invalid Paimon Global Index shard [{}, {}]", scan_range.range_from, scan_range.range_to));
    }
    if (scan_range.query_json.size() > 64 * 1024 || scan_range.index_files.size() > 65536) {
        return Status::InvalidArgument("Oversized Paimon Global Index task");
    }
    if (request->Parse(scan_range.query_json.data(), scan_range.query_json.size()).HasParseError() ||
        !request->IsObject()) {
        return Status::InvalidArgument("Invalid Paimon Global Index request JSON");
    }
    if (!request->HasMember("version") || !(*request)["version"].IsInt() ||
        (*request)["version"].GetInt() != scan_range.protocol_version || !request->HasMember("snapshotId") ||
        !(*request)["snapshotId"].IsInt64() || (*request)["snapshotId"].GetInt64() != scan_range.snapshot_id ||
        !request->HasMember("schemaId") || !(*request)["schemaId"].IsInt64() || (*request)["schemaId"].GetInt64() < 0 ||
        !request->HasMember("schemaTimeMillis") || !(*request)["schemaTimeMillis"].IsInt64() ||
        (*request)["schemaTimeMillis"].GetInt64() < 0 || !request->HasMember("tablePath") ||
        !(*request)["tablePath"].IsString() ||
        std::string_view((*request)["tablePath"].GetString()) != scan_range.table_path ||
        !request->HasMember("branch") || !(*request)["branch"].IsString() ||
        std::string_view((*request)["branch"].GetString()) != "main") {
        return Status::InvalidArgument("Inconsistent Paimon Global Index request envelope");
    }
    if (!request->HasMember("resultBytesLimit") || !(*request)["resultBytesLimit"].IsInt64() ||
        (*request)["resultBytesLimit"].GetInt64() <= 0 || (*request)["resultBytesLimit"].GetInt64() > 1024 * 1024) {
        return Status::InvalidArgument("Invalid Paimon Global Index result limit");
    }
    if (scan_range.protocol_version == kAnnProtocolVersion) {
        RETURN_IF_ERROR(paimon_global_index::validate_ann_vector(*request));
        const bool filtered = paimon_global_index::ann_string(*request, "kind", "filtered_top_n");
        if (!filtered && scan_range.index_files.size() != 1) {
            return Status::InvalidArgument("Paimon unfiltered ANN requires one complete index file per shard");
        }
        const auto& file = scan_range.index_files[0];
        if (!file.__isset.field_id || !file.__isset.field_type || !file.__isset.path || !file.__isset.file_size ||
            !file.__isset.row_range_from || !file.__isset.row_range_to || !file.__isset.metadata ||
            file.field_id != (*request)["vector"]["fieldId"].GetInt() || file.field_type != "array<float>" ||
            file.path.empty() || file.path.size() > 64 * 1024 || file.file_size <= 0 ||
            file.row_range_from != scan_range.range_from || file.row_range_to != scan_range.range_to) {
            return Status::InvalidArgument("Invalid Paimon ANN file descriptor");
        }
        RETURN_IF_ERROR(paimon_global_index::validate_ann_metadata(file.metadata, (*request)["vector"]));
        RETURN_IF_ERROR(
                paimon_global_index::validate_ann_partitions(*request, scan_range.range_from, scan_range.range_to));
        if (!filtered) return Status::OK();
        if (!request->HasMember("predicate")) {
            return scan_range.index_files.size() == 1
                           ? Status::OK()
                           : Status::InvalidArgument("Unexpected scalar ANN files without a predicate");
        }
    }
    if (!request->HasMember("predicate") || !(*request)["predicate"].IsObject() || !request->HasMember("indexes") ||
        !(*request)["indexes"].IsObject() || (*request)["indexes"].ObjectEmpty()) {
        return Status::InvalidArgument("Invalid Paimon scalar Global Index request");
    }
    std::set<int32_t> bound_fields;
    for (const auto& member : (*request)["indexes"].GetObject()) {
        const auto& binding = member.value;
        if (member.name.GetStringLength() == 0 || !binding.IsObject() || !binding.HasMember("fieldId") ||
            !binding["fieldId"].IsInt() || binding["fieldId"].GetInt() < 0 || !binding.HasMember("provider") ||
            !binding["provider"].IsString() || std::string_view(binding["provider"].GetString()) != "btree") {
            return Status::InvalidArgument("Invalid Paimon Global Index field binding");
        }
        if (scan_range.protocol_version == kAnnProtocolVersion &&
            binding["fieldId"].GetInt() == (*request)["vector"]["fieldId"].GetInt()) {
            return Status::InvalidArgument("ANN vector and scalar fields must be distinct");
        }
        bound_fields.insert(binding["fieldId"].GetInt());
    }
    size_t payload_bytes = scan_range.query_json.size() + 128;
    std::set<int32_t> fields;
    const size_t scalar_start = scan_range.protocol_version == kAnnProtocolVersion ? 1 : 0;
    if (scalar_start != 0) {
        const auto& vector_file = scan_range.index_files[0];
        payload_bytes += vector_file.path.size() + vector_file.metadata.size() + vector_file.field_type.size() + 128;
    }
    for (size_t i = scalar_start; i < scan_range.index_files.size(); ++i) {
        const auto& file = scan_range.index_files[i];
        if (!file.__isset.field_id || !file.__isset.field_type || !file.__isset.path || !file.__isset.file_size ||
            !file.__isset.row_range_from || !file.__isset.row_range_to || !file.__isset.metadata || file.field_id < 0 ||
            file.path.empty() || file.file_size <= 0 || file.row_range_from < 0 ||
            file.row_range_to < file.row_range_from || file.row_range_to == std::numeric_limits<int64_t>::max() ||
            file.row_range_from > scan_range.range_to || file.row_range_to < scan_range.range_from ||
            arrow_key_format(file.field_type) == nullptr || !valid_btree_metadata(file.metadata) ||
            (scalar_start != 0 && !bound_fields.contains(file.field_id))) {
            return Status::InvalidArgument("Invalid Paimon Global Index file descriptor");
        }
        payload_bytes += file.path.size() + file.metadata.size() + file.field_type.size() + 128;
        if (payload_bytes > 1024 * 1024) {
            return Status::InvalidArgument("Oversized Paimon Global Index task");
        }
        fields.insert(file.field_id);
    }
    for (const auto& member : (*request)["indexes"].GetObject()) {
        if (!fields.contains(member.value["fieldId"].GetInt())) {
            return Status::InvalidArgument("Missing Paimon Global Index files for a predicate column");
        }
    }
    return Status::OK();
}

StatusOr<std::shared_ptr<paimon::ScoredGlobalIndexResult>> PaimonGlobalIndexScanner::_evaluate_vector(
        RuntimeState* runtime_state) {
    RETURN_IF_ERROR(check_query_state(runtime_state));
    const auto& vector = _request["vector"];
    const auto& scan_range = _scanner_ctx->scan_range->paimon_global_index_scan_range;
    paimon::VectorSearch::PreFilter pre_filter;
    std::shared_ptr<const paimon_global_index::AnnCandidateRanges> membership;
    std::shared_ptr<AnnPreFilterCancelState> cancel_state;
    if (_request.HasMember("predicate")) {
        ASSIGN_OR_RETURN(auto scalar, _evaluate(runtime_state));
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
    auto found = _readers.find(vector["fieldId"].GetInt());
    if (found == _readers.end()) {
        RETURN_IF_ERROR(_open_vector_reader(runtime_state));
        found = _readers.find(vector["fieldId"].GetInt());
    }
    std::vector<float> query;
    query.reserve(vector["queryVector"].Size());
    for (const auto& value : vector["queryVector"].GetArray()) query.push_back(static_cast<float>(value.GetDouble()));
    const int64_t segment_rows = scan_range.range_to - scan_range.range_from + 1;
    const auto k = static_cast<int32_t>(std::min<int64_t>(vector["k"].GetInt(), segment_rows));
    // The original metadata is already validated and remains unchanged.
    rapidjson::Document metadata;
    const auto& file = scan_range.index_files[0];
    metadata.Parse(file.metadata.data(), file.metadata.size());
    std::map<std::string, std::string> options = {{"lumina.search.parallel_number", "1"}};
    if (paimon_global_index::ann_string(metadata, "index.type", "diskann")) {
        options["lumina.diskann.search.list_size"] =
                std::to_string(paimon_global_index::ann_diskann_search_list_size(k, segment_rows));
    }
    using Distance = paimon::VectorSearch::DistanceType;
    const auto distance = paimon_global_index::ann_string(vector, "metric", "l2")
                                  ? Distance::EUCLIDEAN
                                  : paimon_global_index::ann_string(vector, "metric", "cosine")
                                            ? Distance::COSINE
                                            : Distance::INNER_PRODUCT;
    auto result = found->second->VisitVectorSearch(std::make_shared<paimon::VectorSearch>(
            vector["fieldName"].GetString(), k, query, pre_filter, nullptr, distance, options));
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
    }
    return std::move(result).value();
}

StatusOr<std::shared_ptr<paimon::GlobalIndexResult>> PaimonGlobalIndexScanner::_evaluate(RuntimeState* runtime_state) {
    RETURN_IF_ERROR(check_query_state(runtime_state));
    const auto& scan_range = _scanner_ctx->scan_range->paimon_global_index_scan_range;
    std::vector<paimon::Range> ranges = {paimon::Range(scan_range.range_from, scan_range.range_to)};
    const rapidjson::Value& indexes = _request["indexes"];
    auto reader_getter = [&](std::string_view column_name) -> StatusOr<std::shared_ptr<paimon::GlobalIndexReader>> {
        auto member = indexes.FindMember(rapidjson::StringRef(column_name.data(), column_name.size()));
        if (member == indexes.MemberEnd()) return Status::InvalidArgument("Missing Paimon Global Index column binding");
        auto reader = _readers.find(member->value["fieldId"].GetInt());
        if (reader == _readers.end()) return Status::InvalidArgument("Missing Paimon Global Index file reader");
        RETURN_IF_ERROR(check_query_state(runtime_state));
        return reader->second;
    };
    auto type_getter = [&](std::string_view column_name) -> StatusOr<std::string> {
        auto member = indexes.FindMember(rapidjson::StringRef(column_name.data(), column_name.size()));
        if (member == indexes.MemberEnd()) return Status::InvalidArgument("Missing Paimon Global Index column binding");
        return _field_types.at(member->value["fieldId"].GetInt());
    };
    PaimonGlobalIndexEvaluator evaluator(std::move(reader_getter), std::move(type_getter));
    auto evaluated = evaluator.evaluate(_request["predicate"]);
    RETURN_IF_ERROR(check_query_state(runtime_state));
    ASSIGN_OR_RETURN(std::shared_ptr<paimon::GlobalIndexResult> result, std::move(evaluated));
    if (result == nullptr) {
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
